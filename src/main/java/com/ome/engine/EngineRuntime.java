package com.ome.engine;

import com.ome.core.BookSnapshot;
import com.ome.journal.BinaryJournal;
import com.ome.journal.ReplayStats;
import java.io.Closeable;
import java.nio.file.Path;
import java.util.List;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Consumer;
import java.util.function.LongSupplier;

/**
 * Coordinates the single-threaded pipeline:
 * <pre>
 * REST/API -> CommandGateway (bounded) -> Sequencer+Journal -> MatchingEngine -> OutboundQueue -> Dispatcher
 * </pre>
 * The outbound dispatcher updates {@link ReadModel} first, completes caller futures second,
 * and notifies downstream async listeners (PostgreSQL projector, WebSocket feed) without blocking.
 */
public final class EngineRuntime implements Closeable {

    private final EngineConfig config;
    private final BinaryJournal journal;
    private final MatchingEngine matchingEngine;
    private final ReadModel readModel;
    private final ArrayBlockingQueue<EngineCommand> inboundQueue;
    private final ArrayBlockingQueue<SequencedCommand> sequencedQueue;
    private final ArrayBlockingQueue<EngineOutput> outboundQueue;
    private final CommandGateway gateway;
    private final List<Consumer<EngineOutput>> outboundListeners = new CopyOnWriteArrayList<>();
    private final LongSupplier clockMillis;

    private final AtomicBoolean started = new AtomicBoolean(false);
    private final AtomicBoolean closed = new AtomicBoolean(false);

    private volatile boolean sequencerDone = false;
    private volatile boolean matcherDone = false;
    private volatile long matcherThreadId = -1L;
    private volatile ReplayStats replayStats = new ReplayStats(0L, 0L, 0L, 0L);

    private Sequencer sequencer;
    private Thread sequencerThread;
    private Thread matcherThread;
    private Thread outboundThread;

    public EngineRuntime(EngineConfig config) {
        this(config, System::currentTimeMillis);
    }

    public EngineRuntime(EngineConfig config, LongSupplier clockMillis) {
        this.config = config;
        this.clockMillis = clockMillis;
        this.journal = new BinaryJournal(config.journalPath(), config.flushPolicy());
        this.matchingEngine = new MatchingEngine();
        this.readModel = new ReadModel();
        this.inboundQueue = new ArrayBlockingQueue<>(config.inboundQueueCapacity());
        this.sequencedQueue = new ArrayBlockingQueue<>(config.sequencedQueueCapacity());
        this.outboundQueue = new ArrayBlockingQueue<>(config.outboundQueueCapacity());
        this.gateway = new CommandGateway(inboundQueue);
    }

    public void addOutboundListener(Consumer<EngineOutput> listener) {
        outboundListeners.add(listener);
    }

    public synchronized void start() {
        if (!started.compareAndSet(false, true)) {
            return;
        }
        // Replay journal before opening for new traffic to rebuild books, idempotency cache, and read model.
        this.replayStats = journal.replay(record -> {
            EngineOutput output = matchingEngine.applyRecord(record, 0L);
            readModel.apply(output);
        });

        this.sequencer = new Sequencer(
                inboundQueue,
                sequencedQueue,
                journal,
                replayStats.lastSeq(),
                config.maxBatchSize(),
                clockMillis);

        this.sequencerThread = new Thread(() -> {
            try {
                sequencer.run();
            } finally {
                sequencerDone = true;
            }
        }, "ome-sequencer");

        this.matcherThread = new Thread(this::runMatcherLoop, "ome-matcher");
        this.outboundThread = new Thread(this::runOutboundLoop, "ome-outbound");

        this.outboundThread.start();
        this.matcherThread.start();
        this.sequencerThread.start();
    }

    private void runMatcherLoop() {
        matcherThreadId = Thread.currentThread().threadId();
        try {
            while (!sequencerDone || !sequencedQueue.isEmpty()) {
                SequencedCommand cmd = sequencedQueue.poll(10, TimeUnit.MILLISECONDS);
                if (cmd == null) {
                    continue;
                }
                EngineOutput output = matchingEngine.apply(cmd);
                outboundQueue.put(output);
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        } finally {
            matcherDone = true;
        }
    }

    private void runOutboundLoop() {
        try {
            while (!matcherDone || !outboundQueue.isEmpty()) {
                EngineOutput output = outboundQueue.poll(10, TimeUnit.MILLISECONDS);
                if (output == null) {
                    continue;
                }
                // 1. Update lock-free read model first so callers see their own writes immediately on reply.
                readModel.apply(output);
                // 2. Complete the caller's pending future.
                gateway.complete(output);
                // 3. Fan out non-blocking to async listeners (PostgreSQL projector, WebSocket feed).
                for (Consumer<EngineOutput> listener : outboundListeners) {
                    try {
                        listener.accept(output);
                    } catch (Throwable ignored) {
                        // Downstream failure must never halt matching or response dispatch.
                    }
                }
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    public CommandGateway gateway() {
        return gateway;
    }

    public ReadModel readModel() {
        return readModel;
    }

    public Path journalPath() {
        return config.journalPath();
    }

    public EngineConfig config() {
        return config;
    }

    public ReplayStats replayStats() {
        return replayStats;
    }

    public long matcherThreadId() {
        return matcherThreadId;
    }

    public long lastSeq() {
        return readModel.lastAppliedSeq();
    }

    public BookSnapshot snapshotFromMatcher(String symbol) {
        if (started.get() && !closed.get()) {
            throw new IllegalStateException("Use readModel().getBookSnapshot() while engine is running");
        }
        return matchingEngine.snapshot(symbol);
    }

    @Override
    public synchronized void close() {
        if (!closed.compareAndSet(false, true)) {
            return;
        }
        gateway.stopAccepting();
        if (sequencer != null) {
            sequencer.requestStop();
        }
        joinQuietly(sequencerThread);
        sequencerDone = true;
        joinQuietly(matcherThread);
        matcherDone = true;
        joinQuietly(outboundThread);
        gateway.failAllPending(new IllegalStateException("Engine closed"));
        journal.close();
    }

    private static void joinQuietly(Thread t) {
        if (t == null) {
            return;
        }
        try {
            t.join(10_000L);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }
}
