package com.ome.engine;

import com.ome.journal.BinaryJournal;
import com.ome.journal.JournalRecord;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.function.Consumer;
import java.util.function.LongSupplier;

/**
 * Single thread that assigns monotonic {@code seq} and {@code timestamp}, appends commands to
 * the binary WAL journal, flushes per the configured policy, and forwards them to the matcher.
 *
 * <p>Guarantees every command is journaled before the matching thread sees it.
 */
public final class Sequencer implements Runnable {

    private final BlockingQueue<EngineCommand> inboundQueue;
    private final BlockingQueue<SequencedCommand> sequencedQueue;
    private final BinaryJournal journal;
    private final int maxBatchSize;
    private final LongSupplier clockMillis;
    private final Consumer<Throwable> onFailure;
    private long nextSeq;
    private volatile boolean stopping = false;
    private volatile Throwable failure;

    public Sequencer(
            BlockingQueue<EngineCommand> inboundQueue,
            BlockingQueue<SequencedCommand> sequencedQueue,
            BinaryJournal journal,
            long lastReplayedSeq,
            int maxBatchSize,
            LongSupplier clockMillis) {
        this(inboundQueue, sequencedQueue, journal, lastReplayedSeq, maxBatchSize, clockMillis, ignored -> {});
    }

    public Sequencer(
            BlockingQueue<EngineCommand> inboundQueue,
            BlockingQueue<SequencedCommand> sequencedQueue,
            BinaryJournal journal,
            long lastReplayedSeq,
            int maxBatchSize,
            LongSupplier clockMillis,
            Consumer<Throwable> onFailure) {
        this.inboundQueue = inboundQueue;
        this.sequencedQueue = sequencedQueue;
        this.journal = journal;
        this.nextSeq = lastReplayedSeq + 1L;
        this.maxBatchSize = maxBatchSize;
        this.clockMillis = clockMillis;
        this.onFailure = Objects.requireNonNull(onFailure, "onFailure");
    }

    public void requestStop() {
        stopping = true;
    }

    public Throwable failure() {
        return failure;
    }

    @Override
    public void run() {
        List<EngineCommand> commandBatch = new ArrayList<>(maxBatchSize);
        List<JournalRecord> recordBatch = new ArrayList<>(maxBatchSize);
        List<SequencedCommand> sequencedBatch = new ArrayList<>(maxBatchSize);

        try {
            while (!stopping || !inboundQueue.isEmpty()) {
                EngineCommand first = inboundQueue.poll(10, TimeUnit.MILLISECONDS);
                if (first == null) {
                    continue;
                }
                commandBatch.clear();
                recordBatch.clear();
                sequencedBatch.clear();

                commandBatch.add(first);
                inboundQueue.drainTo(commandBatch, maxBatchSize - 1);

                long batchTimestamp = clockMillis.getAsLong();
                for (EngineCommand cmd : commandBatch) {
                    long seq = nextSeq++;
                    JournalRecord record = toRecord(cmd, seq, batchTimestamp);
                    recordBatch.add(record);
                    sequencedBatch.add(new SequencedCommand(seq, batchTimestamp, cmd.requestId(), record));
                }

                // Durable write BEFORE passing any command to the matching thread.
                journal.appendBatch(recordBatch);

                for (SequencedCommand seqCmd : sequencedBatch) {
                    sequencedQueue.put(seqCmd);
                }
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        } catch (Throwable t) {
            failure = t;
            onFailure.accept(t);
        }
    }

    private static JournalRecord toRecord(EngineCommand cmd, long seq, long timestamp) {
        return switch (cmd) {
            case EngineCommand.SubmitOrderCommand s -> new JournalRecord.SubmitOrderRecord(
                    seq, timestamp, s.clientOrderId(), s.symbol(), s.side(), s.orderType(), s.price(), s.quantity());
            case EngineCommand.CancelOrderCommand c -> new JournalRecord.CancelOrderRecord(
                    seq, timestamp, c.orderId());
        };
    }
}
