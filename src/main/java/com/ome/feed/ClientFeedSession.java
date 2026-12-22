package com.ome.feed;

import java.io.IOException;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.atomic.AtomicBoolean;
import org.springframework.web.socket.CloseStatus;
import org.springframework.web.socket.TextMessage;
import org.springframework.web.socket.WebSocketSession;

/**
 * Per-client WebSocket session backed by a bounded outbound queue and a dedicated virtual sender thread.
 * When the queue overflows, the client is evicted asynchronously so slow consumers never stall the feed.
 */
final class ClientFeedSession {

    private final WebSocketSession session;
    private final String symbolFilter;
    private final ArrayBlockingQueue<String> sendQueue;
    private final AtomicBoolean closed = new AtomicBoolean(false);
    private final Thread senderThread;
    private final Runnable onSessionClosed;

    ClientFeedSession(
            WebSocketSession session,
            String symbolFilter,
            int queueCapacity,
            Runnable onSessionClosed) {
        this.session = session;
        this.symbolFilter = symbolFilter;
        this.sendQueue = new ArrayBlockingQueue<>(queueCapacity);
        this.onSessionClosed = onSessionClosed;
        this.senderThread = Thread.ofVirtual()
                .name("ome-ws-sender-" + session.getId())
                .start(this::sendLoop);
    }

    WebSocketSession session() {
        return session;
    }

    boolean matchesSymbol(String symbol) {
        return symbolFilter == null || symbolFilter.equals(symbol);
    }

    boolean isClosed() {
        return closed.get() || !session.isOpen();
    }

    /**
     * Non-blocking enqueue. Returns {@code false} if the session is closed or its bounded queue is full.
     */
    boolean tryEnqueue(String jsonPayload) {
        if (isClosed()) {
            return false;
        }
        return sendQueue.offer(jsonPayload);
    }

    /**
     * Evicts a slow consumer without blocking the broadcaster thread on TCP socket teardown.
     */
    void dropAsSlowClient() {
        if (!closed.compareAndSet(false, true)) {
            return;
        }
        sendQueue.clear();
        senderThread.interrupt();
        Thread.ofVirtual()
                .name("ome-ws-drop-" + session.getId())
                .start(() -> {
                    try {
                        if (session.isOpen()) {
                            session.close(CloseStatus.POLICY_VIOLATION
                                    .withReason("Slow consumer - outbound queue full"));
                        }
                    } catch (IOException | RuntimeException ignored) {
                        // Best-effort close for stalled client.
                    }
                });
    }

    void close() {
        if (!closed.compareAndSet(false, true)) {
            return;
        }
        sendQueue.clear();
        senderThread.interrupt();
    }

    private void sendLoop() {
        try {
            while (!closed.get()) {
                String payload = sendQueue.take();
                if (closed.get() || !session.isOpen()) {
                    break;
                }
                session.sendMessage(new TextMessage(payload));
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        } catch (IOException | RuntimeException e) {
            closed.set(true);
            sendQueue.clear();
            onSessionClosed.run();
        }
    }
}
