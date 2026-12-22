package com.ome.feed;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.ome.core.LevelDelta;
import com.ome.core.Side;
import com.ome.core.Trade;
import com.ome.engine.EngineEvent;
import com.ome.engine.EngineOutput;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.URI;
import java.security.Principal;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.Test;
import org.springframework.http.HttpHeaders;
import org.springframework.web.socket.CloseStatus;
import org.springframework.web.socket.TextMessage;
import org.springframework.web.socket.WebSocketExtension;
import org.springframework.web.socket.WebSocketMessage;
import org.springframework.web.socket.WebSocketSession;

class MarketDataFeedTest {

    @Test
    void dropsSlowClientWithPolicyViolationWithoutAffectingFastClient() throws Exception {
        CountDownLatch slowEnteredSend = new CountDownLatch(1);
        CountDownLatch releaseSlowSend = new CountDownLatch(1);
        CountDownLatch slowClosed = new CountDownLatch(1);
        AtomicReference<CloseStatus> slowCloseStatus = new AtomicReference<>();
        CopyOnWriteArrayList<String> fastMessages = new CopyOnWriteArrayList<>();

        WebSocketSession fastSession = new StubSession("fast-1", msg -> fastMessages.add(msg.getPayload().toString()), null);
        WebSocketSession slowSession = new StubSession(
                "slow-1",
                msg -> {
                    slowEnteredSend.countDown();
                    try {
                        releaseSlowSend.await(10, TimeUnit.SECONDS);
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                        throw new IOException("Interrupted slow send", e);
                    }
                },
                status -> {
                    slowCloseStatus.set(status);
                    slowClosed.countDown();
                });

        try (MarketDataFeed feed = new MarketDataFeed(128, 4, new ObjectMapper())) {
            feed.start();
            feed.registerSession(fastSession, null);
            feed.registerSession(slowSession, null);
            assertEquals(2, feed.activeClientCount());

            // Send first event so slow client deterministically enters blocking sendMessage.
            feed.accept(sampleOutput(1));
            assertTrue(slowEnteredSend.await(5, TimeUnit.SECONDS), "Slow client never entered sendMessage");
            awaitCount(fastMessages, 2, 5_000L);

            // Publish remaining outputs paced to fast client consumption so only slow client's 4-slot queue overflows.
            for (long seq = 2; seq <= 25; seq++) {
                feed.accept(sampleOutput(seq));
                awaitCount(fastMessages, (int) (seq * 2), 5_000L);
            }

            assertTrue(slowClosed.await(5, TimeUnit.SECONDS), "Slow client should be closed");
            assertNotNull(slowCloseStatus.get());
            assertEquals(CloseStatus.POLICY_VIOLATION.getCode(), slowCloseStatus.get().getCode());

            assertEquals(50, fastMessages.size(), "Fast client must receive all 25 trades + 25 book deltas");
            assertEquals(1L, feed.droppedSlowClientsCount());
            assertEquals(1, feed.activeClientCount());
            assertEquals(0L, feed.droppedBroadcastEventsCount());
        } finally {
            releaseSlowSend.countDown();
        }
    }

    private static void awaitCount(List<String> messages, int expected, long timeoutMs) throws InterruptedException {
        long deadline = System.currentTimeMillis() + timeoutMs;
        while (messages.size() < expected && System.currentTimeMillis() < deadline) {
            Thread.sleep(5);
        }
        assertEquals(expected, messages.size(), "Timed out waiting for fast client messages");
    }

    private static EngineOutput sampleOutput(long seq) {
        Trade trade = new Trade(seq, "AAPL", 10005L, 10L, seq, "b" + seq, seq + 1000, "s" + seq, seq, Side.BUY, seq, 1_000L + seq);
        EngineEvent.TradeEvent te = new EngineEvent.TradeEvent(seq, 1_000L + seq, trade, seq + 1000, "s" + seq, 0L, 0L);
        LevelDelta delta = new LevelDelta("AAPL", Side.SELL, 10005L, 0L, 0);
        return new EngineOutput(seq, 1_000L + seq, seq, null, null, List.of(te), List.of(delta), false);
    }

    @FunctionalInterface
    private interface SendAction {
        void send(WebSocketMessage<?> message) throws IOException;
    }

    @FunctionalInterface
    private interface CloseAction {
        void onClose(CloseStatus status);
    }

    private static final class StubSession implements WebSocketSession {
        private final String id;
        private final SendAction sendAction;
        private final CloseAction closeAction;
        private final AtomicBoolean open = new AtomicBoolean(true);

        StubSession(String id, SendAction sendAction, CloseAction closeAction) {
            this.id = id;
            this.sendAction = sendAction;
            this.closeAction = closeAction;
        }

        @Override
        public String getId() {
            return id;
        }

        @Override
        public URI getUri() {
            return URI.create("ws://localhost/ws/market-data");
        }

        @Override
        public HttpHeaders getHandshakeHeaders() {
            return new HttpHeaders();
        }

        @Override
        public Map<String, Object> getAttributes() {
            return Map.of();
        }

        @Override
        public Principal getPrincipal() {
            return null;
        }

        @Override
        public InetSocketAddress getLocalAddress() {
            return null;
        }

        @Override
        public InetSocketAddress getRemoteAddress() {
            return null;
        }

        @Override
        public String getAcceptedProtocol() {
            return null;
        }

        @Override
        public void setTextMessageSizeLimit(int messageSizeLimit) {
        }

        @Override
        public int getTextMessageSizeLimit() {
            return 65536;
        }

        @Override
        public void setBinaryMessageSizeLimit(int messageSizeLimit) {
        }

        @Override
        public int getBinaryMessageSizeLimit() {
            return 65536;
        }

        @Override
        public List<WebSocketExtension> getExtensions() {
            return List.of();
        }

        @Override
        public void sendMessage(WebSocketMessage<?> message) throws IOException {
            if (message instanceof TextMessage) {
                sendAction.send(message);
            }
        }

        @Override
        public boolean isOpen() {
            return open.get();
        }

        @Override
        public void close() {
            close(CloseStatus.NORMAL);
        }

        @Override
        public void close(CloseStatus status) {
            if (open.compareAndSet(true, false) && closeAction != null) {
                closeAction.onClose(status);
            }
        }
    }
}
