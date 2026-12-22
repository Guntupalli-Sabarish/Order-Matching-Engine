package com.ome.feed;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.ome.api.OrderResponse;
import com.ome.api.SubmitOrderRequest;
import com.ome.core.OrderType;
import com.ome.core.Side;
import java.nio.file.Path;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.client.TestRestTemplate;
import org.springframework.boot.test.web.server.LocalServerPort;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.springframework.web.socket.TextMessage;
import org.springframework.web.socket.WebSocketSession;
import org.springframework.web.socket.client.standard.StandardWebSocketClient;
import org.springframework.web.socket.handler.TextWebSocketHandler;

@SpringBootTest(
        webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT,
        properties = {
            "ome.projection.enabled=false",
            "ome.feed.enabled=true",
            "ome.feed.client-queue-capacity=64"
        })
class WebSocketFeedIntegrationTest {

    @TempDir
    static Path tempDir;

    @DynamicPropertySource
    static void registerProps(DynamicPropertyRegistry registry) {
        registry.add("ome.journal-path", () -> tempDir.resolve("ws-feed.wal").toString());
    }

    @LocalServerPort
    private int port;

    @Autowired
    private TestRestTemplate restTemplate;

    @Autowired
    private ObjectMapper objectMapper;

    @Test
    void streamsLiveTradesAndBookDeltasFilteredBySymbol() throws Exception {
        List<String> received = new CopyOnWriteArrayList<>();
        StandardWebSocketClient client = new StandardWebSocketClient();
        WebSocketSession session = client.execute(
                new TextWebSocketHandler() {
                    @Override
                    protected void handleTextMessage(WebSocketSession s, TextMessage message) {
                        received.add(message.getPayload());
                    }
                },
                "ws://localhost:" + port + "/ws/market-data?symbol=AAPL")
                .get(5, TimeUnit.SECONDS);

        try {
            ResponseEntity<OrderResponse> ask = restTemplate.postForEntity(
                    "/orders",
                    new SubmitOrderRequest("ws-ask-1", "AAPL", Side.SELL, OrderType.LIMIT, 10005L, 20L),
                    OrderResponse.class);
            assertEquals(HttpStatus.CREATED, ask.getStatusCode());

            // Order on a different symbol must be filtered out for this subscriber.
            ResponseEntity<OrderResponse> msft = restTemplate.postForEntity(
                    "/orders",
                    new SubmitOrderRequest("ws-msft-1", "MSFT", Side.BUY, OrderType.LIMIT, 40000L, 10L),
                    OrderResponse.class);
            assertEquals(HttpStatus.CREATED, msft.getStatusCode());

            ResponseEntity<OrderResponse> buy = restTemplate.postForEntity(
                    "/orders",
                    new SubmitOrderRequest("ws-buy-1", "AAPL", Side.BUY, OrderType.LIMIT, 10005L, 20L),
                    OrderResponse.class);
            assertEquals(HttpStatus.CREATED, buy.getStatusCode());

            // Expect: BOOK_DELTA (AAPL ask 20), TRADE (AAPL 20 @ 10005), BOOK_DELTA (AAPL ask 0)
            long deadline = System.currentTimeMillis() + 5_000L;
            while (received.size() < 3 && System.currentTimeMillis() < deadline) {
                Thread.sleep(25);
            }
            assertEquals(3, received.size(), "Received messages: " + received);

            JsonNode m1 = objectMapper.readTree(received.get(0));
            assertEquals("BOOK_DELTA", m1.get("type").asText());
            assertEquals("AAPL", m1.get("symbol").asText());
            assertEquals(20L, m1.get("totalQuantity").asLong());

            JsonNode m2 = objectMapper.readTree(received.get(1));
            assertEquals("TRADE", m2.get("type").asText());
            assertEquals("AAPL", m2.get("symbol").asText());
            assertEquals(10005L, m2.get("price").asLong());
            assertEquals(20L, m2.get("quantity").asLong());

            JsonNode m3 = objectMapper.readTree(received.get(2));
            assertEquals("BOOK_DELTA", m3.get("type").asText());
            assertEquals("AAPL", m3.get("symbol").asText());
            assertEquals(0L, m3.get("totalQuantity").asLong());

            for (String raw : received) {
                assertFalse(raw.contains("MSFT"), "Unexpected MSFT message: " + raw);
            }
            assertTrue(session.isOpen());
        } finally {
            session.close();
        }
    }
}
