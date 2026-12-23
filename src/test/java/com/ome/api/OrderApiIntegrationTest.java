package com.ome.api;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.ome.core.OrderStatus;
import com.ome.core.OrderType;
import com.ome.core.Side;
import java.nio.file.Path;
import java.util.Map;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.client.TestRestTemplate;
import org.springframework.http.HttpEntity;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpMethod;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;

@SpringBootTest(
        webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT,
        properties = {
            "ome.projection.enabled=false",
            "ome.feed.enabled=false",
            "ome.flush-policy=FSYNC_EVERY_BATCH",
            "ome.api.request-timeout-ms=2000"
        })
class OrderApiIntegrationTest {

    @TempDir
    static Path tempDir;

    @DynamicPropertySource
    static void registerProperties(DynamicPropertyRegistry registry) {
        registry.add("ome.journal-path", () -> tempDir.resolve("api-test.wal").toString());
    }

    @Autowired
    private TestRestTemplate restTemplate;

    @Test
    void endToEndOrderLifecycleRetryAndCancelWorkWithoutPostgresRunning() {
        // 1. Place two resting asks
        ResponseEntity<OrderResponse> ask1 = restTemplate.postForEntity(
                "/orders",
                new SubmitOrderRequest("api-ask-1", "AAPL", Side.SELL, OrderType.LIMIT, 10005L, 40L),
                OrderResponse.class);
        assertEquals(HttpStatus.CREATED, ask1.getStatusCode());
        assertEquals(OrderStatus.ACCEPTED, ask1.getBody().status());

        ResponseEntity<OrderResponse> ask2 = restTemplate.postForEntity(
                "/orders",
                new SubmitOrderRequest("api-ask-2", "AAPL", Side.SELL, OrderType.LIMIT, 10006L, 30L),
                OrderResponse.class);
        assertEquals(HttpStatus.CREATED, ask2.getStatusCode());

        // 2. Worked example BUY 100 @ 10006
        ResponseEntity<OrderResponse> buy = restTemplate.postForEntity(
                "/orders",
                new SubmitOrderRequest("api-buy-1", "AAPL", Side.BUY, OrderType.LIMIT, 10006L, 100L),
                OrderResponse.class);
        assertEquals(HttpStatus.CREATED, buy.getStatusCode());
        OrderResponse buyBody = buy.getBody();
        assertNotNull(buyBody);
        assertEquals(OrderStatus.PARTIALLY_FILLED, buyBody.status());
        assertEquals(70L, buyBody.filledQuantity());
        assertEquals(30L, buyBody.restingQuantity());
        assertEquals(2, buyBody.trades().size());
        assertFalse(buyBody.duplicate());

        // 3. Duplicate retry returns exact original result without re-matching
        ResponseEntity<OrderResponse> retry = restTemplate.postForEntity(
                "/orders",
                new SubmitOrderRequest("api-buy-1", "AAPL", Side.BUY, OrderType.LIMIT, 10006L, 100L),
                OrderResponse.class);
        assertEquals(HttpStatus.CREATED, retry.getStatusCode());
        assertNotNull(retry.getBody());
        assertTrue(retry.getBody().duplicate());
        assertEquals(buyBody.orderId(), retry.getBody().orderId());
        assertEquals(buyBody.filledQuantity(), retry.getBody().filledQuantity());
        assertEquals(buyBody.trades(), retry.getBody().trades());

        // 4. Query book snapshot reflects filled asks and resting bid
        ResponseEntity<BookSnapshotResponse> bookResp = restTemplate.getForEntity("/books/aapl", BookSnapshotResponse.class);
        assertEquals(HttpStatus.OK, bookResp.getStatusCode());
        assertTrue(bookResp.getBody().asks().isEmpty());
        assertEquals(1, bookResp.getBody().bids().size());
        assertEquals(10006L, bookResp.getBody().bids().get(0).price());
        assertEquals(30L, bookResp.getBody().bids().get(0).totalQuantity());

        // 5. Query order status endpoint reflects resting maker becoming FILLED
        ResponseEntity<OrderResponse> ask1Status = restTemplate.getForEntity("/orders/api-ask-1", OrderResponse.class);
        assertEquals(HttpStatus.OK, ask1Status.getStatusCode());
        assertEquals(OrderStatus.FILLED, ask1Status.getBody().status());
        assertEquals(40L, ask1Status.getBody().filledQuantity());
        assertEquals(1, ask1Status.getBody().trades().size());

        // 6. Cancel remaining 30 of buy-1
        ResponseEntity<CancelOrderResponse> cancelResp = restTemplate.exchange(
                "/orders/" + buyBody.orderId(), HttpMethod.DELETE, HttpEntity.EMPTY, CancelOrderResponse.class);
        assertEquals(HttpStatus.OK, cancelResp.getStatusCode());
        assertTrue(cancelResp.getBody().cancelled());
        assertEquals(30L, cancelResp.getBody().cancelledQuantity());
        assertEquals(70L, cancelResp.getBody().filledQuantity());

        // 7. Repeat cancel returns 404
        ResponseEntity<CancelOrderResponse> repeatCancel = restTemplate.exchange(
                "/orders/" + buyBody.orderId(), HttpMethod.DELETE, HttpEntity.EMPTY, CancelOrderResponse.class);
        assertEquals(HttpStatus.NOT_FOUND, repeatCancel.getStatusCode());

        // 8. Market order on empty book returns 200 CANCELLED
        ResponseEntity<OrderResponse> mkt = restTemplate.postForEntity(
                "/orders",
                new SubmitOrderRequest("api-mkt-1", "AAPL", Side.BUY, OrderType.MARKET, null, 15L),
                OrderResponse.class);
        assertEquals(HttpStatus.OK, mkt.getStatusCode());
        assertEquals(OrderStatus.CANCELLED, mkt.getBody().status());
        assertEquals(15L, mkt.getBody().cancelledQuantity());

        // 9. Unknown order returns 404
        ResponseEntity<Map> missing = restTemplate.getForEntity("/orders/does-not-exist", Map.class);
        assertEquals(HttpStatus.NOT_FOUND, missing.getStatusCode());
    }

    @Test
    void invalidOrdersReturn400BadRequest() {
        assertEquals(HttpStatus.BAD_REQUEST, restTemplate.postForEntity(
                "/orders",
                new SubmitOrderRequest(" ", "AAPL", Side.BUY, OrderType.LIMIT, 100L, 10L),
                ErrorResponse.class).getStatusCode());

        assertEquals(HttpStatus.BAD_REQUEST, restTemplate.postForEntity(
                "/orders",
                new SubmitOrderRequest("bad-qty", "AAPL", Side.BUY, OrderType.LIMIT, 100L, 0L),
                ErrorResponse.class).getStatusCode());

        assertEquals(HttpStatus.BAD_REQUEST, restTemplate.postForEntity(
                "/orders",
                new SubmitOrderRequest("bad-price", "AAPL", Side.BUY, OrderType.LIMIT, null, 10L),
                ErrorResponse.class).getStatusCode());

        assertEquals(HttpStatus.BAD_REQUEST, restTemplate.postForEntity(
                "/orders",
                new SubmitOrderRequest("neg-price", "AAPL", Side.BUY, OrderType.MARKET, -1L, 10L),
                ErrorResponse.class).getStatusCode());

        assertEquals(HttpStatus.BAD_REQUEST, restTemplate.exchange(
                "/orders/0", HttpMethod.DELETE, HttpEntity.EMPTY, ErrorResponse.class).getStatusCode());

        HttpHeaders headers = new HttpHeaders();
        headers.setContentType(MediaType.APPLICATION_JSON);
        ResponseEntity<ErrorResponse> malformed = restTemplate.exchange(
                "/orders",
                HttpMethod.POST,
                new HttpEntity<>("{\"side\":\"INVALID\"}", headers),
                ErrorResponse.class);
        assertEquals(HttpStatus.BAD_REQUEST, malformed.getStatusCode());

        // Quantity / price caps and NUL/control characters return 400
        assertEquals(HttpStatus.BAD_REQUEST, restTemplate.postForEntity(
                "/orders",
                new SubmitOrderRequest("huge-qty", "AAPL", Side.SELL, OrderType.LIMIT, 100L, Long.MAX_VALUE),
                ErrorResponse.class).getStatusCode());

        assertEquals(HttpStatus.BAD_REQUEST, restTemplate.postForEntity(
                "/orders",
                new SubmitOrderRequest("huge-price", "AAPL", Side.SELL, OrderType.LIMIT, Long.MAX_VALUE, 10L),
                ErrorResponse.class).getStatusCode());

        assertEquals(HttpStatus.BAD_REQUEST, restTemplate.postForEntity(
                "/orders",
                new SubmitOrderRequest("bad\u0000id", "AAPL", Side.BUY, OrderType.LIMIT, 100L, 10L),
                ErrorResponse.class).getStatusCode());

        // 32 'ß' characters expand to 64 'S' characters when uppercased -> must be rejected with 400
        assertEquals(HttpStatus.BAD_REQUEST, restTemplate.postForEntity(
                "/orders",
                new SubmitOrderRequest("eszett-sym", "ß".repeat(32), Side.BUY, OrderType.LIMIT, 100L, 10L),
                ErrorResponse.class).getStatusCode());
    }

    @Test
    void reusedClientOrderIdWithDifferentParametersReturns409AndHealthIsUp() {
        ResponseEntity<Map> health = restTemplate.getForEntity("/health", Map.class);
        assertEquals(HttpStatus.OK, health.getStatusCode());
        assertEquals("UP", health.getBody().get("status"));

        ResponseEntity<OrderResponse> first = restTemplate.postForEntity(
                "/orders",
                new SubmitOrderRequest("conflict-id-1", "GOOG", Side.BUY, OrderType.LIMIT, 10L, 5L),
                OrderResponse.class);
        assertEquals(HttpStatus.CREATED, first.getStatusCode());

        ResponseEntity<ErrorResponse> conflict = restTemplate.postForEntity(
                "/orders",
                new SubmitOrderRequest("conflict-id-1", "GOOG", Side.SELL, OrderType.LIMIT, 99L, 500L),
                ErrorResponse.class);
        assertEquals(HttpStatus.CONFLICT, conflict.getStatusCode());
        assertEquals("CLIENT_ORDER_ID_CONFLICT", conflict.getBody().error());
    }
}
