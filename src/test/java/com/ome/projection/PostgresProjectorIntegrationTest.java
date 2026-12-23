package com.ome.projection;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.ome.api.CancelOrderResponse;
import com.ome.api.OrderResponse;
import com.ome.api.SubmitOrderRequest;
import com.ome.core.OrderStatus;
import com.ome.core.OrderType;
import com.ome.core.Side;
import com.ome.engine.EngineOutput;
import com.ome.engine.EngineRuntime;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.MethodOrderer;
import org.junit.jupiter.api.Order;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestMethodOrder;
import org.junit.jupiter.api.io.TempDir;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.client.TestRestTemplate;
import org.springframework.http.HttpEntity;
import org.springframework.http.HttpMethod;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;

@Testcontainers
@TestMethodOrder(MethodOrderer.OrderAnnotation.class)
@SpringBootTest(
        webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT,
        properties = {
            "ome.projection.enabled=true",
            "ome.projection.retry-backoff-ms=200",
            "ome.feed.enabled=false",
            "spring.datasource.hikari.initialization-fail-timeout=-1",
            "spring.datasource.hikari.connection-timeout=1500",
            "spring.datasource.hikari.validation-timeout=1000",
            "spring.sql.init.mode=never"
        })
class PostgresProjectorIntegrationTest {

    @Container
    static final PostgreSQLContainer<?> postgres = new PostgreSQLContainer<>("postgres:18-alpine")
            .withDatabaseName("ome")
            .withUsername("ome")
            .withPassword("ome");

    @TempDir
    static Path tempDir;

    @DynamicPropertySource
    static void registerProps(DynamicPropertyRegistry registry) {
        registry.add("spring.datasource.url", () -> {
            String base = postgres.getJdbcUrl();
            String sep = base.contains("?") ? "&" : "?";
            return base + sep + "connectTimeout=1&socketTimeout=2";
        });
        registry.add("spring.datasource.username", postgres::getUsername);
        registry.add("spring.datasource.password", postgres::getPassword);
        registry.add("ome.journal-path", () -> tempDir.resolve("pg-proj.wal").toString());
    }

    @Autowired
    private TestRestTemplate restTemplate;

    @Autowired
    private EngineRuntime engineRuntime;

    @Autowired
    private PostgresProjector projector;

    @Autowired
    private JdbcTemplate jdbcTemplate;

    @Test
    @Order(1)
    void projectsOrdersPassiveMakerFillsTradesAndCancels() throws Exception {
        ResponseEntity<OrderResponse> ask = restTemplate.postForEntity(
                "/orders",
                new SubmitOrderRequest("pg-ask-1", "AAPL", Side.SELL, OrderType.LIMIT, 10005L, 40L),
                OrderResponse.class);
        assertEquals(HttpStatus.CREATED, ask.getStatusCode());

        ResponseEntity<OrderResponse> buy = restTemplate.postForEntity(
                "/orders",
                new SubmitOrderRequest("pg-buy-1", "AAPL", Side.BUY, OrderType.LIMIT, 10005L, 100L),
                OrderResponse.class);
        assertEquals(HttpStatus.CREATED, buy.getStatusCode());
        assertEquals(OrderStatus.PARTIALLY_FILLED, buy.getBody().status());

        ResponseEntity<CancelOrderResponse> cancel = restTemplate.exchange(
                "/orders/" + buy.getBody().orderId(),
                HttpMethod.DELETE,
                HttpEntity.EMPTY,
                CancelOrderResponse.class);
        assertEquals(HttpStatus.OK, cancel.getStatusCode());
        assertTrue(cancel.getBody().cancelled());

        long expectedSeq = engineRuntime.lastSeq();
        awaitProjectorSeq(expectedSeq, 15_000L);

        Map<String, Object> makerRow = jdbcTemplate.queryForMap(
                "SELECT status, filled_qty, remaining_qty, cancelled_qty FROM orders WHERE client_order_id = ?",
                "pg-ask-1");
        assertEquals("FILLED", makerRow.get("status"));
        assertEquals(40L, ((Number) makerRow.get("filled_qty")).longValue());
        assertEquals(0L, ((Number) makerRow.get("remaining_qty")).longValue());

        Map<String, Object> takerRow = jdbcTemplate.queryForMap(
                "SELECT status, filled_qty, remaining_qty, cancelled_qty FROM orders WHERE client_order_id = ?",
                "pg-buy-1");
        assertEquals("CANCELLED", takerRow.get("status"));
        assertEquals(40L, ((Number) takerRow.get("filled_qty")).longValue());
        assertEquals(0L, ((Number) takerRow.get("remaining_qty")).longValue());
        assertEquals(60L, ((Number) takerRow.get("cancelled_qty")).longValue());

        Integer tradeCount = jdbcTemplate.queryForObject("SELECT COUNT(*) FROM trades", Integer.class);
        assertEquals(1, tradeCount);

        Long checkpoint = jdbcTemplate.queryForObject(
                "SELECT last_applied_seq FROM projector_checkpoint WHERE id = 1", Long.class);
        assertEquals(expectedSeq, checkpoint);
    }

    @Test
    @Order(2)
    void skipsAlreadyAppliedSequenceNumbersIdempotently() throws Exception {
        long beforeSeq = projector.lastAppliedSeq();
        assertTrue(beforeSeq >= 3L);
        long skippedBefore = projector.skippedCount();
        Integer ordersBefore = jdbcTemplate.queryForObject("SELECT COUNT(*) FROM orders", Integer.class);
        Integer tradesBefore = jdbcTemplate.queryForObject("SELECT COUNT(*) FROM trades", Integer.class);

        // Re-deliver an already-applied sequence number directly to the projector.
        EngineOutput stale = new EngineOutput(1L, 1_000L, 0L, null, null, List.of(), List.of(), false);
        projector.accept(stale);

        // Submit one fresh order so the batch drains and advances checkpoint.
        ResponseEntity<OrderResponse> fresh = restTemplate.postForEntity(
                "/orders",
                new SubmitOrderRequest("pg-skip-1", "MSFT", Side.BUY, OrderType.LIMIT, 40000L, 10L),
                OrderResponse.class);
        assertEquals(HttpStatus.CREATED, fresh.getStatusCode());

        awaitProjectorSeq(engineRuntime.lastSeq(), 15_000L);

        assertTrue(projector.skippedCount() > skippedBefore, "Expected stale seq to be skipped");
        assertEquals(ordersBefore + 1, jdbcTemplate.queryForObject("SELECT COUNT(*) FROM orders", Integer.class));
        assertEquals(tradesBefore, jdbcTemplate.queryForObject("SELECT COUNT(*) FROM trades", Integer.class));
    }

    @Test
    @Order(3)
    void matchingContinuesDuringDatabaseOutageAndProjectorCatchesUpAfterRecovery() throws Exception {
        String containerId = postgres.getContainerId();
        Integer tradesBefore = jdbcTemplate.queryForObject("SELECT COUNT(*) FROM trades", Integer.class);
        assertNotNull(tradesBefore);

        postgres.getDockerClient().pauseContainerCmd(containerId).exec();
        try {
            // Matching MUST succeed immediately even while PostgreSQL is completely paused.
            ResponseEntity<OrderResponse> askOutage = restTemplate.postForEntity(
                    "/orders",
                    new SubmitOrderRequest("outage-ask-1", "NVDA", Side.SELL, OrderType.LIMIT, 14500L, 25L),
                    OrderResponse.class);
            assertEquals(HttpStatus.CREATED, askOutage.getStatusCode());
            assertEquals(OrderStatus.ACCEPTED, askOutage.getBody().status());

            ResponseEntity<OrderResponse> buyOutage = restTemplate.postForEntity(
                    "/orders",
                    new SubmitOrderRequest("outage-buy-1", "NVDA", Side.BUY, OrderType.LIMIT, 14500L, 25L),
                    OrderResponse.class);
            assertEquals(HttpStatus.CREATED, buyOutage.getStatusCode());
            assertEquals(OrderStatus.FILLED, buyOutage.getBody().status());
            assertEquals(1, buyOutage.getBody().trades().size());

            ResponseEntity<OrderResponse> restOutage = restTemplate.postForEntity(
                    "/orders",
                    new SubmitOrderRequest("outage-rest-1", "NVDA", Side.BUY, OrderType.LIMIT, 14400L, 12L),
                    OrderResponse.class);
            assertEquals(HttpStatus.CREATED, restOutage.getStatusCode());
            assertEquals(OrderStatus.ACCEPTED, restOutage.getBody().status());

            // Give projector a chance to notice outage briefly (non-blocking).
            Thread.sleep(250);
        } finally {
            postgres.getDockerClient().unpauseContainerCmd(containerId).exec();
        }

        long targetSeq = engineRuntime.lastSeq();
        awaitProjectorSeq(targetSeq, 20_000L);

        Map<String, Object> askRow = jdbcTemplate.queryForMap(
                "SELECT status, filled_qty, remaining_qty FROM orders WHERE client_order_id = ?",
                "outage-ask-1");
        assertEquals("FILLED", askRow.get("status"));
        assertEquals(25L, ((Number) askRow.get("filled_qty")).longValue());
        assertEquals(0L, ((Number) askRow.get("remaining_qty")).longValue());

        Map<String, Object> restRow = jdbcTemplate.queryForMap(
                "SELECT status, remaining_qty FROM orders WHERE client_order_id = ?",
                "outage-rest-1");
        assertEquals("ACCEPTED", restRow.get("status"));
        assertEquals(12L, ((Number) restRow.get("remaining_qty")).longValue());

        Integer tradesAfter = jdbcTemplate.queryForObject("SELECT COUNT(*) FROM trades", Integer.class);
        assertEquals(tradesBefore + 1, tradesAfter);
        assertTrue(projector.isHealthy());
    }

    @Test
    @Order(4)
    void oversizedRejectedSymbolDoesNotStallProjector() throws Exception {
        // Bypass REST validation to verify defense-in-depth inside PostgresProjector against VARCHAR(32) overflow.
        EngineOutput rejected = engineRuntime.gateway()
                .submitOrder("direct-oversized-sym", "S".repeat(64), Side.BUY, OrderType.LIMIT, 100L, 10L)
                .get(5, java.util.concurrent.TimeUnit.SECONDS);
        assertEquals(OrderStatus.REJECTED, rejected.matchResult().status());

        // Subsequent valid order must still project cleanly without projector stalling.
        ResponseEntity<OrderResponse> valid = restTemplate.postForEntity(
                "/orders",
                new SubmitOrderRequest("pg-after-oversized", "GOOG", Side.BUY, OrderType.LIMIT, 15000L, 5L),
                OrderResponse.class);
        assertEquals(HttpStatus.CREATED, valid.getStatusCode());

        awaitProjectorSeq(engineRuntime.lastSeq(), 15_000L);
        assertTrue(projector.isHealthy());
        Integer count = jdbcTemplate.queryForObject(
                "SELECT COUNT(*) FROM orders WHERE client_order_id = ?", Integer.class, "pg-after-oversized");
        assertEquals(1, count);
    }

    private void awaitProjectorSeq(long targetSeq, long timeoutMs) throws InterruptedException {
        long deadline = System.currentTimeMillis() + timeoutMs;
        while (System.currentTimeMillis() < deadline) {
            if (projector.lastAppliedSeq() >= targetSeq) {
                return;
            }
            Thread.sleep(50);
        }
        assertTrue(
                projector.lastAppliedSeq() >= targetSeq,
                "Timed out waiting for projector seq " + targetSeq + ", got " + projector.lastAppliedSeq()
                        + ", lastError=" + projector.lastError());
    }
}
