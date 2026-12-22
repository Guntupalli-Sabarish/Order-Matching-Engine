package com.ome.api;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;

import com.ome.core.OrderStatus;
import com.ome.core.OrderType;
import com.ome.core.Side;
import com.ome.engine.EngineConfig;
import com.ome.engine.EngineRuntime;
import com.ome.journal.FlushPolicy;
import java.nio.file.Path;
import java.util.List;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.context.TestConfiguration;
import org.springframework.boot.test.web.client.TestRestTemplate;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Primary;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;

@SpringBootTest(
        webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT,
        properties = {
            "ome.projection.enabled=false",
            "ome.feed.enabled=false",
            "ome.api.request-timeout-ms=80",
            "spring.main.allow-bean-definition-overriding=true"
        })
class OrderApiBackpressureTest {

    @TempDir
    static Path tempDir;

    @TestConfiguration
    static class PausedTinyEngineConfig {
        @Bean(destroyMethod = "close")
        @Primary
        EngineRuntime engineRuntime(List<EngineOutputListener> listeners) {
            EngineConfig config = new EngineConfig(
                    tempDir.resolve("backpressure.wal"),
                    FlushPolicy.NO_FSYNC,
                    1,
                    1,
                    16,
                    1);
            EngineRuntime runtime = new EngineRuntime(config);
            for (EngineOutputListener listener : listeners) {
                runtime.addOutboundListener(listener);
            }
            // Intentionally do NOT call start() yet so the 1-slot queue fills and triggers 202 and 503 deterministically.
            return runtime;
        }
    }

    @Autowired
    private TestRestTemplate restTemplate;

    @Autowired
    private EngineRuntime engineRuntime;

    @Test
    void returns202OnTimeout503WhenQueueFullAndStatusEndpointCompletesAfterDrain() throws Exception {
        // First order enters the 1-slot queue, waits 80ms, and returns 202 Accepted with statusUrl.
        ResponseEntity<AcceptedTimeoutResponse> first = restTemplate.postForEntity(
                "/orders",
                new SubmitOrderRequest("slow-1", "TSLA", Side.BUY, OrderType.LIMIT, 25000L, 10L),
                AcceptedTimeoutResponse.class);
        assertEquals(HttpStatus.ACCEPTED, first.getStatusCode());
        assertNotNull(first.getBody());
        assertEquals("PENDING", first.getBody().status());
        assertEquals("/orders/slow-1", first.getBody().statusUrl());

        // Second order hits the full 1-slot queue and immediately returns 503 Service Unavailable.
        ResponseEntity<ErrorResponse> second = restTemplate.postForEntity(
                "/orders",
                new SubmitOrderRequest("overflow-2", "TSLA", Side.BUY, OrderType.LIMIT, 25000L, 10L),
                ErrorResponse.class);
        assertEquals(HttpStatus.SERVICE_UNAVAILABLE, second.getStatusCode());
        assertEquals("QUEUE_FULL", second.getBody().error());

        // Now start the engine so the queued command drains and completes.
        engineRuntime.start();

        long deadline = System.currentTimeMillis() + 5_000L;
        ResponseEntity<OrderResponse> status = null;
        while (System.currentTimeMillis() < deadline) {
            status = restTemplate.getForEntity(first.getBody().statusUrl(), OrderResponse.class);
            if (status.getStatusCode() == HttpStatus.OK) {
                break;
            }
            Thread.sleep(25);
        }
        assertNotNull(status);
        assertEquals(HttpStatus.OK, status.getStatusCode());
        assertEquals(OrderStatus.ACCEPTED, status.getBody().status());
        assertEquals("slow-1", status.getBody().clientOrderId());
        assertEquals(10L, status.getBody().restingQuantity());
    }
}
