package com.ome.engine;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.ome.core.BookSnapshot;
import com.ome.core.MatchResult;
import com.ome.core.OrderLimits;
import com.ome.core.OrderNode;
import com.ome.core.OrderStatus;
import com.ome.core.OrderType;
import com.ome.core.PriceLevel;
import com.ome.core.Side;
import com.ome.journal.FlushPolicy;
import java.nio.file.Path;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class EngineHardeningTest {

    @TempDir
    Path tempDir;

    @Test
    void deadSequencerStopsGatewayFailsPendingAndReportsUnhealthy() throws Exception {
        Path journalPath = tempDir.resolve("dead-seq.wal");
        EngineConfig config = new EngineConfig(
                journalPath, FlushPolicy.NO_FSYNC, 128, 128, 128, 1);

        AtomicInteger clockCalls = new AtomicInteger(0);
        try (EngineRuntime runtime = new EngineRuntime(config, () -> {
            if (clockCalls.incrementAndGet() >= 2) {
                throw new IllegalStateException("simulated sequencer failure");
            }
            return 1_000L;
        })) {
            runtime.start();
            assertTrue(runtime.isHealthy());

            // First order succeeds normally.
            EngineOutput first = runtime.gateway()
                    .submitOrder("ok-1", "AAPL", Side.BUY, OrderType.LIMIT, 100, 10)
                    .get(5, TimeUnit.SECONDS);
            assertEquals(OrderStatus.ACCEPTED, first.matchResult().status());

            // Second order crashes the sequencer thread; it may fail either synchronously during enqueue
            // (if sequencer fails before enqueue returns) or asynchronously via the returned future.
            boolean failedWithUnavailable = false;
            try {
                CompletableFuture<EngineOutput> failing = runtime.gateway()
                        .submitOrder("boom-2", "AAPL", Side.BUY, OrderType.LIMIT, 100, 10);
                ExecutionException execEx = assertThrows(
                        ExecutionException.class, () -> failing.get(5, TimeUnit.SECONDS));
                assertInstanceOf(EngineUnavailableException.class, execEx.getCause());
                failedWithUnavailable = true;
            } catch (EngineUnavailableException ex) {
                failedWithUnavailable = true;
            }
            assertTrue(failedWithUnavailable);

            assertFalse(runtime.isHealthy());
            assertNotNull(runtime.fatalFailure());

            // Subsequent submissions MUST be rejected immediately instead of filling the queue.
            assertThrows(EngineUnavailableException.class, () ->
                    runtime.gateway().submitOrder("after-crash", "AAPL", Side.BUY, OrderType.LIMIT, 100, 10));
            assertThrows(EngineUnavailableException.class, () ->
                    runtime.gateway().cancelOrder(1L));
            assertEquals(0, runtime.gateway().pendingCount());
        }
    }

    @Test
    void matcherAndOutboundFatalFailureMarksEngineUnhealthyAndRejectsOrders() throws Exception {
        Path journalPath = tempDir.resolve("fatal-matcher.wal");
        try (EngineRuntime runtime = new EngineRuntime(EngineConfig.defaults(journalPath))) {
            runtime.start();
            assertTrue(runtime.isHealthy());

            runtime.onFatalFailure("matcher", new RuntimeException("simulated matcher crash"));

            assertFalse(runtime.isHealthy());
            assertNotNull(runtime.fatalFailure());
            assertTrue(runtime.fatalFailure().getMessage().contains("matcher"));
            assertThrows(EngineUnavailableException.class, () ->
                    runtime.gateway().submitOrder("rejected-after-crash", "AAPL", Side.BUY, OrderType.LIMIT, 100, 10));
        }
    }

    @Test
    void rejectsOverflowQuantityAndPriceCapsAndPreventsSilentLevelOverflow() throws Exception {
        Path journalPath = tempDir.resolve("caps.wal");
        try (EngineRuntime runtime = new EngineRuntime(EngineConfig.defaults(journalPath))) {
            runtime.start();

            EngineOutput hugeQty = runtime.gateway()
                    .submitOrder("huge-qty", "AAPL", Side.SELL, OrderType.LIMIT, 100, Long.MAX_VALUE)
                    .get(5, TimeUnit.SECONDS);
            assertEquals(OrderStatus.REJECTED, hugeQty.matchResult().status());

            EngineOutput overCapQty = runtime.gateway()
                    .submitOrder("over-qty", "AAPL", Side.SELL, OrderType.LIMIT, 100, OrderLimits.MAX_QUANTITY + 1)
                    .get(5, TimeUnit.SECONDS);
            assertEquals(OrderStatus.REJECTED, overCapQty.matchResult().status());

            EngineOutput overCapPrice = runtime.gateway()
                    .submitOrder("over-price", "AAPL", Side.SELL, OrderType.LIMIT, OrderLimits.MAX_PRICE + 1, 10)
                    .get(5, TimeUnit.SECONDS);
            assertEquals(OrderStatus.REJECTED, overCapPrice.matchResult().status());

            // Book remains empty and consistent.
            BookSnapshot book = runtime.readModel().getBookSnapshot("AAPL");
            assertTrue(book.asks().isEmpty());
        }

        // Direct PriceLevel guard prevents silent wraparound even if invoked directly.
        PriceLevel level = new PriceLevel(100L);
        level.addLast(new OrderNode(1, "a", "AAPL", Side.SELL, 100L, Long.MAX_VALUE, Long.MAX_VALUE, 1, 1));
        assertThrows(ArithmeticException.class, () ->
                level.addLast(new OrderNode(2, "b", "AAPL", Side.SELL, 100L, 1L, 1L, 2, 2)));
    }

    @Test
    void reusedClientOrderIdWithDifferentParametersReturnsConflictWithoutTouchingOriginal() throws Exception {
        Path journalPath = tempDir.resolve("conflict.wal");
        try (EngineRuntime runtime = new EngineRuntime(EngineConfig.defaults(journalPath))) {
            runtime.start();

            EngineOutput original = runtime.gateway()
                    .submitOrder("order-1", "AAPL", Side.BUY, OrderType.LIMIT, 10, 5)
                    .get(5, TimeUnit.SECONDS);
            assertEquals(OrderStatus.ACCEPTED, original.matchResult().status());

            // Same clientOrderId with different side/price/qty -> CONFLICT, not duplicate!
            EngineOutput conflict = runtime.gateway()
                    .submitOrder("order-1", "AAPL", Side.SELL, OrderType.LIMIT, 99, 500)
                    .get(5, TimeUnit.SECONDS);
            assertFalse(conflict.duplicate());
            assertTrue(conflict.matchResult().isConflict());
            assertEquals(OrderStatus.REJECTED, conflict.matchResult().status());
            assertEquals(MatchResult.CLIENT_ORDER_ID_CONFLICT, conflict.matchResult().rejectReason());

            // Original order and book state remain completely unchanged.
            OrderStateView stored = runtime.readModel().getOrder("order-1");
            assertEquals(Side.BUY, stored.side());
            assertEquals(10L, stored.price());
            assertEquals(5L, stored.originalQuantity());
            assertEquals(OrderStatus.ACCEPTED, stored.status());
            assertTrue(runtime.readModel().getBookSnapshot("AAPL").asks().isEmpty());
            assertEquals(1, runtime.readModel().getBookSnapshot("AAPL").bids().size());

            // Exact retry with original parameters still returns duplicate=true.
            EngineOutput exactRetry = runtime.gateway()
                    .submitOrder("order-1", "AAPL", Side.BUY, OrderType.LIMIT, 10, 5)
                    .get(5, TimeUnit.SECONDS);
            assertTrue(exactRetry.duplicate());
            assertEquals(original.matchResult().orderId(), exactRetry.matchResult().orderId());
        }
    }

    @Test
    void rejectsNulAndControlCharactersInIdentifiers() throws Exception {
        Path journalPath = tempDir.resolve("chars.wal");
        try (EngineRuntime runtime = new EngineRuntime(EngineConfig.defaults(journalPath))) {
            runtime.start();

            EngineOutput nulId = runtime.gateway()
                    .submitOrder("bad\u0000id", "AAPL", Side.BUY, OrderType.LIMIT, 100, 10)
                    .get(5, TimeUnit.SECONDS);
            assertEquals(OrderStatus.REJECTED, nulId.matchResult().status());

            EngineOutput ctrlSym = runtime.gateway()
                    .submitOrder("ok-ctrl", "AA\nPL", Side.BUY, OrderType.LIMIT, 100, 10)
                    .get(5, TimeUnit.SECONDS);
            assertEquals(OrderStatus.REJECTED, ctrlSym.matchResult().status());
        }
    }

    @Test
    void readModelRecordsManySmallFillsWithoutQuadraticSlowdown() throws Exception {
        Path journalPath = tempDir.resolve("many-fills.wal");
        EngineConfig config = new EngineConfig(journalPath, FlushPolicy.NO_FSYNC, 8192, 8192, 8192, 256);
        try (EngineRuntime runtime = new EngineRuntime(config)) {
            runtime.start();

            int fills = 2_000;
            runtime.gateway()
                    .submitOrder("whale-ask", "AAPL", Side.SELL, OrderType.LIMIT, 100, fills)
                    .get(5, TimeUnit.SECONDS);

            CompletableFuture<EngineOutput> last = null;
            for (int i = 0; i < fills; i++) {
                last = runtime.gateway().submitOrder("buy-" + i, "AAPL", Side.BUY, OrderType.LIMIT, 100, 1);
            }
            assertNotNull(last);
            last.get(15, TimeUnit.SECONDS);

            OrderStateView whale = runtime.readModel().getOrder("whale-ask");
            assertEquals(OrderStatus.FILLED, whale.status());
            assertEquals(fills, whale.filledQuantity());
            assertEquals(0L, whale.remainingQuantity());
            assertEquals(fills, whale.trades().size());
        }
    }
}
