package com.ome.engine;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.ome.core.BookSnapshot;
import com.ome.core.MatchResult;
import com.ome.core.OrderStatus;
import com.ome.core.OrderType;
import com.ome.core.Side;
import com.ome.journal.FlushPolicy;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class EngineConcurrencyTest {

    @TempDir
    Path tempDir;

    @Test
    void handlesConcurrentSubmitsWithZeroLostOrdersAndExactConservation() throws Exception {
        Path journalPath = tempDir.resolve("concurrent.wal");
        EngineConfig config = new EngineConfig(
                journalPath,
                FlushPolicy.NO_FSYNC,
                32_768,
                32_768,
                32_768,
                256);

        int threads = 16;
        int ordersPerThread = 700; // 11,200 orders total
        int totalOrders = threads * ordersPerThread;

        List<CompletableFuture<EngineOutput>> allFutures = new CopyOnWriteArrayList<>();
        Set<Long> seenSeqs = Collections.synchronizedSet(new HashSet<>());
        AtomicLong totalBuyQty = new AtomicLong();
        AtomicLong totalSellQty = new AtomicLong();
        AtomicLong filledBuyQty = new AtomicLong();
        AtomicLong filledSellQty = new AtomicLong();
        AtomicLong totalCancelledMarketQty = new AtomicLong();

        try (EngineRuntime runtime = new EngineRuntime(config)) {
            runtime.start();

            CountDownLatch startGate = new CountDownLatch(1);
            CountDownLatch doneGate = new CountDownLatch(threads);
            ExecutorService pool = Executors.newFixedThreadPool(threads);
            try {
                for (int t = 0; t < threads; t++) {
                    final int threadId = t;
                    pool.submit(() -> {
                        try {
                            startGate.await();
                            for (int i = 0; i < ordersPerThread; i++) {
                                Side side = (i + threadId) % 2 == 0 ? Side.BUY : Side.SELL;
                                OrderType type = (i % 10 == 0) ? OrderType.MARKET : OrderType.LIMIT;
                                long price = type == OrderType.LIMIT ? 10000 + ((i + threadId) % 11) : 0L;
                                long qty = 1 + (i % 5);
                                String clientOrderId = "t" + threadId + "-o" + i;

                                if (side == Side.BUY) {
                                    totalBuyQty.addAndGet(qty);
                                } else {
                                    totalSellQty.addAndGet(qty);
                                }

                                CompletableFuture<EngineOutput> f = runtime.gateway().submitOrder(
                                        clientOrderId, "MSFT", side, type, price, qty);
                                allFutures.add(f);
                            }
                        } catch (Exception e) {
                            throw new RuntimeException(e);
                        } finally {
                            doneGate.countDown();
                        }
                    });
                }

                startGate.countDown();
                assertTrue(doneGate.await(30, TimeUnit.SECONDS), "Submitter threads timed out");
            } finally {
                pool.shutdown();
                pool.awaitTermination(10, TimeUnit.SECONDS);
            }

            assertEquals(totalOrders, allFutures.size());
            long totalTradeFillQty = 0L;
            long restingBuyQty = 0L;
            long restingSellQty = 0L;

            for (CompletableFuture<EngineOutput> future : allFutures) {
                EngineOutput output = future.get(30, TimeUnit.SECONDS);
                assertTrue(seenSeqs.add(output.seq()), "Duplicate seq detected: " + output.seq());
                MatchResult mr = output.matchResult();
                assertFalse(mr.duplicate());
                assertEquals(mr.orderId(), mr.seq());

                for (var trade : mr.trades()) {
                    totalTradeFillQty += trade.quantity();
                }
                if (mr.side() == Side.BUY) {
                    filledBuyQty.addAndGet(mr.filledQuantity());
                } else {
                    filledSellQty.addAndGet(mr.filledQuantity());
                }
                totalCancelledMarketQty.addAndGet(mr.cancelledQuantity());
            }

            // Monotonic gap-free sequence numbers 1..totalOrders
            assertEquals(totalOrders, seenSeqs.size());
            assertEquals(totalOrders, runtime.lastSeq());
            assertTrue(runtime.matcherThreadId() > 0);
            assertEquals(0, runtime.gateway().pendingCount());

            BookSnapshot snap = runtime.readModel().getBookSnapshot("MSFT");
            for (var level : snap.bids()) {
                restingBuyQty += level.totalQuantity();
            }
            for (var level : snap.asks()) {
                restingSellQty += level.totalQuantity();
            }

            // Exact quantity conservation across taker fills, maker fills, resting qty, and cancelled market qty:
            // Note: sum of resting + total cancelled + 2 * totalTradeFillQty == totalBuyQty + totalSellQty
            long lhs = restingBuyQty + restingSellQty + totalCancelledMarketQty.get() + (2L * totalTradeFillQty);
            long rhs = totalBuyQty.get() + totalSellQty.get();
            assertEquals(rhs, lhs, "Quantity conservation violated");
        }
    }

    @Test
    void duplicateClientOrderIdReturnsOriginalResultWithoutMatchingTwice() throws Exception {
        Path journalPath = tempDir.resolve("idempotent.wal");
        try (EngineRuntime runtime = new EngineRuntime(EngineConfig.defaults(journalPath))) {
            runtime.start();

            EngineOutput ask = runtime.gateway()
                    .submitOrder("ask-1", "AAPL", Side.SELL, OrderType.LIMIT, 10005, 40)
                    .get(5, TimeUnit.SECONDS);
            assertEquals(OrderStatus.ACCEPTED, ask.matchResult().status());

            EngineOutput firstBuy = runtime.gateway()
                    .submitOrder("buy-1", "AAPL", Side.BUY, OrderType.LIMIT, 10005, 40)
                    .get(5, TimeUnit.SECONDS);
            assertEquals(OrderStatus.FILLED, firstBuy.matchResult().status());
            assertFalse(firstBuy.duplicate());
            assertEquals(1, firstBuy.matchResult().trades().size());

            // Put fresh liquidity that must NOT be matched by the duplicate retry
            runtime.gateway()
                    .submitOrder("ask-2", "AAPL", Side.SELL, OrderType.LIMIT, 10005, 40)
                    .get(5, TimeUnit.SECONDS);

            EngineOutput retryBuy = runtime.gateway()
                    .submitOrder("buy-1", "AAPL", Side.BUY, OrderType.LIMIT, 10005, 40)
                    .get(5, TimeUnit.SECONDS);
            assertTrue(retryBuy.duplicate());
            assertTrue(retryBuy.matchResult().duplicate());
            assertEquals(firstBuy.matchResult().orderId(), retryBuy.matchResult().orderId());
            assertEquals(firstBuy.matchResult().filledQuantity(), retryBuy.matchResult().filledQuantity());
            assertEquals(firstBuy.matchResult().trades(), retryBuy.matchResult().trades());
            assertTrue(retryBuy.events().isEmpty());

            // ask-2 must still be completely untouched on the book
            BookSnapshot book = runtime.readModel().getBookSnapshot("AAPL");
            assertEquals(1, book.asks().size());
            assertEquals(40, book.asks().get(0).totalQuantity());
        }
    }

    @Test
    void throwsQueueFullExceptionWhenInboundQueueIsAtCapacity() throws Exception {
        Path journalPath = tempDir.resolve("full.wal");
        EngineConfig tinyConfig = new EngineConfig(
                journalPath,
                FlushPolicy.FSYNC_EVERY_BATCH,
                1,
                1,
                16,
                1);

        // Use an unstarted runtime so sequencer never drains the 1-slot queue
        try (EngineRuntime runtime = new EngineRuntime(tinyConfig)) {
            runtime.gateway().submitOrder("first", "AAPL", Side.BUY, OrderType.LIMIT, 100, 10);
            assertThrows(QueueFullException.class, () ->
                    runtime.gateway().submitOrder("second", "AAPL", Side.BUY, OrderType.LIMIT, 100, 10));
            assertEquals(1, runtime.gateway().pendingCount());
        }
    }

    @Test
    void cancelThroughPipelineRemovesRestingOrder() throws Exception {
        Path journalPath = tempDir.resolve("cancel.wal");
        try (EngineRuntime runtime = new EngineRuntime(EngineConfig.defaults(journalPath))) {
            runtime.start();

            EngineOutput submit = runtime.gateway()
                    .submitOrder("rest-1", "GOOG", Side.BUY, OrderType.LIMIT, 15000, 25)
                    .get(5, TimeUnit.SECONDS);
            long orderId = submit.matchResult().orderId();

            EngineOutput cancel = runtime.gateway()
                    .cancelOrder(orderId)
                    .get(5, TimeUnit.SECONDS);
            assertTrue(cancel.cancelResult().cancelled());
            assertEquals(25, cancel.cancelResult().cancelledQuantity());
            assertTrue(runtime.readModel().getBookSnapshot("GOOG").bids().isEmpty());
            assertEquals(OrderStatus.CANCELLED, runtime.readModel().getOrder("rest-1").status());
        }
    }
}
