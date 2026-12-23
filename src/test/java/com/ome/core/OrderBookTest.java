package com.ome.core;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.atomic.AtomicLong;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

class OrderBookTest {

    private OrderBook book;
    private AtomicLong tradeIds;

    @BeforeEach
    void setUp() {
        book = new OrderBook("AAPL");
        tradeIds = new AtomicLong(1);
    }

    @Test
    void workedExamplePartialFillAndRest() {
        MatchResult ask1 = book.matchLimit(1, 1, "ask-1", Side.SELL, 10005, 40, 100, tradeIds::getAndIncrement);
        MatchResult ask2 = book.matchLimit(2, 2, "ask-2", Side.SELL, 10006, 30, 101, tradeIds::getAndIncrement);
        assertEquals(OrderStatus.ACCEPTED, ask1.status());
        assertEquals(OrderStatus.ACCEPTED, ask2.status());

        List<LevelDelta> deltas = new ArrayList<>();
        List<Long> makerRemainingSeen = new ArrayList<>();
        MatchResult buy = book.matchLimit(
                3,
                3,
                "buy-1",
                Side.BUY,
                10006,
                100,
                102,
                tradeIds::getAndIncrement,
                deltas,
                (trade, makerRem, takerRem) -> makerRemainingSeen.add(makerRem));

        assertEquals(OrderStatus.PARTIALLY_FILLED, buy.status());
        assertEquals(70, buy.filledQuantity());
        assertEquals(30, buy.restingQuantity());
        assertEquals(0, buy.cancelledQuantity());
        assertEquals(2, buy.trades().size());

        Trade t1 = buy.trades().get(0);
        assertEquals(1, t1.tradeId());
        assertEquals(10005, t1.price());
        assertEquals(40, t1.quantity());
        assertEquals(3, t1.buyOrderId());
        assertEquals(1, t1.sellOrderId());
        assertEquals("ask-1", t1.sellClientOrderId());

        Trade t2 = buy.trades().get(1);
        assertEquals(2, t2.tradeId());
        assertEquals(10006, t2.price());
        assertEquals(30, t2.quantity());
        assertEquals(3, t2.buyOrderId());
        assertEquals(2, t2.sellOrderId());
        assertEquals("ask-2", t2.sellClientOrderId());

        assertEquals(List.of(0L, 0L), makerRemainingSeen);

        BookSnapshot snapshot = book.snapshot(3);
        assertTrue(snapshot.asks().isEmpty());
        assertEquals(1, snapshot.bids().size());
        assertEquals(new BookLevelSnapshot(10006, 30, 1), snapshot.bids().get(0));
        assertEquals(1, book.openOrderCount());

        assertEquals(List.of(
                new LevelDelta("AAPL", Side.SELL, 10005, 0, 0),
                new LevelDelta("AAPL", Side.SELL, 10006, 0, 0),
                new LevelDelta("AAPL", Side.BUY, 10006, 30, 1)), deltas);
    }

    @Test
    void enforcesStrictFifoAtSamePriceLevel() {
        book.matchLimit(1, 1, "s1", Side.SELL, 5000, 10, 1, tradeIds::getAndIncrement);
        book.matchLimit(2, 2, "s2", Side.SELL, 5000, 20, 2, tradeIds::getAndIncrement);
        book.matchLimit(3, 3, "s3", Side.SELL, 5000, 30, 3, tradeIds::getAndIncrement);

        MatchResult buy = book.matchLimit(4, 4, "b1", Side.BUY, 5000, 25, 4, tradeIds::getAndIncrement);
        assertEquals(OrderStatus.FILLED, buy.status());
        assertEquals(2, buy.trades().size());
        assertEquals(1, buy.trades().get(0).sellOrderId());
        assertEquals(10, buy.trades().get(0).quantity());
        assertEquals(2, buy.trades().get(1).sellOrderId());
        assertEquals(15, buy.trades().get(1).quantity());

        // Remaining: order 2 has 5 left ahead of order 3 (30)
        BookSnapshot afterFirst = book.snapshot(4);
        assertEquals(List.of(new BookLevelSnapshot(5000, 35, 2)), afterFirst.asks());

        MatchResult buy2 = book.matchLimit(5, 5, "b2", Side.BUY, 5000, 10, 5, tradeIds::getAndIncrement);
        assertEquals(2, buy2.trades().get(0).sellOrderId());
        assertEquals(5, buy2.trades().get(0).quantity());
        assertEquals(3, buy2.trades().get(1).sellOrderId());
        assertEquals(5, buy2.trades().get(1).quantity());

        BookSnapshot afterSecond = book.snapshot(5);
        assertEquals(List.of(new BookLevelSnapshot(5000, 25, 1)), afterSecond.asks());
    }

    @Test
    void enforcesPricePriorityForBidsAndAsks() {
        book.matchLimit(1, 1, "b1", Side.BUY, 100, 10, 1, tradeIds::getAndIncrement);
        book.matchLimit(2, 2, "b2", Side.BUY, 105, 10, 2, tradeIds::getAndIncrement);
        book.matchLimit(3, 3, "b3", Side.BUY, 102, 10, 3, tradeIds::getAndIncrement);

        MatchResult sell = book.matchLimit(4, 4, "s1", Side.SELL, 101, 25, 4, tradeIds::getAndIncrement);
        assertEquals(OrderStatus.PARTIALLY_FILLED, sell.status());
        assertEquals(20, sell.filledQuantity());
        assertEquals(5, sell.restingQuantity());
        assertEquals(105, sell.trades().get(0).price());
        assertEquals(102, sell.trades().get(1).price());
        assertEquals(100L, book.bestBidPrice());
        assertEquals(101L, book.bestAskPrice());
    }

    @Test
    void cancelsHeadMiddleTailAndSoleOrderAndPrunesEmptyLevels() {
        book.matchLimit(1, 1, "b1", Side.BUY, 100, 10, 1, tradeIds::getAndIncrement);
        book.matchLimit(2, 2, "b2", Side.BUY, 100, 20, 2, tradeIds::getAndIncrement);
        book.matchLimit(3, 3, "b3", Side.BUY, 100, 30, 3, tradeIds::getAndIncrement);

        List<LevelDelta> deltas = new ArrayList<>();
        CancelResult mid = book.cancel(4, 2, 4, deltas);
        assertTrue(mid.cancelled());
        assertEquals(20, mid.cancelledQuantity());
        assertEquals(0, mid.filledQuantity());
        assertEquals(new BookLevelSnapshot(100, 40, 2), book.snapshot(4).bids().get(0));

        CancelResult head = book.cancel(5, 1, 5, deltas);
        assertTrue(head.cancelled());
        assertEquals(new BookLevelSnapshot(100, 30, 1), book.snapshot(5).bids().get(0));

        CancelResult tailSole = book.cancel(6, 3, 6, deltas);
        assertTrue(tailSole.cancelled());
        assertEquals(0, book.bidLevelCount());
        assertEquals(0, book.openOrderCount());
        assertNull(book.bestBidPrice());
        assertEquals(new LevelDelta("AAPL", Side.BUY, 100, 0, 0), deltas.getLast());

        CancelResult unknown = book.cancel(7, 999, 7, deltas);
        assertFalse(unknown.cancelled());
        assertEquals("ORDER_NOT_FOUND", unknown.reason());

        CancelResult repeat = book.cancel(8, 3, 8, deltas);
        assertFalse(repeat.cancelled());
    }

    @Test
    void cancelAfterPartialFillReportsFilledAndCancelledQuantities() {
        book.matchLimit(1, 1, "s1", Side.SELL, 200, 50, 1, tradeIds::getAndIncrement);
        book.matchLimit(2, 2, "b1", Side.BUY, 200, 20, 2, tradeIds::getAndIncrement);

        CancelResult cancel = book.cancel(3, 1, 3);
        assertTrue(cancel.cancelled());
        assertEquals(50, cancel.originalQuantity());
        assertEquals(20, cancel.filledQuantity());
        assertEquals(30, cancel.cancelledQuantity());
        assertEquals(0, book.openOrderCount());

        // Already filled order cannot be cancelled
        assertFalse(book.cancel(4, 2, 4).cancelled());
    }

    @Test
    void marketOrderFillsCompletelyPartiallyOrCancelsOnEmptyBook() {
        MatchResult empty = book.matchMarket(1, 1, "m1", Side.BUY, 10, 1, tradeIds::getAndIncrement);
        assertEquals(OrderStatus.CANCELLED, empty.status());
        assertEquals(0, empty.filledQuantity());
        assertEquals(10, empty.cancelledQuantity());
        assertEquals(0, empty.restingQuantity());
        assertTrue(empty.trades().isEmpty());

        book.matchLimit(2, 2, "s1", Side.SELL, 100, 15, 2, tradeIds::getAndIncrement);
        book.matchLimit(3, 3, "s2", Side.SELL, 105, 10, 3, tradeIds::getAndIncrement);

        MatchResult partialMarket = book.matchMarket(4, 4, "m2", Side.BUY, 40, 4, tradeIds::getAndIncrement);
        assertEquals(OrderStatus.CANCELLED, partialMarket.status());
        assertEquals(25, partialMarket.filledQuantity());
        assertEquals(15, partialMarket.cancelledQuantity());
        assertEquals(0, partialMarket.restingQuantity());
        assertEquals(0, book.askLevelCount());
        assertEquals(0, book.bidLevelCount());

        book.matchLimit(5, 5, "b1", Side.BUY, 99, 20, 5, tradeIds::getAndIncrement);
        MatchResult fullMarket = book.matchMarket(6, 6, "m3", Side.SELL, 20, 6, tradeIds::getAndIncrement);
        assertEquals(OrderStatus.FILLED, fullMarket.status());
        assertEquals(20, fullMarket.filledQuantity());
        assertEquals(0, fullMarket.cancelledQuantity());
        assertEquals(0, book.openOrderCount());
    }

    @Test
    void rejectsInvalidArguments() {
        assertThrows(IllegalArgumentException.class, () -> new OrderBook(" "));
        assertThrows(IllegalArgumentException.class,
                () -> book.matchLimit(1, 1, "x", Side.BUY, 0, 10, 1, tradeIds::getAndIncrement));
        assertThrows(IllegalArgumentException.class,
                () -> book.matchLimit(1, 1, "x", Side.BUY, 100, 0, 1, tradeIds::getAndIncrement));
        assertThrows(IllegalArgumentException.class,
                () -> book.matchMarket(1, 1, "x", Side.BUY, -5, 1, tradeIds::getAndIncrement));
    }

    @Test
    void rejectsDuplicateRestingOrderIdWithoutCorruptingBook() {
        book.matchLimit(1, 1, "b1", Side.BUY, 100, 10, 1, tradeIds::getAndIncrement);

        assertThrows(IllegalArgumentException.class,
                () -> book.matchLimit(2, 1, "b2", Side.BUY, 101, 20, 2, tradeIds::getAndIncrement));

        assertEquals(1, book.openOrderCount());
        assertEquals(1, book.bidLevelCount());
        assertEquals(100L, book.bestBidPrice());
        assertEquals(List.of(new BookLevelSnapshot(100, 10, 1)), book.snapshot(1).bids());
    }

    @Test
    void rejectsNullSideWithoutMutatingBook() {
        book.matchLimit(1, 1, "s1", Side.SELL, 100, 10, 1, tradeIds::getAndIncrement);

        assertThrows(IllegalArgumentException.class,
                () -> book.matchLimit(2, 2, "b1", null, 100, 5, 2, tradeIds::getAndIncrement));
        assertThrows(IllegalArgumentException.class,
                () -> book.matchMarket(2, 2, "m1", null, 5, 2, tradeIds::getAndIncrement));

        assertEquals(1, book.openOrderCount());
        assertEquals(List.of(new BookLevelSnapshot(100, 10, 1)), book.snapshot(1).asks());
    }

    @Test
    void rejectsNullTradeIdSupplierBeforeMutatingBook() {
        book.matchLimit(1, 1, "s1", Side.SELL, 100, 10, 1, tradeIds::getAndIncrement);

        // Crossing limit order must not partially fill or remove maker when supplier is null.
        assertThrows(IllegalArgumentException.class,
                () -> book.matchLimit(2, 2, "b1", Side.BUY, 100, 10, 2, null));
        // Non-crossing limit order and market order must fail eagerly as well.
        assertThrows(IllegalArgumentException.class,
                () -> book.matchLimit(3, 3, "b2", Side.BUY, 90, 5, 3, null));
        assertThrows(IllegalArgumentException.class,
                () -> book.matchMarket(4, 4, "m1", Side.BUY, 10, 4, null));

        assertEquals(1, book.openOrderCount());
        assertEquals(List.of(new BookLevelSnapshot(100, 10, 1)), book.snapshot(1).asks());
    }

    @Test
    void rejectsInvalidClientOrderIdentifiers() {
        assertThrows(IllegalArgumentException.class,
                () -> book.matchLimit(1, 1, null, Side.BUY, 100, 10, 1, tradeIds::getAndIncrement));
        assertThrows(IllegalArgumentException.class,
                () -> book.matchLimit(1, 1, "   ", Side.BUY, 100, 10, 1, tradeIds::getAndIncrement));
        assertThrows(IllegalArgumentException.class,
                () -> book.matchMarket(1, 1, null, Side.BUY, 10, 1, tradeIds::getAndIncrement));
        assertThrows(IllegalArgumentException.class,
                () -> book.matchMarket(1, 1, "", Side.BUY, 10, 1, tradeIds::getAndIncrement));
        assertEquals(0, book.openOrderCount());
    }

    @Test
    void rejectsRepeatedAndOutOfOrderSequenceNumbers() {
        book.matchLimit(10, 1, "b1", Side.BUY, 100, 10, 1, tradeIds::getAndIncrement);

        // Repeated seq
        assertThrows(IllegalArgumentException.class,
                () -> book.matchLimit(10, 2, "b2", Side.BUY, 101, 10, 2, tradeIds::getAndIncrement));
        // Decreasing seq
        assertThrows(IllegalArgumentException.class,
                () -> book.matchLimit(9, 2, "b2", Side.BUY, 101, 10, 2, tradeIds::getAndIncrement));
        assertThrows(IllegalArgumentException.class,
                () -> book.matchMarket(9, 2, "m1", Side.SELL, 5, 2, tradeIds::getAndIncrement));
        assertThrows(IllegalArgumentException.class,
                () -> book.cancel(9, 1, 2));
        assertThrows(IllegalArgumentException.class,
                () -> book.cancel(10, 1, 2));

        // Strictly increasing seq (including gaps across symbols) succeeds.
        assertEquals(OrderStatus.ACCEPTED,
                book.matchLimit(15, 2, "b2", Side.BUY, 101, 5, 3, tradeIds::getAndIncrement).status());
        assertTrue(book.cancel(20, 1, 4).cancelled());
        assertEquals(1, book.openOrderCount());
    }
}
