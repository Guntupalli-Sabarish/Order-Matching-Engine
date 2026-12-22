package com.ome.engine;

import com.ome.core.BookLevelSnapshot;
import com.ome.core.BookSnapshot;
import com.ome.core.CancelResult;
import com.ome.core.LevelDelta;
import com.ome.core.MatchResult;
import com.ome.core.OrderStatus;
import com.ome.core.Side;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentSkipListMap;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Lock-free/non-blocking read model updated strictly by the single outbound dispatcher thread
 * (and during startup replay before serving requests).
 *
 * <p>Allows {@code GET /books/{symbol}} and {@code GET /orders/{clientOrderId}} to read state
 * without ever blocking or touching the matching thread.
 */
public final class ReadModel {

    private static final class SymbolBookView {
        private final ConcurrentSkipListMap<Long, BookLevelSnapshot> bids =
                new ConcurrentSkipListMap<>(Comparator.reverseOrder());
        private final ConcurrentSkipListMap<Long, BookLevelSnapshot> asks =
                new ConcurrentSkipListMap<>();
        private final AtomicLong lastSeq = new AtomicLong(0L);

        void applyDelta(LevelDelta delta, long seq) {
            ConcurrentSkipListMap<Long, BookLevelSnapshot> sideMap = delta.side() == Side.BUY ? bids : asks;
            if (delta.newTotalQuantity() <= 0 || delta.newOrderCount() <= 0) {
                sideMap.remove(delta.price());
            } else {
                sideMap.put(delta.price(), new BookLevelSnapshot(
                        delta.price(), delta.newTotalQuantity(), delta.newOrderCount()));
            }
            lastSeq.accumulateAndGet(seq, Math::max);
        }

        BookSnapshot snapshot(String symbol, long globalSeq) {
            List<BookLevelSnapshot> bidList = new ArrayList<>(bids.values());
            List<BookLevelSnapshot> askList = new ArrayList<>(asks.values());
            long seq = Math.max(lastSeq.get(), globalSeq);
            return new BookSnapshot(symbol, seq, bidList, askList);
        }
    }

    private final ConcurrentHashMap<String, SymbolBookView> books = new ConcurrentHashMap<>();
    private final ConcurrentHashMap<String, OrderStateView> ordersByClientId = new ConcurrentHashMap<>();
    private final ConcurrentHashMap<Long, String> clientIdByOrderId = new ConcurrentHashMap<>();
    private final AtomicLong lastAppliedSeq = new AtomicLong(0L);

    public void apply(EngineOutput output) {
        if (output.duplicate()) {
            return;
        }
        long seq = output.seq();

        for (LevelDelta delta : output.levelDeltas()) {
            books.computeIfAbsent(delta.symbol(), ignored -> new SymbolBookView()).applyDelta(delta, seq);
        }

        if (output.isSubmit()) {
            MatchResult mr = output.matchResult();
            OrderStateView takerView = new OrderStateView(
                    mr.orderId(),
                    mr.clientOrderId(),
                    mr.symbol(),
                    mr.side(),
                    mr.type(),
                    mr.price(),
                    mr.originalQuantity(),
                    mr.filledQuantity(),
                    mr.restingQuantity(),
                    mr.cancelledQuantity(),
                    mr.status(),
                    mr.seq(),
                    mr.seq(),
                    mr.timestamp(),
                    mr.rejectReason(),
                    mr.trades());
            ordersByClientId.put(mr.clientOrderId(), takerView);
            clientIdByOrderId.put(mr.orderId(), mr.clientOrderId());

            for (EngineEvent event : output.events()) {
                if (event instanceof EngineEvent.TradeEvent te) {
                    updateMakerAfterTrade(te);
                }
            }
        } else if (output.isCancel()) {
            CancelResult cr = output.cancelResult();
            if (cr.cancelled() && cr.clientOrderId() != null) {
                ordersByClientId.computeIfPresent(cr.clientOrderId(), (id, existing) -> new OrderStateView(
                        existing.orderId(),
                        existing.clientOrderId(),
                        existing.symbol(),
                        existing.side(),
                        existing.type(),
                        existing.price(),
                        existing.originalQuantity(),
                        existing.filledQuantity(),
                        0L,
                        cr.cancelledQuantity(),
                        OrderStatus.CANCELLED,
                        existing.createdSeq(),
                        cr.seq(),
                        existing.timestamp(),
                        existing.rejectReason(),
                        existing.trades()));
            }
        }

        lastAppliedSeq.accumulateAndGet(seq, Math::max);
    }

    private void updateMakerAfterTrade(EngineEvent.TradeEvent te) {
        String makerClientOrderId = te.makerClientOrderId();
        ordersByClientId.computeIfPresent(makerClientOrderId, (id, existing) -> {
            long newFilled = existing.filledQuantity() + te.trade().quantity();
            long newRemaining = te.makerRemainingQuantity();
            OrderStatus newStatus = newRemaining == 0 ? OrderStatus.FILLED : OrderStatus.PARTIALLY_FILLED;
            List<com.ome.core.Trade> updatedTrades = new ArrayList<>(existing.trades().size() + 1);
            updatedTrades.addAll(existing.trades());
            updatedTrades.add(te.trade());
            return new OrderStateView(
                    existing.orderId(),
                    existing.clientOrderId(),
                    existing.symbol(),
                    existing.side(),
                    existing.type(),
                    existing.price(),
                    existing.originalQuantity(),
                    newFilled,
                    newRemaining,
                    existing.cancelledQuantity(),
                    newStatus,
                    existing.createdSeq(),
                    te.seq(),
                    existing.timestamp(),
                    existing.rejectReason(),
                    updatedTrades);
        });
    }

    public OrderStateView getOrder(String clientOrderId) {
        return ordersByClientId.get(clientOrderId);
    }

    public OrderStateView getOrderById(long orderId) {
        String clientOrderId = clientIdByOrderId.get(orderId);
        return clientOrderId == null ? null : ordersByClientId.get(clientOrderId);
    }

    public BookSnapshot getBookSnapshot(String symbol) {
        SymbolBookView view = books.get(symbol);
        long globalSeq = lastAppliedSeq.get();
        if (view == null) {
            return new BookSnapshot(symbol, globalSeq, List.of(), List.of());
        }
        return view.snapshot(symbol, globalSeq);
    }

    public long lastAppliedSeq() {
        return lastAppliedSeq.get();
    }

    public Map<String, BookSnapshot> allSnapshots() {
        long globalSeq = lastAppliedSeq.get();
        ConcurrentHashMap<String, BookSnapshot> result = new ConcurrentHashMap<>();
        books.forEach((sym, view) -> result.put(sym, view.snapshot(sym, globalSeq)));
        return result;
    }
}
