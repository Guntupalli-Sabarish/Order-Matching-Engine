package com.ome.engine;

import com.ome.core.BookLevelSnapshot;
import com.ome.core.BookSnapshot;
import com.ome.core.CancelResult;
import com.ome.core.LevelDelta;
import com.ome.core.MatchResult;
import com.ome.core.OrderStatus;
import com.ome.core.OrderType;
import com.ome.core.Side;
import com.ome.core.Trade;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentSkipListMap;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Non-blocking read model updated strictly by the single outbound dispatcher thread
 * (and during startup replay before serving requests).
 *
 * <p>Allows {@code GET /books/{symbol}} and {@code GET /orders/{clientOrderId}} to read state
 * without ever blocking or touching the matching thread. Per-order fills append in O(1) amortized
 * time instead of copying the trade list on every fill.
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

        // Seqlock: single writer; version is odd while a write is in progress.
        private final AtomicLong version = new AtomicLong(0L);

        void beginWrite() {
            version.incrementAndGet();
        }

        void endWrite() {
            version.incrementAndGet();
        }

        BookSnapshot snapshot(String symbol, long globalSeq) {
            while (true) {
                long v1 = version.get();
                if ((v1 & 1L) != 0) {
                    Thread.onSpinWait();
                    continue;
                }
                List<BookLevelSnapshot> bidList = new ArrayList<>(bids.values());
                List<BookLevelSnapshot> askList = new ArrayList<>(asks.values());
                long seq = Math.max(lastSeq.get(), globalSeq);
                if (version.get() == v1) {
                    return new BookSnapshot(symbol, seq, bidList, askList);
                }
            }
        }
    }

    /**
     * Mutable internal order record synchronized per order: single writer (outbound thread) appends
     * fills in O(1), readers take a consistent immutable {@link OrderStateView} snapshot.
     */
    private static final class MutableOrderState {
        private final long orderId;
        private final String clientOrderId;
        private final String symbol;
        private final Side side;
        private final OrderType type;
        private final long price;
        private final long originalQuantity;
        private final long createdSeq;
        private final long timestamp;
        private final String rejectReason;

        private long filledQuantity;
        private long remainingQuantity;
        private long cancelledQuantity;
        private OrderStatus status;
        private long lastSeq;
        private final ArrayList<Trade> trades;

        MutableOrderState(MatchResult mr) {
            this.orderId = mr.orderId();
            this.clientOrderId = mr.clientOrderId();
            this.symbol = mr.symbol();
            this.side = mr.side();
            this.type = mr.type();
            this.price = mr.price();
            this.originalQuantity = mr.originalQuantity();
            this.filledQuantity = mr.filledQuantity();
            this.remainingQuantity = mr.restingQuantity();
            this.cancelledQuantity = mr.cancelledQuantity();
            this.status = mr.status();
            this.createdSeq = mr.seq();
            this.lastSeq = mr.seq();
            this.timestamp = mr.timestamp();
            this.rejectReason = mr.rejectReason();
            this.trades = new ArrayList<>(mr.trades());
        }

        synchronized void recordMakerFill(Trade trade, long makerRemaining, long seq) {
            this.filledQuantity += trade.quantity();
            this.remainingQuantity = makerRemaining;
            this.status = makerRemaining == 0 ? OrderStatus.FILLED : OrderStatus.PARTIALLY_FILLED;
            this.lastSeq = seq;
            this.trades.add(trade);
        }

        synchronized void recordCancel(long cancelledQty, long seq) {
            this.remainingQuantity = 0L;
            this.cancelledQuantity = cancelledQty;
            this.status = OrderStatus.CANCELLED;
            this.lastSeq = seq;
        }

        synchronized OrderStateView toView() {
            return new OrderStateView(
                    orderId,
                    clientOrderId,
                    symbol,
                    side,
                    type,
                    price,
                    originalQuantity,
                    filledQuantity,
                    remainingQuantity,
                    cancelledQuantity,
                    status,
                    createdSeq,
                    lastSeq,
                    timestamp,
                    rejectReason,
                    List.copyOf(trades));
        }
    }

    private final ConcurrentHashMap<String, SymbolBookView> books = new ConcurrentHashMap<>();
    private final ConcurrentHashMap<String, MutableOrderState> ordersByClientId = new ConcurrentHashMap<>();
    private final ConcurrentHashMap<Long, String> clientIdByOrderId = new ConcurrentHashMap<>();
    private final AtomicLong lastAppliedSeq = new AtomicLong(0L);

    public void apply(EngineOutput output) {
        if (output.duplicate()) {
            return;
        }
        long seq = output.seq();

        List<SymbolBookView> touched = new ArrayList<>(1);
        for (LevelDelta delta : output.levelDeltas()) {
            SymbolBookView view = books.computeIfAbsent(delta.symbol(), ignored -> new SymbolBookView());
            if (!touched.contains(view)) {
                view.beginWrite();
                touched.add(view);
            }
            view.applyDelta(delta, seq);
        }
        for (SymbolBookView view : touched) {
            view.endWrite();
        }

        if (output.isSubmit()) {
            MatchResult mr = output.matchResult();
            if (!mr.isConflict()) {
                ordersByClientId.put(mr.clientOrderId(), new MutableOrderState(mr));
                clientIdByOrderId.put(mr.orderId(), mr.clientOrderId());

                for (EngineEvent event : output.events()) {
                    if (event instanceof EngineEvent.TradeEvent te) {
                        MutableOrderState maker = ordersByClientId.get(te.makerClientOrderId());
                        if (maker != null) {
                            maker.recordMakerFill(te.trade(), te.makerRemainingQuantity(), te.seq());
                        }
                    }
                }
            }
        } else if (output.isCancel()) {
            CancelResult cr = output.cancelResult();
            if (cr.cancelled() && cr.clientOrderId() != null) {
                MutableOrderState target = ordersByClientId.get(cr.clientOrderId());
                if (target != null) {
                    target.recordCancel(cr.cancelledQuantity(), cr.seq());
                }
            }
        }

        lastAppliedSeq.accumulateAndGet(seq, Math::max);
    }

    public OrderStateView getOrder(String clientOrderId) {
        MutableOrderState state = ordersByClientId.get(clientOrderId);
        return state == null ? null : state.toView();
    }

    public OrderStateView getOrderById(long orderId) {
        String clientOrderId = clientIdByOrderId.get(orderId);
        return clientOrderId == null ? null : getOrder(clientOrderId);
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
