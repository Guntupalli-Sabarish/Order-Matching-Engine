package com.ome.engine;

import com.ome.core.BookSnapshot;
import com.ome.core.CancelResult;
import com.ome.core.LevelDelta;
import com.ome.core.MatchResult;
import com.ome.core.OrderBook;
import com.ome.core.OrderStatus;
import com.ome.core.OrderType;
import com.ome.journal.JournalRecord;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * Single-threaded deterministic matching engine.
 *
 * <p>Owns all {@link OrderBook} instances and the {@code clientOrderId} idempotency cache.
 * Reads no clock, uses no randomness, and performs no I/O.
 */
public final class MatchingEngine {

    private final Map<String, OrderBook> books = new HashMap<>();
    private final Map<Long, String> orderIdToSymbol = new HashMap<>();
    private final Map<String, MatchResult> idempotencyCache = new HashMap<>();
    private long nextTradeId = 1L;
    private long lastSeq = 0L;

    public EngineOutput apply(SequencedCommand command) {
        return applyRecord(command.record(), command.requestId());
    }

    public EngineOutput applyRecord(JournalRecord record, long requestId) {
        long seq = record.seq();
        long timestamp = record.timestamp();
        if (seq > lastSeq) {
            lastSeq = seq;
        }
        return switch (record) {
            case JournalRecord.SubmitOrderRecord s -> applySubmit(seq, timestamp, requestId, s);
            case JournalRecord.CancelOrderRecord c -> applyCancel(seq, timestamp, requestId, c);
        };
    }

    private EngineOutput applySubmit(
            long seq,
            long timestamp,
            long requestId,
            JournalRecord.SubmitOrderRecord cmd) {
        MatchResult cached = idempotencyCache.get(cmd.clientOrderId());
        if (cached != null) {
            return new EngineOutput(seq, timestamp, requestId, cached.asDuplicate(), null, List.of(), List.of(), true);
        }

        String rejection = validateSubmit(cmd);
        if (rejection != null) {
            MatchResult rejected = MatchResult.rejected(
                    seq,
                    seq,
                    cmd.clientOrderId(),
                    cmd.symbol(),
                    cmd.side(),
                    cmd.orderType(),
                    cmd.price(),
                    cmd.quantity(),
                    timestamp,
                    rejection);
            idempotencyCache.put(cmd.clientOrderId(), rejected);
            EngineEvent.OrderRejectedEvent event = new EngineEvent.OrderRejectedEvent(
                    seq,
                    timestamp,
                    seq,
                    cmd.clientOrderId(),
                    cmd.symbol(),
                    cmd.side(),
                    cmd.orderType(),
                    cmd.price(),
                    cmd.quantity(),
                    rejection);
            return new EngineOutput(seq, timestamp, requestId, rejected, null, List.of(event), List.of(), false);
        }

        OrderBook book = books.computeIfAbsent(cmd.symbol(), OrderBook::new);
        List<LevelDelta> deltas = new ArrayList<>();
        List<EngineEvent> events = new ArrayList<>();

        OrderBook.TradeListener listener = (trade, makerRemaining, takerRemaining) -> {
            long makerOrderId = cmd.side() == com.ome.core.Side.BUY ? trade.sellOrderId() : trade.buyOrderId();
            String makerClientOrderId = cmd.side() == com.ome.core.Side.BUY
                    ? trade.sellClientOrderId()
                    : trade.buyClientOrderId();
            events.add(new EngineEvent.TradeEvent(
                    seq,
                    timestamp,
                    trade,
                    makerOrderId,
                    makerClientOrderId,
                    makerRemaining,
                    takerRemaining));
            if (makerRemaining == 0) {
                orderIdToSymbol.remove(makerOrderId);
            }
        };

        // orderId == seq for deterministic replay without any external generator.
        long orderId = seq;
        MatchResult result;
        if (cmd.orderType() == OrderType.LIMIT) {
            result = book.matchLimit(
                    seq,
                    orderId,
                    cmd.clientOrderId(),
                    cmd.side(),
                    cmd.price(),
                    cmd.quantity(),
                    timestamp,
                    this::allocateTradeId,
                    deltas,
                    listener);
        } else {
            result = book.matchMarket(
                    seq,
                    orderId,
                    cmd.clientOrderId(),
                    cmd.side(),
                    cmd.quantity(),
                    timestamp,
                    this::allocateTradeId,
                    deltas,
                    listener);
        }

        if (result.restingQuantity() > 0) {
            orderIdToSymbol.put(orderId, cmd.symbol());
        }
        idempotencyCache.put(cmd.clientOrderId(), result);

        // Emit acceptance before trades? Wait: keeping accepted/filled summary first makes projectors simple,
        // followed by each trade, and finally any cancelled unfilled market remainder.
        List<EngineEvent> orderedEvents = new ArrayList<>(events.size() + 2);
        orderedEvents.add(new EngineEvent.OrderAcceptedEvent(
                seq,
                timestamp,
                result.orderId(),
                result.clientOrderId(),
                result.symbol(),
                result.side(),
                result.type(),
                result.price(),
                result.originalQuantity(),
                result.filledQuantity(),
                result.restingQuantity(),
                result.status()));
        orderedEvents.addAll(events);
        if (result.cancelledQuantity() > 0) {
            orderedEvents.add(new EngineEvent.OrderCancelledEvent(
                    seq,
                    timestamp,
                    result.orderId(),
                    result.clientOrderId(),
                    result.symbol(),
                    result.side(),
                    result.price(),
                    result.originalQuantity(),
                    result.filledQuantity(),
                    result.cancelledQuantity(),
                    "UNFILLED_MARKET_REMAINDER"));
        }

        return new EngineOutput(seq, timestamp, requestId, result, null, orderedEvents, deltas, false);
    }

    private EngineOutput applyCancel(
            long seq,
            long timestamp,
            long requestId,
            JournalRecord.CancelOrderRecord cmd) {
        String symbol = orderIdToSymbol.remove(cmd.orderId());
        if (symbol == null) {
            CancelResult notFound = CancelResult.notFound(seq, cmd.orderId(), timestamp, "ORDER_NOT_FOUND");
            return new EngineOutput(seq, timestamp, requestId, null, notFound, List.of(), List.of(), false);
        }

        OrderBook book = books.get(symbol);
        List<LevelDelta> deltas = new ArrayList<>(1);
        CancelResult cancelResult = book.cancel(seq, cmd.orderId(), timestamp, deltas);
        if (!cancelResult.cancelled()) {
            return new EngineOutput(seq, timestamp, requestId, null, cancelResult, List.of(), List.of(), false);
        }

        EngineEvent.OrderCancelledEvent event = new EngineEvent.OrderCancelledEvent(
                seq,
                timestamp,
                cancelResult.orderId(),
                cancelResult.clientOrderId(),
                cancelResult.symbol(),
                cancelResult.side(),
                cancelResult.price(),
                cancelResult.originalQuantity(),
                cancelResult.filledQuantity(),
                cancelResult.cancelledQuantity(),
                "USER_CANCEL");

        return new EngineOutput(seq, timestamp, requestId, null, cancelResult, List.of(event), deltas, false);
    }

    private String validateSubmit(JournalRecord.SubmitOrderRecord cmd) {
        if (cmd.clientOrderId() == null || cmd.clientOrderId().isBlank()) {
            return "clientOrderId must be non-blank";
        }
        if (cmd.symbol() == null || cmd.symbol().isBlank()) {
            return "symbol must be non-blank";
        }
        if (cmd.side() == null) {
            return "side is required";
        }
        if (cmd.orderType() == null) {
            return "orderType is required";
        }
        if (cmd.quantity() <= 0) {
            return "quantity must be > 0";
        }
        if (cmd.orderType() == OrderType.LIMIT && cmd.price() <= 0) {
            return "price must be > 0 ticks for LIMIT orders";
        }
        return null;
    }

    private long allocateTradeId() {
        return nextTradeId++;
    }

    public long lastSeq() {
        return lastSeq;
    }

    public long nextTradeId() {
        return nextTradeId;
    }

    public int cachedOrderCount() {
        return idempotencyCache.size();
    }

    public MatchResult getCachedResult(String clientOrderId) {
        return idempotencyCache.get(clientOrderId);
    }

    public Set<String> symbols() {
        return Set.copyOf(books.keySet());
    }

    public BookSnapshot snapshot(String symbol) {
        OrderBook book = books.get(symbol);
        if (book == null) {
            return new BookSnapshot(symbol, lastSeq, List.of(), List.of());
        }
        return book.snapshot(lastSeq);
    }
}
