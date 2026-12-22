package com.ome.core;

import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.function.LongSupplier;

/**
 * Single-symbol price-time priority (FIFO) limit order book.
 *
 * <p>Not thread-safe by design: mutated exclusively by the single matching thread.
 * Reads no clock and uses no randomness.
 */
public final class OrderBook {

    @FunctionalInterface
    public interface TradeListener {
        void onTrade(Trade trade, long makerRemainingQuantity, long takerRemainingQuantity);
    }

    private final String symbol;
    private final TreeMap<Long, PriceLevel> bids = new TreeMap<>(Comparator.reverseOrder());
    private final TreeMap<Long, PriceLevel> asks = new TreeMap<>();
    private final HashMap<Long, OrderNode> ordersById = new HashMap<>();

    public OrderBook(String symbol) {
        if (symbol == null || symbol.isBlank()) {
            throw new IllegalArgumentException("symbol must be non-blank");
        }
        this.symbol = symbol;
    }

    public String symbol() {
        return symbol;
    }

    public int openOrderCount() {
        return ordersById.size();
    }

    public int bidLevelCount() {
        return bids.size();
    }

    public int askLevelCount() {
        return asks.size();
    }

    public Long bestBidPrice() {
        return bids.isEmpty() ? null : bids.firstKey();
    }

    public Long bestAskPrice() {
        return asks.isEmpty() ? null : asks.firstKey();
    }

    public MatchResult matchLimit(
            long seq,
            long orderId,
            String clientOrderId,
            Side side,
            long price,
            long quantity,
            long timestamp,
            LongSupplier tradeIdSupplier) {
        return matchLimit(seq, orderId, clientOrderId, side, price, quantity, timestamp, tradeIdSupplier, null, null);
    }

    public MatchResult matchLimit(
            long seq,
            long orderId,
            String clientOrderId,
            Side side,
            long price,
            long quantity,
            long timestamp,
            LongSupplier tradeIdSupplier,
            List<LevelDelta> levelDeltas,
            TradeListener tradeListener) {
        if (price <= 0) {
            throw new IllegalArgumentException("Limit price must be > 0 ticks");
        }
        if (quantity <= 0) {
            throw new IllegalArgumentException("Order quantity must be > 0");
        }
        return match(
                seq,
                orderId,
                clientOrderId,
                side,
                OrderType.LIMIT,
                price,
                quantity,
                timestamp,
                tradeIdSupplier,
                levelDeltas,
                tradeListener);
    }

    public MatchResult matchMarket(
            long seq,
            long orderId,
            String clientOrderId,
            Side side,
            long quantity,
            long timestamp,
            LongSupplier tradeIdSupplier) {
        return matchMarket(seq, orderId, clientOrderId, side, quantity, timestamp, tradeIdSupplier, null, null);
    }

    public MatchResult matchMarket(
            long seq,
            long orderId,
            String clientOrderId,
            Side side,
            long quantity,
            long timestamp,
            LongSupplier tradeIdSupplier,
            List<LevelDelta> levelDeltas,
            TradeListener tradeListener) {
        if (quantity <= 0) {
            throw new IllegalArgumentException("Order quantity must be > 0");
        }
        return match(
                seq,
                orderId,
                clientOrderId,
                side,
                OrderType.MARKET,
                0L,
                quantity,
                timestamp,
                tradeIdSupplier,
                levelDeltas,
                tradeListener);
    }

    private MatchResult match(
            long seq,
            long orderId,
            String clientOrderId,
            Side side,
            OrderType type,
            long price,
            long quantity,
            long timestamp,
            LongSupplier tradeIdSupplier,
            List<LevelDelta> levelDeltas,
            TradeListener tradeListener) {
        TreeMap<Long, PriceLevel> oppositeBook = side == Side.BUY ? asks : bids;
        Side oppositeSide = side.opposite();
        long remaining = quantity;
        long filled = 0L;
        List<Trade> trades = new ArrayList<>();

        while (remaining > 0 && !oppositeBook.isEmpty()) {
            Map.Entry<Long, PriceLevel> bestEntry = oppositeBook.firstEntry();
            long bestPrice = bestEntry.getKey();
            if (type == OrderType.LIMIT) {
                if (side == Side.BUY && bestPrice > price) {
                    break;
                }
                if (side == Side.SELL && bestPrice < price) {
                    break;
                }
            }

            PriceLevel level = bestEntry.getValue();
            boolean levelTouched = false;
            while (remaining > 0 && !level.isEmpty()) {
                OrderNode maker = level.head();
                long fillQty = Math.min(remaining, maker.remainingQuantity());
                boolean makerFilled = level.fillHead(fillQty);
                if (makerFilled) {
                    ordersById.remove(maker.orderId());
                }
                remaining -= fillQty;
                filled += fillQty;
                levelTouched = true;

                long tradeId = tradeIdSupplier.getAsLong();
                long buyOrderId = side == Side.BUY ? orderId : maker.orderId();
                String buyClientOrderId = side == Side.BUY ? clientOrderId : maker.clientOrderId();
                long sellOrderId = side == Side.SELL ? orderId : maker.orderId();
                String sellClientOrderId = side == Side.SELL ? clientOrderId : maker.clientOrderId();

                Trade trade = new Trade(
                        tradeId,
                        symbol,
                        bestPrice,
                        fillQty,
                        buyOrderId,
                        buyClientOrderId,
                        sellOrderId,
                        sellClientOrderId,
                        orderId,
                        side,
                        seq,
                        timestamp);
                trades.add(trade);
                if (tradeListener != null) {
                    tradeListener.onTrade(trade, maker.remainingQuantity(), remaining);
                }
            }

            if (level.isEmpty()) {
                oppositeBook.remove(bestPrice);
                if (levelDeltas != null && levelTouched) {
                    levelDeltas.add(new LevelDelta(symbol, oppositeSide, bestPrice, 0L, 0));
                }
            } else if (levelDeltas != null && levelTouched) {
                levelDeltas.add(new LevelDelta(
                        symbol, oppositeSide, bestPrice, level.totalQuantity(), level.orderCount()));
            }
        }

        long resting = 0L;
        long cancelled = 0L;
        OrderStatus status;

        if (remaining > 0) {
            if (type == OrderType.LIMIT) {
                TreeMap<Long, PriceLevel> ownBook = side == Side.BUY ? bids : asks;
                PriceLevel ownLevel = ownBook.computeIfAbsent(price, PriceLevel::new);
                OrderNode restingNode = new OrderNode(
                        orderId, clientOrderId, symbol, side, price, quantity, remaining, timestamp, seq);
                ownLevel.addLast(restingNode);
                ordersById.put(orderId, restingNode);
                resting = remaining;
                status = filled > 0 ? OrderStatus.PARTIALLY_FILLED : OrderStatus.ACCEPTED;
                if (levelDeltas != null) {
                    levelDeltas.add(new LevelDelta(
                            symbol, side, price, ownLevel.totalQuantity(), ownLevel.orderCount()));
                }
            } else {
                cancelled = remaining;
                status = OrderStatus.CANCELLED;
            }
        } else {
            status = OrderStatus.FILLED;
        }

        return new MatchResult(
                seq,
                orderId,
                clientOrderId,
                symbol,
                side,
                type,
                price,
                quantity,
                filled,
                resting,
                cancelled,
                status,
                trades,
                timestamp,
                null,
                false);
    }

    public CancelResult cancel(long seq, long orderId, long timestamp) {
        return cancel(seq, orderId, timestamp, null);
    }

    public CancelResult cancel(long seq, long orderId, long timestamp, List<LevelDelta> levelDeltas) {
        OrderNode node = ordersById.remove(orderId);
        if (node == null) {
            return CancelResult.notFound(seq, orderId, timestamp, "ORDER_NOT_FOUND");
        }

        PriceLevel level = node.parentLevel;
        long remaining = node.remainingQuantity();
        long filled = node.originalQuantity() - remaining;
        level.remove(node);

        if (level.isEmpty()) {
            TreeMap<Long, PriceLevel> sideBook = node.side() == Side.BUY ? bids : asks;
            sideBook.remove(node.price());
            if (levelDeltas != null) {
                levelDeltas.add(new LevelDelta(symbol, node.side(), node.price(), 0L, 0));
            }
        } else if (levelDeltas != null) {
            levelDeltas.add(new LevelDelta(
                    symbol, node.side(), node.price(), level.totalQuantity(), level.orderCount()));
        }

        return new CancelResult(
                seq,
                node.orderId(),
                node.clientOrderId(),
                symbol,
                node.side(),
                node.price(),
                node.originalQuantity(),
                filled,
                remaining,
                true,
                timestamp,
                null);
    }

    public BookSnapshot snapshot(long lastSeq) {
        List<BookLevelSnapshot> bidSnapshots = new ArrayList<>(bids.size());
        for (PriceLevel level : bids.values()) {
            bidSnapshots.add(new BookLevelSnapshot(level.price(), level.totalQuantity(), level.orderCount()));
        }
        List<BookLevelSnapshot> askSnapshots = new ArrayList<>(asks.size());
        for (PriceLevel level : asks.values()) {
            askSnapshots.add(new BookLevelSnapshot(level.price(), level.totalQuantity(), level.orderCount()));
        }
        return new BookSnapshot(symbol, lastSeq, bidSnapshots, askSnapshots);
    }
}
