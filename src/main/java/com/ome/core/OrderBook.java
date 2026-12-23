package com.ome.core;

import java.util.ArrayList;
import java.util.Comparator;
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
    private final LongOrderMap ordersById = new LongOrderMap(4096);

    private PriceLevel bestBid;
    private PriceLevel bestAsk;
    private PriceLevel lastBidLevel;
    private PriceLevel lastAskLevel;
    private boolean hasSeq;
    private long lastSeq;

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
        return bestBid == null ? null : bestBid.price();
    }

    public Long bestAskPrice() {
        return bestAsk == null ? null : bestAsk.price();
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
        if (price <= 0 || price > OrderLimits.MAX_PRICE) {
            throw new IllegalArgumentException(
                    "Limit price must be between 1 and " + OrderLimits.MAX_PRICE + " ticks");
        }
        if (quantity <= 0 || quantity > OrderLimits.MAX_QUANTITY) {
            throw new IllegalArgumentException(
                    "Order quantity must be between 1 and " + OrderLimits.MAX_QUANTITY);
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
        if (quantity <= 0 || quantity > OrderLimits.MAX_QUANTITY) {
            throw new IllegalArgumentException(
                    "Order quantity must be between 1 and " + OrderLimits.MAX_QUANTITY);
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
        if (clientOrderId == null || clientOrderId.isBlank()) {
            throw new IllegalArgumentException("clientOrderId must be non-blank");
        }
        if (side == null) {
            throw new IllegalArgumentException("side must not be null");
        }
        if (tradeIdSupplier == null) {
            throw new IllegalArgumentException("tradeIdSupplier must not be null");
        }
        validateMonotonicSeq(seq);
        if (ordersById.get(orderId) != null) {
            throw new IllegalArgumentException("Duplicate resting orderId: " + orderId);
        }
        hasSeq = true;
        lastSeq = seq;

        boolean isBuy = side == Side.BUY;
        Side oppositeSide = side.opposite();
        long remaining = quantity;
        long filled = 0L;

        Trade singleTrade = null;
        List<Trade> multiTrades = null;

        while (remaining > 0) {
            PriceLevel level = isBuy ? bestAsk : bestBid;
            if (level == null) {
                break;
            }
            long bestPrice = level.price();
            if (type == OrderType.LIMIT) {
                if (isBuy && bestPrice > price) {
                    break;
                }
                if (!isBuy && bestPrice < price) {
                    break;
                }
            }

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
                long buyOrderId = isBuy ? orderId : maker.orderId();
                String buyClientOrderId = isBuy ? clientOrderId : maker.clientOrderId();
                long sellOrderId = isBuy ? maker.orderId() : orderId;
                String sellClientOrderId = isBuy ? maker.clientOrderId() : clientOrderId;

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
                if (singleTrade == null) {
                    singleTrade = trade;
                } else {
                    if (multiTrades == null) {
                        multiTrades = new ArrayList<>(4);
                        multiTrades.add(singleTrade);
                    }
                    multiTrades.add(trade);
                }
                if (tradeListener != null) {
                    tradeListener.onTrade(trade, maker.remainingQuantity(), remaining);
                }
            }

            if (level.isEmpty()) {
                removeEmptyLevel(oppositeSide, level);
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
                PriceLevel ownLevel = getOrCreateOwnLevel(side, price);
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

        List<Trade> trades = multiTrades != null
                ? multiTrades
                : (singleTrade != null ? List.of(singleTrade) : List.of());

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

    private PriceLevel getOrCreateOwnLevel(Side side, long price) {
        if (side == Side.BUY) {
            if (bestBid != null && bestBid.price() == price) {
                return bestBid;
            }
            if (lastBidLevel != null && lastBidLevel.price() == price) {
                return lastBidLevel;
            }
            if (bestBid == null || price > bestBid.price()) {
                PriceLevel created = new PriceLevel(price);
                bids.put(created.boxedPrice(), created);
                bestBid = created;
                lastBidLevel = created;
                return created;
            }
            PriceLevel level = bids.get(price);
            if (level == null) {
                level = new PriceLevel(price);
                bids.put(level.boxedPrice(), level);
            }
            lastBidLevel = level;
            return level;
        } else {
            if (bestAsk != null && bestAsk.price() == price) {
                return bestAsk;
            }
            if (lastAskLevel != null && lastAskLevel.price() == price) {
                return lastAskLevel;
            }
            if (bestAsk == null || price < bestAsk.price()) {
                PriceLevel created = new PriceLevel(price);
                asks.put(created.boxedPrice(), created);
                bestAsk = created;
                lastAskLevel = created;
                return created;
            }
            PriceLevel level = asks.get(price);
            if (level == null) {
                level = new PriceLevel(price);
                asks.put(level.boxedPrice(), level);
            }
            lastAskLevel = level;
            return level;
        }
    }

    private void removeEmptyLevel(Side side, PriceLevel level) {
        if (side == Side.BUY) {
            if (lastBidLevel == level) {
                lastBidLevel = null;
            }
            if (bestBid == level) {
                bids.pollFirstEntry();
                Map.Entry<Long, PriceLevel> next = bids.firstEntry();
                bestBid = next == null ? null : next.getValue();
            } else {
                bids.remove(level.boxedPrice());
            }
        } else {
            if (lastAskLevel == level) {
                lastAskLevel = null;
            }
            if (bestAsk == level) {
                asks.pollFirstEntry();
                Map.Entry<Long, PriceLevel> next = asks.firstEntry();
                bestAsk = next == null ? null : next.getValue();
            } else {
                asks.remove(level.boxedPrice());
            }
        }
    }

    public CancelResult cancel(long seq, long orderId, long timestamp) {
        return cancel(seq, orderId, timestamp, null);
    }

    private void validateMonotonicSeq(long seq) {
        if (hasSeq && seq <= lastSeq) {
            throw new IllegalArgumentException(
                    "Sequence number must strictly increase: got " + seq + " after " + lastSeq);
        }
    }

    public CancelResult cancel(long seq, long orderId, long timestamp, List<LevelDelta> levelDeltas) {
        validateMonotonicSeq(seq);
        hasSeq = true;
        lastSeq = seq;

        OrderNode node = ordersById.remove(orderId);
        if (node == null) {
            return CancelResult.notFound(seq, orderId, timestamp, "ORDER_NOT_FOUND");
        }

        PriceLevel level = node.parentLevel;
        long remaining = node.remainingQuantity();
        long filled = node.originalQuantity() - remaining;
        level.remove(node);

        if (level.isEmpty()) {
            removeEmptyLevel(node.side(), level);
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
