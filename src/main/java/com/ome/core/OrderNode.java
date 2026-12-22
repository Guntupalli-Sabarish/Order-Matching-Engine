package com.ome.core;

/**
 * Intrusive doubly-linked list node representing a resting order in a {@link PriceLevel}.
 */
public final class OrderNode {
    private final long orderId;
    private final String clientOrderId;
    private final String symbol;
    private final Side side;
    private final long price;
    private final long originalQuantity;
    private final long timestamp;
    private final long seq;
    private long remainingQuantity;

    OrderNode prev;
    OrderNode next;
    PriceLevel parentLevel;

    public OrderNode(
            long orderId,
            String clientOrderId,
            String symbol,
            Side side,
            long price,
            long originalQuantity,
            long remainingQuantity,
            long timestamp,
            long seq) {
        this.orderId = orderId;
        this.clientOrderId = clientOrderId;
        this.symbol = symbol;
        this.side = side;
        this.price = price;
        this.originalQuantity = originalQuantity;
        this.remainingQuantity = remainingQuantity;
        this.timestamp = timestamp;
        this.seq = seq;
    }

    public long orderId() {
        return orderId;
    }

    public String clientOrderId() {
        return clientOrderId;
    }

    public String symbol() {
        return symbol;
    }

    public Side side() {
        return side;
    }

    public long price() {
        return price;
    }

    public long originalQuantity() {
        return originalQuantity;
    }

    public long remainingQuantity() {
        return remainingQuantity;
    }

    void reduceRemainingQuantity(long filledQuantity) {
        this.remainingQuantity -= filledQuantity;
    }

    public long timestamp() {
        return timestamp;
    }

    public long seq() {
        return seq;
    }
}
