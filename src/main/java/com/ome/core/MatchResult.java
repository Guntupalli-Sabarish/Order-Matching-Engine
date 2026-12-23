package com.ome.core;

import java.util.List;

public record MatchResult(
        long seq,
        long orderId,
        String clientOrderId,
        String symbol,
        Side side,
        OrderType type,
        long price,
        long originalQuantity,
        long filledQuantity,
        long restingQuantity,
        long cancelledQuantity,
        OrderStatus status,
        List<Trade> trades,
        long timestamp,
        String rejectReason,
        boolean duplicate) {

    public MatchResult {
        trades = trades == null ? List.of() : List.copyOf(trades);
    }

    public MatchResult asDuplicate() {
        if (duplicate) {
            return this;
        }
        return new MatchResult(
                seq,
                orderId,
                clientOrderId,
                symbol,
                side,
                type,
                price,
                originalQuantity,
                filledQuantity,
                restingQuantity,
                cancelledQuantity,
                status,
                trades,
                timestamp,
                rejectReason,
                true);
    }

    public static final String CLIENT_ORDER_ID_CONFLICT = "CLIENT_ORDER_ID_CONFLICT";

    public boolean isConflict() {
        return status == OrderStatus.REJECTED && CLIENT_ORDER_ID_CONFLICT.equals(rejectReason);
    }

    public static MatchResult conflict(
            long seq,
            String clientOrderId,
            String symbol,
            Side side,
            OrderType type,
            long price,
            long quantity,
            long timestamp) {
        return rejected(
                seq,
                seq,
                clientOrderId,
                symbol,
                side,
                type,
                price,
                quantity,
                timestamp,
                CLIENT_ORDER_ID_CONFLICT);
    }

    public static MatchResult rejected(
            long seq,
            long orderId,
            String clientOrderId,
            String symbol,
            Side side,
            OrderType type,
            long price,
            long quantity,
            long timestamp,
            String reason) {
        return new MatchResult(
                seq,
                orderId,
                clientOrderId,
                symbol,
                side,
                type,
                price,
                quantity,
                0L,
                0L,
                0L,
                OrderStatus.REJECTED,
                List.of(),
                timestamp,
                reason,
                false);
    }
}
