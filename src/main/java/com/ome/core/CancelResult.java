package com.ome.core;

public record CancelResult(
        long seq,
        long orderId,
        String clientOrderId,
        String symbol,
        Side side,
        long price,
        long originalQuantity,
        long filledQuantity,
        long cancelledQuantity,
        boolean cancelled,
        long timestamp,
        String reason) {

    public static CancelResult notFound(long seq, long orderId, long timestamp, String reason) {
        return new CancelResult(
                seq,
                orderId,
                null,
                null,
                null,
                0L,
                0L,
                0L,
                0L,
                false,
                timestamp,
                reason);
    }
}
