package com.ome.api;

import com.ome.core.CancelResult;
import com.ome.core.Side;

public record CancelOrderResponse(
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
        String reason,
        long timestamp) {

    public static CancelOrderResponse from(CancelResult r) {
        return new CancelOrderResponse(
                r.seq(),
                r.orderId(),
                r.clientOrderId(),
                r.symbol(),
                r.side(),
                r.price(),
                r.originalQuantity(),
                r.filledQuantity(),
                r.cancelledQuantity(),
                r.cancelled(),
                r.reason(),
                r.timestamp());
    }
}
