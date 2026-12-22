package com.ome.api;

import com.ome.core.MatchResult;
import com.ome.core.OrderStatus;
import com.ome.core.OrderType;
import com.ome.core.Side;
import com.ome.engine.OrderStateView;
import java.util.List;

public record OrderResponse(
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
        boolean duplicate,
        String rejectReason,
        long timestamp,
        List<TradeResponse> trades) {

    public static OrderResponse fromMatchResult(MatchResult r) {
        return new OrderResponse(
                r.seq(),
                r.orderId(),
                r.clientOrderId(),
                r.symbol(),
                r.side(),
                r.type(),
                r.price(),
                r.originalQuantity(),
                r.filledQuantity(),
                r.restingQuantity(),
                r.cancelledQuantity(),
                r.status(),
                r.duplicate(),
                r.rejectReason(),
                r.timestamp(),
                r.trades().stream().map(TradeResponse::from).toList());
    }

    public static OrderResponse fromOrderState(OrderStateView v) {
        return new OrderResponse(
                v.lastSeq(),
                v.orderId(),
                v.clientOrderId(),
                v.symbol(),
                v.side(),
                v.type(),
                v.price(),
                v.originalQuantity(),
                v.filledQuantity(),
                v.remainingQuantity(),
                v.cancelledQuantity(),
                v.status(),
                false,
                v.rejectReason(),
                v.timestamp(),
                v.trades().stream().map(TradeResponse::from).toList());
    }
}
