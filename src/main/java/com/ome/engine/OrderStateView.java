package com.ome.engine;

import com.ome.core.OrderStatus;
import com.ome.core.OrderType;
import com.ome.core.Side;
import com.ome.core.Trade;
import java.util.List;

public record OrderStateView(
        long orderId,
        String clientOrderId,
        String symbol,
        Side side,
        OrderType type,
        long price,
        long originalQuantity,
        long filledQuantity,
        long remainingQuantity,
        long cancelledQuantity,
        OrderStatus status,
        long createdSeq,
        long lastSeq,
        long timestamp,
        String rejectReason,
        List<Trade> trades) {

    public OrderStateView {
        trades = trades == null ? List.of() : List.copyOf(trades);
    }
}
