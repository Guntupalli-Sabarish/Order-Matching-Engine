package com.ome.engine;

import com.ome.core.OrderStatus;
import com.ome.core.OrderType;
import com.ome.core.Side;
import com.ome.core.Trade;

public sealed interface EngineEvent
        permits EngineEvent.OrderAcceptedEvent,
                EngineEvent.TradeEvent,
                EngineEvent.OrderCancelledEvent,
                EngineEvent.OrderRejectedEvent {

    long seq();

    long timestamp();

    record OrderAcceptedEvent(
            long seq,
            long timestamp,
            long orderId,
            String clientOrderId,
            String symbol,
            Side side,
            OrderType orderType,
            long price,
            long originalQuantity,
            long filledQuantity,
            long restingQuantity,
            OrderStatus status) implements EngineEvent {
    }

    record TradeEvent(
            long seq,
            long timestamp,
            Trade trade,
            long makerOrderId,
            String makerClientOrderId,
            long makerRemainingQuantity,
            long takerRemainingQuantity) implements EngineEvent {
    }

    record OrderCancelledEvent(
            long seq,
            long timestamp,
            long orderId,
            String clientOrderId,
            String symbol,
            Side side,
            long price,
            long originalQuantity,
            long filledQuantity,
            long cancelledQuantity,
            String reason) implements EngineEvent {
    }

    record OrderRejectedEvent(
            long seq,
            long timestamp,
            long orderId,
            String clientOrderId,
            String symbol,
            Side side,
            OrderType orderType,
            long price,
            long quantity,
            String reason) implements EngineEvent {
    }
}
