package com.ome.engine;

import com.ome.core.OrderType;
import com.ome.core.Side;

public sealed interface EngineCommand permits EngineCommand.SubmitOrderCommand, EngineCommand.CancelOrderCommand {

    long requestId();

    record SubmitOrderCommand(
            long requestId,
            String clientOrderId,
            String symbol,
            Side side,
            OrderType orderType,
            long price,
            long quantity) implements EngineCommand {
    }

    record CancelOrderCommand(
            long requestId,
            long orderId) implements EngineCommand {
    }
}
