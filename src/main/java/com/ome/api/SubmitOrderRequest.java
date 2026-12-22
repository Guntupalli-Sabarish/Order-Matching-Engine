package com.ome.api;

import com.ome.core.OrderType;
import com.ome.core.Side;

public record SubmitOrderRequest(
        String clientOrderId,
        String symbol,
        Side side,
        OrderType type,
        Long price,
        Long quantity) {
}
