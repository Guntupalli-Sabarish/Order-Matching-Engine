package com.ome.api;

import com.ome.core.Side;
import com.ome.core.Trade;

public record TradeResponse(
        long tradeId,
        String symbol,
        long price,
        long quantity,
        long buyOrderId,
        String buyClientOrderId,
        long sellOrderId,
        String sellClientOrderId,
        long aggressorOrderId,
        Side aggressorSide,
        long seq,
        long timestamp) {

    public static TradeResponse from(Trade t) {
        return new TradeResponse(
                t.tradeId(),
                t.symbol(),
                t.price(),
                t.quantity(),
                t.buyOrderId(),
                t.buyClientOrderId(),
                t.sellOrderId(),
                t.sellClientOrderId(),
                t.aggressorOrderId(),
                t.aggressorSide(),
                t.seq(),
                t.timestamp());
    }
}
