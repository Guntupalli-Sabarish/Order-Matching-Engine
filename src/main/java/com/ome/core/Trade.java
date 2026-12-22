package com.ome.core;

public record Trade(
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
}
