package com.ome.core;

public record LevelDelta(
        String symbol,
        Side side,
        long price,
        long newTotalQuantity,
        int newOrderCount) {
}
