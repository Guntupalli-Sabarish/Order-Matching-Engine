package com.ome.core;

import java.util.List;

public record BookSnapshot(
        String symbol,
        long lastSeq,
        List<BookLevelSnapshot> bids,
        List<BookLevelSnapshot> asks) {

    public BookSnapshot {
        bids = bids == null ? List.of() : List.copyOf(bids);
        asks = asks == null ? List.of() : List.copyOf(asks);
    }
}
