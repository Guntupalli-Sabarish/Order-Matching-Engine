package com.ome.api;

import com.ome.core.BookSnapshot;
import java.util.List;

public record BookSnapshotResponse(
        String symbol,
        long lastSeq,
        List<BookLevelResponse> bids,
        List<BookLevelResponse> asks) {

    public static BookSnapshotResponse from(BookSnapshot s) {
        return new BookSnapshotResponse(
                s.symbol(),
                s.lastSeq(),
                s.bids().stream().map(BookLevelResponse::from).toList(),
                s.asks().stream().map(BookLevelResponse::from).toList());
    }
}
