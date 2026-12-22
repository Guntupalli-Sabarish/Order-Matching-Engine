package com.ome.api;

import com.ome.core.BookLevelSnapshot;

public record BookLevelResponse(long price, long totalQuantity, int orderCount) {

    public static BookLevelResponse from(BookLevelSnapshot s) {
        return new BookLevelResponse(s.price(), s.totalQuantity(), s.orderCount());
    }
}
