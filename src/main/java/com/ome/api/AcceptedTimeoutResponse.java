package com.ome.api;

public record AcceptedTimeoutResponse(
        String status,
        String message,
        String clientOrderId,
        Long orderId,
        String statusUrl) {
}
