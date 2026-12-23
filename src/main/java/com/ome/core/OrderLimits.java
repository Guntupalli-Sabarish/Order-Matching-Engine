package com.ome.core;

/**
 * Shared validation bounds enforced across the core order book, matching engine, and REST API.
 */
public final class OrderLimits {

    public static final long MAX_QUANTITY = 1_000_000_000L;
    public static final long MAX_PRICE = 1_000_000_000_000L;
    public static final int MAX_CLIENT_ORDER_ID_LENGTH = 128;
    public static final int MAX_SYMBOL_LENGTH = 32;

    private OrderLimits() {
    }

    public static String validateIdentifier(String value, String fieldName, int maxLength) {
        if (value == null || value.isBlank()) {
            return fieldName + " must be non-blank";
        }
        String trimmed = value.trim();
        if (trimmed.length() > maxLength) {
            return fieldName + " exceeds max length " + maxLength;
        }
        for (int i = 0; i < trimmed.length(); i++) {
            char ch = trimmed.charAt(i);
            if (ch < 0x20 || ch == 0x7F) {
                return fieldName + " must not contain control or NUL characters";
            }
            if (ch == '/' || ch == '\\') {
                return fieldName + " must not contain '/' or '\\'";
            }
        }
        return null;
    }

    public static String validateQuantity(long quantity) {
        if (quantity <= 0 || quantity > MAX_QUANTITY) {
            return "quantity must be between 1 and " + MAX_QUANTITY;
        }
        return null;
    }

    public static String validateLimitPrice(long price) {
        if (price <= 0 || price > MAX_PRICE) {
            return "price must be between 1 and " + MAX_PRICE + " ticks for LIMIT orders";
        }
        return null;
    }
}
