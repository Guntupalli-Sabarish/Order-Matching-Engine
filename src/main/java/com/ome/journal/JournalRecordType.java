package com.ome.journal;

public enum JournalRecordType {
    SUBMIT_ORDER((byte) 1),
    CANCEL_ORDER((byte) 2);

    private final byte code;

    JournalRecordType(byte code) {
        this.code = code;
    }

    public byte code() {
        return code;
    }

    public static JournalRecordType fromCode(byte code) {
        return switch (code) {
            case 1 -> SUBMIT_ORDER;
            case 2 -> CANCEL_ORDER;
            default -> throw new IllegalArgumentException("Unknown JournalRecordType code: " + code);
        };
    }
}
