package com.ome.journal;

/**
 * Thrown when WAL replay detects corruption before the end of the file (mid-file damage)
 * or an invalid frame header. The journal file is left untouched so operators can inspect or restore it.
 */
public class JournalCorruptionException extends RuntimeException {

    private final long offset;

    public JournalCorruptionException(String message, long offset) {
        super(message + " (offset=" + offset + ")");
        this.offset = offset;
    }

    public JournalCorruptionException(String message, long offset, Throwable cause) {
        super(message + " (offset=" + offset + ")", cause);
        this.offset = offset;
    }

    public long offset() {
        return offset;
    }
}
