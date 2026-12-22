package com.ome.journal;

public record ReplayStats(
        long recordsReplayed,
        long lastSeq,
        long truncatedBytes,
        long validBytes) {
}
