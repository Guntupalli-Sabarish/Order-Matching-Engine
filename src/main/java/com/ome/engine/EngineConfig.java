package com.ome.engine;

import com.ome.journal.FlushPolicy;
import java.nio.file.Path;

public record EngineConfig(
        Path journalPath,
        FlushPolicy flushPolicy,
        int inboundQueueCapacity,
        int sequencedQueueCapacity,
        int outboundQueueCapacity,
        int maxBatchSize) {

    public EngineConfig {
        if (journalPath == null) {
            throw new IllegalArgumentException("journalPath must not be null");
        }
        if (flushPolicy == null) {
            throw new IllegalArgumentException("flushPolicy must not be null");
        }
        if (inboundQueueCapacity <= 0 || sequencedQueueCapacity <= 0 || outboundQueueCapacity <= 0) {
            throw new IllegalArgumentException("Queue capacities must be > 0");
        }
        if (maxBatchSize <= 0) {
            throw new IllegalArgumentException("maxBatchSize must be > 0");
        }
    }

    public static EngineConfig defaults(Path journalPath) {
        return new EngineConfig(
                journalPath,
                FlushPolicy.FSYNC_EVERY_BATCH,
                16_384,
                16_384,
                32_768,
                256);
    }
}
