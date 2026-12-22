package com.ome.journal;

public enum FlushPolicy {
    /**
     * Calls {@code FileChannel.force(false)} once after writing each drained batch of commands.
     * Balances throughput and durability; an un-flushed in-flight batch may be lost on sudden power cut.
     */
    FSYNC_EVERY_BATCH,

    /**
     * Calls {@code FileChannel.force(false)} on every appended record.
     * Strongest durability, lowest throughput (bound by disk fsync latency).
     */
    FSYNC_EVERY_COMMAND,

    /**
     * Writes to the OS page cache only without calling {@code force()}.
     * Highest throughput (useful for benchmarking comparison); recent orders may be lost on power cut.
     */
    NO_FSYNC
}
