package com.ome.engine;

import com.ome.journal.JournalRecord;

public record SequencedCommand(
        long seq,
        long timestamp,
        long requestId,
        JournalRecord record) {
}
