package com.ome.journal;

import com.ome.core.OrderType;
import com.ome.core.Side;

public sealed interface JournalRecord permits JournalRecord.SubmitOrderRecord, JournalRecord.CancelOrderRecord {

    long seq();

    long timestamp();

    JournalRecordType type();

    record SubmitOrderRecord(
            long seq,
            long timestamp,
            String clientOrderId,
            String symbol,
            Side side,
            OrderType orderType,
            long price,
            long quantity) implements JournalRecord {

        @Override
        public JournalRecordType type() {
            return JournalRecordType.SUBMIT_ORDER;
        }
    }

    record CancelOrderRecord(
            long seq,
            long timestamp,
            long orderId) implements JournalRecord {

        @Override
        public JournalRecordType type() {
            return JournalRecordType.CANCEL_ORDER;
        }
    }
}
