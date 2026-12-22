package com.ome.feed;

import com.ome.core.LevelDelta;
import com.ome.core.Side;
import com.ome.core.Trade;

/**
 * Outbound JSON message records broadcast on {@code WS /ws/market-data}.
 */
public sealed interface FeedMessage permits FeedMessage.TradeMessage, FeedMessage.BookDeltaMessage {

    String type();

    String symbol();

    long seq();

    long timestamp();

    record TradeMessage(
            String type,
            String symbol,
            long seq,
            long timestamp,
            long tradeId,
            long price,
            long quantity,
            long buyOrderId,
            long sellOrderId,
            Side aggressorSide) implements FeedMessage {

        public static TradeMessage from(Trade trade) {
            return new TradeMessage(
                    "TRADE",
                    trade.symbol(),
                    trade.seq(),
                    trade.timestamp(),
                    trade.tradeId(),
                    trade.price(),
                    trade.quantity(),
                    trade.buyOrderId(),
                    trade.sellOrderId(),
                    trade.aggressorSide());
        }
    }

    record BookDeltaMessage(
            String type,
            String symbol,
            long seq,
            long timestamp,
            Side side,
            long price,
            long totalQuantity,
            int orderCount) implements FeedMessage {

        public static BookDeltaMessage from(LevelDelta delta, long seq, long timestamp) {
            return new BookDeltaMessage(
                    "BOOK_DELTA",
                    delta.symbol(),
                    seq,
                    timestamp,
                    delta.side(),
                    delta.price(),
                    delta.newTotalQuantity(),
                    delta.newOrderCount());
        }
    }
}
