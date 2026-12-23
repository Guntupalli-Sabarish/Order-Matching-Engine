package com.ome.benchmark;

import com.ome.core.CancelResult;
import com.ome.core.MatchResult;
import com.ome.core.OrderBook;
import com.ome.core.Side;
import java.util.function.LongSupplier;
import org.openjdk.jmh.annotations.*;
import org.openjdk.jmh.infra.Blackhole;

@State(Scope.Thread)
public class OrderBookBenchmark {

    private OrderBook orderBook;
    private long seqCounter;
    private long tradeCounter;
    private final LongSupplier nextTradeId = () -> tradeCounter++;

    @Setup(Level.Iteration)
    public void prepareDeepBook() {
        orderBook = new OrderBook("AAPL");
        seqCounter = 1L;
        tradeCounter = 1L;
        for (int idx = 0; idx < 500; idx++) {
            long bidSeq = seqCounter++;
            orderBook.matchLimit(bidSeq, bidSeq, "seed-b-" + idx, Side.BUY, 9000L + idx, 50L, 1_000L, nextTradeId);
            long askSeq = seqCounter++;
            orderBook.matchLimit(askSeq, askSeq, "seed-s-" + idx, Side.SELL, 10500L + idx, 50L, 1_000L, nextTradeId);
        }
    }

    @Benchmark
    public void limitRestAndCancel(Blackhole sink) {
        long submitSeq = seqCounter++;
        MatchResult placed = orderBook.matchLimit(
                submitSeq, submitSeq, "bench-rc", Side.BUY, 9495L, 25L, submitSeq, nextTradeId);
        long cancelSeq = seqCounter++;
        CancelResult cancelled = orderBook.cancel(cancelSeq, submitSeq, cancelSeq);
        sink.consume(placed);
        sink.consume(cancelled);
    }

    @Benchmark
    public void limitCrossingMatch(Blackhole sink) {
        long makerSeq = seqCounter++;
        MatchResult maker = orderBook.matchLimit(
                makerSeq, makerSeq, "bench-mk", Side.SELL, 10000L, 40L, makerSeq, nextTradeId);
        long takerSeq = seqCounter++;
        MatchResult taker = orderBook.matchLimit(
                takerSeq, takerSeq, "bench-tk", Side.BUY, 10000L, 40L, takerSeq, nextTradeId);
        sink.consume(maker);
        sink.consume(taker);
    }

    @Benchmark
    public void marketSweepFiveLevels(Blackhole sink) {
        for (int offset = 1; offset <= 5; offset++) {
            long askSeq = seqCounter++;
            sink.consume(orderBook.matchLimit(
                    askSeq, askSeq, "bench-sw", Side.SELL, 10000L + offset, 10L, askSeq, nextTradeId));
        }
        long sweepSeq = seqCounter++;
        MatchResult swept = orderBook.matchMarket(
                sweepSeq, sweepSeq, "bench-mkt", Side.BUY, 50L, sweepSeq, nextTradeId);
        sink.consume(swept);
    }
}
