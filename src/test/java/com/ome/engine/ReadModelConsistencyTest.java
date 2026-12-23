package com.ome.engine;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.ome.core.LevelDelta;
import com.ome.core.OrderType;
import com.ome.core.Side;
import java.nio.file.Path;
import java.util.List;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class ReadModelConsistencyTest {

    private static LevelDelta d(Side side, long price, long qty) {
        return new LevelDelta("AAPL", side, price, qty, qty > 0 ? 1 : 0);
    }

    private static EngineOutput out(long seq, List<LevelDelta> deltas) {
        return new EngineOutput(seq, 0L, 0L, null, null, List.of(), deltas, false);
    }

    @Test
    void snapshotsAreNeverCrossedWhileWriterTransitionsBetweenStates() throws Exception {
        ReadModel model = new ReadModel();
        // Initial state: bid 100 / ask 101.
        model.apply(out(1, List.of(d(Side.BUY, 100, 5), d(Side.SELL, 101, 5))));
        // A -> B passes through a crossed intermediate if applied non-atomically.
        List<LevelDelta> aToB = List.of(
                d(Side.BUY, 102, 5), d(Side.BUY, 100, 0), d(Side.SELL, 103, 5), d(Side.SELL, 101, 0));
        List<LevelDelta> bToA = List.of(
                d(Side.SELL, 101, 5), d(Side.SELL, 103, 0), d(Side.BUY, 100, 5), d(Side.BUY, 102, 0));

        AtomicBoolean stop = new AtomicBoolean();
        AtomicLong crossed = new AtomicLong();
        AtomicLong snapshots = new AtomicLong();
        Thread reader = new Thread(() -> {
            while (!stop.get()) {
                var snap = model.getBookSnapshot("AAPL");
                snapshots.incrementAndGet();
                if (!snap.bids().isEmpty() && !snap.asks().isEmpty()
                        && snap.bids().get(0).price() >= snap.asks().get(0).price()) {
                    crossed.incrementAndGet();
                }
            }
        });
        reader.start();
        long seq = 2;
        long end = System.nanoTime() + 1_500_000_000L;
        boolean toB = true;
        while (System.nanoTime() < end) {
            model.apply(out(seq++, toB ? aToB : bToA));
            toB = !toB;
        }
        stop.set(true);
        reader.join();
        assertTrue(snapshots.get() > 0);
        assertTrue(crossed.get() == 0, "crossed snapshots observed: " + crossed.get());
    }

    @Test
    void orderWithSlashesSurvivesRestartBecauseEngineRulesDoNotRewriteReplay(@TempDir Path dir) throws Exception {
        Path wal = dir.resolve("slash.wal");
        try (EngineRuntime rt = new EngineRuntime(EngineConfig.defaults(wal))) {
            rt.start();
            rt.gateway().submitOrder("desk/1", "BTC/USD", Side.BUY, OrderType.LIMIT, 100, 5)
                    .get(5, TimeUnit.SECONDS);
        }
        try (EngineRuntime rt = new EngineRuntime(EngineConfig.defaults(wal))) {
            rt.start();
            var book = rt.readModel().getBookSnapshot("BTC/USD");
            assertFalse(book.bids().isEmpty(), "replayed order must still rest on the book");
            assertTrue(book.bids().get(0).totalQuantity() == 5);
        }
    }
}
