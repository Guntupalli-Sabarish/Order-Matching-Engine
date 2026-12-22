package com.ome.journal;

import com.ome.core.OrderType;
import com.ome.core.Side;
import com.ome.core.Trade;
import com.ome.engine.EngineConfig;
import com.ome.engine.EngineOutput;
import com.ome.engine.EngineRuntime;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.TimeUnit;

/**
 * Helper subprocess used by {@link JournalRecoveryTest} to simulate a real abrupt process kill.
 */
public final class CrashTestDriver {

    private CrashTestDriver() {
    }

    public static void main(String[] args) throws Exception {
        Path journalPath = Path.of(args[0]);
        Path readyFile = Path.of(args[1]);
        Path tradesFile = Path.of(args[2]);

        EngineConfig config = new EngineConfig(
                journalPath,
                FlushPolicy.FSYNC_EVERY_BATCH,
                1024,
                1024,
                1024,
                32);

        List<String> tradeLines = new ArrayList<>();
        EngineRuntime runtime = new EngineRuntime(config, () -> 1_700_000_000_000L);
        runtime.start();

        EngineOutput o1 = runtime.gateway().submitOrder("ask-1", "AAPL", Side.SELL, OrderType.LIMIT, 10005, 40).get(5, TimeUnit.SECONDS);
        EngineOutput o2 = runtime.gateway().submitOrder("ask-2", "AAPL", Side.SELL, OrderType.LIMIT, 10006, 30).get(5, TimeUnit.SECONDS);
        EngineOutput o3 = runtime.gateway().submitOrder("buy-1", "AAPL", Side.BUY, OrderType.LIMIT, 10006, 100).get(5, TimeUnit.SECONDS);
        EngineOutput o4 = runtime.gateway().submitOrder("sell-mkt", "AAPL", Side.SELL, OrderType.MARKET, 0, 10).get(5, TimeUnit.SECONDS);
        EngineOutput o5 = runtime.gateway().submitOrder("bid-cancel", "AAPL", Side.BUY, OrderType.LIMIT, 9990, 50).get(5, TimeUnit.SECONDS);
        runtime.gateway().cancelOrder(o5.matchResult().orderId()).get(5, TimeUnit.SECONDS);

        for (EngineOutput out : List.of(o1, o2, o3, o4, o5)) {
            if (out.isSubmit()) {
                for (Trade t : out.matchResult().trades()) {
                    tradeLines.add(t.tradeId() + "," + t.symbol() + "," + t.price() + "," + t.quantity()
                            + "," + t.buyOrderId() + "," + t.sellOrderId());
                }
            }
        }

        Files.write(tradesFile, tradeLines);
        Files.writeString(readyFile, "READY");

        // Wait intentionally without calling close() so parent kills us abruptly with SIGKILL.
        Thread.sleep(60_000L);
    }
}
