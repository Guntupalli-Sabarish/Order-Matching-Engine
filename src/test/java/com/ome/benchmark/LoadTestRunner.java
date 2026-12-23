package com.ome.benchmark;

import com.ome.OrderMatchingEngineApplication;
import com.ome.core.OrderType;
import com.ome.core.Side;
import com.ome.engine.EngineConfig;
import com.ome.engine.EngineOutput;
import com.ome.engine.EngineRuntime;
import com.ome.engine.QueueFullException;
import com.ome.journal.FlushPolicy;
import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.Comparator;
import java.util.Locale;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.stream.Stream;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.web.servlet.context.ServletWebServerApplicationContext;
import org.springframework.context.ConfigurableApplicationContext;

/**
 * Standalone load test harness measuring sustained throughput and end-to-end latency percentiles
 * across WAL flush policies and the live Spring Boot HTTP endpoint.
 */
public final class LoadTestRunner {

    private static final String[] SYMBOLS = {"AAPL", "MSFT", "NVDA", "GOOG"};

    private record ScenarioMetrics(
            String label,
            int workers,
            int operations,
            double opsPerSec,
            double p50Us,
            double p95Us,
            double p99Us,
            double p999Us,
            double maxUs) {
    }

    private LoadTestRunner() {
    }

    public static void main(String[] args) throws Exception {
        Path scratchDir = Files.createTempDirectory("ome-loadtest-");
        try {
            ScenarioMetrics noFsync = runEngineScenario(
                    "Engine pipeline (NO_FSYNC)",
                    scratchDir.resolve("no-fsync.wal"),
                    FlushPolicy.NO_FSYNC,
                    4,
                    10_000,
                    100_000);

            java.util.List<ScenarioMetrics> batchRuns = new java.util.ArrayList<>();
            for (int clients : new int[]{64, 256, 1024}) {
                batchRuns.add(runEngineScenario(
                        "Engine pipeline (FSYNC_EVERY_BATCH)",
                        scratchDir.resolve("batch-fsync-" + clients + ".wal"),
                        FlushPolicy.FSYNC_EVERY_BATCH,
                        clients,
                        clients * 4,
                        Math.max(20_000, clients * 20)));
            }

            ScenarioMetrics cmdFsync = runEngineScenario(
                    "Engine pipeline (FSYNC_EVERY_COMMAND)",
                    scratchDir.resolve("cmd-fsync.wal"),
                    FlushPolicy.FSYNC_EVERY_COMMAND,
                    1,
                    50,
                    400);

            ScenarioMetrics httpBatch = runHttpScenario(
                    "HTTP POST /orders (FSYNC_EVERY_BATCH)",
                    scratchDir.resolve("http-batch.wal"),
                    32,
                    400,
                    6_000);

            System.out.println();
            System.out.println("| Scenario | Threads | Ops | Throughput (ops/s) | p50 (us) | p95 (us) | p99 (us) | p99.9 (us) | max (us) |");
            System.out.println("| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |");
            for (ScenarioMetrics m : java.util.stream.Stream.of(java.util.List.of(noFsync), batchRuns, java.util.List.of(cmdFsync, httpBatch)).flatMap(java.util.List::stream).toArray(ScenarioMetrics[]::new)) {
                System.out.printf(
                        Locale.ROOT,
                        "| %s | %d | %,d | %,.0f | %,.1f | %,.1f | %,.1f | %,.1f | %,.1f |%n",
                        m.label(),
                        m.workers(),
                        m.operations(),
                        m.opsPerSec(),
                        m.p50Us(),
                        m.p95Us(),
                        m.p99Us(),
                        m.p999Us(),
                        m.maxUs());
            }
        } finally {
            deleteTree(scratchDir);
        }
    }

    private static ScenarioMetrics runEngineScenario(
            String label,
            Path walPath,
            FlushPolicy policy,
            int workers,
            int warmupOps,
            int measuredOps) throws Exception {
        EngineConfig cfg = new EngineConfig(walPath, policy, 32_768, 32_768, 65_536, 256);
        try (EngineRuntime runtime = new EngineRuntime(cfg)) {
            runtime.start();
            executeEngineBatch(runtime, "warm", workers, warmupOps, null);

            long[] latenciesNs = new long[measuredOps];
            long elapsedNs = executeEngineBatch(runtime, "meas", workers, measuredOps, latenciesNs);
            return summarize(label, workers, measuredOps, elapsedNs, latenciesNs);
        }
    }

    private static long executeEngineBatch(
            EngineRuntime runtime,
            String prefix,
            int workers,
            int totalOps,
            long[] latenciesNs) throws Exception {
        int opsPerWorker = totalOps / workers;
        ExecutorService pool = workers > 8
                ? Executors.newVirtualThreadPerTaskExecutor()
                : Executors.newFixedThreadPool(workers);
        CountDownLatch ready = new CountDownLatch(workers);
        CountDownLatch startGate = new CountDownLatch(1);
        CountDownLatch finished = new CountDownLatch(workers);

        for (int w = 0; w < workers; w++) {
            final int workerIdx = w;
            final int baseSlot = w * opsPerWorker;
            final int workerCount = (w == workers - 1) ? (totalOps - baseSlot) : opsPerWorker;
            pool.submit(() -> {
                ready.countDown();
                try {
                    startGate.await();
                    for (int i = 0; i < workerCount; i++) {
                        int slot = baseSlot + i;
                        String symbol = SYMBOLS[(slot + workerIdx) & 3];
                        Side side = ((slot + workerIdx) & 1) == 0 ? Side.BUY : Side.SELL;
                        OrderType type = (i % 20 == 19) ? OrderType.MARKET : OrderType.LIMIT;
                        long price = type == OrderType.LIMIT ? 10_000L + (slot % 15) : 0L;
                        long qty = 10L + (i % 5) * 5L;
                        String cid = prefix + "-" + workerIdx + "-" + i;

                        long t0 = System.nanoTime();
                        CompletableFuture<EngineOutput> fut = submitWithBackoff(
                                runtime, cid, symbol, side, type, price, qty);
                        fut.get(30, TimeUnit.SECONDS);
                        long dt = System.nanoTime() - t0;
                        if (latenciesNs != null) {
                            latenciesNs[slot] = dt;
                        }
                    }
                } catch (Exception e) {
                    throw new RuntimeException(e);
                } finally {
                    finished.countDown();
                }
            });
        }

        ready.await();
        long wallStart = System.nanoTime();
        startGate.countDown();
        if (!finished.await(120, TimeUnit.SECONDS)) {
            pool.shutdownNow();
            throw new IllegalStateException("Engine load scenario timed out: " + prefix);
        }
        long wallElapsed = System.nanoTime() - wallStart;
        pool.shutdown();
        return wallElapsed;
    }

    private static CompletableFuture<EngineOutput> submitWithBackoff(
            EngineRuntime runtime,
            String cid,
            String symbol,
            Side side,
            OrderType type,
            long price,
            long qty) throws InterruptedException {
        while (true) {
            try {
                return runtime.gateway().submitOrder(cid, symbol, side, type, price, qty);
            } catch (QueueFullException full) {
                Thread.onSpinWait();
            }
        }
    }

    private static ScenarioMetrics runHttpScenario(
            String label,
            Path walPath,
            int workers,
            int warmupOps,
            int measuredOps) throws Exception {
        String[] bootArgs = {
            "--server.port=0",
            "--logging.level.root=WARN",
            "--ome.journal-path=" + walPath,
            "--ome.flush-policy=FSYNC_EVERY_BATCH",
            "--ome.projection.enabled=false",
            "--ome.feed.enabled=false"
        };

        try (ConfigurableApplicationContext ctx = SpringApplication.run(OrderMatchingEngineApplication.class, bootArgs)) {
            int port = ((ServletWebServerApplicationContext) ctx).getWebServer().getPort();
            URI endpoint = URI.create("http://localhost:" + port + "/orders");
            HttpClient client = HttpClient.newBuilder()
                    .version(HttpClient.Version.HTTP_1_1)
                    .build();

            executeHttpBatch(client, endpoint, "hwarm", workers, warmupOps, null);
            long[] latenciesNs = new long[measuredOps];
            long elapsedNs = executeHttpBatch(client, endpoint, "hmeas", workers, measuredOps, latenciesNs);
            return summarize(label, workers, measuredOps, elapsedNs, latenciesNs);
        }
    }

    private static long executeHttpBatch(
            HttpClient client,
            URI endpoint,
            String prefix,
            int workers,
            int totalOps,
            long[] latenciesNs) throws Exception {
        int opsPerWorker = totalOps / workers;
        ExecutorService pool = workers > 8
                ? Executors.newVirtualThreadPerTaskExecutor()
                : Executors.newFixedThreadPool(workers);
        CountDownLatch ready = new CountDownLatch(workers);
        CountDownLatch startGate = new CountDownLatch(1);
        CountDownLatch finished = new CountDownLatch(workers);

        for (int w = 0; w < workers; w++) {
            final int workerIdx = w;
            final int baseSlot = w * opsPerWorker;
            final int workerCount = (w == workers - 1) ? (totalOps - baseSlot) : opsPerWorker;
            pool.submit(() -> {
                ready.countDown();
                try {
                    startGate.await();
                    for (int i = 0; i < workerCount; i++) {
                        int slot = baseSlot + i;
                        String symbol = SYMBOLS[slot & 3];
                        String side = ((slot + workerIdx) & 1) == 0 ? "BUY" : "SELL";
                        long price = 10_000L + (slot % 12);
                        long qty = 10L + (i % 4) * 5L;
                        String payload = "{\"clientOrderId\":\"" + prefix + "-" + workerIdx + "-" + i
                                + "\",\"symbol\":\"" + symbol
                                + "\",\"side\":\"" + side
                                + "\",\"type\":\"LIMIT\",\"price\":" + price
                                + ",\"quantity\":" + qty + "}";

                        HttpRequest req = HttpRequest.newBuilder(endpoint)
                                .header("Content-Type", "application/json")
                                .POST(HttpRequest.BodyPublishers.ofString(payload))
                                .build();

                        long t0 = System.nanoTime();
                        HttpResponse<Void> resp = client.send(req, HttpResponse.BodyHandlers.discarding());
                        long dt = System.nanoTime() - t0;
                        int code = resp.statusCode();
                        if (code != 200 && code != 201) {
                            throw new IllegalStateException("Unexpected HTTP status " + code);
                        }
                        if (latenciesNs != null) {
                            latenciesNs[slot] = dt;
                        }
                    }
                } catch (Exception e) {
                    throw new RuntimeException(e);
                } finally {
                    finished.countDown();
                }
            });
        }

        ready.await();
        long wallStart = System.nanoTime();
        startGate.countDown();
        if (!finished.await(120, TimeUnit.SECONDS)) {
            pool.shutdownNow();
            throw new IllegalStateException("HTTP load scenario timed out: " + prefix);
        }
        long wallElapsed = System.nanoTime() - wallStart;
        pool.shutdown();
        return wallElapsed;
    }

    private static ScenarioMetrics summarize(
            String label,
            int workers,
            int count,
            long wallElapsedNs,
            long[] latenciesNs) {
        Arrays.sort(latenciesNs);
        double seconds = wallElapsedNs / 1_000_000_000.0;
        double opsPerSec = count / seconds;
        return new ScenarioMetrics(
                label,
                workers,
                count,
                opsPerSec,
                percentileUs(latenciesNs, 0.50),
                percentileUs(latenciesNs, 0.95),
                percentileUs(latenciesNs, 0.99),
                percentileUs(latenciesNs, 0.999),
                latenciesNs[count - 1] / 1_000.0);
    }

    private static double percentileUs(long[] sortedNs, double quantile) {
        int idx = (int) Math.ceil(quantile * sortedNs.length) - 1;
        int clamped = Math.max(0, Math.min(sortedNs.length - 1, idx));
        return sortedNs[clamped] / 1_000.0;
    }

    private static void deleteTree(Path root) throws IOException {
        if (!Files.exists(root)) {
            return;
        }
        try (Stream<Path> walk = Files.walk(root)) {
            for (Path p : walk.sorted(Comparator.reverseOrder()).toList()) {
                Files.deleteIfExists(p);
            }
        }
    }
}
