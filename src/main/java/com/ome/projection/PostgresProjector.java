package com.ome.projection;

import com.ome.api.EngineOutputListener;
import com.ome.api.OmeProperties;
import com.ome.core.CancelResult;
import com.ome.core.MatchResult;
import com.ome.core.OrderLimits;
import com.ome.core.OrderStatus;
import com.ome.core.Trade;
import com.ome.engine.EngineEvent;
import com.ome.engine.EngineOutput;
import com.ome.engine.MatchingEngine;
import com.ome.journal.BinaryJournal;
import com.ome.journal.ReplayStats;
import jakarta.annotation.PostConstruct;
import jakarta.annotation.PreDestroy;
import java.io.Closeable;
import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.sql.Types;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import javax.sql.DataSource;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.core.io.ClassPathResource;
import org.springframework.stereotype.Component;

/**
 * Asynchronous PostgreSQL projector that runs completely off the matching hot path.
 *
 * <p>Skips any {@code seq <= last_applied_seq} stored in {@code projector_checkpoint}.
 * If the database is down or the bounded live queue overflows, matching continues unaffected
 * and this thread catches up from the append-only WAL via read-only replay when the database recovers.
 */
@Component
@ConditionalOnProperty(name = "ome.projection.enabled", havingValue = "true", matchIfMissing = true)
public class PostgresProjector implements EngineOutputListener, Closeable {

    private static final Logger log = LoggerFactory.getLogger(PostgresProjector.class);

    private static final String INSERT_ORDER_SQL = """
            INSERT INTO orders (
                order_id, client_order_id, symbol, side, order_type, price,
                original_qty, filled_qty, remaining_qty, cancelled_qty,
                status, reject_reason, created_seq, last_seq, timestamp_ms
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            ON CONFLICT (order_id) DO NOTHING
            """;

    private static final String UPDATE_MAKER_SQL = """
            UPDATE orders
            SET filled_qty = original_qty - ?,
                remaining_qty = ?,
                status = ?,
                last_seq = ?
            WHERE order_id = ? AND last_seq < ?
            """;

    private static final String UPDATE_CANCEL_SQL = """
            UPDATE orders
            SET filled_qty = ?,
                remaining_qty = 0,
                cancelled_qty = ?,
                status = 'CANCELLED',
                last_seq = ?
            WHERE order_id = ? AND last_seq < ?
            """;

    private static final String INSERT_TRADE_SQL = """
            INSERT INTO trades (
                trade_id, symbol, price, quantity,
                buy_order_id, buy_client_order_id,
                sell_order_id, sell_client_order_id,
                aggressor_order_id, aggressor_side,
                seq, timestamp_ms
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            ON CONFLICT (trade_id) DO NOTHING
            """;

    private static final String UPDATE_CHECKPOINT_SQL = """
            UPDATE projector_checkpoint
            SET last_applied_seq = GREATEST(last_applied_seq, ?),
                updated_at = NOW()
            WHERE id = 1
            """;

    private final DataSource dataSource;
    private final Path journalPath;
    private final ArrayBlockingQueue<EngineOutput> queue;
    private final int batchSize;
    private final long retryBackoffMs;
    private final String schemaSql;

    private final AtomicBoolean running = new AtomicBoolean(false);
    private final AtomicBoolean schemaInitialized = new AtomicBoolean(false);
    private final AtomicBoolean catchupRequired = new AtomicBoolean(true);
    private final AtomicBoolean healthy = new AtomicBoolean(false);
    private final AtomicLong lastAppliedSeq = new AtomicLong(0L);
    private final AtomicLong skippedCount = new AtomicLong(0L);
    private final AtomicLong appliedCount = new AtomicLong(0L);
    private final AtomicLong overflowCount = new AtomicLong(0L);
    private volatile String lastError;

    private Thread workerThread;

    public PostgresProjector(DataSource dataSource, OmeProperties properties) {
        this.dataSource = dataSource;
        this.journalPath = Path.of(properties.getJournalPath());
        this.queue = new ArrayBlockingQueue<>(properties.getProjection().getQueueCapacity());
        this.batchSize = properties.getProjection().getBatchSize();
        this.retryBackoffMs = properties.getProjection().getRetryBackoffMs();
        this.schemaSql = loadSchemaSql();
    }

    @PostConstruct
    public void start() {
        if (!running.compareAndSet(false, true)) {
            return;
        }
        workerThread = new Thread(this::runLoop, "ome-pg-projector");
        workerThread.setDaemon(true);
        workerThread.start();
    }

    @Override
    public void accept(EngineOutput output) {
        if (!queue.offer(output)) {
            overflowCount.incrementAndGet();
            catchupRequired.set(true);
        }
    }

    private void runLoop() {
        List<EngineOutput> batch = new ArrayList<>(batchSize);
        while (running.get() || !queue.isEmpty()) {
            try {
                if (!schemaInitialized.get()) {
                    initSchemaAndCheckpoint();
                }

                if (catchupRequired.get()) {
                    catchUpFromJournal();
                    catchupRequired.set(false);
                }

                EngineOutput first = queue.poll(100, TimeUnit.MILLISECONDS);
                if (first == null) {
                    healthy.set(true);
                    continue;
                }

                batch.clear();
                batch.add(first);
                queue.drainTo(batch, batchSize - 1);

                processBatch(batch);
                healthy.set(true);
                lastError = null;
            } catch (InterruptedException e) {
                if (!running.get()) {
                    Thread.currentThread().interrupt();
                    break;
                }
            } catch (Exception e) {
                healthy.set(false);
                catchupRequired.set(true);
                lastError = e.getMessage();
                log.debug("PostgreSQL projection unavailable (matching continues): {}", e.getMessage());
                sleepQuietly(retryBackoffMs);
            }
        }
    }

    private void initSchemaAndCheckpoint() throws SQLException {
        try (Connection conn = dataSource.getConnection()) {
            conn.setAutoCommit(false);
            try (Statement stmt = conn.createStatement()) {
                for (String raw : schemaSql.split(";")) {
                    String sql = raw.trim();
                    if (!sql.isEmpty()) {
                        stmt.execute(sql);
                    }
                }
            }
            long checkpoint = queryCheckpoint(conn);
            conn.commit();
            lastAppliedSeq.set(checkpoint);
            schemaInitialized.set(true);
            healthy.set(true);
            lastError = null;
        }
    }

    private void catchUpFromJournal() throws SQLException {
        long dbCheckpoint;
        try (Connection conn = dataSource.getConnection()) {
            dbCheckpoint = queryCheckpoint(conn);
            lastAppliedSeq.set(dbCheckpoint);
        }

        MatchingEngine replayEngine = new MatchingEngine();
        List<EngineOutput> pending = new ArrayList<>(batchSize);
        SQLException[] failure = new SQLException[1];

        ReplayStats stats = BinaryJournal.replayReadOnly(journalPath, record -> {
            if (failure[0] != null) {
                return;
            }
            EngineOutput output = replayEngine.applyRecord(record, 0L);
            if (output.seq() <= lastAppliedSeq.get()) {
                skippedCount.incrementAndGet();
                return;
            }
            pending.add(output);
            if (pending.size() >= batchSize) {
                try {
                    applyTransaction(pending);
                    pending.clear();
                } catch (SQLException e) {
                    failure[0] = e;
                }
            }
        });

        if (failure[0] != null) {
            throw failure[0];
        }
        if (dbCheckpoint > stats.lastSeq()) {
            throw new IllegalStateException(
                    "Journal sequence (" + stats.lastSeq() + ") is behind PostgreSQL checkpoint ("
                            + dbCheckpoint + "); journal may have been deleted or reset. Refusing to skip new orders.");
        }
        if (!pending.isEmpty()) {
            applyTransaction(pending);
        }
    }

    private void processBatch(List<EngineOutput> batch) throws SQLException {
        long currentSeq = lastAppliedSeq.get();
        List<EngineOutput> toApply = new ArrayList<>(batch.size());
        for (EngineOutput output : batch) {
            if (output.seq() <= currentSeq) {
                skippedCount.incrementAndGet();
                continue;
            }
            if (output.seq() > currentSeq + 1) {
                // Gap detected (e.g., after queue overflow): replay deterministically from WAL instead.
                catchupRequired.set(true);
                if (!toApply.isEmpty()) {
                    applyTransaction(toApply);
                }
                catchUpFromJournal();
                catchupRequired.set(false);
                // After catch-up, apply any item from the current batch still ahead of checkpoint.
                long afterCatchUp = lastAppliedSeq.get();
                List<EngineOutput> remaining = new ArrayList<>();
                for (EngineOutput item : batch) {
                    if (item.seq() <= afterCatchUp) {
                        skippedCount.incrementAndGet();
                    } else {
                        remaining.add(item);
                    }
                }
                if (!remaining.isEmpty()) {
                    applyTransaction(remaining);
                }
                return;
            }
            toApply.add(output);
            currentSeq = output.seq();
        }
        if (!toApply.isEmpty()) {
            applyTransaction(toApply);
        }
    }

    private void applyTransaction(List<EngineOutput> batch) throws SQLException {
        if (batch.isEmpty()) {
            return;
        }
        try (Connection conn = dataSource.getConnection()) {
            conn.setAutoCommit(false);
            try (PreparedStatement insertOrder = conn.prepareStatement(INSERT_ORDER_SQL);
                 PreparedStatement updateMaker = conn.prepareStatement(UPDATE_MAKER_SQL);
                 PreparedStatement updateCancel = conn.prepareStatement(UPDATE_CANCEL_SQL);
                 PreparedStatement insertTrade = conn.prepareStatement(INSERT_TRADE_SQL);
                 PreparedStatement updateCheckpoint = conn.prepareStatement(UPDATE_CHECKPOINT_SQL)) {

                long maxSeq = lastAppliedSeq.get();
                int batchApplied = 0;

                for (EngineOutput output : batch) {
                    long seq = output.seq();
                    if (seq > maxSeq) {
                        maxSeq = seq;
                    }
                    if (output.duplicate()) {
                        continue;
                    }
                    if (output.isSubmit()) {
                        MatchResult mr = output.matchResult();
                        if (mr.isConflict() || !isPersistableOrder(mr)) {
                            continue;
                        }
                        insertOrder.setLong(1, mr.orderId());
                        insertOrder.setString(2, mr.clientOrderId());
                        insertOrder.setString(3, mr.symbol());
                        insertOrder.setString(4, mr.side().name());
                        insertOrder.setString(5, mr.type().name());
                        insertOrder.setLong(6, mr.price());
                        insertOrder.setLong(7, mr.originalQuantity());
                        insertOrder.setLong(8, mr.filledQuantity());
                        insertOrder.setLong(9, mr.restingQuantity());
                        insertOrder.setLong(10, mr.cancelledQuantity());
                        insertOrder.setString(11, mr.status().name());
                        if (mr.rejectReason() == null) {
                            insertOrder.setNull(12, Types.VARCHAR);
                        } else {
                            insertOrder.setString(12, mr.rejectReason());
                        }
                        insertOrder.setLong(13, mr.seq());
                        insertOrder.setLong(14, mr.seq());
                        insertOrder.setLong(15, mr.timestamp());
                        insertOrder.addBatch();

                        for (EngineEvent event : output.events()) {
                            if (event instanceof EngineEvent.TradeEvent te) {
                                Trade t = te.trade();
                                insertTrade.setLong(1, t.tradeId());
                                insertTrade.setString(2, t.symbol());
                                insertTrade.setLong(3, t.price());
                                insertTrade.setLong(4, t.quantity());
                                insertTrade.setLong(5, t.buyOrderId());
                                insertTrade.setString(6, t.buyClientOrderId());
                                insertTrade.setLong(7, t.sellOrderId());
                                insertTrade.setString(8, t.sellClientOrderId());
                                insertTrade.setLong(9, t.aggressorOrderId());
                                insertTrade.setString(10, t.aggressorSide().name());
                                insertTrade.setLong(11, t.seq());
                                insertTrade.setLong(12, t.timestamp());
                                insertTrade.addBatch();

                                String makerStatus = te.makerRemainingQuantity() == 0
                                        ? "FILLED"
                                        : "PARTIALLY_FILLED";
                                updateMaker.setLong(1, te.makerRemainingQuantity());
                                updateMaker.setLong(2, te.makerRemainingQuantity());
                                updateMaker.setString(3, makerStatus);
                                updateMaker.setLong(4, seq);
                                updateMaker.setLong(5, te.makerOrderId());
                                updateMaker.setLong(6, seq);
                                updateMaker.addBatch();
                            }
                        }
                        batchApplied++;
                    } else if (output.isCancel()) {
                        CancelResult cr = output.cancelResult();
                        if (cr.cancelled()) {
                            updateCancel.setLong(1, cr.filledQuantity());
                            updateCancel.setLong(2, cr.cancelledQuantity());
                            updateCancel.setLong(3, seq);
                            updateCancel.setLong(4, cr.orderId());
                            updateCancel.setLong(5, seq);
                            updateCancel.addBatch();
                            batchApplied++;
                        }
                    }
                }

                insertOrder.executeBatch();
                insertTrade.executeBatch();
                updateMaker.executeBatch();
                updateCancel.executeBatch();

                updateCheckpoint.setLong(1, maxSeq);
                updateCheckpoint.executeUpdate();

                conn.commit();
                lastAppliedSeq.accumulateAndGet(maxSeq, Math::max);
                appliedCount.addAndGet(batchApplied);
            } catch (SQLException e) {
                conn.rollback();
                throw e;
            }
        }
    }

    private static boolean isPersistableOrder(MatchResult mr) {
        if (mr.status() != OrderStatus.REJECTED) {
            return true;
        }
        return OrderLimits.validateIdentifier(
                        mr.clientOrderId(), "clientOrderId", OrderLimits.MAX_CLIENT_ORDER_ID_LENGTH) == null
                && OrderLimits.validateIdentifier(
                        mr.symbol(), "symbol", OrderLimits.MAX_SYMBOL_LENGTH) == null;
    }

    private static long queryCheckpoint(Connection conn) throws SQLException {
        try (PreparedStatement ps = conn.prepareStatement("SELECT last_applied_seq FROM projector_checkpoint WHERE id = 1");
             ResultSet rs = ps.executeQuery()) {
            return rs.next() ? rs.getLong(1) : 0L;
        }
    }

    private static String loadSchemaSql() {
        ClassPathResource resource = new ClassPathResource("db/schema.sql");
        try (InputStream in = resource.getInputStream()) {
            return new String(in.readAllBytes(), StandardCharsets.UTF_8);
        } catch (IOException e) {
            throw new IllegalStateException("Failed to load db/schema.sql", e);
        }
    }

    private static void sleepQuietly(long millis) {
        try {
            Thread.sleep(millis);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    public long lastAppliedSeq() {
        return lastAppliedSeq.get();
    }

    public long skippedCount() {
        return skippedCount.get();
    }

    public long appliedCount() {
        return appliedCount.get();
    }

    public long overflowCount() {
        return overflowCount.get();
    }

    public boolean isHealthy() {
        return healthy.get();
    }

    public String lastError() {
        return lastError;
    }

    public void requestCatchUp() {
        catchupRequired.set(true);
    }

    @PreDestroy
    @Override
    public void close() {
        running.set(false);
        if (workerThread != null) {
            workerThread.interrupt();
            try {
                workerThread.join(5_000L);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        }
    }
}
