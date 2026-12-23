package com.ome.journal;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.ome.core.BookLevelSnapshot;
import com.ome.core.OrderStatus;
import com.ome.core.OrderType;
import com.ome.core.Side;
import com.ome.core.Trade;
import com.ome.engine.EngineConfig;
import com.ome.engine.EngineOutput;
import com.ome.engine.EngineRuntime;
import com.ome.engine.MatchingEngine;
import java.io.File;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.TimeUnit;
import java.util.zip.CRC32;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class JournalRecoveryTest {

    @TempDir
    Path tempDir;

    @Test
    void codecRoundTripsSubmitAndCancelAndDetectsCorruption() {
        JournalRecord.SubmitOrderRecord submit = new JournalRecord.SubmitOrderRecord(
                42L, 123456L, "client-abc", "NVDA", Side.BUY, OrderType.LIMIT, 14500L, 250L);
        byte[] submitBytes = JournalCodec.encodeToBytes(submit);
        ByteBuffer sb = ByteBuffer.wrap(submitBytes);
        int sLen = sb.getInt();
        byte[] sBody = new byte[sLen + JournalCodec.CRC_BYTES];
        sb.get(sBody);
        assertEquals(submit, JournalCodec.decodeBody(sLen, sBody, new CRC32()));

        // Flip a payload byte -> CRC mismatch
        byte[] corrupted = sBody.clone();
        corrupted[5] ^= 0x01;
        assertThrows(IllegalArgumentException.class, () -> JournalCodec.decodeBody(sLen, corrupted, new CRC32()));

        JournalRecord.CancelOrderRecord cancel = new JournalRecord.CancelOrderRecord(43L, 123457L, 42L);
        byte[] cancelBytes = JournalCodec.encodeToBytes(cancel);
        ByteBuffer cb = ByteBuffer.wrap(cancelBytes);
        int cLen = cb.getInt();
        byte[] cBody = new byte[cLen + JournalCodec.CRC_BYTES];
        cb.get(cBody);
        assertEquals(cancel, JournalCodec.decodeBody(cLen, cBody, new CRC32()));
    }

    @Test
    void truncatesPartialHeaderPartialBodyAndCorruptedCrcTailThenAppendsCleanly() throws Exception {
        JournalRecord r1 = new JournalRecord.SubmitOrderRecord(1, 100, "c1", "AAPL", Side.SELL, OrderType.LIMIT, 100, 10);
        JournalRecord r2 = new JournalRecord.SubmitOrderRecord(2, 101, "c2", "AAPL", Side.BUY, OrderType.LIMIT, 100, 5);
        JournalRecord r3 = new JournalRecord.CancelOrderRecord(3, 102, 1);

        // Case 1: partial 2-byte length header at tail
        Path p1 = tempDir.resolve("partial-header.wal");
        try (BinaryJournal j = new BinaryJournal(p1, FlushPolicy.FSYNC_EVERY_BATCH)) {
            j.appendBatch(List.of(r1, r2));
        }
        long goodSize = Files.size(p1);
        Files.write(p1, new byte[]{0x00, 0x01}, StandardOpenOption.APPEND);
        verifyTruncatedAndResumable(p1, goodSize, 2, r3);

        // Case 2: half-written body at tail
        Path p2 = tempDir.resolve("partial-body.wal");
        try (BinaryJournal j = new BinaryJournal(p2, FlushPolicy.FSYNC_EVERY_COMMAND)) {
            j.appendBatch(List.of(r1, r2));
        }
        byte[] fullR3 = JournalCodec.encodeToBytes(r3);
        byte[] halfR3 = new byte[fullR3.length / 2];
        System.arraycopy(fullR3, 0, halfR3, 0, halfR3.length);
        Files.write(p2, halfR3, StandardOpenOption.APPEND);
        verifyTruncatedAndResumable(p2, goodSize, halfR3.length, r3);

        // Case 3: corrupted CRC byte on last record
        Path p3 = tempDir.resolve("bad-crc.wal");
        try (BinaryJournal j = new BinaryJournal(p3, FlushPolicy.NO_FSYNC)) {
            j.appendBatch(List.of(r1, r2));
        }
        byte[] badCrcR3 = JournalCodec.encodeToBytes(r3);
        badCrcR3[badCrcR3.length - 1] ^= (byte) 0xFF;
        Files.write(p3, badCrcR3, StandardOpenOption.APPEND);
        verifyTruncatedAndResumable(p3, goodSize, badCrcR3.length, r3);
    }

    private void verifyTruncatedAndResumable(Path path, long expectedGoodSize, long expectedTruncated, JournalRecord next)
            throws Exception {
        List<JournalRecord> replayed = new ArrayList<>();
        try (BinaryJournal j = new BinaryJournal(path, FlushPolicy.FSYNC_EVERY_BATCH)) {
            ReplayStats stats = j.replay(replayed::add);
            assertEquals(2, stats.recordsReplayed());
            assertEquals(2, stats.lastSeq());
            assertEquals(expectedTruncated, stats.truncatedBytes());
            assertEquals(expectedGoodSize, stats.validBytes());
            assertEquals(expectedGoodSize, Files.size(path));
            j.append(next);
        }

        List<JournalRecord> secondReplay = new ArrayList<>();
        ReplayStats stats2 = BinaryJournal.replayReadOnly(path, secondReplay::add);
        assertEquals(3, stats2.recordsReplayed());
        assertEquals(3, stats2.lastSeq());
        assertEquals(0, stats2.truncatedBytes());
        assertEquals(next, secondReplay.get(2));
    }

    @Test
    void killingSubprocessAndReplayingProducesIdenticalTradesBookAndIdempotencyCache() throws Exception {
        Path journalPath = tempDir.resolve("crash.wal");
        Path readyFile = tempDir.resolve("ready.flag");
        Path tradesFile = tempDir.resolve("expected-trades.txt");

        String javaBin = Path.of(System.getProperty("java.home"), "bin", "java").toString();
        String classpath = System.getProperty("java.class.path");

        Process proc = new ProcessBuilder(
                javaBin,
                "-cp",
                classpath,
                CrashTestDriver.class.getName(),
                journalPath.toString(),
                readyFile.toString(),
                tradesFile.toString())
                .redirectErrorStream(true)
                .start();

        long deadline = System.currentTimeMillis() + 15_000L;
        while (!Files.exists(readyFile) && System.currentTimeMillis() < deadline && proc.isAlive()) {
            Thread.sleep(50);
        }
        assertTrue(Files.exists(readyFile), "Subprocess did not become ready in time");

        // Abruptly kill the JVM process (SIGKILL)
        proc.destroyForcibly();
        assertTrue(proc.waitFor(10, TimeUnit.SECONDS));

        // Append a half-written frame tail to simulate crash mid-write
        try (FileChannel ch = FileChannel.open(journalPath, StandardOpenOption.WRITE)) {
            ch.position(ch.size());
            ch.write(ByteBuffer.wrap(new byte[]{0x00, 0x00, 0x00, 0x40, 0x01, 0x02, 0x03}));
        }

        List<String> expectedTrades = Files.readAllLines(tradesFile);
        assertEquals(3, expectedTrades.size());

        // Replay deterministically via MatchingEngine directly to inspect exact reconstructed trades
        MatchingEngine replayEngine = new MatchingEngine();
        List<String> replayedTrades = new ArrayList<>();
        ReplayStats stats = BinaryJournal.replayReadOnly(journalPath, rec -> {
            EngineOutput out = replayEngine.applyRecord(rec, 0L);
            if (out.isSubmit()) {
                for (Trade t : out.matchResult().trades()) {
                    replayedTrades.add(t.tradeId() + "," + t.symbol() + "," + t.price() + "," + t.quantity()
                            + "," + t.buyOrderId() + "," + t.sellOrderId());
                }
            }
        });
        assertEquals(6, stats.recordsReplayed());
        assertEquals(7, stats.truncatedBytes());
        assertEquals(expectedTrades, replayedTrades);

        // Restart full EngineRuntime against the same WAL -> truncates tail, rebuilds book + idempotency cache
        try (EngineRuntime recovered = new EngineRuntime(EngineConfig.defaults(journalPath))) {
            recovered.start();
            assertEquals(6, recovered.replayStats().recordsReplayed());
            assertEquals(7, recovered.replayStats().truncatedBytes());
            assertEquals(6, recovered.lastSeq());

            // 100 - 70 filled - 10 market sell = 20 resting BUY @ 10006; bid-cancel was cancelled
            assertEquals(
                    List.of(new BookLevelSnapshot(10006, 20, 1)),
                    recovered.readModel().getBookSnapshot("AAPL").bids());
            assertTrue(recovered.readModel().getBookSnapshot("AAPL").asks().isEmpty());
            assertEquals(OrderStatus.CANCELLED, recovered.readModel().getOrder("bid-cancel").status());

            // Retry buy-1 after crash recovery -> returns original result without re-matching
            EngineOutput duplicateRetry = recovered.gateway()
                    .submitOrder("buy-1", "AAPL", Side.BUY, OrderType.LIMIT, 10006, 100)
                    .get(5, TimeUnit.SECONDS);
            assertTrue(duplicateRetry.duplicate());
            assertEquals(OrderStatus.PARTIALLY_FILLED, duplicateRetry.matchResult().status());
            assertEquals(70, duplicateRetry.matchResult().filledQuantity());
            assertEquals(30, duplicateRetry.matchResult().restingQuantity());
            assertEquals(2, duplicateRetry.matchResult().trades().size());
        }
        assertFalse(Files.exists(Path.of("nonexistent" + File.separator + "wal")));
    }

    @Test
    void refusesToStartAndPreservesFileOnMidFileBitFlip() throws Exception {
        Path journalPath = tempDir.resolve("midfile-corrupt.wal");
        List<JournalRecord> records = new ArrayList<>();
        for (int i = 1; i <= 10; i++) {
            records.add(new JournalRecord.SubmitOrderRecord(
                    i, 1_000L + i, "ord-" + i, "AAPL", Side.BUY, OrderType.LIMIT, 100L + i, 10L));
        }
        try (BinaryJournal j = new BinaryJournal(journalPath, FlushPolicy.FSYNC_EVERY_BATCH)) {
            j.appendBatch(records);
        }

        // Flip 1 bit inside the payload of the 2nd record (leaving records 3..10 intact after it).
        int firstFrameSize = JournalCodec.frameSize(records.get(0));
        byte[] bytes = Files.readAllBytes(journalPath);
        bytes[firstFrameSize + JournalCodec.LENGTH_FIELD_BYTES + 10] ^= 0x04;
        Files.write(journalPath, bytes);

        long sizeBefore = Files.size(journalPath);
        try (EngineRuntime runtime = new EngineRuntime(EngineConfig.defaults(journalPath))) {
            assertThrows(JournalCorruptionException.class, runtime::start);
            assertFalse(runtime.isHealthy());
        }
        // File MUST NOT be truncated when mid-file corruption occurs.
        assertEquals(sizeBefore, Files.size(journalPath));
        assertTrue(java.util.Arrays.equals(bytes, Files.readAllBytes(journalPath)));
    }

    @Test
    void refusesToStartAndPreservesFileOnCorruptedMidFileLength() throws Exception {
        Path journalPath = tempDir.resolve("midfile-bad-len.wal");
        List<JournalRecord> records = new ArrayList<>();
        for (int i = 1; i <= 10; i++) {
            records.add(new JournalRecord.SubmitOrderRecord(
                    i, 1_000L + i, "ord-" + i, "AAPL", Side.BUY, OrderType.LIMIT, 100L + i, 10L));
        }
        try (BinaryJournal j = new BinaryJournal(journalPath, FlushPolicy.FSYNC_EVERY_BATCH)) {
            j.appendBatch(records);
        }

        // Corrupt the length prefix of the 2nd record.
        int firstFrameSize = JournalCodec.frameSize(records.get(0));
        byte[] bytes = Files.readAllBytes(journalPath);
        bytes[firstFrameSize] = 0x7F;
        Files.write(journalPath, bytes);

        long sizeBefore = Files.size(journalPath);
        try (BinaryJournal j = new BinaryJournal(journalPath, FlushPolicy.FSYNC_EVERY_BATCH)) {
            assertThrows(JournalCorruptionException.class, () -> j.replay(r -> {}));
        }
        assertEquals(sizeBefore, Files.size(journalPath));
    }

    @Test
    void refusesToStartWhenMidFileLengthCorruptedToValidUpperBound() throws Exception {
        for (int badLength : new int[]{500, 1_000}) {
            Path journalPath = tempDir.resolve("midfile-len-" + badLength + ".wal");
            List<JournalRecord> records = new ArrayList<>();
            for (int i = 1; i <= 10; i++) {
                records.add(new JournalRecord.SubmitOrderRecord(
                        i, 1_000L + i, "ord-" + i, "AAPL", Side.BUY, OrderType.LIMIT, 100L + i, 10L));
            }
            try (BinaryJournal j = new BinaryJournal(journalPath, FlushPolicy.FSYNC_EVERY_BATCH)) {
                j.appendBatch(records);
            }

            // Overwrite ONLY the 4-byte length field of record 2 with 500 or 1000 (<= MAX_LENGTH, > remaining file).
            int firstFrameSize = JournalCodec.frameSize(records.get(0));
            byte[] bytes = Files.readAllBytes(journalPath);
            ByteBuffer.wrap(bytes, firstFrameSize, 4).putInt(badLength);
            Files.write(journalPath, bytes);

            long sizeBefore = Files.size(journalPath);
            try (EngineRuntime runtime = new EngineRuntime(EngineConfig.defaults(journalPath))) {
                assertThrows(JournalCorruptionException.class, runtime::start);
                assertFalse(runtime.isHealthy());
            }
            // File MUST NOT be truncated to 1 record when records 3..10 still exist after the damaged length field.
            assertEquals(sizeBefore, Files.size(journalPath));
            assertTrue(java.util.Arrays.equals(bytes, Files.readAllBytes(journalPath)));
        }
    }

    @Test
    void refusesToStartWhenRecord1LengthCorruptedToExactEof() throws Exception {
        Path journalPath = tempDir.resolve("record1-exact-eof-len.wal");
        List<JournalRecord> records = new ArrayList<>();
        for (int i = 1; i <= 10; i++) {
            records.add(new JournalRecord.SubmitOrderRecord(
                    i, 1_000L + i, "ord-" + i, "AAPL", Side.BUY, OrderType.LIMIT, 100L + i, 10L));
        }
        try (BinaryJournal j = new BinaryJournal(journalPath, FlushPolicy.FSYNC_EVERY_BATCH)) {
            j.appendBatch(records);
        }

        byte[] bytes = Files.readAllBytes(journalPath);
        int badLength = bytes.length - (JournalCodec.LENGTH_FIELD_BYTES + JournalCodec.CRC_BYTES);
        ByteBuffer.wrap(bytes, 0, 4).putInt(badLength);
        Files.write(journalPath, bytes);

        long sizeBefore = Files.size(journalPath);
        try (EngineRuntime runtime = new EngineRuntime(EngineConfig.defaults(journalPath))) {
            assertThrows(JournalCorruptionException.class, runtime::start);
            assertFalse(runtime.isHealthy());
        }
        // File MUST NOT be truncated to 0 records when records 2..10 still exist.
        assertEquals(sizeBefore, Files.size(journalPath));
        assertTrue(java.util.Arrays.equals(bytes, Files.readAllBytes(journalPath)));
    }
}
