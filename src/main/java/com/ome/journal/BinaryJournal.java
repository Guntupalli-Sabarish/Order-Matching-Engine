package com.ome.journal;

import java.io.Closeable;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.List;
import java.util.function.Consumer;
import java.util.zip.CRC32;

/**
 * Append-only binary Write-Ahead Log backed by {@link FileChannel}.
 *
 * <p>Owned exclusively by the single sequencer thread after startup replay.
 */
public final class BinaryJournal implements Closeable {

    private static final int INITIAL_BUFFER_BYTES = 256 * 1024;

    private final Path path;
    private final FlushPolicy flushPolicy;
    private final FileChannel channel;
    private final CRC32 crc = new CRC32();
    private ByteBuffer writeBuffer = ByteBuffer.allocate(INITIAL_BUFFER_BYTES);

    public BinaryJournal(Path path, FlushPolicy flushPolicy) {
        this.path = path;
        this.flushPolicy = flushPolicy;
        try {
            Path parent = path.toAbsolutePath().getParent();
            if (parent != null) {
                Files.createDirectories(parent);
            }
            this.channel = FileChannel.open(
                    path,
                    StandardOpenOption.CREATE,
                    StandardOpenOption.READ,
                    StandardOpenOption.WRITE);
        } catch (IOException e) {
            throw new UncheckedIOException("Failed to open journal at " + path, e);
        }
    }

    public Path path() {
        return path;
    }

    public FlushPolicy flushPolicy() {
        return flushPolicy;
    }

    /**
     * Replays all valid frames from byte 0. If a partial or CRC-corrupted tail is detected,
     * truncates the file back to the last valid frame boundary and fsyncs metadata + content.
     */
    public ReplayStats replay(Consumer<JournalRecord> consumer) {
        try {
            ReplayStats stats = readFrames(channel, consumer);
            if (stats.truncatedBytes() > 0) {
                channel.truncate(stats.validBytes());
                channel.force(true);
            }
            channel.position(stats.validBytes());
            return stats;
        } catch (IOException e) {
            throw new UncheckedIOException("Failed to replay journal at " + path, e);
        }
    }

    /**
     * Opens a separate read-only channel to replay records without disturbing the live writer.
     * Used by the async PostgreSQL projector to catch up after a restart or outage.
     */
    public static ReplayStats replayReadOnly(Path path, Consumer<JournalRecord> consumer) {
        if (!Files.exists(path)) {
            return new ReplayStats(0L, 0L, 0L, 0L);
        }
        try (FileChannel readChannel = FileChannel.open(path, StandardOpenOption.READ)) {
            return readFrames(readChannel, consumer);
        } catch (IOException e) {
            throw new UncheckedIOException("Failed to read-only replay journal at " + path, e);
        }
    }

    private static ReplayStats readFrames(FileChannel ch, Consumer<JournalRecord> consumer) throws IOException {
        long fileSize = ch.size();
        long offset = 0L;
        long records = 0L;
        long lastSeq = 0L;
        CRC32 readCrc = new CRC32();
        ByteBuffer lengthBuf = ByteBuffer.allocate(JournalCodec.LENGTH_FIELD_BYTES);

        ch.position(0L);
        while (offset < fileSize) {
            long remainingFile = fileSize - offset;
            if (remainingFile < JournalCodec.LENGTH_FIELD_BYTES) {
                // Incomplete trailing length prefix at EOF -> safe to truncate tail.
                break;
            }

            lengthBuf.clear();
            int lenRead = readFully(ch, lengthBuf, offset);
            if (lenRead < JournalCodec.LENGTH_FIELD_BYTES) {
                break;
            }
            lengthBuf.flip();
            int bodyLen = lengthBuf.getInt();
            if (bodyLen < JournalCodec.MIN_LENGTH || bodyLen > JournalCodec.MAX_LENGTH) {
                throw new JournalCorruptionException(
                        "Invalid WAL frame length " + bodyLen + " (fileSize=" + fileSize + ")", offset);
            }

            long frameBytes = (long) JournalCodec.LENGTH_FIELD_BYTES + bodyLen + JournalCodec.CRC_BYTES;
            if (remainingFile < frameBytes) {
                // Incomplete last record: if enough header bytes exist, verify monotonic seq & valid type
                // so a corrupted mid-file length field does not masquerade as a torn tail.
                if (remainingFile >= JournalCodec.LENGTH_FIELD_BYTES + JournalCodec.HEADER_BYTES) {
                    ByteBuffer hdr = ByteBuffer.allocate(JournalCodec.HEADER_BYTES);
                    if (readFully(ch, hdr, offset + JournalCodec.LENGTH_FIELD_BYTES) == JournalCodec.HEADER_BYTES) {
                        hdr.flip();
                        long candidateSeq = hdr.getLong();
                        hdr.getLong(); // timestamp
                        byte typeCode = hdr.get();
                        boolean validType = (typeCode == JournalRecordType.SUBMIT_ORDER.code()
                                || typeCode == JournalRecordType.CANCEL_ORDER.code());
                        boolean validSeq = candidateSeq > lastSeq
                                && (lastSeq == 0L || candidateSeq == lastSeq + 1L);
                        if (!validType || !validSeq) {
                            throw new JournalCorruptionException(
                                    "Corrupted WAL header/length at offset " + offset
                                            + " (bodyLen=" + bodyLen + ", remaining=" + remainingFile + ")",
                                    offset);
                        }
                    }
                }
                break;
            }

            byte[] bodyAndCrc = new byte[bodyLen + JournalCodec.CRC_BYTES];
            ByteBuffer bodyBuf = ByteBuffer.wrap(bodyAndCrc);
            int bodyRead = readFully(ch, bodyBuf, offset + JournalCodec.LENGTH_FIELD_BYTES);
            if (bodyRead < bodyAndCrc.length) {
                break;
            }

            JournalRecord record;
            try {
                record = JournalCodec.decodeBody(bodyLen, bodyAndCrc, readCrc);
            } catch (IllegalArgumentException corrupted) {
                if (remainingFile > frameBytes) {
                    throw new JournalCorruptionException(
                            "Mid-file WAL corruption detected with " + (remainingFile - frameBytes)
                                    + " trailing bytes remaining",
                            offset,
                            corrupted);
                }
                // Corrupted final record at exact EOF (torn flush) -> truncate only this last record.
                break;
            }

            offset += frameBytes;
            records++;
            if (record.seq() > lastSeq) {
                lastSeq = record.seq();
            }
            consumer.accept(record);
        }

        long truncatedBytes = fileSize - offset;
        return new ReplayStats(records, lastSeq, truncatedBytes, offset);
    }

    public void append(JournalRecord record) {
        try {
            int frameSize = JournalCodec.frameSize(record);
            ensureCapacity(frameSize);
            writeBuffer.clear();
            JournalCodec.encode(record, writeBuffer, crc);
            writeBuffer.flip();
            writeFully(writeBuffer);
            if (flushPolicy == FlushPolicy.FSYNC_EVERY_COMMAND || flushPolicy == FlushPolicy.FSYNC_EVERY_BATCH) {
                channel.force(false);
            }
        } catch (IOException e) {
            throw new UncheckedIOException("Failed to append record seq=" + record.seq(), e);
        }
    }

    public void appendBatch(List<JournalRecord> records) {
        if (records.isEmpty()) {
            return;
        }
        try {
            if (flushPolicy == FlushPolicy.FSYNC_EVERY_COMMAND) {
                for (JournalRecord record : records) {
                    append(record);
                }
                return;
            }

            int totalBytes = 0;
            for (JournalRecord record : records) {
                totalBytes += JournalCodec.frameSize(record);
            }
            ensureCapacity(totalBytes);
            writeBuffer.clear();
            for (JournalRecord record : records) {
                JournalCodec.encode(record, writeBuffer, crc);
            }
            writeBuffer.flip();
            writeFully(writeBuffer);

            if (flushPolicy == FlushPolicy.FSYNC_EVERY_BATCH) {
                channel.force(false);
            }
        } catch (IOException e) {
            throw new UncheckedIOException("Failed to append batch of " + records.size() + " records", e);
        }
    }

    public void force() {
        try {
            channel.force(false);
        } catch (IOException e) {
            throw new UncheckedIOException("Failed to force journal at " + path, e);
        }
    }

    public long sizeBytes() {
        try {
            return channel.size();
        } catch (IOException e) {
            throw new UncheckedIOException("Failed to query journal size at " + path, e);
        }
    }

    private void ensureCapacity(int needed) {
        if (writeBuffer.capacity() < needed) {
            int newCap = Math.max(needed, writeBuffer.capacity() * 2);
            writeBuffer = ByteBuffer.allocate(newCap);
        }
    }

    private void writeFully(ByteBuffer src) throws IOException {
        while (src.hasRemaining()) {
            channel.write(src);
        }
    }

    private static int readFully(FileChannel ch, ByteBuffer dst, long position) throws IOException {
        int total = 0;
        while (dst.hasRemaining()) {
            int n = ch.read(dst, position + total);
            if (n < 0) {
                break;
            }
            total += n;
        }
        return total;
    }

    @Override
    public void close() {
        try {
            if (channel.isOpen()) {
                channel.force(true);
                channel.close();
            }
        } catch (IOException e) {
            throw new UncheckedIOException("Failed to close journal at " + path, e);
        }
    }
}
