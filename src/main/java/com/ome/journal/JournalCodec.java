package com.ome.journal;

import com.ome.core.OrderType;
import com.ome.core.Side;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.zip.CRC32;

/**
 * Encodes and decodes binary WAL frames:
 * <pre>
 * [length (4B) | seq (8B) | timestamp (8B) | type (1B) | payload (N B) | CRC32 (4B)]
 * </pre>
 * {@code length = 17 + N}. CRC32 covers {@code length + seq + timestamp + type + payload}.
 */
public final class JournalCodec {

    public static final int HEADER_BYTES = 17; // seq (8) + timestamp (8) + type (1)
    public static final int LENGTH_FIELD_BYTES = 4;
    public static final int CRC_BYTES = 4;
    public static final int MIN_LENGTH = HEADER_BYTES;
    public static final int MAX_LENGTH = 65_536;

    private JournalCodec() {
    }

    public static int frameSize(JournalRecord record) {
        return LENGTH_FIELD_BYTES + bodyLength(record) + CRC_BYTES;
    }

    public static int bodyLength(JournalRecord record) {
        return switch (record) {
            case JournalRecord.SubmitOrderRecord s -> {
                int clientLen = utf8Length(s.clientOrderId());
                int symbolLen = utf8Length(s.symbol());
                yield HEADER_BYTES + 2 + clientLen + 2 + symbolLen + 1 + 1 + 8 + 8;
            }
            case JournalRecord.CancelOrderRecord ignored -> HEADER_BYTES + 8;
        };
    }

    public static void encode(JournalRecord record, ByteBuffer dst, CRC32 crc) {
        int bodyLen = bodyLength(record);
        if (bodyLen < MIN_LENGTH || bodyLen > MAX_LENGTH) {
            throw new IllegalArgumentException("Record length out of bounds: " + bodyLen);
        }
        int frameStart = dst.position();

        dst.putInt(bodyLen);
        dst.putLong(record.seq());
        dst.putLong(record.timestamp());
        dst.put(record.type().code());

        switch (record) {
            case JournalRecord.SubmitOrderRecord s -> {
                putString(dst, s.clientOrderId());
                putString(dst, s.symbol());
                dst.put((byte) (s.side() == Side.BUY ? 0 : 1));
                dst.put((byte) (s.orderType() == OrderType.LIMIT ? 0 : 1));
                dst.putLong(s.price());
                dst.putLong(s.quantity());
            }
            case JournalRecord.CancelOrderRecord c -> dst.putLong(c.orderId());
        }

        int frameDataEnd = dst.position();
        int checksum = computeCrc(dst, frameStart, frameDataEnd - frameStart, crc);
        dst.putInt(checksum);
    }

    public static byte[] encodeToBytes(JournalRecord record) {
        ByteBuffer buf = ByteBuffer.allocate(frameSize(record));
        encode(record, buf, new CRC32());
        return buf.array();
    }

    public static JournalRecord decodeBody(int bodyLen, byte[] bodyAndCrc, CRC32 crc) {
        if (bodyLen < MIN_LENGTH || bodyLen > MAX_LENGTH) {
            throw new IllegalArgumentException("Corrupted record length: " + bodyLen);
        }
        if (bodyAndCrc.length != bodyLen + CRC_BYTES) {
            throw new IllegalArgumentException("Unexpected frame buffer size: " + bodyAndCrc.length);
        }

        ByteBuffer buf = ByteBuffer.wrap(bodyAndCrc);
        int storedCrc = buf.getInt(bodyLen);

        crc.reset();
        crc.update((bodyLen >>> 24) & 0xFF);
        crc.update((bodyLen >>> 16) & 0xFF);
        crc.update((bodyLen >>> 8) & 0xFF);
        crc.update(bodyLen & 0xFF);
        crc.update(bodyAndCrc, 0, bodyLen);
        int computedCrc = (int) crc.getValue();

        if (computedCrc != storedCrc) {
            throw new IllegalArgumentException(
                    "CRC32 mismatch: expected=" + storedCrc + ", computed=" + computedCrc);
        }

        long seq = buf.getLong();
        long timestamp = buf.getLong();
        JournalRecordType type = JournalRecordType.fromCode(buf.get());

        return switch (type) {
            case SUBMIT_ORDER -> {
                String clientOrderId = getString(buf, bodyLen);
                String symbol = getString(buf, bodyLen);
                ensureRemaining(buf, bodyLen, 1 + 1 + 8 + 8);
                byte sideCode = buf.get();
                Side side = switch (sideCode) {
                    case 0 -> Side.BUY;
                    case 1 -> Side.SELL;
                    default -> throw new IllegalArgumentException("Invalid side code: " + sideCode);
                };
                byte orderTypeCode = buf.get();
                OrderType orderType = switch (orderTypeCode) {
                    case 0 -> OrderType.LIMIT;
                    case 1 -> OrderType.MARKET;
                    default -> throw new IllegalArgumentException("Invalid orderType code: " + orderTypeCode);
                };
                long price = buf.getLong();
                long quantity = buf.getLong();
                if (buf.position() != bodyLen) {
                    throw new IllegalArgumentException("Trailing bytes in SUBMIT_ORDER frame");
                }
                yield new JournalRecord.SubmitOrderRecord(
                        seq, timestamp, clientOrderId, symbol, side, orderType, price, quantity);
            }
            case CANCEL_ORDER -> {
                ensureRemaining(buf, bodyLen, 8);
                long orderId = buf.getLong();
                if (buf.position() != bodyLen) {
                    throw new IllegalArgumentException("Trailing bytes in CANCEL_ORDER frame");
                }
                yield new JournalRecord.CancelOrderRecord(seq, timestamp, orderId);
            }
        };
    }

    private static int computeCrc(ByteBuffer buf, int offset, int length, CRC32 crc) {
        crc.reset();
        if (buf.hasArray()) {
            crc.update(buf.array(), buf.arrayOffset() + offset, length);
        } else {
            ByteBuffer dup = buf.duplicate();
            dup.position(offset);
            dup.limit(offset + length);
            crc.update(dup);
        }
        return (int) crc.getValue();
    }

    private static int utf8Length(String s) {
        byte[] bytes = s.getBytes(StandardCharsets.UTF_8);
        if (bytes.length > 65_535) {
            throw new IllegalArgumentException("String exceeds 65535 UTF-8 bytes");
        }
        return bytes.length;
    }

    private static void putString(ByteBuffer dst, String value) {
        byte[] bytes = value.getBytes(StandardCharsets.UTF_8);
        dst.putShort((short) bytes.length);
        dst.put(bytes);
    }

    private static String getString(ByteBuffer buf, int bodyLen) {
        ensureRemaining(buf, bodyLen, 2);
        int len = Short.toUnsignedInt(buf.getShort());
        ensureRemaining(buf, bodyLen, len);
        byte[] bytes = new byte[len];
        buf.get(bytes);
        return new String(bytes, StandardCharsets.UTF_8);
    }

    private static void ensureRemaining(ByteBuffer buf, int limit, int needed) {
        if (limit - buf.position() < needed) {
            throw new IllegalArgumentException("Truncated payload in journal frame");
        }
    }
}
