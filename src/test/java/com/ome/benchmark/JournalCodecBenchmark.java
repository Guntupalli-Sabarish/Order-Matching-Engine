package com.ome.benchmark;

import com.ome.core.OrderType;
import com.ome.core.Side;
import com.ome.journal.JournalCodec;
import com.ome.journal.JournalRecord;
import java.nio.ByteBuffer;
import java.util.zip.CRC32;
import org.openjdk.jmh.annotations.*;
import org.openjdk.jmh.infra.Blackhole;

@State(Scope.Thread)
public class JournalCodecBenchmark {

    private JournalRecord.SubmitOrderRecord sampleSubmit;
    private ByteBuffer encodeBuffer;
    private CRC32 checksum;
    private int encodedBodyLen;
    private byte[] encodedBodyAndCrc;

    @Setup(Level.Trial)
    public void initFixtures() {
        sampleSubmit = new JournalRecord.SubmitOrderRecord(
                10_001L, 1_700_000_000_000L, "client-ord-10001", "AAPL", Side.BUY, OrderType.LIMIT, 10006L, 100L);
        encodeBuffer = ByteBuffer.allocate(JournalCodec.frameSize(sampleSubmit));
        checksum = new CRC32();

        byte[] fullFrame = JournalCodec.encodeToBytes(sampleSubmit);
        ByteBuffer reader = ByteBuffer.wrap(fullFrame);
        encodedBodyLen = reader.getInt();
        encodedBodyAndCrc = new byte[encodedBodyLen + JournalCodec.CRC_BYTES];
        reader.get(encodedBodyAndCrc);
    }

    @Benchmark
    public void encodeSubmitFrame(Blackhole sink) {
        encodeBuffer.clear();
        JournalCodec.encode(sampleSubmit, encodeBuffer, checksum);
        sink.consume(encodeBuffer.position());
    }

    @Benchmark
    public void decodeSubmitFrame(Blackhole sink) {
        JournalRecord decoded = JournalCodec.decodeBody(encodedBodyLen, encodedBodyAndCrc, checksum);
        sink.consume(decoded);
    }
}
