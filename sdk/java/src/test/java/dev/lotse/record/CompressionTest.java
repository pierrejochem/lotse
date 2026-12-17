package dev.lotse.record;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import dev.lotse.record.RecordFormatException.Kind;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.zip.GZIPOutputStream;
import org.junit.jupiter.api.Test;

/**
 * zstd, LZ4, gzip and snappy record blocks (ADR 0058, ADR 0061, ADR 0162): the broker's compressed batches read like
 * their plain twins, snappy in the xerial framing of Kafka's Java client too, batches compressed here read back, and
 * a block that does not decode or decodes to too much is refused. These tests run with the codec libraries on the
 * class path, as the build puts them there.
 */
class CompressionTest {
    private static final long TS = 1_700_000_000_000L;
    private static final List<Compression> CODECS =
            List.of(Compression.ZSTD, Compression.LZ4, Compression.GZIP, Compression.SNAPPY);

    /** The codec a vector's label names: {@code zstd-}, {@code lz4-}, {@code gzip-}, {@code snappy-}. */
    private static Compression codecOf(String label) {
        return Compression.valueOf(label.substring(0, label.indexOf('-')).toUpperCase(Locale.ROOT));
    }

    private static String nullable(ByteString b) {
        if (b == null) {
            return "-";
        }
        if (b.size() > 64) {
            return "#" + b.size() + ":" + String.format("%08x", Batch.crc(b.toByteArray(), 0, b.size()));
        }
        return "=" + Vectors.hex(b.toByteArray());
    }

    private static List<String> lines(String label, Batch batch) {
        List<String> out = new ArrayList<>();
        List<BatchRecord> records = batch.records();
        for (int i = 0; i < records.size(); i++) {
            BatchRecord r = records.get(i);
            String headers = r.headers().isEmpty()
                    ? "-"
                    : String.join(
                            ",",
                            r.headers().stream()
                                    .map(h -> Vectors.hex(h.key().toByteArray()) + ":" + nullable(h.value()))
                                    .toList());
            out.add(String.join(
                    " ",
                    label,
                    Integer.toString(i),
                    Long.toUnsignedString(r.offset()),
                    Long.toString(r.timestamp()),
                    nullable(r.key()),
                    nullable(r.value()),
                    headers));
        }
        return out;
    }

    private static byte[] sum(byte[] b) {
        Batch.putU32(b, 21, Batch.crc(b, 25, b.length));
        return b;
    }

    @Test
    void theBrokersCompressedBatchesReadAsWritten() {
        Map<String, List<String>> expected = new HashMap<>();
        for (String[] v : Vectors.lines("compressed-records.txt")) {
            expected.computeIfAbsent(v[0], k -> new ArrayList<>()).add(String.join(" ", v));
        }
        int seen = 0;
        for (String[] v : Vectors.lines("compressed.hex")) {
            Batch b = Batch.parse(ByteString.copyOf(Vectors.hex(v[1]))).batch();
            assertEquals(codecOf(v[0]), b.attributes().compression(), v[0]);
            assertEquals(expected.get(v[0]), lines(v[0], b), v[0]);
            seen++;
        }
        assertEquals(expected.size(), seen, "every compressed vector has its records");
    }

    private static BatchBuilder large(Compression codec) {
        byte[] key = new byte[200];
        byte[] value = new byte[20_000];
        Arrays.fill(key, (byte) 0xab);
        Arrays.fill(value, (byte) 0xcd);
        BatchBuilder b = new BatchBuilder(new BatchOptions(new Attributes(codec, false, false, BatchKind.DATA), 9, 1, 4));
        b.push(TS, key, value, List.of(new Header(ByteString.utf8("h"), ByteString.utf8("x"))));
        b.push(TS + 3, (byte[]) null, null);
        b.push(-TS, "negative".getBytes(java.nio.charset.StandardCharsets.UTF_8), new byte[0]);
        return b;
    }

    @Test
    void batchesCompressedHereReadLikeTheirPlainTwin() {
        Batch plain = Batch.parse(large(Compression.NONE).finish()).batch();
        for (Compression codec : CODECS) {
            Batch c = Batch.parse(large(codec).finish()).batch();
            assertEquals(codec, c.attributes().compression());
            assertTrue(c.length() < plain.length() / 10, codec + ": " + c.length() + " of " + plain.length());
            assertEquals(lines("x", plain), lines("x", c), codec.toString());
            assertEquals(plain.recordCount(), c.recordCount());
            assertEquals(plain.maxTimestamp(), c.maxTimestamp());
            assertEquals(plain.producerId(), c.producerId());
        }
    }

    @Test
    void aBlockThatDoesNotDecodeIsRefused() {
        for (Compression codec : CODECS) {
            byte[] good = large(codec).finish().toByteArray();
            // A frame cut short, and a frame with its body overwritten.
            byte[] cut = Arrays.copyOf(good, good.length - 4);
            Batch.putU32(cut, 8, cut.length - Batch.LEN_PREFIX);
            byte[] garbled = good.clone();
            Arrays.fill(garbled, Batch.HEADER_LEN + 6, garbled.length, (byte) 0x5a);
            for (byte[] bad : List.of(cut, garbled)) {
                Batch b = Batch.parse(ByteString.copyOf(sum(bad))).batch();
                assertEquals(Kind.MALFORMED, assertThrows(RecordFormatException.class, b::records).kind(), codec.toString());
            }
            // A plain block marked compressed is no frame at all.
            byte[] plain = large(Compression.NONE).finish().toByteArray();
            Batch.putU16(plain, 25, codec.code());
            Batch b = Batch.parse(ByteString.copyOf(sum(plain))).batch();
            assertEquals(Kind.MALFORMED, assertThrows(RecordFormatException.class, b::records).kind(), codec.toString());
        }
    }

    /** A batch whose block is {@code block}, compressed with {@code codec}, claiming one record. */
    private static byte[] withBlock(Compression codec, byte[] block) {
        byte[] head = new BatchBuilder().push(1, null, null).finish().toByteArray();
        byte[] out = Arrays.copyOf(head, Batch.HEADER_LEN + block.length);
        System.arraycopy(block, 0, out, Batch.HEADER_LEN, block.length);
        Batch.putU32(out, 8, out.length - Batch.LEN_PREFIX);
        Batch.putU16(out, 25, codec.code());
        return sum(out);
    }

    @Test
    void aBlockThatDecompressesPastTheLimitIsRefused() {
        byte[] atLimit = new byte[Batch.MAX_RECORDS_LEN];
        byte[] pastIt = new byte[Batch.MAX_RECORDS_LEN + 1];
        for (Compression codec : CODECS) {
            byte[] big = withBlock(codec, Codecs.compress(codec, pastIt, 0, pastIt.length));
            assertTrue(big.length < Batch.MAX_BATCH_LEN, "a small batch: " + big.length);
            Batch b = Batch.parse(ByteString.copyOf(big)).batch();
            assertEquals(Kind.TOO_LARGE, assertThrows(RecordFormatException.class, b::records).kind(), codec.toString());
            // Exactly at the limit is decompressed; zeros are no valid records, which is refused otherwise.
            Batch ok = Batch.parse(ByteString.copyOf(withBlock(codec, Codecs.compress(codec, atLimit, 0, atLimit.length))))
                    .batch();
            assertNotEquals(Kind.TOO_LARGE, assertThrows(RecordFormatException.class, ok::records).kind());
        }
    }

    @Test
    void theBuilderRefusesToCompressMoreThanTheLimit() {
        byte[] mib = new byte[1024 * 1024];
        BatchBuilder b = new BatchBuilder(new BatchOptions(new Attributes(Compression.ZSTD, false, false, BatchKind.DATA), 0, 0, -1));
        for (int i = 0; i < 16; i++) {
            b.push(TS, null, mib);
        }
        assertEquals(Kind.TOO_LARGE, assertThrows(RecordFormatException.class, b::finish).kind());
        // Plain, the same records are simply too large a batch.
        BatchBuilder p = new BatchBuilder();
        p.push(TS, null, mib);
        assertEquals(Kind.TOO_LARGE, assertThrows(RecordFormatException.class, p::finish).kind());
    }

    @Test
    void aMissingLibraryIsNamed() {
        RecordFormatException e = assertThrows(
                RecordFormatException.class,
                () -> Codecs.require("com.example.NoSuchCodec", Codecs.ZSTD_ARTIFACT, Compression.ZSTD));
        assertEquals(Kind.UNSUPPORTED_COMPRESSION, e.kind());
        assertTrue(e.getMessage().contains("add com.github.luben:zstd-jni"), e.getMessage());
        // The libraries are here.
        Codecs.require(Codecs.ZSTD_CLASS, Codecs.ZSTD_ARTIFACT, Compression.ZSTD);
        Codecs.require(Codecs.LZ4_CLASS, Codecs.LZ4_ARTIFACT, Compression.LZ4);
        Codecs.require(Codecs.SNAPPY_CLASS, Codecs.SNAPPY_ARTIFACT, Compression.SNAPPY);
    }

    private static Batch vector(String label) {
        for (String[] v : Vectors.lines("compressed.hex")) {
            if (v[0].equals(label)) {
                return Batch.parse(ByteString.copyOf(Vectors.hex(v[1]))).batch();
            }
        }
        throw new AssertionError("no vector " + label);
    }

    private static List<String> expected(String label) {
        List<String> out = new ArrayList<>();
        for (String[] v : Vectors.lines("compressed-records.txt")) {
            if (v[0].equals(label)) {
                out.add(String.join(" ", v));
            }
        }
        return out;
    }

    @Test
    void aGzipBatchFromTheVectorDecodes() {
        for (String label : List.of("gzip-stamped", "gzip-large")) {
            Batch b = vector(label);
            assertEquals(Compression.GZIP, b.attributes().compression());
            assertEquals(expected(label), lines(label, b), label);
        }
    }

    @Test
    void aSnappyBatchFromTheVectorDecodes() {
        for (String label : List.of("snappy-stamped", "snappy-large")) {
            Batch b = vector(label);
            assertEquals(Compression.SNAPPY, b.attributes().compression());
            assertEquals(expected(label), lines(label, b), label);
        }
    }

    @Test
    void aSnappyBatchFromTheVectorDecodesInTheXerialFraming() {
        for (String label : List.of("snappy-xerial-stamped", "snappy-xerial-large")) {
            Batch b = vector(label);
            assertEquals(Compression.SNAPPY, b.attributes().compression());
            assertEquals(expected(label), lines(label, b), label);
            assertEquals(lines("x", vector(label.replace("-xerial", ""))), lines("x", b), label);
        }
    }

    @Test
    void aBatchWrittenWithEachCodecRoundTripsWithTheRustVector() {
        for (Compression codec : List.of(Compression.GZIP, Compression.SNAPPY)) {
            String label = codec.toString().toLowerCase(Locale.ROOT) + "-large";
            // The records of data-large, which the Rust vector <codec>-large holds.
            byte[] key = new byte[200];
            byte[] value = new byte[20_000];
            Arrays.fill(key, (byte) 0xab);
            Arrays.fill(value, (byte) 0xcd);
            BatchOptions options = new BatchOptions(new Attributes(codec, false, false, BatchKind.DATA), 0, 0, -1);
            BatchBuilder builder = new BatchBuilder(options);
            builder.push(TS, key, value);
            builder.push(-TS, "negative".getBytes(java.nio.charset.StandardCharsets.UTF_8), null);
            Batch here = Batch.parse(builder.finish()).batch();
            Batch rust = vector(label);
            assertEquals(codec, here.attributes().compression());
            assertTrue(here.length() < 1_500, codec + ": " + here.length());
            assertEquals(expected(label), lines(label, here), label);
            assertEquals(rust.recordCount(), here.recordCount());
            assertEquals(rust.maxTimestamp(), here.maxTimestamp());
        }
    }

    @Test
    void aGzipBombOver16MibIsRefused() throws java.io.IOException {
        java.io.ByteArrayOutputStream out = new java.io.ByteArrayOutputStream();
        try (GZIPOutputStream enc = new GZIPOutputStream(out)) {
            enc.write(new byte[2 * Batch.MAX_RECORDS_LEN]);
        }
        byte[] bomb = out.toByteArray();
        assertTrue(bomb.length < 100_000, "a small stream: " + bomb.length);
        Batch b = Batch.parse(ByteString.copyOf(withBlock(Compression.GZIP, bomb))).batch();
        assertEquals(Kind.TOO_LARGE, assertThrows(RecordFormatException.class, b::records).kind());
    }

    private static byte[] varint(long v) {
        java.io.ByteArrayOutputStream out = new java.io.ByteArrayOutputStream();
        for (; v >= 0x80; v >>>= 7) {
            out.write((int) (v & 0x7f) | 0x80);
        }
        out.write((int) v);
        return out.toByteArray();
    }

    private static byte[] padded(byte[] head, int extra) {
        byte[] out = java.util.Arrays.copyOf(head, head.length + extra);
        return out;
    }

    /** Snappy's xerial framing around raw blocks, as Kafka's Java client writes it. */
    private static byte[] xerial(byte[]... chunks) {
        java.io.ByteArrayOutputStream out = new java.io.ByteArrayOutputStream();
        out.writeBytes(new byte[] {(byte) 0x82, 'S', 'N', 'A', 'P', 'P', 'Y', 0, 0, 0, 0, 1, 0, 0, 0, 1});
        for (byte[] c : chunks) {
            out.writeBytes(new byte[] {(byte) (c.length >>> 24), (byte) (c.length >>> 16), (byte) (c.length >>> 8), (byte) c.length});
            out.writeBytes(c);
        }
        return out.toByteArray();
    }

    @Test
    void aSnappyBlockThatStatesMoreThan16MibIsRefusedBeforeItIsDecoded() {
        // The bytes after the length are never decoded: they only make the stated length plausible, since
        // snappy-java 1.1.10.9 refuses a length above 64/3 of the block as malformed before we see it.
        byte[] stated = padded(varint(Batch.MAX_RECORDS_LEN + 1L), 800_000);
        byte[] nine = padded(varint(9L * 1024 * 1024), 500_000);
        for (byte[] block : List.of(stated, xerial(nine, nine))) {
            Batch b = Batch.parse(ByteString.copyOf(withBlock(Compression.SNAPPY, block))).batch();
            assertEquals(Kind.TOO_LARGE, assertThrows(RecordFormatException.class, b::records).kind());
        }
        Batch one = Batch.parse(ByteString.copyOf(withBlock(Compression.SNAPPY, xerial(nine)))).batch();
        assertEquals(Kind.MALFORMED, assertThrows(RecordFormatException.class, one::records).kind());
    }

    @Test
    void aCorruptStreamIsRefusedAsMalformed() {
        byte[] good = Codecs.compress(Compression.SNAPPY, new byte[100], 0, 100);
        byte[] gzip = Codecs.compress(Compression.GZIP, new byte[100], 0, 100);
        byte[] badCrc = gzip.clone();
        badCrc[badCrc.length - 5] ^= 1;
        byte[] xerialGood = xerial(good);
        Map<String, Object[]> cases = new java.util.LinkedHashMap<>();
        cases.put("snappy: empty", new Object[] {Compression.SNAPPY, new byte[0]});
        cases.put("snappy: cut short", new Object[] {Compression.SNAPPY, Arrays.copyOf(good, good.length - 1)});
        cases.put("snappy: copy before the start", new Object[] {Compression.SNAPPY, new byte[] {5, 0, 7, 2, 2, 0}});
        cases.put("snappy: xerial header cut short", new Object[] {Compression.SNAPPY, Arrays.copyOf(xerial(), 12)});
        cases.put("snappy: xerial chunk length cut short", new Object[] {Compression.SNAPPY, Arrays.copyOf(xerial(), 18)});
        cases.put("snappy: xerial chunk cut short",
                new Object[] {Compression.SNAPPY, Arrays.copyOf(xerialGood, xerialGood.length - 1)});
        cases.put("gzip: not gzip", new Object[] {Compression.GZIP, "not a gzip stream".getBytes(java.nio.charset.StandardCharsets.UTF_8)});
        cases.put("gzip: cut short", new Object[] {Compression.GZIP, Arrays.copyOf(gzip, gzip.length - 6)});
        cases.put("gzip: wrong checksum", new Object[] {Compression.GZIP, badCrc});
        // One member with nothing after it, as the broker takes it: GZIPInputStream would read on or drop the rest.
        byte[] twoMembers = Arrays.copyOf(gzip, gzip.length * 2);
        System.arraycopy(gzip, 0, twoMembers, gzip.length, gzip.length);
        cases.put("gzip: a second member", new Object[] {Compression.GZIP, twoMembers});
        cases.put("gzip: a byte after the member", new Object[] {Compression.GZIP, Arrays.copyOf(gzip, gzip.length + 1)});
        for (Map.Entry<String, Object[]> e : cases.entrySet()) {
            Compression codec = (Compression) e.getValue()[0];
            byte[] block = (byte[]) e.getValue()[1];
            Batch b = Batch.parse(ByteString.copyOf(withBlock(codec, block))).batch();
            assertEquals(Kind.MALFORMED, assertThrows(RecordFormatException.class, b::records).kind(), e.getKey());
        }
    }
}
