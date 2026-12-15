package dev.lotse.record;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import dev.lotse.record.RecordFormatException.Kind;
import java.util.List;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

/**
 * Runs only in {@code testWithoutCodecs}, with zstd-jni, lz4-java and snappy-java off the class path: compressed
 * batches still parse, and reading or building one fails with {@link Kind#UNSUPPORTED_COMPRESSION} naming the
 * library, never with a {@link NoClassDefFoundError}. Plain batches and gzip, which the JDK has, are unaffected.
 */
@Tag("without-codecs")
class WithoutCodecsTest {
    @Test
    void compressedBatchesAreRefusedWithTheLibraryToAdd() {
        int gzip = 0;
        for (String[] v : Vectors.lines("compressed.hex")) {
            Batch b = Batch.parse(ByteString.copyOf(Vectors.hex(v[1]))).batch();
            Compression codec = b.attributes().compression();
            if (codec == Compression.GZIP) {
                b.records();
                gzip++;
                continue;
            }
            RecordFormatException e = assertThrows(RecordFormatException.class, b::records);
            assertEquals(Kind.UNSUPPORTED_COMPRESSION, e.kind(), v[0]);
            String artifact = switch (codec) {
                case LZ4 -> Codecs.LZ4_ARTIFACT;
                case SNAPPY -> Codecs.SNAPPY_ARTIFACT;
                default -> Codecs.ZSTD_ARTIFACT;
            };
            assertTrue(e.getMessage().contains("add " + artifact), e.getMessage());
        }
        assertEquals(2, gzip, "gzip needs no library");
        for (Compression codec : List.of(Compression.ZSTD, Compression.LZ4, Compression.SNAPPY)) {
            BatchBuilder b = new BatchBuilder(new BatchOptions(new Attributes(codec, false, false, BatchKind.DATA), 0, 0, -1));
            b.push(1, null, new byte[] {1});
            assertEquals(Kind.UNSUPPORTED_COMPRESSION, assertThrows(RecordFormatException.class, b::finish).kind());
        }
    }

    @Test
    void aMissingSnappyLibraryIsNamedInTheError() {
        for (String label : List.of("snappy-stamped", "snappy-xerial-stamped")) {
            String[] v = Vectors.lines("compressed.hex").stream()
                    .filter(l -> l[0].equals(label))
                    .findFirst()
                    .orElseThrow();
            Batch b = Batch.parse(ByteString.copyOf(Vectors.hex(v[1]))).batch();
            RecordFormatException e = assertThrows(RecordFormatException.class, b::records);
            assertEquals(Kind.UNSUPPORTED_COMPRESSION, e.kind(), label);
            assertTrue(e.getMessage().contains("add org.xerial.snappy:snappy-java"), e.getMessage());
            assertTrue(e.getMessage().contains("SNAPPY"), e.getMessage());
        }
        BatchBuilder b = new BatchBuilder(new BatchOptions(new Attributes(Compression.GZIP, false, false, BatchKind.DATA), 0, 0, -1));
        b.push(1, null, new byte[] {1});
        assertEquals(1, Batch.parse(b.finish()).batch().records().size(), "gzip needs no library");
    }

    @Test
    void plainBatchesNeedNoCodec() {
        for (String[] v : Vectors.lines("batches.hex")) {
            Batch.parse(ByteString.copyOf(Vectors.hex(v[1]))).batch().records();
        }
    }
}
