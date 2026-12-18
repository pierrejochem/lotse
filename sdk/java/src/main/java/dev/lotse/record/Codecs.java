package dev.lotse.record;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.util.ArrayList;
import java.util.List;
import java.util.zip.GZIPInputStream;
import java.util.zip.GZIPOutputStream;

/**
 * The codecs of the record block (ADR 0058, ADR 0061, ADR 0162).
 *
 * <p>gzip comes from the JDK ({@code java.util.zip}) and is always there. zstd, LZ4 and snappy come from libraries
 * that are optional dependencies of this one: {@code com.github.luben:zstd-jni}, {@code at.yawk.lz4:lz4-java} and
 * {@code org.xerial.snappy:snappy-java}. A codec is used only once its library is found on the class path, so a
 * client that never meets a compressed batch needs none; one that does gets {@link
 * RecordFormatException.Kind#UNSUPPORTED_COMPRESSION} with the library to add. The classes that call the libraries
 * are loaded only after that check, so a missing library never surfaces as a {@link NoClassDefFoundError}.
 *
 * <p>The block is one zstd frame, one LZ4 frame (the frame format, not the bare block format), one gzip stream or
 * snappy, as the broker writes and reads it. Snappy is read as one raw block or in the xerial framing of Kafka's
 * Java client (the magic {@code 0x82 "SNAPPY" 0}, two big-endian versions, then chunks, each a big-endian length and
 * a raw block), and written as one raw block. A block decompresses to at most {@link Batch#MAX_RECORDS_LEN} bytes:
 * decompression stops one byte past it, and a snappy block that states more is refused before it is decoded, so a
 * small batch cannot make the client allocate without bound.
 */
final class Codecs {
    /** The zstd level the broker's own builder uses. */
    static final int ZSTD_LEVEL = 3;

    static final String ZSTD_CLASS = "com.github.luben.zstd.ZstdInputStream";
    static final String ZSTD_ARTIFACT = "com.github.luben:zstd-jni";
    static final String LZ4_CLASS = "net.jpountz.lz4.LZ4FrameInputStream";
    static final String LZ4_ARTIFACT = "at.yawk.lz4:lz4-java";
    static final String SNAPPY_CLASS = "org.xerial.snappy.Snappy";
    static final String SNAPPY_ARTIFACT = "org.xerial.snappy:snappy-java";

    /** The magic of snappy's xerial framing: {@code 0x82 "SNAPPY" 0}. */
    private static final byte[] XERIAL_MAGIC = {(byte) 0x82, 'S', 'N', 'A', 'P', 'P', 'Y', 0};
    /** Magic, then two big-endian 32-bit versions. */
    private static final int XERIAL_HEADER_LEN = 16;

    private Codecs() {}

    /** Decompresses a record block. */
    static byte[] decompress(Compression codec, byte[] a, int off, int len) {
        InputStream in = new ByteArrayInputStream(a, off, len);
        try {
            if (codec == Compression.SNAPPY) {
                require(SNAPPY_CLASS, SNAPPY_ARTIFACT, codec);
                return snappyDecompress(a, off, len);
            }
            InputStream decoded = switch (codec) {
                case NONE -> in;
                case ZSTD -> {
                    require(ZSTD_CLASS, ZSTD_ARTIFACT, codec);
                    yield ZstdCodec.decoder(in);
                }
                case LZ4 -> {
                    require(LZ4_CLASS, LZ4_ARTIFACT, codec);
                    yield Lz4Codec.decoder(in);
                }
                case GZIP -> new GZIPInputStream(in);
                case SNAPPY -> throw new IllegalStateException("snappy is read above");
            };
            try (decoded) {
                byte[] out = readBounded(decoded, codec);
                if (codec == Compression.GZIP) {
                    requireOneGzipMember(a, off, len, out.length);
                }
                return out;
            }
        } catch (IOException | RuntimeException e) {
            if (e instanceof RecordFormatException r) {
                throw r;
            }
            throw RecordFormatException.malformed(codec + " block does not decode: " + e.getMessage());
        } catch (LinkageError e) {
            // zstd-jni and snappy-java load a native library; a platform they have none for ends here.
            throw unsupported(codec, artifact(codec) + " cannot be loaded here: " + e);
        } catch (Error e) {
            throw nativeFailure(codec, e);
        }
    }

    /** Compresses a record block. */
    static byte[] compress(Compression codec, byte[] a, int off, int len) {
        try {
            return switch (codec) {
                case NONE -> java.util.Arrays.copyOfRange(a, off, off + len);
                case ZSTD -> {
                    require(ZSTD_CLASS, ZSTD_ARTIFACT, codec);
                    yield ZstdCodec.compress(a, off, len);
                }
                case LZ4 -> {
                    require(LZ4_CLASS, LZ4_ARTIFACT, codec);
                    yield Lz4Codec.compress(a, off, len);
                }
                case GZIP -> gzip(a, off, len);
                case SNAPPY -> {
                    require(SNAPPY_CLASS, SNAPPY_ARTIFACT, codec);
                    yield SnappyCodec.compress(a, off, len);
                }
            };
        } catch (IOException e) {
            throw RecordFormatException.malformed(codec + " compression failed: " + e.getMessage());
        } catch (LinkageError e) {
            throw unsupported(codec, artifact(codec) + " cannot be loaded here: " + e);
        } catch (Error e) {
            throw nativeFailure(codec, e);
        }
    }

    /**
     * snappy-java reports a native library it cannot load as {@code org.xerial.snappy.SnappyError}, which is no
     * {@link LinkageError}; that one is a missing codec like the others. Every other error goes on as it is.
     */
    private static RecordFormatException nativeFailure(Compression codec, Error e) {
        if (e.getClass().getName().equals("org.xerial.snappy.SnappyError")) {
            return unsupported(codec, SNAPPY_ARTIFACT + " cannot be loaded here: " + e);
        }
        throw e;
    }

    /**
     * A gzip block is one member with nothing after it, as the broker takes it (ADR 0162). {@link GZIPInputStream}
     * reads a second member on and drops bytes after the last one, so the block's last four bytes, the member's
     * decoded length (ISIZE), must equal what came out: a second member, bytes after the first or a stream cut short
     * fail that.
     */
    private static void requireOneGzipMember(byte[] a, int off, int len, int decoded) {
        int end = off + len;
        if (len < 18
                || ((a[end - 4] & 0xff) | (a[end - 3] & 0xff) << 8 | (a[end - 2] & 0xff) << 16 | (a[end - 1] & 0xff) << 24)
                        != decoded) {
            throw RecordFormatException.malformed("gzip block is not one member with nothing after it");
        }
    }

    /** One gzip stream, at the JDK's default level. */
    private static byte[] gzip(byte[] a, int off, int len) throws IOException {
        ByteArrayOutputStream out = new ByteArrayOutputStream(len / 2 + 64);
        try (GZIPOutputStream enc = new GZIPOutputStream(out)) {
            enc.write(a, off, len);
        }
        return out.toByteArray();
    }

    /**
     * Decodes a raw snappy block or a xerial-framed one. Every raw block states its decoded length first; the
     * lengths are added up and checked against the limit before anything is allocated for them.
     */
    private static byte[] snappyDecompress(byte[] a, int off, int len) throws IOException {
        // Each chunk as its offset and length in a; a raw block is one chunk.
        List<int[]> chunks = new ArrayList<>();
        if (!isXerial(a, off, len)) {
            chunks.add(new int[] {off, len});
        } else {
            if (len < XERIAL_HEADER_LEN) {
                throw RecordFormatException.malformed("snappy xerial header cut short");
            }
            int at = off + XERIAL_HEADER_LEN;
            int end = off + len;
            while (at < end) {
                if (end - at < 4) {
                    throw RecordFormatException.malformed("snappy xerial chunk length cut short");
                }
                long n = ((a[at] & 0xffL) << 24) | ((a[at + 1] & 0xff) << 16) | ((a[at + 2] & 0xff) << 8) | (a[at + 3] & 0xff);
                at += 4;
                if (n > end - at) {
                    throw RecordFormatException.malformed("snappy xerial chunk cut short");
                }
                chunks.add(new int[] {at, (int) n});
                at += (int) n;
            }
        }
        long total = 0;
        int[] sizes = new int[chunks.size()];
        for (int i = 0; i < sizes.length; i++) {
            int[] c = chunks.get(i);
            sizes[i] = SnappyCodec.statedLength(a, c[0], c[1]);
            // snappy-java hands a stated length of 2^31 or more back as a negative int.
            total += Integer.toUnsignedLong(sizes[i]);
            if (total > Batch.MAX_RECORDS_LEN) {
                throw new RecordFormatException(
                        RecordFormatException.Kind.TOO_LARGE,
                        Compression.SNAPPY + " block decompresses to more than " + Batch.MAX_RECORDS_LEN + " bytes");
            }
        }
        byte[] out = new byte[(int) total];
        int written = 0;
        for (int i = 0; i < sizes.length; i++) {
            int[] c = chunks.get(i);
            int n = SnappyCodec.decode(a, c[0], c[1], out, written);
            if (n != sizes[i]) {
                throw RecordFormatException.malformed("snappy block decodes to another length than it states");
            }
            written += n;
        }
        return out;
    }

    private static boolean isXerial(byte[] a, int off, int len) {
        // A raw block cannot start with the magic: its length varint would not fit 32 bits.
        if (len < XERIAL_MAGIC.length) {
            return false;
        }
        for (int i = 0; i < XERIAL_MAGIC.length; i++) {
            if (a[off + i] != XERIAL_MAGIC[i]) {
                return false;
            }
        }
        return true;
    }

    private static byte[] readBounded(InputStream in, Compression codec) throws IOException {
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        byte[] buf = new byte[64 * 1024];
        long limit = (long) Batch.MAX_RECORDS_LEN + 1;
        long total = 0;
        while (total < limit) {
            int n = in.read(buf, 0, (int) Math.min(buf.length, limit - total));
            if (n < 0) {
                break;
            }
            out.write(buf, 0, n);
            total += n;
        }
        if (total > Batch.MAX_RECORDS_LEN) {
            throw new RecordFormatException(
                    RecordFormatException.Kind.TOO_LARGE,
                    codec + " block decompresses to more than " + Batch.MAX_RECORDS_LEN + " bytes");
        }
        return out.toByteArray();
    }

    /** Fails unless {@code className} can be loaded, naming the library that has it. */
    static void require(String className, String artifact, Compression codec) {
        try {
            Class.forName(className, false, Codecs.class.getClassLoader());
        } catch (ClassNotFoundException | LinkageError e) {
            throw unsupported(codec, "add " + artifact + " to the class path to read and write " + codec + " batches");
        }
    }

    private static String artifact(Compression codec) {
        return switch (codec) {
            case LZ4 -> LZ4_ARTIFACT;
            case SNAPPY -> SNAPPY_ARTIFACT;
            case GZIP -> "java.util.zip";
            case NONE, ZSTD -> ZSTD_ARTIFACT;
        };
    }

    private static RecordFormatException unsupported(Compression codec, String detail) {
        return new RecordFormatException(
                RecordFormatException.Kind.UNSUPPORTED_COMPRESSION, "compression codec " + codec + ": " + detail);
    }

    /** Calls zstd-jni; loaded only once the library is known to be there. */
    private static final class ZstdCodec {
        static InputStream decoder(InputStream in) throws IOException {
            return new com.github.luben.zstd.ZstdInputStream(in);
        }

        static byte[] compress(byte[] a, int off, int len) {
            byte[] block = off == 0 && len == a.length ? a : java.util.Arrays.copyOfRange(a, off, off + len);
            return com.github.luben.zstd.Zstd.compress(block, ZSTD_LEVEL);
        }
    }

    /** Calls snappy-java; loaded only once the library is known to be there. */
    private static final class SnappyCodec {
        /** The decoded length a raw block states; a block that states none is refused. */
        static int statedLength(byte[] a, int off, int len) throws IOException {
            if (len == 0) {
                throw RecordFormatException.malformed("snappy block is empty");
            }
            return org.xerial.snappy.Snappy.uncompressedLength(a, off, len);
        }

        /** Decodes a raw block into {@code out} at {@code at}, which has room for what it states. */
        static int decode(byte[] a, int off, int len, byte[] out, int at) throws IOException {
            // snappy-java's native code writes as many bytes as the block states without checking the room in out,
            // so out must be sized to the sum of the stated lengths, as snappyDecompress sizes it, never less.
            return org.xerial.snappy.Snappy.uncompress(a, off, len, out, at);
        }

        static byte[] compress(byte[] a, int off, int len) throws IOException {
            byte[] block = off == 0 && len == a.length ? a : java.util.Arrays.copyOfRange(a, off, off + len);
            return org.xerial.snappy.Snappy.compress(block);
        }
    }

    /** Calls lz4-java; loaded only once the library is known to be there. */
    private static final class Lz4Codec {
        static InputStream decoder(InputStream in) throws IOException {
            return new net.jpountz.lz4.LZ4FrameInputStream(in);
        }

        static byte[] compress(byte[] a, int off, int len) throws IOException {
            ByteArrayOutputStream out = new ByteArrayOutputStream(len / 2 + 64);
            // Independent 64 KiB blocks, as the broker writes them.
            try (net.jpountz.lz4.LZ4FrameOutputStream enc = new net.jpountz.lz4.LZ4FrameOutputStream(
                    out, net.jpountz.lz4.LZ4FrameOutputStream.BLOCKSIZE.SIZE_64KB)) {
                enc.write(a, off, len);
            }
            return out.toByteArray();
        }
    }
}
