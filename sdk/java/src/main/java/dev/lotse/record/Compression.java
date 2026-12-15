package dev.lotse.record;

/**
 * Compression of the record block. {@link #GZIP} uses the JDK. {@link #ZSTD}, {@link #LZ4} and {@link #SNAPPY} need
 * their libraries on the class path ({@code com.github.luben:zstd-jni}, {@code at.yawk.lz4:lz4-java}, {@code
 * org.xerial.snappy:snappy-java}); without them such batches are refused with {@link
 * RecordFormatException.Kind#UNSUPPORTED_COMPRESSION}. A cluster takes gzip and snappy batches from cluster version
 * 0.5 on (ADR 0150, ADR 0162).
 */
public enum Compression {
    /** Records are stored as is. */
    NONE(0),
    /** One zstd frame. */
    ZSTD(1),
    /** One LZ4 frame (the frame format, not the bare block format). */
    LZ4(2),
    /** One gzip stream. */
    GZIP(3),
    /** Snappy: one raw block, or Kafka's xerial framing when read. */
    SNAPPY(4);

    private final int code;

    Compression(int code) {
        this.code = code;
    }

    /** The value in the low three bits of the attributes. */
    public int code() {
        return code;
    }

    static Compression fromCode(int code) {
        for (Compression c : values()) {
            if (c.code == code) {
                return c;
            }
        }
        throw RecordFormatException.malformed("unknown compression");
    }
}
