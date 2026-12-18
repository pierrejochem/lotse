namespace Lotse.Record;

/// <summary>The codec of a batch's record block. The numbers are the wire codes.</summary>
public enum Compression
{
    /// <summary>Not compressed.</summary>
    None = 0,

    /// <summary>One zstd frame.</summary>
    Zstd = 1,

    /// <summary>One LZ4 frame (the frame format, not the bare block).</summary>
    Lz4 = 2,

    /// <summary>One gzip stream (ADR 0162). Needs no package: <c>System.IO.Compression</c> has it.</summary>
    Gzip = 3,

    /// <summary>Snappy (ADR 0162): one raw block, or Kafka's xerial framing when read.</summary>
    Snappy = 4,
}
