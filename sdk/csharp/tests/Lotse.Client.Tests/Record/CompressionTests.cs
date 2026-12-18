using System;
using System.Collections.Generic;
using System.IO;
using System.IO.Compression;
using Lotse.Record;
using Xunit;

namespace Lotse.Client.Tests.Record;

/// <summary>
/// zstd, LZ4, gzip and snappy record blocks (ADR 0058, ADR 0084, ADR 0162), with the package <c>Lotse.Client.Codecs</c>
/// loaded as this test project references it: the broker's compressed batches read like their plain twins, snappy in
/// the xerial framing of Kafka's Java client too, batches compressed here read back, and a block that does not decode
/// or decodes to too much is refused. The missing-codec cases are in <c>Lotse.Client.NoCodecs.Tests</c>, which does not
/// reference the package.
/// </summary>
public class CompressionTests
{
    private const long Ts = 1_700_000_000_000L;
    private static readonly byte[] ZstdMagic = { 0x28, 0xb5, 0x2f, 0xfd };
    private static readonly byte[] Lz4Magic = { 0x04, 0x22, 0x4d, 0x18 };
    private static readonly byte[] GzipMagic = { 0x1f, 0x8b, 0x08 };
    private static readonly byte[] XerialMagic = { 0x82, (byte)'S', (byte)'N', (byte)'A', (byte)'P', (byte)'P', (byte)'Y', 0 };

    /// <summary>The codec a vector's label names: <c>zstd-</c>, <c>lz4-</c>, <c>gzip-</c>, <c>snappy-</c>.</summary>
    private static Compression CodecOf(string label) =>
        Enum.Parse<Compression>(label[..label.IndexOf('-')], ignoreCase: true);

    /// <summary>The bytes a block of this vector starts with; a raw snappy block starts with its length instead.</summary>
    private static byte[]? MagicOf(string label) => CodecOf(label) switch
    {
        Compression.Zstd => ZstdMagic,
        Compression.Lz4 => Lz4Magic,
        Compression.Gzip => GzipMagic,
        _ => label.StartsWith("snappy-xerial") ? XerialMagic : null,
    };

    private static Dictionary<string, List<string>> ExpectedRecords()
    {
        var expected = new Dictionary<string, List<string>>();
        foreach (string[] v in Vectors.Lines("compressed-records.txt"))
        {
            if (!expected.TryGetValue(v[0], out var list))
            {
                expected[v[0]] = list = new List<string>();
            }
            list.Add(string.Join(' ', v));
        }
        return expected;
    }

    [Fact]
    public void TheCodecsArriveWithThePackageWithoutAnyRegistration()
    {
        Assert.True(CompressionCodecs.IsAvailable(Compression.None));
        Assert.True(CompressionCodecs.IsAvailable(Compression.Zstd));
        Assert.True(CompressionCodecs.IsAvailable(Compression.Lz4));
        Assert.True(CompressionCodecs.IsAvailable(Compression.Gzip));
        Assert.True(CompressionCodecs.IsAvailable(Compression.Snappy));
    }

    [Fact]
    public void TheBrokersCompressedBatchesReadAsWritten()
    {
        var expected = ExpectedRecords();
        int seen = 0;
        foreach (string[] v in Vectors.Lines("compressed.hex"))
        {
            Batch b = Batch.Parse(ByteString.CopyOf(Vectors.Hex(v[1]))).Batch;
            Assert.Equal(CodecOf(v[0]), b.Attributes.Compression);
            Assert.Equal(expected[v[0]], BatchConformanceTests.Lines(v[0], b.Records()));
            seen++;
        }
        Assert.Equal(expected.Count, seen); // every compressed vector has its records
    }

    [Fact]
    public void TheHeaderAgreesWithTheRecordsAndTheBlockIsOneFrameRightAfterIt()
    {
        var expected = ExpectedRecords();
        foreach (string[] v in Vectors.Lines("compressed.hex"))
        {
            byte[] bytes = Vectors.Hex(v[1]);
            Batch b = Batch.Parse(ByteString.CopyOf(bytes)).Batch; // the checksum covers the compressed bytes
            List<string> lines = expected[v[0]];
            string[] first = lines[0].Split(' ');
            Assert.Equal(ulong.Parse(first[2]), b.BaseOffset);
            Assert.Equal(long.Parse(first[3]), b.BaseTimestamp);
            Assert.Equal((uint)lines.Count, b.RecordCount);
            Assert.Equal((uint)lines.Count - 1, b.LastOffsetDelta);
            byte[]? magic = MagicOf(v[0]);
            if (magic is not null)
            {
                Assert.Equal(magic, bytes.AsSpan(Batch.HeaderLen, magic.Length).ToArray());
            }

            // The batch is written again to the same bytes by the in-place edits.
            byte[] again = (byte[])bytes.Clone();
            Batch.SetProducer(again, b.ProducerId, b.ProducerEpoch, b.BaseSequence);
            Batch.Stamp(again, b.BaseOffset, b.Term);
            Assert.Equal(v[1], Vectors.Hex(again));
        }
    }

    private static BatchBuilder Large(Compression codec)
    {
        byte[] key = new byte[200];
        byte[] value = new byte[20_000];
        Array.Fill(key, (byte)0xab);
        Array.Fill(value, (byte)0xcd);
        var b = new BatchBuilder(new BatchOptions(new Attributes(codec, false, false, BatchKind.Data), 9, 1, 4));
        b.Push(Ts, key, value, new[] { new Header(ByteString.Utf8("h"), ByteString.Utf8("x")) });
        b.Push(Ts + 3, (byte[]?)null, null);
        b.Push(-Ts, System.Text.Encoding.UTF8.GetBytes("negative"), Array.Empty<byte>());
        return b;
    }

    [Theory]
    [InlineData(Compression.Zstd)]
    [InlineData(Compression.Lz4)]
    [InlineData(Compression.Gzip)]
    [InlineData(Compression.Snappy)]
    public void BatchesCompressedHereReadLikeTheirPlainTwin(Compression codec)
    {
        Batch plain = Batch.Parse(Large(Compression.None).Finish()).Batch;
        Batch c = Batch.Parse(Large(codec).Finish()).Batch;
        Assert.Equal(codec, c.Attributes.Compression);
        Assert.True(c.Length < plain.Length / 10, $"{codec}: {c.Length} of {plain.Length}");
        Assert.Equal(BatchConformanceTests.Lines("x", plain.Records()), BatchConformanceTests.Lines("x", c.Records()));
        Assert.Equal(plain.RecordCount, c.RecordCount);
        Assert.Equal(plain.MaxTimestamp, c.MaxTimestamp);
        Assert.Equal(plain.ProducerId, c.ProducerId);
        Assert.Equal(plain.BaseSequence, c.BaseSequence);
    }

    [Theory]
    [InlineData(Compression.Zstd)]
    [InlineData(Compression.Lz4)]
    [InlineData(Compression.Gzip)]
    public void TheBlockWeWriteIsOneFrameOfItsKind(Compression codec)
    {
        byte[] bytes = Large(codec).Finish().ToByteArray();
        byte[] magic = codec switch
        {
            Compression.Zstd => ZstdMagic,
            Compression.Lz4 => Lz4Magic,
            _ => GzipMagic,
        };
        Assert.Equal(magic, bytes.AsSpan(Batch.HeaderLen, magic.Length).ToArray());
    }

    [Fact]
    public void TheSnappyBlockWeWriteIsRawWithItsLengthFirst()
    {
        byte[] bytes = Large(Compression.Snappy).Finish().ToByteArray();
        Assert.NotEqual(XerialMagic, bytes.AsSpan(Batch.HeaderLen, XerialMagic.Length).ToArray());
        byte[] plain = Large(Compression.None).Finish().ToByteArray();
        int length = plain.Length - Batch.HeaderLen;
        // The records' length as a varint: three bytes for a block of 16 KiB to 2 MiB.
        Assert.Equal(
            new[] { (byte)(length & 0x7f | 0x80), (byte)((length >> 7) & 0x7f | 0x80), (byte)(length >> 14) },
            bytes.AsSpan(Batch.HeaderLen, 3).ToArray());
    }

    private static byte[] Sum(byte[] b)
    {
        Batch.PutU32(b, 21, Batch.Crc(b, 25, b.Length));
        return b;
    }

    [Theory]
    [InlineData(Compression.Zstd)]
    [InlineData(Compression.Lz4)]
    [InlineData(Compression.Gzip)]
    [InlineData(Compression.Snappy)]
    public void ABlockThatDoesNotDecodeIsRefused(Compression codec)
    {
        byte[] good = Large(codec).Finish().ToByteArray();
        // A frame cut short, and a frame with its body overwritten.
        byte[] cut = good[..^4];
        Batch.PutU32(cut, 8, (uint)(cut.Length - Batch.LenPrefix));
        byte[] garbled = (byte[])good.Clone();
        Array.Fill(garbled, (byte)0x5a, Batch.HeaderLen + 6, garbled.Length - Batch.HeaderLen - 6);
        foreach (byte[] bad in new[] { cut, garbled })
        {
            Batch b = Batch.Parse(ByteString.CopyOf(Sum(bad))).Batch;
            Assert.Equal(RecordFormatErrorKind.Malformed, Assert.Throws<RecordFormatException>(() => b.Records()).Kind);
        }
        // A plain block marked compressed is no frame at all.
        byte[] plain = Large(Compression.None).Finish().ToByteArray();
        Batch.PutU16(plain, 25, (ushort)new Attributes(codec, false, false, BatchKind.Data).ToBits());
        Batch marked = Batch.Parse(ByteString.CopyOf(Sum(plain))).Batch;
        Assert.Equal(RecordFormatErrorKind.Malformed, Assert.Throws<RecordFormatException>(() => marked.Records()).Kind);
    }

    /// <summary>A batch whose block is <paramref name="block"/>, compressed with <paramref name="codec"/>, claiming one record.</summary>
    private static byte[] WithBlock(Compression codec, byte[] block)
    {
        byte[] head = new BatchBuilder().Push(1, (byte[]?)null, null).Finish().ToByteArray();
        byte[] output = new byte[Batch.HeaderLen + block.Length];
        Array.Copy(head, output, Batch.HeaderLen);
        Array.Copy(block, 0, output, Batch.HeaderLen, block.Length);
        Batch.PutU32(output, 8, (uint)(output.Length - Batch.LenPrefix));
        Batch.PutU16(output, 25, (ushort)new Attributes(codec, false, false, BatchKind.Data).ToBits());
        return Sum(output);
    }

    [Theory]
    [InlineData(Compression.Zstd)]
    [InlineData(Compression.Lz4)]
    [InlineData(Compression.Gzip)]
    [InlineData(Compression.Snappy)]
    public void ABlockThatDecompressesPastTheLimitIsRefused(Compression codec)
    {
        byte[] atLimit = new byte[Batch.MaxRecordsLen];
        byte[] pastIt = new byte[Batch.MaxRecordsLen + 1];
        byte[] big = WithBlock(codec, BlockCodecs.Compress(codec, pastIt, 0, pastIt.Length));
        Assert.True(big.Length < Batch.MaxBatchLen, "a small batch: " + big.Length);
        Batch b = Batch.Parse(ByteString.CopyOf(big)).Batch;
        Assert.Equal(RecordFormatErrorKind.TooLarge, Assert.Throws<RecordFormatException>(() => b.Records()).Kind);
        // Exactly at the limit is decompressed; zeros are no valid records, which is refused otherwise.
        Batch ok = Batch.Parse(ByteString.CopyOf(WithBlock(codec, BlockCodecs.Compress(codec, atLimit, 0, atLimit.Length)))).Batch;
        Assert.NotEqual(RecordFormatErrorKind.TooLarge, Assert.Throws<RecordFormatException>(() => ok.Records()).Kind);
    }

    [Fact]
    public void TheBuilderRefusesToCompressMoreThanTheLimit()
    {
        byte[] mib = new byte[1024 * 1024];
        var b = new BatchBuilder(new BatchOptions(new Attributes(Compression.Zstd, false, false, BatchKind.Data), 0, 0, -1));
        for (int i = 0; i < 16; i++)
        {
            b.Push(Ts, (byte[]?)null, mib);
        }
        Assert.Equal(RecordFormatErrorKind.TooLarge, Assert.Throws<RecordFormatException>(() => b.Finish()).Kind);
        // Plain, the same records are simply too large a batch.
        var p = new BatchBuilder();
        p.Push(Ts, (byte[]?)null, mib);
        Assert.Equal(RecordFormatErrorKind.TooLarge, Assert.Throws<RecordFormatException>(() => p.Finish()).Kind);
    }

    [Fact]
    public void ACompressedBatchOfManyBlocksAndRepeatsRoundTrips()
    {
        // More than one 64 KiB LZ4 block, and data that is not all one byte.
        var random = new Random(7);
        byte[] value = new byte[300_000];
        random.NextBytes(value);
        for (int i = 0; i < value.Length; i += 3)
        {
            value[i] = 0x41;
        }
        foreach (Compression codec in new[] { Compression.Zstd, Compression.Lz4, Compression.Gzip, Compression.Snappy })
        {
            var b = new BatchBuilder(new BatchOptions(new Attributes(codec, false, false, BatchKind.Data), 0, 0, -1));
            b.Push(Ts, (byte[]?)null, value);
            Batch read = Batch.Parse(b.Finish()).Batch;
            Assert.Equal(value, read.Records()[0].Value!.ToByteArray());
        }
    }

    private static Batch Vector(string label)
    {
        string[] v = Vectors.Lines("compressed.hex").Find(l => l[0] == label) ?? throw new InvalidOperationException("no vector " + label);
        return Batch.Parse(ByteString.CopyOf(Vectors.Hex(v[1]))).Batch;
    }

    [Theory]
    [InlineData("gzip-stamped")]
    [InlineData("gzip-large")]
    public void AGzipBatchFromTheVectorDecodes(string label)
    {
        Batch b = Vector(label);
        Assert.Equal(Compression.Gzip, b.Attributes.Compression);
        Assert.Equal(ExpectedRecords()[label], BatchConformanceTests.Lines(label, b.Records()));
    }

    [Theory]
    [InlineData("snappy-stamped")]
    [InlineData("snappy-large")]
    public void ASnappyBatchFromTheVectorDecodes(string label)
    {
        Batch b = Vector(label);
        Assert.Equal(Compression.Snappy, b.Attributes.Compression);
        Assert.Equal(ExpectedRecords()[label], BatchConformanceTests.Lines(label, b.Records()));
    }

    [Theory]
    [InlineData("snappy-xerial-stamped")]
    [InlineData("snappy-xerial-large")]
    public void ASnappyBatchFromTheVectorDecodesInTheXerialFraming(string label)
    {
        Batch b = Vector(label);
        Assert.Equal(Compression.Snappy, b.Attributes.Compression);
        Assert.Equal(ExpectedRecords()[label], BatchConformanceTests.Lines(label, b.Records()));
        Assert.Equal(
            BatchConformanceTests.Lines("x", Vector(label.Replace("-xerial", "")).Records()),
            BatchConformanceTests.Lines("x", b.Records()));
    }

    [Theory]
    [InlineData(Compression.Gzip)]
    [InlineData(Compression.Snappy)]
    public void ABatchWrittenWithEachCodecRoundTripsWithTheRustVector(Compression codec)
    {
        string label = codec.ToString().ToLowerInvariant() + "-large";
        // The records of data-large, which the Rust vector <codec>-large holds.
        byte[] key = new byte[200];
        byte[] value = new byte[20_000];
        Array.Fill(key, (byte)0xab);
        Array.Fill(value, (byte)0xcd);
        var b = new BatchBuilder(new BatchOptions(new Attributes(codec, false, false, BatchKind.Data), 0, 0, -1));
        b.Push(Ts, key, value);
        b.Push(-Ts, System.Text.Encoding.UTF8.GetBytes("negative"), null);
        Batch here = Batch.Parse(b.Finish()).Batch;
        Batch rust = Vector(label);
        Assert.Equal(codec, here.Attributes.Compression);
        Assert.True(here.Length < 1_500, $"{codec}: {here.Length}");
        Assert.Equal(ExpectedRecords()[label], BatchConformanceTests.Lines(label, here.Records()));
        Assert.Equal(rust.RecordCount, here.RecordCount);
        Assert.Equal(rust.MaxTimestamp, here.MaxTimestamp);
    }

    [Fact]
    public void AGzipBombOver16MibIsRefused()
    {
        var output = new MemoryStream();
        using (var gzip = new GZipStream(output, CompressionLevel.Optimal, leaveOpen: true))
        {
            gzip.Write(new byte[2 * Batch.MaxRecordsLen]);
        }
        byte[] bomb = output.ToArray();
        Assert.True(bomb.Length < 100_000, "a small stream: " + bomb.Length);
        Batch b = Batch.Parse(ByteString.CopyOf(WithBlock(Compression.Gzip, bomb))).Batch;
        Assert.Equal(RecordFormatErrorKind.TooLarge, Assert.Throws<RecordFormatException>(() => b.Records()).Kind);
    }

    private static byte[] Varint(long v)
    {
        var output = new List<byte>();
        for (; v >= 0x80; v >>= 7)
        {
            output.Add((byte)(v & 0x7f | 0x80));
        }
        output.Add((byte)v);
        return output.ToArray();
    }

    /// <summary>Snappy's xerial framing around raw blocks, as Kafka's Java client writes it.</summary>
    private static byte[] Xerial(params byte[][] chunks)
    {
        var output = new List<byte>(XerialMagic) { 0, 0, 0, 1, 0, 0, 0, 1 };
        foreach (byte[] c in chunks)
        {
            output.AddRange(new[] { (byte)(c.Length >> 24), (byte)(c.Length >> 16), (byte)(c.Length >> 8), (byte)c.Length });
            output.AddRange(c);
        }
        return output.ToArray();
    }

    [Fact]
    public void ASnappyBlockThatStatesMoreThan16MibIsRefusedBeforeItIsDecoded()
    {
        // Nothing follows the length: refused for the length, not for what is missing.
        byte[] nine = Varint(9L * 1024 * 1024);
        foreach (byte[] block in new[] { Varint(Batch.MaxRecordsLen + 1L), Xerial(nine, nine), Varint(0xFFFF_FFFFL) })
        {
            Batch b = Batch.Parse(ByteString.CopyOf(WithBlock(Compression.Snappy, block))).Batch;
            Assert.Equal(RecordFormatErrorKind.TooLarge, Assert.Throws<RecordFormatException>(() => b.Records()).Kind);
        }
        Batch one = Batch.Parse(ByteString.CopyOf(WithBlock(Compression.Snappy, Xerial(nine)))).Batch;
        Assert.Equal(RecordFormatErrorKind.Malformed, Assert.Throws<RecordFormatException>(() => one.Records()).Kind);
    }

    private static byte[] Join(byte[] a, byte[] b)
    {
        byte[] output = new byte[a.Length + b.Length];
        a.CopyTo(output, 0);
        b.CopyTo(output, a.Length);
        return output;
    }

    [Fact]
    public void ACorruptStreamIsRefusedAsMalformed()
    {
        byte[] good = BlockCodecs.Compress(Compression.Snappy, new byte[100], 0, 100);
        byte[] gzip = BlockCodecs.Compress(Compression.Gzip, new byte[100], 0, 100);
        byte[] badCrc = (byte[])gzip.Clone();
        badCrc[^5] ^= 1;
        byte[] xerialGood = Xerial(good);
        var cases = new List<(string What, Compression Codec, byte[] Block)>
        {
            ("snappy: empty", Compression.Snappy, Array.Empty<byte>()),
            ("snappy: length past 32 bits", Compression.Snappy, new byte[] { 0xff, 0xff, 0xff, 0xff, 0x1f }),
            ("snappy: cut short", Compression.Snappy, good[..^1]),
            ("snappy: copy before the start", Compression.Snappy, new byte[] { 5, 0, 7, 2, 2, 0 }),
            ("snappy: xerial header cut short", Compression.Snappy, Xerial()[..12]),
            ("snappy: xerial chunk length cut short", Compression.Snappy, new List<byte>(Xerial()) { 0, 0 }.ToArray()),
            ("snappy: xerial chunk cut short", Compression.Snappy, xerialGood[..^1]),
            ("gzip: not gzip", Compression.Gzip, System.Text.Encoding.UTF8.GetBytes("not a gzip stream")),
            ("gzip: cut short", Compression.Gzip, gzip[..^6]),
            ("gzip: its length field cut off", Compression.Gzip, gzip[..^4]),
            ("gzip: wrong checksum", Compression.Gzip, badCrc),
            // One member with nothing after it, as the broker takes it: GZipStream would read a second member on.
            ("gzip: a second member", Compression.Gzip, Join(gzip, gzip)),
            ("gzip: a byte after the member", Compression.Gzip, Join(gzip, new byte[] { 0 })),
        };
        foreach ((string what, Compression codec, byte[] block) in cases)
        {
            Batch b = Batch.Parse(ByteString.CopyOf(WithBlock(codec, block))).Batch;
            var e = Assert.Throws<RecordFormatException>(() => b.Records());
            Assert.True(e.Kind == RecordFormatErrorKind.Malformed, $"{what}: {e.Kind} {e.Message}");
        }
    }

    [Fact]
    public void PlainBatchesAreUnaffected()
    {
        var b = new BatchBuilder();
        b.Push(1, (byte[]?)null, new byte[] { 1 });
        Assert.Single(Batch.Parse(b.Finish()).Batch.Records());
    }
}
