using System;
using System.Collections.Generic;
using System.IO;
using System.IO.Compression;
using System.Reflection;

namespace Lotse.Record;

/// <summary>
/// The zstd, LZ4 or snappy implementation behind one <see cref="Compression"/> value. The SDK has none of its own
/// (ADR 0084, ADR 0162): the package <c>Lotse.Client.Codecs</c> provides them, and a project that wants other
/// libraries registers its own with <see cref="CompressionCodecs.Register"/>. gzip is built in, from
/// <c>System.IO.Compression</c>, and may be replaced the same way.
/// <para>The record block is one zstd frame, one LZ4 frame (the frame format, not the bare block format) or one gzip
/// stream. For snappy a codec sees one raw snappy block at a time: the SDK reads Kafka's xerial framing itself, and
/// checks the length a raw block states against the limit before it hands the block on, with that length as
/// <c>limit</c>.</para>
/// </summary>
public interface IBlockCodec
{
    /// <summary>
    /// Decompresses one frame. Decompression must stop once the output is one byte longer than
    /// <paramref name="limit"/>: the caller then refuses the batch, and a small batch cannot make the client allocate
    /// without bound. A block that is not one complete frame throws.
    /// </summary>
    /// <param name="block">The frame.</param>
    /// <param name="limit">The most a block may decompress to.</param>
    byte[] Decompress(ReadOnlySpan<byte> block, long limit);

    /// <summary>
    /// Compresses the records into one frame: zstd at level 3, LZ4 as independent 64 KiB blocks, gzip as one stream,
    /// snappy as one raw block, as the broker writes them.
    /// </summary>
    byte[] Compress(ReadOnlySpan<byte> records);
}

/// <summary>
/// Finds an <see cref="IBlockCodec"/>. A package that provides codecs implements this, with a public parameterless
/// constructor, as <c>Lotse.Codecs.DefaultCodecProvider</c> in the assembly <c>Lotse.Client.Codecs</c>: the SDK looks
/// for exactly that type, once, the first time a compressed batch is read or built.
/// </summary>
public interface IBlockCodecProvider
{
    /// <summary>The codec for <paramref name="codec"/>, or <c>null</c> if this provider has none.</summary>
    IBlockCodec? Create(Compression codec);
}

/// <summary>Where the SDK finds the zstd, LZ4 and snappy codecs (ADR 0084, ADR 0162); gzip is built in.</summary>
public static class CompressionCodecs
{
    internal const string ProviderType = "Lotse.Codecs.DefaultCodecProvider, Lotse.Client.Codecs";
    internal const string Package = "Lotse.Client.Codecs";

    private static readonly object Gate = new();
    private static readonly Dictionary<Compression, IBlockCodec> Registered = new();
    private static readonly Dictionary<Compression, string> Failures = new();
    private static IBlockCodecProvider? _provider;
    private static bool _providerLooked;

    /// <summary>
    /// Uses <paramref name="implementation"/> for <paramref name="codec"/> from now on, in place of whatever the
    /// SDK found. For programs that trim or publish without loading assemblies by name, and for other libraries.
    /// </summary>
    public static void Register(Compression codec, IBlockCodec implementation)
    {
        ArgumentNullException.ThrowIfNull(implementation);
        if (codec == Compression.None)
        {
            throw new ArgumentException("a plain record block needs no codec", nameof(codec));
        }
        lock (Gate)
        {
            Registered[codec] = implementation;
            Failures.Remove(codec);
        }
    }

    /// <summary>Whether <paramref name="codec"/> can be read and written now. <see cref="Compression.None"/> always can.</summary>
    public static bool IsAvailable(Compression codec) => codec == Compression.None || Find(codec, out _) is not null;

    /// <summary>The codec, or <c>null</c>, with the reason a library that was found could not be used.</summary>
    private static IBlockCodec? Find(Compression codec, out string? failure)
    {
        lock (Gate)
        {
            failure = null;
            if (Registered.TryGetValue(codec, out IBlockCodec? known))
            {
                return known;
            }
            if (codec == Compression.Gzip)
            {
                return GzipBlockCodec.Instance;
            }
            if (Failures.TryGetValue(codec, out string? failed))
            {
                failure = failed;
                return null;
            }
            if (!_providerLooked)
            {
                _providerLooked = true;
                _provider = LoadProvider(out string? why);
                if (why is not null)
                {
                    Failures[Compression.Zstd] = why;
                    Failures[Compression.Lz4] = why;
                    Failures[Compression.Snappy] = why;
                    failure = why;
                    return null;
                }
            }
            if (_provider is null)
            {
                return null;
            }
            try
            {
                IBlockCodec? created = _provider.Create(codec);
                if (created is not null)
                {
                    Registered[codec] = created;
                }
                return created;
            }
            catch (Exception e) when (e is not OutOfMemoryException)
            {
                // A library the codecs package needs is missing, or has no native part for this platform.
                failure = Package + " cannot load its " + Name(codec) + " library here: " + e.Message;
                Failures[codec] = failure;
                return null;
            }
        }
    }

    private static IBlockCodecProvider? LoadProvider(out string? failure)
    {
        failure = null;
        try
        {
            Type? type = Type.GetType(ProviderType, throwOnError: false);
            if (type is null)
            {
                return null;
            }
            return (IBlockCodecProvider?)Activator.CreateInstance(type);
        }
        catch (Exception e) when (e is TypeLoadException or FileNotFoundException or FileLoadException or BadImageFormatException
                                      or TargetInvocationException or InvalidCastException or MissingMethodException)
        {
            failure = Package + " cannot be loaded here: " + e.Message;
            return null;
        }
    }

    /// <summary>For tests: forgets every registration and failure, and uses <paramref name="provider"/> (none: nothing is found).</summary>
    internal static void ResetForTests(IBlockCodecProvider? provider)
    {
        lock (Gate)
        {
            Registered.Clear();
            Failures.Clear();
            _provider = provider;
            _providerLooked = true;
        }
    }

    internal static string Name(Compression codec) => codec switch
    {
        Compression.Lz4 => "lz4",
        Compression.Gzip => "gzip",
        Compression.Snappy => "snappy",
        _ => "zstd",
    };

    internal static RecordFormatException Unsupported(Compression codec, string verb, string? why = null) =>
        new(
            RecordFormatErrorKind.UnsupportedCompression,
            $"compression codec {codec}: "
                + (why ?? $"add the package {Package} to your project, or call CompressionCodecs.Register, to {verb} {Name(codec)} batches"));

    /// <summary>The codec for a compressed block, or the named error.</summary>
    internal static IBlockCodec Require(Compression codec, string verb) =>
        Find(codec, out string? failure) ?? throw Unsupported(codec, verb, failure);
}

/// <summary>The record block codecs (ADR 0058, ADR 0084, ADR 0162), with the limits the broker's own have.</summary>
internal static class BlockCodecs
{
    /// <summary>The magic of snappy's xerial framing: <c>0x82 "SNAPPY" 0</c>.</summary>
    private static ReadOnlySpan<byte> XerialMagic => new byte[] { 0x82, (byte)'S', (byte)'N', (byte)'A', (byte)'P', (byte)'P', (byte)'Y', 0 };

    /// <summary>Magic, then two big-endian 32-bit versions.</summary>
    private const int XerialHeaderLen = 16;

    /// <summary>Decompresses a record block; at most <see cref="Batch.MaxRecordsLen"/> bytes come out.</summary>
    internal static byte[] Decompress(Compression codec, byte[] a, int offset, int length)
    {
        IBlockCodec impl = CompressionCodecs.Require(codec, "read");
        if (codec == Compression.Snappy)
        {
            return DecompressSnappy(impl, new ReadOnlySpan<byte>(a, offset, length));
        }
        byte[] output;
        try
        {
            output = impl.Decompress(new ReadOnlySpan<byte>(a, offset, length), Batch.MaxRecordsLen);
        }
        catch (Exception e) when (e is not (OutOfMemoryException or RecordFormatException))
        {
            throw RecordFormatException.MalformedBatch($"{CompressionCodecs.Name(codec)} block does not decode: {e.Message}");
        }
        if (output.Length > Batch.MaxRecordsLen)
        {
            throw TooLarge(codec);
        }
        return output;
    }

    private static RecordFormatException TooLarge(Compression codec) =>
        new(
            RecordFormatErrorKind.TooLarge,
            $"{CompressionCodecs.Name(codec)} block decompresses to more than {Batch.MaxRecordsLen} bytes");

    /// <summary>
    /// A raw snappy block or a xerial-framed one. Every raw block states its decoded length first; the lengths are
    /// added up and checked against the limit before any block is decoded, and each must decode to what it states.
    /// </summary>
    private static byte[] DecompressSnappy(IBlockCodec impl, ReadOnlySpan<byte> block)
    {
        // Each chunk as its start and length in the block; a raw block is one chunk.
        var chunks = new List<(int Start, int Length, int Stated)>();
        long total = 0;
        void Add(ReadOnlySpan<byte> all, int start, int length)
        {
            long stated = StatedLength(all.Slice(start, length));
            total += stated;
            if (total > Batch.MaxRecordsLen)
            {
                throw TooLarge(Compression.Snappy);
            }
            chunks.Add((start, length, (int)stated));
        }
        // A raw block cannot start with the magic: its length varint would not fit 32 bits.
        if (!block.StartsWith(XerialMagic))
        {
            Add(block, 0, block.Length);
        }
        else
        {
            if (block.Length < XerialHeaderLen)
            {
                throw RecordFormatException.MalformedBatch("snappy xerial header cut short");
            }
            int at = XerialHeaderLen;
            while (at < block.Length)
            {
                if (block.Length - at < 4)
                {
                    throw RecordFormatException.MalformedBatch("snappy xerial chunk length cut short");
                }
                uint n = System.Buffers.Binary.BinaryPrimitives.ReadUInt32BigEndian(block.Slice(at, 4));
                at += 4;
                if (n > (uint)(block.Length - at))
                {
                    throw RecordFormatException.MalformedBatch("snappy xerial chunk cut short");
                }
                Add(block, at, (int)n);
                at += (int)n;
            }
        }
        byte[] output = new byte[total];
        int written = 0;
        foreach ((int start, int length, int stated) in chunks)
        {
            byte[] part;
            try
            {
                part = impl.Decompress(block.Slice(start, length), stated);
            }
            catch (Exception e) when (e is not (OutOfMemoryException or RecordFormatException))
            {
                throw RecordFormatException.MalformedBatch($"snappy block does not decode: {e.Message}");
            }
            if (part.Length != stated)
            {
                throw RecordFormatException.MalformedBatch("snappy block decodes to another length than it states");
            }
            part.CopyTo(output, written);
            written += stated;
        }
        return output;
    }

    /// <summary>The length a raw snappy block states: a varint of at most 32 bits at its start.</summary>
    private static long StatedLength(ReadOnlySpan<byte> raw)
    {
        long length = 0;
        for (int i = 0, shift = 0; ; i++, shift += 7)
        {
            if (i >= raw.Length)
            {
                throw RecordFormatException.MalformedBatch("snappy block ends inside its length");
            }
            byte b = raw[i];
            if (shift == 28 && b > 0x0f)
            {
                throw RecordFormatException.MalformedBatch("snappy length does not fit 32 bits");
            }
            length |= (long)(b & 0x7f) << shift;
            if (b < 0x80)
            {
                return length;
            }
        }
    }

    /// <summary>Compresses a record block.</summary>
    internal static byte[] Compress(Compression codec, byte[] a, int offset, int length)
    {
        IBlockCodec impl = CompressionCodecs.Require(codec, "write");
        try
        {
            return impl.Compress(new ReadOnlySpan<byte>(a, offset, length));
        }
        catch (Exception e) when (e is not (OutOfMemoryException or RecordFormatException))
        {
            throw RecordFormatException.MalformedBatch($"{CompressionCodecs.Name(codec)} compression failed: {e.Message}");
        }
    }
}

/// <summary>gzip from <c>System.IO.Compression</c>: one stream, as Kafka's clients write it (ADR 0162).</summary>
internal sealed class GzipBlockCodec : IBlockCodec
{
    internal static readonly GzipBlockCodec Instance = new();

    public byte[] Decompress(ReadOnlySpan<byte> block, long limit)
    {
        using var input = new MemoryStream(block.ToArray(), writable: false);
        using var gzip = new GZipStream(input, CompressionMode.Decompress);
        var output = new MemoryStream();
        byte[] buffer = new byte[64 * 1024];
        long stop = limit + 1;
        while (output.Length < stop)
        {
            int n = gzip.Read(buffer, 0, (int)Math.Min(buffer.Length, stop - output.Length));
            if (n <= 0)
            {
                break;
            }
            output.Write(buffer, 0, n);
        }
        if (output.Length <= limit)
        {
            // A gzip block is one member with nothing after it, as the broker takes it (ADR 0162). GZipStream reads
            // a second member on and may take a stream cut short as ended, so the block's last four bytes, the
            // member's decoded length (ISIZE), must equal what came out: a second member, bytes after the first or a
            // cut fail that.
            if (block.Length < 18
                || System.Buffers.Binary.BinaryPrimitives.ReadUInt32LittleEndian(block[^4..]) != (uint)output.Length)
            {
                throw new InvalidDataException("the gzip block is not one member with nothing after it");
            }
        }
        return output.ToArray();
    }

    public byte[] Compress(ReadOnlySpan<byte> records)
    {
        var output = new MemoryStream(records.Length / 2 + 64);
        using (var gzip = new GZipStream(output, CompressionLevel.Optimal, leaveOpen: true))
        {
            gzip.Write(records);
        }
        return output.ToArray();
    }
}
