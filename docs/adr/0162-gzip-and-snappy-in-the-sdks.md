# 162. gzip and snappy in the SDKs

- Status: Proposed (the rulings below await the maintainer's confirmation)
- Date: 2026-12-15

## Context

Since [ADR 0150](0150-kafka-clients-speak-to-lotse-through-listeners-in-the-node.md) the broker stores batches compressed with gzip or snappy as Kafka clients send them, and from cluster version 0.5 takes them from anyone: `lotse-record` numbers them 3 (gzip) and 4 (snappy) in the low three bits of a batch's attributes, after zstd (1) and lz4 (2) of [ADR 0058](0058-zstd-and-lz4-compression.md). A stream a Kafka producer writes with gzip or snappy is read by native consumers too, so every SDK must read both codecs, or it cannot consume such a stream at all. The Rust client reads them through `lotse-record`. The Java, C# and Node.js SDKs knew zstd and lz4 only and refused codes 3 and 4 as an unknown compression.

Snappy comes in two forms. librdkafka and the broker write one raw snappy block (the format of snappy's `format_description.txt`). Kafka's Java client writes the xerial framing of snappy-java's `SnappyOutputStream`: the magic `0x82 "SNAPPY" 0`, two big-endian 32-bit versions, then chunks, each a big-endian 32-bit length and a raw block. The broker reads both and tells them apart by the magic, which no raw block can start with (its length varint would not fit 32 bits).

Each SDK already has a way to add a codec: optional libraries in Java ([ADR 0061](0061-optional-codecs-in-the-java-sdk.md)), the package `Lotse.Client.Codecs` in C# ([ADR 0084](0084-codecs-in-the-csharp-sdk.md)), and code of its own or `node:zlib` in Node.js ([ADR 0085](0085-codecs-in-the-nodejs-sdk.md)).

## Decision

**Every SDK reads and writes gzip and snappy batches, each the way it already adds a codec: gzip from the platform's own library, snappy from snappy-java in Java, Snappier in `Lotse.Client.Codecs` in C#, and written into the SDK in Node.js. Snappy is read raw or in the xerial framing and written raw; gzip is read and written as one stream.**

### What every SDK does alike

- **The codes are Lotse's,** 3 and 4, not Kafka's 1 and 2: SDKs read the native batch format, and `lotse-kafka` translates the header for Kafka clients ([ADR 0150](0150-kafka-clients-speak-to-lotse-through-listeners-in-the-node.md)). Code 5 and above stay an unknown compression, refused as malformed.
- **The limit is 16 MiB decoded** for every codec, as for zstd and lz4 (ADR 0058). gzip decompression stops one byte past it and the batch is refused as too large. Every raw snappy block states its decoded length first; the SDK reads that varint itself, adds up the lengths of all chunks, and refuses the batch as too large before anything is decoded or allocated for it. A block must decode to exactly the length it states.
- **The xerial framing is read by the SDK itself,** never by a library's framing stream: each chunk is one raw block that a copy may not reach out of, decoded with its stated length as its limit. A header shorter than 16 bytes, a chunk length cut short or a chunk longer than what follows is malformed; a frame with no chunks is empty. The versions in the header are not checked, as the broker does not check them.
- **A gzip block is one member with nothing after it.** The broker reads the first member and ignores what follows (`flate2::bufread::GzDecoder`), while the platforms' gzip readers read a second member on (Java, .NET, Node.js) and either drop or refuse bytes that are no member. A block with more than one member, or with bytes after it, would so read differently in the broker and in each SDK, and a consumer could fail at that offset for good. So **the broker refuses it when it is produced**: `Batch::validate_records`, which a leader runs on every produced batch, decodes a gzip block strictly and refuses bytes after the first member's trailer as a malformed batch (`CORRUPT_BATCH` natively, as any block that does not decode; Kafka's produce answers it as it answers a corrupt batch). Reading stays lenient (`Batch::records`, `record_block`), so a batch stored before the check still reads, as its first member. Every SDK refuses such a block too, as malformed: the block's last four bytes, the member's decoded length (ISIZE), must equal what came out, which a second member, bytes after the first and a stream cut short all fail. This narrows what a produce takes and adds no format, so it needs no cluster version: Kafka's clients and Lotse's write one member.
- **Corrupt input is malformed** (`MALFORMED`, `RecordFormatErrorKind.Malformed`, kind `MALFORMED`), whatever the library throws: a stream that does not decode, a gzip stream cut short or with a wrong checksum, a snappy copy that reaches before its block or past its stated length.
- **Writing:** gzip as one stream at the platform's default level, snappy as one raw block, as the broker writes them. A cluster takes them only from cluster version 0.5 on; before, a produce is refused with `CORRUPT_BATCH` and a message that says so (ADR 0150). Nothing compresses by default.
- **Golden vectors:** `compressed.hex` gains `gzip-stamped`, `gzip-large`, `snappy-stamped` and `snappy-large` from the broker's builder, and `snappy-xerial-stamped` and `snappy-xerial-large`, the same records in the xerial framing in chunks of 16 bytes and 8 KiB, written by `crates/lotse-proto/examples/vectors.rs` with `snap`. The SDKs check that they decode to the records of `compressed-records.txt`, and that a batch they write themselves with each codec reads to the records of the Rust vector. The compressed bytes are never compared across libraries: gzip and snappy encoders differ in their output, not in what it decodes to.

### Java

- **gzip comes from the JDK** (`java.util.zip.GZIPInputStream` and `GZIPOutputStream`) and needs no library.
- **snappy comes from `org.xerial.snappy:snappy-java`,** the library Kafka's Java client uses, as a third optional dependency of the feature `compression` (version 1.1.10.12, pinned in `build.gradle.kts`; at least 1.1.10.9, which fixes CVE-2026-93451 in the typed-array `uncompress*Array` methods Lotse does not call). Without it a snappy batch fails with `UNSUPPORTED_COMPRESSION` and the message `add org.xerial.snappy:snappy-java to the class path`, as zstd and lz4 do. snappy-java loads a native library and reports one it cannot load as `org.xerial.snappy.SnappyError`, which is no `LinkageError`: that error is turned into the same `UNSUPPORTED_COMPRESSION`, naming the library; every other `Error` goes on as it is.
- The stated length of a raw block comes from `Snappy.uncompressedLength`, taken as an unsigned 32-bit number; the block is decoded with `Snappy.uncompress` into an array of exactly the stated size.
- `testWithoutCodecs` leaves snappy-java off the class path too; gzip works there.

### C#

- **gzip is built into `Lotse.Client`** (`System.IO.Compression.GZipStream`), so it needs no package; `CompressionCodecs.Register` may still replace it, and a codec registered by hand gets no ISIZE check from the SDK.
- **snappy comes from `Lotse.Client.Codecs`,** on Snappier (managed code, version 1.3.3, pinned; at least 1.3.1, which fixes GHSA-pggp-6c3x-2xmx in `SnappyStream`, a framed-format reader Lotse does not use), found the same way as zstd and lz4, and registered by `LotseCodecs.Register`. Without the package a snappy batch fails with `UnsupportedCompression` naming the package.
- **For snappy an `IBlockCodec` sees one raw block at a time,** with its stated length as `limit`: `Lotse.Client` reads the xerial framing and the stated lengths itself, so the 16 MiB limit holds for any codec registered by hand, and a codec's output of another length than stated is malformed.

### Node.js

- **gzip comes from `node:zlib`** (`gunzipSync` with `maxOutputLength`, `gzipSync`), which every supported Node.js has.
- **snappy is written in the SDK** (`src/record/snappy.ts`, about 200 lines of code): the block decoder (literals with lengths of up to four bytes, copies with 1-, 2- and 4-byte offsets, overlapping copies byte by byte), the xerial framing, and an encoder that writes literals and copies with 2-byte offsets found through a hash table of 4-byte sequences, as `lz4.ts` does. Both codecs are always available, and `registerCodec` can replace either.

## Consequences

- A native consumer in any SDK reads a stream that Kafka producers write with any of their codecs (lz4 and zstd since ADR 0058, gzip and snappy now), and a native producer can write the codecs a Kafka consumer expects. The Kotlin layer reads them through the Java SDK unchanged.
- Java gains a third optional native library; a Java client that meets snappy must add it, and one on a platform snappy-java has no native library for gets the named error. C#'s codecs package gains one managed dependency. Node.js gains code we maintain: a snappy codec of about 200 lines.
- A producer that writes a gzip block of several members, or with bytes after its member, is now refused by the broker (`CORRUPT_BATCH`), where it was taken before; no Kafka or Lotse client writes one, and every SDK refuses one in a stored batch the same way. The ISIZE check cannot tell a second member from a first that decoded to nothing; such a batch the broker refuses anyway, since its first member then holds no records.
- The Node.js snappy encoder is not tuned: at most 64 bytes per copy and one candidate per hash, so it compresses a little less than snappy's own on some inputs, and at most about 21 times. The format is the same.
- Mutation checks: in Node.js skipping the snappy stated-length limit, gzip's `maxOutputLength` or the one-member check each broke a test; in `lotse-record` the strict gzip check off, or made strict for reading too, broke a test, and off it also broke the leader's test that such a batch is never written. The Java and C# tests carry the same SDK cases.
- The Java and C# code was written without a build of either SDK where it was made (no Gradle dependencies, no .NET SDK); CI is the first build. Java's main sources were compiled with `javac --release 17 -Xlint:all -Werror` against stand-ins of the libraries, and its gzip and snappy tests ran there against a stand-in of snappy-java's raw block API; the versions of snappy-java and Snappier and Snappier's API are from memory.
