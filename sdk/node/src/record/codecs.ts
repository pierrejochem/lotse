import zlib from "node:zlib";
import { Compression, compressionName } from "./attributes.js";
import { RecordFormatError } from "./errors.js";
import { compressFrame, decompressFrame } from "./lz4.js";
import { compressSnappy, decompressSnappy } from "./snappy.js";

/**
 * zstd, lz4, gzip and snappy record blocks (ADR 0058, ADR 0083, ADR 0085, ADR 0162).
 *
 * - **lz4** is written out in `lz4.ts`: always available.
 * - **snappy** is written out in `snappy.ts`: always available. A raw block or Kafka's xerial framing is read, a raw
 *   block is written.
 * - **gzip** comes from `node:zlib`: always available. One gzip stream is written, as Kafka's clients write it.
 * - **zstd** comes from `node:zlib` (`zstdCompressSync`, Node.js 22.15, 23.8 and 24 and later). It is looked up at
 *   every call, so a Node.js without it fails with `UNSUPPORTED_COMPRESSION` and says what to do, never with a
 *   `TypeError`. Anything else can be plugged in with `registerCodec`.
 *
 * A missing codec is not damage: it is reported as `UNSUPPORTED_COMPRESSION`, as the Java SDK does (ADR 0061).
 */

/** The record block limit once decompressed; the same as `MAX_RECORDS_LEN` in `batch.ts`. */
const MAX_RECORDS_LEN = 16 * 1024 * 1024;
const ZSTD_LEVEL = 3;

/** A codec an application supplies, for a Node.js whose `node:zlib` has no zstd. */
export interface BlockCodec {
  /** One whole frame in, one whole frame out. */
  compress(block: Uint8Array): Uint8Array;
  /** Must stop and throw once the output would pass `maxOutput` bytes. The caller refuses any output longer than that. */
  decompress(block: Uint8Array, maxOutput: number): Uint8Array;
}

const registered = new Map<Compression, BlockCodec>();

/** Uses `codec` for `which` instead of the built-in one; `undefined` goes back to the built-in. */
export function registerCodec(which: Compression, codec: BlockCodec | undefined): void {
  if (which === Compression.NONE) {
    throw new RangeError("there is nothing to register for uncompressed blocks");
  }
  if (codec === undefined) {
    registered.delete(which);
  } else {
    registered.set(which, codec);
  }
}

interface ZstdZlib {
  zstdCompressSync?: (b: Uint8Array, o?: object) => Buffer;
  zstdDecompressSync?: (b: Uint8Array, o?: object) => Buffer;
}

function zstdZlib(): ZstdZlib {
  return zlib as unknown as ZstdZlib;
}

/** Whether blocks of `which` can be read and written by this process right now. */
export function codecAvailable(which: Compression): boolean {
  if (which === Compression.NONE || registered.has(which)) {
    return true;
  }
  if (which === Compression.LZ4 || which === Compression.GZIP || which === Compression.SNAPPY) {
    return true;
  }
  const z = zstdZlib();
  return typeof z.zstdCompressSync === "function" && typeof z.zstdDecompressSync === "function";
}

function unsupported(codec: Compression): RecordFormatError {
  const name = compressionName(codec);
  return new RecordFormatError(
    "UNSUPPORTED_COMPRESSION",
    `compression codec ${name}: this Node.js (${process.version}) has no zstd in node:zlib, so @pierrejochem/lotse-client cannot read or write ` +
      "a zstd frame; use Node.js 22.15, 23.8 or later (24 is tested), or give the SDK a zstd of your own with registerCodec(Compression.ZSTD, ...)",
  );
}

/**
 * A gzip block is one member with nothing after it, as the broker takes it (ADR 0162). `gunzipSync` reads a second
 * member on and drops a stray byte, so the block's last four bytes, the member's decoded length (ISIZE), must equal what
 * came out: a second member, bytes after the first or a stream cut short fail that.
 */
function oneGzipMember(block: Uint8Array, out: Uint8Array): Uint8Array {
  if (out.length > MAX_RECORDS_LEN) {
    return out; // refused as too large by the caller
  }
  const n = block.length;
  const isize = n < 18 ? -1 : ((block[n - 4] as number) | ((block[n - 3] as number) << 8) | ((block[n - 2] as number) << 16) | ((block[n - 1] as number) << 24)) >>> 0;
  if (isize !== out.length) {
    throw RecordFormatError.malformed("gzip block is not one member with nothing after it");
  }
  return out;
}

function isTooLarge(e: unknown): boolean {
  return (e instanceof RangeError || e instanceof Error) && (e as { code?: unknown }).code === "ERR_BUFFER_TOO_LARGE";
}

/** The decompressed record block of a compressed batch: at most one byte more than the limit, which the caller refuses. */
export function decompress(codec: Compression, block: Uint8Array): Uint8Array {
  const maxOutput = MAX_RECORDS_LEN + 1;
  const custom = registered.get(codec);
  try {
    if (custom !== undefined) {
      return custom.decompress(block, maxOutput);
    }
    if (codec === Compression.LZ4) {
      return decompressFrame(block, MAX_RECORDS_LEN);
    }
    if (codec === Compression.SNAPPY) {
      return decompressSnappy(block, MAX_RECORDS_LEN);
    }
    if (codec === Compression.GZIP) {
      // Stops one byte past the limit with ERR_BUFFER_TOO_LARGE, as zstd does.
      return oneGzipMember(block, zlib.gunzipSync(block, { maxOutputLength: maxOutput }));
    }
    if (!codecAvailable(codec)) {
      throw unsupported(codec);
    }
    return (zstdZlib().zstdDecompressSync as NonNullable<ZstdZlib["zstdDecompressSync"]>)(block, {
      maxOutputLength: maxOutput,
    });
  } catch (e) {
    if (e instanceof RecordFormatError) {
      throw e;
    }
    if (isTooLarge(e)) {
      throw new RecordFormatError("TOO_LARGE", `block decompresses to more than ${MAX_RECORDS_LEN} bytes`);
    }
    throw RecordFormatError.malformed(`${compressionName(codec)} block does not decode: ${(e as Error).message}`);
  }
}

/**
 * The compressed form of a record block: zstd at level 3, LZ4 as a frame of independent 64 KiB blocks, one gzip
 * stream at zlib's default level, or one raw snappy block.
 */
export function compress(codec: Compression, block: Uint8Array): Uint8Array {
  const custom = registered.get(codec);
  if (custom !== undefined) {
    return custom.compress(block);
  }
  if (codec === Compression.LZ4) {
    return compressFrame(block);
  }
  if (codec === Compression.SNAPPY) {
    return compressSnappy(block);
  }
  if (codec === Compression.GZIP) {
    return zlib.gzipSync(block);
  }
  if (!codecAvailable(codec)) {
    throw unsupported(codec);
  }
  const level = zlib.constants["ZSTD_c_compressionLevel" as keyof typeof zlib.constants] as number;
  return (zstdZlib().zstdCompressSync as NonNullable<ZstdZlib["zstdCompressSync"]>)(block, {
    params: { [level]: ZSTD_LEVEL },
  });
}
