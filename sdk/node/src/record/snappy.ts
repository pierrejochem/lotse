import { RecordFormatError } from "./errors.js";

/**
 * Snappy record blocks (ADR 0162), written here as lz4 is (ADR 0085): nothing depends on a library.
 *
 * A block is one raw snappy block (the format of snappy's format_description.txt: the decoded length as a varint,
 * then literals and copies with 1-, 2- and 4-byte offsets), as the broker and librdkafka write it, or the xerial
 * framing of Kafka's Java client: the magic `0x82 "SNAPPY" 0`, two big-endian versions, then chunks, each a
 * big-endian length and a raw block. Both are read; only the raw block is written.
 *
 * Every raw block states its decoded length first, so a block past `limit` is refused before anything is allocated
 * for it, and a block must decode to exactly what it states.
 */

const XERIAL_MAGIC = Uint8Array.of(0x82, 0x53, 0x4e, 0x41, 0x50, 0x50, 0x59, 0x00);
/** Magic, then two big-endian 32-bit versions. */
const XERIAL_HEADER_LEN = 16;
const HASH_BITS = 14;
const MAX_OFFSET = 0xffff;

function malformed(what: string): RecordFormatError {
  return RecordFormatError.malformed(`snappy ${what}`);
}

function tooLarge(limit: number): RecordFormatError {
  return new RecordFormatError("TOO_LARGE", `block decompresses to more than ${limit} bytes`);
}

function u32le(b: Uint8Array, at: number): number {
  return ((b[at] as number) | ((b[at + 1] as number) << 8) | ((b[at + 2] as number) << 16) | ((b[at + 3] as number) << 24)) >>> 0;
}

/** The decoded length a raw block in `src[from..to)` states, and where its elements start. */
function preamble(src: Uint8Array, from: number, to: number): [number, number] {
  let len = 0;
  for (let ip = from, shift = 0; ; shift += 7) {
    if (ip >= to) {
      throw malformed("block ends inside its length");
    }
    const b = src[ip++] as number;
    if (shift === 28 && b > 0x0f) {
      throw malformed("length does not fit 32 bits");
    }
    len += (b & 0x7f) * 2 ** shift;
    if (b < 0x80) {
      return [len, ip];
    }
  }
}

/** Decodes the elements in `src[ip..to)` into exactly `out[base..base + len)`; a copy reaches only within it. */
function decodeElements(src: Uint8Array, ip: number, to: number, out: Uint8Array, base: number, len: number): void {
  let op = base;
  const end = base + len;
  while (ip < to) {
    const tag = src[ip++] as number;
    const type = tag & 3;
    if (type === 0) {
      let n = tag >> 2;
      if (n >= 60) {
        const bytes = n - 59;
        if (ip + bytes > to) {
          throw malformed("block ends inside a literal length");
        }
        n = 0;
        for (let i = 0; i < bytes; i++) {
          n += (src[ip + i] as number) * 2 ** (8 * i);
        }
        ip += bytes;
      }
      n += 1;
      if (n > to - ip) {
        throw malformed("literal runs past the block");
      }
      if (n > end - op) {
        throw malformed("block decodes to more than its stated length");
      }
      out.set(src.subarray(ip, ip + n), op);
      op += n;
      ip += n;
      continue;
    }
    let n: number;
    let offset: number;
    if (type === 1) {
      if (ip >= to) {
        throw malformed("block ends inside a copy");
      }
      n = 4 + ((tag >> 2) & 7);
      offset = ((tag >> 5) << 8) | (src[ip++] as number);
    } else if (type === 2) {
      if (ip + 2 > to) {
        throw malformed("block ends inside a copy");
      }
      n = 1 + (tag >> 2);
      offset = (src[ip] as number) | ((src[ip + 1] as number) << 8);
      ip += 2;
    } else {
      if (ip + 4 > to) {
        throw malformed("block ends inside a copy");
      }
      n = 1 + (tag >> 2);
      offset = u32le(src, ip);
      ip += 4;
    }
    if (offset === 0 || offset > op - base) {
      throw malformed("copy reaches before the data it may use");
    }
    if (n > end - op) {
      throw malformed("block decodes to more than its stated length");
    }
    if (offset >= n) {
      out.copyWithin(op, op - offset, op - offset + n);
      op += n;
    } else {
      // An overlapping copy repeats what it writes, so it goes byte by byte.
      for (let i = 0; i < n; i++, op++) {
        out[op] = out[op - offset] as number;
      }
    }
  }
  if (op !== end) {
    throw malformed("block decodes to less than its stated length");
  }
}

function isXerial(block: Uint8Array): boolean {
  // A raw block cannot start with the magic: its length varint would not fit 32 bits.
  return block.length >= XERIAL_MAGIC.length && XERIAL_MAGIC.every((b, i) => block[i] === b);
}

/** Decodes a raw block or a xerial-framed one. `limit` is the most the output may hold; more fails with `TOO_LARGE`. */
export function decompressSnappy(block: Uint8Array, limit: number): Uint8Array {
  // Each chunk as [elements start, end, decoded length]; a raw block is one chunk.
  const chunks: [number, number, number][] = [];
  let total = 0;
  const add = (from: number, to: number): void => {
    const [len, start] = preamble(block, from, to);
    total += len;
    if (total > limit) {
      throw tooLarge(limit);
    }
    chunks.push([start, to, len]);
  };
  if (!isXerial(block)) {
    add(0, block.length);
  } else {
    if (block.length < XERIAL_HEADER_LEN) {
      throw malformed("xerial header cut short");
    }
    let ip = XERIAL_HEADER_LEN;
    while (ip < block.length) {
      if (ip + 4 > block.length) {
        throw malformed("xerial chunk length cut short");
      }
      const len = (((block[ip] as number) << 24) | ((block[ip + 1] as number) << 16) | ((block[ip + 2] as number) << 8) | (block[ip + 3] as number)) >>> 0;
      ip += 4;
      if (len > block.length - ip) {
        throw malformed("xerial chunk cut short");
      }
      add(ip, ip + len);
      ip += len;
    }
  }
  const out = new Uint8Array(total);
  let at = 0;
  for (const [start, end, len] of chunks) {
    decodeElements(block, start, end, out, at, len);
    at += len;
  }
  return out;
}

/** One raw snappy block: literals, and copies with 2-byte offsets found through a hash of 4-byte sequences. */
export function compressSnappy(src: Uint8Array): Uint8Array {
  const n = src.length;
  const dst = new Uint8Array(32 + n + Math.ceil(n / 6));
  let op = 0;
  for (let v = n; ; v = Math.floor(v / 128)) {
    if (v < 0x80) {
      dst[op++] = v;
      break;
    }
    dst[op++] = (v & 0x7f) | 0x80;
  }
  const literal = (from: number, to: number): void => {
    const m = to - from - 1;
    if (m < 0) {
      return;
    }
    if (m < 60) {
      dst[op++] = m << 2;
    } else {
      const bytes = m < 0x100 ? 1 : m < 0x1_0000 ? 2 : m < 0x100_0000 ? 3 : 4;
      dst[op++] = (59 + bytes) << 2;
      for (let i = 0; i < bytes; i++) {
        dst[op++] = Math.floor(m / 2 ** (8 * i)) & 0xff;
      }
    }
    dst.set(src.subarray(from, to), op);
    op += to - from;
  };
  const table = new Int32Array(1 << HASH_BITS).fill(-1);
  let pending = 0;
  let ip = 0;
  while (ip + 4 <= n) {
    const v = u32le(src, ip);
    const h = Math.imul(v, 0x1e35a7bd) >>> (32 - HASH_BITS);
    const candidate = table[h] as number;
    table[h] = ip;
    if (candidate < 0 || ip - candidate > MAX_OFFSET || u32le(src, candidate) !== v) {
      ip++;
      continue;
    }
    let len = 4;
    while (ip + len < n && src[candidate + len] === src[ip + len]) {
      len++;
    }
    literal(pending, ip);
    const offset = ip - candidate;
    ip += len;
    pending = ip;
    for (; len > 0; len -= 64) {
      dst[op++] = 2 | ((Math.min(len, 64) - 1) << 2);
      dst[op++] = offset & 0xff;
      dst[op++] = offset >> 8;
    }
  }
  literal(pending, n);
  return dst.slice(0, op);
}
