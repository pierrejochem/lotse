import assert from "node:assert/strict";
import { test } from "node:test";
import zlib from "node:zlib";
import { type Attributes, BatchKind, Compression } from "../src/record/attributes.js";
import { Batch, HEADER_LEN, LEN_PREFIX, MAX_RECORDS_LEN } from "../src/record/batch.js";
import { putU16, putU32 } from "../src/record/bytes.js";
import { BatchBuilder, DEFAULT_BATCH_OPTIONS } from "../src/record/builder.js";
import { codecAvailable, decompress } from "../src/record/codecs.js";
import { crc32c } from "../src/record/crc32c.js";
import { RecordFormatError, type RecordFormatKind } from "../src/record/errors.js";
import { compressSnappy, decompressSnappy } from "../src/record/snappy.js";
import { field, hex, lines, recordLine } from "./vectors.js";

/**
 * gzip and snappy record blocks (ADR 0162): the broker's batches from the vectors decode, snappy in the xerial framing
 * of Kafka's Java client too, a batch written here reads as the Rust vector does, a block past 16 MiB is refused before
 * it is decoded, and a corrupt one is refused as malformed. Both codecs need nothing: snappy is written in the SDK,
 * gzip comes from `node:zlib`.
 */

const TS = 1_700_000_000_000n;

function kindOf(f: () => unknown): RecordFormatKind | "NONE" {
  try {
    f();
    return "NONE";
  } catch (e) {
    if (e instanceof RecordFormatError) {
      return e.kind;
    }
    throw e;
  }
}

const vector = (label: string): Batch => {
  const v = lines("compressed.hex").find((l) => field(l, 0) === label);
  assert.ok(v !== undefined, label);
  return Batch.parse(hex(field(v, 1))).batch;
};

const expected = (label: string): string[] =>
  lines("compressed-records.txt")
    .filter((v) => field(v, 0) === label)
    .map((v) => v.join(" "));

const read = (label: string, b: Batch): string[] => b.records().map((r, i) => recordLine(label, i, r));

/** A batch whose block is `block`, marked with `codec`, claiming one record. */
function withBlock(codec: Compression, block: Uint8Array): Uint8Array {
  const head = new BatchBuilder().push(1n, null, null).finish();
  const out = new Uint8Array(HEADER_LEN + block.length);
  out.set(head.subarray(0, HEADER_LEN));
  out.set(block, HEADER_LEN);
  putU32(out, 8, out.length - LEN_PREFIX);
  putU16(out, 25, codec);
  putU32(out, 21, crc32c(out, 25, out.length));
  return out;
}

const varint = (v: number): number[] => {
  const out: number[] = [];
  for (; v >= 0x80; v = Math.floor(v / 128)) {
    out.push((v & 0x7f) | 0x80);
  }
  out.push(v);
  return out;
};

/** Snappy's xerial framing around raw blocks, as Kafka's Java client writes it. */
function xerial(...chunks: Uint8Array[]): Uint8Array {
  const parts = [0x82, 0x53, 0x4e, 0x41, 0x50, 0x50, 0x59, 0, 0, 0, 0, 1, 0, 0, 0, 1];
  for (const c of chunks) {
    parts.push(c.length >>> 24, (c.length >>> 16) & 255, (c.length >>> 8) & 255, c.length & 255, ...c);
  }
  return Uint8Array.from(parts);
}

test("a gzip batch from the vector decodes", () => {
  assert.ok(codecAvailable(Compression.GZIP));
  for (const label of ["gzip-stamped", "gzip-large"]) {
    const b = vector(label);
    assert.equal(b.attributes.compression, Compression.GZIP);
    assert.deepEqual(read(label, b), expected(label));
  }
});

test("a snappy batch from the vector decodes", () => {
  assert.ok(codecAvailable(Compression.SNAPPY));
  for (const label of ["snappy-stamped", "snappy-large"]) {
    const b = vector(label);
    assert.equal(b.attributes.compression, Compression.SNAPPY);
    assert.deepEqual(read(label, b), expected(label));
  }
});

test("a snappy batch from the vector decodes in the xerial framing", () => {
  for (const label of ["snappy-xerial-stamped", "snappy-xerial-large"]) {
    const b = vector(label);
    assert.equal(b.attributes.compression, Compression.SNAPPY);
    assert.deepEqual(read(label, b), expected(label));
    // The same records as the raw vector's.
    assert.deepEqual(read("x", b), read("x", vector(label.replace("-xerial", ""))));
  }
});

test("a batch written with each codec round-trips with the Rust vector", () => {
  for (const [codec, name] of [
    [Compression.GZIP, "gzip"],
    [Compression.SNAPPY, "snappy"],
  ] as const) {
    // The records of data-large, which the Rust vector <codec>-large holds.
    const attributes: Attributes = { compression: codec, transactional: false, control: false, kind: BatchKind.DATA };
    const b = new BatchBuilder({ ...DEFAULT_BATCH_OPTIONS, attributes });
    b.push(TS, new Uint8Array(200).fill(0xab), new Uint8Array(20_000).fill(0xcd));
    b.push(-TS, Buffer.from("negative"), null);
    const here = Batch.parse(b.finish()).batch;
    const rust = vector(`${name}-large`);
    assert.equal(here.attributes.compression, codec);
    // 20,200 bytes of records: snappy keeps about one in twenty, gzip far less.
    assert.ok(here.length < 1_500, `${name}: ${here.length} bytes`);
    assert.deepEqual(read(`${name}-large`, here), expected(`${name}-large`), name);
    assert.equal(here.recordCount, rust.recordCount);
    assert.equal(here.maxTimestamp, rust.maxTimestamp);
  }
});

test("a gzip bomb over 16 MiB is refused", () => {
  const bomb = zlib.gzipSync(new Uint8Array(2 * MAX_RECORDS_LEN));
  assert.ok(bomb.length < 100_000, `a small stream: ${bomb.length}`);
  assert.equal(kindOf(() => decompress(Compression.GZIP, bomb)), "TOO_LARGE");
  assert.equal(kindOf(() => Batch.parse(withBlock(Compression.GZIP, bomb)).batch.records()), "TOO_LARGE");
});

test("a snappy block that states more than 16 MiB is refused before it is decoded", () => {
  // Nothing follows the length: refused for the length, not for what is missing.
  const stated = Uint8Array.from(varint(MAX_RECORDS_LEN + 1));
  assert.equal(kindOf(() => decompressSnappy(stated, MAX_RECORDS_LEN)), "TOO_LARGE");
  assert.equal(kindOf(() => Batch.parse(withBlock(Compression.SNAPPY, stated)).batch.records()), "TOO_LARGE");
  // In the xerial framing the chunks count together: two of 9 MiB each.
  const nine = Uint8Array.from(varint(9 * 1024 * 1024));
  assert.equal(kindOf(() => decompressSnappy(xerial(nine, nine), MAX_RECORDS_LEN)), "TOO_LARGE");
  assert.equal(kindOf(() => decompressSnappy(xerial(nine), MAX_RECORDS_LEN)), "MALFORMED");
});

test("a corrupt stream is refused as malformed", () => {
  const good = compressSnappy(Buffer.from("abcdabcdabcdabcdabcd"));
  const cases: [string, Compression, Uint8Array][] = [
    ["snappy: empty", Compression.SNAPPY, new Uint8Array(0)],
    ["snappy: length without end", Compression.SNAPPY, Uint8Array.of(0x80, 0x80)],
    ["snappy: length past 32 bits", Compression.SNAPPY, Uint8Array.of(0xff, 0xff, 0xff, 0xff, 0x1f)],
    ["snappy: cut short", Compression.SNAPPY, good.subarray(0, good.length - 1)],
    ["snappy: a literal past the block", Compression.SNAPPY, Uint8Array.of(4, 3 << 2, 1, 2)],
    ["snappy: more than stated", Compression.SNAPPY, Uint8Array.of(1, 1 << 2, 1, 2)],
    ["snappy: copy at offset 0", Compression.SNAPPY, Uint8Array.of(5, 0, 7, 2, 0, 0)],
    ["snappy: copy before the start", Compression.SNAPPY, Uint8Array.of(5, 0, 7, 2, 2, 0)],
    ["snappy: copy cut short", Compression.SNAPPY, Uint8Array.of(5, 0, 7, 3, 1, 0)],
    ["snappy: xerial header cut short", Compression.SNAPPY, xerial().subarray(0, 12)],
    ["snappy: xerial chunk length cut short", Compression.SNAPPY, Uint8Array.of(...xerial(), 0, 0)],
    ["snappy: xerial chunk cut short", Compression.SNAPPY, xerial(good).subarray(0, 16 + 4 + good.length - 1)],
    ["gzip: not gzip", Compression.GZIP, Buffer.from("not a gzip stream")],
    ["gzip: cut short", Compression.GZIP, zlib.gzipSync(Buffer.from("records")).subarray(0, 20)],
    // One member with nothing after it, as the broker takes it: node:zlib would read a second member on and drop a byte.
    ["gzip: a second member", Compression.GZIP, Buffer.concat([zlib.gzipSync(Buffer.from("records")), zlib.gzipSync(Buffer.from("x"))])],
    ["gzip: a byte after the member", Compression.GZIP, Buffer.concat([zlib.gzipSync(Buffer.from("records")), Buffer.of(0)])],
  ];
  const badCrc = zlib.gzipSync(Buffer.from("records"));
  badCrc[badCrc.length - 5] = (badCrc[badCrc.length - 5] as number) ^ 1;
  cases.push(["gzip: wrong checksum", Compression.GZIP, badCrc]);
  for (const [what, codec, block] of cases) {
    assert.equal(kindOf(() => decompress(codec, block)), "MALFORMED", what);
    assert.equal(kindOf(() => Batch.parse(withBlock(codec, block)).batch.records()), "MALFORMED", what);
  }
});

test("snappy reads every element kind, overlapping copies and chunks that cannot reach each other", () => {
  // Literal "ab" (tag 1<<2), copy-1 of 4 at offset 2, copy-2 of 3 at offset 1, copy-4 of 2 at offset 9, and a literal
  // of 61 bytes whose length takes one more byte (tag 60).
  const long = Uint8Array.from({ length: 61 }, (_, i) => i);
  const block = Uint8Array.of(...varint(2 + 4 + 3 + 2 + 61), 1 << 2, 0x61, 0x62, 0x01, 2, (2 << 2) | 2, 1, 0, (1 << 2) | 3, 9, 0, 0, 0, 60 << 2, 60, ...long);
  const got = decompressSnappy(block, MAX_RECORDS_LEN);
  assert.equal(Buffer.from(got.subarray(0, 11)).toString("latin1"), "abababbbbab");
  assert.deepEqual(got.subarray(11), long);
  // Literal lengths in two, three and four bytes (tags 61, 62, 63).
  for (const [tag, bytes] of [
    [61, [0x2b, 0x01]],
    [62, [0x2b, 0x01, 0x00]],
    [63, [0x2b, 0x01, 0x00, 0x00]],
  ] as const) {
    const data = Uint8Array.from({ length: 300 }, (_, i) => (i * 13) & 255);
    const b = Uint8Array.of(...varint(300), tag << 2, ...bytes, ...data);
    assert.deepEqual(decompressSnappy(b, MAX_RECORDS_LEN), data, `tag ${tag}`);
  }
  // Each xerial chunk is a block of its own: a copy may not reach into the chunk before.
  const one = Uint8Array.of(2, 1 << 2, 0x61, 0x62);
  assert.equal(Buffer.from(decompressSnappy(xerial(one, one), MAX_RECORDS_LEN)).toString(), "abab");
  assert.equal(kindOf(() => decompressSnappy(xerial(one, Uint8Array.of(2, 0x05, 2)), MAX_RECORDS_LEN)), "MALFORMED");
  // A frame with no chunks is empty.
  assert.equal(decompressSnappy(xerial(), MAX_RECORDS_LEN).length, 0);
});

test("snappy written here reads back, whatever the data", () => {
  let seed = 7;
  const random = (): number => {
    seed = (Math.imul(seed, 1103515245) + 12345) >>> 0;
    return seed >>> 16;
  };
  const samples: Uint8Array[] = [
    new Uint8Array(0),
    Uint8Array.of(9),
    new Uint8Array(3).fill(1),
    new Uint8Array(70_000).fill(0x41),
    Uint8Array.from({ length: 100_000 }, () => random() & 255),
    Uint8Array.from({ length: 200_000 }, (_, i) => (i % 70_000 < 100 ? i & 7 : random() & 3)),
    Uint8Array.from(Buffer.from("the same words, the same words, and the same words again ".repeat(500))),
  ];
  for (const data of samples) {
    const c = compressSnappy(data);
    assert.ok(c.length <= 32 + data.length + Math.ceil(data.length / 6), `${data.length}: ${c.length}`);
    assert.deepEqual(decompressSnappy(c, MAX_RECORDS_LEN), data, `${data.length} bytes`);
  }
  // Repeated text shrinks to little more than its copies: 3 bytes for every 64.
  const text = samples[6] as Uint8Array;
  assert.ok(compressSnappy(text).length < (text.length / 64) * 3 + 100, `${compressSnappy(text).length}`);
});

test("a corrupt gzip or snappy batch from the vectors is refused as malformed", () => {
  for (const label of ["gzip-large", "snappy-large", "snappy-xerial-large"]) {
    const v = lines("compressed.hex").find((l) => field(l, 0) === label) as string[];
    const bytes = hex(field(v, 1));
    bytes.fill(0x5a, HEADER_LEN + 20, HEADER_LEN + 40);
    putU32(bytes, 21, crc32c(bytes, 25, bytes.length));
    assert.equal(kindOf(() => Batch.parse(bytes).batch.records()), "MALFORMED", label);
  }
});
