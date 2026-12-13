use bytes::{Bytes, BytesMut};
use lotse_record::{
    Attributes, Batch, BatchBuilder, BatchOptions, Compression, ControlType, HEADER_LEN, RaftControl, Record,
};

use super::*;

const PLAIN: &[u8] = include_bytes!("../../tests/data/plain.bin");
const IDEMPOTENT: &[u8] = include_bytes!("../../tests/data/idempotent.bin");
const LZ4: &[u8] = include_bytes!("../../tests/data/lz4.bin");
const GZIP: &[u8] = include_bytes!("../../tests/data/gzip.bin");
const SNAPPY: &[u8] = include_bytes!("../../tests/data/snappy.bin");

/// The timestamp the golden batches start at (see `tests/data/README.md`).
const TS: i64 = 1_764_547_200_000;

fn parse(bytes: Bytes) -> Batch {
    let (batch, rest) = Batch::parse(&bytes).expect("a valid Lotse batch");
    assert!(rest.is_empty());
    batch
}

fn kafka(batch: &Batch) -> Bytes {
    let mut out = BytesMut::new();
    to_kafka(batch, &mut out).expect("a batch Lotse stores translates");
    out.freeze()
}

fn record(offset: u64, timestamp: i64, key: Option<&[u8]>, value: Option<&[u8]>) -> Record {
    Record {
        offset,
        timestamp,
        key: key.map(Bytes::copy_from_slice),
        value: value.map(Bytes::copy_from_slice),
        headers: Vec::new(),
    }
}

fn be_i16(b: &[u8], at: usize) -> i16 {
    i16::from_be_bytes(b[at..at + 2].try_into().unwrap())
}
fn be_i32(b: &[u8], at: usize) -> i32 {
    i32::from_be_bytes(b[at..at + 4].try_into().unwrap())
}
fn be_i64(b: &[u8], at: usize) -> i64 {
    i64::from_be_bytes(b[at..at + 8].try_into().unwrap())
}

/// Kafka's CRC over attributes to the end, written where Kafka keeps it: what a test that edits a Kafka batch
/// needs to keep it valid.
fn reseal_kafka(b: &mut [u8]) {
    let crc = crc32c::crc32c(&b[21..]);
    b[17..21].copy_from_slice(&crc.to_be_bytes());
}

/// A Kafka batch with a valid CRC: the stored one matches attributes to the end.
fn assert_kafka_crc(b: &[u8]) {
    assert_eq!(be_i32(b, 17) as u32, crc32c::crc32c(&b[21..]), "Kafka CRC");
}

#[test]
fn a_kafka_batch_becomes_a_lotse_batch_with_a_valid_crc() {
    let plain = parse(from_kafka(Bytes::from_static(PLAIN)).unwrap());
    assert_eq!(plain.attributes(), Attributes::DATA);
    assert_eq!((plain.producer_id(), plain.producer_epoch(), plain.base_sequence()), (0, 0, -1));
    assert_eq!((plain.base_offset(), plain.term()), (0, 0));
    let mut first = record(0, TS, Some(b"k1"), Some(b"v1"));
    first.headers.push(lotse_record::Header { key: Bytes::from_static(b"h"), value: Some(Bytes::from_static(b"x")) });
    assert_eq!(plain.records().unwrap(), vec![first, record(1, TS + 5, Some(b"k2"), Some(b"value two"))]);

    let idempotent = parse(from_kafka(Bytes::from_static(IDEMPOTENT)).unwrap());
    assert_eq!((idempotent.producer_id(), idempotent.producer_epoch(), idempotent.base_sequence()), (7, 1, 0));
    assert_eq!(
        idempotent.records().unwrap(),
        vec![
            record(0, TS, Some(b"a"), Some(b"one")),
            record(1, TS + 1, None, Some(b"two")),
            record(2, TS + 2, Some(b"c"), None),
        ]
    );

    let lz4 = parse(from_kafka(Bytes::from_static(LZ4)).unwrap());
    assert_eq!(lz4.attributes().compression, Compression::Lz4);
    let expected: Vec<Record> = (0..5u64)
        .map(|i| {
            let value = format!("lz4 value {i} ").repeat(8);
            record(i, TS + i as i64, Some(format!("key-{i}").as_bytes()), Some(value.as_bytes()))
        })
        .collect();
    assert_eq!(lz4.records().unwrap(), expected);
    assert_eq!(lz4.max_timestamp(), TS + 4);
}

#[test]
fn gzip_and_snappy_batches_from_a_kafka_client_translate() {
    let expected: Vec<Record> = (0..5u64)
        .map(|i| {
            let value = format!("value {i} ").repeat(8);
            record(i, TS + i as i64, Some(format!("key-{i}").as_bytes()), Some(value.as_bytes()))
        })
        .collect();
    for (bytes, codec, code) in [(GZIP, Compression::Gzip, 1), (SNAPPY, Compression::Snappy, 2)] {
        assert_eq!(be_i16(bytes, 21) & 0b111, code, "the golden batch's Kafka code");
        let batch = parse(from_kafka(Bytes::from_static(bytes)).unwrap());
        assert_eq!(batch.attributes().compression, codec);
        assert_eq!(batch.records().unwrap(), expected, "{codec:?}");
        // And back: the block stays as stored, the code is Kafka's again.
        let mut out = BytesMut::new();
        to_kafka(&batch, &mut out).unwrap();
        assert_eq!(be_i16(&out, 21) & 0b111, code);
        assert_kafka_crc(&out);
    }
}

#[test]
fn a_lotse_batch_becomes_kafka_s_bytes_again() {
    for golden in [PLAIN, IDEMPOTENT, LZ4] {
        let mut lotse = BytesMut::from(&from_kafka(Bytes::copy_from_slice(golden)).unwrap()[..]);
        lotse_record::stamp(&mut lotse, 42, 3).unwrap();
        let out = kafka(&parse(lotse.freeze()));
        assert_eq!(out.len(), golden.len());
        assert_eq!(be_i64(&out, 0), 42, "base offset");
        assert_eq!(be_i32(&out, 12), 3, "leader epoch is the term");
        assert_eq!(&out[8..12], &golden[8..12]);
        assert_eq!(&out[16..], &golden[16..], "everything from magic on, the CRC included");
    }
}

#[test]
fn the_term_saturates_at_i32_max() {
    let mut lotse = BytesMut::from(&from_kafka(Bytes::from_static(PLAIN)).unwrap()[..]);
    lotse_record::stamp(&mut lotse, 0, u64::from(i32::MAX as u32) + 1).unwrap();
    assert_eq!(be_i32(&kafka(&parse(lotse.freeze())), 12), i32::MAX);
}

/// xorshift64*: enough to spread headers and block lengths, seeded so a failure repeats.
struct Rng(u64);
impl Rng {
    fn next(&mut self) -> u64 {
        self.0 ^= self.0 >> 12;
        self.0 ^= self.0 << 25;
        self.0 ^= self.0 >> 27;
        self.0.wrapping_mul(0x2545_f491_4f6c_dd1d)
    }
    fn fill(&mut self, buf: &mut [u8]) {
        for b in buf {
            *b = self.next() as u8;
        }
    }
}

#[test]
fn the_derived_crc_equals_a_computed_one() {
    let mut rng = Rng(0x6b61_666b_615f_6372);
    for round in 0..1_000 {
        let (mut old, mut new) = ([0u8; 40], [0u8; 40]);
        rng.fill(&mut old);
        rng.fill(&mut new);
        let mut block = vec![0u8; (rng.next() % 4_097) as usize];
        rng.fill(&mut block);
        let crc = |header: &[u8; 40]| {
            let mut all = header.to_vec();
            all.extend_from_slice(&block);
            crc32c::crc32c(&all)
        };
        assert_eq!(crc_with_header(crc(&old), &old, &new, block.len()), crc(&new), "round {round}");
    }
}

#[test]
fn no_producer_is_minus_one_in_kafka_and_zero_in_lotse() {
    let lotse = parse(from_kafka(Bytes::from_static(PLAIN)).unwrap());
    assert_eq!((lotse.producer_id(), lotse.producer_epoch(), lotse.base_sequence()), (0, 0, -1));

    let mut b = BatchBuilder::new(BatchOptions::default());
    b.push(TS, Some(b"k"), Some(b"v"), &[]);
    let out = kafka(&parse(b.finish().unwrap()));
    assert_eq!((be_i64(&out, 43), be_i16(&out, 51), be_i32(&out, 53)), (-1, -1, -1));
    assert_kafka_crc(&out);
}

#[test]
fn producer_id_zero_from_kafka_is_refused() {
    let mut b = IDEMPOTENT.to_vec();
    b[43..51].copy_from_slice(&0i64.to_be_bytes());
    reseal_kafka(&mut b);
    assert_eq!(from_kafka(Bytes::from(b)), Err(BatchError::ProducerIdZero));
}

#[test]
fn a_batch_that_is_not_data_becomes_an_empty_kafka_batch() {
    let mut raft = BytesMut::from(&lotse_record::raft_control_batch(RaftControl::Config, b"members").unwrap()[..]);
    lotse_record::stamp(&mut raft, 10, 4).unwrap();
    let out = kafka(&parse(raft.freeze()));
    assert_eq!(out.len(), KAFKA_HEADER_LEN);
    assert_eq!(be_i64(&out, 0), 10, "base offset");
    assert_eq!(be_i32(&out, 8), 49, "batch length");
    assert_eq!(be_i32(&out, 12), 4, "leader epoch");
    assert_eq!(out[16], 2, "magic");
    assert_eq!(be_i16(&out, 21), 0, "attributes");
    assert_eq!(be_i32(&out, 23), 0, "last offset delta");
    assert_eq!(be_i32(&out, 57), 0, "record count");
    assert_eq!((be_i64(&out, 43), be_i16(&out, 51), be_i32(&out, 53)), (-1, -1, -1));
    assert_eq!(crc32c::crc32c(&out[21..61]), be_i32(&out, 17) as u32, "CRC over the 40 bytes alone");

    // A queue's own batch spans the offsets it holds and keeps its timestamps.
    let mut ack = BytesMut::from(&lotse_record::ack_batch(&[(0, 3)]).unwrap()[..]);
    lotse_record::stamp(&mut ack, 20, 1).unwrap();
    let ack = parse(ack.freeze());
    let out = kafka(&ack);
    assert_eq!((out.len(), be_i64(&out, 0), be_i32(&out, 57)), (KAFKA_HEADER_LEN, 20, 0));
    assert_eq!(be_i32(&out, 23) as u32, ack.last_offset_delta());
    assert_eq!((be_i64(&out, 27), be_i64(&out, 35)), (ack.base_timestamp(), ack.max_timestamp()));
    assert_kafka_crc(&out);
}

/// A log-start batch (ADR 0161) is the broker's own: a Kafka consumer meets an empty batch over its offset and
/// moves past it, as past a Raft entry; no record and no control record reaches it.
#[test]
fn a_log_start_batch_becomes_an_empty_kafka_batch() {
    let mut raw = BytesMut::from(&lotse_record::log_start_batch(7).unwrap()[..]);
    lotse_record::stamp(&mut raw, 30, 2).unwrap();
    let out = kafka(&parse(raw.freeze()));
    assert_eq!(out.len(), KAFKA_HEADER_LEN, "no records");
    assert_eq!((be_i64(&out, 0), be_i32(&out, 23), be_i32(&out, 57)), (30, 0, 0));
    assert_eq!(be_i16(&out, 21), 0, "neither control nor transactional: nothing for a consumer to read");
    assert_eq!((be_i64(&out, 43), be_i16(&out, 51), be_i32(&out, 53)), (-1, -1, -1));
    assert_kafka_crc(&out);
}

/// A transaction marker is a control batch of its producer holding Kafka's control record: key version 0 and type
/// (0 abort, 1 commit), value version 0 and coordinator epoch 0, all big-endian (Kafka's `ControlRecordType` and
/// `EndTransactionMarker`). A read_committed Kafka consumer takes a producer out of its aborted set only on the
/// ABORT record; without it the producer's later committed data would be skipped.
#[test]
fn a_transaction_marker_carries_kafka_s_control_record() {
    // Marker record version 1 (ADR 0155) carries a decision that Kafka's record has no room for: the same record.
    for (marker, ty, decision) in [
        (ControlType::Abort, 0u8, None),
        (ControlType::Commit, 1u8, None),
        (ControlType::Abort, 0u8, Some(3)),
        (ControlType::Commit, 1u8, Some(1 << 40)),
    ] {
        let mut lotse = BytesMut::from(&lotse_record::control_batch(9, 2, marker, 5, decision, TS).unwrap()[..]);
        lotse_record::stamp(&mut lotse, 30, 6).unwrap();
        let out = kafka(&parse(lotse.freeze()));
        let record: &[u8] = &[
            0x20, // length 16, zigzag varint
            0x00, // attributes
            0x00, // timestamp delta 0
            0x00, // offset delta 0
            0x08, 0x00, 0x00, 0x00, ty, // key: 4 bytes, version 0, type
            0x0c, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, // value: 6 bytes, version 0, coordinator epoch 0
            0x00, // no headers
        ];
        assert_eq!(&out[KAFKA_HEADER_LEN..], record, "{marker:?} {decision:?}");
        assert_eq!(be_i32(&out, 8) as usize, out.len() - 12, "batch length");
        assert_eq!((be_i64(&out, 0), be_i32(&out, 12)), (30, 6), "offset and leader epoch");
        assert_eq!(be_i16(&out, 21), 0b11_0000, "transactional and control");
        assert_eq!(be_i32(&out, 23), 0, "last offset delta");
        assert_eq!((be_i64(&out, 27), be_i64(&out, 35)), (TS, TS), "timestamps");
        assert_eq!((be_i64(&out, 43), be_i16(&out, 51), be_i32(&out, 53)), (9, 2, -1), "its producer");
        assert_eq!(be_i32(&out, 57), 1, "one record");
        assert_kafka_crc(&out);
    }
}

#[test]
fn the_record_block_is_not_copied_or_decoded() {
    // A Lotse batch that claims lz4 over a block that is not lz4: only decoding would notice.
    let mut b = BatchBuilder::new(BatchOptions::default());
    b.push(TS, Some(b"k"), Some(b"not an lz4 frame"), &[]);
    let mut bytes = BytesMut::from(&b.finish().unwrap()[..]);
    let attributes = Attributes { compression: Compression::Lz4, ..Attributes::DATA };
    bytes[25..27].copy_from_slice(&attributes.to_bits().to_le_bytes());
    let crc = crc32c::crc32c(&bytes[25..]);
    bytes[21..25].copy_from_slice(&crc.to_le_bytes());
    let batch = parse(bytes.freeze());

    let out = kafka(&batch);
    assert_eq!(&out[KAFKA_HEADER_LEN..], &batch.as_bytes()[HEADER_LEN..]);
    assert_eq!(be_i16(&out, 21) & 0b111, 3, "Kafka's lz4");
    assert_kafka_crc(&out);
}

#[test]
fn a_compacted_batch_carries_kafka_s_delete_horizon_bit() {
    let lotse = parse(from_kafka(Bytes::from_static(PLAIN)).unwrap());
    let compacted = parse(lotse_record::compact(&lotse, |r| r.offset == 1).unwrap().unwrap());
    assert!(compacted.is_compacted());
    let out = kafka(&compacted);
    assert_eq!(be_i16(&out, 21), 1 << 6);
    assert_eq!((be_i32(&out, 23), be_i32(&out, 57)), (1, 1), "two offsets, one record");
    assert_kafka_crc(&out);
}

#[test]
fn kafka_s_flags_and_codecs_map_to_lotse_s() {
    let with_attributes = |bits: i16| {
        let mut b = PLAIN.to_vec();
        b[21..23].copy_from_slice(&bits.to_be_bytes());
        reseal_kafka(&mut b);
        from_kafka(Bytes::from(b))
    };
    // Transactional (bit 4); the timestamp type (bit 3) is ignored: Lotse keeps create time.
    let txn = parse(with_attributes(0b1_1000).unwrap());
    assert_eq!(txn.attributes(), Attributes { transactional: true, ..Attributes::DATA });
    // Kafka's 1 is gzip, 2 snappy, 4 zstd; 5 to 7 are no codec.
    for (code, codec) in [(1, Compression::Gzip), (2, Compression::Snappy), (4, Compression::Zstd)] {
        let stored = with_attributes(code).unwrap();
        assert_eq!(Attributes::from_bits(u16::from_le_bytes([stored[25], stored[26]])).unwrap().compression, codec);
    }
    for code in [5u8, 6, 7] {
        assert_eq!(with_attributes(i16::from(code)), Err(BatchError::Compression(code)));
    }
    assert_eq!(with_attributes(1 << 7), Err(BatchError::Malformed("reserved attribute bits set")));
    assert_eq!(with_attributes(1 << 6), Err(BatchError::Malformed("a producer's batch has a delete horizon")));
}

#[test]
fn a_damaged_kafka_batch_is_refused() {
    let mut b = PLAIN.to_vec();
    *b.last_mut().unwrap() ^= 1;
    assert_eq!(from_kafka(Bytes::from(b)), Err(BatchError::Checksum));

    let mut b = PLAIN.to_vec();
    b[16] = 1;
    assert_eq!(from_kafka(Bytes::from(b)), Err(BatchError::Magic(1)));

    assert_eq!(from_kafka(Bytes::from_static(&PLAIN[..KAFKA_HEADER_LEN - 1])), Err(BatchError::Truncated));
    assert_eq!(from_kafka(Bytes::from_static(&PLAIN[..PLAIN.len() - 1])), Err(BatchError::Truncated));
    let mut longer = PLAIN.to_vec();
    longer.push(0);
    assert_eq!(from_kafka(Bytes::from(longer)), Err(BatchError::Malformed("bytes after the batch")));

    let mut b = IDEMPOTENT.to_vec();
    b[43..51].copy_from_slice(&(-2i64).to_be_bytes());
    reseal_kafka(&mut b);
    assert_eq!(from_kafka(Bytes::from(b)), Err(BatchError::Malformed("negative producer id")));
}

#[test]
fn every_lotse_codec_has_a_kafka_code_and_back() {
    // Every codec the record format can store, found through its attribute bits, is in the list and maps back.
    let mut seen = 0;
    for bits in 0u16..8 {
        let Ok(attributes) = Attributes::from_bits(bits) else { continue };
        seen += 1;
        assert!(ALL_CODECS.contains(&attributes.compression), "{:?} is not in ALL_CODECS", attributes.compression);
        assert_eq!(lotse_codec(kafka_codec(attributes.compression)), Some(attributes.compression));
    }
    assert_eq!(seen, ALL_CODECS.len());
}
