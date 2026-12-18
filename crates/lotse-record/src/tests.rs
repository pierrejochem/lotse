use super::*;
use proptest::prelude::*;

type Rec = (i64, Option<Vec<u8>>, Option<Vec<u8>>, Vec<(Vec<u8>, Option<Vec<u8>>)>);

fn build(options: BatchOptions, records: &[Rec]) -> Bytes {
    let mut b = BatchBuilder::new(options);
    for (ts, k, v, hs) in records {
        let hs: Vec<(&[u8], Option<&[u8]>)> = hs.iter().map(|(k, v)| (k.as_slice(), v.as_deref())).collect();
        b.push(*ts, k.as_deref(), v.as_deref(), &hs);
    }
    b.finish().unwrap()
}

#[test]
fn header_is_65_bytes_and_fields_land_where_documented() {
    let bytes = build(
        BatchOptions { producer_id: 7, producer_epoch: 3, base_sequence: 42, ..Default::default() },
        &[(1_000, Some(b"k".to_vec()), Some(b"v".to_vec()), vec![])],
    );
    let mut owned = BytesMut::from(&bytes[..]);
    stamp(&mut owned, 100, 9).unwrap();
    let (batch, rest) = Batch::parse(&owned.freeze()).unwrap();
    assert!(rest.is_empty());
    assert_eq!(batch.base_offset(), 100);
    assert_eq!(batch.term(), 9);
    assert_eq!(batch.producer_id(), 7);
    assert_eq!(batch.producer_epoch(), 3);
    assert_eq!(batch.base_sequence(), 42);
    assert_eq!(batch.record_count(), 1);
    assert_eq!(batch.last_offset(), 100);
    assert_eq!(batch.as_bytes()[20], MAGIC);
}

#[test]
fn stamping_keeps_the_checksum_valid() {
    let bytes = build(BatchOptions::default(), &[(5, None, Some(b"x".to_vec()), vec![])]);
    let mut owned = BytesMut::from(&bytes[..]);
    stamp(&mut owned, u64::MAX - 1, 77).unwrap();
    assert!(Batch::parse(&owned.freeze()).is_ok());
}

#[test]
fn any_flipped_bit_in_the_checksummed_range_is_caught() {
    let bytes = build(BatchOptions::default(), &[(5, Some(b"key".to_vec()), Some(b"value".to_vec()), vec![])]);
    for i in 21..bytes.len() {
        for bit in 0..8 {
            let mut corrupt = BytesMut::from(&bytes[..]);
            corrupt[i] ^= 1 << bit;
            assert!(Batch::parse(&corrupt.freeze()).is_err(), "flip at byte {i} bit {bit} not detected");
        }
    }
}

#[test]
fn truncated_batches_are_reported_as_truncated() {
    let bytes = build(BatchOptions::default(), &[(5, None, Some(b"payload".to_vec()), vec![])]);
    for cut in 0..bytes.len() {
        assert_eq!(Batch::parse(&bytes.slice(..cut)).unwrap_err(), Error::Truncated, "cut at {cut}");
    }
}

#[test]
fn a_batch_that_is_not_compacted_keeps_the_strict_rules() {
    // The same bytes as a compacted batch with a record gone, but without the
    // compacted bit: refused, as a producer may not send gaps.
    let bytes = build(BatchOptions::default(), &[(1, Some(b"k".to_vec()), None, vec![]), (2, None, None, vec![])]);
    let (batch, _) = Batch::parse(&bytes).unwrap();
    let c = compact(&batch, |r| r.offset == 1).unwrap().unwrap();
    let mut plain = BytesMut::from(&c[..]);
    let bits = get_u16(&plain, 25) & !(1 << 8);
    put_u16(&mut plain, 25, bits);
    let crc = crc32c::crc32c(&plain[CRC_START..]);
    put_u32(&mut plain, 21, crc);
    assert!(matches!(Batch::parse(&plain.freeze()), Err(Error::Malformed(_))));
    // A control batch is never compacted.
    let marker = control_batch(7, 1, ControlType::Commit, 3, None, 0).unwrap();
    let (m, _) = Batch::parse(&marker).unwrap();
    assert!(compact(&m, |_| false).unwrap().is_none());
    let mut forged = BytesMut::from(&marker[..]);
    let bits = get_u16(&forged, 25) | (1 << 8);
    put_u16(&mut forged, 25, bits);
    let crc = crc32c::crc32c(&forged[CRC_START..]);
    put_u32(&mut forged, 21, crc);
    assert!(matches!(Batch::parse(&forged.freeze()), Err(Error::Malformed(_))));
}

/// `bytes` with its record count (and the matching last offset delta, which
/// `Batch::parse` checks) set to `count` and the checksum fixed: a header
/// that claims other records than its block holds.
fn claiming(bytes: &Bytes, count: u32) -> Bytes {
    let mut b = BytesMut::from(&bytes[..]);
    put_u32(&mut b, 61, count);
    put_u32(&mut b, 27, count - 1);
    let crc = crc32c::crc32c(&b[CRC_START..]);
    put_u32(&mut b, 21, crc);
    b.freeze()
}

fn three_records() -> Bytes {
    build(BatchOptions::default(), &vec![(1, None, Some(b"x".to_vec()), vec![]); 3])
}

#[test]
fn a_batch_claiming_more_records_than_it_holds_is_refused() {
    let lying = claiming(&three_records(), 4);
    let (batch, _) = Batch::parse(&lying).unwrap();
    assert!(matches!(batch.validate_records(), Err(Error::Truncated)));
}

#[test]
fn a_batch_claiming_fewer_records_than_it_holds_is_refused() {
    let lying = claiming(&three_records(), 2);
    let (batch, _) = Batch::parse(&lying).unwrap();
    assert!(matches!(batch.validate_records(), Err(Error::Malformed(_))));
}

#[test]
fn a_batch_whose_count_is_right_validates() {
    let (batch, _) = Batch::parse(&three_records()).unwrap();
    batch.validate_records().unwrap();
}

#[test]
fn empty_batches_cannot_be_built() {
    assert!(BatchBuilder::new(BatchOptions::default()).finish().is_err());
}

/// A compressed batch with `block` as its record block, the header filled
/// in as the builder would: what a careless or hostile producer could send.
fn with_block(codec: Compression, count: u32, block: &[u8]) -> Bytes {
    let mut b = BatchBuilder::new(BatchOptions::default());
    for _ in 0..count {
        b.push(0, None, Some(b"x"), &[]);
    }
    let plain = b.finish().unwrap();
    let mut buf = BytesMut::from(&plain[..HEADER_LEN]);
    buf.extend_from_slice(block);
    let len = (buf.len() - LEN_PREFIX) as u32;
    buf[8..12].copy_from_slice(&len.to_le_bytes());
    let attrs = Attributes { compression: codec, ..BatchOptions::default().attributes };
    buf[25..27].copy_from_slice(&attrs.to_bits().to_le_bytes());
    let crc = crc32c::crc32c(&buf[25..]);
    buf[21..25].copy_from_slice(&crc.to_le_bytes());
    buf.freeze()
}

#[test]
fn compressed_batches_are_smaller_and_read_the_same() {
    let records: Vec<Rec> =
        (0..200).map(|i| (i, None, Some(b"the same value, again and again".to_vec()), vec![])).collect();
    let plain = build(BatchOptions::default(), &records);
    for codec in [Compression::Zstd, Compression::Lz4] {
        let mut opts = BatchOptions::default();
        opts.attributes.compression = codec;
        let bytes = build(opts, &records);
        assert!(bytes.len() * 4 < plain.len(), "{codec:?}: {} of {} bytes", bytes.len(), plain.len());
        let (batch, _) = Batch::parse(&bytes).unwrap();
        assert_eq!(batch.attributes().compression, codec);
        let (plain_batch, _) = Batch::parse(&plain).unwrap();
        assert_eq!(batch.records().unwrap(), plain_batch.records().unwrap(), "{codec:?}");
    }
}

#[test]
fn gzip_and_snappy_round_trip() {
    let records: Vec<Rec> =
        (0..200).map(|i| (i, None, Some(b"the same value, again and again".to_vec()), vec![])).collect();
    let plain = build(BatchOptions::default(), &records);
    let (plain_batch, _) = Batch::parse(&plain).unwrap();
    for codec in [Compression::Gzip, Compression::Snappy] {
        let mut opts = BatchOptions::default();
        opts.attributes.compression = codec;
        let bytes = build(opts, &records);
        assert!(bytes.len() * 4 < plain.len(), "{codec:?}: {} of {} bytes", bytes.len(), plain.len());
        let (batch, _) = Batch::parse(&bytes).unwrap();
        assert_eq!(batch.attributes().compression, codec);
        assert_eq!(batch.records().unwrap(), plain_batch.records().unwrap(), "{codec:?}");
        // The attribute bits survive a trip through their packed form.
        assert_eq!(Attributes::from_bits(batch.attributes().to_bits()).unwrap().compression, codec);
    }
}

/// The payload of `tests/data/xerial.snappy`; see `tests/data/README.md`.
fn xerial_payload() -> Vec<u8> {
    (0..12).flat_map(|i| format!("record {i:04}, the same words again. ").into_bytes()).collect()
}

#[test]
fn xerial_framed_snappy_decodes() {
    // The Java client's framing, as python-snappy writes it: three chunks of at most 150 bytes.
    let framed = include_bytes!("../tests/data/xerial.snappy");
    assert_eq!(&framed[..8], b"\x82SNAPPY\0");
    let payload = xerial_payload();
    let (batch, _) = Batch::parse(&with_block(Compression::Snappy, 1, framed)).unwrap();
    assert_eq!(Compression::Snappy.decompress(framed, false).unwrap(), payload);
    drop(batch);

    // Hand-built: two chunks, each a big-endian length and a raw snappy block.
    let mut hand = b"\x82SNAPPY\0\0\0\0\x01\0\0\0\x01".to_vec();
    for part in [&payload[..100], &payload[100..]] {
        let raw = snap::raw::Encoder::new().compress_vec(part).unwrap();
        hand.extend_from_slice(&(raw.len() as u32).to_be_bytes());
        hand.extend_from_slice(&raw);
    }
    assert_eq!(Compression::Snappy.decompress(&hand, false).unwrap(), payload);

    // librdkafka's form: one raw block.
    let raw = snap::raw::Encoder::new().compress_vec(&payload).unwrap();
    assert_eq!(Compression::Snappy.decompress(&raw, false).unwrap(), payload);

    // A frame cut short, or a chunk longer than the frame, is refused, not read past.
    for cut in [hand.len() - 1, 20, 17, 14] {
        assert!(matches!(
            Compression::Snappy.decompress(&hand[..cut], false),
            Err(Error::Codec(Compression::Snappy, _))
        ));
    }
}

fn gzip(data: &[u8]) -> Vec<u8> {
    let mut enc = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::default());
    std::io::Write::write_all(&mut enc, data).unwrap();
    enc.finish().unwrap()
}

/// Three records of `x` as `with_block` claims them, their block gzipped
/// and then followed by `after`.
fn gzip_batch_with(after: &[u8]) -> Bytes {
    let mut b = BatchBuilder::new(BatchOptions::default());
    for _ in 0..3 {
        b.push(0, None, Some(b"x"), &[]);
    }
    let plain = b.finish().unwrap();
    let mut block = gzip(&plain[HEADER_LEN..]);
    block.extend_from_slice(after);
    with_block(Compression::Gzip, 3, &block)
}

#[test]
fn a_produced_gzip_block_is_one_member_with_nothing_after_it() {
    // One member: taken and read.
    let (one, _) = Batch::parse(&gzip_batch_with(b"")).unwrap();
    one.validate_records().unwrap();
    assert_eq!(one.records().unwrap().len(), 3);
    // A second member, or bytes that are no member at all, after the first:
    // refused when produced (ADR 0162), as the SDKs would read the second
    // member or refuse the rest. Reading stays lenient, so a batch stored
    // before the check still reads, as its first member.
    for after in [gzip(b"another member"), b"\0garbage".to_vec(), vec![0]] {
        let (batch, _) = Batch::parse(&gzip_batch_with(&after)).unwrap();
        assert_eq!(batch.validate_records(), Err(Error::Malformed("bytes after the gzip member")), "{after:?}");
        assert_eq!(batch.records().unwrap().len(), 3, "{after:?}");
    }
    // A compacted batch emptied of its records has no block to check.
    let mut opts = BatchOptions::default();
    opts.attributes.compression = Compression::Gzip;
    let mut b = BatchBuilder::new(opts);
    b.push(0, Some(b"k"), Some(b"v"), &[]);
    let (batch, _) = Batch::parse(&b.finish().unwrap()).unwrap();
    batch.validate_records().unwrap();
    let emptied = compact(&batch, |_| false).unwrap().expect("compacted");
    let (emptied, _) = Batch::parse(&emptied).unwrap();
    assert_eq!(emptied.record_count(), 0);
    emptied.validate_records().unwrap();
}

#[test]
fn a_gzip_bomb_is_refused() {
    let zeros = vec![0u8; MAX_RECORDS_LEN + 1024 * 1024];
    let mut enc = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::fast());
    std::io::Write::write_all(&mut enc, &zeros).unwrap();
    let gzip = enc.finish().unwrap();
    assert!(gzip.len() < DEFAULT_MAX_BATCH_LEN);
    let (batch, _) = Batch::parse(&with_block(Compression::Gzip, 1, &gzip)).unwrap();
    assert_eq!(batch.records().unwrap_err(), Error::DecompressedTooLarge);
}

#[test]
fn a_snappy_bomb_is_refused() {
    let zeros = vec![0u8; MAX_RECORDS_LEN + 1024 * 1024];
    let raw = snap::raw::Encoder::new().compress_vec(&zeros).unwrap();
    // One raw block, then the same as the Java client frames it: two chunks that add up past the limit.
    let mut framed = b"\x82SNAPPY\0\0\0\0\x01\0\0\0\x01".to_vec();
    let half = snap::raw::Encoder::new().compress_vec(&zeros[..MAX_RECORDS_LEN / 2 + 1]).unwrap();
    for _ in 0..2 {
        framed.extend_from_slice(&(half.len() as u32).to_be_bytes());
        framed.extend_from_slice(&half);
    }
    for block in [raw, framed] {
        assert!(block.len() < DEFAULT_MAX_BATCH_LEN);
        let (batch, _) = Batch::parse(&with_block(Compression::Snappy, 1, &block)).unwrap();
        assert_eq!(batch.records().unwrap_err(), Error::DecompressedTooLarge);
    }
}

#[test]
fn new_codecs_need_cluster_version_0_5() {
    // Lotse 0.5 is the first release that writes them (`lotse_server::version::KAFKA_SINCE`).
    let v0_5 = 5;
    for codec in [Compression::Gzip, Compression::Snappy] {
        assert_eq!(codec.needs_cluster_version(), v0_5, "{codec:?}");
    }
    for codec in [Compression::None, Compression::Zstd, Compression::Lz4] {
        assert_eq!(codec.needs_cluster_version(), 0, "{codec:?}");
    }
}

#[test]
fn a_compressed_block_that_does_not_decode_is_refused() {
    for codec in [Compression::Zstd, Compression::Lz4, Compression::Gzip, Compression::Snappy] {
        let bytes = with_block(codec, 1, b"not compressed at all");
        let (batch, _) = Batch::parse(&bytes).expect("the header and CRC are fine");
        assert!(matches!(batch.records(), Err(Error::Codec(c, _)) if c == codec), "{codec:?}");
    }
}

#[test]
fn a_compressed_block_may_not_decode_beyond_the_limit() {
    // 17 MiB of zeros compress to a few KiB: a small batch, a large block.
    let zeros = vec![0u8; MAX_RECORDS_LEN + 1024 * 1024];
    let zstd = zstd::bulk::compress(&zeros, 3).unwrap();
    let mut enc = lz4_flex::frame::FrameEncoder::new(Vec::new());
    std::io::Write::write_all(&mut enc, &zeros).unwrap();
    let lz4 = enc.finish().unwrap();
    for (codec, block) in [(Compression::Zstd, zstd), (Compression::Lz4, lz4)] {
        assert!(block.len() < DEFAULT_MAX_BATCH_LEN, "{codec:?} fits a batch");
        let (batch, _) = Batch::parse(&with_block(codec, 1, &block)).unwrap();
        assert_eq!(batch.records().unwrap_err(), Error::DecompressedTooLarge, "{codec:?}");
    }
    // Nor may a builder make one.
    let mut opts = BatchOptions::default();
    opts.attributes.compression = Compression::Zstd;
    let mut b = BatchBuilder::new(opts);
    b.push(0, None, Some(&zeros), &[]);
    assert_eq!(b.finish().unwrap_err(), Error::DecompressedTooLarge);
}

#[test]
fn a_compressed_block_with_fewer_records_than_its_header_is_refused() {
    let mut b = BatchBuilder::new(BatchOptions::default());
    b.push(0, None, Some(b"one"), &[]);
    let one = b.finish().unwrap();
    let block = zstd::bulk::compress(&one[HEADER_LEN..], 3).unwrap();
    let (batch, _) = Batch::parse(&with_block(Compression::Zstd, 2, &block)).unwrap();
    assert!(batch.records().is_err(), "the header says two");
}

#[test]
fn control_markers_roundtrip() {
    for marker in [ControlType::Commit, ControlType::Abort] {
        let bytes = control_batch(11, 2, marker, 5, None, 1_700).unwrap();
        let (batch, _) = Batch::parse(&bytes).unwrap();
        assert!(batch.attributes().control);
        assert!(batch.attributes().transactional);
        assert_eq!(control_marker(&batch).unwrap(), (marker, 5));
    }
}

/// A marker record built by hand: `version` in its key, `value` as given.
fn marker_with(version: u16, value: &[u8]) -> Batch {
    Batch::parse(&marker_with_bytes(version, value, 0)).unwrap().0
}

/// Marker record version 1 (ADR 0155): key version 1, the value the
/// coordinator epoch and then the decision, both little-endian.
#[test]
fn a_marker_with_a_decision_round_trips() {
    for marker in [ControlType::Commit, ControlType::Abort] {
        let bytes = control_batch(11, 2, marker, 5, Some(1 << 40 | 3), 1_700).unwrap();
        let (batch, _) = Batch::parse(&bytes).unwrap();
        assert!(batch.attributes().control && batch.attributes().transactional);
        assert_eq!(control_marker(&batch).unwrap(), (marker, 5));
        assert_eq!(control(&batch).unwrap(), Some(Control::Marker(marker, 5)));
        assert_eq!(marker_decision(&batch).unwrap(), Some(1 << 40 | 3));
        let rec = batch.records().unwrap().remove(0);
        assert_eq!(&rec.key.unwrap()[..2], &1u16.to_le_bytes(), "key version 1");
        let value = rec.value.unwrap();
        assert_eq!(value.len(), 12);
        assert_eq!(&value[..4], &5u32.to_le_bytes());
        assert_eq!(&value[4..], &(1u64 << 40 | 3).to_le_bytes());
    }
}

/// Without a decision a marker is written exactly as before: version 0, the
/// coordinator epoch alone.
#[test]
fn a_marker_without_a_decision_is_version_0() {
    let bytes = control_batch(11, 2, ControlType::Commit, 5, None, 1_700).unwrap();
    let (batch, _) = Batch::parse(&bytes).unwrap();
    let rec = batch.records().unwrap().remove(0);
    assert_eq!(&rec.key.unwrap()[..2], &[0, 0], "key version 0");
    assert_eq!(rec.value.unwrap().len(), 4);
    assert_eq!(marker_decision(&batch).unwrap(), None);
    assert_eq!(control_marker(&batch).unwrap(), (ControlType::Commit, 5));
    assert_eq!(bytes, marker_with_bytes(0, &5u32.to_le_bytes(), 1_700), "the same bytes as version 0 always had");
}

fn marker_with_bytes(version: u16, value: &[u8], ts: i64) -> Bytes {
    let mut b = BatchBuilder::new(BatchOptions {
        attributes: Attributes {
            compression: Compression::None,
            transactional: true,
            control: true,
            kind: BatchKind::Data,
        },
        producer_id: 11,
        producer_epoch: 2,
        base_sequence: -1,
    });
    let mut key = [0u8; 4];
    key[..2].copy_from_slice(&version.to_le_bytes());
    key[2..].copy_from_slice(&1u16.to_le_bytes());
    b.push(ts, Some(&key), Some(value), &[]);
    b.finish().unwrap()
}

#[test]
fn a_marker_whose_value_does_not_fit_its_version_is_malformed() {
    let twelve = [0u8; 12];
    let four = [0u8; 4];
    for (version, value) in [(0u16, &twelve[..]), (1, &four[..]), (2, &four[..]), (2, &twelve[..]), (1, &[][..])] {
        let batch = marker_with(version, value);
        assert!(control_marker(&batch).is_err(), "version {version}, {} bytes", value.len());
        assert!(control(&batch).is_err(), "version {version}, {} bytes", value.len());
        assert!(marker_decision(&batch).is_err(), "version {version}, {} bytes", value.len());
    }
    assert!(control_marker(&marker_with(0, &four)).is_ok());
    assert!(control_marker(&marker_with(1, &twelve)).is_ok());
    let raft = Batch::parse(&raft_control_batch(RaftControl::Noop, &[]).unwrap()).unwrap().0;
    assert!(marker_decision(&raft).is_err(), "not a transaction marker");
}

#[test]
fn several_batches_frame_back_to_back() {
    let a = build(BatchOptions::default(), &[(1, None, Some(b"a".to_vec()), vec![])]);
    let b = build(BatchOptions::default(), &[(2, None, Some(b"bb".to_vec()), vec![]), (3, None, None, vec![])]);
    let mut joined = BytesMut::new();
    joined.extend_from_slice(&a);
    joined.extend_from_slice(&b);
    let (first, rest) = Batch::parse(&joined.freeze()).unwrap();
    let (second, rest) = Batch::parse(&rest).unwrap();
    assert!(rest.is_empty());
    assert_eq!(first.record_count(), 1);
    assert_eq!(second.record_count(), 2);
}

fn attributes() -> impl Strategy<Value = Attributes> {
    (any::<bool>(), any::<bool>(), 0u8..6, 0u8..3).prop_map(|(transactional, control, k, c)| Attributes {
        compression: [Compression::None, Compression::Zstd, Compression::Lz4][c as usize],
        transactional,
        control,
        kind: [
            BatchKind::Data,
            BatchKind::Ack,
            BatchKind::QueueState,
            BatchKind::Timer,
            BatchKind::DeadLetter,
            BatchKind::Retire,
        ][k as usize],
    })
}

fn bytes_opt() -> impl Strategy<Value = Option<Vec<u8>>> {
    proptest::option::of(proptest::collection::vec(any::<u8>(), 0..64))
}

fn record() -> impl Strategy<Value = Rec> {
    (
        any::<i64>(),
        bytes_opt(),
        bytes_opt(),
        proptest::collection::vec((proptest::collection::vec(any::<u8>(), 0..16), bytes_opt()), 0..3),
    )
}

proptest! {
    #[test]
    fn attributes_roundtrip(a in attributes()) {
        prop_assert_eq!(Attributes::from_bits(a.to_bits()), Ok(a));
    }

    #[test]
    fn batches_roundtrip(
        mut attrs in attributes(),
        records in proptest::collection::vec(record(), 1..20),
        producer_id: u64, producer_epoch: u16, base_sequence: i32,
        base_offset in 0u64..u64::MAX / 2, term: u64,
    ) {
        attrs.control = false;
        let options = BatchOptions { attributes: attrs, producer_id, producer_epoch, base_sequence };
        let bytes = build(options, &records);
        let mut owned = BytesMut::from(&bytes[..]);
        stamp(&mut owned, base_offset, term).unwrap();
        let (batch, rest) = Batch::parse(&owned.freeze()).unwrap();
        prop_assert!(rest.is_empty());
        prop_assert_eq!(batch.attributes(), attrs);
        prop_assert_eq!(batch.term(), term);
        prop_assert_eq!(batch.record_count() as usize, records.len());
        prop_assert_eq!(batch.max_timestamp(), records.iter().map(|r| r.0).max().unwrap());
        let decoded = batch.records().unwrap();
        for (i, (rec, (ts, k, v, hs))) in decoded.iter().zip(&records).enumerate() {
            prop_assert_eq!(rec.offset, base_offset + i as u64);
            prop_assert_eq!(rec.timestamp, *ts);
            prop_assert_eq!(rec.key.as_deref(), k.as_deref());
            prop_assert_eq!(rec.value.as_deref(), v.as_deref());
            prop_assert_eq!(rec.headers.len(), hs.len());
            for (h, (hk, hv)) in rec.headers.iter().zip(hs) {
                prop_assert_eq!(&h.key[..], &hk[..]);
                prop_assert_eq!(h.value.as_deref(), hv.as_deref());
            }
        }
    }

    #[test]
    fn compaction_keeps_offsets_header_and_what_it_keeps(
        mut attrs in attributes(),
        records in proptest::collection::vec(record(), 1..20),
        keep in proptest::collection::vec(any::<bool>(), 20),
        base_offset in 0u64..u64::MAX / 2, term: u64,
    ) {
        attrs.control = false;
        let options = BatchOptions { attributes: attrs, producer_id: 9, producer_epoch: 2, base_sequence: 40 };
        let mut owned = BytesMut::from(&build(options, &records)[..]);
        stamp(&mut owned, base_offset, term).unwrap();
        let (batch, _) = Batch::parse(&owned.freeze()).unwrap();
        let all = batch.records().unwrap();
        let wanted = |r: &Record| keep[(r.offset - base_offset) as usize];
        let Some(bytes) = compact(&batch, wanted).unwrap() else {
            prop_assert!(all.iter().all(wanted), "unchanged only when everything is kept");
            return Ok(());
        };
        let (c, rest) = Batch::parse(&bytes).unwrap();
        prop_assert!(rest.is_empty() && c.is_compacted());
        prop_assert_eq!(c.attributes(), attrs);
        prop_assert_eq!((c.base_offset(), c.next_offset(), c.term()), (batch.base_offset(), batch.next_offset(), term));
        prop_assert_eq!((c.producer_id(), c.producer_epoch(), c.base_sequence()), (9, 2, 40));
        prop_assert_eq!((c.base_timestamp(), c.max_timestamp()), (batch.base_timestamp(), batch.max_timestamp()));
        prop_assert_eq!(c.span(), batch.span());
        let kept: Vec<Record> = all.iter().filter(|r| wanted(r)).cloned().collect();
        prop_assert_eq!(c.records().unwrap(), kept);
        prop_assert_eq!(c.is_empty(), !all.iter().any(wanted));
        // Compacting again with the same choice changes nothing.
        prop_assert!(compact(&c, wanted).unwrap().is_none());
    }

    #[test]
    fn parse_never_panics_on_garbage(data in proptest::collection::vec(any::<u8>(), 0..300)) {
        let bytes = Bytes::from(data);
        if let Ok((batch, _)) = Batch::parse(&bytes) {
            let _ = batch.records();
        }
    }
}

#[test]
fn raft_control_batches_round_trip_and_are_not_transaction_markers() {
    for (kind, payload) in [(RaftControl::Noop, &b""[..]), (RaftControl::Config, &b"members"[..])] {
        let mut bytes = BytesMut::from(&raft_control_batch(kind, payload).unwrap()[..]);
        stamp(&mut bytes, 41, 7).unwrap();
        let (batch, rest) = Batch::parse(&bytes.freeze()).unwrap();
        assert!(rest.is_empty());
        assert_eq!((batch.base_offset(), batch.last_offset(), batch.term()), (41, 41, 7), "one index");
        assert!(batch.attributes().control && !batch.attributes().transactional);
        assert_eq!(raft_control(&batch).unwrap(), Some((kind, Bytes::copy_from_slice(payload))));
        assert!(control_marker(&batch).is_err(), "not a transaction marker");
    }
    let marker = control_batch(9, 1, ControlType::Commit, 3, None, 0).unwrap();
    let (batch, _) = Batch::parse(&marker).unwrap();
    assert_eq!(raft_control(&batch).unwrap(), None);
}

#[test]
fn producer_fields_can_be_set_after_building() {
    let mut b = BatchBuilder::new(BatchOptions::default());
    b.push(0, None, Some(b"v"), &[]);
    b.push(1, None, Some(b"w"), &[]);
    let mut raw = bytes::BytesMut::from(&b.finish().unwrap()[..]);
    set_producer(&mut raw, 77, 3, 41).unwrap();
    let (batch, _) = Batch::parse(&raw.clone().freeze()).expect("the checksum was recomputed");
    assert_eq!((batch.producer_id(), batch.producer_epoch(), batch.base_sequence()), (77, 3, 41));
    assert_eq!(batch.records().unwrap().len(), 2);
    assert!(set_producer(&mut raw[..20], 1, 0, 0).is_err(), "a cut batch is refused");
}

#[test]
fn control_batches_are_classified() {
    let marker = control_batch(9, 2, ControlType::Commit, 7, None, 0).unwrap();
    let (m, _) = Batch::parse(&marker).unwrap();
    assert_eq!(control(&m).unwrap(), Some(Control::Marker(ControlType::Commit, 7)));
    let noop = raft_control_batch(RaftControl::Noop, &[]).unwrap();
    assert_eq!(control(&Batch::parse(&noop).unwrap().0).unwrap(), Some(Control::Raft(RaftControl::Noop, Bytes::new())));
    let txn = internal_control_batch(InternalControl::TxnState, b"state").unwrap();
    let (t, _) = Batch::parse(&txn).unwrap();
    assert_eq!(control(&t).unwrap(), Some(Control::Internal(InternalControl::TxnState, Bytes::from_static(b"state"))));
    assert_eq!(raft_control(&t).unwrap(), None, "a coordinator record is a normal Raft entry");
    let classic = internal_control_batch(InternalControl::ClassicGroup, b"g").unwrap();
    let (c, _) = Batch::parse(&classic).unwrap();
    assert_eq!(control(&c).unwrap(), Some(Control::Internal(InternalControl::ClassicGroup, Bytes::from_static(b"g"))));
    let mut b = BatchBuilder::new(BatchOptions::default());
    b.push(0, None, Some(b"v"), &[]);
    let data = b.finish().unwrap();
    assert_eq!(control(&Batch::parse(&data).unwrap().0).unwrap(), None);
}

#[test]
fn share_state_batch_round_trips_as_type_13() {
    let raw = internal_control_batch(InternalControl::ShareState, b"s").unwrap();
    let (b, _) = Batch::parse(&raw).unwrap();
    assert_eq!(control(&b).unwrap(), Some(Control::Internal(InternalControl::ShareState, Bytes::from_static(b"s"))));
    let key = b.records().unwrap().into_iter().next().unwrap().key.unwrap();
    assert_eq!(u16::from_le_bytes([key[2], key[3]]), 13, "the key's type field");
    assert_eq!(raft_control(&b).unwrap(), None, "a normal Raft entry");
}

#[test]
fn a_log_start_batch_carries_its_offset() {
    let raw = log_start_batch(1 << 40).unwrap();
    let (b, _) = Batch::parse(&raw).unwrap();
    assert!(b.attributes().control && !b.attributes().transactional, "a control batch outside transactions");
    assert_eq!(b.producer_id(), 0);
    assert_eq!(log_start(&b).unwrap(), Some(1 << 40));
    assert!(matches!(control(&b).unwrap(), Some(Control::Internal(InternalControl::LogStart, _))));
    assert_eq!(raft_control(&b).unwrap(), None, "a normal Raft entry");
    let other = internal_control_batch(InternalControl::Metadata, b"x").unwrap();
    assert_eq!(log_start(&Batch::parse(&other).unwrap().0).unwrap(), None);
    let short = internal_control_batch(InternalControl::LogStart, &[1, 2, 3]).unwrap();
    assert!(log_start(&Batch::parse(&short).unwrap().0).is_err());
}

#[test]
fn a_batch_can_be_made_transactional() {
    let mut b = BatchBuilder::new(BatchOptions::default());
    b.push(0, None, Some(b"v"), &[]);
    let mut raw = bytes::BytesMut::from(&b.finish().unwrap()[..]);
    set_transactional(&mut raw, true).unwrap();
    let (batch, _) = Batch::parse(&raw.clone().freeze()).expect("checksum recomputed");
    assert!(batch.attributes().transactional && !batch.attributes().control);
    set_transactional(&mut raw, false).unwrap();
    assert!(!Batch::parse(&raw.freeze()).unwrap().0.attributes().transactional);
}

#[test]
fn ack_and_queue_state_batches_round_trip() {
    let ranges = vec![(0, 3), (7, 8), (1_000_000, 1_000_512)];
    let b = ack_batch(&ranges).unwrap();
    let (batch, _) = Batch::parse(&b).unwrap();
    assert_eq!(batch.attributes().kind, BatchKind::Ack);
    assert!(!batch.attributes().control);
    assert_eq!(ack_ranges(&batch).unwrap(), ranges);
    assert!(ack_batch(&[(5, 5)]).is_err(), "empty ranges are refused");
    let counts = vec![(4, 2), (9, 65_535)];
    let q = queue_state_batch(&counts).unwrap();
    let (qb, _) = Batch::parse(&q).unwrap();
    assert_eq!(queue_state_counts(&qb).unwrap(), counts);
    assert!(ack_ranges(&qb).is_err(), "kinds are not confused");
}

#[test]
fn a_dead_lettered_message_keeps_its_content_and_says_where_it_came_from() {
    let mut b = BatchBuilder::new(BatchOptions::default());
    b.push(
        42,
        Some(b"k"),
        Some(b"v"),
        &[(b"app", Some(b"1")), (dead_letter::REASON, Some(b"stale")), (dead_letter::OFFSET, Some(b"3"))],
    );
    let (src, _) = Batch::parse(&b.finish().unwrap()).unwrap();
    let rec = &src.records().unwrap()[0];
    let info = DeadLetterInfo {
        queue: "jobs",
        queue_id: 9,
        offset: 17,
        floor: 12,
        reason: dead_letter::Reason::MaxDeliveries,
        deliveries: 5,
    };
    let item = Batch::parse(&dead_letter_item(rec, info).unwrap()).unwrap().0;
    let moved = &item.records().unwrap()[0];
    assert_eq!((moved.key.as_deref(), moved.value.as_deref(), moved.timestamp), (Some(&b"k"[..]), Some(&b"v"[..]), 42));
    let header = |name: &[u8]| {
        let all: Vec<_> = moved.headers.iter().filter(|h| h.key[..] == *name).collect();
        assert_eq!(all.len(), 1, "one {:?} header", String::from_utf8_lossy(name));
        all[0].value.clone().unwrap()
    };
    assert_eq!(&header(b"app")[..], b"1");
    assert_eq!(&header(dead_letter::REASON)[..], b"max-deliveries");
    assert_eq!(&header(dead_letter::QUEUE)[..], b"jobs");
    assert_eq!(&header(dead_letter::DELIVERIES)[..], b"5");
    assert_eq!(dead_letter_origin(moved).unwrap(), Origin { queue_id: 9, offset: 17, floor: 12 });

    let joined = Batch::parse(&dead_letter_batch(&[item.clone(), item], 1_000).unwrap()).unwrap().0;
    assert_eq!(joined.attributes().kind, BatchKind::DeadLetter);
    assert_eq!(joined.record_count(), 2);
    assert!(joined.records().unwrap().iter().all(|r| r.timestamp == 1_000));
    assert!(dead_letter_batch(&[src], 0).is_err(), "a record without an origin is refused");
}

#[test]
fn timestamps_move_together() {
    let mut b = BatchBuilder::new(BatchOptions::default());
    b.push(100, None, Some(b"a"), &[]);
    b.push(130, None, Some(b"b"), &[]);
    let mut raw = bytes::BytesMut::from(&b.finish().unwrap()[..]);
    set_base_timestamp(&mut raw, 5_000).unwrap();
    let (batch, _) = Batch::parse(&raw.freeze()).expect("checksum recomputed");
    assert_eq!((batch.base_timestamp(), batch.max_timestamp()), (5_000, 5_030));
    assert_eq!(batch.records().unwrap().iter().map(|r| r.timestamp).collect::<Vec<_>>(), vec![5_000, 5_030]);
}

#[test]
fn retire_batches_round_trip() {
    use dead_letter::Reason;
    let entries = vec![(4, Reason::MaxDeliveries, 3), (9, Reason::Expired, 0)];
    let out = Batch::parse(&retire_out_batch(1 << 40, &entries).unwrap()).unwrap().0;
    assert_eq!(out.attributes().kind, BatchKind::Retire);
    assert_eq!(retire(&out).unwrap(), Retire::Out { target: 1 << 40, entries });
    let done = Batch::parse(&retire_done_batch(&[4, 9]).unwrap()).unwrap().0;
    assert_eq!(retire(&done).unwrap(), Retire::Done(vec![4, 9]));
    assert!(ack_ranges(&done).is_err(), "kinds are not confused");
}

#[test]
fn timer_batches_round_trip_and_the_delay_header_reads_only_numbers() {
    let t = vec![
        Timer { offset: 4, delivery_count: 2, due_ms: 1_700_000_000_000 },
        Timer { offset: 9, delivery_count: 65_535, due_ms: -1 },
    ];
    let (batch, _) = Batch::parse(&timer_batch(&t).unwrap()).unwrap();
    assert_eq!(batch.attributes().kind, BatchKind::Timer);
    assert_eq!(timers(&batch).unwrap(), t);
    assert!(queue_state_counts(&batch).is_err(), "kinds are not confused");
    let record = |value: Option<&'static [u8]>| Record {
        offset: 0,
        timestamp: 0,
        key: None,
        value: None,
        headers: vec![Header { key: Bytes::from_static(delay::HEADER), value: value.map(Bytes::from_static) }],
    };
    assert_eq!(delay::of(&record(Some(b"1500"))), 1500);
    for bad in [&b"-5"[..], b"1.5", b"soon", b"", b"4294967296"] {
        assert_eq!(delay::of(&record(Some(bad))), 0, "{bad:?} is no delay");
    }
    assert_eq!(delay::of(&record(None)), 0);
    assert_eq!(delay::of(&record(Some(b"4294967295"))), delay::MAX_MS);
}

#[test]
fn the_priority_header_reads_levels_from_0_to_255() {
    let record = |value: &'static [u8]| Record {
        offset: 0,
        timestamp: 0,
        key: None,
        value: None,
        headers: vec![Header { key: Bytes::from_static(priority::HEADER), value: Some(Bytes::from_static(value)) }],
    };
    assert_eq!(priority::of(&record(b"7")), 7);
    assert_eq!(priority::of(&record(b"255")), 255);
    for bad in [&b"256"[..], b"-1", b"high", b""] {
        assert_eq!(priority::of(&record(bad)), 0, "{bad:?} is level 0");
    }
}

#[test]
fn checkout_batches_round_trip() {
    let deliveries = vec![(7, 1), (9, 3), (1 << 40, u16::MAX)];
    let bytes = checkout_batch(u64::MAX - 5, &deliveries).unwrap();
    let (batch, _) = Batch::parse(&bytes).unwrap();
    assert_eq!(batch.attributes().kind, BatchKind::Checkout);
    assert_eq!(checkout(&batch).unwrap(), (u64::MAX - 5, deliveries));
    let (empty, _) = Batch::parse(&checkout_batch(1, &[]).unwrap()).unwrap();
    assert_eq!(checkout(&empty).unwrap(), (1, vec![]));
    let (other, _) = Batch::parse(&queue_state_batch(&[(1, 1)]).unwrap()).unwrap();
    assert!(checkout(&other).is_err(), "only a checkout batch reads as one");
}

/// A one-record batch exactly `len` bytes long, header included, finished within `limit`.
fn batch_of_len(len: usize, limit: usize) -> Bytes {
    let mut value = len - HEADER_LEN - 16;
    loop {
        let mut b = BatchBuilder::new(BatchOptions::default());
        b.push(0, None, Some(&vec![7u8; value]), &[]);
        let bytes = b.finish_within(limit).unwrap();
        match bytes.len().cmp(&len) {
            std::cmp::Ordering::Equal => return bytes,
            std::cmp::Ordering::Less => value += len - bytes.len(),
            std::cmp::Ordering::Greater => value -= bytes.len() - len,
        }
    }
}

#[test]
fn a_batch_up_to_the_given_limit_parses() {
    // Kafka's default max.message.bytes plus the 4 bytes Lotse's header is longer.
    assert_eq!(DEFAULT_MAX_BATCH_LEN, 1_048_588 + 4);
    assert_eq!(LEGACY_MAX_BATCH_LEN, 1024 * 1024);
    assert_eq!(BATCH_LEN_CEILING, 16 * 1024 * 1024);
    let limit = 4 * 1024 * 1024;
    let at = batch_of_len(limit, limit);
    let (b, rest) = Batch::parse_within(&at, limit).unwrap();
    assert_eq!((b.len(), rest.len()), (limit, 0));
    assert_eq!(Batch::parse_within(&at, limit - 1).unwrap_err(), Error::TooLarge(limit));
    // Readers take anything up to the ceiling: a limit lowered in the cluster file never makes stored data unreadable.
    assert!(Batch::parse(&at).is_ok());
    let over = batch_of_len(BATCH_LEN_CEILING, BATCH_LEN_CEILING);
    assert!(Batch::parse(&over).is_ok());
    let mut longer = BytesMut::from(&over[..]);
    longer.extend_from_slice(&[0]);
    longer[8..12].copy_from_slice(&((BATCH_LEN_CEILING + 1 - LEN_PREFIX) as u32).to_le_bytes());
    assert_eq!(Batch::parse(&longer.freeze()).unwrap_err(), Error::TooLarge(BATCH_LEN_CEILING + 1));
    // A builder keeps to the default unless given a limit.
    let mut b = BatchBuilder::new(BatchOptions::default());
    b.push(0, None, Some(&vec![0u8; DEFAULT_MAX_BATCH_LEN]), &[]);
    assert!(matches!(b.finish(), Err(Error::TooLarge(_))));
    assert_eq!(batch_of_len(DEFAULT_MAX_BATCH_LEN, DEFAULT_MAX_BATCH_LEN).len(), DEFAULT_MAX_BATCH_LEN);
}
