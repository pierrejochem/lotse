use super::*;

const LIMIT: usize = 1 << 20;

fn copied(batches: Bytes) -> Copied {
    Copied { log_start: 0, batches }
}

fn letters(first: i64, last: i64, source: Option<Copied>) -> Letters {
    Letters {
        topic: "orders".into(),
        partition: 3,
        group: "workers".into(),
        archives: vec![Archive { first, last, delivery_count: 2, cause: ArchiveCause::Rejected }],
        timestamp_ms: 1_234,
        limit: LIMIT,
        source,
    }
}

/// A log batch at `base` of records with these values, keyed `k`, with a header and a time of their own.
fn log(base: u64, values: &[&[u8]], compression: Compression) -> Bytes {
    let mut options = BatchOptions::default();
    options.attributes.compression = compression;
    let mut b = BatchBuilder::new(options);
    for v in values {
        b.push(9, Some(b"k"), Some(v), &[(b"own", Some(b"header"))]);
    }
    let mut raw = bytes::BytesMut::from(&b.finish().unwrap()[..]);
    lotse_record::stamp(&mut raw, base, 1).unwrap();
    raw.freeze()
}

/// Each record written: its offset header, key and value.
fn written(batch: &Bytes) -> Vec<(i64, Option<Bytes>, Option<Bytes>)> {
    let (b, rest) = Batch::parse(batch).unwrap();
    assert!(rest.is_empty());
    let offset = |r: &Record| String::from_utf8(r.headers[2].value.clone().unwrap().to_vec()).unwrap().parse().unwrap();
    b.records().unwrap().into_iter().map(|r| (offset(&r), r.key.clone(), r.value.clone())).collect()
}

fn full(offset: i64, value: &'static [u8]) -> (i64, Option<Bytes>, Option<Bytes>) {
    (offset, Some(Bytes::from_static(b"k")), Some(Bytes::from_static(value)))
}

#[test]
fn a_letter_says_where_it_comes_from_and_why() {
    for (cause, message) in [
        (ArchiveCause::Rejected, "Offset rejected by client."),
        (ArchiveCause::DeliveryLimit, "Offset delivery count exceeded the threshold."),
    ] {
        let mut l = letters(7, 8, None);
        l.archives[0].cause = cause;
        let (batch, through) = l.batch().unwrap();
        assert_eq!(through, 8);
        let records = Batch::parse(&batch).unwrap().0.records().unwrap();
        assert_eq!(records.len(), 2);
        for (r, offset) in records.iter().zip(["7", "8"]) {
            let headers: Vec<(&[u8], &[u8])> =
                r.headers.iter().map(|h| (&h.key[..], h.value.as_deref().unwrap())).collect();
            let want: [(&[u8], &[u8]); 6] = [
                (b"__dlq.errors.topic", b"orders"),
                (b"__dlq.errors.partition", b"3"),
                (b"__dlq.errors.offset", offset.as_bytes()),
                (b"__dlq.errors.group", b"workers"),
                (b"__dlq.errors.delivery.count", b"2"),
                (b"__dlq.errors.message", message.as_bytes()),
            ];
            assert_eq!(headers, want);
            assert_eq!((r.timestamp, &r.key, &r.value), (1_234, &None, &None));
        }
    }
}

#[test]
fn copying_takes_key_and_value_and_leaves_out_what_is_gone() {
    for codec in [Compression::None, Compression::Zstd] {
        // Offsets 5 to 7, and 10: 8 and 9 are gone.
        let source = [log(5, &[b"a", b"b", b"c"], codec), log(10, &[b"d"], codec)].concat();
        let (batch, through) = letters(6, 10, Some(copied(source.into()))).batch().unwrap();
        assert_eq!(through, 10);
        let gone = |o| (o, None, None);
        assert_eq!(written(&batch), [full(6, b"b"), full(7, b"c"), gone(8), gone(9), full(10, b"d")]);
        let r = Batch::parse(&batch).unwrap().0.records().unwrap().remove(0);
        assert!(r.headers.iter().all(|h| h.key.starts_with(b"__dlq.")), "the record's own headers are not copied");
        assert_eq!(r.timestamp, 1_234, "nor its time");
    }
    // Nothing left to read, or nothing of these offsets: headers alone, not a write that waits for ever.
    for source in [Bytes::new(), log(1, &[b"x"], Compression::None)] {
        let (batch, through) = letters(6, 7, Some(copied(source))).batch().unwrap();
        assert_eq!((written(&batch), through), (vec![(6, None, None), (7, None, None)], 7));
    }
}

#[test]
fn a_deleted_record_is_not_copied_though_its_batch_is_still_there() {
    let source = Copied { log_start: 6, ..copied(log(5, &[b"a", b"b"], Compression::None)) };
    assert_eq!(written(&letters(5, 6, Some(source)).batch().unwrap().0), [(5, None, None), full(6, b"b")]);
}

#[test]
fn a_control_batch_is_not_copied() {
    let marker = lotse_record::internal_control_batch(lotse_record::InternalControl::ShareState, b"payload").unwrap();
    let source = copied([marker, log(1, &[b"a"], Compression::None)].concat().into());
    assert_eq!(written(&letters(0, 1, Some(source)).batch().unwrap().0), [(0, None, None), full(1, b"a")]);
}

#[test]
fn offsets_past_what_was_read_wait_for_the_next_write() {
    let (batch, through) = letters(5, 100, Some(copied(log(5, &[b"a", b"b"], Compression::None)))).batch().unwrap();
    assert_eq!((written(&batch), through), (vec![full(5, b"a"), full(6, b"b")], 6));
}

#[test]
fn a_batch_keeps_to_the_topic_s_limit_and_always_goes_on() {
    // Headers alone, a few at a time.
    let mut l = letters(0, 99, None);
    l.limit = 1_000;
    let mut seen = Vec::new();
    while l.archives[0].first <= 99 {
        let (batch, through) = l.batch().unwrap();
        assert!(batch.len() <= 1_000, "{}", batch.len());
        seen.extend(written(&batch).into_iter().map(|r| r.0));
        l.archives[0].first = through + 1;
    }
    assert_eq!(seen, (0..100).collect::<Vec<i64>>());
    // A record too long for the topic is written without its value, and so is one in a compressed batch that holds
    // more than the topic takes, however short it is.
    static LONG: [u8; 1_000] = [0; 1_000];
    let mut l = letters(0, 1, Some(copied(log(0, &[&LONG, b"b"], Compression::None))));
    l.limit = 1_000;
    assert_eq!(written(&l.batch().unwrap().0), [(0, None, None), full(1, b"b")]);
    l.source = Some(copied(log(0, &[&LONG, b"b"], Compression::Zstd)));
    assert_eq!(written(&l.batch().unwrap().0), [(0, None, None), (1, None, None)]);
    // The headers alone are over the limit: one record is written all the same, for the topic's leader to judge.
    let mut l = letters(0, 9, None);
    l.limit = 10;
    assert_eq!(l.batch().unwrap().1, 0);
}

#[test]
fn scattered_runs_go_into_one_batch_each_with_its_own_count_and_cause() {
    let mut l = letters(5, 5, Some(copied(log(5, &[b"a", b"b", b"c", b"d"], Compression::None))));
    l.archives.push(Archive { first: 7, last: 8, delivery_count: 5, cause: ArchiveCause::DeliveryLimit });
    let (batch, through) = l.batch().unwrap();
    assert_eq!((written(&batch), through), (vec![full(5, b"a"), full(7, b"c"), full(8, b"d")], 8));
    let records = Batch::parse(&batch).unwrap().0.records().unwrap();
    let said: Vec<_> =
        records.iter().map(|r| (r.headers[4].value.clone().unwrap(), r.headers[5].value.clone().unwrap())).collect();
    assert_eq!(said[0], (Bytes::from_static(b"2"), Bytes::from_static(b"Offset rejected by client.")));
    let limit = (Bytes::from_static(b"5"), Bytes::from_static(b"Offset delivery count exceeded the threshold."));
    assert_eq!(said[1..], [limit.clone(), limit]);
    // A run past what was read waits for the next write.
    l.archives.push(Archive { first: 50, last: 50, delivery_count: 1, cause: ArchiveCause::Rejected });
    assert_eq!(l.batch().unwrap().1, 8);
}
