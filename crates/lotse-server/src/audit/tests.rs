use lotse_proto::ErrorCode;

use super::*;

fn event() -> Event {
    Event {
        time_ms: 1_000,
        node: 2,
        kind: Kind::SignInRefused,
        actor: Actor { principal: "user:alice".into(), mechanism: Some("scram".into()), group: None },
        tenant: String::new(),
        action: String::new(),
        resource: String::new(),
        before: String::new(),
        after: String::new(),
        outcome: Some(ErrorCode::AUTHENTICATION_FAILED),
        peer: "10.0.0.1:5000".into(),
        count: 1,
        meta_index: None,
        node_seq: None,
    }
}

#[test]
fn encoding_round_trips() {
    let mut e = event();
    e.before = "{\"a\":1}".into();
    e.meta_index = Some(42);
    e.node_seq = Some(7);
    let c = Chained { event: e, prev_hash: [9; 32] };
    assert_eq!(Chained::decode(&c.encode()).unwrap(), c);
    assert!(Chained::decode(&c.encode()[..10]).is_err(), "a cut record does not decode");
}

/// One way to change a record.
type Change = Box<dyn Fn(&mut Chained)>;

#[test]
fn hash_changes_with_any_field() {
    let base = Chained { event: event(), prev_hash: [0; 32] };
    let h = base.hash();
    let changes: Vec<Change> = vec![
        Box::new(|c| c.event.time_ms += 1),
        Box::new(|c| c.event.node += 1),
        Box::new(|c| c.event.kind = Kind::SignIn),
        Box::new(|c| c.event.actor.principal.push('x')),
        Box::new(|c| c.event.actor.mechanism = None),
        Box::new(|c| c.event.actor.group = Some("ops".into())),
        Box::new(|c| c.event.tenant.push('t')),
        Box::new(|c| c.event.action.push('a')),
        Box::new(|c| c.event.resource.push('r')),
        Box::new(|c| c.event.before.push('b')),
        Box::new(|c| c.event.after.push('a')),
        Box::new(|c| c.event.outcome = None),
        Box::new(|c| c.event.peer.push('p')),
        Box::new(|c| c.event.count += 1),
        Box::new(|c| c.event.meta_index = Some(1)),
        Box::new(|c| c.event.node_seq = Some(1)),
        Box::new(|c| c.prev_hash[31] = 1),
    ];
    for (i, change) in changes.iter().enumerate() {
        let mut c = base.clone();
        change(&mut c);
        assert_ne!(c.hash(), h, "change {i} keeps the hash");
    }
}

#[test]
fn refused_sign_ins_fold_per_round() {
    let mut p = Pending::new(10_000);
    for t in 0..100 {
        let mut e = event();
        e.time_ms = t;
        p.push(e);
    }
    let mut other = event();
    other.peer = "10.0.0.2:5000".into();
    p.push(other);
    let out = p.take(5_000, 2);
    assert_eq!(out.len(), 2, "{out:?}");
    assert_eq!(out[0].count, 100);
    assert_eq!(out[0].time_ms, 0, "the first one's time");
    assert_eq!(out[1].count, 1);
    assert!(p.take(6_000, 2).is_empty(), "taken");
}

#[test]
fn pending_drops_beyond_its_cap_and_says_so() {
    let mut p = Pending::new(3);
    for i in 0..5 {
        let mut e = event();
        e.peer = format!("10.0.0.{i}:1");
        p.push(e);
    }
    let out = p.take(9_000, 4);
    assert_eq!(out.len(), 4, "{out:?}");
    let dropped = &out[3];
    assert_eq!((dropped.kind, dropped.count, dropped.node, dropped.time_ms), (Kind::Dropped, 2, 4, 9_000));
    assert_eq!(p.take(9_500, 4).len(), 0, "the drop count starts again");
}

#[test]
fn json_line_names_every_field() {
    let mut e = event();
    e.meta_index = Some(3);
    let line = json_line(&e);
    let v: serde_json::Value = serde_json::from_str(&line).unwrap();
    for key in [
        "time_ms",
        "node",
        "kind",
        "principal",
        "mechanism",
        "group",
        "tenant",
        "action",
        "resource",
        "before",
        "after",
        "outcome",
        "peer",
        "count",
        "meta_index",
        "node_seq",
    ] {
        assert!(v.get(key).is_some(), "{key} missing in {line}");
    }
    assert_eq!(v["kind"], "sign_in_refused");
    assert_eq!(v["outcome"], "AUTHENTICATION_FAILED");
    assert!(!line.contains('\n'));
}

fn node_event(node: NodeId, seq: u64) -> Event {
    Event { node, node_seq: Some(seq), kind: Kind::SignIn, ..event() }
}

fn change_event(meta_index: u64) -> Event {
    Event { kind: Kind::Change, meta_index: Some(meta_index), node: 1, ..event() }
}

fn parse(bytes: &Bytes) -> lotse_record::Batch {
    lotse_record::Batch::parse(bytes).unwrap().0
}

fn chained(batch: &lotse_record::Batch) -> Vec<Chained> {
    batch.records().unwrap().iter().map(|r| Chained::decode(r.value.as_ref().unwrap()).unwrap()).collect()
}

/// [`chain`] for a round that fits one batch.
fn chain_one(state: &mut AuditState, events: Vec<Event>) -> Option<Bytes> {
    let mut batches = chain(state, events, lotse_record::DEFAULT_MAX_BATCH_LEN);
    assert!(batches.len() <= 1, "{} batches", batches.len());
    batches.pop()
}

#[test]
fn a_large_round_is_split_into_batches_that_fit() {
    // 8,000 distinct refusals, each naming a long resource: several MiB.
    let events: Vec<Event> =
        (0..8_000u64).map(|i| Event { resource: format!("{i:0>300}"), ..node_event(2, i + 1) }).collect();
    let mut leader = AuditState::default();
    let batches = chain(&mut leader, events, lotse_record::DEFAULT_MAX_BATCH_LEN);
    assert!(batches.len() > 1, "split into batches");
    let mut applied = AuditState::default();
    let mut last = [0u8; 32];
    let mut n = 0;
    for b in &batches {
        assert!(b.len() <= lotse_record::DEFAULT_MAX_BATCH_LEN, "a batch of {} bytes", b.len());
        let batch = parse(b);
        for c in chained(&batch) {
            assert_eq!(c.prev_hash, last, "the chain goes on across batches");
            last = c.hash();
            n += 1;
        }
        applied.apply(&batch).unwrap();
    }
    assert_eq!(n, 8_000);
    assert_eq!(applied, leader);
}

#[test]
fn an_event_too_large_for_a_batch_is_kept_without_its_before_and_after() {
    let big = format!("{{\"x\":\"{}\"}}", "y".repeat(2 << 20));
    let e = Event { before: big.clone(), after: big, ..change_event(9) };
    let mut leader = AuditState::default();
    let b = chain_one(&mut leader, vec![e]).expect("recorded");
    let c = &chained(&parse(&b))[0];
    assert_eq!(c.event.meta_index, Some(9), "the change is there");
    assert!(c.event.before.len() < 1024 && c.event.after.len() < 1024, "{} {}", c.event.before, c.event.after);
    assert!(c.event.after.contains("omitted"), "it says so: {}", c.event.after);
}

#[test]
fn a_new_leader_chains_from_the_last_record() {
    let mut applied = AuditState::default();
    let mut leader = applied.clone();
    let mut last = [0u8; 32];
    for round in 0..3u64 {
        let b = chain_one(&mut leader, vec![node_event(2, round + 1), change_event(round + 10)]).unwrap();
        let batch = parse(&b);
        let records = chained(&batch);
        assert_eq!(records[0].prev_hash, last, "round {round} chains from the record before");
        assert_eq!(records[1].prev_hash, records[0].hash());
        last = records[1].hash();
        applied.apply(&batch).unwrap();
    }
    assert_eq!(applied.last_hash, last);
    // A new leader starts from a snapshot of what it applied.
    let mut new_leader = AuditState::decode(&applied.encode()).unwrap();
    assert_eq!(new_leader, applied);
    let b = chain_one(&mut new_leader, vec![node_event(3, 1)]).unwrap();
    assert_eq!(chained(&parse(&b))[0].prev_hash, last);
}

#[test]
fn duplicates_are_dropped_by_index_and_sequence() {
    let mut s = AuditState::default();
    let b = chain_one(&mut s, vec![change_event(5), node_event(2, 7)]).unwrap();
    let mut applied = AuditState::default();
    applied.apply(&parse(&b)).unwrap();
    assert_eq!((applied.last_meta_index, applied.node_seqs[&2]), (5, 7));
    let mut leader = applied.clone();
    assert!(
        chain_one(&mut leader, vec![change_event(4), change_event(5), node_event(2, 6), node_event(2, 7)]).is_none()
    );
    let b = chain_one(&mut leader, vec![change_event(5), change_event(6), node_event(2, 8)]).unwrap();
    let kept: Vec<(Option<u64>, Option<u64>)> =
        chained(&parse(&b)).iter().map(|c| (c.event.meta_index, c.event.node_seq)).collect();
    assert_eq!(kept, [(Some(6), None), (None, Some(8))]);
}

#[test]
fn two_batches_in_one_round_chain() {
    let mut leader = AuditState::default();
    let first = chain_one(&mut leader, vec![node_event(2, 1)]).unwrap();
    let second = chain_one(&mut leader, vec![node_event(3, 1)]).unwrap();
    let a = chained(&parse(&first));
    let b = chained(&parse(&second));
    assert_eq!(b[0].prev_hash, a[0].hash(), "the second chains from the first before either applied");
    let ts = parse(&first).records().unwrap()[0].timestamp;
    assert_eq!(ts, 1_000, "records carry their event's time, which retention goes by");
}

#[test]
fn refusals_from_one_host_fold_whatever_their_port() {
    let mut p = Pending::new(100);
    for port in 0..20 {
        let mut e = event();
        e.peer = format!("10.0.0.9:{}", 40_000 + port);
        p.push(e);
    }
    let out = p.take(1, 2);
    assert_eq!(out.len(), 1, "{out:?}");
    assert_eq!((out[0].count, out[0].peer.as_str()), (20, "10.0.0.9:40000"), "the first one's address");
}

#[test]
fn a_write_carries_at_most_its_bytes_and_at_least_one_event() {
    let events: Vec<Event> =
        (0..20_000u64).map(|i| Event { resource: format!("{i:0>500}"), ..node_event(2, i + 1) }).collect();
    let n = write_len(&events);
    assert!(n > 0 && n < events.len(), "{n}");
    let bytes: usize = events[..n].iter().map(|e| encode_event(e).len()).sum();
    assert!(bytes <= WRITE_BYTES, "{bytes}");
    assert_eq!(write_len(&events[..3]), 3, "a small round goes whole");
    let huge = Event { before: "x".repeat(WRITE_BYTES * 2), ..change_event(1) };
    assert_eq!(write_len(&[huge]), 1, "one event always goes");
}

#[test]
fn a_recorded_event_keeps_at_most_a_kibibyte_of_each_field() {
    let s = Sink::default();
    s.set_active(true);
    let long = "n".repeat(100_000);
    s.record(Event { actor: Actor { principal: long.clone(), mechanism: None, group: None }, peer: long, ..event() });
    let e = &s.take(0)[0];
    assert!(e.actor.principal.len() <= 1024 && e.peer.len() <= 1024, "{} {}", e.actor.principal.len(), e.peer.len());
}

#[test]
fn numbers_numbered_from_an_earlier_start_are_told_apart_from_a_retry() {
    let start = |ms: u64, n: u64| (ms << NODE_SEQ_SHIFT) + n;
    let mut s = AuditState::default();
    s.note(&Chained { event: node_event(2, start(1_000, 5)), prev_hash: [0; 32] });
    // A retry of the same process: held already, nothing to say.
    assert!(!s.numbered_from_an_earlier_start(&node_event(2, start(1_000, 3))));
    // A process that started at an earlier millisecond: its clock went back.
    assert!(s.numbered_from_an_earlier_start(&node_event(2, start(999, 9))));
    // Another node, or a change, says nothing about node 2.
    assert!(!s.numbered_from_an_earlier_start(&node_event(3, start(1, 1))));
    assert!(!s.numbered_from_an_earlier_start(&change_event(4)));
}

#[test]
fn audit_batches_follow_the_cluster_limit() {
    // About 4 MiB of events: several batches at the default limit, one at 8 MiB.
    let events = || -> Vec<Event> {
        (0..10_000u64).map(|i| Event { resource: format!("{i:0>300}"), ..node_event(2, i + 1) }).collect()
    };
    let small = chain(&mut AuditState::default(), events(), lotse_record::DEFAULT_MAX_BATCH_LEN);
    assert!(small.len() >= 4, "{} batches", small.len());
    assert!(small.iter().all(|b| b.len() <= lotse_record::DEFAULT_MAX_BATCH_LEN));
    let limit = 8 << 20;
    let large = chain(&mut AuditState::default(), events(), limit);
    assert_eq!(large.len(), 1, "one batch within the larger limit");
    assert!(large[0].len() > lotse_record::DEFAULT_MAX_BATCH_LEN && large[0].len() <= limit);
    // An event of 2 MiB keeps its text within the larger limit, and is cut within the default.
    let big = || vec![Event { before: format!("\"{}\"", "b".repeat(2 << 20)), ..node_event(2, 1) }];
    let kept = chain(&mut AuditState::default(), big(), limit);
    assert!(chained(&parse(&kept[0]))[0].event.before.len() > 2 << 20);
    let cut = chain(&mut AuditState::default(), big(), lotse_record::DEFAULT_MAX_BATCH_LEN);
    assert_eq!(chained(&parse(&cut[0]))[0].event.before, OMITTED);
}
