//! The dead letters of the share partitions held here, without a node around them.

use lotse_rt::Clock;
use lotse_sim::{Sim, SimRuntime};

use super::*;
use crate::share::{AckType, AcquireMode, ArchiveCause};

fn key(p: u32) -> ShareKey {
    ("default".into(), "g".into(), 7, p)
}

fn archive(first: i64, last: i64) -> Archive {
    Archive { first, last, delivery_count: 1, cause: ArchiveCause::Rejected }
}

/// `n` loaded partitions, each with offsets 0 to 4 archiving and written so.
fn with_letters(rt: &SimRuntime, n: u32) -> SharePartitions {
    let mut shares = SharePartitions::default();
    let config =
        ShareConfig { dlq: Some(DlqConfig { topic: "dlq.x".into(), copy_record: false }), ..ShareConfig::default() };
    for p in 0..n {
        let settled = Settled { start_offset: 0, state_epoch: 0, write: 0, batches: Vec::new() };
        let mut partition = SharePartition::new(config.clone(), settled, 1);
        partition.acquire(0, "m1", &[Range { first: 0, last: 4 }], 500, AcquireMode::BatchOptimized);
        let reject = AckBatch { first: 0, last: 4, types: vec![AckType::Reject] };
        assert_eq!(partition.acknowledge(0, "m1", &[reject])[0].error, None);
        partition.mark_persisted();
        let mut dead = DeadLetters::default();
        dead.add(partition.take_archiving(), rt.now());
        let l = Loaded {
            group: 1,
            term: 1,
            generation: u64::from(p),
            partition,
            start_unwritten: false,
            unwritten: false,
            written: 0,
            writing: None,
            waiting: Vec::new(),
            members: BTreeSet::new(),
            check: None,
            background: None,
            asked_at: rt.now(),
            idle: None,
            dead,
            giving_up: 0,
        };
        shares.slots.insert(key(p), Slot::Ready(Box::new(l)));
    }
    shares
}

fn loaded(shares: &mut SharePartitions, p: u32) -> &mut Loaded {
    match shares.slots.get_mut(&key(p)) {
        Some(Slot::Ready(l)) => l,
        other => panic!("{other:?}"),
    }
}

fn due(shares: &SharePartitions, now: Instant) -> Vec<u32> {
    shares.due_letters(now).into_iter().map(|k| k.3).collect()
}

/// Sends the due letters of partition `p` to `dlq.x`, which has `partitions` partitions.
fn send(shares: &mut SharePartitions, p: u32, partitions: u32, now: Instant) -> u64 {
    shares.letters_on_their_way(&key(p), "dlq.x", partitions, now).unwrap()
}

fn retry() -> LetterOutcome {
    LetterOutcome::Retry("no leader".into())
}

fn start(shares: &mut SharePartitions, p: u32) -> i64 {
    loaded(shares, p).partition.settled().start_offset
}

#[test]
fn the_partitions_take_turns_with_their_dead_letters() {
    Sim::new(1).run(|rt| async move {
        let mut shares = with_letters(&rt, 5);
        let now = rt.now();
        assert_eq!(due(&shares, now), [0, 1, 2, 3, 4]);
        assert_eq!(due(&shares, now), [0, 1, 2, 3, 4], "looking serves none");
        // One on its way is not due, and one being compared with the coordinator's state waits.
        send(&mut shares, 1, 5, now);
        loaded(&mut shares, 2).check = Some(9);
        assert_eq!(due(&shares, now), [3, 4, 0]);
    });
}

#[test]
fn a_topic_or_a_tenant_leaves_places_for_the_others() {
    Sim::new(6).run(|rt| async move {
        let mut shares = with_letters(&rt, 20);
        let now = rt.now();
        let ready = |shares: &SharePartitions, p| shares.due_runs(&key(p), now).is_some();
        // One write at a time to a partition of a topic.
        send(&mut shares, 0, 10, now);
        assert!(!ready(&shares, 10) && ready(&shares, 1));
        // Four of a tenant.
        for p in 1..4 {
            assert!(ready(&shares, p));
            send(&mut shares, p, 10, now);
        }
        assert!(!ready(&shares, 4));
        // Another tenant has room, until the node has none.
        let acme = |p| ("acme".to_string(), "g".to_string(), 7, p);
        let Some(slot) = shares.slots.remove(&key(19)) else { panic!() };
        shares.slots.insert(acme(19), slot);
        assert!(shares.due_runs(&acme(19), now).is_some());
        for t in 0..12u64 {
            let sent = LettersSent {
                key: (format!("t{t}"), "g".into(), 7, 0),
                generation: 0,
                topic: "dlq.x".into(),
                partitions: 1,
                at: now,
                runs: Vec::new(),
            };
            shares.letters_sent.insert(1_000 + t, sent);
        }
        assert!(shares.due_runs(&acme(19), now).is_none());
    });
}

#[test]
fn an_answer_for_an_earlier_load_frees_its_place_and_changes_nothing() {
    Sim::new(2).run(|rt| async move {
        let mut shares = with_letters(&rt, 1);
        let now = rt.now();
        let write = send(&mut shares, 0, 1, now);
        loaded(&mut shares, 0).generation = 8;
        shares.letters_answered(write, &LetterOutcome::Written(4), now);
        assert!(shares.letters_sent.is_empty());
        let l = loaded(&mut shares, 0);
        assert!(l.dead.sent && !l.dead.is_empty() && !l.partition.dirty());
        // The same for a partition dropped meanwhile.
        let write = send(&mut shares, 0, 1, now);
        shares.drop_slot(&key(0), ErrorCode::NOT_LEADER);
        shares.letters_answered(write, &LetterOutcome::Written(4), now);
        assert!(shares.letters_sent.is_empty(), "its place is free again");
        assert!(shares.jobs.is_empty());
    });
}

#[test]
fn a_write_of_part_of_the_letters_archives_that_part_and_goes_on() {
    Sim::new(3).run(|rt| async move {
        let mut shares = with_letters(&rt, 1);
        let now = rt.now();
        assert!(!loaded(&mut shares, 0).settled(), "not dropped while letters are left");
        let write = send(&mut shares, 0, 1, now);
        shares.letters_answered(write, &LetterOutcome::Written(1), now);
        let l = loaded(&mut shares, 0);
        assert_eq!(l.partition.settled().start_offset, 2);
        assert!(l.writing.is_some(), "the part done is written");
        assert_eq!(shares.due_runs(&key(0), now).unwrap().archives, [archive(2, 4)]);
    });
}

/// The clock may not have moved since the write was sent.
#[test]
fn a_run_that_came_after_the_write_was_sent_is_not_taken_for_written() {
    Sim::new(4).run(|rt| async move {
        let now = rt.now();
        for outcome in [LetterOutcome::Written(4), LetterOutcome::RefusedBatch(4, "too long".into())] {
            let mut shares = with_letters(&rt, 1);
            loaded(&mut shares, 0).dead.ready.clear();
            loaded(&mut shares, 0).dead.add(vec![archive(4, 4)], now);
            let write = send(&mut shares, 0, 1, now);
            loaded(&mut shares, 0).dead.add(vec![archive(0, 0)], now);
            shares.letters_answered(write, &outcome, now);
            assert_eq!(shares.due_runs(&key(0), now).unwrap().archives, [archive(0, 0)]);
            assert_eq!(start(&mut shares, 0), 0);
        }
    });
}

/// A topic that takes nothing costs every partition behind it the same five tries, not five each in turn.
#[test]
fn a_failed_write_counts_for_all_that_were_due_for_the_same_partition_of_the_topic() {
    Sim::new(5).run(|rt| async move {
        let mut shares = with_letters(&rt, 20);
        let mut now = rt.now();
        // Another topic's partition, and another topic: not theirs.
        let mut config = loaded(&mut shares, 2).partition.config().clone();
        config.dlq = Some(DlqConfig { topic: "dlq.y".into(), copy_record: false });
        loaded(&mut shares, 2).partition.set_config(config);
        for tried in 1..=5 {
            assert_eq!(start(&mut shares, 18), 0, "before try {tried}");
            let p = due(&shares, now).into_iter().find(|p| p % 2 == 0 && *p != 2).unwrap();
            let write = send(&mut shares, p, 2, now);
            now = now + Duration::from_secs(5);
            shares.letters_answered(write, &retry(), now);
            now = now + Duration::from_secs(30);
        }
        for p in (0..20).filter(|p| *p != 2) {
            assert_eq!(start(&mut shares, p), if p % 2 == 0 { 5 } else { 0 }, "partition {p}");
        }
        assert_eq!(start(&mut shares, 2), 0, "another topic");
        // A refusal of the batch is no word on the topic.
        let write = send(&mut shares, 1, 2, now);
        shares.letters_answered(write, &LetterOutcome::RefusedBatch(4, "too long".into()), now);
        assert_eq!((start(&mut shares, 1), start(&mut shares, 3)), (5, 0));
        let write = send(&mut shares, 3, 2, now);
        shares.letters_answered(write, &LetterOutcome::Refused("full".into()), now);
        assert!((3..20).filter(|p| p % 2 == 1).all(|p| start(&mut shares, p) == 5));
    });
}

/// Whether something is counted of partition `p`.
fn has_counts(shares: &SharePartitions, p: u32) -> bool {
    shares.counts.contains_key(&key(p))
}

#[test]
fn counts_of_what_is_gone_go_first_and_then_the_least_recently_changed() {
    let one = ShareCounts { archived: 1, ..Default::default() };
    let mut shares = SharePartitions::default();
    let n = MAX_COUNTED as u32;
    for p in 0..n {
        shares.count(&key(p), one);
    }
    // The smallest key changed last, and one that did not change is not touched by it.
    shares.count(&key(0), one);
    shares.count(&key(1), ShareCounts::default());
    let gone = |k: &ShareKey| k.3 == n - 1 || k.3 == n - 2;
    shares.trim_counts(gone);
    assert_eq!(shares.counts.len(), MAX_COUNTED, "nothing goes at the limit");
    shares.count(&key(n), one);
    shares.trim_counts(gone);
    assert_eq!(shares.counts.len(), MAX_COUNTED / 10 * 9);
    assert!(!has_counts(&shares, n - 1) && !has_counts(&shares, n - 2), "deleted, though they changed lately");
    assert!(has_counts(&shares, 0) && has_counts(&shares, n) && has_counts(&shares, n - 3));
    assert!(!has_counts(&shares, 1), "the one that changed longest ago");
    let bytes: usize = shares.counts.keys().map(key_bytes).sum();
    assert_eq!(shares.counted_bytes, bytes);
}

#[test]
fn counts_are_bounded_by_the_bytes_of_their_keys_too() {
    let mut shares = SharePartitions::default();
    let long = |p: u32| ("t".to_string(), "g".repeat(32_767), 7, p);
    for p in 0..200 {
        shares.count(&long(p), ShareCounts { archived: 1, ..Default::default() });
    }
    shares.trim_counts(|_| false);
    assert!(shares.counted_bytes <= MAX_COUNTED_BYTES, "{}", shares.counted_bytes);
    assert_eq!(shares.counted_bytes, shares.counts.len() * 32_768);
    assert!(shares.counts.len() > 100 && shares.counts.contains_key(&long(199)));
}
