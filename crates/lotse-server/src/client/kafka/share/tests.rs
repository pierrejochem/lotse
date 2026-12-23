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
        let settled = Settled { start_offset: 0, state_epoch: 0, batches: Vec::new() };
        let mut partition = SharePartition::new(config.clone(), settled, 1);
        partition.acquire(0, "m1", &[Range { first: 0, last: 4 }], 500, AcquireMode::BatchOptimized);
        let reject = AckBatch { first: 0, last: 4, types: vec![AckType::Reject] };
        assert_eq!(partition.acknowledge(0, "m1", &[reject])[0].error, None);
        partition.mark_persisted();
        let mut dead = DeadLetters::default();
        dead.add(partition.take_archiving());
        let l = Loaded {
            group: 1,
            term: 1,
            generation: u64::from(p),
            partition,
            start_unwritten: false,
            writing: None,
            waiting: Vec::new(),
            members: BTreeSet::new(),
            check: None,
            background: None,
            asked_at: rt.now(),
            idle: None,
            dead,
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

fn due(shares: &mut SharePartitions, room: usize, now: Instant) -> Vec<u32> {
    shares.due_letters(room, now).into_iter().map(|d| d.key.3).collect()
}

#[test]
fn the_partitions_take_turns_with_their_dead_letters() {
    Sim::new(1).run(|rt| async move {
        let mut shares = with_letters(&rt, 5);
        let now = rt.now();
        assert_eq!(due(&mut shares, 2, now), [0, 1]);
        assert_eq!(due(&mut shares, 2, now), [2, 3]);
        assert_eq!(due(&mut shares, 2, now), [4, 0]);
        assert_eq!(due(&mut shares, 0, now), [] as [u32; 0]);
        assert_eq!(due(&mut shares, 9, now), [1, 2, 3, 4, 0]);
        // One on its way is not due, and one being compared with the coordinator's state waits.
        shares.letters_on_their_way(&key(1));
        loaded(&mut shares, 2).check = Some(9);
        assert_eq!(due(&mut shares, 9, now), [3, 4, 0]);
        assert_eq!(shares.letters_sent(), 1);
    });
}

#[test]
fn an_answer_for_an_earlier_load_frees_its_place_and_changes_nothing() {
    Sim::new(2).run(|rt| async move {
        let mut shares = with_letters(&rt, 1);
        let now = rt.now();
        shares.letters_on_their_way(&key(0));
        loaded(&mut shares, 0).generation = 8;
        shares.letters_answered(&key(0), 0, LetterOutcome::Written(4), now);
        assert_eq!(shares.letters_sent(), 0);
        let l = loaded(&mut shares, 0);
        assert!(l.dead.sent && !l.dead.is_empty() && !l.partition.dirty());
        // The same for a partition dropped meanwhile.
        shares.letters_on_their_way(&key(0));
        shares.drop_slot(&key(0), ErrorCode::NOT_LEADER);
        shares.letters_answered(&key(0), 8, LetterOutcome::Written(4), now);
        assert_eq!(shares.letters_sent(), 0, "its place is free again");
        assert!(shares.jobs.is_empty());
    });
}

#[test]
fn a_write_of_part_of_the_letters_archives_that_part_and_goes_on() {
    Sim::new(3).run(|rt| async move {
        let mut shares = with_letters(&rt, 1);
        let now = rt.now();
        assert!(!loaded(&mut shares, 0).settled(), "not dropped while letters are left");
        shares.letters_on_their_way(&key(0));
        shares.letters_answered(&key(0), 0, LetterOutcome::Written(1), now);
        let l = loaded(&mut shares, 0);
        assert_eq!(l.partition.settled().start_offset, 2);
        assert_eq!(l.dead.ready, [archive(2, 4)]);
        assert!(l.writing.is_some(), "the part done is written");
        assert_eq!(shares.due_letters(9, now)[0].archive, archive(2, 4));
    });
}

#[test]
fn adjacent_letters_go_together_but_never_into_a_write_on_its_way() {
    let mut dead = DeadLetters::default();
    dead.add(vec![archive(0, 1), archive(2, 2), archive(4, 5)]);
    assert_eq!(dead.ready, [archive(0, 2), archive(4, 5)]);
    let limit = Archive { cause: ArchiveCause::DeliveryLimit, ..archive(6, 6) };
    dead.add(vec![limit]);
    dead.add(vec![Archive { delivery_count: 2, ..archive(7, 7) }]);
    assert_eq!(dead.ready.len(), 4, "another cause, another count");
    let mut dead = DeadLetters { sent: true, ..DeadLetters::default() };
    dead.add(vec![archive(0, 1), archive(2, 2), archive(3, 3)]);
    assert_eq!(dead.ready, [archive(0, 1), archive(2, 3)]);
}
