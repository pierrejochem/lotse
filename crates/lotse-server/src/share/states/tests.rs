use bytes::BytesMut;

use super::super::record::ShareRecord;
use super::super::{BatchState, Settled, StateBatch};
use super::{Held, ShareStates};

fn settled(state_epoch: i32, start: i64) -> Settled {
    Settled {
        start_offset: start,
        state_epoch,
        // Later writes of these tests start further on.
        write: start.unsigned_abs(),
        batches: vec![StateBatch { first: start, last: start + 4, delivery_count: 1, state: BatchState::Acknowledged }],
    }
}

fn write(group: &str, resource: u64, partition: u32, leader_epoch: i32, settled: Settled) -> ShareRecord {
    ShareRecord::Write { group: group.into(), resource, partition, leader_epoch, settled }
}

#[test]
fn a_write_sets_the_state_and_a_newer_one_replaces_it() {
    let mut s = ShareStates::default();
    assert!(s.get("g", 7, 0).is_none());
    s.apply(write("g", 7, 0, 3, settled(1, 0)));
    assert_eq!(s.get("g", 7, 0), Some(&Held { leader_epoch: 3, settled: settled(1, 0) }));
    s.apply(write("g", 7, 0, 3, settled(1, 5)));
    assert_eq!(s.get("g", 7, 0).unwrap().settled.start_offset, 5, "the same epochs write again");
    s.apply(write("g", 7, 0, 4, settled(1, 9)));
    assert_eq!(s.get("g", 7, 0), Some(&Held { leader_epoch: 4, settled: settled(1, 9) }), "a new leader");
    assert!(s.get("g", 7, 1).is_none() && s.get("h", 7, 0).is_none());
}

#[test]
fn a_stale_leader_epoch_or_state_epoch_changes_nothing() {
    let mut s = ShareStates::default();
    s.apply(write("g", 7, 0, 3, settled(2, 10)));
    let held = s.clone();
    s.apply(write("g", 7, 0, 2, settled(2, 20)));
    assert_eq!(s, held, "a deposed leader's late write");
    s.apply(write("g", 7, 0, 2, settled(9, 20)));
    assert_eq!(s, held, "a lower leader epoch, whatever its state epoch");
    s.apply(write("g", 7, 0, 3, settled(1, 20)));
    assert_eq!(s, held, "written before the state was reset");
    s.apply(write("g", 7, 0, 9, settled(1, 20)));
    assert_eq!(s, held, "a lower state epoch, whatever its leader epoch");
}

/// A write sent again after a lost answer may arrive twice, the second time after the writes that followed it.
#[test]
fn a_late_copy_of_an_earlier_write_does_not_take_the_state_back() {
    let mut s = ShareStates::default();
    s.apply(write("g", 7, 0, 3, settled(1, 5)));
    s.apply(write("g", 7, 0, 3, settled(1, 9)));
    let held = s.clone();
    s.apply(write("g", 7, 0, 3, settled(1, 5)));
    assert_eq!(s, held, "the copy");
    s.apply(write("g", 7, 0, 3, settled(1, 10)));
    assert_eq!(s.get("g", 7, 0).unwrap().settled.start_offset, 10, "the next one");
    // Numbers start over with a new leader epoch or state epoch.
    s.apply(write("g", 7, 0, 3, Settled { write: 1, ..settled(2, 11) }));
    s.apply(write("g", 7, 0, 4, Settled { write: 0, ..settled(2, 12) }));
    assert_eq!(s.get("g", 7, 0).unwrap().settled.start_offset, 12);
    assert!(!s.outdates("g", 7, 0, 4, 2), "whoever holds the state at these epochs, whatever it wrote");
}

#[test]
fn deletes_drop_a_group_a_resource_or_a_group_on_a_resource() {
    let mut s = ShareStates::default();
    for (g, r, p) in [("g", 7, 0), ("g", 7, 1), ("g", 8, 0), ("h", 7, 0), ("h", 8, 0)] {
        s.apply(write(g, r, p, 1, settled(0, 0)));
    }
    let mut one = s.clone();
    one.apply(ShareRecord::Delete { group: "g".into(), resource: Some(7) });
    assert!(one.get("g", 7, 0).is_none() && one.get("g", 7, 1).is_none());
    assert!(one.get("g", 8, 0).is_some() && one.get("h", 7, 0).is_some());
    let mut group = s.clone();
    group.apply(ShareRecord::Delete { group: "g".into(), resource: None });
    assert_eq!(group.keys().collect::<Vec<_>>(), ["h", "h"]);
    let mut dropped = s.clone();
    dropped.drop_group("g");
    assert_eq!(dropped, group);
    s.drop_resource(7);
    assert!(s.get("g", 8, 0).is_some() && s.get("h", 8, 0).is_some());
    assert!(s.get("g", 7, 0).is_none() && s.get("g", 7, 1).is_none() && s.get("h", 7, 0).is_none());
}

#[test]
fn states_round_trip_and_damaged_bytes_are_errors() {
    let mut s = ShareStates::default();
    s.apply(write("g", 7, 0, 3, settled(2, 10)));
    s.apply(write("\x009\0acme\0g", 7, 1, 1, Settled { start_offset: -1, state_epoch: 0, write: 0, batches: vec![] }));
    let mut b = BytesMut::new();
    s.encode(&mut b);
    let mut r = &b[..];
    assert_eq!(ShareStates::decode(&mut r).unwrap(), s);
    assert!(r.is_empty());
    for cut in 0..b.len() {
        assert!(ShareStates::decode(&mut &b[..cut]).is_err(), "cut at {cut}");
    }
    // A count far past the bytes, and a state named twice.
    let mut huge = b.to_vec();
    huge[..4].copy_from_slice(&u32::MAX.to_le_bytes());
    assert!(ShareStates::decode(&mut &huge[..]).is_err());
    let mut one = ShareStates::default();
    one.apply(write("g", 7, 0, 3, settled(2, 10)));
    let mut b = BytesMut::new();
    one.encode(&mut b);
    // Without the count before it and the floor after it.
    let body = b[4..b.len() - 4].to_vec();
    let mut twice = 2u32.to_le_bytes().to_vec();
    twice.extend_from_slice(&body);
    twice.extend_from_slice(&body);
    twice.extend_from_slice(&0i32.to_le_bytes());
    assert_eq!(ShareStates::decode(&mut &twice[..]), Err("a share state is named twice".into()));
}

#[test]
fn a_write_of_a_state_deleted_since_is_ignored() {
    // Its writer still holds what was deleted, at the epochs it had: written again, it would bring the state back.
    let deletes = [
        ShareRecord::Delete { group: "g".into(), resource: None },
        ShareRecord::Delete { group: "g".into(), resource: Some(7) },
    ];
    for delete in deletes {
        let mut s = ShareStates::default();
        s.apply(write("g", 7, 0, 3, settled(4, 10)));
        s.apply(delete);
        s.apply(write("g", 7, 0, 3, settled(4, 12)));
        s.apply(write("g", 7, 0, 9, settled(4, 12)));
        assert!(s.get("g", 7, 0).is_none());
    }
    let mut s = ShareStates::default();
    s.apply(write("g", 7, 0, 3, settled(4, 10)));
    s.drop_group("g");
    s.apply(write("g", 7, 0, 3, settled(4, 12)));
    assert!(s.get("g", 7, 0).is_none(), "nor after the tenant's Forget");
}

#[test]
fn a_state_made_after_a_deletion_fences_who_still_holds_the_deleted_one() {
    let mut s = ShareStates::default();
    s.apply(write("g", 7, 0, 3, settled(4, 10)));
    s.apply(ShareRecord::Delete { group: "g".into(), resource: Some(7) });
    assert_eq!(s.floor(), 5);
    s.apply(ShareRecord::Alter { group: "g".into(), starts: vec![(7, 0, 50)] });
    let altered = s.get("g", 7, 0).unwrap().clone();
    assert_eq!((altered.leader_epoch, altered.settled.state_epoch, altered.settled.start_offset), (0, 5, 50));
    s.apply(write("g", 7, 0, 3, settled(4, 12)));
    assert_eq!(s.get("g", 7, 0), Some(&altered), "the leader of the deleted state, still in its term");
    // A leader that claimed the new state writes.
    s.apply(write("g", 7, 0, 3, settled(5, 52)));
    assert_eq!(s.get("g", 7, 0).unwrap().settled.start_offset, 52);
}

#[test]
fn an_alter_starts_a_state_anew_above_the_epoch_held() {
    let mut s = ShareStates::default();
    s.apply(write("g", 7, 0, 3, settled(4, 10)));
    s.apply(ShareRecord::Alter { group: "g".into(), starts: vec![(7, 0, 2), (7, 1, 9), (7, 0, 3)] });
    let held = s.get("g", 7, 0).unwrap();
    assert_eq!((held.settled.start_offset, held.settled.batches.len()), (3, 0), "the last one named holds");
    assert!(held.settled.state_epoch > 4);
    assert_eq!(s.get("g", 7, 1).unwrap().settled.start_offset, 9);
    let before = s.clone();
    s.apply(write("g", 7, 0, 3, settled(4, 12)));
    assert_eq!(s, before, "a write from before the alter");
}

#[test]
fn gone_streams_leave_no_state_in_any_group() {
    let mut s = ShareStates::default();
    for (g, r) in [("g", 7), ("g", 8), ("h", 7), ("h", 9)] {
        s.apply(write(g, r, 0, 1, settled(2, 0)));
    }
    assert_eq!(s.resources(), [7, 8, 9].into());
    s.apply(ShareRecord::Gone { resources: vec![7, 9] });
    assert_eq!((s.resources(), s.keys().collect::<Vec<_>>()), ([8].into(), vec!["g"]));
    assert_eq!(s.floor(), 3);
    // The floor alone is kept in a snapshot: a write from before it stays fenced after a restart.
    s.apply(ShareRecord::Delete { group: "g".into(), resource: None });
    assert!(!s.is_empty());
    let mut b = BytesMut::new();
    s.encode(&mut b);
    let mut back = ShareStates::decode(&mut &b[..]).unwrap();
    assert_eq!(back, s);
    back.apply(write("h", 7, 0, 9, settled(2, 0)));
    assert!(back.get("h", 7, 0).is_none());
}

#[test]
fn what_is_done_past_the_start_is_counted() {
    let b = |first, last, state| StateBatch { first, last, delivery_count: 1, state };
    let batches = vec![
        b(8, 11, BatchState::Acknowledged),
        b(12, 12, BatchState::Available),
        b(13, 14, BatchState::Archived),
        b(15, 15, BatchState::Archiving),
    ];
    let held = |start_offset, batches| Held {
        leader_epoch: 1,
        settled: Settled { start_offset, state_epoch: 0, write: 0, batches },
    };
    assert_eq!(held(10, batches).delivery_complete(), Some(4), "10, 11, 13 and 14");
    assert_eq!(held(-1, vec![]).delivery_complete(), None);
}

#[test]
fn an_init_adds_the_partitions_missing_and_keeps_what_is_held() {
    let init = |partitions| ShareRecord::Init { group: "g".into(), resource: 7, partitions };
    let start = |s: &ShareStates, p| s.get("g", 7, p).map(|h| h.settled.start_offset);
    let mut s = ShareStates::default();
    // Another stream and another group do not make this one known.
    s.apply(write("g", 8, 0, 1, settled(0, 5)));
    s.apply(write("h", 7, 0, 1, settled(0, 5)));
    s.apply(init(2));
    assert_eq!((start(&s, 0), start(&s, 1), start(&s, 2)), (Some(-1), Some(-1), None), "new to the group");
    s.apply(write("g", 7, 0, 3, settled(0, 40)));
    s.apply(init(2));
    assert_eq!((start(&s, 0), start(&s, 1)), (Some(40), Some(-1)), "what is held stays");
    s.apply(init(3));
    assert_eq!((start(&s, 1), start(&s, 2)), (Some(-1), Some(0)), "added since: from the first record");
    assert_eq!((s.first_start("g", 7), s.first_start("g", 9), s.first_start("x", 7)), (0, -1, -1));
    // Its offsets deleted, the stream is new again, above the epochs of what was deleted.
    s.apply(ShareRecord::Delete { group: "g".into(), resource: Some(7) });
    s.apply(init(1));
    let held = s.get("g", 7, 0).unwrap();
    assert_eq!((held.settled.start_offset, held.settled.state_epoch), (-1, s.floor()));
    s.apply(ShareRecord::Init { group: "none".into(), resource: 7, partitions: 0 });
    assert_eq!(s.of_group("none").count(), 0);
}

#[test]
fn a_claim_raises_the_leader_epoch_of_what_is_held_when_it_applies() {
    let claim = |leader_epoch, state_epoch| ShareRecord::Claim {
        group: "g".into(),
        resource: 7,
        partition: 0,
        leader_epoch,
        state_epoch,
    };
    let mut s = ShareStates::default();
    s.apply(claim(2, 0));
    let new = Settled { start_offset: -1, state_epoch: 0, write: 0, batches: vec![] };
    assert_eq!(s.get("g", 7, 0), Some(&Held { leader_epoch: 2, settled: new }), "made where none is held");
    s.apply(write("g", 7, 0, 2, settled(3, 40)));
    // Whatever state epoch it was made from.
    s.apply(claim(5, 0));
    assert_eq!(s.get("g", 7, 0), Some(&Held { leader_epoch: 5, settled: settled(3, 40) }), "the state stays");
    for leader_epoch in [4, 5] {
        s.apply(claim(leader_epoch, 3));
        assert_eq!(s.get("g", 7, 0), Some(&Held { leader_epoch: 5, settled: settled(3, 40) }), "never lowered");
    }
    // A partition added to a stream the group knows starts at its first record.
    s.apply(ShareRecord::Claim { group: "g".into(), resource: 7, partition: 1, leader_epoch: 1, state_epoch: 0 });
    assert_eq!(s.get("g", 7, 1).unwrap().settled.start_offset, 0);
    // Deleted since it was made: nothing comes back until a claim made after.
    s.apply(ShareRecord::Delete { group: "g".into(), resource: None });
    let deleted = s.clone();
    s.apply(claim(6, 3));
    assert_eq!(s, deleted);
    s.apply(claim(6, s.floor()));
    let held = s.get("g", 7, 0).unwrap();
    assert_eq!((held.leader_epoch, held.settled.state_epoch, held.settled.start_offset), (6, 4, -1));
}
