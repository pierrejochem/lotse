use bytes::BytesMut;

use super::super::record::ShareRecord;
use super::super::{BatchState, Settled, StateBatch};
use super::{Held, ShareStates};

fn settled(state_epoch: i32, start: i64) -> Settled {
    Settled {
        start_offset: start,
        state_epoch,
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
    s.apply(write("\x009\0acme\0g", 7, 1, 1, Settled { start_offset: -1, state_epoch: 0, batches: vec![] }));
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
    let body = b[4..].to_vec();
    let mut twice = 2u32.to_le_bytes().to_vec();
    twice.extend_from_slice(&body);
    twice.extend_from_slice(&body);
    assert!(ShareStates::decode(&mut &twice[..]).is_err());
}
