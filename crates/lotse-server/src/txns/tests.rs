use bytes::BytesMut;
use lotse_record::{Batch, BatchBuilder, BatchOptions, ControlType};

use super::*;

/// One transactional record from producer `id` at `epoch`.
fn data(id: u64, epoch: u16) -> Batch {
    let mut b = BatchBuilder::new(BatchOptions::default());
    b.push(0, None, Some(b"v"), &[]);
    let mut raw = BytesMut::from(&b.finish().unwrap()[..]);
    lotse_record::set_producer(&mut raw, id, epoch, 0).unwrap();
    lotse_record::set_transactional(&mut raw, true).unwrap();
    Batch::parse(&raw.freeze()).unwrap().0
}

fn marker(id: u64, epoch: u16, commit: bool, coordinator_epoch: u32) -> Batch {
    decided(id, epoch, commit, coordinator_epoch, None)
}

/// A marker of marker record version 1 when `decision` is set (ADR 0155).
fn decided(id: u64, epoch: u16, commit: bool, coordinator_epoch: u32, decision: Option<u64>) -> Batch {
    let ty = if commit { ControlType::Commit } else { ControlType::Abort };
    Batch::parse(&lotse_record::control_batch(id, epoch, ty, coordinator_epoch, decision, 0).unwrap()).unwrap().0
}

fn apply(s: &mut TxnState, at: u64, b: &Batch) {
    s.appended(at, b);
    s.applied(at, at, b);
}

#[test]
fn an_open_transaction_holds_the_last_stable_offset_back() {
    let mut s = TxnState::default();
    assert_eq!(s.last_stable_offset(10), 10, "nothing open: everything applied is stable");
    apply(&mut s, 11, &data(7, 0));
    apply(&mut s, 12, &data(8, 0));
    assert_eq!(s.last_stable_offset(12), 10, "offset 10 (index 11) opens producer 7's transaction");
    apply(&mut s, 13, &marker(7, 1, true, 1));
    assert_eq!(s.last_stable_offset(13), 11, "only producer 8 is open now");
    apply(&mut s, 14, &marker(8, 1, false, 1));
    assert_eq!(s.last_stable_offset(14), 14);
    assert_eq!(s.aborted_between(0, 20), vec![(8, 11)], "producer 8's data from offset 11 is aborted");
    assert!(s.aborted_between(14, 20).is_empty(), "nothing aborted after the marker");
}

#[test]
fn a_late_marker_cannot_close_the_next_transaction() {
    let mut s = TxnState::default();
    apply(&mut s, 1, &data(7, 0));
    assert_eq!(s.check_marker(7, 1, 1, None), MarkerCheck::Append);
    apply(&mut s, 2, &marker(7, 1, true, 1));
    // The next transaction runs at the epoch of the last marker.
    apply(&mut s, 3, &data(7, 1));
    assert_eq!(s.check_marker(7, 1, 1, None), MarkerCheck::Done, "a retry of the old marker");
    apply(&mut s, 4, &marker(7, 1, false, 1)); // were it in the log anyway
    assert_eq!(s.last_stable_offset(4), 2, "the transaction from index 3 is still open");
    assert_eq!(s.check_marker(7, 2, 1, None), MarkerCheck::Append);
    assert_eq!(
        s.check_marker(9, 0, 1, None),
        MarkerCheck::Append,
        "a partition without data gets the epoch, to fence zombies"
    );
}

#[test]
fn markers_from_an_older_coordinator_are_refused() {
    let mut s = TxnState::default();
    apply(&mut s, 1, &data(7, 0));
    apply(&mut s, 2, &marker(7, 1, true, 5));
    apply(&mut s, 3, &data(7, 1));
    assert_eq!(s.check_marker(7, 2, 4, None), MarkerCheck::StaleCoordinator);
    apply(&mut s, 4, &marker(7, 2, false, 4));
    assert_eq!(s.last_stable_offset(4), 2, "a stale marker changes nothing, in any replica");
}

#[test]
fn the_tail_counts_for_checks_and_is_cut_with_the_log() {
    let mut s = TxnState::default();
    s.appended(1, &data(7, 0));
    assert!(s.has_open(7));
    s.appended(2, &marker(7, 1, true, 1));
    assert!(!s.has_open(7));
    assert_eq!(
        s.check_marker(7, 1, 1, None),
        MarkerCheck::Covered,
        "the marker in flight closes it, once it commits: it may yet be cut"
    );
    s.truncated(2);
    assert_eq!(s.check_marker(7, 1, 1, None), MarkerCheck::Append, "truncated: the marker is needed again");
    s.truncated(1);
    assert!(!s.has_open(7));
}

#[test]
fn the_applied_state_round_trips_and_damage_is_refused() {
    let mut s = TxnState::default();
    apply(&mut s, 1, &data(7, 0));
    apply(&mut s, 2, &data(8, 3));
    apply(&mut s, 3, &marker(8, 4, false, 2));
    let bytes = s.encode();
    let mut back = TxnState::default();
    back.restore(&bytes).unwrap();
    assert_eq!(back.encode(), bytes);
    assert_eq!(back.last_stable_offset(3), 0);
    assert_eq!(back.aborted_between(0, 3), vec![(8, 1)]);
    for cut in 0..bytes.len() {
        assert!(TxnState::default().restore(&bytes[..cut]).is_err(), "cut at {cut}");
    }
}

/// A queue's transactional ack from producer `id` at `epoch`.
fn ack(id: u64, epoch: u16) -> Batch {
    let mut raw = BytesMut::from(&lotse_record::ack_batch(&[(0, 1)]).unwrap()[..]);
    lotse_record::set_producer(&mut raw, id, epoch, -1).unwrap();
    lotse_record::set_transactional(&mut raw, true).unwrap();
    Batch::parse(&raw.freeze()).unwrap().0
}

#[test]
fn acks_open_a_transaction_without_holding_the_last_stable_offset_back() {
    let mut s = TxnState::default();
    apply(&mut s, 5, &ack(7, 0));
    assert!(s.has_open(7), "the marker must find it open");
    assert_eq!(s.last_stable_offset(5), 5, "acks hide nothing from readers");
    apply(&mut s, 6, &data(7, 0));
    assert_eq!(s.last_stable_offset(6), 5, "its first data does hold it back");
    apply(&mut s, 7, &marker(7, 1, false, 1));
    assert_eq!(s.aborted_between(0, 10), vec![(7, 5)], "the aborted range starts at the data");
    apply(&mut s, 8, &ack(8, 0));
    apply(&mut s, 9, &marker(8, 1, false, 1));
    assert_eq!(s.aborted_between(8, 10), vec![], "acks only: no aborted range");
    assert_eq!(s.newer_epoch(8, 0), Some(1), "an ack at the old epoch is fenced");
    assert_eq!(s.newer_epoch(8, 1), None);
    // Kept in a snapshot.
    apply(&mut s, 10, &ack(9, 3));
    let mut back = TxnState::default();
    back.restore(&s.encode()).unwrap();
    assert!(back.has_open(9));
    assert_eq!(back.last_stable_offset(10), 10);
}

/// Aborted transactions whose marker lies below the log start are forgotten
/// (ADR 0094); one whose data reaches the log start stays, so a fetch from
/// there still skips it.
#[test]
fn aborted_transactions_below_the_log_start_are_forgotten_and_no_others() {
    let mut s = TxnState::default();
    // Producer 1: data at offsets 0..2, aborted at offset 2.
    apply(&mut s, 1, &data(1, 0));
    apply(&mut s, 2, &data(1, 0));
    apply(&mut s, 3, &marker(1, 1, false, 1));
    // Producer 2: data at offsets 3 and 6, aborted at offset 7; it spans the cut.
    apply(&mut s, 4, &data(2, 0));
    apply(&mut s, 7, &data(2, 0));
    apply(&mut s, 8, &marker(2, 1, false, 1));
    // Producer 3: data at offset 8, aborted at offset 9, after the cut.
    apply(&mut s, 9, &data(3, 0));
    apply(&mut s, 10, &marker(3, 1, false, 1));
    let before_cut: Vec<_> = s.aborted_between(5, 20);
    s.forget_aborted_before(5);
    assert_eq!(s.aborted_between(0, 20), before_cut, "only what a fetch from offset 5 cannot meet is gone");
    assert_eq!(s.aborted_between(0, 20), vec![(2, 3), (3, 8)]);
    assert!(s.aborted_at(2, 6), "producer 2's data at offset 6 is still aborted");
    assert!(!s.aborted_at(1, 1), "producer 1's range is forgotten");
    let mut restored = TxnState::default();
    restored.restore(&s.encode()).unwrap();
    assert_eq!(restored.aborted_between(0, 20), vec![(2, 3), (3, 8)], "and snapshots say the same");
}

/// Version 1 of Kafka's transactions keeps the epoch (ADR 0155): a marker of
/// the same epoch closes the open transaction when its decision is newer
/// than the last one applied for the producer.
#[test]
fn a_same_epoch_marker_with_a_new_decision_closes_the_open_transaction() {
    let mut s = TxnState::default();
    apply(&mut s, 1, &data(7, 5));
    assert_eq!(s.check_marker(7, 5, 1, Some(1)), MarkerCheck::Append);
    apply(&mut s, 2, &decided(7, 5, false, 1, Some(1)));
    assert!(!s.has_open(7));
    assert_eq!(s.last_stable_offset(2), 2);
    assert_eq!(s.aborted_between(0, 5), vec![(7, 0)], "an abort of the same epoch is an aborted range");
    assert_eq!(s.newer_epoch(7, 5), None, "the producer goes on at its epoch");
}

/// ADR 0029's rule stays for markers without a decision.
#[test]
fn a_same_epoch_marker_without_a_decision_closes_nothing() {
    let mut s = TxnState::default();
    apply(&mut s, 1, &data(7, 5));
    assert_eq!(s.check_marker(7, 5, 1, None), MarkerCheck::Done);
    apply(&mut s, 2, &marker(7, 5, true, 1));
    assert!(s.has_open(7));
    assert_eq!(s.last_stable_offset(2), 0);
}

/// Review Focus 1: the marker of decision 1 arrives again after the next
/// transaction, at the same epoch, has data here.
#[test]
fn a_same_epoch_marker_delivered_twice_does_not_close_the_next_transaction() {
    let mut s = TxnState::default();
    apply(&mut s, 1, &data(7, 5)); // transaction N
    apply(&mut s, 2, &decided(7, 5, true, 1, Some(1)));
    apply(&mut s, 3, &data(7, 5)); // transaction N+1, from offset 2
    assert_eq!(s.check_marker(7, 5, 1, Some(1)), MarkerCheck::Done, "a copy of decision 1");
    apply(&mut s, 4, &decided(7, 5, false, 1, Some(1))); // were it in the log anyway
    assert!(s.has_open(7), "transaction N+1 is still open");
    assert_eq!(s.last_stable_offset(4), 2, "and holds the last stable offset at its first offset");
    assert!(s.aborted_between(0, 10).is_empty(), "nothing was aborted");
    assert_eq!(s.check_marker(7, 5, 1, Some(2)), MarkerCheck::Append, "decision 2 closes it");
    apply(&mut s, 5, &decided(7, 5, true, 1, Some(2)));
    assert_eq!(s.last_stable_offset(5), 5);
}

/// A partition added to a transaction but not written to still records the
/// decision, so a copy that arrives after the next transaction's data finds
/// it recorded.
#[test]
fn a_decision_marker_with_nothing_open_is_appended_once() {
    let mut s = TxnState::default();
    apply(&mut s, 1, &data(7, 5));
    apply(&mut s, 2, &decided(7, 5, true, 1, Some(1)));
    assert!(!s.has_open(7));
    assert_eq!(s.check_marker(7, 5, 1, Some(2)), MarkerCheck::Append, "decision 2 is new here");
    apply(&mut s, 3, &decided(7, 5, true, 1, Some(2)));
    assert_eq!(s.check_marker(7, 5, 1, Some(2)), MarkerCheck::Done, "and recorded");
    apply(&mut s, 4, &data(7, 5));
    assert_eq!(s.check_marker(7, 5, 1, Some(2)), MarkerCheck::Done);
    apply(&mut s, 5, &decided(7, 5, true, 1, Some(2)));
    assert!(s.has_open(7), "a copy of decision 2 leaves the next transaction open");
    assert_eq!(s.last_stable_offset(5), 3);
}

#[test]
fn an_older_epoch_marker_with_a_decision_is_done() {
    let mut s = TxnState::default();
    apply(&mut s, 1, &data(7, 6));
    assert_eq!(s.check_marker(7, 5, 1, Some(9)), MarkerCheck::Done);
    apply(&mut s, 2, &decided(7, 5, true, 1, Some(9)));
    assert!(s.has_open(7), "an older epoch closes nothing, whatever its decision");
    assert_eq!(s.check_marker(7, 6, 1, Some(1)), MarkerCheck::Append, "and records no decision");
}

#[test]
fn the_decisions_section_round_trips_and_is_absent_without_decisions() {
    let mut s = TxnState::default();
    apply(&mut s, 1, &data(7, 0));
    apply(&mut s, 2, &data(8, 3));
    apply(&mut s, 3, &marker(8, 4, false, 2));
    // open (7), epochs (7, 8), coordinator epochs (8), aborted (8): the
    // layout of before, with no section after it.
    let plain = s.encode();
    assert_eq!(plain.len(), 4 + 18 + 4 + 2 * 10 + 4 + 12 + 4 + 24);
    apply(&mut s, 4, &data(9, 5));
    apply(&mut s, 5, &decided(9, 5, true, 1, Some(3)));
    apply(&mut s, 6, &data(9, 5));
    let bytes = s.encode();
    let mut back = TxnState::default();
    back.restore(&bytes).unwrap();
    assert_eq!(back.encode(), bytes);
    assert_eq!(back.decisions, BTreeMap::from([(9, 3)]));
    assert_eq!(back.check_marker(9, 5, 1, Some(3)), MarkerCheck::Done, "a copy is still known after a snapshot");
    assert_eq!(back.check_marker(9, 5, 1, Some(4)), MarkerCheck::Append);
    let without = bytes.len() - (4 + 16);
    for cut in 0..bytes.len() {
        let mut t = TxnState::default();
        if cut == without {
            // A state written without the section: no decisions.
            t.restore(&bytes[..cut]).unwrap();
            assert!(t.decisions.is_empty());
        } else {
            assert!(t.restore(&bytes[..cut]).is_err(), "cut at {cut}");
        }
    }
}

/// A follower replaying the log, a leader that appended first, and a
/// replica restored from a snapshot midway end in the same state.
#[test]
fn replay_from_the_log_gives_the_same_decisions_as_applying() {
    let log = [
        data(7, 5),
        decided(7, 5, true, 1, Some(1)),
        data(7, 5),
        decided(7, 5, false, 1, Some(1)),
        decided(7, 5, false, 2, Some(2)),
        data(8, 0),
        decided(8, 1, true, 2, None),
        decided(7, 5, true, 2, Some(3)),
        data(7, 5),
        decided(7, 5, true, 2, Some(2)),
    ];
    let mut leader = TxnState::default();
    for (i, b) in log.iter().enumerate() {
        leader.appended(i as u64 + 1, b);
    }
    // The tail alone already says what applying will.
    let tail: Vec<_> = [7, 8].iter().map(|p| (leader.has_open(*p), leader.newer_epoch(*p, 0))).collect();
    let mut follower = TxnState::default();
    let mut restored = TxnState::default();
    for (i, b) in log.iter().enumerate() {
        let at = i as u64 + 1;
        leader.applied(at, at, b);
        follower.applied(at, at, b);
        restored.applied(at, at, b);
        if at == 5 {
            let snapshot = restored.encode();
            restored = TxnState::default();
            restored.restore(&snapshot).unwrap();
        }
    }
    assert_eq!(leader.encode(), follower.encode());
    assert_eq!(leader.encode(), restored.encode());
    assert_eq!(leader.decisions, BTreeMap::from([(7, 3)]));
    assert!(leader.has_open(7), "the copy of decision 2 left the last transaction open");
    let applied: Vec<_> = [7, 8].iter().map(|p| (leader.has_open(*p), leader.newer_epoch(*p, 0))).collect();
    assert_eq!(tail, applied);
}

/// A new leader whose log holds the marker of decision 1 and the next
/// transaction, not applied yet: a copy of the marker is covered, delivered
/// once that log commits, and appends nothing.
#[test]
fn a_copy_of_a_decision_in_the_unapplied_tail_is_covered() {
    let mut s = TxnState::default();
    apply(&mut s, 1, &data(7, 5));
    s.appended(2, &decided(7, 5, true, 1, Some(1)));
    s.appended(3, &data(7, 5));
    assert_eq!(s.check_marker(7, 5, 1, Some(1)), MarkerCheck::Covered);
    assert!(s.has_open(7), "the tail opens the next transaction");
    s.truncated(2);
    assert_eq!(s.check_marker(7, 5, 1, Some(1)), MarkerCheck::Append, "cut: the marker is needed again");
}

#[test]
fn the_log_start_rides_after_the_decisions_and_never_moves_back() {
    let mut s = TxnState::default();
    apply(&mut s, 1, &data(7, 0));
    let plain = s.encode();
    s.raise_log_start(40);
    s.raise_log_start(12);
    assert_eq!(s.log_start(), 40, "a lower start changes nothing");
    let bytes = s.encode();
    // An empty decisions section, then the start.
    assert_eq!(bytes.len(), plain.len() + 4 + 8);
    let mut back = TxnState::default();
    back.restore(&bytes).unwrap();
    assert_eq!(back.log_start(), 40);
    assert_eq!(back.encode(), bytes);
    // A state written before (no section, or decisions alone) has none.
    let mut old = TxnState::default();
    old.restore(&plain).unwrap();
    assert_eq!(old.log_start(), 0);
    for cut in plain.len() + 1..bytes.len() {
        if cut == plain.len() + 4 {
            continue; // the decisions section alone: read as before
        }
        assert!(TxnState::default().restore(&bytes[..cut]).is_err(), "cut at {cut}");
    }
}
