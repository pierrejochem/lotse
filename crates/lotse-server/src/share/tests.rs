use super::*;

const NOW: u64 = 1_000_000;

fn config(max_record_locks: u32) -> ShareConfig {
    ShareConfig { max_record_locks, ..ShareConfig::default() }
}

fn settled(start_offset: i64, batches: Vec<StateBatch>) -> Settled {
    Settled { start_offset, state_epoch: 0, batches }
}

fn batch(first: i64, last: i64, delivery_count: u16, state: BatchState) -> StateBatch {
    StateBatch { first, last, delivery_count, state }
}

fn r(first: i64, last: i64) -> Range {
    Range { first, last }
}

fn got(first: i64, last: i64, delivery_count: u16) -> Acquired {
    Acquired { first, last, delivery_count }
}

/// One fetched log batch per offset, `first..=last`.
fn singles(first: i64, last: i64) -> Vec<Range> {
    (first..=last).map(|o| r(o, o)).collect()
}

#[test]
fn a_new_partition_acquires_what_is_fetched_from_the_start_offset() {
    let mut p = SharePartition::new(ShareConfig::default(), settled(5, vec![]), 0);
    assert_eq!(p.next_fetch_offset(), 5);

    // Entirely below the start offset: nothing.
    assert_eq!(p.acquire(NOW, "m1", &[r(0, 4)], 500, AcquireMode::BatchOptimized), vec![]);

    // The log hands back the whole batch holding the start offset; what lies
    // below the start is not acquired.
    let acquired = p.acquire(NOW, "m1", &[r(0, 9), r(10, 14)], 500, AcquireMode::BatchOptimized);
    assert_eq!(acquired, vec![got(5, 14, 1)]);
    assert_eq!(p.next_fetch_offset(), 15);

    let s = p.settled();
    assert_eq!(s.start_offset, 5);
    assert_eq!(s.batches, vec![batch(5, 14, 1, BatchState::Available)]);
}

#[test]
fn acquired_records_are_not_acquired_again() {
    let mut p = SharePartition::new(ShareConfig::default(), settled(0, vec![]), 0);
    assert_eq!(p.acquire(NOW, "m1", &[r(0, 9)], 500, AcquireMode::BatchOptimized), vec![got(0, 9, 1)]);

    // The same records fetched again, by another member or the same one.
    assert_eq!(p.acquire(NOW, "m2", &[r(0, 9)], 500, AcquireMode::BatchOptimized), vec![]);
    assert_eq!(p.acquire(NOW, "m1", &[r(0, 9)], 500, AcquireMode::RecordLimit), vec![]);

    // A fetch that covers them and more acquires only the rest.
    let acquired = p.acquire(NOW, "m2", &[r(0, 9), r(10, 19)], 500, AcquireMode::BatchOptimized);
    assert_eq!(acquired, vec![got(10, 19, 1)]);
    assert_eq!(p.next_fetch_offset(), 20);
}

#[test]
fn available_records_come_before_new_ones() {
    let s = settled(
        0,
        vec![
            batch(0, 4, 1, BatchState::Acknowledged),
            batch(5, 9, 2, BatchState::Available),
            batch(10, 12, 5, BatchState::Archived),
        ],
    );
    let mut p = SharePartition::new(ShareConfig::default(), s, 3);
    // The acknowledged head is behind the start offset at once.
    assert_eq!(p.settled().start_offset, 5);
    // The available batch comes first, not the end of what is in flight.
    assert_eq!(p.next_fetch_offset(), 5);

    let fetched = [r(5, 9), r(10, 12), r(13, 20)];
    let acquired = p.acquire(NOW, "m1", &fetched, 500, AcquireMode::BatchOptimized);
    // Delivered again with its count raised; archived records are skipped.
    assert_eq!(acquired, vec![got(5, 9, 3), got(13, 20, 1)]);
    assert_eq!(p.next_fetch_offset(), 21);
}

#[test]
fn the_in_flight_limit_cuts_a_fetch() {
    // One record per log batch: cut exactly at the limit.
    let mut p = SharePartition::new(config(10), settled(0, vec![]), 0);
    let acquired = p.acquire(NOW, "m1", &singles(0, 19), 500, AcquireMode::BatchOptimized);
    assert_eq!(acquired, vec![got(0, 9, 1)]);
    assert_eq!(p.next_fetch_offset(), 10);
    assert_eq!(p.acquire(NOW, "m1", &singles(10, 19), 500, AcquireMode::BatchOptimized), vec![]);
    assert_eq!(p.acquire(NOW, "m2", &singles(10, 19), 500, AcquireMode::RecordLimit), vec![]);

    // Larger log batches: cut at the end of the batch that holds the limit.
    let mut p = SharePartition::new(config(10), settled(0, vec![]), 0);
    let acquired = p.acquire(NOW, "m1", &[r(0, 5), r(6, 11), r(12, 17)], 500, AcquireMode::BatchOptimized);
    assert_eq!(acquired, vec![got(0, 11, 1)]);
    assert_eq!(p.acquire(NOW, "m1", &[r(12, 17)], 500, AcquireMode::BatchOptimized), vec![]);
}

#[test]
fn batch_optimized_may_exceed_max_records_by_whole_batches_and_record_limit_may_not() {
    let fetched = [r(0, 3), r(4, 7), r(8, 11)];

    // Batch optimized: 5 records asked, the batch holding the fifth is taken whole.
    let mut p = SharePartition::new(ShareConfig::default(), settled(0, vec![]), 0);
    assert_eq!(p.acquire(NOW, "m1", &fetched, 5, AcquireMode::BatchOptimized), vec![got(0, 7, 1)]);
    assert_eq!(p.next_fetch_offset(), 8);

    // Record limit: exactly 5; the rest of the log batch stays available,
    // never delivered, and comes next.
    let mut p = SharePartition::new(ShareConfig::default(), settled(0, vec![]), 0);
    assert_eq!(p.acquire(NOW, "m1", &fetched, 5, AcquireMode::RecordLimit), vec![got(0, 4, 1)]);
    assert_eq!(p.next_fetch_offset(), 5);
    let acquired = p.acquire(NOW, "m2", &[r(4, 7), r(8, 11)], 5, AcquireMode::RecordLimit);
    assert_eq!(acquired, vec![got(5, 7, 1), got(8, 9, 1)]);
    assert_eq!(p.next_fetch_offset(), 10);

    let s = p.settled();
    assert_eq!(
        s.batches,
        vec![
            batch(0, 7, 1, BatchState::Available),
            batch(8, 9, 1, BatchState::Available),
            batch(10, 11, 0, BatchState::Available)
        ]
    );
}

#[test]
fn a_partition_rebuilt_from_settled_state_has_nothing_acquired() {
    let s = settled(0, vec![batch(10, 14, 1, BatchState::Available)]);
    let mut p = SharePartition::new(ShareConfig::default(), s, 7);
    // 0 to 9 were never written down: a gap that is fetched first.
    assert_eq!(p.next_fetch_offset(), 0);
    let acquired = p.acquire(NOW, "m1", &[r(0, 9), r(10, 14)], 500, AcquireMode::BatchOptimized);
    assert_eq!(acquired, vec![got(0, 9, 1), got(10, 14, 2)]);

    // A failover sees every acquisition as if its lock had run out:
    // available, with the deliveries made counted.
    let after = p.settled();
    assert_eq!(after.start_offset, 0);
    assert_eq!(after.batches, vec![batch(0, 9, 1, BatchState::Available), batch(10, 14, 2, BatchState::Available)]);

    // Rebuilt from it, nothing is acquired: everything goes out again, with
    // its count raised.
    let mut p = SharePartition::new(ShareConfig::default(), after, 8);
    assert_eq!(p.next_fetch_offset(), 0);
    let acquired = p.acquire(NOW, "m2", &[r(0, 9), r(10, 14), r(15, 19)], 500, AcquireMode::BatchOptimized);
    assert_eq!(acquired, vec![got(0, 9, 2), got(10, 14, 3), got(15, 19, 1)]);
}

#[test]
fn a_record_acquired_for_the_last_time_is_settled_as_archived() {
    // Delivered 4 times of 5: Kafka sends it alone on its last delivery.
    let s = settled(10, vec![batch(10, 14, 4, BatchState::Available)]);
    let mut p = SharePartition::new(ShareConfig::default(), s.clone(), 0);
    assert_eq!(p.acquire(NOW, "m1", &[r(10, 14)], 500, AcquireMode::BatchOptimized), vec![got(10, 10, 5)]);
    assert_eq!(
        p.settled().batches,
        vec![batch(10, 10, 5, BatchState::Archived), batch(11, 14, 4, BatchState::Available)]
    );

    // With a dead-letter topic it goes there first.
    let with_dlq =
        ShareConfig { dlq: Some(DlqConfig { topic: "dead".into(), copy_record: false }), ..ShareConfig::default() };
    let mut q = SharePartition::new(with_dlq, s, 0);
    q.acquire(NOW, "m1", &[r(10, 14)], 500, AcquireMode::BatchOptimized);
    assert_eq!(
        q.settled().batches,
        vec![batch(10, 10, 5, BatchState::Archiving), batch(11, 14, 4, BatchState::Available)]
    );
}

#[test]
fn a_gap_in_settled_state_is_acquired_and_acknowledged_records_are_not() {
    let s = settled(0, vec![batch(5, 9, 1, BatchState::Acknowledged)]);
    let mut p = SharePartition::new(ShareConfig::default(), s, 0);
    assert_eq!(p.next_fetch_offset(), 0);
    let acquired = p.acquire(NOW, "m1", &[r(0, 4), r(5, 9), r(10, 14)], 500, AcquireMode::BatchOptimized);
    assert_eq!(acquired, vec![got(0, 4, 1), got(10, 14, 1)]);
    assert_eq!(p.next_fetch_offset(), 15);
}

#[test]
fn malformed_fetched_ranges_are_skipped_not_trusted() {
    let mut p = SharePartition::new(ShareConfig::default(), settled(0, vec![]), 0);
    // Only inverted or unordered ranges: nothing, and no panic.
    assert_eq!(p.acquire(NOW, "m1", &[r(9, 0)], 500, AcquireMode::BatchOptimized), vec![]);
    assert_eq!(p.acquire(u64::MAX, "m1", &[r(5, 9), r(0, 4)], 500, AcquireMode::RecordLimit), vec![got(5, 9, 1)]);
    // The bad ranges among good ones are dropped; the good ones are acquired.
    let fetched = [r(14, 10), r(10, 14), r(12, 13), r(15, 19)];
    assert_eq!(p.acquire(NOW, "m1", &fetched, 500, AcquireMode::BatchOptimized), vec![got(10, 19, 1)]);
    assert_eq!(p.next_fetch_offset(), 20);
}

// Acknowledging, releasing, lock timeouts and the delivery limit.

const LOCK: u64 = 30_000;

fn ack(first: i64, last: i64, types: Vec<AckType>) -> AckBatch {
    AckBatch { first, last, types }
}

fn ok(first: i64, last: i64) -> AckOutcome {
    AckOutcome { first, last, error: None }
}

fn refused(first: i64, last: i64, error: ShareError) -> AckOutcome {
    AckOutcome { first, last, error: Some(error) }
}

fn expired(first: i64, last: i64, member: &str, state: BatchState) -> Expired {
    Expired { first, last, member: member.into(), state }
}

fn with_dlq() -> ShareConfig {
    ShareConfig { dlq: Some(DlqConfig { topic: "dead".into(), copy_record: false }), ..ShareConfig::default() }
}

#[test]
fn accept_makes_a_record_acknowledged_and_moves_the_start_offset() {
    use AckType::Accept;
    let mut p = SharePartition::new(ShareConfig::default(), settled(0, vec![]), 0);
    assert_eq!(p.acquire(NOW, "m1", &[r(0, 4)], 500, AcquireMode::BatchOptimized), vec![got(0, 4, 1)]);
    assert_eq!(p.acquire(NOW, "m1", &[r(5, 9)], 500, AcquireMode::BatchOptimized), vec![got(5, 9, 1)]);
    assert!(!p.dirty(), "acquiring writes nothing");

    assert_eq!(p.acknowledge(NOW, "m1", &[ack(0, 4, vec![Accept])]), vec![ok(0, 4)]);
    assert!(p.dirty());
    let s = p.settled();
    assert_eq!(s.start_offset, 5);
    assert_eq!(s.batches, vec![batch(5, 9, 1, BatchState::Available)]);
    assert_eq!(p.next_fetch_offset(), 10);
    p.mark_persisted();
    assert!(!p.dirty());

    assert_eq!(p.acknowledge(NOW, "m1", &[ack(5, 9, vec![Accept])]), vec![ok(5, 9)]);
    assert_eq!(p.settled(), settled(10, vec![]));
    assert_eq!(p.next_fetch_offset(), 10);
    p.mark_persisted();

    // Below the start offset an acknowledgement is taken and does nothing,
    // as in Kafka; the records are never handed out again.
    assert_eq!(p.acknowledge(NOW, "m1", &[ack(0, 4, vec![Accept])]), vec![ok(0, 4)]);
    assert!(!p.dirty());
    assert_eq!(p.acquire(NOW, "m2", &[r(0, 4), r(5, 9)], 500, AcquireMode::BatchOptimized), vec![]);
    assert_eq!(p.settled(), settled(10, vec![]));
}

#[test]
fn release_makes_it_available_with_the_same_delivery_count() {
    // Below half the limit, so the batch is not throttled.
    let mut p = SharePartition::new(ShareConfig::default(), settled(0, vec![batch(0, 4, 1, BatchState::Available)]), 0);
    assert_eq!(p.acquire(NOW, "m1", &[r(0, 4)], 500, AcquireMode::BatchOptimized), vec![got(0, 4, 2)]);
    assert_eq!(p.acknowledge(NOW, "m1", &[ack(0, 4, vec![AckType::Release])]), vec![ok(0, 4)]);
    assert!(p.dirty());
    assert_eq!(p.settled(), settled(0, vec![batch(0, 4, 2, BatchState::Available)]));
    assert_eq!(p.next_fetch_offset(), 0);
    // Another member gets them, the count raised by this delivery only.
    assert_eq!(p.acquire(NOW, "m2", &[r(0, 4)], 500, AcquireMode::BatchOptimized), vec![got(0, 4, 3)]);
}

#[test]
fn reject_archives_it() {
    let mut p = SharePartition::new(ShareConfig::default(), settled(0, vec![]), 0);
    p.acquire(NOW, "m1", &[r(0, 4)], 500, AcquireMode::BatchOptimized);
    assert_eq!(p.acknowledge(NOW, "m1", &[ack(0, 4, vec![AckType::Reject])]), vec![ok(0, 4)]);
    assert_eq!(p.settled(), settled(5, vec![]));
    assert_eq!(p.take_archiving(), vec![], "no dead-letter topic");
    assert_eq!(p.acquire(NOW, "m2", &[r(0, 4)], 500, AcquireMode::BatchOptimized), vec![]);

    // With a dead-letter topic the records go there first, and wait in
    // archiving: not delivered, and the start offset stays before them.
    let mut q = SharePartition::new(with_dlq(), settled(0, vec![]), 0);
    q.acquire(NOW, "m1", &[r(0, 4)], 500, AcquireMode::BatchOptimized);
    assert_eq!(q.acknowledge(NOW, "m1", &[ack(0, 4, vec![AckType::Reject])]), vec![ok(0, 4)]);
    assert_eq!(q.settled(), settled(0, vec![batch(0, 4, 1, BatchState::Archiving)]));
    assert_eq!(q.next_fetch_offset(), 5);
    assert_eq!(
        q.take_archiving(),
        vec![Archive { first: 0, last: 4, delivery_count: 1, cause: ArchiveCause::Rejected }]
    );
    assert_eq!(q.take_archiving(), vec![], "handed out once");
    assert_eq!(q.acquire(NOW, "m2", &[r(0, 4)], 500, AcquireMode::BatchOptimized), vec![]);
}

#[test]
fn a_partial_acknowledgement_splits_the_batch() {
    use AckType::{Accept, Gap, Reject, Release};
    let mut p = SharePartition::new(ShareConfig::default(), settled(0, vec![]), 0);
    assert_eq!(p.acquire(NOW, "m1", &[r(0, 9)], 500, AcquireMode::BatchOptimized), vec![got(0, 9, 1)]);
    let acks = [ack(2, 3, vec![Accept]), ack(5, 5, vec![Release]), ack(7, 9, vec![Reject, Gap, Accept])];
    assert_eq!(p.acknowledge(NOW, "m1", &acks), vec![ok(2, 3), ok(5, 5), ok(7, 9)]);
    // 0, 1, 4 and 6 are still with m1 (written as available).
    assert_eq!(
        p.settled(),
        settled(
            0,
            vec![
                batch(0, 1, 1, BatchState::Available),
                batch(2, 3, 1, BatchState::Acknowledged),
                batch(4, 6, 1, BatchState::Available),
                batch(7, 8, 1, BatchState::Archived),
                batch(9, 9, 1, BatchState::Acknowledged),
            ]
        )
    );
    assert_eq!(p.next_fetch_offset(), 5);
    assert_eq!(p.acquire(NOW, "m2", &[r(0, 9)], 500, AcquireMode::BatchOptimized), vec![got(5, 5, 2)]);

    // m1 settles the rest: the start offset moves into the batch, to the
    // record m2 holds.
    let acks = [ack(0, 1, vec![Accept]), ack(4, 4, vec![Accept]), ack(6, 6, vec![Accept])];
    assert_eq!(p.acknowledge(NOW, "m1", &acks), vec![ok(0, 1), ok(4, 4), ok(6, 6)]);
    let s = p.settled();
    assert_eq!(s.start_offset, 5);
    assert_eq!(
        s.batches,
        vec![
            batch(5, 5, 2, BatchState::Available),
            batch(6, 6, 1, BatchState::Acknowledged),
            batch(7, 8, 1, BatchState::Archived),
            batch(9, 9, 1, BatchState::Acknowledged),
        ]
    );
    assert_eq!(p.acknowledge(NOW, "m2", &[ack(5, 5, vec![Accept])]), vec![ok(5, 5)]);
    assert_eq!(p.settled(), settled(10, vec![]));
}

#[test]
fn an_offset_another_member_holds_is_refused_per_offset_and_nothing_else_changes() {
    use AckType::{Accept, Reject};
    use ShareError::{InvalidRecordState, InvalidRequest};
    assert_eq!(InvalidRecordState.code(), 121);
    assert_eq!(InvalidRequest.code(), 42);

    let mut p = SharePartition::new(ShareConfig::default(), settled(0, vec![]), 0);
    p.acquire(NOW, "m1", &[r(0, 4)], 500, AcquireMode::BatchOptimized);
    p.acquire(NOW, "m2", &[r(5, 9)], 500, AcquireMode::BatchOptimized);
    let before = p.settled();

    // m1's own batch first, then an offset m2 holds: the whole call is
    // refused and m1's own acknowledgement is not applied either, as Kafka
    // rolls back a partition's acknowledgements on the first error.
    let outcomes = p.acknowledge(NOW, "m1", &[ack(0, 4, vec![Accept]), ack(5, 5, vec![Accept])]);
    assert_eq!(outcomes, vec![refused(0, 4, InvalidRecordState), refused(5, 5, InvalidRecordState)]);
    assert_eq!(p.settled(), before);
    assert!(!p.dirty());

    // The same within a batch kept per offset: m1 splits its batch, then
    // names an offset of its own and one of m2's in one range.
    assert_eq!(p.acknowledge(NOW, "m1", &[ack(1, 1, vec![Reject])]), vec![ok(1, 1)]);
    p.mark_persisted();
    let before = p.settled();
    let outcomes = p.acknowledge(NOW, "m2", &[ack(3, 6, vec![Accept, Accept, Accept, Accept])]);
    assert_eq!(outcomes, vec![refused(3, 6, InvalidRecordState)]);
    // An offset no longer acquired, even one's own.
    assert_eq!(p.acknowledge(NOW, "m1", &[ack(1, 1, vec![Accept])]), vec![refused(1, 1, InvalidRecordState)]);
    // Past what is in flight, and malformed batches.
    assert_eq!(p.acknowledge(NOW, "m2", &[ack(8, 12, vec![Accept])]), vec![refused(8, 12, InvalidRequest)]);
    assert_eq!(p.acknowledge(NOW, "m2", &[ack(20, 25, vec![Accept])]), vec![refused(20, 25, InvalidRequest)]);
    assert_eq!(p.acknowledge(NOW, "m2", &[ack(5, 9, vec![Accept, Accept])]), vec![refused(5, 9, InvalidRequest)]);
    assert_eq!(p.acknowledge(NOW, "m2", &[ack(5, 9, vec![])]), vec![refused(5, 9, InvalidRequest)]);
    assert_eq!(p.acknowledge(NOW, "m2", &[ack(9, 5, vec![Accept])]), vec![refused(9, 5, InvalidRequest)]);
    assert_eq!(p.settled(), before);
    assert!(!p.dirty());

    // Each member's own records are still theirs.
    assert_eq!(p.acknowledge(NOW, "m2", &[ack(5, 9, vec![Accept])]), vec![ok(5, 9)]);
    let acks = [ack(0, 0, vec![Accept]), ack(2, 4, vec![Accept])];
    assert_eq!(p.acknowledge(NOW, "m1", &acks), vec![ok(0, 0), ok(2, 4)]);
    assert_eq!(p.settled(), settled(10, vec![]));
}

#[test]
fn a_lock_that_runs_out_makes_the_record_available_and_the_next_acquire_raises_the_count() {
    let mut p = SharePartition::new(ShareConfig::default(), settled(0, vec![]), 0);
    p.acquire(NOW, "m1", &[r(0, 4)], 500, AcquireMode::BatchOptimized);
    p.acquire(NOW + 10, "m2", &[r(5, 9)], 500, AcquireMode::BatchOptimized);
    assert_eq!(p.tick(NOW + LOCK - 1), vec![]);
    assert!(!p.dirty());
    assert_eq!(p.tick(NOW + LOCK), vec![expired(0, 4, "m1", BatchState::Available)]);
    assert!(p.dirty());
    assert_eq!(p.next_fetch_offset(), 0);
    // Too late to acknowledge.
    assert_eq!(
        p.acknowledge(NOW + LOCK, "m1", &[ack(0, 4, vec![AckType::Accept])]),
        vec![refused(0, 4, ShareError::InvalidRecordState)]
    );
    assert_eq!(p.tick(NOW + LOCK + 10), vec![expired(5, 9, "m2", BatchState::Available)]);
    assert_eq!(p.tick(NOW + 10 * LOCK), vec![], "nothing twice");

    let acquired = p.acquire(NOW + LOCK + 20, "m3", &[r(0, 4), r(5, 9)], 500, AcquireMode::BatchOptimized);
    assert_eq!(acquired, vec![got(0, 4, 2), got(5, 9, 2)]);
    // The new lock runs from the new acquisition.
    assert_eq!(p.tick(NOW + 2 * LOCK + 19), vec![]);
    assert_eq!(
        p.tick(NOW + 2 * LOCK + 20),
        vec![expired(0, 4, "m3", BatchState::Available), expired(5, 9, "m3", BatchState::Available)]
    );
}

#[test]
fn a_record_at_the_delivery_limit_is_archived_on_release_and_on_timeout() {
    let at_four = || settled(0, vec![batch(0, 0, 4, BatchState::Available), batch(1, 1, 4, BatchState::Available)]);

    let mut p = SharePartition::new(ShareConfig::default(), at_four(), 0);
    // The last delivery goes alone.
    assert_eq!(p.acquire(NOW, "m1", &[r(0, 0), r(1, 1)], 500, AcquireMode::BatchOptimized), vec![got(0, 0, 5)]);
    assert_eq!(p.acknowledge(NOW, "m1", &[ack(0, 0, vec![AckType::Release])]), vec![ok(0, 0)]);
    assert_eq!(p.settled(), settled(1, vec![batch(1, 1, 4, BatchState::Available)]));
    assert_eq!(p.acquire(NOW, "m1", &[r(0, 0), r(1, 1)], 500, AcquireMode::BatchOptimized), vec![got(1, 1, 5)]);
    assert_eq!(p.tick(NOW + LOCK), vec![expired(1, 1, "m1", BatchState::Archived)]);
    assert_eq!(p.settled(), settled(2, vec![]));
    assert_eq!(p.acquire(NOW + LOCK, "m2", &[r(0, 0), r(1, 1)], 500, AcquireMode::BatchOptimized), vec![]);

    // With a dead-letter topic both go there.
    let mut q = SharePartition::new(with_dlq(), at_four(), 0);
    q.acquire(NOW, "m1", &[r(0, 0), r(1, 1)], 500, AcquireMode::BatchOptimized);
    assert_eq!(q.acknowledge(NOW, "m1", &[ack(0, 0, vec![AckType::Release])]), vec![ok(0, 0)]);
    assert_eq!(q.acquire(NOW, "m1", &[r(0, 0), r(1, 1)], 500, AcquireMode::BatchOptimized), vec![got(1, 1, 5)]);
    assert_eq!(q.tick(NOW + LOCK), vec![expired(1, 1, "m1", BatchState::Archiving)]);
    assert_eq!(
        q.settled(),
        settled(0, vec![batch(0, 0, 5, BatchState::Archiving), batch(1, 1, 5, BatchState::Archiving)])
    );
    assert_eq!(
        q.take_archiving(),
        vec![
            Archive { first: 0, last: 0, delivery_count: 5, cause: ArchiveCause::DeliveryLimit },
            Archive { first: 1, last: 1, delivery_count: 5, cause: ArchiveCause::DeliveryLimit },
        ]
    );
    assert_eq!(q.acquire(NOW + LOCK, "m2", &[r(0, 0), r(1, 1)], 500, AcquireMode::BatchOptimized), vec![]);

    // A partition read back with archiving records hands them out again:
    // the write to the dead-letter topic may not have happened.
    let mut q = SharePartition::new(with_dlq(), q.settled(), 1);
    assert_eq!(
        q.take_archiving(),
        vec![
            Archive { first: 0, last: 0, delivery_count: 5, cause: ArchiveCause::DeliveryLimit },
            Archive { first: 1, last: 1, delivery_count: 5, cause: ArchiveCause::DeliveryLimit },
        ]
    );
}

#[test]
fn releasing_a_member_gives_back_only_its_records() {
    use AckType::Accept;
    let mut p = SharePartition::new(ShareConfig::default(), settled(0, vec![]), 0);
    p.acquire(NOW, "m1", &[r(0, 4)], 500, AcquireMode::BatchOptimized);
    p.acquire(NOW, "m2", &[r(5, 9)], 500, AcquireMode::BatchOptimized);
    // 10 to 14 for m1, 15 to 19 for m2, one log batch kept per offset.
    assert_eq!(p.acquire(NOW, "m1", &[r(10, 19)], 5, AcquireMode::RecordLimit), vec![got(10, 14, 1)]);
    assert_eq!(p.acquire(NOW, "m2", &[r(10, 19)], 5, AcquireMode::RecordLimit), vec![got(15, 19, 1)]);

    p.release_member("m1");
    assert!(p.dirty());
    assert_eq!(
        p.settled(),
        settled(
            0,
            vec![
                batch(0, 4, 1, BatchState::Available),
                batch(5, 9, 1, BatchState::Available),
                batch(10, 19, 1, BatchState::Available),
            ]
        )
    );
    assert_eq!(p.next_fetch_offset(), 0);
    assert_eq!(
        p.acknowledge(NOW, "m1", &[ack(0, 4, vec![Accept])]),
        vec![refused(0, 4, ShareError::InvalidRecordState)]
    );
    // m2 still holds its records.
    assert_eq!(
        p.acknowledge(NOW, "m2", &[ack(5, 9, vec![Accept]), ack(15, 19, vec![Accept])]),
        vec![ok(5, 9), ok(15, 19)]
    );
    let acquired = p.acquire(NOW + 1, "m3", &[r(0, 4), r(5, 9), r(10, 19)], 500, AcquireMode::BatchOptimized);
    assert_eq!(acquired, vec![got(0, 4, 2), got(10, 14, 2)]);
    // The locks of the records given back end with them: only m3's run out.
    assert_eq!(p.tick(NOW + LOCK), vec![]);
    assert_eq!(
        p.tick(NOW + LOCK + 1),
        vec![expired(0, 4, "m3", BatchState::Available), expired(10, 14, "m3", BatchState::Available)]
    );
}

#[test]
fn renew_extends_the_lock_and_is_refused_when_disabled() {
    use AckType::Renew;
    let mut p = SharePartition::new(ShareConfig::default(), settled(0, vec![]), 0);
    p.acquire(NOW, "m1", &[r(0, 4)], 500, AcquireMode::BatchOptimized);
    p.acquire(NOW, "m1", &[r(5, 9)], 500, AcquireMode::BatchOptimized);
    assert_eq!(p.acknowledge(NOW + 20_000, "m1", &[ack(0, 4, vec![Renew])]), vec![ok(0, 4)]);
    // One offset of the second batch only.
    assert_eq!(p.acknowledge(NOW + 10_000, "m1", &[ack(6, 6, vec![Renew])]), vec![ok(6, 6)]);
    assert!(!p.dirty(), "a renewal writes nothing");
    // Another member may not renew.
    assert_eq!(
        p.acknowledge(NOW, "m2", &[ack(0, 4, vec![Renew])]),
        vec![refused(0, 4, ShareError::InvalidRecordState)]
    );

    assert_eq!(
        p.tick(NOW + LOCK),
        vec![expired(5, 5, "m1", BatchState::Available), expired(7, 9, "m1", BatchState::Available)]
    );
    assert_eq!(p.tick(NOW + 10_000 + LOCK), vec![expired(6, 6, "m1", BatchState::Available)]);
    assert_eq!(p.tick(NOW + 20_000 + LOCK), vec![expired(0, 4, "m1", BatchState::Available)]);

    let disabled = ShareConfig { renew_enabled: false, ..ShareConfig::default() };
    let mut q = SharePartition::new(disabled, settled(0, vec![]), 0);
    q.acquire(NOW, "m1", &[r(0, 4)], 500, AcquireMode::BatchOptimized);
    assert_eq!(
        q.acknowledge(NOW + 20_000, "m1", &[ack(0, 4, vec![Renew])]),
        vec![refused(0, 4, ShareError::InvalidRecordState)]
    );
    assert_eq!(
        q.acknowledge(NOW + 20_000, "m1", &[ack(2, 2, vec![Renew])]),
        vec![refused(2, 2, ShareError::InvalidRecordState)]
    );
    assert_eq!(q.tick(NOW + LOCK), vec![expired(0, 4, "m1", BatchState::Available)]);
}

#[test]
fn a_batch_at_half_the_delivery_limit_goes_out_alone_then_one_record_at_a_time() {
    use AckType::{Accept, Release};
    // Limit 5: from a count of 3 a batch is throttled.
    let s = settled(0, vec![batch(0, 4, 1, BatchState::Available), batch(5, 9, 3, BatchState::Available)]);
    let mut p = SharePartition::new(ShareConfig::default(), s, 0);
    let fetched = [r(0, 4), r(5, 9)];
    // Something was acquired before the throttled batch: the fetch stops there.
    assert_eq!(p.acquire(NOW, "m1", &fetched, 500, AcquireMode::BatchOptimized), vec![got(0, 4, 2)]);
    assert_eq!(p.acknowledge(NOW, "m1", &[ack(0, 4, vec![Accept])]), vec![ok(0, 4)]);
    // Alone, it goes out halved: 5 >> 1.
    assert_eq!(p.acquire(NOW, "m1", &fetched, 500, AcquireMode::BatchOptimized), vec![got(5, 6, 4)]);
    assert_eq!(p.acknowledge(NOW, "m1", &[ack(5, 6, vec![Release])]), vec![ok(5, 6)]);
    // On their last delivery, one record per fetch.
    assert_eq!(p.acquire(NOW, "m1", &fetched, 500, AcquireMode::BatchOptimized), vec![got(5, 5, 5)]);
    assert_eq!(p.acquire(NOW, "m2", &fetched, 500, AcquireMode::BatchOptimized), vec![got(6, 6, 5)]);
    assert_eq!(p.acquire(NOW, "m2", &fetched, 500, AcquireMode::BatchOptimized), vec![got(7, 8, 4)]);
}

#[test]
fn at_the_in_flight_limit_a_fetch_between_batches_takes_only_released_records() {
    let mut p = SharePartition::new(config(15), settled(0, vec![]), 0);
    p.acquire(NOW, "m1", &[r(0, 4)], 500, AcquireMode::BatchOptimized);
    p.acquire(NOW, "m2", &[r(5, 9)], 500, AcquireMode::BatchOptimized);
    p.acquire(NOW, "m3", &[r(10, 14)], 500, AcquireMode::BatchOptimized);
    assert_eq!(p.acquire(NOW, "m4", &[r(15, 19)], 500, AcquireMode::BatchOptimized), vec![]);

    assert_eq!(p.acknowledge(NOW, "m2", &[ack(5, 9, vec![AckType::Release])]), vec![ok(5, 9)]);
    assert_eq!(p.next_fetch_offset(), 5);
    let acquired = p.acquire(NOW, "m4", &[r(5, 9), r(10, 14), r(15, 19)], 500, AcquireMode::BatchOptimized);
    assert_eq!(acquired, vec![got(5, 9, 2)], "nothing past the end offset while at the limit");
}
