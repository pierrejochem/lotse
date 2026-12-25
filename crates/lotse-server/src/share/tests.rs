use super::*;

const NOW: u64 = 1_000_000;

fn config(max_record_locks: u32) -> ShareConfig {
    ShareConfig { max_record_locks, ..ShareConfig::default() }
}

fn settled(start_offset: i64, batches: Vec<StateBatch>) -> Settled {
    Settled { start_offset, state_epoch: 0, write: 0, batches }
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
    p.all_written();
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
    p.all_written();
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
    p.all_written();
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
    p.all_written();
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
    p.all_written();
    assert_eq!(p.next_fetch_offset(), 5);
    let acquired = p.acquire(NOW, "m4", &[r(5, 9), r(10, 14), r(15, 19)], 500, AcquireMode::BatchOptimized);
    assert_eq!(acquired, vec![got(5, 9, 2)], "nothing past the end offset while at the limit");
}

mod record_tests {
    use super::super::record::{RecordError, ShareRecord, parse_share, share_batch, supersedes};
    use super::super::{BatchState, Settled, StateBatch, merge_adjacent};
    use lotse_record::{Control, InternalControl};

    fn b(first: i64, last: i64, dc: u16, state: BatchState) -> StateBatch {
        StateBatch { first, last, delivery_count: dc, state }
    }

    fn write(group: &str, batches: Vec<StateBatch>) -> ShareRecord {
        ShareRecord::Write {
            group: group.into(),
            resource: 7,
            partition: 2,
            leader_epoch: 3,
            settled: Settled { start_offset: 1, state_epoch: 4, write: u64::MAX, batches },
        }
    }

    /// The payload of a record's batch.
    fn payload(raw: &bytes::Bytes) -> Vec<u8> {
        let (batch, _) = lotse_record::Batch::parse(raw).unwrap();
        match lotse_record::control(&batch).unwrap() {
            Some(Control::Internal(InternalControl::ShareState, p)) => p.to_vec(),
            other => panic!("not a share-state batch: {other:?}"),
        }
    }

    #[test]
    fn a_share_record_round_trips() {
        let w = write(
            "g",
            vec![
                b(10, 12, 1, BatchState::Acknowledged),
                b(13, 13, 2, BatchState::Available),
                b(20, 25, 5, BatchState::Archived),
                b(30, 30, 5, BatchState::Archiving),
            ],
        );
        for r in [
            w,
            write("", vec![]),
            ShareRecord::Delete { group: "g".into(), resource: Some(9) },
            ShareRecord::Delete { group: "g".into(), resource: None },
            ShareRecord::Alter { group: "g".into(), starts: vec![(9, 0, 12), (9, 1, -1)] },
            ShareRecord::Gone { resources: vec![9, 12] },
            ShareRecord::Init { group: "g".into(), resource: 9, partitions: 3 },
            ShareRecord::Claim { group: "g".into(), resource: 9, partition: 1, leader_epoch: 4, state_epoch: 2 },
        ] {
            assert_eq!(parse_share(&payload(&share_batch(&r).unwrap())).unwrap(), r);
        }
    }

    #[test]
    fn a_write_with_an_older_state_epoch_is_ignored_by_the_state() {
        let s = |e| Settled { start_offset: 0, state_epoch: e, write: 2, batches: vec![] };
        let at = |e, write| Settled { write, ..s(e) };
        assert!(!supersedes(3, &s(5), 3, &s(4)));
        // At the same epochs only a later write.
        assert!(supersedes(3, &s(5), 3, &at(5, 3)));
        assert!(!supersedes(3, &s(5), 3, &s(5)));
        assert!(!supersedes(3, &s(5), 3, &at(5, 1)));
        assert!(supersedes(3, &s(5), 3, &at(6, 0)));
        assert!(supersedes(3, &s(5), 4, &at(5, 0)));
        assert!(supersedes(3, &s(5), 3, &s(6)));
        // The leader epoch too, whatever the state epoch.
        assert!(!supersedes(3, &s(5), 2, &s(5)));
        assert!(!supersedes(3, &s(5), 2, &s(6)));
        assert!(supersedes(3, &s(5), 4, &s(5)));
        assert!(!supersedes(3, &s(5), 4, &s(4)));
    }

    #[test]
    fn a_record_with_overlapping_batches_does_not_parse() {
        let good = write("g", vec![b(1, 3, 1, BatchState::Available), b(4, 5, 1, BatchState::Available)]);
        let ok = payload(&share_batch(&good).unwrap());
        // First batch's last offset at byte index of the record: patch it to overlap.
        let first_batch = ok.len() - 2 * 19;
        let patch = |at: usize, v: i64| {
            let mut p = ok.clone();
            p[at..at + 8].copy_from_slice(&v.to_le_bytes());
            p
        };
        assert!(parse_share(&patch(first_batch + 8, 4)).is_err(), "overlap");
        assert!(parse_share(&patch(first_batch + 8, 0)).is_err(), "inverted");
        assert!(parse_share(&patch(first_batch + 19, 2)).is_err(), "unordered");
        // A batch state outside the four settled ones.
        let mut acquired = ok.clone();
        acquired[first_batch + 18] = 1;
        assert!(parse_share(&acquired).is_err());
        acquired[first_batch + 18] = 9;
        assert!(parse_share(&acquired).is_err());
        // The writer refuses the same.
        let bad = write("g", vec![b(1, 3, 1, BatchState::Available), b(3, 5, 1, BatchState::Available)]);
        assert_eq!(share_batch(&bad), Err(RecordError::BadBatches));
        let acq = write("g", vec![b(1, 3, 1, BatchState::Acquired)]);
        assert_eq!(share_batch(&acq), Err(RecordError::NotSettled));
        // Cut short, extended and of another version.
        assert!(parse_share(&ok[..ok.len() - 1]).is_err());
        assert!(parse_share(&[&ok[..], &[0]].concat()).is_err());
        assert!(parse_share(&[&[2u8][..], &ok[1..]].concat()).is_err());
        assert!(parse_share(&[]).is_err());
    }

    #[test]
    fn a_start_below_minus_one_or_a_batch_below_the_start_is_refused() {
        let at = |start: i64, batches: Vec<StateBatch>| ShareRecord::Write {
            group: "g".into(),
            resource: 7,
            partition: 2,
            leader_epoch: 3,
            settled: Settled { start_offset: start, state_epoch: 4, write: 0, batches },
        };
        let ok = at(-1, vec![b(0, 3, 1, BatchState::Available)]);
        assert_eq!(parse_share(&payload(&share_batch(&ok).unwrap())).unwrap(), ok, "−1: not initialised");
        let crossing = at(5, vec![b(3, 6, 1, BatchState::Available)]);
        assert_eq!(parse_share(&payload(&share_batch(&crossing).unwrap())).unwrap(), crossing, "crosses: kept");
        assert_eq!(share_batch(&at(-2, vec![])), Err(RecordError::BadBatches));
        assert_eq!(share_batch(&at(5, vec![b(1, 4, 1, BatchState::Available)])), Err(RecordError::BadBatches));
        assert_eq!(share_batch(&at(-1, vec![b(-3, 4, 1, BatchState::Available)])), Err(RecordError::BadBatches));
        // The reader refuses the same: the start patched to −2, then to 7.
        let raw = payload(&share_batch(&ok).unwrap());
        let start_at = 2 + 2 + 1 + 8 + 4 + 4;
        for start in [-2i64, 7] {
            let mut p = raw.clone();
            p[start_at..start_at + 8].copy_from_slice(&start.to_le_bytes());
            assert!(parse_share(&p).is_err(), "start {start}");
        }
    }

    #[test]
    fn a_damaged_alter_or_gone_does_not_parse() {
        let below = ShareRecord::Alter { group: "g".into(), starts: vec![(9, 0, -2)] };
        assert!(matches!(share_batch(&below), Err(RecordError::BadBatches)));
        for r in [
            ShareRecord::Alter { group: "g".into(), starts: vec![(9, 0, 12)] },
            ShareRecord::Gone { resources: vec![9] },
            ShareRecord::Init { group: "g".into(), resource: 9, partitions: 3 },
            ShareRecord::Claim { group: "g".into(), resource: 9, partition: 1, leader_epoch: 4, state_epoch: 2 },
        ] {
            let bytes = payload(&share_batch(&r).unwrap());
            for cut in 0..bytes.len() {
                assert!(parse_share(&bytes[..cut]).is_err(), "{r:?} cut at {cut}");
            }
            let mut longer = bytes.clone();
            longer.push(0);
            assert!(parse_share(&longer).is_err(), "trailing bytes");
        }
        let mut below =
            payload(&share_batch(&ShareRecord::Alter { group: "g".into(), starts: vec![(9, 0, 0)] }).unwrap());
        let at = below.len() - 8;
        below[at..].copy_from_slice(&(-2i64).to_le_bytes());
        assert!(matches!(parse_share(&below), Err(RecordError::BadBatches)));
    }

    #[test]
    fn strings_longer_than_u16_are_refused() {
        let long = "x".repeat(65_536);
        assert_eq!(share_batch(&write(&long, vec![])), Err(RecordError::StringTooLong(65_536)));
        assert_eq!(
            share_batch(&ShareRecord::Delete { group: long, resource: None }),
            Err(RecordError::StringTooLong(65_536))
        );
        let longest = "x".repeat(65_535);
        let r = write(&longest, vec![]);
        assert_eq!(parse_share(&payload(&share_batch(&r).unwrap())).unwrap(), r);
    }

    #[test]
    fn settled_batches_that_do_not_fit_one_batch_are_refused() {
        // Alternating states cannot merge; far more than a batch holds.
        let n = 80_000;
        let batches: Vec<_> = (0..n)
            .map(|i| b(2 * i + 1, 2 * i + 1, 1, if i % 2 == 0 { BatchState::Available } else { BatchState::Archived }))
            .collect();
        assert_eq!(share_batch(&write("g", batches)), Err(RecordError::TooLarge));
    }

    #[test]
    fn a_count_larger_than_the_bytes_left_does_not_reserve() {
        let ok = payload(&share_batch(&write("g", vec![])).unwrap());
        let mut p = ok.clone();
        let at = p.len() - 4;
        p[at..].copy_from_slice(&u32::MAX.to_le_bytes());
        assert!(parse_share(&p).is_err());
    }

    #[test]
    fn merge_adjacent_joins_equal_neighbours_only() {
        use BatchState::*;
        let s = Settled {
            start_offset: 1,
            state_epoch: 9,
            write: 3,
            batches: vec![
                b(1, 2, 1, Available),
                b(3, 4, 1, Available),  // contiguous, equal: joins
                b(5, 5, 2, Available),  // another count: stays
                b(6, 6, 2, Archived),   // another state: stays
                b(8, 9, 2, Archived),   // gap before it: stays
                b(10, 10, 2, Archived), // contiguous with the one before
            ],
        };
        let m = merge_adjacent(&s);
        assert_eq!((m.start_offset, m.state_epoch), (1, 9));
        assert_eq!(
            m.batches,
            vec![b(1, 4, 1, Available), b(5, 5, 2, Available), b(6, 6, 2, Archived), b(8, 10, 2, Archived)]
        );
        assert_eq!(merge_adjacent(&m), m, "idempotent");
        assert!(
            merge_adjacent(&Settled { start_offset: 0, state_epoch: 0, write: 0, batches: vec![] }).batches.is_empty()
        );
    }
}

#[test]
fn holders_are_the_members_with_acquired_records() {
    let mut p = SharePartition::new(ShareConfig::default(), settled(0, vec![]), 0);
    assert!(p.holders().is_empty());
    p.acquire(NOW, "m1", &[r(0, 4)], 500, AcquireMode::BatchOptimized);
    p.acquire(NOW, "m2", &singles(5, 6), 500, AcquireMode::BatchOptimized);
    assert_eq!(p.holders(), ["m1", "m2"].map(String::from).into());
    // Part of m1's batch acknowledged: the rest still held, per offset.
    p.acknowledge(NOW, "m1", &[AckBatch { first: 0, last: 3, types: vec![AckType::Accept] }]);
    assert_eq!(p.holders(), ["m1", "m2"].map(String::from).into());
    p.release_member("m1");
    assert_eq!(p.holders(), ["m2"].map(String::from).into());
    p.tick(NOW + u64::from(ShareConfig::default().lock_duration_ms));
    assert!(p.holders().is_empty());
}

/// What comes back, however it does, goes out again only once a write that says so succeeded.
#[test]
fn what_came_back_is_acquired_once_it_is_written() {
    let mut p = SharePartition::new(config(100), settled(0, vec![]), 0);
    let take =
        |p: &mut SharePartition| p.acquire_in_batches(NOW, "m2", &[r(0, 2)], ask(500, 500, AcquireMode::RecordLimit));
    assert_eq!(p.acquire(NOW, "m1", &[r(0, 2)], 500, AcquireMode::BatchOptimized), [got(0, 2, 1)]);
    p.acknowledge(NOW, "m1", &[ack(0, 0, vec![AckType::Release])]);
    assert_eq!((p.next_fetch_offset(), p.acquirable(0, 2)), (3, 0));
    assert_eq!(take(&mut p), []);
    // The write that holds the first is made; the second comes back meanwhile, by its lock.
    p.mark_persisted();
    p.acknowledge(NOW, "m1", &[ack(2, 2, vec![AckType::Accept])]);
    p.tick(NOW + LOCK);
    assert_eq!(take(&mut p), []);
    assert!(p.written());
    assert_eq!(p.next_fetch_offset(), 0);
    assert_eq!(take(&mut p), [got(0, 0, 2)]);
    // That write did not get through at first: the next one, made in its place, holds both.
    p.mark_persisted();
    p.release_member("m2");
    p.mark_persisted();
    assert!(p.written());
    assert!(!p.written(), "nothing left to wait for");
    assert_eq!(take(&mut p), [got(0, 0, 3), got(1, 1, 2)]);
}

#[test]
fn a_changed_config_holds_for_what_comes_after() {
    let mut p = SharePartition::new(config(10), settled(0, vec![]), 0);
    let first = p.acquire(NOW, "m1", &singles(0, 19), 500, AcquireMode::BatchOptimized);
    assert_eq!(first.iter().map(|a| a.last - a.first + 1).sum::<i64>(), 10, "the old limit");
    p.set_config(ShareConfig { lock_duration_ms: 1_000, ..config(15) });
    assert_eq!(p.config().max_record_locks, 15);
    let more = p.acquire(NOW, "m1", &singles(10, 19), 500, AcquireMode::BatchOptimized);
    assert_eq!(more.iter().map(|a| a.last - a.first + 1).sum::<i64>(), 5, "the new limit");
    // The new lock duration for the new locks only.
    p.tick(NOW + 1_000);
    p.all_written();
    assert_eq!(p.next_fetch_offset(), 10);
    p.tick(NOW + 30_000);
    p.all_written();
    assert_eq!(p.next_fetch_offset(), 0);
}

fn ask(max_records: u32, batch_size: i64, mode: AcquireMode) -> Ask {
    Ask { max_records, batch_size, max_ranges: usize::MAX, mode }
}

#[test]
fn new_records_are_acquired_in_pieces_of_the_batch_size_cut_at_log_batches() {
    // Log batches 0..=2, 3..=5, 6..=8, 9..=9; a batch size of 4 cuts once a
    // piece holds 4 offsets or more, at the next log batch start: 0..=5, 6..=9.
    let fetched = [r(0, 2), r(3, 5), r(6, 8), r(9, 9)];
    let mut p = SharePartition::new(ShareConfig::default(), settled(0, vec![]), 0);
    let acquired = p.acquire_in_batches(NOW, "m1", &fetched, ask(500, 4, AcquireMode::BatchOptimized));
    assert_eq!(acquired, vec![got(0, 5, 1), got(6, 9, 1)]);
    // Each piece is acknowledged on its own: accepting the first leaves the second acquired.
    let accept = AckBatch { first: 0, last: 5, types: vec![AckType::Accept] };
    assert!(p.acknowledge(NOW, "m1", &[accept]).iter().all(|o| o.error.is_none()));
    assert_eq!(p.settled().start_offset, 6);

    // A batch size above what is fetched, or record-limit mode, cuts nothing.
    let mut q = SharePartition::new(ShareConfig::default(), settled(0, vec![]), 0);
    assert_eq!(
        q.acquire_in_batches(NOW, "m1", &fetched, ask(500, 10, AcquireMode::BatchOptimized)),
        vec![got(0, 9, 1)]
    );
    let mut q = SharePartition::new(ShareConfig::default(), settled(0, vec![]), 0);
    assert_eq!(q.acquire_in_batches(NOW, "m1", &fetched, ask(500, 1, AcquireMode::RecordLimit)), vec![got(0, 9, 1)]);
    // A batch size of 1 cuts at every log batch.
    let mut q = SharePartition::new(ShareConfig::default(), settled(0, vec![]), 0);
    let acquired = q.acquire_in_batches(NOW, "m1", &fetched, ask(500, 1, AcquireMode::BatchOptimized));
    assert_eq!(acquired, vec![got(0, 2, 1), got(3, 5, 1), got(6, 8, 1), got(9, 9, 1)]);
}

#[test]
fn a_partition_can_acquire_below_its_locks_or_what_came_back() {
    let config = ShareConfig { max_record_locks: 4, ..ShareConfig::default() };
    let mut p = SharePartition::new(config, settled(0, vec![]), 0);
    assert!(p.can_acquire(), "nothing in flight");
    p.acquire(NOW, "m1", &[r(0, 2)], 500, AcquireMode::BatchOptimized);
    assert!(p.can_acquire(), "3 of 4");
    p.acquire(NOW, "m2", &[r(3, 3)], 500, AcquireMode::BatchOptimized);
    assert!(!p.can_acquire(), "all locks used");
    p.release_member("m2");
    p.all_written();
    assert!(p.can_acquire(), "one came back");
    p.acquire(NOW, "m1", &[r(3, 3)], 500, AcquireMode::BatchOptimized);
    assert!(!p.can_acquire());
}

#[test]
fn no_more_ranges_are_acquired_than_the_answer_can_name() {
    // Every other offset of 0..=9 comes back: five ranges of one offset, then a new log batch.
    let mut p = SharePartition::new(ShareConfig::default(), settled(0, vec![]), 0);
    p.acquire(NOW, "m1", &[r(0, 9)], 500, AcquireMode::BatchOptimized);
    for o in (0..10).step_by(2) {
        let back = AckBatch { first: o, last: o, types: vec![AckType::Release] };
        assert!(p.acknowledge(NOW, "m1", &[back]).iter().all(|o| o.error.is_none()));
    }
    let few = |max_ranges| Ask { max_ranges, ..ask(500, 500, AcquireMode::BatchOptimized) };
    let fetched = [r(0, 9), r(10, 12)];
    assert_eq!(p.acquire_in_batches(NOW, "m2", &fetched, few(0)), vec![]);
    p.all_written();
    assert_eq!(p.acquire_in_batches(NOW, "m2", &fetched, few(2)), vec![got(0, 0, 2), got(2, 2, 2)]);
    assert_eq!(p.next_fetch_offset(), 4, "the rest stays available");
    let rest = p.acquire_in_batches(NOW, "m2", &fetched, few(4));
    assert_eq!(rest, vec![got(4, 4, 2), got(6, 6, 2), got(8, 8, 2), got(10, 12, 1)]);

    // New log batches are cut into no more pieces than that; the last holds the rest.
    let fetched = [r(0, 2), r(3, 5), r(6, 8)];
    let mut p = SharePartition::new(ShareConfig::default(), settled(0, vec![]), 0);
    let two = Ask { max_ranges: 2, ..ask(500, 1, AcquireMode::BatchOptimized) };
    assert_eq!(p.acquire_in_batches(NOW, "m1", &fetched, two), vec![got(0, 2, 1), got(3, 8, 1)]);
}

#[test]
fn gaps_that_come_next_are_archived_and_nothing_past_them() {
    let mut p = SharePartition::new(config(100), settled(10, vec![]), 1);
    // Not next: skipped over, the records before it would be lost.
    assert!(!p.skip_gaps(&[r(12, 14)]));
    assert!(!p.dirty());
    assert!(p.skip_gaps(&[r(5, 11), r(14, 15)]), "from the next offset, wherever the gap began");
    assert_eq!((p.next_fetch_offset(), p.settled().start_offset), (12, 12), "the start passes it at once");
    assert!(p.dirty());
    p.mark_persisted();

    // Behind a held record the start waits, and the next fetch goes on past the gap.
    assert_eq!(p.acquire(0, "m1", &[r(12, 13)], 10, AcquireMode::BatchOptimized), [got(12, 13, 1)]);
    assert!(p.skip_gaps(&[r(14, 15)]));
    assert_eq!((p.next_fetch_offset(), p.settled().start_offset), (16, 12));
    assert!(!p.skip_gaps(&[r(12, 15)]), "what a member holds is its own");
    assert!(p.acknowledge(0, "m1", &[ack(12, 13, vec![AckType::Accept])]).iter().all(|o| o.error.is_none()));
    assert_eq!(p.settled().start_offset, 16);
}

#[test]
fn gaps_in_what_came_back_or_was_never_settled_are_archived() {
    // 10 to 14 came back, 15 to 17 were never named, 18 and 19 are done.
    let state = vec![batch(10, 14, 2, BatchState::Available), batch(18, 19, 1, BatchState::Acknowledged)];
    let mut p = SharePartition::new(config(100), settled(10, state), 1);
    assert!(p.skip_gaps(&[r(10, 11), r(13, 16)]));
    assert_eq!(p.next_fetch_offset(), 12);
    assert_eq!(p.acquire(0, "m1", &[r(10, 14)], 1, AcquireMode::RecordLimit), [got(12, 12, 3)]);
    // 13 and 14 are gaps too, then the unnamed ones.
    assert!(p.skip_gaps(&[r(13, 16)]));
    assert_eq!(p.next_fetch_offset(), 17);
    assert_eq!(p.acquire(0, "m1", &[r(15, 17), r(18, 19)], 10, AcquireMode::BatchOptimized), [got(17, 17, 1)]);
    let all = [ack(12, 12, vec![AckType::Accept]), ack(17, 17, vec![AckType::Accept])];
    assert!(p.acknowledge(0, "m1", &all).iter().all(|o| o.error.is_none()));
    assert_eq!(p.settled().start_offset, 18, "past what was named, once the end moves on, as in Kafka");
    assert_eq!(p.next_fetch_offset(), 20);
    assert!(p.skip_gaps(&[r(20, 20)]));
    assert_eq!((p.settled().start_offset, p.settled().batches), (21, vec![]));
}

#[test]
fn gaps_among_what_was_acquired_are_archived_and_the_rest_stays() {
    let mut p = SharePartition::new(with_dlq(), settled(0, vec![]), 1);
    let acquired = p.acquire(0, "m1", &[r(0, 9)], 10, AcquireMode::BatchOptimized);
    let left = p.archive_gaps("m1", acquired, &[r(0, 1), r(4, 5), r(9, 12)]);
    assert_eq!(left, [got(2, 3, 1), got(6, 8, 1)]);
    assert!(p.dirty());
    assert!(p.take_archiving().is_empty(), "a gap is no record for the dead-letter topic");
    assert_eq!(p.settled().start_offset, 2);
    let acks = [ack(2, 3, vec![AckType::Accept]), ack(6, 8, vec![AckType::Accept])];
    assert!(p.acknowledge(0, "m1", &acks).iter().all(|o| o.error.is_none()));
    assert_eq!(p.settled().start_offset, 10);
    let acquired = p.acquire(0, "m1", &[r(10, 19)], 10, AcquireMode::BatchOptimized);
    assert_eq!(p.archive_gaps("m1", acquired, &[r(10, 19)]), []);
    assert_eq!(p.settled().start_offset, 20);
}

#[test]
fn a_gap_that_a_member_holds_or_that_is_settled_stays_as_it_is() {
    // 12 and 13 were accepted before.
    let state = vec![batch(12, 13, 1, BatchState::Acknowledged)];
    let mut p = SharePartition::new(config(100), settled(10, state), 1);
    assert_eq!(p.acquire(0, "m1", &[r(10, 10)], 10, AcquireMode::BatchOptimized), [got(10, 10, 1)]);
    // Compaction took 11 to 14 since: the accepted ones stay accepted, and no offset is named twice.
    assert!(p.skip_gaps(&[r(11, 14)]));
    let batches = vec![
        batch(10, 10, 1, BatchState::Available),
        batch(11, 11, 0, BatchState::Archived),
        batch(12, 13, 1, BatchState::Acknowledged),
        batch(14, 14, 0, BatchState::Archived),
    ];
    assert_eq!((p.settled().batches, p.next_fetch_offset()), (batches, 15));

    // Of a batch, only what came back is archived; the member may still acknowledge what it holds.
    let mut p = SharePartition::new(config(100), settled(0, vec![]), 1);
    assert_eq!(p.acquire(0, "m1", &[r(0, 2)], 10, AcquireMode::BatchOptimized), [got(0, 2, 1)]);
    p.acknowledge(0, "m1", &[ack(0, 0, vec![AckType::Release])]);
    p.all_written();
    assert!(p.skip_gaps(&[r(0, 2)]));
    assert_eq!((p.settled().start_offset, p.holders().len()), (1, 1));
    assert!(p.acknowledge(0, "m1", &[ack(1, 2, vec![AckType::Accept])]).iter().all(|o| o.error.is_none()));
    assert_eq!(p.settled().start_offset, 3);
}

#[test]
fn the_start_passes_a_gap_the_settled_state_did_not_name() {
    let state = vec![batch(15, 16, 1, BatchState::Available)];
    let mut p = SharePartition::new(config(100), settled(10, state), 1);
    assert!(p.skip_gaps(&[r(10, 14)]));
    assert_eq!((p.settled().start_offset, p.next_fetch_offset()), (15, 15));
}

#[test]
fn acquirable_offsets_are_those_an_acquisition_would_take() {
    let mut p = SharePartition::new(config(10), settled(0, vec![]), 1);
    assert_eq!((p.acquirable(0, 9), p.acquirable(4, 3), p.room(500), p.room(3)), (10, 0, 10, 3));
    p.acquire(0, "m1", &[r(0, 3), r(4, 7)], 8, AcquireMode::BatchOptimized);
    p.acknowledge(0, "m1", &[ack(2, 3, vec![AckType::Release]), ack(6, 6, vec![AckType::Accept])]);
    // 0, 1, 4, 5 and 7 are held, 2 and 3 came back, 6 is done, 8 and on are new.
    p.all_written();
    assert_eq!((p.acquirable(2, 7), p.acquirable(2, 9), p.acquirable(8, 9), p.room(500)), (2, 4, 2, 2));
    // With every lock used only what came back goes out.
    p.acquire(0, "m1", &[r(8, 9)], 2, AcquireMode::BatchOptimized);
    assert_eq!((p.acquirable(2, 20), p.room(500)), (2, 500));
    // Offsets a settled state left out count while they may still be fetched.
    let state = vec![batch(3, 4, 1, BatchState::Acknowledged), batch(7, 8, 1, BatchState::Available)];
    let p = SharePartition::new(config(100), settled(0, state), 1);
    assert_eq!((p.acquirable(0, 8), p.acquirable(0, 10)), (7, 9));
}

#[test]
fn a_fetch_reaches_past_the_end_only_with_a_free_lock() {
    let mut p = SharePartition::new(config(5), settled(0, vec![]), 1);
    p.acquire(0, "m1", &[r(0, 3)], 4, AcquireMode::BatchOptimized);
    assert_eq!(p.reach(), i64::MAX);
    p.acquire(0, "m1", &[r(4, 4)], 1, AcquireMode::BatchOptimized);
    assert_eq!(p.reach(), 4);
}

/// Kafka's `updateCacheAndOffsets`: the log start moved past the start offset.
#[test]
fn a_log_start_past_the_start_offset_moves_it_and_archives_what_fell_below() {
    // Nothing in flight: both ends go there.
    let mut p = SharePartition::new(ShareConfig::default(), settled(5, vec![]), 1);
    assert!(p.move_start(9));
    assert_eq!((p.settled().start_offset, p.next_fetch_offset()), (9, 9));
    assert!(!p.dirty(), "written with the next change, as in Kafka");
    assert!(!p.move_start(9) && !p.move_start(3), "never back");
    assert_eq!(p.settled().start_offset, 9);

    // What came back and lies below is archived, also where the log start cuts a batch in two.
    let state = vec![batch(0, 9, 2, BatchState::Available), batch(10, 19, 1, BatchState::Available)];
    let mut p = SharePartition::new(ShareConfig::default(), settled(0, state), 1);
    assert!(p.move_start(12));
    assert_eq!(p.next_fetch_offset(), 12);
    assert_eq!(p.settled().batches, [batch(12, 19, 1, BatchState::Available)]);
    assert_eq!(p.acquire(NOW, "m1", &[r(10, 19)], 500, AcquireMode::BatchOptimized), [got(12, 19, 2)]);
}

#[test]
fn a_start_offset_never_goes_back_when_what_lies_below_it_is_done() {
    let mut p = SharePartition::new(ShareConfig::default(), settled(0, vec![]), 1);
    p.acquire(NOW, "m1", &[r(0, 9)], 500, AcquireMode::BatchOptimized);
    assert!(p.move_start(15));
    assert_eq!(p.next_fetch_offset(), 15);
    // An acknowledgement of what is gone is taken and does nothing.
    assert_eq!(p.acknowledge(NOW, "m1", &[ack(0, 4, vec![AckType::Accept])]), [ok(0, 4)]);
    // The log batch that holds the log start begins below it: nothing deleted is handed out.
    assert_eq!(p.acquirable(15, 20), 6);
    assert_eq!(p.acquire(NOW, "m2", &[r(12, 20)], 500, AcquireMode::BatchOptimized), [got(15, 20, 1)]);
    // The locks on what is gone run out, or its member leaves: not available again, and the start stays.
    p.release_member("m1");
    assert_eq!((p.settled().start_offset, p.next_fetch_offset()), (15, 21));
    p.release_member("m2");
    p.all_written();
    assert_eq!((p.settled().start_offset, p.next_fetch_offset()), (15, 15));

    // The same with nothing new in between, for a batch kept whole and one kept per offset.
    for split in [false, true] {
        let mut p = SharePartition::new(ShareConfig::default(), settled(0, vec![]), 1);
        p.acquire(NOW, "m1", &[r(0, 9)], 500, AcquireMode::BatchOptimized);
        if split {
            assert_eq!(p.acknowledge(NOW, "m1", &[ack(5, 5, vec![AckType::Accept])]), [ok(5, 5)]);
        }
        assert!(p.move_start(15));
        p.release_member("m1");
        assert_eq!((p.settled().start_offset, p.next_fetch_offset()), (15, 15), "split {split}");
        assert_eq!(p.acquire(NOW, "m2", &[r(15, 15)], 500, AcquireMode::BatchOptimized), [got(15, 15, 1)]);
        assert_eq!(p.acknowledge(NOW, "m2", &[ack(15, 15, vec![AckType::Accept])]), [ok(15, 15)]);
        assert_eq!((p.settled().start_offset, p.settled().batches.len()), (16, 0), "split {split}");
    }
}

#[test]
fn a_log_start_past_a_gap_of_the_settled_state_moves_the_gap_too() {
    // 0 to 9 were never named: fetched first, unless the log start passes them.
    let state = || vec![batch(10, 14, 1, BatchState::Acknowledged), batch(20, 24, 1, BatchState::Available)];
    let mut p = SharePartition::new(ShareConfig::default(), settled(0, state()), 1);
    assert_eq!(p.next_fetch_offset(), 0);
    assert!(p.move_start(5));
    assert_eq!((p.settled().start_offset, p.next_fetch_offset()), (5, 5));
    assert!(p.move_start(12));
    assert_eq!(p.next_fetch_offset(), 15, "past what is done, into the next gap");
    assert!(p.move_start(22));
    assert_eq!(p.next_fetch_offset(), 22);
}

/// Whatever members and the log do: the start never goes back, nothing below the log start is handed out, and once
/// moved there is always something at or past the log start to fetch next.
#[test]
fn a_moving_log_start_keeps_the_rules_under_random_changes() {
    for seed in 0..400u64 {
        let mut x = seed.wrapping_mul(0x9e37_79b9_7f4a_7c15) | 1;
        let mut below = move |n: i64| {
            x ^= x << 13;
            x ^= x >> 7;
            x ^= x << 17;
            (x % n as u64) as i64
        };
        let state = vec![batch(3, 6, 1, BatchState::Available), batch(9, 12, 1, BatchState::Acknowledged)];
        let mut p = SharePartition::new(config(40), settled(0, if seed % 2 == 0 { state } else { vec![] }), 1);
        let (mut log_start, mut now, mut start) = (0, NOW, 0);
        let mut held: Vec<(String, i64, i64)> = Vec::new();
        for _ in 0..120 {
            now += below(2_000) as u64;
            p.tick(now);
            match below(5) {
                0 => log_start += below(6),
                1 if !held.is_empty() => {
                    let (m, first, last) = held.swap_remove(below(held.len() as i64) as usize);
                    let first = first + below(last - first + 1);
                    let ty = if below(3) == 0 { AckType::Release } else { AckType::Accept };
                    p.acknowledge(now, &m, &[ack(first, last, vec![ty])]);
                }
                2 => p.release_member(&format!("m{}", below(3))),
                _ => {
                    // A fetch, as the node makes one, once what came back is written.
                    p.all_written();
                    if p.next_fetch_offset() < log_start {
                        assert!(p.move_start(log_start), "seed {seed}");
                    }
                    if !p.can_acquire() {
                        continue;
                    }
                    let next = p.next_fetch_offset();
                    assert!(next >= log_start, "seed {seed}: {next} < {log_start}");
                    // Log batches of four offsets; the read starts with the one that holds the offset.
                    let from = next / 4 * 4;
                    let fetched: Vec<Range> = (0..3).map(|i| r(from + 4 * i, from + 4 * i + 3)).collect();
                    let m = format!("m{}", below(3));
                    let mode = if below(2) == 0 { AcquireMode::BatchOptimized } else { AcquireMode::RecordLimit };
                    let could = p.acquirable(next, from + 11);
                    let got = p.acquire(now, &m, &fetched, 1 + below(12) as u32, mode);
                    assert!(!got.is_empty() && could > 0, "seed {seed}: nothing at {next}, {could} acquirable");
                    assert!(got.iter().all(|a| a.first >= log_start), "seed {seed}: {got:?} below {log_start}");
                    held.extend(got.iter().map(|a| (m.clone(), a.first, a.last)));
                }
            }
            let s = p.settled();
            assert!(s.start_offset >= start, "seed {seed}: the start went back from {start} to {}", s.start_offset);
            assert!(s.batches.iter().all(|b| b.first >= s.start_offset), "seed {seed}: {s:?}");
            start = s.start_offset;
        }
    }
}

/// Offsets 0 to 9 rejected by a member of a group with a dead-letter topic, in two batches.
fn archiving() -> SharePartition {
    let mut p = SharePartition::new(with_dlq(), settled(0, vec![]), 0);
    p.acquire(NOW, "m1", &[r(0, 4)], 500, AcquireMode::BatchOptimized);
    p.acquire(NOW, "m1", &[r(5, 9)], 500, AcquireMode::BatchOptimized);
    p.acknowledge(NOW, "m1", &[ack(0, 4, vec![AckType::Reject]), ack(5, 9, vec![AckType::Reject])]);
    p.mark_persisted();
    p
}

#[test]
fn letters_done_are_archived_and_free_their_locks() {
    let mut p = archiving();
    p.archive_done(0, 9);
    assert!(p.dirty());
    assert_eq!(p.settled(), settled(10, vec![]));
    // A part, across two batches: the start follows what is done, the rest stays.
    let mut p = archiving();
    p.archive_done(3, 6);
    assert_eq!(
        p.settled().batches,
        [
            batch(0, 2, 1, BatchState::Archiving),
            batch(3, 4, 1, BatchState::Archived),
            batch(5, 6, 1, BatchState::Archived),
            batch(7, 9, 1, BatchState::Archiving)
        ]
    );
    p.archive_done(0, 2);
    assert_eq!(p.settled(), settled(7, vec![batch(7, 9, 1, BatchState::Archiving)]));
    p.archive_done(7, 9);
    assert_eq!(p.settled(), settled(10, vec![]));
}

#[test]
fn letters_done_change_no_record_in_another_state() {
    let mut p = SharePartition::new(with_dlq(), settled(0, vec![]), 0);
    p.acquire(NOW, "m1", &[r(0, 4)], 500, AcquireMode::BatchOptimized);
    p.acknowledge(NOW, "m1", &[ack(1, 1, vec![AckType::Release]), ack(2, 2, vec![AckType::Reject])]);
    p.mark_persisted();
    let before = p.settled();
    p.archive_done(10, 20);
    p.archive_done(0, 1);
    p.archive_done(3, 4);
    assert!(!p.dirty());
    assert_eq!(p.settled(), before);
    p.archive_done(0, 4);
    assert_eq!(p.holders().len(), 1, "still held: {:?}", p.settled());
    p.all_written();
    assert_eq!(p.next_fetch_offset(), 1, "still available");
}

#[test]
fn letters_the_log_start_passed_do_not_hold_the_group_back() {
    let mut p = archiving();
    p.move_start(7);
    p.archive_done(0, 9);
    assert_eq!(p.settled(), settled(10, vec![]));
    assert_eq!(p.acquire(NOW, "m1", &[r(10, 10)], 500, AcquireMode::BatchOptimized), vec![got(10, 10, 1)]);
}
