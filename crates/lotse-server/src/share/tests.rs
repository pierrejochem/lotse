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
