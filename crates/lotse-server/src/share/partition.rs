//! The share partition: Kafka 4.4.0's `SharePartition`, acquiring side.

use std::collections::BTreeMap;

use super::{AcquireMode, Acquired, BatchState, Range, Settled, ShareConfig, StateBatch};

/// The state of an offset, or of a whole batch whose offsets share one,
/// Kafka's `InFlightState`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct Record {
    pub(super) state: BatchState,
    /// Deliveries so far, the one under way included while acquired.
    pub(super) delivery_count: u16,
    /// The member holding it while acquired.
    pub(super) member: Option<String>,
    /// When its lock runs out, on the caller's clock, while acquired.
    pub(super) lock_deadline_ms: Option<u64>,
}

impl Record {
    fn settled(state: BatchState, delivery_count: u16) -> Record {
        Record { state, delivery_count, member: None, lock_deadline_ms: None }
    }

    fn acquired(delivery_count: u16, member: &str, deadline_ms: u64) -> Record {
        Record {
            state: BatchState::Acquired,
            delivery_count,
            member: Some(member.to_string()),
            lock_deadline_ms: Some(deadline_ms),
        }
    }

    fn is_available(&self) -> bool {
        self.state == BatchState::Available
    }

    /// Acquires an available record for `member`, raising its delivery count.
    fn acquire(&mut self, member: &str, deadline_ms: u64) {
        debug_assert!(self.is_available());
        *self = Record::acquired(self.delivery_count.saturating_add(1), member, deadline_ms);
    }

    /// The state that is written down. An acquisition never is: a failover
    /// treats it as a lock that ran out, which is what Kafka does when a
    /// lock times out (`releaseAcquisitionLockOnTimeout`: available again
    /// with the delivery count kept, archived, or archiving with a
    /// dead-letter topic, once it reached the limit).
    ///
    /// This only matters when something writes the settled state between
    /// the acquisition and the failover. Kafka writes nothing on acquiring,
    /// and neither does Lotse: a failover before any write loses the
    /// delivery, and the record goes out again with the count of the last
    /// write (or as new, if no write named it), as in Kafka. Repeated
    /// failovers with no write between them may therefore deliver a record
    /// more often than the limit. What a write does carry, it carries with
    /// the delivery made counted, where Kafka's own writes after an
    /// acquisition would keep its count only if an acknowledgement or a
    /// release changed it.
    fn settled_state(&self, config: &ShareConfig) -> (BatchState, u16) {
        match self.state {
            BatchState::Acquired if self.delivery_count >= config.delivery_limit => {
                let state = if config.dlq.is_some() { BatchState::Archiving } else { BatchState::Archived };
                (state, self.delivery_count)
            }
            BatchState::Acquired => (BatchState::Available, self.delivery_count),
            state => (state, self.delivery_count),
        }
    }
}

/// The offsets of a batch in flight: one state for all, or one each once
/// they differ (Kafka's `batchState` and `offsetState`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) enum States {
    Whole(Record),
    PerOffset(BTreeMap<i64, Record>),
}

/// A batch in flight, Kafka's `InFlightBatch`: offsets `first..=last` as one
/// fetch acquired them, or as the settled state named them.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct Batch {
    pub(super) first: i64,
    pub(super) last: i64,
    pub(super) states: States,
}

impl Batch {
    /// Keeps a state per offset from now on.
    fn split(&mut self) {
        if let States::Whole(record) = &self.states {
            let offsets = (self.first..=self.last).map(|o| (o, record.clone())).collect();
            self.states = States::PerOffset(offsets);
        }
    }

    /// Whether the batch is available as a whole.
    fn whole_available(&self) -> bool {
        matches!(&self.states, States::Whole(r) if r.is_available())
    }
}

/// Offsets read from the settled state whose records were never named in
/// it: they may hold records to deliver, so they are fetched before
/// anything past the end offset. Kafka's `GapWindow`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct GapWindow {
    /// The end offset when the state was read; the window holds only while
    /// the end offset has not moved past it.
    end_offset: i64,
    /// The first offset that may still lie in a gap.
    gap_start: i64,
}

/// A share group's state on one partition, held by the partition's leader.
#[derive(Debug, Clone)]
pub(crate) struct SharePartition {
    config: ShareConfig,
    /// The leader epoch of the partition this state belongs to.
    leader_epoch: i32,
    state_epoch: i32,
    /// The share-partition start offset (SPSO).
    start: i64,
    /// The share-partition end offset (SPEO): the last offset in flight, or
    /// the start while nothing is.
    end: i64,
    /// Batches in flight by first offset, not overlapping.
    batches: BTreeMap<i64, Batch>,
    gap: Option<GapWindow>,
}

/// Kafka's `MINIMUM_THROTTLE_RECORDS_DELIVERY_LIMIT`.
const MIN_THROTTLE_LIMIT: u16 = 2;

impl SharePartition {
    /// A share partition starting from what was written down. The start
    /// offset must be resolved already (`share.auto.offset.reset` is the
    /// caller's), and the batches are in order and do not overlap, as
    /// [`settled`](Self::settled) writes them. Nothing is acquired.
    pub(crate) fn new(config: ShareConfig, settled: Settled, leader_epoch: i32) -> SharePartition {
        let start = settled.start_offset;
        let mut batches = BTreeMap::new();
        let mut gap_start = None;
        let mut previous_last = start - 1;
        for b in settled.batches {
            // Kafka refuses such a state; ours is written only by `settled`,
            // which never makes one, so a bad batch is dropped, not trusted.
            if b.first < start || b.last < b.first || b.first <= previous_last {
                debug_assert!(false, "a settled batch out of order: {b:?} after {previous_last}");
                continue;
            }
            if gap_start.is_none() && b.first > previous_last + 1 {
                gap_start = Some(previous_last + 1);
            }
            previous_last = b.last;
            // An acquired state is never written; read one as available.
            let state = if b.state == BatchState::Acquired { BatchState::Available } else { b.state };
            batches.insert(
                b.first,
                Batch { first: b.first, last: b.last, states: States::Whole(Record::settled(state, b.delivery_count)) },
            );
        }
        let mut partition = SharePartition {
            config,
            leader_epoch,
            state_epoch: settled.state_epoch,
            start,
            end: start,
            batches,
            gap: None,
        };
        if let Some((_, last)) = partition.batches.last_key_value() {
            partition.end = last.last;
            partition.gap = gap_start.map(|gap_start| GapWindow { end_offset: partition.end, gap_start });
            partition.advance_start();
        }
        partition
    }

    /// The partition leader epoch this state was built under.
    pub(crate) fn leader_epoch(&self) -> i32 {
        self.leader_epoch
    }

    /// The offset the next fetch for this group reads from: the first
    /// available record in flight (or the first gap of the settled state),
    /// else the offset after the end. Kafka's `nextFetchOffset`, computed
    /// each time instead of cached behind its `findNextFetchOffset` flag.
    pub(crate) fn next_fetch_offset(&self) -> i64 {
        let Some((_, last)) = self.batches.last_key_value() else {
            return self.end;
        };
        if self.start > last.last {
            return self.end;
        }
        let gap_active = self.gap_active();
        let mut gap_start = self.gap.map_or(-1, |g| g.gap_start);
        for (&first, batch) in &self.batches {
            if gap_active {
                if first > gap_start {
                    return gap_start;
                }
                // A gap already behind this batch is natural: no data there.
                gap_start = gap_start.max(batch.last + 1);
            }
            match &batch.states {
                States::Whole(r) if r.is_available() => return batch.first,
                States::Whole(_) => {}
                States::PerOffset(offsets) => {
                    if let Some((&o, _)) = offsets.iter().find(|(_, r)| r.is_available()) {
                        return o;
                    }
                }
            }
        }
        self.end + 1
    }

    /// Acquires for `member` what a fetch returned (the log's batches, in
    /// order): available records in flight and new ones past the end, at
    /// most `max_records` of them (by whole log batches in batch-optimized
    /// mode) and never past `max_record_locks` in flight. Kafka's `acquire`.
    pub(crate) fn acquire(
        &mut self,
        now_ms: u64,
        member: &str,
        fetched: &[Range],
        max_records: u32,
        mode: AcquireMode,
    ) -> Vec<Acquired> {
        // The log's batches are in order and each first <= last. Should a
        // caller pass anything else, the bad ranges are skipped rather than
        // trusted: an inverted range would make the offset ranges below
        // panic.
        let fetched = well_formed(fetched);
        let fetched = fetched.as_slice();
        let (Some(first_batch), Some(last_batch)) = (fetched.first(), fetched.last()) else {
            return Vec::new();
        };
        if max_records == 0 || last_batch.last < self.start {
            return Vec::new();
        }
        let deadline = now_ms.saturating_add(u64::from(self.config.lock_duration_ms));
        let record_limit = mode == AcquireMode::RecordLimit;
        // The log returns the batch that holds the fetch offset whole, so the
        // first batch starts at or below it; that is all the in-flight cut
        // needs, since it never reaches past the end offset with it.
        let (last_to_acquire, mut max) = self.limits(first_batch.first, max_records, last_batch.last);
        if max <= 0 {
            return Vec::new();
        }

        let fetch_first = first_batch.first;
        let mut base = fetch_first;
        match self.batches.range(..=base).next_back() {
            None => base = base.max(self.start),
            // The fetch starts inside a batch in flight: work on that batch's
            // boundaries.
            Some((&key, floor)) if floor.last >= base => base = key,
            Some(_) => {}
        }
        let low = fetch_first.min(base);
        if low > last_to_acquire {
            return Vec::new();
        }
        let keys: Vec<i64> = self.batches.range(low..=last_to_acquire).map(|(&k, _)| k).collect();
        if keys.is_empty() {
            return self.acquire_new(member, fetched, record_limit, base, last_to_acquire, max, deadline).0;
        }
        let sub_last = self.batches[keys.last().expect("not empty")].last;

        let mut result = Vec::new();
        let mut count: i64 = 0;
        let mut gap_start = base;
        for key in keys {
            if count >= max {
                break;
            }
            if self.gap_active() {
                if gap_start < key {
                    let (got, n) =
                        self.acquire_new(member, fetched, record_limit, gap_start, key - 1, max - count, deadline);
                    result.extend(got);
                    count += n;
                }
                gap_start = self.batches[&key].last + 1;
                if count >= max {
                    break;
                }
            }
            let remaining = max - count;
            let throttle = self.should_throttle(key, fetch_first, last_to_acquire);
            let batch = self.batches.get_mut(&key).expect("key from the map");
            let full_match = batch.first >= fetch_first && batch.last <= last_to_acquire;
            let record_limit_subset = record_limit && batch.last - batch.first + 1 > remaining;
            // A batch near its delivery limit goes out alone, so one bad
            // record does not archive the records around it.
            if throttle && count > 0 {
                max = 0;
                break;
            }
            let per_offset = matches!(batch.states, States::PerOffset(_));
            if !full_match || per_offset || record_limit_subset || throttle {
                if !per_offset {
                    // Splitting is only worth it when the batch is available.
                    if !batch.whole_available() {
                        continue;
                    }
                    batch.split();
                }
                let n = acquire_subset(
                    &self.config,
                    member,
                    record_limit,
                    remaining,
                    fetch_first,
                    last_to_acquire,
                    batch,
                    deadline,
                    &mut result,
                );
                count += n;
                if throttle && n > 0 {
                    max = 0;
                    break;
                }
                continue;
            }
            let States::Whole(record) = &mut batch.states else {
                unreachable!("per-offset batches went above");
            };
            if !record.is_available() {
                continue;
            }
            record.acquire(member, deadline);
            result.push(Acquired { first: batch.first, last: batch.last, delivery_count: record.delivery_count });
            count += batch.last - batch.first + 1;
        }

        // What the fetch holds past the batches in flight is new.
        if count < max && sub_last < last_to_acquire {
            let (got, _) =
                self.acquire_new(member, fetched, record_limit, sub_last + 1, last_to_acquire, max - count, deadline);
            result.extend(got);
        }
        if let Some(last) = result.last() {
            self.update_gap(last.last + 1);
        }
        result
    }

    /// What is written down: the start offset, the state epoch and every
    /// offset in flight at or above the start, each acquisition as if its
    /// lock had run out (see `Record::settled_state`). Runs of offsets
    /// within a batch that share a state are one batch. Only what a write
    /// of this persists survives a failover; acquisitions made since the
    /// last write are lost with their delivery counts.
    pub(crate) fn settled(&self) -> Settled {
        let mut out: Vec<StateBatch> = Vec::new();
        let push = |out: &mut Vec<StateBatch>, first: i64, last: i64, (state, delivery_count): (BatchState, u16)| {
            let first = first.max(self.start);
            if last < first {
                return;
            }
            out.push(StateBatch { first, last, delivery_count, state });
        };
        for batch in self.batches.values() {
            match &batch.states {
                States::Whole(r) => push(&mut out, batch.first, batch.last, r.settled_state(&self.config)),
                States::PerOffset(offsets) => {
                    let mut run: Option<(i64, i64, (BatchState, u16))> = None;
                    for (&o, r) in offsets {
                        let s = r.settled_state(&self.config);
                        match &mut run {
                            Some((_, last, rs)) if *last + 1 == o && *rs == s => *last = o,
                            _ => {
                                if let Some((f, l, rs)) = run.take() {
                                    push(&mut out, f, l, rs);
                                }
                                run = Some((o, o, s));
                            }
                        }
                    }
                    if let Some((f, l, rs)) = run {
                        push(&mut out, f, l, rs);
                    }
                }
            }
        }
        Settled { start_offset: self.start, state_epoch: self.state_epoch, batches: out }
    }

    /// Whether the settled state's gaps are still to be fetched.
    fn gap_active(&self) -> bool {
        self.gap.is_some_and(|g| g.end_offset == self.end)
    }

    /// Narrows the gap window once offsets up to `offset` were acquired;
    /// gone once the end offset moved past it. Kafka's
    /// `maybeUpdatePersisterGapWindowStartOffset`.
    fn update_gap(&mut self, offset: i64) {
        if let Some(gap) = &mut self.gap {
            if gap.end_offset == self.end && offset <= gap.end_offset {
                gap.gap_start = offset;
            } else {
                self.gap = None;
            }
        }
    }

    /// The last offset to acquire and the most records to acquire, so that
    /// no more than `max_record_locks` offsets are in flight. Kafka's
    /// `lastOffsetAndMaxRecordsToAcquire`.
    fn limits(&self, fetch_offset: i64, max_records: u32, last_offset: i64) -> (i64, i64) {
        let in_flight = if self.batches.is_empty() { 0 } else { self.end - self.start + 1 };
        let max_records = i64::from(max_records);
        let mut max = max_records.min(i64::from(self.config.max_record_locks) - in_flight);
        let mut last = last_offset;
        // At the limit a fetch may still take records in flight that came
        // back, but nothing past the end offset.
        if max <= 0 && fetch_offset <= self.end {
            max = max_records.min(self.end - fetch_offset + 1);
            last = last_offset.min(self.end);
        }
        (last, max)
    }

    /// Kafka's `shouldThrottleRecordsDelivery`: whether an available record
    /// of the batch within the request has reached half the delivery limit.
    fn should_throttle(&self, key: i64, first: i64, last: i64) -> bool {
        let limit = throttle_limit(self.config.delivery_limit);
        match &self.batches[&key].states {
            States::Whole(r) => r.is_available() && r.delivery_count >= limit,
            States::PerOffset(_) if first > last => false,
            States::PerOffset(offsets) => {
                offsets
                    .range(first..=last)
                    .filter(|(_, r)| r.is_available())
                    .map(|(_, r)| r.delivery_count)
                    .max()
                    .unwrap_or(0)
                    >= limit
            }
        }
    }

    /// Acquires offsets `first..=last` that are not in flight yet as one new
    /// batch, at most `max` records (a whole log batch beyond it in
    /// batch-optimized mode). Returns what was acquired and how many
    /// offsets. Kafka's `acquireNewBatchRecords` and `createBatches`, with
    /// no splitting by the request's batch size.
    #[allow(clippy::too_many_arguments)]
    fn acquire_new(
        &mut self,
        member: &str,
        fetched: &[Range],
        record_limit: bool,
        first: i64,
        last: i64,
        max: i64,
        deadline: u64,
    ) -> (Vec<Acquired>, i64) {
        let mut first_acquired = first;
        // Everything in flight was settled and removed: the end offset is
        // where the next new record is.
        if self.batches.is_empty() && self.end > first_acquired {
            first_acquired = self.end;
        }
        let mut last_acquired = last;
        if max < last_acquired - first_acquired + 1 {
            last_acquired = last_of_batch_holding(fetched, first_acquired + max - 1);
            if self.gap_active() && last_acquired > last {
                last_acquired = last;
            }
        }
        // Never into a batch already in flight (Kafka relies on its callers
        // for this).
        if let Some((&next, _)) = self.batches.range(first_acquired..).next() {
            last_acquired = last_acquired.min(next - 1);
        }
        if last_acquired < first_acquired {
            return (Vec::new(), 0);
        }

        let len = last_acquired - first_acquired + 1;
        let (states, acquired_last) = if record_limit && len > max {
            // Only `max` records go out; the rest of the log batch stays in
            // the same batch, available and not yet delivered.
            let cut = first_acquired + max - 1;
            let offsets = (first_acquired..=last_acquired)
                .map(|o| {
                    let r = if o <= cut {
                        Record::acquired(1, member, deadline)
                    } else {
                        Record::settled(BatchState::Available, 0)
                    };
                    (o, r)
                })
                .collect();
            (States::PerOffset(offsets), cut)
        } else {
            (States::Whole(Record::acquired(1, member, deadline)), last_acquired)
        };
        self.batches.insert(first_acquired, Batch { first: first_acquired, last: last_acquired, states });
        if self.batches.first_key_value().is_some_and(|(&k, _)| k == first_acquired) {
            self.start = first_acquired;
        }
        // A gap filled below the end leaves the end where it is.
        if last_acquired > self.end {
            self.end = last_acquired;
        }
        self.update_gap(acquired_last + 1);
        (
            vec![Acquired { first: first_acquired, last: acquired_last, delivery_count: 1 }],
            acquired_last - first_acquired + 1,
        )
    }

    /// Moves the start offset past every offset at its head that is done,
    /// and drops batches wholly behind it. Kafka's
    /// `maybeUpdateCachedStateAndOffsets`.
    pub(super) fn advance_start(&mut self) -> bool {
        if !self.can_move_start() {
            return false;
        }
        let Some(last_done) = self.last_done_offset() else {
            return false;
        };
        let last_cached = self.batches.last_key_value().expect("can_move_start saw batches").1.last;
        if last_done == last_cached {
            self.start = last_cached + 1;
            self.end = last_cached + 1;
            self.batches.clear();
            return true;
        }
        let (&floor_key, floor) = self.batches.range(..=last_done).next_back().expect("last_done lies in a batch");
        let remove_through = if last_done == floor.last {
            let higher = *self.batches.range(last_done + 1..).next().expect("not the last batch").0;
            self.start = self.start.max(higher);
            if self.gap_active() {
                // A gap after the done offsets may still hold records.
                self.start = self.start.min(self.gap.expect("active").gap_start);
            }
            Some(floor_key)
        } else {
            // Done up to the middle of a batch: the batch stays until all of
            // it is.
            self.start = self.start.max(last_done + 1);
            self.batches.range(..floor_key).next_back().map(|(&k, _)| k)
        };
        if let Some(through) = remove_through {
            self.batches = self.batches.split_off(&(through + 1));
        }
        true
    }

    /// Kafka's `canMoveStartOffset`: the start offset is in flight and done.
    fn can_move_start(&self) -> bool {
        let Some((_, batch)) = self.batches.range(..=self.start).next_back() else {
            // A gap at the start: it may hold records still to deliver.
            return false;
        };
        match &batch.states {
            States::Whole(r) => r.state.is_terminal(),
            States::PerOffset(offsets) => offsets.get(&self.start).is_some_and(|r| r.state.is_terminal()),
        }
    }

    /// The last offset of the run of done offsets at the head of what is in
    /// flight. Kafka's `findLastOffsetAcknowledged`.
    fn last_done_offset(&self) -> Option<i64> {
        let gap = if self.gap_active() { self.gap.map(|g| g.gap_start) } else { None };
        let mut last_done = None;
        for batch in self.batches.values() {
            if gap.is_some_and(|g| batch.last >= g) {
                return last_done;
            }
            match &batch.states {
                States::Whole(r) => {
                    if !r.state.is_terminal() {
                        return last_done;
                    }
                    last_done = Some(batch.last);
                }
                States::PerOffset(offsets) => {
                    for (&o, r) in offsets {
                        if !r.state.is_terminal() {
                            return last_done;
                        }
                        last_done = Some(o);
                    }
                }
            }
        }
        last_done
    }
}

/// The fetched ranges that are well formed: each first <= last and after the
/// last one kept.
fn well_formed(fetched: &[Range]) -> Vec<Range> {
    let mut kept: Vec<Range> = Vec::with_capacity(fetched.len());
    for &range in fetched {
        if range.first <= range.last && kept.last().is_none_or(|k| range.first > k.last) {
            kept.push(range);
        }
    }
    kept
}

/// Kafka's `throttleRecordsDeliveryLimit`: half the delivery limit, rounded
/// up, at least 2.
fn throttle_limit(delivery_limit: u16) -> u16 {
    MIN_THROTTLE_LIMIT.max(delivery_limit.div_ceil(2))
}

/// The last offset of the fetched batch that holds `offset`, or `offset`
/// itself if none does. Kafka's `lastOffsetFromBatchWithRequestOffset`.
fn last_of_batch_holding(fetched: &[Range], offset: i64) -> i64 {
    match fetched.iter().take_while(|b| b.first <= offset).last() {
        Some(b) if offset <= b.last => b.last,
        _ => offset,
    }
}

/// Acquires the available offsets of a per-offset batch within
/// `first..=last`, at most `max` in record-limit mode, and one alone when it
/// is on its last delivery. Returns how many. Kafka's
/// `acquireSubsetBatchRecords`.
#[allow(clippy::too_many_arguments)]
fn acquire_subset(
    config: &ShareConfig,
    member: &str,
    record_limit: bool,
    max: i64,
    first: i64,
    last: i64,
    batch: &mut Batch,
    deadline: u64,
    result: &mut Vec<Acquired>,
) -> i64 {
    let States::PerOffset(offsets) = &mut batch.states else {
        unreachable!("split before");
    };
    if first > last {
        return 0;
    }
    let limit = config.delivery_limit;
    let throttle = throttle_limit(limit);
    let size = offsets.len();
    let mut throttled_max: Option<i64> = None;
    let mut count: i64 = 0;
    let mut got: Vec<Acquired> = Vec::new();
    for (&o, r) in offsets.range_mut(first..=last) {
        if !r.is_available() {
            continue;
        }
        // A record on its last delivery goes in a fetch of its own.
        if limit > 2 && r.delivery_count == limit - 1 && count > 0 {
            break;
        }
        // Past half the limit, ever fewer records per fetch, halved with
        // each delivery, to isolate a record that keeps failing.
        if r.delivery_count >= throttle && throttled_max.is_none() {
            let shift = u32::from(r.delivery_count - throttle + 1);
            throttled_max = Some((size.checked_shr(shift).unwrap_or(0) as i64).max(1));
        }
        r.acquire(member, deadline);
        got.push(Acquired { first: o, last: o, delivery_count: r.delivery_count });
        count += 1;
        if r.delivery_count == limit && limit > 2 {
            break;
        }
        if record_limit && count == max {
            break;
        }
        if throttled_max == Some(count) {
            break;
        }
    }
    // Neighbouring offsets with one count are one run, as Kafka's
    // `accumulateAcquiredRecords` makes them.
    let mut runs: Vec<Acquired> = Vec::new();
    for a in got {
        match runs.last_mut() {
            Some(run) if run.last + 1 == a.first && run.delivery_count == a.delivery_count => run.last = a.last,
            _ => runs.push(a),
        }
    }
    result.extend(runs);
    count
}
