//! The share partition: Kafka 4.4.0's `SharePartition`.

use std::collections::{BTreeMap, BTreeSet};

use super::{
    AckBatch, AckOutcome, AckType, AcquireMode, Acquired, Archive, ArchiveCause, Ask, BatchState, Expired, Range,
    Settled, ShareConfig, ShareError, StateBatch,
};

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
    /// While available: the write that says so, until it succeeded
    /// ([`SharePartition::written`]). Nobody gets the record before.
    unwritten: Option<u64>,
}

impl Record {
    fn settled(state: BatchState, delivery_count: u16) -> Record {
        Record { state, delivery_count, member: None, lock_deadline_ms: None, unwritten: None }
    }

    fn acquired(delivery_count: u16, member: &str, deadline_ms: u64) -> Record {
        Record {
            state: BatchState::Acquired,
            delivery_count,
            member: Some(member.to_string()),
            lock_deadline_ms: Some(deadline_ms),
            unwritten: None,
        }
    }

    /// Whether a fetch may acquire it: it is available, and that is written.
    /// Kafka's `hasOngoingStateTransition` keeps a record that is given back
    /// from others until then too. A failover then forgets at most one
    /// delivery of a record, the one under way: without it, a record
    /// delivered and given back again and again while the coordinator
    /// cannot be reached would come from the next leader as if none of that
    /// had happened. (Kafka does not wait after a lock that ran out.)
    fn is_available(&self) -> bool {
        self.state == BatchState::Available && self.unwritten.is_none()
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
    /// Lock deadlines as `(deadline, first, last)`, Kafka's acquisition
    /// lock timer tasks. An entry whose offsets no longer hold that
    /// deadline (acknowledged, released, renewed) is stale and ignored when
    /// it comes due; the record keeps its own deadline, which decides.
    timers: BTreeSet<(u64, i64, i64)>,
    /// Records that went into archiving and are not yet taken by
    /// [`take_archiving`](Self::take_archiving).
    archiving: Vec<Archive>,
    /// Whether the settled state changed since the last
    /// [`mark_persisted`](Self::mark_persisted).
    dirty: bool,
    /// Records given up and not yet taken by
    /// [`take_given_up`](Self::take_given_up).
    given_up: u64,
    /// How many writes were made of the state, the last of them possibly
    /// still on its way.
    writes: u64,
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
        let mut archiving = Vec::new();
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
            if state == BatchState::Archiving {
                // The write to the dead-letter topic may not have happened:
                // it is done again, the cause inferred from the count as
                // Kafka's `maybeResumeDlqArchiving` does (it is not written).
                let cause = if b.delivery_count >= config.delivery_limit {
                    ArchiveCause::DeliveryLimit
                } else {
                    ArchiveCause::Rejected
                };
                archiving.push(Archive { first: b.first, last: b.last, delivery_count: b.delivery_count, cause });
            }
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
            timers: BTreeSet::new(),
            archiving,
            dirty: false,
            given_up: 0,
            writes: 0,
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

    /// The state epoch this state was loaded with: another one held by the
    /// coordinator means it was altered or deleted since.
    pub(crate) fn state_epoch(&self) -> i32 {
        self.state_epoch
    }

    /// The group's settings in force here.
    pub(crate) fn config(&self) -> &ShareConfig {
        &self.config
    }

    /// Takes the group's changed settings, Kafka's reaction to a group
    /// config change: what is acquired from now on gets the new lock
    /// duration and counts against the new limits, and a record that comes
    /// back is judged by the new delivery limit. Locks already running keep
    /// their deadlines, as in Kafka.
    pub(crate) fn set_config(&mut self, config: ShareConfig) {
        self.config = config;
    }

    /// The members that hold acquired records here.
    pub(crate) fn holders(&self) -> BTreeSet<String> {
        let mut holders = BTreeSet::new();
        let mut note = |r: &Record| {
            if r.state == BatchState::Acquired
                && let Some(m) = &r.member
                && !holders.contains(m)
            {
                holders.insert(m.clone());
            }
        };
        for batch in self.batches.values() {
            match &batch.states {
                States::Whole(r) => note(r),
                States::PerOffset(offsets) => offsets.values().for_each(&mut note),
            }
        }
        holders
    }

    /// Whether nothing at or past the start offset is in flight: the end
    /// offset is then the next new one, else the one after it is. Batches
    /// the log start passed may still be held ([`move_start`](Self::move_start)).
    fn idle(&self) -> bool {
        self.batches.last_key_value().is_none_or(|(_, last)| last.last < self.start)
    }

    /// The offset the next fetch for this group reads from: the first
    /// available record in flight (or the first gap of the settled state),
    /// else the offset after the end. Kafka's `nextFetchOffset`, computed
    /// each time instead of cached behind its `findNextFetchOffset` flag.
    pub(crate) fn next_fetch_offset(&self) -> i64 {
        if self.idle() {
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

    /// Whether a fetch may get anything here: a record in flight came back,
    /// or fewer than `max_record_locks` are in flight. Kafka's
    /// `canAcquireRecords`, asked before the log is read.
    pub(crate) fn can_acquire(&self) -> bool {
        self.next_fetch_offset() != self.end + 1 || self.in_flight() < i64::from(self.config.max_record_locks)
    }

    /// How many records one acquisition of at most `max_records` hands out at most, by the locks that are free
    /// ([`limits`](Self::limits)); with none free, only what came back can go out, whatever its number.
    pub(crate) fn room(&self, max_records: i64) -> i64 {
        let free = i64::from(self.config.max_record_locks) - self.in_flight();
        if free > 0 { max_records.min(free) } else { max_records }
    }

    /// The last offset a fetch may acquire: with no free lock, nothing past the end offset.
    pub(crate) fn reach(&self) -> i64 {
        if self.in_flight() < i64::from(self.config.max_record_locks) { i64::MAX } else { self.end }
    }

    /// How many of the offsets `first..=last`, at or after the next fetch
    /// offset, a fetch may acquire: those that came back, those the settled
    /// state left out while its gaps are still open, and new ones while
    /// there are locks for them.
    pub(crate) fn acquirable(&self, first: i64, last: i64) -> i64 {
        if first > last {
            return 0;
        }
        let new = in_range(self.end + i64::from(!self.idle()), i64::MAX, first, last);
        let mut n = if self.reach() == i64::MAX { new } else { 0 };
        let floor = self.batches.range(..=first).next_back().map_or(first, |(&k, _)| k);
        let mut covered = new;
        for b in self.batches.range(floor..=last).map(|(_, b)| b) {
            let within = in_range(b.first, b.last, first, last);
            covered += within;
            n += match &b.states {
                States::Whole(r) if r.is_available() => within,
                States::Whole(_) => 0,
                States::PerOffset(_) if within == 0 => 0,
                States::PerOffset(offsets) => {
                    offsets.range(first..=last).filter(|(_, r)| r.is_available()).count() as i64
                }
            };
        }
        if self.gap_active() { n + (last - first + 1 - covered).max(0) } else { n }
    }

    /// The offsets from the start to the end, Kafka's `numInFlightRecords`.
    pub(crate) fn in_flight(&self) -> i64 {
        if self.idle() { 0 } else { self.end - self.start + 1 }
    }

    /// Acquires for `member` what a fetch returned (the log's batches, in
    /// order): available records in flight and new ones past the end, at
    /// most `max_records` of them (by whole log batches in batch-optimized
    /// mode) and never past `max_record_locks` in flight. Kafka's `acquire`.
    /// Each acquisition's lock runs out `lock_duration_ms` after `now_ms`
    /// (see [`tick`](Self::tick)). Acquiring does not make the state dirty:
    /// Kafka writes nothing for it either.
    // A fetch always names its batch size (`acquire_in_batches`); the tests acquire without one, and what came back is
    // written at once for them.
    #[cfg(test)]
    pub(crate) fn acquire(
        &mut self,
        now_ms: u64,
        member: &str,
        fetched: &[Range],
        max_records: u32,
        mode: AcquireMode,
    ) -> Vec<Acquired> {
        self.all_written();
        let ask = Ask { max_records, batch_size: i64::MAX, max_ranges: usize::MAX, mode };
        self.acquire_in_batches(now_ms, member, fetched, ask)
    }

    /// [`acquire`](Self::acquire) with the fetch's `BatchSize`: in
    /// batch-optimized mode, new records beyond `batch_size` are acquired as
    /// several batches, each cut where a log batch starts once it holds
    /// `batch_size` offsets or more, as Kafka's `createBatches` cuts them, so
    /// a member acknowledges them in pieces of about that size. At most
    /// `max_ranges` ranges come back; what is beyond them stays available.
    pub(crate) fn acquire_in_batches(
        &mut self,
        now_ms: u64,
        member: &str,
        fetched: &[Range],
        ask: Ask,
    ) -> Vec<Acquired> {
        let acquired = self.acquire_locked(now_ms, member, fetched, ask);
        let deadline = now_ms.saturating_add(u64::from(self.config.lock_duration_ms));
        self.timers.extend(acquired.iter().map(|a| (deadline, a.first, a.last)));
        acquired
    }

    /// [`acquire`](Self::acquire) without registering the timers.
    fn acquire_locked(
        &mut self,
        now_ms: u64,
        member: &str,
        fetched: &[Range],
        Ask { max_records, batch_size, max_ranges, mode }: Ask,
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
        if max_records == 0 || max_ranges == 0 || last_batch.last < self.start {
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
            return self
                .acquire_new(
                    member,
                    fetched,
                    (record_limit, batch_size, max_ranges),
                    base,
                    last_to_acquire,
                    max,
                    deadline,
                )
                .0;
        }
        let sub_last = self.batches[keys.last().expect("not empty")].last;

        let mut result = Vec::new();
        let mut count: i64 = 0;
        let mut gap_start = base;
        for key in keys {
            if count >= max || result.len() >= max_ranges {
                break;
            }
            if self.gap_active() {
                if gap_start < key {
                    let (got, n) = self.acquire_new(
                        member,
                        fetched,
                        (record_limit, batch_size, max_ranges - result.len()),
                        gap_start,
                        key - 1,
                        max - count,
                        deadline,
                    );
                    result.extend(got);
                    count += n;
                }
                gap_start = self.batches[&key].last + 1;
                if count >= max || result.len() >= max_ranges {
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
                    max_ranges - result.len(),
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
        if count < max && result.len() < max_ranges && sub_last < last_to_acquire {
            let (got, _) = self.acquire_new(
                member,
                fetched,
                (record_limit, batch_size, max_ranges - result.len()),
                sub_last + 1,
                last_to_acquire,
                max - count,
                deadline,
            );
            result.extend(got);
        }
        if let Some(last) = result.last() {
            self.update_gap(last.last + 1);
        }
        result
    }

    /// Archives the offsets of `gaps` (in order, not overlapping) that a
    /// fetch would read next: those the log holds no record at that may be
    /// delivered (control batches, compacted records, aborted transactions
    /// of a read_committed group). Without it a fetch that reads only such
    /// offsets hands out nothing and reads them again for ever, and the
    /// start offset stops before them. Kafka hands most of them out and lets
    /// the client acknowledge them as gaps; its `maybeArchiveStaleBatches`
    /// archives those the log no longer has.
    ///
    /// Only what comes next is taken, offset by offset from the next fetch
    /// offset on: past a record not in flight yet, an archived offset would
    /// move the end offset over that record, and nobody would get it.
    /// Offsets a member holds or that are settled stay as they are. Returns
    /// whether anything changed, which makes the state dirty.
    pub(crate) fn skip_gaps(&mut self, gaps: &[Range]) -> bool {
        let mut skipped = false;
        loop {
            let next = self.next_fetch_offset();
            let at = gaps.partition_point(|g| g.last < next);
            let Some(gap) = gaps.get(at).filter(|g| g.first <= next) else { break };
            let in_flight = self.batches.range(..=next).next_back().filter(|(_, b)| b.last >= next).map(|(&k, _)| k);
            if let Some(key) = in_flight {
                let batch = self.batches.get_mut(&key).expect("key from the map");
                let last = gap.last.min(batch.last);
                if next > batch.first || last < batch.last {
                    batch.split();
                }
                match &mut batch.states {
                    States::Whole(r) => *r = Record::settled(BatchState::Archived, r.delivery_count),
                    States::PerOffset(offsets) => {
                        for (_, r) in offsets.range_mut(next..=last).filter(|(_, r)| r.is_available()) {
                            *r = Record::settled(BatchState::Archived, r.delivery_count);
                        }
                    }
                }
            } else {
                let until = self.batches.range(next..).next().map_or(gap.last, |(&k, _)| gap.last.min(k - 1));
                let states = States::Whole(Record::settled(BatchState::Archived, 0));
                self.batches.insert(next, Batch { first: next, last: until, states });
                if self.batches.first_key_value().is_some_and(|(&k, _)| k == next) {
                    self.start = next;
                }
                self.end = self.end.max(until);
                self.update_gap(until + 1);
            }
            self.dirty = true;
            self.advance_start();
            skipped = true;
        }
        skipped
    }

    /// Archives the offsets of `gaps` (in order, not overlapping) among what
    /// `member` just `acquired`, and returns what is left of it, Kafka's
    /// `maybeFilterAbortedTransactionalAcquiredRecords`: nobody gets them,
    /// and the start offset can pass them.
    pub(crate) fn archive_gaps(&mut self, member: &str, acquired: Vec<Acquired>, gaps: &[Range]) -> Vec<Acquired> {
        let mut left = Vec::with_capacity(acquired.len());
        let mut acks = Vec::new();
        for a in &acquired {
            let mut from = a.first;
            let at = gaps.partition_point(|g| g.last < a.first);
            for g in gaps[at..].iter().take_while(|g| g.first <= a.last) {
                let (first, last) = (g.first.max(a.first), g.last.min(a.last));
                if from < first {
                    left.push(Acquired { first: from, last: first - 1, ..*a });
                }
                acks.push(AckBatch { first, last, types: vec![AckType::Gap] });
                from = last + 1;
            }
            if from <= a.last {
                left.push(Acquired { first: from, ..*a });
            }
        }
        if acks.is_empty() {
            return acquired;
        }
        // The locks do not matter to a gap, so neither does the time.
        if let Err(error) = self.try_acknowledge(0, member, &acks) {
            // They stay locked until the locks run out, and nobody gets them now.
            debug_assert!(false, "gaps in what was just acquired were refused: {error:?}");
        }
        left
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
        Settled { start_offset: self.start, state_epoch: self.state_epoch, write: 0, batches: out }
    }

    /// The log now starts at `log_start`, past the start offset, because
    /// records were deleted or retention took them: the start offset moves
    /// there, and what came back below it is archived, since nobody can read
    /// it any more. Kafka's `updateCacheAndOffsets`. Returns whether anything
    /// moved; the start never goes back.
    ///
    /// What a member holds below the new start stays its own until it
    /// acknowledges it, which then does nothing, or its lock ends, which
    /// archives it. As in Kafka this alone does not make the state dirty:
    /// the next write carries it, and whoever loads the old state meanwhile
    /// moves it again.
    pub(crate) fn move_start(&mut self, log_start: i64) -> bool {
        if log_start <= self.start {
            return false;
        }
        for batch in self.batches.range_mut(..log_start).map(|(_, b)| b) {
            let came_back = |r: &Record| r.state == BatchState::Available;
            if batch.last >= log_start && matches!(&batch.states, States::Whole(r) if came_back(r)) {
                batch.split();
            }
            let archive = |r: &mut Record| {
                if came_back(r) {
                    *r = Record::settled(BatchState::Archived, r.delivery_count);
                }
            };
            match &mut batch.states {
                States::Whole(r) => archive(r),
                States::PerOffset(offsets) => offsets.range_mut(..log_start).for_each(|(_, r)| archive(r)),
            }
        }
        self.start = log_start;
        self.end = self.end.max(log_start);
        // Kafka leaves the gap where it is, and then fetches below the log
        // start for ever.
        if let Some(gap) = &mut self.gap {
            gap.gap_start = gap.gap_start.max(log_start);
        }
        self.advance_start();
        true
    }

    /// Acknowledges for `member` what it holds: Kafka's `acknowledge`. Each
    /// batch names offsets acquired by `member`, with one type for all or
    /// one per offset; a batch wholly below the start offset is taken and
    /// does nothing, as in Kafka.
    ///
    /// The call is all or nothing, as Kafka rolls back a partition's
    /// acknowledgements at the first refusal and answers the partition with
    /// that one code: when any batch is refused, nothing of the call is
    /// applied (renewals included) and every outcome carries that refusal.
    /// Refusals: `InvalidRequest` for a malformed batch or one reaching past
    /// the batches in flight, `InvalidRecordState` for an offset not
    /// acquired, acquired by another member, or a renewal the group does not
    /// allow.
    ///
    /// What is applied changes the state in memory at once and makes it
    /// dirty; the caller writes [`settled`](Self::settled) and answers only
    /// once that write succeeded. A renewal alone changes nothing written.
    pub(crate) fn acknowledge(&mut self, now_ms: u64, member: &str, acks: &[AckBatch]) -> Vec<AckOutcome> {
        let error = self.try_acknowledge(now_ms, member, acks).err();
        acks.iter().map(|a| AckOutcome { first: a.first, last: a.last, error }).collect()
    }

    fn try_acknowledge(&mut self, now_ms: u64, member: &str, acks: &[AckBatch]) -> Result<(), ShareError> {
        // Kafka checks these in `KafkaApis.validateAcknowledgementBatches`;
        // they are checked here too because the code below relies on them.
        for a in acks {
            let len = i128::from(a.last) - i128::from(a.first) + 1;
            if len < 1 || a.types.is_empty() || (a.types.len() > 1 && a.types.len() as i128 != len) {
                return Err(ShareError::InvalidRequest);
            }
        }
        let deadline = now_ms.saturating_add(u64::from(self.config.lock_duration_ms));
        // Changes go to copies of the batches they touch and replace the
        // originals only once every batch was taken.
        let mut work: BTreeMap<i64, Batch> = BTreeMap::new();
        let mut step = self.step();
        for a in acks {
            if a.last < self.start {
                continue;
            }
            for key in self.ack_keys(a)? {
                let batch = work.entry(key).or_insert_with(|| self.batches[&key].clone());
                ack_batch(&self.config, self.start, member, a, batch, deadline, &mut step)?;
            }
        }
        self.batches.extend(work);
        self.timers.extend(step.timers);
        self.archiving.extend(step.archives);
        self.given_up += step.given_up;
        if step.changed {
            self.dirty = true;
            self.advance_start();
        }
        Ok(())
    }

    /// The keys of the batches in flight an acknowledgement covers, Kafka's
    /// `fetchSubMapForAcknowledgementBatch`.
    fn ack_keys(&self, a: &AckBatch) -> Result<Vec<i64>, ShareError> {
        let floor = match self.batches.range(..=a.first).next_back() {
            Some((&key, _)) => key,
            // The start offset moved into the acknowledged range: from the
            // batch holding it.
            None if a.first < self.start && a.last >= self.start => {
                *self.batches.range(..=self.start).next_back().ok_or(ShareError::InvalidRecordState)?.0
            }
            None => return Err(ShareError::InvalidRecordState),
        };
        let keys: Vec<i64> = self.batches.range(floor..=a.last).map(|(&k, _)| k).collect();
        let last = self.batches[keys.last().expect("the floor key is in range")].last;
        if last < a.first || a.last > last {
            return Err(ShareError::InvalidRequest);
        }
        Ok(keys)
    }

    /// Gives back what `member` holds: available again with the delivery
    /// count kept, or archived at the delivery limit. Kafka's
    /// `releaseAcquiredRecords`, for a member that left or whose session
    /// ended.
    pub(crate) fn release_member(&mut self, member: &str) {
        let start = self.start;
        let mut step = self.step();
        for batch in self.batches.values_mut() {
            let held = |r: &Record| r.state == BatchState::Acquired && r.member.as_deref() == Some(member);
            if matches!(&batch.states, States::Whole(r) if held(r)) && batch.first < start && batch.last >= start {
                batch.split();
            }
            let (first, last) = (batch.first, batch.last);
            match &mut batch.states {
                States::Whole(r) if held(r) => {
                    give_back(&self.config, r, first, last, last < start, &mut step);
                }
                States::Whole(_) => {}
                States::PerOffset(offsets) => {
                    for (&o, r) in offsets.iter_mut().filter(|(_, r)| held(r)) {
                        give_back(&self.config, r, o, o, o < start, &mut step);
                    }
                }
            }
        }
        self.archiving.extend(step.archives);
        self.given_up += step.given_up;
        if step.changed {
            self.dirty = true;
            self.advance_start();
        }
    }

    /// Ends the locks that ran out by `now_ms`: each record available again
    /// with its delivery count kept, or archived (archiving with a
    /// dead-letter topic) once delivered `delivery_limit` times, as Kafka's
    /// `releaseAcquisitionLockOnTimeout`. A lock ends at the first `tick` at
    /// or after its deadline, never before it; until that tick its member
    /// may still acknowledge the record. Returns what changed, a run per
    /// whole batch or per run of offsets within one.
    pub(crate) fn tick(&mut self, now_ms: u64) -> Vec<Expired> {
        let later = self.timers.split_off(&(now_ms.saturating_add(1), i64::MIN, i64::MIN));
        let due = std::mem::replace(&mut self.timers, later);
        let start = self.start;
        let mut step = self.step();
        let mut expired: Vec<Expired> = Vec::new();
        for (deadline, first, last) in due {
            let floor = self.batches.range(..=first).next_back().map_or(first, |(&k, _)| k);
            if floor > last {
                continue;
            }
            for batch in self.batches.range_mut(floor..=last).map(|(_, b)| b) {
                let runs_out = |r: &Record| r.state == BatchState::Acquired && r.lock_deadline_ms == Some(deadline);
                if matches!(&batch.states, States::Whole(r) if runs_out(r))
                    && batch.first < start
                    && batch.last >= start
                {
                    batch.split();
                }
                let (b_first, b_last) = (batch.first, batch.last);
                match &mut batch.states {
                    States::Whole(r) if runs_out(r) => {
                        let member = r.member.clone().unwrap_or_default();
                        let state = give_back(&self.config, r, b_first, b_last, b_last < start, &mut step);
                        expired.push(Expired { first: b_first, last: b_last, member, state });
                    }
                    States::Whole(_) => {}
                    States::PerOffset(offsets) => {
                        let (lo, hi) = (first.max(b_first), last.min(b_last));
                        if lo > hi {
                            continue;
                        }
                        let mut runs: Vec<Expired> = Vec::new();
                        for (&o, r) in offsets.range_mut(lo..=hi).filter(|(_, r)| runs_out(r)) {
                            let member = r.member.clone().unwrap_or_default();
                            let state = give_back(&self.config, r, o, o, o < start, &mut step);
                            match runs.last_mut() {
                                Some(run) if run.last + 1 == o && run.member == member && run.state == state => {
                                    run.last = o
                                }
                                _ => runs.push(Expired { first: o, last: o, member, state }),
                            }
                        }
                        expired.extend(runs);
                    }
                }
            }
        }
        self.archiving.extend(step.archives);
        self.given_up += step.given_up;
        if step.changed {
            self.dirty = true;
            self.advance_start();
        }
        expired
    }

    /// Whether the settled state changed since the last
    /// [`mark_persisted`](Self::mark_persisted) by an acknowledgement, a
    /// release or a lock that ran out. Acquiring and renewing do not count,
    /// as Kafka writes nothing for them, although [`settled`](Self::settled)
    /// does show acquisitions (see `Record::settled_state`).
    pub(crate) fn dirty(&self) -> bool {
        self.dirty
    }

    /// Notes that [`settled`](Self::settled) as it is now is being written.
    pub(crate) fn mark_persisted(&mut self) {
        self.dirty = false;
        self.writes += 1;
    }

    /// The last write succeeded: what it says came back may be acquired.
    /// Returns whether anything may be that could not be before.
    pub(crate) fn written(&mut self) -> bool {
        let done = self.writes;
        let mut changed = false;
        let mut note = |r: &mut Record| {
            if r.unwritten.is_some_and(|w| w <= done) {
                r.unwritten = None;
                changed = true;
            }
        };
        for batch in self.batches.values_mut() {
            match &mut batch.states {
                States::Whole(r) => note(r),
                States::PerOffset(offsets) => offsets.values_mut().for_each(&mut note),
            }
        }
        changed
    }

    /// What came back may be acquired, as if every change were written.
    #[cfg(test)]
    pub(crate) fn all_written(&mut self) {
        let writes = std::mem::replace(&mut self.writes, u64::MAX);
        self.written();
        self.writes = writes;
    }

    /// Changes to apply, what comes back waiting for the next write.
    fn step(&self) -> Step {
        Step { next_write: self.writes + 1, ..Step::default() }
    }

    /// Takes the records that went into archiving since the last call, and
    /// those read back archiving when the partition was built: they are to
    /// be written to the dead-letter topic. Each is handed out once per
    /// partition built; they stay archiving, and keep the start offset
    /// before them, until a later change archives them.
    pub(crate) fn take_archiving(&mut self) -> Vec<Archive> {
        std::mem::take(&mut self.archiving)
    }

    /// How many records the group gave up since the last call: rejected, or
    /// back after the last delivery the limit allows, whether they are
    /// archived or archiving now. Gaps, which are no records, and what the
    /// log start passed do not count.
    pub(crate) fn take_given_up(&mut self) -> u64 {
        std::mem::take(&mut self.given_up)
    }

    /// The archiving records among the offsets `first..=last` are archived:
    /// they were written to the dead-letter topic, or given up. The second
    /// phase of Kafka's `initiateDLQAndArchive`. Offsets in another state,
    /// or no longer in flight, are left alone.
    pub(crate) fn archive_done(&mut self, first: i64, last: i64) {
        let floor = self.batches.range(..=first).next_back().map_or(first, |(&k, _)| k);
        if floor > last {
            return;
        }
        let mut changed = false;
        for batch in self.batches.range_mut(floor..=last).map(|(_, b)| b).filter(|b| b.last >= first) {
            let mut archive = |r: &mut Record| {
                if r.state == BatchState::Archiving {
                    *r = Record::settled(BatchState::Archived, r.delivery_count);
                    changed = true;
                }
            };
            if (batch.first < first || batch.last > last)
                && matches!(&batch.states, States::Whole(r) if r.state == BatchState::Archiving)
            {
                batch.split();
            }
            match &mut batch.states {
                States::Whole(r) => archive(r),
                States::PerOffset(offsets) => offsets.range_mut(first..=last).for_each(|(_, r)| archive(r)),
            }
        }
        if changed {
            self.dirty = true;
            self.advance_start();
        }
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
        let in_flight = self.in_flight();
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
    /// offsets. Kafka's `acquireNewBatchRecords` and `createBatches`: in
    /// batch-optimized mode more than `batch_size` new offsets become
    /// several batches, cut at log batch starts, at most `max_ranges` of
    /// them (at least 1), the last holding what is left.
    #[allow(clippy::too_many_arguments)]
    fn acquire_new(
        &mut self,
        member: &str,
        fetched: &[Range],
        (record_limit, batch_size, max_ranges): (bool, i64, usize),
        first: i64,
        last: i64,
        max: i64,
        deadline: u64,
    ) -> (Vec<Acquired>, i64) {
        // The log batch holding the start offset may begin below it, with
        // offsets nobody gets any more.
        let mut first_acquired = first.max(self.start);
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
        // Each new batch: its offsets, its states, and the last offset it hands out.
        let mut batches: Vec<(i64, i64, States, i64)> = Vec::new();
        if record_limit && len > max {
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
            batches.push((first_acquired, last_acquired, States::PerOffset(offsets), cut));
        } else {
            // In batch-optimized mode, cut where a log batch starts once a
            // piece holds `batch_size` offsets; each piece is a batch of its own.
            let mut from = first_acquired;
            if !record_limit && len > batch_size {
                for b in fetched.iter().filter(|b| b.first > first_acquired && b.first <= last_acquired) {
                    if batches.len() + 1 >= max_ranges {
                        break;
                    }
                    if b.first - from >= batch_size {
                        let whole = States::Whole(Record::acquired(1, member, deadline));
                        batches.push((from, b.first - 1, whole, b.first - 1));
                        from = b.first;
                    }
                }
            }
            let whole = States::Whole(Record::acquired(1, member, deadline));
            batches.push((from, last_acquired, whole, last_acquired));
        }
        let acquired_last = batches.last().map_or(last_acquired, |b| b.3);
        let mut acquired = Vec::with_capacity(batches.len());
        for (first, last, states, handed) in batches {
            self.batches.insert(first, Batch { first, last, states });
            acquired.push(Acquired { first, last: handed, delivery_count: 1 });
        }
        if self.batches.first_key_value().is_some_and(|(&k, _)| k == first_acquired) {
            self.start = first_acquired;
        }
        // A gap filled below the end leaves the end where it is.
        if last_acquired > self.end {
            self.end = last_acquired;
        }
        self.update_gap(acquired_last + 1);
        (acquired, acquired_last - first_acquired + 1)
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
            // Past it already where the log start moved it (Kafka goes back
            // here, and forward again with the next fetch).
            self.start = self.start.max(last_cached + 1);
            self.end = self.start;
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

/// What one step of acknowledging, releasing or timing out produced
/// besides the records it changed.
#[derive(Debug, Default)]
struct Step {
    /// The number of the write that will hold it.
    next_write: u64,
    /// Locks started again by renewals.
    timers: Vec<(u64, i64, i64)>,
    /// Records that went into archiving.
    archives: Vec<Archive>,
    /// Whether anything written down changed.
    changed: bool,
    /// Records given up.
    given_up: u64,
}

impl Step {
    /// Offsets `first..=last` were given up.
    fn give_up(&mut self, first: i64, last: i64) {
        self.given_up += (last - first + 1).unsigned_abs();
    }
}

/// Ends a record's acquisition in `target`, Kafka's `tryUpdateState` with
/// the delivery count unchanged: a record that would be available again but
/// was delivered `delivery_limit` times is archived instead (archiving with
/// a dead-letter topic). One that is available again waits for `write`.
/// Returns the state it ends in.
fn settle(config: &ShareConfig, record: &mut Record, target: BatchState, write: u64) -> BatchState {
    let state = if target == BatchState::Available && record.delivery_count >= config.delivery_limit {
        if config.dlq.is_some() { BatchState::Archiving } else { BatchState::Archived }
    } else {
        target
    };
    *record = Record::settled(state, record.delivery_count);
    record.unwritten = (state == BatchState::Available).then_some(write);
    state
}

/// Gives an acquired record back after a release or a timeout: available,
/// or archived when below the start offset or at the delivery limit.
fn give_back(
    config: &ShareConfig,
    record: &mut Record,
    first: i64,
    last: i64,
    below_start: bool,
    step: &mut Step,
) -> BatchState {
    let target = if below_start { BatchState::Archived } else { BatchState::Available };
    let state = settle(config, record, target, step.next_write);
    if state == BatchState::Archiving {
        let delivery_count = record.delivery_count;
        step.archives.push(Archive { first, last, delivery_count, cause: ArchiveCause::DeliveryLimit });
    }
    if !below_start && state != BatchState::Available {
        step.give_up(first, last);
    }
    step.changed = true;
    state
}

/// Applies an acknowledgement to an acquired record, offsets
/// `first..=last` of it. Kafka's state for each type, a rejection going to
/// the dead-letter topic when the group has one.
fn ack_record(
    config: &ShareConfig,
    record: &mut Record,
    ty: AckType,
    first: i64,
    last: i64,
    deadline: u64,
    step: &mut Step,
) -> Result<(), ShareError> {
    let target = match ty {
        AckType::Renew => {
            if !config.renew_enabled {
                return Err(ShareError::InvalidRecordState);
            }
            record.lock_deadline_ms = Some(deadline);
            step.timers.push((deadline, first, last));
            return Ok(());
        }
        AckType::Gap => BatchState::Archived,
        AckType::Accept => BatchState::Acknowledged,
        AckType::Release => BatchState::Available,
        AckType::Reject if config.dlq.is_some() => BatchState::Archiving,
        AckType::Reject => BatchState::Archived,
    };
    let state = settle(config, record, target, step.next_write);
    if state == BatchState::Archiving {
        let cause = if target == BatchState::Archiving { ArchiveCause::Rejected } else { ArchiveCause::DeliveryLimit };
        step.archives.push(Archive { first, last, delivery_count: record.delivery_count, cause });
    }
    if matches!(ty, AckType::Reject | AckType::Release) && state != BatchState::Available {
        step.give_up(first, last);
    }
    step.changed = true;
    Ok(())
}

/// Applies acknowledgement `a` to one batch in flight that it covers, as
/// Kafka's `acknowledgeBatchRecords`: the whole batch when `a` covers it
/// with one type, else offset by offset after splitting it. Every offset
/// changed must be acquired by `member`.
fn ack_batch(
    config: &ShareConfig,
    start: i64,
    member: &str,
    a: &AckBatch,
    batch: &mut Batch,
    deadline: u64,
    step: &mut Step,
) -> Result<(), ShareError> {
    // Kafka also checks the owner of a batch that ends before the
    // acknowledged range (the floor of its first offset); such a batch is
    // not touched, so it is skipped here.
    if batch.last < start || batch.last < a.first {
        return Ok(());
    }
    let held = |r: &Record| r.state == BatchState::Acquired && r.member.as_deref() == Some(member);
    if let States::Whole(r) = &batch.states
        && !held(r)
    {
        return Err(ShareError::InvalidRecordState);
    }
    let full = batch.first >= a.first && batch.last <= a.last;
    let start_within = batch.first < start && batch.last >= start;
    if full
        && a.types.len() == 1
        && !start_within
        && let States::Whole(r) = &mut batch.states
    {
        return ack_record(config, r, a.types[0], batch.first, batch.last, deadline, step);
    }
    batch.split();
    let States::PerOffset(offsets) = &mut batch.states else {
        unreachable!("split above");
    };
    let (lo, hi) = (a.first.max(start).max(batch.first), a.last.min(batch.last));
    if lo > hi {
        return Ok(());
    }
    for (&o, r) in offsets.range_mut(lo..=hi) {
        if !held(r) {
            return Err(ShareError::InvalidRecordState);
        }
        let ty = if a.types.len() == 1 { a.types[0] } else { a.types[(o - a.first) as usize] };
        ack_record(config, r, ty, o, o, deadline, step)?;
    }
    Ok(())
}

/// How many offsets `a..=b` and `first..=last` share.
fn in_range(a: i64, b: i64, first: i64, last: i64) -> i64 {
    (b.min(last) - a.max(first) + 1).max(0)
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
    max_ranges: usize,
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
    // Neighbouring offsets with one count are one run, as Kafka's
    // `accumulateAcquiredRecords` makes them.
    let mut runs: Vec<Acquired> = Vec::new();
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
        let delivery_count = r.delivery_count.saturating_add(1);
        let room = runs.len() < max_ranges;
        match runs.last_mut() {
            Some(run) if run.last + 1 == o && run.delivery_count == delivery_count => run.last = o,
            // No room to name another run: the rest stays available.
            _ if !room => break,
            _ => runs.push(Acquired { first: o, last: o, delivery_count }),
        }
        r.acquire(member, deadline);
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
    result.extend(runs);
    count
}
