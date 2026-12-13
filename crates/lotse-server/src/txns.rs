//! Transaction state of one partition replica.
//!
//! A transactional batch opens its producer's transaction in the partition
//! (if none is open); a marker closes it. Ending a transaction bumps the
//! producer epoch: the coordinator writes the markers with the new epoch, and
//! a marker only closes an open transaction whose data has an *older* epoch.
//! A marker that arrives twice (a retry delivered late) therefore cannot
//! close the producer's next transaction, which runs at the new epoch. Each
//! marker also carries the coordinator's epoch (its Raft term); markers from
//! an older coordinator than one already seen for the producer are refused.
//!
//! Version 1 of Kafka's transactions keeps the epoch (ADR 0155). Its markers
//! carry the decision's number (marker record version 1), and the invariant
//! is: **a marker closes a producer's open transaction only if its epoch is
//! above the transaction's, or it carries a decision `d`, its epoch equals
//! the transaction's, and `d` is above the last decision applied here for the
//! producer.** A marker with a new decision is appended even with nothing
//! open, so its later copies find the decision recorded. The last decision
//! per producer is part of the applied state and its snapshot.
//!
//! From the applied state:
//!
//! - the **last stable offset**: below it every transaction is decided. It
//!   is at most the applied index, since the fate of a transaction that starts
//!   in an entry not applied yet is not known here;
//! - the **aborted transactions**, as `(producer, first, last)` index ranges,
//!   which `read_committed` consumers skip.
//!
//! Like the producer state there are two parts: the applied state (kept in
//! snapshots) and the tail of the log not applied yet, which a leader checks
//! markers against.

use std::collections::BTreeMap;

use bytes::{Buf, BufMut, Bytes, BytesMut};
use lotse_record::{Batch, Control, ControlType};

/// An open transaction: the index of its first data, and its epoch.
/// `first` is 0 while it has written only acks (ADR 0075): they hide
/// nothing from readers, so they do not hold the last stable offset back.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct Open {
    first: u64,
    epoch: u16,
}

/// An aborted transaction, by Raft index: data from `first`, closed by the
/// marker at `last`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Aborted {
    pub(crate) producer_id: u64,
    pub(crate) first: u64,
    pub(crate) last: u64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Item {
    /// Transactional data, or with `data: false` a queue's transactional
    /// ack.
    Data { epoch: u16, data: bool },
    /// A marker, with its decision when it has one (record version 1).
    Marker { epoch: u16, coordinator_epoch: u32, decision: Option<u64> },
}

/// What a leader may do with a marker.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum MarkerCheck {
    /// Append it.
    Append,
    /// A newer coordinator wrote markers for this producer already.
    StaleCoordinator,
    /// Nothing to do: the transaction is closed already, or the producer is
    /// past this marker's epoch (a late retry, which must not close the
    /// current transaction). The coordinator counts it as delivered.
    Done,
    /// Nothing to append, but only because of entries that are not applied
    /// yet: a marker in flight, perhaps from an earlier leader. Those may
    /// still be cut from the log, so the marker is delivered only once
    /// they commit.
    Covered,
}

/// The view of one producer, applied state plus tail.
#[derive(Debug, Clone, Copy, Default)]
struct View {
    open: Option<Open>,
    epoch: Option<u16>,
    coordinator_epoch: Option<u32>,
    /// The last decision of a same-epoch end applied.
    decision: Option<u64>,
}

/// What a marker of `epoch` with `decision` does to a producer's `view`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct Effect {
    /// It closes the open transaction.
    closes: bool,
    /// Its decision is newer than the last one, at the producer's epoch or
    /// above: it is recorded.
    records: bool,
}

impl View {
    /// The invariant of the module docs, the same for the leader's check
    /// and every replica's apply. A stale coordinator is decided before.
    fn effect(&self, epoch: u16, decision: Option<u64>) -> Effect {
        let records = decision.is_some_and(|d| self.decision.is_none_or(|last| d > last))
            && self.epoch.is_none_or(|e| epoch >= e);
        let closes = self.open.is_some_and(|o| o.epoch < epoch || (o.epoch == epoch && records));
        Effect { closes, records }
    }
}

/// See the module docs.
#[derive(Debug, Clone, Default)]
pub(crate) struct TxnState {
    open: BTreeMap<u64, Open>,
    /// Highest epoch seen per producer, from data and markers.
    epochs: BTreeMap<u64, u16>,
    coordinator_epochs: BTreeMap<u64, u32>,
    /// The last decision applied per producer (ADR 0155).
    decisions: BTreeMap<u64, u64>,
    /// In the order their markers were applied.
    aborted: Vec<Aborted>,
    tail: BTreeMap<u64, (u64, Item)>,
    /// The partition's logical log start (ADR 0161): the highest offset a
    /// log-start batch applied here named, 0 before any. It rides in this
    /// state's part of a snapshot, as the last stable offset and the
    /// aborted ranges, the other bounds of what a reader sees, do.
    log_start: u64,
    /// Log-start batches in the log but not applied yet, by the Raft index
    /// that ends them: the offsets they name.
    starts_tail: BTreeMap<u64, u64>,
}

/// The transaction-relevant content of a batch: producer and item.
fn item_of(batch: &Batch) -> Option<(u64, Item)> {
    let a = batch.attributes();
    let producer_id = batch.producer_id();
    if producer_id == 0 || !a.transactional {
        return None;
    }
    if !a.control {
        let data = a.kind == lotse_record::BatchKind::Data;
        return Some((producer_id, Item::Data { epoch: batch.producer_epoch(), data }));
    }
    match lotse_record::control(batch) {
        Ok(Some(Control::Marker(_, coordinator_epoch))) => {
            let decision = lotse_record::marker_decision(batch).ok().flatten();
            Some((producer_id, Item::Marker { epoch: batch.producer_epoch(), coordinator_epoch, decision }))
        }
        _ => None,
    }
}

impl View {
    /// Applies one item; the same rules as for the applied state.
    fn step(&mut self, item: Item) {
        match item {
            Item::Data { epoch, .. } => {
                if self.open.is_none() {
                    self.open = Some(Open { first: 0, epoch });
                }
                self.epoch = self.epoch.max(Some(epoch));
            }
            Item::Marker { epoch, coordinator_epoch, decision } => {
                if self.coordinator_epoch.is_some_and(|c| coordinator_epoch < c) {
                    return;
                }
                let effect = self.effect(epoch, decision);
                if effect.closes {
                    self.open = None;
                }
                if effect.records {
                    self.decision = decision;
                }
                self.epoch = self.epoch.max(Some(epoch));
                self.coordinator_epoch = self.coordinator_epoch.max(Some(coordinator_epoch));
            }
        }
    }
}

impl TxnState {
    /// The applied state of one producer, without the tail.
    fn applied_view(&self, producer_id: u64) -> View {
        View {
            open: self.open.get(&producer_id).copied(),
            epoch: self.epochs.get(&producer_id).copied(),
            coordinator_epoch: self.coordinator_epochs.get(&producer_id).copied(),
            decision: self.decisions.get(&producer_id).copied(),
        }
    }

    fn view(&self, producer_id: u64) -> View {
        let mut v = self.applied_view(producer_id);
        for (p, item) in self.tail.values() {
            if *p == producer_id {
                v.step(*item);
            }
        }
        v
    }

    /// Whether a leader may append this marker for `producer_id`;
    /// `decision` is the number of a same-epoch decision (ADR 0155).
    pub(crate) fn check_marker(
        &self,
        producer_id: u64,
        epoch: u16,
        coordinator_epoch: u32,
        decision: Option<u64>,
    ) -> MarkerCheck {
        let check = |v: View| {
            if v.coordinator_epoch.is_some_and(|c| coordinator_epoch < c) {
                return MarkerCheck::StaleCoordinator;
            }
            // Needed if it closes the open transaction, raises the
            // producer's epoch (which also fences a zombie's late data
            // here), or records a new decision, so that a copy of it that
            // comes after the producer's next transaction closes nothing.
            let effect = v.effect(epoch, decision);
            let raises = v.epoch.is_none_or(|e| epoch > e);
            if effect.closes || effect.records || raises { MarkerCheck::Append } else { MarkerCheck::Done }
        };
        match check(self.view(producer_id)) {
            // The tail decided it: what it holds is not committed yet.
            MarkerCheck::Done if check(self.applied_view(producer_id)) == MarkerCheck::Append => MarkerCheck::Covered,
            c => c,
        }
    }

    /// The first offset of `producer_id`'s transaction open in the applied
    /// state, for Kafka's `DescribeProducers`: `None` when none is open, or
    /// the open one holds no data yet.
    pub(crate) fn applied_open_start(&self, producer_id: u64) -> Option<u64> {
        self.open.get(&producer_id).filter(|o| o.first != 0).map(|o| o.first - 1)
    }

    /// The highest coordinator epoch of `producer_id`'s markers applied
    /// here, if any.
    pub(crate) fn applied_coordinator_epoch(&self, producer_id: u64) -> Option<u32> {
        self.coordinator_epochs.get(&producer_id).copied()
    }

    /// Transactions open in the whole log (ADR 0122).
    pub(crate) fn open_count(&self) -> usize {
        self.open.len()
    }

    /// Whether `producer_id` has a transaction open in the whole log: then
    /// its non-transactional batches are refused.
    pub(crate) fn has_open(&self, producer_id: u64) -> bool {
        self.view(producer_id).open.is_some()
    }

    /// The epoch of `producer_id`'s transaction open in the whole log, if
    /// one is.
    pub(crate) fn open_epoch(&self, producer_id: u64) -> Option<u16> {
        self.view(producer_id).open.map(|o| o.epoch)
    }

    /// The producer's newest epoch here, data and markers of the whole log
    /// counted, if it is newer than `epoch`: a batch at `epoch` comes from
    /// an instance or transaction that is over.
    pub(crate) fn newer_epoch(&self, producer_id: u64, epoch: u16) -> Option<u16> {
        self.view(producer_id).epoch.filter(|e| *e > epoch)
    }

    /// Notes a batch appended at `first`.
    pub(crate) fn appended(&mut self, first: u64, batch: &Batch) {
        if let Some(entry) = item_of(batch) {
            self.tail.insert(first, entry);
        }
        if let Ok(Some(offset)) = lotse_record::log_start(batch) {
            self.starts_tail.insert(first, offset);
        }
    }

    /// Raft removed every index from `from` on.
    pub(crate) fn truncated(&mut self, from: u64) {
        self.tail.split_off(&from);
        self.starts_tail.split_off(&from);
    }

    /// Applies a committed batch at `first..=last`.
    pub(crate) fn applied(&mut self, first: u64, last: u64, batch: &Batch) {
        self.tail = self.tail.split_off(&(last + 1));
        self.starts_tail = self.starts_tail.split_off(&(last + 1));
        let Some((producer_id, item)) = item_of(batch) else { return };
        match item {
            Item::Data { epoch, data } => {
                let open = self.open.entry(producer_id).or_insert(Open { first: 0, epoch });
                if data && open.first == 0 {
                    open.first = first;
                }
                let e = self.epochs.entry(producer_id).or_insert(epoch);
                *e = (*e).max(epoch);
            }
            Item::Marker { epoch, coordinator_epoch, decision } => {
                // A leader never appends a stale marker; every replica skips
                // one the same way, should one be in the log.
                if self.coordinator_epochs.get(&producer_id).is_some_and(|c| coordinator_epoch < *c) {
                    return;
                }
                let effect = self.applied_view(producer_id).effect(epoch, decision);
                if let (true, Some(d)) = (effect.records, decision) {
                    self.decisions.insert(producer_id, d);
                }
                if let Some(open) = self.open.get(&producer_id).copied().filter(|_| effect.closes) {
                    self.open.remove(&producer_id);
                    let aborted =
                        matches!(lotse_record::control(batch), Ok(Some(Control::Marker(ControlType::Abort, _))));
                    if aborted && open.first != 0 {
                        self.aborted.push(Aborted { producer_id, first: open.first, last });
                    }
                }
                let e = self.epochs.entry(producer_id).or_insert(epoch);
                *e = (*e).max(epoch);
                let c = self.coordinator_epochs.entry(producer_id).or_insert(coordinator_epoch);
                *c = (*c).max(coordinator_epoch);
            }
        }
    }

    /// The last stable offset: offsets below it are applied here and not in
    /// an open transaction. `applied` is the applied Raft index, so offsets
    /// below it are applied (index = offset + 1).
    pub(crate) fn last_stable_offset(&self, applied: u64) -> u64 {
        self.open.values().filter(|o| o.first != 0).map(|o| o.first - 1).fold(applied, u64::min)
    }

    /// Whether transactional data of `producer_id` at `offset` belongs to
    /// an aborted transaction.
    pub(crate) fn aborted_at(&self, producer_id: u64, offset: u64) -> bool {
        self.aborted.iter().any(|a| a.producer_id == producer_id && a.first - 1 <= offset && offset < a.last - 1)
    }

    /// The logical log start (ADR 0161) as applied; the log's physical
    /// start may be higher, see `Replica::log_start`.
    pub(crate) fn log_start(&self) -> u64 {
        self.log_start
    }

    /// The highest start a log-start batch in the log but not applied yet
    /// names, 0 for none. A leader learns that the entries of earlier terms
    /// in its log are committed only once one of its own term commits, and
    /// applies them only then; a delete acknowledged by an earlier leader is
    /// in its log all the same (Raft's leader completeness), so readers
    /// honour it at once. Retention never cuts by it: the batch may yet be
    /// truncated.
    pub(crate) fn unapplied_log_start(&self) -> u64 {
        self.starts_tail.values().copied().max().unwrap_or(0)
    }

    /// Applies a log-start batch: the start only ever moves forward, so a
    /// batch naming an offset below it changes nothing.
    pub(crate) fn raise_log_start(&mut self, offset: u64) {
        self.log_start = self.log_start.max(offset);
    }

    /// Forgets the aborted transactions whose marker lies below `start`,
    /// the log's first offset (ADR 0094). Their data lies below it too, so
    /// no fetch or compaction can meet it any more; one whose data reaches
    /// `start` or later stays. Called after retention cuts the log and when
    /// a snapshot restarts it, so the list grows with the data kept, not
    /// with the partition's history.
    pub(crate) fn forget_aborted_before(&mut self, start: u64) {
        // `last` is the marker's Raft index; its offset, `last - 1`, must
        // be at or after `start`.
        self.aborted.retain(|a| a.last > start);
    }

    /// Aborted transactions with data in the offsets `from..to`, as
    /// `(producer, first offset)`.
    pub(crate) fn aborted_between(&self, from: u64, to: u64) -> Vec<(u64, u64)> {
        let mut out: Vec<(u64, u64)> = self
            .aborted
            .iter()
            .filter(|a| a.last > from && a.first - 1 < to)
            .map(|a| (a.producer_id, a.first - 1))
            .collect();
        out.sort_by_key(|(_, first)| *first);
        out
    }

    /// The applied state, for a snapshot.
    pub(crate) fn encode(&self) -> Bytes {
        let mut b = BytesMut::new();
        b.put_u32_le(self.open.len() as u32);
        for (p, o) in &self.open {
            b.put_u64_le(*p);
            b.put_u64_le(o.first);
            b.put_u16_le(o.epoch);
        }
        b.put_u32_le(self.epochs.len() as u32);
        for (p, e) in &self.epochs {
            b.put_u64_le(*p);
            b.put_u16_le(*e);
        }
        b.put_u32_le(self.coordinator_epochs.len() as u32);
        for (p, c) in &self.coordinator_epochs {
            b.put_u64_le(*p);
            b.put_u32_le(*c);
        }
        b.put_u32_le(self.aborted.len() as u32);
        for a in &self.aborted {
            b.put_u64_le(a.producer_id);
            b.put_u64_le(a.first);
            b.put_u64_le(a.last);
        }
        // Only same-epoch decisions fill it, which only marker record
        // version 1 carries, written from cluster version 0.5: before, the
        // state is written as an earlier release reads it. The logical log
        // start follows it, likewise only once a log-start batch, written
        // from 0.5 too, raised it (ADR 0161).
        if !self.decisions.is_empty() || self.log_start != 0 {
            b.put_u32_le(self.decisions.len() as u32);
            for (p, d) in &self.decisions {
                b.put_u64_le(*p);
                b.put_u64_le(*d);
            }
        }
        if self.log_start != 0 {
            b.put_u64_le(self.log_start);
        }
        b.freeze()
    }

    /// Replaces everything with a snapshot's applied state.
    pub(crate) fn restore(&mut self, mut b: &[u8]) -> Result<(), String> {
        fn count(b: &mut &[u8], each: usize) -> Result<usize, String> {
            if b.remaining() < 4 {
                return Err("transaction state is truncated".into());
            }
            let n = b.get_u32_le() as usize;
            if b.remaining() < n.saturating_mul(each) {
                return Err("transaction state is truncated".into());
            }
            Ok(n)
        }
        let mut s = TxnState::default();
        for _ in 0..count(&mut b, 18)? {
            let p = b.get_u64_le();
            s.open.insert(p, Open { first: b.get_u64_le(), epoch: b.get_u16_le() });
        }
        for _ in 0..count(&mut b, 10)? {
            s.epochs.insert(b.get_u64_le(), b.get_u16_le());
        }
        for _ in 0..count(&mut b, 12)? {
            s.coordinator_epochs.insert(b.get_u64_le(), b.get_u32_le());
        }
        for _ in 0..count(&mut b, 24)? {
            s.aborted.push(Aborted { producer_id: b.get_u64_le(), first: b.get_u64_le(), last: b.get_u64_le() });
        }
        if b.has_remaining() {
            for _ in 0..count(&mut b, 16)? {
                s.decisions.insert(b.get_u64_le(), b.get_u64_le());
            }
        }
        // Absent in a snapshot taken before any log-start batch applied.
        if b.has_remaining() {
            if b.remaining() < 8 {
                return Err("transaction state is truncated".into());
            }
            s.log_start = b.get_u64_le();
        }
        if b.has_remaining() {
            return Err("transaction state has trailing bytes".into());
        }
        *self = s;
        Ok(())
    }
}

#[cfg(test)]
mod tests;
