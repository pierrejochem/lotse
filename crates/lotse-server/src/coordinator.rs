//! State of the transaction coordinator, kept in the coordinator group.
//!
//! Every change to a transactional id is one record (an internal control
//! batch) holding its whole new state: producer id, epoch, phase, timeout and
//! the partitions in the transaction. Applying a record replaces the id's
//! state, so the state is a pure function of the log. A record with producer
//! id 0 asks for a new id, which becomes the record's own Raft index (unique,
//! like the ids of idempotent producers).
//!
//! The phases follow the design: `Empty` → `Ongoing` (partitions added) →
//! `PrepareCommit`/`PrepareAbort` (decided; markers are being written) →
//! `CompleteCommit`/`CompleteAbort` (every partition has its marker).
//!
//! The coordinator group also holds consumer groups ([`crate::groups`]).
//! Offsets committed within a transaction wait in its state and become the
//! group's committed offsets when its `PrepareCommit` is applied: the
//! decision is durable then, and offsets need no markers since they live in
//! this same group. A `PrepareAbort` drops them.
//!
//! A snapshot of this state has had three forms. Version 2 (no mark: it
//! begins with the count of transactional ids) holds native groups only;
//! version 3 begins with [`SNAPSHOT_MARK`] and [`SNAPSHOT_KAFKA`] and holds
//! every group with its kind and members' details, then classic groups (ADR
//! 0154); version 4 begins with [`SNAPSHOT_MARK`] and [`SNAPSHOT_TXN_KAFKA`]
//! and is version 3's layout with every transaction in the fields of
//! transaction record version 3 (ADR 0155); version 5 begins with
//! [`SNAPSHOT_MARK`] and [`SNAPSHOT_TXN_GROUPS`] and is version 4's layout
//! with every transaction in the fields of transaction record version 4.
//! Versions 3 to 5 are written only when the state holds what records of
//! cluster version 0.5 made, so never before 0.5 is in force; all four are
//! read.
//!
//! A transaction record has three versions: 2, the native fields; 3
//! ([`VERSION_KAFKA`]), which adds the fields Kafka's transactions need
//! ([`TxnMeta::has_kafka_fields`]); and 4 ([`VERSION_GROUPS`]), which adds
//! the groups whose offsets the transaction may take
//! ([`TxnMeta::offset_groups`]). A meta with none of them is written as
//! version 2, so a node of cluster version 0.4 reads it, and one without
//! recorded groups as version 3, as before.

use std::collections::{BTreeMap, BTreeSet};

use bytes::{Buf, BufMut, Bytes, BytesMut};
use lotse_record::{Batch, Control, InternalControl};

use crate::groups::{Committed, GroupsState, OffsetKey, get_offset, put_offset};

const VERSION: u8 = 2;
/// A transaction record with the fields of Kafka's transactions (ADR 0155).
const VERSION_KAFKA: u8 = 3;
/// A transaction record that also names the groups `AddOffsetsToTxn` added (ADR 0155).
const VERSION_GROUPS: u8 = 4;

/// Where a snapshot of version 2 begins with its count of transactional
/// ids, a snapshot of version 3 begins with this, which no such count can
/// be: so many ids would not fit a snapshot.
const SNAPSHOT_MARK: u32 = u32::MAX;
/// The snapshot version after [`SNAPSHOT_MARK`] (ADR 0154).
const SNAPSHOT_KAFKA: u8 = 3;
/// The snapshot version after [`SNAPSHOT_MARK`] whose transactions carry
/// Kafka's fields (ADR 0155).
const SNAPSHOT_TXN_KAFKA: u8 = 4;
/// The snapshot version after [`SNAPSHOT_MARK`] whose transactions carry
/// the groups `AddOffsetsToTxn` added (ADR 0155).
const SNAPSHOT_TXN_GROUPS: u8 = 5;

/// Where a transaction is.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Phase {
    /// No transaction running.
    Empty,
    /// Partitions added, not ended.
    Ongoing,
    /// Decided to commit; markers being written.
    PrepareCommit,
    /// Decided to abort; markers being written.
    PrepareAbort,
    /// Committed everywhere.
    CompleteCommit,
    /// Aborted everywhere.
    CompleteAbort,
}

impl Phase {
    fn to_u8(self) -> u8 {
        match self {
            Phase::Empty => 0,
            Phase::Ongoing => 1,
            Phase::PrepareCommit => 2,
            Phase::PrepareAbort => 3,
            Phase::CompleteCommit => 4,
            Phase::CompleteAbort => 5,
        }
    }

    fn from_u8(v: u8) -> Option<Phase> {
        Some(match v {
            0 => Phase::Empty,
            1 => Phase::Ongoing,
            2 => Phase::PrepareCommit,
            3 => Phase::PrepareAbort,
            4 => Phase::CompleteCommit,
            5 => Phase::CompleteAbort,
            _ => return None,
        })
    }

    /// Markers still to be written: `Some(commit)`.
    pub(crate) fn preparing(self) -> Option<bool> {
        match self {
            Phase::PrepareCommit => Some(true),
            Phase::PrepareAbort => Some(false),
            _ => None,
        }
    }
}

/// The state of one transactional id.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct TxnMeta {
    /// 0 in a record that asks for a new id.
    pub(crate) producer_id: u64,
    pub(crate) epoch: u16,
    pub(crate) phase: Phase,
    pub(crate) timeout_ms: u32,
    /// `(resource id, partition)`.
    pub(crate) partitions: BTreeSet<(u64, u32)>,
    /// Consumer group offsets committed within the transaction.
    pub(crate) offsets: BTreeMap<OffsetKey, Committed>,
    /// The decision kept the epoch: a version-1 Kafka `EndTxn`. Its markers carry `decisions` (ADR 0155).
    pub(crate) same_epoch: bool,
    /// How many same-epoch decisions this transactional id has had; rises by one with each.
    pub(crate) decisions: u64,
    /// The producer id before a version-2 rotation, 0 for none, for a retried `EndTxn`.
    pub(crate) prev_producer_id: u64,
    /// The epoch before the last `InitProducerId` bump, for a retried KIP-360 `InitProducerId`.
    pub(crate) last_epoch: Option<u16>,
    /// The consumer groups whose offsets this transaction may take from a Kafka `TxnOffsetCommit` below version 5:
    /// those a Kafka `AddOffsetsToTxn` added, as Kafka's version-1 verification takes such a commit only once the
    /// transaction holds the group's offsets partition (ADR 0155). `None` for a transaction that records no groups:
    /// one opened natively, or before cluster version 0.5, or read from a record of version 2 or 3, which takes any
    /// group while it is ongoing, as before.
    pub(crate) offset_groups: Option<BTreeSet<String>>,
}

/// Which fields a transaction is written with: the native ones, Kafka's too (record version 3), or also the groups
/// (record version 4).
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
enum Form {
    Native,
    Kafka,
    Groups,
}

impl TxnMeta {
    /// Whether any field only Kafka's transactions set is not at its default, so the record needs version 3 or 4.
    pub(crate) fn has_kafka_fields(&self) -> bool {
        self.same_epoch
            || self.decisions != 0
            || self.prev_producer_id != 0
            || self.last_epoch.is_some()
            || self.offset_groups.is_some()
    }

    fn form(&self) -> Form {
        if self.offset_groups.is_some() {
            Form::Groups
        } else if self.has_kafka_fields() {
            Form::Kafka
        } else {
            Form::Native
        }
    }
}

fn put_meta(b: &mut BytesMut, txn_id: &str, m: &TxnMeta, form: Form) {
    b.put_u16_le(txn_id.len() as u16);
    b.put_slice(txn_id.as_bytes());
    b.put_u64_le(m.producer_id);
    b.put_u16_le(m.epoch);
    b.put_u8(m.phase.to_u8());
    b.put_u32_le(m.timeout_ms);
    b.put_u32_le(m.partitions.len() as u32);
    for (r, p) in &m.partitions {
        b.put_u64_le(*r);
        b.put_u32_le(*p);
    }
    b.put_u32_le(m.offsets.len() as u32);
    for ((g, r, p), c) in &m.offsets {
        b.put_u16_le(g.len() as u16);
        b.put_slice(g.as_bytes());
        put_offset(b, (*r, *p), c);
    }
    if form >= Form::Kafka {
        b.put_u8(u8::from(m.same_epoch));
        b.put_u64_le(m.decisions);
        b.put_u64_le(m.prev_producer_id);
        match m.last_epoch {
            Some(e) => {
                b.put_u8(1);
                b.put_u16_le(e);
            }
            None => b.put_u8(0),
        }
    }
    if form == Form::Groups {
        match &m.offset_groups {
            Some(groups) => {
                b.put_u8(1);
                b.put_u32_le(groups.len() as u32);
                for g in groups {
                    b.put_u16_le(g.len() as u16);
                    b.put_slice(g.as_bytes());
                }
            }
            None => b.put_u8(0),
        }
    }
}

/// Reads one transaction in `form`: record version 3's fields after the offsets from [`Form::Kafka`], then version
/// 4's groups for [`Form::Groups`].
fn get_meta(b: &mut &[u8], form: Form) -> Result<(String, TxnMeta), String> {
    let short = || "transaction record is truncated".to_string();
    if b.remaining() < 2 {
        return Err(short());
    }
    let n = usize::from(b.get_u16_le());
    if b.remaining() < n + 19 {
        return Err(short());
    }
    let txn_id = String::from_utf8(b[..n].to_vec()).map_err(|_| "transactional id is not UTF-8".to_string())?;
    b.advance(n);
    let (producer_id, epoch) = (b.get_u64_le(), b.get_u16_le());
    let phase = Phase::from_u8(b.get_u8()).ok_or("unknown transaction phase")?;
    let timeout_ms = b.get_u32_le();
    let count = b.get_u32_le() as usize;
    if b.remaining() < count.saturating_mul(12) {
        return Err(short());
    }
    let partitions = (0..count).map(|_| (b.get_u64_le(), b.get_u32_le())).collect();
    if b.remaining() < 4 {
        return Err(short());
    }
    let mut offsets = BTreeMap::new();
    for _ in 0..b.get_u32_le() {
        if b.remaining() < 2 {
            return Err(short());
        }
        let n = usize::from(b.get_u16_le());
        if b.remaining() < n {
            return Err(short());
        }
        let g = String::from_utf8(b[..n].to_vec()).map_err(|_| "group id is not UTF-8".to_string())?;
        b.advance(n);
        let ((r, p), c) = get_offset(b)?;
        offsets.insert((g, r, p), c);
    }
    let (mut same_epoch, mut decisions, mut prev_producer_id, mut last_epoch) = (false, 0, 0, None);
    if form >= Form::Kafka {
        if b.remaining() < 18 {
            return Err(short());
        }
        same_epoch = match b.get_u8() {
            0 => false,
            1 => true,
            _ => return Err("transaction record has an unknown flag".into()),
        };
        decisions = b.get_u64_le();
        prev_producer_id = b.get_u64_le();
        if b.remaining() < 1 {
            return Err(short());
        }
        last_epoch = match b.get_u8() {
            0 => None,
            1 if b.remaining() >= 2 => Some(b.get_u16_le()),
            1 => return Err(short()),
            _ => return Err("transaction record has an unknown flag".into()),
        };
    }
    let mut offset_groups = None;
    if form == Form::Groups {
        if b.remaining() < 1 {
            return Err(short());
        }
        offset_groups = match b.get_u8() {
            0 => None,
            1 => {
                if b.remaining() < 4 {
                    return Err(short());
                }
                let mut groups = BTreeSet::new();
                for _ in 0..b.get_u32_le() {
                    if b.remaining() < 2 {
                        return Err(short());
                    }
                    let n = usize::from(b.get_u16_le());
                    if b.remaining() < n {
                        return Err(short());
                    }
                    groups.insert(String::from_utf8(b[..n].to_vec()).map_err(|_| "group id is not UTF-8".to_string())?);
                    b.advance(n);
                }
                Some(groups)
            }
            _ => return Err("transaction record has an unknown flag".into()),
        };
    }
    Ok((
        txn_id,
        TxnMeta {
            producer_id,
            epoch,
            phase,
            timeout_ms,
            partitions,
            offsets,
            same_epoch,
            decisions,
            prev_producer_id,
            last_epoch,
            offset_groups,
        },
    ))
}

/// The record that sets `txn_id` to `meta`, as an internal control batch: version 4 when `meta` records the groups
/// `AddOffsetsToTxn` added, version 3 when it has Kafka's other fields, version 2 otherwise. [`Unwritten::TooLarge`](crate::groups::Unwritten) when it would be longer than a batch, which
/// a transaction's partitions and offsets, added up over its requests, can make it, and
/// [`Unwritten::BeforeKafka`](crate::groups::Unwritten) for a meta with Kafka's fields unless `writes_kafka` (cluster
/// version 0.5 in force): nothing may write what a node of 0.4 cannot read.
pub(crate) fn record(txn_id: &str, meta: &TxnMeta, writes_kafka: bool) -> Result<Bytes, crate::groups::Unwritten> {
    let form = meta.form();
    if form != Form::Native && !writes_kafka {
        return Err(crate::groups::Unwritten::BeforeKafka);
    }
    let mut b = BytesMut::new();
    b.put_u8(match form {
        Form::Native => VERSION,
        Form::Kafka => VERSION_KAFKA,
        Form::Groups => VERSION_GROUPS,
    });
    put_meta(&mut b, txn_id, meta, form);
    lotse_record::internal_control_batch(InternalControl::TxnState, &b).map_err(|_| crate::groups::Unwritten::TooLarge)
}

/// The record that forgets `keys` (ADR 0069): a tenant incarnation that
/// is gone left them.
pub(crate) fn forget_record(keys: &[String]) -> Bytes {
    let mut b = BytesMut::new();
    b.put_u8(VERSION);
    b.put_u32_le(keys.len() as u32);
    for k in keys {
        b.put_u16_le(k.len() as u16);
        b.put_slice(k.as_bytes());
    }
    lotse_record::internal_control_batch(InternalControl::Forget, &b).expect("one record")
}

fn decode_forget(mut b: &[u8]) -> Result<Vec<String>, String> {
    let short = || "forget record is truncated".to_string();
    if b.remaining() < 5 || b.get_u8() != VERSION {
        return Err("forget record has an unknown version".into());
    }
    let mut out = Vec::new();
    for _ in 0..b.get_u32_le() {
        if b.remaining() < 2 {
            return Err(short());
        }
        let n = usize::from(b.get_u16_le());
        if b.remaining() < n {
            return Err(short());
        }
        out.push(String::from_utf8(b[..n].to_vec()).map_err(|_| "a key is not UTF-8".to_string())?);
        b.advance(n);
    }
    if b.has_remaining() {
        return Err("forget record has trailing bytes".into());
    }
    Ok(out)
}

/// See the module docs.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(crate) struct CoordinatorState {
    txns: BTreeMap<String, TxnMeta>,
    groups: GroupsState,
}

impl CoordinatorState {
    /// The state of `txn_id`, as applied.
    pub(crate) fn get(&self, txn_id: &str) -> Option<&TxnMeta> {
        self.txns.get(txn_id)
    }

    /// Every transactional id and its state.
    pub(crate) fn iter(&self) -> impl Iterator<Item = (&String, &TxnMeta)> {
        self.txns.iter()
    }

    /// Consumer groups and their committed offsets, as applied.
    pub(crate) fn groups(&self) -> &GroupsState {
        &self.groups
    }

    /// Whether an open transaction holds an offset for `key` that is not
    /// committed yet.
    pub(crate) fn offset_pending(&self, key: &OffsetKey) -> bool {
        self.txns.values().any(|m| m.phase == Phase::Ongoing && m.offsets.contains_key(key))
    }

    /// Applies a committed batch at `first..=last`; anything but a
    /// coordinator record is ignored. A damaged record is an error: the log
    /// cannot be trusted.
    pub(crate) fn applied(&mut self, last: u64, batch: &Batch) -> Result<(), String> {
        let payload = match lotse_record::control(batch) {
            Ok(Some(Control::Internal(InternalControl::TxnState, payload))) => payload,
            Ok(Some(Control::Internal(InternalControl::GroupState, payload))) => {
                return self.groups.apply_group(&payload);
            }
            Ok(Some(Control::Internal(InternalControl::GroupOffsets, payload))) => {
                return self.groups.apply_offsets(&payload);
            }
            Ok(Some(Control::Internal(InternalControl::ClassicGroup, payload))) => {
                return self.groups.apply_classic(&payload);
            }
            Ok(Some(Control::Internal(InternalControl::Forget, payload))) => {
                for key in decode_forget(&payload)? {
                    self.forget(&key);
                }
                return Ok(());
            }
            _ => return Ok(()),
        };
        let mut b = &payload[..];
        let form = match if b.remaining() < 1 { 0 } else { b.get_u8() } {
            VERSION => Form::Native,
            VERSION_KAFKA => Form::Kafka,
            VERSION_GROUPS => Form::Groups,
            _ => return Err("transaction record has an unknown version".into()),
        };
        let (txn_id, mut meta) = get_meta(&mut b, form)?;
        if meta.producer_id == 0 {
            meta.producer_id = last;
        }
        // The decision is durable: the transaction's offsets take effect.
        if meta.phase == Phase::PrepareCommit {
            for (k, c) in &meta.offsets {
                self.groups.offsets.insert(k.clone(), c.clone());
            }
        }
        self.txns.insert(txn_id, meta);
        Ok(())
    }

    /// Drops everything under `key`: the transactional id or the group of
    /// that key, whatever its kind, and the group's committed offsets (ADR
    /// 0069).
    fn forget(&mut self, key: &str) {
        self.txns.remove(key);
        self.groups.groups.remove(key);
        self.groups.classic.remove(key);
        self.groups.offsets.retain(|(g, _, _), _| g != key);
    }

    /// Every key under which this state holds something: transactional
    /// ids, groups, and groups with committed offsets only.
    pub(crate) fn keys(&self) -> BTreeSet<&str> {
        let mut out: BTreeSet<&str> = self.txns.keys().map(String::as_str).collect();
        out.extend(self.groups.groups.keys().map(String::as_str));
        out.extend(self.groups.classic.keys().map(String::as_str));
        out.extend(self.groups.offsets.keys().map(|(g, _, _)| g.as_str()));
        out
    }

    /// The applied state, for a snapshot.
    pub(crate) fn encode(&self) -> Bytes {
        let mut b = BytesMut::new();
        let txn_form = self.txns.values().map(TxnMeta::form).max().unwrap_or(Form::Native);
        let kafka = txn_form != Form::Native || self.groups.needs_kafka_form();
        if kafka {
            b.put_u32_le(SNAPSHOT_MARK);
            b.put_u8(match txn_form {
                Form::Native => SNAPSHOT_KAFKA,
                Form::Kafka => SNAPSHOT_TXN_KAFKA,
                Form::Groups => SNAPSHOT_TXN_GROUPS,
            });
        }
        b.put_u32_le(self.txns.len() as u32);
        for (id, m) in &self.txns {
            put_meta(&mut b, id, m, txn_form);
        }
        if kafka {
            self.groups.encode_kafka(&mut b);
        } else {
            self.groups.encode(&mut b);
            // Optional, at the end: a snapshot without instance ids reads
            // as before them (ADR 0072).
            self.groups.encode_instances(&mut b);
        }
        b.freeze()
    }

    /// Replaces everything with a snapshot's state.
    pub(crate) fn restore(&mut self, mut b: &[u8]) -> Result<(), String> {
        let short = || "coordinator state is truncated".to_string();
        if b.remaining() < 4 {
            return Err(short());
        }
        let kafka = b[..4] == SNAPSHOT_MARK.to_le_bytes();
        let mut txn_form = Form::Native;
        if kafka {
            b.advance(4);
            match if b.remaining() < 1 { 0 } else { b.get_u8() } {
                SNAPSHOT_KAFKA => {}
                SNAPSHOT_TXN_KAFKA => txn_form = Form::Kafka,
                SNAPSHOT_TXN_GROUPS => txn_form = Form::Groups,
                _ => return Err("coordinator state has an unknown version".into()),
            }
            if b.remaining() < 4 {
                return Err(short());
            }
        }
        let mut txns = BTreeMap::new();
        for _ in 0..b.get_u32_le() {
            let (id, m) = get_meta(&mut b, txn_form)?;
            txns.insert(id, m);
        }
        let groups = if kafka {
            GroupsState::decode_kafka(&mut b)?
        } else {
            let mut groups = GroupsState::decode(&mut b)?;
            if b.has_remaining() {
                groups.decode_instances(&mut b)?;
            }
            groups
        };
        if b.has_remaining() {
            return Err("coordinator state has trailing bytes".into());
        }
        self.txns = txns;
        self.groups = groups;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A native meta: Kafka's fields all at their defaults.
    fn plain() -> TxnMeta {
        TxnMeta {
            producer_id: 17,
            epoch: 1,
            phase: Phase::Ongoing,
            timeout_ms: 1_000,
            partitions: BTreeSet::new(),
            offsets: BTreeMap::new(),
            same_epoch: false,
            decisions: 0,
            prev_producer_id: 0,
            last_epoch: None,
            offset_groups: None,
        }
    }

    /// A meta with every Kafka field set.
    fn kafka_meta() -> TxnMeta {
        TxnMeta {
            same_epoch: true,
            decisions: 7,
            prev_producer_id: 12,
            last_epoch: Some(4),
            partitions: [(7, 0), (7, 1)].into(),
            offsets: [(("g".to_string(), 7, 0), Committed { offset: 5, leader_term: 1, metadata: Some("m".into()) })]
                .into(),
            ..plain()
        }
    }

    fn payload_version(record: &Bytes) -> u8 {
        match lotse_record::control(&Batch::parse(record).unwrap().0) {
            Ok(Some(Control::Internal(InternalControl::TxnState, p))) => p[0],
            other => panic!("not a transaction record: {other:?}"),
        }
    }

    #[test]
    fn a_transaction_record_past_a_batch_is_none() {
        // 12 bytes a partition: 100,000 partitions are past any batch, as `AddPartitionsToTxn` could add them up.
        let partitions: BTreeSet<(u64, u32)> = (0..100_000).map(|p| (7, p)).collect();
        let meta = TxnMeta {
            producer_id: 1,
            epoch: 0,
            phase: Phase::Ongoing,
            timeout_ms: 60_000,
            partitions,
            offsets: BTreeMap::new(),
            ..plain()
        };
        assert_eq!(record("t", &meta, true), Err(crate::groups::Unwritten::TooLarge));
        let small = TxnMeta { partitions: BTreeSet::from([(7, 0)]), ..meta };
        assert!(record("t", &small, false).is_ok());
    }

    #[test]
    fn records_apply_and_the_state_round_trips() {
        let mut s = CoordinatorState::default();
        let m = TxnMeta {
            producer_id: 0,
            epoch: 0,
            phase: Phase::Empty,
            timeout_ms: 60_000,
            partitions: BTreeSet::new(),
            offsets: BTreeMap::new(),
            ..plain()
        };
        let r = record("payments", &m, false).unwrap();
        s.applied(17, &Batch::parse(&r).unwrap().0).unwrap();
        assert_eq!(s.get("payments").unwrap().producer_id, 17, "a new id is the record's index");
        let m2 = TxnMeta {
            producer_id: 17,
            epoch: 3,
            phase: Phase::PrepareCommit,
            timeout_ms: 1_000,
            partitions: [(7, 0), (7, 1)].into(),
            offsets: BTreeMap::new(),
            ..plain()
        };
        s.applied(20, &Batch::parse(&record("payments", &m2, false).unwrap()).unwrap().0).unwrap();
        assert_eq!(s.get("payments"), Some(&m2));
        // Offsets in a transaction wait for its commit decision.
        let key = ("g".to_string(), 7, 0);
        let c = Committed { offset: 5, leader_term: 1, metadata: None };
        let ongoing = TxnMeta { phase: Phase::Ongoing, offsets: [(key.clone(), c.clone())].into(), ..m2.clone() };
        s.applied(21, &Batch::parse(&record("payments", &ongoing, false).unwrap()).unwrap().0).unwrap();
        assert!(s.offset_pending(&key) && !s.groups().offsets.contains_key(&key));
        let commit = TxnMeta { phase: Phase::PrepareCommit, ..ongoing.clone() };
        s.applied(22, &Batch::parse(&record("payments", &commit, false).unwrap()).unwrap().0).unwrap();
        assert!(!s.offset_pending(&key) && s.groups().offsets.get(&key) == Some(&c), "committed with the decision");
        let other = ("g".to_string(), 7, 1);
        let aborted =
            TxnMeta { phase: Phase::PrepareAbort, offsets: [(other.clone(), c.clone())].into(), ..m2.clone() };
        s.applied(23, &Batch::parse(&record("payments", &aborted, false).unwrap()).unwrap().0).unwrap();
        assert!(!s.groups().offsets.contains_key(&other), "an abort drops them");
        // Forgetting a key drops its transaction, group and offsets, and
        // nothing else.
        let mut f = s.clone();
        f.groups.offsets.insert(("h".to_string(), 7, 0), c.clone());
        f.applied(24, &Batch::parse(&forget_record(&["payments".into(), "g".into()])).unwrap().0).unwrap();
        assert!(f.get("payments").is_none() && !f.groups().offsets.keys().any(|(g, ..)| g == "g"));
        assert_eq!(f.keys(), BTreeSet::from(["h"]));
        let bytes = s.encode();
        let mut back = CoordinatorState::default();
        back.restore(&bytes).unwrap();
        assert_eq!(back, s);
        for cut in 0..bytes.len() {
            assert!(CoordinatorState::default().restore(&bytes[..cut]).is_err(), "cut at {cut}");
        }
    }

    /// A coordinator state holding what only cluster version 0.5 writes: a
    /// KIP-848 group with its members' details and a classic group.
    fn with_kafka_groups() -> CoordinatorState {
        use crate::classic::{ClassicMember, ClassicStable};
        use crate::groups::{GroupKind, GroupMeta, MemberMeta};
        let mut s = native_state();
        let member = MemberMeta {
            epoch: 3,
            subscribed: [7].into(),
            assigned: [(7, 0)].into(),
            target: [(7, 0), (7, 1)].into(),
            client_id: "rdkafka".into(),
            client_host: "/10.0.0.7".into(),
            rack: Some("eu-1a".into()),
            server_assignor: Some("range".into()),
            instance_id: Some("w1".into()),
            ..MemberMeta::default()
        };
        let g = GroupMeta { epoch: 5, kind: GroupKind::Kafka, members: [("k1".to_string(), member)].into() };
        s.groups.groups.insert("kip848".into(), g);
        let classic = ClassicStable {
            protocol_type: "consumer".into(),
            protocol: Some("range".into()),
            generation: 2,
            leader: Some("c1".into()),
            members: [(
                "c1".to_string(),
                ClassicMember {
                    instance_id: None,
                    client_id: "rdkafka".into(),
                    client_host: "/10.0.0.8".into(),
                    session_timeout_ms: 45_000,
                    rebalance_timeout_ms: 300_000,
                    protocols: vec![("range".into(), Bytes::from_static(b"meta"))],
                    assignment: Bytes::from_static(b"assigned"),
                },
            )]
            .into(),
        };
        s.groups.classic.insert("classic".into(), classic);
        s.groups.classic.insert("empty".into(), ClassicStable { generation: 4, ..ClassicStable::default() });
        s
    }

    /// A coordinator state with only what cluster version 0.4 writes.
    fn native_state() -> CoordinatorState {
        use crate::groups::{GroupMeta, MemberMeta};
        let mut s = CoordinatorState::default();
        let m = TxnMeta { partitions: [(7, 0)].into(), ..plain() };
        s.txns.insert("payments".into(), m);
        let member = MemberMeta {
            epoch: 1,
            subscribed: [7].into(),
            instance_id: Some("w".into()),
            pattern: Some("orders-.*".into()),
            ..MemberMeta::default()
        };
        let g = GroupMeta { epoch: 2, members: [("n1".to_string(), member)].into(), ..GroupMeta::default() };
        s.groups.groups.insert("native".into(), g);
        s.groups.offsets.insert(("native".into(), 7, 0), Committed { offset: 3, leader_term: 1, metadata: None });
        s
    }

    #[test]
    fn coordinator_snapshot_version_3_round_trips_classic_groups() {
        let s = with_kafka_groups();
        let bytes = s.encode();
        assert_eq!(bytes[..5], [0xff, 0xff, 0xff, 0xff, SNAPSHOT_KAFKA], "version 3");
        let mut back = CoordinatorState::default();
        back.restore(&bytes).unwrap();
        assert_eq!(back, s);
        for cut in 0..bytes.len() {
            assert!(CoordinatorState::default().restore(&bytes[..cut]).is_err(), "cut at {cut}");
        }
        let mut longer = bytes.to_vec();
        longer.push(0);
        assert!(CoordinatorState::default().restore(&longer).is_err(), "trailing bytes");
    }

    #[test]
    fn coordinator_snapshot_version_2_still_reads() {
        // What 0.4 holds is written as before, so a node of 0.4 reads it;
        // only state that 0.5's records made needs version 3.
        let s = native_state();
        let bytes = s.encode();
        assert_eq!(bytes[..4], 1u32.to_le_bytes(), "begins with the count of transactional ids, as version 2");
        let mut back = CoordinatorState::default();
        back.restore(&bytes).unwrap();
        assert_eq!(back, s);
        assert!(back.groups().classic.is_empty());
        // A version 2 snapshot written by hand, as 0.4 wrote it.
        let mut b = BytesMut::new();
        b.put_u32_le(1);
        put_meta(&mut b, "payments", &s.txns["payments"], Form::Native);
        s.groups.encode(&mut b);
        s.groups.encode_instances(&mut b);
        let mut old = CoordinatorState::default();
        old.restore(&b).unwrap();
        assert_eq!(old, s);
    }

    #[test]
    fn classic_records_apply_and_are_forgotten_with_their_key() {
        let mut s = CoordinatorState::default();
        let g = with_kafka_groups().groups.classic["classic"].clone();
        let record = crate::classic::classic_record("classic", &g, true).unwrap();
        s.applied(5, &Batch::parse(&record).unwrap().0).unwrap();
        assert_eq!(s.groups().classic["classic"], g);
        assert_eq!(s.keys(), BTreeSet::from(["classic"]));
        s.applied(6, &Batch::parse(&forget_record(&["classic".into()])).unwrap().0).unwrap();
        assert!(s.groups().classic.is_empty());
    }

    #[test]
    fn txn_record_version_3_round_trips_the_kafka_fields() {
        let m = kafka_meta();
        assert!(m.has_kafka_fields());
        let r = record("payments", &m, true).unwrap();
        assert_eq!(payload_version(&r), VERSION_KAFKA);
        let mut s = CoordinatorState::default();
        s.applied(30, &Batch::parse(&r).unwrap().0).unwrap();
        assert_eq!(s.get("payments"), Some(&m));
        // Each field alone makes the record version 3, and `last_epoch` of 0 is not none.
        for one in [
            TxnMeta { same_epoch: true, ..plain() },
            TxnMeta { decisions: 1, ..plain() },
            TxnMeta { prev_producer_id: 3, ..plain() },
            TxnMeta { last_epoch: Some(0), ..plain() },
        ] {
            assert!(one.has_kafka_fields());
            let mut s = CoordinatorState::default();
            let r = record("t", &one, true).unwrap();
            assert_eq!(payload_version(&r), VERSION_KAFKA);
            s.applied(31, &Batch::parse(&r).unwrap().0).unwrap();
            assert_eq!(s.get("t"), Some(&one));
        }
        assert!(!plain().has_kafka_fields());
    }

    #[test]
    fn txn_record_version_3_that_is_cut_or_flagged_wrongly_is_an_error() {
        let r = record("t", &kafka_meta(), true).unwrap();
        let Ok(Some(Control::Internal(InternalControl::TxnState, payload))) =
            lotse_record::control(&Batch::parse(&r).unwrap().0)
        else {
            panic!("a transaction record")
        };
        for cut in 1..payload.len() {
            let batch = lotse_record::internal_control_batch(InternalControl::TxnState, &payload[..cut]).unwrap();
            assert!(CoordinatorState::default().applied(1, &Batch::parse(&batch).unwrap().0).is_err(), "cut at {cut}");
        }
    }

    #[test]
    fn txn_record_version_2_reads_with_defaults() {
        // As 0.4 wrote it: version 2, no Kafka fields after the offsets.
        let m = TxnMeta { partitions: [(7, 0)].into(), ..plain() };
        let mut b = BytesMut::new();
        b.put_u8(VERSION);
        put_meta(&mut b, "payments", &m, Form::Native);
        let batch = lotse_record::internal_control_batch(InternalControl::TxnState, &b).unwrap();
        let mut s = CoordinatorState::default();
        s.applied(9, &Batch::parse(&batch).unwrap().0).unwrap();
        let got = s.get("payments").unwrap();
        assert_eq!(got, &m);
        assert!(!got.same_epoch && got.decisions == 0 && got.prev_producer_id == 0 && got.last_epoch.is_none());
    }

    #[test]
    fn a_native_meta_is_written_as_version_2_while_0_4_is_in_force() {
        let m = TxnMeta { partitions: [(7, 0)].into(), ..plain() };
        for writes_kafka in [false, true] {
            assert_eq!(payload_version(&record("t", &m, writes_kafka).unwrap()), VERSION);
        }
    }

    #[test]
    fn a_meta_with_kafka_fields_is_not_written_while_0_4_is_in_force() {
        assert_eq!(record("t", &kafka_meta(), false), Err(crate::groups::Unwritten::BeforeKafka));
        assert!(record("t", &TxnMeta { last_epoch: Some(0), ..plain() }, false).is_err());
        assert!(record("t", &kafka_meta(), true).is_ok());
    }

    #[test]
    fn coordinator_snapshot_version_4_round_trips_kafka_fields() {
        let mut s = native_state();
        s.txns.insert("kafka".into(), kafka_meta());
        let bytes = s.encode();
        assert_eq!(bytes[..5], [0xff, 0xff, 0xff, 0xff, SNAPSHOT_TXN_KAFKA], "version 4");
        let mut back = CoordinatorState::default();
        back.restore(&bytes).unwrap();
        assert_eq!(back, s);
        for cut in 0..bytes.len() {
            assert!(CoordinatorState::default().restore(&bytes[..cut]).is_err(), "cut at {cut}");
        }
        let mut longer = bytes.to_vec();
        longer.push(0);
        assert!(CoordinatorState::default().restore(&longer).is_err(), "trailing bytes");
        // With Kafka groups too.
        let mut both = with_kafka_groups();
        both.txns.insert("kafka".into(), kafka_meta());
        let mut back = CoordinatorState::default();
        back.restore(&both.encode()).unwrap();
        assert_eq!(back, both);
    }

    #[test]
    fn coordinator_snapshot_versions_2_and_3_still_read() {
        let v2 = native_state();
        let mut back = CoordinatorState::default();
        back.restore(&v2.encode()).unwrap();
        assert_eq!(back, v2);
        let v3 = with_kafka_groups();
        let bytes = v3.encode();
        assert_eq!(bytes[4], SNAPSHOT_KAFKA);
        let mut back = CoordinatorState::default();
        back.restore(&bytes).unwrap();
        assert_eq!(back, v3);
        assert!(back.txns.values().all(|m| !m.has_kafka_fields()), "version 3 reads with defaults");
        let mut unknown = bytes.to_vec();
        unknown[4] = 6;
        assert!(CoordinatorState::default().restore(&unknown).is_err());
    }

    /// A meta that records the groups `AddOffsetsToTxn` added.
    fn groups_meta() -> TxnMeta {
        TxnMeta { offset_groups: Some(["readers".to_string(), "others".to_string()].into()), ..kafka_meta() }
    }

    #[test]
    fn txn_record_version_4_round_trips_the_groups() {
        for m in [groups_meta(), TxnMeta { offset_groups: Some(BTreeSet::new()), ..plain() }] {
            assert!(m.has_kafka_fields(), "recorded groups, even none, are a field of 0.5");
            let r = record("payments", &m, true).unwrap();
            assert_eq!(payload_version(&r), VERSION_GROUPS);
            let mut s = CoordinatorState::default();
            s.applied(30, &Batch::parse(&r).unwrap().0).unwrap();
            assert_eq!(s.get("payments"), Some(&m));
        }
        // Without recorded groups the record is version 3 or 2, as before.
        assert_eq!(payload_version(&record("t", &kafka_meta(), true).unwrap()), VERSION_KAFKA);
        assert_eq!(payload_version(&record("t", &plain(), true).unwrap()), VERSION);
    }

    #[test]
    fn txn_record_version_4_is_not_written_while_0_4_is_in_force() {
        let none = TxnMeta { offset_groups: Some(BTreeSet::new()), ..plain() };
        assert_eq!(record("t", &none, false), Err(crate::groups::Unwritten::BeforeKafka));
        assert_eq!(record("t", &groups_meta(), false), Err(crate::groups::Unwritten::BeforeKafka));
    }

    #[test]
    fn txn_record_version_4_that_is_cut_or_flagged_wrongly_is_an_error() {
        let r = record("t", &groups_meta(), true).unwrap();
        let Ok(Some(Control::Internal(InternalControl::TxnState, payload))) =
            lotse_record::control(&Batch::parse(&r).unwrap().0)
        else {
            panic!("a transaction record")
        };
        for cut in 1..payload.len() {
            let batch = lotse_record::internal_control_batch(InternalControl::TxnState, &payload[..cut]).unwrap();
            assert!(CoordinatorState::default().applied(1, &Batch::parse(&batch).unwrap().0).is_err(), "cut at {cut}");
        }
        // The flag before the groups: 0 none, 1 some, anything else an error.
        let flag_at = payload.len() - (4 + 2 + "others".len() + 2 + "readers".len()) - 1;
        assert_eq!(payload[flag_at], 1);
        let mut wrong = payload.to_vec();
        wrong[flag_at] = 2;
        let batch = lotse_record::internal_control_batch(InternalControl::TxnState, &wrong).unwrap();
        assert!(CoordinatorState::default().applied(1, &Batch::parse(&batch).unwrap().0).is_err());
    }

    #[test]
    fn coordinator_snapshot_version_5_round_trips_the_groups() {
        let mut s = native_state();
        s.txns.insert("kafka".into(), kafka_meta());
        s.txns.insert("groups".into(), groups_meta());
        let bytes = s.encode();
        assert_eq!(bytes[..5], [0xff, 0xff, 0xff, 0xff, SNAPSHOT_TXN_GROUPS], "version 5");
        let mut back = CoordinatorState::default();
        back.restore(&bytes).unwrap();
        assert_eq!(back, s, "a transaction without recorded groups reads back without them");
        for cut in 0..bytes.len() {
            assert!(CoordinatorState::default().restore(&bytes[..cut]).is_err(), "cut at {cut}");
        }
        let mut longer = bytes.to_vec();
        longer.push(0);
        assert!(CoordinatorState::default().restore(&longer).is_err(), "trailing bytes");
        // Without recorded groups, version 4 as before.
        s.txns.remove("groups");
        assert_eq!(s.encode()[4], SNAPSHOT_TXN_KAFKA);
    }

    #[test]
    fn a_snapshot_without_kafka_fields_is_not_written_as_version_4() {
        let v2 = native_state().encode();
        assert_eq!(v2[..4], 1u32.to_le_bytes(), "version 2, as before");
        let v3 = with_kafka_groups().encode();
        assert_eq!(v3[..5], [0xff, 0xff, 0xff, 0xff, SNAPSHOT_KAFKA], "version 3, as before");
    }
}
