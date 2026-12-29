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
//! with every transaction in the fields of transaction record version 4;
//! version 6 begins with [`SNAPSHOT_MARK`] and [`SNAPSHOT_SHARES`] and is
//! version 5's layout followed by the share groups' settled states
//! ([`ShareStates`]), written whenever any is held or was deleted. Versions 3 to 6 are
//! written only when the state holds what records of cluster version 0.5
//! made, so never before 0.5 is in force; all five are read.
//!
//! Version 7 begins with [`SNAPSHOT_MARK`] and [`SNAPSHOT_OFFSETS`] and is
//! version 6's layout followed by what the offsets topic has not been told
//! ([`DirtyState`], ADR 0169), written while a tenant's topic is filled.
//!
//! Share groups' settled states (Kafka's share-group state, KIP-932) are
//! records of their own (internal control type 13, [`crate::share::record`]),
//! applied into [`ShareStates`]: a write with a lower leader or state epoch
//! than the state held changes nothing on any replica. They belong to the
//! share group: the record that deletes it drops them with it, and while any
//! is held no other kind of group takes its id
//! ([`GroupsState::apply_group`]).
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

use crate::groups::{Committed, GroupKind, GroupMeta, GroupsState, OffsetKey, get_offset, get_str, put_offset};
use crate::offsets_topic::{Dirty, DirtyKey, DirtyState, OffsetsRecord, parse_offsets_topic_record};
use crate::share::record::{ShareRecord, parse_share};
use crate::share::states::ShareStates;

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
/// The snapshot version after [`SNAPSHOT_MARK`] that is version 5's layout
/// followed by the share states.
const SNAPSHOT_SHARES: u8 = 6;
/// The snapshot version after [`SNAPSHOT_MARK`] that is version 6's layout,
/// its share states there even when none are held, followed by what the
/// offsets topic has not been told (ADR 0169).
const SNAPSHOT_OFFSETS: u8 = 7;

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

/// What the offsets topic shows of one group.
struct GroupView {
    id: String,
    kafka: Option<GroupMeta>,
    classic: Option<crate::classic::ClassicStable>,
    offsets: BTreeSet<OffsetKey>,
}

/// See the module docs.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(crate) struct CoordinatorState {
    txns: BTreeMap<String, TxnMeta>,
    groups: GroupsState,
    shares: ShareStates,
    dirty: DirtyState,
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

    /// Share groups' settled states, as applied.
    pub(crate) fn shares(&self) -> &ShareStates {
        &self.shares
    }

    /// What the offsets topic has not been told.
    pub(crate) fn dirty(&self) -> &DirtyState {
        &self.dirty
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
        let now = Dirty { seq: last, time_ms: batch.base_timestamp() };
        let payload = match lotse_record::control(batch) {
            Ok(Some(Control::Internal(InternalControl::TxnState, payload))) => payload,
            Ok(Some(Control::Internal(InternalControl::GroupState, payload))) => {
                let before = self.watched(&payload);
                let id = self.groups.apply_group(&payload, |id| self.shares.holds(id))?;
                self.shares_of_share_groups_only(&id);
                self.mark_changes(before, now);
                return Ok(());
            }
            Ok(Some(Control::Internal(InternalControl::GroupOffsets, payload))) => {
                for key in self.groups.apply_offsets(&payload)? {
                    self.dirty.mark(DirtyKey::Offset(key), now);
                }
                return Ok(());
            }
            Ok(Some(Control::Internal(InternalControl::ClassicGroup, payload))) => {
                let before = self.watched(&payload);
                let id = self.groups.apply_classic(&payload, |id| self.shares.holds(id))?;
                self.shares_of_share_groups_only(&id);
                self.mark_changes(before, now);
                return Ok(());
            }
            Ok(Some(Control::Internal(InternalControl::OffsetsTopic, payload))) => {
                match parse_offsets_topic_record(&payload)? {
                    OffsetsRecord::Enable { tenant, incarnation } => self.enable(tenant, incarnation, now),
                    OffsetsRecord::Disable { tenant } => {
                        self.dirty.tenants.remove(&tenant);
                        self.dirty.keys.retain(|k, _| crate::client::ids::parse(k.group()).0 != tenant);
                    }
                    OffsetsRecord::Copied { tenant, through } => self
                        .dirty
                        .keys
                        .retain(|k, d| d.seq > through || crate::client::ids::parse(k.group()).0 != tenant),
                }
                return Ok(());
            }
            Ok(Some(Control::Internal(InternalControl::ShareState, payload))) => {
                let record = parse_share(&payload).map_err(|e| e.to_string())?;
                // Share states belong to share groups: a record made before another kind of group took the id
                // changes nothing.
                if let ShareRecord::Write { group, .. }
                | ShareRecord::Claim { group, .. }
                | ShareRecord::Init { group, .. }
                | ShareRecord::Alter { group, .. } = &record
                    && self.groups.has_members_of_another_kind_than_share(group)
                {
                    return Ok(());
                }
                if let ShareRecord::Alter { group, .. } = &record {
                    // Kafka's alter creates the group it names, without members.
                    let share = || GroupMeta { kind: GroupKind::Share, ..GroupMeta::default() };
                    self.groups.groups.entry(group.clone()).or_insert_with(share);
                }
                self.shares.apply(record);
                return Ok(());
            }
            Ok(Some(Control::Internal(InternalControl::Forget, payload))) => {
                for key in decode_forget(&payload)? {
                    let before = self.dirty.wants(&key).then(|| self.group_view(key.clone()));
                    self.forget(&key);
                    self.mark_changes(before, now);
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
        // The decision is durable: the transaction's offsets take effect. A share group has no committed offsets
        // (Kafka's `ShareGroup.validateOffsetCommit`): a transaction that took a group's offsets before the group
        // became a share group commits none for it, decided on the applied state, so alike on every replica.
        if meta.phase == Phase::PrepareCommit {
            for (k, c) in &meta.offsets {
                if self.groups.groups.get(&k.0).is_some_and(|g| g.kind == GroupKind::Share) {
                    continue;
                }
                self.groups.offsets.insert(k.clone(), c.clone());
                self.dirty.mark(DirtyKey::Offset(k.clone()), now);
            }
        }
        self.txns.insert(txn_id, meta);
        Ok(())
    }

    /// What the offsets topic shows of the group a group record names, before it applies: `None` when its changes
    /// are not kept. Records of every kind begin with their version and the group's id.
    fn watched(&self, payload: &[u8]) -> Option<GroupView> {
        let id = payload.get(1..).and_then(|mut b| get_str(&mut b).ok())?;
        self.dirty.wants(&id).then(|| self.group_view(id))
    }

    fn group_view(&self, id: String) -> GroupView {
        let offsets = self.offsets_of(&id).cloned().collect();
        let kafka = self.groups.groups.get(&id).filter(|g| g.kind == GroupKind::Kafka).cloned();
        let classic = self.groups.classic.get(&id).cloned();
        GroupView { id, kafka, classic, offsets }
    }

    fn offsets_of<'a>(&'a self, id: &'a str) -> impl Iterator<Item = &'a OffsetKey> {
        self.groups.offsets.range((id.to_string(), 0, 0)..).map(|(k, _)| k).take_while(move |k| k.0 == id)
    }

    /// Marks what differs between `before` and the group as it is now.
    fn mark_changes(&mut self, before: Option<GroupView>, now: Dirty) {
        let Some(before) = before else {
            return;
        };
        let after = self.group_view(before.id.clone());
        let id = &before.id;
        for gone in before.offsets.difference(&after.offsets) {
            self.dirty.mark(DirtyKey::Offset(gone.clone()), now);
        }
        if before.classic != after.classic {
            self.dirty.mark(DirtyKey::Classic(id.clone()), now);
        }
        if before.kafka != after.kafka {
            self.dirty.mark(DirtyKey::Consumer(id.clone()), now);
            let empty = BTreeMap::new();
            let was = before.kafka.as_ref().map_or(&empty, |g| &g.members);
            let is = after.kafka.as_ref().map_or(&empty, |g| &g.members);
            for member in was.keys().chain(is.keys()) {
                if was.get(member) != is.get(member) {
                    self.dirty.mark(DirtyKey::Member(id.clone(), member.clone()), now);
                }
            }
        }
    }

    /// Keeps `tenant`'s changes from here on, and queues everything it has.
    fn enable(&mut self, tenant: String, incarnation: u64, now: Dirty) {
        self.dirty.keys.retain(|k, _| crate::client::ids::parse(k.group()).0 != tenant);
        self.dirty.tenants.insert(tenant.clone(), incarnation);
        // What the tenant has: each offset by itself, a group's records together.
        let theirs = |key: &str| crate::client::ids::parse(key).0 == tenant;
        let offsets = self.groups.offsets.keys().filter(|k| theirs(&k.0));
        let mut places: Vec<Vec<DirtyKey>> = offsets.map(|k| vec![DirtyKey::Offset(k.clone())]).collect();
        let mut groups: BTreeMap<&str, Vec<DirtyKey>> = BTreeMap::new();
        for id in self.groups.classic.keys().filter(|id| theirs(id)) {
            groups.entry(id).or_default().push(DirtyKey::Classic(id.clone()));
        }
        for (id, g) in self.groups.groups.iter().filter(|(id, g)| g.kind == GroupKind::Kafka && theirs(id)) {
            let keys = groups.entry(id).or_default();
            keys.push(DirtyKey::Consumer(id.clone()));
            keys.extend(g.members.keys().map(|member| DirtyKey::Member(id.clone(), member.clone())));
        }
        places.extend(groups.into_values());
        // Places counted back from this record, so that every later change comes after all of them and `Copied`
        // can forget a part of the fill (ADR 0169).
        let last = now.seq;
        let count = places.len() as u64;
        for (i, keys) in places.into_iter().enumerate() {
            let seq = last.saturating_sub(count - 1 - i as u64).max(1);
            for key in keys {
                self.dirty.mark(key, Dirty { seq, ..now });
            }
        }
    }

    /// Drops the share states under `key` once no share group is there: it was
    /// deleted. A group of another kind takes the id only when none are held.
    fn shares_of_share_groups_only(&mut self, key: &str) {
        if self.groups.groups.get(key).is_none_or(|g| g.kind != GroupKind::Share) {
            self.shares.drop_group(key);
        }
    }

    /// Drops everything under `key`: the transactional id or the group of
    /// that key, whatever its kind, the group's committed offsets and its
    /// share states (ADR 0069).
    fn forget(&mut self, key: &str) {
        self.txns.remove(key);
        self.groups.groups.remove(key);
        self.groups.classic.remove(key);
        self.groups.offsets.retain(|(g, _, _), _| g != key);
        self.shares.drop_group(key);
    }

    /// Every key under which this state holds something: transactional
    /// ids, groups, and groups with committed offsets only.
    pub(crate) fn keys(&self) -> BTreeSet<&str> {
        let mut out: BTreeSet<&str> = self.txns.keys().map(String::as_str).collect();
        out.extend(self.groups.groups.keys().map(String::as_str));
        out.extend(self.groups.classic.keys().map(String::as_str));
        out.extend(self.groups.offsets.keys().map(|(g, _, _)| g.as_str()));
        out.extend(self.shares.keys());
        out
    }

    /// The applied state, for a snapshot.
    pub(crate) fn encode(&self) -> Bytes {
        let mut b = BytesMut::new();
        let offsets = !self.dirty.tenants.is_empty();
        let shares = !self.shares.is_empty() || offsets;
        let txn_form = match self.txns.values().map(TxnMeta::form).max().unwrap_or(Form::Native) {
            // Version 6 is version 5's layout: every transaction in record version 4's fields.
            _ if shares => Form::Groups,
            form => form,
        };
        let kafka = txn_form != Form::Native || self.groups.needs_kafka_form();
        if kafka {
            b.put_u32_le(SNAPSHOT_MARK);
            b.put_u8(match txn_form {
                _ if offsets => SNAPSHOT_OFFSETS,
                _ if shares => SNAPSHOT_SHARES,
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
            if shares {
                self.shares.encode(&mut b);
            }
            if offsets {
                self.dirty.encode(&mut b);
            }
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
        let (mut txn_form, mut shares, mut offsets) = (Form::Native, false, false);
        if kafka {
            b.advance(4);
            match if b.remaining() < 1 { 0 } else { b.get_u8() } {
                SNAPSHOT_KAFKA => {}
                SNAPSHOT_TXN_KAFKA => txn_form = Form::Kafka,
                SNAPSHOT_TXN_GROUPS => txn_form = Form::Groups,
                SNAPSHOT_SHARES => (txn_form, shares) = (Form::Groups, true),
                SNAPSHOT_OFFSETS => (txn_form, shares, offsets) = (Form::Groups, true, true),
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
        let shares = if shares { ShareStates::decode(&mut b)? } else { ShareStates::default() };
        let dirty = if offsets { DirtyState::decode(&mut b)? } else { DirtyState::default() };
        if b.has_remaining() {
            return Err("coordinator state has trailing bytes".into());
        }
        self.txns = txns;
        self.groups = groups;
        self.shares = shares;
        self.dirty = dirty;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::offsets_topic::offsets_topic_record;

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
        unknown[4] = 7;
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

    fn share_record(group: &str, resource: u64, leader_epoch: i32, state_epoch: i32, start: i64) -> Bytes {
        use crate::share::record::{ShareRecord, share_batch};
        use crate::share::{BatchState, Settled, StateBatch};
        let batches =
            vec![StateBatch { first: start, last: start + 3, delivery_count: 1, state: BatchState::Archived }];
        let settled = Settled { start_offset: start, state_epoch, write: start.unsigned_abs(), batches };
        share_batch(&ShareRecord::Write { group: group.into(), resource, partition: 0, leader_epoch, settled }).unwrap()
    }

    fn apply(s: &mut CoordinatorState, index: u64, record: &Bytes) {
        s.applied(index, &Batch::parse(record).unwrap().0).unwrap();
    }

    /// A state of every kind version 5 holds, and share states.
    fn with_shares() -> CoordinatorState {
        let mut s = with_kafka_groups();
        s.txns.insert("kafka".into(), kafka_meta());
        s.txns.insert("groups".into(), groups_meta());
        apply(&mut s, 40, &share_record("share", 7, 3, 1, 10));
        apply(&mut s, 41, &share_record("\x0041\0acme\0share", 8, 1, 0, 0));
        // A stream's partitions initialised together, without a start offset, one of them claimed since.
        let init = crate::share::record::ShareRecord::Init { group: "share".into(), resource: 9, partitions: 3 };
        apply(&mut s, 42, &crate::share::record::share_batch(&init).unwrap());
        apply(&mut s, 43, &share_record("share", 9, 2, 1, 5));
        let start = |p| s.shares().get("share", 9, p).map(|h| h.settled.start_offset);
        assert_eq!([start(0), start(1), start(2), start(3)], [Some(5), Some(-1), Some(-1), None]);
        s
    }

    #[test]
    fn share_records_apply_and_a_stale_leader_epoch_cannot_overwrite_a_newer_one() {
        let mut s = CoordinatorState::default();
        apply(&mut s, 1, &share_record("g", 7, 3, 1, 10));
        let held = s.shares().get("g", 7, 0).unwrap().clone();
        assert_eq!((held.leader_epoch, held.settled.start_offset), (3, 10));
        // Every replica ignores the same stale writes: a lower leader epoch, then a lower state epoch.
        apply(&mut s, 2, &share_record("g", 7, 2, 1, 20));
        apply(&mut s, 3, &share_record("g", 7, 9, 0, 20));
        assert_eq!(s.shares().get("g", 7, 0), Some(&held));
        apply(&mut s, 4, &share_record("g", 7, 3, 1, 30));
        assert_eq!(s.shares().get("g", 7, 0).unwrap().settled.start_offset, 30);
        assert_eq!(s.keys(), BTreeSet::from(["g"]), "a share group's key is a key of the state");
    }

    #[test]
    fn a_damaged_share_record_is_an_error() {
        let r = share_record("g", 7, 3, 1, 10);
        let Ok(Some(Control::Internal(InternalControl::ShareState, payload))) =
            lotse_record::control(&Batch::parse(&r).unwrap().0)
        else {
            panic!("a share record")
        };
        for cut in 0..payload.len() {
            let batch = lotse_record::internal_control_batch(InternalControl::ShareState, &payload[..cut]).unwrap();
            assert!(CoordinatorState::default().applied(1, &Batch::parse(&batch).unwrap().0).is_err(), "cut at {cut}");
        }
    }

    #[test]
    fn deleting_a_group_or_a_stream_removes_its_share_states() {
        use crate::share::record::{ShareRecord, share_batch};
        let mut s = CoordinatorState::default();
        for (g, r) in [("g", 7), ("g", 8), ("h", 7)] {
            apply(&mut s, 1, &share_record(g, r, 1, 0, 0));
        }
        let mut by_record = s.clone();
        apply(&mut by_record, 2, &share_batch(&ShareRecord::Delete { group: "g".into(), resource: Some(7) }).unwrap());
        assert!(by_record.shares().get("g", 7, 0).is_none() && by_record.shares().get("g", 8, 0).is_some());
        apply(&mut by_record, 3, &share_batch(&ShareRecord::Delete { group: "g".into(), resource: None }).unwrap());
        assert!(by_record.shares().get("g", 8, 0).is_none() && by_record.shares().get("h", 7, 0).is_some());
        let mut stream = s.clone();
        stream.shares.drop_resource(7);
        assert!(stream.shares().get("g", 7, 0).is_none() && stream.shares().get("h", 7, 0).is_none());
        assert!(stream.shares().get("g", 8, 0).is_some());
        // A tenant incarnation that is gone forgets the group's share states with the rest of its key.
        apply(&mut s, 4, &forget_record(&["g".into()]));
        assert!(s.shares().get("g", 7, 0).is_none() && s.shares().get("g", 8, 0).is_none());
        assert_eq!(s.keys(), BTreeSet::from(["h"]));
    }

    /// The record that brings group `id` from `before` to `after`.
    fn group_record(id: &str, before: Option<&GroupMeta>, after: &GroupMeta) -> Bytes {
        crate::groups::group_change_record(id, before, after, true).unwrap()
    }

    fn of_kind(kind: GroupKind, members: &[&str]) -> GroupMeta {
        let members = members.iter().map(|m| (m.to_string(), crate::groups::MemberMeta::default())).collect();
        GroupMeta { epoch: 1, kind, members }
    }

    #[test]
    fn a_share_group_stays_without_members_and_keeps_its_id_and_states_until_deleted() {
        use crate::share::record::share_batch;
        let mut s = CoordinatorState::default();
        let one = of_kind(GroupKind::Share, &["m"]);
        apply(&mut s, 1, &group_record("g", None, &one));
        apply(&mut s, 2, &share_record("g", 7, 1, 0, 0));
        apply(&mut s, 3, &group_record("g", Some(&one), &of_kind(GroupKind::Share, &[])));
        assert!(s.groups().groups["g"].is_empty_share() && s.shares().get("g", 7, 0).is_some());
        let mut back = CoordinatorState::default();
        back.restore(&s.encode()).unwrap();
        assert_eq!(back, s, "also in a snapshot");
        // Deleted: one record takes the group and its states.
        let mut deleted = s.clone();
        apply(&mut deleted, 4, &crate::groups::group_delete_record("g", true).unwrap());
        assert!(deleted.groups().groups.is_empty() && deleted.shares().get("g", 7, 0).is_none());
        // While it holds states another kind of group cannot take its id, whatever was proposed before they came.
        let empty = of_kind(GroupKind::Share, &[]);
        let classic = with_kafka_groups().groups.classic["classic"].clone();
        let takers = [
            group_record("g", Some(&empty), &of_kind(GroupKind::Kafka, &["c"])),
            group_record("g", None, &of_kind(GroupKind::Native, &["n"])),
            crate::classic::classic_record("g", &classic, true).unwrap(),
        ];
        for taker in &takers {
            let mut kept = s.clone();
            apply(&mut kept, 4, taker);
            assert_eq!(kept, s);
        }
        // Without states it is free.
        apply(&mut s.clone(), 4, &group_record("g", Some(&empty), &of_kind(GroupKind::Share, &["back"])));
        let mut free = s.clone();
        apply(&mut free, 4, &share_batch(&ShareRecord::Delete { group: "g".into(), resource: Some(7) }).unwrap());
        for (i, taker) in takers.iter().enumerate() {
            let mut taken = free.clone();
            apply(&mut taken, 5, taker);
            assert!(!taken.groups().groups.get("g").is_some_and(|g| g.kind == GroupKind::Share), "taker {i}");
            assert_eq!(taken.groups().classic.contains_key("g"), i == 2);
        }
        // Another group's records leave it alone.
        apply(&mut s, 4, &group_record("h", None, &one));
        assert!(s.shares().get("g", 7, 0).is_some());
    }

    #[test]
    fn an_alter_creates_the_share_group_it_names() {
        use crate::share::record::share_batch;
        let mut s = CoordinatorState::default();
        apply(&mut s, 1, &share_batch(&ShareRecord::Alter { group: "g".into(), starts: vec![(7, 0, 5)] }).unwrap());
        assert!(s.groups().groups["g"].is_empty_share());
        assert_eq!(s.shares().get("g", 7, 0).unwrap().settled.start_offset, 5);
    }

    /// Two joins of different kinds on their way at once: the members of the first keep the group.
    #[test]
    fn a_share_record_and_another_kind_s_never_mix_members() {
        let share = of_kind(GroupKind::Share, &["s"]);
        let consumer = of_kind(GroupKind::Kafka, &["c"]);
        for (first, second) in [(&share, &consumer), (&consumer, &share)] {
            let mut s = CoordinatorState::default();
            apply(&mut s, 1, &group_record("g", None, first));
            apply(&mut s, 2, &group_record("g", None, second));
            assert_eq!(&s.groups().groups["g"], first);
        }
        let old = with_kafka_groups().groups.classic["classic"].clone();
        assert!(!old.members.is_empty());
        let (joins, classic) =
            (group_record("g", None, &share), crate::classic::classic_record("g", &old, true).unwrap());
        for (first, second) in [(&joins, &classic), (&classic, &joins)] {
            let mut s = CoordinatorState::default();
            apply(&mut s, 1, first);
            let before = s.clone();
            apply(&mut s, 2, second);
            assert_eq!(s, before);
        }
    }

    #[test]
    fn an_alter_changes_nothing_for_a_group_of_another_kind() {
        use crate::share::record::share_batch;
        let alter = share_batch(&ShareRecord::Alter { group: "g".into(), starts: vec![(7, 0, 5)] }).unwrap();
        let classic = with_kafka_groups().groups.classic["classic"].clone();
        for taken in [
            group_record("g", None, &of_kind(GroupKind::Kafka, &["c"])),
            crate::classic::classic_record("g", &classic, true).unwrap(),
        ] {
            let mut s = CoordinatorState::default();
            apply(&mut s, 1, &taken);
            let before = s.clone();
            apply(&mut s, 2, &alter);
            assert_eq!(s, before);
        }
    }

    #[test]
    fn a_plain_commit_takes_no_offsets_for_a_share_group() {
        let c = Committed { offset: 5, leader_term: 1, metadata: None };
        let commit = |id: &str| crate::groups::offsets_record(id, &[((7, 0), c.clone())]).unwrap();
        let mut s = CoordinatorState::default();
        apply(&mut s, 1, &group_record("share", None, &of_kind(GroupKind::Share, &[])));
        apply(&mut s, 2, &commit("share"));
        apply(&mut s, 3, &commit("plain"));
        assert_eq!(s.groups().offsets.keys().collect::<Vec<_>>(), [&("plain".to_string(), 7, 0)]);
    }

    #[test]
    fn a_commit_takes_no_offsets_for_a_share_group() {
        use crate::groups::GroupMeta;
        let mut s = CoordinatorState::default();
        s.groups.groups.insert("share".into(), GroupMeta { epoch: 1, kind: GroupKind::Share, ..GroupMeta::default() });
        let c = Committed { offset: 5, leader_term: 1, metadata: None };
        let offsets = [(("share".to_string(), 7, 0), c.clone()), (("plain".to_string(), 7, 0), c.clone())].into();
        let commit = TxnMeta { phase: Phase::PrepareCommit, offsets, ..plain() };
        apply(&mut s, 5, &record("t", &commit, false).unwrap());
        assert!(!s.groups().offsets.contains_key(&("share".to_string(), 7, 0)), "a share group has no offsets");
        assert_eq!(s.groups().offsets.get(&("plain".to_string(), 7, 0)), Some(&c), "the others commit");
    }

    #[test]
    fn the_snapshot_keeps_share_states_and_version_5_snapshots_still_read() {
        let s = with_shares();
        let bytes = s.encode();
        assert_eq!(bytes[..5], [0xff, 0xff, 0xff, 0xff, SNAPSHOT_SHARES], "version 6");
        let mut back = CoordinatorState::default();
        back.restore(&bytes).unwrap();
        assert_eq!(back, s);
        // Only share states: still version 6, with native transactions in version 4's fields.
        let mut only = native_state();
        apply(&mut only, 40, &share_record("share", 7, 3, 1, 10));
        let bytes6 = only.encode();
        assert_eq!(bytes6[4], SNAPSHOT_SHARES);
        let mut back = CoordinatorState::default();
        back.restore(&bytes6).unwrap();
        assert_eq!(back, only);
        // Without share states the snapshot is version 5 as before, and reads.
        let mut v5 = s.clone();
        v5.shares = ShareStates::default();
        let bytes5 = v5.encode();
        assert_eq!(bytes5[4], SNAPSHOT_TXN_GROUPS);
        let mut back = CoordinatorState::default();
        back.restore(&bytes5).unwrap();
        assert_eq!(back, v5);
        assert!(back.shares().is_empty());
        // Restoring an older snapshot drops share states a replica held.
        let mut over = s.clone();
        over.restore(&bytes5).unwrap();
        assert!(over.shares().is_empty());
    }

    #[test]
    fn a_damaged_version_6_snapshot_is_an_error_not_a_panic() {
        let bytes = with_shares().encode();
        for cut in 0..bytes.len() {
            assert!(CoordinatorState::default().restore(&bytes[..cut]).is_err(), "cut at {cut}");
        }
        let mut longer = bytes.to_vec();
        longer.push(0);
        assert!(CoordinatorState::default().restore(&longer).is_err(), "trailing bytes");
        // Every byte flipped in turn: an error or another state, never a panic.
        for at in 0..bytes.len() {
            let mut hostile = bytes.to_vec();
            hostile[at] ^= 0xff;
            let _ = CoordinatorState::default().restore(&hostile);
        }
        let mut unknown = bytes.to_vec();
        unknown[4] = 7;
        assert!(CoordinatorState::default().restore(&unknown).is_err());
    }

    #[test]
    fn a_snapshot_without_kafka_fields_is_not_written_as_version_4() {
        let v2 = native_state().encode();
        assert_eq!(v2[..4], 1u32.to_le_bytes(), "version 2, as before");
        let v3 = with_kafka_groups().encode();
        assert_eq!(v3[..5], [0xff, 0xff, 0xff, 0xff, SNAPSHOT_KAFKA], "version 3, as before");
    }

    // The offsets topic's dirty keys.

    fn offsets_record_of(group: &str, partition: u32, offset: u64) -> Bytes {
        let c = Committed { offset, leader_term: 1, metadata: None };
        crate::groups::offsets_record(group, &[((7, partition), c)]).unwrap()
    }

    fn enable(tenant: &str, incarnation: u64) -> Bytes {
        offsets_topic_record(&OffsetsRecord::Enable { tenant: tenant.into(), incarnation })
    }

    fn dirty_offset(group: &str, partition: u32) -> DirtyKey {
        DirtyKey::Offset((group.into(), 7, partition))
    }

    fn seqs(s: &CoordinatorState) -> Vec<(DirtyKey, u64)> {
        s.dirty().keys.iter().map(|(k, d)| (k.clone(), d.seq)).collect()
    }

    #[test]
    fn a_commit_of_an_enabled_tenant_is_dirty() {
        let mut s = CoordinatorState::default();
        apply(&mut s, 1, &enable("default", 0));
        let mut stamped = BytesMut::from(&offsets_record_of("g", 0, 3)[..]);
        lotse_record::set_base_timestamp(&mut stamped, 4_000).unwrap();
        apply(&mut s, 2, &stamped.freeze());
        assert_eq!(s.dirty().keys.get(&dirty_offset("g", 0)), Some(&Dirty { seq: 2, time_ms: 4_000 }));
        assert_eq!(s.dirty().keys.len(), 1);
    }

    #[test]
    fn a_tenant_not_enabled_queues_nothing() {
        let mut s = CoordinatorState::default();
        apply(&mut s, 1, &offsets_record_of("g", 0, 3));
        apply(&mut s, 2, &enable("default", 0));
        apply(&mut s, 3, &offsets_record_of("acme\0g", 0, 3));
        apply(&mut s, 4, &offsets_record_of("\x009\0default\0g", 0, 3));
        assert_eq!(seqs(&s), [(dirty_offset("g", 0), 2)], "another tenant and another incarnation are not queued");
    }

    #[test]
    fn enable_queues_what_exists() {
        let mut s = with_kafka_groups();
        apply(&mut s, 30, &enable("default", 0));
        let want = [
            DirtyKey::Offset(("native".into(), 7, 0)),
            DirtyKey::Classic("classic".into()),
            DirtyKey::Classic("empty".into()),
            DirtyKey::Consumer("kip848".into()),
            DirtyKey::Member("kip848".into(), "k1".into()),
        ];
        let got: BTreeSet<&DirtyKey> = s.dirty().keys.keys().collect();
        assert_eq!(got, want.iter().collect(), "a native group has no group data in Kafka's format");
        // Each offset has a place of its own and a group's records share one, so that the first fill is written and
        // recorded a round at a time; none after the record that enabled.
        let seq = |k: &DirtyKey| s.dirty().keys[k].seq;
        assert!(s.dirty().keys.values().all(|d| (1..=30).contains(&d.seq)));
        assert_eq!(seq(&want[3]), seq(&want[4]));
        let places: BTreeSet<u64> = s.dirty().keys.keys().map(seq).collect();
        assert_eq!(places.len(), 4, "one offset, two classic groups, one KIP-848 group: {places:?}");
    }

    #[test]
    fn a_member_that_leaves_and_a_deleted_group_stay_dirty_as_keys() {
        let mut s = CoordinatorState::default();
        apply(&mut s, 1, &enable("default", 0));
        let two = of_kind(GroupKind::Kafka, &["a", "b"]);
        apply(&mut s, 2, &group_record("g", None, &two));
        apply(&mut s, 3, &offsets_record_of("g", 0, 3));
        let one = GroupMeta { epoch: 2, ..of_kind(GroupKind::Kafka, &["a"]) };
        apply(&mut s, 4, &group_record("g", Some(&two), &one));
        let member = |m: &str| DirtyKey::Member("g".into(), m.into());
        assert_eq!(s.dirty().keys[&member("b")].seq, 4);
        assert_eq!(s.dirty().keys[&member("a")].seq, 2, "an unchanged member is not queued again");
        assert_eq!(s.dirty().keys[&DirtyKey::Consumer("g".into())].seq, 4);
        apply(&mut s, 5, &crate::groups::group_delete_record("g", true).unwrap());
        assert!(s.groups().offsets.is_empty());
        for k in [dirty_offset("g", 0), member("a"), DirtyKey::Consumer("g".into())] {
            assert_eq!(s.dirty().keys[&k].seq, 5, "{k:?}");
        }
    }

    #[test]
    fn a_deleted_offset_stays_dirty_as_a_key() {
        let mut s = CoordinatorState::default();
        apply(&mut s, 1, &enable("default", 0));
        apply(&mut s, 2, &offsets_record_of("g", 0, 3));
        apply(&mut s, 3, &crate::groups::offsets_delete_record("g", &[(7, 0), (7, 1)], true).unwrap());
        assert_eq!(seqs(&s), [(dirty_offset("g", 0), 3)], "a partition that had no offset is not queued");
    }

    #[test]
    fn copied_leaves_other_tenants_keys() {
        let mut s = CoordinatorState::default();
        apply(&mut s, 1, &enable("default", 0));
        apply(&mut s, 2, &enable("billing", 4));
        let theirs = crate::client::ids::key("billing", 4, "g");
        apply(&mut s, 5, &offsets_record_of(&theirs, 0, 3));
        apply(&mut s, 6, &offsets_record_of("g", 0, 3));
        apply(&mut s, 7, &offsets_topic_record(&OffsetsRecord::Copied { tenant: "default".into(), through: 6 }));
        assert_eq!(seqs(&s), [(dirty_offset(&theirs, 0), 5)]);
    }

    #[test]
    fn copied_keeps_what_changed_since() {
        let mut s = CoordinatorState::default();
        apply(&mut s, 1, &enable("default", 0));
        apply(&mut s, 5, &offsets_record_of("g", 0, 3));
        apply(&mut s, 6, &offsets_record_of("g", 1, 3));
        apply(&mut s, 7, &offsets_record_of("g", 0, 4));
        apply(&mut s, 8, &offsets_topic_record(&OffsetsRecord::Copied { tenant: "default".into(), through: 6 }));
        assert_eq!(seqs(&s), [(dirty_offset("g", 0), 7)]);
    }

    #[test]
    fn a_transaction_s_offsets_are_dirty_at_prepare_commit() {
        let mut s = CoordinatorState::default();
        apply(&mut s, 1, &enable("default", 0));
        let offsets = [(("g".to_string(), 7, 0), Committed { offset: 5, leader_term: 1, metadata: None })];
        let ongoing = TxnMeta { offsets: offsets.into(), ..plain() };
        apply(&mut s, 2, &record("t", &ongoing, false).unwrap());
        assert!(s.dirty().keys.is_empty(), "not committed yet");
        let commit = TxnMeta { phase: Phase::PrepareCommit, ..ongoing };
        apply(&mut s, 3, &record("t", &commit, false).unwrap());
        assert_eq!(seqs(&s), [(dirty_offset("g", 0), 3)]);
    }

    #[test]
    fn a_disabled_tenant_loses_its_dirty_keys() {
        let mut s = CoordinatorState::default();
        apply(&mut s, 1, &enable("default", 0));
        apply(&mut s, 2, &enable("acme", 0));
        apply(&mut s, 3, &offsets_record_of("g", 0, 3));
        apply(&mut s, 4, &offsets_record_of("acme\0g", 0, 3));
        apply(&mut s, 5, &offsets_topic_record(&OffsetsRecord::Disable { tenant: "default".into() }));
        assert_eq!(seqs(&s), [(dirty_offset("acme\0g", 0), 4)]);
        assert_eq!(s.dirty().tenants.keys().collect::<Vec<_>>(), ["acme"]);
    }

    #[test]
    fn the_snapshot_round_trips_and_is_unchanged_without_tenants() {
        for mut s in [native_state(), with_kafka_groups(), with_shares()] {
            let before = s.encode();
            apply(&mut s, 90, &enable("default", 0));
            let bytes = s.encode();
            assert_eq!(bytes[4], 7);
            let mut back = CoordinatorState::default();
            back.restore(&bytes).unwrap();
            assert_eq!(back, s);
            for cut in 0..bytes.len() {
                assert!(CoordinatorState::default().restore(&bytes[..cut]).is_err(), "cut at {cut}");
            }
            apply(&mut s, 91, &offsets_topic_record(&OffsetsRecord::Disable { tenant: "default".into() }));
            assert_eq!(s.encode(), before);
        }
    }

    #[test]
    fn a_damaged_offsets_topic_record_is_an_error() {
        let good = enable("default", 0);
        let payload = match lotse_record::control(&Batch::parse(&good).unwrap().0) {
            Ok(Some(Control::Internal(InternalControl::OffsetsTopic, p))) => p.to_vec(),
            other => panic!("{other:?}"),
        };
        for cut in 0..payload.len() {
            let b = lotse_record::internal_control_batch(InternalControl::OffsetsTopic, &payload[..cut]).unwrap();
            assert!(CoordinatorState::default().applied(1, &Batch::parse(&b).unwrap().0).is_err(), "cut at {cut}");
        }
    }
}
