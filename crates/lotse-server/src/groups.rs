//! State of consumer groups, kept in the coordinator group next to the
//! transaction coordinator's.
//!
//! Membership is persisted (KIP-848 style): every change to a group is one
//! `GroupState` record, so a coordinator failover keeps members, their
//! epochs and their partitions. Since ADR 0125 a record holds only what
//! changed: the group's epoch, the members removed and each changed member
//! in full, computed against the applied state, which a coordinator only
//! changes one record per group at a time. Records holding the whole group
//! (versions 1 to 3) are still read. From cluster version 0.5 a record
//! (version 5) also names the group's kind and the details Kafka describes
//! of each member, or deletes the group with its committed offsets (ADR
//! 0154); classic Kafka groups have records of their own
//! ([`crate::classic`]). Committed offsets are
//! records of their own (`GroupOffsets`); offsets committed within a
//! transaction wait in the transaction's state and join these when the
//! transaction's `PrepareCommit` is applied (see [`crate::coordinator`]).
//!
//! Partitions move cooperatively. Each member has a **target** (where the
//! assignor wants its partitions), what it was **assigned**, and what it is
//! **revoking** (taken from it, but it may still be reading them). A
//! partition goes to a new member only once no other member has it assigned
//! or revoking: the old owner must report it released first, or be removed.
//! So no partition has two owners at once.

use std::collections::{BTreeMap, BTreeSet};

use bytes::{Buf, BufMut, Bytes, BytesMut};

use crate::classic::ClassicStable;

pub(crate) mod simple;

/// A partition: `(resource id, partition)`.
pub(crate) type Tp = (u64, u32);

/// One member of a group.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(crate) struct MemberMeta {
    /// Raised by one whenever its assignment changes, so the member can
    /// tell it has the latest one.
    pub(crate) epoch: i32,
    pub(crate) subscribed: BTreeSet<u64>,
    pub(crate) rebalance_timeout_ms: u32,
    /// Where the assignor wants its partitions.
    pub(crate) target: BTreeSet<Tp>,
    /// What it may read.
    pub(crate) assigned: BTreeSet<Tp>,
    /// Taken from it; it may still be reading them until it reports them
    /// released.
    pub(crate) revoking: BTreeSet<Tp>,
    /// The member's stable instance id, if it has one (ADR 0072).
    pub(crate) instance_id: Option<String>,
    /// The pattern it subscribes by, if it does (ADR 0073); `subscribed`
    /// then holds the streams it matched last.
    pub(crate) pattern: Option<String>,
    /// What a KIP-848 member tells about itself and Kafka's
    /// `ConsumerGroupDescribe` reports (ADR 0154); empty for native
    /// members.
    pub(crate) client_id: String,
    /// The member's address as the node saw it.
    pub(crate) client_host: String,
    /// The rack the member names.
    pub(crate) rack: Option<String>,
    /// The server-side assignor the member asks for.
    pub(crate) server_assignor: Option<String>,
    /// The topics a KIP-848 member subscribes to by name, kept as named, as Kafka keeps them, so a topic created
    /// later joins its subscription without the member naming it again; `subscribed` holds the streams they
    /// resolved to last. `None` for a native member and one subscribing by pattern.
    pub(crate) topic_names: Option<BTreeSet<String>>,
}

impl MemberMeta {
    /// Whether the member may still hold `tp` (assigned or not yet
    /// released).
    pub(crate) fn holds(&self, tp: &Tp) -> bool {
        self.assigned.contains(tp) || self.revoking.contains(tp)
    }
}

/// Who a group on the native state serves (ADR 0154). A group changes kind
/// only while it has no members.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(crate) enum GroupKind {
    /// Native consumers.
    #[default]
    Native,
    /// Kafka consumers of the KIP-848 protocol.
    Kafka,
    /// Kafka share consumers (KIP-932): members share the partitions and the coordinator assigns them with
    /// [`simple`], each member's assignment its target at once, with nothing revoked first.
    Share,
}

impl GroupKind {
    fn to_u8(self) -> u8 {
        match self {
            GroupKind::Native => 0,
            GroupKind::Kafka => 1,
            GroupKind::Share => 2,
        }
    }

    fn from_u8(v: u8) -> Result<Self, String> {
        match v {
            0 => Ok(GroupKind::Native),
            1 => Ok(GroupKind::Kafka),
            2 => Ok(GroupKind::Share),
            _ => Err("group record has an unknown kind".into()),
        }
    }
}

/// One group.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(crate) struct GroupMeta {
    /// Raised whenever membership or subscriptions change.
    pub(crate) epoch: i32,
    pub(crate) members: BTreeMap<String, MemberMeta>,
    /// Native for every record before version 5.
    pub(crate) kind: GroupKind,
}

/// Kafka's server-side assignors Lotse has, in Kafka's order (`group.consumer.assignors`): the first is the
/// default. `uniform` is the native assignor ([`GroupMeta::retarget`]).
pub(crate) const ASSIGNORS: [&str; 2] = ["uniform", "range"];

impl GroupMeta {
    /// Whether this is a share group without members, which only waits for
    /// some, or to be deleted, or, once it holds no share states, for another
    /// kind of group to take its id.
    #[cfg(test)]
    pub(crate) fn is_empty_share(&self) -> bool {
        self.kind == GroupKind::Share && self.members.is_empty()
    }

    /// The assignor the group uses: the one most of its members name, as Kafka's
    /// `computePreferredServerAssignor` chooses, a tie going to the one first in [`ASSIGNORS`]; `uniform`, the
    /// default, when none names one. Native members name none. A share group's is always Kafka's `simple`, which its
    /// members cannot choose.
    pub(crate) fn assignor(&self) -> &'static str {
        if self.kind == GroupKind::Share {
            return simple::NAME;
        }
        let count = |a: &str| self.members.values().filter(|m| m.server_assignor.as_deref() == Some(a)).count();
        let mut best = ASSIGNORS[0];
        for a in ASSIGNORS {
            if count(a) > count(best) {
                best = a;
            }
        }
        best
    }

    /// Recomputes every member's target with the group's assignor ([`GroupMeta::assignor`]).
    pub(crate) fn retarget_by_assignor(&mut self, partitions_of: impl Fn(u64) -> u32) {
        match self.assignor() {
            "range" => self.retarget_range(partitions_of),
            simple::NAME => self.retarget_simple(partitions_of),
            _ => self.retarget(partitions_of),
        }
    }

    /// Recomputes every member's target as Kafka's `SimpleAssignor` does ([`simple::assign`]): while every member
    /// subscribes to the same streams, their partitions all together over all members (Kafka's homogeneous builder);
    /// otherwise each stream's partitions over the members subscribed to it (the heterogeneous builder). Sticky: each
    /// member's current target is where it starts from.
    pub(crate) fn retarget_simple(&mut self, partitions_of: impl Fn(u64) -> u32) {
        let mut targets: BTreeMap<String, BTreeSet<Tp>> =
            self.members.keys().map(|id| (id.clone(), BTreeSet::new())).collect();
        let current: BTreeMap<String, BTreeSet<Tp>> =
            self.members.iter().map(|(id, m)| (id.clone(), m.target.clone())).collect();
        let parts = |r: u64| (0..partitions_of(r)).map(move |p| (r, p));
        let mut subscriptions = self.members.values().map(|m| &m.subscribed);
        let first = subscriptions.next();
        if first.is_some_and(|f| subscriptions.all(|s| s == f)) {
            let partitions: Vec<Tp> = first.into_iter().flatten().flat_map(|&r| parts(r)).collect();
            let ids: Vec<String> = self.members.keys().cloned().collect();
            targets = simple::assign(&partitions, &ids, &current);
        } else {
            let streams: BTreeSet<u64> = self.members.values().flat_map(|m| m.subscribed.iter().copied()).collect();
            for r in streams {
                let partitions: Vec<Tp> = parts(r).collect();
                let ids: Vec<String> =
                    self.members.iter().filter(|(_, m)| m.subscribed.contains(&r)).map(|(id, _)| id.clone()).collect();
                for (id, got) in simple::assign(&partitions, &ids, &current) {
                    targets.get_mut(&id).expect("a member").extend(got);
                }
            }
        }
        for (id, t) in targets {
            self.members.get_mut(&id).expect("a member").target = t;
        }
    }

    /// Recomputes every member's target as Kafka's server-side `range` assignor does: per stream, its partitions
    /// in order split into contiguous ranges over the members subscribed to it, sorted by member id, the first
    /// `partitions % members` of them one partition more. Not sticky: the cooperative steps
    /// ([`GroupMeta::reconcile`]) still give a partition to its new member only once the old one released it.
    pub(crate) fn retarget_range(&mut self, partitions_of: impl Fn(u64) -> u32) {
        let streams: BTreeSet<u64> = self.members.values().flat_map(|m| m.subscribed.iter().copied()).collect();
        let mut targets: BTreeMap<String, BTreeSet<Tp>> =
            self.members.keys().map(|id| (id.clone(), BTreeSet::new())).collect();
        for r in streams {
            let n = partitions_of(r) as usize;
            // The map's order is the member ids' order.
            let subs: Vec<&String> =
                self.members.iter().filter(|(_, m)| m.subscribed.contains(&r)).map(|(id, _)| id).collect();
            if n == 0 || subs.is_empty() {
                continue;
            }
            let (each, extra) = (n / subs.len(), n % subs.len());
            let mut next = 0;
            for (i, id) in subs.into_iter().enumerate() {
                let take = each + usize::from(i < extra);
                let t = targets.get_mut(id).expect("a member");
                t.extend((next..next + take).map(|p| (r, p as u32)));
                next += take;
            }
        }
        for (id, t) in targets {
            self.members.get_mut(&id).expect("a member").target = t;
        }
    }

    /// Recomputes every member's target: per stream, its partitions spread
    /// evenly over the members subscribed to it, each keeping as many of its
    /// current targets as its share allows (sticky).
    pub(crate) fn retarget(&mut self, partitions_of: impl Fn(u64) -> u32) {
        let streams: BTreeSet<u64> = self.members.values().flat_map(|m| m.subscribed.iter().copied()).collect();
        let mut targets: BTreeMap<String, BTreeSet<Tp>> =
            self.members.keys().map(|id| (id.clone(), BTreeSet::new())).collect();
        for r in streams {
            let parts: Vec<Tp> = (0..partitions_of(r)).map(|p| (r, p)).collect();
            let subs: Vec<&String> =
                self.members.iter().filter(|(_, m)| m.subscribed.contains(&r)).map(|(id, _)| id).collect();
            if parts.is_empty() || subs.is_empty() {
                continue;
            }
            let current = |id: &String| -> Vec<Tp> {
                self.members[id].target.iter().copied().filter(|tp| tp.0 == r && tp.1 < parts.len() as u32).collect()
            };
            // Members holding more get the larger shares first.
            let mut order: Vec<&String> = subs.clone();
            order.sort_by_key(|id| (std::cmp::Reverse(current(id).len()), (*id).clone()));
            let (base, extra) = (parts.len() / subs.len(), parts.len() % subs.len());
            let quota: BTreeMap<&String, usize> =
                order.iter().enumerate().map(|(i, id)| (*id, base + usize::from(i < extra))).collect();
            let mut kept: BTreeMap<&String, Vec<Tp>> = BTreeMap::new();
            let mut taken = BTreeSet::new();
            for id in &order {
                let mine: Vec<Tp> = current(id).into_iter().take(quota[id]).collect();
                taken.extend(mine.iter().copied());
                kept.insert(id, mine);
            }
            let mut free = parts.iter().copied().filter(|tp| !taken.contains(tp));
            for id in &order {
                let mine = kept.get_mut(id).expect("every subscriber");
                while mine.len() < quota[id] {
                    mine.push(free.next().expect("shares add up to the partitions"));
                }
            }
            for (id, mine) in kept {
                targets.get_mut(id).expect("a member").extend(mine);
            }
        }
        for (id, t) in targets {
            self.members.get_mut(&id).expect("a member").target = t;
        }
    }

    /// Moves `member` towards its target: partitions it should not have
    /// are revoked, partitions of its target nobody else holds are added.
    /// `owned`, if the member reported it, releases revoked partitions it no
    /// longer reads. Returns whether anything changed.
    pub(crate) fn reconcile(&mut self, member: &str, owned: Option<&BTreeSet<Tp>>) -> bool {
        let others: BTreeSet<Tp> = self
            .members
            .iter()
            .filter(|(id, _)| id.as_str() != member)
            .flat_map(|(_, m)| m.assigned.iter().chain(m.revoking.iter()).copied())
            .collect();
        let share = self.kind == GroupKind::Share;
        let Some(m) = self.members.get_mut(member) else { return false };
        let before = m.clone();
        if share {
            // A share group's partitions are shared by design and every record in them is locked to one member as it
            // is delivered, so a member takes its target at once and gives up what left it at once, as Kafka's
            // `ShareGroupAssignmentBuilder` installs the target assignment: nothing is revoked first.
            m.revoking.clear();
            m.assigned.clone_from(&m.target);
            if m.assigned != before.assigned {
                m.epoch = m.epoch.saturating_add(1);
            }
            return *m != before;
        }
        if let Some(owned) = owned {
            m.revoking.retain(|tp| owned.contains(tp));
        }
        // Back in its target: it never stopped reading it.
        let back: Vec<Tp> = m.revoking.iter().copied().filter(|tp| m.target.contains(tp)).collect();
        for tp in back {
            m.revoking.remove(&tp);
            m.assigned.insert(tp);
        }
        let gone: Vec<Tp> = m.assigned.iter().copied().filter(|tp| !m.target.contains(tp)).collect();
        for tp in gone {
            m.assigned.remove(&tp);
            m.revoking.insert(tp);
        }
        let add: Vec<Tp> =
            m.target.iter().copied().filter(|tp| !m.assigned.contains(tp) && !others.contains(tp)).collect();
        m.assigned.extend(add);
        if m.assigned != before.assigned {
            m.epoch = m.epoch.saturating_add(1);
        }
        *m != before
    }
}

/// A committed offset.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Committed {
    pub(crate) offset: u64,
    pub(crate) leader_term: u64,
    pub(crate) metadata: Option<String>,
}

/// Offsets of one group: `(group, resource, partition)` → committed.
pub(crate) type OffsetKey = (String, u64, u32);

/// Every group and committed offset.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(crate) struct GroupsState {
    pub(crate) groups: BTreeMap<String, GroupMeta>,
    pub(crate) offsets: BTreeMap<OffsetKey, Committed>,
    /// Classic Kafka groups, each at its last stable generation (ADR 0154).
    pub(crate) classic: BTreeMap<String, ClassicStable>,
}

const VERSION: u8 = 1;
/// A group record whose members' instance ids follow the group (ADR 0072).
const VERSION_INSTANCES: u8 = 2;
/// A group record whose members' instance ids and patterns follow the
/// group (ADR 0073).
const VERSION_EXTRAS: u8 = 3;
/// A record holding only what changed in a group (ADR 0125).
const VERSION_DELTA: u8 = 4;
/// A change record that also names the group's kind and its members'
/// details, or deletes the group (ADR 0154); written from cluster version
/// 0.5.
const VERSION_KAFKA: u8 = 5;
/// An offsets record that deletes a group's committed offsets of the
/// partitions it names (ADR 0154); written from cluster version 0.5. Offsets
/// records number their versions on their own: version 1 commits.
const VERSION_OFFSETS_DELETE: u8 = 2;

/// An offset's key on its own, for what names offsets without holding them.
pub(crate) fn put_offset_key(b: &mut BytesMut, (g, r, p): &OffsetKey) {
    put_str(b, g);
    b.put_u64_le(*r);
    b.put_u32_le(*p);
}

/// Reads what [`put_offset_key`] wrote.
pub(crate) fn get_offset_key(b: &mut &[u8]) -> Result<OffsetKey, String> {
    let g = get_str(b)?;
    need(b, 12)?;
    Ok((g, b.get_u64_le(), b.get_u32_le()))
}

pub(crate) fn put_str(b: &mut BytesMut, s: &str) {
    b.put_u16_le(s.len() as u16);
    b.put_slice(s.as_bytes());
}

pub(crate) fn get_str(b: &mut &[u8]) -> Result<String, String> {
    if b.remaining() < 2 {
        return Err("group record is truncated".into());
    }
    let n = usize::from(b.get_u16_le());
    if b.remaining() < n {
        return Err("group record is truncated".into());
    }
    let s = String::from_utf8(b[..n].to_vec()).map_err(|_| "group record holds a string that is not UTF-8")?;
    b.advance(n);
    Ok(s)
}

pub(crate) fn need(b: &&[u8], n: usize) -> Result<(), String> {
    if b.remaining() < n { Err("group record is truncated".into()) } else { Ok(()) }
}

/// Writes a flag, then the string if there is one.
pub(crate) fn put_opt(b: &mut BytesMut, s: &Option<String>) {
    b.put_u8(u8::from(s.is_some()));
    if let Some(s) = s {
        put_str(b, s);
    }
}

/// Reads what [`put_opt`] wrote.
pub(crate) fn get_opt(b: &mut &[u8]) -> Result<Option<String>, String> {
    need(b, 1)?;
    if b.get_u8() != 0 { get_str(b).map(Some) } else { Ok(None) }
}

fn put_tps(b: &mut BytesMut, tps: &BTreeSet<Tp>) {
    b.put_u32_le(tps.len() as u32);
    for (r, p) in tps {
        b.put_u64_le(*r);
        b.put_u32_le(*p);
    }
}

fn get_tps(b: &mut &[u8]) -> Result<BTreeSet<Tp>, String> {
    need(b, 4)?;
    let n = b.get_u32_le() as usize;
    need(b, n.saturating_mul(12))?;
    Ok((0..n).map(|_| (b.get_u64_le(), b.get_u32_le())).collect())
}

pub(crate) fn put_group(b: &mut BytesMut, id: &str, g: &GroupMeta) {
    put_str(b, id);
    b.put_i32_le(g.epoch);
    b.put_u32_le(g.members.len() as u32);
    for (mid, m) in &g.members {
        put_str(b, mid);
        b.put_i32_le(m.epoch);
        b.put_u32_le(m.rebalance_timeout_ms);
        b.put_u32_le(m.subscribed.len() as u32);
        for r in &m.subscribed {
            b.put_u64_le(*r);
        }
        put_tps(b, &m.target);
        put_tps(b, &m.assigned);
        put_tps(b, &m.revoking);
    }
}

pub(crate) fn get_group(b: &mut &[u8]) -> Result<(String, GroupMeta), String> {
    let id = get_str(b)?;
    need(b, 8)?;
    let epoch = b.get_i32_le();
    let n = b.get_u32_le();
    let mut members = BTreeMap::new();
    for _ in 0..n {
        let mid = get_str(b)?;
        need(b, 12)?;
        let (epoch, rebalance_timeout_ms, s) = (b.get_i32_le(), b.get_u32_le(), b.get_u32_le() as usize);
        need(b, s.saturating_mul(8))?;
        let subscribed = (0..s).map(|_| b.get_u64_le()).collect();
        let (target, assigned, revoking) = (get_tps(b)?, get_tps(b)?, get_tps(b)?);
        let m =
            MemberMeta { epoch, subscribed, rebalance_timeout_ms, target, assigned, revoking, ..MemberMeta::default() };
        members.insert(mid, m);
    }
    Ok((id, GroupMeta { epoch, members, kind: GroupKind::Native }))
}

pub(crate) fn put_offset(b: &mut BytesMut, (r, p): (u64, u32), c: &Committed) {
    b.put_u64_le(r);
    b.put_u32_le(p);
    b.put_u64_le(c.offset);
    b.put_u64_le(c.leader_term);
    b.put_u8(u8::from(c.metadata.is_some()));
    if let Some(m) = &c.metadata {
        put_str(b, m);
    }
}

pub(crate) fn get_offset(b: &mut &[u8]) -> Result<(Tp, Committed), String> {
    need(b, 29)?;
    let tp = (b.get_u64_le(), b.get_u32_le());
    let (offset, leader_term) = (b.get_u64_le(), b.get_u64_le());
    let metadata = if b.get_u8() != 0 { Some(get_str(b)?) } else { None };
    Ok((tp, Committed { offset, leader_term, metadata }))
}

/// The members of `g` with an instance id, and the ids.
fn instances(g: &GroupMeta) -> Vec<(&String, &String)> {
    g.members.iter().filter_map(|(mid, m)| m.instance_id.as_ref().map(|i| (mid, i))).collect()
}

/// Writes the instance ids of `g`'s members: a count, then member and id.
fn put_instances(b: &mut BytesMut, g: &GroupMeta) {
    let list = instances(g);
    b.put_u32_le(list.len() as u32);
    for (mid, i) in list {
        put_str(b, mid);
        put_str(b, i);
    }
}

/// Reads what [`put_instances`] wrote into `g`.
fn get_instances(b: &mut &[u8], g: &mut GroupMeta) -> Result<(), String> {
    need(b, 4)?;
    for _ in 0..b.get_u32_le() {
        let (mid, i) = (get_str(b)?, get_str(b)?);
        g.members.get_mut(&mid).ok_or("an instance id of an unknown member")?.instance_id = Some(i);
    }
    Ok(())
}

/// The members of `g` with a pattern, and the patterns.
fn patterns(g: &GroupMeta) -> Vec<(&String, &String)> {
    g.members.iter().filter_map(|(mid, m)| m.pattern.as_ref().map(|p| (mid, p))).collect()
}

/// Writes the patterns of `g`'s members: a count, then member and pattern.
fn put_patterns(b: &mut BytesMut, g: &GroupMeta) {
    let list = patterns(g);
    b.put_u32_le(list.len() as u32);
    for (mid, p) in list {
        put_str(b, mid);
        put_str(b, p);
    }
}

/// Reads what [`put_patterns`] wrote into `g`.
fn get_patterns(b: &mut &[u8], g: &mut GroupMeta) -> Result<(), String> {
    need(b, 4)?;
    for _ in 0..b.get_u32_le() {
        let (mid, p) = (get_str(b)?, get_str(b)?);
        g.members.get_mut(&mid).ok_or("a pattern of an unknown member")?.pattern = Some(p);
    }
    Ok(())
}

/// The record that sets group `id` to `g` whole, as nodes before ADR 0125
/// wrote it, in the oldest version that holds it (ADR 0072, ADR 0073). Kept
/// to test that such records in a log are still read.
#[cfg(test)]
pub(crate) fn group_record(id: &str, g: &GroupMeta) -> Bytes {
    let mut b = BytesMut::new();
    let version = if !patterns(g).is_empty() {
        VERSION_EXTRAS
    } else if !instances(g).is_empty() {
        VERSION_INSTANCES
    } else {
        VERSION
    };
    b.put_u8(version);
    put_group(&mut b, id, g);
    if version >= VERSION_INSTANCES {
        put_instances(&mut b, g);
    }
    if version >= VERSION_EXTRAS {
        put_patterns(&mut b, g);
    }
    lotse_record::internal_control_batch(lotse_record::InternalControl::GroupState, &b).expect("one record")
}

/// Writes one member in full, with its instance id and pattern.
fn put_member(b: &mut BytesMut, mid: &str, m: &MemberMeta) {
    put_str(b, mid);
    b.put_i32_le(m.epoch);
    b.put_u32_le(m.rebalance_timeout_ms);
    b.put_u32_le(m.subscribed.len() as u32);
    for r in &m.subscribed {
        b.put_u64_le(*r);
    }
    put_tps(b, &m.target);
    put_tps(b, &m.assigned);
    put_tps(b, &m.revoking);
    put_opt(b, &m.instance_id);
    put_opt(b, &m.pattern);
}

/// Writes one member in full with what Kafka describes of it (version 5).
fn put_kafka_member(b: &mut BytesMut, mid: &str, m: &MemberMeta) {
    put_member(b, mid, m);
    put_str(b, &m.client_id);
    put_str(b, &m.client_host);
    put_opt(b, &m.rack);
    put_opt(b, &m.server_assignor);
    b.put_u8(u8::from(m.topic_names.is_some()));
    if let Some(names) = &m.topic_names {
        b.put_u32_le(names.len() as u32);
        for n in names {
            put_str(b, n);
        }
    }
}

/// Reads what [`put_kafka_member`] wrote.
fn get_kafka_member(b: &mut &[u8]) -> Result<(String, MemberMeta), String> {
    let (mid, mut m) = get_member(b)?;
    m.client_id = get_str(b)?;
    m.client_host = get_str(b)?;
    m.rack = get_opt(b)?;
    m.server_assignor = get_opt(b)?;
    need(b, 1)?;
    if b.get_u8() != 0 {
        need(b, 4)?;
        let mut names = BTreeSet::new();
        for _ in 0..b.get_u32_le() {
            names.insert(get_str(b)?);
        }
        m.topic_names = Some(names);
    }
    Ok((mid, m))
}

/// Reads what [`put_member`] wrote.
fn get_member(b: &mut &[u8]) -> Result<(String, MemberMeta), String> {
    let mid = get_str(b)?;
    need(b, 12)?;
    let (epoch, rebalance_timeout_ms, s) = (b.get_i32_le(), b.get_u32_le(), b.get_u32_le() as usize);
    need(b, s.saturating_mul(8))?;
    let subscribed = (0..s).map(|_| b.get_u64_le()).collect();
    let (target, assigned, revoking) = (get_tps(b)?, get_tps(b)?, get_tps(b)?);
    let (instance_id, pattern) = (get_opt(b)?, get_opt(b)?);
    let m = MemberMeta {
        epoch,
        subscribed,
        rebalance_timeout_ms,
        target,
        assigned,
        revoking,
        instance_id,
        pattern,
        ..MemberMeta::default()
    };
    Ok((mid, m))
}

/// The flags of a version 5 record: the group existed when it was
/// computed, and the record deletes it.
const EXISTED: u8 = 1;
const DELETED: u8 = 2;

/// The record that takes group `id` from `before` (the applied state, `None`
/// if the coordinator holds no such group) to `after` (ADR 0125): the new
/// epoch, the members `after` no longer has, and each member that is new or
/// differs, in full. Members that did not change are not written. A group
/// left without members is removed when the record applies.
///
/// With `writes_kafka` (cluster version 0.5 in force) the record is version
/// 5, which also names the kind and each member's details (ADR 0154); a
/// share group's kind is value 2 there, which only nodes of 0.5 read, so no
/// new version. Without it a native group is written as version 4, and a
/// KIP-848 or share group not at all ([`Unwritten::BeforeKafka`]): callers
/// refuse before that.
///
/// A record longer than a batch may be is not made ([`Unwritten::TooLarge`]):
/// a member's details are bounded ([`MAX_TOPIC_NAMES_BYTES`]), but a change
/// writes every member it moves in full, so a large group of members with
/// long subscriptions can still reach the limit, and a client's request must
/// never stop the node.
pub(crate) fn group_change_record(
    id: &str,
    before: Option<&GroupMeta>,
    after: &GroupMeta,
    writes_kafka: bool,
) -> Result<Bytes, Unwritten> {
    // Kafka's kinds and share groups are written in version 5 alone, which names the kind.
    let kafka = |g: Option<&GroupMeta>| g.is_some_and(|g| g.kind != GroupKind::Native);
    if !writes_kafka && (kafka(before) || kafka(Some(after))) {
        return Err(Unwritten::BeforeKafka);
    }
    let empty = GroupMeta::default();
    let base = before.unwrap_or(&empty);
    let removed: Vec<&String> = base.members.keys().filter(|mid| !after.members.contains_key(*mid)).collect();
    let changed: Vec<(&String, &MemberMeta)> =
        after.members.iter().filter(|(mid, m)| base.members.get(*mid) != Some(m)).collect();
    let mut b = BytesMut::new();
    if writes_kafka {
        b.put_u8(VERSION_KAFKA);
        put_str(&mut b, id);
        b.put_u8(if before.is_some() { EXISTED } else { 0 });
        b.put_u8(after.kind.to_u8());
    } else {
        b.put_u8(VERSION_DELTA);
        put_str(&mut b, id);
        b.put_u8(u8::from(before.is_some()));
    }
    b.put_i32_le(after.epoch);
    b.put_u32_le(removed.len() as u32);
    for mid in removed {
        put_str(&mut b, mid);
    }
    b.put_u32_le(changed.len() as u32);
    for (mid, m) in changed {
        if writes_kafka {
            put_kafka_member(&mut b, mid, m);
        } else {
            put_member(&mut b, mid, m);
        }
    }
    lotse_record::internal_control_batch(lotse_record::InternalControl::GroupState, &b).map_err(|_| Unwritten::TooLarge)
}

/// Why [`group_change_record`] made no record.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Unwritten {
    /// The group is Kafka's, and the cluster version in force is below 0.5, which introduced its record.
    BeforeKafka,
    /// The record would be longer than a batch may be.
    TooLarge,
}

/// The most a KIP-848 member's subscribed topic names may take in its record: each name with its 2-byte length,
/// 32 KiB in all, some 130 names of Kafka's longest (249 bytes) and many more of ordinary length. Kafka has no such
/// bound; Lotse keeps the names in the member's record, which a batch must hold with the group's other changed
/// members, so a heartbeat naming more is refused.
pub(crate) const MAX_TOPIC_NAMES_BYTES: usize = 32 * 1024;

/// The bytes `names` take in a member's record, as [`MAX_TOPIC_NAMES_BYTES`] counts them.
pub(crate) fn topic_names_bytes<'a>(names: impl IntoIterator<Item = &'a String>) -> usize {
    names.into_iter().map(|n| n.len() + 2).sum()
}

/// The record that deletes group `id`, whatever its kind, with its committed
/// offsets (ADR 0154): a version 5 record, so `None` unless `writes_kafka`.
pub(crate) fn group_delete_record(id: &str, writes_kafka: bool) -> Option<Bytes> {
    if !writes_kafka {
        return None;
    }
    let mut b = BytesMut::new();
    b.put_u8(VERSION_KAFKA);
    put_str(&mut b, id);
    b.put_u8(DELETED);
    b.put_u8(GroupKind::Native.to_u8());
    b.put_i32_le(0);
    b.put_u32_le(0);
    b.put_u32_le(0);
    Some(lotse_record::internal_control_batch(lotse_record::InternalControl::GroupState, &b).expect("one record"))
}

/// The record that commits `offsets` for group `id`; `None` when it would be longer than a batch may be, which a
/// commit of many partitions with long metadata can reach.
pub(crate) fn offsets_record(id: &str, offsets: &[(Tp, Committed)]) -> Option<Bytes> {
    let mut b = BytesMut::new();
    b.put_u8(VERSION);
    put_str(&mut b, id);
    b.put_u32_le(offsets.len() as u32);
    for (tp, c) in offsets {
        put_offset(&mut b, *tp, c);
    }
    lotse_record::internal_control_batch(lotse_record::InternalControl::GroupOffsets, &b).ok()
}

/// The record that deletes group `id`'s committed offsets of `tps` (ADR 0154), a `GroupOffsets` record of version 2:
/// not made while the cluster version in force is below 0.5 ([`Unwritten::BeforeKafka`]), nor when it would be longer
/// than a batch may be ([`Unwritten::TooLarge`]).
pub(crate) fn offsets_delete_record(id: &str, tps: &[Tp], writes_kafka: bool) -> Result<Bytes, Unwritten> {
    if !writes_kafka {
        return Err(Unwritten::BeforeKafka);
    }
    let mut b = BytesMut::new();
    b.put_u8(VERSION_OFFSETS_DELETE);
    put_str(&mut b, id);
    b.put_u32_le(tps.len() as u32);
    for (r, p) in tps {
        b.put_u64_le(*r);
        b.put_u32_le(*p);
    }
    lotse_record::internal_control_batch(lotse_record::InternalControl::GroupOffsets, &b)
        .map_err(|_| Unwritten::TooLarge)
}

impl GroupsState {
    /// Applies a `GroupState` record; the id of the group it was for.
    ///
    /// A group without members is dropped, but for a share group, which
    /// stays, empty, until it is deleted, as in Kafka: its share states
    /// outlive its members.
    ///
    /// Whether an id may change to or from a share group is decided here
    /// too, not only where the record is made, since another may apply
    /// between: a record of a share group changes nothing where another kind
    /// has members, nor one of another kind where a share group has members
    /// or share states (`holds`, by the group's id).
    pub(crate) fn apply_group(&mut self, mut b: &[u8], holds: impl Fn(&str) -> bool) -> Result<String, String> {
        let version = if b.has_remaining() { b.get_u8() } else { 0 };
        if version == VERSION_DELTA || version == VERSION_KAFKA {
            return self.apply_change(b, version == VERSION_KAFKA, holds);
        }
        if !(VERSION..=VERSION_EXTRAS).contains(&version) {
            return Err("group record has an unknown version".into());
        }
        let (id, mut g) = get_group(&mut b)?;
        if version >= VERSION_INSTANCES {
            get_instances(&mut b, &mut g)?;
        }
        if version >= VERSION_EXTRAS {
            get_patterns(&mut b, &mut g)?;
        }
        if g.members.is_empty() {
            self.groups.remove(&id);
        } else {
            self.groups.insert(id.clone(), g);
        }
        Ok(id)
    }

    /// Applies a record of what changed in a group (ADR 0125), of version 5
    /// if `kafka` (ADR 0154).
    fn apply_change(&mut self, mut b: &[u8], kafka: bool, holds: impl Fn(&str) -> bool) -> Result<String, String> {
        let id = get_str(&mut b)?;
        let (flags, kind) = if kafka {
            need(&b, 2)?;
            let flags = b.get_u8();
            if flags & !(EXISTED | DELETED) != 0 {
                return Err("group record has unknown flags".into());
            }
            (flags, GroupKind::from_u8(b.get_u8())?)
        } else {
            need(&b, 1)?;
            (if b.get_u8() != 0 { EXISTED } else { 0 }, GroupKind::Native)
        };
        let existed = flags & EXISTED != 0;
        need(&b, 8)?;
        let epoch = b.get_i32_le();
        let mut removed = Vec::new();
        for _ in 0..b.get_u32_le() {
            removed.push(get_str(&mut b)?);
        }
        need(&b, 4)?;
        let mut changed = Vec::new();
        for _ in 0..b.get_u32_le() {
            changed.push(if kafka { get_kafka_member(&mut b)? } else { get_member(&mut b)? });
        }
        if b.has_remaining() {
            return Err("group record has trailing bytes".into());
        }
        if flags & DELETED != 0 {
            self.groups.remove(&id);
            self.classic.remove(&id);
            self.offsets.retain(|(g, _, _), _| *g != id);
            return Ok(id);
        }
        // Computed against a group that has since been forgotten with its
        // tenant (ADR 0069): it stays forgotten, rather than coming back
        // with only the members this record names.
        if existed && !self.groups.contains_key(&id) {
            return Ok(id);
        }
        let taken = if kind == GroupKind::Share {
            self.has_members_of_another_kind_than_share(&id)
        } else {
            let share = self.groups.get(&id).filter(|g| g.kind == GroupKind::Share);
            share.is_some_and(|s| !s.members.is_empty()) || holds(&id)
        };
        if taken {
            return Ok(id);
        }
        let g = self.groups.entry(id.clone()).or_default();
        g.epoch = epoch;
        g.kind = kind;
        for mid in removed {
            g.members.remove(&mid);
        }
        g.members.extend(changed);
        if g.members.is_empty() && kind != GroupKind::Share {
            self.groups.remove(&id);
        }
        Ok(id)
    }

    /// Whether the group `id` has members and is no share group.
    pub(crate) fn has_members_of_another_kind_than_share(&self, id: &str) -> bool {
        self.groups.get(id).is_some_and(|g| g.kind != GroupKind::Share && !g.members.is_empty())
            || self.classic.get(id).is_some_and(|g| !g.members.is_empty())
    }

    /// Applies a `GroupOffsets` record. A share group has no committed
    /// offsets: a commit made before the group became one leaves none, as
    /// one in a transaction does not.
    ///
    /// The offsets it set or removed, by key.
    pub(crate) fn apply_offsets(&mut self, mut b: &[u8]) -> Result<Vec<OffsetKey>, String> {
        let version = if b.has_remaining() { b.get_u8() } else { 0 };
        if version == VERSION_OFFSETS_DELETE {
            return self.apply_offsets_delete(b);
        }
        if version != VERSION {
            return Err("offsets record has an unknown version".into());
        }
        let id = get_str(&mut b)?;
        need(&b, 4)?;
        let share = self.groups.get(&id).is_some_and(|g| g.kind == GroupKind::Share);
        let mut set = Vec::new();
        for _ in 0..b.get_u32_le() {
            let ((r, p), c) = get_offset(&mut b)?;
            if !share {
                self.offsets.insert((id.clone(), r, p), c);
                set.push((id.clone(), r, p));
            }
        }
        Ok(set)
    }

    /// Applies an offsets record of version 2: the group's offsets of the partitions it names go. Read whole before
    /// anything changes, so a record cut short changes nothing.
    fn apply_offsets_delete(&mut self, mut b: &[u8]) -> Result<Vec<OffsetKey>, String> {
        let id = get_str(&mut b)?;
        need(&b, 4)?;
        let n = b.get_u32_le() as usize;
        need(&b, n.saturating_mul(12))?;
        let tps: Vec<Tp> = (0..n).map(|_| (b.get_u64_le(), b.get_u32_le())).collect();
        if b.has_remaining() {
            return Err("offsets record has trailing bytes".into());
        }
        let keys = tps.into_iter().map(|(r, p)| (id.clone(), r, p));
        Ok(keys.filter(|k| self.offsets.remove(k).is_some()).collect())
    }

    /// The members' instance ids (ADR 0072), for the end of a snapshot:
    /// nothing at all if no member has one.
    /// The members' patterns too (ADR 0073), after their instance ids,
    /// which are then written even if there are none.
    pub(crate) fn encode_instances(&self, b: &mut BytesMut) {
        let with: Vec<(&String, &GroupMeta)> = self.groups.iter().filter(|(_, g)| !instances(g).is_empty()).collect();
        let by_pattern: Vec<(&String, &GroupMeta)> =
            self.groups.iter().filter(|(_, g)| !patterns(g).is_empty()).collect();
        if with.is_empty() && by_pattern.is_empty() {
            return;
        }
        b.put_u32_le(with.len() as u32);
        for (id, g) in with {
            put_str(b, id);
            put_instances(b, g);
        }
        if by_pattern.is_empty() {
            return;
        }
        b.put_u32_le(by_pattern.len() as u32);
        for (id, g) in by_pattern {
            put_str(b, id);
            put_patterns(b, g);
        }
    }

    /// Reads what [`GroupsState::encode_instances`] wrote.
    pub(crate) fn decode_instances(&mut self, b: &mut &[u8]) -> Result<(), String> {
        need(b, 4)?;
        for _ in 0..b.get_u32_le() {
            let id = get_str(b)?;
            let g = self.groups.get_mut(&id).ok_or("instance ids of an unknown group")?;
            get_instances(b, g)?;
        }
        if b.has_remaining() {
            need(b, 4)?;
            for _ in 0..b.get_u32_le() {
                let id = get_str(b)?;
                let g = self.groups.get_mut(&id).ok_or("patterns of an unknown group")?;
                get_patterns(b, g)?;
            }
        }
        Ok(())
    }

    /// Whether a snapshot of this state needs the form of cluster version
    /// 0.5 (ADR 0154): a Kafka group, a member with Kafka's details, or a
    /// classic group. Only records written from 0.5 make such state, so the
    /// form is written only from then, and state 0.4 holds keeps its form.
    pub(crate) fn needs_kafka_form(&self) -> bool {
        !self.classic.is_empty()
            || self.groups.values().any(|g| {
                g.kind != GroupKind::Native
                    || g.members.values().any(|m| {
                        !m.client_id.is_empty()
                            || !m.client_host.is_empty()
                            || m.rack.is_some()
                            || m.server_assignor.is_some()
                            || m.topic_names.is_some()
                    })
            })
    }

    /// The whole state in the form of cluster version 0.5: groups with
    /// their kind and members in full, the offsets, then classic groups.
    pub(crate) fn encode_kafka(&self, b: &mut BytesMut) {
        b.put_u32_le(self.groups.len() as u32);
        for (id, g) in &self.groups {
            put_str(b, id);
            b.put_u8(g.kind.to_u8());
            b.put_i32_le(g.epoch);
            b.put_u32_le(g.members.len() as u32);
            for (mid, m) in &g.members {
                put_kafka_member(b, mid, m);
            }
        }
        self.encode_offsets(b);
        b.put_u32_le(self.classic.len() as u32);
        for (id, g) in &self.classic {
            crate::classic::put_classic(b, id, g);
        }
    }

    /// Reads what [`GroupsState::encode_kafka`] wrote.
    pub(crate) fn decode_kafka(b: &mut &[u8]) -> Result<Self, String> {
        let mut s = GroupsState::default();
        need(b, 4)?;
        for _ in 0..b.get_u32_le() {
            let id = get_str(b)?;
            need(b, 9)?;
            let kind = GroupKind::from_u8(b.get_u8())?;
            let epoch = b.get_i32_le();
            let mut members = BTreeMap::new();
            for _ in 0..b.get_u32_le() {
                let (mid, m) = get_kafka_member(b)?;
                members.insert(mid, m);
            }
            s.groups.insert(id, GroupMeta { epoch, members, kind });
        }
        s.decode_offsets(b)?;
        need(b, 4)?;
        for _ in 0..b.get_u32_le() {
            let (id, g) = crate::classic::get_classic(b)?;
            s.classic.insert(id, g);
        }
        Ok(s)
    }

    fn encode_offsets(&self, b: &mut BytesMut) {
        b.put_u32_le(self.offsets.len() as u32);
        for ((g, r, p), c) in &self.offsets {
            put_str(b, g);
            put_offset(b, (*r, *p), c);
        }
    }

    fn decode_offsets(&mut self, b: &mut &[u8]) -> Result<(), String> {
        need(b, 4)?;
        for _ in 0..b.get_u32_le() {
            let g = get_str(b)?;
            let ((r, p), c) = get_offset(b)?;
            self.offsets.insert((g, r, p), c);
        }
        Ok(())
    }

    pub(crate) fn encode(&self, b: &mut BytesMut) {
        b.put_u32_le(self.groups.len() as u32);
        for (id, g) in &self.groups {
            put_group(b, id, g);
        }
        self.encode_offsets(b);
    }

    pub(crate) fn decode(b: &mut &[u8]) -> Result<Self, String> {
        let mut s = GroupsState::default();
        need(b, 4)?;
        for _ in 0..b.get_u32_le() {
            let (id, g) = get_group(b)?;
            s.groups.insert(id, g);
        }
        s.decode_offsets(b)?;
        Ok(s)
    }
}

#[cfg(test)]
mod tests;
