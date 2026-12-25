//! The consumer group coordinator's side of the protocol: `GroupHeartbeat`,
//! `CommitOffsets`, `OffsetFetch` and `AddOffsetsToTxn` (state in
//! [`crate::groups`]), the group admin requests `DeleteGroups` and
//! `DeleteOffsets` (ADR 0154), and the check of a Kafka `OffsetCommit` by the
//! group's kind ([`Clients::kafka_commit_check`], ADR 0154).
//!
//! Like the transaction coordinator it acts only once its leader has applied
//! an entry of its own term, and changes one group at a time: a heartbeat
//! that needs a change while another change to the group is in flight gets
//! `CONCURRENT_GROUP_CHANGE` and retries. A heartbeat that changes nothing
//! is answered at once from the applied state.
//!
//! Liveness is the leader's: a member is removed when it has not sent a
//! heartbeat for the session timeout, or has not released a revoked
//! partition within its rebalance timeout (and never sooner than the
//! session timeout after the revocation). Both are measured on this
//! leader's clock from when it first saw the member (or the revocation), so
//! a new leader never removes a member sooner than the old one would have.
//! Only then do the member's partitions go to others.
//!
//! Why that is safe: a member stops reading a revoked partition as soon as
//! a heartbeat answer tells it, and drops everything once no heartbeat has
//! succeeded for the session timeout, counted from when it sent the last
//! one that did. A heartbeat that succeeds after a revocation carries it.
//! So by the session timeout after a revocation, the member has either
//! learnt of it or dropped everything, and by the session timeout after its
//! last heartbeat arrived here it has dropped everything.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;
use std::time::Duration;

use lotse_proto::{
    AddOffsetsToTxnRequest, CommitOffsetsRequest, CommitOffsetsResponse, DeleteGroupResult, DeleteGroupsRequest,
    DeleteGroupsResponse, DeleteOffsetsRequest, DeleteOffsetsResponse, ErrorCode, GroupHeartbeatRequest,
    GroupHeartbeatResponse, NO_OFFSET, OffsetCommitResource, OffsetFetchPartition, OffsetFetchRequest,
    OffsetFetchResource, OffsetFetchResponse, Response, TxnPartitionResult, TxnResource, TxnResourceResult,
};
use lotse_raft::Role;
use lotse_rt::{Instant, Runtime};

use super::coord::{Busy, Then};
use super::{Clients, ClusterView, Outbox, Version};
use crate::access::acl_host;
use crate::auth::Principal;
use crate::coordinator::{Phase, TxnMeta};
use crate::groups::{
    Committed, GroupKind, GroupMeta, GroupsState, MemberMeta, Tp, Unwritten, group_change_record, group_delete_record,
    offsets_delete_record, offsets_record,
};
use crate::replica::{Replica, StateMachine};
use crate::version::KAFKA_SINCE;
use crate::wire::GroupId;
use lotse_auth::roles::Operation;

type Groups<R, S> = BTreeMap<GroupId, Replica<R, S>>;

/// The leader's clocks for group members.
#[derive(Default)]
pub(super) struct GroupTimers {
    /// When each member was last heard of: `(group, member)`.
    seen: BTreeMap<(String, String), Instant>,
    /// Since when each member has had each of its revoked partitions to release ([`oldest_revocation`]).
    revoking: BTreeMap<(String, String), BTreeMap<Tp, Instant>>,
    /// Member ids are `<term>-<n>`: unique across leaders.
    term: u64,
    next: u64,
    /// Subscription patterns, compiled (ADR 0073).
    patterns: BTreeMap<String, regex::Regex>,
}

/// The longest subscription pattern, in bytes.
const MAX_PATTERN: usize = 1024;

/// The streams of `tenant` whose whole name matches `pattern` and that
/// `who` may read (ADR 0073). `Err` for a pattern that does not compile.
fn matching(
    timers: &mut GroupTimers,
    view: &ClusterView<'_>,
    (who, host): (&Principal, &str),
    tenant: &str,
    pattern: &str,
) -> Result<BTreeSet<u64>, String> {
    if !timers.patterns.contains_key(pattern) {
        if pattern.len() > MAX_PATTERN {
            return Err(format!("a subscription pattern has at most {MAX_PATTERN} bytes"));
        }
        let re = regex::RegexBuilder::new(&format!("^(?:{pattern})$"))
            .size_limit(1 << 20)
            .build()
            .map_err(|e| format!("the subscription pattern does not compile: {e}"))?;
        // Patterns are few; a bound keeps a stream of distinct ones from
        // growing the cache.
        if timers.patterns.len() >= 1024 {
            timers.patterns.clear();
        }
        timers.patterns.insert(pattern.to_string(), re);
    }
    let re = &timers.patterns[pattern];
    Ok(view
        .streams
        .iter()
        .filter(|s| {
            view.access.resources.get(&s.resource_id).is_some_and(|(name, t)| {
                t == tenant && re.is_match(name) && view.access.may(who, host, Operation::Read, t, name)
            })
        })
        .map(|s| s.resource_id)
        .collect())
}

/// The streams of `tenant` among `names` that `who` may `op` and Kafka can spell: a KIP-848 or share member's
/// subscription by name, resolved with every heartbeat as a pattern is (ADR 0073), so a topic created later joins it,
/// as Kafka's coordinator resolves the names it keeps. A KIP-848 member's needs `Read`, as the native heartbeat's
/// access check asks; a share member's `Describe`, all `KafkaApis.handleShareGroupHeartbeat` asks of a topic, as reading
/// one is checked when the member fetches.
fn named(
    view: &ClusterView<'_>,
    (who, host): (&Principal, &str),
    tenant: &str,
    names: &BTreeSet<String>,
    op: Operation,
) -> BTreeSet<u64> {
    view.streams
        .iter()
        .filter(|s| {
            view.access.resources.get(&s.resource_id).is_some_and(|(name, t)| {
                t == tenant
                    && names.contains(name)
                    && super::kafka::kafka_name_ok(name)
                    && view.access.may(who, host, op, t, name)
            })
        })
        .map(|s| s.resource_id)
        .collect()
}

/// The refusal of a heartbeat whose group change has no record ([`group_change_record`]).
fn unwritten(why: Unwritten) -> ErrorCode {
    match why {
        Unwritten::BeforeKafka => ErrorCode::UNSUPPORTED_VERSION,
        Unwritten::TooLarge => ErrorCode::MESSAGE_TOO_LARGE,
    }
}

/// The record of a group change ([`group_change_record`]) in the form of cluster version `v`, or the refusal of the
/// heartbeat that asked for it. Every group record's form depends on the version, so while this node cannot tell
/// whether 0.5 is in force ([`Version::Unknown`], ADR 0164) none is written and the member is told
/// `COORDINATOR_NOT_AVAILABLE`, which it retries.
fn group_record(
    id: &str,
    before: Option<&GroupMeta>,
    after: &GroupMeta,
    v: Version,
) -> Result<bytes::Bytes, ErrorCode> {
    if v == Version::Unknown {
        return Err(ErrorCode::COORDINATOR_NOT_AVAILABLE);
    }
    group_change_record(id, before, after, v.in_force()).map_err(unwritten)
}

fn as_resources(tps: &BTreeSet<Tp>) -> Vec<TxnResource> {
    let mut by: BTreeMap<u64, Vec<u32>> = BTreeMap::new();
    for (r, p) in tps {
        by.entry(*r).or_default().push(*p);
    }
    by.into_iter().map(|(resource_id, partitions)| TxnResource { resource_id, partitions }).collect()
}

fn as_tps(resources: &[TxnResource]) -> BTreeSet<Tp> {
    resources.iter().flat_map(|r| r.partitions.iter().map(|p| (r.resource_id, *p))).collect()
}

/// A share group's session timeout and heartbeat interval: its own `share.session.timeout.ms` and
/// `share.heartbeat.interval.ms`, else the cluster file's, else Kafka's (KIP-932). `key` is the coordinator's key of
/// the group. Other kinds take the node's, which `view` carries.
pub(super) fn share_timing<R: Runtime, S: StateMachine>(
    view: &ClusterView<'_>,
    groups: &Groups<R, S>,
    key: &str,
) -> (Duration, Duration) {
    let (tenant, id) = super::ids::split(key);
    let empty = crate::kafka_configs::group::GroupConfigs::new();
    let meta = view.admin.metadata.and_then(|g| groups.get(&g)).map(|r| r.metadata());
    let configs = meta.map_or(&empty, |m| m.group_config(tenant, id));
    let (session, heartbeat) = crate::kafka_configs::group::share_session(configs, &view.node.kafka_group_defaults);
    (Duration::from_millis(u64::from(session)), Duration::from_millis(u64::from(heartbeat)))
}

/// Whether cluster version 0.5 is in force (ADR 0154), so group and
/// coordinator records may take its form, by the metadata state this node has
/// applied: [`Version::Unknown`] while that state may be behind (ADR 0164).
pub(super) fn kafka_version<R: Runtime, S: StateMachine>(view: &ClusterView<'_>, groups: &Groups<R, S>) -> Version {
    view.version(groups, KAFKA_SINCE)
}

fn partitions_of(view: &ClusterView<'_>) -> impl Fn(u64) -> u32 {
    let counts: BTreeMap<u64, u32> = view.streams.iter().map(|s| (s.resource_id, s.partitions.len() as u32)).collect();
    move |r| counts.get(&r).copied().unwrap_or(0)
}

/// The per-partition answer to an offset commit, all `NONE` to start with.
fn commit_answer(resources: &[OffsetCommitResource]) -> CommitOffsetsResponse {
    CommitOffsetsResponse {
        resources: resources
            .iter()
            .map(|r| TxnResourceResult {
                resource_id: r.resource_id,
                partitions: r
                    .partitions
                    .iter()
                    .map(|p| TxnPartitionResult { partition: p.partition, error: ErrorCode::NONE })
                    .collect(),
            })
            .collect(),
    }
}

fn set_all(resp: &mut CommitOffsetsResponse, error: ErrorCode) {
    resp.resources.iter_mut().flat_map(|r| r.partitions.iter_mut()).for_each(|p| p.error = error);
}

/// Checks that `member` of `group` may commit offsets for these partitions:
/// it exists and still holds each one. Marks refused partitions in `resp`
/// and returns whether any was refused.
fn check_owner(
    group: Option<&GroupMeta>,
    member: &str,
    resources: &[OffsetCommitResource],
    resp: &mut CommitOffsetsResponse,
) -> bool {
    let Some(m) = group.and_then(|g| g.members.get(member)) else {
        set_all(resp, ErrorCode::UNKNOWN_MEMBER_ID);
        return true;
    };
    let mut refused = false;
    for (r, out) in resources.iter().zip(resp.resources.iter_mut()) {
        for (p, o) in r.partitions.iter().zip(out.partitions.iter_mut()) {
            if !m.holds(&(r.resource_id, p.partition)) {
                o.error = ErrorCode::FENCED_MEMBER_EPOCH;
                refused = true;
            }
        }
    }
    refused
}

fn committed(resources: &[OffsetCommitResource]) -> Vec<(Tp, Committed)> {
    resources
        .iter()
        .flat_map(|r| {
            r.partitions.iter().map(move |p| {
                let c = Committed { offset: p.offset, leader_term: p.leader_term, metadata: p.metadata.clone() };
                ((r.resource_id, p.partition), c)
            })
        })
        .collect()
}

/// Kafka's error numbers of a Kafka offset commit's check.
mod kafka_code {
    pub(super) const ILLEGAL_GENERATION: i16 = 22;
    pub(super) const UNKNOWN_MEMBER_ID: i16 = 25;
    pub(super) const UNSUPPORTED_VERSION: i16 = 35;
    pub(super) const GROUP_ID_NOT_FOUND: i16 = 69;
    pub(super) const STALE_MEMBER_EPOCH: i16 = 113;
}

/// Whether the group under `key` is a share group, which Kafka's offset requests of consumer groups refuse with
/// `GROUP_ID_NOT_FOUND` ("Group g is not a consumer group.", `ShareGroup.validateOffsetCommit` and
/// `validateOffsetFetch`).
fn is_share(state: &GroupsState, key: &str) -> bool {
    state.groups.get(key).is_some_and(|g| g.kind == GroupKind::Share)
}

/// What a KIP-848 member's `ConsumerGroupHeartbeat` carries that the native `GroupHeartbeat` has no room for (ADR
/// 0154); nothing on the native wire changes.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(crate) struct KafkaMember {
    /// The group kind it heartbeats for: [`GroupKind::Kafka`] from a `ConsumerGroupHeartbeat`, [`GroupKind::Share`] from
    /// a `ShareGroupHeartbeat`.
    pub(crate) kind: GroupKind,
    /// The member id it chose; empty at Kafka's version 0 when it leaves the choice to the coordinator.
    pub(crate) member_id: String,
    /// The client id of its requests' headers.
    pub(crate) client_id: String,
    /// Its address as the node saw it.
    pub(crate) client_host: String,
    /// The rack it names, `None` when the heartbeat names none (unchanged).
    pub(crate) rack: Option<String>,
    /// The server-side assignor it asks for, `None` when the heartbeat names none (unchanged).
    pub(crate) server_assignor: Option<String>,
    /// The topics it subscribes to by name as it named them, also those no stream has yet; `None` when the heartbeat
    /// names none (unchanged).
    pub(crate) topic_names: Option<BTreeSet<String>>,
    /// The regular expression it subscribes by, as sent: `Some("")` subscribes by no regex and clears the one it had,
    /// as Kafka reads it (librdkafka sends it beside its names); `None` when the heartbeat names none (unchanged).
    pub(crate) topic_regex: Option<String>,
}

impl KafkaMember {
    /// Sets what the member tells of itself on `m`; a rack or assignor not named stays as it was, as Kafka keeps it.
    fn describe(&self, m: &mut MemberMeta) {
        m.client_id.clone_from(&self.client_id);
        m.client_host.clone_from(&self.client_host);
        if self.rack.is_some() {
            m.rack.clone_from(&self.rack);
        }
        if self.server_assignor.is_some() {
            m.server_assignor.clone_from(&self.server_assignor);
        }
        if self.topic_names.is_some() {
            m.topic_names.clone_from(&self.topic_names);
        }
    }
}

/// Kafka's check of an `OffsetFetch` of version 9 or later that names a member (`ConsumerGroup.validateOffsetFetch`):
/// for a group of the native state (native or KIP-848 members), a member id and epoch must be a member's and its
/// current epoch, else `UNKNOWN_MEMBER_ID` or `STALE_MEMBER_EPOCH`; no member id with a negative epoch is an admin's
/// fetch and passes. A classic group and an id with no group are not checked, as Kafka checks neither. A share group is
/// `GROUP_ID_NOT_FOUND` whoever asks.
pub(crate) fn kafka_fetch_check(
    state: &GroupsState,
    key: &str,
    member_id: Option<&str>,
    epoch: i32,
) -> Result<(), i16> {
    if is_share(state, key) {
        return Err(kafka_code::GROUP_ID_NOT_FOUND);
    }
    let Some(g) = state.groups.get(key) else { return Ok(()) };
    if member_id.is_none() && epoch < 0 {
        return Ok(());
    }
    let m = member_id.and_then(|id| g.members.get(id)).ok_or(kafka_code::UNKNOWN_MEMBER_ID)?;
    if m.epoch != epoch {
        return Err(kafka_code::STALE_MEMBER_EPOCH);
    }
    Ok(())
}

/// Who a Kafka `OffsetCommit` says commits.
pub(crate) struct KafkaCommitter {
    pub(crate) member_id: String,
    pub(crate) instance_id: Option<String>,
    /// A classic group's generation or a KIP-848 member's epoch; −1, with no member id, for an admin's or a simple
    /// consumer's commit.
    pub(crate) generation: i32,
    /// The request's version.
    pub(crate) version: i16,
    /// A `TxnOffsetCommit`, checked as Kafka's `validateTransactionalOffsetCommit` checks it.
    pub(crate) transactional: bool,
}

impl Clients {
    /// Kafka's check of an offset commit of `tps` for the group under `key`, by its kind (ADR 0154): Kafka's error
    /// code, or `Ok` for a commit to write. `state` is the coordinator's applied state; call only on the
    /// coordinator's leader once its classic groups are loaded for its term.
    ///
    /// - A group of the native state (it has members: native or KIP-848): the member must be one of them, name its
    ///   current epoch and hold every partition, else `UNKNOWN_MEMBER_ID` or `STALE_MEMBER_EPOCH`; a KIP-848
    ///   member must use version 9 or later (`UNSUPPORTED_VERSION`), as Kafka's `ConsumerGroup` asks. A commit with
    ///   no member id finds no member, so it is refused while the group has members, as Kafka refuses it.
    /// - A classic group: [`crate::classic::group::ClassicGroup::commit_check`].
    /// - A share group: `GROUP_ID_NOT_FOUND`, whatever the commit, as Kafka's `ShareGroup.validateOffsetCommit`.
    /// - No group: taken with generation −1 and creating none; otherwise `GROUP_ID_NOT_FOUND` from version 9 and
    ///   `ILLEGAL_GENERATION` before, as Kafka answers.
    ///
    /// A `TxnOffsetCommit` (`by.transactional`, ADR 0155) is checked as Kafka's `validateTransactionalOffsetCommit`
    /// does: with no member fields at all (generation −1, no member id, no instance id) it is taken whatever the group
    /// holds; fields that are given are checked as above, but any version may commit for a KIP-848 member, a stale
    /// epoch is `ILLEGAL_GENERATION` below version 6, and a missing group with a generation is `GROUP_ID_NOT_FOUND`
    /// from version 6 and `ILLEGAL_GENERATION` before.
    ///
    /// The native state comes first: a classic group left empty beside one that took native members since keeps
    /// no claim to the id.
    pub(super) fn kafka_commit_check(
        &mut self,
        key: &str,
        by: &KafkaCommitter,
        tps: &BTreeSet<Tp>,
        state: &GroupsState,
        now: u64,
    ) -> Result<(), i16> {
        // Kafka asks the group first, so a transactional commit with no member fields is refused too.
        if is_share(state, key) {
            return Err(kafka_code::GROUP_ID_NOT_FOUND);
        }
        if by.transactional && by.generation == -1 && by.member_id.is_empty() && by.instance_id.is_none() {
            return Ok(());
        }
        // The version from which a refusal takes the newer code: `OffsetCommit` 9, `TxnOffsetCommit` 6.
        let newer = by.version >= if by.transactional { 6 } else { 9 };
        if let Some(g) = state.groups.get(key) {
            let m = g.members.get(&by.member_id).ok_or(kafka_code::UNKNOWN_MEMBER_ID)?;
            if g.kind == GroupKind::Kafka && !by.transactional && by.version < 9 {
                return Err(kafka_code::UNSUPPORTED_VERSION);
            }
            if by.generation != m.epoch || !tps.iter().all(|tp| m.holds(tp)) {
                let stale = if by.transactional && !newer {
                    kafka_code::ILLEGAL_GENERATION
                } else {
                    kafka_code::STALE_MEMBER_EPOCH
                };
                return Err(stale);
            }
            return Ok(());
        }
        let (member, instance) = (by.member_id.as_str(), by.instance_id.as_deref());
        match self.classic.commit_check(key, now, member, instance, by.generation, by.transactional) {
            Some(checked) => checked,
            None if by.generation < 0 => Ok(()),
            None if newer => Err(kafka_code::GROUP_ID_NOT_FOUND),
            None => Err(kafka_code::ILLEGAL_GENERATION),
        }
    }

    /// `GroupHeartbeat`, from a native member or, with `kafka`, from a KIP-848 member's `ConsumerGroupHeartbeat`
    /// (ADR 0154) or a share member's `ShareGroupHeartbeat` (KIP-932). A group is of one kind at a time and changes
    /// kind only while it has no members: a heartbeat of another kind, or any while the id has classic members, is
    /// refused and the members are left alone, with `INCONSISTENT_GROUP_PROTOCOL`, or `GROUP_NOT_FOUND` for a Kafka
    /// heartbeat where a share group is one of the two kinds, as Kafka answers. A share group without members keeps
    /// its id the same way for as long as it holds share states, which would go with it: until it is deleted, or
    /// its offsets are.
    ///
    /// A share member is a KIP-848 member with Kafka's share rules: the group's assignor is `simple`
    /// ([`GroupMeta::assignor`]), its assignment is its target at once ([`GroupMeta::reconcile`]), its topic names need
    /// only `DESCRIBE`, the epoch before its own is taken without owned partitions, and a heartbeat that does not join
    /// a group that has no members is `GROUP_NOT_FOUND`.
    ///
    /// A KIP-848 member differs from a native one where Kafka's coordinator does: it chooses its member id (empty
    /// only at version 0, which leaves it to the coordinator); epoch 0 with an id the group knows is the same member
    /// joining again, keeping its partitions and its epoch, which never goes back; an epoch below the member's is
    /// fenced unless it is the one before, from a member whose answer was lost and that owns only what it may still
    /// hold; −1 leaves even a static member, and −2 leaves keeping a static member's place (ADR 0072's rule, which
    /// a native member gets with −1); and it names its client id, host, rack and server-side assignor, which the
    /// group record keeps and the group's assignor follows ([`GroupMeta::assignor`]).
    #[expect(clippy::too_many_arguments, reason = "the native handler's arguments and the Kafka member's details")]
    pub(super) fn group_heartbeat<R: Runtime, S: StateMachine>(
        &mut self,
        outbox: Arc<Outbox>,
        id: u32,
        req: GroupHeartbeatRequest,
        kafka: Option<KafkaMember>,
        who: &Principal,
        view: &ClusterView<'_>,
        groups: &mut Groups<R, S>,
    ) {
        let kind = kafka.as_ref().map_or(GroupKind::Native, |k| k.kind);
        let share = kind == GroupKind::Share;
        let interval = if share { share_timing(view, groups, &req.group_id).1 } else { view.group_heartbeat };
        let interval = interval.as_millis() as u32;
        let refuse = |error| {
            Response::GroupHeartbeat(GroupHeartbeatResponse {
                throttle_ms: 0,
                error,
                member_id: req.member_id.clone(),
                member_epoch: req.member_epoch,
                heartbeat_interval_ms: interval,
                assignment: None,
            })
        };
        let version = kafka_version(view, groups);
        let (_, replica) = match Self::coordinator(view, groups) {
            Ok(c) => c,
            Err((code, _)) => return outbox.push(id, &refuse(code)),
        };
        let key = Busy::Group(req.group_id.clone());
        let applied = replica.coordinator().groups().groups.get(&req.group_id);
        // A group of another kind with members keeps them (ADR 0154): classic members in the state or, during
        // their first rebalance, only in this coordinator's memory; native, KIP-848 or share members in the group
        // itself.
        let classic = replica.coordinator().groups().classic.get(&req.group_id).is_some_and(|g| !g.members.is_empty())
            || self.classic.has_members(&req.group_id);
        // Share states, too, belong to a share group whether or not it has members.
        let states = replica.coordinator().shares().holds(&req.group_id);
        let other = applied.filter(|g| g.kind != kind && (!g.members.is_empty() || states));
        if classic || other.is_some() {
            // Kafka 4.4.0 tells a heartbeat of either modern protocol that a group of another type is not found
            // where a share group is one of the two (`getOrMaybeCreateShareGroup`: "Group g is not a share group.";
            // `getOrMaybeCreateConsumerGroup`: "... not a consumer group."); between consumer and classic groups it
            // converts an empty group and Lotse refuses one with members as ADR 0154 says. A native member gets the
            // native protocol's code whatever the kinds.
            let share_involved = share || other.is_some_and(|g| g.kind == GroupKind::Share);
            let error = if kafka.is_some() && share_involved {
                ErrorCode::GROUP_NOT_FOUND
            } else {
                ErrorCode::INCONSISTENT_GROUP_PROTOCOL
            };
            return outbox.push(id, &refuse(error));
        }
        // Kafka creates a share group only for a member joining (epoch 0); any other heartbeat for an id with no share
        // group finds none (`getOrMaybeCreateShareGroup` with `createIfNotExists` false).
        if share && req.member_epoch != 0 && applied.is_none_or(|g| g.members.is_empty()) {
            return outbox.push(id, &refuse(ErrorCode::GROUP_NOT_FOUND));
        }
        if req.member_epoch > 0 && applied.is_some_and(|g| g.members.contains_key(&req.member_id)) {
            // Heard of, even if nothing can change right now.
            self.group_timers.seen.insert((req.group_id.clone(), req.member_id.clone()), view.now);
        }
        if self.busy.contains(&key) {
            return outbox.push(id, &refuse(ErrorCode::CONCURRENT_GROUP_CHANGE));
        }
        let term = replica.raft_ref().term();
        // What this change starts from: the applied group, which no other
        // record changes while this one is on its way (the group is busy
        // until it commits), so a record of only what changed (ADR 0125)
        // brings every replica to what this node computes.
        let before = replica.coordinator().groups().groups.get(&req.group_id).cloned();
        let mut g = before.clone().unwrap_or_default();
        g.kind = kind;
        let tenant = super::ids::split(&req.group_id).0.to_string();
        // The pattern this heartbeat subscribes by: the one it sends, otherwise
        // none when joining and the member's own after (ADR 0073). A KIP-848
        // member's regex as sent decides, "" meaning none (ADR 0154).
        let sent_regex = kafka.as_ref().and_then(|k| k.topic_regex.as_ref());
        let pattern = match (sent_regex, &req.subscribed_pattern, req.member_epoch) {
            (Some(r), _, _) => Some(r.clone()).filter(|r| !r.is_empty()),
            (None, Some(p), _) => Some(p.clone()),
            (None, None, 0) => None,
            (None, None, _) => g.members.get(&req.member_id).and_then(|m| m.pattern.clone()),
        };
        // A KIP-848 member's names: those it sends, otherwise its own, kept as Kafka keeps them.
        let names = kafka.as_ref().and_then(|k| {
            k.topic_names.clone().or_else(|| {
                (req.member_epoch != 0).then(|| g.members.get(&req.member_id).and_then(|m| m.topic_names.clone()))?
            })
        });
        let subscribed = match &pattern {
            Some(p) => match matching(&mut self.group_timers, view, (who, acl_host(&outbox.peer)), &tenant, p) {
                Ok(m) => Some(m),
                Err(why) => {
                    return outbox.push(id, &Response::Refused { code: ErrorCode::INVALID_REQUEST, message: why });
                }
            },
            // Kept as named, also what this node has not applied yet: the
            // client names its streams only when it joins, so a stream the
            // node learns of later must still reach the member. Retargeting
            // gives an unknown stream no partitions, and the next heartbeat
            // spreads them once the stream is known.
            None => match &names {
                Some(n) => {
                    let op = if share { Operation::Describe } else { Operation::Read };
                    Some(named(view, (who, acl_host(&outbox.peer)), &tenant, n, op))
                }
                None => req.subscribed.as_ref().map(|s| s.iter().copied().collect()),
            },
        };
        let owned = req.owned.as_deref().map(as_tps);
        let mut changed = false;
        // A stream that got more partitions (ADR 0074): spread them too.
        {
            let parts = partitions_of(view);
            let covered: BTreeSet<Tp> = g.members.values().flat_map(|m| m.target.iter().copied()).collect();
            let streams: BTreeSet<u64> = g.members.values().flat_map(|m| m.subscribed.iter().copied()).collect();
            if streams.iter().any(|&r| (0..parts(r)).any(|p| !covered.contains(&(r, p)))) {
                g.epoch += 1;
                g.retarget_by_assignor(partitions_of(view));
                changed = true;
            }
        }
        let assignor = g.assignor();
        // The member that holds this request's instance id now (ADR 0072).
        let holder = req.instance_id.as_ref().and_then(|i| {
            g.members.iter().find(|(_, m)| m.instance_id.as_ref() == Some(i)).map(|(mid, _)| mid.clone())
        });
        if req.member_epoch != 0 && holder.as_ref().is_some_and(|h| *h != req.member_id) {
            // A newer instance took this one's place: it must not join again,
            // which would take the place back.
            return outbox.push(id, &refuse(ErrorCode::FENCED_INSTANCE_ID));
        }
        // The id a KIP-848 member chose; empty for a native member and at Kafka's version 0 when it chose none.
        let chosen = kafka.as_ref().map(|k| k.member_id.clone()).filter(|m| !m.is_empty());
        let member_id = match req.member_epoch {
            // A KIP-848 member joining again under its id, as a fenced Kafka consumer does: the same member, so it
            // keeps its partitions, still released only as it reports them, and its epoch, which never goes back.
            0 if chosen.as_ref().is_some_and(|c| g.members.contains_key(c)) => {
                let mid = chosen.expect("matched");
                let m = g.members.get_mut(&mid).expect("matched");
                let was = m.clone();
                m.rebalance_timeout_ms = req.rebalance_timeout_ms;
                if pattern.is_some() || req.subscribed.is_some() {
                    m.pattern = pattern.clone();
                }
                if let Some(k) = &kafka {
                    k.describe(m);
                }
                let resubscribed = subscribed.clone().filter(|s| *s != m.subscribed);
                if let Some(s) = resubscribed.clone() {
                    m.subscribed = s;
                }
                changed |= *m != was;
                if resubscribed.is_some() {
                    g.epoch += 1;
                    g.retarget_by_assignor(partitions_of(view));
                }
                mid
            }
            0 => {
                let mid = match chosen {
                    Some(c) => c,
                    None => {
                        if self.group_timers.term != term {
                            self.group_timers.term = term;
                            self.group_timers.next = 0;
                        }
                        self.group_timers.next += 1;
                        format!("{term}-{}", self.group_timers.next)
                    }
                };
                match holder {
                    // A restarted instance takes over its place: its
                    // partitions, under a new member id that fences the old
                    // one, with nothing moved for the others.
                    Some(old) => {
                        let mut m = g.members.remove(&old).expect("found above");
                        self.group_timers.forget(&req.group_id, &old);
                        m.epoch = m.epoch.saturating_add(1);
                        m.rebalance_timeout_ms = req.rebalance_timeout_ms;
                        if pattern.is_some() || req.subscribed.is_some() {
                            m.pattern = pattern.clone();
                        }
                        if let Some(k) = &kafka {
                            k.describe(&mut m);
                        }
                        let resubscribed = subscribed.clone().filter(|s| *s != m.subscribed);
                        if let Some(s) = resubscribed.clone() {
                            m.subscribed = s;
                        }
                        g.members.insert(mid.clone(), m);
                        // Its target came along; only a new subscription
                        // moves anything.
                        if resubscribed.is_some() {
                            g.epoch += 1;
                            g.retarget_by_assignor(partitions_of(view));
                        }
                    }
                    None => {
                        // Epoch 1 even with nothing to read yet: 0 means
                        // joining, so a member left at 0 would join again
                        // with every heartbeat.
                        let mut m = MemberMeta {
                            subscribed: subscribed.clone().unwrap_or_default(),
                            rebalance_timeout_ms: req.rebalance_timeout_ms,
                            epoch: 1,
                            instance_id: req.instance_id.clone(),
                            pattern: pattern.clone(),
                            ..MemberMeta::default()
                        };
                        if let Some(k) = &kafka {
                            k.describe(&mut m);
                        }
                        g.members.insert(mid.clone(), m);
                        g.epoch += 1;
                        g.retarget_by_assignor(partitions_of(view));
                    }
                }
                changed = true;
                mid
            }
            // A static KIP-848 member leaving for now keeps its place and partitions until its session times out,
            // so that it can come back without a rebalance (ADR 0072); the translation saw its instance id.
            -2 if kafka.is_some() => {
                if holder.is_none() {
                    return outbox.push(id, &refuse(ErrorCode::UNKNOWN_MEMBER_ID));
                }
                let resp = GroupHeartbeatResponse { member_epoch: -2, ..refuse_resp(&req, interval) };
                return outbox.push(id, &Response::GroupHeartbeat(resp));
            }
            -1 if kafka.is_none() && g.members.get(&req.member_id).is_some_and(|m| m.instance_id.is_some()) => {
                // A native member with an instance id that leaves keeps its
                // place and partitions until its session times out, so that
                // it can come back without a rebalance (ADR 0072).
                let resp = GroupHeartbeatResponse { member_epoch: -1, ..refuse_resp(&req, interval) };
                return outbox.push(id, &Response::GroupHeartbeat(resp));
            }
            -1 => {
                if g.members.remove(&req.member_id).is_none() {
                    // Kafka's coordinator refuses a leave of a member it does not know; a native one has nothing to
                    // leave and is told so without an error.
                    let error = if kafka.is_some() { ErrorCode::UNKNOWN_MEMBER_ID } else { ErrorCode::NONE };
                    return outbox.push(id, &refuse(error));
                }
                g.epoch += 1;
                g.retarget_by_assignor(partitions_of(view));
                self.group_timers.forget(&req.group_id, &req.member_id);
                let resp = GroupHeartbeatResponse { member_epoch: -1, ..refuse_resp(&req, interval) };
                let record = match group_record(&req.group_id, before.as_ref(), &g, version) {
                    Ok(record) => record,
                    Err(code) => return outbox.push(id, &refuse(code)),
                };
                return self.propose_record(
                    replica,
                    view.now,
                    record,
                    key,
                    Some((outbox, id)),
                    Then::Heartbeat(resp, kind),
                );
            }
            epoch => {
                let Some(m) = g.members.get_mut(&req.member_id) else {
                    return outbox.push(id, &refuse(ErrorCode::UNKNOWN_MEMBER_ID));
                };
                if epoch > m.epoch {
                    return outbox.push(id, &refuse(ErrorCode::FENCED_MEMBER_EPOCH));
                }
                // Kafka's rule for an epoch behind: only the one before, whose answer may have been lost, from a
                // member that owns nothing it may no longer hold. Epochs rise by one per change of what a member
                // is assigned, so the one before is one less. A share member reports nothing it owns, and Kafka
                // takes its epoch before as it stands (`throwIfShareGroupMemberEpochIsInvalid`): its partitions are
                // shared, each record locked to the member it was delivered to.
                let owns_what_it_may = share || owned.as_ref().is_some_and(|o| o.iter().all(|tp| m.holds(tp)));
                if kafka.is_some() && epoch < m.epoch && (epoch != m.epoch - 1 || !owns_what_it_may) {
                    return outbox.push(id, &refuse(ErrorCode::FENCED_MEMBER_EPOCH));
                }
                if let Some(k) = &kafka {
                    let was = m.clone();
                    k.describe(m);
                    changed |= *m != was;
                }
                // A subscription changed after joining sticks: later heartbeats name none and fall back to it.
                if m.pattern != pattern {
                    m.pattern = pattern.clone();
                    changed = true;
                }
                if let Some(s) = subscribed.filter(|s| *s != m.subscribed) {
                    m.subscribed = s;
                    g.epoch += 1;
                    g.retarget_by_assignor(partitions_of(view));
                    changed = true;
                }
                req.member_id.clone()
            }
        };
        // A member that changed the assignor most members name moves the targets (Kafka bumps the group epoch).
        if g.assignor() != assignor {
            g.epoch += 1;
            g.retarget_by_assignor(partitions_of(view));
            changed = true;
        }
        self.group_timers.seen.insert((req.group_id.clone(), member_id.clone()), view.now);
        changed |= g.reconcile(&member_id, owned.as_ref());
        let m = &g.members[&member_id];
        let resp = GroupHeartbeatResponse {
            throttle_ms: 0,
            error: ErrorCode::NONE,
            member_id: member_id.clone(),
            member_epoch: m.epoch,
            heartbeat_interval_ms: interval,
            // A share member's full request, the one naming its topics, gets the assignment too, as Kafka answers it
            // (`isFullRequest`).
            assignment: (req.member_epoch != m.epoch
                || req.member_epoch == 0
                || (share && kafka.as_ref().is_some_and(|k| k.topic_names.is_some())))
            .then(|| as_resources(&m.assigned)),
        };
        if !changed {
            return outbox.push(id, &Response::GroupHeartbeat(resp));
        }
        let record = match group_record(&req.group_id, before.as_ref(), &g, version) {
            Ok(record) => record,
            Err(code) => return outbox.push(id, &refuse(code)),
        };
        self.propose_record(replica, view.now, record, key, Some((outbox, id)), Then::Heartbeat(resp, kind));
    }

    pub(super) fn commit_offsets<R: Runtime, S: StateMachine>(
        &mut self,
        outbox: Arc<Outbox>,
        id: u32,
        req: CommitOffsetsRequest,
        view: &ClusterView<'_>,
        groups: &mut Groups<R, S>,
    ) {
        let mut resp = commit_answer(&req.resources);
        let (_, replica) = match Self::coordinator(view, groups) {
            Ok(c) => c,
            Err((code, _)) => {
                set_all(&mut resp, code);
                return outbox.push(id, &Response::CommitOffsets(resp));
            }
        };
        // A share group's members hold partitions but have no consumer offsets: refused as a Kafka commit is, or they
        // would stay under the group's key and read back as an empty classic group's once it empties.
        if is_share(replica.coordinator().groups(), &req.group_id) {
            set_all(&mut resp, ErrorCode::GROUP_NOT_FOUND);
            return outbox.push(id, &Response::CommitOffsets(resp));
        }
        let group = replica.coordinator().groups().groups.get(&req.group_id);
        if check_owner(group, &req.member_id, &req.resources, &mut resp) {
            // All or nothing: a commit that is refused in part is not written.
            return outbox.push(id, &Response::CommitOffsets(resp));
        }
        let Some(record) = offsets_record(&req.group_id, &committed(&req.resources)) else {
            set_all(&mut resp, ErrorCode::MESSAGE_TOO_LARGE);
            return outbox.push(id, &Response::CommitOffsets(resp));
        };
        let then = Then::Committed(resp, req.group_id);
        self.propose_record(replica, view.now, record, Busy::Free, Some((outbox, id)), then);
    }

    pub(super) fn offset_fetch<R: Runtime, S: StateMachine>(
        &mut self,
        outbox: Arc<Outbox>,
        id: u32,
        req: OffsetFetchRequest,
        at_least: (Option<u64>, Option<u64>),
        view: &ClusterView<'_>,
        groups: &mut Groups<R, S>,
    ) {
        let coordinator = Self::offset_read(view, groups, at_least);
        let resources = req
            .resources
            .iter()
            .map(|r| OffsetFetchResource {
                resource_id: r.resource_id,
                partitions: r
                    .partitions
                    .iter()
                    .map(|&partition| {
                        let mut out = OffsetFetchPartition {
                            partition,
                            error: ErrorCode::NONE,
                            offset: NO_OFFSET,
                            leader_term: 0,
                            metadata: None,
                        };
                        let state = match &coordinator {
                            Ok(replica) => replica.coordinator(),
                            Err((code, _)) => {
                                out.error = *code;
                                return out;
                            }
                        };
                        let key = (req.group_id.clone(), r.resource_id, partition);
                        if req.require_stable && state.offset_pending(&key) {
                            out.error = ErrorCode::UNSTABLE_OFFSET_COMMIT;
                        } else if let Some(c) = state.groups().offsets.get(&key) {
                            (out.offset, out.leader_term, out.metadata) = (c.offset, c.leader_term, c.metadata.clone());
                        }
                        out
                    })
                    .collect(),
            })
            .collect();
        outbox.push(id, &Response::OffsetFetch(OffsetFetchResponse { resources }));
    }

    /// The coordinator replica an `OffsetFetch` is answered from, with
    /// `at_least` the indexes the client saw of the coordinator group and
    /// of the metadata group. Without the first, today's coordinator check.
    /// With it, [`Clients::read_replica`]; a follower of the coordinator
    /// group also needs the metadata index applied and the metadata group
    /// current, since the access check reads the metadata group's role
    /// bindings. The coordinator leader serves as without the tag once it
    /// has applied the coordinator index, and a deposed one that has not
    /// says NOT_LEADER with no hint.
    pub(super) fn offset_read<'a, R: Runtime, S: StateMachine>(
        view: &ClusterView<'_>,
        groups: &'a mut Groups<R, S>,
        (at_least, metadata_at_least): (Option<u64>, Option<u64>),
    ) -> Result<&'a mut Replica<R, S>, (ErrorCode, Option<lotse_proto::LeaderHint>)> {
        let Some(g) = view.coordinator.filter(|_| at_least.is_some()) else {
            return Self::coordinator(view, groups).map(|(_, replica)| replica);
        };
        if let Some(replica) = groups.get(&g)
            && replica.raft_ref().role() != Role::Leader
            && let (Some(m), Some(meta)) = (metadata_at_least, view.admin.metadata)
        {
            let hint = super::hint(replica.raft_ref());
            if Self::read_replica(view, groups, meta, Some(m)).is_err() {
                return Err((ErrorCode::NOT_LEADER, hint));
            }
        }
        Self::read_replica(view, groups, g, at_least)
    }

    /// `AddOffsetsToTxn`: the offsets go into the transaction and become the group's committed offsets when it
    /// commits. A native caller's member must hold every partition ([`check_owner`]). A Kafka client's
    /// `AddOffsetsToTxn` or `TxnOffsetCommit` (`kafka`, ADR 0155) was checked against the group by Kafka's rules
    /// before ([`Clients::kafka_txn`]); a Kafka `AddOffsetsToTxn` names no offsets and is answered with an outcome
    /// alone, `NONE` once its record is written.
    #[allow(clippy::too_many_arguments)]
    pub(super) fn add_offsets_to_txn<R: Runtime, S: StateMachine>(
        &mut self,
        outbox: Arc<Outbox>,
        id: u32,
        req: AddOffsetsToTxnRequest,
        view: &ClusterView<'_>,
        groups: &mut Groups<R, S>,
        kafka: bool,
    ) {
        let mut resp = commit_answer(&req.resources);
        // With no offsets, only an outcome carries a refusal.
        let outcome = kafka && req.resources.is_empty();
        let fail = |resp: &mut CommitOffsetsResponse, error| {
            if outcome {
                Response::Outcome(lotse_proto::OutcomeResponse { error, leader_hint: None })
            } else {
                set_all(resp, error);
                Response::CommitOffsets(resp.clone())
            }
        };
        let version = kafka_version(view, groups);
        let (_, replica) = match Self::coordinator(view, groups) {
            Ok(c) => c,
            Err((code, _)) => return outbox.push(id, &fail(&mut resp, code)),
        };
        let current = replica.coordinator().get(&req.txn_id).cloned();
        let busy = self.busy.contains(&Busy::Txn(req.txn_id.clone()));
        if let Some(refusal) = super::coord::txn_refusal(current.as_ref(), busy, req.producer_id, req.producer_epoch) {
            return outbox.push(id, &fail(&mut resp, refusal.native()));
        }
        // A member that no longer holds a partition is fenced: its
        // transaction must abort, so a zombie cannot move the group's offsets.
        // A share group has no consumer offsets, in a transaction or out of one (see `commit_offsets`); a Kafka request
        // was refused before by `kafka_commit_check`.
        if is_share(replica.coordinator().groups(), &req.group_id) {
            return outbox.push(id, &fail(&mut resp, ErrorCode::GROUP_NOT_FOUND));
        }
        let group = replica.coordinator().groups().groups.get(&req.group_id);
        if !kafka && check_owner(group, &req.member_id, &req.resources, &mut resp) {
            return outbox.push(id, &Response::CommitOffsets(resp));
        }
        let m = current.expect("checked");
        let ongoing = m.phase == Phase::Ongoing;
        let mut offsets = if ongoing { m.offsets.clone() } else { BTreeMap::new() };
        for ((r, p), c) in committed(&req.resources) {
            offsets.insert((req.group_id.clone(), r, p), c);
        }
        let partitions = if ongoing { m.partitions.clone() } else { BTreeSet::new() };
        // A transaction that records its groups holds this one's offsets from now on, as Kafka's holds the group's
        // offsets partition once `AddOffsetsToTxn` or a `TxnOffsetCommit` from version 5 added it (ADR 0155).
        let mut offset_groups = super::coord::offset_groups_after(&m, kafka, version);
        if let Some(added) = &mut offset_groups {
            added.insert(req.group_id.clone());
        }
        // A new transaction, if it was not ongoing: the last decision's flag stays with that one (ADR 0155).
        let meta = TxnMeta { phase: Phase::Ongoing, partitions, offsets, same_epoch: false, offset_groups, ..m };
        // Added up over the transaction, its offsets may outgrow a batch: refused, the transaction unchanged, as a
        // commit outside one is (`offsets_record`).
        let record = match super::coord::txn_record(replica, &req.txn_id, &meta, version) {
            Ok(record) => record,
            Err(why) => return outbox.push(id, &fail(&mut resp, super::coord::unwritten(why))),
        };
        let key = Busy::Txn(req.txn_id.clone());
        let then = if outcome { Then::Verified } else { Then::Offsets(resp) };
        self.propose_record(replica, view.now, record, key, Some((outbox, id)), then);
    }

    /// Removes members past their session or rebalance timeout. Runs every
    /// round while this node coordinates.
    ///
    /// While this node cannot tell the cluster version (ADR 0164) it removes
    /// no one, since it could not write the record, and starts every clock
    /// anew: it refuses Kafka members' heartbeats meanwhile, so that it did
    /// not hear of a member says nothing of the member.
    pub(super) fn expire_members<R: Runtime, S: StateMachine>(
        &mut self,
        view: &ClusterView<'_>,
        groups: &mut Groups<R, S>,
    ) {
        let version = kafka_version(view, groups);
        let Ok((_, replica)) = Self::coordinator(view, groups) else {
            self.group_timers.seen.clear();
            self.group_timers.revoking.clear();
            return;
        };
        if version == Version::Unknown {
            self.group_timers.seen.clear();
            self.group_timers.revoking.clear();
            return;
        }
        let state: Vec<(String, GroupMeta)> =
            replica.coordinator().groups().groups.iter().map(|(id, g)| (id.clone(), g.clone())).collect();
        // A share group's members time out by its own session timeout (KIP-932), any other's by the node's.
        let sessions: BTreeMap<&str, Duration> = state
            .iter()
            .filter(|(_, g)| g.kind == GroupKind::Share)
            .map(|(gid, _)| (gid.as_str(), share_timing(view, groups, gid).0))
            .collect();
        let Ok((_, replica)) = Self::coordinator(view, groups) else { return };
        let t = &mut self.group_timers;
        let live: BTreeSet<(String, String)> =
            state.iter().flat_map(|(gid, g)| g.members.keys().map(move |m| (gid.clone(), m.clone()))).collect();
        t.seen.retain(|k, _| live.contains(k));
        t.revoking.retain(|k, _| live.contains(k));
        let mut expired: BTreeMap<String, Vec<String>> = BTreeMap::new();
        for (gid, g) in &state {
            let session = sessions.get(gid.as_str()).copied().unwrap_or(view.group_session);
            for (mid, m) in &g.members {
                let k = (gid.clone(), mid.clone());
                let seen = *t.seen.entry(k.clone()).or_insert(view.now);
                let mut gone = view.now - seen >= session;
                if m.revoking.is_empty() {
                    t.revoking.remove(&k);
                } else {
                    let since = oldest_revocation(t.revoking.entry(k).or_default(), &m.revoking, view.now);
                    let limit = Duration::from_millis(u64::from(m.rebalance_timeout_ms)).max(session);
                    gone |= view.now - since >= limit;
                }
                if gone {
                    expired.entry(gid.clone()).or_default().push(mid.clone());
                }
            }
        }
        for (gid, members) in expired {
            let key = Busy::Group(gid.clone());
            if self.busy.contains(&key) {
                continue;
            }
            let before = &state.iter().find(|(id, _)| *id == gid).expect("listed").1;
            let mut g = before.clone();
            for mid in &members {
                g.members.remove(mid);
                self.group_timers.forget(&gid, mid);
            }
            g.epoch += 1;
            g.retarget_by_assignor(partitions_of(view));
            let record = match group_record(&gid, Some(before), &g, version) {
                Ok(record) => record,
                Err(code) => {
                    tracing::warn!(group = %gid, %code, "expired group members cannot be removed: their record is not made");
                    continue;
                }
            };
            self.propose_record(replica, view.now, record, key, None, Then::Nothing);
        }
    }
}

/// Since when a member has had a revoked partition to release: the time this leader first saw the oldest of
/// `revoking` revoked, from `since`, the times it saw each one, which this brings up to date with `now`.
///
/// Each partition counts from its own revocation, because one record can release what was revoked before and revoke
/// something else, so the member never has nothing to release: a timer for the member as a whole would then count
/// from the first revocation and remove it before it had had the rebalance timeout for the latest one, and before its
/// session ran out, while it still reads its partitions.
fn oldest_revocation(since: &mut BTreeMap<Tp, Instant>, revoking: &BTreeSet<Tp>, now: Instant) -> Instant {
    since.retain(|tp, _| revoking.contains(tp));
    for tp in revoking {
        since.entry(*tp).or_insert(now);
    }
    since.values().copied().min().unwrap_or(now)
}

/// What a group's members subscribe to, for `DeleteOffsets` (ADR 0154).
enum Subscribed {
    /// These streams.
    Streams(BTreeSet<u64>),
    /// Every stream: a classic group whose subscription cannot be told.
    All,
}

impl Subscribed {
    fn contains(&self, resource_id: u64) -> bool {
        match self {
            Subscribed::Streams(s) => s.contains(&resource_id),
            Subscribed::All => true,
        }
    }
}

/// What the coordinator knows of the group under `key` for deleting it or its offsets (ADR 0154).
pub(super) enum Standing {
    /// Neither members, nor a classic record, nor committed offsets.
    Unknown,
    /// Native, KIP-848 or classic members, in the state or, during a classic group's first rebalance, only in this
    /// leader's machine.
    Members,
    /// No members, but a classic record or committed offsets, or an empty share group.
    Empty,
}

impl Clients {
    /// Whether the group under `key` exists and has members, from the coordinator's applied state and this leader's
    /// classic machines, which must be those of its term.
    pub(super) fn standing(&self, state: &GroupsState, key: &str) -> Standing {
        let native = state.groups.get(key).is_some_and(|g| !g.members.is_empty());
        let classic = state.classic.get(key).is_some_and(|g| !g.members.is_empty()) || self.classic.has_members(key);
        if native || classic {
            return Standing::Members;
        }
        let committed = state.offsets.range((key.to_string(), 0, 0)..).next().is_some_and(|((g, _, _), _)| g == key);
        if state.groups.contains_key(key) || state.classic.contains_key(key) || committed {
            Standing::Empty
        } else {
            Standing::Unknown
        }
    }

    /// Whether a change to the group under `key` is on its way or waits: a native change, a classic record, a
    /// deletion.
    pub(super) fn group_busy(&self, key: &str) -> bool {
        self.busy.contains(&Busy::Group(key.to_string())) || self.classic.queued(key)
    }

    /// `DeleteGroups` (ADR 0154), on the coordinator's leader: each group without members is deleted with its
    /// committed offsets and share states by one record (`group_delete_record`, from cluster version 0.5), whatever its kind; a group
    /// with members is `GROUP_NOT_EMPTY`, one with neither members nor a classic record nor offsets
    /// `GROUP_NOT_FOUND`, one with a change on its way `CONCURRENT_GROUP_CHANGE`. The records are proposed in the
    /// request's order and the answer goes out once the last is written, which commits after the others.
    ///
    /// A deletion makes the group busy until it is written, so no member joins, no classic record is written and no
    /// native change is computed from the group as it was before. The group's classic machine goes with the
    /// proposal: a classic member that joins later starts a new group, as in Kafka.
    ///
    /// Each group deleted is a change in the audit log, with the kind it was of.
    pub(super) fn delete_groups<R: Runtime, S: StateMachine>(
        &mut self,
        outbox: Arc<Outbox>,
        id: u32,
        req: DeleteGroupsRequest,
        view: &ClusterView<'_>,
        groups: &mut Groups<R, S>,
    ) {
        let bare = |key: &str| super::ids::split(key).1.to_string();
        let mut resp = DeleteGroupsResponse {
            results: req
                .group_ids
                .iter()
                .map(|key| DeleteGroupResult { group_id: bare(key), error: ErrorCode::NONE })
                .collect(),
        };
        let refuse_all = |mut resp: DeleteGroupsResponse, error| {
            resp.results.iter_mut().for_each(|g| g.error = error);
            outbox.push(id, &Response::DeleteGroups(resp));
        };
        let version = kafka_version(view, groups);
        if let Err((code, _)) = Self::coordinator(view, groups) {
            return refuse_all(resp, code);
        }
        // The classic machines of this term, which hold a classic group's members during its first rebalance.
        if self.classic_ready(view, groups).is_err() {
            return refuse_all(resp, ErrorCode::COORDINATOR_NOT_AVAILABLE);
        }
        if let Some(code) = version.refusal(ErrorCode::UNSUPPORTED_VERSION, ErrorCode::COORDINATOR_NOT_AVAILABLE) {
            return refuse_all(resp, code);
        }
        let (_, replica) = Self::coordinator(view, groups).expect("checked above");
        let by = (self.acting.clone(), outbox.peer.clone());
        let mut doomed: Vec<(usize, String)> = Vec::new();
        for (i, key) in req.group_ids.iter().enumerate() {
            let error = if doomed.iter().any(|(_, k)| k == key) {
                // Named twice: gone with its first mention, as Kafka answers.
                ErrorCode::GROUP_NOT_FOUND
            } else if self.group_busy(key) || self.share_busy(key) {
                // A share write in flight is answered by the state it leaves, which the deletion must not take away
                // before.
                ErrorCode::CONCURRENT_GROUP_CHANGE
            } else {
                match self.standing(replica.coordinator().groups(), key) {
                    Standing::Members => ErrorCode::GROUP_NOT_EMPTY,
                    Standing::Unknown => ErrorCode::GROUP_NOT_FOUND,
                    Standing::Empty => {
                        doomed.push((i, key.clone()));
                        continue;
                    }
                }
            };
            resp.results[i].error = error;
        }
        // Every record is made before any is proposed: the builder writes nothing before cluster version 0.5, which
        // refuses the request as a whole.
        let mut records = Vec::with_capacity(doomed.len());
        for (_, key) in doomed {
            match group_delete_record(&key, version.in_force()) {
                Some(record) => {
                    // As Kafka names a group's type; one with committed offsets alone is a classic one there.
                    let kind = match replica.coordinator().groups().groups.get(&key).map(|g| g.kind) {
                        Some(GroupKind::Share) => "share",
                        Some(GroupKind::Native | GroupKind::Kafka) => "consumer",
                        None => "classic",
                    };
                    let was = (serde_json::json!({ "kind": kind }).to_string(), String::new());
                    let event = Self::group_event((&by.0, &by.1), view, "DeleteGroups", &key, was);
                    records.push((key, record, event));
                }
                None => return refuse_all(resp, ErrorCode::UNSUPPORTED_VERSION),
            }
        }
        let Some((last, last_record, event)) = records.pop() else {
            return outbox.push(id, &Response::DeleteGroups(resp));
        };
        for (key, record, event) in records {
            self.propose_delete(replica, view.now, &key, record, None, Then::Changed(event));
        }
        let then = Then::DeleteGroups(resp, event);
        self.propose_delete(replica, view.now, &last, last_record, Some((outbox, id)), then);
    }

    /// Proposes `record`, which deletes the group under `key`; once proposed the group is busy and its classic
    /// machine forgotten.
    fn propose_delete<R: Runtime, S: StateMachine>(
        &mut self,
        replica: &mut Replica<R, S>,
        now: Instant,
        key: &str,
        record: bytes::Bytes,
        reply: Option<(Arc<Outbox>, u32)>,
        then: Then,
    ) {
        let busy = Busy::Group(key.to_string());
        self.propose_record(replica, now, record, busy.clone(), reply, then);
        if self.busy.contains(&busy) {
            self.classic.forget(key);
        }
    }

    /// `DeleteOffsets` (ADR 0154), on the coordinator's leader: the group's committed offsets of the partitions
    /// named go, by one record (from cluster version 0.5), except those of streams a member subscribes to,
    /// `GROUP_SUBSCRIBED_TO_TOPIC`; a group of neither members nor a classic record nor offsets is
    /// `GROUP_NOT_FOUND`, and a classic group with members whose subscriptions are not the consumer protocol's
    /// `GROUP_NOT_EMPTY`, as Kafka's coordinator answers. The group is busy until the record is written, so no member
    /// subscribes to a stream between the check and the deletion.
    pub(super) fn delete_offsets<R: Runtime, S: StateMachine>(
        &mut self,
        outbox: Arc<Outbox>,
        id: u32,
        req: DeleteOffsetsRequest,
        view: &ClusterView<'_>,
        groups: &mut Groups<R, S>,
    ) {
        let mut resp = DeleteOffsetsResponse {
            error: ErrorCode::NONE,
            resources: req
                .resources
                .iter()
                .map(|r| TxnResourceResult {
                    resource_id: r.resource_id,
                    partitions: r
                        .partitions
                        .iter()
                        .map(|&partition| TxnPartitionResult { partition, error: ErrorCode::NONE })
                        .collect(),
                })
                .collect(),
        };
        let refuse = |mut resp: DeleteOffsetsResponse, error| {
            resp.error = error;
            outbox.push(id, &Response::DeleteOffsets(resp));
        };
        let version = kafka_version(view, groups);
        if let Err((code, _)) = Self::coordinator(view, groups) {
            return refuse(resp, code);
        }
        if self.classic_ready(view, groups).is_err() {
            return refuse(resp, ErrorCode::COORDINATOR_NOT_AVAILABLE);
        }
        if let Some(code) = version.refusal(ErrorCode::UNSUPPORTED_VERSION, ErrorCode::COORDINATOR_NOT_AVAILABLE) {
            return refuse(resp, code);
        }
        let key = req.group_id.clone();
        if self.group_busy(&key) {
            return refuse(resp, ErrorCode::CONCURRENT_GROUP_CHANGE);
        }
        let (_, replica) = Self::coordinator(view, groups).expect("checked above");
        let state = replica.coordinator().groups();
        // A share group has no consumer offsets to delete (`ShareGroup.validateOffsetDelete`).
        if is_share(state, &key) {
            return refuse(resp, ErrorCode::GROUP_NOT_FOUND);
        }
        let subscribed = match self.standing(state, &key) {
            Standing::Unknown => return refuse(resp, ErrorCode::GROUP_NOT_FOUND),
            Standing::Empty => Subscribed::Streams(BTreeSet::new()),
            Standing::Members => match self.subscribed_streams(state, &key, view) {
                Some(s) => s,
                None => return refuse(resp, ErrorCode::GROUP_NOT_EMPTY),
            },
        };
        let mut tps = Vec::new();
        for r in &mut resp.resources {
            for p in &mut r.partitions {
                if subscribed.contains(r.resource_id) {
                    p.error = ErrorCode::GROUP_SUBSCRIBED_TO_TOPIC;
                } else {
                    tps.push((r.resource_id, p.partition));
                }
            }
        }
        if tps.is_empty() {
            return outbox.push(id, &Response::DeleteOffsets(resp));
        }
        let record = match offsets_delete_record(&key, &tps, version.in_force()) {
            Ok(record) => record,
            Err(why) => return refuse(resp, unwritten(why)),
        };
        self.propose_record(replica, view.now, record, Busy::Group(key), Some((outbox, id)), Then::DeleteOffsets(resp));
    }

    /// What the members of the group under `key` subscribe to: a native or KIP-848 member's streams as the group
    /// holds them; a classic member's the topics of its consumer protocol subscription for the protocol the group
    /// chose, in the group's tenant. Where a classic group's subscription cannot be told (no protocol chosen yet, a
    /// member's metadata that is no subscription, a joining member without the chosen protocol), every stream counts
    /// as subscribed, as Kafka's `ClassicGroup.isSubscribedToTopic` falls back to the group using the consumer
    /// protocol: offsets the members may be reading are kept. `None` for a classic group with members whose protocol
    /// type is not `consumer`, whose subscriptions Kafka does not read.
    fn subscribed_streams(&self, state: &GroupsState, key: &str, view: &ClusterView<'_>) -> Option<Subscribed> {
        if let Some(g) = state.groups.get(key) {
            return Some(Subscribed::Streams(g.members.values().flat_map(|m| m.subscribed.iter().copied()).collect()));
        }
        let classic = self.classic.current(key).map(|(_, g)| g).or_else(|| state.classic.get(key))?;
        if classic.protocol_type != "consumer" {
            return None;
        }
        let Some(protocol) = &classic.protocol else { return Some(Subscribed::All) };
        let mut topics = BTreeSet::new();
        for m in classic.members.values() {
            let metadata = m.protocols.iter().find(|(name, _)| name == protocol).map(|(_, b)| b.clone());
            match metadata.map(|b| lotse_kafka::consumer::subscribed_topics(&b)) {
                Some(Ok(t)) => topics.extend(t),
                _ => return Some(Subscribed::All),
            }
        }
        let tenant = super::ids::split(key).0;
        Some(Subscribed::Streams(
            view.streams
                .iter()
                .filter(|s| {
                    view.access.resources.get(&s.resource_id).is_some_and(|(n, t)| t == tenant && topics.contains(n))
                })
                .map(|s| s.resource_id)
                .collect(),
        ))
    }
}

impl GroupTimers {
    fn forget(&mut self, group: &str, member: &str) {
        let k = (group.to_string(), member.to_string());
        self.seen.remove(&k);
        self.revoking.remove(&k);
    }
}

fn refuse_resp(req: &GroupHeartbeatRequest, interval: u32) -> GroupHeartbeatResponse {
    GroupHeartbeatResponse {
        throttle_ms: 0,
        error: ErrorCode::NONE,
        member_id: req.member_id.clone(),
        member_epoch: req.member_epoch,
        heartbeat_interval_ms: interval,
        assignment: None,
    }
}

#[cfg(test)]
mod tests;
