//! Kafka's classic group protocol on the coordinator (ADR 0154): `JoinGroup`, `SyncGroup`, `Heartbeat` and
//! `LeaveGroup`, each group run by its state machine ([`ClassicGroup`]) on the leader of the coordinator group.
//!
//! The leader loads every group its coordinator state holds once it has applied an entry of its term (the first
//! request or round that finds it so), every member's session starting then. Joins and syncs wait inside the
//! machines; time acts only through [`ClassicGroup::tick`], driven from the node's round with the runtime's clock.
//! A machine's [`Completion::Persist`] becomes a `ClassicGroup` record, and while it is on its way the group is
//! busy (`Busy::Group`, as a native change makes it), so a native heartbeat for the same key waits, and a newer
//! record the machine asks for meanwhile waits too, replacing an older one that waits: each record is the whole
//! group, so the newest says all, and its own sequence number releases what the older ones held. Once a record is
//! applied, the machine hears of it ([`ClassicGroup::persisted`]) and gives out what it held. A record proposed in
//! this term is applied or this node stops leading: Raft's check-quorum ends a leadership that cannot commit, so
//! a record is never given up on for taking long.
//!
//! When this node stops leading the coordinator group, or leads it in a new term, everything of the old term goes:
//! every waiting request is answered `NOT_COORDINATOR`, so the client finds the new coordinator and joins again,
//! and records still on their way are forgotten. Only that drops anything: a leader that is handing over (a leader
//! transfer) still leads in its term and refuses proposals meanwhile, and a record it refuses waits and is proposed
//! again, while the group, its members and its records already on their way stay as they are. A node leads again only in a later term, and loads once it has applied an
//! entry of that term, so the state it loads holds every record of the old term that was written; it numbers each
//! group's records afresh, and a record of an earlier load never reaches a group loaded later.
//!
//! A group is native, classic or KIP-848 at a time: a classic join for a group that has members of another kind is
//! refused with `INCONSISTENT_GROUP_PROTOCOL`, as is a native heartbeat for a group with classic members (in the
//! state or only in a machine, during its first rebalance) or KIP-848 ones ([`Clients::group_heartbeat`]).

use std::collections::BTreeMap;
use std::sync::Arc;

use bytes::Bytes;
use lotse_kafka::frame::{self, KafkaResponse, RequestHeader};
use lotse_kafka::messages::join_group_response::JoinGroupResponseMember;
use lotse_kafka::messages::leave_group_response::MemberResponse;
use lotse_kafka::messages::{
    HeartbeatRequest, HeartbeatResponse, JoinGroupRequest, JoinGroupResponse, LeaveGroupRequest, LeaveGroupResponse,
    SyncGroupRequest, SyncGroupResponse,
};
use lotse_raft::Role;
use lotse_rt::Runtime;

use super::{Reply, code};
use crate::classic::group::{ClassicGroup, ClassicState, Completion, JoinArgs};
use crate::classic::{ClassicStable, classic_fits, classic_record};
use crate::client::coord::Busy;
use crate::client::{Clients, ClusterView, Outbox, ids};
use crate::groups::Unwritten;
use crate::replica::{ProposeError, Proposed, Replica, StateMachine};
use crate::throttle::millis;
use crate::wire::GroupId;

type Groups<R, S> = BTreeMap<GroupId, Replica<R, S>>;

/// Kafka's error numbers only these requests answer with.
const NOT_COORDINATOR: i16 = 16;
const INCONSISTENT_GROUP_PROTOCOL: i16 = 23;

/// A request waiting in a classic group: the connection it came on and its header, which says how to write the
/// answer.
#[derive(Clone)]
pub(crate) struct Waiter {
    outbox: Arc<Outbox>,
    header: RequestHeader,
}

impl Waiter {
    fn answer(&self, response: KafkaResponse) {
        let frame = frame::encode_response(&self.header, &response);
        self.outbox.kafka_fulfil(self.header.correlation_id as u32, Reply::Frame(frame));
    }

    /// The request refused with Kafka's `code` before the group saw it.
    fn refuse(&self, code: i16) {
        self.answer(refusal(&self.header, code));
    }
}

/// Kafka's answer to a classic group request refused with `code` as a whole, as its `getErrorResponse` writes it.
pub(super) fn refusal(header: &RequestHeader, code: i16) -> KafkaResponse {
    match header.api_key {
        JoinGroupRequest::API_KEY => KafkaResponse::JoinGroup(join_response(
            header.api_version,
            code,
            -1,
            None,
            None,
            None,
            String::new(),
            Vec::new(),
            false,
        )),
        SyncGroupRequest::API_KEY => {
            KafkaResponse::SyncGroup(sync_response(header.api_version, code, None, None, Bytes::new()))
        }
        HeartbeatRequest::API_KEY => {
            KafkaResponse::Heartbeat(HeartbeatResponse { error_code: code, ..Default::default() })
        }
        LeaveGroupRequest::API_KEY => {
            KafkaResponse::LeaveGroup(LeaveGroupResponse { error_code: code, ..Default::default() })
        }
        key => unreachable!("API key {key} is no classic group request"),
    }
}

/// A `JoinGroup` answer at `version`: before version 7 the protocol name cannot be null and is written empty, from
/// it an empty one is written null, as Kafka's `JoinGroupResponse` does.
#[expect(clippy::too_many_arguments, reason = "one per field of the answer")]
fn join_response(
    version: i16,
    error_code: i16,
    generation_id: i32,
    protocol_type: Option<String>,
    protocol_name: Option<String>,
    leader: Option<String>,
    member_id: String,
    members: Vec<(String, Option<String>, Bytes)>,
    skip_assignment: bool,
) -> JoinGroupResponse {
    let protocol_name = match protocol_name.filter(|p| !p.is_empty()) {
        None if version < 7 => Some(String::new()),
        p => p,
    };
    JoinGroupResponse {
        throttle_time_ms: 0,
        error_code,
        generation_id,
        protocol_type: protocol_type.filter(|_| version >= 7),
        protocol_name,
        leader: leader.unwrap_or_default(),
        skip_assignment: skip_assignment && version >= 9,
        member_id,
        members: members
            .into_iter()
            .map(|(member_id, instance_id, metadata)| JoinGroupResponseMember {
                member_id,
                group_instance_id: instance_id.filter(|_| version >= 5),
                metadata,
                ..Default::default()
            })
            .collect(),
        ..Default::default()
    }
}

/// A `SyncGroup` answer at `version`: the protocol's type and name from version 5.
fn sync_response(
    version: i16,
    error_code: i16,
    protocol_type: Option<String>,
    protocol_name: Option<String>,
    assignment: Bytes,
) -> SyncGroupResponse {
    SyncGroupResponse {
        throttle_time_ms: 0,
        error_code,
        protocol_type: protocol_type.filter(|_| version >= 5),
        protocol_name: protocol_name.filter(|_| version >= 5),
        assignment,
        ..Default::default()
    }
}

/// A classic group request, checked against the principal's roles and ready for the coordinator.
pub(crate) struct ClassicRequest {
    pub(super) header: RequestHeader,
    /// The coordinator's key for the group (ADR 0062).
    pub(super) key: String,
    pub(super) call: ClassicCall,
}

/// What a classic group request asks.
pub(crate) enum ClassicCall {
    Join(JoinGroupRequest),
    Sync(SyncGroupRequest),
    Heartbeat(HeartbeatRequest),
    Leave(LeaveGroupRequest),
}

/// A group's record on its way: where it is in the log, and the generation and sequence number its
/// [`Completion::Persist`] named.
struct Write {
    last: u64,
    generation: i32,
    seq: u64,
}

/// The classic groups this node runs while it leads the coordinator group.
#[derive(Default)]
pub(crate) struct ClassicGroups {
    /// The coordinator term the groups were loaded in; `None` while this node does not coordinate.
    term: Option<u64>,
    groups: BTreeMap<String, ClassicGroup<Waiter>>,
    /// The record on its way, per group: at most one.
    writes: BTreeMap<String, Write>,
    /// The newest record a group asked for while it was busy, with its sequence number.
    queued: BTreeMap<String, (ClassicStable, u64)>,
}

impl ClassicGroups {
    /// Whether the group under `key` has members in a machine here, also during its first rebalance, before
    /// anything of it is written.
    pub(crate) fn has_members(&self, key: &str) -> bool {
        self.groups.get(key).is_some_and(|g| !g.stable.members.is_empty())
    }

    /// Kafka's check of an `OffsetCommit` for the classic group under `key` ([`ClassicGroup::commit_check`]);
    /// `None` when this node runs no classic group under it. Asked only once [`Clients::classic_ready`] holds, so
    /// the groups are those of this term.
    pub(crate) fn commit_check(
        &mut self,
        key: &str,
        now: u64,
        member_id: &str,
        instance_id: Option<&str>,
        generation: i32,
    ) -> Option<Result<(), i16>> {
        Some(self.groups.get_mut(key)?.commit_check(now, member_id, instance_id, generation))
    }
}

impl Clients {
    /// Serves a classic group request on the coordinator's leader; any other node answers `NOT_COORDINATOR`.
    pub(super) fn classic<R: Runtime, S: StateMachine>(
        &mut self,
        outbox: Arc<Outbox>,
        req: ClassicRequest,
        view: &ClusterView<'_>,
        groups: &mut Groups<R, S>,
    ) {
        let ClassicRequest { header, key, call } = req;
        let version = header.api_version;
        let waiter = Waiter { outbox, header };
        if let Err(code) = self.classic_ready(view, groups) {
            // A heartbeat to a coordinator still loading its groups is answered NONE, as Kafka's
            // `GroupCoordinatorService.heartbeat` does ("blindly respond"): the member keeps its place until it can
            // be told otherwise.
            let loading = code == code::COORDINATOR_LOAD_IN_PROGRESS;
            let code = if loading && matches!(call, ClassicCall::Heartbeat(_)) { code::NONE } else { code };
            return waiter.refuse(code);
        }
        let now = millis(view.now);
        let out = match call {
            ClassicCall::Join(r) => {
                let replica = &groups[&view.coordinator.expect("ready")];
                // A group of another kind with members keeps them (ADR 0154).
                if replica.coordinator().groups().groups.get(&key).is_some_and(|g| !g.members.is_empty()) {
                    return waiter.refuse(INCONSISTENT_GROUP_PROTOCOL);
                }
                // A native change on its way may give the group its first native member: ask again once it is
                // written.
                if self.busy.contains(&Busy::Group(key.clone())) && !self.classic.writes.contains_key(&key) {
                    return waiter.refuse(code::COORDINATOR_LOAD_IN_PROGRESS);
                }
                let client_id = waiter.header.client_id.clone().unwrap_or_default();
                let fresh = self.classic_member_id(r.group_instance_id.as_deref().unwrap_or(&client_id));
                let session_timeout_ms = u32::try_from(r.session_timeout_ms).unwrap_or(0);
                // Version 0 has no rebalance timeout: the session timeout stands in, as in Kafka.
                let rebalance_timeout_ms =
                    if version == 0 { session_timeout_ms } else { u32::try_from(r.rebalance_timeout_ms).unwrap_or(0) };
                let args = JoinArgs {
                    member_id: r.member_id,
                    instance_id: r.group_instance_id,
                    protocol_type: r.protocol_type,
                    protocols: r.protocols.into_iter().map(|p| (p.name, p.metadata)).collect(),
                    session_timeout_ms,
                    rebalance_timeout_ms,
                    client_id,
                    client_host: client_host(&waiter.outbox.peer),
                    require_known_member_id: version >= 4,
                    supports_skip_assignment: version >= 9,
                };
                // A member whose metadata would make the group's record too long for a batch is refused before the
                // group takes it, as Kafka's `storeGroup` answers a record too large, so the others go on.
                let current = self.classic.groups.get(&key).map(|g| &g.stable);
                if !join_fits(&key, current, &args, &fresh) {
                    return waiter.refuse(code::UNKNOWN_SERVER_ERROR);
                }
                let group = self.classic.groups.entry(key.clone()).or_insert_with(|| {
                    ClassicGroup::loaded(ClassicStable { generation: 0, ..ClassicStable::default() }, now)
                });
                group.join(now, args, waiter, || fresh)
            }
            ClassicCall::Sync(r) => match self.classic.groups.get_mut(&key) {
                None => return waiter.refuse(code::UNKNOWN_MEMBER_ID),
                Some(g) => {
                    let assignments: Vec<(String, bytes::Bytes)> =
                        r.assignments.into_iter().map(|a| (a.member_id, a.assignment)).collect();
                    // The leader's assignments that would make the record too long are refused, and the generation
                    // stays as it was: its members wait for a sync that fits, or for their sync timeout.
                    let persists = g.state == ClassicState::CompletingRebalance
                        && r.generation_id == g.stable.generation
                        && g.stable.leader.as_deref() == Some(r.member_id.as_str());
                    if persists && !sync_fits(&key, &g.stable, &assignments) {
                        return waiter.refuse(code::UNKNOWN_SERVER_ERROR);
                    }
                    let (protocol_type, protocol) = (r.protocol_type.as_deref(), r.protocol_name.as_deref());
                    let instance_id = r.group_instance_id.as_deref();
                    g.sync(
                        now,
                        &r.member_id,
                        instance_id,
                        r.generation_id,
                        protocol_type,
                        protocol,
                        assignments,
                        waiter,
                    )
                }
            },
            ClassicCall::Heartbeat(r) => {
                let error = match self.classic.groups.get_mut(&key) {
                    None => code::UNKNOWN_MEMBER_ID,
                    Some(g) => g.heartbeat(now, &r.member_id, r.group_instance_id.as_deref(), r.generation_id),
                };
                return waiter
                    .answer(KafkaResponse::Heartbeat(HeartbeatResponse { error_code: error, ..Default::default() }));
            }
            ClassicCall::Leave(r) => {
                let members: Vec<(String, Option<String>)> = if version >= 3 {
                    r.members.into_iter().map(|m| (m.member_id, m.group_instance_id)).collect()
                } else {
                    vec![(r.member_id, None)]
                };
                let (codes, out) = match self.classic.groups.get_mut(&key) {
                    None => (vec![code::UNKNOWN_MEMBER_ID; members.len()], Vec::new()),
                    Some(g) => g.leave(now, members.clone()),
                };
                // Before version 3 the one member's code is the answer's own; from it each member has its own.
                let response = if version >= 3 {
                    let members = members
                        .into_iter()
                        .zip(codes)
                        .map(|((member_id, group_instance_id), error_code)| MemberResponse {
                            member_id,
                            group_instance_id,
                            error_code,
                            ..Default::default()
                        })
                        .collect();
                    LeaveGroupResponse { error_code: code::NONE, members, ..Default::default() }
                } else {
                    LeaveGroupResponse { error_code: codes[0], ..Default::default() }
                };
                waiter.answer(KafkaResponse::LeaveGroup(response));
                out
            }
        };
        self.classic_completions(&key, out, view, groups);
        self.classic_tidy(&key, groups, view);
    }

    /// Runs every round: gives out what applied records held, writes records that waited for their group, and lets
    /// time act on every group.
    pub(crate) fn classic_round<R: Runtime, S: StateMachine>(
        &mut self,
        view: &ClusterView<'_>,
        groups: &mut Groups<R, S>,
    ) {
        if self.classic_ready(view, groups).is_err() {
            return;
        }
        let now = millis(view.now);
        let applied = groups[&view.coordinator.expect("ready")].applied();
        // Proposed in this term, which still runs: the entry at `last` is the record, as a leader never replaces
        // its own entries.
        let written: Vec<String> =
            self.classic.writes.iter().filter(|(_, w)| applied >= w.last).map(|(k, _)| k.clone()).collect();
        for key in written {
            let w = self.classic.writes.remove(&key).expect("listed");
            self.busy.remove(&Busy::Group(key.clone()));
            let out = match self.classic.groups.get_mut(&key) {
                Some(g) => g.persisted(now, w.generation, w.seq),
                None => Vec::new(),
            };
            self.classic_completions(&key, out, view, groups);
        }
        let free: Vec<String> =
            self.classic.queued.keys().filter(|k| !self.busy.contains(&Busy::Group(k.to_string()))).cloned().collect();
        for key in free {
            let (record, seq) = self.classic.queued.remove(&key).expect("listed");
            self.classic_persist(&key, record, seq, view, groups);
        }
        // A tenant incarnation that is gone takes its groups along (ADR 0069): they are not written again.
        let doomed: Vec<String> = self
            .classic
            .groups
            .keys()
            .filter(|k| ids::doomed(k, view.access) && !self.classic.writes.contains_key(*k))
            .cloned()
            .collect();
        for key in doomed {
            self.classic_reset(&key, code::UNKNOWN_MEMBER_ID, false, view, groups);
        }
        let due: Vec<String> = self
            .classic
            .groups
            .iter()
            .filter(|(_, g)| g.next_deadline().is_some_and(|at| at <= now))
            .map(|(k, _)| k.clone())
            .collect();
        for key in due {
            let out = self.classic.groups.get_mut(&key).map(|g| g.tick(now)).unwrap_or_default();
            self.classic_completions(&key, out, view, groups);
            self.classic_tidy(&key, groups, view);
        }
    }

    /// Whether this node runs the classic groups now: it leads the coordinator group and has applied an entry of
    /// its term, the groups loaded for that term. Otherwise Kafka's code for a request: `NOT_COORDINATOR` on a
    /// node that does not lead, `COORDINATOR_LOAD_IN_PROGRESS` on a leader still applying; and whatever ran in an
    /// earlier term is answered and dropped.
    pub(super) fn classic_ready<R: Runtime, S: StateMachine>(
        &mut self,
        view: &ClusterView<'_>,
        groups: &Groups<R, S>,
    ) -> Result<(), i16> {
        let replica = view.coordinator.and_then(|g| groups.get(&g));
        let raft = replica.map(|r| r.raft_ref());
        let refusal = match (replica, raft) {
            (Some(r), Some(raft)) if raft.role() == Role::Leader => {
                if raft.log().term_at(r.applied()) == Some(raft.term()) {
                    None
                } else {
                    Some(code::COORDINATOR_LOAD_IN_PROGRESS)
                }
            }
            _ => Some(NOT_COORDINATOR),
        };
        if let Some(code) = refusal {
            self.classic_drop_all();
            return Err(code);
        }
        let (replica, term) = (replica.expect("leads"), raft.expect("leads").term());
        if self.classic.term != Some(term) {
            self.classic_drop_all();
            let now = millis(view.now);
            for (key, stable) in &replica.coordinator().groups().classic {
                self.classic.groups.insert(key.clone(), ClassicGroup::loaded(stable.clone(), now));
            }
            self.classic.term = Some(term);
        }
        Ok(())
    }

    /// Answers every waiting request `NOT_COORDINATOR` and forgets the groups and their records on the way.
    fn classic_drop_all(&mut self) {
        let c = std::mem::take(&mut self.classic);
        for key in c.writes.keys() {
            self.busy.remove(&Busy::Group(key.clone()));
        }
        for (_, g) in c.groups {
            for w in g.into_waiters() {
                w.refuse(NOT_COORDINATOR);
            }
        }
    }

    /// Takes a machine's completions: answers go out, records are written.
    fn classic_completions<R: Runtime, S: StateMachine>(
        &mut self,
        key: &str,
        out: Vec<Completion<Waiter>>,
        view: &ClusterView<'_>,
        groups: &mut Groups<R, S>,
    ) {
        for c in out {
            match c {
                Completion::Join {
                    waiter,
                    error,
                    generation,
                    protocol,
                    leader,
                    member_id,
                    members,
                    skip_assignment,
                } => {
                    let protocol_type = (error == code::NONE)
                        .then(|| self.classic.groups.get(key).map(|g| g.stable.protocol_type.clone()))
                        .flatten();
                    let v = waiter.header.api_version;
                    let r = join_response(
                        v,
                        error,
                        generation,
                        protocol_type,
                        protocol,
                        leader,
                        member_id,
                        members,
                        skip_assignment,
                    );
                    waiter.answer(KafkaResponse::JoinGroup(r));
                }
                Completion::Sync { waiter, error, protocol, assignment } => {
                    let protocol_type = (error == code::NONE)
                        .then(|| self.classic.groups.get(key).map(|g| g.stable.protocol_type.clone()))
                        .flatten();
                    let r = sync_response(waiter.header.api_version, error, protocol_type, protocol, assignment);
                    waiter.answer(KafkaResponse::SyncGroup(r));
                }
                Completion::Persist { record, seq } => self.classic_persist(key, record, seq, view, groups),
            }
        }
    }

    /// Writes `record`, the group's record `seq`; while the group is busy it waits, replacing an older one that
    /// waits.
    fn classic_persist<R: Runtime, S: StateMachine>(
        &mut self,
        key: &str,
        record: ClassicStable,
        seq: u64,
        view: &ClusterView<'_>,
        groups: &mut Groups<R, S>,
    ) {
        // Behind a record on its way, or one waiting for it: a record never overtakes an older one of its group.
        if self.busy.contains(&Busy::Group(key.to_string())) || self.classic.queued.contains_key(key) {
            self.classic.queued.insert(key.to_string(), (record, seq));
            return;
        }
        let generation = record.generation;
        let bytes = match classic_record(key, &record, super::super::groups::writes_kafka(view, groups)) {
            Ok(bytes) => bytes,
            // Classic groups are refused before 0.5; a group loaded since cannot see the version fall.
            Err(Unwritten::BeforeKafka) => {
                return self.classic_reset(key, code::UNSUPPORTED_VERSION, true, view, groups);
            }
            // Joins and the leader's sync are checked before the group takes them, so this is not expected; should
            // it come, the group goes back to its record and every waiting member is told, as for a write that
            // fails, rather than the node stopping.
            Err(Unwritten::TooLarge) => {
                tracing::warn!(group = %key, "a classic group record would be longer than a batch");
                return self.classic_reset(key, code::UNKNOWN_SERVER_ERROR, true, view, groups);
            }
        };
        let replica = groups.get_mut(&view.coordinator.expect("ready")).expect("ready");
        match replica.propose_internal(bytes) {
            Ok(Proposed { last, term: Some(_), .. }) => {
                self.busy.insert(Busy::Group(key.to_string()));
                self.classic.writes.insert(key.to_string(), Write { last, generation, seq });
            }
            Ok(_) => unreachable!("a classic group record is never a duplicate"),
            // A leader handing over refuses proposals in its term (a leader transfer); the record waits and is
            // proposed again next round. A leadership that is really lost is dropped by `classic_ready`; dropping
            // here would free the group's busy key while this term's records of it may still commit.
            Err(ProposeError::NotLeader(_)) => {
                self.classic.queued.insert(key.to_string(), (record, seq));
            }
            // Not written, nor ever will be (too long for a batch): the group goes back to its record, as Kafka
            // reverts a group whose write failed.
            Err(e) => {
                tracing::warn!(group = %key, error = %e, "a classic group record could not be proposed");
                self.classic_reset(key, code::UNKNOWN_SERVER_ERROR, true, view, groups);
            }
        }
    }

    /// Drops the group under `key`, answering its waiting requests with `code`, and, when `reload`, loads it again
    /// from the applied state. Called only while no record of the group is on its way, so the group's records are
    /// numbered afresh without meeting an older one.
    fn classic_reset<R: Runtime, S: StateMachine>(
        &mut self,
        key: &str,
        code: i16,
        reload: bool,
        view: &ClusterView<'_>,
        groups: &Groups<R, S>,
    ) {
        self.classic.queued.remove(key);
        if let Some(g) = self.classic.groups.remove(key) {
            for w in g.into_waiters() {
                w.refuse(code);
            }
        }
        let applied =
            view.coordinator.and_then(|g| groups.get(&g)).and_then(|r| r.coordinator().groups().classic.get(key));
        if reload && let Some(stable) = applied {
            self.classic.groups.insert(key.to_string(), ClassicGroup::loaded(stable.clone(), millis(view.now)));
        }
    }

    /// Forgets a group that holds nothing its record does not, and that has no record: one a refused join made.
    fn classic_tidy<R: Runtime, S: StateMachine>(&mut self, key: &str, groups: &Groups<R, S>, view: &ClusterView<'_>) {
        let recorded = view
            .coordinator
            .and_then(|g| groups.get(&g))
            .is_some_and(|r| r.coordinator().groups().classic.contains_key(key));
        let idle = self.classic.groups.get(key).is_some_and(|g| g.idle());
        if idle && !recorded && !self.classic.writes.contains_key(key) && !self.classic.queued.contains_key(key) {
            self.classic.groups.remove(key);
        }
    }

    /// A new member id: Kafka's form, the client id (or the instance id of a static member), a dash and a random
    /// UUID.
    fn classic_member_id(&mut self, prefix: &str) -> String {
        let (a, b) = (self.consumer_id(), self.consumer_id());
        format!(
            "{prefix}-{:08x}-{:04x}-{:04x}-{:04x}-{:012x}",
            a >> 32,
            (a >> 16) & 0xffff,
            a & 0xffff,
            b >> 48,
            b & 0xffff_ffff_ffff
        )
    }
}

/// Whether group `key`, now at `current` (none yet: a new group), still fits one record once the member `args`
/// asks for joins: under its member id, or the id it would be given, `fresh`, in place of a static member of its
/// instance id. Its assignment is kept as it stands; the leader's sync is checked for the next.
fn join_fits(key: &str, current: Option<&ClassicStable>, args: &JoinArgs, fresh: &str) -> bool {
    let mut g = current.cloned().unwrap_or_default();
    let id = if args.member_id.is_empty() {
        if let Some(i) = &args.instance_id {
            g.members.retain(|_, m| m.instance_id.as_ref() != Some(i));
        }
        fresh.to_string()
    } else {
        args.member_id.clone()
    };
    let m = g.members.entry(id).or_default();
    m.protocols.clone_from(&args.protocols);
    m.instance_id.clone_from(&args.instance_id);
    m.client_id.clone_from(&args.client_id);
    m.client_host.clone_from(&args.client_host);
    classic_fits(key, &g)
}

/// Whether group `key` at `stable` fits one record with the leader's `assignments`, set as the group sets them:
/// every member's own, empty when the leader names none.
fn sync_fits(key: &str, stable: &ClassicStable, assignments: &[(String, bytes::Bytes)]) -> bool {
    let named: BTreeMap<&str, &bytes::Bytes> = assignments.iter().map(|(id, a)| (id.as_str(), a)).collect();
    let mut g = stable.clone();
    for (id, m) in &mut g.members {
        m.assignment = named.get(id.as_str()).map(|a| (*a).clone()).unwrap_or_default();
    }
    classic_fits(key, &g)
}

/// A client's address as Kafka's coordinator names it: a slash and the host.
fn client_host(peer: &str) -> String {
    let host = peer.rsplit_once(':').map_or(peer, |(h, _)| h);
    format!("/{host}")
}

#[cfg(test)]
mod tests;
