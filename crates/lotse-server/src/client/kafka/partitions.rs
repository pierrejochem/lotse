//! Kafka's leader and reassignment requests (ADR 0160): `ElectLeaders`, `AlterPartitionReassignments` and
//! `ListPartitionReassignments`, on the native pins (`MoveLeader`, ADR 0065) and placements (`ReassignPartition`,
//! ADR 0115) of the listener tenant's streams.
//!
//! Kafka asks `ALTER` on the Cluster resource for an election and a reassignment. Pins and placements are
//! cluster-wide placement, which natively only a cluster admin changes, so here both are asked by role as the native
//! `MoveLeader` and `ReassignPartition` are, never by an ACL (ADR 0156): without it the whole request is refused
//! with `CLUSTER_AUTHORIZATION_FAILED`, audited in the listener's tenant. Each partition is then resolved in the
//! listener's tenant: a topic that is not a stream of it, that Kafka cannot spell or that the principal may not see
//! is `UNKNOWN_TOPIC_OR_PARTITION`, as is a partition past its last. The rest go to the metadata leader as one native
//! write each, from any node (ADR 0152, so from cluster version 0.5; below it only the leader's own listener takes
//! them and another node answers `LEADER_NOT_AVAILABLE`). The leader decides what Kafka's controller decides from
//! its own applied state, never from the translating node's view, as [`crate::client::Clients`]'s `move_leader` and
//! `reassign_partition` describe for a translated request.
//!
//! A preferred election (type 0) pins the partition to its preferred leader, the voter every node computes for it to
//! spread leadership (ADR 0113, a pin included), which Kafka's `Metadata` lists as the first replica:
//! `ELECTION_NOT_NEEDED` when that voter leads already. From cluster version 0.5 the metadata leader releases that
//! pin once the voter leads, so the partition goes back to the automatic spreading; an operator's pin stays, and an
//! election on a partition pinned already writes nothing. Lotse never elects outside the
//! voters that hold the committed log, so an unclean election (type 1) is `ELECTION_NOT_NEEDED` for a partition with
//! a leader, as Kafka's controller answers it, and `ELIGIBLE_LEADERS_NOT_AVAILABLE` for one without. A null topic
//! list asks for every partition of the tenant's streams the principal may see, and, as Kafka's controller answers
//! it, leaves out those that needed no election, while every topic stays listed.
//!
//! A reassignment with replicas places the partition on those nodes; its replicas must be distinct active nodes of
//! the cluster (`INVALID_REPLICA_ASSIGNMENT`), and with `AllowReplicationFactorChange` false as many as the
//! partition has voters (`INVALID_REPLICATION_FACTOR`). Null replicas release a placement, the native release:
//! `NO_REASSIGNMENT_IN_PROGRESS` when no one placed the partition. A placement while the partition is still moving
//! is `REASSIGNMENT_IN_PROGRESS`.
//!
//! `ListPartitionReassignments` (Kafka: `DESCRIBE` on the Cluster resource) needs the role that reads the cluster's
//! placement natively, as `DescribeNodes` does: a cluster admin or cluster viewer, never an ACL; else top-level
//! `CLUSTER_AUTHORIZATION_FAILED`, audited. It reads this node's replica of the metadata group, every stream of the
//! tenant the principal may see, and lists the placed partitions whose
//! move the planner has not yet settled (ADR 0048), with the nodes being added and removed; a settled placement is
//! no reassignment in progress.

use std::collections::BTreeSet;

use lotse_auth::roles::Operation;
use lotse_kafka::frame::{self, KafkaResponse, RequestHeader};
use lotse_kafka::messages::alter_partition_reassignments_response::{
    ReassignablePartitionResponse, ReassignableTopicResponse,
};
use lotse_kafka::messages::elect_leaders_response::{PartitionResult, ReplicaElectionResult};
use lotse_kafka::messages::list_partition_reassignments_response::{
    OngoingPartitionReassignment, OngoingTopicReassignment,
};
use lotse_kafka::messages::{
    AlterPartitionReassignmentsRequest, AlterPartitionReassignmentsResponse, ElectLeadersRequest, ElectLeadersResponse,
    ListPartitionReassignmentsRequest, ListPartitionReassignmentsResponse,
};
use lotse_kafka::wire;
use lotse_proto::{DescribeNodesRequest, ErrorCode, MoveLeaderRequest, ReassignPartitionRequest, Request, Response};
use lotse_raft::NodeId;
use lotse_rt::Runtime;

use super::topics::Writes;
use super::{Plan, Reply, Then, Translating, code, kafka_error, kafka_name_ok, refusal};
use crate::client::StreamConfig;
use crate::client::nodes::moving;
use crate::replica::StateMachine;

/// Kafka's election types (`ElectionType`).
const PREFERRED: i8 = 0;
const UNCLEAN: i8 = 1;

/// A partition's code and message in an answer.
type Outcome = (i16, Option<String>);

/// What becomes of one partition of a request: decided here, or the answer to the write at this place in the
/// request's writes.
enum Slot {
    Done(Outcome),
    Sent(usize),
}

/// The partitions of a request by topic, in the order asked.
type Slots = Vec<(String, Vec<(i32, Slot)>)>;

/// A Kafka partition index as a native one: one that is negative, which no stream has, as one past every stream's last.
fn partition_no(index: i32) -> u32 {
    u32::try_from(index).unwrap_or(u32::MAX)
}

fn done(error: i16, why: impl Into<String>) -> Slot {
    Slot::Done((error, Some(wire::fit(why.into()))))
}

/// The native answer to a write as its error and message.
fn native_outcome(response: &Response) -> Option<(ErrorCode, Option<String>)> {
    match response {
        Response::Admin(a) => Some((a.error, a.error_msg.clone().map(wire::fit))),
        other => refusal(other),
    }
}

/// Kafka's code for a native refusal of a pin or a placement that every one of the three shares: one made before
/// anything was written (`NOT_LEADER`, also from a forward that was not sent) is `LEADER_NOT_AVAILABLE`, which
/// clients retry; one whose fate is unknown `REQUEST_TIMED_OUT`; a partition the leader does not know
/// `UNKNOWN_TOPIC_OR_PARTITION`; a refusal of access the Cluster's.
fn common_code(native: ErrorCode) -> i16 {
    match native {
        ErrorCode::NOT_LEADER | ErrorCode::COORDINATOR_NOT_AVAILABLE => code::LEADER_NOT_AVAILABLE,
        ErrorCode::REQUEST_TIMED_OUT => code::REQUEST_TIMED_OUT,
        ErrorCode::UNKNOWN_RESOURCE => code::UNKNOWN_TOPIC_OR_PARTITION,
        other => kafka_error(other, code::CLUSTER_AUTHORIZATION_FAILED),
    }
}

/// Kafka's answer to a translated `MoveLeader` (a preferred election): `RESOURCE_EXISTS` is the preferred leader leading
/// already, `INVALID_REQUEST` a pin that did not hold (or a partition without voters).
fn election_outcome(response: &Response) -> Outcome {
    let Some((error, why)) = native_outcome(response) else { return (code::UNKNOWN_SERVER_ERROR, None) };
    let kafka = match error {
        ErrorCode::NONE => return (code::NONE, None),
        ErrorCode::RESOURCE_EXISTS => code::ELECTION_NOT_NEEDED,
        ErrorCode::INVALID_REQUEST => code::PREFERRED_LEADER_NOT_AVAILABLE,
        other => common_code(other),
    };
    (kafka, why)
}

/// Kafka's answer to a translated `ReassignPartition`: for a release, `INVALID_REQUEST` is no placement to
/// release; for a placement, replicas the leader does not take; `CONCURRENT_GROUP_CHANGE` a partition still moving.
fn reassignment_outcome(response: &Response, release: bool) -> Outcome {
    let Some((error, why)) = native_outcome(response) else { return (code::UNKNOWN_SERVER_ERROR, None) };
    let kafka = match error {
        ErrorCode::NONE => return (code::NONE, None),
        ErrorCode::INVALID_REQUEST if release => code::NO_REASSIGNMENT_IN_PROGRESS,
        ErrorCode::INVALID_REQUEST => code::INVALID_REPLICA_ASSIGNMENT,
        ErrorCode::CONCURRENT_GROUP_CHANGE => code::REASSIGNMENT_IN_PROGRESS,
        other => common_code(other),
    };
    (kafka, why)
}

/// What a partition's topic and index come to in the listener's tenant.
enum Resolved<'a> {
    /// A stream of the tenant the principal may see, and the partition's group.
    Partition(&'a StreamConfig, crate::wire::GroupId),
    /// Answered as is.
    Answer(Outcome),
}

impl<'a, R: Runtime, S: StateMachine> Translating<'a, R, S> {
    /// The stream called `name` in the listener's tenant, if Kafka can spell it; `Err` with the native request to
    /// audit as denied when the principal may not see it.
    fn tenant_stream(&self, name: &str) -> Option<Result<&'a StreamConfig, u64>> {
        let tenant = self.listener.tenant.as_str();
        let s = self.view.streams.iter().find(|s| s.name == name)?;
        if !kafka_name_ok(name) || self.view.tenant_of(s.resource_id).as_deref() != Some(tenant) {
            return None;
        }
        if self.view.access.may(self.principal, self.host, Operation::Describe, tenant, name) {
            Some(Ok(s))
        } else {
            Some(Err(s.resource_id))
        }
    }

    /// Partition `index` of topic `name`. A topic the principal may not see is unknown to it, and `hidden` the
    /// request to record as denied for it.
    fn partition(
        &self,
        name: &str,
        index: i32,
        hidden: impl FnOnce(u64) -> Request,
        denied: &mut Vec<Request>,
    ) -> Resolved<'a> {
        let unknown = || Resolved::Answer((code::UNKNOWN_TOPIC_OR_PARTITION, None));
        match self.tenant_stream(name) {
            Some(Ok(s)) => match usize::try_from(index).ok().and_then(|i| s.partitions.get(i)) {
                Some(g) => Resolved::Partition(s, *g),
                None => unknown(),
            },
            Some(Err(id)) => {
                denied.push(hidden(id));
                unknown()
            }
            // The name may well exist on a node further on (ADR 0145).
            None if self.view.metadata_behind => {
                let why = "this broker's view of the topics may be behind; ask again";
                Resolved::Answer((code::LEADER_NOT_AVAILABLE, Some(why.into())))
            }
            None => unknown(),
        }
    }

    /// The streams of the listener's tenant the principal may see, by name.
    pub(super) fn visible_streams(&self) -> Vec<&'a StreamConfig> {
        let tenant = self.listener.tenant.as_str();
        let mut streams: Vec<&StreamConfig> = self
            .view
            .streams
            .iter()
            .filter(|s| {
                kafka_name_ok(&s.name)
                    && self.view.tenant_of(s.resource_id).as_deref() == Some(tenant)
                    && self.view.access.may(self.principal, self.host, Operation::Describe, tenant, &s.name)
            })
            .collect();
        streams.sort_by(|a, b| a.name.cmp(&b.name));
        streams
    }

    /// Each managed group's preferred leader (ADR 0113) as this node's metadata state gives it: Kafka's preferred
    /// replica, the first replica `Metadata` lists.
    pub(super) fn preferred(&self) -> std::collections::BTreeMap<crate::wire::GroupId, NodeId> {
        match self.view.admin.metadata.and_then(|g| self.groups.get(&g)) {
            Some(r) => crate::client::nodes::preferred_leaders(r.metadata(), self.view),
            None => Default::default(),
        }
    }

    /// The voters of runtime group `g` as this node's metadata state lists them, ascending.
    fn voters(&self, g: crate::wire::GroupId) -> Vec<NodeId> {
        self.view.admin.voters.get(&g).cloned().unwrap_or_default()
    }
}

fn frame_of(header: &RequestHeader, response: KafkaResponse) -> Reply {
    Reply::Frame(frame::encode_response(header, &response))
}

/// The plan for `slots`: answered at once when nothing is sent, else once every write is answered.
fn plan(
    requests: Vec<Request>,
    slots: Slots,
    denied: Vec<Request>,
    answer: impl FnOnce(Slots, &[Response]) -> Reply + Send + 'static,
) -> Plan {
    if requests.is_empty() {
        return Plan { side: Vec::new(), then: Then::Answer(answer(slots, &[])), denied };
    }
    let requests = requests.into_iter().map(|r| (r, None)).collect();
    let answer = Box::new(move |responses: &[Response]| answer(slots, responses));
    Plan { side: Vec::new(), then: Then::Writes(Writes { requests, answer }), denied }
}

/// Whether partition group `g` has a leader as this node knows it: its own replica's view when it hosts the group,
/// else the leader another node reported (ADR 0151).
fn has_leader<R: Runtime, S: StateMachine>(at: &Translating<'_, R, S>, g: crate::wire::GroupId) -> bool {
    match at.groups.get(&g) {
        Some(replica) => replica.raft_ref().leader().is_some(),
        None => at.leaders.leader(g, at.view.now).is_some(),
    }
}

/// The outcome of `slot`, `outcome` turning the answer to its write into Kafka's.
fn settle(slot: Slot, responses: &[Response], outcome: impl Fn(&Response) -> Outcome) -> Outcome {
    match slot {
        Slot::Done(o) => o,
        Slot::Sent(i) => match responses.get(i) {
            Some(r) => outcome(r),
            None => (code::UNKNOWN_SERVER_ERROR, None),
        },
    }
}

/// `ElectLeaders`, versions 0 to 2.
pub(super) fn elect_leaders<R: Runtime, S: StateMachine>(at: Translating<'_, R, S>, r: ElectLeadersRequest) -> Plan {
    let header = at.header.clone();
    // Version 0 has no type: it asks for the preferred replica.
    let election = if header.api_version == 0 { PREFERRED } else { r.election_type };
    let probe = || Request::MoveLeader(MoveLeaderRequest { resource_id: 0, partition: 0, node_id: 0 });
    if let Err(why) = at.view.access.check(at.principal, at.host, &probe()) {
        let why = wire::fit(why);
        let results = r
            .topic_partitions
            .unwrap_or_default()
            .into_iter()
            .map(|t| ReplicaElectionResult {
                topic: t.topic,
                partition_result: t
                    .partitions
                    .into_iter()
                    .map(|p| PartitionResult {
                        partition_id: p,
                        error_code: code::CLUSTER_AUTHORIZATION_FAILED,
                        error_message: Some(why.clone()),
                        ..Default::default()
                    })
                    .collect(),
                ..Default::default()
            })
            .collect();
        let response = ElectLeadersResponse {
            error_code: code::CLUSTER_AUTHORIZATION_FAILED,
            replica_election_results: results,
            ..Default::default()
        };
        return Plan {
            side: Vec::new(),
            then: Then::Answer(frame_of(&header, KafkaResponse::ElectLeaders(response))),
            denied: vec![probe()],
        };
    }

    let every = r.topic_partitions.is_none();
    let asked: Vec<(String, Vec<i32>)> = match r.topic_partitions {
        Some(topics) => topics.into_iter().map(|t| (t.topic, t.partitions)).collect(),
        None => at
            .visible_streams()
            .into_iter()
            .map(|s| (s.name.clone(), (0..s.partitions.len()).filter_map(|i| i32::try_from(i).ok()).collect()))
            .collect(),
    };
    let mut requests = Vec::new();
    let mut denied = Vec::new();
    let mut slots: Slots = Vec::new();
    // Once per request: it runs over every managed group.
    let preferred = at.preferred();
    for (topic, partitions) in asked {
        let mut row = Vec::new();
        for index in partitions {
            let hidden = |id| {
                Request::MoveLeader(MoveLeaderRequest { resource_id: id, partition: partition_no(index), node_id: 0 })
            };
            let slot = match at.partition(&topic, index, hidden, &mut denied) {
                Resolved::Answer(o) => Slot::Done(o),
                // Kafka's controller answers an unclean election of a partition that has a leader
                // `ELECTION_NOT_NEEDED`; one without a leader Lotse cannot elect outside the voters that hold the
                // committed log.
                Resolved::Partition(_, g) if election == UNCLEAN && has_leader(&at, g) => {
                    done(code::ELECTION_NOT_NEEDED, "the partition has a leader")
                }
                Resolved::Partition(_, _) if election == UNCLEAN => done(
                    code::ELIGIBLE_LEADERS_NOT_AVAILABLE,
                    "Lotse elects a leader only among the voters that hold the committed log: there is no unclean \
                     election",
                ),
                Resolved::Partition(_, _) if election != PREFERRED => {
                    done(code::INVALID_REQUEST, format!("unknown election type {election}"))
                }
                Resolved::Partition(s, g) => {
                    // The leader pins the preferred leader of its own state; this node names the one it sees.
                    let node_id = preferred.get(&g).copied().unwrap_or(0);
                    requests.push(Request::MoveLeader(MoveLeaderRequest {
                        resource_id: s.resource_id,
                        partition: partition_no(index),
                        node_id,
                    }));
                    Slot::Sent(requests.len() - 1)
                }
            };
            row.push((index, slot));
        }
        slots.push((topic, row));
    }
    plan(requests, slots, denied, move |slots, responses| {
        let mut results = Vec::new();
        for (topic, row) in slots {
            let mut partition_result = Vec::new();
            for (partition_id, slot) in row {
                let (error_code, error_message) = settle(slot, responses, election_outcome);
                // Asked for every partition, Kafka's controller answers only those an election was needed for.
                if every && error_code == code::ELECTION_NOT_NEEDED {
                    continue;
                }
                partition_result.push(PartitionResult {
                    partition_id,
                    error_code,
                    error_message,
                    ..Default::default()
                });
            }
            // Kafka's controller lists every topic, also one whose partitions it all left out.
            results.push(ReplicaElectionResult { topic, partition_result, ..Default::default() });
        }
        let response = ElectLeadersResponse { replica_election_results: results, ..Default::default() };
        frame_of(&header, KafkaResponse::ElectLeaders(response))
    })
}

/// `AlterPartitionReassignments`, versions 0 and 1.
pub(super) fn alter_partition_reassignments<R: Runtime, S: StateMachine>(
    at: Translating<'_, R, S>,
    r: AlterPartitionReassignmentsRequest,
) -> Plan {
    let header = at.header.clone();
    // Version 0 knows no such option: it always allows a change.
    let allow_factor_change = header.api_version == 0 || r.allow_replication_factor_change;
    let probe =
        || Request::ReassignPartition(ReassignPartitionRequest { resource_id: 0, partition: 0, voters: Vec::new() });
    if let Err(why) = at.view.access.check(at.principal, at.host, &probe()) {
        let why = wire::fit(why);
        let responses = r
            .topics
            .into_iter()
            .map(|t| ReassignableTopicResponse {
                name: t.name,
                partitions: t
                    .partitions
                    .into_iter()
                    .map(|p| ReassignablePartitionResponse {
                        partition_index: p.partition_index,
                        error_code: code::CLUSTER_AUTHORIZATION_FAILED,
                        error_message: Some(why.clone()),
                        ..Default::default()
                    })
                    .collect(),
                ..Default::default()
            })
            .collect();
        let response = AlterPartitionReassignmentsResponse {
            allow_replication_factor_change: allow_factor_change,
            error_code: code::CLUSTER_AUTHORIZATION_FAILED,
            error_message: Some(why),
            responses,
            ..Default::default()
        };
        return Plan {
            side: Vec::new(),
            then: Then::Answer(frame_of(&header, KafkaResponse::AlterPartitionReassignments(response))),
            denied: vec![probe()],
        };
    }

    // Active nodes as this node's state has them; the leader checks again against its own.
    let state = at.view.admin.metadata.and_then(|g| at.groups.get(&g)).map(|r| r.metadata());
    let active = |n: NodeId| {
        at.view.admin.nodes.contains(&n) && state.is_none_or(|s| !s.draining.contains(&n) && !s.gone.contains(&n))
    };
    let mut requests = Vec::new();
    let mut releases = BTreeSet::new();
    let mut denied = Vec::new();
    let mut slots: Slots = Vec::new();
    for t in r.topics {
        let mut row = Vec::new();
        for p in t.partitions {
            let index = p.partition_index;
            let hidden = |id| {
                Request::ReassignPartition(ReassignPartitionRequest {
                    resource_id: id,
                    partition: partition_no(index),
                    voters: Vec::new(),
                })
            };
            let (s, g) = match at.partition(&t.name, index, hidden, &mut denied) {
                Resolved::Answer(o) => {
                    row.push((index, Slot::Done(o)));
                    continue;
                }
                Resolved::Partition(s, g) => (s, g),
            };
            let send = |voters: Vec<NodeId>, requests: &mut Vec<Request>| {
                requests.push(Request::ReassignPartition(ReassignPartitionRequest {
                    resource_id: s.resource_id,
                    partition: partition_no(index),
                    voters,
                }));
                Slot::Sent(requests.len() - 1)
            };
            let slot = match p.replicas {
                None => {
                    releases.insert(requests.len());
                    send(Vec::new(), &mut requests)
                }
                Some(replicas) => match checked(&replicas, active) {
                    Err(why) => done(code::INVALID_REPLICA_ASSIGNMENT, why),
                    Ok(_) if !allow_factor_change && replicas.len() != at.voters(g).len() => done(
                        code::INVALID_REPLICATION_FACTOR,
                        format!(
                            "the partition has {} replicas and the reassignment names {}, while a change of the \
                             replication factor is not allowed",
                            at.voters(g).len(),
                            replicas.len()
                        ),
                    ),
                    Ok(voters) => send(voters, &mut requests),
                },
            };
            row.push((index, slot));
        }
        slots.push((t.name, row));
    }
    plan(requests, slots, denied, move |slots, responses| {
        let topics = slots
            .into_iter()
            .map(|(name, row)| ReassignableTopicResponse {
                name,
                partitions: row
                    .into_iter()
                    .map(|(partition_index, slot)| {
                        let release = matches!(slot, Slot::Sent(i) if releases.contains(&i));
                        let (error_code, error_message) = settle(slot, responses, |r| reassignment_outcome(r, release));
                        ReassignablePartitionResponse {
                            partition_index,
                            error_code,
                            error_message,
                            ..Default::default()
                        }
                    })
                    .collect(),
                ..Default::default()
            })
            .collect();
        let response = AlterPartitionReassignmentsResponse {
            allow_replication_factor_change: allow_factor_change,
            error_message: None,
            responses: topics,
            ..Default::default()
        };
        frame_of(&header, KafkaResponse::AlterPartitionReassignments(response))
    })
}

/// A reassignment's replicas as nodes, checked as Kafka's controller checks them: not empty, distinct, each an
/// active node of the cluster.
fn checked(replicas: &[i32], active: impl Fn(NodeId) -> bool) -> Result<Vec<NodeId>, String> {
    if replicas.is_empty() {
        return Err("the replica list is empty".into());
    }
    let mut seen = BTreeSet::new();
    let mut nodes = Vec::with_capacity(replicas.len());
    for &r in replicas {
        let node = u64::try_from(r).ok().filter(|n| *n > 0 && active(*n));
        let Some(node) = node else {
            return Err(format!("broker {r} is not an active node of the cluster"));
        };
        if !seen.insert(node) {
            return Err(format!("broker {r} is named twice"));
        }
        nodes.push(node);
    }
    Ok(nodes)
}

/// `voters` with `preferred` first, if it is one of them, the rest in their order: the replicas as Kafka's clients
/// read them, the first the preferred replica (ADR 0160).
pub(super) fn preferred_first(voters: &[NodeId], preferred: Option<NodeId>) -> Vec<NodeId> {
    let first = preferred.filter(|p| voters.contains(p));
    first.into_iter().chain(voters.iter().copied().filter(|v| Some(*v) != first)).collect()
}

/// `ListPartitionReassignments`, version 0.
pub(super) fn list_partition_reassignments<R: Runtime, S: StateMachine>(
    at: Translating<'_, R, S>,
    r: ListPartitionReassignmentsRequest,
) -> Plan {
    // A read of the cluster's placement, as `DescribeNodes`: a cluster admin or viewer, by role.
    let probe = Request::DescribeNodes(DescribeNodesRequest::default());
    if let Err(why) = at.view.access.check(at.principal, at.host, &probe) {
        let response = ListPartitionReassignmentsResponse {
            error_code: code::CLUSTER_AUTHORIZATION_FAILED,
            error_message: Some(wire::fit(why)),
            ..Default::default()
        };
        let reply = frame_of(&at.header, KafkaResponse::ListPartitionReassignments(response));
        return Plan { side: Vec::new(), then: Then::Answer(reply), denied: vec![probe] };
    }
    let state = at.view.admin.metadata.and_then(|g| at.groups.get(&g)).map(|r| r.metadata());
    let preferred = at.preferred();
    let streams = at.visible_streams();
    // Each topic asked for once, with the partitions asked for; `None` for all of them.
    let asked: Vec<(&StreamConfig, Option<BTreeSet<i32>>)> = match r.topics {
        None => streams.into_iter().map(|s| (s, None)).collect(),
        Some(topics) => {
            let mut out: Vec<(&StreamConfig, Option<BTreeSet<i32>>)> = Vec::new();
            for t in topics {
                let Some(s) = streams.iter().find(|s| s.name == t.name) else { continue };
                match out.iter_mut().find(|(o, _)| o.name == s.name) {
                    Some((_, Some(set))) => set.extend(t.partition_indexes),
                    Some((_, None)) => {}
                    None => out.push((s, Some(t.partition_indexes.into_iter().collect()))),
                }
            }
            out
        }
    };
    let as_kafka = |nodes: &[NodeId]| nodes.iter().filter_map(|n| i32::try_from(*n).ok()).collect::<Vec<i32>>();
    let topics = match state {
        None => Vec::new(),
        Some(state) => asked
            .into_iter()
            .filter_map(|(s, wanted)| {
                let partitions: Vec<OngoingPartitionReassignment> = s
                    .partitions
                    .iter()
                    .enumerate()
                    .filter_map(|(i, g)| {
                        let index = i32::try_from(i).ok()?;
                        if wanted.as_ref().is_some_and(|w| !w.contains(&index)) || !state.placed.contains(g) {
                            return None;
                        }
                        let target = state.voters_of(*g)?;
                        if !moving(state, *g, target) {
                            return None;
                        }
                        // Where the move started: the voters last reported in place, else the first ones.
                        let from = state.settled.get(g).or_else(|| state.initial.get(g)).cloned().unwrap_or_default();
                        let adding: Vec<NodeId> = target.iter().copied().filter(|n| !from.contains(n)).collect();
                        let removing: Vec<NodeId> = from.iter().copied().filter(|n| !target.contains(n)).collect();
                        // Kafka's replicas while a reassignment runs: the target, its preferred leader first as
                        // `Metadata` lists it, then those still to go.
                        let target = preferred_first(target, preferred.get(g).copied());
                        let replicas: Vec<NodeId> = target.iter().chain(&removing).copied().collect();
                        Some(OngoingPartitionReassignment {
                            partition_index: index,
                            replicas: as_kafka(&replicas),
                            adding_replicas: as_kafka(&adding),
                            removing_replicas: as_kafka(&removing),
                            ..Default::default()
                        })
                    })
                    .collect();
                (!partitions.is_empty()).then(|| OngoingTopicReassignment {
                    name: s.name.clone(),
                    partitions,
                    ..Default::default()
                })
            })
            .collect(),
    };
    let response = ListPartitionReassignmentsResponse { error_message: None, topics, ..Default::default() };
    let reply = frame_of(&at.header, KafkaResponse::ListPartitionReassignments(response));
    Plan { side: Vec::new(), then: Then::Answer(reply), denied: Vec::new() }
}
