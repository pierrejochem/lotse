//! Kafka's group admin requests (ADR 0154): `ListGroups`, `DescribeGroups`, `ConsumerGroupDescribe` and
//! `ShareGroupDescribe` (KIP-932), answered by the coordinator's leader from its applied state and its classic groups,
//! and `DeleteGroups` and `OffsetDelete`,
//! translated into the native `DeleteGroups` and `DeleteOffsets` ([`Clients::delete_groups`],
//! [`Clients::delete_offsets`]).
//!
//! Every kind of group answers: a classic group as Kafka's coordinator describes a classic group, a KIP-848 group
//! and a native group as a consumer group (type `consumer`, protocol type `consumer`), a share group as one (type and
//! protocol type `share`), and a group of committed offsets only, which Kafka keeps as an empty classic group, as one. Only groups of the listener's tenant (and its current
//! incarnation, ADR 0069) are named, and of those only what the principal may see: a listing leaves out the others, a
//! description refuses them with `GROUP_AUTHORIZATION_FAILED`, audited.
//!
//! As in Kafka, a node that does not lead the coordinator group lists no group and refuses a description with
//! `NOT_COORDINATOR` (a Kafka client asks every broker for a listing and the coordinator for a description); a leader
//! still applying its term answers `COORDINATOR_LOAD_IN_PROGRESS`.

use std::collections::BTreeSet;
use std::sync::Arc;

use lotse_auth::roles::Operation;
use lotse_kafka::frame::{self, KafkaResponse, RequestHeader};
use lotse_kafka::messages::consumer_group_describe_response::{
    Assignment, DescribedGroup as ConsumerGroup, Member, TopicPartitions,
};
use lotse_kafka::messages::delete_groups_response::DeletableGroupResult;
use lotse_kafka::messages::describe_groups_response::{DescribedGroup, DescribedGroupMember};
use lotse_kafka::messages::list_groups_response::ListedGroup;
use lotse_kafka::messages::offset_delete_response::{OffsetDeleteResponsePartition, OffsetDeleteResponseTopic};
use lotse_kafka::messages::share_group_describe_response::DescribedGroup as ShareGroup;
use lotse_kafka::messages::{
    ConsumerGroupDescribeRequest, ConsumerGroupDescribeResponse, DeleteGroupsRequest, DeleteGroupsResponse,
    DescribeGroupsRequest, DescribeGroupsResponse, ListGroupsRequest, ListGroupsResponse, OffsetDeleteRequest,
    OffsetDeleteResponse, ShareGroupDescribeRequest, ShareGroupDescribeResponse,
};
use lotse_proto::{
    DeleteGroupsRequest as NativeDelete, DeleteOffsetsRequest, ErrorCode, Request, Response, TxnResource,
};
use lotse_rt::Runtime;

use super::groups::{Named, group_refusal, id_ok, known_of, resolve};
use super::share_groups::describe_share;
use super::{KafkaCtx, Plan, Reply, Then, Translating, code, kafka_error, kafka_name_ok, topic_id};
use crate::access::acl_host;
use crate::auth::Principal;
use crate::classic::ClassicStable;
use crate::classic::group::ClassicState;
use crate::client::{Clients, ClusterView, Outbox, ids};
use crate::groups::{GroupKind, GroupMeta, GroupsState, Tp};
use crate::replica::{Replica, StateMachine};
use crate::wire::GroupId;

type Groups<R, S> = std::collections::BTreeMap<GroupId, Replica<R, S>>;

/// A listing or a description for the coordinator's leader to answer.
pub(crate) struct GroupAdmin {
    header: RequestHeader,
    /// The listener's tenant.
    tenant: String,
    call: AdminCall,
}

enum AdminCall {
    /// `ListGroups`: the state and type filters, as sent.
    List { states: Vec<String>, types: Vec<String> },
    /// `DescribeGroups`: each group, with the code the translation decided for it, `None` for one to describe.
    Describe(Vec<(String, Option<i16>)>),
    /// `ConsumerGroupDescribe`, the same.
    ConsumerDescribe(Vec<(String, Option<i16>)>),
    /// `ShareGroupDescribe`, the same.
    ShareDescribe(Vec<(String, Option<i16>)>),
}

/// A native request that stands for describing `group` in the audit log when the principal may not see it.
fn describe_denial(group: &str, tenant: &str) -> Request {
    Request::OffsetFetch(lotse_proto::OffsetFetchRequest {
        group_id: group.into(),
        tenant: tenant.into(),
        require_stable: false,
        resources: Vec::new(),
    })
}

/// Each group of a description with what the translation decided: `INVALID_GROUP_ID` for an id no group can have,
/// `GROUP_AUTHORIZATION_FAILED` (audited) for one the principal may not see; `None` for one to describe.
fn decide<R: Runtime, S: StateMachine>(
    at: &Translating<'_, R, S>,
    ids: Vec<String>,
    denied: &mut Vec<Request>,
) -> Vec<(String, Option<i16>)> {
    let tenant = at.listener.tenant.as_str();
    ids.into_iter()
        .map(|id| {
            let decided = if at.view.access.describe_group_id(at.principal, at.host, tenant, &id).is_err() {
                denied.push(describe_denial(&id, tenant));
                Some(code::GROUP_AUTHORIZATION_FAILED)
            } else if !id_ok(&id) {
                Some(code::INVALID_GROUP_ID)
            } else {
                None
            };
            (id, decided)
        })
        .collect()
}

fn admin(at: &Translating<'_, impl Runtime, impl StateMachine>, call: AdminCall, denied: Vec<Request>) -> Plan {
    let admin = GroupAdmin { header: at.header.clone(), tenant: at.listener.tenant.clone(), call };
    Plan { side: Vec::new(), then: Then::GroupAdmin(Box::new(admin)), denied }
}

/// `ListGroups`, versions 0 to 5: the filters of versions 4 and 5 go along as sent.
pub(super) fn list_groups<R: Runtime, S: StateMachine>(at: Translating<'_, R, S>, r: ListGroupsRequest) -> Plan {
    admin(&at, AdminCall::List { states: r.states_filter, types: r.types_filter }, Vec::new())
}

/// `DescribeGroups`, versions 0 to 6.
pub(super) fn describe_groups<R: Runtime, S: StateMachine>(
    at: Translating<'_, R, S>,
    r: DescribeGroupsRequest,
) -> Plan {
    let mut denied = Vec::new();
    let groups = decide(&at, r.groups, &mut denied);
    admin(&at, AdminCall::Describe(groups), denied)
}

/// `ConsumerGroupDescribe`, versions 0 and 1.
pub(super) fn consumer_group_describe<R: Runtime, S: StateMachine>(
    at: Translating<'_, R, S>,
    r: ConsumerGroupDescribeRequest,
) -> Plan {
    let mut denied = Vec::new();
    let groups = decide(&at, r.group_ids, &mut denied);
    admin(&at, AdminCall::ConsumerDescribe(groups), denied)
}

/// `ShareGroupDescribe`, version 1: `DESCRIBE` on each group (the viewer role), as `KafkaApis.handleShareGroupDescribe`
/// authorizes it, then the empty id `INVALID_GROUP_ID`, as Kafka's coordinator answers it.
pub(super) fn share_group_describe<R: Runtime, S: StateMachine>(
    at: Translating<'_, R, S>,
    r: ShareGroupDescribeRequest,
) -> Plan {
    let mut denied = Vec::new();
    let groups = decide(&at, r.group_ids, &mut denied);
    admin(&at, AdminCall::ShareDescribe(groups), denied)
}

/// Kafka's code for a native one in an answer of the coordinator: `NOT_COORDINATOR` for a node that does not lead it,
/// `COORDINATOR_NOT_AVAILABLE` for one that could not write in time, and a change on its way as
/// `COORDINATOR_LOAD_IN_PROGRESS`, which Kafka's clients retry.
pub(super) fn coordinator_code(native: ErrorCode) -> i16 {
    match native {
        ErrorCode::NOT_LEADER => code::NOT_COORDINATOR,
        ErrorCode::REQUEST_TIMED_OUT | ErrorCode::COORDINATOR_NOT_AVAILABLE => code::COORDINATOR_NOT_AVAILABLE,
        other => kafka_error(other, code::GROUP_AUTHORIZATION_FAILED),
    }
}

/// What a `DeleteGroups` answer needs: every group in the request's order, with the code the translation decided,
/// `None` for one the native request carries.
pub(crate) struct DeleteGroupsCtx {
    header: RequestHeader,
    groups: Vec<(String, Option<i16>)>,
}

impl DeleteGroupsCtx {
    pub(crate) fn header(&self) -> &RequestHeader {
        &self.header
    }

    /// Kafka's answer: the native results in order for the groups it carried, the same refusal for all of them when
    /// it was refused as a whole.
    pub(crate) fn answer(self, response: &Response) -> DeleteGroupsResponse {
        let mut native: std::vec::IntoIter<i16> = match response {
            Response::DeleteGroups(r) => {
                r.results.iter().map(|g| coordinator_code(g.error)).collect::<Vec<_>>().into_iter()
            }
            other => {
                let code = super::refusal(other).map_or(code::UNKNOWN_SERVER_ERROR, |(c, _)| coordinator_code(c));
                vec![code; self.groups.len()].into_iter()
            }
        };
        let results = self
            .groups
            .into_iter()
            .map(|(group_id, decided)| DeletableGroupResult {
                group_id,
                error_code: decided.unwrap_or_else(|| native.next().unwrap_or(code::UNKNOWN_SERVER_ERROR)),
                ..Default::default()
            })
            .collect();
        DeleteGroupsResponse { throttle_time_ms: 0, results, ..Default::default() }
    }
}

/// `DeleteGroups`, versions 0 to 3: each group refused on its own without the consumer role on it in the listener's
/// tenant (audited, as Kafka authorizes each group before its coordinator looks at it), for an id no group can have,
/// and while the cluster version in force is below 0.5, which writes no deletion (`COORDINATOR_LOAD_IN_PROGRESS` while
/// this node cannot tell, ADR 0164); the rest go to the coordinator as one native `DeleteGroups`.
pub(super) fn delete_groups<R: Runtime, S: StateMachine>(at: Translating<'_, R, S>, r: DeleteGroupsRequest) -> Plan {
    let tenant = at.listener.tenant.clone();
    let too_early = at.coordinator_too_early();
    let mut denied = Vec::new();
    let mut carried = Vec::new();
    let groups: Vec<(String, Option<i16>)> = r
        .groups_names
        .into_iter()
        .map(|id| {
            let decided = if at.view.access.delete_group_id(at.principal, at.host, &tenant, &id).is_err() {
                denied
                    .push(Request::DeleteGroups(NativeDelete { group_ids: vec![id.clone()], tenant: tenant.clone() }));
                Some(code::GROUP_AUTHORIZATION_FAILED)
            } else if !id_ok(&id) {
                Some(code::INVALID_GROUP_ID)
            } else if too_early.is_some() {
                too_early
            } else {
                carried.push(id.clone());
                None
            };
            (id, decided)
        })
        .collect();
    let ctx = DeleteGroupsCtx { header: at.header.clone(), groups };
    let then = if carried.is_empty() {
        let response = ctx.answer(&Response::DeleteGroups(lotse_proto::DeleteGroupsResponse { results: Vec::new() }));
        Then::Answer(Reply::Frame(frame::encode_response(&at.header, &KafkaResponse::DeleteGroups(response))))
    } else {
        let native = Request::DeleteGroups(NativeDelete { group_ids: carried, tenant });
        Then::Native(Box::new((native, KafkaCtx::DeleteGroups(ctx))))
    };
    Plan { side: Vec::new(), then, denied }
}

/// One partition of an `OffsetDelete`: its index, the code the translation decided, or the partition the native
/// request carries.
type DeletePartition = (i32, Result<Tp, i16>);

/// What an `OffsetDelete` answer needs: every topic and partition in the request's order.
pub(crate) struct OffsetDeleteCtx {
    header: RequestHeader,
    topics: Vec<(String, Vec<DeletePartition>)>,
}

impl OffsetDeleteCtx {
    pub(crate) fn header(&self) -> &RequestHeader {
        &self.header
    }

    /// Kafka's answer: a group's refusal alone, with no topics, as Kafka's broker merges the coordinator's error into
    /// its answer; otherwise every partition with its code.
    pub(crate) fn answer(self, response: &Response) -> OffsetDeleteResponse {
        let r = match response {
            Response::DeleteOffsets(r) if r.error == ErrorCode::NONE => r,
            Response::DeleteOffsets(r) => return Self::refused(coordinator_code(r.error)),
            other => {
                return Self::refused(
                    super::refusal(other).map_or(code::UNKNOWN_SERVER_ERROR, |(c, _)| coordinator_code(c)),
                );
            }
        };
        let native = |(rid, p): Tp| {
            r.resources
                .iter()
                .filter(|res| res.resource_id == rid)
                .flat_map(|res| &res.partitions)
                .find(|x| x.partition == p)
                .map_or(code::UNKNOWN_SERVER_ERROR, |x| coordinator_code(x.error))
        };
        let topics = self
            .topics
            .into_iter()
            .map(|(name, partitions)| OffsetDeleteResponseTopic {
                name,
                partitions: partitions
                    .into_iter()
                    .map(|(partition_index, decided)| OffsetDeleteResponsePartition {
                        partition_index,
                        error_code: decided.map_or_else(|c| c, native),
                        ..Default::default()
                    })
                    .collect(),
                ..Default::default()
            })
            .collect();
        OffsetDeleteResponse { error_code: code::NONE, throttle_time_ms: 0, topics, ..Default::default() }
    }

    fn refused(error_code: i16) -> OffsetDeleteResponse {
        OffsetDeleteResponse { error_code, ..Default::default() }
    }
}

/// `OffsetDelete`, version 0: the group checked as the other group requests (the consumer role, audited; the id;
/// `UNSUPPORTED_VERSION` below cluster version 0.5, `COORDINATOR_LOAD_IN_PROGRESS` while this node cannot tell), each topic by name (unknown, or not readable, audited) and each
/// partition (unknown) refused on its own, as Kafka's broker refuses them; the rest go to the coordinator as one native
/// `DeleteOffsets`, which answers the group's errors.
pub(super) fn offset_delete<R: Runtime, S: StateMachine>(at: Translating<'_, R, S>, r: OffsetDeleteRequest) -> Plan {
    let tenant = at.listener.tenant.clone();
    let native = |resources: Vec<TxnResource>| {
        Request::DeleteOffsets(DeleteOffsetsRequest { group_id: r.group_id.clone(), tenant: tenant.clone(), resources })
    };
    let answer = |response: OffsetDeleteResponse| {
        Then::Answer(Reply::Frame(frame::encode_response(&at.header, &KafkaResponse::OffsetDelete(response))))
    };
    let mut denied = Vec::new();
    if let Some(error) = group_refusal(&at, &r.group_id, || native(Vec::new()), &mut denied) {
        return Plan { side: Vec::new(), then: answer(OffsetDeleteCtx::refused(error)), denied };
    }
    if let Some(code) = at.coordinator_too_early() {
        return Plan { side: Vec::new(), then: answer(OffsetDeleteCtx::refused(code)), denied };
    }
    let named: Vec<Named> = r.topics.iter().map(|t| Named { name: t.name.clone(), id: [0; 16] }).collect();
    let known = known_of(&at, &named, false);
    let probe = |resource_id| native(vec![TxnResource { resource_id, partitions: Vec::new() }]);
    let found = resolve(&at, &named, false, &known, probe, &mut denied);
    let mut carried: std::collections::BTreeMap<u64, Vec<u32>> = std::collections::BTreeMap::new();
    let topics = r
        .topics
        .iter()
        .zip(found)
        .map(|(t, topic)| {
            let partitions = t
                .partitions
                .iter()
                .map(|p| {
                    let index = p.partition_index;
                    let decided = match topic {
                        Err(c) => Err(c),
                        Ok(res) => match u32::try_from(index).ok().filter(|&i| (i as usize) < res.partitions.len()) {
                            None => Err(code::UNKNOWN_TOPIC_OR_PARTITION),
                            Some(i) => {
                                carried.entry(res.resource_id).or_default().push(i);
                                Ok((res.resource_id, i))
                            }
                        },
                    };
                    (index, decided)
                })
                .collect();
            (t.name.clone(), partitions)
        })
        .collect();
    // The group's own errors come from the coordinator even when no partition is left to delete.
    let resources =
        carried.into_iter().map(|(resource_id, partitions)| TxnResource { resource_id, partitions }).collect();
    let ctx = OffsetDeleteCtx { header: at.header.clone(), topics };
    Plan { side: Vec::new(), then: Then::Native(Box::new((native(resources), KafkaCtx::OffsetDelete(ctx)))), denied }
}

/// A group as Kafka names it: its type, protocol type and state.
struct Kind {
    kind: &'static str,
    protocol_type: String,
    state: &'static str,
}

/// Kafka's name of a classic group's state.
fn classic_state(state: ClassicState) -> &'static str {
    match state {
        ClassicState::Empty => "Empty",
        ClassicState::PreparingRebalance => "PreparingRebalance",
        ClassicState::CompletingRebalance => "CompletingRebalance",
        ClassicState::Stable => "Stable",
    }
}

/// Kafka's name of a consumer group's state: `Reconciling` while a member has partitions to take or give up,
/// `Stable` otherwise. A group of the native state always has members, and its targets are computed with each
/// change, so it is never `Empty` or `Assigning`; only a share group stays when its last member goes ([`share_state`]).
fn consumer_state(g: &GroupMeta) -> &'static str {
    if g.members.values().any(|m| m.assigned != m.target || !m.revoking.is_empty()) { "Reconciling" } else { "Stable" }
}

/// Kafka's name of a share group's state: every assignment is its target at once, so only the members decide.
pub(super) fn share_state(g: &GroupMeta) -> &'static str {
    if g.members.is_empty() { "Empty" } else { "Stable" }
}

impl Clients {
    /// What the group under `key` is, as Kafka names it: a group of the native state (native or KIP-848) first, as
    /// the commit check reads it; then a classic group, as this leader's machine holds it or its record; then a group
    /// of committed offsets only, an empty classic group. `None` for no group.
    fn kafka_kind(&self, state: &GroupsState, key: &str) -> Option<Kind> {
        if let Some(g) = state.groups.get(key) {
            if g.kind == GroupKind::Share {
                return Some(Kind { kind: "share", protocol_type: "share".into(), state: share_state(g) });
            }
            return Some(Kind { kind: "consumer", protocol_type: "consumer".into(), state: consumer_state(g) });
        }
        if let Some((s, g)) = self.classic.current(key) {
            return Some(Kind { kind: "classic", protocol_type: g.protocol_type.clone(), state: classic_state(s) });
        }
        if let Some(g) = state.classic.get(key) {
            let s = if g.members.is_empty() { "Empty" } else { "Stable" };
            return Some(Kind { kind: "classic", protocol_type: g.protocol_type.clone(), state: s });
        }
        let committed = state.offsets.range((key.to_string(), 0, 0)..).next().is_some_and(|((g, _, _), _)| g == key);
        committed.then(|| Kind { kind: "classic", protocol_type: String::new(), state: "Empty" })
    }

    /// Serves a listing or description on the coordinator's leader.
    pub(super) fn kafka_group_admin<R: Runtime, S: StateMachine>(
        &mut self,
        outbox: Arc<Outbox>,
        admin: GroupAdmin,
        principal: &Principal,
        mechanism: u8,
        view: &ClusterView<'_>,
        groups: &mut Groups<R, S>,
    ) {
        let GroupAdmin { header, tenant, call } = admin;
        let ready = self.classic_ready(view, groups);
        let state = view.coordinator.and_then(|g| groups.get(&g)).map(|r| r.coordinator().groups());
        let incarnation = view.access.incarnation(&tenant);
        let key = |id: &str| ids::key(&tenant, incarnation, id);
        let response = match call {
            AdminCall::List { states, types } => {
                let (error_code, listed) = match (ready, state) {
                    (Ok(()), Some(state)) => (
                        code::NONE,
                        self.listed(state, &tenant, (principal, acl_host(&outbox.peer)), view, &states, &types),
                    ),
                    // A broker lists only the groups it coordinates, as Kafka's do.
                    (Err(code::NOT_COORDINATOR), _) | (_, None) => (code::NONE, Vec::new()),
                    (Err(code), _) => (code, Vec::new()),
                };
                KafkaResponse::ListGroups(ListGroupsResponse { error_code, groups: listed, ..Default::default() })
            }
            AdminCall::Describe(asked) => {
                let version = header.api_version;
                let described = asked
                    .into_iter()
                    .map(|(id, decided)| match (decided, ready, state) {
                        (Some(error_code), _, _) => DescribedGroup { group_id: id, error_code, ..Default::default() },
                        (None, Err(error_code), _) => DescribedGroup { group_id: id, error_code, ..Default::default() },
                        (None, Ok(()), None) => {
                            DescribedGroup { group_id: id, error_code: code::NOT_COORDINATOR, ..Default::default() }
                        }
                        (None, Ok(()), Some(state)) => {
                            let k = key(&id);
                            self.describe_classic(state, &k, id, version)
                        }
                    })
                    .collect();
                KafkaResponse::DescribeGroups(DescribeGroupsResponse { groups: described, ..Default::default() })
            }
            AdminCall::ConsumerDescribe(asked) => {
                let mut denied = Vec::new();
                let described = asked
                    .into_iter()
                    .map(|(id, decided)| match (decided, ready, state) {
                        (Some(error_code), _, _) => ConsumerGroup { group_id: id, error_code, ..Default::default() },
                        (None, Err(error_code), _) => ConsumerGroup { group_id: id, error_code, ..Default::default() },
                        (None, Ok(()), None) => {
                            ConsumerGroup { group_id: id, error_code: code::NOT_COORDINATOR, ..Default::default() }
                        }
                        (None, Ok(()), Some(state)) => {
                            let k = key(&id);
                            describe_consumer(
                                state,
                                &k,
                                id,
                                &tenant,
                                (principal, acl_host(&outbox.peer)),
                                view,
                                &mut denied,
                            )
                        }
                    })
                    .collect();
                for request in &denied {
                    self.record_denied(principal, mechanism, view, &outbox.peer, request, Some(&tenant));
                }
                KafkaResponse::ConsumerGroupDescribe(ConsumerGroupDescribeResponse {
                    groups: described,
                    ..Default::default()
                })
            }
            AdminCall::ShareDescribe(asked) => {
                let mut denied = Vec::new();
                let described = asked
                    .into_iter()
                    .map(|(id, decided)| match (decided, ready, state) {
                        (Some(error_code), _, _) => ShareGroup { group_id: id, error_code, ..Default::default() },
                        (None, Err(error_code), _) => ShareGroup { group_id: id, error_code, ..Default::default() },
                        (None, Ok(()), None) => {
                            ShareGroup { group_id: id, error_code: code::NOT_COORDINATOR, ..Default::default() }
                        }
                        (None, Ok(()), Some(state)) => {
                            let k = key(&id);
                            let who = (principal, acl_host(&outbox.peer));
                            describe_share(state, &k, id, &tenant, who, view, &mut denied)
                        }
                    })
                    .collect();
                for request in &denied {
                    self.record_denied(principal, mechanism, view, &outbox.peer, request, Some(&tenant));
                }
                KafkaResponse::ShareGroupDescribe(ShareGroupDescribeResponse {
                    groups: described,
                    ..Default::default()
                })
            }
        };
        outbox.kafka_fulfil(header.correlation_id as u32, Reply::Frame(frame::encode_response(&header, &response)));
    }

    /// Every group of `tenant`'s current incarnation the principal may see, filtered by state and type as Kafka
    /// filters them: states without regard to case or surrounding spaces, types without regard to case, and a type
    /// Kafka does not know matching no group.
    fn listed(
        &self,
        state: &GroupsState,
        tenant: &str,
        (principal, host): (&Principal, &str),
        view: &ClusterView<'_>,
        states: &[String],
        types: &[String],
    ) -> Vec<ListedGroup> {
        let states: BTreeSet<String> = states.iter().map(|s| s.trim().to_lowercase()).collect();
        let types: BTreeSet<String> = types.iter().map(|t| t.to_lowercase()).collect();
        let incarnation = view.access.incarnation(tenant);
        let keys: BTreeSet<&String> = state
            .groups
            .keys()
            .chain(state.classic.keys())
            .chain(self.classic.keys())
            .chain(state.offsets.keys().map(|(g, _, _)| g))
            .collect();
        keys.into_iter()
            .filter_map(|key| {
                let (t, i, id) = ids::parse(key);
                if t != tenant || i != incarnation || view.access.describe_group_id(principal, host, t, id).is_err() {
                    return None;
                }
                let k = self.kafka_kind(state, key)?;
                let state_ok = states.is_empty() || states.contains(&k.state.to_lowercase());
                let type_ok = types.is_empty() || types.contains(k.kind);
                (state_ok && type_ok).then(|| ListedGroup {
                    group_id: id.to_string(),
                    protocol_type: k.protocol_type,
                    group_state: k.state.into(),
                    group_type: k.kind.into(),
                    ..Default::default()
                })
            })
            .collect()
    }

    /// A group as Kafka's `DescribeGroups` describes it: a classic group with its members (their metadata for the
    /// chosen protocol only while `Stable`), a group of committed offsets only as an empty classic group, and any
    /// other, a consumer group or none, `Dead`, with `GROUP_ID_NOT_FOUND` from version 6.
    fn describe_classic(&self, state: &GroupsState, key: &str, group_id: String, version: i16) -> DescribedGroup {
        let classic: Option<(&'static str, &ClassicStable)> = if state.groups.contains_key(key) {
            None
        } else {
            self.classic
                .current(key)
                .map(|(s, g)| (classic_state(s), g))
                .or_else(|| state.classic.get(key).map(|g| (if g.members.is_empty() { "Empty" } else { "Stable" }, g)))
        };
        if let Some((s, g)) = classic {
            let stable = s == "Stable";
            let protocol = g.protocol.clone().filter(|_| stable).unwrap_or_default();
            let members = g
                .members
                .iter()
                .map(|(member_id, m)| DescribedGroupMember {
                    member_id: member_id.clone(),
                    group_instance_id: m.instance_id.clone(),
                    client_id: m.client_id.clone(),
                    client_host: m.client_host.clone(),
                    member_metadata: if stable {
                        m.protocols.iter().find(|(n, _)| *n == protocol).map(|(_, b)| b.clone()).unwrap_or_default()
                    } else {
                        bytes::Bytes::new()
                    },
                    member_assignment: m.assignment.clone(),
                    ..Default::default()
                })
                .collect();
            return DescribedGroup {
                group_id,
                group_state: s.into(),
                protocol_type: g.protocol_type.clone(),
                protocol_data: protocol,
                members,
                ..Default::default()
            };
        }
        let offsets_only = !state.groups.contains_key(key)
            && state.offsets.range((key.to_string(), 0, 0)..).next().is_some_and(|((g, _, _), _)| g == key);
        if offsets_only {
            return DescribedGroup { group_id, group_state: "Empty".into(), ..Default::default() };
        }
        let message = if state.groups.contains_key(key) {
            format!("Group {group_id} is not a classic group.")
        } else {
            format!("Group {group_id} not found.")
        };
        let (error_code, error_message) =
            if version >= 6 { (code::GROUP_ID_NOT_FOUND, Some(message)) } else { (code::NONE, None) };
        DescribedGroup { group_id, group_state: "Dead".into(), error_code, error_message, ..Default::default() }
    }
}

/// A group as Kafka's `ConsumerGroupDescribe` describes a consumer group: a group of the native state, KIP-848 or
/// native, with each member's subscription, assignment and target; any other, a share group too,
/// `GROUP_ID_NOT_FOUND`. A group that names
/// a topic the principal may not see is refused with `TOPIC_AUTHORIZATION_FAILED` and described no further, as Kafka
/// refuses it; the refusal is recorded in `denied`.
fn describe_consumer(
    state: &GroupsState,
    key: &str,
    group_id: String,
    tenant: &str,
    (principal, host): (&Principal, &str),
    view: &ClusterView<'_>,
    denied: &mut Vec<Request>,
) -> ConsumerGroup {
    let Some(g) = state.groups.get(key).filter(|g| g.kind != GroupKind::Share) else {
        let message = if state.groups.contains_key(key)
            || state.classic.contains_key(key)
            || state.offsets.range((key.to_string(), 0, 0)..).next().is_some_and(|((g, _, _), _)| g == key)
        {
            format!("Group {group_id} is not a consumer group.")
        } else {
            format!("Group {group_id} not found.")
        };
        return ConsumerGroup {
            group_id,
            error_code: code::GROUP_ID_NOT_FOUND,
            error_message: Some(message),
            ..Default::default()
        };
    };
    let name_of = |rid: u64| view.access.resources.get(&rid).filter(|(_, t)| t == tenant).map(|(n, _)| n.clone());
    let assignment = |tps: &BTreeSet<Tp>| {
        let mut by: std::collections::BTreeMap<u64, Vec<i32>> = std::collections::BTreeMap::new();
        for (r, p) in tps {
            by.entry(*r).or_default().push(i32::try_from(*p).unwrap_or(i32::MAX));
        }
        Assignment {
            topic_partitions: by
                .into_iter()
                .map(|(rid, partitions)| TopicPartitions {
                    topic_id: topic_id(rid),
                    topic_name: name_of(rid).unwrap_or_default(),
                    partitions,
                    ..Default::default()
                })
                .collect(),
            ..Default::default()
        }
    };
    let mut topics: BTreeSet<String> = BTreeSet::new();
    let members: Vec<Member> = g
        .members
        .iter()
        .map(|(member_id, m)| {
            let subscribed: Vec<String> = match (&m.topic_names, &m.pattern) {
                (Some(names), _) => names.iter().cloned().collect(),
                (None, Some(_)) => Vec::new(),
                (None, None) => m.subscribed.iter().filter_map(|r| name_of(*r)).filter(|n| kafka_name_ok(n)).collect(),
            };
            topics.extend(subscribed.iter().cloned());
            let held = m.subscribed.iter().chain(m.assigned.iter().chain(&m.target).map(|(r, _)| r));
            topics.extend(held.filter_map(|r| name_of(*r)));
            Member {
                member_id: member_id.clone(),
                instance_id: m.instance_id.clone(),
                rack_id: m.rack.clone(),
                member_epoch: m.epoch,
                client_id: m.client_id.clone(),
                client_host: m.client_host.clone(),
                subscribed_topic_names: subscribed,
                subscribed_topic_regex: m.pattern.clone(),
                assignment: assignment(&m.assigned),
                target_assignment: assignment(&m.target),
                member_type: if g.kind == GroupKind::Kafka { 1 } else { -1 },
                ..Default::default()
            }
        })
        .collect();
    if let Some(hidden) = topics.iter().find(|t| !view.access.may(principal, host, Operation::Describe, tenant, t)) {
        let rid = view.access.resources.iter().find(|(_, (n, t))| n == hidden && t == tenant).map(|(r, _)| *r);
        let resources =
            rid.map(|resource_id| TxnResource { resource_id, partitions: Vec::new() }).into_iter().collect();
        denied.push(Request::OffsetFetch(lotse_proto::OffsetFetchRequest {
            group_id: group_id.clone(),
            tenant: tenant.into(),
            require_stable: false,
            resources,
        }));
        return ConsumerGroup {
            group_id,
            error_code: code::TOPIC_AUTHORIZATION_FAILED,
            error_message: Some(
                "The described group uses topics that the client is not authorized to describe.".into(),
            ),
            ..Default::default()
        };
    }
    ConsumerGroup {
        group_id,
        group_state: consumer_state(g).into(),
        group_epoch: g.epoch,
        assignment_epoch: g.epoch,
        assignor_name: g.assignor().into(),
        members,
        ..Default::default()
    }
}
