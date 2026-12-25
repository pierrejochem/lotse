//! Kafka's share group requests (KIP-932): `ShareGroupHeartbeat`, checked here as `KafkaApis` and Kafka's group
//! coordinator check it and translated into the native `GroupHeartbeat` with a [`KafkaMember`] of kind
//! [`GroupKind::Share`], which the native coordinator serves ([`crate::client::Clients::group_heartbeat`]); and
//! `ShareGroupDescribe`, answered by the coordinator's leader from its applied state ([`describe_share`]).
//!
//! A share group is the third kind of group on the native group state (ADR 0154's rule: a group changes kind only
//! while it has no members, and a share group only while it holds no share states either). Its members name topics only, never a regular expression (Kafka's request has no field
//! for one), and no assignor: the group's is Kafka's `simple` ([`crate::groups::simple`]).

use std::collections::BTreeSet;

use lotse_auth::roles::Operation;
use lotse_kafka::frame::{self, KafkaResponse, RequestHeader};
use lotse_kafka::messages::share_group_describe_response::{
    Assignment, DescribedGroup as ShareGroup, Member, TopicPartitions as DescribedPartitions,
};
use lotse_kafka::messages::share_group_heartbeat_response::{Assignment as Assigned, TopicPartitions};
use lotse_kafka::messages::{ShareGroupHeartbeatRequest, ShareGroupHeartbeatResponse};
use lotse_kafka::wire;
use lotse_proto::{ErrorCode, GroupHeartbeatRequest, Request, Response, TxnResource};
use lotse_rt::Runtime;

use super::groups::{MAX_ID_BYTES, id_ok};
use super::{KafkaCtx, Plan, Reply, Then, Translating, code, kafka_error, kafka_name_ok, topic_id};
use crate::auth::Principal;
use crate::client::ClusterView;
use crate::client::groups::KafkaMember;
use crate::groups::{GroupKind, GroupsState, MAX_TOPIC_NAMES_BYTES, Tp, topic_names_bytes};
use crate::replica::StateMachine;

/// The longest member id Kafka's broker takes (`KafkaApis.isMemberIdValid`): a share consumer's is a UUID.
const MAX_MEMBER_ID_CHARS: usize = 36;

/// What a `ShareGroupHeartbeat` answer needs.
pub(crate) struct ShareHeartbeatCtx {
    header: RequestHeader,
}

/// A `ShareGroupHeartbeat` answer with only an error, as Kafka writes a refusal: no member id, epoch and interval 0.
fn refusal(header: &RequestHeader, error_code: i16, message: Option<String>) -> Reply {
    let response = ShareGroupHeartbeatResponse {
        error_code,
        error_message: message.map(wire::fit),
        member_id: None,
        ..Default::default()
    };
    Reply::Frame(frame::encode_response(header, &KafkaResponse::ShareGroupHeartbeat(response)))
}

impl ShareHeartbeatCtx {
    /// Kafka's answer for the native one: the member's id, epoch, interval and assignment, topics by id; a refusal
    /// with Kafka's code (`NOT_COORDINATOR` on a node that does not lead the coordinator group,
    /// `COORDINATOR_NOT_AVAILABLE` where it could not write in time, `GROUP_ID_NOT_FOUND` for a group of another kind
    /// or none, as Kafka's coordinator answers).
    pub(crate) fn answer(self, response: &Response) -> Reply {
        let error = |native: ErrorCode| match native {
            ErrorCode::NOT_LEADER => code::NOT_COORDINATOR,
            ErrorCode::REQUEST_TIMED_OUT | ErrorCode::COORDINATOR_NOT_AVAILABLE => code::COORDINATOR_NOT_AVAILABLE,
            other => kafka_error(other, code::GROUP_AUTHORIZATION_FAILED),
        };
        let h = match response {
            Response::GroupHeartbeat(h) if h.error == ErrorCode::NONE => h,
            Response::GroupHeartbeat(h) => return refusal(&self.header, error(h.error), None),
            other => {
                return match super::refusal(other) {
                    Some((native, message)) => refusal(&self.header, error(native), message),
                    None => refusal(&self.header, code::UNKNOWN_SERVER_ERROR, None),
                };
            }
        };
        let assignment = h.assignment.as_ref().map(|resources| Assigned {
            topic_partitions: resources
                .iter()
                .map(|r| TopicPartitions {
                    topic_id: topic_id(r.resource_id),
                    partitions: r.partitions.iter().map(|&p| i32::try_from(p).unwrap_or(i32::MAX)).collect(),
                    ..Default::default()
                })
                .collect(),
            ..Default::default()
        });
        let response = ShareGroupHeartbeatResponse {
            member_id: Some(h.member_id.clone()),
            member_epoch: h.member_epoch,
            // A member that left heartbeats no more.
            heartbeat_interval_ms: if h.member_epoch < 0 {
                0
            } else {
                i32::try_from(h.heartbeat_interval_ms).unwrap_or(i32::MAX)
            },
            assignment,
            ..Default::default()
        };
        Reply::Frame(frame::encode_response(&self.header, &KafkaResponse::ShareGroupHeartbeat(response)))
    }
}

/// Kafka's group coordinator's check of a share heartbeat's fields (`throwIfShareGroupHeartbeatRequestIsInvalid`):
/// what to tell the member, for `INVALID_REQUEST`. The member id was checked before, by the broker's rule. A group id
/// Lotse cannot key (a NUL, longer than a string may be) is refused here too.
fn invalid(r: &ShareGroupHeartbeatRequest) -> Option<String> {
    if r.group_id.is_empty() {
        return Some("GroupId can't be empty.".into());
    }
    if !id_ok(&r.group_id) {
        return Some(format!("GroupId must hold no NUL and have at most {MAX_ID_BYTES} bytes."));
    }
    if r.rack_id.as_deref() == Some("") {
        return Some("RackId can't be empty.".into());
    }
    match r.member_epoch {
        0 if r.subscribed_topic_names.as_ref().is_none_or(Vec::is_empty) => {
            Some("SubscribedTopicNames must be set in first request.".into())
        }
        e if e < -1 => Some("MemberEpoch is invalid.".into()),
        _ => None,
    }
}

/// `ShareGroupHeartbeat`, version 1 (KIP-932), in `KafkaApis.handleShareGroupHeartbeat`'s order: `READ` on the group
/// (the consumer role, `GROUP_AUTHORIZATION_FAILED`, audited); the member id, not empty and at most 36 characters
/// (`INVALID_REQUEST`); `DESCRIBE` on every topic named, whether a stream has it or not (ADR 0165), else
/// `TOPIC_AUTHORIZATION_FAILED` for the whole heartbeat, a visible stream's refusal audited. Then what the coordinator
/// checks: `UNSUPPORTED_VERSION` while cluster version 0.4 is in force, which writes no share group, and
/// `COORDINATOR_LOAD_IN_PROGRESS` while this node cannot tell (ADR 0164); the fields (`INVALID_REQUEST` with Kafka's
/// message). The rest is the native `GroupHeartbeat` with the member's details beside it, its topic names among them,
/// which the coordinator resolves with every heartbeat, so a topic created later joins.
pub(super) fn share_group_heartbeat<R: Runtime, S: StateMachine>(
    at: Translating<'_, R, S>,
    r: ShareGroupHeartbeatRequest,
) -> Plan {
    let tenant = at.listener.tenant.clone();
    let refuse = |code: i16, message: Option<String>, denied: Vec<Request>| Plan {
        side: Vec::new(),
        then: Then::Answer(refusal(&at.header, code, message)),
        denied,
    };
    let native = |subscribed: Option<Vec<u64>>| {
        Request::GroupHeartbeat(GroupHeartbeatRequest {
            group_id: r.group_id.clone(),
            tenant: tenant.clone(),
            member_id: r.member_id.clone(),
            member_epoch: r.member_epoch,
            // A share member has no rebalance timeout: nothing is ever revoked from it to wait for.
            rebalance_timeout_ms: 0,
            subscribed,
            owned: None,
            instance_id: None,
            subscribed_pattern: None,
        })
    };
    if at.view.access.check_group_id(at.principal, at.host, &tenant, &r.group_id).is_err() {
        return refuse(code::GROUP_AUTHORIZATION_FAILED, None, vec![native(None)]);
    }
    if r.member_id.is_empty() || r.member_id.chars().count() > MAX_MEMBER_ID_CHARS {
        return refuse(code::INVALID_REQUEST, Some("Invalid member id in the request.".into()), Vec::new());
    }
    let mut denied = Vec::new();
    let names: Option<BTreeSet<String>> = r.subscribed_topic_names.as_ref().map(|n| n.iter().cloned().collect());
    if let Some(names) = &names {
        let hidden: Vec<&String> = names
            .iter()
            .filter(|n| !at.view.access.may(at.principal, at.host, Operation::Describe, &tenant, n))
            .collect();
        if !hidden.is_empty() {
            // Only a name a stream has is a resource to name in the audit log (ADR 0165).
            for name in hidden {
                let stream = at.view.access.resources.iter().find(|(_, (n, t))| n == name && *t == tenant);
                if let Some((&resource_id, _)) = stream {
                    denied.push(Request::OffsetFetch(lotse_proto::OffsetFetchRequest {
                        group_id: r.group_id.clone(),
                        tenant: tenant.clone(),
                        require_stable: false,
                        resources: vec![TxnResource { resource_id, partitions: Vec::new() }],
                    }));
                }
            }
            return refuse(code::TOPIC_AUTHORIZATION_FAILED, None, denied);
        }
    }
    if let Some(code) = at.coordinator_too_early() {
        return refuse(code, None, denied);
    }
    if let Some(why) = invalid(&r) {
        return refuse(code::INVALID_REQUEST, Some(why), denied);
    }
    // The names the member keeps: only those Kafka can spell, which alone can ever name a stream, and no more than its
    // record may hold.
    let topic_names: Option<BTreeSet<String>> = names.map(|n| n.into_iter().filter(|n| kafka_name_ok(n)).collect());
    if topic_names.as_ref().is_some_and(|n| topic_names_bytes(n) > MAX_TOPIC_NAMES_BYTES) {
        let why = format!("SubscribedTopicNames may take at most {MAX_TOPIC_NAMES_BYTES} bytes, 2 more per name.");
        return refuse(code::INVALID_REQUEST, Some(why), denied);
    }
    let member = KafkaMember {
        kind: GroupKind::Share,
        member_id: r.member_id.clone(),
        client_id: at.header.client_id.clone().unwrap_or_default(),
        client_host: String::new(),
        rack: r.rack_id.clone(),
        server_assignor: None,
        topic_names,
        topic_regex: None,
    };
    let ctx = KafkaCtx::ShareGroupHeartbeat(ShareHeartbeatCtx { header: at.header.clone() });
    // The subscription travels as names only: the coordinator resolves them with what the principal may describe.
    Plan { side: Vec::new(), then: Then::Member(Box::new((native(None), member, ctx))), denied }
}

/// A group as Kafka's `ShareGroupDescribe` describes a share group (`ShareGroup.asDescribedGroup`): its state, epoch,
/// assignor and each member with its subscription and assignment, topics by id and name; any other group, or none,
/// `GROUP_ID_NOT_FOUND`. A group whose members hold a topic the principal may not describe is refused with
/// `TOPIC_AUTHORIZATION_FAILED` and described no further, as `KafkaApis.handleShareGroupDescribe` refuses it; the
/// refusal is recorded in `denied`.
///
/// Lotse's group epoch is raised with every change of membership or subscription, and every target is computed with
/// it, so the assignment epoch is the group epoch.
pub(super) fn describe_share(
    state: &GroupsState,
    key: &str,
    group_id: String,
    tenant: &str,
    (principal, host): (&Principal, &str),
    view: &ClusterView<'_>,
    denied: &mut Vec<Request>,
) -> ShareGroup {
    let Some(g) = state.groups.get(key).filter(|g| g.kind == GroupKind::Share) else {
        let message = if state.groups.contains_key(key)
            || state.classic.contains_key(key)
            || state.offsets.range((key.to_string(), 0, 0)..).next().is_some_and(|((g, _, _), _)| g == key)
        {
            format!("Group {group_id} is not a share group.")
        } else {
            format!("Share group {group_id} not found.")
        };
        return ShareGroup {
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
            // A stream gone since is left out, as Kafka leaves out a topic its metadata no longer has.
            topic_partitions: by
                .into_iter()
                .filter_map(|(rid, partitions)| {
                    let topic_name = name_of(rid)?;
                    Some(DescribedPartitions { topic_id: topic_id(rid), topic_name, partitions, ..Default::default() })
                })
                .collect(),
            ..Default::default()
        }
    };
    // Kafka checks the topics the members hold.
    let held: BTreeSet<String> =
        g.members.values().flat_map(|m| m.assigned.iter().map(|(r, _)| *r)).filter_map(name_of).collect();
    if let Some(hidden) = held.iter().find(|t| !view.access.may(principal, host, Operation::Describe, tenant, t)) {
        let rid = view.access.resources.iter().find(|(_, (n, t))| n == hidden && t == tenant).map(|(r, _)| *r);
        let resources =
            rid.map(|resource_id| TxnResource { resource_id, partitions: Vec::new() }).into_iter().collect();
        denied.push(Request::OffsetFetch(lotse_proto::OffsetFetchRequest {
            group_id: group_id.clone(),
            tenant: tenant.into(),
            require_stable: false,
            resources,
        }));
        return ShareGroup {
            group_id,
            error_code: code::TOPIC_AUTHORIZATION_FAILED,
            error_message: Some(
                "The group has described topic(s) that the client is not authorized to describe.".into(),
            ),
            ..Default::default()
        };
    }
    let members = g
        .members
        .iter()
        .map(|(member_id, m)| Member {
            member_id: member_id.clone(),
            rack_id: m.rack.clone(),
            member_epoch: m.epoch,
            client_id: m.client_id.clone(),
            client_host: m.client_host.clone(),
            subscribed_topic_names: m.topic_names.iter().flatten().cloned().collect(),
            assignment: assignment(&m.assigned),
            ..Default::default()
        })
        .collect();
    ShareGroup {
        group_id,
        group_state: super::group_admin::share_state(g).into(),
        group_epoch: g.epoch,
        assignment_epoch: g.epoch,
        assignor_name: g.assignor().into(),
        members,
        ..Default::default()
    }
}
