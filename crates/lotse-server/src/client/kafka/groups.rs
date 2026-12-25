//! Kafka's group requests in the main loop (ADR 0154): `FindCoordinator` here, the classic group protocol's
//! requests checked here and served by the coordinator ([`super::classic`]), `ConsumerGroupHeartbeat` of Kafka's
//! consumer protocol (KIP-848) checked and translated here into the native `GroupHeartbeat`, which the native
//! coordinator serves with the member's details ([`Clients::group_heartbeat`]), and `OffsetCommit` and
//! `OffsetFetch`.
//!
//! Lotse has one coordinator for groups and transactional ids: the leader of the coordinator group. A Kafka
//! client asks any node, and every answer names that leader at the address the listener advertises for it, so a
//! client finds the node that answers its group requests whatever node it first reached.
//!
//! Committed offsets are the native ones (`GroupsState::offsets`), keyed by the group's coordinator key in the
//! listener's tenant (ADR 0062) and the stream's resource id: a commit from either dialect is one `GroupOffsets`
//! record, so a native member resumes where a Kafka consumer committed and the other way round, and a topic deleted
//! and created again under its name has a new resource id and nothing committed. A commit is checked here for what
//! the principal may do and what the topics are, then on the coordinator's leader against the group by its kind
//! ([`Clients::kafka_commit_check`]), and answered once its record is applied. `OffsetFetch` reads the coordinator's
//! applied state on its leader.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use lotse_kafka::frame::{self, KafkaResponse, RequestHeader};
use lotse_kafka::messages::consumer_group_heartbeat_response::{Assignment, TopicPartitions};
use lotse_kafka::messages::find_coordinator_response::Coordinator;
use lotse_kafka::messages::offset_commit_response::{OffsetCommitResponsePartition, OffsetCommitResponseTopic};
use lotse_kafka::messages::offset_fetch_response::{
    OffsetFetchResponseGroup, OffsetFetchResponsePartition, OffsetFetchResponsePartitions, OffsetFetchResponseTopic,
    OffsetFetchResponseTopics,
};
use lotse_kafka::messages::{
    ConsumerGroupHeartbeatRequest, ConsumerGroupHeartbeatResponse, FindCoordinatorRequest, FindCoordinatorResponse,
    OffsetCommitRequest, OffsetCommitResponse, OffsetFetchRequest, OffsetFetchResponse,
};
use lotse_kafka::wire;
use lotse_proto::{
    CommitOffsetsRequest, CommitOffsetsResponse, ErrorCode, GroupHeartbeatRequest, MetadataRequest, NO_OFFSET,
    OffsetCommitResource, Request, Response, TxnPartitionResult, TxnResource, TxnResourceResult, kind,
};
use lotse_raft::{NodeId, Role};
use lotse_rt::Runtime;

use super::classic::{ClassicCall, ClassicRequest, refusal};
use super::{
    KafkaCtx, KafkaListener, Plan, Reply, Then, Translating, advertised_at, code, kafka_error, kafka_name_ok, node_id,
    stream_by_id, stream_id_by_topic_id, topic_id, unseen_code,
};
use crate::client::coord::{Busy, Then as Written};
use crate::client::groups::{KafkaCommitter, KafkaMember, kafka_fetch_check};
use crate::client::{Clients, ClusterView, Outbox};
use crate::coordinator::CoordinatorState;
use crate::groups::{ASSIGNORS, Committed, GroupKind, MAX_TOPIC_NAMES_BYTES, Tp, offsets_record, topic_names_bytes};
use crate::leaders::Leaders;
use crate::replica::{Replica, StateMachine};
use crate::throttle::millis;
use crate::wire::GroupId;

/// Kafka's key types of `FindCoordinator`.
const GROUP: i8 = 0;
const TRANSACTION: i8 = 1;

/// The longest group or transactional id Kafka takes: a string's length is an `int16`.
pub(super) const MAX_ID_BYTES: usize = 32_767;

/// Whether `id` can name a group or a transactional id: not empty, no NUL (the coordinator's keys use it to
/// separate tenant and id, ADR 0062) and at most 32,767 bytes.
pub(super) fn id_ok(id: &str) -> bool {
    !id.is_empty() && id.len() <= MAX_ID_BYTES && !id.contains('\0')
}

/// The coordinator of every group and transactional id: the leader of the coordinator group as this node knows
/// it, at the address `listener` advertises for it, as `(node id, host, port)`; or Kafka's error number when
/// there is none to name (`COORDINATOR_NOT_AVAILABLE`).
///
/// A node that hosts the group names the leader its replica knows; any other the leader as the leaders
/// reported it (ADR 0151). The answer is a hint for the client: a node that is no longer the coordinator
/// answers `NOT_COORDINATOR` to a group request and the client asks again.
pub(super) fn kafka_coordinator<R: lotse_rt::Runtime, S: StateMachine>(
    view: &ClusterView<'_>,
    groups: &BTreeMap<GroupId, Replica<R, S>>,
    leaders: &Leaders,
    listener: &KafkaListener,
) -> Result<(i32, String, i32), i16> {
    let g = view.coordinator.ok_or(code::COORDINATOR_NOT_AVAILABLE)?;
    let leader: NodeId = groups
        .get(&g)
        .and_then(|r| r.raft_ref().leader())
        .or_else(|| leaders.leader(g, view.now).map(|(node, _)| node))
        .ok_or(code::COORDINATOR_NOT_AVAILABLE)?;
    let (host, _) =
        view.client_addrs.get(&leader).and_then(|a| a.rsplit_once(':')).ok_or(code::COORDINATOR_NOT_AVAILABLE)?;
    let (host, port) = advertised_at(listener, leader, host).ok_or(code::COORDINATOR_NOT_AVAILABLE)?;
    Ok((node_id(leader), host, port))
}

/// What one key of a `FindCoordinator` comes to: the coordinator, or Kafka's error and what to tell a person.
type Found = Result<(i32, String, i32), (i16, String)>;

/// `FindCoordinator`: from version 4 each of its keys is answered, before that the one.
pub(super) fn find_coordinator<R: lotse_rt::Runtime, S: StateMachine>(
    at: Translating<'_, R, S>,
    r: FindCoordinatorRequest,
) -> Plan {
    let version = at.header.api_version;
    let keys = if version >= 4 { r.coordinator_keys } else { vec![r.key] };
    let coordinator = kafka_coordinator(at.view, at.groups, at.leaders, &at.listener);
    let tenant = at.listener.tenant.as_str();
    let mut denied = Vec::new();
    let found: Vec<(String, Found)> = keys
        .into_iter()
        .map(|key| {
            let result = match r.key_type {
                // Each key is authorized first, then checked, as Kafka's `getCoordinator` does: `DESCRIBE` on the
                // group or transactional id (the viewer role), a refusal audited as denied.
                GROUP | TRANSACTION => {
                    let (allowed, error, invalid, what) = if r.key_type == GROUP {
                        let allowed = at.view.access.describe_group_id(at.principal, at.host, tenant, &key);
                        (allowed, code::GROUP_AUTHORIZATION_FAILED, code::INVALID_GROUP_ID, "a group id")
                    } else {
                        let allowed = at.view.access.describe_transactional_id(at.principal, at.host, tenant, &key);
                        (
                            allowed,
                            code::TRANSACTIONAL_ID_AUTHORIZATION_FAILED,
                            code::INVALID_REQUEST,
                            "a transactional id",
                        )
                    };
                    match allowed {
                        Ok(()) if !id_ok(&key) => Err((
                            invalid,
                            format!("{what} is not empty, holds no NUL and has at most {MAX_ID_BYTES} bytes"),
                        )),
                        Ok(()) => coordinator
                            .clone()
                            .map_err(|e| (e, "the coordinator group has no leader this node knows of".into())),
                        Err(why) => {
                            denied.push(Request::FindCoordinator(lotse_proto::FindCoordinatorRequest {
                                key_type: r.key_type as u8,
                                key: key.clone(),
                            }));
                            Err((error, why))
                        }
                    }
                }
                // Share groups come with plan 5; a key type Kafka does not have is no request it takes.
                _ => Err((code::INVALID_REQUEST, "this key type has no coordinator here".into())),
            };
            (key, result)
        })
        .collect();
    let response = answer(&at.header, found);
    let reply =
        Reply::Frame(lotse_kafka::frame::encode_response(&at.header, &KafkaResponse::FindCoordinator(response)));
    Plan { side: Vec::new(), then: Then::Answer(reply), denied }
}

/// Kafka's answer: the keys' results in `coordinators` from version 4, and before that the one in the answer
/// itself.
fn answer(header: &RequestHeader, found: Vec<(String, Found)>) -> FindCoordinatorResponse {
    let one = |(key, result): (String, Found)| match result {
        Ok((node_id, host, port)) => {
            Coordinator { key, node_id, host, port, error_message: None, ..Default::default() }
        }
        Err((error, message)) => Coordinator {
            key,
            node_id: -1,
            host: String::new(),
            port: -1,
            error_code: error,
            error_message: Some(message),
            ..Default::default()
        },
    };
    let mut response = FindCoordinatorResponse { error_message: None, ..Default::default() };
    if header.api_version >= 4 {
        response.coordinators = found.into_iter().map(one).collect();
    } else if let Some(first) = found.into_iter().next().map(one) {
        response.error_code = first.error_code;
        response.error_message = first.error_message;
        response.node_id = first.node_id;
        response.host = first.host;
        response.port = first.port;
    }
    response
}

/// A classic group request (`JoinGroup`, `SyncGroup`, `Heartbeat`, `LeaveGroup`) for `group_id`: refused with
/// `GROUP_AUTHORIZATION_FAILED` without the consumer role on the group in the listener's tenant (audited, checked
/// first, as Kafka's broker authorizes before its coordinator looks at the id), with `INVALID_GROUP_ID` for an id
/// no group can have, and with `UNSUPPORTED_VERSION` while the cluster version in force is below 0.5, which writes
/// no classic group (`COORDINATOR_LOAD_IN_PROGRESS` while this node cannot tell, ADR 0164); otherwise handed to the
/// coordinator.
pub(super) fn classic<R: lotse_rt::Runtime, S: StateMachine>(
    at: Translating<'_, R, S>,
    group_id: String,
    call: ClassicCall,
) -> Plan {
    let tenant = at.listener.tenant.as_str();
    let refuse =
        |code| Then::Answer(Reply::Frame(lotse_kafka::frame::encode_response(&at.header, &refusal(&at.header, code))));
    if at.view.access.check_group_id(at.principal, at.host, tenant, &group_id).is_err() {
        let denied = Request::GroupHeartbeat(lotse_proto::GroupHeartbeatRequest {
            group_id,
            tenant: tenant.to_string(),
            member_id: String::new(),
            member_epoch: 0,
            rebalance_timeout_ms: 0,
            subscribed: None,
            owned: None,
            instance_id: None,
            subscribed_pattern: None,
        });
        return Plan { side: Vec::new(), then: refuse(code::GROUP_AUTHORIZATION_FAILED), denied: vec![denied] };
    }
    let then = if !id_ok(&group_id) {
        refuse(code::INVALID_GROUP_ID)
    } else if let Some(code) = at.coordinator_too_early() {
        refuse(code)
    } else {
        let key = crate::client::ids::key(tenant, at.view.access.incarnation(tenant), &group_id);
        Then::Classic(Box::new(ClassicRequest { header: at.header.clone(), key, call }))
    };
    Plan { side: Vec::new(), then, denied: Vec::new() }
}

/// What a `ConsumerGroupHeartbeat` answer needs.
pub(crate) struct ConsumerHeartbeatCtx {
    header: RequestHeader,
}

/// A `ConsumerGroupHeartbeat` answer with only an error, as Kafka's coordinator writes a refusal: no member id, epoch
/// and interval 0.
fn heartbeat_refusal(header: &RequestHeader, error_code: i16, message: Option<String>) -> Reply {
    let response = ConsumerGroupHeartbeatResponse {
        error_code,
        error_message: message.map(wire::fit),
        member_id: None,
        ..Default::default()
    };
    Reply::Frame(frame::encode_response(header, &KafkaResponse::ConsumerGroupHeartbeat(response)))
}

impl ConsumerHeartbeatCtx {
    /// Kafka's answer for the native one: the member's id, epoch, interval and assignment, topics by id; a refusal
    /// with Kafka's code, `NOT_COORDINATOR` on a node that does not lead the coordinator group and
    /// `COORDINATOR_NOT_AVAILABLE` where it could not write in time, as Kafka's coordinator answers.
    pub(crate) fn answer(self, response: &Response) -> Reply {
        let error = |native: ErrorCode| match native {
            ErrorCode::NOT_LEADER => code::NOT_COORDINATOR,
            ErrorCode::REQUEST_TIMED_OUT | ErrorCode::COORDINATOR_NOT_AVAILABLE => code::COORDINATOR_NOT_AVAILABLE,
            other => kafka_error(other, code::GROUP_AUTHORIZATION_FAILED),
        };
        let h = match response {
            Response::GroupHeartbeat(h) if h.error == ErrorCode::NONE => h,
            Response::GroupHeartbeat(h) => return heartbeat_refusal(&self.header, error(h.error), None),
            other => {
                return match super::refusal(other) {
                    Some((native, message)) => heartbeat_refusal(&self.header, error(native), message),
                    None => heartbeat_refusal(&self.header, code::UNKNOWN_SERVER_ERROR, None),
                };
            }
        };
        let assignment = h.assignment.as_ref().map(|resources| Assignment {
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
        let response = ConsumerGroupHeartbeatResponse {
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
        Reply::Frame(frame::encode_response(&self.header, &KafkaResponse::ConsumerGroupHeartbeat(response)))
    }
}

/// Kafka's version of `ConsumerGroupHeartbeat` from which the member chooses its id
/// (`CONSUMER_GENERATED_MEMBER_ID_REQUIRED_VERSION`).
const MEMBER_CHOOSES_ID_FROM: i16 = 1;

/// Kafka's check of a heartbeat's fields before its coordinator reads it (`GroupCoordinatorService`'s
/// `throwIfConsumerGroupHeartbeatRequestIsInvalid`): what to tell the member, for `INVALID_REQUEST`. The group id is
/// checked before, with the other group requests' rule.
fn heartbeat_invalid(r: &ConsumerGroupHeartbeatRequest, version: i16) -> Option<&'static str> {
    let epoch = r.member_epoch;
    if (version >= MEMBER_CHOOSES_ID_FROM || epoch > 0 || epoch == -1) && r.member_id.is_empty() {
        return Some("MemberId can't be empty.");
    }
    if r.instance_id.as_deref() == Some("") {
        return Some("InstanceId can't be empty.");
    }
    if r.rack_id.as_deref() == Some("") {
        return Some("RackId can't be empty.");
    }
    match epoch {
        0 if r.rebalance_timeout_ms == -1 => Some("RebalanceTimeoutMs must be provided in first request."),
        0 if !r.topic_partitions.as_ref().is_some_and(Vec::is_empty) => {
            Some("TopicPartitions must be empty when (re-)joining.")
        }
        0 if r.subscribed_topic_names.is_none() && r.subscribed_topic_regex.is_none() => {
            Some("Either SubscribedTopicNames or SubscribedTopicRegex must be non-null when (re-)joining.")
        }
        -2 if r.instance_id.is_none() => Some("InstanceId can't be null."),
        e if e < -2 => Some("MemberEpoch is invalid."),
        _ => None,
    }
}

/// `ConsumerGroupHeartbeat`, versions 0 and 1 (KIP-848): the group checked as the other group requests (the consumer
/// role, audited; the id; `UNSUPPORTED_VERSION` below cluster version 0.5, which writes no Kafka group, and
/// `COORDINATOR_LOAD_IN_PROGRESS` while this node cannot tell, ADR 0164), the fields as
/// Kafka checks them (`INVALID_REQUEST`, and `UNSUPPORTED_ASSIGNOR` for an assignor other than `uniform` and
/// `range`), topics named by name refused with `TOPIC_AUTHORIZATION_FAILED` where the principal may not read one, as
/// Kafka refuses them; then the native `GroupHeartbeat` with the topics that exist as resource ids, for its access
/// check (owned partitions of a topic id no stream has are left out), the regular expression as the native pattern
/// (ADR 0073), an empty one as none, and the member's details beside it, the names as sent among them, which the
/// member keeps and the coordinator resolves with every heartbeat, so a topic created later joins.
pub(super) fn consumer_group_heartbeat<R: Runtime, S: StateMachine>(
    at: Translating<'_, R, S>,
    r: ConsumerGroupHeartbeatRequest,
) -> Plan {
    let version = at.header.api_version;
    let tenant = at.listener.tenant.clone();
    let refuse = |code: i16, message: Option<String>, denied: Vec<Request>| Plan {
        side: Vec::new(),
        then: Then::Answer(heartbeat_refusal(&at.header, code, message)),
        denied,
    };
    let native = |subscribed: Option<Vec<u64>>, owned: Option<Vec<TxnResource>>| {
        Request::GroupHeartbeat(GroupHeartbeatRequest {
            group_id: r.group_id.clone(),
            tenant: tenant.clone(),
            member_id: r.member_id.clone(),
            member_epoch: r.member_epoch,
            rebalance_timeout_ms: u32::try_from(r.rebalance_timeout_ms).unwrap_or(0),
            subscribed,
            owned,
            instance_id: r.instance_id.clone(),
            // An empty regex is none, as Kafka reads it (`isNotEmpty`): librdkafka sends one beside its names.
            subscribed_pattern: r.subscribed_topic_regex.clone().filter(|p| !p.is_empty()),
        })
    };
    let mut denied = Vec::new();
    if let Some(error) = group_refusal(&at, &r.group_id, || native(None, None), &mut denied) {
        return refuse(error, None, denied);
    }
    if let Some(code) = at.coordinator_too_early() {
        return refuse(code, None, denied);
    }
    if let Some(why) = heartbeat_invalid(&r, version) {
        return refuse(code::INVALID_REQUEST, Some(why.into()), denied);
    }
    if let Some(a) = r.server_assignor.as_deref().filter(|a| !ASSIGNORS.contains(a)) {
        let why = format!("ServerAssignor {a} is not supported. Supported assignors: {}.", ASSIGNORS.join(", "));
        return refuse(code::UNSUPPORTED_ASSIGNOR, Some(why), denied);
    }
    // The names the member keeps: only those Kafka can spell, which alone can ever name a stream, and no more than
    // its record may hold.
    let topic_names: Option<BTreeSet<String>> =
        r.subscribed_topic_names.as_ref().map(|n| n.iter().filter(|n| kafka_name_ok(n)).cloned().collect());
    if topic_names.as_ref().is_some_and(|n| topic_names_bytes(n) > MAX_TOPIC_NAMES_BYTES) {
        let why = format!("SubscribedTopicNames may take at most {MAX_TOPIC_NAMES_BYTES} bytes, 2 more per name.");
        return refuse(code::INVALID_REQUEST, Some(why), denied);
    }
    let subscribed = match &r.subscribed_topic_names {
        None => None,
        Some(names) => {
            let named: Vec<Named> = names.iter().map(|n| Named { name: n.clone(), id: [0; 16] }).collect();
            let known = known_of(&at, &named, false);
            let probe = |rid| native(Some(vec![rid]), None);
            let mut ids = BTreeSet::new();
            for found in resolve(&at, &named, false, &known, probe, &mut denied) {
                match found {
                    Ok(res) => {
                        ids.insert(res.resource_id);
                    }
                    // Kafka takes a subscription to a topic that does not exist (yet): the member keeps the name, and
                    // the coordinator resolves it with every heartbeat.
                    Err(code::UNKNOWN_TOPIC_OR_PARTITION) => {}
                    Err(error) => return refuse(error, None, denied),
                }
            }
            Some(ids.into_iter().collect())
        }
    };
    let owned = r.topic_partitions.as_ref().map(|topics| {
        topics
            .iter()
            .filter_map(|t| {
                let resource_id = stream_id_by_topic_id(at.view, &tenant, t.topic_id)?;
                let partitions = t.partitions.iter().filter_map(|&p| u32::try_from(p).ok()).collect();
                Some(TxnResource { resource_id, partitions })
            })
            .collect()
    });
    let member = KafkaMember {
        kind: GroupKind::Kafka,
        member_id: r.member_id.clone(),
        client_id: at.header.client_id.clone().unwrap_or_default(),
        client_host: String::new(),
        rack: r.rack_id.clone(),
        server_assignor: r.server_assignor.clone(),
        topic_names,
        topic_regex: r.subscribed_topic_regex.clone(),
    };
    let ctx = KafkaCtx::ConsumerGroupHeartbeat(ConsumerHeartbeatCtx { header: at.header.clone() });
    Plan { side: Vec::new(), then: Then::Member(Box::new((native(subscribed, owned), member, ctx))), denied }
}

/// Kafka's `offset.metadata.max.bytes`: the longest metadata a commit may carry.
pub(super) const MAX_METADATA_BYTES: usize = 4_096;

/// What an `OffsetCommit` comes to once the translation has checked it: what the coordinator checks against the
/// group and writes.
pub(crate) struct KafkaCommit {
    /// The group's coordinator key (ADR 0062).
    key: String,
    by: KafkaCommitter,
    /// The offsets to write, in the request's order.
    offsets: Vec<(Tp, Committed)>,
    ctx: OffsetCommitCtx,
}

/// What the answer to an `OffsetCommit` needs: every partition of the request in its order, with the code the
/// translation decided for it, or `None` for one the coordinator writes.
pub(crate) struct OffsetCommitCtx {
    header: RequestHeader,
    /// Each topic's name, id and partitions.
    topics: Vec<(String, [u8; 16], Vec<CommitPartition>)>,
}

/// A partition of an `OffsetCommit`: its index, and the code the translation decided, `None` for one to write.
type CommitPartition = (i32, Option<i16>);

impl OffsetCommitCtx {
    /// The answer, `code` for every partition the coordinator was to write.
    fn reply(&self, code: i16) -> Reply {
        let topics = self
            .topics
            .iter()
            .map(|(name, topic_id, partitions)| OffsetCommitResponseTopic {
                name: name.clone(),
                topic_id: *topic_id,
                partitions: partitions
                    .iter()
                    .map(|&(partition_index, decided)| OffsetCommitResponsePartition {
                        partition_index,
                        error_code: decided.unwrap_or(code),
                        ..Default::default()
                    })
                    .collect(),
                ..Default::default()
            })
            .collect();
        let response = OffsetCommitResponse { throttle_time_ms: 0, topics, ..Default::default() };
        Reply::Frame(frame::encode_response(&self.header, &KafkaResponse::OffsetCommit(response)))
    }

    /// The answer once the coordinator's record is written, or refused: the native code of the write, which is the
    /// same for every partition, as Kafka's coordinator answers a write that failed (`NOT_COORDINATOR` for a leader
    /// that lost its place, `COORDINATOR_NOT_AVAILABLE` for one that could not write in time).
    pub(crate) fn answer(self, response: &Response) -> Reply {
        let native = match response {
            Response::CommitOffsets(r) => {
                r.resources.iter().flat_map(|r| &r.partitions).map(|p| p.error).next().unwrap_or(ErrorCode::NONE)
            }
            other => super::refusal(other).map_or(ErrorCode::NONE, |(c, _)| c),
        };
        let code = match native {
            ErrorCode::NONE => code::NONE,
            ErrorCode::NOT_LEADER => code::NOT_COORDINATOR,
            ErrorCode::REQUEST_TIMED_OUT | ErrorCode::COORDINATOR_NOT_AVAILABLE => code::COORDINATOR_NOT_AVAILABLE,
            // A share group took the id before the commit applied, as the check before it answers.
            ErrorCode::GROUP_NOT_FOUND => code::GROUP_ID_NOT_FOUND,
            _ => code::UNKNOWN_SERVER_ERROR,
        };
        self.reply(code)
    }
}

/// A topic of a commit or fetch: by name before the version that names topics by id, else by id.
pub(super) struct Named {
    pub(super) name: String,
    pub(super) id: [u8; 16],
}

/// The streams of the listener's tenant that `topics` name and the principal may see, each with what the principal
/// may do with it: the stream, or Kafka's code for the topic. `probe` is the native request whose access check
/// stands for reading it; a refusal is recorded in `denied`.
pub(super) fn resolve<'k, R: Runtime, S: StateMachine>(
    at: &Translating<'_, R, S>,
    topics: &[Named],
    by_id: bool,
    known: &'k lotse_proto::MetadataResponse,
    probe: impl Fn(u64) -> Request,
    denied: &mut Vec<Request>,
) -> Vec<Result<&'k lotse_proto::ResourceMetadata, i16>> {
    let tenant = at.listener.tenant.as_str();
    topics
        .iter()
        .map(|t| {
            let unknown = if by_id { code::UNKNOWN_TOPIC_ID } else { code::UNKNOWN_TOPIC_OR_PARTITION };
            let name = if by_id { stream_by_id(at.view, tenant, t.id) } else { Some(t.name.clone()) };
            let Some(name) = name.filter(|n| kafka_name_ok(n)) else { return Err(unknown) };
            match known.resources.iter().find(|r| r.name == name) {
                Some(r) if r.error == ErrorCode::NONE && r.kind == kind::STREAM && r.tenant == tenant => {
                    let probe = probe(r.resource_id);
                    match at.view.access.check(at.principal, at.host, &probe) {
                        Ok(()) => Ok(r),
                        Err(_) => {
                            denied.push(probe);
                            Err(code::TOPIC_AUTHORIZATION_FAILED)
                        }
                    }
                }
                // This node's state may be behind (ADR 0145): the client asks again.
                Some(r) if r.error == ErrorCode::NOT_LEADER => Err(code::COORDINATOR_LOAD_IN_PROGRESS),
                _ if !by_id => Err(unseen_code(at.view.access, at.principal, at.host, tenant, &name, unknown)),
                _ => Err(unknown),
            }
        })
        .collect()
}

/// What the principal may see of the streams `topics` name.
pub(super) fn known_of<R: Runtime, S: StateMachine>(
    at: &Translating<'_, R, S>,
    topics: &[Named],
    by_id: bool,
) -> lotse_proto::MetadataResponse {
    let tenant = at.listener.tenant.as_str();
    let asked: BTreeSet<String> = topics
        .iter()
        .filter_map(|t| if by_id { stream_by_id(at.view, tenant, t.id) } else { Some(t.name.clone()) })
        .filter(|n| kafka_name_ok(n))
        .collect();
    crate::client::metadata(
        &MetadataRequest { names: if asked.is_empty() { vec![String::new()] } else { asked.into_iter().collect() } },
        at.view,
        at.groups,
        (at.principal, at.host),
    )
}

/// A group id refused before anything else: `GROUP_AUTHORIZATION_FAILED` without the consumer role on it in the
/// listener's tenant (with `denial` to record), `INVALID_GROUP_ID` for an id no group can have.
pub(super) fn group_refusal<R: Runtime, S: StateMachine>(
    at: &Translating<'_, R, S>,
    group_id: &str,
    denial: impl FnOnce() -> Request,
    denied: &mut Vec<Request>,
) -> Option<i16> {
    if at.view.access.check_group_id(at.principal, at.host, &at.listener.tenant, group_id).is_err() {
        denied.push(denial());
        return Some(code::GROUP_AUTHORIZATION_FAILED);
    }
    (!id_ok(group_id)).then_some(code::INVALID_GROUP_ID)
}

/// `OffsetCommit`, versions 2 to 10: the group checked here (role, id), each topic (unknown, not readable) and each
/// partition (unknown, metadata over 4,096 bytes) refused on its own, as Kafka refuses them, and the rest handed to
/// the coordinator.
pub(super) fn offset_commit<R: Runtime, S: StateMachine>(at: Translating<'_, R, S>, r: OffsetCommitRequest) -> Plan {
    let version = at.header.api_version;
    let by_id = version >= 10;
    let tenant = at.listener.tenant.clone();
    let mut denied = Vec::new();
    let named: Vec<Named> = r.topics.iter().map(|t| Named { name: t.name.clone(), id: t.topic_id }).collect();
    let native = |resources: Vec<OffsetCommitResource>| {
        Request::CommitOffsets(CommitOffsetsRequest {
            group_id: r.group_id.clone(),
            tenant: tenant.clone(),
            member_id: r.member_id.clone(),
            member_epoch: r.generation_id_or_member_epoch,
            resources,
        })
    };
    let refused = group_refusal(&at, &r.group_id, || native(Vec::new()), &mut denied);
    let probe = |resource_id| native(vec![OffsetCommitResource { resource_id, partitions: Vec::new() }]);
    // A group refused as a whole needs no topic looked up.
    let known = refused.is_none().then(|| known_of(&at, &named, by_id));
    let found = match &known {
        Some(known) => resolve(&at, &named, by_id, known, probe, &mut denied),
        None => Vec::new(),
    };
    let mut offsets = Vec::new();
    let mut topics = Vec::new();
    for (i, t) in r.topics.iter().enumerate() {
        let topic = refused.map_or_else(|| found[i], Err);
        let partitions = t
            .partitions
            .iter()
            .map(|p| {
                let decided = match topic {
                    Err(c) => Some(c),
                    Ok(res) => {
                        match u32::try_from(p.partition_index).ok().filter(|&i| (i as usize) < res.partitions.len()) {
                            None => Some(code::UNKNOWN_TOPIC_OR_PARTITION),
                            Some(_) if p.committed_metadata.as_ref().is_some_and(|m| m.len() > MAX_METADATA_BYTES) => {
                                Some(code::OFFSET_METADATA_TOO_LARGE)
                            }
                            Some(index) => {
                                // Kafka keeps a negative offset as given; Lotse has no offset below 0, and −1 is what
                                // Kafka reads as none: kept as none.
                                let committed = Committed {
                                    offset: u64::try_from(p.committed_offset).unwrap_or(NO_OFFSET),
                                    leader_term: u64::try_from(p.committed_leader_epoch).unwrap_or(0),
                                    metadata: p.committed_metadata.clone(),
                                };
                                offsets.push(((res.resource_id, index), committed));
                                None
                            }
                        }
                    }
                };
                (p.partition_index, decided)
            })
            .collect();
        topics.push((t.name.clone(), t.topic_id, partitions));
    }
    let ctx = OffsetCommitCtx { header: at.header.clone(), topics };
    let then = if offsets.is_empty() {
        Then::Answer(ctx.reply(code::NONE))
    } else {
        let key = crate::client::ids::key(&tenant, at.view.access.incarnation(&tenant), &r.group_id);
        let by = KafkaCommitter {
            member_id: r.member_id,
            instance_id: r.group_instance_id,
            generation: r.generation_id_or_member_epoch,
            version,
            transactional: false,
        };
        Then::Commit(Box::new(KafkaCommit { key, by, offsets, ctx }))
    };
    Plan { side: Vec::new(), then, denied }
}

/// The coordinator's applied state when this node is the coordinator's leader and has applied an entry of its
/// term; else `NOT_COORDINATOR`, or `COORDINATOR_LOAD_IN_PROGRESS` on a leader still applying.
fn coordinator_state<'g, R: Runtime, S: StateMachine>(
    view: &ClusterView<'_>,
    groups: &'g BTreeMap<GroupId, Replica<R, S>>,
) -> Result<&'g CoordinatorState, i16> {
    let replica = view.coordinator.and_then(|g| groups.get(&g)).ok_or(code::NOT_COORDINATOR)?;
    let raft = replica.raft_ref();
    if raft.role() != Role::Leader {
        return Err(code::NOT_COORDINATOR);
    }
    if raft.log().term_at(replica.applied()) != Some(raft.term()) {
        return Err(code::COORDINATOR_LOAD_IN_PROGRESS);
    }
    Ok(replica.coordinator())
}

/// One partition of an `OffsetFetch` answer: index, offset, leader epoch, metadata and code.
type FetchedPartition = (i32, i64, i32, Option<String>, i16);

/// One group of an `OffsetFetch` answer: its id, its code, and each topic's name, id and partitions.
struct FetchedGroup {
    group_id: String,
    error: i16,
    topics: Vec<(String, [u8; 16], Vec<FetchedPartition>)>,
}

/// A partition answered with nothing committed: offset and epoch −1, empty metadata, as Kafka writes it.
fn none_committed(index: i32, error: i16) -> FetchedPartition {
    (index, -1, -1, Some(String::new()), error)
}

/// What a committed offset reads as to Kafka: offset and leader epoch −1 for none, metadata never null.
fn as_fetched(index: i32, c: &Committed, error: i16) -> FetchedPartition {
    let offset = if c.offset == NO_OFFSET { -1 } else { i64::try_from(c.offset).unwrap_or(i64::MAX) };
    let epoch = if c.leader_term == 0 { -1 } else { i32::try_from(c.leader_term).unwrap_or(i32::MAX) };
    (index, offset, epoch, Some(c.metadata.clone().unwrap_or_default()), error)
}

/// The topics a group asks for, `None` for every topic it committed for, and their partitions.
type Asked = Option<Vec<(Named, Vec<i32>)>>;

/// The member an `OffsetFetch` of version 9 or later names for a group: its id and epoch; `(None, -1)` before.
type AskedBy = (Option<String>, i32);

/// `OffsetFetch`, versions 1 to 10: one group before version 8, several from it, each answered on its own from the
/// coordinator's applied state.
pub(super) fn offset_fetch<R: Runtime, S: StateMachine>(at: Translating<'_, R, S>, r: OffsetFetchRequest) -> Plan {
    let version = at.header.api_version;
    let asked: Vec<(String, Asked, AskedBy)> = if version >= 8 {
        r.groups
            .into_iter()
            .map(|g| {
                let topics = g.topics.map(|ts| {
                    ts.into_iter()
                        .map(|t| (Named { name: t.name, id: t.topic_id }, t.partition_indexes))
                        .collect::<Vec<_>>()
                });
                let by = if version >= 9 { (g.member_id, g.member_epoch) } else { (None, -1) };
                (g.group_id, topics, by)
            })
            .collect()
    } else {
        let topics = r.topics.map(|ts| {
            ts.into_iter().map(|t| (Named { name: t.name, id: [0; 16] }, t.partition_indexes)).collect::<Vec<_>>()
        });
        vec![(r.group_id, topics, (None, -1))]
    };
    let require_stable = r.require_stable && version >= 7;
    let state = coordinator_state(at.view, at.groups);
    let mut denied = Vec::new();
    let fetched: Vec<FetchedGroup> = asked
        .into_iter()
        .map(|(group_id, topics, by)| fetch_group(&at, group_id, topics, by, state, require_stable, &mut denied))
        .collect();
    let response = fetch_answer(version, fetched);
    let reply = Reply::Frame(frame::encode_response(&at.header, &KafkaResponse::OffsetFetch(response)));
    Plan { side: Vec::new(), then: Then::Answer(reply), denied }
}

/// One group of an `OffsetFetch`: refused as a whole for a member id and epoch that are not a member's and its
/// epoch ([`kafka_fetch_check`]), as Kafka refuses them from version 9.
fn fetch_group<R: Runtime, S: StateMachine>(
    at: &Translating<'_, R, S>,
    group_id: String,
    topics: Asked,
    (member_id, member_epoch): AskedBy,
    state: Result<&CoordinatorState, i16>,
    require_stable: bool,
    denied: &mut Vec<Request>,
) -> FetchedGroup {
    let version = at.header.api_version;
    let by_id = version >= 10;
    let tenant = at.listener.tenant.clone();
    let native = |resources: Vec<TxnResource>| {
        Request::OffsetFetch(lotse_proto::OffsetFetchRequest {
            group_id: group_id.clone(),
            tenant: tenant.clone(),
            require_stable,
            resources,
        })
    };
    // A group refused as a whole names the topics asked for before version 2, which has no code of the group's
    // own, as Kafka's answer does.
    let refuse = |error: i16, topics: &Asked| {
        let topics = match topics {
            Some(ts) if version < 2 => ts
                .iter()
                .map(|(t, ps)| (t.name.clone(), t.id, ps.iter().map(|&p| none_committed(p, error)).collect()))
                .collect(),
            _ => Vec::new(),
        };
        FetchedGroup { group_id: group_id.clone(), error, topics }
    };
    if let Some(error) = group_refusal(at, &group_id, || native(Vec::new()), denied) {
        return refuse(error, &topics);
    }
    let state = match state {
        Ok(s) => s,
        Err(error) => return refuse(error, &topics),
    };
    let key = crate::client::ids::key(&tenant, at.view.access.incarnation(&tenant), &group_id);
    if let Err(error) = kafka_fetch_check(state.groups(), &key, member_id.as_deref(), member_epoch) {
        return refuse(error, &topics);
    }
    let read = |rid: u64, p: u32| {
        let k = (key.clone(), rid, p);
        if require_stable && state.offset_pending(&k) {
            return Err(code::UNSTABLE_OFFSET_COMMIT);
        }
        Ok(state.groups().offsets.get(&k))
    };
    let partition = |rid: u64, index: i32| match u32::try_from(index).map(|p| read(rid, p)) {
        Ok(Ok(Some(c))) => as_fetched(index, c, code::NONE),
        Ok(Err(error)) => none_committed(index, error),
        _ => none_committed(index, code::NONE),
    };
    let probe = |resource_id| native(vec![TxnResource { resource_id, partitions: Vec::new() }]);
    let out = match topics {
        Some(asked) => {
            let named: Vec<Named> = asked.iter().map(|(t, _)| Named { name: t.name.clone(), id: t.id }).collect();
            let known = known_of(at, &named, by_id);
            let found = resolve(at, &named, by_id, &known, probe, denied);
            let mut out = Vec::new();
            for ((t, partitions), topic) in asked.into_iter().zip(found) {
                let answered = match topic {
                    Ok(res) => partitions.iter().map(|&p| partition(res.resource_id, p)).collect(),
                    // A name nobody can read under is a topic nothing was committed for, as Kafka answers it.
                    Err(code::UNKNOWN_TOPIC_OR_PARTITION) => {
                        partitions.iter().map(|&p| none_committed(p, code::NONE)).collect()
                    }
                    // The node's state is behind: the group as a whole asks again.
                    Err(code::COORDINATOR_LOAD_IN_PROGRESS) => {
                        return refuse(code::COORDINATOR_LOAD_IN_PROGRESS, &Some(Vec::new()));
                    }
                    Err(error) => partitions.iter().map(|&p| none_committed(p, error)).collect(),
                };
                out.push((t.name, t.id, answered));
            }
            out
        }
        // Every topic the group committed for that the principal may read, as Kafka leaves out the others.
        None => {
            let committed: BTreeSet<u64> = state
                .groups()
                .offsets
                .range((key.clone(), 0, 0)..)
                .take_while(|((g, _, _), _)| *g == key)
                .map(|((_, rid, _), _)| *rid)
                .collect();
            let mut out = Vec::new();
            for rid in committed {
                let stream = at.view.streams.iter().find(|s| s.resource_id == rid);
                let Some(stream) = stream
                    .filter(|s| kafka_name_ok(&s.name) && at.view.tenant_of(rid).as_deref() == Some(tenant.as_str()))
                else {
                    continue;
                };
                if at.view.access.check(at.principal, at.host, &probe(rid)).is_err() {
                    continue;
                }
                let partitions: Vec<i32> = state
                    .groups()
                    .offsets
                    .range((key.clone(), rid, 0)..=(key.clone(), rid, u32::MAX))
                    .map(|((_, _, p), _)| i32::try_from(*p).unwrap_or(i32::MAX))
                    .collect();
                let answered = partitions.iter().map(|&p| partition(rid, p)).collect();
                out.push((stream.name.clone(), topic_id(rid), answered));
            }
            out
        }
    };
    FetchedGroup { group_id, error: code::NONE, topics: out }
}

/// Kafka's answer to an `OffsetFetch` at `version`: the one group's topics and code before version 8 (its code from
/// version 2, its leader epochs from version 5), every group from it.
fn fetch_answer(version: i16, groups: Vec<FetchedGroup>) -> OffsetFetchResponse {
    if version >= 8 {
        let groups = groups
            .into_iter()
            .map(|g| OffsetFetchResponseGroup {
                group_id: g.group_id,
                error_code: g.error,
                topics: g
                    .topics
                    .into_iter()
                    .map(|(name, topic_id, partitions)| OffsetFetchResponseTopics {
                        name,
                        topic_id,
                        partitions: partitions
                            .into_iter()
                            .map(|(partition_index, offset, epoch, metadata, error_code)| {
                                OffsetFetchResponsePartitions {
                                    partition_index,
                                    committed_offset: offset,
                                    committed_leader_epoch: epoch,
                                    metadata,
                                    error_code,
                                    ..Default::default()
                                }
                            })
                            .collect(),
                        ..Default::default()
                    })
                    .collect(),
                ..Default::default()
            })
            .collect();
        return OffsetFetchResponse { throttle_time_ms: 0, groups, ..Default::default() };
    }
    let g = groups.into_iter().next().unwrap_or(FetchedGroup { group_id: String::new(), error: 0, topics: Vec::new() });
    let topics = g
        .topics
        .into_iter()
        .map(|(name, _, partitions)| OffsetFetchResponseTopic {
            name,
            partitions: partitions
                .into_iter()
                .map(|(partition_index, offset, epoch, metadata, error_code)| OffsetFetchResponsePartition {
                    partition_index,
                    committed_offset: offset,
                    committed_leader_epoch: if version >= 5 { epoch } else { -1 },
                    metadata,
                    error_code,
                    ..Default::default()
                })
                .collect(),
            ..Default::default()
        })
        .collect();
    OffsetFetchResponse { throttle_time_ms: 0, topics, error_code: g.error, ..Default::default() }
}

impl Clients {
    /// Serves an `OffsetCommit` on the coordinator's leader: the group checked by its kind
    /// ([`Clients::kafka_commit_check`]), then one `GroupOffsets` record, answered once applied. Any other node
    /// answers `NOT_COORDINATOR`, a leader still applying `COORDINATOR_LOAD_IN_PROGRESS`.
    pub(super) fn kafka_commit<R: Runtime, S: StateMachine>(
        &mut self,
        outbox: Arc<Outbox>,
        commit: KafkaCommit,
        view: &ClusterView<'_>,
        groups: &mut BTreeMap<GroupId, Replica<R, S>>,
    ) {
        let KafkaCommit { key, by, offsets, ctx } = commit;
        let id = ctx.header.correlation_id as u32;
        // The classic groups this term runs, which the check reads.
        if let Err(code) = self.classic_ready(view, groups) {
            return outbox.kafka_fulfil(id, ctx.reply(code));
        }
        let replica = match Self::coordinator(view, groups) {
            Ok((_, replica)) => replica,
            Err(_) => return outbox.kafka_fulfil(id, ctx.reply(code::NOT_COORDINATOR)),
        };
        let tps: BTreeSet<Tp> = offsets.iter().map(|(tp, _)| *tp).collect();
        let checked = self.kafka_commit_check(&key, &by, &tps, replica.coordinator().groups(), millis(view.now));
        if let Err(code) = checked {
            return outbox.kafka_fulfil(id, ctx.reply(code));
        }
        // Too long for one batch: Kafka's coordinator answers a commit it cannot write for its size so.
        let Some(record) = offsets_record(&key, &offsets) else {
            return outbox.kafka_fulfil(id, ctx.reply(code::INVALID_COMMIT_OFFSET_SIZE));
        };
        // The native answer of the write, one partition standing for all: the context writes Kafka's.
        let (resource_id, partition) = offsets[0].0;
        let written = CommitOffsetsResponse {
            resources: vec![TxnResourceResult {
                resource_id,
                partitions: vec![TxnPartitionResult { partition, error: ErrorCode::NONE }],
            }],
        };
        outbox.expect(id, super::KafkaCtx::OffsetCommit(ctx));
        let then = Written::Committed(written, key);
        self.propose_record(replica, view.now, record, Busy::Free, Some((outbox, id)), then);
    }
}
