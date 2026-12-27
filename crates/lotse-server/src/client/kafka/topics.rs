//! Kafka's topic administration: `CreateTopics`, `DeleteTopics`,
//! `CreatePartitions`, and the topic configs (`DescribeConfigs`,
//! `AlterConfigs`, `IncrementalAlterConfigs`), translated into the native
//! `CreateStream`, `DeleteResource`, `CreatePartitions`, `AlterConfigs` and
//! `DescribeConfigs` (ADR 0150).
//!
//! Every write goes through [`Clients::forward`](super::Clients::forward):
//! Kafka's admin clients send them to any broker, and only the metadata
//! leader carries them out (ADR 0152). A write refused before anything was
//! written is answered `LEADER_NOT_AVAILABLE`, which Kafka's clients retry;
//! one whose answer was lost `REQUEST_TIMED_OUT`, since it may have been
//! carried out.
//!
//! A write to an existing topic names it as the client did, by name or
//! topic id ([`TopicRef`]), and the metadata leader resolves it
//! ([`resolve`]): whether it exists, whether the principal may see it, and
//! for an alter what the topic's configs become, all from the leader's
//! state. A node that has not yet applied a topic just created elsewhere
//! still carries out a write to it, as Kafka's controller does.
//!
//! A topic the principal may not see is unknown to it, by name
//! (`UNKNOWN_TOPIC_OR_PARTITION`) and by id (`UNKNOWN_TOPIC_ID`), as in
//! `Metadata`; a write to one is in the audit log as refused. Only a topic
//! it sees can be answered `TOPIC_AUTHORIZATION_FAILED`.
//!
//! What can be judged without the leader's state (names, counts, configs)
//! is checked here as Kafka checks it before anything is sent. A
//! `validate_only` request is judged here in full from this node's state,
//! writes nothing, and while this node may be behind, answers a name it
//! lacks `LEADER_NOT_AVAILABLE`, not unknown.
//!
//! The config requests also take Kafka's resource type `GROUP`, a group's
//! configs ([`group_configs`]).

use std::collections::{BTreeMap, BTreeSet};

use lotse_auth::roles::Operation;
use lotse_kafka::frame::{self, KafkaResponse, RequestHeader};
use lotse_kafka::messages::create_partitions_response::CreatePartitionsTopicResult;
use lotse_kafka::messages::create_topics_response::{CreatableTopicConfigs, CreatableTopicResult};
use lotse_kafka::messages::delete_topics_response::DeletableTopicResult;
use lotse_kafka::messages::describe_configs_response::{
    DescribeConfigsResourceResult, DescribeConfigsResult, DescribeConfigsSynonym,
};
use lotse_kafka::messages::{
    AlterConfigsRequest, AlterConfigsResponse, CreatePartitionsRequest, CreatePartitionsResponse, CreateTopicsRequest,
    CreateTopicsResponse, DeleteTopicsRequest, DeleteTopicsResponse, DescribeConfigsRequest, DescribeConfigsResponse,
    IncrementalAlterConfigsRequest, IncrementalAlterConfigsResponse, alter_configs_response,
    incremental_alter_configs_response,
};
use lotse_kafka::wire;
use lotse_proto::{ConfigEntry, ErrorCode, GroupIndex, Request, Response, config_source};

use super::super::admin::{SEGMENT_MS, parse_segment_ms, set_stream};
use super::super::{ClusterView, VERSION_UNKNOWN, Version};
use super::{KafkaCtx, Plan, Reply, Then, Translating, code, kafka_error, kafka_name_ok, topic_defaults, topic_id};
use crate::auth::Principal;
use crate::kafka_configs::{self, ConfigMapping, Kind, TOPIC_CONFIGS};
use crate::metadata::{Cleanup, DEFAULT_DELETE_RETENTION_MS, MAX_PARTITIONS, MetadataState, StreamChange};
use crate::replica::StateMachine;
use crate::version::KAFKA_SINCE;

mod group_configs;

/// Kafka's config resource types.
const TOPIC: i8 = 2;
const BROKER: i8 = 4;
const GROUP: i8 = 32;

/// Kafka's config sources.
const DYNAMIC_TOPIC_CONFIG: i8 = 1;
const DEFAULT_CONFIG: i8 = 5;

/// `IncrementalAlterConfigs`' operations.
const SET: i8 = 0;
const DELETE: i8 = 1;
const APPEND: i8 = 2;
const SUBTRACT: i8 = 3;

/// Why a manual placement is refused.
const PLACED_BY_LOTSE: &str = "Lotse places partitions itself; placing them by hand comes with \
                               AlterPartitionReassignments in a later release";

/// Native writes forwarded to the metadata leader, each with the Kafka
/// topic it resolves there, and how their answers, in the same order,
/// become Kafka's.
pub(crate) struct Writes {
    pub(super) requests: Vec<Forwarded>,
    pub(super) answer: Answer,
}

/// A native write and the Kafka topic the leader resolves it for.
pub(crate) type Forwarded = (Request, Option<TopicRef>);

/// Kafka's answer from the native answers to the writes, in their order.
pub(crate) type Answer = Box<dyn FnOnce(&[Response]) -> Reply + Send>;

/// A topic of a `CreateTopics`: name, answer, partitions, replication factor
/// and the configs it was created with.
type Creating = (String, Decided, i32, i16, BTreeMap<String, Option<String>>);

/// Kafka's error for a native one in the answer to a topic write: a refusal
/// before anything was written (`NOT_LEADER`, also from a forward that was
/// not sent, or a leader that has not applied its term yet) is
/// `LEADER_NOT_AVAILABLE`, which clients retry; a write whose fate is
/// unknown `REQUEST_TIMED_OUT`; the rest as [`kafka_error`] says.
pub(super) fn write_error(native: ErrorCode) -> i16 {
    match native {
        ErrorCode::NOT_LEADER | ErrorCode::COORDINATOR_NOT_AVAILABLE => code::LEADER_NOT_AVAILABLE,
        ErrorCode::REQUEST_TIMED_OUT => code::REQUEST_TIMED_OUT,
        other => kafka_error(other, code::TOPIC_AUTHORIZATION_FAILED),
    }
}

/// What a native refusal means for the Kafka request it answers.
#[derive(Debug, Clone, Copy)]
enum How {
    /// As [`write_error`] says.
    Plain,
    /// A config the leader refused: `INVALID_CONFIG`.
    Config,
    /// A partition count the leader refused: `INVALID_PARTITIONS`.
    Partitions,
    /// A topic asked for by id: unknown is `UNKNOWN_TOPIC_ID`.
    ById,
    /// A group's configs: a config the leader refused is `INVALID_CONFIG`,
    /// a principal it refused `GROUP_AUTHORIZATION_FAILED`.
    Group,
}

/// The Kafka error and message of a native answer to a write; `None` when
/// it succeeded.
fn failed(response: &Response, how: How) -> Option<(i16, Option<String>)> {
    let (error, message) = match response {
        Response::Admin(a) => (a.error, a.error_msg.clone()),
        Response::Create(c) => (c.error, c.error_msg.clone()),
        Response::Refused { code, message } => (*code, Some(message.clone())),
        Response::Error(code) => (*code, None),
        _ => return Some((code::UNKNOWN_SERVER_ERROR, None)),
    };
    if error == ErrorCode::NONE {
        return None;
    }
    let kafka = match (how, error) {
        (How::Config, ErrorCode::INVALID_REQUEST) => code::INVALID_CONFIG,
        (How::Partitions, ErrorCode::INVALID_REQUEST) => code::INVALID_PARTITIONS,
        (How::ById, ErrorCode::UNKNOWN_RESOURCE) => code::UNKNOWN_TOPIC_ID,
        (How::Group, ErrorCode::INVALID_REQUEST) => code::INVALID_CONFIG,
        (How::Group, ErrorCode::UNAUTHORIZED) => code::GROUP_AUTHORIZATION_FAILED,
        _ => write_error(error),
    };
    Some((kafka, message.filter(|m| !m.is_empty()).map(wire::fit)))
}

/// What one topic of a request comes to, before any answer.
enum Decided {
    /// Answered without writing.
    Done(i16, Option<String>),
    /// Answered from the native answer at this place.
    Sent(usize, How),
}

impl Decided {
    fn fail(error: i16, message: impl Into<String>) -> Decided {
        Decided::Done(error, Some(wire::fit(message.into())))
    }

    fn ok() -> Decided {
        Decided::Done(code::NONE, None)
    }

    /// Sends `request` for `topic`: answered from its native answer.
    fn send(requests: &mut Vec<Forwarded>, request: Request, topic: Option<TopicRef>, how: How) -> Decided {
        requests.push((request, topic));
        Decided::Sent(requests.len() - 1, how)
    }

    /// The topic's error and message once `responses` are in.
    fn outcome(&self, responses: &[Response]) -> (i16, Option<String>) {
        match self {
            Decided::Done(e, m) => (*e, m.clone()),
            Decided::Sent(i, how) => failed(&responses[*i], *how).unwrap_or((code::NONE, None)),
        }
    }
}

/// A Kafka topic a forwarded write concerns, which the metadata leader
/// resolves to its stream ([`resolve`]): by name, or by topic id, in the
/// listener's tenant; for an alter, Kafka's operations, which the leader
/// applies to the configs it holds.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct TopicRef {
    pub(crate) tenant: String,
    /// The name; `None` for a topic asked for by `id`.
    pub(crate) name: Option<String>,
    pub(crate) id: [u8; 16],
    /// An alter's operations, and whether they replace the topic's own
    /// configs (Kafka's `AlterConfigs`).
    pub(crate) alter: Option<(Vec<Op>, bool)>,
}

/// The encoding's version.
const TOPIC_REF_VERSION: u8 = 1;

impl TopicRef {
    fn by_name(tenant: &str, name: &str) -> TopicRef {
        TopicRef { tenant: tenant.into(), name: Some(name.into()), id: [0; 16], alter: None }
    }

    /// As `Forward` carries it (tag 0).
    pub(crate) fn encode(&self) -> bytes::Bytes {
        use bytes::BufMut;
        fn put_str(b: &mut bytes::BytesMut, s: &str) {
            b.put_u32_le(s.len() as u32);
            b.put_slice(s.as_bytes());
        }
        let mut b = bytes::BytesMut::new();
        b.put_u8(TOPIC_REF_VERSION);
        put_str(&mut b, &self.tenant);
        b.put_u8(u8::from(self.name.is_some()));
        if let Some(n) = &self.name {
            put_str(&mut b, n);
        }
        b.put_slice(&self.id);
        match &self.alter {
            None => b.put_u8(0),
            Some((ops, replace)) => {
                b.put_u8(1 + u8::from(*replace));
                b.put_u32_le(ops.len() as u32);
                for (name, op, value) in ops {
                    put_str(&mut b, name);
                    b.put_i8(*op);
                    b.put_u8(u8::from(value.is_some()));
                    if let Some(v) = value {
                        put_str(&mut b, v);
                    }
                }
            }
        }
        b.freeze()
    }

    pub(crate) fn decode(mut b: &[u8]) -> Result<TopicRef, String> {
        use bytes::Buf;
        let b = &mut b;
        let need = |b: &&[u8], n: usize| {
            if b.remaining() < n { Err("a Kafka topic reference is cut short".to_string()) } else { Ok(()) }
        };
        let get_str = |b: &mut &[u8]| -> Result<String, String> {
            need(b, 4)?;
            let n = b.get_u32_le() as usize;
            need(b, n)?;
            let s = String::from_utf8(b[..n].to_vec()).map_err(|_| "a name that is not UTF-8".to_string())?;
            b.advance(n);
            Ok(s)
        };
        need(b, 1)?;
        if b.get_u8() != TOPIC_REF_VERSION {
            return Err("a Kafka topic reference of an unknown version".into());
        }
        let tenant = get_str(b)?;
        need(b, 1)?;
        let name = if b.get_u8() != 0 { Some(get_str(b)?) } else { None };
        need(b, 17)?;
        let mut id = [0u8; 16];
        b.copy_to_slice(&mut id);
        let alter = match b.get_u8() {
            0 => None,
            kind @ (1 | 2) => {
                need(b, 4)?;
                let mut ops = Vec::new();
                for _ in 0..b.get_u32_le() {
                    let name = get_str(b)?;
                    need(b, 2)?;
                    let op = b.get_i8();
                    let value = if b.get_u8() != 0 { Some(get_str(b)?) } else { None };
                    ops.push((name, op, value));
                }
                Some((ops, kind == 2))
            }
            _ => return Err("an unknown kind of Kafka topic write".into()),
        };
        if b.has_remaining() {
            return Err("a Kafka topic reference has trailing bytes".into());
        }
        Ok(TopicRef { tenant, name, id, alter })
    }
}

/// What the metadata leader makes of a write for a Kafka topic.
pub(crate) enum Resolved {
    /// The native write, naming the topic's stream.
    Write(Request),
    /// The answer at once, and a request to record as denied: the topic is
    /// unknown, hidden from the principal, or the alter changes nothing.
    Answer(Response, Option<Request>),
}

/// Resolves `topic` for `request` on the metadata leader, from its state
/// `view` and `state`, as `principal` sees it.
pub(crate) fn resolve(
    topic: &TopicRef,
    mut request: Request,
    view: &ClusterView<'_>,
    state: Option<&MetadataState>,
    (principal, host): (&Principal, &str),
) -> Resolved {
    // Before the leader applied an entry of its term, its state may lack a
    // topic that exists (ADR 0145): nothing is written, ask again.
    if view.metadata_behind {
        let why = "the metadata leader has not caught up yet; nothing was written, ask again".to_string();
        return Resolved::Answer(Response::Refused { code: ErrorCode::COORDINATOR_NOT_AVAILABLE, message: why }, None);
    }
    let unknown = Response::Error(ErrorCode::UNKNOWN_RESOURCE);
    let found = match &topic.name {
        Some(name) => view
            .streams
            .iter()
            .find(|s| &s.name == name && view.tenant_of(s.resource_id).as_deref() == Some(topic.tenant.as_str()))
            .filter(|_| kafka_name_ok(name))
            .map(|s| (s.resource_id, name.clone())),
        None => super::stream_by_id(view, &topic.tenant, topic.id)
            .and_then(|name| view.streams.iter().find(|s| s.name == name).map(|s| (s.resource_id, name))),
    };
    let Some((id, name)) = found else { return Resolved::Answer(unknown, None) };
    match &mut request {
        Request::DeleteResource(r) => r.resource_id = id,
        Request::CreatePartitions(r) => r.resource_id = id,
        Request::AlterConfigs(r) => r.resource_id = id,
        _ => {}
    }
    // Unknown to whoever may not see it; the attempt is a refusal on record.
    if !view.access.may(principal, host, Operation::Describe, &topic.tenant, &name) {
        return Resolved::Answer(unknown, Some(request));
    }
    // Authorization first, then the comparison, as Kafka orders them: an
    // alter that would change nothing still needs the right to alter.
    if topic.alter.is_some()
        && let Err(why) = view.access.check(principal, host, &request)
    {
        return Resolved::Answer(Response::Refused { code: ErrorCode::UNAUTHORIZED, message: why }, Some(request));
    }
    if let (Some((ops, replace)), Request::AlterConfigs(r)) = (&topic.alter, &mut request) {
        let wanted = changes(ops, &own_configs(state, id), view.admin.retention, *replace)
            .and_then(|c| checked(&c, view.admin.max_batch_bytes));
        let wanted = match wanted {
            Ok(w) => w,
            Err((_, why)) => {
                return Resolved::Answer(Response::Refused { code: ErrorCode::INVALID_REQUEST, message: why }, None);
            }
        };
        if wanted.is_empty() {
            let unchanged = lotse_proto::AdminResponse { error: ErrorCode::NONE, error_msg: None, leader_hint: None };
            return Resolved::Answer(Response::Admin(unchanged), None);
        }
        for (k, v) in wanted {
            match v {
                Some(v) => r.set.push((k, v)),
                None => r.delete.push(k),
            }
        }
    }
    Resolved::Write(request)
}

/// Where a topic stands for the principal.
enum Found {
    /// A stream of the listener's tenant it may see: its resource id.
    Seen(u64, String),
    /// A stream of the tenant it may not see: unknown to it, the attempt
    /// audited.
    Hidden(u64),
    /// No such topic, or this node's state may be behind (ADR 0145).
    Missing { behind: bool },
}

impl<R: lotse_rt::Runtime, S: StateMachine> Translating<'_, R, S> {
    /// The metadata state this node has applied.
    pub(super) fn state(&self) -> Option<&MetadataState> {
        self.view.admin.metadata.and_then(|g| self.groups.get(&g)).map(|r| r.metadata())
    }

    fn found(&self, id: u64, name: &str) -> Found {
        let tenant = self.listener.tenant.as_str();
        if self.view.access.may(self.principal, self.host, Operation::Describe, tenant, name) {
            Found::Seen(id, name.to_string())
        } else {
            Found::Hidden(id)
        }
    }

    /// The topic `name` of the listener's tenant.
    fn topic(&self, name: &str) -> Found {
        let tenant = self.listener.tenant.as_str();
        let stream = self.view.streams.iter().find(|s| s.name == name);
        match stream {
            Some(s) if kafka_name_ok(name) && self.view.tenant_of(s.resource_id).as_deref() == Some(tenant) => {
                self.found(s.resource_id, name)
            }
            _ => Found::Missing { behind: self.view.metadata_behind },
        }
    }

    /// The topic whose id is `id` in the listener's tenant.
    fn topic_by_id(&self, id: [u8; 16]) -> Found {
        match super::stream_by_id(self.view, &self.listener.tenant, id) {
            Some(name) => {
                let resource_id = self.view.streams.iter().find(|s| s.name == name).map_or(0, |s| s.resource_id);
                self.found(resource_id, &name)
            }
            None => Found::Missing { behind: self.view.metadata_behind },
        }
    }

    /// Refuses `request` as the native access check would: `Some` with
    /// Kafka's answer, the request recorded as denied.
    fn refused(&self, request: Request, denied: &mut Vec<Request>) -> Option<Decided> {
        let why = self.view.access.check(self.principal, self.host, &request).err()?;
        denied.push(request);
        Some(Decided::fail(code::TOPIC_AUTHORIZATION_FAILED, why))
    }

    /// Whether a name is held by any resource of the cluster: names are
    /// unique in the cluster.
    fn taken(&self, name: &str) -> bool {
        name == crate::audit::NAME
            || self.view.streams.iter().any(|s| s.name == name)
            || self.view.queues.iter().any(|q| q.name == name)
            || self.view.exchanges.iter().any(|x| x.name == name)
    }
}

/// The answer for a topic that is not found, and the denial to audit for
/// one the principal may not see.
fn not_found(found: &Found, unknown: i16, denied: &mut Vec<Request>, hidden: impl FnOnce(u64) -> Request) -> Decided {
    match found {
        Found::Hidden(id) => {
            denied.push(hidden(*id));
            Decided::Done(unknown, None)
        }
        Found::Missing { behind: true } => {
            Decided::fail(code::LEADER_NOT_AVAILABLE, "this broker's view of the topics may be behind; ask again")
        }
        _ => Decided::Done(unknown, None),
    }
}

/// Names given more than once in a request.
fn repeated<'a>(names: impl Iterator<Item = &'a str>) -> BTreeSet<String> {
    let mut seen = BTreeSet::new();
    let mut twice = BTreeSet::new();
    for n in names {
        if !seen.insert(n) {
            twice.insert(n.to_string());
        }
    }
    twice
}

/// A native setting's value as Lotse reports it when the stream does not set
/// it.
fn lotse_default(name: &str, retention: crate::RetentionConfig) -> Option<String> {
    let limit = |v: Option<u64>| v.map_or(-1, |v| v as i64).to_string();
    match name {
        "retention.ms" => Some(limit(retention.ms)),
        "retention.bytes" => Some(limit(retention.bytes)),
        "cleanup.policy" => Some(Cleanup::Delete.name().into()),
        "delete.retention.ms" => Some(DEFAULT_DELETE_RETENTION_MS.to_string()),
        "segment.ms" => Some(retention.segment_ms.to_string()),
        _ => None,
    }
}

/// `configs` unless the `min.insync.replicas` they set is more than the
/// topic's `replication` replicas (ADR 0150): `INVALID_CONFIG`.
fn insync_fits(
    configs: BTreeMap<String, Option<String>>,
    replication: usize,
) -> Result<BTreeMap<String, Option<String>>, (i16, String)> {
    if let Some(Some(v)) = configs.get(kafka_configs::MIN_INSYNC_REPLICAS) {
        kafka_configs::check_min_insync(v, replication).map_err(|why| (code::INVALID_CONFIG, why))?;
    }
    Ok(configs)
}

/// Configs as a topic's own: each set one checked as Kafka checks it, a
/// native one as its setting does. `Err` is Kafka's code and message.
fn checked(
    configs: &BTreeMap<String, Option<String>>,
    max_batch_bytes: Option<usize>,
) -> Result<BTreeMap<String, Option<String>>, (i16, String)> {
    let invalid = |why: String| (code::INVALID_CONFIG, why);
    let mut native = StreamChange::default();
    let mut out = BTreeMap::new();
    for (name, value) in configs {
        let value = match kafka_configs::mapping(name) {
            ConfigMapping::Unknown => return Err(invalid(kafka_configs::unknown(name))),
            ConfigMapping::Native(SEGMENT_MS) => match value {
                Some(v) => Some(parse_segment_ms(v).map_err(invalid)?.to_string()),
                None => None,
            },
            ConfigMapping::Native(n) => {
                let v = value.as_ref().map(|v| v.trim().to_string());
                set_stream(&mut native, n, v.as_ref()).map_err(invalid)?;
                v
            }
            ConfigMapping::Stored | ConfigMapping::Real(_) => match value {
                Some(v) => Some(kafka_configs::check(name, v, max_batch_bytes).map_err(invalid)?),
                None => None,
            },
        };
        out.insert(name.clone(), value);
    }
    Ok(out)
}

/// Why a Kafka topic config is refused below cluster version 0.5.
fn need_0_5() -> String {
    super::super::admin::kafka_configs_need_0_5()
}

/// A finished frame.
fn frame(header: &RequestHeader, response: KafkaResponse) -> Reply {
    Reply::Frame(frame::encode_response(header, &response))
}

/// What a plan of writes is: none to send means the answer at once.
fn writes(requests: Vec<Forwarded>, denied: Vec<Request>, answer: Answer) -> Plan {
    if requests.is_empty() {
        return Plan { side: Vec::new(), then: Then::Answer(answer(&[])), denied };
    }
    Plan { side: Vec::new(), then: Then::Writes(Writes { requests, answer }), denied }
}

/// `CreateTopics`: each topic a native `CreateStream` in the listener's
/// tenant, its stored configs with it.
pub(super) fn create_topics<R: lotse_rt::Runtime, S: StateMachine>(
    at: Translating<'_, R, S>,
    r: CreateTopicsRequest,
) -> Plan {
    let tenant = at.listener.tenant.clone();
    let (default_partitions, default_replication) = topic_defaults(at.view);
    let nodes = at.view.admin.nodes.len();
    let version = at.kafka_version();
    let twice = repeated(r.topics.iter().map(|t| t.name.as_str()));
    let mut requests = Vec::new();
    let mut denied = Vec::new();
    // Per topic: its answer, and what it was created with.
    let mut decided: Vec<Creating> = Vec::new();
    for t in r.topics {
        let name = t.name;
        let mut given = BTreeMap::new();
        let decision = (|| {
            if twice.contains(&name) {
                return Decided::fail(code::INVALID_REQUEST, format!("the request names topic {name} more than once"));
            }
            if !kafka_name_ok(&name) {
                return Decided::fail(
                    code::INVALID_TOPIC_EXCEPTION,
                    format!(
                        "Topic name \"{name}\" is illegal: 1 to 249 of ASCII alphanumerics, '.', '_' and '-', \
                         and not '.' or '..'"
                    ),
                );
            }
            if !t.assignments.is_empty() {
                return Decided::fail(code::INVALID_REQUEST, PLACED_BY_LOTSE);
            }
            let partitions = match t.num_partitions {
                -1 => default_partitions,
                n if n >= 1 && n as u32 <= MAX_PARTITIONS => n as u32,
                _ => {
                    let why = format!("Number of partitions must be 1 to {MAX_PARTITIONS}, or -1 for the default.");
                    return Decided::fail(code::INVALID_PARTITIONS, why);
                }
            };
            let replication = match t.replication_factor {
                -1 => default_replication,
                n if n >= 1 && (n as usize) <= nodes => n as u8,
                n if n < 1 => {
                    let why = "Replication factor must be larger than 0, or -1 to use the default value.";
                    return Decided::fail(code::INVALID_REPLICATION_FACTOR, why);
                }
                n => {
                    let why = format!(
                        "Unable to replicate the partition {n} time(s): The target replication factor of {n} cannot \
                         be reached because only {nodes} broker(s) are registered."
                    );
                    return Decided::fail(code::INVALID_REPLICATION_FACTOR, why);
                }
            };
            let mut configs = BTreeMap::new();
            for c in &t.configs {
                let Some(v) = &c.value else {
                    let why = format!("Null value not supported for topic configs: {}", c.name);
                    return Decided::fail(code::INVALID_CONFIG, why);
                };
                if configs.insert(c.name.clone(), Some(v.clone())).is_some() {
                    return Decided::fail(code::INVALID_CONFIG, format!("{} is given twice", c.name));
                }
            }
            let configs = match checked(&configs, at.view.admin.max_batch_bytes)
                .and_then(|c| insync_fits(c, usize::from(replication)))
            {
                Ok(c) => c,
                Err((e, why)) => return Decided::fail(e, why),
            };
            // What 0.5 brought, while this node cannot tell whether it is in force (ADR 0164): asked again.
            let new = configs.keys().any(|k| kafka_configs::stored(k)) || configs.contains_key(SEGMENT_MS);
            if new && version == Version::Unknown {
                return Decided::fail(code::LEADER_NOT_AVAILABLE, VERSION_UNKNOWN);
            }
            if version == Version::NotYet && configs.keys().any(|k| kafka_configs::stored(k)) {
                return Decided::fail(code::UNSUPPORTED_VERSION, need_0_5());
            }
            if version == Version::NotYet && configs.contains_key(SEGMENT_MS) {
                let why = format!(
                    "{SEGMENT_MS} at creation needs cluster version {}; set it with IncrementalAlterConfigs once the \
                     topic exists",
                    crate::version::display(KAFKA_SINCE)
                );
                return Decided::fail(code::INVALID_CONFIG, why);
            }
            let create = Request::CreateStream(lotse_proto::CreateStreamRequest {
                name: name.clone(),
                tenant: tenant.clone(),
                partitions,
                replication,
                configs: configs.iter().filter_map(|(k, v)| Some((k.clone(), v.clone()?))).collect(),
            });
            given = configs;
            if !r.validate_only {
                // Whether the name is free, and whether the principal may
                // create it, the metadata leader decides.
                return Decided::send(&mut requests, create, None, How::Config);
            }
            // Who may create a name may see it: only then is it said to exist.
            if let Some(refused) = at.refused(create, &mut denied) {
                return refused;
            }
            if at.taken(&name) {
                return Decided::fail(code::TOPIC_ALREADY_EXISTS, format!("Topic '{name}' already exists."));
            }
            Decided::ok()
        })();
        let (partitions, replication) = match &decision {
            Decided::Done(code::NONE, _) | Decided::Sent(..) => {
                let p = if t.num_partitions == -1 { default_partitions as i32 } else { t.num_partitions };
                let r = if t.replication_factor == -1 { i16::from(default_replication) } else { t.replication_factor };
                (p, r)
            }
            _ => (-1, -1),
        };
        decided.push((name, decision, partitions, replication, given));
    }
    let header = at.header.clone();
    let retention = at.view.admin.retention;
    let answer = Box::new(move |responses: &[Response]| {
        let topics = decided
            .into_iter()
            .map(|(name, decision, num_partitions, replication_factor, given)| {
                let (error_code, error_message) = decision.outcome(responses);
                if error_code != code::NONE {
                    return CreatableTopicResult {
                        name,
                        error_code,
                        error_message,
                        num_partitions: -1,
                        replication_factor: -1,
                        configs: None,
                        ..Default::default()
                    };
                }
                let resource_id = match &decision {
                    Decided::Sent(i, _) => match &responses[*i] {
                        Response::Create(c) => c.resource_id,
                        _ => 0,
                    },
                    // Validated only: no id yet.
                    Decided::Done(..) => 0,
                };
                let configs = TOPIC_CONFIGS
                    .iter()
                    .map(|c| {
                        let (value, source) = match given.get(c.name).cloned().flatten() {
                            Some(v) => (v, DYNAMIC_TOPIC_CONFIG),
                            None => (
                                lotse_default(c.name, retention).unwrap_or_else(|| c.default.to_string()),
                                DEFAULT_CONFIG,
                            ),
                        };
                        CreatableTopicConfigs {
                            name: c.name.into(),
                            value: Some(value),
                            read_only: false,
                            config_source: source,
                            is_sensitive: false,
                            ..Default::default()
                        }
                    })
                    .collect();
                CreatableTopicResult {
                    name,
                    topic_id: if resource_id == 0 { [0; 16] } else { topic_id(resource_id) },
                    error_code,
                    error_message,
                    num_partitions,
                    replication_factor,
                    configs: Some(configs),
                    ..Default::default()
                }
            })
            .collect();
        frame(&header, KafkaResponse::CreateTopics(CreateTopicsResponse { topics, ..Default::default() }))
    });
    writes(requests, denied, answer)
}

/// `DeleteTopics`, by name or (from version 6) by id: each a native
/// `DeleteResource`.
pub(super) fn delete_topics<R: lotse_rt::Runtime, S: StateMachine>(
    at: Translating<'_, R, S>,
    r: DeleteTopicsRequest,
) -> Plan {
    // `(name, id)` as asked: a name, else an id.
    let asked: Vec<(Option<String>, [u8; 16])> = if at.header.api_version >= 6 {
        r.topics.into_iter().map(|t| (t.name.filter(|n| !n.is_empty()), t.topic_id)).collect()
    } else {
        r.topic_names.into_iter().map(|n| (Some(n), [0; 16])).collect()
    };
    let twice = repeated(asked.iter().filter_map(|(n, _)| n.as_deref()));
    let mut seen_ids = BTreeSet::new();
    let mut requests = Vec::new();
    let tenant = at.listener.tenant.clone();
    let mut decided: Vec<(Option<String>, [u8; 16], Decided)> = Vec::new();
    for (name, id) in asked {
        let repeated = match &name {
            Some(n) => twice.contains(n),
            None => !seen_ids.insert(id),
        };
        if repeated {
            let refused = Decided::fail(code::INVALID_REQUEST, "the request names a topic more than once");
            decided.push((name, id, refused));
            continue;
        }
        // The leader resolves the topic; the answer names it as this node
        // knows it, if it may.
        let (topic, how, shown) = match &name {
            Some(n) => {
                let shown = match at.topic(n) {
                    Found::Seen(resource_id, _) => topic_id(resource_id),
                    _ => id,
                };
                (TopicRef::by_name(&tenant, n), How::Plain, (name.clone(), shown))
            }
            None => {
                let shown = match at.topic_by_id(id) {
                    Found::Seen(_, n) => Some(n),
                    _ => None,
                };
                (TopicRef { tenant: tenant.clone(), name: None, id, alter: None }, How::ById, (shown, id))
            }
        };
        let delete = Request::DeleteResource(lotse_proto::DeleteResourceRequest { resource_id: 0, if_empty: false });
        let decision = Decided::send(&mut requests, delete, Some(topic), how);
        decided.push((shown.0, shown.1, decision));
    }
    let header = at.header.clone();
    let answer = Box::new(move |responses: &[Response]| {
        let results = decided
            .into_iter()
            .map(|(name, topic_id, decision)| {
                let (error_code, error_message) = decision.outcome(responses);
                DeletableTopicResult { name, topic_id, error_code, error_message, ..Default::default() }
            })
            .collect();
        frame(&header, KafkaResponse::DeleteTopics(DeleteTopicsResponse { responses: results, ..Default::default() }))
    });
    writes(requests, Vec::new(), answer)
}

/// `CreatePartitions`: each topic a native `CreatePartitions`.
pub(super) fn create_partitions<R: lotse_rt::Runtime, S: StateMachine>(
    at: Translating<'_, R, S>,
    r: CreatePartitionsRequest,
) -> Plan {
    let twice = repeated(r.topics.iter().map(|t| t.name.as_str()));
    let mut requests = Vec::new();
    let mut denied = Vec::new();
    let mut decided = Vec::new();
    let tenant = at.listener.tenant.clone();
    for t in r.topics {
        let grow =
            |resource_id, count| Request::CreatePartitions(lotse_proto::CreatePartitionsRequest { resource_id, count });
        let count = t.count;
        let decision = if twice.contains(&t.name) {
            Decided::fail(code::INVALID_REQUEST, format!("the request names topic {} more than once", t.name))
        } else if t.assignments.as_ref().is_some_and(|a| !a.is_empty()) {
            Decided::fail(code::INVALID_REQUEST, PLACED_BY_LOTSE)
        } else if count < 1 || count as u32 > MAX_PARTITIONS {
            Decided::fail(code::INVALID_PARTITIONS, format!("A topic has 1 to {MAX_PARTITIONS} partitions."))
        } else if !r.validate_only {
            // The leader knows the topic and how many partitions it has.
            let topic = TopicRef::by_name(&tenant, &t.name);
            Decided::send(&mut requests, grow(0, count as u32), Some(topic), How::Partitions)
        } else {
            match at.topic(&t.name) {
                Found::Seen(id, _) => {
                    let now = at.view.streams.iter().find(|s| s.resource_id == id).map_or(0, |s| s.partitions.len());
                    if count as usize == now {
                        Decided::fail(code::INVALID_PARTITIONS, format!("Topic already has {now} partitions."))
                    } else if (count as usize) < now {
                        let why = format!(
                            "Topic currently has {now} partitions, which is higher than the requested {count}."
                        );
                        Decided::fail(code::INVALID_PARTITIONS, why)
                    } else if let Some(refused) = at.refused(grow(id, count as u32), &mut denied) {
                        refused
                    } else {
                        Decided::ok()
                    }
                }
                other => not_found(&other, code::UNKNOWN_TOPIC_OR_PARTITION, &mut denied, |id| grow(id, 0)),
            }
        };
        decided.push((t.name, decision));
    }
    let header = at.header.clone();
    let answer = Box::new(move |responses: &[Response]| {
        let results = decided
            .into_iter()
            .map(|(name, decision)| {
                let (error_code, error_message) = decision.outcome(responses);
                CreatePartitionsTopicResult { name, error_code, error_message, ..Default::default() }
            })
            .collect();
        frame(&header, KafkaResponse::CreatePartitions(CreatePartitionsResponse { results, ..Default::default() }))
    });
    writes(requests, denied, answer)
}

/// Why a resource that is neither a topic nor a group is refused.
fn not_a_topic(resource_type: i8) -> Decided {
    if resource_type == BROKER {
        Decided::fail(
            code::INVALID_REQUEST,
            "a broker's configs come from Lotse's cluster file; changing them over Kafka's protocol comes in a later \
             release",
        )
    } else {
        Decided::fail(
            code::INVALID_REQUEST,
            format!("Lotse answers topic and group configs only, not resource type {resource_type}"),
        )
    }
}

/// What one resource of a `DescribeConfigs` comes to before the read.
enum Target {
    /// The stream asked for, its configs from the read.
    Topic(u64),
    /// Answered without the read: the error and its message.
    Answered(i16, Option<String>),
    /// A group's configs, answered from this node's metadata state.
    Group(Vec<DescribeConfigsResourceResult>),
}

/// One resource of a `DescribeConfigs`, as its answer needs it.
struct Described {
    resource_type: i8,
    name: String,
    target: Target,
    /// The configs asked for; all when `None`.
    keys: Option<BTreeSet<String>>,
}

/// What a `DescribeConfigs` answer needs.
pub(crate) struct DescribeConfigsCtx {
    header: RequestHeader,
    resources: Vec<Described>,
    synonyms: bool,
}

/// `DescribeConfigs`: the topics' configs from one native `DescribeConfigs`,
/// served by this node's replica of the metadata group, every documented
/// config with its value and where that comes from; a group's from this
/// node's metadata state ([`group_configs::describe`]).
pub(super) fn describe_configs<R: lotse_rt::Runtime, S: StateMachine>(
    at: Translating<'_, R, S>,
    r: DescribeConfigsRequest,
) -> Plan {
    let mut ids = Vec::new();
    let mut denied = Vec::new();
    let answered = |d: Decided| match d {
        Decided::Done(e, m) => Target::Answered(e, m),
        Decided::Sent(..) => unreachable!("a refusal sends nothing"),
    };
    let resources: Vec<Described> = r
        .resources
        .into_iter()
        .map(|res| {
            let keys: Option<BTreeSet<String>> =
                res.configuration_keys.filter(|k| !k.is_empty()).map(|k| k.into_iter().collect());
            let target = match res.resource_type {
                TOPIC => {
                    // A read refused is not audited, as `Metadata`'s are not.
                    match at.topic(&res.resource_name) {
                        Found::Seen(id, _) => {
                            ids.push(id);
                            Target::Topic(id)
                        }
                        other => answered(not_found(&other, code::UNKNOWN_TOPIC_OR_PARTITION, &mut Vec::new(), |_| {
                            Request::ApiVersions
                        })),
                    }
                }
                GROUP => {
                    match group_configs::describe(
                        &at,
                        &res.resource_name,
                        keys.as_ref(),
                        r.include_synonyms,
                        &mut denied,
                    ) {
                        Ok(configs) => Target::Group(configs),
                        Err((e, m)) => Target::Answered(e, m),
                    }
                }
                other => answered(not_a_topic(other)),
            };
            Described { resource_type: res.resource_type, name: res.resource_name, target, keys }
        })
        .collect();
    let ctx = DescribeConfigsCtx { header: at.header, resources, synonyms: r.include_synonyms };
    if ids.is_empty() {
        // Nothing to read: every resource is answered already.
        let none =
            lotse_proto::DescribeConfigsResponse { error: ErrorCode::NONE, leader_hint: None, resources: Vec::new() };
        let header = ctx.header.clone();
        let reply = frame(&header, KafkaResponse::DescribeConfigs(ctx.answer(&Response::DescribeConfigs(none))));
        return Plan { side: Vec::new(), then: Then::Answer(reply), denied };
    }
    ids.sort_unstable();
    ids.dedup();
    let native = Request::DescribeConfigs(lotse_proto::DescribeConfigsRequest { resource_ids: ids });
    // Served by any node whose replica of the metadata group keeps up,
    // as Kafka's brokers each answer it.
    let at_least = at.view.admin.metadata.map(|group| GroupIndex { group, index: 0 }).into_iter().collect();
    Plan { side: Vec::new(), then: Then::Read(Box::new((native, KafkaCtx::DescribeConfigs(ctx))), at_least), denied }
}

impl DescribeConfigsCtx {
    pub(super) fn answer(self, response: &Response) -> DescribeConfigsResponse {
        let (refused, found): (Option<(i16, Option<String>)>, &[lotse_proto::ResourceConfigs]) = match response {
            Response::DescribeConfigs(d) if d.error == ErrorCode::NONE => (None, &d.resources),
            Response::DescribeConfigs(d) => (Some((write_error(d.error), None)), &[]),
            other => (Some(failed(other, How::Plain).unwrap_or((code::UNKNOWN_SERVER_ERROR, None))), &[]),
        };
        let synonyms = self.synonyms;
        let results = self
            .resources
            .into_iter()
            .map(|res| {
                let mut out = DescribeConfigsResult {
                    resource_type: res.resource_type,
                    resource_name: res.name,
                    ..Default::default()
                };
                let id = match res.target {
                    Target::Topic(id) => id,
                    Target::Answered(e, m) => {
                        (out.error_code, out.error_message) = (e, m);
                        return out;
                    }
                    // Read from this node's state already, whatever became of the topics' read.
                    Target::Group(configs) => {
                        out.configs = configs;
                        return out;
                    }
                };
                if let Some((e, m)) = &refused {
                    (out.error_code, out.error_message) = (*e, m.clone());
                    return out;
                }
                let Some(native) = found.iter().find(|r| r.resource_id == id && r.error == ErrorCode::NONE) else {
                    // Deleted since.
                    out.error_code = code::UNKNOWN_TOPIC_OR_PARTITION;
                    return out;
                };
                out.configs = TOPIC_CONFIGS
                    .iter()
                    .filter(|c| res.keys.as_ref().is_none_or(|k| k.contains(c.name)))
                    .map(|c| kafka_entry(c, &native.configs, synonyms))
                    .collect();
                out
            })
            .collect();
        DescribeConfigsResponse { results, ..Default::default() }
    }
}

/// A documented config as Kafka describes it, from the native entries.
fn kafka_entry(
    c: &kafka_configs::TopicConfig,
    native: &[ConfigEntry],
    synonyms: bool,
) -> DescribeConfigsResourceResult {
    let own = native.iter().find(|e| e.key == c.name);
    let (value, source) = match own {
        Some(e) if e.source == config_source::DYNAMIC => (e.value.clone(), DYNAMIC_TOPIC_CONFIG),
        // Lotse's own default for a native setting.
        Some(e) => (e.value.clone(), DEFAULT_CONFIG),
        None => (c.default.to_string(), DEFAULT_CONFIG),
    };
    let synonyms = if synonyms {
        vec![DescribeConfigsSynonym { name: c.name.into(), value: Some(value.clone()), source, ..Default::default() }]
    } else {
        Vec::new()
    };
    DescribeConfigsResourceResult {
        name: c.name.into(),
        value: Some(value),
        read_only: false,
        config_source: source,
        is_sensitive: false,
        synonyms,
        config_type: c.kind.code(),
        documentation: None,
        ..Default::default()
    }
}

/// One config change asked for: name, operation, value.
type Op = (String, i8, Option<String>);

/// One resource of an `AlterConfigs` or `IncrementalAlterConfigs`.
struct Altered {
    resource_type: i8,
    name: String,
    decision: Decided,
}

/// The current values of stream `id`'s own configs, Kafka's names.
fn own_configs(state: Option<&MetadataState>, id: u64) -> BTreeMap<String, String> {
    let mut out = BTreeMap::new();
    let Some(state) = state else { return out };
    if let Some(s) = state.streams.get(&id) {
        let st = s.settings;
        let mut put = |k: &str, v: Option<String>| {
            if let Some(v) = v {
                out.insert(k.to_string(), v);
            }
        };
        put("retention.ms", st.retention_ms.map(|v| v.to_string()));
        put("retention.bytes", st.retention_bytes.map(|v| v.to_string()));
        put("cleanup.policy", st.cleanup.map(|c| c.name().to_string()));
        put("delete.retention.ms", st.delete_retention_ms.map(|v| v.to_string()));
    }
    if let Some(ms) = state.segment_ms.get(&id) {
        out.insert(SEGMENT_MS.into(), ms.to_string());
    }
    for (k, v) in state.kafka_configs.get(&id).into_iter().flatten() {
        out.insert(k.clone(), v.clone());
    }
    out
}

/// The changes `ops` make to stream `id`'s configs: `None` returns one to
/// its default. `replace` (Kafka's `AlterConfigs`) returns every own config
/// it does not name to its default.
fn changes(
    ops: &[Op],
    own: &BTreeMap<String, String>,
    retention: crate::RetentionConfig,
    replace: bool,
) -> Result<BTreeMap<String, Option<String>>, (i16, String)> {
    let mut out = BTreeMap::new();
    for (name, op, value) in ops {
        if kafka_configs::mapping(name) == ConfigMapping::Unknown {
            return Err((code::INVALID_CONFIG, kafka_configs::unknown(name)));
        }
        let new = match (*op, value) {
            (SET, Some(v)) => Some(v.clone()),
            (DELETE, _) => None,
            (SET | APPEND | SUBTRACT, None) => {
                return Err((code::INVALID_REQUEST, format!("Null value not supported for : {name}")));
            }
            (APPEND | SUBTRACT, Some(v)) => {
                let is_list = kafka_configs::config(name).is_some_and(|c| c.kind == Kind::List);
                if !is_list {
                    let verb = if *op == APPEND { "append" } else { "subtract" };
                    return Err((
                        code::INVALID_CONFIG,
                        format!("Config value {verb} is not allowed for config key: {name}"),
                    ));
                }
                let now =
                    own.get(name).cloned().or_else(|| lotse_default(name, retention)).unwrap_or_else(|| {
                        kafka_configs::config(name).map_or(String::new(), |c| c.default.to_string())
                    });
                let mut items: Vec<String> =
                    now.split(',').map(str::trim).filter(|s| !s.is_empty()).map(str::to_string).collect();
                for item in v.split(',').map(str::trim).filter(|s| !s.is_empty()) {
                    if *op == APPEND && !items.iter().any(|i| i == item) {
                        items.push(item.to_string());
                    } else if *op == SUBTRACT {
                        items.retain(|i| i != item);
                    }
                }
                Some(items.join(","))
            }
            (op, _) => return Err((code::INVALID_REQUEST, format!("Unknown config operation {op} for {name}"))),
        };
        out.insert(name.clone(), new);
    }
    if replace {
        for name in own.keys() {
            out.entry(name.clone()).or_insert(None);
        }
    }
    Ok(out)
}

/// What can be checked of an alter's operations without the topic: their
/// form, the names, and the values a SET gives. What an APPEND or SUBTRACT
/// comes to depends on the topic's configs, which the leader holds.
fn precheck(
    ops: &[Op],
    retention: crate::RetentionConfig,
    max_batch_bytes: Option<usize>,
) -> Result<(), (i16, String)> {
    changes(ops, &BTreeMap::new(), retention, false)?;
    let set: BTreeMap<String, Option<String>> =
        ops.iter().filter(|(_, op, _)| *op == SET).map(|(n, _, v)| (n.clone(), v.clone())).collect();
    checked(&set, max_batch_bytes).map(|_| ())
}

/// The topics of an `AlterConfigs` (`replace`) or
/// `IncrementalAlterConfigs`, each checked and turned into native
/// `AlterConfigs`.
fn alter<R: lotse_rt::Runtime, S: StateMachine>(
    at: &Translating<'_, R, S>,
    resources: Vec<(i8, String, Vec<Op>)>,
    validate_only: bool,
    replace: bool,
) -> (Vec<Altered>, Vec<Forwarded>, Vec<Request>) {
    let state = at.state();
    let version = at.kafka_version();
    let retention = at.view.admin.retention;
    let twice = repeated(resources.iter().filter(|r| r.0 == TOPIC).map(|r| r.1.as_str()));
    let groups_twice = repeated(resources.iter().filter(|r| r.0 == GROUP).map(|r| r.1.as_str()));
    let tenant = at.listener.tenant.clone();
    let mut requests = Vec::new();
    let mut denied = Vec::new();
    let mut out = Vec::new();
    for (resource_type, name, ops) in resources {
        let alter = |resource_id| {
            Request::AlterConfigs(lotse_proto::AlterConfigsRequest { resource_id, set: Vec::new(), delete: Vec::new() })
        };
        let decision = (|| {
            if resource_type == GROUP {
                let once = !groups_twice.contains(&name);
                return group_configs::alter(
                    at,
                    &name,
                    &ops,
                    (once, replace, validate_only),
                    &mut requests,
                    &mut denied,
                );
            }
            if resource_type != TOPIC {
                return not_a_topic(resource_type);
            }
            if twice.contains(&name) {
                return Decided::fail(code::INVALID_REQUEST, format!("the request names topic {name} more than once"));
            }
            if !repeated(ops.iter().map(|o| o.0.as_str())).is_empty() {
                return Decided::fail(code::INVALID_REQUEST, "Error due to duplicate config keys");
            }
            // What needs no topic: the operations and the values they set.
            if let Err((e, why)) = precheck(&ops, retention, at.view.admin.max_batch_bytes) {
                return Decided::fail(e, why);
            }
            if ops.iter().any(|o| kafka_configs::stored(&o.0))
                && let Some((e, why)) = version.refusal(
                    (code::UNSUPPORTED_VERSION, need_0_5()),
                    (code::LEADER_NOT_AVAILABLE, VERSION_UNKNOWN.to_string()),
                )
            {
                return Decided::fail(e, why);
            }
            if !validate_only {
                // The leader resolves the topic and applies the operations
                // to the configs it holds, in one record.
                let topic = TopicRef { alter: Some((ops.clone(), replace)), ..TopicRef::by_name(&tenant, &name) };
                return Decided::send(&mut requests, alter(0), Some(topic), How::Config);
            }
            let id = match at.topic(&name) {
                Found::Seen(id, _) => id,
                other => return not_found(&other, code::UNKNOWN_TOPIC_OR_PARTITION, &mut denied, alter),
            };
            if let Some(refused) = at.refused(alter(id), &mut denied) {
                return refused;
            }
            let most = at.view.admin.max_batch_bytes;
            let replication = state.map_or(usize::MAX, |s| kafka_configs::replication_of(s, id));
            let wanted = changes(&ops, &own_configs(state, id), retention, replace).and_then(|c| checked(&c, most));
            match wanted.and_then(|c| insync_fits(c, replication)) {
                Ok(_) => Decided::ok(),
                Err((e, why)) => Decided::fail(e, why),
            }
        })();
        out.push(Altered { resource_type, name, decision });
    }
    (out, requests, denied)
}

/// `IncrementalAlterConfigs`: SET and DELETE any topic config, APPEND and
/// SUBTRACT a list's items.
pub(super) fn incremental_alter_configs<R: lotse_rt::Runtime, S: StateMachine>(
    at: Translating<'_, R, S>,
    r: IncrementalAlterConfigsRequest,
) -> Plan {
    let resources = r
        .resources
        .into_iter()
        .map(|res| {
            let ops = res.configs.into_iter().map(|c| (c.name, c.config_operation, c.value)).collect();
            (res.resource_type, res.resource_name, ops)
        })
        .collect();
    let (altered, requests, denied) = alter(&at, resources, r.validate_only, false);
    let header = at.header.clone();
    let answer = Box::new(move |responses: &[Response]| {
        let responses = altered
            .into_iter()
            .map(|a| {
                let (error_code, error_message) = a.decision.outcome(responses);
                incremental_alter_configs_response::AlterConfigsResourceResponse {
                    error_code,
                    error_message,
                    resource_type: a.resource_type,
                    resource_name: a.name,
                    ..Default::default()
                }
            })
            .collect();
        let answer = IncrementalAlterConfigsResponse { responses, ..Default::default() };
        frame(&header, KafkaResponse::IncrementalAlterConfigs(answer))
    });
    writes(requests, denied, answer)
}

/// `AlterConfigs`: the topic's own configs become those named; the rest
/// return to their defaults, as Kafka's `AlterConfigs` replaces them.
pub(super) fn alter_configs<R: lotse_rt::Runtime, S: StateMachine>(
    at: Translating<'_, R, S>,
    r: AlterConfigsRequest,
) -> Plan {
    let resources = r
        .resources
        .into_iter()
        .map(|res| {
            let ops = res
                .configs
                .into_iter()
                .map(|c| match c.value {
                    Some(v) => (c.name, SET, Some(v)),
                    None => (c.name, DELETE, None),
                })
                .collect();
            (res.resource_type, res.resource_name, ops)
        })
        .collect();
    let (altered, requests, denied) = alter(&at, resources, r.validate_only, true);
    let header = at.header.clone();
    let answer = Box::new(move |responses: &[Response]| {
        let responses = altered
            .into_iter()
            .map(|a| {
                let (error_code, error_message) = a.decision.outcome(responses);
                alter_configs_response::AlterConfigsResourceResponse {
                    error_code,
                    error_message,
                    resource_type: a.resource_type,
                    resource_name: a.name,
                    ..Default::default()
                }
            })
            .collect();
        frame(&header, KafkaResponse::AlterConfigs(AlterConfigsResponse { responses, ..Default::default() }))
    });
    writes(requests, denied, answer)
}

impl DescribeConfigsCtx {
    pub(super) fn header(&self) -> &RequestHeader {
        &self.header
    }
}
