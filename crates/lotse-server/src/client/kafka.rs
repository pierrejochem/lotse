//! Kafka requests in the main loop (ADR 0150): each is translated into the
//! native requests of the same meaning, which run through the native
//! handlers ([`Clients::handle_one`]) as the signed-in principal, so access
//! checks, the audit log and throttling apply as to a native client; the
//! connection's [`Outbox`] turns their native answers into Kafka's.
//!
//! Adding a request is one variant of [`KafkaCtx`], holding what its answer
//! needs, and one translation function that returns a [`Plan`].
//!
//! Every native request built here acts within the listener's tenant: it
//! names that tenant where it names one, and an answer leaves out what
//! belongs to another, so a principal never reaches another tenant's
//! resources through a listener (AGENTS.md rule 8). A Kafka client reads
//! answers in the order it sent the requests; the outbox keeps that order,
//! whatever order the native answers come in.

use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::sync::{Arc, Mutex};

use base64::Engine as _;
use bytes::Bytes;
use lotse_kafka::frame::{self, KafkaRequest, KafkaResponse, RequestHeader};
use lotse_kafka::messages::describe_cluster_response::DescribeClusterBroker;
use lotse_kafka::messages::metadata_response::{
    MetadataResponseBroker, MetadataResponsePartition, MetadataResponseTopic,
};
use lotse_kafka::messages::{DescribeClusterRequest, DescribeClusterResponse, MetadataRequest, MetadataResponse};
use lotse_kafka::wire;
use lotse_proto::{CreateStreamRequest, ErrorCode, Request, Response, kind};
use lotse_raft::NodeId;
use sha2::{Digest, Sha256};

use super::{ClientRequest, Clients, ClusterView, Dialect, Outbox};
use crate::auth::Principal;
use crate::kafka::{KafkaCall, KafkaListener};
use crate::leaders::Leaders;
use crate::replica::{Error, Replica, StateMachine};
use crate::wire::GroupId;
use classic::ClassicCall;

/// Kafka's error numbers the translations answer with, from Kafka's protocol.
mod code {
    pub(super) const UNKNOWN_SERVER_ERROR: i16 = -1;
    pub(super) const NON_EMPTY_GROUP: i16 = 68;
    pub(super) const GROUP_ID_NOT_FOUND: i16 = 69;
    pub(super) const GROUP_SUBSCRIBED_TO_TOPIC: i16 = 86;
    pub(super) const FENCED_STATE_EPOCH: i16 = 124;
    pub(super) const NONE: i16 = 0;
    pub(super) const OFFSET_OUT_OF_RANGE: i16 = 1;
    pub(super) const CORRUPT_MESSAGE: i16 = 2;
    pub(super) const UNKNOWN_TOPIC_OR_PARTITION: i16 = 3;
    pub(super) const LEADER_NOT_AVAILABLE: i16 = 5;
    pub(super) const NOT_LEADER_OR_FOLLOWER: i16 = 6;
    pub(super) const REQUEST_TIMED_OUT: i16 = 7;
    pub(super) const MESSAGE_TOO_LARGE: i16 = 10;
    pub(super) const OFFSET_METADATA_TOO_LARGE: i16 = 12;
    pub(super) const COORDINATOR_LOAD_IN_PROGRESS: i16 = 14;
    pub(super) const COORDINATOR_NOT_AVAILABLE: i16 = 15;
    pub(super) const NOT_COORDINATOR: i16 = 16;
    pub(super) const INVALID_TOPIC_EXCEPTION: i16 = 17;
    pub(super) const NOT_ENOUGH_REPLICAS: i16 = 19;
    pub(super) const NOT_ENOUGH_REPLICAS_AFTER_APPEND: i16 = 20;
    pub(super) const INVALID_REQUIRED_ACKS: i16 = 21;
    pub(super) const INVALID_GROUP_ID: i16 = 24;
    pub(super) const INCONSISTENT_GROUP_PROTOCOL: i16 = 23;
    pub(super) const UNKNOWN_MEMBER_ID: i16 = 25;
    pub(super) const INVALID_COMMIT_OFFSET_SIZE: i16 = 28;
    pub(super) const TOPIC_AUTHORIZATION_FAILED: i16 = 29;
    pub(super) const GROUP_AUTHORIZATION_FAILED: i16 = 30;
    pub(super) const CLUSTER_AUTHORIZATION_FAILED: i16 = 31;
    pub(super) const UNSUPPORTED_SASL_MECHANISM: i16 = 33;
    pub(super) const UNSUPPORTED_VERSION: i16 = 35;
    pub(super) const TOPIC_ALREADY_EXISTS: i16 = 36;
    pub(super) const INVALID_PARTITIONS: i16 = 37;
    pub(super) const INVALID_REPLICATION_FACTOR: i16 = 38;
    pub(super) const INVALID_REPLICA_ASSIGNMENT: i16 = 39;
    pub(super) const INVALID_CONFIG: i16 = 40;
    pub(super) const INVALID_REQUEST: i16 = 42;
    pub(super) const POLICY_VIOLATION: i16 = 44;
    pub(super) const OUT_OF_ORDER_SEQUENCE_NUMBER: i16 = 45;
    pub(super) const INVALID_PRODUCER_EPOCH: i16 = 47;
    pub(super) const INVALID_TXN_STATE: i16 = 48;
    pub(super) const INVALID_PRODUCER_ID_MAPPING: i16 = 49;
    pub(super) const INVALID_TRANSACTION_TIMEOUT: i16 = 50;
    pub(super) const CONCURRENT_TRANSACTIONS: i16 = 51;
    pub(super) const TRANSACTION_COORDINATOR_FENCED: i16 = 52;
    pub(super) const TRANSACTIONAL_ID_AUTHORIZATION_FAILED: i16 = 53;
    pub(super) const OPERATION_NOT_ATTEMPTED: i16 = 55;
    pub(super) const KAFKA_STORAGE_ERROR: i16 = 56;
    pub(super) const SASL_AUTHENTICATION_FAILED: i16 = 58;
    pub(super) const UNKNOWN_PRODUCER_ID: i16 = 59;
    pub(super) const REASSIGNMENT_IN_PROGRESS: i16 = 60;
    pub(super) const FETCH_SESSION_ID_NOT_FOUND: i16 = 70;
    pub(super) const INVALID_FETCH_SESSION_EPOCH: i16 = 71;
    pub(super) const FENCED_LEADER_EPOCH: i16 = 74;
    pub(super) const UNKNOWN_LEADER_EPOCH: i16 = 75;
    pub(super) const UNSUPPORTED_COMPRESSION_TYPE: i16 = 76;
    pub(super) const PREFERRED_LEADER_NOT_AVAILABLE: i16 = 80;
    pub(super) const FENCED_INSTANCE_ID: i16 = 82;
    pub(super) const ELIGIBLE_LEADERS_NOT_AVAILABLE: i16 = 83;
    pub(super) const ELECTION_NOT_NEEDED: i16 = 84;
    pub(super) const NO_REASSIGNMENT_IN_PROGRESS: i16 = 85;
    pub(super) const INVALID_RECORD: i16 = 87;
    pub(super) const UNSTABLE_OFFSET_COMMIT: i16 = 88;
    pub(super) const THROTTLING_QUOTA_EXCEEDED: i16 = 89;
    pub(super) const PRODUCER_FENCED: i16 = 90;
    pub(super) const UNKNOWN_TOPIC_ID: i16 = 100;
    /// A session made by topic name continued by id, or the other way.
    pub(super) const FETCH_SESSION_TOPIC_ID_ERROR: i16 = 106;
    pub(super) const FENCED_MEMBER_EPOCH: i16 = 110;
    pub(super) const UNSUPPORTED_ASSIGNOR: i16 = 112;
    pub(super) const RESOURCE_NOT_FOUND: i16 = 91;
    pub(super) const DUPLICATE_RESOURCE: i16 = 92;
    pub(super) const UNACCEPTABLE_CREDENTIAL: i16 = 93;
    pub(super) const UNSUPPORTED_ENDPOINT_TYPE: i16 = 115;
    pub(super) const TRANSACTION_ABORTABLE: i16 = 120;
    pub(super) const INVALID_RECORD_STATE: i16 = 121;
    pub(super) const SHARE_SESSION_NOT_FOUND: i16 = 122;
    pub(super) const INVALID_SHARE_SESSION_EPOCH: i16 = 123;
    pub(super) const SHARE_SESSION_LIMIT_REACHED: i16 = 133;
}

/// Kafka's `DescribeCluster` endpoint type of brokers; 2 asks for KRaft
/// controllers, which a Lotse node is not.
const BROKERS: i8 = 1;

/// The partitions a topic gets when a Kafka client creates it by asking for
/// it: Kafka's `num.partitions` default.
const DEFAULT_PARTITIONS: u32 = 1;

/// The replicas each of its partitions gets, at most: three, as Lotse
/// replicates by default, or every node of a smaller cluster.
const DEFAULT_REPLICATION: usize = 3;

/// A Kafka topic's id: the first 16 bytes of SHA-256 of
/// `b"lotse kafka topic id"` and the stream's resource id little-endian,
/// marked as a UUID of version 8 and the RFC 4122 variant, so it is never
/// Kafka's zero or one id. Resource ids are never reused (ADR 0100), so
/// neither are topic ids.
pub(crate) fn topic_id(resource_id: u64) -> [u8; 16] {
    let digest = Sha256::new().chain_update(b"lotse kafka topic id").chain_update(resource_id.to_le_bytes()).finalize();
    let mut id = [0u8; 16];
    id.copy_from_slice(&digest[..16]);
    id[6] = (id[6] & 0x0f) | 0x80;
    id[8] = (id[8] & 0x3f) | 0x80;
    id
}

/// The cluster id a tenant's listener reports: 22 characters of URL-safe
/// base64 (as Kafka's) of 16 bytes of SHA-256 of `b"lotse kafka cluster id"`,
/// the tenant's length and name, and its incarnation (ADR 0069), so a tenant
/// created again looks like another cluster. The length keeps a name and
/// the incarnation after it from running into each other.
pub(crate) fn cluster_id(tenant: &str, incarnation: u64) -> String {
    let digest = Sha256::new()
        .chain_update(b"lotse kafka cluster id")
        .chain_update((tenant.len() as u64).to_le_bytes())
        .chain_update(tenant.as_bytes())
        .chain_update(incarnation.to_le_bytes())
        .finalize();
    base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(&digest[..16])
}

/// Whether Kafka can spell `name` as a topic: 1 to 249 of `[a-zA-Z0-9._-]`,
/// and not `.` or `..`. A stream with any other name is left out of what a
/// Kafka client sees, and unknown by that name, since Kafka's clients reject
/// such names.
pub(crate) fn kafka_name_ok(name: &str) -> bool {
    (1..=249).contains(&name.len())
        && name != "."
        && name != ".."
        && name.bytes().all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'_' | b'-'))
}

/// Kafka's code for a topic asked for by `name` that the principal's view of
/// the cluster lacks, because it is not there or the principal may not see it.
/// Kafka authorizes by name before it looks for the topic, so a principal that
/// may not describe the name gets `TOPIC_AUTHORIZATION_FAILED` whether or not
/// a topic of that name exists, and one that may gets `unknown`. The answer
/// depends on the principal and the name alone and tells nothing about which
/// topics exist, so ADR 0039's rule that what a principal may not see is
/// unknown to it still holds for every listing (ADR 0165). A name Kafka cannot
/// spell stays unknown.
pub(super) fn unseen_code(
    access: &crate::access::Access,
    principal: &Principal,
    host: &str,
    tenant: &str,
    name: &str,
    unknown: i16,
) -> i16 {
    let may = || access.may(principal, host, lotse_auth::roles::Operation::Describe, tenant, name);
    if kafka_name_ok(name) && !may() { code::TOPIC_AUTHORIZATION_FAILED } else { unknown }
}

/// The name of the stream of `tenant` whose topic id is `id`, if Kafka can
/// spell it: a topic asked for by id.
pub(super) fn stream_by_id(view: &ClusterView<'_>, tenant: &str, id: [u8; 16]) -> Option<String> {
    view.streams
        .iter()
        .find(|s| {
            topic_id(s.resource_id) == id
                && kafka_name_ok(&s.name)
                && view.tenant_of(s.resource_id).as_deref() == Some(tenant)
        })
        .map(|s| s.name.clone())
}

/// The resource id of the stream of `tenant` whose topic id is `id`, if Kafka can spell its name.
pub(super) fn stream_id_by_topic_id(view: &ClusterView<'_>, tenant: &str, id: [u8; 16]) -> Option<u64> {
    view.streams
        .iter()
        .find(|s| {
            topic_id(s.resource_id) == id
                && kafka_name_ok(&s.name)
                && view.tenant_of(s.resource_id).as_deref() == Some(tenant)
        })
        .map(|s| s.resource_id)
}

/// Kafka's check of the leader epoch a client names (`current_leader_epoch`)
/// against the term of `replica`: `None` when they match or the client names
/// none (−1); else `FENCED_LEADER_EPOCH` for a client behind the term and
/// `UNKNOWN_LEADER_EPOCH` for one ahead of it, as Kafka's replicas answer,
/// with the leader the replica knows of.
fn epoch_check<R: lotse_rt::Runtime, S: StateMachine>(
    replica: &Replica<R, S>,
    epoch: i32,
) -> Option<(i16, Option<(NodeId, u64)>)> {
    let epoch = u64::try_from(epoch).ok()?;
    let raft = replica.raft_ref();
    let term = raft.term();
    let leader = raft.leader().map(|l| (l, term));
    match epoch.cmp(&term) {
        std::cmp::Ordering::Equal => None,
        std::cmp::Ordering::Less => Some((code::FENCED_LEADER_EPOCH, leader)),
        std::cmp::Ordering::Greater => Some((code::UNKNOWN_LEADER_EPOCH, leader)),
    }
}

/// A Kafka node id from a Lotse one; Lotse's fit, and one that did not
/// would name no broker.
fn node_id(n: impl Into<u64>) -> i32 {
    i32::try_from(n.into()).unwrap_or(-1)
}

/// What a Kafka request gets back.
pub(crate) enum Reply {
    /// An answer frame.
    Frame(Bytes),
    /// Nothing: a produce with `acks=0`.
    Silent,
    /// Nothing, and the connection ends once the answers before it are
    /// written: a refused produce with `acks=0`, which Kafka's broker
    /// answers by closing, so the client asks for metadata at once.
    Close,
}

/// What a Kafka connection's outbox keeps ([`Outbox::kafka`]).
pub(super) struct KafkaOut {
    /// The listener the connection came through.
    listener: Arc<KafkaListener>,
    /// The requests in the order they came, by correlation id, each with
    /// what it gets back once known.
    order: VecDeque<(u32, Option<Reply>)>,
    /// How the native answer to each correlation id becomes Kafka's.
    expected: BTreeMap<u32, KafkaCtx>,
    /// A close was released: nothing more is written or taken.
    closing: bool,
}

impl Outbox {
    /// An outbox for a connection through `listener`: it writes Kafka's
    /// frames, each in the order of its request, and turns native answers
    /// into Kafka's as [`Outbox::expect`] says.
    pub(crate) fn kafka(listener: Arc<KafkaListener>) -> Outbox {
        let out = KafkaOut { listener, order: VecDeque::new(), expected: BTreeMap::new(), closing: false };
        Outbox { kafka: Some(Mutex::new(out)), ..Outbox::default() }
    }

    /// The tenant of the Kafka listener this outbox's connection came in on.
    pub(crate) fn kafka_tenant(&self) -> Option<String> {
        Some(self.kafka.as_ref()?.lock().expect("kafka outbox lock").listener.tenant.clone())
    }

    /// Takes a place in line for the answer to `correlation_id`; false when
    /// a request with that id is still waiting for its answer.
    pub(crate) fn kafka_reserve(&self, correlation_id: u32) -> bool {
        let Some(k) = &self.kafka else { return false };
        let mut k = k.lock().expect("kafka outbox lock");
        if k.closing || k.order.iter().any(|(id, answer)| *id == correlation_id && answer.is_none()) {
            return false;
        }
        k.order.push_back((correlation_id, None));
        true
    }

    /// Whether every request before `correlation_id` is answered, so that an
    /// answer to it is written at once.
    pub(crate) fn kafka_next(&self, correlation_id: u32) -> bool {
        let Some(k) = &self.kafka else { return true };
        let k = k.lock().expect("kafka outbox lock");
        k.order.front().is_some_and(|(id, answer)| *id == correlation_id && answer.is_none())
    }

    /// Gives the request `correlation_id` what it gets back, and writes
    /// every answer no earlier request holds back any more.
    pub(crate) fn kafka_fulfil(&self, correlation_id: u32, reply: Reply) {
        let Some(k) = &self.kafka else { return };
        let mut k = k.lock().expect("kafka outbox lock");
        if k.closing {
            return;
        }
        match k.order.iter_mut().find(|(id, answer)| *id == correlation_id && answer.is_none()) {
            Some(slot) => slot.1 = Some(reply),
            None => {
                tracing::warn!(correlation_id, tenant = %k.listener.tenant, "a Kafka answer for no waiting request");
                return;
            }
        }
        self.release(&mut k);
    }

    /// Answers `correlation_id` at once, in line behind earlier requests:
    /// for the requests the connection task answers itself.
    pub(crate) fn kafka_reply(&self, correlation_id: u32, frame: Bytes) {
        let Some(k) = &self.kafka else { return };
        let mut k = k.lock().expect("kafka outbox lock");
        if k.closing {
            return;
        }
        k.order.push_back((correlation_id, Some(Reply::Frame(frame))));
        self.release(&mut k);
    }

    /// Writes the answers at the front of the line. Called with the line
    /// locked, so two answers released at once from two tasks keep their
    /// order.
    fn release(&self, k: &mut KafkaOut) {
        while let Some((_, Some(_))) = k.order.front() {
            match k.order.pop_front() {
                Some((_, Some(Reply::Frame(frame)))) => self.push_frame(frame),
                // What came after it is never answered: Kafka's client
                // takes the closed connection as the answer to all of it.
                Some((_, Some(Reply::Close))) => {
                    k.closing = true;
                    k.order.clear();
                    self.ending.set();
                    self.ready.set();
                    return;
                }
                _ => {}
            }
        }
    }

    /// Says how the native answer to `correlation_id` becomes Kafka's.
    pub(crate) fn expect(&self, correlation_id: u32, ctx: KafkaCtx) {
        if let Some(k) = &self.kafka {
            k.lock().expect("kafka outbox lock").expected.insert(correlation_id, ctx);
        }
    }

    /// A native answer on a Kafka connection: Kafka's answer, if the request
    /// gets one, goes out in line.
    pub(super) fn kafka_answer(&self, correlation_id: u32, response: &Response) {
        let Some(k) = &self.kafka else { return };
        let ctx = k.lock().expect("kafka outbox lock").expected.remove(&correlation_id);
        let reply = match ctx {
            Some(ctx) => ctx.answer(response),
            // Nothing Kafka can be told; the request is not left holding up
            // the ones after it.
            None => {
                tracing::warn!(correlation_id, "a native answer on a Kafka connection that no request expected");
                Reply::Silent
            }
        };
        self.kafka_fulfil(correlation_id, reply);
    }
}

/// How the native answer to a translated Kafka request becomes Kafka's: one
/// variant per request, holding what the answer needs.
pub(crate) enum KafkaCtx {
    /// `Produce`.
    Produce(produce::ProduceCtx),
    /// `Fetch`.
    Fetch(fetch::FetchCtx),
    /// `ListOffsets`.
    ListOffsets(offsets::ListOffsetsCtx),
    /// `Metadata`.
    Metadata(MetadataCtx),
    /// `DescribeCluster`.
    DescribeCluster(DescribeClusterCtx),
    /// `DescribeConfigs`.
    DescribeConfigs(topics::DescribeConfigsCtx),
    /// `OffsetCommit`.
    OffsetCommit(groups::OffsetCommitCtx),
    /// `ConsumerGroupHeartbeat`.
    ConsumerGroupHeartbeat(groups::ConsumerHeartbeatCtx),
    /// `ShareGroupHeartbeat`.
    ShareGroupHeartbeat(share_groups::ShareHeartbeatCtx),
    /// `AlterShareGroupOffsets` or `DeleteShareGroupOffsets`.
    ShareOffsets(share_offsets::ShareOffsetsCtx),
    /// `DeleteGroups`.
    DeleteGroups(group_admin::DeleteGroupsCtx),
    /// `OffsetDelete`.
    OffsetDelete(group_admin::OffsetDeleteCtx),
    /// A transaction request ([`txn`]).
    Txn(txn::TxnCtx),
    /// `DescribeAcls`.
    DescribeAcls(acls::DescribeAclsCtx),
    /// `DescribeUserScramCredentials`.
    DescribeUserScram(users::DescribeUsersCtx),
    /// `DescribeClientQuotas`.
    DescribeClientQuotas(quotas::DescribeQuotasCtx),
    /// `DescribeDelegationToken`.
    DescribeTokens(tokens::DescribeTokensCtx),
    /// `DeleteRecords`.
    DeleteRecords(records::DeleteRecordsCtx),
}

impl KafkaCtx {
    /// What Kafka's client gets back for the native `response`.
    pub(crate) fn answer(self, response: &Response) -> Reply {
        let (header, kafka) = match self {
            KafkaCtx::Produce(c) => return c.answer(response),
            KafkaCtx::Fetch(c) => return c.answer(response),
            KafkaCtx::ListOffsets(c) => return c.answer(response),
            KafkaCtx::OffsetCommit(c) => return c.answer(response),
            KafkaCtx::ConsumerGroupHeartbeat(c) => return c.answer(response),
            KafkaCtx::ShareGroupHeartbeat(c) => return c.answer(response),
            KafkaCtx::ShareOffsets(c) => return c.answer(response),
            KafkaCtx::Txn(c) => return c.answer(response),
            KafkaCtx::DeleteRecords(c) => return c.answer(response),
            KafkaCtx::DeleteGroups(c) => (c.header().clone(), KafkaResponse::DeleteGroups(c.answer(response))),
            KafkaCtx::OffsetDelete(c) => (c.header().clone(), KafkaResponse::OffsetDelete(c.answer(response))),
            KafkaCtx::Metadata(c) => (c.header.clone(), KafkaResponse::Metadata(c.answer(response))),
            KafkaCtx::DescribeCluster(c) => (c.header.clone(), KafkaResponse::DescribeCluster(c.answer(response))),
            KafkaCtx::DescribeConfigs(c) => (c.header().clone(), KafkaResponse::DescribeConfigs(c.answer(response))),
            KafkaCtx::DescribeAcls(c) => (c.header().clone(), KafkaResponse::DescribeAcls(c.answer(response))),
            KafkaCtx::DescribeUserScram(c) => {
                (c.header().clone(), KafkaResponse::DescribeUserScramCredentials(c.answer(response)))
            }
            KafkaCtx::DescribeClientQuotas(c) => {
                (c.header().clone(), KafkaResponse::DescribeClientQuotas(c.answer(response)))
            }
            KafkaCtx::DescribeTokens(c) => {
                (c.header().clone(), KafkaResponse::DescribeDelegationToken(c.answer(response)))
            }
        };
        Reply::Frame(frame::encode_response(&header, &kafka))
    }
}

/// What a Kafka request becomes.
pub(crate) struct Plan {
    /// Native requests to run first, as the principal; their answers are not
    /// Kafka's (a topic created because a client asked for it).
    side: Vec<Request>,
    /// Then: the native request whose answer becomes Kafka's, or Kafka's
    /// answer at once.
    then: Then,
    /// Requests the principal's roles did not allow, which the translation
    /// answered itself: recorded in the audit log as the native handler
    /// records its refusals (ADR 0149).
    denied: Vec<Request>,
}

enum Then {
    /// Boxed: Kafka's answers are built from requests larger than an answer.
    Native(Box<(Request, KafkaCtx)>),
    Answer(Reply),
    /// A producer id the node gets from the coordinator, then answers
    /// ([`producer_id`]).
    ProducerId(RequestHeader),
    /// Admin writes forwarded to the metadata leader (ADR 0152), answered
    /// once every one of them is ([`topics`]).
    Writes(topics::Writes),
    /// A native read served by this node's replica of a group once it has
    /// applied the indexes given, as a zone read is (ADR 0141).
    Read(Box<(Request, KafkaCtx)>, Vec<lotse_proto::GroupIndex>),
    /// A classic group request for the coordinator ([`classic`]).
    Classic(Box<classic::ClassicRequest>),
    /// An offset commit for the coordinator ([`groups`]).
    Commit(Box<groups::KafkaCommit>),
    /// A KIP-848 or share member's heartbeat: the native `GroupHeartbeat`, handled as the principal with what the
    /// member tells of itself ([`groups`], [`share_groups`]).
    Member(Box<(Request, super::groups::KafkaMember, KafkaCtx)>),
    /// `ListGroups`, `DescribeGroups`, `ConsumerGroupDescribe` or `ShareGroupDescribe`, answered by the coordinator's
    /// leader from its state and classic groups ([`group_admin`]).
    GroupAdmin(Box<group_admin::GroupAdmin>),
    /// A transaction request for the coordinator's leader ([`txn`]).
    Txn(Box<txn::KafkaTxnCall>),
    /// A describe request the node finishes: from the coordinator's state, or refused on Kafka's Cluster resource
    /// ([`describe`]).
    Describe(Box<describe::DescribeCall>),
    /// A `ShareFetch` for the node's share sessions and share partitions ([`share_fetch`]).
    ShareFetch(Box<share_fetch::ShareFetchCall>),
    /// A `ShareAcknowledge` for the same ([`share_acks`]).
    ShareAcknowledge(Box<share_acks::ShareAckCall>),
    /// A share group offsets request for the coordinator's leader ([`share_offsets`]).
    ShareOffsets(Box<share_offsets::ShareOffsetsCall>),
}

/// What a translation reads.
struct Translating<'a, R: lotse_rt::Runtime, S: StateMachine> {
    header: RequestHeader,
    listener: Arc<KafkaListener>,
    principal: &'a Principal,
    /// How its session signed in, [`lotse_proto::session_mechanism`].
    mechanism: u8,
    /// The client's address as Kafka ACLs name it (ADR 0156).
    host: &'a str,
    view: &'a ClusterView<'a>,
    groups: &'a BTreeMap<GroupId, Replica<R, S>>,
    /// The names this node is creating in the listener's tenant.
    creating: BTreeSet<String>,
    /// Each group's leader as the leaders report it (ADR 0151).
    leaders: &'a Leaders,
    /// The node's fetch sessions (KIP-227).
    fetch_sessions: &'a SharedSessions,
    /// The runtime's random source, for session ids; none in unit tests.
    random: Option<&'a (dyn Fn() -> u64 + Send + Sync)>,
    /// The runtime's source of secrets, for a delegation token's (ADR 0159); none in unit tests.
    secret: Option<&'a super::SecretSource>,
    /// The node's budget of a delegation token's SCRAM derivations (ADR 0159).
    token_derivations: &'a Mutex<crate::auth::PlainBudget>,
}

impl<R: lotse_rt::Runtime, S: StateMachine> Translating<'_, R, S> {
    /// Cluster version 0.5, which Kafka's formats need, as this node's metadata view has it (ADR 0164).
    fn kafka_version(&self) -> super::Version {
        self.view.version(self.groups, crate::version::KAFKA_SINCE)
    }

    /// Kafka's refusal of a group or transaction request while cluster version 0.5 is not in force:
    /// `UNSUPPORTED_VERSION`, or `COORDINATOR_LOAD_IN_PROGRESS`, which Kafka's clients retry against the same
    /// coordinator, while this node cannot tell (ADR 0164).
    fn coordinator_too_early(&self) -> Option<i16> {
        self.kafka_version().refusal(code::UNSUPPORTED_VERSION, code::COORDINATOR_LOAD_IN_PROGRESS)
    }

    /// Kafka's refusal of an admin request while cluster version 0.5 is not in force: `UNSUPPORTED_VERSION` with
    /// `why`, or `LEADER_NOT_AVAILABLE`, which every admin translation answers for a write refused before anything
    /// was written, while this node cannot tell (ADR 0164).
    fn admin_too_early(&self, why: impl FnOnce() -> String) -> Option<(i16, Option<String>)> {
        match self.kafka_version() {
            super::Version::InForce => None,
            super::Version::NotYet => Some((code::UNSUPPORTED_VERSION, Some(wire::fit(why())))),
            super::Version::Unknown => Some((code::LEADER_NOT_AVAILABLE, Some(super::VERSION_UNKNOWN.to_string()))),
        }
    }

    /// The metadata group's leader as this node knows it: Kafka's controller.
    fn controller(&self) -> Option<NodeId> {
        self.view.admin.metadata.and_then(|g| self.groups.get(&g)).and_then(|r| r.raft_ref().leader())
    }

    fn cluster_id(&self) -> String {
        let tenant = &self.listener.tenant;
        cluster_id(tenant, self.view.access.incarnation(tenant))
    }
}

impl Clients {
    /// Serves one Kafka request: translates it and runs the native requests
    /// through [`Clients::handle_one`].
    pub(super) async fn kafka<R: lotse_rt::Runtime, S: StateMachine>(
        &mut self,
        req: ClientRequest,
        view: &ClusterView<'_>,
        groups: &mut BTreeMap<GroupId, Replica<R, S>>,
    ) -> Result<(), Error> {
        let ClientRequest { outbox, principal, mechanism, dialect, .. } = req;
        let Dialect::Kafka(call) = dialect else { unreachable!("only Kafka requests come here") };
        let KafkaCall { header, request, listener } = *call;
        let id = header.correlation_id as u32;
        let tenant = listener.tenant.clone();
        let creating = self.creating_in(&listener.tenant);
        let at = Translating {
            header,
            listener,
            principal: &principal,
            mechanism,
            host: crate::access::acl_host(&outbox.peer),
            view,
            groups: &*groups,
            creating,
            leaders: &self.leaders,
            fetch_sessions: &self.fetch_sessions,
            random: self.random.as_deref(),
            secret: self.secret.as_deref(),
            token_derivations: &self.token_derivations,
        };
        let plan = match request {
            KafkaRequest::Produce(p) => produce::produce(at, p),
            KafkaRequest::InitProducerId(r) => producer_id::init_producer_id(at, r),
            KafkaRequest::AddPartitionsToTxn(r) => txn::add_partitions_to_txn(at, r),
            KafkaRequest::EndTxn(r) => txn::end_txn(at, r),
            KafkaRequest::AddOffsetsToTxn(r) => txn::add_offsets_to_txn(at, r),
            KafkaRequest::TxnOffsetCommit(r) => txn::txn_offset_commit(at, r),
            KafkaRequest::Metadata(m) => metadata(at, m),
            KafkaRequest::FindCoordinator(r) => groups::find_coordinator(at, r),
            KafkaRequest::JoinGroup(r) => groups::classic(at, r.group_id.clone(), ClassicCall::Join(r)),
            KafkaRequest::SyncGroup(r) => groups::classic(at, r.group_id.clone(), ClassicCall::Sync(r)),
            KafkaRequest::Heartbeat(r) => groups::classic(at, r.group_id.clone(), ClassicCall::Heartbeat(r)),
            KafkaRequest::LeaveGroup(r) => groups::classic(at, r.group_id.clone(), ClassicCall::Leave(r)),
            KafkaRequest::OffsetCommit(r) => groups::offset_commit(at, r),
            KafkaRequest::OffsetFetch(r) => groups::offset_fetch(at, r),
            KafkaRequest::ConsumerGroupHeartbeat(r) => groups::consumer_group_heartbeat(at, r),
            KafkaRequest::ListGroups(r) => group_admin::list_groups(at, r),
            KafkaRequest::DescribeGroups(r) => group_admin::describe_groups(at, r),
            KafkaRequest::ConsumerGroupDescribe(r) => group_admin::consumer_group_describe(at, r),
            KafkaRequest::ShareGroupHeartbeat(r) => share_groups::share_group_heartbeat(at, r),
            KafkaRequest::ShareGroupDescribe(r) => group_admin::share_group_describe(at, r),
            KafkaRequest::ShareFetch(r) => share_fetch::share_fetch(at, r),
            KafkaRequest::ShareAcknowledge(r) => share_acks::share_acknowledge(at, r),
            KafkaRequest::DescribeShareGroupOffsets(r) => share_offsets::describe(at, r),
            KafkaRequest::AlterShareGroupOffsets(r) => share_offsets::alter(at, r),
            KafkaRequest::DeleteShareGroupOffsets(r) => share_offsets::delete(at, r),
            KafkaRequest::DeleteGroups(r) => group_admin::delete_groups(at, r),
            KafkaRequest::OffsetDelete(r) => group_admin::offset_delete(at, r),
            KafkaRequest::DescribeCluster(d) => describe_cluster(at, d),
            KafkaRequest::Fetch(f) => fetch::fetch(at, f),
            KafkaRequest::ListOffsets(l) => offsets::list_offsets(at, l).await?,
            KafkaRequest::OffsetForLeaderEpoch(o) => offsets::offset_for_leader_epoch(at, o).await?,
            KafkaRequest::CreateTopics(r) => topics::create_topics(at, r),
            KafkaRequest::DeleteTopics(r) => topics::delete_topics(at, r),
            KafkaRequest::CreatePartitions(r) => topics::create_partitions(at, r),
            KafkaRequest::DescribeConfigs(r) => topics::describe_configs(at, r),
            KafkaRequest::AlterConfigs(r) => topics::alter_configs(at, r),
            KafkaRequest::IncrementalAlterConfigs(r) => topics::incremental_alter_configs(at, r),
            KafkaRequest::CreateAcls(r) => acls::create_acls(at, r),
            KafkaRequest::DescribeAcls(r) => acls::describe_acls(at, r),
            KafkaRequest::DeleteAcls(r) => acls::delete_acls(at, r),
            KafkaRequest::DescribeUserScramCredentials(r) => users::describe(at, r),
            KafkaRequest::AlterUserScramCredentials(r) => users::alter(at, r),
            KafkaRequest::DescribeClientQuotas(r) => quotas::describe(at, r),
            KafkaRequest::AlterClientQuotas(r) => quotas::alter(at, r),
            KafkaRequest::CreateDelegationToken(r) => tokens::create(at, r),
            KafkaRequest::RenewDelegationToken(r) => tokens::renew(at, r),
            KafkaRequest::ExpireDelegationToken(r) => tokens::expire(at, r),
            KafkaRequest::DescribeDelegationToken(r) => tokens::describe(at, r),
            KafkaRequest::ElectLeaders(r) => partitions::elect_leaders(at, r),
            KafkaRequest::AlterPartitionReassignments(r) => partitions::alter_partition_reassignments(at, r),
            KafkaRequest::ListPartitionReassignments(r) => partitions::list_partition_reassignments(at, r),
            KafkaRequest::DeleteRecords(r) => records::delete_records(at, r),
            KafkaRequest::DescribeProducers(r) => describe::describe_producers(at, r),
            KafkaRequest::DescribeTransactions(r) => describe::describe_transactions(at, r),
            KafkaRequest::ListTransactions(r) => describe::list_transactions(at, r),
            KafkaRequest::DescribeLogDirs(r) => describe::describe_log_dirs(at, r),
            KafkaRequest::DescribeTopicPartitions(r) => describe::describe_topic_partitions(at, r),
            KafkaRequest::GetTelemetrySubscriptions(r) => describe::get_telemetry_subscriptions(at, r),
            KafkaRequest::PushTelemetry(r) => describe::push_telemetry(at, r),
            KafkaRequest::ListConfigResources(r) => describe::list_config_resources(at, r),
            // The connection task answers these itself and never hands them on.
            KafkaRequest::ApiVersions(_) | KafkaRequest::SaslHandshake(_) | KafkaRequest::SaslAuthenticate(_) => {
                tracing::warn!(api_key = at.header.api_key, tenant = %at.listener.tenant, "a Kafka request reached the main loop that its connection answers");
                Plan { side: Vec::new(), then: Then::Answer(Reply::Silent), denied: Vec::new() }
            }
        };
        for request in &plan.denied {
            self.record_denied(&principal, mechanism, view, &outbox.peer, request, Some(&tenant));
        }
        // Admin writes whose answers are not Kafka's: only the metadata
        // leader carries them out, so they are forwarded to it from any
        // other node, as the principal (ADR 0152). The pending-create guard
        // ([`Clients::creating_in`]) holds until the answer comes back.
        for request in plan.side {
            self.forward(request, None, &principal, mechanism, &outbox.peer, Box::new(|_| {}), view, groups).await?;
        }
        match plan.then {
            Then::Native(native_request) => {
                let (request, ctx) = *native_request;
                let acks_all = !matches!(&ctx, KafkaCtx::Produce(p) if !p.acks_all());
                let txn_version = match &ctx {
                    KafkaCtx::Produce(p) => p.txn_version(),
                    _ => None,
                };
                outbox.expect(id, ctx);
                let mut req = native(outbox, id, request, &principal, mechanism);
                req.dialect = Dialect::Translated { acks_all, member: None, txn_version };
                self.handle_one(req, view, groups).await
            }
            Then::Read(native_request, read_at_least) => {
                let (request, ctx) = *native_request;
                outbox.expect(id, ctx);
                let mut req = native(outbox, id, request, &principal, mechanism);
                req.read_at_least = read_at_least;
                self.handle_one(req, view, groups).await
            }
            Then::Writes(writes) => {
                let topics::Writes { requests, answer } = writes;
                // Each answer lands in its place; the last one in writes
                // Kafka's answer, in line.
                let gathered = Arc::new(Mutex::new((
                    (0..requests.len()).map(|_| None).collect::<Vec<Option<Response>>>(),
                    Some(answer),
                )));
                for (i, (request, topic)) in requests.into_iter().enumerate() {
                    let gathered = gathered.clone();
                    let into = outbox.clone();
                    let then: super::forward::Then = Box::new(move |response| {
                        let mut g = gathered.lock().expect("gathered lock");
                        g.0[i] = Some(response);
                        if g.0.iter().all(Option::is_some)
                            && let Some(answer) = g.1.take()
                        {
                            let responses: Vec<Response> = g.0.iter_mut().filter_map(Option::take).collect();
                            drop(g);
                            into.kafka_fulfil(id, answer(&responses));
                        }
                    });
                    self.forward(request, topic, &principal, mechanism, &outbox.peer, then, view, groups).await?;
                }
                Ok(())
            }
            Then::ProducerId(header) => {
                self.ask_producer_id(outbox, header);
                Ok(())
            }
            Then::Answer(reply) => {
                outbox.kafka_fulfil(id, reply);
                Ok(())
            }
            Then::Classic(request) => {
                self.classic(outbox, *request, view, groups);
                Ok(())
            }
            Then::Commit(commit) => {
                self.kafka_commit(outbox, *commit, view, groups);
                Ok(())
            }
            Then::Txn(call) => {
                self.kafka_txn(outbox, *call, view, groups);
                Ok(())
            }
            Then::Describe(call) => {
                self.kafka_describe(outbox, *call, &principal, mechanism, view, groups);
                Ok(())
            }
            Then::ShareFetch(call) => self.share_fetch(outbox, *call, (&principal, mechanism), view, groups).await,
            Then::ShareAcknowledge(call) => {
                self.share_acknowledge(outbox, *call, (&principal, mechanism), view, groups);
                Ok(())
            }
            Then::ShareOffsets(call) => {
                self.share_offsets(outbox, *call, (&principal, mechanism), view, groups);
                Ok(())
            }
            Then::GroupAdmin(call) => {
                self.kafka_group_admin(outbox, *call, &principal, mechanism, view, groups);
                Ok(())
            }
            Then::Member(heartbeat) => {
                let (request, mut member, ctx) = *heartbeat;
                // The host the node saw, without the port, as Kafka's coordinator keeps a member's.
                member.client_host = outbox.peer.rsplit_once(':').map_or(outbox.peer.as_str(), |(h, _)| h).to_string();
                outbox.expect(id, ctx);
                let mut req = native(outbox, id, request, &principal, mechanism);
                req.dialect = Dialect::Translated { acks_all: true, member: Some(Box::new(member)), txn_version: None };
                self.handle_one(req, view, groups).await
            }
        }
    }
}

/// A native request made from a Kafka one, as `principal`.
fn native(outbox: Arc<Outbox>, id: u32, request: Request, principal: &Principal, mechanism: u8) -> ClientRequest {
    ClientRequest {
        outbox,
        header: lotse_proto::RequestHeader { api_key: request.api_key(), api_version: 0, correlation_id: id, flags: 0 },
        request,
        principal: principal.clone(),
        mechanism,
        read_at_least: Vec::new(),
        dialect: Dialect::Native,
    }
}

/// A native `Metadata` that names no resource: names are never empty. For
/// answers that need the brokers only.
fn brokers_only() -> Request {
    Request::Metadata(lotse_proto::MetadataRequest { names: vec![String::new()] })
}

/// The native codes Kafka has no equivalent for, which [`kafka_error`]
/// answers with `UNKNOWN_SERVER_ERROR`: they belong to what Kafka lacks
/// (queues and their subscriptions, exchanges, conditional deletes and
/// restart turns). Kept beside the table; a test holds the two together.
#[cfg(test)]
const NO_KAFKA_EQUIVALENT: [ErrorCode; 7] = [
    ErrorCode::UNKNOWN_SUBSCRIPTION,
    ErrorCode::ACK_TIMED_OUT,
    ErrorCode::RESOURCE_NOT_EMPTY,
    ErrorCode::MESSAGE_NOT_HELD,
    ErrorCode::UNROUTABLE,
    ErrorCode::QUEUE_FULL,
    ErrorCode::TURN_UNAVAILABLE,
];

/// Kafka's error for a native one: the one table every translation answers
/// from. `unauthorized` is the refusal of access that fits the request
/// (topic or cluster). Where Kafka has a choice, the one its broker gives
/// for the same cause: a fenced producer epoch on a write is
/// `INVALID_PRODUCER_EPOCH`, as Kafka's partitions answer it; a used-up
/// storage limit is `POLICY_VIOLATION`, which clients do not retry, like the
/// native code; a partition full of producers, and a principal over its
/// connection limit, are `THROTTLING_QUOTA_EXCEEDED`, which clients retry.
/// Native produce has no code for a duplicate: a batch already written is
/// answered as written, with the offset it was written at, as Kafka
/// answers a duplicate (rather than `DUPLICATE_SEQUENCE_NUMBER`).
fn kafka_error(native: ErrorCode, unauthorized: i16) -> i16 {
    match native {
        ErrorCode::NONE => code::NONE,
        ErrorCode::NOT_LEADER => code::NOT_LEADER_OR_FOLLOWER,
        ErrorCode::FENCED_LEADER_TERM => code::FENCED_LEADER_EPOCH,
        ErrorCode::UNKNOWN_RESOURCE => code::UNKNOWN_TOPIC_OR_PARTITION,
        ErrorCode::OFFSET_OUT_OF_RANGE => code::OFFSET_OUT_OF_RANGE,
        ErrorCode::NOT_ENOUGH_REPLICAS => code::NOT_ENOUGH_REPLICAS,
        ErrorCode::NOT_ENOUGH_REPLICAS_AFTER_APPEND => code::NOT_ENOUGH_REPLICAS_AFTER_APPEND,
        ErrorCode::REQUEST_TIMED_OUT => code::REQUEST_TIMED_OUT,
        ErrorCode::OUT_OF_ORDER_SEQUENCE => code::OUT_OF_ORDER_SEQUENCE_NUMBER,
        ErrorCode::PRODUCER_FENCED => code::INVALID_PRODUCER_EPOCH,
        ErrorCode::INVALID_TXN_STATE => code::INVALID_TXN_STATE,
        ErrorCode::QUOTA_EXCEEDED => code::POLICY_VIOLATION,
        ErrorCode::STORAGE_FULL => code::KAFKA_STORAGE_ERROR,
        ErrorCode::CORRUPT_BATCH => code::CORRUPT_MESSAGE,
        ErrorCode::UNAUTHORIZED => unauthorized,
        ErrorCode::UNSUPPORTED_VERSION => code::UNSUPPORTED_VERSION,
        ErrorCode::FENCED_MEMBER_EPOCH => code::FENCED_MEMBER_EPOCH,
        ErrorCode::UNKNOWN_MEMBER_ID => code::UNKNOWN_MEMBER_ID,
        ErrorCode::FRAME_TOO_LARGE | ErrorCode::MESSAGE_TOO_LARGE => code::MESSAGE_TOO_LARGE,
        ErrorCode::COORDINATOR_NOT_AVAILABLE => code::COORDINATOR_NOT_AVAILABLE,
        ErrorCode::CONCURRENT_TRANSACTIONS => code::CONCURRENT_TRANSACTIONS,
        ErrorCode::COORDINATOR_FENCED => code::TRANSACTION_COORDINATOR_FENCED,
        ErrorCode::INVALID_REQUEST => code::INVALID_REQUEST,
        ErrorCode::UNSTABLE_OFFSET_COMMIT => code::UNSTABLE_OFFSET_COMMIT,
        // Retriable both ways: the client asks again shortly.
        ErrorCode::CONCURRENT_GROUP_CHANGE => code::COORDINATOR_LOAD_IN_PROGRESS,
        ErrorCode::RESOURCE_EXISTS => code::TOPIC_ALREADY_EXISTS,
        ErrorCode::AUTHENTICATION_FAILED => code::SASL_AUTHENTICATION_FAILED,
        ErrorCode::UNSUPPORTED_SASL_MECHANISM => code::UNSUPPORTED_SASL_MECHANISM,
        ErrorCode::FENCED_INSTANCE_ID => code::FENCED_INSTANCE_ID,
        ErrorCode::INCONSISTENT_GROUP_PROTOCOL => code::INCONSISTENT_GROUP_PROTOCOL,
        ErrorCode::GROUP_NOT_EMPTY => code::NON_EMPTY_GROUP,
        ErrorCode::GROUP_NOT_FOUND => code::GROUP_ID_NOT_FOUND,
        ErrorCode::GROUP_SUBSCRIBED_TO_TOPIC => code::GROUP_SUBSCRIBED_TO_TOPIC,
        ErrorCode::FENCED_STATE_EPOCH => code::FENCED_STATE_EPOCH,
        ErrorCode::PRODUCER_LIMIT | ErrorCode::CONNECTION_LIMIT => code::THROTTLING_QUOTA_EXCEEDED,
        _ => code::UNKNOWN_SERVER_ERROR,
    }
}

/// The native error and message of an answer that is a refusal.
fn refusal(response: &Response) -> Option<(ErrorCode, Option<String>)> {
    match response {
        Response::Refused { code, message } => Some((*code, Some(wire::fit(message.clone())))),
        Response::Error(code) => Some((*code, None)),
        _ => None,
    }
}

/// The brokers of a native `Metadata` answer, each at the address the
/// listener advertises for it: `(node, host, port, rack)`.
fn advertised(listener: &KafkaListener, brokers: &[lotse_proto::Broker]) -> Vec<(i32, String, i32, Option<String>)> {
    brokers
        .iter()
        .filter_map(|b| {
            let (host, port) = advertised_at(listener, u64::from(b.node_id), &b.host)?;
            let rack = (!b.rack.is_empty()).then(|| b.rack.clone());
            Some((node_id(b.node_id), host, port, rack))
        })
        .collect()
}

/// The host and port the listener advertises for `node`, whose client address has host `host`.
fn advertised_at(listener: &KafkaListener, node: u64, host: &str) -> Option<(String, i32)> {
    // At runtime a listener names its port (`KafkaConfig::ports`).
    let port = listener.port.unwrap_or(0);
    let addr = listener.advertised(node, host, port);
    let (host, port) = addr.rsplit_once(':')?;
    Some((host.to_string(), port.parse().ok()?))
}

/// A topic of a `Metadata` request: what it asked for, and its answer when
/// the translation already knows it.
struct Asked {
    name: Option<String>,
    /// Asked for by topic id rather than name.
    by_id: Option<[u8; 16]>,
    decided: Option<i16>,
}

/// What a `Metadata` answer needs.
pub(crate) struct MetadataCtx {
    header: RequestHeader,
    listener: Arc<KafkaListener>,
    /// The topics asked for, in the client's order; `None` for all.
    asked: Option<Vec<Asked>>,
    controller: Option<NodeId>,
    cluster_id: String,
    /// The leader and its term of each partition (by resource id and
    /// index) whose group this node does not host, as reported (ADR 0151).
    elsewhere: BTreeMap<(u64, u32), (NodeId, u64)>,
    /// The in-sync voters of each partition this node leads (ADR 0150):
    /// [`crate::replica::Replica::in_sync_voters`].
    in_sync: BTreeMap<(u64, u32), BTreeSet<NodeId>>,
    /// The preferred leader (ADR 0113) of each partition of the listener tenant's streams asked for, which Kafka's
    /// clients read as the first replica and a preferred election pins (ADR 0160).
    preferred: BTreeMap<(u64, u32), NodeId>,
}

/// `Metadata`: the listener tenant's streams the principal may see, the
/// nodes at their advertised addresses, and topics the client asks for
/// created if the listener and the principal's roles allow.
fn metadata<R: lotse_rt::Runtime, S: StateMachine>(at: Translating<'_, R, S>, m: MetadataRequest) -> Plan {
    let tenant = at.listener.tenant.as_str();
    let view = at.view;
    // Version 0 asks for every topic with an empty list; later versions with
    // none, and for none with an empty one.
    let asked: Option<Vec<Asked>> = match m.topics {
        None => None,
        Some(t) if t.is_empty() && at.header.api_version == 0 => None,
        Some(t) => Some(
            t.into_iter()
                .map(|t| match t.name {
                    Some(name) if !name.is_empty() || t.topic_id == [0; 16] => {
                        // A name it may not describe is refused whether or not it is there (ADR 0165).
                        let error = unseen_code(
                            view.access,
                            at.principal,
                            at.host,
                            tenant,
                            &name,
                            code::UNKNOWN_TOPIC_OR_PARTITION,
                        );
                        let decided =
                            (!kafka_name_ok(&name) || error == code::TOPIC_AUTHORIZATION_FAILED).then_some(error);
                        Asked { name: Some(name), by_id: None, decided }
                    }
                    // By id: a stream of this tenant whose id it is.
                    _ => {
                        let name = stream_by_id(view, tenant, t.topic_id);
                        let decided = name.is_none().then_some(code::UNKNOWN_TOPIC_ID);
                        Asked { name, by_id: Some(t.topic_id), decided }
                    }
                })
                .collect(),
        ),
    };
    let mut side = Vec::new();
    let names: Vec<String> = match &asked {
        None => Vec::new(),
        Some(asked) => asked.iter().filter(|a| a.decided.is_none()).filter_map(|a| a.name.clone()).collect(),
    };
    let mut asked = asked;
    if let Some(asked) = asked.as_mut()
        && m.allow_auto_topic_creation
        && at.listener.auto_create_topics
        && !names.is_empty()
    {
        let created = auto_create(&at, &names, &mut side);
        for a in asked.iter_mut().filter(|a| a.decided.is_none() && a.by_id.is_none()) {
            if let Some(code) = a.name.as_ref().and_then(|n| created.get(n)) {
                a.decided = Some(*code);
            }
        }
    }
    let elsewhere = elsewhere(&at, asked.as_ref().map(|_| names.as_slice()));
    let in_sync = in_sync(&at, asked.as_ref().map(|_| names.as_slice()));
    let preferred = preferred(&at, asked.as_ref().map(|_| names.as_slice()));
    let native = match &asked {
        None => Request::Metadata(lotse_proto::MetadataRequest { names: Vec::new() }),
        Some(_) if names.is_empty() => brokers_only(),
        Some(_) => Request::Metadata(lotse_proto::MetadataRequest { names }),
    };
    let ctx = MetadataCtx {
        controller: at.controller(),
        cluster_id: at.cluster_id(),
        elsewhere,
        in_sync,
        preferred,
        header: at.header,
        listener: at.listener,
        asked,
    };
    Plan { side, then: Then::Native(Box::new((native, KafkaCtx::Metadata(ctx)))), denied: Vec::new() }
}

/// The leaders other nodes reported (ADR 0151) of the partitions of the
/// listener tenant's streams whose groups this node does not host: the
/// native answer names no leader for those. A group this node hosts is
/// answered from its replica, as a native client is. Only the streams
/// `names` lists, when the client asked for some.
fn elsewhere<R: lotse_rt::Runtime, S: StateMachine>(
    at: &Translating<'_, R, S>,
    names: Option<&[String]>,
) -> BTreeMap<(u64, u32), (NodeId, u64)> {
    let tenant = at.listener.tenant.as_str();
    let mut out = BTreeMap::new();
    let mine = |id: &u64| at.view.access.resources.get(id).is_some_and(|(_, t)| t == tenant);
    let asked = |name: &String| names.is_none_or(|n| n.contains(name));
    for s in at.view.streams.iter().filter(|s| asked(&s.name) && mine(&s.resource_id)) {
        for (i, g) in s.partitions.iter().enumerate() {
            if at.groups.contains_key(g) {
                continue;
            }
            if let (Ok(i), Some(leader)) = (u32::try_from(i), at.leaders.leader(*g, at.view.now)) {
                out.insert((s.resource_id, i), leader);
            }
        }
    }
    out
}

/// The voters in sync of the partitions of the listener tenant's streams
/// this node leads (ADR 0150): itself and those it heard within an election
/// timeout that caught up within `follower_max_lag` (ADR 0116). Only the streams `names` lists, when the client asked
/// for some. A node that does not lead a partition has no such view.
fn in_sync<R: lotse_rt::Runtime, S: StateMachine>(
    at: &Translating<'_, R, S>,
    names: Option<&[String]>,
) -> BTreeMap<(u64, u32), BTreeSet<NodeId>> {
    let tenant = at.listener.tenant.as_str();
    let mut out = BTreeMap::new();
    let mine = |id: &u64| at.view.access.resources.get(id).is_some_and(|(_, t)| t == tenant);
    let asked = |name: &String| names.is_none_or(|n| n.contains(name));
    for s in at.view.streams.iter().filter(|s| asked(&s.name) && mine(&s.resource_id)) {
        for (i, g) in s.partitions.iter().enumerate() {
            let current = at.view.current_voters.get(g);
            if let (Ok(i), Some(voters)) = (u32::try_from(i), at.groups.get(g).and_then(|r| r.in_sync_voters(current)))
            {
                out.insert((s.resource_id, i), voters);
            }
        }
    }
    out
}

/// The preferred leader of each partition of the listener tenant's streams (ADR 0113), as this node's metadata state
/// gives it: Kafka's preferred replica, listed first (ADR 0160). Only the streams `names` lists, when the client asked
/// for some.
fn preferred<R: lotse_rt::Runtime, S: StateMachine>(
    at: &Translating<'_, R, S>,
    names: Option<&[String]>,
) -> BTreeMap<(u64, u32), NodeId> {
    let tenant = at.listener.tenant.as_str();
    let mine = |id: &u64| at.view.access.resources.get(id).is_some_and(|(_, t)| t == tenant);
    let asked = |name: &String| names.is_none_or(|n| n.contains(name));
    let streams: Vec<&super::StreamConfig> =
        at.view.streams.iter().filter(|s| asked(&s.name) && mine(&s.resource_id)).collect();
    if streams.is_empty() {
        return BTreeMap::new();
    }
    let every = at.preferred();
    let mut out = BTreeMap::new();
    for s in streams {
        for (i, g) in s.partitions.iter().enumerate() {
            if let (Ok(i), Some(p)) = (u32::try_from(i), every.get(g)) {
                out.insert((s.resource_id, i), *p);
            }
        }
    }
    out
}

/// Creates the topics among `names` the principal does not know, as
/// Kafka's `auto.create.topics.enable` does: each becomes a native
/// `CreateStream` in the listener's tenant with the tenant's defaults,
/// added to `side`, and is answered `LEADER_NOT_AVAILABLE` so the client
/// asks again; one the principal may not create is answered
/// `TOPIC_AUTHORIZATION_FAILED`, and its `CreateStream` still runs, so the
/// refusal is in the audit log. Who may create a name may see it, so the
/// answer says nothing of a resource the principal may not see. A name
/// some resource already has, in any tenant, is not created: names are
/// unique in the cluster.
fn auto_create<R: lotse_rt::Runtime, S: StateMachine>(
    at: &Translating<'_, R, S>,
    names: &[String],
    side: &mut Vec<Request>,
) -> BTreeMap<String, i16> {
    let view = at.view;
    let probe = lotse_proto::MetadataRequest { names: names.to_vec() };
    let known = super::metadata(&probe, view, at.groups, (at.principal, at.host));
    let taken = |n: &str| {
        n == crate::audit::NAME
            || view.streams.iter().any(|s| s.name == n)
            || view.queues.iter().any(|q| q.name == n)
            || view.exchanges.iter().any(|x| x.name == n)
    };
    let (partitions, replication) = topic_defaults(view);
    let mut decided = BTreeMap::new();
    let missing: BTreeSet<&str> = known
        .resources
        .iter()
        // NOT_LEADER: this node's state may be behind, and the name may well
        // exist (ADR 0145).
        .filter(|r| r.error == ErrorCode::UNKNOWN_RESOURCE && !taken(&r.name))
        .map(|r| r.name.as_str())
        .collect();
    for name in missing {
        let create = Request::CreateStream(CreateStreamRequest {
            name: name.to_string(),
            tenant: at.listener.tenant.clone(),
            partitions,
            replication,
            configs: Vec::new(),
        });
        let code = match view.access.check(at.principal, at.host, &create) {
            Ok(()) => code::LEADER_NOT_AVAILABLE,
            Err(_) => code::TOPIC_AUTHORIZATION_FAILED,
        };
        decided.insert(name.to_string(), code);
        // A create this node proposed and has not answered yet is not
        // proposed again: a client asks every retry backoff, and each would
        // be a change record in the audit log, though only the first applies.
        if code == code::LEADER_NOT_AVAILABLE && at.creating.contains(name) {
            continue;
        }
        side.push(create);
    }
    decided
}

/// The partitions and replicas of a topic created without saying how many,
/// until tenants have settings of their own: [`DEFAULT_PARTITIONS`], and
/// [`DEFAULT_REPLICATION`] replicas or every node of a smaller cluster.
pub(super) fn topic_defaults(view: &ClusterView<'_>) -> (u32, u8) {
    let replication = view.admin.nodes.len().clamp(1, DEFAULT_REPLICATION);
    (DEFAULT_PARTITIONS, replication as u8)
}

impl MetadataCtx {
    fn answer(self, response: &Response) -> MetadataResponse {
        let version = self.header.api_version;
        let tenant = self.listener.tenant.as_str();
        let mut out = MetadataResponse {
            controller_id: self.controller.map_or(-1, node_id),
            cluster_id: Some(self.cluster_id),
            ..Default::default()
        };
        // A name in an answer of version 12 on may be null, as Kafka writes
        // it for a topic asked for by an id it does not know.
        let unnamed = || if version >= 12 { None } else { Some(String::new()) };
        // A topic asked for by id and not described gets no name: the name
        // resolved from the id may belong to a stream the principal may not
        // see (ADR 0039).
        let failed = |a: &Asked, error_code: i16| MetadataResponseTopic {
            error_code,
            name: if a.by_id.is_some() { unnamed() } else { a.name.clone() },
            topic_id: a.by_id.unwrap_or([0; 16]),
            ..Default::default()
        };
        let r = match response {
            Response::Metadata(r) => r,
            other => {
                // Metadata is never refused today; should it be, every topic
                // asked for says so.
                let error = refusal(other)
                    .map_or(code::UNKNOWN_SERVER_ERROR, |(c, _)| kafka_error(c, code::TOPIC_AUTHORIZATION_FAILED));
                out.topics = self.asked.iter().flatten().map(|a| failed(a, error)).collect();
                return out;
            }
        };
        out.brokers = advertised(&self.listener, &r.brokers)
            .into_iter()
            .map(|(node_id, host, port, rack)| MetadataResponseBroker {
                node_id,
                host,
                port,
                rack,
                ..Default::default()
            })
            .collect();
        // Only streams of the listener's tenant whose names Kafka can spell.
        let topic = |res: &lotse_proto::ResourceMetadata| {
            res.error == ErrorCode::NONE && res.kind == kind::STREAM && res.tenant == tenant && kafka_name_ok(&res.name)
        };
        out.topics = match self.asked {
            None => r
                .resources
                .iter()
                .filter(|res| topic(res))
                .map(|res| describe(res, &self.elsewhere, &self.in_sync, &self.preferred))
                .collect(),
            Some(asked) => asked
                .iter()
                .map(|a| {
                    if let Some(error) = a.decided {
                        return failed(a, error);
                    }
                    let found = r.resources.iter().find(|res| Some(&res.name) == a.name.as_ref());
                    match found {
                        Some(res) if topic(res) => describe(res, &self.elsewhere, &self.in_sync, &self.preferred),
                        // This node's state may be behind (ADR 0145): ask again.
                        Some(res) if res.error == ErrorCode::NOT_LEADER => failed(a, code::LEADER_NOT_AVAILABLE),
                        _ if a.by_id.is_some() => failed(a, code::UNKNOWN_TOPIC_ID),
                        _ => failed(a, code::UNKNOWN_TOPIC_OR_PARTITION),
                    }
                })
                .collect(),
        };
        out
    }
}

/// A stream as Kafka's topic: each partition's leader and its term as the
/// leader epoch, its voters as replicas with its preferred leader first
/// (ADR 0160), and as the in-sync replicas the
/// voters `in_sync` names for a partition this node leads (ADR 0150), else
/// every voter: a node that does not lead has no view of who is in sync,
/// and the leader's own answer is the one a client acts on. A partition
/// whose group this node does not host gets the leader `elsewhere` names,
/// if any (ADR 0151).
fn describe(
    res: &lotse_proto::ResourceMetadata,
    elsewhere: &BTreeMap<(u64, u32), (NodeId, u64)>,
    in_sync: &BTreeMap<(u64, u32), BTreeSet<NodeId>>,
    preferred: &BTreeMap<(u64, u32), NodeId>,
) -> MetadataResponseTopic {
    let partitions = res
        .partitions
        .iter()
        .map(|p| {
            // The preferred leader first: the replica Kafka's clients take as preferred (ADR 0160).
            let ordered = partitions::preferred_first(
                &p.voters.iter().map(|v| u64::from(*v)).collect::<Vec<NodeId>>(),
                preferred.get(&(res.resource_id, p.partition)).copied(),
            );
            let voters: Vec<i32> = ordered.iter().map(|v| node_id(*v)).collect();
            let (leader, term) = match elsewhere.get(&(res.resource_id, p.partition)) {
                Some(&(node, term)) if p.leader == 0 => (node, term),
                _ => (u64::from(p.leader), p.leader_term),
            };
            // 0 names no leader, and a term of 0 none known.
            let (leader_id, error_code) =
                if leader == 0 { (-1, code::LEADER_NOT_AVAILABLE) } else { (node_id(leader), code::NONE) };
            let leader_epoch = if term == 0 { -1 } else { i32::try_from(term).unwrap_or(i32::MAX) };
            MetadataResponsePartition {
                error_code,
                partition_index: i32::try_from(p.partition).unwrap_or(i32::MAX),
                leader_id,
                leader_epoch,
                isr_nodes: match in_sync.get(&(res.resource_id, p.partition)) {
                    Some(heard) => ordered.iter().filter(|v| heard.contains(v)).map(|v| node_id(*v)).collect(),
                    None => voters.clone(),
                },
                replica_nodes: voters,
                offline_replicas: Vec::new(),
                ..Default::default()
            }
        })
        .collect();
    MetadataResponseTopic {
        error_code: code::NONE,
        name: Some(res.name.clone()),
        topic_id: topic_id(res.resource_id),
        is_internal: res.name == crate::offsets_topic::PREFIX,
        partitions,
        ..Default::default()
    }
}

/// What a `DescribeCluster` answer needs.
pub(crate) struct DescribeClusterCtx {
    pub(super) header: RequestHeader,
    pub(super) listener: Arc<KafkaListener>,
    pub(super) controller: Option<NodeId>,
    pub(super) cluster_id: String,
}

/// `DescribeCluster`: the brokers, controller and cluster id `Metadata`
/// gives, from the same native answer.
fn describe_cluster<R: lotse_rt::Runtime, S: StateMachine>(
    at: Translating<'_, R, S>,
    d: DescribeClusterRequest,
) -> Plan {
    if d.endpoint_type != BROKERS {
        let answer = DescribeClusterResponse {
            error_code: code::UNSUPPORTED_ENDPOINT_TYPE,
            error_message: Some(wire::fit("a Lotse node is a broker; it has no controllers to describe".into())),
            ..Default::default()
        };
        let frame = frame::encode_response(&at.header, &KafkaResponse::DescribeCluster(answer));
        return Plan { side: Vec::new(), then: Then::Answer(Reply::Frame(frame)), denied: Vec::new() };
    }
    let ctx = DescribeClusterCtx {
        controller: at.controller(),
        cluster_id: at.cluster_id(),
        header: at.header,
        listener: at.listener,
    };
    let then = Then::Native(Box::new((brokers_only(), KafkaCtx::DescribeCluster(ctx))));
    Plan { side: Vec::new(), then, denied: Vec::new() }
}

impl DescribeClusterCtx {
    fn answer(self, response: &Response) -> DescribeClusterResponse {
        let mut out = DescribeClusterResponse {
            cluster_id: self.cluster_id,
            controller_id: self.controller.map_or(-1, node_id),
            ..Default::default()
        };
        match response {
            Response::Metadata(r) => {
                out.brokers = advertised(&self.listener, &r.brokers)
                    .into_iter()
                    .map(|(broker_id, host, port, rack)| DescribeClusterBroker {
                        broker_id,
                        host,
                        port,
                        rack,
                        ..Default::default()
                    })
                    .collect();
            }
            other => {
                (out.error_code, out.error_message) = match refusal(other) {
                    Some((c, message)) => (kafka_error(c, code::CLUSTER_AUTHORIZATION_FAILED), message),
                    None => (code::UNKNOWN_SERVER_ERROR, None),
                };
            }
        }
        out
    }
}

mod acls;
pub(super) mod classic;
mod describe;
mod fetch;
mod group_admin;
mod groups;
pub(crate) mod names;
mod offsets;
mod partitions;
mod produce;
mod producer_id;
mod quotas;
mod records;
pub(crate) mod sessions;
pub(crate) mod share;
pub(crate) mod share_acks;
pub(crate) mod share_dlq;
pub(crate) mod share_fetch;
mod share_groups;
pub(crate) mod share_offsets;
pub(crate) mod share_sessions;
pub(crate) mod tokens;
pub(super) mod topics;
pub(super) mod txn;
mod users;

/// A node's fetch sessions, shared by the main loop, which takes a fetch's
/// session fields, and the answers, which judge what has news.
pub(crate) type SharedSessions = Arc<Mutex<sessions::FetchSessions>>;
pub(crate) use producer_id::{ProducerIdJob, ProducerIds};

#[cfg(test)]
mod tests;
