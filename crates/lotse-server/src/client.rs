//! Serving clients over the native protocol ([`lotse_proto`]).
//!
//! Connections are read and written by their own tasks; every decoded
//! request goes to the node's main loop, which owns the replicas. There:
//!
//! - `ApiVersions` and `Metadata` are answered at once.
//! - `Produce` proposes each batch to its partition's group and answers once
//!   every batch's outcome is known. A batch is written when its index is
//!   committed **on this node** and holds the term it was proposed in;
//!   committed entries never change, so that answer is final. A batch whose
//!   entry is replaced before it commits here is not reported as failed:
//!   another node may still hold it and commit it later, so the request runs
//!   into its timeout and the outcome is unknown (`REQUEST_TIMED_OUT`).
//! - `Fetch` reads from the leader's log and never returns a batch at or
//!   beyond the commit index (the high watermark), and with `read_committed`
//!   none at or beyond the last stable offset; it lists the aborted
//!   transactions in what it returns. Without enough data it waits until a
//!   commit brings more or `max_wait_ms` runs out.
//! - Transactions ([`coord`]): `InitProducer` with a transactional id,
//!   `AddPartitionsToTxn` and `EndTxn` change the coordinator group's state;
//!   the node then writes the markers with the internal `WriteTxnMarkers`,
//!   which a partition leader answers once the marker is committed (or is
//!   not needed).
//!
//! - `FindCoordinator` names the leader of the coordinator group, and
//!   `InitProducer` hands out producer ids there: it proposes an allocation
//!   entry and, once that is committed under the same rule as a produce,
//!   answers with its Raft index. Indices are never reused, so neither are
//!   ids.
//!
//! - Queues ([`queues`]): `Subscribe`, `Credit`, `Ack`, `Nack` and
//!   `Unsubscribe`; the queue's leader pushes deliveries to subscribers.
//!   Messages reach a queue by `Produce` to its partition 0.
//!
//! Until the metadata group exists, streams and queues and their groups come
//! from the node configuration ([`StreamConfig`], [`QueueConfig`]), and so
//! does the coordinator group.

use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::sync::atomic::AtomicBool;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use bytes::Bytes;
use lotse_proto::{
    AbortedTxn, ApiKey, ApiVersionsResponse, BindingMetadata, Broker, ErrorCode, ExchangeMetadata,
    FetchPartitionResponse, FetchRequest, FetchResourceResponse, FetchResponse, FindCoordinatorRequest,
    FindCoordinatorResponse, GroupIndex, InitProducerResponse, LeaderHint, MarkerResult, MetadataRequest,
    MetadataResponse, PartitionMetadata, ProducePartitionResponse, ProduceRequest, ProduceResourceResponse,
    ProduceResponse, Request, RequestHeader, ResourceMetadata, Response, TxnPartitionResult, TxnResourceResult,
    VerifyTxnRequest, WriteTxnMarkersRequest, WriteTxnMarkersResponse, coordinator, isolation, kind,
};
use lotse_raft::{NodeId, RaftGroup, Role};
use lotse_record::Batch;
use lotse_route::Exchange;
use lotse_rt::{Conn, Instant, Runtime};

use crate::access::{Access, acl_host};
use crate::auth::{Auth, Principal};
use crate::replica::{Error, MarkerOutcome, ProposeError, Proposed, Replica, StateMachine};
use crate::signal::{Signal, race};
use crate::wire::GroupId;

mod acls;
mod actions;
mod admin;
mod audit;
use audit::describe_audit;
pub(crate) mod certs;
mod conn;
pub(crate) use conn::{Commands, Connection};
mod coord;
mod empty;
mod forward;
pub(crate) use forward::{AdminForwardJob, FORWARD_TIMEOUT, Forwarded};
mod group_configs;
mod groups;
pub(crate) mod hold;
pub(crate) mod ids;
mod kafka;
pub(crate) use kafka::ProducerIdJob;
pub(crate) use kafka::names::KafkaNames;
pub(crate) use kafka::share::{LetterOutcome, ShareAnswer, ShareJob, ShareKey, ShareRequest};
pub(crate) use kafka::share_dlq::{LetterJob, outcome_of};
pub(crate) use kafka::share_fetch::fetches_nothing;
pub(crate) use kafka::share_offsets::{SHARE_ENDS_TIMEOUT, ShareEndsJob};
pub(crate) use kafka::topic_id;
mod length;
mod limits;
mod nodes;
mod offsets;
mod publish;
pub(crate) use nodes::{managed_groups, moving};
mod queues;
mod quotas;
mod records;
mod retire;
pub(crate) mod session;
mod sessions;
mod share_state;
mod stats;
mod tokens;
mod upgrade;
pub(crate) use upgrade::TurnJob;
mod verify;

pub(crate) use admin::AdminView;
pub(crate) use coord::MarkerJob;
pub(crate) use empty::{EmptyAnswer, EmptyJob};
pub(crate) use publish::{PublishJob, PublishWrite};
pub use queues::QueueConfig;
pub(crate) use retire::ForwardJob;
pub(crate) use stats::{NetStats, NodeView};
pub(crate) use verify::{Key as VerifyKey, VerifyJob};

/// A stream and the Raft group of each of its partitions.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StreamConfig {
    /// Name clients look it up by.
    pub name: String,
    /// Id used by data-path requests.
    pub resource_id: u64,
    /// Partition `i` is replicated by group `partitions[i]`.
    pub partitions: Vec<GroupId>,
}

/// Responses and pushes waiting to be written to one connection.
#[derive(Default)]
pub(crate) struct Outbox {
    queue: Mutex<VecDeque<Bytes>>,
    ready: Signal,
    /// The connection is gone (its subscriptions end).
    closed: AtomicBool,
    /// The connection is to end once what is queued is written: a Kafka
    /// close ([`kafka::Reply::Close`]).
    ending: Signal,
    /// The client's address, for metrics.
    peer: String,
    /// When this connection's pauses for its byte rates end (ADR 0148).
    pauses: Mutex<hold::Pauses>,
    /// The client certificate the connection authenticated with and the
    /// principal it names, for `RenewCertificate` (ADR 0123).
    presented: Option<(lotse_rt::CertInfo, String)>,
    /// The request the main loop is handling on this connection, and the
    /// indexes its answer carries: what the node's replicas of the
    /// metadata and coordinator groups have applied ([`Answering`]).
    answering: Mutex<Option<(u32, Vec<GroupIndex>)>>,
    /// On a connection through a Kafka listener: its answers in the order of
    /// their requests, and how each native answer becomes Kafka's
    /// ([`Outbox::kafka`]).
    kafka: Option<Mutex<kafka::KafkaOut>>,
    /// For a request run on another's behalf, a forwarded admin write: where
    /// its one answer goes instead of a connection (ADR 0152).
    relay: Option<forward::Relay>,
}

impl Outbox {
    /// Pauses this connection's data requests in `dir` for `throttle_ms`
    /// from `now` (ADR 0148); nothing for 0.
    pub(crate) fn pause(&self, dir: crate::throttle::Dir, now: Instant, throttle_ms: u32) {
        if throttle_ms > 0 {
            let until = now + Duration::from_millis(u64::from(throttle_ms));
            self.pauses.lock().expect("pauses lock").pause(dir, until);
        }
    }

    /// When this connection's pauses end.
    pub(crate) fn pauses(&self) -> hold::Pauses {
        *self.pauses.lock().expect("pauses lock")
    }

    /// Answers `correlation_id`. While the main loop handles that request
    /// ([`Outbox::answering`]), the answer carries the indexes it is
    /// answered at; any later answer names them with
    /// [`Outbox::push_applied`].
    fn push(&self, correlation_id: u32, response: &Response) {
        let applied = match &*self.answering.lock().expect("outbox lock") {
            Some((id, applied)) if *id == correlation_id => applied.clone(),
            _ => Vec::new(),
        };
        self.push_applied(correlation_id, response, &applied);
    }

    /// Answers `correlation_id` with the header tag `applied`: for each
    /// group, the index the node had applied when it answered (zone reads
    /// design, section 2). Empty writes no tag.
    pub(crate) fn push_applied(&self, correlation_id: u32, response: &Response, applied: &[GroupIndex]) {
        if let Some(relay) = &self.relay {
            return relay.answer(correlation_id, response, applied);
        }
        if self.kafka.is_some() {
            return self.kafka_answer(correlation_id, response);
        }
        let tags = lotse_proto::FrameTags { read_at_least: Vec::new(), applied: applied.to_vec() };
        self.push_frame(lotse_proto::encode_response_tagged(correlation_id, &tags, response));
    }

    /// Marks `correlation_id` as handled now, answered from replicas that
    /// have applied `applied`, until the guard drops. Nothing applies
    /// while a request is handled, so every answer it gets then is
    /// answered at these indexes, refusals included.
    fn answering(&self, correlation_id: u32, applied: Vec<GroupIndex>) -> Answering<'_> {
        *self.answering.lock().expect("outbox lock") = Some((correlation_id, applied));
        Answering(self)
    }

    pub(crate) fn push_frame(&self, frame: Bytes) {
        self.queue.lock().expect("outbox lock").push_back(frame);
        self.ready.set();
    }
}

/// While it lives, answers to the request [`Outbox::answering`] names
/// carry its indexes. An answer that comes later, after more has applied,
/// must not carry them: they could be below the write it answers.
struct Answering<'a>(&'a Outbox);

impl Drop for Answering<'_> {
    fn drop(&mut self) {
        *self.0.answering.lock().expect("outbox lock") = None;
    }
}

/// A decoded request on its way to the main loop.
pub(crate) struct ClientRequest {
    outbox: Arc<Outbox>,
    header: RequestHeader,
    request: Request,
    /// Who the request acts as.
    principal: Principal,
    /// How its session signed in, [`lotse_proto::session_mechanism`].
    mechanism: u8,
    /// The request header's `read_at_least`: for each group, the highest
    /// index the client saw applied. Only zone reads look at it.
    read_at_least: Vec<lotse_proto::GroupIndex>,
    /// The protocol the request came in.
    dialect: Dialect,
}

/// The protocol a request came in.
pub(crate) enum Dialect {
    /// Lotse's own: `header` and `request` say what is asked.
    Native,
    /// Kafka's: the call says what is asked, and the answer is Kafka's.
    /// Boxed: Kafka's requests are large beside a native one.
    Kafka(Box<crate::kafka::KafkaCall>),
    /// A native request the node made from a Kafka request, handled as a
    /// native one. `acks_all` is false for a produce with `acks` 0 or 1,
    /// which a stream's `min.insync.replicas` neither refuses nor holds, as
    /// in Kafka (ADR 0150); a native produce counts as `acks=all`.
    Translated {
        /// The Kafka produce asked for `acks=all`.
        acks_all: bool,
        /// A `GroupHeartbeat` made from a KIP-848 `ConsumerGroupHeartbeat`:
        /// the member id it chose and what it tells of itself (ADR 0154).
        member: Option<Box<groups::KafkaMember>>,
        /// The Kafka `Produce` version of a produce with a transactional id:
        /// from 12 its client speaks transaction version 2, and the
        /// partition's leader adds the partition to the transaction (ADR
        /// 0155).
        txn_version: Option<i16>,
    },
}

impl ClientRequest {
    /// A Kafka request from a connection signed in as `principal`. The
    /// native `header` carries only the correlation id; the main loop
    /// reads the call alone and never the native `request`.
    pub(crate) fn kafka(
        outbox: Arc<Outbox>,
        call: crate::kafka::KafkaCall,
        principal: Principal,
        mechanism: u8,
    ) -> ClientRequest {
        ClientRequest {
            outbox,
            header: RequestHeader {
                api_key: ApiKey::API_VERSIONS,
                api_version: 0,
                correlation_id: call.header.correlation_id as u32,
                flags: 0,
            },
            request: Request::ApiVersions,
            principal,
            mechanism,
            read_at_least: Vec::new(),
            dialect: Dialect::Kafka(Box::new(call)),
        }
    }
}

/// Reads requests from one connection and writes its responses. Requests
/// reach the main loop only once the connection is authenticated (or needs
/// not be); the SASL requests are answered here.
pub(crate) async fn serve<R: Runtime>(
    rt: R,
    conn: R::Conn,
    peer: String,
    commands: Commands,
    net: Arc<NetStats>,
    stop: Signal,
    auth: Arc<Auth<R>>,
) {
    let mut c = Connection::open(rt, conn, peer, commands, net, stop, auth, None);
    while let Some(frame) = c.next().await {
        match lotse_proto::decode_request_tagged(frame) {
            Ok((header, _, Request::SaslHandshake(req))) => {
                let answer = c.session.handshake(&req);
                c.outbox.push(header.correlation_id, &Response::SaslHandshake(answer));
            }
            Ok((header, _, Request::SaslAuthenticate(req))) => {
                let Some(step) = c.authenticate(&req).await else { break };
                c.outbox.push(header.correlation_id, &Response::SaslAuthenticate(step.response));
                if step.close {
                    break;
                }
            }
            // A certificate over its principal's connection limit: refused
            // at its first request, and the connection closes (ADR 0148).
            Ok((header, _, request)) if c.session.over_limit() && !matches!(request, Request::ApiVersions) => {
                c.outbox.push(header.correlation_id, &Response::Error(ErrorCode::CONNECTION_LIMIT));
                break;
            }
            Ok((header, tags, request)) => match c.principal() {
                Some((principal, mechanism)) => {
                    let dir = hold::direction(&request);
                    let req = ClientRequest {
                        outbox: c.outbox.clone(),
                        header,
                        request,
                        principal,
                        mechanism,
                        read_at_least: tags.read_at_least,
                        dialect: Dialect::Native,
                    };
                    c.dispatch(dir, req);
                }
                // Which versions a node speaks is no secret: a client asks
                // before it knows how to authenticate.
                None if matches!(request, Request::ApiVersions) => c.send(ClientRequest {
                    outbox: c.outbox.clone(),
                    header,
                    request,
                    principal: Principal::Anonymous,
                    mechanism: lotse_proto::session_mechanism::NONE,
                    read_at_least: Vec::new(),
                    dialect: Dialect::Native,
                }),
                None => c.outbox.push(header.correlation_id, &Response::Error(ErrorCode::UNAUTHORIZED)),
            },
            // The client may retry with a version this node speaks.
            Err(lotse_proto::DecodeError::Unsupported(h)) => {
                c.outbox.push(h.correlation_id, &Response::Error(ErrorCode::UNSUPPORTED_VERSION))
            }
            // A frame that does not decode leaves nothing to answer: close.
            Err(_) => break,
        }
    }
    c.close().await;
}

async fn write_to<C: Conn>(conn: Arc<C>, outbox: Arc<Outbox>, net: Arc<NetStats>, stop: Signal, closed: Signal) {
    loop {
        let next = outbox.queue.lock().expect("outbox lock").pop_front();
        match next {
            Some(frame) => {
                NetStats::add(&net.client_out, frame.len());
                if race(conn.send(frame), &[&stop]).await.is_none_or(|r| r.is_err()) {
                    // An answer that cannot be written leaves the client
                    // waiting for it: the connection ends, so the client
                    // connects again at once instead of at its timeout.
                    outbox.ending.set();
                    return;
                }
            }
            // Once the reader is done, what is queued still goes out (the
            // answer to a failed login, say), then the writer ends.
            // A Kafka close ends the connection once what came before it
            // is written.
            None if closed.is_set() || stop.is_set() || outbox.ending.is_set() => return,
            None => {
                race(outbox.ready.wait(), &[&stop, &closed, &outbox.ending]).await;
                outbox.ready.take();
            }
        }
    }
}

/// One batch of a `Produce` whose outcome is not known yet.
struct Waiting {
    resource: usize,
    partition: usize,
    group: GroupId,
    last: u64,
    term: u64,
    /// The batch's size and records, counted once it is acknowledged.
    bytes: u64,
    records: u64,
    /// How many voters must hold the batch before it is answered: its
    /// stream's `min.insync.replicas` (ADR 0150). Up to a majority, commit
    /// alone gives that many.
    copies: usize,
}

struct PendingProduce {
    outbox: Arc<Outbox>,
    correlation_id: u32,
    /// When it arrived, for the commit latency.
    arrived: Instant,
    deadline: Instant,
    response: ProduceResponse,
    waiting: Vec<Waiting>,
    /// Batches waiting for the transaction coordinator (ADR 0057).
    held: Vec<verify::Held>,
}

/// An `InitProducer` waiting for its allocation entry to commit.
struct PendingInit {
    outbox: Arc<Outbox>,
    correlation_id: u32,
    deadline: Instant,
    group: GroupId,
    last: u64,
    term: u64,
}

/// A connection that stays open tells the certificate inventory again after
/// this (ADR 0091).
const NOTE_CERT_EVERY: Duration = Duration::from_secs(600);

/// How often a waiting token session compares its token's expiry with the
/// wall clock (ADR 0133). Nothing signals a step of the wall clock, and a
/// timer a second per token connection costs little.
const TOKEN_RECHECK: Duration = Duration::from_secs(1);

/// How long the coordinator waits for an allocation to commit.
const INIT_TIMEOUT: Duration = Duration::from_secs(5);

struct PendingFetch {
    outbox: Arc<Outbox>,
    correlation_id: u32,
    deadline: Instant,
    request: FetchRequest,
    /// Who reads, for the byte rates (ADR 0148).
    principal: Principal,
}

/// What the main loop knows about the cluster, for answering clients.
#[derive(Clone, Copy)]
pub(crate) struct ClusterView<'a> {
    pub(crate) streams: &'a [StreamConfig],
    pub(crate) queues: &'a [QueueConfig],
    pub(crate) exchanges: &'a [Exchange],
    /// Resources deleted at runtime: gone for good.
    pub(crate) deleted: &'a crate::metadata::Deleted,
    /// How long a group member may go without a heartbeat.
    pub(crate) group_session: Duration,
    /// How often group members send heartbeats.
    pub(crate) group_heartbeat: Duration,
    /// The metadata group and what admin requests need.
    pub(crate) admin: admin::AdminView<'a>,
    pub(crate) client_addrs: &'a BTreeMap<NodeId, String>,
    /// Nodes' zones, reported as `rack` in `Metadata` (ADR 0104).
    pub(crate) zones: &'a BTreeMap<NodeId, String>,
    pub(crate) coordinator: Option<GroupId>,
    /// The node itself, for metrics.
    pub(crate) node: NodeView<'a>,
    pub(crate) now: Instant,
    /// The wall clock in milliseconds since the epoch: for stamping what
    /// leaders append and for comparing with it, never for intervals.
    pub(crate) unix_ms: u64,
    /// Who may do what.
    pub(crate) access: &'a Access,
    /// Groups this node follows but must not serve follower reads of: it
    /// has not heard its leader lately, or not caught up with what the
    /// leader said was committed within `follower_max_lag` (ADR 0116).
    pub(crate) lagging: &'a BTreeSet<GroupId>,
    /// For groups this node leads: the voters it heard lately that caught
    /// up within `follower_max_lag`, which it may name to a reader in their
    /// zone. A group with none is absent.
    pub(crate) current_voters: &'a BTreeMap<GroupId, BTreeSet<NodeId>>,
    /// Whether this node's metadata state may be behind its leader's: it
    /// follows the metadata group and lags (as above), or leads it and has
    /// not applied an entry of its own term yet. Such a node does not call
    /// a name unknown, since a resource its state lacks may well exist
    /// (ADR 0145).
    pub(crate) metadata_behind: bool,
}

/// What this node can say about a cluster version (ADR 0164): whether what
/// it introduced may be written and asked for.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Version {
    /// In force by this node's metadata state: the version never falls, so
    /// this holds however far behind the state may be.
    InForce,
    /// Not in force by a metadata state that is current: refused for good,
    /// with `UNSUPPORTED_VERSION` or the version's own refusal.
    NotYet,
    /// Not in force by a metadata state that may be behind (ADR 0145): the
    /// version may well be in force, so this node writes nothing that
    /// depends on it and answers with a code the client retries.
    Unknown,
}

impl Version {
    /// The version of `since` as `state` has it, `behind` if that state may
    /// be behind its leader's. No state, on a node without a metadata
    /// group, is a version never raised.
    pub(crate) fn of(state: Option<&crate::metadata::MetadataState>, behind: bool, since: u32) -> Version {
        Version::at(state.and_then(|s| s.cluster_version), behind, since)
    }

    /// The version of `since` in a cluster at `cluster_version`, as a
    /// metadata state has it that may be behind if `behind`.
    pub(crate) fn at(cluster_version: Option<u32>, behind: bool, since: u32) -> Version {
        if cluster_version.is_some_and(|v| v >= since) {
            Version::InForce
        } else if behind {
            Version::Unknown
        } else {
            Version::NotYet
        }
    }

    /// Whether the version is in force.
    pub(crate) fn in_force(self) -> bool {
        self == Version::InForce
    }

    /// `None` while the version is in force; otherwise `not_yet` when it is
    /// not, and `unknown`, a code the client retries, when this node cannot
    /// tell.
    pub(crate) fn refusal<T>(self, not_yet: T, unknown: T) -> Option<T> {
        match self {
            Version::InForce => None,
            Version::NotYet => Some(not_yet),
            Version::Unknown => Some(unknown),
        }
    }
}

/// The message of a refusal for [`Version::Unknown`].
pub(crate) const VERSION_UNKNOWN: &str =
    "this node's view of the cluster version may be behind; ask again or ask another node";

impl ClusterView<'_> {
    /// The cluster version `since` as this node's metadata replica has it
    /// ([`Version`], ADR 0164).
    pub(crate) fn version<R: Runtime, S: StateMachine>(
        &self,
        groups: &BTreeMap<GroupId, Replica<R, S>>,
        since: u32,
    ) -> Version {
        let state = self.admin.metadata.and_then(|g| groups.get(&g)).map(|r| r.metadata());
        Version::of(state, self.metadata_behind, since)
    }
}

impl ClusterView<'_> {
    /// Why a group with `membership` takes no new data now, if it does
    /// not: one of its voters is low on disk (ADR 0122). Leaders ask only
    /// about batches new to them; what keeps the log moving (acks,
    /// markers, checkouts, the cluster's own groups) is never refused.
    pub(crate) fn storage_full(&self, membership: &lotse_raft::Membership) -> Option<String> {
        let low: Vec<String> = membership
            .all_voters()
            .into_iter()
            .filter(|n| self.node.disk_low.contains(n))
            .map(|n| n.to_string())
            .collect();
        let who = match low.len() {
            0 => return None,
            1 => format!("node {} has", low[0]),
            _ => format!("nodes {} have", low.join(", ")),
        };
        Some(format!("{who} less free disk space than the limit; nothing was written, try again later"))
    }

    /// The tenant of a resource this node knows.
    pub(crate) fn tenant_of(&self, resource_id: u64) -> Option<String> {
        self.access.resources.get(&resource_id).map(|(_, tenant)| tenant.clone())
    }

    /// Why a group takes no new data now because a storage limit over its
    /// resource is full (ADR 0147): its tenant's own limit, or a prefix
    /// limit its name starts with. Asked, like the disk, only about batches
    /// new to the leader.
    pub(crate) fn quota_full(&self, g: GroupId) -> Option<String> {
        if self.node.quotas_full.is_empty() {
            return None;
        }
        let (id, _) = self.resource_of(g)?;
        // The broker's copy of committed offsets goes on (ADR 0169).
        if self.access.offsets.contains(&id) {
            return None;
        }
        let (name, tenant) = self.access.resources.get(&id)?;
        if self.node.quotas_full.contains(&(tenant.clone(), String::new())) {
            return Some(format!(
                "the storage limit of tenant {tenant:?} is reached; nothing was written. Free space or raise the limit"
            ));
        }
        let prefix = self
            .node
            .quotas_full
            .range((tenant.clone(), String::new())..)
            .take_while(|(t, _)| t == tenant)
            .find(|(_, p)| !p.is_empty() && name.starts_with(p.as_str()))?;
        Some(format!(
            "the storage limit of prefix {:?} in tenant {tenant:?} is reached; nothing was written. Free space or \
             raise the limit",
            prefix.1
        ))
    }

    /// The stream or queue partition a group serves.
    fn resource_of(&self, g: GroupId) -> Option<(u64, u32)> {
        if let Some(q) = self.queues.iter().find(|q| q.group == g) {
            return Some((q.resource_id, 0));
        }
        self.streams.iter().find_map(|s| s.partitions.iter().position(|p| *p == g).map(|i| (s.resource_id, i as u32)))
    }

    /// The group of a stream's partition or a queue (partition 0), for
    /// writes.
    fn group_of(&self, resource_id: u64, partition: u32) -> Option<GroupId> {
        if let Some(q) = self.queues.iter().find(|q| q.resource_id == resource_id) {
            return (partition == 0).then_some(q.group);
        }
        self.stream_group_of(resource_id, partition)
    }

    /// The group of a stream's partition. Queues are not fetched: their
    /// logs hold acks too, and are read through subscriptions.
    fn stream_group_of(&self, resource_id: u64, partition: u32) -> Option<GroupId> {
        let s = self.streams.iter().find(|s| s.resource_id == resource_id)?;
        s.partitions.get(partition as usize).copied()
    }

    /// Why a partition cannot be served here: it does not exist (any
    /// more), or the client must look for its leader elsewhere: a group
    /// created at runtime runs on its voters only, and a resource created a
    /// moment ago may not have reached this node's metadata yet (runtime
    /// ids are never configured). A deleted id is gone for good: ids are
    /// never reused.
    fn absent(&self, resource_id: u64, group: Option<GroupId>) -> ErrorCode {
        if self.deleted.contains(&resource_id) {
            ErrorCode::UNKNOWN_RESOURCE
        } else if group.is_some() || resource_id >= crate::metadata::DYNAMIC_BASE {
            ErrorCode::NOT_LEADER
        } else {
            ErrorCode::UNKNOWN_RESOURCE
        }
    }
}

/// What a request waiting on `group` hears when the group was deleted.
const GONE: &str = "the resource was deleted";

/// What it hears when the group moved off this node (ADR 0048).
const MOVED: &str = "outcome unknown: the partition moved to other nodes";

/// The group a zone read is answered from (the zone reads design, section
/// 2): the coordinator group for `OffsetFetch`, the metadata group for the
/// admin reads; `None` for any other request, which ignores
/// `read_at_least`. Every handler of a request listed here calls
/// `Clients::metadata_read`, `Clients::read_replica` or
/// `Clients::offset_read` before it answers anything: `Clients::handle`
/// skips the access check for a read that check refuses, trusting the
/// handler to refuse it too.
fn zone_read_group(request: &Request, view: &ClusterView<'_>) -> Option<GroupId> {
    match request {
        Request::OffsetFetch(_) => view.coordinator,
        Request::DescribeConfigs(_)
        | Request::DescribeNodes(_)
        | Request::DescribeUsers(_)
        | Request::DescribeTokens(_)
        | Request::DescribeCertificates(_)
        | Request::DescribeCertificateRequests(_)
        | Request::DescribeUpgrade(_)
        | Request::DescribeTenants(_)
        | Request::DescribeLimits(_)
        | Request::DescribeAcls(_)
        | Request::DescribeGroupConfigs(_)
        | Request::DescribeRoleBindings(_) => view.admin.metadata,
        _ => None,
    }
}

/// A request's name for the audit log: its variant, `CreateTenant`.
fn request_name(request: &Request) -> String {
    debug_head(request)
}

/// What `value`'s derived `Debug` writes before its first field: a
/// variant's name. Formatting stops there, so a denied request of many
/// MiB is not formatted whole on the node loop just to be named.
fn debug_head(value: &dyn std::fmt::Debug) -> String {
    struct Head(String);
    impl std::fmt::Write for Head {
        fn write_str(&mut self, s: &str) -> std::fmt::Result {
            match s.find(['(', ' ', '{']) {
                Some(at) => {
                    self.0.push_str(&s[..at]);
                    Err(std::fmt::Error)
                }
                None => {
                    self.0.push_str(s);
                    Ok(())
                }
            }
        }
    }
    let mut head = Head(String::new());
    // The error is the writer stopping at the first field.
    let _ = std::fmt::write(&mut head, format_args!("{value:?}"));
    head.0
}

/// The name a request concerns and its tenant, where it names one, for
/// the audit log.
fn request_resource(request: &Request, access: &crate::access::Access) -> (String, String) {
    let by_id = |id: u64| access.resources.get(&id).cloned().unwrap_or_default();
    match request {
        Request::CreateStream(r) => (r.name.clone(), r.tenant.clone()),
        Request::CreateQueue(r) => (r.name.clone(), r.tenant.clone()),
        Request::DeclareExchange(r) => (r.name.clone(), r.tenant.clone()),
        Request::CreateTenant(r) => (r.name.clone(), r.name.clone()),
        Request::DeleteTenant(r) => (r.name.clone(), r.name.clone()),
        Request::AlterUser(r) => (r.user.clone(), String::new()),
        Request::DeleteResource(r) => by_id(r.resource_id),
        Request::AlterConfigs(r) => by_id(r.resource_id),
        Request::CreatePartitions(r) => by_id(r.resource_id),
        Request::Produce(r) => r.resources.first().map(|x| by_id(x.resource_id)).unwrap_or_default(),
        Request::Fetch(r) => r.resources.first().map(|x| by_id(x.resource_id)).unwrap_or_default(),
        Request::DeleteRecords(r) => r.resources.first().map(|x| by_id(x.resource_id)).unwrap_or_default(),
        // Only a Kafka client's is ever denied; the listener names the tenant.
        Request::FindCoordinator(r) => (r.key.clone(), String::new()),
        Request::InitProducer(r) => (r.txn_id.clone().unwrap_or_default(), r.tenant.clone()),
        // A Kafka client's is denied with one topic for a topic it may not write, and with none for the transactional
        // id.
        Request::AddPartitionsToTxn(r) => match r.resources.first() {
            Some(x) => by_id(x.resource_id),
            None => (r.txn_id.clone(), r.tenant.clone()),
        },
        Request::EndTxn(r) => (r.txn_id.clone(), r.tenant.clone()),
        Request::AddOffsetsToTxn(r) => match r.resources.first() {
            Some(x) => by_id(x.resource_id),
            None => (r.txn_id.clone(), r.tenant.clone()),
        },
        // A Kafka client's classic group request is denied as the native request of the same meaning.
        Request::GroupHeartbeat(r) => (r.group_id.clone(), r.tenant.clone()),
        // The topic a commit or fetch names, or the group when it names none: a Kafka client's is denied with one
        // topic for a topic it may not read, and with none for a group it may not use.
        Request::CommitOffsets(r) => match r.resources.first() {
            Some(x) => by_id(x.resource_id),
            None => (r.group_id.clone(), r.tenant.clone()),
        },
        Request::OffsetFetch(r) => match r.resources.first() {
            Some(x) => by_id(x.resource_id),
            None => (r.group_id.clone(), r.tenant.clone()),
        },
        // A Kafka client's is denied one group at a time; a native one names the group refused (`record_denied`).
        Request::DeleteGroups(r) => (r.group_ids.first().cloned().unwrap_or_default(), r.tenant.clone()),
        Request::DeleteOffsets(r) => match r.resources.first() {
            Some(x) => by_id(x.resource_id),
            None => (r.group_id.clone(), r.tenant.clone()),
        },
        Request::CreateAcls(r) => (String::new(), r.tenant.clone()),
        Request::DescribeAcls(r) => (String::new(), r.tenant.clone()),
        Request::DeleteAcls(r) => (String::new(), r.tenant.clone()),
        Request::AlterGroupConfigs(r) => (r.group.clone(), r.tenant.clone()),
        Request::DescribeGroupConfigs(r) => (r.groups.first().cloned().unwrap_or_default(), r.tenant.clone()),
        _ => (String::new(), String::new()),
    }
}

/// The groups among the metadata and coordinator groups whose replicas
/// answer `request` here: its answer carries what each has applied, so a
/// client can ask a follower for no less (zone reads design, section 2).
/// The access check every request has reads the metadata group too, but
/// only answers given from these groups' state name them.
fn answer_groups(request: &Request, view: &ClusterView<'_>) -> Vec<GroupId> {
    let metadata = view.admin.metadata;
    let coordinator = view.coordinator;
    let groups: [Option<GroupId>; 2] = match request {
        Request::Metadata(_)
        | Request::CreateStream(_)
        | Request::CreateQueue(_)
        | Request::DeclareExchange(_)
        | Request::Bind(_)
        | Request::Unbind(_)
        | Request::DeleteResource(_)
        | Request::AlterConfigs(_)
        | Request::DescribeConfigs(_)
        | Request::AlterUser(_)
        | Request::DescribeUsers(_)
        | Request::CreateTenant(_)
        | Request::DeleteTenant(_)
        | Request::DescribeTenants(_)
        | Request::AlterRoleBindings(_)
        | Request::DescribeRoleBindings(_)
        | Request::AddNode(_)
        | Request::RemoveNode(_)
        | Request::DescribeNodes(_)
        | Request::MoveLeader(_)
        | Request::ReassignPartition(_)
        | Request::CreatePartitions(_)
        | Request::SettleVoters(_)
        | Request::RevokeSessions(_)
        | Request::RevokeCertificate(_)
        | Request::DescribeCertificates(_)
        | Request::RecordCertificates(_)
        | Request::RequestCertificate(_)
        | Request::DescribeCertificateRequests(_)
        | Request::RecordCertificate(_)
        | Request::RenewCertificate(_)
        | Request::ReportDisk(_)
        | Request::Turn(_)
        | Request::ReportVersion(_)
        | Request::AlterUpgrade(_)
        | Request::DescribeUpgrade(_)
        | Request::CreateToken(_)
        | Request::DescribeTokens(_)
        | Request::RevokeToken(_)
        | Request::AlterQuota(_)
        | Request::DescribeQuotas(_)
        | Request::AlterRate(_)
        | Request::AlterConnectionLimit(_)
        | Request::DescribeLimits(_)
        | Request::CreateAcls(_)
        | Request::DescribeAcls(_)
        | Request::DeleteAcls(_)
        | Request::AlterGroupConfigs(_)
        | Request::DescribeGroupConfigs(_) => [metadata, None],
        Request::AppendAudit(_) | Request::DescribeAudit(_) => [None, None],
        Request::InitProducer(_)
        | Request::AddPartitionsToTxn(_)
        | Request::VerifyTxn(_)
        | Request::ReadShareState(_)
        | Request::WriteShareState(_)
        | Request::EndTxn(_)
        | Request::AddOffsetsToTxn(_)
        | Request::GroupHeartbeat(_)
        | Request::CommitOffsets(_)
        | Request::DeleteGroups(_)
        | Request::DeleteOffsets(_) => [coordinator, None],
        // Its access check reads the metadata group (`Clients::offset_read`).
        Request::OffsetFetch(_) => [coordinator, metadata],
        // Answered from partitions, queues, the node itself or the
        // connection; `FindCoordinator` and `WhoAmI` from the node's view.
        Request::ApiVersions
        | Request::FindCoordinator(_)
        | Request::Produce(_)
        | Request::Fetch(_)
        | Request::ListOffsets(_)
        | Request::WriteTxnMarkers(_)
        | Request::Subscribe(_)
        | Request::Credit(_)
        | Request::Ack(_)
        | Request::Nack(_)
        | Request::Unsubscribe(_)
        | Request::DeadLetter(_)
        | Request::Publish(_)
        | Request::DescribeMetrics(_)
        | Request::WhoAmI(_)
        | Request::DescribeSessions(_)
        | Request::SaslHandshake(_)
        | Request::SaslAuthenticate(_)
        | Request::CheckEmpty(_)
        | Request::PurgeQueue(_)
        | Request::Requeue(_)
        | Request::DeleteRecords(_) => [None, None],
        // The answer it carries names what was applied where it ran.
        Request::Forward(_) => [None, None],
    };
    let mut out: Vec<GroupId> = groups.into_iter().flatten().collect();
    out.dedup();
    out
}

/// What this node's replicas of `of` have applied; a group it has no
/// replica of names nothing.
fn applied_at<R: Runtime, S: StateMachine>(
    groups: &BTreeMap<GroupId, Replica<R, S>>,
    of: &[GroupId],
) -> Vec<GroupIndex> {
    of.iter().filter_map(|g| groups.get(g).map(|r| GroupIndex { group: *g, index: r.applied() })).collect()
}

/// What a write's answer names for its group: the replica's applied index,
/// and for a write that succeeded never less than its entry `written`. A
/// write is decided once committed, and a leader that is a quorum alone
/// commits in the round it persists, a round before it applies.
fn write_applied<R: Runtime, S: StateMachine>(
    group: GroupId,
    replica: &Replica<R, S>,
    written: Option<u64>,
) -> [GroupIndex; 1] {
    [GroupIndex { group, index: replica.applied().max(written.unwrap_or(0)) }]
}

fn hint(raft: &RaftGroup) -> Option<LeaderHint> {
    raft.leader().map(|l| LeaderHint { leader: l as u32, term: raft.term() })
}

/// The replica a leader names to a reader in `zone` (the zone reads
/// design, section 1): the lowest-id voter in that zone that is not the
/// leader and is `current`. None when the leader is in the zone itself,
/// since the reader is where it should be.
pub(crate) fn preferred_replica(
    zone: &str,
    leader: NodeId,
    voters: &[NodeId],
    zones: &BTreeMap<NodeId, String>,
    current: impl Fn(NodeId) -> bool,
) -> Option<NodeId> {
    let in_zone = |n: &NodeId| zones.get(n).is_some_and(|z| z == zone);
    if zone.is_empty() || in_zone(&leader) {
        return None;
    }
    voters.iter().copied().filter(|v| *v != leader && in_zone(v) && current(*v)).min()
}

/// Fills a buffer with bytes nobody can predict ([`lotse_rt::Rng::fill_secret`]).
pub(crate) type SecretSource = dyn Fn(&mut [u8]) + Send + Sync;

/// Requests in flight.
#[derive(Default)]
pub(crate) struct Clients {
    /// Same-epoch markers (ADR 0155) that reached a partition this node
    /// leads once more, after a copy was written: for tests.
    pub(crate) markers_again: u64,
    produces: Vec<PendingProduce>,
    inits: Vec<PendingInit>,
    fetches: Vec<PendingFetch>,
    markers: Vec<PendingMarkers>,
    /// `DeleteRecords` waiting for their log-start batches (ADR 0161).
    deletes: Vec<records::PendingDelete>,
    /// Coordinator records in flight, and the transactional ids they change.
    writes: Vec<coord::PendingWrite>,
    busy: std::collections::BTreeSet<coord::Busy>,
    /// Marker jobs running for this coordinator term, per transactional id.
    jobs: BTreeMap<String, (u64, Signal)>,
    /// When this leader first saw each transaction ongoing, for timeouts.
    ongoing_since: BTreeMap<String, Instant>,
    /// When the coordinator leader next looks for keys to forget.
    next_forget: Instant,
    /// Sum of the groups' commit indices when pending fetches were last
    /// tried: they are tried again only after a commit or at their deadline.
    commits_seen: u64,
    /// Queues this node leads and serves, per group.
    queues: BTreeMap<GroupId, queues::Serving>,
    /// The queue group of every subscription here.
    sub_groups: BTreeMap<u32, GroupId>,
    next_subscription: u32,
    /// Acks and delivery counts in flight.
    queue_writes: Vec<queues::QueueWrite>,
    /// Requeues that came before their leader adopted the checkouts of
    /// earlier terms: they wait for it (ADR 0111).
    early_nacks: Vec<(Arc<Outbox>, u32, lotse_proto::NackRequest)>,
    /// What queue leaders retire and forward, per group (ADR 0055).
    retiring: BTreeMap<GroupId, retire::Retiring>,
    /// What waits in each queue with a length limit this node leads (ADR
    /// 0118).
    lengths: BTreeMap<GroupId, length::Counting>,
    /// Dead letters for the node to forward through the protocol.
    forward_jobs: Vec<retire::ForwardJob>,
    /// Transactions this node asks the coordinator about (ADR 0057).
    verify: verify::Verifying,
    /// Conditional deletes waiting for their partitions (ADR 0063).
    emptiness: empty::Emptiness,
    /// Restart turns for the node to judge and claim (ADR 0127).
    turn_jobs: Vec<upgrade::TurnJob>,
    /// Publishes waiting for their writes (ADR 0079).
    publishing: publish::Publishing,
    /// The group coordinator's clocks.
    group_timers: groups::GroupTimers,
    /// Admin records in flight.
    admin_writes: Vec<admin::AdminWrite>,
    /// Counted for `DescribeMetrics`.
    stats: stats::Stats,
    /// Metered byte rates (ADR 0148).
    throttles: crate::throttle::Throttles,
    /// The audit group's leader: its own copy of the chain and the batches
    /// waiting to apply (ADR 0149).
    audit: audit::AuditLeader,
    /// Where denials go for the audit log (ADR 0149); set by the node.
    pub(crate) audit_sink: crate::audit::Sink,
    /// Who the request being handled comes from, as the audit log names
    /// them (ADR 0149); the changes it proposes are attributed to them.
    acting: crate::audit::Actor,
    /// The runtime's random source, for consumer ids (ADR 0109); set by
    /// the node.
    pub(crate) random: Option<Box<dyn Fn() -> u64 + Send + Sync>>,
    /// The runtime's source of secrets ([`lotse_rt::Rng::fill_secret`]),
    /// for the secret and id of a Kafka delegation token (ADR 0159); set by
    /// the node.
    pub(crate) secret: Option<Box<SecretSource>>,
    /// The node's budget of the SCRAM derivations a Kafka delegation token
    /// takes (ADR 0159), as PLAIN's bounds its sign-ins (ADR 0157).
    pub(crate) token_derivations: std::sync::Mutex<crate::auth::PlainBudget>,
    /// Each group's leader as the leaders report it (ADR 0151), for the
    /// groups Kafka's `Metadata` names and this node does not host; fed by
    /// the node.
    pub(crate) leaders: crate::leaders::Leaders,
    /// Admin writes forwarded to the metadata leader and not yet answered
    /// (ADR 0152).
    forwards: forward::Forwards,
    /// Kafka clients' requests for producer ids, which the node gets from
    /// the coordinator.
    producer_ids: kafka::ProducerIds,
    /// Kafka's fetch sessions on this node (KIP-227).
    fetch_sessions: kafka::SharedSessions,
    /// Kafka's classic groups while this node coordinates (ADR 0154).
    classic: kafka::classic::ClassicGroups,
    /// Kafka's share partitions this node leads (KIP-932).
    shares: kafka::share::SharePartitions,
    /// Writes to share groups' dead-letter topics for the node to make.
    letter_jobs: Vec<LetterJob>,
    /// Kafka's share sessions on this node (KIP-932).
    share_sessions: kafka::share_sessions::ShareSessions,
    /// Descriptions of share groups' offsets waiting for partitions' end offsets.
    share_descriptions: kafka::share_offsets::ShareDescriptions,
    /// Share fetches waiting for data, their wait or their partitions' loads.
    share_fetches: Vec<kafka::share_fetch::PendingShareFetch>,
    /// Share acknowledgements waiting for their partitions' loads or writes.
    share_acks: Vec<kafka::share_acks::PendingShareAck>,
    /// What this round's share fetches decoded to find holes compaction left.
    share_scan: kafka::share_fetch::GapDecode,
}

impl Clients {
    /// The bytes a bucket of the byte rates counted within its window.
    #[cfg(test)]
    pub(crate) fn counted(
        &self,
        tenant: &str,
        user: Option<&str>,
        dir: crate::throttle::Dir,
        view: &ClusterView<'_>,
    ) -> u64 {
        self.throttles.counted(crate::throttle::millis(view.now), tenant, user, dir)
    }

    /// A new consumer id: random, so a client cannot guess another's and
    /// resume in its place (ADR 0109); never 0, which means none.
    fn consumer_id(&mut self) -> u64 {
        loop {
            let id = match &self.random {
                Some(f) => f(),
                // Unit tests without a runtime: distinct is enough there.
                None => {
                    self.next_subscription = self.next_subscription.wrapping_add(1);
                    u64::from(self.next_subscription) | 1 << 63
                }
            };
            if id != 0 {
                return id;
            }
        }
    }

    /// Serves a request, or keeps it until it can be answered.
    pub(crate) async fn handle<R: Runtime, S: StateMachine>(
        &mut self,
        req: ClientRequest,
        view: &ClusterView<'_>,
        groups: &mut BTreeMap<GroupId, Replica<R, S>>,
    ) -> Result<(), Error> {
        let served = match req.dialect {
            Dialect::Kafka(_) => {
                // A tenant with an offsets stream sees it under Kafka's name (ADR 0169).
                match req.outbox.kafka_tenant().and_then(|t| view.access.kafka_names.get(&t)) {
                    Some(n) => {
                        let view = ClusterView { streams: &n.streams, access: &n.access, ..*view };
                        self.kafka(req, &view, groups).await
                    }
                    None => self.kafka(req, view, groups).await,
                }
            }
            Dialect::Native | Dialect::Translated { .. } => self.handle_one(req, view, groups).await,
        };
        // What the node proposes later, outside a request, is its own
        // (ADR 0149): a deferred change carries who asked with it.
        self.acting = crate::audit::node_actor(view.node.id);
        served
    }

    async fn handle_one<R: Runtime, S: StateMachine>(
        &mut self,
        req: ClientRequest,
        view: &ClusterView<'_>,
        groups: &mut BTreeMap<GroupId, Replica<R, S>>,
    ) -> Result<(), Error> {
        // A Kafka request arrives here translated ([`Clients::kafka`]).
        let ClientRequest { outbox, header, mut request, principal, mechanism, read_at_least, dialect } = req;
        // A Kafka produce with acks 0 or 1 leaves min.insync.replicas alone (ADR 0150); a KIP-848 member's
        // heartbeat carries what the native request has no room for (ADR 0154).
        // What only a node may ask for, it asks for in a translated request.
        let translated = matches!(dialect, Dialect::Translated { .. });
        let (acks_all, kafka_member, txn_version) = match dialect {
            Dialect::Translated { acks_all, member, txn_version } => (acks_all, member.map(|m| *m), txn_version),
            _ => (true, None, None),
        };
        let id = header.correlation_id;
        // A zone read names the index of its group the client saw; any
        // other request ignores the tag.
        let read_group = zone_read_group(&request, view);
        let index_of =
            |g: Option<GroupId>| g.and_then(|g| read_at_least.iter().filter(|e| e.group == g).map(|e| e.index).max());
        let at_least = index_of(read_group);
        // An `OffsetFetch` also names the metadata index: its access check
        // reads the metadata group (`Clients::offset_read`).
        let offsets_at_least = (at_least, index_of(view.admin.metadata));
        // A node that may not serve a zone read refuses it with
        // NOT_LEADER, so the client asks the leader. Its role bindings may
        // be older than what the client saw, so judging access by them
        // first could refuse with UNAUTHORIZED what the leader allows. The
        // handler judges the same state the same way and refuses, so
        // nothing is answered without the check.
        let behind = match (&request, read_group, at_least) {
            (Request::OffsetFetch(_), _, Some(_)) => Self::offset_read(view, groups, offsets_at_least).is_err(),
            (_, Some(g), Some(n)) if view.admin.metadata == Some(g) => {
                Self::read_replica(view, groups, g, Some(n)).is_err()
            }
            _ => false,
        };
        if !behind && let Err(why) = view.access.check(&principal, acl_host(&outbox.peer), &request) {
            outbox.push(id, &Response::Refused { code: ErrorCode::UNAUTHORIZED, message: why });
            self.record_denied(&principal, mechanism, view, &outbox.peer, &request, None);
            return Ok(());
        }
        self.acting = crate::audit::actor(&principal, mechanism, view.access);
        // From here on, ids are the coordinator's keys (ADR 0062).
        if let Err(why) = ids::scope(&mut request, view.access) {
            outbox.push(id, &Response::Refused { code: ErrorCode::INVALID_REQUEST, message: why });
            return Ok(());
        }
        // Answers from here on are given from this node's replicas and
        // name what they have applied.
        let stamp = outbox.clone();
        let _answering = stamp.answering(id, applied_at(groups, &answer_groups(&request, view)));
        match request {
            Request::ApiVersions => outbox.push(
                id,
                &Response::ApiVersions(ApiVersionsResponse {
                    versions: ApiKey::SUPPORTED.to_vec(),
                    features: vec!["streams".into(), "queues".into(), "groups".into()],
                }),
            ),
            Request::Metadata(m) => {
                outbox.push(id, &Response::Metadata(metadata(&m, view, groups, (&principal, acl_host(&outbox.peer)))))
            }
            Request::Produce(p) => self.produce(outbox, id, p, (&principal, acks_all, txn_version), view, groups),
            Request::FindCoordinator(f) => {
                outbox.push(id, &Response::FindCoordinator(find_coordinator(&f, view, groups)))
            }
            Request::InitProducer(req) => match req.txn_id.clone() {
                Some(txn_id) => self.init_transactional(outbox, id, req, txn_id, view, groups, None),
                None => self.init_producer(outbox, id, view, groups),
            },
            Request::AddPartitionsToTxn(req) => self.add_partitions(outbox, id, req, view, groups, false),
            Request::VerifyTxn(req) => self.verify_txn(outbox, id, req, view, groups),
            Request::ReadShareState(req) => self.read_share_state(outbox.clone(), id, &req, view, groups),
            Request::WriteShareState(req) => self.write_share_state(outbox, id, req, view, groups),
            Request::EndTxn(req) => self.end_txn(outbox, id, req, view, groups, None),
            Request::WriteTxnMarkers(req) => self.write_markers(outbox, id, req, view, groups),
            Request::Subscribe(req) => self.subscribe(outbox, id, req, &principal, view, groups),
            Request::Credit(req) => self.credit(&outbox, req),
            Request::Ack(req) => self.ack(outbox, id, req, view, groups),
            Request::Nack(req) => self.nack(outbox, id, req, view, groups),
            Request::Unsubscribe(req) => self.unsubscribe(outbox, id, req),
            Request::DeadLetter(req) => self.dead_letter(outbox, id, req, view, groups),
            Request::GroupHeartbeat(req) => {
                self.group_heartbeat(outbox, id, req, kafka_member, &principal, view, groups)
            }
            Request::Publish(req) => self.publish(outbox, id, req, &principal, view),
            Request::CommitOffsets(req) => self.commit_offsets(outbox, id, req, view, groups),
            Request::OffsetFetch(req) => self.offset_fetch(outbox, id, req, offsets_at_least, view, groups),
            Request::AddOffsetsToTxn(req) => self.add_offsets_to_txn(outbox, id, req, view, groups, false),
            Request::DeleteGroups(req) => self.delete_groups(outbox, id, req, view, groups),
            Request::DeleteOffsets(req) => self.delete_offsets(outbox, id, req, view, groups),
            Request::CreateStream(req) => self.create_stream(outbox, id, req, view, groups),
            Request::CreateQueue(req) => self.create_queue(outbox, id, req, view, groups),
            Request::DeclareExchange(req) => self.declare_exchange(outbox, id, req, view, groups),
            Request::Bind(req) => self.bind(outbox, id, req, false, view, groups),
            Request::Unbind(req) => self.bind(outbox, id, req, true, view, groups),
            Request::DeleteResource(req) => self.delete_resource(outbox, id, req, view, groups),
            Request::AlterConfigs(req) => self.alter_configs(outbox, id, req, view, groups),
            Request::DescribeConfigs(req) => self.describe_configs(outbox, id, req, at_least, view, groups),
            Request::DescribeMetrics(_) => self.describe_metrics(&outbox, id, view, groups, &principal),
            Request::AlterUser(req) => self.alter_user(outbox, id, req, view, groups),
            Request::DescribeUsers(req) => self.describe_users(outbox, id, req, at_least, view, groups),
            Request::CreateTenant(req) => self.create_tenant(outbox, id, req, view, groups),
            Request::DeleteTenant(req) => self.delete_tenant(outbox, id, req, view, groups),
            Request::DescribeTenants(_) => self.describe_tenants(&outbox, id, at_least, view, groups, &principal),
            Request::AlterRoleBindings(req) => self.alter_role_bindings(outbox, id, req, view, groups),
            Request::DescribeRoleBindings(_) => self.describe_role_bindings(&outbox, id, at_least, view, groups),
            Request::WhoAmI(_) => self.who_am_i(&outbox, id, view, &principal),
            Request::AddNode(req) => self.add_node(outbox, id, req, view, groups),
            Request::MoveLeader(req) => self.move_leader(outbox, id, (req, translated), view, groups),
            Request::ReassignPartition(req) => self.reassign_partition(outbox, id, (req, translated), view, groups),
            Request::RevokeSessions(req) => self.revoke_sessions(outbox, id, req, view, groups),
            Request::RevokeCertificate(req) => self.revoke_certificate(outbox, id, req, view, groups),
            Request::DescribeCertificates(_) => self.describe_certificates(outbox, id, at_least, view, groups),
            Request::DescribeSessions(_) => self.describe_sessions(&outbox, id, view, &principal),
            Request::RecordCertificates(req) => self.record_certificates(outbox, id, req, view, groups),
            Request::RequestCertificate(req) => self.request_certificate(outbox, id, req, &principal, view, groups),
            Request::DescribeCertificateRequests(_) => {
                self.describe_certificate_requests(outbox, id, &principal, at_least, view, groups)
            }
            Request::RecordCertificate(req) => self.record_certificate(outbox, id, req, view, groups),
            Request::RenewCertificate(req) => self.renew_certificate(outbox, id, req, &principal, view, groups),
            Request::CreatePartitions(req) => self.create_partitions(outbox, id, req, view, groups),
            Request::RemoveNode(req) => self.remove_node(outbox, id, req, view, groups),
            Request::DescribeNodes(req) => self.describe_nodes(&outbox, id, req, at_least, view, groups),
            Request::SettleVoters(req) => self.settle_voters(outbox, id, req, view, groups),
            Request::ReportDisk(req) => self.report_disk(outbox, id, req, &principal, view, groups),
            Request::Turn(req) => self.turn(outbox, id, req, &principal, view, groups),
            Request::ReportVersion(req) => self.report_version(outbox, id, req, &principal, view, groups),
            Request::AlterUpgrade(req) => self.alter_upgrade(outbox, id, req, view, groups),
            Request::DescribeUpgrade(_) => self.describe_upgrade(&outbox, id, at_least, view, groups),
            Request::CreateToken(req) => {
                self.create_token(outbox, id, req, (&principal, mechanism, translated), view, groups)
            }
            Request::DescribeTokens(req) => self.describe_tokens(&outbox, id, req, &principal, at_least, view, groups),
            Request::RevokeToken(req) => self.revoke_token(outbox, id, req, &principal, view, groups),
            Request::AlterQuota(req) => self.alter_quota(outbox, id, req, &principal, view, groups),
            Request::DescribeQuotas(req) => self.describe_quotas(&outbox, id, req, &principal, view, groups),
            Request::AlterRate(req) => self.alter_rate(outbox, id, req, &principal, view, groups),
            Request::AlterConnectionLimit(req) => {
                self.alter_connection_limit(outbox, id, req, &principal, view, groups)
            }
            Request::DescribeLimits(req) => self.describe_limits(&outbox, id, req, at_least, &principal, view, groups),
            Request::CreateAcls(req) => self.create_acls(outbox, id, req, view, groups),
            Request::DescribeAcls(req) => self.describe_acls(&outbox, id, req, at_least, view, groups),
            Request::DeleteAcls(req) => self.delete_acls(outbox, id, req, view, groups),
            Request::AlterGroupConfigs(req) => {
                self.alter_group_configs(outbox, id, req, (&principal, mechanism), view, groups)
            }
            Request::DescribeGroupConfigs(req) => self.describe_group_configs(&outbox, id, req, at_least, view, groups),
            Request::AppendAudit(req) => self.append_audit(outbox, id, req, &principal, view, groups),
            Request::DescribeAudit(req) => describe_audit(&outbox, id, &req, &principal, view, groups).await?,
            Request::Forward(req) => self.serve_forward(outbox, id, req, (&principal, mechanism), view, groups).await?,
            // Answered by the connection's own task, never forwarded.
            Request::SaslHandshake(_) | Request::SaslAuthenticate(_) => {}
            Request::ListOffsets(req) => self.list_offsets(outbox, id, req, view, groups).await?,
            Request::CheckEmpty(req) => self.check_empty(&outbox, id, req, view, groups).await?,
            Request::DeleteRecords(req) => self.delete_records(outbox, id, req, view, groups),
            Request::PurgeQueue(req) => self.queue_action(outbox, id, req, actions::Kind::Purge, view, groups).await?,
            Request::Requeue(req) => self.queue_action(outbox, id, req, actions::Kind::Requeue, view, groups).await?,
            Request::Fetch(f) => {
                let deadline = view.now + Duration::from_millis(u64::from(f.max_wait_ms));
                let pending =
                    PendingFetch { outbox, correlation_id: id, deadline, request: f, principal: principal.clone() };
                if let Some(p) = try_fetch(pending, view, groups, false, &mut self.stats, &mut self.throttles).await? {
                    self.fetches.push(p);
                }
            }
        }
        Ok(())
    }

    /// Records in the audit log (ADR 0149) that the roles of `principal`
    /// did not allow `request`, from the client at `peer`.
    fn record_denied(
        &mut self,
        principal: &Principal,
        mechanism: u8,
        view: &ClusterView<'_>,
        peer: &str,
        request: &Request,
        tenant: Option<&str>,
    ) {
        let mut e = crate::audit::node_event(
            crate::audit::Kind::Denied,
            crate::audit::actor(principal, mechanism, view.access),
            view.unix_ms,
            peer,
        );
        let host = acl_host(peer);
        e.action = request_name(request);
        (e.resource, e.tenant) = request_resource(request, view.access);
        // A refusal by a Kafka ACL names the ACL (ADR 0156).
        if let Some(acl) = view.access.refusing_acl(principal, host, request) {
            e.before = crate::audit::changes::acl_json(&acl);
        }
        // A native `DeleteGroups` is refused as a whole: it names the first group refused.
        if let Request::DeleteGroups(r) = request
            && let Some(refused) =
                r.group_ids.iter().find(|g| view.access.delete_group_id(principal, host, &r.tenant, g).is_err())
        {
            e.resource = refused.clone();
        }
        // `AddPartitionsToTxn` is refused for its transactional id or a resource: it names the one refused.
        if let Request::AddPartitionsToTxn(r) = request {
            let probe = |resources| {
                Request::AddPartitionsToTxn(lotse_proto::AddPartitionsToTxnRequest { resources, ..r.clone() })
            };
            if view.access.check(principal, host, &probe(Vec::new())).is_err() {
                (e.resource, e.tenant) = (r.txn_id.clone(), r.tenant.clone());
            } else if let Some(one) = r
                .resources
                .iter()
                .map(|x| probe(vec![x.clone()]))
                .find(|p| view.access.check(principal, host, p).is_err())
            {
                (e.resource, e.tenant) = request_resource(&one, view.access);
            }
        }
        // `AddOffsetsToTxn` is refused for its transactional id, its group or a resource: it names the one refused.
        if let Request::AddOffsetsToTxn(r) = request {
            let txn = Request::EndTxn(lotse_proto::EndTxnRequest {
                tenant: r.tenant.clone(),
                txn_id: r.txn_id.clone(),
                producer_id: 0,
                producer_epoch: 0,
                commit: false,
            });
            let probe =
                |resources| Request::AddOffsetsToTxn(lotse_proto::AddOffsetsToTxnRequest { resources, ..r.clone() });
            if view.access.check(principal, host, &txn).is_err() {
                (e.resource, e.tenant) = (r.txn_id.clone(), r.tenant.clone());
            } else if view.access.check_group_id(principal, host, &r.tenant, &r.group_id).is_err() {
                (e.resource, e.tenant) = (r.group_id.clone(), r.tenant.clone());
            } else if let Some(one) = r
                .resources
                .iter()
                .map(|x| probe(vec![x.clone()]))
                .find(|p| view.access.check(principal, host, p).is_err())
            {
                (e.resource, e.tenant) = request_resource(&one, view.access);
            }
        }
        // A Kafka listener acts in one tenant, which a request that names none (a coordinator key) is in.
        if e.tenant.is_empty()
            && let Some(tenant) = tenant
        {
            e.tenant = tenant.to_string();
        }
        e.outcome = Some(ErrorCode::UNAUTHORIZED);
        self.audit_sink.record(e);
    }

    fn produce<R: Runtime, S: StateMachine>(
        &mut self,
        outbox: Arc<Outbox>,
        correlation_id: u32,
        req: ProduceRequest,
        (principal, acks_all, txn_version): (&Principal, bool, Option<i16>),
        view: &ClusterView<'_>,
        groups: &mut BTreeMap<GroupId, Replica<R, S>>,
    ) {
        let mut response = ProduceResponse { throttle_ms: 0, resources: Vec::new() };
        let cluster_version = cluster_version(view, groups);
        // A Kafka client of transaction version 2 adds no partitions itself: the leader asks the coordinator to add
        // them, a question nodes of the previous release do not know, so only while 0.5 is in force (ADR 0155).
        // While this node cannot tell whether 0.5 is in force (ADR 0164), such a batch that opens a transaction here
        // waits for a round in which it can: the client is told `NOT_LEADER` and sends it again.
        let tv2 = txn_version.is_some_and(|v| v >= 12);
        let version = view.version(groups, crate::version::KAFKA_SINCE);
        let adds = tv2 && version.in_force();
        // The batches this leader takes, per tenant, for the byte rates
        // (ADR 0148).
        let mut charges: Vec<(String, u64)> = Vec::new();
        let mut waiting = Vec::new();
        let mut held = Vec::new();
        for (ri, res) in req.resources.into_iter().enumerate() {
            let mut partitions = Vec::new();
            let max_len = batch_limits(view, groups, res.resource_id);
            // Only `acks=all` asks for min.insync.replicas (ADR 0150).
            let min_insync = if acks_all { min_insync(view, groups, res.resource_id) } else { 1 };
            for (pi, p) in res.partitions.into_iter().enumerate() {
                let mut out = ProducePartitionResponse {
                    partition: p.partition,
                    error: ErrorCode::NONE,
                    base_offset: 0,
                    append_ts: -1,
                    error_msg: None,
                    leader_hint: None,
                };
                let group = view.group_of(res.resource_id, p.partition);
                match group.and_then(|g| groups.get_mut(&g).map(|r| (g, r))) {
                    None => out.error = view.absent(res.resource_id, group),
                    Some(_) if req.txn_id.is_some() != transactional(&p.batch) => {
                        out.error = ErrorCode::INVALID_TXN_STATE;
                        out.error_msg = Some("transactional batches go with a transactional id, and only they".into());
                    }
                    Some((g, replica)) => {
                        let batch = stamped_for_queue(&p.batch, g, view);
                        match (req.txn_id.as_ref(), replica.opens_txn(&batch)) {
                            (Some(_), Some(_)) if tv2 && version == Version::Unknown => {
                                out.error = ErrorCode::NOT_LEADER;
                                out.error_msg = Some(VERSION_UNKNOWN.into());
                            }
                            // The producer's first batch of a transaction
                            // here: only if the coordinator knows of it
                            // (ADR 0057).
                            (Some(txn_id), Some((producer_id, epoch))) => {
                                let key = verify::Key { group: g, producer_id, epoch };
                                self.verify.ask(
                                    key,
                                    VerifyTxnRequest {
                                        // The coordinator scopes it again.
                                        tenant: ids::split(txn_id).0.to_string(),
                                        txn_id: ids::split(txn_id).1.to_string(),
                                        producer_id,
                                        producer_epoch: epoch,
                                        resource_id: res.resource_id,
                                        partition: p.partition,
                                        add: adds,
                                    },
                                );
                                let bytes = p.batch.len() as u64;
                                charges.extend(view.tenant_of(res.resource_id).map(|t| (t, bytes)));
                                held.push(verify::Held { resource: ri, partition: pi, key, batch, bytes });
                            }
                            _ => {
                                let bytes = p.batch.len() as u64;
                                charges.extend(view.tenant_of(res.resource_id).map(|t| (t, bytes)));
                                let qc = view.queues.iter().find(|q| q.group == g);
                                let gate = qc.and_then(|qc| self.gate(qc, replica));
                                let at = (ri, pi);
                                let limits = (cluster_version, max_len, min_insync);
                                let admission = Admission::of(view, g, replica, gate.as_ref(), limits);
                                let (w, end) = propose_one(replica, g, batch, bytes, &mut out, at, admission);
                                waiting.extend(w);
                                self.took_batch(g, end, &p.batch);
                            }
                        }
                    }
                }
                partitions.push(out);
            }
            response.resources.push(ProduceResourceResponse { resource_id: res.resource_id, partitions });
        }
        let now_ms = crate::throttle::millis(view.now);
        response.throttle_ms =
            self.throttles.charge(now_ms, view.node.limits, principal, &charges, crate::throttle::Dir::In);
        outbox.pause(crate::throttle::Dir::In, view.now, response.throttle_ms);
        let deadline = view.now + Duration::from_millis(u64::from(req.timeout_ms));
        let pending = PendingProduce { outbox, correlation_id, arrived: view.now, deadline, response, waiting, held };
        if let Some(p) = settle(pending, view, groups, &mut self.stats) {
            self.produces.push(p);
        }
    }

    fn init_producer<R: Runtime, S: StateMachine>(
        &mut self,
        outbox: Arc<Outbox>,
        correlation_id: u32,
        view: &ClusterView<'_>,
        groups: &mut BTreeMap<GroupId, Replica<R, S>>,
    ) {
        let fail = |error, leader_hint| {
            Response::InitProducer(InitProducerResponse { error, producer_id: 0, producer_epoch: 0, leader_hint })
        };
        let Some((group, replica)) = view.coordinator.and_then(|g| groups.get_mut(&g).map(|r| (g, r))) else {
            return outbox.push(correlation_id, &fail(ErrorCode::COORDINATOR_NOT_AVAILABLE, None));
        };
        let batch =
            lotse_record::internal_control_batch(lotse_record::InternalControl::ProducerId, &[]).expect("one record");
        if replica.raft_ref().role() != Role::Leader {
            return outbox.push(correlation_id, &fail(ErrorCode::NOT_LEADER, hint(replica.raft_ref())));
        }
        match replica.propose_internal(batch) {
            Ok(Proposed { last, term: Some(term), .. }) => {
                let deadline = view.now + INIT_TIMEOUT;
                self.inits.push(PendingInit { outbox, correlation_id, deadline, group, last, term });
            }
            Ok(_) => unreachable!("an allocation is not idempotent, so never a duplicate"),
            Err(ProposeError::NotLeader(_)) => {
                outbox.push(correlation_id, &fail(ErrorCode::NOT_LEADER, hint(replica.raft_ref())))
            }
            Err(_) => outbox.push(correlation_id, &fail(ErrorCode::COORDINATOR_NOT_AVAILABLE, None)),
        }
    }

    fn write_markers<R: Runtime, S: StateMachine>(
        &mut self,
        outbox: Arc<Outbox>,
        correlation_id: u32,
        req: WriteTxnMarkersRequest,
        view: &ClusterView<'_>,
        groups: &mut BTreeMap<GroupId, Replica<R, S>>,
    ) {
        let mut response = WriteTxnMarkersResponse { markers: Vec::new() };
        let mut waiting = Vec::new();
        for (mi, m) in req.markers.iter().enumerate() {
            let mut resources = Vec::new();
            for (ri, r) in m.resources.iter().enumerate() {
                let mut partitions = Vec::new();
                for (pi, p) in r.partitions.iter().enumerate() {
                    let group = view.group_of(r.resource_id, *p);
                    let error = match group.and_then(|g| groups.get_mut(&g).map(|x| (g, x))) {
                        None => view.absent(r.resource_id, group),
                        Some((g, replica)) => {
                            match replica.propose_marker(
                                m.producer_id,
                                m.producer_epoch,
                                m.commit,
                                m.coordinator_epoch,
                                m.decision,
                            ) {
                                Ok(MarkerOutcome::Proposed { last, term }) => {
                                    waiting.push((mi, ri, pi, g, last, term));
                                    ErrorCode::NONE
                                }
                                Ok(MarkerOutcome::Covered { last, term }) => {
                                    self.markers_again += u64::from(m.decision.is_some());
                                    waiting.push((mi, ri, pi, g, last, term));
                                    ErrorCode::NONE
                                }
                                Ok(MarkerOutcome::Done) => {
                                    self.markers_again += u64::from(m.decision.is_some());
                                    ErrorCode::NONE
                                }
                                Ok(MarkerOutcome::StaleCoordinator) => ErrorCode::COORDINATOR_FENCED,
                                Err(ProposeError::NotLeader(_)) => ErrorCode::NOT_LEADER,
                                Err(_) => ErrorCode::CORRUPT_BATCH,
                            }
                        }
                    };
                    partitions.push(TxnPartitionResult { partition: *p, error });
                }
                resources.push(TxnResourceResult { resource_id: r.resource_id, partitions });
            }
            response.markers.push(MarkerResult { producer_id: m.producer_id, resources });
        }
        let deadline = view.now + MARKER_TIMEOUT;
        let pending = PendingMarkers { outbox, correlation_id, deadline, response, waiting };
        if let Some(p) = settle_markers(pending, view.now, groups) {
            self.markers.push(p);
        }
    }

    /// Answers whatever the last round decided, and requests that ran out
    /// of time; returns marker jobs for the node to start.
    pub(crate) async fn after_round<R: Runtime, S: StateMachine>(
        &mut self,
        view: &ClusterView<'_>,
        groups: &mut BTreeMap<GroupId, Replica<R, S>>,
    ) -> Result<Vec<MarkerJob>, Error> {
        let produces = std::mem::take(&mut self.produces);
        self.produces = produces.into_iter().filter_map(|p| settle(p, view, groups, &mut self.stats)).collect();
        let inits = std::mem::take(&mut self.inits);
        self.inits = inits.into_iter().filter_map(|p| settle_init(p, view.now, groups)).collect();
        let markers = std::mem::take(&mut self.markers);
        self.markers = markers.into_iter().filter_map(|p| settle_markers(p, view.now, groups)).collect();
        self.settle_deletes(view, groups);
        let jobs = self.coordinate(view, groups);
        self.expire_members(view, groups);
        self.classic_round(view, groups);
        self.settle_admin(view, groups);
        self.settle_audit(view, groups);
        self.settle_queue_writes(view.now, groups);
        self.serve_queues(view, groups).await?;
        self.replay_nacks(view, groups);
        // A closed connection's share sessions end first, so what their members held is written with the round.
        self.end_closed_share_sessions(view);
        self.shares.round(view, groups);
        self.dead_letters(view, groups).await?;

        // Commits bring new data, applying moves the last stable offset.
        let commits: u64 = groups.values().map(|g| g.raft_ref().commit() + g.applied()).sum();
        let committed = std::mem::replace(&mut self.commits_seen, commits) != commits;
        let fetches = std::mem::take(&mut self.fetches);
        for f in fetches {
            if committed || view.now >= f.deadline {
                let final_try = view.now >= f.deadline;
                if let Some(f) = try_fetch(f, view, groups, final_try, &mut self.stats, &mut self.throttles).await? {
                    self.fetches.push(f);
                }
            } else {
                self.fetches.push(f);
            }
        }
        // Acknowledgements whose writes ended. What is left over belonged to requests whose connections closed.
        let mut decided = self.shares.take_acks().into_iter().collect();
        self.settle_share_acks(&mut decided, view, groups);
        self.retry_share_fetches(committed, &mut decided, view, groups).await?;
        Ok(jobs)
    }
}

/// How long a partition leader waits for a marker to commit.
const MARKER_TIMEOUT: Duration = Duration::from_secs(5);

/// A `WriteTxnMarkers` waiting for its markers to commit.
struct PendingMarkers {
    outbox: Arc<Outbox>,
    correlation_id: u32,
    deadline: Instant,
    response: WriteTxnMarkersResponse,
    /// `(marker, resource, partition, group, last, term)`.
    waiting: Vec<(usize, usize, usize, GroupId, u64, u64)>,
}

fn settle_markers<R: Runtime, S: StateMachine>(
    mut p: PendingMarkers,
    now: Instant,
    groups: &BTreeMap<GroupId, Replica<R, S>>,
) -> Option<PendingMarkers> {
    let timed_out = now >= p.deadline;
    p.waiting.retain(|&(mi, ri, pi, g, last, term)| {
        let Some(replica) = groups.get(&g) else {
            p.response.markers[mi].resources[ri].partitions[pi].error = ErrorCode::UNKNOWN_RESOURCE;
            return false;
        };
        let error = match outcome(replica.raft_ref(), last, term) {
            Some(code) => code,
            None if timed_out => ErrorCode::REQUEST_TIMED_OUT,
            None => return true,
        };
        p.response.markers[mi].resources[ri].partitions[pi].error = error;
        false
    });
    if p.waiting.is_empty() {
        p.outbox.push(p.correlation_id, &Response::WriteTxnMarkers(p.response));
        return None;
    }
    Some(p)
}

/// The fate of the entry proposed at `last` in `term`, once this node knows
/// it: `NONE` (written), `NOT_LEADER` (replaced, not written), or
/// `REQUEST_TIMED_OUT` (unknown: compacted). `None` while undecided here.
/// The batch as the leader of a queue appends it: its timestamps moved to
/// the leader's clock, so that a message's age (ADR 0055) and its delay (ADR
/// 0077) do not depend on its producer's clock. Stream batches are as they
/// came.
fn stamped_for_queue(batch: &Bytes, group: GroupId, view: &ClusterView<'_>) -> Bytes {
    if !view.queues.iter().any(|q| q.group == group) {
        return batch.clone();
    }
    let mut copy = bytes::BytesMut::from(&batch[..]);
    match lotse_record::set_base_timestamp(&mut copy, view.unix_ms as i64) {
        Ok(()) => copy.freeze(),
        Err(_) => batch.clone(), // refused by the replica as malformed
    }
}

fn outcome(raft: &RaftGroup, last: u64, term: u64) -> Option<ErrorCode> {
    if raft.commit() < last {
        return None;
    }
    Some(match raft.log().term_at(last) {
        Some(t) if t == term => ErrorCode::NONE,
        Some(_) => ErrorCode::NOT_LEADER,
        None => ErrorCode::REQUEST_TIMED_OUT,
    })
}

/// The cluster version in force as this node applied the metadata group
/// (ADR 0127); `None` before every node reported, or on a node without it.
pub(crate) fn cluster_version<R: Runtime, S: StateMachine>(
    view: &ClusterView<'_>,
    groups: &BTreeMap<GroupId, Replica<R, S>>,
) -> Option<u32> {
    view.admin.metadata.and_then(|g| groups.get(&g)).and_then(|r| r.metadata().cluster_version)
}

/// The longest batch, header included, a leader takes for `resource_id`
/// now, as this node's metadata state has it (ADR 0150):
/// [`crate::kafka_configs::batch_limit`].
pub(crate) fn batch_limit<R: Runtime, S: StateMachine>(
    view: &ClusterView<'_>,
    groups: &BTreeMap<GroupId, Replica<R, S>>,
    resource_id: u64,
) -> usize {
    let state = view.admin.metadata.and_then(|g| groups.get(&g)).map(|r| r.metadata());
    crate::kafka_configs::batch_limit(state, view.admin.max_batch_bytes, resource_id)
}

/// [`batch_limit`] now, and as it is once cluster version 0.5 is in force:
/// the two differ only before, and a leader whose metadata view may be
/// behind refuses a batch between them retriably (ADR 0164).
fn batch_limits<R: Runtime, S: StateMachine>(
    view: &ClusterView<'_>,
    groups: &BTreeMap<GroupId, Replica<R, S>>,
    resource_id: u64,
) -> (usize, usize) {
    let state = view.admin.metadata.and_then(|g| groups.get(&g)).map(|r| r.metadata());
    let configured = view.admin.max_batch_bytes;
    let at_0_5 = Some(crate::version::KAFKA_SINCE);
    (
        crate::kafka_configs::batch_limit(state, configured, resource_id),
        crate::kafka_configs::batch_limit_at(state, configured, resource_id, at_0_5),
    )
}

/// The voters a leader needs in sync for new data to `resource_id`, as
/// this node's metadata state has it (ADR 0150):
/// [`crate::kafka_configs::min_insync`].
pub(crate) fn min_insync<R: Runtime, S: StateMachine>(
    view: &ClusterView<'_>,
    groups: &BTreeMap<GroupId, Replica<R, S>>,
    resource_id: u64,
) -> usize {
    let state = view.admin.metadata.and_then(|g| groups.get(&g)).map(|r| r.metadata());
    crate::kafka_configs::min_insync(state, resource_id)
}

/// Whether a produced batch is marked transactional (an unparsable batch is
/// refused later anyway).
fn transactional(batch: &Bytes) -> bool {
    Batch::parse(batch).is_ok_and(|(b, _)| b.attributes().transactional)
}

/// Decides what can be decided; answers and returns `None` once nothing is
/// left to wait for.
fn settle<R: Runtime, S: StateMachine>(
    mut p: PendingProduce,
    view: &ClusterView<'_>,
    groups: &BTreeMap<GroupId, Replica<R, S>>,
    stats: &mut stats::Stats,
) -> Option<PendingProduce> {
    let now = view.now;
    let timed_out = now >= p.deadline;
    p.waiting.retain(|w| {
        let resource_id = p.response.resources[w.resource].resource_id;
        let out = &mut p.response.resources[w.resource].partitions[w.partition];
        let Some(replica) = groups.get(&w.group) else {
            if view.deleted.contains(&resource_id) {
                out.error = ErrorCode::UNKNOWN_RESOURCE;
                out.error_msg = Some(GONE.into());
            } else {
                // Moved to other nodes while the batch waited (ADR 0048):
                // it may have committed there.
                out.error = ErrorCode::REQUEST_TIMED_OUT;
                out.error_msg = Some(MOVED.into());
            }
            return false;
        };
        let raft = replica.raft_ref();
        if raft.commit() >= w.last {
            // Committed here, so final: the entry at `last` is ours exactly
            // if it carries the term we proposed in.
            match raft.log().term_at(w.last) {
                // Committed, so on a majority of the voters; a
                // `min.insync.replicas` above that waits until as many hold it
                // (ADR 0150), else NOT_ENOUGH_REPLICAS_AFTER_APPEND at the
                // deadline, or at once from a node no longer leading, which
                // cannot count. Written either way.
                Some(t) if t == w.term => {
                    match copies_wait(w.copies, majority(raft), || replica.copies(w.last), timed_out) {
                        CopiesWait::Answer => stats.produced(w.group, w.bytes, w.records, now - p.arrived),
                        CopiesWait::Wait => return true,
                        CopiesWait::TooFew => {
                            out.error = ErrorCode::NOT_ENOUGH_REPLICAS_AFTER_APPEND;
                            out.error_msg = Some(format!(
                                "written and committed, but fewer than the {} voters min.insync.replicas asks for hold \
                             it; sending it again is answered once they do",
                                w.copies
                            ));
                        }
                    }
                }
                Some(_) => {
                    out.error = ErrorCode::NOT_LEADER;
                    out.error_msg = Some("leadership changed before the batch was committed".into());
                    out.leader_hint = hint(raft);
                }
                None => {
                    out.error = ErrorCode::REQUEST_TIMED_OUT;
                    out.error_msg = Some("outcome unknown: the log was compacted".into());
                }
            }
            return false;
        }
        if timed_out {
            out.error = ErrorCode::REQUEST_TIMED_OUT;
            out.error_msg = Some("no quorum confirmation in time; the batch may or may not be written".into());
            return false;
        }
        true
    });
    if timed_out {
        for h in p.held.drain(..) {
            let out = &mut p.response.resources[h.resource].partitions[h.partition];
            out.error = ErrorCode::REQUEST_TIMED_OUT;
            out.error_msg = Some("not written: the transaction coordinator did not answer in time".into());
        }
    }
    if p.waiting.is_empty() && p.held.is_empty() {
        p.outbox.push(p.correlation_id, &Response::Produce(p.response));
        return None;
    }
    Some(p)
}

/// What a committed produce under `min.insync.replicas` still waits for
/// (ADR 0150).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum CopiesWait {
    /// Enough voters hold it: answer with its offset.
    Answer,
    /// Fewer hold it, and there is time left: keep waiting.
    Wait,
    /// Fewer hold it and time is up, or they can no longer be counted:
    /// NOT_ENOUGH_REPLICAS_AFTER_APPEND, the batch written.
    TooFew,
}

/// Whether a batch committed in the term it was proposed in may be answered,
/// when `needed` voters must hold it, a majority of the voters is
/// `majority`, `held` counts those that hold it (`None` on a node no longer
/// leading) and the produce has `timed_out`.
fn copies_wait(needed: usize, majority: usize, held: impl FnOnce() -> Option<usize>, timed_out: bool) -> CopiesWait {
    // Commit puts a batch on a majority of the voters: up to that many, it
    // proves the copies, whoever answers, even a node deposed since.
    if needed <= majority {
        return CopiesWait::Answer;
    }
    match held() {
        Some(n) if n >= needed => CopiesWait::Answer,
        Some(_) if !timed_out => CopiesWait::Wait,
        _ => CopiesWait::TooFew,
    }
}

/// A majority of the voters of `raft`'s incoming configuration: how many
/// hold any committed entry.
fn majority(raft: &lotse_raft::RaftGroup) -> usize {
    raft.membership().voters.len() / 2 + 1
}

/// What a batch new to a partition must pass before it is written.
struct Admission<'a> {
    /// Why the group takes no new data now: a voter low on disk (ADR 0122).
    full: Option<String>,
    /// Why its resource takes no new data now: a full storage limit
    /// (ADR 0147).
    quota: Option<String>,
    /// A queue's length limit (ADR 0118).
    gate: Option<&'a length::Gate>,
    /// The cluster version in force, as this node applied it: a codec newer
    /// than it is not written (ADR 0127).
    cluster_version: Option<u32>,
    /// Whether this node's metadata state may be behind (ADR 0145): then a
    /// version it does not have in force may well be, and what that version
    /// would take is refused with `NOT_LEADER`, which the client retries
    /// (ADR 0164).
    behind: bool,
    /// The longest batch the resource takes, header included (ADR 0150):
    /// [`batch_limit`]; and the longest once cluster version 0.5 is in
    /// force ([`batch_limits`]).
    max_len: usize,
    max_len_at_0_5: usize,
    /// The voters in sync now ([`Replica::in_sync`]) and how many the
    /// resource asks for ([`min_insync`], ADR 0150); `None` at the default
    /// of 1, which the leader alone meets, so nothing is counted.
    in_sync: Option<(usize, usize)>,
    /// How many voters must hold a batch before it is answered: the
    /// resource's `min.insync.replicas`.
    copies: usize,
}

impl<'a> Admission<'a> {
    /// What a new batch to `replica`, group `g`, must pass, with `gate` for
    /// a queue's length limit, in a cluster at `cluster_version`, at most
    /// `max_len` bytes long ([`batch_limits`]), while `min_insync` voters are
    /// in sync ([`min_insync`]).
    fn of<R: Runtime, S: StateMachine>(
        view: &ClusterView<'_>,
        g: GroupId,
        replica: &Replica<R, S>,
        gate: Option<&'a length::Gate>,
        (cluster_version, (max_len, max_len_at_0_5), min_insync): (Option<u32>, (usize, usize), usize),
    ) -> Self {
        let quota = view.quota_full(g);
        let full = view.storage_full(replica.raft_ref().membership());
        let in_sync = (min_insync > 1).then(|| (replica.in_sync(view.current_voters.get(&g)), min_insync));
        let behind = view.metadata_behind;
        Admission { full, quota, gate, cluster_version, behind, max_len, max_len_at_0_5, in_sync, copies: min_insync }
    }

    /// Cluster version `since` as this leader's metadata view has it ([`Version`]).
    fn version(&self, since: u32) -> Version {
        Version::at(self.cluster_version, self.behind, since)
    }

    /// The refusal of a batch `len` bytes long, longer than `limit`: for
    /// good, unless cluster version 0.5 would take it and this leader cannot
    /// tell whether 0.5 is in force, which is asked again (ADR 0164).
    fn too_long(&self, len: usize, limit: usize) -> ProposeError {
        if len <= self.max_len_at_0_5 && self.version(crate::version::KAFKA_SINCE) == Version::Unknown {
            return ProposeError::NotLeader(lotse_raft::NotLeader { leader: None });
        }
        ProposeError::TooLarge { len, limit }
    }

    /// A refusal of the replica's own: its batch limit comes from the same
    /// view as [`Admission::max_len`] and is 1 MiB until that view has 0.5
    /// in force, so its refusal of a longer batch is answered as the
    /// admission's (ADR 0164).
    fn replica_refusal(&self, e: ProposeError) -> ProposeError {
        match e {
            ProposeError::TooLarge { len, limit } => self.too_long(len, limit),
            e => e,
        }
    }

    fn check(&self, b: &Batch) -> Result<(), ProposeError> {
        // A refusal for a cluster version this leader cannot tell is in force:
        // asked again, never refused for good (ADR 0164).
        let unknown = || ProposeError::NotLeader(lotse_raft::NotLeader { leader: None });
        // A stream's `max.message.bytes` and the cluster's limit (ADR 0150);
        // the replica refuses past the cluster's limit on its own too, before
        // this is asked ([`Admission::replica_refusal`]).
        if b.len() > self.max_len {
            return Err(self.too_long(b.len(), self.max_len));
        }
        // gzip and snappy from cluster version 0.5 (ADR 0150): a node of the
        // release before could not read them.
        let need = b.attributes().compression.needs_cluster_version();
        if need > 0 {
            match self.version(need) {
                Version::InForce => {}
                Version::Unknown => return Err(unknown()),
                Version::NotYet => {
                    return Err(ProposeError::Invalid(lotse_record::Error::Malformed(
                        "gzip and snappy batches are taken from cluster version 0.5 on",
                    )));
                }
            }
        }
        // `min.insync.replicas` (ADR 0150): asked only here, of a batch new
        // to the leader, so a retry of one it took is never refused.
        if let Some((in_sync, min)) = self.in_sync {
            crate::replica::enough_in_sync(in_sync, min)?;
        }
        if let Some(why) = &self.full {
            return Err(ProposeError::StorageFull(why.clone()));
        }
        if let Some(why) = &self.quota {
            return Err(ProposeError::QuotaExceeded(why.clone()));
        }
        self.gate.map_or(Ok(()), |gate| gate.check(length::amount_of(b))).map_err(ProposeError::QueueFull)
    }
}

/// Proposes one partition's batch and fills in its answer: a [`Waiting`]
/// for a batch whose commit decides, `None` for one answered now. A batch
/// new here passes its [`Admission`]: disk space (ADR 0122) and a queue's
/// length limit (ADR 0118); the second value is where a batch new here
/// ends, for the queue's count.
fn propose_one<R: Runtime, S: StateMachine>(
    replica: &mut Replica<R, S>,
    g: GroupId,
    batch: Bytes,
    bytes: u64,
    out: &mut ProducePartitionResponse,
    (ri, pi): (usize, usize),
    admission: Admission<'_>,
) -> (Option<Waiting>, Option<u64>) {
    let parsed = Batch::parse(&batch).ok().map(|(b, _)| b);
    let records = parsed.as_ref().map_or(0, |b| b.record_count() as u64);
    let copies = admission.copies;
    match replica.propose_admitted(batch, |b| admission.check(b)).map_err(|e| admission.replica_refusal(e)) {
        Ok(Proposed { first, last, term, duplicate }) => {
            out.base_offset = first - 1;
            // A duplicate of an applied batch is written; anything else (new,
            // or the original still in flight) is answered once its entry's
            // commit decides. Under `min.insync.replicas` above 1 a written
            // duplicate also waits until that many voters hold it (ADR 0150),
            // so a retry after NOT_ENOUGH_REPLICAS_AFTER_APPEND promises what
            // the first answer would have.
            let term = term.or_else(|| (copies > 1).then(|| replica.raft_ref().log().term_at(last)).flatten());
            let waiting =
                term.map(|term| Waiting { resource: ri, partition: pi, group: g, last, term, bytes, records, copies });
            // Index = offset + 1: the last entry's index is where the batch
            // ends.
            return (waiting, (!duplicate).then_some(last));
        }
        Err(ProposeError::NotLeader(_)) => {
            out.error = ErrorCode::NOT_LEADER;
            out.leader_hint = hint(replica.raft_ref());
        }
        Err(e @ ProposeError::OutOfOrderSequence { .. }) => {
            out.error = ErrorCode::OUT_OF_ORDER_SEQUENCE;
            out.error_msg = Some(e.to_string());
        }
        Err(e @ ProposeError::ProducerFenced { .. }) => {
            out.error = ErrorCode::PRODUCER_FENCED;
            out.error_msg = Some(e.to_string());
        }
        Err(e @ ProposeError::InvalidTxnState(_)) => {
            out.error = ErrorCode::INVALID_TXN_STATE;
            out.error_msg = Some(e.to_string());
        }
        Err(e @ ProposeError::ProducerLimit(_)) => {
            out.error = ErrorCode::PRODUCER_LIMIT;
            out.error_msg = Some(e.to_string());
        }
        Err(ProposeError::QueueFull(why)) => {
            out.error = ErrorCode::QUEUE_FULL;
            out.error_msg = Some(why);
        }
        Err(ProposeError::StorageFull(why)) => {
            out.error = ErrorCode::STORAGE_FULL;
            out.error_msg = Some(why);
        }
        Err(ProposeError::QuotaExceeded(why)) => {
            out.error = ErrorCode::QUOTA_EXCEEDED;
            out.error_msg = Some(why);
        }
        Err(e @ ProposeError::NotEnoughReplicas { .. }) => {
            out.error = ErrorCode::NOT_ENOUGH_REPLICAS;
            out.error_msg = Some(e.to_string());
        }
        Err(ProposeError::TooLarge { len, limit }) => {
            out.error = ErrorCode::MESSAGE_TOO_LARGE;
            out.error_msg = Some(format!(
                "the batch is {len} bytes, longer than the {limit} taken here (a stream's max.message.bytes plus \
                 4, within the cluster's batch limit); nothing was written"
            ));
        }
        Err(e) => {
            out.error = ErrorCode::CORRUPT_BATCH;
            out.error_msg = Some(e.to_string());
        }
    }
    (None, None)
}

/// Answers an `InitProducer` once its allocation entry is committed here.
fn settle_init<R: Runtime, S: StateMachine>(
    p: PendingInit,
    now: Instant,
    groups: &BTreeMap<GroupId, Replica<R, S>>,
) -> Option<PendingInit> {
    let raft = groups[&p.group].raft_ref();
    let (error, producer_id, leader_hint) = if raft.commit() >= p.last {
        match raft.log().term_at(p.last) {
            // The id is the index of the committed allocation: unique.
            Some(t) if t == p.term => (ErrorCode::NONE, p.last, None),
            Some(_) => (ErrorCode::NOT_LEADER, 0, hint(raft)),
            None => (ErrorCode::REQUEST_TIMED_OUT, 0, None),
        }
    } else if now >= p.deadline {
        (ErrorCode::REQUEST_TIMED_OUT, 0, None)
    } else {
        return Some(p);
    };
    let resp = InitProducerResponse { error, producer_id, producer_epoch: 0, leader_hint };
    let written = (error == ErrorCode::NONE).then_some(p.last);
    let applied = write_applied(p.group, &groups[&p.group], written);
    p.outbox.push_applied(p.correlation_id, &Response::InitProducer(resp), &applied);
    None
}

/// Reads what the fetch asks for; answers and returns `None` if there is
/// enough data, an error, or `final_try`.
async fn try_fetch<R: Runtime, S: StateMachine>(
    p: PendingFetch,
    view: &ClusterView<'_>,
    groups: &BTreeMap<GroupId, Replica<R, S>>,
    final_try: bool,
    stats: &mut stats::Stats,
    throttles: &mut crate::throttle::Throttles,
) -> Result<Option<PendingFetch>, Error> {
    let req = &p.request;
    // Bytes per group, counted only if this try answers.
    let mut served: Vec<(GroupId, usize)> = Vec::new();
    // The answer goes out in one frame: what it carries stays within a
    // frame less the headroom (ADR 0150), less what each partition adds
    // around its records, as Kafka's broker keeps an answer within
    // `fetch.max.bytes`. Asked for more, a reader gets what fits and the
    // rest from its next fetch, instead of an answer no frame can carry.
    let partitions: usize = req.resources.iter().map(|r| r.partitions.len()).sum();
    let fits = FETCH_RECORDS_MAX.saturating_sub(partitions.saturating_mul(FETCH_PARTITION_OVERHEAD));
    let mut budget = (req.max_bytes as usize).min(fits);
    let mut total = 0usize;
    let mut any_error = false;
    let mut response = FetchResponse { throttle_ms: 0, resources: Vec::new() };
    for res in &req.resources {
        let mut partitions = Vec::new();
        for fp in &res.partitions {
            let mut out = FetchPartitionResponse {
                partition: fp.partition,
                error: ErrorCode::NONE,
                high_watermark: 0,
                last_stable_offset: 0,
                log_start_offset: 0,
                aborted_txns: Vec::new(),
                records: Bytes::new(),
                leader_hint: None,
                preferred_replica: None,
            };
            let group = view.stream_group_of(res.resource_id, fp.partition);
            match group.and_then(|g| groups.get(&g)) {
                None => out.error = view.absent(res.resource_id, group),
                Some(replica) => {
                    let raft = replica.raft_ref();
                    // Offsets below the commit index are committed (index = offset + 1).
                    let hw = raft.commit();
                    // Below the logical start too (ADR 0161).
                    let start = replica.log_start();
                    // A follower asked for what it has serves the committed
                    // data it has applied (ADR 0104); it may lag the leader,
                    // but not for longer than `follower_max_lag`, and only
                    // while it hears the leader (ADR 0116).
                    let leads = raft.role() == Role::Leader;
                    let follower = !leads && req.allow_follower && group.is_some_and(|g| !view.lagging.contains(&g));
                    if !leads && !follower {
                        out.error = ErrorCode::NOT_LEADER;
                        out.leader_hint = hint(raft);
                    } else if leads && fp.leader_term != 0 && fp.leader_term != raft.term() {
                        // A follower serves only what is committed, which no
                        // term changes: the term a client names does not matter.
                        out.error = ErrorCode::FENCED_LEADER_TERM;
                        out.leader_hint = hint(raft);
                    } else if fp.fetch_offset < start || (leads && fp.fetch_offset > raft.last_index()) {
                        // Not `> hw`: a new leader learns the commit index only once
                        // an entry of its own term commits, so for a moment its high
                        // watermark lags offsets a client already read. Those are in
                        // its log (they are committed); the client waits for them.
                        // A follower may lag further still: past its log it has
                        // nothing yet, and the client waits too.
                        out.error = ErrorCode::OFFSET_OUT_OF_RANGE;
                    } else {
                        // Below the last stable offset every transaction is decided.
                        let lso = replica.last_stable_offset();
                        let limit = if req.isolation == isolation::COMMITTED { lso } else { hw };
                        if fp.fetch_offset < limit && budget > 0 {
                            let max = (fp.max_bytes as usize).min(budget);
                            let read = replica.log().read(fp.fetch_offset, max).await?;
                            let mut records = committed_prefix(read, limit)?;
                            // A log read returns its first batch whole, over
                            // the size asked for, so a reader always moves on;
                            // that is right for the first data of an answer
                            // (a batch is at most the cluster's limit, which
                            // fits a frame), but after it, only whole batches
                            // within what is left go.
                            if total > 0 {
                                records = whole_batches_within(records, budget)?;
                            }
                            out.records = records;
                            served.extend(group.map(|g| (g, out.records.len())));
                            let end = fp.fetch_offset.max(next_offset_of(&out.records));
                            out.aborted_txns = replica
                                .txns()
                                .aborted_between(fp.fetch_offset, end)
                                .into_iter()
                                .map(|(producer_id, first_offset)| AbortedTxn { producer_id, first_offset })
                                .collect();
                        }
                        out.last_stable_offset = lso;
                    }
                    if leads && let Some(zone) = &req.zone {
                        let voters: Vec<NodeId> = raft.membership().voters.iter().copied().collect();
                        let current = group.and_then(|g| view.current_voters.get(&g));
                        out.preferred_replica = preferred_replica(zone, raft.id(), &voters, view.zones, |n| {
                            current.is_some_and(|c| c.contains(&n))
                        })
                        .map(|n| n as u32);
                    }
                    (out.high_watermark, out.log_start_offset) = (hw, start);
                }
            }
            any_error |= out.error != ErrorCode::NONE;
            budget = budget
                .saturating_sub(out.records.len())
                .saturating_sub(out.aborted_txns.len().saturating_mul(FETCH_ABORTED_OVERHEAD));
            total += out.records.len();
            partitions.push(out);
        }
        response.resources.push(FetchResourceResponse { resource_id: res.resource_id, partitions });
    }
    if total >= (req.min_bytes as usize).max(1) || any_error || final_try || req.max_wait_ms == 0 {
        for (g, n) in served {
            stats.group(g).fetch_bytes += n as u64;
        }
        // What the answer carries counts against the reader's rates
        // (ADR 0148); it goes out now, and the reader waits after it.
        let charges: Vec<(String, u64)> = response
            .resources
            .iter()
            .filter_map(|r| {
                let bytes: usize = r.partitions.iter().map(|p| p.records.len()).sum();
                let tenant = view.tenant_of(r.resource_id)?;
                (bytes > 0).then_some((tenant, bytes as u64))
            })
            .collect();
        let now_ms = crate::throttle::millis(view.now);
        response.throttle_ms =
            throttles.charge(now_ms, view.node.limits, &p.principal, &charges, crate::throttle::Dir::Out);
        p.outbox.pause(crate::throttle::Dir::Out, view.now, response.throttle_ms);
        p.outbox.push(p.correlation_id, &Response::Fetch(response));
        return Ok(None);
    }
    Ok(Some(p))
}

/// The offset after the last batch in `records`, or 0 if there is none.
fn next_offset_of(records: &Bytes) -> u64 {
    let mut rest = records.clone();
    let mut next = 0;
    while let Ok((b, r)) = Batch::parse(&rest) {
        next = b.next_offset();
        rest = r;
        if rest.is_empty() {
            break;
        }
    }
    next
}

/// The most record bytes one fetch answer carries: a frame less the
/// headroom kept for everything around them (ADR 0150).
const FETCH_RECORDS_MAX: usize = lotse_rt::MAX_FRAME - crate::version::FRAME_HEADROOM;

/// What a partition adds to a fetch answer besides its records, at most:
/// its index, error, offsets, preferred replica, the records' length and
/// tagged fields, in the native answer and in Kafka's, with room to spare.
const FETCH_PARTITION_OVERHEAD: usize = 128;

/// What an aborted transaction adds to a fetch answer, at most: its
/// producer id and first offset, and a tagged field section.
const FETCH_ABORTED_OVERHEAD: usize = 24;

/// The whole batches at the start of `records` that fit in `max` bytes.
fn whole_batches_within(records: Bytes, max: usize) -> Result<Bytes, Error> {
    let mut rest = records.clone();
    let mut len = 0;
    while !rest.is_empty() {
        let (batch, next) = Batch::parse(&rest)?;
        if len + batch.len() > max {
            break;
        }
        len += batch.len();
        rest = next;
    }
    Ok(records.slice(..len))
}

/// The whole batches of `read` that end below `hw`: nothing uncommitted
/// leaves the node.
fn committed_prefix(read: Bytes, hw: u64) -> Result<Bytes, Error> {
    let mut rest = read.clone();
    let mut len = 0;
    while !rest.is_empty() {
        let (batch, next) = Batch::parse(&rest)?;
        if batch.next_offset() > hw {
            break;
        }
        len += batch.len();
        rest = next;
    }
    Ok(read.slice(..len))
}

fn find_coordinator<R: Runtime, S: StateMachine>(
    req: &FindCoordinatorRequest,
    view: &ClusterView<'_>,
    groups: &BTreeMap<GroupId, Replica<R, S>>,
) -> FindCoordinatorResponse {
    let unavailable = |why: &str| FindCoordinatorResponse {
        error: ErrorCode::COORDINATOR_NOT_AVAILABLE,
        node_id: 0,
        host: String::new(),
        port: 0,
        error_msg: Some(why.into()),
        voters: Vec::new(),
    };
    if req.key_type != coordinator::PRODUCER && req.key_type != coordinator::GROUP {
        return unavailable("unknown coordinator type");
    }
    let Some(g) = view.coordinator else { return unavailable("no coordinator group is configured") };
    let leader = groups.get(&g).and_then(|r| r.raft_ref().leader());
    let addr = leader.and_then(|l| view.client_addrs.get(&l).map(|a| (l, a)));
    match addr.and_then(|(l, a)| a.rsplit_once(':').map(|(h, p)| (l, h, p))) {
        Some((leader, host, port)) => FindCoordinatorResponse {
            error: ErrorCode::NONE,
            node_id: leader as u32,
            host: host.into(),
            port: port.parse().unwrap_or(0),
            error_msg: None,
            voters: coordinator_voters(g, view, groups),
        },
        None => unavailable("the coordinator group has no leader right now"),
    }
}

/// The coordinator group's voters as this node knows them, for a client
/// that reads offsets from one in its zone (zone reads design, section 2):
/// its replica's membership, both sides of a joint change, or else the
/// voters the metadata group plans for it.
fn coordinator_voters<R: Runtime, S: StateMachine>(
    g: GroupId,
    view: &ClusterView<'_>,
    groups: &BTreeMap<GroupId, Replica<R, S>>,
) -> Vec<u32> {
    let voters: BTreeSet<NodeId> = match groups.get(&g) {
        Some(r) => {
            let m = r.raft_ref().membership();
            m.voters.union(&m.outgoing).copied().collect()
        }
        None => {
            let state = view.admin.metadata.and_then(|m| groups.get(&m)).map(|r| r.metadata());
            match state.and_then(|s| s.targets.get(&g)) {
                Some(v) => v.iter().copied().collect(),
                None => view.admin.configured_voters.iter().copied().collect(),
            }
        }
    };
    voters.into_iter().map(|v| v as u32).collect()
}

/// The brokers and the resources asked for, as far as `who` may see them:
/// a resource it may not see is unknown to it, and left out of a listing.
fn metadata<R: Runtime, S: StateMachine>(
    req: &MetadataRequest,
    view: &ClusterView<'_>,
    groups: &BTreeMap<GroupId, Replica<R, S>>,
    (who, host): (&Principal, &str),
) -> MetadataResponse {
    let brokers = view
        .client_addrs
        .iter()
        .filter_map(|(id, addr)| {
            let (host, port) = addr.rsplit_once(':')?;
            let rack = view.zones.get(id).cloned().unwrap_or_default();
            Some(Broker { node_id: *id as u32, host: host.into(), port: port.parse().ok()?, rack })
        })
        .collect();
    let tenant_of = |id: u64| view.access.resources.get(&id).map(|(_, t)| t.clone()).unwrap_or_default();
    // Pins and placements as this node applied the metadata group, like the
    // voters of runtime groups (ADR 0121).
    let state = view.admin.metadata.and_then(|g| groups.get(&g)).map(|r| r.metadata());
    let pinned = |g: &GroupId| state.and_then(|s| s.pins.get(g)).map_or(0, |n| *n as u32);
    let placed = |g: &GroupId| state.is_some_and(|s| s.placed.contains(g));
    let describe = |s: &StreamConfig| ResourceMetadata {
        error: ErrorCode::NONE,
        name: s.name.clone(),
        tenant: tenant_of(s.resource_id),
        resource_id: s.resource_id,
        kind: kind::STREAM,
        partitions: s
            .partitions
            .iter()
            .enumerate()
            .map(|(i, g)| {
                let (leader, leader_term, voters) = match groups.get(g) {
                    Some(r) => {
                        let raft = r.raft_ref();
                        let voters = raft.membership().voters.iter().map(|v| *v as u32).collect();
                        (raft.leader().unwrap_or(0) as u32, raft.term(), voters)
                    }
                    // Not hosted here: its voters know the leader.
                    None => {
                        let voters = view.admin.voters.get(g).map(|v| v.iter().map(|n| *n as u32).collect());
                        (0, 0, voters.unwrap_or_default())
                    }
                };
                PartitionMetadata {
                    partition: i as u32,
                    leader,
                    leader_term,
                    voters,
                    pinned_leader: pinned(g),
                    placed: placed(g),
                }
            })
            .collect(),
        exchange: None,
    };
    let describe_queue = |q: &QueueConfig| {
        let as_stream = StreamConfig { name: q.name.clone(), resource_id: q.resource_id, partitions: vec![q.group] };
        ResourceMetadata { kind: kind::QUEUE, ..describe(&as_stream) }
    };
    let describe_exchange = |x: &Exchange| ResourceMetadata {
        error: ErrorCode::NONE,
        name: x.name.clone(),
        tenant: tenant_of(x.resource_id),
        resource_id: x.resource_id,
        kind: kind::EXCHANGE,
        partitions: Vec::new(),
        exchange: Some(ExchangeMetadata {
            exchange_type: x.kind.code(),
            bindings: x
                .bindings
                .iter()
                .map(|b| BindingMetadata {
                    queue_id: b.queue_id,
                    binding_key: b.key.clone(),
                    header_match: b.headers.clone(),
                    match_all: b.match_all,
                })
                .collect(),
        }),
    };
    let hidden = |r: &ResourceMetadata| {
        r.error == ErrorCode::NONE
            && !view.access.may(who, host, lotse_auth::roles::Operation::Describe, &r.tenant, &r.name)
    };
    let resources: Vec<ResourceMetadata> = if req.names.is_empty() {
        view.streams
            .iter()
            .map(describe)
            .chain(view.queues.iter().map(describe_queue))
            .chain(view.exchanges.iter().map(describe_exchange))
            .filter(|r| !hidden(r))
            .collect()
    } else {
        // An exchange comes with the queues bound to it: a client needs
        // their leaders to publish.
        let mut names: Vec<String> = req.names.clone();
        for x in view.exchanges.iter().filter(|x| req.names.contains(&x.name)) {
            for b in &x.bindings {
                if let Some(q) = view.queues.iter().find(|q| q.resource_id == b.queue_id)
                    && !names.contains(&q.name)
                {
                    names.push(q.name.clone());
                }
            }
        }
        names
            .iter()
            .map(|n| match view.streams.iter().find(|s| &s.name == n) {
                Some(s) => describe(s),
                None if let Some(q) = view.queues.iter().find(|q| &q.name == n) => describe_queue(q),
                None if let Some(x) = view.exchanges.iter().find(|x| &x.name == n) => describe_exchange(x),
                None => ResourceMetadata {
                    error: ErrorCode::UNKNOWN_RESOURCE,
                    name: n.clone(),
                    tenant: String::new(),
                    resource_id: 0,
                    kind: kind::STREAM,
                    partitions: Vec::new(),
                    exchange: None,
                },
            })
            .map(|r| {
                if hidden(&r) {
                    let unknown = ErrorCode::UNKNOWN_RESOURCE;
                    ResourceMetadata {
                        error: unknown,
                        tenant: String::new(),
                        resource_id: 0,
                        partitions: Vec::new(),
                        exchange: None,
                        ..r
                    }
                } else {
                    r
                }
            })
            // A node whose state may be behind does not know that a name is
            // unknown: after a restart, it holds a stream its state has not
            // applied yet. It says so with a retriable error, and the client
            // asks the other nodes (ADR 0145). A name hidden from the
            // principal is answered the same, so the answer gives nothing
            // away.
            .map(|r| {
                if view.metadata_behind && r.error == ErrorCode::UNKNOWN_RESOURCE {
                    ResourceMetadata { error: ErrorCode::NOT_LEADER, ..r }
                } else {
                    r
                }
            })
            .collect()
    };
    MetadataResponse { brokers, resources }
}

#[cfg(test)]
mod tests;
