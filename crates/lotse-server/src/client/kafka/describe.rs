//! Kafka's describe requests that read what a node holds: `DescribeProducers` from a partition leader's applied
//! producer and transaction state, `DescribeTransactions` and `ListTransactions` from the coordinator's leader,
//! `DescribeLogDirs` from the replicas on this node, `DescribeTopicPartitions` as a paged `Metadata`, and the requests
//! a client sends without asking for anything Lotse keeps: `GetTelemetrySubscriptions`, `PushTelemetry` and
//! `ListConfigResources`.
//!
//! Every answer stays within the listener's tenant, and what a principal may not see is unknown to it (ADR 0039): a
//! topic it may not see is `UNKNOWN_TOPIC_OR_PARTITION` where Kafka names a topic, and left out of a listing. Where it
//! sees a topic but lacks the operation Kafka checks, the answer is Kafka's refusal, audited as denied.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use lotse_auth::acl::{Acl, AclOperation, ResourceType};
use lotse_auth::roles::Operation;
use lotse_kafka::frame::{self, KafkaResponse, RequestHeader};
use lotse_kafka::messages::describe_log_dirs_response::{
    DescribeLogDirsPartition, DescribeLogDirsResult, DescribeLogDirsTopic,
};
use lotse_kafka::messages::describe_producers_response::{PartitionResponse, ProducerState, TopicResponse};
use lotse_kafka::messages::describe_topic_partitions_response::{
    Cursor, DescribeTopicPartitionsResponsePartition, DescribeTopicPartitionsResponseTopic,
};
use lotse_kafka::messages::describe_transactions_response::{TopicData, TransactionState};
use lotse_kafka::messages::list_config_resources_response::ConfigResource;
use lotse_kafka::messages::list_transactions_response::TransactionState as ListedTransaction;
use lotse_kafka::messages::{
    DescribeLogDirsRequest, DescribeLogDirsResponse, DescribeProducersRequest, DescribeProducersResponse,
    DescribeTopicPartitionsRequest, DescribeTopicPartitionsResponse, DescribeTransactionsRequest,
    DescribeTransactionsResponse, GetTelemetrySubscriptionsRequest, GetTelemetrySubscriptionsResponse,
    ListConfigResourcesRequest, ListConfigResourcesResponse, ListTransactionsRequest, ListTransactionsResponse,
    PushTelemetryRequest, PushTelemetryResponse,
};
use lotse_proto::{ErrorCode, MetadataRequest, Request, kind};
use lotse_rt::Runtime;

use super::{
    Plan, Reply, Then, Translating, code, describe, elsewhere, in_sync, kafka_name_ok, preferred, topic_id, unseen_code,
};
use crate::access::acl_host;
use crate::auth::Principal;
use crate::client::{Clients, ClusterView, Outbox, StreamConfig, ids};
use crate::coordinator::{Phase, TxnMeta};
use crate::replica::{Replica, StateMachine};
use crate::wire::GroupId;

type Groups<R, S> = BTreeMap<GroupId, Replica<R, S>>;

/// The one log directory a node names in `DescribeLogDirs`: a node keeps its groups' logs under one data directory.
pub(crate) const LOG_DIR: &str = "/lotse";

/// The most partitions one `DescribeTopicPartitions` answer holds, whatever the client asks for: Kafka's default
/// `max.request.partition.size.limit`.
const MAX_PARTITIONS_PER_ANSWER: i32 = 2000;

/// How often a client that asks for its telemetry subscription is told to ask again: five minutes. It is asked for
/// no metrics, so it pushes none.
pub(crate) const TELEMETRY_PUSH_INTERVAL_MS: i32 = 300_000;

/// The most bytes of metrics a client may push: Kafka's default `telemetry.max.bytes`.
const TELEMETRY_MAX_BYTES: i32 = 1 << 20;

/// The longest `ListTransactions` pattern taken, as a subscription pattern (ADR 0073).
const MAX_PATTERN: usize = 1024;

/// Kafka's error numbers only these requests answer.
const TRANSACTIONAL_ID_NOT_FOUND: i16 = 105;
const INVALID_REGULAR_EXPRESSION: i16 = 128;

/// Kafka's config resource types (`ConfigResource.Type`).
mod config_type {
    pub(super) const TOPIC: i8 = 2;
    pub(super) const BROKER: i8 = 4;
    pub(super) const BROKER_LOGGER: i8 = 8;
    pub(super) const CLIENT_METRICS: i8 = 16;
    pub(super) const GROUP: i8 = 32;
}

fn answer(header: &RequestHeader, response: KafkaResponse) -> Then {
    Then::Answer(Reply::Frame(frame::encode_response(header, &response)))
}

fn plan(then: Then, denied: Vec<Request>) -> Plan {
    Plan { side: Vec::new(), then, denied }
}

/// A request for the [`Clients`] to finish: one that reads the coordinator's state, or one refused as a whole whose
/// denial names Kafka's Cluster resource, which no native request stands for.
pub(crate) struct DescribeCall {
    header: RequestHeader,
    /// The listener's tenant.
    tenant: String,
    call: Call,
}

enum Call {
    /// `DescribeTransactions`: each id with the code the translation decided for it, `None` for one to describe.
    Transactions(Vec<(String, Option<i16>)>),
    /// `ListTransactions`.
    List(ListTransactionsRequest),
    /// Refused as a whole for want of `operation` on Kafka's Cluster resource: the answer, and the ACL that denied it,
    /// if one did.
    Refused { response: KafkaResponse, operation: &'static str, acl: Option<Acl> },
}

impl<R: Runtime, S: StateMachine> Translating<'_, R, S> {
    /// Whether the principal may do `op` on Kafka's Cluster resource, the listener's tenant: the refusal as a
    /// [`DescribeCall`] that answers `response` and records the denial, else `None`.
    fn on_cluster(
        &self,
        op: AclOperation,
        operation: &'static str,
        response: impl FnOnce() -> KafkaResponse,
    ) -> Option<Plan> {
        let tenant = self.listener.tenant.as_str();
        let acl =
            self.view.access.judge_kafka(self.principal, self.host, op, ResourceType::Cluster, tenant, "").err()?;
        let call = Call::Refused { response: response(), operation, acl };
        let call = DescribeCall { header: self.header.clone(), tenant: tenant.to_string(), call };
        Some(plan(Then::Describe(Box::new(call)), Vec::new()))
    }
}

/// A native fetch of `resource_id` that stands for reading it in an access check and the audit log.
fn read_probe(resource_id: u64) -> Request {
    Request::Fetch(lotse_proto::FetchRequest {
        max_wait_ms: 0,
        min_bytes: 0,
        max_bytes: 0,
        isolation: 0,
        resources: vec![lotse_proto::FetchResource { resource_id, partitions: Vec::new() }],
        allow_follower: false,
        zone: None,
    })
}

/// `DescribeProducers`, version 0: each topic and partition answered once, by name and index, however often the
/// request names it; each topic checked as Kafka's `handleDescribeProducersRequest` checks it, with the
/// rule that a topic the principal may not see is unknown to it: one it does not see `UNKNOWN_TOPIC_OR_PARTITION`,
/// one it sees but may not read (`READ` on the topic, by a role or an ACL) `TOPIC_AUTHORIZATION_FAILED`, audited. Then
/// each partition: one the topic does not have 3, and one this node does not lead, or leads without having applied an
/// entry of its term, `NOT_LEADER_OR_FOLLOWER`. The rest: the producers of the leader's applied state.
pub(super) fn describe_producers<R: Runtime, S: StateMachine>(
    at: Translating<'_, R, S>,
    r: DescribeProducersRequest,
) -> Plan {
    let view = at.view;
    let tenant = at.listener.tenant.as_str();
    // Each topic and partition once, however often the request names it: a partition's answer lists up to
    // `max_producers` producers, so a repeated one must not make the node build that list again.
    let mut wanted: BTreeMap<String, BTreeSet<i32>> = BTreeMap::new();
    for t in r.topics {
        wanted.entry(t.name).or_default().extend(t.partition_indexes);
    }
    let asked: Vec<String> = wanted.keys().filter(|n| kafka_name_ok(n)).cloned().collect();
    let known = crate::client::metadata(
        &MetadataRequest { names: if asked.is_empty() { vec![String::new()] } else { asked } },
        view,
        at.groups,
        (at.principal, at.host),
    );
    let mut denied = Vec::new();
    let topics = wanted
        .into_iter()
        .map(|(name, partition_indexes)| {
            let res = known.resources.iter().find(|x| x.name == name && kafka_name_ok(&name));
            let stream: Result<&StreamConfig, i16> = match res {
                Some(x) if x.error == ErrorCode::NONE && x.kind == kind::STREAM && x.tenant == tenant => {
                    let probe = read_probe(x.resource_id);
                    match view.access.check(at.principal, at.host, &probe) {
                        Ok(()) => view
                            .streams
                            .iter()
                            .find(|s| s.resource_id == x.resource_id)
                            .ok_or(code::UNKNOWN_TOPIC_OR_PARTITION),
                        Err(_) => {
                            denied.push(probe);
                            Err(code::TOPIC_AUTHORIZATION_FAILED)
                        }
                    }
                }
                // This node's state may be behind (ADR 0145): the client asks for metadata and tries again.
                Some(x) if x.error == ErrorCode::NOT_LEADER => Err(code::NOT_LEADER_OR_FOLLOWER),
                _ => Err(unseen_code(
                    view.access,
                    at.principal,
                    at.host,
                    tenant,
                    &name,
                    code::UNKNOWN_TOPIC_OR_PARTITION,
                )),
            };
            let partitions = partition_indexes
                .into_iter()
                .map(|partition_index| {
                    let group = stream.and_then(|s| {
                        usize::try_from(partition_index)
                            .ok()
                            .and_then(|i| s.partitions.get(i))
                            .ok_or(code::UNKNOWN_TOPIC_OR_PARTITION)
                    });
                    match group.and_then(|g| producers_of(at.groups.get(g))) {
                        Ok(active_producers) => {
                            PartitionResponse { partition_index, active_producers, ..Default::default() }
                        }
                        Err(error_code) => PartitionResponse { partition_index, error_code, ..Default::default() },
                    }
                })
                .collect();
            TopicResponse { name, partitions, ..Default::default() }
        })
        .collect();
    let response = DescribeProducersResponse { topics, ..Default::default() };
    plan(answer(&at.header, KafkaResponse::DescribeProducers(response)), denied)
}

/// The producers of a partition's replica on this node as Kafka's `DescribeProducers` lists them: only from its leader
/// once it has applied an entry of its term, so the state is that of every write it acknowledged; else
/// `NOT_LEADER_OR_FOLLOWER`, which sends the client to the leader.
pub(super) fn producers_of<R: Runtime, S: StateMachine>(
    replica: Option<&Replica<R, S>>,
) -> Result<Vec<ProducerState>, i16> {
    let replica = replica.ok_or(code::NOT_LEADER_OR_FOLLOWER)?;
    if !replica.term_started() {
        return Err(code::NOT_LEADER_OR_FOLLOWER);
    }
    let txns = replica.txns();
    Ok(replica
        .producers()
        .described()
        .map(|p| ProducerState {
            producer_id: i64::try_from(p.producer_id).unwrap_or(i64::MAX),
            producer_epoch: i32::from(p.epoch),
            last_sequence: p.last_sequence.unwrap_or(-1),
            last_timestamp: p.last_timestamp.unwrap_or(-1),
            coordinator_epoch: txns
                .applied_coordinator_epoch(p.producer_id)
                .map_or(-1, |e| i32::try_from(e).unwrap_or(i32::MAX)),
            current_txn_start_offset: txns
                .applied_open_start(p.producer_id)
                .map_or(-1, |o| i64::try_from(o).unwrap_or(i64::MAX)),
            ..Default::default()
        })
        .collect())
}

/// `DescribeTransactions`, version 0: each id refused with `TRANSACTIONAL_ID_AUTHORIZATION_FAILED` without `DESCRIBE`
/// on it in the listener's tenant (the viewer role, or an ACL), audited, as Kafka authorizes each id first; the rest
/// described by the coordinator's leader.
pub(super) fn describe_transactions<R: Runtime, S: StateMachine>(
    at: Translating<'_, R, S>,
    r: DescribeTransactionsRequest,
) -> Plan {
    let tenant = at.listener.tenant.clone();
    let mut denied = Vec::new();
    let ids = r
        .transactional_ids
        .into_iter()
        .map(|id| {
            let decided = match at.view.access.describe_transactional_id(at.principal, at.host, &tenant, &id) {
                Ok(()) => None,
                Err(_) => {
                    denied.push(Request::FindCoordinator(lotse_proto::FindCoordinatorRequest {
                        key_type: 1,
                        key: id.clone(),
                    }));
                    Some(code::TRANSACTIONAL_ID_AUTHORIZATION_FAILED)
                }
            };
            (id, decided)
        })
        .collect();
    let call = DescribeCall { header: at.header.clone(), tenant, call: Call::Transactions(ids) };
    plan(Then::Describe(Box::new(call)), denied)
}

/// `ListTransactions`, versions 0 to 2: listed by the coordinator's leader.
pub(super) fn list_transactions<R: Runtime, S: StateMachine>(
    at: Translating<'_, R, S>,
    r: ListTransactionsRequest,
) -> Plan {
    let call = DescribeCall { header: at.header.clone(), tenant: at.listener.tenant.clone(), call: Call::List(r) };
    plan(Then::Describe(Box::new(call)), Vec::new())
}

/// Kafka's name of a transaction's state.
fn state_name(phase: Phase) -> &'static str {
    match phase {
        Phase::Empty => "Empty",
        Phase::Ongoing => "Ongoing",
        Phase::PrepareCommit => "PrepareCommit",
        Phase::PrepareAbort => "PrepareAbort",
        Phase::CompleteCommit => "CompleteCommit",
        Phase::CompleteAbort => "CompleteAbort",
    }
}

/// Whether `id` is the name of a broker's own producer, which fills an offsets topic (ADR 0169): no client's
/// transaction, so neither listed nor described, as Kafka has none there.
fn the_brokers(id: &str) -> bool {
    id.starts_with(crate::offsets_topic::PREFIX)
}

/// The states Kafka's `ListTransactions` filters by, as Kafka names them: Lotse's and the two it never is in.
const KAFKA_STATES: [&str; 8] = [
    "Empty",
    "Ongoing",
    "PrepareCommit",
    "PrepareAbort",
    "CompleteCommit",
    "CompleteAbort",
    "Dead",
    "PrepareEpochFence",
];

impl Clients {
    /// When the transaction under `key` began, in ms since the Unix epoch, as Kafka's `txnStartTimestamp`: while it is
    /// ongoing, from when this leader first saw it ongoing; −1 for any other state, which keeps no start.
    fn txn_start_ms(&self, view: &ClusterView<'_>, key: &str, m: &TxnMeta) -> i64 {
        if m.phase != Phase::Ongoing {
            return -1;
        }
        let since = self.ongoing_since.get(key).map_or(0, |s| view.now.saturating_duration_since(*s).as_millis());
        i64::try_from(u128::from(view.unix_ms).saturating_sub(since)).unwrap_or(-1)
    }

    /// Finishes a [`DescribeCall`] and writes its answer in line.
    pub(super) fn kafka_describe<R: Runtime, S: StateMachine>(
        &mut self,
        outbox: Arc<Outbox>,
        call: DescribeCall,
        principal: &Principal,
        mechanism: u8,
        view: &ClusterView<'_>,
        groups: &Groups<R, S>,
    ) {
        let DescribeCall { header, tenant, call } = call;
        let host = acl_host(&outbox.peer);
        let response = match call {
            Call::Refused { response, operation, acl } => {
                self.record_cluster_denied(
                    principal,
                    mechanism,
                    view,
                    &outbox.peer,
                    (&header, operation),
                    &tenant,
                    acl,
                );
                response
            }
            Call::Transactions(ids) => {
                let ready = super::txn::not_coordinating(view, groups);
                let state = view.coordinator.and_then(|g| groups.get(&g)).map(|r| r.coordinator());
                let incarnation = view.access.incarnation(&tenant);
                let described = ids
                    .into_iter()
                    .map(|(transactional_id, decided)| {
                        let refused = |error_code| TransactionState {
                            error_code,
                            transactional_id: transactional_id.clone(),
                            ..Default::default()
                        };
                        if let Some(error_code) = decided.or(ready) {
                            return refused(error_code);
                        }
                        let found = (super::groups::id_ok(&transactional_id) && !the_brokers(&transactional_id))
                            .then(|| ids::key(&tenant, incarnation, &transactional_id))
                            .and_then(|k| Some((state?.get(&k)?, k)));
                        let Some((m, key)) = found else { return refused(TRANSACTIONAL_ID_NOT_FOUND) };
                        let (producer_id, producer_epoch, _) = crate::client::coord::kafka_view(m);
                        TransactionState {
                            error_code: code::NONE,
                            transactional_id: transactional_id.clone(),
                            transaction_state: state_name(m.phase).into(),
                            transaction_timeout_ms: i32::try_from(m.timeout_ms).unwrap_or(i32::MAX),
                            transaction_start_time_ms: self.txn_start_ms(view, &key, m),
                            producer_id: i64::try_from(producer_id).unwrap_or(-1),
                            producer_epoch: i16::try_from(producer_epoch).unwrap_or(i16::MAX),
                            topics: txn_topics(m, &tenant, (principal, host), view),
                            ..Default::default()
                        }
                    })
                    .collect();
                KafkaResponse::DescribeTransactions(DescribeTransactionsResponse {
                    transaction_states: described,
                    ..Default::default()
                })
            }
            Call::List(r) => KafkaResponse::ListTransactions(self.listed_transactions(
                &header,
                &tenant,
                (principal, host),
                r,
                view,
                groups,
            )),
        };
        outbox.kafka_fulfil(header.correlation_id as u32, Reply::Frame(frame::encode_response(&header, &response)));
    }

    /// `ListTransactions` on this node: the transactional ids of the listener tenant's current incarnation the
    /// principal may `DESCRIBE`, filtered as Kafka's coordinator filters them (states by Kafka's names, an unknown one
    /// named back and matching nothing; producer ids; from version 1 those running at least the duration given; from
    /// version 2 the ids a pattern matches whole). Only an ongoing transaction has a start (`txn_start_ms`); every
    /// other has −1, which Kafka's coordinator counts as running since then, so a duration keeps it. A node that does
    /// not lead the coordinator group lists none, as a Kafka broker lists only the transactions it coordinates; a
    /// leader still applying its term answers `COORDINATOR_LOAD_IN_PROGRESS`.
    fn listed_transactions<R: Runtime, S: StateMachine>(
        &self,
        header: &RequestHeader,
        tenant: &str,
        (principal, host): (&Principal, &str),
        r: ListTransactionsRequest,
        view: &ClusterView<'_>,
        groups: &Groups<R, S>,
    ) -> ListTransactionsResponse {
        let (known, unknown): (Vec<String>, Vec<String>) =
            r.state_filters.into_iter().partition(|s| KAFKA_STATES.contains(&s.as_str()));
        let mut out = ListTransactionsResponse { unknown_state_filters: unknown, ..Default::default() };
        match super::txn::not_coordinating(view, groups) {
            None => {}
            Some(code::NOT_COORDINATOR) => return out,
            Some(error_code) => {
                out.error_code = error_code;
                return out;
            }
        }
        let pattern = match r.transactional_id_pattern.filter(|p| !p.is_empty() && header.api_version >= 2) {
            None => None,
            Some(p) => {
                let compiled = (p.len() <= MAX_PATTERN)
                    .then(|| regex::RegexBuilder::new(&format!("^(?:{p})$")).size_limit(1 << 20).build().ok())
                    .flatten();
                match compiled {
                    Some(re) => Some(re),
                    None => {
                        out.error_code = INVALID_REGULAR_EXPRESSION;
                        return out;
                    }
                }
            }
        };
        let states: BTreeSet<String> = known.into_iter().collect();
        let filter_states = !states.is_empty() || !out.unknown_state_filters.is_empty();
        let producers: BTreeSet<i64> = r.producer_id_filters.into_iter().collect();
        let duration = if header.api_version >= 1 { r.duration_filter } else { -1 };
        let incarnation = view.access.incarnation(tenant);
        let Some(state) = view.coordinator.and_then(|g| groups.get(&g)).map(|r| r.coordinator()) else { return out };
        out.transaction_states = state
            .iter()
            .filter_map(|(key, m)| {
                let (t, i, id) = ids::parse(key);
                if t != tenant || i != incarnation || the_brokers(id) {
                    return None;
                }
                let (producer_id, _, _) = crate::client::coord::kafka_view(m);
                let producer_id = i64::try_from(producer_id).unwrap_or(-1);
                let name = state_name(m.phase);
                let start = self.txn_start_ms(view, key, m);
                let unix_ms = i64::try_from(view.unix_ms).unwrap_or(i64::MAX);
                let keep = (!filter_states || states.contains(name))
                    && (producers.is_empty() || producers.contains(&producer_id))
                    // Kafka 4.4.0's `listTransactionStates`: `now - start > duration`, a start of −1 included.
                    && (duration < 0 || unix_ms.saturating_sub(start) > duration)
                    && pattern.as_ref().is_none_or(|re| re.is_match(id))
                    && view.access.describe_transactional_id(principal, host, tenant, id).is_ok();
                keep.then(|| ListedTransaction {
                    transactional_id: id.to_string(),
                    producer_id,
                    transaction_state: name.into(),
                    ..Default::default()
                })
            })
            .collect();
        out
    }

    /// Records a request refused for want of `operation` on Kafka's Cluster resource (the listener's tenant) as
    /// denied in the audit log, naming the ACL that denied it, if one did (ADR 0156).
    #[allow(clippy::too_many_arguments)]
    fn record_cluster_denied(
        &mut self,
        principal: &Principal,
        mechanism: u8,
        view: &ClusterView<'_>,
        peer: &str,
        (header, operation): (&RequestHeader, &str),
        tenant: &str,
        acl: Option<Acl>,
    ) {
        let mut e = crate::audit::node_event(
            crate::audit::Kind::Denied,
            crate::audit::actor(principal, mechanism, view.access),
            view.unix_ms,
            peer,
        );
        e.action = kafka_api_name(header.api_key).to_string();
        e.resource = format!("{}:{operation}", lotse_auth::acl::CLUSTER_NAME);
        e.tenant = tenant.to_string();
        if let Some(acl) = &acl {
            e.before = crate::audit::changes::acl_json(acl);
        }
        e.outcome = Some(ErrorCode::UNAUTHORIZED);
        self.audit_sink.record(e);
    }
}

/// The name a Kafka request is recorded under when no native request stands for it.
fn kafka_api_name(api_key: i16) -> &'static str {
    match api_key {
        DescribeLogDirsRequest::API_KEY => "DescribeLogDirs",
        ListConfigResourcesRequest::API_KEY => "ListConfigResources",
        _ => "Kafka",
    }
}

/// A transaction's partitions as Kafka's `DescribeTransactions` names them: by topic, only topics of `tenant` the
/// principal may `DESCRIBE`, as Kafka leaves out the others.
fn txn_topics(
    m: &TxnMeta,
    tenant: &str,
    (principal, host): (&Principal, &str),
    view: &ClusterView<'_>,
) -> Vec<TopicData> {
    let mut by: BTreeMap<String, Vec<i32>> = BTreeMap::new();
    for (rid, p) in &m.partitions {
        let Some((name, t)) = view.access.resources.get(rid) else { continue };
        if t != tenant || !kafka_name_ok(name) || !view.access.may(principal, host, Operation::Describe, t, name) {
            continue;
        }
        by.entry(name.clone()).or_default().push(i32::try_from(*p).unwrap_or(i32::MAX));
    }
    by.into_iter().map(|(topic, partitions)| TopicData { topic, partitions, ..Default::default() }).collect()
}

/// `DescribeLogDirs`, versions 1 to 5: Kafka's `DESCRIBE` on the Cluster resource (a role that sees the whole tenant,
/// or an ACL), else `CLUSTER_AUTHORIZATION_FAILED` with no directories, audited. A node keeps its logs in one directory,
/// [`LOG_DIR`], with the size of its volume where the host was read; in it each partition this node holds of the
/// listener tenant's topics the principal may see (those asked for, or all), with its log's bytes on this node's disk,
/// everything before a logical log start (ADR 0161) included until retention removes it.
pub(super) fn describe_log_dirs<R: Runtime, S: StateMachine>(
    at: Translating<'_, R, S>,
    r: DescribeLogDirsRequest,
) -> Plan {
    let refused = || {
        KafkaResponse::DescribeLogDirs(DescribeLogDirsResponse {
            error_code: code::CLUSTER_AUTHORIZATION_FAILED,
            ..Default::default()
        })
    };
    if let Some(plan) = at.on_cluster(AclOperation::Describe, "Describe", refused) {
        return plan;
    }
    let asked: Option<BTreeMap<String, BTreeSet<i32>>> = r.topics.map(|topics| {
        let mut by: BTreeMap<String, BTreeSet<i32>> = BTreeMap::new();
        for t in topics {
            by.entry(t.topic).or_default().extend(t.partitions);
        }
        by
    });
    let topics = at
        .visible_streams()
        .into_iter()
        .filter_map(|s| {
            let wanted = match &asked {
                None => None,
                Some(asked) => Some(asked.get(&s.name)?),
            };
            let partitions: Vec<DescribeLogDirsPartition> = s
                .partitions
                .iter()
                .enumerate()
                .filter_map(|(i, g)| {
                    let index = i32::try_from(i).ok()?;
                    if wanted.is_some_and(|w| !w.contains(&index)) {
                        return None;
                    }
                    let replica = at.groups.get(g)?;
                    Some(DescribeLogDirsPartition {
                        partition_index: index,
                        partition_size: i64::try_from(replica.log().size_bytes()).unwrap_or(i64::MAX),
                        offset_lag: 0,
                        is_future_key: false,
                        ..Default::default()
                    })
                })
                .collect();
            (!partitions.is_empty()).then(|| DescribeLogDirsTopic {
                name: s.name.clone(),
                partitions,
                ..Default::default()
            })
        })
        .collect();
    let bytes = |b: Option<u64>| b.map_or(-1, |b| i64::try_from(b).unwrap_or(i64::MAX));
    let host = &at.view.node.host;
    let dir = DescribeLogDirsResult {
        error_code: code::NONE,
        log_dir: LOG_DIR.into(),
        topics,
        total_bytes: bytes(host.disk_total_bytes),
        usable_bytes: bytes(host.disk_free_bytes),
        is_cordoned: false,
        ..Default::default()
    };
    let response = DescribeLogDirsResponse { results: vec![dir], ..Default::default() };
    plan(answer(&at.header, KafkaResponse::DescribeLogDirs(response)), Vec::new())
}

/// `DescribeTopicPartitions`, version 0: `Metadata` in pages, as Kafka's `DescribeTopicPartitionsRequestHandler`
/// answers it. The topics asked for, or every topic of the listener's tenant the principal may see, by name; from the
/// cursor's topic on, starting at its partition; at most the limit asked for (1 to 2,000) of partitions, and where the
/// limit ends the page, the cursor of the next: within a topic, or the next topic's first partition. A topic it may
/// not see, or that is not there, is `UNKNOWN_TOPIC_OR_PARTITION` (as `Metadata`), takes no room and is left out of a
/// listing of every topic. A cursor whose topic is not among those asked for, or with a negative partition, is
/// `INVALID_REQUEST` for every topic.
pub(super) fn describe_topic_partitions<R: Runtime, S: StateMachine>(
    at: Translating<'_, R, S>,
    r: DescribeTopicPartitionsRequest,
) -> Plan {
    let tenant = at.listener.tenant.as_str();
    let listing = r.topics.is_empty();
    let mut names: Vec<String> = r.topics.into_iter().map(|t| t.name).collect();
    names.sort();
    names.dedup();
    let bad_cursor =
        r.cursor.as_ref().is_some_and(|c| c.partition_index < 0 || (!listing && !names.contains(&c.topic_name)));
    if bad_cursor {
        let topics = names
            .into_iter()
            .map(|name| DescribeTopicPartitionsResponseTopic {
                error_code: code::INVALID_REQUEST,
                name: Some(name),
                ..Default::default()
            })
            .collect();
        let response = DescribeTopicPartitionsResponse { topics, ..Default::default() };
        return plan(answer(&at.header, KafkaResponse::DescribeTopicPartitions(response)), Vec::new());
    }
    let asked: Vec<String> = names.iter().filter(|n| kafka_name_ok(n)).cloned().collect();
    let request = MetadataRequest {
        names: if listing {
            Vec::new()
        } else if asked.is_empty() {
            vec![String::new()]
        } else {
            asked.clone()
        },
    };
    let known = crate::client::metadata(&request, at.view, at.groups, (at.principal, at.host));
    let topic_of = |res: &lotse_proto::ResourceMetadata| {
        res.error == ErrorCode::NONE && res.kind == kind::STREAM && res.tenant == tenant && kafka_name_ok(&res.name)
    };
    if listing {
        names = known.resources.iter().filter(|res| topic_of(res)).map(|res| res.name.clone()).collect();
        names.sort();
        names.dedup();
    }
    let only = (!listing).then_some(asked.as_slice());
    let (elsewhere, in_sync, preferred) = (elsewhere(&at, only), in_sync(&at, only), preferred(&at, only));
    let mut remaining = r.response_partition_limit.clamp(1, MAX_PARTITIONS_PER_ANSWER);
    let mut out = DescribeTopicPartitionsResponse::default();
    let start = r.cursor.as_ref();
    for name in names.into_iter().filter(|n| start.is_none_or(|c| *n >= c.topic_name)) {
        if remaining == 0 {
            // The page ends where this topic begins, whether or not it is there.
            out.next_cursor = Some(Cursor { topic_name: name, partition_index: 0, ..Default::default() });
            break;
        }
        let found = known.resources.iter().find(|res| res.name == name);
        let error_code = match found {
            Some(res) if topic_of(res) => code::NONE,
            // This node's state may be behind (ADR 0145): ask again.
            Some(res) if res.error == ErrorCode::NOT_LEADER => code::LEADER_NOT_AVAILABLE,
            _ => code::UNKNOWN_TOPIC_OR_PARTITION,
        };
        let Some(res) = found.filter(|_| error_code == code::NONE) else {
            out.topics.push(DescribeTopicPartitionsResponseTopic {
                error_code,
                name: Some(name),
                ..Default::default()
            });
            continue;
        };
        let first = start.filter(|c| c.topic_name == name).map_or(0, |c| c.partition_index);
        let described = describe(res, &elsewhere, &in_sync, &preferred);
        let all: Vec<DescribeTopicPartitionsResponsePartition> = described
            .partitions
            .into_iter()
            .filter(|p| p.partition_index >= first)
            .map(|p| DescribeTopicPartitionsResponsePartition {
                error_code: p.error_code,
                partition_index: p.partition_index,
                leader_id: p.leader_id,
                leader_epoch: p.leader_epoch,
                replica_nodes: p.replica_nodes,
                isr_nodes: p.isr_nodes,
                eligible_leader_replicas: Some(Vec::new()),
                last_known_elr: Some(Vec::new()),
                offline_replicas: p.offline_replicas,
                ..Default::default()
            })
            .collect();
        let fits = usize::try_from(remaining).unwrap_or(0);
        let next = all.get(fits).map(|p| p.partition_index);
        let partitions: Vec<_> = all.into_iter().take(fits).collect();
        remaining -= i32::try_from(partitions.len()).unwrap_or(remaining);
        out.topics.push(DescribeTopicPartitionsResponseTopic {
            error_code: code::NONE,
            name: Some(name.clone()),
            topic_id: topic_id(res.resource_id),
            is_internal: name == crate::offsets_topic::PREFIX,
            partitions,
            ..Default::default()
        });
        if let Some(partition_index) = next {
            out.next_cursor = Some(Cursor { topic_name: name, partition_index, ..Default::default() });
            break;
        }
    }
    plan(answer(&at.header, KafkaResponse::DescribeTopicPartitions(out)), Vec::new())
}

/// `GetTelemetrySubscriptions`, version 0 (KIP-714): the client's instance id, a new one when it has none, and a
/// subscription that asks for no metrics, so the client pushes none and asks again after
/// [`TELEMETRY_PUSH_INTERVAL_MS`]. Lotse keeps no client metrics.
pub(super) fn get_telemetry_subscriptions<R: Runtime, S: StateMachine>(
    at: Translating<'_, R, S>,
    r: GetTelemetrySubscriptionsRequest,
) -> Plan {
    let client_instance_id = if r.client_instance_id == [0; 16] { new_instance_id(&at) } else { r.client_instance_id };
    let response = GetTelemetrySubscriptionsResponse {
        error_code: code::NONE,
        client_instance_id,
        subscription_id: 0,
        accepted_compression_types: Vec::new(),
        push_interval_ms: TELEMETRY_PUSH_INTERVAL_MS,
        telemetry_max_bytes: TELEMETRY_MAX_BYTES,
        delta_temporality: false,
        requested_metrics: Vec::new(),
        ..Default::default()
    };
    plan(answer(&at.header, KafkaResponse::GetTelemetrySubscriptions(response)), Vec::new())
}

/// A client instance id: 16 random bytes marked as a UUID of version 4, never Kafka's zero id.
fn new_instance_id<R: Runtime, S: StateMachine>(at: &Translating<'_, R, S>) -> [u8; 16] {
    let (a, b) = match at.random {
        Some(random) => (random(), random()),
        // Unit tests have no random source: any id that is not zero.
        None => (u64::from(at.header.correlation_id as u32), 1),
    };
    let mut id = [0u8; 16];
    id[..8].copy_from_slice(&a.to_le_bytes());
    id[8..].copy_from_slice(&b.to_le_bytes());
    id[6] = (id[6] & 0x0f) | 0x40;
    id[8] = (id[8] & 0x3f) | 0x80;
    id
}

/// `PushTelemetry`, version 0: taken and dropped; Lotse keeps no client metrics.
pub(super) fn push_telemetry<R: Runtime, S: StateMachine>(at: Translating<'_, R, S>, _r: PushTelemetryRequest) -> Plan {
    let response = PushTelemetryResponse { error_code: code::NONE, ..Default::default() };
    plan(answer(&at.header, KafkaResponse::PushTelemetry(response)), Vec::new())
}

/// `ListConfigResources`, versions 0 and 1: Kafka's `DESCRIBE_CONFIGS` on the Cluster resource (a role that sees the
/// whole tenant, or an ACL), else `CLUSTER_AUTHORIZATION_FAILED`, audited. The resources whose configs Lotse answers
/// in `DescribeConfigs`, in Kafka's order: the listener tenant's groups that hold group configs and the principal may
/// describe the configs of (Kafka's `groupConfigManager.groupIds()`), then its topics the principal may see. Version 0
/// asks for client metrics resources only, which Lotse has none of; version 1 for the types it names (all for none),
/// and a type Kafka does not have is `UNSUPPORTED_VERSION`.
pub(super) fn list_config_resources<R: Runtime, S: StateMachine>(
    at: Translating<'_, R, S>,
    r: ListConfigResourcesRequest,
) -> Plan {
    let refused = || {
        KafkaResponse::ListConfigResources(ListConfigResourcesResponse {
            error_code: code::CLUSTER_AUTHORIZATION_FAILED,
            ..Default::default()
        })
    };
    if let Some(plan) = at.on_cluster(AclOperation::DescribeConfigs, "DescribeConfigs", refused) {
        return plan;
    }
    use config_type::*;
    let known = [TOPIC, BROKER, BROKER_LOGGER, CLIENT_METRICS, GROUP];
    let types: Vec<i8> = if at.header.api_version == 0 {
        vec![CLIENT_METRICS]
    } else if r.resource_types.is_empty() {
        known.to_vec()
    } else {
        r.resource_types
    };
    let response = if types.iter().any(|t| !known.contains(t)) {
        ListConfigResourcesResponse { error_code: code::UNSUPPORTED_VERSION, ..Default::default() }
    } else {
        let mut config_resources = Vec::new();
        if types.contains(&GROUP) {
            let tenant = at.listener.tenant.as_str();
            // Left out, as a topic the principal may not see is: a group whose configs it may not describe.
            let may_describe = |g: &str| {
                let asked =
                    lotse_proto::DescribeGroupConfigsRequest { groups: vec![g.to_string()], tenant: tenant.into() };
                at.view.access.check(at.principal, at.host, &Request::DescribeGroupConfigs(asked)).is_ok()
            };
            let groups = at.state().into_iter().flat_map(|s| s.configured_groups(tenant)).filter(|g| may_describe(g));
            config_resources.extend(groups.map(|g| ConfigResource {
                resource_name: g.to_string(),
                resource_type: GROUP,
                ..Default::default()
            }));
        }
        if types.contains(&TOPIC) {
            config_resources.extend(at.visible_streams().into_iter().map(|s| ConfigResource {
                resource_name: s.name.clone(),
                resource_type: TOPIC,
                ..Default::default()
            }));
        }
        ListConfigResourcesResponse { config_resources, ..Default::default() }
    };
    plan(answer(&at.header, KafkaResponse::ListConfigResources(response)), Vec::new())
}
