//! Kafka's transaction requests (ADR 0155): each checked here as Kafka's broker checks it, then run on the
//! coordinator group's leader as the native request it maps to, with a [`KafkaTxn`] beside it that names the API and
//! version ([`Clients::kafka_txn`]); the native answer becomes Kafka's in [`TxnCtx`].
//!
//! Every request checks the transactional id itself, as `KafkaApis` does, since `FindCoordinator` asks only for
//! `DESCRIBE` on it (ADR 0154): `WRITE`, which the producer role grants with the binding's prefix (ADR 0062), a
//! refusal audited as denied in the listener's tenant. While cluster version 0.4 is in force every one is refused
//! with `UNSUPPORTED_VERSION` and nothing is written, as group requests are, and while this node's metadata view may be
//! behind with `COORDINATOR_LOAD_IN_PROGRESS`, which clients retry (ADR 0164). On any node but the coordinator group's
//! leader a request is `NOT_COORDINATOR`, on the leader before it applied an entry of its term
//! `COORDINATOR_LOAD_IN_PROGRESS`.
//!
//! So far it answers `InitProducerId` with a transactional id, which the native coordinator decides with Kafka's rules
//! (`init_step`): a new producer id once the epoch reaches 32,766, and the id and epoch a client holds checked as
//! KIP-360 says; Kafka's transaction version 1: `AddPartitionsToTxn` versions 0 to 3 (each topic's `WRITE`
//! checked first, and nothing added when one fails) and `EndTxn` versions 0 to 4, decided at the same epoch
//! (`end_step_v1`); and version 2: `EndTxn` version 5, which raises the epoch at every decision and names the producer
//! id and epoch of the next transaction (`end_step_v2`), its partitions added by their leaders as they take the
//! producer's first batch (`VerifyTxn` with `add`). An unknown transactional id or another producer id is Kafka's
//! `INVALID_PRODUCER_ID_MAPPING`, which the native answer has no code for: [`Clients::kafka_txn`] answers it before
//! the native handler runs.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use lotse_kafka::frame::{self, KafkaResponse, RequestHeader};
use lotse_kafka::messages::add_partitions_to_txn_response::{
    AddPartitionsToTxnPartitionResult, AddPartitionsToTxnTopicResult,
};
use lotse_kafka::messages::txn_offset_commit_response::{
    TxnOffsetCommitResponsePartition, TxnOffsetCommitResponseTopic,
};
use lotse_kafka::messages::{
    AddOffsetsToTxnRequest, AddOffsetsToTxnResponse, AddPartitionsToTxnRequest, AddPartitionsToTxnResponse,
    EndTxnRequest, EndTxnResponse, InitProducerIdRequest, InitProducerIdResponse, TxnOffsetCommitRequest,
    TxnOffsetCommitResponse,
};
use lotse_proto::{
    ErrorCode, InitProducerRequest, MetadataRequest, NO_OFFSET, OffsetCommitPartition, OffsetCommitResource, Request,
    Response, TxnResource, kind,
};
use lotse_raft::Role;
use lotse_rt::Runtime;

use super::groups::{MAX_METADATA_BYTES, Named, group_refusal, known_of, resolve};
use super::{KafkaCtx, Plan, Reply, Then, Translating, code, kafka_error, unseen_code};
use crate::client::coord::{Busy, EndStep, KafkaInit, KafkaTxn, TxnRefusal, end_step_v1, end_step_v2, txn_refusal};
use crate::client::groups::KafkaCommitter;
use crate::client::{Clients, ClusterView, Outbox};
use crate::coordinator::{Phase, TxnMeta};
use crate::groups::Tp;
use crate::replica::{Replica, StateMachine};
use crate::throttle::millis;
use crate::wire::GroupId;

/// Kafka's API keys of the transaction requests.
const INIT_PRODUCER_ID: i16 = 22;
const ADD_PARTITIONS_TO_TXN: i16 = 24;
const ADD_OFFSETS_TO_TXN: i16 = 25;
const END_TXN: i16 = 26;
const TXN_OFFSET_COMMIT: i16 = 28;

/// Kafka's `transaction.max.timeout.ms` default: the longest transaction timeout a producer may ask for.
const MAX_TIMEOUT_MS: i32 = 900_000;

/// Kafka's code for a fenced producer epoch in the answer to `api_key` at `version`: `PRODUCER_FENCED` from the
/// versions that have it (KIP-588: `InitProducerId` 4, `AddPartitionsToTxn`, `AddOffsetsToTxn` and `EndTxn` 2), and
/// `INVALID_PRODUCER_EPOCH` before, and always for `TxnOffsetCommit`, as Kafka's coordinators answer.
fn fenced_code(api_key: i16, version: i16) -> i16 {
    let since = match api_key {
        INIT_PRODUCER_ID => 4,
        ADD_PARTITIONS_TO_TXN | ADD_OFFSETS_TO_TXN | END_TXN => 2,
        _ => return code::INVALID_PRODUCER_EPOCH,
    };
    if version >= since { code::PRODUCER_FENCED } else { code::INVALID_PRODUCER_EPOCH }
}

/// Kafka's code for the native answer `native` of the coordinator to a Kafka transaction request (`api_key` at
/// `version`): a fenced epoch by version ([`fenced_code`]), `NOT_COORDINATOR` for a leader that lost its place,
/// `COORDINATOR_LOAD_IN_PROGRESS` for a coordinator not ready to write (natively `COORDINATOR_NOT_AVAILABLE`: not yet
/// loaded, or a record whose form the cluster version does not have yet), and, as Kafka's `TransactionStateManager`
/// answers a log write that timed out, `COORDINATOR_NOT_AVAILABLE` for a record that did not commit in time; clients
/// retry all three. A record too long for the group is `UNKNOWN_SERVER_ERROR`, as that manager answers a log write
/// refused for its size. Everything else from the one table, [`kafka_error`].
pub(super) fn txn_code(native: ErrorCode, api_key: i16, version: i16) -> i16 {
    match native {
        ErrorCode::PRODUCER_FENCED if api_key == TXN_OFFSET_COMMIT => code::INVALID_PRODUCER_EPOCH,
        ErrorCode::PRODUCER_FENCED => fenced_code(api_key, version),
        ErrorCode::NOT_LEADER => code::NOT_COORDINATOR,
        ErrorCode::COORDINATOR_NOT_AVAILABLE => code::COORDINATOR_LOAD_IN_PROGRESS,
        ErrorCode::REQUEST_TIMED_OUT => code::COORDINATOR_NOT_AVAILABLE,
        // A record longer than the group takes, as Kafka's `TransactionStateManager` answers a transaction log append
        // refused for its size.
        ErrorCode::MESSAGE_TOO_LARGE => code::UNKNOWN_SERVER_ERROR,
        other => kafka_error(other, code::TRANSACTIONAL_ID_AUTHORIZATION_FAILED),
    }
}

/// Kafka's code for a refusal of the shared check ([`crate::client::coord::txn_refusal`]): an unknown transactional
/// id or another producer id is `INVALID_PRODUCER_ID_MAPPING`, another epoch fenced by version, a change in flight
/// `CONCURRENT_TRANSACTIONS`.
pub(super) fn refusal_code(r: TxnRefusal, api_key: i16, version: i16) -> i16 {
    match r {
        TxnRefusal::UnknownId | TxnRefusal::OtherProducer => code::INVALID_PRODUCER_ID_MAPPING,
        TxnRefusal::Fenced => txn_code(ErrorCode::PRODUCER_FENCED, api_key, version),
        TxnRefusal::Concurrent => code::CONCURRENT_TRANSACTIONS,
    }
}

/// A Kafka transaction request checked by the translation, for the coordinator's leader to run.
pub(crate) struct KafkaTxnCall {
    pub(crate) header: RequestHeader,
    /// The listener's tenant, which the transactional id lives in.
    pub(crate) tenant: String,
    /// The native request of the same meaning, as the principal sent it: its ids are not the coordinator's keys yet.
    pub(crate) request: Request,
    /// Which request and version it came as.
    pub(crate) txn: KafkaTxn,
    /// `InitProducerId`: the producer id and epoch the client holds.
    pub(crate) expected: Option<(u64, u16)>,
    /// The request named a negative producer epoch, which no producer holds: fenced once the producer id is checked,
    /// as Kafka's coordinator checks the id first. The native request carries epoch 0 in its place.
    pub(crate) negative_epoch: bool,
    /// `TxnOffsetCommit`: who commits, checked against the group on the coordinator's leader.
    pub(crate) committer: Option<KafkaCommitter>,
    /// How the native answer becomes Kafka's.
    pub(crate) ctx: TxnCtx,
}

/// What the answer to a Kafka transaction request needs.
pub(crate) enum TxnCtx {
    /// `InitProducerId`.
    Init(RequestHeader),
    /// `AddPartitionsToTxn` versions 0 to 3: each topic as asked, with its native resource id, and its partitions.
    Add(RequestHeader, Vec<(String, u64, Vec<i32>)>),
    /// `EndTxn`.
    End(RequestHeader),
    /// `AddOffsetsToTxn`.
    AddOffsets(RequestHeader),
    /// `TxnOffsetCommit`: each topic as asked, with its native resource id, and its partitions.
    Commit(RequestHeader, Vec<CommitTopic>),
}

/// A topic of a `TxnOffsetCommit` as checked: its name and id as asked, its native resource id (0 for one refused),
/// and each partition with the code the translation decided, `None` for one the coordinator writes.
pub(crate) type CommitTopic = (String, [u8; 16], u64, Vec<(i32, Option<i16>)>);

impl TxnCtx {
    fn header(&self) -> &RequestHeader {
        match self {
            TxnCtx::Init(h) | TxnCtx::Add(h, _) | TxnCtx::End(h) | TxnCtx::AddOffsets(h) | TxnCtx::Commit(h, _) => h,
        }
    }

    /// Kafka's answer with only an error: every partition's, for `AddPartitionsToTxn`.
    fn refused(&self, error_code: i16) -> Reply {
        match self {
            TxnCtx::Init(header) => init_answer(header, Err(error_code)),
            TxnCtx::Add(header, topics) => {
                let results = topics.iter().map(|(name, _, ps)| (name.clone(), ps.iter().map(|p| (*p, error_code))));
                add_answer(header, results.map(|(n, ps)| (n, ps.collect())).collect())
            }
            TxnCtx::End(header) => end_answer(header, error_code, None),
            TxnCtx::AddOffsets(header) => add_offsets_answer(header, error_code),
            TxnCtx::Commit(header, topics) => commit_answer(header, topics, |_, _| error_code),
        }
    }

    /// Kafka's answer to the native `response`.
    pub(crate) fn answer(self, response: &Response) -> Reply {
        let header = self.header();
        let (api_key, version) = (header.api_key, header.api_version);
        match (&self, response) {
            (TxnCtx::Init(header), Response::InitProducer(r)) if r.error == ErrorCode::NONE => {
                init_answer(header, Ok((r.producer_id, r.producer_epoch)))
            }
            (TxnCtx::Init(_), Response::InitProducer(r)) => self.refused(txn_code(r.error, api_key, version)),
            (TxnCtx::Add(header, topics), Response::AddPartitionsToTxn(r)) => {
                let code_of = |resource_id: u64, partition: i32| {
                    let native = r
                        .resources
                        .iter()
                        .filter(|x| x.resource_id == resource_id)
                        .flat_map(|x| x.partitions.iter())
                        .find(|p| i64::from(p.partition) == i64::from(partition))
                        .map_or(ErrorCode::NONE, |p| p.error);
                    txn_code(native, api_key, version)
                };
                let results = topics
                    .iter()
                    .map(|(name, id, ps)| (name.clone(), ps.iter().map(|p| (*p, code_of(*id, *p))).collect()))
                    .collect();
                add_answer(header, results)
            }
            (TxnCtx::End(header), Response::EndTxn(r)) if r.error == ErrorCode::NONE => {
                end_answer(header, code::NONE, Some((r.producer_id, r.producer_epoch)))
            }
            (TxnCtx::End(header), Response::EndTxn(r)) => end_answer(header, txn_code(r.error, api_key, version), None),
            (TxnCtx::AddOffsets(header), Response::Outcome(r)) => {
                add_offsets_answer(header, txn_code(r.error, api_key, version))
            }
            (TxnCtx::Commit(header, topics), Response::CommitOffsets(r)) => {
                let code_of = |resource_id: u64, partition: i32| {
                    let native = r
                        .resources
                        .iter()
                        .filter(|x| x.resource_id == resource_id)
                        .flat_map(|x| x.partitions.iter())
                        .find(|p| i64::from(p.partition) == i64::from(partition))
                        .map_or(ErrorCode::NONE, |p| p.error);
                    txn_code(native, api_key, version)
                };
                commit_answer(header, topics, code_of)
            }
            (_, other) => match super::refusal(other) {
                Some((native, _)) => self.refused(txn_code(native, api_key, version)),
                None => self.refused(code::UNKNOWN_SERVER_ERROR),
            },
        }
    }
}

/// Kafka's `InitProducerId` answer: the id and epoch, or the code with −1 for both, as Kafka writes a refusal.
fn init_answer(header: &RequestHeader, result: Result<(u64, u16), i16>) -> Reply {
    let response = match result {
        Ok((id, epoch)) => InitProducerIdResponse {
            producer_id: i64::try_from(id).unwrap_or(i64::MAX),
            // Kafka's rule keeps it at or below 32,767 (`KAFKA_EPOCH_LIMIT`).
            producer_epoch: i16::try_from(epoch).unwrap_or(i16::MAX),
            ..Default::default()
        },
        Err(error_code) => {
            InitProducerIdResponse { error_code, producer_id: -1, producer_epoch: -1, ..Default::default() }
        }
    };
    Reply::Frame(frame::encode_response(header, &KafkaResponse::InitProducerId(response)))
}

/// Kafka's `AddPartitionsToTxn` answer of versions 0 to 3: each topic's partitions with their codes.
fn add_answer(header: &RequestHeader, topics: Vec<(String, Vec<(i32, i16)>)>) -> Reply {
    let response = AddPartitionsToTxnResponse {
        results_by_topic_v3_and_below: topics
            .into_iter()
            .map(|(name, partitions)| AddPartitionsToTxnTopicResult {
                name,
                results_by_partition: partitions
                    .into_iter()
                    .map(|(partition_index, partition_error_code)| AddPartitionsToTxnPartitionResult {
                        partition_index,
                        partition_error_code,
                        ..Default::default()
                    })
                    .collect(),
                ..Default::default()
            })
            .collect(),
        ..Default::default()
    };
    Reply::Frame(frame::encode_response(header, &KafkaResponse::AddPartitionsToTxn(response)))
}

/// Kafka's `AddOffsetsToTxn` answer.
fn add_offsets_answer(header: &RequestHeader, error_code: i16) -> Reply {
    let response = AddOffsetsToTxnResponse { error_code, ..Default::default() };
    Reply::Frame(frame::encode_response(header, &KafkaResponse::AddOffsetsToTxn(response)))
}

/// Kafka's `TxnOffsetCommit` answer: every partition as asked, with the code the translation decided or, for one
/// the coordinator was to write, `code` of its resource id and index. Topics by name below version 6 and by id
/// from it, as the encoder writes the field of the version.
fn commit_answer(header: &RequestHeader, topics: &[CommitTopic], code: impl Fn(u64, i32) -> i16) -> Reply {
    let topics = topics
        .iter()
        .map(|(name, topic_id, resource_id, partitions)| TxnOffsetCommitResponseTopic {
            name: name.clone(),
            topic_id: *topic_id,
            partitions: partitions
                .iter()
                .map(|&(partition_index, decided)| TxnOffsetCommitResponsePartition {
                    partition_index,
                    error_code: decided.unwrap_or_else(|| code(*resource_id, partition_index)),
                    ..Default::default()
                })
                .collect(),
            ..Default::default()
        })
        .collect();
    let response = TxnOffsetCommitResponse { throttle_time_ms: 0, topics, ..Default::default() };
    Reply::Frame(frame::encode_response(header, &KafkaResponse::TxnOffsetCommit(response)))
}

/// Kafka's `EndTxn` answer: the code and, from version 5 when it is `NONE`, the producer id and epoch of the next
/// transaction (`producer`); otherwise −1 for both, as Kafka's coordinator writes them for a refusal and for
/// transaction version 1, and versions below 5 do not carry them.
fn end_answer(header: &RequestHeader, error_code: i16, producer: Option<(u64, u16)>) -> Reply {
    let (producer_id, producer_epoch) = match producer {
        Some((id, epoch)) if header.api_version >= 5 => {
            // Kafka's rule keeps the epoch at or below 32,767 (`KAFKA_EPOCH_LIMIT`).
            (i64::try_from(id).unwrap_or(i64::MAX), i16::try_from(epoch).unwrap_or(i16::MAX))
        }
        _ => (-1, -1),
    };
    let response = EndTxnResponse { error_code, producer_id, producer_epoch, ..Default::default() };
    Reply::Frame(frame::encode_response(header, &KafkaResponse::EndTxn(response)))
}

/// `InitProducerId` with a transactional id, versions 0 to 5, checked in Kafka's order: `WRITE` on the id
/// (`TRANSACTIONAL_ID_AUTHORIZATION_FAILED`, audited), the id and epoch held both −1 or neither, an empty id
/// (`INVALID_REQUEST`), the timeout (`INVALID_TRANSACTION_TIMEOUT` at or below 0 and above 900,000 ms), and
/// `UNSUPPORTED_VERSION` while 0.4 is in force; then the coordinator.
pub(super) fn init_producer_id_txn<R: Runtime, S: StateMachine>(
    at: Translating<'_, R, S>,
    r: InitProducerIdRequest,
) -> Plan {
    let tenant = at.listener.tenant.clone();
    let txn_id = r.transactional_id.clone().unwrap_or_default();
    let native = InitProducerRequest {
        txn_id: Some(txn_id.clone()),
        tenant: tenant.clone(),
        txn_timeout_ms: u32::try_from(r.transaction_timeout_ms).unwrap_or(0),
    };
    let ctx = TxnCtx::Init(at.header.clone());
    let refuse = |error_code, denied| Plan { side: Vec::new(), then: Then::Answer(ctx.refused(error_code)), denied };
    let request = Request::InitProducer(native);
    if at.view.access.check(at.principal, at.host, &request).is_err() {
        return refuse(code::TRANSACTIONAL_ID_AUTHORIZATION_FAILED, vec![request]);
    }
    let expected = match (r.producer_id, r.producer_epoch) {
        (-1, -1) => None,
        (id, epoch) => match (u64::try_from(id), u16::try_from(epoch)) {
            (Ok(id), Ok(epoch)) => Some((id, epoch)),
            // One of them −1 and not the other, as Kafka's broker refuses it; or no id or epoch there can be.
            _ => return refuse(code::INVALID_REQUEST, Vec::new()),
        },
    };
    if txn_id.is_empty() || txn_id.contains('\0') {
        return refuse(code::INVALID_REQUEST, Vec::new());
    }
    if !(1..=MAX_TIMEOUT_MS).contains(&r.transaction_timeout_ms) {
        return refuse(code::INVALID_TRANSACTION_TIMEOUT, Vec::new());
    }
    if let Some(code) = at.coordinator_too_early() {
        return refuse(code, Vec::new());
    }
    let txn = KafkaTxn { api_key: at.header.api_key, version: at.header.api_version };
    let call = KafkaTxnCall {
        header: at.header.clone(),
        tenant,
        request,
        txn,
        expected,
        negative_epoch: false,
        committer: None,
        ctx,
    };
    Plan { side: Vec::new(), then: Then::Txn(Box::new(call)), denied: Vec::new() }
}

/// The producer id and epoch a Kafka transaction request names, or `INVALID_PRODUCER_ID_MAPPING` for a negative id,
/// which no transactional id holds, as Kafka's coordinator finds none. A negative epoch is never the current one, but
/// Kafka's coordinator checks the producer id first, so it is `None` here and refused as fenced only after the id
/// ([`Clients::kafka_txn`]).
fn producer_of(producer_id: i64, epoch: i16) -> Result<(u64, Option<u16>), i16> {
    let id = u64::try_from(producer_id).map_err(|_| code::INVALID_PRODUCER_ID_MAPPING)?;
    Ok((id, u16::try_from(epoch).ok()))
}

/// A topic of `AddPartitionsToTxn` as checked: its name, its resource id, and its partitions, each with the code it
/// failed with (`None`: none).
type Checked = (String, u64, Vec<(i32, Option<i16>)>);

/// `AddPartitionsToTxn`. Versions 4 and 5, which only brokers send (KIP-890's verification), are refused with
/// `CLUSTER_AUTHORIZATION_FAILED` at the top level, as Kafka answers a client without `CLUSTER_ACTION`, and audited.
/// Versions 0 to 3 are checked in `KafkaApis`' order: `WRITE` on the transactional id
/// (`TRANSACTIONAL_ID_AUTHORIZATION_FAILED` for every partition, audited); then `WRITE` on each topic, a topic the
/// principal may see but not write `TOPIC_AUTHORIZATION_FAILED` (audited), one it may not see or that does not exist,
/// and a partition the topic does not have, `UNKNOWN_TOPIC_OR_PARTITION`, and when any partition failed every other
/// one `OPERATION_NOT_ATTEMPTED`, nothing added; then the coordinator's own checks: an empty id `INVALID_REQUEST`,
/// `UNSUPPORTED_VERSION` while 0.4 is in force, and the producer id and epoch ([`Clients::kafka_txn`]).
pub(super) fn add_partitions_to_txn<R: Runtime, S: StateMachine>(
    at: Translating<'_, R, S>,
    r: AddPartitionsToTxnRequest,
) -> Plan {
    let tenant = at.listener.tenant.clone();
    let (api_key, version) = (at.header.api_key, at.header.api_version);
    let native = |txn_id: &str, producer: (u64, u16), resources| {
        Request::AddPartitionsToTxn(lotse_proto::AddPartitionsToTxnRequest {
            tenant: tenant.clone(),
            txn_id: txn_id.to_string(),
            producer_id: producer.0,
            producer_epoch: producer.1,
            resources,
        })
    };
    if version >= 4 {
        let response =
            AddPartitionsToTxnResponse { error_code: code::CLUSTER_AUTHORIZATION_FAILED, ..Default::default() };
        let reply = Reply::Frame(frame::encode_response(&at.header, &KafkaResponse::AddPartitionsToTxn(response)));
        let denied = r.transactions.iter().map(|t| native(&t.transactional_id, (0, 0), Vec::new())).collect();
        return Plan { side: Vec::new(), then: Then::Answer(reply), denied };
    }
    let txn_id = r.v3_and_below_transactional_id.clone();
    let asked: Vec<(String, Vec<i32>)> =
        r.v3_and_below_topics.iter().map(|t| (t.name.clone(), t.partitions.clone())).collect();
    let refuse_all = |error_code, denied| {
        let ctx = TxnCtx::Add(at.header.clone(), asked.iter().map(|(n, ps)| (n.clone(), 0, ps.clone())).collect());
        Plan { side: Vec::new(), then: Then::Answer(ctx.refused(error_code)), denied }
    };
    let txn_probe = native(&txn_id, (0, 0), Vec::new());
    if at.view.access.check(at.principal, at.host, &txn_probe).is_err() {
        return refuse_all(code::TRANSACTIONAL_ID_AUTHORIZATION_FAILED, vec![txn_probe]);
    }
    // What the principal may see of the topics: one it may not is unknown to it (ADR 0039).
    let names: BTreeSet<String> = asked.iter().map(|(n, _)| n.clone()).collect();
    let known = crate::client::metadata(
        &MetadataRequest { names: if names.is_empty() { vec![String::new()] } else { names.into_iter().collect() } },
        at.view,
        at.groups,
        (at.principal, at.host),
    );
    let mut denied = Vec::new();
    let mut failed = false;
    let mut checked: Vec<Checked> = Vec::new();
    for (name, partitions) in &asked {
        let res = known
            .resources
            .iter()
            .find(|x| &x.name == name && x.error == ErrorCode::NONE && x.kind == kind::STREAM && x.tenant == tenant);
        let (resource_id, topic_code) = match res {
            Some(x) => {
                let probe =
                    native(&txn_id, (0, 0), vec![TxnResource { resource_id: x.resource_id, partitions: Vec::new() }]);
                match at.view.access.check(at.principal, at.host, &probe) {
                    Ok(()) => (x.resource_id, None),
                    Err(_) => {
                        denied.push(probe);
                        (x.resource_id, Some(code::TOPIC_AUTHORIZATION_FAILED))
                    }
                }
            }
            None => (
                0,
                Some(unseen_code(
                    at.view.access,
                    at.principal,
                    at.host,
                    &tenant,
                    name,
                    code::UNKNOWN_TOPIC_OR_PARTITION,
                )),
            ),
        };
        let count = res.map_or(0, |x| x.partitions.len());
        let codes: Vec<(i32, Option<i16>)> = partitions
            .iter()
            .map(|p| {
                let exists = usize::try_from(*p).is_ok_and(|i| i < count);
                (*p, topic_code.or((!exists).then_some(code::UNKNOWN_TOPIC_OR_PARTITION)))
            })
            .collect();
        failed |= codes.iter().any(|(_, c)| c.is_some());
        checked.push((name.clone(), resource_id, codes));
    }
    if failed {
        let results = checked
            .into_iter()
            .map(|(name, _, ps)| {
                (name, ps.into_iter().map(|(p, c)| (p, c.unwrap_or(code::OPERATION_NOT_ATTEMPTED))).collect())
            })
            .collect();
        return Plan { side: Vec::new(), then: Then::Answer(add_answer(&at.header, results)), denied };
    }
    if txn_id.is_empty() || txn_id.contains('\0') {
        return refuse_all(code::INVALID_REQUEST, Vec::new());
    }
    if let Some(code) = at.coordinator_too_early() {
        return refuse_all(code, Vec::new());
    }
    let (producer_id, epoch) = match producer_of(r.v3_and_below_producer_id, r.v3_and_below_producer_epoch) {
        Ok(p) => p,
        Err(error_code) => return refuse_all(error_code, Vec::new()),
    };
    let mut resources: BTreeMap<u64, BTreeSet<u32>> = BTreeMap::new();
    for (_, id, ps) in &checked {
        // Every partition was checked to exist, so none is negative.
        resources.entry(*id).or_default().extend(ps.iter().filter_map(|(p, _)| u32::try_from(*p).ok()));
    }
    let resources = resources
        .into_iter()
        .map(|(resource_id, ps)| TxnResource { resource_id, partitions: ps.into_iter().collect() })
        .collect();
    let topics = checked.into_iter().map(|(n, id, ps)| (n, id, ps.into_iter().map(|(p, _)| p).collect())).collect();
    let ctx = TxnCtx::Add(at.header.clone(), topics);
    let txn = KafkaTxn { api_key, version };
    let request = native(&txn_id, (producer_id, epoch.unwrap_or(0)), resources);
    let negative_epoch = epoch.is_none();
    let call = KafkaTxnCall {
        header: at.header.clone(),
        tenant,
        request,
        txn,
        expected: None,
        negative_epoch,
        committer: None,
        ctx,
    };
    Plan { side: Vec::new(), then: Then::Txn(Box::new(call)), denied }
}

/// `EndTxn`, checked in Kafka's order: `WRITE` on the transactional id (`TRANSACTIONAL_ID_AUTHORIZATION_FAILED`,
/// audited), an empty id `INVALID_REQUEST`, `UNSUPPORTED_VERSION` while 0.4 is in force, the producer id; then the
/// coordinator decides versions 0 to 4 at the same epoch ([`end_step_v1`]) and version 5, transaction version 2, with
/// a raised epoch ([`end_step_v2`]), which Lotse advertises with the finalized feature `transaction.version` 2.
pub(super) fn end_txn<R: Runtime, S: StateMachine>(at: Translating<'_, R, S>, r: EndTxnRequest) -> Plan {
    let tenant = at.listener.tenant.clone();
    let (api_key, version) = (at.header.api_key, at.header.api_version);
    let ctx = TxnCtx::End(at.header.clone());
    let refuse = |error_code, denied| Plan { side: Vec::new(), then: Then::Answer(ctx.refused(error_code)), denied };
    let native = |producer: (u64, u16)| {
        Request::EndTxn(lotse_proto::EndTxnRequest {
            tenant: tenant.clone(),
            txn_id: r.transactional_id.clone(),
            producer_id: producer.0,
            producer_epoch: producer.1,
            commit: r.committed,
        })
    };
    let probe = native((0, 0));
    if at.view.access.check(at.principal, at.host, &probe).is_err() {
        return refuse(code::TRANSACTIONAL_ID_AUTHORIZATION_FAILED, vec![probe]);
    }
    if r.transactional_id.is_empty() || r.transactional_id.contains('\0') {
        return refuse(code::INVALID_REQUEST, Vec::new());
    }
    if let Some(code) = at.coordinator_too_early() {
        return refuse(code, Vec::new());
    }
    let (producer_id, epoch) = match producer_of(r.producer_id, r.producer_epoch) {
        Ok(p) => p,
        Err(error_code) => return refuse(error_code, Vec::new()),
    };
    let txn = KafkaTxn { api_key, version };
    let request = native((producer_id, epoch.unwrap_or(0)));
    let negative_epoch = epoch.is_none();
    let call = KafkaTxnCall {
        header: at.header.clone(),
        tenant,
        request,
        txn,
        expected: None,
        negative_epoch,
        committer: None,
        ctx,
    };
    Plan { side: Vec::new(), then: Then::Txn(Box::new(call)), denied: Vec::new() }
}

/// Whether `principal` may write the transactional id `txn_id` of the listener's tenant (Kafka's `WRITE` on it, the
/// producer role with the binding's prefix, ADR 0062): the access check of an `EndTxn`, which asks exactly that.
fn writes_txn_id<R: Runtime, S: StateMachine>(at: &Translating<'_, R, S>, txn_id: &str) -> bool {
    let probe = Request::EndTxn(lotse_proto::EndTxnRequest {
        tenant: at.listener.tenant.clone(),
        txn_id: txn_id.to_string(),
        producer_id: 0,
        producer_epoch: 0,
        commit: false,
    });
    at.view.access.check(at.principal, at.host, &probe).is_ok()
}

/// `AddOffsetsToTxn`, versions 0 to 4, checked in `KafkaApis`' order: `WRITE` on the transactional id
/// (`TRANSACTIONAL_ID_AUTHORIZATION_FAILED`), `READ` on the group (`GROUP_AUTHORIZATION_FAILED`, and
/// `INVALID_GROUP_ID` for an id no group can have), each refusal audited; then an empty transactional id
/// `INVALID_REQUEST`, `UNSUPPORTED_VERSION` while 0.4 is in force, and the producer id and epoch on the coordinator
/// ([`Clients::kafka_txn`]), which turns an `Empty` or completed transaction into an ongoing one with no partitions, as
/// Kafka's adding of the group's offsets partition does, and answers an ongoing one at once.
pub(super) fn add_offsets_to_txn<R: Runtime, S: StateMachine>(
    at: Translating<'_, R, S>,
    r: AddOffsetsToTxnRequest,
) -> Plan {
    let tenant = at.listener.tenant.clone();
    let (api_key, version) = (at.header.api_key, at.header.api_version);
    let ctx = TxnCtx::AddOffsets(at.header.clone());
    let native = |producer: (u64, u16)| {
        Request::AddOffsetsToTxn(lotse_proto::AddOffsetsToTxnRequest {
            txn_id: r.transactional_id.clone(),
            tenant: tenant.clone(),
            producer_id: producer.0,
            producer_epoch: producer.1,
            group_id: r.group_id.clone(),
            member_id: String::new(),
            member_epoch: -1,
            resources: Vec::new(),
        })
    };
    let refuse = |error_code, denied| Plan { side: Vec::new(), then: Then::Answer(ctx.refused(error_code)), denied };
    if !writes_txn_id(&at, &r.transactional_id) {
        return refuse(code::TRANSACTIONAL_ID_AUTHORIZATION_FAILED, vec![native((0, 0))]);
    }
    let mut denied = Vec::new();
    if let Some(error_code) = group_refusal(&at, &r.group_id, || native((0, 0)), &mut denied) {
        return refuse(error_code, denied);
    }
    if r.transactional_id.is_empty() || r.transactional_id.contains('\0') {
        return refuse(code::INVALID_REQUEST, Vec::new());
    }
    if let Some(code) = at.coordinator_too_early() {
        return refuse(code, Vec::new());
    }
    let (producer_id, epoch) = match producer_of(r.producer_id, r.producer_epoch) {
        Ok(p) => p,
        Err(error_code) => return refuse(error_code, Vec::new()),
    };
    let txn = KafkaTxn { api_key, version };
    let request = native((producer_id, epoch.unwrap_or(0)));
    let negative_epoch = epoch.is_none();
    let call = KafkaTxnCall {
        header: at.header.clone(),
        tenant,
        request,
        txn,
        expected: None,
        negative_epoch,
        committer: None,
        ctx,
    };
    Plan { side: Vec::new(), then: Then::Txn(Box::new(call)), denied: Vec::new() }
}

/// `TxnOffsetCommit`, versions 0 to 6, topics by name below version 6 and by id from it, checked in `KafkaApis`'
/// order: `WRITE` on the transactional id (`TRANSACTIONAL_ID_AUTHORIZATION_FAILED` for every partition), `READ` on
/// the group (`GROUP_AUTHORIZATION_FAILED`, `INVALID_GROUP_ID`), then each topic on its own: one the principal may
/// see but not read `TOPIC_AUTHORIZATION_FAILED`, one it may not see or that does not exist
/// `UNKNOWN_TOPIC_OR_PARTITION` (`UNKNOWN_TOPIC_ID` from version 6), a partition the topic does not have
/// `UNKNOWN_TOPIC_OR_PARTITION` and metadata over 4,096 bytes `OFFSET_METADATA_TOO_LARGE`, as part 2's
/// `OffsetCommit` (ADR 0154); every refusal of access audited. The rest goes to the coordinator: an empty
/// transactional id `INVALID_REQUEST`, `UNSUPPORTED_VERSION` while 0.4 is in force, then the producer id and epoch,
/// the transaction's state and the group ([`Clients::kafka_txn`]).
pub(super) fn txn_offset_commit<R: Runtime, S: StateMachine>(
    at: Translating<'_, R, S>,
    r: TxnOffsetCommitRequest,
) -> Plan {
    let tenant = at.listener.tenant.clone();
    let (api_key, version) = (at.header.api_key, at.header.api_version);
    let by_id = version >= 6;
    let native = |producer: (u64, u16), resources: Vec<OffsetCommitResource>| {
        Request::AddOffsetsToTxn(lotse_proto::AddOffsetsToTxnRequest {
            txn_id: r.transactional_id.clone(),
            tenant: tenant.clone(),
            producer_id: producer.0,
            producer_epoch: producer.1,
            group_id: r.group_id.clone(),
            member_id: r.member_id.clone(),
            member_epoch: r.generation_id_or_member_epoch,
            resources,
        })
    };
    let mut denied = Vec::new();
    let refused = if writes_txn_id(&at, &r.transactional_id) {
        group_refusal(&at, &r.group_id, || native((0, 0), Vec::new()), &mut denied)
    } else {
        denied.push(native((0, 0), Vec::new()));
        Some(code::TRANSACTIONAL_ID_AUTHORIZATION_FAILED)
    };
    let named: Vec<Named> = r.topics.iter().map(|t| Named { name: t.name.clone(), id: t.topic_id }).collect();
    let probe = |resource_id| native((0, 0), vec![OffsetCommitResource { resource_id, partitions: Vec::new() }]);
    // Refused as a whole: no topic looked up.
    let known = refused.is_none().then(|| known_of(&at, &named, by_id));
    let found = match &known {
        Some(known) => resolve(&at, &named, by_id, known, probe, &mut denied),
        None => Vec::new(),
    };
    let mut resources: BTreeMap<u64, Vec<OffsetCommitPartition>> = BTreeMap::new();
    let mut topics: Vec<CommitTopic> = Vec::new();
    for (i, t) in r.topics.iter().enumerate() {
        let topic = refused.map_or_else(|| found[i], Err);
        let resource_id = topic.map_or(0, |res| res.resource_id);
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
                            Some(partition) => {
                                // As part 2's `OffsetCommit`: no offset below 0, −1 kept as none.
                                resources.entry(res.resource_id).or_default().push(OffsetCommitPartition {
                                    partition,
                                    offset: u64::try_from(p.committed_offset).unwrap_or(NO_OFFSET),
                                    leader_term: u64::try_from(p.committed_leader_epoch).unwrap_or(0),
                                    metadata: p.committed_metadata.clone(),
                                });
                                None
                            }
                        }
                    }
                };
                (p.partition_index, decided)
            })
            .collect();
        topics.push((t.name.clone(), t.topic_id, resource_id, partitions));
    }
    let ctx = TxnCtx::Commit(at.header.clone(), topics);
    if resources.is_empty() {
        let reply = ctx.refused(code::NONE);
        return Plan { side: Vec::new(), then: Then::Answer(reply), denied };
    }
    let refuse = |error_code, denied| Plan { side: Vec::new(), then: Then::Answer(ctx.refused(error_code)), denied };
    if r.transactional_id.is_empty() || r.transactional_id.contains('\0') {
        return refuse(code::INVALID_REQUEST, denied);
    }
    if let Some(code) = at.coordinator_too_early() {
        return refuse(code, denied);
    }
    let (producer_id, epoch) = match producer_of(r.producer_id, r.producer_epoch) {
        Ok(p) => p,
        Err(error_code) => return refuse(error_code, denied),
    };
    let resources = resources
        .into_iter()
        .map(|(resource_id, partitions)| OffsetCommitResource { resource_id, partitions })
        .collect();
    let request = native((producer_id, epoch.unwrap_or(0)), resources);
    let committer = KafkaCommitter {
        member_id: r.member_id.clone(),
        instance_id: r.group_instance_id.clone(),
        generation: r.generation_id_or_member_epoch,
        version,
        transactional: true,
    };
    let call = KafkaTxnCall {
        header: at.header.clone(),
        tenant,
        request,
        txn: KafkaTxn { api_key, version },
        expected: None,
        negative_epoch: epoch.is_none(),
        committer: Some(committer),
        ctx,
    };
    Plan { side: Vec::new(), then: Then::Txn(Box::new(call)), denied }
}

/// Whether the transaction whose applied state is `meta` holds `group`'s offsets, as Kafka's transaction holds the
/// group's offsets partition: it is ongoing and `AddOffsetsToTxn` added the group, or it records no groups
/// ([`TxnMeta::offset_groups`] `None`: a record of version 2 or 3, or a transaction opened natively or before cluster
/// version 0.5), which holds any group while it is ongoing, as before (ADR 0155).
pub(in crate::client) fn holds_offsets_of(meta: Option<&TxnMeta>, group: &str) -> bool {
    meta.is_some_and(|m| {
        m.phase == Phase::Ongoing && m.offset_groups.as_ref().is_none_or(|added| added.contains(group))
    })
}

/// Kafka's refusal when this node cannot coordinate: `NOT_COORDINATOR` on any node but the coordinator group's
/// leader, `COORDINATOR_LOAD_IN_PROGRESS` on the leader before it applied an entry of its term.
pub(in crate::client) fn not_coordinating<R: Runtime, S: StateMachine>(
    view: &ClusterView<'_>,
    groups: &BTreeMap<GroupId, Replica<R, S>>,
) -> Option<i16> {
    let Some(replica) = view.coordinator.and_then(|g| groups.get(&g)) else { return Some(code::NOT_COORDINATOR) };
    let raft = replica.raft_ref();
    if raft.role() != Role::Leader {
        return Some(code::NOT_COORDINATOR);
    }
    (raft.log().term_at(replica.applied()) != Some(raft.term())).then_some(code::COORDINATOR_LOAD_IN_PROGRESS)
}

impl Clients {
    /// What a Kafka `AddOffsetsToTxn` or `TxnOffsetCommit` (`committer`) for the transaction `req` names, whose
    /// applied state is `meta`, comes to once the producer id and epoch passed: `Some(NONE)` for an `AddOffsetsToTxn`
    /// of an ongoing transaction that holds the group already, which Kafka answers without a write; for a
    /// `TxnOffsetCommit` the group's check ([`Clients::kafka_commit_check`] as a transactional commit). `None`: write.
    ///
    /// A `TxnOffsetCommit` below version 5 (`txn` not of transaction version 2) is taken only while the transaction
    /// is ongoing and holds the group, as Kafka's version-1 verification (`AddPartitionsToTxnManager`) takes it only
    /// once `AddOffsetsToTxn` added the group's offsets partition: a late copy of an earlier transaction's commit at
    /// the same epoch must neither open a transaction holding its stale offsets nor join one that did not ask to
    /// commit that group's offsets (ADR 0155). A transaction that records no groups ([`TxnMeta::offset_groups`]
    /// `None`) holds any group while it is ongoing, as before. Refused with Kafka's codes for the request's version:
    /// `TRANSACTION_ABORTABLE` at version 4 (`GENERIC_ERROR_SUPPORTED`) and `INVALID_TXN_STATE` below it, which
    /// Kafka sends older clients in its place (`DEFAULT_ERROR`). From version 5 (transaction version 2) it adds the
    /// group itself.
    #[allow(clippy::too_many_arguments)]
    fn kafka_offsets_check<R: Runtime, S: StateMachine>(
        &mut self,
        req: &lotse_proto::AddOffsetsToTxnRequest,
        committer: Option<&KafkaCommitter>,
        meta: Option<&TxnMeta>,
        txn: KafkaTxn,
        view: &ClusterView<'_>,
        groups: &BTreeMap<GroupId, Replica<R, S>>,
    ) -> Option<i16> {
        let holds = holds_offsets_of(meta, &req.group_id);
        let Some(by) = committer else { return holds.then_some(code::NONE) };
        if !txn.tv2() && !holds {
            return Some(if txn.version >= 4 { code::TRANSACTION_ABORTABLE } else { code::INVALID_TXN_STATE });
        }
        // The classic groups of this term, which the check reads.
        if let Err(error_code) = self.classic_ready(view, groups) {
            return Some(error_code);
        }
        let Some(replica) = view.coordinator.and_then(|g| groups.get(&g)) else {
            return Some(code::NOT_COORDINATOR);
        };
        let tps: BTreeSet<Tp> =
            req.resources.iter().flat_map(|r| r.partitions.iter().map(move |p| (r.resource_id, p.partition))).collect();
        let state = replica.coordinator().groups();
        self.kafka_commit_check(&req.group_id, by, &tps, state, millis(view.now)).err()
    }

    /// Runs a Kafka transaction request on the coordinator's leader: the native handler with its [`KafkaTxn`], its
    /// native answer turned into Kafka's by the call's context.
    pub(super) fn kafka_txn<R: Runtime, S: StateMachine>(
        &mut self,
        outbox: Arc<Outbox>,
        call: KafkaTxnCall,
        view: &ClusterView<'_>,
        groups: &mut BTreeMap<GroupId, Replica<R, S>>,
    ) {
        let KafkaTxnCall { header, tenant, request, txn, expected, negative_epoch, committer, ctx } = call;
        let id = header.correlation_id as u32;
        if let Some(error_code) = not_coordinating(view, groups) {
            return outbox.kafka_fulfil(id, ctx.refused(error_code));
        }
        let key = |txn_id: &str| crate::client::ids::key(&tenant, view.access.incarnation(&tenant), txn_id);
        match request {
            Request::InitProducer(req) => {
                let txn_key = key(req.txn_id.as_deref().unwrap_or_default());
                outbox.expect(id, KafkaCtx::Txn(ctx));
                let kafka = Some(KafkaInit { txn, expected });
                self.init_transactional(outbox, id, req, txn_key, view, groups, kafka);
            }
            mut request @ (Request::AddPartitionsToTxn(_) | Request::EndTxn(_) | Request::AddOffsetsToTxn(_)) => {
                if crate::client::ids::scope(&mut request, view.access).is_err() {
                    return outbox.kafka_fulfil(id, ctx.refused(code::INVALID_REQUEST));
                }
                // Checked by `not_coordinating`: this node leads the coordinator group.
                let Some(replica) = view.coordinator.and_then(|g| groups.get(&g)) else {
                    return outbox.kafka_fulfil(id, ctx.refused(code::NOT_COORDINATOR));
                };
                let state = replica.coordinator();
                // A negative epoch is checked as one that is not the current one: in place of the 0 the native request
                // carries, the epoch above the current one, which no check takes for the current epoch or a retry.
                if negative_epoch {
                    let (txn_id, epoch) = match &mut request {
                        Request::AddPartitionsToTxn(r) => (r.txn_id.clone(), &mut r.producer_epoch),
                        Request::EndTxn(r) => (r.txn_id.clone(), &mut r.producer_epoch),
                        Request::AddOffsetsToTxn(r) => (r.txn_id.clone(), &mut r.producer_epoch),
                        _ => unreachable!("matched above"),
                    };
                    *epoch = state.get(&txn_id).map_or(0, |m| crate::client::coord::kafka_view(m).1.wrapping_add(1));
                }
                // Kafka's refusals of the producer id and epoch, which the native answer cannot say in Kafka's codes
                // (`INVALID_PRODUCER_ID_MAPPING`), from the state the native handler then reads the same.
                let refusal = match &request {
                    Request::AddPartitionsToTxn(req) => {
                        let busy = self.busy.contains(&Busy::Txn(req.txn_id.clone()));
                        txn_refusal(state.get(&req.txn_id), busy, req.producer_id, req.producer_epoch)
                    }
                    Request::EndTxn(req) => {
                        let busy = self.busy.contains(&Busy::Txn(req.txn_id.clone()));
                        let step = if txn.tv2() { end_step_v2 } else { end_step_v1 };
                        match step(state.get(&req.txn_id), busy, req.producer_id, req.producer_epoch, req.commit) {
                            EndStep::Refuse(r @ (TxnRefusal::UnknownId | TxnRefusal::OtherProducer)) => Some(r),
                            _ => None,
                        }
                    }
                    // Every refusal in Kafka's codes, before the group is checked, as Kafka verifies the transaction
                    // before it looks at the group (`AddPartitionsToTxnManager`).
                    Request::AddOffsetsToTxn(req) => {
                        let busy = self.busy.contains(&Busy::Txn(req.txn_id.clone()));
                        txn_refusal(state.get(&req.txn_id), busy, req.producer_id, req.producer_epoch)
                    }
                    _ => None,
                };
                if let Some(r) = refusal {
                    return outbox.kafka_fulfil(id, ctx.refused(refusal_code(r, txn.api_key, txn.version)));
                }
                if let Request::AddOffsetsToTxn(req) = &request {
                    let meta = state.get(&req.txn_id).cloned();
                    if let Some(error_code) =
                        self.kafka_offsets_check(req, committer.as_ref(), meta.as_ref(), txn, view, groups)
                    {
                        return outbox.kafka_fulfil(id, ctx.refused(error_code));
                    }
                }
                outbox.expect(id, KafkaCtx::Txn(ctx));
                match request {
                    Request::AddPartitionsToTxn(req) => self.add_partitions(outbox, id, req, view, groups, true),
                    Request::EndTxn(req) => self.end_txn(outbox, id, req, view, groups, Some(txn)),
                    Request::AddOffsetsToTxn(req) => self.add_offsets_to_txn(outbox, id, req, view, groups, true),
                    _ => unreachable!("matched above"),
                }
            }
            other => {
                tracing::warn!(request = ?other.api_key(), "a Kafka transaction request with no handler");
                outbox.kafka_fulfil(id, ctx.refused(code::UNKNOWN_SERVER_ERROR));
            }
        }
    }
}
