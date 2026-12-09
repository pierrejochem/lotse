//! Kafka's transaction requests (ADR 0155): each checked here as Kafka's broker checks it, then run on the
//! coordinator group's leader as the native request it maps to, with a [`KafkaTxn`] beside it that names the API and
//! version ([`Clients::kafka_txn`]); the native answer becomes Kafka's in [`TxnCtx`].
//!
//! Every request checks the transactional id itself, as `KafkaApis` does, since `FindCoordinator` asks only for
//! `DESCRIBE` on it (ADR 0154): `WRITE`, which the producer role grants with the binding's prefix (ADR 0062), a
//! refusal audited as denied in the listener's tenant. While cluster version 0.4 is in force every one is refused
//! with `UNSUPPORTED_VERSION` and nothing is written, as group requests are. On any node but the coordinator group's
//! leader a request is `NOT_COORDINATOR`, on the leader before it applied an entry of its term
//! `COORDINATOR_LOAD_IN_PROGRESS`.
//!
//! This part answers `InitProducerId` with a transactional id; the native coordinator decides it with Kafka's rules
//! (`init_step`): a new producer id once the epoch reaches 32,766, and the id and epoch a client holds checked as
//! KIP-360 says.

use std::collections::BTreeMap;
use std::sync::Arc;

use lotse_kafka::frame::{self, KafkaResponse, RequestHeader};
use lotse_kafka::messages::{InitProducerIdRequest, InitProducerIdResponse};
use lotse_proto::{ErrorCode, InitProducerRequest, Request, Response};
use lotse_raft::Role;
use lotse_rt::Runtime;

use super::{KafkaCtx, Plan, Reply, Then, Translating, code, kafka_error};
use crate::client::coord::{KafkaInit, KafkaTxn, TxnRefusal};
use crate::client::{Clients, ClusterView, Outbox};
use crate::replica::{Replica, StateMachine};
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
/// retry all three. Everything else from the one table, [`kafka_error`].
pub(super) fn txn_code(native: ErrorCode, api_key: i16, version: i16) -> i16 {
    match native {
        ErrorCode::PRODUCER_FENCED if api_key == TXN_OFFSET_COMMIT => code::INVALID_PRODUCER_EPOCH,
        ErrorCode::PRODUCER_FENCED => fenced_code(api_key, version),
        ErrorCode::NOT_LEADER => code::NOT_COORDINATOR,
        ErrorCode::COORDINATOR_NOT_AVAILABLE => code::COORDINATOR_LOAD_IN_PROGRESS,
        ErrorCode::REQUEST_TIMED_OUT => code::COORDINATOR_NOT_AVAILABLE,
        other => kafka_error(other, code::TRANSACTIONAL_ID_AUTHORIZATION_FAILED),
    }
}

/// Kafka's code for a refusal of the shared check ([`crate::client::coord::txn_refusal`]): an unknown transactional
/// id or another producer id is `INVALID_PRODUCER_ID_MAPPING`, another epoch fenced by version, a change in flight
/// `CONCURRENT_TRANSACTIONS`.
#[cfg_attr(not(test), expect(dead_code, reason = "answered by AddPartitionsToTxn, AddOffsetsToTxn and EndTxn next"))]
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
    /// How the native answer becomes Kafka's.
    pub(crate) ctx: TxnCtx,
}

/// What the answer to a Kafka transaction request needs.
pub(crate) enum TxnCtx {
    /// `InitProducerId`.
    Init(RequestHeader),
}

impl TxnCtx {
    fn header(&self) -> &RequestHeader {
        match self {
            TxnCtx::Init(h) => h,
        }
    }

    /// Kafka's answer with only an error.
    fn refused(&self, error_code: i16) -> Reply {
        match self {
            TxnCtx::Init(header) => init_answer(header, Err(error_code)),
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
    if at.view.access.check(at.principal, &request).is_err() {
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
    if !crate::client::groups::writes_kafka(at.view, at.groups) {
        return refuse(code::UNSUPPORTED_VERSION, Vec::new());
    }
    let txn = KafkaTxn { api_key: at.header.api_key, version: at.header.api_version };
    let call = KafkaTxnCall { header: at.header.clone(), tenant, request, txn, expected, ctx };
    Plan { side: Vec::new(), then: Then::Txn(Box::new(call)), denied: Vec::new() }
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
    /// Runs a Kafka transaction request on the coordinator's leader: the native handler with its [`KafkaTxn`], its
    /// native answer turned into Kafka's by the call's context.
    pub(super) fn kafka_txn<R: Runtime, S: StateMachine>(
        &mut self,
        outbox: Arc<Outbox>,
        call: KafkaTxnCall,
        view: &ClusterView<'_>,
        groups: &mut BTreeMap<GroupId, Replica<R, S>>,
    ) {
        let KafkaTxnCall { header, tenant, request, txn, expected, ctx } = call;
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
            other => {
                tracing::warn!(request = ?other.api_key(), "a Kafka transaction request with no handler");
                outbox.kafka_fulfil(id, ctx.refused(code::UNKNOWN_SERVER_ERROR));
            }
        }
    }
}
