//! Kafka's `InitProducerId` for a producer without a transactional id, as
//! an idempotent Kafka producer (the Java client's default) asks for one
//! before it writes (ADR 0150).
//!
//! A Kafka client asks any broker, and only the transaction coordinator's
//! leader hands out ids, so the node asks it with its own client, as a
//! partition leader asks it to verify a transaction (ADR 0057), and answers
//! with the id that comes back. A client that names the id and epoch it
//! holds, to bump the epoch after an error (KIP-360), gets a new id with
//! epoch 0: Lotse's coordinator hands out ids, not epochs of an id, and a
//! new id serves the client the same, its sequences starting again at 0.
//!
//! A transactional id is answered `COORDINATOR_NOT_AVAILABLE`, which
//! clients retry, until Kafka transactions arrive.

use std::collections::BTreeMap;
use std::sync::Arc;

use bytes::Bytes;
use lotse_kafka::frame::{self, KafkaResponse, RequestHeader};
use lotse_kafka::messages::{InitProducerIdRequest, InitProducerIdResponse};
use lotse_proto::ErrorCode;

use super::{Plan, Reply, Then, code, kafka_error};
use crate::client::{Clients, Outbox};

/// A producer id for the node to get from the coordinator.
pub(crate) struct ProducerIdJob {
    /// Which request the answer belongs to.
    pub(crate) key: u64,
}

/// Requests waiting for a producer id.
#[derive(Default)]
pub(crate) struct ProducerIds {
    next: u64,
    pending: BTreeMap<u64, (Arc<Outbox>, RequestHeader)>,
    jobs: Vec<ProducerIdJob>,
}

/// `InitProducerId`: without a transactional id, a job for the node; with
/// one, `COORDINATOR_NOT_AVAILABLE` at once.
pub(super) fn init_producer_id(header: RequestHeader, req: InitProducerIdRequest) -> Plan {
    if req.transactional_id.as_deref().is_some_and(|id| !id.is_empty()) {
        let why = "Kafka transactions are not served yet; ask again later";
        let frame = answer(&header, Err((code::COORDINATOR_NOT_AVAILABLE, why.to_string())));
        return Plan { side: Vec::new(), then: Then::Answer(Reply::Frame(frame)), denied: Vec::new() };
    }
    Plan { side: Vec::new(), then: Then::ProducerId(header), denied: Vec::new() }
}

/// Kafka's answer: the id and epoch, or the code and why.
fn answer(header: &RequestHeader, result: Result<(u64, u16), (i16, String)>) -> Bytes {
    let response = match result {
        Ok((id, epoch)) => InitProducerIdResponse {
            producer_id: i64::try_from(id).unwrap_or(i64::MAX),
            producer_epoch: i16::try_from(epoch).unwrap_or(i16::MAX),
            ..Default::default()
        },
        Err((error_code, why)) => {
            // The answer has no place for a message.
            tracing::debug!(error_code, %why, "a Kafka InitProducerId refused");
            InitProducerIdResponse { error_code, producer_id: -1, producer_epoch: -1, ..Default::default() }
        }
    };
    frame::encode_response(header, &KafkaResponse::InitProducerId(response))
}

impl Clients {
    /// Takes a producer id request for the node to carry out.
    pub(super) fn ask_producer_id(&mut self, outbox: Arc<Outbox>, header: RequestHeader) {
        let p = &mut self.producer_ids;
        let key = p.next;
        p.next += 1;
        p.pending.insert(key, (outbox, header));
        p.jobs.push(ProducerIdJob { key });
    }

    /// Producer ids for the node to get.
    pub(crate) fn take_producer_id_jobs(&mut self) -> Vec<ProducerIdJob> {
        std::mem::take(&mut self.producer_ids.jobs)
    }

    /// The coordinator handed out an id for request `key`, or refused with
    /// `Err`. Anything but a refusal that stays one is
    /// `COORDINATOR_NOT_AVAILABLE`, which the client retries.
    pub(crate) fn producer_id_got(&mut self, key: u64, result: Result<(u64, u16), ErrorCode>) {
        let Some((outbox, header)) = self.producer_ids.pending.remove(&key) else { return };
        let result = result.map_err(|e| {
            let code = if e.retriable() {
                code::COORDINATOR_NOT_AVAILABLE
            } else {
                kafka_error(e, code::CLUSTER_AUTHORIZATION_FAILED)
            };
            (code, format!("the transaction coordinator answered {e}"))
        });
        let id = header.correlation_id as u32;
        outbox.kafka_fulfil(id, Reply::Frame(answer(&header, result)));
    }
}
