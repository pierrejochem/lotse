//! Kafka's `Produce` (ADR 0150). Each Kafka batch becomes a Lotse batch by
//! its header alone ([`batch::from_kafka`]) before the native `Produce` is
//! built, so the native handler checks, writes and answers it as it does a
//! native client's: roles, idempotence, disk space, storage limits and byte
//! rates all apply. What Kafka refuses with a code of its own (a control
//! batch from a producer, a batch without records, gzip in a cluster that
//! cannot store it yet) is refused here first, with that code.
//!
//! `acks=1` is served as `acks=all`: native produce answers only once a
//! quorum holds the batch, which is stronger. `acks=0` is served and gets
//! no answer at all, as a Kafka client with `acks=0` reads none: one sent
//! would arrive as the answer to its next request.

use std::collections::BTreeSet;
use std::sync::Arc;

use bytes::Bytes;
use lotse_kafka::batch::{self, BatchError, KAFKA_HEADER_LEN};
use lotse_kafka::frame::{self, KafkaResponse, RequestHeader};
use lotse_kafka::messages::produce_response::{
    LeaderIdAndEpoch, NodeEndpoint, PartitionProduceResponse, TopicProduceResponse,
};
use lotse_kafka::messages::{ProduceRequest, ProduceResponse};
use lotse_kafka::wire;
use lotse_proto::{ErrorCode, MetadataRequest, ProducePartition, ProduceResource, Request, Response, kind};
use lotse_raft::NodeId;
use lotse_record::Batch;

use super::{
    KafkaCtx, Plan, Reply, Then, Translating, advertised, code, kafka_error, kafka_name_ok, node_id, refusal,
    stream_by_id, unseen_code,
};
use crate::kafka::KafkaListener;
use crate::kafka_configs::LONGER_HEADER;
use crate::replica::StateMachine;

// Kafka's attribute bits a producer's batch may not carry together with
// what follows.
const KAFKA_TRANSACTIONAL: u16 = 1 << 4;
const KAFKA_CONTROL: u16 = 1 << 5;

/// What the answer to a `Produce` needs.
pub(crate) struct ProduceCtx {
    header: RequestHeader,
    listener: Arc<KafkaListener>,
    acks: i16,
    /// The produce named a transactional id.
    transactional: bool,
    topics: Vec<TopicOut>,
    /// The nodes and their client addresses, for the endpoints of leaders
    /// a refusal names (KIP-951).
    brokers: Vec<lotse_proto::Broker>,
}

/// A topic of the request, in the client's order.
struct TopicOut {
    name: String,
    topic_id: [u8; 16],
    partitions: Vec<PartitionOut>,
}

/// A partition of the request, in the client's order.
struct PartitionOut {
    index: i32,
    outcome: Outcome,
    /// The partition's log start on this node, if it hosts it.
    log_start: Option<u64>,
    /// The leader and its term reported for a group this node does not
    /// host (ADR 0151), for a refusal to name.
    elsewhere: Option<(NodeId, u64)>,
    /// The Kafka batch's length and the topic's `max.message.bytes` as
    /// this node had it, for a `MESSAGE_TOO_LARGE` in Kafka's terms.
    sizes: Option<(usize, usize)>,
}

enum Outcome {
    /// Answered by the translation: Kafka's code and why.
    Decided(i16, String),
    /// Answered by the native answer, at these positions.
    Native { resource: usize, partition: usize },
}

/// `Produce`: by topic name, or from version 13 by topic id, within the
/// listener's tenant.
pub(super) fn produce<R: lotse_rt::Runtime, S: StateMachine>(at: Translating<'_, R, S>, p: ProduceRequest) -> Plan {
    let view = at.view;
    let tenant = at.listener.tenant.clone();
    let by_id = at.header.api_version >= 13;
    let cluster_version = (crate::client::cluster_version(view, at.groups), view.metadata_behind);

    // The name of each topic: as asked, or that of the stream of this
    // tenant whose id was asked for.
    let names: Vec<Option<String>> = p
        .topic_data
        .iter()
        .map(|t| {
            if by_id {
                stream_by_id(view, &tenant, t.topic_id)
            } else {
                Some(t.name.clone()).filter(|n| kafka_name_ok(n))
            }
        })
        .collect();
    // What the principal may see of them: one it may not is unknown to it
    // (ADR 0039).
    let asked: BTreeSet<String> = names.iter().flatten().cloned().collect();
    let known = crate::client::metadata(
        &MetadataRequest { names: if asked.is_empty() { vec![String::new()] } else { asked.into_iter().collect() } },
        view,
        at.groups,
        (at.principal, at.host),
    );

    // A transactional id the principal may not use refuses every partition
    // (Kafka: TRANSACTIONAL_ID_AUTHORIZATION_FAILED), and is audited.
    let mut denied = Vec::new();
    let txn_refused = p.transactional_id.as_ref().and_then(|id| {
        let probe = Request::Produce(lotse_proto::ProduceRequest {
            txn_id: Some(id.clone()),
            tenant: tenant.clone(),
            timeout_ms: 0,
            resources: Vec::new(),
        });
        let why = view.access.check(at.principal, at.host, &probe).err()?;
        denied.push(probe);
        Some(why)
    });
    let acks_valid = matches!(p.acks, -1..=1);

    let mut topics = Vec::new();
    let mut resources: Vec<ProduceResource> = Vec::new();
    for (t, name) in p.topic_data.into_iter().zip(names) {
        let res = name.as_ref().and_then(|n| known.resources.iter().find(|r| &r.name == n));
        let unknown = if by_id { code::UNKNOWN_TOPIC_ID } else { code::UNKNOWN_TOPIC_OR_PARTITION };
        let topic: Result<&lotse_proto::ResourceMetadata, (i16, String)> = match res {
            _ if !acks_valid => Err((code::INVALID_REQUIRED_ACKS, "acks is -1, 0 or 1".into())),
            _ if txn_refused.is_some() => {
                Err((code::TRANSACTIONAL_ID_AUTHORIZATION_FAILED, txn_refused.clone().unwrap_or_default()))
            }
            Some(r) if r.error == ErrorCode::NONE && r.kind == kind::STREAM && r.tenant == tenant => {
                let probe = Request::Produce(lotse_proto::ProduceRequest {
                    txn_id: p.transactional_id.clone(),
                    tenant: tenant.clone(),
                    timeout_ms: 0,
                    resources: vec![ProduceResource { resource_id: r.resource_id, partitions: Vec::new() }],
                });
                match view.access.check(at.principal, at.host, &probe) {
                    Ok(()) => Ok(r),
                    Err(why) => {
                        denied.push(probe);
                        Err((code::TOPIC_AUTHORIZATION_FAILED, why))
                    }
                }
            }
            // This node's state may be behind (ADR 0145): the client asks
            // for metadata and tries again.
            Some(r) if r.error == ErrorCode::NOT_LEADER => {
                Err((code::NOT_LEADER_OR_FOLLOWER, "this node may not know the topic yet; ask again".into()))
            }
            _ if !by_id => Err((
                unseen_code(view.access, at.principal, at.host, &tenant, &t.name, unknown),
                "no such topic".into(),
            )),
            _ => Err((unknown, "no such topic".into())),
        };
        let mut out = TopicOut {
            name: name.unwrap_or_else(|| if by_id { String::new() } else { t.name.clone() }),
            topic_id: t.topic_id,
            partitions: Vec::new(),
        };
        let ri = resources.len();
        let mut native = Vec::new();
        for pd in t.partition_data {
            let (mut log_start, mut elsewhere, mut sizes) = (None, None, None);
            let partition = u32::try_from(pd.index).ok();
            let outcome = match (&topic, partition) {
                (Err((c, why)), _) => Outcome::Decided(*c, why.clone()),
                (Ok(r), Some(i)) if (i as usize) < r.partitions.len() => match translate(pd.records, cluster_version) {
                    Err((c, why)) => Outcome::Decided(c, why),
                    Ok(batch) => {
                        // The topic's max.message.bytes is the leader's to
                        // check, after its duplicate check (ADR 0150): a
                        // retry of a batch taken is never refused.
                        let max = crate::client::batch_limit(view, at.groups, r.resource_id) - LONGER_HEADER;
                        sizes = Some((batch.len() - LONGER_HEADER, max));
                        let group = view.group_of(r.resource_id, i);
                        log_start = group.and_then(|g| at.groups.get(&g)).map(|rep| rep.log_start());
                        elsewhere =
                            group.filter(|g| !at.groups.contains_key(g)).and_then(|g| at.leaders.leader(g, view.now));
                        native.push(ProducePartition { partition: i, batch });
                        Outcome::Native { resource: ri, partition: native.len() - 1 }
                    }
                },
                (Ok(r), _) => Outcome::Decided(
                    code::UNKNOWN_TOPIC_OR_PARTITION,
                    format!("the topic has {} partitions", r.partitions.len()),
                ),
            };
            out.partitions.push(PartitionOut { index: pd.index, outcome, log_start, elsewhere, sizes });
        }
        if let (Ok(r), false) = (&topic, native.is_empty()) {
            resources.push(ProduceResource { resource_id: r.resource_id, partitions: native });
        }
        topics.push(out);
    }

    let transactional = p.transactional_id.is_some();
    let ctx = ProduceCtx {
        header: at.header,
        listener: at.listener,
        acks: p.acks,
        transactional,
        topics,
        brokers: known.brokers,
    };
    let then = if resources.is_empty() {
        // Nothing to write: the answer is known.
        let none = Response::Produce(lotse_proto::ProduceResponse { throttle_ms: 0, resources: Vec::new() });
        Then::Answer(ctx.answer(&none))
    } else {
        let native = Request::Produce(lotse_proto::ProduceRequest {
            txn_id: p.transactional_id,
            tenant,
            // A negative timeout waits for nothing, as Kafka reads it.
            timeout_ms: u32::try_from(p.timeout_ms.max(0)).unwrap_or(0),
            resources,
        });
        Then::Native(Box::new((native, KafkaCtx::Produce(ctx))))
    };
    Plan { side: Vec::new(), then, denied }
}

/// One partition's records, exactly one Kafka v2 batch, as the Lotse batch
/// the native produce takes; or Kafka's code and why it is refused.
///
/// The refusals are Kafka's own: what Kafka's broker takes from no producer
/// (no batch or more than one, a control batch, a transactional batch
/// without a producer, a batch without records, a batch format before 2)
/// is `INVALID_RECORD`; a header that does not hold together or a wrong
/// CRC `CORRUPT_MESSAGE`; producer id 0, which Lotse never hands out,
/// `UNKNOWN_PRODUCER_ID`, never a batch without a producer; a codec the
/// cluster cannot store yet `UNSUPPORTED_COMPRESSION_TYPE`. The Lotse batch
/// is parsed as the leader will parse it (record count against offsets),
/// so what the native produce would refuse as corrupt is refused here with
/// Kafka's code. Its length is not checked here: the leader compares it with
/// the topic's `max.message.bytes` only once it knows the batch is new
/// (ADR 0150), and its `MESSAGE_TOO_LARGE` becomes Kafka's.
fn translate(records: Option<Bytes>, (cluster_version, behind): (Option<u32>, bool)) -> Result<Bytes, (i16, String)> {
    let invalid = |why: &str| (code::INVALID_RECORD, why.to_string());
    let Some(b) = records.filter(|r| !r.is_empty()) else {
        return Err(invalid("a produce carries exactly one record batch for each partition, and this has none"));
    };
    // Kafka's length field counts what follows it: more bytes than that
    // are a second batch.
    if b.len() >= 12 {
        let length = i32::from_be_bytes(b[8..12].try_into().expect("four bytes"));
        if usize::try_from(length).is_ok_and(|l| b.len() > l + 12) {
            return Err(invalid("a produce carries exactly one record batch for each partition, and this has more"));
        }
    }
    // Magic 2's header, read before the batch is translated.
    if b.len() >= KAFKA_HEADER_LEN && b[16] == 2 {
        let attributes = u16::from_be_bytes([b[21], b[22]]);
        let producer_id = i64::from_be_bytes(b[43..51].try_into().expect("eight bytes"));
        let count = i32::from_be_bytes(b[57..61].try_into().expect("four bytes"));
        if attributes & KAFKA_CONTROL != 0 {
            return Err(invalid("a producer may not write control batches"));
        }
        if attributes & KAFKA_TRANSACTIONAL != 0 && producer_id == -1 {
            return Err(invalid("a transactional batch needs a producer id"));
        }
        if count == 0 {
            return Err(invalid("the batch holds no records"));
        }
    }
    let lotse = batch::from_kafka(b).map_err(|e| {
        let code = match e {
            // Kafka 4 takes only format 2 and refuses the older ones so.
            BatchError::Magic(_) => code::INVALID_RECORD,
            BatchError::ProducerIdZero => code::UNKNOWN_PRODUCER_ID,
            BatchError::Compression(_) => code::UNSUPPORTED_COMPRESSION_TYPE,
            _ => code::CORRUPT_MESSAGE,
        };
        (code, e.to_string())
    })?;
    let (parsed, _) = Batch::parse(&lotse).map_err(|e| match e {
        lotse_record::Error::TooLarge(_) => (code::MESSAGE_TOO_LARGE, e.to_string()),
        e => (code::CORRUPT_MESSAGE, e.to_string()),
    })?;
    let compression = parsed.attributes().compression;
    // A block the leader takes as it comes is read here, so a header whose
    // count its records do not have is refused; the leader decodes a
    // compressed one itself (ADR 0058).
    if compression == lotse_record::Compression::None {
        parsed.records().map_err(|e| (code::CORRUPT_MESSAGE, e.to_string()))?;
    }
    let need = compression.needs_cluster_version();
    // A node that cannot tell whether that version is in force asks the client to send it again (ADR 0164).
    if need > 0 && crate::client::Version::at(cluster_version, behind, need) == crate::client::Version::Unknown {
        return Err((code::NOT_LEADER_OR_FOLLOWER, crate::client::VERSION_UNKNOWN.into()));
    }
    if need > 0 && !cluster_version.is_some_and(|v| v >= need) {
        let running = cluster_version.map_or("none yet".to_string(), crate::version::display);
        return Err((
            code::UNSUPPORTED_COMPRESSION_TYPE,
            format!(
                "{compression:?} batches are taken from cluster version {} on; the cluster runs at {running}",
                crate::version::display(need)
            ),
        ));
    }
    Ok(lotse)
}

/// Kafka's code for a transactional produce's partition that the transaction coordinator refused when its leader
/// asked (ADR 0057, 0155), as Kafka's `ReplicaManager` turns a coordinator's answer into a produce error, by the
/// `Produce` `version`: a partition the transaction does not hold is `TRANSACTION_ABORTABLE` from version 11 (KIP-890's
/// generic error, which the client aborts on) and `INVALID_TXN_STATE` before; a transaction being decided is
/// `CONCURRENT_TRANSACTIONS` from version 12 and `NOT_ENOUGH_REPLICAS` before, which older clients retry without
/// asking for metadata, as is a coordinator that could not be asked; a fenced producer is `INVALID_PRODUCER_EPOCH`.
pub(super) fn produce_txn_code(native: ErrorCode, version: i16) -> i16 {
    match native {
        ErrorCode::INVALID_TXN_STATE if version >= 11 => code::TRANSACTION_ABORTABLE,
        ErrorCode::INVALID_TXN_STATE => code::INVALID_TXN_STATE,
        ErrorCode::CONCURRENT_TRANSACTIONS if version >= 12 => code::CONCURRENT_TRANSACTIONS,
        ErrorCode::CONCURRENT_TRANSACTIONS | ErrorCode::COORDINATOR_NOT_AVAILABLE => code::NOT_ENOUGH_REPLICAS,
        ErrorCode::PRODUCER_FENCED => code::INVALID_PRODUCER_EPOCH,
        other => kafka_error(other, code::TOPIC_AUTHORIZATION_FAILED),
    }
}

impl ProduceCtx {
    /// Whether the produce asked for `acks=all` (−1): only then does a
    /// stream's `min.insync.replicas` refuse it or hold its answer, as in
    /// Kafka (ADR 0150). `acks=1` is still answered at a Raft majority.
    pub(super) fn acks_all(&self) -> bool {
        self.acks == -1
    }

    /// The `Produce` version when the produce has a transactional id: it says which of Kafka's transaction versions
    /// the client speaks (from 12, version 2: the leader adds the partition, ADR 0155) and which codes a refusal of
    /// verification takes ([`produce_txn_code`]).
    pub(super) fn txn_version(&self) -> Option<i16> {
        self.transactional.then_some(self.header.api_version)
    }

    /// Kafka's answer. With `acks=0` none: nothing at all when every
    /// partition was written, and the connection closed when any was
    /// refused, as Kafka's broker does, so the client asks for metadata at
    /// once instead of writing to the wrong node until its metadata ages.
    pub(super) fn answer(self, response: &Response) -> Reply {
        let acks = self.acks;
        let version = self.header.api_version;
        let (native, refused) = match response {
            Response::Produce(r) => (Some(r), None),
            other => {
                let (c, why) = refusal(other).unwrap_or((ErrorCode::NONE, None));
                let c = if c == ErrorCode::NONE {
                    code::UNKNOWN_SERVER_ERROR
                } else {
                    kafka_error(c, code::TOPIC_AUTHORIZATION_FAILED)
                };
                (None, Some((c, why)))
            }
        };
        let mut leaders: BTreeSet<NodeId> = BTreeSet::new();
        let mut responses = Vec::new();
        for t in self.topics {
            let mut partition_responses = Vec::new();
            for p in t.partitions {
                let mut o = PartitionProduceResponse {
                    index: p.index,
                    base_offset: -1,
                    log_append_time_ms: -1,
                    log_start_offset: -1,
                    ..Default::default()
                };
                match p.outcome {
                    Outcome::Decided(c, why) => {
                        o.error_code = c;
                        o.error_message = Some(wire::fit(why));
                    }
                    Outcome::Native { resource, partition } => {
                        let answered = native.and_then(|r| r.resources.get(resource)?.partitions.get(partition));
                        match (answered, &refused) {
                            (Some(np), _) => {
                                o.error_code = match np.error {
                                    // What the transaction's verification refused (ADR 0057, 0155), in the codes
                                    // of the client's version.
                                    ErrorCode::INVALID_TXN_STATE
                                    | ErrorCode::CONCURRENT_TRANSACTIONS
                                    | ErrorCode::COORDINATOR_NOT_AVAILABLE
                                    | ErrorCode::PRODUCER_FENCED
                                        if self.transactional =>
                                    {
                                        produce_txn_code(np.error, version)
                                    }
                                    e => kafka_error(e, code::TOPIC_AUTHORIZATION_FAILED),
                                };
                                o.error_message = match (np.error, p.sizes) {
                                    // Kafka's terms: its batch, its limit.
                                    (ErrorCode::MESSAGE_TOO_LARGE, Some((len, max))) => Some(format!(
                                        "The record batch is {len} bytes, which exceeds the maximum configured \
                                         value of {max} (max.message.bytes)"
                                    )),
                                    _ => np.error_msg.clone().map(wire::fit),
                                };
                                if np.error == ErrorCode::NONE {
                                    o.base_offset = i64::try_from(np.base_offset).unwrap_or(i64::MAX);
                                    o.log_start_offset =
                                        p.log_start.map_or(-1, |s| i64::try_from(s).unwrap_or(i64::MAX));
                                }
                                // KIP-951: the leader, so the client moves
                                // without asking for metadata first.
                                let leader = np.leader_hint.map(|h| (NodeId::from(h.leader), h.term)).or(p.elsewhere);
                                if np.error == ErrorCode::NOT_LEADER
                                    && version >= 10
                                    && let Some((node, term)) = leader.filter(|(n, _)| *n != 0)
                                {
                                    o.current_leader = LeaderIdAndEpoch {
                                        leader_id: node_id(node),
                                        leader_epoch: i32::try_from(term).unwrap_or(i32::MAX),
                                        ..Default::default()
                                    };
                                    leaders.insert(node);
                                }
                            }
                            (None, Some((c, why))) => {
                                o.error_code = *c;
                                o.error_message = why.clone();
                            }
                            (None, None) => o.error_code = code::UNKNOWN_SERVER_ERROR,
                        }
                    }
                }
                partition_responses.push(o);
            }
            responses.push(TopicProduceResponse {
                name: t.name,
                topic_id: t.topic_id,
                partition_responses,
                ..Default::default()
            });
        }
        let mut out = ProduceResponse {
            responses,
            throttle_time_ms: native.map_or(0, |r| i32::try_from(r.throttle_ms).unwrap_or(i32::MAX)),
            ..Default::default()
        };
        if version >= 10 {
            let named: Vec<lotse_proto::Broker> =
                self.brokers.into_iter().filter(|b| leaders.contains(&NodeId::from(b.node_id))).collect();
            out.node_endpoints = advertised(&self.listener, &named)
                .into_iter()
                .map(|(node_id, host, port, rack)| NodeEndpoint { node_id, host, port, rack, ..Default::default() })
                .collect();
        }
        if acks == 0 {
            // A batch written on fewer copies than min.insync.replicas asks
            // for (ADR 0150) was written: under acks=0 there is nothing to say.
            let written = |c: i16| c == code::NONE || c == code::NOT_ENOUGH_REPLICAS_AFTER_APPEND;
            let refused = out.responses.iter().flat_map(|t| &t.partition_responses).any(|p| !written(p.error_code));
            return if refused { Reply::Close } else { Reply::Silent };
        }
        Reply::Frame(frame::encode_response(&self.header, &KafkaResponse::Produce(out)))
    }
}
