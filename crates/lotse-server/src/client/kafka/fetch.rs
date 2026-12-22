//! Kafka's `Fetch` (ADR 0150), versions 4 to 18, by topic name or from
//! version 13 by topic id, within the listener's tenant. It becomes one
//! native `Fetch` that waits as a native client's does (`max_wait_ms`,
//! `min_bytes`) without holding the main loop; the native answer's batches
//! become Kafka's through [`batch::to_kafka`] while the answer is written,
//! the record blocks untouched. A batch that is not data becomes a Kafka
//! batch without records over the same offsets, so a consumer moves past
//! it; a transaction marker carries Kafka's control record, which a
//! read_committed consumer needs to end an aborted transaction.
//!
//! From version 11 a follower answers too, with the committed data it has
//! (ADR 0104), as a Kafka follower serves a consumer; a client that names
//! its rack gets the voter in that zone as `preferred_read_replica`
//! (ADR 0141).
//!
//! Fetch sessions (KIP-227, [`sessions`](super::sessions)): a fetch's session fields are
//! taken before it is translated, so an incremental fetch fetches every
//! partition of its session; its answer names only those with news.

use std::collections::BTreeSet;
use std::sync::Arc;

use bytes::{Bytes, BytesMut};
use lotse_kafka::batch;
use lotse_kafka::frame::{self, KafkaResponse, RequestHeader};
use lotse_kafka::messages::fetch_request::FetchTopic;
use lotse_kafka::messages::fetch_response::{
    AbortedTransaction, FetchableTopicResponse, LeaderIdAndEpoch, NodeEndpoint, PartitionData,
};
use lotse_kafka::messages::{FetchRequest, FetchResponse};
use lotse_proto::{ErrorCode, FetchResource, MetadataRequest, Request, Response, isolation, kind};
use lotse_raft::NodeId;
use lotse_record::Batch;

use super::sessions::{FetchChanges, Owner, Sent, SessionView, Topic};
use super::{
    KafkaCtx, Plan, Reply, SharedSessions, Then, Translating, advertised, code, epoch_check, kafka_error,
    kafka_name_ok, node_id, refusal, stream_by_id, unseen_code,
};
use crate::kafka::KafkaListener;
use crate::replica::StateMachine;

/// What the answer to a `Fetch` needs.
pub(crate) struct FetchCtx {
    header: RequestHeader,
    listener: Arc<KafkaListener>,
    /// read_committed: aborted transactions are listed.
    committed: bool,
    topics: Vec<TopicOut>,
    /// The nodes and their client addresses, for the endpoints of leaders
    /// a refusal names (KIP-951).
    brokers: Vec<lotse_proto::Broker>,
    /// The node's fetch sessions, and the one this fetch is answered
    /// within.
    sessions: SharedSessions,
    session: SessionView,
}

/// A topic of the request, in the client's order.
struct TopicOut {
    /// As the session names it.
    key: Topic,
    name: String,
    topic_id: [u8; 16],
    partitions: Vec<PartitionOut>,
}

/// A partition of the request, in the client's order.
struct PartitionOut {
    index: i32,
    outcome: Outcome,
    /// The leader and its term reported for a group this node does not
    /// host (ADR 0151), for a refusal to name.
    elsewhere: Option<(NodeId, u64)>,
}

enum Outcome {
    /// Answered by the translation: Kafka's code, and the leader to name.
    Decided(i16, Option<(NodeId, u64)>),
    /// Answered by the native answer, at these positions.
    Native { resource: usize, partition: usize },
}

/// `Fetch`: a native `Fetch` of the partitions the principal may read.
pub(super) fn fetch<R: lotse_rt::Runtime, S: StateMachine>(at: Translating<'_, R, S>, mut f: FetchRequest) -> Plan {
    let view = at.view;
    let tenant = at.listener.tenant.clone();
    let version = at.header.api_version;
    let by_id = version >= 13;
    let key = |name: &str, id: [u8; 16]| if by_id { Topic::Id(id) } else { Topic::Name(name.to_owned()) };
    let changes = FetchChanges {
        owner: Owner::new(&tenant, at.principal),
        version,
        wanted: f
            .topics
            .iter()
            .flat_map(|t| t.partitions.iter().map(|p| (key(&t.topic, t.topic_id), p.clone())))
            .collect(),
        forgotten: f
            .forgotten_topics_data
            .iter()
            .flat_map(|t| t.partitions.iter().map(|p| (key(&t.topic, t.topic_id), *p)))
            .collect(),
        now: view.now,
    };
    // Without a runtime (unit tests) distinct ids are enough.
    let mut drawn = 0u64;
    let mut draw = || match at.random {
        Some(random) => random(),
        None => {
            drawn += 1;
            drawn
        }
    };
    let applied = at.fetch_sessions.lock().expect("fetch sessions lock").apply(
        f.session_id,
        f.session_epoch,
        &changes,
        &mut draw,
    );
    let applied = match applied {
        Ok(a) => a,
        Err(error_code) => {
            let answer = FetchResponse { error_code, ..Default::default() };
            let frame = frame::encode_response(&at.header, &KafkaResponse::Fetch(answer));
            return Plan { side: Vec::new(), then: Then::Answer(Reply::Frame(frame)), denied: Vec::new() };
        }
    };
    // What to fetch: an incremental fetch's whole session, topic by topic.
    f.topics = Vec::new();
    for (topic, p) in applied.fetch {
        let (name, topic_id) = match &topic {
            Topic::Name(n) => (n.clone(), [0; 16]),
            Topic::Id(id) => (String::new(), *id),
        };
        match f.topics.last_mut() {
            Some(t) if t.topic == name && t.topic_id == topic_id => t.partitions.push(p),
            _ => f.topics.push(FetchTopic { topic: name, topic_id, partitions: vec![p], ..Default::default() }),
        }
    }

    let names: Vec<Option<String>> = f
        .topics
        .iter()
        .map(|t| {
            if by_id {
                stream_by_id(view, &tenant, t.topic_id)
            } else {
                Some(t.topic.clone()).filter(|n| kafka_name_ok(n))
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
    let committed = f.isolation_level == 1;
    let native_isolation = if committed { isolation::COMMITTED } else { isolation::UNCOMMITTED };
    let probe = |resource_id: u64| {
        Request::Fetch(lotse_proto::FetchRequest {
            max_wait_ms: 0,
            min_bytes: 0,
            max_bytes: 0,
            isolation: native_isolation,
            resources: vec![FetchResource { resource_id, partitions: Vec::new() }],
            allow_follower: false,
            zone: None,
        })
    };

    let mut denied = Vec::new();
    let mut topics = Vec::new();
    let mut resources: Vec<FetchResource> = Vec::new();
    for (t, name) in f.topics.into_iter().zip(names) {
        let res = name.as_ref().and_then(|n| known.resources.iter().find(|r| &r.name == n));
        let unknown = if by_id { code::UNKNOWN_TOPIC_ID } else { code::UNKNOWN_TOPIC_OR_PARTITION };
        let topic: Result<&lotse_proto::ResourceMetadata, i16> = match res {
            Some(r) if r.error == ErrorCode::NONE && r.kind == kind::STREAM && r.tenant == tenant => {
                match view.access.check(at.principal, at.host, &probe(r.resource_id)) {
                    Ok(()) => Ok(r),
                    Err(_) => {
                        denied.push(probe(r.resource_id));
                        Err(code::TOPIC_AUTHORIZATION_FAILED)
                    }
                }
            }
            // This node's state may be behind (ADR 0145): the client asks
            // for metadata and tries again.
            Some(r) if r.error == ErrorCode::NOT_LEADER => Err(code::NOT_LEADER_OR_FOLLOWER),
            _ if !by_id => Err(unseen_code(view.access, at.principal, at.host, &tenant, &t.topic, unknown)),
            _ => Err(unknown),
        };
        let mut out = TopicOut {
            key: key(&t.topic, t.topic_id),
            name: name.unwrap_or_else(|| if by_id { String::new() } else { t.topic.clone() }),
            topic_id: t.topic_id,
            partitions: Vec::new(),
        };
        let ri = resources.len();
        let mut native = Vec::new();
        for p in t.partitions {
            let mut elsewhere = None;
            let partition = u32::try_from(p.partition).ok();
            let outcome = match (topic, partition) {
                (Err(c), _) => Outcome::Decided(c, None),
                (Ok(r), Some(i)) if (i as usize) < r.partitions.len() => {
                    let group = view.group_of(r.resource_id, i);
                    let replica = group.and_then(|g| at.groups.get(&g));
                    elsewhere = group.filter(|_| replica.is_none()).and_then(|g| at.leaders.leader(g, view.now));
                    let fenced = replica.and_then(|rep| epoch_check(rep, p.current_leader_epoch));
                    match (u64::try_from(p.fetch_offset), fenced) {
                        (_, Some((c, leader))) => Outcome::Decided(c, leader),
                        (Err(_), None) => Outcome::Decided(code::OFFSET_OUT_OF_RANGE, None),
                        (Ok(fetch_offset), None) => {
                            native.push(lotse_proto::FetchPartition {
                                partition: i,
                                fetch_offset,
                                leader_term: u64::try_from(p.current_leader_epoch).unwrap_or(0),
                                max_bytes: u32::try_from(p.partition_max_bytes).unwrap_or(0),
                            });
                            Outcome::Native { resource: ri, partition: native.len() - 1 }
                        }
                    }
                }
                (Ok(_), _) => Outcome::Decided(code::UNKNOWN_TOPIC_OR_PARTITION, None),
            };
            out.partitions.push(PartitionOut { index: p.partition, outcome, elsewhere });
        }
        if let (Ok(r), false) = (topic, native.is_empty()) {
            resources.push(FetchResource { resource_id: r.resource_id, partitions: native });
        }
        topics.push(out);
    }

    let ctx = FetchCtx {
        header: at.header,
        listener: at.listener,
        committed,
        topics,
        brokers: known.brokers,
        sessions: at.fetch_sessions.clone(),
        session: applied.view,
    };
    let then = if resources.is_empty() {
        let none = Response::Fetch(lotse_proto::FetchResponse { throttle_ms: 0, resources: Vec::new() });
        Then::Answer(ctx.answer(&none))
    } else {
        let native = Request::Fetch(lotse_proto::FetchRequest {
            max_wait_ms: u32::try_from(f.max_wait_ms).unwrap_or(0),
            min_bytes: u32::try_from(f.min_bytes).unwrap_or(0),
            max_bytes: u32::try_from(f.max_bytes).unwrap_or(0),
            isolation: native_isolation,
            resources,
            // Kafka's brokers serve a consumer from a follower from version
            // 11 on, the version that names the client's rack.
            allow_follower: version >= 11,
            zone: Some(f.rack_id).filter(|r| version >= 11 && !r.is_empty()),
        });
        Then::Native(Box::new((native, KafkaCtx::Fetch(ctx))))
    };
    Plan { side: Vec::new(), then, denied }
}

/// The native records as Kafka's: every batch through [`batch::to_kafka`].
pub(super) fn kafka_records(native: &Bytes) -> Result<Bytes, String> {
    let mut out = BytesMut::with_capacity(native.len());
    let mut rest = native.clone();
    while !rest.is_empty() {
        let (b, after) = Batch::parse(&rest).map_err(|e| e.to_string())?;
        batch::to_kafka(&b, &mut out).map_err(|e| format!("batch at offset {}: {e}", b.base_offset()))?;
        rest = after;
    }
    Ok(out.freeze())
}

impl FetchCtx {
    /// Kafka's answer to the native `response`.
    pub(super) fn answer(self, response: &Response) -> Reply {
        let version = self.header.api_version;
        let (native, refused) = match response {
            Response::Fetch(r) => (Some(r), None),
            other => {
                let c = refusal(other)
                    .map_or(code::UNKNOWN_SERVER_ERROR, |(c, _)| kafka_error(c, code::TOPIC_AUTHORIZATION_FAILED));
                (None, Some(c))
            }
        };
        let mut leaders: BTreeSet<NodeId> = BTreeSet::new();
        let mut responses = Vec::new();
        // What each partition's answer says, for the session to judge.
        let mut sent = Vec::new();
        for t in self.topics {
            let mut partitions = Vec::new();
            for p in t.partitions {
                let mut o = PartitionData {
                    partition_index: p.index,
                    high_watermark: -1,
                    records: Some(Bytes::new()),
                    aborted_transactions: None,
                    ..Default::default()
                };
                let mut leader = None;
                match p.outcome {
                    Outcome::Decided(c, named) => {
                        o.error_code = c;
                        leader = named.or(p.elsewhere);
                    }
                    Outcome::Native { resource, partition } => {
                        match native.and_then(|r| r.resources.get(resource)?.partitions.get(partition)) {
                            Some(np) => {
                                // A native FENCED_LEADER_TERM is always a client
                                // behind (`FENCED_LEADER_EPOCH`): the translation
                                // refused an epoch above the term, and terms only rise.
                                o.error_code = kafka_error(np.error, code::TOPIC_AUTHORIZATION_FAILED);
                                if matches!(np.error, ErrorCode::NONE | ErrorCode::OFFSET_OUT_OF_RANGE) {
                                    o.high_watermark = offset(np.high_watermark);
                                    o.last_stable_offset = offset(np.last_stable_offset);
                                    o.log_start_offset = offset(np.log_start_offset);
                                }
                                if np.error == ErrorCode::NONE {
                                    match kafka_records(&np.records) {
                                        Ok(records) => o.records = Some(records),
                                        Err(why) => {
                                            tracing::error!(%why, "a stored batch cannot be written as Kafka's");
                                            o.error_code = code::CORRUPT_MESSAGE;
                                        }
                                    }
                                    if self.committed {
                                        o.aborted_transactions = Some(
                                            np.aborted_txns
                                                .iter()
                                                .map(|a| AbortedTransaction {
                                                    producer_id: offset(a.producer_id),
                                                    first_offset: offset(a.first_offset),
                                                    ..Default::default()
                                                })
                                                .collect(),
                                        );
                                    }
                                    // Named only to a client that sent its rack.
                                    if let Some(n) = np.preferred_replica {
                                        o.preferred_read_replica = node_id(n);
                                    }
                                }
                                leader = np.leader_hint.map(|h| (NodeId::from(h.leader), h.term)).or(p.elsewhere);
                            }
                            None => o.error_code = refused.unwrap_or(code::UNKNOWN_SERVER_ERROR),
                        }
                    }
                }
                // KIP-951: where the leader is, so the client moves without
                // asking for metadata first.
                if matches!(o.error_code, code::NOT_LEADER_OR_FOLLOWER | code::FENCED_LEADER_EPOCH)
                    && version >= 12
                    && let Some((node, term)) = leader.filter(|(n, _)| *n != 0)
                {
                    o.current_leader = LeaderIdAndEpoch {
                        leader_id: node_id(node),
                        leader_epoch: i32::try_from(term).unwrap_or(i32::MAX),
                        ..Default::default()
                    };
                    leaders.insert(node);
                }
                sent.push(Sent {
                    key: (t.key.clone(), o.partition_index),
                    high_watermark: o.high_watermark,
                    last_stable_offset: o.last_stable_offset,
                    log_start_offset: o.log_start_offset,
                    // A batch that is not data has bytes too, and must reach
                    // the consumer so it moves on.
                    records: o.records.as_ref().is_some_and(|r| !r.is_empty()),
                    error: o.error_code,
                    preferred_replica: o.preferred_read_replica != -1,
                });
                partitions.push(o);
            }
            responses.push(FetchableTopicResponse {
                topic: t.name,
                topic_id: t.topic_id,
                partitions,
                ..Default::default()
            });
        }
        let answered = self.sessions.lock().expect("fetch sessions lock").answered(&self.session, &sent);
        // Built in step with the partitions: a shorter list would leave
        // partitions out without a sound.
        debug_assert_eq!(answered.include.len(), sent.len());
        let mut include = answered.include.into_iter();
        for t in &mut responses {
            t.partitions.retain(|_| include.next().unwrap_or(false));
        }
        if matches!(self.session, SessionView::Incremental { .. }) {
            responses.retain(|t| !t.partitions.is_empty());
        }
        if answered.error != code::NONE {
            leaders.clear();
        }
        let mut out = FetchResponse {
            error_code: answered.error,
            session_id: answered.session_id,
            responses,
            throttle_time_ms: native.map_or(0, |r| i32::try_from(r.throttle_ms).unwrap_or(i32::MAX)),
            ..Default::default()
        };
        if version >= 16 {
            let named: Vec<lotse_proto::Broker> =
                self.brokers.into_iter().filter(|b| leaders.contains(&NodeId::from(b.node_id))).collect();
            out.node_endpoints = advertised(&self.listener, &named)
                .into_iter()
                .map(|(node_id, host, port, rack)| NodeEndpoint { node_id, host, port, rack, ..Default::default() })
                .collect();
        }
        Reply::Frame(frame::encode_response(&self.header, &KafkaResponse::Fetch(out)))
    }
}

/// An offset or producer id as Kafka's int64; Lotse's fit.
fn offset(n: u64) -> i64 {
    i64::try_from(n).unwrap_or(i64::MAX)
}
