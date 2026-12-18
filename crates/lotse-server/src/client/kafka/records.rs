//! Kafka's `DeleteRecords` (ADR 0161): the native `DeleteRecords`, which each
//! partition's leader serves by writing a log-start batch.
//!
//! Each topic is checked as Kafka's `handleDeleteRecordsRequest` checks it,
//! with Lotse's rule that what a principal may not see is unknown to it (ADR
//! 0039): a topic it does not see is `UNKNOWN_TOPIC_OR_PARTITION`, one it sees
//! but may not delete from (`DELETE` on the topic, by a role or an ACL)
//! `TOPIC_AUTHORIZATION_FAILED`, audited. Then each partition: one the topic
//! does not have 3, a negative offset other than −1 `OFFSET_OUT_OF_RANGE`, a
//! topic whose `cleanup.policy` lacks `delete` `POLICY_VIOLATION`, and
//! `UNSUPPORTED_VERSION` while cluster version 0.4 is in force
//! (`NOT_LEADER_OR_FOLLOWER` while this node cannot tell, ADR 0164), nothing
//! sent for any of them. The leader decides the rest.

use lotse_kafka::frame::{KafkaResponse, RequestHeader};
use lotse_kafka::messages::delete_records_response::{DeleteRecordsPartitionResult, DeleteRecordsTopicResult};
use lotse_kafka::messages::{DeleteRecordsRequest, DeleteRecordsResponse};
use lotse_proto::{
    DeleteRecordsPartition, DeleteRecordsResource, ErrorCode, MetadataRequest, Request, Response, delete_records, kind,
};

use super::{KafkaCtx, Plan, Reply, Then, Translating, code, kafka_error, kafka_name_ok, refusal, unseen_code};
use crate::metadata::Cleanup;
use crate::replica::StateMachine;

/// What the answer to a `DeleteRecords` needs.
pub(crate) struct DeleteRecordsCtx {
    header: RequestHeader,
    topics: Vec<(String, Vec<(i32, Outcome)>)>,
}

enum Outcome {
    /// Answered by the translation with Kafka's code.
    Decided(i16),
    /// Answered by the native answer, at these positions.
    Native { resource: usize, partition: usize },
}

/// `DeleteRecords`, within the listener's tenant.
pub(super) fn delete_records<R: lotse_rt::Runtime, S: StateMachine>(
    at: Translating<'_, R, S>,
    r: DeleteRecordsRequest,
) -> Plan {
    let view = at.view;
    let tenant = at.listener.tenant.clone();
    // A partition's leader may answer `NOT_LEADER_OR_FOLLOWER`, which Kafka's clients retry; so does this node while
    // it cannot tell whether 0.5 is in force (ADR 0164).
    let too_early = at.kafka_version().refusal(code::UNSUPPORTED_VERSION, code::NOT_LEADER_OR_FOLLOWER);
    let asked: Vec<String> = r.topics.iter().map(|t| t.name.clone()).filter(|n| kafka_name_ok(n)).collect();
    let known = crate::client::metadata(
        &MetadataRequest { names: if asked.is_empty() { vec![String::new()] } else { asked } },
        view,
        at.groups,
        (at.principal, at.host),
    );
    let meta = view.admin.metadata.and_then(|g| at.groups.get(&g)).map(|rep| rep.metadata());

    let mut denied = Vec::new();
    let mut topics = Vec::new();
    let mut resources: Vec<DeleteRecordsResource> = Vec::new();
    for t in r.topics {
        let res = known.resources.iter().find(|x| x.name == t.name && kafka_name_ok(&t.name));
        let topic: Result<&lotse_proto::ResourceMetadata, i16> = match res {
            Some(x) if x.error == ErrorCode::NONE && x.kind == kind::STREAM && x.tenant == tenant => {
                let probe = Request::DeleteRecords(lotse_proto::DeleteRecordsRequest {
                    resources: vec![DeleteRecordsResource { resource_id: x.resource_id, partitions: Vec::new() }],
                    timeout_ms: 0,
                });
                match view.access.check(at.principal, at.host, &probe) {
                    Ok(()) => Ok(x),
                    Err(_) => {
                        denied.push(probe);
                        Err(code::TOPIC_AUTHORIZATION_FAILED)
                    }
                }
            }
            // This node's state may be behind (ADR 0145): the client asks
            // for metadata and tries again.
            Some(x) if x.error == ErrorCode::NOT_LEADER => Err(code::NOT_LEADER_OR_FOLLOWER),
            _ => {
                Err(unseen_code(view.access, at.principal, at.host, &tenant, &t.name, code::UNKNOWN_TOPIC_OR_PARTITION))
            }
        };
        let compact_only = topic.is_ok_and(|x| {
            meta.and_then(|m| m.streams.get(&x.resource_id))
                .is_some_and(|s| s.settings.cleanup == Some(Cleanup::Compact))
        });
        let ri = resources.len();
        let mut native = Vec::new();
        let mut outs = Vec::new();
        for p in t.partitions {
            let outcome = match (&topic, u32::try_from(p.partition_index)) {
                (Err(c), _) => Outcome::Decided(*c),
                (Ok(x), Ok(i)) if (i as usize) < x.partitions.len() => {
                    if p.offset < delete_records::HIGH_WATERMARK {
                        Outcome::Decided(code::OFFSET_OUT_OF_RANGE)
                    } else if compact_only {
                        Outcome::Decided(code::POLICY_VIOLATION)
                    } else if let Some(c) = too_early {
                        Outcome::Decided(c)
                    } else {
                        native.push(DeleteRecordsPartition { partition: i, offset: p.offset });
                        Outcome::Native { resource: ri, partition: native.len() - 1 }
                    }
                }
                (Ok(_), _) => Outcome::Decided(code::UNKNOWN_TOPIC_OR_PARTITION),
            };
            outs.push((p.partition_index, outcome));
        }
        if let (Ok(x), false) = (&topic, native.is_empty()) {
            resources.push(DeleteRecordsResource { resource_id: x.resource_id, partitions: native });
        }
        topics.push((t.name, outs));
    }
    let ctx = DeleteRecordsCtx { header: at.header, topics };
    let then = if resources.is_empty() {
        Then::Answer(ctx.answer(&Response::DeleteRecords(lotse_proto::DeleteRecordsResponse { resources: vec![] })))
    } else {
        // A negative timeout waits for nothing, as Kafka reads it.
        let timeout_ms = u32::try_from(r.timeout_ms.max(0)).unwrap_or(0);
        let native = Request::DeleteRecords(lotse_proto::DeleteRecordsRequest { resources, timeout_ms });
        Then::Native(Box::new((native, KafkaCtx::DeleteRecords(ctx))))
    };
    Plan { side: Vec::new(), then, denied }
}

impl DeleteRecordsCtx {
    /// Kafka's answer: each partition's code and, written, its low watermark,
    /// else −1 as Kafka answers.
    pub(super) fn answer(self, response: &Response) -> Reply {
        let (native, refused) = match response {
            Response::DeleteRecords(r) => (Some(r), None),
            other => {
                let c = refusal(other)
                    .map_or(code::UNKNOWN_SERVER_ERROR, |(c, _)| kafka_error(c, code::TOPIC_AUTHORIZATION_FAILED));
                (None, Some(c))
            }
        };
        let topics = self
            .topics
            .into_iter()
            .map(|(name, partitions)| DeleteRecordsTopicResult {
                name,
                partitions: partitions
                    .into_iter()
                    .map(|(partition_index, outcome)| {
                        let (error_code, low) = match outcome {
                            Outcome::Decided(c) => (c, None),
                            Outcome::Native { resource, partition } => {
                                let answered =
                                    native.and_then(|r| r.resources.get(resource)?.partitions.get(partition));
                                match (answered, refused) {
                                    (Some(np), _) if np.error == ErrorCode::NONE => {
                                        (code::NONE, Some(np.low_watermark))
                                    }
                                    (Some(np), _) => (partition_code(np.error), None),
                                    (None, Some(c)) => (c, None),
                                    (None, None) => (code::UNKNOWN_SERVER_ERROR, None),
                                }
                            }
                        };
                        DeleteRecordsPartitionResult {
                            partition_index,
                            low_watermark: low.map_or(-1, |l| i64::try_from(l).unwrap_or(i64::MAX)),
                            error_code,
                            ..Default::default()
                        }
                    })
                    .collect(),
                ..Default::default()
            })
            .collect();
        let out = DeleteRecordsResponse { topics, ..Default::default() };
        Reply::Frame(lotse_kafka::frame::encode_response(&self.header, &KafkaResponse::DeleteRecords(out)))
    }
}

/// A partition's native code in Kafka's terms: the leader refuses a stream
/// that compacts only with `INVALID_REQUEST` when this node did not know it
/// yet, which is Kafka's `POLICY_VIOLATION`.
fn partition_code(native: ErrorCode) -> i16 {
    match native {
        ErrorCode::INVALID_REQUEST => code::POLICY_VIOLATION,
        e => kafka_error(e, code::TOPIC_AUTHORIZATION_FAILED),
    }
}
