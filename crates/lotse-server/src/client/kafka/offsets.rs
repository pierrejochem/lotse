//! Kafka's `ListOffsets` (versions 1 to 11) and `OffsetForLeaderEpoch`
//! (2 to 4), by topic name within the listener's tenant, answered by the
//! partition's leader as Kafka's are.
//!
//! `ListOffsets` becomes the native `ListOffsets` (ADR 0059) for the log's
//! ends: −1 latest, −2 earliest, −4 (earliest local) as −2. A time the
//! leader answers from its log here, by Kafka's rule: the first record at or
//! after it, where the native answer names its batch; a time no record
//! reaches is answered with offset −1, as Kafka answers it. −3 asks for the
//! record with the largest timestamp (KIP-734), which the leader finds in
//! its log here too. −5 and −6 ask about tiered storage, which
//! Lotse does not have: offset −1, as a Kafka broker without it answers.
//! The leader epoch is the Raft term, as Kafka 4.4.0's `UnifiedLog` names it,
//! so a consumer can check its position with `OffsetForLeaderEpoch`: the
//! batch's for a time and for −3, the leader's current one for −1, the term
//! of the entry at the log start for −2 and −4 (the current one when the log
//! is empty); −1 only where no offset is found.
//!
//! `OffsetForLeaderEpoch` has no native request: the leader answers from
//! its replica's terms ([`Replica::end_offset_for_term`]), the leader epoch
//! being the Raft term.

use std::collections::BTreeSet;

use lotse_kafka::frame::{self, KafkaResponse, RequestHeader};
use lotse_kafka::messages::list_offsets_response::{ListOffsetsPartitionResponse, ListOffsetsTopicResponse};
use lotse_kafka::messages::offset_for_leader_epoch_response::{EpochEndOffset, OffsetForLeaderTopicResult};
use lotse_kafka::messages::{
    ListOffsetsRequest, ListOffsetsResponse, OffsetForLeaderEpochRequest, OffsetForLeaderEpochResponse,
};
use lotse_proto::{
    ErrorCode, ListOffsetsPartition, ListOffsetsResource, MetadataRequest, Request, Response, isolation, kind,
    list_offsets,
};
use lotse_raft::Role;

use super::{
    KafkaCtx, Plan, Reply, Then, Translating, code, epoch_check, kafka_error, kafka_name_ok, refusal, unseen_code,
};
use crate::replica::{Error, Replica, StateMachine};

/// Kafka's special timestamps beyond Lotse's own −1 and −2.
const MAX_TIMESTAMP: i64 = -3;
const EARLIEST_LOCAL_TIMESTAMP: i64 = -4;
const LATEST_TIERED_TIMESTAMP: i64 = -5;
const EARLIEST_PENDING_UPLOAD_TIMESTAMP: i64 = -6;

/// A partition answered by the translation: error, offset, timestamp and
/// leader epoch.
type Found = (i16, i64, i64, i32);

/// What no record answers: Kafka's unknown offset and timestamp.
const NOTHING: Found = (code::NONE, -1, -1, -1);

/// The streams of the listener's tenant a request names, as the principal
/// may see them, each the stream or Kafka's code for why not; `denied`
/// gains the native requests the principal's roles refused, for the audit
/// log. Both requests here need the read role, as the native `ListOffsets`.
fn topics<'v, R: lotse_rt::Runtime, S: StateMachine>(
    at: &Translating<'_, R, S>,
    names: &[String],
    known: &'v lotse_proto::MetadataResponse,
    denied: &mut Vec<Request>,
) -> Vec<Result<&'v lotse_proto::ResourceMetadata, i16>> {
    let tenant = at.listener.tenant.as_str();
    names
        .iter()
        .map(|name| {
            let res = known.resources.iter().find(|r| &r.name == name).filter(|_| kafka_name_ok(name));
            match res {
                Some(r) if r.error == ErrorCode::NONE && r.kind == kind::STREAM && r.tenant == tenant => {
                    let probe = Request::ListOffsets(lotse_proto::ListOffsetsRequest {
                        isolation: isolation::UNCOMMITTED,
                        resources: vec![ListOffsetsResource { resource_id: r.resource_id, partitions: Vec::new() }],
                        allow_follower: false,
                    });
                    match at.view.access.check(at.principal, at.host, &probe) {
                        Ok(()) => Ok(r),
                        Err(_) => {
                            denied.push(probe);
                            Err(code::TOPIC_AUTHORIZATION_FAILED)
                        }
                    }
                }
                // This node's state may be behind (ADR 0145): ask again.
                Some(r) if r.error == ErrorCode::NOT_LEADER => Err(code::NOT_LEADER_OR_FOLLOWER),
                _ => Err(unseen_code(
                    at.view.access,
                    at.principal,
                    at.host,
                    tenant,
                    name,
                    code::UNKNOWN_TOPIC_OR_PARTITION,
                )),
            }
        })
        .collect()
}

/// What the principal may see of `names`.
fn known<R: lotse_rt::Runtime, S: StateMachine>(
    at: &Translating<'_, R, S>,
    names: &[String],
) -> lotse_proto::MetadataResponse {
    let asked: BTreeSet<String> = names.iter().filter(|n| kafka_name_ok(n)).cloned().collect();
    crate::client::metadata(
        &MetadataRequest { names: if asked.is_empty() { vec![String::new()] } else { asked.into_iter().collect() } },
        at.view,
        at.groups,
        (at.principal, at.host),
    )
}

/// The replica of partition `index` of `res` when this node leads it, or
/// Kafka's code for why it does not answer here.
fn leader_replica<'g, R: lotse_rt::Runtime, S: StateMachine>(
    at: &Translating<'g, R, S>,
    res: &lotse_proto::ResourceMetadata,
    index: i32,
) -> Result<&'g Replica<R, S>, i16> {
    let i = u32::try_from(index).ok().filter(|i| (*i as usize) < res.partitions.len());
    let Some(i) = i else { return Err(code::UNKNOWN_TOPIC_OR_PARTITION) };
    match at.view.group_of(res.resource_id, i).map(|g| at.groups.get(&g)) {
        Some(Some(r)) if r.raft_ref().role() == Role::Leader => Ok(r),
        Some(_) => Err(code::NOT_LEADER_OR_FOLLOWER),
        None => Err(code::UNKNOWN_TOPIC_OR_PARTITION),
    }
}

/// What the answer to a `ListOffsets` needs.
pub(crate) struct ListOffsetsCtx {
    header: RequestHeader,
    topics: Vec<(String, Vec<PartitionOut>)>,
}

struct PartitionOut {
    index: i32,
    outcome: Outcome,
}

enum Outcome {
    Decided(Found),
    /// Answered by the native answer, at these positions; `by_time` when
    /// the client asked for a time, whose miss Kafka answers with −1.
    /// `epoch` is the term Kafka names for that end of the log when this node leads, −1 when it answers only to say who does.
    Native {
        resource: usize,
        partition: usize,
        by_time: bool,
        epoch: i32,
    },
}

/// `ListOffsets`.
pub(super) async fn list_offsets<R: lotse_rt::Runtime, S: StateMachine>(
    at: Translating<'_, R, S>,
    l: ListOffsetsRequest,
) -> Result<Plan, Error> {
    let names: Vec<String> = l.topics.iter().map(|t| t.name.clone()).collect();
    let known = known(&at, &names);
    let mut denied = Vec::new();
    let found = topics(&at, &names, &known, &mut denied);
    let committed = l.isolation_level == 1;
    let mut out = Vec::new();
    let mut resources: Vec<ListOffsetsResource> = Vec::new();
    for (t, topic) in l.topics.into_iter().zip(found) {
        let ri = resources.len();
        let mut native = Vec::new();
        let mut partitions = Vec::new();
        for p in t.partitions {
            let decided = |c: i16| Outcome::Decided((c, -1, -1, -1));
            let outcome = match topic {
                Err(c) => decided(c),
                Ok(res) => match leader_replica(&at, res, p.partition_index) {
                    // The native answer says why this node does not answer,
                    // and names the leader; only Lotse's own timestamps go
                    // there, which a native leader takes.
                    Err(code::NOT_LEADER_OR_FOLLOWER) if p.timestamp >= list_offsets::EARLIEST => {
                        native
                            .push(ListOffsetsPartition { partition: p.partition_index as u32, timestamp: p.timestamp });
                        Outcome::Native {
                            resource: ri,
                            partition: native.len() - 1,
                            by_time: p.timestamp >= 0,
                            epoch: -1,
                        }
                    }
                    Err(code::NOT_LEADER_OR_FOLLOWER) if p.timestamp == EARLIEST_LOCAL_TIMESTAMP => {
                        let timestamp = list_offsets::EARLIEST;
                        native.push(ListOffsetsPartition { partition: p.partition_index as u32, timestamp });
                        Outcome::Native { resource: ri, partition: native.len() - 1, by_time: false, epoch: -1 }
                    }
                    Err(c) => decided(c),
                    Ok(replica) => match epoch_check(replica, p.current_leader_epoch) {
                        Some((c, _)) => decided(c),
                        None => match p.timestamp {
                            LATEST_TIERED_TIMESTAMP | EARLIEST_PENDING_UPLOAD_TIMESTAMP => Outcome::Decided(NOTHING),
                            MAX_TIMESTAMP => Outcome::Decided(largest_timestamp(replica, committed).await?),
                            t if t >= 0 => Outcome::Decided(record_at(replica, t, committed).await?),
                            t => {
                                let timestamp = if t == EARLIEST_LOCAL_TIMESTAMP { list_offsets::EARLIEST } else { t };
                                native.push(ListOffsetsPartition { partition: p.partition_index as u32, timestamp });
                                // Kafka: the leader's epoch for the end, the epoch of the first entry
                                // for the start.
                                let term = match timestamp {
                                    list_offsets::EARLIEST => replica.start_term().await?,
                                    _ => None,
                                }
                                .unwrap_or_else(|| replica.raft_ref().term());
                                let epoch = i32::try_from(term).unwrap_or(i32::MAX);
                                Outcome::Native { resource: ri, partition: native.len() - 1, by_time: false, epoch }
                            }
                        },
                    },
                },
            };
            partitions.push(PartitionOut { index: p.partition_index, outcome });
        }
        if let (Ok(res), false) = (topic, native.is_empty()) {
            resources.push(ListOffsetsResource { resource_id: res.resource_id, partitions: native });
        }
        out.push((t.name, partitions));
    }
    let ctx = ListOffsetsCtx { header: at.header, topics: out };
    let then = if resources.is_empty() {
        Then::Answer(ctx.answer(&Response::ListOffsets(lotse_proto::ListOffsetsResponse { resources: Vec::new() })))
    } else {
        let native = Request::ListOffsets(lotse_proto::ListOffsetsRequest {
            isolation: if committed { isolation::COMMITTED } else { isolation::UNCOMMITTED },
            resources,
            // Kafka's consumers ask the leader.
            allow_follower: false,
        });
        Then::Native(Box::new((native, KafkaCtx::ListOffsets(ctx))))
    };
    Ok(Plan { side: Vec::new(), then, denied })
}

/// Kafka's `MAX_TIMESTAMP` from the leader's log, below the end a reader of
/// that isolation sees, as Kafka bounds it: the record's offset and
/// timestamp and its batch's leader epoch.
async fn largest_timestamp<R: lotse_rt::Runtime, S: StateMachine>(
    replica: &Replica<R, S>,
    committed: bool,
) -> Result<Found, Error> {
    // The same bounds as the native `Fetch` and `ListOffsets`.
    let end = replica.readable_end(committed);
    Ok(match crate::client::offsets::by_max_time(replica.log(), replica.log_start(), end).await? {
        Some((offset, timestamp, term)) => {
            (code::NONE, i64::try_from(offset).unwrap_or(i64::MAX), timestamp, i32::try_from(term).unwrap_or(i32::MAX))
        }
        None => NOTHING,
    })
}

/// A time from the leader's log, below the end a reader of that isolation
/// sees: the first record at or after it, its timestamp and its batch's
/// leader epoch, as Kafka answers. The native answer names the batch, which
/// may begin with older records (ADR 0059); a Kafka consumer that seeks to
/// it would read those too.
async fn record_at<R: lotse_rt::Runtime, S: StateMachine>(
    replica: &Replica<R, S>,
    at: i64,
    committed: bool,
) -> Result<Found, Error> {
    let end = replica.readable_end(committed);
    Ok(match crate::client::offsets::record_by_time(replica.log(), replica.log_start(), at, end).await? {
        Some((offset, timestamp, term)) => {
            (code::NONE, i64::try_from(offset).unwrap_or(i64::MAX), timestamp, i32::try_from(term).unwrap_or(i32::MAX))
        }
        None => NOTHING,
    })
}

impl ListOffsetsCtx {
    pub(super) fn answer(self, response: &Response) -> Reply {
        let (native, refused) = match response {
            Response::ListOffsets(r) => (Some(r), None),
            other => {
                let c = refusal(other)
                    .map_or(code::UNKNOWN_SERVER_ERROR, |(c, _)| kafka_error(c, code::TOPIC_AUTHORIZATION_FAILED));
                (None, Some(c))
            }
        };
        let versioned = self.header.api_version >= 4;
        let topics = self
            .topics
            .into_iter()
            .map(|(name, partitions)| {
                let partitions = partitions
                    .into_iter()
                    .map(|p| {
                        let (error_code, offset, timestamp, leader_epoch) = match p.outcome {
                            Outcome::Decided(found) => found,
                            Outcome::Native { resource, partition, by_time, epoch } => {
                                match native.and_then(|r| r.resources.get(resource)?.partitions.get(partition)) {
                                    Some(np) if np.error != ErrorCode::NONE => {
                                        (kafka_error(np.error, code::TOPIC_AUTHORIZATION_FAILED), -1, -1, -1)
                                    }
                                    // A time no record reaches.
                                    Some(np) if by_time && np.timestamp == -1 => NOTHING,
                                    Some(np) => {
                                        (code::NONE, i64::try_from(np.offset).unwrap_or(i64::MAX), np.timestamp, epoch)
                                    }
                                    None => (refused.unwrap_or(code::UNKNOWN_SERVER_ERROR), -1, -1, -1),
                                }
                            }
                        };
                        // Before version 4 the field is not on the wire.
                        let leader_epoch = if versioned { leader_epoch } else { -1 };
                        ListOffsetsPartitionResponse {
                            partition_index: p.index,
                            error_code,
                            timestamp,
                            offset,
                            leader_epoch,
                            ..Default::default()
                        }
                    })
                    .collect();
                ListOffsetsTopicResponse { name, partitions, ..Default::default() }
            })
            .collect();
        let out = ListOffsetsResponse { topics, ..Default::default() };
        Reply::Frame(frame::encode_response(&self.header, &KafkaResponse::ListOffsets(out)))
    }
}

/// `OffsetForLeaderEpoch`: the leader answers each partition from its
/// replica's terms, at once.
pub(super) async fn offset_for_leader_epoch<R: lotse_rt::Runtime, S: StateMachine>(
    at: Translating<'_, R, S>,
    o: OffsetForLeaderEpochRequest,
) -> Result<Plan, Error> {
    let names: Vec<String> = o.topics.iter().map(|t| t.topic.clone()).collect();
    let known = known(&at, &names);
    let mut denied = Vec::new();
    let found = topics(&at, &names, &known, &mut denied);
    let mut topics_out = Vec::new();
    for (t, topic) in o.topics.into_iter().zip(found) {
        let mut partitions = Vec::new();
        for p in t.partitions {
            let replica = topic.and_then(|res| leader_replica(&at, res, p.partition));
            let (error_code, leader_epoch, end_offset) = match replica {
                Err(c) => (c, -1, -1),
                Ok(replica) => match epoch_check(replica, p.current_leader_epoch) {
                    Some((c, _)) => (c, -1, -1),
                    None => match u64::try_from(p.leader_epoch) {
                        // No epoch asked for: Kafka's undefined epoch and offset.
                        Err(_) => (code::NONE, -1, -1),
                        Ok(term) => match replica.end_offset_for_term(term).await? {
                            Some((term, end)) => (
                                code::NONE,
                                i32::try_from(term).unwrap_or(i32::MAX),
                                i64::try_from(end).unwrap_or(i64::MAX),
                            ),
                            None => (code::NONE, -1, -1),
                        },
                    },
                },
            };
            partitions.push(EpochEndOffset {
                error_code,
                partition: p.partition,
                leader_epoch,
                end_offset,
                ..Default::default()
            });
        }
        topics_out.push(OffsetForLeaderTopicResult { topic: t.topic, partitions, ..Default::default() });
    }
    let out = OffsetForLeaderEpochResponse { topics: topics_out, ..Default::default() };
    let frame = frame::encode_response(&at.header, &KafkaResponse::OffsetForLeaderEpoch(out));
    Ok(Plan { side: Vec::new(), then: Then::Answer(Reply::Frame(frame)), denied })
}
