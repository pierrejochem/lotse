//! Kafka's requests for a share group's offsets (KIP-932): `DescribeShareGroupOffsets` (versions 0 and 1),
//! `AlterShareGroupOffsets` and `DeleteShareGroupOffsets` (version 0), as Kafka 4.4.0's `KafkaApis`, group coordinator
//! and share coordinator answer them.
//!
//! A share group's offsets are the start offsets of its settled states in the coordinator group
//! ([`crate::share::states`]), so the coordinator's leader answers all three, once it applied an entry of its term
//! (`NOT_COORDINATOR` on any other node, `COORDINATOR_LOAD_IN_PROGRESS` before). The translation checks what
//! `KafkaApis` checks: the group (`DESCRIBE`, `READ` and `DELETE`, else `GROUP_AUTHORIZATION_FAILED`, audited), then
//! each topic (`DESCRIBE`, or `READ` to change it, else `TOPIC_AUTHORIZATION_FAILED`, audited; a name the principal may
//! not describe is refused so whether it is there or not, ADR 0165, and never told its topic id). Below cluster
//! version 0.5 there are no share groups: `UNSUPPORTED_VERSION`, or, while this node cannot tell,
//! `COORDINATOR_LOAD_IN_PROGRESS` (ADR 0164), and nothing is written.
//!
//! - A description is absence of data, never an error, for what has no offset: a partition no one fetched yet, a topic
//!   or a group that is not there, all answer a start offset of −1. The lag is the partition's high watermark less the
//!   start offset and less the offsets past it that are done with; for a partition led elsewhere the node asks its
//!   leader. Without topics named, every partition the group holds a state of, or its members read, is described, those
//!   of topics the principal may not describe left out.
//! - An alter needs a share group without members (`NON_EMPTY_GROUP`), or an id no group has, which it creates. One
//!   record starts every partition named anew, at a state epoch above the one held, so a partition's leader that still
//!   holds the state as it was can write nothing over it (`client/kafka/share.rs` says how it finds out).
//! - A deletion needs a share group without members too, and that it is there (`GROUP_ID_NOT_FOUND`). It takes the
//!   states of whole topics. The group stays when its last offsets go: only `DeleteGroups` removes it.
//!
//! Both changes are answered once their records applied, and run while no other change of the group and no share write
//! of it is in flight (`COORDINATOR_LOAD_IN_PROGRESS`, which Kafka's clients retry).

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;
use std::time::Duration;

use lotse_auth::roles::Operation;
use lotse_kafka::frame::{self, KafkaResponse, RequestHeader};
use lotse_kafka::messages::alter_share_group_offsets_response::{
    AlterShareGroupOffsetsResponsePartition as AlteredPartition, AlterShareGroupOffsetsResponseTopic as AlteredTopic,
};
use lotse_kafka::messages::delete_share_group_offsets_response::DeleteShareGroupOffsetsResponseTopic as DeletedTopic;
use lotse_kafka::messages::describe_share_group_offsets_response::{
    DescribeShareGroupOffsetsResponseGroup as DescribedGroup,
    DescribeShareGroupOffsetsResponsePartition as DescribedPartition,
    DescribeShareGroupOffsetsResponseTopic as DescribedTopic,
};
use lotse_kafka::messages::{
    AlterShareGroupOffsetsRequest, AlterShareGroupOffsetsResponse, DeleteShareGroupOffsetsRequest,
    DeleteShareGroupOffsetsResponse, DescribeShareGroupOffsetsRequest, DescribeShareGroupOffsetsResponse,
};
use lotse_kafka::wire;
use lotse_proto::{ErrorCode, Request, Response, TxnResource};
use lotse_rt::Runtime;

use super::group_admin::coordinator_code;
use super::groups::{Named, group_refusal, id_ok, known_of, resolve};
use super::share::leading_term;
use super::share_fetch::{group_probe, topic_probe};
use super::{KafkaCtx, Plan, Reply, Then, Translating, code, kafka_error, kafka_name_ok, topic_id};
use crate::access::acl_host;
use crate::audit::Event;
use crate::auth::Principal;
use crate::client::coord::{Busy, Then as Written};
use crate::client::groups::Standing;
use crate::client::{Clients, ClusterView, Outbox, ids};
use crate::groups::{GroupKind, Tp};
use crate::replica::{Replica, StateMachine};
use crate::share::record::{RecordError, ShareRecord, share_batch};
use crate::share::states::Held;
use crate::wire::GroupId;

type Groups<R, S> = BTreeMap<GroupId, Replica<R, S>>;

/// The tasks that ask other leaders for a description's end offsets, at most.
const MAX_END_JOBS: usize = 16;

/// How long the end offsets of a description may take to come.
pub(crate) const SHARE_ENDS_TIMEOUT: Duration = Duration::from_secs(10);

/// Kafka's message of `code`, for those these requests answer.
fn message(code: i16) -> Option<String> {
    let text = match code {
        code::UNKNOWN_TOPIC_OR_PARTITION => "This server does not host this topic-partition.",
        code::TOPIC_AUTHORIZATION_FAILED => "Topic authorization failed.",
        code::GROUP_AUTHORIZATION_FAILED => "Group authorization failed.",
        code::NON_EMPTY_GROUP => "The group is not empty.",
        code::INVALID_GROUP_ID => "The group id is invalid.",
        code::NOT_COORDINATOR => "This is not the correct coordinator.",
        code::COORDINATOR_LOAD_IN_PROGRESS => "The coordinator is loading and hence can't process requests.",
        code::COORDINATOR_NOT_AVAILABLE => "The coordinator is not available.",
        code::UNSUPPORTED_VERSION => "The version of API is not supported.",
        _ => return None,
    };
    Some(text.to_string())
}

/// A request past its translation, for the coordinator's leader ([`Clients::share_offsets`]).
pub(crate) struct ShareOffsetsCall {
    header: RequestHeader,
    tenant: String,
    call: Call,
}

enum Call {
    Describe(Vec<AskedGroup>),
    /// The group, the start offsets to set, and the answer once they are.
    Alter(String, Vec<(u64, u32, i64)>, AlterShareGroupOffsetsResponse),
    /// The group, the topics found, and the answer to the others: those refused, then those not there.
    Delete(String, Vec<(String, u64)>, [Vec<DeletedTopic>; 2]),
}

/// A group of a description.
struct AskedGroup {
    id: String,
    /// What the translation refused it with.
    refused: Option<i16>,
    /// The topics asked for, `None` for every partition the group has.
    topics: Option<Vec<AskedTopic>>,
}

struct AskedTopic {
    name: String,
    partitions: Vec<i32>,
    /// The stream and its number of partitions, `None` if there is none, or Kafka's code.
    stream: Result<Option<(u64, usize)>, i16>,
}

/// A record to write and what the audit log says of it.
type Change = (ShareRecord, Box<Event>);

/// The most partitions an audit record of a change of offsets names: one request may name thousands.
const MAX_AUDITED: usize = 100;

/// Start offsets of partitions, `(topic, partition, offset)`, as the audit log shows them; empty for none.
fn offsets_json(starts: impl Iterator<Item = (String, u32, i64)>) -> String {
    let (mut topics, mut named, mut more) = (BTreeMap::<String, BTreeMap<u32, i64>>::new(), 0usize, 0usize);
    // One that no one fetched yet holds no offset.
    for (topic, partition, start) in starts.filter(|(_, _, start)| *start >= 0) {
        if named < MAX_AUDITED {
            topics.entry(topic).or_default().insert(partition, start);
            named += 1;
        } else {
            more += 1;
        }
    }
    match (named, more) {
        (0, _) => String::new(),
        (_, 0) => serde_json::json!({ "offsets": topics }).to_string(),
        _ => serde_json::json!({ "offsets": topics, "more_partitions": more }).to_string(),
    }
}

/// What the answer to an alter or a deletion needs once its record is written.
pub(crate) struct ShareOffsetsCtx {
    header: RequestHeader,
    done: Done,
}

enum Done {
    Alter(AlterShareGroupOffsetsResponse),
    Delete(DeleteShareGroupOffsetsResponse),
}

impl Done {
    /// The answer that refuses the whole request.
    fn refused(&self, error_code: i16, why: Option<String>) -> KafkaResponse {
        let error_message = why.or_else(|| message(error_code)).map(wire::fit);
        match self {
            Done::Alter(_) => KafkaResponse::AlterShareGroupOffsets(AlterShareGroupOffsetsResponse {
                error_code,
                error_message,
                ..Default::default()
            }),
            Done::Delete(_) => KafkaResponse::DeleteShareGroupOffsets(DeleteShareGroupOffsetsResponse {
                error_code,
                error_message,
                ..Default::default()
            }),
        }
    }

    fn done(self) -> KafkaResponse {
        match self {
            Done::Alter(r) => KafkaResponse::AlterShareGroupOffsets(r),
            Done::Delete(r) => KafkaResponse::DeleteShareGroupOffsets(r),
        }
    }
}

impl ShareOffsetsCtx {
    /// Kafka's answer once the change applied, or why it was not written.
    pub(crate) fn answer(self, response: &Response) -> Reply {
        let error = match response {
            Response::Outcome(o) => coordinator_code(o.error),
            other => super::refusal(other).map_or(code::UNKNOWN_SERVER_ERROR, |(c, _)| coordinator_code(c)),
        };
        let kafka = if error == code::NONE { self.done.done() } else { self.done.refused(error, None) };
        Reply::Frame(frame::encode_response(&self.header, &kafka))
    }
}

/// What the audit log records of a refusal to describe `group`, or a stream of it.
fn describe_probe(group: &str, tenant: &str, resource: Option<u64>) -> Request {
    Request::OffsetFetch(lotse_proto::OffsetFetchRequest {
        group_id: group.into(),
        tenant: tenant.into(),
        require_stable: false,
        resources: resource
            .map(|resource_id| TxnResource { resource_id, partitions: Vec::new() })
            .into_iter()
            .collect(),
    })
}

fn call(at: &Translating<'_, impl Runtime, impl StateMachine>, call: Call, denied: Vec<Request>) -> Plan {
    let call = ShareOffsetsCall { header: at.header.clone(), tenant: at.listener.tenant.clone(), call };
    Plan { side: Vec::new(), then: Then::ShareOffsets(Box::new(call)), denied }
}

fn refuse(at: &Translating<'_, impl Runtime, impl StateMachine>, done: Done, code: i16, denied: Vec<Request>) -> Plan {
    let reply = Reply::Frame(frame::encode_response(&at.header, &done.refused(code, None)));
    Plan { side: Vec::new(), then: Then::Answer(reply), denied }
}

/// `DescribeShareGroupOffsets`: each group on its own.
pub(super) fn describe<R: Runtime, S: StateMachine>(
    at: Translating<'_, R, S>,
    r: DescribeShareGroupOffsetsRequest,
) -> Plan {
    let tenant = at.listener.tenant.as_str();
    let too_early = at.coordinator_too_early();
    let mut denied = Vec::new();
    let groups = r
        .groups
        .into_iter()
        .map(|g| {
            let refused = if at.view.access.describe_group_id(at.principal, at.host, tenant, &g.group_id).is_err() {
                denied.push(describe_probe(&g.group_id, tenant, None));
                Some(code::GROUP_AUTHORIZATION_FAILED)
            } else if !id_ok(&g.group_id) {
                Some(code::INVALID_GROUP_ID)
            } else {
                too_early
            };
            if refused.is_some() {
                return AskedGroup { id: g.group_id, refused, topics: None };
            }
            let topics = g.topics.map(|topics| {
                let named: Vec<Named> =
                    topics.iter().map(|t| Named { name: t.topic_name.clone(), id: [0; 16] }).collect();
                let known = known_of(&at, &named, false);
                topics
                    .into_iter()
                    .map(|t| {
                        let name = t.topic_name;
                        let stream = known.resources.iter().find(|x| x.name == name && kafka_name_ok(&name));
                        let stream = if !at.view.access.may(at.principal, at.host, Operation::Describe, tenant, &name) {
                            // Only a name a stream has is a resource to name in the audit log (ADR 0165).
                            let there = at.view.access.resources.iter().find(|(_, (n, t))| *n == name && t == tenant);
                            if let Some((&resource, _)) = there {
                                denied.push(describe_probe(&g.group_id, tenant, Some(resource)));
                            }
                            Err(code::TOPIC_AUTHORIZATION_FAILED)
                        } else {
                            match stream {
                                Some(x)
                                    if x.error == ErrorCode::NONE
                                        && x.kind == lotse_proto::kind::STREAM
                                        && x.tenant == tenant =>
                                {
                                    Ok(Some((x.resource_id, x.partitions.len())))
                                }
                                // This node's state may be behind (ADR 0145): the client asks again.
                                Some(x) if x.error == ErrorCode::NOT_LEADER => Err(code::COORDINATOR_LOAD_IN_PROGRESS),
                                _ => Ok(None),
                            }
                        };
                        AskedTopic { name, partitions: t.partitions, stream }
                    })
                    .collect()
            });
            AskedGroup { id: g.group_id, refused, topics }
        })
        .collect();
    call(&at, Call::Describe(groups), denied)
}

/// `AlterShareGroupOffsets`: `READ` on the group and on each topic. A partition is refused on its own: one the topic
/// lacks (`UNKNOWN_TOPIC_OR_PARTITION`), a start offset below −1 (`INVALID_REQUEST`; Kafka takes any and keeps it). −1
/// starts the partition where the group's `share.auto.offset.reset` says, as in Kafka.
pub(super) fn alter<R: Runtime, S: StateMachine>(at: Translating<'_, R, S>, r: AlterShareGroupOffsetsRequest) -> Plan {
    let mut answer = AlterShareGroupOffsetsResponse::default();
    let mut denied = Vec::new();
    let probe = || group_probe(&at.listener.tenant, &r.group_id, "");
    if let Some(code) = group_refusal(&at, &r.group_id, probe, &mut denied).or_else(|| at.coordinator_too_early()) {
        return refuse(&at, Done::Alter(answer), code, denied);
    }
    let named: Vec<Named> = r.topics.iter().map(|t| Named { name: t.topic_name.clone(), id: [0; 16] }).collect();
    let known = known_of(&at, &named, false);
    let found = resolve(&at, &named, false, &known, topic_probe, &mut denied);
    let mut starts = Vec::new();
    let mut taken = Vec::new();
    for (t, stream) in r.topics.into_iter().zip(found) {
        let partitions = t
            .partitions
            .iter()
            .map(|p| {
                let index = p.partition_index;
                let (error_code, error_message) = match stream {
                    Err(code) => (code, message(code)),
                    Ok(s) => match u32::try_from(index).ok().filter(|&i| (i as usize) < s.partitions.len()) {
                        None => (code::UNKNOWN_TOPIC_OR_PARTITION, message(code::UNKNOWN_TOPIC_OR_PARTITION)),
                        Some(_) if p.start_offset < -1 => {
                            (code::INVALID_REQUEST, Some(format!("{} is no start offset.", p.start_offset)))
                        }
                        Some(i) => {
                            starts.push((s.resource_id, i, p.start_offset));
                            (code::NONE, None)
                        }
                    },
                };
                AlteredPartition { partition_index: index, error_code, error_message, ..Default::default() }
            })
            .collect();
        let id = stream.map_or([0; 16], |s| topic_id(s.resource_id));
        let topic = AlteredTopic { topic_name: t.topic_name, topic_id: id, partitions, ..Default::default() };
        // The topics refused as a whole come first, as Kafka's broker merges the coordinator's answer into its own.
        if stream.is_err() { answer.responses.push(topic) } else { taken.push(topic) }
    }
    answer.responses.append(&mut taken);
    call(&at, Call::Alter(r.group_id, starts, answer), denied)
}

/// `DeleteShareGroupOffsets`: `DELETE` on the group (the consumer role, as `DeleteGroups`) and `READ` on each topic,
/// whose states go with all their partitions.
pub(super) fn delete<R: Runtime, S: StateMachine>(
    at: Translating<'_, R, S>,
    r: DeleteShareGroupOffsetsRequest,
) -> Plan {
    let tenant = at.listener.tenant.as_str();
    let mut denied = Vec::new();
    let refused = if at.view.access.delete_group_id(at.principal, at.host, tenant, &r.group_id).is_err() {
        denied.push(Request::DeleteGroups(lotse_proto::DeleteGroupsRequest {
            group_ids: vec![r.group_id.clone()],
            tenant: tenant.into(),
        }));
        Some(code::GROUP_AUTHORIZATION_FAILED)
    } else if !id_ok(&r.group_id) {
        Some(code::INVALID_GROUP_ID)
    } else {
        at.coordinator_too_early()
    };
    if let Some(code) = refused {
        return refuse(&at, Done::Delete(DeleteShareGroupOffsetsResponse::default()), code, denied);
    }
    let named: Vec<Named> = r.topics.into_iter().map(|t| Named { name: t.topic_name, id: [0; 16] }).collect();
    let known = known_of(&at, &named, false);
    let found = resolve(&at, &named, false, &known, topic_probe, &mut denied);
    let (mut there, mut hidden, mut missing) = (Vec::new(), Vec::new(), Vec::new());
    for (t, stream) in named.into_iter().zip(found) {
        match stream {
            Ok(s) => there.push((t.name, s.resource_id)),
            Err(code) => {
                let topic = refused_topic(t.name, [0; 16], code, message(code));
                if code == code::TOPIC_AUTHORIZATION_FAILED { hidden.push(topic) } else { missing.push(topic) }
            }
        }
    }
    call(&at, Call::Delete(r.group_id, there, [hidden, missing]), denied)
}

fn refused_topic(
    topic_name: String,
    topic_id: [u8; 16],
    error_code: i16,
    error_message: Option<String>,
) -> DeletedTopic {
    DeletedTopic { topic_name, topic_id, error_code, error_message, ..Default::default() }
}

/// End offsets for the node to ask other partitions' leaders for.
pub(crate) struct ShareEndsJob {
    /// The description it is for.
    pub(crate) key: u64,
    /// Streams and partitions.
    pub(crate) partitions: Vec<Tp>,
}

/// Descriptions waiting for end offsets.
#[derive(Default)]
pub(crate) struct ShareDescriptions {
    next: u64,
    pending: BTreeMap<u64, Pending>,
    jobs: Vec<ShareEndsJob>,
}

struct Pending {
    outbox: Arc<Outbox>,
    header: RequestHeader,
    response: DescribeShareGroupOffsetsResponse,
    /// The partitions whose lag is missing.
    asks: Vec<Ask>,
    /// The jobs not answered yet.
    left: usize,
    ends: BTreeMap<Tp, Result<u64, ErrorCode>>,
}

/// A partition of a description that waits for its end offset.
struct Ask {
    /// Its group, topic and partition in the answer.
    place: (usize, usize, usize),
    tp: Tp,
    /// Its start offset and the offsets done with past it: what the lag leaves out.
    behind: i64,
}

/// A partition's description from its state; and what its lag leaves out, `None` where it has none: no state, or one
/// whose start offset is not resolved yet.
fn described(partition_index: i32, held: Option<&Held>) -> (DescribedPartition, Option<i64>) {
    let p = DescribedPartition {
        partition_index,
        start_offset: held.map_or(-1, |h| h.settled.start_offset),
        leader_epoch: held.map_or(0, |h| h.leader_epoch),
        lag: -1,
        ..Default::default()
    };
    (p, held.and_then(|h| Some(h.settled.start_offset.saturating_add(h.delivery_complete()?))))
}

/// Puts the end offset, or why it is not known, into the answer. Kafka answers a partition whose end it could not get
/// with the error and none of the offsets.
fn end_known(p: &mut DescribedPartition, behind: i64, end: Result<u64, ErrorCode>) {
    match end {
        Ok(end) => p.lag = i64::try_from(end).unwrap_or(i64::MAX).saturating_sub(behind),
        Err(e) => {
            let error_code = kafka_error(e, code::TOPIC_AUTHORIZATION_FAILED);
            *p = DescribedPartition {
                partition_index: p.partition_index,
                lag: -1,
                error_code,
                error_message: Some(wire::fit(format!("the partition's end offset is not known: {e}"))),
                ..Default::default()
            };
        }
    }
}

impl Clients {
    /// Serves a share group offsets request on the coordinator's leader.
    pub(super) fn share_offsets<R: Runtime, S: StateMachine>(
        &mut self,
        outbox: Arc<Outbox>,
        call: ShareOffsetsCall,
        (principal, mechanism): (&Principal, u8),
        view: &ClusterView<'_>,
        groups: &mut Groups<R, S>,
    ) {
        let ShareOffsetsCall { header, tenant, call } = call;
        let ready = self.classic_ready(view, groups);
        let key = |id: &str| ids::key(&tenant, view.access.incarnation(&tenant), id);
        // Each change is in the audit log with the start offsets it takes away and those it sets.
        let actor = crate::audit::actor(principal, mechanism, view.access);
        let peer = outbox.peer.clone();
        let name = |r: u64| view.access.resources.get(&r).map_or_else(|| format!("resource:{r}"), |(n, _)| n.clone());
        match call {
            Call::Describe(asked) => {
                self.describe_share_offsets(outbox, header, &tenant, asked, ready, principal, view, groups);
            }
            Call::Alter(group, starts, answer) => {
                let ctx = ShareOffsetsCtx { header, done: Done::Alter(answer) };
                let key = key(&group);
                let checked = ready
                    .map_err(|c| (c, None))
                    .and_then(|()| self.empty_share_group(&key, &group, true, view, groups))
                    // Every partition was refused on its own, the group is one that could be altered: nothing to write.
                    .map(|()| match starts.is_empty() {
                        true => Vec::new(),
                        false => {
                            let states =
                                view.coordinator.and_then(|g| groups.get(&g)).map(|r| r.coordinator().shares());
                            let held = |r, p| Some(states?.get(&key, r, p)?.settled.start_offset);
                            let was = starts.iter().filter_map(|&(r, p, _)| Some((name(r), p, held(r, p)?)));
                            let set = starts.iter().map(|&(r, p, start)| (name(r), p, start));
                            let shown = (offsets_json(was), offsets_json(set));
                            let by = (&actor, peer.as_str());
                            let event = Self::group_event(by, view, "AlterShareGroupOffsets", &key, shown);
                            vec![(ShareRecord::Alter { group: key.clone(), starts }, event)]
                        }
                    });
                self.write_share_offsets(outbox, ctx, key, checked, view, groups);
            }
            Call::Delete(group, there, [mut responses, missing]) => {
                let key = key(&group);
                let checked = ready
                    .map_err(|c| (c, None))
                    .and_then(|()| self.empty_share_group(&key, &group, false, view, groups));
                let states = view.coordinator.and_then(|g| groups.get(&g)).map(|r| r.coordinator().shares());
                let mut held: BTreeMap<u64, Vec<(String, u32, i64)>> = BTreeMap::new();
                for ((r, p), h) in states.into_iter().flat_map(|s| s.of_group(&key)) {
                    held.entry(r).or_default().push((name(r), p, h.settled.start_offset));
                }
                let (gone, without): (Vec<_>, Vec<_>) = there.into_iter().partition(|(_, r)| held.contains_key(r));
                let resources: BTreeSet<u64> = gone.iter().map(|(_, r)| *r).collect();
                // As Kafka orders them: what may not be read, what is deleted, what has nothing to delete.
                responses.extend(gone.into_iter().map(|(name, r)| refused_topic(name, topic_id(r), code::NONE, None)));
                responses.extend(without.into_iter().map(|(name, _)| {
                    let why = "There is no offset information to delete.".to_string();
                    refused_topic(name, [0; 16], code::UNKNOWN_TOPIC_OR_PARTITION, Some(why))
                }));
                responses.extend(missing);
                let done = Done::Delete(DeleteShareGroupOffsetsResponse { responses, ..Default::default() });
                let delete = |r: u64| {
                    let shown = (offsets_json(held.remove(&r).unwrap_or_default().into_iter()), String::new());
                    let by = (&actor, peer.as_str());
                    let event = Self::group_event(by, view, "DeleteShareGroupOffsets", &key, shown);
                    (ShareRecord::Delete { group: key.clone(), resource: Some(r) }, event)
                };
                let checked = checked.map(|()| resources.into_iter().map(delete).collect());
                self.write_share_offsets(outbox, ShareOffsetsCtx { header, done }, key.clone(), checked, view, groups);
            }
        }
    }

    /// Whether the group under `key` is a share group without members and without a change or a share write in
    /// flight, or, with `create`, an id nothing is known of: else Kafka's code and message.
    fn empty_share_group<R: Runtime, S: StateMachine>(
        &self,
        key: &str,
        id: &str,
        create: bool,
        view: &ClusterView<'_>,
        groups: &Groups<R, S>,
    ) -> Result<(), (i16, Option<String>)> {
        let replica = view.coordinator.and_then(|g| groups.get(&g)).ok_or((code::NOT_COORDINATOR, None))?;
        let state = replica.coordinator().groups();
        let share = state.groups.get(key).is_some_and(|g| g.kind == GroupKind::Share);
        let not_found = |why: String| Err((code::GROUP_ID_NOT_FOUND, Some(why)));
        match self.standing(state, key) {
            Standing::Unknown if !create => return not_found(format!("Group {id} not found.")),
            Standing::Members if share => return Err((code::NON_EMPTY_GROUP, None)),
            Standing::Members | Standing::Empty if !share => {
                return not_found(format!("Group {id} is not a share group."));
            }
            _ => {}
        }
        if self.group_busy(key) || self.share_busy(key) {
            return Err((code::COORDINATOR_LOAD_IN_PROGRESS, None));
        }
        Ok(())
    }

    /// Writes `records`, all of the group under `key`, and answers once the last applied, which commits after the
    /// others; at once if there are none, or with why the request is refused.
    fn write_share_offsets<R: Runtime, S: StateMachine>(
        &mut self,
        outbox: Arc<Outbox>,
        ctx: ShareOffsetsCtx,
        key: String,
        records: Result<Vec<Change>, (i16, Option<String>)>,
        view: &ClusterView<'_>,
        groups: &mut Groups<R, S>,
    ) {
        let id = ctx.header.correlation_id as u32;
        let made = records.and_then(|records| {
            let made = records.into_iter().map(|(r, event)| Ok((share_batch(&r)?, event)));
            made.collect::<Result<Vec<_>, _>>().map_err(|e| match e {
                RecordError::TooLarge => (code::MESSAGE_TOO_LARGE, Some("name fewer partitions at once".into())),
                e => (code::UNKNOWN_SERVER_ERROR, Some(e.to_string())),
            })
        });
        let refused = |ctx: &ShareOffsetsCtx, (code, why)| {
            Reply::Frame(frame::encode_response(&ctx.header, &ctx.done.refused(code, why)))
        };
        let mut records = match made {
            Ok(records) => records,
            Err(why) => return outbox.kafka_fulfil(id, refused(&ctx, why)),
        };
        let Some((last, event)) = records.pop() else {
            let reply = Reply::Frame(frame::encode_response(&ctx.header, &ctx.done.done()));
            return outbox.kafka_fulfil(id, reply);
        };
        let (_, replica) = match Self::coordinator(view, groups) {
            Ok(c) => c,
            Err((e, _)) => return outbox.kafka_fulfil(id, refused(&ctx, (coordinator_code(e), None))),
        };
        for (record, event) in records {
            self.propose_record(replica, view.now, record, Busy::Free, None, Written::Changed(event));
        }
        outbox.expect(id, KafkaCtx::ShareOffsets(ctx));
        let then = Written::ShareOffsets(event);
        self.propose_record(replica, view.now, last, Busy::Group(key), Some((outbox, id)), then);
    }

    #[expect(clippy::too_many_arguments, reason = "what the request is, who asks and where it runs")]
    fn describe_share_offsets<R: Runtime, S: StateMachine>(
        &mut self,
        outbox: Arc<Outbox>,
        header: RequestHeader,
        tenant: &str,
        asked: Vec<AskedGroup>,
        ready: Result<(), i16>,
        principal: &Principal,
        view: &ClusterView<'_>,
        groups: &Groups<R, S>,
    ) {
        let coordinator = view.coordinator.and_then(|g| groups.get(&g)).map(|r| r.coordinator());
        let incarnation = view.access.incarnation(tenant);
        let streams: BTreeMap<u64, &[GroupId]> =
            view.streams.iter().map(|s| (s.resource_id, &s.partitions[..])).collect();
        let mut asks = Vec::new();
        let mut response = DescribeShareGroupOffsetsResponse::default();
        for g in asked {
            let refused = g.refused.or(ready.err());
            let (Some(coordinator), None) = (coordinator, refused) else {
                let error_code = refused.unwrap_or(code::NOT_COORDINATOR);
                let error_message = message(error_code);
                response.groups.push(DescribedGroup {
                    group_id: g.id,
                    error_code,
                    error_message,
                    ..Default::default()
                });
                continue;
            };
            let key = ids::key(tenant, incarnation, &g.id);
            let shares = coordinator.shares();
            let topics = g.topics.unwrap_or_else(|| {
                // Every partition with a state, and those the members read, whose states come with the first fetch.
                let mut all: BTreeMap<u64, BTreeSet<u32>> = BTreeMap::new();
                for ((r, p), _) in shares.of_group(&key) {
                    all.entry(r).or_default().insert(p);
                }
                let group = coordinator.groups().groups.get(&key).filter(|g| g.kind == GroupKind::Share);
                let read: BTreeSet<u64> =
                    group.into_iter().flat_map(|g| g.members.values()).flat_map(|m| m.subscribed.clone()).collect();
                for (r, partitions) in read.iter().filter_map(|r| Some((*r, streams.get(r)?))) {
                    all.entry(r).or_default().extend(0..partitions.len() as u32);
                }
                let host = acl_host(&outbox.peer);
                all.into_iter()
                    .filter_map(|(r, partitions)| {
                        let (name, _) =
                            view.access.resources.get(&r).filter(|(n, t)| t == tenant && kafka_name_ok(n))?;
                        let count = streams.get(&r)?.len();
                        view.access.may(principal, host, Operation::Describe, tenant, name).then(|| AskedTopic {
                            name: name.clone(),
                            partitions: partitions.into_iter().filter_map(|p| i32::try_from(p).ok()).collect(),
                            stream: Ok(Some((r, count))),
                        })
                    })
                    .collect()
            });
            // As Kafka orders them: the topics there are, those there are not, those that may not be described.
            let (mut there, mut missing, mut refused) = (Vec::new(), Vec::new(), Vec::new());
            let at = response.groups.len();
            for t in topics {
                let (resource, count) = t.stream.ok().flatten().unzip();
                let partitions = t.partitions.iter().enumerate().map(|(i, &index)| {
                    let mut p = match resource.zip(u32::try_from(index).ok()) {
                        Some((r, partition)) => {
                            let (p, behind) = described(index, shares.get(&key, r, partition));
                            // A state of a partition the stream has not: none is ever written.
                            if let Some(behind) = behind.filter(|_| count.is_some_and(|n| (partition as usize) < n)) {
                                asks.push(Ask { place: (at, there.len(), i), tp: (r, partition), behind });
                            }
                            p
                        }
                        None => described(index, None).0,
                    };
                    if let Err(code) = t.stream {
                        (p.error_code, p.error_message) = (code, message(code));
                    }
                    p
                });
                let partitions = partitions.collect();
                let topic = DescribedTopic {
                    topic_id: resource.map_or([0; 16], topic_id),
                    topic_name: t.name,
                    partitions,
                    ..Default::default()
                };
                match t.stream {
                    Ok(Some(_)) => there.push(topic),
                    Ok(None) => missing.push(topic),
                    Err(_) => refused.push(topic),
                }
            }
            there.append(&mut missing);
            there.append(&mut refused);
            response.groups.push(DescribedGroup { group_id: g.id, topics: there, ..Default::default() });
        }

        // The ends of the partitions led here are known; the others' leaders are asked, each partition once.
        let mut ends = BTreeMap::new();
        let mut elsewhere = Vec::new();
        for tp in asks.iter().map(|a| a.tp).collect::<BTreeSet<_>>() {
            let group = streams.get(&tp.0).and_then(|partitions| partitions.get(tp.1 as usize));
            match group.filter(|g| leading_term(groups, **g).is_some()).and_then(|g| groups.get(g)) {
                Some(replica) => {
                    ends.insert(tp, Ok(replica.readable_end(false)));
                }
                None => elsewhere.push(tp),
            }
        }
        let d = &mut self.share_descriptions;
        let key = d.next;
        d.next += 1;
        let each = elsewhere.len().div_ceil(MAX_END_JOBS).max(1);
        let jobs: Vec<_> = elsewhere.chunks(each).map(|tps| ShareEndsJob { key, partitions: tps.to_vec() }).collect();
        d.pending.insert(key, Pending { outbox, header, response, asks, left: jobs.len(), ends });
        d.jobs.extend(jobs);
        self.finish_share_description(key);
    }

    /// The end offsets for the node to ask for.
    pub(crate) fn take_share_ends_jobs(&mut self) -> Vec<ShareEndsJob> {
        std::mem::take(&mut self.share_descriptions.jobs)
    }

    /// What the leaders asked by one job of description `key` answered.
    pub(crate) fn share_ends_known(&mut self, key: u64, ends: Vec<(Tp, Result<u64, ErrorCode>)>) {
        if let Some(p) = self.share_descriptions.pending.get_mut(&key) {
            p.ends.extend(ends);
            p.left -= 1;
            self.finish_share_description(key);
        }
    }

    /// Answers description `key` if every job of it is.
    fn finish_share_description(&mut self, key: u64) {
        let pending = &mut self.share_descriptions.pending;
        if pending.get(&key).is_none_or(|p| p.left > 0) {
            return;
        }
        let Pending { outbox, header, mut response, asks, ends, .. } = pending.remove(&key).expect("checked");
        for Ask { place: (g, t, p), tp, behind } in asks {
            let end = ends.get(&tp).copied().unwrap_or(Err(ErrorCode::REQUEST_TIMED_OUT));
            end_known(&mut response.groups[g].topics[t].partitions[p], behind, end);
        }
        let response = KafkaResponse::DescribeShareGroupOffsets(response);
        outbox.kafka_fulfil(header.correlation_id as u32, Reply::Frame(frame::encode_response(&header, &response)));
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn an_audit_record_names_a_bounded_number_of_partitions() {
        let of = |n: u32| offsets_json((0..n).map(|p| ("t".to_string(), p, i64::from(p) - 1)));
        assert_eq!(of(0), "");
        assert_eq!(of(1), "", "a partition without an offset is not named");
        assert_eq!(of(3), r#"{"offsets":{"t":{"1":0,"2":1}}}"#);
        let named = |json: &str| -> (usize, Option<u64>) {
            let v: serde_json::Value = serde_json::from_str(json).unwrap();
            (v["offsets"]["t"].as_object().unwrap().len(), v["more_partitions"].as_u64())
        };
        assert_eq!(named(&of(101)), (100, None));
        assert_eq!(named(&of(1001)), (100, Some(900)));
    }
}
