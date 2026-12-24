//! Kafka's `ShareAcknowledge` (KIP-932), versions 1 and 2, and the acknowledgements a `ShareFetch` carries, as Kafka
//! 4.4.0's `KafkaApis.handleShareAcknowledgeRequest`, `handleAcknowledgements` and `SharePartitionManager.acknowledge`
//! answer them.
//!
//! The request's checks come in Kafka's order: a group id (`INVALID_REQUEST`), `READ` on the group
//! (`GROUP_AUTHORIZATION_FAILED`, audited), a member id of 1 to 36 characters (`INVALID_REQUEST`); then Lotse's own
//! two, as for a `ShareFetch` ([`share_fetch`](super::share_fetch)): cluster version 0.5, without which no share state
//! is written (`UNSUPPORTED_VERSION`, or, while this node cannot tell, `NOT_LEADER_OR_FOLLOWER` for each partition,
//! ADR 0164), and, on the coordinator group's leader, that the member is one of the share group's
//! (`UNKNOWN_MEMBER_ID`; one that closes its session is exempt). Then the share session: it must be open and the
//! principal's, at the epoch named; epoch −1 ends it, and what the member still holds is released once its
//! acknowledgements were taken; epoch 0 is `INVALID_SHARE_SESSION_EPOCH`, since only a fetch opens a session.
//!
//! Each partition is judged on its own: a topic id the listener's tenant has no stream for, or one the principal may
//! not see, `UNKNOWN_TOPIC_ID` (ADR 0165); batches that are malformed `INVALID_REQUEST` (Kafka's
//! `validateAcknowledgementBatches`: out of order, no type or neither one nor one per offset, a type the version does
//! not know, a renewal in a request that does not say it renews); `READ` on the topic, else
//! `TOPIC_AUTHORIZATION_FAILED`, audited; a partition the stream lacks `UNKNOWN_TOPIC_OR_PARTITION`; a node that does
//! not lead it `NOT_LEADER_OR_FOLLOWER` with the leader it knows. A partition named twice has the batches of both,
//! where Kafka drops the first without a word.
//!
//! The acknowledgements of a partition are taken all or none ([`SharePartition::acknowledge`]
//! (crate::share::SharePartition::acknowledge)): an offset the member does not hold, or a renewal the group does not
//! allow, is `INVALID_RECORD_STATE`. What was taken is answered only once the state that holds it is written: a request
//! waits, without holding the main loop, for the partitions' loads and writes ([`Clients::settle_share_acks`]). Both
//! end by themselves, with an answer or a retriable code, so it needs no deadline.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;
use std::sync::atomic::Ordering;

use lotse_kafka::frame::{self, KafkaResponse, RequestHeader};
use lotse_kafka::messages::share_acknowledge_response::{
    LeaderIdAndEpoch, NodeEndpoint, PartitionData, ShareAcknowledgeTopicResponse,
};
use lotse_kafka::messages::{ShareAcknowledgeRequest, ShareAcknowledgeResponse};
use lotse_kafka::wire;
use lotse_proto::ErrorCode;
use lotse_raft::NodeId;
use lotse_rt::Runtime;

use super::sessions::Owner;
use super::share::{ShareAck, ShareKey};
use super::share_fetch::{
    Groups, Topics, endpoints, group_probe, is_share_member, member_id_ok, partition_code, share_leader,
};
use super::share_sessions::{FINAL_EPOCH, SessionKey, Tp};
use super::{Plan, Reply, Then, Translating, code, node_id};
use crate::auth::Principal;
use crate::client::{Clients, ClusterView, Outbox};
use crate::kafka::KafkaListener;
use crate::replica::StateMachine;
use crate::share::{AckBatch, AckOutcome, AckType, ShareError};
use crate::wire::GroupId;

/// An acknowledgement batch as a request names it: first and last offset and Kafka's acknowledge types.
pub(crate) type Named = (i64, i64, Vec<i8>);

/// The acknowledgements of a request by partition, and what it says of renewals.
#[derive(Debug, Default)]
pub(crate) struct AskedAcks {
    pub(crate) partitions: BTreeMap<Tp, Vec<Named>>,
    /// Version 2, which knows the type renew.
    pub(crate) knows_renew: bool,
    /// The request says that it renews.
    pub(crate) renews: bool,
}

impl AskedAcks {
    /// The batches of a partition; one named twice has both.
    pub(crate) fn add(&mut self, tp: Tp, batches: impl Iterator<Item = Named>) {
        self.partitions.entry(tp).or_default().extend(batches);
    }

    /// The batches as the share partition takes them, or `INVALID_REQUEST`: Kafka's
    /// `validateAcknowledgementBatches`.
    fn checked(&self, batches: &[Named]) -> Result<Vec<AckBatch>, i16> {
        let mut previous_last = -1i64;
        let mut out = Vec::with_capacity(batches.len());
        for (first, last, types) in batches {
            let more = i128::from(*last) - i128::from(*first);
            // A batch may start at the last offset of the one before, as in Kafka; the share partition then judges
            // the offset named twice.
            if first > last || *first < previous_last || types.is_empty() {
                return Err(code::INVALID_REQUEST);
            }
            if types.len() > 1 && types.len() as i128 != more + 1 {
                return Err(code::INVALID_REQUEST);
            }
            let types: Option<Vec<AckType>> = types
                .iter()
                .map(|&t| AckType::of(t).filter(|t| *t != AckType::Renew || (self.knows_renew && self.renews)))
                .collect();
            out.push(AckBatch { first: *first, last: *last, types: types.ok_or(code::INVALID_REQUEST)? });
            previous_last = *last;
        }
        Ok(out)
    }
}

/// Where the acknowledgements of one partition stand.
#[derive(Debug)]
enum Stands {
    /// Decided: Kafka's code.
    Decided(i16),
    /// Its share partition is loading: taken once it is there. With `true` the member's session is over, and what it
    /// still holds there is released after them.
    Loading(ShareKey, Vec<AckBatch>, bool),
    /// Taken; decided by the write that holds them ([`ShareAck::Waiting`]).
    Written(u64),
}

/// The acknowledgements of one request, by partition.
#[derive(Debug, Default)]
pub(crate) struct ShareAcks {
    member: String,
    /// The partition's group, for the leader to name.
    parts: BTreeMap<Tp, (Option<GroupId>, Stands)>,
}

/// What writes decided, by ticket ([`SharePartitions::take_acks`](super::share::SharePartitions::take_acks)).
pub(crate) type Decided = BTreeMap<u64, Result<Vec<AckOutcome>, ErrorCode>>;

impl ShareAcks {
    /// Whether every partition is decided.
    pub(crate) fn settled(&self) -> bool {
        self.parts.values().all(|(_, s)| matches!(s, Stands::Decided(_)))
    }

    /// The member's session on `tps` is over. Partitions whose acknowledgements are not taken yet are taken out: what the
    /// member holds there is released once they are, or they would come too late.
    pub(super) fn release_after(&mut self, tps: &mut Vec<Tp>) {
        tps.retain(|tp| match self.parts.get_mut(tp) {
            Some((_, Stands::Loading(_, _, release))) => {
                *release = true;
                false
            }
            _ => true,
        });
    }

    /// Kafka's code and message for each partition; the ones not decided yet have none.
    pub(crate) fn codes(&self) -> BTreeMap<Tp, (i16, Option<String>)> {
        let decided = self.parts.iter().filter_map(|(tp, (_, s))| match s {
            Stands::Decided(code) => Some((*tp, (*code, why(*code).map(str::to_string)))),
            _ => None,
        });
        decided.collect()
    }
}

/// What a refusal's message says.
fn why(refused: i16) -> Option<&'static str> {
    Some(match refused {
        code::NONE => return None,
        code::INVALID_REQUEST => "The acknowledgement batches are malformed or reach past the records in flight.",
        code::INVALID_RECORD_STATE => {
            "An offset is not acquired by this member, or the group does not allow renewing locks; nothing was changed."
        }
        code::COORDINATOR_NOT_AVAILABLE => "The share state could not be written; the records may be delivered again.",
        code::NOT_LEADER_OR_FOLLOWER => "This node does not lead the partition.",
        _ => "The acknowledgements were not taken.",
    })
}

/// The code of a partition whose acknowledgements were decided: all or none were taken, so the first refusal is
/// every batch's.
fn outcome(outcomes: &[AckOutcome]) -> i16 {
    outcomes.iter().find_map(|o| o.error).map_or(code::NONE, ShareError::code)
}

/// A `ShareAcknowledge` that passed the checks of the whole request ([`Clients::share_acknowledge`]).
pub(crate) struct ShareAckCall {
    header: RequestHeader,
    listener: Arc<KafkaListener>,
    group: String,
    member: String,
    epoch: i32,
    asked: AskedAcks,
    /// This node cannot tell whether cluster version 0.5 is in force.
    behind: bool,
}

/// A `ShareAcknowledge` waiting for its partitions' loads and writes.
pub(crate) struct PendingShareAck {
    outbox: Arc<Outbox>,
    header: RequestHeader,
    listener: Arc<KafkaListener>,
    principal: Principal,
    tenant: String,
    group: String,
    acks: ShareAcks,
}

/// A `ShareAcknowledge` answer with only a top-level error.
fn refusal(header: &RequestHeader, error_code: i16, message: Option<&str>) -> Reply {
    let error_message = message.map(|m| wire::fit(m.to_string()));
    let response = ShareAcknowledgeResponse { error_code, error_message, ..Default::default() };
    Reply::Frame(frame::encode_response(header, &KafkaResponse::ShareAcknowledge(response)))
}

/// `ShareAcknowledge`: the checks of the whole request, in Kafka's order (see the module docs).
pub(super) fn share_acknowledge<R: Runtime, S: StateMachine>(
    at: Translating<'_, R, S>,
    r: ShareAcknowledgeRequest,
) -> Plan {
    let tenant = at.listener.tenant.clone();
    let refuse = |code: i16, message: Option<&str>, denied| Plan {
        side: Vec::new(),
        then: Then::Answer(refusal(&at.header, code, message)),
        denied,
    };
    let Some(group) = r.group_id else {
        return refuse(code::INVALID_REQUEST, Some("Invalid group id in the request."), Vec::new());
    };
    let member = r.member_id.unwrap_or_default();
    if at.view.access.check_group_id(at.principal, at.host, &tenant, &group).is_err() {
        return refuse(code::GROUP_AUTHORIZATION_FAILED, None, vec![group_probe(&tenant, &group, &member)]);
    }
    if !member_id_ok(&member) {
        return refuse(code::INVALID_REQUEST, Some("Invalid member id in the request."), Vec::new());
    }
    let behind = match at.kafka_version() {
        crate::client::Version::InForce => false,
        crate::client::Version::NotYet => return refuse(code::UNSUPPORTED_VERSION, None, Vec::new()),
        crate::client::Version::Unknown => true,
    };
    if r.share_session_epoch != FINAL_EPOCH
        && !behind
        && is_share_member(at.view, at.groups, &tenant, &group, &member) == Some(false)
    {
        return refuse(code::UNKNOWN_MEMBER_ID, Some("The member is not a member of the share group."), Vec::new());
    }
    let knows_renew = at.header.api_version >= 2;
    let mut asked = AskedAcks { knows_renew, renews: knows_renew && r.is_renew_ack, ..Default::default() };
    for t in r.topics {
        for p in t.partitions {
            let batches = p.acknowledgement_batches.into_iter();
            asked.add(
                (t.topic_id, p.partition_index),
                batches.map(|b| (b.first_offset, b.last_offset, b.acknowledge_types)),
            );
        }
    }
    let call = ShareAckCall {
        header: at.header.clone(),
        listener: at.listener.clone(),
        group,
        member,
        epoch: r.share_session_epoch,
        asked,
        behind,
    };
    Plan { side: Vec::new(), then: Then::ShareAcknowledge(Box::new(call)), denied: Vec::new() }
}

impl Clients {
    /// A `ShareAcknowledge` past its request's checks: its session, its partitions, answered now or once written.
    pub(super) fn share_acknowledge<R: Runtime, S: StateMachine>(
        &mut self,
        outbox: Arc<Outbox>,
        call: ShareAckCall,
        (principal, mechanism): (&Principal, u8),
        view: &ClusterView<'_>,
        groups: &Groups<R, S>,
    ) {
        let tenant = call.listener.tenant.clone();
        let key: SessionKey = (tenant.clone(), call.group.clone(), call.member.clone());
        let ended = match self.share_sessions.acknowledge(&key, &Owner::new(&tenant, principal), call.epoch) {
            Ok(ended) => ended,
            Err(code) => {
                let id = call.header.correlation_id as u32;
                outbox.kafka_fulfil(id, refusal(&call.header, code, None));
                return;
            }
        };
        let ids = call.asked.partitions.keys().map(|(id, _)| *id).collect();
        let topics = self.judge_share_topics(ids, (principal, mechanism), &outbox.peer, &tenant, view);
        let mut acks = self.acknowledge_shares(&key, &call.asked, &topics, call.behind, view, groups);
        if let Some(mut tps) = ended {
            acks.release_after(&mut tps);
            self.release_member(&key, &tps, view);
        }
        let pending = PendingShareAck {
            outbox,
            header: call.header,
            listener: call.listener,
            principal: principal.clone(),
            tenant,
            group: call.group,
            acks,
        };
        if pending.acks.settled() {
            self.answer_share_ack(pending, view, groups);
        } else {
            self.share_acks.push(pending);
        }
    }

    /// Takes the acknowledgements of `asked` for the member of `key`, partition by partition, each judged in Kafka's
    /// order; `topics` has every topic id they name. The caller checked `READ` on the group.
    pub(super) fn acknowledge_shares<R: Runtime, S: StateMachine>(
        &mut self,
        (tenant, group, member): &SessionKey,
        asked: &AskedAcks,
        topics: &Topics<'_>,
        behind: bool,
        view: &ClusterView<'_>,
        groups: &Groups<R, S>,
    ) -> ShareAcks {
        let mut acks = ShareAcks { member: member.clone(), parts: BTreeMap::new() };
        for (tp, batches) in &asked.partitions {
            let topic = topics.get(&tp.0).copied().unwrap_or(Err(code::UNKNOWN_TOPIC_ID));
            let checked = match topic {
                Err(code::UNKNOWN_TOPIC_ID) => Err(code::UNKNOWN_TOPIC_ID),
                _ => asked.checked(batches),
            };
            let judged = checked.and_then(|batches| {
                let (resource, partitions) = topic?;
                let index = u32::try_from(tp.1).map_err(|_| code::UNKNOWN_TOPIC_OR_PARTITION)?;
                let g = partitions.get(index as usize).copied().ok_or(code::UNKNOWN_TOPIC_OR_PARTITION)?;
                Ok((resource, index, g, batches))
            });
            let part = match judged {
                Err(code) => (None, Stands::Decided(code)),
                Ok((_, _, g, batches)) if batches.is_empty() => (Some(g), Stands::Decided(code::NONE)),
                Ok((_, _, _, _)) if behind => (None, Stands::Decided(code::NOT_LEADER_OR_FOLLOWER)),
                Ok((resource, index, g, batches)) => {
                    let key = (tenant.clone(), group.clone(), resource, index);
                    (Some(g), self.acknowledge_share(key, g, member, batches, view, groups))
                }
            };
            acks.parts.insert(*tp, part);
        }
        acks
    }

    fn acknowledge_share<R: Runtime, S: StateMachine>(
        &mut self,
        key: ShareKey,
        g: GroupId,
        member: &str,
        batches: Vec<AckBatch>,
        view: &ClusterView<'_>,
        groups: &Groups<R, S>,
    ) -> Stands {
        match self.shares.acknowledge_in(&key, Some(g), member, &batches, view, groups) {
            ShareAck::Loading => Stands::Loading(key, batches, false),
            ShareAck::Refused(code) => Stands::Decided(partition_code(code)),
            ShareAck::Answered(outcomes) => Stands::Decided(outcome(&outcomes)),
            ShareAck::Waiting(ticket) => Stands::Written(ticket),
        }
    }

    /// Goes on with `acks`: takes those whose share partition was loading, and decides those whose write `decided`
    /// has. Returns whether it settled them, which had not been settled before.
    pub(super) fn settle_acks<R: Runtime, S: StateMachine>(
        &mut self,
        acks: &mut ShareAcks,
        decided: &mut Decided,
        view: &ClusterView<'_>,
        groups: &Groups<R, S>,
    ) -> bool {
        if acks.settled() {
            return false;
        }
        for (g, stands) in acks.parts.values_mut() {
            match stands {
                Stands::Decided(_) => {}
                Stands::Loading(key, batches, release) => {
                    let Some(g) = *g else { continue };
                    let (key, batches, release) = (key.clone(), std::mem::take(batches), *release);
                    *stands = self.acknowledge_share(key.clone(), g, &acks.member, batches, view, groups);
                    match stands {
                        Stands::Loading(_, _, still) => *still = release,
                        _ if release => self.shares.release(&key, &acks.member),
                        _ => {}
                    }
                }
                Stands::Written(ticket) => {
                    if let Some(result) = decided.remove(ticket) {
                        *stands = Stands::Decided(match result {
                            Ok(outcomes) => outcome(&outcomes),
                            Err(code) => partition_code(code),
                        });
                    }
                }
            }
        }
        acks.settled()
    }

    /// Nobody waits for `acks` any more: what is not taken is not, and what the member of a session that is over holds
    /// is released.
    pub(super) fn abandon_acks(&mut self, acks: &ShareAcks) {
        for (_, stands) in acks.parts.values() {
            if let Stands::Loading(key, _, true) = stands {
                self.shares.release(key, &acks.member);
            }
        }
    }

    /// Answers the `ShareAcknowledge` requests whose acknowledgements are all decided.
    pub(crate) fn settle_share_acks<R: Runtime, S: StateMachine>(
        &mut self,
        decided: &mut Decided,
        view: &ClusterView<'_>,
        groups: &Groups<R, S>,
    ) {
        for mut p in std::mem::take(&mut self.share_acks) {
            // No one is left to answer: what was taken is written all the same, what was not is not taken any more.
            if p.outbox.closed.load(Ordering::Acquire) {
                self.abandon_acks(&p.acks);
                continue;
            }
            if self.settle_acks(&mut p.acks, decided, view, groups) {
                self.answer_share_ack(p, view, groups);
            } else {
                self.share_acks.push(p);
            }
        }
    }

    /// Writes Kafka's answer to `p`.
    fn answer_share_ack<R: Runtime, S: StateMachine>(
        &mut self,
        p: PendingShareAck,
        view: &ClusterView<'_>,
        groups: &Groups<R, S>,
    ) {
        let lock_ms = super::share::share_config_of(view, groups, &p.tenant, &p.group).lock_duration_ms;
        let mut leaders: BTreeSet<NodeId> = BTreeSet::new();
        let mut responses: Vec<ShareAcknowledgeTopicResponse> = Vec::new();
        for ((topic_id, partition_index), (error_code, error_message)) in p.acks.codes() {
            let mut o = PartitionData { partition_index, error_code, error_message, ..Default::default() };
            let g = p.acks.parts.get(&(topic_id, partition_index)).and_then(|(g, _)| *g);
            if error_code == code::NOT_LEADER_OR_FOLLOWER
                && let Some((node, term)) = g.and_then(|g| share_leader(&self.leaders, g, view, groups))
            {
                o.current_leader = LeaderIdAndEpoch {
                    leader_id: node_id(node),
                    leader_epoch: i32::try_from(term).unwrap_or(i32::MAX),
                    ..Default::default()
                };
                leaders.insert(node);
            }
            // In the order of their keys, a topic's partitions stand together.
            match responses.last_mut().filter(|t| t.topic_id == topic_id) {
                Some(t) => t.partitions.push(o),
                None => responses.push(ShareAcknowledgeTopicResponse {
                    topic_id,
                    partitions: vec![o],
                    ..Default::default()
                }),
            }
        }
        let node_endpoints = endpoints(&leaders, &p.listener, (&p.principal, &p.outbox.peer), view, groups)
            .into_iter()
            .map(|(node_id, host, port, rack)| NodeEndpoint { node_id, host, port, rack, ..Default::default() })
            .collect();
        let response = ShareAcknowledgeResponse {
            acquisition_lock_timeout_ms: i32::try_from(lock_ms).unwrap_or(i32::MAX),
            responses,
            node_endpoints,
            ..Default::default()
        };
        let reply = Reply::Frame(frame::encode_response(&p.header, &KafkaResponse::ShareAcknowledge(response)));
        p.outbox.kafka_fulfil(p.header.correlation_id as u32, reply);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn batches_are_checked_as_kafka_checks_them() {
        let asked = |knows_renew, renews| AskedAcks { knows_renew, renews, ..Default::default() };
        let v1 = asked(false, false);
        let bad = Err(code::INVALID_REQUEST);
        for (batches, why) in [
            (vec![(3, 2, vec![1])], "last before first"),
            (vec![(3, 5, vec![1]), (2, 2, vec![1])], "out of order"),
            (vec![(3, 5, vec![])], "no type"),
            (vec![(3, 5, vec![1, 1])], "neither one type nor one per offset"),
            (vec![(3, 3, vec![5])], "no such type"),
            (vec![(3, 3, vec![-1])], "no such type"),
            (vec![(3, 3, vec![4])], "renew before version 2"),
            (vec![(-2, i64::MAX, vec![1])], "below -1"),
        ] {
            assert_eq!(v1.checked(&batches), bad, "{why}");
        }
        assert_eq!(asked(true, false).checked(&[(3, 3, vec![4])]), bad, "a renewal the request does not announce");
        assert!(asked(true, true).checked(&[(3, 4, vec![4, 1])]).is_ok());
        let taken = v1.checked(&[(3, 5, vec![0, 2, 3]), (5, 9, vec![1])]).unwrap();
        assert_eq!(taken[0].types, [AckType::Gap, AckType::Release, AckType::Reject]);
        assert_eq!((taken[1].first, taken[1].last), (5, 9), "the offset named twice is the share partition's to judge");
        assert!(v1.checked(&[(0, i64::MAX, vec![1])]).is_ok(), "no overflow");
    }
}
