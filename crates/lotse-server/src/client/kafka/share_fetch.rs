//! Kafka's `ShareFetch` (KIP-932), versions 1 and 2, as Kafka 4.4.0's `KafkaApis.handleShareFetchRequest`,
//! `SharePartitionManager` and `DelayedShareFetch` answer it.
//!
//! The checks come in Kafka's order: a group id (`INVALID_REQUEST`), `READ` on the group (`GROUP_AUTHORIZATION_FAILED`,
//! audited), a member id of 1 to 36 characters (`INVALID_REQUEST`), and in version 2 a renewing fetch that asks for no
//! data. Then Lotse's own two: cluster version 0.5, without which no share state is written (`UNSUPPORTED_VERSION`,
//! or, while this node cannot tell, `NOT_LEADER_OR_FOLLOWER` for each partition, ADR 0164), and, on the node that
//! leads the coordinator group and applied an entry of its term, that the member is one of the share group's
//! (`UNKNOWN_MEMBER_ID`; a closing fetch is exempt, since the member may have left already). Any other node may be
//! behind and lets the fetch go on, as Kafka lets any member id fetch. What must not happen without a share group
//! with members, a record that claims its share state, the coordinator's leader refuses (`client/share_state.rs`);
//! the partition is then answered `UNKNOWN_SERVER_ERROR`, as Kafka answers one whose share state was never
//! initialised, which its consumer logs and fetches again. Then the share session ([`share_sessions`](super::share_sessions)): epoch 0 opens one, −1 closes it and
//! releases what the member holds in its partitions, any other continues it (`SHARE_SESSION_NOT_FOUND`,
//! `INVALID_SHARE_SESSION_EPOCH`, `SHARE_SESSION_LIMIT_REACHED`). Each partition of the fetch is then checked on its
//! own: a topic id the listener's tenant has no stream for, or one the principal may not see, is `UNKNOWN_TOPIC_ID`
//! (an id stays unknown by id, ADR 0165); `READ` on the topic, else `TOPIC_AUTHORIZATION_FAILED`, audited; a partition
//! the stream lacks `UNKNOWN_TOPIC_OR_PARTITION`.
//!
//! No partition starves the others: a continued session's partitions are taken in turn, the first one moving on with
//! every fetch (Kafka's `PartitionRotateStrategy`, which goes by the epoch); one that can hand out nothing, its record locks used up, is not
//! read; and the bytes are divided evenly among those with something to read (Kafka's `UNIFORM`
//! `PartitionMaxBytesStrategy`; Kafka counts those with nothing to read too).
//!
//! The fetch itself runs on the data partition's leader ([`SharePartitions`](super::share::SharePartitions)): a node
//! that does not lead it answers `NOT_LEADER_OR_FOLLOWER` with the leader it knows; the leader reads from the share
//! partition's next fetch offset up to the high watermark (the last stable offset for a read_committed group), and
//! acquires for the member what it read, at most `MaxRecords` over the whole fetch, in pieces of `BatchSize` in
//! batch-optimized mode and exactly `MaxRecords` in record-limit mode (`ShareAcquireMode`, version 2). The answer
//! carries the log batches that hold what was acquired, as Kafka's batches, and the acquired ranges with their
//! delivery counts. A fetch waits as a native one does, without holding the main loop: until it has `MinBytes` to hand
//! out, or `MaxWaitMs` runs out, or a partition answers with an error; nothing is acquired while it waits, so what it
//! has not handed out stays available to other members. A waiting fetch whose connection closed is dropped, and one
//! whose session ended or whose member left the group meanwhile acquires nothing, since that could not be released: it
//! is refused, or, where it carried acknowledgements, which are written by then, answered with their outcomes alone.
//!
//! Offsets without a record to deliver are gaps: control batches, records compaction removed, and, for a read_committed
//! group, aborted transactions. The leader archives them itself ([`scan`]): those a fetch would read next before it
//! decides anything, so that a fetch over gaps alone reads on or waits, and those among what it acquired before it
//! answers. Kafka hands out all but the aborted ones and has the client acknowledge them as gaps. A client still has
//! to where one compacted batch has more holes than the answer has room to name ranges.
//!
//! The bytes handed out count against the principal's byte rates as a fetch's do (ADR 0148), and as Kafka's broker
//! counts them (`quotas.fetch`): the answer goes out at once with the pause in `ThrottleTimeMs`, and the connection's
//! next share fetch is held before it reaches this code, so it acquires nothing meanwhile. Kafka answers with nothing
//! once a fetch goes over the rate, although it acquired the records, which nobody gets until their locks run out;
//! here they are in the answer. As in Kafka no fetch takes more than the rate allows in its whole window. Nor does
//! one acquire anything while an earlier request of its connection is unanswered, since its answer waits for that
//! one's: Kafka's broker does not even read it before.
//!
//! Acknowledgements a fetch carries come first and are taken as a `ShareAcknowledge`'s are
//! ([`share_acks`](super::share_acks)); a fetch reads and acquires only once each of them is decided, which for those
//! taken means written, and carries their outcomes in `AcknowledgeErrorCode`.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::Duration;

use bytes::{Bytes, BytesMut};
use lotse_kafka::frame::{self, KafkaResponse, RequestHeader};
use lotse_kafka::messages::share_fetch_response::{
    AcquiredRecords, LeaderIdAndEpoch, NodeEndpoint, PartitionData, ShareFetchableTopicResponse,
};
use lotse_kafka::messages::{ShareFetchRequest, ShareFetchResponse};
use lotse_kafka::wire;
use lotse_proto::{ErrorCode, FetchResource, GroupHeartbeatRequest, Request};
use lotse_raft::NodeId;
use lotse_record::{Batch, BatchKind};
use lotse_rt::{Instant, Runtime};

use super::sessions::MAX_SESSION_PARTITIONS;
use super::sessions::Owner;
use super::share::ShareKey;
use super::share_acks::{AskedAcks, Decided, ShareAcks};
use super::share_sessions::{Asked, Context, FINAL_EPOCH, Refusal, SessionKey, Tp, Within};
use super::{Plan, Reply, Then, Translating, advertised, code, kafka_name_ok, node_id, topic_id};
use crate::auth::Principal;
use crate::client::{
    Clients, ClusterView, FETCH_PARTITION_OVERHEAD, FETCH_RECORDS_MAX, Outbox, committed_prefix, ids,
    whole_batches_within,
};
use crate::groups::GroupKind;
use crate::kafka::KafkaListener;
use crate::replica::{Error, Replica, StateMachine};
use crate::share::{AcquireMode, Acquired, Ask, Isolation, Range};
use crate::throttle::Dir;
use crate::wire::GroupId;

pub(super) type Groups<R, S> = BTreeMap<GroupId, Replica<R, S>>;

/// The longest member id Kafka's broker takes (`KafkaApis.isMemberIdValid`).
const MAX_MEMBER_ID_CHARS: usize = 36;

/// What an acquired range adds to the answer: two offsets, a count and its empty tagged fields.
const ACQUIRED_RANGE_LEN: usize = 8 + 8 + 2 + 1;

/// The acquired ranges an answer names whatever its records take, well within the frame's headroom.
const MIN_ACQUIRED_RANGES: usize = 1000;

/// Reads of gaps alone one try of a share fetch makes, over all its partitions, before it lets the node go on with
/// its round and reads on in the next; their bytes are bounded by [`FETCH_RECORDS_MAX`] too.
const MAX_GAP_READS: usize = 64;

/// The decoded bytes after which a round decodes no further compacted batch for share fetches ([`GapDecode`]).
const MAX_DECODED: usize = 4 << 20;

/// A `ShareFetch` that passed the checks of the whole request, for the node to run against its sessions and share
/// partitions ([`Clients::share_fetch`]).
pub(crate) struct ShareFetchCall {
    header: RequestHeader,
    listener: Arc<KafkaListener>,
    group: String,
    member: String,
    epoch: i32,
    wanted: Vec<Tp>,
    forgotten: Vec<Tp>,
    /// It names more partitions than a session may hold: none of them was taken over, and it is refused.
    too_many: bool,
    /// The acknowledgements the fetch carries.
    acks: AskedAcks,
    /// A version 2 fetch that only renews locks: nothing is fetched.
    renew_only: bool,
    /// This node cannot tell whether cluster version 0.5 is in force: every partition is answered
    /// `NOT_LEADER_OR_FOLLOWER`.
    behind: bool,
    max_wait_ms: u32,
    min_bytes: usize,
    max_bytes: usize,
    max_records: i64,
    batch_size: i64,
    mode: AcquireMode,
}

/// A `ShareFetch` answer with only a top-level error, as Kafka's `getErrorResponse` writes one.
fn refusal(header: &RequestHeader, error_code: i16, message: Option<String>) -> Reply {
    let response = ShareFetchResponse { error_code, error_message: message.map(wire::fit), ..Default::default() };
    Reply::Frame(frame::encode_response(header, &KafkaResponse::ShareFetch(response)))
}

/// What the audit log records of a refusal on the group: the native request that needs the same right.
pub(super) fn group_probe(tenant: &str, group: &str, member: &str) -> Request {
    Request::GroupHeartbeat(GroupHeartbeatRequest {
        group_id: group.to_string(),
        tenant: tenant.to_string(),
        member_id: member.to_string(),
        member_epoch: 0,
        rebalance_timeout_ms: 0,
        subscribed: None,
        owned: None,
        instance_id: None,
        subscribed_pattern: None,
    })
}

/// What the audit log records of a refusal on a topic: the native fetch that needs the same right.
pub(super) fn topic_probe(resource_id: u64) -> Request {
    Request::Fetch(lotse_proto::FetchRequest {
        max_wait_ms: 0,
        min_bytes: 0,
        max_bytes: 0,
        isolation: lotse_proto::isolation::UNCOMMITTED,
        resources: vec![FetchResource { resource_id, partitions: Vec::new() }],
        allow_follower: false,
        zone: None,
    })
}

/// Kafka's `KafkaApis.isMemberIdValid`.
pub(super) fn member_id_ok(member: &str) -> bool {
    !member.is_empty() && member.chars().count() <= MAX_MEMBER_ID_CHARS
}

/// Kafka's check of a renewing fetch (KIP-1222): it asks for no data.
fn renew_problem(r: &ShareFetchRequest) -> Option<String> {
    let mut why = String::new();
    for (value, name) in [
        (r.max_bytes, "maxBytes"),
        (r.min_bytes, "minBytes"),
        (r.max_records, "maxRecords"),
        (r.max_wait_ms, "maxWaitMs"),
    ] {
        if value != 0 {
            why += &format!("{name} must be set to 0, ");
        }
    }
    (!why.is_empty()).then(|| why + "if isRenewAck is true.")
}

/// Whether `member` is a member of the share group `group` of `tenant`: only the coordinator group's leader can tell,
/// once it applied an entry of its term. `None` on any other node, whose replica, if it has one, may be behind.
pub(super) fn is_share_member<R: Runtime, S: StateMachine>(
    view: &ClusterView<'_>,
    groups: &Groups<R, S>,
    tenant: &str,
    group: &str,
    member: &str,
) -> Option<bool> {
    let g = view.coordinator?;
    super::share::leading_term(groups, g)?;
    let coordinator = groups.get(&g)?.coordinator();
    let key = ids::key(tenant, view.access.incarnation(tenant), group);
    let g = coordinator.groups().groups.get(&key);
    Some(g.is_some_and(|g| g.kind == GroupKind::Share && g.members.contains_key(member)))
}

/// Whether `r` asks for no data, whatever there is: it renews locks, closes its session, or takes no bytes or records.
pub(crate) fn fetches_nothing(r: &ShareFetchRequest) -> bool {
    r.is_renew_ack || r.share_session_epoch == FINAL_EPOCH || r.max_bytes <= 0 || r.max_records <= 0
}

/// `ShareFetch`: the checks of the whole request, in Kafka's order (see the module docs).
pub(super) fn share_fetch<R: Runtime, S: StateMachine>(at: Translating<'_, R, S>, mut r: ShareFetchRequest) -> Plan {
    let tenant = at.listener.tenant.clone();
    let refuse = |code: i16, message: Option<&str>, denied: Vec<Request>| Plan {
        side: Vec::new(),
        then: Then::Answer(refusal(&at.header, code, message.map(str::to_string))),
        denied,
    };
    let Some(group) = r.group_id.clone() else {
        return refuse(code::INVALID_REQUEST, Some("Invalid group id in the request."), Vec::new());
    };
    let member = r.member_id.clone().unwrap_or_default();
    if at.view.access.check_group_id(at.principal, at.host, &tenant, &group).is_err() {
        return refuse(code::GROUP_AUTHORIZATION_FAILED, None, vec![group_probe(&tenant, &group, &member)]);
    }
    if !member_id_ok(&member) {
        return refuse(code::INVALID_REQUEST, Some("Invalid member id in the request."), Vec::new());
    }
    let version = at.header.api_version;
    let renew_only = version >= 2 && r.is_renew_ack;
    if renew_only && let Some(why) = renew_problem(&r) {
        return refuse(code::INVALID_REQUEST, Some(&why), Vec::new());
    }
    let mode = match if version >= 2 { r.share_acquire_mode } else { 0 } {
        0 => AcquireMode::BatchOptimized,
        1 => AcquireMode::RecordLimit,
        _ => return refuse(code::INVALID_REQUEST, Some("Unknown ShareAcquireMode."), Vec::new()),
    };
    // Below cluster version 0.5 no share state is written: refused for good. While this node cannot tell, the
    // session goes on and each partition is answered `NOT_LEADER_OR_FOLLOWER`, which Kafka's share consumer retries
    // after asking for metadata (ADR 0164); nothing is loaded, so nothing is claimed.
    let behind = match at.kafka_version() {
        crate::client::Version::InForce => false,
        crate::client::Version::NotYet => return refuse(code::UNSUPPORTED_VERSION, None, Vec::new()),
        crate::client::Version::Unknown => true,
    };
    // Behind, nothing is loaded and so nothing claimed: the member is not judged then.
    if r.share_session_epoch != FINAL_EPOCH
        && !behind
        && is_share_member(at.view, at.groups, &tenant, &group, &member) == Some(false)
    {
        return refuse(code::UNKNOWN_MEMBER_ID, Some("The member is not a member of the share group."), Vec::new());
    }
    // More than a session holds, in what it names or forgets, is refused before anything is built from it.
    let named: usize = r.topics.iter().map(|t| t.partitions.len()).sum();
    let forgets: usize = r.forgotten_topics_data.iter().map(|t| t.partitions.len()).sum();
    let too_many = named > MAX_SESSION_PARTITIONS || forgets > MAX_SESSION_PARTITIONS;
    if too_many {
        (r.topics, r.forgotten_topics_data) = (Vec::new(), Vec::new());
    }
    let wanted = r.topics.iter().flat_map(|t| t.partitions.iter().map(|p| (t.topic_id, p.partition_index))).collect();
    let forgotten =
        r.forgotten_topics_data.iter().flat_map(|t| t.partitions.iter().map(|&p| (t.topic_id, p))).collect();
    let mut acks = AskedAcks { knows_renew: version >= 2, renews: renew_only, ..Default::default() };
    for t in r.topics {
        // A partition named without acknowledgements has no outcome to name.
        for p in t.partitions.into_iter().filter(|p| !p.acknowledgement_batches.is_empty()) {
            let batches = p.acknowledgement_batches.into_iter();
            acks.add(
                (t.topic_id, p.partition_index),
                batches.map(|b| (b.first_offset, b.last_offset, b.acknowledge_types)),
            );
        }
    }
    let call = ShareFetchCall {
        header: at.header.clone(),
        listener: at.listener.clone(),
        group,
        member,
        epoch: r.share_session_epoch,
        wanted,
        forgotten,
        too_many,
        acks,
        renew_only,
        behind,
        max_wait_ms: u32::try_from(r.max_wait_ms).unwrap_or(0),
        min_bytes: usize::try_from(r.min_bytes).unwrap_or(0),
        max_bytes: usize::try_from(r.max_bytes).unwrap_or(0),
        max_records: i64::from(r.max_records),
        batch_size: i64::from(r.batch_size),
        mode,
    };
    Plan { side: Vec::new(), then: Then::ShareFetch(Box::new(call)), denied: Vec::new() }
}

/// A partition of a share fetch's answer.
struct Part {
    tp: Tp,
    /// The stream, once the partition passed its checks.
    resource: Option<u64>,
    /// Kafka's code for the partition, once decided.
    error: Option<i16>,
    /// The leader to name with `NOT_LEADER_OR_FOLLOWER`.
    leader: Option<(NodeId, u64)>,
    /// The native batches that hold what was acquired.
    records: Bytes,
    acquired: Vec<Acquired>,
}

/// A share fetch waiting for data, its wait or its partitions' loads.
pub(crate) struct PendingShareFetch {
    outbox: Arc<Outbox>,
    header: RequestHeader,
    listener: Arc<KafkaListener>,
    principal: Principal,
    /// The tenant, group and member.
    key: SessionKey,
    /// Its session, once it has one; the answer to one that continues a session names only partitions with news.
    within: Option<Within>,
    deadline: Instant,
    /// Answer with the first data, not waiting for more.
    no_wait: bool,
    min_bytes: usize,
    max_bytes: usize,
    max_records: i64,
    batch_size: i64,
    mode: AcquireMode,
    /// Nothing to fetch: answered at once with the partitions' own errors.
    fetch_nothing: bool,
    parts: Vec<Part>,
    /// The acknowledgements it carried: nothing is fetched before all of them are decided.
    acks: ShareAcks,
    /// A refusal answered once the wait is over: `SHARE_SESSION_LIMIT_REACHED`, as Kafka answers it after
    /// `MaxWaitMs` so its consumer does not ask again at once.
    refused_later: Option<i16>,
    /// How long the answer's bytes hold this connection's fetches back (ADR 0148).
    throttle_ms: u32,
    /// A partition failed in a try before it was deferred: it waits for no more bytes.
    failed: bool,
    /// Whether its last try ended before it was through.
    deferred: Deferred,
    /// It is not its turn yet: an earlier request of its connection is not answered, or the connection is paused for
    /// its byte rate. An answer to it would lie on the node while the locks of what it acquired run.
    queued: bool,
}

/// Why a share fetch is to be tried again in the next round whatever else happens; in the order they are tried.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
enum Deferred {
    /// Others used up the round's decoding ([`GapDecode`]) before it had any, and a partition of it needs some.
    Starved,
    /// It passed as many gaps as one try may and found nothing yet.
    Cut,
    /// It is not.
    No,
}

/// A read a share fetch makes: which of its parts, the partition's group and share key, and the offsets.
struct Read {
    part: usize,
    group: GroupId,
    key: ShareKey,
    offset: u64,
    limit: u64,
    /// For a read_committed group: without aborted transactions.
    committed: bool,
}

/// A stream a request names by its topic id: its resource id and its partitions' groups.
type Stream<'a> = (u64, &'a [GroupId]);

/// Each topic id a request names, judged once: its stream, or the code of its partitions.
pub(super) type Topics<'a> = BTreeMap<[u8; 16], Result<Stream<'a>, i16>>;

/// The streams of `tenant` with these topic ids, which Kafka can spell. One pass over the node's streams however many
/// ids are asked for, since each costs a hash.
fn streams_of<'a>(view: &'a ClusterView<'_>, tenant: &str, ids: &BTreeSet<[u8; 16]>) -> BTreeMap<[u8; 16], Stream<'a>> {
    let mut found = BTreeMap::new();
    for s in view.streams {
        if found.len() == ids.len() {
            break;
        }
        let id = topic_id(s.resource_id);
        if ids.contains(&id)
            && kafka_name_ok(&s.name)
            && view.access.resources.get(&s.resource_id).is_some_and(|(_, t)| t == tenant)
        {
            found.insert(id, (s.resource_id, &s.partitions[..]));
        }
    }
    found
}

/// The topic ids `tps` name.
fn topic_ids(tps: &[Tp]) -> BTreeSet<[u8; 16]> {
    tps.iter().map(|(id, _)| *id).collect()
}

/// The leader of partition group `g` as this node knows it, and its term: what `NOT_LEADER_OR_FOLLOWER` names.
pub(super) fn share_leader<R: Runtime, S: StateMachine>(
    leaders: &crate::leaders::Leaders,
    g: GroupId,
    view: &ClusterView<'_>,
    groups: &Groups<R, S>,
) -> Option<(NodeId, u64)> {
    let leader = match groups.get(&g) {
        Some(r) => r.raft_ref().leader().map(|l| (l, r.raft_ref().term())),
        None => leaders.leader(g, view.now),
    };
    leader.filter(|(node, _)| *node != 0)
}

/// Where the nodes `leaders` are reached through `listener`: node id, host, port and rack.
pub(super) fn endpoints<R: Runtime, S: StateMachine>(
    leaders: &BTreeSet<NodeId>,
    listener: &KafkaListener,
    (principal, peer): (&Principal, &str),
    view: &ClusterView<'_>,
    groups: &Groups<R, S>,
) -> Vec<(i32, String, i32, Option<String>)> {
    if leaders.is_empty() {
        return Vec::new();
    }
    let brokers = lotse_proto::MetadataRequest { names: vec![String::new()] };
    let known = crate::client::metadata(&brokers, view, groups, (principal, crate::access::acl_host(peer)));
    let named: Vec<lotse_proto::Broker> =
        known.brokers.into_iter().filter(|b| leaders.contains(&NodeId::from(b.node_id))).collect();
    advertised(listener, &named)
}

/// Kafka's code for a partition whose share partition is not served here, or whose write failed.
pub(super) fn partition_code(code: ErrorCode) -> i16 {
    match code {
        ErrorCode::NOT_LEADER => code::NOT_LEADER_OR_FOLLOWER,
        // The load or the write failed: Kafka answers the partition with the persister's error,
        // `COORDINATOR_NOT_AVAILABLE`, after the persister's own retries (`lotse-client` retried too); the next
        // request loads again.
        ErrorCode::COORDINATOR_NOT_AVAILABLE => code::COORDINATOR_NOT_AVAILABLE,
        // The coordinator knows no such share group with members, so nothing was claimed. Kafka's code for a share
        // partition whose state was never initialised; its consumer fetches again, and by then the group may be
        // there. (It gives up on `GROUP_ID_NOT_FOUND` in a partition.)
        ErrorCode::GROUP_NOT_FOUND => code::UNKNOWN_SERVER_ERROR,
        _ => code::UNKNOWN_TOPIC_OR_PARTITION,
    }
}

/// The batches of `records` that hold any of `acquired`, in order. Kafka's `maybeSliceFetchRecords` sends what lies
/// between them too, which no member may take; its client passes over it, and over what is missing.
fn holding(records: &Bytes, acquired: &[Acquired]) -> Result<Bytes, Error> {
    let mut out = BytesMut::new();
    let mut rest = records.clone();
    let mut at = 0;
    while !rest.is_empty() && at < acquired.len() {
        let (b, next) = Batch::parse(&rest)?;
        let Range { first, last } = range_of(&b);
        while acquired.get(at).is_some_and(|a| a.last < first) {
            at += 1;
        }
        if acquired.get(at).is_some_and(|a| a.first <= last) {
            out.extend_from_slice(&rest[..b.len()]);
        }
        rest = next;
    }
    Ok(out.freeze())
}

/// The offsets `b` spans.
fn range_of(b: &Batch) -> Range {
    Range {
        first: i64::try_from(b.base_offset()).unwrap_or(i64::MAX),
        last: i64::try_from(b.last_offset()).unwrap_or(i64::MAX),
    }
}

/// The offsets of `records`, read from offset `from` on, that hold no record to deliver.
#[derive(Debug, Default, PartialEq, Eq)]
struct Gaps {
    /// Every one of them, in order, neighbours joined.
    all: Vec<Range>,
    /// Those that are whole batches, or lie between two: nothing of them is sent, so the ranges around them fit in
    /// the room they leave. The others are holes in a compacted batch.
    batches: Vec<Range>,
}

impl Gaps {
    /// Those to take out of what was `acquired` where the answer has room for `room` more ranges. Every hole in it
    /// splits a range in two; with more holes than room they stay in the ranges, and the member acknowledges them as
    /// gaps, as Kafka has it do. Whole batches always go: a member never gets a record of an aborted transaction.
    fn within(&self, acquired: &[Acquired], room: usize) -> &[Range] {
        // What was not acquired splits nothing, however much of it was read.
        let split = |gaps: &[Range]| {
            let hit = |g: &&Range| {
                let at = acquired.partition_point(|a| a.last < g.first);
                acquired.get(at).is_some_and(|a| a.first <= g.last)
            };
            gaps.iter().filter(hit).count()
        };
        let holes = split(&self.all).saturating_sub(split(&self.batches));
        if holes > room { &self.batches } else { &self.all }
    }
}

/// The bytes share fetches decode in a round of the node to find the holes in compacted batches. Every fetch of a
/// round shares them, so neither a long backlog, nor many fetches, nor small batches that decode to large ones keep
/// the node from its elections. The count starts again when the waiting fetches are tried, after the round's requests
/// were taken: from one such time to the next at most `limit` is decoded and one batch more, which may be longer than
/// all of it, so that a batch of any length is passed. One turn of the node's loop, whose requests spend what the last
/// one left, decodes at most twice that. A fetch left without waits for the next round, which starts with it
/// ([`Clients::share_fetches_deferred`]).
#[derive(Debug)]
pub(crate) struct GapDecode {
    /// Decoded since the waiting fetches were last tried.
    pub(crate) decoded: usize,
    /// No further batch is decoded in a round once so many bytes were.
    pub(crate) limit: usize,
    /// The batches decoded since the node started.
    #[cfg(test)]
    pub(crate) batches: usize,
}

impl Default for GapDecode {
    fn default() -> GapDecode {
        GapDecode {
            decoded: 0,
            limit: MAX_DECODED,
            #[cfg(test)]
            batches: 0,
        }
    }
}

impl GapDecode {
    /// Whether the round decodes another batch.
    fn may(&self) -> bool {
        self.decoded < self.limit
    }

    /// The offsets of the records `b` holds.
    fn offsets(&mut self, b: &Batch) -> Result<Vec<i64>, Error> {
        #[cfg(test)]
        {
            self.batches += 1;
        }
        let block = b.record_block()?;
        self.decoded += block.len().max(1);
        let records = b.records_in(block)?;
        Ok(records.into_iter().map(|r| i64::try_from(r.offset).unwrap_or(i64::MAX)).collect())
    }
}

/// Adds `r` to `to`, joined with the last range where it follows it.
fn join(to: &mut Vec<Range>, r: Range) {
    match to.last_mut() {
        Some(l) if l.last + 1 == r.first => l.last = r.last,
        _ => to.push(r),
    }
}

/// What a scan of read batches found.
struct Scanned {
    gaps: Gaps,
    /// The bytes of the batches scanned; the others are read again when their turn comes.
    len: usize,
    /// The records found that may be handed out.
    found: i64,
    /// The round had no decoding left for the next batch.
    stopped: bool,
}

/// Scans `records`, read from offset `from` on, for gaps: batches that are not data (Raft's and Lotse's control
/// batches, transaction markers), records compaction removed, offsets the log has no batch for, and data `aborted`
/// names by producer id and offset.
///
/// Batch by batch, since only its records tell where a compacted batch has holes, and decoding them is work done on
/// the node's main loop: it ends once `want` records were found that `acquirable` says may be handed out in an offset
/// range, past `reach`, the last offset that may be, or before a compacted batch the round has no decoding left for
/// ([`GapDecode`]). Nothing past the last batch scanned may be acquired.
fn scan(
    from: i64,
    records: &Bytes,
    (want, reach): (i64, i64),
    acquirable: impl Fn(i64, i64) -> i64,
    aborted: impl Fn(u64, u64) -> bool,
    decode: &mut GapDecode,
) -> Result<Scanned, Error> {
    let mut s = Scanned { gaps: Gaps::default(), len: 0, found: 0, stopped: false };
    let whole = |gaps: &mut Gaps, r: Range| {
        join(&mut gaps.all, r);
        join(&mut gaps.batches, r);
    };
    let mut expected = from;
    let mut rest = records.clone();
    while !rest.is_empty() && s.found < want {
        let (b, next) = Batch::parse(&rest)?;
        let r = range_of(&b);
        if r.first > reach {
            break;
        }
        let a = b.attributes();
        let data = a.kind == BatchKind::Data && !a.control;
        let gone = !data || b.is_empty() || (a.transactional && aborted(b.producer_id(), b.base_offset()));
        // Only compaction leaves a batch with fewer records than offsets.
        let holed = !gone && b.record_count() != b.span();
        if holed && !decode.may() {
            s.stopped = true;
            break;
        }
        if r.first > expected {
            whole(&mut s.gaps, Range { first: expected, last: r.first - 1 });
        }
        if gone {
            whole(&mut s.gaps, r);
        } else {
            s.found += acquirable(r.first.max(expected), r.last);
        }
        if holed {
            let mut hole = r.first;
            let mut close = |hole: i64, before: i64| {
                if hole < before {
                    join(&mut s.gaps.all, Range { first: hole, last: before - 1 });
                    s.found -= acquirable(hole.max(expected), before - 1);
                }
            };
            for offset in decode.offsets(&b)? {
                close(hole, offset);
                hole = offset + 1;
            }
            close(hole, r.last + 1);
        }
        expected = expected.max(r.last + 1);
        s.len += b.len();
        rest = next;
    }
    Ok(s)
}

/// `records` without the batches that end before `offset`.
fn from_offset(records: Bytes, offset: i64) -> Result<Bytes, Error> {
    let mut rest = records;
    while !rest.is_empty() {
        let (b, next) = Batch::parse(&rest)?;
        if range_of(&b).last >= offset {
            break;
        }
        rest = next;
    }
    Ok(rest)
}

/// A partition named in an answer for its acknowledgements' outcome alone.
fn only_acknowledged((tp, (code, message)): (Tp, (i16, Option<String>))) -> (Tp, PartitionData) {
    let o = PartitionData {
        partition_index: tp.1,
        acknowledge_error_code: code,
        acknowledge_error_message: message,
        records: Some(Bytes::new()),
        ..Default::default()
    };
    (tp, o)
}

/// An answer's partitions under their topics, both in the order they first came in.
fn by_topic(partitions: impl IntoIterator<Item = (Tp, PartitionData)>) -> Vec<ShareFetchableTopicResponse> {
    let mut responses: Vec<ShareFetchableTopicResponse> = Vec::new();
    let mut place: BTreeMap<[u8; 16], usize> = BTreeMap::new();
    for ((topic_id, _), o) in partitions {
        let at = *place.entry(topic_id).or_insert_with(|| {
            responses.push(ShareFetchableTopicResponse { topic_id, ..Default::default() });
            responses.len() - 1
        });
        responses[at].partitions.push(o);
    }
    responses
}

/// The batches of `records` as share acquisition sees them: first and last offset each.
fn ranges(records: &Bytes) -> Result<Vec<Range>, Error> {
    let mut out = Vec::new();
    let mut rest = records.clone();
    while !rest.is_empty() {
        let (b, next) = Batch::parse(&rest)?;
        out.push(range_of(&b));
        rest = next;
    }
    Ok(out)
}

impl Clients {
    /// A `ShareFetch` past its request's checks: its session, its partitions' checks, its acknowledgements, then the
    /// fetch, answered now or kept until it can be ([`Clients::retry_share_fetches`]).
    pub(super) async fn share_fetch<R: Runtime, S: StateMachine>(
        &mut self,
        outbox: Arc<Outbox>,
        call: ShareFetchCall,
        (principal, mechanism): (&Principal, u8),
        view: &ClusterView<'_>,
        groups: &Groups<R, S>,
    ) -> Result<(), Error> {
        let id = call.header.correlation_id as u32;
        let tenant = call.listener.tenant.clone();
        let key: SessionKey = (tenant.clone(), call.group.clone(), call.member.clone());
        let asked = Asked {
            owner: Owner::new(&tenant, principal),
            epoch: call.epoch,
            wanted: &call.wanted,
            forgotten: &call.forgotten,
            acknowledges: !call.acks.partitions.is_empty(),
            conn: &outbox,
        };
        let deadline = view.now + Duration::from_millis(u64::from(call.max_wait_ms));
        // As Kafka caps it: more would only have the connection paused, while records other members could take stay
        // locked.
        let window = view.node.limits.window_bytes(&tenant, principal, Dir::Out);
        let max_bytes = window.map_or(call.max_bytes, |w| call.max_bytes.min(usize::try_from(w).unwrap_or(usize::MAX)));
        let mut pending = PendingShareFetch {
            outbox: outbox.clone(),
            header: call.header.clone(),
            listener: call.listener.clone(),
            principal: principal.clone(),
            key: key.clone(),
            within: None,
            deadline,
            no_wait: call.max_wait_ms == 0,
            // More than may be answered would only wait out the time.
            min_bytes: call.min_bytes.min(max_bytes).min(FETCH_RECORDS_MAX),
            max_bytes,
            max_records: call.max_records,
            batch_size: call.batch_size,
            mode: call.mode,
            fetch_nothing: call.renew_only || call.max_records <= 0 || call.max_bytes == 0,
            parts: Vec::new(),
            acks: ShareAcks::default(),
            refused_later: None,
            throttle_ms: 0,
            failed: false,
            deferred: Deferred::No,
            queued: false,
        };
        // The partitions of a session it closes, to release what the member holds there.
        let mut ended = None;
        let context = if call.too_many { Err(Refusal::LimitReached) } else { self.share_sessions.context(&key, asked) };
        let partitions = match context {
            Ok(Context::Full { within, partitions }) => {
                pending.within = Some(within);
                partitions
            }
            Ok(Context::Subsequent { within, partitions }) => {
                pending.within = Some(within);
                partitions
            }
            Ok(Context::Final(tps)) => {
                ended = Some(tps);
                pending.fetch_nothing = true;
                Vec::new()
            }
            Err(Refusal::Code(code)) => {
                outbox.kafka_fulfil(id, refusal(&call.header, code, None));
                return Ok(());
            }
            Err(Refusal::LimitReached) => {
                pending.refused_later = Some(code::SHARE_SESSION_LIMIT_REACHED);
                if let Some(p) = self.try_share_fetch(pending, false, view, groups).await? {
                    self.share_fetches.push(p);
                }
                return Ok(());
            }
        };
        // A renewing fetch answers nothing of its partitions but the acknowledgements' outcomes, as in Kafka.
        let partitions = if call.renew_only { Vec::new() } else { partitions };
        let ids = partitions.iter().chain(call.acks.partitions.keys()).map(|(id, _)| *id).collect();
        let topics = self.judge_share_topics(ids, (principal, mechanism), &outbox.peer, &tenant, view);
        let unchecked = self.share_sessions.unchecked(&key);
        for tp in partitions {
            let (topic_id, index) = tp;
            let mut part =
                Part { tp, resource: None, error: None, leader: None, records: Bytes::new(), acquired: Vec::new() };
            match topics[&topic_id] {
                Err(code) => part.error = Some(code),
                Ok((resource, partitions)) => {
                    part.resource = Some(resource);
                    if usize::try_from(index).map_or(true, |i| i >= partitions.len()) {
                        part.error = Some(code::UNKNOWN_TOPIC_OR_PARTITION);
                    } else if call.behind {
                        part.error = Some(code::NOT_LEADER_OR_FOLLOWER);
                    } else if unchecked.contains(&tp)
                        && let Ok(partition) = u32::try_from(index)
                    {
                        self.shares.check(&(tenant.clone(), key.1.clone(), resource, partition), view, groups);
                        self.share_sessions.checked(&key, &tp);
                    }
                }
            }
            pending.parts.push(part);
        }
        // Acknowledgements first, then what the member of an ended session still holds is released, as Kafka's
        // `releaseSession` runs once the answer is made.
        pending.acks = self.acknowledge_shares(&key, &call.acks, &topics, call.behind, view, groups);
        if let Some(mut tps) = ended {
            pending.acks.release_after(&mut tps);
            self.release_member(&key, &tps, view);
        }
        let final_try = pending.no_wait || pending.fetch_nothing;
        if let Some(p) = self.try_share_fetch(pending, final_try, view, groups).await? {
            self.share_fetches.push(p);
        }
        Ok(())
    }

    /// Looks up and judges each topic a share request names once: its stream, `UNKNOWN_TOPIC_ID` for one the tenant
    /// lacks or the principal may not see, and `TOPIC_AUTHORIZATION_FAILED`, audited, for one it may not read.
    pub(super) fn judge_share_topics<'a>(
        &mut self,
        ids: BTreeSet<[u8; 16]>,
        (principal, mechanism): (&Principal, u8),
        peer: &str,
        tenant: &str,
        view: &'a ClusterView<'_>,
    ) -> Topics<'a> {
        let host = crate::access::acl_host(peer);
        let streams = streams_of(view, tenant, &ids);
        let mut topics = Topics::new();
        for id in ids {
            let stream = streams.get(&id).copied().filter(|(resource, _)| {
                view.access.resources.get(resource).is_some_and(|(name, _)| {
                    view.access.may(principal, host, lotse_auth::roles::Operation::Describe, tenant, name)
                })
            });
            let judged = match stream {
                None => Err(code::UNKNOWN_TOPIC_ID),
                Some((resource, _)) if view.access.check(principal, host, &topic_probe(resource)).is_err() => {
                    self.record_denied(principal, mechanism, view, peer, &topic_probe(resource), Some(tenant));
                    Err(code::TOPIC_AUTHORIZATION_FAILED)
                }
                Some(stream) => Ok(stream),
            };
            topics.insert(id, judged);
        }
        topics
    }

    /// Releases what `member` holds in the partitions of its ended session that this node has loaded: available
    /// again, delivery counts kept, written in the background.
    pub(super) fn release_member(&mut self, key: &SessionKey, tps: &[Tp], view: &ClusterView<'_>) {
        let streams = streams_of(view, &key.0, &topic_ids(tps));
        self.release_in(key, tps, &streams, view.now);
    }

    fn release_in(
        &mut self,
        (tenant, group, member): &SessionKey,
        tps: &[Tp],
        streams: &BTreeMap<[u8; 16], Stream<'_>>,
        now: Instant,
    ) {
        for (topic_id, index) in tps {
            if let (Some(&(resource, _)), Ok(partition)) = (streams.get(topic_id), u32::try_from(*index)) {
                self.shares.release(&(tenant.clone(), group.clone(), resource, partition), member);
            }
        }
        if !self.share_sessions.has_group(tenant, group) {
            self.shares.group_idle(tenant, group, now);
        }
    }

    /// Whether a share fetch waits for nothing but the node's next round, which is then to come at once.
    pub(crate) fn share_fetches_deferred(&self) -> bool {
        self.share_fetches.iter().any(|p| p.deferred != Deferred::No)
    }

    /// Ends the share sessions of closed connections, releasing what their members held, as Kafka's broker does
    /// when a share consumer's connection drops.
    pub(crate) fn end_closed_share_sessions(&mut self, view: &ClusterView<'_>) {
        // Many connections may close at once: each tenant's topics are looked up once for all of them.
        let mut by_tenant: BTreeMap<String, Vec<(SessionKey, Vec<Tp>)>> = BTreeMap::new();
        for (key, tps) in self.share_sessions.closed() {
            by_tenant.entry(key.0.clone()).or_default().push((key, tps));
        }
        for (tenant, sessions) in by_tenant {
            let ids = sessions.iter().flat_map(|(_, tps)| topic_ids(tps)).collect();
            let streams = streams_of(view, &tenant, &ids);
            for (key, tps) in &sessions {
                self.release_in(key, tps, &streams, view.now);
            }
        }
    }

    /// Tries the waiting share fetches again: after a commit, when a share partition changed (loaded, released,
    /// acknowledged, a lock ran out), once the acknowledgements they carried are `decided`, when the last round
    /// deferred them, and at their deadlines.
    pub(crate) async fn retry_share_fetches<R: Runtime, S: StateMachine>(
        &mut self,
        committed: bool,
        decided: &mut Decided,
        view: &ClusterView<'_>,
        groups: &Groups<R, S>,
    ) -> Result<(), Error> {
        let changed = self.shares.take_changed();
        self.share_scan.decoded = 0;
        // Those the last round had no decoding left for come first, so each has its turn.
        let mut waiting = std::mem::take(&mut self.share_fetches);
        waiting.sort_by_key(|p| p.deferred);
        for mut p in waiting {
            // No one is left to answer; what it acquired would stay locked.
            if p.outbox.closed.load(Ordering::Acquire) {
                self.abandon_acks(&p.acks);
                continue;
            }
            let settled = self.settle_acks(&mut p.acks, decided, view, groups);
            let final_try = view.now >= p.deadline;
            if committed || changed || settled || final_try || p.queued || p.deferred != Deferred::No {
                if let Some(p) = self.try_share_fetch(p, final_try, view, groups).await? {
                    self.share_fetches.push(p);
                }
            } else {
                self.share_fetches.push(p);
            }
        }
        Ok(())
    }

    /// One try of a share fetch: answered, or given back to wait (see the module docs).
    async fn try_share_fetch<R: Runtime, S: StateMachine>(
        &mut self,
        mut p: PendingShareFetch,
        final_try: bool,
        view: &ClusterView<'_>,
        groups: &Groups<R, S>,
    ) -> Result<Option<PendingShareFetch>, Error> {
        if let Some(code) = p.refused_later {
            if final_try || p.no_wait {
                let id = p.header.correlation_id as u32;
                p.outbox.kafka_fulfil(id, refusal(&p.header, code, None));
                return Ok(None);
            }
            return Ok(Some(p));
        }
        // An acknowledgement is answered only once it is written, and what it changes comes before the fetch.
        if !p.acks.settled() {
            return Ok(Some(p));
        }
        // Nothing to fetch, or no partition left to fetch from: answered at once, as Kafka completes a fetch whose
        // partitions all failed their checks.
        if p.fetch_nothing || p.parts.iter().all(|part| part.resource.is_none() || part.error.is_some()) {
            self.answer_share_fetch(p, view, groups);
            return Ok(None);
        }
        // Nothing is acquired for a member that could no longer give it back: its session ended or moved on while the
        // fetch waited, and what it held was released then, or it left the group.
        let (tenant, group, member) = &p.key;
        let gone = if is_share_member(view, groups, tenant, group, member) == Some(false) {
            Some(code::UNKNOWN_MEMBER_ID)
        } else {
            p.within.and_then(|within| self.share_sessions.check(&p.key, within).err())
        };
        if let Some(code) = gone {
            self.refuse_share_fetch(p, code, view, groups);
            return Ok(None);
        }
        // Its connection's requests are served one after another, as Kafka's broker does: what an earlier one still
        // waits for, or a pause this fetch did not see when it came, is waited for with nothing acquired.
        p.queued = !p.outbox.kafka_next(p.header.correlation_id as u32) || p.outbox.pauses().paused(Dir::Out, view.now);
        if p.queued {
            p.deferred = Deferred::No;
            return Ok(Some(p));
        }
        // Where each partition stands; what to read for those whose share partition is loaded here and can hand
        // something out.
        let resources: BTreeSet<u64> = p.parts.iter().filter_map(|part| part.resource).collect();
        let placed: BTreeMap<u64, &[GroupId]> = view
            .streams
            .iter()
            .filter(|s| resources.contains(&s.resource_id))
            .map(|s| (s.resource_id, &s.partitions[..]))
            .collect();
        let mut reads: Vec<Read> = Vec::new();
        let mut any_error = false;
        for (i, part) in p.parts.iter_mut().enumerate() {
            let Some(resource) = part.resource.filter(|_| part.error.is_none()) else { continue };
            let index = u32::try_from(part.tp.1).unwrap_or(u32::MAX);
            let key: ShareKey = (p.key.0.clone(), p.key.1.clone(), resource, index);
            let g = placed.get(&resource).and_then(|ps| ps.get(index as usize)).copied();
            match self.shares.partition_in(&key, g, view, groups) {
                Ok(Some(share)) => {
                    let Some(group) = g else { continue };
                    let Some(replica) = groups.get(&group) else { continue };
                    // Below the log start there is nothing to read: records were deleted, or retention took them.
                    // The share partition moves past them, where Kafka's answers with nothing first.
                    let log_start = replica.log_start();
                    if u64::try_from(share.next_fetch_offset()).is_ok_and(|o| o < log_start) {
                        share.move_start(i64::try_from(log_start).unwrap_or(i64::MAX));
                    }
                    // Its data would take the others' room for nothing.
                    if !share.can_acquire() {
                        continue;
                    }
                    let offset = share.next_fetch_offset();
                    let committed = share.config().isolation == Isolation::ReadCommitted;
                    let limit = if committed { replica.last_stable_offset() } else { replica.raft_ref().commit() };
                    if let Ok(offset) = u64::try_from(offset)
                        && offset >= log_start
                        && offset < limit
                    {
                        reads.push(Read { part: i, group, key, offset, limit, committed });
                    }
                }
                // Loading: the fetch waits for it, as Kafka's waits in its purgatory.
                Ok(None) => {}
                Err(refused) => {
                    part.error = Some(partition_code(refused));
                    part.leader = g.and_then(|g| share_leader(&self.leaders, g, view, groups));
                    any_error = true;
                }
            }
        }

        // Read what each has, within the answer's room, each its even share of the bytes and what does not divide to
        // the first. A batch longer than its share still goes out where the whole answer has room, and the first
        // one read whatever its length, so no batch is too long to be fetched.
        let fits = FETCH_RECORDS_MAX.saturating_sub(p.parts.len().saturating_mul(FETCH_PARTITION_OVERHEAD));
        let mut budget = p.max_bytes.min(fits);
        let (share, over) = (budget / reads.len().max(1), budget % reads.len().max(1));
        let mut total = 0usize;
        // Whether some partition has more than its share: waiting would not bring more bytes.
        let mut full = false;
        let mut read: Vec<(Read, Bytes, Gaps)> = Vec::new();
        // The records found so far: once there are as many as asked for, the other partitions wait for their turn.
        let mut found = 0i64;
        let (decoded_before, mut stopped, mut passed) = (self.share_scan.decoded, false, false);
        // What gaps alone may still cost this try.
        let (mut gap_reads, mut gap_bytes) = (MAX_GAP_READS, FETCH_RECORDS_MAX);
        for (n, mut r) in reads.into_iter().enumerate() {
            if budget == 0 {
                break;
            }
            if found >= p.max_records {
                full = true;
                break;
            }
            let replica = groups.get(&r.group).expect("read only from a replica here");
            let mine = if n == 0 { share + over } else { share };
            let (records, gaps) = loop {
                let data = replica.log().read(r.offset, mine.min(budget)).await?;
                let mut records = committed_prefix(data, r.limit)?;
                if total > 0 {
                    records = whole_batches_within(records, budget)?;
                }
                let from = i64::try_from(r.offset).unwrap_or(i64::MAX);
                let Ok(Some(share)) = self.shares.partition_in(&r.key, Some(r.group), view, groups) else {
                    break (Bytes::new(), Gaps::default());
                };
                let scanned = scan(
                    from,
                    &records,
                    (share.room(p.max_records - found), share.reach()),
                    |first, last| share.acquirable(first, last),
                    |producer, o| r.committed && replica.aborted_at(producer, o),
                    &mut self.share_scan,
                )?;
                records.truncate(scanned.len);
                stopped |= scanned.stopped;
                let gaps = scanned.gaps;
                // Gaps that come next are nobody's: past them, before it is judged whether there is enough.
                if !self.shares.skip_gaps(&r.key, &gaps.all) {
                    found += scanned.found;
                    break (records, gaps);
                }
                let Ok(Some(share)) = self.shares.partition_in(&r.key, Some(r.group), view, groups) else {
                    break (Bytes::new(), Gaps::default());
                };
                let next = share.next_fetch_offset();
                let left = from_offset(records.clone(), next)?;
                if !left.is_empty() {
                    found += scanned.found;
                    break (left, gaps);
                }
                // Nothing left of what was read: read on.
                r.offset = u64::try_from(next).unwrap_or(u64::MAX);
                if r.offset >= r.limit || !share.can_acquire() {
                    break (Bytes::new(), Gaps::default());
                }
                gap_reads = gap_reads.saturating_sub(1);
                gap_bytes = gap_bytes.saturating_sub(records.len());
                if gap_reads == 0 || gap_bytes == 0 {
                    // Enough for one round: the next goes on.
                    passed = true;
                    break (Bytes::new(), Gaps::default());
                }
            };
            budget = budget.saturating_sub(records.len());
            total += records.len();
            // Nothing read, though there is something: a batch longer than what is left of the room, or gaps to go on
            // with.
            let end = ranges(&records)?.last().map_or(i64::try_from(r.offset).unwrap_or(i64::MAX), |b| b.last + 1);
            full |= end < i64::try_from(r.limit).unwrap_or(i64::MAX);
            if !records.is_empty() {
                read.push((r, records, gaps));
            }
        }
        // Nothing is acquired while the fetch waits, so what it has not handed out stays available to others.
        let enough = total >= p.min_bytes.max(1) || (full && total > 0);
        p.failed |= any_error;
        // One that others left no decoding is not answered yet, whatever its other partitions have or answer: the
        // partition that needed some would look empty, and lose its turn with every fetch that comes to a round used
        // up already. In the next round it comes first and decodes, so this happens to it only while others wait
        // before it, each of them once.
        let starved = stopped && self.share_scan.decoded == decoded_before;
        p.deferred = match total == 0 && (stopped || passed) {
            _ if starved => Deferred::Starved,
            true => Deferred::Cut,
            false => Deferred::No,
        };
        if starved || (!enough && !p.failed && !final_try && !p.no_wait) {
            return Ok(Some(p));
        }

        let now_ms = crate::throttle::millis(view.now);
        let mut remaining = p.max_records;
        let mut handed = 0usize;
        // The ranges are named in the answer too: what the records leave of its room.
        let mut max_ranges = (fits.saturating_sub(total) / ACQUIRED_RANGE_LEN).max(MIN_ACQUIRED_RANGES);
        for (r, records, gaps) in read {
            if remaining <= 0 || max_ranges == 0 {
                break;
            }
            let Ok(Some(share)) = self.shares.partition_in(&r.key, Some(r.group), view, groups) else { continue };
            let max_records = u32::try_from(remaining).unwrap_or(u32::MAX);
            let ask = Ask { max_records, batch_size: p.batch_size, max_ranges, mode: p.mode };
            let acquired = share.acquire_in_batches(now_ms, &p.key.2, &ranges(&records)?, ask);
            let gaps = gaps.within(&acquired, max_ranges - acquired.len());
            let acquired = self.shares.archive_gaps(&r.key, &p.key.2, acquired, gaps);
            let count: i64 = acquired.iter().map(|a| a.last - a.first + 1).sum();
            remaining -= count;
            max_ranges = max_ranges.saturating_sub(acquired.len());
            let records = holding(&records, &acquired)?;
            handed += records.len();
            self.stats.group(r.group).fetch_bytes += records.len() as u64;
            p.parts[r.part].records = records;
            p.parts[r.part].acquired = acquired;
        }
        // Nothing to hand out after all: wait for what comes back or comes new. A partition that can acquire hands
        // out what it read, so this only keeps a member from asking in a loop should one ever not.
        if handed == 0 && !p.failed && !final_try && !p.no_wait {
            return Ok(Some(p));
        }
        if handed > 0 {
            let charges = vec![(p.key.0.clone(), handed as u64)];
            let throttle_ms = self.throttles.charge(now_ms, view.node.limits, &p.principal, &charges, Dir::Out);
            p.outbox.pause(Dir::Out, view.now, throttle_ms);
            p.throttle_ms = throttle_ms;
        }
        self.answer_share_fetch(p, view, groups);
        Ok(None)
    }

    /// Refuses `p`, whose member or session went away while it waited: with `code`, and nothing acquired. The
    /// acknowledgements it carried were taken and written all the same, so their outcomes are answered as Kafka
    /// answers them, beside the code when the session moved on (Kafka's `ShareSessionContext`, 123) and without one
    /// when it ended or the member left, which Kafka does not check here: a refusal would have the member send again
    /// what was taken.
    fn refuse_share_fetch<R: Runtime, S: StateMachine>(
        &self,
        p: PendingShareFetch,
        code: i16,
        view: &ClusterView<'_>,
        groups: &Groups<R, S>,
    ) {
        let id = p.header.correlation_id as u32;
        let acks = p.acks.codes();
        if acks.is_empty() {
            p.outbox.kafka_fulfil(id, refusal(&p.header, code, None));
            return;
        }
        let lock_ms = super::share::share_config_of(view, groups, &p.key.0, &p.key.1).lock_duration_ms;
        let response = ShareFetchResponse {
            error_code: if code == code::INVALID_SHARE_SESSION_EPOCH { code } else { code::NONE },
            acquisition_lock_timeout_ms: i32::try_from(lock_ms).unwrap_or(i32::MAX),
            responses: by_topic(acks.into_iter().map(only_acknowledged)),
            ..Default::default()
        };
        p.outbox
            .kafka_fulfil(id, Reply::Frame(frame::encode_response(&p.header, &KafkaResponse::ShareFetch(response))));
    }

    /// Writes Kafka's answer to `p`.
    fn answer_share_fetch<R: Runtime, S: StateMachine>(
        &mut self,
        mut p: PendingShareFetch,
        view: &ClusterView<'_>,
        groups: &Groups<R, S>,
    ) {
        let id = p.header.correlation_id as u32;
        let lock_ms = super::share::share_config_of(view, groups, &p.key.0, &p.key.1).lock_duration_ms;
        let mut leaders: BTreeSet<NodeId> = BTreeSet::new();
        // The partitions in the answer, each with what the session judges it by.
        let mut answered: Vec<(Tp, PartitionData)> = Vec::new();
        for part in std::mem::take(&mut p.parts).into_iter().filter(|part| !p.fetch_nothing || part.error.is_some()) {
            let mut o = PartitionData {
                partition_index: part.tp.1,
                error_code: part.error.unwrap_or(code::NONE),
                records: Some(Bytes::new()),
                ..Default::default()
            };
            if !part.records.is_empty() {
                match super::fetch::kafka_records(&part.records) {
                    Ok(records) => o.records = Some(records),
                    Err(why) => {
                        tracing::error!(%why, "a stored batch cannot be written as Kafka's");
                        o.error_code = code::CORRUPT_MESSAGE;
                    }
                }
            }
            if o.error_code == code::NONE {
                o.acquired_records = part
                    .acquired
                    .iter()
                    .map(|a| AcquiredRecords {
                        first_offset: a.first,
                        last_offset: a.last,
                        delivery_count: i16::try_from(a.delivery_count).unwrap_or(i16::MAX),
                        ..Default::default()
                    })
                    .collect();
            }
            if o.error_code == code::NOT_LEADER_OR_FOLLOWER
                && let Some((node, term)) = part.leader
            {
                o.current_leader = LeaderIdAndEpoch {
                    leader_id: node_id(node),
                    leader_epoch: i32::try_from(term).unwrap_or(i32::MAX),
                    ..Default::default()
                };
                leaders.insert(node);
            }
            answered.push((part.tp, o));
        }
        // A continued session answers only partitions with news.
        if let Some(within) = p.within.filter(|w| w.continued.is_some()) {
            let judged: Vec<(Tp, bool, bool)> = answered
                .iter()
                .map(|(tp, o)| (*tp, o.records.as_ref().is_some_and(|r| !r.is_empty()), o.error_code != code::NONE))
                .collect();
            match self.share_sessions.answered(&p.key, within, &judged) {
                Ok(include) => {
                    let mut include = include.into_iter();
                    answered.retain(|_| include.next().unwrap_or(false));
                }
                Err(code) => {
                    self.refuse_share_fetch(p, code, view, groups);
                    return;
                }
            }
        }
        // The acknowledgements' outcomes, on their partitions, or as partitions of their own.
        let mut acks = p.acks.codes();
        for (tp, o) in &mut answered {
            if let Some((code, message)) = acks.remove(tp) {
                (o.acknowledge_error_code, o.acknowledge_error_message) = (code, message);
            }
        }
        answered.extend(acks.into_iter().map(only_acknowledged));
        let responses = by_topic(answered);
        let node_endpoints = endpoints(&leaders, &p.listener, (&p.principal, &p.outbox.peer), view, groups)
            .into_iter()
            .map(|(node_id, host, port, rack)| NodeEndpoint { node_id, host, port, rack, ..Default::default() })
            .collect();
        let response = ShareFetchResponse {
            throttle_time_ms: i32::try_from(p.throttle_ms).unwrap_or(i32::MAX),
            acquisition_lock_timeout_ms: i32::try_from(lock_ms).unwrap_or(i32::MAX),
            responses,
            node_endpoints,
            ..Default::default()
        };
        p.outbox
            .kafka_fulfil(id, Reply::Frame(frame::encode_response(&p.header, &KafkaResponse::ShareFetch(response))));
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn holes_the_answer_has_no_room_for_stay_and_whole_batches_go() {
        let r = |first, last| Range { first, last };
        let gaps = Gaps { all: vec![r(1, 1), r(3, 3), r(5, 9)], batches: vec![r(5, 9)] };
        let got = |first, last| [Acquired { first, last, delivery_count: 1 }];
        assert_eq!(gaps.within(&got(0, 9), 2), gaps.all);
        assert_eq!(gaps.within(&got(0, 9), 1), [r(5, 9)]);
        assert_eq!(gaps.within(&got(0, 2), 1), gaps.all, "holes outside what was acquired take no room");
        assert_eq!(gaps.within(&got(3, 3), 0), [r(5, 9)], "one inside does");
    }

    /// Six offsets with records at 0 and 4, compaction having taken the others.
    fn holed(base: u64) -> Bytes {
        let mut b = lotse_record::BatchBuilder::new(lotse_record::BatchOptions::default());
        (0..6).for_each(|_| b.push(0, None, Some(b"v"), &[]));
        let (b, _) = Batch::parse(&b.finish().unwrap()).unwrap();
        let mut raw = lotse_record::compact(&b, |r| r.offset % 4 == 0).unwrap().unwrap().to_vec();
        lotse_record::stamp(&mut raw, base, 1).unwrap();
        raw.into()
    }

    #[test]
    fn a_scan_ends_with_the_batch_that_holds_the_last_record_wanted() {
        let one = holed(0);
        let records = Bytes::from([&one[..], &holed(6), &holed(12)].concat());
        let r = |first, last| Range { first, last };
        // Holes are no records: three wanted are in the first two batches, four too, five only with the third.
        for (want, batches) in [(1, 1), (2, 1), (3, 2), (4, 2), (5, 3)] {
            let mut decode = GapDecode::default();
            let all = |first: i64, last: i64| last - first + 1;
            let s = scan(0, &records, (want, i64::MAX), all, |_, _| false, &mut decode).unwrap();
            assert_eq!((s.len, s.found, s.stopped), (batches * one.len(), 2 * batches as i64, false), "want {want}");
            assert_eq!(decode.batches, batches);
            let holes = [r(1, 3), r(5, 5), r(7, 9), r(11, 11), r(13, 15), r(17, 17)];
            assert_eq!((s.gaps.all, s.gaps.batches), (holes[..2 * batches].to_vec(), vec![]));
        }
    }
}
