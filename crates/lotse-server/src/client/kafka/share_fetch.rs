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
//! every epoch (Kafka's `PartitionRotateStrategy`); one that can hand out nothing, its record locks used up, is not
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
//! whose session ended or whose member left the group meanwhile is refused: what it acquired could not be released.
//!
//! Acknowledgements a fetch carries are `ShareAcknowledge`'s work and come first ([`Clients::fetch_acknowledgements`]).

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::Duration;

use bytes::{Bytes, BytesMut};
use lotse_kafka::frame::{self, KafkaResponse, RequestHeader};
use lotse_kafka::messages::share_fetch_request::AcknowledgementBatch;
use lotse_kafka::messages::share_fetch_response::{
    AcquiredRecords, LeaderIdAndEpoch, NodeEndpoint, PartitionData, ShareFetchableTopicResponse,
};
use lotse_kafka::messages::{ShareFetchRequest, ShareFetchResponse};
use lotse_kafka::wire;
use lotse_proto::{ErrorCode, FetchResource, GroupHeartbeatRequest, Request};
use lotse_raft::NodeId;
use lotse_record::Batch;
use lotse_rt::{Instant, Runtime};

use super::sessions::MAX_SESSION_PARTITIONS;
use super::sessions::Owner;
use super::share::ShareKey;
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
use crate::wire::GroupId;

type Groups<R, S> = BTreeMap<GroupId, Replica<R, S>>;

/// The longest member id Kafka's broker takes (`KafkaApis.isMemberIdValid`).
const MAX_MEMBER_ID_CHARS: usize = 36;

/// What an acquired range adds to the answer: two offsets, a count and its empty tagged fields.
const ACQUIRED_RANGE_LEN: usize = 8 + 8 + 2 + 1;

/// The acquired ranges an answer names whatever its records take, well within the frame's headroom.
const MIN_ACQUIRED_RANGES: usize = 1000;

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
    /// The acknowledgements the fetch carries, by partition.
    acks: Vec<(Tp, Vec<AcknowledgementBatch>)>,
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
fn group_probe(tenant: &str, group: &str, member: &str) -> Request {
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
fn topic_probe(resource_id: u64) -> Request {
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
fn is_share_member<R: Runtime, S: StateMachine>(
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
    if member.is_empty() || member.chars().count() > MAX_MEMBER_ID_CHARS {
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
    let acks = r
        .topics
        .iter()
        .flat_map(|t| {
            t.partitions
                .iter()
                .filter(|p| !p.acknowledgement_batches.is_empty())
                .map(|p| ((t.topic_id, p.partition_index), p.acknowledgement_batches.clone()))
        })
        .collect();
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
    /// The acknowledgements' outcome by partition: Kafka's `AcknowledgeErrorCode` and message.
    acks: BTreeMap<Tp, (i16, Option<String>)>,
    /// A refusal answered once the wait is over: `SHARE_SESSION_LIMIT_REACHED`, as Kafka answers it after
    /// `MaxWaitMs` so its consumer does not ask again at once.
    refused_later: Option<i16>,
    /// How long the answer's bytes hold this connection's fetches back (ADR 0148).
    throttle_ms: u32,
}

/// A read a share fetch makes: which of its parts, the partition's group and share key, and the offsets.
struct Read {
    part: usize,
    group: GroupId,
    key: ShareKey,
    offset: u64,
    limit: u64,
}

/// The streams of `tenant` with these topic ids, which Kafka can spell: resource id and number of partitions. One
/// pass over the node's streams however many ids are asked for, since each costs a hash.
fn streams_of(view: &ClusterView<'_>, tenant: &str, ids: &BTreeSet<[u8; 16]>) -> BTreeMap<[u8; 16], (u64, usize)> {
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
            found.insert(id, (s.resource_id, s.partitions.len()));
        }
    }
    found
}

/// The topic ids `tps` name.
fn topic_ids(tps: &[Tp]) -> BTreeSet<[u8; 16]> {
    tps.iter().map(|(id, _)| *id).collect()
}

/// The batches of `records` that hold any of `acquired`, Kafka's `maybeSliceFetchRecords`: from the batch that holds
/// the first acquired offset to the one that holds the last.
fn holding(records: &Bytes, acquired: &[Acquired]) -> Result<Bytes, Error> {
    let (Some(first), Some(last)) = (acquired.first().map(|a| a.first), acquired.last().map(|a| a.last)) else {
        return Ok(Bytes::new());
    };
    let mut out = BytesMut::new();
    let mut rest = records.clone();
    while !rest.is_empty() {
        let (b, next) = Batch::parse(&rest)?;
        let (base, end) = (i64::try_from(b.base_offset()).unwrap_or(i64::MAX), b.next_offset());
        let end = i64::try_from(end).unwrap_or(i64::MAX);
        if end > first && base <= last {
            out.extend_from_slice(&rest[..b.len()]);
        }
        rest = next;
    }
    Ok(out.freeze())
}

/// The batches of `records` as share acquisition sees them: first and last offset each.
fn ranges(records: &Bytes) -> Result<Vec<Range>, Error> {
    let mut out = Vec::new();
    let mut rest = records.clone();
    while !rest.is_empty() {
        let (b, next) = Batch::parse(&rest)?;
        let first = i64::try_from(b.base_offset()).unwrap_or(i64::MAX);
        let last = i64::try_from(b.next_offset()).unwrap_or(i64::MAX) - 1;
        out.push(Range { first, last });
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
            acknowledges: !call.acks.is_empty(),
            conn: &outbox,
        };
        let deadline = view.now + Duration::from_millis(u64::from(call.max_wait_ms));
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
            min_bytes: call.min_bytes.min(call.max_bytes).min(FETCH_RECORDS_MAX),
            max_bytes: call.max_bytes,
            max_records: call.max_records,
            batch_size: call.batch_size,
            mode: call.mode,
            fetch_nothing: call.renew_only || call.max_records <= 0 || call.max_bytes == 0,
            parts: Vec::new(),
            acks: BTreeMap::new(),
            refused_later: None,
            throttle_ms: 0,
        };
        let context = if call.too_many { Err(Refusal::LimitReached) } else { self.share_sessions.context(&key, asked) };
        let partitions = match context {
            Ok(Context::Full { within, partitions }) => {
                pending.within = Some(within);
                partitions
            }
            Ok(Context::Subsequent { within, mut partitions }) => {
                pending.within = Some(within);
                // Each fetch of the session starts at the next partition, so none is served last every time.
                let turn = usize::try_from(call.epoch).unwrap_or(0) % partitions.len().max(1);
                partitions.rotate_left(turn);
                partitions
            }
            Ok(Context::Final(tps)) => {
                // Acknowledgements first, then what the member still holds is released, as Kafka's `releaseSession`
                // runs once the answer is made.
                pending.acks = self.fetch_acknowledgements(&key, &call.acks);
                self.release_member(&key, &tps, view);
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
        let host = crate::access::acl_host(&outbox.peer);
        let mut denied = Vec::new();
        // A renewing fetch answers nothing of its partitions but the acknowledgements' outcomes, as in Kafka.
        let partitions = if call.renew_only { Vec::new() } else { partitions };
        // Each topic is looked up and judged once: its stream and number of partitions, or its partitions' code.
        let ids = topic_ids(&partitions);
        let streams = streams_of(view, &tenant, &ids);
        let mut topics: BTreeMap<[u8; 16], Result<(u64, usize), i16>> = BTreeMap::new();
        for id in ids {
            let stream = streams.get(&id).copied().filter(|(resource, _)| {
                view.access.resources.get(resource).is_some_and(|(name, _)| {
                    view.access.may(principal, host, lotse_auth::roles::Operation::Describe, &tenant, name)
                })
            });
            let judged = match stream {
                None => Err(code::UNKNOWN_TOPIC_ID),
                Some((resource, _)) if view.access.check(principal, host, &topic_probe(resource)).is_err() => {
                    denied.push(topic_probe(resource));
                    Err(code::TOPIC_AUTHORIZATION_FAILED)
                }
                Some(stream) => Ok(stream),
            };
            topics.insert(id, judged);
        }
        for tp in partitions {
            let (topic_id, index) = tp;
            let mut part =
                Part { tp, resource: None, error: None, leader: None, records: Bytes::new(), acquired: Vec::new() };
            match topics[&topic_id] {
                Err(code) => part.error = Some(code),
                Ok((resource, partitions)) => {
                    part.resource = Some(resource);
                    if usize::try_from(index).map_or(true, |i| i >= partitions) {
                        part.error = Some(code::UNKNOWN_TOPIC_OR_PARTITION);
                    } else if call.behind {
                        part.error = Some(code::NOT_LEADER_OR_FOLLOWER);
                    }
                }
            }
            pending.parts.push(part);
        }
        for request in &denied {
            self.record_denied(principal, mechanism, view, &outbox.peer, request, Some(&tenant));
        }
        // The acknowledgements of an open session come before its fetch.
        if !call.acks.is_empty() {
            pending.acks = self.fetch_acknowledgements(&key, &call.acks);
        }
        let final_try = pending.no_wait || pending.fetch_nothing;
        if let Some(p) = self.try_share_fetch(pending, final_try, view, groups).await? {
            self.share_fetches.push(p);
        }
        Ok(())
    }

    /// The acknowledgements a `ShareFetch` carries, by partition: Kafka's `AcknowledgeErrorCode` and message for
    /// each. They are `ShareAcknowledge`'s work, which this node does not take yet: each partition that carries some
    /// is answered `INVALID_REQUEST` and nothing changes, so its records stay with the member until their locks run
    /// out and are delivered again, as an acknowledgement that failed leaves them.
    pub(super) fn fetch_acknowledgements(
        &mut self,
        _key: &SessionKey,
        acks: &[(Tp, Vec<AcknowledgementBatch>)],
    ) -> BTreeMap<Tp, (i16, Option<String>)> {
        let why = "Acknowledgements are not taken in a ShareFetch by this node; send them with ShareAcknowledge.";
        acks.iter().map(|(tp, _)| (*tp, (code::INVALID_REQUEST, Some(why.to_string())))).collect()
    }

    /// Releases what `member` holds in the partitions of its ended session that this node has loaded: available
    /// again, delivery counts kept, written in the background.
    fn release_member(&mut self, key: &SessionKey, tps: &[Tp], view: &ClusterView<'_>) {
        let streams = streams_of(view, &key.0, &topic_ids(tps));
        self.release_in(key, tps, &streams);
    }

    fn release_in(
        &mut self,
        (tenant, group, member): &SessionKey,
        tps: &[Tp],
        streams: &BTreeMap<[u8; 16], (u64, usize)>,
    ) {
        for (topic_id, index) in tps {
            if let (Some(&(resource, _)), Ok(partition)) = (streams.get(topic_id), u32::try_from(*index)) {
                self.shares.release(&(tenant.clone(), group.clone(), resource, partition), member);
            }
        }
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
                self.release_in(key, tps, &streams);
            }
        }
    }

    /// Tries the waiting share fetches again: after a commit, when a share partition changed (loaded, released,
    /// acknowledged, a lock ran out), and at their deadlines.
    pub(crate) async fn retry_share_fetches<R: Runtime, S: StateMachine>(
        &mut self,
        committed: bool,
        view: &ClusterView<'_>,
        groups: &Groups<R, S>,
    ) -> Result<(), Error> {
        let changed = self.shares.take_changed();
        for p in std::mem::take(&mut self.share_fetches) {
            // No one is left to answer; what it acquired would stay locked.
            if p.outbox.closed.load(Ordering::Acquire) {
                continue;
            }
            let final_try = view.now >= p.deadline;
            if committed || changed || final_try {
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
            p.outbox.kafka_fulfil(p.header.correlation_id as u32, refusal(&p.header, code, None));
            return Ok(None);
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
                    let (Some(group), offset) = (g, share.next_fetch_offset()) else { continue };
                    let Some(replica) = groups.get(&group) else { continue };
                    // Its data would take the others' room for nothing.
                    if !share.can_acquire() {
                        continue;
                    }
                    let committed = share.config().isolation == Isolation::ReadCommitted;
                    let limit = if committed { replica.last_stable_offset() } else { replica.raft_ref().commit() };
                    // Below the log start there is nothing to read; what lies there is the share partition's to
                    // move past.
                    if let Ok(offset) = u64::try_from(offset)
                        && offset >= replica.log_start()
                        && offset < limit
                    {
                        reads.push(Read { part: i, group, key, offset, limit });
                    }
                }
                // Loading: the fetch waits for it, as Kafka's waits in its purgatory.
                Ok(None) => {}
                // The load failed: Kafka answers the partition with the persister's error, `COORDINATOR_NOT_AVAILABLE`,
                // after the persister's own retries (`lotse-client` retried too); the next fetch loads again.
                Err(ErrorCode::COORDINATOR_NOT_AVAILABLE) => {
                    part.error = Some(code::COORDINATOR_NOT_AVAILABLE);
                    any_error = true;
                }
                // The coordinator knows no such share group with members, so nothing was claimed. Kafka's code for a
                // share partition whose state was never initialised; its consumer fetches again, and by then the
                // group may be there. (It gives up on `GROUP_ID_NOT_FOUND` in a partition.)
                Err(ErrorCode::GROUP_NOT_FOUND) => {
                    part.error = Some(code::UNKNOWN_SERVER_ERROR);
                    any_error = true;
                }
                Err(ErrorCode::NOT_LEADER) => {
                    part.error = Some(code::NOT_LEADER_OR_FOLLOWER);
                    part.leader = g.and_then(|g| match groups.get(&g) {
                        Some(r) => r.raft_ref().leader().map(|l| (l, r.raft_ref().term())),
                        None => self.leaders.leader(g, view.now),
                    });
                    any_error = true;
                }
                Err(_) => {
                    part.error = Some(code::UNKNOWN_TOPIC_OR_PARTITION);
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
        let mut read: Vec<(Read, Bytes)> = Vec::new();
        for (n, r) in reads.into_iter().enumerate() {
            if budget == 0 {
                break;
            }
            let replica = groups.get(&r.group).expect("read only from a replica here");
            let mine = if n == 0 { share + over } else { share };
            let data = replica.log().read(r.offset, mine.min(budget)).await?;
            let mut records = committed_prefix(data, r.limit)?;
            if total > 0 {
                records = whole_batches_within(records, budget)?;
            }
            budget = budget.saturating_sub(records.len());
            total += records.len();
            full |= ranges(&records)?.last().is_none_or(|b| b.last + 1 < i64::try_from(r.limit).unwrap_or(i64::MAX));
            if !records.is_empty() {
                read.push((r, records));
            }
        }
        // Nothing is acquired while the fetch waits, so what it has not handed out stays available to others.
        let enough = total >= p.min_bytes.max(1) || (full && total > 0);
        if !enough && !any_error && !final_try && !p.no_wait {
            return Ok(Some(p));
        }

        let now_ms = crate::throttle::millis(view.now);
        let mut remaining = p.max_records;
        let mut handed = 0usize;
        // The ranges are named in the answer too: what the records leave of its room.
        let mut max_ranges = (fits.saturating_sub(total) / ACQUIRED_RANGE_LEN).max(MIN_ACQUIRED_RANGES);
        for (r, records) in read {
            if remaining <= 0 || max_ranges == 0 {
                break;
            }
            let Ok(Some(share)) = self.shares.partition_in(&r.key, Some(r.group), view, groups) else { continue };
            let max_records = u32::try_from(remaining).unwrap_or(u32::MAX);
            let ask = Ask { max_records, batch_size: p.batch_size, max_ranges, mode: p.mode };
            let acquired = share.acquire_in_batches(now_ms, &p.key.2, &ranges(&records)?, ask);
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
        if handed == 0 && !any_error && !final_try && !p.no_wait {
            return Ok(Some(p));
        }
        if handed > 0 {
            let charges = vec![(p.key.0.clone(), handed as u64)];
            let throttle_ms =
                self.throttles.charge(now_ms, view.node.limits, &p.principal, &charges, crate::throttle::Dir::Out);
            p.outbox.pause(crate::throttle::Dir::Out, view.now, throttle_ms);
            p.throttle_ms = throttle_ms;
        }
        self.answer_share_fetch(p, view, groups);
        Ok(None)
    }

    /// Writes Kafka's answer to `p`.
    fn answer_share_fetch<R: Runtime, S: StateMachine>(
        &mut self,
        p: PendingShareFetch,
        view: &ClusterView<'_>,
        groups: &Groups<R, S>,
    ) {
        let id = p.header.correlation_id as u32;
        let lock_ms = super::share::share_config_of(view, groups, &p.key.0, &p.key.1).lock_duration_ms;
        let mut leaders: BTreeSet<NodeId> = BTreeSet::new();
        // The partitions in the answer, each with what the session judges it by.
        let mut answered: Vec<(Tp, PartitionData)> = Vec::new();
        for part in p.parts.into_iter().filter(|part| !p.fetch_nothing || part.error.is_some()) {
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
                && let Some((node, term)) = part.leader.filter(|(n, _)| *n != 0)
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
                    p.outbox.kafka_fulfil(id, refusal(&p.header, code, None));
                    return;
                }
            }
        }
        // The acknowledgements' outcomes, on their partitions, or as partitions of their own.
        let mut acks = p.acks;
        for (tp, o) in &mut answered {
            if let Some((code, message)) = acks.remove(tp) {
                (o.acknowledge_error_code, o.acknowledge_error_message) = (code, message);
            }
        }
        answered.extend(acks.into_iter().map(|(tp, (code, message))| {
            let o = PartitionData {
                partition_index: tp.1,
                acknowledge_error_code: code,
                acknowledge_error_message: message,
                records: Some(Bytes::new()),
                ..Default::default()
            };
            (tp, o)
        }));
        let mut responses: Vec<ShareFetchableTopicResponse> = Vec::new();
        let mut place: BTreeMap<[u8; 16], usize> = BTreeMap::new();
        for ((topic_id, _), o) in answered {
            let at = *place.entry(topic_id).or_insert_with(|| {
                responses.push(ShareFetchableTopicResponse { topic_id, ..Default::default() });
                responses.len() - 1
            });
            responses[at].partitions.push(o);
        }
        let node_endpoints = if leaders.is_empty() {
            Vec::new()
        } else {
            let host = crate::access::acl_host(&p.outbox.peer);
            let brokers = lotse_proto::MetadataRequest { names: vec![String::new()] };
            let known = crate::client::metadata(&brokers, view, groups, (&p.principal, host));
            let named: Vec<lotse_proto::Broker> =
                known.brokers.into_iter().filter(|b| leaders.contains(&NodeId::from(b.node_id))).collect();
            advertised(&p.listener, &named)
                .into_iter()
                .map(|(node_id, host, port, rack)| NodeEndpoint { node_id, host, port, rack, ..Default::default() })
                .collect()
        };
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
