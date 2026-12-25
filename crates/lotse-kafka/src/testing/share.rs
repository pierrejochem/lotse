//! A member of a Kafka share group (KIP-932), as Kafka's share consumer runs it: one `ShareGroupHeartbeat` after
//! another to the coordinator, the first (epoch 0) naming its topics, later ones its epoch; one share session with each
//! broker that leads a partition assigned to it, on a connection of its own, opened by a `ShareFetch` with epoch 0
//! that names the partitions and continued with the next epoch by every `ShareFetch` and `ShareAcknowledge`, naming only
//! the partitions to add and to forget. It chooses its member id itself. Records are acknowledged to the broker they
//! came from, whoever leads the partition by then, since only that broker holds their locks.
//!
//! Each call is one request, so a test sees every code and decides itself when to fetch, what to acknowledge and what
//! to leave. A request whose answer does not come costs the connection, and with it the session and what it held, as
//! it does Kafka's consumer; so does a refusal of the whole request. A partition a broker no longer leads is looked
//! up again.

use std::collections::{BTreeMap, BTreeSet};
use std::io;
use std::time::Duration;

use lotse_rt::{Conn, Instant, Net, Runtime};

use super::{ClassicMember, Client, Config, KafkaError, KafkaRecord, code, decode_answer, encode_request, within};
use crate::messages::describe_share_group_offsets_request::DescribeShareGroupOffsetsRequestGroup;
use crate::messages::incremental_alter_configs_request::{AlterConfigsResource, AlterableConfig};
use crate::messages::share_acknowledge_request::{
    AcknowledgePartition, AcknowledgeTopic, AcknowledgementBatch as AckedBatch,
};
use crate::messages::share_fetch_request::{AcknowledgementBatch, FetchPartition, FetchTopic, ForgottenTopic};
use crate::messages::{
    DescribeShareGroupOffsetsRequest, DescribeShareGroupOffsetsResponse, IncrementalAlterConfigsRequest,
    IncrementalAlterConfigsResponse, ShareAcknowledgeRequest, ShareAcknowledgeResponse, ShareFetchRequest,
    ShareFetchResponse, ShareGroupHeartbeatRequest, ShareGroupHeartbeatResponse,
};
use crate::wire::{Decode, Encode};

/// Kafka's error numbers a share group member acts on.
pub mod share_code {
    /// The broker asked is not the group's coordinator.
    pub const NOT_COORDINATOR: i16 = 16;
    /// The coordinator is not known or did not take a write in time.
    pub const COORDINATOR_NOT_AVAILABLE: i16 = 15;
    /// The group does not know the member id: join again.
    pub const UNKNOWN_MEMBER_ID: i16 = 25;
    /// The member's epoch is not the group's: join again.
    pub const FENCED_MEMBER_EPOCH: i16 = 110;
    /// An offset acknowledged is not held by the member.
    pub const INVALID_RECORD_STATE: i16 = 121;
    /// The broker has no such share session.
    pub const SHARE_SESSION_NOT_FOUND: i16 = 122;
    /// The share session expects another epoch.
    pub const INVALID_SHARE_SESSION_EPOCH: i16 = 123;
}

/// Kafka's acknowledge types.
pub mod ack {
    /// The offset holds no record.
    pub const GAP: i8 = 0;
    /// Processed: never delivered again.
    pub const ACCEPT: i8 = 1;
    /// To be delivered again.
    pub const RELEASE: i8 = 2;
    /// Not to be delivered again, not processed.
    pub const REJECT: i8 = 3;
    /// Still being processed: the lock starts over.
    pub const RENEW: i8 = 4;
}

/// Offsets `first..=last` of a partition acknowledged with one type for all or one for each.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ShareAck {
    /// The topic.
    pub topic: String,
    /// The partition.
    pub partition: i32,
    /// The first offset.
    pub first: i64,
    /// The last offset.
    pub last: i64,
    /// One of [`ack`] for all offsets, or one for each.
    pub types: Vec<i8>,
}

/// What a share fetch or an acknowledgement got for one partition.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SharePart {
    /// The topic.
    pub topic: String,
    /// The partition.
    pub partition: i32,
    /// The fetch's code; 0 in the answer to an acknowledgement alone.
    pub error_code: i16,
    /// The code of the acknowledgements the request carried for the partition, `None` if it carried none.
    pub acknowledged: Option<i16>,
    /// The ranges acquired: first offset, last offset and delivery count.
    pub acquired: Vec<(i64, i64, i16)>,
    /// The records acquired; the answer's log batches may hold others, which are left out.
    pub records: Vec<KafkaRecord>,
}

/// The answer to a [`ShareConsumer::fetch`] or [`ShareConsumer::acknowledge`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ShareAnswer {
    /// The broker that answered, `host:port`.
    pub broker: String,
    /// The share session the request ran in, by a number no other session of this consumer has.
    pub session: u64,
    /// When the request was sent.
    pub sent: Instant,
    /// The code of the whole request.
    pub error_code: i16,
    /// The partitions the answer names.
    pub parts: Vec<SharePart>,
}

/// How a [`ShareConsumer`] fetches.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ShareFetching {
    /// How long the broker waits for `min_bytes`; less than [`Config::request_timeout`].
    pub max_wait: Duration,
    /// The bytes it waits for.
    pub min_bytes: i32,
    /// The most bytes an answer holds.
    pub max_bytes: i32,
    /// The most records a fetch acquires.
    pub max_records: i32,
    /// The size of the pieces they are acquired in.
    pub batch_size: i32,
    /// Exactly `max_records` rather than whole batches (`ShareAcquireMode` 1).
    pub record_limit: bool,
}

type Tp = ([u8; 16], i32);

/// A share session with one broker.
struct Session<R: Runtime> {
    serial: u64,
    conn: <R as Net>::Conn,
    /// The epoch the next request names.
    epoch: i32,
    /// The partitions it holds.
    partitions: BTreeSet<Tp>,
}

/// A member of a share group; see the module documentation.
pub struct ShareConsumer<R: Runtime> {
    rt: R,
    /// Finds the coordinator and holds the connection to it.
    link: ClassicMember<R>,
    /// Finds the partitions' leaders and opens connections.
    client: Client<R>,
    group: String,
    topics: Vec<String>,
    /// Its member id, chosen by itself.
    pub member_id: String,
    /// Its epoch: 0 before it joined and after it was fenced.
    pub member_epoch: i32,
    /// How it fetches.
    pub fetching: ShareFetching,
    assignment: BTreeSet<Tp>,
    names: BTreeMap<[u8; 16], String>,
    sessions: BTreeMap<String, Session<R>>,
    next_session: u64,
    asked: Option<(Instant, BTreeSet<Tp>)>,
    correlation_id: i32,
}

impl<R: Runtime> std::fmt::Debug for ShareConsumer<R> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ShareConsumer")
            .field("group", &self.group)
            .field("member_id", &self.member_id)
            .field("member_epoch", &self.member_epoch)
            .field("assignment", &self.assignment)
            .field("sessions", &self.sessions.iter().map(|(b, s)| (b, s.epoch)).collect::<Vec<_>>())
            .finish_non_exhaustive()
    }
}

impl<R: Runtime> ShareConsumer<R> {
    /// A member of `group` subscribing to `topics`, with a member id of 32 hexadecimal digits it draws. It connects
    /// lazily.
    pub fn new(rt: R, config: Config, group: &str, topics: &[&str]) -> ShareConsumer<R> {
        ShareConsumer {
            link: ClassicMember::new(rt.clone(), config.clone(), group, topics),
            client: Client::connect(rt.clone(), config),
            group: group.into(),
            topics: topics.iter().map(|t| t.to_string()).collect(),
            member_id: format!("{:016x}{:016x}", rt.next_u64(), rt.next_u64()),
            member_epoch: 0,
            fetching: ShareFetching {
                max_wait: Duration::from_millis(200),
                min_bytes: 1,
                max_bytes: 1 << 20,
                max_records: 500,
                batch_size: 500,
                record_limit: false,
            },
            assignment: BTreeSet::new(),
            names: BTreeMap::new(),
            sessions: BTreeMap::new(),
            next_session: 0,
            asked: None,
            correlation_id: 0,
            rt,
        }
    }

    /// Sets `configs` of its group with `IncrementalAlterConfigs`, as an admin does, and beside them
    /// `share.isolation.level` when [`Config::share_isolation`] names one: a share consumer has no isolation level of
    /// its own in Kafka, its group has. Asked of the brokers in turn until one answers; the code it answers.
    pub async fn configure(&mut self, configs: &[(&str, &str)]) -> Result<i16, KafkaError> {
        let isolation = self.client.config.share_isolation.clone();
        let all = configs.iter().copied().chain(isolation.as_deref().map(|i| ("share.isolation.level", i)));
        let req = IncrementalAlterConfigsRequest {
            resources: vec![AlterConfigsResource {
                resource_type: 32,
                resource_name: self.group.clone(),
                configs: all
                    .map(|(name, value)| AlterableConfig {
                        name: name.into(),
                        config_operation: 0,
                        value: Some(value.into()),
                        ..Default::default()
                    })
                    .collect(),
                ..Default::default()
            }],
            ..Default::default()
        };
        let r: IncrementalAlterConfigsResponse =
            self.client.admin(IncrementalAlterConfigsRequest::API_KEY, 1, true, &req).await?;
        r.responses
            .first()
            .map(|r| r.error_code)
            .ok_or_else(|| KafkaError::Wire("an alter answer without its group".into()))
    }

    /// Its partitions, from the last heartbeat answer that named an assignment.
    pub fn assignment(&self) -> Vec<(String, i32)> {
        self.assignment.iter().filter_map(|(id, p)| Some((self.names.get(id)?.clone(), *p))).collect()
    }

    /// The number of its share session with `broker`, if it has one.
    pub fn session(&self, broker: &str) -> Option<u64> {
        self.sessions.get(broker).map(|s| s.serial)
    }

    /// When it last sent a `ShareFetch`, and the partitions of its session then, which are what the broker may have
    /// handed out records of if the answer did not come.
    pub fn asked(&self) -> Option<(Instant, Vec<(String, i32)>)> {
        let (sent, partitions) = self.asked.as_ref()?;
        let named = partitions.iter().filter_map(|(id, p)| Some((self.names.get(id)?.clone(), *p)));
        Some((*sent, named.collect()))
    }

    /// The brokers it has share sessions with.
    pub fn brokers(&self) -> Vec<String> {
        self.sessions.keys().cloned().collect()
    }

    /// One `ShareGroupHeartbeat`: its topics at epoch 0, else its epoch alone. A success takes the epoch and, if the
    /// answer names one, the assignment; a fenced epoch or an unknown member id drops the assignment and makes the next
    /// heartbeat join again. The share sessions stay, as Kafka's consumer keeps them.
    pub async fn heartbeat(&mut self) -> Result<ShareGroupHeartbeatResponse, KafkaError> {
        let joining = self.member_epoch == 0;
        let r = self.beat(self.member_epoch, joining.then(|| self.topics.clone())).await?;
        match r.error_code {
            0 => {
                self.member_epoch = r.member_epoch;
                if let Some(a) = &r.assignment {
                    let of = |t: &crate::messages::share_group_heartbeat_response::TopicPartitions| {
                        let id = t.topic_id;
                        t.partitions.clone().into_iter().map(move |p| (id, p))
                    };
                    self.assignment = a.topic_partitions.iter().flat_map(of).collect();
                }
                if self.assignment.iter().any(|(id, _)| !self.names.contains_key(id)) {
                    let ids = self.link.topic_ids(self.topics.iter().map(String::as_str)).await?;
                    self.names.extend(ids.into_iter().map(|(name, id)| (id, name)));
                }
            }
            share_code::FENCED_MEMBER_EPOCH | share_code::UNKNOWN_MEMBER_ID => {
                self.member_epoch = 0;
                self.assignment.clear();
            }
            _ => {}
        }
        Ok(r)
    }

    /// Leaves the group (epoch −1). Its share sessions stay open: Kafka's consumer closes them first.
    pub async fn leave(&mut self) -> Result<ShareGroupHeartbeatResponse, KafkaError> {
        let r = self.beat(-1, None).await?;
        if r.error_code == 0 {
            self.member_epoch = 0;
            self.assignment.clear();
        }
        Ok(r)
    }

    async fn beat(
        &mut self,
        member_epoch: i32,
        subscribed_topic_names: Option<Vec<String>>,
    ) -> Result<ShareGroupHeartbeatResponse, KafkaError> {
        let req = ShareGroupHeartbeatRequest {
            group_id: self.group.clone(),
            member_id: self.member_id.clone(),
            member_epoch,
            subscribed_topic_names,
            ..Default::default()
        };
        let wait = self.link.config.request_timeout;
        let r: ShareGroupHeartbeatResponse = self
            .link
            .ask(ShareGroupHeartbeatRequest::API_KEY, 1, ShareGroupHeartbeatRequest::FLEXIBLE_FROM, &req, wait)
            .await?;
        if matches!(r.error_code, share_code::NOT_COORDINATOR | share_code::COORDINATOR_NOT_AVAILABLE) {
            self.link.forget_coordinator();
        }
        Ok(r)
    }

    /// `DescribeShareGroupOffsets` (version 1) of every partition its group has a state of, asked of the coordinator:
    /// topic, partition, start offset and lag, or the first code that is not 0.
    pub async fn offsets(&mut self) -> Result<Vec<(String, i32, i64, i64)>, KafkaError> {
        let req = DescribeShareGroupOffsetsRequest {
            groups: vec![DescribeShareGroupOffsetsRequestGroup {
                group_id: self.group.clone(),
                topics: None,
                ..Default::default()
            }],
            ..Default::default()
        };
        let wait = self.link.config.request_timeout;
        let key = DescribeShareGroupOffsetsRequest::API_KEY;
        let r: DescribeShareGroupOffsetsResponse =
            self.link.ask(key, 1, DescribeShareGroupOffsetsRequest::FLEXIBLE_FROM, &req, wait).await?;
        let mut out = Vec::new();
        for g in r.groups {
            let codes = g.topics.iter().flat_map(|t| t.partitions.iter().map(|p| p.error_code));
            if let Some(code) = std::iter::once(g.error_code).chain(codes).find(|c| *c != 0) {
                self.link.forget_coordinator();
                return Err(KafkaError::Refused { code, maybe_written: false });
            }
            for t in g.topics {
                out.extend(
                    t.partitions.iter().map(|p| (t.topic_name.clone(), p.partition_index, p.start_offset, p.lag)),
                );
            }
        }
        Ok(out)
    }

    /// Its partitions by the broker that leads them, as `Metadata` says; one without a known leader is left out.
    async fn led(&mut self) -> BTreeMap<String, BTreeSet<Tp>> {
        let mut led: BTreeMap<String, BTreeSet<Tp>> = BTreeMap::new();
        for (id, p) in self.assignment.clone() {
            let Some(name) = self.names.get(&id).cloned() else { continue };
            self.client.know(&name);
            if let Some(addr) = self.client.leader(&name, p).await {
                led.entry(addr).or_default().insert((id, p));
            }
        }
        led
    }

    /// The brokers to fetch from now: those that lead a partition assigned to it.
    pub async fn leaders(&mut self) -> Vec<String> {
        self.led().await.into_keys().collect()
    }

    /// One `ShareFetch` (version 2) from `broker` of the partitions assigned to it that the broker leads, carrying
    /// `acks`: it opens a session if there is none, and else continues it, forgetting the partitions the broker no
    /// longer leads or that are no longer assigned. Acknowledgements need the session their records came in.
    pub async fn fetch(&mut self, broker: &str, acks: &[ShareAck]) -> Result<ShareAnswer, KafkaError> {
        let want = self.led().await.remove(broker).unwrap_or_default();
        if !self.sessions.contains_key(broker) {
            self.open_session(broker, acks).await?;
        }
        let session = &self.sessions[broker];
        let mut parts: BTreeMap<Tp, FetchPartition> = want
            .difference(&session.partitions)
            .map(|&(id, p)| ((id, p), FetchPartition { partition_index: p, ..Default::default() }))
            .collect();
        for a in acks {
            let tp = self.tp(a)?;
            let part =
                parts.entry(tp).or_insert_with(|| FetchPartition { partition_index: tp.1, ..Default::default() });
            part.acknowledgement_batches.push(AcknowledgementBatch {
                first_offset: a.first,
                last_offset: a.last,
                acknowledge_types: a.types.clone(),
                ..Default::default()
            });
        }
        let mut topics: BTreeMap<[u8; 16], Vec<FetchPartition>> = BTreeMap::new();
        for ((id, _), p) in parts {
            topics.entry(id).or_default().push(p);
        }
        let mut forgotten: BTreeMap<[u8; 16], Vec<i32>> = BTreeMap::new();
        for (id, p) in session.partitions.difference(&want) {
            forgotten.entry(*id).or_default().push(*p);
        }
        let f = self.fetching;
        let req = ShareFetchRequest {
            group_id: Some(self.group.clone()),
            member_id: Some(self.member_id.clone()),
            share_session_epoch: session.epoch,
            max_wait_ms: f.max_wait.as_millis() as i32,
            min_bytes: f.min_bytes,
            max_bytes: f.max_bytes,
            max_records: f.max_records,
            batch_size: f.batch_size,
            share_acquire_mode: i8::from(f.record_limit),
            topics: topics
                .into_iter()
                .map(|(topic_id, partitions)| FetchTopic { topic_id, partitions, ..Default::default() })
                .collect(),
            forgotten_topics_data: forgotten
                .into_iter()
                .map(|(topic_id, partitions)| ForgottenTopic { topic_id, partitions, ..Default::default() })
                .collect(),
            ..Default::default()
        };
        let (sent, serial) = (self.rt.now(), session.serial);
        self.asked = Some((sent, want.clone()));
        let r: ShareFetchResponse = self.exchange(broker, ShareFetchRequest::API_KEY, 2, &req).await?;
        self.answered(broker, r.error_code);
        if let Some(s) = self.sessions.get_mut(broker) {
            s.partitions = want;
        }
        let acked: BTreeSet<Tp> = acks.iter().filter_map(|a| self.tp(a).ok()).collect();
        let mut out = Vec::new();
        for t in r.responses {
            for p in t.partitions {
                let topic = self.names.get(&t.topic_id).cloned().unwrap_or_default();
                let acquired: Vec<(i64, i64, i16)> =
                    p.acquired_records.iter().map(|a| (a.first_offset, a.last_offset, a.delivery_count)).collect();
                let mut records = super::records_of(p.records.as_deref().unwrap_or_default())?;
                records.retain(|r| acquired.iter().any(|(first, last, _)| (*first..=*last).contains(&r.offset)));
                self.follow(&topic, p.partition_index, p.error_code);
                out.push(SharePart {
                    acknowledged: acked.contains(&(t.topic_id, p.partition_index)).then_some(p.acknowledge_error_code),
                    topic,
                    partition: p.partition_index,
                    error_code: p.error_code,
                    acquired,
                    records,
                });
            }
        }
        Ok(ShareAnswer { broker: broker.into(), session: serial, sent, error_code: r.error_code, parts: out })
    }

    /// One `ShareAcknowledge` (version 2) of `acks` to `broker`, in the session their records came in.
    pub async fn acknowledge(&mut self, broker: &str, acks: &[ShareAck]) -> Result<ShareAnswer, KafkaError> {
        let Some(session) = self.sessions.get(broker) else { return Err(no_session()) };
        let epoch = session.epoch;
        self.acknowledge_at(broker, epoch, acks).await
    }

    /// Closes the session with `broker` (a `ShareAcknowledge` with epoch −1) acknowledging `acks`: what it still holds
    /// there is released.
    pub async fn close(&mut self, broker: &str, acks: &[ShareAck]) -> Result<ShareAnswer, KafkaError> {
        let r = self.acknowledge_at(broker, -1, acks).await;
        self.sessions.remove(broker);
        r
    }

    /// Drops the connection to `broker` without a word, as a consumer that died does: the broker ends the session.
    pub fn abandon(&mut self, broker: &str) {
        self.sessions.remove(broker);
    }

    async fn acknowledge_at(&mut self, broker: &str, epoch: i32, acks: &[ShareAck]) -> Result<ShareAnswer, KafkaError> {
        let Some(serial) = self.session(broker) else { return Err(no_session()) };
        let mut topics: BTreeMap<[u8; 16], BTreeMap<i32, Vec<AckedBatch>>> = BTreeMap::new();
        for a in acks {
            let (id, p) = self.tp(a)?;
            topics.entry(id).or_default().entry(p).or_default().push(AckedBatch {
                first_offset: a.first,
                last_offset: a.last,
                acknowledge_types: a.types.clone(),
                ..Default::default()
            });
        }
        let req = ShareAcknowledgeRequest {
            group_id: Some(self.group.clone()),
            member_id: Some(self.member_id.clone()),
            share_session_epoch: epoch,
            is_renew_ack: acks.iter().any(|a| a.types.contains(&ack::RENEW)),
            topics: topics
                .into_iter()
                .map(|(topic_id, ps)| AcknowledgeTopic {
                    topic_id,
                    partitions: ps
                        .into_iter()
                        .map(|(partition_index, acknowledgement_batches)| AcknowledgePartition {
                            partition_index,
                            acknowledgement_batches,
                            ..Default::default()
                        })
                        .collect(),
                    ..Default::default()
                })
                .collect(),
            ..Default::default()
        };
        let sent = self.rt.now();
        let r: ShareAcknowledgeResponse = self.exchange(broker, ShareAcknowledgeRequest::API_KEY, 2, &req).await?;
        self.answered(broker, r.error_code);
        let mut out = Vec::new();
        for t in r.responses {
            for p in t.partitions {
                let topic = self.names.get(&t.topic_id).cloned().unwrap_or_default();
                self.follow(&topic, p.partition_index, p.error_code);
                out.push(SharePart {
                    topic,
                    partition: p.partition_index,
                    error_code: 0,
                    acknowledged: Some(p.error_code),
                    acquired: Vec::new(),
                    records: Vec::new(),
                });
            }
        }
        Ok(ShareAnswer { broker: broker.into(), session: serial, sent, error_code: r.error_code, parts: out })
    }

    fn tp(&self, a: &ShareAck) -> Result<Tp, KafkaError> {
        let id = self.names.iter().find(|(_, n)| **n == a.topic).map(|(id, _)| *id);
        Ok((id.ok_or_else(|| KafkaError::Wire(format!("no topic id for {}", a.topic)))?, a.partition))
    }

    async fn open_session(&mut self, broker: &str, acks: &[ShareAck]) -> Result<(), KafkaError> {
        if !acks.is_empty() {
            return Err(no_session());
        }
        let Some(conn) = self.client.open(broker).await else {
            // Whoever leads its partitions is asked for again.
            self.client.leaders.clear();
            return Err(KafkaError::GaveUp { last: None, maybe_written: false });
        };
        self.next_session += 1;
        let session = Session { serial: self.next_session, conn, epoch: 0, partitions: BTreeSet::new() };
        self.sessions.insert(broker.into(), session);
        Ok(())
    }

    /// The session goes on with its next epoch, or is over when the whole request was refused.
    fn answered(&mut self, broker: &str, error_code: i16) {
        if error_code != code::NONE {
            self.sessions.remove(broker);
        } else if let Some(s) = self.sessions.get_mut(broker) {
            s.epoch = if s.epoch == i32::MAX { 1 } else { s.epoch + 1 };
        }
    }

    /// A partition that is not led where it was looked for is looked up again.
    fn follow(&mut self, topic: &str, partition: i32, error_code: i16) {
        if matches!(
            error_code,
            code::NOT_LEADER_OR_FOLLOWER | code::LEADER_NOT_AVAILABLE | code::UNKNOWN_TOPIC_OR_PARTITION
        ) {
            self.client.leaders.remove(&(topic.to_string(), partition));
        }
    }

    /// Sends one request on the session's connection and waits for its answer. Without one the session is over.
    async fn exchange<Q: Encode, A: Decode>(
        &mut self,
        broker: &str,
        api_key: i16,
        version: i16,
        body: &Q,
    ) -> Result<A, KafkaError> {
        self.correlation_id = self.correlation_id.wrapping_add(1).max(4);
        let id = self.correlation_id;
        let conn = &self.sessions[broker].conn;
        let frame = encode_request(api_key, version, id, true, body);
        let exchange = async {
            conn.send(frame).await?;
            match conn.recv().await? {
                Some(f) => Ok(f),
                None => Err(io::Error::new(io::ErrorKind::ConnectionAborted, "closed")),
            }
        };
        let answer = within(&self.rt, self.client.config.request_timeout, exchange).await;
        if let Some(Ok(frame)) = answer {
            return decode_answer::<A>(frame, id, version, true);
        }
        self.sessions.remove(broker);
        self.client.leaders.clear();
        Err(KafkaError::GaveUp { last: None, maybe_written: true })
    }
}

/// Refused as the broker would: records whose session is over are no longer held.
fn no_session() -> KafkaError {
    KafkaError::Refused { code: share_code::SHARE_SESSION_NOT_FOUND, maybe_written: false }
}
