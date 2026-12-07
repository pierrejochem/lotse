//! A member of a classic consumer group, as Kafka's consumer runs the protocol: it finds the coordinator with
//! `FindCoordinator`, joins with `JoinGroup` (sending the join again with the member id a `MEMBER_ID_REQUIRED`
//! answer names), syncs with `SyncGroup` (as the generation's leader with a `range` assignment it computes from
//! the members' subscriptions and the topics' partition counts), heartbeats and leaves. Each call is one request
//! on one connection to the coordinator and returns the decoded answer, so a test sees every code; the member
//! keeps what the answers tell it (member id, generation, assignment) for its next call, and forgets the
//! coordinator when an answer says it is no longer that. It commits offsets with `OffsetCommit` as its member id and
//! generation (a member that never joined commits as Kafka's simple consumers do, with no member id and generation
//! −1) and reads them with `OffsetFetch`, from version 10 naming topics by id. As an admin of its group it sends
//! `DeleteGroups` and `OffsetDelete` to the coordinator.

use std::collections::BTreeMap;
use std::io;
use std::time::Duration;

use bytes::{Buf, BufMut, Bytes, BytesMut};
use lotse_rt::{Conn, Link, Net, Runtime};

use super::{Config, KafkaError, decode_answer, encode_request, sign_in, within};
use crate::messages::join_group_request::JoinGroupRequestProtocol;
use crate::messages::join_group_response::JoinGroupResponseMember;
use crate::messages::leave_group_request::MemberIdentity;
use crate::messages::metadata_request::MetadataRequestTopic;
use crate::messages::offset_commit_request::{OffsetCommitRequestPartition, OffsetCommitRequestTopic};
use crate::messages::offset_delete_request::{OffsetDeleteRequestPartition, OffsetDeleteRequestTopic};
use crate::messages::offset_fetch_request::{
    OffsetFetchRequestGroup, OffsetFetchRequestTopic, OffsetFetchRequestTopics,
};
use crate::messages::sync_group_request::SyncGroupRequestAssignment;
use crate::messages::{
    DeleteGroupsRequest, DeleteGroupsResponse, FindCoordinatorRequest, FindCoordinatorResponse, HeartbeatRequest,
    HeartbeatResponse, JoinGroupRequest, JoinGroupResponse, LeaveGroupRequest, LeaveGroupResponse, MetadataRequest,
    MetadataResponse, OffsetCommitRequest, OffsetCommitResponse, OffsetDeleteRequest, OffsetDeleteResponse,
    OffsetFetchRequest, OffsetFetchResponse, SyncGroupRequest, SyncGroupResponse,
};
use crate::wire::{Decode, Encode};

/// Kafka's error numbers a classic member acts on.
pub mod classic_code {
    /// The coordinator is loading the group: ask again.
    pub const COORDINATOR_LOAD_IN_PROGRESS: i16 = 14;
    /// No coordinator is known: ask again.
    pub const COORDINATOR_NOT_AVAILABLE: i16 = 15;
    /// The broker asked is not the group's coordinator.
    pub const NOT_COORDINATOR: i16 = 16;
    /// The generation is not the group's.
    pub const ILLEGAL_GENERATION: i16 = 22;
    /// The member's protocols do not fit the group.
    pub const INCONSISTENT_GROUP_PROTOCOL: i16 = 23;
    /// The group does not know the member id.
    pub const UNKNOWN_MEMBER_ID: i16 = 25;
    /// A rebalance is under way: join again.
    pub const REBALANCE_IN_PROGRESS: i16 = 27;
    /// The principal may not use the group.
    pub const GROUP_AUTHORIZATION_FAILED: i16 = 30;
    /// The join names no member id: join again with the one the answer names.
    pub const MEMBER_ID_REQUIRED: i16 = 79;
}

/// Partitions by topic, as an `OffsetFetch` names them: `(topic, partition indexes)`.
pub type Partitions<'a> = &'a [(&'a str, &'a [i32])];

/// The protocol a member names: Kafka's `range` assignor.
pub const RANGE: &str = "range";

/// The versions a [`ClassicMember`] speaks.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ClassicVersions {
    /// `JoinGroup`: 0 to 9.
    pub join: i16,
    /// `SyncGroup`: 0 to 5.
    pub sync: i16,
    /// `Heartbeat`: 0 to 4.
    pub heartbeat: i16,
    /// `LeaveGroup`: 0 to 5.
    pub leave: i16,
    /// `OffsetCommit`: 2 to 10.
    pub commit: i16,
    /// `OffsetFetch`: 1 to 10.
    pub fetch: i16,
}

impl ClassicVersions {
    /// The newest versions Kafka 4.4.0 defines as stable.
    pub const NEWEST: ClassicVersions =
        ClassicVersions { join: 9, sync: 5, heartbeat: 4, leave: 5, commit: 10, fetch: 10 };
    /// The oldest.
    pub const OLDEST: ClassicVersions =
        ClassicVersions { join: 0, sync: 0, heartbeat: 0, leave: 0, commit: 2, fetch: 1 };
}

/// A member of a classic consumer group; see the module documentation.
pub struct ClassicMember<R: Runtime> {
    rt: R,
    pub(super) config: Config,
    group: String,
    topics: Vec<String>,
    /// The versions it speaks.
    pub versions: ClassicVersions,
    /// Its static instance id (KIP-345), if any.
    pub instance_id: Option<String>,
    /// The session timeout it joins with, in milliseconds.
    pub session_timeout_ms: i32,
    /// The rebalance timeout it joins with, in milliseconds.
    pub rebalance_timeout_ms: i32,
    /// The member id the coordinator gave it; empty before.
    pub member_id: String,
    /// The generation of its last successful join; −1 before.
    pub generation: i32,
    /// The members of the last generation it leads, with their metadata; empty when it does not lead.
    members: Vec<JoinGroupResponseMember>,
    /// Its partitions by topic, from its last successful sync.
    assignment: BTreeMap<String, Vec<i32>>,
    /// The topic ids it has learnt, by name.
    ids: BTreeMap<String, [u8; 16]>,
    /// The coordinator's `host:port` and the connection to it, once found.
    conn: Option<(String, <R as Net>::Conn)>,
    correlation_id: i32,
    turn: usize,
}

impl<R: Runtime> std::fmt::Debug for ClassicMember<R> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ClassicMember")
            .field("group", &self.group)
            .field("member_id", &self.member_id)
            .field("generation", &self.generation)
            .field("assignment", &self.assignment)
            .finish_non_exhaustive()
    }
}

impl<R: Runtime> ClassicMember<R> {
    /// A member of `group` subscribing to `topics`, with a session and a rebalance timeout of 10 s and the newest
    /// versions. It connects lazily.
    pub fn new(rt: R, config: Config, group: &str, topics: &[&str]) -> ClassicMember<R> {
        let turn = rt.below(config.bootstrap.len().max(1) as u64) as usize;
        ClassicMember {
            rt,
            config,
            group: group.into(),
            topics: topics.iter().map(|t| t.to_string()).collect(),
            versions: ClassicVersions::NEWEST,
            instance_id: None,
            session_timeout_ms: 10_000,
            rebalance_timeout_ms: 10_000,
            member_id: String::new(),
            generation: -1,
            members: Vec::new(),
            assignment: BTreeMap::new(),
            ids: BTreeMap::new(),
            conn: None,
            correlation_id: 0,
            turn,
        }
    }

    /// Its partitions by topic, from its last successful sync.
    pub fn assignment(&self) -> &BTreeMap<String, Vec<i32>> {
        &self.assignment
    }

    /// Whether its last successful join made it the generation's leader.
    pub fn leads(&self) -> bool {
        !self.members.is_empty()
    }

    /// The coordinator it asks, `host:port`, if it knows one.
    pub fn coordinator(&self) -> Option<&str> {
        self.conn.as_ref().map(|(addr, _)| addr.as_str())
    }

    /// Forgets the coordinator: the next call asks for it again.
    pub fn forget_coordinator(&mut self) {
        self.conn = None;
    }

    /// `JoinGroup`, sent again once with the member id a `MEMBER_ID_REQUIRED` answer names. A success sets the
    /// member id and generation; `UNKNOWN_MEMBER_ID` clears the member id, as Kafka's consumer does.
    pub async fn join(&mut self) -> Result<JoinGroupResponse, KafkaError> {
        let mut r = self.join_once().await?;
        if r.error_code == classic_code::MEMBER_ID_REQUIRED {
            self.member_id = r.member_id.clone();
            r = self.join_once().await?;
        }
        match r.error_code {
            0 => {
                self.member_id = r.member_id.clone();
                self.generation = r.generation_id;
                self.members = if r.leader == r.member_id { r.members.clone() } else { Vec::new() };
            }
            classic_code::UNKNOWN_MEMBER_ID => {
                self.member_id.clear();
                self.generation = -1;
            }
            code => self.on_error(code),
        }
        Ok(r)
    }

    async fn join_once(&mut self) -> Result<JoinGroupResponse, KafkaError> {
        let v = self.versions.join;
        let req = JoinGroupRequest {
            group_id: self.group.clone(),
            session_timeout_ms: self.session_timeout_ms,
            rebalance_timeout_ms: self.rebalance_timeout_ms,
            member_id: self.member_id.clone(),
            group_instance_id: if v >= 5 { self.instance_id.clone() } else { None },
            protocol_type: "consumer".into(),
            protocols: vec![JoinGroupRequestProtocol {
                name: RANGE.into(),
                metadata: subscription(&self.topics),
                ..Default::default()
            }],
            reason: None,
            ..Default::default()
        };
        // A join waits for the rebalance: the initial delay and the rebalance timeout, and some room.
        let wait = Duration::from_millis(self.rebalance_timeout_ms as u64 + 5_000);
        self.ask(JoinGroupRequest::API_KEY, v, JoinGroupRequest::FLEXIBLE_FROM, &req, wait).await
    }

    /// `SyncGroup` of its generation: as the leader with a `range` assignment of the members' subscriptions. A
    /// success sets its assignment.
    pub async fn sync(&mut self) -> Result<SyncGroupResponse, KafkaError> {
        let v = self.versions.sync;
        let assignments = if self.members.is_empty() {
            Vec::new()
        } else {
            let subscribed: Vec<(String, Vec<String>)> = self
                .members
                .iter()
                .map(|m| Ok((m.member_id.clone(), read_subscription(&m.metadata)?)))
                .collect::<Result<_, KafkaError>>()?;
            let mut topics: Vec<String> = subscribed.iter().flat_map(|(_, t)| t.clone()).collect();
            topics.sort();
            topics.dedup();
            let counts = self.partition_counts(&topics).await?;
            range_assign(&subscribed, &counts)
                .into_iter()
                .map(|(member_id, a)| SyncGroupRequestAssignment {
                    member_id,
                    assignment: assignment_bytes(&a),
                    ..Default::default()
                })
                .collect()
        };
        let req = SyncGroupRequest {
            group_id: self.group.clone(),
            generation_id: self.generation,
            member_id: self.member_id.clone(),
            group_instance_id: if v >= 3 { self.instance_id.clone() } else { None },
            protocol_type: if v >= 5 { Some("consumer".into()) } else { None },
            protocol_name: if v >= 5 { Some(RANGE.into()) } else { None },
            assignments,
            ..Default::default()
        };
        let wait = Duration::from_millis(self.rebalance_timeout_ms as u64 + 5_000);
        let r: SyncGroupResponse =
            self.ask(SyncGroupRequest::API_KEY, v, SyncGroupRequest::FLEXIBLE_FROM, &req, wait).await?;
        match r.error_code {
            0 => self.assignment = read_assignment(&r.assignment)?,
            code => self.on_error(code),
        }
        Ok(r)
    }

    /// `Heartbeat` of its generation.
    pub async fn heartbeat(&mut self) -> Result<HeartbeatResponse, KafkaError> {
        let v = self.versions.heartbeat;
        let req = HeartbeatRequest {
            group_id: self.group.clone(),
            generation_id: self.generation,
            member_id: self.member_id.clone(),
            group_instance_id: if v >= 3 { self.instance_id.clone() } else { None },
            ..Default::default()
        };
        let wait = self.config.request_timeout;
        let r: HeartbeatResponse =
            self.ask(HeartbeatRequest::API_KEY, v, HeartbeatRequest::FLEXIBLE_FROM, &req, wait).await?;
        self.on_error(r.error_code);
        Ok(r)
    }

    /// `LeaveGroup` of this member.
    pub async fn leave(&mut self) -> Result<LeaveGroupResponse, KafkaError> {
        let v = self.versions.leave;
        let req = if v >= 3 {
            LeaveGroupRequest {
                group_id: self.group.clone(),
                members: vec![MemberIdentity {
                    member_id: self.member_id.clone(),
                    group_instance_id: self.instance_id.clone(),
                    reason: None,
                    ..Default::default()
                }],
                ..Default::default()
            }
        } else {
            LeaveGroupRequest { group_id: self.group.clone(), member_id: self.member_id.clone(), ..Default::default() }
        };
        let wait = self.config.request_timeout;
        let r: LeaveGroupResponse =
            self.ask(LeaveGroupRequest::API_KEY, v, LeaveGroupRequest::FLEXIBLE_FROM, &req, wait).await?;
        self.on_error(r.error_code);
        Ok(r)
    }

    /// `OffsetCommit` of `(topic, partition, offset, metadata)` as its member id, instance id and generation, with
    /// no leader epoch. From version 10 it names each topic by the id `Metadata` gives it.
    pub async fn commit(
        &mut self,
        offsets: &[(&str, i32, i64, Option<&str>)],
    ) -> Result<OffsetCommitResponse, KafkaError> {
        let v = self.versions.commit;
        let ids = if v >= 10 { self.topic_ids(offsets.iter().map(|o| o.0)).await? } else { BTreeMap::new() };
        let mut topics: Vec<OffsetCommitRequestTopic> = Vec::new();
        for &(topic, partition, offset, metadata) in offsets {
            let p = OffsetCommitRequestPartition {
                partition_index: partition,
                committed_offset: offset,
                committed_leader_epoch: -1,
                committed_metadata: metadata.map(str::to_string),
                ..Default::default()
            };
            match topics.last_mut() {
                Some(t) if t.name == topic => t.partitions.push(p),
                _ => topics.push(OffsetCommitRequestTopic {
                    name: topic.to_string(),
                    topic_id: ids.get(topic).copied().unwrap_or_default(),
                    partitions: vec![p],
                    ..Default::default()
                }),
            }
        }
        let req = OffsetCommitRequest {
            group_id: self.group.clone(),
            generation_id_or_member_epoch: self.generation,
            member_id: self.member_id.clone(),
            group_instance_id: if v >= 7 { self.instance_id.clone() } else { None },
            retention_time_ms: -1,
            topics,
            ..Default::default()
        };
        let wait = self.config.request_timeout;
        let r: OffsetCommitResponse =
            self.ask(OffsetCommitRequest::API_KEY, v, OffsetCommitRequest::FLEXIBLE_FROM, &req, wait).await?;
        if let Some(code) = r.topics.iter().flat_map(|t| t.partitions.iter()).map(|p| p.error_code).find(|c| *c != 0) {
            self.on_error(code);
        }
        Ok(r)
    }

    /// `OffsetFetch` of its group for `(topic, partitions)`, or of every topic the group committed for with
    /// `None`; the answer as [`committed_offsets`] reads it, topics by name. From version 10 it names each topic
    /// by id.
    pub async fn committed(&mut self, topics: Option<Partitions<'_>>) -> Result<Committed, KafkaError> {
        let v = self.versions.fetch;
        let ids =
            if v >= 10 { self.topic_ids(topics.into_iter().flatten().map(|t| t.0)).await? } else { BTreeMap::new() };
        let group = self.group.clone();
        let r = self.fetch_offsets(&[(&group, topics)], false, &ids).await?;
        let names: BTreeMap<[u8; 16], String> = self.ids.iter().map(|(n, id)| (*id, n.clone())).collect();
        let mut all = committed_offsets(&r, v, &names);
        Ok(all.pop().map(|(_, c)| c).unwrap_or_default())
    }

    /// `OffsetFetch` at its version of `(group, topics)` each (several groups from version 8 only), topics by
    /// name or, from version 10, by the id in `ids`; the raw answer.
    pub async fn fetch_offsets(
        &mut self,
        groups: &[(&str, Option<Partitions<'_>>)],
        require_stable: bool,
        ids: &BTreeMap<String, [u8; 16]>,
    ) -> Result<OffsetFetchResponse, KafkaError> {
        let v = self.versions.fetch;
        let req = if v >= 8 {
            OffsetFetchRequest {
                groups: groups
                    .iter()
                    .map(|(group, topics)| OffsetFetchRequestGroup {
                        group_id: group.to_string(),
                        member_id: None,
                        member_epoch: -1,
                        topics: topics.map(|ts| {
                            ts.iter()
                                .map(|(name, partitions)| OffsetFetchRequestTopics {
                                    name: name.to_string(),
                                    topic_id: ids.get(*name).copied().unwrap_or_default(),
                                    partition_indexes: partitions.to_vec(),
                                    ..Default::default()
                                })
                                .collect()
                        }),
                        ..Default::default()
                    })
                    .collect(),
                require_stable,
                ..Default::default()
            }
        } else {
            let (group, topics) = groups.first().copied().unwrap_or(("", None));
            OffsetFetchRequest {
                group_id: group.to_string(),
                topics: topics.map(|ts| {
                    ts.iter()
                        .map(|(name, partitions)| OffsetFetchRequestTopic {
                            name: name.to_string(),
                            partition_indexes: partitions.to_vec(),
                            ..Default::default()
                        })
                        .collect()
                }),
                require_stable: require_stable && v >= 7,
                ..Default::default()
            }
        };
        let wait = self.config.request_timeout;
        let r: OffsetFetchResponse =
            self.ask(OffsetFetchRequest::API_KEY, v, OffsetFetchRequest::FLEXIBLE_FROM, &req, wait).await?;
        let top = if v >= 8 { r.groups.first().map_or(0, |g| g.error_code) } else { r.error_code };
        self.on_error(top);
        Ok(r)
    }

    /// `DeleteGroups` v3 of its group, as an admin asks the group's coordinator: the group's code.
    pub async fn delete_group(&mut self) -> Result<i16, KafkaError> {
        let req = DeleteGroupsRequest { groups_names: vec![self.group.clone()], ..Default::default() };
        let wait = self.config.request_timeout;
        let r: DeleteGroupsResponse =
            self.ask(DeleteGroupsRequest::API_KEY, 3, DeleteGroupsRequest::FLEXIBLE_FROM, &req, wait).await?;
        let code = r.results.iter().find(|g| g.group_id == self.group).map_or(-1, |g| g.error_code);
        self.on_error(code);
        Ok(code)
    }

    /// `OffsetDelete` v0 of its group for `(topic, partitions)`, as an admin asks the group's coordinator: the
    /// answer's code and each partition's `(topic, partition, code)`.
    pub async fn offset_delete(
        &mut self,
        topics: Partitions<'_>,
    ) -> Result<(i16, Vec<(String, i32, i16)>), KafkaError> {
        let req = OffsetDeleteRequest {
            group_id: self.group.clone(),
            topics: topics
                .iter()
                .map(|(name, ps)| OffsetDeleteRequestTopic {
                    name: name.to_string(),
                    partitions: ps
                        .iter()
                        .map(|&p| OffsetDeleteRequestPartition { partition_index: p, ..Default::default() })
                        .collect(),
                    ..Default::default()
                })
                .collect(),
            ..Default::default()
        };
        let wait = self.config.request_timeout;
        let r: OffsetDeleteResponse =
            self.ask(OffsetDeleteRequest::API_KEY, 0, OffsetDeleteRequest::FLEXIBLE_FROM, &req, wait).await?;
        self.on_error(r.error_code);
        let parts = r
            .topics
            .into_iter()
            .flat_map(|t| t.partitions.into_iter().map(move |p| (t.name.clone(), p.partition_index, p.error_code)))
            .collect();
        Ok((r.error_code, parts))
    }

    /// The topic ids of `topics`, from `Metadata` on the coordinator's connection; also kept for reading answers.
    pub async fn topic_ids<'t>(
        &mut self,
        topics: impl Iterator<Item = &'t str>,
    ) -> Result<BTreeMap<String, [u8; 16]>, KafkaError> {
        let mut names: Vec<String> = topics.map(str::to_string).collect();
        names.sort();
        names.dedup();
        let req = MetadataRequest {
            topics: Some(
                names.iter().map(|t| MetadataRequestTopic { name: Some(t.clone()), ..Default::default() }).collect(),
            ),
            allow_auto_topic_creation: false,
            ..Default::default()
        };
        let wait = self.config.request_timeout;
        let m: MetadataResponse = self.ask(MetadataRequest::API_KEY, 12, 9, &req, wait).await?;
        let ids: BTreeMap<String, [u8; 16]> =
            m.topics.iter().filter(|t| t.error_code == 0).filter_map(|t| Some((t.name.clone()?, t.topic_id))).collect();
        self.ids.extend(ids.clone());
        Ok(ids)
    }

    /// What an error answer tells the member about its coordinator.
    fn on_error(&mut self, code: i16) {
        if matches!(code, classic_code::NOT_COORDINATOR | classic_code::COORDINATOR_NOT_AVAILABLE) {
            self.conn = None;
        }
    }

    /// The partition count of each of `topics`, from `Metadata` on the coordinator's connection.
    async fn partition_counts(&mut self, topics: &[String]) -> Result<BTreeMap<String, i32>, KafkaError> {
        let req = MetadataRequest {
            topics: Some(
                topics.iter().map(|t| MetadataRequestTopic { name: Some(t.clone()), ..Default::default() }).collect(),
            ),
            allow_auto_topic_creation: false,
            ..Default::default()
        };
        let wait = self.config.request_timeout;
        let m: MetadataResponse = self.ask(MetadataRequest::API_KEY, 12, 9, &req, wait).await?;
        Ok(m.topics
            .iter()
            .filter(|t| t.error_code == 0)
            .filter_map(|t| Some((t.name.clone()?, t.partitions.len() as i32)))
            .collect())
    }

    /// Sends one request to the coordinator (found first) and waits up to `wait` for its answer. A connection that
    /// fails or times out is dropped with the coordinator.
    pub(super) async fn ask<Q: Encode, A: Decode>(
        &mut self,
        api_key: i16,
        version: i16,
        flexible_from: i16,
        body: &Q,
        wait: Duration,
    ) -> Result<A, KafkaError> {
        let (addr, conn) = match self.conn.take() {
            Some(c) => c,
            None => self.find().await?,
        };
        self.correlation_id = self.correlation_id.wrapping_add(1).max(4);
        let id = self.correlation_id;
        let flexible = version >= flexible_from;
        let frame = encode_request(api_key, version, id, flexible, body);
        let rt = self.rt.clone();
        let exchange = async {
            conn.send(frame).await?;
            match conn.recv().await? {
                Some(f) => Ok(f),
                None => Err(io::Error::new(io::ErrorKind::ConnectionAborted, "closed")),
            }
        };
        match within(&rt, wait, exchange).await {
            Some(Ok(frame)) => {
                let a = decode_answer::<A>(frame, id, version, flexible)?;
                self.conn = Some((addr, conn));
                Ok(a)
            }
            Some(Err(e)) => Err(KafkaError::Wire(e.to_string())),
            None => Err(KafkaError::GaveUp { last: None, maybe_written: false }),
        }
    }

    /// The coordinator, asked of the bootstrap brokers in turn until one names it within `retry_for`, and a
    /// signed-in connection to it.
    async fn find(&mut self) -> Result<(String, <R as Net>::Conn), KafkaError> {
        let deadline = self.rt.now() + self.config.retry_for;
        let mut last = None;
        while self.rt.now() < deadline {
            self.turn = self.turn.wrapping_add(1);
            let broker = self.config.bootstrap[self.turn % self.config.bootstrap.len()].clone();
            if let Some(conn) = self.open(&broker).await {
                self.correlation_id = self.correlation_id.wrapping_add(1).max(4);
                let id = self.correlation_id;
                let req = FindCoordinatorRequest {
                    key_type: 0,
                    coordinator_keys: vec![self.group.clone()],
                    ..Default::default()
                };
                let frame = encode_request(FindCoordinatorRequest::API_KEY, 6, id, true, &req);
                let rt = self.rt.clone();
                let exchange = async {
                    conn.send(frame).await.ok()?;
                    conn.recv().await.ok()?
                };
                if let Some(Some(frame)) = within(&rt, self.config.request_timeout, exchange).await
                    && let Ok(r) = decode_answer::<FindCoordinatorResponse>(frame, id, 6, true)
                    && let Some(c) = r.coordinators.first()
                {
                    last = Some(c.error_code);
                    if c.error_code == 0 {
                        let addr = format!("{}:{}", c.host, c.port);
                        if addr == broker {
                            return Ok((addr, conn));
                        }
                        if let Some(conn) = self.open(&addr).await {
                            return Ok((addr, conn));
                        }
                    }
                }
            }
            self.rt.sleep(self.config.backoff).await;
        }
        Err(KafkaError::GaveUp { last, maybe_written: false })
    }

    /// A new connection to `addr`, signed in.
    async fn open(&self, addr: &str) -> Option<<R as Net>::Conn> {
        let rt = self.rt.clone();
        let conn = within(&rt, self.config.request_timeout, rt.connect(addr, Link::Client)).await?.ok()?;
        let nonce = format!("{:016x}{:016x}", rt.next_u64(), rt.next_u64());
        let (user, password) = (self.config.user.clone(), self.config.password.clone());
        let signed = within(&rt, self.config.request_timeout, sign_in(&conn, &user, &password, &nonce)).await?;
        matches!(signed, Ok(r) if r.error_code == 0).then_some(conn)
    }
}

/// Kafka's consumer protocol subscription, version 0, as a member's `range` metadata: the version, the topics,
/// and no user data.
pub fn subscription(topics: &[String]) -> Bytes {
    let mut b = BytesMut::new();
    b.put_i16(0);
    b.put_i32(topics.len() as i32);
    for t in topics {
        b.put_i16(t.len() as i16);
        b.put_slice(t.as_bytes());
    }
    b.put_i32(-1);
    b.freeze()
}

fn get_string(b: &mut &[u8]) -> Result<String, KafkaError> {
    let short = || KafkaError::Wire("a consumer protocol string cut short".into());
    if b.remaining() < 2 {
        return Err(short());
    }
    let n = b.get_i16();
    let n = usize::try_from(n).map_err(|_| short())?;
    if b.remaining() < n {
        return Err(short());
    }
    let s = String::from_utf8(b[..n].to_vec()).map_err(|e| KafkaError::Wire(e.to_string()))?;
    b.advance(n);
    Ok(s)
}

/// The topics of a consumer protocol subscription of any version: the fields after them are not read.
pub fn read_subscription(mut b: &[u8]) -> Result<Vec<String>, KafkaError> {
    if b.remaining() < 6 {
        return Err(KafkaError::Wire("a subscription cut short".into()));
    }
    let _version = b.get_i16();
    let n = b.get_i32().max(0);
    (0..n).map(|_| get_string(&mut b)).collect()
}

/// Kafka's consumer protocol assignment, version 0: the version, each topic with its partitions, no user data.
pub fn assignment_bytes(a: &BTreeMap<String, Vec<i32>>) -> Bytes {
    let mut b = BytesMut::new();
    b.put_i16(0);
    b.put_i32(a.len() as i32);
    for (t, ps) in a {
        b.put_i16(t.len() as i16);
        b.put_slice(t.as_bytes());
        b.put_i32(ps.len() as i32);
        for p in ps {
            b.put_i32(*p);
        }
    }
    b.put_i32(-1);
    b.freeze()
}

/// The partitions of a consumer protocol assignment of any version; an empty assignment (no bytes) has none.
pub fn read_assignment(mut b: &[u8]) -> Result<BTreeMap<String, Vec<i32>>, KafkaError> {
    let short = || KafkaError::Wire("an assignment cut short".into());
    let mut out = BTreeMap::new();
    if b.is_empty() {
        return Ok(out);
    }
    if b.remaining() < 6 {
        return Err(short());
    }
    let _version = b.get_i16();
    for _ in 0..b.get_i32().max(0) {
        let t = get_string(&mut b)?;
        if b.remaining() < 4 {
            return Err(short());
        }
        let n = b.get_i32().max(0) as usize;
        if b.remaining() < n * 4 {
            return Err(short());
        }
        out.insert(t, (0..n).map(|_| b.get_i32()).collect());
    }
    Ok(out)
}

/// Kafka's `range` assignor: per topic, its partitions in contiguous ranges over the members subscribed to it,
/// sorted by member id, the first `count % members` one partition more. Every member gets an entry.
pub fn range_assign(
    members: &[(String, Vec<String>)],
    counts: &BTreeMap<String, i32>,
) -> BTreeMap<String, BTreeMap<String, Vec<i32>>> {
    let mut out: BTreeMap<String, BTreeMap<String, Vec<i32>>> =
        members.iter().map(|(m, _)| (m.clone(), BTreeMap::new())).collect();
    for (topic, &count) in counts {
        let mut subscribed: Vec<&String> =
            members.iter().filter(|(_, ts)| ts.contains(topic)).map(|(m, _)| m).collect();
        subscribed.sort();
        let n = subscribed.len() as i32;
        if n == 0 {
            continue;
        }
        let (each, extra) = (count / n, count % n);
        let mut next = 0;
        for (i, m) in subscribed.into_iter().enumerate() {
            let take = each + i32::from((i as i32) < extra);
            if take > 0 {
                out.entry(m.clone()).or_default().insert(topic.clone(), (next..next + take).collect());
            }
            next += take;
        }
    }
    out
}

/// One partition of an `OffsetFetch` answer: its error code, committed offset, leader epoch and metadata.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CommittedOffset {
    /// Kafka's error code for the partition.
    pub error_code: i16,
    /// The committed offset; −1 for none.
    pub offset: i64,
    /// The leader epoch committed with it; −1 for none.
    pub leader_epoch: i32,
    /// The metadata committed with it.
    pub metadata: Option<String>,
}

/// One group of an `OffsetFetch` answer: its error code and its partitions by `(topic, partition)`.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Committed {
    /// Kafka's error code for the group (version 2 and later).
    pub error_code: i16,
    /// The partitions, topics by name (by id where no name is known, as 32 hexadecimal digits).
    pub partitions: BTreeMap<(String, i32), CommittedOffset>,
}

/// Each group of an `OffsetFetch` answer at `version`, by group id (empty before version 8, which names none);
/// `names` turns topic ids into names.
pub fn committed_offsets(
    r: &OffsetFetchResponse,
    version: i16,
    names: &BTreeMap<[u8; 16], String>,
) -> Vec<(String, Committed)> {
    let name = |n: &str, id: &[u8; 16]| {
        if version >= 10 {
            names.get(id).cloned().unwrap_or_else(|| id.iter().map(|b| format!("{b:02x}")).collect())
        } else {
            n.to_string()
        }
    };
    if version >= 8 {
        return r
            .groups
            .iter()
            .map(|g| {
                let partitions = g
                    .topics
                    .iter()
                    .flat_map(|t| {
                        let topic = name(&t.name, &t.topic_id);
                        t.partitions.iter().map(move |p| {
                            let c = CommittedOffset {
                                error_code: p.error_code,
                                offset: p.committed_offset,
                                leader_epoch: p.committed_leader_epoch,
                                metadata: p.metadata.clone(),
                            };
                            ((topic.clone(), p.partition_index), c)
                        })
                    })
                    .collect();
                (g.group_id.clone(), Committed { error_code: g.error_code, partitions })
            })
            .collect();
    }
    let partitions = r
        .topics
        .iter()
        .flat_map(|t| {
            t.partitions.iter().map(move |p| {
                let c = CommittedOffset {
                    error_code: p.error_code,
                    offset: p.committed_offset,
                    leader_epoch: p.committed_leader_epoch,
                    metadata: p.metadata.clone(),
                };
                ((t.name.clone(), p.partition_index), c)
            })
        })
        .collect();
    vec![(String::new(), Committed { error_code: r.error_code, partitions })]
}
