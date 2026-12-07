//! A member of a consumer group of Kafka's consumer protocol (KIP-848), as Kafka's consumer runs it: one
//! `ConsumerGroupHeartbeat` after another to the coordinator, the first (epoch 0) a full request naming its
//! subscription, its rebalance timeout and an empty list of owned partitions, later ones with its epoch and the
//! partitions it owns, which are what the last assignment gave it, since it releases a revoked partition as soon as
//! an answer leaves it out, unless a test keeps it in `releasing` a while, as Kafka's consumer keeps a revoked
//! partition until its revocation callback has run. It chooses its member id itself, as Kafka's consumer does from
//! version 1. A fenced epoch or an unknown member id drops its partitions and makes it join again with epoch 0 under
//! the same member id. It commits and fetches offsets as its member id and epoch through a [`ClassicMember`], which
//! also finds the coordinator and holds the connection.

use std::collections::BTreeMap;
use std::time::Duration;

use lotse_rt::Runtime;

use super::{ClassicMember, Committed, Config, KafkaError, Partitions};
use crate::messages::consumer_group_heartbeat_request::TopicPartitions;
use crate::messages::offset_fetch_request::{OffsetFetchRequestGroup, OffsetFetchRequestTopics};
use crate::messages::{
    ConsumerGroupHeartbeatRequest, ConsumerGroupHeartbeatResponse, MetadataRequest, MetadataResponse,
    OffsetCommitResponse, OffsetFetchRequest, OffsetFetchResponse,
};

/// Kafka's error numbers a member of the consumer protocol acts on.
pub mod consumer_code {
    /// The coordinator is loading the group: ask again.
    pub const COORDINATOR_LOAD_IN_PROGRESS: i16 = 14;
    /// No coordinator is known: ask again.
    pub const COORDINATOR_NOT_AVAILABLE: i16 = 15;
    /// The broker asked is not the group's coordinator.
    pub const NOT_COORDINATOR: i16 = 16;
    /// The group is of another protocol and has members.
    pub const INCONSISTENT_GROUP_PROTOCOL: i16 = 23;
    /// The group does not know the member id: join again.
    pub const UNKNOWN_MEMBER_ID: i16 = 25;
    /// The request is malformed.
    pub const INVALID_REQUEST: i16 = 42;
    /// The member's epoch is not the group's: drop everything and join again.
    pub const FENCED_MEMBER_EPOCH: i16 = 110;
    /// The server-side assignor the member names is not one the coordinator has.
    pub const UNSUPPORTED_ASSIGNOR: i16 = 112;
    /// A commit or offset fetch names an epoch that is not the member's.
    pub const STALE_MEMBER_EPOCH: i16 = 113;
}

/// A member of a KIP-848 consumer group; see the module documentation.
pub struct ConsumerMember<R: Runtime> {
    link: ClassicMember<R>,
    group: String,
    /// The `ConsumerGroupHeartbeat` version it speaks: 0 or 1.
    pub version: i16,
    /// The topics it subscribes to by name, if it does.
    pub topics: Option<Vec<String>>,
    /// The regular expression it subscribes by, if it does (version 1).
    pub regex: Option<String>,
    /// The server-side assignor it asks for, if any.
    pub server_assignor: Option<String>,
    /// Its static instance id, if any.
    pub instance_id: Option<String>,
    /// Its rebalance timeout, in milliseconds.
    pub rebalance_timeout_ms: i32,
    /// Its member id, chosen by itself; empty asks the coordinator for one (version 0 only).
    pub member_id: String,
    /// Its epoch: 0 before it joined and after it was fenced.
    pub member_epoch: i32,
    /// Its partitions by topic id, from the last answer that named an assignment.
    assignment: BTreeMap<[u8; 16], Vec<i32>>,
    /// Partitions an answer took from it that it still reads, as Kafka's consumer keeps them until its revocation
    /// callback has run: reported as owned beside the assignment. A test fills and empties it; a fenced epoch or
    /// an unknown member id empties it.
    pub releasing: BTreeMap<[u8; 16], Vec<i32>>,
    /// Topic names by id, as `Metadata` gave them.
    names: BTreeMap<[u8; 16], String>,
    /// Whether its subscription changed since its last answered heartbeat, which then names it again.
    resubscribed: bool,
}

impl<R: Runtime> std::fmt::Debug for ConsumerMember<R> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ConsumerMember")
            .field("group", &self.group)
            .field("member_id", &self.member_id)
            .field("member_epoch", &self.member_epoch)
            .field("assignment", &self.assignment)
            .finish_non_exhaustive()
    }
}

impl<R: Runtime> ConsumerMember<R> {
    /// A member of `group` subscribing to `topics` by name, with a member id of 32 hexadecimal digits it draws, a
    /// rebalance timeout of 10 s and version 1. It connects lazily.
    pub fn new(rt: R, config: Config, group: &str, topics: &[&str]) -> ConsumerMember<R> {
        let member_id = format!("{:016x}{:016x}", rt.next_u64(), rt.next_u64());
        ConsumerMember {
            link: ClassicMember::new(rt, config, group, topics),
            group: group.into(),
            version: 1,
            topics: Some(topics.iter().map(|t| t.to_string()).collect()),
            regex: None,
            server_assignor: None,
            instance_id: None,
            rebalance_timeout_ms: 10_000,
            member_id,
            member_epoch: 0,
            assignment: BTreeMap::new(),
            releasing: BTreeMap::new(),
            names: BTreeMap::new(),
            resubscribed: false,
        }
    }

    /// Changes what it subscribes to, by name, by regular expression or both (`Some("")` clears a regex, as
    /// librdkafka sends it beside its names): its next heartbeat names the subscription, as Kafka's consumer sends one
    /// only when joining or when it changed.
    pub fn subscribe(&mut self, topics: Option<Vec<String>>, regex: Option<String>) {
        (self.topics, self.regex, self.resubscribed) = (topics, regex, true);
    }

    /// Its partitions by topic id, from the last answer that named an assignment.
    pub fn assignment_by_id(&self) -> &BTreeMap<[u8; 16], Vec<i32>> {
        &self.assignment
    }

    /// Its partitions by topic name, names from `Metadata` asked for every topic when an id is new to it; an id no
    /// topic has is named by its 32 hexadecimal digits.
    pub async fn assignment(&mut self) -> Result<BTreeMap<String, Vec<i32>>, KafkaError> {
        if self.assignment.keys().any(|id| !self.names.contains_key(id)) {
            let req = MetadataRequest { topics: None, allow_auto_topic_creation: false, ..Default::default() };
            let wait = self.link.config.request_timeout;
            let m: MetadataResponse = self.link.ask(MetadataRequest::API_KEY, 12, 9, &req, wait).await?;
            self.names.extend(m.topics.iter().filter_map(|t| Some((t.topic_id, t.name.clone()?))));
        }
        Ok(self
            .assignment
            .iter()
            .map(|(id, ps)| {
                let name =
                    self.names.get(id).cloned().unwrap_or_else(|| id.iter().map(|b| format!("{b:02x}")).collect());
                (name, ps.clone())
            })
            .collect())
    }

    /// The coordinator it asks, `host:port`, if it knows one.
    pub fn coordinator(&self) -> Option<&str> {
        self.link.coordinator()
    }

    /// One `ConsumerGroupHeartbeat`: a full request at epoch 0, else its epoch and owned partitions. A success
    /// takes the answer's member id, epoch and assignment; a fenced epoch or unknown member id drops the
    /// assignment and sets the epoch to 0.
    pub async fn heartbeat(&mut self) -> Result<ConsumerGroupHeartbeatResponse, KafkaError> {
        let joining = self.member_epoch == 0;
        let naming = joining || self.resubscribed;
        let mut owned_by_id = self.assignment.clone();
        for (id, ps) in &self.releasing {
            let o = owned_by_id.entry(*id).or_default();
            o.extend(ps);
            o.sort();
            o.dedup();
        }
        let owned: Vec<TopicPartitions> = owned_by_id
            .into_iter()
            .map(|(id, partitions)| TopicPartitions { topic_id: id, partitions, ..Default::default() })
            .collect();
        let req = ConsumerGroupHeartbeatRequest {
            group_id: self.group.clone(),
            member_id: self.member_id.clone(),
            member_epoch: self.member_epoch,
            instance_id: self.instance_id.clone(),
            rack_id: None,
            rebalance_timeout_ms: if joining { self.rebalance_timeout_ms } else { -1 },
            subscribed_topic_names: if naming { self.topics.clone() } else { None },
            subscribed_topic_regex: if naming && self.version >= 1 { self.regex.clone() } else { None },
            server_assignor: if joining { self.server_assignor.clone() } else { None },
            topic_partitions: Some(if joining { Vec::new() } else { owned }),
            ..Default::default()
        };
        let r = self.send(&req).await?;
        match r.error_code {
            0 => {
                if let Some(id) = &r.member_id {
                    self.member_id = id.clone();
                }
                self.member_epoch = r.member_epoch;
                self.resubscribed = false;
                if let Some(a) = &r.assignment {
                    self.assignment = a.topic_partitions.iter().map(|t| (t.topic_id, t.partitions.clone())).collect();
                }
            }
            consumer_code::FENCED_MEMBER_EPOCH | consumer_code::UNKNOWN_MEMBER_ID => {
                self.member_epoch = 0;
                self.assignment.clear();
                self.releasing.clear();
            }
            code => self.on_error(code),
        }
        self.sync_link();
        Ok(r)
    }

    /// Leaves with `epoch`: −1 to leave, −2 for a static member that comes back. A success drops the assignment
    /// and sets the epoch to 0.
    pub async fn leave(&mut self, epoch: i32) -> Result<ConsumerGroupHeartbeatResponse, KafkaError> {
        let req = ConsumerGroupHeartbeatRequest {
            group_id: self.group.clone(),
            member_id: self.member_id.clone(),
            member_epoch: epoch,
            instance_id: self.instance_id.clone(),
            ..Default::default()
        };
        let r = self.send(&req).await?;
        if r.error_code == 0 {
            self.member_epoch = 0;
            self.assignment.clear();
            self.releasing.clear();
        }
        self.on_error(r.error_code);
        self.sync_link();
        Ok(r)
    }

    /// Sends `req` to the coordinator at its version and waits for the answer.
    pub async fn send(
        &mut self,
        req: &ConsumerGroupHeartbeatRequest,
    ) -> Result<ConsumerGroupHeartbeatResponse, KafkaError> {
        let wait = self.link.config.request_timeout + Duration::from_millis(500);
        self.link
            .ask(
                ConsumerGroupHeartbeatRequest::API_KEY,
                self.version,
                ConsumerGroupHeartbeatRequest::FLEXIBLE_FROM,
                req,
                wait,
            )
            .await
    }

    /// `OffsetCommit` as its member id and epoch at `version` (9 or later is what Kafka asks of such members).
    pub async fn commit(
        &mut self,
        version: i16,
        offsets: &[(&str, i32, i64, Option<&str>)],
    ) -> Result<OffsetCommitResponse, KafkaError> {
        self.sync_link();
        self.link.versions.commit = version;
        self.link.commit(offsets).await
    }

    /// `OffsetCommit` at `version` naming `epoch` instead of its own.
    pub async fn commit_with_epoch(
        &mut self,
        version: i16,
        epoch: i32,
        offsets: &[(&str, i32, i64, Option<&str>)],
    ) -> Result<OffsetCommitResponse, KafkaError> {
        self.sync_link();
        self.link.generation = epoch;
        self.link.versions.commit = version;
        let r = self.link.commit(offsets).await;
        self.sync_link();
        r
    }

    /// `OffsetFetch` of its group at version 10 without a member id, as an admin asks; topics by name.
    pub async fn committed(&mut self, topics: Option<Partitions<'_>>) -> Result<Committed, KafkaError> {
        self.link.versions.fetch = 10;
        self.link.committed(topics).await
    }

    /// `OffsetFetch` of its group at version 10 naming `member_id` and `epoch` (version 9 and later carry them),
    /// for `(topic, partitions)`; the raw answer.
    pub async fn fetch_offsets_as(
        &mut self,
        member_id: Option<&str>,
        epoch: i32,
        topics: Partitions<'_>,
    ) -> Result<OffsetFetchResponse, KafkaError> {
        let ids = self.link.topic_ids(topics.iter().map(|t| t.0)).await?;
        let req = OffsetFetchRequest {
            groups: vec![OffsetFetchRequestGroup {
                group_id: self.group.clone(),
                member_id: member_id.map(str::to_string),
                member_epoch: epoch,
                topics: Some(
                    topics
                        .iter()
                        .map(|(name, partitions)| OffsetFetchRequestTopics {
                            name: name.to_string(),
                            topic_id: ids.get(*name).copied().unwrap_or_default(),
                            partition_indexes: partitions.to_vec(),
                            ..Default::default()
                        })
                        .collect(),
                ),
                ..Default::default()
            }],
            ..Default::default()
        };
        let wait = self.link.config.request_timeout;
        self.link.ask(OffsetFetchRequest::API_KEY, 10, OffsetFetchRequest::FLEXIBLE_FROM, &req, wait).await
    }

    /// The link commits and fetches as this member: its member id and epoch.
    fn sync_link(&mut self) {
        self.link.member_id = self.member_id.clone();
        self.link.generation = self.member_epoch;
        self.link.instance_id = self.instance_id.clone();
    }

    fn on_error(&mut self, code: i16) {
        if matches!(code, consumer_code::NOT_COORDINATOR | consumer_code::COORDINATOR_NOT_AVAILABLE) {
            self.link.forget_coordinator();
        }
    }
}
