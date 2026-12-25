//! A small Kafka client for tests and simulations (feature `testing`).
//!
//! It speaks Kafka's protocol over a [`lotse_rt::Net`] connection as Kafka's own clients do, with this crate's
//! codecs: it signs in with SCRAM-SHA-512, reads `Metadata` to find each partition's leader and follows it when
//! leadership moves, produces idempotently (an id from `InitProducerId`, a sequence per partition, the same batch
//! sent again until it is answered or time runs out) and fetches from the leader. It is not a production client:
//! one request at a time per connection, no compression. [`ClassicMember`] is a member of a classic consumer group,
//! [`ConsumerMember`] one of a group of Kafka's consumer protocol (KIP-848), [`ShareConsumer`] one of a share group
//! (KIP-932), [`TxnProducer`] a transactional producer.
//!
//! The pieces it is built from are public too, for tests that write requests byte by byte:
//! [`encode_request`], [`decode_answer`], [`sign_in`] and [`raw_batch`].

use std::collections::BTreeMap;
use std::future::Future;
use std::io;
use std::task::Poll;
use std::time::Duration;

use bytes::{BufMut, Bytes, BytesMut};
use lotse_auth::scram::{ScramClient, ScramHash};
use lotse_rt::{Clock, Conn, Link, Net, Runtime};

use crate::messages::alter_client_quotas_request::EntryData as QuotaEntry;
use crate::messages::alter_partition_reassignments_request::{ReassignablePartition, ReassignableTopic};
use crate::messages::alter_user_scram_credentials_request::{ScramCredentialDeletion, ScramCredentialUpsertion};
use crate::messages::create_acls_request::AclCreation;
use crate::messages::create_delegation_token_request::CreatableRenewers;
use crate::messages::delete_acls_request::DeleteAclsFilter;
use crate::messages::delete_records_request::{DeleteRecordsPartition, DeleteRecordsTopic};
use crate::messages::delete_records_response::DeleteRecordsPartitionResult;
use crate::messages::describe_client_quotas_request::ComponentData;
use crate::messages::describe_delegation_token_request::DescribeDelegationTokenOwner;
use crate::messages::describe_log_dirs_response::DescribeLogDirsResult;
use crate::messages::describe_producers_request::TopicRequest as DescribeProducersTopic;
use crate::messages::describe_producers_response::PartitionResponse as DescribedProducers;
use crate::messages::describe_transactions_response::TransactionState as DescribedTransaction;
use crate::messages::describe_user_scram_credentials_request::UserName;
use crate::messages::elect_leaders_request::TopicPartitions as ElectTopicPartitions;
use crate::messages::fetch_request::{FetchPartition, FetchTopic};
use crate::messages::list_partition_reassignments_request::ListPartitionReassignmentsTopics;
use crate::messages::list_transactions_response::TransactionState as ListedTransaction;
use crate::messages::metadata_request::MetadataRequestTopic;
use crate::messages::produce_request::{PartitionProduceData, TopicProduceData};
use crate::messages::{
    AlterClientQuotasRequest, AlterClientQuotasResponse, AlterUserScramCredentialsRequest,
    AlterUserScramCredentialsResponse, CreateAclsRequest, CreateAclsResponse, CreateDelegationTokenRequest,
    CreateDelegationTokenResponse, DeleteAclsRequest, DeleteAclsResponse, DescribeAclsRequest, DescribeAclsResponse,
    DescribeClientQuotasRequest, DescribeClientQuotasResponse, DescribeDelegationTokenRequest,
    DescribeDelegationTokenResponse, DescribeUserScramCredentialsRequest, DescribeUserScramCredentialsResponse,
    ExpireDelegationTokenRequest, ExpireDelegationTokenResponse, FetchRequest, FetchResponse, InitProducerIdRequest,
    InitProducerIdResponse, MetadataRequest, MetadataResponse, ProduceRequest, ProduceResponse,
    RenewDelegationTokenRequest, RenewDelegationTokenResponse, SaslAuthenticateRequest, SaslAuthenticateResponse,
    SaslHandshakeRequest, SaslHandshakeResponse,
};
use crate::messages::{
    AlterPartitionReassignmentsRequest, AlterPartitionReassignmentsResponse, DeleteRecordsRequest,
    DeleteRecordsResponse, DescribeLogDirsRequest, DescribeLogDirsResponse, DescribeProducersRequest,
    DescribeProducersResponse, DescribeTransactionsRequest, DescribeTransactionsResponse, ElectLeadersRequest,
    ElectLeadersResponse, ListPartitionReassignmentsRequest, ListPartitionReassignmentsResponse,
    ListTransactionsRequest, ListTransactionsResponse,
};
use crate::wire::{Decode, Encode, WireError};

/// A partition of a reassignment: its index and the brokers to place it on, `None` to cancel.
pub type Reassignment = (i32, Option<Vec<i32>>);

mod classic;
mod consumer;
mod share;
mod txn;
pub use classic::*;
pub use consumer::*;
pub use share::*;
pub use txn::*;

/// Kafka's error numbers this client acts on.
pub mod code {
    /// No error.
    pub const NONE: i16 = 0;
    /// The offset is not in the partition.
    pub const OFFSET_OUT_OF_RANGE: i16 = 1;
    /// The topic or partition is not known to this broker (yet).
    pub const UNKNOWN_TOPIC_OR_PARTITION: i16 = 3;
    /// The partition has no leader at the moment.
    pub const LEADER_NOT_AVAILABLE: i16 = 5;
    /// The coordinator is still loading its state: ask again.
    pub const COORDINATOR_LOAD_IN_PROGRESS: i16 = 14;
    /// The coordinator has no leader at the moment.
    pub const COORDINATOR_NOT_AVAILABLE: i16 = 15;
    /// This broker is not the coordinator.
    pub const NOT_COORDINATOR: i16 = 16;
    /// This broker does not lead the partition.
    pub const NOT_LEADER_OR_FOLLOWER: i16 = 6;
    /// The produce was not answered within its timeout: it may have been written.
    pub const REQUEST_TIMED_OUT: i16 = 7;
    /// Fewer replicas are in sync than `min.insync.replicas`: not written.
    pub const NOT_ENOUGH_REPLICAS: i16 = 19;
    /// Written, but held by fewer replicas than `min.insync.replicas` when the timeout ran out.
    pub const NOT_ENOUGH_REPLICAS_AFTER_APPEND: i16 = 20;
    /// The producer's previous transaction is still being decided (transaction version 2): ask again.
    pub const CONCURRENT_TRANSACTIONS: i16 = 51;
    /// The broker's storage refuses new data for now.
    pub const KAFKA_STORAGE_ERROR: i16 = 56;
    /// The client's leader epoch is older than the broker's.
    pub const FENCED_LEADER_EPOCH: i16 = 74;
    /// The client's leader epoch is newer than the broker's.
    pub const UNKNOWN_LEADER_EPOCH: i16 = 75;
    /// A quota or a full partition holds the request back for now.
    pub const THROTTLING_QUOTA_EXCEEDED: i16 = 89;
}

/// Why a call of the [`Client`] failed.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum KafkaError {
    /// A broker refused with a code the client does not retry.
    #[error("refused with Kafka error {code}{}", if *.maybe_written { " (an earlier attempt may have been written)" } else { "" })]
    Refused {
        /// Kafka's error number.
        code: i16,
        /// Whether an earlier attempt of the same produce may have been written.
        maybe_written: bool,
    },
    /// No broker answered in time.
    #[error("gave up; last Kafka error {last:?}{}", if *.maybe_written { " (may have been written)" } else { "" })]
    GaveUp {
        /// The last code a broker answered with, if any answered.
        last: Option<i16>,
        /// Whether an attempt may have been written: its answer was lost, it timed out at the broker, or it was
        /// answered `NOT_ENOUGH_REPLICAS_AFTER_APPEND`.
        maybe_written: bool,
    },
    /// The bytes of an answer could not be read.
    #[error("unreadable answer: {0}")]
    Wire(String),
}

impl KafkaError {
    /// Whether the produce that failed may still have been written.
    pub fn maybe_written(&self) -> bool {
        match self {
            KafkaError::Refused { maybe_written, .. } | KafkaError::GaveUp { maybe_written, .. } => *maybe_written,
            KafkaError::Wire(_) => true,
        }
    }
}

impl From<WireError> for KafkaError {
    fn from(e: WireError) -> Self {
        KafkaError::Wire(e.to_string())
    }
}

/// A record to write: timestamp in milliseconds, key, value.
pub type NewRecord<'a> = (i64, Option<&'a [u8]>, Option<&'a [u8]>);

/// A record as a consumer reads it from an uncompressed batch.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct KafkaRecord {
    /// Its offset.
    pub offset: i64,
    /// Its timestamp in milliseconds.
    pub timestamp: i64,
    /// Its key.
    pub key: Option<Vec<u8>>,
    /// Its value.
    pub value: Option<Vec<u8>>,
}

/// What one fetch of a partition returned.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Fetched {
    /// The offset after the last committed record.
    pub high_watermark: i64,
    /// The offset below which every transaction is decided; -1 when the broker did not say.
    pub last_stable_offset: i64,
    /// The first offset the partition holds.
    pub log_start_offset: i64,
    /// The aborted transactions the answer lists, `(producer id, first offset)`; `None` when the broker sent none,
    /// as it does to read_uncommitted.
    pub aborted_transactions: Option<Vec<(i64, i64)>>,
    /// The batches as the broker wrote them, Kafka's v2 format.
    pub records: Bytes,
}

/// How a [`Client`] reaches the cluster and how long it tries.
#[derive(Debug, Clone)]
pub struct Config {
    /// Brokers to ask first, `host:port`.
    pub bootstrap: Vec<String>,
    /// The SCRAM-SHA-512 user.
    pub user: String,
    /// Its password.
    pub password: String,
    /// How long a request waits for its answer before the connection is dropped.
    pub request_timeout: Duration,
    /// How long a call retries.
    pub retry_for: Duration,
    /// The pause before a retry.
    pub backoff: Duration,
    /// A produce's `timeout_ms`: how long the leader waits for enough copies.
    pub produce_timeout: Duration,
    /// Sign in with a delegation token: `user` is the token's id, `password` its HMAC in base64, and the first
    /// SCRAM message carries `tokenauth=true`.
    pub token_auth: bool,
    /// The `share.isolation.level` a [`ShareConsumer`] gives its group when it configures it; `None` leaves the
    /// group's.
    pub share_isolation: Option<String>,
}

impl Config {
    /// Defaults for `bootstrap`, signed in as `user`.
    pub fn new(bootstrap: Vec<String>, user: &str, password: &str) -> Config {
        Config {
            bootstrap,
            user: user.into(),
            password: password.into(),
            request_timeout: Duration::from_millis(1_000),
            retry_for: Duration::from_millis(2_000),
            backoff: Duration::from_millis(20),
            produce_timeout: Duration::from_millis(600),
            token_auth: false,
            share_isolation: None,
        }
    }
}

/// What a [`Client`] saw, for tests that check their faults happened.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Stats {
    /// How often a produce was answered with each code.
    pub produce_codes: BTreeMap<i16, u64>,
    /// How often a fetch was answered with each code.
    pub fetch_codes: BTreeMap<i16, u64>,
    /// Requests sent whose answer did not come.
    pub lost: u64,
    /// Produces that succeeded after an attempt answered `NOT_ENOUGH_REPLICAS_AFTER_APPEND`.
    pub acked_after_append_refusal: u64,
}

/// Whose batch [`Client::send_batch`] writes: the producer id and epoch, the base sequence, and the transactional id
/// of a transactional batch.
struct Batch<'a> {
    producer: (i64, i16),
    sequence: i32,
    /// The transactional id and the `Produce` version that says the client's transaction version: 11 for version 1,
    /// 12 for version 2.
    txn: Option<(&'a str, i16)>,
}

/// Why one request got no answer.
enum Miss {
    /// Never sent: no connection, or the sign-in failed.
    NotSent,
    /// Sent, and the answer did not come.
    Lost,
}

/// A small idempotent Kafka producer and consumer; see the module documentation.
pub struct Client<R: Runtime> {
    rt: R,
    config: Config,
    conns: BTreeMap<String, <R as Net>::Conn>,
    /// Broker id to `host:port`, from the last `Metadata`.
    brokers: BTreeMap<i32, String>,
    /// `(topic, partition)` to its leader and leader epoch.
    leaders: BTreeMap<(String, i32), (i32, i32)>,
    /// Topics to ask `Metadata` about.
    topics: Vec<String>,
    /// The producer id and epoch, once handed out.
    producer: Option<(i64, i16)>,
    /// The id held before the last one was given up, offered to `InitProducerId` (KIP-360).
    held: Option<(i64, i16)>,
    /// The next sequence per `(topic, partition)`.
    sequences: BTreeMap<(String, i32), i32>,
    correlation_id: i32,
    /// Which broker a metadata request goes to next.
    turn: usize,
    stats: Stats,
}

impl<R: Runtime> std::fmt::Debug for Client<R> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Client")
            .field("config", &self.config)
            .field("brokers", &self.brokers)
            .field("leaders", &self.leaders)
            .field("producer", &self.producer)
            .field("stats", &self.stats)
            .finish_non_exhaustive()
    }
}

impl<R: Runtime> Client<R> {
    /// A client for the brokers of `config`. It connects lazily: the first call opens a connection and signs in.
    pub fn connect(rt: R, config: Config) -> Client<R> {
        let turn = rt.below(config.bootstrap.len().max(1) as u64) as usize;
        Client {
            rt,
            config,
            conns: BTreeMap::new(),
            brokers: BTreeMap::new(),
            leaders: BTreeMap::new(),
            topics: Vec::new(),
            producer: None,
            held: None,
            sequences: BTreeMap::new(),
            correlation_id: 0,
            turn,
            stats: Stats::default(),
        }
    }

    /// What the client saw so far.
    pub fn stats(&self) -> &Stats {
        &self.stats
    }

    /// Produces `values` as one batch to `partition` of `topic` with `acks=all`, idempotently: the same batch, with
    /// the same sequence, is sent again after a lost answer or a retriable refusal until it is answered or
    /// `retry_for` runs out. The offset of its first record.
    ///
    /// When the produce fails, the client gives up its producer id and asks for another one on the next produce,
    /// as Kafka's clients do after a batch whose outcome they do not know.
    pub async fn produce(&mut self, topic: &str, partition: i32, values: &[Bytes]) -> Result<i64, KafkaError> {
        let deadline = self.rt.now() + self.config.retry_for;
        self.know(topic);
        let result = self.produce_until(deadline, topic, partition, values).await;
        if result.is_err() {
            self.held = self.producer.take().or(self.held);
            self.sequences.clear();
        }
        result
    }

    async fn produce_until(
        &mut self,
        deadline: lotse_rt::Instant,
        topic: &str,
        partition: i32,
        values: &[Bytes],
    ) -> Result<i64, KafkaError> {
        let producer = self.producer_id(deadline).await?;
        let key = (topic.to_string(), partition);
        let sequence = self.sequences.get(&key).copied().unwrap_or(0);
        let offset =
            self.send_batch(deadline, topic, partition, values, Batch { producer, sequence, txn: None }).await?;
        self.sequences.insert(key, sequence.wrapping_add(values.len() as i32));
        Ok(offset)
    }

    /// Sends `values` as one batch of `batch`'s producer, sequence and transaction to `partition` of `topic` with
    /// `acks=all`, the same batch again after a lost answer or a retriable refusal until it is answered or
    /// `deadline` passes: `Produce` v9, or for a transactional batch the version its transaction names (11 for Kafka's
    /// transaction version 1, 12 for version 2, where `CONCURRENT_TRANSACTIONS` is asked again as Kafka's producer
    /// does). The offset of its first record.
    async fn send_batch(
        &mut self,
        deadline: lotse_rt::Instant,
        topic: &str,
        partition: i32,
        values: &[Bytes],
        batch: Batch<'_>,
    ) -> Result<i64, KafkaError> {
        let Batch { producer: (id, epoch), sequence, txn } = batch;
        let key = (topic.to_string(), partition);
        let now = self.rt.unix_time().as_millis() as i64;
        let records: Vec<NewRecord<'_>> = values.iter().map(|v| (now, None, Some(v.as_ref()))).collect();
        let attributes = if txn.is_some() { TRANSACTIONAL } else { 0 };
        let batch = record_batch_with(&records, (id, epoch, sequence), attributes);
        let version = txn.map_or(9, |(_, v)| v);
        let req = ProduceRequest {
            transactional_id: txn.map(|(id, _)| id.to_string()),
            acks: -1,
            timeout_ms: self.config.produce_timeout.as_millis() as i32,
            topic_data: vec![TopicProduceData {
                name: topic.into(),
                partition_data: vec![PartitionProduceData {
                    index: partition,
                    records: Some(batch),
                    ..Default::default()
                }],
                ..Default::default()
            }],
            ..Default::default()
        };
        let (mut maybe_written, mut last, mut after_append) = (false, None, false);
        while self.rt.now() < deadline {
            let Some(addr) = self.leader(topic, partition).await else {
                self.rt.sleep(self.config.backoff).await;
                continue;
            };
            let answer: Result<ProduceResponse, Miss> =
                self.call(&addr, ProduceRequest::API_KEY, version, true, &req).await;
            let resp = match answer {
                Ok(r) => r,
                Err(miss) => {
                    maybe_written |= matches!(miss, Miss::Lost);
                    self.leaders.remove(&key);
                    self.rt.sleep(self.config.backoff).await;
                    continue;
                }
            };
            let Some(p) = resp.responses.first().and_then(|t| t.partition_responses.first()) else {
                return Err(KafkaError::Wire("a produce answer without its partition".into()));
            };
            *self.stats.produce_codes.entry(p.error_code).or_default() += 1;
            last = Some(p.error_code);
            match p.error_code {
                code::NONE => {
                    if after_append {
                        self.stats.acked_after_append_refusal += 1;
                    }
                    return Ok(p.base_offset);
                }
                code::NOT_LEADER_OR_FOLLOWER | code::LEADER_NOT_AVAILABLE | code::UNKNOWN_TOPIC_OR_PARTITION => {
                    self.leaders.remove(&key);
                }
                code::NOT_ENOUGH_REPLICAS | code::KAFKA_STORAGE_ERROR | code::THROTTLING_QUOTA_EXCEEDED => {}
                code::CONCURRENT_TRANSACTIONS if version >= 12 => {}
                // Both may have written the batch: sent again, it is the duplicate, answered with its offset.
                code::REQUEST_TIMED_OUT => maybe_written = true,
                code::NOT_ENOUGH_REPLICAS_AFTER_APPEND => {
                    maybe_written = true;
                    after_append = true;
                }
                code => return Err(KafkaError::Refused { code, maybe_written }),
            }
            self.rt.sleep(self.config.backoff).await;
        }
        Err(KafkaError::GaveUp { last, maybe_written })
    }

    /// One fetch of `partition` of `topic` from `offset` at its leader, read_uncommitted, retried until a leader
    /// answers.
    pub async fn fetch_raw(&mut self, topic: &str, partition: i32, offset: i64) -> Result<Fetched, KafkaError> {
        self.fetch_isolated(topic, partition, offset, 0).await
    }

    /// One read_committed fetch of `partition` of `topic` from `offset` at its leader, as [`Client::fetch_raw`]: the
    /// answer's batches up to its last stable offset, with the aborted transactions it lists.
    pub async fn fetch_committed_raw(
        &mut self,
        topic: &str,
        partition: i32,
        offset: i64,
    ) -> Result<Fetched, KafkaError> {
        self.fetch_isolated(topic, partition, offset, 1).await
    }

    /// One fetch at `isolation_level` (0 read_uncommitted, 1 read_committed), as [`Client::fetch_raw`].
    async fn fetch_isolated(
        &mut self,
        topic: &str,
        partition: i32,
        offset: i64,
        isolation_level: i8,
    ) -> Result<Fetched, KafkaError> {
        let deadline = self.rt.now() + self.config.retry_for;
        self.know(topic);
        let key = (topic.to_string(), partition);
        let mut last = None;
        while self.rt.now() < deadline {
            let Some(addr) = self.leader(topic, partition).await else {
                self.rt.sleep(self.config.backoff).await;
                continue;
            };
            let epoch = self.leaders.get(&key).map_or(-1, |(_, e)| *e);
            let req = FetchRequest {
                max_wait_ms: 0,
                min_bytes: 1,
                max_bytes: 50 << 20,
                isolation_level,
                topics: vec![FetchTopic {
                    topic: topic.into(),
                    partitions: vec![FetchPartition {
                        partition,
                        current_leader_epoch: epoch,
                        fetch_offset: offset,
                        partition_max_bytes: 1 << 20,
                        ..Default::default()
                    }],
                    ..Default::default()
                }],
                ..Default::default()
            };
            let resp: FetchResponse = match self.call(&addr, FetchRequest::API_KEY, 12, true, &req).await {
                Ok(r) => r,
                Err(_) => {
                    self.leaders.remove(&key);
                    self.rt.sleep(self.config.backoff).await;
                    continue;
                }
            };
            let Some(p) = resp.responses.first().and_then(|t| t.partitions.first()) else {
                return Err(KafkaError::Wire(format!(
                    "a fetch answer without its partition: error {}",
                    resp.error_code
                )));
            };
            *self.stats.fetch_codes.entry(p.error_code).or_default() += 1;
            last = Some(p.error_code);
            match p.error_code {
                code::NONE => {
                    return Ok(Fetched {
                        high_watermark: p.high_watermark,
                        last_stable_offset: p.last_stable_offset,
                        log_start_offset: p.log_start_offset,
                        aborted_transactions: p
                            .aborted_transactions
                            .as_ref()
                            .map(|a| a.iter().map(|a| (a.producer_id, a.first_offset)).collect()),
                        records: p.records.clone().unwrap_or_default(),
                    });
                }
                code::NOT_LEADER_OR_FOLLOWER
                | code::LEADER_NOT_AVAILABLE
                | code::UNKNOWN_TOPIC_OR_PARTITION
                | code::FENCED_LEADER_EPOCH
                | code::UNKNOWN_LEADER_EPOCH => {
                    self.leaders.remove(&key);
                }
                code::KAFKA_STORAGE_ERROR | code::THROTTLING_QUOTA_EXCEEDED => {}
                code => return Err(KafkaError::Refused { code, maybe_written: false }),
            }
            self.rt.sleep(self.config.backoff).await;
        }
        Err(KafkaError::GaveUp { last, maybe_written: false })
    }

    /// The records of one fetch of `partition` of `topic` from `offset`; the batches must be uncompressed.
    pub async fn fetch(&mut self, topic: &str, partition: i32, offset: i64) -> Result<Vec<KafkaRecord>, KafkaError> {
        let f = self.fetch_raw(topic, partition, offset).await?;
        records_of(&f.records)
    }

    /// The records of one read_committed fetch of `partition` of `topic` from `offset`, as Kafka's consumer reads
    /// them: a producer's transactional batches from an aborted transaction's first offset up to that producer's
    /// abort marker are dropped, and every control batch; the batches must be uncompressed. It is one fetch, which
    /// ends at a segment boundary: a caller that wants more fetches again from after the last batch.
    pub async fn fetch_committed(
        &mut self,
        topic: &str,
        partition: i32,
        offset: i64,
    ) -> Result<Vec<KafkaRecord>, KafkaError> {
        let f = self.fetch_isolated(topic, partition, offset, 1).await?;
        committed_records_of(&f.records, f.aborted_transactions.as_deref().unwrap_or_default())
    }

    /// Kafka's `DeleteRecords` at `version` (0 to 2) of `partition` of `topic` below `offset` (−1 for the high
    /// watermark), as Kafka's admin client sends it: to the partition's leader, again after a lost answer or one
    /// that names another leader (a delete sent twice deletes once), until `retry_for` runs out. The partition's
    /// answer as it came, whatever its code.
    pub async fn delete_records(
        &mut self,
        version: i16,
        topic: &str,
        partition: i32,
        offset: i64,
    ) -> Result<DeleteRecordsPartitionResult, KafkaError> {
        let deadline = self.rt.now() + self.config.retry_for;
        self.know(topic);
        let key = (topic.to_string(), partition);
        let req = DeleteRecordsRequest {
            topics: vec![DeleteRecordsTopic {
                name: topic.into(),
                partitions: vec![DeleteRecordsPartition { partition_index: partition, offset, ..Default::default() }],
                ..Default::default()
            }],
            timeout_ms: 30_000,
            ..Default::default()
        };
        let flexible = version >= DeleteRecordsRequest::FLEXIBLE_FROM;
        let mut last = None;
        while self.rt.now() < deadline {
            let Some(addr) = self.leader(topic, partition).await else {
                self.rt.sleep(self.config.backoff).await;
                continue;
            };
            let resp: DeleteRecordsResponse =
                match self.call(&addr, DeleteRecordsRequest::API_KEY, version, flexible, &req).await {
                    Ok(r) => r,
                    Err(_) => {
                        self.leaders.remove(&key);
                        self.rt.sleep(self.config.backoff).await;
                        continue;
                    }
                };
            let Some(p) = resp.topics.first().and_then(|t| t.partitions.first()) else {
                return Err(KafkaError::Wire("a DeleteRecords answer without its partition".into()));
            };
            last = Some(p.error_code);
            match p.error_code {
                code::NOT_LEADER_OR_FOLLOWER | code::LEADER_NOT_AVAILABLE | code::REQUEST_TIMED_OUT => {
                    self.leaders.remove(&key);
                }
                _ => return Ok(p.clone()),
            }
            self.rt.sleep(self.config.backoff).await;
        }
        Err(KafkaError::GaveUp { last, maybe_written: last.is_some() })
    }

    fn know(&mut self, topic: &str) {
        if !self.topics.iter().any(|t| t == topic) {
            self.topics.push(topic.to_string());
        }
    }

    /// Kafka's `CreateAcls` of `creations` at `version` (1 to 3), as an admin client sends it: to any broker, again
    /// to the next one after a lost answer until one answers or `retry_for` runs out. The answer as it came, a code
    /// per creation. Sending a create again is safe: an ACL created twice is one ACL.
    pub async fn create_acls(
        &mut self,
        version: i16,
        creations: Vec<AclCreation>,
    ) -> Result<CreateAclsResponse, KafkaError> {
        let req = CreateAclsRequest { creations, ..Default::default() };
        self.admin(CreateAclsRequest::API_KEY, version, version >= CreateAclsRequest::FLEXIBLE_FROM, &req).await
    }

    /// Kafka's `DescribeAcls` of `filter` at `version` (1 to 3), sent as [`Client::create_acls`] is.
    pub async fn describe_acls(
        &mut self,
        version: i16,
        filter: DescribeAclsRequest,
    ) -> Result<DescribeAclsResponse, KafkaError> {
        self.admin(DescribeAclsRequest::API_KEY, version, version >= DescribeAclsRequest::FLEXIBLE_FROM, &filter).await
    }

    /// Kafka's `DeleteAcls` of `filters` at `version` (1 to 3), sent as [`Client::create_acls`] is; an answer to a
    /// delete sent again after a lost one names only what that second delete removed.
    pub async fn delete_acls(
        &mut self,
        version: i16,
        filters: Vec<DeleteAclsFilter>,
    ) -> Result<DeleteAclsResponse, KafkaError> {
        let req = DeleteAclsRequest { filters, ..Default::default() };
        self.admin(DeleteAclsRequest::API_KEY, version, version >= DeleteAclsRequest::FLEXIBLE_FROM, &req).await
    }

    /// Kafka's `DescribeUserScramCredentials` (version 0) of `users`, every user for `None`, sent as
    /// [`Client::create_acls`] is.
    pub async fn describe_user_scram_credentials(
        &mut self,
        users: Option<Vec<String>>,
    ) -> Result<DescribeUserScramCredentialsResponse, KafkaError> {
        let users = users.map(|u| u.into_iter().map(|name| UserName { name, ..Default::default() }).collect());
        let req = DescribeUserScramCredentialsRequest { users, ..Default::default() };
        self.admin(DescribeUserScramCredentialsRequest::API_KEY, 0, true, &req).await
    }

    /// Kafka's `AlterUserScramCredentials` (version 0) of `deletions` and `upsertions`, sent as
    /// [`Client::create_acls`] is; [`scram_upsertion`] makes an upsertion as Kafka's admin client does.
    pub async fn alter_user_scram_credentials(
        &mut self,
        deletions: Vec<ScramCredentialDeletion>,
        upsertions: Vec<ScramCredentialUpsertion>,
    ) -> Result<AlterUserScramCredentialsResponse, KafkaError> {
        let req = AlterUserScramCredentialsRequest { deletions, upsertions, ..Default::default() };
        self.admin(AlterUserScramCredentialsRequest::API_KEY, 0, true, &req).await
    }

    /// Kafka's `CreateDelegationToken` at `version` (1 to 3) for `owner` (Kafka's principal type and name; from
    /// version 3, `None` for the client itself), with `renewers` and `max_lifetime_ms`, sent as
    /// [`Client::create_acls`] is.
    pub async fn create_delegation_token(
        &mut self,
        version: i16,
        owner: Option<(&str, &str)>,
        renewers: Vec<(&str, &str)>,
        max_lifetime_ms: i64,
    ) -> Result<CreateDelegationTokenResponse, KafkaError> {
        // Before version 3 the owner fields are not sent and keep their defaults.
        let blank = CreateDelegationTokenRequest::default();
        let (owner_principal_type, owner_principal_name) = match owner {
            Some((t, n)) => (Some(t.to_string()), Some(n.to_string())),
            None if version >= 3 => (None, None),
            None => (blank.owner_principal_type, blank.owner_principal_name),
        };
        let req = CreateDelegationTokenRequest {
            owner_principal_type,
            owner_principal_name,
            renewers: renewers
                .into_iter()
                .map(|(t, n)| CreatableRenewers {
                    principal_type: t.into(),
                    principal_name: n.into(),
                    ..Default::default()
                })
                .collect(),
            max_lifetime_ms,
            ..Default::default()
        };
        let flexible = version >= CreateDelegationTokenRequest::FLEXIBLE_FROM;
        self.admin(CreateDelegationTokenRequest::API_KEY, version, flexible, &req).await
    }

    /// Kafka's `RenewDelegationToken` at `version` (1 or 2) of the token whose HMAC is `hmac`.
    pub async fn renew_delegation_token(
        &mut self,
        version: i16,
        hmac: &[u8],
        renew_period_ms: i64,
    ) -> Result<RenewDelegationTokenResponse, KafkaError> {
        let req =
            RenewDelegationTokenRequest { hmac: Bytes::copy_from_slice(hmac), renew_period_ms, ..Default::default() };
        let flexible = version >= RenewDelegationTokenRequest::FLEXIBLE_FROM;
        self.admin(RenewDelegationTokenRequest::API_KEY, version, flexible, &req).await
    }

    /// Kafka's `ExpireDelegationToken` at `version` (1 or 2) of the token whose HMAC is `hmac`.
    pub async fn expire_delegation_token(
        &mut self,
        version: i16,
        hmac: &[u8],
        expiry_time_period_ms: i64,
    ) -> Result<ExpireDelegationTokenResponse, KafkaError> {
        let req = ExpireDelegationTokenRequest {
            hmac: Bytes::copy_from_slice(hmac),
            expiry_time_period_ms,
            ..Default::default()
        };
        let flexible = version >= ExpireDelegationTokenRequest::FLEXIBLE_FROM;
        self.admin(ExpireDelegationTokenRequest::API_KEY, version, flexible, &req).await
    }

    /// Kafka's `DescribeDelegationToken` at `version` (1 to 3) of `owners` (Kafka's principal type and name),
    /// every owner for `None`.
    pub async fn describe_delegation_token(
        &mut self,
        version: i16,
        owners: Option<Vec<(&str, &str)>>,
    ) -> Result<DescribeDelegationTokenResponse, KafkaError> {
        let owners = owners.map(|o| {
            o.into_iter()
                .map(|(t, n)| DescribeDelegationTokenOwner {
                    principal_type: t.into(),
                    principal_name: n.into(),
                    ..Default::default()
                })
                .collect()
        });
        let req = DescribeDelegationTokenRequest { owners, ..Default::default() };
        let flexible = version >= DescribeDelegationTokenRequest::FLEXIBLE_FROM;
        self.admin(DescribeDelegationTokenRequest::API_KEY, version, flexible, &req).await
    }

    /// Kafka's `DescribeClientQuotas` of `components` at `version` (0 or 1), sent as [`Client::create_acls`] is.
    pub async fn describe_client_quotas(
        &mut self,
        version: i16,
        components: Vec<ComponentData>,
        strict: bool,
    ) -> Result<DescribeClientQuotasResponse, KafkaError> {
        let req = DescribeClientQuotasRequest { components, strict, ..Default::default() };
        let flexible = version >= DescribeClientQuotasRequest::FLEXIBLE_FROM;
        self.admin(DescribeClientQuotasRequest::API_KEY, version, flexible, &req).await
    }

    /// Kafka's `AlterClientQuotas` of `entries` at `version` (0 or 1), sent as [`Client::create_acls`] is;
    /// [`quota_entry`] makes an entry.
    pub async fn alter_client_quotas(
        &mut self,
        version: i16,
        entries: Vec<QuotaEntry>,
        validate_only: bool,
    ) -> Result<AlterClientQuotasResponse, KafkaError> {
        let req = AlterClientQuotasRequest { entries, validate_only, ..Default::default() };
        let flexible = version >= AlterClientQuotasRequest::FLEXIBLE_FROM;
        self.admin(AlterClientQuotasRequest::API_KEY, version, flexible, &req).await
    }

    /// Kafka's `ElectLeaders` at `version` (0 to 2) of `election_type` (0 preferred, 1 unclean; version 0 sends
    /// none) for `topics` and their partitions, `None` for every partition, sent as [`Client::create_acls`] is.
    pub async fn elect_leaders(
        &mut self,
        version: i16,
        election_type: i8,
        topics: Option<Vec<(&str, Vec<i32>)>>,
    ) -> Result<ElectLeadersResponse, KafkaError> {
        let topic_partitions = topics.map(|t| {
            t.into_iter()
                .map(|(topic, partitions)| ElectTopicPartitions {
                    topic: topic.to_string(),
                    partitions,
                    ..Default::default()
                })
                .collect()
        });
        let req = ElectLeadersRequest { election_type, topic_partitions, timeout_ms: 60_000, ..Default::default() };
        let flexible = version >= ElectLeadersRequest::FLEXIBLE_FROM;
        self.admin(ElectLeadersRequest::API_KEY, version, flexible, &req).await
    }

    /// Kafka's `AlterPartitionReassignments` at `version` (0 or 1): each topic's partitions with the brokers to place
    /// them on, `None` to cancel, sent as [`Client::create_acls`] is. `allow_factor_change` is sent from version 1.
    pub async fn alter_partition_reassignments(
        &mut self,
        version: i16,
        allow_factor_change: bool,
        topics: Vec<(&str, Vec<Reassignment>)>,
    ) -> Result<AlterPartitionReassignmentsResponse, KafkaError> {
        let topics = topics
            .into_iter()
            .map(|(name, partitions)| ReassignableTopic {
                name: name.to_string(),
                partitions: partitions
                    .into_iter()
                    .map(|(partition_index, replicas)| ReassignablePartition {
                        partition_index,
                        replicas,
                        ..Default::default()
                    })
                    .collect(),
                ..Default::default()
            })
            .collect();
        let req = AlterPartitionReassignmentsRequest {
            timeout_ms: 60_000,
            allow_replication_factor_change: allow_factor_change,
            topics,
            ..Default::default()
        };
        let flexible = version >= AlterPartitionReassignmentsRequest::FLEXIBLE_FROM;
        self.admin(AlterPartitionReassignmentsRequest::API_KEY, version, flexible, &req).await
    }

    /// Kafka's `ListPartitionReassignments` (version 0) of `topics` and their partitions, `None` for all, sent as
    /// [`Client::create_acls`] is.
    pub async fn list_partition_reassignments(
        &mut self,
        topics: Option<Vec<(&str, Vec<i32>)>>,
    ) -> Result<ListPartitionReassignmentsResponse, KafkaError> {
        let topics = topics.map(|t| {
            t.into_iter()
                .map(|(name, partition_indexes)| ListPartitionReassignmentsTopics {
                    name: name.to_string(),
                    partition_indexes,
                    ..Default::default()
                })
                .collect()
        });
        let req = ListPartitionReassignmentsRequest { timeout_ms: 60_000, topics, ..Default::default() };
        // Flexible from its only version, 0.
        self.admin(ListPartitionReassignmentsRequest::API_KEY, 0, true, &req).await
    }

    /// Kafka's `DescribeProducers` (version 0) of `partition` of `topic`, as Kafka's admin client sends it: to the
    /// partition's leader, again after a lost answer or one that names another leader, until `retry_for` runs out.
    /// The partition's answer as it came, whatever its code.
    pub async fn describe_producers(&mut self, topic: &str, partition: i32) -> Result<DescribedProducers, KafkaError> {
        let deadline = self.rt.now() + self.config.retry_for;
        self.know(topic);
        let key = (topic.to_string(), partition);
        let req = DescribeProducersRequest {
            topics: vec![DescribeProducersTopic {
                name: topic.into(),
                partition_indexes: vec![partition],
                ..Default::default()
            }],
            ..Default::default()
        };
        let mut last = None;
        while self.rt.now() < deadline {
            let Some(addr) = self.leader(topic, partition).await else {
                self.rt.sleep(self.config.backoff).await;
                continue;
            };
            let Ok(resp) = self
                .call::<_, DescribeProducersResponse>(&addr, DescribeProducersRequest::API_KEY, 0, true, &req)
                .await
            else {
                self.leaders.remove(&key);
                self.rt.sleep(self.config.backoff).await;
                continue;
            };
            let Some(p) = resp.topics.first().and_then(|t| t.partitions.first()) else {
                return Err(KafkaError::Wire("a DescribeProducers answer without its partition".into()));
            };
            last = Some(p.error_code);
            match p.error_code {
                code::NOT_LEADER_OR_FOLLOWER | code::LEADER_NOT_AVAILABLE => {
                    self.leaders.remove(&key);
                }
                _ => return Ok(p.clone()),
            }
            self.rt.sleep(self.config.backoff).await;
        }
        Err(KafkaError::GaveUp { last, maybe_written: false })
    }

    /// Kafka's `DescribeTransactions` (version 0) of one transactional id, as Kafka's admin client sends it: to the
    /// brokers in turn until the coordinator answers (any code but `NOT_COORDINATOR`, `COORDINATOR_NOT_AVAILABLE` and
    /// `COORDINATOR_LOAD_IN_PROGRESS`), or `retry_for` runs out. The id's answer as it came.
    pub async fn describe_transaction(&mut self, transactional_id: &str) -> Result<DescribedTransaction, KafkaError> {
        let deadline = self.rt.now() + self.config.retry_for;
        let req =
            DescribeTransactionsRequest { transactional_ids: vec![transactional_id.into()], ..Default::default() };
        let mut last = None;
        // Every broker, not only those it was given to start with.
        self.refresh().await;
        while self.rt.now() < deadline {
            let addr = self.next_broker();
            if let Ok(resp) = self
                .call::<_, DescribeTransactionsResponse>(&addr, DescribeTransactionsRequest::API_KEY, 0, true, &req)
                .await
            {
                let Some(t) = resp.transaction_states.into_iter().next() else {
                    return Err(KafkaError::Wire("a DescribeTransactions answer without its id".into()));
                };
                last = Some(t.error_code);
                if !matches!(
                    t.error_code,
                    code::NOT_COORDINATOR | code::COORDINATOR_NOT_AVAILABLE | code::COORDINATOR_LOAD_IN_PROGRESS
                ) {
                    return Ok(t);
                }
            }
            self.rt.sleep(self.config.backoff).await;
        }
        Err(KafkaError::GaveUp { last, maybe_written: false })
    }

    /// Kafka's `ListTransactions` at `version` (0 to 2) with the filters of `req`, as Kafka's admin client sends it:
    /// to every broker it knows, each until it answers without `COORDINATOR_LOAD_IN_PROGRESS` or `retry_for` runs
    /// out, every listing put together; the first error any broker answered with fails the call.
    pub async fn list_transactions(
        &mut self,
        version: i16,
        req: ListTransactionsRequest,
    ) -> Result<Vec<ListedTransaction>, KafkaError> {
        let deadline = self.rt.now() + self.config.retry_for;
        self.refresh().await;
        let brokers: Vec<String> = self.brokers.values().cloned().collect();
        let mut listed = Vec::new();
        for addr in brokers {
            let mut last = None;
            loop {
                if self.rt.now() >= deadline {
                    return Err(KafkaError::GaveUp { last, maybe_written: false });
                }
                match self
                    .call::<_, ListTransactionsResponse>(&addr, ListTransactionsRequest::API_KEY, version, true, &req)
                    .await
                {
                    Ok(r) if r.error_code == code::NONE => {
                        listed.extend(r.transaction_states);
                        break;
                    }
                    Ok(r) if r.error_code == code::COORDINATOR_LOAD_IN_PROGRESS => last = Some(r.error_code),
                    Ok(r) => return Err(KafkaError::GaveUp { last: Some(r.error_code), maybe_written: false }),
                    Err(_) => {}
                }
                self.rt.sleep(self.config.backoff).await;
            }
        }
        listed.sort_by(|a, b| a.transactional_id.cmp(&b.transactional_id));
        Ok(listed)
    }

    /// Kafka's `DescribeLogDirs` at `version` (1 to 5) of every partition, sent to each broker the client knows, as
    /// Kafka's admin client sends it; each broker's answer by node id.
    pub async fn describe_log_dirs(
        &mut self,
        version: i16,
    ) -> Result<BTreeMap<i32, (i16, Vec<DescribeLogDirsResult>)>, KafkaError> {
        self.refresh().await;
        let brokers: Vec<(i32, String)> = self.brokers.iter().map(|(id, a)| (*id, a.clone())).collect();
        let req = DescribeLogDirsRequest { topics: None, ..Default::default() };
        let flexible = version >= DescribeLogDirsRequest::FLEXIBLE_FROM;
        let mut out = BTreeMap::new();
        for (node, addr) in brokers {
            let deadline = self.rt.now() + self.config.retry_for;
            loop {
                if self.rt.now() >= deadline {
                    return Err(KafkaError::GaveUp { last: None, maybe_written: false });
                }
                if let Ok(r) = self
                    .call::<_, DescribeLogDirsResponse>(&addr, DescribeLogDirsRequest::API_KEY, version, flexible, &req)
                    .await
                {
                    out.insert(node, (r.error_code, r.results));
                    break;
                }
                self.rt.sleep(self.config.backoff).await;
            }
        }
        Ok(out)
    }

    /// One admin request to the brokers in turn until one answers or `retry_for` runs out.
    async fn admin<Q: Encode, A: Decode>(
        &mut self,
        api_key: i16,
        version: i16,
        flexible: bool,
        body: &Q,
    ) -> Result<A, KafkaError> {
        let deadline = self.rt.now() + self.config.retry_for;
        let mut maybe_written = false;
        while self.rt.now() < deadline {
            let addr = self.next_broker();
            match self.call::<_, A>(&addr, api_key, version, flexible, body).await {
                Ok(answer) => return Ok(answer),
                Err(Miss::Lost) => maybe_written = true,
                Err(Miss::NotSent) => {}
            }
            self.rt.sleep(self.config.backoff).await;
        }
        Err(KafkaError::GaveUp { last: None, maybe_written })
    }

    /// The producer id, asked for when the client holds none.
    async fn producer_id(&mut self, deadline: lotse_rt::Instant) -> Result<(i64, i16), KafkaError> {
        if let Some(p) = self.producer {
            return Ok(p);
        }
        let mut last = None;
        while self.rt.now() < deadline {
            let addr = self.next_broker();
            let (producer_id, producer_epoch) = self.held.unwrap_or((-1, -1));
            let req = InitProducerIdRequest {
                transactional_id: None,
                transaction_timeout_ms: 60_000,
                producer_id,
                producer_epoch,
                ..Default::default()
            };
            if let Ok(r) =
                self.call::<_, InitProducerIdResponse>(&addr, InitProducerIdRequest::API_KEY, 4, true, &req).await
            {
                last = Some(r.error_code);
                if r.error_code == code::NONE {
                    self.producer = Some((r.producer_id, r.producer_epoch));
                    self.held = None;
                    return Ok((r.producer_id, r.producer_epoch));
                }
            }
            self.rt.sleep(self.config.backoff).await;
        }
        Err(KafkaError::GaveUp { last, maybe_written: false })
    }

    /// The address of the leader of `partition` of `topic`, from `Metadata` when the client does not know it.
    async fn leader(&mut self, topic: &str, partition: i32) -> Option<String> {
        let key = (topic.to_string(), partition);
        if !self.leaders.contains_key(&key) {
            self.refresh().await;
        }
        let (leader, _) = self.leaders.get(&key)?;
        self.brokers.get(leader).cloned()
    }

    /// The next broker to ask for metadata or a producer id: the known brokers and the bootstrap list in turn.
    fn next_broker(&mut self) -> String {
        let mut all: Vec<String> = self.brokers.values().cloned().collect();
        for b in &self.config.bootstrap {
            if !all.contains(b) {
                all.push(b.clone());
            }
        }
        self.turn = self.turn.wrapping_add(1);
        all[self.turn % all.len()].clone()
    }

    /// Asks one broker for `Metadata` of the topics the client knows and takes in the leaders it names.
    async fn refresh(&mut self) {
        let addr = self.next_broker();
        let req = MetadataRequest {
            topics: Some(
                self.topics
                    .iter()
                    .map(|t| MetadataRequestTopic { name: Some(t.clone()), ..Default::default() })
                    .collect(),
            ),
            allow_auto_topic_creation: false,
            ..Default::default()
        };
        let Ok(m) = self.call::<_, MetadataResponse>(&addr, MetadataRequest::API_KEY, 12, true, &req).await else {
            return;
        };
        for b in &m.brokers {
            self.brokers.insert(b.node_id, format!("{}:{}", b.host, b.port));
        }
        for t in &m.topics {
            let Some(name) = &t.name else { continue };
            for p in &t.partitions {
                let key = (name.clone(), p.partition_index);
                if t.error_code == code::NONE && p.error_code == code::NONE && p.leader_id >= 0 {
                    self.leaders.insert(key, (p.leader_id, p.leader_epoch));
                } else {
                    self.leaders.remove(&key);
                }
            }
        }
    }

    /// Sends one request to `addr` and waits for its answer; a connection that fails or times out is dropped, so
    /// a late answer never meets a later request.
    async fn call<Q: Encode, A: Decode>(
        &mut self,
        addr: &str,
        api_key: i16,
        version: i16,
        flexible: bool,
        body: &Q,
    ) -> Result<A, Miss> {
        let conn = match self.conns.remove(addr) {
            Some(c) => c,
            None => self.open(addr).await.ok_or(Miss::NotSent)?,
        };
        self.correlation_id = self.correlation_id.wrapping_add(1);
        let id = self.correlation_id;
        let frame = encode_request(api_key, version, id, flexible, body);
        let rt = self.rt.clone();
        let exchange = async {
            conn.send(frame).await?;
            match conn.recv().await? {
                Some(f) => Ok(f),
                None => Err(io::Error::new(io::ErrorKind::ConnectionAborted, "closed")),
            }
        };
        match within(&rt, self.config.request_timeout, exchange).await {
            Some(Ok(frame)) => match decode_answer::<A>(frame, id, version, flexible) {
                Ok(a) => {
                    self.conns.insert(addr.to_string(), conn);
                    Ok(a)
                }
                Err(_) => {
                    self.stats.lost += 1;
                    Err(Miss::Lost)
                }
            },
            _ => {
                self.stats.lost += 1;
                Err(Miss::Lost)
            }
        }
    }

    /// A new connection to `addr`, signed in.
    async fn open(&mut self, addr: &str) -> Option<<R as Net>::Conn> {
        let rt = self.rt.clone();
        let conn = within(&rt, self.config.request_timeout, rt.connect(addr, Link::Client)).await?.ok()?;
        let nonce = format!("{:016x}{:016x}", rt.next_u64(), rt.next_u64());
        let (user, password) = (self.config.user.clone(), self.config.password.clone());
        let token = self.config.token_auth;
        let signing = sign_in_as(&conn, ScramHash::Sha512, &user, &password, &nonce, token);
        let signed = within(&rt, self.config.request_timeout, signing).await?;
        matches!(signed, Ok(r) if r.error_code == code::NONE).then_some(conn)
    }
}

/// Runs `f` for at most `d`: its output, or `None` when the time ran out first.
async fn within<C: Clock, T>(clock: &C, d: Duration, f: impl Future<Output = T>) -> Option<T> {
    let mut f = std::pin::pin!(f);
    let mut wait = std::pin::pin!(clock.sleep(d));
    std::future::poll_fn(|cx| {
        if let Poll::Ready(v) = f.as_mut().poll(cx) {
            return Poll::Ready(Some(v));
        }
        wait.as_mut().poll(cx).map(|()| None)
    })
    .await
}

/// A request frame as a Kafka client writes it: header v1 (API key, version, correlation id, client id `test`),
/// header v2 (with tagged fields) when `flexible`, then the body.
pub fn encode_request(api_key: i16, version: i16, correlation_id: i32, flexible: bool, body: &impl Encode) -> Bytes {
    let mut out = BytesMut::new();
    out.put_i16(api_key);
    out.put_i16(version);
    out.put_i32(correlation_id);
    out.put_i16(4);
    out.put_slice(b"test");
    if flexible {
        out.put_u8(0);
    }
    body.encode(&mut out, version);
    out.freeze()
}

/// Reads an answer to `correlation_id` from `frame`; `tagged` when its header has tagged fields (a flexible
/// version of any API but `ApiVersions`). The whole frame must be the answer.
pub fn decode_answer<T: Decode>(
    mut frame: Bytes,
    correlation_id: i32,
    version: i16,
    tagged: bool,
) -> Result<T, KafkaError> {
    if frame.len() < 4 {
        return Err(KafkaError::Wire("an answer shorter than its header".into()));
    }
    let got = i32::from_be_bytes(frame[..4].try_into().expect("four bytes"));
    if got != correlation_id {
        return Err(KafkaError::Wire(format!("the answer names request {got}, not {correlation_id}")));
    }
    let _ = frame.split_to(4);
    if tagged {
        if frame.is_empty() || frame[0] != 0 {
            return Err(KafkaError::Wire("tagged fields in an answer's header".into()));
        }
        let _ = frame.split_to(1);
    }
    let decoded = T::decode(&mut frame, version)?;
    if !frame.is_empty() {
        return Err(KafkaError::Wire(format!("{} bytes after the answer", frame.len())));
    }
    Ok(decoded)
}

/// Signs in on `conn` with SCRAM-SHA-512 over `SaslHandshake` v1 and `SaslAuthenticate` v2, with correlation ids
/// 1 to 3: the last `SaslAuthenticate` answer, after checking that the broker proved it knows the credential.
pub async fn sign_in<C: Conn>(
    conn: &C,
    user: &str,
    password: &str,
    nonce: &str,
) -> Result<SaslAuthenticateResponse, KafkaError> {
    sign_in_with(conn, ScramHash::Sha512, user, password, nonce).await
}

/// Signs in as [`sign_in`] does, with the SCRAM mechanism built on `hash`.
pub async fn sign_in_with<C: Conn>(
    conn: &C,
    hash: ScramHash,
    user: &str,
    password: &str,
    nonce: &str,
) -> Result<SaslAuthenticateResponse, KafkaError> {
    sign_in_as(conn, hash, user, password, nonce, false).await
}

/// Signs in on `conn` as [`sign_in_with`] does; with `token`, as a Kafka client signs in with a delegation token:
/// `user` the token's id, `password` its HMAC in base64, and `tokenauth=true` in the first message.
pub async fn sign_in_as<C: Conn>(
    conn: &C,
    hash: ScramHash,
    user: &str,
    password: &str,
    nonce: &str,
    token: bool,
) -> Result<SaslAuthenticateResponse, KafkaError> {
    async fn ask<C: Conn, A: Decode>(
        conn: &C,
        frame: Bytes,
        id: i32,
        version: i16,
        tagged: bool,
    ) -> Result<A, KafkaError> {
        conn.send(frame).await.map_err(|e| KafkaError::Wire(e.to_string()))?;
        let answer = conn.recv().await.map_err(|e| KafkaError::Wire(e.to_string()))?;
        decode_answer(answer.ok_or_else(|| KafkaError::Wire("closed".into()))?, id, version, tagged)
    }
    let hs = SaslHandshakeRequest { mechanism: hash.mechanism().into(), ..Default::default() };
    let hs: SaslHandshakeResponse = ask(conn, encode_request(17, 1, 1, false, &hs), 1, 1, false).await?;
    if hs.error_code != code::NONE {
        return Err(KafkaError::Refused { code: hs.error_code, maybe_written: false });
    }
    let mut client = ScramClient::new(hash, user, password, nonce);
    if token {
        client = client.with_token_auth();
    }
    let first = SaslAuthenticateRequest { auth_bytes: client.first().into(), ..Default::default() };
    let server_first: SaslAuthenticateResponse = ask(conn, encode_request(36, 2, 2, true, &first), 2, 2, true).await?;
    if server_first.error_code != code::NONE {
        return Ok(server_first);
    }
    let last = client.respond(&server_first.auth_bytes).map_err(|e| KafkaError::Wire(e.to_string()))?;
    let last = SaslAuthenticateRequest { auth_bytes: last.into(), ..Default::default() };
    let server_last: SaslAuthenticateResponse = ask(conn, encode_request(36, 2, 3, true, &last), 3, 2, true).await?;
    if server_last.error_code == code::NONE {
        client.verify(&server_last.auth_bytes).map_err(|e| KafkaError::Wire(e.to_string()))?;
    }
    Ok(server_last)
}

/// A Kafka v2 batch with its header written field by field from Kafka's format: base offset 0, length, leader
/// epoch −1, magic 2, CRC32C over everything after it, then attributes, last offset delta, base and max timestamp,
/// producer id, epoch, base sequence, record count, all big-endian; then `block`, the records.
pub fn raw_batch(
    attributes: u16,
    last_offset_delta: i32,
    (base_ts, max_ts): (i64, i64),
    (producer_id, epoch, sequence): (i64, i16, i32),
    count: i32,
    block: &[u8],
) -> Bytes {
    let mut covered = BytesMut::new();
    covered.put_u16(attributes);
    covered.put_i32(last_offset_delta);
    covered.put_i64(base_ts);
    covered.put_i64(max_ts);
    covered.put_i64(producer_id);
    covered.put_i16(epoch);
    covered.put_i32(sequence);
    covered.put_i32(count);
    covered.put_slice(block);
    let mut out = BytesMut::new();
    out.put_i64(0);
    // Leader epoch, magic and CRC, then what the CRC covers.
    out.put_i32((4 + 1 + 4 + covered.len()) as i32);
    out.put_i32(-1);
    out.put_i8(2);
    out.put_u32(crc32c::crc32c(&covered));
    out.put_slice(&covered);
    out.freeze()
}

/// An uncompressed Kafka v2 batch of `records` (timestamp, key, value; no headers) from `producer` (id, epoch,
/// base sequence; −1 each for none).
pub fn record_batch(records: &[NewRecord<'_>], producer: (i64, i16, i32)) -> Bytes {
    record_batch_with(records, producer, 0)
}

/// Kafka's batch attribute of a transactional batch.
const TRANSACTIONAL: u16 = 1 << 4;

/// [`record_batch`] with the batch attributes `attributes`.
fn record_batch_with(records: &[NewRecord<'_>], producer: (i64, i16, i32), attributes: u16) -> Bytes {
    let base_ts = records.first().map_or(0, |r| r.0);
    let max_ts = records.iter().map(|r| r.0).max().unwrap_or(0);
    let mut block = BytesMut::new();
    for (delta, (ts, key, value)) in records.iter().enumerate() {
        let mut body = BytesMut::new();
        body.put_i8(0);
        put_varint(&mut body, ts - base_ts);
        put_varint(&mut body, delta as i64);
        for field in [key, value] {
            match field {
                Some(b) => {
                    put_varint(&mut body, b.len() as i64);
                    body.put_slice(b);
                }
                None => put_varint(&mut body, -1),
            }
        }
        put_varint(&mut body, 0);
        put_varint(&mut block, body.len() as i64);
        block.put_slice(&body);
    }
    let n = records.len() as i32;
    raw_batch(attributes, n - 1, (base_ts, max_ts), producer, n, &block)
}

fn put_varint(out: &mut BytesMut, v: i64) {
    let mut z = ((v << 1) ^ (v >> 63)) as u64;
    while z >= 0x80 {
        out.put_u8((z as u8) | 0x80);
        z >>= 7;
    }
    out.put_u8(z as u8);
}

fn get_varint(b: &mut &[u8]) -> Result<i64, KafkaError> {
    let (mut v, mut shift) = (0u64, 0);
    loop {
        let Some((&byte, rest)) = b.split_first() else {
            return Err(KafkaError::Wire("a varint cut short".into()));
        };
        *b = rest;
        v |= u64::from(byte & 0x7f) << shift;
        if byte & 0x80 == 0 {
            break;
        }
        shift += 7;
        if shift > 63 {
            return Err(KafkaError::Wire("a varint too long".into()));
        }
    }
    Ok(((v >> 1) as i64) ^ -((v & 1) as i64))
}

fn get_bytes(b: &mut &[u8]) -> Result<Option<Vec<u8>>, KafkaError> {
    let n = get_varint(b)?;
    if n < 0 {
        return Ok(None);
    }
    if n as usize > b.len() {
        return Err(KafkaError::Wire("a field longer than its record".into()));
    }
    let (out, rest) = b.split_at(n as usize);
    *b = rest;
    Ok(Some(out.to_vec()))
}

/// The data records of uncompressed Kafka v2 batches, control batches left out.
pub fn records_of(b: &[u8]) -> Result<Vec<KafkaRecord>, KafkaError> {
    let mut out = Vec::new();
    for batch in batches_of(b)? {
        if !batch.control {
            out.extend(batch.records);
        }
    }
    Ok(out)
}

/// The data records of uncompressed Kafka v2 batches as a read_committed consumer keeps them, given the answer's
/// `aborted` transactions `(producer id, first offset)`: Kafka's `CompletedFetch` takes a producer into the aborting
/// set once a batch reaches an aborted transaction's first offset, drops its transactional batches while it is
/// there, takes it out at its abort marker, and skips every control batch.
pub fn committed_records_of(b: &[u8], aborted: &[(i64, i64)]) -> Result<Vec<KafkaRecord>, KafkaError> {
    let mut pending: Vec<(i64, i64)> = aborted.iter().map(|(producer, first)| (*first, *producer)).collect();
    pending.sort();
    let mut pending = std::collections::VecDeque::from(pending);
    let mut aborting = std::collections::BTreeSet::new();
    let mut out = Vec::new();
    for batch in batches_of(b)? {
        if batch.producer_id != -1 {
            while pending.front().is_some_and(|(first, _)| *first <= batch.last_offset) {
                aborting.insert(pending.pop_front().expect("a front").1);
            }
            let abort_marker =
                batch.control && batch.records.first().and_then(|r| r.key.as_deref()) == Some(&[0, 0, 0, 0]);
            if abort_marker {
                aborting.remove(&batch.producer_id);
            } else if batch.transactional && aborting.contains(&batch.producer_id) {
                continue;
            }
        }
        if !batch.control {
            out.extend(batch.records);
        }
    }
    Ok(out)
}

/// One uncompressed Kafka v2 batch, read.
struct ReadBatch {
    last_offset: i64,
    producer_id: i64,
    transactional: bool,
    control: bool,
    records: Vec<KafkaRecord>,
}

/// The whole batches of `b`; a fetch may end in a partial batch, as Kafka's do, which is left out.
fn batches_of(mut b: &[u8]) -> Result<Vec<ReadBatch>, KafkaError> {
    let short = || KafkaError::Wire("a batch cut short".into());
    let mut out = Vec::new();
    while b.len() >= 61 {
        let len = 12 + i32::from_be_bytes(b[8..12].try_into().expect("four bytes")) as usize;
        if len > b.len() {
            break;
        }
        let (batch, rest) = b.split_at(len);
        b = rest;
        let attributes = i16::from_be_bytes(batch[21..23].try_into().expect("two bytes"));
        if attributes & 0b111 != 0 {
            return Err(KafkaError::Wire("a compressed batch".into()));
        }
        let base_offset = i64::from_be_bytes(batch[..8].try_into().expect("eight bytes"));
        let last_offset_delta = i32::from_be_bytes(batch[23..27].try_into().expect("four bytes"));
        let base_ts = i64::from_be_bytes(batch[27..35].try_into().expect("eight bytes"));
        let producer_id = i64::from_be_bytes(batch[43..51].try_into().expect("eight bytes"));
        let count = i32::from_be_bytes(batch[57..61].try_into().expect("four bytes"));
        let mut records = Vec::new();
        let mut r = &batch[61..];
        for _ in 0..count {
            let n = get_varint(&mut r)? as usize;
            if n > r.len() {
                return Err(short());
            }
            let (mut rec, rest) = r.split_at(n);
            r = rest;
            rec = rec.get(1..).ok_or_else(short)?;
            let timestamp = base_ts + get_varint(&mut rec)?;
            let offset = base_offset + get_varint(&mut rec)?;
            let key = get_bytes(&mut rec)?;
            let value = get_bytes(&mut rec)?;
            records.push(KafkaRecord { offset, timestamp, key, value });
        }
        out.push(ReadBatch {
            last_offset: base_offset + i64::from(last_offset_delta),
            producer_id,
            transactional: attributes & (1 << 4) != 0,
            control: attributes & (1 << 5) != 0,
            records,
        });
    }
    Ok(out)
}

/// Kafka's SCRAM mechanism numbers (`ScramMechanism.type`): `SCRAM-SHA-256` is 1, `SCRAM-SHA-512` 2.
pub fn scram_mechanism(hash: ScramHash) -> i8 {
    match hash {
        ScramHash::Sha256 => 1,
        ScramHash::Sha512 => 2,
    }
}

/// An `AlterClientQuotas` entry for `entity`, pairs of type and name (`None` the default), with `ops`: a key and
/// `Some(value)` to set it or `None` to remove it.
pub fn quota_entry(entity: &[(&str, Option<&str>)], ops: &[(&str, Option<f64>)]) -> QuotaEntry {
    use crate::messages::alter_client_quotas_request::{EntityData, OpData};
    QuotaEntry {
        entity: entity
            .iter()
            .map(|(t, n)| EntityData {
                entity_type: (*t).to_string(),
                entity_name: n.map(str::to_string),
                ..Default::default()
            })
            .collect(),
        ops: ops
            .iter()
            .map(|(key, value)| OpData {
                key: (*key).to_string(),
                value: value.unwrap_or(0.0),
                remove: value.is_none(),
                ..Default::default()
            })
            .collect(),
        ..Default::default()
    }
}

/// A `DescribeClientQuotas` filter component: `match_type` 0 exact (with `name`), 1 the default, 2 any name.
pub fn quota_component(entity_type: &str, match_type: i8, name: Option<&str>) -> ComponentData {
    ComponentData {
        entity_type: entity_type.to_string(),
        match_type,
        r#match: name.map(str::to_string),
        ..Default::default()
    }
}

/// An upsertion of `user`'s credential of `hash` as Kafka's admin client makes it: the password salted on the
/// client with `salt` and `iterations`, never the password itself.
pub fn scram_upsertion(
    user: &str,
    hash: ScramHash,
    password: &str,
    salt: &[u8],
    iterations: i32,
) -> ScramCredentialUpsertion {
    ScramCredentialUpsertion {
        name: user.to_string(),
        mechanism: scram_mechanism(hash),
        iterations,
        salt: Bytes::copy_from_slice(salt),
        salted_password: Bytes::from(hash.salted_password(password, salt, iterations.max(1) as u32)),
        ..Default::default()
    }
}

/// A deletion of `user`'s credential of Kafka's mechanism number `mechanism`.
pub fn scram_deletion(user: &str, mechanism: i8) -> ScramCredentialDeletion {
    ScramCredentialDeletion { name: user.to_string(), mechanism, ..Default::default() }
}
