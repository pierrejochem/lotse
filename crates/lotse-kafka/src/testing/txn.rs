//! A transactional producer, as Kafka's producer runs a transaction: it finds its transaction coordinator with
//! `FindCoordinator` (key type 1), initialises with `InitProducerId` naming its transactional id, and then runs one
//! transaction after another. In Kafka's transaction version 1 it adds each partition with `AddPartitionsToTxn`
//! (version 3) before the partition's first batch of a transaction, writes transactional batches with `Produce`
//! (version 11) and ends with `EndTxn` (version 4), keeping its producer id and epoch from one transaction to the
//! next. In version 2 (KIP-890) it adds nothing itself, writes with `Produce` 12 and ends with `EndTxn` 5, whose
//! answer carries the epoch of its next transaction.
//!
//! It commits a consumer's offsets in its transaction as Kafka's `sendOffsetsToTransaction` does: in version 1 with
//! `AddOffsetsToTxn` (version 4) and then `TxnOffsetCommit` (version 4), in version 2 with `TxnOffsetCommit`
//! (version 5) alone. Lotse's coordinator of groups and transactional ids is one node, so it sends `TxnOffsetCommit`
//! to the coordinator it found for its transactional id, where Kafka's producer looks up the group's.
//!
//! The coordinator's retriable answers (`CONCURRENT_TRANSACTIONS`, `COORDINATOR_LOAD_IN_PROGRESS`,
//! `COORDINATOR_NOT_AVAILABLE`) are asked again after Kafka's `retry.backoff.ms` of 20 ms, `NOT_COORDINATOR` after
//! looking for the coordinator again, until `retry_for` runs out; any other code ends the call with it, so a test
//! sees a fenced producer as Kafka's producer does. A call that fails says whether an earlier attempt may have acted
//! (`maybe_written`): its answer was lost, or was `NOT_COORDINATOR` or `COORDINATOR_NOT_AVAILABLE`, which a
//! coordinator also answers when its write was cut short or its term ended after it. Whether a call, failed or
//! answered, sent a request whose answer never came, which may still reach the coordinator later, and when, is
//! [`TxnProducer::sent_unanswered`].

use std::collections::{BTreeMap, BTreeSet};
use std::time::Duration;

use bytes::Bytes;
use lotse_rt::{Instant, Runtime};

use super::{Batch, Client, KafkaError};
use crate::messages::add_partitions_to_txn_request::AddPartitionsToTxnTopic;
use crate::messages::txn_offset_commit_request::{TxnOffsetCommitRequestPartition, TxnOffsetCommitRequestTopic};
use crate::messages::{
    AddOffsetsToTxnRequest, AddOffsetsToTxnResponse, AddPartitionsToTxnRequest, AddPartitionsToTxnResponse,
    EndTxnRequest, EndTxnResponse, FindCoordinatorRequest, FindCoordinatorResponse, InitProducerIdRequest,
    InitProducerIdResponse, TxnOffsetCommitRequest, TxnOffsetCommitResponse,
};

/// Kafka's error numbers a transactional producer retries.
mod retried {
    pub const COORDINATOR_LOAD_IN_PROGRESS: i16 = 14;
    pub const COORDINATOR_NOT_AVAILABLE: i16 = 15;
    pub const NOT_COORDINATOR: i16 = 16;
    pub const CONCURRENT_TRANSACTIONS: i16 = 51;
}

/// Kafka's pause before asking a coordinator again (`retry.backoff.ms`).
const BACKOFF: Duration = Duration::from_millis(20);

/// Which of Kafka's transaction versions a [`TxnProducer`] speaks.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TxnVersion {
    /// Version 1: partitions added with `AddPartitionsToTxn`, one epoch for every transaction.
    V1,
    /// Version 2 (KIP-890): partitions added by their leaders, the epoch raised by every `EndTxn`.
    V2,
}

/// A transactional producer; see the module documentation.
pub struct TxnProducer<R: Runtime> {
    client: Client<R>,
    transactional_id: String,
    version: TxnVersion,
    /// The producer id and epoch.
    producer: (i64, i16),
    /// The coordinator's `host:port`, once found.
    coordinator: Option<String>,
    /// The partitions of the open transaction.
    added: BTreeSet<(String, i32)>,
    /// The next sequence per partition, for this producer id and epoch.
    sequences: BTreeMap<(String, i32), i32>,
    /// When the last call to the coordinator last sent a request whose answer did not come.
    unanswered: Option<Instant>,
}

impl<R: Runtime> std::fmt::Debug for TxnProducer<R> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("TxnProducer")
            .field("transactional_id", &self.transactional_id)
            .field("version", &self.version)
            .field("producer", &self.producer)
            .field("coordinator", &self.coordinator)
            .field("added", &self.added)
            .finish_non_exhaustive()
    }
}

impl<R: Runtime> TxnProducer<R> {
    /// A producer of `transactional_id` on `client`'s brokers, with a transaction timeout of `timeout_ms`,
    /// initialised: its producer id and epoch come from the coordinator.
    pub async fn init(
        client: Client<R>,
        transactional_id: &str,
        timeout_ms: i32,
        version: TxnVersion,
    ) -> Result<Self, KafkaError> {
        let mut p = TxnProducer {
            client,
            transactional_id: transactional_id.to_string(),
            version,
            producer: (-1, -1),
            coordinator: None,
            added: BTreeSet::new(),
            sequences: BTreeMap::new(),
            unanswered: None,
        };
        let req = InitProducerIdRequest {
            transactional_id: Some(transactional_id.to_string()),
            transaction_timeout_ms: timeout_ms,
            producer_id: -1,
            producer_epoch: -1,
            ..Default::default()
        };
        let r: InitProducerIdResponse =
            p.coordinated(InitProducerIdRequest::API_KEY, 4, &req, |r: &InitProducerIdResponse| r.error_code).await?;
        p.producer = (r.producer_id, r.producer_epoch);
        Ok(p)
    }

    /// The producer id and epoch it writes with.
    pub fn producer(&self) -> (i64, i16) {
        self.producer
    }

    /// When its last call to the coordinator (`commit`, `abort`, ...), whatever it returned, last sent a request
    /// whose answer did not come, if it did: that request may still reach the coordinator, later than any of the
    /// call's answers, and the network it was sent over says how much later.
    pub fn sent_unanswered(&self) -> Option<Instant> {
        self.unanswered
    }

    /// Writes `values` as one transactional batch to `partition` of `topic` in the open transaction (adding the
    /// partition first in version 1): the offset of its first record.
    pub async fn produce(&mut self, topic: &str, partition: i32, values: &[Bytes]) -> Result<i64, KafkaError> {
        let key = (topic.to_string(), partition);
        if self.version == TxnVersion::V1 && !self.added.contains(&key) {
            let (producer_id, producer_epoch) = self.producer;
            let req = AddPartitionsToTxnRequest {
                v3_and_below_transactional_id: self.transactional_id.clone(),
                v3_and_below_producer_id: producer_id,
                v3_and_below_producer_epoch: producer_epoch,
                v3_and_below_topics: vec![AddPartitionsToTxnTopic {
                    name: topic.into(),
                    partitions: vec![partition],
                    ..Default::default()
                }],
                ..Default::default()
            };
            let first = |r: &AddPartitionsToTxnResponse| {
                r.results_by_topic_v3_and_below
                    .iter()
                    .flat_map(|t| t.results_by_partition.iter())
                    .map(|p| p.partition_error_code)
                    .find(|c| *c != 0)
                    .unwrap_or(r.error_code)
            };
            self.coordinated::<_, AddPartitionsToTxnResponse>(AddPartitionsToTxnRequest::API_KEY, 3, &req, first)
                .await?;
        }
        self.added.insert(key.clone());
        self.client.know(topic);
        let deadline = self.client.rt.now() + self.client.config.retry_for;
        let sequence = self.sequences.get(&key).copied().unwrap_or(0);
        let version = if self.version == TxnVersion::V1 { 11 } else { 12 };
        let batch = Batch { producer: self.producer, sequence, txn: Some((&self.transactional_id, version)) };
        let offset = self.client.send_batch(deadline, topic, partition, values, batch).await?;
        self.sequences.insert(key, sequence.wrapping_add(values.len() as i32));
        Ok(offset)
    }

    /// Commits `offsets` of `group_id`, each `(topic, partition, offset)`, in the open transaction, as Kafka's
    /// `sendOffsetsToTransaction`: in version 1 `AddOffsetsToTxn` first. `member` is the consumer's member id and
    /// generation (a classic group) or epoch (KIP-848), `None` for none (no member id, −1), as a consumer outside
    /// group management sends. A partition's code that is not 0 ends the call with it.
    pub async fn send_offsets(
        &mut self,
        group_id: &str,
        member: Option<(&str, i32)>,
        offsets: &[(&str, i32, i64)],
    ) -> Result<(), KafkaError> {
        let (producer_id, producer_epoch) = self.producer;
        if self.version == TxnVersion::V1 {
            let req = AddOffsetsToTxnRequest {
                transactional_id: self.transactional_id.clone(),
                producer_id,
                producer_epoch,
                group_id: group_id.into(),
                ..Default::default()
            };
            self.coordinated(AddOffsetsToTxnRequest::API_KEY, 4, &req, |r: &AddOffsetsToTxnResponse| r.error_code)
                .await?;
        }
        let mut topics: Vec<TxnOffsetCommitRequestTopic> = Vec::new();
        for &(topic, partition_index, committed_offset) in offsets {
            let partition = TxnOffsetCommitRequestPartition {
                partition_index,
                committed_offset,
                committed_leader_epoch: -1,
                committed_metadata: Some(String::new()),
                ..Default::default()
            };
            match topics.iter_mut().find(|t| t.name == topic) {
                Some(t) => t.partitions.push(partition),
                None => topics.push(TxnOffsetCommitRequestTopic {
                    name: topic.into(),
                    partitions: vec![partition],
                    ..Default::default()
                }),
            }
        }
        let (member_id, generation_id_or_member_epoch) = member.map_or((String::new(), -1), |(m, g)| (m.into(), g));
        let req = TxnOffsetCommitRequest {
            transactional_id: self.transactional_id.clone(),
            group_id: group_id.into(),
            producer_id,
            producer_epoch,
            generation_id_or_member_epoch,
            member_id,
            group_instance_id: None,
            topics,
            ..Default::default()
        };
        let version = if self.version == TxnVersion::V1 { 4 } else { 5 };
        let first = |r: &TxnOffsetCommitResponse| {
            r.topics.iter().flat_map(|t| t.partitions.iter()).map(|p| p.error_code).find(|c| *c != 0).unwrap_or(0)
        };
        self.coordinated::<_, TxnOffsetCommitResponse>(TxnOffsetCommitRequest::API_KEY, version, &req, first).await?;
        Ok(())
    }

    /// Commits the open transaction.
    pub async fn commit(&mut self) -> Result<(), KafkaError> {
        self.end(true).await
    }

    /// Aborts the open transaction.
    pub async fn abort(&mut self) -> Result<(), KafkaError> {
        self.end(false).await
    }

    async fn end(&mut self, committed: bool) -> Result<(), KafkaError> {
        let (producer_id, producer_epoch) = self.producer;
        let req = EndTxnRequest {
            transactional_id: self.transactional_id.clone(),
            producer_id,
            producer_epoch,
            committed,
            ..Default::default()
        };
        let version = if self.version == TxnVersion::V1 { 4 } else { 5 };
        let r: EndTxnResponse =
            self.coordinated(EndTxnRequest::API_KEY, version, &req, |r: &EndTxnResponse| r.error_code).await?;
        self.added.clear();
        if self.version == TxnVersion::V2 && (r.producer_id, r.producer_epoch) != self.producer {
            // The next transaction's epoch, or a new id once the epoch was used up: sequences start afresh.
            self.producer = (r.producer_id, r.producer_epoch);
            self.sequences.clear();
        }
        Ok(())
    }

    /// Sends one request to the coordinator, found first, until its answer's code (`code`) is not one to retry: the
    /// answer when it is 0, else the code as a refusal.
    async fn coordinated<Q: crate::wire::Encode, A: crate::wire::Decode>(
        &mut self,
        api_key: i16,
        version: i16,
        body: &Q,
        code: impl Fn(&A) -> i16,
    ) -> Result<A, KafkaError> {
        let deadline = self.client.rt.now() + self.client.config.retry_for;
        let (mut last, mut maybe_written) = (None, false);
        self.unanswered = None;
        while self.client.rt.now() < deadline {
            let Some(addr) = self.find().await else {
                self.client.rt.sleep(BACKOFF).await;
                continue;
            };
            // Flexible from version 2 (`InitProducerId`) or 3 (`AddPartitionsToTxn`, `AddOffsetsToTxn`, `EndTxn`,
            // `TxnOffsetCommit`).
            let flexible = version >= if api_key == InitProducerIdRequest::API_KEY { 2 } else { 3 };
            let sent = self.client.rt.now();
            let answer = self.client.call::<_, A>(&addr, api_key, version, flexible, body).await;
            let a = match answer {
                Ok(a) => a,
                Err(miss) => {
                    maybe_written |= matches!(miss, super::Miss::Lost);
                    if matches!(miss, super::Miss::Lost) {
                        self.unanswered = Some(sent);
                    }
                    self.coordinator = None;
                    self.client.rt.sleep(BACKOFF).await;
                    continue;
                }
            };
            let c = code(&a);
            last = Some(c);
            match c {
                0 => return Ok(a),
                retried::NOT_COORDINATOR | retried::COORDINATOR_NOT_AVAILABLE => {
                    maybe_written = true;
                    self.coordinator = None;
                }
                retried::COORDINATOR_LOAD_IN_PROGRESS | retried::CONCURRENT_TRANSACTIONS => {}
                c => return Err(KafkaError::Refused { code: c, maybe_written }),
            }
            self.client.rt.sleep(BACKOFF).await;
        }
        Err(KafkaError::GaveUp { last, maybe_written })
    }

    /// The coordinator's address, asked of the next broker with `FindCoordinator` v4 when not known.
    async fn find(&mut self) -> Option<String> {
        if let Some(c) = &self.coordinator {
            return Some(c.clone());
        }
        let broker = self.client.next_broker();
        let req = FindCoordinatorRequest {
            key_type: 1,
            coordinator_keys: vec![self.transactional_id.clone()],
            ..Default::default()
        };
        let r: FindCoordinatorResponse =
            self.client.call(&broker, FindCoordinatorRequest::API_KEY, 4, true, &req).await.ok()?;
        let c = r.coordinators.first().filter(|c| c.error_code == 0)?;
        let addr = format!("{}:{}", c.host, c.port);
        self.coordinator = Some(addr.clone());
        Some(addr)
    }
}
