//! A partition's leader takes a producer's first transactional batch of an
//! epoch only once the transaction coordinator has said that the
//! transaction is open and holds the partition (ADR 0057). Otherwise a
//! client that never called `AddPartitionsToTxn` could open a transaction
//! the coordinator knows nothing of: it would never be ended, and the
//! partition's last stable offset would stay behind it for good.
//!
//! The batch is held while the node asks (the internal `VerifyTxn`, through
//! the same client code as everyone else); one question per partition,
//! producer and epoch, however many batches wait for it. Once the batch is
//! in the log the transaction is open here and later batches go straight
//! through. A transaction that ends meanwhile raises the producer's epoch
//! with its marker, so a batch let through late is refused as fenced.
//!
//! A queue's transactional ack (ADR 0075) waits for the same question when
//! its producer has no transaction open in the queue yet.
//!
//! A Kafka client of transaction version 2 adds no partitions itself: its
//! batch's question asks the coordinator to add the partition (`add`, ADR
//! 0155). While the producer's previous transaction is being decided the
//! coordinator answers `CONCURRENT_TRANSACTIONS`, which is the normal case
//! right after an `EndTxn`, so the question is asked again, after 20 ms and
//! then twice as long each time up to 100 ms (Kafka's
//! `add.partitions.to.txn.retry.backoff.ms` and `.max.ms`), for as long as a
//! produce holds a batch for it; a produce whose timeout passes first is
//! answered `REQUEST_TIMED_OUT` with nothing written. So the batch joins the
//! next transaction, never the one being decided.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use lotse_proto::{ErrorCode, OutcomeResponse, Response, VerifyTxnRequest};
use lotse_rt::Runtime;

use super::{Admission, Clients, ClusterView, Outbox, propose_one, settle};
use crate::replica::{Replica, StateMachine};
use crate::wire::GroupId;

/// What a question is about: one partition's producer at one epoch.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) struct Key {
    pub(crate) group: GroupId,
    pub(crate) producer_id: u64,
    pub(crate) epoch: u16,
}

/// A batch of a produce request waiting for the coordinator's answer.
pub(crate) struct Held {
    /// Where its answer goes in the response.
    pub(crate) resource: usize,
    pub(crate) partition: usize,
    pub(crate) key: Key,
    /// The batch as it will be proposed.
    pub(crate) batch: Bytes,
    /// Its size as produced, for the counters.
    pub(crate) bytes: u64,
}

/// The first pause before a question that adds is asked again (Kafka's
/// `add.partitions.to.txn.retry.backoff.ms`).
pub(crate) const ADD_BACKOFF: Duration = Duration::from_millis(20);
/// The longest pause between them (Kafka's
/// `add.partitions.to.txn.retry.backoff.max.ms`).
pub(crate) const ADD_BACKOFF_MAX: Duration = Duration::from_millis(100);

/// A question for the node to send.
pub(crate) struct VerifyJob {
    pub(crate) key: Key,
    pub(crate) request: VerifyTxnRequest,
    /// How long the node waits before it sends it: zero, or the pause before
    /// a question that adds is asked again.
    pub(crate) delay: Duration,
}

/// A queue's transactional ack waiting for the coordinator's answer
/// (ADR 0075).
pub(crate) struct WaitingAck {
    pub(crate) outbox: Arc<Outbox>,
    pub(crate) correlation_id: u32,
    pub(crate) group: GroupId,
    pub(crate) producer: u64,
    pub(crate) ranges: Vec<(u64, u64)>,
    /// The transactional ack batch.
    pub(crate) batch: Bytes,
}

/// The questions this node has asked and not yet heard back on.
#[derive(Default)]
pub(crate) struct Verifying {
    asked: BTreeSet<Key>,
    jobs: Vec<VerifyJob>,
    /// Transactional acks waiting for an answer, with their question.
    acks: Vec<(Key, WaitingAck)>,
    /// The questions out that add, with the pause before the next time each
    /// is asked again.
    adding: BTreeMap<Key, (VerifyTxnRequest, Duration)>,
}

impl Verifying {
    /// Asks about `key` for a transactional ack, which waits for the answer.
    pub(crate) fn wait(&mut self, key: Key, request: VerifyTxnRequest, ack: WaitingAck) {
        self.ask(key, request);
        self.acks.push((key, ack));
    }

    /// Asks about `key`, unless that question is out already.
    pub(crate) fn ask(&mut self, key: Key, request: VerifyTxnRequest) {
        if self.asked.insert(key) {
            if request.add {
                self.adding.insert(key, (request.clone(), ADD_BACKOFF));
            }
            self.jobs.push(VerifyJob { key, request, delay: Duration::ZERO });
        }
    }

    /// The question about `key` that adds, after a `CONCURRENT_TRANSACTIONS`: asked again after its pause, which
    /// doubles up to [`ADD_BACKOFF_MAX`]. False if the question does not add.
    fn ask_again(&mut self, key: Key) -> bool {
        let Some((request, pause)) = self.adding.get_mut(&key) else { return false };
        let delay = *pause;
        *pause = (*pause * 2).min(ADD_BACKOFF_MAX);
        self.jobs.push(VerifyJob { key, request: request.clone(), delay });
        true
    }
}

impl Clients {
    /// Questions for the node to send to the coordinator.
    pub(crate) fn take_verify_jobs(&mut self) -> Vec<VerifyJob> {
        std::mem::take(&mut self.verify.jobs)
    }

    /// The coordinator answered about `key` (`NONE`: the transaction is
    /// open and holds the partition), or the node could not reach it. Every
    /// batch waiting on that answer is proposed now, or refused.
    pub(crate) fn verified<R: Runtime, S: StateMachine>(
        &mut self,
        key: Key,
        error: ErrorCode,
        view: &ClusterView<'_>,
        groups: &mut BTreeMap<GroupId, Replica<R, S>>,
    ) {
        // The producer's previous transaction is being decided: asked again while a produce waits for the answer.
        let waited_for = self.produces.iter().any(|p| p.held.iter().any(|h| h.key == key));
        if error == ErrorCode::CONCURRENT_TRANSACTIONS && waited_for && self.verify.ask_again(key) {
            return;
        }
        self.verify.adding.remove(&key);
        self.verify.asked.remove(&key);
        let (now_acks, rest): (Vec<_>, Vec<_>) =
            std::mem::take(&mut self.verify.acks).into_iter().partition(|(k, _)| *k == key);
        self.verify.acks = rest;
        for (_, ack) in now_acks {
            match groups.get_mut(&key.group) {
                Some(replica) if error == ErrorCode::NONE => self.write_txn_ack(ack, replica, view.now),
                Some(_) => ack
                    .outbox
                    .push(ack.correlation_id, &Response::Outcome(OutcomeResponse { error, leader_hint: None })),
                None => ack.outbox.push(
                    ack.correlation_id,
                    &Response::Outcome(OutcomeResponse { error: ErrorCode::NOT_LEADER, leader_hint: None }),
                ),
            }
        }
        let cluster_version = super::cluster_version(view, groups);
        let produces = std::mem::take(&mut self.produces);
        for mut p in produces {
            let (now, rest): (Vec<Held>, Vec<Held>) = p.held.drain(..).partition(|h| h.key == key);
            p.held = rest;
            for h in now {
                let resource_id = p.response.resources[h.resource].resource_id;
                let max_len = super::batch_limits(view, groups, resource_id);
                let min_insync = super::min_insync(view, groups, resource_id);
                let out = &mut p.response.resources[h.resource].partitions[h.partition];
                match groups.get_mut(&key.group) {
                    None => {
                        out.error = ErrorCode::NOT_LEADER;
                        out.error_msg = Some("the partition moved away; nothing was written".into());
                    }
                    Some(_) if error != ErrorCode::NONE => {
                        out.error = error;
                        out.error_msg = Some(refusal(error).into());
                    }
                    Some(replica) => {
                        let qc = view.queues.iter().find(|q| q.group == key.group);
                        let gate = qc.and_then(|qc| self.gate(qc, replica));
                        let at = (h.resource, h.partition);
                        let batch = h.batch.clone();
                        let limits = (cluster_version, max_len, min_insync);
                        let admission = Admission::of(view, key.group, replica, gate.as_ref(), limits);
                        let (w, end) = propose_one(replica, key.group, h.batch, h.bytes, out, at, admission);
                        p.waiting.extend(w);
                        self.took_batch(key.group, end, &batch);
                    }
                }
            }
            if let Some(p) = settle(p, view, groups, &mut self.stats) {
                self.produces.push(p);
            }
        }
    }
}

/// What the producer reads when the coordinator says no.
fn refusal(error: ErrorCode) -> &'static str {
    match error {
        ErrorCode::INVALID_TXN_STATE => {
            "the transaction coordinator has no open transaction with this partition: add it first (AddPartitionsToTxn)"
        }
        ErrorCode::PRODUCER_FENCED => "a newer producer or epoch holds this transactional id",
        _ => "not written: the transaction coordinator could not be asked",
    }
}
