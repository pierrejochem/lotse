//! Writing what a share group gives up to its dead-letter topic (KIP-1191),
//! as Kafka 4.4.0's `ShareGroupDLQStateManager` does, on the leader of the
//! partition the records are of.
//!
//! The node writes as the cluster, so no principal's right to write to the
//! topic is asked for here, and none was when the group was given it: Kafka
//! checks `ALTER_CONFIGS` on the group then, and that the name does not
//! start with `__`, not that the topic exists. What keeps a group from being
//! pointed at any topic is checked before every write ([`target`], Kafka's
//! `validateDlqTopic`): the topic itself says it takes dead letters
//! (`errors.deadletterqueue.group.enable`, which needs the right to
//! configure the topic), and its name has the cluster's prefix `dlq.` (so
//! it is none of the names with `__` either). It is
//! looked for in the group's tenant alone, and the write goes to the very
//! resource that was checked, not to whatever has its name by then.
//!
//! Kafka's broker configs behind this are fixed at their defaults: the
//! prefix `dlq.` (`errors.deadletterqueue.topic.name.prefix`), and a missing
//! topic is not created (`errors.deadletterqueue.auto.create.topics.enable`,
//! false).
//!
//! A write holds every run of offsets its share partition has due, goes to
//! partition `p` modulo the topic's partitions and is tried again a few
//! times. Each run counts its own tries and has its own time, as Kafka's
//! handlers do, and a write that fails counts for all that were due for the
//! same partition of the topic, so a topic that takes nothing holds a group
//! back for about a minute, however much waits for it. The topic may then hold a record twice, as when a new
//! leader finds records archiving whose write the old one could not note any
//! more: at least once, as in Kafka. Once no try is left, or where the topic
//! may not be written to, the records are archived without a copy
//! (`SharePartitions::letters_decided`).

use std::collections::BTreeMap;

use bytes::Bytes;
use lotse_client::ClientError;
use lotse_proto::ErrorCode;
use lotse_rt::Runtime;

use super::super::{Clients, ClusterView, committed_prefix};
use super::share::{DueLetters, LetterOutcome};
use crate::replica::{Error, Replica, StateMachine};
use crate::share::dlq::{Copied, Letters};
use crate::wire::GroupId;

type Groups<R, S> = BTreeMap<GroupId, Replica<R, S>>;

/// Kafka's default of `errors.deadletterqueue.topic.name.prefix`.
const PREFIX: &str = "dlq.";

/// The topic config that says a topic takes dead letters.
const GROUP_ENABLE: &str = "errors.deadletterqueue.group.enable";

/// The most bytes one write copies from, Kafka's `DLQ_MAX_FETCH_BYTES` (a batch longer than that is read whole).
const MAX_READ: usize = 1 << 20;

/// Log bytes after which a round reads for no further write.
const MAX_ROUND_READ: usize = 4 << 20;

/// A write for the node to make.
#[derive(Debug)]
pub(crate) struct LetterJob {
    /// The write's number, which its outcome comes with.
    pub(crate) write: u64,
    /// The dead-letter topic by name and id, and the partition of it to write to.
    pub(crate) stream: String,
    pub(crate) resource_id: u64,
    pub(crate) partition: u32,
    /// What to write.
    pub(crate) letters: Letters,
}

/// What a produce that ended with `result` means for the letters up to `through`. Tried again is what Kafka tries
/// again: after `NOT_LEADER_OR_FOLLOWER`, a lost connection and a timeout, and here also while the coordinator that
/// hands out producer ids, which Kafka's write does without, is away. Anything else ends it at once, a full disk and too
/// few replicas in sync included, once the client's own few seconds of retries are over. A write that is in the log of
/// fewer voters than asked for is not made again: it is there, and would be there twice.
pub(crate) fn outcome_of(result: Result<u64, ClientError>, through: i64) -> LetterOutcome {
    let e = match result {
        Ok(_) | Err(ClientError::Broker { code: ErrorCode::NOT_ENOUGH_REPLICAS_AFTER_APPEND, .. }) => {
            return LetterOutcome::Written(through);
        }
        Err(e) => e,
    };
    let why = e.to_string();
    match e {
        // Another resource has the name now, or the client is behind: the next try looks again.
        ClientError::UnknownStream(..)
        | ClientError::Unknown(_)
        | ClientError::GaveUp(..)
        | ClientError::NoAnswer(..)
        | ClientError::Broker {
            code:
                ErrorCode::NOT_LEADER
                | ErrorCode::FENCED_LEADER_TERM
                | ErrorCode::REQUEST_TIMED_OUT
                | ErrorCode::COORDINATOR_NOT_AVAILABLE,
            ..
        } => LetterOutcome::Retry(why),
        // About the batch, not the topic.
        ClientError::Broker { code: ErrorCode::MESSAGE_TOO_LARGE | ErrorCode::CORRUPT_BATCH, .. } => {
            LetterOutcome::RefusedBatch(through, why)
        }
        _ => LetterOutcome::Refused(why),
    }
}

/// The topic `due` may be written to, by name, id and number of partitions, or why there is none (now, or at all).
fn target<R: Runtime, S: StateMachine>(
    due: &DueLetters,
    view: &ClusterView<'_>,
    groups: &Groups<R, S>,
) -> Result<(String, u64, u32), LetterOutcome> {
    let refused = |why: String| Err(LetterOutcome::Refused(why));
    // A metadata state that may be behind does not know that a topic is missing, or closed (ADR 0145).
    let behind =
        |why: String| if view.metadata_behind { LetterOutcome::Wait(why) } else { LetterOutcome::Refused(why) };
    let Some(dlq) = &due.dlq else { return refused("the group has no dead-letter topic any more".into()) };
    let topic = &dlq.topic;
    if !topic.starts_with(PREFIX) {
        return refused(format!("the dead-letter topic {topic:?} does not start with {PREFIX:?}"));
    }
    // Names are the cluster's, so another tenant's topic of that name is no topic here.
    let stream = view.streams.iter().find(|s| s.name == *topic);
    let Some(s) = stream.filter(|s| view.tenant_of(s.resource_id).as_deref() == Some(due.key.0.as_str())) else {
        return Err(behind(format!("there is no topic {topic:?} in the group's tenant, and none is created")));
    };
    let state = view.admin.metadata.and_then(|g| groups.get(&g)).map(|r| r.metadata());
    let own = state.and_then(|st| st.kafka_configs.get(&s.resource_id)?.get(GROUP_ENABLE));
    if !own.is_some_and(|v| v.trim().eq_ignore_ascii_case("true")) {
        return Err(behind(format!("topic {topic:?} takes no dead letters: {GROUP_ENABLE} is not true")));
    }
    match u32::try_from(s.partitions.len()) {
        Ok(n) if n > 0 => Ok((s.name.clone(), s.resource_id, n)),
        _ => refused(format!("topic {topic:?} has no partitions")),
    }
}

impl Clients {
    /// Starts the writes to dead-letter topics that are due, a few at a time, and archives what may not be written.
    pub(in crate::client) async fn dead_letters<R: Runtime, S: StateMachine>(
        &mut self,
        view: &ClusterView<'_>,
        groups: &Groups<R, S>,
    ) -> Result<(), Error> {
        let now = view.now;
        let mut read = 0;
        for key in self.shares.due_letters(now) {
            let Some(due) = self.shares.due_runs(&key, now) else { continue };
            let (stream, resource_id, partitions) = match target(&due, view, groups) {
                Ok(t) => t,
                Err(outcome) => {
                    self.shares.letters_not_sent(&key, &outcome, now);
                    continue;
                }
            };
            let Some(replica) = groups.get(&due.group) else { continue };
            let Some(source) = view.streams.iter().find(|s| s.resource_id == key.2) else { continue };
            let (Some(first), Some(last)) = (due.archives.first(), due.archives.last()) else { continue };
            let copied = if due.dlq.as_ref().is_some_and(|d| d.copy_record) {
                if read >= MAX_ROUND_READ {
                    continue;
                }
                // Nothing below the log start: it was deleted, whether or not the log still holds it.
                let log_start = replica.log_start();
                let from = u64::try_from(first.first).unwrap_or(0).max(log_start);
                let end = replica.readable_end(false);
                let wanted = i64::try_from(from).is_ok_and(|from| from <= last.last) && from < end;
                let batches = if wanted {
                    committed_prefix(replica.log().read(from, MAX_READ).await?, end)?
                } else {
                    Bytes::new()
                };
                read += batches.len();
                Some(Copied { log_start, batches })
            } else {
                None
            };
            let letters = Letters {
                topic: source.name.clone(),
                partition: key.3,
                group: key.1.clone(),
                archives: due.archives,
                timestamp_ms: i64::try_from(view.unix_ms).unwrap_or(i64::MAX),
                limit: crate::client::batch_limit(view, groups, resource_id),
                source: copied,
            };
            let Some(write) = self.shares.letters_on_their_way(&key, &stream, partitions, now) else { continue };
            self.letter_jobs.push(LetterJob { write, stream, resource_id, partition: key.3 % partitions, letters });
        }
        Ok(())
    }

    /// Writes to dead-letter topics for the node to make.
    pub(crate) fn take_letter_jobs(&mut self) -> Vec<LetterJob> {
        std::mem::take(&mut self.letter_jobs)
    }

    /// A write to a dead-letter topic ended.
    pub(crate) fn letters_written(&mut self, write: u64, outcome: &LetterOutcome, view: &ClusterView<'_>) {
        self.shares.letters_answered(write, outcome, view.now);
    }
}
