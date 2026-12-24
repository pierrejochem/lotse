//! Kafka's share partitions (KIP-932) on the data partition's leader: one
//! [`SharePartition`] per share group and stream partition this node leads,
//! held in memory beside the other leader-local state.
//!
//! A share partition is loaded the first time a request needs it, and only
//! once the data partition's leader has applied an entry of its term (before
//! that, `NOT_LEADER`, Kafka's `NOT_LEADER_OR_FOLLOWER`): the node reads the
//! settled state from the coordinator group with `ReadShareState`, naming
//! the data partition's term as its leader epoch, which claims the state for
//! this leader so that no write of an earlier one applies after the read
//! (`client/share_state.rs`). Until the answer comes the partition is
//! loading; a load that fails is answered `COORDINATOR_NOT_AVAILABLE` for a
//! moment and then tried again. A state without a start offset starts where
//! the group's `share.auto.offset.reset` says (the coordinator gives one
//! added to a stream the group already reads the start 0 instead,
//! `client/share_state.rs`); that start is written at once and the partition
//! serves nothing until the write succeeded, so a failover does not move it.
//! Should the log start pass it later, the next fetch moves it there. A leader that loads again in the same term
//! goes on from the number of its last write.
//!
//! What changes the settled state is written with `WriteShareState`, the
//! whole state each time (the coordinator replaces what it holds), one
//! write at a time per partition. An acknowledgement is answered only once
//! the write that holds it succeeded; changes made while a write is in
//! flight wait for the next one, and one that changes nothing waits for the
//! write in flight, which may be the only place its effect is. A write that
//! did not get through, or of which nobody knows, is made again with what
//! changed since, for as long as this node leads the partition: what waits
//! for it waits on, members keep the records they hold, and nothing they gave
//! back loses its count. (Kafka's leader keeps the partition in memory too;
//! it answers with an error and takes the acknowledgement back.) Writes are
//! numbered, so the earlier one changes nothing should it arrive after all.
//! A write the coordinator refuses for good drops the partition, and the next
//! request loads what the coordinator holds: what a member accepted and was
//! told so is in it, and what was not written is delivered again. A claim
//! the coordinator refuses because the group is not a share group with
//! members (`GROUP_NOT_FOUND`) wrote nothing; it is answered so for the same
//! moment and then tried again, since the group may come. A fenced
//! write means a newer leader claimed the state: this node was deposed and
//! answers `NOT_LEADER`.
//!
//! The group's offsets may be altered or deleted, or the group itself, while
//! this node holds its partitions, but only while the group has no members.
//! A partition that comes into a share session, when it opens or later, is
//! compared with the state the coordinator holds before the session gets
//! anything of it ([`SharePartitions::check`], a read that claims nothing);
//! one whose epochs differ, or that is gone, is dropped and loaded again. A
//! member may also come back to a session it left open. So every round drops
//! what this node's replica of the coordinator group shows to be outdated,
//! and a node without a current one asks the coordinator's leader every
//! [`CHECK_EVERY`] while the group has sessions here, serving meanwhile: such
//! a member may be handed records from the old position for as long, and its
//! acknowledgements of them are refused. What an outdated partition would
//! still write is fenced. A partition whose group has no share session left on
//! this node for a minute is dropped once it has nothing held and nothing to
//! write, as Kafka's `onGroupEmpty` drops it, so a deleted group leaves
//! nothing.
//!
//! Every round, on the runtime's clock ([`SharePartitions::round`]): a
//! partition whose data partition this node no longer leads in the term it
//! was loaded in is dropped, which leaves its acquired records to the new
//! leader as available; the group's configs are taken up when the metadata
//! state changed; members that held records here and are no longer in the
//! group (they left, or their session ran out) give them back; locks that
//! ran out end; and what changed is written in the background.
//!
//! What a group with a dead-letter topic gives up is archiving first: only
//! once that is written are the records written to the topic
//! (`client/kafka/share_dlq.rs`), and only then are they archived and that
//! written in turn, as Kafka's two phases.

use std::collections::{BTreeMap, BTreeSet};
use std::time::Duration;

use lotse_proto::{ErrorCode, ReadShareStateRequest, ReadShareStateResponse, WriteShareStateRequest};
use lotse_raft::Role;
use lotse_rt::{Instant, Runtime};

use super::super::ClusterView;
use super::super::ids;
use super::super::offsets::record_by_time;
use super::super::share_state::{batches_of, settled_of_answer};
use crate::groups::GroupKind;
use crate::kafka_configs::group::{self, GroupConfigs, ShareReset};
use crate::metadata::MetadataState;
use crate::replica::{Error, Replica, StateMachine};
use crate::share::{
    AckBatch, AckOutcome, Acquired, Archive, DlqConfig, Range, Settled, ShareConfig, SharePartition, merge_adjacent,
};
use crate::wire::GroupId;

type Groups<R, S> = BTreeMap<GroupId, Replica<R, S>>;

/// A share group on one stream partition: the tenant, the group id as its
/// clients name it, the stream and the partition.
pub(crate) type ShareKey = (String, String, u64, u32);

/// How long a load that failed is answered with its code before the next
/// request tries again.
const LOAD_RETRY: Duration = Duration::from_millis(100);

/// How long a partition stays loaded after its group's last share session on this node ended: long enough for a
/// consumer that starts again, which then costs the coordinator no record.
const IDLE_FOR: Duration = Duration::from_secs(60);

/// How often a node that holds no current replica of the coordinator group asks whether a partition it holds, with
/// sessions open, is still the coordinator's.
const CHECK_EVERY: Duration = Duration::from_secs(5);

/// A request for the node to send to the coordinator's leader.
#[derive(Debug, Clone)]
pub(crate) struct ShareJob {
    /// The partition it is for.
    pub(crate) key: ShareKey,
    /// The load or check it belongs to: an answer for an older one is dropped.
    pub(crate) generation: u64,
    /// What to send.
    pub(crate) request: ShareRequest,
}

/// The two requests a share partition's leader sends.
#[derive(Debug, Clone)]
pub(crate) enum ShareRequest {
    /// Load, claiming the state for this leader's epoch.
    Read(ReadShareStateRequest),
    /// Write the whole settled state.
    Write(WriteShareStateRequest),
}

/// What the coordinator answered to a [`ShareJob`], or the code that stands
/// for not reaching it.
#[derive(Debug, Clone)]
pub(crate) enum ShareAnswer {
    /// The state as claimed, or why not.
    Read(Result<ReadShareStateResponse, ErrorCode>),
    /// `NONE` once written, else why not.
    Written(ErrorCode),
}

/// What became of an acknowledgement.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum ShareAck {
    /// The partition is loading: ask again once it is.
    Loading,
    /// Not served here (`NOT_LEADER`, `COORDINATOR_NOT_AVAILABLE`, ...):
    /// nothing changed.
    Refused(ErrorCode),
    /// Answered now: refused per batch, or nothing that needs writing.
    Answered(Vec<AckOutcome>),
    /// Applied; the outcomes come with this ticket from
    /// [`SharePartitions::take_acks`] once written, or a retriable code if
    /// the write failed.
    Waiting(u64),
}

/// An acknowledgement applied in memory and waiting for its write.
#[derive(Debug)]
struct Waiter {
    ticket: u64,
    outcomes: Vec<AckOutcome>,
}

/// How often the dead-letter topic is tried for a run of records before they are archived without, Kafka's
/// `MAX_REQUEST_ATTEMPTS`.
const LETTER_ATTEMPTS: u32 = 5;

/// The most writes to dead-letter topics on their way from one node: each holds what it copies in memory, decompressed.
const MAX_WRITES: usize = 16;

/// The most of them for one tenant, so that topics of its own that take nothing leave room for the others'.
const MAX_TENANT_WRITES: usize = 4;

/// How long a run waits, and how often, while the node's metadata state may be behind and does not know the topic. That
/// is no try; after so many it counts as one.
const LETTER_WAIT: Duration = Duration::from_secs(2);
const LETTER_WAITS: u32 = 15;

/// Records that went into archiving together, with tries and a time of their own, as each of Kafka's
/// `ProduceRequestHandler`s has.
#[derive(Debug, Clone, PartialEq, Eq)]
struct Run {
    archive: Archive,
    /// When they may be written: at once, or after the backoff of the last try.
    due_at: Instant,
    attempts: u32,
    waits: u32,
}

/// Records on their way to the dead-letter topic.
#[derive(Debug, Default)]
struct DeadLetters {
    /// They went into archiving in the write in flight: until it succeeded a failover would deliver them again.
    unwritten: Vec<Archive>,
    /// Written as archiving, by first offset. All that are due go into one write; runs are never joined, so none
    /// takes over the tries of another.
    ready: BTreeMap<i64, Run>,
    /// A write for this partition is on its way.
    sent: bool,
}

impl DeadLetters {
    fn is_empty(&self) -> bool {
        self.unwritten.is_empty() && self.ready.is_empty()
    }

    /// `archives` are written as archiving: due from `now` on.
    fn add(&mut self, archives: Vec<Archive>, now: Instant) {
        let run = |archive: Archive| (archive.first, Run { archive, due_at: now, attempts: 0, waits: 0 });
        self.ready.extend(archives.into_iter().map(run));
    }
}

/// What a group's partition has to write to its dead-letter topic now ([`SharePartitions::due_runs`]).
#[derive(Debug)]
pub(super) struct DueLetters {
    pub(super) key: ShareKey,
    /// The data partition's group.
    pub(super) group: GroupId,
    /// The runs that are due, in order of their offsets; at least one.
    pub(super) archives: Vec<Archive>,
    /// The group's dead-letter topic as it is configured now, if it still has one.
    pub(super) dlq: Option<DlqConfig>,
}

/// A write to a dead-letter topic on its way.
#[derive(Debug)]
struct LettersSent {
    key: ShareKey,
    generation: u64,
    topic: String,
    /// The topic's partitions: a share partition writes to that of its number modulo them.
    partitions: u32,
    at: Instant,
    /// The first offsets of the runs it was made of: only these are archived when it succeeds, not one that came since.
    runs: Vec<i64>,
}

impl LettersSent {
    /// Whether the share partition of `key`, with dead-letter topic `topic`, writes to the same partition.
    fn same_target(&self, key: &ShareKey, topic: &str) -> bool {
        self.key.0 == key.0 && self.topic == topic && self.key.3 % self.partitions == key.3 % self.partitions
    }
}

/// What became of a write to a dead-letter topic.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum LetterOutcome {
    /// Written up to and with this offset.
    Written(i64),
    /// This node may not know the topic yet: no try, but not for ever.
    Wait(String),
    /// Not written, or nobody knows: worth another try.
    Retry(String),
    /// The topic takes nothing now.
    Refused(String),
    /// The topic does not take this batch, which goes up to and with the offset.
    RefusedBatch(i64, String),
}

/// A loaded share partition.
#[derive(Debug)]
struct Loaded {
    /// The data partition's group and the term the state was loaded in.
    group: GroupId,
    term: u64,
    generation: u64,
    partition: SharePartition,
    /// The start offset was resolved here and no write holding it has
    /// succeeded yet: nothing is served until one has.
    start_unwritten: bool,
    /// The last write did not get through: another is due though nothing may have changed since.
    unwritten: bool,
    /// The number of the last write sent: a copy of an earlier one that arrives late changes nothing.
    written: u64,
    /// A write in flight and the acknowledgements it answers.
    writing: Option<Vec<Waiter>>,
    /// Acknowledgements applied since that write was taken: the next one
    /// answers them.
    waiting: Vec<Waiter>,
    /// Holders this node has seen as members of the group: one that is no
    /// longer a member gives its records back.
    members: BTreeSet<String>,
    /// The number of the last read that checks the state is still the coordinator's; nothing is served until its
    /// answer came.
    check: Option<u64>,
    /// The number of a read that checks the same while the partition is served, and when the last one was sent (or
    /// the partition loaded).
    background: Option<u64>,
    asked_at: Instant,
    /// Since when the group has no share session here: dropped [`IDLE_FOR`] later, once settled.
    idle: Option<Instant>,
    dead: DeadLetters,
    /// Records given up in the write in flight: counted once it succeeded, since they come back if it does not.
    giving_up: u64,
}

/// The most share partitions a node keeps counts for, and the most bytes of tenants and group ids in their keys:
/// groups come and go, and nothing tells every node when. Checked once a round ([`SharePartitions::trim_counts`]).
const MAX_COUNTED: usize = 10_000;
const MAX_COUNTED_BYTES: usize = 4 << 20;

/// What a node counts of a share partition while it leads it, for `DescribeMetrics` and `/metrics`; kept when the
/// partition is dropped from memory.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(crate) struct ShareCounts {
    /// Records given up, once written so.
    pub(crate) archived: u64,
    /// Of those, records written to the dead-letter topic.
    pub(crate) letters: u64,
    /// Of those, records archived without a copy because the topic did not take them, Kafka's failed produces to it
    /// that were not tried again.
    pub(crate) letters_failed: u64,
}

/// The counts of one share partition and when they last changed, by [`SharePartitions::changes`].
#[derive(Debug, Clone, Copy, Default)]
struct Counted {
    counts: ShareCounts,
    at: u64,
}

/// The bytes a key of a share partition takes, but for what is the same in all of them.
fn key_bytes(key: &ShareKey) -> usize {
    key.0.len() + key.1.len()
}

/// What an outcome decided for dead letters ([`decide_letters`]).
#[derive(Debug, Default)]
struct LettersDecided {
    /// Some records are archived now.
    archived: bool,
    /// Records the topic has.
    written: u64,
    /// Records archived without a copy.
    lost: u64,
}

#[derive(Debug)]
enum Slot {
    /// `check`: a session took it in meanwhile, so what the claim finds may be from before that; `idle` as
    /// [`Loaded::idle`].
    Loading {
        group: GroupId,
        term: u64,
        generation: u64,
        check: bool,
        idle: Option<Instant>,
    },
    Failed {
        until: Instant,
        code: ErrorCode,
    },
    Ready(Box<Loaded>),
}

/// The share partitions of this node. See the module docs.
#[derive(Debug, Default)]
pub(crate) struct SharePartitions {
    slots: BTreeMap<ShareKey, Slot>,
    next_generation: u64,
    next_ticket: u64,
    jobs: Vec<ShareJob>,
    acks: Vec<(u64, Result<Vec<AckOutcome>, ErrorCode>)>,
    /// The metadata state's applied index when the configs were last read.
    configs_at: Option<u64>,
    /// Something a waiting fetch may now find changed: a partition loaded or written, records released or
    /// acknowledged, a lock that ran out, a failed load that may be tried again, a partition no longer led here.
    changed: bool,
    /// Writes to dead-letter topics on their way from this node by number, those of partitions dropped since included.
    letters_sent: BTreeMap<u64, LettersSent>,
    /// The partition whose dead letters went last: the others come before it again.
    letters_after: Option<ShareKey>,
    /// What was counted so far; only partitions with something to count.
    counts: BTreeMap<ShareKey, Counted>,
    /// [`key_bytes`] of `counts`, and how often one of them changed.
    counted_bytes: usize,
    changes: u64,
}

/// The group that replicates `partition` of `resource`.
fn data_group(view: &ClusterView<'_>, resource: u64, partition: u32) -> Option<GroupId> {
    let stream = view.streams.iter().find(|s| s.resource_id == resource)?;
    stream.partitions.get(partition as usize).copied()
}

/// The term `g` is led in here, once its leader applied an entry of it.
pub(crate) fn leading_term<R: Runtime, S: StateMachine>(groups: &Groups<R, S>, g: GroupId) -> Option<u64> {
    let replica = groups.get(&g)?;
    let raft = replica.raft_ref();
    (raft.role() == Role::Leader && raft.log().term_at(replica.applied()) == Some(raft.term())).then(|| raft.term())
}

/// The leader epoch a term stands for (Kafka's is an `int32`).
fn epoch(term: u64) -> i32 {
    i32::try_from(term).unwrap_or(i32::MAX)
}

/// The metadata state this node applied, if it holds the group.
fn metadata<'a, R: Runtime, S: StateMachine>(
    view: &ClusterView<'_>,
    groups: &'a Groups<R, S>,
) -> Option<&'a Replica<R, S>> {
    view.admin.metadata.and_then(|g| groups.get(&g))
}

/// The share settings of `group` in `tenant` as this node's metadata state has them.
pub(crate) fn share_config_of<R: Runtime, S: StateMachine>(
    view: &ClusterView<'_>,
    groups: &Groups<R, S>,
    tenant: &str,
    group: &str,
) -> ShareConfig {
    let empty = GroupConfigs::new();
    let state = metadata(view, groups).map(|m| m.metadata());
    let configs = state.map_or(&empty, |s| s.group_config(tenant, group));
    group::share_config(configs, &view.node.kafka_group_defaults)
}

fn configs_of<'a>(state: Option<&'a MetadataState>, key: &ShareKey, empty: &'a GroupConfigs) -> &'a GroupConfigs {
    state.map_or(empty, |s| s.group_config(&key.0, &key.1))
}

impl SharePartitions {
    /// [`SharePartitions::partition_in`] for the partition's group as `view` has it.
    // Requests know the partition's group (`partition_in`); the tests let it be looked up.
    #[cfg(test)]
    pub(crate) fn partition<R: Runtime, S: StateMachine>(
        &mut self,
        key: &ShareKey,
        view: &ClusterView<'_>,
        groups: &Groups<R, S>,
    ) -> Result<Option<&mut SharePartition>, ErrorCode> {
        self.partition_in(key, data_group(view, key.2, key.3), view, groups)
    }

    /// The share partition of `key`, whose partition's group is `group`, `None` if there is none (a request for many
    /// partitions looks its streams up once): `Ok(None)` while it loads (the load starts now if it had not), `Err`
    /// where it is not served: `NOT_LEADER` if this node does not lead the data partition or has not applied an entry
    /// of its term, `UNKNOWN_RESOURCE` for a partition the node does not know, and the code of a load that just
    /// failed.
    pub(crate) fn partition_in<R: Runtime, S: StateMachine>(
        &mut self,
        key: &ShareKey,
        group: Option<GroupId>,
        view: &ClusterView<'_>,
        groups: &Groups<R, S>,
    ) -> Result<Option<&mut SharePartition>, ErrorCode> {
        let g = group.ok_or(ErrorCode::UNKNOWN_RESOURCE)?;
        let term = leading_term(groups, g).ok_or(ErrorCode::NOT_LEADER)?;
        match self.slots.get(key) {
            // A start resolved here is served only once written, so a failover finds the same one.
            Some(Slot::Ready(l)) if l.group == g && l.term == term && (l.start_unwritten || l.check.is_some()) => {
                return Ok(None);
            }
            Some(Slot::Ready(l)) if l.group == g && l.term == term => {}
            Some(Slot::Loading { group, term: t, .. }) if *group == g && *t == term => return Ok(None),
            Some(Slot::Failed { until, code }) if view.now < *until => return Err(*code),
            _ => {
                self.drop_slot(key, ErrorCode::NOT_LEADER);
                self.load(key, g, term);
                return Ok(None);
            }
        }
        match self.slots.get_mut(key) {
            Some(Slot::Ready(l)) => Ok(Some(&mut l.partition)),
            _ => unreachable!("matched as loaded above"),
        }
    }

    /// [`SharePartitions::acknowledge_in`] for the partition's group as `view` has it.
    #[cfg(test)]
    pub(crate) fn acknowledge<R: Runtime, S: StateMachine>(
        &mut self,
        key: &ShareKey,
        member: &str,
        acks: &[AckBatch],
        view: &ClusterView<'_>,
        groups: &Groups<R, S>,
    ) -> ShareAck {
        self.acknowledge_in(key, data_group(view, key.2, key.3), member, acks, view, groups)
    }

    /// Acknowledges for `member` (Kafka's `ShareAcknowledge`, and the
    /// acknowledgements a `ShareFetch` carries) on the partition whose group
    /// is `group`: applied at once, answered once the state that holds it is
    /// written. See [`ShareAck`].
    pub(crate) fn acknowledge_in<R: Runtime, S: StateMachine>(
        &mut self,
        key: &ShareKey,
        group: Option<GroupId>,
        member: &str,
        acks: &[AckBatch],
        view: &ClusterView<'_>,
        groups: &Groups<R, S>,
    ) -> ShareAck {
        let now_ms = crate::throttle::millis(view.now);
        let outcomes = match self.partition_in(key, group, view, groups) {
            Err(code) => return ShareAck::Refused(code),
            Ok(None) => return ShareAck::Loading,
            Ok(Some(p)) => p.acknowledge(now_ms, member, acks),
        };
        let Some(Slot::Ready(l)) = self.slots.get_mut(key) else { unreachable!("loaded above") };
        // A refusal changed nothing (the call is all or nothing).
        if outcomes.iter().any(|o| o.error.is_some()) {
            return ShareAck::Answered(outcomes);
        }
        self.changed = true;
        let ticket = self.next_ticket;
        if l.partition.dirty() {
            // Changed since the last write was taken: the next one holds it.
            l.waiting.push(Waiter { ticket, outcomes });
            write_if_due(key, l, &mut self.jobs);
        } else if let Some(writing) = &mut l.writing {
            // Nothing new, yet what it asks for may exist only in the write in flight (an acknowledgement sent
            // again finds its offsets below the start already): that write answers it, or its failure does.
            writing.push(Waiter { ticket, outcomes });
        } else {
            // Nothing new and nothing in flight: what memory holds is written.
            return ShareAck::Answered(outcomes);
        }
        self.next_ticket += 1;
        ShareAck::Waiting(ticket)
    }

    /// A share session took in the partition of `key`: if it is held here, the state it was loaded with is
    /// compared with the coordinator's before it serves anything more (see the module docs): at once where this node
    /// leads the coordinator group and applied an entry of its term, else once its leader answered.
    pub(crate) fn check<R: Runtime, S: StateMachine>(
        &mut self,
        key: &ShareKey,
        view: &ClusterView<'_>,
        groups: &Groups<R, S>,
    ) {
        let l = match self.slots.get_mut(key) {
            Some(Slot::Loading { check, idle, .. }) => {
                (*check, *idle) = (true, None);
                return;
            }
            Some(Slot::Ready(l)) => l,
            _ => return,
        };
        l.idle = None;
        let Some(coordinator) = view.coordinator.filter(|g| leading_term(groups, *g).is_some()) else {
            return check_state(key, l, &mut self.next_generation, &mut self.jobs);
        };
        l.check = None;
        let id = ids::key(&key.0, view.access.incarnation(&key.0), &key.1);
        let held = groups[&coordinator].coordinator().shares().get(&id, key.2, key.3);
        if !held.is_some_and(|h| l.at(h.leader_epoch, h.settled.state_epoch)) {
            self.drop_slot(key, ErrorCode::NOT_LEADER);
        }
    }

    /// The last share session of `group` in `tenant` on this node ended: its partitions held here go later ([`IDLE_FOR`]).
    pub(crate) fn group_idle(&mut self, tenant: &str, group: &str, now: Instant) {
        let of = |r, p| (tenant.to_string(), group.to_string(), r, p);
        for (_, slot) in self.slots.range_mut(of(0, 0)..=of(u64::MAX, u32::MAX)) {
            match slot {
                Slot::Ready(l) => l.idle = Some(now),
                Slot::Loading { idle, .. } => *idle = Some(now),
                Slot::Failed { .. } => {}
            }
        }
    }

    /// Gives back what `member` holds of the share partition of `key`, if it is loaded here: its share session
    /// ended. Written in the background with the next changes.
    pub(crate) fn release(&mut self, key: &ShareKey, member: &str) {
        if let Some(Slot::Ready(l)) = self.slots.get_mut(key) {
            l.partition.release_member(member);
            self.changed = true;
            write_if_due(key, l, &mut self.jobs);
        }
    }

    /// Archives the offsets of `gaps` a fetch would read next ([`SharePartition::skip_gaps`]), written in the
    /// background. Returns whether anything changed.
    pub(crate) fn skip_gaps(&mut self, key: &ShareKey, gaps: &[Range]) -> bool {
        let Some(Slot::Ready(l)) = self.slots.get_mut(key) else { return false };
        let skipped = l.partition.skip_gaps(gaps);
        if skipped {
            write_if_due(key, l, &mut self.jobs);
        }
        skipped
    }

    /// Archives the offsets of `gaps` among what `member` just `acquired` and returns the rest
    /// ([`SharePartition::archive_gaps`]), written in the background.
    pub(crate) fn archive_gaps(
        &mut self,
        key: &ShareKey,
        member: &str,
        acquired: Vec<Acquired>,
        gaps: &[Range],
    ) -> Vec<Acquired> {
        let Some(Slot::Ready(l)) = self.slots.get_mut(key) else { return acquired };
        let left = l.partition.archive_gaps(member, acquired, gaps);
        write_if_due(key, l, &mut self.jobs);
        left
    }

    /// Whether something changed that a waiting fetch may find ([`SharePartitions::changed`]); cleared.
    pub(crate) fn take_changed(&mut self) -> bool {
        std::mem::take(&mut self.changed)
    }

    /// The requests for the node to send.
    pub(crate) fn take_jobs(&mut self) -> Vec<ShareJob> {
        std::mem::take(&mut self.jobs)
    }

    /// Acknowledgements decided since the last call, by ticket: their
    /// outcomes once written, or the retriable code to answer.
    pub(crate) fn take_acks(&mut self) -> Vec<(u64, Result<Vec<AckOutcome>, ErrorCode>)> {
        std::mem::take(&mut self.acks)
    }

    /// The coordinator answered a job (or could not be reached).
    pub(crate) async fn answered<R: Runtime, S: StateMachine>(
        &mut self,
        key: &ShareKey,
        generation: u64,
        answer: ShareAnswer,
        view: &ClusterView<'_>,
        groups: &Groups<R, S>,
    ) -> Result<(), Error> {
        match answer {
            ShareAnswer::Read(read) => {
                if let Some(Slot::Ready(l)) = self.slots.get_mut(key) {
                    if l.background == Some(generation) {
                        l.background = None;
                        match read {
                            Ok(r) if r.found && l.at(r.leader_epoch, r.state_epoch) => {}
                            Ok(_) => self.drop_slot(key, ErrorCode::NOT_LEADER),
                            // Asked again later; a write that fails tells sooner.
                            Err(code) => tracing::debug!(?key, %code, "a share partition's state could not be checked"),
                        }
                        return Ok(());
                    }
                    if l.check != Some(generation) {
                        return Ok(());
                    }
                    self.changed = true;
                    match read {
                        Ok(r) if r.found && l.at(r.leader_epoch, r.state_epoch) => {
                            l.check = None;
                        }
                        // Altered, deleted or claimed by a newer leader: the next request loads what is there now.
                        Ok(_) => self.drop_slot(key, ErrorCode::NOT_LEADER),
                        // Asked again: other members may hold records here, which a new load would hand out twice.
                        Err(code) => {
                            tracing::debug!(?key, %code, "a share partition's state could not be checked");
                            check_state(key, l, &mut self.next_generation, &mut self.jobs);
                        }
                    }
                    return Ok(());
                }
                let Some(&Slot::Loading { group, term, generation: g, check, idle }) = self.slots.get(key) else {
                    return Ok(());
                };
                if g != generation {
                    return Ok(());
                }
                if leading_term(groups, group) != Some(term) {
                    self.slots.remove(key);
                    self.changed = true;
                    return Ok(());
                }
                let slot = match read {
                    Ok(resp) => match loaded(key, (group, term, generation), &resp, view, groups).await? {
                        Ok(l) => Slot::Ready(Box::new(Loaded { idle, ..l })),
                        Err(code) => {
                            tracing::debug!(?key, %code, "a share partition's claimed state cannot be loaded");
                            Slot::Failed { until: view.now + LOAD_RETRY, code }
                        }
                    },
                    // A newer leader claimed the state: this node is deposed and does not know it yet.
                    Err(ErrorCode::FENCED_STATE_EPOCH) => {
                        Slot::Failed { until: view.now + LOAD_RETRY, code: ErrorCode::NOT_LEADER }
                    }
                    // No share group with members: nothing was claimed.
                    Err(ErrorCode::GROUP_NOT_FOUND) => {
                        Slot::Failed { until: view.now + LOAD_RETRY, code: ErrorCode::GROUP_NOT_FOUND }
                    }
                    Err(code) => {
                        tracing::debug!(?key, %code, "a share partition did not load");
                        Slot::Failed { until: view.now + LOAD_RETRY, code: ErrorCode::COORDINATOR_NOT_AVAILABLE }
                    }
                };
                self.slots.insert(key.clone(), slot);
                self.changed = true;
                if let Some(Slot::Ready(l)) = self.slots.get_mut(key) {
                    write_if_due(key, l, &mut self.jobs);
                }
                if check {
                    self.check(key, view, groups);
                }
            }
            ShareAnswer::Written(code) => {
                let Some(Slot::Ready(l)) = self.slots.get_mut(key) else { return Ok(()) };
                if l.generation != generation || l.writing.is_none() {
                    return Ok(());
                }
                if code == ErrorCode::NONE {
                    // Every write holds the start: a resolved one is written now.
                    self.changed |= l.start_unwritten;
                    l.start_unwritten = false;
                    self.changed |= l.partition.written();
                    let archives = std::mem::take(&mut l.dead.unwritten);
                    l.dead.add(archives, view.now);
                    let given_up = std::mem::take(&mut l.giving_up);
                    let done = l.writing.take().expect("checked");
                    self.acks.extend(done.into_iter().map(|w| (w.ticket, Ok(w.outcomes))));
                    write_if_due(key, l, &mut self.jobs);
                    self.count(key, ShareCounts { archived: given_up, ..Default::default() });
                    return Ok(());
                }
                // The coordinator could not be reached in time, and the write may or may not apply: made again, with
                // what changed since.
                if code == ErrorCode::COORDINATOR_NOT_AVAILABLE {
                    tracing::debug!(?key, "a share partition's write did not get through; it is made again");
                    let waiters = l.writing.take().expect("checked");
                    l.waiting.splice(0..0, waiters);
                    l.unwritten = true;
                    write_if_due(key, l, &mut self.jobs);
                    return Ok(());
                }
                // Fenced: a newer leader claimed the state, or it was altered or deleted. Or refused for good.
                tracing::debug!(?key, %code, "a share partition's write failed; it is loaded again");
                let answer = if code == ErrorCode::FENCED_STATE_EPOCH {
                    ErrorCode::NOT_LEADER
                } else {
                    ErrorCode::COORDINATOR_NOT_AVAILABLE
                };
                self.drop_slot(key, answer);
                self.slots.insert(key.clone(), Slot::Failed { until: view.now + LOAD_RETRY, code: answer });
            }
        }
        Ok(())
    }

    /// The round's work on every share partition: see the module docs.
    pub(crate) fn round<R: Runtime, S: StateMachine>(&mut self, view: &ClusterView<'_>, groups: &Groups<R, S>) {
        let now_ms = crate::throttle::millis(view.now);
        let keys: Vec<ShareKey> = self.slots.keys().cloned().collect();
        for key in &keys {
            let led = data_group(view, key.2, key.3).and_then(|g| leading_term(groups, g).map(|t| (g, t)));
            match self.slots.get(key) {
                Some(Slot::Loading { group, term, .. }) if led != Some((*group, *term)) => {
                    self.slots.remove(key);
                    self.changed = true;
                }
                Some(Slot::Ready(l)) if led != Some((l.group, l.term)) => self.drop_slot(key, ErrorCode::NOT_LEADER),
                Some(Slot::Failed { until, .. }) if view.now >= *until => {
                    self.slots.remove(key);
                    self.changed = true;
                }
                // Nothing is lost: what it holds is written, and whoever needs it next loads it.
                Some(Slot::Ready(l)) if l.idle.is_some_and(|at| view.now >= at + IDLE_FOR) && l.settled() => {
                    self.slots.remove(key);
                }
                _ => {}
            }
        }

        // The group configs, taken up when the metadata state moved.
        let meta = metadata(view, groups);
        let at = meta.map(|m| m.applied());
        if at != self.configs_at {
            self.configs_at = at;
            let empty = GroupConfigs::new();
            let state = meta.map(|m| m.metadata());
            for (key, slot) in &mut self.slots {
                if let Slot::Ready(l) = slot {
                    let config = group::share_config(configs_of(state, key, &empty), &view.node.kafka_group_defaults);
                    if config != *l.partition.config() {
                        l.partition.set_config(config);
                    }
                }
            }
        }

        // Members gone from the group, and states altered or deleted, as this node's replica of the coordinator group
        // applied it.
        let coordinator = view.coordinator.and_then(|g| groups.get(&g)).map(|r| r.coordinator());
        let current = coordinator.is_some() && view.coordinator.is_some_and(|g| !view.lagging.contains(&g));
        let mut outdated = Vec::new();
        for (key, slot) in &mut self.slots {
            let Slot::Ready(l) = slot else { continue };
            if let Some(c) = coordinator {
                let gk = ids::key(&key.0, view.access.incarnation(&key.0), &key.1);
                let (leader_epoch, state_epoch) = (l.partition.leader_epoch(), l.partition.state_epoch());
                if c.shares().outdates(&gk, key.2, key.3, leader_epoch, state_epoch) {
                    outdated.push(key.clone());
                    continue;
                }
                let members = c.groups().groups.get(&gk).filter(|g| g.kind == GroupKind::Share).map(|g| &g.members);
                let present = |m: &String| members.is_some_and(|ms| ms.contains_key(m));
                for holder in l.partition.holders() {
                    if present(&holder) {
                        l.members.insert(holder);
                    } else if l.members.remove(&holder) {
                        l.partition.release_member(&holder);
                        self.changed = true;
                    }
                }
                l.members.retain(|m| present(m));
            }
            if !current
                && l.idle.is_none()
                && l.check.is_none()
                && l.background.is_none()
                && view.now >= l.asked_at + CHECK_EVERY
            {
                l.background = Some(ask_state(key, &mut self.next_generation, &mut self.jobs));
                l.asked_at = view.now;
            }
            self.changed |= !l.partition.tick(now_ms).is_empty();
            write_if_due(key, l, &mut self.jobs);
        }
        for key in outdated {
            self.drop_slot(&key, ErrorCode::NOT_LEADER);
        }

        self.trim_counts(|(tenant, group, stream, partition)| {
            // A state that may be behind may not know what is new.
            let no_stream = !view.metadata_behind && data_group(view, *stream, *partition).is_none();
            // Only a deletion takes a share group away; without a current replica nobody can tell.
            let key = ids::key(tenant, view.access.incarnation(tenant), group);
            no_stream || (current && coordinator.is_some_and(|c| !c.groups().groups.contains_key(&key)))
        });
    }

    /// The partitions with dead letters due, the one after the partition served last first.
    pub(super) fn due_letters(&self, now: Instant) -> Vec<ShareKey> {
        let due = |l: &Loaded| {
            // One being compared with the coordinator's state may be altered since: what it gives up may be another's
            // to deliver.
            !l.dead.sent && l.check.is_none() && l.dead.ready.values().any(|r| r.due_at <= now)
        };
        let keys = self.slots.iter().filter(|(_, slot)| matches!(slot, Slot::Ready(l) if due(l))).map(|(k, _)| k);
        let mut keys: Vec<ShareKey> = keys.cloned().collect();
        if let Some(after) = &self.letters_after {
            let first = keys.iter().position(|k| k > after).unwrap_or(0);
            keys.rotate_left(first);
        }
        keys
    }

    /// Every run of `key` that is due, if there is a place for a write: at most [`MAX_WRITES`] of the node and
    /// [`MAX_TENANT_WRITES`] of a tenant, and one to a partition of a topic, since the next would wait behind it in the
    /// node's producer and fail as it does.
    pub(super) fn due_runs(&self, key: &ShareKey, now: Instant) -> Option<DueLetters> {
        let Some(Slot::Ready(l)) = self.slots.get(key) else { return None };
        let dlq = l.partition.config().dlq.clone();
        let sent = || self.letters_sent.values();
        if sent().count() >= MAX_WRITES
            || sent().filter(|s| s.key.0 == key.0).count() >= MAX_TENANT_WRITES
            || dlq.as_ref().is_some_and(|d| sent().any(|s| s.same_target(key, &d.topic)))
        {
            return None;
        }
        let archives: Vec<Archive> = l.dead.ready.values().filter(|r| r.due_at <= now).map(|r| r.archive).collect();
        (!archives.is_empty()).then(|| DueLetters { key: key.clone(), group: l.group, archives, dlq })
    }

    /// The due letters of `key` are being written to `topic`, which has `partitions` partitions; the write's number.
    pub(super) fn letters_on_their_way(
        &mut self,
        key: &ShareKey,
        topic: &str,
        partitions: u32,
        now: Instant,
    ) -> Option<u64> {
        let Some(Slot::Ready(l)) = self.slots.get_mut(key) else { return None };
        l.dead.sent = true;
        let runs = l.dead.ready.values().filter(|r| r.due_at <= now).map(|r| r.archive.first).collect();
        let write = self.next_generation;
        self.next_generation += 1;
        let (key, generation, topic) = (key.clone(), l.generation, topic.to_string());
        self.letters_after = Some(key.clone());
        self.letters_sent.insert(write, LettersSent { key, generation, topic, partitions, at: now, runs });
        Some(write)
    }

    /// The write numbered `write` ended. What it says of the topic holds for every partition whose letters were due
    /// when it started and go to the same place: each run has a try less, so they do not fail one after another. Of an
    /// earlier load, what was written changes nothing: the records were found archiving again.
    pub(super) fn letters_answered(&mut self, write: u64, outcome: &LetterOutcome, now: Instant) {
        let Some(sent) = self.letters_sent.remove(&write) else { return };
        let mut counted = Vec::new();
        for (key, slot) in &mut self.slots {
            let Slot::Ready(l) = slot else { continue };
            if *key == sent.key && l.generation == sent.generation {
                l.dead.sent = false;
            } else if matches!(outcome, LetterOutcome::Written(_) | LetterOutcome::RefusedBatch(..))
                || l.dead.sent
                || l.check.is_some()
                || !l.partition.config().dlq.as_ref().is_some_and(|d| sent.same_target(key, &d.topic))
            {
                continue;
            }
            let decided = decide_letters(key, l, outcome, (&sent.runs, sent.at), now);
            self.changed |= decided.archived;
            write_if_due(key, l, &mut self.jobs);
            counted.push((key.clone(), decided));
        }
        for (key, d) in counted {
            self.count(&key, ShareCounts { archived: 0, letters: d.written, letters_failed: d.lost });
        }
    }

    /// The due letters of `key` cannot be sent.
    pub(super) fn letters_not_sent(&mut self, key: &ShareKey, outcome: &LetterOutcome, now: Instant) {
        if let Some(Slot::Ready(l)) = self.slots.get_mut(key) {
            let d = decide_letters(key, l, outcome, (&[], now), now);
            self.changed |= d.archived;
            write_if_due(key, l, &mut self.jobs);
            self.count(key, ShareCounts { archived: 0, letters: d.written, letters_failed: d.lost });
        }
    }

    /// Adds `more` to what is counted of `key`.
    pub(crate) fn count(&mut self, key: &ShareKey, more: ShareCounts) {
        if more == ShareCounts::default() {
            return;
        }
        if !self.counts.contains_key(key) {
            self.counted_bytes += key_bytes(key);
        }
        self.changes += 1;
        let c = self.counts.entry(key.clone()).or_default();
        c.at = self.changes;
        c.counts.archived += more.archived;
        c.counts.letters += more.letters;
        c.counts.letters_failed += more.letters_failed;
    }

    /// Drops counts while there are more than [`MAX_COUNTED`] or [`MAX_COUNTED_BYTES`]: first those `gone` says are of
    /// a deleted group or stream, then those that changed longest ago, down to nine tenths of both, so that it is not
    /// done again with every new one.
    fn trim_counts(&mut self, gone: impl Fn(&ShareKey) -> bool) {
        if self.counts.len() <= MAX_COUNTED && self.counted_bytes <= MAX_COUNTED_BYTES {
            return;
        }
        let mut order: Vec<(bool, u64, ShareKey)> =
            self.counts.iter().map(|(key, c)| (!gone(key), c.at, key.clone())).collect();
        order.sort();
        for (live, _, key) in order {
            let fits = self.counts.len() <= MAX_COUNTED / 10 * 9 && self.counted_bytes <= MAX_COUNTED_BYTES / 10 * 9;
            if live && fits {
                break;
            }
            self.counts.remove(&key);
            self.counted_bytes -= key_bytes(&key);
        }
    }

    /// Every share partition this node holds or counted something of: its offsets in flight, 0 while it is not
    /// held, and its counts.
    pub(crate) fn observe(&self) -> impl Iterator<Item = (&ShareKey, u64, ShareCounts)> {
        let held = self.slots.iter().filter_map(|(key, slot)| match slot {
            Slot::Ready(l) => Some((key, l.partition.in_flight().unsigned_abs())),
            _ => None,
        });
        let mut all: BTreeMap<&ShareKey, (u64, ShareCounts)> =
            self.counts.iter().map(|(key, c)| (key, (0, c.counts))).collect();
        for (key, in_flight) in held {
            all.entry(key).or_default().0 = in_flight;
        }
        all.into_iter().map(|(key, (in_flight, counts))| (key, in_flight, counts))
    }

    /// Drops the partition of `key`, answering what waits for its writes
    /// with `code`. Its acquisitions are gone: whoever loads it next finds
    /// those records available. A fetch that waits for it here is told where
    /// to go instead.
    fn drop_slot(&mut self, key: &ShareKey, code: ErrorCode) {
        if let Some(Slot::Ready(l)) = self.slots.remove(key) {
            self.changed = true;
            let l = *l;
            let waiters = l.writing.into_iter().flatten().chain(l.waiting);
            self.acks.extend(waiters.map(|w| (w.ticket, Err(code))));
        }
    }

    /// Starts loading `key` for the leader of `group` in `term`.
    fn load(&mut self, key: &ShareKey, group: GroupId, term: u64) {
        let generation = self.next_generation;
        self.next_generation += 1;
        let request = ReadShareStateRequest {
            group: key.1.clone(),
            tenant: key.0.clone(),
            resource: key.2,
            partition: key.3,
            leader_epoch: epoch(term),
        };
        self.jobs.push(ShareJob { key: key.clone(), generation, request: ShareRequest::Read(request) });
        self.slots.insert(key.clone(), Slot::Loading { group, term, generation, check: false, idle: None });
    }

    /// Whether `key` is loaded, for tests.
    #[cfg(test)]
    pub(crate) fn is_loaded(&self, key: &ShareKey) -> bool {
        matches!(self.slots.get(key), Some(Slot::Ready(l)) if !l.start_unwritten)
    }
}

/// The partition a claimed state builds, its start resolved where it has
/// none. `NOT_LEADER` for a state claimed by a newer leader epoch (this node
/// was deposed) or a data partition no longer here; `COORDINATOR_NOT_AVAILABLE`
/// for an answer that does not read as a state claimed for this epoch.
async fn loaded<R: Runtime, S: StateMachine>(
    key: &ShareKey,
    (group, term, generation): (GroupId, u64, u64),
    resp: &ReadShareStateResponse,
    view: &ClusterView<'_>,
    groups: &Groups<R, S>,
) -> Result<Result<Loaded, ErrorCode>, Error> {
    if resp.found && resp.leader_epoch > epoch(term) {
        return Ok(Err(ErrorCode::NOT_LEADER));
    }
    if !resp.found || resp.leader_epoch != epoch(term) {
        return Ok(Err(ErrorCode::COORDINATOR_NOT_AVAILABLE));
    }
    let Some(mut settled): Option<Settled> = settled_of_answer(resp) else {
        return Ok(Err(ErrorCode::COORDINATOR_NOT_AVAILABLE));
    };
    let empty = GroupConfigs::new();
    let state = metadata(view, groups).map(|m| m.metadata());
    let configs = configs_of(state, key, &empty);
    let config: ShareConfig = group::share_config(configs, &view.node.kafka_group_defaults);
    let start_unwritten = settled.start_offset < 0;
    if start_unwritten {
        let Some(replica) = groups.get(&group) else { return Ok(Err(ErrorCode::NOT_LEADER)) };
        let start = match group::share_reset(configs, &view.node.kafka_group_defaults) {
            ShareReset::Earliest => replica.log_start(),
            // The high watermark whatever the isolation, as Kafka's `offsetForLatestTimestamp` reads it
            // (`READ_UNCOMMITTED`); a read_committed group then waits there for the last stable offset.
            ShareReset::Latest => replica.readable_end(false),
            // Kafka finds no offset where no record is as new, and fails to load the partition until one comes; the
            // end, `ListOffsets`' answer, delivers that one too and does not have every fetch claim the state again.
            ShareReset::ByDuration(ms) => {
                let at = i64::try_from(view.unix_ms).unwrap_or(i64::MAX).saturating_sub(ms);
                let end = replica.readable_end(false);
                record_by_time(replica.log(), replica.log_start(), at, end).await?.map_or(end, |(offset, ..)| offset)
            }
        };
        let Ok(start) = i64::try_from(start) else { return Ok(Err(ErrorCode::COORDINATOR_NOT_AVAILABLE)) };
        settled.start_offset = start;
        settled.batches.retain(|b| b.last >= start);
        if let Some(b) = settled.batches.first_mut() {
            b.first = b.first.max(start);
        }
    }
    let mut partition = SharePartition::new(config, settled, epoch(term));
    // What the state holds as archiving is written so already: it goes on from there.
    let mut dead = DeadLetters::default();
    dead.add(partition.take_archiving(), view.now);
    Ok(Ok(Loaded {
        group,
        term,
        generation,
        partition,
        start_unwritten,
        unwritten: false,
        written: resp.write,
        writing: None,
        waiting: Vec::new(),
        members: BTreeSet::new(),
        check: None,
        background: None,
        asked_at: view.now,
        idle: None,
        dead,
        giving_up: 0,
    }))
}

impl Loaded {
    /// Whether these are the epochs of the state it was loaded with.
    fn at(&self, leader_epoch: i32, state_epoch: i32) -> bool {
        (leader_epoch, state_epoch) == (self.partition.leader_epoch(), self.partition.state_epoch())
    }

    /// Whether nothing is held by a member and everything is written, the dead letters too.
    fn settled(&self) -> bool {
        self.writing.is_none()
            && !self.start_unwritten
            && !self.unwritten
            && !self.partition.dirty()
            && self.partition.holders().is_empty()
            && self.dead.is_empty()
    }
}

/// Reads the state of `l` as the coordinator holds it, claiming nothing; the answer to an earlier check no longer
/// counts, as it may be from before the session that asks for this one.
fn check_state(key: &ShareKey, l: &mut Loaded, next_generation: &mut u64, jobs: &mut Vec<ShareJob>) {
    l.check = Some(ask_state(key, next_generation, jobs));
}

/// Asks the coordinator's leader for the state of `key`, claiming nothing; the number its answer comes with.
fn ask_state(key: &ShareKey, next_generation: &mut u64, jobs: &mut Vec<ShareJob>) -> u64 {
    let generation = *next_generation;
    *next_generation += 1;
    let request = ReadShareStateRequest {
        group: key.1.clone(),
        tenant: key.0.clone(),
        resource: key.2,
        partition: key.3,
        leader_epoch: -1,
    };
    jobs.push(ShareJob { key: key.clone(), generation, request: ShareRequest::Read(request) });
    generation
}

/// `outcome` for the runs of `l`: what is about a batch for those it was made of, `runs`, and what is about the topic for
/// all that were due `at` the time: archived once written, due again later, or, refused or tried
/// [`LETTER_ATTEMPTS`] times, archived without: Kafka's "Failed to write to DLQ, proceeding to ARCHIVED regardless".
/// They would otherwise hold back the start offset, and with it the whole group, for ever.
fn decide_letters(
    key: &ShareKey,
    l: &mut Loaded,
    outcome: &LetterOutcome,
    (runs, at): (&[i64], Instant),
    now: Instant,
) -> LettersDecided {
    let (through, due): (i64, Vec<i64>) = match outcome {
        LetterOutcome::Written(through) | LetterOutcome::RefusedBatch(through, _) => {
            (*through, runs.iter().copied().filter(|first| first <= through).collect())
        }
        _ => (i64::MAX, l.dead.ready.iter().filter(|(_, r)| r.due_at <= at).map(|(o, _)| *o).collect()),
    };
    let (mut decided, mut reason) = (LettersDecided::default(), "");
    for first in due {
        let Some(mut run) = l.dead.ready.remove(&first) else { continue };
        let mut last = run.archive.last;
        match outcome {
            LetterOutcome::Written(_) => {
                last = last.min(through);
                if last < run.archive.last {
                    // The rest goes on afresh, as Kafka's next round does.
                    l.dead.add(vec![Archive { first: last + 1, ..run.archive }], now);
                }
                decided.written += (last - first + 1).unsigned_abs();
            }
            LetterOutcome::Wait(_) if run.waits < LETTER_WAITS => {
                run.waits += 1;
                run.due_at = now + LETTER_WAIT;
                l.dead.ready.insert(first, run);
                continue;
            }
            LetterOutcome::Wait(_) | LetterOutcome::Retry(_) if run.attempts + 1 < LETTER_ATTEMPTS => {
                run.attempts += 1;
                // Kafka's backoff: doubled from 2 s, at most 30 s.
                run.due_at = now + Duration::from_secs((1 << run.attempts).min(30));
                l.dead.ready.insert(first, run);
                continue;
            }
            LetterOutcome::Wait(why)
            | LetterOutcome::Retry(why)
            | LetterOutcome::Refused(why)
            | LetterOutcome::RefusedBatch(_, why) => {
                decided.lost += (last - first + 1).unsigned_abs();
                reason = why;
            }
        }
        l.partition.archive_done(first, last);
        decided.archived = true;
    }
    if decided.lost > 0 {
        tracing::warn!(
            ?key, records = decided.lost, why = %reason,
            "records a share group gave up are archived without a copy in its dead-letter topic"
        );
    }
    decided
}

/// Sends the whole settled state of `l` when it changed and no write is in
/// flight; the acknowledgements applied so far wait for it.
fn write_if_due(key: &ShareKey, l: &mut Loaded, jobs: &mut Vec<ShareJob>) {
    if l.writing.is_some() || !(l.partition.dirty() || l.start_unwritten || l.unwritten) {
        return;
    }
    let settled = merge_adjacent(&l.partition.settled());
    l.written += 1;
    let request = WriteShareStateRequest {
        group: key.1.clone(),
        tenant: key.0.clone(),
        resource: key.2,
        partition: key.3,
        leader_epoch: l.partition.leader_epoch(),
        state_epoch: settled.state_epoch,
        write: l.written,
        start_offset: settled.start_offset,
        batches: batches_of(&settled),
    };
    l.partition.mark_persisted();
    l.unwritten = false;
    // Beside those of a write that did not get through.
    l.dead.unwritten.extend(l.partition.take_archiving());
    l.giving_up += l.partition.take_given_up();
    l.writing = Some(std::mem::take(&mut l.waiting));
    jobs.push(ShareJob { key: key.clone(), generation: l.generation, request: ShareRequest::Write(request) });
}

impl super::super::Clients {
    /// The share-state requests for the node to send to the coordinator's leader.
    pub(crate) fn take_share_jobs(&mut self) -> Vec<ShareJob> {
        self.shares.take_jobs()
    }

    /// The coordinator's answer to a share-state request, or the code that stands for not reaching it.
    pub(crate) async fn share_answered<R: Runtime, S: StateMachine>(
        &mut self,
        key: &ShareKey,
        generation: u64,
        answer: ShareAnswer,
        view: &ClusterView<'_>,
        groups: &Groups<R, S>,
    ) -> Result<(), Error> {
        self.shares.answered(key, generation, answer, view, groups).await
    }
}

#[cfg(test)]
mod tests;
