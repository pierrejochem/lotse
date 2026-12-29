//! One Raft group, persisted.
//!
//! A [`Replica`] drives a [`RaftGroup`] the way the [`Ready`](lotse_raft::Ready)
//! contract asks, with real I/O on a [`Disk`]:
//!
//! 1. an installed snapshot goes to `snapshot` (written to a temporary
//!    file, synced, renamed over the old one), the state machine is restored
//!    from it and the log restarts right after it;
//! 2. truncations and new entries go to the log, which is synced;
//! 3. the hard state goes to `raft.state`, the same way as the snapshot;
//!    last, because its commit index refers to the log written before;
//! 4. only then are committed batches applied and messages sent.
//!
//! Every Raft entry is one record batch in the log: data batches as the
//! producer sent them (stamped with `base_offset = first - 1` and the term),
//! no-ops and membership changes as Raft control batches. On [`Replica::open`]
//! everything is rebuilt from what is on disk: the state machine from the
//! snapshot, the term runs and configurations from the log; committed
//! entries after the snapshot are applied again.
//!
//! The replica also keeps the state of the partition itself: producers
//! ([`crate::producers`], for idempotence), transactions ([`crate::txns`],
//! for the last stable offset and aborted ranges) and, in a coordinator
//! group, the transaction coordinator's ([`crate::coordinator`]); in a queue
//! group, the queue's settled offsets and delivery counts
//! ([`lotse_queue::QueueLog`]). They follow the log the same way: checked on
//! proposal, noted as entries are appended, cut on truncation, applied in
//! order, and saved in snapshots next to the state machine's data.
//!
//! ```text
//! <dir>/raft.state   term, vote, commit (+ crc)
//! <dir>/snapshot     index, term, membership, state machine data (+ crc)
//! <dir>/log/         the partition log, also the Raft log
//! ```

use std::collections::BTreeSet;
use std::fmt;
use std::io;
use std::path::{Path, PathBuf};

use bytes::{Buf, BufMut, Bytes, BytesMut};
use lotse_log::{Log, LogConfig};
use lotse_queue::QueueLog;
use lotse_raft::{
    Config, Entry, EntryKind, HardState, Membership, Message, NodeId, NotLeader, OlderSnapshots, RaftGroup, ReadState,
    Restored, Send, SnapshotMeta, TermRuns,
};
use lotse_record::{Batch, RaftControl};
use lotse_rt::{Disk, OpenMode, SegmentFile};

use crate::coordinator::CoordinatorState;
use crate::metadata::MetadataState;
use crate::producers::{Check, DEFAULT_MAX_PRODUCERS, IdleClock, ProducerState};
use crate::txns::{MarkerCheck, TxnState};

pub(crate) const HARD_STATE: &str = "raft.state";
const SNAPSHOT: &str = "snapshot";
/// Written when a replica's log was removed after the group moved off this
/// node (ADR 0050): the tag of the decision that moved it.
pub(crate) const MOVED: &str = "moved";
pub(crate) const FORMAT: u8 = 11;

/// What a replica applies committed batches to: a partition's producer state,
/// a queue's delivery state, the cluster metadata.
pub trait StateMachine: std::marker::Send + Sync + 'static {
    /// Applies a committed data batch, in log order. Raft's own entries
    /// (no-ops, membership changes) are not passed. A batch applied again
    /// after a restart may be compacted (ADR 0067): fewer records, none
    /// at all even, under the same header.
    fn apply(&mut self, batch: &Batch);
    /// The state as of the last applied batch.
    fn snapshot(&self) -> Bytes;
    /// Replaces the state with a snapshot's.
    fn restore(&mut self, data: &[u8]) -> Result<(), String>;
}

/// Errors from a replica. After one, the replica must be reopened.
#[derive(Debug, thiserror::Error)]
pub enum Error {
    /// The disk failed.
    #[error("disk error: {0}")]
    Io(#[from] io::Error),
    /// The log failed.
    #[error("log error: {0}")]
    Log(#[from] lotse_log::Error),
    /// A batch in the log is malformed.
    #[error("record error: {0}")]
    Record(#[from] lotse_record::Error),
    /// A state file is damaged, or the state machine refused a snapshot.
    #[error("corrupt state: {0}")]
    Corrupt(String),
}

/// Why [`Replica::propose`] refused a batch.
#[derive(Debug, thiserror::Error)]
pub enum ProposeError {
    /// This replica does not lead.
    #[error("not the leader (leader: {:?})", .0.leader)]
    NotLeader(NotLeader),
    /// Not a single valid data batch.
    #[error("invalid batch: {0}")]
    Invalid(#[from] lotse_record::Error),
    /// Control batches are written by the broker, not proposed.
    #[error("control batches cannot be proposed")]
    Control,
    /// The batch does not continue its producer's sequence.
    #[error("out of order: the producer's next sequence is {expected}")]
    OutOfOrderSequence {
        /// The sequence the batch should start with.
        expected: i32,
    },
    /// A newer epoch of the producer is active.
    #[error("fenced: the producer's current epoch is {current}")]
    ProducerFenced {
        /// The current epoch.
        current: u16,
    },
    /// A non-transactional batch from a producer with a transaction open in
    /// this partition, or a transactional batch without a producer id.
    #[error("invalid transaction state: {0}")]
    InvalidTxnState(&'static str),
    /// A new producer, and the partition holds as many as it admits; one is
    /// forgotten once it has been idle long enough (ADR 0110).
    #[error("the partition holds {0} producers, as many as it admits: try again later")]
    ProducerLimit(usize),
    /// A queue at its length limit refuses a new batch (ADR 0118).
    #[error("{0}")]
    QueueFull(String),
    /// A voter of the group has too little free disk space (ADR 0122).
    #[error("{0}")]
    StorageFull(String),
    /// A storage limit over the resource is full (ADR 0147).
    #[error("{0}")]
    QuotaExceeded(String),
    /// The batch is longer than the group or its resource takes (ADR 0150).
    #[error("a batch of {len} bytes is longer than the {limit} bytes this takes")]
    TooLarge {
        /// The batch's length, header included.
        len: usize,
        /// The longest batch taken, header included.
        limit: usize,
    },
    /// Fewer voters are in sync than the resource's `min.insync.replicas`
    /// asks for (ADR 0150): [`Replica::in_sync`].
    #[error(
        "{in_sync} of the partition's voters are in sync, fewer than its min.insync.replicas of {min}; nothing was \
         written: try again once a voter is back"
    )]
    NotEnoughReplicas {
        /// The voters in sync, the leader included.
        in_sync: usize,
        /// The stream's `min.insync.replicas`.
        min: usize,
    },
}

/// Refuses new data while fewer voters are in sync ([`Replica::in_sync`])
/// than `min`, a stream's `min.insync.replicas` (ADR 0150). Asked only of a
/// batch new to the leader, through [`Replica::propose_admitted`]: a retry
/// of a batch already taken is answered as the duplicate it is.
pub fn enough_in_sync(in_sync: usize, min: usize) -> Result<(), ProposeError> {
    if in_sync < min {
        return Err(ProposeError::NotEnoughReplicas { in_sync, min });
    }
    Ok(())
}

/// What became of a marker the coordinator asked for.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum MarkerOutcome {
    /// Proposed at `last` in `term`; written once that commits.
    Proposed { last: u64, term: u64 },
    /// Already in the log's uncommitted tail: delivered once the log up to
    /// `last`, of `term`, commits.
    Covered { last: u64, term: u64 },
    /// Nothing to write: closed already, or superseded by a newer epoch.
    Done,
    /// A newer coordinator already wrote markers for this producer.
    StaleCoordinator,
}

/// How a replica keeps its partition state; every replica of a group must
/// use the same options.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ReplicaOptions {
    /// Producers admitted for idempotence; while the replica holds this
    /// many, a new one is refused (ADR 0110).
    pub max_producers: usize,
    /// The group is a queue: keep its ack index.
    pub queue: bool,
    /// The group is the audit log: keep where its chain ends (ADR 0149).
    pub audit: bool,
    /// The metadata group of a cluster with an audit log: from cluster
    /// version 0.4 keep every record above the last one the audit log holds
    /// (ADR 0149).
    pub audit_hold: bool,
    /// What [`Replica::retain`] may delete.
    pub retention: Retention,
}

impl Default for ReplicaOptions {
    fn default() -> Self {
        ReplicaOptions {
            max_producers: DEFAULT_MAX_PRODUCERS,
            queue: false,
            audit: false,
            audit_hold: false,
            retention: Retention::Keep,
        }
    }
}

/// How a compaction sweep may run (ADR 0098).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Sweep {
    /// A new sweep may start (no other replica of the node sweeps).
    pub may_start: bool,
    /// Bytes the sweep's map of keys may take.
    pub map_bytes: u64,
}

impl Default for Sweep {
    /// May start, with the default budget.
    fn default() -> Self {
        Sweep { may_start: true, map_bytes: crate::DEFAULT_COMPACTION_MAP_BYTES }
    }
}

/// What a replica may delete from its log (ADR 0046). Old data goes in
/// whole segments, and only up to a snapshot of the replica's state taken
/// exactly where the log then starts, so a follower that has fallen behind
/// installs that snapshot and misses nothing still kept.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum Retention {
    /// Keep everything.
    #[default]
    Keep,
    /// The state holds everything (the metadata and coordinator groups):
    /// the log can go up to what is applied.
    State,
    /// A stream partition: data older than `ms` (by the records'
    /// timestamps), and the oldest beyond `bytes` of log; each optional.
    /// With `compact`, also every record a newer one of its key replaces
    /// (ADR 0067).
    Stream {
        /// Keep records this many ms.
        ms: Option<u64>,
        /// Keep this many bytes of log.
        bytes: Option<u64>,
        /// Compact the log, keeping tombstones this many ms.
        compact: Option<u64>,
    },
    /// A queue: what every consumer has settled (below the ack floor).
    Queue,
}

/// The partition's own state next to the state machine's (see the module
/// docs).
#[derive(Debug)]
struct PartitionState {
    producers: ProducerState,
    txns: TxnState,
    coordinator: CoordinatorState,
    queue: Option<QueueLog>,
    metadata: MetadataState,
    /// The audit group's chain and what is in it (ADR 0149).
    audit: Option<crate::audit::AuditState>,
}

impl PartitionState {
    fn appended(&mut self, first: u64, last: u64, term: u64, batch: &Batch) {
        self.producers.appended(first, last, term, batch);
        self.txns.appended(first, batch);
    }

    fn truncated(&mut self, from: u64) {
        self.producers.truncated(from);
        self.txns.truncated(from);
    }

    fn applied(&mut self, first: u64, last: u64, batch: &Batch) -> Result<(), Error> {
        self.producers.applied(first, last, batch);
        self.txns.applied(first, last, batch);
        if let Some(q) = &mut self.queue {
            q.apply(batch)?;
        }
        if let Some(a) = &mut self.audit {
            a.apply(batch).map_err(Error::Corrupt)?;
        }
        match lotse_record::control(batch) {
            Ok(Some(lotse_record::Control::Internal(lotse_record::InternalControl::Metadata, payload))) => {
                self.metadata.apply(last, &payload).map_err(Error::Corrupt)?;
            }
            // Every replica raises its start as it applies the batch, so a
            // new leader and a replica replaying its log agree (ADR 0161).
            Ok(Some(lotse_record::Control::Internal(lotse_record::InternalControl::LogStart, _))) => {
                let offset = lotse_record::log_start(batch).map_err(|e| Error::Corrupt(e.to_string()))?;
                self.txns.raise_log_start(offset.expect("a log-start batch"));
            }
            _ => {}
        }
        self.coordinator.applied(last, batch).map_err(Error::Corrupt)
    }

    /// Snapshot data: the five states (the queue's empty outside a queue
    /// group), the audit group's sixth, then the state machine's.
    fn snapshot(&self, sm: &[u8]) -> Bytes {
        let mut b = BytesMut::new();
        let queue = self.queue.as_ref().map(QueueLog::encode).unwrap_or_default();
        let audit = self.audit.as_ref().map(crate::audit::AuditState::encode);
        for part in
            [self.producers.encode(), self.txns.encode(), self.coordinator.encode(), queue, self.metadata.encode()]
                .into_iter()
                .chain(audit)
        {
            b.put_u32_le(part.len() as u32);
            b.put_slice(&part);
        }
        b.put_slice(sm);
        b.freeze()
    }

    /// Restores the five states from snapshot data; returns the state
    /// machine's part.
    fn restore(&mut self, data: &Bytes) -> Result<Bytes, Error> {
        let short = || Error::Corrupt("snapshot data is truncated".into());
        let mut at = 0;
        let mut parts = Vec::new();
        // Only the audit group's snapshots have a sixth part.
        for _ in 0..(5 + usize::from(self.audit.is_some())) {
            let len = data.get(at..at + 4).ok_or_else(short)?;
            let len = u32::from_le_bytes(len.try_into().expect("four bytes")) as usize;
            parts.push(data.get(at + 4..at + 4 + len).ok_or_else(short)?.to_vec());
            at += 4 + len;
        }
        self.producers.restore(&parts[0]).map_err(Error::Corrupt)?;
        self.txns.restore(&parts[1]).map_err(Error::Corrupt)?;
        self.coordinator.restore(&parts[2]).map_err(Error::Corrupt)?;
        if let Some(q) = &mut self.queue {
            *q = QueueLog::decode(Bytes::from(parts[3].clone())).map_err(Error::Corrupt)?;
        }
        self.metadata = MetadataState::decode(&parts[4]).map_err(Error::Corrupt)?;
        if let Some(a) = &mut self.audit {
            *a = crate::audit::AuditState::decode(&parts[5]).map_err(Error::Corrupt)?;
        }
        Ok(data.slice(at..))
    }
}

/// Where a proposed batch is in the log.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Proposed {
    /// First index.
    pub first: u64,
    /// Last index.
    pub last: u64,
    /// The entry's term while it is not applied; `None` for a duplicate of
    /// a batch that is applied already (and so committed).
    pub term: Option<u64>,
    /// The batch was in the log already (an idempotent retry): nothing new
    /// was proposed, `first..=last` is the original.
    pub duplicate: bool,
}

/// What a [`Replica::process`] round produced for the node.
#[derive(Debug, Default)]
pub struct Output {
    /// Messages to send: filled by [`Replica::process`], not yet by
    /// [`Replica::process_unfilled`].
    pub messages: Vec<Send>,
    /// Confirmed reads; the state machine has applied each one's index.
    pub reads: Vec<ReadState>,
    /// Reads that will not be confirmed here.
    pub reads_aborted: Vec<u64>,
}

/// One Raft group persisted in a directory. See the module docs.
pub struct Replica<D: Disk, S> {
    disk: D,
    dir: PathBuf,
    log: Log<D>,
    raft: RaftGroup,
    sm: S,
    applied: u64,
    /// The latest snapshot; its data stays in its file (ADR 0099).
    snapshot: Option<(SnapshotMeta, SnapshotFile)>,
    /// Snapshots replaced while being sent to a follower in chunks, copied
    /// to files of their own.
    older: OlderSnapshots<SnapshotFile>,
    /// Snapshots taken where segments begin, newer than `snapshot`, each in
    /// a file: where retention may later cut (see [`Retention`]).
    boundaries: std::collections::BTreeMap<u64, (SnapshotMeta, SnapshotFile)>,
    /// The file the chunks of a snapshot being received go to.
    incoming: Option<D::File>,
    retention: Retention,
    /// Hold the log for the audit log's copy (ADR 0149).
    audit_hold: bool,
    /// Close the active segment once it is this many ms old (ADR 0146);
    /// `None` closes it by size only.
    segment_ms: Option<u64>,
    /// The active segment's base and when this replica first saw it hold a
    /// batch, by the time retention is given; forgotten on a restart, so
    /// the age starts again then.
    active_since: Option<(u64, u64)>,
    compactor: compaction::Compactor,
    state: PartitionState,
    /// Largest number of bytes per append message (at least one entry).
    pub max_fill_bytes: usize,
    /// The longest batch this replica proposes as leader, header included
    /// (ADR 0150): 1 MiB until its node, once the cluster runs at 0.5, sets
    /// the cluster's limit ([`Replica::set_batch_limit`]).
    batch_limit: usize,
    /// What [`Replica::set_record_time`] set.
    record_time: Option<i64>,
    /// The tag of the move that removed this replica's log, if one did.
    moved_at: Option<u64>,
    /// As leader: how long each producer has been idle (ADR 0110).
    idle: IdleClock,
    /// When the oldest data record stored was written, and what of the log
    /// that was read from (ADR 0122).
    oldest: Option<(OldestAt, Option<i64>)>,
}

/// What of the log [`Replica::look_at_oldest`] last read from: where it
/// started, how big its first segment was (compaction rewrites it), and
/// where it ended if no data was found (new data may come after).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct OldestAt {
    start: u64,
    first_segment_bytes: u64,
    end: Option<u64>,
}

/// How much [`Replica::look_at_oldest`] reads from the log start to find a
/// data batch: one read, never a scan of the log.
const OLDEST_READ_BYTES: usize = 64 * 1024;

impl<D: Disk, S> fmt::Debug for Replica<D, S> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Replica")
            .field("dir", &self.dir)
            .field("raft", &self.raft)
            .field("log", &self.log)
            .field("applied", &self.applied)
            .finish()
    }
}

impl<D: Disk, S: StateMachine> Replica<D, S> {
    /// Opens the replica in `dir` (creating it if needed) and recovers from
    /// whatever a crash left there. `sm` must be in its initial state.
    pub async fn open(
        disk: D,
        dir: impl Into<PathBuf>,
        cfg: Config,
        sm: S,
        log_config: LogConfig,
    ) -> Result<Self, Error> {
        Self::open_with(disk, dir, cfg, sm, log_config, ReplicaOptions::default()).await
    }

    /// [`Replica::open`] with [`ReplicaOptions`]. Every replica of a group
    /// must use the same options: they decide, for example, what a queue
    /// keeps.
    pub async fn open_with(
        disk: D,
        dir: impl Into<PathBuf>,
        cfg: Config,
        mut sm: S,
        log_config: LogConfig,
        options: ReplicaOptions,
    ) -> Result<Self, Error> {
        let dir = dir.into();
        let mut state = PartitionState {
            producers: ProducerState::new(options.max_producers),
            txns: TxnState::default(),
            coordinator: CoordinatorState::default(),
            queue: options.queue.then(QueueLog::new),
            metadata: MetadataState::default(),
            audit: options.audit.then(crate::audit::AuditState::default),
        };
        disk.create_dir_all(&dir).await?;
        let snapshot = match read_file(&disk, &dir.join(SNAPSHOT)).await? {
            Some(bytes) => Some(decode_snapshot(bytes)?),
            None => None,
        };
        if let Some((_, data)) = &snapshot {
            let d = state.restore(data)?;
            sm.restore(&d).map_err(Error::Corrupt)?;
        }
        // What a run before this one kept besides its latest snapshot is of
        // no use now: boundaries are taken again as the log is applied, and
        // transfers in either direction start over.
        snapshots::remove_others(&disk, &dir).await?;
        let snapshot = snapshot.map(|(m, data)| {
            let f = SnapshotFile::latest(&m, data.len() as u64);
            (m, f)
        });
        let hard_state = match read_file(&disk, &dir.join(HARD_STATE)).await? {
            Some(bytes) => decode_hard_state(bytes)?,
            None => HardState::default(),
        };
        let moved_at = match read_file(&disk, &dir.join(MOVED)).await? {
            Some(bytes) => Some(decode_moved(bytes)?),
            None => None,
        };
        let mut log = Log::open(disk.clone(), dir.join("log"), log_config).await?;
        let (snap_index, snap_term) = snapshot.as_ref().map_or((0, 0), |(m, _)| (m.index, m.term));
        // A crash between writing an installed snapshot and restarting the log
        // leaves the old log behind; it must continue the snapshot.
        if snapshot.is_some() && !continues(&log, snap_index, snap_term).await? {
            log.reset(snap_index).await?;
        } else if snapshot.is_some() && log.start_offset() < snap_index {
            // Retention cut here, and the segment it cut into starts
            // earlier: the log starts at the snapshot again.
            log.trim_before(snap_index).await?;
        }
        state.txns.forget_aborted_before(log.start_offset().max(state.txns.log_start()));
        let mut runs =
            if snapshot.is_some() { TermRuns::with_snapshot(snap_index, snap_term) } else { TermRuns::new() };
        let mut configs = Vec::new();
        // Index i lives at offset i - 1, so the first index after the
        // snapshot is at offset `snap_index`.
        let mut offset = log.start_offset().max(snap_index);
        while offset < log.next_offset() {
            for batch in batches(log.read(offset, 1 << 20).await?)? {
                let e = to_entry(&batch)?;
                runs.append(e.first, e.last, e.term);
                // Applied entries are applied again below; until then, and
                // for the uncommitted rest, the producer state sees them as
                // the tail of the log.
                state.appended(e.first, e.last, e.term, &batch);
                if e.kind == EntryKind::Config {
                    let m = Membership::decode(&e.data).ok_or_else(|| Error::Corrupt("bad membership".into()))?;
                    configs.push((e.last, m));
                }
                offset = batch.next_offset();
            }
        }
        let restored = Restored {
            hard_state,
            log: runs,
            applied: snap_index,
            snapshot: snapshot.as_ref().map(|(m, _)| m.clone()),
            configs,
        };
        Ok(Replica {
            raft: RaftGroup::new(cfg, restored),
            disk,
            dir,
            log,
            sm,
            applied: snap_index,
            snapshot,
            older: OlderSnapshots::default(),
            boundaries: std::collections::BTreeMap::new(),
            incoming: None,
            retention: options.retention,
            audit_hold: options.audit_hold,
            segment_ms: None,
            active_since: None,
            compactor: compaction::Compactor::default(),
            state,
            max_fill_bytes: 1 << 20,
            batch_limit: lotse_record::LEGACY_MAX_BATCH_LEN,
            record_time: None,
            moved_at,
            idle: IdleClock::default(),
            oldest: None,
        })
    }

    /// Hands a message from `from` to the Raft group. A replica whose log
    /// was removed when its group moved off this node (ADR 0050) grants no
    /// vote until it holds a membership newer than that move: before the
    /// move it may have acknowledged entries it no longer has, and a
    /// candidate with an older view of the group could otherwise win with
    /// its vote and overwrite them. Once it holds the membership that placed
    /// it here again, its log holds everything committed before, and it
    /// votes like any other replica.
    pub fn step(&mut self, from: NodeId, msg: Message) {
        if matches!(msg, Message::Vote { .. }) && !may_vote(self.moved_at, self.raft.membership().tag) {
            return;
        }
        self.raft.step(from, msg);
    }

    /// One tick of the Raft group. A replica that may not vote yet (see
    /// [`Replica::step`]) does not tick: left alone it would time out and
    /// vote for itself, and when the first voters of its group are just this
    /// node it wins alone, with an empty log and a term the group may have
    /// passed, and commits entries that contradict the ones the group
    /// committed while the replica was elsewhere. It stays a follower, takes
    /// what the group's leader sends and starts ticking once it holds the
    /// membership that placed it here again.
    pub fn tick(&mut self) {
        if may_vote(self.moved_at, self.raft.membership().tag) {
            self.raft.tick();
        }
    }

    /// The Raft group, to step and ask about.
    pub fn raft(&mut self) -> &mut RaftGroup {
        &mut self.raft
    }

    /// The Raft group, read-only.
    pub fn raft_ref(&self) -> &RaftGroup {
        &self.raft
    }

    /// As leader: the voters in sync (ADR 0150), this node and the voters
    /// of `current`, its node's ADR 0116 view of this group: those heard
    /// within an election timeout that held, within `follower_max_lag`,
    /// everything committed then (`node::current_voters`). Learners never
    /// count. `None` on a follower, which has no such view. What Kafka calls
    /// the in-sync replicas.
    ///
    /// Voters are those of the incoming configuration during a joint
    /// change, this node too: the copies that count are those that stay
    /// once the change is done, and a leader only in the outgoing set is on
    /// its way out with its replica. Its refusals until it hands over are
    /// retriable.
    pub fn in_sync_voters(&self, current: Option<&BTreeSet<NodeId>>) -> Option<BTreeSet<NodeId>> {
        if self.raft.role() != lotse_raft::Role::Leader {
            return None;
        }
        let (me, voters) = (self.raft.id(), &self.raft.membership().voters);
        let mut out: BTreeSet<NodeId> = current.into_iter().flatten().filter(|v| voters.contains(v)).copied().collect();
        out.retain(|v| *v != me);
        if voters.contains(&me) {
            out.insert(me);
        }
        Some(out)
    }

    /// How many voters are in sync ([`Replica::in_sync_voters`]), counted
    /// without building the set; 0 on a follower. A leader takes new data
    /// for a stream only while this is at least the stream's
    /// `min.insync.replicas` ([`enough_in_sync`]).
    pub fn in_sync(&self, current: Option<&BTreeSet<NodeId>>) -> usize {
        if self.raft.role() != lotse_raft::Role::Leader {
            return 0;
        }
        let (me, voters) = (self.raft.id(), &self.raft.membership().voters);
        let others = current.map_or(0, |c| c.iter().filter(|v| **v != me && voters.contains(v)).count());
        others + usize::from(voters.contains(&me))
    }

    /// As leader: how many voters hold the log up to index `last`, this
    /// node by what it persisted, the others by what they acknowledged;
    /// `None` on a follower. Voters as for [`Replica::in_sync_voters`]. A
    /// produce under `min.insync.replicas` is answered once this reaches it
    /// (ADR 0150).
    pub fn copies(&self, last: u64) -> Option<usize> {
        if self.raft.role() != lotse_raft::Role::Leader {
            return None;
        }
        let me = self.raft.id();
        let holds = |v: NodeId| {
            if v == me {
                self.raft.persisted() >= last
            } else {
                self.raft.voter_progress(v).is_some_and(|p| p.matched >= last)
            }
        };
        Some(self.raft.membership().voters.iter().filter(|v| holds(**v)).count())
    }

    /// The tag of the move that removed this replica's log, if one did.
    pub(crate) fn moved_at(&self) -> Option<u64> {
        self.moved_at
    }

    /// The state machine.
    pub fn state_machine(&self) -> &S {
        &self.sm
    }

    /// Whether this replica leads and has applied all that was there when it
    /// took over: an entry of its term, unless its log was empty and it
    /// wrote none ([`RaftGroup::term_started`]).
    pub(crate) fn term_started(&self) -> bool {
        self.raft.term_started(self.applied)
    }

    /// Highest index applied to the state machine.
    pub fn applied(&self) -> u64 {
        self.applied
    }

    /// The log.
    pub fn log(&self) -> &Log<D> {
        &self.log
    }

    /// The first offset a reader may ask for (ADR 0161): the log's physical
    /// start, or the logical start a `DeleteRecords` moved it to, whichever
    /// is higher, counting a log-start batch this replica holds but has not
    /// applied yet: a new leader applies what an earlier one wrote only
    /// once an entry of its own term commits, and must not serve records an
    /// acknowledged delete removed meanwhile. Retention drops whole segments
    /// below the applied start later ([`Replica::retention`]), so the two
    /// differ until then. Every reader (fetch, `ListOffsets`, the offsets by
    /// time) starts here, never at the physical start alone.
    pub fn log_start(&self) -> u64 {
        self.applied_log_start().max(self.state.txns.unapplied_log_start())
    }

    /// The physical start or the applied logical start, whichever is
    /// higher: what retention may cut below, and the start a delete is
    /// acknowledged by, as it can no longer fall back.
    pub(crate) fn applied_log_start(&self) -> u64 {
        self.log.start_offset().max(self.state.txns.log_start())
    }

    /// The logical log start alone, as the replica applied it.
    #[cfg(test)]
    pub(crate) fn logical_log_start(&self) -> u64 {
        self.state.txns.log_start()
    }

    /// Kafka's `OffsetForLeaderEpoch` with the term as the epoch: the
    /// largest term at most `term` that the log holds, and the offset after
    /// its last entry (for the last term, the log's end). Below every term
    /// the log holds, `term` itself and the log's start, as Kafka's leader
    /// answers an epoch older than its cache, so a consumer whose position
    /// is the log start goes on from it. An empty log, whose leader wrote no
    /// no-op (ADR 0167), ends every term up to the current one at its start,
    /// as Kafka's leader records its epoch before it has a record. `None`
    /// for term 0, or an empty log and a later term.
    ///
    /// The core keeps terms only from its snapshot on; below it, which a
    /// consumer may still be reading, the log's batch headers say, read by
    /// a binary search over offsets: terms never decrease along the log.
    /// There the end is the offset after the last batch of the term found;
    /// compaction leaves no gap between batches, so that is also where the
    /// next term starts, as Kafka answers.
    pub async fn end_offset_for_term(&self, term: u64) -> Result<Option<(u64, u64)>, Error> {
        let runs = self.raft.log();
        if term == 0 {
            return Ok(None);
        }
        // Index i lives at offset i - 1: the offset after index i is i.
        if let Some(found) = runs.last_term_at_most(term) {
            return Ok(Some(found));
        }
        let start = self.log_start();
        if runs.last_index() == 0 {
            return Ok((term <= self.raft.term()).then_some((term, start)));
        }
        // The runs know every index after the snapshot; below it, the log.
        let limit = runs.snapshot_index().min(self.log.next_offset());
        if runs.last_index() <= start && limit <= start {
            return Ok(None);
        }
        // The first offset whose batch has a larger term than `term`.
        let (mut lo, mut hi) = (start, limit.max(start));
        while lo < hi {
            let mid = lo + (hi - lo) / 2;
            let b = self.batch_at(mid).await?;
            if b.term() > term {
                // Within a batch every offset has its term; a gap (none is
                // left by compaction, but a read skips one) ends at the next batch.
                hi = b.base_offset().min(mid);
            } else {
                lo = b.next_offset();
            }
        }
        if lo <= start {
            return Ok(Some((term, start)));
        }
        Ok(Some((self.batch_at(lo - 1).await?.term(), lo)))
    }

    /// The term of the entry at the log's start, which Kafka names as the
    /// leader epoch of the earliest offset; `None` for an empty log. Offset
    /// `o` is Raft index `o + 1`: the core knows it after its snapshot, the
    /// log's batch header below it.
    pub(crate) async fn start_term(&self) -> Result<Option<u64>, Error> {
        let start = self.log_start();
        if start >= self.log.next_offset() {
            return Ok(None);
        }
        if let Some(term) = self.raft.log().term_at(start + 1) {
            return Ok(Some(term));
        }
        Ok(Some(self.batch_at(start).await?.term()))
    }

    /// The offset after the last one a reader may see: the commit index, or
    /// for read_committed the last stable offset below it. `Fetch` and
    /// `ListOffsets` bound what they answer by it.
    pub(crate) fn readable_end(&self, committed: bool) -> u64 {
        if committed { self.last_stable_offset() } else { self.raft.commit() }
    }

    /// The last stable offset readers see: below the first open
    /// transaction and the commit index, but never below the log start
    /// (ADR 0161). A delete up to the high watermark may pass an open
    /// transaction's first offset; what it deleted is decided for every
    /// reader, as Kafka's `UnifiedLog.updateFirstUnstableOffset` raises
    /// the first unstable offset to the log start. Above the log start the
    /// open transaction still holds it back.
    pub(crate) fn last_stable_offset(&self) -> u64 {
        let hw = self.raft.commit();
        self.state.txns.last_stable_offset(self.applied).max(self.log_start()).min(hw)
    }

    /// Whether transactional data of `producer_id` at `offset`, below the
    /// last stable offset, belongs to an aborted transaction.
    pub(crate) fn aborted_at(&self, producer_id: u64, offset: u64) -> bool {
        self.state.txns.aborted_at(producer_id, offset)
    }

    /// The batch that holds `offset`, which the log holds.
    async fn batch_at(&self, offset: u64) -> Result<Batch, Error> {
        batches(self.log.read(offset, 1).await?)?
            .into_iter()
            .next()
            .ok_or_else(|| Error::Corrupt(format!("no batch at offset {offset}")))
    }

    /// Sets the longest batch this replica proposes as leader, header
    /// included (ADR 0150): the cluster's limit in force
    /// ([`crate::version::batch_limit`]). Followers take what their leader
    /// sends, up to [`lotse_record::BATCH_LEN_CEILING`].
    pub fn set_batch_limit(&mut self, limit: usize) {
        self.batch_limit = limit;
    }

    /// The longest batch this replica proposes as leader.
    pub fn batch_limit(&self) -> usize {
        self.batch_limit
    }

    /// Refuses a batch longer than [`Replica::batch_limit`]: a node of a
    /// release before 0.5 could not follow it (ADR 0150).
    fn fits(&self, batch: &Bytes) -> Result<(), ProposeError> {
        if batch.len() > self.batch_limit {
            return Err(ProposeError::TooLarge { len: batch.len(), limit: self.batch_limit });
        }
        Ok(())
    }

    /// Proposes a data batch as the leader. Returns the indices it occupies;
    /// it is stamped when it is persisted. An idempotent batch that is in
    /// the log already is not proposed again: the original is returned. A
    /// batch whose records differ from what its header counts is refused,
    /// compressed or plain: a compressed block is decoded once, a plain one
    /// walked for its count (ADR 0058).
    pub fn propose(&mut self, batch: Bytes) -> Result<Proposed, ProposeError> {
        self.propose_admitted(batch, |_| Ok(()))
    }

    /// [`Replica::propose`], asking `admit` about a batch that is new here:
    /// not about a duplicate, which is written already and answered as
    /// such, nor about one refused for another reason. A queue's length
    /// limit (ADR 0118) and a voter low on disk (ADR 0122) refuse this way:
    /// a retry of a batch that was taken must not be refused, or its
    /// producer would take its sequence as free.
    pub fn propose_admitted(
        &mut self,
        batch: Bytes,
        admit: impl FnOnce(&Batch) -> Result<(), ProposeError>,
    ) -> Result<Proposed, ProposeError> {
        let (parsed, rest) = Batch::parse(&batch)?;
        if !rest.is_empty() {
            return Err(ProposeError::Invalid(lotse_record::Error::Malformed("more than one batch")));
        }
        if parsed.attributes().control {
            return Err(ProposeError::Control);
        }
        // Acks and queue state are the broker's own (and would settle
        // messages without anyone having received them).
        if parsed.attributes().kind != lotse_record::BatchKind::Data {
            return Err(ProposeError::Invalid(lotse_record::Error::Malformed("only data batches can be produced")));
        }
        // Only compaction leaves records out of a batch; a produced batch
        // holds every offset it spans.
        if parsed.is_compacted() {
            return Err(ProposeError::Invalid(lotse_record::Error::Malformed("a produced batch cannot be compacted")));
        }
        if parsed.producer_id() != 0 && parsed.base_sequence() < 0 {
            return Err(ProposeError::Invalid(lotse_record::Error::Malformed("idempotent batch without a sequence")));
        }
        if parsed.attributes().transactional && parsed.producer_id() == 0 {
            return Err(ProposeError::InvalidTxnState("a transactional batch needs a producer id"));
        }
        // A compressed block is decoded once here (ADR 0058): what does not
        // decode, decodes to too much or holds other records than its
        // header says never reaches the log, where every reader would fail.
        // A plain block is walked for its count the same way.
        parsed.validate_records().map_err(ProposeError::Invalid)?;
        // Only a leader answers for the log, duplicates included.
        if self.raft.role() != lotse_raft::Role::Leader {
            return Err(ProposeError::NotLeader(NotLeader { leader: self.raft.leader() }));
        }
        let open = parsed.producer_id() != 0 && self.state.txns.has_open(parsed.producer_id());
        if open && !parsed.attributes().transactional {
            return Err(ProposeError::InvalidTxnState("the producer has a transaction open here"));
        }
        match self.state.producers.check(&parsed) {
            Check::New => {}
            Check::Duplicate { first, last, term } => return Ok(Proposed { first, last, term, duplicate: true }),
            Check::OutOfOrder { expected } => return Err(ProposeError::OutOfOrderSequence { expected }),
            Check::Fenced { current } => return Err(ProposeError::ProducerFenced { current }),
            Check::Full => return Err(ProposeError::ProducerLimit(self.state.producers.max())),
        }
        // A duplicate is in the log already: only what is new here must fit
        // the limit in force, which a lowered cluster file may have made
        // shorter since the original was taken.
        self.fits(&batch)?;
        admit(&parsed)?;
        let (first, last) =
            self.raft.propose(u64::from(parsed.record_count()), batch).map_err(ProposeError::NotLeader)?;
        let term = self.raft.term();
        self.state.appended(first, last, term, &parsed);
        Ok(Proposed { first, last, term: Some(term), duplicate: false })
    }

    /// The producer id and epoch of `batch` if this leader must ask the
    /// transaction coordinator before it takes it (ADR 0057): a
    /// transactional batch whose producer has no transaction open here yet,
    /// or one open at an older epoch. That is a decision whose markers have
    /// not reached this partition yet, and a batch of the producer's next
    /// transaction, at the epoch the decision raised (ADR 0155), would join
    /// the transaction being decided; the coordinator answers only once the
    /// markers are written. `None` for anything [`Replica::propose`] decides
    /// alone, refusals included.
    pub(crate) fn opens_txn(&self, batch: &Bytes) -> Option<(u64, u16)> {
        if self.raft.role() != lotse_raft::Role::Leader {
            return None;
        }
        let (parsed, _) = Batch::parse(batch).ok()?;
        let pid = parsed.producer_id();
        let epoch = parsed.producer_epoch();
        let open = self.state.txns.open_epoch(pid);
        (parsed.attributes().transactional && pid != 0 && open.is_none_or(|e| e < epoch)).then_some((pid, epoch))
    }

    /// Proposes the marker the coordinator asks for, if it is still needed;
    /// `decision` is a same-epoch decision's number (ADR 0155), written as
    /// marker record version 1.
    pub(crate) fn propose_marker(
        &mut self,
        producer_id: u64,
        epoch: u16,
        commit: bool,
        coordinator_epoch: u32,
        decision: Option<u64>,
    ) -> Result<MarkerOutcome, ProposeError> {
        if self.raft.role() != lotse_raft::Role::Leader {
            return Err(ProposeError::NotLeader(NotLeader { leader: self.raft.leader() }));
        }
        match self.state.txns.check_marker(producer_id, epoch, coordinator_epoch, decision) {
            MarkerCheck::Append => {}
            MarkerCheck::Done => return Ok(MarkerOutcome::Done),
            // Delivered once the log up to here commits: an entry of an
            // earlier leader that covers it may yet be cut.
            MarkerCheck::Covered => {
                let last = self.raft.last_index();
                let term = self.raft.log().term_at(last).expect("the last index is in the log");
                return Ok(MarkerOutcome::Covered { last, term });
            }
            MarkerCheck::StaleCoordinator => return Ok(MarkerOutcome::StaleCoordinator),
        }
        let ty = if commit { lotse_record::ControlType::Commit } else { lotse_record::ControlType::Abort };
        let batch = lotse_record::control_batch(producer_id, epoch, ty, coordinator_epoch, decision, 0)?;
        let parsed = Batch::parse(&batch)?.0;
        // One entry covers a batch's records: the broker's records hold one,
        // a batch of dead letters many.
        let (first, last) =
            self.raft.propose(u64::from(parsed.record_count()), batch).map_err(ProposeError::NotLeader)?;
        let term = self.raft.term();
        self.state.appended(first, last, term, &parsed);
        Ok(MarkerOutcome::Proposed { last, term })
    }

    /// Proposes a queue's transactional ack (ADR 0075) as the leader: an
    /// ack batch with the producer's id and epoch. Refused as fenced when
    /// the producer has written at a newer epoch here (an instance or a
    /// transaction that is over); whether the coordinator knows the
    /// transaction is asked before, as for data ([`Replica::opens_txn`]).
    pub(crate) fn propose_txn_ack(&mut self, batch: Bytes) -> Result<Proposed, ProposeError> {
        let parsed = Batch::parse(&batch)?.0;
        if self.raft.role() != lotse_raft::Role::Leader {
            return Err(ProposeError::NotLeader(NotLeader { leader: self.raft.leader() }));
        }
        if let Some(current) = self.state.txns.newer_epoch(parsed.producer_id(), parsed.producer_epoch()) {
            return Err(ProposeError::ProducerFenced { current });
        }
        self.propose_internal(batch)
    }

    /// The time the broker's own records of groups and offsets are stamped
    /// with when proposed, in milliseconds since the Unix epoch; `None`
    /// leaves them unstamped, as before cluster version 0.5.
    pub(crate) fn set_record_time(&mut self, unix_ms: Option<i64>) {
        self.record_time = unix_ms;
    }

    /// Proposes one of the broker's own records (a coordinator record or a
    /// producer id allocation) as the leader.
    pub(crate) fn propose_internal(&mut self, batch: Bytes) -> Result<Proposed, ProposeError> {
        self.fits(&batch)?;
        let batch = match self.record_time {
            Some(now) if offsets_topic_reads(&batch) => {
                let mut stamped = BytesMut::from(&batch[..]);
                lotse_record::set_base_timestamp(&mut stamped, now)?;
                stamped.freeze()
            }
            _ => batch,
        };
        let parsed = Batch::parse(&batch)?.0;
        // One entry covers a batch's records: the broker's own records hold
        // one, a batch of dead letters many.
        let (first, last) =
            self.raft.propose(u64::from(parsed.record_count()), batch).map_err(ProposeError::NotLeader)?;
        let term = self.raft.term();
        self.state.appended(first, last, term, &parsed);
        Ok(Proposed { first, last, term: Some(term), duplicate: false })
    }

    /// As leader, writes the producers idle for `after` by its clock to be
    /// forgotten (ADR 0110); `None` when there are none, or this replica
    /// does not lead. A producer with a transaction open here stays.
    pub(crate) fn expire_producers(&mut self, now: lotse_rt::Instant, after: std::time::Duration) -> Option<Proposed> {
        if self.raft.role() != lotse_raft::Role::Leader {
            return None;
        }
        self.idle.for_term(self.raft.term());
        let txns = &self.state.txns;
        let idle = self.state.producers.idle(&mut self.idle, now, after, |id| txns.has_open(id));
        if idle.is_empty() {
            return None;
        }
        let payload = crate::producers::encode_expired(&idle);
        let batch = lotse_record::internal_control_batch(lotse_record::InternalControl::ExpireProducers, &payload)
            .expect("one record");
        self.propose_internal(batch).ok()
    }

    /// The partition's idempotent producers, as applied.
    pub(crate) fn producers(&self) -> &ProducerState {
        &self.state.producers
    }

    /// The partition's transaction state, as applied.
    pub(crate) fn txns(&self) -> &TxnState {
        &self.state.txns
    }

    /// The cluster's runtime resources, as applied (empty outside the
    /// metadata group).
    pub(crate) fn metadata(&self) -> &MetadataState {
        &self.state.metadata
    }

    /// The audit group's chain, on its replicas (ADR 0149).
    pub(crate) fn audit(&self) -> Option<&crate::audit::AuditState> {
        self.state.audit.as_ref()
    }

    /// The queue's ack index, as applied (`None` outside a queue group).
    pub(crate) fn queue(&self) -> Option<&QueueLog> {
        self.state.queue.as_ref()
    }

    /// The coordinator's state, as applied (empty outside a coordinator
    /// group).
    pub(crate) fn coordinator(&self) -> &CoordinatorState {
        &self.state.coordinator
    }

    /// Persists, applies and sends whatever the group has ready.
    pub async fn process(&mut self) -> Result<Output, Error> {
        let mut out = self.process_unfilled().await?;
        self.fill_messages(&mut out.messages).await?;
        Ok(out)
    }

    /// [`Replica::process`], with appends not yet filled with entries:
    /// [`Replica::fill_messages`] fills them from the log as it is then.
    /// A node fills after its queue leaders have written their checkouts,
    /// so an append carries the data and the checkout behind it together
    /// (ADR 0111).
    pub async fn process_unfilled(&mut self) -> Result<Output, Error> {
        if !self.raft.has_ready() {
            return Ok(Output::default());
        }
        let ready = self.raft.ready();
        for c in ready.snapshot_chunks {
            if c.offset == 0 {
                let f = self.disk.open(&self.dir.join(snapshots::INCOMING), OpenMode::CreateOrOpen).await?;
                f.truncate(0).await?;
                self.incoming = Some(f);
            }
            let Some(f) = &self.incoming else {
                return Err(Error::Corrupt(format!("a snapshot chunk at {} without its start", c.offset)));
            };
            // Not synced: a crash ends the transfer (see `Ready`).
            let at = f.append(c.data).await?;
            if at != c.offset {
                return Err(Error::Corrupt(format!("a snapshot chunk at {} lands at {at}", c.offset)));
            }
        }
        if let Some(meta) = ready.snapshot {
            let Some(f) = self.incoming.take() else {
                return Err(Error::Corrupt("a snapshot to install without its chunks".into()));
            };
            let len = f.size().await?;
            let data = f.read_at(0, usize::try_from(len).unwrap_or(usize::MAX)).await?;
            drop(f);
            self.keep_for_transfer().await?;
            write_atomic(&self.disk, &self.dir, SNAPSHOT, encode_snapshot(&meta, &data)).await?;
            snapshots::remove(&self.disk, &self.dir, snapshots::INCOMING).await?;
            let d = self.state.restore(&data)?;
            self.sm.restore(&d).map_err(Error::Corrupt)?;
            self.log.reset(meta.index).await?;
            self.state.txns.forget_aborted_before(self.applied_log_start());
            self.applied = meta.index;
            let file = SnapshotFile::latest(&meta, data.len() as u64);
            self.snapshot = Some((meta, file));
            for (_, (_, f)) in std::mem::take(&mut self.boundaries) {
                snapshots::remove(&self.disk, &self.dir, &f.name).await?;
            }
            self.compactor.reset();
        }
        if let Some(from) = ready.truncate_from {
            self.log.truncate_from(from - 1).await?;
            self.state.truncated(from);
        }
        if !ready.entries.is_empty() {
            for e in &ready.entries {
                let batch = to_batch(e)?;
                if e.kind == EntryKind::Normal {
                    self.state.appended(e.first, e.last, e.term, &Batch::parse(&batch)?.0);
                }
                self.log.append(batch).await?;
            }
            // Nothing may be acknowledged before it is durable.
            self.log.sync().await?;
        }
        // The hard state goes last: its commit index refers to the log and
        // snapshot written above. Written first, a crash could leave it
        // pointing into a log that still holds a conflicting suffix, and a
        // restart would apply entries that were never committed.
        if let Some(hs) = ready.hard_state {
            write_atomic(&self.disk, &self.dir, HARD_STATE, encode_hard_state(&hs)).await?;
        }
        if let Some((first, last)) = ready.committed {
            self.apply(first, last).await?;
        }
        if self.incoming.is_some() && !self.raft.receiving_snapshot() {
            // The core gave the transfer up (another snapshot or none comes
            // next): its chunks go.
            self.incoming = None;
            snapshots::remove(&self.disk, &self.dir, snapshots::INCOMING).await?;
        }
        self.raft.advance();
        Ok(Output { messages: ready.messages, reads: ready.reads, reads_aborted: ready.reads_aborted })
    }

    /// Fills the appends and snapshot chunks among `messages` from the log
    /// and snapshot files: an append with what the log holds from where it
    /// starts, everything persisted so far.
    pub async fn fill_messages(&self, messages: &mut [Send]) -> Result<(), Error> {
        for s in messages {
            self.fill(s).await?;
        }
        Ok(())
    }

    async fn apply(&mut self, first: u64, last: u64) -> Result<(), Error> {
        if first != self.applied + 1 {
            return Err(Error::Corrupt(format!("applying from {first}, but {} is applied", self.applied)));
        }
        // Indices first..=last are offsets first-1..=last-1.
        let mut offset = first - 1;
        while offset < last {
            for batch in batches(self.log.read(offset, 1 << 20).await?)? {
                if batch.base_offset() != offset || batch.next_offset() > last {
                    return Err(Error::Corrupt(format!(
                        "committed range {first}..={last} does not end on batch boundaries (batch at {})",
                        batch.base_offset()
                    )));
                }
                self.note_boundary(batch.base_offset()).await?;
                self.state.applied(batch.base_offset() + 1, batch.next_offset(), &batch)?;
                // Control batches (Raft's own, transaction markers) are not data.
                if !batch.attributes().control {
                    self.sm.apply(&batch);
                }
                offset = batch.next_offset();
                if offset == last {
                    break;
                }
            }
        }
        self.applied = last;
        Ok(())
    }

    /// Before applying the batch at `offset`, every batch before it applied:
    /// if a segment begins there, the state as it is now (index `offset`)
    /// is a place retention can cut.
    async fn note_boundary(&mut self, offset: u64) -> Result<(), Error> {
        // The metadata group under the audit hold (ADR 0149) cuts at
        // boundaries too, when the hold keeps it below what it applied: a
        // snapshot taken now would hold changes past its own index.
        let cuts = matches!(self.retention, Retention::Stream { .. } | Retention::Queue)
            || (self.retention == Retention::State && self.audit_hold);
        if !cuts || offset <= self.raft.log().snapshot_index() {
            return Ok(());
        }
        if self.boundaries.contains_key(&offset) || !self.log.segments().any(|s| s.base_offset == offset) {
            return Ok(());
        }
        if let Some(meta) = self.raft.meta_at(offset) {
            let data = self.state.snapshot(&self.sm.snapshot());
            // Synced, as retention may make it the snapshot by a rename.
            let name = snapshots::boundary_name(offset);
            write_atomic(&self.disk, &self.dir, &name, encode_snapshot(&meta, &data)).await?;
            let file = SnapshotFile::at(name, &meta, data.len() as u64);
            self.boundaries.insert(offset, (meta, file));
        }
        Ok(())
    }

    /// Call before the snapshot file is replaced: copies the current
    /// snapshot to a file of its own if a transfer of it is under way, and
    /// removes the copies no transfer needs any more.
    async fn keep_for_transfer(&mut self) -> Result<(), Error> {
        let wanted = self.raft.snapshots_in_transfer();
        let old = match &self.snapshot {
            Some((m, f)) if wanted.contains(&m.index) && self.older.get(m.index).is_none() => {
                let name = snapshots::sent_name(m.index);
                snapshots::copy(&self.disk, &self.dir, &f.name, &name).await?;
                Some((m.clone(), SnapshotFile { name, ..f.clone() }))
            }
            _ => None,
        };
        for (_, f) in self.older.supersede(old, &self.raft) {
            snapshots::remove(&self.disk, &self.dir, &f.name).await?;
        }
        Ok(())
    }

    /// What may be deleted now.
    pub fn retention(&self) -> Retention {
        self.retention
    }

    /// Changes what may be deleted (a stream's settings changed).
    pub fn set_retention(&mut self, r: Retention) {
        self.retention = r;
    }

    /// Closes the active segment once it is `ms` old, and never with
    /// `None` (ADR 0146): a segment that stops growing, because its stream
    /// gets no new data or a full tenant may write none, can then still go
    /// by age, below a queue's ack floor or by compaction.
    pub fn set_segment_ms(&mut self, ms: Option<u64>) {
        self.segment_ms = ms;
    }

    /// Seals the active segment if it is older than the segment age. With
    /// everything applied, the state now is where retention can cut, so a
    /// boundary is noted at the new segment's base: no new batch has to
    /// come for the old segment to go.
    async fn roll_by_age(&mut self, now_ms: u64) -> Result<(), Error> {
        let Some(age) = self.segment_ms else {
            self.active_since = None;
            return Ok(());
        };
        let active = self.log.segments().last().expect("a log has an active segment");
        if active.bytes == 0 {
            self.active_since = None;
            return Ok(());
        }
        let since = match self.active_since {
            Some((base, at)) if base == active.base_offset => at,
            _ => {
                self.active_since = Some((active.base_offset, now_ms));
                now_ms
            }
        };
        // Roll only with everything applied, so a boundary is noted at the new
        // segment's base: applying never reaches a base no batch starts at,
        // and a quiet log could then never be cut. A later pass rolls.
        let next = self.log.next_offset();
        if now_ms.saturating_sub(since) < age || self.applied != next || !self.log.roll().await? {
            return Ok(());
        }
        self.active_since = None;
        self.note_boundary(next).await?;
        Ok(())
    }

    /// The offset retention would like the log to start at, before it is
    /// held back by snapshots: never past what is applied, nor into an open
    /// transaction. `None` if nothing is to go.
    fn retention_point(&self, now_ms: u64) -> Option<u64> {
        let applied = self.applied;
        let lso = self.state.txns.last_stable_offset(applied);
        let point = match self.retention {
            Retention::Keep => return None,
            Retention::State => applied,
            Retention::Queue => self.state.queue.as_ref()?.retention_floor(),
            Retention::Stream { ms, bytes, .. } => {
                let segs: Vec<lotse_log::SegmentInfo> = self.log.segments().collect();
                let (old, _active) = segs.split_at(segs.len().saturating_sub(1));
                // Below the logical start nothing is read any more (ADR
                // 0161): whole segments there go at the next boundary. Only
                // as applied: an unapplied batch may yet be truncated.
                let mut point = self.applied_log_start();
                if let Some(ms) = ms {
                    let horizon = i64::try_from(now_ms.saturating_sub(ms)).unwrap_or(i64::MAX);
                    for s in old.iter().take_while(|s| s.max_timestamp < horizon) {
                        point = point.max(s.next_offset);
                    }
                }
                if let Some(limit) = bytes {
                    // A segment goes only if what stays still holds `limit`
                    // bytes: the limit is what a partition keeps at least.
                    let mut total: u64 = segs.iter().map(|s| s.bytes).sum();
                    for s in old {
                        if total - s.bytes < limit {
                            break;
                        }
                        total -= s.bytes;
                        point = point.max(s.next_offset);
                    }
                }
                point
            }
        };
        // A change the audit log does not hold yet stays (ADR 0149): the
        // entry after index `audit_copied` sits at that offset.
        let metadata = &self.state.metadata;
        let held = if self.audit_hold && metadata.writes(crate::version::AUDIT_SINCE) {
            metadata.audit_copied()
        } else {
            u64::MAX
        };
        Some(point.min(lso).min(applied).min(held))
    }

    /// Deletes what [`Retention`] lets go: up to the newest place at or
    /// before the retention point where a snapshot was taken (for
    /// [`Retention::State`], a snapshot taken now), and only whole segments.
    /// Returns the log's new start, if it moved.
    pub async fn retain(&mut self, now_ms: u64) -> Result<Option<u64>, Error> {
        self.retain_with(now_ms, Sweep::default()).await
    }

    /// [`Replica::retain`], with a compaction sweep allowed to start only
    /// as `sweep` says: a node runs one at a time (ADR 0098).
    pub async fn retain_with(&mut self, now_ms: u64, sweep: Sweep) -> Result<Option<u64>, Error> {
        self.roll_by_age(now_ms).await?;
        if let Retention::Stream { compact: Some(tombstone_ms), .. } = self.retention {
            self.compact_log(tombstone_ms, now_ms, sweep).await?;
        }
        let Some(point) = self.retention_point(now_ms) else { return Ok(None) };
        let current = self.raft.log().snapshot_index();
        // A snapshot of the state now is one at `applied`; held below it, the
        // cut goes to a boundary taken where applying reached that place.
        let cut = if self.retention == Retention::State && point >= self.applied {
            // Worth a snapshot only once a whole segment can go.
            let active = self.log.segments().last().map_or(0, |s| s.base_offset);
            if !self.log.segments().any(|s| s.base_offset != active && s.next_offset <= point) {
                return Ok(None);
            }
            let Some(meta) = self.raft.meta_at(point) else { return Ok(None) };
            if meta.index <= current {
                return Ok(None);
            }
            let data = self.state.snapshot(&self.sm.snapshot());
            // The snapshot first: a crash after it finds the log continuing
            // it and cuts it again on open.
            self.keep_for_transfer().await?;
            write_atomic(&self.disk, &self.dir, SNAPSHOT, encode_snapshot(&meta, &data)).await?;
            let file = SnapshotFile::latest(&meta, data.len() as u64);
            let cut = meta.index;
            self.snapshot = Some((meta, file));
            cut
        } else {
            let Some((&at, _)) = self.boundaries.range(..=point).next_back() else { return Ok(None) };
            if self.boundaries[&at].0.index <= current {
                return Ok(None);
            }
            let (meta, file) = self.boundaries.remove(&at).expect("just found");
            // The boundary's file, synced when it was taken, becomes the
            // snapshot in one rename: no copy of its data in memory.
            self.keep_for_transfer().await?;
            self.disk.rename(&self.dir.join(&file.name), &self.dir.join(SNAPSHOT)).await?;
            let cut = meta.index;
            self.snapshot = Some((meta, SnapshotFile { name: SNAPSHOT.into(), ..file }));
            cut
        };
        self.raft.compact(cut);
        let (gone, kept): (Vec<_>, Vec<_>) =
            std::mem::take(&mut self.boundaries).into_iter().partition(|(i, _)| *i <= cut);
        self.boundaries = kept.into_iter().collect();
        for (_, (_, f)) in gone {
            snapshots::remove(&self.disk, &self.dir, &f.name).await?;
        }
        self.log.trim_before(cut).await?;
        self.state.txns.forget_aborted_before(self.applied_log_start());
        Ok(Some(cut))
    }

    /// Looks again, if the log start changed, when the oldest data record
    /// still stored was written (ADR 0122): the timestamp of the first data
    /// batch within [`OLDEST_READ_BYTES`] of the log start, as its producer
    /// or, on a queue, its leader stamped it. Control batches and the
    /// broker's own queue state are passed over.
    pub async fn look_at_oldest(&mut self) -> Result<(), Error> {
        let start = self.log_start();
        let end = self.log.next_offset();
        let first_segment_bytes = self.log.segments().next().map_or(0, |s| s.bytes);
        let at = OldestAt { start, first_segment_bytes, end: None };
        if let Some((seen, found)) = self.oldest
            && (OldestAt { end: None, ..seen }) == at
            && (found.is_some() || seen.end == Some(end))
        {
            return Ok(());
        }
        if start >= end {
            self.oldest = Some((OldestAt { end: Some(end), ..at }, None));
            return Ok(());
        }
        let read = self.log.read(start, OLDEST_READ_BYTES).await?;
        let mut rest = read;
        let mut found = None;
        while let Ok((batch, more)) = Batch::parse(&rest) {
            let a = batch.attributes();
            if !a.control && matches!(a.kind, lotse_record::BatchKind::Data | lotse_record::BatchKind::DeadLetter) {
                found = Some(batch.base_timestamp());
                break;
            }
            rest = more;
        }
        let at = if found.is_some() { at } else { OldestAt { end: Some(end), ..at } };
        self.oldest = Some((at, found));
        Ok(())
    }

    /// When the oldest data record stored was written, ms since the epoch,
    /// as [`Replica::look_at_oldest`] last found it.
    pub fn oldest_timestamp_ms(&self) -> Option<i64> {
        self.oldest.and_then(|(_, t)| t)
    }

    /// Transactions open on this partition (ADR 0122).
    pub fn open_transactions(&self) -> usize {
        self.state.txns.open_count()
    }

    /// One step of compaction (ADR 0067). Returns the base of the segment
    /// it rewrote, if any.
    async fn compact_log(&mut self, tombstone_ms: u64, now_ms: u64, sweep: Sweep) -> Result<Option<u64>, Error> {
        let applied = self.applied;
        let stable = self.state.txns.last_stable_offset(applied).min(applied);
        // Below what every member holds (indices are offsets + 1).
        let tombstones_below =
            self.raft.matched().and_then(|m| m.values().copied().min()).map_or(0, |index| index.saturating_sub(1));
        let map_keys = usize::try_from(sweep.map_bytes / compaction::MAP_ENTRY_BYTES).unwrap_or(usize::MAX);
        let limits =
            compaction::Limits { stable, tombstones_below, tombstone_ms, now_ms, may_start: sweep.may_start, map_keys };
        self.compactor.step(&mut self.log, &self.state.txns, limits).await
    }

    /// Whether a compaction sweep is in progress here: it holds a map of
    /// keys until it ends.
    pub fn sweeping(&self) -> bool {
        self.compactor.sweeping()
    }

    async fn fill(&self, s: &mut Send) -> Result<(), Error> {
        if s.attach_snapshot {
            s.attach_snapshot = false;
            let Some((m, f)) = &self.snapshot else { return Ok(()) };
            let Some((source, offset)) = s.msg.snapshot_chunk_source(m, f, &self.older) else { return Ok(()) };
            let source = source.clone();
            let (start, data) = source.read(&self.disk, &self.dir, offset, self.raft.snapshot_chunk_bytes()).await?;
            let done = start + data.len() as u64 == source.len;
            s.msg.set_snapshot_chunk(start, data, done);
            return Ok(());
        }
        let (Some(from), Message::Append { entries, .. }) = (s.fill_from, &mut s.msg) else { return Ok(()) };
        s.fill_from = None;
        if from <= self.raft.log().snapshot_index() || from > self.log.next_offset() {
            return Ok(()); // compacted since the core asked: send it empty
        }
        for batch in batches(self.log.read(from - 1, self.max_fill_bytes).await?)? {
            entries.push(to_entry(&batch)?);
        }
        if entries.first().is_some_and(|e| e.first != from) {
            return Err(Error::Corrupt(format!("append from {from} does not start at a batch")));
        }
        Ok(())
    }

    /// Snapshots the state machine at the applied index and lets the core
    /// forget the log before it. Returns the snapshot index. (The log's
    /// segments stay until retention removes them.)
    pub async fn compact(&mut self) -> Result<u64, Error> {
        let index = self.applied;
        if index <= self.raft.log().snapshot_index() {
            return Ok(self.raft.log().snapshot_index());
        }
        self.raft.compact(index);
        let meta = self.raft.snapshot_meta();
        let data = self.state.snapshot(&self.sm.snapshot());
        self.keep_for_transfer().await?;
        write_atomic(&self.disk, &self.dir, SNAPSHOT, encode_snapshot(&meta, &data)).await?;
        let file = SnapshotFile::latest(&meta, data.len() as u64);
        self.snapshot = Some((meta, file));
        Ok(index)
    }
}

/// `true` if the log holds the entry ending at the snapshot index with the
/// snapshot's term, or starts right after the snapshot.
async fn continues<D: Disk>(log: &Log<D>, index: u64, term: u64) -> Result<bool, Error> {
    if log.start_offset() == index {
        return Ok(true);
    }
    if index < log.start_offset() || index > log.next_offset() {
        return Ok(false);
    }
    let Some(batch) = batches(log.read(index - 1, 1).await?)?.into_iter().next() else { return Ok(false) };
    Ok(batch.last_offset() == index - 1 && batch.term() == term)
}

pub(crate) fn batches(mut bytes: Bytes) -> Result<Vec<Batch>, Error> {
    let mut out = Vec::new();
    while !bytes.is_empty() {
        let (batch, rest) = Batch::parse(&bytes)?;
        out.push(batch);
        bytes = rest;
    }
    Ok(out)
}

/// The Raft entry a stored batch is.
pub(crate) fn to_entry(batch: &Batch) -> Result<Entry, Error> {
    let (kind, data) = match lotse_record::raft_control(batch)? {
        Some((RaftControl::Noop, _)) => (EntryKind::Noop, Bytes::new()),
        Some((RaftControl::Config, payload)) => (EntryKind::Config, payload),
        None => (EntryKind::Normal, batch.as_bytes().clone()),
    };
    Ok(Entry { first: batch.base_offset() + 1, last: batch.last_offset() + 1, term: batch.term(), kind, data })
}

/// Whether the offsets topic takes its records' timestamps from `batch` (ADR 0169).
fn offsets_topic_reads(batch: &Bytes) -> bool {
    use lotse_record::InternalControl::{ClassicGroup, Forget, GroupOffsets, GroupState, OffsetsTopic, TxnState};
    matches!(
        Batch::parse(batch).ok().and_then(|(b, _)| lotse_record::control(&b).ok().flatten()),
        Some(lotse_record::Control::Internal(
            TxnState | GroupState | GroupOffsets | ClassicGroup | Forget | OffsetsTopic,
            _
        ))
    )
}

/// The batch a Raft entry is stored as, stamped. A data batch that already
/// carries the right offset and term (one read from a log) is returned as
/// is, without copying.
pub(crate) fn to_batch(e: &Entry) -> Result<Bytes, Error> {
    if e.kind == EntryKind::Normal
        && let Ok((b, rest)) = Batch::parse(&e.data)
        && rest.is_empty()
        && b.base_offset() + 1 == e.first
        && b.last_offset() + 1 == e.last
        && b.term() == e.term
    {
        return Ok(e.data.clone());
    }
    let raw = match e.kind {
        EntryKind::Normal => e.data.clone(),
        EntryKind::Noop => lotse_record::raft_control_batch(RaftControl::Noop, &[])?,
        EntryKind::Config => lotse_record::raft_control_batch(RaftControl::Config, &e.data)?,
    };
    let mut bytes = BytesMut::from(&raw[..]);
    lotse_record::stamp(&mut bytes, e.first - 1, e.term)?;
    let bytes = bytes.freeze();
    let (batch, _) = Batch::parse(&bytes)?;
    if batch.last_offset() + 1 != e.last {
        return Err(Error::Corrupt(format!("entry {}..={} spans {} offsets", e.first, e.last, batch.span())));
    }
    Ok(bytes)
}

pub(crate) async fn read_file<D: Disk>(disk: &D, path: &Path) -> Result<Option<Bytes>, Error> {
    let file = match disk.open(path, OpenMode::Existing).await {
        Ok(f) => f,
        Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(None),
        Err(e) => return Err(e.into()),
    };
    let len = file.size().await? as usize;
    Ok(Some(file.read_at(0, len).await?))
}

/// Writes `name` so that a crash leaves either the old or the new contents.
pub(crate) async fn write_atomic<D: Disk>(disk: &D, dir: &Path, name: &str, bytes: Bytes) -> Result<(), Error> {
    let tmp = dir.join(format!("{name}.tmp"));
    let file = disk.open(&tmp, OpenMode::CreateOrOpen).await?;
    file.truncate(0).await?;
    file.append(bytes).await?;
    file.sync().await?;
    disk.rename(&tmp, &dir.join(name)).await?;
    Ok(())
}

pub(crate) fn seal(mut b: BytesMut) -> Bytes {
    let crc = crc32c::crc32c(&b);
    b.put_u32_le(crc);
    b.freeze()
}

pub(crate) fn unseal(bytes: Bytes, what: &str) -> Result<Bytes, Error> {
    if bytes.len() < 5 {
        return Err(Error::Corrupt(format!("{what} is truncated")));
    }
    let (body, crc) = bytes.split_at(bytes.len() - 4);
    if crc32c::crc32c(body) != u32::from_le_bytes(crc.try_into().expect("4 bytes")) {
        return Err(Error::Corrupt(format!("{what} fails its checksum")));
    }
    if body[0] != FORMAT {
        return Err(Error::Corrupt(format!("{what} has unknown format {}", body[0])));
    }
    Ok(bytes.slice(1..bytes.len() - 4))
}

/// Whether a replica moved off this node at decision `moved_at` (if ever)
/// may vote while it holds a membership tagged `tag`.
pub(crate) fn may_vote(moved_at: Option<u64>, tag: u64) -> bool {
    moved_at.is_none_or(|at| tag > at)
}

pub(crate) fn encode_moved(tag: u64) -> Bytes {
    let mut b = BytesMut::new();
    b.put_u8(FORMAT);
    b.put_u64_le(tag);
    seal(b)
}

fn decode_moved(bytes: Bytes) -> Result<u64, Error> {
    let mut b = unseal(bytes, MOVED)?;
    if b.len() != 8 {
        return Err(Error::Corrupt(format!("{MOVED} has the wrong size")));
    }
    Ok(b.get_u64_le())
}

pub(crate) fn encode_hard_state(hs: &HardState) -> Bytes {
    let mut b = BytesMut::new();
    b.put_u8(FORMAT);
    b.put_u64_le(hs.term);
    b.put_u8(u8::from(hs.vote.is_some()));
    b.put_u64_le(hs.vote.unwrap_or(0));
    b.put_u64_le(hs.commit);
    seal(b)
}

pub(crate) fn decode_hard_state(bytes: Bytes) -> Result<HardState, Error> {
    let mut b = unseal(bytes, HARD_STATE)?;
    if b.len() != 25 {
        return Err(Error::Corrupt(format!("{HARD_STATE} has the wrong size")));
    }
    let term = b.get_u64_le();
    let has_vote = b.get_u8() == 1;
    let vote = b.get_u64_le();
    let commit = b.get_u64_le();
    Ok(HardState { term, vote: has_vote.then_some(vote), commit })
}

fn encode_snapshot(meta: &SnapshotMeta, data: &[u8]) -> Bytes {
    let membership = meta.membership.encode();
    let mut b = BytesMut::with_capacity(32 + membership.len() + data.len());
    b.put_u8(FORMAT);
    b.put_u64_le(meta.index);
    b.put_u64_le(meta.term);
    b.put_u32_le(membership.len() as u32);
    b.put_slice(&membership);
    b.put_u32_le(data.len() as u32);
    b.put_slice(data);
    seal(b)
}

fn decode_snapshot(bytes: Bytes) -> Result<(SnapshotMeta, Bytes), Error> {
    let mut b = unseal(bytes, SNAPSHOT)?;
    let short = || Error::Corrupt(format!("{SNAPSHOT} is truncated"));
    if b.len() < 20 {
        return Err(short());
    }
    let index = b.get_u64_le();
    let term = b.get_u64_le();
    let mlen = b.get_u32_le() as usize;
    if b.len() < mlen + 4 {
        return Err(short());
    }
    let membership = Membership::decode(&b.split_to(mlen)).ok_or_else(|| Error::Corrupt("bad membership".into()))?;
    let dlen = b.get_u32_le() as usize;
    if b.len() != dlen {
        return Err(short());
    }
    Ok((SnapshotMeta { index, term, membership }, b))
}

mod compaction;
mod snapshots;

use snapshots::SnapshotFile;

#[cfg(test)]
mod tests;
