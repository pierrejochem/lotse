//! The transaction coordinator's side of the protocol: `InitProducer` with a
//! transactional id, `AddPartitionsToTxn`, `EndTxn`, and the work that
//! follows a decision (markers, then the completion record) or a timeout.
//!
//! The coordinator acts on the applied state of its group, so it only acts
//! once its leader has applied an entry of its own term (everything older is
//! applied then), and it changes one transactional id at a time: a second
//! request while a record for the same id is in flight gets
//! `CONCURRENT_TRANSACTIONS`. Each change is one record proposed to the
//! group and answered once committed, under the same rule as a produce.
//!
//! Ending a transaction raises the producer epoch: the `PrepareCommit` or
//! `PrepareAbort` record carries the new epoch, the markers are written with
//! it, and `EndTxn` returns it for the producer's next transaction.
//!
//! Kafka's transaction requests run here too (ADR 0155), each as the native
//! request it maps to with a [`KafkaTxn`] beside it; what Kafka decides
//! differently, its `InitProducerId` rules ([`KafkaInit`]), is decided here
//! from the same applied state, and [`txn_refusal`] is the one check of a
//! request's producer id and epoch both dialects share.

use std::collections::BTreeSet;
use std::sync::Arc;
use std::time::Duration;

use lotse_proto::{
    AddPartitionsToTxnRequest, AddPartitionsToTxnResponse, CommitOffsetsResponse, DeleteGroupsResponse,
    DeleteOffsetsResponse, EndTxnRequest, EndTxnResponse, ErrorCode, GroupHeartbeatResponse, InitProducerRequest,
    InitProducerResponse, OutcomeResponse, Response, TxnPartitionResult, TxnResourceResult, VerifyTxnRequest,
};
use lotse_rt::{Instant, Runtime};

use super::{Clients, ClusterView, Outbox, Version, hint, ids, outcome, write_applied};
use crate::audit::Event;
use crate::coordinator::{Phase, TxnMeta};
use crate::groups::{GroupKind, GroupsState, Unwritten};
use crate::replica::{ProposeError, Proposed, Replica, StateMachine};
use crate::share::record::{ShareRecord, share_batch};
use crate::share::states::ShareStates;
use crate::signal::Signal;
use crate::wire::GroupId;

/// How long a coordinator record may take to commit before the request is
/// answered with `REQUEST_TIMED_OUT`.
const WRITE_TIMEOUT: Duration = Duration::from_secs(5);

/// The epoch at which Kafka's coordinator stops raising a producer's epoch and
/// hands out a new producer id instead (`Short.MAX_VALUE - 1`, Kafka's
/// `isEpochExhausted`), so a Kafka client never sees an epoch above 32,767.
/// Native transactions keep their own rule: a new id after 65,535.
pub(crate) const KAFKA_EPOCH_LIMIT: u16 = 32_766;

/// Which Kafka request a transaction request came as: its API key and
/// version, which decide Kafka's error codes and its transaction version.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct KafkaTxn {
    pub(crate) api_key: i16,
    pub(crate) version: i16,
}

impl KafkaTxn {
    /// Whether the request speaks Kafka's transaction version 2 (KIP-890
    /// part 2): `EndTxn` and `TxnOffsetCommit` from version 5.
    /// `AddPartitionsToTxn` up to version 3, `AddOffsetsToTxn` and
    /// `InitProducerId` say nothing of it. A `Produce` (from version 12)
    /// carries no `KafkaTxn`: its version travels as
    /// `Dialect::Translated::txn_version`.
    pub(crate) fn tv2(&self) -> bool {
        // Kafka's API keys: `EndTxn` 26, `TxnOffsetCommit` 28.
        matches!(self.api_key, 26 | 28) && self.version >= 5
    }
}

/// What a Kafka `InitProducerId` with a transactional id adds to the native
/// request: the request it came as, and the producer id and epoch the client
/// holds (KIP-360), `None` for a new producer.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct KafkaInit {
    pub(crate) txn: KafkaTxn,
    pub(crate) expected: Option<(u64, u16)>,
}

/// Why a request naming a transactional id, a producer id and an epoch is
/// refused before it changes anything ([`txn_refusal`]).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum TxnRefusal {
    /// The coordinator knows no such transactional id.
    UnknownId,
    /// The transactional id belongs to another producer id.
    OtherProducer,
    /// Another epoch of the producer holds the transactional id.
    Fenced,
    /// A change of the transactional id is being written or a decision
    /// carried out: ask again shortly.
    Concurrent,
}

impl TxnRefusal {
    /// The native code: what a native client has always been answered.
    pub(crate) fn native(self) -> ErrorCode {
        match self {
            TxnRefusal::UnknownId => ErrorCode::INVALID_TXN_STATE,
            TxnRefusal::OtherProducer | TxnRefusal::Fenced => ErrorCode::PRODUCER_FENCED,
            TxnRefusal::Concurrent => ErrorCode::CONCURRENT_TRANSACTIONS,
        }
    }
}

/// The check of a request's producer id and epoch against the transactional id's applied state `meta`, `busy` while
/// a change of it is being written, in the order of Kafka's `handleAddPartitionsToTransaction`, which the native
/// coordinator always had: a change in flight first (Kafka's `pendingTransitionInProgress`), then an unknown id,
/// another producer id and another epoch, and a decision being carried out (`PrepareCommit`, `PrepareAbort`) only
/// after them. So a fenced producer is told it is fenced also while the transaction it lost is being decided, and
/// only the current producer is told to ask again. Later requests keep this order (ADR 0155).
pub(crate) fn txn_refusal(meta: Option<&TxnMeta>, busy: bool, producer_id: u64, epoch: u16) -> Option<TxnRefusal> {
    if busy {
        return Some(TxnRefusal::Concurrent);
    }
    let Some(m) = meta else { return Some(TxnRefusal::UnknownId) };
    if m.producer_id != producer_id {
        return Some(TxnRefusal::OtherProducer);
    }
    if m.epoch != epoch {
        return Some(TxnRefusal::Fenced);
    }
    m.phase.preparing().is_some().then_some(TxnRefusal::Concurrent)
}

/// What a Kafka client's `EndTxn` of transaction version 1 comes to on the applied state ([`end_step_v1`]).
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum EndStep {
    /// Write `meta`, the decision, and answer `NONE` once it is written.
    Write(TxnMeta),
    /// Answer this code; nothing is written.
    Answer(ErrorCode),
    /// Refused by the producer's id, epoch or a change in flight; nothing is written.
    Refuse(TxnRefusal),
}

/// Kafka's `endTransactionWithTV1` on the applied state `meta` of the transactional id, `busy` while a change of it
/// is being written: `producer_id` must hold the id (else [`TxnRefusal::UnknownId`] or
/// [`TxnRefusal::OtherProducer`]) and `epoch` must be its epoch exactly ([`TxnRefusal::Fenced`]), checked before a
/// change in flight ([`TxnRefusal::Concurrent`]), in Kafka's order for this request. An ongoing transaction is decided
/// at the same epoch: `PrepareCommit` or `PrepareAbort` with `same_epoch` set and the next decision's number, which
/// its markers carry, so a partition tells them from a copy of an earlier decision's (ADR 0155). The decision just
/// completed asked again is done (`NONE`), the decision being carried out asked again is asked to wait, and anything
/// else, `Empty` included, is `INVALID_TXN_STATE`. Kafka keeps no previous producer id for this version, so no retry
/// is read from `prev_producer_id`: a completed commit or abort answers its repeat whatever came before it.
pub(crate) fn end_step_v1(meta: Option<&TxnMeta>, busy: bool, producer_id: u64, epoch: u16, commit: bool) -> EndStep {
    let Some(m) = meta else { return EndStep::Refuse(TxnRefusal::UnknownId) };
    if m.producer_id != producer_id {
        return EndStep::Refuse(TxnRefusal::OtherProducer);
    }
    if m.epoch != epoch {
        return EndStep::Refuse(TxnRefusal::Fenced);
    }
    if busy {
        return EndStep::Refuse(TxnRefusal::Concurrent);
    }
    match (m.phase, commit) {
        (Phase::Ongoing, _) => EndStep::Write(TxnMeta {
            phase: if commit { Phase::PrepareCommit } else { Phase::PrepareAbort },
            same_epoch: true,
            decisions: m.decisions.saturating_add(1),
            ..m.clone()
        }),
        (Phase::CompleteCommit, true) | (Phase::CompleteAbort, false) => EndStep::Answer(ErrorCode::NONE),
        (Phase::PrepareCommit, true) | (Phase::PrepareAbort, false) => EndStep::Refuse(TxnRefusal::Concurrent),
        _ => EndStep::Answer(ErrorCode::INVALID_TXN_STATE),
    }
}

/// The producer id and epoch of a meta as Kafka's coordinator holds them, and its previous producer id.
///
/// Lotse writes a version-2 rotation ([`end_step_v2`]) as one `Prepare` record that already asks for the new id
/// (producer id 0, so the record's index), keeping the old id as `prev_producer_id` and the old epoch as `last_epoch`;
/// Kafka keeps the old id and the epoch above the old one until the completion. So a meta in a `Prepare` phase whose
/// previous id is neither 0 nor its own id is such a rotation, and Kafka sees the old id at the old epoch + 1, which is
/// also what its markers carry. Every other meta is seen as it is, with a previous id of 0 read as its own id: Kafka
/// writes the current id as the previous one at every transition, and Lotse leaves it 0 in a meta without Kafka's
/// fields ([`txn_record`]).
pub(crate) fn kafka_view(m: &TxnMeta) -> (u64, u16, u64) {
    if m.phase.preparing().is_some()
        && m.prev_producer_id != 0
        && m.prev_producer_id != m.producer_id
        && let Some(last) = m.last_epoch
    {
        return (m.prev_producer_id, last.saturating_add(1), m.prev_producer_id);
    }
    let prev = if m.prev_producer_id == 0 { m.producer_id } else { m.prev_producer_id };
    (m.producer_id, m.epoch, prev)
}

/// Kafka's `endTransaction` for transaction version 2 (KIP-890, `TransactionCoordinator.scala`) on the applied state
/// `meta`, `busy` while a change of it is being written, in Kafka's order: an unknown id, a change in flight
/// ([`TxnRefusal::Concurrent`]), another producer id unless the request retries a rotation, and the epoch, which must
/// be the current one, or for a retry one below it (the decision raised it) or the exhausted epoch of the id before a
/// rotation. Every decision raises the epoch and records the one before as `last_epoch`; at an exhausted epoch
/// ([`KAFKA_EPOCH_LIMIT`]) it rotates the producer id instead ([`kafka_view`]). An ongoing transaction is decided;
/// `Empty` and a completed transaction take an abort, which only raises the epoch (no partitions, so no markers), and
/// refuse a commit with `INVALID_TXN_STATE`; a retry of the decision just completed is `NONE`, of the one being
/// carried out `CONCURRENT_TRANSACTIONS`, as is, unlike in Kafka, an abort at the current epoch while a decision is
/// carried out (ADR 0155).
pub(crate) fn end_step_v2(meta: Option<&TxnMeta>, busy: bool, producer_id: u64, epoch: u16, commit: bool) -> EndStep {
    let Some(m) = meta else { return EndStep::Refuse(TxnRefusal::UnknownId) };
    if busy {
        return EndStep::Refuse(TxnRefusal::Concurrent);
    }
    let (id, current, prev) = kafka_view(m);
    let retry_on_overflow = prev == producer_id && epoch == KAFKA_EPOCH_LIMIT && current == 0;
    let retry_on_bump = u32::from(current) == u32::from(epoch) + 1;
    if id != producer_id && !retry_on_overflow {
        return EndStep::Refuse(TxnRefusal::OtherProducer);
    }
    let valid = match m.phase {
        Phase::Ongoing | Phase::Empty => epoch == current,
        Phase::PrepareCommit | Phase::PrepareAbort => retry_on_bump,
        Phase::CompleteCommit | Phase::CompleteAbort => retry_on_bump || retry_on_overflow || epoch == current,
    };
    // The one place this leaves Kafka's table: an abort at the current epoch while the decision before it is carried
    // out ends the next transaction, which holds nothing yet. Kafka answers `PRODUCER_FENCED`, fatal to the
    // producer; its markers are quick enough that few clients meet it, Lotse's are a replicated write.
    if !commit && epoch == current && matches!(m.phase, Phase::PrepareCommit | Phase::PrepareAbort) {
        return EndStep::Refuse(TxnRefusal::Concurrent);
    }
    if !valid {
        return EndStep::Refuse(TxnRefusal::Fenced);
    }
    let retry = retry_on_bump || retry_on_overflow;
    let decide = |commit: bool| {
        let phase = if commit { Phase::PrepareCommit } else { Phase::PrepareAbort };
        let decided = TxnMeta { phase, same_epoch: false, last_epoch: Some(current), ..m.clone() };
        EndStep::Write(if current >= KAFKA_EPOCH_LIMIT {
            // Kafka's rotation: a new producer id at epoch 0, the old one kept for a retry and for the markers.
            TxnMeta { producer_id: 0, epoch: 0, prev_producer_id: id, ..decided }
        } else {
            TxnMeta { epoch: current + 1, ..decided }
        })
    };
    let invalid = EndStep::Answer(ErrorCode::INVALID_TXN_STATE);
    match (m.phase, commit) {
        (Phase::Ongoing, _) => decide(commit),
        (Phase::CompleteCommit, true) | (Phase::CompleteAbort, false) if retry => EndStep::Answer(ErrorCode::NONE),
        (Phase::CompleteCommit, true) | (Phase::CompleteAbort, true) => invalid,
        (Phase::CompleteCommit, false) if retry => invalid,
        (Phase::CompleteCommit | Phase::CompleteAbort | Phase::Empty, false) => decide(false),
        (Phase::Empty, true) => invalid,
        (Phase::PrepareCommit, true) | (Phase::PrepareAbort, false) => EndStep::Refuse(TxnRefusal::Concurrent),
        (Phase::PrepareCommit | Phase::PrepareAbort, _) => invalid,
    }
}

/// What an `InitProducer` with a transactional id comes to on the applied
/// state ([`init_step`]).
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum InitStep {
    /// Write `meta`, then answer the producer id (`None`: the record's own
    /// index, a new id) and `epoch`.
    Write { meta: TxnMeta, producer_id: Option<u64>, epoch: u16 },
    /// Write `meta`, which aborts the transaction left open with a raised
    /// epoch, and answer `CONCURRENT_TRANSACTIONS` at once: the client asks
    /// again once the abort is done.
    Abort(TxnMeta),
    /// Answer this code; nothing is written.
    Refuse(ErrorCode),
}

/// What an `InitProducer` for a transactional id whose applied state is
/// `current` does, `busy` while a change of it is being written; `kafka` for
/// a Kafka client's `InitProducerId`.
///
/// Natively a new instance raises the epoch, and past 65,535 gets a new
/// producer id. A Kafka client gets Kafka's rules: a new producer id once the
/// epoch reaches [`KAFKA_EPOCH_LIMIT`] (`prepareProducerIdRotation`), and the
/// id and epoch it holds checked as `prepareInitProducerIdTransit` checks
/// them: they must be the current id, or the previous id with an exhausted
/// epoch (a retry after a rotation); the current epoch is raised and recorded
/// as `last_epoch`, and a retry naming that epoch gets the current id and
/// epoch again; anything else is `PRODUCER_FENCED`.
pub(crate) fn init_step(current: Option<&TxnMeta>, busy: bool, timeout_ms: u32, kafka: Option<&KafkaInit>) -> InitStep {
    if busy {
        return InitStep::Refuse(ErrorCode::CONCURRENT_TRANSACTIONS);
    }
    // The count of same-epoch decisions goes on across instances: a
    // partition keys the last one it applied by producer id alone, so a
    // count that started over would make the next decision look old
    // (ADR 0155).
    let decisions = current.map_or(0, |m| m.decisions);
    let fresh = |producer_id, epoch| TxnMeta {
        producer_id,
        epoch,
        phase: Phase::Empty,
        timeout_ms,
        partitions: BTreeSet::new(),
        offsets: Default::default(),
        same_epoch: false,
        decisions,
        prev_producer_id: 0,
        last_epoch: None,
        offset_groups: None,
    };
    let Some(m) = current else {
        return InitStep::Write { meta: fresh(0, 0), producer_id: None, epoch: 0 };
    };
    let expected = kafka.and_then(|k| k.expected);
    // Kafka's `isValidProducerId`: the current id, or the one before a rotation named with its exhausted epoch, a
    // retry of the rotation whose answer was lost.
    if let Some((id, epoch)) = expected
        && id != m.producer_id
        && !(id == m.prev_producer_id && m.prev_producer_id != 0 && epoch >= KAFKA_EPOCH_LIMIT)
    {
        return InitStep::Refuse(ErrorCode::PRODUCER_FENCED);
    }
    match m.phase {
        Phase::Empty | Phase::CompleteCommit | Phase::CompleteAbort if kafka.is_some() => {
            let exhausted = m.epoch >= KAFKA_EPOCH_LIMIT;
            match expected {
                // Kafka's `prepareProducerIdRotation`: a new id, the old one kept for a retry, and the exhausted
                // epoch as the last one when the client named it.
                _ if exhausted && expected.is_none_or(|(_, e)| e == m.epoch) => InitStep::Write {
                    meta: TxnMeta {
                        prev_producer_id: m.producer_id,
                        last_epoch: expected.map(|(_, e)| e),
                        ..fresh(0, 0)
                    },
                    producer_id: None,
                    epoch: 0,
                },
                // A new instance: the epoch raised, no last epoch, so the old instance's retry is fenced. Like every
                // write but a rotation it ends the previous id ([`txn_record`]).
                None => InitStep::Write {
                    meta: fresh(m.producer_id, m.epoch + 1),
                    producer_id: Some(m.producer_id),
                    epoch: m.epoch + 1,
                },
                // The producer goes on after an error with the epoch it holds: raised, and recorded as the last.
                Some((_, e)) if e == m.epoch && !exhausted => InitStep::Write {
                    meta: TxnMeta { last_epoch: Some(m.epoch), ..fresh(m.producer_id, m.epoch + 1) },
                    producer_id: Some(m.producer_id),
                    epoch: m.epoch + 1,
                },
                // A retry of that, its answer lost: the same id and epoch again.
                Some((_, e)) if Some(e) == m.last_epoch => InitStep::Write {
                    meta: TxnMeta { last_epoch: m.last_epoch, ..fresh(m.producer_id, m.epoch) },
                    producer_id: Some(m.producer_id),
                    epoch: m.epoch,
                },
                Some(_) => InitStep::Refuse(ErrorCode::PRODUCER_FENCED),
            }
        }
        Phase::Empty | Phase::CompleteCommit | Phase::CompleteAbort => {
            // A new instance fences the old one with a higher epoch; at the
            // end of the epochs it gets a new producer id instead.
            let (producer_id, epoch) = match m.epoch.checked_add(1) {
                Some(e) => (Some(m.producer_id), e),
                None => (None, 0),
            };
            InitStep::Write { meta: fresh(producer_id.unwrap_or(0), epoch), producer_id, epoch }
        }
        // The old instance left a transaction open: abort it with a higher
        // epoch (fencing the old instance), then the client retries.
        Phase::Ongoing => InitStep::Abort(TxnMeta {
            epoch: m.epoch.saturating_add(1),
            phase: Phase::PrepareAbort,
            same_epoch: false,
            ..m.clone()
        }),
        Phase::PrepareCommit | Phase::PrepareAbort => InitStep::Refuse(ErrorCode::CONCURRENT_TRANSACTIONS),
    }
}

type Groups<R, S> = std::collections::BTreeMap<GroupId, Replica<R, S>>;

/// Why the coordinator cannot act: the code, and the leader if known.
type Refusal = (ErrorCode, Option<lotse_proto::LeaderHint>);

/// What to answer once a coordinator record commits.
pub(super) enum Then {
    /// `InitProducer`: the id (`None`: the record's own index) and epoch.
    Init { producer_id: Option<u64>, epoch: u16 },
    /// `AddPartitionsToTxn`: the answer, all `NONE` once written.
    Add(AddPartitionsToTxnResponse),
    /// `EndTxn`: the producer's id (`None`: the record's own index, a version-2 rotation) and new epoch.
    End { producer_id: Option<u64>, epoch: u16 },
    /// `VerifyTxn` with `add`: `NONE` once the partition is written into the transaction.
    Verified,
    /// `GroupHeartbeat` for a group of this kind: the answer once the group's record applied and the member is in it.
    Heartbeat(GroupHeartbeatResponse, GroupKind),
    /// `AddOffsetsToTxn`: the answer, `NONE` once written.
    Offsets(CommitOffsetsResponse),
    /// `CommitOffsets` for the group under this key: the answer once applied, unless a share group took the id.
    Committed(CommitOffsetsResponse, String),
    /// `DeleteGroups`: the answer once its last group's record is written, which commits after the others; the
    /// groups refused before anything was written keep their codes.
    DeleteGroups(DeleteGroupsResponse, Box<Event>),
    /// `DeleteOffsets`: the answer once the record is written; partitions refused before keep their codes.
    DeleteOffsets(DeleteOffsetsResponse),
    /// `WriteShareState`: `NONE` once applied if the state then held is the one written, else
    /// `FENCED_STATE_EPOCH`: apply ignored it.
    ShareWritten(super::share_state::ShareWrite),
    /// Kafka's `AlterShareGroupOffsets` or `DeleteShareGroupOffsets`: `NONE` once applied. Its group is busy until
    /// then and no share write was in flight when it was proposed, so applying it did what it says, unless another
    /// kind of group had the id by then.
    ShareOffsets(Box<Event>),
    /// A change of a request that needs several records, whose last one is answered: only its event for the audit
    /// log, once written.
    Changed(Box<Event>),
    /// `ReadShareState` with a leader epoch: the state held once the claim applied, else `FENCED_STATE_EPOCH`.
    ShareClaimed(super::share_state::ShareClaim),
    /// The coordinator's own record (completion, timeout): nobody waits.
    Nothing,
}

impl Then {
    /// What the audit log records once the record is written: the coordinator group's records are not copied there as
    /// the metadata group's are, so its leader records them as events of its node (ADR 0149).
    fn event(&self) -> Option<&Event> {
        match self {
            Then::DeleteGroups(_, e) | Then::ShareOffsets(e) | Then::Changed(e) => Some(e),
            _ => None,
        }
    }

    /// Whether the answer depends on what applying the record did, not only on its being written.
    fn waits_to_apply(&self) -> bool {
        matches!(
            self,
            Then::ShareWritten(_)
                | Then::ShareClaimed(_)
                | Then::ShareOffsets(_)
                | Then::Heartbeat(..)
                | Then::Committed(..)
        )
    }

    /// Why the record of the change `key` did nothing when it applied, from the state after it. A change is computed
    /// from the applied state, one at a time per group, but one that takes longer than [`WRITE_TIMEOUT`] to commit is no
    /// longer waited for, and offsets wait for nothing: a record ahead in the log may have given the id to a share
    /// group, or to another kind before a share group's came ([`crate::groups::GroupsState::apply_group`]). The next
    /// try is refused for what the group is by then.
    fn undone(&self, key: &Busy, state: &GroupsState) -> Option<ErrorCode> {
        let share = |key: &str| state.groups.get(key).is_some_and(|g| g.kind == GroupKind::Share);
        match (self, key) {
            (Then::Heartbeat(r, kind), Busy::Group(key)) if r.member_epoch > 0 => {
                let group = state.groups.get(key).filter(|g| g.kind == *kind);
                let joined = group.is_some_and(|g| g.members.contains_key(&r.member_id));
                (!joined).then_some(ErrorCode::CONCURRENT_GROUP_CHANGE)
            }
            (Then::ShareOffsets(_), Busy::Group(key)) => (!share(key)).then_some(ErrorCode::CONCURRENT_GROUP_CHANGE),
            (Then::Committed(_, key), _) => share(key).then_some(ErrorCode::GROUP_NOT_FOUND),
            _ => None,
        }
    }
}

/// What a record in flight changes, so that one change at a time runs.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
pub(super) enum Busy {
    /// A transactional id.
    Txn(String),
    /// A consumer group.
    Group(String),
    /// Nothing that needs serialising (committed offsets).
    Free,
    /// Forgetting keys of tenant incarnations that are gone (ADR 0069), or
    /// share states of streams that are: one such record at a time.
    Forget,
    /// A share group's state on a partition: one write at a time, so the state applied when its answer is
    /// given is its own or the one it was fenced by. What changes the states of a whole group or stream (a deletion,
    /// an alter) waits for the writes in flight ([`Clients::share_busy`]); a write proposed after it is fenced.
    Share(String, u64, u32),
}

/// How often the coordinator leader looks for keys to forget.
const FORGET_EVERY: Duration = Duration::from_secs(1);

/// The most a forget record names, in bytes of keys.
const FORGET_BYTES: usize = 256 * 1024;

/// A coordinator record in flight.
pub(super) struct PendingWrite {
    reply: Option<(Arc<Outbox>, u32)>,
    deadline: Instant,
    key: Busy,
    last: u64,
    term: u64,
    then: Then,
}

/// Markers for one decided transaction, for the node to write.
#[derive(Debug, Clone)]
pub(crate) struct MarkerJob {
    pub(crate) txn_id: String,
    pub(crate) producer_id: u64,
    pub(crate) epoch: u16,
    pub(crate) commit: bool,
    /// The coordinator group's term, as the markers' coordinator epoch.
    pub(crate) term: u64,
    pub(crate) partitions: BTreeSet<(u64, u32)>,
    /// The decision's number when it kept the epoch (`TxnMeta::same_epoch`,
    /// a version-1 Kafka `EndTxn`): the markers carry it (ADR 0155).
    pub(crate) decision: Option<u64>,
    /// Set when this node stops coordinating in `term`.
    pub(crate) cancel: Signal,
}

fn error_response(then: &Then, error: ErrorCode, leader_hint: Option<lotse_proto::LeaderHint>) -> Option<Response> {
    Some(match then {
        Then::Init { .. } => {
            Response::InitProducer(InitProducerResponse { error, producer_id: 0, producer_epoch: 0, leader_hint })
        }
        Then::Add(resp) => {
            let mut resp = resp.clone();
            resp.resources.iter_mut().flat_map(|r| r.partitions.iter_mut()).for_each(|p| p.error = error);
            Response::AddPartitionsToTxn(resp)
        }
        Then::End { .. } => Response::EndTxn(EndTxnResponse { error, producer_id: 0, producer_epoch: 0 }),
        Then::Verified | Then::ShareWritten(_) | Then::ShareOffsets(_) => {
            Response::Outcome(OutcomeResponse { error, leader_hint })
        }
        Then::ShareClaimed(_) => {
            Response::ReadShareState(lotse_proto::ReadShareStateResponse { error, leader_hint, ..Default::default() })
        }
        Then::Heartbeat(resp, _) => Response::GroupHeartbeat(GroupHeartbeatResponse {
            error,
            assignment: None,
            member_epoch: 0,
            ..resp.clone()
        }),
        Then::Offsets(resp) | Then::Committed(resp, _) => {
            let mut resp = resp.clone();
            resp.resources.iter_mut().flat_map(|r| r.partitions.iter_mut()).for_each(|p| p.error = error);
            Response::CommitOffsets(resp)
        }
        Then::DeleteGroups(resp, _) => {
            let mut resp = resp.clone();
            resp.results.iter_mut().filter(|g| g.error == ErrorCode::NONE).for_each(|g| g.error = error);
            Response::DeleteGroups(resp)
        }
        Then::DeleteOffsets(resp) => {
            let mut resp = resp.clone();
            let partitions = resp.resources.iter_mut().flat_map(|r| r.partitions.iter_mut());
            partitions.filter(|p| p.error == ErrorCode::NONE).for_each(|p| p.error = error);
            Response::DeleteOffsets(resp)
        }
        Then::Nothing | Then::Changed(_) => return None,
    })
}

impl Clients {
    /// The audit log's event for `actor`'s change `action` of the group under `key`, asked for from `peer`.
    pub(super) fn group_event(
        (actor, peer): (&crate::audit::Actor, &str),
        view: &ClusterView<'_>,
        action: &str,
        key: &str,
        (before, after): (String, String),
    ) -> Box<Event> {
        let (tenant, group) = ids::split(key);
        let e = crate::audit::node_event(crate::audit::Kind::Change, actor.clone(), view.unix_ms, peer);
        let (action, tenant, resource) = (action.to_string(), tenant.to_string(), group.to_string());
        Box::new(Event { action, tenant, resource, before, after, ..e })
    }

    /// The coordinator group's replica, if this node leads it and has applied
    /// an entry of its own term; otherwise the error to answer with.
    pub(super) fn coordinator<'a, R: Runtime, S: StateMachine>(
        view: &ClusterView<'_>,
        groups: &'a mut Groups<R, S>,
    ) -> Result<(GroupId, &'a mut Replica<R, S>), Refusal> {
        let g = view.coordinator.ok_or((ErrorCode::COORDINATOR_NOT_AVAILABLE, None))?;
        let replica = groups.get_mut(&g).ok_or((ErrorCode::COORDINATOR_NOT_AVAILABLE, None))?;
        let raft = replica.raft_ref();
        if raft.role() != lotse_raft::Role::Leader {
            return Err((ErrorCode::NOT_LEADER, hint(raft)));
        }
        if raft.log().term_at(replica.applied()) != Some(raft.term()) {
            return Err((ErrorCode::COORDINATOR_NOT_AVAILABLE, None));
        }
        Ok((g, replica))
    }

    /// Proposes a record setting `txn_id` to `meta`, answered by `then`; `at` is the round's time and cluster version
    /// 0.5 as this node's metadata view has it ([`Version`]). Only for a meta that fits a batch: a
    /// fresh one, or one written before with fixed-size fields changed or its partitions and offsets dropped. The two
    /// requests that grow a meta, `AddPartitionsToTxn` and `AddOffsetsToTxn`, make its record themselves
    /// ([`txn_record`]). A record that cannot be made is answered as one that could not be written, never a panic.
    fn write<R: Runtime, S: StateMachine>(
        &mut self,
        replica: &mut Replica<R, S>,
        at: (Instant, Version),
        txn_id: &str,
        meta: &TxnMeta,
        reply: Option<(Arc<Outbox>, u32)>,
        then: Then,
    ) {
        let (now, version) = at;
        match txn_record(replica, txn_id, meta, version) {
            Ok(record) => self.propose_record(replica, now, record, Busy::Txn(txn_id.into()), reply, then),
            Err(why) => {
                tracing::debug!(txn_id, ?why, "a coordinator record that cannot be written");
                if let (Some((outbox, id)), Some(resp)) = (reply, error_response(&then, unwritten(why), None)) {
                    outbox.push(id, &resp);
                }
            }
        }
    }

    /// Proposes a coordinator record that changes `key`, answered by `then`
    /// once committed.
    pub(super) fn propose_record<R: Runtime, S: StateMachine>(
        &mut self,
        replica: &mut Replica<R, S>,
        now: Instant,
        record: bytes::Bytes,
        key: Busy,
        reply: Option<(Arc<Outbox>, u32)>,
        then: Then,
    ) {
        match replica.propose_internal(record) {
            Ok(Proposed { last, term: Some(term), .. }) => {
                if key != Busy::Free {
                    self.busy.insert(key.clone());
                }
                let deadline = now + WRITE_TIMEOUT;
                self.writes.push(PendingWrite { reply, deadline, key, last, term, then });
            }
            Ok(_) => unreachable!("a coordinator record is never a duplicate"),
            Err(e) => {
                let code = match e {
                    ProposeError::NotLeader(_) => ErrorCode::NOT_LEADER,
                    // Longer than the group takes, which below cluster version 0.5 is shorter than a batch may be
                    // built (ADR 0150): the same refusal as one too long to build, and the state unchanged.
                    ProposeError::TooLarge { .. } => ErrorCode::MESSAGE_TOO_LARGE,
                    _ => ErrorCode::COORDINATOR_NOT_AVAILABLE,
                };
                if let (Some((outbox, id)), Some(resp)) = (reply, error_response(&then, code, hint(replica.raft_ref())))
                {
                    outbox.push(id, &resp);
                }
            }
        }
    }

    /// `InitProducer` with a transactional id, natively or as a Kafka client's `InitProducerId` (`kafka`):
    /// [`init_step`] on the applied state, then its record.
    #[allow(clippy::too_many_arguments)]
    pub(super) fn init_transactional<R: Runtime, S: StateMachine>(
        &mut self,
        outbox: Arc<Outbox>,
        id: u32,
        req: InitProducerRequest,
        txn_id: String,
        view: &ClusterView<'_>,
        groups: &mut Groups<R, S>,
        kafka: Option<KafkaInit>,
    ) {
        let fail = |error, leader_hint| {
            Response::InitProducer(InitProducerResponse { error, producer_id: 0, producer_epoch: 0, leader_hint })
        };
        let version = super::groups::kafka_version(view, groups);
        let (_, replica) = match Self::coordinator(view, groups) {
            Ok(c) => c,
            Err((code, h)) => return outbox.push(id, &fail(code, h)),
        };
        let busy = self.busy.contains(&Busy::Txn(txn_id.clone()));
        let current = replica.coordinator().get(&txn_id).cloned();
        let at = (view.now, version);
        match init_step(current.as_ref(), busy, req.txn_timeout_ms, kafka.as_ref()) {
            InitStep::Write { meta, producer_id, epoch } => {
                self.write(replica, at, &txn_id, &meta, Some((outbox, id)), Then::Init { producer_id, epoch })
            }
            InitStep::Abort(meta) => {
                self.write(replica, at, &txn_id, &meta, None, Then::Nothing);
                outbox.push(id, &fail(ErrorCode::CONCURRENT_TRANSACTIONS, None));
            }
            InitStep::Refuse(code) => outbox.push(id, &fail(code, None)),
        }
    }

    /// `AddPartitionsToTxn`, natively or as a Kafka client's (`kafka`), which also starts recording the groups
    /// `AddOffsetsToTxn` adds in a transaction it opens ([`offset_groups_after`]).
    pub(super) fn add_partitions<R: Runtime, S: StateMachine>(
        &mut self,
        outbox: Arc<Outbox>,
        id: u32,
        req: AddPartitionsToTxnRequest,
        view: &ClusterView<'_>,
        groups: &mut Groups<R, S>,
        kafka: bool,
    ) {
        let mut resp = AddPartitionsToTxnResponse {
            resources: req
                .resources
                .iter()
                .map(|r| TxnResourceResult {
                    resource_id: r.resource_id,
                    partitions: r
                        .partitions
                        .iter()
                        .map(|p| TxnPartitionResult { partition: *p, error: ErrorCode::NONE })
                        .collect(),
                })
                .collect(),
        };
        let all = |resp: &mut AddPartitionsToTxnResponse, error| {
            resp.resources.iter_mut().flat_map(|r| r.partitions.iter_mut()).for_each(|p| p.error = error);
        };
        // Unknown partitions are refused, and then nothing is added. A
        // runtime stream created a moment ago may not have reached this
        // node's metadata yet: that is a retriable answer, not a final one.
        let mut unknown = false;
        for r in &mut resp.resources {
            for p in &mut r.partitions {
                if view.group_of(r.resource_id, p.partition).is_none() {
                    p.error = view.absent(r.resource_id, None);
                    unknown = true;
                }
            }
        }
        if unknown {
            return outbox.push(id, &Response::AddPartitionsToTxn(resp));
        }
        let version = super::groups::kafka_version(view, groups);
        let (_, replica) = match Self::coordinator(view, groups) {
            Ok(c) => c,
            Err((code, _)) => {
                all(&mut resp, code);
                return outbox.push(id, &Response::AddPartitionsToTxn(resp));
            }
        };
        let current = replica.coordinator().get(&req.txn_id).cloned();
        let busy = self.busy.contains(&Busy::Txn(req.txn_id.clone()));
        if let Some(refusal) = txn_refusal(current.as_ref(), busy, req.producer_id, req.producer_epoch) {
            all(&mut resp, refusal.native());
            return outbox.push(id, &Response::AddPartitionsToTxn(resp));
        }
        let m = current.expect("checked");
        let mut partitions = if m.phase == Phase::Ongoing { m.partitions.clone() } else { BTreeSet::new() };
        let before = partitions.len();
        for r in &req.resources {
            partitions.extend(r.partitions.iter().map(|p| (r.resource_id, *p)));
        }
        if m.phase == Phase::Ongoing && partitions.len() == before {
            return outbox.push(id, &Response::AddPartitionsToTxn(resp));
        }
        let offsets = if m.phase == Phase::Ongoing { m.offsets.clone() } else { Default::default() };
        let offset_groups = offset_groups_after(&m, kafka, version);
        // A new transaction: the last decision's flag stays with it.
        let meta = TxnMeta { phase: Phase::Ongoing, partitions, offsets, same_epoch: false, offset_groups, ..m };
        // Added up over the transaction, its partitions may outgrow a batch: refused, the transaction unchanged.
        let record = match txn_record(replica, &req.txn_id, &meta, version) {
            Ok(record) => record,
            Err(why) => {
                all(&mut resp, unwritten(why));
                return outbox.push(id, &Response::AddPartitionsToTxn(resp));
            }
        };
        let key = Busy::Txn(req.txn_id.clone());
        self.propose_record(replica, view.now, record, key, Some((outbox, id)), Then::Add(resp));
    }

    /// `VerifyTxn`: a partition's leader asks, before it takes a producer's
    /// first transactional batch of an epoch, whether the transaction is
    /// open and holds that partition (ADR 0057); with `add`, for a Kafka
    /// client of transaction version 2, the coordinator adds the partition
    /// and answers once that is written (ADR 0155).
    pub(super) fn verify_txn<R: Runtime, S: StateMachine>(
        &mut self,
        outbox: Arc<Outbox>,
        id: u32,
        req: VerifyTxnRequest,
        view: &ClusterView<'_>,
        groups: &mut Groups<R, S>,
    ) {
        let version = super::groups::kafka_version(view, groups);
        let (_, replica) = match Self::coordinator(view, groups) {
            Ok(c) => c,
            Err((error, leader_hint)) => {
                return outbox.push(id, &Response::Outcome(OutcomeResponse { error, leader_hint }));
            }
        };
        let busy = self.busy.contains(&Busy::Txn(req.txn_id.clone()));
        if !req.add {
            let error = verdict(replica.coordinator().get(&req.txn_id), busy, &req);
            return outbox.push(id, &Response::Outcome(OutcomeResponse { error, leader_hint: None }));
        }
        // Kafka's transaction version 2: the partition's leader asks the coordinator to add the partition, as
        // `handleAddPartitionsToTransaction` does for a broker's `AddPartitionsToTxn` from version 4 (ADR 0155).
        let refuse = |error| Response::Outcome(OutcomeResponse { error, leader_hint: None });
        let current = replica.coordinator().get(&req.txn_id).cloned();
        if let Some(r) = txn_refusal(current.as_ref(), busy, req.producer_id, req.producer_epoch) {
            return outbox.push(id, &refuse(r.native()));
        }
        let m = current.expect("checked");
        let partition = (req.resource_id, req.partition);
        let ongoing = m.phase == Phase::Ongoing;
        if ongoing && m.partitions.contains(&partition) {
            return outbox.push(id, &refuse(ErrorCode::NONE));
        }
        // `Empty`, a completed transaction or one that does not hold the partition yet (a decision being carried out
        // was refused above): one record adds it, and a new transaction starts its timeout from then.
        let mut partitions = if ongoing { m.partitions.clone() } else { BTreeSet::new() };
        partitions.insert(partition);
        let offsets = if ongoing { m.offsets.clone() } else { Default::default() };
        let offset_groups = offset_groups_after(&m, true, version);
        let meta = TxnMeta { phase: Phase::Ongoing, partitions, offsets, same_epoch: false, offset_groups, ..m };
        let record = match txn_record(replica, &req.txn_id, &meta, version) {
            Ok(record) => record,
            Err(why) => return outbox.push(id, &refuse(unwritten(why))),
        };
        let key = Busy::Txn(req.txn_id.clone());
        self.propose_record(replica, view.now, record, key, Some((outbox, id)), Then::Verified);
    }

    /// `EndTxn`, natively or as a Kafka client's (`kafka`). Natively the decision raises the epoch (ADR 0029); a Kafka
    /// client of transaction version 1 gets [`end_step_v1`], which keeps it, and one of version 2 [`end_step_v2`].
    pub(super) fn end_txn<R: Runtime, S: StateMachine>(
        &mut self,
        outbox: Arc<Outbox>,
        id: u32,
        req: EndTxnRequest,
        view: &ClusterView<'_>,
        groups: &mut Groups<R, S>,
        kafka: Option<KafkaTxn>,
    ) {
        if let Some(k) = kafka {
            return self.end_txn_kafka(outbox, id, req, view, groups, k);
        }
        let answer = |error, producer_id, producer_epoch| {
            Response::EndTxn(EndTxnResponse { error, producer_id, producer_epoch })
        };
        let version = super::groups::kafka_version(view, groups);
        let (_, replica) = match Self::coordinator(view, groups) {
            Ok(c) => c,
            Err((code, _)) => return outbox.push(id, &answer(code, 0, 0)),
        };
        if self.busy.contains(&Busy::Txn(req.txn_id.clone())) {
            return outbox.push(id, &answer(ErrorCode::CONCURRENT_TRANSACTIONS, 0, 0));
        }
        // The refusals of `txn_refusal`, in the order a retry of the decision needs: one that finds the decision being
        // carried out, its epoch raised by one, is answered as done.
        let Some(m) = replica.coordinator().get(&req.txn_id).cloned() else {
            return outbox.push(id, &answer(TxnRefusal::UnknownId.native(), 0, 0));
        };
        if m.producer_id != req.producer_id {
            return outbox.push(id, &answer(TxnRefusal::OtherProducer.native(), 0, 0));
        }
        let decided = match m.phase {
            Phase::PrepareCommit | Phase::CompleteCommit => Some(true),
            Phase::PrepareAbort | Phase::CompleteAbort => Some(false),
            _ => None,
        };
        // A retry of the EndTxn that decided: the epoch was raised by one.
        if decided == Some(req.commit) && req.producer_epoch.checked_add(1) == Some(m.epoch) {
            return outbox.push(id, &answer(ErrorCode::NONE, m.producer_id, m.epoch));
        }
        if req.producer_epoch != m.epoch {
            return outbox.push(id, &answer(TxnRefusal::Fenced.native(), 0, 0));
        }
        match m.phase {
            // Nothing was added: nothing to commit or abort.
            Phase::Empty | Phase::CompleteCommit | Phase::CompleteAbort => {
                outbox.push(id, &answer(ErrorCode::NONE, m.producer_id, m.epoch))
            }
            Phase::Ongoing => {
                let Some(epoch) = m.epoch.checked_add(1) else {
                    // Out of epochs: the producer must start over with a new id.
                    return outbox.push(id, &answer(ErrorCode::PRODUCER_FENCED, 0, 0));
                };
                let phase = if req.commit { Phase::PrepareCommit } else { Phase::PrepareAbort };
                let meta = TxnMeta { epoch, phase, same_epoch: false, ..m };
                let then = Then::End { producer_id: Some(meta.producer_id), epoch };
                self.write(replica, (view.now, version), &req.txn_id, &meta, Some((outbox, id)), then);
            }
            Phase::PrepareCommit | Phase::PrepareAbort => outbox.push(id, &answer(ErrorCode::INVALID_TXN_STATE, 0, 0)),
        }
    }

    /// A Kafka client's `EndTxn`: transaction version 1 by [`end_step_v1`], version 2 by [`end_step_v2`]; both refused
    /// with `UNSUPPORTED_VERSION` while cluster version 0.4 is in force, as every Kafka transaction request is (ADR
    /// 0155), and with `COORDINATOR_NOT_AVAILABLE` while this node's metadata view may be behind (ADR 0164). A `NONE` answered without a record names the current producer id and epoch, which `EndTxn` version 5
    /// carries.
    fn end_txn_kafka<R: Runtime, S: StateMachine>(
        &mut self,
        outbox: Arc<Outbox>,
        id: u32,
        req: EndTxnRequest,
        view: &ClusterView<'_>,
        groups: &mut Groups<R, S>,
        kafka: KafkaTxn,
    ) {
        let answer = |error, (producer_id, producer_epoch)| {
            Response::EndTxn(EndTxnResponse { error, producer_id, producer_epoch })
        };
        let version = super::groups::kafka_version(view, groups);
        // A node that cannot tell whether 0.5 is in force asks the client to retry (ADR 0164): natively
        // `COORDINATOR_NOT_AVAILABLE`, which `txn_code` makes Kafka's `COORDINATOR_LOAD_IN_PROGRESS`.
        if let Some(code) = version.refusal(ErrorCode::UNSUPPORTED_VERSION, ErrorCode::COORDINATOR_NOT_AVAILABLE) {
            return outbox.push(id, &answer(code, (0, 0)));
        }
        let (_, replica) = match Self::coordinator(view, groups) {
            Ok(c) => c,
            Err((code, _)) => return outbox.push(id, &answer(code, (0, 0))),
        };
        let busy = self.busy.contains(&Busy::Txn(req.txn_id.clone()));
        let current = replica.coordinator().get(&req.txn_id);
        let held = current.map_or((0, 0), |m| (m.producer_id, m.epoch));
        let step = if kafka.tv2() { end_step_v2 } else { end_step_v1 };
        match step(current, busy, req.producer_id, req.producer_epoch, req.commit) {
            EndStep::Write(meta) => {
                let producer_id = (meta.producer_id != 0).then_some(meta.producer_id);
                let then = Then::End { producer_id, epoch: meta.epoch };
                self.write(replica, (view.now, version), &req.txn_id, &meta, Some((outbox, id)), then);
            }
            EndStep::Answer(code) if code == ErrorCode::NONE => outbox.push(id, &answer(code, held)),
            EndStep::Answer(code) => outbox.push(id, &answer(code, (0, 0))),
            EndStep::Refuse(r) => outbox.push(id, &answer(r.native(), (0, 0))),
        }
    }

    /// Answers coordinator records that are decided, starts marker jobs for
    /// decided transactions, aborts transactions past their timeout, and
    /// cancels everything when this node stops coordinating. Returns the
    /// jobs for the node to run.
    pub(super) fn coordinate<R: Runtime, S: StateMachine>(
        &mut self,
        view: &ClusterView<'_>,
        groups: &mut Groups<R, S>,
    ) -> Vec<MarkerJob> {
        let writes = std::mem::take(&mut self.writes);
        for w in writes {
            let Some((group, replica)) = view.coordinator.and_then(|g| groups.get(&g).map(|r| (g, r))) else {
                // Dropped with nobody to answer: its key must not stay busy, or the next write of it would be
                // refused for as long as this node lives.
                self.busy.remove(&w.key);
                continue;
            };
            let raft = replica.raft_ref();
            let code = match outcome(raft, w.last, w.term) {
                // Answered by what applying it did, so it waits for that.
                Some(ErrorCode::NONE) if w.then.waits_to_apply() && replica.applied() < w.last => {
                    self.writes.push(w);
                    continue;
                }
                Some(ErrorCode::NONE) => {
                    w.then.undone(&w.key, replica.coordinator().groups()).unwrap_or(ErrorCode::NONE)
                }
                Some(code) => code,
                None if view.now >= w.deadline => ErrorCode::REQUEST_TIMED_OUT,
                None => {
                    self.writes.push(w);
                    continue;
                }
            };
            self.busy.remove(&w.key);
            if code == ErrorCode::NONE
                && let Some(e) = w.then.event()
            {
                self.audit_sink.record(e.clone());
            }
            let Some((outbox, id)) = w.reply else { continue };
            let resp = if code == ErrorCode::NONE {
                match w.then {
                    Then::Init { producer_id, epoch } => Response::InitProducer(InitProducerResponse {
                        error: ErrorCode::NONE,
                        producer_id: producer_id.unwrap_or(w.last),
                        producer_epoch: epoch,
                        leader_hint: None,
                    }),
                    Then::Add(resp) => Response::AddPartitionsToTxn(resp),
                    Then::End { producer_id, epoch } => Response::EndTxn(EndTxnResponse {
                        error: ErrorCode::NONE,
                        producer_id: producer_id.unwrap_or(w.last),
                        producer_epoch: epoch,
                    }),
                    Then::Verified | Then::ShareOffsets(_) => {
                        Response::Outcome(OutcomeResponse { error: ErrorCode::NONE, leader_hint: None })
                    }
                    Then::ShareWritten(w) => {
                        let error = super::share_state::written_code(replica.coordinator().shares(), &w);
                        Response::Outcome(OutcomeResponse { error, leader_hint: None })
                    }
                    Then::ShareClaimed(w) => {
                        Response::ReadShareState(super::share_state::claimed_answer(replica.coordinator().shares(), &w))
                    }
                    Then::Heartbeat(resp, _) => Response::GroupHeartbeat(resp),
                    Then::Offsets(resp) | Then::Committed(resp, _) => Response::CommitOffsets(resp),
                    Then::DeleteGroups(resp, _) => Response::DeleteGroups(resp),
                    Then::DeleteOffsets(resp) => Response::DeleteOffsets(resp),
                    Then::Nothing | Then::Changed(_) => continue,
                }
            } else {
                match error_response(&w.then, code, hint(raft)) {
                    Some(r) => r,
                    None => continue,
                }
            };
            // A heartbeat answered here is at or above every offset commit
            // applied before it, so the member that takes a partition over
            // asks for at least its previous owner's commit (zone reads
            // design, section 2).
            let written = (code == ErrorCode::NONE).then_some(w.last);
            outbox.push_applied(id, &resp, &write_applied(group, replica, written));
        }

        let version = super::groups::kafka_version(view, groups);
        let Ok((_, replica)) = Self::coordinator(view, groups) else {
            // Not coordinating (any more): stop the jobs, forget the timers.
            for (_, (_, cancel)) in std::mem::take(&mut self.jobs) {
                cancel.set();
            }
            self.ongoing_since.clear();
            return Vec::new();
        };
        let term = replica.raft_ref().term();
        self.jobs.retain(|_, (t, cancel)| {
            let keep = *t == term;
            if !keep {
                cancel.set();
            }
            keep
        });
        let mut jobs = Vec::new();
        let mut timed_out = Vec::new();
        let mut completions = Vec::new();
        let state: Vec<(String, TxnMeta)> =
            replica.coordinator().iter().map(|(id, m)| (id.clone(), m.clone())).collect();
        self.ongoing_since.retain(|id, _| state.iter().any(|(i, m)| i == id && m.phase == Phase::Ongoing));
        for (txn_id, m) in state {
            match m.phase {
                Phase::Ongoing => {
                    // Measured from when this leader saw it ongoing.
                    let since = *self.ongoing_since.entry(txn_id.clone()).or_insert(view.now);
                    if view.now - since >= Duration::from_millis(u64::from(m.timeout_ms))
                        && !self.busy.contains(&Busy::Txn(txn_id.clone()))
                    {
                        timed_out.push((txn_id, m));
                    }
                }
                phase => {
                    let Some(commit) = phase.preparing() else { continue };
                    if self.jobs.contains_key(&txn_id) || self.busy.contains(&Busy::Txn(txn_id.clone())) {
                        continue;
                    }
                    // No partition to write a marker to (a transaction that
                    // only sent group offsets): complete it here. A job with
                    // nothing to do reports at once and is started again at
                    // every round until the completion is applied, which
                    // keeps a node busy without letting time pass.
                    if m.partitions.is_empty() {
                        completions.push((txn_id, m));
                        continue;
                    }
                    let cancel = Signal::default();
                    self.jobs.insert(txn_id.clone(), (term, cancel.clone()));
                    // A version-2 rotation's markers close the old producer id's transaction (`kafka_view`).
                    let (producer_id, epoch, _) = kafka_view(&m);
                    jobs.push(MarkerJob {
                        txn_id,
                        producer_id,
                        epoch,
                        commit,
                        term,
                        decision: m.same_epoch.then_some(m.decisions),
                        partitions: m.partitions,
                        cancel,
                    });
                }
            }
        }
        for (txn_id, m) in completions {
            self.complete(replica, view.now, &txn_id, m, version);
        }
        for (txn_id, m) in timed_out {
            // Abort with a higher epoch: the producer is fenced everywhere the
            // markers land.
            let meta = TxnMeta { epoch: m.epoch.saturating_add(1), phase: Phase::PrepareAbort, same_epoch: false, ..m };
            self.ongoing_since.remove(&txn_id);
            self.write(replica, (view.now, version), &txn_id, &meta, None, Then::Nothing);
        }
        if view.now >= self.next_forget && !self.busy.contains(&Busy::Forget) {
            self.next_forget = view.now + FORGET_EVERY;
            let keys = self.forgettable(view, replica.coordinator());
            if !keys.is_empty() {
                let record = crate::coordinator::forget_record(&keys);
                self.propose_record(replica, view.now, record, Busy::Forget, None, Then::Nothing);
            } else if version.in_force() {
                let resources = self.gone_shares(view, replica.coordinator().shares());
                let record = ShareRecord::Gone { resources };
                if let ShareRecord::Gone { resources } = &record
                    && !resources.is_empty()
                    && let Ok(record) = share_batch(&record)
                {
                    self.propose_record(replica, view.now, record, Busy::Forget, None, Then::Nothing);
                }
            }
        }
        jobs
    }

    /// Keys of tenant incarnations that are gone (ADR 0069), as many as one
    /// record takes. A transaction that is still running is left to end
    /// first, by its client or its timeout: its partitions wait for its
    /// markers. A key with a record in flight waits too.
    fn forgettable(&self, view: &ClusterView<'_>, state: &crate::coordinator::CoordinatorState) -> Vec<String> {
        let mut out = Vec::new();
        let mut bytes = 0;
        for key in state.keys() {
            if !ids::doomed(key, view.access) {
                continue;
            }
            let running = state
                .get(key)
                .is_some_and(|m| matches!(m.phase, Phase::Ongoing | Phase::PrepareCommit | Phase::PrepareAbort));
            let busy = self.busy.contains(&Busy::Txn(key.to_string()))
                || self.busy.contains(&Busy::Group(key.to_string()))
                || self.share_busy(key);
            if running || busy {
                continue;
            }
            bytes += key.len() + 2;
            if bytes > FORGET_BYTES && !out.is_empty() {
                break;
            }
            out.push(key.to_string());
        }
        out
    }

    /// The deleted streams share states are still held of, as many as one record takes: Kafka's
    /// `maybeCleanupShareGroupState`. Resource ids are never reused (ADR 0100), so such a state serves no one. A
    /// stream with a share write in flight waits.
    fn gone_shares(&self, view: &ClusterView<'_>, states: &ShareStates) -> Vec<u64> {
        let writing: BTreeSet<u64> =
            self.busy.iter().filter_map(|b| if let Busy::Share(_, r, _) = b { Some(*r) } else { None }).collect();
        let gone = |r: &u64| view.deleted.contains(r) && !writing.contains(r);
        states.resources().into_iter().filter(gone).take(FORGET_BYTES / 8).collect()
    }

    /// Whether a write of some share state of the group under `key` is in flight.
    pub(super) fn share_busy(&self, key: &str) -> bool {
        let of = |r, p| Busy::Share(key.to_string(), r, p);
        self.busy.range(of(0, 0)..=of(u64::MAX, u32::MAX)).next().is_some()
    }

    /// Every marker of `txn_id`'s decision in `term` is written: complete it.
    pub(crate) fn markers_written<R: Runtime, S: StateMachine>(
        &mut self,
        txn_id: &str,
        term: u64,
        view: &ClusterView<'_>,
        groups: &mut Groups<R, S>,
    ) {
        if self.jobs.get(txn_id).is_some_and(|(t, _)| *t == term) {
            self.jobs.remove(txn_id);
        }
        let version = super::groups::kafka_version(view, groups);
        let Ok((_, replica)) = Self::coordinator(view, groups) else { return };
        if replica.raft_ref().term() != term || self.busy.contains(&Busy::Txn(txn_id.into())) {
            return;
        }
        let Some(m) = replica.coordinator().get(txn_id).cloned() else { return };
        self.complete(replica, view.now, txn_id, m, version);
    }

    /// Writes the completion of a decided transaction whose markers are all
    /// written (or that has none to write).
    fn complete<R: Runtime, S: StateMachine>(
        &mut self,
        replica: &mut Replica<R, S>,
        now: Instant,
        txn_id: &str,
        m: TxnMeta,
        version: Version,
    ) {
        let phase = match m.phase {
            Phase::PrepareCommit => Phase::CompleteCommit,
            Phase::PrepareAbort => Phase::CompleteAbort,
            _ => return,
        };
        // As Kafka's completion empties the transaction's partitions, the groups' offsets partitions among them.
        let offset_groups = m.offset_groups.as_ref().map(|_| BTreeSet::new());
        let meta = TxnMeta { phase, partitions: BTreeSet::new(), offsets: Default::default(), offset_groups, ..m };
        self.write(replica, (now, version), txn_id, &meta, None, Then::Nothing);
    }
}

/// The groups a transaction records as added by `AddOffsetsToTxn` ([`TxnMeta::offset_groups`]) once a request makes
/// `m` ongoing: an ongoing transaction's own; for one the request opens, none yet if `kafka`, a Kafka client's
/// request, and the record may take the form of cluster version 0.5 (`version` in force, or the id already written in
/// it, [`txn_record`]), else `None`, which records nothing and takes any group, as before (ADR 0155). So a native
/// transaction keeps its native record, and no record's form depends on a version this node cannot tell (ADR 0164).
pub(super) fn offset_groups_after(m: &TxnMeta, kafka: bool, version: Version) -> Option<BTreeSet<String>> {
    if m.phase == Phase::Ongoing {
        m.offset_groups.clone()
    } else {
        (kafka && (version.in_force() || m.has_kafka_fields())).then(BTreeSet::new)
    }
}

/// The coordinator's answer to `VerifyTxn` for the transactional id's
/// applied state `meta`; `busy` while a change to it is being written.
pub(crate) fn verdict(meta: Option<&TxnMeta>, busy: bool, req: &VerifyTxnRequest) -> ErrorCode {
    let Some(m) = meta else { return ErrorCode::INVALID_TXN_STATE };
    if m.producer_id != req.producer_id || req.producer_epoch < m.epoch {
        return ErrorCode::PRODUCER_FENCED;
    }
    // What is being written may end the transaction or add the partition:
    // ask again once it is decided.
    if busy {
        return ErrorCode::CONCURRENT_TRANSACTIONS;
    }
    if req.producer_epoch != m.epoch
        || m.phase != Phase::Ongoing
        || !m.partitions.contains(&(req.resource_id, req.partition))
    {
        return ErrorCode::INVALID_TXN_STATE;
    }
    ErrorCode::NONE
}

/// The record setting `txn_id` to `meta` in the coordinator group led by `replica`. `version` is cluster version 0.5
/// as this node's metadata view has it; a meta whose applied state already holds Kafka's fields was written under
/// 0.5, which never goes back, so its record may take that form too even while the view lags behind (ADR 0155). A
/// meta without Kafka's fields takes the older form whatever the version, so its form never depends on a view that
/// may be behind; one with them, not written so before, is refused while 0.5 is not known to be in force, retriably
/// ([`unwritten`]), as ADR 0164 asks. Without that, a coordinator whose metadata replica is behind its coordinator replica could not write
/// the next state of such a transactional id at all.
///
/// It is also where the previous producer id moves on, as Kafka's `prepareTransitionTo` writes the current id as
/// the previous one at every transition but a rotation: a meta with Kafka's fields is written with
/// `prev_producer_id` set to its own producer id, unless it asks for a new id (producer id 0), which is the rotation
/// that keeps the old id for a retry. So the id before a rotation counts for a retried `InitProducerId` only until the
/// next write of the transactional id, whatever request makes it. A meta without Kafka's fields keeps 0, which
/// validates the same: the current id is valid anyway. The completion of a decision keeps the decision's previous id,
/// as Kafka's completion names the id that was current while the decision was carried out: after a version-2
/// rotation ([`end_step_v2`]) that is the old id, which a retried `EndTxn` names, and otherwise it is the id itself.
pub(super) fn txn_record<R: Runtime, S: StateMachine>(
    replica: &Replica<R, S>,
    txn_id: &str,
    meta: &TxnMeta,
    version: Version,
) -> Result<bytes::Bytes, Unwritten> {
    let written_kafka = replica.coordinator().get(txn_id).is_some_and(TxnMeta::has_kafka_fields);
    let completes = matches!(meta.phase, Phase::CompleteCommit | Phase::CompleteAbort);
    let meta = if meta.producer_id != 0 && meta.has_kafka_fields() && !completes {
        &TxnMeta { prev_producer_id: meta.producer_id, ..meta.clone() }
    } else {
        meta
    };
    crate::coordinator::record(txn_id, meta, version.in_force() || written_kafka)
}

/// The native refusal of a coordinator record that cannot be made: one longer than a batch may be is
/// `MESSAGE_TOO_LARGE`, as one the group refuses for its length ([`Clients::propose_record`]); a form the cluster
/// version does not have yet is retriable, since the version only rises.
pub(super) fn unwritten(why: Unwritten) -> ErrorCode {
    match why {
        Unwritten::BeforeKafka => ErrorCode::COORDINATOR_NOT_AVAILABLE,
        Unwritten::TooLarge => ErrorCode::MESSAGE_TOO_LARGE,
    }
}

#[cfg(test)]
mod tests;
