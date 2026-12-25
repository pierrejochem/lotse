//! `ReadShareState` and `WriteShareState`: a share partition's leader reads
//! and writes the group's settled state in the coordinator group (Kafka's
//! share-group state persister, KIP-932). Only nodes send them; the
//! coordinator's leader serves them once it applied an entry of its term,
//! so what it reads is everything any earlier leader answered.
//!
//! A write's record is written only from cluster version 0.5, and is
//! answered once applied, by what applying it did: the state is the one
//! written, or the write was fenced and changed nothing. One write per
//! group and partition is in flight at a time, so nothing else can apply
//! between the write and its answer. A write that is fenced by the state
//! the leader has applied is refused before anything is written.
//!
//! A read that names the reader's leader epoch claims the state for it
//! first, as Kafka's `readStateAndMaybeUpdateLeaderEpoch`: a record that
//! raises the state's leader epoch and keeps the state as it is when the
//! record applies, not as it was when the claim was made, written under the
//! same one-at-a-time rule and answered once applied, with what is held then.
//! A write of an earlier leader is then fenced wherever it is: applied before
//! the claim, it is in the state the reader gets; after it, it is ignored. A
//! write may be ahead of the claim in the log although none counts as in
//! flight: one that takes longer than 5 s to commit is no longer waited for.
//! Its leader may be told that it is written until the claim applies, so a
//! claim that brought the state it was made from would take back what a
//! member was answered. A claim at the
//! leader epoch held is one that arrives again, late or because its answer
//! was lost, or the same leader loading again: its record changes nothing,
//! or it would fence the leader that has loaded meanwhile, but is written all
//! the same, so that the answer names what a newer leader of the coordinator
//! group may have applied. Without the claim, such a write could apply between the read and the reader's own
//! first write and be answered as written, and the new leader would deliver
//! again what a member had accepted.
//!
//! Writes are numbered by their leader, and one that is not later than the
//! one held at the same epochs changes nothing: a write sent again after a
//! lost answer may arrive twice, the second time after others that followed
//! it. The write held already is answered as written.
//!
//! A write of a state that was deleted since its writer loaded it (its group
//! or stream was deleted, or its offsets) is fenced as well, whether nothing
//! took its place or a new state did: new states start above the epochs of
//! all deleted ones ([`crate::share::states`]).
//!
//! The first claim of a group on a stream makes a state for every partition
//! the stream has then, without a start offset. A partition claimed later
//! that has none was added since, and starts at offset 0, so that nothing
//! produced to it before its first fetch is skipped: Kafka's coordinator
//! does the same when a member's heartbeat brings a topic or a partition it
//! does not know (`GroupMetadataManager.buildInitializeShareGroupStateRequest`).
//! Here it is the first fetch, so a partition added between a group's first
//! heartbeat and its first fetch of the stream starts as the others do. A
//! claim for a partition this node does not know yet, and any first claim
//! while its metadata state may be behind, is refused retriably: what was
//! there from the start could not be told from what was added.
//!
//! A claim is refused with `GROUP_NOT_FOUND`, nothing written, unless the
//! group is a share group with members. Only this leader can tell: the
//! partition's leader may hold no replica of the coordinator group, or one
//! that is behind, and any id would otherwise make a record that nothing
//! removes. Kafka refuses the read of a share partition that no share group
//! initialised in the same way.

use std::collections::BTreeMap;
use std::sync::Arc;

use lotse_proto::{
    ErrorCode, OutcomeResponse, ReadShareStateRequest, ReadShareStateResponse, Response, ShareStateBatch,
    WriteShareStateRequest, share_batch_state,
};
use lotse_rt::Runtime;

use super::coord::{Busy, Then};
use super::{Clients, ClusterView, Outbox, VERSION_UNKNOWN};
use crate::groups::GroupKind;
use crate::replica::{Replica, StateMachine};
use crate::share::record::{RecordError, ShareRecord, share_batch};
use crate::share::states::{Held, ShareStates};
use crate::share::{BatchState, Settled, StateBatch};
use crate::wire::GroupId;

type Groups<R, S> = BTreeMap<GroupId, Replica<R, S>>;

/// A share write waiting for its record to apply: the coordinator key, the partition and the state written.
#[derive(Debug, Clone)]
pub(super) struct ShareWrite {
    key: String,
    resource: u64,
    partition: u32,
    held: Held,
}

/// A claim waiting for its record to apply: the coordinator key, the partition and the leader epoch it claims for.
#[derive(Debug, Clone)]
pub(super) struct ShareClaim {
    key: String,
    resource: u64,
    partition: u32,
    leader_epoch: i32,
}

/// The answer to a read whose claim applied: the state held now if it is claimed for the reader, else
/// `FENCED_STATE_EPOCH`: a newer leader claimed it, or it was altered or deleted.
pub(super) fn claimed_answer(states: &ShareStates, c: &ShareClaim) -> ReadShareStateResponse {
    match states.get(&c.key, c.resource, c.partition).filter(|held| held.leader_epoch == c.leader_epoch) {
        Some(held) => read_answer(held),
        None => ReadShareStateResponse { error: ErrorCode::FENCED_STATE_EPOCH, ..ReadShareStateResponse::default() },
    }
}

/// The answer that names `held`.
fn read_answer(held: &Held) -> ReadShareStateResponse {
    ReadShareStateResponse {
        found: true,
        leader_epoch: held.leader_epoch,
        state_epoch: held.settled.state_epoch,
        write: held.settled.write,
        start_offset: held.settled.start_offset,
        batches: held
            .settled
            .batches
            .iter()
            .map(|b| ShareStateBatch {
                first: b.first,
                last: b.last,
                delivery_count: b.delivery_count,
                state: batch_code(b.state),
            })
            .collect(),
        ..ReadShareStateResponse::default()
    }
}

/// The settled state a read answer names, or `None` for a batch in no settled state.
pub(super) fn settled_of_answer(resp: &ReadShareStateResponse) -> Option<Settled> {
    let batches = resp
        .batches
        .iter()
        .map(|b| {
            let state = batch_state(b.state)?;
            Some(StateBatch { first: b.first, last: b.last, delivery_count: b.delivery_count, state })
        })
        .collect::<Option<Vec<_>>>()?;
    Some(Settled { start_offset: resp.start_offset, state_epoch: resp.state_epoch, write: resp.write, batches })
}

/// The batches of a write of `settled`.
pub(super) fn batches_of(settled: &Settled) -> Vec<ShareStateBatch> {
    settled
        .batches
        .iter()
        .map(|b| ShareStateBatch {
            first: b.first,
            last: b.last,
            delivery_count: b.delivery_count,
            state: batch_code(b.state),
        })
        .collect()
}

/// The answer to a share write whose record applied: `NONE` if the state now held is the one written, else
/// `FENCED_STATE_EPOCH`: applying ignored it.
pub(super) fn written_code(states: &ShareStates, w: &ShareWrite) -> ErrorCode {
    if states.get(&w.key, w.resource, w.partition) == Some(&w.held) {
        ErrorCode::NONE
    } else {
        ErrorCode::FENCED_STATE_EPOCH
    }
}

fn batch_state(code: u8) -> Option<BatchState> {
    Some(match code {
        share_batch_state::AVAILABLE => BatchState::Available,
        share_batch_state::ACKNOWLEDGED => BatchState::Acknowledged,
        share_batch_state::ARCHIVED => BatchState::Archived,
        share_batch_state::ARCHIVING => BatchState::Archiving,
        _ => return None,
    })
}

fn batch_code(state: BatchState) -> u8 {
    match state {
        BatchState::Available => share_batch_state::AVAILABLE,
        BatchState::Acknowledged => share_batch_state::ACKNOWLEDGED,
        BatchState::Archived => share_batch_state::ARCHIVED,
        BatchState::Archiving => share_batch_state::ARCHIVING,
        // Never written down, so never held.
        BatchState::Acquired => unreachable!("an acquired batch is not settled"),
    }
}

/// The settled state a write asks for, or `None` for a batch state that is not settled. Batches wholly below the
/// start are dropped, as Kafka's share coordinator drops them; the record refuses them.
fn settled_of(req: &WriteShareStateRequest) -> Option<Settled> {
    let mut batches = Vec::with_capacity(req.batches.len());
    for b in &req.batches {
        let state = batch_state(b.state)?;
        if b.last >= req.start_offset {
            batches.push(StateBatch { first: b.first, last: b.last, delivery_count: b.delivery_count, state });
        }
    }
    Some(Settled { start_offset: req.start_offset, state_epoch: req.state_epoch, write: req.write, batches })
}

impl Clients {
    /// `ReadShareState`: the state of a group on a partition as the coordinator's leader applied it, claimed first
    /// for the reader's leader epoch when it names one above the state's (see the module docs).
    pub(super) fn read_share_state<R: Runtime, S: StateMachine>(
        &mut self,
        outbox: Arc<Outbox>,
        id: u32,
        req: &ReadShareStateRequest,
        view: &ClusterView<'_>,
        groups: &mut Groups<R, S>,
    ) {
        let refuse = |error| Response::ReadShareState(ReadShareStateResponse { error, ..Default::default() });
        let version = super::groups::kafka_version(view, groups);
        let (_, replica) = match Self::coordinator(view, groups) {
            Ok(c) => c,
            Err((error, leader_hint)) => {
                let resp = ReadShareStateResponse { error, leader_hint, ..ReadShareStateResponse::default() };
                return outbox.push(id, &Response::ReadShareState(resp));
            }
        };
        let held = replica.coordinator().shares().get(&req.group, req.resource, req.partition);
        if req.leader_epoch < 0 {
            let resp = held.map_or_else(ReadShareStateResponse::default, read_answer);
            return outbox.push(id, &Response::ReadShareState(resp));
        }
        // A claim waits for a write in flight, which it would otherwise overtake: the answer would not name it.
        let busy = Busy::Share(req.group.clone(), req.resource, req.partition);
        if self.busy.contains(&busy) {
            return outbox.push(id, &refuse(ErrorCode::CONCURRENT_GROUP_CHANGE));
        }
        // The partitions a stream new to the group has, all but the one claimed to be initialised beside the claim.
        let mut init = None;
        let state_epoch = match held {
            Some(held) if req.leader_epoch < held.leader_epoch => {
                return outbox.push(id, &refuse(ErrorCode::FENCED_STATE_EPOCH));
            }
            Some(held) => held.settled.state_epoch,
            // Not initialised: without a start offset the reader resolves it and writes it.
            None => {
                let shares = replica.coordinator().shares();
                let new = shares.first_start(&req.group, req.resource) < 0;
                init = new.then(|| (req.group.clone(), req.resource));
                shares.floor()
            }
        };
        if let Some(code) = version.refusal(ErrorCode::UNSUPPORTED_VERSION, ErrorCode::COORDINATOR_NOT_AVAILABLE) {
            if code == ErrorCode::COORDINATOR_NOT_AVAILABLE {
                tracing::debug!("{VERSION_UNKNOWN}");
            }
            return outbox.push(id, &refuse(code));
        }
        let group = replica.coordinator().groups().groups.get(&req.group);
        if !group.is_some_and(|g| g.kind == GroupKind::Share && !g.members.is_empty()) {
            return outbox.push(id, &refuse(ErrorCode::GROUP_NOT_FOUND));
        }
        if held.is_none() {
            let stream = view.streams.iter().find(|s| s.resource_id == req.resource);
            let partitions = stream.and_then(|s| u32::try_from(s.partitions.len()).ok()).unwrap_or(0);
            // A state that may be behind may know too few partitions: the `Init` would leave the others out, and they
            // would later count as added.
            if view.metadata_behind || req.partition >= partitions {
                return outbox.push(id, &refuse(ErrorCode::COORDINATOR_NOT_AVAILABLE));
            }
            // Before the claim in the log, so whoever finds the claim finds these too.
            if let Some((group, resource)) = init.filter(|_| partitions > 1) {
                let Ok(record) = share_batch(&ShareRecord::Init { group, resource, partitions }) else {
                    return outbox.push(id, &refuse(ErrorCode::COORDINATOR_NOT_AVAILABLE));
                };
                self.propose_record(replica, view.now, record, Busy::Free, None, Then::Nothing);
            }
        }
        let record = ShareRecord::Claim {
            group: req.group.clone(),
            resource: req.resource,
            partition: req.partition,
            leader_epoch: req.leader_epoch,
            state_epoch,
        };
        let bytes = match share_batch(&record) {
            Ok(bytes) => bytes,
            // Its group id fits, as it is held; should it not, the reader is told it cannot load, not a panic.
            Err(_) => return outbox.push(id, &refuse(ErrorCode::COORDINATOR_NOT_AVAILABLE)),
        };
        let claim = ShareClaim {
            key: req.group.clone(),
            resource: req.resource,
            partition: req.partition,
            leader_epoch: req.leader_epoch,
        };
        self.propose_record(replica, view.now, bytes, busy, Some((outbox, id)), Then::ShareClaimed(claim));
    }

    /// `WriteShareState`: one record that sets the state, answered once applied.
    pub(super) fn write_share_state<R: Runtime, S: StateMachine>(
        &mut self,
        outbox: Arc<Outbox>,
        id: u32,
        req: WriteShareStateRequest,
        view: &ClusterView<'_>,
        groups: &mut Groups<R, S>,
    ) {
        let refuse = |error| Response::Outcome(OutcomeResponse { error, leader_hint: None });
        let version = super::groups::kafka_version(view, groups);
        let (_, replica) = match Self::coordinator(view, groups) {
            Ok(c) => c,
            Err((error, leader_hint)) => {
                return outbox.push(id, &Response::Outcome(OutcomeResponse { error, leader_hint }));
            }
        };
        // A share state is a format of cluster version 0.5: nothing is written before it (ADR 0127), and a node
        // that cannot tell answers a code the writer retries (ADR 0164).
        if let Some(code) = version.refusal(ErrorCode::UNSUPPORTED_VERSION, ErrorCode::COORDINATOR_NOT_AVAILABLE) {
            if code == ErrorCode::COORDINATOR_NOT_AVAILABLE {
                tracing::debug!("{VERSION_UNKNOWN}");
            }
            return outbox.push(id, &refuse(code));
        }
        let busy = Busy::Share(req.group.clone(), req.resource, req.partition);
        if self.busy.contains(&busy) {
            return outbox.push(id, &refuse(ErrorCode::CONCURRENT_GROUP_CHANGE));
        }
        let Some(settled) = settled_of(&req) else {
            return outbox.push(id, &refuse(ErrorCode::INVALID_REQUEST));
        };
        // The same rule apply follows, on the state applied: a fenced writer is told so with nothing written.
        let states = replica.coordinator().shares();
        if states
            .get(&req.group, req.resource, req.partition)
            .is_some_and(|h| h.leader_epoch == req.leader_epoch && h.settled == settled)
        {
            return outbox.push(id, &refuse(ErrorCode::NONE));
        }
        if states.fences(&req.group, req.resource, req.partition, req.leader_epoch, &settled) {
            return outbox.push(id, &refuse(ErrorCode::FENCED_STATE_EPOCH));
        }
        let record = ShareRecord::Write {
            group: req.group.clone(),
            resource: req.resource,
            partition: req.partition,
            leader_epoch: req.leader_epoch,
            settled: settled.clone(),
        };
        let bytes = match share_batch(&record) {
            Ok(bytes) => bytes,
            Err(RecordError::TooLarge) => return outbox.push(id, &refuse(ErrorCode::MESSAGE_TOO_LARGE)),
            Err(_) => return outbox.push(id, &refuse(ErrorCode::INVALID_REQUEST)),
        };
        let held = Held { leader_epoch: req.leader_epoch, settled };
        let then =
            Then::ShareWritten(ShareWrite { key: req.group, resource: req.resource, partition: req.partition, held });
        self.propose_record(replica, view.now, bytes, busy, Some((outbox, id)), then);
    }
}
