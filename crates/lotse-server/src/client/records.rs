//! `DeleteRecords` (ADR 0161): a stream partition's leader moves its log start
//! forward by writing one log-start batch, which every replica applies, so a
//! failover, a restart and a snapshot keep the new start. Readers start there
//! at once ([`crate::replica::Replica::log_start`]); the segments wholly below
//! it go later with retention's next cut, never part of a segment.
//!
//! The leader takes the request only once it has applied an entry of its own
//! term: before that its commit index, the high watermark a delete may reach,
//! can lag offsets already read. An offset above the high watermark is
//! refused with `OFFSET_OUT_OF_RANGE`; one at or below the applied start
//! writes nothing and answers that start, as Kafka's
//! `maybeIncrementLogStartOffset` leaves a start that is already further. A
//! start only a batch not yet applied holds is no such start: that batch may
//! never commit, so the request writes a batch of its own and waits for it,
//! and is never acknowledged by a start that can still fall back. A stream
//! that only compacts keeps its records by key, not by offset, and is
//! refused, as Kafka refuses a topic whose `cleanup.policy` lacks `delete`.
//!
//! Every delete answered as written is in the audit log (ADR 0149): the
//! batch is a write of the partition's group, which the metadata pump does
//! not see, so the node records it as its own event of kind `change`, as it
//! records sign-ins and denials, naming the principal, the tenant, the
//! stream, the partition and the start before and after.

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

use lotse_proto::{
    DeleteRecordsPartitionResponse, DeleteRecordsRequest, DeleteRecordsResourceResponse, DeleteRecordsResponse,
    ErrorCode, Response, delete_records,
};
use lotse_raft::Role;
use lotse_rt::{Instant, Runtime};

use super::{Clients, ClusterView, Outbox, hint, outcome};
use crate::metadata::Cleanup;
use crate::replica::{ProposeError, Replica, StateMachine};
use crate::wire::GroupId;

/// A `DeleteRecords` whose log-start batches are not all applied yet.
pub(super) struct PendingDelete {
    outbox: Arc<Outbox>,
    correlation_id: u32,
    deadline: Instant,
    response: DeleteRecordsResponse,
    /// Each batch proposed.
    waiting: Vec<Waiting>,
    /// Who asked, for the audit log.
    actor: crate::audit::Actor,
}

/// One log-start batch a `DeleteRecords` waits for.
struct Waiting {
    resource: usize,
    partition: usize,
    group: GroupId,
    last: u64,
    term: u64,
    /// The stream's name and tenant, for the audit log.
    stream: (String, String),
    /// The applied start when the batch was proposed.
    before: u64,
}

impl Clients {
    /// `DeleteRecords` on the partitions this node leads.
    pub(super) fn delete_records<R: Runtime, S: StateMachine>(
        &mut self,
        outbox: Arc<Outbox>,
        id: u32,
        req: DeleteRecordsRequest,
        view: &ClusterView<'_>,
        groups: &mut BTreeMap<GroupId, Replica<R, S>>,
    ) {
        // The log-start batch is a format of cluster version 0.5; a leader that cannot tell whether it is in force
        // answers `NOT_LEADER`, which the client retries (ADR 0164).
        let too_early = view
            .version(groups, crate::version::KAFKA_SINCE)
            .refusal(ErrorCode::UNSUPPORTED_VERSION, ErrorCode::NOT_LEADER);
        let meta = view.admin.metadata.and_then(|g| groups.get(&g)).map(|r| r.metadata());
        let compact_only: Vec<bool> = req
            .resources
            .iter()
            .map(|res| {
                meta.and_then(|m| m.streams.get(&res.resource_id))
                    .is_some_and(|s| s.settings.cleanup == Some(Cleanup::Compact))
            })
            .collect();
        let mut response = DeleteRecordsResponse { resources: Vec::new() };
        let mut waiting = Vec::new();
        for (ri, res) in req.resources.iter().enumerate() {
            let mut partitions = Vec::new();
            for (pi, p) in res.partitions.iter().enumerate() {
                let mut out = DeleteRecordsPartitionResponse {
                    partition: p.partition,
                    error: ErrorCode::NONE,
                    low_watermark: 0,
                    leader_hint: None,
                };
                let group = view.stream_group_of(res.resource_id, p.partition);
                match group.and_then(|g| groups.get_mut(&g).map(|r| (g, r))) {
                    None => out.error = view.absent(res.resource_id, group),
                    Some((g, replica)) => {
                        let raft = replica.raft_ref();
                        if raft.role() != Role::Leader || raft.log().term_at(replica.applied()) != Some(raft.term()) {
                            out.error = ErrorCode::NOT_LEADER;
                            out.leader_hint = hint(raft);
                        } else if let Some(code) = too_early {
                            out.error = code;
                        } else if compact_only[ri] {
                            // Its records go by key, not by offset.
                            out.error = ErrorCode::INVALID_REQUEST;
                        } else {
                            let hw = raft.commit();
                            let offset = match p.offset {
                                delete_records::HIGH_WATERMARK => Some(hw),
                                o => u64::try_from(o).ok().filter(|o| *o <= hw),
                            };
                            match offset {
                                None => out.error = ErrorCode::OFFSET_OUT_OF_RANGE,
                                // Already further, as applied: nothing to write. A start only
                                // a batch not yet applied holds may fall back; a batch of its
                                // own, applied after that one, settles it.
                                Some(o) if o <= replica.applied_log_start() => {
                                    out.low_watermark = replica.applied_log_start()
                                }
                                Some(o) => {
                                    let before = replica.applied_log_start();
                                    let batch = lotse_record::log_start_batch(o).expect("one record");
                                    match replica.propose_internal(batch) {
                                        Ok(proposed) => {
                                            let stream = view
                                                .access
                                                .resources
                                                .get(&res.resource_id)
                                                .cloned()
                                                .unwrap_or_default();
                                            waiting.push(Waiting {
                                                resource: ri,
                                                partition: pi,
                                                group: g,
                                                last: proposed.last,
                                                term: proposed.term.expect("a new entry"),
                                                stream,
                                                before,
                                            });
                                        }
                                        Err(ProposeError::NotLeader(_)) => {
                                            out.error = ErrorCode::NOT_LEADER;
                                            out.leader_hint = hint(replica.raft_ref());
                                        }
                                        Err(_) => out.error = ErrorCode::INVALID_REQUEST,
                                    }
                                }
                            }
                        }
                    }
                }
                partitions.push(out);
            }
            response.resources.push(DeleteRecordsResourceResponse { resource_id: res.resource_id, partitions });
        }
        let pending = PendingDelete {
            outbox,
            correlation_id: id,
            deadline: view.now + Duration::from_millis(u64::from(req.timeout_ms)),
            response,
            waiting,
            actor: self.acting.clone(),
        };
        if let Some(p) = settle_delete(pending, (view.now, view.unix_ms), groups, &self.audit_sink) {
            self.deletes.push(p);
        }
    }

    /// Answers the `DeleteRecords` whose batches applied or timed out.
    pub(super) fn settle_deletes<R: Runtime, S: StateMachine>(
        &mut self,
        view: &ClusterView<'_>,
        groups: &BTreeMap<GroupId, Replica<R, S>>,
    ) {
        let deletes = std::mem::take(&mut self.deletes);
        let now = (view.now, view.unix_ms);
        self.deletes = deletes.into_iter().filter_map(|p| settle_delete(p, now, groups, &self.audit_sink)).collect();
    }
}

/// Decides what can be decided; answers and returns `None` once nothing is
/// left to wait for. A batch is done once this replica applied it: the low
/// watermark is then the applied start it raised, and the delete goes to the
/// audit log.
fn settle_delete<R: Runtime, S: StateMachine>(
    mut p: PendingDelete,
    (now, unix_ms): (Instant, u64),
    groups: &BTreeMap<GroupId, Replica<R, S>>,
    audit: &crate::audit::Sink,
) -> Option<PendingDelete> {
    let timed_out = now >= p.deadline;
    let (outbox, actor) = (&p.outbox, &p.actor);
    p.waiting.retain(|w| {
        let out = &mut p.response.resources[w.resource].partitions[w.partition];
        let Some(replica) = groups.get(&w.group) else {
            out.error = ErrorCode::UNKNOWN_RESOURCE;
            return false;
        };
        match outcome(replica.raft_ref(), w.last, w.term) {
            Some(ErrorCode::NONE) if replica.applied() >= w.last => {
                out.low_watermark = replica.applied_log_start();
                let mut e = crate::audit::node_event(crate::audit::Kind::Change, actor.clone(), unix_ms, &outbox.peer);
                e.action = "DeleteRecords".into();
                (e.resource, e.tenant) = w.stream.clone();
                e.before = serde_json::json!({ "partition": out.partition, "log_start": w.before }).to_string();
                e.after = serde_json::json!({ "partition": out.partition, "log_start": out.low_watermark }).to_string();
                audit.record(e);
            }
            Some(ErrorCode::NONE) | None if !timed_out => return true,
            Some(ErrorCode::NONE) | None => out.error = ErrorCode::REQUEST_TIMED_OUT,
            Some(code) => {
                out.error = code;
                out.leader_hint = hint(replica.raft_ref());
            }
        }
        false
    });
    if p.waiting.is_empty() {
        p.outbox.push(p.correlation_id, &Response::DeleteRecords(p.response));
        return None;
    }
    Some(p)
}
