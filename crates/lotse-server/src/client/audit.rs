//! The audit group's leader (ADR 0149): it alone chains events, from its
//! own copy of the chain, and answers `AppendAudit` once they apply.

use std::sync::Arc;

use lotse_auth::roles::Operation;
use lotse_proto::{
    AppendAuditRequest, AuditRecord, DescribeAuditRequest, DescribeAuditResponse, ErrorCode, LeaderHint, Response,
};
use lotse_raft::Role;
use lotse_rt::{Instant, Runtime};

use super::admin::admin_response;
use super::{ClusterView, Outbox, hint, outcome, write_applied};
use crate::audit::{AuditState, Chained, Kind, chain, decode_event};
use crate::auth::Principal;
use crate::replica::{Replica, StateMachine};
use crate::version::AUDIT_SINCE;
use crate::wire::GroupId;

type Groups<R, S> = std::collections::BTreeMap<GroupId, Replica<R, S>>;

/// How long an `AppendAudit` waits for its batch to apply.
const WRITE_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(5);

/// What the audit leader keeps between requests.
#[derive(Default)]
pub(crate) struct AuditLeader {
    /// Its copy of the chain, moved on past what it proposed, and the term
    /// it was taken in; taken again in a new term, once everything before
    /// is applied, so the chain never forks.
    copy: Option<(u64, AuditState)>,
    /// Batches proposed and not yet answered.
    writes: Vec<AuditWrite>,
    /// Nodes warned about in this term, for numbers from an earlier start.
    warned: std::collections::BTreeSet<lotse_raft::NodeId>,
}

struct AuditWrite {
    reply: (Arc<Outbox>, u32),
    deadline: Instant,
    last: u64,
    term: u64,
}

fn answer(code: ErrorCode, why: Option<&str>, h: Option<LeaderHint>) -> Response {
    admin_response(code, why, h)
}

impl super::Clients {
    /// `AppendAudit`: a node's events, each naming that node, or the
    /// metadata leader's copied changes; chained and appended here if this
    /// node leads the audit group.
    pub(super) fn append_audit<R: Runtime, S: StateMachine>(
        &mut self,
        outbox: Arc<Outbox>,
        id: u32,
        req: AppendAuditRequest,
        principal: &Principal,
        view: &ClusterView<'_>,
        groups: &mut Groups<R, S>,
    ) {
        // A node writes only its own events. On plain TCP nodes prove no
        // identity and reach each other as anonymous, who may do anything
        // on such a cluster anyway.
        let sender = match principal {
            Principal::Node(n) => Some(*n),
            Principal::Anonymous if !view.node.verifies_peers => None,
            _ => {
                return outbox.push(
                    id,
                    &answer(ErrorCode::UNAUTHORIZED, Some("only broker nodes write to the audit log"), None),
                );
            }
        };
        let mut events = Vec::with_capacity(req.events.len());
        for bytes in &req.events {
            match decode_event(bytes) {
                Ok(e) if sender.is_none_or(|s| e.node == s) => events.push(e),
                Ok(e) => {
                    let sender = sender.unwrap_or_default();
                    let why = format!("node {sender} writes audit events only for itself, not for node {}", e.node);
                    return outbox.push(id, &answer(ErrorCode::UNAUTHORIZED, Some(&why), None));
                }
                Err(why) => return outbox.push(id, &answer(ErrorCode::INVALID_REQUEST, Some(&why), None)),
            }
        }
        let Some(replica) = view.admin.audit.and_then(|g| groups.get_mut(&g)) else {
            return outbox.push(id, &answer(ErrorCode::NOT_LEADER, Some("this node has no audit group"), None));
        };
        let raft = replica.raft_ref();
        if raft.role() != Role::Leader {
            self.audit.copy = None;
            return outbox.push(id, &answer(ErrorCode::NOT_LEADER, None, hint(raft)));
        }
        let term = raft.term();
        if self.audit.copy.as_ref().is_none_or(|(t, _)| *t != term) {
            // A new term: the chain goes on from what is applied, and only
            // once everything the log holds is.
            let caught_up =
                raft.log().term_at(replica.applied()) == Some(term) && replica.applied() == raft.last_index();
            if !caught_up {
                return outbox.push(id, &answer(ErrorCode::NOT_LEADER, Some("the audit leader is catching up"), None));
            }
            self.audit.copy = Some((term, replica.audit().cloned().unwrap_or_default()));
            self.audit.warned.clear();
        }
        let (_, copy) = self.audit.copy.as_mut().expect("taken above");
        if let Some(e) = events.iter().find(|e| copy.numbered_from_an_earlier_start(e)) {
            // Each node once per term: enough to be seen, not a flood.
            if self.audit.warned.insert(e.node) {
                tracing::warn!(
                    target: "lotse::audit",
                    node = e.node,
                    "node {} numbers its audit events from an earlier start than the audit log holds: its clock went back, and its events are dropped as had until the clock catches up",
                    e.node
                );
            }
        }
        let before = copy.clone();
        let batches = chain(copy, events, replica.batch_limit());
        if batches.is_empty() {
            // Everything was in already: a retry after a lost answer.
            return outbox.push(id, &answer(ErrorCode::NONE, None, None));
        }
        // The answer waits for the last batch: the log holds them in order.
        let mut proposed = None;
        for batch in batches {
            match replica.propose_internal(batch) {
                Ok(crate::replica::Proposed { last, term: Some(term), .. }) => proposed = Some((last, term)),
                _ => {
                    // Those proposed may still commit; the retry finds them
                    // in and drops them, and this chain starts afresh.
                    *copy = before;
                    self.audit.copy = None;
                    return outbox.push(id, &answer(ErrorCode::NOT_LEADER, None, hint(replica.raft_ref())));
                }
            }
        }
        let (last, term) = proposed.expect("at least one batch");
        self.audit.writes.push(AuditWrite { reply: (outbox, id), deadline: view.now + WRITE_TIMEOUT, last, term });
    }

    /// Answers `AppendAudit` batches that are decided and applied.
    pub(super) fn settle_audit<R: Runtime, S: StateMachine>(&mut self, view: &ClusterView<'_>, groups: &Groups<R, S>) {
        let Some((group, replica)) = view.admin.audit.and_then(|g| groups.get(&g).map(|r| (g, r))) else {
            return;
        };
        let raft = replica.raft_ref();
        if raft.role() != Role::Leader {
            self.audit.copy = None;
        }
        let writes = std::mem::take(&mut self.audit.writes);
        for w in writes {
            let (outbox, id) = &w.reply;
            match outcome(raft, w.last, w.term) {
                Some(ErrorCode::NONE) if replica.applied() < w.last => self.audit.writes.push(w),
                Some(ErrorCode::NONE) => {
                    outbox.push_applied(
                        *id,
                        &answer(ErrorCode::NONE, None, None),
                        &write_applied(group, replica, Some(w.last)),
                    );
                }
                Some(code) => {
                    // Lost with a leader change: the next leader chains anew.
                    self.audit.copy = None;
                    let h = if code == ErrorCode::NOT_LEADER { hint(raft) } else { None };
                    outbox.push(*id, &answer(code, None, h));
                }
                None if view.now >= w.deadline => outbox.push(*id, &answer(ErrorCode::REQUEST_TIMED_OUT, None, None)),
                None => self.audit.writes.push(w),
            }
        }
    }
}

/// Records `DescribeAudit` answers with at most.
pub(crate) const MAX_RECORDS: usize = 1_000;
/// Bytes of the audit log one `DescribeAudit` reads at most.
const MAX_BYTES: usize = 1 << 20;

/// `DescribeAudit`, on the audit group's leader: the events from `from` on
/// that match the filters and that `principal` may see.
pub(super) async fn describe_audit<R: Runtime, S: StateMachine>(
    outbox: &Outbox,
    id: u32,
    req: &DescribeAuditRequest,
    principal: &Principal,
    view: &ClusterView<'_>,
    groups: &mut Groups<R, S>,
) -> Result<(), crate::replica::Error> {
    let refuse = |code: ErrorCode, h: Option<LeaderHint>| {
        Response::DescribeAudit(DescribeAuditResponse { error: code, leader_hint: h, records: Vec::new(), next: 0 })
    };
    // A node that cannot tell whether the audit log's version is in force sends the reader on (ADR 0164).
    if let Some(code) = view.version(groups, AUDIT_SINCE).refusal(ErrorCode::UNSUPPORTED_VERSION, ErrorCode::NOT_LEADER)
    {
        outbox.push(id, &refuse(code, None));
        return Ok(());
    }
    // Who sees what: everything, or the events of the tenants they
    // administer whole.
    let all = view.access.audits_cluster(principal);
    let sees =
        |tenant: &str| all || (!tenant.is_empty() && view.access.role_allows(principal, Operation::Audit, tenant, ""));
    if !all && !view.access.tenants.keys().any(|t| sees(t)) {
        outbox.push(
            id,
            &Response::Refused {
                code: ErrorCode::UNAUTHORIZED,
                message: format!("{principal} may read no audit events: that needs cluster-admin, cluster-auditor or the admin of a whole tenant"),
            },
        );
        return Ok(());
    }
    let Some(replica) = view.admin.audit.and_then(|g| groups.get(&g)) else {
        outbox.push(id, &refuse(ErrorCode::NOT_LEADER, None));
        return Ok(());
    };
    if replica.raft_ref().role() != Role::Leader {
        outbox.push(id, &refuse(ErrorCode::NOT_LEADER, hint(replica.raft_ref())));
        return Ok(());
    }
    let kind = match req.kind.as_deref().map(|k| (k, Kind::from_name(k))) {
        Some((k, None)) => {
            let why = format!("there is no audit event kind {k:?}");
            outbox.push(id, &Response::Refused { code: ErrorCode::INVALID_REQUEST, message: why });
            return Ok(());
        }
        Some((_, k)) => k,
        None => None,
    };
    let limit = match req.limit as usize {
        0 => MAX_RECORDS,
        n => n.min(MAX_RECORDS),
    };
    let log = replica.log();
    // Indexes are offsets + 1: the record at offset `applied` is the first
    // one not applied, and may not even be committed.
    let end = replica.applied();
    let mut at = req.from.unwrap_or(0).max(log.start_offset());
    let mut records = Vec::new();
    let mut budget = MAX_BYTES;
    'read: while at < end && records.len() < limit && budget > 0 {
        let read = log.read(at, budget).await?;
        if read.is_empty() {
            break;
        }
        budget = budget.saturating_sub(read.len());
        for batch in crate::replica::batches(read)? {
            if batch.base_offset() >= end {
                break 'read;
            }
            if batch.attributes().control {
                at = batch.next_offset();
                continue;
            }
            for r in batch.records()? {
                if r.offset < at {
                    continue;
                }
                if records.len() >= limit {
                    break 'read;
                }
                at = r.offset + 1;
                let Some(value) = r.value else { continue };
                let c = Chained::decode(&value).map_err(crate::replica::Error::Corrupt)?;
                let e = &c.event;
                let matches = sees(&e.tenant)
                    && req.tenant.as_ref().is_none_or(|t| *t == e.tenant)
                    && req.principal.as_ref().is_none_or(|p| *p == e.actor.principal)
                    && kind.is_none_or(|k| k == e.kind)
                    && req.since_ms.is_none_or(|t| e.time_ms >= t)
                    && req.until_ms.is_none_or(|t| e.time_ms < t);
                if matches {
                    records.push(record(r.offset, &c));
                }
            }
            at = at.max(batch.next_offset());
        }
    }
    let resp = DescribeAuditResponse { error: ErrorCode::NONE, leader_hint: None, records, next: at };
    outbox.push(id, &Response::DescribeAudit(resp));
    Ok(())
}

fn record(offset: u64, c: &Chained) -> AuditRecord {
    let e = &c.event;
    AuditRecord {
        offset,
        time_ms: e.time_ms,
        node: e.node,
        kind: e.kind.name().into(),
        principal: e.actor.principal.clone(),
        mechanism: e.actor.mechanism.clone(),
        group: e.actor.group.clone(),
        tenant: e.tenant.clone(),
        action: e.action.clone(),
        resource: e.resource.clone(),
        before: e.before.clone(),
        after: e.after.clone(),
        outcome: e.outcome.map(|c| c.0),
        peer: e.peer.clone(),
        count: e.count,
        meta_index: e.meta_index,
        prev_hash: bytes::Bytes::copy_from_slice(&c.prev_hash),
        hash: bytes::Bytes::copy_from_slice(&c.hash()),
    }
}
