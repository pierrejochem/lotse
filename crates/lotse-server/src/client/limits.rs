//! Rates and connection limits (ADR 0148): `AlterRate` and
//! `AlterConnectionLimit`, proposed on the metadata group's leader, and
//! `DescribeLimits`, answered by any node from its applied state.
//!
//! A cluster admin sets a tenant's own rates and every connection limit; a
//! tenant admin of the whole tenant also sets the rates of users and IdP
//! groups in it, and never changes one a cluster admin set. A tenant a
//! principal holds no role in is unknown to it (ADR 0039).

use std::collections::BTreeMap;
use std::sync::Arc;

use lotse_auth::roles::{Operation, Subject};
use lotse_proto::{
    AlterConnectionLimitRequest, AlterRateRequest, ConnectionLimitEntry, DescribeLimitsRequest, DescribeLimitsResponse,
    ErrorCode, RateEntry, Response, SubjectRef,
};
use lotse_rt::Runtime;

use super::admin::{AdminThen, admin_response};
use super::{Clients, ClusterView, Outbox};
use crate::access::Access;
use crate::auth::Principal;
use crate::metadata::{Change, MAX_CONNECTION_LIMITS, MAX_SUBJECT_RATES, MetadataState};
use crate::replica::{Replica, StateMachine};
use crate::wire::GroupId;

type Groups<R, S> = BTreeMap<GroupId, Replica<R, S>>;

fn subject(s: &SubjectRef) -> Subject {
    if s.group { Subject::Group(s.name.clone()) } else { Subject::User(s.name.clone()) }
}

fn subject_ref(s: &Subject) -> SubjectRef {
    match s {
        Subject::User(n) => SubjectRef { group: false, name: n.clone() },
        Subject::Group(n) => SubjectRef { group: true, name: n.clone() },
    }
}

fn needs_0_3(state: &MetadataState) -> Result<(), (ErrorCode, String)> {
    if state.writes(crate::version::THROTTLING_SINCE) {
        return Ok(());
    }
    let why = format!(
        "rates and connection limits need cluster version {}; raise it with `lotse upgrade finalize`",
        crate::version::display(crate::version::THROTTLING_SINCE)
    );
    Err((ErrorCode::UNSUPPORTED_VERSION, why))
}

/// The record an `AlterRate` from `who` calls for, or why it is refused,
/// judged against the applied state.
pub(crate) fn alter_rate_change(
    access: &Access,
    state: &MetadataState,
    who: &Principal,
    req: &AlterRateRequest,
) -> Result<Change, (ErrorCode, String)> {
    needs_0_3(state)?;
    // Tag 0 (ADR 0158): only the directions named change, the other is kept
    // when the change applies. A new format, written from cluster version
    // 0.5; a node sends it only then.
    if let Some(d) = req.directions {
        if !(1..=3).contains(&d) {
            let why = format!("directions are 1 (in), 2 (out) or 3 (both), not {d}");
            return Err((ErrorCode::INVALID_REQUEST, why));
        }
        if (d & 1 == 0 && req.in_bps.is_some()) || (d & 2 == 0 && req.out_bps.is_some()) {
            let why = "a rate only for each direction named".to_string();
            return Err((ErrorCode::INVALID_REQUEST, why));
        }
        if !state.writes(crate::version::KAFKA_SINCE) {
            let why = format!(
                "changing one direction of a rate needs cluster version {}; raise it with `lotse upgrade finalize`",
                crate::version::display(crate::version::KAFKA_SINCE)
            );
            return Err((ErrorCode::UNSUPPORTED_VERSION, why));
        }
    }
    if !access.tenants.contains_key(&req.tenant) || !access.knows_tenant(who, &req.tenant) {
        return Err((ErrorCode::UNKNOWN_RESOURCE, format!("there is no tenant {:?}", req.tenant)));
    }
    if req.in_bps == Some(0) || req.out_bps == Some(0) {
        let why = "a rate is at least 1 byte per second; leave a direction out for no limit".to_string();
        return Err((ErrorCode::INVALID_REQUEST, why));
    }
    let admin = access.cluster_admin(who);
    if req.subject.is_none() && !admin {
        return Err((ErrorCode::UNAUTHORIZED, format!("{who} may not set a tenant's own rate; a cluster admin does")));
    }
    // A rate covers the principal's traffic in the whole tenant: only an
    // admin of the whole tenant sets one.
    if !admin && !access.role_allows(who, Operation::Admin, &req.tenant, "") {
        let why = format!("{who} may not set rates in tenant {:?}; an admin of the whole tenant does", req.tenant);
        return Err((ErrorCode::UNAUTHORIZED, why));
    }
    let key = (req.tenant.clone(), req.subject.as_ref().map(subject));
    let existing = state.rates.get(&key);
    if existing.is_some_and(|r| r.by_cluster_admin) && !admin {
        let why = "a cluster admin set this rate; only a cluster admin changes it".to_string();
        return Err((ErrorCode::UNAUTHORIZED, why));
    }
    let (in_bps, out_bps) = match req.directions {
        Some(d) => crate::metadata::merged_rate(existing, d, req.in_bps, req.out_bps),
        None => (req.in_bps, req.out_bps),
    };
    let sets = in_bps.is_some() || out_bps.is_some();
    if sets && existing.is_none() && key.1.is_some() {
        let held = state.rates.keys().filter(|(t, s)| *t == req.tenant && s.is_some()).count();
        if held >= MAX_SUBJECT_RATES {
            let why = format!("a tenant holds at most {MAX_SUBJECT_RATES} rates of users and groups");
            return Err((ErrorCode::INVALID_REQUEST, why));
        }
    }
    Ok(match req.directions {
        Some(directions) => Change::AlterRate {
            tenant: key.0,
            subject: key.1,
            directions,
            in_bps: req.in_bps,
            out_bps: req.out_bps,
            by_cluster_admin: admin,
        },
        None => Change::SetRate {
            tenant: key.0,
            subject: key.1,
            in_bps: req.in_bps,
            out_bps: req.out_bps,
            by_cluster_admin: admin,
        },
    })
}

/// Whether the rate a change of the `directions` named (ADR 0158) asked for
/// holds once it applied: the named directions are as asked. A change that
/// came between the leader's check and this one can leave it without effect
/// (the tenant deleted, a cluster admin's rate, the tenant's cap), and it is
/// then refused, not answered success.
pub(crate) fn rate_held(
    state: &MetadataState,
    tenant: &str,
    subject: &Option<Subject>,
    directions: u8,
    in_bps: Option<u64>,
    out_bps: Option<u64>,
) -> bool {
    let held = state.rates.get(&(tenant.to_string(), subject.clone()));
    let (now_in, now_out) = (held.and_then(|r| r.in_bps), held.and_then(|r| r.out_bps));
    (directions & 1 == 0 || now_in == in_bps) && (directions & 2 == 0 || now_out == out_bps)
}

/// The record an `AlterConnectionLimit` from `who` calls for, or why it is
/// refused.
pub(crate) fn alter_connection_limit_change(
    access: &Access,
    state: &MetadataState,
    who: &Principal,
    req: &AlterConnectionLimitRequest,
) -> Result<Change, (ErrorCode, String)> {
    needs_0_3(state)?;
    if !access.cluster_admin(who) {
        return Err((ErrorCode::UNAUTHORIZED, format!("{who} may not set connection limits; a cluster admin does")));
    }
    if req.max == Some(0) {
        let why = "a limit is at least one connection; leave it out to remove one".to_string();
        return Err((ErrorCode::INVALID_REQUEST, why));
    }
    let key = req.subject.as_ref().map(subject);
    if req.max.is_some()
        && !state.connection_limits.contains_key(&key)
        && state.connection_limits.len() >= MAX_CONNECTION_LIMITS
    {
        let why = format!("the cluster holds at most {MAX_CONNECTION_LIMITS} connection limits");
        return Err((ErrorCode::INVALID_REQUEST, why));
    }
    Ok(Change::SetConnectionLimit { subject: key, max: req.max })
}

/// Whether `who` may see every rate of `tenant`, those naming other users and groups too: a cluster admin or
/// viewer, or an admin of the whole tenant, by role (ADR 0148). Kafka's `DescribeClientQuotas` asks the same
/// (ADR 0158).
pub(crate) fn lists_rates(access: &Access, who: &Principal, tenant: &str) -> bool {
    access.sees_cluster(who) || access.role_allows(who, Operation::Admin, tenant, "")
}

/// The answer to a `DescribeLimits` from `who`: the rates of the tenants it
/// may see, and the connection limits, all of them for a cluster admin or
/// viewer, else the default and those of its own name and groups. A rate
/// of another user or group names them, so only those who may list
/// principals see it: cluster admins and viewers, and of a tenant's rates
/// the admins of the whole tenant.
pub(crate) fn describe_limits_answer(
    access: &Access,
    state: &MetadataState,
    who: &Principal,
    req: &DescribeLimitsRequest,
) -> DescribeLimitsResponse {
    let whole = access.sees_cluster(who);
    let visible = |t: &str| whole || access.knows_tenant(who, t);
    if let Some(t) = &req.tenant
        && (!access.tenants.contains_key(t) || !visible(t))
    {
        return DescribeLimitsResponse { error: ErrorCode::UNKNOWN_RESOURCE, ..DescribeLimitsResponse::default() };
    }
    let mine = |s: &Option<Subject>| match (s, who) {
        (None, _) => true,
        (Some(Subject::User(n)), Principal::User { name, .. }) => n == name,
        (Some(Subject::Group(g)), Principal::User { groups, .. }) => groups.contains(g),
        _ => false,
    };
    let lists = |t: &str| lists_rates(access, who, t);
    let rates = state
        .rates
        .iter()
        .filter(|((t, _), _)| visible(t) && req.tenant.as_ref().is_none_or(|x| x == t))
        .filter(|((t, s), _)| lists(t) || mine(s))
        .map(|((t, s), r)| RateEntry {
            tenant: t.clone(),
            subject: s.as_ref().map(subject_ref),
            in_bps: r.in_bps,
            out_bps: r.out_bps,
            set_by_cluster_admin: r.by_cluster_admin,
        })
        .collect();
    let connection_limits = state
        .connection_limits
        .iter()
        .filter(|(s, _)| whole || mine(s))
        .map(|(s, max)| ConnectionLimitEntry { subject: s.as_ref().map(subject_ref), max: *max })
        .collect();
    DescribeLimitsResponse { error: ErrorCode::NONE, leader_hint: None, rates, connection_limits }
}

impl Clients {
    /// `AlterRate`: proposed on the metadata leader, answered once applied.
    pub(super) fn alter_rate<R: Runtime, S: StateMachine>(
        &mut self,
        outbox: Arc<Outbox>,
        id: u32,
        req: AlterRateRequest,
        who: &Principal,
        view: &ClusterView<'_>,
        groups: &mut Groups<R, S>,
    ) {
        let replica = match Self::metadata_leader(view, groups) {
            Ok(r) => r,
            Err((code, h)) => return outbox.push(id, &admin_response(code, None, h)),
        };
        match alter_rate_change(view.access, replica.metadata(), who, &req) {
            Ok(change) => {
                let then = match &change {
                    Change::AlterRate { tenant, subject, directions, in_bps, out_bps, .. } => AdminThen::RateAltered {
                        tenant: tenant.clone(),
                        subject: subject.clone(),
                        directions: *directions,
                        in_bps: *in_bps,
                        out_bps: *out_bps,
                    },
                    _ => AdminThen::Changed,
                };
                self.propose_admin(replica, view.now, &change, (outbox, id), then)
            }
            Err((code, why)) => outbox.push(id, &admin_response(code, Some(&why), None)),
        }
    }

    /// `AlterConnectionLimit`: proposed on the metadata leader, answered
    /// once applied.
    pub(super) fn alter_connection_limit<R: Runtime, S: StateMachine>(
        &mut self,
        outbox: Arc<Outbox>,
        id: u32,
        req: AlterConnectionLimitRequest,
        who: &Principal,
        view: &ClusterView<'_>,
        groups: &mut Groups<R, S>,
    ) {
        let replica = match Self::metadata_leader(view, groups) {
            Ok(r) => r,
            Err((code, h)) => return outbox.push(id, &admin_response(code, None, h)),
        };
        match alter_connection_limit_change(view.access, replica.metadata(), who, &req) {
            Ok(change) => self.propose_admin(replica, view.now, &change, (outbox, id), AdminThen::Changed),
            Err((code, why)) => outbox.push(id, &admin_response(code, Some(&why), None)),
        }
    }

    /// `DescribeLimits`: any node answers from its applied metadata state,
    /// a follower only once it has applied what the reader saw (ADR 0141).
    #[allow(clippy::too_many_arguments)]
    pub(super) fn describe_limits<R: Runtime, S: StateMachine>(
        &mut self,
        outbox: &Outbox,
        id: u32,
        req: DescribeLimitsRequest,
        at_least: Option<u64>,
        who: &Principal,
        view: &ClusterView<'_>,
        groups: &mut Groups<R, S>,
    ) {
        let replica = match Self::metadata_read(view, groups, at_least) {
            Ok(r) => r,
            Err((error, leader_hint)) => {
                let resp = DescribeLimitsResponse { error, leader_hint, ..DescribeLimitsResponse::default() };
                return outbox.push(id, &Response::DescribeLimits(resp));
            }
        };
        let resp = describe_limits_answer(view.access, replica.metadata(), who, &req);
        outbox.push(id, &Response::DescribeLimits(resp));
    }
}

#[cfg(test)]
mod tests;
