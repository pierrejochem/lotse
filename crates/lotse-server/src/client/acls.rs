//! Kafka ACLs (ADR 0156): `CreateAcls`, `DescribeAcls` and `DeleteAcls`,
//! served by the metadata group's leader, which proposes each write as one
//! record and answers once it applied.
//!
//! Who may send them `access.rs` decides before anything here runs: an
//! admin of the whole tenant or a cluster admin, by role, never by an ACL.
//! The entries are a format of cluster version 0.5; while 0.4 is in force a
//! write is refused with `UNSUPPORTED_VERSION` and nothing is proposed.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use lotse_auth::acl::{self, Acl, AclOperation, PatternType, Permission, ResourceType};
use lotse_proto::{
    AclBinding, CreateAclsRequest, DeleteAclsRequest, DeleteAclsResponse, DescribeAclsRequest, DescribeAclsResponse,
    ErrorCode, LeaderHint, Response, acl_code,
};
use lotse_rt::Runtime;

use super::admin::{AdminThen, admin_response};
use super::{Clients, ClusterView, Outbox};
use crate::access::Access;
use crate::metadata::{self, Change, MAX_ACLS_PER_TENANT, MetadataState};
use crate::replica::{Replica, StateMachine};
use crate::version::KAFKA_SINCE;
use crate::wire::GroupId;

#[cfg(test)]
mod tests;

type Groups<R, S> = BTreeMap<GroupId, Replica<R, S>>;

type Refusal = (ErrorCode, String);

pub(crate) fn too_early() -> Refusal {
    let why = format!(
        "Kafka ACLs need cluster version {}; raise it with `lotse upgrade finalize`",
        crate::version::display(KAFKA_SINCE)
    );
    (ErrorCode::UNSUPPORTED_VERSION, why)
}

fn invalid(why: String) -> Refusal {
    (ErrorCode::INVALID_REQUEST, why)
}

/// An entry as the protocol carries it.
pub(crate) fn binding(a: &Acl) -> AclBinding {
    AclBinding {
        resource_type: a.resource_type.code(),
        resource_name: a.resource_name.clone(),
        pattern: a.pattern.code(),
        principal: a.principal.clone(),
        host: a.host.clone(),
        operation: a.operation.code(),
        permission: a.permission.code(),
    }
}

/// The entry a request names, if every field is one an entry may hold
/// ([`Acl::is_valid`]): no filter value such as `ANY`, no principal other
/// than `User:` or `Group:` with a name, no `Group:*`, and no `*` in a
/// literal name but the name `*` itself, which would read as a pattern and
/// cover only the name spelled with it.
pub(crate) fn entry(b: &AclBinding) -> Result<Acl, String> {
    let bad = |what: &str, code: u8| format!("an ACL cannot hold {what} {code}");
    let a = Acl {
        resource_type: ResourceType::from_code(b.resource_type).ok_or_else(|| bad("resource type", b.resource_type))?,
        resource_name: b.resource_name.clone(),
        pattern: PatternType::from_code(b.pattern).ok_or_else(|| bad("pattern type", b.pattern))?,
        principal: b.principal.clone(),
        host: b.host.clone(),
        operation: AclOperation::from_code(b.operation).ok_or_else(|| bad("operation", b.operation))?,
        permission: Permission::from_code(b.permission).ok_or_else(|| bad("permission", b.permission))?,
    };
    if a.pattern == PatternType::Literal && a.resource_name != "*" && a.resource_name.contains('*') {
        return Err(format!(
            "a literal name holds no wildcard but the name \"*\" itself: {:?}; for every name starting with a \
             prefix, give the prefix with pattern type Prefixed",
            a.resource_name
        ));
    }
    if !a.is_valid() {
        return Err(format!(
            "not a valid ACL: {a:?}; a principal is User:<name>, User:* or Group:<name>, a name is 1 to 4,096 bytes \
             and the cluster's is {:?}",
            acl::CLUSTER_NAME
        ));
    }
    Ok(a)
}

/// The filter a request names: `ANY` or an absent string for any value,
/// `MATCH` as Kafka's pattern filter of that name.
pub(crate) fn filter(f: &lotse_proto::AclFilter) -> Result<acl::AclFilter, String> {
    let (pattern, matching) = match f.pattern {
        acl_code::MATCH => (None, true),
        p => (any_or(p, "pattern type", PatternType::from_code)?, false),
    };
    Ok(acl::AclFilter {
        resource_type: any_or(f.resource_type, "resource type", ResourceType::from_code)?,
        resource_name: f.resource_name.clone(),
        pattern,
        matching,
        principal: f.principal.clone(),
        host: f.host.clone(),
        operation: any_or(f.operation, "operation", AclOperation::from_code)?,
        permission: any_or(f.permission, "permission", Permission::from_code)?,
    })
}

/// `None` for [`acl_code::ANY`], else the value of the code.
fn any_or<T>(code: u8, what: &str, of: fn(u8) -> Option<T>) -> Result<Option<T>, String> {
    if code == acl_code::ANY { Ok(None) } else { of(code).map(Some).ok_or(format!("no such {what} {code}")) }
}

/// Refuses a request about a tenant that does not exist.
fn known(access: &Access, tenant: &str) -> Result<(), Refusal> {
    if access.tenants.contains_key(tenant) {
        Ok(())
    } else {
        Err((ErrorCode::UNKNOWN_RESOURCE, format!("there is no tenant {tenant:?}")))
    }
}

/// The record a `CreateAcls` calls for, or why it is refused, judged
/// against the applied state.
pub(crate) fn create_change(
    access: &Access,
    state: &MetadataState,
    req: &CreateAclsRequest,
) -> Result<Change, Refusal> {
    if !state.writes(KAFKA_SINCE) {
        return Err(too_early());
    }
    known(access, &req.tenant)?;
    if req.acls.is_empty() {
        return Err(invalid("no ACL to create".into()));
    }
    let acls: BTreeSet<Acl> = req.acls.iter().map(entry).collect::<Result<_, _>>().map_err(invalid)?;
    let held = &state.acls_of(&req.tenant).acls;
    if held.union(&acls).count() > MAX_ACLS_PER_TENANT {
        return Err(invalid(format!("a tenant holds at most {MAX_ACLS_PER_TENANT} ACLs; delete some first")));
    }
    Ok(Change::AddAcls { tenant: req.tenant.clone(), acls: acls.into_iter().collect() })
}

/// What a `DeleteAcls` removes: per filter the entries it matches now, and
/// the record that removes them all, `None` when no filter matches any.
pub(crate) fn delete_change(
    access: &Access,
    state: &MetadataState,
    req: &DeleteAclsRequest,
) -> Result<(Option<Change>, Vec<Vec<AclBinding>>), Refusal> {
    if !state.writes(KAFKA_SINCE) {
        return Err(too_early());
    }
    known(access, &req.tenant)?;
    let filters: Vec<acl::AclFilter> = req.filters.iter().map(filter).collect::<Result<_, _>>().map_err(invalid)?;
    let held = &state.acls_of(&req.tenant).acls;
    let matched: Vec<Vec<&Acl>> = filters.iter().map(|f| held.iter().filter(|a| f.matches(a)).collect()).collect();
    let gone: BTreeSet<&Acl> = matched.iter().flatten().copied().collect();
    let results = matched.iter().map(|m| m.iter().map(|a| binding(a)).collect()).collect();
    let change = (!gone.is_empty())
        .then(|| Change::RemoveAcls { tenant: req.tenant.clone(), acls: gone.into_iter().cloned().collect() });
    Ok((change, results))
}

/// The entries of `tenant` a `DescribeAcls` asks for, in a fixed order.
pub(crate) fn describe(
    access: &Access,
    state: &MetadataState,
    req: &DescribeAclsRequest,
) -> Result<Vec<AclBinding>, Refusal> {
    known(access, &req.tenant)?;
    let f = filter(&req.filter).map_err(invalid)?;
    Ok(state.acls_of(&req.tenant).acls.iter().filter(|a| f.matches(a)).map(binding).collect())
}

/// Why a create the metadata group applied added nothing: what was checked
/// when it was proposed no longer held when it applied.
pub(super) fn not_kept(tenant: &str) -> String {
    format!(
        "nothing was added: tenant {tenant:?} was deleted, or other ACLs took it to {MAX_ACLS_PER_TENANT} first;          look at its ACLs before sending it again"
    )
}

/// A `DeleteAcls` answer; the entries go only with success.
pub(super) fn deleted(
    error: ErrorCode,
    why: Option<&str>,
    leader_hint: Option<LeaderHint>,
    results: &[Vec<AclBinding>],
) -> Response {
    let results = if error == ErrorCode::NONE { results.to_vec() } else { Vec::new() };
    Response::DeleteAcls(DeleteAclsResponse { error, error_msg: why.map(str::to_string), leader_hint, results })
}

impl Clients {
    /// Refuses a record the metadata group would not take: longer than its
    /// batch limit once attributed (ADR 0149, ADR 0150).
    fn fits<R: Runtime, S: StateMachine>(&self, replica: &Replica<R, S>, change: &Change) -> Result<(), Refusal> {
        let attributed = crate::audit::changes::attribute(replica.metadata(), &self.acting, change.clone());
        if metadata::record(&attributed).len() > replica.batch_limit() {
            return Err(invalid("too many ACLs, or too long, for one request; send fewer at a time".into()));
        }
        Ok(())
    }

    /// `CreateAcls`: proposed on the metadata leader, answered once applied.
    pub(super) fn create_acls<R: Runtime, S: StateMachine>(
        &mut self,
        outbox: Arc<Outbox>,
        id: u32,
        req: CreateAclsRequest,
        view: &ClusterView<'_>,
        groups: &mut Groups<R, S>,
    ) {
        let replica = match Self::metadata_leader(view, groups) {
            Ok(r) => r,
            Err((code, h)) => return outbox.push(id, &admin_response(code, None, h)),
        };
        let change =
            create_change(view.access, replica.metadata(), &req).and_then(|c| self.fits(replica, &c).map(|()| c));
        match change {
            Ok(change) => {
                let Change::AddAcls { tenant, acls } = &change else { unreachable!("a create adds ACLs") };
                let then = AdminThen::AclsAdded { tenant: tenant.clone(), acls: acls.clone() };
                self.propose_admin(replica, view.now, &change, (outbox, id), then)
            }
            Err((code, why)) => outbox.push(id, &admin_response(code, Some(&why), None)),
        }
    }

    /// `DescribeAcls`: from the metadata leader, or a follower in the
    /// client's zone that applied what the client saw (ADR 0141).
    pub(super) fn describe_acls<R: Runtime, S: StateMachine>(
        &mut self,
        outbox: &Outbox,
        id: u32,
        req: DescribeAclsRequest,
        at_least: Option<u64>,
        view: &ClusterView<'_>,
        groups: &mut Groups<R, S>,
    ) {
        let resp = match Self::metadata_read(view, groups, at_least) {
            Err((error, leader_hint)) => DescribeAclsResponse { error, leader_hint, ..DescribeAclsResponse::default() },
            Ok(replica) => match describe(view.access, replica.metadata(), &req) {
                Ok(acls) => DescribeAclsResponse { error: ErrorCode::NONE, error_msg: None, leader_hint: None, acls },
                Err((error, why)) => {
                    DescribeAclsResponse { error, error_msg: Some(why), ..DescribeAclsResponse::default() }
                }
            },
        };
        outbox.push(id, &Response::DescribeAcls(resp));
    }

    /// `DeleteAcls`: what the filters match on the metadata leader, removed
    /// by one record and answered once applied; answered at once when they
    /// match nothing.
    pub(super) fn delete_acls<R: Runtime, S: StateMachine>(
        &mut self,
        outbox: Arc<Outbox>,
        id: u32,
        req: DeleteAclsRequest,
        view: &ClusterView<'_>,
        groups: &mut Groups<R, S>,
    ) {
        let replica = match Self::metadata_leader(view, groups) {
            Ok(r) => r,
            Err((code, h)) => return outbox.push(id, &deleted(code, None, h, &[])),
        };
        let planned = delete_change(view.access, replica.metadata(), &req)
            .and_then(|(c, r)| c.as_ref().map_or(Ok(()), |c| self.fits(replica, c)).map(|()| (c, r)));
        match planned {
            Ok((Some(change), results)) => {
                self.propose_admin(replica, view.now, &change, (outbox, id), AdminThen::AclsDeleted { results })
            }
            Ok((None, results)) => outbox.push(id, &deleted(ErrorCode::NONE, None, None, &results)),
            Err((code, why)) => outbox.push(id, &deleted(code, Some(&why), None, &[])),
        }
    }
}
