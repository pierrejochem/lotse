//! Kafka group configs, natively: `AlterGroupConfigs` (key 83) and
//! `DescribeGroupConfigs` (key 84), served by the metadata group, which
//! keeps each tenant's group configs (`MetadataState::group_config`).
//!
//! Who may send them `access.rs` decides before anything here runs, as for a
//! topic's configs (ADR 0156): an alter needs the tenant admin role on the
//! group's name or an ACL `AlterConfigs` on the group, a describe any role
//! that sees each group named or an ACL `DescribeConfigs` on it. Group ids
//! are not turned into the coordinator's keys here (`ids::scope`): the
//! configs are kept by tenant and group, and go with the tenant
//! (`DeleteTenant`), so a tenant created again starts without them.
//!
//! Two keys ask for more (ADR 0166, stricter than Kafka): only an admin of
//! the whole tenant or of the cluster, by role, names a share group's
//! dead-letter topic, [`DLQ_TOPIC_NAME`], or switches on the copy of key and
//! value into it, [`DLQ_COPY_RECORD_ENABLE`]. Both depend on what the group
//! holds, since whoever may alter its configs may still take either away or
//! repeat it, so `alter_change` judges them here, on the metadata leader's
//! applied state, for every way the change comes in. Another node only
//! refuses early what its own state does not allow.
//!
//! An alter is one record, proposed on the metadata leader and answered
//! once applied; with `validate_only` it is checked the same way and
//! nothing is proposed. The configs are a format of cluster version 0.5:
//! below it an alter is refused with `UNSUPPORTED_VERSION`, validating
//! too, and nothing is written. A describe reads either way.

use std::collections::BTreeMap;
use std::sync::Arc;

use lotse_proto::{
    AlterGroupConfigsRequest, DescribeGroupConfigsRequest, DescribeGroupConfigsResponse, ErrorCode, GroupConfigEntry,
    GroupConfigsResult, Request, Response, group_config_source,
};
use lotse_rt::Runtime;

use super::admin::{AdminThen, admin_response};
use super::{Clients, ClusterView, Outbox};
use crate::access::Access;
use crate::auth::Principal;
use crate::kafka_configs::group::{
    self, DLQ_COPY_RECORD_ENABLE, DLQ_TOPIC_NAME, GROUP_CONFIGS, GroupConfigError, Source,
};
use crate::metadata::{self, Change, MetadataState};
use crate::replica::{Replica, StateMachine};
use crate::version::KAFKA_SINCE;
use crate::wire::GroupId;

#[cfg(test)]
mod tests;

type Groups<R, S> = BTreeMap<GroupId, Replica<R, S>>;

type Refusal = (ErrorCode, String);

/// The native code of a refusal `group::alter_change` gives: Kafka answers
/// an unknown key or a bad value with `INVALID_CONFIG` and an empty or
/// overlong group id with `INVALID_REQUEST`; natively both are
/// `INVALID_REQUEST`, with Kafka's message, which a Kafka request's handler
/// checks itself before it sends this one.
fn refusal(e: GroupConfigError) -> Refusal {
    let code = match e {
        GroupConfigError::TooEarly => ErrorCode::UNSUPPORTED_VERSION,
        _ => ErrorCode::INVALID_REQUEST,
    };
    (code, e.to_string())
}

fn too_early() -> Refusal {
    refusal(GroupConfigError::TooEarly)
}

/// What an `AlterGroupConfigs` calls for, judged against the applied state:
/// the record, `None` when it changes nothing (no key named), or why it is
/// refused. A tenant that does not exist is refused here, since
/// `group::alter_change` does not look: the access check lets an anonymous
/// principal through to this. Each key is named once, set or removed.
///
/// `UNAUTHORIZED` if `principal` names a dead-letter topic, or switches the
/// copy on, and may not (`Access::sets_dead_letters`). What the group holds
/// is no change and is let through, but left out of the record: a change of
/// an admin's that is ahead of this one in the log and has not applied yet
/// may remove or replace it, and this one must not bring it back.
pub(crate) fn alter_change(
    access: &Access,
    principal: &Principal,
    state: &MetadataState,
    req: &AlterGroupConfigsRequest,
) -> Result<Option<Change>, Refusal> {
    if !state.writes(KAFKA_SINCE) {
        return Err(too_early());
    }
    if !access.tenants.contains_key(&req.tenant) || !state.tenant_open(&req.tenant) {
        return Err((ErrorCode::UNKNOWN_RESOURCE, format!("there is no tenant {:?}", req.tenant)));
    }
    let mut changes = BTreeMap::new();
    let named = req.set.iter().map(|(k, v)| (k, Some(v.clone()))).chain(req.delete.iter().map(|k| (k, None)));
    for (key, value) in named {
        if changes.insert(key.clone(), value).is_some() {
            return Err((ErrorCode::INVALID_REQUEST, format!("the group config {key:?} is named twice")));
        }
    }
    let held = state.group_config(&req.tenant, &req.group);
    for key in [DLQ_TOPIC_NAME, DLQ_COPY_RECORD_ENABLE] {
        let Some(Some(value)) = changes.get(key) else { continue };
        if !gives_away(key, value) {
            continue;
        }
        let Err(why) = access.sets_dead_letters(principal, &req.tenant, key) else { continue };
        // A value is read trimmed, a boolean in any case (`group::share_config`).
        if held.get(key).is_none_or(|h| !gives_away(key, h) || (key == DLQ_TOPIC_NAME && h.trim() != value.trim())) {
            return Err((ErrorCode::UNAUTHORIZED, why));
        }
        changes.remove(key);
    }
    let change = group::alter_change(state, &req.tenant, &req.group, &changes).map_err(refusal)?;
    Ok((!changes.is_empty()).then_some(change))
}

/// Whether setting `key` to `value` sends records somewhere: a dead-letter
/// topic (blank is Kafka's default, none), or the copy of key and value into
/// it. Whatever else is set only takes away, which is not restricted.
pub(crate) fn gives_away(key: &str, value: &str) -> bool {
    match key {
        DLQ_TOPIC_NAME => !value.trim().is_empty(),
        DLQ_COPY_RECORD_ENABLE => value.trim().eq_ignore_ascii_case("true"),
        _ => false,
    }
}

/// The source of a value as the protocol carries it.
fn source_code(source: Source) -> u8 {
    match source {
        Source::Group => group_config_source::GROUP,
        Source::Cluster => group_config_source::CLUSTER,
        Source::Kafka => group_config_source::KAFKA,
    }
}

/// The answer to a `DescribeGroupConfigs`: per group, in the request's
/// order, every config Kafka defines in Kafka's order, internal ones too,
/// each with the value in force and where it comes from: the group's own,
/// else the cluster's default for share groups (`defaults`), else Kafka's
/// (`None` where that is `null`). The empty group id names no group and is
/// refused on its own.
pub(crate) fn describe_answer(
    access: &Access,
    state: &MetadataState,
    defaults: &crate::KafkaGroupDefaults,
    req: &DescribeGroupConfigsRequest,
) -> DescribeGroupConfigsResponse {
    if !access.tenants.contains_key(&req.tenant) {
        let why = format!("there is no tenant {:?}", req.tenant);
        return DescribeGroupConfigsResponse {
            error: ErrorCode::UNKNOWN_RESOURCE,
            error_msg: Some(why),
            ..DescribeGroupConfigsResponse::default()
        };
    }
    let groups = req
        .groups
        .iter()
        .map(|g| {
            if g.is_empty() {
                return GroupConfigsResult { group: g.clone(), error: ErrorCode::INVALID_REQUEST, configs: Vec::new() };
            }
            let held = state.group_config(&req.tenant, g);
            let configs = GROUP_CONFIGS
                .iter()
                .map(|c| {
                    let (value, source) = match group::effective(c.name, held, defaults) {
                        Some((v, source)) => (Some(v), source_code(source)),
                        None => (None, group_config_source::KAFKA),
                    };
                    GroupConfigEntry { key: c.name.to_string(), value, source }
                })
                .collect();
            GroupConfigsResult { group: g.clone(), error: ErrorCode::NONE, configs }
        })
        .collect();
    DescribeGroupConfigsResponse { error: ErrorCode::NONE, error_msg: None, leader_hint: None, groups }
}

impl Clients {
    /// `AlterGroupConfigs`: checked on the metadata leader, which has
    /// applied an entry of its term, so its state says whether cluster
    /// version 0.5 is in force; proposed there and answered once applied,
    /// or with `validate_only` answered once checked. A Kafka client's
    /// reaches the leader through a `Forward` (ADR 0152). A principal
    /// refused is answered and audited as one the access check refuses.
    pub(super) fn alter_group_configs<R: Runtime, S: StateMachine>(
        &mut self,
        outbox: Arc<Outbox>,
        id: u32,
        req: AlterGroupConfigsRequest,
        (principal, mechanism): (&Principal, u8),
        view: &ClusterView<'_>,
        groups: &mut Groups<R, S>,
    ) {
        let version = view.version(groups, KAFKA_SINCE);
        let replica = match Self::metadata_leader(view, groups) {
            Ok(r) => r,
            Err((code, h)) => {
                // Not the leader: the client asks it. A principal refused by what this node applied is told here,
                // as by the access check: clients read NOT_LEADER as a change that may have been made, and could
                // only call the leader's refusal after it an unknown outcome. The leader still judges what it gets.
                let here = view.admin.metadata.and_then(|g| groups.get(&g)).filter(|_| !view.metadata_behind);
                return match here.map(|r| alter_change(view.access, principal, r.metadata(), &req)) {
                    Some(Err((ErrorCode::UNAUTHORIZED, why))) => {
                        self.refuse_alter(&outbox, id, req, (principal, mechanism), why, view)
                    }
                    _ => outbox.push(id, &admin_response(code, None, h)),
                };
            }
        };
        // On the leader the view is current and the version known; should a
        // leader whose view may be behind come here, it writes nothing that
        // depends on the version and is asked again (ADR 0164).
        if let Some((code, why)) = version.refusal(too_early(), (ErrorCode::NOT_LEADER, super::VERSION_UNKNOWN.into()))
        {
            return outbox.push(id, &admin_response(code, Some(&why), None));
        }
        let planned = alter_change(view.access, principal, replica.metadata(), &req).and_then(|change| match change {
            Some(c) => self.fits_one_record(replica, &c).map(|()| Some(c)),
            None => Ok(None),
        });
        match planned {
            Ok(Some(change)) if !req.validate_only => {
                self.propose_admin(replica, view.now, &change, (outbox, id), AdminThen::Changed)
            }
            // Checked as the change would be, nothing written.
            Ok(_) => outbox.push(id, &admin_response(ErrorCode::NONE, None, None)),
            Err((ErrorCode::UNAUTHORIZED, why)) => {
                self.refuse_alter(&outbox, id, req, (principal, mechanism), why, view)
            }
            Err((code, why)) => outbox.push(id, &admin_response(code, Some(&why), None)),
        }
    }

    /// Refuses an alter as the access check refuses a request: the same
    /// answer, and recorded as denied (ADR 0149).
    fn refuse_alter(
        &mut self,
        outbox: &Outbox,
        id: u32,
        req: AlterGroupConfigsRequest,
        (principal, mechanism): (&Principal, u8),
        why: String,
        view: &ClusterView<'_>,
    ) {
        outbox.push(id, &Response::Refused { code: ErrorCode::UNAUTHORIZED, message: why });
        self.record_denied(principal, mechanism, view, &outbox.peer, &Request::AlterGroupConfigs(req), None);
    }

    /// Refuses a record the metadata group would not take: longer than its
    /// batch limit once attributed (ADR 0149, ADR 0150). Values of up to
    /// 32,767 bytes for every key make such a change.
    fn fits_one_record<R: Runtime, S: StateMachine>(
        &self,
        replica: &Replica<R, S>,
        change: &Change,
    ) -> Result<(), Refusal> {
        let attributed = crate::audit::changes::attribute(replica.metadata(), &self.acting, change.clone());
        if metadata::record(&attributed).len() > replica.batch_limit() {
            let why = "the group configs are too long for one change; set fewer at a time".to_string();
            return Err((ErrorCode::INVALID_REQUEST, why));
        }
        Ok(())
    }

    /// `DescribeGroupConfigs`: from the metadata leader, or a follower in
    /// the client's zone that applied what the client saw (ADR 0141).
    pub(super) fn describe_group_configs<R: Runtime, S: StateMachine>(
        &mut self,
        outbox: &Outbox,
        id: u32,
        req: DescribeGroupConfigsRequest,
        at_least: Option<u64>,
        view: &ClusterView<'_>,
        groups: &mut Groups<R, S>,
    ) {
        let resp = match Self::metadata_read(view, groups, at_least) {
            Err((error, leader_hint)) => {
                DescribeGroupConfigsResponse { error, leader_hint, ..DescribeGroupConfigsResponse::default() }
            }
            Ok(replica) => describe_answer(view.access, replica.metadata(), &view.node.kafka_group_defaults, &req),
        };
        outbox.push(id, &Response::DescribeGroupConfigs(resp));
    }
}
