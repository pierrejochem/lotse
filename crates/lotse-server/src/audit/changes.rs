//! What a metadata change looks like in the audit log (ADR 0149): its
//! tenant, name and resource, and what it touches before and after, as
//! JSON. Secrets never appear: a credential is "set", a signing request,
//! certificate or token hash is left out.

use lotse_auth::roles::{RoleBinding, Subject};
use serde_json::{Value, json};

use super::Actor;
use crate::metadata::{CertKey, Change, MetadataState};

#[cfg(test)]
mod tests;

/// A change as the audit log shows it.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(crate) struct Described {
    /// The tenant it concerns; empty for cluster-wide changes.
    pub(crate) tenant: String,
    /// The change's name.
    pub(crate) action: String,
    /// The name it concerns.
    pub(crate) resource: String,
    /// What it touches as it is in `state`, as JSON; empty where nothing
    /// was there.
    pub(crate) before: String,
    /// What it touches after, as JSON.
    pub(crate) after: String,
}

/// `change` attributed to `by` with what it touches in `state`, when the
/// cluster version writes attributed records; else `change` itself. The
/// pump's own `AuditCopied` is never attributed.
pub(crate) fn attribute(state: &MetadataState, by: &Actor, change: Change) -> Change {
    if !state.writes(crate::version::AUDIT_SINCE)
        || matches!(change, Change::AuditCopied { .. } | Change::Attributed { .. })
    {
        return change;
    }
    // What the change concerns, while it still exists: a delete's resource
    // is gone by the time the pump copies it.
    let d = describe(state, &change);
    Change::Attributed {
        by: by.clone(),
        before: d.before,
        tenant: d.tenant,
        resource: d.resource,
        change: Box::new(change),
    }
}

fn text(v: Value) -> String {
    if v.is_null() { String::new() } else { v.to_string() }
}

fn hex(b: &[u8]) -> String {
    b.iter().map(|x| format!("{x:02x}")).collect()
}

fn cert(k: &CertKey) -> Value {
    json!({ "issuer": hex(&k.issuer), "serial": hex(&k.serial) })
}

fn subject(s: &Subject) -> Value {
    match s {
        Subject::User(n) => json!({ "user": n }),
        Subject::Group(n) => json!({ "group": n }),
    }
}

fn subject_name(s: &Subject) -> String {
    match s {
        Subject::User(n) => format!("user:{n}"),
        Subject::Group(n) => format!("group:{n}"),
    }
}

fn binding(b: &RoleBinding) -> Value {
    json!({ "subject": subject(&b.subject), "role": b.role.name(), "tenant": b.tenant, "prefix": b.prefix })
}

/// A Kafka ACL entry (ADR 0156), each field by Kafka's name.
fn acl(a: &lotse_auth::acl::Acl) -> Value {
    json!({
        "resource_type": format!("{:?}", a.resource_type),
        "resource_name": a.resource_name,
        "pattern": format!("{:?}", a.pattern),
        "principal": a.principal,
        "host": a.host,
        "operation": format!("{:?}", a.operation),
        "permission": format!("{:?}", a.permission),
    })
}

/// The ACL that denied a request, as a denial names it in the audit log
/// (ADR 0156): the entry as JSON, as a change names it.
pub(crate) fn acl_json(a: &lotse_auth::acl::Acl) -> String {
    text(acl(a))
}

/// A runtime resource's name and tenant, or its id where it is not known.
fn resource(state: &MetadataState, id: u64) -> (String, String) {
    if let Some(s) = state.streams.get(&id) {
        return (s.name.clone(), s.tenant.clone());
    }
    if let Some(q) = state.queues.get(&id) {
        return (q.name.clone(), q.tenant.clone());
    }
    if let Some(x) = state.exchanges.get(&id) {
        return (x.name.clone(), x.tenant.clone());
    }
    (format!("resource:{id}"), String::new())
}

/// The resource a group belongs to, or the group's id.
fn group(state: &MetadataState, g: u64) -> (String, String) {
    for s in state.streams.values() {
        if let Some(p) = s.partitions.iter().position(|(pg, _)| *pg == g) {
            return (format!("{}/{p}", s.name), s.tenant.clone());
        }
    }
    for q in state.queues.values() {
        if q.group == g {
            return (q.name.clone(), q.tenant.clone());
        }
    }
    (format!("group:{g}"), String::new())
}

/// How `change` shows in the audit log, `state` being the metadata as it is
/// before the change applies.
pub(crate) fn describe(state: &MetadataState, change: &Change) -> Described {
    let d = |tenant: &str, action: &str, resource: String, before: Value, after: Value| Described {
        tenant: tenant.to_string(),
        action: action.to_string(),
        resource,
        before: text(before),
        after: text(after),
    };
    match change {
        Change::CreateOffsetsStream { tenant, partitions } => d(
            tenant,
            "create_offsets_stream",
            crate::offsets_topic::stream_name(tenant),
            Value::Null,
            json!({ "partitions": partitions }),
        ),
        Change::CreateStream { name, tenant, partitions, settings } => d(
            tenant,
            "create_stream",
            name.clone(),
            Value::Null,
            json!({ "partitions": partitions, "settings": format!("{settings:?}") }),
        ),
        Change::CreateQueue { name, tenant, voters, ack_timeout_ms, limits } => d(
            tenant,
            "create_queue",
            name.clone(),
            Value::Null,
            json!({ "voters": voters, "ack_timeout_ms": ack_timeout_ms, "limits": format!("{limits:?}") }),
        ),
        Change::DeclareExchange { name, tenant, kind } => {
            d(tenant, "declare_exchange", name.clone(), Value::Null, json!({ "kind": format!("{kind:?}") }))
        }
        Change::Bind { exchange_id, binding } | Change::Unbind { exchange_id, binding } => {
            let (exchange, tenant) = resource(state, *exchange_id);
            let (queue, _) = resource(state, binding.queue_id);
            let action = if matches!(change, Change::Bind { .. }) { "bind" } else { "unbind" };
            d(
                &tenant,
                action,
                exchange,
                Value::Null,
                json!({ "queue": queue, "key": binding.key, "headers": binding.headers.len(), "match_all": binding.match_all }),
            )
        }
        Change::Delete { resource_id } => {
            let (name, tenant) = resource(state, *resource_id);
            d(&tenant, "delete", name.clone(), json!({ "name": name }), Value::Null)
        }
        Change::ForgetDeleted { resource_ids } => {
            d("", "forget_deleted", String::new(), Value::Null, json!({ "resource_ids": resource_ids }))
        }
        Change::AlterQueue { resource_id, change } => {
            let (name, tenant) = resource(state, *resource_id);
            let before = state.queues.get(resource_id).map_or(Value::Null, |q| {
                json!({
                    "ack_timeout_ms": q.ack_timeout_ms,
                    "max_deliveries": q.limits.max_deliveries,
                    "message_ttl_ms": q.limits.message_ttl_ms,
                    "dead_letter": q.limits.dead_letter,
                    "single_active": q.limits.single_active,
                    "priority_levels": q.limits.priority_levels,
                    "resume_window_ms": q.limits.resume_window_ms,
                    "length": format!("{:?}", q.limits.length),
                })
            });
            let after = json!({
                "ack_timeout_ms": change.ack_timeout_ms,
                "max_deliveries": change.max_deliveries,
                "message_ttl_ms": change.message_ttl_ms,
                "dead_letter": change.dead_letter,
                "single_active": change.single_active,
                "priority_levels": change.priority_levels,
                "resume_window_ms": change.resume_window_ms,
                "max_length": change.max_length,
                "max_length_bytes": change.max_length_bytes,
                "overflow": change.overflow.map(|o| format!("{o:?}")),
            });
            d(&tenant, "alter_queue", name, before, without_nulls(after))
        }
        Change::AlterStream { resource_id, change } => {
            let (name, tenant) = resource(state, *resource_id);
            let before = state
                .streams
                .get(resource_id)
                .map_or(Value::Null, |s| json!({ "settings": format!("{:?}", s.settings) }));
            d(&tenant, "alter_stream", name, before, json!({ "change": format!("{change:?}") }))
        }
        Change::SetUser { user, credential, .. } => {
            let was = if state.users.contains_key(user) { json!({ "credential": "set" }) } else { Value::Null };
            let now = if credential.is_some() { "set" } else { "removed" };
            d("", "set_user", user.clone(), was, json!({ "credential": now }))
        }
        Change::CreateTenant { name, .. } => d(name, "create_tenant", name.clone(), Value::Null, json!({})),
        Change::DeleteTenant { name } => {
            d(name, "delete_tenant", name.clone(), json!({ "exists": state.tenants.contains(name) }), Value::Null)
        }
        Change::SetBindings { add, remove } => {
            let tenants: std::collections::BTreeSet<&str> =
                add.iter().chain(remove).filter(|b| !b.role.cluster_wide()).map(|b| b.tenant.as_str()).collect();
            let tenant = if tenants.len() == 1 { tenants.into_iter().next().unwrap_or("") } else { "" };
            let subjects: std::collections::BTreeSet<&Subject> = add.iter().chain(remove).map(|b| &b.subject).collect();
            // A tenant's change is read by that tenant's admins: only what the
            // subject holds there, never elsewhere (ADR 0039).
            let held: Vec<Value> = state
                .bindings_of_roles
                .iter()
                .filter(|b| subjects.contains(&b.subject))
                .filter(|b| tenant.is_empty() || (!b.role.cluster_wide() && b.tenant == tenant))
                .map(binding)
                .collect();
            let names: Vec<String> = subjects.iter().map(|s| subject_name(s)).collect();
            d(
                tenant,
                "set_bindings",
                names.join(","),
                json!({ "bindings": held }),
                json!({ "add": add.iter().map(binding).collect::<Vec<_>>(), "remove": remove.iter().map(binding).collect::<Vec<_>>() }),
            )
        }
        Change::AddNode { id, peer, client, zone } => d(
            "",
            "add_node",
            format!("node:{id}"),
            Value::Null,
            json!({ "peer": peer, "client": client, "zone": zone }),
        ),
        Change::DrainNode { id } => d("", "drain_node", format!("node:{id}"), Value::Null, json!({})),
        Change::ForgetNode { id } => d("", "forget_node", format!("node:{id}"), Value::Null, json!({})),
        Change::SetVoters { group: g, voters }
        | Change::Settled { group: g, voters }
        | Change::Reassign { group: g, voters } => {
            let (name, tenant) = group(state, *g);
            let action = match change {
                Change::SetVoters { .. } => "set_voters",
                Change::Settled { .. } => "settled",
                _ => "reassign",
            };
            let before = state.targets.get(g).map_or(Value::Null, |v| json!({ "voters": v }));
            d(&tenant, action, name, before, json!({ "voters": voters }))
        }
        Change::PinLeader { group: g, node, releases } => {
            let (name, tenant) = group(state, *g);
            // A Kafka preferred election's pin says it goes once its node leads (ADR 0160).
            let after = if *releases { json!({ "node": node, "releases": true }) } else { json!({ "node": node }) };
            d(&tenant, "pin_leader", name, json!({ "node": state.pins.get(g) }), after)
        }
        Change::ReleasePin { group: g, node } => {
            let (name, tenant) = group(state, *g);
            d(&tenant, "release_pin", name, json!({ "node": state.pins.get(g) }), json!({ "led_by": node }))
        }
        Change::RevokeSessions { subject: s, before_ms } => {
            d("", "revoke_sessions", subject_name(s), Value::Null, json!({ "before_ms": before_ms }))
        }
        Change::RevokeCertificate { cert: c, not_after_ms, reason, .. } => d(
            "",
            "revoke_certificate",
            hex(&c.serial),
            Value::Null,
            json!({ "cert": cert(c), "not_after_ms": not_after_ms, "reason": reason }),
        ),
        Change::RecordCertificates { seen, .. } => d(
            "",
            "record_certificates",
            String::new(),
            Value::Null,
            json!({ "certificates": seen.iter().map(|(k, s)| json!({ "cert": cert(k), "principal": s.principal })).collect::<Vec<_>>() }),
        ),
        Change::RequestCertificate { id, principal, requested_by, .. } => d(
            "",
            "request_certificate",
            principal.clone(),
            Value::Null,
            json!({ "request": hex(id), "requested_by": requested_by }),
        ),
        Change::RequestOwnCertificate { id, principal, .. } => {
            d("", "request_own_certificate", principal.clone(), Value::Null, json!({ "request": hex(id) }))
        }
        Change::RecordCertificate { id, cert: c, not_before_ms, not_after_ms, .. } => d(
            "",
            "record_certificate",
            hex(&c.serial),
            Value::Null,
            json!({ "request": hex(id), "cert": cert(c), "not_before_ms": not_before_ms, "not_after_ms": not_after_ms }),
        ),
        Change::AddPartitions { resource_id, partitions } => {
            let (name, tenant) = resource(state, *resource_id);
            d(&tenant, "add_partitions", name, Value::Null, json!({ "partitions": partitions }))
        }
        Change::SetReplication { resource_id, replication } => {
            let (name, tenant) = resource(state, *resource_id);
            let was = state.replication.get(resource_id).map_or(Value::Null, |r| json!({ "replication": r }));
            d(&tenant, "set_replication", name, was, json!({ "replication": replication }))
        }
        Change::SetSegmentMs { resource_id, ms } => {
            let (name, tenant) = resource(state, *resource_id);
            let was = state.segment_ms.get(resource_id).map_or(Value::Null, |m| json!({ "ms": m }));
            d(&tenant, "set_segment_ms", name, was, json!({ "ms": ms }))
        }
        // Topic configs hold no secrets: names and values as set.
        Change::CreateTopic { name, tenant, partitions, settings, segment_ms, kafka_configs } => d(
            tenant,
            "create_topic",
            name.clone(),
            Value::Null,
            json!({
                "partitions": partitions,
                "settings": format!("{settings:?}"),
                "segment_ms": segment_ms,
                "kafka_configs": kafka_configs,
            }),
        ),
        Change::AlterTopic { resource_id, change, segment_ms, kafka_configs } => {
            let (name, tenant) = resource(state, *resource_id);
            let before = state.streams.get(resource_id).map_or(Value::Null, |s| {
                let own = state.kafka_configs.get(resource_id);
                let was: serde_json::Map<String, Value> = kafka_configs
                    .keys()
                    .filter_map(|k| own.and_then(|o| o.get(k)).map(|v| (k.clone(), json!(v))))
                    .collect();
                json!({
                    "settings": format!("{:?}", s.settings),
                    "segment_ms": state.segment_ms.get(resource_id),
                    "kafka_configs": was,
                })
            });
            let after = json!({
                "change": format!("{change:?}"),
                "segment_ms": segment_ms,
                "kafka_configs": kafka_configs,
            });
            d(&tenant, "alter_topic", name, before, after)
        }
        Change::SetQuota { tenant, prefix, bytes, .. } => {
            let was = state
                .quotas
                .get(&(tenant.clone(), prefix.clone()))
                .map_or(Value::Null, |q| json!({ "bytes": q.bytes }));
            d(tenant, "set_quota", prefix.clone(), was, json!({ "bytes": bytes }))
        }
        Change::QuotaFull { tenant, prefix, full } => {
            d(tenant, "quota_full", prefix.clone(), Value::Null, json!({ "full": full }))
        }
        Change::SetRate { tenant, subject: s, in_bps, out_bps, .. } => {
            let was = state
                .rates
                .get(&(tenant.clone(), s.clone()))
                .map_or(Value::Null, |r| json!({ "in_bps": r.in_bps, "out_bps": r.out_bps }));
            let name = s.as_ref().map(subject_name).unwrap_or_default();
            d(tenant, "set_rate", name, was, json!({ "in_bps": in_bps, "out_bps": out_bps }))
        }
        Change::AlterRate { tenant, subject: s, directions, in_bps, out_bps, .. } => {
            let held = state.rates.get(&(tenant.clone(), s.clone()));
            let was = held.map_or(Value::Null, |r| json!({ "in_bps": r.in_bps, "out_bps": r.out_bps }));
            let (in_bps, out_bps) = crate::metadata::merged_rate(held, *directions, *in_bps, *out_bps);
            let name = s.as_ref().map(subject_name).unwrap_or_default();
            d(tenant, "set_rate", name, was, json!({ "in_bps": in_bps, "out_bps": out_bps }))
        }
        Change::SetConnectionLimit { subject: s, max } => {
            let was = state.connection_limits.get(s).map_or(Value::Null, |m| json!({ "max": m }));
            let name = s.as_ref().map(subject_name).unwrap_or_default();
            d("", "set_connection_limit", name, was, json!({ "max": max }))
        }
        Change::DiskLow { node, low } => d(
            "",
            "disk_low",
            format!("node:{node}"),
            json!({ "low": state.disk_low.contains(node) }),
            json!({ "low": low }),
        ),
        Change::ReportVersion { node, release, oldest, newest, .. } => d(
            "",
            "report_version",
            format!("node:{node}"),
            Value::Null,
            json!({ "release": release, "oldest": oldest, "newest": newest }),
        ),
        Change::ClaimTurn { node, .. } => d("", "claim_turn", format!("node:{node}"), Value::Null, json!({})),
        Change::ReleaseTurn { node } => d("", "release_turn", format!("node:{node}"), Value::Null, json!({})),
        Change::SetClusterVersion { version } => d(
            "",
            "set_cluster_version",
            String::new(),
            json!({ "version": state.cluster_version.map(crate::version::display) }),
            json!({ "version": crate::version::display(*version) }),
        ),
        Change::HoldTurns { held } => {
            d("", "hold_turns", String::new(), json!({ "held": state.turns_held }), json!({ "held": held }))
        }
        Change::RenewCertificate { cert: c, principal, not_before_ms, not_after_ms, renews, .. } => d(
            "",
            "renew_certificate",
            principal.clone(),
            json!({ "cert": cert(renews) }),
            json!({ "cert": cert(c), "not_before_ms": not_before_ms, "not_after_ms": not_after_ms }),
        ),
        Change::CreateToken { id, name, owner, expires_at_ms, created_by, scram, .. } => {
            let mut after = json!({ "id": id, "name": name, "expires_at_ms": expires_at_ms, "created_by": created_by });
            // A Kafka delegation token (ADR 0159) says it signs in with
            // SCRAM, never with what: no salt, no key.
            if scram.is_some() {
                after["scram"] = json!(["SCRAM-SHA-256", "SCRAM-SHA-512"]);
            }
            d("", "create_token", owner.clone(), Value::Null, after)
        }
        Change::RevokeToken { id } => {
            let was = state.tokens.get(id).map_or(Value::Null, |t| json!({ "name": t.name, "owner": t.owner }));
            let owner = state.tokens.get(id).map(|t| t.owner.clone()).unwrap_or_default();
            d("", "revoke_token", owner, was, json!({ "id": id }))
        }
        Change::AddAcls { tenant, acls } => d(
            tenant,
            "add_acls",
            String::new(),
            json!({ "acls": state.acls_of(tenant).acls.len() }),
            json!({ "add": acls.iter().map(acl).collect::<Vec<_>>() }),
        ),
        // Group configs hold no secrets: the keys named, as they were and
        // as set (`null` removed).
        Change::AlterGroupConfig { tenant, group, configs } => {
            let held = state.group_config(tenant, group);
            let was: serde_json::Map<String, Value> =
                configs.keys().filter_map(|k| held.get(k).map(|v| (k.clone(), json!(v)))).collect();
            let before = if was.is_empty() { Value::Null } else { json!({ "configs": was }) };
            d(tenant, "alter_group_config", group.clone(), before, json!({ "configs": configs }))
        }
        Change::RemoveAcls { tenant, acls } => d(
            tenant,
            "remove_acls",
            String::new(),
            json!({ "acls": state.acls_of(tenant).acls.len() }),
            json!({ "remove": acls.iter().map(acl).collect::<Vec<_>>() }),
        ),
        // Which mechanisms the user holds and which one changes, with its
        // iterations: never a salt or a key.
        Change::AlterScram { user, hash, credential } => {
            let held = |u: &crate::metadata::UserCredentials| {
                let mut held = vec![lotse_auth::scram::ScramHash::Sha512.mechanism()];
                if u.sha256.is_some() {
                    held.insert(0, lotse_auth::scram::ScramHash::Sha256.mechanism());
                }
                json!({ "mechanisms": held })
            };
            let was = state.users.get(user).map_or(Value::Null, held);
            let now = match credential {
                Some(c) => json!({ "mechanism": hash.mechanism(), "credential": "set", "iterations": c.iterations }),
                None => json!({ "mechanism": hash.mechanism(), "credential": "removed" }),
            };
            d("", "set_user", user.clone(), was, now)
        }
        Change::Attributed { change, .. } => describe(state, change),
        Change::AuditCopied { index } => d("", "audit_copied", String::new(), Value::Null, json!({ "index": index })),
        // That a key was drawn, never the key (ADR 0163).
        Change::ScramSaltKey { .. } => {
            let was = if state.scram_salt_key.is_some() { json!({ "key": "set" }) } else { Value::Null };
            d("", "scram_salt_key", String::new(), was, json!({ "key": "set" }))
        }
    }
}

/// `v` without the fields a change leaves alone.
fn without_nulls(v: Value) -> Value {
    match v {
        Value::Object(m) => Value::Object(m.into_iter().filter(|(_, v)| !v.is_null()).collect()),
        v => v,
    }
}
