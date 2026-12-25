//! Tools that destroy: deleting a resource, purging a queue, requeueing a
//! dead-letter queue, deleting a consumer group or its committed offsets
//! (ADR 0154), removing Kafka ACLs (ADR 0156) and deleting a partition's
//! records (ADR 0161). Each runs only when its `confirm` argument is the
//! resource's name exactly, the group id for a group's and the principal
//! and resource name for ACLs, so a vague instruction destroys nothing (ADR
//! 0134); the cluster then checks the principal's role as for any request.

use lotse_auth::acl::PatternType;
use lotse_client::{Client, ClientError};
use lotse_proto::ErrorCode;
use lotse_rt::{Clock, Net, Rng, Spawn};
use serde_json::{Value, json};

use crate::{Args, Outcome, ToolError, ToolSpec, done, spec};

pub(crate) fn specs() -> Vec<ToolSpec> {
    vec![
        spec(
            "delete_resource",
            "Deletes a stream, queue or exchange created at runtime, with its data and bindings. Cannot be undone. \
             confirm must be the resource's name.",
            json!({
                "name": {"type": "string", "description": "The stream's, queue's or exchange's name."},
                "confirm": {"type": "string", "description": "The same name again, exactly: nothing is deleted otherwise."},
                "if_empty": {"type": "boolean", "description": "Delete only if it holds no record or unsettled message; false by default."},
            }),
            &["name", "confirm"],
            false,
            true,
        ),
        spec(
            "purge_queue",
            "Settles every message of a queue that is ready now; messages held by consumers or open transactions \
             stay. Cannot be undone. confirm must be the queue's name.",
            json!({
                "queue": {"type": "string", "description": "The queue's name."},
                "confirm": {"type": "string", "description": "The same name again, exactly: nothing is purged otherwise."},
            }),
            &["queue", "confirm"],
            false,
            true,
        ),
        spec(
            "requeue_dead_letters",
            "Moves every ready message of a dead-letter queue back to the queue its dead-letter headers name. \
             confirm must be the dead-letter queue's name.",
            json!({
                "queue": {"type": "string", "description": "The dead-letter queue's name."},
                "confirm": {"type": "string", "description": "The same name again, exactly: nothing is moved otherwise."},
            }),
            &["queue", "confirm"],
            false,
            true,
        ),
        spec(
            "delete_consumer_group",
            "Deletes a consumer group that has no members, with its committed offsets, in your tenant: native, \
             classic Kafka or KIP-848 alike, and a share group with its share state; its group configs stay. A \
             group with members is refused. Cannot be undone. confirm must be the group id.",
            json!({
                "group_id": {"type": "string", "description": "The consumer group's id."},
                "confirm": {"type": "string", "description": "The same group id again, exactly: nothing is deleted otherwise."},
            }),
            &["group_id", "confirm"],
            false,
            true,
        ),
        spec(
            "delete_consumer_group_offsets",
            "Deletes a consumer group's committed offsets of a stream in your tenant, of every partition or those \
             named. A partition of a stream a member of the group reads keeps its offset and is listed as refused. \
             Cannot be undone. confirm must be the group id.",
            json!({
                "group_id": {"type": "string", "description": "The consumer group's id."},
                "stream": {"type": "string", "description": "The stream's name."},
                "partitions": {"type": "array", "items": {"type": "integer", "minimum": 0}, "description": "Only these partitions; every partition of the stream without it."},
                "confirm": {"type": "string", "description": "The group id again, exactly: nothing is deleted otherwise."},
            }),
            &["group_id", "stream", "confirm"],
            false,
            true,
        ),
        spec(
            "delete_acls",
            "Removes a tenant's Kafka ACLs for one principal on one resource (ADR 0156): every entry with that \
             principal, resource type, name and pattern (literal unless pattern is prefixed) that also matches the \
             other arguments given. What a removed allow let the principal do is refused from then on, unless a \
             role allows it. Needs an admin role of the whole tenant or a cluster admin's. confirm must be the \
             principal and the resource name with one space between, such as \"User:alice orders\", and for \
             prefixed entries the name followed by *, such as \"User:alice orders*\".",
            delete_acls_props(),
            &["tenant", "principal", "resource_type", "resource_name", "confirm"],
            false,
            true,
        ),
        spec(
            "delete_records",
            "Deletes the records of a stream partition below an offset, or every committed record (ADR 0161): the \
             partition's log start moves there and no reader sees what lies before it again; the space is freed \
             as whole segments age out. Cannot be undone. Needs the tenant admin role or a Kafka ACL delete on the \
             stream. confirm must be the stream's name.",
            json!({
                "stream": {"type": "string", "description": "The stream's name."},
                "partition": {"type": "integer", "minimum": 0, "description": "The partition."},
                "offset": {"type": "integer", "minimum": 0, "description": "The offset the log is to start at, at most the high watermark; every committed record if absent."},
                "confirm": {"type": "string", "description": "The stream's name again, exactly: nothing is deleted otherwise."},
            }),
            &["stream", "partition", "confirm"],
            false,
            true,
        ),
    ]
}

/// The arguments of `delete_acls`: a filter's, but `pattern` only literal
/// or prefixed, since any and match would remove more than `confirm` shows.
fn delete_acls_props() -> Value {
    let mut props = crate::acls::props(
        json!({
            "tenant": {"type": "string", "description": "The tenant."},
            "confirm": {"type": "string", "description": "The principal, a space and the resource name, exactly, the name followed by * for pattern prefixed: nothing is removed otherwise."},
        }),
        true,
    );
    props["pattern"] = json!({
        "type": "string",
        "enum": ["literal", "prefixed"],
        "description": "Which entries of the name: literal (default) or prefixed, which confirm shows by a * after the name.",
    });
    props
}

/// Whether `confirm` names `name` exactly.
pub(crate) fn confirmed(name: &str, confirm: Option<&str>) -> Result<(), ToolError> {
    if confirm == Some(name) {
        return Ok(());
    }
    Err(ToolError::new("CONFIRMATION_MISMATCH", format!("confirm must be {name:?} exactly; nothing was changed")))
}

pub(crate) async fn delete_resource<R: Net + Clock + Spawn + Rng>(c: &Client<R>, a: &Args<'_>) -> Outcome {
    let name = a.str("name")?;
    confirmed(name, a.opt_str("confirm")?)?;
    let if_empty = a.opt_bool("if_empty")?.unwrap_or(false);
    let id = if if_empty { c.delete_if_empty(name).await? } else { c.delete(name).await? };
    done(json!({"name": name, "resource_id": id, "deleted": true}), format!("Deleted {name}."))
}

pub(crate) async fn purge_queue<R: Net + Clock + Spawn + Rng>(c: &Client<R>, a: &Args<'_>) -> Outcome {
    let queue = a.str("queue")?;
    confirmed(queue, a.opt_str("confirm")?)?;
    let n = c.purge(queue).await?;
    done(json!({"queue": queue, "purged": n}), format!("Purged {n} messages from {queue}."))
}

pub(crate) async fn requeue_dead_letters<R: Net + Clock + Spawn + Rng>(c: &Client<R>, a: &Args<'_>) -> Outcome {
    let queue = a.str("queue")?;
    confirmed(queue, a.opt_str("confirm")?)?;
    let n = c.requeue(queue).await?;
    done(json!({"queue": queue, "requeued": n}), format!("Moved {n} messages from {queue} back to their queues."))
}

pub(crate) async fn delete_consumer_group<R: Net + Clock + Spawn + Rng>(c: &Client<R>, a: &Args<'_>) -> Outcome {
    let group_id = a.str("group_id")?;
    confirmed(group_id, a.opt_str("confirm")?)?;
    let outcome = c.delete_groups(&[group_id]).await?;
    match outcome.first().map(|(_, code)| *code) {
        Some(ErrorCode::NONE) => {
            done(json!({"group_id": group_id, "deleted": true}), format!("Deleted consumer group {group_id}."))
        }
        Some(code) => Err(refusal(code, group_id)),
        None => Err(ToolError::new("NO_ANSWER", "the coordinator named no outcome")),
    }
}

/// Why a group's deletion was refused, in the agent's words.
fn refusal(code: ErrorCode, group_id: &str) -> ToolError {
    let message = match code {
        ErrorCode::GROUP_NOT_EMPTY => {
            format!("consumer group {group_id} has members; it can be deleted once they leave")
        }
        ErrorCode::GROUP_NOT_FOUND => format!("there is no consumer group {group_id} with members or offsets"),
        other => format!("the coordinator refused deleting {group_id} ({other})"),
    };
    ToolError::new(code.name(), message)
}

pub(crate) async fn delete_consumer_group_offsets<R: Net + Clock + Spawn + Rng>(
    c: &Client<R>,
    a: &Args<'_>,
) -> Outcome {
    let group_id = a.str("group_id")?;
    let stream = a.str("stream")?;
    confirmed(group_id, a.opt_str("confirm")?)?;
    let partitions: Vec<u32> = match a.opt_array("partitions")? {
        Some(items) => items
            .iter()
            .map(|v| v.as_u64().and_then(|p| u32::try_from(p).ok()))
            .collect::<Option<Vec<u32>>>()
            .ok_or_else(|| ToolError::invalid("\"partitions\" must be a list of partition numbers"))?,
        None => {
            let m = c.metadata(&[stream]).await?;
            let found = m.resources.iter().find(|r| r.name == stream && r.error == ErrorCode::NONE);
            let found = found.ok_or_else(|| ToolError::unknown(format!("there is no stream {stream}")))?;
            (0..found.partitions.len() as u32).collect()
        }
    };
    let asked: Vec<(&str, u32)> = partitions.iter().map(|p| (stream, *p)).collect();
    let outcome = c.delete_offsets(group_id, &asked).await.map_err(|e| match e {
        ClientError::Broker { code, message: None } if code != ErrorCode::NONE => refusal(code, group_id),
        e => e.into(),
    })?;
    let deleted: Vec<u32> = outcome.iter().filter(|(_, code)| *code == ErrorCode::NONE).map(|((_, p), _)| *p).collect();
    let refused: Vec<Value> = outcome
        .iter()
        .filter(|(_, code)| *code != ErrorCode::NONE)
        .map(|((_, p), code)| json!({"partition": p, "error": code.name()}))
        .collect();
    let text = format!(
        "Deleted the offsets of {} of {} partitions of {stream} for consumer group {group_id}{}.",
        deleted.len(),
        outcome.len(),
        if refused.is_empty() { "" } else { "; the others are read by a member of the group" }
    );
    done(json!({"group_id": group_id, "stream": stream, "deleted": deleted, "refused": refused}), text)
}

pub(crate) async fn delete_acls<R: Net + Clock + Spawn + Rng>(c: &Client<R>, a: &Args<'_>) -> Outcome {
    let tenant = a.str("tenant")?;
    let principal = a.str("principal")?;
    let resource = a.str("resource_name")?;
    // The pattern is never left open: any or match would remove entries
    // that confirm does not show, and a prefixed delete shows its width by
    // the * after the name.
    let (pattern, shown) = match a.opt_str("pattern")? {
        None | Some("literal") => (PatternType::Literal, format!("{principal} {resource}")),
        Some("prefixed") => (PatternType::Prefixed, format!("{principal} {resource}*")),
        Some(other) => {
            return Err(ToolError::invalid(format!(
                "delete_acls takes pattern literal (the default) or prefixed, not {other:?}: it removes the entries of \
                 one name that confirm shows; describe_acls finds them by any pattern or match"
            )));
        }
    };
    confirmed(&shown, a.opt_str("confirm")?)?;
    let mut filter = crate::acls::filter(a)?;
    filter.pattern = Some(pattern);
    filter.matching = false;
    let removed = c.delete_acls(tenant, vec![filter]).await?.into_iter().next().unwrap_or_default();
    let text = match removed.len() {
        0 => format!("No ACL of {principal} on {resource} in tenant {tenant} matched; nothing was removed."),
        1 => format!("Removed 1 ACL in tenant {tenant}: {}.", crate::acls::describe(&removed[0])),
        n => format!("Removed {n} ACLs of {principal} on {resource} in tenant {tenant}."),
    };
    done(json!({"tenant": tenant, "removed": removed.iter().map(crate::acls::json).collect::<Vec<_>>()}), text)
}

pub(crate) async fn delete_records<R: Net + Clock + Spawn + Rng>(c: &Client<R>, a: &Args<'_>) -> Outcome {
    let stream = a.str("stream")?;
    let partition = a.opt_u32("partition")?.ok_or_else(|| ToolError::invalid("\"partition\" is required"))?;
    let offset = a.opt_u64("offset")?;
    confirmed(stream, a.opt_str("confirm")?)?;
    let log_start = c.delete_records(stream, partition, offset).await?;
    let text = format!("Partition {partition} of {stream} now starts at offset {log_start}.");
    done(json!({"stream": stream, "partition": partition, "log_start": log_start}), text)
}
