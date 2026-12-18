//! Kafka ACLs as the tools write them (ADR 0156): each code by a lower-case
//! name an agent can read, in the tools' arguments and in their answers.
//! The ACL tools themselves are in `look.rs`, `change.rs` and `destroy.rs`.

use lotse_auth::acl::{Acl, AclFilter, AclOperation, PatternType, Permission, ResourceType};
use serde_json::{Value, json};

use crate::{Args, ToolError};

pub(crate) const RESOURCE_TYPES: [&str; 5] = ["topic", "group", "cluster", "transactional_id", "delegation_token"];
pub(crate) const PATTERNS: [&str; 2] = ["literal", "prefixed"];
pub(crate) const OPERATIONS: [&str; 13] = [
    "all",
    "read",
    "write",
    "create",
    "delete",
    "alter",
    "describe",
    "cluster_action",
    "describe_configs",
    "alter_configs",
    "idempotent_write",
    "create_tokens",
    "describe_tokens",
];
pub(crate) const PERMISSIONS: [&str; 2] = ["allow", "deny"];

fn resource_type(name: &str) -> Option<ResourceType> {
    Some(match name {
        "topic" => ResourceType::Topic,
        "group" => ResourceType::Group,
        "cluster" => ResourceType::Cluster,
        "transactional_id" => ResourceType::TransactionalId,
        "delegation_token" => ResourceType::DelegationToken,
        _ => return None,
    })
}

fn resource_type_name(t: ResourceType) -> &'static str {
    match t {
        ResourceType::Topic => "topic",
        ResourceType::Group => "group",
        ResourceType::Cluster => "cluster",
        ResourceType::TransactionalId => "transactional_id",
        ResourceType::DelegationToken => "delegation_token",
    }
}

fn pattern(name: &str) -> Option<PatternType> {
    Some(match name {
        "literal" => PatternType::Literal,
        "prefixed" => PatternType::Prefixed,
        _ => return None,
    })
}

fn pattern_name(p: PatternType) -> &'static str {
    match p {
        PatternType::Literal => "literal",
        PatternType::Prefixed => "prefixed",
    }
}

fn operation(name: &str) -> Option<AclOperation> {
    use AclOperation::*;
    Some(match name {
        "all" => All,
        "read" => Read,
        "write" => Write,
        "create" => Create,
        "delete" => Delete,
        "alter" => Alter,
        "describe" => Describe,
        "cluster_action" => ClusterAction,
        "describe_configs" => DescribeConfigs,
        "alter_configs" => AlterConfigs,
        "idempotent_write" => IdempotentWrite,
        "create_tokens" => CreateTokens,
        "describe_tokens" => DescribeTokens,
        _ => return None,
    })
}

fn operation_name(o: AclOperation) -> &'static str {
    use AclOperation::*;
    match o {
        All => "all",
        Read => "read",
        Write => "write",
        Create => "create",
        Delete => "delete",
        Alter => "alter",
        Describe => "describe",
        ClusterAction => "cluster_action",
        DescribeConfigs => "describe_configs",
        AlterConfigs => "alter_configs",
        IdempotentWrite => "idempotent_write",
        CreateTokens => "create_tokens",
        DescribeTokens => "describe_tokens",
    }
}

fn permission(name: &str) -> Option<Permission> {
    Some(match name {
        "allow" => Permission::Allow,
        "deny" => Permission::Deny,
        _ => return None,
    })
}

fn permission_name(p: Permission) -> &'static str {
    match p {
        Permission::Allow => "allow",
        Permission::Deny => "deny",
    }
}

/// The argument `key` read by `parse`, absent for `None`; a name it does not
/// know is an invalid argument that lists the names it takes.
fn named<T>(a: &Args<'_>, key: &str, names: &[&str], parse: fn(&str) -> Option<T>) -> Result<Option<T>, ToolError> {
    match a.opt_str(key)? {
        None => Ok(None),
        Some(s) => parse(s)
            .map(Some)
            .ok_or_else(|| ToolError::invalid(format!("{key:?} must be one of {}, not {s:?}", names.join(", ")))),
    }
}

/// The schema of the arguments that name an entry's fields after those of
/// `first`: the fields of an entry to make, or with `filter` those of a
/// filter, where a field left out matches any value.
pub(crate) fn props(first: Value, filter: bool) -> Value {
    let d = |entry: &str, any: &str| if filter { any.to_string() } else { entry.to_string() };
    let mut patterns: Vec<&str> = PATTERNS.to_vec();
    if filter {
        patterns.push("match");
    }
    let mut m = match first {
        Value::Object(m) => m,
        _ => serde_json::Map::new(),
    };
    m.insert(
        "resource_type".into(),
        json!({"type": "string", "enum": RESOURCE_TYPES,
               "description": d("What the entry protects; cluster is the tenant.", "Only entries for this resource type.")}),
    );
    m.insert(
        "resource_name".into(),
        json!({"type": "string",
               "description": d("The resource's name, a prefix with pattern prefixed, or * for every name of the type; \
                                 a cluster entry is named kafka-cluster.",
                                "Only entries with this resource name exactly (with pattern match: every entry that covers it).")}),
    );
    m.insert(
        "pattern".into(),
        json!({"type": "string", "enum": patterns,
               "description": d("How the name is read: literal (default) or prefixed.",
                                "Only entries with this pattern; match takes every literal, * or prefixed entry covering resource_name.")}),
    );
    m.insert(
        "principal".into(),
        json!({"type": "string",
               "description": d("Who: User:<name>, User:* for everyone, or Group:<name> for an identity provider group.",
                                "Only entries for this principal exactly.")}),
    );
    m.insert(
        "host".into(),
        json!({"type": "string",
               "description": d("The client address it applies to, or * (default) for any.", "Only entries for this host exactly.")}),
    );
    m.insert(
        "operation".into(),
        json!({"type": "string", "enum": OPERATIONS,
               "description": d("The operation; all covers every one.", "Only entries for this operation.")}),
    );
    m.insert(
        "permission".into(),
        json!({"type": "string", "enum": PERMISSIONS,
               "description": d("allow, or deny, which refuses even what a role allows.", "Only allow or only deny entries.")}),
    );
    Value::Object(m)
}

fn required<T>(v: Option<T>, key: &str) -> Result<T, ToolError> {
    v.ok_or_else(|| ToolError::invalid(format!("{key:?} is required")))
}

/// The entry the arguments name; `pattern` literal and `host` `*` when
/// left out.
pub(crate) fn entry(a: &Args<'_>) -> Result<Acl, ToolError> {
    Ok(Acl {
        resource_type: required(named(a, "resource_type", &RESOURCE_TYPES, resource_type)?, "resource_type")?,
        resource_name: a.str("resource_name")?.to_string(),
        pattern: named(a, "pattern", &PATTERNS, pattern)?.unwrap_or(PatternType::Literal),
        principal: a.str("principal")?.to_string(),
        host: a.opt_str("host")?.unwrap_or("*").to_string(),
        operation: required(named(a, "operation", &OPERATIONS, operation)?, "operation")?,
        permission: required(named(a, "permission", &PERMISSIONS, permission)?, "permission")?,
    })
}

/// The filter the arguments name; every field left out matches anything.
pub(crate) fn filter(a: &Args<'_>) -> Result<AclFilter, ToolError> {
    let matching = a.opt_str("pattern")? == Some("match");
    let pattern = if matching { None } else { named(a, "pattern", &PATTERNS, pattern)? };
    if matching && a.opt_str("resource_name")?.is_none() {
        return Err(ToolError::invalid("pattern match needs a resource_name to cover"));
    }
    Ok(AclFilter {
        resource_type: named(a, "resource_type", &RESOURCE_TYPES, resource_type)?,
        resource_name: a.opt_str("resource_name")?.map(str::to_string),
        pattern,
        matching,
        principal: a.opt_str("principal")?.map(str::to_string),
        host: a.opt_str("host")?.map(str::to_string),
        operation: named(a, "operation", &OPERATIONS, operation)?,
        permission: named(a, "permission", &PERMISSIONS, permission)?,
    })
}

/// An entry as the tools answer it.
pub(crate) fn json(acl: &Acl) -> Value {
    json!({
        "resource_type": resource_type_name(acl.resource_type),
        "resource_name": acl.resource_name,
        "pattern": pattern_name(acl.pattern),
        "principal": acl.principal,
        "host": acl.host,
        "operation": operation_name(acl.operation),
        "permission": permission_name(acl.permission),
    })
}

/// An entry in a few words, for the text of an answer.
pub(crate) fn describe(acl: &Acl) -> String {
    let name = match acl.pattern {
        PatternType::Literal => acl.resource_name.clone(),
        PatternType::Prefixed => format!("{}*", acl.resource_name),
    };
    format!(
        "{} {} {} on {} {name} from {}",
        permission_name(acl.permission),
        acl.principal,
        operation_name(acl.operation),
        resource_type_name(acl.resource_type),
        acl.host
    )
}
