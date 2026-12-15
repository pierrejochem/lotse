//! Kafka ACLs between the console's rows and the cluster's entries
//! (ADR 0156): every code by a lower-case name, as `lotse mcp` writes them.

use lotse_auth::acl::{Acl, AclFilter, AclOperation, PatternType, Permission, ResourceType};

use crate::error::{ApiError, ApiResult};
use crate::model::AclRow;

/// The names of the resource types.
pub const RESOURCE_TYPES: [(&str, ResourceType); 5] = [
    ("topic", ResourceType::Topic),
    ("group", ResourceType::Group),
    ("cluster", ResourceType::Cluster),
    ("transactional_id", ResourceType::TransactionalId),
    ("delegation_token", ResourceType::DelegationToken),
];

/// The names of the pattern types.
pub const PATTERNS: [(&str, PatternType); 2] = [("literal", PatternType::Literal), ("prefixed", PatternType::Prefixed)];

/// The names of the operations.
pub const OPERATIONS: [(&str, AclOperation); 13] = [
    ("all", AclOperation::All),
    ("read", AclOperation::Read),
    ("write", AclOperation::Write),
    ("create", AclOperation::Create),
    ("delete", AclOperation::Delete),
    ("alter", AclOperation::Alter),
    ("describe", AclOperation::Describe),
    ("cluster_action", AclOperation::ClusterAction),
    ("describe_configs", AclOperation::DescribeConfigs),
    ("alter_configs", AclOperation::AlterConfigs),
    ("idempotent_write", AclOperation::IdempotentWrite),
    ("create_tokens", AclOperation::CreateTokens),
    ("describe_tokens", AclOperation::DescribeTokens),
];

/// The names of the permissions.
pub const PERMISSIONS: [(&str, Permission); 2] = [("allow", Permission::Allow), ("deny", Permission::Deny)];

fn parse<T: Copy>(field: &str, value: &str, names: &[(&str, T)]) -> ApiResult<T> {
    names.iter().find(|(n, _)| *n == value).map(|(_, v)| *v).ok_or_else(|| {
        let all: Vec<&str> = names.iter().map(|(n, _)| *n).collect();
        ApiError::BadRequest(format!("The {field} must be one of {}, not \"{value}\".", all.join(", ")))
    })
}

fn name<T: Copy + PartialEq>(value: T, names: &[(&'static str, T)]) -> &'static str {
    names.iter().find(|(_, v)| *v == value).map_or("", |(n, _)| n)
}

/// The cluster's entry for `row`; a name the cluster does not know is a bad
/// request that lists the names it takes. Whether the entry may be stored
/// (`Acl::is_valid`) is the cluster's to say.
pub fn entry(row: &AclRow) -> ApiResult<Acl> {
    Ok(Acl {
        resource_type: parse("resource type", &row.resource_type, &RESOURCE_TYPES)?,
        resource_name: row.resource_name.clone(),
        pattern: parse("pattern", &row.pattern, &PATTERNS)?,
        principal: row.principal.clone(),
        host: row.host.clone(),
        operation: parse("operation", &row.operation, &OPERATIONS)?,
        permission: parse("permission", &row.permission, &PERMISSIONS)?,
    })
}

/// The row of the cluster's entry.
pub fn row(acl: &Acl) -> AclRow {
    AclRow {
        resource_type: name(acl.resource_type, &RESOURCE_TYPES).into(),
        resource_name: acl.resource_name.clone(),
        pattern: name(acl.pattern, &PATTERNS).into(),
        principal: acl.principal.clone(),
        host: acl.host.clone(),
        operation: name(acl.operation, &OPERATIONS).into(),
        permission: name(acl.permission, &PERMISSIONS).into(),
    }
}

/// The filter that matches `acl` and nothing else: every field given, the
/// name and pattern literally (never Kafka's `match`). A tenant's entries
/// are a set, so it names at most one; a delete through it is never wider
/// than the row the user chose.
pub fn exactly(acl: &Acl) -> AclFilter {
    AclFilter {
        resource_type: Some(acl.resource_type),
        resource_name: Some(acl.resource_name.clone()),
        pattern: Some(acl.pattern),
        matching: false,
        principal: Some(acl.principal.clone()),
        host: Some(acl.host.clone()),
        operation: Some(acl.operation),
        permission: Some(acl.permission),
    }
}

/// `allow read on topic orders* for User:alice`, for the messages: a
/// prefix ends in `*`, a host other than any is named.
pub fn text(row: &AclRow) -> String {
    let star = if row.pattern == "prefixed" { "*" } else { "" };
    let kind = row.resource_type.replace('_', " ");
    let mut s = format!(
        "{} {} on {kind} {}{star} for {}",
        row.permission,
        row.operation.replace('_', " "),
        row.resource_name,
        row.principal
    );
    if row.host != "*" {
        s += &format!(" from {}", row.host);
    }
    s
}

#[cfg(test)]
mod tests;
