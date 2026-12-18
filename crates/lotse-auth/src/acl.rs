//! Kafka's ACLs as a second authorization model next to role bindings.
//!
//! The semantics are those of Kafka's `AclAuthorizer`: an ACL names a
//! resource (a literal name, `*` for every name of its type, or a prefix), a
//! principal, a host, an operation and a permission; a matching deny wins
//! over any allow, and an allow on `All`, or on an operation that implies the
//! one asked for, allows it. Nothing here stores or enforces anything: the
//! metadata group keeps the set and the node asks [`Acls::decide`].

use std::collections::BTreeSet;

use crate::roles::Who;

/// The longest resource name or principal an ACL may hold, in bytes.
const MAX_FIELD_BYTES: usize = 4096;

/// The only name of a [`ResourceType::Cluster`] resource, as in Kafka.
pub const CLUSTER_NAME: &str = "kafka-cluster";

/// Defines a Kafka enum with its wire code in both directions.
macro_rules! coded {
    ($(#[$m:meta])* $name:ident { $($(#[$vm:meta])* $v:ident = $c:literal,)+ }) => {
        $(#[$m])*
        #[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
        pub enum $name { $($(#[$vm])* $v,)+ }

        impl $name {
            /// Kafka's code for this value.
            pub fn code(self) -> u8 {
                match self { $(Self::$v => $c,)+ }
            }

            /// The value of Kafka's code, if it is one this model has.
            pub fn from_code(code: u8) -> Option<Self> {
                match code { $($c => Some(Self::$v),)+ _ => None }
            }
        }
    };
}

coded! {
    /// What an ACL protects.
    ResourceType {
        /// A topic (a stream or queue).
        Topic = 2,
        /// A consumer group.
        Group = 3,
        /// The cluster, which for a listener is its tenant.
        Cluster = 4,
        /// A transactional id.
        TransactionalId = 5,
        /// A delegation token.
        DelegationToken = 6,
    }
}

coded! {
    /// How an ACL's resource name is read.
    PatternType {
        /// The name itself, or `*` for every name of the type.
        Literal = 3,
        /// Every name that starts with it.
        Prefixed = 4,
    }
}

coded! {
    /// What an ACL does with a request it covers.
    Permission {
        /// Refuse, whatever any allow says.
        Deny = 2,
        /// Allow.
        Allow = 3,
    }
}

coded! {
    /// An operation on a resource, with Kafka's numbers.
    AclOperation {
        /// Every operation.
        All = 2,
        /// Read.
        Read = 3,
        /// Write.
        Write = 4,
        /// Create.
        Create = 5,
        /// Delete.
        Delete = 6,
        /// Alter.
        Alter = 7,
        /// Describe.
        Describe = 8,
        /// Cluster action, for brokers.
        ClusterAction = 9,
        /// Describe configs.
        DescribeConfigs = 10,
        /// Alter configs.
        AlterConfigs = 11,
        /// Idempotent write.
        IdempotentWrite = 12,
        /// Create delegation tokens.
        CreateTokens = 13,
        /// Describe delegation tokens.
        DescribeTokens = 14,
    }
}

impl AclOperation {
    /// Whether an allow on `self` also allows `asked`: itself, `All`, and
    /// what Kafka lets an operation imply (Read, Write, Delete and Alter
    /// imply Describe, AlterConfigs implies DescribeConfigs).
    fn allows(self, asked: Self) -> bool {
        use AclOperation::*;
        self == asked
            || self == All
            || (asked == Describe && matches!(self, Read | Write | Delete | Alter))
            || (asked == DescribeConfigs && self == AlterConfigs)
    }

    /// Whether a deny on `self` refuses `asked`. Kafka's deny covers only the
    /// operation itself and `All`: a deny on Read leaves Describe alone.
    fn denies(self, asked: Self) -> bool {
        self == asked || self == Self::All
    }
}

/// One ACL entry.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
pub struct Acl {
    /// What kind of resource it protects.
    pub resource_type: ResourceType,
    /// The resource's name, a prefix or `*`.
    pub resource_name: String,
    /// How the name is read.
    pub pattern: PatternType,
    /// `User:<name>`, `User:*` or `Group:<name>`.
    pub principal: String,
    /// An address or `*`.
    pub host: String,
    /// The operation.
    pub operation: AclOperation,
    /// Allow or deny.
    pub permission: Permission,
}

impl Acl {
    /// Whether the entry may be stored: a Cluster resource is named
    /// [`CLUSTER_NAME`], and names and principals are not empty, at most
    /// 4,096 bytes, and a principal starts with `User:` or `Group:` and names
    /// someone after it. `Group:*` is refused: it is no wildcard and would
    /// never match, so a deny stored with it would protect nothing.
    pub fn is_valid(&self) -> bool {
        let name_ok = !self.resource_name.is_empty()
            && self.resource_name.len() <= MAX_FIELD_BYTES
            && (self.resource_type != ResourceType::Cluster || self.resource_name == CLUSTER_NAME);
        let principal_ok = self.principal.len() <= MAX_FIELD_BYTES
            && ["User:", "Group:"].iter().any(|p| self.principal.strip_prefix(p).is_some_and(|rest| !rest.is_empty()))
            && self.principal != "Group:*";
        name_ok && principal_ok
    }

    /// Whether this entry's principal is `who`.
    fn is_for(&self, who: &Who<'_>) -> bool {
        if let Some(user) = self.principal.strip_prefix("User:") {
            user == "*" || user == who.name
        } else if let Some(group) = self.principal.strip_prefix("Group:") {
            who.groups.iter().any(|g| g == group)
        } else {
            false
        }
    }

    /// Whether this entry is for `who` from `host` on resources of type
    /// `resource`.
    fn applies(&self, who: &Who<'_>, host: &str, resource: ResourceType) -> bool {
        self.resource_type == resource && self.is_for(who) && (self.host == "*" || self.host == host)
    }

    /// Whether this entry's resource covers `name`.
    fn covers(&self, name: &str) -> bool {
        match self.pattern {
            PatternType::Literal => self.resource_name == "*" || self.resource_name == name,
            PatternType::Prefixed => name.starts_with(&self.resource_name),
        }
    }
}

/// What the ACLs say about one request.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Decision {
    /// A matching allow covers it and no deny does.
    Allowed,
    /// A matching deny covers it.
    Denied,
    /// No ACL speaks to it; roles decide.
    NoMatch,
}

/// A tenant's ACLs.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Acls {
    /// The entries.
    pub acls: BTreeSet<Acl>,
}

impl Acls {
    /// Kafka's `AclAuthorizer.authorize` over these entries: denies first,
    /// then allows. `host` is the address the request came from.
    pub fn decide(&self, who: &Who<'_>, host: &str, op: AclOperation, resource: ResourceType, name: &str) -> Decision {
        if self.denying(who, host, op, resource, name).is_some() {
            return Decision::Denied;
        }
        let allowed = self
            .acls
            .iter()
            .filter(|a| a.applies(who, host, resource))
            .any(|a| a.covers(name) && a.permission == Permission::Allow && a.operation.allows(op));
        if allowed { Decision::Allowed } else { Decision::NoMatch }
    }

    /// The deny that refuses `op` on `name`, if one does: what a refusal
    /// names in the audit log.
    pub fn denying(
        &self,
        who: &Who<'_>,
        host: &str,
        op: AclOperation,
        resource: ResourceType,
        name: &str,
    ) -> Option<&Acl> {
        self.acls
            .iter()
            .filter(|a| a.applies(who, host, resource))
            .find(|a| a.covers(name) && a.permission == Permission::Deny && a.operation.denies(op))
    }

    /// Kafka's `authorizeByResourceType`: whether some allow for `op` (or
    /// `All`) on a resource of type `resource` is left that no deny covers
    /// whole. A literal `*` deny refuses every name; a literal allow is taken
    /// away by a literal deny of the same name or a prefixed deny it starts
    /// with, a prefixed allow by a prefixed deny it starts with. Kafka asks
    /// it where a request needs the operation on some resource of a type, as
    /// `InitProducerId` without a transactional id needs `Write` on some
    /// topic. Unlike [`Acls::decide`], nothing an operation implies counts.
    pub fn allows_any(&self, who: &Who<'_>, host: &str, op: AclOperation, resource: ResourceType) -> bool {
        let mut allows: Vec<&Acl> = Vec::new();
        let (mut denied_literals, mut denied_prefixes) = (BTreeSet::new(), BTreeSet::new());
        for a in self
            .acls
            .iter()
            .filter(|a| a.applies(who, host, resource))
            .filter(|a| a.operation == op || a.operation == AclOperation::All)
        {
            match (a.permission, a.pattern) {
                (Permission::Deny, PatternType::Literal) if a.resource_name == "*" => return false,
                (Permission::Deny, PatternType::Literal) => {
                    denied_literals.insert(a.resource_name.as_str());
                }
                (Permission::Deny, PatternType::Prefixed) => {
                    denied_prefixes.insert(a.resource_name.as_str());
                }
                (Permission::Allow, _) => allows.push(a),
            }
        }
        let wildcard = allows.iter().any(|a| a.pattern == PatternType::Literal && a.resource_name == "*");
        wildcard
            || allows.iter().any(|a| {
                let name = a.resource_name.as_str();
                let literal_denied = a.pattern == PatternType::Literal && denied_literals.contains(name);
                !literal_denied && !denied_prefixes.iter().any(|p| name.starts_with(p))
            })
    }
}

/// Which ACLs a describe or delete asks for: a `None` matches anything.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct AclFilter {
    /// The resource type.
    pub resource_type: Option<ResourceType>,
    /// The resource name, exactly (or, with `matching`, the name to cover).
    pub resource_name: Option<String>,
    /// The pattern type; ignored with `matching`.
    pub pattern: Option<PatternType>,
    /// Kafka's `Match` pattern filter: take every literal, `*` or prefixed
    /// ACL that covers `resource_name`.
    pub matching: bool,
    /// The principal, exactly.
    pub principal: Option<String>,
    /// The host, exactly.
    pub host: Option<String>,
    /// The operation.
    pub operation: Option<AclOperation>,
    /// The permission.
    pub permission: Option<Permission>,
}

impl AclFilter {
    /// Whether `acl` is one the filter asks for.
    pub fn matches(&self, acl: &Acl) -> bool {
        let name_ok = match (&self.resource_name, self.matching) {
            (None, _) => true,
            (Some(name), true) => acl.covers(name),
            (Some(name), false) => *name == acl.resource_name,
        };
        let pattern_ok = self.matching || self.pattern.is_none_or(|p| p == acl.pattern);
        self.resource_type.is_none_or(|t| t == acl.resource_type)
            && name_ok
            && pattern_ok
            && self.principal.as_ref().is_none_or(|p| *p == acl.principal)
            && self.host.as_ref().is_none_or(|h| *h == acl.host)
            && self.operation.is_none_or(|o| o == acl.operation)
            && self.permission.is_none_or(|p| p == acl.permission)
    }
}
