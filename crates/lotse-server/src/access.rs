//! Who may do what on this node: the role bindings and tenants the metadata
//! group applied, the configured ones, and which request needs which role.
//!
//! Every check uses the node's applied state: a binding added or removed
//! takes effect on a node once it applies the metadata group.

use std::collections::{BTreeMap, BTreeSet};

use lotse_auth::acl::{Acl, AclOperation, Acls, Decision, PatternType, Permission, ResourceType};
use lotse_auth::roles::{Grants, Operation, Role, RoleBinding, Subject, Who};
use lotse_proto::{Request, config_source};

use crate::auth::{AuthConfig, Principal};
use crate::metadata::MetadataState;

/// The tenant configured resources belong to unless the configuration
/// names another; it always exists.
pub use lotse_proto::DEFAULT_TENANT;

/// Whether `name` is the offsets stream of `tenant` as native clients know it (ADR 0169).
fn is_offsets_stream(name: &str, tenant: &str) -> bool {
    name.strip_prefix(crate::offsets_topic::PREFIX).and_then(|rest| rest.strip_prefix('.')) == Some(tenant)
}

/// What the access checks consult.
#[derive(Debug, Clone, Default)]
pub(crate) struct Access {
    /// Bindings from the configuration (bootstrap admins) and the metadata
    /// group.
    pub(crate) grants: Grants,
    /// Those from the configuration.
    pub(crate) configured: BTreeSet<RoleBinding>,
    /// Every tenant and where it comes from ([`config_source`]).
    pub(crate) tenants: BTreeMap<String, u8>,
    /// Every resource: its name and tenant.
    pub(crate) resources: BTreeMap<u64, (String, String)>,
    /// The incarnation of each tenant that has one other than 0 (ADR 0069).
    pub(crate) incarnations: BTreeMap<String, u64>,
    /// Tenants deleted at runtime, with the incarnation they had.
    pub(crate) gone: BTreeMap<String, u64>,
    /// The broker's offsets streams (ADR 0169), which no client writes, changes or deletes.
    pub(crate) offsets: BTreeSet<u64>,
    /// What each tenant's Kafka requests see, where its offsets stream has Kafka's name (ADR 0169).
    pub(crate) kafka_names: BTreeMap<String, std::sync::Arc<crate::client::KafkaNames>>,
    /// Whether peers prove who they are: without it a node is anonymous.
    pub(crate) verifies_peers: bool,
    /// Each tenant's Kafka ACLs (ADR 0156).
    pub(crate) acls: BTreeMap<String, Acls>,
}

/// Why a request was refused: the reason for the client, and the ACL that
/// denied it when one did, for the audit log (ADR 0156).
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Denial {
    /// What the client is told.
    pub(crate) why: String,
    /// The deny that refused it, if an ACL did.
    pub(crate) acl: Option<Acl>,
}

impl From<String> for Denial {
    fn from(why: String) -> Denial {
        Denial { why, acl: None }
    }
}

impl From<&str> for Denial {
    fn from(why: &str) -> Denial {
        Denial { why: why.into(), acl: None }
    }
}

/// The name Kafka gives a client that did not sign in: ACLs see an
/// anonymous principal as `User:ANONYMOUS`, as Kafka does.
const ANONYMOUS: &str = "ANONYMOUS";

/// The principal as ACLs see it; a broker node is subject to none.
fn acl_who(p: &Principal) -> Option<Who<'_>> {
    match p {
        Principal::Anonymous => Some(Who { name: ANONYMOUS, groups: &[] }),
        Principal::Node(_) => None,
        Principal::User { name, groups } => Some(Who { name, groups }),
    }
}

/// The host an ACL names for a connection from `peer`: its address without
/// the port, an IPv6 address without brackets, as Kafka writes it.
pub(crate) fn acl_host(peer: &str) -> &str {
    let host = crate::throttle::host(peer);
    host.strip_prefix('[').and_then(|h| h.strip_suffix(']')).unwrap_or(host)
}

/// The ACL operation a native request's role operation stands for on a
/// resource, where the request has no more exact one of its own (ADR 0156).
/// Cluster administration and the audit log are the roles' alone: no ACL
/// operation stands for them.
pub(crate) fn kafka_op(op: Operation) -> Option<AclOperation> {
    match op {
        Operation::Describe => Some(AclOperation::Describe),
        Operation::Read => Some(AclOperation::Read),
        Operation::Write => Some(AclOperation::Write),
        Operation::Admin => Some(AclOperation::Alter),
        Operation::ClusterAdmin | Operation::Audit => None,
    }
}

/// The role operation that allows a Kafka operation, for the role half of
/// [`Access::may_kafka`]; none for what only brokers or token owners do.
fn role_op(op: AclOperation) -> Option<Operation> {
    use AclOperation::*;
    match op {
        Read => Some(Operation::Read),
        Write | IdempotentWrite => Some(Operation::Write),
        Describe | DescribeConfigs => Some(Operation::Describe),
        All | Create | Delete | Alter | AlterConfigs => Some(Operation::Admin),
        ClusterAction | CreateTokens | DescribeTokens => None,
    }
}

impl Access {
    /// The view from the configuration and the applied metadata state.
    /// `configured` lists the configured resources by id and name.
    pub(crate) fn build(cfg: &AuthConfig, configured: &[(u64, String)], state: &MetadataState) -> Access {
        let configured_bindings: BTreeSet<RoleBinding> = cfg
            .admins
            .iter()
            .map(|a| RoleBinding {
                subject: Subject::User(a.clone()),
                role: Role::ClusterAdmin,
                tenant: String::new(),
                prefix: String::new(),
            })
            .collect();
        let mut tenants: BTreeMap<String, u8> = BTreeMap::new();
        for t in state.tenants.iter() {
            tenants.insert(t.clone(), config_source::DYNAMIC);
        }
        let configured_tenants = std::iter::once(DEFAULT_TENANT.to_string())
            .chain(cfg.tenants.iter().cloned())
            .chain(cfg.resource_tenants.values().cloned());
        for t in configured_tenants {
            tenants.insert(t, config_source::STATIC);
        }
        let mut resources = BTreeMap::new();
        for (id, name) in configured {
            let tenant = cfg.resource_tenants.get(name).cloned().unwrap_or_else(|| DEFAULT_TENANT.into());
            resources.insert(*id, (name.clone(), tenant));
        }
        for s in state.streams.values() {
            resources.insert(s.resource_id, (s.name.clone(), s.tenant.clone()));
        }
        for q in state.queues.values() {
            resources.insert(q.resource_id, (q.name.clone(), q.tenant.clone()));
        }
        for x in state.exchanges.values() {
            resources.insert(x.resource_id, (x.name.clone(), x.tenant.clone()));
        }
        let bindings = configured_bindings.iter().chain(state.bindings_of_roles.iter()).cloned().collect();
        // A configured tenant is always incarnation 0, whatever happened to
        // a runtime tenant of that name.
        let incarnation = |t: &String| state.incarnations.get(t).copied().unwrap_or(0);
        let incarnations = tenants
            .iter()
            .filter(|(t, source)| **source == config_source::DYNAMIC && incarnation(t) != 0)
            .map(|(t, _)| (t.clone(), incarnation(t)))
            .collect();
        let gone = state.deleted_tenants.iter().map(|t| (t.clone(), incarnation(t))).collect();
        Access {
            grants: Grants { bindings },
            configured: configured_bindings,
            tenants,
            resources,
            offsets: state.offsets_streams.clone(),
            verifies_peers: true,
            kafka_names: BTreeMap::new(),
            incarnations,
            gone,
            acls: state.acls.clone(),
        }
    }

    /// The incarnation of `tenant` (ADR 0069): 0 for a configured tenant and
    /// one created before incarnations.
    pub(crate) fn incarnation(&self, tenant: &str) -> u64 {
        self.incarnations.get(tenant).copied().unwrap_or(0)
    }

    /// Whether `p`, connected from `host`, may do `op` on the resource
    /// (stream, queue or exchange) called `name` in `tenant`: a role or an
    /// ACL on the topic allows it, and no ACL denies it (ADR 0156).
    pub(crate) fn may(&self, p: &Principal, host: &str, op: Operation, tenant: &str, name: &str) -> bool {
        self.may_acl(p, host, op, ResourceType::Topic, tenant, name)
    }

    /// Whether `p` from `host` may do the role operation `op` on the
    /// resource `name` of type `resource` in `tenant`: `false` when an ACL
    /// denies [`kafka_op`] of it, `true` when an ACL allows that or a role
    /// allows `op`. For [`ResourceType::Cluster`] the name is the tenant's.
    pub(crate) fn may_acl(
        &self,
        p: &Principal,
        host: &str,
        op: Operation,
        resource: ResourceType,
        tenant: &str,
        name: &str,
    ) -> bool {
        self.judge(p, host, Some(op), kafka_op(op), resource, tenant, name).is_ok()
    }

    /// Whether `p` from `host` may do the Kafka operation `op` on the
    /// resource `name` of type `resource` in `tenant`, as a Kafka request
    /// names it: the role half asks the role operation that stands for it
    /// (Create, Delete, Alter and AlterConfigs an admin's, DescribeConfigs a
    /// viewer's, IdempotentWrite a producer's).
    pub(crate) fn may_kafka(
        &self,
        p: &Principal,
        host: &str,
        op: AclOperation,
        resource: ResourceType,
        tenant: &str,
        name: &str,
    ) -> bool {
        self.judge_kafka(p, host, op, resource, tenant, name).is_ok()
    }

    /// [`Access::may_kafka`] with the reason for a refusal: the ACL that
    /// denies, if one does; `None` when nothing allows.
    pub(crate) fn judge_kafka(
        &self,
        p: &Principal,
        host: &str,
        op: AclOperation,
        resource: ResourceType,
        tenant: &str,
        name: &str,
    ) -> Result<(), Option<Acl>> {
        self.judge(p, host, role_op(op), Some(op), resource, tenant, name)
    }

    /// The one answer per resource: an ACL deny of `acl` refuses, naming
    /// itself; an ACL allow of it, or a role that allows `role`, allows;
    /// else refused. Only the tenant's own ACLs count. Roles judge the
    /// Cluster resource as the whole tenant.
    #[allow(clippy::too_many_arguments)]
    fn judge(
        &self,
        p: &Principal,
        host: &str,
        role: Option<Operation>,
        acl: Option<AclOperation>,
        resource: ResourceType,
        tenant: &str,
        name: &str,
    ) -> Result<(), Option<Acl>> {
        let (acl_name, role_name) = match resource {
            ResourceType::Cluster => (lotse_auth::acl::CLUSTER_NAME, ""),
            // An offsets stream is one topic to ACLs, by Kafka's name, whichever name a request knows it by.
            ResourceType::Topic if is_offsets_stream(name, tenant) => (crate::offsets_topic::PREFIX, name),
            _ => (name, name),
        };
        if let (Some(op), Some(who), Some(acls)) = (acl, acl_who(p), self.acls.get(tenant)) {
            if let Some(deny) = acls.denying(&who, host, op, resource, acl_name) {
                return Err(Some(deny.clone()));
            }
            if acls.decide(&who, host, op, resource, acl_name) == Decision::Allowed {
                return Ok(());
            }
        }
        match role {
            Some(op) if self.role_allows(p, op, tenant, role_name) => Ok(()),
            _ => Err(None),
        }
    }

    /// Whether a role of `p` allows `op` on the resource called `name` in
    /// `tenant`, whatever any Kafka ACL says: what every administrative
    /// check asks (cluster administration, users, tenants, role bindings,
    /// ACLs, limits, quotas, the audit log), since an ACL never makes an
    /// admin (ADR 0156).
    pub(crate) fn role_allows(&self, p: &Principal, op: Operation, tenant: &str, name: &str) -> bool {
        match p {
            Principal::Anonymous => true,
            // Its marker client looks up leaders; nothing else gets past
            // `check`.
            Principal::Node(_) => op == Operation::Describe,
            Principal::User { name: user, groups } => self.grants.allows(&Who { name: user, groups }, op, tenant, name),
        }
    }

    /// Whether `p` from `host` may do `op` on resource `id`. A resource this
    /// node does not know is let through: the request then fails as
    /// unknown, the same for everyone.
    pub(crate) fn may_on(&self, p: &Principal, host: &str, op: Operation, id: u64) -> bool {
        match self.resources.get(&id) {
            Some((name, tenant)) => self.may(p, host, op, tenant, name),
            None => true,
        }
    }

    /// Whether `p` from `host` may get a producer id without a transactional
    /// id from a Kafka listener of `tenant`, as Kafka's `InitProducerId`
    /// asks: `IdempotentWrite` on the Cluster resource, or `Write` on some
    /// topic by Kafka's `authorizeByResourceType`, where each role binding
    /// that writes under a prefix counts as an allow of that prefix.
    pub(crate) fn may_idempotent(&self, p: &Principal, host: &str, tenant: &str) -> bool {
        if self.may_kafka(p, host, AclOperation::IdempotentWrite, ResourceType::Cluster, tenant, "") {
            return true;
        }
        let Some(who) = acl_who(p) else { return false };
        let mut acls = self.acls.get(tenant).cloned().unwrap_or_default();
        let prefixes: Vec<String> = match p {
            Principal::User { name, groups } => self
                .grants
                .of(&Who { name, groups })
                .filter_map(|b| {
                    if b.role.cluster_wide() {
                        Some(String::new())
                    } else {
                        (b.tenant == tenant).then(|| b.prefix.clone())
                    }
                })
                .collect(),
            _ => vec![String::new()],
        };
        for prefix in prefixes.into_iter().filter(|prefix| self.role_allows(p, Operation::Write, tenant, prefix)) {
            let (resource_name, pattern) = if prefix.is_empty() {
                ("*".to_string(), PatternType::Literal)
            } else {
                (prefix, PatternType::Prefixed)
            };
            acls.acls.insert(Acl {
                resource_type: ResourceType::Topic,
                resource_name,
                pattern,
                principal: format!("User:{}", who.name),
                host: "*".into(),
                operation: AclOperation::Write,
                permission: Permission::Allow,
            });
        }
        acls.allows_any(&who, host, AclOperation::Write, ResourceType::Topic)
    }

    /// Whether `p` may administer the cluster (users, tenants, bindings).
    /// By role alone (ADR 0156).
    pub(crate) fn cluster_admin(&self, p: &Principal) -> bool {
        self.role_allows(p, Operation::ClusterAdmin, "", "")
    }

    /// Whether `p` may see what belongs to the whole cluster: its own
    /// groups and their metrics.
    pub(crate) fn sees_cluster(&self, p: &Principal) -> bool {
        match p {
            Principal::Anonymous => true,
            Principal::Node(_) => false,
            Principal::User { name, groups } => self.grants.sees_cluster(&Who { name, groups }),
        }
    }

    /// Whether `p` reads the whole audit log and the cluster's users,
    /// bindings and certificates: a cluster admin or auditor (ADR 0149).
    pub(crate) fn audits_cluster(&self, p: &Principal) -> bool {
        match p {
            Principal::Anonymous => true,
            Principal::Node(_) => false,
            Principal::User { name, groups } => self.grants.audits_cluster(&Who { name, groups }),
        }
    }

    /// Whether `p` may see that `tenant` exists.
    pub(crate) fn knows_tenant(&self, p: &Principal, tenant: &str) -> bool {
        match p {
            Principal::Anonymous => true,
            Principal::Node(_) => false,
            Principal::User { name, groups } => self.grants.knows_tenant(&Who { name, groups }, tenant),
        }
    }

    /// Whether `p`, connected from `host`, may send `req` at all; `Err`
    /// says why not. Requests that return many resources (`Metadata`,
    /// `DescribeMetrics`, `DescribeTenants`) are let through and filtered
    /// when answered.
    pub(crate) fn check(&self, p: &Principal, host: &str, req: &Request) -> Result<(), String> {
        self.check_detail(p, host, req).map_err(|d| d.why)
    }

    /// The ACL that refused `req`, if an ACL did: what the audit log names
    /// with the denial (ADR 0156).
    pub(crate) fn refusing_acl(&self, p: &Principal, host: &str, req: &Request) -> Option<Acl> {
        self.check_detail(p, host, req).err().and_then(|d| d.acl)
    }

    /// [`Access::check`], with the ACL that refused.
    pub(crate) fn check_detail(&self, p: &Principal, host: &str, req: &Request) -> Result<(), Denial> {
        if let Some(gate) = self.gate(p, req) {
            return gate.map_err(Denial::from);
        }
        if let Some(why) = self.offsets_change(p, req) {
            return Err(why.into());
        }
        match (p, self.checks(p, host, req)) {
            // Without authentication everything is allowed but what a Kafka
            // ACL denies, as Kafka's `User:ANONYMOUS`.
            (Principal::Anonymous, Err(d)) if d.acl.is_none() => Ok(()),
            (_, checked) => checked,
        }
    }

    /// Why `req` is refused whoever sends it: it writes, changes or deletes an offsets stream (ADR 0169). The
    /// broker writes those itself, as a node, which without proven peers is anonymous.
    fn offsets_change(&self, p: &Principal, req: &Request) -> Option<String> {
        let node = matches!(p, Principal::Node(_)) || (*p == Principal::Anonymous && !self.verifies_peers);
        // The broker's own producer names: whoever took one could stop it writing.
        if let Request::InitProducer(r) = req
            && !node
            && r.txn_id.as_deref().is_some_and(|id| id.starts_with(crate::offsets_topic::PREFIX))
        {
            return Some("names that start with __consumer_offsets are the broker's own (ADR 0169)".into());
        }
        let mut ids: Box<dyn Iterator<Item = u64> + '_> = match req {
            Request::Produce(r) if !node => Box::new(r.resources.iter().map(|x| x.resource_id)),
            Request::DeleteRecords(r) => Box::new(r.resources.iter().map(|x| x.resource_id)),
            Request::AddPartitionsToTxn(r) => Box::new(r.resources.iter().map(|x| x.resource_id)),
            Request::DeleteResource(r) => Box::new(std::iter::once(r.resource_id)),
            Request::AlterConfigs(r) => Box::new(std::iter::once(r.resource_id)),
            Request::CreatePartitions(r) => Box::new(std::iter::once(r.resource_id)),
            _ => return None,
        };
        let id = ids.find(|id| self.offsets.contains(id))?;
        let name = self.resources.get(&id).map_or("the offsets stream", |(n, _)| n.as_str());
        Some(format!("{name} is written and managed by the broker alone (ADR 0169)"))
    }

    /// The checks of `req` for a principal past [`Access::gate`].
    fn checks(&self, p: &Principal, host: &str, req: &Request) -> Result<(), Denial> {
        use Operation::*;
        // Each resource with the role operation and the ACL operation its
        // request needs: the ACL operation Kafka checks for the request of
        // the same kind (ADR 0156).
        let on = |role: Operation, acl: AclOperation, ids: &mut dyn Iterator<Item = u64>| -> Result<(), Denial> {
            for id in ids {
                let Some((name, tenant)) = self.resources.get(&id) else { continue };
                self.judge(p, host, Some(role), Some(acl), ResourceType::Topic, tenant, name)
                    .map_err(|acl| self.denial(p, acl, verb(role), name, tenant))?;
            }
            Ok(())
        };
        let topics = |op: Operation, ids: &mut dyn Iterator<Item = u64>| {
            on(op, kafka_op(op).expect("a resource operation"), ids)
        };
        let admin =
            || if self.cluster_admin(p) { Ok(()) } else { Err(Denial::from(format!("{p} is not a cluster admin"))) };
        // A transactional id is the producer's and a group id the
        // consumer's, in the tenant the request names, with the binding's
        // prefix matched against the id (ADR 0062).
        let txn = |tenant: &str, id: &str| {
            self.id(p, host, (Write, AclOperation::Write), ResourceType::TransactionalId, tenant, id)
        };
        let group =
            |acl: AclOperation, tenant: &str, id: &str| self.id(p, host, (Read, acl), ResourceType::Group, tenant, id);
        match req {
            Request::Produce(r) => {
                if let Some(id) = &r.txn_id {
                    txn(&r.tenant, id)?;
                }
                topics(Write, &mut r.resources.iter().map(|x| x.resource_id))
            }
            Request::Fetch(r) => topics(Read, &mut r.resources.iter().map(|x| x.resource_id)),
            // Only nodes, and they were let through above.
            Request::AppendAudit(_) => Err("only broker nodes write to the audit log".into()),
            Request::Forward(_) => Err("only broker nodes forward admin writes".into()),
            // The queues a message routes to are checked when it is routed:
            // the roles must allow each of them too (ADR 0079).
            Request::Publish(r) => topics(Write, &mut r.entries.iter().map(|e| e.exchange_id)),
            // Kafka's ListOffsets needs Describe on the topic.
            Request::ListOffsets(r) => on(Read, AclOperation::Describe, &mut r.resources.iter().map(|x| x.resource_id)),
            Request::AddPartitionsToTxn(r) => {
                txn(&r.tenant, &r.txn_id)?;
                topics(Write, &mut r.resources.iter().map(|x| x.resource_id))
            }
            // A plain producer id grants nothing by itself: writing needs
            // the role per resource.
            Request::InitProducer(r) => match &r.txn_id {
                Some(id) => txn(&r.tenant, id),
                None => Ok(()),
            },
            Request::EndTxn(r) => txn(&r.tenant, &r.txn_id),
            Request::Subscribe(r) => topics(Read, &mut std::iter::once(r.queue_id)),
            // In a transaction, the transactional id is the consumer's too
            // (ADR 0075).
            Request::Ack(r) => {
                if let Some(id) = &r.txn_id {
                    txn(&r.tenant, id)?;
                }
                topics(Read, &mut std::iter::once(r.queue_id))
            }
            Request::Nack(r) => topics(Read, &mut std::iter::once(r.queue_id)),
            // Only ever about the connection's own subscriptions.
            Request::Credit(_) | Request::Unsubscribe(_) => Ok(()),
            Request::GroupHeartbeat(r) => {
                group(AclOperation::Read, &r.tenant, &r.group_id)?;
                let subscribed = r.subscribed.iter().flatten().copied();
                let owned = r.owned.iter().flatten().map(|t| t.resource_id);
                topics(Read, &mut subscribed.chain(owned))
            }
            Request::CommitOffsets(r) => {
                group(AclOperation::Read, &r.tenant, &r.group_id)?;
                topics(Read, &mut r.resources.iter().map(|x| x.resource_id))
            }
            Request::AddOffsetsToTxn(r) => {
                txn(&r.tenant, &r.txn_id)?;
                group(AclOperation::Read, &r.tenant, &r.group_id)?;
                topics(Read, &mut r.resources.iter().map(|x| x.resource_id))
            }
            // Kafka's OffsetFetch needs Describe on the group and its topics.
            Request::OffsetFetch(r) => {
                group(AclOperation::Describe, &r.tenant, &r.group_id)?;
                on(Read, AclOperation::Describe, &mut r.resources.iter().map(|x| x.resource_id))
            }
            // Kafka authorizes deleting a group with DELETE on it; a role maps it to the consumer role on the group
            // (ADR 0154): who may use a group may also clean it up once it is empty. Every group named, all or
            // nothing.
            Request::DeleteGroups(r) => {
                r.group_ids.iter().try_for_each(|id| group(AclOperation::Delete, &r.tenant, id))
            }
            // Kafka's OffsetDelete: DELETE on the group, READ on each topic.
            Request::DeleteOffsets(r) => {
                group(AclOperation::Delete, &r.tenant, &r.group_id)?;
                topics(Read, &mut r.resources.iter().map(|x| x.resource_id))
            }
            // A group's configs as a topic's (ADR 0156's table): Kafka's IncrementalAlterConfigs for a group needs
            // ALTER_CONFIGS on it, which of the roles the tenant admin's on the group's name grants; its
            // DescribeConfigs needs DESCRIBE_CONFIGS, which every role that sees the group grants (the consumer's
            // and the viewer's among them). A describe names every group, all or nothing.
            Request::AlterGroupConfigs(r) => {
                self.id(p, host, (Admin, AclOperation::AlterConfigs), ResourceType::Group, &r.tenant, &r.group)
            }
            Request::DescribeGroupConfigs(r) => r.groups.iter().try_for_each(|g| {
                self.id(p, host, (Describe, AclOperation::DescribeConfigs), ResourceType::Group, &r.tenant, g)
            }),
            Request::CreateStream(r) => self.create(p, host, &r.tenant, &r.name),
            Request::CreateQueue(r) => self.create(p, host, &r.tenant, &r.name),
            Request::DeclareExchange(r) => self.create(p, host, &r.tenant, &r.name),
            Request::Bind(r) | Request::Unbind(r) => topics(Admin, &mut [r.exchange_id, r.queue_id].into_iter()),
            Request::DeleteResource(r) => on(Admin, AclOperation::Delete, &mut std::iter::once(r.resource_id)),
            // Destructive or moving: the tenant's admins (ADR 0064). A purge
            // deletes records, as Kafka's DeleteRecords does.
            Request::PurgeQueue(r) => on(Admin, AclOperation::Delete, &mut std::iter::once(r.queue_id)),
            // Kafka's DeleteRecords needs DELETE on the topic (ADR 0161); of
            // the roles, deleting records is the tenant admins', as a purge.
            Request::DeleteRecords(r) => {
                on(Admin, AclOperation::Delete, &mut r.resources.iter().map(|x| x.resource_id))
            }
            Request::Requeue(r) => topics(Admin, &mut std::iter::once(r.queue_id)),
            Request::AlterConfigs(r) => on(Admin, AclOperation::AlterConfigs, &mut std::iter::once(r.resource_id)),
            Request::CreatePartitions(r) => topics(Admin, &mut std::iter::once(r.resource_id)),
            Request::DescribeConfigs(r) => {
                on(Describe, AclOperation::DescribeConfigs, &mut r.resource_ids.iter().copied())
            }
            // Filtered when answered: the whole list for who sees the
            // cluster, a user's own sessions otherwise (ADR 0121).
            Request::DescribeMetrics(_) | Request::DescribeTenants(_) | Request::DescribeSessions(_) => Ok(()),
            // An auditor reads who exists, who may do what and which
            // certificates are out, as a cluster admin does (ADR 0149).
            Request::DescribeUsers(_) | Request::DescribeRoleBindings(_) | Request::DescribeCertificates(_) => {
                if self.audits_cluster(p) {
                    Ok(())
                } else {
                    Err(format!("{p} is neither a cluster admin nor a cluster auditor").into())
                }
            }
            Request::AlterUser(_)
            | Request::CreateTenant(_)
            | Request::DeleteTenant(_)
            | Request::AlterRoleBindings(_)
            | Request::AddNode(_)
            | Request::RemoveNode(_)
            | Request::MoveLeader(_)
            | Request::ReassignPartition(_)
            | Request::RevokeSessions(_)
            | Request::RevokeCertificate(_)
            | Request::RecordCertificate(_)
            | Request::AlterUpgrade(_) => admin(),
            // A token acts as a user (ADR 0133): any user creates, lists and
            // revokes their own, and the handler checks the owner, which
            // only the metadata state knows for a revoke; a cluster admin
            // acts for anyone, and a cluster viewer lists all.
            Request::CreateToken(_) | Request::DescribeTokens(_) | Request::RevokeToken(_) => match p {
                Principal::User { .. } => Ok(()),
                _ => admin(),
            },
            // Storage limits (ADR 0147): a tenant's own limit is a cluster
            // admin's; a prefix limit also a tenant admin's under their
            // binding. Judged here on any node, so a refusal does not wait
            // for the metadata leader; whether a cluster admin set the
            // limit only the metadata state knows, so the handler judges
            // that. Anyone lists what they may see. By role alone: an ACL
            // never makes an admin (ADR 0156).
            Request::AlterQuota(r) if r.prefix.is_empty() => admin(),
            Request::AlterQuota(r) => {
                if self.cluster_admin(p) || self.role_allows(p, Admin, &r.tenant, &r.prefix) {
                    Ok(())
                } else {
                    Err(format!("{p} has no role that allows a limit on {:?} in tenant {}", r.prefix, r.tenant).into())
                }
            }
            Request::DescribeQuotas(_) => match p {
                Principal::User { .. } => Ok(()),
                _ => admin(),
            },
            // Rates and connection limits (ADR 0148): a tenant's own rate
            // and every connection limit are a cluster admin's; a user's or
            // group's rate also an admin's of the whole tenant, by role
            // alone. Whether a cluster admin set a rate only the metadata
            // state knows, so the handler judges that. Anyone lists what
            // concerns them.
            Request::AlterRate(r) if r.subject.is_none() => admin(),
            Request::AlterRate(r) => {
                if self.cluster_admin(p) || self.role_allows(p, Admin, &r.tenant, "") {
                    Ok(())
                } else {
                    Err(format!("{p} has no role that allows rates in tenant {}", r.tenant).into())
                }
            }
            Request::AlterConnectionLimit(_) => admin(),
            // Kafka ACLs (ADR 0156): a tenant's are managed by an admin of the
            // whole tenant or a cluster admin, by role only; describing them
            // too, since they say who may do what.
            Request::CreateAcls(r) => self.manages_acls(p, &r.tenant).map_err(Denial::from),
            Request::DescribeAcls(r) => self.manages_acls(p, &r.tenant).map_err(Denial::from),
            Request::DeleteAcls(r) => self.manages_acls(p, &r.tenant).map_err(Denial::from),
            Request::DescribeLimits(_) => match p {
                Principal::User { .. } => Ok(()),
                _ => admin(),
            },
            // Filtered when answered: everything for a cluster admin or
            // auditor, a whole tenant's events for its admins (ADR 0149).
            Request::DescribeAudit(_) => match p {
                Principal::User { .. } => Ok(()),
                _ => admin(),
            },
            // A user asks in their own name and sees their own requests; a
            // cluster admin asks for anyone and sees all (ADR 0119).
            Request::RequestCertificate(r) => match p {
                Principal::User { name, .. } if !self.cluster_admin(p) => {
                    if r.principal == *name {
                        Ok(())
                    } else {
                        Err(format!(
                            "{p} may ask for a certificate only in their own name, {name:?}; a cluster admin asks for others"
                        )
                        .into())
                    }
                }
                _ => admin(),
            },
            Request::DescribeCertificateRequests(_) => match p {
                Principal::User { .. } => Ok(()),
                _ => admin(),
            },
            // A user renews the certificate the connection was made with;
            // the handler checks that it was (ADR 0123).
            Request::RenewCertificate(_) => match p {
                Principal::User { .. } => Ok(()),
                _ => Err(format!("{p} has no client certificate to renew").into()),
            },
            Request::DescribeNodes(_) => {
                if self.sees_cluster(p) {
                    Ok(())
                } else {
                    Err(format!("{p} may not see the cluster's nodes").into())
                }
            }
            Request::DescribeUpgrade(_) => {
                if self.sees_cluster(p) {
                    Ok(())
                } else {
                    Err(format!("{p} may not see the cluster's upgrade").into())
                }
            }
            Request::ApiVersions
            | Request::WhoAmI(_)
            | Request::Metadata(_)
            | Request::FindCoordinator(_)
            | Request::WriteTxnMarkers(_)
            | Request::SettleVoters(_)
            | Request::RecordCertificates(_)
            | Request::ReportDisk(_)
            | Request::Turn(_)
            | Request::ReportVersion(_)
            | Request::DeadLetter(_)
            | Request::VerifyTxn(_)
            | Request::ReadShareState(_)
            | Request::WriteShareState(_)
            | Request::CheckEmpty(_)
            | Request::SaslHandshake(_)
            | Request::SaslAuthenticate(_) => Ok(()),
        }
    }

    /// What every request passes or fails whoever it names: requests
    /// anyone sends, and those only nodes send. `None` for the rest.
    fn gate(&self, p: &Principal, req: &Request) -> Option<Result<(), String>> {
        // A node acts as a client only to look up leaders and to write
        // transaction markers; and only nodes write markers.
        let decided = match (p, req) {
            (_, Request::ApiVersions | Request::WhoAmI(_) | Request::Metadata(_) | Request::FindCoordinator(_)) => {
                Ok(())
            }
            (
                Principal::Node(_) | Principal::Anonymous,
                Request::WriteTxnMarkers(_)
                | Request::SettleVoters(_)
                | Request::RecordCertificates(_)
                | Request::ReportDisk(_)
                | Request::Turn(_)
                | Request::ReportVersion(_)
                | Request::DeadLetter(_)
                | Request::VerifyTxn(_)
                | Request::ReadShareState(_)
                | Request::WriteShareState(_)
                | Request::CheckEmpty(_)
                | Request::AppendAudit(_)
                | Request::Forward(_),
            ) => Ok(()),
            // A lagging node asks for the node list (ADR 0050); the metadata
            // leader asks for the nodes' metrics to weigh moves (ADR 0052).
            (Principal::Node(_), Request::DescribeNodes(_) | Request::DescribeMetrics(_)) => Ok(()),
            // The coordinator asks a partition's leader where it ends, for a share group's lag (KIP-932).
            (Principal::Node(_), Request::ListOffsets(_)) => Ok(()),
            // `lotse upgrade status` on a node's machine, with its
            // certificate (ADR 0127).
            (Principal::Node(_), Request::DescribeUpgrade(_)) => Ok(()),
            // A node writes what it was asked to publish, with an idempotent
            // producer of its own, once the publisher's roles allowed it
            // (ADR 0079); never in a transaction.
            (Principal::Node(_), Request::Produce(r)) if r.txn_id.is_none() => Ok(()),
            (Principal::Node(_), Request::InitProducer(r)) if r.txn_id.is_none() => Ok(()),
            // The named producer a node fills an offsets topic with (ADR 0169).
            (Principal::Node(_), Request::InitProducer(r))
                if r.txn_id.as_deref().is_some_and(|id| id.starts_with(crate::offsets_topic::PREFIX)) =>
            {
                Ok(())
            }
            (_, Request::WriteTxnMarkers(_)) => Err("only broker nodes write transaction markers".into()),
            (_, Request::SettleVoters(_)) => Err("only broker nodes report a group's voters".into()),
            (_, Request::RecordCertificates(_)) => Err("only broker nodes report client certificates".into()),
            (_, Request::ReportDisk(_)) => Err("only broker nodes report their disk".into()),
            (_, Request::Turn(_)) => {
                Err("only broker nodes take restart turns; a cluster admin gives one back with AlterUpgrade".into())
            }
            (_, Request::ReportVersion(_)) => Err("only broker nodes report their version".into()),
            (_, Request::DeadLetter(_)) => Err("only broker nodes forward dead letters".into()),
            (_, Request::VerifyTxn(_)) => Err("only broker nodes verify transactions".into()),
            (_, Request::ReadShareState(_) | Request::WriteShareState(_)) => {
                Err("only broker nodes read and write share states".into())
            }
            (_, Request::CheckEmpty(_)) => Err("only broker nodes ask whether a partition is empty".into()),
            (_, Request::AppendAudit(_)) => Err("only broker nodes write to the audit log".into()),
            // A node may act as any principal through it, so a client never
            // may (ADR 0152).
            (_, Request::Forward(_)) => Err("only broker nodes forward admin writes".into()),
            (Principal::Node(id), _) => Err(format!(
                "node {id} may only look up metadata, nodes, metrics and upgrades, write markers, report voters, client certificates, its disk and its version, take restart turns, forward dead letters and admin writes, verify transactions, read and write share states, check partitions for a delete, ask where partitions end, write what it publishes and write audit events"
            )),
            _ => return None,
        };
        Some(decided)
    }

    /// The refusal of `verb` on `name` in `tenant`, naming the ACL that
    /// denied it if one did.
    fn denial(&self, p: &Principal, acl: Option<Acl>, verb: &str, name: &str, tenant: &str) -> Denial {
        let why = match &acl {
            Some(_) => format!("an ACL denies {p} {verb} {name} in tenant {tenant}"),
            None => format!("{p} has no role or ACL that allows {verb} {name} in tenant {tenant}"),
        };
        Denial { why, acl }
    }

    /// Whether `p` from `host` may use the transactional or group `id` in
    /// `tenant`, which must exist, with the role and ACL operations `ops`.
    fn id(
        &self,
        p: &Principal,
        host: &str,
        (role, acl): (Operation, AclOperation),
        resource: ResourceType,
        tenant: &str,
        id: &str,
    ) -> Result<(), Denial> {
        let what = match resource {
            ResourceType::Group => "the group id",
            _ => "the transactional id",
        };
        // Anonymous is refused only by an ACL deny ([`Access::check_detail`]): an unknown tenant must not end its
        // check before the request's resources are asked, so it goes on, and the request fails later as unknown.
        if !self.tenants.contains_key(tenant) && !matches!(p, Principal::Anonymous) {
            return Err(format!("{p} has no role or ACL that allows using {what} {id} in tenant {tenant}").into());
        }
        self.judge(p, host, Some(role), Some(acl), resource, tenant, id)
            .map_err(|acl| self.denial(p, acl, "using", &format!("{what} {id}"), tenant))
    }

    /// Whether `p` from `host` may use the consumer group `id` in `tenant`: the consumer role with the binding's
    /// prefix (ADR 0062), or an ACL allowing Read on the group (ADR 0156). For a Kafka client's group requests.
    pub(crate) fn check_group_id(&self, p: &Principal, host: &str, tenant: &str, id: &str) -> Result<(), String> {
        self.id(p, host, (Operation::Read, AclOperation::Read), ResourceType::Group, tenant, id).map_err(|d| d.why)
    }

    /// Whether `p` from `host` may delete the consumer group `id` in `tenant`: Kafka's `DELETE` on the group, which
    /// the consumer role grants (ADR 0154).
    pub(crate) fn delete_group_id(&self, p: &Principal, host: &str, tenant: &str, id: &str) -> Result<(), String> {
        self.id(p, host, (Operation::Read, AclOperation::Delete), ResourceType::Group, tenant, id).map_err(|d| d.why)
    }

    /// Whether `p` from `host` may see the consumer group `id` in `tenant`, which Kafka's `FindCoordinator` asks for
    /// a group (Kafka's `DESCRIBE` on the group, ADR 0154): the viewer role with the binding's prefix is enough, so
    /// that a tool that describes groups finds their coordinator.
    pub(crate) fn describe_group_id(&self, p: &Principal, host: &str, tenant: &str, id: &str) -> Result<(), String> {
        self.id(p, host, (Operation::Describe, AclOperation::Describe), ResourceType::Group, tenant, id)
            .map_err(|d| d.why)
    }

    /// Whether `p` from `host` may see the transactional id `id` in `tenant`, which Kafka's `FindCoordinator` asks
    /// for a transactional id (Kafka's `DESCRIBE` on it, ADR 0154).
    pub(crate) fn describe_transactional_id(
        &self,
        p: &Principal,
        host: &str,
        tenant: &str,
        id: &str,
    ) -> Result<(), String> {
        self.id(p, host, (Operation::Describe, AclOperation::Describe), ResourceType::TransactionalId, tenant, id)
            .map_err(|d| d.why)
    }

    /// Whether `p` may manage `tenant`'s Kafka ACLs: a cluster admin, or an
    /// admin of the whole tenant, by a role and never by an ACL (ADR 0156).
    pub(crate) fn manages_acls(&self, p: &Principal, tenant: &str) -> Result<(), String> {
        if self.administers(p, tenant) {
            Ok(())
        } else {
            Err(format!("{p} is no admin of tenant {tenant} and may not manage its ACLs"))
        }
    }

    /// Whether `p` may set `key`, a share group's dead-letter topic or the
    /// copy of key and value into it, in `tenant`: the cluster itself writes
    /// there what the group gives up, so an ACL or a role on the group alone
    /// is not enough (ADR 0166).
    pub(crate) fn sets_dead_letters(&self, p: &Principal, tenant: &str, key: &str) -> Result<(), String> {
        if self.administers(p, tenant) {
            Ok(())
        } else {
            Err(format!("{p} is no admin of tenant {tenant} and may not set {key}; removing it is allowed"))
        }
    }

    /// Whether `p` is a cluster admin or an admin of the whole of `tenant`,
    /// by a role and never by an ACL.
    fn administers(&self, p: &Principal, tenant: &str) -> bool {
        self.role_allows(p, Operation::ClusterAdmin, "", "")
            || (self.tenants.contains_key(tenant) && self.role_allows(p, Operation::Admin, tenant, ""))
    }

    /// Whether `p` from `host` may create `name` in `tenant`, as Kafka's
    /// `CreateTopics` asks: `Create` on the Cluster resource by an ACL, or
    /// on the topic by a role or an ACL (ADR 0156).
    fn create(&self, p: &Principal, host: &str, tenant: &str, name: &str) -> Result<(), Denial> {
        let cluster = self.judge(p, host, None, Some(AclOperation::Create), ResourceType::Cluster, tenant, "");
        if cluster.is_ok() {
            return Ok(());
        }
        self.judge(p, host, Some(Operation::Admin), Some(AclOperation::Create), ResourceType::Topic, tenant, name)
            .map_err(|acl| self.denial(p, acl, "creating", name, tenant))
    }
}

fn verb(op: Operation) -> &'static str {
    match op {
        Operation::Describe => "seeing",
        Operation::Read => "reading",
        Operation::Write => "writing",
        Operation::Admin => "changing",
        Operation::ClusterAdmin => "administering the cluster",
        Operation::Audit => "reading the audit log",
    }
}

/// The cluster version a set of bindings needs written: the auditor role
/// is a format of 0.4 (ADR 0149), which older nodes cannot read.
pub(crate) fn bindings_need(add: &[RoleBinding]) -> u32 {
    if add.iter().any(|b| b.role == lotse_auth::roles::Role::ClusterAuditor) { crate::version::AUDIT_SINCE } else { 0 }
}

#[cfg(test)]
mod tests;
