//! Who may do what on this node: the role bindings and tenants the metadata
//! group applied, the configured ones, and which request needs which role.
//!
//! Every check uses the node's applied state: a binding added or removed
//! takes effect on a node once it applies the metadata group.

use std::collections::{BTreeMap, BTreeSet};

use lotse_auth::roles::{Grants, Operation, Role, RoleBinding, Subject, Who};
use lotse_proto::{Request, config_source};

use crate::auth::{AuthConfig, Principal};
use crate::metadata::MetadataState;

/// The tenant configured resources belong to unless the configuration
/// names another; it always exists.
pub use lotse_proto::DEFAULT_TENANT;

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
        Access { grants: Grants { bindings }, configured: configured_bindings, tenants, resources, incarnations, gone }
    }

    /// The incarnation of `tenant` (ADR 0069): 0 for a configured tenant and
    /// one created before incarnations.
    pub(crate) fn incarnation(&self, tenant: &str) -> u64 {
        self.incarnations.get(tenant).copied().unwrap_or(0)
    }

    /// Whether `p` may do `op` on the resource called `name` in `tenant`.
    pub(crate) fn may(&self, p: &Principal, op: Operation, tenant: &str, name: &str) -> bool {
        self.role_allows(p, op, tenant, name)
    }

    /// Whether a role of `p` allows `op` on the resource called `name` in
    /// `tenant`, whatever any Kafka ACL says: what managing ACLs and role
    /// bindings needs (ADR 0156), since an ACL never makes an admin.
    fn role_allows(&self, p: &Principal, op: Operation, tenant: &str, name: &str) -> bool {
        match p {
            Principal::Anonymous => true,
            // Its marker client looks up leaders; nothing else gets past
            // `check`.
            Principal::Node(_) => op == Operation::Describe,
            Principal::User { name: user, groups } => self.grants.allows(&Who { name: user, groups }, op, tenant, name),
        }
    }

    /// Whether `p` may do `op` on resource `id`. A resource this node does
    /// not know is let through: the request then fails as unknown, the
    /// same for everyone.
    pub(crate) fn may_on(&self, p: &Principal, op: Operation, id: u64) -> bool {
        match self.resources.get(&id) {
            Some((name, tenant)) => self.may(p, op, tenant, name),
            None => true,
        }
    }

    /// Whether `p` may administer the cluster (users, tenants, bindings).
    pub(crate) fn cluster_admin(&self, p: &Principal) -> bool {
        self.may(p, Operation::ClusterAdmin, "", "")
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

    /// Whether `p` may send `req` at all; `Err` says why not. Requests that
    /// return many resources (`Metadata`, `DescribeMetrics`,
    /// `DescribeTenants`) are let through and filtered when answered.
    pub(crate) fn check(&self, p: &Principal, req: &Request) -> Result<(), String> {
        use Operation::*;
        // A node acts as a client only to look up leaders and to write
        // transaction markers; and only nodes write markers.
        match (p, req) {
            (_, Request::ApiVersions | Request::WhoAmI(_) | Request::Metadata(_) | Request::FindCoordinator(_)) => {
                return Ok(());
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
                | Request::CheckEmpty(_)
                | Request::AppendAudit(_)
                | Request::Forward(_),
            ) => {
                return Ok(());
            }
            // A lagging node asks for the node list (ADR 0050); the metadata
            // leader asks for the nodes' metrics to weigh moves (ADR 0052).
            (Principal::Node(_), Request::DescribeNodes(_) | Request::DescribeMetrics(_)) => return Ok(()),
            // `lotse upgrade status` on a node's machine, with its
            // certificate (ADR 0127).
            (Principal::Node(_), Request::DescribeUpgrade(_)) => return Ok(()),
            // A node writes what it was asked to publish, with an idempotent
            // producer of its own, once the publisher's roles allowed it
            // (ADR 0079); never in a transaction.
            (Principal::Node(_), Request::Produce(r)) if r.txn_id.is_none() => return Ok(()),
            (Principal::Node(_), Request::InitProducer(r)) if r.txn_id.is_none() => return Ok(()),
            (_, Request::WriteTxnMarkers(_)) => return Err("only broker nodes write transaction markers".into()),
            (_, Request::SettleVoters(_)) => return Err("only broker nodes report a group's voters".into()),
            (_, Request::RecordCertificates(_)) => return Err("only broker nodes report client certificates".into()),
            (_, Request::ReportDisk(_)) => return Err("only broker nodes report their disk".into()),
            (_, Request::Turn(_)) => {
                return Err(
                    "only broker nodes take restart turns; a cluster admin gives one back with AlterUpgrade".into()
                );
            }
            (_, Request::ReportVersion(_)) => return Err("only broker nodes report their version".into()),
            (_, Request::DeadLetter(_)) => return Err("only broker nodes forward dead letters".into()),
            (_, Request::VerifyTxn(_)) => return Err("only broker nodes verify transactions".into()),
            (_, Request::CheckEmpty(_)) => return Err("only broker nodes ask whether a partition is empty".into()),
            (_, Request::AppendAudit(_)) => return Err("only broker nodes write to the audit log".into()),
            // A node may act as any principal through it, so a client never
            // may (ADR 0152).
            (_, Request::Forward(_)) => return Err("only broker nodes forward admin writes".into()),
            (Principal::Node(id), _) => {
                return Err(format!(
                    "node {id} may only look up metadata, nodes, metrics and upgrades, write markers, report voters, client certificates, its disk and its version, take restart turns, forward dead letters and admin writes, verify transactions, check partitions for a delete, write what it publishes and write audit events"
                ));
            }
            (Principal::Anonymous, _) => return Ok(()),
            _ => {}
        }
        let on = |op: Operation, ids: &mut dyn Iterator<Item = u64>| -> Result<(), String> {
            for id in ids {
                if !self.may_on(p, op, id) {
                    let (name, tenant) = self.resources.get(&id).cloned().unwrap_or_default();
                    return Err(format!("{p} has no role that allows {} on {name} in tenant {tenant}", verb(op)));
                }
            }
            Ok(())
        };
        let admin = || if self.cluster_admin(p) { Ok(()) } else { Err(format!("{p} is not a cluster admin")) };
        // A transactional id is the producer's and a group id the
        // consumer's, in the tenant the request names, with the binding's
        // prefix matched against the id (ADR 0062).
        let txn = |tenant: &str, id: &str| self.id(p, Write, tenant, id, "the transactional id");
        let group = |tenant: &str, id: &str| self.id(p, Read, tenant, id, "the group id");
        match req {
            Request::Produce(r) => {
                if let Some(id) = &r.txn_id {
                    txn(&r.tenant, id)?;
                }
                on(Write, &mut r.resources.iter().map(|x| x.resource_id))
            }
            Request::Fetch(r) => on(Read, &mut r.resources.iter().map(|x| x.resource_id)),
            // Only nodes, and they were let through above.
            Request::AppendAudit(_) => Err("only broker nodes write to the audit log".into()),
            Request::Forward(_) => Err("only broker nodes forward admin writes".into()),
            // The queues a message routes to are checked when it is routed:
            // the roles must allow each of them too (ADR 0079).
            Request::Publish(r) => on(Write, &mut r.entries.iter().map(|e| e.exchange_id)),
            Request::ListOffsets(r) => on(Read, &mut r.resources.iter().map(|x| x.resource_id)),
            Request::AddPartitionsToTxn(r) => {
                txn(&r.tenant, &r.txn_id)?;
                on(Write, &mut r.resources.iter().map(|x| x.resource_id))
            }
            // A plain producer id grants nothing by itself: writing needs
            // the role per resource.
            Request::InitProducer(r) => match &r.txn_id {
                Some(id) => txn(&r.tenant, id),
                None => Ok(()),
            },
            Request::EndTxn(r) => txn(&r.tenant, &r.txn_id),
            Request::Subscribe(r) => on(Read, &mut std::iter::once(r.queue_id)),
            // In a transaction, the transactional id is the consumer's too
            // (ADR 0075).
            Request::Ack(r) => {
                if let Some(id) = &r.txn_id {
                    txn(&r.tenant, id)?;
                }
                on(Read, &mut std::iter::once(r.queue_id))
            }
            Request::Nack(r) => on(Read, &mut std::iter::once(r.queue_id)),
            // Only ever about the connection's own subscriptions.
            Request::Credit(_) | Request::Unsubscribe(_) => Ok(()),
            Request::GroupHeartbeat(r) => {
                group(&r.tenant, &r.group_id)?;
                let subscribed = r.subscribed.iter().flatten().copied();
                let owned = r.owned.iter().flatten().map(|t| t.resource_id);
                on(Read, &mut subscribed.chain(owned))
            }
            Request::CommitOffsets(r) => {
                group(&r.tenant, &r.group_id)?;
                on(Read, &mut r.resources.iter().map(|x| x.resource_id))
            }
            Request::AddOffsetsToTxn(r) => {
                txn(&r.tenant, &r.txn_id)?;
                group(&r.tenant, &r.group_id)?;
                on(Read, &mut r.resources.iter().map(|x| x.resource_id))
            }
            Request::OffsetFetch(r) => {
                group(&r.tenant, &r.group_id)?;
                on(Read, &mut r.resources.iter().map(|x| x.resource_id))
            }
            // Kafka authorizes deleting a group with DELETE on it, which maps to the consumer role on the group
            // (ADR 0154): who may use a group may also clean it up once it is empty. Every group named, all or
            // nothing.
            Request::DeleteGroups(r) => r.group_ids.iter().try_for_each(|id| group(&r.tenant, id)),
            Request::DeleteOffsets(r) => {
                group(&r.tenant, &r.group_id)?;
                on(Read, &mut r.resources.iter().map(|x| x.resource_id))
            }
            Request::CreateStream(r) => self.create(p, &r.tenant, &r.name),
            Request::CreateQueue(r) => self.create(p, &r.tenant, &r.name),
            Request::DeclareExchange(r) => self.create(p, &r.tenant, &r.name),
            Request::Bind(r) | Request::Unbind(r) => on(Admin, &mut [r.exchange_id, r.queue_id].into_iter()),
            Request::DeleteResource(r) => on(Admin, &mut std::iter::once(r.resource_id)),
            // Destructive or moving: the tenant's admins (ADR 0064).
            Request::PurgeQueue(r) | Request::Requeue(r) => on(Admin, &mut std::iter::once(r.queue_id)),
            Request::AlterConfigs(r) => on(Admin, &mut std::iter::once(r.resource_id)),
            Request::CreatePartitions(r) => on(Admin, &mut std::iter::once(r.resource_id)),
            Request::DescribeConfigs(r) => on(Describe, &mut r.resource_ids.iter().copied()),
            // Filtered when answered: the whole list for who sees the
            // cluster, a user's own sessions otherwise (ADR 0121).
            Request::DescribeMetrics(_) | Request::DescribeTenants(_) | Request::DescribeSessions(_) => Ok(()),
            // An auditor reads who exists, who may do what and which
            // certificates are out, as a cluster admin does (ADR 0149).
            Request::DescribeUsers(_) | Request::DescribeRoleBindings(_) | Request::DescribeCertificates(_) => {
                if self.audits_cluster(p) {
                    Ok(())
                } else {
                    Err(format!("{p} is neither a cluster admin nor a cluster auditor"))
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
            // that. Anyone lists what they may see.
            Request::AlterQuota(r) if r.prefix.is_empty() => admin(),
            Request::AlterQuota(r) => {
                if self.cluster_admin(p) || self.may(p, Admin, &r.tenant, &r.prefix) {
                    Ok(())
                } else {
                    Err(format!("{p} has no role that allows a limit on {:?} in tenant {}", r.prefix, r.tenant))
                }
            }
            Request::DescribeQuotas(_) => match p {
                Principal::User { .. } => Ok(()),
                _ => admin(),
            },
            // Rates and connection limits (ADR 0148): a tenant's own rate
            // and every connection limit are a cluster admin's; a user's or
            // group's rate also an admin's of the whole tenant. Whether a
            // cluster admin set a rate only the metadata state knows, so
            // the handler judges that. Anyone lists what concerns them.
            Request::AlterRate(r) if r.subject.is_none() => admin(),
            Request::AlterRate(r) => {
                if self.cluster_admin(p) || self.may(p, Admin, &r.tenant, "") {
                    Ok(())
                } else {
                    Err(format!("{p} has no role that allows rates in tenant {}", r.tenant))
                }
            }
            Request::AlterConnectionLimit(_) => admin(),
            // Kafka ACLs (ADR 0156): a tenant's are managed by an admin of the
            // whole tenant or a cluster admin, by role only; describing them
            // too, since they say who may do what.
            Request::CreateAcls(r) => self.manages_acls(p, &r.tenant),
            Request::DescribeAcls(r) => self.manages_acls(p, &r.tenant),
            Request::DeleteAcls(r) => self.manages_acls(p, &r.tenant),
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
                        ))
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
                _ => Err(format!("{p} has no client certificate to renew")),
            },
            Request::DescribeNodes(_) => {
                if self.sees_cluster(p) {
                    Ok(())
                } else {
                    Err(format!("{p} may not see the cluster's nodes"))
                }
            }
            Request::DescribeUpgrade(_) => {
                if self.sees_cluster(p) {
                    Ok(())
                } else {
                    Err(format!("{p} may not see the cluster's upgrade"))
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
            | Request::CheckEmpty(_)
            | Request::SaslHandshake(_)
            | Request::SaslAuthenticate(_) => Ok(()),
        }
    }

    /// Whether `p` may do `op` with the transactional or group `id` in
    /// `tenant`, which must exist.
    fn id(&self, p: &Principal, op: Operation, tenant: &str, id: &str, what: &str) -> Result<(), String> {
        if !self.tenants.contains_key(tenant) || !self.may(p, op, tenant, id) {
            return Err(format!("{p} has no role that allows using {what} {id} in tenant {tenant}"));
        }
        Ok(())
    }

    /// Whether `p` may use the consumer group `id` in `tenant`: the consumer role with the binding's prefix
    /// (ADR 0062). For a Kafka client's `FindCoordinator`, which the native one is not asked this for.
    pub(crate) fn check_group_id(&self, p: &Principal, tenant: &str, id: &str) -> Result<(), String> {
        self.id(p, Operation::Read, tenant, id, "the group id")
    }

    /// Whether `p` may see the consumer group `id` in `tenant`, which Kafka's `FindCoordinator` asks for a group
    /// (Kafka's `DESCRIBE` on the group, ADR 0154): the viewer role with the binding's prefix is enough, so that a
    /// tool that describes groups finds their coordinator.
    pub(crate) fn describe_group_id(&self, p: &Principal, tenant: &str, id: &str) -> Result<(), String> {
        self.id(p, Operation::Describe, tenant, id, "the group id")
    }

    /// Whether `p` may see the transactional id `id` in `tenant`, which Kafka's `FindCoordinator` asks for a
    /// transactional id (Kafka's `DESCRIBE` on it, ADR 0154).
    pub(crate) fn describe_transactional_id(&self, p: &Principal, tenant: &str, id: &str) -> Result<(), String> {
        self.id(p, Operation::Describe, tenant, id, "the transactional id")
    }

    /// Whether `p` may manage `tenant`'s Kafka ACLs: a cluster admin, or an
    /// admin of the whole tenant, by a role and never by an ACL (ADR 0156).
    fn manages_acls(&self, p: &Principal, tenant: &str) -> Result<(), String> {
        let admin = self.role_allows(p, Operation::ClusterAdmin, "", "")
            || (self.tenants.contains_key(tenant) && self.role_allows(p, Operation::Admin, tenant, ""));
        if admin { Ok(()) } else { Err(format!("{p} is no admin of tenant {tenant} and may not manage its ACLs")) }
    }

    fn create(&self, p: &Principal, tenant: &str, name: &str) -> Result<(), String> {
        if !self.may(p, Operation::Admin, tenant, name) {
            return Err(format!("{p} has no role that allows creating {name} in tenant {tenant}"));
        }
        Ok(())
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
