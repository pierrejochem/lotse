//! Admin requests: creating, binding, changing and deleting streams,
//! queues and exchanges at runtime ([ADR 0034](../../docs/adr/0034-metadata-group.md),
//! [ADR 0035](../../docs/adr/0035-deleting-resources-and-changing-settings.md)).
//!
//! They go to the metadata group's leader. Any broker answers `NOT_LEADER`
//! with a hint to it, which the client follows. A create whose outcome is
//! unknown is retried; if the first attempt did create the resource, the
//! retry finds it and the answer is [`ClientError::ResourceExists`] with its
//! id, which the caller can compare with what it expected. A delete is done
//! once the resource is gone, whoever deleted it, so a retried delete
//! succeeds too.

use std::time::Duration;

use bytes::Bytes;
use lotse_proto::{
    AddNodeRequest, AlterConfigsRequest, AlterRoleBindingsRequest, AlterUserRequest, BindRequest, ConfigEntry,
    CreateQueueRequest, CreateStreamRequest, CreateTenantRequest, DeclareExchangeRequest, DeleteResourceRequest,
    DeleteTenantRequest, DescribeAuditRequest, DescribeAuditResponse, DescribeConfigsRequest, DescribeMetricsRequest,
    DescribeMetricsResponse, DescribeNodesRequest, DescribeRoleBindingsRequest, DescribeSessionsRequest,
    DescribeSessionsResponse, DescribeTenantsRequest, DescribeUsersRequest, ErrorCode, GroupIndex, LeaderHint,
    NodeEntry, RemoveNodeRequest, Request, Response, RoleBindingData, ScramCredentialData, SettleVotersRequest,
    TenantEntry, UserEntry, WhoAmIRequest, WhoAmIResponse,
};
use lotse_route::ExchangeKind;
use lotse_rt::{Clock, Net, Rng, Spawn};

use crate::{Attempt, CallError, Client, ClientError, zone};

/// PBKDF2 iterations for passwords this client sets (RFC 7677's minimum,
/// Kafka's default).
const SCRAM_ITERATIONS: u32 = lotse_auth::scram::MIN_ITERATIONS;

impl<R: Net + Clock + Spawn + Rng> Client<R> {
    /// Creates a stream with `partitions` partitions, each replicated by
    /// `replication` nodes, in [`crate::ClientConfig::tenant`]; returns its id.
    pub async fn create_stream(&self, name: &str, partitions: u32, replication: u8) -> Result<u64, ClientError> {
        self.create_stream_with(name, partitions, replication, &[]).await
    }

    /// [`Client::create_stream`] with settings of its own, such as
    /// `retention.ms` and `retention.bytes` (`-1`: no limit), or
    /// `cleanup.policy` (`delete`, `compact`, `compact,delete`) and
    /// `delete.retention.ms` for compaction; a setting it does not name
    /// takes the node's default.
    pub async fn create_stream_with(
        &self,
        name: &str,
        partitions: u32,
        replication: u8,
        configs: &[(&str, &str)],
    ) -> Result<u64, ClientError> {
        let req = Request::CreateStream(CreateStreamRequest {
            name: name.into(),
            tenant: self.cfg.tenant.clone(),
            partitions,
            replication,
            configs: configs.iter().map(|(k, v)| (k.to_string(), v.to_string())).collect(),
        });
        self.create(name, &req).await
    }

    /// Creates a queue replicated by `replication` nodes; returns its id.
    /// `ack_timeout` overrides the default consumer ack timeout.
    pub async fn create_queue(
        &self,
        name: &str,
        replication: u8,
        ack_timeout: Option<Duration>,
    ) -> Result<u64, ClientError> {
        self.create_queue_in(&self.cfg.tenant, name, replication, ack_timeout).await
    }

    /// [`Client::create_queue`] in `tenant` instead of the configured one.
    pub async fn create_queue_in(
        &self,
        tenant: &str,
        name: &str,
        replication: u8,
        ack_timeout: Option<Duration>,
    ) -> Result<u64, ClientError> {
        let configs = ack_timeout.map(|t| vec![("ack.timeout.ms".to_string(), t.as_millis().to_string())]);
        let req = Request::CreateQueue(CreateQueueRequest {
            name: name.into(),
            tenant: tenant.into(),
            priority_levels: 1,
            single_active: false,
            dlq: None,
            replication,
            configs: configs.unwrap_or_default(),
        });
        self.create(name, &req).await
    }

    /// Creates a queue with settings: `ack.timeout.ms`, `max.deliveries` and
    /// `message.ttl.ms` in `configs`, and the name of a queue of the same
    /// tenant that receives the messages the limits retire (without one they
    /// are dropped). Returns its id.
    pub async fn create_queue_with(
        &self,
        name: &str,
        replication: u8,
        configs: &[(&str, &str)],
        dead_letter: Option<&str>,
    ) -> Result<u64, ClientError> {
        self.create_queue_in_with(&self.cfg.tenant, name, replication, configs, dead_letter).await
    }

    /// [`Client::create_queue_with`] in `tenant` instead of the configured
    /// one.
    pub async fn create_queue_in_with(
        &self,
        tenant: &str,
        name: &str,
        replication: u8,
        configs: &[(&str, &str)],
        dead_letter: Option<&str>,
    ) -> Result<u64, ClientError> {
        let req = Request::CreateQueue(CreateQueueRequest {
            name: name.into(),
            tenant: tenant.into(),
            priority_levels: 1,
            single_active: false,
            dlq: dead_letter.map(str::to_string),
            replication,
            configs: configs.iter().map(|(k, v)| (k.to_string(), v.to_string())).collect(),
        });
        self.create(name, &req).await
    }

    /// Declares an exchange; returns its id.
    pub async fn declare_exchange(&self, name: &str, kind: ExchangeKind) -> Result<u64, ClientError> {
        let req = Request::DeclareExchange(DeclareExchangeRequest {
            name: name.into(),
            tenant: self.cfg.tenant.clone(),
            exchange_type: kind.code(),
            configs: Vec::new(),
        });
        self.create(name, &req).await
    }

    /// Binds `queue` to `exchange` with a binding key (direct, topic).
    pub async fn bind(&self, exchange: &str, queue: &str, key: &str) -> Result<(), ClientError> {
        self.binding(exchange, queue, key, Vec::new(), true, false).await
    }

    /// Binds `queue` to a headers exchange: all (or any) of `headers` must
    /// match.
    pub async fn bind_headers(
        &self,
        exchange: &str,
        queue: &str,
        headers: Vec<(Bytes, Option<Bytes>)>,
        match_all: bool,
    ) -> Result<(), ClientError> {
        self.binding(exchange, queue, "", headers, match_all, false).await
    }

    /// Removes a binding made by [`Client::bind`].
    pub async fn unbind(&self, exchange: &str, queue: &str, key: &str) -> Result<(), ClientError> {
        self.binding(exchange, queue, key, Vec::new(), true, true).await
    }

    /// Deletes a stream, queue or exchange created at runtime, with its
    /// data and bindings; returns its id. Resources from the node
    /// configuration cannot be deleted. Done once the resource is gone,
    /// even if someone else deleted it first.
    pub async fn delete(&self, name: &str) -> Result<u64, ClientError> {
        self.delete_with(name, false).await
    }

    /// [`Client::delete`], but only if the stream or queue holds nothing
    /// (ADR 0063): no unsettled message in a queue, no record in a stream.
    /// Otherwise it fails with [`ErrorCode::RESOURCE_NOT_EMPTY`] and
    /// nothing is deleted. An exchange holds no messages and is deleted.
    /// The check guards against mistakes, not against a producer: a
    /// message produced while the delete is under way goes with it.
    pub async fn delete_if_empty(&self, name: &str) -> Result<u64, ClientError> {
        self.delete_with(name, true).await
    }

    /// Settles every message of `queue` that is ready now: not held by a
    /// consumer, not in an open transaction (ADR 0064). Messages produced
    /// while it runs are left alone. Returns how many were purged. Needs the
    /// tenant-admin role.
    pub async fn purge(&self, queue: &str) -> Result<u64, ClientError> {
        self.queue_action(queue, true).await
    }

    /// Moves every ready message of the dead-letter queue `queue` back to
    /// the queue its dead-letter headers name, once each across failovers
    /// (ADR 0064). Messages without such headers, or whose queue is gone,
    /// stay. Returns how many were moved. Needs the tenant-admin role.
    pub async fn requeue(&self, queue: &str) -> Result<u64, ClientError> {
        self.queue_action(queue, false).await
    }

    async fn queue_action(&self, queue: &str, purge: bool) -> Result<u64, ClientError> {
        let mut total = 0;
        let mut up_to = 0;
        loop {
            let (count, bound, more) = self.retrying(|| self.queue_action_once(queue, purge, up_to)).await?;
            total += count;
            up_to = bound;
            if !more {
                return Ok(total);
            }
        }
    }

    async fn queue_action_once(&self, queue: &str, purge: bool, up_to: u64) -> Result<(u64, u64, bool), Attempt> {
        let (route, addr) = self.route(queue, 0).await?;
        let req = lotse_proto::QueueActionRequest { queue_id: route.resource_id, up_to };
        let req = if purge { Request::PurgeQueue(req) } else { Request::Requeue(req) };
        match self.call(&addr, &req).await {
            Ok(Response::QueueAction(r)) => match r.error {
                ErrorCode::NONE => Ok((r.count, r.up_to, r.more)),
                code if code.retriable() => {
                    self.redirect(queue, 0, r.leader_hint);
                    // Acting again is harmless: what was done is settled.
                    Err(Attempt::RetryMaybeDone(code.to_string()))
                }
                code => Err(Attempt::Fail(ClientError::Broker { code, message: r.error_msg })),
            },
            Ok(other) => Err(Attempt::Retry(format!("unexpected response {other:?}"))),
            Err(e) => {
                self.forget(queue, 0);
                Err(e.into())
            }
        }
    }

    async fn delete_with(&self, name: &str, if_empty: bool) -> Result<u64, ClientError> {
        let resource_id = self.resource_id(name).await?;
        let req = Request::DeleteResource(DeleteResourceRequest { resource_id, if_empty });
        self.retrying(|| async {
            match self.call_admin(&req).await? {
                Response::Admin(a) => match self.admin_answer(a.error, a.leader_hint) {
                    Err(Attempt::Fail(ClientError::Broker { code: ErrorCode::UNKNOWN_RESOURCE, .. })) => Ok(()),
                    Err(Attempt::Fail(ClientError::Broker { code, .. })) => {
                        Err(Attempt::Fail(ClientError::Broker { code, message: a.error_msg.clone() }))
                    }
                    other => other,
                },
                other => Err(Attempt::Retry(format!("unexpected response {other:?}"))),
            }
        })
        .await?;
        self.exchanges.lock().expect("exchanges lock").remove(name);
        Ok(resource_id)
    }

    /// Changes settings of a resource created at runtime: `set` gives keys
    /// new values, `reset` returns keys to their default. `replication.factor`
    /// (ADR 0115) changes on its own: every partition then moves to that
    /// many replicas.
    pub async fn alter_configs(&self, name: &str, set: &[(&str, &str)], reset: &[&str]) -> Result<(), ClientError> {
        let resource_id = self.resource_id(name).await?;
        let req = Request::AlterConfigs(AlterConfigsRequest {
            resource_id,
            set: set.iter().map(|(k, v)| (k.to_string(), v.to_string())).collect(),
            delete: reset.iter().map(|k| k.to_string()).collect(),
        });
        self.retrying(|| async {
            match self.call_admin(&req).await? {
                Response::Admin(a) => match self.admin_answer(a.error, a.leader_hint) {
                    Err(Attempt::Fail(ClientError::Broker { code, .. })) => {
                        Err(Attempt::Fail(ClientError::Broker { code, message: a.error_msg.clone() }))
                    }
                    other => other,
                },
                other => Err(Attempt::Retry(format!("unexpected response {other:?}"))),
            }
        })
        .await
    }

    /// A resource's settings, with where each value comes from
    /// ([`lotse_proto::config_source`]). Read from the metadata leader or,
    /// with a zone, from a node in it that has applied every metadata index
    /// this client saw, so changes this client made are in it.
    pub async fn describe_configs(&self, name: &str) -> Result<Vec<ConfigEntry>, ClientError> {
        let resource_id = self.resource_id(name).await?;
        let req = Request::DescribeConfigs(DescribeConfigsRequest { resource_ids: vec![resource_id] });
        self.retrying(|| async {
            match self.call_admin_read(&req).await? {
                Response::DescribeConfigs(d) => {
                    self.admin_answer(d.error, d.leader_hint)?;
                    match d.resources.into_iter().next() {
                        Some(r) if r.error == ErrorCode::NONE => Ok(r.configs),
                        Some(r) => Err(Attempt::Fail(ClientError::Broker { code: r.error, message: None })),
                        None => Err(Attempt::Retry("no resource in the answer".into())),
                    }
                }
                other => Err(Attempt::Retry(format!("unexpected response {other:?}"))),
            }
        })
        .await
    }

    /// Sets `user`'s SCRAM password, creating the user if needed. Only
    /// salted credentials leave the client; the password does not. Both
    /// SCRAM-SHA-512's and SCRAM-SHA-256's are sent, each with a salt of its
    /// own: a node stores the second from cluster version 0.5, for Kafka
    /// clients, and drops it before (ADR 0157).
    pub async fn set_user_password(&self, user: &str, password: &str) -> Result<(), ClientError> {
        use lotse_auth::scram::{ScramCredential, ScramHash};
        let derive = |hash| {
            let mut salt = [0u8; 16];
            self.rt.fill_secret(&mut salt);
            let c = ScramCredential::new(hash, password, &salt, SCRAM_ITERATIONS);
            ScramCredentialData {
                iterations: c.iterations,
                salt: Bytes::copy_from_slice(&c.salt),
                stored_key: Bytes::from(c.stored_key),
                server_key: Bytes::from(c.server_key),
            }
        };
        let (credential, credential_256) = (derive(ScramHash::Sha512), derive(ScramHash::Sha256));
        self.set_user_credentials(user, credential, Some(credential_256)).await
    }

    /// Sets `user`'s SCRAM-SHA-512 credential from one derived elsewhere,
    /// creating the user if needed. For callers that must not see the
    /// password, such as the console, whose browser derives it. The broker
    /// refuses fewer iterations than its minimum. A SHA-256 credential the
    /// user had goes: it belonged to the old password.
    pub async fn set_user_credential(&self, user: &str, credential: ScramCredentialData) -> Result<(), ClientError> {
        self.set_user_credentials(user, credential, None).await
    }

    /// Sets `user`'s SCRAM-SHA-512 credential and, for Kafka clients, the
    /// SCRAM-SHA-256 one beside it, both derived elsewhere (ADR 0157); a node
    /// keeps the second from cluster version 0.5.
    pub async fn set_user_credentials(
        &self,
        user: &str,
        credential: ScramCredentialData,
        credential_256: Option<ScramCredentialData>,
    ) -> Result<(), ClientError> {
        let credential_256 = credential_256.map(Box::new);
        self.alter_user(AlterUserRequest {
            user: user.into(),
            credential: Some(credential),
            credential_256,
            mechanisms: None,
        })
        .await
    }

    /// Removes `user`'s SCRAM credential. Sessions it opened end at the
    /// latest when the node's maximum session time is up.
    pub async fn delete_user(&self, user: &str) -> Result<(), ClientError> {
        self.alter_user(AlterUserRequest {
            user: user.into(),
            credential: None,
            credential_256: None,
            mechanisms: None,
        })
        .await
    }

    async fn alter_user(&self, req: AlterUserRequest) -> Result<(), ClientError> {
        let req = Request::AlterUser(req);
        self.retrying(|| async {
            match self.call_admin(&req).await? {
                Response::Admin(a) => match self.admin_answer(a.error, a.leader_hint) {
                    Err(Attempt::Fail(ClientError::Broker { code, .. })) => {
                        Err(Attempt::Fail(ClientError::Broker { code, message: a.error_msg.clone() }))
                    }
                    other => other,
                },
                other => Err(Attempt::Retry(format!("unexpected response {other:?}"))),
            }
        })
        .await
    }

    /// Creates a tenant.
    pub async fn create_tenant(&self, name: &str) -> Result<(), ClientError> {
        self.admin_change(Request::CreateTenant(CreateTenantRequest { name: name.into() })).await
    }

    /// Deletes a tenant that holds no resources, and its role bindings.
    pub async fn delete_tenant(&self, name: &str) -> Result<(), ClientError> {
        self.admin_change(Request::DeleteTenant(DeleteTenantRequest { name: name.into() })).await
    }

    /// The tenants this client has a role in (all of them for a cluster
    /// admin).
    pub async fn describe_tenants(&self) -> Result<Vec<TenantEntry>, ClientError> {
        let req = Request::DescribeTenants(DescribeTenantsRequest);
        self.retrying(|| async {
            match self.call_admin_read(&req).await? {
                Response::DescribeTenants(d) => {
                    self.admin_answer(d.error, d.leader_hint)?;
                    Ok(d.tenants)
                }
                other => Err(Attempt::Retry(format!("unexpected response {other:?}"))),
            }
        })
        .await
    }

    /// Adds node `node_id` to the cluster, reached by nodes at `peer` and
    /// by clients at `client`; start it with `join` afterwards. Ids are
    /// never used twice.
    pub async fn add_node(&self, node_id: u64, peer: &str, client: &str) -> Result<(), ClientError> {
        self.add_node_in_zone(node_id, peer, client, None).await
    }

    /// As [`Client::add_node`], with the node's zone: clients in that zone
    /// fetch from its replicas (ADR 0104).
    pub async fn add_node_in_zone(
        &self,
        node_id: u64,
        peer: &str,
        client: &str,
        zone: Option<&str>,
    ) -> Result<(), ClientError> {
        let req = AddNodeRequest { node_id, peer: peer.into(), client: client.into(), zone: zone.map(Into::into) };
        self.admin_change(Request::AddNode(req)).await
    }

    /// Starts draining node `node_id`: its replicas move to other nodes,
    /// then it leaves the cluster. [`Client::describe_nodes`] shows how far.
    pub async fn remove_node(&self, node_id: u64) -> Result<(), ClientError> {
        self.admin_change(Request::RemoveNode(RemoveNodeRequest { node_id })).await
    }

    /// Pins the leader of `partition` of the stream or queue `name` to node
    /// `node`, one of its voters, or unpins it with `None` so that leaders
    /// spread by themselves again (ADR 0065). The group's leader hands over
    /// shortly after; the pin stays until it is removed or the node leaves.
    /// Needs the cluster-admin role.
    pub async fn move_leader(&self, name: &str, partition: u32, node: Option<u64>) -> Result<(), ClientError> {
        let resource_id = self.resource_id(name).await?;
        let req = lotse_proto::MoveLeaderRequest { resource_id, partition, node_id: node.unwrap_or(0) };
        self.admin_change(Request::MoveLeader(req)).await
    }

    /// Places `partition` of the stream or queue `name` on the nodes
    /// `voters`, as Kafka's partition reassignment does, or releases it with
    /// no nodes so the cluster manages it again (ADR 0115). The partition's
    /// leader moves its replicas shortly after, through learners and joint
    /// consensus; rebalancing then leaves it where it was placed, and only a
    /// drain moves it. A placement is refused while the partition is
    /// moving. Needs the cluster-admin role. To change how many replicas
    /// every partition has, set `replication.factor` with
    /// [`Client::alter_configs`].
    pub async fn reassign_partition(&self, name: &str, partition: u32, voters: &[u64]) -> Result<(), ClientError> {
        let resource_id = self.resource_id(name).await?;
        let req = lotse_proto::ReassignPartitionRequest { resource_id, partition, voters: voters.to_vec() };
        self.admin_change(Request::ReassignPartition(req)).await
    }

    /// Raises the partition count of the stream `name`, created at runtime,
    /// to `count` (ADR 0074). Existing partitions stay as they are, so a
    /// key may map to another partition afterwards; consumer groups spread
    /// over the new ones on their next heartbeat. Needs the tenant-admin
    /// role.
    pub async fn create_partitions(&self, name: &str, count: u32) -> Result<(), ClientError> {
        let resource_id = self.resource_id(name).await?;
        let req = Request::CreatePartitions(lotse_proto::CreatePartitionsRequest { resource_id, count });
        self.admin_change(req).await
    }

    /// Revokes the sessions of a user (`group` false) or of every member of
    /// an IdP group (ADR 0070): each node ends their sessions that
    /// authenticated before now, and refuses their tokens issued before now.
    /// A SCRAM user who still has the password can sign in again; change
    /// or delete the password to keep them out. Needs the cluster-admin
    /// role.
    pub async fn revoke_sessions(&self, subject: &str, group: bool) -> Result<(), ClientError> {
        let subject_kind = if group { lotse_proto::subject_kind::GROUP } else { lotse_proto::subject_kind::USER };
        let req = lotse_proto::RevokeSessionsRequest { subject_kind, subject: subject.into(), before_ms: 0 };
        self.admin_change(Request::RevokeSessions(req)).await
    }

    /// Creates an access token (ADR 0133) for `owner`, or for the caller
    /// with `None`; only a cluster admin names someone else. The secret is
    /// drawn here and only its hash is sent, so the returned text is the
    /// only place it exists: keep it, nobody can show it again. A retry
    /// after a lost answer may leave an extra token (the same secret hash
    /// under a later id), which its owner can list with
    /// [`describe_tokens`](Self::describe_tokens) and revoke.
    pub async fn create_token(
        &self,
        name: &str,
        owner: Option<&str>,
        lifetime: lotse_auth::token::Lifetime,
    ) -> Result<CreatedToken, ClientError> {
        let mut secret = [0u8; 32];
        self.rt.fill_secret(&mut secret);
        // The id is the cluster's, so the text is built from its answer.
        let token = lotse_auth::token::Token::new(0, secret);
        let req = Request::CreateToken(lotse_proto::CreateTokenRequest {
            name: name.into(),
            owner: owner.unwrap_or_default().into(),
            lifetime: lifetime.code(),
            secret_hash: Bytes::copy_from_slice(&token.hash()),
            kafka: None,
        });
        let r = self
            .retrying(|| async {
                match self.call_admin(&req).await? {
                    Response::CreateToken(r) => match self.admin_answer(r.error, r.leader_hint) {
                        Err(Attempt::Fail(ClientError::Broker { code, .. })) => {
                            Err(Attempt::Fail(ClientError::Broker { code, message: r.error_msg.clone() }))
                        }
                        Err(e) => Err(e),
                        Ok(()) => Ok(r),
                    },
                    other => Err(Attempt::Retry(format!("unexpected response {other:?}"))),
                }
            })
            .await?;
        let text = lotse_auth::token::Token::new(r.id, secret).text();
        Ok(CreatedToken { id: r.id, text, expires_at_ms: r.expires_at_ms })
    }

    /// Lists access tokens (ADR 0133): the caller's own, or with `owner` a
    /// user's, which only a cluster admin or viewer may see. Only metadata:
    /// no secret is kept anywhere to list.
    pub async fn describe_tokens(&self, owner: Option<&str>) -> Result<Vec<lotse_proto::TokenEntry>, ClientError> {
        let req = Request::DescribeTokens(lotse_proto::DescribeTokensRequest { owner: owner.map(str::to_string) });
        self.retrying(|| async {
            match self.call_admin_read(&req).await? {
                Response::DescribeTokens(d) => {
                    self.admin_answer(d.error, d.leader_hint)?;
                    Ok(d.tokens.clone())
                }
                other => Err(Attempt::Retry(format!("unexpected response {other:?}"))),
            }
        })
        .await
    }

    /// Revokes an access token (ADR 0133): sessions it opened end and it is
    /// refused from then on. Another user's token is unknown to the caller,
    /// unless a cluster admin asks.
    pub async fn revoke_token(&self, id: u64) -> Result<(), ClientError> {
        self.admin_change(Request::RevokeToken(lotse_proto::RevokeTokenRequest { id })).await
    }

    /// Sets (`Some`) or removes (`None`) a storage limit in bytes, every
    /// replica counted (ADR 0147): a tenant's own with an empty `prefix`,
    /// which needs the cluster-admin role, or one on the names starting
    /// with `prefix`, which a tenant admin of that tenant may set under
    /// their binding's prefix too, unless a cluster admin set it.
    pub async fn alter_quota(&self, tenant: &str, prefix: &str, bytes: Option<u64>) -> Result<(), ClientError> {
        let req = lotse_proto::AlterQuotaRequest { tenant: tenant.into(), prefix: prefix.into(), bytes };
        self.admin_change(Request::AlterQuota(req)).await
    }

    /// The storage limits and usage of `tenant`, or of every tenant the
    /// caller may see (ADR 0147), from the metadata leader, which counts
    /// the usage.
    pub async fn describe_quotas(
        &self,
        tenant: Option<&str>,
    ) -> Result<lotse_proto::DescribeQuotasResponse, ClientError> {
        let req = Request::DescribeQuotas(lotse_proto::DescribeQuotasRequest { tenant: tenant.map(str::to_string) });
        self.retrying(|| async {
            match self.call_admin(&req).await? {
                Response::DescribeQuotas(d) => {
                    self.admin_answer(d.error, d.leader_hint)?;
                    Ok(d)
                }
                other => Err(Attempt::Retry(format!("unexpected response {other:?}"))),
            }
        })
        .await
    }

    /// Adds Kafka ACLs to `tenant` (ADR 0156), all in one change; an entry
    /// already there stays as it is. Needs an admin role of the whole tenant
    /// or a cluster admin's, and cluster version 0.5 (`UNSUPPORTED_VERSION`
    /// before); an entry that could never match (such as `Group:*`) is
    /// refused with `INVALID_REQUEST`, as is a tenant over 10,000 entries.
    pub async fn create_acls(&self, tenant: &str, acls: Vec<lotse_auth::acl::Acl>) -> Result<(), ClientError> {
        let acls = acls.iter().map(acl_binding).collect();
        self.admin_change(Request::CreateAcls(lotse_proto::CreateAclsRequest { tenant: tenant.into(), acls })).await
    }

    /// `tenant`'s Kafka ACLs that `filter` matches (ADR 0156), in a fixed
    /// order. Needs the same role as [`Client::create_acls`].
    pub async fn describe_acls(
        &self,
        tenant: &str,
        filter: lotse_auth::acl::AclFilter,
    ) -> Result<Vec<lotse_auth::acl::Acl>, ClientError> {
        let req = Request::DescribeAcls(lotse_proto::DescribeAclsRequest {
            tenant: tenant.into(),
            filter: acl_filter(&filter),
        });
        self.retrying(|| async {
            match self.call_admin_read(&req).await? {
                Response::DescribeAcls(d) => {
                    self.acl_answer(d.error, d.leader_hint, d.error_msg)?;
                    d.acls.iter().map(acl_entry).collect()
                }
                other => Err(Attempt::Retry(format!("unexpected response {other:?}"))),
            }
        })
        .await
    }

    /// Removes `tenant`'s Kafka ACLs that any of `filters` matches (ADR
    /// 0156), all in one change, and names per filter, in their order, the
    /// entries it matched; an entry two filters match is named for each.
    /// Needs the same role and cluster version as [`Client::create_acls`].
    /// An attempt whose answer was lost may have removed them: the next
    /// finds them gone and names nothing for them.
    pub async fn delete_acls(
        &self,
        tenant: &str,
        filters: Vec<lotse_auth::acl::AclFilter>,
    ) -> Result<Vec<Vec<lotse_auth::acl::Acl>>, ClientError> {
        let filters = filters.iter().map(acl_filter).collect();
        let req = Request::DeleteAcls(lotse_proto::DeleteAclsRequest { tenant: tenant.into(), filters });
        self.retrying(|| async {
            match self.call_admin(&req).await? {
                Response::DeleteAcls(d) => {
                    self.acl_answer(d.error, d.leader_hint, d.error_msg)?;
                    d.results.iter().map(|acls| acls.iter().map(acl_entry).collect()).collect()
                }
                other => Err(Attempt::Retry(format!("unexpected response {other:?}"))),
            }
        })
        .await
    }

    /// Sets and removes Kafka group configs of `group` in the client's
    /// tenant, such as `share.delivery.count.limit`, all in one change: each
    /// key of `delete` returns to its default. Needs the tenant admin role on
    /// the group's name or a Kafka ACL `AlterConfigs` on the group, and
    /// cluster version 0.5 (`UNSUPPORTED_VERSION` before). A key Kafka does
    /// not define, a value Kafka would refuse or a key named twice is
    /// `INVALID_REQUEST`, with Kafka's message. With `validate_only` the
    /// change is checked and not made.
    pub async fn alter_group_configs(
        &self,
        group: &str,
        set: &[(&str, &str)],
        delete: &[&str],
        validate_only: bool,
    ) -> Result<(), ClientError> {
        let req = lotse_proto::AlterGroupConfigsRequest {
            group: group.into(),
            tenant: self.cfg.tenant.clone(),
            set: set.iter().map(|(k, v)| (k.to_string(), v.to_string())).collect(),
            delete: delete.iter().map(|k| k.to_string()).collect(),
            validate_only,
        };
        self.admin_change(Request::AlterGroupConfigs(req)).await
    }

    /// The Kafka group configs in force for `groups` of the client's tenant,
    /// in their order: every config Kafka defines, with its value and where
    /// it comes from (`lotse_proto::group_config_source`). Needs a role that
    /// sees every group named, or a Kafka ACL `DescribeConfigs` on each.
    pub async fn describe_group_configs(
        &self,
        groups: &[&str],
    ) -> Result<Vec<lotse_proto::GroupConfigsResult>, ClientError> {
        let req = Request::DescribeGroupConfigs(lotse_proto::DescribeGroupConfigsRequest {
            groups: groups.iter().map(|g| g.to_string()).collect(),
            tenant: self.cfg.tenant.clone(),
        });
        self.retrying(|| async {
            match self.call_admin_read(&req).await? {
                Response::DescribeGroupConfigs(d) => {
                    self.acl_answer(d.error, d.leader_hint, d.error_msg)?;
                    Ok(d.groups)
                }
                other => Err(Attempt::Retry(format!("unexpected response {other:?}"))),
            }
        })
        .await
    }

    /// [`Client::admin_answer`], a refusal carrying the broker's reason.
    fn acl_answer(&self, error: ErrorCode, hint: Option<LeaderHint>, why: Option<String>) -> Result<(), Attempt> {
        match self.admin_answer(error, hint) {
            Err(Attempt::Fail(ClientError::Broker { code, .. })) => {
                Err(Attempt::Fail(ClientError::Broker { code, message: why }))
            }
            other => other,
        }
    }

    /// Sets a byte rate on each node (ADR 0148), in and out in bytes per
    /// second, `None` for no limit that way; both `None` removes it. With
    /// no `subject` it is the tenant's own, which needs the cluster-admin
    /// role; with one, a user's or IdP group's traffic in the tenant (each
    /// member of a group on their own), which an admin of the whole tenant
    /// may set too, unless a cluster admin set it.
    pub async fn alter_rate(
        &self,
        tenant: &str,
        subject: Option<lotse_auth::roles::Subject>,
        in_bps: Option<u64>,
        out_bps: Option<u64>,
    ) -> Result<(), ClientError> {
        let req = lotse_proto::AlterRateRequest {
            tenant: tenant.into(),
            subject: subject.map(subject_ref),
            in_bps,
            out_bps,
            directions: None,
        };
        self.admin_change(Request::AlterRate(req)).await
    }

    /// Sets (`Some`) or removes (`None`) how many connections a user, each
    /// member of an IdP group, or with no `subject` every principal by
    /// default, may hold open on one node (ADR 0148). Needs the
    /// cluster-admin role.
    pub async fn alter_connection_limit(
        &self,
        subject: Option<lotse_auth::roles::Subject>,
        max: Option<u32>,
    ) -> Result<(), ClientError> {
        let req = lotse_proto::AlterConnectionLimitRequest { subject: subject.map(subject_ref), max };
        self.admin_change(Request::AlterConnectionLimit(req)).await
    }

    /// The rates of `tenant`, or of every tenant the caller may see, and
    /// the connection limits that concern the caller (every one for a
    /// cluster admin or viewer), as a node applied them (ADR 0148).
    pub async fn describe_limits(
        &self,
        tenant: Option<&str>,
    ) -> Result<lotse_proto::DescribeLimitsResponse, ClientError> {
        let req = Request::DescribeLimits(lotse_proto::DescribeLimitsRequest { tenant: tenant.map(str::to_string) });
        self.retrying(|| async {
            match self.call_admin(&req).await? {
                Response::DescribeLimits(d) => {
                    self.admin_answer(d.error, d.leader_hint)?;
                    Ok(d)
                }
                other => Err(Attempt::Retry(format!("unexpected response {other:?}"))),
            }
        })
        .await
    }

    /// Revokes one client certificate (ADR 0090): each node ends the
    /// connections that showed it and refuses it from then on, until it
    /// expires at `not_after_ms` (ms since the Unix epoch). `issuer` is the
    /// SHA-256 of the issuer's DER name and authority key identifier (ADR 0096) and `serial` the serial, as
    /// [`lotse_rt::CertInfo`] has them. The CRL file stays as it is. Needs
    /// the cluster-admin role.
    pub async fn revoke_certificate(
        &self,
        issuer: [u8; 32],
        serial: &[u8],
        not_after_ms: u64,
        reason: &str,
    ) -> Result<(), ClientError> {
        let req = lotse_proto::RevokeCertificateRequest {
            issuer: Bytes::copy_from_slice(&issuer),
            serial: Bytes::copy_from_slice(serial),
            not_after_ms,
            reason: reason.into(),
        };
        self.admin_change(Request::RevokeCertificate(req)).await
    }

    /// The cluster's nodes, as the metadata group knows them.
    pub async fn describe_nodes(&self) -> Result<Vec<NodeEntry>, ClientError> {
        self.nodes_answer(DescribeNodesRequest::default()).await
    }

    /// Internal, for nodes (ADR 0105): the cluster's nodes from a replica
    /// of the metadata group that has applied at least `index`, so the
    /// answer is at least as new as the asking node's own metadata state:
    /// the leader or, with a zone, a node in it that has also applied every
    /// metadata index this client saw.
    pub async fn describe_nodes_since(&self, index: u64) -> Result<Vec<NodeEntry>, ClientError> {
        self.nodes_answer(DescribeNodesRequest { applied_at_least: Some(index) }).await
    }

    async fn nodes_answer(&self, req: DescribeNodesRequest) -> Result<Vec<NodeEntry>, ClientError> {
        let req = Request::DescribeNodes(req);
        self.retrying(|| async {
            match self.call_admin_read(&req).await? {
                Response::DescribeNodes(d) => {
                    self.admin_answer(d.error, d.leader_hint)?;
                    Ok(d.nodes)
                }
                other => Err(Attempt::Retry(format!("unexpected response {other:?}"))),
            }
        })
        .await
    }

    /// Internal, for nodes: reports that `group` has exactly `voters`.
    pub async fn settle_voters(&self, group: u64, voters: Vec<u64>) -> Result<(), ClientError> {
        self.admin_change(Request::SettleVoters(SettleVotersRequest { group, voters })).await
    }

    /// Internal, for nodes: tells the metadata group that `node_id`, this
    /// node, went low on disk or back (ADR 0124).
    pub async fn report_disk(&self, node_id: u32, low: bool) -> Result<(), ClientError> {
        self.admin_change(Request::ReportDisk(lotse_proto::ReportDiskRequest { node_id, low })).await
    }

    /// Takes the cluster's restart turn for node `node_id` (ADR 0127), asked
    /// of that node itself, once: it checks that no group of its loses a
    /// quorum without it, then claims the turn. `Ok` once it holds the
    /// turn; [`ErrorCode::TURN_UNAVAILABLE`] with the reason while it cannot
    /// have it. The caller asks again later; `lotse turn take` does.
    pub async fn take_turn(&self, node_id: u32) -> Result<(), ClientError> {
        let m = self.metadata(&[]).await?;
        let b = m.brokers.iter().find(|b| b.node_id == node_id).ok_or_else(|| ClientError::Broker {
            code: ErrorCode::INVALID_REQUEST,
            message: Some(format!("the cluster's metadata names no node {node_id}")),
        })?;
        let addr = format!("{}:{}", b.host, b.port);
        let req =
            Request::Turn(lotse_proto::TurnRequest { node_id, action: lotse_proto::turn_action::TAKE, instance: 0 });
        match self.call(&addr, &req).await {
            Ok(Response::Admin(a)) if a.error == ErrorCode::NONE => Ok(()),
            Ok(Response::Admin(a)) => Err(ClientError::Broker { code: a.error, message: a.error_msg }),
            Ok(Response::Error(code)) => Err(ClientError::Broker { code, message: None }),
            Ok(other) => Err(ClientError::NoAnswer(node_id, format!("unexpected response {other:?}"))),
            Err(e) => Err(ClientError::NoAnswer(node_id, format!("{addr}: {e}"))),
        }
    }

    /// Internal, for nodes: claims the restart turn for `node_id`, this
    /// node, under the instance of its process (ADR 0127).
    pub async fn claim_turn(&self, node_id: u32, instance: u64) -> Result<(), ClientError> {
        let action = lotse_proto::turn_action::CLAIM;
        self.admin_change(Request::Turn(lotse_proto::TurnRequest { node_id, action, instance })).await
    }

    /// Gives back the restart turn node `node_id` holds (ADR 0127): asked
    /// by the node itself, once it restarted and is ready, or with its
    /// certificate from its machine (`lotse turn release`). A cluster admin
    /// gives back any node's turn with [`Client::alter_upgrade`].
    pub async fn release_turn(&self, node_id: u32) -> Result<(), ClientError> {
        let action = lotse_proto::turn_action::RELEASE;
        self.admin_change(Request::Turn(lotse_proto::TurnRequest { node_id, action, instance: 0 })).await
    }

    /// Internal, for nodes: reports this node's release and the cluster
    /// versions it runs with (ADR 0127).
    pub async fn report_version(
        &self,
        node_id: u32,
        release: &str,
        oldest: u32,
        newest: u32,
    ) -> Result<(), ClientError> {
        let req = lotse_proto::ReportVersionRequest { node_id, release: release.to_string(), oldest, newest };
        self.admin_change(Request::ReportVersion(req)).await
    }

    /// Pauses or resumes restart turns, gives back the turn a node holds, or
    /// raises the cluster version (ADR 0127); one of them per call. Needs
    /// the cluster-admin role.
    pub async fn alter_upgrade(&self, change: lotse_proto::AlterUpgradeRequest) -> Result<(), ClientError> {
        self.admin_change(Request::AlterUpgrade(change)).await
    }

    /// Where a rolling upgrade stands (ADR 0127): the cluster version, the
    /// turn, the pause and each node's versions. Needs the cluster-admin or
    /// cluster-viewer role.
    pub async fn describe_upgrade(&self) -> Result<lotse_proto::DescribeUpgradeResponse, ClientError> {
        let req = Request::DescribeUpgrade(lotse_proto::DescribeUpgradeRequest);
        self.retrying(|| async {
            match self.call_admin_read(&req).await? {
                Response::DescribeUpgrade(d) => {
                    self.admin_answer(d.error, d.leader_hint)?;
                    Ok(d)
                }
                other => Err(Attempt::Retry(format!("unexpected response {other:?}"))),
            }
        })
        .await
    }

    /// Internal, for nodes: reports client certificates the node accepted
    /// (ADR 0091).
    pub async fn record_certificates(
        &self,
        certificates: Vec<lotse_proto::SeenCertificate>,
    ) -> Result<(), ClientError> {
        self.admin_change(Request::RecordCertificates(lotse_proto::RecordCertificatesRequest { certificates })).await
    }

    /// The client certificates the cluster has seen or had revoked, by
    /// expiry (ADR 0091). Needs the cluster-admin role.
    pub async fn describe_certificates(&self) -> Result<lotse_proto::DescribeCertificatesResponse, ClientError> {
        let req = Request::DescribeCertificates(lotse_proto::DescribeCertificatesRequest);
        self.retrying(|| async {
            match self.call_admin_read(&req).await? {
                Response::DescribeCertificates(d) => {
                    self.admin_answer(d.error, d.leader_hint)?;
                    Ok(d)
                }
                other => Err(Attempt::Retry(format!("unexpected response {other:?}"))),
            }
        })
        .await
    }

    /// Asks the CA holder for a client certificate for `principal`, with a
    /// PKCS#10 signing request in DER form (ADR 0092). The private key stays
    /// with whoever made the request. A cluster admin asks in any name;
    /// anyone else only in their own, and a new request replaces their
    /// pending one (ADR 0119).
    pub async fn request_certificate(&self, principal: &str, csr: Vec<u8>) -> Result<(), ClientError> {
        self.admin_change(Request::RequestCertificate(lotse_proto::RequestCertificateRequest {
            principal: principal.into(),
            csr: csr.into(),
        }))
        .await
    }

    /// Renews the client certificate the connections are made with (ADR
    /// 0123): makes a new P-256 key, asks the metadata leader to sign a
    /// certificate for it with the cluster's renewal CA, and returns the
    /// key and the certificate chain as PEM, for the caller to write where
    /// its TLS configuration reads them. The certificate must be in its
    /// renewal window: its last 30 days, or past two thirds of its
    /// validity. A retry after a lost answer renews again; the earlier
    /// renewal then stops working, so use only the one returned.
    pub async fn renew_certificate(&self) -> Result<RenewedCertificate, ClientError> {
        let key = loop {
            let mut secret = [0u8; 32];
            self.rt.fill_secret(&mut secret);
            if let Some(key) = lotse_auth::renew::new_key(&secret, "renewal") {
                break key.map_err(|e| ClientError::Broker {
                    code: ErrorCode::INVALID_REQUEST,
                    message: Some(e.to_string()),
                })?;
            }
        };
        let req = Request::RenewCertificate(lotse_proto::RenewCertificateRequest { csr: key.csr.into() });
        let r = self
            .retrying(|| async {
                match self.call_admin(&req).await? {
                    Response::RenewCertificate(r) => match self.admin_answer(r.error, r.leader_hint) {
                        Err(Attempt::Fail(ClientError::Broker { code, .. })) => {
                            Err(Attempt::Fail(ClientError::Broker { code, message: r.error_msg.clone() }))
                        }
                        Err(e) => Err(e),
                        Ok(()) => Ok(r),
                    },
                    other => Err(Attempt::Retry(format!("unexpected response {other:?}"))),
                }
            })
            .await?;
        let chain_pem = r.chain.iter().map(|c| lotse_auth::renew::pem("CERTIFICATE", c)).collect();
        Ok(RenewedCertificate { key_pem: key.key_pem, chain_pem, not_after_ms: r.not_after_ms })
    }

    /// Renews the client certificate as [`Client::renew_certificate`] does,
    /// but only once its window is open by this client's clock: `leaf` is
    /// the certificate the connections are made with, DER. `None` before
    /// the window opens, without asking the cluster, so a timer may call it
    /// as often as it likes (ADR 0123).
    pub async fn renew_certificate_if_due(&self, leaf: &[u8]) -> Result<Option<RenewedCertificate>, ClientError> {
        let facts = lotse_auth::x509::facts(leaf).ok_or_else(|| ClientError::Broker {
            code: ErrorCode::INVALID_REQUEST,
            message: Some("the certificate to renew does not parse as X.509".into()),
        })?;
        let now = u64::try_from(self.rt.unix_time().as_millis()).unwrap_or(u64::MAX);
        if !lotse_auth::renew::may_renew(facts.not_before_ms, facts.not_after_ms, now) {
            return Ok(None);
        }
        self.renew_certificate().await.map(Some)
    }

    /// The certificate requests, newest first (ADR 0092): all of them for a
    /// cluster admin, the caller's own for anyone else (ADR 0119).
    pub async fn describe_certificate_requests(
        &self,
    ) -> Result<lotse_proto::DescribeCertificateRequestsResponse, ClientError> {
        let req = Request::DescribeCertificateRequests(lotse_proto::DescribeCertificateRequestsRequest);
        self.retrying(|| async {
            match self.call_admin_read(&req).await? {
                Response::DescribeCertificateRequests(d) => {
                    self.admin_answer(d.error, d.leader_hint)?;
                    Ok(d)
                }
                other => Err(Attempt::Retry(format!("unexpected response {other:?}"))),
            }
        })
        .await
    }

    /// Records the certificate the CA holder signed for a request (ADR 0092).
    /// Needs the cluster-admin role.
    pub async fn record_certificate(&self, req: lotse_proto::RecordCertificateRequest) -> Result<(), ClientError> {
        self.admin_change(Request::RecordCertificate(req)).await
    }

    /// Adds and removes role bindings; removals first.
    pub async fn alter_role_bindings(
        &self,
        add: Vec<RoleBindingData>,
        remove: Vec<RoleBindingData>,
    ) -> Result<(), ClientError> {
        self.admin_change(Request::AlterRoleBindings(AlterRoleBindingsRequest { add, remove })).await
    }

    /// Every role binding, each with where it comes from
    /// ([`lotse_proto::config_source`]).
    pub async fn describe_role_bindings(&self) -> Result<Vec<(RoleBindingData, u8)>, ClientError> {
        let req = Request::DescribeRoleBindings(DescribeRoleBindingsRequest);
        self.retrying(|| async {
            match self.call_admin_read(&req).await? {
                Response::DescribeRoleBindings(d) => {
                    self.admin_answer(d.error, d.leader_hint)?;
                    Ok(d.bindings)
                }
                other => Err(Attempt::Retry(format!("unexpected response {other:?}"))),
            }
        })
        .await
    }

    /// Who this client acts as, and the role bindings that apply.
    pub async fn who_am_i(&self) -> Result<WhoAmIResponse, ClientError> {
        let req = Request::WhoAmI(WhoAmIRequest);
        self.retrying(|| async {
            match self.call_admin(&req).await? {
                Response::WhoAmI(w) => Ok(w),
                other => Err(Attempt::Retry(format!("unexpected response {other:?}"))),
            }
        })
        .await
    }

    /// An admin change answered with `AdminResponse`.
    async fn admin_change(&self, req: Request) -> Result<(), ClientError> {
        self.retrying(|| async {
            match self.call_admin(&req).await? {
                Response::Admin(a) => match self.admin_answer(a.error, a.leader_hint) {
                    Err(Attempt::Fail(ClientError::Broker { code, .. })) => {
                        Err(Attempt::Fail(ClientError::Broker { code, message: a.error_msg.clone() }))
                    }
                    other => other,
                },
                other => Err(Attempt::Retry(format!("unexpected response {other:?}"))),
            }
        })
        .await
    }

    /// The users with a SCRAM credential, configured and set at runtime.
    pub async fn describe_users(&self) -> Result<Vec<UserEntry>, ClientError> {
        let req = Request::DescribeUsers(DescribeUsersRequest::default());
        self.retrying(|| async {
            match self.call_admin_read(&req).await? {
                Response::DescribeUsers(d) => {
                    self.admin_answer(d.error, d.leader_hint)?;
                    Ok(d.users)
                }
                other => Err(Attempt::Retry(format!("unexpected response {other:?}"))),
            }
        })
        .await
    }

    /// Every node's metrics, asked of each node directly, for every node
    /// the cluster's metadata names: each with its answer, or why there is
    /// none. Counters grow from each node's start; see `DescribeMetrics`.
    pub async fn node_metrics(&self) -> Result<Vec<(u32, Result<DescribeMetricsResponse, ClientError>)>, ClientError> {
        let m = self.metadata(&[]).await?;
        let mut out = Vec::with_capacity(m.brokers.len());
        for b in &m.brokers {
            let addr = format!("{}:{}", b.host, b.port);
            let res = match self.call(&addr, &Request::DescribeMetrics(DescribeMetricsRequest)).await {
                Ok(Response::DescribeMetrics(r)) if r.error == ErrorCode::NONE => Ok(*r),
                Ok(Response::DescribeMetrics(r)) => Err(ClientError::Broker { code: r.error, message: None }),
                Ok(Response::Error(code)) => Err(ClientError::Broker { code, message: None }),
                Ok(other) => Err(ClientError::NoAnswer(b.node_id, format!("unexpected response {other:?}"))),
                Err(e) => Err(ClientError::NoAnswer(b.node_id, format!("{addr}: {e}"))),
            };
            out.push((b.node_id, res));
        }
        Ok(out)
    }

    /// Every node's open client sessions, asked of each node directly, for
    /// every node the cluster's metadata names: each with its answer, or why
    /// there is none (ADR 0121). A cluster admin or viewer gets every
    /// session, anyone else those made with their own name.
    pub async fn node_sessions(
        &self,
    ) -> Result<Vec<(u32, Result<DescribeSessionsResponse, ClientError>)>, ClientError> {
        let m = self.metadata(&[]).await?;
        let mut out = Vec::with_capacity(m.brokers.len());
        for b in &m.brokers {
            let addr = format!("{}:{}", b.host, b.port);
            let res = match self.call(&addr, &Request::DescribeSessions(DescribeSessionsRequest)).await {
                Ok(Response::DescribeSessions(r)) if r.error == ErrorCode::NONE => Ok(r),
                Ok(Response::DescribeSessions(r)) => Err(ClientError::Broker { code: r.error, message: None }),
                Ok(Response::Error(code)) => Err(ClientError::Broker { code, message: None }),
                Ok(other) => Err(ClientError::NoAnswer(b.node_id, format!("unexpected response {other:?}"))),
                Err(e) => Err(ClientError::NoAnswer(b.node_id, format!("{addr}: {e}"))),
            };
            out.push((b.node_id, res));
        }
        Ok(out)
    }

    /// The id of the resource called `name`, asking every broker before
    /// calling it unknown.
    pub(crate) async fn resource_id(&self, name: &str) -> Result<u64, ClientError> {
        let m = self.metadata_from_all(&[name]).await;
        let found = m.resources.iter().find(|r| r.name == name && r.error == ErrorCode::NONE);
        found.map(|r| r.resource_id).ok_or_else(|| ClientError::UnknownStream(name.into(), 0))
    }

    async fn binding(
        &self,
        exchange: &str,
        queue: &str,
        key: &str,
        header_match: Vec<(Bytes, Option<Bytes>)>,
        match_all: bool,
        unbind: bool,
    ) -> Result<(), ClientError> {
        let m = self.metadata_from_all(&[exchange, queue]).await;
        let id = |name: &str| m.resources.iter().find(|r| r.name == name).map(|r| r.resource_id);
        let (Some(exchange_id), Some(queue_id)) = (id(exchange), id(queue)) else {
            return Err(ClientError::UnknownStream(format!("{exchange} or {queue}"), 0));
        };
        let b = BindRequest { exchange_id, queue_id, binding_key: key.into(), header_match, match_all };
        let req = if unbind { Request::Unbind(b) } else { Request::Bind(b) };
        self.retrying(|| async {
            match self.call_admin(&req).await? {
                Response::Outcome(o) => self.admin_answer(o.error, o.leader_hint).map(|_| ()),
                other => Err(Attempt::Retry(format!("unexpected response {other:?}"))),
            }
        })
        .await?;
        // Publishing routes by the bindings it has seen: see the new ones.
        self.exchanges.lock().expect("exchanges lock").remove(exchange);
        Ok(())
    }

    async fn create(&self, name: &str, req: &Request) -> Result<u64, ClientError> {
        let id = self
            .retrying(|| async {
                match self.call_admin(req).await? {
                    Response::Create(c) => match self.admin_answer(c.error, c.leader_hint) {
                        Ok(()) => Ok(c.resource_id),
                        Err(Attempt::Fail(ClientError::Broker { code: ErrorCode::RESOURCE_EXISTS, .. })) => {
                            Err(Attempt::Fail(ClientError::ResourceExists {
                                name: name.into(),
                                resource_id: c.resource_id,
                            }))
                        }
                        Err(Attempt::Fail(ClientError::Broker { code, .. })) => {
                            Err(Attempt::Fail(ClientError::Broker { code, message: c.error_msg.clone() }))
                        }
                        Err(e) => Err(e),
                    },
                    other => Err(Attempt::Retry(format!("unexpected response {other:?}"))),
                }
            })
            .await?;
        Ok(id)
    }

    /// Maps an admin answer: retriable errors (following a leader hint) and
    /// failures.
    fn admin_answer(&self, error: ErrorCode, hint: Option<LeaderHint>) -> Result<(), Attempt> {
        match error {
            ErrorCode::NONE => Ok(()),
            code if code.retriable() => {
                *self.metadata_leader.lock().expect("leader lock") = hint.map(|h| h.leader);
                Err(Attempt::RetryMaybeDone(code.to_string()))
            }
            code => Err(Attempt::Fail(ClientError::Broker { code, message: None })),
        }
    }

    /// Learns the address of node `node` from the first broker whose
    /// metadata lists it. Not from the first broker that answers: one that
    /// lags (cut off from the metadata group) may not know the leader the
    /// others name, and would answer first every time. Only that address is
    /// taken; what else the answer says is left alone.
    async fn find_broker(&self, node: u32) {
        let mut addrs: Vec<String> = self.brokers.lock().expect("brokers lock").values().cloned().collect();
        addrs.extend(self.cfg.bootstrap.iter().cloned());
        addrs.sort();
        addrs.dedup();
        for addr in addrs {
            let req = Request::Metadata(lotse_proto::MetadataRequest { names: vec![] });
            let Ok(Response::Metadata(m)) = self.call(&addr, &req).await else { continue };
            if let Some(b) = m.brokers.iter().find(|b| b.node_id == node) {
                self.brokers.lock().expect("brokers lock").insert(node, format!("{}:{}", b.host, b.port));
                return;
            }
        }
    }

    /// An admin read (one of the zone reads): to the lowest-id node in this
    /// client's zone, which answers once it has applied what this client
    /// saw (the zone reads design). A refusal, an error or a failed call
    /// sends that one read to the metadata leader, whom a refusal may name,
    /// with the same indexes: a leader deposed without knowing it refuses
    /// a read it has not applied (ADR 0141), so the retry finds the new
    /// one. The next read tries the zone again.
    async fn call_admin_read(&self, req: &Request) -> Result<Response, Attempt> {
        let mut at_least = Vec::new();
        if let Some(zone) = self.cfg.zone.as_deref() {
            at_least = self.indexes.snapshot();
            let listed = self.listed.lock().expect("listed lock").clone();
            let node = zone::zone_node(zone, listed, &self.zones.lock().expect("zones lock"));
            let addr = node.and_then(|n| self.brokers.lock().expect("brokers lock").get(&n).cloned());
            if let Some(addr) = addr {
                match self.call_with(&addr, req, &at_least).await {
                    Ok(resp) if !zone::refused(&resp) => return Ok(resp),
                    Ok(resp) => {
                        if let Some(hint) = zone::leader_hint(&resp) {
                            *self.metadata_leader.lock().expect("leader lock") = Some(hint.leader);
                        }
                    }
                    Err(_) => {}
                }
            }
        }
        self.call_admin_with(req, &at_least).await
    }

    /// Sends an admin request to the metadata leader, or any broker if it
    /// is not known.
    async fn call_admin(&self, req: &Request) -> Result<Response, Attempt> {
        self.call_admin_with(req, &[]).await
    }

    /// [`Client::call_admin`] with the request header's `read_at_least`;
    /// empty, no tag.
    async fn call_admin_with(&self, req: &Request, read_at_least: &[GroupIndex]) -> Result<Response, Attempt> {
        self.call_leader(&self.metadata_leader, req, read_at_least).await
    }

    /// Sends `req` to the leader `slot` remembers, or to a broker in turn
    /// while none is known; a broken call forgets the leader.
    async fn call_leader(
        &self,
        slot: &std::sync::Mutex<Option<u32>>,
        req: &Request,
        read_at_least: &[GroupIndex],
    ) -> Result<Response, Attempt> {
        let leader = *slot.lock().expect("leader lock");
        // A leader whose address this client has not seen (a node added
        // since it last asked): learn the cluster's nodes first, or it
        // keeps asking the others. If the broker that answers does not know
        // it either (one that lags), ask the others for its address.
        let unknown = |l: &u32| !self.brokers.lock().expect("brokers lock").contains_key(l);
        if let Some(l) = leader.filter(unknown) {
            let _ = self.metadata(&[]).await;
            if unknown(&l) {
                self.find_broker(l).await;
            }
        }
        let addr = match leader.and_then(|l| self.brokers.lock().expect("brokers lock").get(&l).cloned()) {
            Some(a) => a,
            None => {
                let known: Vec<String> = self.brokers.lock().expect("brokers lock").values().cloned().collect();
                let pool = if known.is_empty() { self.cfg.bootstrap.clone() } else { known };
                // No address at all: nothing to ask yet. Retried until
                // `retry_for` runs out, as when every broker is down.
                if pool.is_empty() {
                    return Err(Attempt::Retry("no broker address is known: bootstrap is empty".into()));
                }
                let n = self.admin_turn.fetch_add(1, std::sync::atomic::Ordering::Relaxed) as usize;
                pool[n % pool.len()].clone()
            }
        };
        match self.call_with(&addr, req, read_at_least).await {
            Ok(r) => Ok(r),
            Err(e @ (CallError::Denied(_) | CallError::Refused(..))) => Err(e.into()),
            Err(e) => {
                *slot.lock().expect("leader lock") = None;
                // The request may have arrived: a retry finds what it did.
                Err(Attempt::RetryMaybeDone(e.to_string()))
            }
        }
    }

    /// Audit events (ADR 0149): from `req.from` on, those that match its
    /// filters and that the signed-in principal may see; `next` says where
    /// to go on from. Read on the audit group's leader.
    pub async fn describe_audit(&self, req: DescribeAuditRequest) -> Result<DescribeAuditResponse, ClientError> {
        let req = Request::DescribeAudit(req);
        self.retrying(|| async {
            match self.call_leader(&self.audit_leader, &req, &[]).await? {
                Response::DescribeAudit(d) => match d.error {
                    ErrorCode::NONE => Ok(d),
                    code if code.retriable() => {
                        *self.audit_leader.lock().expect("leader lock") = d.leader_hint.map(|h| h.leader);
                        Err(Attempt::Retry(code.to_string()))
                    }
                    code => Err(Attempt::Fail(ClientError::Broker { code, message: None })),
                },
                other => Err(Attempt::Retry(format!("unexpected response {other:?}"))),
            }
        })
        .await
    }

    /// Checks the audit log's chain from `from` (its start if `None`):
    /// every record must name the hash of the one before. Needs a principal
    /// that sees every event (cluster admin or auditor); the first record's
    /// `prev_hash` is the anchor the check starts from.
    pub async fn verify_audit(&self, from: Option<u64>) -> Result<AuditVerified, ClientError> {
        let mut out = AuditVerified { checked: 0, anchor: Bytes::new(), broken_at: None };
        let mut last: Option<Bytes> = None;
        let mut at = from;
        loop {
            let page = self
                .describe_audit(DescribeAuditRequest {
                    from: at,
                    limit: 0,
                    tenant: None,
                    principal: None,
                    kind: None,
                    since_ms: None,
                    until_ms: None,
                })
                .await?;
            if !check_chain(&page.records, &mut last, &mut out) {
                return Ok(out);
            }
            if page.records.is_empty() || Some(page.next) == at {
                return Ok(out);
            }
            at = Some(page.next);
        }
    }

    /// Internal, for nodes: an admin write a client sent the node, for the
    /// metadata leader to run as the principal `req` names (ADR 0152);
    /// `leader` the metadata leader as the node knows it. The leader's answer
    /// frame to the inner request. Sent again only when it was refused
    /// before anything was done; once it may have arrived, a lost answer is
    /// [`ClientError::Unknown`], so a write is never carried out twice.
    pub async fn forward(&self, leader: Option<u32>, req: lotse_proto::ForwardRequest) -> Result<Bytes, ClientError> {
        if leader.is_some() {
            *self.metadata_leader.lock().expect("leader lock") = leader;
        }
        let req = Request::Forward(req);
        self.retrying(|| async {
            match self.call_admin(&req).await {
                Ok(Response::Forward(f)) => Ok(f.response),
                Ok(other) => Err(Attempt::Fail(ClientError::Unknown(format!("unexpected response {other:?}")))),
                Err(Attempt::Fail(ClientError::Broker { code: ErrorCode::NOT_LEADER, message })) => {
                    *self.metadata_leader.lock().expect("leader lock") = None;
                    Err(Attempt::Retry(message.unwrap_or_else(|| "not the metadata leader".into())))
                }
                Err(Attempt::RetryMaybeDone(why)) => Err(Attempt::Fail(ClientError::Unknown(why))),
                Err(e) => Err(e),
            }
        })
        .await
    }

    /// Internal, for nodes: audit events, in the audit log's encoding, for
    /// the audit group's leader to chain and append (ADR 0149). `Ok` once
    /// they are applied; sent again after a lost answer, which the leader
    /// recognises.
    pub async fn append_audit(&self, events: Vec<Bytes>) -> Result<(), ClientError> {
        let req = Request::AppendAudit(lotse_proto::AppendAuditRequest { events });
        self.retrying(|| async {
            match self.call_leader(&self.audit_leader, &req, &[]).await? {
                Response::Admin(a) => match a.error {
                    ErrorCode::NONE => Ok(()),
                    code if code.retriable() => {
                        *self.audit_leader.lock().expect("leader lock") = a.leader_hint.map(|h| h.leader);
                        Err(Attempt::RetryMaybeDone(code.to_string()))
                    }
                    code => Err(Attempt::Fail(ClientError::Broker { code, message: a.error_msg.clone() })),
                },
                other => Err(Attempt::Retry(format!("unexpected response {other:?}"))),
            }
        })
        .await
    }
}

/// Checks that each of `records` names the hash of the one before, `last`
/// being the hash of the record before them (none at the start); counts
/// into `out`, notes the anchor and the first break there. `false` once
/// the chain is broken.
pub(crate) fn check_chain(
    records: &[lotse_proto::AuditRecord],
    last: &mut Option<Bytes>,
    out: &mut AuditVerified,
) -> bool {
    for r in records {
        match last.as_ref() {
            None => out.anchor = r.prev_hash.clone(),
            Some(h) if *h != r.prev_hash => {
                out.broken_at = Some((r.offset, h.clone(), r.prev_hash.clone()));
                return false;
            }
            Some(_) => {}
        }
        *last = Some(r.hash.clone());
        out.checked += 1;
    }
    true
}

/// What [`Client::verify_audit`] found (ADR 0149).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AuditVerified {
    /// Records checked.
    pub checked: u64,
    /// The first record's `prev_hash`: where the check started from.
    pub anchor: Bytes,
    /// The first break: the record's offset, the hash the record before
    /// has, and the one this record names.
    pub broken_at: Option<(u64, Bytes, Bytes)>,
}

/// A renewed client certificate (ADR 0123).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RenewedCertificate {
    /// The new private key, PKCS #8 PEM.
    pub key_pem: String,
    /// The new certificate and then the renewal CA's, PEM: what to show
    /// with the new key from now on.
    pub chain_pem: String,
    /// Millisecond the new certificate stops being valid in, since the Unix
    /// epoch.
    pub not_after_ms: u64,
}

/// An access token just created (ADR 0133).
#[derive(Clone, PartialEq, Eq)]
pub struct CreatedToken {
    /// Names the token; listed with [`Client::describe_tokens`].
    pub id: u64,
    /// The token's text, `lotse_tok_...`: shown once, the cluster keeps
    /// only its hash.
    pub text: String,
    /// Millisecond the token stops being valid in, since the Unix epoch.
    pub expires_at_ms: u64,
}

// By hand: a derived `Debug` would put the text into logs.
impl std::fmt::Debug for CreatedToken {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("CreatedToken")
            .field("id", &self.id)
            .field("expires_at_ms", &self.expires_at_ms)
            .finish_non_exhaustive()
    }
}

fn subject_ref(s: lotse_auth::roles::Subject) -> lotse_proto::SubjectRef {
    match s {
        lotse_auth::roles::Subject::User(name) => lotse_proto::SubjectRef { group: false, name },
        lotse_auth::roles::Subject::Group(name) => lotse_proto::SubjectRef { group: true, name },
    }
}

/// A Kafka ACL entry as the protocol carries it (ADR 0156).
fn acl_binding(a: &lotse_auth::acl::Acl) -> lotse_proto::AclBinding {
    lotse_proto::AclBinding {
        resource_type: a.resource_type.code(),
        resource_name: a.resource_name.clone(),
        pattern: a.pattern.code(),
        principal: a.principal.clone(),
        host: a.host.clone(),
        operation: a.operation.code(),
        permission: a.permission.code(),
    }
}

/// The entry a broker names; one with a code this client does not know is
/// an answer it cannot read.
fn acl_entry(b: &lotse_proto::AclBinding) -> Result<lotse_auth::acl::Acl, Attempt> {
    use lotse_auth::acl::{Acl, AclOperation, PatternType, Permission, ResourceType};
    let unknown = || Attempt::Retry(format!("an ACL this client cannot read: {b:?}"));
    Ok(Acl {
        resource_type: ResourceType::from_code(b.resource_type).ok_or_else(unknown)?,
        resource_name: b.resource_name.clone(),
        pattern: PatternType::from_code(b.pattern).ok_or_else(unknown)?,
        principal: b.principal.clone(),
        host: b.host.clone(),
        operation: AclOperation::from_code(b.operation).ok_or_else(unknown)?,
        permission: Permission::from_code(b.permission).ok_or_else(unknown)?,
    })
}

/// A filter as the protocol carries it: `None` as `ANY`, `matching` as
/// Kafka's `MATCH`.
fn acl_filter(f: &lotse_auth::acl::AclFilter) -> lotse_proto::AclFilter {
    use lotse_proto::acl_code::{ANY, MATCH};
    let pattern = if f.matching { MATCH } else { f.pattern.map_or(ANY, |p| p.code()) };
    lotse_proto::AclFilter {
        resource_type: f.resource_type.map_or(ANY, |t| t.code()),
        resource_name: f.resource_name.clone(),
        pattern,
        principal: f.principal.clone(),
        host: f.host.clone(),
        operation: f.operation.map_or(ANY, |o| o.code()),
        permission: f.permission.map_or(ANY, |p| p.code()),
    }
}
