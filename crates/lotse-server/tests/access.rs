//! Who may do what, on a cluster that requires authentication: a cluster
//! admin from the configuration creates a tenant, grants roles in it
//! (one limited to a name prefix) and takes one back; each principal then
//! tries what its role allows and what it does not.
//!
//! Checked: every request needs the role for it, in the resource's tenant
//! and matching the binding's prefix; what a principal may not see is
//! unknown to it (metadata, tenants, metrics); groups at the identity
//! provider carry roles; a binding taken back stops working; tenants
//! holding resources cannot be deleted; only nodes write transaction
//! markers, and nodes do nothing else; refusals come at once, with a reason;
//! transactional and group ids live in their tenant (ADR 0062).

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use lotse_auth::scram::{ScramCredential, ScramHash};
use lotse_auth::testing::TestIssuer;
use lotse_client::{Client, ClientConfig, ClientError, Credentials};
use lotse_log::LogConfig;
use lotse_proto::{ErrorCode, Request, Response, RoleBindingData, role, subject_kind};
use lotse_raft::NodeId;
use lotse_record::{Batch, BatchBuilder, BatchOptions};
use lotse_rt::{Clock, Conn, Link, Net, PeerIdentity};
use lotse_server::{AuthConfig, Node, NodeConfig, OidcConfig, StateMachine, StreamConfig};
use lotse_sim::{Sim, SimRuntime};

#[derive(Debug, Default)]
struct Nothing;

impl StateMachine for Nothing {
    fn apply(&mut self, _: &Batch) {}
    fn snapshot(&self) -> Bytes {
        Bytes::new()
    }
    fn restore(&mut self, _: &[u8]) -> Result<(), String> {
        Ok(())
    }
}

const TICK: Duration = Duration::from_millis(10);
const ISSUER: &str = "https://idp.test";
const JWKS: &str = "https://idp.test/keys";
const USERS: [&str; 7] = ["root", "ta", "p", "c", "v", "nobody", "mon"];

fn batch(value: &str) -> Bytes {
    let mut b = BatchBuilder::new(BatchOptions::default());
    b.push(0, None, Some(value.as_bytes()), &[]);
    b.finish().unwrap()
}

fn config(id: NodeId) -> NodeConfig {
    let peers: BTreeMap<NodeId, String> = (1..=3).map(|i| (i, format!("n{i}:7000"))).collect();
    let users = USERS
        .iter()
        .map(|u| (u.to_string(), ScramCredential::new(ScramHash::Sha512, &format!("{u}-pw"), u.as_bytes(), 4096)))
        .collect();
    NodeConfig {
        id,
        listen: peers[&id].clone(),
        peers,
        groups: vec![1, 2, 3],
        tick: TICK,
        election_timeout: TICK * 10,
        heartbeat_interval: TICK * 2,
        pre_vote: true,
        log: LogConfig::default(),
        client_listen: Some(format!("n{id}:9000")),
        client_addrs: (1..=3).map(|i| (i, format!("n{i}:9000"))).collect(),
        zones: Default::default(),
        streams: vec![StreamConfig { name: "s".into(), resource_id: 7, partitions: vec![3] }],
        queues: Vec::new(),
        exchanges: Vec::new(),
        group_session_timeout: lotse_server::DEFAULT_GROUP_SESSION_TIMEOUT,
        group_heartbeat_interval: lotse_server::DEFAULT_GROUP_HEARTBEAT_INTERVAL,
        metadata: Some(1),
        coordinator: Some(2),
        max_producers: lotse_server::DEFAULT_MAX_PRODUCERS,
        producer_expiration: lotse_server::DEFAULT_PRODUCER_EXPIRATION,
        leader_settle: lotse_server::DEFAULT_LEADER_SETTLE,
        follower_max_lag: lotse_server::DEFAULT_FOLLOWER_MAX_LAG,
        disk_free_limit: lotse_server::FreeLimit::default(),
        disk_check_interval: lotse_server::DEFAULT_DISK_CHECK_INTERVAL,
        quota_check_interval: lotse_server::DEFAULT_QUOTA_CHECK_INTERVAL,
        connections_per_ip_per_s: lotse_server::DEFAULT_CONNECTIONS_PER_IP_PER_S,
        max_batch_bytes: lotse_server::DEFAULT_MAX_BATCH_BYTES,
        kafka: None,
        audit: lotse_server::AuditConfig::default(),
        versions: Default::default(),
        retention: lotse_server::RetentionConfig::keep(),
        join: false,
        auth: AuthConfig {
            required: true,
            mtls: true,
            scram: true,
            oidc: Some(OidcConfig::new(ISSUER, "lotse")),
            users,
            admins: vec!["root".into()],
            ..AuthConfig::none()
        },
    }
}

async fn cluster(rt: &SimRuntime) -> Vec<Node<SimRuntime>> {
    rt.net().verify_peers(true);
    let idp = TestIssuer::new(ISSUER, "k1", 5);
    rt.http().serve(&lotse_auth::oauth::discovery_url(ISSUER), idp.discovery(JWKS));
    rt.http().serve(JWKS, idp.jwks());
    let mut nodes = Vec::new();
    for id in 1..=3 {
        let host = rt.node(&format!("n{id}")).with_identity(Some(PeerIdentity::Node(id)));
        nodes.push(Node::start(host, config(id), |_| Nothing).await.unwrap());
    }
    nodes
}

fn as_user(rt: &SimRuntime, user: &str, tenant: &str) -> Client<SimRuntime> {
    Client::new(
        rt.node(&format!("c-{user}")),
        ClientConfig {
            retry_for: Duration::from_secs(10),
            credentials: Some(Credentials::Scram { user: user.into(), password: format!("{user}-pw") }),
            tenant: tenant.into(),
            ..ClientConfig::new((1..=3).map(|i| format!("n{i}:9000")).collect())
        },
    )
}

fn binding(kind: u8, who: &str, role: u8, tenant: &str, prefix: &str) -> RoleBindingData {
    RoleBindingData { subject_kind: kind, subject: who.into(), role, tenant: tenant.into(), prefix: prefix.into() }
}

fn refused<T: std::fmt::Debug>(r: Result<T, ClientError>) -> bool {
    matches!(r, Err(ClientError::Broker { code: ErrorCode::UNAUTHORIZED, message: Some(_) }))
}

/// Refused, or not even seen: a resource a principal may not see is
/// unknown to it.
fn kept_out<T: std::fmt::Debug>(r: Result<T, ClientError>) -> bool {
    matches!(r, Err(ClientError::UnknownStream(..))) || refused(r)
}

/// How many of the cluster's own groups (no resource) `c` sees in the
/// nodes' metrics.
async fn own_groups(c: &Client<SimRuntime>) -> usize {
    let all = c.node_metrics().await.unwrap();
    all.iter().flat_map(|(_, r)| r.as_ref().unwrap().partitions.iter()).filter(|p| p.resource_id == 0).count()
}

/// Lets the metadata group's latest change reach every node.
async fn settle(rt: &SimRuntime) {
    rt.sleep(TICK * 50).await;
}

#[test]
fn every_request_needs_its_role() {
    lotse_sim::check_few_seeds(5, |seed| {
        Sim::new(seed).run(|rt| async move {
            let nodes = cluster(&rt).await;
            let root = as_user(&rt, "root", "shop");
            root.create_tenant("shop").await.expect("a cluster admin creates tenants");
            let user = |n| binding(subject_kind::USER, n, 0, "shop", "");
            let add = vec![
                RoleBindingData { role: role::TENANT_ADMIN, ..user("ta") },
                RoleBindingData { role: role::PRODUCER, prefix: "orders-".into(), ..user("p") },
                RoleBindingData { role: role::CONSUMER, ..user("c") },
                RoleBindingData { role: role::VIEWER, ..user("v") },
            ];
            root.alter_role_bindings(add, Vec::new()).await.expect("grants");
            settle(&rt).await;

            // The tenant admin creates in its tenant only.
            let ta = as_user(&rt, "ta", "shop");
            ta.create_stream("orders-eu", 1, 3).await.expect("in its tenant");
            ta.create_stream("payments", 1, 3).await.expect("in its tenant");
            ta.create_queue("orders-q", 3, None).await.expect("a queue too");
            let elsewhere = as_user(&rt, "ta", lotse_server::DEFAULT_TENANT);
            assert!(refused(elsewhere.create_stream("x", 1, 3).await), "not in default");
            assert!(refused(ta.create_tenant("other").await), "tenants are a cluster admin's");
            settle(&rt).await;

            // The producer writes to names with its prefix, and reads nothing.
            let start = rt.now();
            let p = as_user(&rt, "p", "shop");
            p.produce("orders-eu", 0, batch("o1")).await.expect("its prefix");
            assert!(kept_out(p.produce("payments", 0, batch("x")).await), "not its prefix");
            assert!(refused(p.fetch("orders-eu", 0, 0, TICK).await), "a producer does not read");
            assert!(kept_out(p.produce("s", 0, batch("x")).await), "not its tenant");
            p.produce("orders-q", 0, batch("job")).await.expect("its prefix covers the queue");
            assert!(refused(p.subscribe("orders-q", 1).await.map(|_| ())), "a producer does not consume");
            let polled = match p.join_group("g", &["orders-eu"], lotse_client::GroupConfig::default()).await {
                Ok(mut member) => member.poll(TICK * 10).await.map(|_| ()),
                Err(e) => Err(e),
            };
            assert!(refused(polled), "nor joins consumer groups");
            assert!(rt.now() - start < Duration::from_secs(2), "refusals come at once");
            let mut seen: Vec<String> = p.metadata(&[]).await.unwrap().resources.into_iter().map(|r| r.name).collect();
            seen.sort();
            assert_eq!(seen, vec!["orders-eu".to_string(), "orders-q".to_string()], "only what it may touch");

            // The consumer reads, the viewer sees.
            let c = as_user(&rt, "c", "shop");
            let f = c.fetch("orders-eu", 0, 0, TICK * 10).await.expect("a consumer reads");
            assert!(f.high_watermark > 0);
            assert!(refused(c.produce("orders-eu", 0, batch("x")).await));
            assert!(refused(c.delete("orders-eu").await), "nor deletes");
            let mut sub = c.subscribe("orders-q", 1).await.expect("a consumer subscribes");
            let m = loop {
                if let Some(m) = sub.next(TICK * 50).await.expect("delivers") {
                    break m;
                }
            };
            sub.ack(&m).await.expect("and acknowledges");
            drop(sub);
            // Purging and requeuing are the tenant admin's (ADR 0064).
            let r = c.purge("orders-q").await;
            let shown = format!("{r:?}");
            assert!(refused(r), "a consumer does not purge: {shown}");
            assert!(refused(c.requeue("orders-q").await), "nor requeue");
            assert_eq!(ta.purge("orders-q").await.expect("the tenant admin purges"), 0);
            // Moving leaders is the cluster's admins' (ADR 0065).
            assert!(refused(ta.move_leader("orders-eu", 0, Some(1)).await), "not a tenant admin's");
            let v = as_user(&rt, "v", "shop");
            let mut seen: Vec<String> = v.metadata(&[]).await.unwrap().resources.into_iter().map(|r| r.name).collect();
            seen.sort();
            assert_eq!(seen, vec!["orders-eu".to_string(), "orders-q".to_string(), "payments".to_string()]);
            assert!(v.metadata(&[]).await.unwrap().resources.iter().all(|r| r.tenant == "shop"));
            assert!(refused(v.fetch("payments", 0, 0, TICK).await));

            // Nobody: authenticated, but no role anywhere.
            let nobody = as_user(&rt, "nobody", "shop");
            assert!(kept_out(nobody.produce("s", 0, batch("x")).await));
            assert!(nobody.metadata(&[]).await.unwrap().resources.is_empty(), "sees nothing");
            assert!(nobody.describe_tenants().await.unwrap().is_empty());
            let unknown = nobody.metadata(&["orders-eu"]).await.unwrap();
            assert_eq!(unknown.resources[0].error, ErrorCode::UNKNOWN_RESOURCE, "as if it did not exist");
            let me = nobody.who_am_i().await.unwrap();
            assert_eq!((me.name.as_str(), me.bindings.len()), ("nobody", 0));
            let metrics = nobody.node_metrics().await.unwrap();
            assert!(metrics.iter().all(|(_, m)| m.as_ref().is_ok_and(|m| m.partitions.is_empty())), "no partitions");
            let metrics = v.node_metrics().await.unwrap();
            let parts: Vec<u64> = metrics
                .iter()
                .flat_map(|(_, m)| m.as_ref().unwrap().partitions.iter().map(|p| p.resource_id))
                .collect();
            assert!(!parts.is_empty() && !parts.contains(&7), "the viewer sees shop's partitions only: {parts:?}");
            // Who answers each group's leader is for the nodes and who sees
            // the whole cluster (ADR 0117).
            let told = |all: &[(u32, Result<lotse_proto::DescribeMetricsResponse, ClientError>)]| {
                all.iter().any(|(_, m)| m.as_ref().is_ok_and(|m| !m.responsive.is_empty()))
            };
            assert!(!told(&metrics), "a tenant's viewer learns nothing of the cluster's groups");
            assert!(!told(&nobody.node_metrics().await.unwrap()));
            assert!(told(&root.node_metrics().await.unwrap()), "a cluster admin is told");

            // Every request on a resource needs its role, also those the client
            // only sends in the middle of something (a viewer, logged in by its
            // certificate, sends them directly).
            let ids = root.metadata(&[]).await.unwrap();
            let id = |n: &str| ids.resources.iter().find(|r| r.name == n).unwrap().resource_id;
            let (stream, queue) = (id("orders-eu"), id("orders-q"));
            let part = || vec![lotse_proto::TxnResource { resource_id: stream, partitions: vec![0] }];
            let commit = || {
                vec![lotse_proto::OffsetCommitResource {
                    resource_id: stream,
                    partitions: vec![lotse_proto::OffsetCommitPartition {
                        partition: 0,
                        offset: 1,
                        leader_term: 0,
                        metadata: None,
                    }],
                }]
            };
            let viewer = Some(PeerIdentity::Principal("v".into()));
            let requests = [
                Request::AddPartitionsToTxn(lotse_proto::AddPartitionsToTxnRequest {
                    tenant: "shop".into(),
                    txn_id: "t".into(),
                    producer_id: 1,
                    producer_epoch: 0,
                    resources: part(),
                }),
                Request::Ack(lotse_proto::AckRequest::plain(queue, vec![(0, 1)])),
                Request::Nack(lotse_proto::NackRequest {
                    queue_id: queue,
                    ranges: vec![(0, 1)],
                    requeue: true,
                    delay_ms: 0,
                    subscription_id: None,
                }),
                Request::CommitOffsets(lotse_proto::CommitOffsetsRequest {
                    tenant: "shop".into(),
                    group_id: "g".into(),
                    member_id: "m".into(),
                    member_epoch: 1,
                    resources: commit(),
                }),
                Request::OffsetFetch(lotse_proto::OffsetFetchRequest {
                    tenant: "shop".into(),
                    group_id: "g".into(),
                    require_stable: false,
                    resources: part(),
                }),
                Request::AddOffsetsToTxn(lotse_proto::AddOffsetsToTxnRequest {
                    tenant: "shop".into(),
                    txn_id: "t".into(),
                    producer_id: 1,
                    producer_epoch: 0,
                    group_id: "g".into(),
                    member_id: "m".into(),
                    member_epoch: 1,
                    resources: commit(),
                }),
                Request::Bind(lotse_proto::BindRequest {
                    exchange_id: stream,
                    queue_id: queue,
                    binding_key: "k".into(),
                    header_match: Vec::new(),
                    match_all: true,
                }),
                Request::AlterConfigs(lotse_proto::AlterConfigsRequest {
                    resource_id: queue,
                    set: vec![("ack.timeout.ms".into(), "5000".into())],
                    delete: Vec::new(),
                }),
                // Deleting a group, or its offsets, is the consumer's of the group (ADR 0154).
                Request::DeleteGroups(lotse_proto::DeleteGroupsRequest {
                    group_ids: vec!["g".into()],
                    tenant: "shop".into(),
                }),
                Request::DeleteOffsets(lotse_proto::DeleteOffsetsRequest {
                    group_id: "g".into(),
                    tenant: "shop".into(),
                    resources: part(),
                }),
            ];
            for req in &requests {
                let answer = raw_call(&rt, viewer.clone(), req).await;
                assert!(
                    matches!(answer, Response::Refused { code: ErrorCode::UNAUTHORIZED, .. }),
                    "{req:?}: {answer:?}"
                );
            }
            let describe = Request::DescribeConfigs(lotse_proto::DescribeConfigsRequest { resource_ids: vec![queue] });
            let answer = raw_call(&rt, Some(PeerIdentity::Principal("nobody".into())), &describe).await;
            assert!(matches!(answer, Response::Refused { .. }), "settings are seen by those who may see: {answer:?}");

            // Users and bindings are a cluster admin's.
            assert!(refused(ta.set_user_password("x", "y").await));
            assert!(refused(ta.describe_role_bindings().await));
            let all = root.describe_role_bindings().await.unwrap();
            assert!(all.iter().any(|(b, src)| b.subject == "root" && b.role == role::CLUSTER_ADMIN && *src == 2));
            assert_eq!(all.len(), 5);
            let configured = binding(subject_kind::USER, "root", role::CLUSTER_ADMIN, "", "");
            let e = root.alter_role_bindings(Vec::new(), vec![configured]).await.unwrap_err();
            assert!(matches!(e, ClientError::Broker { code: ErrorCode::INVALID_REQUEST, .. }), "configured: {e}");

            // Taken back: the producer is refused from then on.
            root.alter_role_bindings(
                Vec::new(),
                vec![RoleBindingData { role: role::PRODUCER, prefix: "orders-".into(), ..user("p") }],
            )
            .await
            .unwrap();
            settle(&rt).await;
            assert!(kept_out(p.produce("orders-eu", 0, batch("x")).await), "revoked");

            // A tenant with resources stays.
            let e = root.delete_tenant("shop").await.unwrap_err();
            assert!(matches!(e, ClientError::Broker { code: ErrorCode::INVALID_REQUEST, .. }), "{e}");
            root.delete("orders-eu").await.unwrap();
            root.delete("payments").await.unwrap();
            root.delete("orders-q").await.unwrap();
            settle(&rt).await;
            root.delete_tenant("shop").await.expect("now empty");
            settle(&rt).await;
            assert_eq!(root.describe_role_bindings().await.unwrap().len(), 1, "its bindings went with it");
            let e = root.create_stream("late", 1, 3).await.unwrap_err();
            assert!(matches!(e, ClientError::Broker { code: ErrorCode::INVALID_REQUEST, .. }), "no tenant: {e}");
            let nowhere = as_user(&rt, "root", "nowhere");
            let e = nowhere.create_stream("lost", 1, 3).await.unwrap_err();
            assert!(matches!(e, ClientError::Broker { code: ErrorCode::INVALID_REQUEST, .. }), "never was: {e}");
            let e = root.delete_tenant(lotse_server::DEFAULT_TENANT).await.unwrap_err();
            assert!(matches!(e, ClientError::Broker { code: ErrorCode::INVALID_REQUEST, .. }), "configured: {e}");
            for n in nodes {
                n.handle().stop();
                n.join().await.unwrap();
            }
        });
    });
}

#[test]
fn a_cluster_viewer_sees_everything_and_changes_nothing() {
    lotse_sim::check_few_seeds(5, |seed| {
        Sim::new(seed).run(|rt| async move {
            let nodes = cluster(&rt).await;
            let root = as_user(&rt, "root", "shop");
            root.create_tenant("shop").await.expect("a cluster admin creates tenants");
            root.create_stream("orders-eu", 1, 3).await.expect("in the shop");
            // Named with a tenant and a prefix, the role holds everywhere
            // all the same.
            let mon = binding(subject_kind::USER, "mon", role::CLUSTER_VIEWER, "shop", "orders-");
            let v = binding(subject_kind::USER, "v", role::VIEWER, "shop", "");
            root.alter_role_bindings(vec![mon, v], Vec::new()).await.expect("grants");
            settle(&rt).await;
            let all = root.describe_role_bindings().await.unwrap();
            assert!(
                all.iter().any(|(b, _)| b.subject == "mon" && b.tenant.is_empty() && b.prefix.is_empty()),
                "stored without tenant and prefix: {all:?}"
            );

            let mon = as_user(&rt, "mon", "shop");
            let mut seen: Vec<String> =
                mon.metadata(&[]).await.unwrap().resources.into_iter().map(|r| r.name).collect();
            seen.sort();
            assert_eq!(seen, ["orders-eu", "s"], "every tenant's resources");
            let tenants: Vec<String> = mon.describe_tenants().await.unwrap().into_iter().map(|t| t.name).collect();
            assert_eq!(tenants, [lotse_server::DEFAULT_TENANT, "shop"]);
            assert!(own_groups(&mon).await > 0, "and the cluster's own groups");
            assert_eq!(own_groups(&as_user(&rt, "v", "shop")).await, 0, "which a tenant's viewer does not see");

            // Seeing is all it does.
            assert!(refused(mon.fetch("s", 0, 0, TICK).await), "no reading");
            assert!(refused(mon.produce("orders-eu", 0, batch("x")).await), "no writing");
            assert!(refused(mon.create_stream("orders-us", 1, 3).await), "no creating");
            assert!(refused(mon.delete("orders-eu").await), "no deleting");
            assert!(refused(mon.create_tenant("other").await), "no tenants");
            assert!(refused(mon.describe_role_bindings().await), "no one else's bindings");
            let grab = binding(subject_kind::USER, "mon", role::CLUSTER_ADMIN, "", "");
            assert!(refused(mon.alter_role_bindings(vec![grab], Vec::new()).await), "no promoting itself");
            assert!(refused(mon.set_user_password("root", "mine").await), "no users");

            drop((root, mon));
            for node in nodes {
                node.handle().stop();
                let _ = node.join().await;
            }
        })
    });
}

#[test]
fn a_refusal_is_reported_for_its_own_request_only() {
    lotse_sim::check_few_seeds(5, |seed| {
        Sim::new(seed).run(|rt| async move {
            let mut nodes = cluster(&rt).await;
            let root = as_user(&rt, "root", lotse_server::DEFAULT_TENANT);
            let p = binding(subject_kind::USER, "p", role::PRODUCER, lotse_server::DEFAULT_TENANT, "");
            root.alter_role_bindings(vec![p], Vec::new()).await.expect("grants");
            settle(&rt).await;
            let p = as_user(&rt, "p", lotse_server::DEFAULT_TENANT);
            p.produce("s", 0, batch("first")).await.expect("a producer writes");
            assert!(refused(p.create_stream("mine", 1, 3).await), "but creates nothing");

            // A login that failed no longer holds once the password is set.
            let late = as_user(&rt, "late", lotse_server::DEFAULT_TENANT);
            // Asked of every node at once, outside any retry: each answer fails.
            let early = late.node_metrics().await;
            assert!(
                matches!(&early, Err(ClientError::Authentication(_)))
                    || early.as_ref().is_ok_and(|all| all.iter().all(|(_, r)| r.is_err())),
                "no such user yet: {early:?}"
            );
            root.set_user_password("late", "late-pw").await.expect("creates the user");
            settle(&rt).await;
            late.describe_tenants().await.expect("logs in now");

            // The metadata group's leader goes away: the next admin request
            // has to try again, and must not come back with the create's
            // refusal.
            let all = root.node_metrics().await.unwrap();
            let leader = all
                .iter()
                .filter_map(|(n, r)| r.as_ref().ok().map(|m| (n, m)))
                .find(|(_, m)| m.partitions.iter().any(|g| g.leader && g.group == m.metadata_group))
                .map(|(n, _)| *n as usize)
                .expect("the metadata group has a leader");
            // Nodes 1 to 3, in order.
            let gone = nodes.remove(leader - 1);
            gone.handle().stop();
            let _ = gone.join().await;
            let tenants = p.describe_tenants().await.expect("answered once a new leader is elected");
            assert_eq!(tenants.len(), 1, "{tenants:?}");
            late.describe_tenants().await.expect("and not with the old failed login");

            drop((root, p, late));
            for node in nodes {
                node.handle().stop();
                let _ = node.join().await;
            }
        })
    });
}

#[test]
fn groups_at_the_identity_provider_carry_roles() {
    lotse_sim::check_few_seeds(5, |seed| {
        Sim::new(seed).run(|rt| async move {
            let nodes = cluster(&rt).await;
            let root = as_user(&rt, "root", lotse_server::DEFAULT_TENANT);
            let ops = binding(subject_kind::GROUP, "ops", role::PRODUCER, lotse_server::DEFAULT_TENANT, "");
            root.alter_role_bindings(vec![ops], Vec::new()).await.unwrap();
            settle(&rt).await;
            let idp = TestIssuer::new(ISSUER, "k1", 5);
            let exp = rt.unix_time().as_secs() + 600;
            let token = |groups: &[&str]| {
                let t = idp.token("dana", groups, "lotse", exp);
                Some(Credentials::OAuthBearer(Arc::new(move || t.clone())))
            };
            let with = |host: &str, creds| {
                Client::new(
                    rt.node(host),
                    ClientConfig {
                        retry_for: Duration::from_secs(10),
                        credentials: creds,
                        ..ClientConfig::new(vec!["n1:9000".into()])
                    },
                )
            };
            with("d1", token(&["ops"])).produce("s", 0, batch("dana")).await.expect("through ops");
            assert!(kept_out(with("d2", token(&["dev"])).produce("s", 0, batch("x")).await), "not in ops");
            for n in nodes {
                n.handle().stop();
                n.join().await.unwrap();
            }
        });
    });
}

/// One request on a raw connection to node 1, from a host proving
/// `identity`, logged in as `user` first if given.
async fn raw_call(rt: &SimRuntime, identity: Option<PeerIdentity>, req: &Request) -> Response {
    let conn = rt.node("raw").with_identity(identity).connect("n1:9000", Link::Client).await.unwrap();
    conn.send(lotse_proto::encode_request(1, req)).await.unwrap();
    let frame = conn.recv().await.unwrap().expect("an answer");
    lotse_proto::decode_response(frame, req.api_key()).unwrap().1
}

#[test]
fn only_nodes_write_markers_and_nodes_do_nothing_else() {
    lotse_sim::check_few_seeds(5, |seed| {
        Sim::new(seed).run(|rt| async move {
            let nodes = cluster(&rt).await;
            let marker = Request::WriteTxnMarkers(lotse_proto::WriteTxnMarkersRequest { markers: Vec::new() });
            // A user with a certificate (here a cluster admin's name): refused.
            let admin = Some(PeerIdentity::Principal("root".into()));
            assert!(matches!(
                raw_call(&rt, admin, &marker).await,
                Response::Refused { code: ErrorCode::UNAUTHORIZED, .. }
            ));
            // A node: let through (nothing to write here).
            assert!(matches!(raw_call(&rt, Some(PeerIdentity::Node(2)), &marker).await, Response::WriteTxnMarkers(_)));
            // Asking whether a partition is empty (ADR 0063) is for nodes too.
            let check = Request::CheckEmpty(lotse_proto::CheckEmptyRequest { resource_id: 7, partition: 0 });
            assert!(matches!(
                raw_call(&rt, Some(PeerIdentity::Principal("root".into())), &check).await,
                Response::Refused { code: ErrorCode::UNAUTHORIZED, .. }
            ));
            assert!(matches!(raw_call(&rt, Some(PeerIdentity::Node(2)), &check).await, Response::Outcome(_)));
            // And where a partition ends, for a share group's lag (KIP-932).
            let ends = Request::ListOffsets(lotse_proto::ListOffsetsRequest {
                isolation: lotse_proto::isolation::UNCOMMITTED,
                resources: Vec::new(),
                allow_follower: false,
            });
            assert!(matches!(raw_call(&rt, Some(PeerIdentity::Node(2)), &ends).await, Response::ListOffsets(_)));
            // A node produces outside a transaction, to write what it
            // publishes (ADR 0079), but never within one, and does not
            // administer.
            let produce = |txn_id: Option<String>| {
                Request::Produce(lotse_proto::ProduceRequest {
                    txn_id,
                    tenant: lotse_proto::DEFAULT_TENANT.into(),
                    timeout_ms: 1000,
                    resources: vec![lotse_proto::ProduceResource {
                        resource_id: 7,
                        partitions: vec![lotse_proto::ProducePartition { partition: 0, batch: batch("x") }],
                    }],
                })
            };
            assert!(matches!(raw_call(&rt, Some(PeerIdentity::Node(2)), &produce(None)).await, Response::Produce(_)));
            assert!(matches!(
                raw_call(&rt, Some(PeerIdentity::Node(2)), &produce(Some("t".into()))).await,
                Response::Refused { code: ErrorCode::UNAUTHORIZED, .. }
            ));
            let tenant = Request::CreateTenant(lotse_proto::CreateTenantRequest { name: "n".into() });
            assert!(matches!(raw_call(&rt, Some(PeerIdentity::Node(2)), &tenant).await, Response::Refused { .. }));
            let revoke = Request::RevokeCertificate(lotse_proto::RevokeCertificateRequest {
                issuer: bytes::Bytes::from_static(&[1; 32]),
                serial: bytes::Bytes::from_static(&[1]),
                not_after_ms: u64::MAX,
                reason: String::new(),
            });
            assert!(
                matches!(raw_call(&rt, Some(PeerIdentity::Node(2)), &revoke).await, Response::Refused { .. }),
                "a node does not revoke certificates"
            );
            for n in nodes {
                n.handle().stop();
                n.join().await.unwrap();
            }
        });
    });
}

/// A client of `user` in `tenant` with the transactional id `txn`.
fn transactional(rt: &SimRuntime, user: &str, tenant: &str, txn: &str) -> Client<SimRuntime> {
    Client::new(
        rt.node(&format!("c-{user}-{tenant}-{txn}")),
        ClientConfig {
            retry_for: Duration::from_secs(10),
            credentials: Some(Credentials::Scram { user: user.into(), password: format!("{user}-pw") }),
            tenant: tenant.into(),
            transactional_id: Some(txn.into()),
            ..ClientConfig::new((1..=3).map(|i| format!("n{i}:9000")).collect())
        },
    )
}

/// Polls `member` until it owns something.
async fn joined(member: &mut lotse_client::GroupConsumer<'_, SimRuntime>) {
    for _ in 0..100 {
        member.poll(TICK * 5).await.expect("a member of its group");
        if !member.assignment().is_empty() {
            return;
        }
    }
    panic!("never assigned anything");
}

#[test]
fn transactional_and_group_ids_live_in_their_tenant() {
    lotse_sim::check_few_seeds(5, |seed| {
        Sim::new(seed).run(|rt| async move {
            let nodes = cluster(&rt).await;
            let root = as_user(&rt, "root", "shop");
            root.create_tenant("shop").await.unwrap();
            root.create_tenant("mall").await.unwrap();
            let add = vec![
                binding(subject_kind::USER, "p", role::PRODUCER, "shop", "orders-"),
                binding(subject_kind::USER, "ta", role::PRODUCER, "mall", ""),
                binding(subject_kind::USER, "c", role::CONSUMER, "shop", "orders-"),
                binding(subject_kind::USER, "v", role::CONSUMER, "mall", ""),
                binding(subject_kind::USER, "mon", role::CONSUMER, "shop", ""),
            ];
            root.alter_role_bindings(add, Vec::new()).await.unwrap();
            root.create_stream("orders-eu", 1, 3).await.unwrap();
            as_user(&rt, "root", "mall").create_stream("orders-mall", 1, 3).await.unwrap();
            settle(&rt).await;

            // A transactional id matches the producer's prefix, in its tenant.
            assert!(refused(transactional(&rt, "p", "shop", "pay-tx").begin_transaction().await.map(|_| ())));
            assert!(refused(transactional(&rt, "p", "mall", "orders-tx").begin_transaction().await.map(|_| ())));
            assert!(
                refused(
                    transactional(&rt, "p", lotse_server::DEFAULT_TENANT, "orders-tx")
                        .begin_transaction()
                        .await
                        .map(|_| ())
                ),
                "nor the default tenant, where it has no role"
            );
            assert!(
                refused(transactional(&rt, "root", "nowhere", "orders-tx").begin_transaction().await.map(|_| ())),
                "not even a cluster admin uses ids in a tenant that does not exist"
            );

            // The same id in two tenants is two ids: the second does not
            // fence the first.
            let shop = transactional(&rt, "p", "shop", "orders-tx");
            let mut t1 = shop.begin_transaction().await.expect("its prefix, its tenant");
            t1.produce("orders-eu", 0, batch("s1")).await.unwrap();
            let mall = transactional(&rt, "ta", "mall", "orders-tx");
            let mut t2 = mall.begin_transaction().await.expect("the same id in another tenant");
            t2.produce("orders-mall", 0, batch("m1")).await.unwrap();
            t2.commit().await.expect("mall's transaction");
            t1.commit().await.expect("shop's transaction was not fenced by mall's");
            // Within one tenant a second instance still fences the first.
            let mut t3 = shop.begin_transaction().await.unwrap();
            t3.produce("orders-eu", 0, batch("s2")).await.unwrap();
            let again = transactional(&rt, "p", "shop", "orders-tx");
            again.begin_transaction().await.unwrap().abort().await.unwrap();
            assert!(t3.commit().await.is_err(), "fenced by the newer instance in its own tenant");

            // A group id matches the consumer's prefix, in its tenant.
            let c = as_user(&rt, "c", "shop");
            let cfg = lotse_client::GroupConfig::default;
            let polled = match c.join_group("pay-g", &["orders-eu"], cfg()).await {
                Ok(mut m) => m.poll(TICK * 10).await.map(|_| ()),
                Err(e) => Err(e),
            };
            assert!(refused(polled), "not its prefix");
            // The same group id in two tenants: two groups of one member each.
            let mut in_shop = c.join_group("orders-g", &["orders-eu"], cfg()).await.unwrap();
            let d = as_user(&rt, "v", "mall");
            let mut in_mall = d.join_group("orders-g", &["orders-mall"], cfg()).await.unwrap();
            joined(&mut in_shop).await;
            joined(&mut in_mall).await;
            in_shop.commit().await.expect("shop's group commits");
            in_mall.commit().await.expect("mall's group commits");
            // A group on a stream `c` may read, but with an id outside its
            // prefix: `c` does not see it.
            let mon = as_user(&rt, "mon", "shop");
            let mut audit = mon.join_group("audit-g", &["orders-eu"], cfg()).await.unwrap();
            joined(&mut audit).await;
            audit.commit().await.unwrap();
            let groups = |all: Vec<(u32, Result<lotse_proto::DescribeMetricsResponse, ClientError>)>| {
                let mut out: Vec<(String, String, usize)> = all
                    .into_iter()
                    .flat_map(|(_, m)| m.unwrap().groups)
                    .map(|g| (g.tenant, g.group_id, g.members.len()))
                    .collect();
                out.sort();
                out
            };
            assert_eq!(
                groups(root.node_metrics().await.unwrap()),
                vec![
                    ("mall".into(), "orders-g".into(), 1),
                    ("shop".into(), "audit-g".into(), 1),
                    ("shop".into(), "orders-g".into(), 1)
                ],
                "two groups, each with its own member"
            );
            assert_eq!(
                groups(c.node_metrics().await.unwrap()),
                vec![("shop".into(), "orders-g".into(), 1)],
                "each tenant's consumer sees its own group only"
            );

            // An id that could pass for another tenant's is refused.
            let forged = Request::OffsetFetch(lotse_proto::OffsetFetchRequest {
                tenant: lotse_server::DEFAULT_TENANT.into(),
                group_id: "mall\0orders-g".into(),
                require_stable: false,
                resources: Vec::new(),
            });
            let answer = raw_call(&rt, Some(PeerIdentity::Principal("root".into())), &forged).await;
            assert!(matches!(answer, Response::Refused { code: ErrorCode::INVALID_REQUEST, .. }), "{answer:?}");
            for n in nodes {
                n.handle().stop();
                n.join().await.unwrap();
            }
        });
    });
}

/// Each group `c` sees in the nodes' metrics: tenant, id, members.
async fn groups_seen(c: &Client<SimRuntime>) -> Vec<(String, String, usize)> {
    let mut out: Vec<(String, String, usize)> = c
        .node_metrics()
        .await
        .unwrap()
        .into_iter()
        .flat_map(|(_, m)| m.unwrap().groups)
        .map(|g| (g.tenant, g.group_id, g.members.len()))
        .collect();
    out.sort();
    out
}

#[test]
fn a_tenant_created_again_starts_without_the_old_ones_ids() {
    lotse_sim::check_few_seeds(5, |seed| {
        Sim::new(seed).run(|rt| async move {
            let nodes = cluster(&rt).await;
            let root = as_user(&rt, "root", "tmp");
            let grant = || {
                vec![
                    binding(subject_kind::USER, "p", role::PRODUCER, "tmp", ""),
                    binding(subject_kind::USER, "c", role::CONSUMER, "tmp", ""),
                ]
            };
            root.create_tenant("tmp").await.unwrap();
            root.alter_role_bindings(grant(), Vec::new()).await.unwrap();
            root.create_stream("events", 1, 3).await.unwrap();
            settle(&rt).await;
            let c = as_user(&rt, "c", "tmp");
            let mut old = c.join_group("readers", &["events"], lotse_client::GroupConfig::default()).await.unwrap();
            joined(&mut old).await;
            old.commit().await.unwrap();
            old.close().await;
            let before = transactional(&rt, "p", "tmp", "tx");
            let mut t = before.begin_transaction().await.unwrap();
            t.produce("events", 0, batch("e1")).await.unwrap();
            t.commit().await.unwrap();

            // Deleted and created again under the same name.
            root.delete("events").await.unwrap();
            settle(&rt).await;
            root.delete_tenant("tmp").await.unwrap();
            root.create_tenant("tmp").await.unwrap();
            root.alter_role_bindings(grant(), Vec::new()).await.unwrap();
            root.create_stream("events", 1, 3).await.unwrap();
            settle(&rt).await;

            // The new incarnation's ids work, and the coordinator leader,
            // which forgets the old incarnation's (ADR 0069), leaves them.
            // A client that has not looked up the new stream yet would
            // still name the old one's id: this one starts afresh.
            let c = as_user(&rt, "c", "tmp");
            let mut new = c.join_group("readers", &["events"], lotse_client::GroupConfig::default()).await.unwrap();
            joined(&mut new).await;
            new.commit().await.unwrap();
            let after = transactional(&rt, "p", "tmp", "tx");
            let mut t = after.begin_transaction().await.unwrap();
            t.produce("events", 0, batch("e2")).await.unwrap();
            t.commit().await.expect("a fresh transactional id in the new tenant");
            rt.sleep(TICK * 300).await;
            new.poll(TICK * 5).await.unwrap();
            assert_eq!(groups_seen(&root).await, vec![("tmp".into(), "readers".into(), 1)], "the new group stays");
            new.commit().await.expect("still its group");
            new.close().await;
            for n in nodes {
                n.handle().stop();
                n.join().await.unwrap();
            }
        });
    });
}

#[test]
fn a_pattern_subscribes_to_the_streams_it_may_read_including_new_ones() {
    lotse_sim::check_few_seeds(5, |seed| {
        Sim::new(seed).run(|rt| async move {
            let nodes = cluster(&rt).await;
            let root = as_user(&rt, "root", "shop");
            root.create_tenant("shop").await.unwrap();
            root.create_tenant("mall").await.unwrap();
            let add = vec![
                binding(subject_kind::USER, "c", role::CONSUMER, "shop", "orders-"),
                binding(subject_kind::USER, "c", role::CONSUMER, "mall", "orders-"),
            ];
            root.alter_role_bindings(add, Vec::new()).await.unwrap();
            root.create_stream("orders-eu", 1, 3).await.unwrap();
            let audit = root.create_stream("audit-log", 1, 3).await.unwrap();
            let elsewhere = as_user(&rt, "root", "mall").create_stream("orders-mall", 1, 3).await.unwrap();
            settle(&rt).await;
            let c = as_user(&rt, "c", "shop");
            let mut m = c.join_group_matching("orders-g", ".*", lotse_client::GroupConfig::default()).await.unwrap();
            let streams = |m: &lotse_client::GroupConsumer<'_, SimRuntime>| -> Vec<String> {
                let mut s: Vec<String> = m.assignment().into_iter().map(|(s, _)| s).collect();
                s.sort();
                s.dedup();
                s
            };
            for _ in 0..100 {
                m.poll(TICK * 5).await.unwrap();
                if !m.assignment().is_empty() {
                    break;
                }
            }
            assert_eq!(streams(&m), vec!["orders-eu".to_string()], "only what its role lets it read");
            // What the coordinator gave it, not only what the client shows:
            // nothing it may not read, nothing of another tenant.
            let owned: Vec<u64> = root
                .node_metrics()
                .await
                .unwrap()
                .into_iter()
                .flat_map(|(_, r)| r.unwrap().groups)
                .filter(|g| g.group_id == "orders-g")
                .flat_map(|g| g.members)
                .flat_map(|m| m.owned)
                .map(|r| r.resource_id)
                .collect();
            assert!(!owned.is_empty(), "the group is there");
            assert!(!owned.contains(&audit) && !owned.contains(&elsewhere), "{owned:?}");
            // A stream created later joins the subscription.
            root.create_stream("orders-us", 1, 3).await.unwrap();
            let mut grew = false;
            for _ in 0..200 {
                m.poll(TICK * 5).await.unwrap();
                if streams(&m).len() == 2 {
                    grew = true;
                    break;
                }
            }
            assert!(grew, "the new stream is not read: {:?}", streams(&m));
            assert_eq!(streams(&m), vec!["orders-eu".to_string(), "orders-us".to_string()]);
            m.close().await;
            // A pattern that does not compile is refused.
            let mut bad = c.join_group_matching("orders-g2", "(", lotse_client::GroupConfig::default()).await.unwrap();
            assert!(
                matches!(bad.poll(TICK * 5).await, Err(ClientError::Broker { code: ErrorCode::INVALID_REQUEST, .. })),
                "a broken pattern"
            );
            for n in nodes {
                n.handle().stop();
                n.join().await.unwrap();
            }
        });
    });
}

/// How many replicas of `resource`'s partitions the nodes run.
async fn replicas_of(c: &Client<SimRuntime>, resource: u64) -> usize {
    c.node_metrics()
        .await
        .unwrap()
        .into_iter()
        .flat_map(|(_, m)| m.unwrap().partitions)
        .filter(|p| p.resource_id == resource)
        .count()
}

#[test]
fn a_stream_gets_more_partitions_and_its_group_reads_them() {
    lotse_sim::check_few_seeds(5, |seed| {
        Sim::new(seed).run(|rt| async move {
            let nodes = cluster(&rt).await;
            let root = as_user(&rt, "root", "shop");
            root.create_tenant("shop").await.unwrap();
            let add = vec![
                binding(subject_kind::USER, "c", role::CONSUMER, "shop", ""),
                binding(subject_kind::USER, "p", role::PRODUCER, "shop", ""),
                binding(subject_kind::USER, "ta", role::TENANT_ADMIN, "shop", ""),
            ];
            root.alter_role_bindings(add, Vec::new()).await.unwrap();
            let orders = root.create_stream("orders", 2, 3).await.unwrap();
            settle(&rt).await;
            let c = as_user(&rt, "c", "shop");
            let mut m = c.join_group("readers", &["orders"], lotse_client::GroupConfig::default()).await.unwrap();
            for _ in 0..100 {
                m.poll(TICK * 5).await.unwrap();
                if m.assignment().len() == 2 {
                    break;
                }
            }
            assert_eq!(m.assignment().len(), 2);

            // Only up, only by someone allowed to administer it.
            assert!(refused(c.create_partitions("orders", 4).await), "a consumer may not");
            let ta = as_user(&rt, "ta", "shop");
            assert!(ta.create_partitions("orders", 2).await.is_err(), "never down or level");
            ta.create_partitions("orders", 4).await.expect("a tenant admin raises it");
            settle(&rt).await;
            let meta = c.metadata(&["orders"]).await.unwrap();
            assert_eq!(meta.resources[0].partitions.len(), 4, "metadata shows four");

            // The new partitions take writes and the group reads them.
            let p = as_user(&rt, "p", "shop");
            p.produce("orders", 3, batch("on-a-new-partition")).await.expect("a new partition takes writes");
            let mut seen = false;
            for _ in 0..300 {
                let records = m.poll(TICK * 5).await.unwrap();
                if records.iter().any(|r| r.partition == 3) {
                    seen = true;
                    break;
                }
            }
            assert!(seen, "the group never read partition 3: {:?}", m.assignment());
            assert_eq!(m.assignment().len(), 4);
            m.close().await;
            assert_eq!(replicas_of(&root, orders).await, 12, "four partitions on three nodes each");
            // Deleting the stream takes every partition with it, the new
            // ones too.
            root.delete("orders").await.unwrap();
            settle(&rt).await;
            assert_eq!(replicas_of(&root, orders).await, 0, "a partition is still running");
            for n in nodes {
                n.handle().stop();
                n.join().await.unwrap();
            }
        });
    });
}

/// A publish needs the producer role on the exchange and on every queue the
/// message routes to; one queue the publisher may not write refuses the
/// whole message, and nothing is written (ADR 0079).
#[test]
fn a_publish_needs_the_role_on_the_exchange_and_every_queue_it_routes_to() {
    lotse_sim::check_few_seeds(3, |seed| {
        Sim::new(seed).run(|rt| async move {
            let nodes = cluster(&rt).await;
            let root = as_user(&rt, "root", "shop");
            root.create_tenant("shop").await.expect("a cluster admin creates tenants");
            let add = vec![
                binding(subject_kind::USER, "ta", role::TENANT_ADMIN, "shop", ""),
                binding(subject_kind::USER, "p", role::PRODUCER, "shop", "orders-"),
            ];
            root.alter_role_bindings(add, Vec::new()).await.expect("grants");
            settle(&rt).await;
            let ta = as_user(&rt, "ta", "shop");
            ta.create_queue("orders-a", 3, None).await.unwrap();
            ta.create_queue("audit-b", 3, None).await.unwrap();
            ta.declare_exchange("orders-x", lotse_route::ExchangeKind::Direct).await.unwrap();
            ta.declare_exchange("audit-x", lotse_route::ExchangeKind::Direct).await.unwrap();
            ta.bind("orders-x", "orders-a", "a").await.unwrap();
            ta.bind("orders-x", "orders-a", "all").await.unwrap();
            ta.bind("orders-x", "audit-b", "all").await.unwrap();
            settle(&rt).await;

            let p = as_user(&rt, "p", "shop");
            let msg = |v: &str| lotse_client::OutMessage::value(Bytes::copy_from_slice(v.as_bytes()));
            let ok = p.publish("orders-x", "a", msg("mine"), true).await.expect("its exchange and queue");
            assert_eq!(ok.routed.iter().map(|(q, _)| q.as_str()).collect::<Vec<_>>(), ["orders-a"]);
            let both = p.publish("orders-x", "all", msg("both"), true).await;
            assert!(
                matches!(both, Err(ClientError::Broker { code: ErrorCode::UNAUTHORIZED, message: None })),
                "audit-b is not the publisher's: {both:?}"
            );
            assert!(kept_out(p.publish("audit-x", "a", msg("x"), false).await), "nor is that exchange");

            // Only the one it was allowed: nothing of the refused one.
            let mut sub = ta.subscribe("orders-a", 10).await.expect("a tenant admin consumes");
            let mut got = Vec::new();
            while let Some(m) = sub.next(TICK * 50).await.unwrap() {
                got.push(String::from_utf8(m.record.value.clone().unwrap().to_vec()).unwrap());
                sub.ack(&m).await.unwrap();
            }
            assert_eq!(got, ["mine"]);
            drop(sub);
            for node in nodes {
                node.handle().stop();
                let _ = node.join().await;
            }
        })
    });
}

// Forwarded admin writes (ADR 0152): a node passes an admin write a client sent it to the metadata leader, naming
// the client's principal. Only nodes may, and the leader runs the write as that principal, never with node rights.

const AUDIT: u64 = 4;

/// Three nodes as in [`cluster`], with an audit log in group 4.
async fn audited_cluster(rt: &SimRuntime) -> Vec<Node<SimRuntime>> {
    rt.net().verify_peers(true);
    let idp = TestIssuer::new(ISSUER, "k1", 5);
    rt.http().serve(&lotse_auth::oauth::discovery_url(ISSUER), idp.discovery(JWKS));
    rt.http().serve(JWKS, idp.jwks());
    let mut nodes = Vec::new();
    for id in 1..=3 {
        let host = rt.node(&format!("n{id}")).with_identity(Some(PeerIdentity::Node(id)));
        let cfg = NodeConfig {
            groups: vec![1, 2, 3, AUDIT],
            audit: lotse_server::AuditConfig { group: Some(AUDIT), ..lotse_server::AuditConfig::default() },
            ..config(id)
        };
        nodes.push(Node::start(host, cfg, |_| Nothing).await.unwrap());
    }
    nodes
}

/// One request on a raw connection to `addr`, from a host named `host` proving `identity`.
async fn raw_call_at(
    rt: &SimRuntime,
    host: &str,
    addr: &str,
    identity: Option<PeerIdentity>,
    req: &Request,
) -> Response {
    let conn = rt.node(host).with_identity(identity).connect(addr, Link::Client).await.unwrap();
    conn.send(lotse_proto::encode_request(1, req)).await.unwrap();
    let frame = conn.recv().await.unwrap().expect("an answer");
    lotse_proto::decode_response(frame, req.api_key()).unwrap().1
}

fn forward_for(user: &str, inner: &Request) -> Request {
    Request::Forward(lotse_proto::ForwardRequest {
        principal: user.into(),
        mechanism: lotse_proto::session_mechanism::SCRAM_SHA_512,
        idp_groups: Vec::new(),
        peer: format!("10.9.9.9:{}", 40000 + user.len()),
        request: lotse_proto::encode_request(77, inner),
        kafka_topic: None,
    })
}

fn create_in_shop(name: &str) -> Request {
    Request::CreateStream(lotse_proto::CreateStreamRequest {
        name: name.into(),
        tenant: "shop".into(),
        partitions: 1,
        replication: 3,
        configs: Vec::new(),
    })
}

/// Node 2 forwards `inner` for `user` to whichever node leads the metadata group; the leader's answer to `inner`.
async fn forwarded_by_node(rt: &SimRuntime, user: &str, inner: &Request) -> Response {
    for _ in 0..100 {
        for n in 1..=3 {
            let addr = format!("n{n}:9000");
            match raw_call_at(rt, "fwd", &addr, Some(PeerIdentity::Node(2)), &forward_for(user, inner)).await {
                Response::Forward(f) => return lotse_proto::decode_response(f.response, inner.api_key()).unwrap().1,
                Response::Refused { code: ErrorCode::NOT_LEADER, .. } => continue,
                other => panic!("the forward is taken: {other:?}"),
            }
        }
        rt.sleep(TICK * 10).await;
    }
    panic!("a metadata leader takes the forward");
}

/// Every record of the audit log, once `wanted` holds for it.
async fn audit_until(
    rt: &SimRuntime,
    root: &Client<SimRuntime>,
    wanted: impl Fn(&[lotse_proto::AuditRecord]) -> bool,
) -> Vec<lotse_proto::AuditRecord> {
    let mut log = Vec::new();
    for _ in 0..300 {
        log.clear();
        let mut at = None;
        loop {
            let req = lotse_proto::DescribeAuditRequest {
                from: at,
                limit: 0,
                tenant: None,
                principal: None,
                kind: None,
                since_ms: None,
                until_ms: None,
            };
            let Ok(page) = root.describe_audit(req).await else { break };
            if page.records.is_empty() {
                break;
            }
            log.extend(page.records);
            at = Some(page.next);
        }
        if wanted(&log) {
            return log;
        }
        rt.sleep(TICK * 10).await;
    }
    panic!("the audit log never held what was looked for: {log:?}");
}

#[test]
fn a_client_cannot_send_forward() {
    lotse_sim::check_few_seeds(3, |seed| {
        Sim::new(seed).run(|rt| async move {
            let nodes = audited_cluster(&rt).await;
            let root = as_user(&rt, "root", "shop");
            root.create_tenant("shop").await.unwrap();
            settle(&rt).await;
            // A cluster admin's certificate: still no node, so it may not act as anyone else.
            let fwd = forward_for("root", &create_in_shop("sneaky"));
            for n in 1..=3 {
                let addr = format!("n{n}:9000");
                let got = raw_call_at(&rt, "rogue", &addr, Some(PeerIdentity::Principal("root".into())), &fwd).await;
                assert!(matches!(got, Response::Refused { code: ErrorCode::UNAUTHORIZED, .. }), "node {n}: {got:?}");
                // A client certificate whose name looks like a node's URI names a user all the same.
                let lookalike = Some(PeerIdentity::Principal("lotse://node/2".into()));
                let got = raw_call_at(&rt, "lookalike", &addr, lookalike, &fwd).await;
                assert!(matches!(got, Response::Refused { code: ErrorCode::UNAUTHORIZED, .. }), "node {n}: {got:?}");
            }
            let log = audit_until(&rt, &root, |log| {
                log.iter().any(|r| r.kind == "denied" && r.action == "Forward" && r.principal == "user:root")
            })
            .await;
            assert!(!log.iter().any(|r| r.kind == "change" && r.resource == "sneaky"), "nothing was created: {log:?}");
            assert!(root.metadata(&["sneaky"]).await.unwrap().resources[0].error == ErrorCode::UNKNOWN_RESOURCE);
            for n in nodes {
                n.handle().stop();
                n.join().await.unwrap();
            }
        });
    });
}

#[test]
fn forward_runs_as_the_named_principal() {
    lotse_sim::check_few_seeds(3, |seed| {
        Sim::new(seed).run(|rt| async move {
            let nodes = audited_cluster(&rt).await;
            let root = as_user(&rt, "root", "shop");
            root.create_tenant("shop").await.unwrap();
            let user = |n| binding(subject_kind::USER, n, 0, "shop", "");
            let add = vec![
                RoleBindingData { role: role::TENANT_ADMIN, ..user("ta") },
                RoleBindingData { role: role::VIEWER, ..user("v") },
            ];
            root.alter_role_bindings(add, Vec::new()).await.unwrap();
            settle(&rt).await;

            // For the viewer: refused as the viewer would be, though a node sent it.
            let refused = forwarded_by_node(&rt, "v", &create_in_shop("by-viewer")).await;
            assert!(matches!(refused, Response::Refused { code: ErrorCode::UNAUTHORIZED, .. }), "{refused:?}");
            // For the tenant admin, who may create in shop: created.
            match forwarded_by_node(&rt, "ta", &create_in_shop("by-admin")).await {
                Response::Create(c) => assert_eq!(c.error, ErrorCode::NONE, "{c:?}"),
                other => panic!("created: {other:?}"),
            }
            let seen = as_user(&rt, "ta", "shop").metadata(&["by-admin"]).await.unwrap();
            assert_eq!(seen.resources[0].tenant, "shop");

            let log = audit_until(&rt, &root, |log| {
                log.iter().any(|r| r.kind == "change" && r.resource == "by-admin")
                    && log.iter().any(|r| r.kind == "denied" && r.principal == "user:v")
            })
            .await;
            // The change names the principal, never the node that forwarded it; change records carry no client
            // address, forwarded or not.
            let change = log.iter().find(|r| r.kind == "change" && r.resource == "by-admin").unwrap();
            assert_eq!(change.principal, "user:ta", "{change:?}");
            assert_eq!(change.mechanism.as_deref(), Some("scram"), "{change:?}");
            // The denial names the viewer and the client's address, as if the client had sent it there.
            let denied = log.iter().find(|r| r.kind == "denied" && r.principal == "user:v").unwrap();
            assert_eq!((denied.action.as_str(), denied.resource.as_str()), ("CreateStream", "by-viewer"));
            assert!(denied.peer.starts_with("10.9.9.9"), "the client's address: {denied:?}");
            assert!(!log.iter().any(|r| r.kind == "change" && r.resource == "by-viewer"), "nothing for the viewer");
            assert!(!log.iter().any(|r| r.principal == "node:2" && r.kind == "change"), "no change as the node");
            for n in nodes {
                n.handle().stop();
                n.join().await.unwrap();
            }
        });
    });
}

// Kafka ACLs in the metadata group (ADR 0156): managed by tenant and cluster admins only, per tenant.

use lotse_auth::acl::{Acl, AclFilter, AclOperation, PatternType, Permission, ResourceType};

fn topic_acl(name: &str, principal: &str, op: AclOperation) -> Acl {
    Acl {
        resource_type: ResourceType::Topic,
        resource_name: name.into(),
        pattern: PatternType::Literal,
        principal: principal.into(),
        host: "*".into(),
        operation: op,
        permission: Permission::Allow,
    }
}

/// Waits until the cluster runs at version 0.5, where ACLs are written.
async fn at_0_5(rt: &SimRuntime, root: &Client<SimRuntime>) {
    for _ in 0..300 {
        let v = root.describe_upgrade().await.ok().and_then(|d| d.cluster_version);
        if v.is_some_and(|v| v >= lotse_proto::cluster_version::of(0, 5)) {
            return;
        }
        rt.sleep(TICK * 10).await;
    }
    panic!("the cluster reaches version 0.5");
}

/// Tenants `shop` and `lab`; in `shop` a tenant admin `ta`, one under a prefix (`nobody`), a producer, a consumer
/// and a viewer; in `lab` a tenant admin `mon`.
async fn acl_tenants(rt: &SimRuntime, root: &Client<SimRuntime>) {
    at_0_5(rt, root).await;
    root.create_tenant("shop").await.unwrap();
    root.create_tenant("lab").await.unwrap();
    let user = |n, tenant| binding(subject_kind::USER, n, 0, tenant, "");
    let add = vec![
        RoleBindingData { role: role::TENANT_ADMIN, ..user("ta", "shop") },
        RoleBindingData { role: role::TENANT_ADMIN, prefix: "orders".into(), ..user("nobody", "shop") },
        RoleBindingData { role: role::PRODUCER, ..user("p", "shop") },
        RoleBindingData { role: role::CONSUMER, ..user("c", "shop") },
        RoleBindingData { role: role::VIEWER, ..user("v", "shop") },
        RoleBindingData { role: role::TENANT_ADMIN, ..user("mon", "lab") },
    ];
    root.alter_role_bindings(add, Vec::new()).await.unwrap();
    settle(rt).await;
}

async fn stop(nodes: Vec<Node<SimRuntime>>) {
    for n in nodes {
        n.handle().stop();
        n.join().await.unwrap();
    }
}

#[test]
fn only_admins_manage_acls() {
    lotse_sim::check_few_seeds(3, |seed| {
        Sim::new(seed).run(|rt| async move {
            let nodes = cluster(&rt).await;
            let root = as_user(&rt, "root", "shop");
            acl_tenants(&rt, &root).await;
            let a = topic_acl("orders", "User:alice", AclOperation::Read);
            // A cluster admin manages any tenant's ACLs.
            root.create_acls("shop", vec![a.clone()]).await.expect("a cluster admin");
            root.create_acls("lab", vec![a.clone()]).await.expect("in any tenant");
            // The tenant admin of the whole tenant manages its ACLs.
            let ta = as_user(&rt, "ta", "shop");
            let b = topic_acl("payments", "User:bob", AclOperation::Write);
            ta.create_acls("shop", vec![b.clone()]).await.expect("the tenant's admin");
            assert_eq!(ta.describe_acls("shop", AclFilter::default()).await.unwrap(), vec![a.clone(), b.clone()]);
            // Nobody else: not the roles that use the tenant, not an admin under a prefix, not another tenant's admin.
            for user in ["p", "c", "v", "nobody", "mon"] {
                let them = as_user(&rt, user, "shop");
                assert!(refused(them.create_acls("shop", vec![b.clone()]).await), "{user} creates");
                assert!(refused(them.describe_acls("shop", AclFilter::default()).await), "{user} describes");
                assert!(refused(them.delete_acls("shop", vec![AclFilter::default()]).await), "{user} deletes");
            }
            // The tenant admin of lab manages lab's.
            let mon = as_user(&rt, "mon", "lab");
            assert_eq!(mon.delete_acls("lab", vec![AclFilter::default()]).await.unwrap(), vec![vec![a.clone()]]);
            // And ta not lab's.
            assert!(refused(ta.create_acls("lab", vec![b.clone()]).await), "not another tenant's");
            // A tenant that does not exist has none to manage.
            let none = root.create_acls("nowhere", vec![a.clone()]).await;
            assert!(matches!(none, Err(ClientError::Broker { code: ErrorCode::UNKNOWN_RESOURCE, .. })), "{none:?}");
            // An entry that could never match is refused, not stored.
            let dead = Acl { principal: "Group:*".into(), ..a.clone() };
            let refused_dead = root.create_acls("shop", vec![dead]).await;
            assert!(
                matches!(refused_dead, Err(ClientError::Broker { code: ErrorCode::INVALID_REQUEST, .. })),
                "{refused_dead:?}"
            );
            assert_eq!(root.describe_acls("shop", AclFilter::default()).await.unwrap(), vec![a, b]);
            stop(nodes).await;
        });
    });
}

#[test]
fn an_acl_all_on_the_cluster_does_not_make_an_admin() {
    lotse_sim::check_few_seeds(3, |seed| {
        Sim::new(seed).run(|rt| async move {
            let nodes = cluster(&rt).await;
            let root = as_user(&rt, "root", "shop");
            acl_tenants(&rt, &root).await;
            let cluster_all = Acl {
                resource_type: ResourceType::Cluster,
                resource_name: lotse_auth::acl::CLUSTER_NAME.into(),
                ..topic_acl("", "User:c", AclOperation::All)
            };
            let topics_all = topic_acl("*", "User:c", AclOperation::All);
            root.create_acls("shop", vec![cluster_all, topics_all]).await.unwrap();
            settle(&rt).await;
            let c = as_user(&rt, "c", "shop");
            let mine = topic_acl("orders", "User:c", AclOperation::Write);
            assert!(refused(c.create_acls("shop", vec![mine]).await), "creating ACLs needs a role");
            assert!(refused(c.describe_acls("shop", AclFilter::default()).await), "describing them too");
            assert!(refused(c.delete_acls("shop", vec![AclFilter::default()]).await), "deleting them too");
            let grant =
                vec![RoleBindingData { role: role::TENANT_ADMIN, ..binding(subject_kind::USER, "c", 0, "shop", "") }];
            assert!(refused(c.alter_role_bindings(grant, Vec::new()).await), "binding roles too");
            assert_eq!(root.describe_acls("shop", AclFilter::default()).await.unwrap().len(), 2, "nothing changed");
            stop(nodes).await;
        });
    });
}

#[test]
fn describe_acls_shows_only_the_requested_tenant() {
    lotse_sim::check_few_seeds(3, |seed| {
        Sim::new(seed).run(|rt| async move {
            let nodes = cluster(&rt).await;
            let root = as_user(&rt, "root", "shop");
            acl_tenants(&rt, &root).await;
            let in_shop = topic_acl("orders", "User:alice", AclOperation::Read);
            let in_lab = topic_acl("orders", "User:alice", AclOperation::Write);
            root.create_acls("shop", vec![in_shop.clone()]).await.unwrap();
            root.create_acls("lab", vec![in_lab.clone()]).await.unwrap();
            assert_eq!(root.describe_acls("shop", AclFilter::default()).await.unwrap(), vec![in_shop.clone()]);
            assert_eq!(root.describe_acls("lab", AclFilter::default()).await.unwrap(), vec![in_lab.clone()]);
            let ta = as_user(&rt, "ta", "shop");
            assert_eq!(ta.describe_acls("shop", AclFilter::default()).await.unwrap(), vec![in_shop.clone()]);
            // A filter narrows within the tenant, never beyond it.
            let writes = AclFilter { operation: Some(AclOperation::Write), ..AclFilter::default() };
            assert!(ta.describe_acls("shop", writes.clone()).await.unwrap().is_empty());
            assert_eq!(root.describe_acls("lab", writes).await.unwrap(), vec![in_lab]);
            let covering = AclFilter { resource_name: Some("orders".into()), matching: true, ..AclFilter::default() };
            assert_eq!(ta.describe_acls("shop", covering).await.unwrap(), vec![in_shop]);
            stop(nodes).await;
        });
    });
}

#[test]
fn a_delete_returns_what_it_removed_per_filter() {
    lotse_sim::check_few_seeds(3, |seed| {
        Sim::new(seed).run(|rt| async move {
            let nodes = cluster(&rt).await;
            let root = as_user(&rt, "root", "shop");
            acl_tenants(&rt, &root).await;
            let a = topic_acl("orders", "User:alice", AclOperation::Read);
            let b = topic_acl("orders", "User:bob", AclOperation::Write);
            let c = Acl { pattern: PatternType::Prefixed, ..topic_acl("ord", "User:alice", AclOperation::Describe) };
            let d = topic_acl("payments", "User:carol", AclOperation::Read);
            root.create_acls("shop", vec![a.clone(), b.clone(), c.clone(), d.clone()]).await.unwrap();
            root.create_acls("lab", vec![a.clone()]).await.unwrap();
            let ta = as_user(&rt, "ta", "shop");
            let filters = vec![
                AclFilter { principal: Some("User:alice".into()), ..AclFilter::default() },
                AclFilter { operation: Some(AclOperation::Write), ..AclFilter::default() },
                AclFilter { principal: Some("User:nobody".into()), ..AclFilter::default() },
                // An entry two filters match is named for each.
                AclFilter {
                    resource_name: Some("orders".into()),
                    pattern: Some(PatternType::Literal),
                    ..AclFilter::default()
                },
            ];
            let removed = ta.delete_acls("shop", filters).await.unwrap();
            // In the fixed order of entries: by resource name, so the prefix `ord` first.
            assert_eq!(removed, vec![vec![c, a.clone()], vec![b.clone()], vec![], vec![a.clone(), b]]);
            assert_eq!(ta.describe_acls("shop", AclFilter::default()).await.unwrap(), vec![d]);
            assert_eq!(root.describe_acls("lab", AclFilter::default()).await.unwrap(), vec![a], "lab keeps its own");
            // Deleting again finds nothing.
            let again = ta
                .delete_acls("shop", vec![AclFilter { principal: Some("User:alice".into()), ..AclFilter::default() }]);
            assert_eq!(again.await.unwrap(), vec![Vec::<Acl>::new()]);
            stop(nodes).await;
        });
    });
}

#[test]
fn acl_changes_are_audited_with_the_principal() {
    lotse_sim::check_few_seeds(3, |seed| {
        Sim::new(seed).run(|rt| async move {
            let nodes = audited_cluster(&rt).await;
            let root = as_user(&rt, "root", "shop");
            acl_tenants(&rt, &root).await;
            let ta = as_user(&rt, "ta", "shop");
            let a = topic_acl("orders", "User:alice", AclOperation::Read);
            ta.create_acls("shop", vec![a.clone()]).await.unwrap();
            ta.delete_acls("shop", vec![AclFilter::default()]).await.unwrap();
            let v = as_user(&rt, "v", "shop");
            assert!(refused(v.create_acls("shop", vec![a]).await));
            let log = audit_until(&rt, &root, |log| {
                log.iter().any(|r| r.kind == "change" && r.action == "add_acls")
                    && log.iter().any(|r| r.kind == "change" && r.action == "remove_acls")
                    && log.iter().any(|r| r.kind == "denied" && r.action == "CreateAcls")
            })
            .await;
            for action in ["add_acls", "remove_acls"] {
                let r = log.iter().find(|r| r.kind == "change" && r.action == action).unwrap();
                assert_eq!((r.principal.as_str(), r.tenant.as_str()), ("user:ta", "shop"), "{r:?}");
                assert!(r.after.contains("User:alice"), "the entries are named: {r:?}");
            }
            let denied = log.iter().find(|r| r.kind == "denied" && r.action == "CreateAcls").unwrap();
            assert_eq!((denied.principal.as_str(), denied.tenant.as_str()), ("user:v", "shop"), "{denied:?}");
            stop(nodes).await;
        });
    });
}

// Roles and ACLs in one check (ADR 0156): a role or an ACL allows, an ACL deny refuses.

fn deny_acl(name: &str, principal: &str, op: AclOperation) -> Acl {
    Acl { permission: Permission::Deny, ..topic_acl(name, principal, op) }
}

/// Streams `orders` and `payments` in `shop`, made by its tenant admin, and a record in each.
async fn shop_streams(rt: &SimRuntime) {
    let ta = as_user(rt, "ta", "shop");
    for s in ["orders", "payments"] {
        ta.create_stream(s, 1, 3).await.unwrap();
    }
    settle(rt).await;
    let p = as_user(rt, "p", "shop");
    for s in ["orders", "payments"] {
        p.produce(s, 0, batch("x")).await.unwrap();
    }
}

#[test]
fn an_acl_allow_grants_what_no_role_does() {
    lotse_sim::check_few_seeds(3, |seed| {
        Sim::new(seed).run(|rt| async move {
            let nodes = cluster(&rt).await;
            let root = as_user(&rt, "root", "shop");
            acl_tenants(&rt, &root).await;
            shop_streams(&rt).await;
            // `mon` administers lab and has no role in shop.
            let mon = as_user(&rt, "mon", "shop");
            assert!(kept_out(mon.fetch("payments", 0, 0, TICK).await), "no role, no ACL");
            root.create_acls("shop", vec![topic_acl("payments", "User:mon", AclOperation::Read)]).await.unwrap();
            settle(&rt).await;
            mon.fetch("payments", 0, 0, TICK).await.expect("the ACL allows reading");
            let seen: Vec<String> = mon.metadata(&[]).await.unwrap().resources.into_iter().map(|r| r.name).collect();
            assert_eq!(seen, vec!["payments".to_string()], "and seeing, which Read implies; nothing else");
            assert!(kept_out(mon.produce("payments", 0, batch("y")).await), "not writing");
            assert!(kept_out(mon.fetch("orders", 0, 0, TICK).await), "nor another topic");
            stop(nodes).await;
        });
    });
}

#[test]
fn an_acl_deny_refuses_what_a_role_allows() {
    lotse_sim::check_few_seeds(3, |seed| {
        Sim::new(seed).run(|rt| async move {
            let nodes = cluster(&rt).await;
            let root = as_user(&rt, "root", "shop");
            acl_tenants(&rt, &root).await;
            shop_streams(&rt).await;
            let c = as_user(&rt, "c", "shop");
            c.fetch("orders", 0, 0, TICK).await.expect("the consumer role reads");
            let deny = vec![
                deny_acl("orders", "User:c", AclOperation::Read),
                deny_acl("orders", "User:*", AclOperation::Write),
            ];
            root.create_acls("shop", deny).await.unwrap();
            settle(&rt).await;
            assert!(refused(c.fetch("orders", 0, 0, TICK).await), "the deny beats the role");
            c.fetch("payments", 0, 0, TICK).await.expect("other topics still allowed");
            // A deny for User:* holds for a cluster admin too: Lotse has no super users.
            assert!(refused(root.produce("orders", 0, batch("y")).await), "the cluster admin is refused too");
            root.produce("payments", 0, batch("y")).await.expect("elsewhere it writes");
            // And administration stays the roles': the admin lifts the deny.
            let all = AclFilter { permission: Some(Permission::Deny), ..AclFilter::default() };
            assert_eq!(root.delete_acls("shop", vec![all]).await.unwrap()[0].len(), 2);
            settle(&rt).await;
            c.fetch("orders", 0, 0, TICK).await.expect("the role allows again");
            root.produce("orders", 0, batch("z")).await.expect("so does the admin's");
            stop(nodes).await;
        });
    });
}

#[test]
fn a_refused_request_is_audited_as_a_denial_naming_the_acl() {
    lotse_sim::check_few_seeds(3, |seed| {
        Sim::new(seed).run(|rt| async move {
            let nodes = audited_cluster(&rt).await;
            let root = as_user(&rt, "root", "shop");
            acl_tenants(&rt, &root).await;
            shop_streams(&rt).await;
            // A deny from the consumer's own host only: its client connects from `c-c`.
            let deny = Acl { host: "c-c".into(), ..deny_acl("orders", "User:c", AclOperation::Read) };
            root.create_acls("shop", vec![deny]).await.unwrap();
            settle(&rt).await;
            let c = as_user(&rt, "c", "shop");
            assert!(refused(c.fetch("orders", 0, 0, TICK).await));
            let log = audit_until(&rt, &root, |log| {
                log.iter().any(|r| r.kind == "denied" && r.principal == "user:c" && r.resource == "orders")
            })
            .await;
            let denied = log.iter().find(|r| r.kind == "denied" && r.principal == "user:c").unwrap();
            assert_eq!(denied.tenant, "shop", "{denied:?}");
            assert!(denied.before.contains("User:c") && denied.before.contains("\"host\":\"c-c\""), "{denied:?}");
            assert!(denied.before.contains("Deny") && denied.before.contains("Read"), "{denied:?}");
            stop(nodes).await;
        });
    });
}
