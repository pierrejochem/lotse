//! The audit log (ADR 0149): a replicated group the metadata leader copies
//! every change into and every node writes its sign-ins and denials to.

use std::collections::BTreeMap;
use std::time::Duration;

use bytes::Bytes;
use lotse_auth::scram::{ScramCredential, ScramHash};
use lotse_client::{Client, ClientConfig, ClientError, Credentials};
use lotse_log::LogConfig;
use lotse_proto::cluster_version::of;
use lotse_proto::{
    AlterUpgradeRequest, AppendAuditRequest, AuditRecord, DescribeAuditRequest, ErrorCode, Request, Response,
};
use lotse_raft::{NodeId, Role};
use lotse_record::Batch;
use lotse_rt::{Clock, Conn, Link, Net, PeerIdentity, Rng, Spawn};
use lotse_server::version::Versions;
use lotse_server::{Node, NodeConfig, StateMachine};
use lotse_sim::{Sim, SimRuntime, check_few_seeds, check_seeds};

const TICK: Duration = Duration::from_millis(10);

/// The audit group in these tests; the binary uses 3, which the other
/// simulations give a configured stream.
const AUDIT: u64 = 9;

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

fn config(id: NodeId) -> NodeConfig {
    let peers: BTreeMap<NodeId, String> = (1..=3).map(|i| (i, format!("n{i}:7000"))).collect();
    NodeConfig {
        id,
        listen: peers[&id].clone(),
        peers,
        groups: vec![1, 2, AUDIT],
        tick: TICK,
        election_timeout: TICK * 10,
        heartbeat_interval: TICK * 2,
        pre_vote: true,
        log: LogConfig::default(),
        client_listen: Some(format!("n{id}:9000")),
        client_addrs: (1..=3).map(|i| (i, format!("n{i}:9000"))).collect(),
        zones: Default::default(),
        streams: Vec::new(),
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
        audit: lotse_server::AuditConfig { group: Some(AUDIT), ..lotse_server::AuditConfig::default() },
        versions: Default::default(),
        retention: lotse_server::RetentionConfig::keep(),
        join: false,
        auth: lotse_server::AuthConfig::none(),
    }
}

async fn cluster(rt: &SimRuntime) -> Vec<Node<SimRuntime>> {
    cluster_at(rt, Versions::default()).await
}

async fn cluster_at(rt: &SimRuntime, versions: Versions) -> Vec<Node<SimRuntime>> {
    start(rt, |id| NodeConfig { versions: versions.clone(), ..config(id) }).await
}

async fn start(rt: &SimRuntime, cfg: impl Fn(NodeId) -> NodeConfig) -> Vec<Node<SimRuntime>> {
    rt.net().verify_peers(true);
    let mut nodes = Vec::new();
    for id in 1..=3 {
        let host = rt.node(&format!("n{id}")).with_identity(Some(PeerIdentity::Node(id)));
        nodes.push(Node::start(host, cfg(id), |_| Nothing).await.unwrap());
    }
    nodes
}

/// A cluster that requires SCRAM, with the configured admin `admin`.
async fn secure_cluster(rt: &SimRuntime) -> Vec<Node<SimRuntime>> {
    let mut users = BTreeMap::new();
    users.insert("admin".to_string(), ScramCredential::new(ScramHash::Sha512, "admin-pw", b"configured-salt", 4096));
    let auth = lotse_server::AuthConfig {
        required: true,
        scram: true,
        users,
        admins: vec!["admin".into()],
        ..lotse_server::AuthConfig::none()
    };
    start(rt, |id| NodeConfig { auth: auth.clone(), ..config(id) }).await
}

fn signed_in(rt: &SimRuntime, host: &str, user: &str, password: &str) -> Client<SimRuntime> {
    Client::new(
        rt.node(host),
        ClientConfig {
            retry_for: Duration::from_secs(10),
            credentials: Some(Credentials::Scram { user: user.into(), password: password.into() }),
            ..ClientConfig::new((1..=3).map(|i| format!("n{i}:9000")).collect())
        },
    )
}

/// The audit log once `found` holds for it.
async fn audit_until(
    rt: &SimRuntime,
    c: &Client<SimRuntime>,
    what: &str,
    found: impl Fn(&[AuditRecord]) -> bool,
) -> Vec<AuditRecord> {
    for _ in 0..300 {
        let log = audit_log(c).await;
        if found(&log) {
            return log;
        }
        rt.sleep(TICK * 10).await;
    }
    let log = audit_log(c).await;
    panic!("the audit log never held {what}; it holds {log:?}");
}

fn client(rt: &SimRuntime, host: &str) -> Client<SimRuntime> {
    Client::new(
        rt.node(host),
        ClientConfig {
            retry_for: Duration::from_secs(10),
            ..ClientConfig::new((1..=3).map(|i| format!("n{i}:9000")).collect())
        },
    )
}

fn all_from(from: Option<u64>, limit: u32) -> DescribeAuditRequest {
    DescribeAuditRequest { from, limit, tenant: None, principal: None, kind: None, since_ms: None, until_ms: None }
}

/// Every record of the audit log, page by page.
async fn audit_log(c: &Client<SimRuntime>) -> Vec<AuditRecord> {
    let mut out = Vec::new();
    let mut at = None;
    loop {
        let page = c.describe_audit(all_from(at, 0)).await.expect("the audit log reads");
        if page.records.is_empty() {
            return out;
        }
        out.extend(page.records);
        at = Some(page.next);
    }
}

/// The audit log once it holds the tenant creations named, waiting for
/// the pump.
async fn audit_with(rt: &SimRuntime, c: &Client<SimRuntime>, tenants: &[String]) -> Vec<AuditRecord> {
    for _ in 0..300 {
        let log = audit_log(c).await;
        let made = |t: &String| log.iter().any(|r| r.action == "create_tenant" && r.resource == *t);
        if tenants.iter().all(made) {
            return log;
        }
        rt.sleep(TICK * 10).await;
    }
    let log = audit_log(c).await;
    let held: Vec<(u64, &str, &str, Option<u64>)> =
        log.iter().map(|r| (r.offset, r.action.as_str(), r.resource.as_str(), r.meta_index)).collect();
    panic!("the audit log never held every tenant of {tenants:?}; it holds {held:?}");
}

/// Waits until the cluster runs at version 0.4, from which changes are
/// audited (ADR 0149).
async fn at_0_4(rt: &SimRuntime, c: &Client<SimRuntime>) {
    for _ in 0..600 {
        if c.describe_upgrade().await.ok().and_then(|d| d.cluster_version).is_some_and(|v| v >= of(0, 4)) {
            return;
        }
        rt.sleep(TICK * 10).await;
    }
    panic!("the cluster never took version 0.4");
}

async fn stop(nodes: Vec<Node<SimRuntime>>) {
    for n in &nodes {
        n.handle().stop();
    }
    for n in nodes {
        let _ = n.join().await;
    }
}

/// The audit group is a group like the coordinator group: configured on
/// every node, it elects a leader.
#[test]
fn the_audit_group_elects_a_leader() {
    check_few_seeds(3, |seed| {
        Sim::new(seed).run(|rt| async move {
            let nodes = cluster(&rt).await;
            let deadline = rt.now() + TICK * 500;
            while !nodes.iter().any(|n| n.handle().status(AUDIT).is_some_and(|s| s.role == Role::Leader)) {
                assert!(rt.now() < deadline, "no leader for the audit group");
                rt.sleep(TICK * 5).await;
            }
            stop(nodes).await;
        });
    });
}

/// Every metadata change lands in the audit log once, in index order,
/// with who made it, also when the metadata leader goes away mid-way.
#[test]
fn the_pump_copies_each_change_once_across_a_failover() {
    check_few_seeds(3, |seed| {
        Sim::new(seed).run(|rt| async move {
            let mut nodes = cluster(&rt).await;
            let c = client(&rt, "c");
            at_0_4(&rt, &c).await;
            let names: Vec<String> = (0..10).map(|i| format!("t{i}")).collect();
            for name in &names[..5] {
                c.create_tenant(name).await.expect("created");
            }
            // The metadata leader goes; the others go on.
            let leader = nodes
                .iter()
                .position(|n| n.handle().status(1).is_some_and(|s| s.role == Role::Leader))
                .expect("a metadata leader");
            let gone = nodes.remove(leader);
            gone.handle().stop();
            let _ = gone.join().await;
            for name in &names[5..] {
                c.create_tenant(name).await.expect("created on the new leader");
            }
            let log = audit_with(&rt, &c, &names).await;
            let changes: Vec<&AuditRecord> = log.iter().filter(|r| r.kind == "change").collect();
            let indexes: Vec<u64> = changes.iter().map(|r| r.meta_index.expect("a change names its index")).collect();
            assert!(indexes.windows(2).all(|w| w[0] < w[1]), "once each, in index order: {indexes:?}");
            for name in &names {
                let r = changes.iter().find(|r| r.resource == *name).expect("there");
                assert_eq!((r.action.as_str(), r.principal.as_str()), ("create_tenant", "anonymous"));
                assert_eq!(r.tenant, *name);
            }
            for w in log.windows(2) {
                assert_eq!(w[1].prev_hash, w[0].hash, "the chain holds at {}", w[1].offset);
            }
            stop(nodes).await;
        });
    });
}

/// A copied change is a JSON line on `lotse::audit` too, as every event a
/// node records is, so a log shipper sees changes without reading the API.
#[test]
fn copied_changes_are_logged_as_json_lines() {
    use std::sync::{Arc, Mutex};
    #[derive(Clone, Default)]
    struct Lines(Arc<Mutex<Vec<u8>>>);
    impl std::io::Write for Lines {
        fn write(&mut self, b: &[u8]) -> std::io::Result<usize> {
            self.0.lock().unwrap().extend_from_slice(b);
            Ok(b.len())
        }
        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }
    // Process-wide, set once: a subscriber scoped to this thread would
    // race other tests' threads over each callsite's cached interest, and
    // setting a global one rebuilds that cache. Other tests' lines land
    // here too; only this test's own change is looked for.
    static LINES: std::sync::OnceLock<Lines> = std::sync::OnceLock::new();
    let lines = LINES
        .get_or_init(|| {
            let lines = Lines::default();
            let writer = lines.clone();
            let subscriber = tracing_subscriber::fmt()
                .with_env_filter("lotse::audit=info")
                .with_writer(move || writer.clone())
                .with_ansi(false)
                .finish();
            tracing::subscriber::set_global_default(subscriber)
                .expect("no other global subscriber in this test binary");
            lines
        })
        .clone();
    Sim::new(7).run(|rt| async move {
        let nodes = cluster(&rt).await;
        let c = client(&rt, "c");
        at_0_4(&rt, &c).await;
        c.create_tenant("logged").await.expect("created");
        audit_with(&rt, &c, &["logged".to_string()]).await;
        stop(nodes).await;
    });
    let out = String::from_utf8(lines.0.lock().unwrap().clone()).unwrap();
    let change = out.lines().filter_map(|l| l.find('{').map(|i| &l[i..])).find_map(|j| {
        let v: serde_json::Value = serde_json::from_str(j).ok()?;
        (v["kind"] == "change" && v["action"] == "create_tenant" && v["resource"] == "logged").then_some(v)
    });
    let change = change.unwrap_or_else(|| panic!("no JSON line for the copied change in:\n{out}"));
    assert_eq!(change["principal"], "anonymous");
    assert!(change["meta_index"].as_u64().is_some(), "{change}");
}

/// Below cluster version 0.4 nothing is attributed or copied; once it is
/// raised, the next change is.
#[test]
fn nothing_is_audited_before_0_4() {
    check_few_seeds(2, |seed| {
        Sim::new(seed).run(|rt| async move {
            let old = Versions { release: "0.3.0".into(), oldest: of(0, 2), newest: of(0, 3) };
            let nodes = cluster_at(&rt, old).await;
            let c = client(&rt, "c");
            c.create_tenant("before").await.expect("created");
            match c.describe_audit(all_from(None, 0)).await {
                Err(ClientError::Broker { code: ErrorCode::UNSUPPORTED_VERSION, .. }) => {}
                other => panic!("an audit log before 0.4: {other:?}"),
            }
            stop(nodes).await;
            // The same disks with 0.4 nodes (the next release, whose window still holds
            // 0.3), and the version raised.
            let next = Versions { release: "0.4.0".into(), oldest: of(0, 3), newest: of(0, 4) };
            let nodes = cluster_at(&rt, next).await;
            let raise = AlterUpgradeRequest { cluster_version: Some(of(0, 4)), ..Default::default() };
            // Once every node reported its release (ADR 0127).
            let mut raised = false;
            for _ in 0..100 {
                if c.alter_upgrade(raise).await.is_ok() {
                    raised = true;
                    break;
                }
                rt.sleep(TICK * 10).await;
            }
            assert!(raised, "the cluster version was never raised to 0.4");
            c.create_tenant("after").await.expect("created");
            let log = audit_with(&rt, &c, &["after".to_string()]).await;
            assert!(!log.iter().any(|r| r.resource == "before"), "nothing from before 0.4: {log:?}");
            stop(nodes).await;
        });
    });
}

/// Only nodes write to the audit log.
#[test]
fn append_audit_is_for_nodes_only() {
    check_few_seeds(2, |seed| {
        Sim::new(seed).run(|rt| async move {
            let nodes = cluster(&rt).await;
            let conn = rt.node("c").connect("n1:9000", Link::Client).await.unwrap();
            let req = Request::AppendAudit(AppendAuditRequest { events: vec![Bytes::from_static(b"\x01")] });
            conn.send(lotse_proto::encode_request(1, &req)).await.unwrap();
            let frame = conn.recv().await.unwrap().expect("an answer");
            match lotse_proto::decode_response(frame, lotse_proto::ApiKey::APPEND_AUDIT).unwrap().1 {
                Response::Admin(a) => assert_eq!(a.error, ErrorCode::UNAUTHORIZED, "{a:?}"),
                Response::Refused { code, .. } => assert_eq!(code, ErrorCode::UNAUTHORIZED),
                other => panic!("{other:?}"),
            }
            stop(nodes).await;
        });
    });
}

/// Nodes on plain TCP (a one-machine trial on loopback) prove no identity,
/// so they reach each other as anonymous: they still keep an audit log,
/// and the metadata log is not held for ever.
#[test]
fn a_cluster_without_node_identities_keeps_its_audit_log() {
    check_few_seeds(2, |seed| {
        Sim::new(seed).run(|rt| async move {
            let mut nodes = Vec::new();
            for id in 1..=3 {
                nodes.push(Node::start(rt.node(&format!("n{id}")), config(id), |_| Nothing).await.unwrap());
            }
            let c = client(&rt, "c");
            at_0_4(&rt, &c).await;
            c.create_tenant("plain").await.expect("created");
            audit_with(&rt, &c, &["plain".to_string()]).await;
            stop(nodes).await;
        });
    });
}

/// `DescribeAudit` pages with `next`, which moves past records a filter
/// leaves out.
#[test]
fn describe_audit_pages_with_next() {
    check_few_seeds(2, |seed| {
        Sim::new(seed).run(|rt| async move {
            let nodes = cluster(&rt).await;
            let c = client(&rt, "c");
            at_0_4(&rt, &c).await;
            let names: Vec<String> = (0..30).map(|i| format!("p{i:02}")).collect();
            for name in &names {
                c.create_tenant(name).await.expect("created");
            }
            let all = audit_with(&rt, &c, &names).await;
            let mut paged = Vec::new();
            let mut at = None;
            loop {
                let page = c.describe_audit(all_from(at, 7)).await.unwrap();
                assert!(page.records.len() <= 7);
                if page.records.is_empty() {
                    break;
                }
                paged.extend(page.records);
                at = Some(page.next);
            }
            assert_eq!(paged.len(), all.len(), "pages hold every record once");
            // One tenant's events: `next` passes the others.
            let only = DescribeAuditRequest { tenant: Some("p29".into()), ..all_from(None, 1) };
            let page = c.describe_audit(only).await.unwrap();
            assert_eq!(page.records.len(), 1);
            assert_eq!(page.records[0].resource, "p29");
            assert!(page.next > page.records[0].offset);
            let kind = DescribeAuditRequest { kind: Some("nonsense".into()), ..all_from(None, 0) };
            assert!(c.describe_audit(kind).await.is_err(), "an unknown kind is refused");
            stop(nodes).await;
        });
    });
}

/// A new audit leader chains on from the last record it applied, so the
/// chain holds across the change of leader.
#[test]
fn a_new_audit_leader_chains_on() {
    check_few_seeds(3, |seed| {
        Sim::new(seed).run(|rt| async move {
            let mut nodes = cluster(&rt).await;
            let c = client(&rt, "c");
            at_0_4(&rt, &c).await;
            let names: Vec<String> = (0..8).map(|i| format!("a{i}")).collect();
            for name in &names[..4] {
                c.create_tenant(name).await.expect("created");
            }
            audit_with(&rt, &c, &names[..4]).await;
            let leader = nodes
                .iter()
                .position(|n| n.handle().status(AUDIT).is_some_and(|s| s.role == Role::Leader))
                .expect("an audit leader");
            let gone = nodes.remove(leader);
            gone.handle().stop();
            let _ = gone.join().await;
            for name in &names[4..] {
                c.create_tenant(name).await.expect("created");
            }
            let log = audit_with(&rt, &c, &names).await;
            for w in log.windows(2) {
                assert_eq!(w[1].prev_hash, w[0].hash, "the chain holds at {}", w[1].offset);
            }
            stop(nodes).await;
        });
    });
}

/// Sign-ins and refused sign-ins are recorded with who, how and from where.
#[test]
fn sign_ins_and_refusals_reach_the_audit_log() {
    check_few_seeds(2, |seed| {
        Sim::new(seed).run(|rt| async move {
            let nodes = secure_cluster(&rt).await;
            let admin = signed_in(&rt, "c1", "admin", "admin-pw");
            at_0_4(&rt, &admin).await;
            // A sign-in after 0.4 is in force: the one before was not audited.
            let fresh = signed_in(&rt, "c1", "admin", "admin-pw");
            fresh.describe_upgrade().await.expect("signed in");
            let eve = signed_in(&rt, "c2", "eve", "guess");
            assert!(eve.create_tenant("x").await.is_err(), "a wrong password is refused");
            let log = audit_until(&rt, &admin, "a sign-in and a refusal", |log| {
                log.iter().any(|r| r.kind == "sign_in" && r.principal == "user:admin")
                    && log.iter().any(|r| r.kind == "sign_in_refused" && r.principal == "eve")
            })
            .await;
            let ok = log.iter().find(|r| r.kind == "sign_in" && r.principal == "user:admin").unwrap();
            assert_eq!(ok.mechanism.as_deref(), Some("scram"));
            assert!(ok.peer.starts_with("c1"), "{ok:?}");
            let refused = log.iter().find(|r| r.kind == "sign_in_refused" && r.principal == "eve").unwrap();
            assert_eq!(refused.outcome, Some(ErrorCode::AUTHENTICATION_FAILED.0));
            assert!(refused.peer.starts_with("c2"), "{refused:?}");
            stop(nodes).await;
        });
    });
}

/// A request the roles refuse is recorded with its name and who sent it.
#[test]
fn a_denied_request_is_recorded_with_its_resource() {
    check_few_seeds(2, |seed| {
        Sim::new(seed).run(|rt| async move {
            let nodes = secure_cluster(&rt).await;
            let admin = signed_in(&rt, "c1", "admin", "admin-pw");
            at_0_4(&rt, &admin).await;
            admin.set_user_password("bob", "bob-pw").await.expect("bob");
            rt.sleep(TICK * 50).await;
            let bob = signed_in(&rt, "c2", "bob", "bob-pw");
            assert!(bob.create_tenant("bobs").await.is_err(), "bob has no role");
            let log = audit_until(&rt, &admin, "bob's denial", |log| {
                log.iter().any(|r| r.kind == "denied" && r.principal == "user:bob")
            })
            .await;
            let d = log.iter().find(|r| r.kind == "denied" && r.principal == "user:bob").unwrap();
            assert_eq!(d.action, "CreateTenant");
            assert_eq!(d.resource, "bobs");
            assert_eq!(d.outcome, Some(ErrorCode::UNAUTHORIZED.0));
            stop(nodes).await;
        });
    });
}

/// A native `DeleteGroups` refused as a whole is recorded under the group the roles refused, not the first named.
#[test]
fn a_denied_group_deletion_names_the_refused_group() {
    use lotse_proto::{RoleBindingData, role, subject_kind};
    check_few_seeds(2, |seed| {
        Sim::new(seed).run(|rt| async move {
            let nodes = secure_cluster(&rt).await;
            let admin = signed_in(&rt, "c1", "admin", "admin-pw");
            at_0_4(&rt, &admin).await;
            admin.set_user_password("bob", "bob-pw").await.expect("bob");
            let mine = RoleBindingData {
                subject_kind: subject_kind::USER,
                subject: "bob".into(),
                role: role::CONSUMER,
                tenant: lotse_server::DEFAULT_TENANT.into(),
                prefix: "mine-".into(),
            };
            admin.alter_role_bindings(vec![mine], vec![]).await.expect("bound");
            rt.sleep(TICK * 50).await;
            let bob = signed_in(&rt, "c2", "bob", "bob-pw");
            let refused = bob.delete_groups(&["mine-a", "theirs"]).await.unwrap_err();
            assert!(
                matches!(refused, ClientError::Broker { code: ErrorCode::UNAUTHORIZED, .. }),
                "all or nothing: {refused:?}"
            );
            let log = audit_until(&rt, &admin, "bob's denial", |log| {
                log.iter().any(|r| r.kind == "denied" && r.principal == "user:bob")
            })
            .await;
            let d = log.iter().find(|r| r.kind == "denied" && r.principal == "user:bob").unwrap();
            assert_eq!((d.action.as_str(), d.resource.as_str()), ("DeleteGroups", "theirs"), "{d:?}");
            stop(nodes).await;
        });
    });
}

/// Many wrong passwords at once fold into few records with a count.
#[test]
fn refused_sign_ins_fold_per_round() {
    check_few_seeds(2, |seed| {
        Sim::new(seed).run(|rt| async move {
            let nodes = secure_cluster(&rt).await;
            let admin = signed_in(&rt, "c1", "admin", "admin-pw");
            at_0_4(&rt, &admin).await;
            let mut tries = Vec::new();
            for i in 0..50 {
                let rt2 = rt.clone();
                tries.push(rt.spawn(async move {
                    let c = Client::new(
                        rt2.node("storm"),
                        ClientConfig {
                            retry_for: Duration::from_millis(1),
                            credentials: Some(Credentials::Scram { user: "mallory".into(), password: format!("{i}") }),
                            ..ClientConfig::new(vec!["n1:9000".into()])
                        },
                    );
                    let _ = c.create_tenant("x").await;
                }));
            }
            for t in tries {
                let _ = t.await;
            }
            let log = audit_until(&rt, &admin, "mallory's 50 tries", |log| {
                log.iter().filter(|r| r.principal == "mallory").map(|r| u64::from(r.count)).sum::<u64>() >= 50
            })
            .await;
            let records = log.iter().filter(|r| r.principal == "mallory").count();
            assert!(records < 50, "50 refusals in {records} records: folded");
            stop(nodes).await;
        });
    });
}

/// Events wait on their node while the audit group has no quorum, and
/// arrive once each when it has one again.
#[test]
fn events_wait_while_the_audit_group_is_down() {
    check_few_seeds(2, |seed| {
        Sim::new(seed).run(|rt| async move {
            let nodes = secure_cluster(&rt).await;
            let admin = signed_in(&rt, "c1", "admin", "admin-pw");
            at_0_4(&rt, &admin).await;
            for (a, b) in [("n1", "n2"), ("n1", "n3"), ("n2", "n3")] {
                rt.net().block(a, b);
            }
            for i in 0..3 {
                let c = signed_in(&rt, &format!("cut{i}"), "admin", "admin-pw");
                let _ = c.describe_upgrade().await;
            }
            rt.sleep(TICK * 100).await;
            rt.net().heal();
            let log = audit_until(&rt, &admin, "the three sign-ins made while cut off", |log| {
                (0..3).all(|i| log.iter().any(|r| r.kind == "sign_in" && r.peer.starts_with(&format!("cut{i}"))))
            })
            .await;
            // Each connection's sign-in once: a client signs in on each node
            // it talks to.
            let peers: Vec<&str> = log.iter().filter(|r| r.kind == "sign_in").map(|r| r.peer.as_str()).collect();
            let mut unique = peers.clone();
            unique.sort();
            unique.dedup();
            assert_eq!(unique.len(), peers.len(), "a connection's sign-in twice: {peers:?}");
            stop(nodes).await;
        });
    });
}

/// Nobody writes to the audit log through the API: its name cannot be
/// taken by a stream, queue or exchange, and the cluster's metadata does
/// not list it, so no request finds an id to write to.
#[test]
fn the_audit_log_refuses_every_write() {
    check_few_seeds(2, |seed| {
        Sim::new(seed).run(|rt| async move {
            let nodes = cluster(&rt).await;
            let c = client(&rt, "c");
            c.create_tenant("default").await.ok();
            let refused = |r: Result<u64, ClientError>| {
                matches!(r, Err(ClientError::Broker { code: ErrorCode::INVALID_REQUEST, .. }))
            };
            assert!(refused(c.create_stream("__audit", 1, 1).await), "a stream named __audit");
            assert!(refused(c.create_queue("__audit", 1, None).await), "a queue named __audit");
            assert!(
                refused(c.declare_exchange("__audit", lotse_route::ExchangeKind::Fanout).await),
                "an exchange named __audit"
            );
            let m = c.metadata(&[]).await.expect("metadata");
            assert!(!m.resources.iter().any(|r| r.name == "__audit"), "not listed");
            stop(nodes).await;
        });
    });
}

/// Cluster admins and auditors read every event; an admin of a whole
/// tenant reads only that tenant's; an admin of some of its names, or a
/// viewer, reads none.
#[test]
fn describe_audit_filters_to_whole_tenant_admins() {
    use lotse_proto::{RoleBindingData, role, subject_kind};
    check_few_seeds(2, |seed| {
        Sim::new(seed).run(|rt| async move {
            let nodes = secure_cluster(&rt).await;
            let admin = signed_in(&rt, "c1", "admin", "admin-pw");
            at_0_4(&rt, &admin).await;
            for t in ["shop", "lab"] {
                admin.create_tenant(t).await.expect("tenant");
            }
            let bind = |user: &str, r: u8, tenant: &str, prefix: &str| RoleBindingData {
                subject_kind: subject_kind::USER,
                subject: user.into(),
                role: r,
                tenant: tenant.into(),
                prefix: prefix.into(),
            };
            for (user, r, tenant, prefix) in [
                ("whole", role::TENANT_ADMIN, "shop", ""),
                ("part", role::TENANT_ADMIN, "shop", "orders."),
                ("look", role::VIEWER, "shop", ""),
                ("aud", role::CLUSTER_AUDITOR, "", ""),
            ] {
                admin.set_user_password(user, "pw").await.expect("user");
                admin.alter_role_bindings(vec![bind(user, r, tenant, prefix)], vec![]).await.expect("bound");
            }
            let everything = audit_until(&rt, &admin, "both tenants", |log| {
                ["shop", "lab"].iter().all(|t| log.iter().any(|r| r.action == "create_tenant" && r.resource == *t))
            })
            .await;
            rt.sleep(TICK * 50).await;
            let as_user = |u: &str| signed_in(&rt, &format!("as-{u}"), u, "pw");
            let aud = audit_log(&as_user("aud")).await;
            assert!(aud.len() >= everything.len(), "an auditor reads every event");
            let whole = audit_log(&as_user("whole")).await;
            assert!(!whole.is_empty() && whole.iter().all(|r| r.tenant == "shop"), "only shop's: {whole:?}");
            assert!(whole.iter().any(|r| r.action == "create_tenant" && r.resource == "shop"));
            for u in ["part", "look"] {
                match as_user(u).describe_audit(all_from(None, 0)).await {
                    Err(ClientError::Broker { code: ErrorCode::UNAUTHORIZED, .. }) => {}
                    other => panic!("{u} read the audit log: {other:?}"),
                }
            }
            let verified = as_user("aud").verify_audit(None).await.expect("verified");
            assert_eq!(verified.broken_at, None);
            assert!(verified.checked as usize >= everything.len());
            stop(nodes).await;
        });
    });
}

/// A delete names what it deleted and its tenant, though by the time the
/// pump copies it the resource is gone: a tenant's admin sees who deleted
/// the tenant's streams.
#[test]
fn a_delete_keeps_its_name_and_tenant() {
    check_few_seeds(3, |seed| {
        Sim::new(seed).run(|rt| async move {
            let nodes = cluster(&rt).await;
            let c = client(&rt, "c");
            at_0_4(&rt, &c).await;
            c.create_tenant("shop").await.expect("tenant");
            let shop = Client::new(
                rt.node("c-shop"),
                ClientConfig {
                    retry_for: Duration::from_secs(10),
                    tenant: "shop".into(),
                    ..ClientConfig::new((1..=3).map(|i| format!("n{i}:9000")).collect())
                },
            );
            shop.create_stream("orders", 1, 3).await.expect("stream");
            shop.delete("orders").await.expect("deleted");
            let log = audit_until(&rt, &c, "the delete", |log| log.iter().any(|r| r.action == "delete")).await;
            let d = log.iter().find(|r| r.action == "delete").unwrap();
            assert_eq!((d.resource.as_str(), d.tenant.as_str()), ("orders", "shop"), "{d:?}");
            stop(nodes).await;
        });
    });
}

/// A conditional delete waits for every partition's answer before it is
/// proposed: it is still made by whoever asked for it, not by whoever's
/// request the node served last.
#[test]
fn a_conditional_delete_is_made_by_who_asked() {
    use std::sync::Arc;
    use std::sync::atomic::{AtomicBool, Ordering};
    check_few_seeds(5, |seed| {
        Sim::new(seed).run(|rt| async move {
            let mut users = BTreeMap::new();
            for u in ["alice", "bob"] {
                users.insert(
                    u.to_string(),
                    ScramCredential::new(ScramHash::Sha512, &format!("{u}-pw"), b"configured-salt", 4096),
                );
            }
            let auth = lotse_server::AuthConfig {
                required: true,
                scram: true,
                users,
                admins: vec!["alice".into(), "bob".into()],
                ..lotse_server::AuthConfig::none()
            };
            let nodes = start(&rt, |id| NodeConfig { auth: auth.clone(), ..config(id) }).await;
            let alice = signed_in(&rt, "c-alice", "alice", "alice-pw");
            at_0_4(&rt, &alice).await;
            alice.create_stream("old", 3, 3).await.expect("stream");
            // Bob keeps the nodes busy with requests of his own meanwhile.
            let done = Arc::new(AtomicBool::new(false));
            let busy = {
                let (rt2, done) = (rt.clone(), done.clone());
                rt.spawn(async move {
                    let bob = signed_in(&rt2, "c-bob", "bob", "bob-pw");
                    while !done.load(Ordering::Relaxed) {
                        let _ = bob.describe_tenants().await;
                        rt2.sleep(TICK / 4).await;
                    }
                })
            };
            alice.delete_if_empty("old").await.expect("deleted");
            done.store(true, Ordering::Relaxed);
            let _ = busy.await;
            let log = audit_until(&rt, &alice, "the delete", |log| log.iter().any(|r| r.action == "delete")).await;
            let d = log.iter().find(|r| r.action == "delete").unwrap();
            assert_eq!(d.principal, "user:alice", "{d:?}");
            stop(nodes).await;
        });
    });
}

/// A reader is shown only records that are applied: the audit leader may
/// hold a record of its own that it has not committed, which an election
/// can replace, and a reader paging with `next` would then skip the one
/// that took its place.
#[test]
fn describe_audit_shows_only_applied_records() {
    check_few_seeds(5, |seed| {
        Sim::new(seed).run(|rt| async move {
            let nodes = secure_cluster(&rt).await;
            let admin = signed_in(&rt, "c-admin", "admin", "admin-pw");
            at_0_4(&rt, &admin).await;
            let before = audit_log(&admin).await;
            let leader = nodes
                .iter()
                .position(|n| n.handle().status(AUDIT).is_some_and(|s| s.role == Role::Leader))
                .expect("an audit leader") as u64
                + 1;
            // Cut the leader off from its followers; a client on it signs in,
            // an event its node writes to itself and cannot commit.
            for other in (1..=3).filter(|i| *i != leader) {
                rt.net().block(&format!("n{leader}"), &format!("n{other}"));
            }
            let lonely = Client::new(
                rt.node("c-lonely"),
                ClientConfig {
                    retry_for: Duration::from_millis(50),
                    credentials: Some(Credentials::Scram { user: "admin".into(), password: "admin-pw".into() }),
                    ..ClientConfig::new(vec![format!("n{leader}:9000")])
                },
            );
            let mut shown = Vec::new();
            for _ in 0..6 {
                if let Ok(page) = lonely.describe_audit(all_from(None, 0)).await {
                    shown.extend(page.records.into_iter().filter(|r| !before.iter().any(|b| b.offset == r.offset)));
                }
                rt.sleep(TICK).await;
            }
            rt.net().heal();
            let after = audit_until(&rt, &admin, "records after the heal", |log| log.len() > before.len()).await;
            for r in &shown {
                let kept = after.iter().find(|a| a.offset == r.offset);
                assert_eq!(
                    kept.map(|a| &a.hash),
                    Some(&r.hash),
                    "offset {} was shown as {r:?}, the log holds {kept:?}",
                    r.offset
                );
            }
            stop(nodes).await;
        });
    });
}

/// The audit simulation (ADR 0149): two cluster admins create tenants
/// while nodes crash and come back, links break (also between the audit
/// group's voters and the metadata leader) and leaders move. Checked,
/// with an oracle written here:
/// - every acknowledged creation is in the audit log exactly once, made
///   by the admin who made it;
/// - no creation is in it twice, acknowledged or not;
/// - copied changes follow the metadata log's order;
/// - every record names the hash of the one before.
#[test]
fn audit_records_every_change_once_under_faults() {
    use std::sync::{Arc, Mutex};
    check_seeds(20, |seed| {
        Sim::new(seed).run(|rt| async move {
            let mut users = BTreeMap::new();
            for u in ["alice", "bob"] {
                users.insert(
                    u.to_string(),
                    ScramCredential::new(ScramHash::Sha512, &format!("{u}-pw"), b"configured-salt", 4096),
                );
            }
            let auth = lotse_server::AuthConfig {
                required: true,
                scram: true,
                users,
                admins: vec!["alice".into(), "bob".into()],
                ..lotse_server::AuthConfig::none()
            };
            // Small segments: the metadata log rolls and is trimmed, held
            // back by the copy, and a node that comes back may need a
            // snapshot of it.
            let log = LogConfig { segment_bytes: 2048, index_interval_bytes: 512 };
            let cfg = |id: NodeId| NodeConfig { auth: auth.clone(), log, ..config(id) };
            rt.net().verify_peers(true);
            let hosts: Vec<_> =
                (1..=3).map(|id| rt.node(&format!("n{id}")).with_identity(Some(PeerIdentity::Node(id)))).collect();
            let mut running: Vec<Option<Node<SimRuntime>>> = Vec::new();
            for (i, h) in hosts.iter().enumerate() {
                running.push(Some(Node::start(h.clone(), cfg(i as u64 + 1), |_| Nothing).await.unwrap()));
            }
            let alice = signed_in(&rt, "c-alice", "alice", "alice-pw");
            at_0_4(&rt, &alice).await;

            // Each admin creates its tenants in turn; what was acknowledged.
            let acked: Arc<Mutex<Vec<(String, String)>>> = Arc::default();
            let asked: Arc<Mutex<Vec<String>>> = Arc::default();
            let mut writers = Vec::new();
            for user in ["alice", "bob"] {
                let (rt2, acked, asked) = (rt.clone(), acked.clone(), asked.clone());
                writers.push(rt.spawn(async move {
                    let c = signed_in(&rt2, &format!("w-{user}"), user, &format!("{user}-pw"));
                    for i in 0..20 {
                        let name = format!("{user}-{i}");
                        asked.lock().unwrap().push(name.clone());
                        if c.create_tenant(&name).await.is_ok() {
                            acked.lock().unwrap().push((name, format!("user:{user}")));
                        }
                        rt2.sleep(TICK * (5 + rt2.below(50) as u32)).await;
                    }
                }));
            }

            // A reader keeps reading while the faults go on: whatever it is
            // shown must stay where it was shown, as it was shown.
            let seen: Arc<Mutex<BTreeMap<u64, Bytes>>> = Arc::default();
            let done = Arc::new(std::sync::atomic::AtomicBool::new(false));
            let reader = {
                let (rt2, seen, done) = (rt.clone(), seen.clone(), done.clone());
                rt.spawn(async move {
                    let c = signed_in(&rt2, "r-alice", "alice", "alice-pw");
                    while !done.load(std::sync::atomic::Ordering::Relaxed) {
                        if let Ok(page) = c.describe_audit(all_from(None, 0)).await {
                            let mut seen = seen.lock().unwrap();
                            for r in page.records {
                                let hash = r.hash.clone();
                                let earlier = seen.insert(r.offset, r.hash);
                                assert!(
                                    earlier.is_none_or(|h| h == hash),
                                    "offset {} was shown with another record",
                                    r.offset
                                );
                            }
                        }
                        rt2.sleep(TICK * (1 + rt2.below(5) as u32)).await;
                    }
                })
            };

            // Faults while they write.
            for _ in 0..8 {
                rt.sleep(TICK * (10 + rt.below(40) as u32)).await;
                let who = rt.below(3) as usize;
                match rt.below(3) {
                    0 => {
                        // A crash, and back after a while.
                        if let Some(n) = running[who].take() {
                            n.handle().stop();
                            let _ = n.join().await;
                            hosts[who].crash();
                            rt.sleep(TICK * (20 + rt.below(60) as u32)).await;
                            running[who] =
                                Some(Node::start(hosts[who].clone(), cfg(who as u64 + 1), |_| Nothing).await.unwrap());
                        }
                    }
                    1 => {
                        rt.net().isolate(&format!("n{}", who + 1));
                        rt.sleep(TICK * (20 + rt.below(60) as u32)).await;
                        rt.net().reconnect(&format!("n{}", who + 1));
                    }
                    _ => {
                        let other = (who + 1 + rt.below(2) as usize) % 3;
                        rt.net().block(&format!("n{}", who + 1), &format!("n{}", other + 1));
                        rt.sleep(TICK * (20 + rt.below(60) as u32)).await;
                        rt.net().heal();
                    }
                }
            }
            rt.net().heal();
            for w in writers {
                let _ = w.await;
            }
            done.store(true, std::sync::atomic::Ordering::Relaxed);
            let _ = reader.await;

            let acked = acked.lock().unwrap().clone();
            let names: Vec<String> = acked.iter().map(|(n, _)| n.clone()).collect();
            let log = audit_with(&rt, &alice, &names).await;
            let changes: Vec<&AuditRecord> = log.iter().filter(|r| r.kind == "change").collect();
            for (name, by) in &acked {
                let found: Vec<&&AuditRecord> =
                    changes.iter().filter(|r| r.action == "create_tenant" && r.resource == *name).collect();
                assert_eq!(found.len(), 1, "{name}, acknowledged, once in the audit log: {found:?}");
                assert_eq!(found[0].principal, *by, "{name} made by {by}");
            }
            for name in asked.lock().unwrap().iter() {
                let n = changes.iter().filter(|r| r.action == "create_tenant" && r.resource == *name).count();
                assert!(n <= 1, "{name} in the audit log {n} times");
            }
            let indexes: Vec<u64> = changes.iter().filter_map(|r| r.meta_index).collect();
            assert!(indexes.windows(2).all(|w| w[0] < w[1]), "changes in metadata order: {indexes:?}");
            for w in log.windows(2) {
                assert_eq!(w[1].prev_hash, w[0].hash, "the chain holds at {}", w[1].offset);
            }
            let kept: BTreeMap<u64, Bytes> = log.iter().map(|r| (r.offset, r.hash.clone())).collect();
            for (offset, hash) in seen.lock().unwrap().iter() {
                assert_eq!(
                    kept.get(offset),
                    Some(hash),
                    "a record read at {offset} under faults is in the log as read"
                );
            }
            stop(running.into_iter().flatten().collect()).await;
        });
    });
}
