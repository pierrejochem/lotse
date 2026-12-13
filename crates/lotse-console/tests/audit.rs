//! The audit log through the console, against a real node that requires
//! authentication (ADR 0149). The console acts as whoever signed in: a
//! change made through it is recorded with that user as principal, and
//! only who may read the audit log sees it.

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

use axum::body::Body;
use axum::http::{Request, StatusCode, header};
use bytes::Bytes;
use http_body_util::BodyExt;
use lotse_auth::scram::{ScramCredential, ScramHash};
use lotse_client::{Client, ClientConfig, Credentials};
use lotse_console::auth::AuthConfig;
use lotse_console::cluster::Cluster;
use lotse_console::cluster::native::NativeCluster;
use lotse_console::metrics::MetricsStore;
use lotse_console::{AppState, router};
use lotse_log::LogConfig;
use lotse_proto::cluster_version::of;
use lotse_record::Batch;
use lotse_rt_tokio::TokioRuntime;
use lotse_rt_tokio::dev_certs::DevCa;
use lotse_server::version::Versions;
use lotse_server::{AuthConfig as NodeAuth, Node, NodeConfig, StateMachine};
use serde_json::{Value, json};
use tower::ServiceExt;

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

/// A port nothing listens on, below the ephemeral range.
fn free_port() -> u16 {
    use std::sync::atomic::{AtomicU16, Ordering};
    static NEXT: AtomicU16 = AtomicU16::new(0);
    let start = (std::process::id() % 1_200) as u16 * 10 + 5;
    loop {
        let port = 20_000 + (start + NEXT.fetch_add(1, Ordering::Relaxed)) % 12_000;
        if std::net::TcpListener::bind(("127.0.0.1", port)).is_ok() {
            return port;
        }
    }
}

/// One node with SCRAM users admin, alice and bob, and a console router for
/// each of them.
struct Setup {
    _node: Node<TokioRuntime>,
    root: std::path::PathBuf,
    ca: DevCa,
    bootstrap: Vec<String>,
    native: Arc<NativeCluster>,
}

impl Setup {
    async fn start(name: &str, versions: Versions) -> Setup {
        let root = std::env::temp_dir().join(format!("lotse-console-audit-{name}-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&root);
        let ca = DevCa::new();
        let peer = format!("127.0.0.1:{}", free_port());
        let client_addr = format!("127.0.0.1:{}", free_port());
        let users: BTreeMap<String, ScramCredential> = ["admin", "alice", "bob"]
            .into_iter()
            .map(|u| {
                (
                    u.to_string(),
                    ScramCredential::new(
                        ScramHash::Sha512,
                        &format!("{u}-pw"),
                        format!("salt-for-{u}").as_bytes(),
                        4096,
                    ),
                )
            })
            .collect();
        let auth = NodeAuth {
            required: true,
            mtls: true,
            scram: true,
            tokens: true,
            max_session: Duration::from_secs(60),
            users,
            admins: vec!["admin".into()],
            tenants: Vec::new(),
            resource_tenants: Default::default(),
            oidc: None,
            client_cas: Default::default(),
            renewal: Default::default(),
        };
        let cfg = NodeConfig {
            id: 1,
            listen: peer.clone(),
            peers: [(1, peer)].into(),
            groups: vec![1, 2, 3],
            tick: Duration::from_millis(10),
            election_timeout: lotse_server::DEFAULT_ELECTION_TIMEOUT,
            heartbeat_interval: lotse_server::DEFAULT_HEARTBEAT_INTERVAL,
            pre_vote: true,
            log: LogConfig::default(),
            client_listen: Some(client_addr.clone()),
            client_addrs: [(1, client_addr.clone())].into(),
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
            disk_free_limit: lotse_server::FreeLimit::OFF,
            disk_check_interval: lotse_server::DEFAULT_DISK_CHECK_INTERVAL,
            quota_check_interval: lotse_server::DEFAULT_QUOTA_CHECK_INTERVAL,
            connections_per_ip_per_s: lotse_server::DEFAULT_CONNECTIONS_PER_IP_PER_S,
            max_batch_bytes: lotse_server::DEFAULT_MAX_BATCH_BYTES,
            kafka: None,
            audit: lotse_server::AuditConfig { group: Some(3), ..lotse_server::AuditConfig::default() },
            versions,
            retention: lotse_server::RetentionConfig::keep(),
            join: false,
            auth,
        };
        let rt = TokioRuntime::new(root.join("node-1")).with_tls(ca.node_tls(1, &["127.0.0.1"]).unwrap());
        std::fs::create_dir_all(rt.root()).unwrap();
        let node = Node::start(rt, cfg, |_| Nothing).await.unwrap();
        let bootstrap = vec![client_addr];
        let rt = TokioRuntime::new(&root).with_tls(ca.client_tls(None).unwrap());
        let native = Arc::new(NativeCluster::with_runtime("local", bootstrap.clone(), rt));
        Setup { _node: node, root, ca, bootstrap, native }
    }

    /// The console for `user`, signed in with their password.
    fn console(&self, user: &str) -> axum::Router {
        let auth = AuthConfig::Dev { user: user.into(), password: Some(format!("{user}-pw")) };
        let store = Arc::new(MetricsStore::new(Duration::from_secs(3600), Duration::from_secs(10)));
        let clusters: Vec<Arc<dyn Cluster>> = vec![self.native.clone()];
        router(AppState::new(clusters, auth, store, Duration::from_secs(1)))
    }

    /// A client of the node with `credentials`.
    fn client(&self, credentials: Credentials) -> Client<TokioRuntime> {
        Client::new(
            TokioRuntime::new(&self.root).with_tls(self.ca.client_tls(None).unwrap()),
            ClientConfig {
                retry_for: Duration::from_secs(5),
                credentials: Some(credentials),
                ..ClientConfig::new(self.bootstrap.clone())
            },
        )
    }

    /// Waits until the cluster has taken cluster version 0.4 or newer, from
    /// which changes are audited.
    async fn audited(&self) {
        let admin = self.client(Credentials::Scram { user: "admin".into(), password: "admin-pw".into() });
        for _ in 0..300 {
            if admin.describe_upgrade().await.ok().and_then(|d| d.cluster_version).is_some_and(|v| v >= of(0, 4)) {
                return;
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        panic!("the cluster never took cluster version 0.4");
    }
}

async fn call(app: &axum::Router, method: &str, uri: &str, body: Option<Value>) -> (StatusCode, Value) {
    let mut req = Request::builder().method(method).uri(uri);
    let body = match body {
        Some(v) => {
            req = req.header(header::CONTENT_TYPE, "application/json");
            Body::from(v.to_string())
        }
        None => Body::empty(),
    };
    let res = app.clone().oneshot(req.body(body).unwrap()).await.unwrap();
    let status = res.status();
    let bytes = res.into_body().collect().await.unwrap().to_bytes();
    (status, serde_json::from_slice(&bytes).unwrap_or(Value::Null))
}

const AUDIT: &str = "/api/v1/clusters/local/audit";

/// The changes in an audit answer, as `(action, resource, principal)`.
fn changes(v: &Value) -> Vec<(String, String, String)> {
    v["events"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|e| e["kind"] == "change")
        .map(|e| {
            let s = |k: &str| e[k].as_str().unwrap_or_default().to_string();
            (s("action"), s("resource"), s("principal"))
        })
        .collect()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_change_made_in_the_console_is_audited_as_the_user() {
    let s = Setup::start("change", Versions::default()).await;
    s.audited().await;
    let admin = s.console("admin");
    let queue = json!({"name": "audited", "priority_levels": 1, "single_active": false, "create_dlq": false});
    let (st, done) = call(&admin, "POST", "/api/v1/clusters/local/queues", Some(queue)).await;
    assert_eq!(st, StatusCode::CREATED, "{done}");

    let want = ("create_queue".to_string(), "audited".to_string(), "user:admin".to_string());
    let mut seen = Value::Null;
    for _ in 0..100 {
        let (st, v) = call(&admin, "GET", AUDIT, None).await;
        assert_eq!(st, StatusCode::OK, "{v}");
        if changes(&v).contains(&want) {
            seen = v;
            break;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    assert!(changes(&seen).contains(&want), "the queue's creation, by admin, in the audit log: {seen}");
    let event = seen["events"].as_array().unwrap().iter().find(|e| e["resource"] == "audited").unwrap();
    assert_eq!(event["mechanism"], "scram", "{event}");
    assert!(event["after"].as_str().is_some_and(|a| a.starts_with('{')), "after as JSON: {event}");
    assert!(seen["next"].as_u64().unwrap() > event["offset"].as_u64().unwrap(), "{seen}");

    // The filters reach the cluster: only admin's changes, from where the log goes on.
    let (st, v) = call(&admin, "GET", &format!("{AUDIT}?kind=change&principal=user:admin"), None).await;
    assert_eq!(st, StatusCode::OK, "{v}");
    let kinds: Vec<&str> = v["events"].as_array().unwrap().iter().map(|e| e["kind"].as_str().unwrap()).collect();
    assert!(!kinds.is_empty() && kinds.iter().all(|k| *k == "change"), "{v}");
    let next = seen["next"].as_u64().unwrap();
    let (st, v) = call(&admin, "GET", &format!("{AUDIT}?from={next}&kind=change"), None).await;
    assert_eq!(st, StatusCode::OK, "{v}");
    assert!(changes(&v).iter().all(|c| c.1 != "audited"), "nothing before next: {v}");

    // Who may read it is told; who may not is refused.
    let (_, list) = call(&admin, "GET", "/api/v1/clusters", None).await;
    assert_eq!(list[0]["audit"], true, "{list}");
    let alice = s.console("alice");
    let (_, list) = call(&alice, "GET", "/api/v1/clusters", None).await;
    assert_eq!(list[0]["audit"], false, "{list}");
    let (st, v) = call(&alice, "GET", AUDIT, None).await;
    assert_eq!(st, StatusCode::FORBIDDEN, "alice holds no role: {v}");
}
