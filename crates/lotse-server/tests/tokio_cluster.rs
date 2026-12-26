//! Three real nodes on localhost: Tokio, TLS 1.3 with certificates from a
//! throwaway CA, and the local disk, with a client speaking the native
//! protocol.

// rustls deprecated `ring` for lacking post-quantum key exchange; keeping it is deliberate for now.
#![allow(deprecated)]

use std::collections::BTreeMap;
use std::path::PathBuf;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use bytes::Bytes;
use lotse_client::{Client, ClientConfig};
use lotse_log::LogConfig;
use lotse_raft::{NodeId, Role};
use lotse_record::{Batch, BatchBuilder, BatchOptions};
use lotse_rt_tokio::TokioRuntime;
use lotse_rt_tokio::dev_certs::DevCa;
use lotse_server::wire::GroupId;
use lotse_server::{Node, NodeConfig, NodeHandle, StateMachine, StreamConfig};

#[derive(Debug, Clone, Default)]
struct Recorder(Arc<Mutex<Vec<Bytes>>>);

impl StateMachine for Recorder {
    fn apply(&mut self, batch: &Batch) {
        self.0.lock().unwrap().push(batch.records().unwrap()[0].value.clone().unwrap_or_default());
    }
    fn snapshot(&self) -> Bytes {
        Bytes::new()
    }
    fn restore(&mut self, _: &[u8]) -> Result<(), String> {
        Ok(())
    }
}

fn batch(value: &str) -> Bytes {
    let mut b = BatchBuilder::new(BatchOptions::default());
    b.push(0, None, Some(value.as_bytes()), &[]);
    b.finish().unwrap()
}

/// A port nothing listens on, below the ephemeral range (32768 and up on
/// Linux, 49152 and up elsewhere): a port the system hands out could be
/// taken by an outgoing connection between this check and the node binding
/// it.
fn free_port() -> u16 {
    use std::sync::atomic::{AtomicU16, Ordering};
    static NEXT: AtomicU16 = AtomicU16::new(0);
    let start = (std::process::id() % 1_200) as u16 * 10;
    loop {
        let port = 20_000 + (start + NEXT.fetch_add(1, Ordering::Relaxed)) % 12_000;
        if std::net::TcpListener::bind(("127.0.0.1", port)).is_ok() {
            return port;
        }
    }
}

/// A started node, its handle and what each of its groups applied.
type Running = (Node<TokioRuntime>, NodeHandle, BTreeMap<GroupId, Recorder>);

struct Cluster {
    root: PathBuf,
    ca: DevCa,
    cfgs: BTreeMap<NodeId, NodeConfig>,
    nodes: BTreeMap<NodeId, Running>,
}

impl Cluster {
    async fn start(&mut self, id: NodeId) {
        let tls = self.ca.node_tls(id, &["127.0.0.1"]).unwrap();
        let rt = TokioRuntime::new(self.root.join(format!("node-{id}"))).with_tls(tls);
        std::fs::create_dir_all(rt.root()).unwrap();
        let recorders: BTreeMap<GroupId, Recorder> = [1, 2, 3].iter().map(|g| (*g, Recorder::default())).collect();
        let made = recorders.clone();
        let node = Node::start(rt, self.cfgs[&id].clone(), move |g| made[&g].clone()).await.unwrap();
        let handle = node.handle();
        self.nodes.insert(id, (node, handle, recorders));
    }

    async fn leader(&self, g: GroupId) -> (NodeId, NodeHandle) {
        for _ in 0..200 {
            for (id, (_, h, _)) in &self.nodes {
                if h.status(g).is_some_and(|s| s.role == Role::Leader) {
                    return (*id, h.clone());
                }
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        panic!("no leader for group {g}");
    }

    async fn everywhere(&self, g: GroupId, value: &str) {
        for _ in 0..300 {
            if self.nodes.values().all(|(_, _, r)| r[&g].0.lock().unwrap().iter().any(|v| v == value.as_bytes())) {
                return;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        panic!("{value} did not reach every node in group {g}");
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn three_nodes_replicate_over_tcp_and_survive_a_restart() {
    let root = std::env::temp_dir().join(format!("lotse-tokio-cluster-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&root);
    let peers: BTreeMap<NodeId, String> = (1..=3).map(|id| (id, format!("127.0.0.1:{}", free_port()))).collect();
    let clients: BTreeMap<NodeId, String> = (1..=3).map(|id| (id, format!("127.0.0.1:{}", free_port()))).collect();
    // Partition 0 is group 1, partition 1 is group 2.
    let streams = vec![StreamConfig { name: "orders".into(), resource_id: 7, partitions: vec![1, 2] }];
    let cfgs = peers
        .keys()
        .map(|&id| {
            (
                id,
                NodeConfig {
                    id,
                    listen: peers[&id].clone(),
                    peers: peers.clone(),
                    // Group 3 coordinates producers.
                    groups: vec![1, 2, 3],
                    tick: Duration::from_millis(10),
                    election_timeout: lotse_server::DEFAULT_ELECTION_TIMEOUT,
                    heartbeat_interval: lotse_server::DEFAULT_HEARTBEAT_INTERVAL,
                    pre_vote: true,
                    log: LogConfig::default(),
                    client_listen: Some(clients[&id].clone()),
                    client_addrs: clients.clone(),
                    zones: Default::default(),
                    streams: streams.clone(),
                    queues: Vec::new(),
                    exchanges: Vec::new(),
                    group_session_timeout: lotse_server::DEFAULT_GROUP_SESSION_TIMEOUT,
                    group_heartbeat_interval: lotse_server::DEFAULT_GROUP_HEARTBEAT_INTERVAL,
                    metadata: None,
                    coordinator: Some(3),
                    max_producers: lotse_server::DEFAULT_MAX_PRODUCERS,
                    producer_expiration: lotse_server::DEFAULT_PRODUCER_EXPIRATION,
                    leader_settle: lotse_server::DEFAULT_LEADER_SETTLE,
                    follower_max_lag: lotse_server::DEFAULT_FOLLOWER_MAX_LAG,
                    // Real disks: what the machine has free must not decide (ADR 0122).
                    disk_free_limit: lotse_server::FreeLimit::OFF,
                    disk_check_interval: lotse_server::DEFAULT_DISK_CHECK_INTERVAL,
                    quota_check_interval: lotse_server::DEFAULT_QUOTA_CHECK_INTERVAL,
                    connections_per_ip_per_s: lotse_server::DEFAULT_CONNECTIONS_PER_IP_PER_S,
                    max_batch_bytes: lotse_server::DEFAULT_MAX_BATCH_BYTES,
                    kafka: None,
                    audit: lotse_server::AuditConfig::default(),
                    versions: Default::default(),
                    retention: lotse_server::RetentionConfig::keep(),
                    join: false,
                    auth: lotse_server::AuthConfig::none(),
                },
            )
        })
        .collect();
    let mut c = Cluster { root: root.clone(), ca: DevCa::new(), cfgs, nodes: BTreeMap::new() };
    for id in 1..=3 {
        c.start(id).await;
    }
    for g in [1, 2] {
        let (_, leader) = c.leader(g).await;
        leader.propose(g, batch(&format!("first-{g}"))).await.unwrap();
        c.everywhere(g, &format!("first-{g}")).await;
    }
    let client = Client::new(
        TokioRuntime::new(std::env::temp_dir()).with_tls(c.ca.client_tls(None).unwrap()),
        ClientConfig::new(clients.values().cloned().collect()),
    );
    let mut acked = Vec::new();
    for p in 0..2 {
        let at = client.produce("orders", p, batch(&format!("client-{p}"))).await.unwrap();
        acked.push((p, at, format!("client-{p}")));
    }

    // Stop group 1's leader; the others elect a new one and keep writing.
    let (old, _) = c.leader(1).await;
    let (node, handle, _) = c.nodes.remove(&old).unwrap();
    handle.stop();
    node.join().await.unwrap();
    let (new, leader) = c.leader(1).await;
    assert_ne!(new, old);
    leader.propose(1, batch("while-down")).await.unwrap();
    // The client finds the new leader by itself.
    let at = client.produce("orders", 0, batch("client-while-down")).await.unwrap();
    acked.push((0, at, "client-while-down".into()));

    // The old leader comes back from its disk and catches up.
    c.start(old).await;
    c.everywhere(1, "while-down").await;
    assert!(
        c.nodes[&old].2[&1].0.lock().unwrap().iter().any(|v| v == &b"first-1"[..]),
        "the restarted node re-applied its log from disk"
    );
    for (p, at, value) in acked {
        let f = client.fetch("orders", p, at, Duration::from_secs(1)).await.unwrap();
        let (b, _) = Batch::parse(&f.records).unwrap();
        assert_eq!(b.base_offset(), at);
        assert_eq!(b.records().unwrap()[0].value.as_deref(), Some(value.as_bytes()), "read back over TCP");
    }
    drop(client);

    for (_, (node, handle, _)) in std::mem::take(&mut c.nodes) {
        handle.stop();
        node.join().await.unwrap();
    }
    let _ = std::fs::remove_dir_all(&root);
}

/// Opens TLS to `port` on localhost sending `server_name` as SNI, trusting `ca`.
async fn tls_to(ca: &DevCa, port: u16, server_name: &str) -> tokio_rustls::client::TlsStream<tokio::net::TcpStream> {
    use rustls::pki_types::pem::PemObject;
    let mut roots = rustls::RootCertStore::empty();
    for cert in rustls::pki_types::CertificateDer::pem_slice_iter(ca.ca_pem().as_bytes()) {
        roots.add(cert.unwrap()).unwrap();
    }
    let cfg = rustls::ClientConfig::builder_with_provider(Arc::new(rustls::crypto::ring::default_provider()))
        .with_protocol_versions(&[&rustls::version::TLS13])
        .unwrap()
        .with_root_certificates(roots)
        .with_no_client_auth();
    let tcp = tokio::net::TcpStream::connect(("127.0.0.1", port)).await.unwrap();
    let name = rustls::pki_types::ServerName::try_from(server_name.to_owned()).unwrap();
    tokio_rustls::TlsConnector::from(Arc::new(cfg)).connect(name, tcp).await.expect("the TLS handshake passes")
}

/// Sends an `ApiVersions` v3 request as a Kafka client writes it; the answer's error code, or `None` if the
/// connection closed instead.
async fn kafka_api_versions<S: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin>(s: &mut S) -> Option<i16> {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    // Header v2: key 18, version 3, correlation id 5, client id "t", no tags; body: two compact strings, no tags.
    let mut frame = vec![0, 18, 0, 3, 0, 0, 0, 5, 0, 1, b't', 0];
    frame.extend([5, b't', b'e', b's', b't', 4, b'1', b'.', b'0', 0]);
    let mut out = (frame.len() as u32).to_be_bytes().to_vec();
    out.extend(frame);
    // A write into a connection the other end closed may still succeed: the read below tells.
    let _ = s.write_all(&out).await;
    let _ = s.flush().await;
    let mut len = [0u8; 4];
    tokio::time::timeout(Duration::from_secs(10), s.read_exact(&mut len))
        .await
        .expect("no answer and no close")
        .ok()?;
    let mut body = vec![0u8; u32::from_be_bytes(len) as usize];
    s.read_exact(&mut body).await.ok()?;
    assert_eq!(&body[..4], &[0, 0, 0, 5], "the answer names the request");
    Some(i16::from_be_bytes([body[4], body[5]]))
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn kafka_listeners_are_chosen_by_server_name() {
    let root = std::env::temp_dir().join(format!("lotse-tokio-kafka-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&root);
    let (peer, client, kafka) = (free_port(), free_port(), free_port());
    let listener = |tenant: &str, names: &[&str]| lotse_server::KafkaListener {
        tenant: tenant.into(),
        port: None,
        server_names: names.iter().map(|n| n.to_string()).collect(),
        advertise: "{host}:{port}".into(),
        auto_create_topics: true,
    };
    let cfg = NodeConfig {
        id: 1,
        listen: format!("127.0.0.1:{peer}"),
        peers: [(1, format!("127.0.0.1:{peer}"))].into(),
        groups: vec![1],
        tick: Duration::from_millis(10),
        election_timeout: lotse_server::DEFAULT_ELECTION_TIMEOUT,
        heartbeat_interval: lotse_server::DEFAULT_HEARTBEAT_INTERVAL,
        pre_vote: true,
        log: LogConfig::default(),
        client_listen: Some(format!("127.0.0.1:{client}")),
        client_addrs: [(1, format!("127.0.0.1:{client}"))].into(),
        zones: Default::default(),
        streams: Vec::new(),
        queues: Vec::new(),
        exchanges: Vec::new(),
        group_session_timeout: lotse_server::DEFAULT_GROUP_SESSION_TIMEOUT,
        group_heartbeat_interval: lotse_server::DEFAULT_GROUP_HEARTBEAT_INTERVAL,
        metadata: None,
        coordinator: None,
        max_producers: lotse_server::DEFAULT_MAX_PRODUCERS,
        producer_expiration: lotse_server::DEFAULT_PRODUCER_EXPIRATION,
        leader_settle: lotse_server::DEFAULT_LEADER_SETTLE,
        follower_max_lag: lotse_server::DEFAULT_FOLLOWER_MAX_LAG,
        disk_free_limit: lotse_server::FreeLimit::OFF,
        disk_check_interval: lotse_server::DEFAULT_DISK_CHECK_INTERVAL,
        quota_check_interval: lotse_server::DEFAULT_QUOTA_CHECK_INTERVAL,
        connections_per_ip_per_s: lotse_server::DEFAULT_CONNECTIONS_PER_IP_PER_S,
        max_batch_bytes: lotse_server::DEFAULT_MAX_BATCH_BYTES,
        kafka: Some(lotse_server::KafkaConfig {
            port: Some(kafka),
            listeners: vec![
                listener("payments", &["payments-*.kafka.example.com"]),
                listener("billing", &["billing.kafka.example.com"]),
            ],
            share_defaults: Default::default(),
        }),
        audit: lotse_server::AuditConfig::default(),
        versions: Default::default(),
        retention: lotse_server::RetentionConfig::keep(),
        join: false,
        auth: lotse_server::AuthConfig::none(),
    };
    let ca = DevCa::new();
    // The certificate names every server name dialled, so only the node can refuse one.
    let tls = ca.node_tls(1, &["127.0.0.1", "payments-1.kafka.example.com", "other.example.com"]).unwrap();
    let rt = TokioRuntime::new(root.join("node-1")).with_tls(tls);
    std::fs::create_dir_all(rt.root()).unwrap();
    let node = Node::start(rt, cfg, |_| Recorder::default()).await.unwrap();

    let mut payments = tls_to(&ca, kafka, "payments-1.kafka.example.com").await;
    assert_eq!(kafka_api_versions(&mut payments).await, Some(0), "a listener's server name is served");
    let mut other = tls_to(&ca, kafka, "other.example.com").await;
    assert_eq!(kafka_api_versions(&mut other).await, None, "a server name no listener has is closed");

    node.handle().stop();
    node.join().await.unwrap();
    let _ = std::fs::remove_dir_all(&root);
}
