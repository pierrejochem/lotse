//! Throttling on simulated nodes under faults (ADR 0148): a tenant over its
//! byte rate is slowed, never refused, and gets no more than its rate and a
//! window's allowance per leadership; another tenant on the same nodes is
//! never slowed; a throttled tenant's queue still drains, once each.

use std::collections::BTreeMap;
use std::time::Duration;

use bytes::Bytes;
use lotse_client::{Client, ClientConfig, ClientError};
use lotse_log::LogConfig;
use lotse_raft::NodeId;
use lotse_record::{Batch, BatchBuilder, BatchOptions};
use lotse_rt::Clock;
use lotse_server::{Node, NodeConfig, NodeHandle, RetentionConfig, StateMachine};
use lotse_sim::{Sim, SimRuntime};

const TICK: Duration = Duration::from_millis(10);
const METADATA: u64 = 1;
const COORDINATOR: u64 = 2;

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

struct World {
    hosts: BTreeMap<NodeId, SimRuntime>,
    cfgs: BTreeMap<NodeId, NodeConfig>,
    running: BTreeMap<NodeId, Option<(Node<SimRuntime>, NodeHandle)>>,
}

impl World {
    /// Three nodes, every one a voter of the metadata and coordinator
    /// groups.
    async fn new(rt: &SimRuntime) -> World {
        let ids: Vec<NodeId> = vec![1, 2, 3];
        let peers: BTreeMap<NodeId, String> = ids.iter().map(|id| (*id, format!("n{id}:7000"))).collect();
        let client_addrs: BTreeMap<NodeId, String> = ids.iter().map(|id| (*id, format!("n{id}:9000"))).collect();
        let cfgs = ids
            .iter()
            .map(|&id| {
                (
                    id,
                    NodeConfig {
                        id,
                        listen: peers[&id].clone(),
                        peers: peers.clone(),
                        groups: vec![METADATA, COORDINATOR],
                        tick: TICK,
                        election_timeout: TICK * 10,
                        heartbeat_interval: TICK * 2,
                        pre_vote: true,
                        log: LogConfig { segment_bytes: 2_048, index_interval_bytes: 256 },
                        client_listen: Some(client_addrs[&id].clone()),
                        client_addrs: client_addrs.clone(),
                        zones: Default::default(),
                        streams: Vec::new(),
                        queues: Vec::new(),
                        exchanges: Vec::new(),
                        group_session_timeout: Duration::from_secs(5),
                        group_heartbeat_interval: TICK * 5,
                        metadata: Some(METADATA),
                        coordinator: Some(COORDINATOR),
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
                        retention: RetentionConfig::keep(),
                        join: false,
                        auth: lotse_server::AuthConfig::none(),
                    },
                )
            })
            .collect();
        let mut w = World {
            hosts: ids.iter().map(|&id| (id, rt.node(&format!("n{id}")))).collect(),
            cfgs,
            running: BTreeMap::new(),
        };
        for id in ids {
            w.start(id).await;
        }
        w
    }

    async fn start(&mut self, id: NodeId) {
        let node = Node::start(self.hosts[&id].clone(), self.cfgs[&id].clone(), |_| Nothing)
            .await
            .unwrap_or_else(|e| panic!("node {id} cannot start: {e}"));
        let handle = node.handle();
        self.running.insert(id, Some((node, handle)));
    }

    async fn crash(&mut self, id: NodeId) {
        let Some(Some((node, handle))) = self.running.insert(id, None) else { return };
        handle.stop();
        let _ = node.join().await;
        self.hosts[&id].crash();
    }

    async fn stop(mut self) {
        for (node, handle) in std::mem::take(&mut self.running).into_values().flatten() {
            handle.stop();
            let _ = node.join().await;
        }
    }
}

fn client(rt: &SimRuntime, name: &str) -> Client<SimRuntime> {
    Client::new(
        rt.node(name),
        ClientConfig {
            retry_for: Duration::from_secs(20),
            ..ClientConfig::new((1..=3).map(|i| format!("n{i}:9000")).collect())
        },
    )
}

fn batch(value: &str) -> Bytes {
    let mut b = BatchBuilder::new(BatchOptions::default());
    b.push(0, None, Some(value.as_bytes()), &[]);
    b.finish().unwrap()
}

/// Waits until the cluster takes cluster version 0.3, which limits need.
async fn limits_allowed(rt: &SimRuntime, admin: &Client<SimRuntime>) {
    let deadline = rt.now() + Duration::from_secs(60);
    loop {
        let v = admin.describe_upgrade().await.ok().and_then(|d| d.cluster_version);
        if v.is_some_and(|v| v >= lotse_server::version::THROTTLING_SINCE) {
            return;
        }
        assert!(rt.now() < deadline, "the cluster never took cluster version 0.3: {v:?}");
        rt.sleep(TICK * 20).await;
    }
}

/// The window a node measures over, and the longest it asks a client to
/// wait (ADR 0148): the oracle's allowance, written here rather than taken
/// from the code it checks.
const WINDOW: Duration = Duration::from_secs(11);

#[test]
fn throttled_tenants_drain_and_others_are_untouched() {
    lotse_sim::check_seeds(10, |seed| Sim::new(seed).run(under_faults));
}

async fn under_faults(rt: SimRuntime) {
    use lotse_rt::Rng;
    let mut w = World::new(&rt).await;
    let admin = client(&rt, "admin");
    limits_allowed(&rt, &admin).await;
    admin.create_tenant("b").await.expect("tenant b");
    admin.create_stream("a.s", 1, 3).await.expect("a.s");
    admin.create_queue("a.q", 3, None).await.expect("a.q");
    let in_b = Client::new(
        rt.node("b-admin"),
        ClientConfig {
            tenant: "b".into(),
            retry_for: Duration::from_secs(20),
            ..ClientConfig::new((1..=3).map(|i| format!("n{i}:9000")).collect())
        },
    );
    in_b.create_stream("b.s", 1, 3).await.expect("b.s");
    // Messages for the queue, written before the rate.
    let queued = 20 + rt.below(20);
    for i in 0..queued {
        admin.produce("a.q", 0, batch(&format!("m{i}-{}", "q".repeat(500)))).await.expect("queued");
    }
    let rate = 4_096 + rt.below(4_096);
    admin.alter_rate("default", None, Some(rate), Some(rate)).await.expect("a rate");
    rt.sleep(TICK * 50).await;

    // 1. Under faults: tenant default writes as fast as it is let; tenant b
    // writes beside it.
    let started = rt.now();
    let faults_end = started + Duration::from_secs(20);
    let (mut taken, mut crashes, mut b_written) = (0u64, 0u64, 0u64);
    let mut next_fault = rt.now() + Duration::from_millis(500 + rt.below(3_000));
    let mut down: Option<(NodeId, lotse_rt::Instant)> = None;
    let mut i = 0u64;
    while rt.now() < faults_end {
        if down.is_none() && rt.now() >= next_fault {
            let id = 1 + rt.below(3);
            w.crash(id).await;
            crashes += 1;
            down = Some((id, rt.now() + Duration::from_millis(200 + rt.below(3_000))));
        }
        if let Some((id, until)) = down
            && rt.now() >= until
        {
            w.start(id).await;
            down = None;
            next_fault = rt.now() + Duration::from_millis(1_000 + rt.below(4_000));
        }
        let b = batch(&format!("a-{i}-{}", "y".repeat(1_000)));
        let bytes = b.len() as u64;
        i += 1;
        match admin.produce("a.s", 0, b).await {
            Ok(_) => taken += bytes,
            // Slowed, never refused for its rate.
            Err(ClientError::Unknown(_)) => {}
            Err(e) => panic!("tenant default under faults: {e}"),
        }
        if in_b.produce("b.s", 0, batch(&format!("b-{i}"))).await.is_ok() {
            b_written += 1;
        }
    }
    if let Some((id, _)) = down {
        w.start(id).await;
    }
    let elapsed = rt.now().saturating_duration_since(started).as_secs_f64();
    // (a) No more than the rate, and a window's allowance and a batch for
    // every leadership the stream may have had: a new leader meters
    // afresh.
    let allowance = (crashes + 1) * (rate * WINDOW.as_secs() + 2 * 1_100);
    let bound = (rate as f64 * elapsed) as u64 + allowance;
    assert!(taken <= bound, "tenant default took {taken} bytes in {elapsed:.1} s at {rate} B/s; bound {bound}");
    assert!(admin.throttled_ms_total() > 0, "the rate never slowed the producer: the run checked nothing");
    // (b) The other tenant was never slowed.
    assert!(b_written > 0, "tenant b wrote nothing: the run checked little");
    assert_eq!(in_b.throttled_ms_total(), 0, "tenant b has no rate and was slowed");

    // (c) Whole again: the throttled tenant's queue drains, every message
    // once, though deliveries are slowed to the out-rate.
    let drainer = client(&rt, "drainer");
    let mut consumer = drainer.subscribe("a.q", 10).await.expect("the healed cluster takes a subscription");
    let mut seen = std::collections::BTreeSet::new();
    let deadline = rt.now() + Duration::from_secs(120);
    while (seen.len() as u64) < queued {
        assert!(rt.now() < deadline, "the queue did not drain: {} of {queued}", seen.len());
        let Some(m) = consumer.next(TICK * 50).await.expect("the healed cluster delivers") else { continue };
        assert!(seen.insert(m.offset()), "message {} came twice", m.offset());
        consumer.ack(&m).await.expect("acks pass a pause");
    }
    w.stop().await;
}
