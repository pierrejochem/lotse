//! The audit log (ADR 0149): a replicated group the metadata leader copies
//! every change into and every node writes its sign-ins and denials to.

use std::collections::BTreeMap;
use std::time::Duration;

use bytes::Bytes;
use lotse_log::LogConfig;
use lotse_raft::{NodeId, Role};
use lotse_record::Batch;
use lotse_rt::{Clock, PeerIdentity};
use lotse_server::{Node, NodeConfig, StateMachine};
use lotse_sim::{Sim, SimRuntime, check_few_seeds};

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
        audit: lotse_server::AuditConfig { group: Some(AUDIT), ..lotse_server::AuditConfig::default() },
        versions: Default::default(),
        retention: lotse_server::RetentionConfig::keep(),
        join: false,
        auth: lotse_server::AuthConfig::none(),
    }
}

async fn cluster(rt: &SimRuntime) -> Vec<Node<SimRuntime>> {
    rt.net().verify_peers(true);
    let mut nodes = Vec::new();
    for id in 1..=3 {
        let host = rt.node(&format!("n{id}")).with_identity(Some(PeerIdentity::Node(id)));
        nodes.push(Node::start(host, config(id), |_| Nothing).await.unwrap());
    }
    nodes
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
