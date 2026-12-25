use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

/// No follower lags in these tests (ADR 0116).
static NOT_LAGGING: BTreeSet<GroupId> = BTreeSet::new();
/// Nor is any voter current, so no leader names one.
static NO_CURRENT: BTreeMap<GroupId, BTreeSet<NodeId>> = BTreeMap::new();

use bytes::Bytes;
use lotse_log::LogConfig;
use lotse_proto::{
    ApiKey, ErrorCode, ProducePartition, ProduceRequest, ProduceResource, Request, RequestHeader, Response,
};
use lotse_raft::{Config, Message, NodeId, Role};
use lotse_record::{Batch, BatchBuilder, BatchOptions};
use lotse_rt::Clock;
use lotse_sim::{Sim, SimRuntime};

use super::*;

/// Everyone may do everything: these tests are about other things.
static OPEN: std::sync::LazyLock<crate::access::Access> = std::sync::LazyLock::new(|| {
    crate::access::Access::build(&crate::AuthConfig::none(), &[], &crate::metadata::MetadataState::default())
});

/// Everyone may do everything, and stream 7 `orders` of the default tenant is known: a Kafka request may name it.
static KNOWN: std::sync::LazyLock<crate::access::Access> = std::sync::LazyLock::new(|| {
    let configured = [(7, "orders".to_string())];
    crate::access::Access::build(&crate::AuthConfig::none(), &configured, &crate::metadata::MetadataState::default())
});

static NOTHING_DELETED: crate::metadata::Deleted = crate::metadata::Deleted::NONE;
static NO_ZONES: BTreeMap<NodeId, String> = BTreeMap::new();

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

const G: GroupId = 1;
type Groups = BTreeMap<GroupId, Replica<SimRuntime, Nothing>>;

/// Five replicas of group `G` with messages routed by hand.
struct Five {
    nodes: BTreeMap<NodeId, Groups>,
    queue: Vec<(NodeId, NodeId, Message)>,
    /// The group the methods below drive: `G` unless a test hosts more.
    group: GroupId,
}

impl Five {
    async fn new(rt: &SimRuntime) -> Five {
        Five::with(rt, crate::ReplicaOptions::default()).await
    }

    async fn with(rt: &SimRuntime, options: crate::ReplicaOptions) -> Five {
        let mut nodes = BTreeMap::new();
        for id in 1..=5 {
            let cfg = Config { pre_vote: false, ..Config::new(id, vec![1, 2, 3, 4, 5]) };
            let disk = rt.node(&format!("n{id}"));
            let r = Replica::open_with(disk, "g", cfg, Nothing, LogConfig::default(), options).await.unwrap();
            nodes.insert(id, BTreeMap::from([(G, r)]));
        }
        Five { nodes, queue: Vec::new(), group: G }
    }

    fn raft(&mut self, id: NodeId) -> &mut RaftGroup {
        self.nodes.get_mut(&id).unwrap().get_mut(&self.group).unwrap().raft()
    }

    fn get(&self, id: NodeId) -> &RaftGroup {
        self.nodes[&id][&self.group].raft_ref()
    }

    async fn process(&mut self, id: NodeId) {
        let group = self.group;
        let out = self.nodes.get_mut(&id).unwrap().get_mut(&group).unwrap().process().await.unwrap();
        self.queue.extend(out.messages.into_iter().map(|s| (id, s.to, s.msg)));
    }

    /// Processes the nodes in `alive`, delivers what passes `link` and
    /// drops the rest, `rounds` times. `heartbeat` ticks that node once a
    /// round, so a leader tells followers its commit index.
    async fn run(
        &mut self,
        rounds: usize,
        alive: &[NodeId],
        heartbeat: Option<NodeId>,
        link: impl Fn(NodeId, NodeId) -> bool,
    ) {
        for _ in 0..rounds {
            if let Some(id) = heartbeat {
                self.raft(id).tick();
            }
            for &id in alive {
                self.process(id).await;
            }
            for (from, to, msg) in std::mem::take(&mut self.queue) {
                if alive.contains(&from) && alive.contains(&to) && link(from, to) {
                    self.raft(to).step(from, msg);
                }
            }
        }
    }

    /// Makes `id` campaign now (as on a leader's hand-over).
    fn campaign(&mut self, id: NodeId) {
        let term = self.get(id).term();
        self.raft(id).step(0, Message::TimeoutNow { term });
    }
}

fn produce_request(value: &str) -> Request {
    let mut b = BatchBuilder::new(BatchOptions::default());
    b.push(0, None, Some(value.as_bytes()), &[]);
    Request::Produce(ProduceRequest {
        tenant: lotse_proto::DEFAULT_TENANT.into(),
        txn_id: None,
        timeout_ms: 60_000,
        resources: vec![ProduceResource {
            resource_id: 7,
            partitions: vec![ProducePartition { partition: 0, batch: b.finish().unwrap() }],
        }],
    })
}

/// The same, stamped as batch `seq` of idempotent producer 42.
fn idempotent_request(value: &str, seq: i32) -> Request {
    let Request::Produce(mut req) = produce_request(value) else { unreachable!() };
    let batch = &mut req.resources[0].partitions[0].batch;
    let mut raw = bytes::BytesMut::from(&batch[..]);
    lotse_record::set_producer(&mut raw, 42, 0, seq).unwrap();
    *batch = raw.freeze();
    Request::Produce(req)
}

fn answers(outbox: &Outbox) -> Vec<Response> {
    let frames: Vec<Bytes> = outbox.queue.lock().unwrap().drain(..).collect();
    frames.into_iter().map(|f| lotse_proto::decode_response(f, ApiKey::PRODUCE).unwrap().1).collect()
}

/// The history only five voters allow: the leader's entry reaches one
/// follower, a new leader elected without both of them overwrites it on
/// the old leader, then dies; the follower that kept the entry wins and
/// commits it. The old leader saw its entry replaced, yet it was written:
/// answering "not written" at that point would be a lie.
#[test]
fn a_replaced_entry_is_not_reported_as_failed_until_the_commit_decides() {
    Sim::new(1).run(|rt| async move {
        let mut five = Five::new(&rt).await;
        let all = [1, 2, 3, 4, 5];
        five.campaign(1);
        five.run(6, &all, Some(1), |_, _| true).await;
        assert_eq!(five.get(1).role(), Role::Leader);
        assert_eq!(five.get(5).commit(), 1, "the leader's no-op is committed everywhere");

        // A produce reaches node 1; its entry (index 2) gets to node 2 only.
        let streams = [StreamConfig { name: "orders".into(), resource_id: 7, partitions: vec![G] }];
        let addrs = BTreeMap::new();
        let view = ClusterView {
            streams: &streams,
            queues: &[],
            exchanges: &[],
            deleted: &NOTHING_DELETED,
            group_session: Duration::from_secs(45),
            group_heartbeat: Duration::from_secs(5),
            admin: AdminView::default(),
            client_addrs: &addrs,
            zones: &NO_ZONES,
            coordinator: None,
            node: NodeView::default(),
            now: rt.now(),
            unix_ms: 0,
            access: &OPEN,
            lagging: &NOT_LAGGING,
            current_voters: &NO_CURRENT,
            metadata_behind: false,
        };
        let outbox = Arc::new(Outbox::default());
        let header = RequestHeader { api_key: ApiKey::PRODUCE, api_version: 0, correlation_id: 9, flags: 0 };
        let mut clients = Clients::default();
        let req = ClientRequest {
            outbox: outbox.clone(),
            header,
            request: produce_request("kept"),
            principal: Principal::Anonymous,
            mechanism: 0,
            read_at_least: Vec::new(),
            dialect: Dialect::Native,
        };
        clients.handle(req, &view, five.nodes.get_mut(&1).unwrap()).await.unwrap();
        five.run(2, &all, None, |from, to| from == 1 && to == 2).await;
        assert_eq!(five.get(2).last_index(), 2, "node 2 holds the entry");
        assert_eq!(five.get(1).commit(), 1, "not committed: two of five");

        // Node 3 wins with nodes 4 and 5, which lack the entry, and
        // overwrites index 2 on node 1 (only) with its own no-op.
        five.campaign(3);
        five.run(1, &all, None, |from, to| from == 3 && (to == 4 || to == 5)).await;
        five.run(1, &all, None, |from, to| to == 3 && (from == 4 || from == 5)).await;
        assert_eq!(five.get(3).role(), Role::Leader);
        let t3 = five.get(3).term();
        five.run(6, &[1, 3], Some(3), |_, _| true).await;
        assert_eq!(five.get(1).log().term_at(2), Some(t3), "node 1's entry was replaced");
        assert_eq!(five.get(4).last_index(), 1, "nodes 4 and 5 have neither entry at index 2");
        clients.after_round(&view, five.nodes.get_mut(&1).unwrap()).await.unwrap();
        assert!(answers(&outbox).is_empty(), "no answer yet: node 2 may still commit the entry");

        // Node 3 dies. Node 2, which kept the entry, wins with 4 and 5 and
        // commits it; node 1 learns that.
        // Its first campaign is in the term 4 and 5 voted for node 3 in.
        five.campaign(2);
        five.run(2, &[1, 2, 4, 5], None, |_, _| true).await;
        five.campaign(2);
        five.run(8, &[1, 2, 4, 5], Some(2), |_, _| true).await;
        assert_eq!(five.get(2).role(), Role::Leader);
        assert!(five.get(1).commit() >= 2);
        clients.after_round(&view, five.nodes.get_mut(&1).unwrap()).await.unwrap();
        match &answers(&outbox)[..] {
            [Response::Produce(p)] => {
                let part = &p.resources[0].partitions[0];
                assert_eq!((part.error, part.base_offset), (ErrorCode::NONE, 1), "written, at offset 1");
            }
            other => panic!("expected one produce answer, got {other:?}"),
        }
    });
}

/// A retry of a batch that is still in flight is answered by the original's
/// fate, not at once: here the original is replaced, so neither request may
/// claim it was written.
#[test]
fn a_retry_of_a_batch_in_flight_waits_for_the_original() {
    Sim::new(2).run(|rt| async move {
        let mut five = Five::new(&rt).await;
        let all = [1, 2, 3, 4, 5];
        five.campaign(1);
        five.run(6, &all, Some(1), |_, _| true).await;
        assert_eq!(five.get(1).role(), Role::Leader);

        let streams = [StreamConfig { name: "orders".into(), resource_id: 7, partitions: vec![G] }];
        let addrs = BTreeMap::new();
        let view = ClusterView {
            streams: &streams,
            queues: &[],
            exchanges: &[],
            deleted: &NOTHING_DELETED,
            group_session: Duration::from_secs(45),
            group_heartbeat: Duration::from_secs(5),
            admin: AdminView::default(),
            client_addrs: &addrs,
            zones: &NO_ZONES,
            coordinator: None,
            node: NodeView::default(),
            now: rt.now(),
            unix_ms: 0,
            access: &OPEN,
            lagging: &NOT_LAGGING,
            current_voters: &NO_CURRENT,
            metadata_behind: false,
        };
        let header = |id| RequestHeader { api_key: ApiKey::PRODUCE, api_version: 0, correlation_id: id, flags: 0 };
        let mut clients = Clients::default();
        let outbox = Arc::new(Outbox::default());
        // The original reaches node 1 only; the client retries it there.
        for id in [1, 2] {
            let req = ClientRequest {
                outbox: outbox.clone(),
                header: header(id),
                request: idempotent_request("x", 0),
                principal: Principal::Anonymous,
                mechanism: 0,
                read_at_least: Vec::new(),
                dialect: Dialect::Native,
            };
            clients.handle(req, &view, five.nodes.get_mut(&1).unwrap()).await.unwrap();
        }
        five.run(1, &all, None, |_, _| false).await;
        assert_eq!(five.get(1).last_index(), 2, "proposed once: the retry is a duplicate");
        clients.after_round(&view, five.nodes.get_mut(&1).unwrap()).await.unwrap();
        assert!(answers(&outbox).is_empty(), "neither is answered while the original is in flight");

        // Node 3 wins without it and overwrites it on node 1, then commits.
        five.campaign(3);
        five.run(8, &[1, 3, 4, 5], Some(3), |_, _| true).await;
        assert_eq!(five.get(3).role(), Role::Leader);
        assert!(five.get(1).commit() >= 2);
        clients.after_round(&view, five.nodes.get_mut(&1).unwrap()).await.unwrap();
        let got = answers(&outbox);
        assert_eq!(got.len(), 2);
        for a in got {
            let Response::Produce(p) = a else { panic!("{a:?}") };
            assert_eq!(p.resources[0].partitions[0].error, ErrorCode::NOT_LEADER, "not written, so retriable");
        }
    });
}

/// One replica of group `G` that is its own quorum.
async fn single(rt: &SimRuntime) -> Replica<SimRuntime, Nothing> {
    let cfg = Config { pre_vote: false, ..Config::new(1, vec![1]) };
    Replica::open(rt.clone(), "g", cfg, Nothing, LogConfig::default()).await.unwrap()
}

/// Leads and applies an entry of its own term.
async fn lead(r: &mut Replica<SimRuntime, Nothing>) {
    for _ in 0..50 {
        r.raft().tick();
        r.process().await.unwrap();
        let raft = r.raft_ref();
        if raft.role() == Role::Leader && raft.log().term_at(r.applied()) == Some(raft.term()) {
            return;
        }
    }
    panic!("no leader");
}

fn transactional_batch(producer_id: u64, epoch: u16, seq: i32) -> Bytes {
    let mut b = BatchBuilder::new(BatchOptions::default());
    b.push(0, None, Some(b"in a transaction"), &[]);
    let mut raw = bytes::BytesMut::from(&b.finish().unwrap()[..]);
    lotse_record::set_producer(&mut raw, producer_id, epoch, seq).unwrap();
    lotse_record::set_transactional(&mut raw, true).unwrap();
    raw.freeze()
}

/// Right after a restart the commit index is known but nothing is applied
/// yet: the last stable offset must not run ahead of what is applied, or an
/// open transaction's data would reach read_committed consumers.
#[test]
fn after_a_restart_an_unapplied_open_transaction_stays_hidden() {
    Sim::new(3).run(|rt| async move {
        let mut r = single(&rt).await;
        lead(&mut r).await;
        r.propose(transactional_batch(5, 0, 0)).unwrap();
        r.process().await.unwrap();
        r.process().await.unwrap();
        drop(r);
        let mut r = single(&rt).await;
        while r.raft_ref().role() != Role::Leader {
            r.raft().tick();
        }
        assert!(r.raft_ref().commit() >= 2 && r.applied() == 0, "committed, not applied yet");
        let mut groups: Groups = BTreeMap::from([(G, r)]);
        let streams = [StreamConfig { name: "orders".into(), resource_id: 7, partitions: vec![G] }];
        let addrs = BTreeMap::new();
        let view = ClusterView {
            streams: &streams,
            queues: &[],
            exchanges: &[],
            deleted: &NOTHING_DELETED,
            group_session: Duration::from_secs(45),
            group_heartbeat: Duration::from_secs(5),
            admin: AdminView::default(),
            client_addrs: &addrs,
            zones: &NO_ZONES,
            coordinator: None,
            node: NodeView::default(),
            now: rt.now(),
            unix_ms: 0,
            access: &OPEN,
            lagging: &NOT_LAGGING,
            current_voters: &NO_CURRENT,
            metadata_behind: false,
        };
        let outbox = Arc::new(Outbox::default());
        let fetch = Request::Fetch(lotse_proto::FetchRequest {
            max_wait_ms: 0,
            min_bytes: 1,
            max_bytes: 1 << 20,
            isolation: lotse_proto::isolation::COMMITTED,
            resources: vec![lotse_proto::FetchResource {
                resource_id: 7,
                partitions: vec![lotse_proto::FetchPartition {
                    partition: 0,
                    fetch_offset: 0,
                    leader_term: 0,
                    max_bytes: 1 << 20,
                }],
            }],
            allow_follower: false,
            zone: None,
        });
        let header = RequestHeader { api_key: ApiKey::FETCH, api_version: 0, correlation_id: 1, flags: 0 };
        let mut clients = Clients::default();
        clients
            .handle(
                ClientRequest {
                    outbox: outbox.clone(),
                    header,
                    request: fetch,
                    principal: Principal::Anonymous,
                    mechanism: 0,
                    read_at_least: Vec::new(),
                    dialect: Dialect::Native,
                },
                &view,
                &mut groups,
            )
            .await
            .unwrap();
        let frame = outbox.queue.lock().unwrap().pop_front().expect("answered at once");
        let Response::Fetch(f) = lotse_proto::decode_response(frame, ApiKey::FETCH).unwrap().1 else { panic!() };
        let p = &f.resources[0].partitions[0];
        assert_eq!(p.error, ErrorCode::NONE);
        assert!(p.records.is_empty(), "nothing is stable before it is applied");
        assert_eq!(p.last_stable_offset, 0);
    });
}

fn plain_value(value: &[u8]) -> Bytes {
    let mut b = BatchBuilder::new(BatchOptions::default());
    b.push(0, None, Some(value), &[]);
    b.finish().unwrap()
}

/// A follower asked for what it has serves committed data only: entries it
/// holds beyond its commit index stay unread (ADR 0104).
#[test]
fn a_follower_serves_committed_data_and_nothing_beyond() {
    Sim::new(4).run(|rt| async move {
        let mut rs = Vec::new();
        for id in 1..=2u64 {
            let cfg = Config { pre_vote: false, ..Config::new(id, vec![1, 2]) };
            let host = rt.node(&format!("n{id}"));
            rs.push(Replica::open(host, "g", cfg, Nothing, LogConfig::default()).await.unwrap());
        }
        // Delivers what both send, `n` times; node 2 hears node 1 only if `to_2`.
        async fn pump(rs: &mut [Replica<SimRuntime, Nothing>], n: usize, to_2: bool) {
            for _ in 0..n {
                let mut mail = Vec::new();
                for (i, r) in rs.iter_mut().enumerate() {
                    for s in r.process().await.unwrap().messages {
                        mail.push((i as u64 + 1, s.to, s.msg));
                    }
                }
                for (from, to, msg) in mail {
                    if to == 2 && !to_2 {
                        continue;
                    }
                    rs[to as usize - 1].raft().step(from, msg);
                }
            }
        }
        while rs[0].raft_ref().role() != Role::Leader {
            rs[0].raft().tick();
            pump(&mut rs, 3, true).await;
        }
        rs[0].propose(plain_value(b"committed")).unwrap();
        for _ in 0..10 {
            rs[0].raft().tick();
            pump(&mut rs, 3, true).await;
        }
        let committed = rs[1].raft_ref().commit();
        assert!(committed >= 2, "the follower knows the first value is committed");
        // A second value reaches the follower, but not the news that it
        // is committed: the leader hears no answer.
        rs[0].propose(plain_value(b"not yet")).unwrap();
        let mail: Vec<_> = rs[0].process().await.unwrap().messages;
        for s in mail.into_iter().filter(|s| s.to == 2) {
            rs[1].raft().step(1, s.msg);
        }
        rs[1].process().await.unwrap();
        assert!(rs[1].raft_ref().last_index() > committed, "it holds more than is committed");
        assert_eq!(rs[1].raft_ref().commit(), committed);

        let follower = rs.pop().unwrap();
        let mut groups: Groups = BTreeMap::from([(G, follower)]);
        let streams = [StreamConfig { name: "orders".into(), resource_id: 7, partitions: vec![G] }];
        let addrs = BTreeMap::new();
        let view = ClusterView {
            streams: &streams,
            queues: &[],
            exchanges: &[],
            deleted: &NOTHING_DELETED,
            group_session: Duration::from_secs(45),
            group_heartbeat: Duration::from_secs(5),
            admin: AdminView::default(),
            client_addrs: &addrs,
            zones: &NO_ZONES,
            coordinator: None,
            node: NodeView::default(),
            now: rt.now(),
            unix_ms: 0,
            access: &OPEN,
            lagging: &NOT_LAGGING,
            current_voters: &NO_CURRENT,
            metadata_behind: false,
        };
        let mut clients = Clients::default();
        let mut ask = async |offset: u64, isolation: u8, allow_follower: bool| {
            let outbox = Arc::new(Outbox::default());
            let fetch = Request::Fetch(lotse_proto::FetchRequest {
                max_wait_ms: 0,
                min_bytes: 1,
                max_bytes: 1 << 20,
                isolation,
                resources: vec![lotse_proto::FetchResource {
                    resource_id: 7,
                    partitions: vec![lotse_proto::FetchPartition {
                        partition: 0,
                        fetch_offset: offset,
                        leader_term: 99,
                        max_bytes: 1 << 20,
                    }],
                }],
                allow_follower,
                zone: None,
            });
            let header = RequestHeader { api_key: ApiKey::FETCH, api_version: 0, correlation_id: 1, flags: 0 };
            let request = ClientRequest {
                outbox: outbox.clone(),
                header,
                request: fetch,
                principal: Principal::Anonymous,
                mechanism: 0,
                read_at_least: Vec::new(),
                dialect: Dialect::Native,
            };
            clients.handle(request, &view, &mut groups).await.unwrap();
            let frame = outbox.queue.lock().unwrap().pop_front().expect("answered at once");
            let Response::Fetch(f) = lotse_proto::decode_response(frame, ApiKey::FETCH).unwrap().1 else { panic!() };
            f.resources[0].partitions[0].clone()
        };
        // Not asked for what it has, a follower names no data.
        assert_eq!(ask(0, lotse_proto::isolation::COMMITTED, false).await.error, ErrorCode::NOT_LEADER);
        for isolation in [lotse_proto::isolation::COMMITTED, lotse_proto::isolation::UNCOMMITTED] {
            let p = ask(0, isolation, true).await;
            assert_eq!(p.error, ErrorCode::NONE, "a term it does not know does not matter");
            assert_eq!(p.high_watermark, committed);
            let mut rest = p.records.clone();
            let mut end = 0;
            while !rest.is_empty() {
                let (b, r) = lotse_record::Batch::parse(&rest).unwrap();
                end = b.next_offset();
                rest = r;
            }
            assert!(end > 0 && end <= committed, "committed batches only: up to {end}, commit {committed}");
            // Past what it has, it has nothing yet: no error, the client waits.
            let past = ask(committed + 10, isolation, true).await;
            assert_eq!((past.error, past.records.len()), (ErrorCode::NONE, 0));
        }
    });
}

/// A commit racing a timeout abort: while the abort's record is in flight,
/// the commit must be told to wait, not written as a second decision.
#[test]
fn a_commit_racing_a_timeout_abort_is_refused() {
    Sim::new(4).run(|rt| async move {
        let mut r = single(&rt).await;
        lead(&mut r).await;
        let mut groups: Groups = BTreeMap::from([(G, r)]);
        let streams = [StreamConfig { name: "orders".into(), resource_id: 7, partitions: vec![G] }];
        let addrs = BTreeMap::new();
        let mut now = rt.now();
        let mut clients = Clients::default();
        let outbox = Arc::new(Outbox::default());
        let mut id = 0;
        let mut ask = async |clients: &mut Clients, groups: &mut Groups, now, request: Request| {
            id += 1;
            let view = ClusterView {
                streams: &streams,
                queues: &[],
                exchanges: &[],
                deleted: &NOTHING_DELETED,
                group_session: Duration::from_secs(45),
                group_heartbeat: Duration::from_secs(5),
                admin: AdminView::default(),
                client_addrs: &addrs,
                zones: &NO_ZONES,
                coordinator: Some(G),
                node: NodeView::default(),
                now,
                unix_ms: 0,
                access: &OPEN,
                lagging: &NOT_LAGGING,
                current_voters: &NO_CURRENT,
                metadata_behind: false,
            };
            let header = RequestHeader { api_key: request.api_key(), api_version: 0, correlation_id: id, flags: 0 };
            let api_key = request.api_key();
            clients
                .handle(
                    ClientRequest {
                        outbox: outbox.clone(),
                        header,
                        request,
                        principal: Principal::Anonymous,
                        mechanism: 0,
                        read_at_least: Vec::new(),
                        dialect: Dialect::Native,
                    },
                    &view,
                    groups,
                )
                .await
                .unwrap();
            for _ in 0..3 {
                groups.get_mut(&G).unwrap().process().await.unwrap();
                clients.after_round(&view, groups).await.unwrap();
            }
            let frame = outbox.queue.lock().unwrap().pop_front().expect("answered");
            lotse_proto::decode_response(frame, api_key).unwrap().1
        };
        let init = Request::InitProducer(lotse_proto::InitProducerRequest {
            tenant: lotse_proto::DEFAULT_TENANT.into(),
            txn_id: Some("t".into()),
            txn_timeout_ms: 100,
        });
        let Response::InitProducer(p) = ask(&mut clients, &mut groups, now, init).await else { panic!() };
        assert_eq!(p.error, ErrorCode::NONE);
        let add = Request::AddPartitionsToTxn(lotse_proto::AddPartitionsToTxnRequest {
            tenant: lotse_proto::DEFAULT_TENANT.into(),
            txn_id: "t".into(),
            producer_id: p.producer_id,
            producer_epoch: p.producer_epoch,
            resources: vec![lotse_proto::TxnResource { resource_id: 7, partitions: vec![0] }],
        });
        let Response::AddPartitionsToTxn(a) = ask(&mut clients, &mut groups, now, add).await else { panic!() };
        assert_eq!(a.resources[0].partitions[0].error, ErrorCode::NONE);
        // A runtime stream this node has not heard of yet may have been
        // created a moment ago: the client asks again. A configured stream's
        // missing partition is unknown for good.
        let add_to = |resource_id: u64, partition: u32| {
            Request::AddPartitionsToTxn(lotse_proto::AddPartitionsToTxnRequest {
                tenant: lotse_proto::DEFAULT_TENANT.into(),
                txn_id: "t".into(),
                producer_id: p.producer_id,
                producer_epoch: p.producer_epoch,
                resources: vec![lotse_proto::TxnResource { resource_id, partitions: vec![partition] }],
            })
        };
        let new = crate::metadata::DYNAMIC_BASE + 1000;
        let Response::AddPartitionsToTxn(a) = ask(&mut clients, &mut groups, now, add_to(new, 0)).await else {
            panic!()
        };
        assert_eq!(a.resources[0].partitions[0].error, ErrorCode::NOT_LEADER);
        assert!(a.resources[0].partitions[0].error.retriable());
        let Response::AddPartitionsToTxn(a) = ask(&mut clients, &mut groups, now, add_to(7, 5)).await else { panic!() };
        assert_eq!(a.resources[0].partitions[0].error, ErrorCode::UNKNOWN_RESOURCE);

        // The timeout passes: the coordinator proposes the abort, which is not
        // committed yet when the commit arrives.
        now = now + Duration::from_secs(1);
        let view = ClusterView {
            streams: &streams,
            queues: &[],
            exchanges: &[],
            deleted: &NOTHING_DELETED,
            group_session: Duration::from_secs(45),
            group_heartbeat: Duration::from_secs(5),
            admin: AdminView::default(),
            client_addrs: &addrs,
            zones: &NO_ZONES,
            coordinator: Some(G),
            node: NodeView::default(),
            now,
            unix_ms: 0,
            access: &OPEN,
            lagging: &NOT_LAGGING,
            current_voters: &NO_CURRENT,
            metadata_behind: false,
        };
        clients.after_round(&view, &mut groups).await.unwrap();
        assert!(clients.busy.contains(&coord::Busy::Txn("t".into())), "the abort is in flight");
        let end = Request::EndTxn(lotse_proto::EndTxnRequest {
            tenant: lotse_proto::DEFAULT_TENANT.into(),
            txn_id: "t".into(),
            producer_id: p.producer_id,
            producer_epoch: p.producer_epoch,
            commit: true,
        });
        let Response::EndTxn(e) = ask(&mut clients, &mut groups, now, end).await else { panic!() };
        assert_eq!(e.error, ErrorCode::CONCURRENT_TRANSACTIONS, "not a second decision");
        let phase = groups[&G].coordinator().get("t").unwrap().phase;
        assert!(matches!(phase, crate::coordinator::Phase::PrepareAbort | crate::coordinator::Phase::CompleteAbort));
    });
}

/// Responses (not pushes) in `outbox`, decoded as answers to `key`; pushes
/// are returned separately.
fn drain(outbox: &Outbox, key: ApiKey) -> (Vec<Response>, Vec<lotse_proto::DeliverPush>) {
    let frames: Vec<Bytes> = outbox.queue.lock().unwrap().drain(..).collect();
    let (pushes, responses): (Vec<Bytes>, Vec<Bytes>) = frames.into_iter().partition(|f| lotse_proto::is_push(f));
    (
        responses.into_iter().map(|f| lotse_proto::decode_response(f, key).unwrap().1).collect(),
        pushes.into_iter().map(|f| lotse_proto::decode_push(f).unwrap()).collect(),
    )
}

/// Acks for offsets the queue's log does not hold yet are refused: they
/// would settle messages nobody has received.
#[test]
fn a_queue_refuses_acks_beyond_its_log_and_delivers_what_is_not_acked() {
    Sim::new(4).run(|rt| async move {
        let options = crate::ReplicaOptions { queue: true, ..crate::ReplicaOptions::default() };
        let cfg = Config::new(1, vec![1]);
        let r = Replica::open_with(rt.clone(), "q", cfg, Nothing, LogConfig::default(), options).await.unwrap();
        let mut groups: Groups = BTreeMap::from([(G, r)]);
        let replica = groups.get_mut(&G).unwrap();
        for _ in 0..40 {
            replica.raft().tick();
            replica.process().await.unwrap();
        }
        let queues = [QueueConfig {
            name: "jobs".into(),
            resource_id: 7,
            group: G,
            ack_timeout: QueueConfig::DEFAULT_ACK_TIMEOUT,
            limits: Default::default(),
            dead_letter: None,
            single_active: false,
            priority_levels: 0,
            length: Default::default(),
            resume_window: QueueConfig::DEFAULT_RESUME_WINDOW,
        }];
        let addrs = BTreeMap::new();
        let view = ClusterView {
            streams: &[],
            queues: &queues,
            exchanges: &[],
            deleted: &NOTHING_DELETED,
            group_session: Duration::from_secs(45),
            group_heartbeat: Duration::from_secs(5),
            admin: AdminView::default(),
            client_addrs: &addrs,
            zones: &NO_ZONES,
            coordinator: None,
            node: NodeView::default(),
            now: rt.now(),
            unix_ms: 0,
            access: &OPEN,
            lagging: &NOT_LAGGING,
            current_voters: &NO_CURRENT,
            metadata_behind: false,
        };
        let outbox = Arc::new(Outbox::default());
        let mut clients = Clients::default();
        let send = async |clients: &mut Clients, groups: &mut Groups, key, request| {
            let header = RequestHeader { api_key: key, api_version: 0, correlation_id: 5, flags: 0 };
            clients
                .handle(
                    ClientRequest {
                        outbox: outbox.clone(),
                        header,
                        request,
                        principal: Principal::Anonymous,
                        mechanism: 0,
                        read_at_least: Vec::new(),
                        dialect: Dialect::Native,
                    },
                    &view,
                    groups,
                )
                .await
                .unwrap();
            for _ in 0..3 {
                groups.get_mut(&G).unwrap().process().await.unwrap();
                clients.after_round(&view, groups).await.unwrap();
            }
            drain(&outbox, key)
        };
        for v in ["a", "b"] {
            send(&mut clients, &mut groups, ApiKey::PRODUCE, produce_request(v)).await; // offsets 1, 2
        }
        let ack = |ranges| Request::Ack(lotse_proto::AckRequest::plain(7, ranges));
        let outcome = |r: &[Response]| match r {
            [Response::Outcome(o)] => o.error,
            other => panic!("expected one outcome, got {other:?}"),
        };
        let (r, _) = send(&mut clients, &mut groups, ApiKey::ACK, ack(vec![(2, 10)])).await;
        assert_eq!(outcome(&r), ErrorCode::INVALID_REQUEST, "offsets 3..10 are not in the log");
        let (r, _) = send(&mut clients, &mut groups, ApiKey::ACK, ack(vec![(1, 2)])).await;
        assert_eq!(outcome(&r), ErrorCode::NONE);

        let sub = Request::Subscribe(lotse_proto::SubscribeRequest {
            queue_id: 7,
            consumer_tag: "w".into(),
            credit_msgs: 10,
            credit_bytes: 1 << 20,
            exclusive: false,
            notify_active: false,
            resume: None,
            held: None,
        });
        let (r, pushes) = send(&mut clients, &mut groups, ApiKey::SUBSCRIBE, sub).await;
        assert!(matches!(&r[..], [Response::Subscribe(s)] if s.error == ErrorCode::NONE), "{r:?}");
        let delivered: Vec<u64> = pushes.iter().flat_map(|p| p.deliveries.iter().map(|d| d.offset)).collect();
        assert_eq!(delivered, vec![2], "only the message that was not acknowledged");
    });
}

/// A consumer that ended sends its requeue late, on a connection where a
/// newer subscription has received the same message again since: the Nack
/// names its subscription and takes back only what that one holds
/// (ADR 0106). Without a name it takes from every subscription of the
/// connection, as before.
#[test]
fn a_late_nack_does_not_take_back_what_a_newer_subscription_holds() {
    Sim::new(4).run(|rt| async move {
        let options = crate::ReplicaOptions { queue: true, ..crate::ReplicaOptions::default() };
        let cfg = Config::new(1, vec![1]);
        let r = Replica::open_with(rt.clone(), "q", cfg, Nothing, LogConfig::default(), options).await.unwrap();
        let mut groups: Groups = BTreeMap::from([(G, r)]);
        let replica = groups.get_mut(&G).unwrap();
        for _ in 0..40 {
            replica.raft().tick();
            replica.process().await.unwrap();
        }
        let queues = [QueueConfig {
            name: "jobs".into(),
            resource_id: 7,
            group: G,
            ack_timeout: QueueConfig::DEFAULT_ACK_TIMEOUT,
            limits: Default::default(),
            dead_letter: None,
            single_active: false,
            priority_levels: 0,
            length: Default::default(),
            resume_window: QueueConfig::DEFAULT_RESUME_WINDOW,
        }];
        let addrs = BTreeMap::new();
        let view = ClusterView {
            zones: &NO_ZONES,
            streams: &[],
            queues: &queues,
            exchanges: &[],
            deleted: &NOTHING_DELETED,
            group_session: Duration::from_secs(45),
            group_heartbeat: Duration::from_secs(5),
            admin: AdminView::default(),
            client_addrs: &addrs,
            coordinator: None,
            node: NodeView::default(),
            now: rt.now(),
            unix_ms: 0,
            access: &OPEN,
            lagging: &NOT_LAGGING,
            current_voters: &NO_CURRENT,
            metadata_behind: false,
        };
        // One connection for the consumers, another for the watcher.
        let (outbox, watcher) = (Arc::new(Outbox::default()), Arc::new(Outbox::default()));
        let mut clients = Clients::default();
        let send = async |clients: &mut Clients, groups: &mut Groups, on: &Arc<Outbox>, request: Request| {
            let key = request.api_key();
            let header = RequestHeader { api_key: key, api_version: 0, correlation_id: 5, flags: 0 };
            let req = ClientRequest {
                outbox: on.clone(),
                header,
                request,
                principal: Principal::Anonymous,
                mechanism: 0,
                read_at_least: Vec::new(),
                dialect: Dialect::Native,
            };
            clients.handle(req, &view, groups).await.unwrap();
            // A delivery takes one more commit: its checkout (ADR 0109).
            for _ in 0..5 {
                groups.get_mut(&G).unwrap().process().await.unwrap();
                clients.after_round(&view, groups).await.unwrap();
            }
            drain(on, key)
        };
        let subscribe = || {
            Request::Subscribe(lotse_proto::SubscribeRequest {
                queue_id: 7,
                consumer_tag: "w".into(),
                credit_msgs: 1,
                credit_bytes: 1 << 20,
                exclusive: false,
                notify_active: false,
                resume: None,
                held: None,
            })
        };
        let id_of = |r: &[Response]| match r {
            [Response::Subscribe(s)] if s.error == ErrorCode::NONE => s.subscription_id,
            other => panic!("expected a subscription, got {other:?}"),
        };
        let nack = |subscription_id| {
            Request::Nack(lotse_proto::NackRequest {
                queue_id: 7,
                ranges: vec![(1, 2)],
                requeue: true,
                delay_ms: 0,
                subscription_id,
            })
        };
        let delivered = |p: &[lotse_proto::DeliverPush]| {
            p.iter().flat_map(|p| p.deliveries.iter().map(|d| d.offset)).collect::<Vec<_>>()
        };
        send(&mut clients, &mut groups, &outbox, produce_request("a")).await; // offset 1

        // The first subscription gets it, ends, and gives it back.
        let (r, pushes) = send(&mut clients, &mut groups, &outbox, subscribe()).await;
        let old = id_of(&r);
        assert_eq!(delivered(&pushes), [1]);
        let unsub = Request::Unsubscribe(lotse_proto::UnsubscribeRequest { subscription_id: old });
        send(&mut clients, &mut groups, &outbox, unsub).await;
        send(&mut clients, &mut groups, &outbox, nack(Some(old))).await;
        // A newer subscription on the same connection gets it again.
        let (r, pushes) = send(&mut clients, &mut groups, &outbox, subscribe()).await;
        let new = id_of(&r);
        assert_eq!(delivered(&pushes), [1], "delivered again, to the newer subscription");

        // The old consumer's requeue arrives once more, late: nothing moves.
        send(&mut clients, &mut groups, &outbox, nack(Some(old))).await;
        let (_, pushes) = send(&mut clients, &mut groups, &watcher, subscribe()).await;
        assert!(delivered(&pushes).is_empty(), "the newer subscription keeps it: {pushes:?}");
        let (_, pushes) = send(&mut clients, &mut groups, &outbox, nack(Some(new))).await;
        assert!(delivered(&pushes).is_empty());
        assert_eq!(delivered(&drain(&watcher, ApiKey::SUBSCRIBE).1), [1], "its own subscription gives it back");

        // Without a name, as older clients send it, it is taken from any.
        let (_, pushes) = send(&mut clients, &mut groups, &watcher, nack(None)).await;
        assert!(delivered(&pushes).is_empty(), "the watcher's credit is used");
        let (r, pushes) = send(&mut clients, &mut groups, &outbox, subscribe()).await;
        id_of(&r);
        assert_eq!(delivered(&pushes), [1], "the unnamed requeue took it from the watcher's connection");
    });
}

/// A new leader may hold an ack that its predecessor committed without
/// knowing it is committed: it must not deliver until it has applied an
/// entry of its own term, or the acknowledged message goes out again.
#[test]
fn a_new_queue_leader_delivers_only_after_applying_its_own_term() {
    Sim::new(5).run(|rt| async move {
        let options = crate::ReplicaOptions { queue: true, ..crate::ReplicaOptions::default() };
        let mut five = Five::with(&rt, options).await;
        let all = [1, 2, 3, 4, 5];
        five.campaign(1);
        five.run(6, &all, Some(1), |_, _| true).await;
        assert_eq!(five.get(1).role(), Role::Leader);
        let queues = [QueueConfig {
            name: "jobs".into(),
            resource_id: 7,
            group: G,
            ack_timeout: QueueConfig::DEFAULT_ACK_TIMEOUT,
            limits: Default::default(),
            dead_letter: None,
            single_active: false,
            priority_levels: 0,
            length: Default::default(),
            resume_window: QueueConfig::DEFAULT_RESUME_WINDOW,
        }];
        let addrs = BTreeMap::new();
        let view = ClusterView {
            streams: &[],
            queues: &queues,
            exchanges: &[],
            deleted: &NOTHING_DELETED,
            group_session: Duration::from_secs(45),
            group_heartbeat: Duration::from_secs(5),
            admin: AdminView::default(),
            client_addrs: &addrs,
            zones: &NO_ZONES,
            coordinator: None,
            node: NodeView::default(),
            now: rt.now(),
            unix_ms: 0,
            access: &OPEN,
            lagging: &NOT_LAGGING,
            current_voters: &NO_CURRENT,
            metadata_behind: false,
        };
        let outbox = Arc::new(Outbox::default());
        let header = |key| RequestHeader { api_key: key, api_version: 0, correlation_id: 3, flags: 0 };
        let mut c1 = Clients::default();

        // Message "a" at offset 1, committed and known committed everywhere.
        let req = ClientRequest {
            outbox: outbox.clone(),
            header: header(ApiKey::PRODUCE),
            request: produce_request("a"),
            principal: Principal::Anonymous,
            mechanism: 0,
            read_at_least: Vec::new(),
            dialect: Dialect::Native,
        };
        c1.handle(req, &view, five.nodes.get_mut(&1).unwrap()).await.unwrap();
        five.run(6, &all, Some(1), |_, _| true).await;
        assert_eq!(five.get(2).commit(), 2);

        // Its ack reaches nodes 2 and 3 and commits on node 1; nobody else
        // learns that it is committed.
        let ack = Request::Ack(lotse_proto::AckRequest::plain(7, vec![(1, 2)]));
        let req = ClientRequest {
            outbox: outbox.clone(),
            header: header(ApiKey::ACK),
            request: ack,
            principal: Principal::Anonymous,
            mechanism: 0,
            read_at_least: Vec::new(),
            dialect: Dialect::Native,
        };
        c1.handle(req, &view, five.nodes.get_mut(&1).unwrap()).await.unwrap();
        let near = |f: NodeId, t: NodeId| (f == 1 && (t == 2 || t == 3)) || ((f == 2 || f == 3) && t == 1);
        five.run(2, &all, None, near).await;
        assert_eq!(five.get(1).commit(), 3, "the ack is committed on node 1");
        assert_eq!((five.get(2).last_index(), five.get(2).commit()), (3, 2), "node 2 holds it, not known committed");

        // Node 2 wins with 3 and 4 and has a consumer before its no-op commits.
        five.campaign(2);
        five.run(1, &all, None, |f, t| f == 2 && (t == 3 || t == 4)).await;
        five.run(1, &all, None, |f, t| t == 2 && (f == 3 || f == 4)).await;
        assert_eq!(five.get(2).role(), Role::Leader);
        let mut c2 = Clients::default();
        let sub = Request::Subscribe(lotse_proto::SubscribeRequest {
            queue_id: 7,
            consumer_tag: "w".into(),
            credit_msgs: 10,
            credit_bytes: 1 << 20,
            exclusive: false,
            notify_active: false,
            resume: None,
            held: None,
        });
        let req = ClientRequest {
            outbox: outbox.clone(),
            header: header(ApiKey::SUBSCRIBE),
            request: sub,
            principal: Principal::Anonymous,
            mechanism: 0,
            read_at_least: Vec::new(),
            dialect: Dialect::Native,
        };
        let groups = five.nodes.get_mut(&2).unwrap();
        c2.handle(req, &view, groups).await.unwrap();
        groups.get_mut(&G).unwrap().process().await.unwrap();
        c2.after_round(&view, groups).await.unwrap();
        let (_, pushes) = drain(&outbox, ApiKey::SUBSCRIBE);
        assert!(pushes.is_empty(), "delivered before its own term is applied: {pushes:?}");

        // Once its no-op commits, the ack is applied and nothing is left.
        five.run(6, &[1, 2, 3, 4, 5], Some(2), |_, _| true).await;
        c2.after_round(&view, five.nodes.get_mut(&2).unwrap()).await.unwrap();
        let (_, pushes) = drain(&outbox, ApiKey::SUBSCRIBE);
        assert!(pushes.is_empty(), "the acknowledged message came back: {pushes:?}");
    });
}

/// A member that has not released a revoked partition within its
/// rebalance timeout is removed, but never sooner than the session timeout
/// after the revocation: it may not have heard of the revocation yet, and
/// only after a session without a successful heartbeat is it sure to have
/// stopped reading.
#[test]
fn a_member_slow_to_release_is_removed_no_sooner_than_a_session() {
    Sim::new(6).run(|rt| async move {
        let cfg = Config::new(1, vec![1]);
        let r = Replica::open(rt.clone(), "c", cfg, Nothing, LogConfig::default()).await.unwrap();
        let mut groups: Groups = BTreeMap::from([(G, r)]);
        let replica = groups.get_mut(&G).unwrap();
        for _ in 0..40 {
            replica.raft().tick();
            replica.process().await.unwrap();
        }
        let streams = [StreamConfig { name: "in".into(), resource_id: 7, partitions: vec![2, 3] }];
        let addrs = BTreeMap::new();
        let start = rt.now();
        let view_at = |ms: u64| ClusterView {
            streams: &streams,
            queues: &[],
            exchanges: &[],
            deleted: &NOTHING_DELETED,
            group_session: Duration::from_secs(1),
            group_heartbeat: Duration::from_millis(100),
            admin: AdminView::default(),
            client_addrs: &addrs,
            zones: &NO_ZONES,
            coordinator: Some(G),
            node: NodeView::default(),
            now: start + Duration::from_millis(ms),
            unix_ms: 0,
            access: &OPEN,
            lagging: &NOT_LAGGING,
            current_voters: &NO_CURRENT,
            metadata_behind: false,
        };
        let outbox = Arc::new(Outbox::default());
        let mut clients = Clients::default();
        let heartbeat =
            async |clients: &mut Clients, groups: &mut Groups, ms, member: &str, epoch, owned: Option<Vec<u32>>| {
                let request = Request::GroupHeartbeat(lotse_proto::GroupHeartbeatRequest {
                    tenant: lotse_proto::DEFAULT_TENANT.into(),
                    group_id: "g".into(),
                    member_id: member.into(),
                    member_epoch: epoch,
                    rebalance_timeout_ms: 100,
                    subscribed: (epoch == 0).then(|| vec![7]),
                    owned: owned.map(|p| vec![lotse_proto::TxnResource { resource_id: 7, partitions: p }]),
                    instance_id: None,
                    subscribed_pattern: None,
                });
                let header =
                    RequestHeader { api_key: ApiKey::GROUP_HEARTBEAT, api_version: 0, correlation_id: 1, flags: 0 };
                let view = view_at(ms);
                clients
                    .handle(
                        ClientRequest {
                            outbox: outbox.clone(),
                            header,
                            request,
                            principal: Principal::Anonymous,
                            mechanism: 0,
                            read_at_least: Vec::new(),
                            dialect: Dialect::Native,
                        },
                        &view,
                        groups,
                    )
                    .await
                    .unwrap();
                for _ in 0..3 {
                    groups.get_mut(&G).unwrap().process().await.unwrap();
                    clients.after_round(&view, groups).await.unwrap();
                }
                match &drain(&outbox, ApiKey::GROUP_HEARTBEAT).0[..] {
                    [Response::GroupHeartbeat(h)] => h.clone(),
                    other => panic!("expected one heartbeat answer, got {other:?}"),
                }
            };
        let a = heartbeat(&mut clients, &mut groups, 0, "", 0, None).await;
        assert_eq!(a.assignment.as_ref().map(|r| r[0].partitions.len()), Some(2), "alone, it gets both");
        let b = heartbeat(&mut clients, &mut groups, 10, "", 0, None).await;
        assert_eq!(b.assignment.as_ref().map(|r| r.len()), Some(0), "nothing free yet");
        // A learns that one partition is revoked, and keeps reading it.
        let a2 = heartbeat(&mut clients, &mut groups, 20, &a.member_id, a.member_epoch, Some(vec![0, 1])).await;
        assert_eq!(a2.assignment.as_ref().map(|r| r[0].partitions.len()), Some(1));
        let members = |groups: &Groups| -> Vec<String> {
            let g = groups[&G].coordinator().groups().groups.get("g").cloned().unwrap_or_default();
            g.members.into_keys().collect()
        };
        // Past its rebalance timeout, within a session: still a member.
        for ms in [300, 600, 900] {
            heartbeat(&mut clients, &mut groups, ms, &a.member_id, a2.member_epoch, Some(vec![0, 1])).await;
            clients.after_round(&view_at(ms + 50), &mut groups).await.unwrap();
            assert!(members(&groups).contains(&a.member_id), "removed {ms} ms into a revocation");
        }
        // A session after the revocation, with the partition still held: out.
        heartbeat(&mut clients, &mut groups, 1_100, &a.member_id, a2.member_epoch, Some(vec![0, 1])).await;
        let view = view_at(1_100);
        for _ in 0..3 {
            clients.after_round(&view, &mut groups).await.unwrap();
            groups.get_mut(&G).unwrap().process().await.unwrap();
        }
        assert!(!members(&groups).contains(&a.member_id), "kept although it never released");
    });
}

/// Offsets are accepted only from a member that still holds the partition:
/// once it has released one, its commits for it are refused, and a commit
/// refused in part writes nothing.
#[test]
fn offsets_for_a_released_partition_are_refused() {
    Sim::new(7).run(|rt| async move {
        let cfg = Config::new(1, vec![1]);
        let r = Replica::open(rt.clone(), "c", cfg, Nothing, LogConfig::default()).await.unwrap();
        let mut groups: Groups = BTreeMap::from([(G, r)]);
        let replica = groups.get_mut(&G).unwrap();
        for _ in 0..40 {
            replica.raft().tick();
            replica.process().await.unwrap();
        }
        let streams = [StreamConfig { name: "in".into(), resource_id: 7, partitions: vec![2, 3] }];
        let addrs = BTreeMap::new();
        let start = rt.now();
        let view_at = |ms: u64| ClusterView {
            streams: &streams,
            queues: &[],
            exchanges: &[],
            deleted: &NOTHING_DELETED,
            group_session: Duration::from_secs(1),
            group_heartbeat: Duration::from_millis(100),
            admin: AdminView::default(),
            client_addrs: &addrs,
            zones: &NO_ZONES,
            coordinator: Some(G),
            node: NodeView::default(),
            now: start + Duration::from_millis(ms),
            unix_ms: 0,
            access: &OPEN,
            lagging: &NOT_LAGGING,
            current_voters: &NO_CURRENT,
            metadata_behind: false,
        };
        let outbox = Arc::new(Outbox::default());
        let mut clients = Clients::default();
        let heartbeat =
            async |clients: &mut Clients, groups: &mut Groups, ms, member: &str, epoch, owned: Option<Vec<u32>>| {
                let request = Request::GroupHeartbeat(lotse_proto::GroupHeartbeatRequest {
                    tenant: lotse_proto::DEFAULT_TENANT.into(),
                    group_id: "g".into(),
                    member_id: member.into(),
                    member_epoch: epoch,
                    rebalance_timeout_ms: 100,
                    subscribed: (epoch == 0).then(|| vec![7]),
                    owned: owned.map(|p| vec![lotse_proto::TxnResource { resource_id: 7, partitions: p }]),
                    instance_id: None,
                    subscribed_pattern: None,
                });
                let header =
                    RequestHeader { api_key: ApiKey::GROUP_HEARTBEAT, api_version: 0, correlation_id: 1, flags: 0 };
                let view = view_at(ms);
                clients
                    .handle(
                        ClientRequest {
                            outbox: outbox.clone(),
                            header,
                            request,
                            principal: Principal::Anonymous,
                            mechanism: 0,
                            read_at_least: Vec::new(),
                            dialect: Dialect::Native,
                        },
                        &view,
                        groups,
                    )
                    .await
                    .unwrap();
                for _ in 0..3 {
                    groups.get_mut(&G).unwrap().process().await.unwrap();
                    clients.after_round(&view, groups).await.unwrap();
                }
                match &drain(&outbox, ApiKey::GROUP_HEARTBEAT).0[..] {
                    [Response::GroupHeartbeat(h)] => h.clone(),
                    other => panic!("expected one heartbeat answer, got {other:?}"),
                }
            };
        let a = heartbeat(&mut clients, &mut groups, 0, "", 0, None).await;
        assert_eq!(a.assignment.as_ref().map(|r| r[0].partitions.len()), Some(2), "alone, it gets both");
        let b = heartbeat(&mut clients, &mut groups, 10, "", 0, None).await;
        assert_eq!(b.assignment.as_ref().map(|r| r.len()), Some(0), "nothing free yet");
        // A learns that one partition is revoked, and keeps reading it.
        let a2 = heartbeat(&mut clients, &mut groups, 20, &a.member_id, a.member_epoch, Some(vec![0, 1])).await;
        assert_eq!(a2.assignment.as_ref().map(|r| r[0].partitions.len()), Some(1));
        // A releases the revoked partition, then tries to commit both.
        let kept = a2.assignment.as_ref().unwrap()[0].partitions.clone();
        heartbeat(&mut clients, &mut groups, 30, &a.member_id, a2.member_epoch, Some(kept.clone())).await;
        let released = 1 - kept[0];
        let commit = |member: &str, partitions: Vec<u32>| {
            Request::CommitOffsets(lotse_proto::CommitOffsetsRequest {
                tenant: lotse_proto::DEFAULT_TENANT.into(),
                group_id: "g".into(),
                member_id: member.into(),
                member_epoch: a2.member_epoch,
                resources: vec![lotse_proto::OffsetCommitResource {
                    resource_id: 7,
                    partitions: partitions
                        .into_iter()
                        .map(|p| lotse_proto::OffsetCommitPartition {
                            partition: p,
                            offset: 9,
                            leader_term: 0,
                            metadata: None,
                        })
                        .collect(),
                }],
            })
        };
        let view = view_at(40);
        for (member, parts, expect) in [
            (a.member_id.clone(), vec![kept[0], released], ErrorCode::FENCED_MEMBER_EPOCH),
            ("no-such-member".to_string(), vec![kept[0]], ErrorCode::UNKNOWN_MEMBER_ID),
        ] {
            let header = RequestHeader { api_key: ApiKey::COMMIT_OFFSETS, api_version: 0, correlation_id: 2, flags: 0 };
            let request = commit(&member, parts);
            clients
                .handle(
                    ClientRequest {
                        outbox: outbox.clone(),
                        header,
                        request,
                        principal: Principal::Anonymous,
                        mechanism: 0,
                        read_at_least: Vec::new(),
                        dialect: Dialect::Native,
                    },
                    &view,
                    &mut groups,
                )
                .await
                .unwrap();
            for _ in 0..3 {
                groups.get_mut(&G).unwrap().process().await.unwrap();
                clients.after_round(&view, &mut groups).await.unwrap();
            }
            let (r, _) = drain(&outbox, ApiKey::COMMIT_OFFSETS);
            let [Response::CommitOffsets(c)] = &r[..] else { panic!("expected one answer, got {r:?}") };
            let errors: Vec<ErrorCode> = c.resources[0].partitions.iter().map(|p| p.error).collect();
            assert!(errors.contains(&expect), "{member}: {errors:?}");
            assert!(groups[&G].coordinator().groups().offsets.is_empty(), "{member}: a refused commit wrote offsets");
        }
    });
}

/// A share group's members hold partitions, but a share group has no consumer offsets: a native `CommitOffsets` or
/// `AddOffsetsToTxn` naming a share member and the partitions it holds, which `ShareGroupDescribe` shows anyone who
/// may describe the group, is refused with `GROUP_NOT_FOUND` and writes nothing, as Kafka's requests are refused
/// (`ShareGroup.validateOffsetCommit`). Otherwise the offsets would stay under the group's key and come back as an
/// empty classic group's once the share group empties.
#[test]
fn native_offsets_for_a_share_group_are_refused_and_nothing_is_written() {
    use crate::groups::{GroupKind, GroupMeta, MemberMeta, group_change_record};
    Sim::new(36).run(|rt| async move {
        let mut groups = coordinator_at(&rt, crate::version::KAFKA_SINCE).await;
        let held: BTreeSet<(u64, u32)> = BTreeSet::from([(7, 0)]);
        let member = MemberMeta {
            epoch: 3,
            subscribed: BTreeSet::from([7]),
            target: held.clone(),
            assigned: held,
            topic_names: Some(BTreeSet::from(["orders".to_string()])),
            ..MemberMeta::default()
        };
        let share = GroupMeta { epoch: 2, kind: GroupKind::Share, members: BTreeMap::from([("s1".into(), member)]) };
        let r = groups.get_mut(&G).unwrap();
        r.propose_internal(group_change_record("g", None, &share, true).unwrap()).unwrap();
        for _ in 0..3 {
            r.process().await.unwrap();
        }
        assert_eq!(r.coordinator().groups().groups.get("g"), Some(&share));
        put_txn(&mut groups, &txn_meta(crate::coordinator::Phase::Ongoing)).await;
        let resources = vec![lotse_proto::OffsetCommitResource {
            resource_id: 7,
            partitions: vec![lotse_proto::OffsetCommitPartition {
                partition: 0,
                offset: 9,
                leader_term: 0,
                metadata: None,
            }],
        }];
        let commit = Request::CommitOffsets(lotse_proto::CommitOffsetsRequest {
            tenant: lotse_proto::DEFAULT_TENANT.into(),
            group_id: "g".into(),
            member_id: "s1".into(),
            member_epoch: 3,
            resources: resources.clone(),
        });
        let in_txn = Request::AddOffsetsToTxn(lotse_proto::AddOffsetsToTxnRequest {
            txn_id: "t".into(),
            tenant: lotse_proto::DEFAULT_TENANT.into(),
            producer_id: 42,
            producer_epoch: 5,
            group_id: "g".into(),
            member_id: "s1".into(),
            member_epoch: 3,
            resources,
        });
        let mut d = CoordDriver::new(&rt);
        for request in [commit, in_txn] {
            let errors: Vec<ErrorCode> = match d.ask(&mut groups, Some(request.clone())).await {
                Some(Response::CommitOffsets(c)) => {
                    c.resources.iter().flat_map(|r| &r.partitions).map(|p| p.error).collect()
                }
                other => panic!("{request:?}: {other:?}"),
            };
            assert_eq!(errors, vec![ErrorCode::GROUP_NOT_FOUND], "{request:?}");
        }
        let state = groups[&G].coordinator();
        assert!(state.groups().offsets.is_empty(), "a refused commit wrote offsets");
        assert!(state.get("t").unwrap().offsets.is_empty(), "the transaction took the offsets");
    });
}

/// A queue's limits through the admin requests: a dead-letter queue must be
/// another queue, a queue others dead-letter into cannot be deleted, and the
/// settings are described and changed like the ack timeout.
#[test]
fn the_node_list_is_answered_only_as_new_as_the_asking_node_knows_it() {
    // ADR 0105: a node that asks with the metadata index it has applied gets
    // an answer at least that new, or NOT_LEADER (a leader behind it, or one
    // deposed without knowing it). Without the index anything goes.
    Sim::new(9).run(|rt| async move {
        let cfg = Config::new(1, vec![1]);
        let r = Replica::open(rt.clone(), "m", cfg, Nothing, LogConfig::default()).await.unwrap();
        let mut groups: Groups = BTreeMap::from([(G, r)]);
        for _ in 0..40 {
            let replica = groups.get_mut(&G).unwrap();
            replica.raft().tick();
            replica.process().await.unwrap();
        }
        let applied = groups[&G].applied();
        assert!(applied > 0);
        let (addrs, voters) = (BTreeMap::new(), BTreeMap::new());
        let view = ClusterView {
            zones: &NO_ZONES,
            streams: &[],
            queues: &[],
            exchanges: &[],
            deleted: &NOTHING_DELETED,
            group_session: Duration::from_secs(1),
            group_heartbeat: Duration::from_millis(100),
            admin: AdminView {
                metadata: Some(G),
                nodes: &[1],
                configured_groups: 1,
                voters: &voters,
                ..AdminView::default()
            },
            client_addrs: &addrs,
            coordinator: None,
            node: NodeView::default(),
            now: rt.now(),
            unix_ms: 0,
            access: &OPEN,
            lagging: &NOT_LAGGING,
            current_voters: &NO_CURRENT,
            metadata_behind: false,
        };
        let mut clients = Clients::default();
        for (applied_at_least, expected) in
            [(None, ErrorCode::NONE), (Some(applied), ErrorCode::NONE), (Some(applied + 1), ErrorCode::NOT_LEADER)]
        {
            let request = Request::DescribeNodes(lotse_proto::DescribeNodesRequest { applied_at_least });
            let (outbox, key) = (Arc::new(Outbox::default()), request.api_key());
            let header = RequestHeader { api_key: key, api_version: 0, correlation_id: 1, flags: 0 };
            let req = ClientRequest {
                outbox: outbox.clone(),
                header,
                request,
                principal: Principal::Anonymous,
                mechanism: 0,
                read_at_least: Vec::new(),
                dialect: Dialect::Native,
            };
            clients.handle(req, &view, &mut groups).await.unwrap();
            match &drain(&outbox, key).0[..] {
                [Response::DescribeNodes(d)] => assert_eq!(d.error, expected, "{applied_at_least:?}"),
                other => panic!("expected one answer, got {other:?}"),
            }
        }
    });
}

#[test]
fn dead_letter_settings_are_created_described_changed_and_protect_their_queue() {
    Sim::new(9).run(|rt| async move {
        let cfg = Config::new(1, vec![1]);
        let r = Replica::open(rt.clone(), "m", cfg, Nothing, LogConfig::default()).await.unwrap();
        let mut groups: Groups = BTreeMap::from([(G, r)]);
        for _ in 0..40 {
            let replica = groups.get_mut(&G).unwrap();
            replica.raft().tick();
            replica.process().await.unwrap();
        }
        let addrs = BTreeMap::new();
        let voters = BTreeMap::new();
        let mut clients = Clients::default();
        let ask = async |clients: &mut Clients,
                         groups: &mut Groups,
                         queues: &[QueueConfig],
                         exchanges: &[Exchange],
                         requests: Vec<Request>| {
            let view = ClusterView {
                streams: &[],
                queues,
                exchanges,
                deleted: &NOTHING_DELETED,
                group_session: Duration::from_secs(1),
                group_heartbeat: Duration::from_millis(100),
                admin: AdminView {
                    metadata: Some(G),
                    nodes: &[1],
                    configured_groups: 1,
                    voters: &voters,
                    ..AdminView::default()
                },
                client_addrs: &addrs,
                zones: &NO_ZONES,
                coordinator: None,
                node: NodeView::default(),
                now: rt.now(),
                unix_ms: 0,
                access: &OPEN,
                lagging: &NOT_LAGGING,
                current_voters: &NO_CURRENT,
                metadata_behind: false,
            };
            let mut outboxes = Vec::new();
            for request in requests {
                let (outbox, key) = (Arc::new(Outbox::default()), request.api_key());
                let header = RequestHeader { api_key: key, api_version: 0, correlation_id: 1, flags: 0 };
                let req = ClientRequest {
                    outbox: outbox.clone(),
                    header,
                    request,
                    principal: Principal::Anonymous,
                    mechanism: 0,
                    read_at_least: Vec::new(),
                    dialect: Dialect::Native,
                };
                clients.handle(req, &view, groups).await.unwrap();
                outboxes.push((outbox, key));
            }
            for _ in 0..5 {
                groups.get_mut(&G).unwrap().process().await.unwrap();
                clients.after_round(&view, groups).await.unwrap();
            }
            outboxes
                .into_iter()
                .map(|(o, key)| match &drain(&o, key).0[..] {
                    [r] => r.clone(),
                    other => panic!("expected one answer, got {other:?}"),
                })
                .collect::<Vec<Response>>()
        };
        let create = |name: &str, dlq: Option<&str>, configs: Vec<(String, String)>| {
            Request::CreateQueue(lotse_proto::CreateQueueRequest {
                tenant: crate::DEFAULT_TENANT.into(),
                name: name.into(),
                priority_levels: 1,
                single_active: false,
                dlq: dlq.map(str::to_string),
                replication: 1,
                configs,
            })
        };
        let configured = |groups: &Groups, names: &[&str]| -> Vec<QueueConfig> {
            let state = groups[&G].metadata();
            names
                .iter()
                .map(|n| {
                    let q = &state.queues[&state.id_of(n).unwrap()];
                    QueueConfig {
                        name: q.name.clone(),
                        resource_id: q.resource_id,
                        group: q.group,
                        ack_timeout: QueueConfig::DEFAULT_ACK_TIMEOUT,
                        limits: Default::default(),
                        dead_letter: None,
                        single_active: false,
                        priority_levels: 0,
                        length: Default::default(),
                        resume_window: QueueConfig::DEFAULT_RESUME_WINDOW,
                    }
                })
                .collect()
        };
        let admin_error = |r: &Response| match r {
            Response::Admin(a) => a.error,
            other => panic!("{other:?}"),
        };
        let answers = ask(&mut clients, &mut groups, &[], &[], vec![create("dead", None, vec![])]).await;
        let [Response::Create(dead)] = &answers[..] else { panic!("{answers:?}") };
        assert_eq!(dead.error, ErrorCode::NONE);
        let queues = configured(&groups, &["dead"]);
        let settings = vec![("max.deliveries".to_string(), "3".to_string())];
        let answers = ask(
            &mut clients,
            &mut groups,
            &queues,
            &[],
            vec![
                create("bad", Some("nowhere"), vec![]),
                create("zero", None, vec![("max.deliveries".into(), "0".into())]),
                create("work", Some("dead"), settings),
            ],
        )
        .await;
        let [Response::Create(bad), Response::Create(zero), Response::Create(work)] = &answers[..] else {
            panic!("{answers:?}")
        };
        assert_eq!(
            (bad.error, zero.error, work.error),
            (ErrorCode::INVALID_REQUEST, ErrorCode::INVALID_REQUEST, ErrorCode::NONE)
        );
        let limits = groups[&G].metadata().queues[&work.resource_id].limits;
        assert_eq!((limits.max_deliveries, limits.message_ttl_ms, limits.dead_letter), (3, 0, dead.resource_id));
        let queues = configured(&groups, &["dead", "work"]);
        let alter = |set: &[(&str, &str)], delete: &[&str], id| {
            Request::AlterConfigs(lotse_proto::AlterConfigsRequest {
                resource_id: id,
                set: set.iter().map(|(k, v)| (k.to_string(), v.to_string())).collect(),
                delete: delete.iter().map(|k| k.to_string()).collect(),
            })
        };
        let answers = ask(
            &mut clients,
            &mut groups,
            &queues,
            &[],
            vec![
                alter(&[("dead.letter.queue", "work")], &[], work.resource_id),
                alter(&[("dead.letter.queue", "dead")], &[], dead.resource_id),
                alter(&[("message.ttl.ms", "1500")], &[], work.resource_id),
                Request::DeleteResource(lotse_proto::DeleteResourceRequest {
                    resource_id: dead.resource_id,
                    if_empty: false,
                }),
            ],
        )
        .await;
        let described = ask(
            &mut clients,
            &mut groups,
            &queues,
            &[],
            vec![Request::DescribeConfigs(lotse_proto::DescribeConfigsRequest {
                resource_ids: vec![work.resource_id],
            })],
        )
        .await;
        assert_eq!(admin_error(&answers[0]), ErrorCode::INVALID_REQUEST, "its own dead-letter queue");
        assert_eq!(admin_error(&answers[1]), ErrorCode::INVALID_REQUEST, "dead -> work -> dead is a loop");
        assert_eq!(admin_error(&answers[2]), ErrorCode::NONE);
        assert_eq!(admin_error(&answers[3]), ErrorCode::INVALID_REQUEST, "work dead-letters into it");
        let Response::DescribeConfigs(d) = &described[0] else { panic!("{:?}", described[0]) };
        let shown: Vec<(&str, &str)> =
            d.resources[0].configs.iter().map(|c| (c.key.as_str(), c.value.as_str())).collect();
        assert!(shown.contains(&("max.deliveries", "3")) && shown.contains(&("message.ttl.ms", "1500")));
        assert!(shown.contains(&("dead.letter.queue", "dead")), "{shown:?}");
    });
}

/// A bind or an alter admitted before a delete of its queue, and applied
/// after it, changed nothing: it must not be acknowledged. Two admitted in
/// the same round before the delete always land in that order, a history
/// the simulation meets too rarely.
#[test]
fn a_bind_or_alter_overtaken_by_a_delete_is_not_acknowledged() {
    Sim::new(8).run(|rt| async move {
        let cfg = Config::new(1, vec![1]);
        let r = Replica::open(rt.clone(), "m", cfg, Nothing, LogConfig::default()).await.unwrap();
        let mut groups: Groups = BTreeMap::from([(G, r)]);
        for _ in 0..40 {
            let replica = groups.get_mut(&G).unwrap();
            replica.raft().tick();
            replica.process().await.unwrap();
        }
        let addrs = BTreeMap::new();
        let voters = BTreeMap::new();
        let mut clients = Clients::default();
        let ask = async |clients: &mut Clients,
                         groups: &mut Groups,
                         queues: &[QueueConfig],
                         exchanges: &[Exchange],
                         requests: Vec<Request>| {
            let view = ClusterView {
                streams: &[],
                queues,
                exchanges,
                deleted: &NOTHING_DELETED,
                group_session: Duration::from_secs(1),
                group_heartbeat: Duration::from_millis(100),
                admin: AdminView {
                    metadata: Some(G),
                    nodes: &[1],
                    configured_groups: 1,
                    voters: &voters,
                    ..AdminView::default()
                },
                client_addrs: &addrs,
                zones: &NO_ZONES,
                coordinator: None,
                node: NodeView::default(),
                now: rt.now(),
                unix_ms: 0,
                access: &OPEN,
                lagging: &NOT_LAGGING,
                current_voters: &NO_CURRENT,
                metadata_behind: false,
            };
            let mut outboxes = Vec::new();
            for request in requests {
                let (outbox, key) = (Arc::new(Outbox::default()), request.api_key());
                let header = RequestHeader { api_key: key, api_version: 0, correlation_id: 1, flags: 0 };
                let req = ClientRequest {
                    outbox: outbox.clone(),
                    header,
                    request,
                    principal: Principal::Anonymous,
                    mechanism: 0,
                    read_at_least: Vec::new(),
                    dialect: Dialect::Native,
                };
                clients.handle(req, &view, groups).await.unwrap();
                outboxes.push((outbox, key));
            }
            for _ in 0..5 {
                groups.get_mut(&G).unwrap().process().await.unwrap();
                clients.after_round(&view, groups).await.unwrap();
            }
            outboxes
                .into_iter()
                .map(|(o, key)| match &drain(&o, key).0[..] {
                    [r] => r.clone(),
                    other => panic!("expected one answer, got {other:?}"),
                })
                .collect::<Vec<Response>>()
        };
        let created = ask(
            &mut clients,
            &mut groups,
            &[],
            &[],
            vec![
                Request::CreateQueue(lotse_proto::CreateQueueRequest {
                    tenant: crate::DEFAULT_TENANT.into(),
                    name: "q".into(),
                    priority_levels: 1,
                    single_active: false,
                    dlq: None,
                    replication: 1,
                    configs: vec![],
                }),
                Request::DeclareExchange(lotse_proto::DeclareExchangeRequest {
                    tenant: crate::DEFAULT_TENANT.into(),
                    name: "x".into(),
                    exchange_type: lotse_proto::exchange_type::FANOUT,
                    configs: vec![],
                }),
            ],
        )
        .await;
        let [Response::Create(q), Response::Create(x)] = &created[..] else { panic!("{created:?}") };
        assert_eq!((q.error, x.error), (ErrorCode::NONE, ErrorCode::NONE));
        let state = groups[&G].metadata().clone();
        let dq = &state.queues[&q.resource_id];
        let queues = [QueueConfig {
            name: "q".into(),
            resource_id: q.resource_id,
            group: dq.group,
            ack_timeout: QueueConfig::DEFAULT_ACK_TIMEOUT,
            limits: Default::default(),
            dead_letter: None,
            single_active: false,
            priority_levels: 0,
            length: Default::default(),
            resume_window: QueueConfig::DEFAULT_RESUME_WINDOW,
        }];
        let exchanges = [Exchange {
            name: "x".into(),
            resource_id: x.resource_id,
            kind: lotse_route::ExchangeKind::Fanout,
            bindings: vec![],
        }];
        let answers = ask(
            &mut clients,
            &mut groups,
            &queues,
            &exchanges,
            vec![
                Request::Bind(lotse_proto::BindRequest {
                    exchange_id: x.resource_id,
                    queue_id: q.resource_id,
                    binding_key: String::new(),
                    header_match: vec![],
                    match_all: true,
                }),
                Request::AlterConfigs(lotse_proto::AlterConfigsRequest {
                    resource_id: q.resource_id,
                    set: vec![("ack.timeout.ms".into(), "500".into())],
                    delete: vec![],
                }),
                Request::DeleteResource(lotse_proto::DeleteResourceRequest {
                    resource_id: q.resource_id,
                    if_empty: false,
                }),
            ],
        )
        .await;
        let [Response::Outcome(bind), Response::Admin(alter), Response::Admin(delete)] = &answers[..] else {
            panic!("{answers:?}")
        };
        assert_eq!(delete.error, ErrorCode::NONE, "the delete went through");
        assert_eq!(bind.error, ErrorCode::UNKNOWN_RESOURCE, "a bind to a queue deleted before it was acknowledged");
        assert_eq!(alter.error, ErrorCode::UNKNOWN_RESOURCE, "an alter of a deleted queue was acknowledged");
        let state = groups[&G].metadata();
        assert!(state.bindings.values().all(Vec::is_empty) && state.queues.is_empty());

        // A stream's retention: given at creation, changed key by key,
        // refused where it makes no sense, described with the defaults.
        let stream = |configs: Vec<(&str, &str)>| {
            Request::CreateStream(lotse_proto::CreateStreamRequest {
                tenant: crate::DEFAULT_TENANT.into(),
                name: "s".into(),
                partitions: 1,
                replication: 1,
                configs: configs.into_iter().map(|(k, v)| (k.into(), v.into())).collect(),
            })
        };
        let created = ask(&mut clients, &mut groups, &[], &[], vec![stream(vec![("retention.ms", "0")])]).await;
        let [Response::Create(c)] = &created[..] else { panic!("{created:?}") };
        assert_eq!(c.error, ErrorCode::INVALID_REQUEST, "no retention of 0 ms");
        let created = ask(&mut clients, &mut groups, &[], &[], vec![stream(vec![("retention.ms", "60000")])]).await;
        let [Response::Create(c)] = &created[..] else { panic!("{created:?}") };
        assert_eq!(c.error, ErrorCode::NONE);
        let alter = |set: Vec<(&str, &str)>, delete: Vec<&str>| {
            Request::AlterConfigs(lotse_proto::AlterConfigsRequest {
                resource_id: c.resource_id,
                set: set.into_iter().map(|(k, v)| (k.into(), v.into())).collect(),
                delete: delete.into_iter().map(String::from).collect(),
            })
        };
        let answers = ask(
            &mut clients,
            &mut groups,
            &[],
            &[],
            vec![
                alter(vec![("ack.timeout.ms", "5")], vec![]),
                alter(vec![("retention.bytes", "-2")], vec![]),
                alter(vec![("retention.bytes", "100")], vec!["retention.bytes"]),
                alter(vec![("retention.bytes", "4096")], vec![]),
                alter(vec![], vec!["retention.ms"]),
                alter(vec![("cleanup.policy", "shred")], vec![]),
                alter(vec![("delete.retention.ms", "-5")], vec![]),
                alter(vec![("cleanup.policy", "delete, compact"), ("delete.retention.ms", "0")], vec![]),
                Request::DescribeConfigs(lotse_proto::DescribeConfigsRequest { resource_ids: vec![c.resource_id] }),
            ],
        )
        .await;
        let [
            Response::Admin(other_key),
            Response::Admin(negative),
            Response::Admin(twice),
            Response::Admin(bytes),
            Response::Admin(reset),
            Response::Admin(unknown_policy),
            Response::Admin(negative_tombstones),
            Response::Admin(compact),
            Response::DescribeConfigs(described),
        ] = &answers[..]
        else {
            panic!("{answers:?}")
        };
        assert_eq!(
            (other_key.error, negative.error, twice.error, unknown_policy.error, negative_tombstones.error),
            (
                ErrorCode::INVALID_REQUEST,
                ErrorCode::INVALID_REQUEST,
                ErrorCode::INVALID_REQUEST,
                ErrorCode::INVALID_REQUEST,
                ErrorCode::INVALID_REQUEST
            )
        );
        assert_eq!((bytes.error, reset.error, compact.error), (ErrorCode::NONE, ErrorCode::NONE, ErrorCode::NONE));
        let settings = groups[&G].metadata().streams[&c.resource_id].settings;
        assert_eq!(
            settings,
            crate::metadata::StreamSettings {
                retention_bytes: Some(4096),
                cleanup: Some(crate::metadata::Cleanup::CompactDelete),
                delete_retention_ms: Some(0),
                ..Default::default()
            }
        );
        // The describe was answered before the changes applied; ask again.
        let _ = described;
        let answers = ask(
            &mut clients,
            &mut groups,
            &[],
            &[],
            vec![Request::DescribeConfigs(lotse_proto::DescribeConfigsRequest { resource_ids: vec![c.resource_id] })],
        )
        .await;
        let [Response::DescribeConfigs(d)] = &answers[..] else { panic!("{answers:?}") };
        let got: Vec<_> = d.resources[0].configs.iter().map(|e| (e.key.as_str(), e.value.as_str(), e.source)).collect();
        assert_eq!(
            got,
            [
                ("retention.ms", "-1", lotse_proto::config_source::DEFAULT),
                ("retention.bytes", "4096", lotse_proto::config_source::DYNAMIC),
                ("cleanup.policy", "compact,delete", lotse_proto::config_source::DYNAMIC),
                ("delete.retention.ms", "0", lotse_proto::config_source::DYNAMIC),
                ("replication.factor", "1", lotse_proto::config_source::DEFAULT),
                ("segment.ms", "3600000", lotse_proto::config_source::DEFAULT),
                // The batch limit every stream has (ADR 0150): no cluster
                // version here, so 1 MiB less Kafka's shorter header.
                ("max.message.bytes", "1048572", lotse_proto::config_source::DEFAULT),
                // And the voters it needs in sync: the leader alone.
                ("min.insync.replicas", "1", lotse_proto::config_source::DEFAULT)
            ]
        );

        // segment_ms_waits_for_0_2: a resource's own segment age is a new
        // format (ADR 0146), refused until the cluster version allows it.
        let segment = |id: u64, set: Vec<(&str, &str)>, delete: Vec<&str>| {
            Request::AlterConfigs(lotse_proto::AlterConfigsRequest {
                resource_id: id,
                set: set.into_iter().map(|(k, v)| (k.into(), v.into())).collect(),
                delete: delete.into_iter().map(String::from).collect(),
            })
        };
        let answers = ask(
            &mut clients,
            &mut groups,
            &[],
            &[],
            vec![segment(c.resource_id, vec![("segment.ms", "120000")], vec![])],
        )
        .await;
        let [Response::Admin(early)] = &answers[..] else { panic!("{answers:?}") };
        assert_eq!(early.error, ErrorCode::UNSUPPORTED_VERSION, "{early:?}");
        assert!(early.error_msg.as_deref().is_some_and(|m| m.contains("0.2")), "{early:?}");
        assert!(groups[&G].metadata().segment_ms.is_empty(), "nothing was written");
        {
            let replica = groups.get_mut(&G).unwrap();
            let version = crate::metadata::Change::SetClusterVersion { version: crate::version::SEGMENT_AGE_SINCE };
            replica.propose_internal(crate::metadata::record(&version)).unwrap();
            for _ in 0..3 {
                replica.process().await.unwrap();
            }
        }

        // segment_ms_is_set_altered_and_described: on its own, at least a
        // minute, reset to the node's default.
        let created = ask(
            &mut clients,
            &mut groups,
            &[],
            &[],
            vec![
                Request::CreateQueue(lotse_proto::CreateQueueRequest {
                    tenant: crate::DEFAULT_TENANT.into(),
                    name: "aged".into(),
                    priority_levels: 1,
                    single_active: false,
                    dlq: None,
                    replication: 1,
                    configs: vec![],
                }),
                stream(vec![("segment.ms", "120000")]),
            ],
        )
        .await;
        let [Response::Create(aq), Response::Create(at_create)] = &created[..] else { panic!("{created:?}") };
        assert_eq!(aq.error, ErrorCode::NONE);
        assert_eq!(at_create.error, ErrorCode::INVALID_REQUEST, "set with AlterConfigs after creating");
        assert!(at_create.error_msg.as_deref().is_some_and(|m| m.contains("AlterConfigs")), "{at_create:?}");
        let answers = ask(
            &mut clients,
            &mut groups,
            &[],
            &[],
            vec![
                segment(c.resource_id, vec![("segment.ms", "59999")], vec![]),
                segment(c.resource_id, vec![("segment.ms", "120000"), ("retention.ms", "5000")], vec![]),
                segment(c.resource_id, vec![("segment.ms", "120000")], vec![]),
                segment(aq.resource_id, vec![("segment.ms", "180000")], vec![]),
            ],
        )
        .await;
        let [Response::Admin(short), Response::Admin(mixed), Response::Admin(set), Response::Admin(on_queue)] =
            &answers[..]
        else {
            panic!("{answers:?}")
        };
        assert_eq!((short.error, mixed.error), (ErrorCode::INVALID_REQUEST, ErrorCode::INVALID_REQUEST));
        assert_eq!((set.error, on_queue.error), (ErrorCode::NONE, ErrorCode::NONE));
        assert_eq!(
            groups[&G].metadata().segment_ms,
            BTreeMap::from([(c.resource_id, 120_000), (aq.resource_id, 180_000)])
        );
        let describe =
            |ids: Vec<u64>| Request::DescribeConfigs(lotse_proto::DescribeConfigsRequest { resource_ids: ids });
        let answers =
            ask(&mut clients, &mut groups, &[], &[], vec![describe(vec![c.resource_id, aq.resource_id])]).await;
        let [Response::DescribeConfigs(d)] = &answers[..] else { panic!("{answers:?}") };
        let age = |i: usize| {
            let e = d.resources[i].configs.iter().find(|e| e.key == "segment.ms").expect("segment.ms described");
            (e.value.clone(), e.source)
        };
        assert_eq!(age(0), ("120000".to_string(), lotse_proto::config_source::DYNAMIC));
        assert_eq!(age(1), ("180000".to_string(), lotse_proto::config_source::DYNAMIC));
        let answers =
            ask(&mut clients, &mut groups, &[], &[], vec![segment(c.resource_id, vec![], vec!["segment.ms"])]).await;
        let [Response::Admin(reset)] = &answers[..] else { panic!("{answers:?}") };
        assert_eq!(reset.error, ErrorCode::NONE);
        let answers = ask(&mut clients, &mut groups, &[], &[], vec![describe(vec![c.resource_id])]).await;
        let [Response::DescribeConfigs(d)] = &answers[..] else { panic!("{answers:?}") };
        let e = d.resources[0].configs.iter().find(|e| e.key == "segment.ms").unwrap();
        assert_eq!((e.value.as_str(), e.source), ("3600000", lotse_proto::config_source::DEFAULT));
    });
}

/// A transactional batch is taken only once the coordinator has said that
/// its transaction is open and holds the partition (ADR 0057): until then
/// it waits, written nowhere; refused, it is never written; once a batch is
/// in, the transaction is open here and later batches need no question.
#[test]
fn a_transactional_batch_waits_for_the_coordinator() {
    Sim::new(4).run(|rt| async move {
        let mut r = single(&rt).await;
        lead(&mut r).await;
        let mut groups: Groups = BTreeMap::from([(G, r)]);
        let streams = [StreamConfig { name: "orders".into(), resource_id: 7, partitions: vec![G] }];
        let addrs = BTreeMap::new();
        let view = ClusterView {
            streams: &streams,
            queues: &[],
            exchanges: &[],
            deleted: &NOTHING_DELETED,
            group_session: Duration::from_secs(45),
            group_heartbeat: Duration::from_secs(5),
            admin: AdminView::default(),
            client_addrs: &addrs,
            zones: &NO_ZONES,
            coordinator: None,
            node: NodeView::default(),
            now: rt.now(),
            unix_ms: 0,
            access: &OPEN,
            lagging: &NOT_LAGGING,
            current_voters: &NO_CURRENT,
            metadata_behind: false,
        };
        let outbox = Arc::new(Outbox::default());
        let mut clients = Clients::default();
        let produce = |pid, epoch, seq, correlation_id| ClientRequest {
            outbox: outbox.clone(),
            header: RequestHeader { api_key: ApiKey::PRODUCE, api_version: 0, correlation_id, flags: 0 },
            request: Request::Produce(ProduceRequest {
                tenant: lotse_proto::DEFAULT_TENANT.into(),
                txn_id: Some("app".into()),
                timeout_ms: 60_000,
                resources: vec![ProduceResource {
                    resource_id: 7,
                    partitions: vec![ProducePartition { partition: 0, batch: transactional_batch(pid, epoch, seq) }],
                }],
            }),
            principal: Principal::Anonymous,
            mechanism: 0,
            read_at_least: Vec::new(),
            dialect: Dialect::Native,
        };
        let last = groups[&G].raft_ref().last_index();

        // Two batches of producer 5 at epoch 1: one question.
        clients.handle(produce(5, 1, 0, 1), &view, &mut groups).await.unwrap();
        clients.handle(produce(5, 1, 0, 2), &view, &mut groups).await.unwrap();
        let jobs = clients.take_verify_jobs();
        assert_eq!(jobs.len(), 1, "one question per partition, producer and epoch");
        let job = &jobs[0];
        assert_eq!((job.request.txn_id.as_str(), job.request.producer_id, job.request.producer_epoch), ("app", 5, 1));
        assert_eq!((job.request.resource_id, job.request.partition), (7, 0));
        assert!(answers(&outbox).is_empty(), "held, not answered");
        assert_eq!(groups[&G].raft_ref().last_index(), last, "and not written");

        // The coordinator knows of no such transaction: both refused.
        clients.verified(job.key, ErrorCode::INVALID_TXN_STATE, &view, &mut groups);
        let got = answers(&outbox);
        assert_eq!(got.len(), 2);
        for a in got {
            let Response::Produce(p) = a else { panic!("{a:?}") };
            assert_eq!(p.resources[0].partitions[0].error, ErrorCode::INVALID_TXN_STATE);
        }
        assert_eq!(groups[&G].raft_ref().last_index(), last, "nothing written");
        assert!(groups[&G].opens_txn(&transactional_batch(5, 1, 0)).is_some(), "no transaction open");

        // Asked again and confirmed: written.
        clients.handle(produce(5, 1, 0, 3), &view, &mut groups).await.unwrap();
        let jobs = clients.take_verify_jobs();
        assert_eq!(jobs.len(), 1, "asked again after the refusal");
        clients.verified(jobs[0].key, ErrorCode::NONE, &view, &mut groups);
        assert_eq!(groups[&G].raft_ref().last_index(), last + 1, "written once confirmed");
        assert!(groups[&G].opens_txn(&transactional_batch(5, 1, 1)).is_none(), "the transaction is open here now");
        clients.handle(produce(5, 1, 1, 4), &view, &mut groups).await.unwrap();
        assert!(clients.take_verify_jobs().is_empty(), "later batches need no question");
        assert_eq!(groups[&G].raft_ref().last_index(), last + 2);
    });
}

#[test]
fn the_coordinator_confirms_only_an_open_transaction_with_the_partition() {
    use crate::coordinator::{Phase, TxnMeta};
    use coord::verdict;
    let meta = TxnMeta {
        producer_id: 5,
        epoch: 2,
        phase: Phase::Ongoing,
        timeout_ms: 60_000,
        partitions: BTreeSet::from([(7, 0)]),
        offsets: BTreeMap::new(),
        same_epoch: false,
        decisions: 0,
        prev_producer_id: 0,
        last_epoch: None,
        offset_groups: None,
    };
    let ask = |producer_id, producer_epoch, partition| lotse_proto::VerifyTxnRequest {
        tenant: lotse_proto::DEFAULT_TENANT.into(),
        txn_id: "app".into(),
        producer_id,
        producer_epoch,
        resource_id: 7,
        partition,
        add: false,
    };
    assert_eq!(verdict(Some(&meta), false, &ask(5, 2, 0)), ErrorCode::NONE);
    assert_eq!(verdict(None, false, &ask(5, 2, 0)), ErrorCode::INVALID_TXN_STATE, "an unknown transactional id");
    assert_eq!(verdict(Some(&meta), false, &ask(5, 2, 1)), ErrorCode::INVALID_TXN_STATE, "a partition never added");
    assert_eq!(verdict(Some(&meta), false, &ask(5, 1, 0)), ErrorCode::PRODUCER_FENCED, "an older epoch");
    assert_eq!(verdict(Some(&meta), false, &ask(6, 2, 0)), ErrorCode::PRODUCER_FENCED, "another producer");
    assert_eq!(
        verdict(Some(&meta), true, &ask(5, 2, 0)),
        ErrorCode::CONCURRENT_TRANSACTIONS,
        "while a change is written"
    );
    let ended = TxnMeta { phase: Phase::PrepareCommit, ..meta.clone() };
    assert_eq!(verdict(Some(&ended), false, &ask(5, 2, 0)), ErrorCode::INVALID_TXN_STATE, "ending");
    let empty = TxnMeta { phase: Phase::Empty, partitions: BTreeSet::new(), ..meta };
    assert_eq!(verdict(Some(&empty), false, &ask(5, 2, 0)), ErrorCode::INVALID_TXN_STATE, "none open");
}

/// A compressed batch is decoded once when it is produced (ADR 0058): one
/// whose block does not decode is refused and never written; a good one is
/// written as it came, still compressed.
#[test]
fn a_compressed_batch_that_does_not_decode_is_never_written() {
    Sim::new(5).run(|rt| async move {
        let mut r = single(&rt).await;
        lead(&mut r).await;
        let mut options = BatchOptions::default();
        options.attributes.compression = lotse_record::Compression::Zstd;
        let mut b = BatchBuilder::new(options);
        for _ in 0..50 {
            b.push(0, None, Some(b"compressible, compressible"), &[]);
        }
        let good = b.finish().unwrap();
        // Damage the compressed block, then fix the checksum as a careless
        // producer would have computed it.
        let mut bad = bytes::BytesMut::from(&good[..]);
        let mid = lotse_record::HEADER_LEN + (bad.len() - lotse_record::HEADER_LEN) / 2;
        bad[mid] ^= 0xff;
        bad[lotse_record::HEADER_LEN] ^= 0xff;
        let crc = crc32c::crc32c(&bad[25..]);
        bad[21..25].copy_from_slice(&crc.to_le_bytes());
        let bad = bad.freeze();
        assert!(Batch::parse(&bad).is_ok(), "header and checksum are fine");
        let last = r.raft_ref().last_index();
        assert!(matches!(r.propose(bad), Err(ProposeError::Invalid(_))), "refused");
        assert_eq!(r.raft_ref().last_index(), last, "and not written");
        let p = r.propose(good.clone()).expect("a good compressed batch");
        r.process().await.unwrap();
        let stored = r.log().read(p.first, 1 << 20).await.unwrap();
        let (batch, _) = Batch::parse(&stored).unwrap();
        assert_eq!(batch.attributes().compression, lotse_record::Compression::Zstd, "stored compressed");
        assert_eq!(batch.records().unwrap().len(), 50);
    });
}

/// A gzip block is one member with nothing after it (ADR 0162): one with a
/// second member, or other bytes after the first, is refused like a block
/// that does not decode and never written, since the SDKs would read the
/// second member or refuse the rest; the same records in one member are
/// taken.
#[test]
fn a_gzip_batch_with_bytes_after_its_member_is_never_written() {
    Sim::new(5).run(|rt| async move {
        let mut r = single(&rt).await;
        lead(&mut r).await;
        let mut options = BatchOptions::default();
        options.attributes.compression = lotse_record::Compression::Gzip;
        let mut b = BatchBuilder::new(options);
        for _ in 0..3 {
            b.push(0, None, Some(b"one member"), &[]);
        }
        let good = b.finish().unwrap();
        // The gzip member of nothing: header, an empty final deflate block,
        // CRC 0 and length 0.
        let empty_member: &[u8] = b"\x1f\x8b\x08\0\0\0\0\0\0\xff\x03\0\0\0\0\0\0\0\0\0";
        let last = r.raft_ref().last_index();
        for after in [empty_member, b"\0"] {
            let mut bad = bytes::BytesMut::from(&good[..]);
            bad.extend_from_slice(after);
            let len = (bad.len() - lotse_record::LEN_PREFIX) as u32;
            bad[8..12].copy_from_slice(&len.to_le_bytes());
            let crc = crc32c::crc32c(&bad[25..]);
            bad[21..25].copy_from_slice(&crc.to_le_bytes());
            let bad = bad.freeze();
            let (parsed, _) = Batch::parse(&bad).expect("header and checksum are fine");
            assert_eq!(parsed.records().unwrap().len(), 3, "a reader would see the first member");
            assert!(matches!(r.propose(bad), Err(ProposeError::Invalid(_))), "{after:?} after the member is refused");
            assert_eq!(r.raft_ref().last_index(), last, "and not written");
        }
        r.propose(good).expect("one member");
    });
}

/// An uncompressed batch whose header claims other records than its block
/// holds is refused like a block that does not decode, and never written.
#[test]
fn a_native_produce_with_a_wrong_record_count_is_refused_and_nothing_is_written() {
    Sim::new(5).run(|rt| async move {
        let mut r = single(&rt).await;
        lead(&mut r).await;
        let mut b = BatchBuilder::new(BatchOptions::default());
        for _ in 0..3 {
            b.push(0, None, Some(b"x"), &[]);
        }
        let good = b.finish().unwrap();
        let last = r.raft_ref().last_index();
        for claimed in [2u32, 4] {
            let mut bad = bytes::BytesMut::from(&good[..]);
            bad[61..65].copy_from_slice(&claimed.to_le_bytes());
            bad[27..31].copy_from_slice(&(claimed - 1).to_le_bytes());
            let crc = crc32c::crc32c(&bad[25..]);
            bad[21..25].copy_from_slice(&crc.to_le_bytes());
            let bad = bad.freeze();
            assert!(Batch::parse(&bad).is_ok(), "header and checksum are fine");
            assert!(matches!(r.propose(bad), Err(ProposeError::Invalid(_))), "claiming {claimed} is refused");
            assert_eq!(r.raft_ref().last_index(), last, "and not written");
        }
        r.propose(good).expect("the honest batch");
    });
}

fn timed_batch(ts: i64, records: u32) -> Bytes {
    let mut b = BatchBuilder::new(BatchOptions::default());
    for i in 0..records {
        b.push(ts + i64::from(i), None, Some(b"at a time"), &[]);
    }
    b.finish().unwrap()
}

/// `ListOffsets` (ADR 0059): the log start, the end a reader sees (the high
/// watermark, or the last stable offset for read_committed), and the first
/// data batch with a record at or after a time, over several segments.
#[test]
fn offsets_are_listed_at_both_ends_and_by_time() {
    // Small segments, so that a lookup skips some; one segment, so that a
    // read returns batches past the end.
    for (seed, segment_bytes) in [(6, 300), (7, LogConfig::default().segment_bytes)] {
        list_offsets_with(seed, segment_bytes);
    }
}

fn list_offsets_with(seed: u64, segment_bytes: u64) {
    Sim::new(seed).run(move |rt| async move {
        let cfg = Config { pre_vote: false, ..Config::new(1, vec![1]) };
        let log = LogConfig { segment_bytes, index_interval_bytes: 64 };
        let mut r = Replica::open(rt.clone(), "g", cfg, Nothing, log).await.unwrap();
        lead(&mut r).await;
        // Batches at 100, 200, ... 800 ms, two records each; then an open
        // transaction at 900 ms.
        let mut firsts = Vec::new();
        for i in 1..=8 {
            let p = r.propose(timed_batch(i * 100, 2)).unwrap();
            firsts.push(p.first - 1);
            for _ in 0..3 {
                r.process().await.unwrap();
            }
        }
        let mut txn = bytes::BytesMut::from(&timed_batch(900, 1)[..]);
        lotse_record::set_producer(&mut txn, 5, 0, 0).unwrap();
        lotse_record::set_transactional(&mut txn, true).unwrap();
        let open = r.propose(txn.freeze()).unwrap().first - 1;
        for _ in 0..3 {
            r.process().await.unwrap();
        }
        assert!(segment_bytes > 1000 || r.log().segment_count() > 2, "the batches span segments");
        let hw = r.raft_ref().commit();
        assert!(hw > open, "everything committed");

        let mut groups: Groups = BTreeMap::from([(G, r)]);
        let streams = [StreamConfig { name: "orders".into(), resource_id: 7, partitions: vec![G] }];
        let addrs = BTreeMap::new();
        let view = ClusterView {
            streams: &streams,
            queues: &[],
            exchanges: &[],
            deleted: &NOTHING_DELETED,
            group_session: Duration::from_secs(45),
            group_heartbeat: Duration::from_secs(5),
            admin: AdminView::default(),
            client_addrs: &addrs,
            zones: &NO_ZONES,
            coordinator: None,
            node: NodeView::default(),
            now: rt.now(),
            unix_ms: 0,
            access: &OPEN,
            lagging: &NOT_LAGGING,
            current_voters: &NO_CURRENT,
            metadata_behind: false,
        };
        let mut clients = Clients::default();
        let outbox = Arc::new(Outbox::default());
        let mut ask = async |isolation, timestamp| {
            let req = Request::ListOffsets(lotse_proto::ListOffsetsRequest {
                isolation,
                resources: vec![lotse_proto::ListOffsetsResource {
                    resource_id: 7,
                    partitions: vec![lotse_proto::ListOffsetsPartition { partition: 0, timestamp }],
                }],
                allow_follower: false,
            });
            let header = RequestHeader { api_key: ApiKey::LIST_OFFSETS, api_version: 0, correlation_id: 1, flags: 0 };
            let req = ClientRequest {
                outbox: outbox.clone(),
                header,
                request: req,
                principal: Principal::Anonymous,
                mechanism: 0,
                read_at_least: Vec::new(),
                dialect: Dialect::Native,
            };
            clients.handle(req, &view, &mut groups).await.unwrap();
            let frame = outbox.queue.lock().unwrap().pop_front().expect("answered at once");
            let Response::ListOffsets(r) = lotse_proto::decode_response(frame, ApiKey::LIST_OFFSETS).unwrap().1 else {
                panic!()
            };
            let p = r.resources[0].partitions[0];
            assert_eq!(p.error, ErrorCode::NONE);
            (p.offset, p.timestamp)
        };
        use lotse_proto::{isolation::COMMITTED, isolation::UNCOMMITTED, list_offsets::*};
        assert_eq!(ask(COMMITTED, EARLIEST).await, (0, -1), "the log start");
        assert_eq!(ask(UNCOMMITTED, LATEST).await, (hw, -1), "the high watermark");
        assert_eq!(ask(COMMITTED, LATEST).await, (open, -1), "read_committed stops before the open transaction");
        assert_eq!(ask(COMMITTED, 0).await, (firsts[0], 101), "before everything: the first batch");
        assert_eq!(ask(COMMITTED, 150).await, (firsts[1], 201), "the first batch with a record at or after");
        assert_eq!(ask(COMMITTED, 201).await, (firsts[1], 201), "a batch whose newest record is at the time");
        assert_eq!(ask(COMMITTED, 202).await, (firsts[2], 301));
        assert_eq!(ask(COMMITTED, 801).await, (firsts[7], 801), "in the last segment");
        assert_eq!(ask(COMMITTED, 850).await, (open, -1), "after everything committed: the end");
        assert_eq!(ask(UNCOMMITTED, 850).await, (open, 900), "read_uncommitted sees the open transaction");
        assert_eq!(ask(UNCOMMITTED, 5_000).await, (hw, -1), "after everything: the end");
    });
}

/// A tenant created again under its name is a new incarnation (ADR 0069):
/// its ids are new keys, and the coordinator leader forgets the old
/// incarnation's, except a transaction still running.
#[test]
fn the_coordinator_forgets_the_ids_of_a_tenant_incarnation_that_is_gone() {
    Sim::new(5).run(|rt| async move {
        let mut r = single(&rt).await;
        lead(&mut r).await;
        let mut groups: Groups = BTreeMap::from([(G, r)]);
        let streams = [StreamConfig { name: "orders".into(), resource_id: 7, partitions: vec![G] }];
        let addrs = BTreeMap::new();
        let mut state = crate::metadata::MetadataState::default();
        state.tenants.extend(["acme".to_string(), "keep".to_string()]);
        let before = crate::access::Access::build(&crate::AuthConfig::none(), &[], &state);
        // acme deleted and created again at index 41; keep untouched.
        state.incarnations.insert("acme".into(), 41);
        let after = crate::access::Access::build(&crate::AuthConfig::none(), &[], &state);
        let mut clients = Clients::default();
        let outbox = Arc::new(Outbox::default());
        let mut id = 0;
        let mut ask = async |clients: &mut Clients, groups: &mut Groups, now, access, request: Request| {
            id += 1;
            let view = ClusterView {
                streams: &streams,
                queues: &[],
                exchanges: &[],
                deleted: &NOTHING_DELETED,
                group_session: Duration::from_secs(45),
                group_heartbeat: Duration::from_secs(5),
                admin: AdminView::default(),
                client_addrs: &addrs,
                zones: &NO_ZONES,
                coordinator: Some(G),
                node: NodeView::default(),
                now,
                unix_ms: 0,
                access,
                lagging: &NOT_LAGGING,
                current_voters: &NO_CURRENT,
                metadata_behind: false,
            };
            let header = RequestHeader { api_key: request.api_key(), api_version: 0, correlation_id: id, flags: 0 };
            let api_key = request.api_key();
            let req = ClientRequest {
                outbox: outbox.clone(),
                header,
                request,
                principal: Principal::Anonymous,
                mechanism: 0,
                read_at_least: Vec::new(),
                dialect: Dialect::Native,
            };
            clients.handle(req, &view, groups).await.unwrap();
            for _ in 0..3 {
                groups.get_mut(&G).unwrap().process().await.unwrap();
                clients.after_round(&view, groups).await.unwrap();
            }
            let frame = outbox.queue.lock().unwrap().pop_front().expect("answered");
            lotse_proto::decode_response(frame, api_key).unwrap().1
        };
        let init = |tenant: &str, txn: &str| {
            Request::InitProducer(lotse_proto::InitProducerRequest {
                tenant: tenant.into(),
                txn_id: Some(txn.into()),
                txn_timeout_ms: 60_000,
            })
        };
        let now = rt.now();
        let Response::InitProducer(t) = ask(&mut clients, &mut groups, now, &before, init("acme", "t")).await else {
            panic!()
        };
        let Response::InitProducer(u) = ask(&mut clients, &mut groups, now, &before, init("acme", "u")).await else {
            panic!()
        };
        let add = Request::AddPartitionsToTxn(lotse_proto::AddPartitionsToTxnRequest {
            tenant: "acme".into(),
            txn_id: "u".into(),
            producer_id: u.producer_id,
            producer_epoch: u.producer_epoch,
            resources: vec![lotse_proto::TxnResource { resource_id: 7, partitions: vec![0] }],
        });
        let Response::AddPartitionsToTxn(a) = ask(&mut clients, &mut groups, now, &before, add).await else { panic!() };
        assert_eq!(a.resources[0].partitions[0].error, ErrorCode::NONE, "u's transaction runs");
        let Response::InitProducer(_) = ask(&mut clients, &mut groups, now, &before, init("keep", "k")).await else {
            panic!()
        };
        let keys = |groups: &Groups| -> BTreeSet<String> {
            groups[&G].coordinator().keys().into_iter().map(String::from).collect()
        };
        assert_eq!(keys(&groups), BTreeSet::from(["acme\0t".into(), "acme\0u".into(), "keep\0k".into()]));

        // Once the node knows acme's new incarnation, the old one's idle id
        // goes; the running transaction and the other tenant's id stay.
        let later = now + Duration::from_secs(2);
        let view = ClusterView {
            streams: &streams,
            queues: &[],
            exchanges: &[],
            deleted: &NOTHING_DELETED,
            group_session: Duration::from_secs(45),
            group_heartbeat: Duration::from_secs(5),
            admin: AdminView::default(),
            client_addrs: &addrs,
            zones: &NO_ZONES,
            coordinator: Some(G),
            node: NodeView::default(),
            now: later,
            unix_ms: 0,
            access: &after,
            lagging: &NOT_LAGGING,
            current_voters: &NO_CURRENT,
            metadata_behind: false,
        };
        for _ in 0..3 {
            clients.after_round(&view, &mut groups).await.unwrap();
            groups.get_mut(&G).unwrap().process().await.unwrap();
        }
        assert_eq!(keys(&groups), BTreeSet::from(["acme\0u".into(), "keep\0k".into()]));

        // The same id in the new incarnation is a new transactional id.
        let Response::InitProducer(t2) = ask(&mut clients, &mut groups, later, &after, init("acme", "t")).await else {
            panic!()
        };
        assert_eq!(t2.error, ErrorCode::NONE);
        assert_ne!(t2.producer_id, t.producer_id, "not the old incarnation's producer");
        assert_eq!(t2.producer_epoch, 0);
        assert!(keys(&groups).contains(&crate::client::ids::key("acme", 41, "t")));
    });
}

/// Static membership (ADR 0072): a member with an instance id that leaves
/// keeps its place, the next instance with that id takes it over with its
/// partitions and no rebalance, the earlier instance is fenced, and the
/// session timeout still removes a place nobody comes back to.
#[test]
fn a_member_with_an_instance_id_comes_back_to_its_partitions() {
    Sim::new(8).run(|rt| async move {
        let cfg = Config::new(1, vec![1]);
        let r = Replica::open(rt.clone(), "c", cfg, Nothing, LogConfig::default()).await.unwrap();
        let mut groups: Groups = BTreeMap::from([(G, r)]);
        let replica = groups.get_mut(&G).unwrap();
        for _ in 0..40 {
            replica.raft().tick();
            replica.process().await.unwrap();
        }
        let streams = [StreamConfig { name: "in".into(), resource_id: 7, partitions: vec![2, 3] }];
        let addrs = BTreeMap::new();
        let start = rt.now();
        let view_at = |ms: u64| ClusterView {
            streams: &streams,
            queues: &[],
            exchanges: &[],
            deleted: &NOTHING_DELETED,
            group_session: Duration::from_secs(1),
            group_heartbeat: Duration::from_millis(100),
            admin: AdminView::default(),
            client_addrs: &addrs,
            zones: &NO_ZONES,
            coordinator: Some(G),
            node: NodeView::default(),
            now: start + Duration::from_millis(ms),
            unix_ms: 0,
            access: &OPEN,
            lagging: &NOT_LAGGING,
            current_voters: &NO_CURRENT,
            metadata_behind: false,
        };
        let outbox = Arc::new(Outbox::default());
        let mut clients = Clients::default();
        let heartbeat =
            async |clients: &mut Clients, groups: &mut Groups, ms, member: &str, epoch, instance: Option<&str>| {
                let request = Request::GroupHeartbeat(lotse_proto::GroupHeartbeatRequest {
                    tenant: lotse_proto::DEFAULT_TENANT.into(),
                    group_id: "g".into(),
                    member_id: member.into(),
                    member_epoch: epoch,
                    rebalance_timeout_ms: 100,
                    subscribed: (epoch == 0).then(|| vec![7]),
                    owned: None,
                    instance_id: instance.map(String::from),
                    subscribed_pattern: None,
                });
                let header =
                    RequestHeader { api_key: ApiKey::GROUP_HEARTBEAT, api_version: 0, correlation_id: 1, flags: 0 };
                let view = view_at(ms);
                let req = ClientRequest {
                    outbox: outbox.clone(),
                    header,
                    request,
                    principal: Principal::Anonymous,
                    mechanism: 0,
                    read_at_least: Vec::new(),
                    dialect: Dialect::Native,
                };
                clients.handle(req, &view, groups).await.unwrap();
                for _ in 0..3 {
                    groups.get_mut(&G).unwrap().process().await.unwrap();
                    clients.after_round(&view, groups).await.unwrap();
                }
                match &drain(&outbox, ApiKey::GROUP_HEARTBEAT).0[..] {
                    [Response::GroupHeartbeat(h)] => h.clone(),
                    other => panic!("expected one heartbeat answer, got {other:?}"),
                }
            };
        let group = |groups: &Groups| groups[&G].coordinator().groups().groups.get("g").cloned().unwrap_or_default();
        let a = heartbeat(&mut clients, &mut groups, 0, "", 0, Some("w1")).await;
        assert_eq!(a.assignment.as_ref().map(|r| r[0].partitions.len()), Some(2));
        let epoch = group(&groups).epoch;

        // It leaves: its place stays.
        let left = heartbeat(&mut clients, &mut groups, 10, &a.member_id, -1, Some("w1")).await;
        assert_eq!((left.error, left.member_epoch), (ErrorCode::NONE, -1));
        assert!(group(&groups).members.contains_key(&a.member_id), "a static member keeps its place");

        // It comes back under the same instance id: its partitions at once,
        // nothing rebalanced.
        let back = heartbeat(&mut clients, &mut groups, 20, "", 0, Some("w1")).await;
        assert_eq!(back.error, ErrorCode::NONE);
        assert_ne!(back.member_id, a.member_id, "a new member id fences the old one");
        assert_eq!(back.assignment.as_ref().map(|r| r[0].partitions.len()), Some(2), "its partitions at once");
        let g = group(&groups);
        assert_eq!(g.epoch, epoch, "no rebalance");
        assert_eq!(g.members.keys().cloned().collect::<Vec<_>>(), vec![back.member_id.clone()]);
        assert_eq!(g.members[&back.member_id].instance_id.as_deref(), Some("w1"));
        // Survives a snapshot.
        let mut restored = crate::coordinator::CoordinatorState::default();
        restored.restore(&groups[&G].coordinator().encode()).unwrap();
        assert_eq!(restored.groups().groups.get("g"), Some(&g));

        // The earlier instance is fenced and may not join back in.
        let old = heartbeat(&mut clients, &mut groups, 30, &a.member_id, a.member_epoch, Some("w1")).await;
        assert_eq!(old.error, ErrorCode::FENCED_INSTANCE_ID);

        // A member without an instance id that leaves is gone at once.
        let plain = heartbeat(&mut clients, &mut groups, 40, "", 0, None).await;
        heartbeat(&mut clients, &mut groups, 50, &plain.member_id, -1, None).await;
        assert!(!group(&groups).members.contains_key(&plain.member_id));

        // Nobody comes back: the session timeout removes the place.
        let view = view_at(1_200);
        for _ in 0..3 {
            clients.after_round(&view, &mut groups).await.unwrap();
            groups.get_mut(&G).unwrap().process().await.unwrap();
        }
        assert!(group(&groups).members.is_empty(), "{:?}", group(&groups));
    });
}

/// A member that joins naming a stream this coordinator node has not applied
/// yet keeps that subscription: the client names its streams only when it
/// joins, so once the node knows the stream (its creation applied), the
/// member's next heartbeat brings it the partitions.
#[test]
fn a_subscription_to_a_stream_the_coordinator_has_not_applied_yet_is_kept() {
    Sim::new(9).run(|rt| async move {
        let cfg = Config::new(1, vec![1]);
        let r = Replica::open(rt.clone(), "c", cfg, Nothing, LogConfig::default()).await.unwrap();
        let mut groups: Groups = BTreeMap::from([(G, r)]);
        let replica = groups.get_mut(&G).unwrap();
        for _ in 0..40 {
            replica.raft().tick();
            replica.process().await.unwrap();
        }
        let streams = [StreamConfig { name: "in".into(), resource_id: 7, partitions: vec![2, 3] }];
        let addrs = BTreeMap::new();
        let start = rt.now();
        let outbox = Arc::new(Outbox::default());
        let mut clients = Clients::default();
        let heartbeat =
            async |clients: &mut Clients, groups: &mut Groups, known: bool, ms: u64, member: &str, epoch| {
                let view = ClusterView {
                    streams: if known { &streams } else { &[] },
                    queues: &[],
                    exchanges: &[],
                    deleted: &NOTHING_DELETED,
                    group_session: Duration::from_secs(10),
                    group_heartbeat: Duration::from_millis(100),
                    admin: AdminView::default(),
                    client_addrs: &addrs,
                    zones: &NO_ZONES,
                    coordinator: Some(G),
                    node: NodeView::default(),
                    now: start + Duration::from_millis(ms),
                    unix_ms: 0,
                    access: &OPEN,
                    lagging: &NOT_LAGGING,
                    current_voters: &NO_CURRENT,
                    metadata_behind: false,
                };
                let request = Request::GroupHeartbeat(lotse_proto::GroupHeartbeatRequest {
                    tenant: lotse_proto::DEFAULT_TENANT.into(),
                    group_id: "g".into(),
                    member_id: member.into(),
                    member_epoch: epoch,
                    rebalance_timeout_ms: 100,
                    subscribed: (epoch == 0).then(|| vec![7]),
                    owned: None,
                    instance_id: None,
                    subscribed_pattern: None,
                });
                let header =
                    RequestHeader { api_key: ApiKey::GROUP_HEARTBEAT, api_version: 0, correlation_id: 1, flags: 0 };
                let req = ClientRequest {
                    outbox: outbox.clone(),
                    header,
                    request,
                    principal: Principal::Anonymous,
                    mechanism: 0,
                    read_at_least: Vec::new(),
                    dialect: Dialect::Native,
                };
                clients.handle(req, &view, groups).await.unwrap();
                for _ in 0..3 {
                    groups.get_mut(&G).unwrap().process().await.unwrap();
                    clients.after_round(&view, groups).await.unwrap();
                }
                match &drain(&outbox, ApiKey::GROUP_HEARTBEAT).0[..] {
                    [Response::GroupHeartbeat(h)] => h.clone(),
                    other => panic!("expected one heartbeat answer, got {other:?}"),
                }
            };
        let a = heartbeat(&mut clients, &mut groups, false, 0, "", 0).await;
        assert_eq!(a.error, ErrorCode::NONE);
        assert!(a.assignment.iter().flatten().all(|r| r.partitions.is_empty()), "nothing to read yet");
        // The node applies the stream's creation; the member sends no
        // subscription again, and still gets the partitions.
        let b = heartbeat(&mut clients, &mut groups, true, 100, &a.member_id, a.member_epoch).await;
        assert_eq!(b.error, ErrorCode::NONE);
        let r = b.assignment.expect("a new assignment");
        assert_eq!(r.iter().map(|x| x.partitions.len()).sum::<usize>(), 2, "{r:?}");
    });
}

/// A transactional ack (ADR 0075) waits for the coordinator when its producer
/// has no transaction open in the queue, is refused at an epoch older than
/// one the queue has seen, and is answered `MESSAGE_NOT_HELD` when the log
/// settled the message before the ack could hold it.
#[test]
fn a_transactional_ack_is_verified_fenced_and_checked_against_the_log() {
    Sim::new(7).run(|rt| async move {
        let options = crate::ReplicaOptions { queue: true, ..crate::ReplicaOptions::default() };
        let cfg = Config::new(1, vec![1]);
        let r = Replica::open_with(rt.clone(), "q", cfg, Nothing, LogConfig::default(), options).await.unwrap();
        let mut groups: Groups = BTreeMap::from([(G, r)]);
        let replica = groups.get_mut(&G).unwrap();
        for _ in 0..40 {
            replica.raft().tick();
            replica.process().await.unwrap();
        }
        let queues = [QueueConfig::new("jobs", 7, G)];
        let addrs = BTreeMap::new();
        let view = ClusterView {
            streams: &[],
            queues: &queues,
            exchanges: &[],
            deleted: &NOTHING_DELETED,
            group_session: Duration::from_secs(45),
            group_heartbeat: Duration::from_secs(5),
            admin: AdminView::default(),
            client_addrs: &addrs,
            zones: &NO_ZONES,
            coordinator: None,
            node: NodeView::default(),
            now: rt.now(),
            unix_ms: 0,
            access: &OPEN,
            lagging: &NOT_LAGGING,
            current_voters: &NO_CURRENT,
            metadata_behind: false,
        };
        let outbox = Arc::new(Outbox::default());
        let mut clients = Clients::default();
        let handle = async |clients: &mut Clients, groups: &mut Groups, key, request| {
            let header = RequestHeader { api_key: key, api_version: 0, correlation_id: 5, flags: 0 };
            let req = ClientRequest {
                outbox: outbox.clone(),
                header,
                request,
                principal: Principal::Anonymous,
                mechanism: 0,
                read_at_least: Vec::new(),
                dialect: Dialect::Native,
            };
            clients.handle(req, &view, groups).await.unwrap();
        };
        let rounds = async |clients: &mut Clients, groups: &mut Groups| {
            for _ in 0..3 {
                groups.get_mut(&G).unwrap().process().await.unwrap();
                clients.after_round(&view, groups).await.unwrap();
            }
        };
        let outcome = |key| match &drain(&outbox, key).0[..] {
            [Response::Outcome(o)] => o.error,
            other => panic!("expected one outcome, got {other:?}"),
        };
        let txn_ack = |epoch, offset| {
            Request::Ack(lotse_proto::AckRequest {
                queue_id: 7,
                txn_id: Some("t".into()),
                tenant: lotse_proto::DEFAULT_TENANT.into(),
                producer: Some((9, epoch)),
                ranges: vec![(offset, offset + 1)],
            })
        };
        for v in ["a", "b"] {
            handle(&mut clients, &mut groups, ApiKey::PRODUCE, produce_request(v)).await; // offsets 1, 2
            rounds(&mut clients, &mut groups).await;
        }
        drain(&outbox, ApiKey::PRODUCE);
        let sub = Request::Subscribe(lotse_proto::SubscribeRequest {
            queue_id: 7,
            consumer_tag: "w".into(),
            credit_msgs: 10,
            credit_bytes: 1 << 20,
            exclusive: false,
            notify_active: false,
            resume: None,
            held: None,
        });
        handle(&mut clients, &mut groups, ApiKey::SUBSCRIBE, sub).await;
        rounds(&mut clients, &mut groups).await;
        drain(&outbox, ApiKey::SUBSCRIBE);

        // The coordinator is asked first; a refusal is passed on.
        handle(&mut clients, &mut groups, ApiKey::ACK, txn_ack(0, 1)).await;
        rounds(&mut clients, &mut groups).await;
        assert!(drain(&outbox, ApiKey::ACK).0.is_empty(), "answered before the coordinator was");
        let jobs = clients.take_verify_jobs();
        assert_eq!(jobs.len(), 1, "one question for the coordinator");
        clients.verified(jobs[0].key, ErrorCode::INVALID_TXN_STATE, &view, &mut groups);
        assert_eq!(outcome(ApiKey::ACK), ErrorCode::INVALID_TXN_STATE);
        let q = |groups: &Groups| groups[&G].queue().unwrap().held_by(1);
        assert_eq!(q(&groups), None, "nothing written");

        // Confirmed: written, and the transaction holds the message.
        handle(&mut clients, &mut groups, ApiKey::ACK, txn_ack(0, 1)).await;
        let key = clients.take_verify_jobs()[0].key;
        clients.verified(key, ErrorCode::NONE, &view, &mut groups);
        rounds(&mut clients, &mut groups).await;
        assert_eq!(outcome(ApiKey::ACK), ErrorCode::NONE);
        assert_eq!(q(&groups), Some(9));

        // The transaction aborts at epoch 1; an ack at epoch 0 is a zombie's.
        let marker = Request::WriteTxnMarkers(lotse_proto::WriteTxnMarkersRequest {
            markers: vec![lotse_proto::TxnMarker {
                producer_id: 9,
                producer_epoch: 1,
                commit: false,
                coordinator_epoch: 1,
                decision: None,
                resources: vec![lotse_proto::TxnResource { resource_id: 7, partitions: vec![0] }],
            }],
        });
        handle(&mut clients, &mut groups, ApiKey::WRITE_TXN_MARKERS, marker).await;
        rounds(&mut clients, &mut groups).await;
        drain(&outbox, ApiKey::WRITE_TXN_MARKERS);
        assert_eq!(q(&groups), None, "aborted: given back");
        handle(&mut clients, &mut groups, ApiKey::ACK, txn_ack(0, 1)).await;
        for job in clients.take_verify_jobs() {
            clients.verified(job.key, ErrorCode::NONE, &view, &mut groups);
        }
        rounds(&mut clients, &mut groups).await;
        assert_eq!(outcome(ApiKey::ACK), ErrorCode::PRODUCER_FENCED);

        // A plain ack in the log before the transactional one settles the
        // message: the transaction does not hold it, and is told so.
        handle(&mut clients, &mut groups, ApiKey::ACK, Request::Ack(lotse_proto::AckRequest::plain(7, vec![(2, 3)])))
            .await;
        handle(&mut clients, &mut groups, ApiKey::ACK, txn_ack(1, 2)).await;
        for job in clients.take_verify_jobs() {
            clients.verified(job.key, ErrorCode::NONE, &view, &mut groups);
        }
        rounds(&mut clients, &mut groups).await;
        let answers: Vec<ErrorCode> = drain(&outbox, ApiKey::ACK)
            .0
            .iter()
            .map(|r| match r {
                Response::Outcome(o) => o.error,
                other => panic!("{other:?}"),
            })
            .collect();
        assert_eq!(answers, vec![ErrorCode::NONE, ErrorCode::MESSAGE_NOT_HELD]);
    });
}

/// What the node does with a `Publish` itself (ADR 0079): refusals answered
/// at once, routed messages handed on as writes, answered when decided.
#[test]
fn a_publish_is_routed_checked_and_answered_once_written() {
    Sim::new(7).run(|rt| async move {
        let mut groups: Groups = BTreeMap::new();
        let queues = [QueueConfig::new("a", 7, G), QueueConfig::new("b", 8, G + 1)];
        let exchanges = [lotse_route::Exchange {
            name: "x".into(),
            resource_id: 20,
            kind: lotse_route::ExchangeKind::Direct,
            bindings: vec![lotse_route::Binding::key(7, "k"), lotse_route::Binding::key(8, "k")],
        }];
        let addrs = BTreeMap::new();
        let view = ClusterView {
            streams: &[],
            queues: &queues,
            exchanges: &exchanges,
            deleted: &NOTHING_DELETED,
            group_session: Duration::from_secs(45),
            group_heartbeat: Duration::from_secs(5),
            admin: AdminView::default(),
            client_addrs: &addrs,
            zones: &NO_ZONES,
            coordinator: None,
            node: NodeView::default(),
            now: rt.now(),
            unix_ms: 0,
            access: &OPEN,
            lagging: &NOT_LAGGING,
            current_voters: &NO_CURRENT,
            metadata_behind: false,
        };
        let outbox = Arc::new(Outbox::default());
        let mut clients = Clients::default();
        let one = |v: &str| {
            let mut b = BatchBuilder::new(BatchOptions::default());
            b.push(0, None, Some(v.as_bytes()), &[]);
            b.finish().unwrap()
        };
        let two = {
            let mut b = BatchBuilder::new(BatchOptions::default());
            b.push(0, None, Some(b"1"), &[]);
            b.push(0, None, Some(b"2"), &[]);
            b.finish().unwrap()
        };
        let entry = |exchange_id, key: &str, mandatory, batch| lotse_proto::PublishEntry {
            exchange_id,
            routing_key: key.into(),
            mandatory,
            batch,
        };
        let publish = |txn_id: Option<&str>, entries| {
            Request::Publish(lotse_proto::PublishRequest { txn_id: txn_id.map(Into::into), timeout_ms: 1_000, entries })
        };
        let header = RequestHeader { api_key: ApiKey::PUBLISH, api_version: 0, correlation_id: 5, flags: 0 };
        let send = async |clients: &mut Clients, groups: &mut Groups, request| {
            let req = ClientRequest {
                outbox: outbox.clone(),
                header,
                request,
                principal: Principal::Anonymous,
                mechanism: 0,
                read_at_least: Vec::new(),
                dialect: Dialect::Native,
            };
            clients.handle(req, &view, groups).await.unwrap();
        };
        let answer = |outbox: &Outbox| match &drain(outbox, ApiKey::PUBLISH).0[..] {
            [Response::Publish(r)] => r.entries.clone(),
            other => panic!("expected one answer, got {other:?}"),
        };
        let error = |e: &lotse_proto::PublishResult| e.error;

        // Refused at once, each for its own reason; nothing to write.
        send(
            &mut clients,
            &mut groups,
            publish(
                None,
                vec![
                    entry(99, "k", false, one("m")),
                    entry(20, "k", false, two.clone()),
                    entry(20, "nobody", true, one("m")),
                    entry(20, "nobody", false, one("m")),
                    // A runtime exchange this node has not heard of yet.
                    entry(crate::metadata::DYNAMIC_BASE + 1000, "k", false, one("m")),
                ],
            ),
        )
        .await;
        let got: Vec<ErrorCode> = answer(&outbox).iter().map(error).collect();
        assert_eq!(
            got,
            [
                ErrorCode::UNKNOWN_RESOURCE,
                ErrorCode::INVALID_REQUEST,
                ErrorCode::UNROUTABLE,
                ErrorCode::NONE,
                ErrorCode::NOT_LEADER
            ]
        );
        assert!(clients.take_publish_jobs().is_empty());
        send(&mut clients, &mut groups, publish(Some("t"), vec![entry(20, "k", false, one("m"))])).await;
        assert_eq!(answer(&outbox)[0].error, ErrorCode::INVALID_REQUEST, "a transaction publishes itself");

        // Routed to both queues: written by the node, answered once decided.
        send(&mut clients, &mut groups, publish(None, vec![entry(20, "k", false, one("m"))])).await;
        assert!(drain(&outbox, ApiKey::PUBLISH).0.is_empty(), "not before the writes");
        let jobs = clients.take_publish_jobs();
        let writes: Vec<(usize, u64, String)> = jobs[0].writes.iter().map(|(e, q, n, _)| (*e, *q, n.clone())).collect();
        assert_eq!(writes, [(0, 7, "a".to_string()), (0, 8, "b".to_string())]);
        clients.published(
            jobs[0].key,
            vec![(0, 8, "b".into(), ErrorCode::REQUEST_TIMED_OUT, 0), (0, 7, "a".into(), ErrorCode::NONE, 41)],
        );
        let e = answer(&outbox);
        assert_eq!(e[0].error, ErrorCode::NONE);
        let routed: Vec<(u64, &str, ErrorCode, u64)> =
            e[0].routed.iter().map(|q| (q.queue_id, q.name.as_str(), q.error, q.base_offset)).collect();
        assert_eq!(routed, [(7, "a", ErrorCode::NONE, 41), (8, "b", ErrorCode::REQUEST_TIMED_OUT, 0)]);
    });
}

/// The leader pushes a message to a subscription only once the CHECKOUT
/// batch that hands it to the consumer is applied (ADR 0109): a new leader
/// then knows every message a consumer holds, and the consumer's
/// transactional ack goes through there.
/// ADR 0109: a subscription that unsubscribes while its checkout commits is
/// not pushed to, and the message goes to the next subscription.
#[test]
fn a_push_for_a_subscription_that_ended_meanwhile_is_released() {
    Sim::new(4).run(|rt| async move {
        let options = crate::ReplicaOptions { queue: true, ..crate::ReplicaOptions::default() };
        let cfg = Config::new(1, vec![1]);
        let r = Replica::open_with(rt.clone(), "q", cfg, Nothing, LogConfig::default(), options).await.unwrap();
        let mut groups: Groups = BTreeMap::from([(G, r)]);
        let replica = groups.get_mut(&G).unwrap();
        for _ in 0..40 {
            replica.raft().tick();
            replica.process().await.unwrap();
        }
        let queues = [QueueConfig::new("jobs", 7, G)];
        let addrs = BTreeMap::new();
        let view = ClusterView {
            zones: &NO_ZONES,
            streams: &[],
            queues: &queues,
            exchanges: &[],
            deleted: &NOTHING_DELETED,
            group_session: Duration::from_secs(45),
            group_heartbeat: Duration::from_secs(5),
            admin: AdminView::default(),
            client_addrs: &addrs,
            coordinator: None,
            node: NodeView::default(),
            now: rt.now(),
            unix_ms: 1_000,
            access: &OPEN,
            lagging: &NOT_LAGGING,
            current_voters: &NO_CURRENT,
            metadata_behind: false,
        };
        let outbox = Arc::new(Outbox::default());
        let mut clients = Clients::default();
        let handle = async |clients: &mut Clients, groups: &mut Groups, request: Request| {
            let header = RequestHeader { api_key: request.api_key(), api_version: 0, correlation_id: 5, flags: 0 };
            let req = ClientRequest {
                outbox: outbox.clone(),
                header,
                request,
                principal: Principal::Anonymous,
                mechanism: 0,
                read_at_least: Vec::new(),
                dialect: Dialect::Native,
            };
            clients.handle(req, &view, groups).await.unwrap();
        };
        let subscribe = || {
            Request::Subscribe(lotse_proto::SubscribeRequest {
                queue_id: 7,
                consumer_tag: "w".into(),
                credit_msgs: 10,
                credit_bytes: 1 << 20,
                exclusive: false,
                notify_active: false,
                resume: None,
                held: None,
            })
        };
        // Pushes in the outbox, by subscription.
        let pushed = || {
            let frames: Vec<Bytes> = outbox.queue.lock().unwrap().drain(..).collect();
            frames
                .into_iter()
                .filter(|f| lotse_proto::is_push(f))
                .map(|f| lotse_proto::decode_push(f).unwrap())
                .flat_map(|p| p.deliveries.iter().map(|d| (p.subscription_id, d.offset)).collect::<Vec<_>>())
                .collect::<Vec<_>>()
        };
        handle(&mut clients, &mut groups, produce_request("a")).await;
        for _ in 0..3 {
            groups.get_mut(&G).unwrap().process().await.unwrap();
        }
        handle(&mut clients, &mut groups, subscribe()).await;
        let answers: Vec<Bytes> = outbox.queue.lock().unwrap().drain(..).collect();
        let first = match lotse_proto::decode_response(answers.last().unwrap().clone(), ApiKey::SUBSCRIBE).unwrap().1 {
            Response::Subscribe(r) => r.subscription_id,
            other => panic!("expected a subscription, got {other:?}"),
        };
        // The round writes the checkout; the subscription ends before it is applied.
        clients.after_round(&view, &mut groups).await.unwrap();
        assert!(pushed().is_empty(), "nothing pushed before the checkout is applied");
        handle(
            &mut clients,
            &mut groups,
            Request::Unsubscribe(lotse_proto::UnsubscribeRequest { subscription_id: first }),
        )
        .await;
        let mut seen = Vec::new();
        for i in 0..10 {
            if i == 5 {
                handle(&mut clients, &mut groups, subscribe()).await;
            }
            groups.get_mut(&G).unwrap().process().await.unwrap();
            clients.after_round(&view, &mut groups).await.unwrap();
            seen.extend(pushed());
        }
        assert_eq!(seen.len(), 1, "delivered once: {seen:?}");
        assert!(seen[0].0 != first && seen[0].1 == 1, "only the next subscription gets it: {seen:?}");
    });
}

/// ADR 0109 with ADR 0076: the first subscriber of a single active consumer
/// queue, at a leader that has applied an entry of its term, is active in
/// its answer, though no round has adopted the checkouts yet.
#[test]
fn the_first_subscriber_of_a_single_active_consumer_is_active_at_once() {
    Sim::new(4).run(|rt| async move {
        let options = crate::ReplicaOptions { queue: true, ..crate::ReplicaOptions::default() };
        let cfg = Config::new(1, vec![1]);
        let r = Replica::open_with(rt.clone(), "q", cfg, Nothing, LogConfig::default(), options).await.unwrap();
        let mut groups: Groups = BTreeMap::from([(G, r)]);
        let replica = groups.get_mut(&G).unwrap();
        for _ in 0..40 {
            replica.raft().tick();
            replica.process().await.unwrap();
        }
        let mut queue = QueueConfig::new("jobs", 7, G);
        queue.single_active = true;
        let queues = [queue];
        let addrs = BTreeMap::new();
        let view = ClusterView {
            zones: &NO_ZONES,
            streams: &[],
            queues: &queues,
            exchanges: &[],
            deleted: &NOTHING_DELETED,
            group_session: Duration::from_secs(45),
            group_heartbeat: Duration::from_secs(5),
            admin: AdminView::default(),
            client_addrs: &addrs,
            coordinator: None,
            node: NodeView::default(),
            now: rt.now(),
            unix_ms: 1_000,
            access: &OPEN,
            lagging: &NOT_LAGGING,
            current_voters: &NO_CURRENT,
            metadata_behind: false,
        };
        let outbox = Arc::new(Outbox::default());
        let mut clients = Clients::default();
        let mut standby = Vec::new();
        for _ in 0..2 {
            let request = Request::Subscribe(lotse_proto::SubscribeRequest {
                queue_id: 7,
                consumer_tag: "w".into(),
                credit_msgs: 10,
                credit_bytes: 1 << 20,
                exclusive: false,
                notify_active: false,
                resume: None,
                held: None,
            });
            let header = RequestHeader { api_key: request.api_key(), api_version: 0, correlation_id: 5, flags: 0 };
            let req = ClientRequest {
                outbox: outbox.clone(),
                header,
                request,
                principal: Principal::Anonymous,
                mechanism: 0,
                read_at_least: Vec::new(),
                dialect: Dialect::Native,
            };
            clients.handle(req, &view, &mut groups).await.unwrap();
            let answer = outbox.queue.lock().unwrap().drain(..).last().unwrap();
            match lotse_proto::decode_response(answer, ApiKey::SUBSCRIBE).unwrap().1 {
                Response::Subscribe(r) => standby.push(r.standby),
                other => panic!("expected a subscription, got {other:?}"),
            }
        }
        assert_eq!(standby, vec![false, true], "the first is active, the second waits");
    });
}

#[test]
fn a_message_is_pushed_only_once_its_checkout_is_applied() {
    Sim::new(4).run(|rt| async move {
        let options = crate::ReplicaOptions { queue: true, ..crate::ReplicaOptions::default() };
        let cfg = Config::new(1, vec![1]);
        let r = Replica::open_with(rt.clone(), "q", cfg, Nothing, LogConfig::default(), options).await.unwrap();
        let mut groups: Groups = BTreeMap::from([(G, r)]);
        let replica = groups.get_mut(&G).unwrap();
        for _ in 0..40 {
            replica.raft().tick();
            replica.process().await.unwrap();
        }
        let queues = [QueueConfig::new("jobs", 7, G)];
        let addrs = BTreeMap::new();
        let view = ClusterView {
            zones: &NO_ZONES,
            streams: &[],
            queues: &queues,
            exchanges: &[],
            deleted: &NOTHING_DELETED,
            group_session: Duration::from_secs(45),
            group_heartbeat: Duration::from_secs(5),
            admin: AdminView::default(),
            client_addrs: &addrs,
            coordinator: None,
            node: NodeView::default(),
            now: rt.now(),
            unix_ms: 1_000,
            access: &OPEN,
            lagging: &NOT_LAGGING,
            current_voters: &NO_CURRENT,
            metadata_behind: false,
        };
        let outbox = Arc::new(Outbox::default());
        let mut clients = Clients::default();
        let handle = async |clients: &mut Clients, groups: &mut Groups, request: Request| {
            let header = RequestHeader { api_key: request.api_key(), api_version: 0, correlation_id: 5, flags: 0 };
            let req = ClientRequest {
                outbox: outbox.clone(),
                header,
                request,
                principal: Principal::Anonymous,
                mechanism: 0,
                read_at_least: Vec::new(),
                dialect: Dialect::Native,
            };
            clients.handle(req, &view, groups).await.unwrap();
        };
        handle(&mut clients, &mut groups, produce_request("a")).await;
        handle(
            &mut clients,
            &mut groups,
            Request::Subscribe(lotse_proto::SubscribeRequest {
                queue_id: 7,
                consumer_tag: "w".into(),
                credit_msgs: 10,
                credit_bytes: 1 << 20,
                exclusive: false,
                notify_active: false,
                resume: None,
                held: None,
            }),
        )
        .await;
        let mut seen = Vec::new();
        for _ in 0..10 {
            clients.after_round(&view, &mut groups).await.unwrap();
            let frames: Vec<Bytes> = outbox.queue.lock().unwrap().drain(..).collect();
            let pushes: Vec<lotse_proto::DeliverPush> = frames
                .into_iter()
                .filter(|f| lotse_proto::is_push(f))
                .map(|f| lotse_proto::decode_push(f).unwrap())
                .collect();
            let q = groups[&G].queue().unwrap();
            for d in pushes.iter().flat_map(|p| p.deliveries.iter()) {
                let c = q.checked_out(d.offset);
                assert!(c.is_some(), "offset {} pushed before its checkout was applied", d.offset);
                assert_eq!((c.unwrap().at_ms, q.delivery_count(d.offset)), (1_000, d.delivery_count));
                seen.push(d.offset);
            }
            groups.get_mut(&G).unwrap().process().await.unwrap();
        }
        assert_eq!(seen, vec![1], "delivered once");
    });
}

/// The offsets the CHECKOUT batches in `r`'s log name, in log order.
async fn checkouts_in_log(r: &Replica<SimRuntime, Nothing>) -> Vec<u64> {
    let mut out = Vec::new();
    let mut at = r.log().start_offset();
    while at < r.log().next_offset() {
        for batch in crate::replica::batches(r.log().read(at, 1 << 20).await.unwrap()).unwrap() {
            if batch.attributes().kind == lotse_record::BatchKind::Checkout {
                out.extend(lotse_record::checkout(&batch).unwrap().1.into_iter().map(|(o, _)| o));
            }
            at = batch.next_offset();
        }
    }
    out
}

/// A queue leader checks out plain data it has appended before it commits,
/// passing over its own checkouts in between, so the checkout lands behind
/// the data and both commit together (ADR 0111). It stops at transactional
/// data and at dead letters, which may turn out not deliverable when
/// applied, and checks out nothing behind them until they are. Pushes still
/// wait for the checkout.
#[test]
fn a_queue_leader_checks_out_appended_plain_data_and_stops_at_what_may_not_be_delivered() {
    Sim::new(4).run(|rt| async move {
        let options = crate::ReplicaOptions { queue: true, ..crate::ReplicaOptions::default() };
        let mut rs = Vec::new();
        for id in 1..=2u64 {
            let cfg = Config { pre_vote: false, ..Config::new(id, vec![1, 2]) };
            let host = rt.node(&format!("n{id}"));
            rs.push(Replica::open_with(host, "q", cfg, Nothing, LogConfig::default(), options).await.unwrap());
        }
        let mut follower = rs.pop().unwrap();
        let mut groups: Groups = BTreeMap::from([(G, rs.pop().unwrap())]);
        let mut mail = Vec::new();
        // Delivers what both send, `n` times, starting with `mail`, what the
        // leader has persisted and not sent.
        async fn pump(
            groups: &mut Groups,
            follower: &mut Replica<SimRuntime, Nothing>,
            mail: &mut Vec<lotse_raft::Send>,
            n: usize,
        ) {
            groups[&G].fill_messages(mail).await.unwrap();
            for s in mail.drain(..) {
                follower.raft().step(1, s.msg);
            }
            for _ in 0..n {
                let leader = groups.get_mut(&G).unwrap();
                leader.raft().tick();
                for s in leader.process().await.unwrap().messages {
                    follower.raft().step(1, s.msg);
                }
                for s in follower.process().await.unwrap().messages {
                    groups.get_mut(&G).unwrap().raft().step(2, s.msg);
                }
            }
        }
        for _ in 0..100 {
            let r = &groups[&G];
            let raft = r.raft_ref();
            if raft.role() == Role::Leader
                && raft.leads_with_quorum()
                && raft.log().term_at(r.applied()) == Some(raft.term())
            {
                break;
            }
            pump(&mut groups, &mut follower, &mut mail, 1).await;
        }
        assert_eq!(groups[&G].raft_ref().role(), Role::Leader);
        let queues = [QueueConfig::new("jobs", 7, G)];
        let addrs = BTreeMap::new();
        let view = ClusterView {
            zones: &NO_ZONES,
            streams: &[],
            queues: &queues,
            exchanges: &[],
            deleted: &NOTHING_DELETED,
            group_session: Duration::from_secs(45),
            group_heartbeat: Duration::from_secs(5),
            admin: AdminView::default(),
            client_addrs: &addrs,
            coordinator: None,
            node: NodeView::default(),
            now: rt.now(),
            unix_ms: 1_000,
            access: &OPEN,
            lagging: &NOT_LAGGING,
            current_voters: &NO_CURRENT,
            metadata_behind: false,
        };
        let outbox = Arc::new(Outbox::default());
        let mut clients = Clients::default();
        let handle = async |clients: &mut Clients, groups: &mut Groups, request: Request| {
            let header = RequestHeader { api_key: request.api_key(), api_version: 0, correlation_id: 5, flags: 0 };
            let req = ClientRequest {
                outbox: outbox.clone(),
                header,
                request,
                principal: Principal::Anonymous,
                mechanism: 0,
                read_at_least: Vec::new(),
                dialect: Dialect::Native,
            };
            clients.handle(req, &view, groups).await.unwrap();
        };
        let pushed = |outbox: &Outbox| -> Vec<u64> {
            let frames: Vec<Bytes> = outbox.queue.lock().unwrap().drain(..).collect();
            frames
                .into_iter()
                .filter(|f| lotse_proto::is_push(f))
                .flat_map(|f| lotse_proto::decode_push(f).unwrap().deliveries)
                .map(|d| d.offset)
                .collect()
        };
        handle(
            &mut clients,
            &mut groups,
            Request::Subscribe(lotse_proto::SubscribeRequest {
                queue_id: 7,
                consumer_tag: "w".into(),
                credit_msgs: 10,
                credit_bytes: 1 << 20,
                exclusive: false,
                notify_active: false,
                resume: None,
                held: None,
            }),
        )
        .await;
        clients.after_round(&view, &mut groups).await.unwrap();
        pushed(&outbox);

        // Persisted, not sent: the leader checks the message out at once,
        // and checks out the next one past that checkout.
        let a = groups[&G].log().next_offset();
        handle(&mut clients, &mut groups, produce_request("a")).await;
        mail.extend(groups.get_mut(&G).unwrap().process_unfilled().await.unwrap().messages);
        clients.after_round(&view, &mut groups).await.unwrap();
        mail.extend(groups.get_mut(&G).unwrap().process_unfilled().await.unwrap().messages);
        let d = groups[&G].log().next_offset();
        handle(&mut clients, &mut groups, produce_request("d")).await;
        mail.extend(groups.get_mut(&G).unwrap().process_unfilled().await.unwrap().messages);
        clients.after_round(&view, &mut groups).await.unwrap();
        mail.extend(groups.get_mut(&G).unwrap().process_unfilled().await.unwrap().messages);
        assert!(groups[&G].raft_ref().commit() <= a, "nothing new is committed yet");
        assert_eq!(checkouts_in_log(&groups[&G]).await, vec![a, d], "checked out before the commit");
        assert!(pushed(&outbox).is_empty(), "pushed only once the checkout is applied");
        pump(&mut groups, &mut follower, &mut mail, 5).await;
        clients.after_round(&view, &mut groups).await.unwrap();
        assert_eq!(pushed(&outbox), vec![a, d]);

        // Transactional data, and plain data behind it: neither goes out
        // before it is applied (and the transaction's then waits for its
        // marker).
        let t = groups[&G].log().next_offset();
        groups.get_mut(&G).unwrap().propose(transactional_batch(9, 0, 0)).unwrap();
        handle(&mut clients, &mut groups, produce_request("b")).await;
        mail.extend(groups.get_mut(&G).unwrap().process_unfilled().await.unwrap().messages);
        clients.after_round(&view, &mut groups).await.unwrap();
        mail.extend(groups.get_mut(&G).unwrap().process_unfilled().await.unwrap().messages);
        let checked = checkouts_in_log(&groups[&G]).await;
        assert!(!checked.iter().any(|o| *o >= t), "nothing checked out behind a transaction: {checked:?}");

        // Dead letters, and plain data behind them, likewise.
        let mut lone = BatchBuilder::new(BatchOptions::default());
        lone.push(0, None, Some(b"dead".as_slice()), &[]);
        let lone = lone.finish().unwrap();
        let record = Batch::parse(&lone).unwrap().0.records().unwrap().remove(0);
        let info = lotse_record::DeadLetterInfo {
            queue: "elsewhere",
            queue_id: 8,
            offset: 3,
            floor: 0,
            reason: lotse_record::dead_letter::Reason::Expired,
            deliveries: 1,
        };
        let item = lotse_record::dead_letter_item(&record, info).unwrap();
        let dead = lotse_record::dead_letter_batch(&[Batch::parse(&item).unwrap().0], 1_000).unwrap();
        pump(&mut groups, &mut follower, &mut mail, 5).await;
        clients.after_round(&view, &mut groups).await.unwrap();
        pushed(&outbox);
        // Give the transaction's data its end, so nothing is held back below.
        // (A marker comes at a raised epoch.)
        groups.get_mut(&G).unwrap().propose_marker(9, 1, false, 0, None).unwrap();
        pump(&mut groups, &mut follower, &mut mail, 5).await;
        clients.after_round(&view, &mut groups).await.unwrap();
        mail.extend(groups.get_mut(&G).unwrap().process_unfilled().await.unwrap().messages);
        pump(&mut groups, &mut follower, &mut mail, 5).await;
        clients.after_round(&view, &mut groups).await.unwrap();
        pushed(&outbox);
        let x = groups[&G].log().next_offset();
        groups.get_mut(&G).unwrap().propose_internal(dead).unwrap();
        handle(&mut clients, &mut groups, produce_request("c")).await;
        mail.extend(groups.get_mut(&G).unwrap().process_unfilled().await.unwrap().messages);
        clients.after_round(&view, &mut groups).await.unwrap();
        mail.extend(groups.get_mut(&G).unwrap().process_unfilled().await.unwrap().messages);
        let checked = checkouts_in_log(&groups[&G]).await;
        assert!(!checked.iter().any(|o| *o >= x), "nothing checked out behind dead letters: {checked:?}");
        pump(&mut groups, &mut follower, &mut mail, 5).await;
        for _ in 0..3 {
            clients.after_round(&view, &mut groups).await.unwrap();
            pump(&mut groups, &mut follower, &mut mail, 3).await;
        }
        let late = pushed(&outbox);
        assert!(late.contains(&x) && late.contains(&(x + 1)), "delivered once applied: {late:?}");
    });
}

/// Two produces handled in one round, before the log is read again: the
/// second counts the first, so together they do not pass the limit (ADR
/// 0118). Likewise a produce after a dead letter.
#[test]
fn writes_taken_in_one_round_count_against_the_length_limit() {
    Sim::new(4).run(|rt| async move {
        let options = crate::ReplicaOptions { queue: true, ..crate::ReplicaOptions::default() };
        let cfg = Config::new(1, vec![1]);
        let r = Replica::open_with(rt.clone(), "q", cfg, Nothing, LogConfig::default(), options).await.unwrap();
        let mut groups: Groups = BTreeMap::from([(G, r)]);
        let replica = groups.get_mut(&G).unwrap();
        for _ in 0..40 {
            replica.raft().tick();
            replica.process().await.unwrap();
        }
        let length = lotse_queue::LengthLimit { max_messages: 2, ..Default::default() };
        let queues = [QueueConfig { length, ..QueueConfig::new("jobs", 7, G) }];
        let addrs = BTreeMap::new();
        let view = ClusterView {
            streams: &[],
            queues: &queues,
            exchanges: &[],
            deleted: &NOTHING_DELETED,
            group_session: Duration::from_secs(45),
            group_heartbeat: Duration::from_secs(5),
            admin: AdminView::default(),
            client_addrs: &addrs,
            zones: &NO_ZONES,
            coordinator: None,
            node: NodeView::default(),
            now: rt.now(),
            unix_ms: 0,
            access: &OPEN,
            lagging: &NOT_LAGGING,
            current_voters: &NO_CURRENT,
            metadata_behind: false,
        };
        let outbox = Arc::new(Outbox::default());
        let mut clients = Clients::default();
        let header = |key| RequestHeader { api_key: key, api_version: 0, correlation_id: 5, flags: 0 };
        // Three produces in one round: two fit.
        for v in ["a", "b", "c"] {
            let req = ClientRequest {
                outbox: outbox.clone(),
                header: header(ApiKey::PRODUCE),
                request: produce_request(v),
                principal: Principal::Anonymous,
                mechanism: 0,
                read_at_least: Vec::new(),
                dialect: Dialect::Native,
            };
            clients.handle(req, &view, &mut groups).await.unwrap();
        }
        for _ in 0..3 {
            groups.get_mut(&G).unwrap().process().await.unwrap();
            clients.after_round(&view, &mut groups).await.unwrap();
        }
        let errors: Vec<ErrorCode> = drain(&outbox, ApiKey::PRODUCE)
            .0
            .iter()
            .map(|r| match r {
                Response::Produce(p) => p.resources[0].partitions[0].error,
                other => panic!("{other:?}"),
            })
            .collect();
        // The refusal is answered at once, the others once committed.
        assert_eq!(errors, [ErrorCode::QUEUE_FULL, ErrorCode::NONE, ErrorCode::NONE]);

        // Acked, one fits again; a produce and a dead letter in one round
        // count each other too.
        let ack = ClientRequest {
            outbox: outbox.clone(),
            header: header(ApiKey::ACK),
            request: Request::Ack(lotse_proto::AckRequest::plain(7, vec![(1, 2)])),
            principal: Principal::Anonymous,
            mechanism: 0,
            read_at_least: Vec::new(),
            dialect: Dialect::Native,
        };
        clients.handle(ack, &view, &mut groups).await.unwrap();
        for _ in 0..3 {
            groups.get_mut(&G).unwrap().process().await.unwrap();
            clients.after_round(&view, &mut groups).await.unwrap();
        }
        outbox.queue.lock().unwrap().clear();
        let Request::Produce(x) = produce_request("x") else { unreachable!() };
        let record = Batch::parse(&x.resources[0].partitions[0].batch).unwrap().0.records().unwrap().remove(0);
        let info = lotse_record::DeadLetterInfo {
            queue: "other",
            queue_id: 8,
            offset: 3,
            floor: 0,
            reason: lotse_record::dead_letter::Reason::MaxLength,
            deliveries: 0,
        };
        let letter = lotse_record::dead_letter_item(&record, info).unwrap();
        // A dead letter, then a produce, in one round: the dead letter
        // takes the last place.
        let requests = [
            (
                ApiKey::DEAD_LETTER,
                Request::DeadLetter(lotse_proto::DeadLetterRequest { queue_id: 7, batches: vec![letter] }),
            ),
            (ApiKey::PRODUCE, produce_request("d")),
        ];
        let letters = Arc::new(Outbox::default());
        for (key, request) in requests {
            let outbox = if key == ApiKey::DEAD_LETTER { letters.clone() } else { outbox.clone() };
            let req = ClientRequest {
                outbox,
                header: header(key),
                request,
                principal: Principal::Anonymous,
                mechanism: 0,
                read_at_least: Vec::new(),
                dialect: Dialect::Native,
            };
            clients.handle(req, &view, &mut groups).await.unwrap();
        }
        for _ in 0..3 {
            groups.get_mut(&G).unwrap().process().await.unwrap();
            clients.after_round(&view, &mut groups).await.unwrap();
        }
        let (r, _) = drain(&letters, ApiKey::DEAD_LETTER);
        assert!(matches!(&r[..], [Response::Outcome(o)] if o.error == ErrorCode::NONE), "{r:?}");
        let (r, _) = drain(&outbox, ApiKey::PRODUCE);
        assert!(
            matches!(&r[..], [Response::Produce(p)] if p.resources[0].partitions[0].error == ErrorCode::QUEUE_FULL),
            "the dead letter took the last place: {r:?}"
        );
    });
}

/// While a voter of the group is low on disk (ADR 0122) its leader takes
/// no new data: a new produce and a dead letter are refused with
/// STORAGE_FULL. A retry of a batch taken before is answered as written,
/// and acks still pass, so consumers can make room.
#[test]
fn a_voter_low_on_disk_refuses_only_new_data() {
    Sim::new(5).run(|rt| async move {
        let options = crate::ReplicaOptions { queue: true, ..crate::ReplicaOptions::default() };
        let cfg = Config::new(1, vec![1]);
        let r = Replica::open_with(rt.clone(), "q", cfg, Nothing, LogConfig::default(), options).await.unwrap();
        let mut groups: Groups = BTreeMap::from([(G, r)]);
        for _ in 0..40 {
            let replica = groups.get_mut(&G).unwrap();
            replica.raft().tick();
            replica.process().await.unwrap();
        }
        let queues = [QueueConfig::new("jobs", 7, G)];
        let addrs = BTreeMap::new();
        let (none, low) = (BTreeSet::new(), BTreeSet::from([1]));
        let view = |disk_low| ClusterView {
            streams: &[],
            queues: &queues,
            exchanges: &[],
            deleted: &NOTHING_DELETED,
            group_session: Duration::from_secs(45),
            group_heartbeat: Duration::from_secs(5),
            admin: AdminView::default(),
            client_addrs: &addrs,
            zones: &NO_ZONES,
            coordinator: None,
            node: NodeView { disk_low, ..NodeView::default() },
            now: rt.now(),
            unix_ms: 0,
            access: &OPEN,
            lagging: &NOT_LAGGING,
            current_voters: &NO_CURRENT,
            metadata_behind: false,
        };
        let outbox = Arc::new(Outbox::default());
        let mut clients = Clients::default();
        let header = |key| RequestHeader { api_key: key, api_version: 0, correlation_id: 5, flags: 0 };
        let request = |key, request| ClientRequest {
            outbox: outbox.clone(),
            header: header(key),
            request,
            principal: Principal::Anonymous,
            mechanism: 0,
            read_at_least: Vec::new(),
            dialect: Dialect::Native,
        };
        let produced = |outbox: &Outbox| -> Vec<ErrorCode> {
            drain(outbox, ApiKey::PRODUCE)
                .0
                .iter()
                .map(|r| match r {
                    Response::Produce(p) => p.resources[0].partitions[0].error,
                    other => panic!("{other:?}"),
                })
                .collect()
        };
        // Taken while there is room.
        clients.handle(request(ApiKey::PRODUCE, idempotent_request("a", 0)), &view(&none), &mut groups).await.unwrap();
        for _ in 0..3 {
            groups.get_mut(&G).unwrap().process().await.unwrap();
            clients.after_round(&view(&none), &mut groups).await.unwrap();
        }
        assert_eq!(produced(&outbox), [ErrorCode::NONE]);

        // Low: something new is refused, a retry is answered as written.
        let low_view = view(&low);
        for req in [idempotent_request("b", 1), idempotent_request("a", 0), produce_request("c")] {
            clients.handle(request(ApiKey::PRODUCE, req), &low_view, &mut groups).await.unwrap();
        }
        for _ in 0..3 {
            groups.get_mut(&G).unwrap().process().await.unwrap();
            clients.after_round(&low_view, &mut groups).await.unwrap();
        }
        let mut got = produced(&outbox);
        got.sort_by_key(|c| c.0);
        assert_eq!(got, [ErrorCode::NONE, ErrorCode::STORAGE_FULL, ErrorCode::STORAGE_FULL], "only the retry");
        let Request::Produce(x) = produce_request("x") else { unreachable!() };
        let record = Batch::parse(&x.resources[0].partitions[0].batch).unwrap().0.records().unwrap().remove(0);
        let info = lotse_record::DeadLetterInfo {
            queue: "other",
            queue_id: 8,
            offset: 3,
            floor: 0,
            reason: lotse_record::dead_letter::Reason::Expired,
            deliveries: 1,
        };
        let letter = lotse_record::dead_letter_item(&record, info).unwrap();
        let dead = Request::DeadLetter(lotse_proto::DeadLetterRequest { queue_id: 7, batches: vec![letter.clone()] });
        clients.handle(request(ApiKey::DEAD_LETTER, dead), &low_view, &mut groups).await.unwrap();
        let (r, _) = drain(&outbox, ApiKey::DEAD_LETTER);
        assert!(matches!(&r[..], [Response::Outcome(o)] if o.error == ErrorCode::STORAGE_FULL), "{r:?}");
        // An ack is no new data.
        let ack = Request::Ack(lotse_proto::AckRequest::plain(7, vec![(0, 1)]));
        clients.handle(request(ApiKey::ACK, ack), &low_view, &mut groups).await.unwrap();
        for _ in 0..3 {
            groups.get_mut(&G).unwrap().process().await.unwrap();
            clients.after_round(&low_view, &mut groups).await.unwrap();
        }
        let (r, _) = drain(&outbox, ApiKey::ACK);
        assert!(matches!(&r[..], [Response::Outcome(o)] if o.error == ErrorCode::NONE), "{r:?}");

        // Room again: the refused batch's sequence is free.
        clients.handle(request(ApiKey::PRODUCE, idempotent_request("b", 1)), &view(&none), &mut groups).await.unwrap();
        for _ in 0..3 {
            groups.get_mut(&G).unwrap().process().await.unwrap();
            clients.after_round(&view(&none), &mut groups).await.unwrap();
        }
        assert_eq!(produced(&outbox), [ErrorCode::NONE]);
    });
}

/// A full storage limit (ADR 0147) refuses new data under it with
/// QUOTA_EXCEEDED and a message naming the limit: the tenant's own, or a
/// prefix the name starts with, and no other prefix. A retry of a batch
/// taken before is answered as written, a refused batch's sequence stays
/// free, dead letters wait in their source, and acks pass, so consumers
/// can drain the tenant back under its limit.
#[test]
fn a_full_storage_limit_refuses_only_new_data_under_it() {
    Sim::new(6).run(|rt| async move {
        let options = crate::ReplicaOptions { queue: true, ..crate::ReplicaOptions::default() };
        let cfg = Config::new(1, vec![1]);
        let r = Replica::open_with(rt.clone(), "q", cfg, Nothing, LogConfig::default(), options).await.unwrap();
        let mut groups: Groups = BTreeMap::from([(G, r)]);
        for _ in 0..40 {
            let replica = groups.get_mut(&G).unwrap();
            replica.raft().tick();
            replica.process().await.unwrap();
        }
        let queues = [QueueConfig::new("orders.jobs", 7, G)];
        let access = crate::access::Access::build(
            &crate::AuthConfig::none(),
            &[(7, "orders.jobs".to_string())],
            &crate::metadata::MetadataState::default(),
        );
        let addrs = BTreeMap::new();
        let tenant = lotse_proto::DEFAULT_TENANT.to_string();
        let none = BTreeSet::new();
        let tenant_full = BTreeSet::from([(tenant.clone(), String::new())]);
        let prefix_full = BTreeSet::from([(tenant.clone(), "orders.".to_string())]);
        let other_full = BTreeSet::from([(tenant.clone(), "billing.".to_string()), ("other".into(), String::new())]);
        let view = |quotas_full| ClusterView {
            streams: &[],
            queues: &queues,
            exchanges: &[],
            deleted: &NOTHING_DELETED,
            group_session: Duration::from_secs(45),
            group_heartbeat: Duration::from_secs(5),
            admin: AdminView::default(),
            client_addrs: &addrs,
            zones: &NO_ZONES,
            coordinator: None,
            node: NodeView { quotas_full, ..NodeView::default() },
            now: rt.now(),
            unix_ms: 0,
            access: &access,
            lagging: &NOT_LAGGING,
            current_voters: &NO_CURRENT,
            metadata_behind: false,
        };
        let outbox = Arc::new(Outbox::default());
        let mut clients = Clients::default();
        let header = |key| RequestHeader { api_key: key, api_version: 0, correlation_id: 5, flags: 0 };
        let request = |key, request| ClientRequest {
            outbox: outbox.clone(),
            header: header(key),
            request,
            principal: Principal::Anonymous,
            mechanism: 0,
            read_at_least: Vec::new(),
            dialect: Dialect::Native,
        };
        let produced = |outbox: &Outbox| -> Vec<(ErrorCode, Option<String>)> {
            drain(outbox, ApiKey::PRODUCE)
                .0
                .iter()
                .map(|r| match r {
                    Response::Produce(p) => {
                        let part = &p.resources[0].partitions[0];
                        (part.error, part.error_msg.clone())
                    }
                    other => panic!("{other:?}"),
                })
                .collect()
        };
        async fn rounds(clients: &mut Clients, view: &ClusterView<'_>, groups: &mut Groups) {
            for _ in 0..3 {
                groups.get_mut(&G).unwrap().process().await.unwrap();
                clients.after_round(view, groups).await.unwrap();
            }
        }
        // Taken while there is room, and while only other limits are full.
        clients.handle(request(ApiKey::PRODUCE, idempotent_request("a", 0)), &view(&none), &mut groups).await.unwrap();
        rounds(&mut clients, &view(&none), &mut groups).await;
        clients.handle(request(ApiKey::PRODUCE, produce_request("b")), &view(&other_full), &mut groups).await.unwrap();
        rounds(&mut clients, &view(&other_full), &mut groups).await;
        let got: Vec<ErrorCode> = produced(&outbox).into_iter().map(|(e, _)| e).collect();
        assert_eq!(
            got,
            [ErrorCode::NONE, ErrorCode::NONE],
            "another tenant's or another prefix's limit is not this one"
        );

        // a_full_tenant_refuses_new_data and a_duplicate_of_a_taken_batch_is_still_written.
        let full = view(&tenant_full);
        for req in [idempotent_request("c", 1), idempotent_request("a", 0)] {
            clients.handle(request(ApiKey::PRODUCE, req), &full, &mut groups).await.unwrap();
        }
        rounds(&mut clients, &full, &mut groups).await;
        let mut got = produced(&outbox);
        got.sort_by_key(|(e, _)| e.0);
        assert_eq!(got[0], (ErrorCode::NONE, None), "the retry is answered as written");
        assert_eq!(got[1].0, ErrorCode::QUOTA_EXCEEDED);
        let why = got[1].1.clone().unwrap_or_default();
        assert!(why.contains("tenant \"default\"") && why.contains("nothing was written"), "{why}");

        // a_full_prefix_refuses_only_its_names.
        let full = view(&prefix_full);
        clients.handle(request(ApiKey::PRODUCE, produce_request("d")), &full, &mut groups).await.unwrap();
        rounds(&mut clients, &full, &mut groups).await;
        let got = produced(&outbox);
        assert_eq!(got.len(), 1);
        assert_eq!(got[0].0, ErrorCode::QUOTA_EXCEEDED);
        assert!(got[0].1.as_deref().is_some_and(|m| m.contains("prefix \"orders.\"")), "{got:?}");

        // Dead letters stay owed in their source.
        let Request::Produce(x) = produce_request("x") else { unreachable!() };
        let record = Batch::parse(&x.resources[0].partitions[0].batch).unwrap().0.records().unwrap().remove(0);
        let info = lotse_record::DeadLetterInfo {
            queue: "orders.other",
            queue_id: 8,
            offset: 3,
            floor: 0,
            reason: lotse_record::dead_letter::Reason::Expired,
            deliveries: 1,
        };
        let letter = lotse_record::dead_letter_item(&record, info).unwrap();
        let dead = Request::DeadLetter(lotse_proto::DeadLetterRequest { queue_id: 7, batches: vec![letter] });
        clients.handle(request(ApiKey::DEAD_LETTER, dead), &full, &mut groups).await.unwrap();
        let (r, _) = drain(&outbox, ApiKey::DEAD_LETTER);
        assert!(matches!(&r[..], [Response::Outcome(o)] if o.error == ErrorCode::QUOTA_EXCEEDED), "{r:?}");

        // acks_and_reads_pass_in_a_full_tenant: an ack is no new data.
        let full = view(&tenant_full);
        let ack = Request::Ack(lotse_proto::AckRequest::plain(7, vec![(0, 1)]));
        clients.handle(request(ApiKey::ACK, ack), &full, &mut groups).await.unwrap();
        rounds(&mut clients, &full, &mut groups).await;
        let (r, _) = drain(&outbox, ApiKey::ACK);
        assert!(matches!(&r[..], [Response::Outcome(o)] if o.error == ErrorCode::NONE), "{r:?}");

        // a_refused_sequence_stays_free: room again, the refused batch goes in.
        clients.handle(request(ApiKey::PRODUCE, idempotent_request("c", 1)), &view(&none), &mut groups).await.unwrap();
        rounds(&mut clients, &view(&none), &mut groups).await;
        assert_eq!(produced(&outbox), [(ErrorCode::NONE, None)]);
    });
}

/// Zones of five nodes: the leader (1) in `a`, nodes 2 and 3 in `b`, node 4
/// in `c`, node 5 in none.
fn five_zones() -> BTreeMap<NodeId, String> {
    BTreeMap::from([(1, "a".into()), (2, "b".into()), (3, "b".into()), (4, "c".into())])
}

/// A leader points a reader in another zone to the lowest current voter
/// there (the design's section 1).
#[test]
fn a_leader_names_a_current_voter_in_the_zone() {
    let zones = five_zones();
    let voters = [1, 2, 3, 4, 5];
    assert_eq!(preferred_replica("b", 1, &voters, &zones, |_| true), Some(2));
    assert_eq!(preferred_replica("b", 1, &voters, &zones, |n| n == 3), Some(3), "only node 3 is current");
    assert_eq!(preferred_replica("c", 1, &voters, &zones, |_| true), Some(4));
}

/// A voter the leader has not heard lately, or that has not reached the
/// commit index within `follower_max_lag`, is not named (ADR 0116, from the
/// leader's side).
#[test]
fn a_leader_names_no_lagging_voter() {
    let zones = five_zones();
    let voters = [1, 2, 3, 4, 5];
    let lag = Duration::from_secs(10);
    let t0 = lotse_rt::Instant::from_nanos(1_000_000_000);
    let progress = |matched: u64, heard_recently: bool| lotse_raft::VoterProgress { matched, heard_recently };
    let mut samples = crate::node::CommitSamples::default();
    let mut judge = |commit: u64, two: u64, three: (u64, bool), now| {
        let progress = [(2, progress(two, true)), (3, progress(three.0, three.1))];
        crate::node::current_voters(&mut samples, commit, progress, now, lag)
    };
    // Both hold everything at first; node 3 is not heard.
    let current = judge(5, 5, (5, false), t0);
    assert_eq!(current, BTreeSet::from([2]));
    assert_eq!(preferred_replica("b", 1, &voters, &zones, |n| current.contains(&n)), Some(2));
    // The commit index moves on and node 2 does not follow: behind for
    // exactly the limit it is still current, longer it is not.
    let at = |ms| t0 + Duration::from_millis(ms);
    assert_eq!(judge(9, 5, (9, false), at(10_000)), BTreeSet::from([2]));
    let current = judge(9, 5, (9, false), at(10_001));
    assert!(current.is_empty(), "{current:?}");
    assert_eq!(preferred_replica("b", 1, &voters, &zones, |n| current.contains(&n)), None);
    // Node 3 heard again, holding everything: current at once.
    let current = judge(9, 5, (9, true), at(10_002));
    assert_eq!(preferred_replica("b", 1, &voters, &zones, |n| current.contains(&n)), Some(3));
}

/// Under a steady stream of writes the commit index moves at every sample
/// and a slower voter trails it by a moment: it stays current, judged by
/// time, not by whether it holds the commit index of the moment. One whose
/// match index stops is current until it is `follower_max_lag` behind.
#[test]
fn a_voter_a_moment_behind_the_commit_index_stays_current() {
    let lag = Duration::from_secs(10);
    let step = Duration::from_millis(100);
    let t0 = lotse_rt::Instant::from_nanos(1_000_000_000);
    let progress = |matched: u64| lotse_raft::VoterProgress { matched, heard_recently: true };
    let mut samples = crate::node::CommitSamples::default();
    let stopped_at = t0 + Duration::from_secs(5);
    let mut stopped = 0;
    for i in 0..300u32 {
        let now = t0 + step * i;
        let commit = 10 * u64::from(i) + 10;
        if now <= stopped_at {
            stopped = commit;
        }
        // Node 2 holds what was committed one sample ago (everything at the
        // first, when the leader knows no earlier commit index).
        let two = if i == 0 { commit } else { commit - 10 };
        let current =
            crate::node::current_voters(&mut samples, commit, [(2, progress(two)), (3, progress(stopped))], now, lag);
        assert!(current.contains(&2), "a moment behind at {i}: {current:?}");
        assert_eq!(current.contains(&3), now - stopped_at <= lag, "stopped, at {i}: {current:?}");
    }
}

/// Only a voter in the reader's zone is named; a node in another zone or in
/// none is not, and neither is a learner.
#[test]
fn a_leader_names_no_voter_outside_the_zone() {
    let zones = five_zones();
    assert_eq!(preferred_replica("d", 1, &[1, 2, 3, 4, 5], &zones, |_| true), None, "no node in the zone");
    assert_eq!(preferred_replica("c", 1, &[1, 2, 3, 5], &zones, |_| true), None, "node 4 is no voter");
    assert_eq!(preferred_replica("", 1, &[1, 2, 3, 4, 5], &zones, |_| true), None, "an empty zone names nothing");
}

/// A leader in the reader's zone is where the reader should be: it names
/// no other replica, not even a current one in the same zone.
#[test]
fn a_leader_in_the_zone_names_no_other_replica() {
    let zones = five_zones();
    assert_eq!(preferred_replica("b", 2, &[1, 2, 3, 4, 5], &zones, |_| true), None);
    assert_eq!(preferred_replica("a", 1, &[1, 2, 3, 4, 5], &zones, |_| true), None);
}

/// Through the node's fetch path: a leader names a preferred replica only
/// to a fetch that names a zone, and only one the node judged current.
#[test]
fn a_fetch_without_zone_gets_no_preferred_replica() {
    Sim::new(4).run(|rt| async move {
        let mut five = Five::new(&rt).await;
        let all = [1, 2, 3, 4, 5];
        five.campaign(1);
        five.run(6, &all, Some(1), |_, _| true).await;
        assert_eq!(five.get(1).role(), Role::Leader);
        let mut groups = five.nodes.remove(&1).unwrap();
        let streams = [StreamConfig { name: "orders".into(), resource_id: 7, partitions: vec![G] }];
        let addrs = BTreeMap::new();
        let zones = five_zones();
        let current = BTreeMap::from([(G, BTreeSet::from([3, 4]))]);
        let view = ClusterView {
            streams: &streams,
            queues: &[],
            exchanges: &[],
            deleted: &NOTHING_DELETED,
            group_session: Duration::from_secs(45),
            group_heartbeat: Duration::from_secs(5),
            admin: AdminView::default(),
            client_addrs: &addrs,
            zones: &zones,
            coordinator: None,
            node: NodeView::default(),
            now: rt.now(),
            unix_ms: 0,
            access: &OPEN,
            lagging: &NOT_LAGGING,
            current_voters: &current,
            metadata_behind: false,
        };
        let mut clients = Clients::default();
        let mut ask = async |zone: Option<&str>| {
            let outbox = Arc::new(Outbox::default());
            let fetch = Request::Fetch(lotse_proto::FetchRequest {
                max_wait_ms: 0,
                min_bytes: 1,
                max_bytes: 1 << 20,
                isolation: lotse_proto::isolation::COMMITTED,
                resources: vec![lotse_proto::FetchResource {
                    resource_id: 7,
                    partitions: vec![lotse_proto::FetchPartition {
                        partition: 0,
                        fetch_offset: 0,
                        leader_term: 0,
                        max_bytes: 1 << 20,
                    }],
                }],
                allow_follower: false,
                zone: zone.map(String::from),
            });
            let header = RequestHeader { api_key: ApiKey::FETCH, api_version: 0, correlation_id: 1, flags: 0 };
            let request = ClientRequest {
                outbox: outbox.clone(),
                header,
                request: fetch,
                principal: Principal::Anonymous,
                mechanism: 0,
                read_at_least: Vec::new(),
                dialect: Dialect::Native,
            };
            clients.handle(request, &view, &mut groups).await.unwrap();
            let frame = outbox.queue.lock().unwrap().pop_front().expect("answered at once");
            let Response::Fetch(f) = lotse_proto::decode_response(frame, ApiKey::FETCH).unwrap().1 else { panic!() };
            f.resources[0].partitions[0].clone()
        };
        let p = ask(None).await;
        assert_eq!((p.error, p.preferred_replica), (ErrorCode::NONE, None));
        let p = ask(Some("b")).await;
        assert_eq!((p.error, p.preferred_replica), (ErrorCode::NONE, Some(3)), "node 2 is not current");
        assert_eq!(ask(Some("c")).await.preferred_replica, Some(4));
        assert_eq!(ask(Some("a")).await.preferred_replica, None, "the leader is in the zone");
    });
}

/// Zone reads (the zone reads design, section 2): five voters of the
/// metadata group `G`, node 1 leading, a queue created through it and
/// applied everywhere.
async fn five_with_a_queue(rt: &SimRuntime) -> (Five, u64) {
    let mut five = Five::new(rt).await;
    let all = [1, 2, 3, 4, 5];
    five.campaign(1);
    five.run(6, &all, Some(1), |_, _| true).await;
    assert_eq!(five.get(1).role(), Role::Leader);
    let lagging = BTreeSet::new();
    let view = zone_view(rt, Some(G), None, &lagging, &OPEN);
    let mut clients = Clients::default();
    let request = Request::CreateQueue(lotse_proto::CreateQueueRequest {
        tenant: crate::DEFAULT_TENANT.into(),
        name: "work".into(),
        priority_levels: 1,
        single_active: false,
        dlq: None,
        replication: 1,
        configs: vec![("max.deliveries".into(), "3".into())],
    });
    let outbox = Arc::new(Outbox::default());
    let header = RequestHeader { api_key: request.api_key(), api_version: 0, correlation_id: 1, flags: 0 };
    let req = ClientRequest {
        outbox: outbox.clone(),
        header,
        request,
        principal: Principal::Anonymous,
        mechanism: 0,
        read_at_least: Vec::new(),
        dialect: Dialect::Native,
    };
    clients.handle(req, &view, five.nodes.get_mut(&1).unwrap()).await.unwrap();
    five.run(8, &all, Some(1), |_, _| true).await;
    let id = five.nodes[&1][&G].metadata().id_of("work").expect("created");
    for n in all {
        assert_eq!(five.nodes[&n][&G].applied(), five.nodes[&1][&G].applied(), "node {n} applied it all");
    }
    (five, id)
}

/// A view of a node in the zone reads tests: `metadata` and `coordinator`
/// the groups it hosts, `lagging` its lagging groups.
fn zone_view<'a>(
    rt: &SimRuntime,
    metadata: Option<GroupId>,
    coordinator: Option<GroupId>,
    lagging: &'a BTreeSet<GroupId>,
    access: &'a crate::access::Access,
) -> ClusterView<'a> {
    static ADDRS: BTreeMap<NodeId, String> = BTreeMap::new();
    static VOTERS: BTreeMap<GroupId, Vec<NodeId>> = BTreeMap::new();
    ClusterView {
        streams: &[],
        queues: &[],
        exchanges: &[],
        deleted: &NOTHING_DELETED,
        group_session: Duration::from_secs(45),
        group_heartbeat: Duration::from_secs(5),
        admin: AdminView { metadata, nodes: &[1], configured_groups: 1, voters: &VOTERS, ..AdminView::default() },
        client_addrs: &ADDRS,
        zones: &NO_ZONES,
        coordinator,
        node: NodeView::default(),
        now: rt.now(),
        unix_ms: 0,
        access,
        lagging,
        current_voters: &NO_CURRENT,
        metadata_behind: false,
    }
}

/// Asks node `n` of `five` once, with `read_at_least`, as `principal`.
async fn zone_ask(
    five: &mut Five,
    n: NodeId,
    view: &ClusterView<'_>,
    request: Request,
    read_at_least: Vec<lotse_proto::GroupIndex>,
    principal: Principal,
) -> Response {
    let (outbox, key) = (Arc::new(Outbox::default()), request.api_key());
    let header = RequestHeader { api_key: key, api_version: 0, correlation_id: 1, flags: 0 };
    let req = ClientRequest {
        outbox: outbox.clone(),
        header,
        request,
        principal,
        mechanism: 0,
        read_at_least,
        dialect: Dialect::Native,
    };
    let mut clients = Clients::default();
    clients.handle(req, view, five.nodes.get_mut(&n).unwrap()).await.unwrap();
    match &drain(&outbox, key).0[..] {
        [r] => r.clone(),
        other => panic!("expected one answer, got {other:?}"),
    }
}

fn describe_configs(id: u64) -> Request {
    Request::DescribeConfigs(lotse_proto::DescribeConfigsRequest { resource_ids: vec![id] })
}

fn at(group: GroupId, index: u64) -> Vec<lotse_proto::GroupIndex> {
    vec![lotse_proto::GroupIndex { group, index }]
}

#[test]
fn a_follower_serves_a_read_at_or_below_its_applied_index() {
    Sim::new(21).run(|rt| async move {
        let (mut five, id) = five_with_a_queue(&rt).await;
        let lagging = BTreeSet::new();
        let view = zone_view(&rt, Some(G), None, &lagging, &OPEN);
        let applied = five.nodes[&2][&G].applied();
        let leader = zone_ask(&mut five, 1, &view, describe_configs(id), Vec::new(), Principal::Anonymous).await;
        for index in [applied, applied - 1] {
            let follower =
                zone_ask(&mut five, 2, &view, describe_configs(id), at(G, index), Principal::Anonymous).await;
            let Response::DescribeConfigs(d) = &follower else { panic!("{follower:?}") };
            assert_eq!(d.error, ErrorCode::NONE);
            assert!(d.resources[0].configs.iter().any(|c| c.key == "max.deliveries" && c.value == "3"), "{d:?}");
            assert_eq!(follower, leader, "the follower answers what the leader does from the same state");
        }
    });
}

#[test]
fn a_follower_refuses_a_read_above_its_applied_index() {
    Sim::new(22).run(|rt| async move {
        let (mut five, id) = five_with_a_queue(&rt).await;
        let lagging = BTreeSet::new();
        let view = zone_view(&rt, Some(G), None, &lagging, &OPEN);
        let applied = five.nodes[&2][&G].applied();
        let r = zone_ask(&mut five, 2, &view, describe_configs(id), at(G, applied + 1), Principal::Anonymous).await;
        let Response::DescribeConfigs(d) = &r else { panic!("{r:?}") };
        assert_eq!(d.error, ErrorCode::NOT_LEADER);
        assert_eq!(d.leader_hint.map(|h| h.leader), Some(1), "it names the leader");
        assert!(d.resources.is_empty());
    });
}

#[test]
fn a_lagging_follower_refuses_a_read() {
    Sim::new(23).run(|rt| async move {
        let (mut five, id) = five_with_a_queue(&rt).await;
        let lagging = BTreeSet::from([G]);
        let view = zone_view(&rt, Some(G), None, &lagging, &OPEN);
        let r = zone_ask(&mut five, 2, &view, describe_configs(id), at(G, 0), Principal::Anonymous).await;
        let Response::DescribeConfigs(d) = &r else { panic!("{r:?}") };
        assert_eq!((d.error, d.leader_hint.map(|h| h.leader)), (ErrorCode::NOT_LEADER, Some(1)));
        // The leader is never lagging: it serves what it has.
        let r = zone_ask(&mut five, 1, &view, describe_configs(id), at(G, 0), Principal::Anonymous).await;
        let Response::DescribeConfigs(d) = &r else { panic!("{r:?}") };
        assert_eq!(d.error, ErrorCode::NONE);
    });
}

#[test]
fn a_read_at_zero_is_served_by_a_current_follower() {
    Sim::new(24).run(|rt| async move {
        let (mut five, id) = five_with_a_queue(&rt).await;
        let lagging = BTreeSet::new();
        let view = zone_view(&rt, Some(G), None, &lagging, &OPEN);
        let r = zone_ask(&mut five, 3, &view, describe_configs(id), at(G, 0), Principal::Anonymous).await;
        let Response::DescribeConfigs(d) = &r else { panic!("{r:?}") };
        assert_eq!(d.error, ErrorCode::NONE);
        // Every zone read of the metadata group is served the same way.
        let reads = [
            Request::DescribeNodes(lotse_proto::DescribeNodesRequest { applied_at_least: None }),
            Request::DescribeUsers(lotse_proto::DescribeUsersRequest::default()),
            Request::DescribeTokens(lotse_proto::DescribeTokensRequest { owner: None }),
            Request::DescribeCertificates(lotse_proto::DescribeCertificatesRequest),
            Request::DescribeCertificateRequests(lotse_proto::DescribeCertificateRequestsRequest),
            Request::DescribeUpgrade(lotse_proto::DescribeUpgradeRequest),
            Request::DescribeTenants(lotse_proto::DescribeTenantsRequest),
            Request::DescribeRoleBindings(lotse_proto::DescribeRoleBindingsRequest),
        ];
        let applied = five.nodes[&3][&G].applied();
        for read in reads {
            let served = zone_ask(&mut five, 3, &view, read.clone(), at(G, 0), Principal::Anonymous).await;
            assert_eq!(error_of(&served), (ErrorCode::NONE, None), "{read:?}");
            let refused = zone_ask(&mut five, 3, &view, read.clone(), at(G, applied + 1), Principal::Anonymous).await;
            assert_eq!(error_of(&refused), (ErrorCode::NOT_LEADER, Some(1)), "{read:?}");
        }
    });
}

/// The error and leader hint of an admin read's answer.
fn error_of(r: &Response) -> (ErrorCode, Option<u32>) {
    let (error, hint) = match r {
        Response::DescribeNodes(d) => (d.error, d.leader_hint),
        Response::DescribeUsers(d) => (d.error, d.leader_hint),
        Response::DescribeTokens(d) => (d.error, d.leader_hint),
        Response::DescribeCertificates(d) => (d.error, d.leader_hint),
        Response::DescribeCertificateRequests(d) => (d.error, d.leader_hint),
        Response::DescribeUpgrade(d) => (d.error, d.leader_hint),
        Response::DescribeTenants(d) => (d.error, d.leader_hint),
        Response::DescribeRoleBindings(d) => (d.error, d.leader_hint),
        Response::DescribeConfigs(d) => (d.error, d.leader_hint),
        Response::Refused { code, .. } => (*code, None),
        other => panic!("{other:?}"),
    };
    (error, hint.map(|h| h.leader))
}

#[test]
fn a_read_without_the_tag_still_needs_the_leader() {
    Sim::new(25).run(|rt| async move {
        let (mut five, id) = five_with_a_queue(&rt).await;
        let lagging = BTreeSet::new();
        let view = zone_view(&rt, Some(G), None, &lagging, &OPEN);
        let r = zone_ask(&mut five, 2, &view, describe_configs(id), Vec::new(), Principal::Anonymous).await;
        assert_eq!(error_of(&r), (ErrorCode::NOT_LEADER, Some(1)));
        // A tag for another group does not count for this one.
        let r = zone_ask(&mut five, 2, &view, describe_configs(id), at(G + 1, 0), Principal::Anonymous).await;
        assert_eq!(error_of(&r), (ErrorCode::NOT_LEADER, Some(1)));
        // Tenants and role bindings answer from any node without the tag, as before.
        for read in [
            Request::DescribeTenants(lotse_proto::DescribeTenantsRequest),
            Request::DescribeRoleBindings(lotse_proto::DescribeRoleBindingsRequest),
        ] {
            let r = zone_ask(&mut five, 2, &view, read, Vec::new(), Principal::Anonymous).await;
            assert_eq!(error_of(&r), (ErrorCode::NONE, None));
        }
    });
}

/// A follower behind the client's index says NOT_LEADER, not UNAUTHORIZED:
/// the role bindings it would judge by may be older than what the client
/// saw, and the client then asks the leader.
#[test]
fn a_follower_behind_refuses_before_it_judges_access() {
    Sim::new(26).run(|rt| async move {
        let (mut five, id) = five_with_a_queue(&rt).await;
        let auth = crate::AuthConfig { required: true, ..crate::AuthConfig::none() };
        let access = crate::access::Access::build(&auth, &[], &crate::metadata::MetadataState::default());
        let user = Principal::User { name: "u".into(), groups: Vec::new() };
        let lagging = BTreeSet::new();
        let view = zone_view(&rt, Some(G), None, &lagging, &access);
        let applied = five.nodes[&2][&G].applied();
        for read in metadata_zone_reads(id) {
            let r = zone_ask(&mut five, 2, &view, read.clone(), at(G, applied + 1), user.clone()).await;
            assert_eq!(error_of(&r), (ErrorCode::NOT_LEADER, Some(1)), "{read:?}");
            // Caught up, it judges access, and answers what that allows.
            let r = zone_ask(&mut five, 2, &view, read.clone(), at(G, applied), user.clone()).await;
            assert_ne!(error_of(&r).0, ErrorCode::NOT_LEADER, "{read:?}");
        }
        // This user may not list users.
        let read = Request::DescribeUsers(lotse_proto::DescribeUsersRequest::default());
        let r = zone_ask(&mut five, 2, &view, read, at(G, applied), user).await;
        assert!(matches!(r, Response::Refused { code: ErrorCode::UNAUTHORIZED, .. }), "{r:?}");
    });
}

/// The nine zone reads of the metadata group, `DescribeConfigs` of `id`.
fn metadata_zone_reads(id: u64) -> [Request; 9] {
    [
        describe_configs(id),
        Request::DescribeNodes(lotse_proto::DescribeNodesRequest { applied_at_least: None }),
        Request::DescribeUsers(lotse_proto::DescribeUsersRequest::default()),
        Request::DescribeTokens(lotse_proto::DescribeTokensRequest { owner: None }),
        Request::DescribeCertificates(lotse_proto::DescribeCertificatesRequest),
        Request::DescribeCertificateRequests(lotse_proto::DescribeCertificateRequestsRequest),
        Request::DescribeUpgrade(lotse_proto::DescribeUpgradeRequest),
        Request::DescribeTenants(lotse_proto::DescribeTenantsRequest),
        Request::DescribeRoleBindings(lotse_proto::DescribeRoleBindingsRequest),
    ]
}

#[test]
fn offset_fetch_on_a_coordinator_voter_serves_its_applied_offsets() {
    Sim::new(27).run(|rt| async move {
        let mut five = Five::new(&rt).await;
        let all = [1, 2, 3, 4, 5];
        five.campaign(1);
        five.run(6, &all, Some(1), |_, _| true).await;
        let committed = crate::groups::Committed { offset: 9, leader_term: 0, metadata: None };
        let record = crate::groups::offsets_record("g", &[((7, 0), committed)]).unwrap();
        five.nodes.get_mut(&1).unwrap().get_mut(&G).unwrap().propose_internal(record).unwrap();
        five.run(8, &all, Some(1), |_, _| true).await;
        let applied = five.nodes[&3][&G].applied();
        assert_eq!(applied, five.nodes[&1][&G].applied());
        let lagging = BTreeSet::new();
        let view = zone_view(&rt, None, Some(G), &lagging, &OPEN);
        let fetch = Request::OffsetFetch(lotse_proto::OffsetFetchRequest {
            group_id: "g".into(),
            tenant: crate::DEFAULT_TENANT.into(),
            require_stable: false,
            resources: vec![lotse_proto::TxnResource { resource_id: 7, partitions: vec![0] }],
        });
        let part = |r: &Response| {
            let Response::OffsetFetch(o) = r else { panic!("{r:?}") };
            let p = &o.resources[0].partitions[0];
            (p.error, p.offset)
        };
        let leader = zone_ask(&mut five, 1, &view, fetch.clone(), Vec::new(), Principal::Anonymous).await;
        assert_eq!(part(&leader), (ErrorCode::NONE, 9));
        let r = zone_ask(&mut five, 3, &view, fetch.clone(), at(G, applied), Principal::Anonymous).await;
        assert_eq!(r, leader, "the voter answers what the leader does");
        let r = zone_ask(&mut five, 3, &view, fetch.clone(), at(G, applied + 1), Principal::Anonymous).await;
        assert_eq!(part(&r).0, ErrorCode::NOT_LEADER);
        let r = zone_ask(&mut five, 3, &view, fetch.clone(), Vec::new(), Principal::Anonymous).await;
        assert_eq!(part(&r).0, ErrorCode::NOT_LEADER, "without the tag only the leader serves");
        let lagging = BTreeSet::from([G]);
        let view = zone_view(&rt, None, Some(G), &lagging, &OPEN);
        let r = zone_ask(&mut five, 3, &view, fetch, at(G, 0), Principal::Anonymous).await;
        assert_eq!(part(&r).0, ErrorCode::NOT_LEADER, "a lagging voter does not serve");
    });
}

/// A follower of the coordinator group judges an `OffsetFetch`'s access by
/// its metadata group's role bindings: one that has not applied the grant
/// the client saw refuses as a follower behind, not with UNAUTHORIZED, and
/// serves once it has.
#[test]
fn offset_fetch_on_a_follower_waits_for_the_metadata_index_before_it_judges_access() {
    const C: GroupId = 2;
    Sim::new(28).run(|rt| async move {
        let mut five = Five::new(&rt).await;
        let all = [1, 2, 3, 4, 5];
        for id in all {
            let cfg = Config { pre_vote: false, ..Config::new(id, vec![1, 2, 3, 4, 5]) };
            let disk = rt.node(&format!("n{id}"));
            let options = crate::ReplicaOptions::default();
            let r = Replica::open_with(disk, "c", cfg, Nothing, LogConfig::default(), options).await.unwrap();
            five.nodes.get_mut(&id).unwrap().insert(C, r);
        }
        // Node 1 leads both groups; the coordinator group holds an offset.
        for g in [G, C] {
            five.group = g;
            five.campaign(1);
            five.run(6, &all, Some(1), |_, _| true).await;
            assert_eq!(five.get(1).role(), Role::Leader);
        }
        let committed = crate::groups::Committed { offset: 9, leader_term: 0, metadata: None };
        let record = crate::groups::offsets_record("g", &[((7, 0), committed)]).unwrap();
        five.nodes.get_mut(&1).unwrap().get_mut(&C).unwrap().propose_internal(record).unwrap();
        five.run(8, &all, Some(1), |_, _| true).await;
        let c = five.nodes[&2][&C].applied();
        // User u becomes a cluster admin at metadata index m, which node 2
        // does not hear of.
        five.group = G;
        let grant = crate::metadata::Change::SetBindings {
            add: vec![lotse_auth::roles::RoleBinding {
                subject: lotse_auth::roles::Subject::User("u".into()),
                role: lotse_auth::roles::Role::ClusterAdmin,
                tenant: String::new(),
                prefix: String::new(),
            }],
            remove: Vec::new(),
        };
        five.nodes.get_mut(&1).unwrap().get_mut(&G).unwrap().propose_internal(crate::metadata::record(&grant)).unwrap();
        five.run(8, &all, Some(1), |from, to| from != 2 && to != 2).await;
        let m = five.nodes[&1][&G].applied();
        assert!(five.nodes[&2][&G].applied() < m, "node 2 has not applied the grant");
        let auth = crate::AuthConfig { required: true, ..crate::AuthConfig::none() };
        let user = Principal::User { name: "u".into(), groups: Vec::new() };
        let fetch = Request::OffsetFetch(lotse_proto::OffsetFetchRequest {
            group_id: "g".into(),
            tenant: crate::DEFAULT_TENANT.into(),
            require_stable: false,
            resources: vec![lotse_proto::TxnResource { resource_id: 7, partitions: vec![0] }],
        });
        let part = |r: &Response| {
            let Response::OffsetFetch(o) = r else { panic!("{r:?}") };
            let p = &o.resources[0].partitions[0];
            (p.error, p.offset)
        };
        let tags = vec![lotse_proto::GroupIndex { group: C, index: c }, lotse_proto::GroupIndex { group: G, index: m }];
        let lagging = BTreeSet::new();
        let ask = async |five: &mut Five, n: NodeId| {
            let access = crate::access::Access::build(&auth, &[], five.nodes[&n][&G].metadata());
            let view = zone_view(&rt, Some(G), Some(C), &lagging, &access);
            zone_ask(five, n, &view, fetch.clone(), tags.clone(), user.clone()).await
        };
        let r = ask(&mut five, 2).await;
        assert_eq!(part(&r).0, ErrorCode::NOT_LEADER, "behind on the metadata group: {r:?}");
        // Without the grant node 2 would refuse access, as it does with
        // only the coordinator index named.
        let access = crate::access::Access::build(&auth, &[], five.nodes[&2][&G].metadata());
        let view = zone_view(&rt, Some(G), Some(C), &lagging, &access);
        let r = zone_ask(&mut five, 2, &view, fetch.clone(), at(C, c), user.clone()).await;
        assert!(matches!(r, Response::Refused { code: ErrorCode::UNAUTHORIZED, .. }), "{r:?}");
        // The coordinator leader serves as without the tag.
        assert_eq!(part(&ask(&mut five, 1).await), (ErrorCode::NONE, 9));
        // Once node 2 applied the grant, it serves.
        five.run(8, &all, Some(1), |_, _| true).await;
        assert!(five.nodes[&2][&G].applied() >= m);
        assert_eq!(part(&ask(&mut five, 2).await), (ErrorCode::NONE, 9));
    });
}

/// Cuts node 1, the leader of `G`, off and elects node 2 among the other
/// four, which commits an entry of its new term. Node 1 hears nothing and
/// still thinks it leads, as a leader does for up to about two election
/// timeouts, or longer when its process pauses. Returns node 2's applied
/// index, which node 1 has not reached.
async fn depose_node_1(five: &mut Five) -> u64 {
    let rest = [2, 3, 4, 5];
    five.campaign(2);
    five.run(8, &rest, Some(2), |_, _| true).await;
    assert_eq!(five.get(2).role(), Role::Leader);
    assert_eq!(five.get(1).role(), Role::Leader, "node 1 has not noticed");
    let newer = five.nodes[&2][&G].applied();
    assert!(five.nodes[&1][&G].applied() < newer, "node 1 has not applied the new term's entry");
    newer
}

/// A leader deposed without knowing it that has applied less than the
/// client saw refuses a zone read with NOT_LEADER and no hint, which would
/// name itself; the new leader serves it (ADR 0141, section 2).
#[test]
fn a_deposed_leader_behind_the_client_refuses_a_read() {
    Sim::new(29).run(|rt| async move {
        let (mut five, id) = five_with_a_queue(&rt).await;
        let old = five.nodes[&1][&G].applied();
        let newer = depose_node_1(&mut five).await;
        let lagging = BTreeSet::new();
        let view = zone_view(&rt, Some(G), None, &lagging, &OPEN);
        for read in metadata_zone_reads(id) {
            let r = zone_ask(&mut five, 1, &view, read.clone(), at(G, newer), Principal::Anonymous).await;
            assert_eq!(error_of(&r), (ErrorCode::NOT_LEADER, None), "{read:?}");
            let r = zone_ask(&mut five, 2, &view, read.clone(), at(G, newer), Principal::Anonymous).await;
            assert_eq!(error_of(&r).0, ErrorCode::NONE, "the new leader serves: {read:?}");
        }
        // What the client saw node 1 has applied: it still serves that,
        // as an untagged read is served (docs/status.md).
        let r = zone_ask(&mut five, 1, &view, describe_configs(id), at(G, old), Principal::Anonymous).await;
        assert_eq!(error_of(&r), (ErrorCode::NONE, None));
    });
}

/// The same for an `OffsetFetch` at a deposed coordinator leader: a member
/// that took a partition over at the new leader never reads the older
/// offset there.
#[test]
fn a_deposed_coordinator_behind_the_client_refuses_an_offset_fetch() {
    Sim::new(30).run(|rt| async move {
        let mut five = Five::new(&rt).await;
        let all = [1, 2, 3, 4, 5];
        five.campaign(1);
        five.run(6, &all, Some(1), |_, _| true).await;
        let committed = crate::groups::Committed { offset: 9, leader_term: 0, metadata: None };
        let record = crate::groups::offsets_record("g", &[((7, 0), committed)]).unwrap();
        five.nodes.get_mut(&1).unwrap().get_mut(&G).unwrap().propose_internal(record).unwrap();
        five.run(8, &all, Some(1), |_, _| true).await;
        let newer = depose_node_1(&mut five).await;
        // The new leader commits the offset the next owner went on from.
        let committed = crate::groups::Committed { offset: 12, leader_term: 0, metadata: None };
        let record = crate::groups::offsets_record("g", &[((7, 0), committed)]).unwrap();
        five.nodes.get_mut(&2).unwrap().get_mut(&G).unwrap().propose_internal(record).unwrap();
        five.run(8, &[2, 3, 4, 5], Some(2), |_, _| true).await;
        let newer = five.nodes[&2][&G].applied().max(newer);
        let lagging = BTreeSet::new();
        let view = zone_view(&rt, None, Some(G), &lagging, &OPEN);
        let fetch = Request::OffsetFetch(lotse_proto::OffsetFetchRequest {
            group_id: "g".into(),
            tenant: crate::DEFAULT_TENANT.into(),
            require_stable: false,
            resources: vec![lotse_proto::TxnResource { resource_id: 7, partitions: vec![0] }],
        });
        let part = |r: &Response| {
            let Response::OffsetFetch(o) = r else { panic!("{r:?}") };
            let p = &o.resources[0].partitions[0];
            (p.error, p.offset)
        };
        let r = zone_ask(&mut five, 1, &view, fetch.clone(), at(G, newer), Principal::Anonymous).await;
        assert_eq!(part(&r).0, ErrorCode::NOT_LEADER, "never the older offset 9: {r:?}");
        let r = zone_ask(&mut five, 2, &view, fetch, at(G, newer), Principal::Anonymous).await;
        assert_eq!(part(&r), (ErrorCode::NONE, 12));
    });
}

/// Responses in `outbox` with their header tags, decoded as answers to
/// `key`.
fn drain_tagged(outbox: &Outbox, key: ApiKey) -> Vec<(lotse_proto::FrameTags, Response)> {
    let frames: Vec<Bytes> = outbox.queue.lock().unwrap().drain(..).collect();
    frames
        .into_iter()
        .filter(|f| !lotse_proto::is_push(f))
        .map(|f| {
            let (_, tags, r) = lotse_proto::decode_response_tagged(f, key).unwrap();
            (tags, r)
        })
        .collect()
}

/// The index `tags` name for `group`, if any.
fn applied_of(tags: &lotse_proto::FrameTags, group: GroupId) -> Option<u64> {
    tags.applied.iter().find(|e| e.group == group).map(|e| e.index)
}

/// A single-voter replica of a group, led and with its first entries
/// applied.
async fn single_led(rt: &SimRuntime, dir: &str) -> Replica<SimRuntime, Nothing> {
    let r = Replica::open(rt.clone(), dir, Config::new(1, vec![1]), Nothing, LogConfig::default()).await.unwrap();
    let mut r = r;
    for _ in 0..40 {
        r.raft().tick();
        r.process().await.unwrap();
    }
    assert_eq!(r.raft_ref().role(), Role::Leader);
    r
}

/// Handles `request` on the node of `groups`, runs a few rounds, and
/// returns its one answer with the header tags. Also returns the last
/// index of `group`'s log right after the request was handled: the entry
/// of a write it proposed.
async fn ask_tagged(
    clients: &mut Clients,
    groups: &mut Groups,
    view: &ClusterView<'_>,
    request: Request,
    group: GroupId,
) -> (lotse_proto::FrameTags, Response, u64) {
    let (outbox, key) = (Arc::new(Outbox::default()), request.api_key());
    let header = RequestHeader { api_key: key, api_version: 0, correlation_id: 1, flags: 0 };
    let req = ClientRequest {
        outbox: outbox.clone(),
        header,
        request,
        principal: Principal::Anonymous,
        mechanism: 0,
        read_at_least: Vec::new(),
        dialect: Dialect::Native,
    };
    clients.handle(req, view, groups).await.unwrap();
    let entry = groups[&group].raft_ref().last_index();
    for _ in 0..5 {
        for r in groups.values_mut() {
            r.process().await.unwrap();
        }
        clients.after_round(view, groups).await.unwrap();
    }
    match drain_tagged(&outbox, key).as_slice() {
        [(tags, r)] => (tags.clone(), r.clone(), entry),
        other => panic!("expected one answer, got {other:?}"),
    }
}

fn metadata_view<'a>(rt: &SimRuntime, voters: &'a BTreeMap<GroupId, Vec<NodeId>>) -> ClusterView<'a> {
    static ADDRS: BTreeMap<NodeId, String> = BTreeMap::new();
    ClusterView {
        streams: &[],
        queues: &[],
        exchanges: &[],
        deleted: &NOTHING_DELETED,
        group_session: Duration::from_secs(1),
        group_heartbeat: Duration::from_millis(100),
        admin: AdminView { metadata: Some(G), nodes: &[1], configured_groups: 1, voters, ..AdminView::default() },
        client_addrs: &ADDRS,
        zones: &NO_ZONES,
        coordinator: None,
        node: NodeView::default(),
        now: rt.now(),
        unix_ms: 0,
        access: &OPEN,
        lagging: &NOT_LAGGING,
        current_voters: &NO_CURRENT,
        metadata_behind: false,
    }
}

#[test]
fn a_metadata_write_answer_carries_the_index_it_applied_at() {
    // A client that reads its write from a follower names this index, so
    // the follower answers only once it holds the write (zone reads design,
    // section 2).
    Sim::new(11).run(|rt| async move {
        let mut groups: Groups = BTreeMap::from([(G, single_led(&rt, "m").await)]);
        let voters = BTreeMap::new();
        let view = metadata_view(&rt, &voters);
        let mut clients = Clients::default();
        let request = Request::CreateStream(lotse_proto::CreateStreamRequest {
            name: "orders".into(),
            tenant: crate::DEFAULT_TENANT.into(),
            partitions: 1,
            replication: 1,
            configs: Vec::new(),
        });
        let (tags, r, entry) = ask_tagged(&mut clients, &mut groups, &view, request, G).await;
        let Response::Create(c) = r else { panic!("{r:?}") };
        assert_eq!(c.error, ErrorCode::NONE);
        assert!(groups[&G].metadata().id_of("orders").is_some());
        let applied = applied_of(&tags, G).expect("the metadata group's index");
        assert!(applied >= entry, "answered at {applied}, the create is at {entry}");
        assert_eq!(tags.applied.len(), 1, "only the metadata group: {tags:?}");
    });
}

#[test]
fn metadata_carries_applied() {
    Sim::new(12).run(|rt| async move {
        let mut groups: Groups = BTreeMap::from([(G, single_led(&rt, "m").await)]);
        let voters = BTreeMap::new();
        let view = metadata_view(&rt, &voters);
        let mut clients = Clients::default();
        let request = Request::Metadata(lotse_proto::MetadataRequest { names: Vec::new() });
        let applied = groups[&G].applied();
        let (tags, r, _) = ask_tagged(&mut clients, &mut groups, &view, request, G).await;
        assert!(matches!(r, Response::Metadata(_)), "{r:?}");
        assert_eq!(applied_of(&tags, G), Some(applied));
    });
}

#[test]
fn a_heartbeat_answer_carries_the_coordinator_index() {
    // A member that takes over a partition reads its committed offset next:
    // the heartbeat that hands it over must name at least the index of the
    // previous owner's last commit, so a follower in its zone answers only
    // with that commit applied (zone reads design, section 2).
    const C: GroupId = 2;
    Sim::new(13).run(|rt| async move {
        let mut groups: Groups = BTreeMap::from([(C, single_led(&rt, "c").await)]);
        let streams = [StreamConfig { name: "in".into(), resource_id: 7, partitions: vec![20, 21] }];
        let addrs = BTreeMap::new();
        let view = ClusterView {
            streams: &streams,
            queues: &[],
            exchanges: &[],
            deleted: &NOTHING_DELETED,
            group_session: Duration::from_secs(1),
            group_heartbeat: Duration::from_millis(100),
            admin: AdminView::default(),
            client_addrs: &addrs,
            zones: &NO_ZONES,
            coordinator: Some(C),
            node: NodeView::default(),
            now: rt.now(),
            unix_ms: 0,
            access: &OPEN,
            lagging: &NOT_LAGGING,
            current_voters: &NO_CURRENT,
            metadata_behind: false,
        };
        let mut clients = Clients::default();
        let heartbeat_owning = |member: &str, epoch: i32, owned: Option<Vec<u32>>| {
            Request::GroupHeartbeat(lotse_proto::GroupHeartbeatRequest {
                tenant: lotse_proto::DEFAULT_TENANT.into(),
                group_id: "g".into(),
                member_id: member.into(),
                member_epoch: epoch,
                rebalance_timeout_ms: 100,
                subscribed: (epoch == 0).then(|| vec![7]),
                owned: owned.map(|p| vec![lotse_proto::TxnResource { resource_id: 7, partitions: p }]),
                instance_id: None,
                subscribed_pattern: None,
            })
        };
        let heartbeat = |member: &str, epoch: i32| heartbeat_owning(member, epoch, None);
        let (_, r, _) = ask_tagged(&mut clients, &mut groups, &view, heartbeat("", 0), C).await;
        let Response::GroupHeartbeat(a) = r else { panic!("{r:?}") };
        assert_eq!(a.assignment.as_ref().map(|r| r[0].partitions.len()), Some(2));
        let commit = Request::CommitOffsets(lotse_proto::CommitOffsetsRequest {
            tenant: lotse_proto::DEFAULT_TENANT.into(),
            group_id: "g".into(),
            member_id: a.member_id.clone(),
            member_epoch: a.member_epoch,
            resources: vec![lotse_proto::OffsetCommitResource {
                resource_id: 7,
                partitions: vec![lotse_proto::OffsetCommitPartition {
                    partition: 0,
                    offset: 9,
                    leader_term: 0,
                    metadata: None,
                }],
            }],
        });
        let (tags, r, entry) = ask_tagged(&mut clients, &mut groups, &view, commit, C).await;
        let Response::CommitOffsets(c) = r else { panic!("{r:?}") };
        assert_eq!(c.resources[0].partitions[0].error, ErrorCode::NONE);
        assert!(applied_of(&tags, C).is_some_and(|i| i >= entry), "the commit's own answer: {tags:?} vs {entry}");
        // A heartbeat that changes nothing is answered at once, without a
        // write of its own.
        let (outbox, key) = (Arc::new(Outbox::default()), ApiKey::GROUP_HEARTBEAT);
        let header = RequestHeader { api_key: key, api_version: 0, correlation_id: 1, flags: 0 };
        let request = heartbeat_owning(&a.member_id, a.member_epoch, Some(vec![0, 1]));
        let req = ClientRequest {
            outbox: outbox.clone(),
            header,
            request,
            principal: Principal::Anonymous,
            mechanism: 0,
            read_at_least: Vec::new(),
            dialect: Dialect::Native,
        };
        clients.handle(req, &view, &mut groups).await.unwrap();
        match drain_tagged(&outbox, key).as_slice() {
            [(tags, Response::GroupHeartbeat(h))] => {
                assert_eq!(h.error, ErrorCode::NONE);
                let applied = applied_of(tags, C).expect("the coordinator group's index");
                assert!(applied >= entry, "answered at once at {applied}, the commit is at {entry}");
            }
            other => panic!("expected an answer at once, got {other:?}"),
        }
        // Any member's next heartbeat, a new one's included.
        for (member, epoch) in [(String::new(), 0), (a.member_id.clone(), a.member_epoch)] {
            let (tags, r, _) = ask_tagged(&mut clients, &mut groups, &view, heartbeat(&member, epoch), C).await;
            assert!(matches!(r, Response::GroupHeartbeat(_)), "{r:?}");
            let applied = applied_of(&tags, C).expect("the coordinator group's index");
            assert!(applied >= entry, "{member:?} answered at {applied}, the commit is at {entry}");
        }
    });
}

#[test]
fn find_coordinator_names_the_voters() {
    Sim::new(14).run(|rt| async move {
        let mut five = Five::new(&rt).await;
        let all = [1, 2, 3, 4, 5];
        five.campaign(1);
        five.run(6, &all, Some(1), |_, _| true).await;
        assert_eq!(five.get(1).role(), Role::Leader);
        let addrs: BTreeMap<NodeId, String> = all.iter().map(|n| (*n, format!("n{n}:9092"))).collect();
        let mut view = zone_view(&rt, None, Some(G), &NOT_LAGGING, &OPEN);
        view.client_addrs = &addrs;
        for n in [1, 3] {
            let request = Request::FindCoordinator(lotse_proto::FindCoordinatorRequest {
                key_type: lotse_proto::coordinator::GROUP,
                key: "g".into(),
            });
            let r = zone_ask(&mut five, n, &view, request, Vec::new(), Principal::Anonymous).await;
            let Response::FindCoordinator(f) = r else { panic!("{r:?}") };
            assert_eq!((f.error, f.node_id), (ErrorCode::NONE, 1), "node {n}");
            assert_eq!(f.voters, vec![1, 2, 3, 4, 5], "node {n}");
        }
    });
}

#[test]
fn a_follower_zone_read_carries_its_applied_index() {
    Sim::new(15).run(|rt| async move {
        let (mut five, id) = five_with_a_queue(&rt).await;
        let view = zone_view(&rt, Some(G), None, &NOT_LAGGING, &OPEN);
        let applied = five.nodes[&2][&G].applied();
        let (outbox, key) = (Arc::new(Outbox::default()), ApiKey::DESCRIBE_CONFIGS);
        let header = RequestHeader { api_key: key, api_version: 0, correlation_id: 1, flags: 0 };
        let req = ClientRequest {
            outbox: outbox.clone(),
            header,
            request: describe_configs(id),
            principal: Principal::Anonymous,
            mechanism: 0,
            read_at_least: at(G, applied),
            dialect: Dialect::Native,
        };
        Clients::default().handle(req, &view, five.nodes.get_mut(&2).unwrap()).await.unwrap();
        match drain_tagged(&outbox, key).as_slice() {
            [(tags, Response::DescribeConfigs(d))] => {
                assert_eq!(d.error, ErrorCode::NONE);
                assert_eq!(applied_of(tags, G), Some(applied));
            }
            other => panic!("expected one answer, got {other:?}"),
        }
    });
}

/// A node whose metadata state may be behind its leader's (after a restart,
/// before it has caught up) does not call a name unknown: it answers
/// `NOT_LEADER`, retriable, and the client asks the other nodes. A node that
/// is current says `UNKNOWN_RESOURCE` (ADR 0145).
#[test]
fn a_node_behind_does_not_call_a_name_unknown() {
    Sim::new(14).run(|rt| async move {
        let mut groups: Groups = BTreeMap::from([(G, single_led(&rt, "m").await)]);
        let voters = BTreeMap::new();
        for (behind, expected) in [(false, ErrorCode::UNKNOWN_RESOURCE), (true, ErrorCode::NOT_LEADER)] {
            let view = ClusterView { metadata_behind: behind, ..metadata_view(&rt, &voters) };
            let mut clients = Clients::default();
            let request = Request::Metadata(lotse_proto::MetadataRequest { names: vec!["nowhere".into()] });
            let (_, r, _) = ask_tagged(&mut clients, &mut groups, &view, request, G).await;
            let Response::Metadata(m) = r else { panic!("{r:?}") };
            assert_eq!(m.resources[0].error, expected, "behind: {behind}");
            assert!(m.resources[0].error.retriable() == behind);
        }
    });
}

mod behind;
mod share;
mod throttling;

#[test]
fn a_request_is_named_without_formatting_what_it_carries() {
    // A denied 16 MiB produce must not be formatted whole just for its name.
    struct Huge;
    impl std::fmt::Debug for Huge {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            f.write_str("Produce")?;
            f.write_str("(")?;
            panic!("formatted past the name");
        }
    }
    assert_eq!(super::debug_head(&Huge), "Produce");
    let req = Request::DescribeTenants(lotse_proto::DescribeTenantsRequest);
    assert_eq!(super::request_name(&req), "DescribeTenants");
}

/// A topic's create, with its settings, segment age and stored Kafka configs, is one metadata record, and so is a
/// change of all three (ADR 0150): a create whose answer is lost or refused never leaves a stream without what it
/// was created with. Below cluster version 0.5 the stored configs are refused and nothing is written.
#[test]
fn a_topic_s_create_and_alter_are_one_record_each() {
    for version in [crate::version::AUDIT_SINCE, crate::version::KAFKA_SINCE] {
        Sim::new(9).run(|rt| async move {
            let cfg = Config::new(1, vec![1]);
            let r = Replica::open(rt.clone(), "m", cfg, Nothing, LogConfig::default()).await.unwrap();
            let mut groups: Groups = BTreeMap::from([(G, r)]);
            for _ in 0..40 {
                let replica = groups.get_mut(&G).unwrap();
                replica.raft().tick();
                replica.process().await.unwrap();
            }
            {
                let replica = groups.get_mut(&G).unwrap();
                replica
                    .propose_internal(crate::metadata::record(&crate::metadata::Change::SetClusterVersion { version }))
                    .unwrap();
                for _ in 0..3 {
                    replica.process().await.unwrap();
                }
            }
            let addrs = BTreeMap::new();
            let voters = BTreeMap::new();
            let mut clients = Clients::default();
            // One request: its answer, and how many records it proposed.
            let ask = async |clients: &mut Clients, groups: &mut Groups, request: Request| {
                let view = ClusterView {
                    streams: &[],
                    queues: &[],
                    exchanges: &[],
                    deleted: &NOTHING_DELETED,
                    group_session: Duration::from_secs(1),
                    group_heartbeat: Duration::from_millis(100),
                    admin: AdminView {
                        metadata: Some(G),
                        nodes: &[1],
                        configured_groups: 1,
                        voters: &voters,
                        ..AdminView::default()
                    },
                    client_addrs: &addrs,
                    zones: &NO_ZONES,
                    coordinator: None,
                    node: NodeView::default(),
                    now: rt.now(),
                    unix_ms: 0,
                    access: &OPEN,
                    lagging: &NOT_LAGGING,
                    current_voters: &NO_CURRENT,
                    metadata_behind: false,
                };
                let before = groups[&G].raft_ref().last_index();
                let (outbox, key) = (Arc::new(Outbox::default()), request.api_key());
                let header = RequestHeader { api_key: key, api_version: 0, correlation_id: 1, flags: 0 };
                let req = ClientRequest {
                    outbox: outbox.clone(),
                    header,
                    request,
                    principal: Principal::Anonymous,
                    mechanism: 0,
                    read_at_least: Vec::new(),
                    dialect: Dialect::Native,
                };
                clients.handle(req, &view, groups).await.unwrap();
                let proposed = groups[&G].raft_ref().last_index() - before;
                for _ in 0..5 {
                    groups.get_mut(&G).unwrap().process().await.unwrap();
                    clients.after_round(&view, groups).await.unwrap();
                }
                let [answer] = &drain(&outbox, key).0[..] else { panic!("one answer") };
                (answer.clone(), proposed)
            };
            let configs = |pairs: &[(&str, &str)]| pairs.iter().map(|(k, v)| (k.to_string(), v.to_string())).collect();
            let create = Request::CreateStream(lotse_proto::CreateStreamRequest {
                name: "topic".into(),
                tenant: crate::DEFAULT_TENANT.into(),
                partitions: 1,
                replication: 1,
                configs: configs(&[("retention.ms", "60000"), ("segment.ms", "120000"), ("compression.type", "zstd")]),
            });
            let (answer, proposed) = ask(&mut clients, &mut groups, create).await;
            let Response::Create(created) = answer else { panic!("{answer:?}") };
            if version < crate::version::KAFKA_SINCE {
                assert_ne!(created.error, ErrorCode::NONE, "refused below 0.5: {created:?}");
                assert_eq!(proposed, 0, "nothing written");
                assert!(groups[&G].metadata().streams.is_empty());
                return;
            }
            assert_eq!(created.error, ErrorCode::NONE, "{created:?}");
            assert_eq!(proposed, 1, "the create is one record");
            let id = created.resource_id;
            let state = groups[&G].metadata();
            assert_eq!(state.streams[&id].settings.retention_ms, Some(60_000));
            assert_eq!(state.segment_ms.get(&id), Some(&120_000));
            assert_eq!(state.kafka_configs[&id].get("compression.type").map(String::as_str), Some("zstd"));

            let alter = Request::AlterConfigs(lotse_proto::AlterConfigsRequest {
                resource_id: id,
                set: configs(&[("retention.bytes", "4096"), ("segment.ms", "180000"), ("preallocate", "true")]),
                delete: vec!["compression.type".into()],
            });
            let (answer, proposed) = ask(&mut clients, &mut groups, alter).await;
            let Response::Admin(altered) = answer else { panic!("{answer:?}") };
            assert_eq!(altered.error, ErrorCode::NONE, "{altered:?}");
            assert_eq!(proposed, 1, "the change is one record");
            let state = groups[&G].metadata();
            assert_eq!(state.streams[&id].settings.retention_bytes, Some(4096));
            assert_eq!(state.segment_ms.get(&id), Some(&180_000));
            assert_eq!(state.kafka_configs[&id], BTreeMap::from([("preallocate".to_string(), "true".to_string())]));
        });
    }
}

/// min.insync.replicas (ADR 0150): when a committed produce is answered.
#[test]
fn a_committed_produce_waits_for_copies_only_above_a_majority() {
    use CopiesWait::{Answer, TooFew, Wait};
    let never = || -> Option<usize> { panic!("nothing to count up to a majority") };
    // Up to a majority, commit alone proves the copies: answered, also by a
    // node deposed since, which can no longer count them. Without this a
    // Kafka producer without idempotence would send it again and write it twice.
    assert_eq!(copies_wait(1, 2, never, false), Answer);
    assert_eq!(copies_wait(2, 2, never, false), Answer, "RF 3, min 2");
    assert_eq!(copies_wait(2, 2, || None, true), Answer, "RF 3, min 2, deposed");
    assert_eq!(copies_wait(3, 3, || None, false), Answer, "RF 5, min 3, deposed");
    // Above a majority: answered once that many hold it, else wait, and at
    // the deadline or once they can no longer be counted, too few.
    assert_eq!(copies_wait(3, 2, || Some(3), false), Answer);
    assert_eq!(copies_wait(3, 2, || Some(2), false), Wait);
    assert_eq!(copies_wait(3, 2, || Some(2), true), TooFew);
    assert_eq!(copies_wait(3, 2, || None, false), TooFew, "deposed: cannot count");
}

/// A new metadata leader that has not applied an entry of its term yet may
/// still list a node whose removal committed under the old one (ADR 0152):
/// it refuses a `Forward` with `NOT_LEADER`, which the forwarding node
/// takes as "nothing done", before it judges who sent it.
#[test]
fn a_metadata_leader_behind_refuses_a_forward() {
    Sim::new(11).run(|rt| async move {
        let cfg = Config::new(1, vec![1]);
        let r = Replica::open(rt.clone(), "m", cfg, Nothing, LogConfig::default()).await.unwrap();
        let mut groups: Groups = BTreeMap::from([(G, r)]);
        for _ in 0..40 {
            let replica = groups.get_mut(&G).unwrap();
            replica.raft().tick();
            replica.process().await.unwrap();
        }
        assert_eq!(groups[&G].raft_ref().role(), Role::Leader);
        let (addrs, voters) = (BTreeMap::new(), BTreeMap::new());
        // Node 2 is still listed in this leader's state.
        let members =
            BTreeMap::from([(1, ("n1:7000".into(), "n1:9000".into())), (2, ("n2:7000".into(), "n2:9000".into()))]);
        let inner = Request::CreateStream(lotse_proto::CreateStreamRequest {
            name: "orders".into(),
            tenant: crate::DEFAULT_TENANT.into(),
            partitions: 1,
            replication: 1,
            configs: Vec::new(),
        });
        let forward = Request::Forward(lotse_proto::ForwardRequest {
            principal: "alice".into(),
            mechanism: lotse_proto::session_mechanism::SCRAM_SHA_512,
            idp_groups: Vec::new(),
            peer: "10.1.1.1:5000".into(),
            request: lotse_proto::encode_request(3, &inner),
            kafka_topic: None,
        });
        for behind in [true, false] {
            let view = ClusterView {
                zones: &NO_ZONES,
                streams: &[],
                queues: &[],
                exchanges: &[],
                deleted: &NOTHING_DELETED,
                group_session: Duration::from_secs(1),
                group_heartbeat: Duration::from_millis(100),
                admin: AdminView {
                    metadata: Some(G),
                    nodes: &[1, 2],
                    configured_groups: 1,
                    voters: &voters,
                    members: &members,
                    ..AdminView::default()
                },
                client_addrs: &addrs,
                coordinator: None,
                node: NodeView::default(),
                now: rt.now(),
                unix_ms: 0,
                access: &OPEN,
                lagging: &NOT_LAGGING,
                current_voters: &NO_CURRENT,
                metadata_behind: behind,
            };
            let (outbox, key) = (Arc::new(Outbox::default()), forward.api_key());
            let header = RequestHeader { api_key: key, api_version: 0, correlation_id: 1, flags: 0 };
            let req = ClientRequest {
                outbox: outbox.clone(),
                header,
                request: forward.clone(),
                principal: Principal::Node(2),
                mechanism: 0,
                read_at_least: Vec::new(),
                dialect: Dialect::Native,
            };
            let mut clients = Clients::default();
            clients.handle(req, &view, &mut groups).await.unwrap();
            let refused_not_leader = drain(&outbox, key)
                .0
                .iter()
                .any(|r| matches!(r, Response::Refused { code, .. } if *code == ErrorCode::NOT_LEADER));
            assert_eq!(refused_not_leader, behind, "behind: {behind}");
        }
    });
}

/// A read_committed fetch of stream 7, partition 0, from offset 0.
fn committed_fetch() -> Request {
    Request::Fetch(lotse_proto::FetchRequest {
        max_wait_ms: 0,
        min_bytes: 1,
        max_bytes: 1 << 20,
        isolation: lotse_proto::isolation::COMMITTED,
        resources: vec![lotse_proto::FetchResource {
            resource_id: 7,
            partitions: vec![lotse_proto::FetchPartition {
                partition: 0,
                fetch_offset: 0,
                leader_term: 0,
                max_bytes: 1 << 20,
            }],
        }],
        allow_follower: false,
        zone: None,
    })
}

/// The marker of producer 9's decision `decision` at epoch 5 for stream 7.
fn decision_marker(decision: Option<u64>, coordinator_epoch: u32) -> Request {
    Request::WriteTxnMarkers(lotse_proto::WriteTxnMarkersRequest {
        markers: vec![lotse_proto::TxnMarker {
            producer_id: 9,
            producer_epoch: 5,
            commit: true,
            coordinator_epoch,
            decision,
            resources: vec![lotse_proto::TxnResource { resource_id: 7, partitions: vec![0] }],
        }],
    })
}

/// Review Focus 1 (ADR 0155): leader 1 appends the marker of a version-1
/// decision and the producer's next transaction at the same epoch; node 2
/// takes over and gets the same marker again, as a retried
/// `WriteTxnMarkers` brings it. It is done, nothing is appended, and the
/// next transaction stays open.
#[test]
fn a_retried_same_epoch_marker_on_a_new_leader_closes_nothing() {
    Sim::new(31).run(|rt| async move {
        let mut five = Five::new(&rt).await;
        let all = [1, 2, 3, 4, 5];
        five.campaign(1);
        five.run(6, &all, Some(1), |_, _| true).await;
        assert_eq!(five.get(1).role(), Role::Leader);
        let a = five.nodes.get_mut(&1).unwrap().get_mut(&G).unwrap();
        a.propose(transactional_batch(9, 5, 0)).unwrap(); // transaction N
        let marked = a.propose_marker(9, 5, true, 1, Some(1)).unwrap();
        assert!(matches!(marked, crate::replica::MarkerOutcome::Proposed { .. }), "{marked:?}");
        let next = a.propose(transactional_batch(9, 5, 1)).unwrap(); // transaction N+1
        let next_offset = next.first - 1;
        five.run(8, &all, Some(1), |_, _| true).await;
        for n in all {
            assert_eq!(five.nodes[&n][&G].applied(), next.last, "node {n} applied everything");
        }

        five.campaign(2);
        five.run(8, &all, Some(2), |_, _| true).await;
        assert_eq!(five.get(2).role(), Role::Leader);
        let mut groups = five.nodes.remove(&2).unwrap();
        let streams = [StreamConfig { name: "orders".into(), resource_id: 7, partitions: vec![G] }];
        let addrs = BTreeMap::new();
        let view = ClusterView {
            streams: &streams,
            queues: &[],
            exchanges: &[],
            deleted: &NOTHING_DELETED,
            group_session: Duration::from_secs(45),
            group_heartbeat: Duration::from_secs(5),
            admin: AdminView::default(),
            client_addrs: &addrs,
            zones: &NO_ZONES,
            coordinator: None,
            node: NodeView::default(),
            now: rt.now(),
            unix_ms: 0,
            access: &OPEN,
            lagging: &NOT_LAGGING,
            current_voters: &NO_CURRENT,
            metadata_behind: false,
        };
        let mut clients = Clients::default();
        let outbox = Arc::new(Outbox::default());
        let ask = async |clients: &mut Clients, groups: &mut Groups, request: Request| {
            let key = request.api_key();
            let header = RequestHeader { api_key: key, api_version: 0, correlation_id: 1, flags: 0 };
            let req = ClientRequest {
                outbox: outbox.clone(),
                header,
                request,
                principal: Principal::Anonymous,
                mechanism: 0,
                read_at_least: Vec::new(),
                dialect: Dialect::Native,
            };
            clients.handle(req, &view, groups).await.unwrap();
            for _ in 0..3 {
                groups.get_mut(&G).unwrap().process().await.unwrap();
                clients.after_round(&view, groups).await.unwrap();
            }
            match &drain(&outbox, key).0[..] {
                [r] => r.clone(),
                other => panic!("expected one answer, got {other:?}"),
            }
        };
        let before = groups[&G].raft_ref().last_index();
        let Response::WriteTxnMarkers(w) = ask(&mut clients, &mut groups, decision_marker(Some(1), 1)).await else {
            panic!()
        };
        assert_eq!(w.markers[0].resources[0].partitions[0].error, ErrorCode::NONE, "answered as done");
        assert_eq!(groups[&G].raft_ref().last_index(), before, "nothing appended");
        let Response::Fetch(f) = ask(&mut clients, &mut groups, committed_fetch()).await else { panic!() };
        let p = &f.resources[0].partitions[0];
        assert_eq!(p.error, ErrorCode::NONE);
        assert_eq!(p.last_stable_offset, next_offset, "the read stops at the open transaction");
        assert!(p.aborted_txns.is_empty(), "nothing aborted");
        // Decision 2 closes it: appended, and answered once the others hear
        // it, which they do not here.
        let header = RequestHeader { api_key: ApiKey::WRITE_TXN_MARKERS, api_version: 0, correlation_id: 2, flags: 0 };
        let req = ClientRequest {
            outbox: outbox.clone(),
            header,
            request: decision_marker(Some(2), 1),
            principal: Principal::Anonymous,
            mechanism: 0,
            read_at_least: Vec::new(),
            dialect: Dialect::Native,
        };
        clients.handle(req, &view, &mut groups).await.unwrap();
        assert_eq!(groups[&G].raft_ref().last_index(), before + 1, "decision 2's marker appended");
    });
}

/// One replica of group `G` that leads and is both the metadata and the
/// coordinator group, at cluster version `version`.
async fn coordinator_at(rt: &SimRuntime, version: u32) -> Groups {
    let mut r = single(rt).await;
    lead(&mut r).await;
    r.propose_internal(crate::metadata::record(&crate::metadata::Change::SetClusterVersion { version })).unwrap();
    for _ in 0..3 {
        r.process().await.unwrap();
    }
    assert_eq!(r.metadata().writes(crate::version::KAFKA_SINCE), version >= crate::version::KAFKA_SINCE);
    BTreeMap::from([(G, r)])
}

/// Writes `meta` for transactional id `t` straight into the coordinator.
async fn put_txn(groups: &mut Groups, meta: &crate::coordinator::TxnMeta) {
    let r = groups.get_mut(&G).unwrap();
    r.propose_internal(crate::coordinator::record("t", meta, true).unwrap()).unwrap();
    for _ in 0..3 {
        r.process().await.unwrap();
    }
    assert_eq!(r.coordinator().get("t"), Some(meta));
}

fn txn_meta(phase: crate::coordinator::Phase) -> crate::coordinator::TxnMeta {
    crate::coordinator::TxnMeta {
        producer_id: 42,
        epoch: 5,
        phase,
        timeout_ms: 60_000,
        partitions: BTreeSet::from([(7, 0)]),
        offsets: Default::default(),
        same_epoch: true,
        decisions: 3,
        prev_producer_id: 0,
        last_epoch: None,
        offset_groups: None,
    }
}

/// Drives the coordinator of `groups` through native requests at times the
/// test chooses; the marker jobs of each round are kept.
struct CoordDriver {
    clients: Clients,
    outbox: Arc<Outbox>,
    jobs: Vec<MarkerJob>,
    now: Instant,
    /// The coordinator group: `G`, unless a test keeps it apart.
    coordinator: GroupId,
    /// Stream 7 has a second partition, `G + 1`.
    two_partitions: bool,
    /// What the node knows to be deleted.
    deleted: &'static crate::metadata::Deleted,
    /// Tenants, resources and rights as the node knows them.
    access: &'static crate::access::Access,
    /// Groups whose replica here may be behind.
    lagging: &'static BTreeSet<GroupId>,
    /// The node's metadata state may be behind.
    behind: bool,
    /// The wall clock.
    unix_ms: u64,
    /// The streams, where a test makes its own.
    streams: Option<&'static [StreamConfig]>,
}

impl CoordDriver {
    fn new(rt: &SimRuntime) -> CoordDriver {
        CoordDriver {
            clients: Clients::default(),
            outbox: Arc::new(Outbox::default()),
            jobs: Vec::new(),
            now: rt.now(),
            coordinator: G,
            two_partitions: false,
            deleted: &NOTHING_DELETED,
            access: &KNOWN,
            lagging: &NOT_LAGGING,
            behind: false,
            unix_ms: 0,
            streams: None,
        }
    }

    /// The view of a node that leads `G`, which is both the metadata and the coordinator group, at the driver's time.
    fn view(&self) -> ClusterView<'static> {
        static STREAMS: std::sync::LazyLock<[StreamConfig; 1]> =
            std::sync::LazyLock::new(|| [StreamConfig { name: "orders".into(), resource_id: 7, partitions: vec![G] }]);
        static TWO: std::sync::LazyLock<[StreamConfig; 1]> = std::sync::LazyLock::new(|| {
            [StreamConfig { name: "orders".into(), resource_id: 7, partitions: vec![G, G + 1] }]
        });
        static ADDRS: BTreeMap<NodeId, String> = BTreeMap::new();
        static VOTERS: BTreeMap<GroupId, Vec<NodeId>> = BTreeMap::new();
        ClusterView {
            streams: self.streams.unwrap_or(if self.two_partitions { &TWO[..] } else { &STREAMS[..] }),
            queues: &[],
            exchanges: &[],
            deleted: self.deleted,
            group_session: Duration::from_secs(45),
            group_heartbeat: Duration::from_secs(5),
            admin: AdminView {
                metadata: Some(G),
                nodes: &[1],
                configured_groups: 1,
                voters: &VOTERS,
                ..AdminView::default()
            },
            client_addrs: &ADDRS,
            zones: &NO_ZONES,
            coordinator: Some(self.coordinator),
            node: NodeView::default(),
            now: self.now,
            unix_ms: self.unix_ms,
            access: self.access,
            lagging: self.lagging,
            current_voters: &NO_CURRENT,
            metadata_behind: self.behind,
        }
    }

    /// Runs three rounds of `G` and the coordinator.
    async fn rounds(&mut self, groups: &mut Groups) {
        let view = self.view();
        for _ in 0..3 {
            groups.get_mut(&G).unwrap().process().await.unwrap();
            self.jobs.extend(self.clients.after_round(&view, groups).await.unwrap());
        }
    }

    /// A Kafka client's `InitProducerId` for `t` as the coordinator serves it (`init_transactional` with `kafka`),
    /// and its native answer once the rounds after it ran.
    async fn kafka_init(&mut self, groups: &mut Groups, kafka: coord::KafkaInit) -> lotse_proto::InitProducerResponse {
        let view = self.view();
        let lotse_proto::Request::InitProducer(req) = native_init() else { unreachable!() };
        self.clients.init_transactional(self.outbox.clone(), 1, req, "t".into(), &view, groups, Some(kafka));
        self.rounds(groups).await;
        match &drain(&self.outbox, ApiKey::INIT_PRODUCER).0[..] {
            [Response::InitProducer(r)] => r.clone(),
            other => panic!("expected one answer, got {other:?}"),
        }
    }

    async fn ask(&mut self, groups: &mut Groups, request: Option<Request>) -> Option<Response> {
        let view = self.view();
        let key = request.as_ref().map(Request::api_key);
        if let Some(request) = request {
            let header = RequestHeader { api_key: request.api_key(), api_version: 0, correlation_id: 1, flags: 0 };
            let req = ClientRequest {
                outbox: self.outbox.clone(),
                header,
                request,
                principal: Principal::Anonymous,
                mechanism: 0,
                read_at_least: Vec::new(),
                dialect: Dialect::Native,
            };
            self.clients.handle(req, &view, groups).await.unwrap();
        }
        for _ in 0..3 {
            groups.get_mut(&G).unwrap().process().await.unwrap();
            self.jobs.extend(self.clients.after_round(&view, groups).await.unwrap());
        }
        let key = key?;
        match &drain(&self.outbox, key).0[..] {
            [r] => Some(r.clone()),
            other => panic!("expected one answer, got {other:?}"),
        }
    }
}

fn native_init() -> Request {
    Request::InitProducer(lotse_proto::InitProducerRequest {
        tenant: lotse_proto::DEFAULT_TENANT.into(),
        txn_id: Some("t".into()),
        txn_timeout_ms: 100,
    })
}

fn native_add(producer_id: u64, producer_epoch: u16) -> Request {
    Request::AddPartitionsToTxn(lotse_proto::AddPartitionsToTxnRequest {
        tenant: lotse_proto::DEFAULT_TENANT.into(),
        txn_id: "t".into(),
        producer_id,
        producer_epoch,
        resources: vec![lotse_proto::TxnResource { resource_id: 7, partitions: vec![0] }],
    })
}

fn native_end(producer_id: u64, producer_epoch: u16, commit: bool) -> Request {
    Request::EndTxn(lotse_proto::EndTxnRequest {
        tenant: lotse_proto::DEFAULT_TENANT.into(),
        txn_id: "t".into(),
        producer_id,
        producer_epoch,
        commit,
    })
}

/// A transaction holds a group's offsets for a Kafka `TxnOffsetCommit` below version 5 only while it is ongoing and
/// `AddOffsetsToTxn` added the group; one that records no groups (a record of version 2 or 3, ADR 0155) holds any
/// group while it is ongoing, as before.
#[test]
fn a_transaction_holds_only_the_groups_add_offsets_to_txn_added() {
    use super::kafka::txn::holds_offsets_of;
    use crate::coordinator::Phase;
    let added = |groups: &[&str]| Some(groups.iter().map(|g| g.to_string()).collect::<BTreeSet<_>>());
    let ongoing = |offset_groups| crate::coordinator::TxnMeta { offset_groups, ..txn_meta(Phase::Ongoing) };
    assert!(holds_offsets_of(Some(&ongoing(added(&["readers"]))), "readers"));
    assert!(!holds_offsets_of(Some(&ongoing(added(&["others"]))), "readers"), "another group");
    assert!(!holds_offsets_of(Some(&ongoing(added(&[]))), "readers"), "only data partitions");
    assert!(holds_offsets_of(Some(&ongoing(None)), "readers"), "no groups recorded: any group, as before");
    assert!(!holds_offsets_of(None, "readers"));
    for phase in [Phase::Empty, Phase::PrepareCommit, Phase::PrepareAbort, Phase::CompleteCommit, Phase::CompleteAbort]
    {
        for offset_groups in [None, added(&["readers"])] {
            let m = crate::coordinator::TxnMeta { offset_groups, ..txn_meta(phase) };
            assert!(!holds_offsets_of(Some(&m), "readers"), "{phase:?} holds nothing");
        }
    }
}

/// Which transactions start recording their groups: one a Kafka request opens while the record may take the form of
/// 0.5, never a native one, and never one whose form would depend on a version this node cannot tell (ADR 0164); an
/// ongoing transaction keeps what it records.
#[test]
fn only_a_kafka_transaction_under_0_5_records_its_groups() {
    use crate::client::Version;
    use crate::coordinator::Phase;
    let native = crate::coordinator::TxnMeta { same_epoch: false, decisions: 0, ..txn_meta(Phase::CompleteCommit) };
    assert!(!native.has_kafka_fields());
    let written = txn_meta(Phase::CompleteCommit);
    assert!(written.has_kafka_fields());
    for (m, kafka, version, want) in [
        (&native, true, Version::InForce, Some(BTreeSet::new())),
        (&native, true, Version::Unknown, None),
        (&native, true, Version::NotYet, None),
        (&written, true, Version::Unknown, Some(BTreeSet::new())),
        (&native, false, Version::InForce, None),
        (&written, false, Version::InForce, None),
    ] {
        assert_eq!(coord::offset_groups_after(m, kafka, version), want, "kafka {kafka}, {version:?}, {m:?}");
    }
    let recorded = Some(BTreeSet::from(["readers".to_string()]));
    let ongoing = crate::coordinator::TxnMeta { offset_groups: recorded.clone(), ..txn_meta(Phase::Ongoing) };
    for kafka in [false, true] {
        assert_eq!(coord::offset_groups_after(&ongoing, kafka, Version::Unknown), recorded);
    }
    let untracked = txn_meta(Phase::Ongoing);
    assert_eq!(coord::offset_groups_after(&untracked, true, Version::InForce), None, "an ongoing one stays untracked");
}

/// A native transaction records no groups, so its records keep the native form while 0.4 is in force and after it.
#[test]
fn a_native_transaction_records_no_groups() {
    for version in [crate::version::AUDIT_SINCE, crate::version::KAFKA_SINCE] {
        Sim::new(33).run(move |rt| async move {
            let mut groups = coordinator_at(&rt, version).await;
            let mut d = CoordDriver::new(&rt);
            let Some(Response::InitProducer(p)) = d.ask(&mut groups, Some(native_init())).await else { panic!() };
            assert_eq!(p.error, ErrorCode::NONE);
            let Some(Response::AddPartitionsToTxn(a)) =
                d.ask(&mut groups, Some(native_add(p.producer_id, p.producer_epoch))).await
            else {
                panic!()
            };
            assert!(a.resources.iter().flat_map(|r| &r.partitions).all(|p| p.error == ErrorCode::NONE), "{a:?}");
            let m = groups[&G].coordinator().get("t").cloned().unwrap();
            assert_eq!(m.phase, crate::coordinator::Phase::Ongoing);
            assert_eq!(m.offset_groups, None, "version {version}");
            assert!(!m.has_kafka_fields(), "version {version}: a native record");
        });
    }
}

/// While 0.4 is in force no meta can keep the epoch (`coordinator::record`
/// refuses one, ADR 0155), and the marker job reads the decision from the
/// meta alone: native transactions write version-0 markers.
#[test]
fn a_marker_job_carries_no_decision_while_0_4_is_in_force() {
    Sim::new(32).run(|rt| async move {
        let mut groups = coordinator_at(&rt, crate::version::AUDIT_SINCE).await;
        assert_eq!(
            crate::coordinator::record("t", &txn_meta(crate::coordinator::Phase::PrepareCommit), false),
            Err(crate::groups::Unwritten::BeforeKafka)
        );
        let mut d = CoordDriver::new(&rt);
        let Some(Response::InitProducer(p)) = d.ask(&mut groups, Some(native_init())).await else { panic!() };
        assert_eq!(p.error, ErrorCode::NONE);
        let Some(Response::AddPartitionsToTxn(_)) =
            d.ask(&mut groups, Some(native_add(p.producer_id, p.producer_epoch))).await
        else {
            panic!()
        };
        let Some(Response::EndTxn(e)) =
            d.ask(&mut groups, Some(native_end(p.producer_id, p.producer_epoch, true))).await
        else {
            panic!()
        };
        assert_eq!(e.error, ErrorCode::NONE);
        assert_eq!(d.jobs.len(), 1, "one marker job");
        assert_eq!(d.jobs[0].decision, None);
        assert_eq!(d.jobs[0].epoch, p.producer_epoch + 1, "the epoch was raised instead");
    });
}

/// A same-epoch decision's marker job carries the decision count; a
/// decision that raises the epoch carries none.
#[test]
fn a_marker_job_carries_the_decision_of_a_same_epoch_meta() {
    Sim::new(33).run(|rt| async move {
        let mut groups = coordinator_at(&rt, crate::version::KAFKA_SINCE).await;
        put_txn(&mut groups, &txn_meta(crate::coordinator::Phase::PrepareCommit)).await;
        let mut d = CoordDriver::new(&rt);
        d.ask(&mut groups, None).await;
        assert_eq!(d.jobs.len(), 1);
        assert_eq!((d.jobs[0].decision, d.jobs[0].epoch, d.jobs[0].commit), (Some(3), 5, true));
    });
}

/// The partition keys its last decision by producer id alone (ADR 0155), so
/// the count never starts over: an `InitProducer` that raises the epoch
/// keeps it, and only clears `same_epoch`.
#[test]
fn a_reinit_keeps_the_decision_count() {
    Sim::new(34).run(|rt| async move {
        let mut groups = coordinator_at(&rt, crate::version::KAFKA_SINCE).await;
        put_txn(&mut groups, &txn_meta(crate::coordinator::Phase::CompleteCommit)).await;
        let mut d = CoordDriver::new(&rt);
        let Some(Response::InitProducer(p)) = d.ask(&mut groups, Some(native_init())).await else { panic!() };
        assert_eq!((p.error, p.producer_id, p.producer_epoch), (ErrorCode::NONE, 42, 6));
        let m = groups[&G].coordinator().get("t").unwrap().clone();
        assert_eq!((m.decisions, m.same_epoch, m.epoch), (3, false, 6));
    });
}

/// `same_epoch` describes one decision: a transaction that moves on (added
/// to again, aborted by its timeout or by a new instance, ended natively)
/// drops it, so no marker of a raised epoch carries a stale decision.
#[test]
fn a_phase_that_moves_on_clears_same_epoch() {
    use crate::coordinator::Phase;
    Sim::new(35).run(|rt| async move {
        // Added to again after a same-epoch commit, then ended natively.
        let mut groups = coordinator_at(&rt, crate::version::KAFKA_SINCE).await;
        put_txn(&mut groups, &txn_meta(Phase::CompleteCommit)).await;
        let mut d = CoordDriver::new(&rt);
        let Some(Response::AddPartitionsToTxn(a)) = d.ask(&mut groups, Some(native_add(42, 5))).await else { panic!() };
        assert_eq!(a.resources[0].partitions[0].error, ErrorCode::NONE);
        let m = groups[&G].coordinator().get("t").unwrap().clone();
        assert_eq!((m.phase, m.same_epoch, m.decisions), (Phase::Ongoing, false, 3));
        let Some(Response::EndTxn(e)) = d.ask(&mut groups, Some(native_end(42, 5, true))).await else { panic!() };
        assert_eq!(e.error, ErrorCode::NONE);
        assert_eq!(d.jobs.last().map(|j| (j.decision, j.epoch)), Some((None, 6)));

        // An ongoing transaction left with the flag: its timeout's abort,
        // and a new instance's, raise the epoch without a decision.
        for by_init in [false, true] {
            let mut groups = coordinator_at(&rt, crate::version::KAFKA_SINCE).await;
            put_txn(&mut groups, &crate::coordinator::TxnMeta { timeout_ms: 100, ..txn_meta(Phase::Ongoing) }).await;
            let mut d = CoordDriver::new(&rt);
            if by_init {
                let Some(Response::InitProducer(p)) = d.ask(&mut groups, Some(native_init())).await else { panic!() };
                assert_eq!(p.error, ErrorCode::CONCURRENT_TRANSACTIONS);
            } else {
                d.ask(&mut groups, None).await;
                d.now = d.now + Duration::from_secs(1);
                d.ask(&mut groups, None).await;
            }
            let m = groups[&G].coordinator().get("t").unwrap().clone();
            assert!(matches!(m.phase, Phase::PrepareAbort | Phase::CompleteAbort), "by_init {by_init}: {m:?}");
            assert_eq!((m.same_epoch, m.decisions, m.epoch), (false, 3, 6), "by_init {by_init}");
            assert_eq!(d.jobs.last().map(|j| j.decision), Some(None), "by_init {by_init}");
        }
    });
}

fn meta_at(producer_id: u64, epoch: u16, phase: crate::coordinator::Phase) -> crate::coordinator::TxnMeta {
    crate::coordinator::TxnMeta {
        producer_id,
        epoch,
        phase,
        timeout_ms: 60_000,
        partitions: BTreeSet::new(),
        offsets: Default::default(),
        same_epoch: false,
        decisions: 0,
        prev_producer_id: 0,
        last_epoch: None,
        offset_groups: None,
    }
}

const KAFKA_INIT: coord::KafkaTxn = coord::KafkaTxn { api_key: 22, version: 4 };

fn kafka_init(expected: Option<(u64, u16)>) -> coord::KafkaInit {
    coord::KafkaInit { txn: KAFKA_INIT, expected }
}

/// The order of Kafka's `handleAddPartitionsToTransaction`, which the native coordinator always had: a change in
/// flight first, then an unknown id, another producer id and another epoch, and a decision being carried out only
/// after them, so a fenced producer is told it is fenced also while the transaction it lost is being decided.
#[test]
fn txn_refusal_checks_a_change_in_flight_first_and_a_decided_phase_after_id_and_epoch() {
    use crate::coordinator::Phase;
    use coord::{TxnRefusal, txn_refusal};
    let ongoing = meta_at(5, 2, Phase::Ongoing);
    assert_eq!(txn_refusal(None, true, 5, 2), Some(TxnRefusal::Concurrent), "in flight, before unknown");
    assert_eq!(txn_refusal(Some(&ongoing), true, 6, 1), Some(TxnRefusal::Concurrent), "in flight, before fenced");
    for phase in [Phase::PrepareCommit, Phase::PrepareAbort] {
        let deciding = meta_at(5, 2, phase);
        assert_eq!(txn_refusal(Some(&deciding), false, 6, 2), Some(TxnRefusal::OtherProducer), "{phase:?}");
        assert_eq!(txn_refusal(Some(&deciding), false, 5, 1), Some(TxnRefusal::Fenced), "{phase:?}");
        assert_eq!(txn_refusal(Some(&deciding), false, 5, 2), Some(TxnRefusal::Concurrent), "{phase:?}");
        assert_eq!(txn_refusal(Some(&deciding), true, 6, 1), Some(TxnRefusal::Concurrent), "{phase:?} in flight");
    }
    assert_eq!(txn_refusal(None, false, 5, 2), Some(TxnRefusal::UnknownId));
    assert_eq!(txn_refusal(Some(&ongoing), false, 6, 2), Some(TxnRefusal::OtherProducer));
    assert_eq!(txn_refusal(Some(&ongoing), false, 6, 1), Some(TxnRefusal::OtherProducer), "the id before the epoch");
    assert_eq!(txn_refusal(Some(&ongoing), false, 5, 1), Some(TxnRefusal::Fenced), "an older epoch");
    assert_eq!(txn_refusal(Some(&ongoing), false, 5, 3), Some(TxnRefusal::Fenced), "a newer one too");
    assert_eq!(txn_refusal(Some(&ongoing), false, 5, 2), None);
    for phase in [Phase::Empty, Phase::CompleteCommit, Phase::CompleteAbort] {
        assert_eq!(txn_refusal(Some(&meta_at(5, 2, phase)), false, 5, 2), None, "{phase:?}");
    }
    // What a native client has always been answered.
    assert_eq!(TxnRefusal::UnknownId.native(), ErrorCode::INVALID_TXN_STATE);
    assert_eq!(TxnRefusal::OtherProducer.native(), ErrorCode::PRODUCER_FENCED);
    assert_eq!(TxnRefusal::Fenced.native(), ErrorCode::PRODUCER_FENCED);
    assert_eq!(TxnRefusal::Concurrent.native(), ErrorCode::CONCURRENT_TRANSACTIONS);
}

/// A native zombie, fenced while the transaction it lost is being decided, is told `PRODUCER_FENCED` by
/// `AddPartitionsToTxn` and `AddOffsetsToTxn`, as before; the current producer is told to wait.
#[test]
fn a_fenced_producer_is_fenced_while_a_decision_is_carried_out() {
    use crate::coordinator::{Phase, TxnMeta};
    Sim::new(40).run(|rt| async move {
        for phase in [Phase::PrepareCommit, Phase::PrepareAbort] {
            let mut groups = coordinator_at(&rt, crate::version::AUDIT_SINCE).await;
            // A partition to write markers to, which nobody writes here: the decision stays being carried out.
            put_txn(&mut groups, &TxnMeta { partitions: BTreeSet::from([(7, 0)]), ..meta_at(42, 5, phase) }).await;
            let mut d = CoordDriver::new(&rt);
            let add = |producer_id, epoch| native_add(producer_id, epoch);
            let offsets = |producer_id, producer_epoch| {
                Request::AddOffsetsToTxn(lotse_proto::AddOffsetsToTxnRequest {
                    txn_id: "t".into(),
                    tenant: lotse_proto::DEFAULT_TENANT.into(),
                    producer_id,
                    producer_epoch,
                    group_id: "g".into(),
                    member_id: "m".into(),
                    member_epoch: 1,
                    resources: vec![lotse_proto::OffsetCommitResource {
                        resource_id: 7,
                        partitions: vec![lotse_proto::OffsetCommitPartition {
                            partition: 0,
                            offset: 1,
                            leader_term: 0,
                            metadata: None,
                        }],
                    }],
                })
            };
            for (producer_id, epoch, want) in [
                (42, 4, ErrorCode::PRODUCER_FENCED),
                (41, 5, ErrorCode::PRODUCER_FENCED),
                (42, 5, ErrorCode::CONCURRENT_TRANSACTIONS),
            ] {
                let Some(Response::AddPartitionsToTxn(a)) = d.ask(&mut groups, Some(add(producer_id, epoch))).await
                else {
                    panic!()
                };
                assert_eq!(a.resources[0].partitions[0].error, want, "{phase:?} add {producer_id}/{epoch}");
                let Some(Response::CommitOffsets(o)) = d.ask(&mut groups, Some(offsets(producer_id, epoch))).await
                else {
                    panic!()
                };
                assert_eq!(o.resources[0].partitions[0].error, want, "{phase:?} offsets {producer_id}/{epoch}");
            }
            assert_eq!(groups[&G].coordinator().get("t").map(|m| m.phase), Some(phase), "nothing changed");
        }
    });
}

/// Kafka's coordinator hands out a new producer id once an epoch reaches 32,766 (`isEpochExhausted`), so a Kafka
/// client never sees an epoch above 32,767: producer id 0 in the record (its index the new id), epoch 0, the old id as
/// `prev_producer_id`, and the exhausted epoch as `last_epoch` when the client named it.
#[test]
fn kafka_init_rotates_the_producer_id_at_epoch_32766() {
    use crate::coordinator::{Phase, TxnMeta};
    use coord::{InitStep, KAFKA_EPOCH_LIMIT, init_step};
    assert_eq!(KAFKA_EPOCH_LIMIT, 32_766);
    for phase in [Phase::Empty, Phase::CompleteCommit, Phase::CompleteAbort] {
        // One below: raised to the limit, the same id.
        let below = meta_at(42, 32_765, phase);
        let InitStep::Write { meta, producer_id, epoch } =
            init_step(Some(&below), false, 1000, Some(&kafka_init(None)))
        else {
            panic!("{phase:?}")
        };
        assert_eq!((producer_id, epoch, meta.producer_id, meta.epoch), (Some(42), 32_766, 42, 32_766), "{phase:?}");
        for exhausted in [32_766, 32_767, 40_000, u16::MAX] {
            let m = TxnMeta { decisions: 3, ..meta_at(42, exhausted, phase) };
            // A new instance.
            let got = init_step(Some(&m), false, 1000, Some(&kafka_init(None)));
            let want = TxnMeta {
                producer_id: 0,
                epoch: 0,
                timeout_ms: 1000,
                prev_producer_id: 42,
                last_epoch: None,
                decisions: 3,
                ..meta_at(0, 0, Phase::Empty)
            };
            assert_eq!(got, InitStep::Write { meta: want.clone(), producer_id: None, epoch: 0 }, "{exhausted}");
            // The same producer going on after an error (KIP-360).
            let got = init_step(Some(&m), false, 1000, Some(&kafka_init(Some((42, exhausted)))));
            let want = TxnMeta { last_epoch: Some(exhausted), ..want };
            assert_eq!(got, InitStep::Write { meta: want, producer_id: None, epoch: 0 }, "{exhausted}");
        }
    }
}

/// A producer that names the id and epoch it holds (KIP-360) gets the epoch raised and the old one recorded; asking
/// again with the same id and epoch, because the answer was lost, gets the same answer; and a retry of a rotation, the
/// old id with its exhausted epoch, gets the new id.
#[test]
fn kafka_init_with_the_expected_epoch_bumps_and_a_retry_gets_the_same_answer() {
    use crate::coordinator::{Phase, TxnMeta};
    use coord::{InitStep, init_step};
    let held = meta_at(42, 5, Phase::CompleteCommit);
    let InitStep::Write { meta, producer_id, epoch } =
        init_step(Some(&held), false, 1000, Some(&kafka_init(Some((42, 5)))))
    else {
        panic!()
    };
    assert_eq!((producer_id, epoch), (Some(42), 6));
    assert_eq!((meta.producer_id, meta.epoch, meta.last_epoch, meta.phase), (42, 6, Some(5), Phase::Empty));
    // The answer was lost: the same request again.
    let InitStep::Write { meta: again, producer_id, epoch } =
        init_step(Some(&meta), false, 1000, Some(&kafka_init(Some((42, 5)))))
    else {
        panic!()
    };
    assert_eq!((producer_id, epoch), (Some(42), 6), "the same id and epoch");
    assert_eq!((again.epoch, again.last_epoch), (6, Some(5)), "nothing raised");
    // The epoch it got: raised again.
    let InitStep::Write { meta: next, producer_id, epoch } =
        init_step(Some(&meta), false, 1000, Some(&kafka_init(Some((42, 6)))))
    else {
        panic!()
    };
    assert_eq!((producer_id, epoch, next.last_epoch), (Some(42), 7, Some(6)));
    // A new instance with no id raises it and records no last epoch: a retry of the old one is fenced then.
    let InitStep::Write { meta: fresh, producer_id, epoch } =
        init_step(Some(&meta), false, 1000, Some(&kafka_init(None)))
    else {
        panic!()
    };
    assert_eq!((producer_id, epoch, fresh.last_epoch), (Some(42), 7, None));
    assert_eq!(
        init_step(Some(&fresh), false, 1000, Some(&kafka_init(Some((42, 5))))),
        InitStep::Refuse(ErrorCode::PRODUCER_FENCED)
    );
    // An epoch that is neither the current nor the last.
    assert_eq!(
        init_step(Some(&meta), false, 1000, Some(&kafka_init(Some((42, 3))))),
        InitStep::Refuse(ErrorCode::PRODUCER_FENCED)
    );
    // A rotation's retry: the old id and its exhausted epoch get the new id, applied as 100, and epoch 0.
    let rotated = TxnMeta { prev_producer_id: 42, last_epoch: Some(32_766), ..meta_at(100, 0, Phase::Empty) };
    let InitStep::Write { meta: r, producer_id, epoch } =
        init_step(Some(&rotated), false, 1000, Some(&kafka_init(Some((42, 32_766)))))
    else {
        panic!()
    };
    assert_eq!((producer_id, epoch, r.producer_id, r.epoch), (Some(100), 0, 100, 0));
}

/// The id a client holds must be the current one, or the one before a rotation with an exhausted epoch; another is
/// fenced, also with a transaction open (which a new instance would abort), and nothing is written.
#[test]
fn kafka_init_with_another_producer_id_is_fenced() {
    use crate::coordinator::{Phase, TxnMeta};
    use coord::{InitStep, init_step};
    let fenced = InitStep::Refuse(ErrorCode::PRODUCER_FENCED);
    for phase in [Phase::Empty, Phase::CompleteCommit, Phase::CompleteAbort, Phase::Ongoing] {
        let m = TxnMeta { prev_producer_id: 41, ..meta_at(42, 5, phase) };
        assert_eq!(init_step(Some(&m), false, 1000, Some(&kafka_init(Some((7, 5))))), fenced, "{phase:?}");
        // The previous id, but its epoch is not exhausted: no rotation it could be retrying.
        assert_eq!(init_step(Some(&m), false, 1000, Some(&kafka_init(Some((41, 5))))), fenced, "{phase:?}");
        assert_eq!(init_step(Some(&m), false, 1000, Some(&kafka_init(Some((41, 32_765))))), fenced, "{phase:?}");
    }
    // An open transaction of the current id: aborted with a raised epoch, as natively.
    let open = meta_at(42, 5, Phase::Ongoing);
    let InitStep::Abort(aborted) = init_step(Some(&open), false, 1000, Some(&kafka_init(Some((42, 5))))) else {
        panic!()
    };
    assert_eq!((aborted.epoch, aborted.phase), (6, Phase::PrepareAbort));
    // A change in flight comes first.
    assert_eq!(
        init_step(Some(&open), true, 1000, Some(&kafka_init(Some((7, 5))))),
        InitStep::Refuse(ErrorCode::CONCURRENT_TRANSACTIONS)
    );
    // An id the coordinator does not know: a new one whatever the client holds, as Kafka creates the transactional id.
    assert_eq!(
        init_step(None, false, 1000, Some(&kafka_init(Some((7, 5))))),
        InitStep::Write {
            meta: TxnMeta { timeout_ms: 1000, ..meta_at(0, 0, Phase::Empty) },
            producer_id: None,
            epoch: 0
        }
    );
}

/// Native transactions keep ADR 0029's rule: the epoch rises to 65,535 and only then a new id; a native init records
/// no Kafka field.
#[test]
fn native_init_still_rotates_only_at_65535() {
    use crate::coordinator::Phase;
    use coord::{InitStep, init_step};
    for epoch in [5, 32_765, 32_766, 32_767, 65_534] {
        let InitStep::Write { meta, producer_id, epoch: got } =
            init_step(Some(&meta_at(42, epoch, Phase::CompleteAbort)), false, 1000, None)
        else {
            panic!("{epoch}")
        };
        assert_eq!((producer_id, got, meta.producer_id), (Some(42), epoch + 1, 42), "{epoch}");
        assert!(!meta.has_kafka_fields(), "{epoch}");
    }
    let InitStep::Write { meta, producer_id, epoch } =
        init_step(Some(&meta_at(42, u16::MAX, Phase::Empty)), false, 1000, None)
    else {
        panic!()
    };
    assert_eq!((producer_id, epoch, meta.producer_id, meta.epoch), (None, 0, 0, 0));
    assert!(!meta.has_kafka_fields(), "no previous id recorded natively");
}

/// A coordinator whose metadata replica is behind (0.4 by its view) while its coordinator replica has applied a meta
/// with Kafka's fields, written under 0.5: such a meta's next state is written in the same form, never a panic, and
/// the transaction goes on.
#[test]
fn a_coordinator_whose_view_is_behind_still_writes_a_meta_with_kafka_fields() {
    use crate::coordinator::Phase;
    Sim::new(36).run(|rt| async move {
        let mut groups = coordinator_at(&rt, crate::version::AUDIT_SINCE).await;
        put_txn(&mut groups, &txn_meta(Phase::CompleteCommit)).await;
        let mut d = CoordDriver::new(&rt);
        let Some(Response::InitProducer(p)) = d.ask(&mut groups, Some(native_init())).await else { panic!() };
        assert_eq!((p.error, p.producer_id, p.producer_epoch), (ErrorCode::NONE, 42, 6));
        let m = groups[&G].coordinator().get("t").unwrap().clone();
        assert_eq!((m.epoch, m.decisions, m.phase), (6, 3, Phase::Empty), "written");
        let Some(Response::AddPartitionsToTxn(a)) = d.ask(&mut groups, Some(native_add(42, 6))).await else { panic!() };
        assert_eq!(a.resources[0].partitions[0].error, ErrorCode::NONE);
        let Some(Response::EndTxn(e)) = d.ask(&mut groups, Some(native_end(42, 6, false))).await else { panic!() };
        assert_eq!(e.error, ErrorCode::NONE);
        assert_eq!(groups[&G].coordinator().get("t").map(|m| m.decisions), Some(3));
    });
}

/// A Kafka init the view says cannot be written yet (0.4 in force, a field only 0.5 has) is refused with a retriable
/// code, never a panic, and nothing is written.
#[test]
fn a_kafka_init_that_cannot_be_written_is_refused_and_nothing_is_written() {
    use crate::coordinator::Phase;
    Sim::new(37).run(|rt| async move {
        let mut groups = coordinator_at(&rt, crate::version::AUDIT_SINCE).await;
        put_txn(
            &mut groups,
            &crate::coordinator::TxnMeta { decisions: 0, same_epoch: false, ..txn_meta(Phase::CompleteAbort) },
        )
        .await;
        let before = groups[&G].raft_ref().last_index();
        let mut d = CoordDriver::new(&rt);
        let r = d.kafka_init(&mut groups, kafka_init(Some((42, 5)))).await;
        assert_eq!(r.error, ErrorCode::COORDINATOR_NOT_AVAILABLE, "{r:?}");
        assert_eq!(groups[&G].raft_ref().last_index(), before, "nothing written");
    });
}

/// Through the coordinator: a Kafka init at an exhausted epoch writes a new id, the record's index.
#[test]
fn a_kafka_init_at_an_exhausted_epoch_gets_a_new_producer_id() {
    use crate::coordinator::{Phase, TxnMeta};
    Sim::new(38).run(|rt| async move {
        let mut groups = coordinator_at(&rt, crate::version::KAFKA_SINCE).await;
        put_txn(&mut groups, &TxnMeta { epoch: 40_000, ..meta_at(42, 0, Phase::CompleteCommit) }).await;
        let mut d = CoordDriver::new(&rt);
        let r = d.kafka_init(&mut groups, kafka_init(None)).await;
        assert_eq!(r.error, ErrorCode::NONE, "{r:?}");
        assert!(r.producer_id != 42 && r.producer_id > 0, "{r:?}");
        assert_eq!(r.producer_epoch, 0);
        let m = groups[&G].coordinator().get("t").unwrap().clone();
        assert_eq!((m.producer_id, m.epoch, m.prev_producer_id), (r.producer_id, 0, 42));
    });
}

/// The bytes a record of `meta` for `t` takes.
fn txn_record_len(meta: &crate::coordinator::TxnMeta) -> usize {
    crate::coordinator::record("t", meta, false).expect("built").len()
}

/// Below cluster version 0.5 a group takes batches of 1,048,576 bytes, 16 fewer than a batch may be built (ADR 0150):
/// a coordinator record in between is refused as too large (m1), never as the coordinator being away, and the
/// transaction, or the group, stays as it was.
#[test]
fn a_coordinator_record_just_over_the_batch_limit_below_0_5_is_message_too_large() {
    use crate::coordinator::{Phase, TxnMeta};
    const LIMIT: usize = lotse_record::LEGACY_MAX_BATCH_LEN;
    const BUILT: usize = lotse_record::DEFAULT_MAX_BATCH_LEN;
    Sim::new(39).run(|rt| async move {
        let mut groups = coordinator_at(&rt, crate::version::AUDIT_SINCE).await;
        let mut d = CoordDriver::new(&rt);
        // Member m of group g holds (7, 0).
        let join = Request::GroupHeartbeat(lotse_proto::GroupHeartbeatRequest {
            tenant: lotse_proto::DEFAULT_TENANT.into(),
            group_id: "g".into(),
            member_id: String::new(),
            member_epoch: 0,
            rebalance_timeout_ms: 60_000,
            subscribed: Some(vec![7]),
            owned: None,
            instance_id: None,
            subscribed_pattern: None,
        });
        let Some(Response::GroupHeartbeat(h)) = d.ask(&mut groups, Some(join)).await else { panic!() };
        assert_eq!(h.error, ErrorCode::NONE, "{h:?}");
        let member = h.member_id.clone();
        let Some(Response::GroupHeartbeat(h)) = d
            .ask(
                &mut groups,
                Some(Request::GroupHeartbeat(lotse_proto::GroupHeartbeatRequest {
                    tenant: lotse_proto::DEFAULT_TENANT.into(),
                    group_id: "g".into(),
                    member_id: member.clone(),
                    member_epoch: h.member_epoch,
                    rebalance_timeout_ms: 60_000,
                    subscribed: None,
                    owned: Some(vec![lotse_proto::TxnResource { resource_id: 7, partitions: vec![0] }]),
                    instance_id: None,
                    subscribed_pattern: None,
                })),
            )
            .await
        else {
            panic!()
        };
        assert_eq!(h.error, ErrorCode::NONE, "{h:?}");
        let g = groups[&G].coordinator().groups().groups["g"].clone();
        assert!(g.members[&member].holds(&(7, 0)), "{g:?}");

        // A transaction whose offsets of other groups fill all but a little of what the group takes.
        let mut seeded = TxnMeta { offsets: BTreeMap::new(), ..meta_at(42, 5, Phase::Ongoing) };
        let mut i = 0u32;
        while txn_record_len(&seeded) < LIMIT - 70_000 {
            let committed = crate::groups::Committed { offset: 1, leader_term: 0, metadata: Some("x".repeat(60_000)) };
            seeded.offsets.insert(("other".to_string(), 9, i), committed);
            i += 1;
        }
        let pad = LIMIT - 1_000 - txn_record_len(&seeded);
        seeded.offsets.insert(
            ("other".to_string(), 9, i),
            crate::groups::Committed { offset: 1, leader_term: 0, metadata: Some("x".repeat(pad)) },
        );
        assert!(txn_record_len(&seeded) <= LIMIT);
        put_txn(&mut groups, &seeded).await;
        // The offset of g that takes the record into the window between what the group takes and what is built.
        let with = |n: usize| {
            let mut m = seeded.clone();
            let c = crate::groups::Committed { offset: 3, leader_term: 0, metadata: Some("y".repeat(n)) };
            m.offsets.insert(("g".to_string(), 7, 0), c);
            m
        };
        let n = (0..2_000).find(|&n| txn_record_len(&with(n)) == LIMIT + 8).expect("a length in the window");
        assert!((LIMIT + 1..=BUILT).contains(&txn_record_len(&with(n))));
        let add = Request::AddOffsetsToTxn(lotse_proto::AddOffsetsToTxnRequest {
            txn_id: "t".into(),
            tenant: lotse_proto::DEFAULT_TENANT.into(),
            producer_id: 42,
            producer_epoch: 5,
            group_id: "g".into(),
            member_id: member.clone(),
            member_epoch: h.member_epoch,
            resources: vec![lotse_proto::OffsetCommitResource {
                resource_id: 7,
                partitions: vec![lotse_proto::OffsetCommitPartition {
                    partition: 0,
                    offset: 3,
                    leader_term: 0,
                    metadata: Some("y".repeat(n)),
                }],
            }],
        });
        let Some(Response::CommitOffsets(r)) = d.ask(&mut groups, Some(add)).await else { panic!() };
        assert_eq!(r.resources[0].partitions[0].error, ErrorCode::MESSAGE_TOO_LARGE, "{r:?}");
        assert_eq!(groups[&G].coordinator().get("t"), Some(&seeded), "the transaction unchanged");

        // A group change of the same length: member m subscribing to many streams.
        let g = groups[&G].coordinator().groups().groups["g"].clone();
        let change = |n: u64| {
            let mut after = g.clone();
            after.epoch += 1;
            after.members.get_mut(&member).unwrap().subscribed = (7..8).chain(1_000..1_000 + n).collect();
            crate::groups::group_change_record("g", Some(&g), &after, false).map(|r| r.len())
        };
        let n = (130_000..132_000).find(|&n| change(n).is_ok_and(|len| (LIMIT + 1..=BUILT).contains(&len)));
        let n = n.expect("a subscription whose record is in the window");
        let subscribe = Request::GroupHeartbeat(lotse_proto::GroupHeartbeatRequest {
            tenant: lotse_proto::DEFAULT_TENANT.into(),
            group_id: "g".into(),
            member_id: member.clone(),
            member_epoch: h.member_epoch,
            rebalance_timeout_ms: 60_000,
            subscribed: Some((7..8).chain(1_000..1_000 + n).collect()),
            owned: Some(vec![lotse_proto::TxnResource { resource_id: 7, partitions: vec![0] }]),
            instance_id: None,
            subscribed_pattern: None,
        });
        let Some(Response::GroupHeartbeat(r)) = d.ask(&mut groups, Some(subscribe)).await else { panic!() };
        assert_eq!(r.error, ErrorCode::MESSAGE_TOO_LARGE, "{r:?}");
        assert_eq!(groups[&G].coordinator().groups().groups["g"], g, "the group unchanged");
    });
}

/// Kafka writes the current producer id as the previous one at every transition but a rotation
/// (`prepareTransitionTo`), so the id before a rotation is honoured only until the next write: an old instance that
/// asks with it and its exhausted epoch after the new instance opened a transaction is fenced, and the transaction
/// stays as it was.
#[test]
fn the_id_before_a_rotation_counts_only_until_the_next_write() {
    use crate::coordinator::{Phase, TxnMeta};
    Sim::new(41).run(|rt| async move {
        let mut groups = coordinator_at(&rt, crate::version::KAFKA_SINCE).await;
        put_txn(&mut groups, &TxnMeta { epoch: 32_766, ..meta_at(42, 0, Phase::CompleteCommit) }).await;
        let mut d = CoordDriver::new(&rt);
        // Instance B starts without an id: a new producer id, the old one kept as the previous.
        let b = d.kafka_init(&mut groups, kafka_init(None)).await;
        assert_eq!((b.error, b.producer_epoch), (ErrorCode::NONE, 0), "{b:?}");
        assert_eq!(groups[&G].coordinator().get("t").map(|m| m.prev_producer_id), Some(42));
        // B opens a transaction.
        let Some(Response::AddPartitionsToTxn(a)) = d.ask(&mut groups, Some(native_add(b.producer_id, 0))).await else {
            panic!()
        };
        assert_eq!(a.resources[0].partitions[0].error, ErrorCode::NONE);
        let open = groups[&G].coordinator().get("t").unwrap().clone();
        assert_eq!(open.phase, Phase::Ongoing);
        assert_ne!(open.prev_producer_id, 42, "the write moved the previous id on: {open:?}");
        // Old instance A asks with the old id and its exhausted epoch (KIP-360): fenced, B's transaction untouched.
        let a = d.kafka_init(&mut groups, kafka_init(Some((42, 32_766)))).await;
        assert_eq!(a.error, ErrorCode::PRODUCER_FENCED, "{a:?}");
        assert_eq!(groups[&G].coordinator().get("t"), Some(&open), "the transaction untouched");
    });
}

/// After a new instance's init, the id before a rotation no longer counts: it was a write.
#[test]
fn a_new_instance_init_ends_the_previous_id() {
    use crate::coordinator::{Phase, TxnMeta};
    use coord::{InitStep, init_step};
    let rotated = TxnMeta { prev_producer_id: 42, last_epoch: Some(32_766), ..meta_at(100, 0, Phase::Empty) };
    let InitStep::Write { meta, .. } = init_step(Some(&rotated), false, 1000, Some(&kafka_init(None))) else {
        panic!()
    };
    assert_ne!(meta.prev_producer_id, 42, "{meta:?}");
    assert_eq!(
        init_step(Some(&meta), false, 1000, Some(&kafka_init(Some((42, 32_766))))),
        InitStep::Refuse(ErrorCode::PRODUCER_FENCED)
    );
    // A Kafka-fielded meta in Kafka's own form, its previous id the current one: the old id is fenced, also with a
    // transaction open, which is not aborted.
    let open = TxnMeta { prev_producer_id: 100, decisions: 1, ..meta_at(100, 32_766, Phase::Ongoing) };
    assert_eq!(
        init_step(Some(&open), false, 1000, Some(&kafka_init(Some((42, 32_766))))),
        InitStep::Refuse(ErrorCode::PRODUCER_FENCED)
    );
}

/// A Kafka transaction request on the coordinator group's leader before it applied an entry of its term is answered
/// `COORDINATOR_LOAD_IN_PROGRESS`; once it has, it is served; on a node without the group, `NOT_COORDINATOR`.
#[test]
fn a_kafka_transaction_request_before_the_leader_applied_its_term_is_load_in_progress() {
    Sim::new(42).run(|rt| async move {
        let mut r = single(&rt).await;
        // Ticked to leadership, but the entry of its term not yet persisted and applied.
        for _ in 0..50 {
            r.raft().tick();
            if r.raft_ref().role() == Role::Leader {
                break;
            }
        }
        assert_eq!(r.raft_ref().role(), Role::Leader);
        assert_ne!(r.raft_ref().log().term_at(r.applied()), Some(r.raft_ref().term()));
        let mut groups: Groups = BTreeMap::from([(G, r)]);
        let d = CoordDriver::new(&rt);
        let view = d.view();
        assert_eq!(kafka::txn::not_coordinating(&view, &groups), Some(14), "COORDINATOR_LOAD_IN_PROGRESS");
        lead(groups.get_mut(&G).unwrap()).await;
        assert_eq!(kafka::txn::not_coordinating(&view, &groups), None);
        let elsewhere = ClusterView { coordinator: None, ..d.view() };
        assert_eq!(kafka::txn::not_coordinating(&elsewhere, &groups), Some(16), "NOT_COORDINATOR");
    });
}

/// A version-1 `EndTxn` as Kafka's coordinator answers it.
const KAFKA_END_V1: coord::KafkaTxn = coord::KafkaTxn { api_key: 26, version: 4 };

/// Kafka's `endTransactionWithTV1` table: the epoch must be the current one; an ongoing transaction is decided at the
/// same epoch, numbered; a completed decision asked again is done, the other one invalid; a decision being carried
/// out is asked again; `Empty` takes neither.
#[test]
fn end_step_v1_follows_kafkas_table() {
    use crate::coordinator::{Phase, TxnMeta};
    use coord::{EndStep, TxnRefusal, end_step_v1};
    let at = |phase| TxnMeta { decisions: 3, ..meta_at(5, 2, phase) };
    assert_eq!(end_step_v1(None, false, 5, 2, true), EndStep::Refuse(TxnRefusal::UnknownId));
    assert_eq!(end_step_v1(Some(&at(Phase::Ongoing)), true, 6, 2, true), EndStep::Refuse(TxnRefusal::OtherProducer));
    // Kafka's order: the epoch before a change in flight, so a zombie is fenced rather than asked to wait.
    assert_eq!(end_step_v1(Some(&at(Phase::Ongoing)), true, 5, 1, true), EndStep::Refuse(TxnRefusal::Fenced));
    assert_eq!(end_step_v1(Some(&at(Phase::Ongoing)), false, 5, 3, true), EndStep::Refuse(TxnRefusal::Fenced));
    assert_eq!(end_step_v1(Some(&at(Phase::Ongoing)), true, 5, 2, true), EndStep::Refuse(TxnRefusal::Concurrent));
    for (commit, phase) in [(true, Phase::PrepareCommit), (false, Phase::PrepareAbort)] {
        let decided = TxnMeta { phase, same_epoch: true, decisions: 4, ..at(Phase::Ongoing) };
        assert_eq!(end_step_v1(Some(&at(Phase::Ongoing)), false, 5, 2, commit), EndStep::Write(decided));
    }
    let answers = [
        (Phase::CompleteCommit, true, ErrorCode::NONE),
        (Phase::CompleteCommit, false, ErrorCode::INVALID_TXN_STATE),
        (Phase::CompleteAbort, false, ErrorCode::NONE),
        (Phase::CompleteAbort, true, ErrorCode::INVALID_TXN_STATE),
        (Phase::PrepareCommit, false, ErrorCode::INVALID_TXN_STATE),
        (Phase::PrepareAbort, true, ErrorCode::INVALID_TXN_STATE),
        (Phase::Empty, true, ErrorCode::INVALID_TXN_STATE),
        (Phase::Empty, false, ErrorCode::INVALID_TXN_STATE),
    ];
    for (phase, commit, code) in answers {
        assert_eq!(end_step_v1(Some(&at(phase)), false, 5, 2, commit), EndStep::Answer(code), "{phase:?} {commit}");
    }
    for (phase, commit) in [(Phase::PrepareCommit, true), (Phase::PrepareAbort, false)] {
        let r = end_step_v1(Some(&at(phase)), false, 5, 2, commit);
        assert_eq!(r, EndStep::Refuse(TxnRefusal::Concurrent), "{phase:?}");
    }
}

/// Two version-1 decisions through `end_txn`: each keeps the epoch, sets `same_epoch` and takes the next number,
/// which its marker job carries, so a partition tells the second decision's markers from a copy of the first's.
#[test]
fn v1_end_txn_keeps_the_epoch_and_numbers_each_decision() {
    use crate::coordinator::Phase;
    Sim::new(41).run(|rt| async move {
        let mut groups = coordinator_at(&rt, crate::version::KAFKA_SINCE).await;
        put_txn(&mut groups, &crate::coordinator::TxnMeta { same_epoch: false, ..txn_meta(Phase::Ongoing) }).await;
        let mut d = CoordDriver::new(&rt);
        let term = groups[&G].raft_ref().term();
        for (round, commit) in [(4, true), (5, false)] {
            if round == 5 {
                let Some(Response::AddPartitionsToTxn(a)) = d.ask(&mut groups, Some(native_add(42, 5))).await else {
                    panic!()
                };
                assert_eq!(a.resources[0].partitions[0].error, ErrorCode::NONE);
            }
            let view = d.view();
            d.jobs.clear();
            let lotse_proto::Request::EndTxn(req) = native_end(42, 5, commit) else { unreachable!() };
            d.clients.end_txn(d.outbox.clone(), 1, req, &view, &mut groups, Some(KAFKA_END_V1));
            d.rounds(&mut groups).await;
            let [Response::EndTxn(e)] = &drain(&d.outbox, ApiKey::END_TXN).0[..] else { panic!() };
            assert_eq!(e.error, ErrorCode::NONE);
            let m = groups[&G].coordinator().get("t").unwrap().clone();
            let phase = if commit { Phase::PrepareCommit } else { Phase::PrepareAbort };
            assert_eq!((m.phase, m.epoch, m.same_epoch, m.decisions), (phase, 5, true, round));
            let job = d.jobs.pop().expect("a marker job");
            assert_eq!((job.epoch, job.commit, job.decision), (5, commit, Some(round)));
            d.clients.markers_written("t", term, &view, &mut groups);
            d.rounds(&mut groups).await;
            let done = if commit { Phase::CompleteCommit } else { Phase::CompleteAbort };
            assert_eq!(groups[&G].coordinator().get("t").unwrap().phase, done);
            // A job started again before the completion was applied reports too, as the node's would.
            for j in std::mem::take(&mut d.jobs) {
                d.clients.markers_written(&j.txn_id, j.term, &view, &mut groups);
            }
        }
    });
}

/// A version-1 `EndTxn` cannot be written while 0.4 is in force: refused with `UNSUPPORTED_VERSION` before its record
/// is made, and the transaction is left as it was.
#[test]
fn v1_end_txn_while_0_4_is_in_force_is_unsupported_and_writes_nothing() {
    use crate::coordinator::Phase;
    Sim::new(42).run(|rt| async move {
        let mut groups = coordinator_at(&rt, crate::version::AUDIT_SINCE).await;
        // A transaction of a native producer, without Kafka's fields, as 0.4 writes it.
        let meta =
            crate::coordinator::TxnMeta { partitions: BTreeSet::from([(7, 0)]), ..meta_at(42, 5, Phase::Ongoing) };
        let r = groups.get_mut(&G).unwrap();
        r.propose_internal(crate::coordinator::record("t", &meta, false).unwrap()).unwrap();
        for _ in 0..3 {
            r.process().await.unwrap();
        }
        let before = groups[&G].raft_ref().last_index();
        let mut d = CoordDriver::new(&rt);
        let view = d.view();
        let lotse_proto::Request::EndTxn(req) = native_end(42, 5, true) else { unreachable!() };
        d.clients.end_txn(d.outbox.clone(), 1, req, &view, &mut groups, Some(KAFKA_END_V1));
        d.rounds(&mut groups).await;
        let [Response::EndTxn(e)] = &drain(&d.outbox, ApiKey::END_TXN).0[..] else { panic!() };
        assert_eq!(e.error, ErrorCode::UNSUPPORTED_VERSION);
        assert_eq!(groups[&G].raft_ref().last_index(), before, "nothing was proposed");
        assert_eq!(groups[&G].coordinator().get("t"), Some(&meta));
    });
}

// Kafka's transaction version 2 (ADR 0155): the partition's leader adds the partition with `VerifyTxn` `add`, and
// every `EndTxn` raises the epoch.

const KAFKA_END_V2: coord::KafkaTxn = coord::KafkaTxn { api_key: 26, version: 5 };

/// A native produce made from a Kafka `Produce` of `version` with transactional id `t`: one transactional batch of
/// producer 42 at `epoch` to partition 0 of stream 7, answered into `outbox`.
fn kafka_txn_produce(outbox: &Arc<Outbox>, version: i16, epoch: u16, seq: i32, timeout_ms: u32) -> ClientRequest {
    ClientRequest {
        outbox: outbox.clone(),
        header: RequestHeader { api_key: ApiKey::PRODUCE, api_version: 0, correlation_id: 9, flags: 0 },
        request: Request::Produce(ProduceRequest {
            tenant: lotse_proto::DEFAULT_TENANT.into(),
            txn_id: Some("t".into()),
            timeout_ms,
            resources: vec![ProduceResource {
                resource_id: 7,
                partitions: vec![ProducePartition { partition: 0, batch: transactional_batch(42, epoch, seq) }],
            }],
        }),
        principal: Principal::Anonymous,
        mechanism: 0,
        read_at_least: Vec::new(),
        dialect: Dialect::Translated { acks_all: true, member: None, txn_version: Some(version) },
    }
}

/// `VerifyTxn` for partition 0 of stream 7, by producer 42 at `epoch`.
fn verify_add(epoch: u16, add: bool) -> lotse_proto::VerifyTxnRequest {
    lotse_proto::VerifyTxnRequest {
        txn_id: "t".into(),
        tenant: lotse_proto::DEFAULT_TENANT.into(),
        producer_id: 42,
        producer_epoch: epoch,
        resource_id: 7,
        partition: 0,
        add,
    }
}

/// The coordinator's answer to `job`'s question, asked of it as a node would.
async fn ask_coordinator(d: &mut CoordDriver, groups: &mut Groups, job: &verify::VerifyJob) -> ErrorCode {
    match d.ask(groups, Some(Request::VerifyTxn(job.request.clone()))).await {
        Some(Response::Outcome(o)) => o.error,
        other => panic!("{other:?}"),
    }
}

/// The produce answers in `outbox`: each partition's code and offset.
fn produce_answers(outbox: &Outbox) -> Vec<(ErrorCode, u64)> {
    answers(outbox)
        .into_iter()
        .map(|a| match a {
            Response::Produce(p) => (p.resources[0].partitions[0].error, p.resources[0].partitions[0].base_offset),
            other => panic!("{other:?}"),
        })
        .collect()
}

/// A `VerifyTxn` with `add` for a partition the transaction does not hold adds it with one record, and is answered
/// only once that record is written; asked again, it is `NONE` at once and writes nothing.
#[test]
fn a_verify_with_add_adds_the_partition_once_written() {
    use crate::coordinator::Phase;
    Sim::new(51).run(|rt| async move {
        let mut groups = coordinator_at(&rt, crate::version::KAFKA_SINCE).await;
        put_txn(&mut groups, &meta_at(42, 5, Phase::CompleteCommit)).await;
        let mut d = CoordDriver::new(&rt);
        let view = d.view();
        let before = groups[&G].raft_ref().last_index();
        d.clients.verify_txn(d.outbox.clone(), 1, verify_add(5, true), &view, &mut groups);
        assert!(drain(&d.outbox, ApiKey::VERIFY_TXN).0.is_empty(), "not answered before the record is written");
        assert_eq!(groups[&G].coordinator().get("t").unwrap().phase, Phase::CompleteCommit);
        assert_eq!(groups[&G].raft_ref().last_index(), before + 1, "one record");
        d.rounds(&mut groups).await;
        let [Response::Outcome(o)] = &drain(&d.outbox, ApiKey::VERIFY_TXN).0[..] else { panic!() };
        assert_eq!(o.error, ErrorCode::NONE);
        let m = groups[&G].coordinator().get("t").unwrap().clone();
        assert_eq!((m.phase, m.epoch, m.partitions), (Phase::Ongoing, 5, BTreeSet::from([(7, 0)])));

        let written = groups[&G].raft_ref().last_index();
        let again = d.ask(&mut groups, Some(Request::VerifyTxn(verify_add(5, true)))).await;
        assert!(matches!(again, Some(Response::Outcome(o)) if o.error == ErrorCode::NONE), "{again:?}");
        assert_eq!(groups[&G].raft_ref().last_index(), written, "held already: nothing written");
        // A fenced epoch, or a decision being carried out, adds nothing.
        let fenced = d.ask(&mut groups, Some(Request::VerifyTxn(verify_add(4, true)))).await;
        assert!(matches!(fenced, Some(Response::Outcome(o)) if o.error == ErrorCode::PRODUCER_FENCED), "{fenced:?}");
        assert_eq!(groups[&G].raft_ref().last_index(), written);
    });
}

/// Review Focus 3 (ADR 0155): a version-2 produce reaches the partition while the producer's transaction N is being
/// decided. The leader asks the coordinator to add the partition, hears `CONCURRENT_TRANSACTIONS` and asks again
/// after 20 ms, then 40 ms, until N completes; the batch is then written into N+1, after N's marker, so it is not
/// part of what N committed.
#[test]
fn a_verify_with_add_for_a_transaction_being_decided_is_retried_until_it_completes() {
    use crate::coordinator::{Phase, TxnMeta};
    Sim::new(52).run(|rt| async move {
        let mut groups = coordinator_at(&rt, crate::version::KAFKA_SINCE).await;
        put_txn(&mut groups, &TxnMeta { partitions: BTreeSet::from([(7, 0)]), ..meta_at(42, 5, Phase::Ongoing) }).await;
        let mut d = CoordDriver::new(&rt);
        let view = d.view();
        let produced = Arc::new(Outbox::default());

        // Transaction N's batch: the transaction holds the partition already.
        d.clients.handle(kafka_txn_produce(&produced, 12, 5, 0, 60_000), &view, &mut groups).await.unwrap();
        let [job] = &d.clients.take_verify_jobs()[..] else { panic!() };
        assert!(job.request.add, "a produce of version 12 asks to add");
        assert_eq!(ask_coordinator(&mut d, &mut groups, job).await, ErrorCode::NONE);
        d.clients.verified(job.key, ErrorCode::NONE, &view, &mut groups);
        d.rounds(&mut groups).await;
        let [(ErrorCode::NONE, n_offset)] = produce_answers(&produced)[..] else { panic!() };

        // N is committed: the epoch rises to 6, and the markers are not written yet.
        let lotse_proto::Request::EndTxn(end) = native_end(42, 5, true) else { unreachable!() };
        d.clients.end_txn(d.outbox.clone(), 1, end, &view, &mut groups, Some(KAFKA_END_V2));
        d.rounds(&mut groups).await;
        let [Response::EndTxn(e)] = &drain(&d.outbox, ApiKey::END_TXN).0[..] else { panic!() };
        assert_eq!((e.error, e.producer_id, e.producer_epoch), (ErrorCode::NONE, 42, 6));
        let marker = d.jobs.pop().expect("a marker job");
        assert_eq!((marker.producer_id, marker.epoch, marker.decision), (42, 6, None));

        // N+1's batch at epoch 6: asked about although N is open here, and asked again while N is decided.
        let before = groups[&G].raft_ref().last_index();
        d.clients.handle(kafka_txn_produce(&produced, 12, 6, 0, 60_000), &view, &mut groups).await.unwrap();
        let [job] = &d.clients.take_verify_jobs()[..] else { panic!("the batch of a newer epoch is asked about") };
        let key = job.key;
        let mut delays = Vec::new();
        let mut job = verify::VerifyJob { key, request: job.request.clone(), delay: job.delay };
        for _ in 0..2 {
            assert_eq!(ask_coordinator(&mut d, &mut groups, &job).await, ErrorCode::CONCURRENT_TRANSACTIONS);
            d.clients.verified(key, ErrorCode::CONCURRENT_TRANSACTIONS, &view, &mut groups);
            let [again] = &d.clients.take_verify_jobs()[..] else { panic!("asked again") };
            delays.push(again.delay);
            job = verify::VerifyJob { key, request: again.request.clone(), delay: again.delay };
        }
        assert_eq!(delays, [Duration::from_millis(20), Duration::from_millis(40)]);
        assert!(produce_answers(&produced).is_empty(), "the batch waits");

        // N's markers land and N completes; the next question adds the partition to N+1.
        let term = groups[&G].raft_ref().term();
        let r = groups.get_mut(&G).unwrap();
        r.propose_marker(42, 6, true, u32::try_from(term).unwrap(), None).unwrap();
        d.rounds(&mut groups).await;
        let marker_at = groups[&G].raft_ref().last_index();
        assert!(marker_at > before, "the marker is in the log");
        d.clients.markers_written("t", term, &view, &mut groups);
        d.rounds(&mut groups).await;
        assert_eq!(groups[&G].coordinator().get("t").unwrap().phase, Phase::CompleteCommit);
        assert_eq!(ask_coordinator(&mut d, &mut groups, &job).await, ErrorCode::NONE);
        let m = groups[&G].coordinator().get("t").unwrap().clone();
        assert_eq!((m.phase, m.epoch, m.partitions), (Phase::Ongoing, 6, BTreeSet::from([(7, 0)])));
        d.clients.verified(key, ErrorCode::NONE, &view, &mut groups);
        d.rounds(&mut groups).await;
        let [(ErrorCode::NONE, next_offset)] = produce_answers(&produced)[..] else { panic!() };
        assert!(next_offset > marker_at, "written after N's marker");
        let r = &groups[&G];
        assert_eq!(r.txns().open_epoch(42), Some(6), "the batch opened N+1");
        let stable = r.txns().last_stable_offset(r.applied());
        assert!(
            n_offset < stable && stable <= next_offset,
            "N is stable without it: {n_offset} {stable} {next_offset}"
        );
    });
}

/// A question that adds and keeps hearing `CONCURRENT_TRANSACTIONS` past the produce's timeout: the produce is
/// answered `REQUEST_TIMED_OUT` with nothing written, and the question is not asked again for nobody.
#[test]
fn a_verify_with_add_that_outlasts_the_produce_timeout_writes_nothing() {
    use crate::coordinator::{Phase, TxnMeta};
    Sim::new(53).run(|rt| async move {
        let mut groups = coordinator_at(&rt, crate::version::KAFKA_SINCE).await;
        let deciding = TxnMeta { partitions: BTreeSet::from([(7, 0)]), ..meta_at(42, 6, Phase::PrepareCommit) };
        put_txn(&mut groups, &deciding).await;
        let mut d = CoordDriver::new(&rt);
        let produced = Arc::new(Outbox::default());
        let before = groups[&G].raft_ref().last_index();
        d.clients.handle(kafka_txn_produce(&produced, 12, 6, 0, 100), &d.view(), &mut groups).await.unwrap();
        let [job] = &d.clients.take_verify_jobs()[..] else { panic!() };
        let key = job.key;
        let job = verify::VerifyJob { key, request: job.request.clone(), delay: job.delay };
        assert_eq!(ask_coordinator(&mut d, &mut groups, &job).await, ErrorCode::CONCURRENT_TRANSACTIONS);
        d.clients.verified(key, ErrorCode::CONCURRENT_TRANSACTIONS, &d.view(), &mut groups);
        assert_eq!(d.clients.take_verify_jobs().len(), 1, "asked again while the produce waits");

        rt.sleep(Duration::from_millis(150)).await;
        d.now = rt.now();
        d.rounds(&mut groups).await;
        assert_eq!(produce_answers(&produced)[..], [(ErrorCode::REQUEST_TIMED_OUT, 0)]);
        d.clients.verified(key, ErrorCode::CONCURRENT_TRANSACTIONS, &d.view(), &mut groups);
        assert!(d.clients.take_verify_jobs().is_empty(), "nobody waits: not asked again");
        d.clients.verified(key, ErrorCode::NONE, &d.view(), &mut groups);
        d.rounds(&mut groups).await;
        assert_eq!(groups[&G].raft_ref().last_index(), before, "nothing was written");
        assert_eq!(groups[&G].coordinator().get("t"), Some(&deciding));
    });
}

/// While 0.4 is in force the leader may not send `add`, which nodes of the previous release do not know: a version-12
/// produce is only asked about, and a partition the transaction does not hold is refused with nothing written.
#[test]
fn a_transactional_kafka_produce_v12_while_0_4_is_in_force_is_only_verified() {
    use crate::coordinator::Phase;
    Sim::new(54).run(|rt| async move {
        let mut groups = coordinator_at(&rt, crate::version::AUDIT_SINCE).await;
        put_txn(&mut groups, &meta_at(42, 5, Phase::Empty)).await;
        let mut d = CoordDriver::new(&rt);
        let view = d.view();
        let produced = Arc::new(Outbox::default());
        let before = groups[&G].raft_ref().last_index();
        d.clients.handle(kafka_txn_produce(&produced, 12, 5, 0, 60_000), &view, &mut groups).await.unwrap();
        let [job] = &d.clients.take_verify_jobs()[..] else { panic!() };
        assert!(!job.request.add, "no add while 0.4 is in force");
        let job = verify::VerifyJob { key: job.key, request: job.request.clone(), delay: job.delay };
        let error = ask_coordinator(&mut d, &mut groups, &job).await;
        assert_eq!(error, ErrorCode::INVALID_TXN_STATE);
        d.clients.verified(job.key, error, &view, &mut groups);
        assert_eq!(produce_answers(&produced)[..], [(ErrorCode::INVALID_TXN_STATE, 0)]);
        assert_eq!(groups[&G].raft_ref().last_index(), before, "nothing was written");
        assert_eq!(groups[&G].coordinator().get("t").unwrap().phase, Phase::Empty);
    });
}

/// A version-2 decision at the exhausted epoch 32,766 rotates the producer id, as Kafka's coordinator does: the answer
/// names a new id at epoch 0, the markers close the old id's transaction at epoch 32,767, and an `EndTxn` retried
/// with the old id and epoch is asked to wait while the decision is carried out and is answered with the new id once
/// it is complete; the old id is fenced from then on.
#[test]
fn a_v2_producer_rotates_its_producer_id_at_epoch_32766() {
    use crate::coordinator::{Phase, TxnMeta};
    Sim::new(55).run(|rt| async move {
        let limit = coord::KAFKA_EPOCH_LIMIT;
        let mut groups = coordinator_at(&rt, crate::version::KAFKA_SINCE).await;
        let ongoing = TxnMeta {
            partitions: BTreeSet::from([(7, 0)]),
            prev_producer_id: 42,
            ..meta_at(42, limit, Phase::Ongoing)
        };
        put_txn(&mut groups, &ongoing).await;
        let mut d = CoordDriver::new(&rt);
        let view = d.view();
        let end = |d: &mut CoordDriver, groups: &mut Groups, producer_id, epoch| {
            let lotse_proto::Request::EndTxn(req) = native_end(producer_id, epoch, true) else { unreachable!() };
            d.clients.end_txn(d.outbox.clone(), 1, req, &view, groups, Some(KAFKA_END_V2));
        };
        end(&mut d, &mut groups, 42, limit);
        d.rounds(&mut groups).await;
        let [Response::EndTxn(e)] = &drain(&d.outbox, ApiKey::END_TXN).0[..] else { panic!() };
        let new = e.producer_id;
        assert_eq!(e.error, ErrorCode::NONE);
        assert!(new != 42 && e.producer_epoch == 0, "a new producer id at epoch 0: {e:?}");
        let m = groups[&G].coordinator().get("t").unwrap().clone();
        assert_eq!((m.producer_id, m.epoch, m.phase), (new, 0, Phase::PrepareCommit));
        assert_eq!((m.prev_producer_id, m.last_epoch), (42, Some(limit)));
        let marker = d.jobs.pop().expect("a marker job");
        assert_eq!((marker.producer_id, marker.epoch), (42, limit + 1), "the markers close the old id's transaction");

        end(&mut d, &mut groups, 42, limit);
        d.rounds(&mut groups).await;
        let [Response::EndTxn(e)] = &drain(&d.outbox, ApiKey::END_TXN).0[..] else { panic!() };
        assert_eq!(e.error, ErrorCode::CONCURRENT_TRANSACTIONS, "retried while it is carried out");

        let term = groups[&G].raft_ref().term();
        d.clients.markers_written("t", term, &view, &mut groups);
        d.rounds(&mut groups).await;
        let m = groups[&G].coordinator().get("t").unwrap().clone();
        assert_eq!((m.producer_id, m.epoch, m.phase, m.prev_producer_id), (new, 0, Phase::CompleteCommit, 42));
        end(&mut d, &mut groups, 42, limit);
        d.rounds(&mut groups).await;
        let [Response::EndTxn(e)] = &drain(&d.outbox, ApiKey::END_TXN).0[..] else { panic!() };
        assert_eq!((e.error, e.producer_id, e.producer_epoch), (ErrorCode::NONE, new, 0), "the retry after it");

        // The next transaction runs under the new id; the old one is fenced.
        let mut add = verify_add(0, true);
        add.producer_id = new;
        let added = d.ask(&mut groups, Some(Request::VerifyTxn(add))).await;
        assert!(matches!(added, Some(Response::Outcome(o)) if o.error == ErrorCode::NONE), "{added:?}");
        assert_eq!(groups[&G].coordinator().get("t").unwrap().prev_producer_id, new, "the previous id moved on");
        let old = d.ask(&mut groups, Some(Request::VerifyTxn(verify_add(limit, true)))).await;
        assert!(matches!(old, Some(Response::Outcome(o)) if o.error == ErrorCode::PRODUCER_FENCED), "{old:?}");
    });
}

/// A change of one SCRAM mechanism is checked against the applied state, so
/// a write ahead of it in the log can make it do nothing when it applies
/// (ADR 0157): it is then answered `INVALID_REQUEST`, never success. Both
/// requests are taken before either is written: the user removed, then
/// SCRAM-SHA-256 set for them, checked while the user was still there.
#[test]
fn a_scram_change_that_did_nothing_when_it_applied_is_refused() {
    use lotse_auth::scram::{ScramCredential, ScramHash};
    use lotse_proto::{AlterUserRequest, ScramCredentialData};
    Sim::new(36).run(|rt| async move {
        let mut groups = coordinator_at(&rt, crate::version::KAFKA_SINCE).await;
        let c512 = ScramCredential::new(ScramHash::Sha512, "pw", b"salt-512", 4096);
        let c256 = ScramCredential::new(ScramHash::Sha256, "pw", b"salt-256", 4096);
        let set = crate::metadata::Change::SetUser { user: "sam".into(), credential: Some(c512), credential_256: None };
        let r = groups.get_mut(&G).unwrap();
        r.propose_internal(crate::metadata::record(&set)).unwrap();
        for _ in 0..3 {
            r.process().await.unwrap();
        }
        assert!(r.metadata().users.contains_key("sam"));
        let data = |c: ScramCredential| ScramCredentialData {
            iterations: c.iterations,
            salt: c.salt.into(),
            stored_key: c.stored_key.into(),
            server_key: c.server_key.into(),
        };
        let requests = [
            AlterUserRequest { user: "sam".into(), credential: None, credential_256: None, mechanisms: None },
            AlterUserRequest {
                user: "sam".into(),
                credential: None,
                credential_256: Some(Box::new(data(c256))),
                mechanisms: Some(1),
            },
        ];
        let mut d = CoordDriver::new(&rt);
        let view = d.view();
        let mut outboxes = Vec::new();
        for request in requests {
            let outbox = Arc::new(Outbox::default());
            let header = RequestHeader { api_key: ApiKey::ALTER_USER, api_version: 0, correlation_id: 1, flags: 0 };
            let req = ClientRequest {
                outbox: outbox.clone(),
                header,
                request: Request::AlterUser(request),
                principal: Principal::Anonymous,
                mechanism: 0,
                read_at_least: Vec::new(),
                dialect: Dialect::Native,
            };
            d.clients.handle(req, &view, &mut groups).await.unwrap();
            outboxes.push(outbox);
        }
        d.rounds(&mut groups).await;
        let codes: Vec<ErrorCode> = outboxes
            .iter()
            .map(|o| match &drain(o, ApiKey::ALTER_USER).0[..] {
                [Response::Admin(a)] => a.error,
                other => panic!("expected one answer, got {other:?}"),
            })
            .collect();
        assert_eq!(codes, [ErrorCode::NONE, ErrorCode::INVALID_REQUEST], "the second did nothing and says so");
        assert!(!groups[&G].metadata().users.contains_key("sam"), "SCRAM-SHA-256 alone is not held");
    });
}

/// A share state as the partition leader of `leader_epoch` writes it for group `g` on partition 0 of stream 7.
fn share_write(leader_epoch: i32, state_epoch: i32, start_offset: i64) -> Request {
    use lotse_proto::{ShareStateBatch, share_batch_state};
    Request::WriteShareState(lotse_proto::WriteShareStateRequest {
        group: "g".into(),
        tenant: lotse_proto::DEFAULT_TENANT.into(),
        resource: 7,
        partition: 0,
        leader_epoch,
        state_epoch,
        // Later writes of these tests start further on.
        write: start_offset.unsigned_abs(),
        start_offset,
        batches: vec![
            ShareStateBatch {
                first: start_offset,
                last: start_offset + 2,
                delivery_count: 1,
                state: share_batch_state::ACKNOWLEDGED,
            },
            ShareStateBatch {
                first: start_offset + 3,
                last: start_offset + 3,
                delivery_count: 2,
                state: share_batch_state::AVAILABLE,
            },
        ],
    })
}

fn share_read() -> Request {
    share_read_at(-1)
}

/// A `ReadShareState` of group `g` on partition 0 of stream 7 by a leader of `leader_epoch` (−1: read only).
fn share_read_at(leader_epoch: i32) -> Request {
    Request::ReadShareState(lotse_proto::ReadShareStateRequest {
        group: "g".into(),
        tenant: lotse_proto::DEFAULT_TENANT.into(),
        resource: 7,
        partition: 0,
        leader_epoch,
    })
}

async fn share_write_code(d: &mut CoordDriver, groups: &mut Groups, request: Request) -> ErrorCode {
    match d.ask(groups, Some(request)).await {
        Some(Response::Outcome(o)) => o.error,
        other => panic!("{other:?}"),
    }
}

async fn share_read_answer(d: &mut CoordDriver, groups: &mut Groups) -> lotse_proto::ReadShareStateResponse {
    match d.ask(groups, Some(share_read())).await {
        Some(Response::ReadShareState(r)) => r,
        other => panic!("{other:?}"),
    }
}

#[test]
fn a_written_state_is_read_back_after_a_leader_change() {
    Sim::new(41).run(|rt| async move {
        let mut groups = coordinator_at(&rt, crate::version::KAFKA_SINCE).await;
        let mut d = CoordDriver::new(&rt);
        assert!(!share_read_answer(&mut d, &mut groups).await.found, "nothing written yet");
        assert_eq!(share_write_code(&mut d, &mut groups, share_write(3, 1, 10)).await, ErrorCode::NONE);
        let before = groups[&G].raft_ref().term();
        drop(groups);
        // The same node, restarted: a new leader in a new term that has only its log.
        let mut r = single(&rt).await;
        let mut d = CoordDriver::new(&rt);
        let mut groups: Groups = BTreeMap::from([(G, r)]);
        let early = share_read_answer(&mut d, &mut groups).await;
        assert!(early.error != ErrorCode::NONE && !early.found, "served before it leads: {early:?}");
        r = groups.remove(&G).unwrap();
        lead(&mut r).await;
        assert!(r.raft_ref().term() > before);
        let mut groups: Groups = BTreeMap::from([(G, r)]);
        let read = share_read_answer(&mut d, &mut groups).await;
        let Request::WriteShareState(w) = share_write(3, 1, 10) else { unreachable!() };
        assert_eq!(read.error, ErrorCode::NONE);
        assert!(read.found);
        assert_eq!((read.leader_epoch, read.state_epoch, read.start_offset), (3, 1, 10));
        assert_eq!(read.batches, w.batches);
    });
}

#[test]
fn a_stale_leader_epoch_cannot_overwrite_a_newer_one() {
    Sim::new(42).run(|rt| async move {
        let mut groups = coordinator_at(&rt, crate::version::KAFKA_SINCE).await;
        let mut d = CoordDriver::new(&rt);
        assert_eq!(share_write_code(&mut d, &mut groups, share_write(4, 2, 20)).await, ErrorCode::NONE);
        let held = groups[&G].coordinator().shares().clone();
        let last = groups[&G].raft_ref().last_index();
        for (leader_epoch, state_epoch) in [(3, 2), (3, 9), (4, 1), (9, 1)] {
            let code = share_write_code(&mut d, &mut groups, share_write(leader_epoch, state_epoch, 30)).await;
            assert_eq!(code, ErrorCode::FENCED_STATE_EPOCH, "leader epoch {leader_epoch}, state epoch {state_epoch}");
        }
        assert_eq!(groups[&G].coordinator().shares(), &held, "nothing changed");
        assert_eq!(groups[&G].raft_ref().last_index(), last, "and nothing was written");
        // The same epochs and higher ones write.
        assert_eq!(share_write_code(&mut d, &mut groups, share_write(4, 2, 25)).await, ErrorCode::NONE);
        assert_eq!(share_write_code(&mut d, &mut groups, share_write(5, 3, 26)).await, ErrorCode::NONE);
        assert_eq!(share_read_answer(&mut d, &mut groups).await.start_offset, 26);
    });
}

#[test]
fn a_fenced_write_already_proposed_is_answered_fenced() {
    // Two writes proposed before either applied: the newer leader's first, then the deposed one's. Apply ignores
    // the second on every replica, and its writer hears so once it applied.
    Sim::new(43).run(|rt| async move {
        let mut groups = coordinator_at(&rt, crate::version::KAFKA_SINCE).await;
        let mut d = CoordDriver::new(&rt);
        let view = d.view();
        let outbox = d.outbox.clone();
        for (n, request) in [share_write(5, 1, 40), share_write(4, 1, 99)].into_iter().enumerate() {
            let Request::WriteShareState(w) = request else { unreachable!() };
            // The busy check stands aside: each is proposed against a state that holds neither.
            d.clients.busy.clear();
            d.clients.write_share_state(outbox.clone(), n as u32 + 1, w, &view, &mut groups);
        }
        d.rounds(&mut groups).await;
        let frames: Vec<Bytes> = outbox.queue.lock().unwrap().drain(..).collect();
        let mut codes: Vec<(u32, ErrorCode)> = frames
            .into_iter()
            .map(|f| match lotse_proto::decode_response(f, ApiKey::WRITE_SHARE_STATE).unwrap() {
                (id, Response::Outcome(o)) => (id, o.error),
                other => panic!("{other:?}"),
            })
            .collect();
        codes.sort();
        assert_eq!(codes, vec![(1, ErrorCode::NONE), (2, ErrorCode::FENCED_STATE_EPOCH)]);
        let held = groups[&G].coordinator().shares().get("g", 7, 0).unwrap();
        assert_eq!((held.leader_epoch, held.settled.start_offset), (5, 40));
    });
}

#[test]
fn a_second_write_for_a_partition_with_one_in_flight_is_refused_and_writes_nothing() {
    Sim::new(46).run(|rt| async move {
        let mut groups = coordinator_at(&rt, crate::version::KAFKA_SINCE).await;
        let mut d = CoordDriver::new(&rt);
        let view = d.view();
        let outbox = d.outbox.clone();
        let Request::WriteShareState(w) = share_write(3, 1, 10) else { unreachable!() };
        d.clients.write_share_state(outbox.clone(), 1, w.clone(), &view, &mut groups);
        let last = groups[&G].raft_ref().last_index();
        // No round ran: the first is proposed and not applied.
        d.clients.write_share_state(outbox.clone(), 2, w.clone(), &view, &mut groups);
        assert_eq!(groups[&G].raft_ref().last_index(), last, "the second added nothing to the log");
        let answered: Vec<_> = outbox.queue.lock().unwrap().drain(..).collect();
        match answered.as_slice() {
            [f] => match lotse_proto::decode_response(f.clone(), ApiKey::WRITE_SHARE_STATE).unwrap() {
                (2, Response::Outcome(o)) => assert_eq!(o.error, ErrorCode::CONCURRENT_GROUP_CHANGE),
                other => panic!("{other:?}"),
            },
            other => panic!("expected one answer, got {} frames", other.len()),
        }
        // Another partition is not held up, and the first one is answered once applied.
        let mut other = w;
        other.partition = 1;
        d.clients.write_share_state(outbox.clone(), 3, other, &view, &mut groups);
        d.rounds(&mut groups).await;
        let mut codes: Vec<(u32, ErrorCode)> = outbox
            .queue
            .lock()
            .unwrap()
            .drain(..)
            .map(|f| match lotse_proto::decode_response(f, ApiKey::WRITE_SHARE_STATE).unwrap() {
                (id, Response::Outcome(o)) => (id, o.error),
                other => panic!("{other:?}"),
            })
            .collect();
        codes.sort();
        assert_eq!(codes, vec![(1, ErrorCode::NONE), (3, ErrorCode::NONE)]);
        assert!(d.clients.busy.is_empty(), "nothing stays busy");
    });
}

#[test]
fn a_share_write_dropped_with_the_coordinator_leaves_nothing_busy() {
    Sim::new(47).run(|rt| async move {
        let mut groups = coordinator_at(&rt, crate::version::KAFKA_SINCE).await;
        let mut d = CoordDriver::new(&rt);
        let view = d.view();
        let Request::WriteShareState(w) = share_write(3, 1, 10) else { unreachable!() };
        d.clients.write_share_state(d.outbox.clone(), 1, w, &view, &mut groups);
        assert!(!d.clients.busy.is_empty(), "the write holds its partition");
        // The node stops coordinating before the record applied.
        let mut gone = d.view();
        gone.coordinator = None;
        d.clients.coordinate(&gone, &mut groups);
        assert!(d.clients.busy.is_empty(), "a dropped write frees its partition");
    });
}

#[test]
fn no_share_state_is_written_below_cluster_version_0_5() {
    Sim::new(44).run(|rt| async move {
        let mut groups = coordinator_at(&rt, crate::version::KAFKA_SINCE - 1).await;
        let mut d = CoordDriver::new(&rt);
        let last = groups[&G].raft_ref().last_index();
        assert_eq!(share_write_code(&mut d, &mut groups, share_write(3, 1, 10)).await, ErrorCode::UNSUPPORTED_VERSION);
        assert_eq!(groups[&G].raft_ref().last_index(), last, "nothing written");
        assert!(groups[&G].coordinator().shares().is_empty());
        let read = share_read_answer(&mut d, &mut groups).await;
        assert!(read.error == ErrorCode::NONE && !read.found, "a read finds nothing: {read:?}");
    });
}

#[test]
fn a_share_state_that_does_not_fit_a_batch_or_is_not_settled_is_refused() {
    use lotse_proto::{ShareStateBatch, share_batch_state};
    Sim::new(45).run(|rt| async move {
        let mut groups = coordinator_at(&rt, crate::version::KAFKA_SINCE).await;
        let mut d = CoordDriver::new(&rt);
        let Request::WriteShareState(mut w) = share_write(3, 1, 0) else { unreachable!() };
        // Alternating states never merge: 19 bytes each, past the 1 MiB a group takes.
        w.batches = (0..80_000)
            .map(|i| ShareStateBatch {
                first: 2 * i,
                last: 2 * i,
                delivery_count: 1,
                state: if i % 2 == 0 { share_batch_state::AVAILABLE } else { share_batch_state::ARCHIVED },
            })
            .collect();
        let code = share_write_code(&mut d, &mut groups, Request::WriteShareState(w.clone())).await;
        assert_eq!(code, ErrorCode::MESSAGE_TOO_LARGE);
        w.batches = vec![ShareStateBatch { first: 0, last: 1, delivery_count: 1, state: 1 }];
        let code = share_write_code(&mut d, &mut groups, Request::WriteShareState(w.clone())).await;
        assert_eq!(code, ErrorCode::INVALID_REQUEST, "acquired is never written");
        assert!(groups[&G].coordinator().shares().is_empty());
        // Batches wholly below the start are dropped, as Kafka drops them.
        w.start_offset = 10;
        w.batches = vec![
            ShareStateBatch { first: 0, last: 4, delivery_count: 1, state: share_batch_state::ACKNOWLEDGED },
            ShareStateBatch { first: 8, last: 12, delivery_count: 1, state: share_batch_state::AVAILABLE },
        ];
        assert_eq!(share_write_code(&mut d, &mut groups, Request::WriteShareState(w)).await, ErrorCode::NONE);
        let read = share_read_answer(&mut d, &mut groups).await;
        assert_eq!(read.batches.iter().map(|b| (b.first, b.last)).collect::<Vec<_>>(), vec![(8, 12)]);
    });
}
