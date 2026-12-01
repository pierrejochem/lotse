//! Byte rates (ADR 0148): over-rate requests are answered with
//! `throttle_ms`, never refused, and only what the rule names is charged.

use super::*;
use crate::metadata::{MetadataState, Rate};
use crate::throttle::{Dir, Limits};
use lotse_auth::roles::Subject;

const BIG: usize = 30_000;

fn limits(rates: &[(Option<&str>, Option<u64>, Option<u64>)]) -> Limits {
    let mut s = MetadataState::default();
    for (user, in_bps, out_bps) in rates {
        let subject = user.map(|u| Subject::User(u.into()));
        let rate = Rate { in_bps: *in_bps, out_bps: *out_bps, by_cluster_admin: true };
        s.rates.insert((lotse_proto::DEFAULT_TENANT.to_string(), subject), rate);
    }
    Limits::of(&s)
}

fn user(name: &str) -> Principal {
    Principal::User { name: name.into(), groups: Vec::new() }
}

fn fetch() -> Request {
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

/// One queue `a` (7) and, for publishing, queue `b` (8) and exchange `x`
/// (20) binding both under key `k`; everything in the default tenant.
struct Bench {
    streams: Vec<StreamConfig>,
    queues: Vec<QueueConfig>,
    exchanges: [lotse_route::Exchange; 1],
    access: crate::access::Access,
    addrs: BTreeMap<NodeId, String>,
}

impl Bench {
    fn new() -> Bench {
        Bench {
            streams: Vec::new(),
            queues: vec![QueueConfig::new("a", 7, G), QueueConfig::new("b", 8, G + 1)],
            exchanges: [lotse_route::Exchange {
                name: "x".into(),
                resource_id: 20,
                kind: lotse_route::ExchangeKind::Direct,
                bindings: vec![lotse_route::Binding::key(7, "k"), lotse_route::Binding::key(8, "k")],
            }],
            // Everyone here may do everything: the rates are the test.
            access: crate::access::Access::build(
                &crate::AuthConfig { admins: vec!["ada".into(), "bob".into()], ..crate::AuthConfig::none() },
                &[(7, "a".to_string()), (8, "b".to_string()), (20, "x".to_string())],
                &MetadataState::default(),
            ),
            addrs: BTreeMap::new(),
        }
    }

    /// The same with `a` (7) a stream on group `G`, for fetching.
    fn stream() -> Bench {
        let mut b = Bench::new();
        b.queues.clear();
        b.streams = vec![StreamConfig { name: "a".into(), resource_id: 7, partitions: vec![G] }];
        b
    }

    fn view<'a>(&'a self, rt: &SimRuntime, limits: &'a Limits) -> ClusterView<'a> {
        ClusterView {
            streams: &self.streams,
            queues: &self.queues,
            exchanges: &self.exchanges,
            deleted: &NOTHING_DELETED,
            group_session: Duration::from_secs(45),
            group_heartbeat: Duration::from_secs(5),
            admin: AdminView::default(),
            client_addrs: &self.addrs,
            zones: &NO_ZONES,
            coordinator: None,
            node: NodeView { limits, ..NodeView::default() },
            now: rt.now(),
            unix_ms: 0,
            access: &self.access,
            lagging: &NOT_LAGGING,
            current_voters: &NO_CURRENT,
            metadata_behind: false,
        }
    }
}

async fn queue_group(rt: &SimRuntime) -> Groups {
    group(rt, true).await
}

async fn group(rt: &SimRuntime, queue: bool) -> Groups {
    let options = crate::ReplicaOptions { queue, ..crate::ReplicaOptions::default() };
    let r = Replica::open_with(rt.clone(), "a", Config::new(1, vec![1]), Nothing, LogConfig::default(), options)
        .await
        .unwrap();
    let mut groups: Groups = BTreeMap::from([(G, r)]);
    for _ in 0..40 {
        let replica = groups.get_mut(&G).unwrap();
        replica.raft().tick();
        replica.process().await.unwrap();
    }
    groups
}

fn ask(outbox: &Arc<Outbox>, key: ApiKey, request: Request, principal: Principal) -> ClientRequest {
    ClientRequest {
        outbox: outbox.clone(),
        header: RequestHeader { api_key: key, api_version: 0, correlation_id: 5, flags: 0 },
        request,
        principal,
        mechanism: 0,
        read_at_least: Vec::new(),
        dialect: super::Dialect::Native,
    }
}

async fn rounds(clients: &mut Clients, view: &ClusterView<'_>, groups: &mut Groups) {
    for _ in 0..3 {
        groups.get_mut(&G).unwrap().process().await.unwrap();
        clients.after_round(view, groups).await.unwrap();
    }
}

/// The produce answers sent so far: each one's throttle time and error.
fn produced(outbox: &Outbox) -> Vec<(u32, ErrorCode)> {
    drain(outbox, ApiKey::PRODUCE)
        .0
        .iter()
        .map(|r| match r {
            Response::Produce(p) => (p.throttle_ms, p.resources[0].partitions[0].error),
            other => panic!("{other:?}"),
        })
        .collect()
}

#[test]
fn an_over_rate_produce_is_answered_with_throttle_ms() {
    Sim::new(1).run(|rt| async move {
        let mut groups = queue_group(&rt).await;
        let bench = Bench::new();
        let limits = limits(&[(None, Some(1_000), None)]);
        let view = bench.view(&rt, &limits);
        let (outbox, mut clients) = (Arc::new(Outbox::default()), Clients::default());
        clients
            .handle(ask(&outbox, ApiKey::PRODUCE, produce_request("small"), user("ada")), &view, &mut groups)
            .await
            .unwrap();
        rounds(&mut clients, &view, &mut groups).await;
        assert_eq!(produced(&outbox), [(0, ErrorCode::NONE)], "under the rate");
        let big = "x".repeat(BIG);
        clients
            .handle(ask(&outbox, ApiKey::PRODUCE, produce_request(&big), user("ada")), &view, &mut groups)
            .await
            .unwrap();
        rounds(&mut clients, &view, &mut groups).await;
        let got = produced(&outbox);
        assert_eq!(got.len(), 1);
        assert!(got[0].0 > 0, "slowed: {got:?}");
        assert_eq!(got[0].1, ErrorCode::NONE, "never refused for a rate");
    });
}

#[test]
fn a_fetch_over_the_out_rate_carries_throttle_ms() {
    Sim::new(2).run(|rt| async move {
        let mut groups = group(&rt, false).await;
        let bench = Bench::stream();
        let unlimited = Limits::default();
        let (outbox, mut clients) = (Arc::new(Outbox::default()), Clients::default());
        let big = "x".repeat(BIG);
        let free = bench.view(&rt, &unlimited);
        clients
            .handle(ask(&outbox, ApiKey::PRODUCE, produce_request(&big), user("ada")), &free, &mut groups)
            .await
            .unwrap();
        rounds(&mut clients, &free, &mut groups).await;
        assert_eq!(produced(&outbox), [(0, ErrorCode::NONE)]);
        let limits = limits(&[(None, None, Some(1_000))]);
        let view = bench.view(&rt, &limits);
        clients.handle(ask(&outbox, ApiKey::FETCH, fetch(), user("ada")), &view, &mut groups).await.unwrap();
        let (r, _) = drain(&outbox, ApiKey::FETCH);
        let [Response::Fetch(f)] = &r[..] else { panic!("{r:?}") };
        assert!(!f.resources[0].partitions[0].records.is_empty(), "the data is served: {f:?}");
        assert!(f.throttle_ms > 0, "and the reader slowed: {f:?}");
    });
}

#[test]
fn a_users_rate_throttles_only_that_user() {
    Sim::new(3).run(|rt| async move {
        let mut groups = queue_group(&rt).await;
        let bench = Bench::new();
        let limits = limits(&[(Some("ada"), Some(1_000), None)]);
        let view = bench.view(&rt, &limits);
        let (outbox, mut clients) = (Arc::new(Outbox::default()), Clients::default());
        let big = "x".repeat(BIG);
        clients
            .handle(ask(&outbox, ApiKey::PRODUCE, produce_request(&big), user("bob")), &view, &mut groups)
            .await
            .unwrap();
        rounds(&mut clients, &view, &mut groups).await;
        assert_eq!(produced(&outbox), [(0, ErrorCode::NONE)], "bob has no rate");
        clients
            .handle(ask(&outbox, ApiKey::PRODUCE, produce_request(&big), user("ada")), &view, &mut groups)
            .await
            .unwrap();
        rounds(&mut clients, &view, &mut groups).await;
        assert!(produced(&outbox)[0].0 > 0, "ada has");
    });
}

#[test]
fn node_traffic_is_never_charged() {
    Sim::new(4).run(|rt| async move {
        let mut groups = queue_group(&rt).await;
        let bench = Bench::new();
        let limits = limits(&[(None, Some(1_000), Some(1_000))]);
        let view = bench.view(&rt, &limits);
        let (outbox, mut clients) = (Arc::new(Outbox::default()), Clients::default());
        let big = "x".repeat(BIG);
        for _ in 0..2 {
            let req = ask(&outbox, ApiKey::PRODUCE, produce_request(&big), Principal::Node(2));
            clients.handle(req, &view, &mut groups).await.unwrap();
            rounds(&mut clients, &view, &mut groups).await;
        }
        assert_eq!(produced(&outbox), [(0, ErrorCode::NONE), (0, ErrorCode::NONE)]);
        assert_eq!(clients.counted(lotse_proto::DEFAULT_TENANT, None, Dir::In, &view), 0);
    });
}

#[test]
fn a_publish_to_two_queues_is_charged_once() {
    Sim::new(5).run(|rt| async move {
        let mut groups = queue_group(&rt).await;
        let bench = Bench::new();
        let limits = limits(&[(None, Some(1 << 30), None)]);
        let view = bench.view(&rt, &limits);
        let (outbox, mut clients) = (Arc::new(Outbox::default()), Clients::default());
        let mut b = BatchBuilder::new(BatchOptions::default());
        b.push(0, None, Some("x".repeat(BIG).as_bytes()), &[]);
        let batch = b.finish().unwrap();
        let bytes = batch.len() as u64;
        let entry = lotse_proto::PublishEntry { exchange_id: 20, routing_key: "k".into(), mandatory: false, batch };
        let publish =
            Request::Publish(lotse_proto::PublishRequest { txn_id: None, timeout_ms: 1_000, entries: vec![entry] });
        clients.handle(ask(&outbox, ApiKey::PUBLISH, publish, user("ada")), &view, &mut groups).await.unwrap();
        assert_eq!(
            clients.counted(lotse_proto::DEFAULT_TENANT, None, Dir::In, &view),
            bytes,
            "routed to two queues of the tenant, counted once"
        );
    });
}

fn subscribe(credit_msgs: u32) -> Request {
    Request::Subscribe(lotse_proto::SubscribeRequest {
        queue_id: 7,
        consumer_tag: "w".into(),
        credit_msgs,
        credit_bytes: 1 << 24,
        exclusive: false,
        notify_active: false,
        resume: None,
        held: None,
    })
}

/// The offsets pushed so far.
fn pushed(outbox: &Outbox) -> Vec<u64> {
    let (_, pushes) = drain(outbox, ApiKey::SUBSCRIBE);
    pushes.iter().flat_map(|p| p.deliveries.iter().map(|d| d.offset)).collect()
}

#[test]
fn deliveries_over_the_out_rate_pause_and_resume() {
    Sim::new(6).run(|rt| async move {
        let mut groups = queue_group(&rt).await;
        let bench = Bench::new();
        let limits = limits(&[(None, None, Some(1_000))]);
        let (outbox, mut clients) = (Arc::new(Outbox::default()), Clients::default());
        let big = "x".repeat(BIG);
        let view = bench.view(&rt, &limits);
        for _ in 0..3 {
            clients
                .handle(ask(&outbox, ApiKey::PRODUCE, produce_request(&big), user("ada")), &view, &mut groups)
                .await
                .unwrap();
            rounds(&mut clients, &view, &mut groups).await;
            produced(&outbox);
        }
        clients.handle(ask(&outbox, ApiKey::SUBSCRIBE, subscribe(100), user("ada")), &view, &mut groups).await.unwrap();
        rounds(&mut clients, &view, &mut groups).await;
        let mut got = pushed(&outbox);
        assert!(!got.is_empty(), "the first round goes out");
        assert!(outbox.pauses().paused(Dir::Out, rt.now()), "and pauses the connection");
        for _ in 0..2 {
            clients
                .handle(ask(&outbox, ApiKey::PRODUCE, produce_request(&big), user("ada")), &view, &mut groups)
                .await
                .unwrap();
            rounds(&mut clients, &view, &mut groups).await;
            let (_, pushes) = drain(&outbox, ApiKey::PRODUCE);
            assert!(pushes.is_empty(), "nothing new while paused: {pushes:?}");
        }
        rt.sleep(Duration::from_millis(u64::from(crate::throttle::MAX_THROTTLE_MS) + 1)).await;
        for _ in 0..10 {
            let later = bench.view(&rt, &limits);
            rounds(&mut clients, &later, &mut groups).await;
            got.extend(pushed(&outbox));
            rt.sleep(Duration::from_millis(u64::from(crate::throttle::MAX_THROTTLE_MS) + 1)).await;
        }
        let mut unique = got.clone();
        unique.sort_unstable();
        unique.dedup();
        assert_eq!(unique.len(), got.len(), "none twice: {got:?}");
        assert_eq!(got.len(), 5, "all of them, in the end: {got:?}");
    });
}

#[test]
fn an_in_pause_lets_deliveries_and_acks_through() {
    Sim::new(7).run(|rt| async move {
        let mut groups = queue_group(&rt).await;
        let bench = Bench::new();
        let limits = limits(&[(None, Some(1_000), None)]);
        let view = bench.view(&rt, &limits);
        let (outbox, mut clients) = (Arc::new(Outbox::default()), Clients::default());
        let big = "x".repeat(BIG);
        clients
            .handle(ask(&outbox, ApiKey::PRODUCE, produce_request(&big), user("ada")), &view, &mut groups)
            .await
            .unwrap();
        rounds(&mut clients, &view, &mut groups).await;
        assert!(produced(&outbox)[0].0 > 0);
        assert!(outbox.pauses().paused(Dir::In, rt.now()), "the producer is slowed");
        clients.handle(ask(&outbox, ApiKey::SUBSCRIBE, subscribe(10), user("ada")), &view, &mut groups).await.unwrap();
        rounds(&mut clients, &view, &mut groups).await;
        let got = pushed(&outbox);
        assert_eq!(got.len(), 1, "the same connection still receives: {got:?}");
        let ack = Request::Ack(lotse_proto::AckRequest::plain(7, vec![(got[0], got[0] + 1)]));
        clients.handle(ask(&outbox, ApiKey::ACK, ack, user("ada")), &view, &mut groups).await.unwrap();
        rounds(&mut clients, &view, &mut groups).await;
        let (r, _) = drain(&outbox, ApiKey::ACK);
        assert!(matches!(&r[..], [Response::Outcome(o)] if o.error == ErrorCode::NONE), "and acks: {r:?}");
    });
}

#[test]
fn throttling_shows_on_the_observation() {
    Sim::new(8).run(|rt| async move {
        let mut groups = queue_group(&rt).await;
        let bench = Bench::new();
        let limits = limits(&[(None, Some(1_000), None)]);
        let view = bench.view(&rt, &limits);
        let (outbox, mut clients) = (Arc::new(Outbox::default()), Clients::default());
        let big = "x".repeat(BIG);
        clients
            .handle(ask(&outbox, ApiKey::PRODUCE, produce_request(&big), user("ada")), &view, &mut groups)
            .await
            .unwrap();
        rounds(&mut clients, &view, &mut groups).await;
        let delay = produced(&outbox)[0].0;
        let obs = clients.observe(&view, &groups);
        let tenant = lotse_proto::DEFAULT_TENANT;
        assert_eq!(obs.throttle_ms.len(), 1);
        assert_eq!((obs.throttle_ms[0].tenant.as_str(), obs.throttle_ms[0].ms), (tenant, u64::from(delay)));
        assert!(
            obs.rates.iter().any(|r| r.tenant == tenant && r.direction == "in" && r.bps > 1_000),
            "{:?}",
            obs.rates
        );
    });
}
