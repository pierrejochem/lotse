use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use lotse_kafka::frame::RequestHeader;
use lotse_kafka::messages::join_group_request::JoinGroupRequestProtocol;
use lotse_kafka::messages::leave_group_request::MemberIdentity;
use lotse_kafka::messages::sync_group_request::SyncGroupRequestAssignment;
use lotse_kafka::messages::{
    JoinGroupRequest, JoinGroupResponse, LeaveGroupRequest, LeaveGroupResponse, SyncGroupRequest, SyncGroupResponse,
};
use lotse_kafka::wire::Decode;
use lotse_log::LogConfig;
use lotse_raft::{Config, NodeId};
use lotse_rt::{Clock, Instant};
use lotse_sim::{Sim, SimRuntime};

use super::*;
use crate::client::{AdminView, NodeView};
use crate::kafka::{DEFAULT_ADVERTISE, KafkaListener};

#[derive(Debug, Default)]
struct Nothing;

impl StateMachine for Nothing {
    fn apply(&mut self, _: &lotse_record::Batch) {}
    fn snapshot(&self) -> Bytes {
        Bytes::new()
    }
    fn restore(&mut self, _: &[u8]) -> Result<(), String> {
        Ok(())
    }
}

/// One group, both the metadata and the coordinator group, its own quorum.
const G: GroupId = 2;

static OPEN: std::sync::LazyLock<crate::access::Access> = std::sync::LazyLock::new(|| {
    crate::access::Access::build(&crate::AuthConfig::none(), &[], &crate::metadata::MetadataState::default())
});
static NOTHING_DELETED: crate::metadata::Deleted = crate::metadata::Deleted::NONE;
static NO_ZONES: BTreeMap<NodeId, String> = BTreeMap::new();
static NOT_LAGGING: BTreeSet<GroupId> = BTreeSet::new();
static NO_CURRENT: BTreeMap<GroupId, BTreeSet<NodeId>> = BTreeMap::new();
static NO_ADDRS: BTreeMap<NodeId, String> = BTreeMap::new();
static NO_VOTERS: BTreeMap<GroupId, Vec<NodeId>> = BTreeMap::new();

fn view(now: Instant) -> ClusterView<'static> {
    ClusterView {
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
            voters: &NO_VOTERS,
            ..AdminView::default()
        },
        client_addrs: &NO_ADDRS,
        zones: &NO_ZONES,
        coordinator: Some(G),
        node: NodeView::default(),
        now,
        unix_ms: 0,
        access: &OPEN,
        lagging: &NOT_LAGGING,
        current_voters: &NO_CURRENT,
        metadata_behind: false,
    }
}

/// The group's replica, leading at cluster version 0.5.
async fn coordinator(rt: &SimRuntime) -> Groups<SimRuntime, Nothing> {
    let r = Replica::open(rt.clone(), "c", Config::new(1, vec![1]), Nothing, LogConfig::default()).await.unwrap();
    let mut groups = BTreeMap::from([(G, r)]);
    let replica = groups.get_mut(&G).unwrap();
    for _ in 0..40 {
        replica.raft().tick();
        replica.process().await.unwrap();
    }
    let version = crate::version::KAFKA_SINCE;
    replica.propose_internal(crate::metadata::record(&crate::metadata::Change::SetClusterVersion { version })).unwrap();
    for _ in 0..3 {
        replica.process().await.unwrap();
    }
    groups
}

fn header(api_key: i16, api_version: i16, correlation_id: i32) -> RequestHeader {
    RequestHeader { api_key, api_version, correlation_id, client_id: Some("c".into()) }
}

/// The answers written to `outbox` so far, each without its correlation id, the header's tag byte cut where the
/// version is flexible.
fn frames(outbox: &Outbox) -> Vec<Bytes> {
    outbox.queue.lock().unwrap().drain(..).map(|f| f.slice(4..)).collect()
}

/// A classic group whose leader's sync record is still on its way when the leader leaves: the group's next record
/// (it emptied) waits for the first and is written after it, never dropped, so the state ends empty.
#[test]
fn a_record_asked_for_while_one_is_on_its_way_is_written_after_it() {
    Sim::new(3).run(|rt| async move {
        let mut groups = coordinator(&rt).await;
        let mut clients = Clients::default();
        let listener = Arc::new(KafkaListener {
            tenant: crate::DEFAULT_TENANT.into(),
            port: Some(9092),
            server_names: Vec::new(),
            advertise: DEFAULT_ADVERTISE.into(),
            auto_create_topics: true,
        });
        let outbox = Arc::new(Outbox::kafka(listener));
        let start = rt.now();
        let call =
            |clients: &mut Clients, groups: &mut Groups<SimRuntime, Nothing>, ms: u64, h: RequestHeader, call| {
                assert!(outbox.kafka_reserve(h.correlation_id as u32));
                let req = ClassicRequest { header: h, key: "g".into(), call };
                clients.classic(outbox.clone(), req, &view(start + Duration::from_millis(ms)), groups);
            };
        // Version 3: no member id round trip. Alone, it is given generation 1 once the initial delay is over.
        let join = JoinGroupRequest {
            group_id: "g".into(),
            session_timeout_ms: 10_000,
            rebalance_timeout_ms: 10_000,
            protocol_type: "consumer".into(),
            protocols: vec![JoinGroupRequestProtocol { name: "range".into(), ..Default::default() }],
            ..Default::default()
        };
        call(&mut clients, &mut groups, 0, header(11, 3, 1), ClassicCall::Join(join));
        clients.classic_round(&view(start + Duration::from_millis(3_001)), &mut groups);
        let [j] = &frames(&outbox)[..] else { panic!("one join answer") };
        let j = JoinGroupResponse::decode(&mut j.clone(), 3).unwrap();
        assert_eq!((j.error_code, j.generation_id), (0, 1), "{j:?}");

        // The leader's sync asks for generation 1's record; the leader leaves before it is applied, which empties
        // the group and asks for a second record.
        let sync = SyncGroupRequest {
            group_id: "g".into(),
            generation_id: 1,
            member_id: j.member_id.clone(),
            assignments: vec![SyncGroupRequestAssignment { member_id: j.member_id.clone(), ..Default::default() }],
            ..Default::default()
        };
        call(&mut clients, &mut groups, 3_010, header(14, 3, 2), ClassicCall::Sync(sync));
        assert!(frames(&outbox).is_empty(), "the sync waits for its record");
        assert!(clients.busy.contains(&Busy::Group("g".into())), "busy while its record is on its way");
        let leave = LeaveGroupRequest {
            group_id: "g".into(),
            members: vec![MemberIdentity { member_id: j.member_id.clone(), ..Default::default() }],
            ..Default::default()
        };
        call(&mut clients, &mut groups, 3_020, header(13, 3, 3), ClassicCall::Leave(leave));
        let answers = frames(&outbox);
        let [s, l] = &answers[..] else { panic!("the sync and the leave answered: {answers:?}") };
        let s = SyncGroupResponse::decode(&mut s.clone(), 3).unwrap();
        assert_eq!(s.error_code, 25, "its member left before the generation's record was written: {s:?}");
        let l = LeaveGroupResponse::decode(&mut l.clone(), 3).unwrap();
        assert_eq!(l.members[0].error_code, 0, "{l:?}");

        for _ in 0..6 {
            groups.get_mut(&G).unwrap().process().await.unwrap();
            clients.classic_round(&view(start + Duration::from_millis(3_030)), &mut groups);
        }
        let state = groups[&G].coordinator().groups().classic.get("g").cloned().expect("the group is recorded");
        assert_eq!(state.generation, 2, "the second record is written after the first: {state:?}");
        assert!(state.members.is_empty(), "{state:?}");
        assert!(!clients.busy.contains(&Busy::Group("g".into())), "free once both are written");
    });
}

/// A record proposed before the coordinator's leader started a new term never reaches a group loaded in the new
/// term: the two may share a generation and a sequence number, and the old record's index may be taken by another
/// entry. Here two records are lost with the old term, the second at an index beyond the new term's first entry, and
/// a static member's next instance is still answered once its own record is written.
#[test]
fn a_record_of_an_earlier_term_never_reaches_a_group_loaded_later() {
    Sim::new(4).run(|rt| async move {
        let mut groups = coordinator(&rt).await;
        let mut clients = Clients::default();
        let listener = Arc::new(KafkaListener {
            tenant: crate::DEFAULT_TENANT.into(),
            port: Some(9092),
            server_names: Vec::new(),
            advertise: DEFAULT_ADVERTISE.into(),
            auto_create_topics: true,
        });
        let (og, oh) = (Arc::new(Outbox::kafka(listener.clone())), Arc::new(Outbox::kafka(listener)));
        let start = rt.now();
        let at = |ms: u64| view(start + Duration::from_millis(ms));
        let call = |clients: &mut Clients,
                    groups: &mut Groups<SimRuntime, Nothing>,
                    outbox: &Arc<Outbox>,
                    ms: u64,
                    h: RequestHeader,
                    call: ClassicCall| {
            assert!(outbox.kafka_reserve(h.correlation_id as u32));
            let key = if Arc::ptr_eq(outbox, &og) { "g" } else { "h" };
            let req = ClassicRequest { header: h, key: key.into(), call };
            clients.classic(outbox.clone(), req, &at(ms), groups);
        };
        let join = |group: &str, instance: Option<&str>| JoinGroupRequest {
            group_id: group.into(),
            session_timeout_ms: 10_000,
            rebalance_timeout_ms: 10_000,
            group_instance_id: instance.map(Into::into),
            protocol_type: "consumer".into(),
            protocols: vec![JoinGroupRequestProtocol { name: "range".into(), ..Default::default() }],
            ..Default::default()
        };
        let sync = |group: &str, member: &str, instance: Option<&str>| SyncGroupRequest {
            group_id: group.into(),
            generation_id: 1,
            member_id: member.into(),
            group_instance_id: instance.map(Into::into),
            ..Default::default()
        };
        let decode_join = |f: &Bytes| JoinGroupResponse::decode(&mut f.clone(), 5).unwrap();

        // `g`: a static member at generation 1, written and heard of; `h`: a plain one joined.
        call(&mut clients, &mut groups, &og, 0, header(11, 5, 1), ClassicCall::Join(join("g", Some("i1"))));
        // Version 3, which has no member id round trip.
        call(&mut clients, &mut groups, &oh, 0, header(11, 3, 1), ClassicCall::Join(join("h", None)));
        clients.classic_round(&at(3_001), &mut groups);
        let [jg] = &frames(&og)[..] else { panic!("g's join answered") };
        let [jh] = &frames(&oh)[..] else { panic!("h's join answered") };
        let (jg, jh) = (decode_join(jg), JoinGroupResponse::decode(&mut jh.clone(), 3).unwrap());
        assert_eq!((jg.generation_id, jh.generation_id), (1, 1));
        call(
            &mut clients,
            &mut groups,
            &og,
            3_010,
            header(14, 5, 2),
            ClassicCall::Sync(sync("g", &jg.member_id, Some("i1"))),
        );
        for _ in 0..3 {
            groups.get_mut(&G).unwrap().process().await.unwrap();
            clients.classic_round(&at(3_020), &mut groups);
        }
        assert_eq!(frames(&og).len(), 1, "g's sync answered once written");

        // Two records on their way, `h`'s generation and then `g`'s static replacement, are lost with the term: the
        // node restarts without having written them and leads in a new term, whose first entry takes `h`'s index.
        call(
            &mut clients,
            &mut groups,
            &oh,
            3_030,
            header(14, 3, 2),
            ClassicCall::Sync(sync("h", &jh.member_id, None)),
        );
        call(&mut clients, &mut groups, &og, 3_030, header(11, 5, 3), ClassicCall::Join(join("g", Some("i1"))));
        assert!(frames(&og).is_empty() && frames(&oh).is_empty(), "both wait for their records");
        drop(groups);
        let r = Replica::open(rt.clone(), "c", Config::new(1, vec![1]), Nothing, LogConfig::default()).await.unwrap();
        let mut groups = BTreeMap::from([(G, r)]);
        for _ in 0..40 {
            let replica = groups.get_mut(&G).unwrap();
            replica.raft().tick();
            replica.process().await.unwrap();
        }
        clients.classic_round(&at(3_100), &mut groups);
        assert_eq!(
            (frames(&og).len(), frames(&oh).len()),
            (1, 1),
            "the old term's waiters are answered NOT_COORDINATOR"
        );

        // `g`'s next instance: generation 1 again, and the loaded group's record 1, at the index the lost one had.
        call(&mut clients, &mut groups, &og, 3_200, header(11, 5, 4), ClassicCall::Join(join("g", Some("i1"))));
        clients.classic_round(&at(3_210), &mut groups);
        assert!(frames(&og).is_empty(), "nothing is given out before its own record is applied");
        for _ in 0..3 {
            groups.get_mut(&G).unwrap().process().await.unwrap();
            clients.classic_round(&at(3_220), &mut groups);
        }
        let [j] = &frames(&og)[..] else { panic!("the new instance's join is answered once its record is written") };
        let j = decode_join(j);
        assert_eq!((j.error_code, j.generation_id), (0, 1), "{j:?}");
        let state = &groups[&G].coordinator().groups().classic["g"];
        assert!(state.members.contains_key(&j.member_id), "written with the new member id: {state:?}");
        assert!(!clients.busy.contains(&Busy::Group("g".into())), "free once written");
    });
}

#[test]
fn no_classic_record_is_written_below_0_5() {
    let g = ClassicStable { generation: 1, ..ClassicStable::default() };
    assert_eq!(classic_record("g", &g, false), Err(crate::groups::Unwritten::BeforeKafka));
    assert!(classic_record("g", &g, true).is_ok());
}

/// Two replicas of group `G` on their own disks.
async fn two(rt: &SimRuntime) -> BTreeMap<NodeId, Groups<SimRuntime, Nothing>> {
    let mut nodes = BTreeMap::new();
    for id in 1..=2 {
        let cfg = Config { pre_vote: false, ..Config::new(id, vec![1, 2]) };
        let r = Replica::open(rt.node(&format!("n{id}")), "c", cfg, Nothing, LogConfig::default()).await.unwrap();
        nodes.insert(id, BTreeMap::from([(G, r)]));
    }
    nodes
}

/// One round of both replicas: each ticks and processes, and their messages are delivered, but for a leader's
/// `TimeoutNow`, so a transfer never completes.
async fn pump(nodes: &mut BTreeMap<NodeId, Groups<SimRuntime, Nothing>>, tick: bool) {
    let mut sent = Vec::new();
    for (id, groups) in nodes.iter_mut() {
        let r = groups.get_mut(&G).unwrap();
        if tick {
            r.raft().tick();
        }
        let out = r.process().await.unwrap();
        sent.extend(out.messages.into_iter().map(|s| (*id, s.to, s.msg)));
    }
    for (from, to, msg) in sent {
        if !matches!(msg, lotse_raft::Message::TimeoutNow { .. }) {
            nodes.get_mut(&to).unwrap().get_mut(&G).unwrap().raft().step(from, msg);
        }
    }
}

/// A classic record refused because the coordinator's leader is handing over in its term (a leader transfer) is
/// proposed again and written once the transfer is over, and meanwhile the group keeps its kind: a native heartbeat
/// for it is refused.
#[test]
fn a_record_refused_during_a_leader_transfer_is_written_afterwards_and_the_group_keeps_its_kind() {
    Sim::new(5).run(|rt| async move {
        let mut nodes = two(&rt).await;
        nodes.get_mut(&1).unwrap().get_mut(&G).unwrap().raft().campaign_soon();
        for _ in 0..30 {
            pump(&mut nodes, true).await;
        }
        let leads = |nodes: &BTreeMap<NodeId, Groups<SimRuntime, Nothing>>| {
            let raft = nodes[&1][&G].raft_ref();
            (raft.role() == lotse_raft::Role::Leader).then_some(raft.term())
        };
        let term = leads(&nodes).expect("node 1 leads");
        let version = crate::version::KAFKA_SINCE;
        let leader = nodes.get_mut(&1).unwrap().get_mut(&G).unwrap();
        leader
            .propose_internal(crate::metadata::record(&crate::metadata::Change::SetClusterVersion { version }))
            .unwrap();
        for _ in 0..5 {
            pump(&mut nodes, false).await;
        }

        let mut clients = Clients::default();
        let listener = Arc::new(KafkaListener {
            tenant: crate::DEFAULT_TENANT.into(),
            port: Some(9092),
            server_names: Vec::new(),
            advertise: DEFAULT_ADVERTISE.into(),
            auto_create_topics: true,
        });
        let outbox = Arc::new(Outbox::kafka(listener));
        let start = rt.now();
        let at = |ms: u64| view(start + Duration::from_millis(ms));
        let call =
            |clients: &mut Clients, groups: &mut Groups<SimRuntime, Nothing>, ms: u64, h: RequestHeader, call| {
                assert!(outbox.kafka_reserve(h.correlation_id as u32));
                let req = ClassicRequest { header: h, key: "g".into(), call };
                clients.classic(outbox.clone(), req, &at(ms), groups);
            };
        let join = JoinGroupRequest {
            group_id: "g".into(),
            session_timeout_ms: 10_000,
            rebalance_timeout_ms: 10_000,
            protocol_type: "consumer".into(),
            protocols: vec![JoinGroupRequestProtocol { name: "range".into(), ..Default::default() }],
            ..Default::default()
        };
        call(&mut clients, nodes.get_mut(&1).unwrap(), 0, header(11, 3, 1), ClassicCall::Join(join));
        clients.classic_round(&at(3_001), nodes.get_mut(&1).unwrap());
        let [j] = &frames(&outbox)[..] else { panic!("one join answer") };
        let j = JoinGroupResponse::decode(&mut j.clone(), 3).unwrap();
        assert_eq!((j.error_code, j.generation_id), (0, 1), "{j:?}");

        // The leader hands over to node 2, which never gets the word to campaign: the leader refuses proposals
        // until the transfer times out, still leading in its term.
        nodes.get_mut(&1).unwrap().get_mut(&G).unwrap().raft().transfer_leadership(2).unwrap();
        let sync = SyncGroupRequest {
            group_id: "g".into(),
            generation_id: 1,
            member_id: j.member_id.clone(),
            assignments: vec![SyncGroupRequestAssignment { member_id: j.member_id.clone(), ..Default::default() }],
            ..Default::default()
        };
        call(&mut clients, nodes.get_mut(&1).unwrap(), 3_010, header(14, 3, 2), ClassicCall::Sync(sync));
        assert!(frames(&outbox).is_empty(), "the sync waits for its record");

        // Meanwhile a native consumer may not take the group.
        let native = Arc::new(Outbox::default());
        let heartbeat = lotse_proto::Request::GroupHeartbeat(lotse_proto::GroupHeartbeatRequest {
            group_id: "g".into(),
            tenant: crate::DEFAULT_TENANT.into(),
            member_id: String::new(),
            member_epoch: 0,
            rebalance_timeout_ms: 10_000,
            subscribed: Some(Vec::new()),
            owned: None,
            instance_id: None,
            subscribed_pattern: None,
        });
        let header_native = lotse_proto::RequestHeader {
            api_key: lotse_proto::ApiKey::GROUP_HEARTBEAT,
            api_version: 0,
            correlation_id: 1,
            flags: 0,
        };
        let req = crate::client::ClientRequest {
            outbox: native.clone(),
            header: header_native,
            request: heartbeat,
            principal: crate::auth::Principal::Anonymous,
            mechanism: 0,
            read_at_least: Vec::new(),
            dialect: crate::client::Dialect::Native,
        };
        clients.handle(req, &at(3_020), nodes.get_mut(&1).unwrap()).await.unwrap();
        let frame = native.queue.lock().unwrap().pop_front().expect("the heartbeat is answered");
        let (_, answer) = lotse_proto::decode_response(frame, lotse_proto::ApiKey::GROUP_HEARTBEAT).unwrap();
        let lotse_proto::Response::GroupHeartbeat(h) = answer else { panic!("{answer:?}") };
        assert_eq!(h.error, lotse_proto::ErrorCode::INCONSISTENT_GROUP_PROTOCOL, "{h:?}");

        // The transfer times out; the record is proposed again, written, and the sync answered.
        for i in 0..60 {
            pump(&mut nodes, true).await;
            clients.classic_round(&at(3_030 + i), nodes.get_mut(&1).unwrap());
        }
        assert_eq!(leads(&nodes), Some(term), "node 1 still leads in its term");
        let [s] = &frames(&outbox)[..] else { panic!("the sync answered once its record is written") };
        let s = SyncGroupResponse::decode(&mut s.clone(), 3).unwrap();
        assert_eq!(s.error_code, 0, "{s:?}");
        let state = nodes[&1][&G].coordinator().groups();
        assert_eq!(state.classic["g"].generation, 1);
        assert!(!state.groups.get("g").is_some_and(|g| !g.members.is_empty()), "no native member: {state:?}");
    });
}

/// A coordinator that leads but has not applied an entry of its term is still loading: a heartbeat is answered
/// NONE, as Kafka's service answers it, and a join `COORDINATOR_LOAD_IN_PROGRESS`.
#[test]
fn a_heartbeat_to_a_coordinator_still_loading_is_answered_none() {
    Sim::new(6).run(|rt| async move {
        drop(coordinator(&rt).await);
        let r = Replica::open(rt.clone(), "c", Config::new(1, vec![1]), Nothing, LogConfig::default()).await.unwrap();
        let mut groups = BTreeMap::from([(G, r)]);
        let replica = groups.get_mut(&G).unwrap();
        for _ in 0..40 {
            if replica.raft_ref().role() == lotse_raft::Role::Leader {
                break;
            }
            replica.raft().tick();
        }
        let raft = replica.raft_ref();
        assert_eq!(raft.role(), lotse_raft::Role::Leader);
        assert_ne!(raft.log().term_at(replica.applied()), Some(raft.term()), "nothing of its term applied yet");
        let mut clients = Clients::default();
        let listener = Arc::new(KafkaListener {
            tenant: crate::DEFAULT_TENANT.into(),
            port: Some(9092),
            server_names: Vec::new(),
            advertise: DEFAULT_ADVERTISE.into(),
            auto_create_topics: true,
        });
        let outbox = Arc::new(Outbox::kafka(listener));
        let now = rt.now();
        let heartbeat = lotse_kafka::messages::HeartbeatRequest {
            group_id: "g".into(),
            generation_id: 1,
            member_id: "m".into(),
            ..Default::default()
        };
        assert!(outbox.kafka_reserve(1));
        let req = ClassicRequest { header: header(12, 3, 1), key: "g".into(), call: ClassicCall::Heartbeat(heartbeat) };
        clients.classic(outbox.clone(), req, &view(now), &mut groups);
        let join = JoinGroupRequest { group_id: "g".into(), session_timeout_ms: 10_000, ..Default::default() };
        assert!(outbox.kafka_reserve(2));
        let req = ClassicRequest { header: header(11, 3, 2), key: "g".into(), call: ClassicCall::Join(join) };
        clients.classic(outbox.clone(), req, &view(now), &mut groups);
        let [h, j] = &frames(&outbox)[..] else { panic!("both answered") };
        let h = lotse_kafka::messages::HeartbeatResponse::decode(&mut h.clone(), 3).unwrap();
        assert_eq!(h.error_code, 0, "{h:?}");
        let j = JoinGroupResponse::decode(&mut j.clone(), 3).unwrap();
        assert_eq!(j.error_code, code::COORDINATOR_LOAD_IN_PROGRESS, "{j:?}");
    });
}

/// The safety net: a record of a classic group too long for a batch, should one be asked for, is not proposed; the
/// group goes back to its record, and each request waiting in it is answered once, with `UNKNOWN_SERVER_ERROR`.
#[test]
fn a_record_too_long_for_a_batch_resets_the_group_to_its_record_and_answers_every_waiter_once() {
    Sim::new(5).run(|rt| async move {
        let mut groups = coordinator(&rt).await;
        let mut clients = Clients::default();
        let listener = Arc::new(KafkaListener {
            tenant: crate::DEFAULT_TENANT.into(),
            port: Some(9092),
            server_names: Vec::new(),
            advertise: DEFAULT_ADVERTISE.into(),
            auto_create_topics: true,
        });
        let outbox = Arc::new(Outbox::kafka(listener));
        let start = rt.now();
        let at = |ms: u64| view(start + Duration::from_millis(ms));
        let call =
            |clients: &mut Clients, groups: &mut Groups<SimRuntime, Nothing>, ms: u64, h: RequestHeader, call| {
                assert!(outbox.kafka_reserve(h.correlation_id as u32));
                let req = ClassicRequest { header: h, key: "g".into(), call };
                clients.classic(outbox.clone(), req, &at(ms), groups);
            };
        let join = JoinGroupRequest {
            group_id: "g".into(),
            session_timeout_ms: 10_000,
            rebalance_timeout_ms: 10_000,
            protocol_type: "consumer".into(),
            protocols: vec![JoinGroupRequestProtocol { name: "range".into(), ..Default::default() }],
            ..Default::default()
        };
        // Generation 1 of one member, written.
        call(&mut clients, &mut groups, 0, header(11, 3, 1), ClassicCall::Join(join.clone()));
        clients.classic_round(&at(3_001), &mut groups);
        let [j] = &frames(&outbox)[..] else { panic!("one join answer") };
        let j = JoinGroupResponse::decode(&mut j.clone(), 3).unwrap();
        let sync = SyncGroupRequest {
            group_id: "g".into(),
            generation_id: 1,
            member_id: j.member_id.clone(),
            assignments: vec![SyncGroupRequestAssignment { member_id: j.member_id.clone(), ..Default::default() }],
            ..Default::default()
        };
        call(&mut clients, &mut groups, 3_010, header(14, 3, 2), ClassicCall::Sync(sync));
        for _ in 0..6 {
            groups.get_mut(&G).unwrap().process().await.unwrap();
            clients.classic_round(&at(3_020), &mut groups);
        }
        assert_eq!(frames(&outbox).len(), 1, "the sync answered once its record is written");
        let recorded = groups[&G].coordinator().groups().classic.get("g").cloned().expect("generation 1 is recorded");
        assert!(!clients.busy.contains(&Busy::Group("g".into())));

        // A second member joins and waits in the rebalance it starts.
        call(&mut clients, &mut groups, 3_030, header(11, 3, 3), ClassicCall::Join(join));
        assert!(frames(&outbox).is_empty(), "the join waits");

        // A record of the group too long for a batch.
        let mut huge = recorded.clone();
        huge.members.values_mut().for_each(|m| m.assignment = Bytes::from(vec![1u8; 1_100 * 1024]));
        clients.classic_persist("g", huge, 99, &at(3_040), &mut groups);
        let answers = frames(&outbox);
        let [a] = &answers[..] else { panic!("the waiting join answered once: {} answers", answers.len()) };
        let a = JoinGroupResponse::decode(&mut a.clone(), 3).unwrap();
        assert_eq!(a.error_code, -1, "{a:?}");
        assert_eq!(clients.classic.groups["g"].stable, recorded, "back to its record");
        assert!(!clients.busy.contains(&Busy::Group("g".into())), "nothing was proposed");
        clients.classic_round(&at(3_050), &mut groups);
        assert!(frames(&outbox).is_empty(), "and nothing is answered twice");
    });
}

/// A classic group's record asked for while this node's metadata view may be behind and does not have 0.5 in force
/// (ADR 0164) waits, unwritten, with its members' answers, instead of the group going back with `UNSUPPORTED_VERSION`;
/// it is written in the first round that can tell the version is in force.
#[test]
fn a_record_asked_for_while_the_version_is_unknown_waits() {
    Sim::new(5).run(|rt| async move {
        // Leading, no cluster version applied yet.
        let r = Replica::open(rt.clone(), "c", Config::new(1, vec![1]), Nothing, LogConfig::default()).await.unwrap();
        let mut groups = BTreeMap::from([(G, r)]);
        for _ in 0..40 {
            let replica = groups.get_mut(&G).unwrap();
            replica.raft().tick();
            replica.process().await.unwrap();
        }
        let mut clients = Clients::default();
        let listener = Arc::new(KafkaListener {
            tenant: crate::DEFAULT_TENANT.into(),
            port: Some(9092),
            server_names: Vec::new(),
            advertise: DEFAULT_ADVERTISE.into(),
            auto_create_topics: true,
        });
        let outbox = Arc::new(Outbox::kafka(listener));
        let start = rt.now();
        let behind = |ms: u64| ClusterView { metadata_behind: true, ..view(start + Duration::from_millis(ms)) };
        let join = JoinGroupRequest {
            group_id: "g".into(),
            session_timeout_ms: 10_000,
            rebalance_timeout_ms: 10_000,
            protocol_type: "consumer".into(),
            protocols: vec![JoinGroupRequestProtocol { name: "range".into(), ..Default::default() }],
            ..Default::default()
        };
        assert!(outbox.kafka_reserve(1));
        let req = ClassicRequest { header: header(11, 3, 1), key: "g".into(), call: ClassicCall::Join(join) };
        clients.classic(outbox.clone(), req, &behind(0), &mut groups);
        clients.classic_round(&behind(3_001), &mut groups);
        let [j] = &frames(&outbox)[..] else { panic!("one join answer") };
        let j = JoinGroupResponse::decode(&mut j.clone(), 3).unwrap();
        assert_eq!((j.error_code, j.generation_id), (0, 1), "{j:?}");

        let last = groups[&G].raft_ref().last_index();
        let sync = SyncGroupRequest {
            group_id: "g".into(),
            generation_id: 1,
            member_id: j.member_id.clone(),
            assignments: vec![SyncGroupRequestAssignment { member_id: j.member_id.clone(), ..Default::default() }],
            ..Default::default()
        };
        assert!(outbox.kafka_reserve(2));
        let req = ClassicRequest { header: header(14, 3, 2), key: "g".into(), call: ClassicCall::Sync(sync) };
        clients.classic(outbox.clone(), req, &behind(3_010), &mut groups);
        for ms in [3_020, 3_030] {
            groups.get_mut(&G).unwrap().process().await.unwrap();
            clients.classic_round(&behind(ms), &mut groups);
        }
        assert!(frames(&outbox).is_empty(), "the sync waits for its record");
        assert_eq!(groups[&G].raft_ref().last_index(), last, "and no record is written");

        // The view catches up: 0.5 is in force.
        let version = crate::version::KAFKA_SINCE;
        let replica = groups.get_mut(&G).unwrap();
        replica
            .propose_internal(crate::metadata::record(&crate::metadata::Change::SetClusterVersion { version }))
            .unwrap();
        for _ in 0..3 {
            replica.process().await.unwrap();
        }
        for _ in 0..6 {
            clients.classic_round(&view(start + Duration::from_millis(3_040)), &mut groups);
            groups.get_mut(&G).unwrap().process().await.unwrap();
        }
        let [s] = &frames(&outbox)[..] else { panic!("the sync answered") };
        let s = SyncGroupResponse::decode(&mut s.clone(), 3).unwrap();
        assert_eq!(s.error_code, 0, "{s:?}");
        let state = groups[&G].coordinator().groups().classic.get("g").cloned().expect("the group is recorded");
        assert_eq!(state.generation, 1, "{state:?}");
    });
}

/// A generation's record that applies after the id came to hold share states changes nothing: its members are told that
/// the group is of another kind, and nothing of the group stays here.
#[test]
fn a_record_overtaken_by_altered_share_offsets_ends_the_classic_group() {
    use crate::share::record::{ShareRecord, share_batch};
    Sim::new(9).run(|rt| async move {
        let mut groups = coordinator(&rt).await;
        let mut clients = Clients::default();
        let outbox = Arc::new(Outbox::kafka(Arc::new(KafkaListener {
            tenant: crate::DEFAULT_TENANT.into(),
            port: Some(9092),
            server_names: Vec::new(),
            advertise: DEFAULT_ADVERTISE.into(),
            auto_create_topics: true,
        })));
        let start = rt.now();
        let at = |ms| view(start + Duration::from_millis(ms));
        let call =
            |clients: &mut Clients, groups: &mut Groups<SimRuntime, Nothing>, ms: u64, h: RequestHeader, call| {
                assert!(outbox.kafka_reserve(h.correlation_id as u32));
                clients.classic(outbox.clone(), ClassicRequest { header: h, key: "g".into(), call }, &at(ms), groups);
            };
        let join = JoinGroupRequest {
            group_id: "g".into(),
            session_timeout_ms: 10_000,
            rebalance_timeout_ms: 10_000,
            protocol_type: "consumer".into(),
            protocols: vec![JoinGroupRequestProtocol { name: "range".into(), ..Default::default() }],
            ..Default::default()
        };
        call(&mut clients, &mut groups, 0, header(11, 3, 1), ClassicCall::Join(join.clone()));
        clients.classic_round(&at(3_001), &mut groups);
        let [j] = &frames(&outbox)[..] else { panic!("one join answer") };
        let member_id = JoinGroupResponse::decode(&mut j.clone(), 3).unwrap().member_id;
        let alter = share_batch(&ShareRecord::Alter { group: "g".into(), starts: vec![(7, 0, 5)] }).unwrap();
        groups.get_mut(&G).unwrap().propose_internal(alter).unwrap();
        let sync = SyncGroupRequest {
            group_id: "g".into(),
            generation_id: 1,
            member_id: member_id.clone(),
            assignments: vec![SyncGroupRequestAssignment { member_id, ..Default::default() }],
            ..Default::default()
        };
        call(&mut clients, &mut groups, 3_010, header(14, 3, 2), ClassicCall::Sync(sync));
        for _ in 0..4 {
            groups.get_mut(&G).unwrap().process().await.unwrap();
            clients.classic_round(&at(3_020), &mut groups);
        }
        let [s] = &frames(&outbox)[..] else { panic!("the sync is answered once") };
        assert_eq!(SyncGroupResponse::decode(&mut s.clone(), 3).unwrap().error_code, 23);
        let state = groups[&G].coordinator();
        assert!(state.groups().classic.is_empty() && state.groups().groups["g"].is_empty_share());
        assert!(state.shares().get("g", 7, 0).is_some());
        assert!(!clients.classic.has_members("g") && !clients.busy.contains(&Busy::Group("g".into())));
        // And from now on at once.
        call(&mut clients, &mut groups, 3_030, header(11, 3, 3), ClassicCall::Join(join));
        let [j] = &frames(&outbox)[..] else { panic!("refused at once") };
        assert_eq!(JoinGroupResponse::decode(&mut j.clone(), 3).unwrap().error_code, 23);
    });
}
