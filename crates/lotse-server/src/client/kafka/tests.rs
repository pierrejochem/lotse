use std::sync::Arc;

use bytes::Bytes;

use super::*;
use crate::kafka::{DEFAULT_ADVERTISE, KafkaListener};

fn listener() -> Arc<KafkaListener> {
    Arc::new(KafkaListener {
        tenant: "payments".into(),
        port: Some(9092),
        server_names: Vec::new(),
        advertise: DEFAULT_ADVERTISE.into(),
        auto_create_topics: true,
    })
}

#[test]
fn topic_ids_are_stable_and_never_zero_or_one() {
    let zero = [0u8; 16];
    let mut one = [0u8; 16];
    one[15] = 1;
    let mut seen = std::collections::BTreeSet::new();
    for id in [0, 1, 2, 3, 1 << 32, crate::metadata::DYNAMIC_BASE, crate::metadata::DYNAMIC_BASE + 1, u64::MAX] {
        let t = topic_id(id);
        assert_eq!(t, topic_id(id), "the same id gives the same topic id");
        assert_ne!(t, zero, "never Kafka's zero id");
        assert_ne!(t, one, "never Kafka's metadata topic id");
        assert_eq!(t[6] >> 4, 8, "UUID version 8");
        assert_eq!(t[8] >> 6, 0b10, "the RFC 4122 variant");
        assert!(seen.insert(t), "distinct for distinct ids");
    }
    // Pinned: a topic id is part of what clients keep, so it never changes between releases.
    assert_eq!(topic_id(1), topic_id_reference(1));
}

/// The rule of `topic_id`, written out again.
fn topic_id_reference(resource_id: u64) -> [u8; 16] {
    use sha2::{Digest, Sha256};
    let digest = Sha256::new().chain_update(b"lotse kafka topic id").chain_update(resource_id.to_le_bytes()).finalize();
    let mut id = [0u8; 16];
    id.copy_from_slice(&digest[..16]);
    id[6] = (id[6] & 0x0f) | 0x80;
    id[8] = (id[8] & 0x3f) | 0x80;
    id
}

#[test]
fn cluster_ids_differ_per_tenant_and_incarnation() {
    let a = cluster_id("payments", 0);
    assert_eq!(a, cluster_id("payments", 0), "stable");
    assert_eq!(a.len(), 22, "22 characters, as Kafka's");
    assert!(a.chars().all(|c| c.is_ascii_alphanumeric() || c == '-' || c == '_'), "URL-safe base64: {a}");
    assert_ne!(a, cluster_id("billing", 0), "per tenant");
    assert_ne!(a, cluster_id("payments", 7), "per incarnation: a tenant created again is another cluster");
    // A tenant's name and its incarnation do not run into each other.
    assert_ne!(cluster_id("a", 0x62), cluster_id("ab", 0));
}

#[test]
fn kafka_names_follow_kafka_s_rule() {
    for good in ["a.b-c_d", "orders", "A9", &"x".repeat(249)] {
        assert!(kafka_name_ok(good), "{good}");
    }
    for bad in ["", ".", "..", "a/b", "a b", "ä", &"x".repeat(250)] {
        assert!(!kafka_name_ok(bad), "{bad}");
    }
}

#[test]
fn kafka_answers_go_out_in_the_order_of_their_requests() {
    let outbox = Outbox::kafka(listener());
    assert!(outbox.kafka_reserve(7));
    assert!(outbox.kafka_reserve(8));
    assert!(!outbox.kafka_reserve(8), "a correlation id already waiting for its answer");
    outbox.kafka_fulfil(8, Reply::Frame(Bytes::from_static(b"eight")));
    assert!(outbox.queue.lock().unwrap().is_empty(), "8 waits for 7, as a Kafka client reads answers in order");
    // A request that gets no answer (a produce with acks=0) lets the next one go.
    assert!(outbox.kafka_reserve(9));
    outbox.kafka_fulfil(7, Reply::Silent);
    let out: Vec<Bytes> = outbox.queue.lock().unwrap().drain(..).collect();
    assert_eq!(out, vec![Bytes::from_static(b"eight")]);
    outbox.kafka_fulfil(9, Reply::Frame(Bytes::from_static(b"nine")));
    let out: Vec<Bytes> = outbox.queue.lock().unwrap().drain(..).collect();
    assert_eq!(out, vec![Bytes::from_static(b"nine")]);
    assert!(outbox.kafka_reserve(8), "an answered id may come again");
}

#[test]
fn a_close_goes_out_after_the_answers_before_it() {
    let outbox = Outbox::kafka(listener());
    for id in [1, 2, 3] {
        assert!(outbox.kafka_reserve(id));
    }
    // A refused produce with acks=0: Kafka closes the connection instead of answering.
    outbox.kafka_fulfil(2, Reply::Close);
    assert!(outbox.queue.lock().unwrap().is_empty());
    assert!(!outbox.ending.is_set(), "1 is still owed its answer");
    outbox.kafka_fulfil(1, Reply::Frame(Bytes::from_static(b"one")));
    let out: Vec<Bytes> = outbox.queue.lock().unwrap().drain(..).collect();
    assert_eq!(out, vec![Bytes::from_static(b"one")], "the answer before the close goes out");
    assert!(outbox.ending.is_set(), "then the connection ends");
    outbox.kafka_fulfil(3, Reply::Frame(Bytes::from_static(b"three")));
    assert!(outbox.queue.lock().unwrap().is_empty(), "nothing after the close");
    assert!(!outbox.kafka_reserve(4), "and nothing more is taken");
}

#[test]
fn a_native_answer_becomes_kafka_s_through_what_was_expected() {
    let outbox = Outbox::kafka(listener());
    let header = lotse_kafka::frame::RequestHeader { api_key: 60, api_version: 0, correlation_id: -5, client_id: None };
    let id = header.correlation_id as u32;
    assert!(outbox.kafka_reserve(id));
    let ctx = KafkaCtx::DescribeCluster(DescribeClusterCtx {
        header,
        listener: listener(),
        controller: Some(1),
        cluster_id: cluster_id("payments", 0),
    });
    outbox.expect(id, ctx);
    let native = lotse_proto::MetadataResponse { brokers: Vec::new(), resources: Vec::new() };
    outbox.push_applied(id, &Response::Metadata(native), &[]);
    let out: Vec<Bytes> = outbox.queue.lock().unwrap().drain(..).collect();
    assert_eq!(out.len(), 1);
    assert_eq!(&out[0][..4], &(-5i32).to_be_bytes(), "the Kafka correlation id, as the client sent it");
    // An answer nobody expected leaves nothing hanging and sends nothing.
    assert!(outbox.kafka_reserve(3));
    outbox.push_applied(3, &Response::Metadata(lotse_proto::MetadataResponse::default()), &[]);
    assert!(outbox.queue.lock().unwrap().is_empty());
    assert!(outbox.kafka_reserve(4));
    outbox.kafka_fulfil(4, Reply::Frame(Bytes::from_static(b"four")));
    assert_eq!(outbox.queue.lock().unwrap().len(), 1, "3 no longer holds 4 back");
}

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

/// A client retrying `Metadata` while the topic it made the node create is not applied yet: the create is
/// proposed once. Both requests are handled in one round, before anything applies, a history a simulation
/// meets only by chance.
#[test]
fn a_topic_being_created_is_not_proposed_again() {
    use lotse_kafka::messages::metadata_request::MetadataRequestTopic;
    use lotse_kafka::wire::Decode;
    use lotse_rt::Clock;

    lotse_sim::Sim::new(3).run(|rt| async move {
        const G: GroupId = 1;
        let cfg = lotse_raft::Config::new(1, vec![1]);
        let r = Replica::open(rt.clone(), "m", cfg, Nothing, lotse_log::LogConfig::default()).await.unwrap();
        let mut groups: BTreeMap<GroupId, Replica<lotse_sim::SimRuntime, Nothing>> = BTreeMap::from([(G, r)]);
        for _ in 0..40 {
            let replica = groups.get_mut(&G).unwrap();
            replica.raft().tick();
            replica.process().await.unwrap();
        }
        let access =
            crate::access::Access::build(&crate::AuthConfig::none(), &[], &crate::metadata::MetadataState::default());
        let (addrs, voters, zones) = (BTreeMap::new(), BTreeMap::new(), BTreeMap::new());
        let (lagging, current) = (BTreeSet::new(), BTreeMap::new());
        let deleted = crate::metadata::Deleted::NONE;
        let view = ClusterView {
            streams: &[],
            queues: &[],
            exchanges: &[],
            deleted: &deleted,
            group_session: std::time::Duration::from_secs(1),
            group_heartbeat: std::time::Duration::from_millis(100),
            admin: super::super::AdminView {
                metadata: Some(G),
                nodes: &[1],
                configured_groups: 1,
                voters: &voters,
                ..super::super::AdminView::default()
            },
            client_addrs: &addrs,
            zones: &zones,
            coordinator: None,
            node: super::super::NodeView::default(),
            now: rt.now(),
            unix_ms: 0,
            access: &access,
            lagging: &lagging,
            current_voters: &current,
            metadata_behind: false,
        };
        let listener = Arc::new(KafkaListener { tenant: crate::DEFAULT_TENANT.into(), ..(*listener()).clone() });
        let outbox = Arc::new(Outbox::kafka(listener.clone()));
        let mut clients = Clients::default();
        for correlation_id in [4, 5] {
            let header = RequestHeader { api_key: 3, api_version: 12, correlation_id, client_id: None };
            let request = KafkaRequest::Metadata(MetadataRequest {
                topics: Some(vec![MetadataRequestTopic { name: Some("fresh".into()), ..Default::default() }]),
                allow_auto_topic_creation: true,
                ..Default::default()
            });
            assert!(outbox.kafka_reserve(correlation_id as u32));
            let call = KafkaCall { header, request, listener: listener.clone() };
            let req = ClientRequest::kafka(outbox.clone(), call, Principal::Anonymous, 0);
            clients.handle(req, &view, &mut groups).await.unwrap();
        }
        assert_eq!(clients.admin_writes.len(), 1, "one CreateStream proposed, not one per request");
        let frames: Vec<Bytes> = outbox.queue.lock().unwrap().drain(..).collect();
        assert_eq!(frames.len(), 2);
        for mut frame in frames {
            let _ = frame.split_to(5);
            let m = MetadataResponse::decode(&mut frame, 12).unwrap();
            assert_eq!(m.topics[0].error_code, code::LEADER_NOT_AVAILABLE, "both are told to ask again");
        }
    });
}

/// Every native error code, in order, as far as the protocol names them.
fn native_codes() -> Vec<ErrorCode> {
    (0..=u16::MAX).map(ErrorCode).take_while(|c| c.name() != "UNKNOWN").collect()
}

#[test]
fn every_native_error_has_a_kafka_code() {
    let codes = native_codes();
    assert!(codes.len() > 30, "the native codes are found: {codes:?}");
    for c in codes {
        let kafka = kafka_error(c, code::TOPIC_AUTHORIZATION_FAILED);
        if NO_KAFKA_EQUIVALENT.contains(&c) {
            assert_eq!(kafka, code::UNKNOWN_SERVER_ERROR, "{c} is listed as having no Kafka equivalent");
        } else {
            assert_ne!(kafka, code::UNKNOWN_SERVER_ERROR, "{c} has no Kafka code and is not listed as having none");
        }
    }
    // Kafka's own numbers, from its protocol's error table.
    let expected = [
        (ErrorCode::NONE, 0),
        (ErrorCode::NOT_LEADER, 6),
        (ErrorCode::FENCED_STATE_EPOCH, 124),
        (ErrorCode::UNKNOWN_RESOURCE, 3),
        (ErrorCode::OUT_OF_ORDER_SEQUENCE, 45),
        (ErrorCode::QUOTA_EXCEEDED, 44),
        (ErrorCode::STORAGE_FULL, 56),
        (ErrorCode::REQUEST_TIMED_OUT, 7),
        (ErrorCode::UNAUTHORIZED, 29),
        (ErrorCode::PRODUCER_LIMIT, 89),
        (ErrorCode::CORRUPT_BATCH, 2),
        (ErrorCode::INVALID_TXN_STATE, 48),
        (ErrorCode::PRODUCER_FENCED, 47),
        (ErrorCode::NOT_ENOUGH_REPLICAS, 19),
        (ErrorCode::NOT_ENOUGH_REPLICAS_AFTER_APPEND, 20),
    ];
    for (native, kafka) in expected {
        assert_eq!(kafka_error(native, code::TOPIC_AUTHORIZATION_FAILED), kafka, "{native}");
    }
    // A refusal of access names what the request is about.
    assert_eq!(kafka_error(ErrorCode::UNAUTHORIZED, code::CLUSTER_AUTHORIZATION_FAILED), 31);
}

/// The `InitProducerId` answer the node gives when the coordinator answered `result`.
fn producer_id_answer(result: Result<(u64, u16), ErrorCode>) -> lotse_kafka::messages::InitProducerIdResponse {
    use lotse_kafka::wire::Decode;
    let outbox = Arc::new(Outbox::kafka(listener()));
    let header = lotse_kafka::frame::RequestHeader { api_key: 22, api_version: 1, correlation_id: 9, client_id: None };
    assert!(outbox.kafka_reserve(9));
    let mut clients = Clients::default();
    clients.ask_producer_id(outbox.clone(), header);
    let job = clients.take_producer_id_jobs().pop().expect("a job for the node");
    clients.producer_id_got(job.key, result);
    let mut frame = outbox.queue.lock().unwrap().pop_front().expect("an answer");
    assert_eq!(&frame[..4], &9i32.to_be_bytes());
    let _ = frame.split_to(4);
    lotse_kafka::messages::InitProducerIdResponse::decode(&mut frame, 1).unwrap()
}

#[test]
fn a_producer_id_or_kafka_s_code_for_why_not() {
    let got = producer_id_answer(Ok((42, 0)));
    assert_eq!((got.error_code, got.producer_id, got.producer_epoch), (0, 42, 0));
    // A coordinator that could not be reached or is moving: retriable for the client.
    for e in [ErrorCode::COORDINATOR_NOT_AVAILABLE, ErrorCode::NOT_LEADER, ErrorCode::REQUEST_TIMED_OUT] {
        let got = producer_id_answer(Err(e));
        assert_eq!(
            (got.error_code, got.producer_id, got.producer_epoch),
            (code::COORDINATOR_NOT_AVAILABLE, -1, -1),
            "{e}"
        );
    }
    // A refusal that stays one keeps its own code.
    assert_eq!(producer_id_answer(Err(ErrorCode::INVALID_REQUEST)).error_code, code::INVALID_REQUEST);
}

/// A topic write refused before anything was written is retried by Kafka's clients; one whose answer was lost may
/// have been carried out and is not.
#[test]
fn topic_writes_map_refusals_and_lost_answers() {
    use super::topics::write_error;
    use crate::client::forward::{lost, unavailable};
    // A forward that was not sent, or a leader that took nothing.
    let not_sent = unavailable("no metadata leader");
    let Response::Refused { code: native, .. } = not_sent else { panic!("a refusal") };
    assert_eq!(write_error(native), code::LEADER_NOT_AVAILABLE);
    assert_eq!(write_error(ErrorCode::COORDINATOR_NOT_AVAILABLE), code::LEADER_NOT_AVAILABLE, "nothing applied yet");
    // A forward whose answer did not come back.
    let Response::Refused { code: native, .. } = lost("timed out") else { panic!("a refusal") };
    assert_eq!(write_error(native), code::REQUEST_TIMED_OUT);
    // The rest as every translation answers them.
    assert_eq!(write_error(ErrorCode::UNAUTHORIZED), code::TOPIC_AUTHORIZATION_FAILED);
    assert_eq!(write_error(ErrorCode::RESOURCE_EXISTS), code::TOPIC_ALREADY_EXISTS);
    assert_eq!(write_error(ErrorCode::UNKNOWN_RESOURCE), code::UNKNOWN_TOPIC_OR_PARTITION);
}

/// A `validate_only` write is judged from this node's state alone: a name it lacks while that state may be behind
/// (ADR 0145) is answered `LEADER_NOT_AVAILABLE`, which a client retries, never unknown.
#[test]
fn validate_only_on_a_node_behind_asks_again() {
    use lotse_kafka::messages::incremental_alter_configs_request::{AlterConfigsResource, AlterableConfig};
    use lotse_kafka::messages::{IncrementalAlterConfigsRequest, IncrementalAlterConfigsResponse};
    use lotse_kafka::wire::Decode;
    use lotse_rt::Clock;

    for behind in [true, false] {
        lotse_sim::Sim::new(4).run(|rt| async move {
            const G: GroupId = 1;
            let cfg = lotse_raft::Config::new(1, vec![1]);
            let r = Replica::open(rt.clone(), "m", cfg, Nothing, lotse_log::LogConfig::default()).await.unwrap();
            let mut groups: BTreeMap<GroupId, Replica<lotse_sim::SimRuntime, Nothing>> = BTreeMap::from([(G, r)]);
            for _ in 0..40 {
                let replica = groups.get_mut(&G).unwrap();
                replica.raft().tick();
                replica.process().await.unwrap();
            }
            let access = crate::access::Access::build(
                &crate::AuthConfig::none(),
                &[],
                &crate::metadata::MetadataState::default(),
            );
            let (addrs, voters, zones) = (BTreeMap::new(), BTreeMap::new(), BTreeMap::new());
            let (lagging, current) = (BTreeSet::new(), BTreeMap::new());
            let deleted = crate::metadata::Deleted::NONE;
            let view = ClusterView {
                streams: &[],
                queues: &[],
                exchanges: &[],
                deleted: &deleted,
                group_session: std::time::Duration::from_secs(1),
                group_heartbeat: std::time::Duration::from_millis(100),
                admin: super::super::AdminView {
                    metadata: Some(G),
                    nodes: &[1],
                    configured_groups: 1,
                    voters: &voters,
                    ..super::super::AdminView::default()
                },
                client_addrs: &addrs,
                zones: &zones,
                coordinator: None,
                node: super::super::NodeView::default(),
                now: rt.now(),
                unix_ms: 0,
                access: &access,
                lagging: &lagging,
                current_voters: &current,
                metadata_behind: behind,
            };
            let listener = Arc::new(KafkaListener { tenant: crate::DEFAULT_TENANT.into(), ..(*listener()).clone() });
            let outbox = Arc::new(Outbox::kafka(listener.clone()));
            let mut clients = Clients::default();
            let header = RequestHeader { api_key: 44, api_version: 1, correlation_id: 4, client_id: None };
            // A native setting: nothing here needs cluster version 0.5.
            let configs = vec![AlterableConfig {
                name: "retention.ms".into(),
                config_operation: 0,
                value: Some("60000".into()),
                ..Default::default()
            }];
            let resources = vec![AlterConfigsResource {
                resource_type: 2,
                resource_name: "fresh".into(),
                configs,
                ..Default::default()
            }];
            let request = KafkaRequest::IncrementalAlterConfigs(IncrementalAlterConfigsRequest {
                resources,
                validate_only: true,
                ..Default::default()
            });
            assert!(outbox.kafka_reserve(4));
            let call = KafkaCall { header, request, listener: listener.clone() };
            let req = ClientRequest::kafka(outbox.clone(), call, Principal::Anonymous, 0);
            clients.handle(req, &view, &mut groups).await.unwrap();
            assert!(clients.take_admin_forward_jobs().is_empty() && clients.admin_writes.is_empty(), "nothing sent");
            let mut frame = outbox.queue.lock().unwrap().pop_front().expect("an answer");
            let _ = frame.split_to(5);
            let r = IncrementalAlterConfigsResponse::decode(&mut frame, 1).unwrap();
            let expected = if behind { code::LEADER_NOT_AVAILABLE } else { code::UNKNOWN_TOPIC_OR_PARTITION };
            assert_eq!(r.responses[0].error_code, expected, "behind: {behind}");
        });
    }
}

/// A node that does not host the coordinator group names its leader as the leaders reported it, at the address
/// the listener advertises for that node, and says `COORDINATOR_NOT_AVAILABLE` once there is none to name.
#[test]
fn a_node_not_hosting_the_coordinator_group_names_the_reported_leader() {
    use std::time::Duration;

    use lotse_rt::Instant;

    let access =
        crate::access::Access::build(&crate::AuthConfig::none(), &[], &crate::metadata::MetadataState::default());
    let (voters, zones) = (BTreeMap::new(), BTreeMap::new());
    let (lagging, current) = (BTreeSet::new(), BTreeMap::new());
    let deleted = crate::metadata::Deleted::NONE;
    let addrs: BTreeMap<NodeId, String> =
        [(1, "n1:9000".to_string()), (3, "n3:9000".to_string()), (4, "no-port".to_string())].into();
    let view = |coordinator: Option<GroupId>, now: Instant| ClusterView {
        streams: &[],
        queues: &[],
        exchanges: &[],
        deleted: &deleted,
        group_session: Duration::from_secs(1),
        group_heartbeat: Duration::from_millis(100),
        admin: super::super::AdminView { voters: &voters, ..super::super::AdminView::default() },
        client_addrs: &addrs,
        zones: &zones,
        coordinator,
        node: super::super::NodeView::default(),
        now,
        unix_ms: 0,
        access: &access,
        lagging: &lagging,
        current_voters: &current,
        metadata_behind: false,
    };
    let at = |ms: u64| Instant::ZERO + Duration::from_millis(ms);
    let groups: BTreeMap<GroupId, Replica<lotse_sim::SimRuntime, Nothing>> = BTreeMap::new();
    let listener = KafkaListener { advertise: "kafka-{node}.{host}:{port}".into(), ..(*listener()).clone() };
    let mut leaders = Leaders::default();

    assert_eq!(
        groups::kafka_coordinator(&view(Some(2), at(0)), &groups, &leaders, &listener),
        Err(15),
        "nobody reported"
    );
    leaders.report(3, &[(2, 7)], at(0));
    assert_eq!(
        groups::kafka_coordinator(&view(Some(2), at(100)), &groups, &leaders, &listener),
        Ok((3, "kafka-3.n3".to_string(), 9092)),
        "the reported leader, at the advertised address"
    );
    assert_eq!(
        groups::kafka_coordinator(&view(None, at(100)), &groups, &leaders, &listener),
        Err(15),
        "no coordinator group"
    );
    assert_eq!(
        groups::kafka_coordinator(&view(Some(2), at(7_000)), &groups, &leaders, &listener),
        Err(15),
        "a report not renewed for three intervals names nobody"
    );
    // A leader whose client address is unknown or has no port cannot be named.
    leaders.report(4, &[(2, 8)], at(7_000));
    assert_eq!(groups::kafka_coordinator(&view(Some(2), at(7_100)), &groups, &leaders, &listener), Err(15));
    leaders.report(5, &[(2, 9)], at(7_000));
    assert_eq!(groups::kafka_coordinator(&view(Some(2), at(7_100)), &groups, &leaders, &listener), Err(15));
}

#[test]
fn group_and_transactional_ids_follow_kafka_s_limits() {
    assert!(groups::id_ok("orders"));
    assert!(groups::id_ok(&"x".repeat(32_767)));
    assert!(!groups::id_ok(""));
    assert!(!groups::id_ok(&"x".repeat(32_768)));
    assert!(!groups::id_ok("a\0b"));
}

/// A node that hosts the coordinator group names the leader its replica knows, not the one the reports name; and a
/// replica leader whose client address is unknown is no coordinator to name, whatever the reports say.
#[test]
fn a_node_hosting_the_coordinator_group_names_its_replica_s_leader() {
    use std::time::Duration;

    use lotse_rt::Clock;

    lotse_sim::Sim::new(3).run(|rt| async move {
        const G: GroupId = 2;
        // A one-voter group: its replica leads and knows it.
        let cfg = lotse_raft::Config::new(1, vec![1]);
        let r = Replica::open(rt.clone(), "c", cfg, Nothing, lotse_log::LogConfig::default()).await.unwrap();
        let mut groups: BTreeMap<GroupId, Replica<lotse_sim::SimRuntime, Nothing>> = BTreeMap::from([(G, r)]);
        for _ in 0..40 {
            let replica = groups.get_mut(&G).unwrap();
            replica.raft().tick();
            replica.process().await.unwrap();
        }
        assert_eq!(groups[&G].raft_ref().leader(), Some(1), "the replica leads its group");

        let access =
            crate::access::Access::build(&crate::AuthConfig::none(), &[], &crate::metadata::MetadataState::default());
        let (voters, zones) = (BTreeMap::new(), BTreeMap::new());
        let (lagging, current) = (BTreeSet::new(), BTreeMap::new());
        let deleted = crate::metadata::Deleted::NONE;
        let known: BTreeMap<NodeId, String> = [(1, "n1:9000".to_string()), (3, "n3:9000".to_string())].into();
        let unknown: BTreeMap<NodeId, String> = [(3, "n3:9000".to_string())].into();
        let now = rt.now();
        macro_rules! view {
            ($addrs:expr) => {
                ClusterView {
                    streams: &[],
                    queues: &[],
                    exchanges: &[],
                    deleted: &deleted,
                    group_session: Duration::from_secs(1),
                    group_heartbeat: Duration::from_millis(100),
                    admin: super::super::AdminView { voters: &voters, ..super::super::AdminView::default() },
                    client_addrs: $addrs,
                    zones: &zones,
                    coordinator: Some(G),
                    node: super::super::NodeView::default(),
                    now,
                    unix_ms: 0,
                    access: &access,
                    lagging: &lagging,
                    current_voters: &current,
                    metadata_behind: false,
                }
            };
        }
        let listener = listener();
        // The reports name node 3 in a later term, as a node that is behind its replica might hold.
        let mut leaders = Leaders::default();
        leaders.report(3, &[(G, 99)], now);
        assert_eq!(
            groups::kafka_coordinator(&view!(&known), &groups, &leaders, &listener),
            Ok((1, "n1".to_string(), 9092)),
            "the replica's leader, not the reported one"
        );
        assert_eq!(
            groups::kafka_coordinator(&view!(&unknown), &groups, &leaders, &listener),
            Err(15),
            "a replica leader with no client address is not named, and the reports do not stand in for it"
        );
    });
}

/// Kafka's transaction version 2 is spoken from `EndTxn` 5 and `TxnOffsetCommit` 5, never by `AddPartitionsToTxn`
/// up to 3, `AddOffsetsToTxn` or `InitProducerId` (a `Produce` names its version through `Dialect::Translated`).
#[test]
fn transaction_version_2_by_request_and_version() {
    use crate::client::coord::KafkaTxn;
    let tv2 = |api_key, version| KafkaTxn { api_key, version }.tv2();
    assert!(!tv2(26, 4) && tv2(26, 5));
    assert!(!tv2(28, 4) && tv2(28, 5));
    for version in 0..=5 {
        assert!(!tv2(22, version) && !tv2(25, version), "{version}");
    }
    for version in 0..=3 {
        assert!(!tv2(24, version), "{version}");
    }
}

/// A fenced producer is told `PRODUCER_FENCED` from the versions that have it and `INVALID_PRODUCER_EPOCH` before,
/// and always for `TxnOffsetCommit`; the coordinator's own states take Kafka's coordinator codes.
#[test]
fn transaction_codes_follow_kafka_s_versions() {
    use crate::client::coord::TxnRefusal;
    use txn::{refusal_code, txn_code};
    let fenced = ErrorCode::PRODUCER_FENCED;
    assert_eq!(txn_code(fenced, 22, 3), code::INVALID_PRODUCER_EPOCH);
    assert_eq!(txn_code(fenced, 22, 4), code::PRODUCER_FENCED);
    for api_key in [24, 25, 26] {
        assert_eq!(txn_code(fenced, api_key, 1), code::INVALID_PRODUCER_EPOCH, "{api_key}");
        assert_eq!(txn_code(fenced, api_key, 2), code::PRODUCER_FENCED, "{api_key}");
    }
    for version in 0..=5 {
        assert_eq!(txn_code(fenced, 28, version), code::INVALID_PRODUCER_EPOCH, "{version}");
    }
    assert_eq!(txn_code(ErrorCode::NOT_LEADER, 22, 4), code::NOT_COORDINATOR);
    assert_eq!(txn_code(ErrorCode::COORDINATOR_NOT_AVAILABLE, 22, 4), code::COORDINATOR_LOAD_IN_PROGRESS);
    assert_eq!(txn_code(ErrorCode::REQUEST_TIMED_OUT, 22, 4), code::COORDINATOR_NOT_AVAILABLE);
    assert_eq!(txn_code(ErrorCode::CONCURRENT_TRANSACTIONS, 22, 4), code::CONCURRENT_TRANSACTIONS);
    assert_eq!(txn_code(ErrorCode::INVALID_TXN_STATE, 26, 4), code::INVALID_TXN_STATE);
    assert_eq!(txn_code(ErrorCode::UNAUTHORIZED, 22, 4), code::TRANSACTIONAL_ID_AUTHORIZATION_FAILED);
    assert_eq!(txn_code(ErrorCode::NONE, 22, 4), code::NONE);
    for r in [TxnRefusal::UnknownId, TxnRefusal::OtherProducer] {
        assert_eq!(refusal_code(r, 24, 4), code::INVALID_PRODUCER_ID_MAPPING, "{r:?}");
    }
    assert_eq!(refusal_code(TxnRefusal::Fenced, 24, 1), code::INVALID_PRODUCER_EPOCH);
    assert_eq!(refusal_code(TxnRefusal::Fenced, 24, 2), code::PRODUCER_FENCED);
    assert_eq!(refusal_code(TxnRefusal::Fenced, 28, 5), code::INVALID_PRODUCER_EPOCH);
    assert_eq!(refusal_code(TxnRefusal::Concurrent, 26, 3), code::CONCURRENT_TRANSACTIONS);
}

/// A coordinator record too long for its group is `UNKNOWN_SERVER_ERROR` to a Kafka client, as Kafka's
/// `TransactionStateManager` answers a transaction log append refused with `MESSAGE_TOO_LARGE`.
#[test]
fn a_coordinator_record_too_large_is_unknown_server_error_to_kafka() {
    for api_key in [22, 24, 26] {
        assert_eq!(txn::txn_code(ErrorCode::MESSAGE_TOO_LARGE, api_key, 3), code::UNKNOWN_SERVER_ERROR, "{api_key}");
    }
}

/// `DescribeProducers` is answered only by a leader that has applied an entry of its term: before that its applied
/// state may lack producers an earlier leader acknowledged, so it answers `NOT_LEADER_OR_FOLLOWER` and the client asks
/// again.
#[test]
fn describe_producers_waits_for_an_entry_of_the_leaders_term() {
    lotse_sim::Sim::new(5).run(|rt| async move {
        let cfg = lotse_raft::Config::new(1, vec![1]);
        let mut r = Replica::open(rt.clone(), "p", cfg, Nothing, lotse_log::LogConfig::default()).await.unwrap();
        assert_eq!(describe::producers_of(Some(&r)), Err(code::NOT_LEADER_OR_FOLLOWER), "a follower");
        for _ in 0..40 {
            if r.raft_ref().role() == lotse_raft::Role::Leader {
                break;
            }
            r.raft().tick();
        }
        assert_eq!(r.raft_ref().role(), lotse_raft::Role::Leader, "it leads before it processed anything");
        assert_eq!(describe::producers_of(Some(&r)), Err(code::NOT_LEADER_OR_FOLLOWER), "nothing of its term applied");
        for _ in 0..10 {
            r.process().await.unwrap();
            r.raft().tick();
        }
        assert_eq!(describe::producers_of(Some(&r)), Ok(Vec::new()), "a leader with its term applied answers");
        assert_eq!(describe::producers_of::<lotse_sim::SimRuntime, Nothing>(None), Err(code::NOT_LEADER_OR_FOLLOWER));
    });
}

/// Kafka's error numbers as Kafka's `Errors` defines them: each name once and each number once, so no code stands for
/// two errors. `UNACCEPTABLE_CREDENTIAL` is 93 and `UNSUPPORTED_ENDPOINT_TYPE` 115 (`Errors.java`; librdkafka and
/// kafka-python agree).
#[test]
fn kafka_error_numbers_are_kafka_s_and_distinct() {
    let all: &[(&str, i16)] = &[
        ("UNKNOWN_SERVER_ERROR", code::UNKNOWN_SERVER_ERROR),
        ("NON_EMPTY_GROUP", code::NON_EMPTY_GROUP),
        ("GROUP_ID_NOT_FOUND", code::GROUP_ID_NOT_FOUND),
        ("GROUP_SUBSCRIBED_TO_TOPIC", code::GROUP_SUBSCRIBED_TO_TOPIC),
        ("NONE", code::NONE),
        ("OFFSET_OUT_OF_RANGE", code::OFFSET_OUT_OF_RANGE),
        ("CORRUPT_MESSAGE", code::CORRUPT_MESSAGE),
        ("UNKNOWN_TOPIC_OR_PARTITION", code::UNKNOWN_TOPIC_OR_PARTITION),
        ("LEADER_NOT_AVAILABLE", code::LEADER_NOT_AVAILABLE),
        ("NOT_LEADER_OR_FOLLOWER", code::NOT_LEADER_OR_FOLLOWER),
        ("REQUEST_TIMED_OUT", code::REQUEST_TIMED_OUT),
        ("MESSAGE_TOO_LARGE", code::MESSAGE_TOO_LARGE),
        ("OFFSET_METADATA_TOO_LARGE", code::OFFSET_METADATA_TOO_LARGE),
        ("COORDINATOR_LOAD_IN_PROGRESS", code::COORDINATOR_LOAD_IN_PROGRESS),
        ("COORDINATOR_NOT_AVAILABLE", code::COORDINATOR_NOT_AVAILABLE),
        ("NOT_COORDINATOR", code::NOT_COORDINATOR),
        ("INVALID_TOPIC_EXCEPTION", code::INVALID_TOPIC_EXCEPTION),
        ("NOT_ENOUGH_REPLICAS", code::NOT_ENOUGH_REPLICAS),
        ("NOT_ENOUGH_REPLICAS_AFTER_APPEND", code::NOT_ENOUGH_REPLICAS_AFTER_APPEND),
        ("INVALID_REQUIRED_ACKS", code::INVALID_REQUIRED_ACKS),
        ("INVALID_GROUP_ID", code::INVALID_GROUP_ID),
        ("INCONSISTENT_GROUP_PROTOCOL", code::INCONSISTENT_GROUP_PROTOCOL),
        ("UNKNOWN_MEMBER_ID", code::UNKNOWN_MEMBER_ID),
        ("INVALID_COMMIT_OFFSET_SIZE", code::INVALID_COMMIT_OFFSET_SIZE),
        ("TOPIC_AUTHORIZATION_FAILED", code::TOPIC_AUTHORIZATION_FAILED),
        ("GROUP_AUTHORIZATION_FAILED", code::GROUP_AUTHORIZATION_FAILED),
        ("CLUSTER_AUTHORIZATION_FAILED", code::CLUSTER_AUTHORIZATION_FAILED),
        ("UNSUPPORTED_SASL_MECHANISM", code::UNSUPPORTED_SASL_MECHANISM),
        ("UNSUPPORTED_VERSION", code::UNSUPPORTED_VERSION),
        ("TOPIC_ALREADY_EXISTS", code::TOPIC_ALREADY_EXISTS),
        ("INVALID_PARTITIONS", code::INVALID_PARTITIONS),
        ("INVALID_REPLICATION_FACTOR", code::INVALID_REPLICATION_FACTOR),
        ("INVALID_REPLICA_ASSIGNMENT", code::INVALID_REPLICA_ASSIGNMENT),
        ("INVALID_CONFIG", code::INVALID_CONFIG),
        ("INVALID_REQUEST", code::INVALID_REQUEST),
        ("POLICY_VIOLATION", code::POLICY_VIOLATION),
        ("OUT_OF_ORDER_SEQUENCE_NUMBER", code::OUT_OF_ORDER_SEQUENCE_NUMBER),
        ("INVALID_PRODUCER_EPOCH", code::INVALID_PRODUCER_EPOCH),
        ("INVALID_TXN_STATE", code::INVALID_TXN_STATE),
        ("INVALID_PRODUCER_ID_MAPPING", code::INVALID_PRODUCER_ID_MAPPING),
        ("INVALID_TRANSACTION_TIMEOUT", code::INVALID_TRANSACTION_TIMEOUT),
        ("CONCURRENT_TRANSACTIONS", code::CONCURRENT_TRANSACTIONS),
        ("TRANSACTION_COORDINATOR_FENCED", code::TRANSACTION_COORDINATOR_FENCED),
        ("TRANSACTIONAL_ID_AUTHORIZATION_FAILED", code::TRANSACTIONAL_ID_AUTHORIZATION_FAILED),
        ("OPERATION_NOT_ATTEMPTED", code::OPERATION_NOT_ATTEMPTED),
        ("KAFKA_STORAGE_ERROR", code::KAFKA_STORAGE_ERROR),
        ("SASL_AUTHENTICATION_FAILED", code::SASL_AUTHENTICATION_FAILED),
        ("UNKNOWN_PRODUCER_ID", code::UNKNOWN_PRODUCER_ID),
        ("REASSIGNMENT_IN_PROGRESS", code::REASSIGNMENT_IN_PROGRESS),
        ("FETCH_SESSION_ID_NOT_FOUND", code::FETCH_SESSION_ID_NOT_FOUND),
        ("INVALID_FETCH_SESSION_EPOCH", code::INVALID_FETCH_SESSION_EPOCH),
        ("FENCED_LEADER_EPOCH", code::FENCED_LEADER_EPOCH),
        ("UNKNOWN_LEADER_EPOCH", code::UNKNOWN_LEADER_EPOCH),
        ("UNSUPPORTED_COMPRESSION_TYPE", code::UNSUPPORTED_COMPRESSION_TYPE),
        ("PREFERRED_LEADER_NOT_AVAILABLE", code::PREFERRED_LEADER_NOT_AVAILABLE),
        ("FENCED_INSTANCE_ID", code::FENCED_INSTANCE_ID),
        ("ELIGIBLE_LEADERS_NOT_AVAILABLE", code::ELIGIBLE_LEADERS_NOT_AVAILABLE),
        ("ELECTION_NOT_NEEDED", code::ELECTION_NOT_NEEDED),
        ("NO_REASSIGNMENT_IN_PROGRESS", code::NO_REASSIGNMENT_IN_PROGRESS),
        ("INVALID_RECORD", code::INVALID_RECORD),
        ("UNSTABLE_OFFSET_COMMIT", code::UNSTABLE_OFFSET_COMMIT),
        ("THROTTLING_QUOTA_EXCEEDED", code::THROTTLING_QUOTA_EXCEEDED),
        ("PRODUCER_FENCED", code::PRODUCER_FENCED),
        ("UNKNOWN_TOPIC_ID", code::UNKNOWN_TOPIC_ID),
        ("FETCH_SESSION_TOPIC_ID_ERROR", code::FETCH_SESSION_TOPIC_ID_ERROR),
        ("FENCED_MEMBER_EPOCH", code::FENCED_MEMBER_EPOCH),
        ("UNSUPPORTED_ASSIGNOR", code::UNSUPPORTED_ASSIGNOR),
        ("RESOURCE_NOT_FOUND", code::RESOURCE_NOT_FOUND),
        ("DUPLICATE_RESOURCE", code::DUPLICATE_RESOURCE),
        ("UNACCEPTABLE_CREDENTIAL", code::UNACCEPTABLE_CREDENTIAL),
        ("UNSUPPORTED_ENDPOINT_TYPE", code::UNSUPPORTED_ENDPOINT_TYPE),
        ("TRANSACTION_ABORTABLE", code::TRANSACTION_ABORTABLE),
    ];
    let numbers: BTreeSet<i16> = all.iter().map(|(_, n)| *n).collect();
    assert_eq!(numbers.len(), all.len(), "a number used for two errors: {all:?}");
    assert_eq!(code::UNACCEPTABLE_CREDENTIAL, 93);
    assert_eq!(code::UNSUPPORTED_ENDPOINT_TYPE, 115);
    assert_eq!(code::TRANSACTION_ABORTABLE, 120);
}
