//! Kafka clients against a node: listeners bound to a tenant, the connection task that answers `ApiVersions`
//! and SASL itself, and the requests it hands to the main loop.
//!
//! Requests here are written byte by byte as a Kafka client writes them, with the codecs of `lotse-kafka`, and
//! every expectation is Kafka's own: version ranges from Kafka 4.4.0's message definitions, error numbers from
//! Kafka's protocol.

use std::collections::BTreeMap;
use std::time::Duration;

use bytes::{BufMut, Bytes, BytesMut};
use lotse_auth::scram::{ScramClient, ScramCredential};
use lotse_client::{Client, ClientConfig, Credentials};
use lotse_kafka::messages::metadata_request::MetadataRequestTopic;
use lotse_kafka::messages::produce_request::{PartitionProduceData, TopicProduceData};
use lotse_kafka::messages::produce_response::PartitionProduceResponse;
use lotse_kafka::messages::{
    ApiVersionsRequest, ApiVersionsResponse, DescribeClusterRequest, DescribeClusterResponse, InitProducerIdRequest,
    InitProducerIdResponse, MetadataRequest, MetadataResponse, ProduceRequest, ProduceResponse,
    SaslAuthenticateRequest, SaslAuthenticateResponse, SaslHandshakeRequest, SaslHandshakeResponse,
};
use lotse_kafka::wire::{Decode, Encode};
use lotse_log::LogConfig;
use lotse_proto::{RoleBindingData, role, subject_kind};
use lotse_raft::NodeId;
use lotse_record::Batch;
use lotse_rt::{Clock, Conn, Link, Net, PeerIdentity};
use lotse_server::{AuthConfig, KafkaConfig, KafkaListener, Node, NodeConfig, StateMachine};
use lotse_sim::{Sim, SimConn, SimRuntime};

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
const MAX_SESSION: Duration = Duration::from_secs(60);
const KAFKA_ADDR: &str = "n1:9092";
const AUDIT: u64 = 3;

/// Kafka's error numbers.
const UNKNOWN_TOPIC_OR_PARTITION: i16 = 3;
const LEADER_NOT_AVAILABLE: i16 = 5;
const TOPIC_AUTHORIZATION_FAILED: i16 = 29;
const UNKNOWN_TOPIC_ID: i16 = 100;
const UNSUPPORTED_ENDPOINT_TYPE: i16 = 119;
const UNSUPPORTED_SASL_MECHANISM: i16 = 33;
const UNSUPPORTED_VERSION: i16 = 35;
const SASL_AUTHENTICATION_FAILED: i16 = 58;

fn auth() -> AuthConfig {
    let mut users = BTreeMap::new();
    users.insert("alice".to_string(), ScramCredential::new("alice-pw", b"salt-of-alice", 4096));
    users.insert("bob".to_string(), ScramCredential::new("bob-pw", b"salt-of-bob", 4096));
    users.insert("carol".to_string(), ScramCredential::new("carol-pw", b"salt-of-carol", 4096));
    AuthConfig {
        required: true,
        mtls: true,
        scram: true,
        max_session: MAX_SESSION,
        users,
        admins: vec!["alice".into()],
        ..AuthConfig::none()
    }
}

fn listener(tenant: &str) -> KafkaListener {
    KafkaListener {
        tenant: tenant.into(),
        port: Some(9092),
        server_names: Vec::new(),
        advertise: "{host}:{port}".into(),
        auto_create_topics: true,
    }
}

fn config_with(listeners: Vec<KafkaListener>) -> NodeConfig {
    let id: NodeId = 1;
    let peers: BTreeMap<NodeId, String> = [(id, "n1:7000".to_string())].into();
    NodeConfig {
        id,
        listen: peers[&id].clone(),
        peers,
        // 1 metadata, 2 coordinator, 3 audit.
        groups: vec![1, 2, AUDIT],
        tick: TICK,
        election_timeout: TICK * 10,
        heartbeat_interval: TICK * 2,
        pre_vote: true,
        log: LogConfig::default(),
        client_listen: Some("n1:9000".into()),
        client_addrs: [(id, "n1:9000".to_string())].into(),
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
        kafka: Some(KafkaConfig { port: None, listeners }),
        audit: lotse_server::AuditConfig { group: Some(AUDIT), ..lotse_server::AuditConfig::default() },
        versions: Default::default(),
        retention: lotse_server::RetentionConfig::keep(),
        join: false,
        auth: auth(),
    }
}

/// One node proving its id, with a Kafka listener for `tenant`, once it leads its groups.
async fn node(rt: &SimRuntime, tenant: &str) -> Node<SimRuntime> {
    node_with(rt, vec![listener(tenant)]).await
}

/// One node with these Kafka listeners, once it leads its groups.
async fn node_with(rt: &SimRuntime, listeners: Vec<KafkaListener>) -> Node<SimRuntime> {
    rt.net().verify_peers(true);
    let host = rt.node("n1").with_identity(Some(PeerIdentity::Node(1)));
    let node = Node::start(host, config_with(listeners), |_| Nothing).await.unwrap();
    rt.sleep(TICK * 50).await;
    node
}

async fn stop(node: Node<SimRuntime>) {
    node.handle().stop();
    node.join().await.unwrap();
}

/// A connection from a client host to the Kafka listener.
async fn connect(rt: &SimRuntime, host: &str) -> SimConn {
    rt.node(host).connect(KAFKA_ADDR, Link::Client).await.expect("the Kafka listener takes the connection")
}

/// A connection from a client host whose certificate names `alice`.
async fn certified(rt: &SimRuntime, host: &str) -> SimConn {
    let client = rt.node(host).with_identity(Some(PeerIdentity::Principal("alice".into())));
    client.connect(KAFKA_ADDR, Link::Client).await.expect("the Kafka listener takes the connection")
}

/// Sends a request as a Kafka client writes it: header v1 below `flexible_from`, header v2 (tagged) from it.
async fn send(conn: &SimConn, api_key: i16, version: i16, correlation_id: i32, flexible_from: i16, body: &impl Encode) {
    let mut out = BytesMut::new();
    body.encode(&mut out, version);
    send_raw(conn, api_key, version, correlation_id, version >= flexible_from, &out).await;
}

/// Sends a request whose body is `body` as it stands, for versions and APIs Lotse does not have.
async fn send_raw(conn: &SimConn, api_key: i16, version: i16, correlation_id: i32, tagged: bool, body: &[u8]) {
    let mut out = BytesMut::new();
    out.put_i16(api_key);
    out.put_i16(version);
    out.put_i32(correlation_id);
    out.put_i16(4);
    out.put_slice(b"test");
    if tagged {
        out.put_u8(0);
    }
    out.put_slice(body);
    conn.send(out.freeze()).await.unwrap();
}

/// Reads an answer to `correlation_id`; `tagged` when its header has tagged fields (a flexible version of any API
/// but `ApiVersions`).
async fn answer<T: Decode>(conn: &SimConn, correlation_id: i32, version: i16, tagged: bool) -> T {
    let mut frame = conn.recv().await.unwrap().expect("an answer, not a closed connection");
    let got = i32::from_be_bytes(frame[..4].try_into().unwrap());
    assert_eq!(got, correlation_id, "the answer names the request");
    let _ = frame.split_to(4);
    if tagged {
        assert_eq!(frame.split_to(1)[0], 0, "no tagged fields in the header");
    }
    let decoded = T::decode(&mut frame, version).unwrap();
    assert!(frame.is_empty(), "nothing after the answer");
    decoded
}

/// Whether the node closed the connection: the next read ends instead of answering.
async fn closed(rt: &SimRuntime, conn: &SimConn) -> bool {
    let mut recv = std::pin::pin!(conn.recv());
    let mut wait = std::pin::pin!(rt.sleep(Duration::from_secs(5)));
    let read = std::future::poll_fn(|cx| {
        if let std::task::Poll::Ready(r) = recv.as_mut().poll(cx) {
            return std::task::Poll::Ready(Some(r));
        }
        wait.as_mut().poll(cx).map(|()| None)
    })
    .await;
    match read {
        Some(Ok(None) | Err(_)) => true,
        Some(Ok(Some(frame))) => panic!("an answer came instead: {frame:?}"),
        None => false,
    }
}

/// Signs in with SCRAM-SHA-512 over Kafka's `SaslHandshake` v1 and `SaslAuthenticate` v2; the last answer.
async fn scram(conn: &SimConn, user: &str, password: &str) -> SaslAuthenticateResponse {
    send(conn, 17, 1, 1, i16::MAX, &SaslHandshakeRequest { mechanism: "SCRAM-SHA-512".into(), ..Default::default() })
        .await;
    let hs: SaslHandshakeResponse = answer(conn, 1, 1, false).await;
    assert_eq!(hs.error_code, 0, "SCRAM-SHA-512 is offered");
    let mut client = ScramClient::new(user, password, "fixed-client-nonce");
    let first = SaslAuthenticateRequest { auth_bytes: client.first().into(), ..Default::default() };
    send(conn, 36, 2, 2, 2, &first).await;
    let server_first: SaslAuthenticateResponse = answer(conn, 2, 2, true).await;
    if server_first.error_code != 0 {
        return server_first;
    }
    assert_eq!(server_first.session_lifetime_ms, 0, "not signed in after the first round");
    let last = client.respond(&server_first.auth_bytes).unwrap();
    send(conn, 36, 2, 3, 2, &SaslAuthenticateRequest { auth_bytes: last.into(), ..Default::default() }).await;
    let server_last: SaslAuthenticateResponse = answer(conn, 3, 2, true).await;
    if server_last.error_code == 0 {
        client.verify(&server_last.auth_bytes).expect("the node proves it knows the credential");
    }
    server_last
}

fn metadata_request() -> MetadataRequest {
    MetadataRequest { topics: None, allow_auto_topic_creation: false, ..Default::default() }
}

#[test]
fn api_versions_is_answered_before_sign_in() {
    lotse_sim::check_few_seeds(3, |seed| {
        Sim::new(seed).run(|rt| async move {
            let node = node(&rt, lotse_server::DEFAULT_TENANT).await;
            let conn = connect(&rt, "c1").await;
            let ask = ApiVersionsRequest {
                client_software_name: "test".into(),
                client_software_version: "1.0".into(),
                ..Default::default()
            };
            send(&conn, 18, 3, 7, 3, &ask).await;
            // ApiVersions' answer has the short header at every version.
            let got: ApiVersionsResponse = answer(&conn, 7, 3, false).await;
            assert_eq!(got.error_code, 0);
            let table: Vec<(i16, i16, i16)> =
                got.api_keys.iter().map(|a| (a.api_key, a.min_version, a.max_version)).collect();
            // Kafka 4.4.0's stable ranges; SaslHandshake only from 1, as clients send it.
            for listed in [(3, 0, 13), (17, 1, 1), (18, 0, 5), (36, 0, 2), (60, 0, 2)] {
                assert!(table.contains(&listed), "{listed:?} is listed: {table:?}");
            }

            // A version Lotse does not have: version 0's answer with UNSUPPORTED_VERSION and the table.
            // A newer client writes a body Lotse cannot read: only the header is looked at.
            send_raw(&conn, 18, 99, 8, true, &[0xde, 0xad]).await;
            let got: ApiVersionsResponse = answer(&conn, 8, 0, false).await;
            assert_eq!(got.error_code, UNSUPPORTED_VERSION);
            assert!(got.api_keys.iter().any(|a| a.api_key == 18), "with the table");

            // Anything else before signing in closes the connection, as Kafka does.
            send(&conn, 3, 12, 9, 9, &metadata_request()).await;
            assert!(closed(&rt, &conn).await, "a request before signing in closes the connection");

            // An API Lotse does not list closes it too.
            let other = connect(&rt, "c2").await;
            // AllocateProducerIds: a KRaft controller's API, which a broker never lists.
            send_raw(&other, 67, 0, 1, true, &[0, 0]).await;
            assert!(closed(&rt, &other).await, "an unlisted API closes the connection");
            stop(node).await;
        })
    });
}

#[test]
fn sasl_scram_sha_512_signs_in_over_kafka() {
    lotse_sim::check_few_seeds(3, |seed| {
        Sim::new(seed).run(|rt| async move {
            let node = node(&rt, lotse_server::DEFAULT_TENANT).await;
            let conn = connect(&rt, "c1").await;
            // The handshake names only what Kafka clients speak: no LOTSE-TOKEN.
            send(
                &conn,
                17,
                1,
                1,
                i16::MAX,
                &SaslHandshakeRequest { mechanism: "LOTSE-TOKEN".into(), ..Default::default() },
            )
            .await;
            let hs: SaslHandshakeResponse = answer(&conn, 1, 1, false).await;
            assert_eq!(hs.error_code, UNSUPPORTED_SASL_MECHANISM);
            assert_eq!(hs.mechanisms, vec!["SCRAM-SHA-512".to_string()], "SCRAM only: OAUTHBEARER is not set up");
            assert!(closed(&rt, &conn).await, "a mechanism the node does not offer closes the connection, as in Kafka");

            let conn = connect(&rt, "c1").await;
            let signed = scram(&conn, "alice", "alice-pw").await;
            assert_eq!(signed.error_code, 0, "{:?}", signed.error_message);
            let max = i64::try_from(MAX_SESSION.as_millis()).unwrap();
            assert_eq!(signed.session_lifetime_ms, max, "the session lasts what the node allows, as Kafka says it");

            // Signed in: a Metadata request goes to the main loop and is answered, not refused.
            send(&conn, 3, 12, 4, 9, &metadata_request()).await;
            let _: MetadataResponse = answer(&conn, 4, 12, true).await;
            assert!(!closed(&rt, &conn).await, "the connection stays open");

            // A wrong password: SASL_AUTHENTICATION_FAILED, and the connection closes.
            let wrong = connect(&rt, "c2").await;
            let refused = scram(&wrong, "alice", "not-the-password").await;
            assert_eq!(refused.error_code, SASL_AUTHENTICATION_FAILED);
            assert!(closed(&rt, &wrong).await);
            stop(node).await;
        })
    });
}

#[test]
fn a_listener_of_a_tenant_not_created_yet_signs_nobody_in() {
    lotse_sim::check_few_seeds(3, |seed| {
        Sim::new(seed).run(|rt| async move {
            let node = node(&rt, "payments").await;
            let conn = connect(&rt, "c1").await;
            let refused = scram(&conn, "alice", "alice-pw").await;
            assert_eq!(refused.error_code, SASL_AUTHENTICATION_FAILED, "no tenant, nobody signs in");
            assert!(closed(&rt, &conn).await);
            // A client certificate signs in by itself, and is turned away at its first request.
            let with_cert = certified(&rt, "c3").await;
            send(&with_cert, 3, 12, 1, 9, &metadata_request()).await;
            assert!(closed(&rt, &with_cert).await, "no tenant, no certificate signs in either");

            let admin = Client::new(
                rt.node("admin"),
                ClientConfig {
                    retry_for: Duration::from_secs(10),
                    credentials: Some(Credentials::Scram { user: "alice".into(), password: "alice-pw".into() }),
                    ..ClientConfig::new(vec!["n1:9000".into()])
                },
            );
            admin.create_tenant("payments").await.unwrap();
            rt.sleep(TICK * 10).await;
            let conn = connect(&rt, "c2").await;
            let signed = scram(&conn, "alice", "alice-pw").await;
            assert_eq!(signed.error_code, 0, "once the tenant exists: {:?}", signed.error_message);
            let with_cert = certified(&rt, "c4").await;
            send(&with_cert, 3, 12, 1, 9, &metadata_request()).await;
            let _: MetadataResponse = answer(&with_cert, 1, 12, true).await;
            stop(node).await;
        })
    });
}

#[test]
fn a_kafka_client_signs_in_again_on_its_connection() {
    lotse_sim::check_few_seeds(3, |seed| {
        Sim::new(seed).run(|rt| async move {
            let node = node(&rt, lotse_server::DEFAULT_TENANT).await;
            let conn = connect(&rt, "c1").await;
            let first = scram(&conn, "alice", "alice-pw").await;
            assert_eq!(first.error_code, 0, "{:?}", first.error_message);
            let max = i64::try_from(MAX_SESSION.as_millis()).unwrap();
            // Two thirds into the session a Kafka client signs in again on the same connection (KIP-368).
            rt.sleep(MAX_SESSION * 2 / 3).await;
            let again = scram(&conn, "alice", "alice-pw").await;
            assert_eq!(again.error_code, 0, "signing in again is taken: {:?}", again.error_message);
            assert_eq!(again.session_lifetime_ms, max, "the session runs from the new sign-in");
            // Past the first sign-in's end, inside the second's: still served.
            rt.sleep(MAX_SESSION * 2 / 3).await;
            send(&conn, 3, 12, 4, 9, &metadata_request()).await;
            let _: MetadataResponse = answer(&conn, 4, 12, true).await;

            // Signing in again as someone else is refused, and the connection closes, as in Kafka.
            let other = scram(&conn, "bob", "bob-pw").await;
            assert_eq!(other.error_code, SASL_AUTHENTICATION_FAILED);
            assert!(closed(&rt, &conn).await);
            stop(node).await;
        })
    });
}

#[test]
fn a_sign_in_refused_for_a_missing_tenant_is_audited() {
    lotse_sim::check_few_seeds(2, |seed| {
        Sim::new(seed).run(|rt| async move {
            let node = node(&rt, "payments").await;
            let admin = Client::new(
                rt.node("admin"),
                ClientConfig {
                    retry_for: Duration::from_secs(10),
                    credentials: Some(Credentials::Scram { user: "alice".into(), password: "alice-pw".into() }),
                    ..ClientConfig::new(vec!["n1:9000".into()])
                },
            );
            // Refused sign-ins are audited from cluster version 0.4 (ADR 0149).
            let mut at_0_4 = false;
            for _ in 0..600 {
                let v = admin.describe_upgrade().await.ok().and_then(|d| d.cluster_version);
                if v.is_some_and(|v| v >= lotse_proto::cluster_version::of(0, 4)) {
                    at_0_4 = true;
                    break;
                }
                rt.sleep(TICK * 10).await;
            }
            assert!(at_0_4, "the cluster takes version 0.4");
            let sasl = connect(&rt, "c1").await;
            assert_eq!(scram(&sasl, "alice", "alice-pw").await.error_code, SASL_AUTHENTICATION_FAILED);
            let with_cert = certified(&rt, "c2").await;
            send(&with_cert, 3, 12, 1, 9, &metadata_request()).await;
            assert!(closed(&rt, &with_cert).await);

            let refused = |log: &[lotse_proto::AuditRecord], principal: &str, host: &str| {
                log.iter().any(|r| {
                    r.kind == "sign_in_refused"
                        && r.principal == principal
                        && r.peer.starts_with(host)
                        && r.outcome == Some(lotse_proto::ErrorCode::AUTHENTICATION_FAILED.0)
                })
            };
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
                    let page = admin.describe_audit(req).await.expect("the audit log reads");
                    if page.records.is_empty() {
                        break;
                    }
                    log.extend(page.records);
                    at = Some(page.next);
                }
                if refused(&log, "alice", "c1") && refused(&log, "user:alice", "c2") {
                    break;
                }
                rt.sleep(TICK * 10).await;
            }
            assert!(refused(&log, "alice", "c1"), "the SCRAM sign-in is recorded as refused: {log:?}");
            assert!(refused(&log, "user:alice", "c2"), "and the certificate's: {log:?}");
            stop(node).await;
        })
    });
}

/// The partitions a topic gets that a Kafka client creates by asking for it, until tenants have settings of their
/// own: Kafka's `num.partitions` default.
const DEFAULT_PARTITIONS: usize = 1;

/// A native client signed in as `user`, acting in `tenant`.
fn native(rt: &SimRuntime, host: &str, user: &str, password: &str, tenant: &str) -> Client<SimRuntime> {
    Client::new(
        rt.node(host),
        ClientConfig {
            retry_for: Duration::from_secs(10),
            credentials: Some(Credentials::Scram { user: user.into(), password: password.into() }),
            tenant: tenant.into(),
            ..ClientConfig::new(vec!["n1:9000".into()])
        },
    )
}

/// A Kafka connection to `addr`, signed in as `user`.
async fn kafka_as(rt: &SimRuntime, host: &str, addr: &str, user: &str, password: &str) -> SimConn {
    let conn = rt.node(host).connect(addr, Link::Client).await.expect("the Kafka listener takes the connection");
    let signed = scram(&conn, user, password).await;
    assert_eq!(signed.error_code, 0, "{user} signs in: {:?}", signed.error_message);
    conn
}

/// Kafka's `Metadata` at `version`: every topic for `None`.
async fn metadata(
    conn: &SimConn,
    correlation_id: i32,
    version: i16,
    topics: Option<&[&str]>,
    allow_auto_topic_creation: bool,
) -> MetadataResponse {
    let req = MetadataRequest {
        topics: topics.map(|names| {
            names.iter().map(|n| MetadataRequestTopic { name: Some(n.to_string()), ..Default::default() }).collect()
        }),
        // Versions before 4 cannot say no: they always ask, as Kafka reads them.
        allow_auto_topic_creation: allow_auto_topic_creation || version < 4,
        ..Default::default()
    };
    send(conn, 3, version, correlation_id, 9, &req).await;
    answer(conn, correlation_id, version, version >= 9).await
}

fn names(m: &MetadataResponse) -> Vec<String> {
    let mut names: Vec<String> = m.topics.iter().filter_map(|t| t.name.clone()).collect();
    names.sort();
    names
}

fn topic<'a>(
    m: &'a MetadataResponse,
    name: &str,
) -> &'a lotse_kafka::messages::metadata_response::MetadataResponseTopic {
    m.topics.iter().find(|t| t.name.as_deref() == Some(name)).unwrap_or_else(|| panic!("{name} in {m:?}"))
}

fn user_binding(who: &str, role: u8, tenant: &str) -> RoleBindingData {
    RoleBindingData {
        subject_kind: subject_kind::USER,
        subject: who.into(),
        role,
        tenant: tenant.into(),
        prefix: String::new(),
    }
}

/// Two listeners: `payments` on 9092, advertising a name per node, and `billing` on 9093.
fn two_listeners() -> Vec<KafkaListener> {
    vec![
        KafkaListener { advertise: "kafka-{node}.payments.example:{port}".into(), ..listener("payments") },
        KafkaListener { port: Some(9093), ..listener("billing") },
    ]
}

#[test]
fn metadata_lists_the_tenant_s_streams_at_advertised_addresses() {
    lotse_sim::check_few_seeds(3, |seed| {
        Sim::new(seed).run(|rt| async move {
            let node = node_with(&rt, two_listeners()).await;
            let root = native(&rt, "admin", "alice", "alice-pw", "payments");
            root.create_tenant("payments").await.unwrap();
            root.create_tenant("billing").await.unwrap();
            root.create_stream("orders", 2, 1).await.unwrap();
            native(&rt, "admin", "alice", "alice-pw", "billing").create_stream("invoices", 1, 1).await.unwrap();
            root.alter_role_bindings(vec![user_binding("bob", role::VIEWER, "payments")], Vec::new()).await.unwrap();
            rt.sleep(TICK * 20).await;

            // Alice may see both tenants' streams; each listener shows its own tenant's only.
            let payments = kafka_as(&rt, "c1", "n1:9092", "alice", "alice-pw").await;
            let m = metadata(&payments, 4, 12, None, false).await;
            assert_eq!(names(&m), vec!["orders".to_string()]);
            let brokers: Vec<(i32, String, i32)> =
                m.brokers.iter().map(|b| (b.node_id, b.host.clone(), b.port)).collect();
            assert_eq!(
                brokers,
                vec![(1, "kafka-1.payments.example".to_string(), 9092)],
                "{{node}} and {{port}} filled"
            );
            assert_eq!(m.controller_id, 1, "the metadata group's leader");
            let payments_cluster = m.cluster_id.clone().expect("a cluster id");
            assert_eq!(payments_cluster.len(), 22);
            let orders = topic(&m, "orders");
            assert_eq!(orders.error_code, 0);
            assert_ne!(orders.topic_id, [0; 16]);
            let native_orders = root.metadata(&["orders"]).await.unwrap();
            let native_partitions = &native_orders.resources[0].partitions;
            assert_eq!(orders.partitions.len(), 2);
            for p in &orders.partitions {
                let n = &native_partitions[p.partition_index as usize];
                assert_eq!(p.error_code, 0);
                assert_eq!(p.leader_id, n.leader as i32);
                assert_eq!(i64::from(p.leader_epoch), n.leader_term as i64, "the leader epoch is the Raft term");
                let voters: Vec<i32> = n.voters.iter().map(|v| *v as i32).collect();
                assert_eq!(p.replica_nodes, voters);
                assert_eq!(p.isr_nodes, voters, "the voters, until the ISR is measured");
                assert!(p.offline_replicas.is_empty());
            }
            // A stream of another tenant is unknown by its name too.
            let m = metadata(&payments, 5, 12, Some(&["invoices", "orders"]), false).await;
            assert_eq!(topic(&m, "invoices").error_code, UNKNOWN_TOPIC_OR_PARTITION);
            assert!(topic(&m, "invoices").partitions.is_empty());
            assert_eq!(m.topics[1].name.as_deref(), Some("orders"), "topics in the order asked");
            // An old version, without the flexible encoding, says the same.
            let old = metadata(&payments, 6, 1, None, false).await;
            assert_eq!(names(&old), vec!["orders".to_string()]);
            assert_eq!(old.brokers[0].host, "kafka-1.payments.example");

            let billing = kafka_as(&rt, "c2", "n1:9093", "alice", "alice-pw").await;
            let m = metadata(&billing, 4, 12, None, false).await;
            assert_eq!(names(&m), vec!["invoices".to_string()]);
            let brokers: Vec<(i32, String, i32)> =
                m.brokers.iter().map(|b| (b.node_id, b.host.clone(), b.port)).collect();
            assert_eq!(brokers, vec![(1, "n1".to_string(), 9093)], "the node's host and the listener's port");
            let billing_cluster = m.cluster_id.clone().expect("a cluster id");
            assert_ne!(billing_cluster, payments_cluster, "each tenant looks like a cluster of its own");

            // Bob, a viewer in payments, sees nothing through billing's listener.
            let bob = kafka_as(&rt, "c3", "n1:9093", "bob", "bob-pw").await;
            assert!(metadata(&bob, 4, 12, None, false).await.topics.is_empty());
            let bob = kafka_as(&rt, "c4", "n1:9092", "bob", "bob-pw").await;
            assert_eq!(names(&metadata(&bob, 4, 12, None, false).await), vec!["orders".to_string()]);

            // DescribeCluster answers from the same view.
            send(&payments, 60, 1, 7, 0, &DescribeClusterRequest::default()).await;
            let d: DescribeClusterResponse = answer(&payments, 7, 1, true).await;
            assert_eq!(d.error_code, 0, "{:?}", d.error_message);
            assert_eq!(d.cluster_id, payments_cluster);
            assert_eq!(d.controller_id, 1);
            let brokers: Vec<(i32, String, i32)> =
                d.brokers.iter().map(|b| (b.broker_id, b.host.clone(), b.port)).collect();
            assert_eq!(brokers, vec![(1, "kafka-1.payments.example".to_string(), 9092)]);
            // A node is a broker, never a controller to ask.
            send(&payments, 60, 1, 8, 0, &DescribeClusterRequest { endpoint_type: 2, ..Default::default() }).await;
            let d: DescribeClusterResponse = answer(&payments, 8, 1, true).await;
            assert_eq!(d.error_code, UNSUPPORTED_ENDPOINT_TYPE);
            stop(node).await;
        })
    });
}

#[test]
fn a_stream_kafka_cannot_name_is_left_out() {
    lotse_sim::check_few_seeds(3, |seed| {
        Sim::new(seed).run(|rt| async move {
            let node = node_with(&rt, two_listeners()).await;
            let root = native(&rt, "admin", "alice", "alice-pw", "payments");
            root.create_tenant("payments").await.unwrap();
            root.create_stream("orders", 1, 1).await.unwrap();
            root.create_stream("orders/eu", 1, 1).await.unwrap();
            let long = "x".repeat(250);
            root.create_stream(&long, 1, 1).await.unwrap();
            rt.sleep(TICK * 20).await;

            let conn = kafka_as(&rt, "c1", "n1:9092", "alice", "alice-pw").await;
            let m = metadata(&conn, 4, 12, None, false).await;
            assert_eq!(names(&m), vec!["orders".to_string()], "only what Kafka can spell");
            // Asked by name, it is unknown, and a missing one is not created either.
            let m = metadata(&conn, 5, 12, Some(&["orders/eu", &long, "new/topic"]), true).await;
            assert_eq!(m.topics.len(), 3);
            for t in &m.topics {
                assert_eq!(t.error_code, UNKNOWN_TOPIC_OR_PARTITION, "{t:?}");
                assert!(t.partitions.is_empty());
            }
            rt.sleep(TICK * 50).await;
            let r = root.metadata(&["new/topic"]).await.unwrap();
            assert_ne!(r.resources[0].error, lotse_proto::ErrorCode::NONE, "a name Kafka cannot spell is not created");
            stop(node).await;
        })
    });
}

#[test]
fn metadata_creates_a_missing_topic_when_allowed() {
    lotse_sim::check_few_seeds(3, |seed| {
        Sim::new(seed).run(|rt| async move {
            let node = node_with(&rt, two_listeners()).await;
            let root = native(&rt, "admin", "alice", "alice-pw", "payments");
            root.create_tenant("payments").await.unwrap();
            rt.sleep(TICK * 20).await;

            let conn = kafka_as(&rt, "c1", "n1:9092", "alice", "alice-pw").await;
            let first = metadata(&conn, 4, 12, Some(&["fresh"]), true).await;
            assert_eq!(topic(&first, "fresh").error_code, LEADER_NOT_AVAILABLE, "created, not ready yet: ask again");
            let mut listed = None;
            for id in 5..200 {
                rt.sleep(TICK * 5).await;
                let m = metadata(&conn, id, 12, Some(&["fresh"]), true).await;
                let t = topic(&m, "fresh");
                if t.error_code == 0 && t.partitions.iter().all(|p| p.leader_id > 0) {
                    listed = Some(t.clone());
                    break;
                }
                assert_eq!(t.error_code, LEADER_NOT_AVAILABLE, "{t:?}");
            }
            let fresh = listed.expect("the topic shows once created");
            assert_eq!(fresh.partitions.len(), DEFAULT_PARTITIONS, "the tenant's default partitions");
            // It is a stream of the listener's tenant, as native clients see it.
            let native_view = root.metadata(&["fresh"]).await.unwrap();
            assert_eq!(native_view.resources[0].tenant, "payments");
            stop(node).await;
        })
    });
}

#[test]
fn auto_create_respects_the_listener_setting_and_roles() {
    lotse_sim::check_few_seeds(3, |seed| {
        Sim::new(seed).run(|rt| async move {
            let listeners = vec![
                listener("payments"),
                KafkaListener { port: Some(9093), auto_create_topics: false, ..listener("billing") },
            ];
            let node = node_with(&rt, listeners).await;
            let root = native(&rt, "admin", "alice", "alice-pw", "payments");
            root.create_tenant("payments").await.unwrap();
            root.create_tenant("billing").await.unwrap();
            native(&rt, "admin", "alice", "alice-pw", "billing").create_stream("taken", 1, 1).await.unwrap();
            let bindings = vec![
                user_binding("bob", role::VIEWER, "payments"),
                user_binding("carol", role::TENANT_ADMIN, "payments"),
            ];
            root.alter_role_bindings(bindings, Vec::new()).await.unwrap();
            rt.sleep(TICK * 20).await;

            // The listener does not create: unknown, as Kafka with auto.create.topics.enable=false.
            let billing = kafka_as(&rt, "c1", "n1:9093", "alice", "alice-pw").await;
            let m = metadata(&billing, 4, 12, Some(&["missing"]), true).await;
            assert_eq!(topic(&m, "missing").error_code, UNKNOWN_TOPIC_OR_PARTITION);
            // The client does not ask for it.
            let payments = kafka_as(&rt, "c2", "n1:9092", "alice", "alice-pw").await;
            let m = metadata(&payments, 4, 12, Some(&["missing"]), false).await;
            assert_eq!(topic(&m, "missing").error_code, UNKNOWN_TOPIC_OR_PARTITION);
            // A name another tenant holds is not created again.
            let m = metadata(&payments, 5, 12, Some(&["taken"]), true).await;
            assert_eq!(topic(&m, "taken").error_code, UNKNOWN_TOPIC_OR_PARTITION);
            // Carol may create in payments and cannot see billing's stream: it is not created again either.
            let carol = kafka_as(&rt, "c4", "n1:9092", "carol", "carol-pw").await;
            let m = metadata(&carol, 4, 12, Some(&["taken"]), true).await;
            assert_eq!(topic(&m, "taken").error_code, UNKNOWN_TOPIC_OR_PARTITION);
            // Bob may not create in payments.
            let bob = kafka_as(&rt, "c3", "n1:9092", "bob", "bob-pw").await;
            let m = metadata(&bob, 4, 12, Some(&["bobs"]), true).await;
            assert_eq!(topic(&m, "bobs").error_code, TOPIC_AUTHORIZATION_FAILED);

            // None of them was created.
            rt.sleep(TICK * 50).await;
            for name in ["missing", "bobs"] {
                let r = root.metadata(&[name]).await.unwrap();
                assert_ne!(r.resources[0].error, lotse_proto::ErrorCode::NONE, "{name} was not created");
            }
            stop(node).await;
        })
    });
}

#[test]
fn a_kafka_request_refused_by_roles_is_in_the_audit_log() {
    lotse_sim::check_few_seeds(2, |seed| {
        Sim::new(seed).run(|rt| async move {
            let node = node_with(&rt, two_listeners()).await;
            let root = native(&rt, "admin", "alice", "alice-pw", "payments");
            // Denials are audited from cluster version 0.4 (ADR 0149).
            let mut at_0_4 = false;
            for _ in 0..600 {
                let v = root.describe_upgrade().await.ok().and_then(|d| d.cluster_version);
                if v.is_some_and(|v| v >= lotse_proto::cluster_version::of(0, 4)) {
                    at_0_4 = true;
                    break;
                }
                rt.sleep(TICK * 10).await;
            }
            assert!(at_0_4, "the cluster takes version 0.4");
            root.create_tenant("payments").await.unwrap();
            root.alter_role_bindings(vec![user_binding("bob", role::VIEWER, "payments")], Vec::new()).await.unwrap();
            rt.sleep(TICK * 20).await;

            let bob = kafka_as(&rt, "c1", "n1:9092", "bob", "bob-pw").await;
            let m = metadata(&bob, 4, 12, Some(&["bobs"]), true).await;
            assert_eq!(topic(&m, "bobs").error_code, TOPIC_AUTHORIZATION_FAILED);

            let denied = |log: &[lotse_proto::AuditRecord]| {
                log.iter().any(|r| {
                    r.kind == "denied"
                        && r.principal == "user:bob"
                        && r.action == "CreateStream"
                        && r.resource == "bobs"
                        && r.tenant == "payments"
                        && r.peer.starts_with("c1")
                })
            };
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
                    let page = root.describe_audit(req).await.expect("the audit log reads");
                    if page.records.is_empty() {
                        break;
                    }
                    log.extend(page.records);
                    at = Some(page.next);
                }
                if denied(&log) {
                    break;
                }
                rt.sleep(TICK * 10).await;
            }
            assert!(denied(&log), "the refused creation is recorded with who asked, from where: {log:?}");
            stop(node).await;
        })
    });
}

/// Kafka's topic id for a stream, written out from its rule: the first 16 bytes of SHA-256 of
/// `b"lotse kafka topic id"` and the resource id little-endian, as a UUID of version 8 and the RFC 4122 variant.
fn topic_id_of(resource_id: u64) -> [u8; 16] {
    use sha2::{Digest, Sha256};
    let digest = Sha256::new().chain_update(b"lotse kafka topic id").chain_update(resource_id.to_le_bytes()).finalize();
    let mut id = [0u8; 16];
    id.copy_from_slice(&digest[..16]);
    id[6] = (id[6] & 0x0f) | 0x80;
    id[8] = (id[8] & 0x3f) | 0x80;
    id
}

/// Kafka's `Metadata` for topics by id.
async fn metadata_by_id(conn: &SimConn, correlation_id: i32, version: i16, ids: &[[u8; 16]]) -> MetadataResponse {
    let req = MetadataRequest {
        topics: Some(
            ids.iter().map(|id| MetadataRequestTopic { topic_id: *id, name: None, ..Default::default() }).collect(),
        ),
        allow_auto_topic_creation: false,
        ..Default::default()
    };
    send(conn, 3, version, correlation_id, 9, &req).await;
    answer(conn, correlation_id, version, true).await
}

/// Waits until the cluster takes version 0.4, from which the audit log records (ADR 0149).
async fn audit_on(rt: &SimRuntime, root: &Client<SimRuntime>) {
    for _ in 0..600 {
        let v = root.describe_upgrade().await.ok().and_then(|d| d.cluster_version);
        if v.is_some_and(|v| v >= lotse_proto::cluster_version::of(0, 4)) {
            return;
        }
        rt.sleep(TICK * 10).await;
    }
    panic!("the cluster takes version 0.4");
}

/// The whole audit log.
async fn audit_log(root: &Client<SimRuntime>) -> Vec<lotse_proto::AuditRecord> {
    let mut log = Vec::new();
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
        let page = root.describe_audit(req).await.expect("the audit log reads");
        if page.records.is_empty() {
            return log;
        }
        log.extend(page.records);
        at = Some(page.next);
    }
}

#[test]
fn a_topic_asked_for_by_id_gives_no_name_it_should_not() {
    lotse_sim::check_few_seeds(3, |seed| {
        Sim::new(seed).run(|rt| async move {
            let node = node_with(&rt, two_listeners()).await;
            let root = native(&rt, "admin", "alice", "alice-pw", "payments");
            root.create_tenant("payments").await.unwrap();
            let public = root.create_stream("public-a", 1, 1).await.unwrap();
            let secret = root.create_stream("secret", 1, 1).await.unwrap();
            let unspellable = root.create_stream("orders/eu", 1, 1).await.unwrap();
            let bob_public =
                RoleBindingData { prefix: "public-".into(), ..user_binding("bob", role::VIEWER, "payments") };
            root.alter_role_bindings(vec![bob_public], Vec::new()).await.unwrap();
            rt.sleep(TICK * 20).await;

            let bob = kafka_as(&rt, "c1", "n1:9092", "bob", "bob-pw").await;
            let ids = [topic_id_of(public), topic_id_of(secret), topic_id_of(unspellable)];
            let m = metadata_by_id(&bob, 4, 12, &ids).await;
            assert_eq!(m.topics.len(), 3);
            assert_eq!(m.topics[0].error_code, 0, "a stream bob may see, by its id");
            assert_eq!(m.topics[0].name.as_deref(), Some("public-a"));
            for t in &m.topics[1..] {
                assert_eq!(t.error_code, UNKNOWN_TOPIC_ID, "{t:?}");
                assert_eq!(t.name, None, "no name: neither a hidden stream's nor one Kafka rejects");
            }
            // Below version 12 a name cannot be null: it is empty.
            let m = metadata_by_id(&bob, 5, 11, &ids[1..]).await;
            for t in &m.topics {
                assert_eq!(t.error_code, UNKNOWN_TOPIC_ID, "{t:?}");
                assert_eq!(t.name.as_deref(), Some(""));
            }
            // Alice may see the secret stream; the one Kafka cannot spell stays unknown to her too.
            let alice = kafka_as(&rt, "c2", "n1:9092", "alice", "alice-pw").await;
            let m = metadata_by_id(&alice, 4, 12, &ids[1..]).await;
            assert_eq!(m.topics[0].name.as_deref(), Some("secret"));
            assert_eq!(m.topics[1].error_code, UNKNOWN_TOPIC_ID);
            assert_eq!(m.topics[1].name, None);
            stop(node).await;
        })
    });
}

#[test]
fn asking_again_for_a_topic_being_created_does_not_create_it_again() {
    lotse_sim::check_few_seeds(3, |seed| {
        Sim::new(seed).run(|rt| async move {
            let node = node_with(&rt, two_listeners()).await;
            let root = native(&rt, "admin", "alice", "alice-pw", "payments");
            audit_on(&rt, &root).await;
            root.create_tenant("payments").await.unwrap();
            rt.sleep(TICK * 20).await;

            let conn = kafka_as(&rt, "c1", "n1:9092", "alice", "alice-pw").await;
            // Requests back to back, as a client retrying; the first ones come before the create applies.
            let ask = MetadataRequest {
                topics: Some(vec![MetadataRequestTopic { name: Some("fresh".into()), ..Default::default() }]),
                allow_auto_topic_creation: true,
                ..Default::default()
            };
            for id in 4..24 {
                send(&conn, 3, 12, id, 9, &ask).await;
            }
            let mut waiting = 0;
            for id in 4..24 {
                let m: MetadataResponse = answer(&conn, id, 12, true).await;
                let code = topic(&m, "fresh").error_code;
                assert!(code == LEADER_NOT_AVAILABLE || code == 0, "{code}");
                waiting += usize::from(code == LEADER_NOT_AVAILABLE);
            }
            // The first is answered before the create applies; how many more are depends on timing, which
            // the unit test `a_topic_being_created_is_not_proposed_again` pins.
            assert!(waiting >= 1, "{waiting}");
            let created = |log: &[lotse_proto::AuditRecord]| {
                log.iter()
                    .filter(|r| r.kind == "change" && r.action == "create_stream" && r.resource == "fresh")
                    .count()
            };
            let mut log = Vec::new();
            for _ in 0..300 {
                log = audit_log(&root).await;
                if created(&log) > 0 {
                    break;
                }
                rt.sleep(TICK * 10).await;
            }
            // Whatever else would come has come by now.
            rt.sleep(TICK * 100).await;
            let log = if created(&log) > 0 { audit_log(&root).await } else { log };
            assert_eq!(created(&log), 1, "one create, recorded once: {log:?}");
            stop(node).await;
        })
    });
}

// Leader reports (ADR 0151): four nodes, so a stream's partition may live on nodes that the node a Kafka client asks
// does not host, and Metadata still names its leader.

const NODES: NodeId = 4;

/// Node `id` of four, each with a Kafka listener for the default tenant on its own host.
fn cluster_config(id: NodeId, versions: lotse_server::version::Versions) -> NodeConfig {
    let peers: BTreeMap<NodeId, String> = (1..=NODES).map(|i| (i, format!("n{i}:7000"))).collect();
    NodeConfig {
        id,
        listen: peers[&id].clone(),
        peers,
        client_listen: Some(format!("n{id}:9000")),
        client_addrs: (1..=NODES).map(|i| (i, format!("n{i}:9000"))).collect(),
        versions,
        ..config_with(vec![listener(lotse_server::DEFAULT_TENANT)])
    }
}

/// Four nodes proving their ids; node `id` runs with `versions(id)`.
async fn cluster(
    rt: &SimRuntime,
    versions: impl Fn(NodeId) -> lotse_server::version::Versions,
) -> BTreeMap<NodeId, Node<SimRuntime>> {
    rt.net().verify_peers(true);
    let mut nodes = BTreeMap::new();
    for id in 1..=NODES {
        let host = rt.node(&format!("n{id}")).with_identity(Some(PeerIdentity::Node(id)));
        nodes.insert(id, Node::start(host, cluster_config(id, versions(id)), |_| Nothing).await.unwrap());
    }
    rt.sleep(TICK * 100).await;
    nodes
}

/// A native admin client that knows every node.
fn cluster_admin(rt: &SimRuntime) -> Client<SimRuntime> {
    Client::new(
        rt.node("admin"),
        ClientConfig {
            retry_for: Duration::from_secs(10),
            credentials: Some(Credentials::Scram { user: "alice".into(), password: "alice-pw".into() }),
            ..ClientConfig::new((1..=NODES).map(|i| format!("n{i}:9000")).collect())
        },
    )
}

/// Waits until the cluster runs at `version`.
async fn cluster_version_is(rt: &SimRuntime, root: &Client<SimRuntime>, version: u32) {
    for _ in 0..600 {
        if root.describe_upgrade().await.ok().and_then(|d| d.cluster_version) == Some(version) {
            return;
        }
        rt.sleep(TICK * 10).await;
    }
    panic!("the cluster runs at cluster version {version:#x}");
}

/// Creates stream `name` with one partition on exactly `voters`, and waits until those nodes host it and the others
/// do not; its group.
async fn placed_stream(
    rt: &SimRuntime,
    root: &Client<SimRuntime>,
    nodes: &BTreeMap<NodeId, Node<SimRuntime>>,
    name: &str,
    voters: &[NodeId],
) -> u64 {
    root.create_stream(name, 1, voters.len() as u8).await.unwrap();
    let mut asked = false;
    for _ in 0..1000 {
        // A node whose state is behind answers without partitions (ADR 0145): ask again.
        let m = root.metadata(&[name]).await.unwrap();
        let Some(p) = m.resources.first().and_then(|r| r.partitions.first()) else {
            rt.sleep(TICK * 10).await;
            continue;
        };
        let mut sorted: Vec<NodeId> = p.voters.iter().map(|v| u64::from(*v)).collect();
        sorted.sort();
        // Refused while the new partition's placement is still settling: asked again.
        if sorted != voters && !asked {
            asked = root.reassign_partition(name, 0, voters).await.is_ok();
        }
        // The stream's group: the one group that is not 1, 2 or 3 on its first voter.
        let group = nodes[&voters[0]].handle().statuses().into_keys().find(|g| *g > AUDIT);
        if let Some(g) = group {
            let hosts: Vec<NodeId> =
                nodes.iter().filter(|(_, n)| n.handle().status(g).is_some()).map(|(id, _)| *id).collect();
            let led = voters.iter().any(|v| nodes[v].handle().status(g).is_some_and(|s| s.leader.is_some()));
            if sorted == voters && hosts == voters && led {
                return g;
            }
        }
        rt.sleep(TICK * 10).await;
    }
    panic!("{name} is placed on {voters:?}");
}

/// The leader of group `g` and its term, as one of `voters` running sees it.
fn leader_of(nodes: &BTreeMap<NodeId, Node<SimRuntime>>, voters: &[NodeId], g: u64) -> Option<(NodeId, u64)> {
    voters
        .iter()
        .filter_map(|v| nodes.get(v)?.handle().status(g))
        .find_map(|s| (s.role == lotse_raft::Role::Leader).then(|| (s.leader.expect("a leader knows itself"), s.term)))
}

/// Partition 0 of `name` as Kafka's Metadata names it: its error, leader and leader epoch.
async fn kafka_leader(conn: &SimConn, correlation_id: i32, name: &str) -> (i16, i32, i32) {
    let m = metadata(conn, correlation_id, 12, Some(&[name]), false).await;
    let t = topic(&m, name);
    assert_eq!(t.error_code, 0, "{t:?}");
    let p = &t.partitions[0];
    (p.error_code, p.leader_id, p.leader_epoch)
}

async fn stop_all(nodes: BTreeMap<NodeId, Node<SimRuntime>>) {
    for n in nodes.values() {
        n.handle().stop();
    }
    for (_, n) in nodes {
        n.join().await.unwrap();
    }
}

#[test]
fn metadata_names_the_leader_of_a_group_this_node_does_not_host() {
    lotse_sim::check_few_seeds(3, |seed| {
        Sim::new(seed).run(|rt| async move {
            let nodes = cluster(&rt, |_| Default::default()).await;
            let root = cluster_admin(&rt);
            cluster_version_is(&rt, &root, lotse_proto::cluster_version::of(0, 5)).await;
            let g = placed_stream(&rt, &root, &nodes, "far", &[2]).await;
            assert!(nodes[&1].handle().status(g).is_none(), "node 1 does not host the stream");

            let conn = kafka_as(&rt, "c1", "n1:9092", "alice", "alice-pw").await;
            let mut got = (0, 0, 0);
            for id in 4..200 {
                got = kafka_leader(&conn, id, "far").await;
                let (_, term) = leader_of(&nodes, &[2], g).expect("node 2 leads its own group");
                if got == (0, 2, term as i32) {
                    break;
                }
                rt.sleep(TICK * 10).await;
            }
            let (_, term) = leader_of(&nodes, &[2], g).unwrap();
            assert_eq!(got, (0, 2, term as i32), "node 2 leads, in its term");
            assert!(nodes[&1].handle().leader_reports_heard() > 0);
            stop_all(nodes).await;
        })
    });
}

#[test]
fn metadata_follows_a_failover_within_three_intervals() {
    lotse_sim::check_seeds(3, |seed| {
        Sim::new(seed).run(|rt| async move {
            let mut nodes = cluster(&rt, |_| Default::default()).await;
            let root = cluster_admin(&rt);
            cluster_version_is(&rt, &root, lotse_proto::cluster_version::of(0, 5)).await;
            let voters = [2, 3, 4];
            let g = placed_stream(&rt, &root, &nodes, "ha", &voters).await;
            assert!(nodes[&1].handle().status(g).is_none(), "node 1 does not host the stream");

            let conn = kafka_as(&rt, "c1", "n1:9092", "alice", "alice-pw").await;
            let mut id = 4;
            // Node 1 names the leader before the crash.
            let crashed = loop {
                id += 1;
                let got = kafka_leader(&conn, id, "ha").await;
                if let Some((l, term)) = leader_of(&nodes, &voters, g)
                    && got == (0, l as i32, term as i32)
                {
                    break l;
                }
                assert!(id < 400, "node 1 names the leader: {got:?}");
                rt.sleep(TICK * 10).await;
            };
            let gone = nodes.remove(&crashed).unwrap();
            gone.handle().stop();
            gone.join().await.unwrap();
            let crashed_at = rt.now();
            let ages_out = crashed_at + Duration::from_secs(6);

            // Within three intervals node 1 names a survivor that leads, in its term; once the crashed node's entry
            // has aged out it never names that node again.
            let survivors: Vec<NodeId> = voters.iter().copied().filter(|v| *v != crashed).collect();
            let mut named_new = None;
            while rt.now() < ages_out + Duration::from_secs(2) {
                id += 1;
                let got = kafka_leader(&conn, id, "ha").await;
                if rt.now() >= ages_out {
                    assert_ne!(got.1, crashed as i32, "the crashed node, after its entry aged out");
                }
                if named_new.is_none()
                    && let Some((l, term)) = leader_of(&nodes, &survivors, g)
                    && got == (0, l as i32, term as i32)
                {
                    named_new = Some(rt.now());
                }
                rt.sleep(TICK * 10).await;
            }
            let at = named_new.expect("node 1 names the new leader");
            assert!(at <= ages_out, "named {:?} after the crash", at - crashed_at);
            // The new leader reports on the change, not only at the next interval of two seconds: an election here
            // takes one or two election timeouts of 100 ms.
            assert!(at - crashed_at < Duration::from_secs(1), "named {:?} after the crash", at - crashed_at);
            stop_all(nodes).await;
        })
    });
}

#[test]
fn below_0_5_no_report_is_sent() {
    lotse_sim::check_few_seeds(3, |seed| {
        Sim::new(seed).run(|rt| async move {
            use lotse_proto::cluster_version::of;
            // A rolling upgrade under way: node 4 still runs 0.4, so the cluster runs at 0.4.
            let old = lotse_server::version::Versions { release: "0.4.2".into(), oldest: of(0, 3), newest: of(0, 4) };
            let nodes = cluster(&rt, |id| if id == 4 { old.clone() } else { Default::default() }).await;
            let root = cluster_admin(&rt);
            cluster_version_is(&rt, &root, of(0, 4)).await;
            let g = placed_stream(&rt, &root, &nodes, "far", &[2]).await;
            assert!(nodes[&1].handle().status(g).is_none(), "node 1 does not host the stream");
            // Longer than two report intervals.
            rt.sleep(Duration::from_secs(5)).await;
            for (id, n) in &nodes {
                assert_eq!(n.handle().leader_reports_heard(), 0, "node {id} heard a leader report");
            }
            // Metadata answers as before: no leader for a group node 1 does not host.
            let conn = kafka_as(&rt, "c1", "n1:9092", "alice", "alice-pw").await;
            assert_eq!(kafka_leader(&conn, 4, "far").await, (LEADER_NOT_AVAILABLE, -1, -1));
            stop_all(nodes).await;
        })
    });
}

// Forwarded admin writes (ADR 0152): only the metadata leader proposes a create, so a node that is not it forwards
// the create a Kafka client's Metadata asked for, as the client's principal.

/// The node leading the metadata group, once one does.
async fn metadata_leader(rt: &SimRuntime, nodes: &BTreeMap<NodeId, Node<SimRuntime>>) -> NodeId {
    for _ in 0..300 {
        let leader = nodes.iter().find_map(|(id, n)| {
            n.handle().status(1).is_some_and(|s| s.role == lotse_raft::Role::Leader).then_some(*id)
        });
        if let Some(id) = leader {
            return id;
        }
        rt.sleep(TICK * 10).await;
    }
    panic!("a node leads the metadata group");
}

#[test]
fn auto_create_works_from_any_node() {
    lotse_sim::check_few_seeds(3, |seed| {
        Sim::new(seed).run(|rt| async move {
            let nodes = cluster(&rt, |_| Default::default()).await;
            let root = cluster_admin(&rt);
            cluster_version_is(&rt, &root, lotse_proto::cluster_version::of(0, 5)).await;
            let leader = metadata_leader(&rt, &nodes).await;
            let other = (1..=NODES).find(|n| *n != leader).unwrap();

            let conn = kafka_as(&rt, "c1", &format!("n{other}:9092"), "alice", "alice-pw").await;
            let first = metadata(&conn, 4, 12, Some(&["fresh"]), true).await;
            assert_eq!(topic(&first, "fresh").error_code, LEADER_NOT_AVAILABLE, "created, not ready yet");
            // A Kafka client asks again after its retry backoff, which grows to a second.
            let mut last = None;
            for id in 5..7 {
                rt.sleep(Duration::from_secs(1)).await;
                let m = metadata(&conn, id, 12, Some(&["fresh"]), true).await;
                let t = topic(&m, "fresh").clone();
                if t.error_code == 0 && !t.partitions.is_empty() && t.partitions.iter().all(|p| p.leader_id > 0) {
                    last = Some(t);
                    break;
                }
            }
            let fresh =
                last.unwrap_or_else(|| panic!("node {other} (leader {leader}) shows the topic within two retries"));
            assert_eq!(fresh.partitions.len(), DEFAULT_PARTITIONS);
            let native_view = root.metadata(&["fresh"]).await.unwrap();
            assert_eq!(native_view.resources[0].tenant, lotse_server::DEFAULT_TENANT);
            stop_all(nodes).await;
        })
    });
}

#[test]
fn below_0_5_a_create_is_not_forwarded() {
    lotse_sim::check_few_seeds(3, |seed| {
        Sim::new(seed).run(|rt| async move {
            use lotse_proto::cluster_version::of;
            let old = lotse_server::version::Versions { release: "0.4.2".into(), oldest: of(0, 3), newest: of(0, 4) };
            let nodes = cluster(&rt, |id| if id == 4 { old.clone() } else { Default::default() }).await;
            let root = cluster_admin(&rt);
            cluster_version_is(&rt, &root, of(0, 4)).await;
            let leader = metadata_leader(&rt, &nodes).await;
            // A node of this release that does not lead the metadata group.
            let other = (1..NODES).find(|n| *n != leader).unwrap();

            let conn = kafka_as(&rt, "c1", &format!("n{other}:9092"), "alice", "alice-pw").await;
            for id in 4..8 {
                let m = metadata(&conn, id, 12, Some(&["fresh"]), true).await;
                assert_eq!(topic(&m, "fresh").error_code, LEADER_NOT_AVAILABLE);
                rt.sleep(Duration::from_secs(1)).await;
            }
            // A 0.4 metadata leader does not know `Forward`: nothing is sent, and nothing created.
            let native_view = root.metadata(&["fresh"]).await.unwrap();
            assert_eq!(native_view.resources[0].error, lotse_proto::ErrorCode::UNKNOWN_RESOURCE);
            stop_all(nodes).await;
        })
    });
}

/// One `Forward` from a host proving node `id`, sent to the client port of each node in turn until the metadata
/// leader takes it: its outer answer.
async fn forward_as_node(rt: &SimRuntime, id: NodeId, inner: &lotse_proto::Request) -> lotse_proto::Response {
    use lotse_proto::{ErrorCode, ForwardRequest, Request, Response};
    let forward = Request::Forward(ForwardRequest {
        principal: "alice".into(),
        mechanism: lotse_proto::session_mechanism::SCRAM_SHA_512,
        idp_groups: Vec::new(),
        peer: "10.1.1.1:5000".into(),
        request: lotse_proto::encode_request(3, inner),
    });
    for _ in 0..100 {
        for n in 1..=NODES {
            let host = rt.node(&format!("as-node-{id}")).with_identity(Some(PeerIdentity::Node(id)));
            let Ok(conn) = host.connect(&format!("n{n}:9000"), Link::Client).await else { continue };
            if conn.send(lotse_proto::encode_request(1, &forward)).await.is_err() {
                continue;
            }
            let Ok(Some(frame)) = conn.recv().await else { continue };
            match lotse_proto::decode_response(frame, forward.api_key()).unwrap().1 {
                Response::Refused { code: ErrorCode::NOT_LEADER, .. } => continue,
                other => return other,
            }
        }
        rt.sleep(TICK * 10).await;
    }
    panic!("a metadata leader answers the forward");
}

/// A drained node's certificate outlives its membership: once the metadata state no longer lists the node, its
/// identity forwards nothing, though it did while it was a member (ADR 0152).
#[test]
fn a_removed_node_cannot_forward() {
    lotse_sim::check_few_seeds(2, |seed| {
        Sim::new(seed).run(|rt| async move {
            use lotse_proto::{CreateStreamRequest, ErrorCode, Request, Response};
            let mut nodes = cluster(&rt, |_| Default::default()).await;
            let root = cluster_admin(&rt);
            cluster_version_is(&rt, &root, lotse_proto::cluster_version::of(0, 5)).await;
            let create = |name: &str| {
                Request::CreateStream(CreateStreamRequest {
                    name: name.into(),
                    tenant: lotse_server::DEFAULT_TENANT.into(),
                    partitions: 1,
                    replication: 3,
                    configs: Vec::new(),
                })
            };
            // A member forwards for alice, a cluster admin.
            match forward_as_node(&rt, 4, &create("while-a-member")).await {
                Response::Forward(_) => {}
                other => panic!("a member's forward is taken: {other:?}"),
            }
            // Drain node 4 until it stops by itself (ADR 0051).
            root.remove_node(4).await.expect("node 4 is drained");
            let node4 = nodes.remove(&4).unwrap();
            let mut stopped = false;
            for _ in 0..600 {
                if node4.handle().removed() {
                    stopped = true;
                    break;
                }
                rt.sleep(TICK * 10).await;
            }
            assert!(stopped, "a drained node stops");
            node4.join().await.unwrap();
            // Once drained, the metadata leader forgets it.
            let mut listed = true;
            for _ in 0..600 {
                listed = root.describe_nodes().await.unwrap().iter().any(|n| n.node_id == 4);
                if !listed {
                    break;
                }
                rt.sleep(TICK * 10).await;
            }
            assert!(!listed, "node 4 is no longer listed");
            // Its identity, still valid, acts as nobody any more.
            let got = forward_as_node(&rt, 4, &create("after-removal")).await;
            assert!(matches!(got, Response::Refused { code: ErrorCode::UNAUTHORIZED, .. }), "{got:?}");
            rt.sleep(TICK * 50).await;
            let after = root.metadata(&["after-removal"]).await.unwrap();
            assert_eq!(after.resources[0].error, ErrorCode::UNKNOWN_RESOURCE, "nothing was created");
            // A listed node still forwards.
            match forward_as_node(&rt, 2, &create("by-node-2")).await {
                Response::Forward(_) => {}
                other => panic!("a member's forward is taken: {other:?}"),
            }
            stop_all(nodes).await;
        })
    });
}

// Produce: Kafka batches written as a Kafka producer writes them, read back by a native client.

const CORRUPT_MESSAGE: i16 = 2;
const NOT_LEADER_OR_FOLLOWER: i16 = 6;
const REQUEST_TIMED_OUT: i16 = 7;
const COORDINATOR_NOT_AVAILABLE: i16 = 15;
const INVALID_REQUIRED_ACKS: i16 = 21;
const POLICY_VIOLATION: i16 = 44;
const OUT_OF_ORDER_SEQUENCE: i16 = 45;
const UNKNOWN_PRODUCER_ID: i16 = 59;
const UNSUPPORTED_COMPRESSION_TYPE: i16 = 76;
const INVALID_RECORD: i16 = 87;

/// A record: timestamp, key, value, headers.
type Rec<'a> = (i64, Option<&'a [u8]>, Option<&'a [u8]>, &'a [(&'a [u8], Option<&'a [u8]>)]);

/// A record as read back: offset, timestamp, key, value, headers.
type Seen = (u64, i64, Option<Vec<u8>>, Option<Vec<u8>>, Vec<(Vec<u8>, Option<Vec<u8>>)>);

/// No producer: Kafka's producer id, epoch and base sequence −1.
const NO_PRODUCER: (i64, i16, i32) = (-1, -1, -1);

// Kafka's attribute bits.
const KAFKA_GZIP: u16 = 1;
const KAFKA_TRANSACTIONAL: u16 = 1 << 4;
const KAFKA_CONTROL: u16 = 1 << 5;

/// A Kafka v2 batch with the header written out field by field from Kafka's format: base offset, length, leader
/// epoch, magic 2, CRC32C over everything after it, then attributes, last offset delta, base and max timestamp,
/// producer id, epoch, base sequence, record count, all big-endian; then `block`.
#[allow(clippy::too_many_arguments)]
fn kafka_batch_raw(
    attributes: u16,
    last_offset_delta: i32,
    base_ts: i64,
    max_ts: i64,
    (producer_id, epoch, sequence): (i64, i16, i32),
    count: i32,
    block: &[u8],
) -> Bytes {
    let mut covered = BytesMut::new();
    covered.put_u16(attributes);
    covered.put_i32(last_offset_delta);
    covered.put_i64(base_ts);
    covered.put_i64(max_ts);
    covered.put_i64(producer_id);
    covered.put_i16(epoch);
    covered.put_i32(sequence);
    covered.put_i32(count);
    covered.put_slice(block);
    let mut out = BytesMut::new();
    out.put_i64(0);
    // Leader epoch, magic and CRC, then what the CRC covers.
    out.put_i32((4 + 1 + 4 + covered.len()) as i32);
    out.put_i32(-1);
    out.put_i8(2);
    out.put_u32(crc32c::crc32c(&covered));
    out.put_slice(&covered);
    out.freeze()
}

/// A Kafka v2 batch of `records`, its block compressed with gzip when `gzip`. The records are encoded by
/// `lotse-record`, whose records are Kafka's v2 records byte for byte.
fn kafka_batch(records: &[Rec<'_>], producer: (i64, i16, i32), attributes: u16, gzip: bool) -> Bytes {
    use lotse_record::{Attributes, BatchBuilder, BatchOptions, Compression};
    let compression = if gzip { Compression::Gzip } else { Compression::None };
    let mut b = BatchBuilder::new(BatchOptions {
        attributes: Attributes { compression, ..Attributes::DATA },
        ..Default::default()
    });
    for (ts, key, value, headers) in records {
        b.push(*ts, *key, *value, headers);
    }
    let lotse = b.finish().unwrap();
    let block = &lotse[lotse_record::HEADER_LEN..];
    let base_ts = records[0].0;
    let max_ts = records.iter().map(|r| r.0).max().unwrap();
    let n = records.len() as i32;
    let codec = if gzip { KAFKA_GZIP } else { 0 };
    kafka_batch_raw(attributes | codec, n - 1, base_ts, max_ts, producer, n, block)
}

/// One record, value `value`, at time 1000.
fn one(value: &[u8]) -> Bytes {
    kafka_batch(&[(1000, None, Some(value), &[])], NO_PRODUCER, 0, false)
}

/// A produce of `batch` to partition `partition` of `topic`, by name.
fn produce_to(topic: &str, partition: i32, batch: Option<Bytes>, acks: i16, timeout_ms: i32) -> ProduceRequest {
    ProduceRequest {
        transactional_id: None,
        acks,
        timeout_ms,
        topic_data: vec![TopicProduceData {
            name: topic.into(),
            partition_data: vec![PartitionProduceData { index: partition, records: batch, ..Default::default() }],
            ..Default::default()
        }],
        ..Default::default()
    }
}

/// Sends a produce at `version` and reads its answer.
async fn produce(conn: &SimConn, correlation_id: i32, version: i16, req: &ProduceRequest) -> ProduceResponse {
    send(conn, 0, version, correlation_id, 9, req).await;
    answer(conn, correlation_id, version, version >= 9).await
}

/// The answer of the one partition a produce named.
fn only(r: &ProduceResponse) -> &PartitionProduceResponse {
    assert_eq!(r.responses.len(), 1, "{r:?}");
    assert_eq!(r.responses[0].partition_responses.len(), 1, "{r:?}");
    &r.responses[0].partition_responses[0]
}

/// Every data record of partition `partition` of `stream`, as a native client reads it.
async fn native_records(c: &Client<SimRuntime>, stream: &str, partition: u32) -> Vec<lotse_record::Record> {
    let fetched = c.fetch(stream, partition, 0, Duration::from_millis(100)).await.expect("the stream reads");
    let mut out = Vec::new();
    let mut buf = fetched.records;
    while !buf.is_empty() {
        let (b, rest) = Batch::parse(&buf).expect("a stored batch parses");
        if b.attributes().kind == lotse_record::BatchKind::Data && !b.attributes().control {
            out.extend(b.records().expect("its records read"));
        }
        buf = rest;
    }
    out
}

/// Node 1 on `host` (whose disk it keeps across restarts), of `versions`, with a Kafka listener for the default
/// tenant, once it leads its groups.
async fn node_at(rt: &SimRuntime, host: &SimRuntime, versions: lotse_server::version::Versions) -> Node<SimRuntime> {
    rt.net().verify_peers(true);
    let config = NodeConfig { versions, ..config_with(vec![listener(lotse_server::DEFAULT_TENANT)]) };
    let node = Node::start(host.clone(), config, |_| Nothing).await.unwrap();
    rt.sleep(TICK * 50).await;
    node
}

/// One node for the default tenant with stream `orders` (one partition), and a native client as alice.
async fn with_orders(rt: &SimRuntime) -> (Node<SimRuntime>, Client<SimRuntime>) {
    let node = node(rt, lotse_server::DEFAULT_TENANT).await;
    let root = native(rt, "admin", "alice", "alice-pw", lotse_server::DEFAULT_TENANT);
    root.create_stream("orders", 1, 1).await.unwrap();
    rt.sleep(TICK * 20).await;
    (node, root)
}

#[test]
fn a_kafka_produce_is_read_by_a_native_client() {
    lotse_sim::check_few_seeds(3, |seed| {
        Sim::new(seed).run(|rt| async move {
            let (node, root) = with_orders(&rt).await;
            let conn = kafka_as(&rt, "c1", KAFKA_ADDR, "alice", "alice-pw").await;
            let first: [Rec<'_>; 2] = [
                (1_700_000_000_000, Some(b"k1"), Some(b"v1"), &[(b"h1", Some(b"x")), (b"h2", None)]),
                (1_700_000_000_005, None, Some(b"v2"), &[]),
            ];
            // The oldest version Lotse answers, by name.
            let r = produce(
                &conn,
                4,
                3,
                &produce_to("orders", 0, Some(kafka_batch(&first, NO_PRODUCER, 0, false)), -1, 5000),
            )
            .await;
            let p = only(&r);
            assert_eq!(r.responses[0].name, "orders");
            assert_eq!((p.index, p.error_code, p.log_append_time_ms), (0, 0, -1), "{p:?}");
            // Kafka's offsets are Lotse's: the log's first entry is the leader's, so data starts after it.
            let base = p.base_offset;
            assert!(base >= 0, "{p:?}");

            // The newest, by topic id.
            let resource_id = root.metadata(&["orders"]).await.unwrap().resources[0].resource_id;
            let second: [Rec<'_>; 1] = [(1_700_000_000_002, Some(b"k3"), None, &[(b"h3", Some(b""))])];
            let mut req = produce_to("", 0, Some(kafka_batch(&second, NO_PRODUCER, 0, false)), 1, 5000);
            req.topic_data[0].topic_id = topic_id_of(resource_id);
            let r = produce(&conn, 5, 13, &req).await;
            let p = only(&r);
            assert_eq!(r.responses[0].topic_id, topic_id_of(resource_id), "the topic named as asked");
            assert_eq!(
                (p.error_code, p.base_offset, p.log_append_time_ms, p.log_start_offset),
                (0, base + 2, -1, 0),
                "{p:?}"
            );
            assert_eq!(r.throttle_time_ms, 0);

            let records = native_records(&root, "orders", 0).await;
            let got: Vec<Seen> = records
                .iter()
                .map(|r| {
                    let headers =
                        r.headers.iter().map(|h| (h.key.to_vec(), h.value.as_ref().map(|v| v.to_vec()))).collect();
                    (
                        r.offset,
                        r.timestamp,
                        r.key.as_ref().map(|k| k.to_vec()),
                        r.value.as_ref().map(|v| v.to_vec()),
                        headers,
                    )
                })
                .collect();
            let want: Vec<Seen> = first
                .iter()
                .chain(second.iter())
                .enumerate()
                .map(|(i, (ts, k, v, h))| {
                    let headers = h.iter().map(|(hk, hv)| (hk.to_vec(), hv.map(|x| x.to_vec()))).collect();
                    (base as u64 + i as u64, *ts, k.map(|x| x.to_vec()), v.map(|x| x.to_vec()), headers)
                })
                .collect();
            assert_eq!(got, want, "keys, values, headers and timestamps as the Kafka producer wrote them");
            stop(node).await;
        })
    });
}

#[test]
fn acks_0_gets_no_answer_and_the_next_request_does() {
    lotse_sim::check_few_seeds(3, |seed| {
        Sim::new(seed).run(|rt| async move {
            let (node, root) = with_orders(&rt).await;
            let conn = kafka_as(&rt, "c1", KAFKA_ADDR, "alice", "alice-pw").await;
            send(&conn, 0, 9, 7, 9, &produce_to("orders", 0, Some(one(b"fire and forget")), 0, 5000)).await;
            // The only answer that comes is the Metadata's.
            let m = metadata(&conn, 8, 12, Some(&["orders"]), false).await;
            assert_eq!(topic(&m, "orders").error_code, 0);
            assert!(!closed(&rt, &conn).await, "nothing else comes, and the connection stays open");
            // The produce was served all the same.
            let records = native_records(&root, "orders", 0).await;
            assert_eq!(records.len(), 1);
            assert_eq!(records[0].value.as_deref(), Some(&b"fire and forget"[..]));
            // A refused one closes the connection, as Kafka's broker does, so the client asks for metadata
            // at once: the answers before it still arrive, nothing after it.
            send(&conn, 3, 12, 9, 9, &metadata_request()).await;
            send(&conn, 0, 9, 10, 9, &produce_to("missing", 0, Some(one(b"x")), 0, 5000)).await;
            send(&conn, 3, 12, 11, 9, &metadata_request()).await;
            let _: MetadataResponse = answer(&conn, 9, 12, true).await;
            assert!(closed(&rt, &conn).await, "a refused acks=0 produce closes the connection");
            stop(node).await;
        })
    });
}

#[test]
fn acks_1_is_served_as_all_and_other_acks_are_refused() {
    lotse_sim::check_few_seeds(2, |seed| {
        Sim::new(seed).run(|rt| async move {
            let (node, root) = with_orders(&rt).await;
            let conn = kafka_as(&rt, "c1", KAFKA_ADDR, "alice", "alice-pw").await;
            let r = produce(&conn, 4, 9, &produce_to("orders", 0, Some(one(b"a")), 1, 5000)).await;
            assert_eq!(only(&r).error_code, 0);
            let r = produce(&conn, 5, 9, &produce_to("orders", 0, Some(one(b"b")), 2, 5000)).await;
            assert_eq!(only(&r).error_code, INVALID_REQUIRED_ACKS);
            assert_eq!(native_records(&root, "orders", 0).await.len(), 1, "the refused one is not written");
            stop(node).await;
        })
    });
}

/// Kafka's `InitProducerId` at version 4 (flexible): `transactional_id`, and the id and epoch the client holds
/// (-1 for none).
async fn init_producer_id(
    conn: &SimConn,
    correlation_id: i32,
    transactional_id: Option<&str>,
    held: (i64, i16),
) -> InitProducerIdResponse {
    let req = InitProducerIdRequest {
        transactional_id: transactional_id.map(str::to_string),
        transaction_timeout_ms: 60_000,
        producer_id: held.0,
        producer_epoch: held.1,
        ..Default::default()
    };
    send(conn, 22, 4, correlation_id, 2, &req).await;
    answer(conn, correlation_id, 4, true).await
}

#[test]
fn an_idempotent_retry_lands_once() {
    lotse_sim::check_few_seeds(3, |seed| {
        Sim::new(seed).run(|rt| async move {
            let (node, root) = with_orders(&rt).await;
            let conn = kafka_as(&rt, "c1", KAFKA_ADDR, "alice", "alice-pw").await;
            // An idempotent Kafka producer (the Java client's default) asks for its id first.
            let init = init_producer_id(&conn, 3, None, (-1, -1)).await;
            assert_eq!(init.error_code, 0, "{init:?}");
            assert!(init.producer_id > 0, "a producer id Lotse handed out: {init:?}");
            assert_eq!(init.producer_epoch, 0);
            let producer = (init.producer_id, init.producer_epoch, 0);
            let records: [Rec<'_>; 2] = [(1000, None, Some(b"a"), &[]), (1001, None, Some(b"b"), &[])];
            let batch = kafka_batch(&records, producer, 0, false);
            let first = produce(&conn, 4, 9, &produce_to("orders", 0, Some(batch.clone()), -1, 5000)).await;
            // The client did not hear the answer and sends the same batch again.
            let again = produce(&conn, 5, 9, &produce_to("orders", 0, Some(batch), -1, 5000)).await;
            assert_eq!(only(&first).error_code, 0);
            assert_eq!(only(&again).error_code, 0, "a duplicate is answered as Kafka answers it: success");
            assert_eq!(only(&again).base_offset, only(&first).base_offset, "with the offset of the batch written");
            assert_eq!(native_records(&root, "orders", 0).await.len(), 2, "written once");
            // A gap in the sequence is refused.
            let gap = kafka_batch(&[(1002, None, Some(b"c"), &[])], (init.producer_id, 0, 5), 0, false);
            let r = produce(&conn, 6, 9, &produce_to("orders", 0, Some(gap), -1, 5000)).await;
            assert_eq!(only(&r).error_code, OUT_OF_ORDER_SEQUENCE);
            // A client that asks again with the id it holds (KIP-360) gets an id to go on with, a fresh one.
            let bumped = init_producer_id(&conn, 7, None, (init.producer_id, init.producer_epoch)).await;
            assert_eq!(bumped.error_code, 0, "{bumped:?}");
            assert!(bumped.producer_id > 0 && bumped.producer_id != init.producer_id, "{bumped:?}");
            let next =
                kafka_batch(&[(1003, None, Some(b"d"), &[])], (bumped.producer_id, bumped.producer_epoch, 0), 0, false);
            let r = produce(&conn, 8, 9, &produce_to("orders", 0, Some(next), -1, 5000)).await;
            assert_eq!(only(&r).error_code, 0, "{r:?}");
            stop(node).await;
        })
    });
}

#[test]
fn any_node_hands_out_producer_ids() {
    lotse_sim::check_few_seeds(2, |seed| {
        Sim::new(seed).run(|rt| async move {
            let nodes = cluster(&rt, |_| Default::default()).await;
            // A node that does not lead the coordinator group (2) asks its leader.
            let leader = nodes.iter().find_map(|(id, n)| {
                n.handle().status(2).is_some_and(|s| s.role == lotse_raft::Role::Leader).then_some(*id)
            });
            let other = (1..=NODES).find(|n| Some(*n) != leader).unwrap();
            let conn = kafka_as(&rt, "c1", &format!("n{other}:9092"), "alice", "alice-pw").await;
            let init = init_producer_id(&conn, 4, None, (-1, -1)).await;
            assert_eq!(init.error_code, 0, "node {other}, coordinator leader {leader:?}: {init:?}");
            assert!(init.producer_id > 0);
            stop_all(nodes).await;
        })
    });
}

#[test]
fn a_transactional_init_producer_id_waits_for_transactions() {
    lotse_sim::check_few_seeds(2, |seed| {
        Sim::new(seed).run(|rt| async move {
            let (node, _root) = with_orders(&rt).await;
            let conn = kafka_as(&rt, "c1", KAFKA_ADDR, "alice", "alice-pw").await;
            let init = init_producer_id(&conn, 4, Some("payments-tx"), (-1, -1)).await;
            assert_eq!(init.error_code, COORDINATOR_NOT_AVAILABLE, "retriable until transactions arrive: {init:?}");
            assert_eq!((init.producer_id, init.producer_epoch), (-1, -1));
            // The connection goes on.
            let m = metadata(&conn, 5, 12, Some(&["orders"]), false).await;
            assert_eq!(topic(&m, "orders").error_code, 0);
            stop(node).await;
        })
    });
}

#[test]
fn producer_id_zero_is_refused() {
    lotse_sim::check_few_seeds(2, |seed| {
        Sim::new(seed).run(|rt| async move {
            let (node, root) = with_orders(&rt).await;
            let conn = kafka_as(&rt, "c1", KAFKA_ADDR, "alice", "alice-pw").await;
            let batch = kafka_batch(&[(1000, None, Some(b"a"), &[])], (0, 0, 0), 0, false);
            let r = produce(&conn, 4, 9, &produce_to("orders", 0, Some(batch), -1, 5000)).await;
            assert_eq!(only(&r).error_code, UNKNOWN_PRODUCER_ID, "never stored as a batch without a producer");
            assert!(native_records(&root, "orders", 0).await.is_empty());
            stop(node).await;
        })
    });
}

#[test]
fn batches_kafka_refuses_are_refused_with_kafka_s_codes() {
    lotse_sim::check_few_seeds(2, |seed| {
        Sim::new(seed).run(|rt| async move {
            let (node, root) = with_orders(&rt).await;
            let conn = kafka_as(&rt, "c1", KAFKA_ADDR, "alice", "alice-pw").await;
            let good = one(b"a");
            let mut bad_crc = good.to_vec();
            *bad_crc.last_mut().unwrap() ^= 1;
            // The block of a one-record batch, for headers that do not fit it.
            let block = &good[61..];
            let two = [good.to_vec(), good.to_vec()].concat();
            // Magic 1, the format before Kafka 0.11, which Kafka 4 no longer takes.
            let mut magic_1 = good.to_vec();
            magic_1[16] = 1;
            let cases: [(&str, Option<Bytes>, i16); 10] = [
                ("an old batch format", Some(magic_1.into()), INVALID_RECORD),
                ("no records", None, INVALID_RECORD),
                ("empty records", Some(Bytes::new()), INVALID_RECORD),
                ("two batches", Some(two.into()), INVALID_RECORD),
                (
                    "a control batch",
                    Some(kafka_batch(
                        &[(1, None, Some(b"m"), &[])],
                        (7, 0, 0),
                        KAFKA_CONTROL | KAFKA_TRANSACTIONAL,
                        false,
                    )),
                    INVALID_RECORD,
                ),
                (
                    "transactional without a producer",
                    Some(kafka_batch(&[(1, None, Some(b"t"), &[])], NO_PRODUCER, KAFKA_TRANSACTIONAL, false)),
                    INVALID_RECORD,
                ),
                ("no records in the batch", Some(kafka_batch_raw(0, -1, 1, 1, NO_PRODUCER, 0, &[])), INVALID_RECORD),
                ("a bad CRC", Some(bad_crc.into()), CORRUPT_MESSAGE),
                (
                    "a count its records do not have",
                    Some(kafka_batch_raw(0, 1, 1000, 1000, NO_PRODUCER, 2, block)),
                    CORRUPT_MESSAGE,
                ),
                (
                    "an unknown codec",
                    Some(kafka_batch_raw(7, 0, 1000, 1000, NO_PRODUCER, 1, block)),
                    UNSUPPORTED_COMPRESSION_TYPE,
                ),
            ];
            for (i, (what, batch, code)) in cases.into_iter().enumerate() {
                let r = produce(&conn, 10 + i as i32, 9, &produce_to("orders", 0, batch, -1, 5000)).await;
                assert_eq!(only(&r).error_code, code, "{what}: {r:?}");
                assert!(only(&r).error_message.is_some(), "{what}: the answer says why");
            }
            assert!(native_records(&root, "orders", 0).await.is_empty(), "none of them is stored");
            // A partition the topic does not have, and a topic that does not exist.
            let r = produce(&conn, 30, 9, &produce_to("orders", 1, Some(one(b"a")), -1, 5000)).await;
            assert_eq!(only(&r).error_code, UNKNOWN_TOPIC_OR_PARTITION);
            let r = produce(&conn, 31, 9, &produce_to("nowhere", 0, Some(one(b"a")), -1, 5000)).await;
            assert_eq!(only(&r).error_code, UNKNOWN_TOPIC_OR_PARTITION);
            let mut by_id = produce_to("", 0, Some(one(b"a")), -1, 5000);
            by_id.topic_data[0].topic_id = [0x42; 16];
            let r = produce(&conn, 32, 13, &by_id).await;
            assert_eq!(only(&r).error_code, UNKNOWN_TOPIC_ID);
            stop(node).await;
        })
    });
}

#[test]
fn gzip_below_0_5_is_refused_and_from_0_5_stored() {
    lotse_sim::check_few_seeds(2, |seed| {
        Sim::new(seed).run(|rt| async move {
            use lotse_proto::cluster_version::of;
            let old = lotse_server::version::Versions { release: "0.4.2".into(), oldest: of(0, 3), newest: of(0, 4) };
            let host = rt.node("n1").with_identity(Some(PeerIdentity::Node(1)));
            let node = node_at(&rt, &host, old).await;
            let root = native(&rt, "admin", "alice", "alice-pw", lotse_server::DEFAULT_TENANT);
            cluster_version_is(&rt, &root, of(0, 4)).await;
            root.create_stream("orders", 1, 1).await.unwrap();
            rt.sleep(TICK * 20).await;
            let gzipped = kafka_batch(&[(1000, Some(b"k"), Some(b"zipped"), &[])], NO_PRODUCER, 0, true);
            let conn = kafka_as(&rt, "c1", KAFKA_ADDR, "alice", "alice-pw").await;
            let r = produce(&conn, 4, 9, &produce_to("orders", 0, Some(gzipped.clone()), -1, 5000)).await;
            assert_eq!(only(&r).error_code, UNSUPPORTED_COMPRESSION_TYPE, "a 0.4 node could not read it");
            // A native client's gzip batch is not taken either.
            let mut b = lotse_record::BatchBuilder::new(lotse_record::BatchOptions {
                attributes: lotse_record::Attributes {
                    compression: lotse_record::Compression::Gzip,
                    ..lotse_record::Attributes::DATA
                },
                ..Default::default()
            });
            b.push(1000, None, Some(b"native"), &[]);
            match root.produce("orders", 0, b.finish().unwrap()).await {
                Err(lotse_client::ClientError::Broker { code: lotse_proto::ErrorCode::CORRUPT_BATCH, message }) => {
                    assert!(message.is_some_and(|m| m.contains("0.5")), "the refusal says from when");
                }
                other => panic!("a gzip batch below 0.5: {other:?}"),
            }
            assert!(native_records(&root, "orders", 0).await.is_empty());
            stop(node).await;

            // The same disk with this release, and the cluster version raised.
            let node = node_at(&rt, &host, Default::default()).await;
            let raise = lotse_proto::AlterUpgradeRequest { cluster_version: Some(of(0, 5)), ..Default::default() };
            let mut raised = false;
            for _ in 0..100 {
                if root.alter_upgrade(raise).await.is_ok() {
                    raised = true;
                    break;
                }
                rt.sleep(TICK * 10).await;
            }
            assert!(raised, "the cluster version was raised to 0.5");
            cluster_version_is(&rt, &root, of(0, 5)).await;
            let conn = kafka_as(&rt, "c2", KAFKA_ADDR, "alice", "alice-pw").await;
            let r = produce(&conn, 4, 9, &produce_to("orders", 0, Some(gzipped), -1, 5000)).await;
            assert_eq!(only(&r).error_code, 0, "{r:?}");
            // And a native client's gzip batch now too.
            let mut b = lotse_record::BatchBuilder::new(lotse_record::BatchOptions {
                attributes: lotse_record::Attributes {
                    compression: lotse_record::Compression::Gzip,
                    ..lotse_record::Attributes::DATA
                },
                ..Default::default()
            });
            b.push(1001, None, Some(b"native"), &[]);
            root.produce("orders", 0, b.finish().unwrap()).await.expect("taken from 0.5");
            let fetched = root.fetch("orders", 0, 0, Duration::from_millis(100)).await.unwrap();
            let mut buf = fetched.records;
            let mut stored = Vec::new();
            while !buf.is_empty() {
                let (b, rest) = Batch::parse(&buf).unwrap();
                if b.attributes().kind == lotse_record::BatchKind::Data && !b.attributes().control {
                    stored.push((b.attributes().compression, b.records().unwrap()));
                }
                buf = rest;
            }
            assert_eq!(stored.len(), 2);
            assert!(stored.iter().all(|(c, _)| *c == lotse_record::Compression::Gzip), "stored as they came");
            assert_eq!(stored[0].1[0].value.as_deref(), Some(&b"zipped"[..]));
            assert_eq!(stored[1].1[0].value.as_deref(), Some(&b"native"[..]));
            stop(node).await;
        })
    });
}

#[test]
fn a_produce_without_the_producer_role_is_refused_with_29() {
    lotse_sim::check_few_seeds(2, |seed| {
        Sim::new(seed).run(|rt| async move {
            let (node, root) = with_orders(&rt).await;
            audit_on(&rt, &root).await;
            let tenant = lotse_server::DEFAULT_TENANT;
            root.create_stream("open", 1, 1).await.unwrap();
            let open_to_bob = RoleBindingData { prefix: "open".into(), ..user_binding("bob", role::PRODUCER, tenant) };
            root.alter_role_bindings(vec![user_binding("bob", role::VIEWER, tenant), open_to_bob], Vec::new())
                .await
                .unwrap();
            rt.sleep(TICK * 20).await;
            let bob = kafka_as(&rt, "c1", KAFKA_ADDR, "bob", "bob-pw").await;
            // Bob sees orders but may not write it; open he may write. One request, two answers.
            let mut req = produce_to("orders", 0, Some(one(b"no")), -1, 5000);
            req.topic_data.push(produce_to("open", 0, Some(one(b"yes")), -1, 5000).topic_data.remove(0));
            let r = produce(&bob, 4, 9, &req).await;
            let codes: Vec<(String, i16)> =
                r.responses.iter().map(|t| (t.name.clone(), t.partition_responses[0].error_code)).collect();
            assert_eq!(codes, vec![("orders".to_string(), TOPIC_AUTHORIZATION_FAILED), ("open".to_string(), 0)]);
            assert!(native_records(&root, "orders", 0).await.is_empty());
            assert_eq!(native_records(&root, "open", 0).await.len(), 1);
            // Carol has no role at all: the topic is unknown to her.
            let carol = kafka_as(&rt, "c2", KAFKA_ADDR, "carol", "carol-pw").await;
            let r = produce(&carol, 4, 9, &produce_to("orders", 0, Some(one(b"no")), -1, 5000)).await;
            assert_eq!(only(&r).error_code, UNKNOWN_TOPIC_OR_PARTITION);
            // The refusal is in the audit log, with who asked and from where.
            let denied = |log: &[lotse_proto::AuditRecord]| {
                log.iter().any(|r| {
                    r.kind == "denied" && r.principal == "user:bob" && r.action == "Produce" && r.peer.starts_with("c1")
                })
            };
            let mut log = Vec::new();
            for _ in 0..300 {
                log = audit_log(&root).await;
                if denied(&log) {
                    break;
                }
                rt.sleep(TICK * 10).await;
            }
            assert!(denied(&log), "{log:?}");
            stop(node).await;
        })
    });
}

#[test]
fn a_full_quota_answers_44_and_a_throttled_one_carries_throttle_time() {
    lotse_sim::check_few_seeds(2, |seed| {
        Sim::new(seed).run(|rt| async move {
            let (node, root) = with_orders(&rt).await;
            let conn = kafka_as(&rt, "c1", KAFKA_ADDR, "alice", "alice-pw").await;
            let r = produce(&conn, 4, 9, &produce_to("orders", 0, Some(one(b"some data first")), -1, 5000)).await;
            assert_eq!(only(&r).error_code, 0);
            root.alter_quota(lotse_server::DEFAULT_TENANT, "", Some(1)).await.unwrap();
            // The metadata leader counts usage every 10 s.
            let mut code = 0;
            for id in 5..100 {
                let r = produce(&conn, id, 9, &produce_to("orders", 0, Some(one(b"more")), -1, 5000)).await;
                code = only(&r).error_code;
                if code != 0 {
                    assert!(only(&r).error_message.is_some());
                    break;
                }
                rt.sleep(Duration::from_millis(500)).await;
            }
            assert_eq!(code, POLICY_VIOLATION, "a full storage limit");
            root.alter_quota(lotse_server::DEFAULT_TENANT, "", None).await.unwrap();

            // 1 KB/s in: a few batches of 2 KB go over it.
            root.alter_rate(lotse_server::DEFAULT_TENANT, None, Some(1000), None).await.unwrap();
            rt.sleep(TICK * 20).await;
            let big = vec![b'x'; 2000];
            let mut throttled = 0;
            for id in 200..260 {
                let r = produce(&conn, id, 9, &produce_to("orders", 0, Some(one(&big)), -1, 5000)).await;
                if only(&r).error_code == 0 && r.throttle_time_ms > 0 {
                    throttled = r.throttle_time_ms;
                    break;
                }
                rt.sleep(TICK * 10).await;
            }
            assert!(throttled > 0, "an answer over the rate says how long to pause");
            stop(node).await;
        })
    });
}

#[test]
fn a_produce_to_a_node_that_does_not_lead_names_the_leader() {
    lotse_sim::check_few_seeds(2, |seed| {
        Sim::new(seed).run(|rt| async move {
            let nodes = cluster(&rt, |_| Default::default()).await;
            let root = cluster_admin(&rt);
            cluster_version_is(&rt, &root, lotse_proto::cluster_version::of(0, 5)).await;
            let g = placed_stream(&rt, &root, &nodes, "far", &[2]).await;
            let conn = kafka_as(&rt, "c1", "n1:9092", "alice", "alice-pw").await;
            // Leader reports arrive every few seconds (ADR 0151).
            let mut got = None;
            for id in 4..100 {
                let r = produce(&conn, id, 10, &produce_to("far", 0, Some(one(b"a")), -1, 5000)).await;
                let p = only(&r).clone();
                assert_eq!(p.error_code, NOT_LEADER_OR_FOLLOWER, "{p:?}");
                if p.current_leader.leader_id == 2 {
                    got = Some(r);
                    break;
                }
                rt.sleep(TICK * 20).await;
            }
            let r = got.expect("the answer names the leader");
            let (_, term) = leader_of(&nodes, &[2], g).unwrap();
            assert_eq!(only(&r).current_leader.leader_epoch, term as i32, "the leader epoch is the Raft term");
            let endpoints: Vec<(i32, String, i32)> =
                r.node_endpoints.iter().map(|e| (e.node_id, e.host.clone(), e.port)).collect();
            assert_eq!(endpoints, vec![(2, "n2".to_string(), 9092)], "where the leader is, as its listener advertises");
            // Before version 10 the answer has no place for either.
            let r = produce(&conn, 200, 9, &produce_to("far", 0, Some(one(b"a")), -1, 5000)).await;
            assert_eq!(only(&r).error_code, NOT_LEADER_OR_FOLLOWER);
            assert!(r.node_endpoints.is_empty());
            stop_all(nodes).await;
        })
    });
}

#[test]
fn a_produce_waiting_for_its_timeout_is_answered_before_a_later_request() {
    lotse_sim::check_few_seeds(2, |seed| {
        Sim::new(seed).run(|rt| async move {
            let nodes = cluster(&rt, |_| Default::default()).await;
            let root = cluster_admin(&rt);
            cluster_version_is(&rt, &root, lotse_proto::cluster_version::of(0, 5)).await;
            let g = placed_stream(&rt, &root, &nodes, "pair", &[1, 2]).await;
            let (leader, _) = leader_of(&nodes, &[1, 2], g).expect("one of the two leads");
            let other = if leader == 1 { 2 } else { 1 };
            let conn = kafka_as(&rt, "c1", &format!("n{leader}:9092"), "alice", "alice-pw").await;
            // Without its other voter the leader cannot commit: the produce waits for its timeout.
            rt.net().isolate(&format!("n{other}"));
            let started = rt.now();
            send(&conn, 0, 9, 8, 9, &produce_to("pair", 0, Some(one(b"a")), -1, 1500)).await;
            send(&conn, 3, 12, 9, 9, &metadata_request()).await;
            let r: ProduceResponse = answer(&conn, 8, 9, true).await;
            assert_eq!(only(&r).error_code, REQUEST_TIMED_OUT, "{r:?}");
            assert!(rt.now() - started >= Duration::from_millis(1400), "it waited for its timeout");
            let _: MetadataResponse = answer(&conn, 9, 12, true).await;
            stop_all(nodes).await;
        })
    });
}
