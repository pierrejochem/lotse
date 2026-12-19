//! Kafka clients against a node: listeners bound to a tenant, the connection task that answers `ApiVersions`
//! and SASL itself, and the requests it hands to the main loop.
//!
//! Requests here are written byte by byte as a Kafka client writes them, with the codecs of `lotse-kafka`, and
//! every expectation is Kafka's own: version ranges from Kafka 4.4.0's message definitions, error numbers from
//! Kafka's protocol.

use std::collections::BTreeMap;
use std::time::Duration;

use bytes::{BufMut, Bytes, BytesMut};
use lotse_auth::scram::{ScramCredential, ScramHash};
use lotse_client::{Client, ClientConfig, Credentials};
use lotse_kafka::messages::fetch_request::{FetchPartition, FetchTopic};
use lotse_kafka::messages::fetch_response::PartitionData;
use lotse_kafka::messages::list_offsets_request::{ListOffsetsPartition, ListOffsetsTopic};
use lotse_kafka::messages::metadata_request::MetadataRequestTopic;
use lotse_kafka::messages::offset_for_leader_epoch_request::{OffsetForLeaderPartition, OffsetForLeaderTopic};
use lotse_kafka::messages::produce_request::{PartitionProduceData, TopicProduceData};
use lotse_kafka::messages::produce_response::PartitionProduceResponse;
use lotse_kafka::messages::{
    ApiVersionsRequest, ApiVersionsResponse, DescribeClusterRequest, DescribeClusterResponse, FetchRequest,
    FetchResponse, InitProducerIdRequest, InitProducerIdResponse, ListOffsetsRequest, ListOffsetsResponse,
    MetadataRequest, MetadataResponse, OffsetForLeaderEpochRequest, OffsetForLeaderEpochResponse, ProduceRequest,
    ProduceResponse, SaslAuthenticateRequest, SaslAuthenticateResponse, SaslHandshakeRequest, SaslHandshakeResponse,
};
use lotse_kafka::testing;
use lotse_kafka::wire::{Decode, Encode};
use lotse_log::LogConfig;
use lotse_proto::{RoleBindingData, role, subject_kind};
use lotse_raft::NodeId;
use lotse_record::Batch;
use lotse_rt::{Clock, Conn, Link, Net, PeerIdentity, Spawn};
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
const UNSUPPORTED_ENDPOINT_TYPE: i16 = 115;
const UNSUPPORTED_SASL_MECHANISM: i16 = 33;
const UNSUPPORTED_VERSION: i16 = 35;
const SASL_AUTHENTICATION_FAILED: i16 = 58;

fn auth() -> AuthConfig {
    let mut users = BTreeMap::new();
    users.insert("alice".to_string(), ScramCredential::new(ScramHash::Sha512, "alice-pw", b"salt-of-alice", 4096));
    users.insert("bob".to_string(), ScramCredential::new(ScramHash::Sha512, "bob-pw", b"salt-of-bob", 4096));
    users.insert("carol".to_string(), ScramCredential::new(ScramHash::Sha512, "carol-pw", b"salt-of-carol", 4096));
    users.insert("dave".to_string(), ScramCredential::new(ScramHash::Sha512, "dave-pw", b"salt-of-dave", 4096));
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
        max_batch_bytes: lotse_server::DEFAULT_MAX_BATCH_BYTES,
        kafka: Some(KafkaConfig { port: None, listeners, share_defaults: Default::default() }),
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
    conn.send(testing::encode_request(api_key, version, correlation_id, version >= flexible_from, body)).await.unwrap();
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
    let frame = conn.recv().await.unwrap().expect("an answer, not a closed connection");
    testing::decode_answer(frame, correlation_id, version, tagged)
        .expect("the answer names the request and reads whole")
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
    testing::sign_in(conn, user, password, "fixed-client-nonce").await.expect("SCRAM-SHA-512 is offered and answered")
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
fn before_sign_in_a_frame_over_512_kib_closes_the_connection() {
    lotse_sim::check_few_seeds(2, |seed| {
        Sim::new(seed).run(|rt| async move {
            let node = node(&rt, lotse_server::DEFAULT_TENANT).await;
            // ApiVersions v0 has no body, and bytes after a request are not read: a frame of any size.
            let padded = |len: usize| {
                let header_len = 2 + 2 + 4 + 2 + 4;
                vec![0u8; len - header_len]
            };
            let conn = connect(&rt, "c1").await;
            send_raw(&conn, 18, 0, 1, false, &padded(512 * 1024)).await;
            let got: ApiVersionsResponse = answer(&conn, 1, 0, false).await;
            assert_eq!(got.error_code, 0, "512 KiB is what Kafka reads before sign-in");
            send_raw(&conn, 18, 0, 2, false, &padded(512 * 1024 + 1)).await;
            assert!(closed(&rt, &conn).await, "a longer frame before sign-in closes the connection, as in Kafka");

            // Signed in, the frame limit is the node's.
            let conn = kafka_as(&rt, "c2", KAFKA_ADDR, "alice", "alice-pw").await;
            send_raw(&conn, 18, 0, 3, false, &padded(4 << 20)).await;
            let got: ApiVersionsResponse = answer(&conn, 3, 0, false).await;
            assert_eq!(got.error_code, 0);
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
            assert_eq!(
                hs.mechanisms,
                ["SCRAM-SHA-512", "SCRAM-SHA-256", "PLAIN"].map(String::from).to_vec(),
                "SCRAM and PLAIN, over TLS: OAUTHBEARER is not set up"
            );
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

/// Signs in on `conn` with SCRAM-SHA-256 (ADR 0157).
async fn scram_256(conn: &SimConn, user: &str, password: &str) -> SaslAuthenticateResponse {
    testing::sign_in_with(conn, ScramHash::Sha256, user, password, "fixed-client-nonce")
        .await
        .expect("SCRAM-SHA-256 is offered and answered")
}

/// What a SCRAM-SHA-256 sign-in that fails answers: the code, the message, and whether the connection closed.
async fn refused_256(rt: &SimRuntime, host: &str, user: &str, password: &str) -> (i16, Option<String>, bool) {
    let conn = connect(rt, host).await;
    let r = scram_256(&conn, user, password).await;
    (r.error_code, r.error_message, closed(rt, &conn).await)
}

/// Raises a node of this release to cluster version 0.5.
async fn raise_to_0_5(rt: &SimRuntime, root: &Client<SimRuntime>) {
    use lotse_proto::cluster_version::of;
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
    cluster_version_is(rt, root, of(0, 5)).await;
}

#[test]
fn a_kafka_listener_offers_sha512_sha256_plain_and_oauthbearer() {
    lotse_sim::check_few_seeds(2, |seed| {
        Sim::new(seed).run(|rt| async move {
            rt.net().verify_peers(true);
            let host = rt.node("n1").with_identity(Some(PeerIdentity::Node(1)));
            let oidc = lotse_server::OidcConfig::new("https://idp.example", "lotse");
            let config = config_with(vec![listener(lotse_server::DEFAULT_TENANT)]);
            let config = NodeConfig { auth: AuthConfig { oidc: Some(oidc), ..config.auth }, ..config };
            let node = Node::start(host, config, |_| Nothing).await.unwrap();
            rt.sleep(TICK * 50).await;
            // Lotse's own LOTSE-TOKEN is neither named nor chosen, and asking for it closes the connection.
            let conn = connect(&rt, "c1").await;
            let hs = SaslHandshakeRequest { mechanism: "LOTSE-TOKEN".into(), ..Default::default() };
            send(&conn, 17, 1, 1, i16::MAX, &hs).await;
            let hs: SaslHandshakeResponse = answer(&conn, 1, 1, false).await;
            assert_eq!(hs.error_code, UNSUPPORTED_SASL_MECHANISM);
            assert_eq!(
                hs.mechanisms,
                ["SCRAM-SHA-512", "SCRAM-SHA-256", "PLAIN", "OAUTHBEARER"].map(String::from).to_vec(),
                "no LOTSE-TOKEN, which is Lotse's own"
            );
            assert!(closed(&rt, &conn).await);
            // Each one offered is chosen.
            for (i, m) in ["SCRAM-SHA-512", "SCRAM-SHA-256", "PLAIN", "OAUTHBEARER"].into_iter().enumerate() {
                let conn = connect(&rt, &format!("c{}", i + 2)).await;
                send(&conn, 17, 1, 1, i16::MAX, &SaslHandshakeRequest { mechanism: m.into(), ..Default::default() })
                    .await;
                let hs: SaslHandshakeResponse = answer(&conn, 1, 1, false).await;
                assert_eq!(hs.error_code, 0, "{m}");
                assert!(!closed(&rt, &conn).await, "{m}");
            }
            stop(node).await;
        })
    });
}

#[test]
fn a_kafka_client_signs_in_with_scram_sha_256() {
    lotse_sim::check_few_seeds(3, |seed| {
        Sim::new(seed).run(|rt| async move {
            let node = node(&rt, lotse_server::DEFAULT_TENANT).await;
            let root = native(&rt, "admin", "alice", "alice-pw", lotse_server::DEFAULT_TENANT);
            cluster_version_is(&rt, &root, lotse_proto::cluster_version::of(0, 5)).await;
            root.set_user_password("erin", "erin-pw").await.unwrap();
            rt.sleep(TICK * 20).await;

            let conn = connect(&rt, "c1").await;
            let signed = scram_256(&conn, "erin", "erin-pw").await;
            assert_eq!(signed.error_code, 0, "{:?}", signed.error_message);
            let max = i64::try_from(MAX_SESSION.as_millis()).unwrap();
            assert_eq!(signed.session_lifetime_ms, max);
            send(&conn, 3, 12, 4, 9, &metadata_request()).await;
            let _: MetadataResponse = answer(&conn, 4, 12, true).await;
            assert!(!closed(&rt, &conn).await, "signed in, the connection serves requests");

            // The session says how it signed in.
            let sessions = root.node_sessions().await.unwrap();
            let erin: Vec<u8> = sessions
                .iter()
                .filter_map(|(_, r)| r.as_ref().ok())
                .flat_map(|r| &r.sessions)
                .filter(|e| e.name == "erin")
                .map(|e| e.mechanism)
                .collect();
            assert_eq!(erin, vec![lotse_proto::session_mechanism::SCRAM_SHA_256]);

            // And SCRAM-SHA-512 signs the same user in too.
            let conn = connect(&rt, "c2").await;
            assert_eq!(scram(&conn, "erin", "erin-pw").await.error_code, 0);

            // A wrong password fails as with SHA-512.
            let (code, _, closed) = refused_256(&rt, "c3", "erin", "nope").await;
            assert_eq!((code, closed), (SASL_AUTHENTICATION_FAILED, true));

            // The audit log names the mechanism.
            let mut found = false;
            for _ in 0..300 {
                let log = audit_log(&root).await;
                if log.iter().any(|r| {
                    r.kind == "sign_in" && r.principal == "user:erin" && r.mechanism.as_deref() == Some("scram-sha-256")
                }) {
                    found = true;
                    break;
                }
                rt.sleep(TICK * 10).await;
            }
            assert!(found, "the sign-in is audited as SCRAM-SHA-256");
            stop(node).await;
        })
    });
}

/// Asks for SASL PLAIN on `conn` with Kafka's `SaslHandshake` v1: its answer.
async fn plain_handshake(conn: &SimConn) -> SaslHandshakeResponse {
    let hs = SaslHandshakeRequest { mechanism: "PLAIN".into(), ..Default::default() };
    send(conn, 17, 1, 1, i16::MAX, &hs).await;
    answer(conn, 1, 1, false).await
}

/// Sends one `SaslAuthenticate` v2 carrying `bytes`: its answer.
async fn sasl_authenticate(conn: &SimConn, correlation_id: i32, bytes: &[u8]) -> SaslAuthenticateResponse {
    let req = SaslAuthenticateRequest { auth_bytes: Bytes::copy_from_slice(bytes), ..Default::default() };
    send(conn, 36, 2, correlation_id, 2, &req).await;
    answer(conn, correlation_id, 2, true).await
}

/// SASL PLAIN's one message: `authzid NUL user NUL password` (RFC 4616).
fn plain_message(authzid: &str, user: &str, password: &str) -> Vec<u8> {
    format!("{authzid}\0{user}\0{password}").into_bytes()
}

/// Signs in on `conn` with SASL PLAIN (ADR 0157): the handshake must choose it.
async fn plain(conn: &SimConn, authzid: &str, user: &str, password: &str) -> SaslAuthenticateResponse {
    let hs = plain_handshake(conn).await;
    assert_eq!(hs.error_code, 0, "PLAIN is chosen: {:?}", hs.mechanisms);
    sasl_authenticate(conn, 2, &plain_message(authzid, user, password)).await
}

/// What a PLAIN sign-in on a new connection from `host` answers: the code, the message, and whether the
/// connection closed after it.
async fn plain_outcome(
    rt: &SimRuntime,
    host: &str,
    authzid: &str,
    user: &str,
    pw: &str,
) -> (i16, Option<String>, bool) {
    let conn = connect(rt, host).await;
    let r = plain(&conn, authzid, user, pw).await;
    let closed = if r.error_code == 0 { false } else { closed(rt, &conn).await };
    (r.error_code, r.error_message, closed)
}

#[test]
fn plain_signs_in_with_the_scram_password() {
    lotse_sim::check_few_seeds(3, |seed| {
        Sim::new(seed).run(|rt| async move {
            let node = node(&rt, lotse_server::DEFAULT_TENANT).await;
            // A user of the node's file: its SCRAM-SHA-512 credential is what PLAIN checks.
            let conn = connect(&rt, "c1").await;
            let signed = plain(&conn, "", "alice", "alice-pw").await;
            assert_eq!(signed.error_code, 0, "{:?}", signed.error_message);
            let max = i64::try_from(MAX_SESSION.as_millis()).unwrap();
            assert_eq!(signed.session_lifetime_ms, max, "the session lasts what the node allows");
            assert!(signed.auth_bytes.is_empty(), "PLAIN's server sends nothing back");
            send(&conn, 3, 12, 4, 9, &metadata_request()).await;
            let _: MetadataResponse = answer(&conn, 4, 12, true).await;
            assert!(!closed(&rt, &conn).await, "signed in, the connection serves requests");

            // An authorization id naming the user is the user.
            assert_eq!(plain_outcome(&rt, "c2", "alice", "alice", "alice-pw").await.0, 0);

            // A runtime user signs in with the password set through the client.
            let root = native(&rt, "admin", "alice", "alice-pw", lotse_server::DEFAULT_TENANT);
            root.set_user_password("erin", "erin-pw").await.unwrap();
            rt.sleep(TICK * 20).await;
            let erin_conn = connect(&rt, "c3").await;
            assert_eq!(plain(&erin_conn, "", "erin", "erin-pw").await.error_code, 0);

            // The session, open while its connection is, says how it signed in.
            let sessions = root.node_sessions().await.unwrap();
            let erin: Vec<u8> = sessions
                .iter()
                .filter_map(|(_, r)| r.as_ref().ok())
                .flat_map(|r| &r.sessions)
                .filter(|e| e.name == "erin")
                .map(|e| e.mechanism)
                .collect();
            assert_eq!(erin, vec![lotse_proto::session_mechanism::PLAIN]);
            drop(erin_conn);
            stop(node).await;
        })
    });
}

/// Review focus 4 (ADR 0157): PLAIN carries the password itself, so a Kafka listener without TLS neither names it
/// nor takes it, and a PLAIN message sent anyway signs nobody in.
#[test]
fn plain_is_not_offered_or_accepted_on_a_plain_tcp_connection() {
    lotse_sim::check_few_seeds(2, |seed| {
        Sim::new(seed).run(|rt| async move {
            // No peer verification: connections are plain TCP, as on loopback without TLS. A node there cannot
            // require authentication (nodes prove themselves with certificates), but it still signs clients in.
            rt.net().verify_peers(false);
            let host = rt.node("n1");
            let config = config_with(vec![listener(lotse_server::DEFAULT_TENANT)]);
            let config = NodeConfig { auth: AuthConfig { required: false, mtls: false, ..config.auth }, ..config };
            let node = Node::start(host, config, |_| Nothing).await.unwrap();
            rt.sleep(TICK * 50).await;

            let conn = connect(&rt, "c1").await;
            let hs = plain_handshake(&conn).await;
            assert_eq!(hs.error_code, UNSUPPORTED_SASL_MECHANISM, "PLAIN is not chosen without TLS");
            assert_eq!(
                hs.mechanisms,
                ["SCRAM-SHA-512", "SCRAM-SHA-256"].map(String::from).to_vec(),
                "nor named among the mechanisms"
            );
            assert!(closed(&rt, &conn).await, "asking for it closes the connection, as any mechanism not offered");

            // A PLAIN message without a handshake that chose PLAIN signs nobody in.
            let conn = connect(&rt, "c2").await;
            let r = sasl_authenticate(&conn, 1, &plain_message("", "alice", "alice-pw")).await;
            assert_eq!(r.error_code, SASL_AUTHENTICATION_FAILED);
            assert!(closed(&rt, &conn).await);
            // Nor after a handshake that chose another mechanism.
            let conn = connect(&rt, "c3").await;
            let hs = SaslHandshakeRequest { mechanism: "SCRAM-SHA-512".into(), ..Default::default() };
            send(&conn, 17, 1, 1, i16::MAX, &hs).await;
            let hs: SaslHandshakeResponse = answer(&conn, 1, 1, false).await;
            assert_eq!(hs.error_code, 0);
            let r = sasl_authenticate(&conn, 2, &plain_message("", "alice", "alice-pw")).await;
            assert_eq!(r.error_code, SASL_AUTHENTICATION_FAILED);
            assert!(closed(&rt, &conn).await);

            // SCRAM, which never sends the password, still signs in on this connection.
            let conn = connect(&rt, "c4").await;
            assert_eq!(scram(&conn, "alice", "alice-pw").await.error_code, 0);
            stop(node).await;
        })
    });
}

/// Review focus 4 (ADR 0157): a wrong password, an unknown user and a malformed message answer the same
/// `SASL_AUTHENTICATION_FAILED` with the same message, and each closes the connection.
#[test]
fn a_wrong_password_and_an_unknown_user_give_the_same_58() {
    lotse_sim::check_few_seeds(3, |seed| {
        Sim::new(seed).run(|rt| async move {
            let node = node(&rt, lotse_server::DEFAULT_TENANT).await;
            let wrong = plain_outcome(&rt, "c1", "", "alice", "not-the-password").await;
            assert_eq!(wrong.0, SASL_AUTHENTICATION_FAILED);
            assert!(wrong.2, "the connection closes");
            assert_eq!(plain_outcome(&rt, "c2", "", "nobody", "alice-pw").await, wrong, "an unknown user");
            assert_eq!(plain_outcome(&rt, "c3", "", "alice", "").await, wrong, "an empty password");
            let conn = connect(&rt, "c4").await;
            assert_eq!(plain_handshake(&conn).await.error_code, 0);
            let r = sasl_authenticate(&conn, 2, b"alice-pw").await;
            assert_eq!((r.error_code, r.error_message, closed(&rt, &conn).await), wrong, "a malformed message");
            stop(node).await;
        })
    });
}

/// As Kafka's `PlainSaslServer`: the authorization id is empty or the user's own name.
#[test]
fn a_different_authorization_id_is_refused() {
    lotse_sim::check_few_seeds(3, |seed| {
        Sim::new(seed).run(|rt| async move {
            let node = node(&rt, lotse_server::DEFAULT_TENANT).await;
            let (code, _, closed) = plain_outcome(&rt, "c1", "bob", "alice", "alice-pw").await;
            assert_eq!((code, closed), (SASL_AUTHENTICATION_FAILED, true), "alice cannot act as bob");
            let (code, _, closed) = plain_outcome(&rt, "c2", "alice", "bob", "alice-pw").await;
            assert_eq!((code, closed), (SASL_AUTHENTICATION_FAILED, true), "nor bob as alice with her password");
            assert_eq!(plain_outcome(&rt, "c3", "", "alice", "alice-pw").await.0, 0);
            stop(node).await;
        })
    });
}

#[test]
fn plain_sign_ins_and_refusals_are_audited_with_mechanism_plain() {
    lotse_sim::check_few_seeds(2, |seed| {
        Sim::new(seed).run(|rt| async move {
            let node = node(&rt, lotse_server::DEFAULT_TENANT).await;
            let root = native(&rt, "admin", "alice", "alice-pw", lotse_server::DEFAULT_TENANT);
            cluster_version_is(&rt, &root, lotse_proto::cluster_version::of(0, 5)).await;
            assert_eq!(plain_outcome(&rt, "c1", "", "bob", "bob-pw").await.0, 0);
            assert_eq!(plain_outcome(&rt, "c2", "", "carol", "wrong").await.0, SASL_AUTHENTICATION_FAILED);
            let signed_in = |log: &[lotse_proto::AuditRecord]| {
                log.iter().any(|r| {
                    r.kind == "sign_in"
                        && r.principal == "user:bob"
                        && r.peer.starts_with("c1")
                        && r.mechanism.as_deref() == Some("plain")
                })
            };
            let refused = |log: &[lotse_proto::AuditRecord]| {
                log.iter().any(|r| {
                    r.kind == "sign_in_refused"
                        && r.principal == "carol"
                        && r.peer.starts_with("c2")
                        && r.mechanism.as_deref() == Some("plain")
                        && r.outcome == Some(lotse_proto::ErrorCode::AUTHENTICATION_FAILED.0)
                })
            };
            let mut log = Vec::new();
            for _ in 0..300 {
                log = audit_log(&root).await;
                if signed_in(&log) && refused(&log) {
                    break;
                }
                rt.sleep(TICK * 10).await;
            }
            assert!(signed_in(&log), "the sign-in is audited as plain: {log:?}");
            assert!(refused(&log), "and the refusal, naming the user tried: {log:?}");
            stop(node).await;
        })
    });
}

/// PLAIN derives on the node, so the node bounds the work for all connections together (ADR 0157): a burst of
/// attempts at once is let through 32 at a time, then 32 a second, each waiting at most 5 s for its turn, and the
/// rest are refused with the same 58 as a wrong password. Wrong passwords and unknown users take turns alike.
#[test]
fn plain_attempts_beyond_the_node_wide_budget_wait_or_are_refused() {
    lotse_sim::check_few_seeds(2, |seed| {
        Sim::new(seed).run(|rt| async move {
            let node = node(&rt, lotse_server::DEFAULT_TENANT).await;
            // 250 attempts from 250 hosts at once, so no address limit applies.
            let started = rt.now();
            let mut attempts = Vec::new();
            for i in 0..250 {
                let rt2 = rt.clone();
                attempts.push(rt.spawn(async move {
                    let conn = connect(&rt2, &format!("p{i}")).await;
                    let r = plain(&conn, "", "alice", "alice-pw").await;
                    (r.error_code, r.error_message, rt2.now().saturating_duration_since(started))
                }));
            }
            let mut signed = Vec::new();
            let mut refused = Vec::new();
            for a in attempts {
                let (code, message, took) = a.await;
                if code == 0 { signed.push(took) } else { refused.push((code, message, took)) }
            }
            // 32 at once and 32 a second for 5 s: about 192 sign in, the rest are refused.
            assert!((150..=200).contains(&signed.len()), "{} signed in", signed.len());
            assert!(!refused.is_empty(), "the attempts beyond 5 s of turns are refused");
            let wrong = plain_outcome(&rt, "w1", "", "alice", "not-the-password").await;
            for (code, message, took) in &refused {
                assert_eq!((*code, message), (wrong.0, &wrong.1), "refused as a wrong password is");
                assert!(*took < Duration::from_secs(1), "at once, not after waiting: {took:?}");
            }
            let last = signed.iter().max().unwrap();
            assert!(*last >= Duration::from_secs(4), "the later ones waited their turn: {last:?}");
            assert!(*last <= Duration::from_secs(7), "each at most 5 s: {last:?}");
            stop(node).await;
        })
    });
}

/// Re-authenticating with PLAIN derives on the node too, so one connection cannot loop it (ADR 0157): a PLAIN
/// attempt on a signed-in connection before half its session has passed is refused with 58 and closes it; Kafka
/// clients re-authenticate near the session's end.
#[test]
fn a_connection_cannot_loop_plain_re_authentication() {
    lotse_sim::check_few_seeds(2, |seed| {
        Sim::new(seed).run(|rt| async move {
            let node = node(&rt, lotse_server::DEFAULT_TENANT).await;
            let conn = connect(&rt, "c1").await;
            assert_eq!(plain(&conn, "", "alice", "alice-pw").await.error_code, 0);
            rt.sleep(Duration::from_secs(1)).await;
            let again = plain(&conn, "", "alice", "alice-pw").await;
            assert_eq!(again.error_code, SASL_AUTHENTICATION_FAILED, "too early: {:?}", again.error_message);
            assert!(closed(&rt, &conn).await, "and the connection closes");

            // Past half the session (60 s), re-authentication works, again and again at that pace.
            let conn = connect(&rt, "c2").await;
            assert_eq!(plain(&conn, "", "alice", "alice-pw").await.error_code, 0);
            for _ in 0..2 {
                rt.sleep(MAX_SESSION / 2 + Duration::from_secs(1)).await;
                let r = plain(&conn, "", "alice", "alice-pw").await;
                assert_eq!(r.error_code, 0, "{:?}", r.error_message);
                assert_eq!(r.session_lifetime_ms, i64::try_from(MAX_SESSION.as_millis()).unwrap());
            }
            send(&conn, 3, 12, 9, 9, &metadata_request()).await;
            let _: MetadataResponse = answer(&conn, 9, 12, true).await;
            stop(node).await;
        })
    });
}

/// Review focus 3 (ADR 0157): a password set while 0.4 was in force has no SHA-256 credential. SCRAM-SHA-256 then
/// fails exactly as a wrong password does, SHA-512 works, and setting the password again gives both.
#[test]
fn a_user_set_before_0_5_cannot_sign_in_with_sha256_and_gets_the_wrong_password_error() {
    lotse_sim::check_few_seeds(2, |seed| {
        Sim::new(seed).run(|rt| async move {
            use lotse_proto::cluster_version::of;
            let old = lotse_server::version::Versions { release: "0.4.2".into(), oldest: of(0, 3), newest: of(0, 4) };
            let host = rt.node("n1").with_identity(Some(PeerIdentity::Node(1)));
            let node = node_at(&rt, &host, old).await;
            let root = native(&rt, "admin", "alice", "alice-pw", lotse_server::DEFAULT_TENANT);
            cluster_version_is(&rt, &root, of(0, 4)).await;
            root.set_user_password("erin", "erin-pw").await.unwrap();
            stop(node).await;

            let node = node_at(&rt, &host, Default::default()).await;
            raise_to_0_5(&rt, &root).await;
            let conn = connect(&rt, "c1").await;
            assert_eq!(scram(&conn, "erin", "erin-pw").await.error_code, 0, "SCRAM-SHA-512 works");
            assert_eq!(plain_outcome(&rt, "c5", "", "erin", "erin-pw").await.0, 0, "and PLAIN, against it");

            let right = refused_256(&rt, "c2", "erin", "erin-pw").await;
            let wrong = refused_256(&rt, "c3", "erin", "not-the-password").await;
            assert_eq!(right.0, SASL_AUTHENTICATION_FAILED);
            assert!(right.2, "the connection closes");
            assert_eq!(right, wrong, "the right password fails at the proof exactly as a wrong one");
            assert_eq!(right, refused_256(&rt, "c4", "nobody", "erin-pw").await, "and as an unknown user");
            // That its first answer carries a made-up salt, not the SHA-512 credential's, is `lotse-auth`'s
            // `sha256_scram_round_trips_between_client_and_server`; that salt is keyed from 0.5 (ADR 0163,
            // `a_keyed_made_up_salt_is_not_the_computable_one`).

            // Setting the password again, now at 0.5, stores both.
            root.set_user_password("erin", "erin-pw").await.unwrap();
            rt.sleep(TICK * 20).await;
            let conn = connect(&rt, "c6").await;
            assert_eq!(scram_256(&conn, "erin", "erin-pw").await.error_code, 0, "SCRAM-SHA-256 works now");
            stop(node).await;
        })
    });
}

/// The SHA-256 credential is a new format (ADR 0127): a password set while 0.4 is in force stores SHA-512's alone,
/// whatever the client sent; one set from 0.5 stores both.
#[test]
fn setting_the_password_stores_both_from_0_5_and_only_sha512_before() {
    lotse_sim::check_few_seeds(2, |seed| {
        Sim::new(seed).run(|rt| async move {
            use lotse_proto::cluster_version::of;
            let old = lotse_server::version::Versions { release: "0.4.2".into(), oldest: of(0, 3), newest: of(0, 4) };
            let host = rt.node("n1").with_identity(Some(PeerIdentity::Node(1)));
            // A 0.5 node in a cluster still at 0.4: it could write the SHA-256 credential, and must not.
            let node =
                node_at(&rt, &host, lotse_server::version::Versions { newest: of(0, 4), ..Default::default() }).await;
            let root = native(&rt, "admin", "alice", "alice-pw", lotse_server::DEFAULT_TENANT);
            cluster_version_is(&rt, &root, of(0, 4)).await;
            // The client sends both; the node keeps SHA-512's alone.
            root.set_user_password("erin", "erin-pw").await.unwrap();
            rt.sleep(TICK * 20).await;
            let conn = connect(&rt, "c1").await;
            assert_eq!(scram(&conn, "erin", "erin-pw").await.error_code, 0);
            let (code, _, _) = refused_256(&rt, "c2", "erin", "erin-pw").await;
            assert_eq!(code, SASL_AUTHENTICATION_FAILED, "no SHA-256 credential was stored at 0.4");
            stop(node).await;
            // A 0.4 node reads what was written (it is that release's format).
            let node = node_at(&rt, &host, old).await;
            let conn = connect(&rt, "c3").await;
            assert_eq!(scram(&conn, "erin", "erin-pw").await.error_code, 0, "a 0.4 node reads the user");
            stop(node).await;

            // From 0.5, both.
            let node = node_at(&rt, &host, Default::default()).await;
            raise_to_0_5(&rt, &root).await;
            root.set_user_password("frank", "frank-pw").await.unwrap();
            rt.sleep(TICK * 20).await;
            let conn = connect(&rt, "c4").await;
            assert_eq!(scram(&conn, "frank", "frank-pw").await.error_code, 0);
            let conn = connect(&rt, "c5").await;
            assert_eq!(scram_256(&conn, "frank", "frank-pw").await.error_code, 0, "both stored from 0.5");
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
            assert_eq!(d.error_code, 115, "Kafka's UNSUPPORTED_ENDPOINT_TYPE");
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
    cluster_config_of(id, NODES, versions)
}

/// Node `id` of `n`, each with a Kafka listener for the default tenant on its own host.
fn cluster_config_of(id: NodeId, n: NodeId, versions: lotse_server::version::Versions) -> NodeConfig {
    let peers: BTreeMap<NodeId, String> = (1..=n).map(|i| (i, format!("n{i}:7000"))).collect();
    NodeConfig {
        id,
        listen: peers[&id].clone(),
        peers,
        client_listen: Some(format!("n{id}:9000")),
        client_addrs: (1..=n).map(|i| (i, format!("n{i}:9000"))).collect(),
        versions,
        ..config_with(vec![listener(lotse_server::DEFAULT_TENANT)])
    }
}

/// Four nodes proving their ids; node `id` runs with `versions(id)`.
async fn cluster(
    rt: &SimRuntime,
    versions: impl Fn(NodeId) -> lotse_server::version::Versions,
) -> BTreeMap<NodeId, Node<SimRuntime>> {
    cluster_of(rt, NODES, versions).await
}

/// `n` nodes proving their ids; node `id` runs with `versions(id)`.
async fn cluster_of(
    rt: &SimRuntime,
    n: NodeId,
    versions: impl Fn(NodeId) -> lotse_server::version::Versions,
) -> BTreeMap<NodeId, Node<SimRuntime>> {
    rt.net().verify_peers(true);
    let mut nodes = BTreeMap::new();
    for id in 1..=n {
        let host = rt.node(&format!("n{id}")).with_identity(Some(PeerIdentity::Node(id)));
        nodes.insert(id, Node::start(host, cluster_config_of(id, n, versions(id)), |_| Nothing).await.unwrap());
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
        kafka_topic: None,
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

/// A Kafka v2 batch with the header written out field by field from Kafka's format (`testing::raw_batch`).
fn kafka_batch_raw(
    attributes: u16,
    last_offset_delta: i32,
    base_ts: i64,
    max_ts: i64,
    producer: (i64, i16, i32),
    count: i32,
    block: &[u8],
) -> Bytes {
    testing::raw_batch(attributes, last_offset_delta, (base_ts, max_ts), producer, count, block)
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

/// Every data record of partition `partition` of `stream`, as a native client reads it, fetch after fetch up to the
/// end a reader sees (a fetch stops before a batch longer than what is left of its size).
async fn native_records(c: &Client<SimRuntime>, stream: &str, partition: u32) -> Vec<lotse_record::Record> {
    let mut out = Vec::new();
    let mut offset = 0;
    loop {
        let fetched = c.fetch(stream, partition, offset, Duration::from_millis(100)).await.expect("the stream reads");
        let mut buf = fetched.records;
        if buf.is_empty() {
            return out;
        }
        while !buf.is_empty() {
            let (b, rest) = Batch::parse(&buf).expect("a stored batch parses");
            if b.attributes().kind == lotse_record::BatchKind::Data && !b.attributes().control {
                out.extend(b.records().expect("its records read"));
            }
            offset = b.next_offset();
            buf = rest;
        }
        if offset >= fetched.last_stable_offset {
            return out;
        }
    }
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
            // Carol has no role at all and may not describe the name: 29, as Kafka answers it (ADR 0165),
            // whether a topic of that name is there or not, so the answer tells her nothing about topics.
            let carol = kafka_as(&rt, "c2", KAFKA_ADDR, "carol", "carol-pw").await;
            let r = produce(&carol, 4, 9, &produce_to("orders", 0, Some(one(b"no")), -1, 5000)).await;
            assert_eq!(only(&r).error_code, TOPIC_AUTHORIZATION_FAILED);
            let r = produce(&carol, 4, 9, &produce_to("nope", 0, Some(one(b"no")), -1, 5000)).await;
            assert_eq!(only(&r).error_code, TOPIC_AUTHORIZATION_FAILED, "a name that is not there is no different");
            let r = metadata(&carol, 5, 12, Some(&["orders", "nope"]), false).await;
            let codes: Vec<i16> = r.topics.iter().map(|t| t.error_code).collect();
            assert_eq!(codes, [TOPIC_AUTHORIZATION_FAILED, TOPIC_AUTHORIZATION_FAILED], "{r:?}");
            let r = metadata(&carol, 6, 12, None, false).await;
            assert!(r.topics.is_empty(), "a listing of every topic still leaves out what she may not see: {r:?}");
            // Bob may describe every name of the tenant: one that is not there is unknown to him.
            let r = produce(&bob, 7, 9, &produce_to("nope", 0, Some(one(b"no")), -1, 5000)).await;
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

// Fetch, ListOffsets and OffsetForLeaderEpoch: what a Kafka consumer reads, and where it starts and checks its
// position. Batches are read back with a parser written here from Kafka's format, and a read_committed consumer
// skips what Kafka's Java consumer skips (`CompletedFetch`).

const OFFSET_OUT_OF_RANGE: i16 = 1;
const FENCED_LEADER_EPOCH: i16 = 74;
const UNKNOWN_LEADER_EPOCH: i16 = 75;

/// A Kafka v2 batch as a consumer reads it.
#[derive(Debug, Clone)]
struct KBatch {
    base_offset: i64,
    last_offset_delta: i32,
    leader_epoch: i32,
    attributes: i16,
    producer_id: i64,
    producer_epoch: i16,
    count: i32,
    records: Vec<KRecord>,
}

impl KBatch {
    fn next_offset(&self) -> i64 {
        self.base_offset + i64::from(self.last_offset_delta) + 1
    }
    fn transactional(&self) -> bool {
        self.attributes & KAFKA_TRANSACTIONAL as i16 != 0
    }
    fn control(&self) -> bool {
        self.attributes & KAFKA_CONTROL as i16 != 0
    }
}

/// A record: offset, timestamp, key, value.
#[derive(Debug, Clone, PartialEq)]
struct KRecord {
    offset: i64,
    timestamp: i64,
    key: Option<Vec<u8>>,
    value: Option<Vec<u8>>,
}

/// A zigzag varint, as Kafka's records write them.
fn varint(b: &mut &[u8]) -> i64 {
    let (mut v, mut shift) = (0u64, 0);
    loop {
        let byte = b[0];
        *b = &b[1..];
        v |= u64::from(byte & 0x7f) << shift;
        if byte & 0x80 == 0 {
            break;
        }
        shift += 7;
    }
    ((v >> 1) as i64) ^ -((v & 1) as i64)
}

fn varbytes(b: &mut &[u8]) -> Option<Vec<u8>> {
    let n = varint(b);
    if n < 0 {
        return None;
    }
    let (out, rest) = b.split_at(n as usize);
    *b = rest;
    Some(out.to_vec())
}

/// CRC-32C (Castagnoli, reflected polynomial 0x82F63B78), the checksum of Kafka's v2 batches, written here from
/// its definition so that the check owes nothing to the code that computes it for the broker.
fn castagnoli(data: &[u8]) -> u32 {
    let mut crc = !0u32;
    for &byte in data {
        crc ^= u32::from(byte);
        for _ in 0..8 {
            crc = if crc & 1 != 0 { (crc >> 1) ^ 0x82F6_3B78 } else { crc >> 1 };
        }
    }
    !crc
}

#[test]
fn castagnoli_matches_its_check_value() {
    // The check value of CRC-32C: the CRC of the nine digits.
    assert_eq!(castagnoli(b"123456789"), 0xE306_9283);
    assert_eq!(castagnoli(b""), 0);
}

/// The batches of a fetch answer's records, each checked as a Kafka consumer checks it: magic 2, the batch length,
/// CRC32C from the attributes on. Records of uncompressed batches are decoded.
fn kafka_batches(mut b: &[u8]) -> Vec<KBatch> {
    let be16 = |b: &[u8], at: usize| i16::from_be_bytes(b[at..at + 2].try_into().unwrap());
    let be32 = |b: &[u8], at: usize| i32::from_be_bytes(b[at..at + 4].try_into().unwrap());
    let be64 = |b: &[u8], at: usize| i64::from_be_bytes(b[at..at + 8].try_into().unwrap());
    let mut out = Vec::new();
    while !b.is_empty() {
        let len = 12 + be32(b, 8) as usize;
        let (batch, rest) = b.split_at(len);
        b = rest;
        assert_eq!(batch[16], 2, "magic");
        assert_eq!(be32(batch, 17) as u32, castagnoli(&batch[21..]), "Kafka's CRC");
        let (base_offset, base_ts) = (be64(batch, 0), be64(batch, 27));
        let attributes = be16(batch, 21);
        let count = be32(batch, 57);
        let mut records = Vec::new();
        if attributes & 0b111 == 0 {
            let mut r = &batch[61..];
            for _ in 0..count {
                let n = varint(&mut r) as usize;
                let (mut rec, rest) = r.split_at(n);
                r = rest;
                rec = &rec[1..]; // attributes
                let ts = base_ts + varint(&mut rec);
                let offset = base_offset + varint(&mut rec);
                let key = varbytes(&mut rec);
                let value = varbytes(&mut rec);
                for _ in 0..varint(&mut rec) {
                    varbytes(&mut rec);
                    varbytes(&mut rec);
                }
                assert!(rec.is_empty(), "nothing after a record's headers");
                records.push(KRecord { offset, timestamp: ts, key, value });
            }
            assert!(r.is_empty(), "nothing after the records");
        }
        out.push(KBatch {
            base_offset,
            last_offset_delta: be32(batch, 23),
            leader_epoch: be32(batch, 12),
            attributes,
            producer_id: be64(batch, 43),
            producer_epoch: be16(batch, 51),
            count,
            records,
        });
    }
    out
}

/// A fetch of one partition from `offset`, read_uncommitted, at most `max_bytes` from it, without waiting.
fn fetch_of(topic: &str, partition: i32, offset: i64, max_bytes: i32) -> FetchRequest {
    FetchRequest {
        max_wait_ms: 0,
        min_bytes: 1,
        max_bytes: 50 << 20,
        topics: vec![FetchTopic {
            topic: topic.into(),
            partitions: vec![FetchPartition {
                partition,
                fetch_offset: offset,
                partition_max_bytes: max_bytes,
                ..Default::default()
            }],
            ..Default::default()
        }],
        ..Default::default()
    }
}

async fn kafka_fetch(conn: &SimConn, correlation_id: i32, version: i16, req: &FetchRequest) -> FetchResponse {
    send(conn, 1, version, correlation_id, 12, req).await;
    answer(conn, correlation_id, version, version >= 12).await
}

/// The answer of the one partition a fetch named.
fn fetched(r: &FetchResponse) -> &PartitionData {
    assert_eq!((r.error_code, r.session_id), (0, 0), "no session: {r:?}");
    assert_eq!(r.responses.len(), 1, "{r:?}");
    assert_eq!(r.responses[0].partitions.len(), 1, "{r:?}");
    &r.responses[0].partitions[0]
}

/// Reads partition 0 of `topic` from offset 0 to the end a reader of `isolation` sees, as Kafka's Java consumer
/// does: each fetch from where the last batch ended, aborted transactions skipped as `CompletedFetch` skips them
/// (a producer's batches from an aborted transaction's first offset until its ABORT record). The data records,
/// and the positions it fetched from, each larger than the one before.
async fn consume(
    conn: &SimConn,
    ids: std::ops::Range<i32>,
    version: i16,
    topic: &str,
    isolation: i8,
    max_bytes: i32,
) -> (Vec<KRecord>, Vec<i64>) {
    let (mut position, mut positions, mut out) = (0i64, Vec::new(), Vec::new());
    for id in ids {
        let mut req = fetch_of(topic, 0, position, max_bytes);
        req.isolation_level = isolation;
        let r = kafka_fetch(conn, id, version, &req).await;
        let p = fetched(&r).clone();
        assert_eq!(p.error_code, 0, "{p:?}");
        let end = if isolation == 1 { p.last_stable_offset } else { p.high_watermark };
        if position >= end {
            return (out, positions);
        }
        positions.push(position);
        let batches = kafka_batches(p.records.as_deref().unwrap_or_default());
        assert!(!batches.is_empty(), "a fetch below the end at {position} returns a batch: {p:?}");
        let mut aborted: Vec<(i64, i64)> =
            p.aborted_transactions.iter().flatten().map(|a| (a.first_offset, a.producer_id)).collect();
        aborted.sort();
        let mut aborted = std::collections::VecDeque::from(aborted);
        let mut aborting = std::collections::BTreeSet::new();
        for b in batches {
            let next = b.next_offset();
            assert!(next > position, "the consumer moves on: {b:?} at {position}");
            if isolation == 1 && b.producer_id != -1 {
                while aborted.front().is_some_and(|(first, _)| *first < next) {
                    aborting.insert(aborted.pop_front().unwrap().1);
                }
                let abort_record =
                    b.control() && b.records.first().and_then(|r| r.key.as_deref()).is_some_and(|k| k == [0, 0, 0, 0]);
                if abort_record {
                    aborting.remove(&b.producer_id);
                } else if b.transactional() && aborting.contains(&b.producer_id) {
                    position = next;
                    continue;
                }
            }
            if !b.control() {
                out.extend(b.records.into_iter().filter(|r| r.offset >= position));
            }
            position = next;
        }
    }
    panic!("the consumer reached the end of {topic}");
}

/// A record a native client writes: timestamp, key, value.
type NativeRec<'a> = (i64, Option<&'a [u8]>, &'a [u8]);

/// A Lotse batch of `records`, as a native client writes one.
fn native_batch(records: &[NativeRec<'_>]) -> Bytes {
    let mut b = lotse_record::BatchBuilder::new(lotse_record::BatchOptions::default());
    for (ts, key, value) in records {
        b.push(*ts, *key, Some(value), &[]);
    }
    b.finish().unwrap()
}

/// The leader epoch Kafka's Metadata names for partition 0 of `name`.
async fn epoch_of(conn: &SimConn, correlation_id: i32, name: &str) -> i32 {
    let (error, _, epoch) = kafka_leader(conn, correlation_id, name).await;
    assert_eq!(error, 0);
    epoch
}

fn values(records: &[KRecord]) -> Vec<String> {
    records.iter().map(|r| String::from_utf8(r.value.clone().unwrap_or_default()).unwrap()).collect()
}

#[test]
fn a_native_produce_is_fetched_by_kafka() {
    lotse_sim::check_few_seeds(3, |seed| {
        Sim::new(seed).run(|rt| async move {
            let (node, root) = with_orders(&rt).await;
            let first = root.produce("orders", 0, native_batch(&[(1000, Some(b"k1"), b"one"), (1001, None, b"two")]));
            let first = first.await.unwrap();
            let second = root.produce("orders", 0, native_batch(&[(1002, Some(b"k3"), b"three")])).await.unwrap();
            let conn = kafka_as(&rt, "c1", KAFKA_ADDR, "alice", "alice-pw").await;
            let epoch = epoch_of(&conn, 4, "orders").await;
            for (id, version) in [(10, 4), (11, 12), (12, 18)] {
                let mut req = fetch_of("orders", 0, first as i64, 1 << 20);
                if version >= 13 {
                    let resource_id = root.metadata(&["orders"]).await.unwrap().resources[0].resource_id;
                    req.topics[0].topic_id = topic_id_of(resource_id);
                }
                let r = kafka_fetch(&conn, id, version, &req).await;
                let p = fetched(&r);
                assert_eq!(p.error_code, 0, "v{version}: {p:?}");
                assert_eq!(p.high_watermark, second as i64 + 1, "the commit index");
                assert_eq!(p.last_stable_offset, p.high_watermark, "no open transaction");
                if version >= 5 {
                    assert_eq!(p.log_start_offset, 0);
                }
                assert_eq!(p.preferred_read_replica, -1, "no rack asked for");
                assert_eq!(p.aborted_transactions, None, "read_uncommitted lists none");
                let batches = kafka_batches(p.records.as_deref().unwrap());
                assert_eq!(batches.len(), 2, "v{version}");
                assert!(batches.iter().all(|b| b.leader_epoch == epoch), "the leader epoch is the term");
                assert!(batches.iter().all(|b| b.producer_id > 0), "the native client is idempotent");
                let records: Vec<KRecord> = batches.into_iter().flat_map(|b| b.records).collect();
                let want = vec![
                    KRecord {
                        offset: first as i64,
                        timestamp: 1000,
                        key: Some(b"k1".to_vec()),
                        value: Some(b"one".to_vec()),
                    },
                    KRecord { offset: first as i64 + 1, timestamp: 1001, key: None, value: Some(b"two".to_vec()) },
                    KRecord {
                        offset: second as i64,
                        timestamp: 1002,
                        key: Some(b"k3".to_vec()),
                        value: Some(b"three".to_vec()),
                    },
                ];
                assert_eq!(records, want, "v{version}");
            }
            // Past the end: Kafka's consumer resets its position.
            let r = kafka_fetch(&conn, 20, 12, &fetch_of("orders", 0, second as i64 + 50, 1 << 20)).await;
            assert_eq!(fetched(&r).error_code, OFFSET_OUT_OF_RANGE);
            let r = kafka_fetch(&conn, 21, 12, &fetch_of("orders", 7, 0, 1 << 20)).await;
            assert_eq!(fetched(&r).error_code, UNKNOWN_TOPIC_OR_PARTITION);
            let r = kafka_fetch(&conn, 22, 12, &fetch_of("missing", 0, 0, 1 << 20)).await;
            assert_eq!(fetched(&r).error_code, UNKNOWN_TOPIC_OR_PARTITION);
            stop(node).await;
        })
    });
}

#[test]
fn a_range_of_entries_that_are_not_data_moves_the_consumer_on() {
    lotse_sim::check_few_seeds(3, |seed| {
        Sim::new(seed).run(|rt| async move {
            let host = rt.node("n1").with_identity(Some(PeerIdentity::Node(1)));
            let node = node_at(&rt, &host, Default::default()).await;
            let root = native(&rt, "admin", "alice", "alice-pw", lotse_server::DEFAULT_TENANT);
            root.create_stream("orders", 1, 1).await.unwrap();
            rt.sleep(TICK * 20).await;
            root.produce("orders", 0, native_batch(&[(1000, None, b"before")])).await.unwrap();
            // A restart is a leader change: the new term starts with a no-op between the data.
            stop(node).await;
            let node = node_at(&rt, &host, Default::default()).await;
            root.produce("orders", 0, native_batch(&[(1001, None, b"after")])).await.unwrap();

            let conn = kafka_as(&rt, "c1", KAFKA_ADDR, "alice", "alice-pw").await;
            // One batch a fetch: each entry that is not data is a whole answer of its own.
            let (records, positions) = consume(&conn, 10..100, 12, "orders", 0, 1).await;
            assert_eq!(values(&records), ["before", "after"]);
            let mut empty = 0;
            for (i, at) in positions.iter().enumerate() {
                let r = kafka_fetch(&conn, 200 + i as i32, 12, &fetch_of("orders", 0, *at, 1)).await;
                let batches = kafka_batches(fetched(&r).records.as_deref().unwrap());
                empty += batches.iter().filter(|b| b.count == 0).count();
            }
            assert!(empty >= 2, "both terms' no-ops came as batches without records: {positions:?}");
            stop(node).await;
        })
    });
}

#[test]
fn read_committed_stops_at_the_last_stable_offset() {
    lotse_sim::check_few_seeds(3, |seed| {
        Sim::new(seed).run(|rt| async move {
            let (node, root) = with_orders(&rt).await;
            root.produce("orders", 0, native_batch(&[(1000, None, b"plain")])).await.unwrap();
            let txn_client = Client::new(
                rt.node("txn"),
                ClientConfig {
                    retry_for: Duration::from_secs(10),
                    credentials: Some(Credentials::Scram { user: "alice".into(), password: "alice-pw".into() }),
                    transactional_id: Some("t1".into()),
                    ..ClientConfig::new(vec!["n1:9000".into()])
                },
            );
            let mut txn = txn_client.begin_transaction().await.unwrap();
            let open = txn.produce("orders", 0, native_batch(&[(1001, None, b"open")])).await.unwrap();
            let conn = kafka_as(&rt, "c1", KAFKA_ADDR, "alice", "alice-pw").await;
            let mut req = fetch_of("orders", 0, 0, 1 << 20);
            req.isolation_level = 1;
            let r = kafka_fetch(&conn, 4, 12, &req).await;
            let p = fetched(&r);
            assert_eq!(p.last_stable_offset, open as i64, "the open transaction's first offset");
            assert!(p.high_watermark > open as i64);
            assert_eq!(p.aborted_transactions, Some(Vec::new()), "read_committed lists aborted transactions");
            let batches = kafka_batches(p.records.as_deref().unwrap());
            assert!(batches.iter().all(|b| b.next_offset() <= open as i64), "nothing past the last stable offset");
            let (committed, _) = consume(&conn, 10..60, 12, "orders", 1, 1 << 20).await;
            assert_eq!(values(&committed), ["plain"]);
            let (all, _) = consume(&conn, 60..120, 12, "orders", 0, 1 << 20).await;
            assert_eq!(values(&all), ["plain", "open"], "read_uncommitted sees the open transaction");
            txn.commit().await.unwrap();
            // The coordinator writes the markers once the commit is decided.
            let mut committed = Vec::new();
            for round in 0..50 {
                let ids = 200 + round * 20..220 + round * 20;
                committed = values(&consume(&conn, ids, 12, "orders", 1, 1 << 20).await.0);
                if committed.len() == 2 {
                    break;
                }
                rt.sleep(TICK * 5).await;
            }
            assert_eq!(committed, ["plain", "open"]);
            stop(node).await;
        })
    });
}

/// The binding ruling of Task 4's review: a read_committed Java consumer takes a producer out of its aborted set
/// only on the ABORT control record, so without it the producer's later committed data is silently skipped. One
/// fetch over both transactions, as the Java consumer reads them.
#[test]
fn an_abort_then_a_commit_from_one_producer_reads_the_committed_records() {
    lotse_sim::check_few_seeds(3, |seed| {
        Sim::new(seed).run(|rt| async move {
            let (node, _root) = with_orders(&rt).await;
            let txn_client = Client::new(
                rt.node("txn"),
                ClientConfig {
                    retry_for: Duration::from_secs(10),
                    credentials: Some(Credentials::Scram { user: "alice".into(), password: "alice-pw".into() }),
                    transactional_id: Some("t1".into()),
                    ..ClientConfig::new(vec!["n1:9000".into()])
                },
            );
            let mut txn = txn_client.begin_transaction().await.unwrap();
            txn.produce("orders", 0, native_batch(&[(1000, None, b"aborted")])).await.unwrap();
            txn.abort().await.unwrap();
            let mut txn = txn_client.begin_transaction().await.unwrap();
            txn.produce("orders", 0, native_batch(&[(1001, None, b"committed")])).await.unwrap();
            txn.commit().await.unwrap();

            let conn = kafka_as(&rt, "c1", KAFKA_ADDR, "alice", "alice-pw").await;
            let mut req = fetch_of("orders", 0, 0, 1 << 20);
            req.isolation_level = 1;
            let r = kafka_fetch(&conn, 4, 12, &req).await;
            let p = fetched(&r);
            let batches = kafka_batches(p.records.as_deref().unwrap());
            let markers: Vec<(i64, Vec<u8>, Vec<u8>)> = batches
                .iter()
                .filter(|b| b.control())
                .map(|b| {
                    assert_eq!((b.count, b.records.len()), (1, 1), "one control record: {b:?}");
                    let r = &b.records[0];
                    (b.producer_id, r.key.clone().unwrap(), r.value.clone().unwrap())
                })
                .collect();
            let pid = markers.first().expect("two markers").0;
            assert_eq!(
                markers,
                vec![(pid, vec![0, 0, 0, 0], vec![0, 0, 0, 0, 0, 0]), (pid, vec![0, 0, 0, 1], vec![0, 0, 0, 0, 0, 0])],
                "ABORT then COMMIT, Kafka's key and value"
            );
            let aborted = p.aborted_transactions.clone().unwrap();
            assert_eq!(aborted.len(), 1, "{aborted:?}");
            assert_eq!(aborted[0].producer_id, pid);

            let (committed, positions) = consume(&conn, 10..20, 12, "orders", 1, 1 << 20).await;
            assert_eq!(values(&committed), ["committed"], "the aborted record skipped, the committed one read");
            assert_eq!(positions.len(), 1, "both transactions in one answer");
            stop(node).await;
        })
    });
}

#[test]
fn fetch_by_topic_id() {
    lotse_sim::check_few_seeds(3, |seed| {
        Sim::new(seed).run(|rt| async move {
            let node = node_with(&rt, two_listeners()).await;
            let root = native(&rt, "admin", "alice", "alice-pw", "payments");
            root.create_tenant("payments").await.unwrap();
            root.create_tenant("billing").await.unwrap();
            let orders = root.create_stream("orders", 1, 1).await.unwrap();
            let billing = native(&rt, "admin", "alice", "alice-pw", "billing");
            let invoices = billing.create_stream("invoices", 1, 1).await.unwrap();
            root.alter_role_bindings(vec![user_binding("bob", role::VIEWER, "payments")], Vec::new()).await.unwrap();
            rt.sleep(TICK * 20).await;
            let at = root.produce("orders", 0, native_batch(&[(1000, None, b"by id")])).await.unwrap();

            let conn = kafka_as(&rt, "c1", "n1:9092", "alice", "alice-pw").await;
            let by_id = |id: [u8; 16]| {
                let mut req = fetch_of("", 0, at as i64, 1 << 20);
                req.topics[0].topic_id = id;
                req
            };
            for (cid, version) in [(4, 13), (5, 18)] {
                let r = kafka_fetch(&conn, cid, version, &by_id(topic_id_of(orders))).await;
                assert_eq!(r.responses[0].topic_id, topic_id_of(orders), "the topic named as asked");
                let p = fetched(&r);
                assert_eq!(p.error_code, 0, "{p:?}");
                let records: Vec<KRecord> =
                    kafka_batches(p.records.as_deref().unwrap()).into_iter().flat_map(|b| b.records).collect();
                assert_eq!(values(&records), ["by id"]);
            }
            // Another tenant's stream and an id no stream has are unknown alike.
            for (cid, id) in [(6, topic_id_of(invoices)), (7, [0x5a; 16])] {
                let r = kafka_fetch(&conn, cid, 13, &by_id(id)).await;
                assert_eq!(fetched(&r).error_code, UNKNOWN_TOPIC_ID);
            }
            // A viewer may see the topic but not read it.
            let bob = kafka_as(&rt, "c2", "n1:9092", "bob", "bob-pw").await;
            let r = kafka_fetch(&bob, 4, 13, &by_id(topic_id_of(orders))).await;
            assert_eq!(fetched(&r).error_code, TOPIC_AUTHORIZATION_FAILED);
            stop(node).await;
        })
    });
}

/// Four nodes, node i in zone `z<i>`, with Kafka listeners.
async fn zoned_cluster(rt: &SimRuntime) -> BTreeMap<NodeId, Node<SimRuntime>> {
    rt.net().verify_peers(true);
    let zones: BTreeMap<NodeId, String> = (1..=NODES).map(|i| (i, format!("z{i}"))).collect();
    let mut nodes = BTreeMap::new();
    for id in 1..=NODES {
        let host = rt.node(&format!("n{id}")).with_identity(Some(PeerIdentity::Node(id)));
        let config = NodeConfig { zones: zones.clone(), ..cluster_config(id, Default::default()) };
        nodes.insert(id, Node::start(host, config, |_| Nothing).await.unwrap());
    }
    rt.sleep(TICK * 100).await;
    nodes
}

#[test]
fn a_follower_in_the_client_s_rack_is_preferred() {
    lotse_sim::check_few_seeds(2, |seed| {
        Sim::new(seed).run(|rt| async move {
            let nodes = zoned_cluster(&rt).await;
            let root = cluster_admin(&rt);
            cluster_version_is(&rt, &root, lotse_proto::cluster_version::of(0, 5)).await;
            let g = placed_stream(&rt, &root, &nodes, "near", &[1, 2]).await;
            let at = root.produce("near", 0, native_batch(&[(1000, None, b"zoned")])).await.unwrap();
            let (leader, _) = leader_of(&nodes, &[1, 2], g).expect("one of the two leads");
            let follower = if leader == 1 { 2 } else { 1 };
            let to_leader = kafka_as(&rt, "c1", &format!("n{leader}:9092"), "alice", "alice-pw").await;
            let mut req = fetch_of("near", 0, at as i64, 1 << 20);
            req.rack_id = format!("z{follower}");
            // The follower is preferred once the leader counts it caught up.
            let mut preferred = -1;
            for id in 4..200 {
                let r = kafka_fetch(&to_leader, id, 11, &req).await;
                let p = fetched(&r);
                assert_eq!(p.error_code, 0, "{p:?}");
                preferred = p.preferred_read_replica;
                if preferred != -1 {
                    break;
                }
                rt.sleep(TICK * 10).await;
            }
            assert_eq!(preferred, follower, "the voter in the client's rack");
            let mut no_rack = req.clone();
            no_rack.rack_id = String::new();
            let r = kafka_fetch(&to_leader, 300, 11, &no_rack).await;
            assert_eq!(fetched(&r).preferred_read_replica, -1, "no rack, no preference");

            // The follower serves the committed data it has from version 11 on, as a Kafka follower does.
            let to_follower = kafka_as(&rt, "c2", &format!("n{follower}:9092"), "alice", "alice-pw").await;
            let mut got = Vec::new();
            for id in 4..200 {
                let r = kafka_fetch(&to_follower, id, 11, &req).await;
                let p = fetched(&r);
                assert_eq!(p.error_code, 0, "{p:?}");
                got = kafka_batches(p.records.as_deref().unwrap()).into_iter().flat_map(|b| b.records).collect();
                if !got.is_empty() {
                    break;
                }
                rt.sleep(TICK * 10).await;
            }
            assert_eq!(values(&got), ["zoned"]);
            let r = kafka_fetch(&to_follower, 300, 10, &req).await;
            assert_eq!(fetched(&r).error_code, NOT_LEADER_OR_FOLLOWER, "before version 11 only the leader serves");
            // ListOffsets goes to the leader, whatever it asks for.
            let req = list_offsets_of("near", -1, &[-1, -3, -4, -5]);
            let got = offsets(&list_offsets(&to_follower, 301, 11, &req).await);
            assert!(got.iter().all(|p| p.0 == NOT_LEADER_OR_FOLLOWER), "{got:?}");
            stop_all(nodes).await;
        })
    });
}

fn list_offsets_of(topic: &str, current_leader_epoch: i32, timestamps: &[i64]) -> ListOffsetsRequest {
    ListOffsetsRequest {
        replica_id: -1,
        isolation_level: 0,
        topics: vec![ListOffsetsTopic {
            name: topic.into(),
            partitions: timestamps
                .iter()
                .map(|t| ListOffsetsPartition {
                    partition_index: 0,
                    current_leader_epoch,
                    timestamp: *t,
                    ..Default::default()
                })
                .collect(),
            ..Default::default()
        }],
        ..Default::default()
    }
}

async fn list_offsets(
    conn: &SimConn,
    correlation_id: i32,
    version: i16,
    req: &ListOffsetsRequest,
) -> ListOffsetsResponse {
    send(conn, 2, version, correlation_id, 6, req).await;
    answer(conn, correlation_id, version, version >= 6).await
}

/// Each partition's error, offset, timestamp and leader epoch.
fn offsets(r: &ListOffsetsResponse) -> Vec<(i16, i64, i64, i32)> {
    assert_eq!(r.topics.len(), 1, "{r:?}");
    r.topics[0].partitions.iter().map(|p| (p.error_code, p.offset, p.timestamp, p.leader_epoch)).collect()
}

#[test]
fn list_offsets_answers_all_five_specials() {
    lotse_sim::check_few_seeds(3, |seed| {
        Sim::new(seed).run(|rt| async move {
            let (node, root) = with_orders(&rt).await;
            let a = root.produce("orders", 0, native_batch(&[(1000, None, b"a0"), (1005, None, b"a1")])).await;
            let a = a.unwrap() as i64;
            // The largest timestamp is the second record of the second batch.
            let b = root.produce("orders", 0, native_batch(&[(2500, None, b"b0"), (3000, None, b"b1")])).await;
            let b = b.unwrap() as i64;
            let c = root.produce("orders", 0, native_batch(&[(2000, None, b"c0")])).await.unwrap() as i64;
            let conn = kafka_as(&rt, "c1", KAFKA_ADDR, "alice", "alice-pw").await;
            let epoch = epoch_of(&conn, 4, "orders").await;
            let end = c + 1;
            let req = list_offsets_of("orders", -1, &[-1, -2, -3, -4, -5, -6, 1003, 5000, 2700]);
            let got = offsets(&list_offsets(&conn, 5, 11, &req).await);
            assert_eq!(
                got,
                vec![
                    (0, end, -1, epoch),     // latest: the high watermark
                    (0, 0, -1, epoch),       // earliest: the log start
                    (0, b + 1, 3000, epoch), // the largest timestamp: its record, and its batch's leader epoch
                    (0, 0, -1, epoch),       // earliest local: no tiered storage, the log start
                    (0, -1, -1, -1),         // latest tiered: nothing is tiered
                    (0, -1, -1, -1),         // earliest pending upload: nothing is
                    (0, a + 1, 1005, epoch), // a time: the first record at or after it, not its batch's first
                    (0, -1, -1, -1),         // a time after every record: none
                    (0, b + 1, 3000, epoch), // the first in offset order, though a later batch is older
                ]
            );
            // The oldest version: no leader epoch on the wire.
            let got = offsets(&list_offsets(&conn, 6, 1, &list_offsets_of("orders", -1, &[-1, -2])).await);
            assert_eq!(got, vec![(0, end, -1, -1), (0, 0, -1, -1)]); // version 1 has no epoch on the wire
            let got = offsets(&list_offsets(&conn, 7, 11, &list_offsets_of("missing", -1, &[-1])).await);
            assert_eq!(got[0].0, UNKNOWN_TOPIC_OR_PARTITION);
            stop(node).await;
        })
    });
}

#[test]
fn list_offsets_names_the_leader_epoch() {
    lotse_sim::check_few_seeds(3, |seed| {
        Sim::new(seed).run(|rt| async move {
            let host = rt.node("n1").with_identity(Some(PeerIdentity::Node(1)));
            let node = node_at(&rt, &host, Default::default()).await;
            let root = native(&rt, "admin", "alice", "alice-pw", lotse_server::DEFAULT_TENANT);
            root.create_stream("orders", 1, 1).await.unwrap();
            rt.sleep(TICK * 20).await;
            let a = root
                .produce("orders", 0, native_batch(&[(1000, None, b"first term"), (9000, None, b"largest")]))
                .await
                .unwrap() as i64;
            // A restart starts a new term.
            stop(node).await;
            let node = node_at(&rt, &host, Default::default()).await;
            let b = root.produce("orders", 0, native_batch(&[(2000, None, b"second term")])).await.unwrap() as i64;
            let conn = kafka_as(&rt, "c1", KAFKA_ADDR, "alice", "alice-pw").await;
            let now = epoch_of(&conn, 4, "orders").await;
            let r = kafka_fetch(&conn, 5, 12, &fetch_of("orders", 0, 0, 1 << 20)).await;
            let first = kafka_batches(fetched(&r).records.as_deref().unwrap())[0].leader_epoch;
            assert!(first < now, "the restart started a new term");

            let req = list_offsets_of("orders", -1, &[1000, 9000, -1, -2, -3, -4, 9001]);
            let got = offsets(&list_offsets(&conn, 6, 11, &req).await);
            assert_eq!(
                got,
                vec![
                    (0, a, 1000, first),     // a time: the term of the batch that holds the record
                    (0, a + 1, 9000, first), // the next record of that batch
                    (0, b + 1, -1, now),     // latest: the leader's term
                    (0, 0, -1, first),       // earliest: the term of the entry at the log start
                    (0, a + 1, 9000, first), // the largest timestamp: its batch's term
                    (0, 0, -1, first),       // earliest local
                    (0, -1, -1, -1),         // no record that late: Kafka's -1
                ]
            );
            stop(node).await;
        })
    });
}

fn epoch_request(topic: &str, current_leader_epoch: i32, epochs: &[i32]) -> OffsetForLeaderEpochRequest {
    OffsetForLeaderEpochRequest {
        replica_id: -1,
        topics: vec![OffsetForLeaderTopic {
            topic: topic.into(),
            partitions: epochs
                .iter()
                .map(|e| OffsetForLeaderPartition {
                    partition: 0,
                    current_leader_epoch,
                    leader_epoch: *e,
                    ..Default::default()
                })
                .collect(),
            ..Default::default()
        }],
        ..Default::default()
    }
}

/// Each partition's error, leader epoch and end offset.
async fn epoch_ends(
    conn: &SimConn,
    correlation_id: i32,
    version: i16,
    req: &OffsetForLeaderEpochRequest,
) -> Vec<(i16, i32, i64)> {
    send(conn, 23, version, correlation_id, 4, req).await;
    let r: OffsetForLeaderEpochResponse = answer(conn, correlation_id, version, version >= 4).await;
    assert_eq!(r.topics.len(), 1, "{r:?}");
    r.topics[0].partitions.iter().map(|p| (p.error_code, p.leader_epoch, p.end_offset)).collect()
}

#[test]
fn offset_for_leader_epoch_follows_raft_terms() {
    lotse_sim::check_few_seeds(3, |seed| {
        Sim::new(seed).run(|rt| async move {
            let host = rt.node("n1").with_identity(Some(PeerIdentity::Node(1)));
            let node = node_at(&rt, &host, Default::default()).await;
            let root = native(&rt, "admin", "alice", "alice-pw", lotse_server::DEFAULT_TENANT);
            root.create_stream("orders", 1, 1).await.unwrap();
            rt.sleep(TICK * 20).await;
            root.produce("orders", 0, native_batch(&[(1000, None, b"first term")])).await.unwrap();
            stop(node).await;
            let node = node_at(&rt, &host, Default::default()).await;
            let last = root.produce("orders", 0, native_batch(&[(1001, None, b"second term")])).await.unwrap();
            let conn = kafka_as(&rt, "c1", KAFKA_ADDR, "alice", "alice-pw").await;
            let now = epoch_of(&conn, 4, "orders").await;

            // The terms as the log's batches carry them: where each term starts.
            let r = kafka_fetch(&conn, 5, 12, &fetch_of("orders", 0, 0, 1 << 20)).await;
            let batches = kafka_batches(fetched(&r).records.as_deref().unwrap());
            let first = batches[0].leader_epoch;
            assert!(first < now, "the restart started a new term");
            let first_ends = batches.iter().find(|b| b.leader_epoch > first).unwrap().base_offset;
            let end = last as i64 + 1;
            for version in [2, 4] {
                let req = epoch_request("orders", -1, &[first, first + 1, now, now + 3, -1]);
                assert_eq!(
                    epoch_ends(&conn, 10 + i32::from(version), version, &req).await,
                    vec![
                        (0, first, first_ends),
                        // A term with no entries of its own: the one before it.
                        (0, if first + 1 < now { first } else { now }, if first + 1 < now { first_ends } else { end }),
                        (0, now, end), // the current term: the log's end
                        (0, now, end),
                        (0, -1, -1), // no epoch asked for
                    ],
                    "v{version}"
                );
            }
            let req = epoch_request("missing", -1, &[now]);
            assert_eq!(epoch_ends(&conn, 20, 4, &req).await[0].0, UNKNOWN_TOPIC_OR_PARTITION);
            stop(node).await;
        })
    });
}

#[test]
fn a_stale_leader_epoch_is_fenced() {
    lotse_sim::check_few_seeds(3, |seed| {
        Sim::new(seed).run(|rt| async move {
            let (node, root) = with_orders(&rt).await;
            root.produce("orders", 0, native_batch(&[(1000, None, b"x")])).await.unwrap();
            let conn = kafka_as(&rt, "c1", KAFKA_ADDR, "alice", "alice-pw").await;
            let now = epoch_of(&conn, 4, "orders").await;
            let resource_id = root.metadata(&["orders"]).await.unwrap().resources[0].resource_id;
            for (i, (epoch, want)) in
                [(now - 1, FENCED_LEADER_EPOCH), (now + 1, UNKNOWN_LEADER_EPOCH), (now, 0), (-1, 0)]
                    .into_iter()
                    .enumerate()
            {
                let id = 10 * (i as i32 + 1);
                let mut req = fetch_of("orders", 0, 0, 1 << 20);
                req.topics[0].partitions[0].current_leader_epoch = epoch;
                let r = kafka_fetch(&conn, id, 12, &req).await;
                let p = fetched(&r);
                assert_eq!(p.error_code, want, "fetch with epoch {epoch} in term {now}");
                if want == FENCED_LEADER_EPOCH {
                    assert_eq!((p.current_leader.leader_id, p.current_leader.leader_epoch), (1, now), "where to go");
                    // From version 16 the answer says where that leader is.
                    req.topics[0].topic_id = topic_id_of(resource_id);
                    let r = kafka_fetch(&conn, id + 3, 16, &req).await;
                    assert_eq!(fetched(&r).error_code, FENCED_LEADER_EPOCH);
                    let endpoints: Vec<(i32, String, i32)> =
                        r.node_endpoints.iter().map(|e| (e.node_id, e.host.clone(), e.port)).collect();
                    assert_eq!(endpoints, vec![(1, "n1".to_string(), 9092)]);
                }
                let got = offsets(&list_offsets(&conn, id + 1, 11, &list_offsets_of("orders", epoch, &[-1])).await);
                assert_eq!(got[0].0, want, "list offsets with epoch {epoch}");
                let ends = epoch_ends(&conn, id + 2, 4, &epoch_request("orders", epoch, &[now])).await;
                assert_eq!(ends[0].0, want, "offset for leader epoch with epoch {epoch}");
            }
            stop(node).await;
        })
    });
}

const FETCH_SESSION_ID_NOT_FOUND: i16 = 70;
const INVALID_FETCH_SESSION_EPOCH: i16 = 71;

/// A fetch within session `id` at `epoch` of the `partitions` of `topic` at their positions; `topic_id` from
/// version 13.
fn session_fetch(id: i32, epoch: i32, topic: &str, topic_id: [u8; 16], partitions: &[(i32, i64)]) -> FetchRequest {
    FetchRequest {
        max_wait_ms: 0,
        min_bytes: 1,
        max_bytes: 50 << 20,
        session_id: id,
        session_epoch: epoch,
        topics: if partitions.is_empty() {
            Vec::new()
        } else {
            vec![FetchTopic {
                topic: topic.into(),
                topic_id,
                partitions: partitions
                    .iter()
                    .map(|&(partition, fetch_offset)| FetchPartition {
                        partition,
                        fetch_offset,
                        partition_max_bytes: 1 << 20,
                        ..Default::default()
                    })
                    .collect(),
                ..Default::default()
            }]
        },
        ..Default::default()
    }
}

/// Reads what an answer names, as a consumer does: the records from each partition's position on, then the
/// position after its last batch, which is the high watermark when the answer holds everything.
fn take(r: &FetchResponse, topic: (&str, [u8; 16]), positions: &mut [i64; 3], read: &mut [Vec<String>; 3]) {
    for t in &r.responses {
        assert_eq!((t.topic.as_str(), t.topic_id), topic, "the topic named as asked");
        for p in &t.partitions {
            assert_eq!(p.error_code, 0, "{p:?}");
            let at = p.partition_index as usize;
            for b in kafka_batches(p.records.as_deref().unwrap_or_default()) {
                let records = b.records.iter().filter(|r| r.offset >= positions[at]);
                read[at].extend(records.map(|r| String::from_utf8(r.value.clone().unwrap()).unwrap()));
                positions[at] = positions[at].max(b.next_offset());
            }
            assert_eq!(positions[at], p.high_watermark, "read to the end");
        }
    }
}

/// The partitions an answer names, in its order.
fn named(r: &FetchResponse) -> Vec<i32> {
    r.responses.iter().flat_map(|t| t.partitions.iter().map(|p| p.partition_index)).collect()
}

#[test]
fn a_consumer_with_sessions_reads_everything() {
    lotse_sim::check_few_seeds(3, |seed| {
        Sim::new(seed).run(|rt| async move {
            let node = node(&rt, lotse_server::DEFAULT_TENANT).await;
            let root = native(&rt, "admin", "alice", "alice-pw", lotse_server::DEFAULT_TENANT);
            let resource_id = root.create_stream("events", 3, 1).await.unwrap();
            rt.sleep(TICK * 20).await;
            let conn = kafka_as(&rt, "c1", KAFKA_ADDR, "alice", "alice-pw").await;
            // Each partition's position, as Java's consumer keeps it, the second session going on from the first.
            let mut positions = [0i64; 3];
            for (version, cid) in [(12i16, 100), (18, 1000)] {
                let topic_id = if version >= 13 { topic_id_of(resource_id) } else { [0; 16] };
                let name = if version >= 13 { "" } else { "events" };
                let start = positions;
                let mut read: [Vec<String>; 3] = Default::default();
                // The full fetch makes the session and names every partition.
                let all: Vec<(i32, i64)> = (0..3).map(|p| (p as i32, positions[p])).collect();
                let r = kafka_fetch(&conn, cid, version, &session_fetch(0, 0, name, topic_id, &all)).await;
                assert_eq!(r.error_code, 0, "{r:?}");
                assert_ne!(r.session_id, 0, "a full fetch with epoch 0 makes a session");
                assert_eq!(named(&r), [0, 1, 2]);
                take(&r, (name, topic_id), &mut positions, &mut read);
                let id = r.session_id;
                let (mut epoch, mut asked) = (1, start);
                for round in 0..10 {
                    // Rounds 3 and 7 produce nothing: an answer without news names nothing.
                    let target = (round % 3) as usize;
                    let produced = round != 3 && round != 7;
                    if produced {
                        let value = format!("v{version}-r{round}");
                        root.produce("events", target as u32, native_batch(&[(1000, None, value.as_bytes())]))
                            .await
                            .unwrap();
                    }
                    // Only the partitions whose position moved since the last request are named, as Java's
                    // FetchSessionHandler names them.
                    let moved: Vec<(i32, i64)> =
                        (0..3).filter(|&p| positions[p] != asked[p]).map(|p| (p as i32, positions[p])).collect();
                    asked = positions;
                    let r =
                        kafka_fetch(&conn, cid + 1 + round, version, &session_fetch(id, epoch, name, topic_id, &moved))
                            .await;
                    assert_eq!((r.error_code, r.session_id), (0, id), "round {round}: {r:?}");
                    epoch += 1;
                    let want: Vec<i32> = if produced { vec![target as i32] } else { Vec::new() };
                    assert_eq!(named(&r), want, "round {round}: only the partition with news");
                    take(&r, (name, topic_id), &mut positions, &mut read);
                }
                // A consumer that seeks back is answered from there: records are news, though nothing else changed.
                let back = session_fetch(id, epoch, name, topic_id, &[(0, start[0])]);
                let r = kafka_fetch(&conn, cid + 40, version, &back).await;
                assert_eq!((r.error_code, named(&r)), (0, vec![0]), "{r:?}");
                epoch += 1;
                let want: Vec<Vec<String>> = (0..3)
                    .map(|p| {
                        (0..10i32)
                            .filter(|r| (r % 3) as usize == p && *r != 3 && *r != 7)
                            .map(|r| format!("v{version}-r{r}"))
                            .collect()
                    })
                    .collect();
                assert_eq!(read.to_vec(), want, "every record, once, from {start:?}");

                // Another principal naming the session finds none, and cannot end it.
                let bob = kafka_as(&rt, "c2", KAFKA_ADDR, "bob", "bob-pw").await;
                let r = kafka_fetch(&bob, cid + 50, version, &session_fetch(id, epoch, name, topic_id, &[])).await;
                assert_eq!((r.error_code, r.session_id), (FETCH_SESSION_ID_NOT_FOUND, 0));
                assert!(r.responses.is_empty());
                let r = kafka_fetch(&bob, cid + 51, version, &session_fetch(id, -1, name, topic_id, &all)).await;
                assert_eq!(r.session_id, 0, "epoch -1: no session");
                // A repeated epoch is refused; the right one goes on.
                let r = kafka_fetch(&conn, cid + 52, version, &session_fetch(id, epoch - 1, name, topic_id, &[])).await;
                assert_eq!((r.error_code, r.responses.len()), (INVALID_FETCH_SESSION_EPOCH, 0));
                let r = kafka_fetch(&conn, cid + 53, version, &session_fetch(id, epoch, name, topic_id, &[])).await;
                assert_eq!((r.error_code, r.session_id), (0, id), "{r:?}");
                // Epoch -1 closes it.
                let r = kafka_fetch(&conn, cid + 54, version, &session_fetch(id, -1, name, topic_id, &all)).await;
                assert_eq!((r.error_code, r.session_id, named(&r)), (0, 0, vec![0, 1, 2]), "a sessionless answer");
                let r = kafka_fetch(&conn, cid + 55, version, &session_fetch(id, epoch + 1, name, topic_id, &[])).await;
                assert_eq!(r.error_code, FETCH_SESSION_ID_NOT_FOUND);
            }
            stop(node).await;
        })
    });
}

/// A session caches positions, never a right: every fetch in it is checked again, both by the translation and by
/// the native handler it runs through, so a principal that lost its role reads nothing more.
#[test]
fn a_session_does_not_outlast_the_right_to_read() {
    lotse_sim::check_few_seeds(3, |seed| {
        Sim::new(seed).run(|rt| async move {
            let node = node(&rt, lotse_server::DEFAULT_TENANT).await;
            let root = native(&rt, "admin", "alice", "alice-pw", lotse_server::DEFAULT_TENANT);
            root.create_stream("events", 1, 1).await.unwrap();
            let tenant = lotse_server::DEFAULT_TENANT;
            let (reads, sees) =
                (user_binding("carol", role::CONSUMER, tenant), user_binding("carol", role::VIEWER, tenant));
            root.alter_role_bindings(vec![reads.clone(), sees.clone()], Vec::new()).await.unwrap();
            rt.sleep(TICK * 20).await;
            let first = root.produce("events", 0, native_batch(&[(1000, None, b"before")])).await.unwrap() as i64;

            let carol = kafka_as(&rt, "c1", KAFKA_ADDR, "carol", "carol-pw").await;
            let r = kafka_fetch(&carol, 10, 12, &session_fetch(0, 0, "events", [0; 16], &[(0, first)])).await;
            assert_ne!(r.session_id, 0, "{r:?}");
            let p = &r.responses[0].partitions[0];
            assert_eq!(p.error_code, 0, "{p:?}");
            let read: Vec<KRecord> =
                kafka_batches(p.records.as_deref().unwrap()).into_iter().flat_map(|b| b.records).collect();
            assert_eq!(values(&read), ["before"]);
            let (id, position) = (r.session_id, p.high_watermark);

            // Carol may still see the stream but no longer read it; new data arrives.
            root.alter_role_bindings(Vec::new(), vec![reads]).await.unwrap();
            rt.sleep(TICK * 20).await;
            root.produce("events", 0, native_batch(&[(1001, None, b"after")])).await.unwrap();
            let r = kafka_fetch(&carol, 11, 12, &session_fetch(id, 1, "events", [0; 16], &[(0, position)])).await;
            assert_eq!((r.error_code, r.session_id), (0, id), "the session goes on: {r:?}");
            assert_eq!(named(&r), [0], "the refusal is news");
            let p = &r.responses[0].partitions[0];
            assert_eq!(p.error_code, TOPIC_AUTHORIZATION_FAILED, "{p:?}");
            assert!(p.records.as_deref().unwrap_or_default().is_empty(), "no records: {p:?}");
            // And again, from the session alone.
            let r = kafka_fetch(&carol, 12, 12, &session_fetch(id, 2, "events", [0; 16], &[])).await;
            assert_eq!(r.responses[0].partitions[0].error_code, TOPIC_AUTHORIZATION_FAILED, "{r:?}");
            assert!(r.responses[0].partitions[0].records.as_deref().unwrap_or_default().is_empty());
            stop(node).await;
        })
    });
}

// Topics: CreateTopics, DeleteTopics, CreatePartitions and the topic configs (DescribeConfigs, AlterConfigs and
// IncrementalAlterConfigs). Every write is carried out by the metadata leader, forwarded from any node (ADR 0152).

use lotse_kafka::messages::alter_configs_request::{AlterConfigsResource, AlterableConfig};
use lotse_kafka::messages::create_partitions_request::{CreatePartitionsAssignment, CreatePartitionsTopic};
use lotse_kafka::messages::create_topics_request::{CreatableReplicaAssignment, CreatableTopic, CreatableTopicConfig};
use lotse_kafka::messages::delete_topics_request::DeleteTopicState;
use lotse_kafka::messages::describe_configs_request::DescribeConfigsResource;
use lotse_kafka::messages::describe_configs_response::{DescribeConfigsResourceResult, DescribeConfigsResult};
use lotse_kafka::messages::incremental_alter_configs_request as incremental;
use lotse_kafka::messages::{
    AlterConfigsRequest, AlterConfigsResponse, CreatePartitionsRequest, CreatePartitionsResponse, CreateTopicsRequest,
    CreateTopicsResponse, DeleteTopicsRequest, DeleteTopicsResponse, DescribeConfigsRequest, DescribeConfigsResponse,
    IncrementalAlterConfigsRequest, IncrementalAlterConfigsResponse,
};

const INVALID_TOPIC_EXCEPTION: i16 = 17;
const TOPIC_ALREADY_EXISTS: i16 = 36;
const INVALID_PARTITIONS: i16 = 37;
const INVALID_REPLICATION_FACTOR: i16 = 38;
const INVALID_CONFIG: i16 = 40;
const INVALID_REQUEST: i16 = 42;

/// Kafka's config resource type of a topic, and of a broker.
const TOPIC: i8 = 2;
const BROKER: i8 = 4;
/// Kafka's config sources: a topic's own value, and the default.
const DYNAMIC_TOPIC_CONFIG: i8 = 1;
const DEFAULT_CONFIG: i8 = 5;
/// IncrementalAlterConfigs' operations.
const SET: i8 = 0;
const DELETE: i8 = 1;
const APPEND: i8 = 2;

fn creatable(name: &str, partitions: i32, replication: i16, configs: &[(&str, &str)]) -> CreatableTopic {
    CreatableTopic {
        name: name.into(),
        num_partitions: partitions,
        replication_factor: replication,
        configs: configs
            .iter()
            .map(|(n, v)| CreatableTopicConfig {
                name: n.to_string(),
                value: Some(v.to_string()),
                ..Default::default()
            })
            .collect(),
        ..Default::default()
    }
}

/// `CreateTopics` v7.
async fn create_topics(
    conn: &SimConn,
    id: i32,
    topics: Vec<CreatableTopic>,
    validate_only: bool,
) -> CreateTopicsResponse {
    let req = CreateTopicsRequest { topics, timeout_ms: 30_000, validate_only, ..Default::default() };
    send(conn, 19, 7, id, 5, &req).await;
    answer(conn, id, 7, true).await
}

/// `DeleteTopics` v6.
async fn delete_topics(conn: &SimConn, id: i32, topics: Vec<DeleteTopicState>) -> DeleteTopicsResponse {
    let req = DeleteTopicsRequest { topics, timeout_ms: 30_000, ..Default::default() };
    send(conn, 20, 6, id, 4, &req).await;
    answer(conn, id, 6, true).await
}

fn by_name(name: &str) -> DeleteTopicState {
    DeleteTopicState { name: Some(name.into()), topic_id: [0; 16], ..Default::default() }
}

fn by_id(id: [u8; 16]) -> DeleteTopicState {
    DeleteTopicState { name: None, topic_id: id, ..Default::default() }
}

/// `CreatePartitions` v3 for one topic.
async fn create_partitions(
    conn: &SimConn,
    id: i32,
    name: &str,
    count: i32,
    assignments: Option<Vec<CreatePartitionsAssignment>>,
    validate_only: bool,
) -> CreatePartitionsResponse {
    let topics = vec![CreatePartitionsTopic { name: name.into(), count, assignments, ..Default::default() }];
    let req = CreatePartitionsRequest { topics, timeout_ms: 30_000, validate_only, ..Default::default() };
    send(conn, 37, 3, id, 2, &req).await;
    answer(conn, id, 3, true).await
}

/// `DescribeConfigs` v4 of one resource.
async fn describe_configs(conn: &SimConn, id: i32, resource_type: i8, name: &str) -> DescribeConfigsResult {
    let resources = vec![DescribeConfigsResource {
        resource_type,
        resource_name: name.into(),
        configuration_keys: None,
        ..Default::default()
    }];
    let req = DescribeConfigsRequest {
        resources,
        include_synonyms: false,
        include_documentation: false,
        ..Default::default()
    };
    send(conn, 32, 4, id, 4, &req).await;
    let mut r: DescribeConfigsResponse = answer(conn, id, 4, true).await;
    assert_eq!(r.results.len(), 1, "{r:?}");
    r.results.remove(0)
}

fn kafka_config<'a>(r: &'a DescribeConfigsResult, name: &str) -> &'a DescribeConfigsResourceResult {
    r.configs.iter().find(|c| c.name == name).unwrap_or_else(|| panic!("{name} in {r:?}"))
}

/// `IncrementalAlterConfigs` v1 of one topic: `(name, operation, value)`.
async fn alter_incrementally(
    conn: &SimConn,
    id: i32,
    name: &str,
    ops: &[(&str, i8, Option<&str>)],
    validate_only: bool,
) -> (i16, Option<String>) {
    let configs = ops
        .iter()
        .map(|(n, op, v)| incremental::AlterableConfig {
            name: n.to_string(),
            config_operation: *op,
            value: v.map(str::to_string),
            ..Default::default()
        })
        .collect();
    let resources = vec![incremental::AlterConfigsResource {
        resource_type: TOPIC,
        resource_name: name.into(),
        configs,
        ..Default::default()
    }];
    send(conn, 44, 1, id, 1, &IncrementalAlterConfigsRequest { resources, validate_only, ..Default::default() }).await;
    let r: IncrementalAlterConfigsResponse = answer(conn, id, 1, true).await;
    assert_eq!(r.responses.len(), 1, "{r:?}");
    assert_eq!((r.responses[0].resource_type, r.responses[0].resource_name.as_str()), (TOPIC, name));
    (r.responses[0].error_code, r.responses[0].error_message.clone())
}

/// A native config of `name`: its value and source.
async fn native_config(c: &Client<SimRuntime>, stream: &str, key: &str) -> Option<(String, u8)> {
    let all = c.describe_configs(stream).await.unwrap();
    all.into_iter().find(|e| e.key == key).map(|e| (e.value, e.source))
}

const NATIVE_DEFAULT: u8 = lotse_proto::config_source::DEFAULT;
const NATIVE_DYNAMIC: u8 = lotse_proto::config_source::DYNAMIC;

/// One node for the default tenant at cluster version 0.5, a native client and a Kafka connection as alice.
async fn topics_node(rt: &SimRuntime) -> (Node<SimRuntime>, Client<SimRuntime>, SimConn) {
    let node = node(rt, lotse_server::DEFAULT_TENANT).await;
    let root = native(rt, "admin", "alice", "alice-pw", lotse_server::DEFAULT_TENANT);
    cluster_version_is(rt, &root, lotse_proto::cluster_version::of(0, 5)).await;
    let conn = kafka_as(rt, "c1", KAFKA_ADDR, "alice", "alice-pw").await;
    (node, root, conn)
}

async fn resource_id_of(root: &Client<SimRuntime>, name: &str) -> Option<u64> {
    let m = root.metadata(&[name]).await.unwrap();
    (m.resources[0].error == lotse_proto::ErrorCode::NONE).then_some(m.resources[0].resource_id)
}

#[test]
fn create_topics_with_configs_shows_them_to_native_clients() {
    lotse_sim::check_few_seeds(3, |seed| {
        Sim::new(seed).run(|rt| async move {
            let (node, root, conn) = topics_node(&rt).await;
            let orders = creatable(
                "orders",
                3,
                -1,
                &[("retention.ms", "3600000"), ("cleanup.policy", "compact"), ("compression.type", "zstd")],
            );
            let r = create_topics(&conn, 4, vec![orders, creatable("plain", -1, -1, &[])], false).await;
            let made = &r.topics[0];
            assert_eq!((made.name.as_str(), made.error_code), ("orders", 0), "{made:?}");
            assert_eq!((made.num_partitions, made.replication_factor), (3, 1), "one node: one replica");
            let id = resource_id_of(&root, "orders").await.expect("a native client sees the stream");
            assert_eq!(made.topic_id, topic_id_of(id));
            let configs = made.configs.as_ref().expect("the configs from version 5");
            let shown = |n: &str| configs.iter().find(|c| c.name == n).map(|c| (c.value.clone(), c.config_source));
            assert_eq!(shown("retention.ms"), Some((Some("3600000".into()), DYNAMIC_TOPIC_CONFIG)));
            assert_eq!(shown("compression.type"), Some((Some("zstd".into()), DYNAMIC_TOPIC_CONFIG)));
            assert_eq!(shown("min.insync.replicas"), Some((Some("1".into()), DEFAULT_CONFIG)));
            let plain = &r.topics[1];
            assert_eq!((plain.error_code, plain.num_partitions, plain.replication_factor), (0, 1, 1), "the defaults");

            // A native client sees the stream with its settings and the stored config.
            let native_view = root.metadata(&["orders"]).await.unwrap();
            assert_eq!(native_view.resources[0].partitions.len(), 3);
            assert_eq!(native_config(&root, "orders", "retention.ms").await, Some(("3600000".into(), NATIVE_DYNAMIC)));
            assert_eq!(
                native_config(&root, "orders", "cleanup.policy").await,
                Some(("compact".into(), NATIVE_DYNAMIC))
            );
            assert_eq!(native_config(&root, "orders", "compression.type").await, Some(("zstd".into(), NATIVE_DYNAMIC)));

            // Kafka's DescribeConfigs: every documented config, each with where its value comes from.
            let d = describe_configs(&conn, 5, TOPIC, "orders").await;
            assert_eq!(d.error_code, 0, "{d:?}");
            assert_eq!(d.configs.len(), 37, "Kafka 4.4.0's topic configs");
            let c = kafka_config(&d, "compression.type");
            assert_eq!((c.value.as_deref(), c.config_source, c.config_type), (Some("zstd"), DYNAMIC_TOPIC_CONFIG, 2));
            let c = kafka_config(&d, "cleanup.policy");
            assert_eq!((c.value.as_deref(), c.config_source), (Some("compact"), DYNAMIC_TOPIC_CONFIG));
            let c = kafka_config(&d, "preallocate");
            assert_eq!((c.value.as_deref(), c.config_source), (Some("false"), DEFAULT_CONFIG));
            assert_eq!(kafka_config(&d, "retention.bytes").config_source, DEFAULT_CONFIG);

            // Refusals, each with Kafka's code; nothing of them is created.
            let r = create_topics(
                &conn,
                6,
                vec![
                    creatable("orders", 1, 1, &[]),
                    creatable("bad name!", 1, 1, &[]),
                    creatable("nope", 1, 1, &[("nope", "1")]),
                    creatable("zero", 0, 1, &[]),
                    creatable("wide", 1, 3, &[]),
                    creatable("short", 1, 1, &[("compression.type", "brotli")]),
                    creatable("again", 1, 1, &[]),
                    creatable("again", 1, 1, &[]),
                ],
                false,
            )
            .await;
            let codes: Vec<(&str, i16)> = r.topics.iter().map(|t| (t.name.as_str(), t.error_code)).collect();
            assert_eq!(
                codes,
                [
                    ("orders", TOPIC_ALREADY_EXISTS),
                    ("bad name!", INVALID_TOPIC_EXCEPTION),
                    ("nope", INVALID_CONFIG),
                    ("zero", INVALID_PARTITIONS),
                    ("wide", INVALID_REPLICATION_FACTOR),
                    ("short", INVALID_CONFIG),
                    ("again", INVALID_REQUEST),
                    ("again", INVALID_REQUEST),
                ]
            );
            assert_eq!(r.topics[2].error_message.as_deref(), Some("Unknown topic config name: nope"));
            for name in ["nope", "zero", "wide", "short", "again"] {
                assert_eq!(resource_id_of(&root, name).await, None, "{name} was not created");
            }
            stop(node).await;
        })
    });
}

#[test]
fn create_topics_validate_only_writes_nothing() {
    lotse_sim::check_few_seeds(3, |seed| {
        Sim::new(seed).run(|rt| async move {
            let (node, root, conn) = topics_node(&rt).await;
            let r = create_topics(&conn, 4, vec![creatable("dry", 2, -1, &[("compression.type", "lz4")])], true).await;
            let t = &r.topics[0];
            assert_eq!((t.error_code, t.num_partitions, t.replication_factor), (0, 2, 1), "{t:?}");
            let r = create_topics(&conn, 5, vec![creatable("dry", 2, -1, &[("nope", "1")])], true).await;
            assert_eq!(r.topics[0].error_code, INVALID_CONFIG, "checked as a real create is");
            root.alter_role_bindings(vec![user_binding("bob", role::VIEWER, lotse_server::DEFAULT_TENANT)], Vec::new())
                .await
                .unwrap();
            rt.sleep(TICK * 20).await;
            let bob = kafka_as(&rt, "c2", KAFKA_ADDR, "bob", "bob-pw").await;
            let r = create_topics(&bob, 4, vec![creatable("dry", 2, -1, &[])], true).await;
            assert_eq!(r.topics[0].error_code, TOPIC_AUTHORIZATION_FAILED, "and as to who may");
            rt.sleep(TICK * 50).await;
            assert_eq!(resource_id_of(&root, "dry").await, None, "nothing was created");
            stop(node).await;
        })
    });
}

#[test]
fn manual_assignments_are_refused_for_now() {
    lotse_sim::check_few_seeds(2, |seed| {
        Sim::new(seed).run(|rt| async move {
            let (node, root, conn) = topics_node(&rt).await;
            let mut placed = creatable("placed", -1, -1, &[]);
            placed.assignments =
                vec![CreatableReplicaAssignment { partition_index: 0, broker_ids: vec![1], ..Default::default() }];
            let r = create_topics(&conn, 4, vec![placed], false).await;
            assert_eq!(r.topics[0].error_code, INVALID_REQUEST);
            let why = r.topics[0].error_message.clone().unwrap_or_default();
            assert!(why.contains("AlterPartitionReassignments"), "{why}");
            root.create_stream("grow", 1, 1).await.unwrap();
            let manual = Some(vec![CreatePartitionsAssignment { broker_ids: vec![1], ..Default::default() }]);
            let r = create_partitions(&conn, 5, "grow", 2, manual, false).await;
            assert_eq!(r.results[0].error_code, INVALID_REQUEST, "{r:?}");
            rt.sleep(TICK * 20).await;
            assert_eq!(resource_id_of(&root, "placed").await, None);
            assert_eq!(root.metadata(&["grow"]).await.unwrap().resources[0].partitions.len(), 1);
            stop(node).await;
        })
    });
}

#[test]
fn delete_topics_by_id() {
    lotse_sim::check_few_seeds(3, |seed| {
        Sim::new(seed).run(|rt| async move {
            let (node, root, conn) = topics_node(&rt).await;
            let gone = root.create_stream("gone", 1, 1).await.unwrap();
            root.create_stream("named", 1, 1).await.unwrap();
            rt.sleep(TICK * 20).await;
            let r = delete_topics(&conn, 4, vec![by_id(topic_id_of(gone)), by_name("named")]).await;
            let got: Vec<(Option<&str>, [u8; 16], i16)> =
                r.responses.iter().map(|t| (t.name.as_deref(), t.topic_id, t.error_code)).collect();
            assert_eq!(got[0], (Some("gone"), topic_id_of(gone), 0), "{r:?}");
            assert_eq!((got[1].0, got[1].2), (Some("named"), 0));
            assert_eq!(resource_id_of(&root, "gone").await, None, "deleted");
            assert_eq!(resource_id_of(&root, "named").await, None, "deleted");
            // Once more: unknown, by id and by name.
            let r = delete_topics(&conn, 5, vec![by_id(topic_id_of(gone)), by_name("named")]).await;
            assert_eq!(r.responses[0].error_code, UNKNOWN_TOPIC_ID);
            assert_eq!(r.responses[0].name, None, "an id it does not know gets no name");
            assert_eq!(r.responses[1].error_code, UNKNOWN_TOPIC_OR_PARTITION);
            // Version 5 names topics only.
            root.create_stream("old", 1, 1).await.unwrap();
            let req = DeleteTopicsRequest { topic_names: vec!["old".into()], timeout_ms: 30_000, ..Default::default() };
            send(&conn, 20, 5, 6, 4, &req).await;
            let r: DeleteTopicsResponse = answer(&conn, 6, 5, true).await;
            assert_eq!((r.responses[0].name.as_deref(), r.responses[0].error_code), (Some("old"), 0));
            stop(node).await;
        })
    });
}

#[test]
fn create_partitions_raises_the_count() {
    lotse_sim::check_few_seeds(3, |seed| {
        Sim::new(seed).run(|rt| async move {
            let (node, root, conn) = topics_node(&rt).await;
            root.create_stream("grow", 1, 1).await.unwrap();
            rt.sleep(TICK * 20).await;
            let r = create_partitions(&conn, 4, "grow", 3, None, false).await;
            assert_eq!((r.results[0].name.as_str(), r.results[0].error_code), ("grow", 0), "{r:?}");
            assert_eq!(root.metadata(&["grow"]).await.unwrap().resources[0].partitions.len(), 3);
            let r = create_partitions(&conn, 5, "grow", 2, None, false).await;
            assert_eq!(r.results[0].error_code, INVALID_PARTITIONS, "fewer than it has");
            let r = create_partitions(&conn, 6, "grow", 5, None, true).await;
            assert_eq!(r.results[0].error_code, 0, "would be taken");
            let r = create_partitions(&conn, 7, "missing", 5, None, false).await;
            assert_eq!(r.results[0].error_code, UNKNOWN_TOPIC_OR_PARTITION);
            rt.sleep(TICK * 20).await;
            assert_eq!(root.metadata(&["grow"]).await.unwrap().resources[0].partitions.len(), 3, "validated only");
            stop(node).await;
        })
    });
}

#[test]
fn incremental_alter_configs_sets_and_deletes() {
    lotse_sim::check_few_seeds(3, |seed| {
        Sim::new(seed).run(|rt| async move {
            let (node, root, conn) = topics_node(&rt).await;
            let r = create_topics(&conn, 4, vec![creatable("conf", 1, 1, &[("retention.ms", "3600000")])], false).await;
            assert_eq!(r.topics[0].error_code, 0);
            let ops = [
                ("retention.bytes", SET, Some("1048576")),
                ("compression.type", SET, Some("lz4")),
                ("segment.ms", SET, Some("120000")),
                ("retention.ms", DELETE, None),
                ("cleanup.policy", APPEND, Some("compact")),
            ];
            assert_eq!(alter_incrementally(&conn, 5, "conf", &ops, false).await, (0, None));
            assert_eq!(native_config(&root, "conf", "retention.bytes").await, Some(("1048576".into(), NATIVE_DYNAMIC)));
            assert_eq!(native_config(&root, "conf", "retention.ms").await.map(|c| c.1), Some(NATIVE_DEFAULT));
            assert_eq!(native_config(&root, "conf", "segment.ms").await, Some(("120000".into(), NATIVE_DYNAMIC)));
            assert_eq!(
                native_config(&root, "conf", "cleanup.policy").await,
                Some(("compact,delete".into(), NATIVE_DYNAMIC)),
                "appended to the default"
            );
            assert_eq!(native_config(&root, "conf", "compression.type").await, Some(("lz4".into(), NATIVE_DYNAMIC)));
            let d = describe_configs(&conn, 6, TOPIC, "conf").await;
            assert_eq!(kafka_config(&d, "compression.type").value.as_deref(), Some("lz4"));
            assert_eq!(kafka_config(&d, "segment.ms").config_source, DYNAMIC_TOPIC_CONFIG);

            // A stored config deleted: back to Kafka's default.
            assert_eq!(alter_incrementally(&conn, 7, "conf", &[("compression.type", DELETE, None)], false).await.0, 0);
            let d = describe_configs(&conn, 8, TOPIC, "conf").await;
            let c = kafka_config(&d, "compression.type");
            assert_eq!((c.value.as_deref(), c.config_source), (Some("producer"), DEFAULT_CONFIG));
            assert_eq!(native_config(&root, "conf", "compression.type").await, None);

            // Refusals change nothing.
            let (code, _) =
                alter_incrementally(&conn, 9, "conf", &[("compression.type", APPEND, Some("gzip"))], false).await;
            assert_eq!(code, INVALID_CONFIG, "only lists take APPEND");
            let (code, _) =
                alter_incrementally(&conn, 10, "conf", &[("compression.type", 7, Some("gzip"))], false).await;
            assert_eq!(code, INVALID_REQUEST, "no such operation");
            let (code, why) = alter_incrementally(&conn, 11, "conf", &[("nope", SET, Some("1"))], false).await;
            assert_eq!((code, why.as_deref()), (INVALID_CONFIG, Some("Unknown topic config name: nope")));
            let (code, _) = alter_incrementally(&conn, 12, "conf", &[("retention.ms", SET, Some("-7"))], false).await;
            assert_eq!(code, INVALID_CONFIG);
            let (code, _) = alter_incrementally(&conn, 13, "conf", &[("preallocate", SET, Some("true"))], true).await;
            assert_eq!(code, 0, "validated");
            assert_eq!(native_config(&root, "conf", "preallocate").await, None, "and not written");
            let (code, _) =
                alter_incrementally(&conn, 14, "missing", &[("preallocate", SET, Some("true"))], false).await;
            assert_eq!(code, UNKNOWN_TOPIC_OR_PARTITION);
            // A broker's configs come later.
            let d = describe_configs(&conn, 15, BROKER, "1").await;
            assert_eq!(d.error_code, INVALID_REQUEST);

            // AlterConfigs replaces a topic's own configs: what it does not name returns to the default.
            let set = vec![AlterableConfig {
                name: "retention.ms".into(),
                value: Some("7200000".into()),
                ..Default::default()
            }];
            let resources = vec![AlterConfigsResource {
                resource_type: TOPIC,
                resource_name: "conf".into(),
                configs: set,
                ..Default::default()
            }];
            send(&conn, 33, 2, 16, 2, &AlterConfigsRequest { resources, validate_only: false, ..Default::default() })
                .await;
            let r: AlterConfigsResponse = answer(&conn, 16, 2, true).await;
            assert_eq!(r.responses[0].error_code, 0, "{r:?}");
            assert_eq!(native_config(&root, "conf", "retention.ms").await, Some(("7200000".into(), NATIVE_DYNAMIC)));
            assert_eq!(native_config(&root, "conf", "retention.bytes").await.map(|c| c.1), Some(NATIVE_DEFAULT));
            assert_eq!(native_config(&root, "conf", "segment.ms").await.map(|c| c.1), Some(NATIVE_DEFAULT));
            assert_eq!(native_config(&root, "conf", "cleanup.policy").await.map(|c| c.1), Some(NATIVE_DEFAULT));
            stop(node).await;
        })
    });
}

#[test]
fn a_stored_config_is_reported_but_changes_nothing() {
    lotse_sim::check_few_seeds(2, |seed| {
        Sim::new(seed).run(|rt| async move {
            let (node, root, conn) = topics_node(&rt).await;
            root.create_stream("times", 1, 1).await.unwrap();
            rt.sleep(TICK * 20).await;
            let ops = [("message.timestamp.type", SET, Some("LogAppendTime"))];
            assert_eq!(alter_incrementally(&conn, 4, "times", &ops, false).await.0, 0);
            let d = describe_configs(&conn, 5, TOPIC, "times").await;
            let c = kafka_config(&d, "message.timestamp.type");
            assert_eq!(
                (c.value.as_deref(), c.config_source),
                (Some("LogAppendTime"), DYNAMIC_TOPIC_CONFIG),
                "reported"
            );
            // Kafka would stamp the broker's time; Lotse keeps the producer's.
            let r = produce(&conn, 6, 9, &produce_to("times", 0, Some(one(b"v")), -1, 5000)).await;
            assert_eq!(only(&r).error_code, 0);
            let read = native_records(&root, "times", 0).await;
            assert_eq!(read.iter().map(|r| r.timestamp).collect::<Vec<_>>(), [1000], "changes nothing");
            stop(node).await;
        })
    });
}

#[test]
fn stored_configs_need_0_5() {
    lotse_sim::check_few_seeds(2, |seed| {
        Sim::new(seed).run(|rt| async move {
            use lotse_proto::cluster_version::of;
            let old = lotse_server::version::Versions { release: "0.4.2".into(), oldest: of(0, 3), newest: of(0, 4) };
            let host = rt.node("n1").with_identity(Some(PeerIdentity::Node(1)));
            let node = node_at(&rt, &host, old).await;
            let root = native(&rt, "admin", "alice", "alice-pw", lotse_server::DEFAULT_TENANT);
            cluster_version_is(&rt, &root, of(0, 4)).await;
            root.create_stream("old", 1, 1).await.unwrap();
            rt.sleep(TICK * 20).await;
            let conn = kafka_as(&rt, "c1", KAFKA_ADDR, "alice", "alice-pw").await;
            let (code, why) =
                alter_incrementally(&conn, 4, "old", &[("compression.type", SET, Some("zstd"))], false).await;
            assert_eq!(code, UNSUPPORTED_VERSION, "a 0.4 node could not read it");
            assert!(why.is_some_and(|w| w.contains("0.5")), "the refusal says from when");
            let r =
                create_topics(&conn, 5, vec![creatable("fresh", 1, 1, &[("compression.type", "zstd")])], false).await;
            assert_eq!(r.topics[0].error_code, UNSUPPORTED_VERSION);
            assert_eq!(resource_id_of(&root, "fresh").await, None, "not created without its configs");
            // Checked before anything is sent, so validate_only says the same.
            let (code, _) =
                alter_incrementally(&conn, 7, "old", &[("compression.type", SET, Some("zstd"))], true).await;
            assert_eq!(code, UNSUPPORTED_VERSION, "validated as a write is");
            let r = create_topics(&conn, 8, vec![creatable("dry", 1, 1, &[("compression.type", "zstd")])], true).await;
            assert_eq!(r.topics[0].error_code, UNSUPPORTED_VERSION);
            // A native setting needs nothing new.
            assert_eq!(alter_incrementally(&conn, 6, "old", &[("retention.ms", SET, Some("60000"))], false).await.0, 0);
            // A native client is refused the same: the metadata leader checks it too.
            let unsupported = |r: Result<_, lotse_client::ClientError>| {
                matches!(
                    r,
                    Err(lotse_client::ClientError::Broker { code: lotse_proto::ErrorCode::UNSUPPORTED_VERSION, .. })
                )
            };
            assert!(unsupported(root.alter_configs("old", &[("compression.type", "zstd")], &[]).await));
            let created = root.create_stream_with("native", 1, 1, &[("compression.type", "zstd")]).await;
            assert!(unsupported(created.map(|_| ())));
            assert_eq!(resource_id_of(&root, "native").await, None);
            stop(node).await;
        })
    });
}

#[test]
fn a_topic_the_principal_may_not_see_is_unknown() {
    lotse_sim::check_few_seeds(2, |seed| {
        Sim::new(seed).run(|rt| async move {
            let (node, root, _) = topics_node(&rt).await;
            let secret = root.create_stream("secret", 1, 1).await.unwrap();
            root.create_stream("mine-a", 1, 1).await.unwrap();
            let carol = RoleBindingData {
                prefix: "mine-".into(),
                ..user_binding("carol", role::TENANT_ADMIN, lotse_server::DEFAULT_TENANT)
            };
            let bob = user_binding("bob", role::VIEWER, lotse_server::DEFAULT_TENANT);
            root.alter_role_bindings(vec![carol, bob], Vec::new()).await.unwrap();
            rt.sleep(TICK * 20).await;

            // Carol administers mine-* and does not see `secret`: it is unknown to her, by name and by id.
            let c = kafka_as(&rt, "c2", KAFKA_ADDR, "carol", "carol-pw").await;
            let r = delete_topics(&c, 4, vec![by_name("secret"), by_id(topic_id_of(secret))]).await;
            assert_eq!(
                (r.responses[0].error_code, r.responses[1].error_code),
                (UNKNOWN_TOPIC_OR_PARTITION, UNKNOWN_TOPIC_ID)
            );
            assert_eq!(r.responses[1].name, None, "no name for an id she may not see");
            let d = describe_configs(&c, 5, TOPIC, "secret").await;
            assert_eq!((d.error_code, d.configs.len()), (UNKNOWN_TOPIC_OR_PARTITION, 0));
            let (code, _) = alter_incrementally(&c, 6, "secret", &[("preallocate", SET, Some("true"))], false).await;
            assert_eq!(code, UNKNOWN_TOPIC_OR_PARTITION);
            let r = create_partitions(&c, 7, "secret", 4, None, false).await;
            assert_eq!(r.results[0].error_code, UNKNOWN_TOPIC_OR_PARTITION);
            let r = create_topics(&c, 8, vec![creatable("secret", 1, 1, &[])], false).await;
            assert_eq!(r.topics[0].error_code, TOPIC_AUTHORIZATION_FAILED, "she may not create the name either");
            // Her own she changes.
            let (code, _) = alter_incrementally(&c, 9, "mine-a", &[("preallocate", SET, Some("true"))], false).await;
            assert_eq!(code, 0);

            // Bob sees every topic and may change none: refused as Kafka refuses, since he sees the name.
            let b = kafka_as(&rt, "c3", KAFKA_ADDR, "bob", "bob-pw").await;
            let r = delete_topics(&b, 4, vec![by_name("secret")]).await;
            assert_eq!(r.responses[0].error_code, TOPIC_AUTHORIZATION_FAILED);
            let (code, _) = alter_incrementally(&b, 5, "secret", &[("preallocate", SET, Some("true"))], false).await;
            assert_eq!(code, TOPIC_AUTHORIZATION_FAILED);
            let d = describe_configs(&b, 6, TOPIC, "secret").await;
            assert_eq!(d.error_code, 0, "a viewer reads configs");
            // An alter that would change nothing still needs the right to alter: authorization comes first.
            let (code, _) = alter_incrementally(&b, 7, "mine-a", &[], false).await;
            assert_eq!(code, TOPIC_AUTHORIZATION_FAILED, "a viewer's no-op alter is refused");

            rt.sleep(TICK * 20).await;
            assert!(resource_id_of(&root, "secret").await.is_some(), "nothing was deleted");
            assert_eq!(native_config(&root, "secret", "preallocate").await, None, "nor changed");

            // Every refused write is in the audit log as denied, with who asked and from where; carol's name the
            // topic she may not see only there.
            let denied = |log: &[lotse_proto::AuditRecord], who: &str, action: &str, peer: &str| {
                log.iter().any(|r| {
                    r.kind == "denied"
                        && r.principal == who
                        && r.action == action
                        && r.resource == "secret"
                        && r.tenant == lotse_server::DEFAULT_TENANT
                        && r.peer.starts_with(peer)
                })
            };
            let all = |log: &[lotse_proto::AuditRecord]| {
                denied(log, "user:carol", "DeleteResource", "c2")
                    && denied(log, "user:carol", "AlterConfigs", "c2")
                    && denied(log, "user:carol", "CreatePartitions", "c2")
                    && denied(log, "user:bob", "DeleteResource", "c3")
                    && denied(log, "user:bob", "AlterConfigs", "c3")
                    && log.iter().any(|r| {
                        r.kind == "denied"
                            && r.principal == "user:bob"
                            && r.action == "AlterConfigs"
                            && r.resource == "mine-a"
                    })
            };
            let mut log = Vec::new();
            for _ in 0..300 {
                log = audit_log(&root).await;
                if all(&log) {
                    break;
                }
                rt.sleep(TICK * 10).await;
            }
            assert!(all(&log), "the refused writes are recorded: {log:?}");
            stop(node).await;
        })
    });
}

#[test]
fn changing_a_topic_s_configs_is_in_the_audit_log() {
    lotse_sim::check_few_seeds(2, |seed| {
        Sim::new(seed).run(|rt| async move {
            let (node, root, conn) = topics_node(&rt).await;
            let r =
                create_topics(&conn, 4, vec![creatable("audited", 1, 1, &[("compression.type", "gzip")])], false).await;
            assert_eq!(r.topics[0].error_code, 0);
            let ops = [("compression.type", SET, Some("zstd")), ("retention.ms", SET, Some("60000"))];
            assert_eq!(alter_incrementally(&conn, 5, "audited", &ops, false).await.0, 0);
            let found = |log: &[lotse_proto::AuditRecord], action: &str, after: &str| {
                log.iter().any(|r| {
                    r.kind == "change"
                        && r.principal == "user:alice"
                        && r.action == action
                        && r.resource == "audited"
                        && r.tenant == lotse_server::DEFAULT_TENANT
                        && r.after.contains(after)
                })
            };
            let mut log = Vec::new();
            for _ in 0..300 {
                log = audit_log(&root).await;
                if found(&log, "alter_topic", "zstd") {
                    break;
                }
                rt.sleep(TICK * 10).await;
            }
            assert!(found(&log, "create_topic", "gzip"), "the create, with its configs: {log:?}");
            let changed = log.iter().find(|r| r.action == "alter_topic").expect("the change is recorded");
            assert!(
                changed.after.contains("zstd") && changed.after.contains("60000"),
                "one record for both: {changed:?}"
            );
            assert!(changed.before.contains("gzip"), "with what it was: {changed:?}");
            assert_eq!(log.iter().filter(|r| r.action == "alter_topic").count(), 1, "one change, one record");
            stop(node).await;
        })
    });
}

#[test]
fn topic_writes_work_from_any_node() {
    lotse_sim::check_few_seeds(2, |seed| {
        Sim::new(seed).run(|rt| async move {
            let nodes = cluster(&rt, |_| Default::default()).await;
            let root = cluster_admin(&rt);
            cluster_version_is(&rt, &root, lotse_proto::cluster_version::of(0, 5)).await;
            let leader = metadata_leader(&rt, &nodes).await;
            let other = (1..=NODES).find(|n| *n != leader).unwrap();
            let conn = kafka_as(&rt, "c1", &format!("n{other}:9092"), "alice", "alice-pw").await;

            let r = create_topics(&conn, 4, vec![creatable("far", 2, 3, &[("compression.type", "zstd")])], false).await;
            assert_eq!(r.topics[0].error_code, 0, "{r:?}");
            assert_eq!((r.topics[0].num_partitions, r.topics[0].replication_factor), (2, 3));
            // At once, as an admin client does: the metadata leader resolves the name.
            let r = create_partitions(&conn, 5, "far", 3, None, false).await;
            assert_eq!(r.results[0].error_code, 0, "{r:?}");
            let ops = [("retention.ms", SET, Some("60000")), ("preallocate", SET, Some("true"))];
            assert_eq!(alter_incrementally(&conn, 6, "far", &ops, false).await, (0, None));
            // Read from this node, which follows the metadata group.
            let mut seen = None;
            for id in 7..200 {
                let d = describe_configs(&conn, id, TOPIC, "far").await;
                if d.error_code == 0 && kafka_config(&d, "preallocate").value.as_deref() == Some("true") {
                    seen = Some(d);
                    break;
                }
                rt.sleep(TICK * 5).await;
            }
            let d = seen.expect("the follower shows the change");
            assert_eq!(kafka_config(&d, "retention.ms").value.as_deref(), Some("60000"));
            assert_eq!(root.metadata(&["far"]).await.unwrap().resources[0].partitions.len(), 3);
            let r = delete_topics(&conn, 300, vec![by_name("far")]).await;
            assert_eq!(r.responses[0].error_code, 0, "{r:?}");
            // Any node the native client asks shows it gone once it has applied the delete.
            let mut gone = false;
            for _ in 0..200 {
                if resource_id_of(&root, "far").await.is_none() {
                    gone = true;
                    break;
                }
                rt.sleep(TICK * 5).await;
            }
            assert!(gone, "deleted");
            stop_all(nodes).await;
        })
    });
}

#[test]
fn below_0_5_a_topic_write_from_another_node_asks_again() {
    lotse_sim::check_few_seeds(2, |seed| {
        Sim::new(seed).run(|rt| async move {
            use lotse_proto::cluster_version::of;
            let old = lotse_server::version::Versions { release: "0.4.2".into(), oldest: of(0, 3), newest: of(0, 4) };
            let nodes = cluster(&rt, |id| if id == 4 { old.clone() } else { Default::default() }).await;
            let root = cluster_admin(&rt);
            cluster_version_is(&rt, &root, of(0, 4)).await;
            let leader = metadata_leader(&rt, &nodes).await;
            let other = (1..NODES).find(|n| *n != leader).unwrap();
            let conn = kafka_as(&rt, "c1", &format!("n{other}:9092"), "alice", "alice-pw").await;
            // Refused before anything was written: LEADER_NOT_AVAILABLE, which a Kafka client retries.
            let r = create_topics(&conn, 4, vec![creatable("fresh", 1, 1, &[])], false).await;
            assert_eq!(r.topics[0].error_code, LEADER_NOT_AVAILABLE, "{r:?}");
            assert_eq!(resource_id_of(&root, "fresh").await, None);
            stop_all(nodes).await;
        })
    });
}

/// A listener reaches only its own tenant's topics (AGENTS.md rule 8): a stream of another tenant is unknown through
/// it, whatever the principal may do there.
#[test]
fn another_tenant_s_topic_is_unknown_through_a_listener() {
    lotse_sim::check_few_seeds(2, |seed| {
        Sim::new(seed).run(|rt| async move {
            let node = node_with(&rt, two_listeners()).await;
            let root = native(&rt, "admin", "alice", "alice-pw", "payments");
            cluster_version_is(&rt, &root, lotse_proto::cluster_version::of(0, 5)).await;
            root.create_tenant("payments").await.unwrap();
            root.create_tenant("billing").await.unwrap();
            let billing = native(&rt, "admin", "alice", "alice-pw", "billing");
            let theirs = billing.create_stream("theirs", 1, 1).await.unwrap();
            rt.sleep(TICK * 20).await;

            // Alice administers the cluster, through the payments listener.
            let conn = kafka_as(&rt, "c1", "n1:9092", "alice", "alice-pw").await;
            let r = delete_topics(&conn, 4, vec![by_name("theirs"), by_id(topic_id_of(theirs))]).await;
            assert_eq!(
                (r.responses[0].error_code, r.responses[1].error_code),
                (UNKNOWN_TOPIC_OR_PARTITION, UNKNOWN_TOPIC_ID)
            );
            assert_eq!(describe_configs(&conn, 5, TOPIC, "theirs").await.error_code, UNKNOWN_TOPIC_OR_PARTITION);
            let (code, _) = alter_incrementally(&conn, 6, "theirs", &[("preallocate", SET, Some("true"))], false).await;
            assert_eq!(code, UNKNOWN_TOPIC_OR_PARTITION);
            let r = create_partitions(&conn, 7, "theirs", 3, None, false).await;
            assert_eq!(r.results[0].error_code, UNKNOWN_TOPIC_OR_PARTITION);
            rt.sleep(TICK * 20).await;
            let m = billing.metadata(&["theirs"]).await.unwrap();
            assert_eq!(m.resources[0].partitions.len(), 1, "untouched");
            assert_eq!(native_config(&billing, "theirs", "preallocate").await, None);
            stop(node).await;
        })
    });
}

/// A Kafka admin client sends each request to any broker, so an alter or delete of a topic it just created can reach
/// a node that has not applied the create yet: the metadata leader resolves the name, and the write is carried out,
/// never answered unknown (as Kafka's controller resolves it).
#[test]
fn a_write_to_a_topic_a_node_has_not_applied_yet_is_carried_out() {
    lotse_sim::check_few_seeds(2, |seed| {
        Sim::new(seed).run(|rt| async move {
            rt.net().verify_peers(true);
            let mut nodes = BTreeMap::new();
            let mut hosts = BTreeMap::new();
            for id in 1..=NODES {
                let host = rt.node(&format!("n{id}")).with_identity(Some(PeerIdentity::Node(id)));
                hosts.insert(id, host.clone());
                nodes.insert(id, Node::start(host, cluster_config(id, Default::default()), |_| Nothing).await.unwrap());
            }
            rt.sleep(TICK * 100).await;
            let root = cluster_admin(&rt);
            cluster_version_is(&rt, &root, lotse_proto::cluster_version::of(0, 5)).await;
            let leader = metadata_leader(&rt, &nodes).await;
            let mut others = (1..=NODES).filter(|n| *n != leader);
            let (maker, late) = (others.next().unwrap(), others.next().unwrap());
            let make = kafka_as(&rt, "c1", &format!("n{maker}:9092"), "alice", "alice-pw").await;
            let ask = kafka_as(&rt, "c2", &format!("n{late}:9092"), "alice", "alice-pw").await;
            // The late node's disk syncs slowly: it applies new metadata long after the others.
            hosts[&late].set_sync_delay(Duration::from_secs(3));

            let r = create_topics(&make, 4, vec![creatable("fresh", 1, 3, &[])], false).await;
            assert_eq!(r.topics[0].error_code, 0, "{r:?}");
            // At once through the late node, all sent before any answer: it does not list the topic yet, and still
            // carries out the writes.
            let ask_metadata = MetadataRequest {
                topics: Some(vec![MetadataRequestTopic { name: Some("fresh".into()), ..Default::default() }]),
                allow_auto_topic_creation: false,
                ..Default::default()
            };
            send(&ask, 3, 12, 4, 9, &ask_metadata).await;
            let configs = vec![incremental::AlterableConfig {
                name: "preallocate".into(),
                config_operation: SET,
                value: Some("true".into()),
                ..Default::default()
            }];
            let resources = vec![incremental::AlterConfigsResource {
                resource_type: TOPIC,
                resource_name: "fresh".into(),
                configs,
                ..Default::default()
            }];
            send(&ask, 44, 1, 5, 1, &IncrementalAlterConfigsRequest { resources, ..Default::default() }).await;
            let grow = vec![CreatePartitionsTopic { name: "fresh".into(), count: 2, ..Default::default() }];
            send(
                &ask,
                37,
                3,
                6,
                2,
                &CreatePartitionsRequest { topics: grow, timeout_ms: 30_000, ..Default::default() },
            )
            .await;
            let m: MetadataResponse = answer(&ask, 4, 12, true).await;
            assert_ne!(topic(&m, "fresh").error_code, 0, "the late node has not applied the create yet");
            let altered: IncrementalAlterConfigsResponse = answer(&ask, 5, 1, true).await;
            assert_eq!(altered.responses[0].error_code, 0, "resolved by the leader: {altered:?}");
            let grown: CreatePartitionsResponse = answer(&ask, 6, 3, true).await;
            assert_eq!(grown.results[0].error_code, 0, "{grown:?}");
            let r = delete_topics(&ask, 7, vec![by_name("fresh")]).await;
            assert_eq!(r.responses[0].error_code, 0, "{r:?}");
            hosts[&late].set_sync_delay(Duration::ZERO);
            stop_all(nodes).await;
        })
    });
}

// A cluster-wide batch limit and max.message.bytes per stream (ADR 0150).

const MESSAGE_TOO_LARGE: i16 = 10;
/// Kafka's default max.message.bytes.
const KAFKA_DEFAULT_MAX: usize = 1_048_588;

/// A Kafka v2 batch of one record exactly `len` bytes long, Kafka's header included.
fn kafka_of_len(len: usize) -> Bytes {
    let mut value = len - 61 - 16;
    loop {
        let mut b = lotse_record::BatchBuilder::new(lotse_record::BatchOptions::default());
        b.push(1000, None, Some(&vec![b'k'; value]), &[]);
        let lotse = b.finish_within(lotse_record::BATCH_LEN_CEILING).unwrap();
        let block = &lotse[lotse_record::HEADER_LEN..];
        let batch = kafka_batch_raw(0, 0, 1000, 1000, NO_PRODUCER, 1, block);
        match batch.len().cmp(&len) {
            std::cmp::Ordering::Equal => return batch,
            std::cmp::Ordering::Less => value += len - batch.len(),
            std::cmp::Ordering::Greater => value -= batch.len() - len,
        }
    }
}

/// A native batch of one record exactly `len` bytes long, Lotse's header included.
fn native_of_len(len: usize) -> Bytes {
    let mut value = len - lotse_record::HEADER_LEN - 16;
    loop {
        let mut b = lotse_record::BatchBuilder::new(lotse_record::BatchOptions::default());
        b.push(1000, None, Some(&vec![b'n'; value]), &[]);
        let batch = b.finish_within(lotse_record::BATCH_LEN_CEILING).unwrap();
        match batch.len().cmp(&len) {
            std::cmp::Ordering::Equal => return batch,
            std::cmp::Ordering::Less => value += len - batch.len(),
            std::cmp::Ordering::Greater => value -= batch.len() - len,
        }
    }
}

/// The native error of a produce the client sent, if it was refused.
fn refused_with(r: Result<u64, lotse_client::ClientError>) -> Option<lotse_proto::ErrorCode> {
    match r {
        Ok(_) => None,
        Err(lotse_client::ClientError::Broker { code, .. }) => Some(code),
        Err(e) => panic!("{e:?}"),
    }
}

#[test]
fn a_batch_of_kafka_s_default_limit_is_taken() {
    lotse_sim::check_few_seeds(2, |seed| {
        Sim::new(seed).run(|rt| async move {
            let (node, root) = with_orders(&rt).await;
            let conn = kafka_as(&rt, "c1", KAFKA_ADDR, "alice", "alice-pw").await;
            // Kafka's producer makes batches up to its default max.message.bytes, Kafka's header counted.
            let at = kafka_of_len(KAFKA_DEFAULT_MAX);
            let r = produce(&conn, 4, 9, &produce_to("orders", 0, Some(at), -1, 5000)).await;
            assert_eq!(only(&r).error_code, 0, "{r:?}");
            let over = kafka_of_len(KAFKA_DEFAULT_MAX + 1);
            let r = produce(&conn, 5, 9, &produce_to("orders", 0, Some(over), -1, 5000)).await;
            assert_eq!(only(&r).error_code, MESSAGE_TOO_LARGE, "{r:?}");
            assert!(only(&r).error_message.as_deref().is_some_and(|m| m.contains("1048588")), "{r:?}");
            let stored = native_records(&root, "orders", 0).await;
            assert_eq!(stored.len(), 1, "only the batch at the limit");
            assert!(stored[0].value.as_ref().unwrap().len() > KAFKA_DEFAULT_MAX - 100, "the whole value");
            // A native client's batch of the same length, 4 bytes more with Lotse's header, too.
            let native = native_of_len(KAFKA_DEFAULT_MAX + 4);
            assert_eq!(native.len(), lotse_server::DEFAULT_MAX_BATCH_BYTES);
            assert_eq!(refused_with(root.produce("orders", 0, native).await), None);
            let one_more = native_of_len(KAFKA_DEFAULT_MAX + 5);
            assert_eq!(
                refused_with(root.produce("orders", 0, one_more).await),
                Some(lotse_proto::ErrorCode::MESSAGE_TOO_LARGE)
            );
            // Both protocols report the limit as the stream's default.
            let d = describe_configs(&conn, 6, TOPIC, "orders").await;
            let c = kafka_config(&d, "max.message.bytes");
            assert_eq!((c.value.as_deref(), c.config_source), (Some("1048588"), 5), "the default");
            let native = root.describe_configs("orders").await.unwrap();
            let e = native.iter().find(|e| e.key == "max.message.bytes").expect("reported natively");
            assert_eq!((e.value.as_str(), e.source), ("1048588", lotse_proto::config_source::DEFAULT));
            stop(node).await;
        })
    });
}

#[test]
fn a_batch_over_the_topic_s_limit_is_refused_with_10() {
    lotse_sim::check_few_seeds(2, |seed| {
        Sim::new(seed).run(|rt| async move {
            let node = node(&rt, lotse_server::DEFAULT_TENANT).await;
            let root = native(&rt, "admin", "alice", "alice-pw", lotse_server::DEFAULT_TENANT);
            root.create_stream_with("small", 1, 1, &[("max.message.bytes", "2000")]).await.unwrap();
            root.create_stream("orders", 1, 1).await.unwrap();
            rt.sleep(TICK * 20).await;
            let conn = kafka_as(&rt, "c1", KAFKA_ADDR, "alice", "alice-pw").await;
            let r = produce(&conn, 4, 9, &produce_to("small", 0, Some(kafka_of_len(2000)), -1, 5000)).await;
            assert_eq!(only(&r).error_code, 0, "{r:?}");
            let r = produce(&conn, 5, 9, &produce_to("small", 0, Some(kafka_of_len(2001)), -1, 5000)).await;
            assert_eq!(only(&r).error_code, MESSAGE_TOO_LARGE, "{r:?}");
            // Another stream keeps the cluster's limit.
            let r = produce(&conn, 6, 9, &produce_to("orders", 0, Some(kafka_of_len(2001)), -1, 5000)).await;
            assert_eq!(only(&r).error_code, 0, "{r:?}");
            // The leader compares a native batch's length less 4.
            assert_eq!(refused_with(root.produce("small", 0, native_of_len(2004)).await), None);
            assert_eq!(
                refused_with(root.produce("small", 0, native_of_len(2005)).await),
                Some(lotse_proto::ErrorCode::MESSAGE_TOO_LARGE)
            );
            // Set natively, read by both; the one value is what the leader enforces.
            root.alter_configs("small", &[("max.message.bytes", "3000")], &[]).await.unwrap();
            rt.sleep(TICK * 5).await;
            let r = produce(&conn, 7, 9, &produce_to("small", 0, Some(kafka_of_len(3000)), -1, 5000)).await;
            assert_eq!(only(&r).error_code, 0, "{r:?}");
            let d = describe_configs(&conn, 8, TOPIC, "small").await;
            let c = kafka_config(&d, "max.message.bytes");
            assert_eq!((c.value.as_deref(), c.config_source), (Some("3000"), 1), "the topic's own");
            let native = root.describe_configs("small").await.unwrap();
            let own: Vec<_> = native.iter().filter(|e| e.key == "max.message.bytes").collect();
            assert_eq!(own.len(), 1, "one value: {native:?}");
            assert_eq!((own[0].value.as_str(), own[0].source), ("3000", lotse_proto::config_source::DYNAMIC));
            // Never more than the cluster's limit allows.
            let too_much = root.alter_configs("small", &[("max.message.bytes", "1048589")], &[]).await;
            assert!(too_much.is_err(), "{too_much:?}");
            // Removed, the stream goes back to the cluster's limit.
            root.alter_configs("small", &[], &["max.message.bytes"]).await.unwrap();
            rt.sleep(TICK * 5).await;
            let r = produce(&conn, 9, 9, &produce_to("small", 0, Some(kafka_of_len(5000)), -1, 5000)).await;
            assert_eq!(only(&r).error_code, 0, "{r:?}");
            stop(node).await;
        })
    });
}

#[test]
fn above_1_mib_needs_0_5() {
    lotse_sim::check_few_seeds(2, |seed| {
        Sim::new(seed).run(|rt| async move {
            use lotse_proto::cluster_version::of;
            let start = |host: SimRuntime, versions| {
                let rt = rt.clone();
                async move {
                    rt.net().verify_peers(true);
                    let config = NodeConfig {
                        versions,
                        max_batch_bytes: 4 << 20,
                        ..config_with(vec![listener(lotse_server::DEFAULT_TENANT)])
                    };
                    let node = Node::start(host, config, |_| Nothing).await.unwrap();
                    rt.sleep(TICK * 50).await;
                    node
                }
            };
            let old = lotse_server::version::Versions { release: "0.4.2".into(), oldest: of(0, 3), newest: of(0, 4) };
            let host = rt.node("n1").with_identity(Some(PeerIdentity::Node(1)));
            let node = start(host.clone(), old).await;
            let root = native(&rt, "admin", "alice", "alice-pw", lotse_server::DEFAULT_TENANT);
            cluster_version_is(&rt, &root, of(0, 4)).await;
            root.create_stream("orders", 1, 1).await.unwrap();
            rt.sleep(TICK * 20).await;
            // The file allows 4 MiB, but a node of 0.4 refuses an entry over 1 MiB: 1 MiB it is.
            let mib = 1 << 20;
            assert_eq!(refused_with(root.produce("orders", 0, native_of_len(mib)).await), None);
            assert_eq!(
                refused_with(root.produce("orders", 0, native_of_len(mib + 1)).await),
                Some(lotse_proto::ErrorCode::MESSAGE_TOO_LARGE),
                "a 0.4 node could not follow it"
            );
            let conn = kafka_as(&rt, "c1", KAFKA_ADDR, "alice", "alice-pw").await;
            let r = produce(&conn, 4, 9, &produce_to("orders", 0, Some(kafka_of_len(mib - 3)), -1, 5000)).await;
            assert_eq!(only(&r).error_code, MESSAGE_TOO_LARGE, "{r:?}");
            stop(node).await;

            // The same disk with this release, and the cluster version raised.
            let node = start(host, Default::default()).await;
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
            rt.sleep(TICK * 5).await;
            assert_eq!(refused_with(root.produce("orders", 0, native_of_len(mib + 1)).await), None);
            assert_eq!(refused_with(root.produce("orders", 0, native_of_len(4 << 20)).await), None);
            assert_eq!(
                refused_with(root.produce("orders", 0, native_of_len((4 << 20) + 1)).await),
                Some(lotse_proto::ErrorCode::MESSAGE_TOO_LARGE)
            );
            let conn = kafka_as(&rt, "c2", KAFKA_ADDR, "alice", "alice-pw").await;
            let r = produce(&conn, 4, 9, &produce_to("orders", 0, Some(kafka_of_len((4 << 20) - 4)), -1, 5000)).await;
            assert_eq!(only(&r).error_code, 0, "{r:?}");
            assert_eq!(native_records(&root, "orders", 0).await.len(), 4);
            stop(node).await;
        })
    });
}

/// The answer to `correlation_id` if one comes within 5 s, `None` if none does.
async fn answer_within<T: Decode>(
    rt: &SimRuntime,
    conn: &SimConn,
    correlation_id: i32,
    version: i16,
    tagged: bool,
) -> Option<T> {
    let mut recv = std::pin::pin!(conn.recv());
    let mut wait = std::pin::pin!(rt.sleep(Duration::from_secs(5)));
    let frame = std::future::poll_fn(|cx| {
        if let std::task::Poll::Ready(r) = recv.as_mut().poll(cx) {
            return std::task::Poll::Ready(Some(r));
        }
        wait.as_mut().poll(cx).map(|()| None)
    })
    .await?;
    let frame = frame.unwrap().expect("an answer, not a closed connection");
    assert!(frame.len() <= lotse_rt::MAX_FRAME);
    Some(testing::decode_answer(frame, correlation_id, version, tagged).expect("the answer reads whole"))
}

/// Fetches every partition of `topic` from `positions` with Kafka's consumer defaults (`fetch.max.bytes` 50 MiB,
/// `max.partition.fetch.bytes` 1 MiB) until each has returned a data batch; how many fetches that took. Panics
/// if a fetch goes unanswered.
async fn fetch_all(rt: &SimRuntime, conn: &SimConn, topic: &str, partitions: i32, ids: std::ops::Range<i32>) -> usize {
    let mut positions = vec![0i64; partitions as usize];
    let mut done = vec![false; partitions as usize];
    for (n, id) in ids.enumerate() {
        let req = FetchRequest {
            max_wait_ms: 0,
            min_bytes: 1,
            max_bytes: 50 << 20,
            topics: vec![FetchTopic {
                topic: topic.into(),
                partitions: (0..partitions)
                    .map(|p| FetchPartition {
                        partition: p,
                        fetch_offset: positions[p as usize],
                        partition_max_bytes: 1 << 20,
                        ..Default::default()
                    })
                    .collect(),
                ..Default::default()
            }],
            ..Default::default()
        };
        send(conn, 1, 12, id, 12, &req).await;
        let r: FetchResponse = answer_within(rt, conn, id, 12, true)
            .await
            .unwrap_or_else(|| panic!("fetch {n} of {topic} is answered, at {positions:?}"));
        let mut bytes = 0;
        for p in &r.responses[0].partitions {
            assert_eq!(p.error_code, 0, "{p:?}");
            let records = p.records.as_deref().unwrap_or_default();
            bytes += records.len();
            for b in kafka_batches(records) {
                positions[p.partition_index as usize] = b.next_offset();
                done[p.partition_index as usize] |= !b.records.is_empty();
            }
        }
        assert!(bytes <= lotse_rt::MAX_FRAME - lotse_server::version::FRAME_HEADROOM, "{bytes} bytes of records");
        if done.iter().all(|d| *d) {
            return n + 1;
        }
    }
    panic!("every partition of {topic} returned its data: {done:?}");
}

#[test]
fn a_fetch_whose_data_exceeds_a_frame_is_answered_and_the_consumer_goes_on() {
    lotse_sim::check_few_seeds(2, |seed| {
        Sim::new(seed).run(|rt| async move {
            let node = node(&rt, lotse_server::DEFAULT_TENANT).await;
            let root = native(&rt, "admin", "alice", "alice-pw", lotse_server::DEFAULT_TENANT);
            root.create_stream("wide", 20, 1).await.unwrap();
            rt.sleep(TICK * 20).await;
            // 20 MiB waiting on one node, 1 MiB a partition: more than one frame carries.
            for p in 0..20 {
                assert_eq!(refused_with(root.produce("wide", p, native_of_len(1 << 20)).await), None);
            }
            let conn = kafka_as(&rt, "c1", KAFKA_ADDR, "alice", "alice-pw").await;
            let fetches = fetch_all(&rt, &conn, "wide", 20, 10..20).await;
            assert!(fetches >= 2, "no single answer carried 20 MiB");
            stop(node).await;
        })
    });
}

#[test]
fn a_batch_at_the_cluster_limit_is_fetched_whole() {
    lotse_sim::check_few_seeds(2, |seed| {
        Sim::new(seed).run(|rt| async move {
            let limit = lotse_rt::MAX_FRAME - lotse_server::version::FRAME_HEADROOM;
            rt.net().verify_peers(true);
            let config =
                NodeConfig { max_batch_bytes: limit, ..config_with(vec![listener(lotse_server::DEFAULT_TENANT)]) };
            let host = rt.node("n1").with_identity(Some(PeerIdentity::Node(1)));
            let node = Node::start(host, config, |_| Nothing).await.unwrap();
            rt.sleep(TICK * 50).await;
            let root = native(&rt, "admin", "alice", "alice-pw", lotse_server::DEFAULT_TENANT);
            root.create_stream("big", 2, 1).await.unwrap();
            rt.sleep(TICK * 20).await;
            assert_eq!(refused_with(root.produce("big", 0, native_of_len(limit)).await), None);
            assert_eq!(refused_with(root.produce("big", 1, native_of_len(1000)).await), None);
            let conn = kafka_as(&rt, "c1", KAFKA_ADDR, "alice", "alice-pw").await;
            // Over what is left of the answer's size, the batch still comes as the first data of an answer.
            fetch_all(&rt, &conn, "big", 2, 10..20).await;
            stop(node).await;
        })
    });
}

#[test]
fn a_kafka_retry_of_a_batch_taken_is_a_duplicate_under_a_lowered_limit() {
    lotse_sim::check_few_seeds(2, |seed| {
        Sim::new(seed).run(|rt| async move {
            let (node, root) = with_orders(&rt).await;
            let conn = kafka_as(&rt, "c1", KAFKA_ADDR, "alice", "alice-pw").await;
            let init = init_producer_id(&conn, 3, None, (-1, -1)).await;
            assert_eq!(init.error_code, 0, "{init:?}");
            let value = vec![b'v'; 2900];
            let batch = kafka_batch(&[(1000, None, Some(&value), &[])], (init.producer_id, 0, 0), 0, false);
            assert!(batch.len() > 2000, "{} bytes", batch.len());
            let first = produce(&conn, 4, 9, &produce_to("orders", 0, Some(batch.clone()), -1, 5000)).await;
            assert_eq!(only(&first).error_code, 0, "{first:?}");
            // The limit goes down while the producer has not heard its answer; it sends the same batch again.
            root.alter_configs("orders", &[("max.message.bytes", "2000")], &[]).await.unwrap();
            rt.sleep(TICK * 5).await;
            let again = produce(&conn, 5, 9, &produce_to("orders", 0, Some(batch), -1, 5000)).await;
            assert_eq!(only(&again).error_code, 0, "a duplicate is never refused: {again:?}");
            assert_eq!(only(&again).base_offset, only(&first).base_offset, "the offset of the batch taken");
            assert_eq!(native_records(&root, "orders", 0).await.len(), 1, "written once");
            // A new batch over the lowered limit is refused, in Kafka's terms.
            let next = kafka_batch(&[(1001, None, Some(&value), &[])], (init.producer_id, 0, 1), 0, false);
            let r = produce(&conn, 6, 9, &produce_to("orders", 0, Some(next), -1, 5000)).await;
            assert_eq!(only(&r).error_code, MESSAGE_TOO_LARGE, "{r:?}");
            assert!(only(&r).error_message.as_deref().is_some_and(|m| m.contains("2000")), "{r:?}");
            stop(node).await;
        })
    });
}

// min.insync.replicas (ADR 0150): a leader takes new data only while that many voters, itself included, answered it
// within an election timeout; Kafka's Metadata names those voters as the in-sync replicas.

const NOT_ENOUGH_REPLICAS: i16 = 19;

/// The leader of group `g` among `voters`, once one leads.
async fn leader_among(
    rt: &SimRuntime,
    nodes: &BTreeMap<NodeId, Node<SimRuntime>>,
    voters: &[NodeId],
    g: u64,
) -> NodeId {
    for _ in 0..500 {
        if let Some((l, _)) = leader_of(nodes, voters, g) {
            return l;
        }
        rt.sleep(TICK * 10).await;
    }
    panic!("one of {voters:?} leads group {g}");
}

/// Stops node `id` and takes it out of `nodes`.
async fn stop_one(nodes: &mut BTreeMap<NodeId, Node<SimRuntime>>, id: NodeId) {
    let gone = nodes.remove(&id).unwrap();
    gone.handle().stop();
    gone.join().await.unwrap();
}

/// Partition 0 of `name` in Kafka's Metadata: its replicas and in-sync replicas, each sorted.
async fn kafka_isr(conn: &SimConn, correlation_id: i32, name: &str) -> (Vec<i32>, Vec<i32>) {
    let m = metadata(conn, correlation_id, 12, Some(&[name]), false).await;
    let p = &topic(&m, name).partitions[0];
    let (mut replicas, mut isr) = (p.replica_nodes.clone(), p.isr_nodes.clone());
    replicas.sort();
    isr.sort();
    (replicas, isr)
}

#[test]
fn with_one_of_three_down_and_min_3_produce_answers_19() {
    lotse_sim::check_few_seeds(3, |seed| {
        Sim::new(seed).run(|rt| async move {
            let mut nodes = cluster(&rt, |_| Default::default()).await;
            let root = cluster_admin(&rt);
            cluster_version_is(&rt, &root, lotse_proto::cluster_version::of(0, 5)).await;
            let voters = [2, 3, 4];
            let g = placed_stream(&rt, &root, &nodes, "safe", &voters).await;
            root.alter_configs("safe", &[("min.insync.replicas", "3")], &[]).await.unwrap();
            let l = leader_among(&rt, &nodes, &voters, g).await;
            let conn = kafka_as(&rt, "c1", &format!("n{l}:9092"), "alice", "alice-pw").await;
            let init = init_producer_id(&conn, 3, None, (-1, -1)).await;
            assert_eq!(init.error_code, 0, "{init:?}");
            let batch = |seq: i32, v: &[u8]| {
                kafka_batch(&[(1000, None, Some(v), &[])], (init.producer_id, init.producer_epoch, seq), 0, false)
            };
            // Every voter in sync: taken, once the leader has applied the setting.
            rt.sleep(TICK * 20).await;
            let first = produce(&conn, 4, 9, &produce_to("safe", 0, Some(batch(0, b"a")), -1, 5000)).await;
            assert_eq!(only(&first).error_code, 0, "{first:?}");

            // A follower goes: within an election timeout the leader no longer counts it.
            let f = voters.into_iter().find(|v| *v != l).unwrap();
            stop_one(&mut nodes, f).await;
            rt.sleep(TICK * 30).await;
            assert_eq!(leader_of(&nodes, &voters, g).map(|(n, _)| n), Some(l), "two of three still lead");
            let r = produce(&conn, 5, 9, &produce_to("safe", 0, Some(batch(1, b"b")), -1, 5000)).await;
            assert_eq!(only(&r).error_code, NOT_ENOUGH_REPLICAS, "{r:?}");
            assert!(only(&r).error_message.as_deref().is_some_and(|m| m.contains("min.insync.replicas")), "{r:?}");
            // A retry of the batch taken is the batch taken, never refused.
            let again = produce(&conn, 6, 9, &produce_to("safe", 0, Some(batch(0, b"a")), -1, 5000)).await;
            assert_eq!(only(&again).error_code, 0, "{again:?}");
            assert_eq!(only(&again).base_offset, only(&first).base_offset);
            // A native client is refused the same, with the native code.
            assert_eq!(
                refused_with(root.produce("safe", 0, native_of_len(100)).await),
                Some(lotse_proto::ErrorCode::NOT_ENOUGH_REPLICAS)
            );
            // Two are enough once the stream asks for two.
            root.alter_configs("safe", &[("min.insync.replicas", "2")], &[]).await.unwrap();
            let mut taken = false;
            for id in 7..100 {
                let r = produce(&conn, id, 9, &produce_to("safe", 0, Some(batch(1, b"b")), -1, 5000)).await;
                if only(&r).error_code == 0 {
                    taken = true;
                    break;
                }
                assert_eq!(only(&r).error_code, NOT_ENOUGH_REPLICAS, "{r:?}");
                rt.sleep(TICK * 5).await;
            }
            assert!(taken, "taken with min.insync.replicas 2");
            stop_all(nodes).await;
        })
    });
}

#[test]
fn the_isr_shows_the_voters_heard() {
    lotse_sim::check_few_seeds(3, |seed| {
        Sim::new(seed).run(|rt| async move {
            let mut nodes = cluster(&rt, |_| Default::default()).await;
            let root = cluster_admin(&rt);
            cluster_version_is(&rt, &root, lotse_proto::cluster_version::of(0, 5)).await;
            let voters = [2, 3, 4];
            let g = placed_stream(&rt, &root, &nodes, "isr", &voters).await;
            let l = leader_among(&rt, &nodes, &voters, g).await;
            let at_leader = kafka_as(&rt, "c1", &format!("n{l}:9092"), "alice", "alice-pw").await;
            // Node 1 hosts no replica and has no view of who is in sync: it names every voter.
            let at_1 = kafka_as(&rt, "c2", "n1:9092", "alice", "alice-pw").await;
            let all = vec![2, 3, 4];
            assert_eq!(kafka_isr(&at_leader, 3, "isr").await, (all.clone(), all.clone()));
            assert_eq!(kafka_isr(&at_1, 3, "isr").await, (all.clone(), all.clone()));

            let f = voters.into_iter().find(|v| *v != l).unwrap();
            stop_one(&mut nodes, f).await;
            rt.sleep(TICK * 30).await;
            assert_eq!(leader_of(&nodes, &voters, g).map(|(n, _)| n), Some(l), "two of three still lead");
            let heard: Vec<i32> = all.iter().copied().filter(|v| *v != f as i32).collect();
            assert_eq!(
                kafka_isr(&at_leader, 4, "isr").await,
                (all.clone(), heard),
                "the leader names the voters heard"
            );
            assert_eq!(kafka_isr(&at_1, 4, "isr").await, (all.clone(), all.clone()), "a node without a view: all");
            stop_all(nodes).await;
        })
    });
}

#[test]
fn min_insync_replicas_is_checked_against_the_replicas_and_needs_0_5() {
    lotse_sim::check_few_seeds(2, |seed| {
        Sim::new(seed).run(|rt| async move {
            let (node, root, conn) = topics_node(&rt).await;
            root.create_stream("one", 1, 1).await.unwrap();
            rt.sleep(TICK * 20).await;
            // The default, reported by both protocols.
            assert_eq!(native_config(&root, "one", "min.insync.replicas").await, Some(("1".into(), NATIVE_DEFAULT)));
            let d = describe_configs(&conn, 4, TOPIC, "one").await;
            let c = kafka_config(&d, "min.insync.replicas");
            assert_eq!((c.value.as_deref(), c.config_source), (Some("1"), DEFAULT_CONFIG));
            // At most the replication factor, whichever protocol asks.
            let refused = root.alter_configs("one", &[("min.insync.replicas", "2")], &[]).await;
            assert!(
                matches!(&refused, Err(lotse_client::ClientError::Broker { message: Some(m), .. }) if m.contains("replication")),
                "{refused:?}"
            );
            let (code, why) = alter_incrementally(&conn, 5, "one", &[("min.insync.replicas", SET, Some("2"))], false).await;
            assert_eq!(code, INVALID_CONFIG, "{why:?}");
            let r = create_topics(&conn, 6, vec![creatable("two", 1, 1, &[("min.insync.replicas", "2")])], false).await;
            assert_eq!(r.topics[0].error_code, INVALID_CONFIG, "{r:?}");
            assert!(root.create_stream_with("three", 1, 1, &[("min.insync.replicas", "2")]).await.is_err());
            assert!(root.alter_configs("one", &[("min.insync.replicas", "0")], &[]).await.is_err(), "at least 1");
            // 1 of 1 is fine, and reported as the stream's own.
            root.alter_configs("one", &[("min.insync.replicas", "1")], &[]).await.unwrap();
            rt.sleep(TICK * 5).await;
            assert_eq!(native_config(&root, "one", "min.insync.replicas").await, Some(("1".into(), NATIVE_DYNAMIC)));
            let r = produce(&conn, 7, 9, &produce_to("one", 0, Some(one(b"v")), -1, 5000)).await;
            assert_eq!(only(&r).error_code, 0, "{r:?}");
            stop(node).await;
        })
    });
    // Before 0.5 the setting cannot be written: a node of 0.4 could not read the record.
    lotse_sim::check_few_seeds(2, |seed| {
        Sim::new(seed).run(|rt| async move {
            use lotse_proto::cluster_version::of;
            let old = lotse_server::version::Versions { release: "0.4.2".into(), oldest: of(0, 3), newest: of(0, 4) };
            let host = rt.node("n1").with_identity(Some(PeerIdentity::Node(1)));
            let node = node_at(&rt, &host, old).await;
            let root = native(&rt, "admin", "alice", "alice-pw", lotse_server::DEFAULT_TENANT);
            cluster_version_is(&rt, &root, of(0, 4)).await;
            root.create_stream("old", 1, 1).await.unwrap();
            rt.sleep(TICK * 20).await;
            let unsupported = |r: Result<(), lotse_client::ClientError>| {
                matches!(
                    r,
                    Err(lotse_client::ClientError::Broker { code: lotse_proto::ErrorCode::UNSUPPORTED_VERSION, .. })
                )
            };
            assert!(unsupported(root.alter_configs("old", &[("min.insync.replicas", "1")], &[]).await));
            let created = root.create_stream_with("new", 1, 1, &[("min.insync.replicas", "1")]).await;
            assert!(unsupported(created.map(|_| ())));
            // The leader enforces nothing it could not have stored: a produce goes through.
            assert_eq!(refused_with(root.produce("old", 0, native_of_len(100)).await), None);
            stop(node).await;
        })
    });
}

// Fix round 1: in sync means heard and caught up within follower_max_lag (ADR 0116), and a produce is answered
// only once min.insync.replicas voters hold it.

const NOT_ENOUGH_REPLICAS_AFTER_APPEND: i16 = 20;

/// The commit index of group `g` on node `id`, and what it applied.
fn progress_of(nodes: &BTreeMap<NodeId, Node<SimRuntime>>, id: NodeId, g: u64) -> (u64, u64) {
    nodes[&id].handle().status(g).map_or((0, 0), |s| (s.commit, s.applied))
}

/// Waits until node `f` has applied all that leader `l` committed in group `g`.
async fn caught_up(rt: &SimRuntime, nodes: &BTreeMap<NodeId, Node<SimRuntime>>, l: NodeId, f: NodeId, g: u64) {
    for _ in 0..2000 {
        if progress_of(nodes, f, g).1 >= progress_of(nodes, l, g).0 {
            return;
        }
        rt.sleep(TICK).await;
    }
    panic!("node {f} catches up in group {g}");
}

#[test]
fn with_min_3_a_produce_waits_for_three_copies_and_answers_20_without_them() {
    lotse_sim::check_few_seeds(3, |seed| {
        Sim::new(seed).run(|rt| async move {
            let nodes = cluster(&rt, |_| Default::default()).await;
            let root = cluster_admin(&rt);
            cluster_version_is(&rt, &root, lotse_proto::cluster_version::of(0, 5)).await;
            let voters = [2, 3, 4];
            let g = placed_stream(&rt, &root, &nodes, "copies", &voters).await;
            root.alter_configs("copies", &[("min.insync.replicas", "3")], &[]).await.unwrap();
            let l = leader_among(&rt, &nodes, &voters, g).await;
            let conn = kafka_as(&rt, "c1", &format!("n{l}:9092"), "alice", "alice-pw").await;
            let init = init_producer_id(&conn, 3, None, (-1, -1)).await;
            assert_eq!(init.error_code, 0, "{init:?}");
            let batch = |seq: i32, v: &[u8]| {
                kafka_batch(&[(1000, None, Some(v), &[])], (init.producer_id, init.producer_epoch, seq), 0, false)
            };
            rt.sleep(TICK * 20).await;
            let first = produce(&conn, 4, 9, &produce_to("copies", 0, Some(batch(0, b"a")), -1, 5000)).await;
            assert_eq!(only(&first).error_code, 0, "{first:?}");
            // A native writer that retries, knowing its route already.
            let writer = Client::new(
                rt.node("writer"),
                ClientConfig {
                    retry_for: Duration::from_secs(20),
                    produce_timeout: Duration::from_millis(300),
                    credentials: Some(Credentials::Scram { user: "alice".into(), password: "alice-pw".into() }),
                    ..ClientConfig::new((1..=NODES).map(|i| format!("n{i}:9000")).collect())
                },
            );
            writer.metadata(&["copies"]).await.unwrap();

            // A follower is cut off. For up to an election timeout the leader still counts it in sync, so both
            // produces are taken; they commit on two voters, and the third never gets them.
            let f = voters.into_iter().find(|v| *v != l).unwrap();
            for other in (1..=NODES).filter(|n| *n != f) {
                rt.net().block(&format!("n{f}"), &format!("n{other}"));
            }
            let native = rt.spawn(async move {
                let r = writer.produce("copies", 0, native_batch(&[(1000, None, b"n")])).await;
                (r, writer)
            });
            let cut = rt.now();
            let r = produce(&conn, 5, 9, &produce_to("copies", 0, Some(batch(1, b"b")), -1, 300)).await;
            assert_eq!(only(&r).error_code, NOT_ENOUGH_REPLICAS_AFTER_APPEND, "{r:?}");
            assert!(rt.now() - cut >= Duration::from_millis(300), "answered at the timeout, not at a majority");
            // Written and committed all the same.
            let stored = native_records(&root, "copies", 0).await;
            let b = stored.iter().find(|r| r.value.as_deref() == Some(&b"b"[..])).expect("b is committed");
            // A retry while the follower is still away is the duplicate, and it promises what the first answer would
            // have: never success on fewer than three copies, so 20 again at its timeout.
            let early = rt.now();
            let r = produce(&conn, 50, 9, &produce_to("copies", 0, Some(batch(1, b"b")), -1, 300)).await;
            assert_eq!(only(&r).error_code, NOT_ENOUGH_REPLICAS_AFTER_APPEND, "the duplicate waits: {r:?}");
            assert!(rt.now() - early >= Duration::from_millis(300), "answered at the timeout");

            // Back: a retry is the batch taken, answered with its offset once three voters hold it.
            rt.net().heal();
            caught_up(&rt, &nodes, l, f, g).await;
            let again = produce(&conn, 6, 9, &produce_to("copies", 0, Some(batch(1, b"b")), -1, 5000)).await;
            assert_eq!(only(&again).error_code, 0, "{again:?}");
            assert_eq!(only(&again).base_offset, b.offset as i64, "the offset of the batch written");
            // The native client retried NOT_ENOUGH_REPLICAS_AFTER_APPEND until it was answered.
            let (n, _writer) = native.await;
            let n = n.expect("the native produce is answered once the copies are there");
            let stored = native_records(&root, "copies", 0).await;
            let values: Vec<&[u8]> = stored.iter().filter_map(|r| r.value.as_deref()).collect();
            assert_eq!(values.iter().filter(|v| **v == b"n").count(), 1, "written once: {values:?}");
            assert_eq!(values.iter().filter(|v| **v == b"b").count(), 1, "written once: {values:?}");
            assert!(stored.iter().any(|r| r.offset == n && r.value.as_deref() == Some(&b"n"[..])));
            stop_all(nodes).await;
        })
    });
}

/// Four nodes as [`cluster`] makes them, with `follower_max_lag` of `max_lag`, and their hosts.
async fn cluster_lagging(
    rt: &SimRuntime,
    max_lag: Duration,
) -> (BTreeMap<NodeId, Node<SimRuntime>>, BTreeMap<NodeId, SimRuntime>) {
    rt.net().verify_peers(true);
    let (mut nodes, mut hosts) = (BTreeMap::new(), BTreeMap::new());
    for id in 1..=NODES {
        let host = rt.node(&format!("n{id}")).with_identity(Some(PeerIdentity::Node(id)));
        let config = NodeConfig { follower_max_lag: max_lag, ..cluster_config(id, Default::default()) };
        nodes.insert(id, Node::start(host.clone(), config, |_| Nothing).await.unwrap());
        hosts.insert(id, host);
    }
    rt.sleep(TICK * 100).await;
    (nodes, hosts)
}

#[test]
fn a_voter_heard_but_behind_is_not_in_sync() {
    lotse_sim::check_few_seeds(3, |seed| {
        Sim::new(seed).run(|rt| async move {
            let max_lag = Duration::from_millis(200);
            let (mut nodes, hosts) = cluster_lagging(&rt, max_lag).await;
            let root = cluster_admin(&rt);
            cluster_version_is(&rt, &root, lotse_proto::cluster_version::of(0, 5)).await;
            let voters = [2, 3, 4];
            let g = placed_stream(&rt, &root, &nodes, "behind", &voters).await;
            root.alter_configs("behind", &[("min.insync.replicas", "2")], &[]).await.unwrap();
            let l = leader_among(&rt, &nodes, &voters, g).await;
            let conn = kafka_as(&rt, "c1", &format!("n{l}:9092"), "alice", "alice-pw").await;
            // A follower is away while 16 MiB are written, then comes back on a slow disk: it answers its leader
            // at once and takes many rounds to catch up.
            let f = voters.into_iter().find(|v| *v != l).unwrap();
            stop_one(&mut nodes, f).await;
            rt.sleep(TICK * 30).await;
            for id in 0..16 {
                let req = produce_to("behind", 0, Some(kafka_of_len(1 << 20)), -1, 5000);
                assert_eq!(only(&produce(&conn, 10 + id, 9, &req).await).error_code, 0);
            }
            root.alter_configs("behind", &[("min.insync.replicas", "3")], &[]).await.unwrap();
            rt.sleep(max_lag + TICK * 10).await;
            hosts[&f].set_sync_delay(TICK * 2);
            let config = NodeConfig { follower_max_lag: max_lag, ..cluster_config(f, Default::default()) };
            nodes.insert(f, Node::start(hosts[&f].clone(), config, |_| Nothing).await.unwrap());
            // Heard: it follows the leader and has answered for a few rounds; behind: it has not applied what the
            // leader committed.
            let mut heard_rounds = 0;
            while heard_rounds < 3 {
                let follows = nodes[&f].handle().status(g).is_some_and(|s| s.leader == Some(l));
                heard_rounds = if follows { heard_rounds + 1 } else { 0 };
                rt.sleep(TICK).await;
            }
            assert!(progress_of(&nodes, f, g).1 < progress_of(&nodes, l, g).0, "still behind");
            let r = produce(&conn, 40, 9, &produce_to("behind", 0, Some(one(b"x")), -1, 5000)).await;
            assert_eq!(only(&r).error_code, NOT_ENOUGH_REPLICAS, "{r:?}");
            let heard: Vec<i32> = [2, 3, 4].into_iter().filter(|v| *v != f as i32).collect();
            assert_eq!(kafka_isr(&conn, 41, "behind").await, (vec![2, 3, 4], heard), "the ISR leaves it out");
            assert!(progress_of(&nodes, f, g).1 < progress_of(&nodes, l, g).0, "still behind after both answers");
            // Caught up, it is in sync again.
            caught_up(&rt, &nodes, l, f, g).await;
            rt.sleep(TICK * 5).await;
            let r = produce(&conn, 42, 9, &produce_to("behind", 0, Some(one(b"y")), -1, 5000)).await;
            assert_eq!(only(&r).error_code, 0, "{r:?}");
            assert_eq!(kafka_isr(&conn, 43, "behind").await, (vec![2, 3, 4], vec![2, 3, 4]));
            hosts[&f].set_sync_delay(Duration::ZERO);
            stop_all(nodes).await;
        })
    });
}

#[test]
fn min_insync_replicas_applies_to_acks_all_only() {
    lotse_sim::check_few_seeds(3, |seed| {
        Sim::new(seed).run(|rt| async move {
            let mut nodes = cluster(&rt, |_| Default::default()).await;
            let root = cluster_admin(&rt);
            cluster_version_is(&rt, &root, lotse_proto::cluster_version::of(0, 5)).await;
            let voters = [2, 3, 4];
            let g = placed_stream(&rt, &root, &nodes, "acks", &voters).await;
            root.alter_configs("acks", &[("min.insync.replicas", "3")], &[]).await.unwrap();
            let l = leader_among(&rt, &nodes, &voters, g).await;
            let conn = kafka_as(&rt, "c1", &format!("n{l}:9092"), "alice", "alice-pw").await;
            let f = voters.into_iter().find(|v| *v != l).unwrap();
            stop_one(&mut nodes, f).await;
            rt.sleep(TICK * 30).await;
            assert_eq!(leader_of(&nodes, &voters, g).map(|(n, _)| n), Some(l), "two of three still lead");
            // As in Kafka, only acks=all asks for min.insync.replicas; acks=1 is answered at a Raft majority.
            let r = produce(&conn, 4, 9, &produce_to("acks", 0, Some(one(b"one")), 1, 5000)).await;
            assert_eq!(only(&r).error_code, 0, "acks=1: {r:?}");
            let r = produce(&conn, 5, 9, &produce_to("acks", 0, Some(one(b"all")), -1, 5000)).await;
            assert_eq!(only(&r).error_code, NOT_ENOUGH_REPLICAS, "acks=all: {r:?}");
            // acks=0 is not refused either, so the connection stays open.
            send(&conn, 0, 9, 6, 9, &produce_to("acks", 0, Some(one(b"zero")), 0, 5000)).await;
            let r = produce(&conn, 7, 9, &produce_to("acks", 0, Some(one(b"one again")), 1, 5000)).await;
            assert_eq!(only(&r).error_code, 0, "the connection is still open: {r:?}");
            let values: Vec<Vec<u8>> = native_records(&root, "acks", 0)
                .await
                .into_iter()
                .filter_map(|r| r.value.map(|v| v.to_vec()))
                .collect();
            assert_eq!(values, [b"one".to_vec(), b"zero".to_vec(), b"one again".to_vec()]);
            stop_all(nodes).await;
        })
    });
}

// The Kafka simulation: Kafka clients against three nodes under faults, over many seeds.

mod simulation {
    //! Three nodes with Kafka listeners host two topics of two partitions each, replicated three times: `ledger`
    //! with `min.insync.replicas` 2, `events` with 1, 2 or 3 as the seed decides. Three idempotent Kafka producers
    //! (`lotse_kafka::testing::Client`, `acks=all`) and one native producer write to both, two Kafka consumers read
    //! partitions from the start again and again, all over the simulated network, while pairs of hosts (clients
    //! included) are cut apart, nodes lose power (half the time in the middle of a write) and restart, and the
    //! leader of a partition is the node that goes in half the crashes. Afterwards the network heals, a marker is
    //! produced to every partition, and each consumer reads every partition up to it.
    //!
    //! Checked, by an oracle written here:
    //! - every record whose produce was acknowledged is read exactly once in each consumer's last pass, at the
    //!   offset the acknowledgement named, and a produce that retried `NOT_ENOUGH_REPLICAS_AFTER_APPEND` to
    //!   success counts as acknowledged;
    //! - a produce whose outcome the client does not know (an answer lost, a timeout, or
    //!   `NOT_ENOUGH_REPLICAS_AFTER_APPEND` never retried to success) is there once or not at all, never twice;
    //!   one the client knows was not written is not there;
    //! - no record appears that no producer sent;
    //! - each producer's acknowledged records are in the order it sent them within a partition;
    //! - within each pass offsets rise, and what a consumer read during the faults is still there at that offset;
    //! - both consumers read the same partitions;
    //! - every fetched batch's CRC verifies with Kafka's algorithm, computed in the test (`castagnoli`).

    use std::collections::{BTreeMap, BTreeSet};
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::sync::{Arc, Mutex};
    use std::time::Duration;

    use bytes::Bytes;
    use lotse_client::{Client, ClientConfig, ClientError, Credentials};
    use lotse_kafka::testing::{self, KafkaError};
    use lotse_log::LogConfig;
    use lotse_proto::ErrorCode;
    use lotse_raft::NodeId;
    use lotse_rt::{Clock, PeerIdentity, Rng, Spawn};
    use lotse_server::{Node, NodeConfig, NodeHandle};
    use lotse_sim::{Sim, SimRuntime, check_seeds};

    use super::{
        AUDIT, Nothing, TICK, cluster_version_is, config_with, creatable, create_topics, kafka_as, kafka_batches,
        listener, native_batch,
    };

    const NODES: NodeId = 3;
    /// The topics and their partitions.
    const TOPICS: [(&str, i32); 2] = [("ledger", 2), ("events", 2)];
    const KAFKA: [&str; 3] = ["n1:9092", "n2:9092", "n3:9092"];

    type Partition = (String, i32);

    fn kafka_config() -> testing::Config {
        testing::Config {
            request_timeout: Duration::from_millis(800),
            retry_for: Duration::from_millis(1_500),
            backoff: Duration::from_millis(20),
            // Shorter than a request's timeout, so a produce held for its copies is answered before the client
            // stops waiting.
            produce_timeout: Duration::from_millis(500),
            ..testing::Config::new(KAFKA.iter().map(|a| a.to_string()).collect(), "alice", "alice-pw")
        }
    }

    fn native_config() -> ClientConfig {
        ClientConfig {
            request_timeout: Duration::from_millis(800),
            retry_for: Duration::from_millis(1_500),
            backoff: Duration::from_millis(20),
            produce_timeout: Duration::from_millis(500),
            credentials: Some(Credentials::Scram { user: "alice".into(), password: "alice-pw".into() }),
            ..ClientConfig::new((1..=NODES).map(|i| format!("n{i}:9000")).collect())
        }
    }

    fn node_config(id: NodeId, log: LogConfig) -> NodeConfig {
        let peers: BTreeMap<NodeId, String> = (1..=NODES).map(|i| (i, format!("n{i}:7000"))).collect();
        NodeConfig {
            id,
            listen: peers[&id].clone(),
            peers,
            log,
            client_listen: Some(format!("n{id}:9000")),
            client_addrs: (1..=NODES).map(|i| (i, format!("n{i}:9000"))).collect(),
            ..config_with(vec![listener(lotse_server::DEFAULT_TENANT)])
        }
    }

    /// What the clients were told and what they read.
    #[derive(Default)]
    struct Outcomes {
        /// Per partition: base offset → the values of the batch acknowledged there.
        acked: BTreeMap<Partition, BTreeMap<i64, Vec<String>>>,
        /// Values whose produce may or may not have been written.
        maybe: BTreeSet<String>,
        /// Values whose produce was definitely not written.
        not_written: BTreeSet<String>,
        /// Consumer passes during the faults: the partition and what was read, `(offset, value)`.
        passes: Vec<(Partition, Vec<(i64, String)>)>,
        /// What the Kafka clients saw, summed.
        stats: testing::Stats,
        native_maybe: u64,
    }

    impl Outcomes {
        fn ack(&mut self, p: Partition, offset: i64, values: Vec<String>) {
            let before = self.acked.entry(p.clone()).or_default().insert(offset, values);
            assert!(before.is_none(), "offset {offset} acknowledged twice in {p:?}");
        }

        fn add(&mut self, s: &testing::Stats) {
            for (code, n) in &s.produce_codes {
                *self.stats.produce_codes.entry(*code).or_default() += n;
            }
            for (code, n) in &s.fetch_codes {
                *self.stats.fetch_codes.entry(*code).or_default() += n;
            }
            self.stats.lost += s.lost;
            self.stats.acked_after_append_refusal += s.acked_after_append_refusal;
        }
    }

    /// `(producer, sequence)` of a value `<producer>-<sequence>-<index>`.
    fn origin(value: &str) -> (&str, u64) {
        let mut parts = value.split('-');
        let producer = parts.next().unwrap();
        (producer, parts.next().and_then(|s| s.parse().ok()).unwrap_or(0))
    }

    fn pick(rt: &SimRuntime) -> Partition {
        let (topic, partitions) = TOPICS[rt.below(TOPICS.len() as u64) as usize];
        (topic.to_string(), rt.below(partitions as u64) as i32)
    }

    struct World {
        rt: SimRuntime,
        hosts: BTreeMap<NodeId, SimRuntime>,
        cfgs: BTreeMap<NodeId, NodeConfig>,
        running: BTreeMap<NodeId, Option<(Node<SimRuntime>, NodeHandle)>>,
        down_until: BTreeMap<NodeId, lotse_rt::Instant>,
        crashes: u64,
        leader_crashes: u64,
    }

    impl World {
        async fn new(rt: SimRuntime) -> World {
            rt.net().verify_peers(true);
            let log = LogConfig { segment_bytes: 300 + rt.below(3_000), index_interval_bytes: 64 };
            let mut w = World {
                hosts: (1..=NODES)
                    .map(|id| (id, rt.node(&format!("n{id}")).with_identity(Some(PeerIdentity::Node(id)))))
                    .collect(),
                cfgs: (1..=NODES).map(|id| (id, node_config(id, log))).collect(),
                running: BTreeMap::new(),
                down_until: BTreeMap::new(),
                crashes: 0,
                leader_crashes: 0,
                rt,
            };
            for id in 1..=NODES {
                w.start(id).await;
            }
            w
        }

        async fn start(&mut self, id: NodeId) {
            let node = Node::start(self.hosts[&id].clone(), self.cfgs[&id].clone(), |_| Nothing)
                .await
                .unwrap_or_else(|e| panic!("node {id} cannot start from its disk: {e}"));
            let handle = node.handle();
            self.running.insert(id, Some((node, handle)));
        }

        async fn crash(&mut self, id: NodeId, mid_write: bool) {
            let Some(Some((node, handle))) = self.running.insert(id, None) else { return };
            let host = self.hosts[&id].clone();
            if mid_write {
                host.disk().arm_power_loss(self.rt.below(6));
                host.sleep(TICK * 3).await;
            }
            handle.stop();
            let _ = node.join().await; // an error is the power loss itself
            host.crash();
            self.crashes += 1;
            let down = TICK * (5 + self.rt.below(60) as u32);
            self.down_until.insert(id, self.rt.now() + down);
        }

        /// A running node that leads a topic's partition, if any does.
        fn a_leader(&self) -> Option<NodeId> {
            let leaders: Vec<NodeId> = self
                .running
                .iter()
                .filter_map(|(id, r)| r.as_ref().map(|(_, h)| (*id, h)))
                .filter(|(_, h)| h.statuses().iter().any(|(g, s)| *g > AUDIT && s.role == lotse_raft::Role::Leader))
                .map(|(id, _)| id)
                .collect();
            (!leaders.is_empty()).then(|| leaders[self.rt.below(leaders.len() as u64) as usize])
        }
    }

    async fn kafka_producer(rt: SimRuntime, name: String, out: Arc<Mutex<Outcomes>>, stop: Arc<AtomicBool>) {
        // k1 is patient; k2 and k3 give up soon, k3 waiting for answers for less time than a held produce takes,
        // so produces whose outcome the client does not know are common.
        let config = match name.as_str() {
            "k1" => kafka_config(),
            "k2" => testing::Config { retry_for: Duration::from_millis(700), ..kafka_config() },
            _ => testing::Config {
                request_timeout: Duration::from_millis(300),
                retry_for: Duration::from_millis(400),
                produce_timeout: Duration::from_millis(200),
                ..kafka_config()
            },
        };
        let mut client = testing::Client::connect(rt.clone(), config);
        let mut seq = 0u64;
        while !stop.load(Ordering::Relaxed) {
            let p = pick(&rt);
            let values: Vec<String> = (0..1 + rt.below(3)).map(|i| format!("{name}-{seq:06}-{i}")).collect();
            seq += 1;
            let bytes: Vec<Bytes> = values.iter().map(|v| Bytes::from(v.clone())).collect();
            let res = client.produce(&p.0, p.1, &bytes).await;
            {
                let mut o = out.lock().unwrap();
                match res {
                    Ok(offset) => o.ack(p, offset, values),
                    Err(KafkaError::GaveUp { maybe_written: true, .. }) => o.maybe.extend(values),
                    Err(KafkaError::GaveUp { maybe_written: false, .. }) => o.not_written.extend(values),
                    Err(e) => panic!("{name}: produce to {p:?} failed: {e}"),
                }
            }
            rt.sleep(TICK * (1 + rt.below(5) as u32)).await;
        }
        out.lock().unwrap().add(client.stats());
    }

    async fn native_producer(rt: SimRuntime, out: Arc<Mutex<Outcomes>>, stop: Arc<AtomicBool>) {
        let client = Client::new(rt.clone(), native_config());
        let mut seq = 0u64;
        while !stop.load(Ordering::Relaxed) {
            let p = pick(&rt);
            let values: Vec<String> = (0..1 + rt.below(3)).map(|i| format!("nat-{seq:06}-{i}")).collect();
            seq += 1;
            let records: Vec<super::NativeRec<'_>> = values.iter().map(|v| (1000, None, v.as_bytes())).collect();
            let res = client.produce(&p.0, p.1 as u32, native_batch(&records)).await;
            {
                let mut o = out.lock().unwrap();
                match res {
                    Ok(offset) => o.ack(p, offset as i64, values),
                    // Out of time, after attempts of which any may have been written.
                    Err(
                        ClientError::Unknown(_)
                        | ClientError::GaveUp(..)
                        | ClientError::Broker {
                            code:
                                ErrorCode::NOT_ENOUGH_REPLICAS
                                | ErrorCode::NOT_ENOUGH_REPLICAS_AFTER_APPEND
                                | ErrorCode::STORAGE_FULL,
                            ..
                        },
                    ) => {
                        o.native_maybe += 1;
                        o.maybe.extend(values);
                    }
                    Err(e) => panic!("native produce to {p:?} failed: {e}"),
                }
            }
            rt.sleep(TICK * (1 + rt.below(5) as u32)).await;
        }
    }

    /// One pass over partition `p` from offset 0, as a Kafka consumer reads: each fetch from where the last batch
    /// ended, every batch checked by `kafka_batches` (Kafka's CRC among it). It ends at the high watermark once
    /// past `until`, or, during the faults, at the first fetch that fails.
    async fn pass(
        rt: &SimRuntime,
        client: &mut testing::Client<SimRuntime>,
        p: &Partition,
        until: Option<i64>,
    ) -> Result<Vec<(i64, String)>, (KafkaError, Vec<(i64, String)>)> {
        let (mut position, mut out) = (0i64, Vec::new());
        loop {
            let f = match client.fetch_raw(&p.0, p.1, position).await {
                Ok(f) => f,
                Err(e) => return Err((e, out)),
            };
            let past = until.is_none_or(|u| position > u);
            if position >= f.high_watermark && past {
                return Ok(out);
            }
            let batches = kafka_batches(&f.records);
            if batches.is_empty() {
                // At the end, or a leader that has not caught up its high watermark yet.
                rt.sleep(TICK * 2).await;
                if until.is_none() {
                    return Ok(out);
                }
                continue;
            }
            for b in batches {
                let next = b.next_offset();
                assert!(next > position, "{p:?}: the consumer moves on: {b:?} at {position}");
                for r in b.records.into_iter().filter(|r| r.offset >= position) {
                    let value = String::from_utf8(r.value.unwrap_or_default()).expect("values are text");
                    out.push((r.offset, value));
                }
                position = next;
            }
        }
    }

    async fn kafka_consumer(rt: SimRuntime, out: Arc<Mutex<Outcomes>>, stop: Arc<AtomicBool>) {
        let mut client = testing::Client::connect(rt.clone(), kafka_config());
        while !stop.load(Ordering::Relaxed) {
            let p = pick(&rt);
            let read = match pass(&rt, &mut client, &p, None).await {
                Ok(read) | Err((_, read)) => read,
            };
            out.lock().unwrap().passes.push((p, read));
            rt.sleep(TICK * (1 + rt.below(10) as u32)).await;
        }
        out.lock().unwrap().add(client.stats());
    }

    /// Checks one pass's offsets rise and no value comes twice.
    fn rising(p: &Partition, read: &[(i64, String)]) {
        let mut values = BTreeSet::new();
        for w in read.windows(2) {
            assert!(w[1].0 > w[0].0, "{p:?}: offsets fall within a pass: {w:?}");
        }
        for (o, v) in read {
            assert!(values.insert(v), "{p:?}: {v} read twice in one pass, again at {o}");
        }
    }

    async fn run(rt: SimRuntime) {
        let mut w = World::new(rt.clone()).await;
        rt.sleep(TICK * 100).await;
        let root =
            Client::new(rt.node("admin"), ClientConfig { retry_for: Duration::from_secs(20), ..native_config() });
        cluster_version_is(&rt, &root, lotse_proto::cluster_version::of(0, 5)).await;
        let events_min = 1 + rt.below(3);
        let setup = kafka_as(&rt, "setup", KAFKA[0], "alice", "alice-pw").await;
        let created = create_topics(
            &setup,
            10,
            vec![
                creatable("ledger", 2, 3, &[("min.insync.replicas", "2")]),
                creatable("events", 2, 3, &[("min.insync.replicas", &events_min.to_string())]),
            ],
            false,
        )
        .await;
        for t in &created.topics {
            assert_eq!(t.error_code, 0, "{} is created: {t:?}", t.name);
        }
        drop(setup);
        // Every partition led and readable before the faults begin.
        let mut checker = testing::Client::connect(
            rt.node("checker"),
            testing::Config { retry_for: Duration::from_secs(20), ..kafka_config() },
        );
        for (topic, partitions) in TOPICS {
            for p in 0..partitions {
                checker.fetch_raw(topic, p, 0).await.unwrap_or_else(|e| panic!("{topic} {p} is readable: {e}"));
            }
        }

        let out = Arc::new(Mutex::new(Outcomes::default()));
        let stop = Arc::new(AtomicBool::new(false));
        let mut tasks = Vec::new();
        for k in 1..=3 {
            let name = format!("k{k}");
            tasks.push(rt.spawn(kafka_producer(rt.node(&name), name, out.clone(), stop.clone())));
        }
        tasks.push(rt.spawn(native_producer(rt.node("nat"), out.clone(), stop.clone())));
        for r in ["r1", "r2"] {
            tasks.push(rt.spawn(kafka_consumer(rt.node(r), out.clone(), stop.clone())));
        }
        let mut hosts: Vec<String> = (1..=NODES).map(|i| format!("n{i}")).collect();
        hosts.extend(["k1", "k2", "k3", "nat", "r1", "r2"].map(String::from));
        let (mut cuts, end) = (0u64, rt.now() + Duration::from_secs(6));
        let mut partition_until = None;
        while rt.now() < end {
            rt.sleep(TICK * 2).await;
            let back: Vec<NodeId> = w.down_until.iter().filter(|(_, t)| **t <= rt.now()).map(|(id, _)| *id).collect();
            for id in back {
                w.down_until.remove(&id);
                w.start(id).await;
            }
            if partition_until.is_none() && rt.chance(1, 30) {
                let a = &hosts[rt.below(hosts.len() as u64) as usize];
                let b = &hosts[rt.below(hosts.len() as u64) as usize];
                if a != b {
                    rt.net().block(a, b);
                    cuts += 1;
                    partition_until = Some(rt.now() + TICK * (10 + rt.below(80) as u32));
                }
            }
            if partition_until.is_some_and(|t| t <= rt.now()) {
                rt.net().heal();
                partition_until = None;
            }
            // At most one of three down at once; in half the crashes a partition's leader.
            let down = w.running.values().filter(|r| r.is_none()).count();
            if down == 0 && rt.chance(1, 30) {
                let leader = if rt.chance(1, 2) { w.a_leader() } else { None };
                if leader.is_some() {
                    w.leader_crashes += 1;
                }
                let id = leader.unwrap_or_else(|| 1 + rt.below(NODES));
                let mid_write = rt.chance(1, 2);
                w.crash(id, mid_write).await;
            }
        }

        stop.store(true, Ordering::Relaxed);
        for t in tasks {
            t.await;
        }
        rt.net().heal();
        for id in std::mem::take(&mut w.down_until).into_keys() {
            w.start(id).await;
        }

        // A marker in every partition, then each consumer reads every partition up to it.
        let mut out = std::mem::take(&mut *out.lock().unwrap());
        let mut markers = BTreeMap::new();
        for (topic, partitions) in TOPICS {
            for p in 0..partitions {
                let key = (topic.to_string(), p);
                for attempt in 0..20 {
                    let marker = format!("marker{topic}{p}-{attempt:06}-0");
                    match checker.produce(topic, p, &[Bytes::from(marker.clone())]).await {
                        Ok(offset) => {
                            out.ack(key.clone(), offset, vec![marker]);
                            markers.insert(key.clone(), offset);
                            break;
                        }
                        Err(e) if e.maybe_written() => {
                            out.maybe.insert(marker);
                        }
                        Err(KafkaError::GaveUp { .. }) => {
                            out.not_written.insert(marker);
                        }
                        Err(e) => panic!("{topic} {p}: the marker is refused after healing: {e}"),
                    }
                }
                assert!(markers.contains_key(&key), "{topic} {p}: no produce settled after healing");
            }
        }
        let mut logs: BTreeMap<Partition, BTreeMap<i64, String>> = BTreeMap::new();
        for r in ["r1", "r2"] {
            let mut reader = testing::Client::connect(
                rt.node(r),
                testing::Config { retry_for: Duration::from_secs(20), ..kafka_config() },
            );
            for (p, marker) in &markers {
                let read = pass(&rt, &mut reader, p, Some(*marker))
                    .await
                    .unwrap_or_else(|(e, _)| panic!("{r}: {p:?} reads after healing: {e}"));
                rising(p, &read);
                let log: BTreeMap<i64, String> = read.into_iter().filter(|(o, _)| o <= marker).collect();
                match logs.get(p) {
                    None => {
                        logs.insert(p.clone(), log);
                    }
                    Some(first) => assert_eq!(first, &log, "{p:?}: r1 and r2 read the partition differently"),
                }
            }
            out.add(reader.stats());
        }
        out.add(checker.stats());

        // The oracle.
        assert!(
            out.acked.values().any(|a| a.len() > 1),
            "nothing was acknowledged but markers: the run checked nothing"
        );
        let mut written: BTreeMap<&str, (&Partition, i64)> = BTreeMap::new();
        for (p, log) in &logs {
            for (o, v) in log {
                if let Some((q, other)) = written.insert(v, (p, *o)) {
                    panic!("{v} is written twice: in {q:?} at {other} and in {p:?} at {o}");
                }
                assert!(!out.not_written.contains(v), "{p:?}: {v} at {o} was reported as not written");
                let acked = out.acked.get(p).is_some_and(|a| {
                    a.range(..=*o).next_back().is_some_and(|(base, vals)| vals.get((o - base) as usize) == Some(v))
                });
                assert!(acked || out.maybe.contains(v), "{p:?}: {v} at {o} was never sent");
            }
        }
        for (p, acked) in &out.acked {
            let log = &logs[p];
            let mut last: BTreeMap<&str, (u64, i64)> = BTreeMap::new();
            for (base, values) in acked {
                for (i, v) in values.iter().enumerate() {
                    let at = base + i as i64;
                    assert_eq!(log.get(&at), Some(v), "{p:?}: acknowledged {v} at {at} is lost or moved");
                }
                let (producer, seq) = origin(&values[0]);
                if let Some((before, before_at)) = last.insert(producer, (seq, *base)) {
                    // `acked` is in offset order: a producer's sequence must rise along it.
                    assert!(
                        seq > before,
                        "{p:?}: {producer} batch {seq} at {base} is before batch {before} at {before_at}"
                    );
                }
            }
        }
        for (p, read) in &out.passes {
            rising(p, read);
            for (o, v) in read {
                assert_eq!(logs[p].get(o), Some(v), "{p:?}: {v} was read at {o} but is not there");
            }
        }
        if std::env::var_os("LOTSE_SIM_STATS").is_some() {
            let acked: usize = out.acked.values().map(BTreeMap::len).sum();
            eprintln!(
                "kafka sim: events min {events_min}, crashes {} (leaders {}), cuts {cuts}, acked {acked}, maybe {}, \
                 not written {}, native maybe {}, passes {}, produce codes {:?}, fetch codes {:?}, lost {}, \
                 acked after 20 {}",
                w.crashes,
                w.leader_crashes,
                out.maybe.len(),
                out.not_written.len(),
                out.native_maybe,
                out.passes.len(),
                out.stats.produce_codes,
                out.stats.fetch_codes,
                out.stats.lost,
                out.stats.acked_after_append_refusal,
            );
        }
        drop(root);
        drop(checker);
        for (node, handle) in std::mem::take(&mut w.running).into_values().flatten() {
            handle.stop();
            let _ = node.join().await;
        }
    }

    #[test]
    fn kafka_clients_keep_kafka_s_guarantees_under_faults() {
        check_seeds(10, |seed| Sim::new(seed).run(run));
    }
}

// Kafka's FindCoordinator (ADR 0154): one coordinator for groups and transactional ids, the leader of the coordinator
// group (2), named at the address the listener advertises for it.

use lotse_kafka::messages::FindCoordinatorRequest;
use lotse_kafka::messages::FindCoordinatorResponse;

const INVALID_GROUP_ID: i16 = 24;
const GROUP_AUTHORIZATION_FAILED: i16 = 30;
const TRANSACTIONAL_ID_AUTHORIZATION_FAILED: i16 = 53;
const COORDINATOR_GROUP: u64 = 2;

/// What `FindCoordinator` answers for one key: the key, Kafka's error, and the node, host and port named.
type Coordinated = (String, i16, i32, String, i32);

/// Kafka's `FindCoordinator` at `version` for `keys` of `key_type`, written as the client of that version does
/// (one key before version 4), and its answers by key.
async fn find_coordinator(
    conn: &SimConn,
    correlation_id: i32,
    version: i16,
    key_type: i8,
    keys: &[&str],
) -> Vec<Coordinated> {
    // A version writes only the fields it has: the one key before version 4, the list from it.
    let req = if version >= 4 {
        FindCoordinatorRequest {
            key_type,
            coordinator_keys: keys.iter().map(|k| k.to_string()).collect(),
            ..Default::default()
        }
    } else {
        FindCoordinatorRequest { key: keys[0].to_string(), key_type, ..Default::default() }
    };
    send(conn, 10, version, correlation_id, 3, &req).await;
    let r: FindCoordinatorResponse = answer(conn, correlation_id, version, version >= 3).await;
    if version >= 4 {
        assert_eq!(r.error_code, 0, "the answer itself carries no error from version 4: {r:?}");
        r.coordinators.into_iter().map(|c| (c.key, c.error_code, c.node_id, c.host, c.port)).collect()
    } else {
        assert!(r.coordinators.is_empty(), "{r:?}");
        vec![(keys[0].to_string(), r.error_code, r.node_id, r.host, r.port)]
    }
}

#[test]
fn find_coordinator_names_the_coordinator_groups_leader_at_its_advertised_address() {
    lotse_sim::check_few_seeds(3, |seed| {
        Sim::new(seed).run(|rt| async move {
            let mut nodes = cluster(&rt, |_| Default::default()).await;
            let all: Vec<NodeId> = (1..=NODES).collect();
            // The leader of group 2, as the nodes themselves know it.
            let (leader, _) = loop {
                if let Some(l) = leader_of(&nodes, &all, COORDINATOR_GROUP) {
                    break l;
                }
                rt.sleep(TICK * 10).await;
            };
            // Ask a node that is not the leader, so the answer is another node's address.
            let asked = if leader == 1 { 2 } else { 1 };
            let conn = kafka_as(&rt, "c1", &format!("n{asked}:9092"), "alice", "alice-pw").await;
            let mut id = 4;
            // Every version of the API, both key types: the address the listener advertises for the leader.
            for version in 0..=6 {
                for key_type in [0, 1] {
                    if version == 0 && key_type == 1 {
                        continue; // version 0 has no key type: it asks for a group
                    }
                    id += 1;
                    let got = find_coordinator(&conn, id, version, key_type, &["orders"]).await;
                    assert_eq!(
                        got,
                        vec![("orders".to_string(), 0, leader as i32, format!("n{leader}"), 9092)],
                        "version {version}, key type {key_type}"
                    );
                }
            }

            // A leader transfer of group 2: the node leaves, handing the groups it leads to another voter.
            nodes[&leader].handle().leave(Duration::from_secs(30));
            let gone = nodes.remove(&leader).unwrap();
            gone.join().await.unwrap();
            let survivors: Vec<NodeId> = all.iter().copied().filter(|n| *n != leader).collect();
            let conn = kafka_as(&rt, "c2", &format!("n{}:9092", survivors[0]), "alice", "alice-pw").await;
            let mut named = None;
            for _ in 0..600 {
                id += 1;
                let got = find_coordinator(&conn, id, 4, 0, &["orders"]).await;
                let (key, error, node, host, port) = got.into_iter().next().unwrap();
                assert_eq!(key, "orders");
                if error == 0
                    && let Some((now, _)) = leader_of(&nodes, &survivors, COORDINATOR_GROUP)
                    && node == now as i32
                {
                    assert_eq!((host, port), (format!("n{now}"), 9092));
                    named = Some(now);
                    break;
                }
                assert!(error == 0 || error == 15, "no leader yet is COORDINATOR_NOT_AVAILABLE, not {error}");
                rt.sleep(TICK * 10).await;
            }
            let now = named.expect("the new leader of group 2 is named");
            assert_ne!(now, leader, "a request after the transfer names the new coordinator");
            // From here on the departed node is never named again: every answer names a node that is running, or
            // says no coordinator is known (15).
            for _ in 0..40 {
                id += 1;
                let (_, error, node, host, port) = find_coordinator(&conn, id, 4, 0, &["orders"]).await.remove(0);
                if error == 0 {
                    assert!(survivors.contains(&(node as u64)), "node {node} is named, but it left: {survivors:?}");
                    assert_eq!((host, port), (format!("n{node}"), 9092));
                } else {
                    assert_eq!(error, 15);
                }
                rt.sleep(TICK * 5).await;
            }
            stop_all(nodes).await;
        })
    });
}

#[test]
fn find_coordinator_carries_the_address_of_the_listener_asked() {
    lotse_sim::check_few_seeds(2, |seed| {
        Sim::new(seed).run(|rt| async move {
            // `payments` advertises a name per node on 9092, `billing` the node's own host on 9093; the node's
            // client address (n1:9000) and node link (n1:7000) are neither.
            let node = node_with(&rt, two_listeners()).await;
            let root = native(&rt, "admin", "alice", "alice-pw", "payments");
            root.create_tenant("payments").await.unwrap();
            root.create_tenant("billing").await.unwrap();
            rt.sleep(TICK * 20).await;

            let payments = kafka_as(&rt, "c1", "n1:9092", "alice", "alice-pw").await;
            let billing = kafka_as(&rt, "c2", "n1:9093", "alice", "alice-pw").await;
            for (i, version) in [0, 3, 4, 6].into_iter().enumerate() {
                let id = 4 + i as i32;
                for key_type in [0, 1] {
                    if version == 0 && key_type == 1 {
                        continue;
                    }
                    let got = find_coordinator(&payments, id * 10 + key_type as i32, version, key_type, &["g"]).await;
                    assert_eq!(
                        got,
                        vec![("g".to_string(), 0, 1, "kafka-1.payments.example".to_string(), 9092)],
                        "payments, version {version}"
                    );
                    let got = find_coordinator(&billing, id * 10 + key_type as i32, version, key_type, &["g"]).await;
                    assert_eq!(
                        got,
                        vec![("g".to_string(), 0, 1, "n1".to_string(), 9093)],
                        "billing, version {version}"
                    );
                }
            }
            stop(node).await;
        })
    });
}

#[test]
fn find_coordinator_answers_each_batched_key() {
    lotse_sim::check_few_seeds(3, |seed| {
        Sim::new(seed).run(|rt| async move {
            let node = node(&rt, lotse_server::DEFAULT_TENANT).await;
            let conn = kafka_as(&rt, "c1", "n1:9092", "alice", "alice-pw").await;
            let long = "x".repeat(32_768);
            let keys = ["a", "", "b\0c", &long, "d"];
            for (i, version) in (4..=6).enumerate() {
                let got = find_coordinator(&conn, 4 + i as i32, version, 0, &keys).await;
                let want: Vec<Coordinated> = keys
                    .iter()
                    .map(|k| {
                        let good = !k.is_empty() && *k != "b\0c" && k.len() < 32_768;
                        if good {
                            (k.to_string(), 0, 1, "n1".to_string(), 9092)
                        } else {
                            (k.to_string(), INVALID_GROUP_ID, -1, String::new(), -1)
                        }
                    })
                    .collect();
                assert_eq!(got, want, "version {version}: each key in the client's order");
            }
            // Transactional ids as well.
            let got = find_coordinator(&conn, 9, 6, 1, &["t1", "t2"]).await;
            assert_eq!(
                got,
                vec![
                    ("t1".to_string(), 0, 1, "n1".to_string(), 9092),
                    ("t2".to_string(), 0, 1, "n1".to_string(), 9092),
                ]
            );
            // Share groups come with plan 5, and a key type Kafka does not have is no request.
            for (id, key_type) in [(10, 2), (11, 3), (12, -1)] {
                let got = find_coordinator(&conn, id, 6, key_type, &["g"]).await;
                assert_eq!(got[0].1, INVALID_REQUEST, "key type {key_type}: {got:?}");
            }
            // No keys, no answers.
            send(
                &conn,
                10,
                6,
                13,
                3,
                &FindCoordinatorRequest { key_type: 0, coordinator_keys: Vec::new(), ..Default::default() },
            )
            .await;
            let r: FindCoordinatorResponse = answer(&conn, 13, 6, true).await;
            assert!(r.coordinators.is_empty() && r.error_code == 0, "{r:?}");
            stop(node).await;
        })
    });
}

#[test]
fn find_coordinator_needs_describe_and_checks_it_before_the_id() {
    // Kafka's `getCoordinator` authorizes `DESCRIBE` on each group or transactional id first, then checks the id.
    lotse_sim::check_few_seeds(2, |seed| {
        Sim::new(seed).run(|rt| async move {
            let node = node_with(&rt, two_listeners()).await;
            let root = native(&rt, "admin", "alice", "alice-pw", "payments");
            audit_on(&rt, &root).await;
            root.create_tenant("payments").await.unwrap();
            let bind = |who: &str, role: u8, prefix: &str| RoleBindingData {
                prefix: prefix.into(),
                ..user_binding(who, role, "payments")
            };
            // Bob only views; carol consumes under the prefix `app-`; dave has no role in the tenant.
            root.alter_role_bindings(
                vec![bind("bob", role::VIEWER, ""), bind("carol", role::CONSUMER, "app-")],
                Vec::new(),
            )
            .await
            .unwrap();
            rt.sleep(TICK * 20).await;

            // A viewer finds the coordinator of a group and of a transactional id, and describes the group there,
            // as Kafka's admin client does.
            let bob = kafka_as(&rt, "c1", "n1:9092", "bob", "bob-pw").await;
            let got = find_coordinator(&bob, 4, 6, 0, &["orders"]).await;
            assert_eq!(got[0].1, 0, "{got:?}");
            let got = find_coordinator(&bob, 5, 0, 0, &["orders"]).await;
            assert_eq!(got[0].1, 0, "{got:?}");
            let got = find_coordinator(&bob, 6, 3, 1, &["tx"]).await;
            assert_eq!(got[0].1, 0, "{got:?}");
            let described = describe_groups(&bob, 7, 5, &["orders"]).await;
            assert_eq!(described.groups[0].error_code, 0, "{described:?}");
            // With the right, an id that is none is refused as such.
            let got = find_coordinator(&bob, 8, 6, 0, &[""]).await;
            assert_eq!(got[0].1, INVALID_GROUP_ID, "{got:?}");

            // Carol's binding names a prefix: a batch answers each key by its own right.
            let carol = kafka_as(&rt, "c3", "n1:9092", "carol", "carol-pw").await;
            let got = find_coordinator(&carol, 4, 6, 0, &["app-1", "other"]).await;
            assert_eq!((got[0].1, got[1].1), (0, GROUP_AUTHORIZATION_FAILED), "{got:?}");
            let got = find_coordinator(&carol, 5, 6, 1, &["app-1", "other"]).await;
            assert_eq!((got[0].1, got[1].1), (0, TRANSACTIONAL_ID_AUTHORIZATION_FAILED), "{got:?}");

            // Without a right, every key is refused for authorization, an id that is none too, before it is checked.
            let dave = kafka_as(&rt, "c4", "n1:9092", "dave", "dave-pw").await;
            let got = find_coordinator(&dave, 4, 6, 0, &["orders", ""]).await;
            assert_eq!((got[0].1, got[1].1), (GROUP_AUTHORIZATION_FAILED, GROUP_AUTHORIZATION_FAILED), "{got:?}");
            let got = find_coordinator(&dave, 5, 0, 0, &["orders"]).await;
            assert_eq!(got[0].1, GROUP_AUTHORIZATION_FAILED);
            let got = find_coordinator(&dave, 6, 6, 1, &["tx", ""]).await;
            assert_eq!(
                (got[0].1, got[1].1),
                (TRANSACTIONAL_ID_AUTHORIZATION_FAILED, TRANSACTIONAL_ID_AUTHORIZATION_FAILED),
                "{got:?}"
            );

            // Each refusal is in the audit log as denied, with who asked, what, in which tenant and from where.
            let denied = |log: &[lotse_proto::AuditRecord], who: &str, resource: &str, peer: &str| {
                log.iter().any(|r| {
                    r.kind == "denied"
                        && r.principal == who
                        && r.action == "FindCoordinator"
                        && r.resource == resource
                        && r.tenant == "payments"
                        && r.peer.starts_with(peer)
                })
            };
            let mut log = Vec::new();
            for _ in 0..300 {
                log = audit_log(&root).await;
                if denied(&log, "user:dave", "tx", "c4") {
                    break;
                }
                rt.sleep(TICK * 10).await;
            }
            for (who, resource, peer) in [
                ("user:carol", "other", "c3"),
                ("user:dave", "orders", "c4"),
                ("user:dave", "", "c4"),
                ("user:dave", "tx", "c4"),
            ] {
                assert!(denied(&log, who, resource, peer), "{who} {resource:?}: {log:?}");
            }
            assert!(!log.iter().any(|r| r.kind == "denied" && r.principal == "user:bob"), "{log:?}");
            stop(node).await;
        })
    });
}

#[test]
fn find_coordinator_refuses_an_empty_group_id() {
    lotse_sim::check_few_seeds(3, |seed| {
        Sim::new(seed).run(|rt| async move {
            let node = node(&rt, lotse_server::DEFAULT_TENANT).await;
            let conn = kafka_as(&rt, "c1", "n1:9092", "alice", "alice-pw").await;
            for (i, version) in (0..=6).enumerate() {
                let got = find_coordinator(&conn, 4 + i as i32, version, 0, &[""]).await;
                assert_eq!(got[0], (String::new(), INVALID_GROUP_ID, -1, String::new(), -1), "version {version}");
            }
            // An empty transactional id is no request either.
            let got = find_coordinator(&conn, 20, 6, 1, &[""]).await;
            assert_eq!(got[0].1, INVALID_REQUEST);
            stop(node).await;
        })
    });
}

#[test]
fn find_coordinator_is_in_the_api_versions_table() {
    lotse_sim::check_few_seeds(1, |seed| {
        Sim::new(seed).run(|rt| async move {
            let node = node(&rt, lotse_server::DEFAULT_TENANT).await;
            let conn = connect(&rt, "c1").await;
            send(&conn, 18, 4, 1, 3, &ApiVersionsRequest::default()).await;
            let r: ApiVersionsResponse = answer(&conn, 1, 4, false).await;
            let fc = r.api_keys.iter().find(|a| a.api_key == 10).expect("FindCoordinator is listed");
            assert_eq!((fc.min_version, fc.max_version), (0, 6));
            stop(node).await;
        })
    });
}

// Kafka's classic group protocol (ADR 0154): `JoinGroup`, `SyncGroup`, `Heartbeat` and `LeaveGroup`, served by the
// leader of the coordinator group, a generation persisted once its leader synced and given out only once written.

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};

use lotse_kafka::messages::join_group_request::JoinGroupRequestProtocol;
use lotse_kafka::messages::leave_group_request::MemberIdentity;
use lotse_kafka::messages::{
    HeartbeatRequest, HeartbeatResponse, JoinGroupRequest, JoinGroupResponse, LeaveGroupRequest, LeaveGroupResponse,
    SyncGroupRequest, SyncGroupResponse,
};
use lotse_kafka::testing::{ClassicMember, ClassicVersions};

const COORDINATOR_LOAD_IN_PROGRESS: i16 = 14;
const NOT_COORDINATOR: i16 = 16;
const ILLEGAL_GENERATION: i16 = 22;
const INCONSISTENT_GROUP_PROTOCOL: i16 = 23;
const UNKNOWN_MEMBER_ID: i16 = 25;
const REBALANCE_IN_PROGRESS: i16 = 27;

/// Waits until the cluster runs at cluster version 0.5 or later, which Kafka's groups need.
async fn kafka_groups_on(rt: &SimRuntime, root: &Client<SimRuntime>) {
    for _ in 0..600 {
        let v = root.describe_upgrade().await.ok().and_then(|d| d.cluster_version);
        if v.is_some_and(|v| v >= lotse_proto::cluster_version::of(0, 5)) {
            return;
        }
        rt.sleep(TICK * 10).await;
    }
    panic!("the cluster takes version 0.5");
}

/// Three nodes with stream `orders` of six partitions on all of them, at cluster version 0.5, and a native admin.
async fn classic_cluster(rt: &SimRuntime) -> (BTreeMap<NodeId, Node<SimRuntime>>, Client<SimRuntime>) {
    let nodes = cluster_of(rt, 3, |_| Default::default()).await;
    let root = Client::new(
        rt.node("admin"),
        ClientConfig {
            retry_for: Duration::from_secs(10),
            credentials: Some(Credentials::Scram { user: "alice".into(), password: "alice-pw".into() }),
            ..ClientConfig::new((1..=3).map(|i| format!("n{i}:9000")).collect())
        },
    );
    kafka_groups_on(rt, &root).await;
    root.create_stream("orders", 6, 3).await.unwrap();
    // Every node knows the topic, so a generation's leader sees its six partitions wherever it asks.
    for n in 1..=3 {
        let conn = kafka_as(rt, "probe", &format!("n{n}:9092"), "alice", "alice-pw").await;
        let mut id = 4;
        loop {
            id += 1;
            let m = metadata(&conn, id, 12, Some(&["orders"]), false).await;
            if m.topics.first().is_some_and(|t| t.error_code == 0 && t.partitions.len() == 6) {
                break;
            }
            rt.sleep(TICK * 10).await;
        }
    }
    (nodes, root)
}

/// A classic member of `group` reading `orders`, on host `host`, that knows the Kafka listeners of `n` nodes.
fn classic_member(rt: &SimRuntime, host: &str, group: &str, n: NodeId) -> ClassicMember<SimRuntime> {
    let mut config = testing::Config::new((1..=n).map(|i| format!("n{i}:9092")).collect(), "alice", "alice-pw");
    config.retry_for = Duration::from_secs(5);
    ClassicMember::new(rt.node(host), config, group, &["orders"])
}

/// What a running member reached, as [`run_classic`] records it.
#[derive(Debug, Clone, Default)]
struct Reached {
    member_id: String,
    generation: i32,
    assignment: BTreeMap<String, Vec<i32>>,
    /// When a heartbeat was last answered 0 since the last successful sync.
    ok_at: Option<lotse_rt::Instant>,
    /// How often it joined.
    joins: u64,
    /// Answers no Kafka consumer expects.
    unexpected: Vec<String>,
}

type Board = Arc<Mutex<BTreeMap<String, Reached>>>;

/// Runs `m` as Kafka's consumer runs the classic protocol until `stop`: join and sync, then a heartbeat every
/// 300 ms, joining again when a heartbeat says the generation is over; what it reaches goes to `board` as `name`.
async fn run_classic(
    rt: SimRuntime,
    mut m: ClassicMember<SimRuntime>,
    name: String,
    board: Board,
    stop: Arc<AtomicBool>,
) -> ClassicMember<SimRuntime> {
    let retry = |code| matches!(code, NOT_COORDINATOR | COORDINATOR_NOT_AVAILABLE | COORDINATOR_LOAD_IN_PROGRESS);
    let note =
        |board: &Board, what: String| board.lock().unwrap().entry(name.clone()).or_default().unexpected.push(what);
    let mut joined = false;
    while !stop.load(Ordering::SeqCst) {
        if !joined {
            board.lock().unwrap().entry(name.clone()).or_default().joins += 1;
            match m.join().await {
                Ok(r) if r.error_code == 0 => {}
                Ok(r) => {
                    if !retry(r.error_code) && !matches!(r.error_code, UNKNOWN_MEMBER_ID | REBALANCE_IN_PROGRESS) {
                        note(&board, format!("join: {r:?}"));
                    }
                    rt.sleep(Duration::from_millis(100)).await;
                    continue;
                }
                Err(_) => {
                    rt.sleep(Duration::from_millis(100)).await;
                    continue;
                }
            }
            match m.sync().await {
                Ok(r) if r.error_code == 0 => {
                    let mut b = board.lock().unwrap();
                    let e = b.entry(name.clone()).or_default();
                    (e.member_id, e.generation, e.assignment) =
                        (m.member_id.clone(), m.generation, m.assignment().clone());
                    e.ok_at = None;
                    joined = true;
                }
                Ok(r) => {
                    if !retry(r.error_code)
                        && !matches!(r.error_code, UNKNOWN_MEMBER_ID | REBALANCE_IN_PROGRESS | ILLEGAL_GENERATION)
                    {
                        note(&board, format!("sync: {r:?}"));
                    }
                    rt.sleep(Duration::from_millis(100)).await;
                }
                Err(_) => rt.sleep(Duration::from_millis(100)).await,
            }
            continue;
        }
        rt.sleep(Duration::from_millis(300)).await;
        match m.heartbeat().await {
            Ok(r) if r.error_code == 0 => board.lock().unwrap().get_mut(&name).unwrap().ok_at = Some(rt.now()),
            Ok(r) if matches!(r.error_code, REBALANCE_IN_PROGRESS | ILLEGAL_GENERATION | UNKNOWN_MEMBER_ID) => {
                joined = false
            }
            Ok(r) if retry(r.error_code) => {}
            Ok(r) => note(&board, format!("heartbeat: {r:?}")),
            Err(_) => {}
        }
    }
    m
}

/// Running members by name: each one's stop flag and task.
type Running = BTreeMap<String, (Arc<AtomicBool>, <SimRuntime as Spawn>::JoinHandle<ClassicMember<SimRuntime>>)>;

/// Runs each named member in a task of its own, each with its own stop flag.
fn run_all(
    rt: &SimRuntime,
    members: impl IntoIterator<Item = (impl Into<String>, ClassicMember<SimRuntime>)>,
    board: &Board,
) -> Running {
    members
        .into_iter()
        .map(|(name, m)| {
            let name: String = name.into();
            let stop = Arc::new(AtomicBool::new(false));
            let task = rt.spawn(run_classic(rt.clone(), m, name.clone(), board.clone(), stop.clone()));
            (name, (stop, task))
        })
        .collect()
}

/// Stops every running member and hands them back by name.
async fn stop_members(running: Running) -> BTreeMap<String, ClassicMember<SimRuntime>> {
    for (stop, _) in running.values() {
        stop.store(true, Ordering::SeqCst);
    }
    let mut out = BTreeMap::new();
    for (name, (_, task)) in running {
        out.insert(name, task.await);
    }
    out
}

/// Waits until the members named sit in one generation, each with a heartbeat answered 0 after `since` and after
/// its last sync, and nothing unexpected answered; that generation and what each reached.
async fn settled(
    rt: &SimRuntime,
    board: &Board,
    names: &[&str],
    since: lotse_rt::Instant,
) -> (i32, BTreeMap<String, Reached>) {
    for _ in 0..1500 {
        {
            let b = board.lock().unwrap();
            for r in b.values() {
                assert!(r.unexpected.is_empty(), "{b:?}");
            }
            let all: Vec<&Reached> = names.iter().filter_map(|n| b.get(*n)).collect();
            if all.len() == names.len()
                && all.iter().all(|r| r.ok_at.is_some_and(|t| t > since) && r.generation == all[0].generation)
            {
                let reached = names.iter().map(|n| (n.to_string(), b[*n].clone())).collect();
                return (all[0].generation, reached);
            }
        }
        rt.sleep(TICK * 10).await;
    }
    panic!("{names:?} settle in one generation: {:?}", board.lock().unwrap());
}

/// Every partition of `orders` is assigned once among `reached`, and each member holds `each`.
fn whole_and_disjoint(reached: &BTreeMap<String, Reached>, each: usize) {
    let mut all: Vec<i32> =
        reached.values().flat_map(|r| r.assignment.get("orders").cloned().unwrap_or_default()).collect();
    all.sort();
    assert_eq!(all, (0..6).collect::<Vec<i32>>(), "each partition once: {reached:?}");
    for (name, r) in reached {
        assert_eq!(r.assignment.get("orders").map_or(0, Vec::len), each, "{name}: {reached:?}");
    }
}

/// A `JoinGroup` for `group` as `member_id` with the `range` protocol, at `version`'s fields.
fn join_request(group: &str, member_id: &str, version: i16) -> JoinGroupRequest {
    JoinGroupRequest {
        group_id: group.into(),
        session_timeout_ms: 10_000,
        rebalance_timeout_ms: if version >= 1 { 10_000 } else { -1 },
        member_id: member_id.into(),
        protocol_type: "consumer".into(),
        protocols: vec![JoinGroupRequestProtocol {
            name: "range".into(),
            metadata: testing::subscription(&["orders".to_string()]),
            ..Default::default()
        }],
        ..Default::default()
    }
}

async fn join_raw(conn: &SimConn, id: i32, version: i16, req: &JoinGroupRequest) -> JoinGroupResponse {
    send(conn, JoinGroupRequest::API_KEY, version, id, JoinGroupRequest::FLEXIBLE_FROM, req).await;
    answer(conn, id, version, version >= JoinGroupResponse::FLEXIBLE_FROM).await
}

/// `SyncGroup`, `Heartbeat` and `LeaveGroup` of `group` as member `m` of generation 1, each at its newest version:
/// their three error codes.
async fn sync_heartbeat_leave(conn: &SimConn, id: i32, group: &str, m: &str) -> (i16, i16, i16) {
    let sync = SyncGroupRequest {
        group_id: group.into(),
        generation_id: 1,
        member_id: m.into(),
        protocol_type: Some("consumer".into()),
        protocol_name: Some("range".into()),
        ..Default::default()
    };
    send(conn, SyncGroupRequest::API_KEY, 5, id, SyncGroupRequest::FLEXIBLE_FROM, &sync).await;
    let s: SyncGroupResponse = answer(conn, id, 5, true).await;
    let hb = HeartbeatRequest { group_id: group.into(), generation_id: 1, member_id: m.into(), ..Default::default() };
    send(conn, HeartbeatRequest::API_KEY, 4, id + 1, HeartbeatRequest::FLEXIBLE_FROM, &hb).await;
    let h: HeartbeatResponse = answer(conn, id + 1, 4, true).await;
    let leave = LeaveGroupRequest {
        group_id: group.into(),
        members: vec![MemberIdentity { member_id: m.into(), ..Default::default() }],
        ..Default::default()
    };
    send(conn, LeaveGroupRequest::API_KEY, 5, id + 2, LeaveGroupRequest::FLEXIBLE_FROM, &leave).await;
    let l: LeaveGroupResponse = answer(conn, id + 2, 5, true).await;
    (s.error_code, h.error_code, l.error_code)
}

#[test]
fn three_classic_members_join_sync_and_split_a_topics_partitions() {
    lotse_sim::check_few_seeds(3, |seed| {
        Sim::new(seed).run(|rt| async move {
            let (nodes, _root) = classic_cluster(&rt).await;
            let board = Board::default();
            // One of them speaks the oldest versions: JoinGroup v0 has neither a rebalance timeout nor the member id
            // round trip.
            let mut oldest = classic_member(&rt, "c3", "readers", 3);
            oldest.versions = ClassicVersions::OLDEST;
            let since = rt.now();
            let running = run_all(
                &rt,
                vec![
                    ("a", classic_member(&rt, "c1", "readers", 3)),
                    ("b", classic_member(&rt, "c2", "readers", 3)),
                    ("c", oldest),
                ],
                &board,
            );
            let (generation, reached) = settled(&rt, &board, &["a", "b", "c"], since).await;
            assert_eq!(generation, 1, "all three joined within the initial delay: one generation");
            whole_and_disjoint(&reached, 2);
            stop_members(running).await;
            stop_all(nodes).await;
        })
    });
}

#[test]
fn a_classic_member_leaving_gives_its_partitions_to_the_others_in_the_next_generation() {
    lotse_sim::check_few_seeds(3, |seed| {
        Sim::new(seed).run(|rt| async move {
            let (nodes, _root) = classic_cluster(&rt).await;
            let board = Board::default();
            let mut running = run_all(
                &rt,
                vec![
                    ("a", classic_member(&rt, "c1", "readers", 3)),
                    ("b", classic_member(&rt, "c2", "readers", 3)),
                    ("c", classic_member(&rt, "c3", "readers", 3)),
                ],
                &board,
            );
            let (generation, _) = settled(&rt, &board, &["a", "b", "c"], rt.now()).await;
            assert_eq!(generation, 1);
            let c = running.remove("c").unwrap();
            let mut c = stop_members([("c".to_string(), c)].into()).await.remove("c").unwrap();
            let left = c.leave().await.expect("the leave is answered");
            assert_eq!(left.error_code, 0, "{left:?}");
            assert_eq!(left.members.len(), 1, "{left:?}");
            assert_eq!((left.members[0].member_id.as_str(), left.members[0].error_code), (c.member_id.as_str(), 0));
            let (generation, reached) = settled(&rt, &board, &["a", "b"], rt.now()).await;
            assert_eq!(generation, 2, "the leave ends generation 1");
            whole_and_disjoint(&reached, 3);
            stop_members(running).await;
            stop_all(nodes).await;
        })
    });
}

#[test]
fn a_classic_join_on_a_node_that_is_not_the_coordinator_answers_not_coordinator() {
    lotse_sim::check_few_seeds(3, |seed| {
        Sim::new(seed).run(|rt| async move {
            let (nodes, _root) = classic_cluster(&rt).await;
            let leader = leader_among(&rt, &nodes, &[1, 2, 3], COORDINATOR_GROUP).await;
            let other = (1..=3).find(|n| *n != leader).unwrap();
            let conn = kafka_as(&rt, "c1", &format!("n{other}:9092"), "alice", "alice-pw").await;
            for (i, version) in [0, 4, 9].into_iter().enumerate() {
                let r = join_raw(&conn, 10 + i as i32, version, &join_request("readers", "", version)).await;
                assert_eq!((r.error_code, r.generation_id), (NOT_COORDINATOR, -1), "version {version}: {r:?}");
            }
            let codes = sync_heartbeat_leave(&conn, 20, "readers", "m").await;
            assert_eq!(codes, (NOT_COORDINATOR, NOT_COORDINATOR, NOT_COORDINATOR));
            stop_all(nodes).await;
        })
    });
}

#[test]
fn a_classic_generation_survives_a_coordinator_failover() {
    lotse_sim::check_few_seeds(3, |seed| {
        Sim::new(seed).run(|rt| async move {
            let (mut nodes, _root) = classic_cluster(&rt).await;
            let board = Board::default();
            let names = ["a", "b", "c"];
            let running = run_all(
                &rt,
                names.iter().enumerate().map(|(i, n)| (*n, classic_member(&rt, &format!("c{i}"), "readers", 3))),
                &board,
            );
            let (generation, _) = settled(&rt, &board, &names, rt.now()).await;
            assert_eq!(generation, 1);
            let mut members = stop_members(running).await;
            let ids: BTreeMap<String, String> = members.iter().map(|(n, m)| (n.clone(), m.member_id.clone())).collect();

            // A rebalance whose leader syncs while the coordinator's leader is cut off from the other nodes: the
            // generation's record cannot be written, so no answer may give the generation out.
            let l = leader_among(&rt, &nodes, &[1, 2, 3], COORDINATOR_GROUP).await;
            let leader_name = members.iter().find(|(_, m)| m.leads()).map(|(n, _)| n.clone()).expect("a leader");
            let mut leader = members.remove(&leader_name).unwrap();
            let rejoin = rt.spawn(async move {
                let r = leader.join().await;
                (leader, r)
            });
            rt.sleep(Duration::from_millis(300)).await;
            let followers: Vec<_> = std::mem::take(&mut members)
                .into_iter()
                .map(|(name, mut m)| {
                    rt.spawn(async move {
                        let j = m.join().await;
                        let s = m.sync().await;
                        (name, m, j, s)
                    })
                })
                .collect();
            let (mut leader, j) = rejoin.await;
            let j = j.expect("the join is answered");
            assert_eq!((j.error_code, j.generation_id), (0, 2), "{j:?}");
            rt.sleep(Duration::from_millis(300)).await;
            for other in (1..=3).filter(|n| *n != l) {
                rt.net().block(&format!("n{l}"), &format!("n{other}"));
            }
            let s = leader.sync().await.expect("the sync is answered");
            assert_eq!(s.error_code, NOT_COORDINATOR, "generation 2 was never written: {s:?}");
            members.insert(leader_name.clone(), leader);
            for f in followers {
                let (name, m, j, s) = f.await;
                assert_eq!(j.expect("answered").error_code, 0, "{name}");
                let s = s.expect("the sync is answered");
                assert_eq!(s.error_code, NOT_COORDINATOR, "{name}: generation 2 was never written: {s:?}");
                members.insert(name, m);
            }
            for _ in 0..600 {
                if leader_of(&nodes, &[1, 2, 3], COORDINATOR_GROUP).is_some_and(|(n, _)| n != l) {
                    break;
                }
                rt.sleep(TICK * 10).await;
            }
            rt.net().heal();

            // The members rejoin on the new coordinator with their member ids and complete a generation.
            let running = run_all(&rt, members, &board);
            let (generation, reached) = settled(&rt, &board, &names, rt.now()).await;
            whole_and_disjoint(&reached, 2);
            for (name, r) in &reached {
                assert_eq!(r.member_id, ids[name], "{name} kept its member id");
            }

            // That generation is written: its leader leaving hands group 2 to another node, where the members'
            // heartbeats of the same generation are answered 0, and none of them has to join again.
            let l = leader_among(&rt, &nodes, &[1, 2, 3], COORDINATOR_GROUP).await;
            let joins: BTreeMap<String, u64> =
                board.lock().unwrap().iter().map(|(n, r)| (n.clone(), r.joins)).collect();
            nodes[&l].handle().leave(Duration::from_secs(30));
            let gone = nodes.remove(&l).unwrap();
            gone.join().await.unwrap();
            let after = rt.now();
            let survivors: Vec<NodeId> = (1..=3).filter(|n| *n != l).collect();
            let now = leader_among(&rt, &nodes, &survivors, COORDINATOR_GROUP).await;
            assert_ne!(now, l);
            let (survived, _) = settled(&rt, &board, &names, after).await;
            assert_eq!(survived, generation, "the stable generation survives the failover");
            let joins_after: BTreeMap<String, u64> =
                board.lock().unwrap().iter().map(|(n, r)| (n.clone(), r.joins)).collect();
            assert_eq!(joins_after, joins, "no member joined again");
            stop_members(running).await;
            stop_all(nodes).await;
        })
    });
}

#[test]
fn a_rebalance_in_progress_at_a_failover_is_rejoined_on_the_new_coordinator() {
    lotse_sim::check_few_seeds(3, |seed| {
        Sim::new(seed).run(|rt| async move {
            let (nodes, _root) = classic_cluster(&rt).await;
            let board = Board::default();
            let names = ["a", "b", "c"];
            let running = run_all(
                &rt,
                names
                    .iter()
                    .enumerate()
                    .map(|(i, n)| (n.to_string(), classic_member(&rt, &format!("c{i}"), "readers", 3))),
                &board,
            );
            let (generation, _) = settled(&rt, &board, &names, rt.now()).await;
            assert_eq!(generation, 1);
            let mut members = stop_members(running).await;
            let ids: BTreeMap<String, String> = members.iter().map(|(n, m)| (n.clone(), m.member_id.clone())).collect();

            // The leader's join starts a rebalance and waits for the others, which do not come before the
            // coordinator's leader is cut off from the other nodes.
            let l = leader_among(&rt, &nodes, &[1, 2, 3], COORDINATOR_GROUP).await;
            let leader_name = members.iter().find(|(_, m)| m.leads()).map(|(n, _)| n.clone()).expect("a leader");
            let mut leader = members.remove(&leader_name).unwrap();
            let rejoin = rt.spawn(async move {
                let r = leader.join().await;
                (leader, r)
            });
            rt.sleep(Duration::from_millis(300)).await;
            for other in (1..=3).filter(|n| *n != l) {
                rt.net().block(&format!("n{l}"), &format!("n{other}"));
            }
            let (leader, j) = rejoin.await;
            let j = j.expect("the waiting join is answered");
            assert_eq!(j.error_code, NOT_COORDINATOR, "{j:?}");
            members.insert(leader_name, leader);
            for _ in 0..600 {
                if leader_of(&nodes, &[1, 2, 3], COORDINATOR_GROUP).is_some_and(|(n, _)| n != l) {
                    break;
                }
                rt.sleep(TICK * 10).await;
            }
            rt.net().heal();

            // On the new coordinator the members rejoin with their member ids and complete generation 2.
            let running = run_all(&rt, members, &board);
            let (generation, reached) = settled(&rt, &board, &names, rt.now()).await;
            assert_eq!(generation, 2, "the generation after the one persisted");
            whole_and_disjoint(&reached, 2);
            for (name, r) in &reached {
                assert_eq!(r.member_id, ids[name], "{name} rejoined with its member id");
            }
            stop_members(running).await;
            stop_all(nodes).await;
        })
    });
}

#[test]
fn a_classic_join_while_0_4_is_in_force_is_refused_and_nothing_is_written() {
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
            let before = node.handle().status(COORDINATOR_GROUP).unwrap();
            let conn = kafka_as(&rt, "c1", KAFKA_ADDR, "alice", "alice-pw").await;
            for (i, version) in [0, 4, 9].into_iter().enumerate() {
                let r = join_raw(&conn, 10 + i as i32, version, &join_request("readers", "", version)).await;
                assert_eq!(r.error_code, UNSUPPORTED_VERSION, "version {version}: {r:?}");
            }
            let codes = sync_heartbeat_leave(&conn, 20, "readers", "m").await;
            assert_eq!(codes, (UNSUPPORTED_VERSION, UNSUPPORTED_VERSION, UNSUPPORTED_VERSION));
            rt.sleep(TICK * 50).await;
            let after = node.handle().status(COORDINATOR_GROUP).unwrap();
            assert_eq!((after.commit, after.applied), (before.commit, before.applied), "nothing was written");
            stop(node).await;
        })
    });
}

#[test]
fn a_classic_join_without_the_consumer_role_on_the_group_is_refused() {
    lotse_sim::check_few_seeds(2, |seed| {
        Sim::new(seed).run(|rt| async move {
            let node = node(&rt, lotse_server::DEFAULT_TENANT).await;
            let root = native(&rt, "admin", "alice", "alice-pw", lotse_server::DEFAULT_TENANT);
            audit_on(&rt, &root).await;
            kafka_groups_on(&rt, &root).await;
            root.alter_role_bindings(vec![user_binding("bob", role::VIEWER, lotse_server::DEFAULT_TENANT)], Vec::new())
                .await
                .unwrap();
            rt.sleep(TICK * 20).await;
            let bob = kafka_as(&rt, "c1", KAFKA_ADDR, "bob", "bob-pw").await;
            for (i, version) in [0, 9].into_iter().enumerate() {
                let r = join_raw(&bob, 10 + i as i32, version, &join_request("readers", "", version)).await;
                assert_eq!(r.error_code, GROUP_AUTHORIZATION_FAILED, "version {version}: {r:?}");
            }
            let codes = sync_heartbeat_leave(&bob, 20, "readers", "m").await;
            assert_eq!(codes, (GROUP_AUTHORIZATION_FAILED, GROUP_AUTHORIZATION_FAILED, GROUP_AUTHORIZATION_FAILED));
            let denied = |log: &[lotse_proto::AuditRecord]| {
                log.iter().any(|r| {
                    r.kind == "denied"
                        && r.principal == "user:bob"
                        && r.resource == "readers"
                        && r.tenant == lotse_server::DEFAULT_TENANT
                        && r.peer.starts_with("c1")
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

/// A native connection to `addr` signed in with alice's certificate.
async fn native_conn(rt: &SimRuntime, host: &str, addr: &str) -> SimConn {
    let client = rt.node(host).with_identity(Some(PeerIdentity::Principal("alice".into())));
    client.connect(addr, Link::Client).await.expect("the node takes the connection")
}

/// A native `GroupHeartbeat` that joins `group` in the default tenant: the answer.
async fn native_join(conn: &SimConn, id: u32, group: &str) -> lotse_proto::GroupHeartbeatResponse {
    let req = lotse_proto::Request::GroupHeartbeat(lotse_proto::GroupHeartbeatRequest {
        group_id: group.into(),
        tenant: lotse_server::DEFAULT_TENANT.into(),
        member_id: String::new(),
        member_epoch: 0,
        rebalance_timeout_ms: 10_000,
        subscribed: Some(Vec::new()),
        owned: None,
        instance_id: None,
        subscribed_pattern: None,
    });
    conn.send(lotse_proto::encode_request(id, &req)).await.unwrap();
    let frame = conn.recv().await.unwrap().expect("an answer");
    match lotse_proto::decode_response(frame, req.api_key()).unwrap().1 {
        lotse_proto::Response::GroupHeartbeat(r) => r,
        other => panic!("a heartbeat answer: {other:?}"),
    }
}

#[test]
fn a_classic_join_for_a_native_group_with_members_is_refused() {
    lotse_sim::check_few_seeds(2, |seed| {
        Sim::new(seed).run(|rt| async move {
            let (node, root) = with_orders(&rt).await;
            kafka_groups_on(&rt, &root).await;
            let native = native_conn(&rt, "nat", "n1:9000").await;
            let joined = native_join(&native, 1, "shared").await;
            assert_eq!(joined.error, lotse_proto::ErrorCode::NONE, "{joined:?}");
            let conn = kafka_as(&rt, "c1", KAFKA_ADDR, "alice", "alice-pw").await;
            let r = join_raw(&conn, 10, 9, &join_request("shared", "", 9)).await;
            assert_eq!(r.error_code, INCONSISTENT_GROUP_PROTOCOL, "{r:?}");
            stop(node).await;
        })
    });
}

#[test]
fn a_native_heartbeat_for_a_classic_group_with_members_is_refused() {
    lotse_sim::check_few_seeds(2, |seed| {
        Sim::new(seed).run(|rt| async move {
            let (node, root) = with_orders(&rt).await;
            kafka_groups_on(&rt, &root).await;
            let native = native_conn(&rt, "nat", "n1:9000").await;
            // A classic member still in its first rebalance: only the coordinator's memory holds it.
            let mut joining = classic_member(&rt, "c1", "joining", 1);
            let waiting = rt.spawn(async move {
                let r = joining.join().await;
                (joining, r)
            });
            rt.sleep(Duration::from_millis(500)).await;
            let refused = native_join(&native, 1, "joining").await;
            assert_eq!(refused.error, lotse_proto::ErrorCode::INCONSISTENT_GROUP_PROTOCOL, "{refused:?}");
            let (mut joining, j) = waiting.await;
            assert_eq!(j.unwrap().error_code, 0);
            // And a stable one, written to the coordinator group.
            assert_eq!(joining.sync().await.unwrap().error_code, 0);
            let refused = native_join(&native, 2, "joining").await;
            assert_eq!(refused.error, lotse_proto::ErrorCode::INCONSISTENT_GROUP_PROTOCOL, "{refused:?}");
            assert_eq!(joining.heartbeat().await.unwrap().error_code, 0, "the classic member keeps its place");
            stop(node).await;
        })
    });
}

// Kafka's OffsetCommit and OffsetFetch (ADR 0154): a commit from either dialect is one `GroupOffsets` record of the
// coordinator group, keyed by the stream's resource id, checked by the group's kind.

use lotse_kafka::messages::offset_commit_request::{OffsetCommitRequestPartition, OffsetCommitRequestTopic};
use lotse_kafka::messages::{OffsetCommitRequest, OffsetCommitResponse};
use lotse_kafka::testing::{Committed, CommittedOffset};

const OFFSET_METADATA_TOO_LARGE: i16 = 12;
const INVALID_COMMIT_OFFSET_SIZE: i16 = 28;

/// A member of `group` that never joined, reading `orders` on one node: it commits as Kafka's simple consumers and
/// admin clients do, with no member id and generation −1.
fn simple(rt: &SimRuntime, host: &str, group: &str) -> ClassicMember<SimRuntime> {
    classic_member(rt, host, group, 1)
}

/// The codes of every partition of a commit's answer, in order.
fn commit_codes(r: &OffsetCommitResponse) -> Vec<i16> {
    r.topics.iter().flat_map(|t| t.partitions.iter().map(|p| p.error_code)).collect()
}

/// The committed offset of partition `p` of `orders` in `c`.
fn orders_at(c: &Committed, p: i32) -> &CommittedOffset {
    c.partitions.get(&("orders".to_string(), p)).unwrap_or_else(|| panic!("orders/{p} in {c:?}"))
}

#[test]
fn a_classic_member_commits_and_a_restarted_member_fetches_the_offset() {
    lotse_sim::check_few_seeds(3, |seed| {
        Sim::new(seed).run(|rt| async move {
            let (nodes, _root) = classic_cluster(&rt).await;
            let board = Board::default();
            let running = run_all(
                &rt,
                vec![("a", classic_member(&rt, "c1", "readers", 3)), ("b", classic_member(&rt, "c2", "readers", 3))],
                &board,
            );
            let (generation, _) = settled(&rt, &board, &["a", "b"], rt.now()).await;
            assert_eq!(generation, 1);
            let mut members = stop_members(running).await;
            let a = members.get_mut("a").unwrap();
            let mine = a.assignment()["orders"].clone();
            let offsets: Vec<(&str, i32, i64, Option<&str>)> =
                mine.iter().map(|&p| ("orders", p, 10 + i64::from(p), Some("from a"))).collect();
            // Version 10 names the topic by id.
            let r = a.commit(&offsets).await.expect("the commit is answered");
            assert_eq!(commit_codes(&r), vec![0; mine.len()], "{r:?}");
            assert!(r.topics.iter().all(|t| t.topic_id != [0; 16]), "by id: {r:?}");

            // A member that starts afresh reads what a committed, and −1 where nothing is, at every shape of the
            // answer: by id (10), several groups by name (8), one group by name (7) and the oldest (1).
            let all: Vec<i32> = (0..6).collect();
            for version in [10, 8, 7, 1] {
                let mut fresh = classic_member(&rt, "c9", "readers", 3);
                fresh.versions.fetch = version;
                let c = fresh.committed(Some(&[("orders", &all)])).await.expect("the fetch is answered");
                assert_eq!(c.error_code, 0, "v{version}: {c:?}");
                for p in 0..6 {
                    let got = orders_at(&c, p);
                    if mine.contains(&p) {
                        let metadata = Some("from a".to_string());
                        assert_eq!((got.error_code, got.offset, &got.metadata), (0, 10 + i64::from(p), &metadata));
                    } else {
                        assert_eq!((got.error_code, got.offset), (0, -1), "v{version} {p}: {c:?}");
                    }
                    // Committed with no leader epoch; version 1 has no field for one.
                    assert_eq!(got.leader_epoch, -1, "v{version} {p}: {c:?}");
                }
            }
            // Every topic of the group, asked for with none named.
            let mut fresh = classic_member(&rt, "c9", "readers", 3);
            let c = fresh.committed(None).await.unwrap();
            let listed: Vec<i32> = c.partitions.keys().map(|(_, p)| *p).collect();
            assert_eq!(listed, mine, "{c:?}");
            stop_all(nodes).await;
        })
    });
}

#[test]
fn a_commit_from_an_old_generation_is_refused_and_the_offset_stays() {
    lotse_sim::check_few_seeds(3, |seed| {
        Sim::new(seed).run(|rt| async move {
            let (nodes, _root) = classic_cluster(&rt).await;
            let board = Board::default();
            let running = run_all(
                &rt,
                vec![("a", classic_member(&rt, "c1", "readers", 3)), ("b", classic_member(&rt, "c2", "readers", 3))],
                &board,
            );
            let (generation, _) = settled(&rt, &board, &["a", "b"], rt.now()).await;
            assert_eq!(generation, 1);
            let mut members = stop_members(running).await;
            let a_id = members["a"].member_id.clone();
            let p = members["a"].assignment()["orders"][0];
            let r = members.get_mut("a").unwrap().commit(&[("orders", p, 5, None)]).await.unwrap();
            assert_eq!(commit_codes(&r), vec![0], "{r:?}");

            // A third member joins: a later generation for all three, a keeping its member id.
            let mut back: Vec<(String, ClassicMember<SimRuntime>)> = members.into_iter().collect();
            back.push(("c".into(), classic_member(&rt, "c3", "readers", 3)));
            let running = run_all(&rt, back, &board);
            let (generation, reached) = settled(&rt, &board, &["a", "b", "c"], rt.now()).await;
            assert!(generation >= 2, "{reached:?}");
            assert_eq!(reached["a"].member_id, a_id);

            // As a of generation 1: refused, at the oldest version too, and the offset stays.
            for version in [10, 2] {
                let mut stale = classic_member(&rt, "c9", "readers", 3);
                (stale.member_id, stale.generation, stale.versions.commit) = (a_id.clone(), 1, version);
                let r = stale.commit(&[("orders", p, 99, None)]).await.unwrap();
                assert_eq!(commit_codes(&r), vec![ILLEGAL_GENERATION], "v{version}: {r:?}");
            }
            let mut fresh = classic_member(&rt, "c9", "readers", 3);
            let c = fresh.committed(Some(&[("orders", &[p])])).await.unwrap();
            assert_eq!(orders_at(&c, p).offset, 5, "{c:?}");
            // The same member id with the current generation commits.
            let mut current = classic_member(&rt, "c9", "readers", 3);
            (current.member_id, current.generation) = (a_id.clone(), generation);
            let r = current.commit(&[("orders", p, 6, None)]).await.unwrap();
            assert_eq!(commit_codes(&r), vec![0], "{r:?}");
            // A member id the group does not know.
            let mut unknown = classic_member(&rt, "c9", "readers", 3);
            (unknown.member_id, unknown.generation) = ("nobody".into(), generation);
            let r = unknown.commit(&[("orders", p, 7, None)]).await.unwrap();
            assert_eq!(commit_codes(&r), vec![UNKNOWN_MEMBER_ID], "{r:?}");
            let c = fresh.committed(Some(&[("orders", &[p])])).await.unwrap();
            assert_eq!(orders_at(&c, p).offset, 6, "{c:?}");
            stop_members(running).await;
            stop_all(nodes).await;
        })
    });
}

#[test]
fn a_simple_consumer_commits_with_generation_minus_1_only_while_the_group_is_empty() {
    lotse_sim::check_few_seeds(3, |seed| {
        Sim::new(seed).run(|rt| async move {
            let (node, root) = with_orders(&rt).await;
            kafka_groups_on(&rt, &root).await;
            let mut s = simple(&rt, "s", "readers");
            // No group yet: taken.
            let r = s.commit(&[("orders", 0, 3, None)]).await.unwrap();
            assert_eq!(commit_codes(&r), vec![0], "{r:?}");

            // While members run the group, a commit without a member id is refused and changes nothing.
            let board = Board::default();
            let running = run_all(&rt, vec![("a", classic_member(&rt, "c1", "readers", 1))], &board);
            settled(&rt, &board, &["a"], rt.now()).await;
            for version in [10, 2] {
                s.versions.commit = version;
                let r = s.commit(&[("orders", 0, 9, None)]).await.unwrap();
                assert_eq!(commit_codes(&r), vec![UNKNOWN_MEMBER_ID], "v{version}: {r:?}");
            }
            assert_eq!(orders_at(&s.committed(Some(&[("orders", &[0])])).await.unwrap(), 0).offset, 3);

            // Once the last member left, the group is empty and takes it again.
            let mut members = stop_members(running).await;
            let left = members.get_mut("a").unwrap().leave().await.unwrap();
            assert_eq!(left.members.first().map(|m| m.error_code), Some(0), "{left:?}");
            let mut taken = false;
            for _ in 0..300 {
                let r = s.commit(&[("orders", 0, 4, None)]).await.unwrap();
                match commit_codes(&r)[..] {
                    [0] => {
                        taken = true;
                        break;
                    }
                    // While the group completes its last rebalance.
                    [UNKNOWN_MEMBER_ID] => rt.sleep(TICK * 10).await,
                    _ => panic!("{r:?}"),
                }
            }
            assert!(taken, "the empty group takes the commit");
            assert_eq!(orders_at(&s.committed(Some(&[("orders", &[0])])).await.unwrap(), 0).offset, 4);
            stop(node).await;
        })
    });
}

#[test]
fn a_native_reader_resumes_from_the_offset_a_kafka_consumer_committed() {
    lotse_sim::check_few_seeds(3, |seed| {
        Sim::new(seed).run(|rt| async move {
            let (node, root) = with_orders(&rt).await;
            kafka_groups_on(&rt, &root).await;
            let mut at = BTreeMap::new();
            for i in 0..10 {
                let value = format!("r{i}");
                let offset =
                    root.produce("orders", 0, native_batch(&[(1000 + i, None, value.as_bytes())])).await.unwrap();
                at.insert(i, offset);
            }
            let mut s = simple(&rt, "s", "readers");
            let r = s.commit(&[("orders", 0, at[&7] as i64, Some("kafka"))]).await.unwrap();
            assert_eq!(commit_codes(&r), vec![0], "{r:?}");

            // A native member of the same group in the same tenant starts where the Kafka consumer left off.
            let cfg = lotse_client::GroupConfig { session_timeout: Duration::from_secs(10), ..Default::default() };
            let mut consumer = root.join_group("readers", &["orders"], cfg).await.unwrap();
            let mut read = Vec::new();
            for _ in 0..200 {
                read.extend(consumer.poll(Duration::from_millis(100)).await.unwrap());
                if !read.is_empty() {
                    break;
                }
            }
            let first = read.first().expect("the native member reads");
            assert_eq!(first.record.offset, at[&7], "{read:?}");
            assert_eq!(first.record.value.as_deref(), Some(&b"r7"[..]));
            consumer.close().await;
            stop(node).await;
        })
    });
}

#[test]
fn offset_fetch_for_a_topic_created_again_answers_minus_1() {
    lotse_sim::check_few_seeds(3, |seed| {
        Sim::new(seed).run(|rt| async move {
            let (node, root) = with_orders(&rt).await;
            kafka_groups_on(&rt, &root).await;
            root.create_stream("again", 1, 1).await.unwrap();
            rt.sleep(TICK * 20).await;
            let mut s = simple(&rt, "s", "readers");
            let old = s.topic_ids(["again"].into_iter()).await.unwrap()["again"];
            let r = s.commit(&[("again", 0, 7, None)]).await.unwrap();
            assert_eq!(commit_codes(&r), vec![0], "{r:?}");
            let c = s.committed(Some(&[("again", &[0])])).await.unwrap();
            assert_eq!(c.partitions[&("again".to_string(), 0)].offset, 7, "{c:?}");

            root.delete("again").await.unwrap();
            root.create_stream("again", 1, 1).await.unwrap();
            let mut new = old;
            for _ in 0..300 {
                new = s.topic_ids(["again"].into_iter()).await.unwrap().get("again").copied().unwrap_or(old);
                if new != old {
                    break;
                }
                rt.sleep(TICK * 10).await;
            }
            assert_ne!(new, old, "the topic created again has a new id");
            // By name, the topic of today: nothing committed. By its new id the same.
            for version in [9, 10] {
                s.versions.fetch = version;
                let c = s.committed(Some(&[("again", &[0])])).await.unwrap();
                let got = &c.partitions[&("again".to_string(), 0)];
                assert_eq!((got.error_code, got.offset), (0, -1), "v{version}: {c:?}");
            }
            // The old id names no topic any more.
            let ids: BTreeMap<String, [u8; 16]> = [("again".to_string(), old)].into();
            let r = s.fetch_offsets(&[("readers", Some(&[("again", &[0])]))], false, &ids).await.unwrap();
            let p = &r.groups[0].topics[0].partitions[0];
            assert_eq!((p.error_code, p.committed_offset), (UNKNOWN_TOPIC_ID, -1), "{r:?}");
            stop(node).await;
        })
    });
}

#[test]
fn commit_metadata_over_4096_bytes_is_refused() {
    lotse_sim::check_few_seeds(3, |seed| {
        Sim::new(seed).run(|rt| async move {
            let (node, root) = with_orders(&rt).await;
            kafka_groups_on(&rt, &root).await;
            root.create_stream("more", 2, 1).await.unwrap();
            rt.sleep(TICK * 20).await;
            let mut s = simple(&rt, "s", "readers");
            s.versions.commit = 9;
            let (over, at) = ("x".repeat(4097), "y".repeat(4096));
            let r = s
                .commit(&[
                    ("more", 0, 1, Some(&over)),
                    ("more", 1, 2, Some(&at)),
                    ("nope", 0, 3, None),
                    ("more", 2, 4, None),
                ])
                .await
                .unwrap();
            assert_eq!(
                commit_codes(&r),
                vec![OFFSET_METADATA_TOO_LARGE, 0, UNKNOWN_TOPIC_OR_PARTITION, UNKNOWN_TOPIC_OR_PARTITION]
            );
            let c = s.committed(Some(&[("more", &[0, 1])])).await.unwrap();
            let (zero, one) = (&c.partitions[&("more".to_string(), 0)], &c.partitions[&("more".to_string(), 1)]);
            assert_eq!(zero.offset, -1, "the refused partition is not written: {c:?}");
            assert_eq!((one.offset, one.metadata.as_deref()), (2, Some(at.as_str())), "{c:?}");
            // Each metadata within the limit, but together too long for one record: the commit is refused whole.
            let many: Vec<(&str, i32, i64, Option<&str>)> =
                (0..300).map(|_| ("more", 1, 9, Some(at.as_str()))).collect();
            let r = s.commit(&many).await.unwrap();
            assert_eq!(commit_codes(&r), vec![INVALID_COMMIT_OFFSET_SIZE; 300]);
            let c = s.committed(Some(&[("more", &[1])])).await.unwrap();
            assert_eq!(c.partitions[&("more".to_string(), 1)].offset, 2, "{c:?}");
            // By an id no topic has.
            s.versions.commit = 10;
            let r = s.commit(&[("nope", 0, 3, None)]).await.unwrap();
            assert_eq!(commit_codes(&r), vec![UNKNOWN_TOPIC_ID], "{r:?}");
            stop(node).await;
        })
    });
}

#[test]
fn offset_fetch_answers_several_groups() {
    lotse_sim::check_few_seeds(3, |seed| {
        Sim::new(seed).run(|rt| async move {
            let (node, root) = with_orders(&rt).await;
            kafka_groups_on(&rt, &root).await;
            for (group, offset) in [("g1", 11), ("g2", 22)] {
                let r = simple(&rt, "s", group).commit(&[("orders", 0, offset, None)]).await.unwrap();
                assert_eq!(commit_codes(&r), vec![0], "{r:?}");
            }
            let mut s = simple(&rt, "s", "g1");
            for version in [8, 10] {
                s.versions.fetch = version;
                let ids = s.topic_ids(["orders"].into_iter()).await.unwrap();
                let names: BTreeMap<[u8; 16], String> = ids.iter().map(|(n, id)| (*id, n.clone())).collect();
                let listed: &[(&str, &[i32])] = &[("orders", &[0])];
                let asked = [("g1", Some(listed)), ("g2", None), ("g3", Some(listed)), ("", Some(listed))];
                let r = s.fetch_offsets(&asked, false, &ids).await.unwrap();
                let got = testing::committed_offsets(&r, version, &names);
                let groups: Vec<&str> = got.iter().map(|(g, _)| g.as_str()).collect();
                assert_eq!(groups, ["g1", "g2", "g3", ""], "v{version}: {r:?}");
                assert_eq!(orders_at(&got[0].1, 0).offset, 11, "v{version}: {got:?}");
                assert_eq!(orders_at(&got[1].1, 0).offset, 22, "every topic of g2: {got:?}");
                assert_eq!((got[2].1.error_code, orders_at(&got[2].1, 0).offset), (0, -1), "{got:?}");
                assert_eq!(got[3].1.error_code, INVALID_GROUP_ID, "{got:?}");
            }
            stop(node).await;
        })
    });
}

#[test]
fn a_commit_or_fetch_without_the_right_to_read_is_refused_and_audited() {
    lotse_sim::check_few_seeds(2, |seed| {
        Sim::new(seed).run(|rt| async move {
            let (node, root) = with_orders(&rt).await;
            kafka_groups_on(&rt, &root).await;
            // Carol consumes under `app-` and views the rest: groups `app-*` are hers, topic `orders` she sees but may
            // not read.
            let binding = RoleBindingData {
                prefix: "app-".into(),
                ..user_binding("carol", role::CONSUMER, lotse_server::DEFAULT_TENANT)
            };
            let viewer = user_binding("carol", role::VIEWER, lotse_server::DEFAULT_TENANT);
            root.alter_role_bindings(vec![binding, viewer], Vec::new()).await.unwrap();
            root.create_stream("app-in", 1, 1).await.unwrap();
            rt.sleep(TICK * 20).await;
            let mut config = testing::Config::new(vec![KAFKA_ADDR.into()], "carol", "carol-pw");
            config.retry_for = Duration::from_secs(5);
            let mut carol = ClassicMember::new(rt.node("c3"), config, "app-1", &["app-in"]);
            (carol.versions.commit, carol.versions.fetch) = (9, 9);
            let r = carol.commit(&[("app-in", 0, 1, None), ("orders", 0, 1, None)]).await.unwrap();
            assert_eq!(commit_codes(&r), vec![0, TOPIC_AUTHORIZATION_FAILED], "{r:?}");
            let c = carol.committed(Some(&[("app-in", &[0]), ("orders", &[0])])).await.unwrap();
            assert_eq!(c.partitions[&("app-in".to_string(), 0)].offset, 1, "{c:?}");
            assert_eq!(orders_at(&c, 0).error_code, TOPIC_AUTHORIZATION_FAILED, "{c:?}");
            // A group that is not hers: refused as a whole. FindCoordinator refuses it too, so the requests go to the one
            // node directly.
            let conn = kafka_as(&rt, "c3", KAFKA_ADDR, "carol", "carol-pw").await;
            let commit = OffsetCommitRequest {
                group_id: "other".into(),
                generation_id_or_member_epoch: -1,
                topics: vec![OffsetCommitRequestTopic {
                    name: "app-in".into(),
                    partitions: vec![OffsetCommitRequestPartition {
                        partition_index: 0,
                        committed_offset: 1,
                        ..Default::default()
                    }],
                    ..Default::default()
                }],
                ..Default::default()
            };
            send(&conn, OffsetCommitRequest::API_KEY, 9, 10, OffsetCommitRequest::FLEXIBLE_FROM, &commit).await;
            let r: OffsetCommitResponse = answer(&conn, 10, 9, true).await;
            assert_eq!(commit_codes(&r), vec![GROUP_AUTHORIZATION_FAILED], "{r:?}");
            let listed: &[(&str, &[i32])] = &[("app-in", &[0])];
            let r = carol.fetch_offsets(&[("other", Some(listed))], false, &BTreeMap::new()).await.unwrap();
            assert_eq!(r.groups[0].error_code, GROUP_AUTHORIZATION_FAILED, "{r:?}");

            let denied = |log: &[lotse_proto::AuditRecord], resource: &str| {
                log.iter().any(|r| r.kind == "denied" && r.principal == "user:carol" && r.resource == resource)
            };
            let mut log = Vec::new();
            for _ in 0..300 {
                log = audit_log(&root).await;
                if denied(&log, "orders") && denied(&log, "other") {
                    break;
                }
                rt.sleep(TICK * 10).await;
            }
            assert!(denied(&log, "orders") && denied(&log, "other"), "{log:?}");
            stop(node).await;
        })
    });
}

const UNSTABLE_OFFSET_COMMIT: i16 = 88;

#[test]
fn require_stable_answers_88_while_a_transaction_holds_a_commit() {
    lotse_sim::check_few_seeds(3, |seed| {
        Sim::new(seed).run(|rt| async move {
            let (node, root) = with_orders(&rt).await;
            kafka_groups_on(&rt, &root).await;
            for i in 0..3 {
                root.produce("orders", 0, native_batch(&[(1000 + i, None, b"x")])).await.unwrap();
            }
            // A native processor reads with its group and sends its position within a transaction.
            let processor = Client::new(
                rt.node("proc"),
                ClientConfig {
                    retry_for: Duration::from_secs(10),
                    credentials: Some(Credentials::Scram { user: "alice".into(), password: "alice-pw".into() }),
                    transactional_id: Some("tx-offsets".into()),
                    txn_timeout: Duration::from_secs(60),
                    ..ClientConfig::new(vec!["n1:9000".into()])
                },
            );
            let cfg = lotse_client::GroupConfig { auto_commit: false, ..Default::default() };
            let mut consumer = processor.join_group("readers", &["orders"], cfg).await.unwrap();
            let mut read = 0;
            for _ in 0..200 {
                read += consumer.poll(Duration::from_millis(100)).await.unwrap().len();
                if read >= 3 {
                    break;
                }
            }
            assert_eq!(read, 3);
            let position = consumer.positions()[&("orders".to_string(), 0)] as i64;

            let mut s = simple(&rt, "s", "readers");
            let ids = s.topic_ids(["orders"].into_iter()).await.unwrap();
            let names: BTreeMap<[u8; 16], String> = ids.iter().map(|(n, id)| (*id, n.clone())).collect();
            let listed: &[(&str, &[i32])] = &[("orders", &[0])];
            let fetch = |version: i16, stable: bool| (version, stable);
            let ask = async |s: &mut ClassicMember<SimRuntime>, (version, stable): (i16, bool)| {
                s.versions.fetch = version;
                let r = s.fetch_offsets(&[("readers", Some(listed))], stable, &ids).await.unwrap();
                let got = testing::committed_offsets(&r, version, &names);
                let p = orders_at(&got[0].1, 0).clone();
                (p.error_code, p.offset)
            };
            assert_eq!(ask(&mut s, fetch(7, true)).await, (0, -1), "nothing pending, nothing committed");

            let mut txn = processor.begin_transaction().await.unwrap();
            txn.send_offsets(&consumer).await.unwrap();
            for version in [7, 8, 10] {
                assert_eq!(ask(&mut s, fetch(version, true)).await.0, UNSTABLE_OFFSET_COMMIT, "v{version}");
            }
            // Without the flag the committed offset as it stands: none yet.
            assert_eq!(ask(&mut s, fetch(8, false)).await, (0, -1));

            txn.commit().await.unwrap();
            let mut stable = (UNSTABLE_OFFSET_COMMIT, -1);
            for _ in 0..200 {
                stable = ask(&mut s, fetch(8, true)).await;
                if stable.0 != UNSTABLE_OFFSET_COMMIT {
                    break;
                }
                rt.sleep(TICK * 5).await;
            }
            assert_eq!(stable, (0, position), "the transaction's offset once it committed");
            consumer.close().await;
            stop(node).await;
        })
    });
}

#[test]
fn a_committed_leader_epoch_is_read_back() {
    lotse_sim::check_few_seeds(3, |seed| {
        Sim::new(seed).run(|rt| async move {
            let (node, root) = with_orders(&rt).await;
            kafka_groups_on(&rt, &root).await;
            let conn = kafka_as(&rt, "c1", KAFKA_ADDR, "alice", "alice-pw").await;
            let commit = OffsetCommitRequest {
                group_id: "readers".into(),
                generation_id_or_member_epoch: -1,
                topics: vec![OffsetCommitRequestTopic {
                    name: "orders".into(),
                    partitions: vec![OffsetCommitRequestPartition {
                        partition_index: 0,
                        committed_offset: 4,
                        committed_leader_epoch: 5,
                        committed_metadata: Some("m".into()),
                        ..Default::default()
                    }],
                    ..Default::default()
                }],
                ..Default::default()
            };
            send(&conn, OffsetCommitRequest::API_KEY, 9, 10, OffsetCommitRequest::FLEXIBLE_FROM, &commit).await;
            let r: OffsetCommitResponse = answer(&conn, 10, 9, true).await;
            assert_eq!(commit_codes(&r), vec![0], "{r:?}");
            // The epoch from version 5 on, in every shape of the answer; before it −1.
            let mut s = simple(&rt, "s", "readers");
            for (version, epoch) in [(10, 5), (8, 5), (5, 5), (4, -1), (1, -1)] {
                s.versions.fetch = version;
                let c = s.committed(Some(&[("orders", &[0])])).await.unwrap();
                let got = orders_at(&c, 0);
                assert_eq!(
                    (got.offset, got.leader_epoch, got.metadata.as_deref()),
                    (4, epoch, Some("m")),
                    "v{version}"
                );
            }
            stop(node).await;
        })
    });
}

// Kafka's consumer protocol (KIP-848, ADR 0154): `ConsumerGroupHeartbeat` served by the native coordinator, the
// group of kind Kafka, member ids chosen by the members, topics named by name or id and kept as resource ids.

use lotse_kafka::messages::{ConsumerGroupHeartbeatRequest, ConsumerGroupHeartbeatResponse, OffsetFetchResponse};
use lotse_kafka::testing::ConsumerMember;

const FENCED_MEMBER_EPOCH: i16 = 110;
const UNSUPPORTED_ASSIGNOR: i16 = 112;
const STALE_MEMBER_EPOCH: i16 = 113;

/// One node with stream `orders` of six partitions, at cluster version 0.5, and a native admin.
async fn kip848_node(rt: &SimRuntime) -> (Node<SimRuntime>, Client<SimRuntime>) {
    let node = node(rt, lotse_server::DEFAULT_TENANT).await;
    let root = native(rt, "admin", "alice", "alice-pw", lotse_server::DEFAULT_TENANT);
    kafka_groups_on(rt, &root).await;
    root.create_stream("orders", 6, 1).await.unwrap();
    rt.sleep(TICK * 20).await;
    (node, root)
}

/// A KIP-848 member of `group` subscribing to `topics` by name, on host `host`.
fn kip848(rt: &SimRuntime, host: &str, group: &str, topics: &[&str]) -> ConsumerMember<SimRuntime> {
    let mut config = testing::Config::new(vec![KAFKA_ADDR.to_string()], "alice", "alice-pw");
    config.retry_for = Duration::from_secs(5);
    ConsumerMember::new(rt.node(host), config, group, topics)
}

/// Whether a heartbeat's code is one Kafka's consumer retries.
fn retriable(code: i16) -> bool {
    matches!(code, COORDINATOR_LOAD_IN_PROGRESS | COORDINATOR_NOT_AVAILABLE | NOT_COORDINATOR)
}

/// One heartbeat of each member in turn; each answer must be a success or a code Kafka's consumer retries.
async fn heartbeat_round(members: &mut [&mut ConsumerMember<SimRuntime>]) {
    for m in members.iter_mut() {
        let r = m.heartbeat().await.expect("the heartbeat is answered");
        assert!(r.error_code == 0 || retriable(r.error_code), "{r:?}");
    }
}

/// No partition is in two members' assignments, as the members hold them.
fn owned_once(members: &[&mut ConsumerMember<SimRuntime>]) {
    let mut seen: BTreeMap<([u8; 16], i32), String> = BTreeMap::new();
    for m in members {
        for (topic, ps) in m.assignment_by_id() {
            for p in ps {
                if let Some(other) = seen.insert((*topic, *p), m.member_id.clone()) {
                    panic!("partition {p} owned by {other} and {}: {members:?}", m.member_id);
                }
            }
        }
    }
}

/// Heartbeat rounds until every member holds `each` partitions of `orders` (six in all), checking after every
/// round that no partition is owned twice.
async fn rounds_until_split(rt: &SimRuntime, members: &mut [&mut ConsumerMember<SimRuntime>], each: usize) {
    for _ in 0..300 {
        heartbeat_round(members).await;
        owned_once(members);
        if members.iter().all(|m| m.assignment_by_id().values().map(Vec::len).sum::<usize>() == each) {
            return;
        }
        rt.sleep(TICK * 2).await;
    }
    panic!("the members split the partitions {each} each: {members:?}");
}

/// A raw `ConsumerGroupHeartbeat` at `version`: the answer.
async fn heartbeat_raw(
    conn: &SimConn,
    id: i32,
    version: i16,
    req: &ConsumerGroupHeartbeatRequest,
) -> ConsumerGroupHeartbeatResponse {
    send(conn, ConsumerGroupHeartbeatRequest::API_KEY, version, id, 0, req).await;
    answer(conn, id, version, true).await
}

/// A full joining heartbeat of `group` as `member_id`, subscribing to `orders`.
fn joining(group: &str, member_id: &str) -> ConsumerGroupHeartbeatRequest {
    ConsumerGroupHeartbeatRequest {
        group_id: group.into(),
        member_id: member_id.into(),
        member_epoch: 0,
        rebalance_timeout_ms: 10_000,
        subscribed_topic_names: Some(vec!["orders".into()]),
        topic_partitions: Some(Vec::new()),
        ..Default::default()
    }
}

#[test]
fn consumer_group_heartbeat_is_in_the_api_versions_table() {
    let table = lotse_kafka::frame::api_versions_table();
    let entry = table.iter().find(|a| a.api_key == ConsumerGroupHeartbeatRequest::API_KEY);
    assert_eq!(entry.map(|a| (a.min_version, a.max_version)), Some((0, 1)));
}

#[test]
fn three_kip_848_members_split_a_topic_with_no_partition_owned_twice() {
    lotse_sim::check_few_seeds(3, |seed| {
        Sim::new(seed).run(|rt| async move {
            let (node, _root) = kip848_node(&rt).await;
            let (mut a, mut b, mut c) = (
                kip848(&rt, "c1", "readers", &["orders"]),
                kip848(&rt, "c2", "readers", &["orders"]),
                kip848(&rt, "c3", "readers", &["orders"]),
            );
            rounds_until_split(&rt, &mut [&mut a], 6).await;
            rounds_until_split(&rt, &mut [&mut a, &mut b], 3).await;
            rounds_until_split(&rt, &mut [&mut a, &mut b, &mut c], 2).await;
            // One leaves: the other two take its partitions.
            let left = c.leave(-1).await.unwrap();
            assert_eq!((left.error_code, left.member_epoch), (0, -1), "{left:?}");
            rounds_until_split(&rt, &mut [&mut a, &mut b], 3).await;
            stop(node).await;
        })
    });
}

#[test]
fn a_kip_848_member_keeps_the_member_id_it_chose() {
    lotse_sim::check_few_seeds(3, |seed| {
        Sim::new(seed).run(|rt| async move {
            let (node, _root) = kip848_node(&rt).await;
            let mut a = kip848(&rt, "c1", "readers", &["orders"]);
            a.member_id = "chosen-by-a".into();
            let first = a.heartbeat().await.unwrap();
            assert_eq!((first.error_code, first.member_id.as_deref()), (0, Some("chosen-by-a")), "{first:?}");
            let mut b = kip848(&rt, "c2", "readers", &["orders"]);
            rounds_until_split(&rt, &mut [&mut a, &mut b], 3).await;
            assert_eq!(a.member_id, "chosen-by-a");
            // The member joins again under its id, as a fenced Kafka consumer does: it is the same member, whose
            // epoch never goes back, and the group still has two members.
            let epoch = a.member_epoch;
            assert!(epoch >= 3, "{a:?}");
            a.member_epoch = 0;
            let again = a.heartbeat().await.unwrap();
            assert_eq!((again.error_code, again.member_id.as_deref()), (0, Some("chosen-by-a")), "{again:?}");
            assert!(again.member_epoch >= epoch, "the epoch went back from {epoch}: {again:?}");
            rounds_until_split(&rt, &mut [&mut a, &mut b], 3).await;
            // Version 0 may leave the id to the coordinator; version 1 may not.
            let conn = kafka_as(&rt, "c3", KAFKA_ADDR, "alice", "alice-pw").await;
            let r = heartbeat_raw(&conn, 10, 0, &joining("others", "")).await;
            assert_eq!(r.error_code, 0, "{r:?}");
            assert!(r.member_id.as_deref().is_some_and(|m| !m.is_empty()), "{r:?}");
            let r = heartbeat_raw(&conn, 11, 1, &joining("others", "")).await;
            assert_eq!(r.error_code, INVALID_REQUEST, "{r:?}");
            // An epoch the member never had is fenced.
            let mut ahead = joining("readers", &b.member_id);
            (ahead.member_epoch, ahead.rebalance_timeout_ms, ahead.subscribed_topic_names) =
                (b.member_epoch + 5, -1, None);
            let r = heartbeat_raw(&conn, 12, 1, &ahead).await;
            assert_eq!(r.error_code, FENCED_MEMBER_EPOCH, "{r:?}");
            // Behind: two epochs back is fenced; the one before, owning nothing it may not hold, is taken, as Kafka
            // takes a member whose answer was lost.
            let mut behind = joining("readers", &a.member_id);
            (behind.rebalance_timeout_ms, behind.subscribed_topic_names) = (-1, None);
            behind.member_epoch = a.member_epoch - 2;
            let r = heartbeat_raw(&conn, 13, 1, &behind).await;
            assert_eq!(r.error_code, FENCED_MEMBER_EPOCH, "{r:?}");
            behind.member_epoch = a.member_epoch - 1;
            let r = heartbeat_raw(&conn, 14, 1, &behind).await;
            assert_eq!((r.error_code, r.member_epoch), (0, a.member_epoch), "{r:?}");
            // A member the group does not know cannot leave it, as Kafka answers.
            let leave = ConsumerGroupHeartbeatRequest {
                group_id: "readers".into(),
                member_id: "nobody".into(),
                member_epoch: -1,
                ..Default::default()
            };
            let r = heartbeat_raw(&conn, 15, 1, &leave).await;
            assert_eq!(r.error_code, UNKNOWN_MEMBER_ID, "{r:?}");
            stop(node).await;
        })
    });
}

#[test]
fn a_regex_subscription_picks_up_a_topic_created_later() {
    lotse_sim::check_few_seeds(3, |seed| {
        Sim::new(seed).run(|rt| async move {
            let (node, root) = kip848_node(&rt).await;
            let mut a = kip848(&rt, "c1", "readers", &[]);
            (a.topics, a.regex) = (None, Some("ord.*".into()));
            rounds_until_split(&rt, &mut [&mut a], 6).await;
            root.create_stream("ordinals", 2, 1).await.unwrap();
            root.create_stream("invoices", 2, 1).await.unwrap();
            let mut got = BTreeMap::new();
            for _ in 0..300 {
                heartbeat_round(&mut [&mut a]).await;
                got = a.assignment().await.unwrap();
                if got.get("ordinals").is_some_and(|p| p.len() == 2) {
                    break;
                }
                rt.sleep(TICK * 2).await;
            }
            assert_eq!(got.get("ordinals"), Some(&vec![0, 1]), "{got:?}");
            assert_eq!(got.get("orders").map(Vec::len), Some(6), "{got:?}");
            assert!(!got.contains_key("invoices"), "{got:?}");
            stop(node).await;
        })
    });
}

#[test]
fn an_empty_regex_beside_topic_names_is_no_regex() {
    // librdkafka's consumer sends its topic names with the regex "" in every heartbeat; Kafka reads an empty regex
    // as none, so the member subscribes by its names.
    lotse_sim::check_few_seeds(3, |seed| {
        Sim::new(seed).run(|rt| async move {
            let (node, _root) = kip848_node(&rt).await;
            let mut a = kip848(&rt, "c1", "readers", &["orders"]);
            let mut b = kip848(&rt, "c2", "readers", &["orders"]);
            a.regex = Some(String::new());
            b.regex = Some(String::new());
            rounds_until_split(&rt, &mut [&mut a], 6).await;
            rounds_until_split(&rt, &mut [&mut a, &mut b], 3).await;
            stop(node).await;
        })
    });
}

/// Heartbeat rounds of `m` alone until it holds exactly `want` (topic name to partitions), then five rounds more in
/// which it must keep holding it: a subscription changed once sticks while later heartbeats name none.
async fn rounds_until_holding(rt: &SimRuntime, m: &mut ConsumerMember<SimRuntime>, want: &[(&str, Vec<i32>)]) {
    let want: BTreeMap<String, Vec<i32>> = want.iter().map(|(t, p)| (t.to_string(), p.clone())).collect();
    let mut got = BTreeMap::new();
    for _ in 0..300 {
        heartbeat_round(&mut [&mut *m]).await;
        got = m.assignment().await.unwrap();
        if got == want {
            break;
        }
        rt.sleep(TICK * 2).await;
    }
    assert_eq!(got, want, "{m:?}");
    for _ in 0..5 {
        rt.sleep(TICK * 2).await;
        heartbeat_round(&mut [&mut *m]).await;
        assert_eq!(m.assignment().await.unwrap(), want, "the old subscription came back: {m:?}");
    }
}

#[test]
fn a_kip_848_member_switches_from_one_regex_to_another() {
    lotse_sim::check_few_seeds(3, |seed| {
        Sim::new(seed).run(|rt| async move {
            let (node, root) = kip848_node(&rt).await;
            root.create_stream("invoices", 2, 1).await.unwrap();
            let mut a = kip848(&rt, "c1", "readers", &[]);
            (a.topics, a.regex) = (None, Some("ord.*".into()));
            rounds_until_holding(&rt, &mut a, &[("orders", (0..6).collect())]).await;
            a.subscribe(None, Some("inv.*".into()));
            rounds_until_holding(&rt, &mut a, &[("invoices", vec![0, 1])]).await;
            stop(node).await;
        })
    });
}

#[test]
fn a_kip_848_member_switches_from_names_to_a_regex() {
    lotse_sim::check_few_seeds(3, |seed| {
        Sim::new(seed).run(|rt| async move {
            let (node, root) = kip848_node(&rt).await;
            root.create_stream("invoices", 2, 1).await.unwrap();
            let mut a = kip848(&rt, "c1", "readers", &["orders"]);
            rounds_until_holding(&rt, &mut a, &[("orders", (0..6).collect())]).await;
            a.subscribe(Some(Vec::new()), Some("inv.*".into()));
            rounds_until_holding(&rt, &mut a, &[("invoices", vec![0, 1])]).await;
            stop(node).await;
        })
    });
}

#[test]
fn a_kip_848_member_switches_from_a_regex_to_names_with_an_empty_regex() {
    // librdkafka's shape: the names with the regex "", which clears the regex as in Kafka.
    lotse_sim::check_few_seeds(3, |seed| {
        Sim::new(seed).run(|rt| async move {
            let (node, root) = kip848_node(&rt).await;
            root.create_stream("invoices", 2, 1).await.unwrap();
            let mut a = kip848(&rt, "c1", "readers", &[]);
            (a.topics, a.regex) = (None, Some("ord.*".into()));
            rounds_until_holding(&rt, &mut a, &[("orders", (0..6).collect())]).await;
            a.subscribe(Some(vec!["invoices".into()]), Some(String::new()));
            rounds_until_holding(&rt, &mut a, &[("invoices", vec![0, 1])]).await;
            stop(node).await;
        })
    });
}

#[test]
fn an_unknown_server_assignor_is_refused() {
    lotse_sim::check_few_seeds(2, |seed| {
        Sim::new(seed).run(|rt| async move {
            let (node, _root) = kip848_node(&rt).await;
            let conn = kafka_as(&rt, "c1", KAFKA_ADDR, "alice", "alice-pw").await;
            let mut req = joining("readers", "m1");
            req.server_assignor = Some("sticky".into());
            let r = heartbeat_raw(&conn, 10, 1, &req).await;
            assert_eq!((r.error_code, r.member_id.as_deref()), (UNSUPPORTED_ASSIGNOR, None), "{r:?}");
            // Kafka's two: range splits the six partitions over the members by member id.
            let mut a = kip848(&rt, "c2", "ranged", &["orders"]);
            let mut b = kip848(&rt, "c3", "ranged", &["orders"]);
            (a.member_id, b.member_id) = ("a".into(), "b".into());
            a.server_assignor = Some("range".into());
            b.server_assignor = Some("range".into());
            // `b` holds everything first; uniform, which is sticky, would leave it 0 to 2.
            rounds_until_split(&rt, &mut [&mut b], 6).await;
            rounds_until_split(&rt, &mut [&mut a, &mut b], 3).await;
            let mine: Vec<i32> = a.assignment_by_id().values().flatten().copied().collect();
            assert_eq!(mine, vec![0, 1, 2], "the first range goes to the first member id");
            stop(node).await;
        })
    });
}

#[test]
fn a_kip_848_join_into_a_classic_group_with_members_is_refused() {
    lotse_sim::check_few_seeds(2, |seed| {
        Sim::new(seed).run(|rt| async move {
            let (node, _root) = kip848_node(&rt).await;
            let mut classic = classic_member(&rt, "c1", "mixed", 1);
            assert_eq!(classic.join().await.unwrap().error_code, 0);
            assert_eq!(classic.sync().await.unwrap().error_code, 0);
            let mut m = kip848(&rt, "c2", "mixed", &["orders"]);
            let r = m.heartbeat().await.unwrap();
            assert_eq!(r.error_code, INCONSISTENT_GROUP_PROTOCOL, "{r:?}");
            assert_eq!(classic.heartbeat().await.unwrap().error_code, 0, "the classic member keeps its place");
            // And the other way: a classic join into a KIP-848 group with members.
            let mut k = kip848(&rt, "c3", "modern", &["orders"]);
            rounds_until_split(&rt, &mut [&mut k], 6).await;
            let mut late = classic_member(&rt, "c4", "modern", 1);
            assert_eq!(late.join().await.unwrap().error_code, INCONSISTENT_GROUP_PROTOCOL);
            heartbeat_round(&mut [&mut k]).await;
            assert_eq!(k.assignment_by_id().values().map(Vec::len).sum::<usize>(), 6, "the member keeps its place");
            stop(node).await;
        })
    });
}

#[test]
fn a_native_heartbeat_for_a_kip_848_group_with_members_is_refused() {
    lotse_sim::check_few_seeds(2, |seed| {
        Sim::new(seed).run(|rt| async move {
            let (node, _root) = kip848_node(&rt).await;
            let mut k = kip848(&rt, "c1", "modern", &["orders"]);
            rounds_until_split(&rt, &mut [&mut k], 6).await;
            let native = native_conn(&rt, "nat", "n1:9000").await;
            let refused = native_join(&native, 1, "modern").await;
            assert_eq!(refused.error, lotse_proto::ErrorCode::INCONSISTENT_GROUP_PROTOCOL, "{refused:?}");
            heartbeat_round(&mut [&mut k]).await;
            assert_eq!(k.assignment_by_id().values().map(Vec::len).sum::<usize>(), 6, "the member keeps its place");
            // And a KIP-848 join into a native group with members.
            let joined = native_join(&native, 2, "native").await;
            assert_eq!(joined.error, lotse_proto::ErrorCode::NONE, "{joined:?}");
            let mut late = kip848(&rt, "c2", "native", &["orders"]);
            assert_eq!(late.heartbeat().await.unwrap().error_code, INCONSISTENT_GROUP_PROTOCOL);
            stop(node).await;
        })
    });
}

#[test]
fn kip_848_while_0_4_is_in_force_is_refused_and_nothing_is_written() {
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
            let before = node.handle().status(COORDINATOR_GROUP).unwrap();
            let conn = kafka_as(&rt, "c1", KAFKA_ADDR, "alice", "alice-pw").await;
            for (i, version) in [0, 1].into_iter().enumerate() {
                let r = heartbeat_raw(&conn, 10 + i as i32, version, &joining("readers", "m1")).await;
                assert_eq!(r.error_code, UNSUPPORTED_VERSION, "version {version}: {r:?}");
            }
            rt.sleep(TICK * 50).await;
            let after = node.handle().status(COORDINATOR_GROUP).unwrap();
            assert_eq!((after.commit, after.applied), (before.commit, before.applied), "nothing was written");
            stop(node).await;
        })
    });
}

#[test]
fn a_kip_848_member_commits_with_its_epoch_and_a_stale_or_partial_commit_is_refused() {
    lotse_sim::check_few_seeds(3, |seed| {
        Sim::new(seed).run(|rt| async move {
            let (node, _root) = kip848_node(&rt).await;
            let mut a = kip848(&rt, "c1", "readers", &["orders"]);
            rounds_until_split(&rt, &mut [&mut a], 6).await;
            let r = a.commit(10, &[("orders", 0, 5, None)]).await.unwrap();
            assert_eq!(commit_codes(&r), vec![0], "{r:?}");
            // Kafka's consumer protocol commits from version 9 on.
            let r = a.commit(8, &[("orders", 0, 6, None)]).await.unwrap();
            assert_eq!(commit_codes(&r), vec![UNSUPPORTED_VERSION], "{r:?}");
            let epoch = a.member_epoch;
            let r = a.commit_with_epoch(10, epoch - 1, &[("orders", 0, 7, None)]).await.unwrap();
            assert_eq!(commit_codes(&r), vec![STALE_MEMBER_EPOCH], "{r:?}");
            let r = a.commit_with_epoch(10, epoch + 1, &[("orders", 0, 7, None)]).await.unwrap();
            assert_eq!(commit_codes(&r), vec![STALE_MEMBER_EPOCH], "{r:?}");
            // A commit of partitions the member holds only in part is refused as a whole, nothing written.
            let mut b = kip848(&rt, "c2", "readers", &["orders"]);
            rounds_until_split(&rt, &mut [&mut a, &mut b], 3).await;
            let mine = *a.assignment_by_id().values().flatten().next().unwrap();
            let theirs = *b.assignment_by_id().values().flatten().next().unwrap();
            let r = a.commit(10, &[("orders", mine, 8, None), ("orders", theirs, 8, None)]).await.unwrap();
            assert_eq!(commit_codes(&r), vec![STALE_MEMBER_EPOCH, STALE_MEMBER_EPOCH], "{r:?}");
            let c = a.committed(Some(&[("orders", &[0, mine, theirs])])).await.unwrap();
            assert_eq!(orders_at(&c, 0).offset, 5, "{c:?}");
            if mine != 0 {
                assert_eq!(orders_at(&c, mine).offset, -1, "{c:?}");
            }
            if theirs != 0 {
                assert_eq!(orders_at(&c, theirs).offset, -1, "{c:?}");
            }
            stop(node).await;
        })
    });
}

#[test]
fn an_offset_fetch_as_a_kip_848_member_checks_its_id_and_epoch() {
    lotse_sim::check_few_seeds(2, |seed| {
        Sim::new(seed).run(|rt| async move {
            let (node, _root) = kip848_node(&rt).await;
            let mut a = kip848(&rt, "c1", "readers", &["orders"]);
            rounds_until_split(&rt, &mut [&mut a], 6).await;
            assert_eq!(commit_codes(&a.commit(10, &[("orders", 0, 5, None)]).await.unwrap()), vec![0]);
            let (id, epoch) = (a.member_id.clone(), a.member_epoch);
            let group_code = |r: &OffsetFetchResponse| r.groups.first().map(|g| g.error_code);
            let offset = |r: &OffsetFetchResponse| r.groups[0].topics[0].partitions[0].committed_offset;
            let r = a.fetch_offsets_as(Some(&id), epoch, &[("orders", &[0])]).await.unwrap();
            assert_eq!((group_code(&r), offset(&r)), (Some(0), 5), "{r:?}");
            let r = a.fetch_offsets_as(None, -1, &[("orders", &[0])]).await.unwrap();
            assert_eq!((group_code(&r), offset(&r)), (Some(0), 5), "an admin's fetch: {r:?}");
            let r = a.fetch_offsets_as(Some(&id), epoch - 1, &[("orders", &[0])]).await.unwrap();
            assert_eq!(group_code(&r), Some(STALE_MEMBER_EPOCH), "{r:?}");
            let r = a.fetch_offsets_as(Some("someone-else"), epoch, &[("orders", &[0])]).await.unwrap();
            assert_eq!(group_code(&r), Some(UNKNOWN_MEMBER_ID), "{r:?}");
            stop(node).await;
        })
    });
}

#[test]
fn a_static_kip_848_member_leaving_with_minus_2_keeps_its_place() {
    lotse_sim::check_few_seeds(3, |seed| {
        Sim::new(seed).run(|rt| async move {
            let (node, _root) = kip848_node(&rt).await;
            let mut a = kip848(&rt, "c1", "readers", &["orders"]);
            a.instance_id = Some("reader-1".into());
            let mut b = kip848(&rt, "c2", "readers", &["orders"]);
            rounds_until_split(&rt, &mut [&mut a, &mut b], 3).await;
            let held: Vec<i32> = a.assignment_by_id().values().flatten().copied().collect();
            let left = a.leave(-2).await.unwrap();
            assert_eq!((left.error_code, left.member_epoch), (0, -2), "{left:?}");
            // Its partitions wait for it: the other member gets none of them.
            for _ in 0..20 {
                heartbeat_round(&mut [&mut b]).await;
                assert_eq!(b.assignment_by_id().values().map(Vec::len).sum::<usize>(), 3, "{b:?}");
                rt.sleep(TICK * 2).await;
            }
            // The next instance with its id takes the place over under a member id of its own, with its partitions.
            let mut again = kip848(&rt, "c3", "readers", &["orders"]);
            again.instance_id = Some("reader-1".into());
            let r = again.heartbeat().await.unwrap();
            assert_eq!(r.error_code, 0, "{r:?}");
            let got: Vec<i32> = again.assignment_by_id().values().flatten().copied().collect();
            assert_eq!(got, held, "{again:?}");
            // −1 leaves for good, a static member too: the other member takes everything.
            let left = again.leave(-1).await.unwrap();
            assert_eq!((left.error_code, left.member_epoch), (0, -1), "{left:?}");
            rounds_until_split(&rt, &mut [&mut b], 6).await;
            stop(node).await;
        })
    });
}

#[test]
fn a_name_subscription_picks_up_a_topic_created_later() {
    lotse_sim::check_few_seeds(3, |seed| {
        Sim::new(seed).run(|rt| async move {
            let (node, root) = kip848_node(&rt).await;
            // Subscribed by name to a topic that does not exist yet, as consumers started before their producers are.
            let mut a = kip848(&rt, "c1", "readers", &["orders", "later"]);
            rounds_until_split(&rt, &mut [&mut a], 6).await;
            let joined = a.member_epoch;
            root.create_stream("later", 2, 1).await.unwrap();
            let mut got = BTreeMap::new();
            for _ in 0..300 {
                heartbeat_round(&mut [&mut a]).await;
                // It never joins again, so it never names its subscription again.
                assert!(a.member_epoch >= joined, "{a:?}");
                got = a.assignment().await.unwrap();
                if got.get("later").is_some_and(|p| p.len() == 2) {
                    break;
                }
                rt.sleep(TICK * 2).await;
            }
            assert_eq!(got.get("later"), Some(&vec![0, 1]), "{got:?}");
            assert_eq!(got.get("orders").map(Vec::len), Some(6), "{got:?}");
            stop(node).await;
        })
    });
}

#[test]
fn a_heartbeat_naming_too_many_topics_is_refused_and_the_coordinator_goes_on() {
    lotse_sim::check_few_seeds(2, |seed| {
        Sim::new(seed).run(|rt| async move {
            let (node, _root) = kip848_node(&rt).await;
            let conn = kafka_as(&rt, "c1", KAFKA_ADDR, "alice", "alice-pw").await;
            // 5,000 names of 249 bytes, each one Kafka can spell: about 1.2 MiB, more than one record may hold.
            let mut req = joining("readers", "greedy");
            req.subscribed_topic_names = Some((0..5_000).map(|i| format!("{i:0>249}")).collect());
            let r = heartbeat_raw(&conn, 10, 1, &req).await;
            assert_eq!((r.error_code, r.member_id.as_deref()), (INVALID_REQUEST, None), "{r:?}");
            // The coordinator still serves the group.
            let mut a = kip848(&rt, "c2", "readers", &["orders"]);
            rounds_until_split(&rt, &mut [&mut a], 6).await;
            stop(node).await;
        })
    });
}

const UNKNOWN_SERVER_ERROR: i16 = -1;

/// A `JoinGroup` v3 of `group` with no member id whose `range` metadata is `metadata_len` bytes.
fn big_join(group: &str, metadata_len: usize) -> JoinGroupRequest {
    let mut req = join_request(group, "", 3);
    req.protocols[0].metadata = Bytes::from(vec![7u8; metadata_len]);
    req
}

/// A `SyncGroup` v3 of `group` as `member` of `generation`, assigning each of `to` `len` bytes.
async fn sync_raw(conn: &SimConn, id: i32, group: &str, member: &str, generation: i32, to: &[(&str, usize)]) -> i16 {
    use lotse_kafka::messages::sync_group_request::SyncGroupRequestAssignment;
    let req = SyncGroupRequest {
        group_id: group.into(),
        generation_id: generation,
        member_id: member.into(),
        assignments: to
            .iter()
            .map(|(m, len)| SyncGroupRequestAssignment {
                member_id: m.to_string(),
                assignment: Bytes::from(vec![1u8; *len]),
                ..Default::default()
            })
            .collect(),
        ..Default::default()
    };
    send(conn, SyncGroupRequest::API_KEY, 3, id, SyncGroupRequest::FLEXIBLE_FROM, &req).await;
    let r: SyncGroupResponse = answer(conn, id, 3, false).await;
    r.error_code
}

#[test]
fn a_classic_group_too_large_to_record_refuses_with_minus_1_and_goes_on() {
    lotse_sim::check_few_seeds(2, |seed| {
        Sim::new(seed).run(|rt| async move {
            let (node, root) = with_orders(&rt).await;
            kafka_groups_on(&rt, &root).await;
            // Two members of 400 KiB of metadata each fit one record; a third would not.
            let join = |host: &'static str, id: i32| {
                let rt = rt.clone();
                rt.clone().spawn(async move {
                    let conn = kafka_as(&rt, host, KAFKA_ADDR, "alice", "alice-pw").await;
                    let r = join_raw(&conn, id, 3, &big_join("big", 400 * 1024)).await;
                    (conn, r)
                })
            };
            let (a, b) = (join("c1", 10), join("c2", 11));
            rt.sleep(Duration::from_millis(500)).await;
            let third = kafka_as(&rt, "c3", KAFKA_ADDR, "alice", "alice-pw").await;
            let r = join_raw(&third, 12, 3, &big_join("big", 400 * 1024)).await;
            assert_eq!(r.error_code, UNKNOWN_SERVER_ERROR, "the join that would not fit: {r:?}");
            let ((a, ja), (b, jb)) = (a.await, b.await);
            assert_eq!((ja.error_code, jb.error_code), (0, 0), "the others' generation: {ja:?} {jb:?}");
            assert_eq!(ja.generation_id, jb.generation_id);
            let generation = ja.generation_id;
            let (leader, follower, leader_conn) = if ja.leader == ja.member_id {
                (ja.member_id.clone(), jb.member_id.clone(), a)
            } else {
                (jb.member_id.clone(), ja.member_id.clone(), b)
            };
            // Assignments that would make the record too large: the leader's sync is refused, the generation stays.
            let big = [(leader.as_str(), 150 * 1024), (follower.as_str(), 150 * 1024)];
            assert_eq!(sync_raw(&leader_conn, 20, "big", &leader, generation, &big).await, UNKNOWN_SERVER_ERROR);
            let small = [(leader.as_str(), 16), (follower.as_str(), 16)];
            assert_eq!(sync_raw(&leader_conn, 21, "big", &leader, generation, &small).await, 0, "the same generation");
            // And a group of an ordinary size is served as ever.
            let mut plain = classic_member(&rt, "c4", "plain", 1);
            assert_eq!(plain.join().await.unwrap().error_code, 0);
            assert_eq!(plain.sync().await.unwrap().error_code, 0);
            stop(node).await;
        })
    });
}

// Kafka's group admin (ADR 0154): `ListGroups`, `DescribeGroups`, `ConsumerGroupDescribe`, `DeleteGroups` and
// `OffsetDelete`, over classic, KIP-848 and native groups alike.

use lotse_kafka::messages::offset_delete_request::{OffsetDeleteRequestPartition, OffsetDeleteRequestTopic};
use lotse_kafka::messages::{
    ConsumerGroupDescribeRequest, ConsumerGroupDescribeResponse, DeleteGroupsRequest, DeleteGroupsResponse,
    DescribeGroupsRequest, DescribeGroupsResponse, ListGroupsRequest, ListGroupsResponse, OffsetDeleteRequest,
    OffsetDeleteResponse,
};

const NON_EMPTY_GROUP: i16 = 68;
const GROUP_ID_NOT_FOUND_CODE: i16 = 69;
const GROUP_SUBSCRIBED_TO_TOPIC: i16 = 86;

/// `ListGroups` at `version` with these filters: each group as `(id, protocol type, state, type)`, sorted.
async fn list_groups(
    conn: &SimConn,
    id: i32,
    version: i16,
    states: &[&str],
    types: &[&str],
) -> (i16, Vec<(String, String, String, String)>) {
    let req = ListGroupsRequest {
        states_filter: states.iter().map(|s| s.to_string()).collect(),
        types_filter: types.iter().map(|s| s.to_string()).collect(),
        ..Default::default()
    };
    send(conn, ListGroupsRequest::API_KEY, version, id, ListGroupsRequest::FLEXIBLE_FROM, &req).await;
    let r: ListGroupsResponse = answer(conn, id, version, version >= ListGroupsResponse::FLEXIBLE_FROM).await;
    let mut groups: Vec<_> =
        r.groups.into_iter().map(|g| (g.group_id, g.protocol_type, g.group_state, g.group_type)).collect();
    groups.sort();
    (r.error_code, groups)
}

async fn describe_groups(conn: &SimConn, id: i32, version: i16, groups: &[&str]) -> DescribeGroupsResponse {
    let req = DescribeGroupsRequest { groups: groups.iter().map(|g| g.to_string()).collect(), ..Default::default() };
    send(conn, DescribeGroupsRequest::API_KEY, version, id, DescribeGroupsRequest::FLEXIBLE_FROM, &req).await;
    answer(conn, id, version, version >= DescribeGroupsResponse::FLEXIBLE_FROM).await
}

async fn consumer_group_describe(conn: &SimConn, id: i32, groups: &[&str]) -> ConsumerGroupDescribeResponse {
    let req = ConsumerGroupDescribeRequest {
        group_ids: groups.iter().map(|g| g.to_string()).collect(),
        ..Default::default()
    };
    send(conn, ConsumerGroupDescribeRequest::API_KEY, 1, id, 0, &req).await;
    answer(conn, id, 1, true).await
}

/// `DeleteGroups` v3: each group's code, in order.
async fn delete_groups_kafka(conn: &SimConn, id: i32, groups: &[&str]) -> Vec<(String, i16)> {
    let req =
        DeleteGroupsRequest { groups_names: groups.iter().map(|g| g.to_string()).collect(), ..Default::default() };
    send(conn, DeleteGroupsRequest::API_KEY, 3, id, DeleteGroupsRequest::FLEXIBLE_FROM, &req).await;
    let r: DeleteGroupsResponse = answer(conn, id, 3, true).await;
    r.results.into_iter().map(|g| (g.group_id, g.error_code)).collect()
}

/// `OffsetDelete` v0 of `(topic, partitions)`: the answer's code and each partition's `(topic, partition, code)`.
async fn offset_delete(
    conn: &SimConn,
    id: i32,
    group: &str,
    topics: &[(&str, &[i32])],
) -> (i16, Vec<(String, i32, i16)>) {
    let req = OffsetDeleteRequest {
        group_id: group.into(),
        topics: topics
            .iter()
            .map(|(name, ps)| OffsetDeleteRequestTopic {
                name: name.to_string(),
                partitions: ps
                    .iter()
                    .map(|&p| OffsetDeleteRequestPartition { partition_index: p, ..Default::default() })
                    .collect(),
                ..Default::default()
            })
            .collect(),
        ..Default::default()
    };
    send(conn, OffsetDeleteRequest::API_KEY, 0, id, OffsetDeleteRequest::FLEXIBLE_FROM, &req).await;
    let r: OffsetDeleteResponse = answer(conn, id, 0, false).await;
    let parts = r
        .topics
        .into_iter()
        .flat_map(|t| t.partitions.into_iter().map(move |p| (t.name.clone(), p.partition_index, p.error_code)))
        .collect();
    (r.error_code, parts)
}

/// A native `GroupHeartbeat` joining `group` in `tenant` with no streams: the answer's code.
async fn native_join_in(conn: &SimConn, id: u32, group: &str, tenant: &str) -> lotse_proto::ErrorCode {
    let req = lotse_proto::Request::GroupHeartbeat(lotse_proto::GroupHeartbeatRequest {
        group_id: group.into(),
        tenant: tenant.into(),
        member_id: String::new(),
        member_epoch: 0,
        rebalance_timeout_ms: 10_000,
        subscribed: Some(Vec::new()),
        owned: None,
        instance_id: None,
        subscribed_pattern: None,
    });
    conn.send(lotse_proto::encode_request(id, &req)).await.unwrap();
    let frame = conn.recv().await.unwrap().expect("an answer");
    match lotse_proto::decode_response(frame, req.api_key()).unwrap().1 {
        lotse_proto::Response::GroupHeartbeat(r) => r.error,
        other => panic!("a heartbeat answer: {other:?}"),
    }
}

/// A classic member of `group` on one node that joined and synced: the group's only member, stable.
async fn stable_classic(rt: &SimRuntime, host: &str, group: &str) -> ClassicMember<SimRuntime> {
    let mut m = classic_member(rt, host, group, 1);
    assert_eq!(m.join().await.unwrap().error_code, 0);
    assert_eq!(m.sync().await.unwrap().error_code, 0);
    m
}

#[test]
fn group_admin_apis_are_in_the_api_versions_table() {
    let table = lotse_kafka::frame::api_versions_table();
    let range = |key: i16| table.iter().find(|a| a.api_key == key).map(|a| (a.min_version, a.max_version));
    assert_eq!(range(ListGroupsRequest::API_KEY), Some((0, 5)));
    assert_eq!(range(DescribeGroupsRequest::API_KEY), Some((0, 6)));
    assert_eq!(range(ConsumerGroupDescribeRequest::API_KEY), Some((0, 1)));
    assert_eq!(range(DeleteGroupsRequest::API_KEY), Some((0, 3)));
    assert_eq!(range(OffsetDeleteRequest::API_KEY), Some((0, 0)));
}

#[test]
fn list_groups_names_classic_kip_848_and_native_groups_of_the_tenant_only() {
    lotse_sim::check_few_seeds(2, |seed| {
        Sim::new(seed).run(|rt| async move {
            let (node, root) = kip848_node(&rt).await;
            root.create_tenant("other").await.unwrap();
            root.alter_role_bindings(
                vec![RoleBindingData {
                    prefix: "ki".into(),
                    ..user_binding("bob", role::VIEWER, lotse_server::DEFAULT_TENANT)
                }],
                vec![],
            )
            .await
            .unwrap();
            rt.sleep(TICK * 20).await;
            let _classic = stable_classic(&rt, "c1", "cl").await;
            let mut kip = kip848(&rt, "c2", "kip", &["orders"]);
            for _ in 0..20 {
                kip.heartbeat().await.unwrap();
                if kip.assignment_by_id().values().map(Vec::len).sum::<usize>() == 6 {
                    break;
                }
                rt.sleep(TICK * 2).await;
            }
            let native = native_conn(&rt, "nat", "n1:9000").await;
            assert_eq!(
                native_join_in(&native, 1, "nat", lotse_server::DEFAULT_TENANT).await,
                lotse_proto::ErrorCode::NONE
            );
            assert_eq!(native_join_in(&native, 2, "elsewhere", "other").await, lotse_proto::ErrorCode::NONE);
            let mut simple = simple(&rt, "c3", "simple");
            assert_eq!(commit_codes(&simple.commit(&[("orders", 0, 4, None)]).await.unwrap()), [0]);

            let conn = kafka_as(&rt, "admin-k", KAFKA_ADDR, "alice", "alice-pw").await;
            let s = |a: &str, b: &str, c: &str, d: &str| (a.to_string(), b.to_string(), c.to_string(), d.to_string());
            let (error, all) = list_groups(&conn, 1, 5, &[], &[]).await;
            assert_eq!(error, 0);
            assert_eq!(
                all,
                [
                    s("cl", "consumer", "Stable", "classic"),
                    s("kip", "consumer", "Stable", "consumer"),
                    s("nat", "consumer", "Stable", "consumer"),
                    s("simple", "", "Empty", "classic"),
                ],
                "every kind of the listener's tenant, nothing of another"
            );
            let (_, classic) = list_groups(&conn, 2, 5, &[], &["classic"]).await;
            assert_eq!(classic.iter().map(|g| g.0.as_str()).collect::<Vec<_>>(), ["cl", "simple"]);
            let (_, consumer) = list_groups(&conn, 3, 5, &[], &["CONSUMER"]).await;
            assert_eq!(
                consumer.iter().map(|g| g.0.as_str()).collect::<Vec<_>>(),
                ["kip", "nat"],
                "case does not matter"
            );
            let (_, stable) = list_groups(&conn, 4, 5, &[" stable"], &[]).await;
            assert_eq!(stable.iter().map(|g| g.0.as_str()).collect::<Vec<_>>(), ["cl", "kip", "nat"]);
            let (_, none) = list_groups(&conn, 5, 5, &[], &["share"]).await;
            assert!(none.is_empty(), "{none:?}");
            // Before version 4 an answer has no state, before 5 no type.
            let (_, old) = list_groups(&conn, 6, 3, &[], &[]).await;
            assert_eq!(old[0], s("cl", "consumer", "", ""));
            // A principal sees the groups it may see.
            let bob = kafka_as(&rt, "bob-k", KAFKA_ADDR, "bob", "bob-pw").await;
            let (error, seen) = list_groups(&bob, 1, 5, &[], &[]).await;
            assert_eq!((error, seen.iter().map(|g| g.0.as_str()).collect::<Vec<_>>()), (0, vec!["kip"]));
            stop(node).await;
        })
    });
}

#[test]
fn list_groups_on_a_node_that_does_not_coordinate_is_empty() {
    lotse_sim::check_few_seeds(2, |seed| {
        Sim::new(seed).run(|rt| async move {
            let (nodes, _root) = classic_cluster(&rt).await;
            let mut m = classic_member(&rt, "c1", "cl", 3);
            assert_eq!(m.join().await.unwrap().error_code, 0);
            assert_eq!(m.sync().await.unwrap().error_code, 0);
            let mut answered = BTreeMap::new();
            for n in 1..=3 {
                let conn = kafka_as(&rt, &format!("probe{n}"), &format!("n{n}:9092"), "alice", "alice-pw").await;
                let (_, groups) = list_groups(&conn, 1, 5, &[], &[]).await;
                answered.insert(n, groups.len());
            }
            let mut counts: Vec<usize> = answered.values().copied().collect();
            counts.sort();
            assert_eq!(counts, [0, 0, 1], "the coordinator names the group, the others none: {answered:?}");
            stop_all(nodes).await;
        })
    });
}

#[test]
fn describe_groups_and_consumer_group_describe_name_members_and_assignments() {
    lotse_sim::check_few_seeds(2, |seed| {
        Sim::new(seed).run(|rt| async move {
            let (node, _root) = kip848_node(&rt).await;
            let classic = stable_classic(&rt, "c1", "cl").await;
            let mut kip = kip848(&rt, "c2", "kip", &["orders"]);
            for _ in 0..20 {
                kip.heartbeat().await.unwrap();
                if kip.assignment_by_id().values().map(Vec::len).sum::<usize>() == 6 {
                    break;
                }
                rt.sleep(TICK * 2).await;
            }
            let conn = kafka_as(&rt, "admin-k", KAFKA_ADDR, "alice", "alice-pw").await;

            let r = describe_groups(&conn, 1, 5, &["cl", "kip", "none"]).await;
            let cl = &r.groups[0];
            assert_eq!((cl.error_code, cl.group_state.as_str(), cl.protocol_type.as_str()), (0, "Stable", "consumer"));
            assert_eq!(cl.protocol_data, "range");
            assert_eq!(cl.members.len(), 1);
            let m = &cl.members[0];
            assert_eq!(m.member_id, classic.member_id);
            assert_eq!(m.client_host, "/c1");
            assert_eq!(lotse_kafka::testing::read_subscription(&m.member_metadata).unwrap(), ["orders"]);
            let assigned = lotse_kafka::testing::read_assignment(&m.member_assignment).unwrap();
            assert_eq!(assigned["orders"], [0, 1, 2, 3, 4, 5]);
            // A consumer group, and a group nobody has, are not classic: Dead, with no error before version 6.
            for g in &r.groups[1..] {
                assert_eq!((g.error_code, g.group_state.as_str()), (0, "Dead"), "{g:?}");
            }
            let r = describe_groups(&conn, 2, 6, &["kip", "none", ""]).await;
            let codes: Vec<(i16, &str)> = r.groups.iter().map(|g| (g.error_code, g.group_state.as_str())).collect();
            assert_eq!(
                codes,
                [(GROUP_ID_NOT_FOUND_CODE, "Dead"), (GROUP_ID_NOT_FOUND_CODE, "Dead"), (INVALID_GROUP_ID, "")]
            );

            let r = consumer_group_describe(&conn, 3, &["kip", "cl", "none"]).await;
            let g = &r.groups[0];
            assert_eq!((g.error_code, g.group_state.as_str(), g.assignor_name.as_str()), (0, "Stable", "uniform"));
            assert!(g.group_epoch > 0 && g.assignment_epoch == g.group_epoch, "{g:?}");
            let member = &g.members[0];
            assert_eq!(member.member_id, kip.member_id);
            assert_eq!(member.member_epoch, kip.member_epoch);
            assert_eq!(member.subscribed_topic_names, ["orders"]);
            assert_eq!(member.member_type, 1, "a consumer protocol member");
            let parts = |a: &lotse_kafka::messages::consumer_group_describe_response::Assignment| {
                a.topic_partitions.iter().map(|t| (t.topic_name.clone(), t.partitions.clone())).collect::<Vec<_>>()
            };
            assert_eq!(parts(&member.assignment), [("orders".to_string(), vec![0, 1, 2, 3, 4, 5])]);
            assert_eq!(parts(&member.target_assignment), parts(&member.assignment));
            assert_eq!(r.groups[1].error_code, GROUP_ID_NOT_FOUND_CODE, "a classic group is no consumer group");
            assert_eq!(r.groups[2].error_code, GROUP_ID_NOT_FOUND_CODE);

            // Without a role on the groups, each is refused.
            let bob = kafka_as(&rt, "bob-k", KAFKA_ADDR, "bob", "bob-pw").await;
            let r = describe_groups(&bob, 1, 6, &["cl"]).await;
            assert_eq!(r.groups[0].error_code, GROUP_AUTHORIZATION_FAILED);
            let r = consumer_group_describe(&bob, 2, &["kip"]).await;
            assert_eq!(r.groups[0].error_code, GROUP_AUTHORIZATION_FAILED);
            stop(node).await;
        })
    });
}

#[test]
fn a_kafka_consumer_takes_a_native_group_only_once_it_is_empty() {
    lotse_sim::check_few_seeds(2, |seed| {
        Sim::new(seed).run(|rt| async move {
            let (node, root) = kip848_node(&rt).await;
            for p in 0..6 {
                root.produce("orders", p, native_batch(&[(0, None, b"x")])).await.unwrap();
            }
            let mut member =
                root.join_group("shared", &["orders"], lotse_client::GroupConfig::default()).await.expect("joined");
            for _ in 0..100 {
                member.poll(TICK * 20).await.expect("polled");
                if member.positions().len() == 6 {
                    break;
                }
            }
            member.commit().await.expect("committed");
            let owned: Vec<(String, u32)> = member.positions().into_keys().collect();
            assert_eq!(owned.len(), 6);

            // While the native member is there, a classic join is refused and the native member keeps its partitions.
            let mut classic = classic_member(&rt, "c1", "shared", 1);
            assert_eq!(classic.join().await.unwrap().error_code, INCONSISTENT_GROUP_PROTOCOL);
            for _ in 0..5 {
                member.poll(TICK * 20).await.expect("still a member");
            }
            assert_eq!(member.positions().into_keys().collect::<Vec<_>>(), owned, "its partitions are unchanged");

            // Once it is gone, the classic member takes the group, and its commits are the group's (it commits its
            // positions as it leaves).
            let positions: Vec<i64> = member.positions().values().map(|&o| o as i64).collect();
            member.close().await;
            assert_eq!(classic.join().await.unwrap().error_code, 0);
            assert_eq!(classic.sync().await.unwrap().error_code, 0);
            let committed = classic.committed(None).await.unwrap();
            assert_eq!(committed.error_code, 0);
            let offsets: Vec<i64> = committed.partitions.values().map(|c| c.offset).collect();
            assert_eq!(offsets, positions, "the native commits: {committed:?}");
            stop(node).await;
        })
    });
}

#[test]
fn kafka_delete_groups_and_offset_delete_answer_kafkas_codes() {
    lotse_sim::check_few_seeds(2, |seed| {
        Sim::new(seed).run(|rt| async move {
            let (node, _root) = kip848_node(&rt).await;
            let mut classic = stable_classic(&rt, "c1", "cl").await;
            assert_eq!(commit_codes(&classic.commit(&[("orders", 0, 3, None)]).await.unwrap()), [0]);
            let mut simple = simple(&rt, "c2", "simple");
            assert_eq!(
                commit_codes(&simple.commit(&[("orders", 0, 4, None), ("orders", 1, 5, None)]).await.unwrap()),
                [0, 0]
            );
            let conn = kafka_as(&rt, "admin-k", KAFKA_ADDR, "alice", "alice-pw").await;

            // A member reads `orders`: its offsets stay. An unknown topic, a group nobody has.
            let (error, parts) = offset_delete(&conn, 1, "cl", &[("orders", &[0]), ("nothing", &[0])]).await;
            assert_eq!(error, 0);
            assert_eq!(
                parts,
                [
                    ("orders".to_string(), 0, GROUP_SUBSCRIBED_TO_TOPIC),
                    ("nothing".to_string(), 0, UNKNOWN_TOPIC_OR_PARTITION)
                ]
            );
            let (error, parts) = offset_delete(&conn, 2, "none", &[("orders", &[0])]).await;
            assert_eq!((error, parts), (GROUP_ID_NOT_FOUND_CODE, vec![]), "no topics with the group's error");
            // A group without members gives up the offsets asked for, and keeps the others.
            let (error, parts) = offset_delete(&conn, 3, "simple", &[("orders", &[0])]).await;
            assert_eq!((error, parts), (0, vec![("orders".to_string(), 0, 0)]));
            let left = simple.committed(None).await.unwrap();
            let left: Vec<(i32, i64)> = left.partitions.iter().map(|((_, p), c)| (*p, c.offset)).collect();
            assert_eq!(left, [(1, 5)], "only partition 1 is still committed");

            let deleted = delete_groups_kafka(&conn, 4, &["simple", "cl", "none", ""]).await;
            let codes: Vec<i16> = deleted.iter().map(|g| g.1).collect();
            assert_eq!(codes, [0, NON_EMPTY_GROUP, GROUP_ID_NOT_FOUND_CODE, INVALID_GROUP_ID]);
            assert_eq!(deleted[0].0, "simple", "the groups by their own names");
            let (_, groups) = list_groups(&conn, 5, 5, &[], &[]).await;
            assert_eq!(groups.iter().map(|g| g.0.as_str()).collect::<Vec<_>>(), ["cl"], "simple is gone");

            // Without the consumer role on a group, it is refused alone.
            let bob = kafka_as(&rt, "bob-k", KAFKA_ADDR, "bob", "bob-pw").await;
            assert_eq!(delete_groups_kafka(&bob, 1, &["cl"]).await, [("cl".to_string(), GROUP_AUTHORIZATION_FAILED)]);
            let (error, _) = offset_delete(&bob, 2, "cl", &[("orders", &[0])]).await;
            assert_eq!(error, GROUP_AUTHORIZATION_FAILED);

            // Once its member leaves, the classic group goes with its offsets.
            assert_eq!(classic.leave().await.unwrap().error_code, 0);
            // The record of the group left empty may still be on its way: the client asks again, as Kafka's do.
            let mut id = 5;
            let deleted = loop {
                id += 1;
                let d = delete_groups_kafka(&conn, id, &["cl"]).await;
                if d[0].1 != COORDINATOR_LOAD_IN_PROGRESS {
                    break d;
                }
                rt.sleep(TICK * 5).await;
            };
            assert_eq!(deleted, [("cl".to_string(), 0)]);
            let r = describe_groups(&conn, 100, 6, &["cl"]).await;
            assert_eq!(r.groups[0].error_code, GROUP_ID_NOT_FOUND_CODE, "{r:?}");
            stop(node).await;
        })
    });
}

// Group admin, fix round 1 (ADR 0154): the cluster-version gate, OffsetDelete on a classic group whose subscription
// is unknown, and a deletion racing another change of its group.

/// Joins `group` natively reading `orders` from where it committed and polls until it holds a position in every
/// partition: what it read.
async fn resumed(rt: &SimRuntime, root: &Client<SimRuntime>, group: &str, partitions: usize) -> Vec<Bytes> {
    let mut member = root.join_group(group, &["orders"], lotse_client::GroupConfig::default()).await.expect("joined");
    let mut seen = Vec::new();
    for _ in 0..100 {
        seen.extend(member.poll(TICK * 20).await.expect("polled").into_iter().filter_map(|r| r.record.value));
        if member.positions().len() == partitions {
            break;
        }
    }
    assert_eq!(member.positions().len(), partitions, "a position in every partition: {:?}", member.positions());
    member.close().await;
    let _ = rt;
    seen
}

#[test]
fn group_admin_below_0_5_is_refused_and_changes_nothing() {
    lotse_sim::check_few_seeds(2, |seed| {
        Sim::new(seed).run(|rt| async move {
            use lotse_proto::cluster_version::of;
            let old = lotse_server::version::Versions { release: "0.4.2".into(), oldest: of(0, 3), newest: of(0, 4) };
            let host = rt.node("n1").with_identity(Some(PeerIdentity::Node(1)));
            let node = node_at(&rt, &host, old).await;
            let root = native(&rt, "admin", "alice", "alice-pw", lotse_server::DEFAULT_TENANT);
            cluster_version_is(&rt, &root, of(0, 4)).await;
            root.create_stream("orders", 1, 1).await.unwrap();
            root.produce("orders", 0, native_batch(&[(0, None, b"a"), (0, None, b"b")])).await.unwrap();
            rt.sleep(TICK * 20).await;
            // A native member reads both records, commits as it leaves.
            let mut member =
                root.join_group("g", &["orders"], lotse_client::GroupConfig::default()).await.expect("joined");
            let mut read = 0;
            for _ in 0..100 {
                read += member.poll(TICK * 20).await.expect("polled").len();
                if read == 2 {
                    break;
                }
            }
            assert_eq!(read, 2, "both records read");
            member.close().await;

            let deleted = root.delete_groups(&["g"]).await.expect("answered");
            assert_eq!(deleted, [("g".to_string(), lotse_proto::ErrorCode::UNSUPPORTED_VERSION)]);
            let offsets = root.delete_offsets("g", &[("orders", 0)]).await.unwrap_err().to_string();
            let expected =
                lotse_client::ClientError::Broker { code: lotse_proto::ErrorCode::UNSUPPORTED_VERSION, message: None };
            assert_eq!(offsets, expected.to_string());
            let conn = kafka_as(&rt, "k", KAFKA_ADDR, "alice", "alice-pw").await;
            assert_eq!(delete_groups_kafka(&conn, 1, &["g"]).await, [("g".to_string(), UNSUPPORTED_VERSION)]);
            let (error, _) = offset_delete(&conn, 2, "g", &[("orders", &[0])]).await;
            assert_eq!(error, UNSUPPORTED_VERSION);
            // Refused before the coordinator looks at the group: a group nobody has is no different.
            let never = root.delete_groups(&["never"]).await.expect("answered");
            assert_eq!(never, [("never".to_string(), lotse_proto::ErrorCode::UNSUPPORTED_VERSION)]);
            let never = root.delete_offsets("never", &[("orders", 0)]).await.unwrap_err().to_string();
            assert_eq!(never, expected.to_string());
            assert_eq!(delete_groups_kafka(&conn, 3, &["never"]).await, [("never".to_string(), UNSUPPORTED_VERSION)]);
            let (error, _) = offset_delete(&conn, 4, "never", &[("orders", &[0])]).await;
            assert_eq!(error, UNSUPPORTED_VERSION);
            // The group and its offset are as they were: a new member resumes after the commit.
            assert!(resumed(&rt, &root, "g", 1).await.is_empty(), "resumed after the commit");
            stop(node).await;
        })
    });
}

/// A `JoinGroup` v3 of `group` (no member id needed) with these protocols, sent without waiting for its answer.
async fn join_without_answer(conn: &SimConn, id: i32, group: &str, protocols: &[(&str, Bytes)]) {
    let req = JoinGroupRequest {
        group_id: group.into(),
        session_timeout_ms: 10_000,
        rebalance_timeout_ms: 10_000,
        member_id: String::new(),
        protocol_type: "consumer".into(),
        protocols: protocols
            .iter()
            .map(|(name, metadata)| JoinGroupRequestProtocol {
                name: name.to_string(),
                metadata: metadata.clone(),
                ..Default::default()
            })
            .collect(),
        ..Default::default()
    };
    send(conn, JoinGroupRequest::API_KEY, 3, id, JoinGroupRequest::FLEXIBLE_FROM, &req).await;
}

/// A simple consumer's commit of offset 4 to `orders` partition 0 for `group`, and how the group's offsets read
/// after an OffsetDelete of that partition that must answer 86.
async fn offsets_stay_subscribed(
    rt: &SimRuntime,
    conn: &SimConn,
    group: &str,
    committer: &mut ClassicMember<SimRuntime>,
) {
    let (error, parts) = offset_delete(conn, 900, group, &[("orders", &[0])]).await;
    assert_eq!((error, parts), (0, vec![("orders".to_string(), 0, GROUP_SUBSCRIBED_TO_TOPIC)]), "every topic counts");
    let left = committer.committed(None).await.unwrap();
    assert_eq!(orders_at(&left, 0).offset, 4, "the offset stays: {left:?}");
    let _ = rt;
}

#[test]
fn offset_delete_counts_every_topic_subscribed_while_no_protocol_is_chosen() {
    lotse_sim::check_few_seeds(2, |seed| {
        Sim::new(seed).run(|rt| async move {
            let (node, _root) = kip848_node(&rt).await;
            let mut committer = simple(&rt, "c0", "g");
            assert_eq!(commit_codes(&committer.commit(&[("orders", 0, 4, None)]).await.unwrap()), [0]);
            // A member joins: the first rebalance waits 3 s with no protocol chosen.
            let joiner = kafka_as(&rt, "j", KAFKA_ADDR, "alice", "alice-pw").await;
            join_without_answer(&joiner, 1, "g", &[("range", testing::subscription(&["other".to_string()]))]).await;
            rt.sleep(TICK * 20).await;
            let conn = kafka_as(&rt, "admin-k", KAFKA_ADDR, "alice", "alice-pw").await;
            offsets_stay_subscribed(&rt, &conn, "g", &mut committer).await;
            stop(node).await;
        })
    });
}

#[test]
fn offset_delete_counts_every_topic_subscribed_when_a_subscription_does_not_read() {
    lotse_sim::check_few_seeds(2, |seed| {
        Sim::new(seed).run(|rt| async move {
            let (node, _root) = kip848_node(&rt).await;
            let mut committer = simple(&rt, "c0", "g");
            assert_eq!(commit_codes(&committer.commit(&[("orders", 0, 4, None)]).await.unwrap()), [0]);
            // One member whose metadata for the chosen protocol is no subscription.
            let joiner = kafka_as(&rt, "j", KAFKA_ADDR, "alice", "alice-pw").await;
            join_without_answer(&joiner, 1, "g", &[("range", Bytes::from_static(&[0xff, 0xff, 0x01]))]).await;
            let joined: JoinGroupResponse = answer(&joiner, 1, 3, false).await;
            assert_eq!((joined.error_code, joined.protocol_name.as_deref()), (0, Some("range")), "{joined:?}");
            let conn = kafka_as(&rt, "admin-k", KAFKA_ADDR, "alice", "alice-pw").await;
            offsets_stay_subscribed(&rt, &conn, "g", &mut committer).await;
            stop(node).await;
        })
    });
}

#[test]
fn offset_delete_counts_every_topic_subscribed_while_a_joiner_lacks_the_chosen_protocol() {
    lotse_sim::check_few_seeds(2, |seed| {
        Sim::new(seed).run(|rt| async move {
            let (node, _root) = kip848_node(&rt).await;
            let mut committer = simple(&rt, "c0", "g");
            assert_eq!(commit_codes(&committer.commit(&[("orders", 0, 4, None)]).await.unwrap()), [0]);
            // A member that reads `other` with either protocol: the group chooses `range`.
            let first = kafka_as(&rt, "j1", KAFKA_ADDR, "alice", "alice-pw").await;
            let other = testing::subscription(&["other".to_string()]);
            join_without_answer(&first, 1, "g", &[("range", other.clone()), ("roundrobin", other.clone())]).await;
            let joined: JoinGroupResponse = answer(&first, 1, 3, false).await;
            assert_eq!((joined.error_code, joined.protocol_name.as_deref()), (0, Some("range")), "{joined:?}");
            // A second member that speaks only `roundrobin` starts a rebalance; the group's protocol is still
            // `range`, which it has no metadata for.
            let second = kafka_as(&rt, "j2", KAFKA_ADDR, "alice", "alice-pw").await;
            join_without_answer(&second, 1, "g", &[("roundrobin", other)]).await;
            rt.sleep(TICK * 20).await;
            let conn = kafka_as(&rt, "admin-k", KAFKA_ADDR, "alice", "alice-pw").await;
            offsets_stay_subscribed(&rt, &conn, "g", &mut committer).await;
            stop(node).await;
        })
    });
}

/// Sends native `req` as request 1 on `conn` without reading its answer.
async fn send_native(conn: &SimConn, req: &lotse_proto::Request) {
    conn.send(lotse_proto::encode_request(1, req)).await.unwrap();
}

/// The answer to native request 1 on `conn`, decoded as an answer to `req`.
async fn native_answer(conn: &SimConn, req: &lotse_proto::Request) -> lotse_proto::Response {
    let frame = conn.recv().await.unwrap().expect("an answer");
    lotse_proto::decode_response(frame, req.api_key()).unwrap().1
}

#[test]
fn a_change_racing_a_deletion_is_refused_until_it_is_written() {
    lotse_sim::check_few_seeds(3, |seed| Sim::new(seed).run(|rt| race_a_deletion(rt, false)));
}

#[test]
fn a_join_racing_an_offset_deletion_is_refused_until_it_is_written() {
    // The offsets' deletion keeps the group busy until written, so no member subscribes to the stream between the
    // check that none does and the deletion.
    lotse_sim::check_few_seeds(3, |seed| Sim::new(seed).run(|rt| race_a_deletion(rt, true)));
}

/// Three nodes, group `g` with an offset of `orders` and no members, and the coordinator's followers writing
/// slowly: a deletion sent first (the group's, or with `offsets_first` its offsets') finds the requests sent after
/// it refused with `CONCURRENT_GROUP_CHANGE` while its record is on its way.
async fn race_a_deletion(rt: SimRuntime, offsets_first: bool) {
    {
        {
            // Three nodes: the deletion's record commits only once a follower has it, rounds after it is proposed.
            rt.net().verify_peers(true);
            let mut nodes = BTreeMap::new();
            let mut hosts = BTreeMap::new();
            for id in 1..=3 {
                let host = rt.node(&format!("n{id}")).with_identity(Some(PeerIdentity::Node(id)));
                hosts.insert(format!("n{id}"), host.clone());
                let config = cluster_config_of(id, 3, Default::default());
                nodes.insert(id, Node::start(host, config, |_| Nothing).await.unwrap());
            }
            rt.sleep(TICK * 100).await;
            let root = Client::new(
                rt.node("admin"),
                ClientConfig {
                    retry_for: Duration::from_secs(10),
                    credentials: Some(Credentials::Scram { user: "alice".into(), password: "alice-pw".into() }),
                    ..ClientConfig::new((1..=3).map(|i| format!("n{i}:9000")).collect())
                },
            );
            kafka_groups_on(&rt, &root).await;
            root.create_stream("orders", 6, 3).await.unwrap();
            rt.sleep(TICK * 50).await;
            let mut committer = classic_member(&rt, "c0", "g", 3);
            assert_eq!(commit_codes(&committer.commit(&[("orders", 0, 4, None)]).await.unwrap()), [0]);
            let coordinator = committer.coordinator().expect("found").split(':').next().unwrap().to_string();
            let orders = root.metadata(&["orders"]).await.unwrap().resources[0].resource_id;
            let tenant = lotse_server::DEFAULT_TENANT.to_string();
            let addr = format!("{coordinator}:9000");
            let (a, b, c) = (
                native_conn(&rt, "racer-a", &addr).await,
                native_conn(&rt, "racer-b", &addr).await,
                native_conn(&rt, "racer-c", &addr).await,
            );
            // The followers write slowly, so the requests sent after the deletion find it on its way.
            let followers: Vec<&SimRuntime> =
                hosts.iter().filter(|(n, _)| **n != coordinator).map(|(_, h)| h).collect();
            for f in &followers {
                f.set_sync_delay(TICK * 4);
            }
            let delete = lotse_proto::Request::DeleteGroups(lotse_proto::DeleteGroupsRequest {
                group_ids: vec!["g".into()],
                tenant: tenant.clone(),
            });
            let join = lotse_proto::Request::GroupHeartbeat(lotse_proto::GroupHeartbeatRequest {
                group_id: "g".into(),
                tenant: tenant.clone(),
                member_id: String::new(),
                member_epoch: 0,
                rebalance_timeout_ms: 10_000,
                subscribed: Some(vec![orders]),
                owned: None,
                instance_id: None,
                subscribed_pattern: None,
            });
            let offsets = lotse_proto::Request::DeleteOffsets(lotse_proto::DeleteOffsetsRequest {
                group_id: "g".into(),
                tenant: tenant.clone(),
                resources: vec![lotse_proto::TxnResource { resource_id: orders, partitions: vec![0] }],
            });
            if offsets_first {
                send_native(&c, &offsets).await;
                rt.sleep(TICK).await;
                send_native(&b, &join).await;
                let answers = [native_answer(&c, &offsets).await, native_answer(&b, &join).await];
                for f in &followers {
                    f.set_sync_delay(Duration::ZERO);
                }
                let lotse_proto::Response::DeleteOffsets(o) = &answers[0] else { panic!("{answers:?}") };
                assert_eq!(o.error, lotse_proto::ErrorCode::NONE, "{answers:?}");
                assert!(
                    o.resources.iter().flat_map(|r| &r.partitions).all(|p| p.error == lotse_proto::ErrorCode::NONE),
                    "{answers:?}"
                );
                let lotse_proto::Response::GroupHeartbeat(h) = &answers[1] else { panic!("{answers:?}") };
                assert_eq!(h.error, lotse_proto::ErrorCode::CONCURRENT_GROUP_CHANGE, "the join waits: {answers:?}");
                let left = committer.committed(None).await.unwrap();
                assert!(left.partitions.values().all(|c| c.offset == -1), "no offset left: {left:?}");
                stop_all(nodes).await;
                return;
            }
            send_native(&a, &delete).await;
            rt.sleep(TICK).await;
            send_native(&b, &join).await;
            send_native(&c, &offsets).await;
            let answers =
                [native_answer(&a, &delete).await, native_answer(&b, &join).await, native_answer(&c, &offsets).await];
            for f in &followers {
                f.set_sync_delay(Duration::ZERO);
            }
            let lotse_proto::Response::DeleteGroups(d) = &answers[0] else { panic!("{answers:?}") };
            assert_eq!(d.results[0].error, lotse_proto::ErrorCode::NONE, "{answers:?}");
            let lotse_proto::Response::GroupHeartbeat(h) = &answers[1] else { panic!("{answers:?}") };
            assert_eq!(h.error, lotse_proto::ErrorCode::CONCURRENT_GROUP_CHANGE, "the join waits: {answers:?}");
            let lotse_proto::Response::DeleteOffsets(o) = &answers[2] else { panic!("{answers:?}") };
            assert_eq!(o.error, lotse_proto::ErrorCode::CONCURRENT_GROUP_CHANGE, "{answers:?}");
            // Written: the group is gone with its offset.
            assert_eq!(
                root.delete_groups(&["g"]).await.unwrap(),
                [("g".to_string(), lotse_proto::ErrorCode::GROUP_NOT_FOUND)]
            );
            let left = committer.committed(None).await.unwrap();
            assert!(left.partitions.values().all(|c| c.offset == -1), "no offset left: {left:?}");
            stop_all(nodes).await;
        }
    }
}

// The Kafka groups simulation (ADR 0154): classic and KIP-848 consumer groups, and group admin, under faults.

mod groups_simulation {
    //! Three nodes with Kafka listeners host `orders`, six partitions replicated three times, with data in every
    //! partition and a producer adding more. Three classic members (`lotse_kafka::testing::ClassicMember`) form
    //! one group and three KIP-848 members (`ConsumerMember`) another; each member reads the partitions it is
    //! given from the offset its group committed and commits what it read, all over the simulated network, while
    //! pairs of hosts (clients included) are cut apart, nodes lose power (half the time the coordinator group's
    //! leader, half the time in the middle of a write) and restart, the coordinator group's leader hands its
    //! groups over and restarts, and members other than the first of each group stall now and then, past their
    //! session or not, and commit as soon as they wake, leave and come back as new members, and send late commits:
    //! one begun before a rebalance that arrives after it, with the old generation or epoch; a KIP-848 member keeps
    //! a revoked partition a while and commits it before it reports it released, as Kafka's consumer does in its
    //! revocation callback. An admin meanwhile deletes the two groups and their offsets, which must be refused while
    //! they have members, and commits to a third group without members and deletes it. Afterwards the network
    //! heals, a marker is produced to every partition, and each group reads up to it and settles.
    //!
    //! Checked, by an oracle written here from Kafka's rules and what the members were told:
    //! - (a) within one classic generation, as `SyncGroup` answers give it out, no partition goes to two members,
    //!   and a member is given the same partitions each time it syncs that generation;
    //! - (b) in the KIP-848 group, no answer gives a member a partition another member holds by the latest answer
    //!   it received, whose heartbeat was sent less than the session timeout before;
    //! - (c) a commit the coordinator accepted came from the member that held the partition then: for a classic
    //!   member, no `SyncGroup` had answered a newer generation before the commit was sent; for a KIP-848 member,
    //!   the latest answer received before the commit that named the partition was the committing member's;
    //! - (d) once faults stop, each group settles (the classic members in one generation, each KIP-848 member
    //!   holding two partitions, none twice) and between them its members read every record at least once, as
    //!   the partition holds it;
    //! - (e) an offset read back from the coordinator, during the faults and after, was sent by a commit that (c)
    //!   does not call fenced and that was not refused by a check made before writing;
    //! - a member steady in its group is not removed before its session (or, classic, rebalance) timeout ran out
    //!   since its last heartbeat, and the group is not deleted nor its offsets deleted while such a member is in
    //!   it; offsets of the group without members are gone once a deletion of it was accepted.
    //!
    //! `LOTSE_SIM_STATS` prints what happened; `LOTSE_SIM_TRACE` prints each member's answers as they come.

    use std::collections::{BTreeMap, BTreeSet};
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::sync::{Arc, Mutex};
    use std::time::Duration;

    use bytes::Bytes;
    use lotse_client::{Client, ClientConfig, Credentials};
    use lotse_kafka::messages::OffsetCommitResponse;
    use lotse_kafka::testing::{self, ClassicMember, Committed, ConsumerMember, KafkaError};
    use lotse_log::LogConfig;
    use lotse_raft::NodeId;
    use lotse_rt::{Clock, Instant, PeerIdentity, Rng, Spawn};
    use lotse_server::{Node, NodeConfig, NodeHandle};
    use lotse_sim::{Sim, SimRuntime, check_seeds};

    use super::{COORDINATOR_GROUP, Nothing, TICK, cluster_version_is, config_with, kafka_batches, listener};

    const NODES: NodeId = 3;
    const KAFKA: [&str; 3] = ["n1:9092", "n2:9092", "n3:9092"];
    const TOPIC: &str = "orders";
    const PARTITIONS: i32 = 6;
    const CLASSIC: &str = "classic-readers";
    const KIP: &str = "kip-readers";
    const IDLE: &str = "idle";
    /// The KIP-848 session timeout, the nodes' `group_session_timeout`.
    const KIP_SESSION: Duration = Duration::from_millis(1_500);
    const KIP_REBALANCE_MS: i32 = 2_000;
    /// Kafka's `group.min.session.timeout.ms`, the shortest a classic member may ask for.
    const CLASSIC_SESSION_MS: i32 = 6_000;
    const CLASSIC_REBALANCE_MS: i32 = 3_000;

    // Kafka's error numbers.
    const REQUEST_TIMED_OUT: i16 = 7;
    const COORDINATOR_LOAD_IN_PROGRESS: i16 = 14;
    const COORDINATOR_NOT_AVAILABLE: i16 = 15;
    const NOT_COORDINATOR: i16 = 16;
    const ILLEGAL_GENERATION: i16 = 22;
    const UNKNOWN_MEMBER_ID: i16 = 25;
    const REBALANCE_IN_PROGRESS: i16 = 27;
    const NON_EMPTY_GROUP: i16 = 68;
    const GROUP_ID_NOT_FOUND: i16 = 69;
    const GROUP_SUBSCRIBED_TO_TOPIC: i16 = 86;
    const FENCED_MEMBER_EPOCH: i16 = 110;
    const STALE_MEMBER_EPOCH: i16 = 113;

    /// Codes a coordinator answers without acting on the request: ask again.
    fn not_acted(code: i16) -> bool {
        matches!(code, COORDINATOR_LOAD_IN_PROGRESS | COORDINATOR_NOT_AVAILABLE | NOT_COORDINATOR)
    }

    fn kafka_config() -> testing::Config {
        testing::Config {
            request_timeout: Duration::from_millis(800),
            retry_for: Duration::from_millis(1_500),
            backoff: Duration::from_millis(20),
            produce_timeout: Duration::from_millis(500),
            ..testing::Config::new(KAFKA.iter().map(|a| a.to_string()).collect(), "alice", "alice-pw")
        }
    }

    fn node_config(id: NodeId, log: LogConfig) -> NodeConfig {
        let peers: BTreeMap<NodeId, String> = (1..=NODES).map(|i| (i, format!("n{i}:7000"))).collect();
        NodeConfig {
            id,
            listen: peers[&id].clone(),
            peers,
            log,
            client_listen: Some(format!("n{id}:9000")),
            client_addrs: (1..=NODES).map(|i| (i, format!("n{i}:9000"))).collect(),
            group_session_timeout: KIP_SESSION,
            group_heartbeat_interval: Duration::from_millis(200),
            ..config_with(vec![listener(lotse_server::DEFAULT_TENANT)])
        }
    }

    type P = i32;

    /// How a commit of one partition ended, as far as the member can tell.
    #[derive(Debug, Clone, Copy, PartialEq, Eq)]
    enum Outcome {
        Pending,
        Accepted,
        /// Refused by a check made before anything is written.
        Refused(i16),
        /// Lost, timed out, or refused after a write that may still land.
        Unknown,
    }

    /// One `OffsetCommit` as a member sent it, by its metadata.
    #[derive(Debug, Clone)]
    struct Commit {
        group: &'static str,
        member: String,
        /// The generation or epoch it named.
        epoch: i32,
        /// Each partition: the offset, whether (c) calls the commit fenced at the moment it was sent, and how it
        /// ended.
        partitions: BTreeMap<P, (i64, bool, Outcome)>,
    }

    /// What a KIP-848 member holds by its latest answer.
    #[derive(Debug, Clone, Default)]
    struct Holding {
        /// The partitions of its latest answer and when the heartbeat it answered was sent; `None` once it was
        /// told it is fenced or unknown.
        held: Option<(BTreeSet<P>, Instant)>,
        /// No answer of the member was lost since that one.
        certain: bool,
        /// When that answer came.
        at: Option<Instant>,
    }

    /// A classic member's place, for settling.
    #[derive(Debug, Clone, Default)]
    struct Place {
        generation: i32,
        assignment: BTreeSet<P>,
        ok_at: Option<Instant>,
    }

    #[derive(Debug, Default)]
    struct Stats {
        syncs: u64,
        generations: u64,
        kip_answers: u64,
        kip_lost: u64,
        kip_fenced: u64,
        classic_rejoins: u64,
        commits: BTreeMap<(&'static str, &'static str), u64>,
        commit_refusals: BTreeMap<i16, u64>,
        fenced_sent: u64,
        fenced_refused: u64,
        /// `(group, past its timeout)` → stalls.
        stalls: BTreeMap<(&'static str, bool), u64>,
        late_commits: BTreeMap<&'static str, u64>,
        leaves: BTreeMap<&'static str, u64>,
        group_deletes: BTreeMap<i16, u64>,
        offset_deletes: BTreeMap<i16, u64>,
        offset_deletes_by_partition: BTreeMap<i16, u64>,
        idle_deletes: u64,
        offsets_checked: u64,
        reads: u64,
        produced: u64,
    }

    /// Everything the members, the admin and the checker were told, and the oracle's running checks.
    #[derive(Debug, Default)]
    struct Book {
        /// (a): classic generation → member id → the partitions `SyncGroup` gave it.
        generations: BTreeMap<i32, BTreeMap<String, BTreeSet<P>>>,
        /// The newest classic generation a `SyncGroup` answered.
        newest_generation: i32,
        /// (b): each KIP-848 member's holding, by member id.
        kip: BTreeMap<String, Holding>,
        /// (c): per partition, the KIP-848 member whose answer named it last.
        last_given: BTreeMap<P, String>,
        /// Members steady in their group: `(group, member id)` → until when nothing may remove them.
        present: BTreeMap<(&'static str, String), Instant>,
        /// When each classic member's `SyncGroup` was last answered, by member id.
        classic_synced: BTreeMap<String, Instant>,
        commits: BTreeMap<String, Commit>,
        /// Commits to the group without members that were accepted before a deletion of it was accepted.
        idle_gone: BTreeSet<String>,
        /// What each group read: `(group, partition)` → offset → value.
        reads: BTreeMap<(&'static str, P), BTreeMap<i64, String>>,
        classic: BTreeMap<String, Place>,
        /// KIP-848 member names to their member ids.
        kip_names: BTreeMap<String, String>,
        /// Members that sent a `LeaveGroup` or a leaving heartbeat: the group may lose them at any moment since.
        left: BTreeSet<(&'static str, String)>,
        stats: Stats,
    }

    impl Book {
        /// (a), at a `SyncGroup` answered 0.
        fn synced(&mut self, name: &str, member: &str, generation: i32, assignment: BTreeSet<P>, now: Instant) {
            self.stats.syncs += 1;
            if !self.generations.contains_key(&generation) {
                self.stats.generations += 1;
            }
            let g = self.generations.entry(generation).or_default();
            if let Some(before) = g.get(member) {
                assert_eq!(before, &assignment, "(a) {member} was given generation {generation} twice, differently");
            }
            for (other, theirs) in g.iter().filter(|(o, _)| *o != member) {
                let both: Vec<&P> = theirs.intersection(&assignment).collect();
                assert!(both.is_empty(), "(a) generation {generation} gives {both:?} to {member} and {other}: {g:?}");
            }
            g.insert(member.to_string(), assignment.clone());
            self.newest_generation = self.newest_generation.max(generation);
            let place = self.classic.entry(name.to_string()).or_default();
            *place = Place { generation, assignment, ok_at: None };
            self.classic_synced.insert(member.to_string(), now);
        }

        /// A classic heartbeat sent at `sent` answered 0 at `now`.
        ///
        /// It keeps the member present only while its time had not run out when it was sent, since its sync or its
        /// last such heartbeat: a coordinator still loading its groups answers every heartbeat 0 without looking at
        /// the group (Kafka's `GroupCoordinatorService.heartbeat`, "blindly respond"), so a member past its time,
        /// which the coordinator may rightly have removed, is present again only once it has synced again.
        fn classic_alive(&mut self, name: &str, member: &str, sent: Instant, now: Instant) {
            let window = Duration::from_millis(CLASSIC_SESSION_MS.min(CLASSIC_REBALANCE_MS) as u64);
            let key = (CLASSIC, member.to_string());
            let running = self.present.get(&key).is_some_and(|until| sent < *until)
                || self.classic_synced.get(member).is_some_and(|at| sent < *at + window);
            if running {
                self.present.insert(key, sent + window);
            }
            if let Some(p) = self.classic.get_mut(name) {
                p.ok_at = Some(now);
            }
        }

        /// A member told at `now` that the group does not know it.
        fn unknown(&mut self, group: &'static str, member: &str, now: Instant) {
            if let Some(until) = self.present.remove(&(group, member.to_string())) {
                assert!(
                    now >= until,
                    "{group}: {member} was removed before its timeout ran out since its last heartbeat ({until:?} > \
                     {now:?})"
                );
            }
        }

        /// (b), at a KIP-848 heartbeat sent at `sent` answered 0 at `now`: the member holds `after`; `steady` when
        /// the answer changed neither its epoch nor its partitions, so nothing waited for it to release one.
        fn kip_ok(&mut self, member: &str, sent: Instant, now: Instant, after: BTreeSet<P>, steady: bool) {
            self.stats.kip_answers += 1;
            // A lost answer does not count against a holding: nothing in it can free a partition the member's
            // client still holds, which goes only once the member reports it released (after an answer it received
            // left it out) or is removed, no sooner than the session timeout after the last heartbeat it was
            // answered.
            for (other, h) in self.kip.iter().filter(|(o, _)| *o != member) {
                if let Some((theirs, their_sent)) = &h.held
                    && now < *their_sent + KIP_SESSION
                {
                    let both: Vec<&P> = theirs.intersection(&after).collect();
                    assert!(both.is_empty(), "(b) {member} is given {both:?}, which {other} holds: {:?}", self.kip);
                }
            }
            let h = self.kip.entry(member.to_string()).or_default();
            *h = Holding { held: Some((after.clone(), sent)), certain: true, at: Some(now) };
            for p in after {
                self.last_given.insert(p, member.to_string());
            }
            if steady {
                self.present.insert((KIP, member.to_string()), sent + KIP_SESSION);
            }
        }

        /// A KIP-848 member stops reading `ps`, which an answer took from it before, ahead of reporting them
        /// released.
        fn kip_release(&mut self, member: &str, ps: &BTreeSet<P>) {
            if let Some(Some((held, _))) = self.kip.get_mut(member).map(|h| h.held.as_mut()) {
                held.retain(|p| !ps.contains(p));
            }
        }

        fn kip_lost(&mut self, member: &str) {
            self.stats.kip_lost += 1;
            self.kip.entry(member.to_string()).or_default().certain = false;
        }

        fn kip_dropped(&mut self, member: &str, code: i16, now: Instant) {
            self.stats.kip_fenced += 1;
            let h = self.kip.entry(member.to_string()).or_default();
            h.held = None;
            h.certain = true;
            if code == UNKNOWN_MEMBER_ID {
                self.unknown(KIP, member, now);
            }
        }

        /// A commit about to be sent; its metadata. `epoch` is the classic generation or the KIP-848 epoch.
        fn begin_commit(
            &mut self,
            group: &'static str,
            member: &str,
            epoch: i32,
            offsets: &BTreeMap<P, i64>,
            seq: u64,
        ) -> String {
            let meta = format!("{member}/{seq}");
            let partitions = offsets
                .iter()
                .map(|(p, o)| {
                    let fenced = if group == CLASSIC {
                        let held = self.generations.get(&epoch).and_then(|g| g.get(member));
                        assert!(held.is_some_and(|h| h.contains(p)), "test: {member} commits {p} it was not given");
                        self.newest_generation > epoch
                    } else if group == KIP {
                        self.last_given.get(p).map(String::as_str) != Some(member)
                    } else {
                        // A simple consumer's commit to a group without members: nobody holds anything.
                        false
                    };
                    if fenced {
                        self.stats.fenced_sent += 1;
                    }
                    (*p, (*o, fenced, Outcome::Pending))
                })
                .collect();
            let c = Commit { group, member: member.to_string(), epoch, partitions };
            assert!(self.commits.insert(meta.clone(), c).is_none());
            meta
        }

        /// (c), at a commit's answer.
        fn end_commit(&mut self, meta: &str, r: &Result<OffsetCommitResponse, KafkaError>) {
            let c = self.commits.get_mut(meta).expect("begun");
            let codes: BTreeMap<P, i16> = match r {
                Ok(r) => r
                    .topics
                    .iter()
                    .flat_map(|t| t.partitions.iter())
                    .map(|p| (p.partition_index, p.error_code))
                    .collect(),
                Err(_) => BTreeMap::new(),
            };
            let kind = if c.group == CLASSIC {
                "classic"
            } else if c.group == KIP {
                "kip"
            } else {
                "idle"
            };
            for (p, (_, fenced, outcome)) in c.partitions.iter_mut() {
                *outcome = match codes.get(p) {
                    None => Outcome::Unknown,
                    Some(0) => {
                        assert!(
                            !*fenced,
                            "(c) {} accepted a commit of partition {p} from {} at {}, which no longer held it",
                            c.group, c.member, c.epoch
                        );
                        Outcome::Accepted
                    }
                    // `GROUP_ID_NOT_FOUND`: a KIP-848 group whose last member expired is gone in Lotse, where Kafka
                    // keeps it empty and answers `UNKNOWN_MEMBER_ID`; refused before writing either way.
                    Some(
                        &code @ (ILLEGAL_GENERATION
                        | UNKNOWN_MEMBER_ID
                        | REBALANCE_IN_PROGRESS
                        | STALE_MEMBER_EPOCH
                        | GROUP_ID_NOT_FOUND
                        | COORDINATOR_LOAD_IN_PROGRESS
                        | COORDINATOR_NOT_AVAILABLE),
                    ) => {
                        *self.stats.commit_refusals.entry(code).or_default() += 1;
                        Outcome::Refused(code)
                    }
                    Some(&(NOT_COORDINATOR | REQUEST_TIMED_OUT)) => Outcome::Unknown,
                    Some(code) => panic!("{}: a commit of {p} from {} is answered {code}: {r:?}", c.group, c.member),
                };
                if *fenced && matches!(outcome, Outcome::Refused(_)) {
                    self.stats.fenced_refused += 1;
                }
                let what = match outcome {
                    Outcome::Accepted => "accepted",
                    Outcome::Refused(_) => "refused",
                    _ => "unknown",
                };
                *self.stats.commits.entry((kind, what)).or_default() += 1;
            }
        }

        /// (e): every offset `group`'s coordinator answered was sent by a commit (c) does not call fenced and no
        /// check refused.
        fn check_committed(&mut self, group: &'static str, c: &Committed) {
            for ((_, p), o) in &c.partitions {
                if o.error_code != 0 || o.offset < 0 {
                    continue;
                }
                self.stats.offsets_checked += 1;
                let meta = o.metadata.as_deref().unwrap_or_default();
                let sent = self.commits.get(meta).unwrap_or_else(|| panic!("(e) {group} {p}: {o:?} was never sent"));
                assert_eq!(sent.group, group, "(e) {group} {p}: {o:?} was sent to {}", sent.group);
                let (offset, fenced, outcome) =
                    sent.partitions.get(p).unwrap_or_else(|| panic!("(e) {group} {p}: {o:?} did not commit {p}"));
                assert_eq!(*offset, o.offset, "(e) {group} {p}: {o:?} committed another offset: {sent:?}");
                assert!(!fenced, "(e) {group} {p}: {o:?} was sent by a fenced member: {sent:?}");
                assert!(
                    !matches!(outcome, Outcome::Refused(_)),
                    "(e) {group} {p}: {o:?} was refused before it was written: {sent:?}"
                );
                if group == IDLE {
                    assert!(!self.idle_gone.contains(meta), "{IDLE} {p}: {meta} is back after the group was deleted");
                }
            }
        }

        /// Members `group` certainly has, each until when.
        fn present_in(&self, group: &'static str) -> Vec<(String, Instant)> {
            self.present.iter().filter(|((g, _), _)| *g == group).map(|((_, m), t)| (m.clone(), *t)).collect()
        }

        /// Of members `present_in` named, those still in the group at `now`: not past their time, not leaving.
        fn still_in(
            &self,
            group: &'static str,
            present: Vec<(String, Instant)>,
            now: Instant,
        ) -> Vec<(String, Instant)> {
            present.into_iter().filter(|(m, t)| *t > now && !self.left.contains(&(group, m.clone()))).collect()
        }

        /// A member about to leave its group for good: from now on nothing counts on it being there, and it holds
        /// nothing.
        fn leaving(&mut self, group: &'static str, member: &str) {
            *self.stats.leaves.entry(group).or_default() += 1;
            self.left.insert((group, member.to_string()));
            self.present.remove(&(group, member.to_string()));
            if let Some(h) = self.kip.get_mut(member) {
                h.held = None;
            }
        }

        fn read(&mut self, group: &'static str, p: P, offset: i64, value: String) {
            self.stats.reads += 1;
            let log = self.reads.entry((group, p)).or_default();
            if let Some(before) = log.insert(offset, value.clone()) {
                assert_eq!(before, value, "{group} {p}: offset {offset} read as two values");
            }
        }
    }

    type Shared = Arc<Mutex<Book>>;

    fn trace(rt: &SimRuntime, what: impl std::fmt::Display) {
        if std::env::var_os("LOTSE_SIM_TRACE").is_some() {
            eprintln!("{:?} {what}", rt.now());
        }
    }

    fn set(ps: impl IntoIterator<Item = P>) -> BTreeSet<P> {
        ps.into_iter().collect()
    }

    /// Reads the next records of one of `positions`' partitions into the book.
    async fn read_some(
        rt: &SimRuntime,
        reader: &mut testing::Client<SimRuntime>,
        group: &'static str,
        positions: &mut BTreeMap<P, i64>,
        book: &Shared,
    ) {
        if positions.is_empty() {
            return;
        }
        let ps: Vec<P> = positions.keys().copied().collect();
        let p = ps[rt.below(ps.len() as u64) as usize];
        let at = positions[&p];
        let Ok(f) = reader.fetch_raw(TOPIC, p, at).await else { return };
        let mut next = at;
        let mut b = book.lock().unwrap();
        for batch in kafka_batches(&f.records) {
            for r in batch.records.iter().filter(|r| r.offset >= next) {
                let value = String::from_utf8(r.value.clone().unwrap_or_default()).expect("values are text");
                b.read(group, p, r.offset, value);
            }
            next = next.max(batch.next_offset());
        }
        positions.insert(p, next);
    }

    /// The committed offsets of `ps` for a member that was just given them, as Kafka's consumer starts: from the
    /// offset committed, or the start without one.
    fn starts(c: &Committed, ps: &BTreeSet<P>) -> Option<BTreeMap<P, i64>> {
        if c.error_code != 0 {
            return None;
        }
        ps.iter()
            .map(|p| {
                let o = c.partitions.get(&(TOPIC.to_string(), *p))?;
                (o.error_code == 0).then_some((*p, o.offset.max(0)))
            })
            .collect()
    }

    /// A stall now and then, for members that may stall; whether it happened.
    async fn stall(rt: &SimRuntime, steady: bool, group: &'static str, longest: Duration, book: &Shared) -> bool {
        if steady || !rt.chance(1, 60) {
            return false;
        }
        let d = Duration::from_millis(500 + rt.below(longest.as_millis() as u64));
        {
            let mut b = book.lock().unwrap();
            let past =
                d > if group == CLASSIC { Duration::from_millis(CLASSIC_REBALANCE_MS as u64) } else { KIP_SESSION };
            *b.stats.stalls.entry((group, past)).or_default() += 1;
        }
        trace(rt, format!("{group} stall {d:?}"));
        rt.sleep(d).await;
        true
    }

    fn classic_member(rt: &SimRuntime) -> ClassicMember<SimRuntime> {
        let mut m = ClassicMember::new(rt.clone(), kafka_config(), CLASSIC, &[TOPIC]);
        m.session_timeout_ms = CLASSIC_SESSION_MS;
        m.rebalance_timeout_ms = CLASSIC_REBALANCE_MS;
        m
    }

    async fn classic_reader(rt: SimRuntime, name: String, steady: bool, book: Shared, stop: Arc<AtomicBool>) {
        let mut m = classic_member(&rt);
        let mut reader = testing::Client::connect(rt.clone(), kafka_config());
        let mut joined = false;
        let mut positions: BTreeMap<P, i64> = BTreeMap::new();
        let mut last_hb = rt.now();
        let (mut seq, mut round) = (0u64, 0u64);
        // A commit begun before a rebalance that arrives after it: member id, generation, offsets, when.
        let mut late: Option<(String, i32, BTreeMap<P, i64>, Instant)> = None;
        while !stop.load(Ordering::SeqCst) {
            if late.as_ref().is_some_and(|l| l.3 <= rt.now()) {
                let (member, generation, offsets, _) = late.take().expect("due");
                seq += 1;
                let meta = book.lock().unwrap().begin_commit(CLASSIC, &member, generation, &offsets, seq);
                let list: Vec<(&str, P, i64, Option<&str>)> =
                    offsets.iter().map(|(p, o)| (TOPIC, *p, *o, Some(meta.as_str()))).collect();
                let now =
                    (std::mem::replace(&mut m.member_id, member), std::mem::replace(&mut m.generation, generation));
                let r = m.commit(&list).await;
                (m.member_id, m.generation) = now;
                let mut b = book.lock().unwrap();
                *b.stats.late_commits.entry(CLASSIC).or_default() += 1;
                b.end_commit(&meta, &r);
            }
            if !joined {
                positions.clear();
                match m.join().await {
                    Ok(r) if r.error_code == 0 => {}
                    Ok(r) => {
                        assert!(
                            not_acted(r.error_code)
                                || matches!(r.error_code, UNKNOWN_MEMBER_ID | REBALANCE_IN_PROGRESS),
                            "{name}: join answered {r:?}"
                        );
                        rt.sleep(Duration::from_millis(100)).await;
                        continue;
                    }
                    Err(_) => {
                        rt.sleep(Duration::from_millis(100)).await;
                        continue;
                    }
                }
                match m.sync().await {
                    Ok(r) if r.error_code == 0 => {
                        let a = set(m.assignment().get(TOPIC).cloned().unwrap_or_default());
                        book.lock().unwrap().synced(&name, &m.member_id, m.generation, a, rt.now());
                        joined = true;
                        last_hb = rt.now();
                    }
                    Ok(r) => {
                        assert!(
                            not_acted(r.error_code)
                                || matches!(
                                    r.error_code,
                                    UNKNOWN_MEMBER_ID | REBALANCE_IN_PROGRESS | ILLEGAL_GENERATION
                                ),
                            "{name}: sync answered {r:?}"
                        );
                        if r.error_code == UNKNOWN_MEMBER_ID {
                            book.lock().unwrap().unknown(CLASSIC, &m.member_id, rt.now());
                        }
                        rt.sleep(Duration::from_millis(100)).await;
                    }
                    Err(_) => rt.sleep(Duration::from_millis(100)).await,
                }
                continue;
            }
            let mine = set(m.assignment().get(TOPIC).cloned().unwrap_or_default());
            let missing: BTreeSet<P> = mine.iter().filter(|p| !positions.contains_key(p)).copied().collect();
            if !missing.is_empty() {
                let ps: Vec<P> = missing.iter().copied().collect();
                if let Ok(c) = m.committed(Some(&[(TOPIC, &ps)])).await
                    && let Some(s) = starts(&c, &missing)
                {
                    positions.extend(s);
                }
            }
            let mut rejoin = false;
            if rt.now() >= last_hb + Duration::from_millis(300) {
                let sent = rt.now();
                let r = m.heartbeat().await;
                trace(
                    &rt,
                    format!("{name} {} hb g{} -> {:?}", m.member_id, m.generation, r.as_ref().map(|r| r.error_code)),
                );
                last_hb = rt.now();
                match r {
                    Ok(r) if r.error_code == 0 => {
                        book.lock().unwrap().classic_alive(&name, &m.member_id, sent, rt.now())
                    }
                    Ok(r) if matches!(r.error_code, REBALANCE_IN_PROGRESS | ILLEGAL_GENERATION | UNKNOWN_MEMBER_ID) => {
                        if r.error_code == UNKNOWN_MEMBER_ID {
                            book.lock().unwrap().unknown(CLASSIC, &m.member_id, rt.now());
                        }
                        rejoin = true;
                    }
                    Ok(r) => assert!(not_acted(r.error_code), "{name}: heartbeat answered {r:?}"),
                    Err(_) => {}
                }
            }
            read_some(&rt, &mut reader, CLASSIC, &mut positions, &book).await;
            round += 1;
            let stalled = stall(&rt, steady, CLASSIC, Duration::from_millis(8_000), &book).await;
            // Eager rebalancing: Kafka's consumer commits before it gives its partitions up, and a member that
            // wakes from a stall commits before it learns what happened meanwhile.
            if (rejoin || stalled || round % 4 == 0) && !positions.is_empty() {
                seq += 1;
                let offsets = positions.clone();
                let meta = book.lock().unwrap().begin_commit(CLASSIC, &m.member_id, m.generation, &offsets, seq);
                let list: Vec<(&str, P, i64, Option<&str>)> =
                    offsets.iter().map(|(p, o)| (TOPIC, *p, *o, Some(meta.as_str()))).collect();
                let r = m.commit(&list).await;
                book.lock().unwrap().end_commit(&meta, &r);
            }
            if rejoin {
                book.lock().unwrap().stats.classic_rejoins += 1;
                joined = false;
                if rt.chance(1, 2) && !positions.is_empty() {
                    let due = rt.now() + Duration::from_millis(200 + rt.below(800));
                    late = Some((m.member_id.clone(), m.generation, positions.clone(), due));
                }
            } else if !steady && rt.chance(1, 150) {
                // The consumer closes, leaving the group, and starts again as a new member.
                book.lock().unwrap().leaving(CLASSIC, &m.member_id);
                let r = m.leave().await;
                trace(&rt, format!("{name} {} leaves: {:?}", m.member_id, r.map(|r| r.error_code)));
                m = classic_member(&rt);
                joined = false;
                rt.sleep(Duration::from_millis(rt.below(500))).await;
                continue;
            }
            rt.sleep(Duration::from_millis(50 + rt.below(100))).await;
        }
    }

    fn kip_member(rt: &SimRuntime, name: &str, book: &Shared) -> ConsumerMember<SimRuntime> {
        let mut m = ConsumerMember::new(rt.clone(), kafka_config(), KIP, &[TOPIC]);
        m.rebalance_timeout_ms = KIP_REBALANCE_MS;
        book.lock().unwrap().kip_names.insert(name.to_string(), m.member_id.clone());
        m
    }

    async fn kip_reader(rt: SimRuntime, name: String, steady: bool, book: Shared, stop: Arc<AtomicBool>) {
        let mut m = kip_member(&rt, &name, &book);
        let mut reader = testing::Client::connect(rt.clone(), kafka_config());
        let mut positions: BTreeMap<P, i64> = BTreeMap::new();
        let mut last_hb: Option<Instant> = None;
        let (mut seq, mut round) = (0u64, 0u64);
        // What the coordinator assigned it, and what it reads: that and what it keeps while it releases them.
        let assigned = |m: &ConsumerMember<SimRuntime>| set(m.assignment_by_id().values().flatten().copied());
        let held = |m: &ConsumerMember<SimRuntime>| {
            let mut h = assigned(m);
            h.extend(m.releasing.values().flatten().copied());
            h
        };
        let mut release_at: Option<Instant> = None;
        // A commit begun before a rebalance that arrives after it: epoch, offsets, when.
        let mut late: Option<(i32, BTreeMap<P, i64>, Instant)> = None;
        while !stop.load(Ordering::SeqCst) {
            if late.as_ref().is_some_and(|l| l.2 <= rt.now()) {
                let (epoch, offsets, _) = late.take().expect("due");
                seq += 1;
                let meta = book.lock().unwrap().begin_commit(KIP, &m.member_id, epoch, &offsets, seq);
                let list: Vec<(&str, P, i64, Option<&str>)> =
                    offsets.iter().map(|(p, o)| (TOPIC, *p, *o, Some(meta.as_str()))).collect();
                let r = m.commit_with_epoch(9, epoch, &list).await;
                let mut b = book.lock().unwrap();
                *b.stats.late_commits.entry(KIP).or_default() += 1;
                b.end_commit(&meta, &r);
            }
            if release_at.is_some_and(|t| t <= rt.now()) {
                // Its revocation callback: commit what it read of the partitions it keeps, then stop reading them;
                // the next heartbeat reports them released.
                release_at = None;
                let kept = set(m.releasing.values().flatten().copied());
                let offsets: BTreeMap<P, i64> =
                    positions.iter().filter(|(p, _)| kept.contains(p)).map(|(p, o)| (*p, *o)).collect();
                if !offsets.is_empty() && m.member_epoch > 0 {
                    seq += 1;
                    let meta = book.lock().unwrap().begin_commit(KIP, &m.member_id, m.member_epoch, &offsets, seq);
                    let list: Vec<(&str, P, i64, Option<&str>)> =
                        offsets.iter().map(|(p, o)| (TOPIC, *p, *o, Some(meta.as_str()))).collect();
                    let r = m.commit(9, &list).await;
                    book.lock().unwrap().end_commit(&meta, &r);
                }
                book.lock().unwrap().kip_release(&m.member_id, &kept);
                m.releasing.clear();
            }
            if last_hb.is_none_or(|t| rt.now() >= t + Duration::from_millis(200)) {
                let (epoch, before, before_by_id) = (m.member_epoch, assigned(&m), m.assignment_by_id().clone());
                let sent = rt.now();
                let r = m.heartbeat().await;
                trace(
                    &rt,
                    format!(
                        "{name} {} hb e{epoch} -> {:?}",
                        m.member_id,
                        r.as_ref().map(|r| (r.error_code, r.member_epoch, held(&m)))
                    ),
                );
                last_hb = Some(rt.now());
                let mut b = book.lock().unwrap();
                match r {
                    Ok(r) if r.error_code == 0 => {
                        let after = assigned(&m);
                        // Steady: nothing changed and nothing waits for its release, so no revocation's timer runs.
                        let steady_answer =
                            epoch > 0 && epoch == m.member_epoch && before == after && m.releasing.is_empty();
                        if epoch > 0 && !before.is_subset(&after) {
                            if !positions.is_empty() && rt.chance(1, 2) {
                                let due = rt.now() + Duration::from_millis(200 + rt.below(800));
                                late = Some((epoch, positions.clone(), due));
                            }
                            if rt.chance(2, 3) {
                                for (id, ps) in &before_by_id {
                                    let now = m.assignment_by_id().get(id).cloned().unwrap_or_default();
                                    let gone: Vec<P> = ps.iter().filter(|p| !now.contains(p)).copied().collect();
                                    let keep = m.releasing.entry(*id).or_default();
                                    keep.extend(gone);
                                    keep.sort();
                                    keep.dedup();
                                }
                                release_at.get_or_insert(rt.now() + Duration::from_millis(100 + rt.below(300)));
                            }
                        }
                        let after = held(&m);
                        b.kip_ok(&m.member_id, sent, rt.now(), after, steady_answer);
                    }
                    Ok(r) if matches!(r.error_code, FENCED_MEMBER_EPOCH | UNKNOWN_MEMBER_ID) => {
                        b.kip_dropped(&m.member_id, r.error_code, rt.now())
                    }
                    Ok(r) => assert!(not_acted(r.error_code), "{name}: heartbeat answered {r:?}"),
                    Err(_) => b.kip_lost(&m.member_id),
                }
            }
            let mine = held(&m);
            positions.retain(|p, _| mine.contains(p));
            let missing: BTreeSet<P> = mine.iter().filter(|p| !positions.contains_key(p)).copied().collect();
            if !missing.is_empty() {
                let ps: Vec<P> = missing.iter().copied().collect();
                if let Ok(c) = m.committed(Some(&[(TOPIC, &ps)])).await
                    && let Some(s) = starts(&c, &missing)
                {
                    positions.extend(s);
                }
            }
            read_some(&rt, &mut reader, KIP, &mut positions, &book).await;
            round += 1;
            let stalled = stall(&rt, steady, KIP, Duration::from_millis(3_000), &book).await;
            if (stalled || round % 4 == 0) && !positions.is_empty() && m.member_epoch > 0 {
                seq += 1;
                let offsets = positions.clone();
                let meta = book.lock().unwrap().begin_commit(KIP, &m.member_id, m.member_epoch, &offsets, seq);
                let list: Vec<(&str, P, i64, Option<&str>)> =
                    offsets.iter().map(|(p, o)| (TOPIC, *p, *o, Some(meta.as_str()))).collect();
                let r = m.commit(9, &list).await;
                trace(
                    &rt,
                    format!(
                        "{name} commit {meta} e{} -> {:?}",
                        m.member_epoch,
                        r.as_ref().map(|r| r
                            .topics
                            .iter()
                            .flat_map(|t| t.partitions.iter().map(|p| p.error_code))
                            .collect::<Vec<_>>())
                    ),
                );
                book.lock().unwrap().end_commit(&meta, &r);
            }
            if !steady && m.member_epoch > 0 && rt.chance(1, 150) {
                // The consumer closes, leaving the group, and starts again as a new member.
                book.lock().unwrap().leaving(KIP, &m.member_id);
                let r = m.leave(-1).await;
                trace(&rt, format!("{name} {} leaves: {:?}", m.member_id, r.map(|r| r.error_code)));
                m = kip_member(&rt, &name, &book);
                positions.clear();
                release_at = None;
                rt.sleep(Duration::from_millis(rt.below(500))).await;
                continue;
            }
            rt.sleep(Duration::from_millis(50 + rt.below(100))).await;
        }
    }

    async fn producer(rt: SimRuntime, book: Shared, stop: Arc<AtomicBool>) {
        let mut client = testing::Client::connect(rt.clone(), kafka_config());
        let mut seq = 0u64;
        while !stop.load(Ordering::SeqCst) {
            let p = rt.below(PARTITIONS as u64) as P;
            seq += 1;
            if client.produce(TOPIC, p, &[Bytes::from(format!("live-{seq}"))]).await.is_ok() {
                book.lock().unwrap().stats.produced += 1;
            }
            rt.sleep(TICK * (5 + rt.below(10) as u32)).await;
        }
    }

    /// Deletes the two groups and their offsets, which must be refused while a member is in them, and commits to a
    /// group without members and deletes it, checking (e) on what the coordinator answers.
    async fn admin(rt: SimRuntime, book: Shared, stop: Arc<AtomicBool>) {
        let mut admins = [
            (CLASSIC, ClassicMember::new(rt.clone(), kafka_config(), CLASSIC, &[TOPIC])),
            (KIP, ClassicMember::new(rt.clone(), kafka_config(), KIP, &[TOPIC])),
        ];
        let mut idle = ClassicMember::new(rt.clone(), kafka_config(), IDLE, &[TOPIC]);
        let mut seq = 0u64;
        while !stop.load(Ordering::SeqCst) {
            rt.sleep(Duration::from_millis(200 + rt.below(300))).await;
            let (group, a) = &mut admins[rt.below(2) as usize];
            let group: &'static str = group;
            match rt.below(5) {
                0 => {
                    let present = book.lock().unwrap().present_in(group);
                    let r = a.delete_group().await;
                    trace(&rt, format!("admin delete {group}: {r:?}"));
                    let Ok(code) = r else { continue };
                    let now = rt.now();
                    let mut b = book.lock().unwrap();
                    *b.stats.group_deletes.entry(code).or_default() += 1;
                    match code {
                        0 => {
                            let still = b.still_in(group, present, now);
                            assert!(still.is_empty(), "{group} was deleted with members in it: {still:?}");
                        }
                        NON_EMPTY_GROUP | GROUP_ID_NOT_FOUND | REQUEST_TIMED_OUT => {}
                        code => assert!(not_acted(code), "{group}: DeleteGroups answered {code}"),
                    }
                }
                1 => {
                    let present = book.lock().unwrap().present_in(group);
                    let all: Vec<P> = (0..PARTITIONS).collect();
                    let Ok((code, parts)) = a.offset_delete(&[(TOPIC, &all)]).await else { continue };
                    let now = rt.now();
                    let mut b = book.lock().unwrap();
                    *b.stats.offset_deletes.entry(code).or_default() += 1;
                    match code {
                        0 => {
                            for (_, p, c) in parts {
                                *b.stats.offset_deletes_by_partition.entry(c).or_default() += 1;
                                match c {
                                    0 => {
                                        let still = b.still_in(group, present.clone(), now);
                                        assert!(
                                            still.is_empty(),
                                            "{group}: offsets of {p} were deleted with members subscribed: {still:?}"
                                        );
                                    }
                                    GROUP_SUBSCRIBED_TO_TOPIC => {}
                                    c => panic!("{group}: OffsetDelete answered {c} for {p}"),
                                }
                            }
                        }
                        GROUP_ID_NOT_FOUND | REQUEST_TIMED_OUT => {}
                        code => assert!(not_acted(code), "{group}: OffsetDelete answered {code}"),
                    }
                }
                2 => {
                    // The group without members: a simple consumer's commit, then a deletion.
                    seq += 1;
                    let p = rt.below(PARTITIONS as u64) as P;
                    let meta = book.lock().unwrap().begin_commit(IDLE, "", -1, &[(p, seq as i64)].into(), seq);
                    let r = idle.commit(&[(TOPIC, p, seq as i64, Some(meta.as_str()))]).await;
                    book.lock().unwrap().end_commit(&meta, &r);
                    let accepted: BTreeSet<String> = {
                        let b = book.lock().unwrap();
                        b.commits
                            .iter()
                            .filter(|(_, c)| {
                                c.group == IDLE && c.partitions.values().all(|(_, _, o)| *o == Outcome::Accepted)
                            })
                            .map(|(m, _)| m.clone())
                            .collect()
                    };
                    if let Ok(code) = idle.delete_group().await {
                        match code {
                            0 => {
                                let mut b = book.lock().unwrap();
                                b.stats.idle_deletes += 1;
                                b.idle_gone.extend(accepted);
                            }
                            GROUP_ID_NOT_FOUND | REQUEST_TIMED_OUT => {}
                            code => assert!(not_acted(code), "{IDLE}: DeleteGroups answered {code}"),
                        }
                    }
                }
                3 => {
                    if let Ok(c) = idle.committed(None).await {
                        book.lock().unwrap().check_committed(IDLE, &c);
                    }
                }
                _ => {
                    if let Ok(c) = a.committed(None).await {
                        book.lock().unwrap().check_committed(group, &c);
                    }
                }
            }
        }
    }

    struct World {
        rt: SimRuntime,
        hosts: BTreeMap<NodeId, SimRuntime>,
        cfgs: BTreeMap<NodeId, NodeConfig>,
        running: BTreeMap<NodeId, Option<(Node<SimRuntime>, NodeHandle)>>,
        down_until: BTreeMap<NodeId, Instant>,
        crashes: u64,
        coordinator_crashes: u64,
        handovers: u64,
    }

    impl World {
        async fn new(rt: SimRuntime) -> World {
            rt.net().verify_peers(true);
            let log = LogConfig { segment_bytes: 300 + rt.below(3_000), index_interval_bytes: 64 };
            let mut w = World {
                hosts: (1..=NODES)
                    .map(|id| (id, rt.node(&format!("n{id}")).with_identity(Some(PeerIdentity::Node(id)))))
                    .collect(),
                cfgs: (1..=NODES).map(|id| (id, node_config(id, log))).collect(),
                running: BTreeMap::new(),
                down_until: BTreeMap::new(),
                crashes: 0,
                coordinator_crashes: 0,
                handovers: 0,
                rt,
            };
            for id in 1..=NODES {
                w.start(id).await;
            }
            w
        }

        async fn start(&mut self, id: NodeId) {
            let node = Node::start(self.hosts[&id].clone(), self.cfgs[&id].clone(), |_| Nothing)
                .await
                .unwrap_or_else(|e| panic!("node {id} cannot start from its disk: {e}"));
            let handle = node.handle();
            self.running.insert(id, Some((node, handle)));
        }

        fn down_for_a_while(&mut self, id: NodeId) {
            let down = TICK * (5 + self.rt.below(60) as u32);
            self.down_until.insert(id, self.rt.now() + down);
        }

        async fn crash(&mut self, id: NodeId, mid_write: bool) {
            let Some(Some((node, handle))) = self.running.insert(id, None) else { return };
            let host = self.hosts[&id].clone();
            if mid_write {
                host.disk().arm_power_loss(self.rt.below(6));
                host.sleep(TICK * 3).await;
            }
            handle.stop();
            let _ = node.join().await; // an error is the power loss itself
            host.crash();
            self.crashes += 1;
            trace(&self.rt, format!("crash n{id} mid_write {mid_write}"));
            self.down_for_a_while(id);
        }

        /// The coordinator group's leader hands its groups to another voter and stops, as for a restart.
        async fn hand_over(&mut self, id: NodeId) {
            let Some(Some((node, handle))) = self.running.insert(id, None) else { return };
            handle.leave(Duration::from_secs(2));
            let _ = node.join().await;
            trace(&self.rt, format!("handed over n{id}"));
            self.handovers += 1;
            self.down_for_a_while(id);
        }

        /// The running node that leads the coordinator group, if one does.
        fn coordinator(&self) -> Option<NodeId> {
            self.running.iter().find_map(|(id, r)| {
                let (_, h) = r.as_ref()?;
                h.status(COORDINATOR_GROUP).is_some_and(|s| s.role == lotse_raft::Role::Leader).then_some(*id)
            })
        }
    }

    /// Whether the classic members sit in one generation, heartbeating since `since`, with every partition once and
    /// two each.
    fn classic_settled(b: &Book, since: Instant) -> bool {
        let places: Vec<&Place> = b.classic.values().collect();
        places.len() == 3
            && places.iter().all(|p| p.generation == places[0].generation && p.ok_at.is_some_and(|t| t > since))
            && whole(places.iter().map(|p| &p.assignment))
    }

    /// Whether every KIP-848 member holds two partitions by an answer since `since`, none twice.
    fn kip_settled(b: &Book, since: Instant) -> bool {
        let held: Vec<&BTreeSet<P>> = b
            .kip_names
            .values()
            .filter_map(|id| b.kip.get(id))
            .filter(|h| h.certain && h.at.is_some_and(|t| t > since))
            .filter_map(|h| h.held.as_ref().map(|(s, _)| s))
            .collect();
        held.len() == 3 && whole(held.into_iter())
    }

    fn whole<'a>(sets: impl Iterator<Item = &'a BTreeSet<P>>) -> bool {
        let mut all = Vec::new();
        for s in sets {
            if s.len() != 2 {
                return false;
            }
            all.extend(s.iter().copied());
        }
        all.sort();
        all == (0..PARTITIONS).collect::<Vec<P>>()
    }

    /// Whether `group` read every record of `log` up to its marker.
    fn read_all(b: &Book, group: &'static str, log: &BTreeMap<P, BTreeMap<i64, String>>) -> bool {
        log.iter().all(|(p, records)| {
            let read = b.reads.get(&(group, *p));
            records.keys().all(|o| read.is_some_and(|r| r.contains_key(o)))
        })
    }

    async fn run(rt: SimRuntime) {
        let mut w = World::new(rt.clone()).await;
        rt.sleep(TICK * 100).await;
        let root = Client::new(
            rt.node("admin-native"),
            ClientConfig {
                retry_for: Duration::from_secs(20),
                credentials: Some(Credentials::Scram { user: "alice".into(), password: "alice-pw".into() }),
                ..ClientConfig::new((1..=NODES).map(|i| format!("n{i}:9000")).collect())
            },
        );
        cluster_version_is(&rt, &root, lotse_proto::cluster_version::of(0, 5)).await;
        root.create_stream(TOPIC, PARTITIONS as u32, 3).await.expect("orders is created");
        let mut checker = testing::Client::connect(
            rt.node("checker"),
            testing::Config { retry_for: Duration::from_secs(20), ..kafka_config() },
        );
        for p in 0..PARTITIONS {
            for i in 0..4 {
                checker.produce(TOPIC, p, &[Bytes::from(format!("first-{p}-{i}"))]).await.unwrap_or_else(|e| {
                    panic!("{TOPIC} {p} takes data before the faults: {e}");
                });
            }
        }

        let book = Shared::default();
        let stop = Arc::new(AtomicBool::new(false));
        let mut members = Vec::new();
        for i in 1..=3 {
            let name = format!("c{i}");
            members.push(rt.spawn(classic_reader(rt.node(&name), name, i == 1, book.clone(), stop.clone())));
            let name = format!("k{i}");
            members.push(rt.spawn(kip_reader(rt.node(&name), name, i == 1, book.clone(), stop.clone())));
        }
        // Both groups formed before the faults begin.
        let begun = rt.now();
        for _ in 0..3_000 {
            {
                let b = book.lock().unwrap();
                if classic_settled(&b, begun) && kip_settled(&b, begun) {
                    break;
                }
            }
            rt.sleep(TICK * 2).await;
        }
        {
            let b = book.lock().unwrap();
            assert!(classic_settled(&b, begun) && kip_settled(&b, begun), "the groups form: {b:?}");
        }

        let quiet = Arc::new(AtomicBool::new(false));
        let others = vec![
            rt.spawn(producer(rt.node("producer"), book.clone(), quiet.clone())),
            rt.spawn(admin(rt.node("admin"), book.clone(), quiet.clone())),
        ];
        let mut hosts: Vec<String> = (1..=NODES).map(|i| format!("n{i}")).collect();
        hosts.extend(["c1", "c2", "c3", "k1", "k2", "k3", "producer", "admin"].map(String::from));
        let (mut cuts, end) = (0u64, rt.now() + Duration::from_secs(10));
        let mut partition_until = None;
        while rt.now() < end {
            rt.sleep(TICK * 2).await;
            let back: Vec<NodeId> = w.down_until.iter().filter(|(_, t)| **t <= rt.now()).map(|(id, _)| *id).collect();
            for id in back {
                w.down_until.remove(&id);
                w.start(id).await;
            }
            if partition_until.is_none() && rt.chance(1, 30) {
                let a = &hosts[rt.below(hosts.len() as u64) as usize];
                let b = &hosts[rt.below(hosts.len() as u64) as usize];
                if a != b {
                    rt.net().block(a, b);
                    cuts += 1;
                    partition_until = Some(rt.now() + TICK * (10 + rt.below(80) as u32));
                }
            }
            if partition_until.is_some_and(|t| t <= rt.now()) {
                rt.net().heal();
                partition_until = None;
            }
            // At most one of three down at once: a crash, in half of them the coordinator's leader, or the
            // coordinator's leader handing over.
            let down = w.running.values().filter(|r| r.is_none()).count();
            if down == 0 && rt.chance(1, 40) {
                let coordinator = w.coordinator();
                if let Some(c) = coordinator
                    && rt.chance(1, 3)
                {
                    w.hand_over(c).await;
                } else {
                    let leader = if rt.chance(1, 2) { coordinator } else { None };
                    if leader.is_some() {
                        w.coordinator_crashes += 1;
                    }
                    let id = leader.unwrap_or_else(|| 1 + rt.below(NODES));
                    let mid_write = rt.chance(1, 2);
                    w.crash(id, mid_write).await;
                }
            }
        }

        quiet.store(true, Ordering::SeqCst);
        trace(&rt, "faults end");
        for t in others {
            t.await;
        }
        rt.net().heal();
        for id in std::mem::take(&mut w.down_until).into_keys() {
            w.start(id).await;
        }
        let healed = rt.now();
        trace(&rt, "healed");

        // A marker in every partition: the log up to it is what every group must read.
        let mut markers = BTreeMap::new();
        for p in 0..PARTITIONS {
            for attempt in 0..20 {
                match checker.produce(TOPIC, p, &[Bytes::from(format!("marker-{p}-{attempt}"))]).await {
                    Ok(offset) => {
                        markers.insert(p, offset);
                        break;
                    }
                    Err(e) if e.maybe_written() || matches!(e, KafkaError::GaveUp { .. }) => {}
                    Err(e) => panic!("{TOPIC} {p}: the marker is refused after healing: {e}"),
                }
            }
            assert!(markers.contains_key(&p), "{TOPIC} {p}: no produce settled after healing");
        }
        let mut log: BTreeMap<P, BTreeMap<i64, String>> = BTreeMap::new();
        for (p, marker) in &markers {
            let mut position = 0;
            while position <= *marker {
                let f = checker.fetch_raw(TOPIC, *p, position).await.unwrap_or_else(|e| panic!("{p} reads: {e}"));
                for batch in kafka_batches(&f.records) {
                    for r in batch.records.iter().filter(|r| r.offset >= position && r.offset <= *marker) {
                        let value = String::from_utf8(r.value.clone().unwrap_or_default()).expect("values are text");
                        log.entry(*p).or_default().insert(r.offset, value);
                    }
                    position = position.max(batch.next_offset());
                }
            }
        }

        // (d): each group settles and reads everything up to the markers.
        let deadline = rt.now() + Duration::from_secs(120);
        loop {
            {
                let b = book.lock().unwrap();
                let done = classic_settled(&b, healed)
                    && kip_settled(&b, healed)
                    && read_all(&b, CLASSIC, &log)
                    && read_all(&b, KIP, &log);
                if done {
                    break;
                }
                assert!(
                    rt.now() < deadline,
                    "(d) the groups settle and read everything: classic settled {}, kip settled {}, classic read all \
                     {}, kip read all {}; {:?}",
                    classic_settled(&b, healed),
                    kip_settled(&b, healed),
                    read_all(&b, CLASSIC, &log),
                    read_all(&b, KIP, &log),
                    b.classic,
                );
            }
            rt.sleep(TICK * 10).await;
        }
        trace(&rt, "settled");
        stop.store(true, Ordering::SeqCst);
        for t in members {
            t.await;
        }

        // What was read is what the partitions hold, and the offsets the coordinator keeps pass (e).
        {
            let b = book.lock().unwrap();
            for ((group, p), read) in &b.reads {
                for (o, v) in read.range(..=markers[p]) {
                    assert_eq!(
                        log[p].get(o),
                        Some(v),
                        "{group} read {v} at {p} {o}, which the partition does not hold"
                    );
                }
            }
        }
        for group in [CLASSIC, KIP, IDLE] {
            let mut m = ClassicMember::new(
                rt.node("final"),
                testing::Config { retry_for: Duration::from_secs(20), ..kafka_config() },
                group,
                &[TOPIC],
            );
            let c = m.committed(None).await.unwrap_or_else(|e| panic!("{group}'s offsets are read: {e}"));
            assert_eq!(c.error_code, 0, "{group}: {c:?}");
            book.lock().unwrap().check_committed(group, &c);
        }
        {
            let b = book.lock().unwrap();
            let accepted = |kind| b.stats.commits.get(&(kind, "accepted")).copied().unwrap_or(0);
            assert!(accepted("classic") > 0 && accepted("kip") > 0, "no commit was accepted: {:?}", b.stats);
            if std::env::var_os("LOTSE_SIM_STATS").is_some() {
                eprintln!(
                    "kafka groups sim: crashes {} (coordinator {}), handovers {}, cuts {cuts}, newest generation {}, \
                     {:?}",
                    w.crashes, w.coordinator_crashes, w.handovers, b.newest_generation, b.stats
                );
            }
        }
        drop(root);
        drop(checker);
        for (node, handle) in std::mem::take(&mut w.running).into_values().flatten() {
            handle.stop();
            let _ = node.join().await;
        }
    }

    #[test]
    fn kafka_groups_keep_kafka_s_guarantees_under_faults() {
        check_seeds(10, |seed| Sim::new(seed).run(run));
    }
}

// Kafka transactions, part 3 (ADR 0155): `InitProducerId` with a transactional id, served by the native transaction
// coordinator on the coordinator group's leader.

const INVALID_PRODUCER_EPOCH: i16 = 47;
const INVALID_TRANSACTION_TIMEOUT: i16 = 50;
const CONCURRENT_TRANSACTIONS: i16 = 51;
const PRODUCER_FENCED: i16 = 90;

/// Kafka's `InitProducerId` at `version` for `transactional_id`, with `timeout_ms` and the id and epoch the client
/// holds (-1 for none), as the client of that version writes it.
async fn init_txn(
    conn: &SimConn,
    correlation_id: i32,
    version: i16,
    transactional_id: &str,
    timeout_ms: i32,
    held: (i64, i16),
) -> InitProducerIdResponse {
    let req = InitProducerIdRequest {
        transactional_id: Some(transactional_id.to_string()),
        transaction_timeout_ms: timeout_ms,
        producer_id: held.0,
        producer_epoch: held.1,
        ..Default::default()
    };
    send(conn, 22, version, correlation_id, 2, &req).await;
    answer(conn, correlation_id, version, version >= 2).await
}

/// One node for the default tenant with stream `orders`, at cluster version 0.5, and a native client as alice.
async fn with_orders_at_0_5(rt: &SimRuntime) -> (Node<SimRuntime>, Client<SimRuntime>) {
    let (node, root) = with_orders(rt).await;
    kafka_groups_on(rt, &root).await;
    (node, root)
}

#[test]
fn init_producer_id_with_a_transactional_id_answers_an_id_and_epoch_0() {
    lotse_sim::check_few_seeds(2, |seed| {
        Sim::new(seed).run(|rt| async move {
            let (node, _root) = with_orders_at_0_5(&rt).await;
            let conn = kafka_as(&rt, "c1", KAFKA_ADDR, "alice", "alice-pw").await;
            let mut ids = Vec::new();
            for version in 0..=5 {
                let r =
                    init_txn(&conn, 10 + i32::from(version), version, &format!("tx-{version}"), 60_000, (-1, -1)).await;
                assert_eq!(r.error_code, 0, "version {version}: {r:?}");
                assert!(r.producer_id > 0, "version {version}: {r:?}");
                assert_eq!(r.producer_epoch, 0, "version {version}");
                ids.push(r.producer_id);
            }
            ids.dedup();
            assert_eq!(ids.len(), 6, "a producer id per transactional id: {ids:?}");
            stop(node).await;
        })
    });
}

#[test]
fn a_second_init_bumps_the_epoch() {
    lotse_sim::check_few_seeds(2, |seed| {
        Sim::new(seed).run(|rt| async move {
            let (node, _root) = with_orders_at_0_5(&rt).await;
            let conn = kafka_as(&rt, "c1", KAFKA_ADDR, "alice", "alice-pw").await;
            let first = init_txn(&conn, 1, 4, "tx", 60_000, (-1, -1)).await;
            assert_eq!(first.error_code, 0, "{first:?}");
            // A new instance with the same transactional id fences the first one.
            let second = init_txn(&conn, 2, 4, "tx", 60_000, (-1, -1)).await;
            assert_eq!((second.error_code, second.producer_id, second.producer_epoch), (0, first.producer_id, 1));
            // The same producer going on after an error (KIP-360): raised again; asked again because the answer was
            // lost: the same answer.
            let bumped = init_txn(&conn, 3, 4, "tx", 60_000, (first.producer_id, 1)).await;
            assert_eq!((bumped.error_code, bumped.producer_id, bumped.producer_epoch), (0, first.producer_id, 2));
            let again = init_txn(&conn, 4, 4, "tx", 60_000, (first.producer_id, 1)).await;
            assert_eq!((again.error_code, again.producer_id, again.producer_epoch), (0, first.producer_id, 2));
            // The first instance's epoch is fenced: PRODUCER_FENCED from version 4, INVALID_PRODUCER_EPOCH before.
            let fenced = init_txn(&conn, 5, 4, "tx", 60_000, (first.producer_id, 0)).await;
            assert_eq!(fenced.error_code, PRODUCER_FENCED, "{fenced:?}");
            let fenced = init_txn(&conn, 6, 3, "tx", 60_000, (first.producer_id, 0)).await;
            assert_eq!(fenced.error_code, INVALID_PRODUCER_EPOCH, "{fenced:?}");
            assert_eq!((fenced.producer_id, fenced.producer_epoch), (-1, -1));
            // Another producer id altogether.
            let other = init_txn(&conn, 7, 5, "tx", 60_000, (first.producer_id + 1000, 2)).await;
            assert_eq!(other.error_code, PRODUCER_FENCED, "{other:?}");
            stop(node).await;
        })
    });
}

/// Whether the audit log holds a denial of `action` on `resource` in the default tenant by `who`, waiting for it.
async fn denied_in_audit(rt: &SimRuntime, root: &Client<SimRuntime>, who: &str, action: &str, resource: &str) -> bool {
    for _ in 0..300 {
        let log = audit_log(root).await;
        if log.iter().any(|r| {
            r.kind == "denied"
                && r.principal == who
                && r.action == action
                && r.resource == resource
                && r.tenant == lotse_server::DEFAULT_TENANT
        }) {
            return true;
        }
        rt.sleep(TICK * 10).await;
    }
    false
}

#[test]
fn init_producer_id_needs_write_on_the_transactional_id() {
    lotse_sim::check_few_seeds(2, |seed| {
        Sim::new(seed).run(|rt| async move {
            let (node, root) = with_orders_at_0_5(&rt).await;
            root.alter_role_bindings(vec![user_binding("bob", role::VIEWER, lotse_server::DEFAULT_TENANT)], Vec::new())
                .await
                .unwrap();
            rt.sleep(TICK * 20).await;
            let bob = kafka_as(&rt, "c1", KAFKA_ADDR, "bob", "bob-pw").await;
            // A viewer may find the coordinator of the id, which asks only for DESCRIBE (ADR 0154) ...
            let found = find_coordinator(&bob, 1, 4, 1, &["tx"]).await;
            assert_eq!(found[0].1, 0, "{found:?}");
            // ... but initialising needs WRITE on it, which only the producer role grants.
            let r = init_txn(&bob, 2, 4, "tx", 60_000, (-1, -1)).await;
            assert_eq!(r.error_code, TRANSACTIONAL_ID_AUTHORIZATION_FAILED, "{r:?}");
            assert_eq!((r.producer_id, r.producer_epoch), (-1, -1));
            assert!(denied_in_audit(&rt, &root, "user:bob", "InitProducer", "tx").await, "the refusal is audited");
            stop(node).await;
        })
    });
}

#[test]
fn a_producer_binding_on_a_prefix_covers_transactional_ids_under_it() {
    lotse_sim::check_few_seeds(2, |seed| {
        Sim::new(seed).run(|rt| async move {
            let (node, root) = with_orders_at_0_5(&rt).await;
            let bind = |who: &str, role: u8| RoleBindingData {
                prefix: "orders".into(),
                ..user_binding(who, role, lotse_server::DEFAULT_TENANT)
            };
            root.alter_role_bindings(vec![bind("carol", role::PRODUCER), bind("dave", role::CONSUMER)], Vec::new())
                .await
                .unwrap();
            rt.sleep(TICK * 20).await;
            let carol = kafka_as(&rt, "c1", KAFKA_ADDR, "carol", "carol-pw").await;
            let r = init_txn(&carol, 1, 4, "orders-tx", 60_000, (-1, -1)).await;
            assert_eq!(r.error_code, 0, "the producer role on prefix orders covers orders-tx: {r:?}");
            let r = init_txn(&carol, 2, 4, "other-tx", 60_000, (-1, -1)).await;
            assert_eq!(r.error_code, TRANSACTIONAL_ID_AUTHORIZATION_FAILED, "outside the prefix: {r:?}");
            let dave = kafka_as(&rt, "c2", KAFKA_ADDR, "dave", "dave-pw").await;
            let r = init_txn(&dave, 1, 4, "orders-tx", 60_000, (-1, -1)).await;
            assert_eq!(r.error_code, TRANSACTIONAL_ID_AUTHORIZATION_FAILED, "a consumer may not write: {r:?}");
            stop(node).await;
        })
    });
}

#[test]
fn an_empty_transactional_id_is_invalid_request() {
    lotse_sim::check_few_seeds(2, |seed| {
        Sim::new(seed).run(|rt| async move {
            let (node, root) = with_orders_at_0_5(&rt).await;
            let before = node.handle().status(COORDINATOR_GROUP).unwrap();
            let alice = kafka_as(&rt, "c1", KAFKA_ADDR, "alice", "alice-pw").await;
            let r = init_txn(&alice, 1, 4, "", 60_000, (-1, -1)).await;
            assert_eq!(r.error_code, INVALID_REQUEST, "{r:?}");
            // The id and epoch held: both -1, or neither.
            for (i, held) in [(5, -1), (-1, 0)].into_iter().enumerate() {
                let r = init_txn(&alice, 2 + i as i32, 4, "tx", 60_000, held).await;
                assert_eq!(r.error_code, INVALID_REQUEST, "{held:?}: {r:?}");
            }
            // The right is checked first, as Kafka's broker authorizes before its coordinator looks at the id.
            let dave = kafka_as(&rt, "c2", KAFKA_ADDR, "dave", "dave-pw").await;
            let r = init_txn(&dave, 1, 4, "", 60_000, (-1, -1)).await;
            assert_eq!(r.error_code, TRANSACTIONAL_ID_AUTHORIZATION_FAILED, "{r:?}");
            rt.sleep(TICK * 20).await;
            let after = node.handle().status(COORDINATOR_GROUP).unwrap();
            assert_eq!(after.commit, before.commit, "nothing was written");
            drop(root);
            stop(node).await;
        })
    });
}

#[test]
fn a_transaction_timeout_above_900000_ms_is_refused() {
    lotse_sim::check_few_seeds(2, |seed| {
        Sim::new(seed).run(|rt| async move {
            let (node, _root) = with_orders_at_0_5(&rt).await;
            let conn = kafka_as(&rt, "c1", KAFKA_ADDR, "alice", "alice-pw").await;
            for (i, timeout) in [900_001, i32::MAX, 0, -1].into_iter().enumerate() {
                let r = init_txn(&conn, 1 + i as i32, 4, "tx", timeout, (-1, -1)).await;
                assert_eq!(r.error_code, INVALID_TRANSACTION_TIMEOUT, "{timeout} ms: {r:?}");
            }
            let r = init_txn(&conn, 10, 4, "tx", 900_000, (-1, -1)).await;
            assert_eq!(r.error_code, 0, "Kafka's transaction.max.timeout.ms itself: {r:?}");
            stop(node).await;
        })
    });
}

#[test]
fn init_on_a_node_that_is_not_the_coordinator_answers_not_coordinator() {
    lotse_sim::check_few_seeds(2, |seed| {
        Sim::new(seed).run(|rt| async move {
            let nodes = cluster(&rt, |_| Default::default()).await;
            let root = cluster_admin(&rt);
            kafka_groups_on(&rt, &root).await;
            let all: Vec<NodeId> = (1..=NODES).collect();
            let (leader, _) = loop {
                if let Some(l) = leader_of(&nodes, &all, COORDINATOR_GROUP) {
                    break l;
                }
                rt.sleep(TICK * 10).await;
            };
            let other = (1..=NODES).find(|n| *n != leader).unwrap();
            let conn = kafka_as(&rt, "c1", &format!("n{other}:9092"), "alice", "alice-pw").await;
            let r = init_txn(&conn, 1, 4, "tx", 60_000, (-1, -1)).await;
            assert_eq!(r.error_code, NOT_COORDINATOR, "node {other}, coordinator {leader}: {r:?}");
            let conn = kafka_as(&rt, "c2", &format!("n{leader}:9092"), "alice", "alice-pw").await;
            let r = init_txn(&conn, 1, 4, "tx", 60_000, (-1, -1)).await;
            assert_eq!(r.error_code, 0, "the coordinator answers: {r:?}");
            stop_all(nodes).await;
        })
    });
}

#[test]
fn init_with_an_open_transaction_aborts_it_and_answers_concurrent_transactions() {
    lotse_sim::check_few_seeds(2, |seed| {
        Sim::new(seed).run(|rt| async move {
            let (node, root) = with_orders_at_0_5(&rt).await;
            // A native producer leaves a transaction open.
            let txn_client = Client::new(
                rt.node("txn"),
                ClientConfig {
                    retry_for: Duration::from_secs(10),
                    credentials: Some(Credentials::Scram { user: "alice".into(), password: "alice-pw".into() }),
                    transactional_id: Some("tx".into()),
                    ..ClientConfig::new(vec!["n1:9000".into()])
                },
            );
            let mut txn = txn_client.begin_transaction().await.unwrap();
            txn.produce("orders", 0, native_batch(&[(1000, None, b"zombie")])).await.unwrap();
            let conn = kafka_as(&rt, "c1", KAFKA_ADDR, "alice", "alice-pw").await;
            let r = init_txn(&conn, 1, 4, "tx", 60_000, (-1, -1)).await;
            assert_eq!(r.error_code, CONCURRENT_TRANSACTIONS, "the open transaction is aborted first: {r:?}");
            // The client asks again once the abort is done, and gets the epoch raised a second time.
            let mut got = None;
            for i in 0..100 {
                let r = init_txn(&conn, 10 + i, 4, "tx", 60_000, (-1, -1)).await;
                if r.error_code == 0 {
                    got = Some(r);
                    break;
                }
                assert_eq!(r.error_code, CONCURRENT_TRANSACTIONS, "{r:?}");
                rt.sleep(TICK * 5).await;
            }
            let got = got.expect("the abort completes");
            assert_eq!(got.producer_epoch, 2, "raised by the abort and by the init: {got:?}");
            // The old instance is fenced and its record never becomes readable.
            assert!(txn.commit().await.is_err(), "the native producer was fenced");
            let (committed, _) = consume(&conn, 200..260, 12, "orders", 1, 1 << 20).await;
            assert!(committed.is_empty(), "{:?}", values(&committed));
            drop(root);
            stop(node).await;
        })
    });
}

#[test]
fn kafka_transactions_while_0_4_is_in_force_are_refused_and_nothing_is_written() {
    lotse_sim::check_few_seeds(2, |seed| {
        Sim::new(seed).run(|rt| async move {
            use lotse_proto::cluster_version::of;
            let old = lotse_server::version::Versions { release: "0.4.2".into(), oldest: of(0, 3), newest: of(0, 4) };
            let host = rt.node("n1").with_identity(Some(PeerIdentity::Node(1)));
            let node = node_at(&rt, &host, old).await;
            let root = native(&rt, "admin", "alice", "alice-pw", lotse_server::DEFAULT_TENANT);
            cluster_version_is(&rt, &root, of(0, 4)).await;
            rt.sleep(TICK * 20).await;
            let before = node.handle().status(COORDINATOR_GROUP).unwrap();
            let conn = kafka_as(&rt, "c1", KAFKA_ADDR, "alice", "alice-pw").await;
            for version in 0..=5 {
                let r = init_txn(&conn, 1 + i32::from(version), version, "tx", 60_000, (-1, -1)).await;
                assert_eq!(r.error_code, UNSUPPORTED_VERSION, "version {version}: {r:?}");
            }
            rt.sleep(TICK * 50).await;
            let after = node.handle().status(COORDINATOR_GROUP).unwrap();
            assert_eq!((after.commit, after.applied), (before.commit, before.applied), "nothing was written");
            stop(node).await;
        })
    });
}

#[test]
fn a_kafka_epoch_never_exceeds_32767() {
    lotse_sim::check_few_seeds(1, |seed| {
        Sim::new(seed).run(|rt| async move {
            use lotse_proto::{ApiKey, ErrorCode, InitProducerRequest, Request, Response};
            let (node, _root) = with_orders_at_0_5(&rt).await;
            // A native producer of transactional id tx, started again until its epoch is 40,000.
            let client = rt.node("c0").with_identity(Some(PeerIdentity::Principal("alice".into())));
            let native_conn = client.connect("n1:9000", Link::Client).await.unwrap();
            let init = Request::InitProducer(InitProducerRequest {
                txn_id: Some("tx".into()),
                tenant: lotse_server::DEFAULT_TENANT.into(),
                txn_timeout_ms: 60_000,
            });
            let mut held = (0, 0);
            for i in 0..=40_000u32 {
                native_conn.send(lotse_proto::encode_request(i, &init)).await.unwrap();
                let frame = native_conn.recv().await.unwrap().unwrap();
                let Response::InitProducer(r) = lotse_proto::decode_response(frame, ApiKey::INIT_PRODUCER).unwrap().1
                else {
                    panic!()
                };
                assert_eq!(r.error, ErrorCode::NONE, "{r:?}");
                held = (r.producer_id, r.producer_epoch);
            }
            assert_eq!(held.1, 40_000);
            // A Kafka producer of the same transactional id gets a new id at epoch 0, never an epoch Kafka cannot
            // write.
            let conn = kafka_as(&rt, "c1", KAFKA_ADDR, "alice", "alice-pw").await;
            let r = init_txn(&conn, 1, 4, "tx", 60_000, (-1, -1)).await;
            assert_eq!(r.error_code, 0, "{r:?}");
            assert_ne!(r.producer_id as u64, held.0, "a new producer id");
            assert_eq!(r.producer_epoch, 0);
            stop(node).await;
        })
    });
}

// Kafka transactions of version 1 (ADR 0155): `AddPartitionsToTxn` and `EndTxn`, the epoch kept from one transaction
// to the next, and the partitions' same-epoch markers numbered by the coordinator's decisions.

const CLUSTER_AUTHORIZATION_FAILED: i16 = 31;
const INVALID_TXN_STATE: i16 = 48;
const INVALID_PRODUCER_ID_MAPPING: i16 = 49;
const OPERATION_NOT_ATTEMPTED: i16 = 55;

/// A transactional producer of Kafka's version 1 for `transactional_id`, signed in as alice, that knows the Kafka
/// listeners of `n` nodes.
async fn txn_producer(
    rt: &SimRuntime,
    host: &str,
    transactional_id: &str,
    n: NodeId,
) -> testing::TxnProducer<SimRuntime> {
    txn_producer_of(rt, host, transactional_id, n, testing::TxnVersion::V1).await
}

/// A transactional producer of Kafka's transaction version `version`, as [`txn_producer`].
async fn txn_producer_of(
    rt: &SimRuntime,
    host: &str,
    transactional_id: &str,
    n: NodeId,
    version: testing::TxnVersion,
) -> testing::TxnProducer<SimRuntime> {
    let mut config = testing::Config::new((1..=n).map(|i| format!("n{i}:9092")).collect(), "alice", "alice-pw");
    config.retry_for = Duration::from_secs(10);
    let client = testing::Client::connect(rt.node(host), config);
    testing::TxnProducer::init(client, transactional_id, 60_000, version).await.expect("initialised")
}

/// Kafka's `AddPartitionsToTxn` at `version` from a client: below version 4 the one transaction's fields, from 4 the
/// list of transactions, as Kafka's request of that version holds them.
async fn add_partitions(
    conn: &SimConn,
    correlation_id: i32,
    version: i16,
    transactional_id: &str,
    producer: (i64, i16),
    topics: &[(&str, &[i32])],
) -> lotse_kafka::messages::AddPartitionsToTxnResponse {
    use lotse_kafka::messages::add_partitions_to_txn_request::{
        AddPartitionsToTxnTopic, AddPartitionsToTxnTransaction,
    };
    let topics: Vec<AddPartitionsToTxnTopic> = topics
        .iter()
        .map(|(name, partitions)| AddPartitionsToTxnTopic {
            name: name.to_string(),
            partitions: partitions.to_vec(),
            ..Default::default()
        })
        .collect();
    let req = if version >= 4 {
        lotse_kafka::messages::AddPartitionsToTxnRequest {
            transactions: vec![AddPartitionsToTxnTransaction {
                transactional_id: transactional_id.into(),
                producer_id: producer.0,
                producer_epoch: producer.1,
                verify_only: false,
                topics,
                ..Default::default()
            }],
            ..Default::default()
        }
    } else {
        lotse_kafka::messages::AddPartitionsToTxnRequest {
            v3_and_below_transactional_id: transactional_id.into(),
            v3_and_below_producer_id: producer.0,
            v3_and_below_producer_epoch: producer.1,
            v3_and_below_topics: topics,
            ..Default::default()
        }
    };
    send(conn, 24, version, correlation_id, 3, &req).await;
    answer(conn, correlation_id, version, version >= 3).await
}

/// Each partition's code of a version 0 to 3 answer, `(topic, partition, code)` sorted.
fn add_codes(r: &lotse_kafka::messages::AddPartitionsToTxnResponse) -> Vec<(String, i32, i16)> {
    let mut out: Vec<(String, i32, i16)> = r
        .results_by_topic_v3_and_below
        .iter()
        .flat_map(|t| {
            t.results_by_partition.iter().map(|p| (t.name.clone(), p.partition_index, p.partition_error_code))
        })
        .collect();
    out.sort();
    out
}

/// Kafka's `EndTxn` at `version`.
async fn end_txn(
    conn: &SimConn,
    correlation_id: i32,
    version: i16,
    transactional_id: &str,
    producer: (i64, i16),
    committed: bool,
) -> lotse_kafka::messages::EndTxnResponse {
    let req = lotse_kafka::messages::EndTxnRequest {
        transactional_id: transactional_id.into(),
        producer_id: producer.0,
        producer_epoch: producer.1,
        committed,
        ..Default::default()
    };
    send(conn, 26, version, correlation_id, 3, &req).await;
    answer(conn, correlation_id, version, version >= 3).await
}

/// An `InitProducerId` for `transactional_id` asked again while it answers `CONCURRENT_TRANSACTIONS`.
async fn init_txn_settled(rt: &SimRuntime, conn: &SimConn, ids: i32, transactional_id: &str) -> (i64, i16) {
    for i in 0..200 {
        let r = init_txn(conn, ids + i, 4, transactional_id, 60_000, (-1, -1)).await;
        if r.error_code == 0 {
            return (r.producer_id, r.producer_epoch);
        }
        assert_eq!(r.error_code, CONCURRENT_TRANSACTIONS, "{r:?}");
        rt.sleep(TICK * 5).await;
    }
    panic!("{transactional_id} initialises");
}

/// The read_committed records of partition 0 of `topic`, as values.
async fn committed_values(conn: &SimConn, ids: std::ops::Range<i32>, topic: &str) -> Vec<String> {
    values(&consume(conn, ids, 12, topic, 1, 1 << 20).await.0)
}

#[test]
fn a_v1_transaction_commits_across_two_topics_and_a_read_committed_fetch_sees_both() {
    lotse_sim::check_few_seeds(2, |seed| {
        Sim::new(seed).run(|rt| async move {
            let (node, root) = with_orders_at_0_5(&rt).await;
            root.create_stream("payments", 1, 1).await.unwrap();
            rt.sleep(TICK * 20).await;
            let mut p = txn_producer(&rt, "p1", "tx", 1).await;
            p.produce("orders", 0, &[Bytes::from_static(b"order-1")]).await.unwrap();
            p.produce("payments", 0, &[Bytes::from_static(b"payment-1")]).await.unwrap();
            let conn = kafka_as(&rt, "c1", KAFKA_ADDR, "alice", "alice-pw").await;
            assert!(committed_values(&conn, 10..20, "orders").await.is_empty(), "nothing before the commit");
            p.commit().await.unwrap();
            let mut seen = (Vec::new(), Vec::new());
            for i in 0..100 {
                seen = (
                    committed_values(&conn, 100 + i * 40..120 + i * 40, "orders").await,
                    committed_values(&conn, 120 + i * 40..140 + i * 40, "payments").await,
                );
                if !seen.0.is_empty() && !seen.1.is_empty() {
                    break;
                }
                rt.sleep(TICK * 5).await;
            }
            assert_eq!(seen, (vec!["order-1".to_string()], vec!["payment-1".to_string()]));
            stop(node).await;
        })
    });
}

#[test]
fn a_v1_abort_hides_its_records_from_read_committed_and_lists_them_as_aborted() {
    lotse_sim::check_few_seeds(2, |seed| {
        Sim::new(seed).run(|rt| async move {
            let (node, _root) = with_orders_at_0_5(&rt).await;
            let mut p = txn_producer(&rt, "p1", "tx", 1).await;
            let first = p.produce("orders", 0, &[Bytes::from_static(b"aborted")]).await.unwrap();
            p.abort().await.unwrap();
            p.produce("orders", 0, &[Bytes::from_static(b"committed")]).await.unwrap();
            p.commit().await.unwrap();
            let conn = kafka_as(&rt, "c1", KAFKA_ADDR, "alice", "alice-pw").await;
            let mut seen = Vec::new();
            for i in 0..100 {
                seen = committed_values(&conn, 10 + i * 20..30 + i * 20, "orders").await;
                if !seen.is_empty() {
                    break;
                }
                rt.sleep(TICK * 5).await;
            }
            assert_eq!(seen, ["committed"]);
            let mut req = fetch_of("orders", 0, 0, 1 << 20);
            req.isolation_level = 1;
            let r = kafka_fetch(&conn, 5000, 12, &req).await;
            let aborted = fetched(&r).aborted_transactions.clone().unwrap_or_default();
            let listed: Vec<(i64, i64)> = aborted.iter().map(|a| (a.producer_id, a.first_offset)).collect();
            assert_eq!(listed, [(p.producer().0, first)], "the aborted transaction is listed from its first record");
            stop(node).await;
        })
    });
}

#[test]
fn a_v1_producer_runs_ten_transactions_at_one_epoch() {
    lotse_sim::check_few_seeds(2, |seed| {
        Sim::new(seed).run(|rt| async move {
            let (node, _root) = with_orders_at_0_5(&rt).await;
            let mut p = txn_producer(&rt, "p1", "tx", 1).await;
            let producer = p.producer();
            let conn = kafka_as(&rt, "c1", KAFKA_ADDR, "alice", "alice-pw").await;
            let mut expected = Vec::new();
            for i in 0..10 {
                let value = format!("txn-{i}");
                p.produce("orders", 0, &[Bytes::from(value.clone())]).await.unwrap();
                p.commit().await.unwrap();
                assert_eq!(p.producer(), producer, "transaction {i} kept the producer id and epoch");
                expected.push(value);
            }
            let mut seen = Vec::new();
            for i in 0..100 {
                seen = committed_values(&conn, 10 + i * 40..50 + i * 40, "orders").await;
                if seen.len() == expected.len() {
                    break;
                }
                rt.sleep(TICK * 5).await;
            }
            assert_eq!(seen, expected, "every commit is visible");
            stop(node).await;
        })
    });
}

#[test]
fn end_txn_v1_follows_kafkas_states() {
    lotse_sim::check_few_seeds(2, |seed| {
        Sim::new(seed).run(|rt| async move {
            let (node, _root) = with_orders_at_0_5(&rt).await;
            let conn = kafka_as(&rt, "c1", KAFKA_ADDR, "alice", "alice-pw").await;
            let producer = init_txn_settled(&rt, &conn, 1, "tx").await;
            // Nothing added: Empty takes neither a commit nor an abort.
            for (i, committed) in [true, false].into_iter().enumerate() {
                let r = end_txn(&conn, 300 + i as i32, 4, "tx", producer, committed).await;
                assert_eq!(r.error_code, INVALID_TXN_STATE, "committed {committed}: {r:?}");
                assert_eq!((r.producer_id, r.producer_epoch), (-1, -1), "no id or epoch below version 5");
            }
            let r = add_partitions(&conn, 310, 3, "tx", producer, &[("orders", &[0])]).await;
            assert_eq!(add_codes(&r), [("orders".to_string(), 0, 0)]);
            let r = end_txn(&conn, 311, 4, "tx", producer, true).await;
            assert_eq!(r.error_code, 0, "{r:?}");
            // The commit asked again: CONCURRENT_TRANSACTIONS while it is carried out, then NONE.
            let mut retried = None;
            for i in 0..200 {
                let r = end_txn(&conn, 400 + i, 4, "tx", producer, true).await;
                if r.error_code != CONCURRENT_TRANSACTIONS {
                    retried = Some(r.error_code);
                    break;
                }
                rt.sleep(TICK * 5).await;
            }
            assert_eq!(retried, Some(0), "a retried commit after CompleteCommit is answered NONE");
            let r = end_txn(&conn, 700, 4, "tx", producer, false).await;
            assert_eq!(r.error_code, INVALID_TXN_STATE, "CompleteCommit takes no abort: {r:?}");
            // A new instance raises the epoch: the old one is fenced, by version.
            let new = init_txn_settled(&rt, &conn, 710, "tx").await;
            assert_eq!(new, (producer.0, producer.1 + 1));
            let r = end_txn(&conn, 950, 1, "tx", producer, true).await;
            assert_eq!(r.error_code, INVALID_PRODUCER_EPOCH, "version 1: {r:?}");
            let r = end_txn(&conn, 951, 2, "tx", producer, true).await;
            assert_eq!(r.error_code, PRODUCER_FENCED, "version 2: {r:?}");
            stop(node).await;
        })
    });
}

#[test]
fn add_partitions_refuses_the_whole_request_when_one_topic_is_not_writable() {
    lotse_sim::check_few_seeds(2, |seed| {
        Sim::new(seed).run(|rt| async move {
            let (node, root) = with_orders_at_0_5(&rt).await;
            root.create_stream("payments", 1, 1).await.unwrap();
            // Carol writes under `orders` and sees everything.
            let producer_on_orders = RoleBindingData {
                prefix: "orders".into(),
                ..user_binding("carol", role::PRODUCER, lotse_server::DEFAULT_TENANT)
            };
            let viewer = user_binding("carol", role::VIEWER, lotse_server::DEFAULT_TENANT);
            root.alter_role_bindings(vec![producer_on_orders, viewer], Vec::new()).await.unwrap();
            rt.sleep(TICK * 20).await;
            let carol = kafka_as(&rt, "c1", KAFKA_ADDR, "carol", "carol-pw").await;
            let producer = init_txn_settled(&rt, &carol, 1, "orders-tx").await;
            rt.sleep(TICK * 20).await;
            let before = node.handle().status(COORDINATOR_GROUP).unwrap();
            let r =
                add_partitions(&carol, 300, 3, "orders-tx", producer, &[("orders", &[0]), ("payments", &[0])]).await;
            assert_eq!(
                add_codes(&r),
                [
                    ("orders".to_string(), 0, OPERATION_NOT_ATTEMPTED),
                    ("payments".to_string(), 0, TOPIC_AUTHORIZATION_FAILED)
                ]
            );
            // A topic that does not exist, and a partition the topic does not have, as Kafka's broker answers them.
            let r =
                add_partitions(&carol, 301, 3, "orders-tx", producer, &[("orders", &[0, 7]), ("ordersx", &[0])]).await;
            assert_eq!(
                add_codes(&r),
                [
                    ("orders".to_string(), 0, OPERATION_NOT_ATTEMPTED),
                    ("orders".to_string(), 7, UNKNOWN_TOPIC_OR_PARTITION),
                    ("ordersx".to_string(), 0, UNKNOWN_TOPIC_OR_PARTITION),
                ]
            );
            rt.sleep(TICK * 20).await;
            let after = node.handle().status(COORDINATOR_GROUP).unwrap();
            assert_eq!(after.commit, before.commit, "nothing was written");
            let r = end_txn(&carol, 302, 4, "orders-tx", producer, true).await;
            assert_eq!(r.error_code, INVALID_TXN_STATE, "the transaction holds nothing: {r:?}");
            assert!(
                denied_in_audit(&rt, &root, "user:carol", "AddPartitionsToTxn", "payments").await,
                "the topic's refusal is audited"
            );
            stop(node).await;
        })
    });
}

#[test]
fn add_partitions_v4_from_a_client_is_cluster_authorization_failed() {
    lotse_sim::check_few_seeds(2, |seed| {
        Sim::new(seed).run(|rt| async move {
            let (node, _root) = with_orders_at_0_5(&rt).await;
            let conn = kafka_as(&rt, "c1", KAFKA_ADDR, "alice", "alice-pw").await;
            let producer = init_txn_settled(&rt, &conn, 1, "tx").await;
            for version in [4, 5] {
                let r =
                    add_partitions(&conn, 300 + i32::from(version), version, "tx", producer, &[("orders", &[0])]).await;
                assert_eq!(r.error_code, CLUSTER_AUTHORIZATION_FAILED, "version {version}: {r:?}");
                assert!(r.results_by_transaction.is_empty(), "{r:?}");
            }
            let r = end_txn(&conn, 310, 4, "tx", producer, true).await;
            assert_eq!(r.error_code, INVALID_TXN_STATE, "nothing was added: {r:?}");
            stop(node).await;
        })
    });
}

#[test]
fn add_partitions_and_end_txn_need_write_on_the_transactional_id() {
    lotse_sim::check_few_seeds(2, |seed| {
        Sim::new(seed).run(|rt| async move {
            let (node, root) = with_orders_at_0_5(&rt).await;
            let alice = kafka_as(&rt, "c1", KAFKA_ADDR, "alice", "alice-pw").await;
            let producer = init_txn_settled(&rt, &alice, 1, "tx").await;
            root.alter_role_bindings(vec![user_binding("bob", role::VIEWER, lotse_server::DEFAULT_TENANT)], Vec::new())
                .await
                .unwrap();
            rt.sleep(TICK * 20).await;
            let bob = kafka_as(&rt, "c2", KAFKA_ADDR, "bob", "bob-pw").await;
            let r = add_partitions(&bob, 1, 3, "tx", producer, &[("orders", &[0])]).await;
            assert_eq!(add_codes(&r), [("orders".to_string(), 0, TRANSACTIONAL_ID_AUTHORIZATION_FAILED)]);
            let r = end_txn(&bob, 2, 4, "tx", producer, true).await;
            assert_eq!(r.error_code, TRANSACTIONAL_ID_AUTHORIZATION_FAILED, "{r:?}");
            assert!(denied_in_audit(&rt, &root, "user:bob", "AddPartitionsToTxn", "tx").await, "audited");
            assert!(denied_in_audit(&rt, &root, "user:bob", "EndTxn", "tx").await, "audited");
            stop(node).await;
        })
    });
}

#[test]
fn add_partitions_with_an_unknown_producer_id_is_invalid_producer_id_mapping() {
    lotse_sim::check_few_seeds(2, |seed| {
        Sim::new(seed).run(|rt| async move {
            let (node, _root) = with_orders_at_0_5(&rt).await;
            let conn = kafka_as(&rt, "c1", KAFKA_ADDR, "alice", "alice-pw").await;
            let (id, epoch) = init_txn_settled(&rt, &conn, 1, "tx").await;
            let r = add_partitions(&conn, 300, 3, "tx", (id + 1000, epoch), &[("orders", &[0])]).await;
            assert_eq!(add_codes(&r), [("orders".to_string(), 0, INVALID_PRODUCER_ID_MAPPING)], "another id");
            let r = add_partitions(&conn, 301, 3, "unknown-tx", (id, epoch), &[("orders", &[0])]).await;
            assert_eq!(add_codes(&r), [("orders".to_string(), 0, INVALID_PRODUCER_ID_MAPPING)], "an unknown id");
            let r = end_txn(&conn, 302, 4, "tx", (id + 1000, epoch), true).await;
            assert_eq!(r.error_code, INVALID_PRODUCER_ID_MAPPING, "{r:?}");
            stop(node).await;
        })
    });
}

#[test]
fn add_partitions_and_end_txn_while_0_4_is_in_force_are_refused_and_nothing_is_written() {
    lotse_sim::check_few_seeds(2, |seed| {
        Sim::new(seed).run(|rt| async move {
            use lotse_proto::cluster_version::of;
            let old = lotse_server::version::Versions { release: "0.4.2".into(), oldest: of(0, 3), newest: of(0, 4) };
            let host = rt.node("n1").with_identity(Some(PeerIdentity::Node(1)));
            let node = node_at(&rt, &host, old).await;
            let root = native(&rt, "admin", "alice", "alice-pw", lotse_server::DEFAULT_TENANT);
            root.create_stream("orders", 1, 1).await.unwrap();
            cluster_version_is(&rt, &root, of(0, 4)).await;
            rt.sleep(TICK * 20).await;
            let before = node.handle().status(COORDINATOR_GROUP).unwrap();
            let conn = kafka_as(&rt, "c1", KAFKA_ADDR, "alice", "alice-pw").await;
            for version in 0..=3 {
                let r = add_partitions(&conn, 1 + i32::from(version), version, "tx", (1, 0), &[("orders", &[0])]).await;
                assert_eq!(add_codes(&r), [("orders".to_string(), 0, UNSUPPORTED_VERSION)], "version {version}");
            }
            // Version 5 too, the entry point of transaction version 2.
            for version in 0..=5 {
                let r = end_txn(&conn, 10 + i32::from(version), version, "tx", (1, 0), true).await;
                assert_eq!(r.error_code, UNSUPPORTED_VERSION, "version {version}: {r:?}");
            }
            rt.sleep(TICK * 50).await;
            let after = node.handle().status(COORDINATOR_GROUP).unwrap();
            assert_eq!((after.commit, after.applied), (before.commit, before.applied), "nothing was written");
            stop(node).await;
        })
    });
}

/// Review Focus 2 (ADR 0155): a second instance initialises while the first has a transaction open, and group 2's
/// leadership moves; every later request of the first instance is fenced, none of its data becomes readable, and the
/// second instance commits.
#[test]
fn an_older_instance_is_fenced_everywhere_after_a_coordinator_failover() {
    lotse_sim::check_few_seeds(2, |seed| {
        Sim::new(seed).run(|rt| async move {
            let (mut nodes, _root) = classic_cluster(&rt).await;
            let mut a = txn_producer(&rt, "pa", "tx", 3).await;
            a.produce("orders", 0, &[Bytes::from_static(b"zombie-1")]).await.unwrap();
            let mut b = txn_producer(&rt, "pb", "tx", 3).await;
            assert_eq!(b.producer(), (a.producer().0, a.producer().1 + 2), "A's transaction aborted, then B's epoch");

            let l = leader_among(&rt, &nodes, &[1, 2, 3], COORDINATOR_GROUP).await;
            nodes[&l].handle().leave(Duration::from_secs(30));
            let gone = nodes.remove(&l).unwrap();
            gone.join().await.unwrap();
            let survivors: Vec<NodeId> = (1..=3).filter(|n| *n != l).collect();
            assert_ne!(leader_among(&rt, &nodes, &survivors, COORDINATOR_GROUP).await, l);

            let fenced = |r: Result<i64, testing::KafkaError>| match r {
                Err(testing::KafkaError::Refused { code, .. }) => code,
                other => panic!("{other:?}"),
            };
            assert_eq!(
                fenced(a.produce("orders", 0, &[Bytes::from_static(b"zombie-2")]).await),
                INVALID_PRODUCER_EPOCH,
                "produce"
            );
            assert_eq!(
                fenced(a.produce("orders", 1, &[Bytes::from_static(b"zombie-3")]).await),
                PRODUCER_FENCED,
                "add partitions"
            );
            match a.commit().await {
                Err(testing::KafkaError::Refused { code, .. }) => assert_eq!(code, PRODUCER_FENCED, "end txn"),
                other => panic!("{other:?}"),
            }

            b.produce("orders", 0, &[Bytes::from_static(b"b-1")]).await.unwrap();
            b.commit().await.unwrap();
            let s = survivors[0];
            let probe = kafka_as(&rt, "probe2", &format!("n{s}:9092"), "alice", "alice-pw").await;
            let mut seen = Vec::new();
            for i in 0..100 {
                let (error, leader, _) = kafka_leader(&probe, 10 + i * 50, "orders").await;
                if error == 0 && leader > 0 {
                    let conn = kafka_as(&rt, "reader", &format!("n{leader}:9092"), "alice", "alice-pw").await;
                    seen = committed_values(&conn, 11..40, "orders").await;
                    if !seen.is_empty() {
                        break;
                    }
                }
                rt.sleep(TICK * 5).await;
            }
            assert_eq!(seen, ["b-1"], "only the second instance's records are readable");
            stop_all(nodes).await;
        })
    });
}

// Kafka's transaction version 2 (KIP-890 part 2, ADR 0155): no AddPartitionsToTxn from the client, the partition's
// leader adds it when it takes the producer's first batch, and every EndTxn (version 5) raises the epoch and names
// the next transaction's producer id and epoch.

const TRANSACTION_ABORTABLE: i16 = 120;

/// A transactional produce of one record `value` to partition 0 of `topic` at `version`, by `producer` with base
/// sequence `sequence`.
async fn txn_produce(
    conn: &SimConn,
    correlation_id: i32,
    version: i16,
    topic: &str,
    producer: (i64, i16),
    sequence: i32,
    value: &[u8],
) -> PartitionProduceResponse {
    let batch =
        kafka_batch(&[(1000, None, Some(value), &[])], (producer.0, producer.1, sequence), KAFKA_TRANSACTIONAL, false);
    let mut req = produce_to(topic, 0, Some(batch), -1, 5_000);
    req.transactional_id = Some("tx".into());
    only(&produce(conn, correlation_id, version, &req).await).clone()
}

/// `EndTxn` version 5 asked again while it answers `CONCURRENT_TRANSACTIONS`: the answer.
async fn end_txn_v5_settled(
    rt: &SimRuntime,
    conn: &SimConn,
    ids: i32,
    producer: (i64, i16),
    committed: bool,
) -> lotse_kafka::messages::EndTxnResponse {
    for i in 0..200 {
        let r = end_txn(conn, ids + i, 5, "tx", producer, committed).await;
        if r.error_code != CONCURRENT_TRANSACTIONS {
            return r;
        }
        rt.sleep(TICK * 5).await;
    }
    panic!("EndTxn settles");
}

#[test]
fn api_versions_names_transaction_version_2() {
    lotse_sim::check_few_seeds(1, |seed| {
        Sim::new(seed).run(|rt| async move {
            let node = node(&rt, lotse_server::DEFAULT_TENANT).await;
            let conn = connect(&rt, "c1").await;
            send(&conn, 18, 3, 1, 3, &ApiVersionsRequest::default()).await;
            let got: ApiVersionsResponse = answer(&conn, 1, 3, false).await;
            let supported: Vec<(&str, i16, i16)> =
                got.supported_features.iter().map(|f| (f.name.as_str(), f.min_version, f.max_version)).collect();
            assert_eq!(supported, [("transaction.version", 0, 2)]);
            let finalized: Vec<(&str, i16, i16)> = got
                .finalized_features
                .iter()
                .map(|f| (f.name.as_str(), f.min_version_level, f.max_version_level))
                .collect();
            assert_eq!(finalized, [("transaction.version", 2, 2)]);
            assert_eq!(got.finalized_features_epoch, 1);
            // Before version 3 the answer has no room for features.
            send(&conn, 18, 2, 2, 3, &ApiVersionsRequest::default()).await;
            let got: ApiVersionsResponse = answer(&conn, 2, 2, false).await;
            assert!(got.supported_features.is_empty() && got.finalized_features.is_empty());
            stop(node).await;
        })
    });
}

#[test]
fn a_v2_transaction_commits_without_add_partitions_and_bumps_the_epoch() {
    lotse_sim::check_few_seeds(2, |seed| {
        Sim::new(seed).run(|rt| async move {
            let (node, root) = with_orders_at_0_5(&rt).await;
            root.create_stream("payments", 1, 1).await.unwrap();
            rt.sleep(TICK * 20).await;
            let mut p = txn_producer_of(&rt, "p1", "tx", 1, testing::TxnVersion::V2).await;
            let (id, epoch) = p.producer();
            p.produce("orders", 0, &[Bytes::from_static(b"order-1")]).await.unwrap();
            p.produce("payments", 0, &[Bytes::from_static(b"payment-1")]).await.unwrap();
            let conn = kafka_as(&rt, "c1", KAFKA_ADDR, "alice", "alice-pw").await;
            assert!(committed_values(&conn, 10..20, "orders").await.is_empty(), "nothing before the commit");
            p.commit().await.unwrap();
            assert_eq!(p.producer(), (id, epoch + 1), "EndTxn raised the epoch");
            // The next transaction runs at that epoch, its first batch right after the commit.
            p.produce("orders", 0, &[Bytes::from_static(b"order-2")]).await.unwrap();
            p.commit().await.unwrap();
            assert_eq!(p.producer(), (id, epoch + 2));
            let mut seen = (Vec::new(), Vec::new());
            for i in 0..100 {
                seen = (
                    committed_values(&conn, 100 + i * 40..120 + i * 40, "orders").await,
                    committed_values(&conn, 120 + i * 40..140 + i * 40, "payments").await,
                );
                if seen.0.len() == 2 && !seen.1.is_empty() {
                    break;
                }
                rt.sleep(TICK * 5).await;
            }
            let orders = vec!["order-1".to_string(), "order-2".to_string()];
            assert_eq!(seen, (orders, vec!["payment-1".to_string()]));
            stop(node).await;
        })
    });
}

/// Kafka's "Transaction V2" table of `endTransaction`, row by row, through `EndTxn` version 5.
#[test]
fn end_txn_v2_follows_kafkas_table() {
    lotse_sim::check_few_seeds(2, |seed| {
        Sim::new(seed).run(|rt| async move {
            let (node, _root) = with_orders_at_0_5(&rt).await;
            let conn = kafka_as(&rt, "c1", KAFKA_ADDR, "alice", "alice-pw").await;
            let (id, e0) = init_txn_settled(&rt, &conn, 1, "tx").await;
            let ids = |r: &lotse_kafka::messages::EndTxnResponse| (r.error_code, r.producer_id, r.producer_epoch);

            // Empty: a commit is invalid, an abort raises the epoch.
            let r = end_txn(&conn, 300, 5, "tx", (id, e0), true).await;
            assert_eq!(ids(&r), (INVALID_TXN_STATE, -1, -1), "Empty + commit");
            let r = end_txn_v5_settled(&rt, &conn, 310, (id, e0), false).await;
            assert_eq!(ids(&r), (0, id, e0 + 1), "Empty + abort");
            // CompleteAbort: the abort asked again with the epoch before is a retry, answered with the current one.
            let r = end_txn_v5_settled(&rt, &conn, 520, (id, e0), false).await;
            assert_eq!(ids(&r), (0, id, e0 + 1), "CompleteAbort + abort, retried");
            let r = end_txn(&conn, 730, 5, "tx", (id, e0 + 1), true).await;
            assert_eq!(ids(&r), (INVALID_TXN_STATE, -1, -1), "CompleteAbort + commit");
            let r = end_txn_v5_settled(&rt, &conn, 740, (id, e0 + 1), false).await;
            assert_eq!(ids(&r), (0, id, e0 + 2), "CompleteAbort + abort at the current epoch");

            // Ongoing: the partition added by its leader, then committed.
            let e = e0 + 2;
            let mut written = None;
            for i in 0..100 {
                let p = txn_produce(&conn, 950 + i, 12, "orders", (id, e), 0, b"v").await;
                if p.error_code != CONCURRENT_TRANSACTIONS {
                    written = Some(p.error_code);
                    break;
                }
                rt.sleep(TICK * 5).await;
            }
            assert_eq!(written, Some(0), "the leader added the partition");
            let r = end_txn(&conn, 1100, 5, "tx", (id, e), true).await;
            assert_eq!(ids(&r), (0, id, e + 1), "Ongoing + commit");
            // CompleteCommit: the commit retried is NONE, an abort retried is invalid, a new abort raises the epoch.
            let r = end_txn_v5_settled(&rt, &conn, 1110, (id, e), true).await;
            assert_eq!(ids(&r), (0, id, e + 1), "CompleteCommit + commit, retried");
            let r = end_txn(&conn, 1320, 5, "tx", (id, e), false).await;
            assert_eq!(ids(&r), (INVALID_TXN_STATE, -1, -1), "CompleteCommit + abort, retried");
            let r = end_txn(&conn, 1330, 5, "tx", (id, e + 1), true).await;
            assert_eq!(ids(&r), (INVALID_TXN_STATE, -1, -1), "CompleteCommit + commit at the current epoch");
            let r = end_txn_v5_settled(&rt, &conn, 1340, (id, e + 1), false).await;
            assert_eq!(ids(&r), (0, id, e + 2), "CompleteCommit + abort at the current epoch");

            // Fenced and unknown producers.
            // The abort just decided must complete before the checks below: while its markers are written, a
            // request at the current epoch is asked to wait, but a fenced epoch is answered fenced all the same,
            // so only the abort retried at its own epoch, which waits until it completed, shows that it did.
            let r = end_txn_v5_settled(&rt, &conn, 1450, (id, e + 1), false).await;
            assert_eq!(ids(&r), (0, id, e + 2), "the abort completed");
            let r = end_txn_v5_settled(&rt, &conn, 1550, (id, e0), true).await;
            assert_eq!(ids(&r), (PRODUCER_FENCED, -1, -1), "an epoch neither current nor one below");
            let r = end_txn(&conn, 1751, 5, "tx", (id, -1), true).await;
            assert_eq!(r.error_code, PRODUCER_FENCED, "a negative epoch is fenced");
            let r = end_txn(&conn, 1752, 5, "tx", (id + 1, -1), true).await;
            assert_eq!(r.error_code, INVALID_PRODUCER_ID_MAPPING, "the producer id is checked before the epoch");
            let r = end_txn(&conn, 1753, 5, "other", (id, e + 2), true).await;
            assert_eq!(r.error_code, INVALID_PRODUCER_ID_MAPPING, "an unknown transactional id");
            stop(node).await;
        })
    });
}

#[test]
fn produce_codes_follow_the_produce_version() {
    lotse_sim::check_few_seeds(2, |seed| {
        Sim::new(seed).run(|rt| async move {
            let (node, _root) = with_orders_at_0_5(&rt).await;
            let conn = kafka_as(&rt, "c1", KAFKA_ADDR, "alice", "alice-pw").await;
            let producer = init_txn_settled(&rt, &conn, 1, "tx").await;
            rt.sleep(TICK * 20).await;
            let before = node.handle().status(COORDINATOR_GROUP).unwrap().commit;
            // A partition never added: refused by the coordinator, with the code of the client's version.
            let p = txn_produce(&conn, 300, 10, "orders", producer, 0, b"v").await;
            assert_eq!(p.error_code, INVALID_TXN_STATE, "version 10: {p:?}");
            let p = txn_produce(&conn, 301, 11, "orders", producer, 0, b"v").await;
            assert_eq!(p.error_code, TRANSACTION_ABORTABLE, "version 11: {p:?}");
            assert!(consume(&conn, 302..320, 12, "orders", 0, 1 << 20).await.0.is_empty(), "nothing was written");
            rt.sleep(TICK * 20).await;
            let after = node.handle().status(COORDINATOR_GROUP).unwrap().commit;
            assert_eq!(after, before, "nor was anything added to the transaction");
            stop(node).await;
        })
    });
}

/// The reviewer's warning on version 1 (ADR 0057, 0155): the epoch stays the same from one transaction to the next,
/// so a client that skips `AddPartitionsToTxn` in its second transaction must still have its first batch asked
/// about: the first transaction's marker closed the partition's transaction, and the coordinator holds none.
#[test]
fn a_v1_producers_next_transaction_at_the_same_epoch_is_verified_again() {
    lotse_sim::check_few_seeds(2, |seed| {
        Sim::new(seed).run(|rt| async move {
            let (node, _root) = with_orders_at_0_5(&rt).await;
            let conn = kafka_as(&rt, "c1", KAFKA_ADDR, "alice", "alice-pw").await;
            init_txn_settled(&rt, &conn, 1, "tx").await;
            // A second instance: an epoch above 0, which the partition has seen once the first transaction is in.
            let producer = init_txn_settled(&rt, &conn, 201, "tx").await;
            assert_eq!(producer.1, 1);
            let r = add_partitions(&conn, 300, 3, "tx", producer, &[("orders", &[0])]).await;
            assert_eq!(add_codes(&r), [("orders".to_string(), 0, 0)]);
            let p = txn_produce(&conn, 301, 11, "orders", producer, 0, b"first").await;
            assert_eq!(p.error_code, 0, "{p:?}");
            let r = end_txn(&conn, 302, 4, "tx", producer, true).await;
            assert_eq!(r.error_code, 0, "{r:?}");
            let mut seen = Vec::new();
            for i in 0..100 {
                seen = committed_values(&conn, 400 + i * 20..420 + i * 20, "orders").await;
                if !seen.is_empty() {
                    break;
                }
                rt.sleep(TICK * 5).await;
            }
            assert_eq!(seen, ["first"], "the first transaction's marker is in");
            // The same epoch, no AddPartitionsToTxn: refused, nothing written.
            let p = txn_produce(&conn, 3000, 11, "orders", producer, 1, b"second").await;
            assert_eq!(p.error_code, TRANSACTION_ABORTABLE, "{p:?}");
            let all = values(&consume(&conn, 3001..3020, 12, "orders", 0, 1 << 20).await.0);
            assert_eq!(all, ["first"], "the second batch was not written");
            stop(node).await;
        })
    });
}

/// A client upgrade: an instance of transaction version 1 commits, and the next instance of the same transactional id
/// runs version 2.
#[test]
fn a_v1_and_a_v2_producer_of_one_transactional_id_in_turn_both_commit() {
    lotse_sim::check_few_seeds(2, |seed| {
        Sim::new(seed).run(|rt| async move {
            let (node, _root) = with_orders_at_0_5(&rt).await;
            let mut a = txn_producer_of(&rt, "pa", "tx", 1, testing::TxnVersion::V1).await;
            a.produce("orders", 0, &[Bytes::from_static(b"v1")]).await.unwrap();
            a.commit().await.unwrap();
            let mut b = txn_producer_of(&rt, "pb", "tx", 1, testing::TxnVersion::V2).await;
            assert_eq!(b.producer(), (a.producer().0, a.producer().1 + 1), "the new instance fences the old");
            b.produce("orders", 0, &[Bytes::from_static(b"v2")]).await.unwrap();
            b.commit().await.unwrap();
            assert_eq!(b.producer().1, a.producer().1 + 2);
            let conn = kafka_as(&rt, "c1", KAFKA_ADDR, "alice", "alice-pw").await;
            let mut seen = Vec::new();
            for i in 0..100 {
                seen = committed_values(&conn, 10 + i * 20..30 + i * 20, "orders").await;
                if seen.len() == 2 {
                    break;
                }
                rt.sleep(TICK * 5).await;
            }
            assert_eq!(seen, ["v1", "v2"]);
            stop(node).await;
        })
    });
}

// Kafka transactions, part 3 (ADR 0155): a consumer's offsets committed in a transaction, with `AddOffsetsToTxn` and
// `TxnOffsetCommit`, over the native transactional offsets (ADR 0033).

use lotse_kafka::messages::txn_offset_commit_request::{TxnOffsetCommitRequestPartition, TxnOffsetCommitRequestTopic};
use lotse_kafka::messages::{
    AddOffsetsToTxnRequest, AddOffsetsToTxnResponse, TxnOffsetCommitRequest, TxnOffsetCommitResponse,
};

/// Kafka's `AddOffsetsToTxn` at `version`.
async fn add_offsets(
    conn: &SimConn,
    correlation_id: i32,
    version: i16,
    transactional_id: &str,
    producer: (i64, i16),
    group: &str,
) -> AddOffsetsToTxnResponse {
    let req = AddOffsetsToTxnRequest {
        transactional_id: transactional_id.into(),
        producer_id: producer.0,
        producer_epoch: producer.1,
        group_id: group.into(),
        ..Default::default()
    };
    send(conn, AddOffsetsToTxnRequest::API_KEY, version, correlation_id, AddOffsetsToTxnRequest::FLEXIBLE_FROM, &req)
        .await;
    answer(conn, correlation_id, version, version >= AddOffsetsToTxnRequest::FLEXIBLE_FROM).await
}

/// A topic of a `TxnOffsetCommit`: `name` below version 6, `id` from it, with `(partition, offset)` each.
fn txn_topic(name: &str, id: [u8; 16], partitions: &[(i32, i64)]) -> TxnOffsetCommitRequestTopic {
    TxnOffsetCommitRequestTopic {
        name: name.into(),
        topic_id: id,
        partitions: partitions
            .iter()
            .map(|&(partition_index, committed_offset)| TxnOffsetCommitRequestPartition {
                partition_index,
                committed_offset,
                committed_leader_epoch: -1,
                committed_metadata: Some(String::new()),
                ..Default::default()
            })
            .collect(),
        ..Default::default()
    }
}

/// Kafka's `TxnOffsetCommit` at `version` for `group`, as the member `(member id, generation or epoch)`; version 3
/// and later carry the member's fields, which are left at none before.
#[allow(clippy::too_many_arguments)]
async fn txn_offset_commit(
    conn: &SimConn,
    correlation_id: i32,
    version: i16,
    transactional_id: &str,
    producer: (i64, i16),
    group: &str,
    member: (&str, i32),
    topics: Vec<TxnOffsetCommitRequestTopic>,
) -> TxnOffsetCommitResponse {
    let (member_id, generation_id_or_member_epoch) =
        if version >= 3 { (member.0.to_string(), member.1) } else { (String::new(), -1) };
    let req = TxnOffsetCommitRequest {
        transactional_id: transactional_id.into(),
        group_id: group.into(),
        producer_id: producer.0,
        producer_epoch: producer.1,
        generation_id_or_member_epoch,
        member_id,
        group_instance_id: None,
        topics,
        ..Default::default()
    };
    send(conn, TxnOffsetCommitRequest::API_KEY, version, correlation_id, TxnOffsetCommitRequest::FLEXIBLE_FROM, &req)
        .await;
    answer(conn, correlation_id, version, version >= TxnOffsetCommitRequest::FLEXIBLE_FROM).await
}

/// Every partition's code of a `TxnOffsetCommit` answer, in order.
fn txn_commit_codes(r: &TxnOffsetCommitResponse) -> Vec<i16> {
    r.topics.iter().flat_map(|t| t.partitions.iter().map(|p| p.error_code)).collect()
}

/// The offset of partition `p` of `orders` committed for `group`, as an admin's `OffsetFetch` reads it.
async fn offset_of(rt: &SimRuntime, group: &str, p: i32) -> i64 {
    let mut s = simple(rt, "s9", group);
    let c = s.committed(Some(&[("orders", &[p])])).await.expect("the fetch is answered");
    orders_at(&c, p).offset
}

/// The committed offset of partition `p` of `orders` for `group`, waiting until it is `want`: the last one read.
async fn offset_settles(rt: &SimRuntime, group: &str, p: i32, want: i64) -> i64 {
    let mut seen = offset_of(rt, group, p).await;
    for _ in 0..200 {
        if seen == want {
            break;
        }
        rt.sleep(TICK * 5).await;
        seen = offset_of(rt, group, p).await;
    }
    seen
}

/// A classic member of `group` on one node, joined and synced: its member id and generation.
async fn joined_classic(m: &mut ClassicMember<SimRuntime>) -> (String, i32) {
    let j = m.join().await.expect("the join is answered");
    assert_eq!(j.error_code, 0, "{j:?}");
    let s = m.sync().await.expect("the sync is answered");
    assert_eq!(s.error_code, 0, "{s:?}");
    (m.member_id.clone(), m.generation)
}

/// Whether `r` is the refusal `code` from the coordinator.
fn refused(r: Result<(), testing::KafkaError>, code: i16) -> bool {
    matches!(r, Err(testing::KafkaError::Refused { code: c, .. }) if c == code)
}

#[test]
fn consume_transform_produce_commits_output_and_offsets_together() {
    lotse_sim::check_few_seeds(2, |seed| {
        Sim::new(seed).run(|rt| async move {
            let (node, root) = with_orders_at_0_5(&rt).await;
            root.create_stream("totals", 1, 1).await.unwrap();
            for i in 0..4 {
                root.produce("orders", 0, native_batch(&[(1000 + i, None, b"order")])).await.unwrap();
            }
            rt.sleep(TICK * 20).await;
            // A classic member reads the input ...
            let mut member = classic_member(&rt, "c1", "readers", 1);
            let (member_id, generation) = joined_classic(&mut member).await;
            assert_eq!(member.assignment()["orders"], [0]);
            let conn = kafka_as(&rt, "c2", KAFKA_ADDR, "alice", "alice-pw").await;
            assert_eq!(consume(&conn, 10..20, 12, "orders", 0, 1 << 20).await.0.len(), 4);
            // ... and a transaction writes the output and the input's position together.
            let mut p = txn_producer(&rt, "p1", "tx", 1).await;
            p.produce("totals", 0, &[Bytes::from_static(b"total-1")]).await.unwrap();
            p.send_offsets("readers", Some((&member_id, generation)), &[("orders", 0, 2)]).await.unwrap();
            assert!(committed_values(&conn, 20..30, "totals").await.is_empty(), "no output before the commit");
            assert_eq!(offset_of(&rt, "readers", 0).await, -1, "no offset before the commit");
            p.commit().await.unwrap();
            assert_eq!(offset_settles(&rt, "readers", 0, 2).await, 2, "the offset once committed");
            let mut seen = Vec::new();
            for i in 0..100 {
                seen = committed_values(&conn, 100 + i * 20..120 + i * 20, "totals").await;
                if !seen.is_empty() {
                    break;
                }
                rt.sleep(TICK * 5).await;
            }
            assert_eq!(seen, ["total-1"]);
            // An aborted transaction moves neither.
            p.produce("totals", 0, &[Bytes::from_static(b"total-2")]).await.unwrap();
            p.send_offsets("readers", Some((&member_id, generation)), &[("orders", 0, 4)]).await.unwrap();
            p.abort().await.unwrap();
            // A later commit of other output shows the abort's marker was passed.
            p.produce("totals", 0, &[Bytes::from_static(b"total-3")]).await.unwrap();
            p.commit().await.unwrap();
            for i in 0..100 {
                seen = committed_values(&conn, 3000 + i * 20..3020 + i * 20, "totals").await;
                if seen.len() == 2 {
                    break;
                }
                rt.sleep(TICK * 5).await;
            }
            assert_eq!(seen, ["total-1", "total-3"]);
            assert_eq!(offset_of(&rt, "readers", 0).await, 2, "the aborted offset was dropped");
            stop(node).await;
        })
    });
}

/// Review Focus 4: a zombie of a classic generation that is gone commits offsets in its transaction.
#[test]
fn txn_offset_commit_from_an_old_generation_is_illegal_generation() {
    lotse_sim::check_few_seeds(2, |seed| {
        Sim::new(seed).run(|rt| async move {
            let (node, _root) = with_orders_at_0_5(&rt).await;
            let mut member = classic_member(&rt, "c1", "readers", 1);
            let (member_id, old) = joined_classic(&mut member).await;
            let mut p = txn_producer(&rt, "p1", "tx", 1).await;
            p.send_offsets("readers", Some((&member_id, old)), &[("orders", 0, 5)]).await.unwrap();
            p.commit().await.unwrap();
            assert_eq!(offset_settles(&rt, "readers", 0, 5).await, 5);
            // The member joins again: a new generation.
            let (again, current) = joined_classic(&mut member).await;
            assert_eq!(again, member_id);
            assert!(current > old, "{old} -> {current}");
            // As the old generation: refused, and the transaction must abort.
            let r = p.send_offsets("readers", Some((&member_id, old)), &[("orders", 0, 9)]).await;
            assert!(refused(r, ILLEGAL_GENERATION), "a zombie is refused");
            // At every version that carries the member's fields; the transaction is open, so version 3 and 4 too.
            let conn = kafka_as(&rt, "c2", KAFKA_ADDR, "alice", "alice-pw").await;
            let mut s = simple(&rt, "s", "readers");
            let id = s.topic_ids(["orders"].into_iter()).await.unwrap()["orders"];
            for version in 3..=6 {
                let topic =
                    if version >= 6 { txn_topic("", id, &[(0, 9)]) } else { txn_topic("orders", [0; 16], &[(0, 9)]) };
                let r = txn_offset_commit(
                    &conn,
                    10 + i32::from(version),
                    version,
                    "tx",
                    p.producer(),
                    "readers",
                    (&member_id, old),
                    vec![topic],
                )
                .await;
                assert_eq!(txn_commit_codes(&r), [ILLEGAL_GENERATION], "v{version}: {r:?}");
            }
            // The current generation is taken, then dropped with the abort.
            let r = txn_offset_commit(
                &conn,
                20,
                4,
                "tx",
                p.producer(),
                "readers",
                (&member_id, current),
                vec![txn_topic("orders", [0; 16], &[(0, 8)])],
            )
            .await;
            assert_eq!(txn_commit_codes(&r), [0], "{r:?}");
            p.abort().await.unwrap();
            rt.sleep(TICK * 20).await;
            assert_eq!(offset_of(&rt, "readers", 0).await, 5, "the committed offset stays");
            stop(node).await;
        })
    });
}

/// Review Focus 4: a zombie of a KIP-848 epoch that is gone; `STALE_MEMBER_EPOCH` from version 6,
/// `ILLEGAL_GENERATION` before.
#[test]
fn txn_offset_commit_v6_from_a_stale_kip_848_epoch_is_stale_member_epoch() {
    lotse_sim::check_few_seeds(2, |seed| {
        Sim::new(seed).run(|rt| async move {
            let (node, _root) = kip848_node(&rt).await;
            let mut a = kip848(&rt, "c1", "readers", &["orders"]);
            rounds_until_split(&rt, &mut [&mut a], 6).await;
            let (member_id, epoch) = (a.member_id.clone(), a.member_epoch);
            let topic = *a.assignment_by_id().keys().next().unwrap();
            let conn = kafka_as(&rt, "c2", KAFKA_ADDR, "alice", "alice-pw").await;
            let producer = init_txn_settled(&rt, &conn, 1, "tx").await;
            let r = txn_offset_commit(
                &conn,
                300,
                6,
                "tx",
                producer,
                "readers",
                (&member_id, epoch),
                vec![txn_topic("", topic, &[(0, 5)])],
            )
            .await;
            assert_eq!(txn_commit_codes(&r), [0], "the member's epoch: {r:?}");
            let r = end_txn(&conn, 301, 4, "tx", producer, true).await;
            assert_eq!(r.error_code, 0, "{r:?}");
            assert_eq!(offset_settles(&rt, "readers", 0, 5).await, 5);
            for (i, stale) in [epoch - 1, epoch + 1].into_iter().enumerate() {
                let r = txn_offset_commit(
                    &conn,
                    310 + i as i32,
                    6,
                    "tx",
                    producer,
                    "readers",
                    (&member_id, stale),
                    vec![txn_topic("", topic, &[(0, 9)])],
                )
                .await;
                assert_eq!(txn_commit_codes(&r), [STALE_MEMBER_EPOCH], "epoch {stale}: {r:?}");
            }
            let r = add_offsets(&conn, 320, 4, "tx", producer, "readers").await;
            assert_eq!(r.error_code, 0, "{r:?}");
            for version in 3..=5 {
                let r = txn_offset_commit(
                    &conn,
                    330 + i32::from(version),
                    version,
                    "tx",
                    producer,
                    "readers",
                    (&member_id, epoch - 1),
                    vec![txn_topic("orders", [0; 16], &[(0, 9)])],
                )
                .await;
                assert_eq!(txn_commit_codes(&r), [ILLEGAL_GENERATION], "v{version}: {r:?}");
            }
            let r = end_txn(&conn, 340, 4, "tx", producer, false).await;
            assert_eq!(r.error_code, 0, "{r:?}");
            rt.sleep(TICK * 20).await;
            assert_eq!(offset_of(&rt, "readers", 0).await, 5, "the committed offset stays");
            stop(node).await;
        })
    });
}

/// Review Focus 4: `TxnOffsetCommit` needs no member fields, also while the group has members, as Kafka's
/// `validateTransactionalOffsetCommit` takes it; fields that are given are checked.
#[test]
fn txn_offset_commit_without_member_fields_is_taken_while_the_group_has_members() {
    lotse_sim::check_few_seeds(2, |seed| {
        Sim::new(seed).run(|rt| async move {
            let (node, _root) = kip848_node(&rt).await;
            let mut classic = classic_member(&rt, "c1", "classic", 1);
            joined_classic(&mut classic).await;
            let mut consumer = kip848(&rt, "c2", "consumer", &["orders"]);
            rounds_until_split(&rt, &mut [&mut consumer], 6).await;
            let mut p = txn_producer(&rt, "p1", "tx", 1).await;
            p.send_offsets("classic", None, &[("orders", 0, 3)]).await.unwrap();
            p.send_offsets("consumer", None, &[("orders", 1, 4)]).await.unwrap();
            p.commit().await.unwrap();
            assert_eq!(offset_settles(&rt, "classic", 0, 3).await, 3);
            assert_eq!(offset_settles(&rt, "consumer", 1, 4).await, 4);
            // A member id the group does not know is checked.
            let r = p.send_offsets("classic", Some(("nobody", -1)), &[("orders", 0, 9)]).await;
            assert!(refused(r, UNKNOWN_MEMBER_ID), "an unknown member");
            let r = p.send_offsets("consumer", Some(("nobody", -1)), &[("orders", 1, 9)]).await;
            assert!(refused(r, UNKNOWN_MEMBER_ID), "an unknown member");
            p.abort().await.unwrap();
            stop(node).await;
        })
    });
}

/// `EndTxn` version 1 asked again while it answers `CONCURRENT_TRANSACTIONS`: the answer.
async fn end_txn_v1_settled(
    rt: &SimRuntime,
    conn: &SimConn,
    ids: i32,
    producer: (i64, i16),
    committed: bool,
) -> lotse_kafka::messages::EndTxnResponse {
    for i in 0..200 {
        let r = end_txn(conn, ids + i, 1, "tx", producer, committed).await;
        if r.error_code != CONCURRENT_TRANSACTIONS {
            return r;
        }
        rt.sleep(TICK * 5).await;
    }
    panic!("EndTxn settles");
}

/// Final ruling on ADR 0155's ruling 6: below version 5 a `TxnOffsetCommit` is taken only while the transaction is
/// ongoing and holds the group, as Kafka's version-1 verification takes it only once `AddOffsetsToTxn` added the
/// group's offsets partition; from version 5 (transaction version 2) it adds them itself.
#[test]
fn txn_offset_commit_below_v5_needs_an_ongoing_transaction() {
    lotse_sim::check_few_seeds(2, |seed| {
        Sim::new(seed).run(|rt| async move {
            let (node, _root) = with_orders_at_0_5(&rt).await;
            let conn = kafka_as(&rt, "c1", KAFKA_ADDR, "alice", "alice-pw").await;
            let producer = init_txn_settled(&rt, &conn, 1, "tx").await;
            let orders = |offset| vec![txn_topic("orders", [0; 16], &[(0, offset)])];
            // Without `AddOffsetsToTxn` first: refused, nothing opened.
            for version in [0, 3, 4] {
                let r = txn_offset_commit(
                    &conn,
                    300 + i32::from(version),
                    version,
                    "tx",
                    producer,
                    "readers",
                    ("", -1),
                    orders(6),
                )
                .await;
                // Kafka's codes by version (`AddPartitionsToTxnManager`): `TRANSACTION_ABORTABLE` from version 4.
                let want = if version >= 4 { TRANSACTION_ABORTABLE } else { INVALID_TXN_STATE };
                assert_eq!(txn_commit_codes(&r), [want], "v{version}: {r:?}");
            }
            let r = end_txn(&conn, 310, 1, "tx", producer, true).await;
            assert_eq!(r.error_code, INVALID_TXN_STATE, "no transaction was opened: {r:?}");
            // After `AddOffsetsToTxn`, taken at every version below 5.
            let r = add_offsets(&conn, 320, 3, "tx", producer, "readers").await;
            assert_eq!(r.error_code, 0, "{r:?}");
            for version in [0, 3, 4] {
                let r = txn_offset_commit(
                    &conn,
                    330 + i32::from(version),
                    version,
                    "tx",
                    producer,
                    "readers",
                    ("", -1),
                    orders(6),
                )
                .await;
                assert_eq!(txn_commit_codes(&r), [0], "v{version}: {r:?}");
            }
            let r = end_txn_v1_settled(&rt, &conn, 340, producer, true).await;
            assert_eq!(r.error_code, 0, "{r:?}");
            assert_eq!(offset_settles(&rt, "readers", 0, 6).await, 6);
            // A late copy of that commit at the same epoch, after the transaction completed and the next one
            // committed, opens no transaction that would carry the group's offset back.
            let r = add_offsets(&conn, 600, 3, "tx", producer, "readers").await;
            assert_eq!(r.error_code, 0, "{r:?}");
            let r = txn_offset_commit(&conn, 610, 3, "tx", producer, "readers", ("", -1), orders(9)).await;
            assert_eq!(txn_commit_codes(&r), [0], "{r:?}");
            let r = end_txn_v1_settled(&rt, &conn, 620, producer, true).await;
            assert_eq!(r.error_code, 0, "{r:?}");
            assert_eq!(offset_settles(&rt, "readers", 0, 9).await, 9);
            let r = txn_offset_commit(&conn, 900, 3, "tx", producer, "readers", ("", -1), orders(6)).await;
            assert_eq!(txn_commit_codes(&r), [INVALID_TXN_STATE], "the late copy: {r:?}");
            // An abort of a completed commit is refused; one of a transaction the copy opened would be taken.
            let r = end_txn(&conn, 910, 1, "tx", producer, false).await;
            assert_eq!(r.error_code, INVALID_TXN_STATE, "no transaction holds the late copy: {r:?}");
            assert_eq!(offset_of(&rt, "readers", 0).await, 9, "the group's offset stays");
            stop(node).await;
        })
    });
}

/// A late copy of a version-1 `TxnOffsetCommit` (ADR 0155): the request of an earlier transaction whose answer was
/// lost reaches the coordinator while a later transaction of the same producer is open, at the same producer id and
/// epoch. (i) The later transaction added the group with `AddOffsetsToTxn`: Kafka's version-1 verification finds the
/// group's offsets partition in the transaction and takes the copy, and so does Lotse. (ii) It added only a data
/// partition, or (iii) another group: Kafka's verification finds the group's offsets partition missing and refuses
/// the copy, `INVALID_TXN_STATE` up to version 3 and `TRANSACTION_ABORTABLE` at version 4
/// (`AddPartitionsToTxnManager`), and so does Lotse, which records the groups `AddOffsetsToTxn` added.
#[test]
fn a_late_v1_txn_offset_commit_is_taken_only_for_a_group_the_transaction_added() {
    lotse_sim::check_few_seeds(2, |seed| {
        Sim::new(seed).run(|rt| async move {
            let (node, _root) = with_orders_at_0_5(&rt).await;
            let conn = kafka_as(&rt, "c1", KAFKA_ADDR, "alice", "alice-pw").await;
            let producer = init_txn_settled(&rt, &conn, 1, "tx").await;
            let orders = |offset| vec![txn_topic("orders", [0; 16], &[(0, offset)])];
            // A transaction that commits `offset` for the group through `AddOffsetsToTxn` and `TxnOffsetCommit`.
            let commit = |ids: i32, offset: i64| {
                let (rt, conn) = (rt.clone(), &conn);
                async move {
                    let r = add_offsets(conn, ids, 3, "tx", producer, "readers").await;
                    assert_eq!(r.error_code, 0, "{r:?}");
                    let r =
                        txn_offset_commit(conn, ids + 1, 3, "tx", producer, "readers", ("", -1), orders(offset)).await;
                    assert_eq!(txn_commit_codes(&r), [0], "{r:?}");
                    let r = end_txn_v1_settled(&rt, conn, ids + 2, producer, true).await;
                    assert_eq!(r.error_code, 0, "{r:?}");
                    assert_eq!(offset_settles(&rt, "readers", 0, offset).await, offset, "seed {seed}");
                }
            };
            // T0 commits 6: a copy of its `TxnOffsetCommit` is the late one below.
            commit(100, 6).await;
            commit(200, 9).await;
            // (i) T2 adds the group, then T0's copy arrives: taken, as Kafka takes it, and committed with T2.
            let r = add_offsets(&conn, 300, 3, "tx", producer, "readers").await;
            assert_eq!(r.error_code, 0, "{r:?}");
            let copy = txn_offset_commit(&conn, 310, 3, "tx", producer, "readers", ("", -1), orders(6)).await;
            assert_eq!(txn_commit_codes(&copy), [0], "(i) the group was added: {copy:?}");
            let r = end_txn_v1_settled(&rt, &conn, 320, producer, true).await;
            assert_eq!(r.error_code, 0, "{r:?}");
            assert_eq!(offset_settles(&rt, "readers", 0, 6).await, 6, "(i) Kafka's weakness, kept");
            commit(400, 12).await;
            // (ii) T4 adds only a data partition, then T0's copy arrives: refused at every version below 5.
            let r = add_partitions(&conn, 500, 3, "tx", producer, &[("orders", &[0])]).await;
            assert!(add_codes(&r).iter().all(|&(_, _, code)| code == 0), "{r:?}");
            for (version, want) in [(0, INVALID_TXN_STATE), (3, INVALID_TXN_STATE), (4, TRANSACTION_ABORTABLE)] {
                let copy = txn_offset_commit(
                    &conn,
                    510 + i32::from(version),
                    version,
                    "tx",
                    producer,
                    "readers",
                    ("", -1),
                    orders(6),
                )
                .await;
                assert_eq!(txn_commit_codes(&copy), [want], "(ii) v{version}: {copy:?}");
            }
            // (iii) T4 adds another group: the copy for this one is still refused.
            let r = add_offsets(&conn, 520, 3, "tx", producer, "others").await;
            assert_eq!(r.error_code, 0, "{r:?}");
            let copy = txn_offset_commit(&conn, 530, 3, "tx", producer, "readers", ("", -1), orders(6)).await;
            assert_eq!(txn_commit_codes(&copy), [INVALID_TXN_STATE], "(iii) another group: {copy:?}");
            let r = txn_offset_commit(&conn, 535, 3, "tx", producer, "others", ("", -1), orders(3)).await;
            assert_eq!(txn_commit_codes(&r), [0], "(iii) the group added while the transaction was ongoing: {r:?}");
            let r = end_txn_v1_settled(&rt, &conn, 540, producer, true).await;
            assert_eq!(r.error_code, 0, "{r:?}");
            assert_eq!(offset_settles(&rt, "others", 0, 3).await, 3);
            assert_eq!(offset_of(&rt, "readers", 0).await, 12, "the group's offset stays");
            stop(node).await;
        })
    });
}

#[test]
fn txn_offset_commit_v5_needs_no_add_offsets_to_txn() {
    lotse_sim::check_few_seeds(2, |seed| {
        Sim::new(seed).run(|rt| async move {
            let (node, _root) = with_orders_at_0_5(&rt).await;
            let conn = kafka_as(&rt, "c1", KAFKA_ADDR, "alice", "alice-pw").await;
            let producer = init_txn_settled(&rt, &conn, 1, "tx").await;
            let orders = || vec![txn_topic("orders", [0; 16], &[(0, 6)])];
            // Version 5 adds the offsets itself (transaction version 2).
            let r = txn_offset_commit(&conn, 310, 5, "tx", producer, "readers", ("", -1), orders()).await;
            assert_eq!(txn_commit_codes(&r), [0], "{r:?}");
            let r = end_txn_v5_settled(&rt, &conn, 320, producer, true).await;
            assert_eq!(r.error_code, 0, "{r:?}");
            assert_eq!(offset_settles(&rt, "readers", 0, 6).await, 6);
            // A producer of transaction version 2 sends `TxnOffsetCommit` 5 alone.
            let mut p = txn_producer_of(&rt, "p1", "tx-2", 1, testing::TxnVersion::V2).await;
            p.send_offsets("readers", None, &[("orders", 0, 8)]).await.unwrap();
            p.commit().await.unwrap();
            assert_eq!(offset_settles(&rt, "readers", 0, 8).await, 8);
            stop(node).await;
        })
    });
}

#[test]
fn add_offsets_and_txn_offset_commit_check_the_producer_id_and_epoch() {
    lotse_sim::check_few_seeds(2, |seed| {
        Sim::new(seed).run(|rt| async move {
            let (node, _root) = with_orders_at_0_5(&rt).await;
            let conn = kafka_as(&rt, "c1", KAFKA_ADDR, "alice", "alice-pw").await;
            let first = init_txn_settled(&rt, &conn, 1, "tx").await;
            let second = init_txn_settled(&rt, &conn, 300, "tx").await;
            assert_eq!(second, (first.0, first.1 + 1));
            let orders = || vec![txn_topic("orders", [0; 16], &[(0, 6)])];
            // Another producer id, and a transactional id nobody initialised.
            let r = add_offsets(&conn, 600, 3, "tx", (first.0 + 1000, second.1), "readers").await;
            assert_eq!(r.error_code, INVALID_PRODUCER_ID_MAPPING, "{r:?}");
            let r = add_offsets(&conn, 601, 3, "unknown-tx", second, "readers").await;
            assert_eq!(r.error_code, INVALID_PRODUCER_ID_MAPPING, "{r:?}");
            let r =
                txn_offset_commit(&conn, 602, 5, "tx", (first.0 + 1000, second.1), "readers", ("", -1), orders()).await;
            assert_eq!(txn_commit_codes(&r), [INVALID_PRODUCER_ID_MAPPING], "{r:?}");
            // The fenced instance: PRODUCER_FENCED from AddOffsetsToTxn 2, INVALID_PRODUCER_EPOCH before and always
            // for TxnOffsetCommit.
            for (version, code) in
                [(0, INVALID_PRODUCER_EPOCH), (1, INVALID_PRODUCER_EPOCH), (2, PRODUCER_FENCED), (4, PRODUCER_FENCED)]
            {
                let r = add_offsets(&conn, 610 + i32::from(version), version, "tx", first, "readers").await;
                assert_eq!(r.error_code, code, "v{version}: {r:?}");
            }
            for version in [0, 5] {
                let r = txn_offset_commit(
                    &conn,
                    620 + i32::from(version),
                    version,
                    "tx",
                    first,
                    "readers",
                    ("", -1),
                    orders(),
                )
                .await;
                assert_eq!(txn_commit_codes(&r), [INVALID_PRODUCER_EPOCH], "v{version}: {r:?}");
            }
            // The current one: an ongoing transaction answers at once.
            for i in 0..2 {
                let r = add_offsets(&conn, 630 + i, 4, "tx", second, "readers").await;
                assert_eq!(r.error_code, 0, "{r:?}");
            }
            let r = txn_offset_commit(&conn, 640, 4, "tx", second, "readers", ("", -1), orders()).await;
            assert_eq!(txn_commit_codes(&r), [0], "{r:?}");
            stop(node).await;
        })
    });
}

#[test]
fn offset_fetch_with_require_stable_answers_unstable_while_a_transaction_holds_offsets() {
    lotse_sim::check_few_seeds(2, |seed| {
        Sim::new(seed).run(|rt| async move {
            let (node, _root) = with_orders_at_0_5(&rt).await;
            let mut s = simple(&rt, "s", "readers");
            let ids = s.topic_ids(["orders"].into_iter()).await.unwrap();
            let names: BTreeMap<[u8; 16], String> = ids.iter().map(|(n, id)| (*id, n.clone())).collect();
            let listed: &[(&str, &[i32])] = &[("orders", &[0])];
            let ask = async |s: &mut ClassicMember<SimRuntime>, version: i16, stable: bool| {
                s.versions.fetch = version;
                let r = s.fetch_offsets(&[("readers", Some(listed))], stable, &ids).await.unwrap();
                let got = testing::committed_offsets(&r, version, &names);
                let p = orders_at(&got[0].1, 0).clone();
                (p.error_code, p.offset)
            };
            let mut p = txn_producer(&rt, "p1", "tx", 1).await;
            p.send_offsets("readers", None, &[("orders", 0, 3)]).await.unwrap();
            for version in [7, 8, 10] {
                assert_eq!(ask(&mut s, version, true).await.0, UNSTABLE_OFFSET_COMMIT, "v{version}");
            }
            assert_eq!(ask(&mut s, 8, false).await, (0, -1), "without the flag: nothing committed yet");
            p.commit().await.unwrap();
            let mut stable = (UNSTABLE_OFFSET_COMMIT, -1);
            for _ in 0..200 {
                stable = ask(&mut s, 8, true).await;
                if stable.0 != UNSTABLE_OFFSET_COMMIT {
                    break;
                }
                rt.sleep(TICK * 5).await;
            }
            assert_eq!(stable, (0, 3), "the transaction's offset once it committed");
            stop(node).await;
        })
    });
}

#[test]
fn add_offsets_and_txn_offset_commit_need_write_on_the_transactional_id_and_read_on_the_group() {
    lotse_sim::check_few_seeds(2, |seed| {
        Sim::new(seed).run(|rt| async move {
            let (node, root) = with_orders_at_0_5(&rt).await;
            root.create_stream("app-in", 1, 1).await.unwrap();
            let tenant = lotse_server::DEFAULT_TENANT;
            let app = |who: &str, role| RoleBindingData { prefix: "app-".into(), ..user_binding(who, role, tenant) };
            let bindings = vec![
                // Bob reads, but may not write the transactional id.
                user_binding("bob", role::CONSUMER, tenant),
                // Carol writes it, but may not read the group.
                user_binding("carol", role::PRODUCER, tenant),
                user_binding("carol", role::VIEWER, tenant),
                // Dave writes it and reads groups and topics under `app-`, and sees `orders`.
                user_binding("dave", role::PRODUCER, tenant),
                user_binding("dave", role::VIEWER, tenant),
                app("dave", role::CONSUMER),
            ];
            root.alter_role_bindings(bindings, Vec::new()).await.unwrap();
            rt.sleep(TICK * 20).await;
            let orders = || vec![txn_topic("orders", [0; 16], &[(0, 6)])];
            let bob = kafka_as(&rt, "c1", KAFKA_ADDR, "bob", "bob-pw").await;
            let r = add_offsets(&bob, 1, 4, "tx", (1, 0), "readers").await;
            assert_eq!(r.error_code, TRANSACTIONAL_ID_AUTHORIZATION_FAILED, "{r:?}");
            let r = txn_offset_commit(&bob, 2, 5, "tx", (1, 0), "readers", ("", -1), orders()).await;
            assert_eq!(txn_commit_codes(&r), [TRANSACTIONAL_ID_AUTHORIZATION_FAILED], "{r:?}");
            assert!(denied_in_audit(&rt, &root, "user:bob", "AddOffsetsToTxn", "tx").await, "audited");
            let carol = kafka_as(&rt, "c2", KAFKA_ADDR, "carol", "carol-pw").await;
            let r = add_offsets(&carol, 1, 4, "tx", (1, 0), "readers").await;
            assert_eq!(r.error_code, GROUP_AUTHORIZATION_FAILED, "{r:?}");
            let r = txn_offset_commit(&carol, 2, 5, "tx", (1, 0), "readers", ("", -1), orders()).await;
            assert_eq!(txn_commit_codes(&r), [GROUP_AUTHORIZATION_FAILED], "{r:?}");
            assert!(denied_in_audit(&rt, &root, "user:carol", "AddOffsetsToTxn", "readers").await, "audited");
            // Each topic on its own: read, seen but not readable, and not seen at all.
            let dave = kafka_as(&rt, "c3", KAFKA_ADDR, "dave", "dave-pw").await;
            let producer = init_txn_settled(&rt, &dave, 10, "tx").await;
            let topics = vec![
                txn_topic("app-in", [0; 16], &[(0, 1)]),
                txn_topic("orders", [0; 16], &[(0, 1)]),
                txn_topic("nope", [0; 16], &[(0, 1)]),
            ];
            let r = txn_offset_commit(&dave, 300, 5, "tx", producer, "app-g", ("", -1), topics).await;
            assert_eq!(txn_commit_codes(&r), [0, TOPIC_AUTHORIZATION_FAILED, UNKNOWN_TOPIC_OR_PARTITION], "{r:?}");
            assert!(denied_in_audit(&rt, &root, "user:dave", "AddOffsetsToTxn", "orders").await, "audited");
            stop(node).await;
        })
    });
}

#[test]
fn txn_offset_commit_v6_names_topics_by_id() {
    lotse_sim::check_few_seeds(2, |seed| {
        Sim::new(seed).run(|rt| async move {
            let (node, _root) = with_orders_at_0_5(&rt).await;
            let mut s = simple(&rt, "s", "readers");
            let id = s.topic_ids(["orders"].into_iter()).await.unwrap()["orders"];
            let conn = kafka_as(&rt, "c1", KAFKA_ADDR, "alice", "alice-pw").await;
            let producer = init_txn_settled(&rt, &conn, 1, "tx").await;
            let topics = vec![txn_topic("", id, &[(0, 7)]), txn_topic("", [7; 16], &[(0, 1)])];
            let r = txn_offset_commit(&conn, 300, 6, "tx", producer, "readers", ("", -1), topics).await;
            assert_eq!(txn_commit_codes(&r), [0, UNKNOWN_TOPIC_ID], "{r:?}");
            assert_eq!(r.topics[0].topic_id, id, "{r:?}");
            assert_eq!(r.topics[1].topic_id, [7; 16], "{r:?}");
            // Below version 6 an unknown name is `UNKNOWN_TOPIC_OR_PARTITION`.
            let r = txn_offset_commit(
                &conn,
                301,
                5,
                "tx",
                producer,
                "readers",
                ("", -1),
                vec![txn_topic("nope", [0; 16], &[(0, 1)])],
            )
            .await;
            assert_eq!(txn_commit_codes(&r), [UNKNOWN_TOPIC_OR_PARTITION], "{r:?}");
            assert_eq!(r.topics[0].name, "nope");
            let r = end_txn_v5_settled(&rt, &conn, 310, producer, true).await;
            assert_eq!(r.error_code, 0, "{r:?}");
            assert_eq!(offset_settles(&rt, "readers", 0, 7).await, 7);
            stop(node).await;
        })
    });
}

#[test]
fn add_offsets_and_txn_offset_commit_while_0_4_is_in_force_are_refused_and_nothing_is_written() {
    lotse_sim::check_few_seeds(2, |seed| {
        Sim::new(seed).run(|rt| async move {
            use lotse_proto::cluster_version::of;
            let old = lotse_server::version::Versions { release: "0.4.2".into(), oldest: of(0, 3), newest: of(0, 4) };
            let host = rt.node("n1").with_identity(Some(PeerIdentity::Node(1)));
            let node = node_at(&rt, &host, old).await;
            let root = native(&rt, "admin", "alice", "alice-pw", lotse_server::DEFAULT_TENANT);
            root.create_stream("orders", 1, 1).await.unwrap();
            cluster_version_is(&rt, &root, of(0, 4)).await;
            rt.sleep(TICK * 20).await;
            let mut s = simple(&rt, "s", "readers");
            let id = s.topic_ids(["orders"].into_iter()).await.unwrap()["orders"];
            let before = node.handle().status(COORDINATOR_GROUP).unwrap();
            let conn = kafka_as(&rt, "c1", KAFKA_ADDR, "alice", "alice-pw").await;
            for version in 0..=4 {
                let r = add_offsets(&conn, 1 + i32::from(version), version, "tx", (1, 0), "readers").await;
                assert_eq!(r.error_code, UNSUPPORTED_VERSION, "version {version}: {r:?}");
            }
            for version in 0..=6 {
                let topic =
                    if version >= 6 { txn_topic("", id, &[(0, 1)]) } else { txn_topic("orders", [0; 16], &[(0, 1)]) };
                let r = txn_offset_commit(
                    &conn,
                    10 + i32::from(version),
                    version,
                    "tx",
                    (1, 0),
                    "readers",
                    ("", -1),
                    vec![topic],
                )
                .await;
                assert_eq!(txn_commit_codes(&r), [UNSUPPORTED_VERSION], "version {version}: {r:?}");
            }
            rt.sleep(TICK * 50).await;
            let after = node.handle().status(COORDINATOR_GROUP).unwrap();
            assert_eq!((after.commit, after.applied), (before.commit, before.applied), "nothing was written");
            stop(node).await;
        })
    });
}

/// A Kafka client signed in as alice on node 1's listener, from `host`.
fn kafka_client(rt: &SimRuntime, host: &str) -> testing::Client<SimRuntime> {
    let mut config = testing::Config::new(vec![KAFKA_ADDR.to_string()], "alice", "alice-pw");
    config.retry_for = Duration::from_secs(10);
    testing::Client::connect(rt.node(host), config)
}

/// One read_committed fetch of partition 0 of `topic` from `offset`, as Kafka's consumer sends it.
async fn committed_fetch(conn: &SimConn, correlation_id: i32, topic: &str, offset: i64) -> PartitionData {
    let mut req = fetch_of(topic, 0, offset, 1 << 20);
    req.isolation_level = 1;
    fetched(&kafka_fetch(conn, correlation_id, 12, &req).await).clone()
}

/// The values of `records`.
fn kafka_values(records: &[testing::KafkaRecord]) -> Vec<String> {
    records.iter().map(|r| String::from_utf8(r.value.clone().unwrap_or_default()).unwrap()).collect()
}

/// The base offsets of the segment files of the groups of `node` but the fixed ones (metadata, coordinator, audit)
/// on `disk`, its host, sorted: the last is the active segment's.
async fn stream_segment_bases(node: &Node<SimRuntime>, disk: &SimRuntime) -> Vec<u64> {
    use lotse_rt::Disk;
    let mut bases = Vec::new();
    for g in node.handle().statuses().into_keys().filter(|g| *g > AUDIT) {
        let dir = std::path::PathBuf::from("groups").join(g.to_string()).join("log");
        for p in disk.list(&dir).await.unwrap_or_default() {
            if p.extension().is_some_and(|e| e == "log")
                && let Some(base) = p.file_stem().and_then(|s| s.to_str()).and_then(|s| s.parse().ok())
            {
                bases.push(base);
            }
        }
    }
    bases.sort();
    bases
}

#[test]
fn a_read_committed_fetch_stops_at_an_open_transaction_and_reads_on_after_its_commit() {
    lotse_sim::check_few_seeds(2, |seed| {
        Sim::new(seed).run(|rt| async move {
            let (node, _root) = with_orders_at_0_5(&rt).await;
            let mut plain = kafka_client(&rt, "c1");
            plain.produce("orders", 0, &[Bytes::from_static(b"before")]).await.unwrap();
            let mut p = txn_producer(&rt, "p1", "tx", 1).await;
            let first = p.produce("orders", 0, &[Bytes::from_static(b"in-txn")]).await.unwrap();
            let after = plain.produce("orders", 0, &[Bytes::from_static(b"after")]).await.unwrap();
            assert!(after > first);
            let conn = kafka_as(&rt, "c2", KAFKA_ADDR, "alice", "alice-pw").await;
            let o = committed_fetch(&conn, 1, "orders", 0).await;
            assert_eq!((o.last_stable_offset, o.high_watermark), (first, after + 1), "{o:?}");
            let batches = kafka_batches(o.records.as_deref().unwrap_or_default());
            assert!(batches.iter().all(|b| b.next_offset() <= first), "nothing at or past the open transaction");
            let mut reader = kafka_client(&rt, "c3");
            assert_eq!(kafka_values(&reader.fetch_committed("orders", 0, 0).await.unwrap()), ["before"]);
            assert!(reader.fetch_committed("orders", 0, first).await.unwrap().is_empty(), "it waits at {first}");
            p.commit().await.unwrap();
            let mut seen = Vec::new();
            for _ in 0..100 {
                seen = kafka_values(&reader.fetch_committed("orders", 0, 0).await.unwrap());
                if seen.len() == 3 {
                    break;
                }
                rt.sleep(TICK * 5).await;
            }
            assert_eq!(seen, ["before", "in-txn", "after"]);
            let o = committed_fetch(&conn, 2, "orders", 0).await;
            assert_eq!(o.last_stable_offset, o.high_watermark, "everything is decided");
            assert_eq!(o.aborted_transactions, Some(Vec::new()), "nothing aborted");
            stop(node).await;
        })
    });
}

/// Review Focus 5: a transaction its producer abandons holds a read_committed consumer back only until its
/// timeout, also when its first batch lies in a segment that rolled since.
#[test]
fn a_hanging_kafka_transaction_holds_the_lso_only_until_its_timeout() {
    lotse_sim::check_few_seeds(3, |seed| {
        Sim::new(seed).run(|rt| async move {
            // Node 1 on a host kept here, so the test sees its segment files.
            rt.net().verify_peers(true);
            let host = rt.node("n1").with_identity(Some(PeerIdentity::Node(1)));
            let node =
                Node::start(host.clone(), config_with(vec![listener(lotse_server::DEFAULT_TENANT)]), |_| Nothing);
            let node = node.await.unwrap();
            rt.sleep(TICK * 50).await;
            let root = native(&rt, "admin", "alice", "alice-pw", lotse_server::DEFAULT_TENANT);
            root.create_stream("orders", 1, 1).await.unwrap();
            rt.sleep(TICK * 20).await;
            kafka_groups_on(&rt, &root).await;
            // The shortest segment age a stream takes is a minute, counted from when the replica sees the age on a
            // non-empty active segment: the term's first entry is there already, so the age runs from this change,
            // and the segment rolls a few seconds into a transaction begun 57 s later.
            root.alter_configs("orders", &[("segment.ms", "60000")], &[]).await.unwrap();
            rt.sleep(TICK * 20).await;
            let mut plain = kafka_client(&rt, "c1");
            plain.produce("orders", 0, &[Bytes::from_static(b"before")]).await.unwrap();
            rt.sleep(Duration::from_secs(57)).await;
            // The coordinator times the transaction from when it began, before its first batch was written.
            let begun = rt.now();
            let mut config = testing::Config::new(vec![KAFKA_ADDR.to_string()], "alice", "alice-pw");
            config.retry_for = Duration::from_secs(10);
            let client = testing::Client::connect(rt.node("p1"), config);
            let mut p = testing::TxnProducer::init(client, "tx", 5_000, testing::TxnVersion::V1).await.unwrap();
            let producer_id = p.producer().0;
            let first = p.produce("orders", 0, &[Bytes::from_static(b"hanging")]).await.unwrap();
            let started = rt.now();
            // The producer goes away without a word.
            drop(p);
            // The segment holding the first batch is sealed: a segment starts at or below it, and the active one
            // after it.
            let first_u = u64::try_from(first).unwrap();
            loop {
                let bases = stream_segment_bases(&node, &host).await;
                if bases.last().is_some_and(|active| *active > first_u) {
                    assert!(bases.iter().any(|b| *b <= first_u), "a sealed segment holds {first}: {bases:?}");
                    break;
                }
                assert!(
                    rt.now() - started < Duration::from_secs(4),
                    "the segment of {first} never rolled with it inside: {bases:?}"
                );
                rt.sleep(TICK * 10).await;
            }
            let after = plain.produce("orders", 0, &[Bytes::from_static(b"after")]).await.unwrap();
            let conn = kafka_as(&rt, "c2", KAFKA_ADDR, "alice", "alice-pw").await;
            let o = committed_fetch(&conn, 1, "orders", 0).await;
            assert_eq!(o.last_stable_offset, first, "the open transaction holds the reader: {o:?}");
            let mut reader = kafka_client(&rt, "c3");
            assert_eq!(kafka_values(&reader.fetch_committed("orders", 0, 0).await.unwrap()), ["before"]);
            assert!(reader.fetch_committed("orders", 0, first).await.unwrap().is_empty());
            assert!(rt.now() - started < Duration::from_secs(5), "checked within the timeout");
            // The coordinator aborts it once the timeout passed.
            let mut o = o;
            for i in 0..300 {
                o = committed_fetch(&conn, 10 + i, "orders", first).await;
                if o.last_stable_offset > after {
                    break;
                }
                rt.sleep(TICK * 10).await;
            }
            assert!(o.last_stable_offset > after, "the reader moves past the abandoned transaction: {o:?}");
            assert!(rt.now() - begun >= Duration::from_secs(5), "not before the timeout");
            let listed: Vec<(i64, i64)> =
                o.aborted_transactions.iter().flatten().map(|a| (a.producer_id, a.first_offset)).collect();
            assert_eq!(listed, [(producer_id, first)], "the abandoned transaction is listed as aborted");
            let mut seen = Vec::new();
            let mut position = 0;
            while position < o.last_stable_offset {
                let got = reader.fetch_committed("orders", 0, position).await.unwrap();
                let raw = committed_fetch(&conn, 1000 + position as i32, "orders", position).await;
                let next = kafka_batches(raw.records.as_deref().unwrap_or_default()).last().map(|b| b.next_offset());
                seen.extend(kafka_values(&got));
                position = next.expect("a fetch below the stable offset returns a batch");
            }
            assert_eq!(seen, ["before", "after"], "the aborted record is dropped");
            stop(node).await;
        })
    });
}

#[test]
fn aborted_ranges_and_markers_of_both_versions_reach_a_kafka_reader() {
    lotse_sim::check_few_seeds(2, |seed| {
        Sim::new(seed).run(|rt| async move {
            let (node, _root) = with_orders_at_0_5(&rt).await;
            let mut v1 = txn_producer(&rt, "p1", "tx1", 1).await;
            let mut v2 = txn_producer_of(&rt, "p2", "tx2", 1, testing::TxnVersion::V2).await;
            let first1 = v1.produce("orders", 0, &[Bytes::from_static(b"v1-aborted")]).await.unwrap();
            let first2 = v2.produce("orders", 0, &[Bytes::from_static(b"v2-aborted")]).await.unwrap();
            v1.abort().await.unwrap();
            v2.abort().await.unwrap();
            v1.produce("orders", 0, &[Bytes::from_static(b"committed")]).await.unwrap();
            v1.commit().await.unwrap();
            let conn = kafka_as(&rt, "c1", KAFKA_ADDR, "alice", "alice-pw").await;
            let mut o = committed_fetch(&conn, 1, "orders", 0).await;
            for i in 0..100 {
                if o.last_stable_offset == o.high_watermark
                    && kafka_batches(o.records.as_deref().unwrap_or_default()).iter().filter(|b| b.control()).count()
                        == 3
                {
                    break;
                }
                rt.sleep(TICK * 5).await;
                o = committed_fetch(&conn, 2 + i, "orders", 0).await;
            }
            let markers: Vec<(i64, Vec<u8>)> = kafka_batches(o.records.as_deref().unwrap_or_default())
                .into_iter()
                .filter(|b| b.control())
                .map(|b| (b.producer_id, b.records[0].key.clone().unwrap_or_default()))
                .collect();
            let (abort, commit) = (vec![0, 0, 0, 0], vec![0, 0, 0, 1]);
            let mut expected =
                vec![(v1.producer().0, abort.clone()), (v2.producer().0, abort), (v1.producer().0, commit)];
            // The two aborts may be decided in either order.
            if markers.first().is_some_and(|m| m.0 == v2.producer().0) {
                expected.swap(0, 1);
            }
            assert_eq!(markers, expected, "every marker is Kafka's control batch");
            let mut listed: Vec<(i64, i64)> =
                o.aborted_transactions.iter().flatten().map(|a| (a.producer_id, a.first_offset)).collect();
            listed.sort_by_key(|a| a.1);
            assert_eq!(listed, [(v1.producer().0, first1), (v2.producer().0, first2)]);
            let mut reader = kafka_client(&rt, "c2");
            assert_eq!(kafka_values(&reader.fetch_committed("orders", 0, 0).await.unwrap()), ["committed"]);
            stop(node).await;
        })
    });
}

#[test]
fn read_uncommitted_answers_no_aborted_transactions() {
    lotse_sim::check_few_seeds(2, |seed| {
        Sim::new(seed).run(|rt| async move {
            let (node, _root) = with_orders_at_0_5(&rt).await;
            let mut p = txn_producer(&rt, "p1", "tx", 1).await;
            let first = p.produce("orders", 0, &[Bytes::from_static(b"aborted")]).await.unwrap();
            p.abort().await.unwrap();
            let conn = kafka_as(&rt, "c1", KAFKA_ADDR, "alice", "alice-pw").await;
            let mut committed = committed_fetch(&conn, 1, "orders", 0).await;
            for i in 0..100 {
                if committed.last_stable_offset == committed.high_watermark {
                    break;
                }
                rt.sleep(TICK * 5).await;
                committed = committed_fetch(&conn, 2 + i, "orders", 0).await;
            }
            let listed: Vec<(i64, i64)> =
                committed.aborted_transactions.iter().flatten().map(|a| (a.producer_id, a.first_offset)).collect();
            assert_eq!(listed, [(p.producer().0, first)], "read_committed lists it");
            let o = fetched(&kafka_fetch(&conn, 500, 12, &fetch_of("orders", 0, 0, 1 << 20)).await).clone();
            assert_eq!(o.aborted_transactions, None, "read_uncommitted answers null: {o:?}");
            assert_eq!(
                kafka_values(&testing::records_of(o.records.as_deref().unwrap_or_default()).unwrap()),
                ["aborted"]
            );
            let mut reader = kafka_client(&rt, "c2");
            assert_eq!(reader.fetch_raw("orders", 0, 0).await.unwrap().aborted_transactions, None);
            stop(node).await;
        })
    });
}

// The Kafka transactions simulation (ADR 0155): transactional producers of both transaction versions, fenced
// instances, abandoned transactions and consume-transform-produce under faults.

mod transactions_simulation {
    //! Three nodes with Kafka listeners host `alpha` and `beta`, three partitions each, and `input`, three
    //! partitions, all replicated three times. Four transactional producers (`lotse_kafka::testing::TxnProducer`),
    //! two of Kafka's transaction version 1 and two of version 2, each with its own transactional id, run one
    //! transaction after another of one to four batches over both topics, committing most and aborting some; now and
    //! then one starts a second instance of its transactional id while a transaction is open, which opens a
    //! transaction of its own while the first goes on as a zombie (a produce, a commit), and now and then one leaves a
    //! transaction open past its timeout before it asks to commit.
    //! A consume-transform-producer per version reads `input` as the only member of a classic group, writes what it
    //! read to `alpha` and `beta` and commits its group's offsets in the same transaction. A plain producer adds to
    //! `input`, and a reader reads `alpha` and `beta` read_committed. All of it runs over the simulated network
    //! while frames sent for a while are delayed past a request's timeout, pairs of hosts (clients included) are cut
    //! apart, nodes lose power (half the time the coordinator
    //! group's leader, half the time in the middle of a write) and restart, the coordinator group's leader hands its
    //! groups over and restarts, and partitions' leaders are moved to other nodes. Afterwards the network heals, a
    //! plain marker is produced to every partition, and every partition is read up to it.
    //!
    //! Checked, by an oracle written here from Kafka's rules and what the clients were told:
    //! - (a) after the faults stop, a read_committed reader of every partition sees each transaction whose commit
    //!   was answered 0 whole, none whose commit was never asked for or was refused before it was written, and each
    //!   transaction whose outcome the client does not know whole or not at all, across partitions and topics;
    //!   no record is there twice, and none that no transaction sent. One exception, for Kafka's transaction version
    //!   1 only: a transaction that a late copy of an earlier transaction's `EndTxn` of the same instance may have
    //!   reached while it was open (`Txn::late_commit`, `Txn::late_abort`) may be decided in part by that copy: a
    //!   commit's copy may make any part visible unless its own commit was answered 0, and its records seen before
    //!   its client asked to commit (d); an abort's copy may leave any part of a commit unseen; either may leave its
    //!   inputs without output, or with it twice, in (c), and its markers deciding as the copy did in (e). Likewise a
    //!   late copy of an earlier transaction's `TxnOffsetCommit` (or `AddOffsetsToTxn`) of the same version-1
    //!   instance may join a transaction that `AddOffsetsToTxn` gave the same group, as Kafka's version-1
    //!   verification takes it (`Txn::late_offsets`; a transaction that did not add the group refuses it, ADR 0155):
    //!   if that transaction commits, the group's offset may fall back to the copy's, and the inputs from there up
    //!   to where it stood may be transformed twice or lie above it in (c);
    //! - (b) no record a fenced instance sent after the instance that fenced it was initialised is visible, and
    //!   nothing a fenced instance asks for afterwards (a produce, a commit) is answered 0;
    //! - (c) each input record below the group's committed offset is in the transformed output exactly once among
    //!   committed records, none at or above it, with the value it was read with; every committed offset a
    //!   consume-transform-producer read, during the faults and after, has the output of everything below it from
    //!   transactions it asked to commit before it read the offset, and a group's committed offsets never fall;
    //! - (d) every record a read_committed answer returns during the faults lies below the answer's last stable
    //!   offset, comes from a transaction its client had asked to commit before the answer came, and is in the
    //!   partition after the faults;
    //! - (e) every version-1 instance writes its batches and its decisions' markers at the epoch it was initialised
    //!   with, so the epoch stays fixed between fencings, and every version-2 `EndTxn` answered 0 names the next
    //!   epoch, one higher, at which the transaction's markers are written.
    //!
    //! Counted per run and printed with the seed under `LOTSE_SIM_STATS`, with every check a late copy excused by
    //! name and how many lost copies there were: commits, aborts, fencings, timeouts,
    //! same-epoch (version-1) markers that reached a partition again (`NodeHandle::markers_again`), and coordinator
    //! failovers (new terms of the coordinator group's leader). `LOTSE_SIM_TRACE` prints what the clients do.

    use std::collections::{BTreeMap, BTreeSet, VecDeque};
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::sync::{Arc, Mutex};
    use std::time::Duration;

    use bytes::Bytes;
    use lotse_client::{Client, ClientConfig, Credentials};
    use lotse_kafka::testing::{self, ClassicMember, KafkaError, TxnProducer, TxnVersion};
    use lotse_log::LogConfig;
    use lotse_raft::NodeId;
    use lotse_rt::{Clock, Instant, PeerIdentity, Rng, Spawn};
    use lotse_server::{Node, NodeConfig, NodeHandle};
    use lotse_sim::{Sim, SimRuntime, check_seeds};

    use super::{COORDINATOR_GROUP, KBatch, Nothing, TICK, cluster_version_is, config_with, kafka_batches, listener};

    const NODES: NodeId = 3;
    const KAFKA: [&str; 3] = ["n1:9092", "n2:9092", "n3:9092"];
    /// The topics transactions write to, three partitions each.
    const TOPICS: [&str; 2] = ["alpha", "beta"];
    const INPUT: &str = "input";
    const PARTITIONS: i32 = 3;
    /// The transaction timeout every producer asks for.
    const TXN_TIMEOUT_MS: i32 = 2_000;
    /// While the network is slow, a frame takes from 300 ms to just under this to arrive ([`run`]).
    const SLOW_LATENCY_MS: u64 = 1_500;
    const CLASSIC_SESSION_MS: i32 = 6_000;
    const CLASSIC_REBALANCE_MS: i32 = 3_000;

    // Kafka's error numbers.
    const ILLEGAL_GENERATION: i16 = 22;
    const UNKNOWN_MEMBER_ID: i16 = 25;
    const REBALANCE_IN_PROGRESS: i16 = 27;
    const INVALID_PRODUCER_EPOCH: i16 = 47;
    const INVALID_TXN_STATE: i16 = 48;
    const INVALID_PRODUCER_ID_MAPPING: i16 = 49;
    const PRODUCER_FENCED: i16 = 90;

    /// What a coordinator answers a producer whose transaction or epoch is over: its decision, its timeout or a
    /// newer instance ended it.
    fn over(code: i16) -> bool {
        matches!(code, INVALID_PRODUCER_EPOCH | INVALID_TXN_STATE | INVALID_PRODUCER_ID_MAPPING | PRODUCER_FENCED)
    }

    type Partition = (String, i32);

    fn kafka_config() -> testing::Config {
        testing::Config {
            request_timeout: Duration::from_millis(800),
            retry_for: Duration::from_millis(1_500),
            backoff: Duration::from_millis(20),
            produce_timeout: Duration::from_millis(500),
            ..testing::Config::new(KAFKA.iter().map(|a| a.to_string()).collect(), "alice", "alice-pw")
        }
    }

    fn node_config(id: NodeId, log: LogConfig) -> NodeConfig {
        let peers: BTreeMap<NodeId, String> = (1..=NODES).map(|i| (i, format!("n{i}:7000"))).collect();
        NodeConfig {
            id,
            listen: peers[&id].clone(),
            peers,
            log,
            client_listen: Some(format!("n{id}:9000")),
            client_addrs: (1..=NODES).map(|i| (i, format!("n{i}:9000"))).collect(),
            ..config_with(vec![listener(lotse_server::DEFAULT_TENANT)])
        }
    }

    fn trace(rt: &SimRuntime, what: impl std::fmt::Display) {
        if std::env::var_os("LOTSE_SIM_TRACE").is_some() {
            eprintln!("{:?} {what}", rt.now());
        }
    }

    /// How a transaction ended, as far as its client can tell.
    #[derive(Debug, Clone, Copy, PartialEq, Eq)]
    enum End {
        /// Still running.
        Running,
        /// Its commit was answered 0.
        Committed,
        /// Its abort was answered 0.
        Aborted,
        /// Never committed: no commit was asked for, or the commit was refused before anything was written, or a
        /// newer instance ended it first.
        NotCommitted,
        /// A commit was asked for and its outcome is not known.
        Unknown,
    }

    /// One batch a transaction sent.
    #[derive(Debug, Clone)]
    struct Sent {
        partition: Partition,
        values: Vec<String>,
        at: Instant,
        /// `Some(true)` answered 0, `Some(false)` certainly not written, `None` not known.
        acked: Option<bool>,
    }

    /// The offsets a `send_offsets` carries: group, input partition, the position its transaction read from, offset.
    type Offsets = (&'static str, i32, i64, i64);

    #[derive(Debug, Clone)]
    struct Txn {
        instance: usize,
        /// The producer id and epoch its batches carry.
        producer: (i64, i16),
        batches: Vec<Sent>,
        /// When its client asked to commit it.
        commit_at: Option<Instant>,
        end: End,
        /// The epoch its markers must carry, once its client's own `EndTxn` was answered 0.
        marker_epoch: Option<i16>,
        /// The consume-transform-producer's group, input partition and the offset it commits.
        ctp: Option<(&'static str, i32, i64)>,
        /// Whether a late copy of an earlier transaction's `EndTxn` asking to commit may have reached the coordinator
        /// while this one was open (Kafka's transaction version 1 only; ADR 0155). A version-1 instance keeps its
        /// producer id and epoch from one transaction to the next, and its `EndTxn` names nothing else, so the
        /// coordinator cannot tell a copy of an earlier transaction's `EndTxn` from one of the open transaction's, as
        /// Kafka's `endTransactionWithTV1` cannot. When an earlier transaction of the same instance sent an `EndTxn`
        /// whose answer never came (the call may still have been answered 0 by a retry), that copy may reach the
        /// coordinator later, until [`settled`] says that no request of its host can any more; a transaction that began
        /// before then may be open when it arrives, and the copy decides it there and then, with whatever partitions it
        /// holds at that moment. The instance's own later requests start a new transaction at the same epoch, which the
        /// client still counts as this one. A commit's copy makes the partitions held so far visible: unless its own
        /// commit was answered 0 (then the rest follows, and it is whole), any part of it may be visible, and seen
        /// before its client asked to commit. Version 2 raises the epoch with every `EndTxn`, so a late copy is fenced,
        /// and its transactions are never marked.
        late_commit: bool,
        /// The same for a late copy asking to abort: it aborts the partitions held so far, so a commit answered 0
        /// leaves only those added after it visible, and an unknown outcome any part; nothing becomes visible that
        /// its client did not ask to commit.
        late_abort: bool,
        /// The offsets of an earlier transaction's `send_offsets` of the same version-1 instance, `(group, input
        /// partition, the position it read from, offset)`, a late copy of which may have joined this one while it was open, until [`settled`] says
        /// that none can any more: Kafka's version-1 verification takes a `TxnOffsetCommit` once the transaction holds
        /// the group's offsets partition, and the producer id and epoch are the same, so the copy's offsets commit or
        /// abort with this transaction. Lotse takes it only in a transaction that `AddOffsetsToTxn` gave the group, as
        /// Kafka does (ADR 0155); the oracle does not narrow it down to those. Version 2 raises the epoch with every
        /// `EndTxn`, so a late copy is fenced, and its transactions are never marked.
        late_offsets: Vec<Offsets>,
        /// The order in which it began, and how many transactions had begun when its client ended it.
        seq: u64,
        ended_seq: Option<u64>,
    }

    impl Txn {
        /// Whether a late copy of an earlier `EndTxn` may have decided a part of it.
        fn late(&self) -> bool {
            self.late_commit || self.late_abort
        }
    }

    /// One initialised producer instance of a transactional id.
    #[derive(Debug, Clone)]
    struct Instance {
        slot: &'static str,
        version: TxnVersion,
        producer: (i64, i16),
        /// When the next instance of its transactional id was initialised.
        fenced_at: Option<Instant>,
        /// The requests of its `EndTxn` calls whose answer never came and that may still reach the coordinator,
        /// each with when it was sent and whether it asked to commit ([`Txn::late_commit`], [`Txn::late_abort`]);
        /// emptied when a transaction begins once [`settled`] says none can any more.
        late_copies: Vec<(Instant, bool)>,
        /// The same for its `send_offsets` calls: when, and the offsets the copy carries ([`Txn::late_offsets`]).
        late_offsets: Vec<(Instant, Offsets)>,
    }

    #[derive(Debug, Default)]
    struct Stats {
        commits: u64,
        aborts: u64,
        fencings: u64,
        timeouts: u64,
        abandoned: u64,
        abandoned_committed: u64,
        unknown: u64,
        not_committed: u64,
        /// Version-1 transactions a late `EndTxn` asking to commit, or to abort, may have decided
        /// ([`Txn::late_commit`], [`Txn::late_abort`]).
        late_commits: u64,
        late_aborts: u64,
        /// `EndTxn` calls of version-1 instances that sent a request whose answer never came.
        lost_ends: u64,
        /// Version-1 transactions a late copy of an earlier `send_offsets` may have joined ([`Txn::late_offsets`]), and
        /// the `send_offsets` calls of version-1 instances that sent a request whose answer never came.
        late_offset_txns: u64,
        lost_offsets: u64,
        /// The longest a lost `EndTxn` of a version-1 instance had been sent when a transaction of the instance began
        /// while it could still arrive ([`settled`]): how long the copies the oracle had to allow for stayed live.
        longest_live_copy: Duration,
        ctp_commits: u64,
        ctp_refusals: BTreeMap<i16, u64>,
        zombie_codes: BTreeMap<i16, u64>,
        end_codes: BTreeMap<i16, u64>,
        produce_codes: BTreeMap<i16, u64>,
        reads: u64,
        offsets_read: u64,
        inputs: u64,
        moves: u64,
    }

    /// Everything the clients were told, and the oracle's running checks.
    #[derive(Debug, Default)]
    struct Book {
        txns: BTreeMap<String, Txn>,
        /// Each value sent, to its transaction.
        owner: BTreeMap<String, String>,
        instances: Vec<Instance>,
        /// Each transactional id's newest instance.
        latest: BTreeMap<&'static str, usize>,
        next_txn: u64,
        /// Transformed values: the group, and the input partition, offset and value they came from.
        outputs: BTreeMap<String, (&'static str, i32, i64, String)>,
        /// (c): committed offsets a consume-transform-producer read, with when.
        observed: Vec<(&'static str, Instant, BTreeMap<i32, i64>)>,
        /// (d): records read_committed answers returned during the faults, with when they came.
        reads: Vec<(Partition, i64, String, Instant)>,
        /// The groups whose consume-transform-producer has joined and read its offsets.
        ready: BTreeSet<&'static str>,
        stats: Stats,
    }

    impl Book {
        /// An instance of `slot` initialised at `now`: the one before it is fenced from now on.
        fn instance(&mut self, slot: &'static str, version: TxnVersion, producer: (i64, i16), now: Instant) -> usize {
            if let Some(&before) = self.latest.get(slot) {
                let b = &mut self.instances[before];
                b.fenced_at.get_or_insert(now);
                // (e): a new instance never reuses an epoch of the producer id it fenced.
                if b.producer.0 == producer.0 {
                    assert!(producer.1 > b.producer.1, "(e) {slot}: {producer:?} after {:?}", b.producer);
                }
            }
            self.instances.push(Instance {
                slot,
                version,
                producer,
                fenced_at: None,
                late_copies: Vec::new(),
                late_offsets: Vec::new(),
            });
            let i = self.instances.len() - 1;
            self.latest.insert(slot, i);
            i
        }

        /// A transaction of `instance` begun at `now`, before its first request; `settled` whether no request its
        /// host sent before now can still be handled ([`settled`]).
        fn begin(&mut self, slot: &str, instance: usize, producer: (i64, i16), now: Instant, settled: bool) -> String {
            self.next_txn += 1;
            let id = format!("{slot}.{:06}", self.next_txn);
            if settled {
                self.instances[instance].late_copies.clear();
                self.instances[instance].late_offsets.clear();
            }
            let i = &self.instances[instance];
            let v1 = i.version == TxnVersion::V1;
            let late = |commit: bool| v1 && i.late_copies.iter().any(|(_, c)| *c == commit);
            let (late_commit, late_abort) = (late(true), late(false));
            if v1 && let Some((sent, _)) = i.late_copies.first() {
                self.stats.longest_live_copy = self.stats.longest_live_copy.max(now - *sent);
            }
            self.stats.late_commits += u64::from(late_commit);
            self.stats.late_aborts += u64::from(late_abort);
            let late_offsets: Vec<Offsets> =
                if v1 { i.late_offsets.iter().map(|(_, o)| *o).collect() } else { Vec::new() };
            if let Some((sent, _)) = i.late_offsets.first().filter(|_| v1) {
                self.stats.longest_live_copy = self.stats.longest_live_copy.max(now - *sent);
            }
            self.stats.late_offset_txns += u64::from(!late_offsets.is_empty());
            let t = Txn {
                instance,
                producer,
                batches: Vec::new(),
                commit_at: None,
                end: End::Running,
                marker_epoch: None,
                ctp: None,
                late_commit,
                late_abort,
                late_offsets,
                seq: self.next_txn,
                ended_seq: None,
            };
            self.txns.insert(id.clone(), t);
            id
        }

        /// A batch about to be sent: its values.
        fn sending(&mut self, id: &str, partition: Partition, n: u64, now: Instant) -> Vec<String> {
            let t = self.txns.get_mut(id).expect("begun");
            let b = t.batches.len();
            let values: Vec<String> = (0..n).map(|i| format!("{id}-{b}-{i}")).collect();
            for v in &values {
                self.owner.insert(v.clone(), id.to_string());
            }
            t.batches.push(Sent { partition, values: values.clone(), at: now, acked: None });
            values
        }

        fn sent(&mut self, id: &str, r: &Result<i64, KafkaError>) {
            let t = self.txns.get_mut(id).expect("begun");
            let b = t.batches.last_mut().expect("sending");
            b.acked = match r {
                Ok(_) => Some(true),
                Err(e) if !e.maybe_written() => Some(false),
                Err(_) => None,
            };
            let code = match r {
                Ok(_) => 0,
                Err(KafkaError::Refused { code, .. }) => *code,
                Err(_) => -1,
            };
            *self.stats.produce_codes.entry(code).or_default() += 1;
        }

        fn fenced(&self, instance: usize) -> bool {
            self.instances[instance].fenced_at.is_some()
        }

        /// The client's own `EndTxn` (`commit` or not) answered `r`; the producer it holds after, and when the call
        /// last sent a request whose answer never came (`TxnProducer::sent_unanswered`).
        fn ended(
            &mut self,
            id: &str,
            commit: bool,
            r: &Result<(), KafkaError>,
            (after, unanswered): ((i64, i16), Option<Instant>),
            abandoned: bool,
        ) -> End {
            let t = self.txns.get_mut(id).expect("begun");
            t.ended_seq = Some(self.next_txn);
            if let Some(sent) = unanswered {
                self.instances[t.instance].late_copies.push((sent, commit));
                self.stats.lost_ends += u64::from(self.instances[t.instance].version == TxnVersion::V1);
            }
            let instance = &self.instances[t.instance];
            let zombie = instance.fenced_at.is_some();
            let code = match r {
                Ok(()) => 0,
                Err(KafkaError::Refused { code, .. }) => *code,
                Err(_) => -1,
            };
            *self.stats.end_codes.entry(code).or_default() += 1;
            if zombie {
                *self.stats.zombie_codes.entry(code).or_default() += 1;
                assert!(r.is_err(), "(b) {id}: the EndTxn of a fenced instance {instance:?} was answered 0");
            } else if over(code) {
                // Only the coordinator's timeout ends a transaction of an instance nobody fenced (an earlier attempt
                // of the same `EndTxn` that acted is answered 0 when asked again).
                self.stats.timeouts += 1;
            }
            t.end = match r {
                Ok(()) => {
                    // (e): version 1 keeps the epoch, version 2 names the next one.
                    let (id0, epoch) = t.producer;
                    match instance.version {
                        TxnVersion::V1 => {
                            assert_eq!(after, t.producer, "(e) {id}: a version-1 EndTxn changes nothing");
                            t.marker_epoch = Some(epoch);
                        }
                        TxnVersion::V2 => {
                            assert_eq!(after, (id0, epoch + 1), "(e) {id}: a version-2 EndTxn names the next epoch");
                            t.marker_epoch = Some(after.1);
                        }
                    }
                    if commit {
                        self.stats.commits += 1;
                        if abandoned {
                            self.stats.abandoned_committed += 1;
                        }
                        if t.ctp.is_some() {
                            self.stats.ctp_commits += 1;
                        }
                        End::Committed
                    } else {
                        self.stats.aborts += 1;
                        End::Aborted
                    }
                }
                Err(KafkaError::Refused { code, maybe_written: false }) => {
                    assert!(over(*code), "{id}: EndTxn answered {code}");
                    self.stats.not_committed += 1;
                    End::NotCommitted
                }
                Err(_) if commit && !zombie => {
                    self.stats.unknown += 1;
                    End::Unknown
                }
                Err(_) => {
                    self.stats.not_committed += 1;
                    End::NotCommitted
                }
            };
            t.end
        }

        /// The transaction's `send_offsets` of `offsets` returned; when it last sent a request whose answer never came
        /// (`TxnProducer::sent_unanswered`), a copy of which may join a later transaction ([`Txn::late_offsets`]).
        fn offsets_sent(&mut self, id: &str, offsets: Offsets, unanswered: Option<Instant>) {
            let t = &self.txns[id];
            let instance = &mut self.instances[t.instance];
            if let Some(sent) = unanswered
                && instance.version == TxnVersion::V1
            {
                instance.late_offsets.push((sent, offsets));
                self.stats.lost_offsets += 1;
            }
        }

        /// A transaction given up before a commit was asked for.
        fn dropped(&mut self, id: &str) {
            let t = self.txns.get_mut(id).expect("begun");
            t.ended_seq.get_or_insert(self.next_txn);
            if t.end == End::Running {
                t.end = End::NotCommitted;
                self.stats.not_committed += 1;
            }
        }
    }

    type Shared = Arc<Mutex<Book>>;

    /// What each node's host runs, for [`settled`]: kept by [`World`] as it starts and stops nodes.
    #[derive(Clone)]
    enum Life {
        /// An instance is starting since then: it may read frames before its handle is known.
        Starting(Instant),
        /// An instance runs since then.
        Running(NodeHandle, Instant),
        /// No instance runs: the last one stopped, its tasks ended.
        Stopped,
    }

    type Lives = Arc<Mutex<BTreeMap<String, Life>>>;

    /// Whether no request `rt`'s host sent before now can still be handled by a node, so none can still decide a
    /// transaction that begins now ([`Txn::late_commit`], [`Txn::late_abort`]). A fact of the run, not a bound on
    /// time: a request goes from the client to a node's main loop in three steps, and each is observed.
    ///
    /// 1. On the network: a frame is on its way until its receiver reads it, or it is lost with a broken connection
    ///    (`SimNet::in_flight_from`), however long the receiver leaves it, also on a connection the client dropped
    ///    after its timeout, whose frames the node still reads.
    /// 2. In the node: a Kafka connection hands each request to the main loop in the step that reads its frame,
    ///    never holding it (`lotse_server`'s `kafka::direction` names no transaction request among those a
    ///    throttled connection holds, which its unit test `transaction_requests_are_never_held` pins), so by
    ///    `SimNet::last_read` a request is in the main loop's queue from when its frame was last read.
    /// 3. The main loop decides a transaction request while it handles it (the coordinator proposes its record
    ///    then, and refuses everything else of that transactional id until the record is decided), and
    ///    `NodeHandle::handled_through` says when it last took requests from its queue that it has all handled
    ///    since. A request read before then was handled. A node instance that stopped handles nothing more: its
    ///    queue went with it, and one that started after the frame was read never had it.
    ///
    /// Any request handled before a transaction's first request was sent decides at most the transactions before it:
    /// what it decides is fixed when it is handled, and its record, if it commits at all, is applied before anything a
    /// later leader of the coordinator group decides, as a leader answers only once it applied an entry of its own
    /// term. The check is coarser than one request: any frame of the host on its way keeps it false, and a version-1
    /// instance's lost copies stay live until a transaction of it begins while this holds.
    fn settled(rt: &SimRuntime, lives: &Lives) -> bool {
        let net = rt.net();
        if net.in_flight_from(rt.host()) {
            return false;
        }
        let lives = lives.lock().unwrap();
        net.last_read(rt.host()).into_iter().all(|(host, read)| match lives.get(&host) {
            Some(Life::Stopped) => true,
            Some(Life::Starting(since)) => read < *since,
            Some(Life::Running(handle, since)) => read < *since || handle.handled_through().is_some_and(|t| t > read),
            None => false,
        })
    }

    async fn init(
        rt: &SimRuntime,
        slot: &'static str,
        version: TxnVersion,
    ) -> Result<TxnProducer<SimRuntime>, KafkaError> {
        let client = testing::Client::connect(rt.clone(), kafka_config());
        TxnProducer::init(client, slot, TXN_TIMEOUT_MS, version).await
    }

    fn pick(rt: &SimRuntime) -> Partition {
        (TOPICS[rt.below(2) as usize].to_string(), rt.below(PARTITIONS as u64) as i32)
    }

    /// Runs transactions under the transactional id `slot`; see the module documentation.
    async fn producer(
        rt: SimRuntime,
        slot: &'static str,
        version: TxnVersion,
        book: Shared,
        lives: Lives,
        stop: Arc<AtomicBool>,
    ) {
        let mut current: Option<(TxnProducer<SimRuntime>, usize)> = None;
        while !stop.load(Ordering::SeqCst) {
            let (mut p, instance) = match current.take() {
                Some(c) => c,
                None => match init(&rt, slot, version).await {
                    Ok(p) => {
                        let i = book.lock().unwrap().instance(slot, version, p.producer(), rt.now());
                        trace(&rt, format!("{slot} instance {i} {:?}", p.producer()));
                        (p, i)
                    }
                    Err(e) => {
                        trace(&rt, format!("{slot} init: {e}"));
                        rt.sleep(Duration::from_millis(100)).await;
                        continue;
                    }
                },
            };
            let quiet = settled(&rt, &lives);
            let id = book.lock().unwrap().begin(slot, instance, p.producer(), rt.now(), quiet);
            let n = 1 + rt.below(4);
            // Now and then a second instance starts while this transaction is open and opens a transaction of its
            // own, and this one goes on.
            let fence_before = rt.chance(1, 8).then(|| rt.below(n));
            let mut next: Option<(TxnProducer<SimRuntime>, usize, Option<String>)> = None;
            let mut failed = false;
            for b in 0..n {
                if fence_before == Some(b) {
                    match init(&rt, slot, version).await {
                        Ok(mut q) => {
                            let i = {
                                let mut bk = book.lock().unwrap();
                                let i = bk.instance(slot, version, q.producer(), rt.now());
                                bk.stats.fencings += 1;
                                i
                            };
                            trace(&rt, format!("{slot} instance {i} {:?} fences {instance}", q.producer()));
                            let quiet = settled(&rt, &lives);
                            let id2 = book.lock().unwrap().begin(slot, i, q.producer(), rt.now(), quiet);
                            let partition = pick(&rt);
                            let values = book.lock().unwrap().sending(&id2, partition.clone(), 1, rt.now());
                            let r = q.produce(&partition.0, partition.1, &[Bytes::from(values[0].clone())]).await;
                            trace(&rt, format!("{id2} batch 0 to {partition:?}: {r:?}"));
                            let mut bk = book.lock().unwrap();
                            bk.sent(&id2, &r);
                            if r.is_ok() {
                                next = Some((q, i, Some(id2)));
                            } else {
                                bk.dropped(&id2);
                                next = Some((q, i, None));
                            }
                        }
                        Err(e) => {
                            // It may have fenced this one or not: give the transaction up.
                            trace(&rt, format!("{slot} second init: {e}"));
                            failed = true;
                            break;
                        }
                    }
                }
                let partition = pick(&rt);
                let values = book.lock().unwrap().sending(&id, partition.clone(), 1 + rt.below(3), rt.now());
                let bytes: Vec<Bytes> = values.iter().map(|v| Bytes::from(v.clone())).collect();
                let r = p.produce(&partition.0, partition.1, &bytes).await;
                trace(&rt, format!("{id} batch {b} to {partition:?}: {r:?}"));
                let mut bk = book.lock().unwrap();
                bk.sent(&id, &r);
                if bk.fenced(instance) {
                    let code = match &r {
                        Ok(_) => 0,
                        Err(KafkaError::Refused { code, .. }) => *code,
                        Err(_) => -1,
                    };
                    *bk.stats.zombie_codes.entry(code).or_default() += 1;
                    assert!(r.is_err(), "(b) {id}: a fenced instance's produce to {partition:?} was taken");
                }
                if r.is_err() {
                    failed = true;
                    break;
                }
            }
            if failed {
                let Some((mut q, i, open)) = next else {
                    book.lock().unwrap().dropped(&id);
                    continue;
                };
                // The zombie asks to commit too, while its successor's transaction is open.
                book.lock().unwrap().txns.get_mut(&id).expect("begun").commit_at = Some(rt.now());
                let r = p.commit().await;
                trace(&rt, format!("{id} zombie commit: {r:?}"));
                book.lock().unwrap().ended(&id, true, &r, (p.producer(), p.sent_unanswered()), false);
                // The successor ends its transaction.
                let Some(id2) = open else { continue };
                let commit = !rt.chance(1, 4);
                if commit {
                    book.lock().unwrap().txns.get_mut(&id2).expect("begun").commit_at = Some(rt.now());
                }
                let r = if commit { q.commit().await } else { q.abort().await };
                trace(&rt, format!("{id2} {}: {r:?} -> {:?}", if commit { "commit" } else { "abort" }, q.producer()));
                let ok = r.is_ok();
                book.lock().unwrap().ended(&id2, commit, &r, (q.producer(), q.sent_unanswered()), false);
                if ok {
                    current = Some((q, i));
                }
                continue;
            }
            // Now and then the client leaves the transaction open past its timeout. A coordinator measures the
            // timeout from when it saw the transaction ongoing, so after a failover it may still take the commit.
            let abandoned = rt.chance(1, 15);
            if abandoned {
                book.lock().unwrap().stats.abandoned += 1;
                rt.sleep(Duration::from_millis(TXN_TIMEOUT_MS as u64 + 500 + rt.below(2_500))).await;
            }
            let commit = abandoned || !rt.chance(1, 4);
            if commit {
                book.lock().unwrap().txns.get_mut(&id).expect("begun").commit_at = Some(rt.now());
            }
            let r = if commit { p.commit().await } else { p.abort().await };
            trace(&rt, format!("{id} {}: {r:?} -> {:?}", if commit { "commit" } else { "abort" }, p.producer()));
            let ok = r.is_ok();
            book.lock().unwrap().ended(&id, commit, &r, (p.producer(), p.sent_unanswered()), abandoned);
            if ok {
                current = Some((p, instance));
            }
            rt.sleep(TICK * (1 + rt.below(5) as u32)).await;
        }
    }

    fn classic_member(rt: &SimRuntime, group: &str) -> ClassicMember<SimRuntime> {
        let mut m = ClassicMember::new(rt.clone(), kafka_config(), group, &[INPUT]);
        m.session_timeout_ms = CLASSIC_SESSION_MS;
        m.rebalance_timeout_ms = CLASSIC_REBALANCE_MS;
        m
    }

    /// A consume-transform-producer of transactional id `slot` in `group`; see the module documentation.
    async fn transformer(
        rt: SimRuntime,
        slot: &'static str,
        group: &'static str,
        version: TxnVersion,
        book: Shared,
        lives: Lives,
        stop: Arc<AtomicBool>,
    ) {
        let mut current: Option<(TxnProducer<SimRuntime>, usize)> = None;
        let mut member = classic_member(&rt, group);
        let mut joined = false;
        let mut positions: Option<BTreeMap<i32, i64>> = None;
        let mut reader = testing::Client::connect(rt.clone(), kafka_config());
        let mut last_hb = rt.now();
        while !stop.load(Ordering::SeqCst) {
            if current.is_none() {
                match init(&rt, slot, version).await {
                    Ok(p) => {
                        let i = book.lock().unwrap().instance(slot, version, p.producer(), rt.now());
                        trace(&rt, format!("{slot} instance {i} {:?}", p.producer()));
                        current = Some((p, i));
                        // Where the group stands now that every earlier transaction is over.
                        positions = None;
                    }
                    Err(_) => {
                        rt.sleep(Duration::from_millis(100)).await;
                        continue;
                    }
                }
            }
            if !joined {
                positions = None;
                let joined_now = member.join().await;
                let synced = match &joined_now {
                    Ok(r) if r.error_code == 0 => Some(member.sync().await),
                    _ => None,
                };
                trace(
                    &rt,
                    format!(
                        "{slot} join {:?} sync {:?}",
                        joined_now.as_ref().map(|r| r.error_code),
                        synced.as_ref().map(|r| r.as_ref().map(|r| r.error_code))
                    ),
                );
                let ok = matches!(synced, Some(Ok(ref r)) if r.error_code == 0);
                if !ok {
                    rt.sleep(Duration::from_millis(100)).await;
                    continue;
                }
                joined = true;
                last_hb = rt.now();
            }
            if rt.now() >= last_hb + Duration::from_millis(500) {
                last_hb = rt.now();
                if let Ok(r) = member.heartbeat().await
                    && matches!(r.error_code, ILLEGAL_GENERATION | UNKNOWN_MEMBER_ID | REBALANCE_IN_PROGRESS)
                {
                    joined = false;
                    continue;
                }
            }
            let mine: Vec<i32> = member.assignment().get(INPUT).cloned().unwrap_or_default();
            if mine.is_empty() {
                joined = false;
                continue;
            }
            if positions.is_none() {
                let c = member.committed(Some(&[(INPUT, &mine)])).await;
                trace(&rt, format!("{slot} committed {c:?}"));
                let Ok(c) = c else { continue };
                if c.error_code != 0 {
                    continue;
                }
                let mut got = BTreeMap::new();
                for p in &mine {
                    match c.partitions.get(&(INPUT.to_string(), *p)) {
                        Some(o) if o.error_code == 0 => {
                            got.insert(*p, o.offset.max(0));
                        }
                        _ => break,
                    }
                }
                if got.len() != mine.len() {
                    continue;
                }
                let mut b = book.lock().unwrap();
                b.stats.offsets_read += 1;
                b.observed.push((group, rt.now(), got.clone()));
                b.ready.insert(group);
                positions = Some(got);
            }
            let ps = positions.as_ref().expect("read");
            let p = mine[rt.below(mine.len() as u64) as usize];
            let at = ps[&p];
            let Ok(f) = reader.fetch_raw(INPUT, p, at).await else { continue };
            let mut taken: Vec<(i64, String)> = Vec::new();
            let mut next = at;
            'batches: for batch in kafka_batches(&f.records) {
                for r in batch.records.iter().filter(|r| r.offset >= at) {
                    if taken.len() == 3 {
                        break 'batches;
                    }
                    taken.push((r.offset, String::from_utf8(r.value.clone().unwrap_or_default()).expect("text")));
                    next = r.offset + 1;
                }
                if batch.records.is_empty() || batch.control() {
                    next = next.max(batch.next_offset());
                }
            }
            if taken.is_empty() {
                // Nothing but entries that are not data: a consumer moves past them.
                positions.as_mut().expect("read").insert(p, next);
                rt.sleep(TICK * 5).await;
                continue;
            }
            let (mut p_txn, instance) = current.take().expect("initialised");
            let quiet = settled(&rt, &lives);
            let id = book.lock().unwrap().begin(slot, instance, p_txn.producer(), rt.now(), quiet);
            book.lock().unwrap().txns.get_mut(&id).expect("begun").ctp = Some((group, p, next));
            let mut failed = false;
            for (o, v) in &taken {
                let to = (TOPICS[(*o % 2) as usize].to_string(), ((p as i64 + o) % PARTITIONS as i64) as i32);
                let values = {
                    let mut b = book.lock().unwrap();
                    let values = b.sending(&id, to.clone(), 1, rt.now());
                    b.outputs.insert(values[0].clone(), (group, p, *o, v.clone()));
                    values
                };
                let r = p_txn.produce(&to.0, to.1, &[Bytes::from(values[0].clone())]).await;
                book.lock().unwrap().sent(&id, &r);
                if r.is_err() {
                    failed = true;
                    break;
                }
            }
            if failed {
                book.lock().unwrap().dropped(&id);
                positions = None;
                continue;
            }
            let r = p_txn.send_offsets(group, Some((&member.member_id, member.generation)), &[(INPUT, p, next)]).await;
            trace(&rt, format!("{id} offsets {p} {next} g{}: {r:?}", member.generation));
            book.lock().unwrap().offsets_sent(&id, (group, p, at, next), p_txn.sent_unanswered());
            let commit = match &r {
                Ok(()) => !rt.chance(1, 6),
                Err(KafkaError::Refused { code, .. }) => {
                    *book.lock().unwrap().stats.ctp_refusals.entry(*code).or_default() += 1;
                    if matches!(*code, ILLEGAL_GENERATION | UNKNOWN_MEMBER_ID | REBALANCE_IN_PROGRESS) {
                        joined = false;
                    }
                    false
                }
                Err(_) => false,
            };
            if commit {
                book.lock().unwrap().txns.get_mut(&id).expect("begun").commit_at = Some(rt.now());
            }
            let r = if commit { p_txn.commit().await } else { p_txn.abort().await };
            trace(&rt, format!("{id} {}: {r:?}", if commit { "commit" } else { "abort" }));
            let end = book.lock().unwrap().ended(&id, commit, &r, (p_txn.producer(), p_txn.sent_unanswered()), false);
            match end {
                End::Committed => {
                    positions.as_mut().expect("read").insert(p, next);
                    current = Some((p_txn, instance));
                }
                End::Aborted => {
                    positions = None;
                    current = Some((p_txn, instance));
                }
                _ => positions = None,
            }
            rt.sleep(TICK * (1 + rt.below(5) as u32)).await;
        }
    }

    /// Adds records to `input`.
    async fn feeder(rt: SimRuntime, book: Shared, stop: Arc<AtomicBool>) {
        let mut client = testing::Client::connect(rt.clone(), kafka_config());
        let mut seq = 0u64;
        while !stop.load(Ordering::SeqCst) {
            seq += 1;
            let p = rt.below(PARTITIONS as u64) as i32;
            if client.produce(INPUT, p, &[Bytes::from(format!("in-{seq}"))]).await.is_ok() {
                book.lock().unwrap().stats.inputs += 1;
            }
            rt.sleep(TICK * (5 + rt.below(10) as u32)).await;
        }
    }

    /// The records a read_committed consumer keeps of `batches`, given the answer's aborted transactions: Kafka's
    /// consumer (`CompletedFetch`) takes a producer into its aborting set once a batch reaches an aborted
    /// transaction's first offset, drops that producer's transactional batches while it is there, takes it out at
    /// its abort marker, and skips every control batch.
    fn kept(batches: &[KBatch], aborted: &[(i64, i64)]) -> Vec<(i64, String)> {
        let mut pending: Vec<(i64, i64)> = aborted.iter().map(|(producer, first)| (*first, *producer)).collect();
        pending.sort();
        let mut pending = VecDeque::from(pending);
        let mut aborting = BTreeSet::new();
        let mut out = Vec::new();
        for b in batches {
            let last = b.next_offset() - 1;
            while pending.front().is_some_and(|(first, _)| *first <= last) {
                aborting.insert(pending.pop_front().expect("a front").1);
            }
            if b.control() {
                if b.records.first().and_then(|r| r.key.as_deref()) == Some(&[0, 0, 0, 0]) {
                    aborting.remove(&b.producer_id);
                }
                continue;
            }
            if b.transactional() && aborting.contains(&b.producer_id) {
                continue;
            }
            for r in &b.records {
                out.push((r.offset, String::from_utf8(r.value.clone().unwrap_or_default()).expect("text")));
            }
        }
        out
    }

    /// Reads `alpha` and `beta` read_committed from the start again and again, checking (d) at every answer.
    async fn reader(rt: SimRuntime, book: Shared, stop: Arc<AtomicBool>) {
        let mut client = testing::Client::connect(rt.clone(), kafka_config());
        while !stop.load(Ordering::SeqCst) {
            let p = pick(&rt);
            let mut position = 0;
            loop {
                let Ok(f) = client.fetch_committed_raw(&p.0, p.1, position).await else { break };
                let batches = kafka_batches(&f.records);
                let Some(last) = batches.last() else { break };
                let next = last.next_offset();
                let now = rt.now();
                let aborted = f.aborted_transactions.clone().unwrap_or_default();
                let mut b = book.lock().unwrap();
                for (o, v) in kept(&batches, &aborted) {
                    if o < position {
                        continue;
                    }
                    assert!(
                        o < f.last_stable_offset,
                        "(d) {p:?}: {v} at {o} is returned at or above the last stable offset {}",
                        f.last_stable_offset
                    );
                    b.stats.reads += 1;
                    b.reads.push((p.clone(), o, v, now));
                }
                drop(b);
                assert!(next > position, "{p:?}: the reader moves on at {position}");
                position = next;
            }
            rt.sleep(TICK * (1 + rt.below(10) as u32)).await;
        }
    }

    struct World {
        rt: SimRuntime,
        hosts: BTreeMap<NodeId, SimRuntime>,
        cfgs: BTreeMap<NodeId, NodeConfig>,
        running: BTreeMap<NodeId, Option<(Node<SimRuntime>, NodeHandle)>>,
        /// The same by host, for [`settled`].
        lives: Lives,
        down_until: BTreeMap<NodeId, Instant>,
        crashes: u64,
        coordinator_crashes: u64,
        handovers: u64,
        /// Same-epoch markers that reached a partition again, of nodes that stopped.
        markers_again: u64,
    }

    impl World {
        async fn new(rt: SimRuntime) -> World {
            rt.net().verify_peers(true);
            let log = LogConfig { segment_bytes: 300 + rt.below(3_000), index_interval_bytes: 64 };
            let mut w = World {
                hosts: (1..=NODES)
                    .map(|id| (id, rt.node(&format!("n{id}")).with_identity(Some(PeerIdentity::Node(id)))))
                    .collect(),
                cfgs: (1..=NODES).map(|id| (id, node_config(id, log))).collect(),
                running: BTreeMap::new(),
                lives: Lives::default(),
                down_until: BTreeMap::new(),
                crashes: 0,
                coordinator_crashes: 0,
                handovers: 0,
                markers_again: 0,
                rt,
            };
            for id in 1..=NODES {
                w.start(id).await;
            }
            w
        }

        async fn start(&mut self, id: NodeId) {
            let since = self.rt.now();
            self.live(id, Life::Starting(since));
            let node = Node::start(self.hosts[&id].clone(), self.cfgs[&id].clone(), |_| Nothing)
                .await
                .unwrap_or_else(|e| panic!("node {id} cannot start from its disk: {e}"));
            let handle = node.handle();
            self.live(id, Life::Running(handle.clone(), since));
            self.running.insert(id, Some((node, handle)));
        }

        fn live(&self, id: NodeId, life: Life) {
            self.lives.lock().unwrap().insert(format!("n{id}"), life);
        }

        fn down_for_a_while(&mut self, id: NodeId) {
            let down = TICK * (5 + self.rt.below(60) as u32);
            self.down_until.insert(id, self.rt.now() + down);
        }

        async fn crash(&mut self, id: NodeId, mid_write: bool) {
            let Some(Some((node, handle))) = self.running.insert(id, None) else { return };
            let host = self.hosts[&id].clone();
            if mid_write {
                host.disk().arm_power_loss(self.rt.below(6));
                host.sleep(TICK * 3).await;
            }
            handle.stop();
            let _ = node.join().await; // an error is the power loss itself
            self.live(id, Life::Stopped);
            self.markers_again += handle.markers_again();
            host.crash();
            self.crashes += 1;
            trace(&self.rt, format!("crash n{id} mid_write {mid_write}"));
            self.down_for_a_while(id);
        }

        /// The coordinator group's leader hands its groups to another voter and stops, as for a restart.
        async fn hand_over(&mut self, id: NodeId) {
            let Some(Some((node, handle))) = self.running.insert(id, None) else { return };
            handle.leave(Duration::from_secs(2));
            let _ = node.join().await;
            self.live(id, Life::Stopped);
            self.markers_again += handle.markers_again();
            trace(&self.rt, format!("handed over n{id}"));
            self.handovers += 1;
            self.down_for_a_while(id);
        }

        /// The running node that leads the coordinator group and its term, if one does.
        fn coordinator(&self) -> Option<(NodeId, u64)> {
            self.running.iter().find_map(|(id, r)| {
                let (_, h) = r.as_ref()?;
                let s = h.status(COORDINATOR_GROUP)?;
                (s.role == lotse_raft::Role::Leader).then_some((*id, s.term))
            })
        }
    }

    /// Moves the leaders of partitions to other nodes now and then, and lets them spread again.
    async fn mover(rt: SimRuntime, root: Arc<Client<SimRuntime>>, book: Shared, stop: Arc<AtomicBool>) {
        while !stop.load(Ordering::SeqCst) {
            rt.sleep(Duration::from_millis(300 + rt.below(700))).await;
            let topic = [TOPICS[0], TOPICS[1], INPUT][rt.below(3) as usize];
            let p = rt.below(PARTITIONS as u64) as u32;
            let to = if rt.chance(1, 4) { None } else { Some(1 + rt.below(NODES)) };
            if root.move_leader(topic, p, to).await.is_ok() {
                trace(&rt, format!("move {topic} {p} to {to:?}"));
                book.lock().unwrap().stats.moves += 1;
            }
        }
    }

    /// Reads `partition` of `topic` from the start through `until`: read_committed, the records kept, or
    /// read_uncommitted, every batch; and the last stable offset the last answer named.
    async fn read_through(
        rt: &SimRuntime,
        client: &mut testing::Client<SimRuntime>,
        topic: &str,
        partition: i32,
        until: i64,
        committed: bool,
    ) -> (Vec<(i64, String)>, Vec<KBatch>, i64) {
        let (mut position, mut records, mut all, mut stable) = (0i64, Vec::new(), Vec::new(), 0);
        let deadline = rt.now() + Duration::from_secs(60);
        while position <= until {
            assert!(rt.now() < deadline, "{topic} {partition} is read through {until} after healing, at {position}");
            let f = if committed {
                client.fetch_committed_raw(topic, partition, position).await
            } else {
                client.fetch_raw(topic, partition, position).await
            };
            let f = f.unwrap_or_else(|e| panic!("{topic} {partition} reads after healing: {e}"));
            stable = f.last_stable_offset;
            let batches = kafka_batches(&f.records);
            if batches.is_empty() {
                rt.sleep(TICK * 5).await;
                continue;
            }
            let aborted = f.aborted_transactions.clone().unwrap_or_default();
            if committed {
                records.extend(kept(&batches, &aborted).into_iter().filter(|(o, _)| *o >= position && *o <= until));
            }
            for b in batches {
                assert!(b.next_offset() > position, "{topic} {partition}: the reader moves on at {position}");
                position = b.next_offset();
                if b.base_offset <= until {
                    all.push(b);
                }
            }
        }
        (records, all, stable)
    }

    async fn run(rt: SimRuntime, seed: u64) {
        let mut w = World::new(rt.clone()).await;
        rt.sleep(TICK * 100).await;
        let root = Arc::new(Client::new(
            rt.node("admin"),
            ClientConfig {
                retry_for: Duration::from_secs(20),
                credentials: Some(Credentials::Scram { user: "alice".into(), password: "alice-pw".into() }),
                ..ClientConfig::new((1..=NODES).map(|i| format!("n{i}:9000")).collect())
            },
        ));
        cluster_version_is(&rt, &root, lotse_proto::cluster_version::of(0, 5)).await;
        for topic in [TOPICS[0], TOPICS[1], INPUT] {
            root.create_stream(topic, PARTITIONS as u32, 3).await.unwrap_or_else(|e| panic!("{topic}: {e}"));
        }
        let mut checker = testing::Client::connect(
            rt.node("checker"),
            testing::Config { retry_for: Duration::from_secs(20), ..kafka_config() },
        );
        for p in 0..PARTITIONS {
            for i in 0..5 {
                checker.produce(INPUT, p, &[Bytes::from(format!("first-{p}-{i}"))]).await.unwrap_or_else(|e| {
                    panic!("{INPUT} {p} takes data before the faults: {e}");
                });
            }
            for topic in TOPICS {
                checker.fetch_raw(topic, p, 0).await.unwrap_or_else(|e| panic!("{topic} {p} is readable: {e}"));
            }
        }

        let book = Shared::default();
        let stop = Arc::new(AtomicBool::new(false));
        let mut tasks = Vec::new();
        for (slot, version) in
            [("t1", TxnVersion::V1), ("t2", TxnVersion::V1), ("t3", TxnVersion::V2), ("t4", TxnVersion::V2)]
        {
            tasks.push(rt.spawn(producer(rt.node(slot), slot, version, book.clone(), w.lives.clone(), stop.clone())));
        }
        for (slot, group, version) in [("c1", "ctp-v1", TxnVersion::V1), ("c2", "ctp-v2", TxnVersion::V2)] {
            let lives = w.lives.clone();
            tasks.push(rt.spawn(transformer(rt.node(slot), slot, group, version, book.clone(), lives, stop.clone())));
        }
        // Both groups formed before the faults begin: a classic group's first join waits out its initial delay,
        // longer than the coordinator's leader stays in place under the faults.
        for _ in 0..1_500 {
            if book.lock().unwrap().ready.len() == 2 {
                break;
            }
            rt.sleep(TICK * 2).await;
        }
        assert_eq!(book.lock().unwrap().ready.len(), 2, "the consume-transform-producers join their groups");
        tasks.push(rt.spawn(feeder(rt.node("feeder"), book.clone(), stop.clone())));
        tasks.push(rt.spawn(reader(rt.node("reader"), book.clone(), stop.clone())));
        tasks.push(rt.spawn(mover(rt.node("mover"), root.clone(), book.clone(), stop.clone())));

        let mut hosts: Vec<String> = (1..=NODES).map(|i| format!("n{i}")).collect();
        hosts.extend(["t1", "t2", "t3", "t4", "c1", "c2", "feeder", "reader"].map(String::from));
        let (mut cuts, mut failovers, end) = (0u64, 0u64, rt.now() + Duration::from_secs(10));
        let mut coordinator_term = w.coordinator().map(|(_, t)| t);
        let (mut partition_until, mut slow_until, mut slowdowns) = (None, None, 0u64);
        while rt.now() < end {
            rt.sleep(TICK * 2).await;
            // Now and then frames sent for a while take up to 1.5 s, longer than a request's timeout: a request
            // sent again on a new connection overtakes them, and they arrive after it, a marker among them after
            // the producer's next transaction began.
            if slow_until.is_none() && rt.chance(1, 100) {
                rt.net().set_max_latency(Duration::from_millis(300 + rt.below(SLOW_LATENCY_MS - 300)));
                slow_until = Some(rt.now() + TICK * (5 + rt.below(25) as u32));
                slowdowns += 1;
            }
            if slow_until.is_some_and(|t| t <= rt.now()) {
                rt.net().set_max_latency(Duration::from_millis(5));
                slow_until = None;
            }
            if let Some((_, term)) = w.coordinator() {
                if coordinator_term.is_some_and(|t| t != term) {
                    failovers += 1;
                }
                coordinator_term = Some(term);
            }
            let back: Vec<NodeId> = w.down_until.iter().filter(|(_, t)| **t <= rt.now()).map(|(id, _)| *id).collect();
            for id in back {
                w.down_until.remove(&id);
                w.start(id).await;
            }
            if partition_until.is_none() && rt.chance(1, 30) {
                let a = &hosts[rt.below(hosts.len() as u64) as usize];
                let b = &hosts[rt.below(hosts.len() as u64) as usize];
                if a != b {
                    rt.net().block(a, b);
                    cuts += 1;
                    partition_until = Some(rt.now() + TICK * (10 + rt.below(80) as u32));
                }
            }
            if partition_until.is_some_and(|t| t <= rt.now()) {
                rt.net().heal();
                partition_until = None;
            }
            // At most one of three down at once: a crash, in half of them the coordinator's leader, or the
            // coordinator's leader handing over.
            let down = w.running.values().filter(|r| r.is_none()).count();
            if down == 0 && rt.chance(1, 40) {
                let coordinator = w.coordinator().map(|(id, _)| id);
                if let Some(c) = coordinator
                    && rt.chance(1, 3)
                {
                    w.hand_over(c).await;
                } else {
                    let leader = if rt.chance(1, 2) { coordinator } else { None };
                    if leader.is_some() {
                        w.coordinator_crashes += 1;
                    }
                    let id = leader.unwrap_or_else(|| 1 + rt.below(NODES));
                    let mid_write = rt.chance(1, 2);
                    w.crash(id, mid_write).await;
                }
            }
        }

        stop.store(true, Ordering::SeqCst);
        trace(&rt, "faults end");
        rt.net().set_max_latency(Duration::from_millis(5));
        rt.net().heal();
        for id in std::mem::take(&mut w.down_until).into_keys() {
            w.start(id).await;
        }
        for t in tasks {
            t.await;
        }
        trace(&rt, "healed");

        // A plain marker in every partition: every transaction before it is decided once a read_committed reader
        // reaches it.
        let mut markers: BTreeMap<Partition, i64> = BTreeMap::new();
        for topic in [TOPICS[0], TOPICS[1], INPUT] {
            for p in 0..PARTITIONS {
                for attempt in 0..20 {
                    match checker.produce(topic, p, &[Bytes::from(format!("marker-{topic}-{p}-{attempt}"))]).await {
                        Ok(offset) => {
                            markers.insert((topic.to_string(), p), offset);
                            break;
                        }
                        Err(e) if e.maybe_written() || matches!(e, KafkaError::GaveUp { .. }) => {}
                        Err(e) => panic!("{topic} {p}: the marker is refused after healing: {e}"),
                    }
                }
                assert!(markers.contains_key(&(topic.to_string(), p)), "{topic} {p}: no produce settled after healing");
            }
        }
        let mut visible: BTreeMap<String, (Partition, i64)> = BTreeMap::new();
        let mut logs: BTreeMap<Partition, Vec<KBatch>> = BTreeMap::new();
        let mut inputs: BTreeMap<i32, BTreeMap<i64, String>> = BTreeMap::new();
        for (key, marker) in &markers {
            let (topic, p) = (key.0.as_str(), key.1);
            if topic == INPUT {
                let (_, batches, _) = read_through(&rt, &mut checker, topic, p, *marker, false).await;
                for b in batches {
                    for r in b.records.iter().filter(|r| r.offset < *marker) {
                        let v = String::from_utf8(r.value.clone().unwrap_or_default()).expect("text");
                        inputs.entry(p).or_default().insert(r.offset, v);
                    }
                }
                continue;
            }
            let (records, _, stable) = read_through(&rt, &mut checker, topic, p, *marker, true).await;
            for (o, v) in records.into_iter().filter(|(o, _)| o < marker) {
                if let Some(before) = visible.insert(v.clone(), (key.clone(), o)) {
                    panic!("(a) {v} is visible twice: in {:?} at {} and in {key:?} at {o}", before.0, before.1);
                }
            }
            // Every transaction before the marker is decided, but the markers of one decided last may come after
            // it: the log is read up to where the read_committed reader saw every transaction closed.
            let (_, batches, _) = read_through(&rt, &mut checker, topic, p, stable - 1, false).await;
            logs.insert(key.clone(), batches);
        }
        let mut offsets: BTreeMap<&'static str, BTreeMap<i32, i64>> = BTreeMap::new();
        for group in ["ctp-v1", "ctp-v2"] {
            let mut m = ClassicMember::new(
                rt.node("final"),
                testing::Config { retry_for: Duration::from_secs(20), ..kafka_config() },
                group,
                &[INPUT],
            );
            let c = m.committed(None).await.unwrap_or_else(|e| panic!("{group}'s offsets are read: {e}"));
            assert_eq!(c.error_code, 0, "{group}: {c:?}");
            let got: BTreeMap<i32, i64> = c
                .partitions
                .iter()
                .filter(|(_, o)| o.error_code == 0 && o.offset >= 0)
                .map(|((_, p), o)| (*p, o.offset))
                .collect();
            book.lock().unwrap().observed.push((group, rt.now(), got.clone()));
            offsets.insert(group, got);
        }

        let mut markers_again = w.markers_again;
        for (_, h) in w.running.values().flatten() {
            markers_again += h.markers_again();
        }

        // The oracle.
        let b = std::mem::take(&mut *book.lock().unwrap());
        // A rule that a late copy of an earlier version-1 `EndTxn` ([`Txn::late_commit`], [`Txn::late_abort`]) or
        // `send_offsets` ([`Txn::late_offsets`]) may break: asserted when no such copy can explain it, and counted by
        // the name of the first copy that does.
        let mut excused: BTreeMap<&'static str, u64> = BTreeMap::new();
        let mut check = |holds: bool, by: &[(bool, &'static str)], why: &dyn Fn() -> String| {
            if !holds {
                let Some((_, rule)) = by.iter().find(|(late, _)| *late) else { panic!("{}", why()) };
                *excused.entry(rule).or_default() += 1;
            }
        };
        for (v, (p, o)) in &visible {
            if v.starts_with("marker-") || v.starts_with("first-") {
                continue;
            }
            let id = b.owner.get(v).unwrap_or_else(|| panic!("(a) {p:?}: {v} at {o} was never sent"));
            let t = &b.txns[id];
            let batch = t.batches.iter().find(|s| s.values.contains(v)).expect("its batch");
            assert_eq!(&batch.partition, p, "(a) {v} is visible in {p:?}, sent to {:?}", batch.partition);
            check(matches!(t.end, End::Committed | End::Unknown), &[(t.late_commit, "(a) visible")], &|| {
                format!("(a) {p:?}: {v} at {o} is visible, of {id}, which ended {:?}: {t:?}", t.end)
            });
            // (b)
            let instance = &b.instances[t.instance];
            if let Some(fenced) = instance.fenced_at {
                assert!(
                    batch.at <= fenced,
                    "(b) {p:?}: {v} at {o} was sent by an instance of {} after its fencing: {instance:?}, {t:?}",
                    instance.slot
                );
            }
        }
        for (id, t) in &b.txns {
            assert_ne!(t.end, End::Running, "{id} never ended");
            let sent: Vec<&String> = t.batches.iter().flat_map(|s| s.values.iter()).collect();
            let seen = sent.iter().filter(|v| visible.contains_key(**v)).count();
            // A late commit's copy may have made the part it held visible, and a late abort's copy may have aborted
            // it, the rest decided by the client's own `EndTxn`.
            match t.end {
                End::Committed => check(seen == sent.len(), &[(t.late_abort, "(a) committed in part")], &|| {
                    format!("(a) {id} was committed and is not whole: {t:?}")
                }),
                End::Unknown => check(seen == 0 || seen == sent.len(), &[(t.late(), "(a) unknown in part")], &|| {
                    format!("(a) {id} is visible in part: {t:?}")
                }),
                _ => check(seen == 0, &[(t.late_commit, "(a) not committed")], &|| {
                    format!("(a) {id} ended {:?} and is visible: {t:?}", t.end)
                }),
            }
        }
        // (d)
        for (p, o, v, at) in &b.reads {
            let id = b.owner.get(v).unwrap_or_else(|| panic!("(d) {p:?}: {v} at {o} was read and never sent"));
            let t = &b.txns[id];
            check(t.commit_at.is_some_and(|c| c < *at), &[(t.late_commit, "(d) read early")], &|| {
                format!("(d) {p:?}: {v} at {o} was read at {at:?}, before its client asked to commit it: {t:?}")
            });
            assert_eq!(visible.get(v), Some(&(p.clone(), *o)), "(d) {p:?}: {v} was read at {o} and is not there after");
        }
        // (e): the markers that close each transaction its client ended, in the log as written.
        for (id, t) in &b.txns {
            let Some(epoch) = t.marker_epoch else { continue };
            let instance = &b.instances[t.instance];
            if instance.version == TxnVersion::V1 {
                assert_eq!(t.producer, instance.producer, "(e) {id}: a version-1 instance keeps its epoch");
            }
            let touched: BTreeSet<&Partition> = t.batches.iter().map(|s| &s.partition).collect();
            for p in touched {
                let log = &logs[p];
                let mine: Vec<&KBatch> = log
                    .iter()
                    .filter(|k| {
                        !k.control()
                            && k.records.iter().any(|r| {
                                r.value.as_deref().is_some_and(|v| {
                                    b.owner.get(std::str::from_utf8(v).unwrap_or_default()) == Some(id)
                                })
                            })
                    })
                    .collect();
                let Some(last) = mine.last() else { continue };
                for k in &mine {
                    assert_eq!(
                        (k.producer_id, k.producer_epoch),
                        t.producer,
                        "(e) {id}: a batch in {p:?} at {} carries another producer",
                        k.base_offset
                    );
                }
                let marker = log
                    .iter()
                    .find(|k| k.control() && k.base_offset > last.base_offset && k.producer_id == t.producer.0)
                    .unwrap_or_else(|| {
                        let around: Vec<(i64, i64, i16, bool, bool, usize)> = log
                            .iter()
                            .filter(|k| k.base_offset + 40 > last.base_offset)
                            .map(|k| {
                                (
                                    k.base_offset,
                                    k.producer_id,
                                    k.producer_epoch,
                                    k.control(),
                                    k.transactional(),
                                    k.records.len(),
                                )
                            })
                            .collect();
                        panic!("(e) {id}: no marker after its batch at {} in {p:?}: {around:?}", last.base_offset)
                    });
                let commit = marker.records.first().and_then(|r| r.key.as_deref()) == Some(&[0, 0, 0, 1]);
                // A late copy of an earlier `EndTxn` may have decided the partitions held when it came
                // ([`Txn::late_commit`], [`Txn::late_abort`]).
                let by_copy = if commit { t.late_commit } else { t.late_abort };
                check(commit == (t.end == End::Committed), &[(by_copy, "(e) marker")], &|| {
                    format!("(e) {id}: the marker in {p:?} decides otherwise: {marker:?}")
                });
                assert_eq!(
                    marker.producer_epoch, epoch,
                    "(e) {id} ({:?}): its marker in {p:?} at {} carries another epoch",
                    instance.version, marker.base_offset
                );
            }
        }
        // (c)
        for (group, c) in &offsets {
            // The inputs of transactions a late copy of an earlier `EndTxn` may have decided in part
            // ([`Txn::late_commit`], [`Txn::late_abort`]): their output and their offsets need not be decided alike,
            // so such an input may be below the committed offset without output, or in it twice.
            let late: BTreeSet<(i32, i64)> = b
                .outputs
                .iter()
                .filter(|(v, (g, ..))| g == group && b.txns[&b.owner[*v]].late())
                .map(|(_, (_, p, o, _))| (*p, *o))
                .collect();
            // What a late copy of an earlier `send_offsets` may have done ([`Txn::late_offsets`]): a transaction that
            // may have committed with the copy in it set the group's offset of that partition to the copy's (`stale`),
            // so the inputs from the position the copy's transaction read from up to where the offset stood then, at
            // most the highest offset asked for by a transaction of the group that began before that one ended, may
            // be transformed twice, lie above the offset, or lie below it without output.
            let mut stale: BTreeSet<(i32, i64)> = BTreeSet::new();
            let mut by_offsets: BTreeSet<(i32, i64)> = BTreeSet::new();
            for t in b.txns.values().filter(|t| matches!(t.end, End::Committed | End::Unknown) || t.late_commit) {
                for &(g, p, from, next) in t.late_offsets.iter().filter(|(g, ..)| g == group) {
                    stale.insert((p, next));
                    let ended = t.ended_seq.unwrap_or(u64::MAX);
                    let stood = b
                        .txns
                        .values()
                        .filter(|u| u.seq <= ended)
                        .filter_map(|u| u.ctp)
                        .filter(|(ug, up, _)| *ug == g && *up == p)
                        .map(|(_, _, n)| n)
                        .max()
                        .unwrap_or(0);
                    let upto = stood.max(next);
                    by_offsets.extend(
                        inputs
                            .get(&p)
                            .into_iter()
                            .flat_map(|r| r.keys())
                            .filter(|i| (from..upto).contains(*i))
                            .map(|i| (p, *i)),
                    );
                }
            }
            let excuses = |p: i32, o: i64, rule: &'static str, offsets_rule: &'static str| {
                [(late.contains(&(p, o)), rule), (by_offsets.contains(&(p, o)), offsets_rule)]
            };

            let mut out: BTreeMap<(i32, i64), Vec<&String>> = BTreeMap::new();
            for v in visible.keys() {
                if let Some((g, p, o, input)) = b.outputs.get(v)
                    && g == group
                {
                    assert_eq!(inputs[p].get(o), Some(input), "(c) {group}: {v} transformed {input} from {p} {o}");
                    check(
                        *o < c.get(p).copied().unwrap_or(0),
                        &excuses(*p, *o, "(c) above", "(c) above, by a late TxnOffsetCommit"),
                        &|| format!("(c) {group}: {v} is output of {p} {o}, at or above the committed offset {c:?}"),
                    );
                    out.entry((*p, *o)).or_default().push(v);
                }
            }
            for ((p, o), vs) in &out {
                check(vs.len() == 1, &excuses(*p, *o, "(c) twice", "(c) twice, by a late TxnOffsetCommit"), &|| {
                    format!("(c) {group}: {p} {o} is in the output {} times: {vs:?}", vs.len())
                });
            }
            for (p, records) in &inputs {
                for o in records.keys().filter(|o| **o < c.get(p).copied().unwrap_or(0)) {
                    check(
                        out.contains_key(&(*p, *o)),
                        &excuses(*p, *o, "(c) missing", "(c) missing, by a late TxnOffsetCommit"),
                        &|| format!("(c) {group}: {p} {o} is below the committed offset {c:?} and not in the output"),
                    );
                }
            }
            let mut before: BTreeMap<i32, i64> = BTreeMap::new();
            for (g, at, seen) in b.observed.iter().filter(|(g, _, _)| g == group) {
                for (p, o) in seen {
                    let last = before.insert(*p, *o).unwrap_or(0);
                    check(*o >= last, &[(stale.contains(&(*p, *o)), "(c) falls, by a late TxnOffsetCommit")], &|| {
                        format!("(c) {g}: the committed offset of {p} falls from {last} to {o}")
                    });
                    for i in inputs[p].keys().filter(|i| *i < o) {
                        let from = out.get(&(*p, *i)).and_then(|vs| vs.first()).map(|v| &b.txns[&b.owner[*v]]);
                        let holds = from.is_some_and(|t| t.commit_at.is_some_and(|c| c < *at));
                        check(
                            holds,
                            &excuses(*p, *i, "(c) read early", "(c) read early, by a late TxnOffsetCommit"),
                            &|| {
                                format!(
                                    "(c) {g}: {p} {i} is below the offset {o} read at {at:?} without output committed \
                                 before"
                                )
                            },
                        );
                    }
                }
            }
        }
        let s = &b.stats;
        assert!(s.commits > 0, "no transaction was committed: {s:?}");
        if std::env::var_os("LOTSE_SIM_STATS").is_some() {
            eprintln!(
                "kafka transactions sim seed {seed}: commits {}, aborts {}, fencings {}, timeouts {}, markers again \
                 {markers_again}, coordinator failovers {failovers}; crashes {} (coordinator {}), handovers {}, cuts \
                 {cuts}, slowdowns {slowdowns}, excused by a late copy {excused:?}, {s:?}",
                s.commits, s.aborts, s.fencings, s.timeouts, w.crashes, w.coordinator_crashes, w.handovers
            );
        }
        drop(root);
        drop(checker);
        for (node, handle) in std::mem::take(&mut w.running).into_values().flatten() {
            handle.stop();
            let _ = node.join().await;
        }
    }

    #[test]
    fn kafka_transactions_keep_kafka_s_guarantees_under_faults() {
        check_seeds(10, |seed| Sim::new(seed).run(move |rt| run(rt, seed)));
    }
}

// Kafka's ACL requests (ADR 0156): `CreateAcls`, `DescribeAcls` and `DeleteAcls`, answered as Kafka's
// `KafkaApis` answers them, for the listener's tenant, by an admin of it by role only.

use lotse_kafka::messages::create_acls_request::AclCreation;
use lotse_kafka::messages::delete_acls_request::DeleteAclsFilter;
use lotse_kafka::messages::{
    CreateAclsRequest, CreateAclsResponse, DeleteAclsRequest, DeleteAclsResponse, DescribeAclsRequest,
    DescribeAclsResponse,
};

/// Kafka's numbers for ACL fields (`ResourceType`, `PatternType`, `AclOperation`, `AclPermissionType`).
mod k {
    pub const UNKNOWN: i8 = 0;
    pub const ANY: i8 = 1;
    pub const TOPIC: i8 = 2;
    pub const GROUP: i8 = 3;
    pub const CLUSTER: i8 = 4;
    pub const DELEGATION_TOKEN: i8 = 6;
    pub const MATCH: i8 = 2;
    pub const LITERAL: i8 = 3;
    pub const PREFIXED: i8 = 4;
    pub const ALL: i8 = 2;
    pub const READ: i8 = 3;
    pub const WRITE: i8 = 4;
    pub const DESCRIBE: i8 = 8;
    pub const DENY: i8 = 2;
    pub const ALLOW: i8 = 3;
}

/// An ACL as a describe names it: resource type, name, pattern type, principal, host, operation, permission.
type AclRow = (i8, String, i8, String, String, i8, i8);

fn creation(resource_type: i8, name: &str, pattern: i8, principal: &str, operation: i8, permission: i8) -> AclCreation {
    AclCreation {
        resource_type,
        resource_name: name.into(),
        resource_pattern_type: pattern,
        principal: principal.into(),
        host: "*".into(),
        operation,
        permission_type: permission,
        ..Default::default()
    }
}

fn row_of(c: &AclCreation) -> AclRow {
    (
        c.resource_type,
        c.resource_name.clone(),
        c.resource_pattern_type,
        c.principal.clone(),
        c.host.clone(),
        c.operation,
        c.permission_type,
    )
}

/// A filter that matches every ACL.
fn any_acl() -> DescribeAclsRequest {
    DescribeAclsRequest {
        resource_type_filter: k::ANY,
        resource_name_filter: None,
        pattern_type_filter: k::ANY,
        principal_filter: None,
        host_filter: None,
        operation: k::ANY,
        permission_type: k::ANY,
        ..Default::default()
    }
}

fn deleting(f: &DescribeAclsRequest) -> DeleteAclsFilter {
    DeleteAclsFilter {
        resource_type_filter: f.resource_type_filter,
        resource_name_filter: f.resource_name_filter.clone(),
        pattern_type_filter: f.pattern_type_filter,
        principal_filter: f.principal_filter.clone(),
        host_filter: f.host_filter.clone(),
        operation: f.operation,
        permission_type: f.permission_type,
        ..Default::default()
    }
}

/// The ACLs of a describe, sorted.
fn rows(d: &DescribeAclsResponse) -> Vec<AclRow> {
    let mut out: Vec<AclRow> = d
        .resources
        .iter()
        .flat_map(|r| {
            r.acls.iter().map(|a| {
                (
                    r.resource_type,
                    r.resource_name.clone(),
                    r.pattern_type,
                    a.principal.clone(),
                    a.host.clone(),
                    a.operation,
                    a.permission_type,
                )
            })
        })
        .collect();
    out.sort();
    out
}

/// Per filter of a delete, its code and the ACLs it removed, sorted.
fn removed(d: &DeleteAclsResponse) -> Vec<(i16, Vec<AclRow>)> {
    d.filter_results
        .iter()
        .map(|f| {
            assert!(f.matching_acls.iter().all(|m| m.error_code == 0), "{f:?}");
            let mut acls: Vec<AclRow> = f
                .matching_acls
                .iter()
                .map(|m| {
                    (
                        m.resource_type,
                        m.resource_name.clone(),
                        m.pattern_type,
                        m.principal.clone(),
                        m.host.clone(),
                        m.operation,
                        m.permission_type,
                    )
                })
                .collect();
            acls.sort();
            (f.error_code, acls)
        })
        .collect()
}

fn codes(c: &CreateAclsResponse) -> Vec<i16> {
    c.results.iter().map(|r| r.error_code).collect()
}

/// A Kafka admin client on `host` for the listener at `addr`, signed in as `user`.
fn acl_admin(rt: &SimRuntime, host: &str, addr: &str, user: &str, password: &str) -> testing::Client<SimRuntime> {
    testing::Client::connect(rt.node(host), testing::Config::new(vec![addr.to_string()], user, password))
}

/// One node for the default tenant at cluster version 0.5, and a native client as alice.
async fn acl_node(rt: &SimRuntime) -> (Node<SimRuntime>, Client<SimRuntime>) {
    let node = node(rt, lotse_server::DEFAULT_TENANT).await;
    let root = native(rt, "admin", "alice", "alice-pw", lotse_server::DEFAULT_TENANT);
    kafka_groups_on(rt, &root).await;
    (node, root)
}

/// Four ACLs of different kinds: bob reads topic `orders`, carol writes it, bob may not describe topics starting
/// with `pay`, bob reads group `g`.
fn four_acls() -> Vec<AclCreation> {
    vec![
        creation(k::TOPIC, "orders", k::LITERAL, "User:bob", k::READ, k::ALLOW),
        creation(k::TOPIC, "orders", k::LITERAL, "User:carol", k::WRITE, k::ALLOW),
        creation(k::TOPIC, "pay", k::PREFIXED, "User:bob", k::DESCRIBE, k::DENY),
        creation(k::GROUP, "g", k::LITERAL, "User:bob", k::READ, k::ALLOW),
    ]
}

#[test]
fn acl_apis_are_in_the_api_versions_table() {
    let table = lotse_kafka::frame::api_versions_table();
    let range = |key: i16| table.iter().find(|a| a.api_key == key).map(|a| (a.min_version, a.max_version));
    assert_eq!(range(CreateAclsRequest::API_KEY), Some((1, 3)));
    assert_eq!(range(DescribeAclsRequest::API_KEY), Some((1, 3)));
    assert_eq!(range(DeleteAclsRequest::API_KEY), Some((1, 3)));
}

#[test]
fn create_then_describe_returns_the_acl() {
    lotse_sim::check_few_seeds(2, |seed| {
        Sim::new(seed).run(|rt| async move {
            let (node, root) = acl_node(&rt).await;
            let mut alice = acl_admin(&rt, "k", KAFKA_ADDR, "alice", "alice-pw");
            let read = creation(k::TOPIC, "orders", k::LITERAL, "User:bob", k::READ, k::ALLOW);
            // Version 1 is not flexible, version 3 is: both are read and answered.
            let created = alice.create_acls(1, vec![read.clone()]).await.unwrap();
            assert_eq!(codes(&created), [0]);
            let group = creation(k::GROUP, "g", k::PREFIXED, "Group:ops", k::ALL, k::DENY);
            let created = alice.create_acls(3, vec![group.clone()]).await.unwrap();
            assert_eq!(codes(&created), [0]);
            // Created again: still one ACL.
            assert_eq!(codes(&alice.create_acls(3, vec![read.clone()]).await.unwrap()), [0]);

            let mut expected = vec![row_of(&read), row_of(&group)];
            expected.sort();
            for version in [1, 2, 3] {
                let described = alice.describe_acls(version, any_acl()).await.unwrap();
                assert_eq!(described.error_code, 0, "{described:?}");
                assert_eq!(rows(&described), expected, "v{version}");
                // One entry per resource pattern, its ACLs under it.
                assert_eq!(described.resources.len(), 2, "{described:?}");
            }
            let native_view = root.describe_acls(lotse_server::DEFAULT_TENANT, Default::default()).await.unwrap();
            assert_eq!(native_view.len(), 2, "the native request sees the same entries: {native_view:?}");
            stop(node).await;
        })
    });
}

#[test]
fn describe_filters_by_resource_principal_operation_and_pattern() {
    lotse_sim::check_few_seeds(2, |seed| {
        Sim::new(seed).run(|rt| async move {
            let (node, _root) = acl_node(&rt).await;
            let mut alice = acl_admin(&rt, "k", KAFKA_ADDR, "alice", "alice-pw");
            let all = four_acls();
            assert_eq!(codes(&alice.create_acls(3, all.clone()).await.unwrap()), [0, 0, 0, 0]);
            let pick = |idx: &[usize]| {
                let mut v: Vec<AclRow> = idx.iter().map(|i| row_of(&all[*i])).collect();
                v.sort();
                v
            };
            let cases: Vec<(DescribeAclsRequest, Vec<AclRow>)> = vec![
                (any_acl(), pick(&[0, 1, 2, 3])),
                (DescribeAclsRequest { resource_type_filter: k::TOPIC, ..any_acl() }, pick(&[0, 1, 2])),
                (DescribeAclsRequest { resource_type_filter: k::CLUSTER, ..any_acl() }, pick(&[])),
                (DescribeAclsRequest { principal_filter: Some("User:carol".into()), ..any_acl() }, pick(&[1])),
                (DescribeAclsRequest { operation: k::READ, ..any_acl() }, pick(&[0, 3])),
                (DescribeAclsRequest { pattern_type_filter: k::PREFIXED, ..any_acl() }, pick(&[2])),
                (DescribeAclsRequest { pattern_type_filter: k::LITERAL, ..any_acl() }, pick(&[0, 1, 3])),
                (DescribeAclsRequest { resource_name_filter: Some("orders".into()), ..any_acl() }, pick(&[0, 1])),
                (DescribeAclsRequest { permission_type: k::DENY, ..any_acl() }, pick(&[2])),
                (DescribeAclsRequest { host_filter: Some("10.0.0.1".into()), ..any_acl() }, pick(&[])),
                (
                    DescribeAclsRequest {
                        resource_type_filter: k::TOPIC,
                        principal_filter: Some("User:bob".into()),
                        operation: k::READ,
                        ..any_acl()
                    },
                    pick(&[0]),
                ),
            ];
            for (filter, expected) in cases {
                let d = alice.describe_acls(3, filter.clone()).await.unwrap();
                assert_eq!(d.error_code, 0, "{filter:?}: {d:?}");
                assert_eq!(rows(&d), expected, "{filter:?}");
            }
            // A filter value no ACL can have is refused as Kafka refuses it.
            let unknown = alice.describe_acls(3, DescribeAclsRequest { operation: k::UNKNOWN, ..any_acl() }).await;
            assert_eq!(unknown.unwrap().error_code, INVALID_REQUEST);
            stop(node).await;
        })
    });
}

#[test]
fn delete_returns_the_matching_acls_per_filter() {
    lotse_sim::check_few_seeds(2, |seed| {
        Sim::new(seed).run(|rt| async move {
            let (node, root) = acl_node(&rt).await;
            let mut alice = acl_admin(&rt, "k", KAFKA_ADDR, "alice", "alice-pw");
            let all = four_acls();
            assert_eq!(codes(&alice.create_acls(3, all.clone()).await.unwrap()), [0, 0, 0, 0]);
            let row = |i: usize| row_of(&all[i]);
            let sorted = |mut v: Vec<AclRow>| {
                v.sort();
                v
            };
            let filters = vec![
                deleting(&DescribeAclsRequest { principal_filter: Some("User:bob".into()), ..any_acl() }),
                // Overlaps the first: an ACL two filters match is named for each.
                deleting(&DescribeAclsRequest { resource_type_filter: k::TOPIC, ..any_acl() }),
                deleting(&DescribeAclsRequest { resource_name_filter: Some("nothing".into()), ..any_acl() }),
            ];
            let deleted = alice.delete_acls(3, filters).await.unwrap();
            assert_eq!(
                removed(&deleted),
                vec![
                    (0, sorted(vec![row(0), row(2), row(3)])),
                    (0, sorted(vec![row(0), row(1), row(2)])),
                    (0, Vec::new()),
                ]
            );
            assert!(rows(&alice.describe_acls(3, any_acl()).await.unwrap()).is_empty(), "every ACL is gone");
            assert!(root.describe_acls(lotse_server::DEFAULT_TENANT, Default::default()).await.unwrap().is_empty());
            // A delete at version 1 that matches nothing answers each filter with nothing.
            let none = alice.delete_acls(1, vec![deleting(&any_acl())]).await.unwrap();
            assert_eq!(removed(&none), vec![(0, Vec::new())]);
            stop(node).await;
        })
    });
}

#[test]
fn a_match_filter_returns_literal_star_and_prefix_matches() {
    lotse_sim::check_few_seeds(2, |seed| {
        Sim::new(seed).run(|rt| async move {
            let (node, _root) = acl_node(&rt).await;
            let mut alice = acl_admin(&rt, "k", KAFKA_ADDR, "alice", "alice-pw");
            let acls = vec![
                creation(k::TOPIC, "orders-eu", k::LITERAL, "User:bob", k::READ, k::ALLOW),
                creation(k::TOPIC, "*", k::LITERAL, "User:bob", k::READ, k::ALLOW),
                creation(k::TOPIC, "orders-", k::PREFIXED, "User:bob", k::READ, k::ALLOW),
                creation(k::TOPIC, "orders", k::LITERAL, "User:bob", k::READ, k::ALLOW),
                creation(k::TOPIC, "pay", k::PREFIXED, "User:bob", k::READ, k::ALLOW),
                creation(k::GROUP, "*", k::LITERAL, "User:bob", k::READ, k::ALLOW),
            ];
            assert_eq!(codes(&alice.create_acls(3, acls.clone()).await.unwrap()), [0; 6]);
            let mut covering: Vec<AclRow> = acls[..3].iter().map(row_of).collect();
            covering.sort();
            let matching = DescribeAclsRequest {
                resource_type_filter: k::TOPIC,
                resource_name_filter: Some("orders-eu".into()),
                pattern_type_filter: k::MATCH,
                ..any_acl()
            };
            let d = alice.describe_acls(3, matching.clone()).await.unwrap();
            assert_eq!((d.error_code, rows(&d)), (0, covering.clone()));
            let gone = alice.delete_acls(3, vec![deleting(&matching)]).await.unwrap();
            assert_eq!(removed(&gone), vec![(0, covering)]);
            let mut left: Vec<AclRow> = acls[3..].iter().map(row_of).collect();
            left.sort();
            assert_eq!(rows(&alice.describe_acls(3, any_acl()).await.unwrap()), left);
            stop(node).await;
        })
    });
}

#[test]
fn an_invalid_acl_answers_42_and_creates_nothing_else_of_the_request() {
    lotse_sim::check_few_seeds(2, |seed| {
        Sim::new(seed).run(|rt| async move {
            let (node, _root) = acl_node(&rt).await;
            let mut alice = acl_admin(&rt, "k", KAFKA_ADDR, "alice", "alice-pw");
            let first = creation(k::TOPIC, "orders", k::LITERAL, "User:bob", k::READ, k::ALLOW);
            let last = creation(k::CLUSTER, "kafka-cluster", k::LITERAL, "User:bob", k::ALL, k::ALLOW);
            let invalid = vec![
                creation(k::ANY, "orders", k::LITERAL, "User:bob", k::READ, k::ALLOW),
                creation(k::UNKNOWN, "orders", k::LITERAL, "User:bob", k::READ, k::ALLOW),
                creation(k::TOPIC, "orders", k::MATCH, "User:bob", k::READ, k::ALLOW),
                creation(k::TOPIC, "orders", k::ANY, "User:bob", k::READ, k::ALLOW),
                creation(k::TOPIC, "", k::LITERAL, "User:bob", k::READ, k::ALLOW),
                creation(k::TOPIC, "orders", k::LITERAL, "", k::READ, k::ALLOW),
                creation(k::TOPIC, "orders", k::LITERAL, "bob", k::READ, k::ALLOW),
                creation(k::TOPIC, "orders", k::LITERAL, "Role:bob", k::READ, k::ALLOW),
                creation(k::TOPIC, "orders", k::LITERAL, "User:bob", k::ANY, k::ALLOW),
                creation(k::TOPIC, "orders", k::LITERAL, "User:bob", k::UNKNOWN, k::ALLOW),
                creation(k::TOPIC, "orders", k::LITERAL, "User:bob", k::READ, k::ANY),
                creation(k::TOPIC, "orders", k::LITERAL, "User:bob", k::READ, k::UNKNOWN),
                creation(k::CLUSTER, "my-cluster", k::LITERAL, "User:bob", k::ALL, k::ALLOW),
            ];
            // Kafka 4.4.0's controller takes a literal name with `*` in it: that name alone.
            let starred = creation(k::TOPIC, "ord*", k::LITERAL, "User:bob", k::READ, k::ALLOW);
            let mut request = vec![first.clone()];
            request.extend(invalid.iter().cloned());
            request.push(starred.clone());
            request.push(last.clone());
            let answer = alice.create_acls(3, request).await.unwrap();
            let mut expected = vec![0];
            expected.extend(std::iter::repeat_n(INVALID_REQUEST, invalid.len()));
            expected.extend([0, 0]);
            assert_eq!(codes(&answer), expected, "{answer:?}");
            assert!(
                answer
                    .results
                    .iter()
                    .filter(|r| r.error_code != 0)
                    .all(|r| r.error_message.as_ref().is_some_and(|m| !m.is_empty())),
                "each refusal says why: {answer:?}"
            );
            // Kafka answers per creation: the valid ones are created, nothing of the invalid ones.
            let mut created = vec![row_of(&first), row_of(&starred), row_of(&last)];
            created.sort();
            assert_eq!(rows(&alice.describe_acls(3, any_acl()).await.unwrap()), created);
            stop(node).await;
        })
    });
}

#[test]
fn a_non_admin_gets_31_for_all_three() {
    lotse_sim::check_few_seeds(2, |seed| {
        Sim::new(seed).run(|rt| async move {
            let (node, root) = acl_node(&rt).await;
            let tenant = lotse_server::DEFAULT_TENANT;
            root.alter_role_bindings(
                vec![
                    user_binding("bob", role::PRODUCER, tenant),
                    user_binding("carol", role::TENANT_ADMIN, tenant),
                    user_binding("dave", role::CLUSTER_VIEWER, tenant),
                ],
                Vec::new(),
            )
            .await
            .unwrap();
            let mut alice = acl_admin(&rt, "k", KAFKA_ADDR, "alice", "alice-pw");
            // An ACL allowing everything on the Cluster resource makes no admin (ADR 0156).
            let everything = vec![
                creation(k::CLUSTER, "kafka-cluster", k::LITERAL, "User:bob", k::ALL, k::ALLOW),
                creation(k::CLUSTER, "kafka-cluster", k::LITERAL, "User:dave", k::ALL, k::ALLOW),
            ];
            assert_eq!(codes(&alice.create_acls(3, everything).await.unwrap()), [0, 0]);
            rt.sleep(TICK * 20).await;
            let before = rows(&alice.describe_acls(3, any_acl()).await.unwrap());

            for (user, password) in [("bob", "bob-pw"), ("dave", "dave-pw")] {
                let mut them = acl_admin(&rt, user, KAFKA_ADDR, user, password);
                let topic = creation(k::TOPIC, "orders", k::LITERAL, "User:bob", k::READ, k::ALLOW);
                let created = them.create_acls(3, vec![topic.clone(), topic]).await.unwrap();
                assert_eq!(codes(&created), [CLUSTER_AUTHORIZATION_FAILED; 2], "{user} creates");
                let described = them.describe_acls(3, any_acl()).await.unwrap();
                assert_eq!(described.error_code, CLUSTER_AUTHORIZATION_FAILED, "{user} describes");
                assert!(described.resources.is_empty(), "{user} sees no ACL");
                let deleted = them.delete_acls(3, vec![deleting(&any_acl()), deleting(&any_acl())]).await.unwrap();
                let refusals: Vec<i16> = deleted.filter_results.iter().map(|f| f.error_code).collect();
                assert_eq!(refusals, [CLUSTER_AUTHORIZATION_FAILED; 2], "{user} deletes");
                assert!(deleted.filter_results.iter().all(|f| f.matching_acls.is_empty()));
            }
            assert_eq!(rows(&alice.describe_acls(3, any_acl()).await.unwrap()), before, "nothing changed");

            // An admin of the whole tenant, by role, manages its ACLs.
            let mut carol = acl_admin(&rt, "carol", KAFKA_ADDR, "carol", "carol-pw");
            let topic = creation(k::TOPIC, "orders", k::LITERAL, "User:bob", k::READ, k::ALLOW);
            assert_eq!(codes(&carol.create_acls(3, vec![topic]).await.unwrap()), [0]);
            assert_eq!(carol.describe_acls(3, any_acl()).await.unwrap().resources.len(), 2);
            stop(node).await;
        })
    });
}

#[test]
fn acls_are_per_listener_tenant() {
    lotse_sim::check_few_seeds(2, |seed| {
        Sim::new(seed).run(|rt| async move {
            let node = node_with(&rt, two_listeners()).await;
            let root = native(&rt, "admin", "alice", "alice-pw", "payments");
            kafka_groups_on(&rt, &root).await;
            root.create_tenant("payments").await.unwrap();
            root.create_tenant("billing").await.unwrap();
            root.alter_role_bindings(vec![user_binding("carol", role::TENANT_ADMIN, "billing")], Vec::new())
                .await
                .unwrap();
            rt.sleep(TICK * 20).await;
            let mut payments = acl_admin(&rt, "k", "n1:9092", "alice", "alice-pw");
            let mut billing = acl_admin(&rt, "k", "n1:9093", "alice", "alice-pw");
            let p = creation(k::TOPIC, "invoices", k::LITERAL, "User:bob", k::READ, k::ALLOW);
            let b = creation(k::TOPIC, "invoices", k::LITERAL, "User:bob", k::WRITE, k::ALLOW);
            assert_eq!(codes(&payments.create_acls(3, vec![p.clone()]).await.unwrap()), [0]);
            assert_eq!(codes(&billing.create_acls(3, vec![b.clone()]).await.unwrap()), [0]);

            assert_eq!(rows(&payments.describe_acls(3, any_acl()).await.unwrap()), [row_of(&p)]);
            assert_eq!(rows(&billing.describe_acls(3, any_acl()).await.unwrap()), [row_of(&b)]);
            let native_payments = root.describe_acls("payments", Default::default()).await.unwrap();
            assert_eq!(native_payments.len(), 1, "{native_payments:?}");
            // A delete through one listener removes nothing of the other tenant's.
            let gone = billing.delete_acls(3, vec![deleting(&any_acl())]).await.unwrap();
            assert_eq!(removed(&gone), vec![(0, vec![row_of(&b)])]);
            assert_eq!(rows(&payments.describe_acls(3, any_acl()).await.unwrap()), [row_of(&p)]);
            assert!(root.describe_acls("billing", Default::default()).await.unwrap().is_empty());

            // An admin of one tenant manages its ACLs, and only through its listener.
            let mut carol_billing = acl_admin(&rt, "c", "n1:9093", "carol", "carol-pw");
            let mut carol_payments = acl_admin(&rt, "c", "n1:9092", "carol", "carol-pw");
            assert_eq!(codes(&carol_billing.create_acls(3, vec![b.clone()]).await.unwrap()), [0]);
            let refused = carol_payments.create_acls(3, vec![b.clone()]).await.unwrap();
            assert_eq!(codes(&refused), [CLUSTER_AUTHORIZATION_FAILED]);
            let refused = carol_payments.describe_acls(3, any_acl()).await.unwrap();
            assert_eq!(refused.error_code, CLUSTER_AUTHORIZATION_FAILED);
            assert_eq!(rows(&payments.describe_acls(3, any_acl()).await.unwrap()), [row_of(&p)]);
            stop(node).await;
        })
    });
}

#[test]
fn acls_are_refused_with_35_while_0_4_is_in_force() {
    lotse_sim::check_few_seeds(2, |seed| {
        Sim::new(seed).run(|rt| async move {
            use lotse_proto::cluster_version::of;
            let nodes = cluster(&rt, |_| lotse_server::version::Versions {
                release: "0.4.2".into(),
                oldest: of(0, 3),
                newest: of(0, 4),
            })
            .await;
            let root = cluster_admin(&rt);
            cluster_version_is(&rt, &root, of(0, 4)).await;
            let leader = metadata_leader(&rt, &nodes).await;
            let other = (1..=NODES).find(|n| *n != leader).unwrap();
            // The leader, and a node that would forward: the same answer from both, not a forward refused.
            for node in [leader, other] {
                let addr = format!("n{node}:9092");
                let mut alice = acl_admin(&rt, &format!("k{node}"), &addr, "alice", "alice-pw");
                let read = creation(k::TOPIC, "orders", k::LITERAL, "User:bob", k::READ, k::ALLOW);
                let invalid = creation(k::ANY, "orders", k::LITERAL, "User:bob", k::READ, k::ALLOW);
                let created = alice.create_acls(3, vec![read.clone(), invalid, read]).await.unwrap();
                assert_eq!(codes(&created), [UNSUPPORTED_VERSION, INVALID_REQUEST, UNSUPPORTED_VERSION], "n{node}");
                let deleted = alice.delete_acls(3, vec![deleting(&any_acl())]).await.unwrap();
                let refusals: Vec<i16> = deleted.filter_results.iter().map(|f| f.error_code).collect();
                assert_eq!(refusals, [UNSUPPORTED_VERSION], "n{node}");
                // A read needs no new format: answered, with nothing to show.
                let described = alice.describe_acls(3, any_acl()).await.unwrap();
                assert_eq!((described.error_code, described.resources.len()), (0, 0), "n{node}");
                // A non-admin is still refused for access first.
                let mut bob = acl_admin(&rt, &format!("b{node}"), &addr, "bob", "bob-pw");
                let one = creation(k::TOPIC, "o", k::LITERAL, "User:bob", k::READ, k::ALLOW);
                assert_eq!(codes(&bob.create_acls(3, vec![one]).await.unwrap()), [CLUSTER_AUTHORIZATION_FAILED]);
            }
            assert!(root.describe_acls(lotse_server::DEFAULT_TENANT, Default::default()).await.unwrap().is_empty());
            stop_all(nodes).await;
        })
    });
}

#[test]
fn acl_denials_and_changes_are_audited() {
    lotse_sim::check_few_seeds(2, |seed| {
        Sim::new(seed).run(|rt| async move {
            let (node, root) = acl_node(&rt).await;
            let tenant = lotse_server::DEFAULT_TENANT;
            root.alter_role_bindings(vec![user_binding("bob", role::PRODUCER, tenant)], Vec::new()).await.unwrap();
            rt.sleep(TICK * 20).await;
            let mut bob = acl_admin(&rt, "c1", KAFKA_ADDR, "bob", "bob-pw");
            let read = creation(k::TOPIC, "orders", k::LITERAL, "User:bob", k::READ, k::ALLOW);
            assert_eq!(codes(&bob.create_acls(3, vec![read.clone()]).await.unwrap()), [CLUSTER_AUTHORIZATION_FAILED]);
            assert_eq!(bob.describe_acls(3, any_acl()).await.unwrap().error_code, CLUSTER_AUTHORIZATION_FAILED);
            let deleted = bob.delete_acls(3, vec![deleting(&any_acl())]).await.unwrap();
            assert_eq!(deleted.filter_results[0].error_code, CLUSTER_AUTHORIZATION_FAILED);
            let mut alice = acl_admin(&rt, "c2", KAFKA_ADDR, "alice", "alice-pw");
            assert_eq!(codes(&alice.create_acls(3, vec![read]).await.unwrap()), [0]);
            assert_eq!(removed(&alice.delete_acls(3, vec![deleting(&any_acl())]).await.unwrap())[0].1.len(), 1);

            let has = |log: &[lotse_proto::AuditRecord], kind: &str, who: &str, action: &str, host: &str| {
                log.iter().any(|r| {
                    r.kind == kind
                        && r.principal == who
                        && r.action == action
                        && r.tenant == tenant
                        && r.peer.starts_with(host)
                })
            };
            let wanted = |log: &[lotse_proto::AuditRecord]| {
                has(log, "denied", "user:bob", "CreateAcls", "c1")
                    && has(log, "denied", "user:bob", "DescribeAcls", "c1")
                    && has(log, "denied", "user:bob", "DeleteAcls", "c1")
                    // A change names no peer: it is copied from the metadata log.
                    && has(log, "change", "user:alice", "add_acls", "")
                    && has(log, "change", "user:alice", "remove_acls", "")
            };
            let mut log = Vec::new();
            for _ in 0..300 {
                log = audit_log(&root).await;
                if wanted(&log) {
                    break;
                }
                rt.sleep(TICK * 10).await;
            }
            assert!(wanted(&log), "the refusals and the changes are recorded with who, what and from where: {log:?}");
            stop(node).await;
        })
    });
}

#[test]
fn acl_writes_and_reads_work_from_any_node() {
    lotse_sim::check_few_seeds(2, |seed| {
        Sim::new(seed).run(|rt| async move {
            let nodes = cluster(&rt, |_| Default::default()).await;
            let root = cluster_admin(&rt);
            cluster_version_is(&rt, &root, lotse_proto::cluster_version::of(0, 5)).await;
            let leader = metadata_leader(&rt, &nodes).await;
            let other = (1..=NODES).find(|n| *n != leader).unwrap();
            // Forwarded to the metadata leader as the principal (ADR 0152).
            let mut alice = acl_admin(&rt, "k", &format!("n{other}:9092"), "alice", "alice-pw");
            let read = creation(k::TOPIC, "orders", k::LITERAL, "User:bob", k::READ, k::ALLOW);
            assert_eq!(codes(&alice.create_acls(3, vec![read.clone()]).await.unwrap()), [0]);
            let mut seen = Vec::new();
            for _ in 0..100 {
                seen = rows(&alice.describe_acls(3, any_acl()).await.unwrap());
                if !seen.is_empty() {
                    break;
                }
                rt.sleep(TICK * 10).await;
            }
            assert_eq!(seen, [row_of(&read)], "node {other} serves what leader {leader} wrote");
            let gone = alice.delete_acls(3, vec![deleting(&any_acl())]).await.unwrap();
            assert_eq!(removed(&gone), vec![(0, vec![row_of(&read)])]);
            assert!(root.describe_acls(lotse_server::DEFAULT_TENANT, Default::default()).await.unwrap().is_empty());
            stop_all(nodes).await;
        })
    });
}

// Kafka's user SCRAM credential requests (ADR 0157).

use lotse_kafka::messages::{
    AlterUserScramCredentialsRequest, AlterUserScramCredentialsResponse, DescribeUserScramCredentialsRequest,
    DescribeUserScramCredentialsResponse,
};

const RESOURCE_NOT_FOUND: i16 = 91;
const DUPLICATE_RESOURCE: i16 = 92;
const UNACCEPTABLE_CREDENTIAL: i16 = 93;
const SHA_256: i8 = 1;
const SHA_512: i8 = 2;

/// Per user of an alter's answer, sorted: the user and the code.
fn alter_codes(a: &AlterUserScramCredentialsResponse) -> Vec<(String, i16)> {
    let mut out: Vec<(String, i16)> = a.results.iter().map(|r| (r.user.clone(), r.error_code)).collect();
    out.sort();
    out
}

/// A user of a describe's answer: the user, the code and its mechanisms with their iterations.
type Described = (String, i16, Vec<(i8, i32)>);

/// Per user of a describe's answer, sorted: the user, the code and its mechanisms with their iterations, sorted.
fn described(d: &DescribeUserScramCredentialsResponse) -> Vec<Described> {
    let mut out: Vec<Described> = d
        .results
        .iter()
        .map(|r| {
            let mut infos: Vec<(i8, i32)> = r.credential_infos.iter().map(|c| (c.mechanism, c.iterations)).collect();
            infos.sort();
            (r.user.clone(), r.error_code, infos)
        })
        .collect();
    out.sort();
    out
}

/// One user's mechanisms as a describe of that user alone answers them: the code and the mechanisms.
async fn mechanisms_of(admin: &mut testing::Client<SimRuntime>, user: &str) -> (i16, Vec<(i8, i32)>) {
    let d = admin.describe_user_scram_credentials(Some(vec![user.to_string()])).await.unwrap();
    assert_eq!(d.error_code, 0, "{d:?}");
    let (_, code, infos) = described(&d).into_iter().next().expect("one result per user asked for");
    (code, infos)
}

/// Whether `user` signs in with `password` over SCRAM of `hash`, on a new connection from `host`.
async fn signs_in(rt: &SimRuntime, host: &str, hash: ScramHash, user: &str, password: &str) -> bool {
    let conn = connect(rt, host).await;
    let answer = match hash {
        ScramHash::Sha256 => scram_256(&conn, user, password).await,
        ScramHash::Sha512 => scram(&conn, user, password).await,
    };
    answer.error_code == 0
}

/// Upserts `user`'s credential of `hash` for `password` through Kafka, as alice; the code.
async fn upsert(admin: &mut testing::Client<SimRuntime>, user: &str, hash: ScramHash, password: &str) -> i16 {
    let u = testing::scram_upsertion(user, hash, password, format!("salt-{user}-{hash:?}").as_bytes(), 4096);
    let a = admin.alter_user_scram_credentials(Vec::new(), vec![u]).await.unwrap();
    assert_eq!(a.results.len(), 1, "{a:?}");
    a.results[0].error_code
}

#[test]
fn user_scram_apis_are_in_the_api_versions_table() {
    let table = lotse_kafka::frame::api_versions_table();
    let range = |key: i16| table.iter().find(|a| a.api_key == key).map(|a| (a.min_version, a.max_version));
    assert_eq!(range(DescribeUserScramCredentialsRequest::API_KEY), Some((0, 0)));
    assert_eq!(range(AlterUserScramCredentialsRequest::API_KEY), Some((0, 0)));
}

#[test]
fn describe_lists_mechanisms_and_iterations_but_no_keys() {
    lotse_sim::check_few_seeds(2, |seed| {
        Sim::new(seed).run(|rt| async move {
            let (node, root) = acl_node(&rt).await;
            let mut alice = acl_admin(&rt, "k", KAFKA_ADDR, "alice", "alice-pw");
            let salt = b"a-salt-nobody-else-uses";
            let both = [ScramHash::Sha512, ScramHash::Sha256];
            for (hash, iterations) in both.into_iter().zip([4096, 8192]) {
                let u = testing::scram_upsertion("erin", hash, "erin-pw", salt, iterations);
                let a = alice.alter_user_scram_credentials(Vec::new(), vec![u]).await.unwrap();
                assert_eq!(alter_codes(&a), [("erin".to_string(), 0)]);
            }
            root.set_user_password("frank", "frank-pw").await.unwrap();
            rt.sleep(TICK * 20).await;

            let all = alice.describe_user_scram_credentials(None).await.unwrap();
            assert_eq!(all.error_code, 0);
            let all = described(&all);
            let of = |user: &str| all.iter().find(|r| r.0 == user).map(|r| (r.1, r.2.clone()));
            assert_eq!(of("erin"), Some((0, vec![(SHA_256, 8192), (SHA_512, 4096)])));
            // A configured user has SCRAM-SHA-512's alone; a password set natively from 0.5 has both.
            assert_eq!(of("bob"), Some((0, vec![(SHA_512, 4096)])));
            assert_eq!(of("frank").map(|f| f.1.len()), Some(2));

            let asked =
                alice.describe_user_scram_credentials(Some(vec!["erin".into(), "nobody".into()])).await.unwrap();
            let asked_rows = described(&asked);
            assert_eq!(asked_rows[0], ("erin".to_string(), 0, vec![(SHA_256, 8192), (SHA_512, 4096)]));
            assert_eq!((asked_rows[1].0.as_str(), asked_rows[1].1), ("nobody", RESOURCE_NOT_FOUND));
            assert!(asked_rows[1].2.is_empty());

            // Nothing of the credentials is in the answer: not the salt, not a key, not the salted password.
            let mut bytes = BytesMut::new();
            asked.encode(&mut bytes, 0);
            let secrets = [
                salt.to_vec(),
                ScramHash::Sha512.salted_password("erin-pw", salt, 4096),
                ScramCredential::new(ScramHash::Sha512, "erin-pw", salt, 4096).stored_key,
                ScramCredential::new(ScramHash::Sha512, "erin-pw", salt, 4096).server_key,
                ScramCredential::new(ScramHash::Sha256, "erin-pw", salt, 8192).stored_key,
            ];
            for secret in secrets {
                assert!(!bytes.windows(secret.len()).any(|w| w == secret.as_slice()), "a secret in {asked:?}");
            }
            stop(node).await;
        })
    });
}

#[test]
fn an_upsert_of_sha256_keeps_sha512() {
    lotse_sim::check_few_seeds(2, |seed| {
        Sim::new(seed).run(|rt| async move {
            let (node, root) = acl_node(&rt).await;
            root.set_user_password("erin", "erin-pw").await.unwrap();
            rt.sleep(TICK * 20).await;
            let mut alice = acl_admin(&rt, "k", KAFKA_ADDR, "alice", "alice-pw");
            assert_eq!(upsert(&mut alice, "erin", ScramHash::Sha256, "new-256").await, 0);
            rt.sleep(TICK * 20).await;
            assert!(signs_in(&rt, "c1", ScramHash::Sha512, "erin", "erin-pw").await, "SHA-512 is kept");
            assert!(signs_in(&rt, "c2", ScramHash::Sha256, "erin", "new-256").await, "SHA-256 is the new one");
            assert!(!signs_in(&rt, "c3", ScramHash::Sha256, "erin", "erin-pw").await, "the old SHA-256 is gone");
            // And the other way: a new SHA-512 keeps the SHA-256 credential.
            assert_eq!(upsert(&mut alice, "erin", ScramHash::Sha512, "new-512").await, 0);
            rt.sleep(TICK * 20).await;
            assert!(signs_in(&rt, "c4", ScramHash::Sha512, "erin", "new-512").await);
            assert!(signs_in(&rt, "c5", ScramHash::Sha256, "erin", "new-256").await);
            stop(node).await;
        })
    });
}

#[test]
fn an_upsert_with_a_salted_password_lets_the_user_sign_in() {
    lotse_sim::check_few_seeds(2, |seed| {
        Sim::new(seed).run(|rt| async move {
            let (node, _root) = acl_node(&rt).await;
            let mut alice = acl_admin(&rt, "k", KAFKA_ADDR, "alice", "alice-pw");
            // The salted password is derived here, in the client; the node never sees the password.
            let u = testing::scram_upsertion("gina", ScramHash::Sha512, "gina-pw", b"gina-salt-512", 4096);
            assert_eq!(alter_codes(&alice.alter_user_scram_credentials(Vec::new(), vec![u]).await.unwrap())[0].1, 0);
            let u = testing::scram_upsertion("gina", ScramHash::Sha256, "gina-pw", b"gina-salt-256", 4096);
            assert_eq!(alter_codes(&alice.alter_user_scram_credentials(Vec::new(), vec![u]).await.unwrap())[0].1, 0);
            rt.sleep(TICK * 20).await;
            assert!(signs_in(&rt, "c1", ScramHash::Sha256, "gina", "gina-pw").await, "SCRAM-SHA-256");
            assert!(signs_in(&rt, "c2", ScramHash::Sha512, "gina", "gina-pw").await, "SCRAM-SHA-512");
            assert!(!signs_in(&rt, "c3", ScramHash::Sha256, "gina", "wrong").await);
            assert_eq!(plain_outcome(&rt, "c4", "", "gina", "gina-pw").await.0, 0, "PLAIN against SHA-512's");
            stop(node).await;
        })
    });
}

/// SCRAM-SHA-256 alone cannot be held (ADR 0157): a user without SCRAM-SHA-512's gets it first.
#[test]
fn sha256_for_a_user_without_sha512_is_refused_with_93() {
    lotse_sim::check_few_seeds(2, |seed| {
        Sim::new(seed).run(|rt| async move {
            let (node, _root) = acl_node(&rt).await;
            let mut alice = acl_admin(&rt, "k", KAFKA_ADDR, "alice", "alice-pw");
            assert_eq!(upsert(&mut alice, "hugo", ScramHash::Sha256, "hugo-pw").await, UNACCEPTABLE_CREDENTIAL);
            assert_eq!(mechanisms_of(&mut alice, "hugo").await.0, RESOURCE_NOT_FOUND, "nothing was written");
            assert_eq!(upsert(&mut alice, "hugo", ScramHash::Sha512, "hugo-pw").await, 0);
            assert_eq!(upsert(&mut alice, "hugo", ScramHash::Sha256, "hugo-pw").await, 0);
            rt.sleep(TICK * 20).await;
            assert!(signs_in(&rt, "c1", ScramHash::Sha256, "hugo", "hugo-pw").await);
            stop(node).await;
        })
    });
}

#[test]
fn deleting_one_mechanism_keeps_the_other() {
    lotse_sim::check_few_seeds(2, |seed| {
        Sim::new(seed).run(|rt| async move {
            let (node, root) = acl_node(&rt).await;
            root.set_user_password("erin", "erin-pw").await.unwrap();
            rt.sleep(TICK * 20).await;
            let mut alice = acl_admin(&rt, "k", KAFKA_ADDR, "alice", "alice-pw");
            // SCRAM-SHA-512 cannot go while SCRAM-SHA-256 stays: SHA-256 alone cannot be held.
            let a = alice.alter_user_scram_credentials(vec![testing::scram_deletion("erin", SHA_512)], Vec::new());
            assert_eq!(alter_codes(&a.await.unwrap()), [("erin".to_string(), UNACCEPTABLE_CREDENTIAL)]);
            let a = alice.alter_user_scram_credentials(vec![testing::scram_deletion("erin", SHA_256)], Vec::new());
            assert_eq!(alter_codes(&a.await.unwrap()), [("erin".to_string(), 0)]);
            rt.sleep(TICK * 20).await;
            assert!(signs_in(&rt, "c1", ScramHash::Sha512, "erin", "erin-pw").await, "SHA-512 is kept");
            assert!(!signs_in(&rt, "c2", ScramHash::Sha256, "erin", "erin-pw").await, "SHA-256 is gone");
            let (code, infos) = mechanisms_of(&mut alice, "erin").await;
            assert_eq!((code, infos.iter().map(|i| i.0).collect::<Vec<_>>()), (0, vec![SHA_512]));
            // Deleting it again: there is nothing to delete.
            let a = alice.alter_user_scram_credentials(vec![testing::scram_deletion("erin", SHA_256)], Vec::new());
            assert_eq!(alter_codes(&a.await.unwrap()), [("erin".to_string(), RESOURCE_NOT_FOUND)]);
            stop(node).await;
        })
    });
}

#[test]
fn deleting_the_last_mechanism_removes_the_user_credential() {
    lotse_sim::check_few_seeds(2, |seed| {
        Sim::new(seed).run(|rt| async move {
            let (node, root) = acl_node(&rt).await;
            let mut alice = acl_admin(&rt, "k", KAFKA_ADDR, "alice", "alice-pw");
            assert_eq!(upsert(&mut alice, "ivan", ScramHash::Sha512, "ivan-pw").await, 0);
            rt.sleep(TICK * 20).await;
            assert!(signs_in(&rt, "c1", ScramHash::Sha512, "ivan", "ivan-pw").await);
            let a = alice.alter_user_scram_credentials(vec![testing::scram_deletion("ivan", SHA_512)], Vec::new());
            assert_eq!(alter_codes(&a.await.unwrap()), [("ivan".to_string(), 0)]);
            rt.sleep(TICK * 20).await;
            assert!(!signs_in(&rt, "c2", ScramHash::Sha512, "ivan", "ivan-pw").await);
            assert_eq!(mechanisms_of(&mut alice, "ivan").await.0, RESOURCE_NOT_FOUND);
            assert!(!root.describe_users().await.unwrap().iter().any(|u| u.name == "ivan"), "the user is gone");
            let a = alice.alter_user_scram_credentials(vec![testing::scram_deletion("ivan", SHA_512)], Vec::new());
            assert_eq!(alter_codes(&a.await.unwrap()), [("ivan".to_string(), RESOURCE_NOT_FOUND)]);
            stop(node).await;
        })
    });
}

#[test]
fn unacceptable_iterations_answer_93() {
    lotse_sim::check_few_seeds(2, |seed| {
        Sim::new(seed).run(|rt| async move {
            let (node, _root) = acl_node(&rt).await;
            let mut alice = acl_admin(&rt, "k", KAFKA_ADDR, "alice", "alice-pw");
            let with = |user: &str, iterations: i32| {
                testing::scram_upsertion(user, ScramHash::Sha512, "pw", b"some-salt", iterations)
            };
            let mut no_salt = with("u-no-salt", 4096);
            no_salt.salt = Bytes::new();
            let mut unknown = with("u-unknown", 4096);
            unknown.mechanism = 3;
            let mut zero = with("u-zero", 4096);
            zero.mechanism = 0;
            let upsertions = vec![
                with("u-4095", 4095),
                with("u-4096", 4096),
                with("u-16384", 16_384),
                with("u-16385", 16_385),
                with("u-negative", -1),
                with("", 4096),
                no_salt,
                unknown,
                zero,
            ];
            let a = alice.alter_user_scram_credentials(Vec::new(), upsertions).await.unwrap();
            let s = |u: &str, c: i16| (u.to_string(), c);
            assert_eq!(
                alter_codes(&a),
                [
                    s("", UNACCEPTABLE_CREDENTIAL),
                    s("u-16384", 0),
                    s("u-16385", UNACCEPTABLE_CREDENTIAL),
                    s("u-4095", UNACCEPTABLE_CREDENTIAL),
                    s("u-4096", 0),
                    s("u-negative", UNACCEPTABLE_CREDENTIAL),
                    s("u-no-salt", UNACCEPTABLE_CREDENTIAL),
                    s("u-unknown", UNSUPPORTED_SASL_MECHANISM),
                    s("u-zero", UNSUPPORTED_SASL_MECHANISM),
                ]
            );
            let deletions = vec![testing::scram_deletion("u-4096", 3), testing::scram_deletion("", SHA_512)];
            let a = alice.alter_user_scram_credentials(deletions, Vec::new()).await.unwrap();
            assert_eq!(alter_codes(&a), [s("", UNACCEPTABLE_CREDENTIAL), s("u-4096", UNSUPPORTED_SASL_MECHANISM)]);
            assert_eq!(UNACCEPTABLE_CREDENTIAL, 93, "Kafka's UNACCEPTABLE_CREDENTIAL");
            rt.sleep(TICK * 20).await;
            let all = described(&alice.describe_user_scram_credentials(None).await.unwrap());
            let names: Vec<&str> = all.iter().map(|r| r.0.as_str()).filter(|n| n.starts_with("u-")).collect();
            assert_eq!(names, ["u-16384", "u-4096"], "only what was accepted was written");
            stop(node).await;
        })
    });
}

#[test]
fn only_cluster_admins_alter_credentials() {
    lotse_sim::check_few_seeds(2, |seed| {
        Sim::new(seed).run(|rt| async move {
            let (node, root) = acl_node(&rt).await;
            let tenant = lotse_server::DEFAULT_TENANT;
            root.alter_role_bindings(vec![user_binding("bob", role::TENANT_ADMIN, tenant)], Vec::new()).await.unwrap();
            // An ACL never makes an admin: bob may do everything on the Cluster by ACL, and still may not.
            let mut alice = acl_admin(&rt, "k", KAFKA_ADDR, "alice", "alice-pw");
            let all = creation(k::CLUSTER, "kafka-cluster", k::LITERAL, "User:bob", k::ALL, k::ALLOW);
            assert_eq!(codes(&alice.create_acls(3, vec![all]).await.unwrap()), [0]);
            rt.sleep(TICK * 20).await;

            let mut bob = acl_admin(&rt, "b", KAFKA_ADDR, "bob", "bob-pw");
            let upsertions = vec![
                testing::scram_upsertion("mallory", ScramHash::Sha512, "pw", b"salt", 4096),
                testing::scram_upsertion("alice", ScramHash::Sha256, "pw", b"salt", 4096),
            ];
            let deletions = vec![testing::scram_deletion("carol", SHA_512), testing::scram_deletion("alice", SHA_512)];
            let a = bob.alter_user_scram_credentials(deletions, upsertions).await.unwrap();
            let s = |u: &str| (u.to_string(), CLUSTER_AUTHORIZATION_FAILED);
            assert_eq!(alter_codes(&a), [s("alice"), s("carol"), s("mallory")], "one answer per user, all refused");
            let d = bob.describe_user_scram_credentials(None).await.unwrap();
            assert_eq!((d.error_code, d.results.len()), (CLUSTER_AUTHORIZATION_FAILED, 0));
            let d = bob.describe_user_scram_credentials(Some(vec!["carol".into()])).await.unwrap();
            assert_eq!(d.error_code, CLUSTER_AUTHORIZATION_FAILED);
            assert_eq!(d.results.iter().map(|r| r.error_code).collect::<Vec<_>>(), [CLUSTER_AUTHORIZATION_FAILED]);

            rt.sleep(TICK * 20).await;
            assert_eq!(mechanisms_of(&mut alice, "mallory").await.0, RESOURCE_NOT_FOUND, "nothing was written");
            assert!(signs_in(&rt, "c1", ScramHash::Sha512, "carol", "carol-pw").await);
            stop(node).await;
        })
    });
}

#[test]
fn a_user_named_twice_answers_92() {
    lotse_sim::check_few_seeds(2, |seed| {
        Sim::new(seed).run(|rt| async move {
            let (node, _root) = acl_node(&rt).await;
            let mut alice = acl_admin(&rt, "k", KAFKA_ADDR, "alice", "alice-pw");
            let u = |user: &str, hash| testing::scram_upsertion(user, hash, "pw", b"salt", 4096);
            // Kafka 4.4.0's `ScramControlManager`: a user named a second time is a duplicate, whatever the
            // mechanisms: the same mechanism upserted twice or three times, two mechanisms upserted, deleted
            // twice, a deletion with an upsertion of another mechanism, and a second entry that is itself invalid
            // (the duplicate is found first). The rest of the request is carried out.
            let mut bad = u("val", ScramHash::Sha256);
            bad.iterations = 1;
            let upsertions = vec![
                u("jo", ScramHash::Sha512),
                u("jo", ScramHash::Sha512),
                u("kim", ScramHash::Sha256),
                u("lu", ScramHash::Sha512),
                u("lu", ScramHash::Sha512),
                u("lu", ScramHash::Sha512),
                u("max", ScramHash::Sha512),
                u("pat", ScramHash::Sha512),
                u("pat", ScramHash::Sha256),
                u("val", ScramHash::Sha512),
                bad,
            ];
            let deletions = vec![
                testing::scram_deletion("kim", SHA_512),
                testing::scram_deletion("ned", SHA_512),
                testing::scram_deletion("ned", SHA_256),
            ];
            let a = alice.alter_user_scram_credentials(deletions, upsertions).await.unwrap();
            let s = |u: &str, c: i16| (u.to_string(), c);
            assert_eq!(
                alter_codes(&a),
                [
                    s("jo", DUPLICATE_RESOURCE),
                    s("kim", DUPLICATE_RESOURCE),
                    s("lu", DUPLICATE_RESOURCE),
                    s("max", 0),
                    s("ned", DUPLICATE_RESOURCE),
                    s("pat", DUPLICATE_RESOURCE),
                    s("val", DUPLICATE_RESOURCE),
                ]
            );
            rt.sleep(TICK * 20).await;
            for user in ["jo", "kim", "lu", "pat", "val"] {
                assert_eq!(mechanisms_of(&mut alice, user).await.0, RESOURCE_NOT_FOUND, "{user}: nothing written");
            }
            let d = alice.describe_user_scram_credentials(Some(vec!["max".into(), "max".into()])).await.unwrap();
            assert_eq!(described(&d).iter().map(|r| (r.0.as_str(), r.1)).collect::<Vec<_>>(), [("max", 92)]);
            stop(node).await;
        })
    });
}

/// A user's two mechanisms are set one request each, as Kafka's controller takes them (a user named twice in a
/// request is a duplicate): SCRAM-SHA-512's first, as Lotse holds SCRAM-SHA-256's only beside it, and deleted the
/// other way round, the last deletion removing the user.
#[test]
fn a_user_s_mechanisms_are_set_one_request_each() {
    lotse_sim::check_few_seeds(2, |seed| {
        Sim::new(seed).run(|rt| async move {
            let (node, _root) = acl_node(&rt).await;
            let mut alice = acl_admin(&rt, "k", KAFKA_ADDR, "alice", "alice-pw");
            let both = vec![
                testing::scram_upsertion("quinn", ScramHash::Sha256, "quinn-pw", b"quinn-salt-256", 8192),
                testing::scram_upsertion("quinn", ScramHash::Sha512, "quinn-pw", b"quinn-salt-512", 4096),
            ];
            let a = alice.alter_user_scram_credentials(Vec::new(), both).await.unwrap();
            assert_eq!(alter_codes(&a), [("quinn".to_string(), DUPLICATE_RESOURCE)], "one answer for the user");
            for (hash, salt, iterations) in
                [(ScramHash::Sha512, &b"quinn-salt-512"[..], 4096), (ScramHash::Sha256, &b"quinn-salt-256"[..], 8192)]
            {
                let one = vec![testing::scram_upsertion("quinn", hash, "quinn-pw", salt, iterations)];
                let a = alice.alter_user_scram_credentials(Vec::new(), one).await.unwrap();
                assert_eq!(alter_codes(&a), [("quinn".to_string(), 0)]);
            }
            rt.sleep(TICK * 20).await;
            assert_eq!(mechanisms_of(&mut alice, "quinn").await, (0, vec![(SHA_256, 8192), (SHA_512, 4096)]));
            assert!(signs_in(&rt, "c1", ScramHash::Sha256, "quinn", "quinn-pw").await);
            assert!(signs_in(&rt, "c2", ScramHash::Sha512, "quinn", "quinn-pw").await);

            let both = vec![testing::scram_deletion("quinn", SHA_512), testing::scram_deletion("quinn", SHA_256)];
            let a = alice.alter_user_scram_credentials(both, Vec::new()).await.unwrap();
            assert_eq!(alter_codes(&a), [("quinn".to_string(), DUPLICATE_RESOURCE)]);
            for mechanism in [SHA_256, SHA_512] {
                let one = vec![testing::scram_deletion("quinn", mechanism)];
                let a = alice.alter_user_scram_credentials(one, Vec::new()).await.unwrap();
                assert_eq!(alter_codes(&a), [("quinn".to_string(), 0)]);
            }
            rt.sleep(TICK * 20).await;
            assert_eq!(mechanisms_of(&mut alice, "quinn").await.0, RESOURCE_NOT_FOUND, "the user is gone");
            stop(node).await;
        })
    });
}

#[test]
fn credentials_are_not_written_while_0_4_is_in_force() {
    lotse_sim::check_few_seeds(2, |seed| {
        Sim::new(seed).run(|rt| async move {
            use lotse_proto::cluster_version::of;
            let nodes = cluster(&rt, |_| lotse_server::version::Versions {
                release: "0.4.2".into(),
                oldest: of(0, 3),
                newest: of(0, 4),
            })
            .await;
            let root = cluster_admin(&rt);
            cluster_version_is(&rt, &root, of(0, 4)).await;
            root.set_user_password("erin", "erin-pw").await.unwrap();
            let leader = metadata_leader(&rt, &nodes).await;
            let other = (1..=NODES).find(|n| *n != leader).unwrap();
            for node in [leader, other] {
                let addr = format!("n{node}:9092");
                let mut alice = acl_admin(&rt, &format!("k{node}"), &addr, "alice", "alice-pw");
                let upsertions = vec![
                    testing::scram_upsertion("erin", ScramHash::Sha512, "other", b"salt", 4096),
                    testing::scram_upsertion("new", ScramHash::Sha512, "pw", b"salt", 4096),
                    testing::scram_upsertion("bad", ScramHash::Sha512, "pw", b"salt", 1),
                ];
                let deletions = vec![testing::scram_deletion("frank", SHA_512)];
                let a = alice.alter_user_scram_credentials(deletions, upsertions).await.unwrap();
                let s = |u: &str, c: i16| (u.to_string(), c);
                assert_eq!(
                    alter_codes(&a),
                    [
                        s("bad", UNACCEPTABLE_CREDENTIAL),
                        s("erin", UNSUPPORTED_VERSION),
                        s("frank", UNSUPPORTED_VERSION),
                        s("new", UNSUPPORTED_VERSION)
                    ],
                    "n{node}"
                );
                // A read needs no new format: SCRAM-SHA-512's alone at 0.4.
                let mut d = Vec::new();
                for _ in 0..100 {
                    d = described(&alice.describe_user_scram_credentials(Some(vec!["erin".into()])).await.unwrap());
                    if d.first().is_some_and(|r| r.1 == 0) {
                        break;
                    }
                    rt.sleep(TICK * 10).await;
                }
                assert_eq!(d, [("erin".to_string(), 0, vec![(SHA_512, 4096)])], "n{node}");
            }
            let users = root.describe_users().await.unwrap();
            assert!(!users.iter().any(|u| u.name == "new"), "nothing was written");
            assert!(users.iter().any(|u| u.name == "erin"));
            assert!(signs_in(&rt, "c1", ScramHash::Sha512, "erin", "erin-pw").await, "erin's password is unchanged");
            stop_all(nodes).await;
        })
    });
}

#[test]
fn credential_changes_are_audited_without_secrets() {
    lotse_sim::check_few_seeds(2, |seed| {
        Sim::new(seed).run(|rt| async move {
            let (node, root) = acl_node(&rt).await;
            let tenant = lotse_server::DEFAULT_TENANT;
            root.alter_role_bindings(vec![user_binding("bob", role::PRODUCER, tenant)], Vec::new()).await.unwrap();
            rt.sleep(TICK * 20).await;
            let mut alice = acl_admin(&rt, "c2", KAFKA_ADDR, "alice", "alice-pw");
            let salt = b"audited-salt-of-nina";
            let up = |hash| testing::scram_upsertion("nina", hash, "nina-pw", salt, 4096);
            for hash in [ScramHash::Sha512, ScramHash::Sha256] {
                let a = alice.alter_user_scram_credentials(Vec::new(), vec![up(hash)]).await.unwrap();
                assert_eq!(alter_codes(&a), [("nina".to_string(), 0)]);
            }
            let gone = alice.alter_user_scram_credentials(vec![testing::scram_deletion("nina", SHA_256)], Vec::new());
            assert_eq!(alter_codes(&gone.await.unwrap()), [("nina".to_string(), 0)]);
            let mut bob = acl_admin(&rt, "c1", KAFKA_ADDR, "bob", "bob-pw");
            let refused = bob.alter_user_scram_credentials(Vec::new(), vec![up(ScramHash::Sha512)]).await.unwrap();
            assert_eq!(alter_codes(&refused), [("nina".to_string(), CLUSTER_AUTHORIZATION_FAILED)]);
            let refused = bob.describe_user_scram_credentials(None).await.unwrap();
            assert_eq!(refused.error_code, CLUSTER_AUTHORIZATION_FAILED);

            let changes = |log: &[lotse_proto::AuditRecord]| -> Vec<lotse_proto::AuditRecord> {
                log.iter()
                    .filter(|r| r.kind == "change" && r.principal == "user:alice" && r.resource == "nina")
                    .cloned()
                    .collect()
            };
            let denied = |log: &[lotse_proto::AuditRecord], action: &str| {
                log.iter().any(|r| {
                    r.kind == "denied" && r.principal == "user:bob" && r.action == action && r.peer.starts_with("c1")
                })
            };
            let wanted = |log: &[lotse_proto::AuditRecord]| {
                changes(log).len() == 3 && denied(log, "AlterUser") && denied(log, "DescribeUsers")
            };
            let mut log = Vec::new();
            for _ in 0..300 {
                log = audit_log(&root).await;
                if wanted(&log) {
                    break;
                }
                rt.sleep(TICK * 10).await;
            }
            assert!(wanted(&log), "three changes by alice and bob's two refusals: {log:?}");
            let secrets: Vec<String> = [
                salt.to_vec(),
                ScramHash::Sha512.salted_password("nina-pw", salt, 4096),
                ScramCredential::new(ScramHash::Sha512, "nina-pw", salt, 4096).stored_key,
                ScramCredential::new(ScramHash::Sha512, "nina-pw", salt, 4096).server_key,
                ScramCredential::new(ScramHash::Sha256, "nina-pw", salt, 4096).stored_key,
            ]
            .iter()
            .flat_map(|s| {
                use base64::Engine as _;
                let hex: String = s.iter().map(|b| format!("{b:02x}")).collect();
                [hex, base64::engine::general_purpose::STANDARD.encode(s), String::from_utf8_lossy(s).into_owned()]
            })
            .collect();
            for r in changes(&log) {
                assert_eq!(r.action, "set_user");
                let text = format!("{} {}", r.before, r.after);
                assert!(text.contains("SCRAM-SHA-"), "the change names its mechanism: {text}");
                for s in &secrets {
                    assert!(!text.contains(s.as_str()), "a secret in the audit log: {text}");
                }
            }
            stop(node).await;
        })
    });
}

/// Writes go to the metadata leader from any node, as the principal (ADR 0152).
#[test]
fn credential_alters_work_from_any_node() {
    lotse_sim::check_few_seeds(2, |seed| {
        Sim::new(seed).run(|rt| async move {
            let nodes = cluster(&rt, |_| Default::default()).await;
            let root = cluster_admin(&rt);
            cluster_version_is(&rt, &root, lotse_proto::cluster_version::of(0, 5)).await;
            let leader = metadata_leader(&rt, &nodes).await;
            let other = (1..=NODES).find(|n| *n != leader).unwrap();
            let addr = format!("n{other}:9092");
            let mut alice = acl_admin(&rt, "k", &addr, "alice", "alice-pw");
            assert_eq!(upsert(&mut alice, "olga", ScramHash::Sha512, "olga-pw").await, 0);
            assert_eq!(upsert(&mut alice, "olga", ScramHash::Sha256, "olga-pw").await, 0);
            let mut seen = (0, Vec::new());
            for _ in 0..100 {
                seen = mechanisms_of(&mut alice, "olga").await;
                if seen.1.len() == 2 {
                    break;
                }
                rt.sleep(TICK * 10).await;
            }
            assert_eq!(seen, (0, vec![(SHA_256, 4096), (SHA_512, 4096)]), "node {other} serves what {leader} wrote");
            stop_all(nodes).await;
        })
    });
}

/// The metadata leader checks the cluster version itself (ADR 0157), not only the node that took the Kafka request:
/// that node's view may be ahead of a new leader's. A native `AlterUser` of one mechanism while 0.4 is in force is
/// refused and writes nothing.
#[test]
fn the_metadata_leader_writes_no_single_mechanism_while_0_4_is_in_force() {
    lotse_sim::check_few_seeds(2, |seed| {
        Sim::new(seed).run(|rt| async move {
            use lotse_proto::cluster_version::of;
            use lotse_proto::{AlterUserRequest, ErrorCode, Request, Response, ScramCredentialData};
            let old = lotse_server::version::Versions { newest: of(0, 4), ..Default::default() };
            let host = rt.node("n1").with_identity(Some(PeerIdentity::Node(1)));
            let node = node_at(&rt, &host, old).await;
            let root = native(&rt, "admin", "alice", "alice-pw", lotse_server::DEFAULT_TENANT);
            cluster_version_is(&rt, &root, of(0, 4)).await;
            let c = ScramCredential::new(ScramHash::Sha512, "pw", b"salt", 4096);
            let req = Request::AlterUser(AlterUserRequest {
                user: "pia".into(),
                credential: Some(ScramCredentialData {
                    iterations: c.iterations,
                    salt: c.salt.into(),
                    stored_key: c.stored_key.into(),
                    server_key: c.server_key.into(),
                }),
                credential_256: None,
                mechanisms: Some(SHA_512 as u8),
            });
            let conn = native_conn(&rt, "nat", "n1:9000").await;
            conn.send(lotse_proto::encode_request(1, &req)).await.unwrap();
            let frame = conn.recv().await.unwrap().expect("an answer");
            match lotse_proto::decode_response(frame, req.api_key()).unwrap().1 {
                Response::Admin(a) => assert_eq!(a.error, ErrorCode::UNSUPPORTED_VERSION, "{a:?}"),
                other => panic!("an admin answer: {other:?}"),
            }
            rt.sleep(TICK * 20).await;
            assert!(!root.describe_users().await.unwrap().iter().any(|u| u.name == "pia"), "nothing was written");
            stop(node).await;
        })
    });
}

// Kafka's client quotas (ADR 0158): `DescribeClientQuotas` and `AlterClientQuotas` on the byte rates of ADR 0148.

use lotse_auth::roles::Subject;
use lotse_kafka::messages::alter_client_quotas_request::EntryData as QuotaEntry;
use lotse_kafka::messages::{AlterClientQuotasResponse, DescribeClientQuotasResponse};

/// Kafka's filter match types.
const EXACT: i8 = 0;
const DEFAULT: i8 = 1;
const SPECIFIED: i8 = 2;

/// An entry setting (`Some`) or removing (`None`) quotas of user `name`, the default user for `None`.
fn user_quota(name: Option<&str>, ops: &[(&str, Option<f64>)]) -> QuotaEntry {
    testing::quota_entry(&[("user", name)], ops)
}

fn quota_codes(a: &AlterClientQuotasResponse) -> Vec<i16> {
    a.entries.iter().map(|e| e.error_code).collect()
}

/// A described entry: the user (`None` the default) and its values, sorted.
type QuotaRow = (Option<String>, Vec<(String, f64)>);

fn quota_rows(d: &DescribeClientQuotasResponse) -> Vec<QuotaRow> {
    let mut rows: Vec<QuotaRow> = d
        .entries
        .iter()
        .flatten()
        .map(|e| {
            assert_eq!(e.entity.len(), 1, "{e:?}");
            assert_eq!(e.entity[0].entity_type, "user");
            let mut values: Vec<(String, f64)> = e.values.iter().map(|v| (v.key.clone(), v.value)).collect();
            values.sort_by(|a, b| a.0.cmp(&b.0));
            (e.entity[0].entity_name.clone(), values)
        })
        .collect();
    rows.sort_by(|a, b| a.0.cmp(&b.0));
    rows
}

fn row(user: Option<&str>, values: &[(&str, f64)]) -> QuotaRow {
    (user.map(str::to_string), values.iter().map(|(k, v)| (k.to_string(), *v)).collect())
}

/// The native rate of `user` (`None` the tenant's own) in the default tenant: in and out.
async fn native_rate(root: &Client<SimRuntime>, user: Option<&str>) -> Option<(Option<u64>, Option<u64>)> {
    let d = root.describe_limits(Some(lotse_server::DEFAULT_TENANT)).await.unwrap();
    d.rates
        .iter()
        .find(|r| match (&r.subject, user) {
            (None, None) => true,
            (Some(s), Some(u)) => !s.group && s.name == u,
            _ => false,
        })
        .map(|r| (r.in_bps, r.out_bps))
}

#[test]
fn client_quota_apis_are_in_the_api_versions_table() {
    let table = lotse_kafka::frame::api_versions_table();
    let range = |key: i16| table.iter().find(|a| a.api_key == key).map(|a| (a.min_version, a.max_version));
    assert_eq!(range(48), Some((0, 1)), "DescribeClientQuotas");
    assert_eq!(range(49), Some((0, 1)), "AlterClientQuotas");
}

#[test]
fn a_producer_byte_rate_for_a_user_is_the_native_rate_in() {
    lotse_sim::check_few_seeds(2, |seed| {
        Sim::new(seed).run(|rt| async move {
            let (node, root) = acl_node(&rt).await;
            let mut alice = acl_admin(&rt, "k", KAFKA_ADDR, "alice", "alice-pw");
            // Version 0 is not flexible, version 1 is: both are read and answered.
            let set = alice.alter_client_quotas(
                0,
                vec![user_quota(Some("bob"), &[("producer_byte_rate", Some(1000.0))])],
                false,
            );
            let a = set.await.unwrap();
            assert_eq!(quota_codes(&a), [0], "{a:?}");
            assert_eq!(a.entries[0].entity[0].entity_name.as_deref(), Some("bob"), "the entity is echoed");
            assert_eq!(native_rate(&root, Some("bob")).await, Some((Some(1000), None)));
            let a = alice
                .alter_client_quotas(1, vec![user_quota(Some("bob"), &[("producer_byte_rate", Some(4096.0))])], false)
                .await
                .unwrap();
            assert_eq!(quota_codes(&a), [0]);
            assert_eq!(native_rate(&root, Some("bob")).await, Some((Some(4096), None)));
            // Set natively, read through Kafka.
            root.alter_rate(lotse_server::DEFAULT_TENANT, Some(Subject::User("carol".into())), Some(77), None)
                .await
                .unwrap();
            for version in [0, 1] {
                let d = alice.describe_client_quotas(version, Vec::new(), false).await.unwrap();
                assert_eq!(d.error_code, 0, "{d:?}");
                let expected = [
                    row(Some("bob"), &[("producer_byte_rate", 4096.0)]),
                    row(Some("carol"), &[("producer_byte_rate", 77.0)]),
                ];
                assert_eq!(quota_rows(&d), expected, "v{version}");
            }
            stop(node).await;
        })
    });
}

#[test]
fn a_consumer_byte_rate_is_the_rate_out() {
    lotse_sim::check_few_seeds(2, |seed| {
        Sim::new(seed).run(|rt| async move {
            let (node, root) = acl_node(&rt).await;
            let mut alice = acl_admin(&rt, "k", KAFKA_ADDR, "alice", "alice-pw");
            let out = user_quota(Some("bob"), &[("consumer_byte_rate", Some(2000.0))]);
            assert_eq!(quota_codes(&alice.alter_client_quotas(1, vec![out], false).await.unwrap()), [0]);
            assert_eq!(native_rate(&root, Some("bob")).await, Some((None, Some(2000))));
            // One direction changed alone keeps the other.
            let r#in = user_quota(Some("bob"), &[("producer_byte_rate", Some(1000.0))]);
            assert_eq!(quota_codes(&alice.alter_client_quotas(1, vec![r#in], false).await.unwrap()), [0]);
            assert_eq!(native_rate(&root, Some("bob")).await, Some((Some(1000), Some(2000))));
            let out = user_quota(Some("bob"), &[("consumer_byte_rate", Some(3000.0))]);
            assert_eq!(quota_codes(&alice.alter_client_quotas(1, vec![out], false).await.unwrap()), [0]);
            assert_eq!(native_rate(&root, Some("bob")).await, Some((Some(1000), Some(3000))), "and the other way");
            let both =
                user_quota(Some("bob"), &[("producer_byte_rate", Some(10.0)), ("consumer_byte_rate", Some(20.0))]);
            assert_eq!(quota_codes(&alice.alter_client_quotas(1, vec![both], false).await.unwrap()), [0]);
            assert_eq!(native_rate(&root, Some("bob")).await, Some((Some(10), Some(20))));
            let d = alice.describe_client_quotas(1, vec![testing::quota_component("user", EXACT, Some("bob"))], true);
            let expected = [row(Some("bob"), &[("consumer_byte_rate", 20.0), ("producer_byte_rate", 10.0)])];
            assert_eq!(quota_rows(&d.await.unwrap()), expected);
            stop(node).await;
        })
    });
}

#[test]
fn the_default_user_entity_answers_42_and_writes_nothing() {
    lotse_sim::check_few_seeds(2, |seed| {
        Sim::new(seed).run(|rt| async move {
            let (node, root) = acl_node(&rt).await;
            let tenant = lotse_server::DEFAULT_TENANT;
            let mut alice = acl_admin(&rt, "k", KAFKA_ADDR, "alice", "alice-pw");
            // Lotse has no per-user default (ADR 0158): refused, the other entry goes on.
            let entries = vec![
                user_quota(None, &[("producer_byte_rate", Some(5000.0)), ("consumer_byte_rate", Some(6000.0))]),
                user_quota(Some("bob"), &[("producer_byte_rate", Some(9.0))]),
            ];
            for validate_only in [true, false] {
                let a = alice.alter_client_quotas(1, entries.clone(), validate_only).await.unwrap();
                assert_eq!(quota_codes(&a), [INVALID_REQUEST, 0], "{a:?}");
                assert_eq!(a.entries[0].entity[0].entity_name, None, "the entity is echoed");
                let why = a.entries[0].error_message.as_deref().unwrap();
                assert!(why.contains("no default user quota") && why.contains("AlterRate"), "{why}");
            }
            let removal = user_quota(None, &[("producer_byte_rate", None)]);
            assert_eq!(quota_codes(&alice.alter_client_quotas(1, vec![removal], false).await.unwrap()), [42]);
            assert_eq!(native_rate(&root, None).await, None, "no tenant rate was written");
            assert_eq!(native_rate(&root, Some("bob")).await, Some((Some(9), None)));

            // The tenant's own rate, set natively, is not shown as the default user, whatever the filter.
            root.alter_rate(tenant, None, Some(5000), Some(6000)).await.unwrap();
            let c = testing::quota_component;
            let bob = row(Some("bob"), &[("producer_byte_rate", 9.0)]);
            for (components, strict, expected) in [
                (vec![c("user", DEFAULT, None)], true, vec![]),
                (vec![c("user", DEFAULT, None)], false, vec![]),
                (vec![c("user", SPECIFIED, None)], false, vec![bob.clone()]),
                (vec![], false, vec![bob.clone()]),
            ] {
                let d = alice.describe_client_quotas(1, components.clone(), strict).await.unwrap();
                assert_eq!(d.error_code, 0, "not an error: {d:?}");
                assert_eq!(quota_rows(&d), expected, "{components:?} strict {strict}");
            }
            stop(node).await;
        })
    });
}

#[test]
fn describe_strict_returns_exact_entities_only() {
    lotse_sim::check_few_seeds(2, |seed| {
        Sim::new(seed).run(|rt| async move {
            let (node, root) = acl_node(&rt).await;
            let tenant = lotse_server::DEFAULT_TENANT;
            let mut alice = acl_admin(&rt, "k", KAFKA_ADDR, "alice", "alice-pw");
            let entries = vec![
                user_quota(Some("bob"), &[("producer_byte_rate", Some(1.0))]),
                user_quota(Some("carol"), &[("consumer_byte_rate", Some(2.0))]),
            ];
            assert_eq!(quota_codes(&alice.alter_client_quotas(1, entries, false).await.unwrap()), [0, 0]);
            // An IdP group's rate has no Kafka entity, and the tenant's own rate is not Kafka's default user: neither
            // is ever described (ADR 0158).
            root.alter_rate(tenant, Some(Subject::Group("ops".into())), Some(4), None).await.unwrap();
            root.alter_rate(tenant, None, Some(3), None).await.unwrap();
            let bob = row(Some("bob"), &[("producer_byte_rate", 1.0)]);
            let carol = row(Some("carol"), &[("consumer_byte_rate", 2.0)]);
            let c = testing::quota_component;
            let cases: Vec<(Vec<_>, bool, Vec<QuotaRow>)> = vec![
                (vec![c("user", EXACT, Some("bob"))], true, vec![bob.clone()]),
                (vec![c("user", EXACT, Some("bob"))], false, vec![bob.clone()]),
                (vec![c("user", DEFAULT, None)], true, vec![]),
                (vec![c("user", DEFAULT, None)], false, vec![]),
                (vec![c("user", SPECIFIED, None)], true, vec![bob.clone(), carol.clone()]),
                (vec![], false, vec![bob.clone(), carol.clone()]),
                // Strict with no components names entities of no type: none.
                (vec![], true, vec![]),
                (vec![c("client-id", SPECIFIED, None)], false, vec![]),
                // Non-strict, every type named must be the entity's: a user entity has no client id.
                (vec![c("user", EXACT, Some("bob")), c("client-id", SPECIFIED, None)], false, vec![]),
                (vec![c("user", EXACT, Some("nobody"))], true, vec![]),
            ];
            for (components, strict, expected) in cases {
                let d = alice.describe_client_quotas(1, components.clone(), strict).await.unwrap();
                assert_eq!(d.error_code, 0, "{components:?} {d:?}");
                assert_eq!(quota_rows(&d), expected, "{components:?} strict {strict}");
            }
            let refused: Vec<(Vec<_>, i16)> = vec![
                (vec![c("user", SPECIFIED, None), c("user", EXACT, Some("bob"))], INVALID_REQUEST),
                (vec![c("ip", SPECIFIED, None), c("user", SPECIFIED, None)], INVALID_REQUEST),
                (vec![c("user", EXACT, None)], INVALID_REQUEST),
                (vec![c("user", DEFAULT, Some("bob"))], INVALID_REQUEST),
                (vec![c("", SPECIFIED, None)], INVALID_REQUEST),
                (vec![c("topic", SPECIFIED, None)], UNSUPPORTED_VERSION),
                (vec![c("user", 7, None)], UNSUPPORTED_VERSION),
            ];
            for (components, code) in refused {
                let d = alice.describe_client_quotas(1, components.clone(), false).await.unwrap();
                assert_eq!((d.error_code, d.entries.is_none()), (code, true), "{components:?} {d:?}");
                assert!(d.error_message.is_some());
            }
            stop(node).await;
        })
    });
}

#[test]
fn a_removed_quota_removes_the_rate() {
    lotse_sim::check_few_seeds(2, |seed| {
        Sim::new(seed).run(|rt| async move {
            let (node, root) = acl_node(&rt).await;
            let mut alice = acl_admin(&rt, "k", KAFKA_ADDR, "alice", "alice-pw");
            let both =
                user_quota(Some("bob"), &[("producer_byte_rate", Some(10.0)), ("consumer_byte_rate", Some(20.0))]);
            assert_eq!(quota_codes(&alice.alter_client_quotas(1, vec![both], false).await.unwrap()), [0]);
            let remove_in = user_quota(Some("bob"), &[("producer_byte_rate", None)]);
            assert_eq!(quota_codes(&alice.alter_client_quotas(1, vec![remove_in], false).await.unwrap()), [0]);
            assert_eq!(native_rate(&root, Some("bob")).await, Some((None, Some(20))));
            let remove_out = user_quota(Some("bob"), &[("consumer_byte_rate", None)]);
            assert_eq!(quota_codes(&alice.alter_client_quotas(1, vec![remove_out], false).await.unwrap()), [0]);
            assert_eq!(native_rate(&root, Some("bob")).await, None, "no direction left: the rate is gone");
            assert!(quota_rows(&alice.describe_client_quotas(1, Vec::new(), false).await.unwrap()).is_empty());
            // Removing what is not there is no error, as in Kafka.
            let again = user_quota(Some("bob"), &[("consumer_byte_rate", None)]);
            assert_eq!(quota_codes(&alice.alter_client_quotas(1, vec![again], false).await.unwrap()), [0]);
            assert_eq!(native_rate(&root, Some("bob")).await, None);
            stop(node).await;
        })
    });
}

#[test]
fn a_client_id_entity_answers_42_and_changes_nothing_else_of_the_request() {
    lotse_sim::check_few_seeds(2, |seed| {
        Sim::new(seed).run(|rt| async move {
            let (node, root) = acl_node(&rt).await;
            let mut alice = acl_admin(&rt, "k", KAFKA_ADDR, "alice", "alice-pw");
            let rate = [("producer_byte_rate", Some(100.0))];
            let entries = vec![
                testing::quota_entry(&[("client-id", Some("app"))], &rate),
                user_quota(Some("bob"), &rate),
                testing::quota_entry(&[("user", Some("carol")), ("client-id", Some("app"))], &rate),
                testing::quota_entry(&[("ip", Some("10.0.0.1"))], &[("connection_creation_rate", Some(5.0))]),
                user_quota(Some("dave"), &[("connection_creation_rate", Some(5.0))]),
                user_quota(Some("erin"), &[("request_percentage", Some(50.0))]),
                user_quota(Some("frank"), &[("no_such_key", Some(1.0))]),
                user_quota(Some("gina"), &[("producer_byte_rate", Some(1.5))]),
                user_quota(Some("hal"), &[("producer_byte_rate", Some(0.0))]),
                user_quota(Some(""), &rate),
                testing::quota_entry(&[], &rate),
                testing::quota_entry(&[("topic", Some("t"))], &rate),
                // One valid change and one refused in the same entry: the entry changes nothing.
                user_quota(Some("ivy"), &[("producer_byte_rate", Some(5.0)), ("request_percentage", Some(5.0))]),
            ];
            let a = alice.alter_client_quotas(1, entries, false).await.unwrap();
            let mut expected = vec![INVALID_REQUEST; 13];
            expected[1] = 0;
            assert_eq!(quota_codes(&a), expected, "{a:?}");
            assert!(a.entries.iter().filter(|e| e.error_code != 0).all(|e| e.error_message.is_some()));
            let named = a.entries[0].error_message.as_deref().unwrap();
            assert!(named.contains("client id"), "names what Lotse does not take: {named}");
            let named = a.entries[2].error_message.as_deref().unwrap();
            assert!(named.contains("a user alone, not of a client id"), "a user with a client id: {named}");
            let named = a.entries[3].error_message.as_deref().unwrap();
            assert!(named.contains("IP address"), "an IP entity: {named}");
            let named = a.entries[4].error_message.as_deref().unwrap();
            assert!(named.contains("connection_creation_rate"), "{named}");

            let rates = root.describe_limits(Some(lotse_server::DEFAULT_TENANT)).await.unwrap().rates;
            let users: Vec<&str> = rates.iter().filter_map(|r| r.subject.as_ref().map(|s| s.name.as_str())).collect();
            assert_eq!(users, ["bob"], "only the valid entry wrote: {rates:?}");
            stop(node).await;
        })
    });
}

#[test]
fn validate_only_writes_nothing() {
    lotse_sim::check_few_seeds(2, |seed| {
        Sim::new(seed).run(|rt| async move {
            let (node, root) = acl_node(&rt).await;
            let tenant = lotse_server::DEFAULT_TENANT;
            root.alter_role_bindings(vec![user_binding("carol", role::TENANT_ADMIN, tenant)], Vec::new())
                .await
                .unwrap();
            rt.sleep(TICK * 20).await;
            // A rate a cluster admin set, which only a cluster admin changes.
            root.alter_rate(tenant, Some(Subject::User("erin".into())), Some(7), None).await.unwrap();
            let mut alice = acl_admin(&rt, "k", KAFKA_ADDR, "alice", "alice-pw");
            let entries = vec![
                user_quota(Some("bob"), &[("producer_byte_rate", Some(100.0))]),
                user_quota(Some("erin"), &[("consumer_byte_rate", Some(100.0))]),
                testing::quota_entry(&[("client-id", Some("app"))], &[("producer_byte_rate", Some(100.0))]),
            ];
            let a = alice.alter_client_quotas(1, entries.clone(), true).await.unwrap();
            assert_eq!(quota_codes(&a), [0, 0, INVALID_REQUEST]);
            // Validated as the write is judged: a tenant admin may not change a cluster admin's rate.
            let mut carol = acl_admin(&rt, "c", KAFKA_ADDR, "carol", "carol-pw");
            let a = carol.alter_client_quotas(1, entries, true).await.unwrap();
            assert_eq!(quota_codes(&a), [0, CLUSTER_AUTHORIZATION_FAILED, INVALID_REQUEST]);
            rt.sleep(TICK * 20).await;
            let rates = root.describe_limits(Some(tenant)).await.unwrap().rates;
            assert_eq!(rates.len(), 1, "nothing was written: {rates:?}");
            assert_eq!(native_rate(&root, Some("erin")).await, Some((Some(7), None)));
            stop(node).await;
        })
    });
}

#[test]
fn a_throttled_users_produce_answer_carries_throttle_time_ms() {
    lotse_sim::check_few_seeds(2, |seed| {
        Sim::new(seed).run(|rt| async move {
            let (node, root) = with_orders_at_0_5(&rt).await;
            let tenant = lotse_server::DEFAULT_TENANT;
            root.alter_role_bindings(vec![user_binding("bob", role::PRODUCER, tenant)], Vec::new()).await.unwrap();
            let mut alice = acl_admin(&rt, "k", KAFKA_ADDR, "alice", "alice-pw");
            // 1 KB/s in for bob alone.
            let rate = user_quota(Some("bob"), &[("producer_byte_rate", Some(1000.0))]);
            assert_eq!(quota_codes(&alice.alter_client_quotas(1, vec![rate], false).await.unwrap()), [0]);
            rt.sleep(TICK * 20).await;

            // alice is not limited: her answers carry no throttle time.
            let big = vec![b'x'; 2000];
            let conn = kafka_as(&rt, "c1", KAFKA_ADDR, "alice", "alice-pw").await;
            for id in 10..20 {
                let r = produce(&conn, id, 9, &produce_to("orders", 0, Some(one(&big)), -1, 5000)).await;
                assert_eq!((only(&r).error_code, r.throttle_time_ms), (0, 0), "alice has no rate");
            }
            let conn = kafka_as(&rt, "c2", KAFKA_ADDR, "bob", "bob-pw").await;
            let mut throttled = 0;
            for id in 20..80 {
                let r = produce(&conn, id, 9, &produce_to("orders", 0, Some(one(&big)), -1, 5000)).await;
                assert_eq!(only(&r).error_code, 0, "being over a rate is never an error");
                if r.throttle_time_ms > 0 {
                    throttled = r.throttle_time_ms;
                    break;
                }
                rt.sleep(TICK * 10).await;
            }
            assert!(throttled > 0, "bob's answer over his rate says how long to pause");
            stop(node).await;
        })
    });
}

#[test]
fn only_admins_alter_quotas() {
    lotse_sim::check_few_seeds(2, |seed| {
        Sim::new(seed).run(|rt| async move {
            let (node, root) = acl_node(&rt).await;
            let tenant = lotse_server::DEFAULT_TENANT;
            root.alter_role_bindings(
                vec![
                    user_binding("bob", role::PRODUCER, tenant),
                    user_binding("carol", role::TENANT_ADMIN, tenant),
                    user_binding("dave", role::CLUSTER_VIEWER, tenant),
                ],
                Vec::new(),
            )
            .await
            .unwrap();
            // An ACL never makes an admin: bob may do everything on the Cluster by ACL, and still may not.
            let mut alice = acl_admin(&rt, "k", KAFKA_ADDR, "alice", "alice-pw");
            let all = creation(k::CLUSTER, "kafka-cluster", k::LITERAL, "User:bob", k::ALL, k::ALLOW);
            assert_eq!(codes(&alice.create_acls(3, vec![all]).await.unwrap()), [0]);
            let set = user_quota(Some("erin"), &[("producer_byte_rate", Some(100.0))]);
            assert_eq!(quota_codes(&alice.alter_client_quotas(1, vec![set], false).await.unwrap()), [0]);
            rt.sleep(TICK * 20).await;

            let entries = || {
                vec![
                    user_quota(Some("bob"), &[("producer_byte_rate", Some(1.0))]),
                    testing::quota_entry(&[("client-id", Some("app"))], &[("producer_byte_rate", Some(1.0))]),
                ]
            };
            for (user, password) in [("bob", "bob-pw"), ("dave", "dave-pw")] {
                let mut them = acl_admin(&rt, user, KAFKA_ADDR, user, password);
                let a = them.alter_client_quotas(1, entries(), false).await.unwrap();
                assert_eq!(quota_codes(&a), [CLUSTER_AUTHORIZATION_FAILED; 2], "{user}: refused as a whole");
                let a = them.alter_client_quotas(1, entries(), true).await.unwrap();
                assert_eq!(quota_codes(&a), [CLUSTER_AUTHORIZATION_FAILED; 2], "{user} validates");
            }
            let mut bob = acl_admin(&rt, "b2", KAFKA_ADDR, "bob", "bob-pw");
            let d = bob.describe_client_quotas(1, Vec::new(), false).await.unwrap();
            assert_eq!((d.error_code, d.entries.is_none()), (CLUSTER_AUTHORIZATION_FAILED, true), "{d:?}");
            // A cluster viewer reads every rate natively too (ADR 0148), and so through Kafka.
            let mut dave = acl_admin(&rt, "d2", KAFKA_ADDR, "dave", "dave-pw");
            let d = dave.describe_client_quotas(1, Vec::new(), false).await.unwrap();
            assert_eq!(quota_rows(&d), [row(Some("erin"), &[("producer_byte_rate", 100.0)])]);
            assert_eq!(native_rate(&root, Some("bob")).await, None, "nothing was written");

            // An admin of the whole tenant, by role, sets and reads users' rates.
            let mut carol = acl_admin(&rt, "c", KAFKA_ADDR, "carol", "carol-pw");
            let a = carol.alter_client_quotas(1, entries(), false).await.unwrap();
            assert_eq!(quota_codes(&a), [0, INVALID_REQUEST]);
            assert_eq!(carol.describe_client_quotas(1, Vec::new(), false).await.unwrap().entries.unwrap().len(), 2);
            // A rate a cluster admin set only a cluster admin changes.
            let erin = user_quota(Some("erin"), &[("producer_byte_rate", Some(5.0))]);
            let a = carol.alter_client_quotas(1, vec![erin], false).await.unwrap();
            assert_eq!(quota_codes(&a), [CLUSTER_AUTHORIZATION_FAILED]);
            assert_eq!(native_rate(&root, Some("erin")).await, Some((Some(100), None)));

            let has = |log: &[lotse_proto::AuditRecord], who: &str, action: &str, host: &str| {
                log.iter().any(|r| {
                    r.kind == "denied"
                        && r.principal == who
                        && r.action == action
                        && r.tenant == tenant
                        && r.peer.starts_with(host)
                })
            };
            let wanted = |log: &[lotse_proto::AuditRecord]| {
                has(log, "user:bob", "AlterRate", "bob")
                    && has(log, "user:bob", "DescribeLimits", "b2")
                    && has(log, "user:carol", "AlterRate", "c")
            };
            let mut log = Vec::new();
            for _ in 0..300 {
                log = audit_log(&root).await;
                if wanted(&log) {
                    break;
                }
                rt.sleep(TICK * 10).await;
            }
            assert!(wanted(&log), "the refusals are recorded: {log:?}");
            stop(node).await;
        })
    });
}

#[test]
fn quota_changes_need_cluster_version_0_3_and_answer_35_before() {
    use lotse_proto::cluster_version::of;
    let at =
        |release: &str, oldest, newest| lotse_server::version::Versions { release: release.into(), oldest, newest };
    // The native rates are a format of 0.3 (ADR 0148): 0.2 refuses them, 0.4 and 0.5 take them. Below 0.5 a node
    // forwards no admin write (ADR 0152), so only the metadata leader takes one there.
    for versions in [at("0.2.3", of(0, 1), of(0, 2)), at("0.4.2", of(0, 3), of(0, 4)), Default::default()] {
        lotse_sim::check_few_seeds(2, |seed| {
            let versions = versions.clone();
            Sim::new(seed).run(|rt| async move {
                let newest = versions.newest;
                let nodes = cluster(&rt, |_| versions.clone()).await;
                let root = cluster_admin(&rt);
                cluster_version_is(&rt, &root, newest).await;
                let leader = metadata_leader(&rt, &nodes).await;
                let other = (1..=NODES).find(|n| *n != leader).unwrap();
                let mut taken = Vec::new();
                for node in [leader, other] {
                    let addr = format!("n{node}:9092");
                    let mut alice = acl_admin(&rt, &format!("k{node}"), &addr, "alice", "alice-pw");
                    let user = format!("u{node}");
                    let entries = vec![
                        user_quota(Some(&user), &[("producer_byte_rate", Some(100.0))]),
                        testing::quota_entry(&[("client-id", Some("app"))], &[("producer_byte_rate", Some(1.0))]),
                    ];
                    let a = alice.alter_client_quotas(1, entries, false).await.unwrap();
                    let expected = if newest < of(0, 3) {
                        UNSUPPORTED_VERSION
                    } else if node == leader || newest >= of(0, 5) {
                        taken.push(user);
                        0
                    } else {
                        LEADER_NOT_AVAILABLE
                    };
                    assert_eq!(quota_codes(&a), [expected, INVALID_REQUEST], "n{node} at {newest:#x}: {a:?}");
                    // A read needs no new format: answered either way.
                    let d = alice.describe_client_quotas(1, Vec::new(), false).await.unwrap();
                    assert_eq!(d.error_code, 0, "n{node}");
                    // A non-admin is refused for access first.
                    let mut bob = acl_admin(&rt, &format!("b{node}"), &addr, "bob", "bob-pw");
                    let one = user_quota(Some("bob"), &[("producer_byte_rate", Some(1.0))]);
                    let a = bob.alter_client_quotas(1, vec![one], false).await.unwrap();
                    assert_eq!(quota_codes(&a), [CLUSTER_AUTHORIZATION_FAILED]);
                }
                let rates = root.describe_limits(None).await.unwrap().rates;
                let mut users: Vec<String> = rates.iter().filter_map(|r| r.subject.clone().map(|s| s.name)).collect();
                users.sort();
                taken.sort();
                assert_eq!(users, taken, "only what was taken was written, at {newest:#x}");
                stop_all(nodes).await;
            })
        });
    }
}

/// ADR 0158: two changes of one direction each, in flight together, both hold: the metadata leader keeps the
/// direction a change does not name as it is when the change applies, not as some node saw it before.
#[test]
fn two_single_direction_changes_in_flight_both_hold() {
    lotse_sim::check_few_seeds(4, |seed| {
        Sim::new(seed).run(|rt| async move {
            use lotse_kafka::messages::AlterClientQuotasRequest;
            let (node, root) = acl_node(&rt).await;
            let mut alice = acl_admin(&rt, "k", KAFKA_ADDR, "alice", "alice-pw");
            let both =
                user_quota(Some("bob"), &[("producer_byte_rate", Some(10.0)), ("consumer_byte_rate", Some(20.0))]);
            assert_eq!(quota_codes(&alice.alter_client_quotas(1, vec![both], false).await.unwrap()), [0]);
            let a = kafka_as(&rt, "a", KAFKA_ADDR, "alice", "alice-pw").await;
            let one = |key: &str, value: f64| AlterClientQuotasRequest {
                entries: vec![user_quota(Some("bob"), &[(key, Some(value))])],
                ..Default::default()
            };
            // Both sent on one connection before either is answered: the node takes them in one round, so neither
            // has applied when the other is judged.
            send(&a, AlterClientQuotasRequest::API_KEY, 1, 7, 1, &one("producer_byte_rate", 100.0)).await;
            send(&a, AlterClientQuotasRequest::API_KEY, 1, 8, 1, &one("consumer_byte_rate", 200.0)).await;
            let ra: AlterClientQuotasResponse = answer(&a, 7, 1, true).await;
            let rb: AlterClientQuotasResponse = answer(&a, 8, 1, true).await;

            assert_eq!((quota_codes(&ra), quota_codes(&rb)), (vec![0], vec![0]), "{ra:?} {rb:?}");
            assert_eq!(native_rate(&root, Some("bob")).await, Some((Some(100), Some(200))), "neither change was lost");
            stop(node).await;
        })
    });
}

/// ADR 0158: a change of one direction is a format of 0.5; while 0.4 is in force the metadata leader refuses it
/// and writes nothing, and a Kafka listener does not send it (it sets both directions, as before).
#[test]
fn the_metadata_leader_writes_no_single_direction_while_0_4_is_in_force() {
    lotse_sim::check_few_seeds(2, |seed| {
        Sim::new(seed).run(|rt| async move {
            use lotse_proto::cluster_version::of;
            use lotse_proto::{AlterRateRequest, ErrorCode, Request, Response, SubjectRef};
            let old = lotse_server::version::Versions { newest: of(0, 4), ..Default::default() };
            let host = rt.node("n1").with_identity(Some(PeerIdentity::Node(1)));
            let node = node_at(&rt, &host, old).await;
            let root = native(&rt, "admin", "alice", "alice-pw", lotse_server::DEFAULT_TENANT);
            cluster_version_is(&rt, &root, of(0, 4)).await;
            let req = Request::AlterRate(AlterRateRequest {
                tenant: lotse_server::DEFAULT_TENANT.into(),
                subject: Some(SubjectRef { group: false, name: "pia".into() }),
                in_bps: Some(5),
                out_bps: None,
                directions: Some(1),
            });
            let conn = native_conn(&rt, "nat", "n1:9000").await;
            conn.send(lotse_proto::encode_request(1, &req)).await.unwrap();
            let frame = conn.recv().await.unwrap().expect("an answer");
            match lotse_proto::decode_response(frame, req.api_key()).unwrap().1 {
                Response::Admin(a) => assert_eq!(a.error, ErrorCode::UNSUPPORTED_VERSION, "{a:?}"),
                other => panic!("an admin answer: {other:?}"),
            }
            rt.sleep(TICK * 20).await;
            assert_eq!(native_rate(&root, Some("pia")).await, None, "nothing was written");

            // Through Kafka at 0.4 a change of one direction still works, filled from the node's applied state.
            let mut alice = acl_admin(&rt, "k", KAFKA_ADDR, "alice", "alice-pw");
            let both =
                user_quota(Some("bob"), &[("producer_byte_rate", Some(10.0)), ("consumer_byte_rate", Some(20.0))]);
            assert_eq!(quota_codes(&alice.alter_client_quotas(1, vec![both], false).await.unwrap()), [0]);
            let one = user_quota(Some("bob"), &[("producer_byte_rate", Some(30.0))]);
            assert_eq!(quota_codes(&alice.alter_client_quotas(1, vec![one], false).await.unwrap()), [0]);
            assert_eq!(native_rate(&root, Some("bob")).await, Some((Some(30), Some(20))));
            stop(node).await;
        })
    });
}

// Kafka's delegation tokens on access tokens (ADR 0159).

use lotse_kafka::messages::{
    CreateDelegationTokenRequest, CreateDelegationTokenResponse, DescribeDelegationTokenRequest,
    ExpireDelegationTokenRequest, RenewDelegationTokenRequest,
};

const TOKEN_AUTH_DISABLED: i16 = 61;
const TOKEN_NOT_FOUND: i16 = 62;
const TOKEN_OWNER_MISMATCH: i16 = 63;
const TOKEN_REQUEST_NOT_ALLOWED: i16 = 64;
const TOKEN_AUTHORIZATION_FAILED: i16 = 65;
const TOKEN_EXPIRED: i16 = 66;
const INVALID_PRINCIPAL_TYPE: i16 = 67;
const DAY_MS: i64 = 24 * 60 * 60 * 1000;

/// A delegation token's SCRAM password as Kafka's clients make it: its HMAC in base64 with padding.
fn token_password(hmac: &[u8]) -> String {
    use base64::Engine as _;
    base64::engine::general_purpose::STANDARD.encode(hmac)
}

/// Creates a delegation token through `admin` for itself, version 3; the answer, checked to be a success.
async fn delegation_token(
    admin: &mut testing::Client<SimRuntime>,
    max_lifetime_ms: i64,
) -> CreateDelegationTokenResponse {
    let c = admin.create_delegation_token(3, None, Vec::new(), max_lifetime_ms).await.unwrap();
    assert_eq!(c.error_code, 0, "{c:?}");
    c
}

/// A Kafka sign-in with a delegation token over SCRAM of `hash` on a new connection from `host`: the last answer,
/// and the connection.
async fn token_sign_in(
    rt: &SimRuntime,
    host: &str,
    hash: ScramHash,
    token_id: &str,
    password: &str,
) -> (SaslAuthenticateResponse, SimConn) {
    let conn = connect(rt, host).await;
    let r = testing::sign_in_as(&conn, hash, token_id, password, "fixed-client-nonce", true)
        .await
        .expect("SCRAM is offered and answered");
    (r, conn)
}

/// What a delegation token's sign-in that fails answers: the code, the message, and whether the connection closed.
async fn token_refused(rt: &SimRuntime, host: &str, token_id: &str, password: &str) -> (i16, Option<String>, bool) {
    let (r, conn) = token_sign_in(rt, host, ScramHash::Sha512, token_id, password).await;
    (r.error_code, r.error_message, closed(rt, &conn).await)
}

/// A Kafka admin client signed in with a delegation token.
fn token_admin(rt: &SimRuntime, host: &str, c: &CreateDelegationTokenResponse) -> testing::Client<SimRuntime> {
    let config = testing::Config {
        token_auth: true,
        ..testing::Config::new(vec![KAFKA_ADDR.to_string()], &c.token_id, &token_password(&c.hmac))
    };
    testing::Client::connect(rt.node(host), config)
}

/// A native client signed in with an access token's text.
fn native_token(rt: &SimRuntime, host: &str, text: &str) -> Client<SimRuntime> {
    Client::new(
        rt.node(host),
        ClientConfig {
            retry_for: Duration::from_secs(10),
            credentials: Some(Credentials::Token(text.into())),
            ..ClientConfig::new(vec!["n1:9000".into()])
        },
    )
}

#[test]
fn delegation_token_apis_are_in_the_api_versions_table() {
    let table = lotse_kafka::frame::api_versions_table();
    let range = |key: i16| table.iter().find(|a| a.api_key == key).map(|a| (a.min_version, a.max_version));
    assert_eq!(range(CreateDelegationTokenRequest::API_KEY), Some((1, 3)));
    assert_eq!(range(RenewDelegationTokenRequest::API_KEY), Some((1, 2)));
    assert_eq!(range(ExpireDelegationTokenRequest::API_KEY), Some((1, 2)));
    assert_eq!(range(DescribeDelegationTokenRequest::API_KEY), Some((1, 3)));
}

#[test]
fn a_delegation_token_is_a_native_access_token_with_the_next_lifetime() {
    lotse_sim::check_few_seeds(2, |seed| {
        Sim::new(seed).run(|rt| async move {
            let (node, root) = acl_node(&rt).await;
            let mut alice = acl_admin(&rt, "k", KAFKA_ADDR, "alice", "alice-pw");
            // 40 days asks for 90; the expiry is the native token's.
            let c = delegation_token(&mut alice, 40 * DAY_MS).await;
            assert_eq!(c.expiry_timestamp_ms - c.issue_timestamp_ms, 90 * DAY_MS);
            assert_eq!(c.max_timestamp_ms, c.expiry_timestamp_ms, "lifetimes are fixed");
            assert_eq!((c.principal_type.as_str(), c.principal_name.as_str()), ("User", "alice"));
            assert_eq!(
                (c.token_requester_principal_type.as_str(), c.token_requester_principal_name.as_str()),
                ("User", "alice")
            );
            let id: u64 = c.token_id.parse().expect("the id in decimal");
            assert!(id >= 1 << 63, "a Kafka token's id is drawn at or above 2^63: {id}");
            let listed = root.describe_tokens(None).await.unwrap();
            let t = listed.iter().find(|t| t.id == id).expect("the native request lists it");
            assert_eq!((t.owner.as_str(), t.expires_at_ms as i64), ("alice", c.expiry_timestamp_ms));
            assert_eq!(t.created_at_ms as i64, c.issue_timestamp_ms);

            // -1, 0 and anything up to 7 days are 7 days; versions 1 and 2 have no owner fields.
            for (version, asked) in [(1, -1), (2, 0), (3, 7 * DAY_MS)] {
                let c = alice.create_delegation_token(version, None, Vec::new(), asked).await.unwrap();
                assert_eq!(c.error_code, 0, "v{version}");
                assert_eq!(c.expiry_timestamp_ms - c.issue_timestamp_ms, 7 * DAY_MS, "v{version} {asked}");
            }
            let c = alice.create_delegation_token(3, None, Vec::new(), 365 * DAY_MS).await.unwrap();
            assert_eq!(c.expiry_timestamp_ms - c.issue_timestamp_ms, 365 * DAY_MS);
            // Over a year is refused, and so are principals that are not users.
            let over = alice.create_delegation_token(3, None, Vec::new(), 365 * DAY_MS + 1).await.unwrap();
            assert_eq!(over.error_code, INVALID_REQUEST);
            assert!(over.hmac.is_empty() && over.token_id.is_empty());
            let group = alice.create_delegation_token(3, Some(("Group", "ops")), Vec::new(), -1).await.unwrap();
            assert_eq!(group.error_code, INVALID_PRINCIPAL_TYPE);
            let renewer = alice.create_delegation_token(3, None, vec![("Group", "ops")], -1).await.unwrap();
            assert_eq!(renewer.error_code, INVALID_PRINCIPAL_TYPE);
            let ok = alice.create_delegation_token(3, None, vec![("User", "bob")], -1).await.unwrap();
            assert_eq!(ok.error_code, 0, "user renewers are taken, and not kept");
            assert_eq!(root.describe_tokens(None).await.unwrap().len(), 6, "nothing more was made");
            stop(node).await;
        })
    });
}

#[test]
fn the_hmac_is_the_text_a_native_client_signs_in_with() {
    lotse_sim::check_few_seeds(2, |seed| {
        Sim::new(seed).run(|rt| async move {
            let (node, _root) = acl_node(&rt).await;
            let mut bob = acl_admin(&rt, "k", KAFKA_ADDR, "bob", "bob-pw");
            let c = delegation_token(&mut bob, -1).await;
            let text = String::from_utf8(c.hmac.to_vec()).expect("the HMAC is the token's text");
            let parsed = lotse_auth::token::Token::parse(&text).expect("a token's text");
            assert_eq!(parsed.id.to_string(), c.token_id);
            rt.sleep(TICK * 20).await;
            // LOTSE-TOKEN with it acts as bob, the owner.
            let native = native_token(&rt, "c1", &text);
            let mine = native.describe_tokens(None).await.expect("signed in with the text");
            assert_eq!(mine.iter().map(|t| (t.id, t.owner.as_str())).collect::<Vec<_>>(), [(parsed.id, "bob")]);
            stop(node).await;
        })
    });
}

#[test]
fn a_kafka_client_signs_in_with_scram_and_the_token() {
    lotse_sim::check_few_seeds(2, |seed| {
        Sim::new(seed).run(|rt| async move {
            let (node, root) = acl_node(&rt).await;
            let mut bob = acl_admin(&rt, "k", KAFKA_ADDR, "bob", "bob-pw");
            let c = delegation_token(&mut bob, -1).await;
            let password = token_password(&c.hmac);
            rt.sleep(TICK * 20).await;
            for (i, hash) in [ScramHash::Sha256, ScramHash::Sha512].into_iter().enumerate() {
                let (r, conn) = token_sign_in(&rt, &format!("t{i}"), hash, &c.token_id, &password).await;
                assert_eq!(r.error_code, 0, "{hash:?}: {r:?}");
                assert!(r.session_lifetime_ms > 0);
                // The same connection serves requests.
                send(&conn, 3, 12, 9, 9, &metadata_request()).await;
                let m: MetadataResponse = answer(&conn, 9, 12, true).await;
                assert!(!m.brokers.is_empty());
            }
            // Only with the token's password, and only as a token login: the same name and password as a user's
            // login, the user's own password as a token's, the text itself, and a wrong password all fail alike.
            let wrong = token_refused(&rt, "w1", &c.token_id, "not-the-hmac").await;
            assert_eq!(wrong.0, SASL_AUTHENTICATION_FAILED);
            assert!(wrong.2, "the connection closes");
            let text = String::from_utf8(c.hmac.to_vec()).unwrap();
            assert_eq!(token_refused(&rt, "w2", &c.token_id, &text).await, wrong, "the text unencoded");
            assert_eq!(token_refused(&rt, "w3", "bob", "bob-pw").await, wrong, "a user's password as a token");
            let conn = connect(&rt, "w4").await;
            let as_user = scram(&conn, &c.token_id, &password).await;
            assert_eq!(
                (as_user.error_code, as_user.error_message, closed(&rt, &conn).await),
                wrong,
                "a token's id and password as a user's login"
            );
            // The sessions act as bob, signed in with a token.
            let mut log = Vec::new();
            for _ in 0..300 {
                log = audit_log(&root).await;
                let tokens = log
                    .iter()
                    .filter(|r| {
                        r.kind == "sign_in" && r.principal == "user:bob" && r.mechanism.as_deref() == Some("token")
                    })
                    .count();
                if tokens >= 2 {
                    break;
                }
                rt.sleep(TICK * 10).await;
            }
            assert!(
                log.iter()
                    .filter(|r| r.kind == "sign_in"
                        && r.principal == "user:bob"
                        && r.mechanism.as_deref() == Some("token"))
                    .count()
                    >= 2,
                "{log:?}"
            );
            stop(node).await;
        })
    });
}

#[test]
fn a_token_session_cannot_create_tokens() {
    lotse_sim::check_few_seeds(2, |seed| {
        Sim::new(seed).run(|rt| async move {
            let (node, root) = acl_node(&rt).await;
            // Alice is a cluster admin, and still: nothing a token's session asks about tokens is done.
            let mut alice = acl_admin(&rt, "k", KAFKA_ADDR, "alice", "alice-pw");
            let c = delegation_token(&mut alice, -1).await;
            rt.sleep(TICK * 20).await;
            let mut over_token = token_admin(&rt, "t1", &c);
            let made = over_token.create_delegation_token(3, None, Vec::new(), -1).await.unwrap();
            assert_eq!(made.error_code, TOKEN_REQUEST_NOT_ALLOWED);
            assert!(made.hmac.is_empty());
            let for_bob = over_token.create_delegation_token(3, Some(("User", "bob")), Vec::new(), -1).await.unwrap();
            assert_eq!(for_bob.error_code, TOKEN_REQUEST_NOT_ALLOWED);
            assert_eq!(
                over_token.describe_delegation_token(3, None).await.unwrap().error_code,
                TOKEN_REQUEST_NOT_ALLOWED
            );
            assert_eq!(
                over_token.renew_delegation_token(2, &c.hmac, 1).await.unwrap().error_code,
                TOKEN_REQUEST_NOT_ALLOWED
            );
            assert_eq!(
                over_token.expire_delegation_token(2, &c.hmac, -1).await.unwrap().error_code,
                TOKEN_REQUEST_NOT_ALLOWED
            );
            assert_eq!(root.describe_tokens(None).await.unwrap().len(), 1, "only the first token");
            // And natively: a session signed in with the text cannot create tokens either (ADR 0133).
            let native = native_token(&rt, "t2", std::str::from_utf8(&c.hmac).unwrap());
            assert!(native.create_token("next", None, lotse_auth::token::Lifetime::Week).await.is_err());
            assert_eq!(root.describe_tokens(None).await.unwrap().len(), 1);
            // The refusals are audited as alice's, signed in with a token.
            let mut log = Vec::new();
            for _ in 0..300 {
                log = audit_log(&root).await;
                let by_alice = |action: &str| {
                    log.iter().any(|r| r.kind == "denied" && r.action == action && r.principal == "user:alice")
                };
                if by_alice("CreateToken") && by_alice("DescribeTokens") && by_alice("RevokeToken") {
                    break;
                }
                rt.sleep(TICK * 10).await;
            }
            let denied = |action: &str| {
                log.iter().any(|r| {
                    r.kind == "denied"
                        && r.action == action
                        && r.principal == "user:alice"
                        && r.mechanism.as_deref() == Some("token")
                })
            };
            assert!(denied("CreateToken"), "{log:?}");
            // The renewal as the read it is, the expiry as the revoke of the token its HMAC names.
            assert!(denied("DescribeTokens") && denied("RevokeToken"), "{log:?}");
            stop(node).await;
        })
    });
}

#[test]
fn an_expired_or_revoked_token_cannot_sign_in() {
    lotse_sim::check_few_seeds(2, |seed| {
        Sim::new(seed).run(|rt| async move {
            let (node, root) = acl_node(&rt).await;
            let mut bob = acl_admin(&rt, "k", KAFKA_ADDR, "bob", "bob-pw");
            let revoked = delegation_token(&mut bob, -1).await;
            let longer = delegation_token(&mut bob, 30 * DAY_MS).await;
            let expiring = delegation_token(&mut bob, -1).await;
            rt.sleep(TICK * 20).await;
            let wrong = token_refused(&rt, "w1", &longer.token_id, "not-the-hmac").await;
            assert_eq!(wrong.0, SASL_AUTHENTICATION_FAILED);
            let unknown = (1u64 << 63) | 12_345;
            assert_eq!(
                token_refused(&rt, "w2", &unknown.to_string(), &token_password(&longer.hmac)).await,
                wrong,
                "an unknown id fails as a wrong password does"
            );
            // A session of the token ends when it is revoked; a new one is refused as a wrong password is.
            let (r, open) =
                token_sign_in(&rt, "s1", ScramHash::Sha512, &revoked.token_id, &token_password(&revoked.hmac)).await;
            assert_eq!(r.error_code, 0);
            root.revoke_token(revoked.token_id.parse().unwrap()).await.unwrap();
            assert!(closed(&rt, &open).await, "the revoked token's connection closes");
            assert_eq!(token_refused(&rt, "s2", &revoked.token_id, &token_password(&revoked.hmac)).await, wrong);
            // Expired: a week on, the week's token fails alike, also for a session made before.
            let (r, open) =
                token_sign_in(&rt, "e1", ScramHash::Sha256, &expiring.token_id, &token_password(&expiring.hmac)).await;
            assert_eq!(r.error_code, 0);
            rt.step_wall_clock(Duration::from_millis(7 * DAY_MS as u64));
            assert!(closed(&rt, &open).await, "the expired token's connection closes");
            assert_eq!(token_refused(&rt, "e2", &expiring.token_id, &token_password(&expiring.hmac)).await, wrong);
            let (r, _) =
                token_sign_in(&rt, "e3", ScramHash::Sha256, &expiring.token_id, &token_password(&expiring.hmac)).await;
            assert_eq!(r.error_code, SASL_AUTHENTICATION_FAILED, "by either mechanism");
            // The month's token still signs in.
            let (r, _) =
                token_sign_in(&rt, "l1", ScramHash::Sha512, &longer.token_id, &token_password(&longer.hmac)).await;
            assert_eq!(r.error_code, 0);
            // Revoking the owner's sessions ends the token's too (ADR 0070).
            root.revoke_sessions("bob", false).await.unwrap();
            rt.sleep(TICK * 20).await;
            assert_eq!(
                token_refused(&rt, "l2", &longer.token_id, &token_password(&longer.hmac)).await.0,
                SASL_AUTHENTICATION_FAILED
            );
            stop(node).await;
        })
    });
}

#[test]
fn renew_answers_the_current_expiry_and_extends_nothing() {
    lotse_sim::check_few_seeds(2, |seed| {
        Sim::new(seed).run(|rt| async move {
            let (node, root) = acl_node(&rt).await;
            let mut bob = acl_admin(&rt, "k", KAFKA_ADDR, "bob", "bob-pw");
            let c = delegation_token(&mut bob, -1).await;
            rt.sleep(TICK * 20).await;
            for version in [1, 2] {
                let r = bob.renew_delegation_token(version, &c.hmac, 30 * DAY_MS).await.unwrap();
                assert_eq!((r.error_code, r.expiry_timestamp_ms), (0, c.expiry_timestamp_ms), "v{version}");
            }
            let id: u64 = c.token_id.parse().unwrap();
            let t = root.describe_tokens(Some("bob")).await.unwrap().into_iter().find(|t| t.id == id).unwrap();
            assert_eq!(t.expires_at_ms as i64, c.expiry_timestamp_ms, "nothing was extended");
            // Another HMAC, one that is not a token's text, and a native token's text are not found.
            let mut other = c.hmac.to_vec();
            let last = other.len() - 2;
            other[last] = if other[last] == b'A' { b'B' } else { b'A' };
            assert_eq!(bob.renew_delegation_token(2, &other, 1).await.unwrap().error_code, TOKEN_NOT_FOUND);
            assert_eq!(bob.renew_delegation_token(2, b"garbage", 1).await.unwrap().error_code, TOKEN_NOT_FOUND);
            let native = root.create_token("ci", Some("bob"), lotse_auth::token::Lifetime::Week).await.unwrap();
            rt.sleep(TICK * 20).await;
            let r = bob.renew_delegation_token(2, native.text.as_bytes(), 1).await.unwrap();
            assert_eq!(r.error_code, TOKEN_NOT_FOUND, "a native token is not Kafka's");
            // Another's token: a mismatch.
            let mut carol = acl_admin(&rt, "k2", KAFKA_ADDR, "carol", "carol-pw");
            assert_eq!(carol.renew_delegation_token(2, &c.hmac, 1).await.unwrap().error_code, TOKEN_OWNER_MISMATCH);
            // Expired: a week on.
            rt.step_wall_clock(Duration::from_millis(7 * DAY_MS as u64));
            assert_eq!(bob.renew_delegation_token(2, &c.hmac, 1).await.unwrap().error_code, TOKEN_EXPIRED);
            stop(node).await;
        })
    });
}

#[test]
fn expire_with_a_negative_period_revokes() {
    lotse_sim::check_few_seeds(2, |seed| {
        Sim::new(seed).run(|rt| async move {
            let (node, root) = acl_node(&rt).await;
            let mut bob = acl_admin(&rt, "k", KAFKA_ADDR, "bob", "bob-pw");
            let c = delegation_token(&mut bob, -1).await;
            rt.sleep(TICK * 20).await;
            let id: u64 = c.token_id.parse().unwrap();
            // A period of 0 or more changes nothing.
            for period in [0, 1_000, 30 * DAY_MS] {
                let e = bob.expire_delegation_token(2, &c.hmac, period).await.unwrap();
                assert_eq!((e.error_code, e.expiry_timestamp_ms), (0, c.expiry_timestamp_ms), "{period}");
            }
            // Carol may not; alice, a cluster admin, may.
            let mut carol = acl_admin(&rt, "k2", KAFKA_ADDR, "carol", "carol-pw");
            assert_eq!(carol.expire_delegation_token(1, &c.hmac, -1).await.unwrap().error_code, TOKEN_OWNER_MISMATCH);
            assert!(root.describe_tokens(Some("bob")).await.unwrap().iter().any(|t| t.id == id), "still there");
            let e = bob.expire_delegation_token(1, &c.hmac, -1).await.unwrap();
            assert_eq!(e.error_code, 0);
            assert!(e.expiry_timestamp_ms <= c.expiry_timestamp_ms && e.expiry_timestamp_ms >= c.issue_timestamp_ms);
            assert!(!root.describe_tokens(Some("bob")).await.unwrap().iter().any(|t| t.id == id), "revoked");
            rt.sleep(TICK * 20).await;
            assert_eq!(
                token_refused(&rt, "s1", &c.token_id, &token_password(&c.hmac)).await.0,
                SASL_AUTHENTICATION_FAILED
            );
            assert_eq!(bob.expire_delegation_token(2, &c.hmac, -1).await.unwrap().error_code, TOKEN_NOT_FOUND);
            // A cluster admin expires anyone's.
            let d = delegation_token(&mut bob, -1).await;
            rt.sleep(TICK * 20).await;
            let mut alice = acl_admin(&rt, "k3", KAFKA_ADDR, "alice", "alice-pw");
            assert_eq!(alice.expire_delegation_token(2, &d.hmac, -1).await.unwrap().error_code, 0);
            // Carol's mismatch is audited as a denied revoke.
            let mut log = Vec::new();
            for _ in 0..300 {
                log = audit_log(&root).await;
                if log.iter().any(|r| r.kind == "denied" && r.action == "RevokeToken" && r.principal == "user:carol") {
                    break;
                }
                rt.sleep(TICK * 10).await;
            }
            assert!(log.iter().any(|r| r.kind == "denied" && r.action == "RevokeToken" && r.principal == "user:carol"));
            stop(node).await;
        })
    });
}

#[test]
fn describing_others_tokens_needs_a_role() {
    lotse_sim::check_few_seeds(2, |seed| {
        Sim::new(seed).run(|rt| async move {
            let (node, root) = acl_node(&rt).await;
            let mut alice = acl_admin(&rt, "k1", KAFKA_ADDR, "alice", "alice-pw");
            let mut bob = acl_admin(&rt, "k2", KAFKA_ADDR, "bob", "bob-pw");
            let alices = delegation_token(&mut alice, -1).await;
            // A cluster admin makes one for bob; bob makes one himself; a native token is not Kafka's.
            let for_bob = alice.create_delegation_token(3, Some(("User", "bob")), Vec::new(), -1).await.unwrap();
            assert_eq!((for_bob.error_code, for_bob.principal_name.as_str()), (0, "bob"));
            assert_eq!(for_bob.token_requester_principal_name, "alice");
            let bobs = delegation_token(&mut bob, -1).await;
            root.create_token("native", Some("bob"), lotse_auth::token::Lifetime::Week).await.unwrap();
            // Bob may not make one for carol: by role, and an ACL does not change that.
            let refused = bob.create_delegation_token(3, Some(("User", "carol")), Vec::new(), -1).await.unwrap();
            assert_eq!(refused.error_code, TOKEN_AUTHORIZATION_FAILED);
            assert!(refused.hmac.is_empty());
            let all = acl_creation_for_tokens();
            assert_eq!(codes(&alice.create_acls(3, all).await.unwrap()), [0, 0]);
            rt.sleep(TICK * 20).await;
            let still = bob.create_delegation_token(3, Some(("User", "carol")), Vec::new(), -1).await.unwrap();
            assert_eq!(still.error_code, TOKEN_AUTHORIZATION_FAILED, "an ACL never makes a token for another");
            rt.sleep(TICK * 20).await;

            let ids = |d: &lotse_kafka::messages::DescribeDelegationTokenResponse| {
                assert_eq!(d.error_code, 0);
                assert!(d.tokens.iter().all(|t| t.hmac.is_empty()), "no HMAC: the cluster keeps none");
                let mut ids: Vec<String> = d.tokens.iter().map(|t| t.token_id.clone()).collect();
                ids.sort();
                ids
            };
            let sorted = |mut v: Vec<String>| {
                v.sort();
                v
            };
            let both_bobs = sorted(vec![for_bob.token_id.clone(), bobs.token_id.clone()]);
            let every = sorted(vec![alices.token_id.clone(), for_bob.token_id.clone(), bobs.token_id.clone()]);
            // Bob sees his own; even asking for alice's he sees none of hers.
            assert_eq!(ids(&bob.describe_delegation_token(3, None).await.unwrap()), both_bobs);
            assert!(ids(&bob.describe_delegation_token(1, Some(vec![("User", "alice")])).await.unwrap()).is_empty());
            // A cluster admin sees every Kafka token, and filters by owner.
            assert_eq!(ids(&alice.describe_delegation_token(3, None).await.unwrap()), every);
            assert_eq!(ids(&alice.describe_delegation_token(2, Some(vec![("User", "bob")])).await.unwrap()), both_bobs);
            assert!(ids(&alice.describe_delegation_token(3, Some(vec![("Group", "bob")])).await.unwrap()).is_empty());
            assert!(ids(&alice.describe_delegation_token(3, Some(Vec::new())).await.unwrap()).is_empty());
            let d = alice.describe_delegation_token(3, Some(vec![("User", "alice")])).await.unwrap();
            let t = &d.tokens[0];
            assert_eq!((t.principal_name.as_str(), t.token_requester_principal_name.as_str()), ("alice", "alice"));
            assert_eq!(
                (t.issue_timestamp, t.expiry_timestamp),
                (alices.issue_timestamp_ms, alices.expiry_timestamp_ms)
            );
            // The refusal is audited.
            let mut log = Vec::new();
            for _ in 0..300 {
                log = audit_log(&root).await;
                if log.iter().any(|r| r.kind == "denied" && r.action == "CreateToken" && r.principal == "user:bob") {
                    break;
                }
                rt.sleep(TICK * 10).await;
            }
            assert!(log.iter().any(|r| r.kind == "denied" && r.action == "CreateToken" && r.principal == "user:bob"));
            stop(node).await;
        })
    });
}

/// ACLs that allow bob everything on every delegation token and the cluster: they make no token for anyone.
fn acl_creation_for_tokens() -> Vec<AclCreation> {
    vec![
        creation(k::DELEGATION_TOKEN, "*", k::LITERAL, "User:bob", k::ALL, k::ALLOW),
        creation(k::CLUSTER, "kafka-cluster", k::LITERAL, "User:bob", k::ALL, k::ALLOW),
    ]
}

#[test]
fn tokens_without_scram_credentials_sign_in_natively_only() {
    lotse_sim::check_few_seeds(2, |seed| {
        Sim::new(seed).run(|rt| async move {
            let (node, root) = acl_node(&rt).await;
            let native = root.create_token("ci", None, lotse_auth::token::Lifetime::Week).await.unwrap();
            rt.sleep(TICK * 20).await;
            let password = token_password(native.text.as_bytes());
            for hash in [ScramHash::Sha512, ScramHash::Sha256] {
                let (r, conn) = token_sign_in(&rt, "c1", hash, &native.id.to_string(), &password).await;
                assert_eq!(r.error_code, SASL_AUTHENTICATION_FAILED, "{hash:?}");
                assert!(closed(&rt, &conn).await);
            }
            let wrong = token_refused(&rt, "c2", &((1u64 << 63) | 1).to_string(), "x").await;
            assert_eq!(token_refused(&rt, "c3", &native.id.to_string(), &password).await, wrong, "as a wrong password");
            let signed = native_token(&rt, "c4", &native.text);
            assert!(signed.describe_tokens(None).await.is_ok(), "LOTSE-TOKEN still signs in with it");
            stop(node).await;
        })
    });
}

#[test]
fn no_token_secret_is_ever_stored_or_audited() {
    lotse_sim::check_few_seeds(2, |seed| {
        Sim::new(seed).run(|rt| async move {
            let (node, root) = acl_node(&rt).await;
            let mut bob = acl_admin(&rt, "k", KAFKA_ADDR, "bob", "bob-pw");
            let c = delegation_token(&mut bob, -1).await;
            rt.sleep(TICK * 20).await;
            let (r, _) = token_sign_in(&rt, "t1", ScramHash::Sha256, &c.token_id, &token_password(&c.hmac)).await;
            assert_eq!(r.error_code, 0);
            let refused = token_refused(&rt, "t2", &c.token_id, "wrong").await;
            assert_eq!(refused.0, SASL_AUTHENTICATION_FAILED);
            let mut carol = acl_admin(&rt, "k2", KAFKA_ADDR, "carol", "carol-pw");
            assert_eq!(carol.expire_delegation_token(2, &c.hmac, -1).await.unwrap().error_code, TOKEN_OWNER_MISMATCH);
            assert_eq!(bob.expire_delegation_token(2, &c.hmac, -1).await.unwrap().error_code, 0);

            let text = String::from_utf8(c.hmac.to_vec()).unwrap();
            let token = lotse_auth::token::Token::parse(&text).unwrap();
            let secret = token.secret.to_vec();
            let forms: Vec<Vec<u8>> = {
                use base64::Engine as _;
                let b64 = |b: &[u8]| base64::engine::general_purpose::STANDARD.encode(b);
                let b64url = |b: &[u8]| base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(b);
                let hex = |b: &[u8]| b.iter().map(|x| format!("{x:02x}")).collect::<String>();
                vec![
                    secret.clone(),
                    text.clone().into_bytes(),
                    b64(text.as_bytes()).into_bytes(),
                    b64url(&secret).into_bytes(),
                    b64(&secret).into_bytes(),
                    hex(&secret).into_bytes(),
                    hex(text.as_bytes()).into_bytes(),
                ]
            };
            // Nothing written to the node's disk, its metadata log and snapshots among it, holds the secret.
            for (i, f) in forms.iter().enumerate() {
                assert!(!rt.disk().holds(f), "form {i} of the secret is on disk");
            }
            // Nor the audit log: every record, whatever it is.
            let mut log = Vec::new();
            for _ in 0..300 {
                log = audit_log(&root).await;
                let created = log.iter().any(|r| r.action == "create_token" && r.resource == "bob");
                let revoked = log.iter().any(|r| r.action == "revoke_token" && r.resource == "bob");
                let denied = log.iter().any(|r| r.kind == "denied" && r.principal == "user:carol");
                if created && revoked && denied {
                    break;
                }
                rt.sleep(TICK * 10).await;
            }
            let created = log.iter().find(|r| r.action == "create_token" && r.resource == "bob").expect("audited");
            assert!(created.after.contains("SCRAM-SHA-256"), "it names how it signs in: {}", created.after);
            let all = format!("{log:?}");
            for (i, f) in forms.iter().enumerate() {
                let f = String::from_utf8_lossy(f);
                assert!(!all.contains(f.as_ref()), "form {i} of the secret is in the audit log");
            }
            // Nor any listing.
            let listed = format!("{:?}", root.describe_tokens(None).await.unwrap());
            assert!(!listed.contains(&text));
            stop(node).await;
        })
    });
}

#[test]
fn tokens_are_refused_with_35_while_0_4_is_in_force() {
    lotse_sim::check_few_seeds(2, |seed| {
        Sim::new(seed).run(|rt| async move {
            use lotse_proto::cluster_version::of;
            let nodes = cluster(&rt, |_| lotse_server::version::Versions {
                release: "0.4.2".into(),
                oldest: of(0, 3),
                newest: of(0, 4),
            })
            .await;
            let root = cluster_admin(&rt);
            cluster_version_is(&rt, &root, of(0, 4)).await;
            let leader = metadata_leader(&rt, &nodes).await;
            let other = (1..=NODES).find(|n| *n != leader).unwrap();
            for node in [leader, other] {
                let addr = format!("n{node}:9092");
                let mut alice = acl_admin(&rt, &format!("k{node}"), &addr, "alice", "alice-pw");
                let c = alice.create_delegation_token(3, None, Vec::new(), -1).await.unwrap();
                assert_eq!(c.error_code, UNSUPPORTED_VERSION, "n{node}");
                assert!(c.hmac.is_empty());
                // Reads need no new format.
                let d = alice.describe_delegation_token(3, None).await.unwrap();
                assert_eq!((d.error_code, d.tokens.len()), (0, 0), "n{node}");
            }
            assert!(root.describe_tokens(None).await.unwrap().is_empty(), "nothing was written");
            stop_all(nodes).await;
        })
    });
}

/// Writes go to the metadata leader from any node (ADR 0152), and the token signs in on every node.
#[test]
fn delegation_tokens_work_from_any_node() {
    lotse_sim::check_few_seeds(2, |seed| {
        Sim::new(seed).run(|rt| async move {
            let nodes = cluster(&rt, |_| Default::default()).await;
            let root = cluster_admin(&rt);
            cluster_version_is(&rt, &root, lotse_proto::cluster_version::of(0, 5)).await;
            let leader = metadata_leader(&rt, &nodes).await;
            let other = (1..=NODES).find(|n| *n != leader).unwrap();
            let mut alice = acl_admin(&rt, "k", &format!("n{other}:9092"), "alice", "alice-pw");
            let c = delegation_token(&mut alice, -1).await;
            rt.sleep(TICK * 50).await;
            for node in 1..=NODES {
                let conn = rt.node(&format!("t{node}")).connect(&format!("n{node}:9092"), Link::Client).await.unwrap();
                let r = testing::sign_in_as(&conn, ScramHash::Sha512, &c.token_id, &token_password(&c.hmac), "n", true)
                    .await
                    .unwrap();
                assert_eq!(r.error_code, 0, "n{node}");
            }
            let mut renewed = None;
            for _ in 0..100 {
                let r = alice.renew_delegation_token(2, &c.hmac, 1).await.unwrap();
                if r.error_code == 0 {
                    renewed = Some(r.expiry_timestamp_ms);
                    break;
                }
                rt.sleep(TICK * 10).await;
            }
            assert_eq!(renewed, Some(c.expiry_timestamp_ms));
            assert_eq!(alice.expire_delegation_token(2, &c.hmac, -1).await.unwrap().error_code, 0);
            assert!(root.describe_tokens(None).await.unwrap().is_empty());
            stop_all(nodes).await;
        })
    });
}

#[test]
fn token_requests_are_refused_while_tokens_are_off() {
    lotse_sim::check_few_seeds(1, |seed| {
        Sim::new(seed).run(|rt| async move {
            rt.net().verify_peers(true);
            let host = rt.node("n1").with_identity(Some(PeerIdentity::Node(1)));
            let config = config_with(vec![listener(lotse_server::DEFAULT_TENANT)]);
            let config = NodeConfig { auth: AuthConfig { tokens: false, ..config.auth }, ..config };
            let node = Node::start(host, config, |_| Nothing).await.unwrap();
            rt.sleep(TICK * 50).await;
            let root = native(&rt, "admin", "alice", "alice-pw", lotse_server::DEFAULT_TENANT);
            kafka_groups_on(&rt, &root).await;
            let mut alice = acl_admin(&rt, "k", KAFKA_ADDR, "alice", "alice-pw");
            assert_eq!(
                alice.create_delegation_token(3, None, Vec::new(), -1).await.unwrap().error_code,
                TOKEN_AUTH_DISABLED
            );
            assert_eq!(alice.describe_delegation_token(3, None).await.unwrap().error_code, TOKEN_AUTH_DISABLED);
            assert_eq!(alice.renew_delegation_token(2, b"x", 1).await.unwrap().error_code, TOKEN_AUTH_DISABLED);
            assert_eq!(alice.expire_delegation_token(2, b"x", -1).await.unwrap().error_code, TOKEN_AUTH_DISABLED);
            stop(node).await;
        })
    });
}

/// Each create costs two derivations in the main loop: a node takes 32 at once and then 32 a second, and refuses the
/// rest with `THROTTLING_QUOTA_EXCEEDED`, making nothing.
#[test]
fn token_creations_are_bounded_per_node() {
    lotse_sim::check_few_seeds(2, |seed| {
        Sim::new(seed).run(|rt| async move {
            let (node, root) = acl_node(&rt).await;
            let conn = kafka_as(&rt, "k", KAFKA_ADDR, "alice", "alice-pw").await;
            let req = CreateDelegationTokenRequest { max_lifetime_ms: -1, ..Default::default() };
            // Sent at once, in one round.
            for i in 0..40 {
                send(&conn, CreateDelegationTokenRequest::API_KEY, 3, 100 + i, 2, &req).await;
            }
            let mut codes = Vec::new();
            for i in 0..40 {
                let c: CreateDelegationTokenResponse = answer(&conn, 100 + i, 3, true).await;
                codes.push(c.error_code);
            }
            let made = codes.iter().filter(|c| **c == 0).count();
            assert!((32..40).contains(&made), "{codes:?}");
            assert!(codes.iter().all(|c| *c == 0 || *c == 89), "{codes:?}");
            assert_eq!(root.describe_tokens(None).await.unwrap().len(), made, "a refusal makes nothing");
            // A second on, there is room again.
            rt.sleep(Duration::from_secs(2)).await;
            send(&conn, CreateDelegationTokenRequest::API_KEY, 3, 200, 2, &req).await;
            let c: CreateDelegationTokenResponse = answer(&conn, 200, 3, true).await;
            assert_eq!(c.error_code, 0);
            stop(node).await;
        })
    });
}

/// The first two steps of a SCRAM-SHA-512 token sign-in on a new connection from `host`: the connection, the
/// client in the middle of the exchange, and the salt the node's first answer named.
async fn token_first_step(
    rt: &SimRuntime,
    host: &str,
    token_id: &str,
    password: &str,
) -> (SimConn, lotse_auth::scram::ScramClient, String, Bytes) {
    let conn = connect(rt, host).await;
    let hs = SaslHandshakeRequest { mechanism: "SCRAM-SHA-512".into(), ..Default::default() };
    send(&conn, 17, 1, 1, i16::MAX, &hs).await;
    let hs: SaslHandshakeResponse = answer(&conn, 1, 1, false).await;
    assert_eq!(hs.error_code, 0);
    let mut client = lotse_auth::scram::ScramClient::new(ScramHash::Sha512, token_id, password, "fixed-client-nonce")
        .with_token_auth();
    let first = SaslAuthenticateRequest { auth_bytes: client.first().into(), ..Default::default() };
    send(&conn, 36, 2, 2, 2, &first).await;
    let first: SaslAuthenticateResponse = answer(&conn, 2, 2, true).await;
    assert_eq!(first.error_code, 0, "the first step never refuses");
    let text = String::from_utf8(first.auth_bytes.to_vec()).unwrap();
    let salt = text.split(',').find_map(|p| p.strip_prefix("s=")).expect("a salt").to_string();
    (conn, client, salt, first.auth_bytes)
}

/// An expired token gets the made-up salt of an unknown name, not its own: its credential is not looked up.
#[test]
fn an_expired_token_is_answered_as_an_unknown_name() {
    lotse_sim::check_few_seeds(2, |seed| {
        Sim::new(seed).run(|rt| async move {
            let (node, _root) = acl_node(&rt).await;
            let mut bob = acl_admin(&rt, "k", KAFKA_ADDR, "bob", "bob-pw");
            let c = delegation_token(&mut bob, -1).await;
            rt.sleep(TICK * 20).await;
            let password = token_password(&c.hmac);
            let (_, _, live, _) = token_first_step(&rt, "f1", &c.token_id, &password).await;
            // No user has the token's id as a name: a user login finds nothing and is made up a salt.
            let made_up = made_up_salt(&rt, &c.token_id).await;
            assert_ne!(live, made_up, "a live token's salt is its own");
            rt.step_wall_clock(Duration::from_millis(7 * DAY_MS as u64));
            let (_, _, expired, _) = token_first_step(&rt, "f2", &c.token_id, &password).await;
            assert_eq!(expired, made_up, "an expired token's is made up, as an unknown name's");
            stop(node).await;
        })
    });
}

/// A token that expires between SCRAM's two steps fails at the proof as a wrong password does.
#[test]
fn a_token_that_expires_during_the_exchange_fails() {
    lotse_sim::check_few_seeds(2, |seed| {
        Sim::new(seed).run(|rt| async move {
            let (node, _root) = acl_node(&rt).await;
            let mut bob = acl_admin(&rt, "k", KAFKA_ADDR, "bob", "bob-pw");
            let c = delegation_token(&mut bob, -1).await;
            rt.sleep(TICK * 20).await;
            let password = token_password(&c.hmac);
            let (conn, mut client, _, first) = token_first_step(&rt, "f1", &c.token_id, &password).await;
            rt.step_wall_clock(Duration::from_millis(7 * DAY_MS as u64));
            let last =
                SaslAuthenticateRequest { auth_bytes: client.respond(&first).unwrap().into(), ..Default::default() };
            send(&conn, 36, 2, 3, 2, &last).await;
            let last: SaslAuthenticateResponse = answer(&conn, 3, 2, true).await;
            let wrong = token_refused(&rt, "w1", &c.token_id, "not-the-hmac").await;
            assert_eq!((last.error_code, last.error_message, closed(&rt, &conn).await), wrong);
            stop(node).await;
        })
    });
}

/// A SCRAM-SHA-512 sign-in on a native connection from `host` (port 9000), with `tokenauth=true` when `token`:
/// the outcome and the salt of the node's first answer.
async fn native_scram(
    rt: &SimRuntime,
    host: &str,
    user: &str,
    password: &str,
    token: bool,
) -> (lotse_proto::ErrorCode, String) {
    use lotse_proto::{ErrorCode, Request, Response};
    let conn = rt.node(host).connect("n1:9000", Link::Client).await.unwrap();
    let call = |id: u32, req: Request| {
        let conn = &conn;
        async move {
            conn.send(lotse_proto::encode_request(id, &req)).await.unwrap();
            let frame = conn.recv().await.unwrap().expect("an answer");
            lotse_proto::decode_response(frame, req.api_key()).unwrap().1
        }
    };
    let hs = Request::SaslHandshake(lotse_proto::SaslHandshakeRequest { mechanism: "SCRAM-SHA-512".into() });
    assert!(matches!(call(1, hs).await, Response::SaslHandshake(r) if r.error == ErrorCode::NONE));
    let mut c = lotse_auth::scram::ScramClient::new(ScramHash::Sha512, user, password, "rawclientnonce");
    if token {
        c = c.with_token_auth();
    }
    let step = |b: Vec<u8>| Request::SaslAuthenticate(lotse_proto::SaslAuthenticateRequest { auth_bytes: b.into() });
    let Response::SaslAuthenticate(first) = call(2, step(c.first())).await else { panic!("not an answer") };
    assert_eq!(first.error, ErrorCode::NONE, "the first step never refuses");
    let text = String::from_utf8(first.auth_bytes.to_vec()).unwrap();
    let salt = text.split(',').find_map(|p| p.strip_prefix("s=")).expect("a salt").to_string();
    let Response::SaslAuthenticate(last) = call(3, step(c.respond(&first.auth_bytes).unwrap())).await else {
        panic!("not an answer")
    };
    (last.error, salt)
}

/// The made-up salt a SCRAM-SHA-512 first answer gives `name`, a name no user has, once the node holds the
/// cluster's salt key (ADR 0163): asked as a user login, which looks the name up and finds nothing.
async fn made_up_salt(rt: &SimRuntime, name: &str) -> String {
    use base64::Engine as _;
    use sha2::Digest as _;
    let computable = base64::engine::general_purpose::STANDARD
        .encode(&sha2::Sha512::digest(format!("lotse unknown user {name}"))[..16]);
    for attempt in 0..100 {
        let (_, salt) = native_scram(rt, &format!("salt{attempt}"), name, "x", false).await;
        if salt != computable {
            return salt;
        }
        rt.sleep(TICK * 10).await;
    }
    panic!("the node never keyed its made-up salt");
}

/// A native listener takes no token over SCRAM: `LOTSE-TOKEN` is its way.
#[test]
fn a_native_listener_signs_no_token_in_over_scram() {
    lotse_sim::check_few_seeds(2, |seed| {
        Sim::new(seed).run(|rt| async move {
            let (node, _root) = acl_node(&rt).await;
            let mut bob = acl_admin(&rt, "k", KAFKA_ADDR, "bob", "bob-pw");
            let c = delegation_token(&mut bob, -1).await;
            rt.sleep(TICK * 20).await;
            let (code, salt) = native_scram(&rt, "t1", &c.token_id, &token_password(&c.hmac), true).await;
            assert_eq!(code, lotse_proto::ErrorCode::AUTHENTICATION_FAILED);
            assert_eq!(salt, made_up_salt(&rt, &c.token_id).await, "not even the token's salt");
            let native = native_token(&rt, "t2", std::str::from_utf8(&c.hmac).unwrap());
            assert!(native.describe_tokens(None).await.is_ok(), "LOTSE-TOKEN takes its text");
            stop(node).await;
        })
    });
}

/// User names are any string, so a user may be named as a token's id. Their password never signs anyone in as the
/// token's owner: not as a token login on either listener, and a user login is that user.
#[test]
fn a_user_named_as_a_token_id_never_signs_in_as_its_owner() {
    lotse_sim::check_few_seeds(2, |seed| {
        Sim::new(seed).run(|rt| async move {
            let (node, root) = acl_node(&rt).await;
            let mut bob = acl_admin(&rt, "k", KAFKA_ADDR, "bob", "bob-pw");
            let c = delegation_token(&mut bob, -1).await;
            let made_up = made_up_salt(&rt, &c.token_id).await;
            root.set_user_password(&c.token_id, "user-pw").await.unwrap();
            rt.sleep(TICK * 20).await;
            // Native listener, token login with the user's password: refused, the user's credential not looked up.
            let (code, salt) = native_scram(&rt, "n1c", &c.token_id, "user-pw", true).await;
            assert_eq!(code, lotse_proto::ErrorCode::AUTHENTICATION_FAILED);
            assert_eq!(salt, made_up, "a token login on a native listener looks nothing up");
            // The same user's own login works there, as that user.
            assert_eq!(native_scram(&rt, "n2c", &c.token_id, "user-pw", false).await.0, lotse_proto::ErrorCode::NONE);
            // Kafka listener: a token login with the user's password fails as a wrong password does.
            let wrong = token_refused(&rt, "w1", &c.token_id, "not-the-hmac").await;
            assert_eq!(token_refused(&rt, "k1", &c.token_id, "user-pw").await, wrong);
            // A user login with it signs in as the user named so, not as bob.
            let conn = connect(&rt, "k2").await;
            assert_eq!(scram(&conn, &c.token_id, "user-pw").await.error_code, 0);
            // And the token's own login is bob's.
            let (r, _) = token_sign_in(&rt, "k3", ScramHash::Sha512, &c.token_id, &token_password(&c.hmac)).await;
            assert_eq!(r.error_code, 0);
            let user = format!("user:{}", c.token_id);
            let signed = |log: &[lotse_proto::AuditRecord], who: &str, how: &str, peer: &str| {
                log.iter().any(|r| {
                    r.kind == "sign_in"
                        && r.principal == who
                        && r.mechanism.as_deref() == Some(how)
                        && r.peer.starts_with(peer)
                })
            };
            let mut log = Vec::new();
            for _ in 0..300 {
                log = audit_log(&root).await;
                if signed(&log, &user, "scram", "k2") && signed(&log, "user:bob", "token", "k3") {
                    break;
                }
                rt.sleep(TICK * 10).await;
            }
            assert!(signed(&log, &user, "scram", "k2"), "the user login is the user's: {log:?}");
            assert!(signed(&log, "user:bob", "token", "k3"));
            for host in ["n1c", "n2c", "k1", "k2"] {
                assert!(!signed(&log, "user:bob", "token", host), "{host} signed in as bob");
            }
            stop(node).await;
        })
    });
}

// Kafka's leader and reassignment requests (ADR 0160): `ElectLeaders`, `AlterPartitionReassignments` and
// `ListPartitionReassignments` on the native pins (ADR 0065) and placements (ADR 0115).

use lotse_kafka::messages::{
    AlterPartitionReassignmentsResponse, ElectLeadersResponse, ListPartitionReassignmentsResponse,
};

const INVALID_REPLICA_ASSIGNMENT: i16 = 39;
const REASSIGNMENT_IN_PROGRESS: i16 = 60;
const ELECTION_NOT_NEEDED: i16 = 84;
const NO_REASSIGNMENT_IN_PROGRESS: i16 = 85;
const PREFERRED_LEADER_NOT_AVAILABLE: i16 = 80;

/// Each partition of an election's answer: topic, partition, code.
fn elected(e: &ElectLeadersResponse) -> Vec<(String, i32, i16)> {
    e.replica_election_results
        .iter()
        .flat_map(|t| t.partition_result.iter().map(|p| (t.topic.clone(), p.partition_id, p.error_code)))
        .collect()
}

/// Each partition of a reassignment's answer: topic, partition, code.
fn reassigned(a: &AlterPartitionReassignmentsResponse) -> Vec<(String, i32, i16)> {
    a.responses
        .iter()
        .flat_map(|t| t.partitions.iter().map(|p| (t.name.clone(), p.partition_index, p.error_code)))
        .collect()
}

/// Each listed reassignment: topic, partition, replicas, adding, removing.
type Ongoing = (String, i32, Vec<i32>, Vec<i32>, Vec<i32>);

fn ongoing(l: &ListPartitionReassignmentsResponse) -> Vec<Ongoing> {
    l.topics
        .iter()
        .flat_map(|t| {
            t.partitions.iter().map(|p| {
                (
                    t.name.clone(),
                    p.partition_index,
                    p.replicas.clone(),
                    p.adding_replicas.clone(),
                    p.removing_replicas.clone(),
                )
            })
        })
        .collect()
}

fn part_row(topic: &str, partition: i32, code: i16) -> (String, i32, i16) {
    (topic.to_string(), partition, code)
}

/// Partition `index` of `name` as the native `Metadata` of a node that knows it says: voters, pin, placed.
async fn native_partition(
    rt: &SimRuntime,
    root: &Client<SimRuntime>,
    name: &str,
    index: usize,
) -> (Vec<u32>, u32, bool) {
    for _ in 0..300 {
        let m = root.metadata(&[name]).await.unwrap();
        if let Some(p) = m.resources.first().and_then(|r| r.partitions.get(index)) {
            let mut voters = p.voters.clone();
            voters.sort();
            return (voters, p.pinned_leader, p.placed);
        }
        rt.sleep(TICK * 10).await;
    }
    panic!("{name} has partition {index}");
}

/// Waits until a voter of `voters` running leads group `g` and it is `leader`.
async fn led_by(
    rt: &SimRuntime,
    nodes: &BTreeMap<NodeId, Node<SimRuntime>>,
    voters: &[NodeId],
    g: u64,
    leader: NodeId,
) {
    for _ in 0..1000 {
        if leader_of(nodes, voters, g).map(|(l, _)| l) == Some(leader) {
            return;
        }
        rt.sleep(TICK * 10).await;
    }
    panic!("node {leader} leads group {g}: {:?}", leader_of(nodes, voters, g));
}

/// Places `name`'s partition 0 on `voters` natively, so the planner leaves it there, whether or not it was created
/// there; asked again while an earlier move settles.
async fn keep_on(rt: &SimRuntime, root: &Client<SimRuntime>, name: &str, voters: &[NodeId]) {
    for _ in 0..300 {
        if root.reassign_partition(name, 0, voters).await.is_ok() {
            return;
        }
        rt.sleep(TICK * 10).await;
    }
    panic!("{name} is placed on {voters:?}");
}

/// Waits until the native `Metadata` shows `name`'s partition `index` pinned to `node` (0 for none).
async fn pinned_to(rt: &SimRuntime, root: &Client<SimRuntime>, name: &str, index: usize, node: u32) {
    for _ in 0..300 {
        if native_partition(rt, root, name, index).await.1 == node {
            return;
        }
        rt.sleep(TICK * 10).await;
    }
    panic!("{name} {index} is pinned to {node}");
}

#[test]
fn partition_reassignment_apis_are_in_the_api_versions_table() {
    let table = lotse_kafka::frame::api_versions_table();
    let range = |key: i16| table.iter().find(|a| a.api_key == key).map(|a| (a.min_version, a.max_version));
    assert_eq!(range(43), Some((0, 2)), "ElectLeaders");
    assert_eq!(range(45), Some((0, 1)), "AlterPartitionReassignments");
    assert_eq!(range(46), Some((0, 0)), "ListPartitionReassignments");
}

/// The first replica Kafka's `Metadata` lists for partition `index` of `name`, asked on `conn`: the preferred leader
/// (ADR 0160). `cid` the next correlation id.
async fn first_replica(rt: &SimRuntime, conn: &SimConn, cid: &mut i32, name: &str, index: i32) -> NodeId {
    for _ in 0..300 {
        *cid += 1;
        let m = metadata(conn, *cid, 12, Some(&[name]), false).await;
        let p = m
            .topics
            .iter()
            .find(|t| t.name.as_deref() == Some(name))
            .and_then(|t| t.partitions.iter().find(|p| p.partition_index == index));
        if let Some(first) = p.and_then(|p| p.replica_nodes.first()) {
            return *first as NodeId;
        }
        rt.sleep(TICK * 10).await;
    }
    panic!("{name} {index} has replicas");
}

/// The first replica Kafka's `Metadata` lists for partition 0 of `name`, asked on `conn`, once the replicas it lists
/// are `voters`: a placement (`keep_on`) is taken before the partition has moved there, and while it moves the
/// preferred leader of its voters of the moment is listed first.
async fn first_replica_on(rt: &SimRuntime, conn: &SimConn, cid: &mut i32, name: &str, voters: &[NodeId]) -> NodeId {
    let want: std::collections::BTreeSet<i32> = voters.iter().map(|v| *v as i32).collect();
    for _ in 0..300 {
        *cid += 1;
        let m = metadata(conn, *cid, 12, Some(&[name]), false).await;
        let p = m
            .topics
            .iter()
            .find(|t| t.name.as_deref() == Some(name))
            .and_then(|t| t.partitions.iter().find(|p| p.partition_index == 0));
        if let Some(p) =
            p.filter(|p| p.replica_nodes.iter().copied().collect::<std::collections::BTreeSet<i32>>() == want)
        {
            return p.replica_nodes[0] as NodeId;
        }
        rt.sleep(TICK * 10).await;
    }
    panic!("{name} 0 is listed on {voters:?}");
}

/// Makes another voter than `name`'s preferred leader lead its partition 0, unpinned: pinned there, then unpinned,
/// so the leader stays put until it hands back (a minute, ADR 0113). The preferred leader.
#[allow(clippy::too_many_arguments)]
async fn off_preferred(
    rt: &SimRuntime,
    root: &Client<SimRuntime>,
    nodes: &BTreeMap<NodeId, Node<SimRuntime>>,
    conn: &SimConn,
    cid: &mut i32,
    name: &str,
    voters: &[NodeId],
    g: u64,
) -> NodeId {
    pinned_to(rt, root, name, 0, 0).await;
    let preferred = first_replica_on(rt, conn, cid, name, voters).await;
    let other = *voters.iter().find(|v| **v != preferred).expect("another voter");
    root.move_leader(name, 0, Some(other)).await.unwrap();
    led_by(rt, nodes, voters, g, other).await;
    root.move_leader(name, 0, None).await.unwrap();
    pinned_to(rt, root, name, 0, 0).await;
    assert_eq!(first_replica(rt, conn, cid, name, 0).await, preferred, "the same preferred leader, unpinned again");
    assert_eq!(leader_of(nodes, voters, g).map(|(l, _)| l), Some(other), "still led by {other}");
    preferred
}

#[test]
fn a_preferred_election_pins_the_leader_to_the_preferred_voter() {
    lotse_sim::check_few_seeds(2, |seed| {
        Sim::new(seed).run(|rt| async move {
            let nodes = cluster(&rt, |_| Default::default()).await;
            let root = cluster_admin(&rt);
            cluster_version_is(&rt, &root, lotse_proto::cluster_version::of(0, 5)).await;
            let g = placed_stream(&rt, &root, &nodes, "p", &[2, 3, 4]).await;
            keep_on(&rt, &root, "p", &[2, 3, 4]).await;
            let leader = metadata_leader(&rt, &nodes).await;
            let conn = kafka_as(&rt, "m", &format!("n{leader}:9092"), "alice", "alice-pw").await;
            let mut cid = 10;
            let preferred = off_preferred(&rt, &root, &nodes, &conn, &mut cid, "p", &[2, 3, 4], g).await;
            // From a node that does not lead the metadata group: forwarded (ADR 0152).
            let other = (1..=NODES).find(|n| *n != leader).unwrap();
            let mut alice = acl_admin(&rt, "k", &format!("n{other}:9092"), "alice", "alice-pw");
            let e = alice.elect_leaders(1, 0, Some(vec![("p", vec![0])])).await.unwrap();
            assert_eq!((e.error_code, elected(&e)), (0, vec![part_row("p", 0, 0)]), "{e:?}");
            // Its leader handed over to the preferred voter, the pin went once that voter led, so the partition is
            // back in the automatic spreading, and Kafka still lists that voter first.
            led_by(&rt, &nodes, &[2, 3, 4], g, preferred).await;
            pinned_to(&rt, &root, "p", 0, 0).await;
            assert_eq!(first_replica(&rt, &conn, &mut cid, "p", 0).await, preferred);
            // The audit log shows the pin set to go and its release, both on the preferred voter.
            let mut log = Vec::new();
            for _ in 0..300 {
                log = audit_log(&root).await;
                if log.iter().any(|r| r.action == "release_pin") {
                    break;
                }
                rt.sleep(TICK * 10).await;
            }
            let pin = log
                .iter()
                .find(|r| r.action == "pin_leader" && r.after.contains("\"releases\":true"))
                .expect("the election's pin, set to go");
            assert!(pin.after.contains(&format!("\"node\":{preferred}")), "{pin:?}");
            let release = log.iter().find(|r| r.action == "release_pin").expect("its release");
            assert!(release.after.contains(&format!("\"led_by\":{preferred}")), "{release:?}");
            let e = alice.elect_leaders(1, 0, Some(vec![("p", vec![0])])).await.unwrap();
            assert_eq!(elected(&e), [part_row("p", 0, ELECTION_NOT_NEEDED)], "{e:?}");
            stop_all(nodes).await;
        })
    });
}

/// ADR 0160: a preferred election moves each partition to the voter ADR 0113 prefers for it, which spreads leaders
/// over the nodes, never to the lowest node id.
#[test]
fn preferred_elections_spread_leaders_over_the_nodes() {
    lotse_sim::check_few_seeds(2, |seed| {
        Sim::new(seed).run(|rt| async move {
            let nodes = cluster_of(&rt, 3, |_| Default::default()).await;
            let root = Client::new(
                rt.node("admin"),
                ClientConfig {
                    retry_for: Duration::from_secs(10),
                    credentials: Some(Credentials::Scram { user: "alice".into(), password: "alice-pw".into() }),
                    ..ClientConfig::new((1..=3).map(|i| format!("n{i}:9000")).collect())
                },
            );
            cluster_version_is(&rt, &root, lotse_proto::cluster_version::of(0, 5)).await;
            root.create_stream("s", 3, 3).await.unwrap();
            for i in 0..3 {
                for _ in 0..300 {
                    if native_partition(&rt, &root, "s", i).await.0.len() == 3 {
                        break;
                    }
                    rt.sleep(TICK * 10).await;
                }
            }
            let conn = kafka_as(&rt, "m", "n1:9092", "alice", "alice-pw").await;
            let mut cid = 10;
            let mut firsts = Vec::new();
            for i in 0..3 {
                firsts.push(first_replica(&rt, &conn, &mut cid, "s", i).await);
            }
            let mut distinct = firsts.clone();
            distinct.sort();
            distinct.dedup();
            assert_eq!(distinct.len(), 3, "three partitions on three nodes prefer three nodes: {firsts:?}");

            let mut alice = acl_admin(&rt, "k", "n1:9092", "alice", "alice-pw");
            let e = alice.elect_leaders(2, 0, None).await.unwrap();
            for (_, partition, code) in elected(&e) {
                assert!(code == 0, "partition {partition}: {e:?}");
            }
            // Every partition ends up led by its own preferred voter: three leaders, one a node.
            let mut leaders = Vec::new();
            for _ in 0..1000 {
                cid += 1;
                let m = metadata(&conn, cid, 12, Some(&["s"]), false).await;
                leaders = topic(&m, "s").partitions.iter().map(|p| p.leader_id as NodeId).collect();
                if leaders == firsts {
                    break;
                }
                rt.sleep(TICK * 10).await;
            }
            assert_eq!(leaders, firsts, "each partition led by its preferred voter");
            // And the elections' pins went once their voters led (ADR 0160).
            for i in 0..3 {
                pinned_to(&rt, &root, "s", i, 0).await;
            }
            stop_all(nodes).await;
        })
    });
}

#[test]
fn an_election_for_the_current_leader_answers_84() {
    lotse_sim::check_few_seeds(2, |seed| {
        Sim::new(seed).run(|rt| async move {
            let nodes = cluster(&rt, |_| Default::default()).await;
            let root = cluster_admin(&rt);
            cluster_version_is(&rt, &root, lotse_proto::cluster_version::of(0, 5)).await;
            let g = placed_stream(&rt, &root, &nodes, "e", &[2, 3, 4]).await;
            keep_on(&rt, &root, "e", &[2, 3, 4]).await;
            // A pin is the preferred leader (ADR 0113), so the one Kafka lists first.
            root.move_leader("e", 0, Some(3)).await.unwrap();
            led_by(&rt, &nodes, &[2, 3, 4], g, 3).await;
            let leader = metadata_leader(&rt, &nodes).await;
            let conn = kafka_as(&rt, "m", &format!("n{leader}:9092"), "alice", "alice-pw").await;
            let mut cid = 10;
            assert_eq!(first_replica(&rt, &conn, &mut cid, "e", 0).await, 3);
            for node in [leader, (1..=NODES).find(|n| *n != leader).unwrap()] {
                let mut alice = acl_admin(&rt, &format!("k{node}"), &format!("n{node}:9092"), "alice", "alice-pw");
                // Version 0 names no type: preferred.
                for version in [0, 1, 2] {
                    let e = alice.elect_leaders(version, 0, Some(vec![("e", vec![0])])).await.unwrap();
                    assert_eq!(elected(&e), [part_row("e", 0, ELECTION_NOT_NEEDED)], "n{node} v{version}: {e:?}");
                }
            }
            // Without a pin as well, while the preferred voter leads.
            root.move_leader("e", 0, None).await.unwrap();
            pinned_to(&rt, &root, "e", 0, 0).await;
            let preferred = first_replica(&rt, &conn, &mut cid, "e", 0).await;
            let mut alice = acl_admin(&rt, "k", &format!("n{leader}:9092"), "alice", "alice-pw");
            if leader_of(&nodes, &[2, 3, 4], g).map(|(l, _)| l) == Some(preferred) {
                let e = alice.elect_leaders(2, 0, Some(vec![("e", vec![0])])).await.unwrap();
                assert_eq!(elected(&e), [part_row("e", 0, ELECTION_NOT_NEEDED)], "{e:?}");
                assert_eq!(native_partition(&rt, &root, "e", 0).await.1, 0, "nothing was pinned");
            }
            stop_all(nodes).await;
        })
    });
}

#[test]
fn an_unclean_election_of_a_partition_with_a_leader_answers_84() {
    lotse_sim::check_few_seeds(2, |seed| {
        Sim::new(seed).run(|rt| async move {
            let (node, root) = acl_node(&rt).await;
            root.create_stream("u", 2, 1).await.unwrap();
            let mut alice = acl_admin(&rt, "k", KAFKA_ADDR, "alice", "alice-pw");
            for version in [1, 2] {
                let asked = vec![("u", vec![0, 1, 7]), ("nope", vec![0])];
                let e = alice.elect_leaders(version, 1, Some(asked)).await.unwrap();
                let expected = [
                    // Kafka's controller: an unclean election of a partition with a leader is not needed.
                    part_row("u", 0, ELECTION_NOT_NEEDED),
                    part_row("u", 1, ELECTION_NOT_NEEDED),
                    part_row("u", 7, UNKNOWN_TOPIC_OR_PARTITION),
                    part_row("nope", 0, UNKNOWN_TOPIC_OR_PARTITION),
                ];
                assert_eq!((e.error_code, elected(&e)), (0, expected.to_vec()), "v{version}");
            }
            // An unknown type is refused per partition.
            let e = alice.elect_leaders(2, 5, Some(vec![("u", vec![0])])).await.unwrap();
            assert_eq!(elected(&e), [part_row("u", 0, INVALID_REQUEST)]);
            assert_eq!(native_partition(&rt, &root, "u", 0).await.1, 0, "nothing was pinned");
            stop(node).await;
        })
    });
}

#[test]
fn a_null_topic_list_elects_for_every_partition_of_the_tenant() {
    lotse_sim::check_few_seeds(2, |seed| {
        Sim::new(seed).run(|rt| async move {
            let nodes = cluster(&rt, |_| Default::default()).await;
            let root = cluster_admin(&rt);
            cluster_version_is(&rt, &root, lotse_proto::cluster_version::of(0, 5)).await;
            let ga = placed_stream(&rt, &root, &nodes, "a", &[1, 2]).await;
            let gb = placed_stream(&rt, &root, &nodes, "b", &[3, 4]).await;
            keep_on(&rt, &root, "a", &[1, 2]).await;
            keep_on(&rt, &root, "b", &[3, 4]).await;
            // A stream of another tenant, which a listener of the default tenant never reaches.
            root.create_tenant("other").await.unwrap();
            let theirs = Client::new(
                rt.node("admin-other"),
                ClientConfig {
                    retry_for: Duration::from_secs(10),
                    credentials: Some(Credentials::Scram { user: "alice".into(), password: "alice-pw".into() }),
                    tenant: "other".into(),
                    ..ClientConfig::new((1..=NODES).map(|i| format!("n{i}:9000")).collect())
                },
            );
            theirs.create_stream("o", 1, 2).await.unwrap();
            keep_on(&rt, &theirs, "o", &[2, 3]).await;
            let o_last: u32 = 3;
            theirs.move_leader("o", 0, Some(u64::from(o_last))).await.unwrap();
            // Each of the tenant's partitions led by another voter than its preferred one, unpinned.
            let leader = metadata_leader(&rt, &nodes).await;
            let conn = kafka_as(&rt, "m", &format!("n{leader}:9092"), "alice", "alice-pw").await;
            let mut cid = 10;
            let fa = off_preferred(&rt, &root, &nodes, &conn, &mut cid, "a", &[1, 2], ga).await;
            let fb = off_preferred(&rt, &root, &nodes, &conn, &mut cid, "b", &[3, 4], gb).await;

            let mut alice = acl_admin(&rt, "k", "n1:9092", "alice", "alice-pw");
            // Named, the other tenant's stream is unknown here, and neither it nor its pin is touched.
            let e = alice.elect_leaders(2, 0, Some(vec![("o", vec![0])])).await.unwrap();
            assert_eq!(elected(&e), [part_row("o", 0, UNKNOWN_TOPIC_OR_PARTITION)], "{e:?}");
            let a = alice.alter_partition_reassignments(1, true, vec![("o", vec![(0, None)])]).await.unwrap();
            assert_eq!(reassigned(&a), [part_row("o", 0, UNKNOWN_TOPIC_OR_PARTITION)], "{a:?}");
            let l = alice.list_partition_reassignments(Some(vec![("o", vec![0])])).await.unwrap();
            assert_eq!(ongoing(&l), Vec::<Ongoing>::new());
            let e = alice.elect_leaders(2, 0, None).await.unwrap();
            assert_eq!(elected(&e), [part_row("a", 0, 0), part_row("b", 0, 0)], "{e:?}");
            // Each led by its preferred voter, the elections' pins then released (ADR 0160).
            led_by(&rt, &nodes, &[1, 2], ga, fa).await;
            led_by(&rt, &nodes, &[3, 4], gb, fb).await;
            pinned_to(&rt, &root, "a", 0, 0).await;
            pinned_to(&rt, &root, "b", 0, 0).await;
            // The other tenant's operator pin and placement stay; its voters may still be moving to the placement.
            let (_, pin, placed) = native_partition(&rt, &theirs, "o", 0).await;
            assert_eq!((pin, placed), (o_last, true), "the other tenant's stays");
            // With the preferred voters leading, no election is needed, and every partition is left out.
            let mut e = alice.elect_leaders(2, 0, None).await.unwrap();
            let none_needed = |e: &lotse_kafka::messages::ElectLeadersResponse| {
                e.replica_election_results.iter().all(|t| t.partition_result.is_empty())
            };
            for _ in 0..100 {
                if none_needed(&e) {
                    break;
                }
                // The metadata leader may not have heard of the hand-over yet (ADR 0151).
                rt.sleep(TICK * 10).await;
                e = alice.elect_leaders(2, 0, None).await.unwrap();
            }
            assert_eq!((e.error_code, elected(&e)), (0, Vec::new()), "{e:?}");
            // Every topic stays listed, with none of its partitions, as Kafka's controller answers.
            let topics: Vec<&str> = e.replica_election_results.iter().map(|t| t.topic.as_str()).collect();
            assert_eq!(topics, ["a", "b"], "{e:?}");
            stop_all(nodes).await;
        })
    });
}

#[test]
fn a_reassignment_places_the_partition_on_the_named_nodes_and_the_group_follows() {
    lotse_sim::check_few_seeds(2, |seed| {
        Sim::new(seed).run(|rt| async move {
            let nodes = cluster(&rt, |_| Default::default()).await;
            let root = cluster_admin(&rt);
            cluster_version_is(&rt, &root, lotse_proto::cluster_version::of(0, 5)).await;
            let g = placed_stream(&rt, &root, &nodes, "r", &[1, 2, 3]).await;
            // Released, so the planner owns it again before Kafka places it.
            root.reassign_partition("r", 0, &[]).await.unwrap();
            let leader = metadata_leader(&rt, &nodes).await;
            let other = (1..=NODES).find(|n| *n != leader).unwrap();
            let mut alice = acl_admin(&rt, "k", &format!("n{other}:9092"), "alice", "alice-pw");
            // Two replicas where it has three: refused while the factor may not change.
            let two = vec![("r", vec![(0, Some(vec![3, 4]))])];
            let a = alice.alter_partition_reassignments(1, false, two).await.unwrap();
            assert_eq!(reassigned(&a), [part_row("r", 0, INVALID_REPLICATION_FACTOR)], "{a:?}");
            // Refused with REASSIGNMENT_IN_PROGRESS while the move that placed it settles: asked again.
            let mut a = None;
            for _ in 0..300 {
                let to = vec![("r", vec![(0, Some(vec![4, 2, 3]))])];
                let got = alice.alter_partition_reassignments(1, false, to).await.unwrap();
                if reassigned(&got) != [part_row("r", 0, REASSIGNMENT_IN_PROGRESS)] {
                    a = Some(got);
                    break;
                }
                rt.sleep(TICK * 10).await;
            }
            let a = a.expect("the earlier move settles");
            assert_eq!((a.error_code, reassigned(&a)), (0, vec![part_row("r", 0, 0)]), "{a:?}");

            // The planner carries it out: the group's voters, as Metadata names them, become the named nodes, and
            // those nodes, and only they, host it.
            let mut done = false;
            for _ in 0..2000 {
                let (voters, _, placed) = native_partition(&rt, &root, "r", 0).await;
                let hosts: Vec<NodeId> =
                    nodes.iter().filter(|(_, n)| n.handle().status(g).is_some()).map(|(id, _)| *id).collect();
                let settled = alice.list_partition_reassignments(None).await.unwrap().topics.is_empty();
                if voters == [2, 3, 4] && placed && hosts == [2, 3, 4] && settled {
                    done = true;
                    break;
                }
                rt.sleep(TICK * 10).await;
            }
            assert!(done, "r moved to 2, 3 and 4: {:?}", native_partition(&rt, &root, "r", 0).await);
            let conn = kafka_as(&rt, "c", &format!("n{other}:9092"), "alice", "alice-pw").await;
            let m = metadata(&conn, 4, 12, Some(&["r"]), false).await;
            let mut replicas = topic(&m, "r").partitions[0].replica_nodes.clone();
            replicas.sort();
            assert_eq!(replicas, [2, 3, 4], "Kafka sees the new replicas, its preferred leader first");
            // Version 0 is read and answered too.
            let a = alice.alter_partition_reassignments(0, true, vec![("r", vec![(0, Some(vec![2, 3, 4]))])]).await;
            assert_eq!(reassigned(&a.unwrap()), [part_row("r", 0, 0)]);
            stop_all(nodes).await;
        })
    });
}

#[test]
fn a_null_reassignment_cancels_and_answers_85_without_one() {
    lotse_sim::check_few_seeds(2, |seed| {
        Sim::new(seed).run(|rt| async move {
            let (node, root) = acl_node(&rt).await;
            root.create_stream("c", 1, 1).await.unwrap();
            let mut alice = acl_admin(&rt, "k", KAFKA_ADDR, "alice", "alice-pw");
            let cancel = || vec![("c", vec![(0, None)])];
            let a = alice.alter_partition_reassignments(1, true, cancel()).await.unwrap();
            assert_eq!(reassigned(&a), [part_row("c", 0, NO_REASSIGNMENT_IN_PROGRESS)], "{a:?}");
            let a = alice.alter_partition_reassignments(1, true, vec![("c", vec![(0, Some(vec![1]))])]).await;
            assert_eq!(reassigned(&a.unwrap()), [part_row("c", 0, 0)]);
            assert_eq!(native_partition(&rt, &root, "c", 0).await, (vec![1], 0, true));
            let a = alice.alter_partition_reassignments(1, true, cancel()).await.unwrap();
            assert_eq!(reassigned(&a), [part_row("c", 0, 0)], "released");
            assert_eq!(native_partition(&rt, &root, "c", 0).await, (vec![1], 0, false));
            let a = alice.alter_partition_reassignments(0, true, cancel()).await.unwrap();
            assert_eq!(reassigned(&a), [part_row("c", 0, NO_REASSIGNMENT_IN_PROGRESS)], "nothing left to release");
            stop(node).await;
        })
    });
}

#[test]
fn unknown_broker_ids_answer_39_and_change_nothing() {
    lotse_sim::check_few_seeds(2, |seed| {
        Sim::new(seed).run(|rt| async move {
            let (node, root) = acl_node(&rt).await;
            root.create_stream("x", 1, 1).await.unwrap();
            let mut alice = acl_admin(&rt, "k", KAFKA_ADDR, "alice", "alice-pw");
            let partitions = vec![
                (0, Some(vec![1, 9])),
                (0, Some(vec![1, 1])),
                (0, Some(Vec::new())),
                (0, Some(vec![-1])),
                (0, Some(vec![0])),
                (3, Some(vec![1])),
            ];
            let a = alice.alter_partition_reassignments(
                1,
                true,
                vec![("x", partitions), ("nope", vec![(0, Some(vec![1]))])],
            );
            let a = a.await.unwrap();
            let expected = [
                part_row("x", 0, INVALID_REPLICA_ASSIGNMENT),
                part_row("x", 0, INVALID_REPLICA_ASSIGNMENT),
                part_row("x", 0, INVALID_REPLICA_ASSIGNMENT),
                part_row("x", 0, INVALID_REPLICA_ASSIGNMENT),
                part_row("x", 0, INVALID_REPLICA_ASSIGNMENT),
                part_row("x", 3, UNKNOWN_TOPIC_OR_PARTITION),
                part_row("nope", 0, UNKNOWN_TOPIC_OR_PARTITION),
            ];
            assert_eq!((a.error_code, reassigned(&a)), (0, expected.to_vec()), "{a:?}");
            rt.sleep(TICK * 20).await;
            assert_eq!(native_partition(&rt, &root, "x", 0).await, (vec![1], 0, false), "nothing changed");
            // Placed, it stays placed: an empty list is refused, never taken as a release.
            let a = alice.alter_partition_reassignments(1, true, vec![("x", vec![(0, Some(vec![1]))])]).await;
            assert_eq!(reassigned(&a.unwrap()), [part_row("x", 0, 0)]);
            let a = alice.alter_partition_reassignments(1, true, vec![("x", vec![(0, Some(Vec::new()))])]).await;
            assert_eq!(reassigned(&a.unwrap()), [part_row("x", 0, INVALID_REPLICA_ASSIGNMENT)]);
            rt.sleep(TICK * 20).await;
            assert_eq!(native_partition(&rt, &root, "x", 0).await, (vec![1], 0, true), "still placed");
            stop(node).await;
        })
    });
}

#[test]
fn list_shows_a_placement_in_flight_and_nothing_once_settled() {
    lotse_sim::check_few_seeds(2, |seed| {
        Sim::new(seed).run(|rt| async move {
            let nodes = cluster(&rt, |_| Default::default()).await;
            let root = cluster_admin(&rt);
            cluster_version_is(&rt, &root, lotse_proto::cluster_version::of(0, 5)).await;
            let leader = metadata_leader(&rt, &nodes).await;
            let mut others: Vec<NodeId> = (1..=NODES).filter(|n| *n != leader).collect();
            // A node to add that is not the metadata leader, cut off so the move cannot finish.
            let cut = others.pop().unwrap();
            let from: Vec<NodeId> = (1..=NODES).filter(|n| *n != cut).collect();
            placed_stream(&rt, &root, &nodes, "m", &from).await;
            keep_on(&rt, &root, "m", &from).await;
            let mut alice = acl_admin(&rt, "k", &format!("n{leader}:9092"), "alice", "alice-pw");
            let mut l = alice.list_partition_reassignments(None).await.unwrap();
            for _ in 0..1000 {
                if ongoing(&l).is_empty() {
                    break;
                }
                rt.sleep(TICK * 10).await;
                l = alice.list_partition_reassignments(None).await.unwrap();
            }
            assert_eq!((l.error_code, ongoing(&l)), (0, Vec::new()), "a settled placement is not in progress");
            assert!(native_partition(&rt, &root, "m", 0).await.2, "placed");
            // Pinned to a voter that is not the lowest: the preferred leader, which the listing names first.
            root.move_leader("m", 0, Some(from[1])).await.unwrap();
            pinned_to(&rt, &root, "m", 0, from[1] as u32).await;

            rt.net().isolate(&format!("n{cut}"));
            let to = vec![from[0] as i32, from[1] as i32, cut as i32];
            let a = alice.alter_partition_reassignments(1, true, vec![("m", vec![(0, Some(to.clone()))])]).await;
            assert_eq!(reassigned(&a.unwrap()), [part_row("m", 0, 0)]);
            let mut sorted_to = to.clone();
            sorted_to.sort();
            let mut replicas = sorted_to.clone();
            replicas.push(from[2] as i32);
            let expected = ("m".to_string(), 0, replicas, vec![cut as i32], vec![from[2] as i32]);
            // The target first, in an order of its own (the preferred leader first), then the voter to go.
            let normal = |l: &ListPartitionReassignmentsResponse| -> Vec<Ongoing> {
                ongoing(l)
                    .into_iter()
                    .map(|(t, p, mut replicas, adding, removing)| {
                        replicas[..3].sort();
                        (t, p, replicas, adding, removing)
                    })
                    .collect()
            };
            let l = alice.list_partition_reassignments(None).await.unwrap();
            assert_eq!(normal(&l), std::slice::from_ref(&expected), "{l:?}");
            assert_eq!(ongoing(&l)[0].2[0], from[1] as i32, "the preferred leader first: {l:?}");
            let l = alice.list_partition_reassignments(Some(vec![("m", vec![0])])).await.unwrap();
            assert_eq!(normal(&l), [expected], "asked for by name");
            let l = alice.list_partition_reassignments(Some(vec![("m", vec![1]), ("nope", vec![0])])).await.unwrap();
            assert_eq!(ongoing(&l), Vec::<Ongoing>::new(), "only what was asked for");
            // A placement while it moves is refused.
            let again = vec![("m", vec![(0, Some(to.clone()))])];
            let a = alice.alter_partition_reassignments(1, true, again).await.unwrap();
            assert_eq!(reassigned(&a), [part_row("m", 0, REASSIGNMENT_IN_PROGRESS)], "{a:?}");

            rt.net().heal();
            let mut settled = false;
            for _ in 0..2000 {
                if ongoing(&alice.list_partition_reassignments(None).await.unwrap()).is_empty() {
                    settled = true;
                    break;
                }
                rt.sleep(TICK * 10).await;
            }
            assert!(settled, "the move settles once the node is back");
            let (voters, _, placed) = native_partition(&rt, &root, "m", 0).await;
            assert_eq!((voters, placed), (sorted_to.iter().map(|n| *n as u32).collect::<Vec<_>>(), true));
            stop_all(nodes).await;
        })
    });
}

#[test]
fn non_admins_get_31() {
    lotse_sim::check_few_seeds(2, |seed| {
        Sim::new(seed).run(|rt| async move {
            let (node, root) = acl_node(&rt).await;
            let tenant = lotse_server::DEFAULT_TENANT;
            root.create_stream("s", 1, 1).await.unwrap();
            root.alter_role_bindings(
                vec![
                    user_binding("carol", role::TENANT_ADMIN, tenant),
                    user_binding("dave", role::CLUSTER_VIEWER, tenant),
                ],
                Vec::new(),
            )
            .await
            .unwrap();
            // An ACL never makes an admin: bob may do everything on the Cluster by ACL, and still may not.
            let mut alice = acl_admin(&rt, "k", KAFKA_ADDR, "alice", "alice-pw");
            let all = creation(k::CLUSTER, "kafka-cluster", k::LITERAL, "User:bob", k::ALL, k::ALLOW);
            assert_eq!(codes(&alice.create_acls(3, vec![all]).await.unwrap()), [0]);
            rt.sleep(TICK * 20).await;
            for (user, password) in [("bob", "bob-pw"), ("carol", "carol-pw"), ("dave", "dave-pw")] {
                let mut them = acl_admin(&rt, user, KAFKA_ADDR, user, password);
                let e = them.elect_leaders(2, 0, Some(vec![("s", vec![0]), ("nope", vec![0])])).await.unwrap();
                let rows =
                    [part_row("s", 0, CLUSTER_AUTHORIZATION_FAILED), part_row("nope", 0, CLUSTER_AUTHORIZATION_FAILED)];
                assert_eq!((e.error_code, elected(&e)), (CLUSTER_AUTHORIZATION_FAILED, rows.to_vec()), "{user}");
                let e = them.elect_leaders(2, 0, None).await.unwrap();
                assert_eq!((e.error_code, elected(&e)), (CLUSTER_AUTHORIZATION_FAILED, Vec::new()), "{user}, all");
                let a = them.alter_partition_reassignments(1, true, vec![("s", vec![(0, Some(vec![1])), (0, None)])]);
                let a = a.await.unwrap();
                let rows =
                    [part_row("s", 0, CLUSTER_AUTHORIZATION_FAILED), part_row("s", 0, CLUSTER_AUTHORIZATION_FAILED)];
                assert_eq!((a.error_code, reassigned(&a)), (CLUSTER_AUTHORIZATION_FAILED, rows.to_vec()), "{user}");
                // Listing reads the cluster's placement, as DescribeNodes: a cluster viewer may, the others not.
                let l = them.list_partition_reassignments(None).await.unwrap();
                let code = if user == "dave" { 0 } else { CLUSTER_AUTHORIZATION_FAILED };
                assert_eq!((l.error_code, ongoing(&l)), (code, Vec::new()), "{user} lists: {l:?}");
                let named = them.list_partition_reassignments(Some(vec![("s", vec![0])])).await.unwrap();
                assert_eq!(named.error_code, code, "{user} lists by name");
            }
            assert_eq!(native_partition(&rt, &root, "s", 0).await, (vec![1], 0, false), "nothing changed");

            let has = |log: &[lotse_proto::AuditRecord], who: &str, action: &str| {
                log.iter().any(|r| r.kind == "denied" && r.principal == who && r.action == action && r.tenant == tenant)
            };
            let wanted = |log: &[lotse_proto::AuditRecord]| {
                ["user:bob", "user:carol", "user:dave"]
                    .iter()
                    .all(|who| has(log, who, "MoveLeader") && has(log, who, "ReassignPartition"))
                    && has(log, "user:bob", "DescribeNodes")
                    && has(log, "user:carol", "DescribeNodes")
                    && !has(log, "user:dave", "DescribeNodes")
            };
            let mut log = Vec::new();
            for _ in 0..300 {
                log = audit_log(&root).await;
                if wanted(&log) {
                    break;
                }
                rt.sleep(TICK * 10).await;
            }
            assert!(wanted(&log), "the refusals are recorded: {log:?}");
            stop(node).await;
        })
    });
}

#[test]
fn below_0_5_only_the_metadata_leader_takes_an_election() {
    use lotse_proto::cluster_version::of;
    lotse_sim::check_few_seeds(2, |seed| {
        Sim::new(seed).run(|rt| async move {
            let old = lotse_server::version::Versions { release: "0.4.2".into(), oldest: of(0, 3), newest: of(0, 4) };
            let nodes = cluster(&rt, |_| old.clone()).await;
            let root = cluster_admin(&rt);
            cluster_version_is(&rt, &root, of(0, 4)).await;
            let g = placed_stream(&rt, &root, &nodes, "v", &[2, 3]).await;
            keep_on(&rt, &root, "v", &[2, 3]).await;
            let leader = metadata_leader(&rt, &nodes).await;
            let conn = kafka_as(&rt, "m", &format!("n{leader}:9092"), "alice", "alice-pw").await;
            let mut cid = 10;
            let preferred = off_preferred(&rt, &root, &nodes, &conn, &mut cid, "v", &[2, 3], g).await;
            let other = (1..=NODES).find(|n| *n != leader).unwrap();
            // No new format is written: the leader's own listener takes both, another node forwards nothing.
            let mut far = acl_admin(&rt, "kf", &format!("n{other}:9092"), "alice", "alice-pw");
            let e = far.elect_leaders(2, 0, Some(vec![("v", vec![0])])).await.unwrap();
            assert_eq!(elected(&e), [part_row("v", 0, LEADER_NOT_AVAILABLE)], "{e:?}");
            let a = far.alter_partition_reassignments(1, true, vec![("v", vec![(0, None)])]).await.unwrap();
            assert_eq!(reassigned(&a), [part_row("v", 0, LEADER_NOT_AVAILABLE)]);
            let mut near = acl_admin(&rt, "kn", &format!("n{leader}:9092"), "alice", "alice-pw");
            let e = near.elect_leaders(2, 0, Some(vec![("v", vec![0])])).await.unwrap();
            assert_eq!(elected(&e), [part_row("v", 0, 0)], "{e:?}");
            pinned_to(&rt, &root, "v", 0, preferred as u32).await;
            // With 0.4 in force the pin is written as 0.4 writes it: it stays once its voter leads (ADR 0160).
            led_by(&rt, &nodes, &[2, 3], g, preferred).await;
            rt.sleep(TICK * 300).await;
            assert_eq!(native_partition(&rt, &root, "v", 0).await.1, preferred as u32, "still pinned at 0.4");
            // And the record is 0.4's pin: nothing in the audit log marks it to go.
            let mut log = Vec::new();
            for _ in 0..300 {
                log = audit_log(&root).await;
                if log.iter().any(|r| r.action == "pin_leader" && r.after.contains(&format!("\"node\":{preferred}"))) {
                    break;
                }
                rt.sleep(TICK * 10).await;
            }
            let pins: Vec<_> = log.iter().filter(|r| r.action == "pin_leader").collect();
            assert!(pins.iter().any(|r| r.after.contains(&format!("\"node\":{preferred}"))), "{pins:?}");
            assert!(pins.iter().all(|r| !r.after.contains("releases")), "{pins:?}");
            let a = near.alter_partition_reassignments(1, true, vec![("v", vec![(0, None)])]).await.unwrap();
            assert_eq!(reassigned(&a), [part_row("v", 0, 0)], "{a:?}");
            let mut placed = true;
            for _ in 0..300 {
                placed = native_partition(&rt, &root, "v", 0).await.2;
                if !placed {
                    break;
                }
                rt.sleep(TICK * 10).await;
            }
            assert!(!placed, "released");
            stop_all(nodes).await;
        })
    });
}

/// ADR 0160: a preferred election is answered by what its pin does once it applied. A placement ahead of it in the
/// log that moves the partition off its first voter leaves the pin without effect, and the election is refused,
/// not answered success.
#[test]
fn an_election_behind_a_placement_that_moves_its_voter_off_answers_80() {
    lotse_sim::check_few_seeds(2, |seed| {
        Sim::new(seed).run(|rt| async move {
            use lotse_kafka::messages::alter_partition_reassignments_request::{
                ReassignablePartition, ReassignableTopic,
            };
            use lotse_kafka::messages::elect_leaders_request::TopicPartitions;
            use lotse_kafka::messages::{AlterPartitionReassignmentsRequest, ElectLeadersRequest};
            let nodes = cluster(&rt, |_| Default::default()).await;
            let root = cluster_admin(&rt);
            cluster_version_is(&rt, &root, lotse_proto::cluster_version::of(0, 5)).await;
            let g = placed_stream(&rt, &root, &nodes, "z", &[1, 2]).await;
            keep_on(&rt, &root, "z", &[1, 2]).await;
            let leader = metadata_leader(&rt, &nodes).await;
            let addr = format!("n{leader}:9092");
            let mut alice = acl_admin(&rt, "k", &addr, "alice", "alice-pw");
            for _ in 0..1000 {
                if ongoing(&alice.list_partition_reassignments(None).await.unwrap()).is_empty() {
                    break;
                }
                rt.sleep(TICK * 10).await;
            }
            let conn = kafka_as(&rt, "a", &addr, "alice", "alice-pw").await;
            let mut cid = 100;
            // Led by the voter it does not prefer, so the election writes a pin.
            off_preferred(&rt, &root, &nodes, &conn, &mut cid, "z", &[1, 2], g).await;
            let place = AlterPartitionReassignmentsRequest {
                topics: vec![ReassignableTopic {
                    name: "z".into(),
                    partitions: vec![ReassignablePartition {
                        partition_index: 0,
                        replicas: Some(vec![3, 4]),
                        ..Default::default()
                    }],
                    ..Default::default()
                }],
                ..Default::default()
            };
            let elect = ElectLeadersRequest {
                election_type: 0,
                topic_partitions: Some(vec![TopicPartitions {
                    topic: "z".into(),
                    partitions: vec![0],
                    ..Default::default()
                }]),
                ..Default::default()
            };
            // Both sent while the metadata leader hears no other node, so neither can commit: the election is
            // judged before the placement applied, whatever round each request arrives in, and its pin to the
            // first voter applies after the placement in the log. The cut is shorter than an election timeout, so
            // the leader stays.
            let others: Vec<String> = (1..=NODES).filter(|n| *n != leader).map(|n| format!("n{n}")).collect();
            for other in &others {
                rt.net().block(&format!("n{leader}"), other);
            }
            send(&conn, AlterPartitionReassignmentsRequest::API_KEY, 1, 7, 0, &place).await;
            send(&conn, ElectLeadersRequest::API_KEY, 2, 8, 2, &elect).await;
            rt.sleep(TICK * 3).await;
            rt.net().heal();
            let a: AlterPartitionReassignmentsResponse = answer(&conn, 7, 1, true).await;
            let e: ElectLeadersResponse = answer(&conn, 8, 2, true).await;
            assert_eq!(reassigned(&a), [part_row("z", 0, 0)], "{a:?}");
            assert_eq!(elected(&e), [part_row("z", 0, PREFERRED_LEADER_NOT_AVAILABLE)], "{e:?}");
            stop_all(nodes).await;
        })
    });
}

/// ADR 0160: a placement is answered by what it did once it applied: a delete of the stream ahead of it in the log
/// leaves it without effect, and it is answered as for an unknown partition, not success.
#[test]
fn a_placement_behind_a_delete_answers_3() {
    lotse_sim::check_few_seeds(2, |seed| {
        Sim::new(seed).run(|rt| async move {
            use lotse_kafka::messages::alter_partition_reassignments_request::{
                ReassignablePartition, ReassignableTopic,
            };
            use lotse_kafka::messages::{AlterPartitionReassignmentsRequest, DeleteTopicsResponse};
            // Several nodes, so the delete takes a round trip to commit and the placement is judged before it applied.
            let nodes = cluster(&rt, |_| Default::default()).await;
            let root = cluster_admin(&rt);
            cluster_version_is(&rt, &root, lotse_proto::cluster_version::of(0, 5)).await;
            placed_stream(&rt, &root, &nodes, "d", &[1, 2]).await;
            keep_on(&rt, &root, "d", &[1, 2]).await;
            let leader = metadata_leader(&rt, &nodes).await;
            let mut alice = acl_admin(&rt, "k", &format!("n{leader}:9092"), "alice", "alice-pw");
            for _ in 0..1000 {
                if ongoing(&alice.list_partition_reassignments(None).await.unwrap()).is_empty() {
                    break;
                }
                rt.sleep(TICK * 10).await;
            }
            let conn = kafka_as(&rt, "a", &format!("n{leader}:9092"), "alice", "alice-pw").await;
            let delete =
                DeleteTopicsRequest { topic_names: vec!["d".into()], timeout_ms: 30_000, ..Default::default() };
            let place = AlterPartitionReassignmentsRequest {
                topics: vec![ReassignableTopic {
                    name: "d".into(),
                    partitions: vec![ReassignablePartition {
                        partition_index: 0,
                        replicas: Some(vec![3, 4]),
                        ..Default::default()
                    }],
                    ..Default::default()
                }],
                ..Default::default()
            };
            // Both sent before either is answered: the node judges both in one round, before the delete applied.
            send(&conn, 20, 5, 6, 4, &delete).await;
            send(&conn, AlterPartitionReassignmentsRequest::API_KEY, 1, 7, 0, &place).await;
            let d: DeleteTopicsResponse = answer(&conn, 6, 5, true).await;
            let a: AlterPartitionReassignmentsResponse = answer(&conn, 7, 1, true).await;
            assert_eq!(d.responses[0].error_code, 0, "{d:?}");
            assert_eq!(reassigned(&a), [part_row("d", 0, UNKNOWN_TOPIC_OR_PARTITION)], "{a:?}");
            stop_all(nodes).await;
        })
    });
}

/// ADR 0160: a move the planner makes of a partition no one placed is no reassignment in progress.
#[test]
fn list_leaves_out_a_move_no_one_placed() {
    lotse_sim::check_few_seeds(2, |seed| {
        Sim::new(seed).run(|rt| async move {
            let nodes = cluster(&rt, |_| Default::default()).await;
            let root = cluster_admin(&rt);
            cluster_version_is(&rt, &root, lotse_proto::cluster_version::of(0, 5)).await;
            let leader = metadata_leader(&rt, &nodes).await;
            let cut = (1..=NODES).rev().find(|n| *n != leader).unwrap();
            let from: Vec<NodeId> = (1..=NODES).filter(|n| *n != cut).collect();
            placed_stream(&rt, &root, &nodes, "n", &from).await;
            keep_on(&rt, &root, "n", &from).await;
            let mut alice = acl_admin(&rt, "k", &format!("n{leader}:9092"), "alice", "alice-pw");
            for _ in 0..1000 {
                if ongoing(&alice.list_partition_reassignments(None).await.unwrap()).is_empty() {
                    break;
                }
                rt.sleep(TICK * 10).await;
            }
            rt.net().isolate(&format!("n{cut}"));
            let to = vec![from[0] as i32, from[1] as i32, cut as i32];
            let a = alice.alter_partition_reassignments(1, true, vec![("n", vec![(0, Some(to))])]).await.unwrap();
            assert_eq!(reassigned(&a), [part_row("n", 0, 0)]);
            assert_eq!(ongoing(&alice.list_partition_reassignments(None).await.unwrap()).len(), 1, "in flight");
            // Released while it moves: the move goes on, and it is the planner's now, not a reassignment.
            let a = alice.alter_partition_reassignments(1, true, vec![("n", vec![(0, None)])]).await.unwrap();
            assert_eq!(reassigned(&a), [part_row("n", 0, 0)]);
            let l = alice.list_partition_reassignments(None).await.unwrap();
            assert_eq!(ongoing(&l), Vec::<Ongoing>::new(), "{l:?}");
            rt.net().heal();
            stop_all(nodes).await;
        })
    });
}

/// ADR 0160: a topic the principal may not see is unknown to it, whatever its role, and the attempt is audited.
#[test]
fn a_topic_hidden_by_a_deny_is_unknown_to_an_admin() {
    lotse_sim::check_few_seeds(2, |seed| {
        Sim::new(seed).run(|rt| async move {
            let (node, root) = acl_node(&rt).await;
            root.create_stream("h", 1, 1).await.unwrap();
            let mut alice = acl_admin(&rt, "k", KAFKA_ADDR, "alice", "alice-pw");
            let deny = creation(k::TOPIC, "h", k::LITERAL, "User:alice", k::DESCRIBE, k::DENY);
            assert_eq!(codes(&alice.create_acls(3, vec![deny]).await.unwrap()), [0]);
            rt.sleep(TICK * 20).await;
            let e = alice.elect_leaders(2, 0, Some(vec![("h", vec![0])])).await.unwrap();
            assert_eq!(elected(&e), [part_row("h", 0, UNKNOWN_TOPIC_OR_PARTITION)], "{e:?}");
            let a = alice.alter_partition_reassignments(1, true, vec![("h", vec![(0, Some(vec![1]))])]).await.unwrap();
            assert_eq!(reassigned(&a), [part_row("h", 0, UNKNOWN_TOPIC_OR_PARTITION)], "{a:?}");
            let e = alice.elect_leaders(2, 0, None).await.unwrap();
            assert_eq!(elected(&e), Vec::new(), "not among every partition either");
            let wanted = |log: &[lotse_proto::AuditRecord]| {
                ["MoveLeader", "ReassignPartition"].iter().all(|action| {
                    log.iter().any(|r| r.kind == "denied" && r.principal == "user:alice" && r.action == *action)
                })
            };
            let mut log = Vec::new();
            for _ in 0..300 {
                log = audit_log(&root).await;
                if wanted(&log) {
                    break;
                }
                rt.sleep(TICK * 10).await;
            }
            assert!(wanted(&log), "the attempts are recorded: {log:?}");
            stop(node).await;
        })
    });
}

/// ADR 0160: a cluster viewer reads the reassignments in progress, as it reads the cluster's nodes.
#[test]
fn a_cluster_viewer_lists_reassignments() {
    lotse_sim::check_few_seeds(2, |seed| {
        Sim::new(seed).run(|rt| async move {
            let nodes = cluster(&rt, |_| Default::default()).await;
            let root = cluster_admin(&rt);
            cluster_version_is(&rt, &root, lotse_proto::cluster_version::of(0, 5)).await;
            let tenant = lotse_server::DEFAULT_TENANT;
            root.alter_role_bindings(vec![user_binding("dave", role::CLUSTER_VIEWER, tenant)], Vec::new())
                .await
                .unwrap();
            let leader = metadata_leader(&rt, &nodes).await;
            let cut = (1..=NODES).rev().find(|n| *n != leader).unwrap();
            let from: Vec<NodeId> = (1..=NODES).filter(|n| *n != cut).collect();
            placed_stream(&rt, &root, &nodes, "w", &from).await;
            keep_on(&rt, &root, "w", &from).await;
            let addr = format!("n{leader}:9092");
            let mut alice = acl_admin(&rt, "k", &addr, "alice", "alice-pw");
            for _ in 0..1000 {
                if ongoing(&alice.list_partition_reassignments(None).await.unwrap()).is_empty() {
                    break;
                }
                rt.sleep(TICK * 10).await;
            }
            rt.net().isolate(&format!("n{cut}"));
            let to = vec![from[0] as i32, from[1] as i32, cut as i32];
            let a = alice.alter_partition_reassignments(1, true, vec![("w", vec![(0, Some(to))])]).await.unwrap();
            assert_eq!(reassigned(&a), [part_row("w", 0, 0)]);
            let mut dave = acl_admin(&rt, "d", &addr, "dave", "dave-pw");
            let l = dave.list_partition_reassignments(None).await.unwrap();
            let listed: Vec<(String, i32)> = ongoing(&l).into_iter().map(|o| (o.0, o.1)).collect();
            assert_eq!((l.error_code, listed), (0, vec![("w".to_string(), 0)]), "{l:?}");
            rt.net().heal();
            stop_all(nodes).await;
        })
    });
}

// Kafka's `DeleteRecords` (ADR 0161): a logical log start per partition, written as a log-start batch every replica
// applies.

use lotse_kafka::messages::delete_records_request::{DeleteRecordsPartition, DeleteRecordsTopic};
use lotse_kafka::messages::delete_records_response::DeleteRecordsPartitionResult;
use lotse_kafka::messages::{DeleteRecordsRequest, DeleteRecordsResponse};

/// Kafka's `DeleteRecords` at `version` of partition `partition` of `topic` below `offset`, on `conn`; the
/// partition's answer.
async fn delete_records(
    conn: &SimConn,
    correlation_id: i32,
    version: i16,
    topic: &str,
    partition: i32,
    offset: i64,
) -> DeleteRecordsPartitionResult {
    let req = DeleteRecordsRequest {
        topics: vec![DeleteRecordsTopic {
            name: topic.into(),
            partitions: vec![DeleteRecordsPartition { partition_index: partition, offset, ..Default::default() }],
            ..Default::default()
        }],
        timeout_ms: 5_000,
        ..Default::default()
    };
    send(conn, 21, version, correlation_id, 2, &req).await;
    let r: DeleteRecordsResponse = answer(conn, correlation_id, version, version >= 2).await;
    assert_eq!(r.topics.len(), 1, "{r:?}");
    assert_eq!((r.topics[0].name.as_str(), r.topics[0].partitions.len()), (topic, 1), "{r:?}");
    r.topics[0].partitions[0].clone()
}

/// `orders` (one partition) on one node at cluster version 0.5 with ten one-record batches `v0` to `v9` written
/// at 1,000 to 1,009 ms, a native admin and a Kafka connection as alice; the offset of each record, one after the
/// other (the leader's own first entry comes before them).
async fn ten_orders(rt: &SimRuntime) -> (Node<SimRuntime>, Client<SimRuntime>, SimConn, Vec<i64>) {
    let (node, root) = with_orders_at_0_5(rt).await;
    let mut at = Vec::new();
    for i in 0..10 {
        let o = root.produce("orders", 0, native_batch(&[(1_000 + i, None, format!("v{i}").as_bytes())])).await;
        at.push(o.unwrap() as i64);
    }
    assert!(at.windows(2).all(|w| w[1] == w[0] + 1), "one after the other: {at:?}");
    let conn = kafka_as(rt, "c1", KAFKA_ADDR, "alice", "alice-pw").await;
    (node, root, conn, at)
}

/// The earliest offset Kafka's `ListOffsets` answers for partition 0 of `topic`.
async fn earliest(conn: &SimConn, correlation_id: i32, topic: &str) -> i64 {
    let got = offsets(&list_offsets(conn, correlation_id, 7, &list_offsets_of(topic, -1, &[-2])).await);
    assert_eq!(got[0].0, 0, "{got:?}");
    got[0].1
}

#[test]
fn delete_records_is_in_the_api_versions_table() {
    let table = lotse_kafka::frame::api_versions_table();
    let range = |key: i16| table.iter().find(|a| a.api_key == key).map(|a| (a.min_version, a.max_version));
    assert_eq!(range(21), Some((0, 2)), "DeleteRecords");
}

#[test]
fn delete_records_answers_the_new_low_watermark() {
    lotse_sim::check_few_seeds(2, |seed| {
        Sim::new(seed).run(|rt| async move {
            let (node, root, conn, at) = ten_orders(&rt).await;
            // Every version, each further than the last.
            for (i, version) in (0..=2).enumerate() {
                let to = at[2 + 2 * i];
                let d = delete_records(&conn, 10 + i as i32, version, "orders", 0, to).await;
                assert_eq!((d.error_code, d.low_watermark), (0, to), "version {version}: {d:?}");
            }
            // Below the start: nothing written, the start answered, as Kafka's leader leaves a start that is
            // further.
            let d = delete_records(&conn, 20, 2, "orders", 0, at[3]).await;
            assert_eq!((d.error_code, d.low_watermark), (0, at[6]), "{d:?}");
            // The native client says the same.
            assert_eq!(root.delete_records("orders", 0, Some(at[1] as u64)).await.unwrap(), at[6] as u64);
            assert_eq!(root.delete_records("orders", 0, Some(at[7] as u64)).await.unwrap(), at[7] as u64);
            // A partition the topic lacks, a topic that is not there.
            assert_eq!(delete_records(&conn, 21, 2, "orders", 1, at[8]).await.error_code, UNKNOWN_TOPIC_OR_PARTITION);
            assert_eq!(delete_records(&conn, 22, 2, "missing", 0, at[8]).await.error_code, UNKNOWN_TOPIC_OR_PARTITION);
            // An offset below −1.
            let d = delete_records(&conn, 23, 2, "orders", 0, -2).await;
            assert_eq!((d.error_code, d.low_watermark), (OFFSET_OUT_OF_RANGE, -1));
            stop(node).await;
        })
    });
}

#[test]
fn a_fetch_below_the_log_start_answers_1() {
    lotse_sim::check_few_seeds(2, |seed| {
        Sim::new(seed).run(|rt| async move {
            let (node, root, conn, at) = ten_orders(&rt).await;
            assert_eq!(delete_records(&conn, 10, 2, "orders", 0, at[4]).await.error_code, 0);
            let below = fetched(&kafka_fetch(&conn, 11, 12, &fetch_of("orders", 0, at[3], 1 << 20)).await).clone();
            assert_eq!((below.error_code, below.log_start_offset), (OFFSET_OUT_OF_RANGE, at[4]), "{below:?}");
            let from = fetched(&kafka_fetch(&conn, 12, 12, &fetch_of("orders", 0, at[4], 1 << 20)).await).clone();
            // The log-start batch takes an offset of its own after v9: an empty batch to a Kafka consumer.
            assert_eq!(
                (from.error_code, from.log_start_offset, from.high_watermark),
                (0, at[4], at[9] + 2),
                "{from:?}"
            );
            let batches = kafka_batches(from.records.as_deref().unwrap_or_default());
            assert_eq!(batches.first().map(|b| b.base_offset), Some(at[4]), "the records from the start on");
            // A native reader too.
            match root.fetch("orders", 0, 0, Duration::ZERO).await {
                Err(lotse_client::ClientError::OffsetOutOfRange { log_start, .. }) => {
                    assert_eq!(log_start, at[4] as u64)
                }
                other => panic!("a native fetch below the start: {other:?}"),
            }
            stop(node).await;
        })
    });
}

#[test]
fn list_offsets_earliest_is_the_log_start() {
    lotse_sim::check_few_seeds(2, |seed| {
        Sim::new(seed).run(|rt| async move {
            let (node, root, conn, at) = ten_orders(&rt).await;
            assert_eq!(earliest(&conn, 10, "orders").await, 0);
            assert_eq!(delete_records(&conn, 11, 2, "orders", 0, at[5]).await.error_code, 0);
            assert_eq!(earliest(&conn, 12, "orders").await, at[5]);
            assert_eq!(root.list_offset("orders", 0, lotse_client::OffsetAt::Earliest).await.unwrap(), at[5] as u64);
            // A time below the start finds the first record at or after it that is still there.
            let got = offsets(&list_offsets(&conn, 13, 7, &list_offsets_of("orders", -1, &[1_000, -3])).await);
            assert_eq!((got[0].0, got[0].1, got[0].2), (0, at[5], 1_005), "{got:?}");
            assert_eq!((got[1].0, got[1].1), (0, at[9]), "the newest timestamp is still there: {got:?}");
            stop(node).await;
        })
    });
}

#[test]
fn a_delete_beyond_the_high_watermark_answers_1_and_deletes_nothing() {
    lotse_sim::check_few_seeds(2, |seed| {
        Sim::new(seed).run(|rt| async move {
            let (node, root, conn, at) = ten_orders(&rt).await;
            let group = *node.handle().statuses().keys().filter(|g| **g > AUDIT).max().expect("the stream's group");
            let before = node.handle().status(group).unwrap();
            let beyond = at[9] + 2;
            let d = delete_records(&conn, 10, 2, "orders", 0, beyond).await;
            assert_eq!((d.error_code, d.low_watermark), (OFFSET_OUT_OF_RANGE, -1), "{d:?}");
            rt.sleep(TICK * 20).await;
            let after = node.handle().status(group).unwrap();
            assert_eq!((after.commit, after.applied), (before.commit, before.applied), "nothing was written");
            assert_eq!(earliest(&conn, 11, "orders").await, 0);
            let refused = root.delete_records("orders", 0, Some(beyond as u64)).await;
            assert!(
                matches!(
                    refused,
                    Err(lotse_client::ClientError::Broker { code: lotse_proto::ErrorCode::OFFSET_OUT_OF_RANGE, .. })
                ),
                "{refused:?}"
            );
            stop(node).await;
        })
    });
}

#[test]
fn delete_minus_one_deletes_everything_readable() {
    lotse_sim::check_few_seeds(2, |seed| {
        Sim::new(seed).run(|rt| async move {
            let (node, _root, conn, at) = ten_orders(&rt).await;
            let end = at[9] + 1;
            let d = delete_records(&conn, 10, 2, "orders", 0, -1).await;
            assert_eq!((d.error_code, d.low_watermark), (0, end), "{d:?}");
            assert_eq!(earliest(&conn, 11, "orders").await, end);
            let from = fetched(&kafka_fetch(&conn, 12, 12, &fetch_of("orders", 0, end, 1 << 20)).await).clone();
            assert_eq!((from.error_code, from.log_start_offset), (0, end), "{from:?}");
            // What is left is the log-start batch itself, which holds no record for a consumer.
            let left = kafka_batches(from.records.as_deref().unwrap_or_default());
            assert!(left.iter().all(|b| b.records.is_empty()), "nothing left to read: {left:?}");
            stop(node).await;
        })
    });
}

#[test]
fn a_compacted_streams_log_start_is_honoured() {
    lotse_sim::check_few_seeds(2, |seed| {
        Sim::new(seed).run(|rt| async move {
            let (node, root) = with_orders_at_0_5(&rt).await;
            root.create_stream_with("both", 1, 1, &[("cleanup.policy", "compact,delete")]).await.unwrap();
            root.create_stream_with("keys", 1, 1, &[("cleanup.policy", "compact")]).await.unwrap();
            rt.sleep(TICK * 20).await;
            let mut at = Vec::new();
            for name in ["both", "keys"] {
                for i in 0..6 {
                    let key = format!("k{}", i % 2);
                    let b = native_batch(&[(1_000 + i, Some(key.as_bytes()), format!("{name}{i}").as_bytes())]);
                    let o = root.produce(name, 0, b).await.unwrap() as i64;
                    if name == "both" {
                        at.push(o);
                    }
                }
            }
            let conn = kafka_as(&rt, "c1", KAFKA_ADDR, "alice", "alice-pw").await;
            // compact,delete deletes by offset too; compact alone keeps by key, as Kafka refuses it.
            assert_eq!(delete_records(&conn, 10, 2, "both", 0, at[3]).await.error_code, 0);
            let d = delete_records(&conn, 11, 2, "keys", 0, 1).await;
            assert_eq!((d.error_code, d.low_watermark), (POLICY_VIOLATION, -1), "{d:?}");
            assert_eq!(earliest(&conn, 12, "keys").await, 0);
            let below = fetched(&kafka_fetch(&conn, 13, 12, &fetch_of("both", 0, at[2], 1 << 20)).await).clone();
            assert_eq!((below.error_code, below.log_start_offset), (OFFSET_OUT_OF_RANGE, at[3]));
            let from = fetched(&kafka_fetch(&conn, 14, 12, &fetch_of("both", 0, at[3], 1 << 20)).await).clone();
            let values: Vec<String> = kafka_batches(from.records.as_deref().unwrap_or_default())
                .iter()
                .flat_map(|b| b.records.iter().map(|r| String::from_utf8(r.value.clone().unwrap()).unwrap()))
                .collect();
            assert_eq!(values, ["both3", "both4", "both5"]);
            stop(node).await;
        })
    });
}

#[test]
fn read_committed_fetches_are_unchanged_by_a_log_start() {
    lotse_sim::check_few_seeds(2, |seed| {
        Sim::new(seed).run(|rt| async move {
            let (node, _root) = with_orders_at_0_5(&rt).await;
            let mut plain = kafka_client(&rt, "c1");
            plain.produce("orders", 0, &[Bytes::from_static(b"a")]).await.unwrap();
            let mut p = txn_producer(&rt, "p1", "tx", 1).await;
            let t1 = p.produce("orders", 0, &[Bytes::from_static(b"t1")]).await.unwrap();
            p.commit().await.unwrap();
            p.produce("orders", 0, &[Bytes::from_static(b"t2")]).await.unwrap();
            p.abort().await.unwrap();
            let b = plain.produce("orders", 0, &[Bytes::from_static(b"b")]).await.unwrap();
            let mut reader = kafka_client(&rt, "c2");
            let whole = reader.fetch_committed_raw("orders", 0, t1).await.unwrap();
            assert_eq!(kafka_values(&reader.fetch_committed("orders", 0, 0).await.unwrap()), ["a", "t1", "b"]);
            let conn = kafka_as(&rt, "c3", KAFKA_ADDR, "alice", "alice-pw").await;
            assert_eq!(delete_records(&conn, 10, 2, "orders", 0, t1).await.error_code, 0);
            // From the start on: the same records and aborted transactions as before the delete, the bounds one
            // further for the log-start batch.
            let after = reader.fetch_committed_raw("orders", 0, t1).await.unwrap();
            assert_eq!(kafka_values(&reader.fetch_committed("orders", 0, t1).await.unwrap()), ["t1", "b"]);
            assert_eq!(
                (after.last_stable_offset, after.high_watermark, after.aborted_transactions.clone()),
                (whole.last_stable_offset + 1, whole.high_watermark + 1, whole.aborted_transactions.clone())
            );
            assert_eq!(after.log_start_offset, t1);
            assert!(after.high_watermark > b);
            stop(node).await;
        })
    });
}

/// Kafka's `UnifiedLog.updateFirstUnstableOffset` raises the first unstable offset to the log start: a delete up to
/// the high watermark behind an open transaction leaves the last stable offset at the new start, not below it, and
/// every reader says so alike.
#[test]
fn the_last_stable_offset_never_falls_below_the_log_start() {
    lotse_sim::check_few_seeds(2, |seed| {
        Sim::new(seed).run(|rt| async move {
            let (node, root) = with_orders_at_0_5(&rt).await;
            let mut plain = kafka_client(&rt, "c1");
            plain.produce("orders", 0, &[Bytes::from_static(b"a")]).await.unwrap();
            let mut p = txn_producer(&rt, "p1", "tx", 1).await;
            let open = p.produce("orders", 0, &[Bytes::from_static(b"open")]).await.unwrap();
            plain.produce("orders", 0, &[Bytes::from_static(b"b")]).await.unwrap();
            let mut reader = kafka_client(&rt, "c2");
            let before = reader.fetch_committed_raw("orders", 0, 0).await.unwrap();
            assert_eq!(before.last_stable_offset, open, "the open transaction holds it back");
            let conn = kafka_as(&rt, "c3", KAFKA_ADDR, "alice", "alice-pw").await;
            let d = delete_records(&conn, 10, 2, "orders", 0, -1).await;
            assert_eq!(d.error_code, 0, "{d:?}");
            let start = d.low_watermark;
            assert!(start > open, "{d:?}");
            let after = reader.fetch_committed_raw("orders", 0, start).await.unwrap();
            assert_eq!((after.log_start_offset, after.last_stable_offset), (start, start), "{after:?}");
            // ListOffsets read_committed agrees, Kafka's and the native one.
            let mut req = list_offsets_of("orders", -1, &[-1, -2]);
            req.isolation_level = 1;
            let got = offsets(&list_offsets(&conn, 11, 7, &req).await);
            assert_eq!((got[0].0, got[0].1, got[1].0, got[1].1), (0, start, 0, start), "{got:?}");
            let latest = root.list_offset("orders", 0, lotse_client::OffsetAt::Latest).await.unwrap();
            assert_eq!(latest, start as u64);
            // The commit lets it go on once its marker is written.
            p.commit().await.unwrap();
            rt.sleep(TICK * 50).await;
            let done = reader.fetch_committed_raw("orders", 0, start).await.unwrap();
            assert!(done.last_stable_offset > start, "{done:?}");
            assert_eq!(done.last_stable_offset, done.high_watermark, "{done:?}");
            stop(node).await;
        })
    });
}

#[test]
fn delete_records_is_refused_with_35_while_0_4_is_in_force() {
    lotse_sim::check_few_seeds(2, |seed| {
        Sim::new(seed).run(|rt| async move {
            use lotse_proto::cluster_version::of;
            let host = rt.node("n1").with_identity(Some(PeerIdentity::Node(1)));
            let old = lotse_server::version::Versions { release: "0.4.2".into(), oldest: of(0, 3), newest: of(0, 4) };
            let node = node_at(&rt, &host, old).await;
            let root = native(&rt, "admin", "alice", "alice-pw", lotse_server::DEFAULT_TENANT);
            cluster_version_is(&rt, &root, of(0, 4)).await;
            root.create_stream("orders", 1, 1).await.unwrap();
            for i in 0..4 {
                root.produce("orders", 0, native_batch(&[(1_000 + i, None, b"v")])).await.unwrap();
            }
            let group = *node.handle().statuses().keys().filter(|g| **g > AUDIT).max().expect("the stream's group");
            let before = node.handle().status(group).unwrap();
            let conn = kafka_as(&rt, "c1", KAFKA_ADDR, "alice", "alice-pw").await;
            for version in 0..=2 {
                let d = delete_records(&conn, 10 + i32::from(version), version, "orders", 0, 2).await;
                assert_eq!((d.error_code, d.low_watermark), (UNSUPPORTED_VERSION, -1), "version {version}");
            }
            let native = root.delete_records("orders", 0, Some(2)).await;
            assert!(
                matches!(
                    native,
                    Err(lotse_client::ClientError::Broker { code: lotse_proto::ErrorCode::UNSUPPORTED_VERSION, .. })
                ),
                "{native:?}"
            );
            rt.sleep(TICK * 20).await;
            let after = node.handle().status(group).unwrap();
            assert_eq!((after.commit, after.applied), (before.commit, before.applied), "nothing was written");
            assert_eq!(earliest(&conn, 20, "orders").await, 0);
            stop(node).await;
        })
    });
}

#[test]
fn a_consumer_group_below_the_log_start_goes_on_from_it() {
    lotse_sim::check_few_seeds(2, |seed| {
        Sim::new(seed).run(|rt| async move {
            let (node, root) = with_orders_at_0_5(&rt).await;
            let mut at = Vec::new();
            for i in 0..10 {
                let b = native_batch(&[(1_000 + i, None, format!("v{i}").as_bytes())]);
                at.push(root.produce("orders", 0, b).await.unwrap());
                if i == 2 {
                    break;
                }
            }
            let cfg = lotse_client::GroupConfig { auto_commit: false, ..Default::default() };
            let mut member = root.join_group("g", &["orders"], cfg.clone()).await.unwrap();
            let mut read = Vec::new();
            for _ in 0..100 {
                read.extend(member.poll(TICK * 10).await.unwrap().into_iter().map(|r| r.record.offset));
                if read.len() == 3 {
                    break;
                }
            }
            assert_eq!(read, at);
            member.commit().await.unwrap();
            member.close().await;
            for i in 3..10 {
                let b = native_batch(&[(1_000 + i, None, format!("v{i}").as_bytes())]);
                at.push(root.produce("orders", 0, b).await.unwrap());
            }
            // The committed position, after v2, is now below the start.
            assert_eq!(root.delete_records("orders", 0, Some(at[6])).await.unwrap(), at[6]);
            let mut member = root.join_group("g", &["orders"], cfg).await.unwrap();
            let mut read = Vec::new();
            for _ in 0..100 {
                read.extend(member.poll(TICK * 10).await.unwrap().into_iter().map(|r| r.record.offset));
                if read.len() >= 4 {
                    break;
                }
            }
            assert_eq!(read, at[6..], "it goes on from the start (ADR 0046)");
            member.close().await;
            stop(node).await;
        })
    });
}

#[test]
fn without_delete_rights_the_answer_is_29() {
    lotse_sim::check_few_seeds(2, |seed| {
        Sim::new(seed).run(|rt| async move {
            let (node, root, _alice, at) = ten_orders(&rt).await;
            audit_on(&rt, &root).await;
            let tenant = lotse_server::DEFAULT_TENANT;
            // bob may write and read, which grants no delete; carol may do nothing here.
            let roles = vec![user_binding("bob", role::PRODUCER, tenant), user_binding("bob", role::CONSUMER, tenant)];
            root.alter_role_bindings(roles, Vec::new()).await.unwrap();
            rt.sleep(TICK * 20).await;
            let bob = kafka_as(&rt, "b1", KAFKA_ADDR, "bob", "bob-pw").await;
            let d = delete_records(&bob, 10, 2, "orders", 0, at[5]).await;
            assert_eq!((d.error_code, d.low_watermark), (TOPIC_AUTHORIZATION_FAILED, -1), "{d:?}");
            let carol = kafka_as(&rt, "k1", KAFKA_ADDR, "carol", "carol-pw").await;
            let d = delete_records(&carol, 11, 2, "orders", 0, at[5]).await;
            assert_eq!(
                d.error_code, TOPIC_AUTHORIZATION_FAILED,
                "a topic carol may not describe is 29 to her (ADR 0165)"
            );
            let alice = kafka_as(&rt, "a1", KAFKA_ADDR, "alice", "alice-pw").await;
            assert_eq!(earliest(&alice, 12, "orders").await, 0, "nothing was deleted");
            let denied = |log: &[lotse_proto::AuditRecord]| {
                log.iter().any(|r| {
                    r.kind == "denied"
                        && r.principal == "user:bob"
                        && r.action == "DeleteRecords"
                        && r.resource == "orders"
                        && r.peer.starts_with("b1")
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
            assert!(denied(&log), "bob's refusal is in the audit log: {log:?}");
            stop(node).await;
        })
    });
}

#[test]
fn a_delete_is_in_the_audit_log_with_the_start_before_and_after() {
    lotse_sim::check_few_seeds(2, |seed| {
        Sim::new(seed).run(|rt| async move {
            let (node, root, conn, at) = ten_orders(&rt).await;
            audit_on(&rt, &root).await;
            assert_eq!(delete_records(&conn, 10, 2, "orders", 0, at[4]).await.error_code, 0);
            // Nothing written: nothing to record.
            assert_eq!(delete_records(&conn, 11, 2, "orders", 0, at[2]).await.error_code, 0);
            assert_eq!(root.delete_records("orders", 0, Some(at[6] as u64)).await.unwrap(), at[6] as u64);
            let deletes = |log: &[lotse_proto::AuditRecord]| -> Vec<(String, String, String, String, String)> {
                log.iter()
                    .filter(|r| r.kind == "change" && r.action == "DeleteRecords")
                    .map(|r| {
                        let peer = r.peer.split(':').next().unwrap_or_default().to_string();
                        (r.principal.clone(), r.tenant.clone(), r.resource.clone(), r.after.clone(), peer)
                    })
                    .collect()
            };
            let mut log = Vec::new();
            for _ in 0..300 {
                log = audit_log(&root).await;
                if deletes(&log).len() >= 2 {
                    break;
                }
                rt.sleep(TICK * 10).await;
            }
            let tenant = lotse_server::DEFAULT_TENANT.to_string();
            let after = |o: i64| format!("{{\"log_start\":{o},\"partition\":0}}");
            assert_eq!(
                deletes(&log),
                [
                    ("user:alice".into(), tenant.clone(), "orders".into(), after(at[4]), "c1".into()),
                    ("user:alice".into(), tenant, "orders".into(), after(at[6]), "admin".into()),
                ],
                "{log:?}"
            );
            let first = log.iter().find(|r| r.action == "DeleteRecords").unwrap();
            assert_eq!(first.before, "{\"log_start\":0,\"partition\":0}");
            assert_eq!(first.mechanism.as_deref(), Some("scram"));
            stop(node).await;
        })
    });
}

/// A delete covered only by a log-start batch its leader holds but has not committed is not acknowledged: that
/// batch may never commit (ADR 0161). The leader is cut off from its followers, takes a delete it cannot commit,
/// then a delete below it; neither is answered as written, and once a new leader has the partition the start is
/// where it was.
#[test]
fn a_delete_below_an_uncommitted_start_is_not_acknowledged() {
    lotse_sim::check_few_seeds(3, |seed| {
        Sim::new(seed).run(|rt| async move {
            let nodes = cluster(&rt, |_| Default::default()).await;
            let root = cluster_admin(&rt);
            cluster_version_is(&rt, &root, lotse_proto::cluster_version::of(0, 5)).await;
            let voters = [2, 3, 4];
            let g = placed_stream(&rt, &root, &nodes, "cut", &voters).await;
            let mut at = Vec::new();
            for i in 0..6 {
                at.push(root.produce("cut", 0, native_batch(&[(1_000 + i, None, b"v")])).await.unwrap() as i64);
            }
            let mut leader = None;
            for _ in 0..300 {
                leader = leader_of(&nodes, &voters, g).map(|(l, _)| l);
                if leader.is_some() {
                    break;
                }
                rt.sleep(TICK * 10).await;
            }
            let leader = leader.expect("the partition has a leader");
            let conn = kafka_as(&rt, "k", &format!("n{leader}:9092"), "alice", "alice-pw").await;
            let before = earliest(&conn, 5, "cut").await;
            // Cut off from every other node, it still leads for an election timeout.
            for other in (1..=NODES).filter(|n| *n != leader) {
                rt.net().block(&format!("n{leader}"), &format!("n{other}"));
            }
            let req = |offset: i64| DeleteRecordsRequest {
                topics: vec![DeleteRecordsTopic {
                    name: "cut".into(),
                    partitions: vec![DeleteRecordsPartition { partition_index: 0, offset, ..Default::default() }],
                    ..Default::default()
                }],
                timeout_ms: 500,
                ..Default::default()
            };
            send(&conn, 21, 2, 10, 2, &req(at[4])).await;
            send(&conn, 21, 2, 11, 2, &req(at[2])).await;
            let first: DeleteRecordsResponse = answer(&conn, 10, 2, true).await;
            let second: DeleteRecordsResponse = answer(&conn, 11, 2, true).await;
            for (name, r) in [("the cut-off delete", &first), ("the delete below it", &second)] {
                let p = &r.topics[0].partitions[0];
                assert_ne!(p.error_code, 0, "{name} was acknowledged: {r:?}");
            }
            rt.net().heal();
            // Another voter leads, the uncommitted batches are gone, and the start is where it was.
            let mut start = None;
            for _ in 0..600 {
                if let Some((l, _)) = leader_of(&nodes, &voters, g)
                    && l != leader
                    && let Ok(s) = root.list_offset("cut", 0, lotse_client::OffsetAt::Earliest).await
                {
                    start = Some(s as i64);
                    break;
                }
                rt.sleep(TICK * 10).await;
            }
            assert_eq!(start, Some(before), "the start fell back to where it was");
            stop_all(nodes).await;
        })
    });
}

// Kafka's describe requests: producers, transactions, log dirs and topic partitions, and the ones a client sends
// without asking for anything Lotse keeps.

use lotse_kafka::messages::describe_log_dirs_request::DescribableLogDirTopic;
use lotse_kafka::messages::describe_producers_request::TopicRequest as ProducersTopic;
use lotse_kafka::messages::describe_producers_response::PartitionResponse as ProducersPartition;
use lotse_kafka::messages::describe_topic_partitions_request::{
    Cursor as DescribeCursor, TopicRequest as DescribeTopicRequest,
};
use lotse_kafka::messages::describe_transactions_response::TransactionState as DescribedTxn;
use lotse_kafka::messages::{
    DescribeLogDirsRequest, DescribeLogDirsResponse, DescribeProducersRequest, DescribeProducersResponse,
    DescribeTopicPartitionsRequest, DescribeTopicPartitionsResponse, DescribeTransactionsRequest,
    DescribeTransactionsResponse, GetTelemetrySubscriptionsRequest, GetTelemetrySubscriptionsResponse,
    ListConfigResourcesRequest, ListConfigResourcesResponse, ListTransactionsRequest, ListTransactionsResponse,
    PushTelemetryRequest, PushTelemetryResponse,
};

const TRANSACTIONAL_ID_NOT_FOUND: i16 = 105;
const INVALID_REGULAR_EXPRESSION: i16 = 128;

/// Kafka's `DescribeProducers` of partition `partition` of `topic` on `conn`; the partition's answer.
async fn describe_producers(conn: &SimConn, correlation_id: i32, topic: &str, partition: i32) -> ProducersPartition {
    let req = DescribeProducersRequest {
        topics: vec![ProducersTopic { name: topic.into(), partition_indexes: vec![partition], ..Default::default() }],
        ..Default::default()
    };
    send(conn, 61, 0, correlation_id, 0, &req).await;
    let r: DescribeProducersResponse = answer(conn, correlation_id, 0, true).await;
    assert_eq!(r.topics.len(), 1, "{r:?}");
    assert_eq!((r.topics[0].name.as_str(), r.topics[0].partitions.len()), (topic, 1), "{r:?}");
    r.topics[0].partitions[0].clone()
}

/// Kafka's `DescribeTransactions` of `ids` on `conn`.
async fn describe_txns(conn: &SimConn, correlation_id: i32, ids: &[&str]) -> Vec<DescribedTxn> {
    let req = DescribeTransactionsRequest {
        transactional_ids: ids.iter().map(|i| i.to_string()).collect(),
        ..Default::default()
    };
    send(conn, 65, 0, correlation_id, 0, &req).await;
    let r: DescribeTransactionsResponse = answer(conn, correlation_id, 0, true).await;
    assert_eq!(r.transaction_states.len(), ids.len(), "{r:?}");
    r.transaction_states
}

/// Kafka's `ListTransactions` at `version` on `conn`.
async fn list_txns(
    conn: &SimConn,
    correlation_id: i32,
    version: i16,
    req: &ListTransactionsRequest,
) -> ListTransactionsResponse {
    send(conn, 66, version, correlation_id, 0, req).await;
    answer(conn, correlation_id, version, true).await
}

/// The ids and states of a listing, by id.
fn listed(r: &ListTransactionsResponse) -> Vec<(String, String)> {
    let mut out: Vec<(String, String)> =
        r.transaction_states.iter().map(|t| (t.transactional_id.clone(), t.transaction_state.clone())).collect();
    out.sort();
    out
}

/// Kafka's `DescribeLogDirs` at `version` on `conn`, of `topics` (all for `None`).
async fn log_dirs(
    conn: &SimConn,
    correlation_id: i32,
    version: i16,
    topics: Option<Vec<(&str, Vec<i32>)>>,
) -> DescribeLogDirsResponse {
    let req = DescribeLogDirsRequest {
        topics: topics.map(|t| {
            t.into_iter()
                .map(|(topic, partitions)| DescribableLogDirTopic {
                    topic: topic.into(),
                    partitions,
                    ..Default::default()
                })
                .collect()
        }),
        ..Default::default()
    };
    send(conn, 35, version, correlation_id, 2, &req).await;
    answer(conn, correlation_id, version, version >= 2).await
}

/// Each topic and partition of a `DescribeLogDirs` answer's one directory with its size.
fn dir_sizes(r: &DescribeLogDirsResponse) -> Vec<(String, i32, i64)> {
    assert_eq!(r.results.len(), 1, "one directory: {r:?}");
    assert_eq!((r.results[0].error_code, r.results[0].log_dir.as_str()), (0, "/lotse"), "{r:?}");
    r.results[0]
        .topics
        .iter()
        .flat_map(|t| t.partitions.iter().map(move |p| (t.name.clone(), p.partition_index, p.partition_size)))
        .collect()
}

/// Kafka's `DescribeTopicPartitions` of `topics` (all for none) with `limit` and `cursor` on `conn`.
async fn topic_partitions(
    conn: &SimConn,
    correlation_id: i32,
    topics: &[&str],
    limit: i32,
    cursor: Option<(&str, i32)>,
) -> DescribeTopicPartitionsResponse {
    let req = DescribeTopicPartitionsRequest {
        topics: topics.iter().map(|t| DescribeTopicRequest { name: t.to_string(), ..Default::default() }).collect(),
        response_partition_limit: limit,
        cursor: cursor.map(|(t, p)| DescribeCursor { topic_name: t.into(), partition_index: p, ..Default::default() }),
        ..Default::default()
    };
    send(conn, 75, 0, correlation_id, 0, &req).await;
    answer(conn, correlation_id, 0, true).await
}

/// Each topic of a `DescribeTopicPartitions` answer with its code and partitions, and the next cursor.
type Page = (Vec<(String, i16, Vec<i32>)>, Option<(String, i32)>);

fn page(r: &DescribeTopicPartitionsResponse) -> Page {
    let topics = r
        .topics
        .iter()
        .map(|t| {
            (t.name.clone().unwrap_or_default(), t.error_code, t.partitions.iter().map(|p| p.partition_index).collect())
        })
        .collect();
    (topics, r.next_cursor.as_ref().map(|c| (c.topic_name.clone(), c.partition_index)))
}

fn page_of(topics: &[(&str, i16, &[i32])], next: Option<(&str, i32)>) -> Page {
    (topics.iter().map(|(n, c, p)| (n.to_string(), *c, p.to_vec())).collect(), next.map(|(t, p)| (t.to_string(), p)))
}

#[test]
fn describe_apis_are_in_the_api_versions_table() {
    let table = lotse_kafka::frame::api_versions_table();
    let range = |key: i16| table.iter().find(|a| a.api_key == key).map(|a| (a.min_version, a.max_version));
    assert_eq!(range(61), Some((0, 0)), "DescribeProducers");
    assert_eq!(range(65), Some((0, 0)), "DescribeTransactions");
    assert_eq!(range(66), Some((0, 2)), "ListTransactions");
    assert_eq!(range(35), Some((1, 5)), "DescribeLogDirs");
    assert_eq!(range(75), Some((0, 0)), "DescribeTopicPartitions");
    assert_eq!(range(74), Some((0, 1)), "ListConfigResources");
}

#[test]
fn unanswered_requests_are_not_in_api_versions() {
    let table = lotse_kafka::frame::api_versions_table();
    // WriteTxnMarkers, AlterReplicaLogDirs, DescribeQuorum, UpdateFeatures, UnregisterBroker, and the share requests
    // after the share group's own two (78 to 94: fetch, acknowledge, the share state and offsets, streams groups).
    let unanswered: Vec<i16> = [27, 34, 55, 57, 64].into_iter().chain(78..=94).collect();
    for key in unanswered {
        assert!(table.iter().all(|a| a.api_key != key), "API key {key} is not answered, so not offered");
    }
    // GetTelemetrySubscriptions and PushTelemetry are answered when sent, but not offered: Lotse keeps no client
    // metrics, as a Kafka broker without a client-telemetry reporter (telemetry_requests_are_answered_and_store_nothing).
    for key in [71, 72] {
        assert!(table.iter().all(|a| a.api_key != key), "API key {key} is answered but not offered");
    }
    // Asked anyway, it ends the connection, as Kafka's broker does.
    lotse_sim::check_few_seeds(1, |seed| {
        Sim::new(seed).run(|rt| async move {
            let node = node(&rt, lotse_server::DEFAULT_TENANT).await;
            let conn = kafka_as(&rt, "c1", KAFKA_ADDR, "alice", "alice-pw").await;
            send_raw(&conn, 55, 0, 1, true, &[0, 0]).await;
            assert!(closed(&rt, &conn).await, "DescribeQuorum closes the connection");
            stop(node).await;
        })
    });
}

#[test]
fn describe_producers_lists_the_active_producer_with_its_open_transaction() {
    lotse_sim::check_few_seeds(2, |seed| {
        Sim::new(seed).run(|rt| async move {
            let (node, _root) = with_orders_at_0_5(&rt).await;
            let mut plain = kafka_client(&rt, "c1");
            plain.produce("orders", 0, &[Bytes::from_static(b"a"), Bytes::from_static(b"b")]).await.unwrap();
            let mut p = txn_producer(&rt, "p1", "tx", 1).await;
            let first = p.produce("orders", 0, &[Bytes::from_static(b"t1")]).await.unwrap();
            let (txn_id, txn_epoch) = p.producer();
            let conn = kafka_as(&rt, "c2", KAFKA_ADDR, "alice", "alice-pw").await;
            let d = describe_producers(&conn, 10, "orders", 0).await;
            assert_eq!(d.error_code, 0, "{d:?}");
            assert_eq!(d.active_producers.len(), 2, "{d:?}");
            let txn = d.active_producers.iter().find(|s| s.producer_id == txn_id).expect("the transactional producer");
            assert_eq!(
                (txn.producer_epoch, txn.last_sequence, txn.current_txn_start_offset, txn.coordinator_epoch),
                (i32::from(txn_epoch), 0, first, -1),
                "{txn:?}"
            );
            assert!(txn.last_timestamp > 0, "{txn:?}");
            let idem = d.active_producers.iter().find(|s| s.producer_id != txn_id).unwrap();
            assert_eq!((idem.last_sequence, idem.current_txn_start_offset), (1, -1), "two records: 0 and 1");
            // Committed: no transaction open, and the marker's coordinator epoch.
            p.commit().await.unwrap();
            let mut done = None;
            for i in 0..100 {
                let d = describe_producers(&conn, 20 + i, "orders", 0).await;
                let txn = d.active_producers.iter().find(|s| s.producer_id == txn_id).cloned().unwrap();
                if txn.current_txn_start_offset == -1 {
                    done = Some(txn);
                    break;
                }
                rt.sleep(TICK * 10).await;
            }
            let txn = done.expect("the transaction closes");
            assert!(txn.coordinator_epoch >= 0, "{txn:?}");
            // A partition the topic lacks and a topic that is not there.
            assert_eq!(describe_producers(&conn, 200, "orders", 1).await.error_code, UNKNOWN_TOPIC_OR_PARTITION);
            assert_eq!(describe_producers(&conn, 201, "missing", 0).await.error_code, UNKNOWN_TOPIC_OR_PARTITION);
            stop(node).await;
        })
    });
}

/// A topic of a `DescribeProducers` answer: each partition's index, code and number of producers.
type ProducersRow = (String, Vec<(i32, i16, usize)>);

#[test]
fn describe_producers_answers_each_partition_once_however_often_it_is_named() {
    lotse_sim::check_few_seeds(2, |seed| {
        Sim::new(seed).run(|rt| async move {
            let (node, root) = with_orders_at_0_5(&rt).await;
            root.create_stream("pay", 2, 1).await.unwrap();
            rt.sleep(TICK * 20).await;
            let mut plain = kafka_client(&rt, "c1");
            plain.produce("orders", 0, &[Bytes::from_static(b"a")]).await.unwrap();
            let conn = kafka_as(&rt, "c2", KAFKA_ADDR, "alice", "alice-pw").await;
            // Partition 0 of orders 50,000 times in one entry, orders again with 0 and 9, and pay twice.
            let topic = |name: &str, partition_indexes: Vec<i32>| ProducersTopic {
                name: name.into(),
                partition_indexes,
                ..Default::default()
            };
            let req = DescribeProducersRequest {
                topics: vec![
                    topic("orders", vec![0; 50_000]),
                    topic("pay", vec![1, 1]),
                    topic("orders", vec![9, 0]),
                    topic("pay", vec![1]),
                ],
                ..Default::default()
            };
            send(&conn, 61, 0, 10, 0, &req).await;
            let r: DescribeProducersResponse = answer(&conn, 10, 0, true).await;
            let got: Vec<ProducersRow> = r
                .topics
                .iter()
                .map(|t| {
                    let parts = t
                        .partitions
                        .iter()
                        .map(|p| (p.partition_index, p.error_code, p.active_producers.len()))
                        .collect();
                    (t.name.clone(), parts)
                })
                .collect();
            assert_eq!(
                got,
                [
                    ("orders".to_string(), vec![(0, 0, 1), (9, UNKNOWN_TOPIC_OR_PARTITION, 0)]),
                    ("pay".to_string(), vec![(1, 0, 0)]),
                ]
            );
            stop(node).await;
        })
    });
}

#[test]
fn a_topic_the_principal_may_not_read_is_29_in_describe_producers() {
    lotse_sim::check_few_seeds(2, |seed| {
        Sim::new(seed).run(|rt| async move {
            let (node, root) = with_orders_at_0_5(&rt).await;
            audit_on(&rt, &root).await;
            let tenant = lotse_server::DEFAULT_TENANT;
            // bob sees the topic but may not read it; carol may do nothing here.
            root.alter_role_bindings(vec![user_binding("bob", role::VIEWER, tenant)], Vec::new()).await.unwrap();
            rt.sleep(TICK * 20).await;
            let bob = kafka_as(&rt, "b1", KAFKA_ADDR, "bob", "bob-pw").await;
            let d = describe_producers(&bob, 10, "orders", 0).await;
            assert_eq!((d.error_code, d.active_producers.len()), (TOPIC_AUTHORIZATION_FAILED, 0), "{d:?}");
            let carol = kafka_as(&rt, "k1", KAFKA_ADDR, "carol", "carol-pw").await;
            let d = describe_producers(&carol, 11, "orders", 0).await;
            assert_eq!(
                d.error_code, TOPIC_AUTHORIZATION_FAILED,
                "a topic carol may not describe is 29 to her (ADR 0165)"
            );
            assert!(denied_in_audit(&rt, &root, "user:bob", "Fetch", "orders").await, "bob's refusal is audited");
            stop(node).await;
        })
    });
}

/// A stream `name` on nodes 1 to 3 of four, the leader of its partition, a node that follows it and node 4, which
/// does not host it.
async fn on_three_of_four(
    rt: &SimRuntime,
    root: &Client<SimRuntime>,
    nodes: &BTreeMap<NodeId, Node<SimRuntime>>,
    name: &str,
) -> (NodeId, NodeId) {
    let voters = [1, 2, 3];
    let g = placed_stream(rt, root, nodes, name, &voters).await;
    keep_on(rt, root, name, &voters).await;
    for _ in 0..600 {
        if let Some((leader, _)) = leader_of(nodes, &voters, g) {
            let follower = voters.into_iter().find(|v| *v != leader).unwrap();
            return (leader, follower);
        }
        rt.sleep(TICK * 10).await;
    }
    panic!("{name} has a leader");
}

#[test]
fn describe_producers_on_a_follower_answers_6() {
    lotse_sim::check_few_seeds(2, |seed| {
        Sim::new(seed).run(|rt| async move {
            let nodes = cluster(&rt, |_| Default::default()).await;
            let root = cluster_admin(&rt);
            cluster_version_is(&rt, &root, lotse_proto::cluster_version::of(0, 5)).await;
            let (leader, follower) = on_three_of_four(&rt, &root, &nodes, "w").await;
            root.produce("w", 0, native_batch(&[(1_000, None, b"v")])).await.unwrap();
            let mut answered = None;
            for i in 0..100 {
                let conn = kafka_as(&rt, &format!("l{i}"), &format!("n{leader}:9092"), "alice", "alice-pw").await;
                let d = describe_producers(&conn, 1, "w", 0).await;
                if d.error_code == 0 {
                    answered = Some(d);
                    break;
                }
                rt.sleep(TICK * 10).await;
            }
            assert!(answered.is_some_and(|d| !d.active_producers.is_empty()), "the leader answers");
            for (n, what) in [(follower, "a follower"), (4, "a node without the partition")] {
                let conn = kafka_as(&rt, &format!("f{n}"), &format!("n{n}:9092"), "alice", "alice-pw").await;
                let d = describe_producers(&conn, 2, "w", 0).await;
                assert_eq!((d.error_code, d.active_producers.len()), (NOT_LEADER_OR_FOLLOWER, 0), "{what}: {d:?}");
            }
            stop_all(nodes).await;
        })
    });
}

#[test]
fn describe_transactions_shows_an_ongoing_transaction_with_its_partitions() {
    lotse_sim::check_few_seeds(2, |seed| {
        Sim::new(seed).run(|rt| async move {
            let (node, root) = with_orders_at_0_5(&rt).await;
            root.create_stream("tx-out", 2, 1).await.unwrap();
            rt.sleep(TICK * 20).await;
            let before = rt.unix_time().as_millis() as u64;
            let mut p = txn_producer(&rt, "p1", "tx-1", 1).await;
            p.produce("orders", 0, &[Bytes::from_static(b"a")]).await.unwrap();
            p.produce("tx-out", 1, &[Bytes::from_static(b"b")]).await.unwrap();
            let (producer_id, producer_epoch) = p.producer();
            let conn = kafka_as(&rt, "c1", KAFKA_ADDR, "alice", "alice-pw").await;
            let t = describe_txns(&conn, 10, &["tx-1"]).await.remove(0);
            assert_eq!(
                (t.error_code, t.transactional_id.as_str(), t.transaction_state.as_str(), t.transaction_timeout_ms),
                (0, "tx-1", "Ongoing", 60_000),
                "{t:?}"
            );
            assert_eq!((t.producer_id, t.producer_epoch), (producer_id, producer_epoch));
            let topics: Vec<(String, Vec<i32>)> =
                t.topics.iter().map(|x| (x.topic.clone(), x.partitions.clone())).collect();
            assert_eq!(topics, [("orders".to_string(), vec![0]), ("tx-out".to_string(), vec![1])]);
            let start = u64::try_from(t.transaction_start_time_ms).expect("a start time");
            assert!(before <= start && start <= rt.unix_time().as_millis() as u64, "{before} <= {start}");
            // bob may see transactional ids and topics starting with `tx-` only: orders is left out.
            let viewer = RoleBindingData {
                prefix: "tx-".into(),
                ..user_binding("bob", role::VIEWER, lotse_server::DEFAULT_TENANT)
            };
            root.alter_role_bindings(vec![viewer], Vec::new()).await.unwrap();
            rt.sleep(TICK * 20).await;
            let bob = kafka_as(&rt, "b1", KAFKA_ADDR, "bob", "bob-pw").await;
            let t = describe_txns(&bob, 11, &["tx-1"]).await.remove(0);
            let topics: Vec<&str> = t.topics.iter().map(|x| x.topic.as_str()).collect();
            assert_eq!((t.error_code, topics), (0, vec!["tx-out"]), "{t:?}");
            // Committed: its state, and no start time.
            p.commit().await.unwrap();
            let mut t = describe_txns(&conn, 12, &["tx-1"]).await.remove(0);
            for i in 0..100 {
                if t.transaction_state != "PrepareCommit" {
                    break;
                }
                rt.sleep(TICK * 10).await;
                t = describe_txns(&conn, 13 + i, &["tx-1"]).await.remove(0);
            }
            assert_eq!((t.transaction_state.as_str(), t.transaction_start_time_ms), ("CompleteCommit", -1), "{t:?}");
            stop(node).await;
        })
    });
}

#[test]
fn an_unknown_transactional_id_answers_105() {
    lotse_sim::check_few_seeds(2, |seed| {
        Sim::new(seed).run(|rt| async move {
            let (node, root) = with_orders_at_0_5(&rt).await;
            audit_on(&rt, &root).await;
            let mut p = txn_producer(&rt, "p1", "tx-1", 1).await;
            p.produce("orders", 0, &[Bytes::from_static(b"a")]).await.unwrap();
            let conn = kafka_as(&rt, "c1", KAFKA_ADDR, "alice", "alice-pw").await;
            let codes: Vec<i16> =
                describe_txns(&conn, 10, &["nope", "tx-1", ""]).await.iter().map(|t| t.error_code).collect();
            assert_eq!(codes, [TRANSACTIONAL_ID_NOT_FOUND, 0, TRANSACTIONAL_ID_NOT_FOUND]);
            // carol may not describe it: 53, audited, whether it is there or not.
            let carol = kafka_as(&rt, "k1", KAFKA_ADDR, "carol", "carol-pw").await;
            let codes: Vec<i16> =
                describe_txns(&carol, 11, &["tx-1", "nope"]).await.iter().map(|t| t.error_code).collect();
            assert_eq!(codes, [TRANSACTIONAL_ID_AUTHORIZATION_FAILED; 2]);
            assert!(denied_in_audit(&rt, &root, "user:carol", "FindCoordinator", "tx-1").await, "audited");
            stop(node).await;
        })
    });
}

#[test]
fn list_transactions_filters_by_state_and_hides_ids_the_principal_may_not_describe() {
    lotse_sim::check_few_seeds(2, |seed| {
        Sim::new(seed).run(|rt| async move {
            let (node, root) = with_orders_at_0_5(&rt).await;
            let mut a = txn_producer(&rt, "p1", "tx-a", 1).await;
            a.produce("orders", 0, &[Bytes::from_static(b"a")]).await.unwrap();
            let mut b = txn_producer(&rt, "p2", "tx-b", 1).await;
            b.produce("orders", 0, &[Bytes::from_static(b"b")]).await.unwrap();
            b.commit().await.unwrap();
            let mut o = txn_producer(&rt, "p3", "other", 1).await;
            o.produce("orders", 0, &[Bytes::from_static(b"o")]).await.unwrap();
            let conn = kafka_as(&rt, "c1", KAFKA_ADDR, "alice", "alice-pw").await;
            // Its markers written.
            for i in 0..100 {
                if describe_txns(&conn, 100 + i, &["tx-b"]).await[0].transaction_state == "CompleteCommit" {
                    break;
                }
                rt.sleep(TICK * 10).await;
            }
            let all = ListTransactionsRequest::default();
            let row = |id: &str, state: &str| (id.to_string(), state.to_string());
            let l = list_txns(&conn, 10, 0, &all).await;
            assert_eq!(l.error_code, 0);
            assert_eq!(listed(&l), [row("other", "Ongoing"), row("tx-a", "Ongoing"), row("tx-b", "CompleteCommit")]);
            let ongoing = ListTransactionsRequest { state_filters: vec!["Ongoing".into()], ..Default::default() };
            assert_eq!(
                listed(&list_txns(&conn, 11, 0, &ongoing).await),
                [row("other", "Ongoing"), row("tx-a", "Ongoing")]
            );
            let bogus = ListTransactionsRequest { state_filters: vec!["Bogus".into()], ..Default::default() };
            let l = list_txns(&conn, 12, 0, &bogus).await;
            assert_eq!((l.error_code, listed(&l), l.unknown_state_filters), (0, vec![], vec!["Bogus".to_string()]));
            let by_producer =
                ListTransactionsRequest { producer_id_filters: vec![a.producer().0], ..Default::default() };
            assert_eq!(listed(&list_txns(&conn, 13, 0, &by_producer).await), [row("tx-a", "Ongoing")]);
            // Version 1: running longer than the duration. Only an ongoing transaction has a start here; every other
            // has −1, which Kafka's coordinator counts as running since then, so a duration always keeps it.
            rt.sleep(TICK * 10).await;
            let long = ListTransactionsRequest { duration_filter: 3_600_000, ..Default::default() };
            assert_eq!(listed(&list_txns(&conn, 14, 1, &long).await), [row("tx-b", "CompleteCommit")]);
            let any = ListTransactionsRequest { duration_filter: 0, ..Default::default() };
            assert_eq!(
                listed(&list_txns(&conn, 15, 1, &any).await),
                [row("other", "Ongoing"), row("tx-a", "Ongoing"), row("tx-b", "CompleteCommit")]
            );
            // Version 2: a pattern the whole id matches; one that does not compile is 128.
            let pattern =
                ListTransactionsRequest { transactional_id_pattern: Some("tx-.".into()), ..Default::default() };
            assert_eq!(
                listed(&list_txns(&conn, 16, 2, &pattern).await),
                [row("tx-a", "Ongoing"), row("tx-b", "CompleteCommit")]
            );
            let bad = ListTransactionsRequest { transactional_id_pattern: Some("(".into()), ..Default::default() };
            assert_eq!(list_txns(&conn, 17, 2, &bad).await.error_code, INVALID_REGULAR_EXPRESSION);
            // bob may describe ids starting with `tx-` only; carol none.
            let viewer = RoleBindingData {
                prefix: "tx-".into(),
                ..user_binding("bob", role::VIEWER, lotse_server::DEFAULT_TENANT)
            };
            root.alter_role_bindings(vec![viewer], Vec::new()).await.unwrap();
            rt.sleep(TICK * 20).await;
            let bob = kafka_as(&rt, "b1", KAFKA_ADDR, "bob", "bob-pw").await;
            assert_eq!(
                listed(&list_txns(&bob, 20, 0, &all).await),
                [row("tx-a", "Ongoing"), row("tx-b", "CompleteCommit")]
            );
            let carol = kafka_as(&rt, "k1", KAFKA_ADDR, "carol", "carol-pw").await;
            let l = list_txns(&carol, 21, 0, &all).await;
            assert_eq!((l.error_code, listed(&l)), (0, vec![]));
            stop(node).await;
        })
    });
}

#[test]
fn only_the_coordinators_leader_describes_and_lists_transactions() {
    lotse_sim::check_few_seeds(2, |seed| {
        Sim::new(seed).run(|rt| async move {
            let nodes = cluster(&rt, |_| Default::default()).await;
            let root = cluster_admin(&rt);
            cluster_version_is(&rt, &root, lotse_proto::cluster_version::of(0, 5)).await;
            root.create_stream("orders", 1, 3).await.unwrap();
            let mut p = txn_producer(&rt, "p1", "tx-1", NODES).await;
            p.produce("orders", 0, &[Bytes::from_static(b"a")]).await.unwrap();
            let mut leader = None;
            for _ in 0..600 {
                leader = leader_of(&nodes, &[1, 2, 3, 4], 2).map(|(l, _)| l);
                if leader.is_some() {
                    break;
                }
                rt.sleep(TICK * 10).await;
            }
            let leader = leader.expect("the coordinator group has a leader");
            let other = (1..=NODES).find(|n| *n != leader).unwrap();
            let conn = kafka_as(&rt, "o", &format!("n{other}:9092"), "alice", "alice-pw").await;
            let t = describe_txns(&conn, 1, &["tx-1"]).await.remove(0);
            assert_eq!(t.error_code, NOT_COORDINATOR, "{t:?}");
            let l = list_txns(&conn, 2, 0, &ListTransactionsRequest::default()).await;
            assert_eq!((l.error_code, listed(&l)), (0, vec![]), "a broker lists only what it coordinates");
            // An admin client asks every broker and the coordinator answers.
            let mut admin = acl_admin(&rt, "a", &format!("n{other}:9092"), "alice", "alice-pw");
            assert_eq!(admin.describe_transaction("tx-1").await.unwrap().transaction_state, "Ongoing");
            let all = admin.list_transactions(0, ListTransactionsRequest::default()).await.unwrap();
            let ids: Vec<&str> = all.iter().map(|t| t.transactional_id.as_str()).collect();
            assert_eq!(ids, ["tx-1"]);
            stop_all(nodes).await;
        })
    });
}

#[test]
fn describe_log_dirs_reports_each_partitions_size_on_this_node() {
    lotse_sim::check_few_seeds(2, |seed| {
        Sim::new(seed).run(|rt| async move {
            let (node, root, conn, at) = ten_orders(&rt).await;
            root.create_stream("pay", 2, 1).await.unwrap();
            rt.sleep(TICK * 20).await;
            let size_of = |m: &lotse_proto::DescribeMetricsResponse, rid: u64, p: u32| {
                m.partitions.iter().find(|x| x.resource_id == rid && x.partition == p).map(|x| x.size_bytes as i64)
            };
            let ids = root.metadata(&["orders", "pay"]).await.unwrap();
            let rid = |name: &str| ids.resources.iter().find(|r| r.name == name).unwrap().resource_id;
            let metrics = root.node_metrics().await.unwrap().remove(0).1.unwrap();
            let expected: Vec<(String, i32, i64)> = vec![
                ("orders".into(), 0, size_of(&metrics, rid("orders"), 0).unwrap()),
                ("pay".into(), 0, size_of(&metrics, rid("pay"), 0).unwrap()),
                ("pay".into(), 1, size_of(&metrics, rid("pay"), 1).unwrap()),
            ];
            assert!(expected[0].2 > 0, "{expected:?}");
            for version in 1..=5 {
                let r = log_dirs(&conn, 10 + i32::from(version), version, None).await;
                assert_eq!((r.error_code, dir_sizes(&r)), (0, expected.clone()), "version {version}");
            }
            // Those asked for only; a partition or topic that is not there is left out.
            let r = log_dirs(&conn, 20, 4, Some(vec![("pay", vec![1, 7]), ("missing", vec![0])])).await;
            assert_eq!(dir_sizes(&r), [expected[2].clone()]);
            // Deleting records moves the start, not the bytes on disk.
            assert_eq!(delete_records(&conn, 21, 2, "orders", 0, at[5]).await.error_code, 0);
            let r = log_dirs(&conn, 22, 4, Some(vec![("orders", vec![0])])).await;
            assert!(dir_sizes(&r)[0].2 >= expected[0].2, "{r:?}");
            stop(node).await;
        })
    });
}

#[test]
fn describe_log_dirs_needs_describe_on_the_cluster_and_shows_only_what_the_principal_sees() {
    lotse_sim::check_few_seeds(2, |seed| {
        Sim::new(seed).run(|rt| async move {
            let (node, root) = with_orders_at_0_5(&rt).await;
            audit_on(&rt, &root).await;
            root.create_stream("pay", 1, 1).await.unwrap();
            rt.sleep(TICK * 20).await;
            let carol = kafka_as(&rt, "k1", KAFKA_ADDR, "carol", "carol-pw").await;
            let r = log_dirs(&carol, 10, 4, None).await;
            assert_eq!((r.error_code, r.results.len()), (CLUSTER_AUTHORIZATION_FAILED, 0), "{r:?}");
            // Below version 3 the answer has no code of its own: no directories.
            assert_eq!(log_dirs(&carol, 11, 2, None).await.results.len(), 0);
            assert!(denied_in_audit(&rt, &root, "user:carol", "DescribeLogDirs", "kafka-cluster:Describe").await);
            // With an ACL to describe the cluster and to see `pay`, carol sees the directory and `pay` alone.
            let mut alice = acl_admin(&rt, "a", KAFKA_ADDR, "alice", "alice-pw");
            let acls = vec![
                creation(k::CLUSTER, "kafka-cluster", k::LITERAL, "User:carol", k::DESCRIBE, k::ALLOW),
                creation(k::TOPIC, "pay", k::LITERAL, "User:carol", k::DESCRIBE, k::ALLOW),
            ];
            assert!(alice.create_acls(3, acls).await.unwrap().results.iter().all(|r| r.error_code == 0));
            rt.sleep(TICK * 20).await;
            let r = log_dirs(&carol, 12, 4, None).await;
            let names: Vec<String> = dir_sizes(&r).into_iter().map(|(n, _, _)| n).collect();
            assert_eq!((r.error_code, names), (0, vec!["pay".to_string()]));
            stop(node).await;
        })
    });
}

#[test]
fn describe_topic_partitions_pages_with_the_cursor() {
    lotse_sim::check_few_seeds(2, |seed| {
        Sim::new(seed).run(|rt| async move {
            let node = node(&rt, lotse_server::DEFAULT_TENANT).await;
            let root = native(&rt, "admin", "alice", "alice-pw", lotse_server::DEFAULT_TENANT);
            for (name, partitions) in [("a", 3), ("b", 2), ("c", 1)] {
                root.create_stream(name, partitions, 1).await.unwrap();
            }
            rt.sleep(TICK * 30).await;
            let conn = kafka_as(&rt, "c1", KAFKA_ADDR, "alice", "alice-pw").await;
            // Every topic, two partitions a page.
            let p1 = topic_partitions(&conn, 10, &[], 2, None).await;
            assert_eq!(page(&p1), page_of(&[("a", 0, &[0, 1])], Some(("a", 2))));
            let p2 = topic_partitions(&conn, 11, &[], 2, Some(("a", 2))).await;
            assert_eq!(page(&p2), page_of(&[("a", 0, &[2]), ("b", 0, &[0])], Some(("b", 1))));
            let p3 = topic_partitions(&conn, 12, &[], 2, Some(("b", 1))).await;
            assert_eq!(page(&p3), page_of(&[("b", 0, &[1]), ("c", 0, &[0])], None));
            // A page that ends with a topic points at the next topic's first partition.
            let p = topic_partitions(&conn, 13, &[], 3, None).await;
            assert_eq!(page(&p), page_of(&[("a", 0, &[0, 1, 2])], Some(("b", 0))));
            // Topics asked for, by name; one that is not there is unknown and takes no room.
            let p = topic_partitions(&conn, 14, &["c", "missing", "a"], 10, None).await;
            assert_eq!(
                page(&p),
                page_of(&[("a", 0, &[0, 1, 2]), ("c", 0, &[0]), ("missing", UNKNOWN_TOPIC_OR_PARTITION, &[])], None)
            );
            // The partitions as Metadata describes them.
            let part = &p.topics[0].partitions[0];
            assert_eq!((part.leader_id, part.replica_nodes.clone(), part.isr_nodes.clone()), (1, vec![1], vec![1]));
            assert!(part.leader_epoch > 0, "{part:?}");
            let resource_id = root.metadata(&["a"]).await.unwrap().resources[0].resource_id;
            assert_eq!(p.topics[0].topic_id, topic_id_of(resource_id));
            // A cursor on a topic not asked for, or a negative partition, is refused for every topic.
            let p = topic_partitions(&conn, 15, &["a", "b"], 10, Some(("c", 0))).await;
            assert_eq!(page(&p), page_of(&[("a", INVALID_REQUEST, &[]), ("b", INVALID_REQUEST, &[])], None));
            let p = topic_partitions(&conn, 16, &["a"], 10, Some(("a", -1))).await;
            assert_eq!(page(&p), page_of(&[("a", INVALID_REQUEST, &[])], None));
            // carol sees no topic: a listing is empty, a topic asked for unknown.
            let carol = kafka_as(&rt, "k1", KAFKA_ADDR, "carol", "carol-pw").await;
            assert_eq!(page(&topic_partitions(&carol, 17, &[], 10, None).await), page_of(&[], None));
            let p = topic_partitions(&carol, 18, &["a"], 10, None).await;
            assert_eq!(page(&p), page_of(&[("a", UNKNOWN_TOPIC_OR_PARTITION, &[])], None));
            stop(node).await;
        })
    });
}

#[test]
fn telemetry_requests_are_answered_and_store_nothing() {
    lotse_sim::check_few_seeds(2, |seed| {
        Sim::new(seed).run(|rt| async move {
            let node = node(&rt, lotse_server::DEFAULT_TENANT).await;
            let conn = kafka_as(&rt, "c1", KAFKA_ADDR, "alice", "alice-pw").await;
            send(&conn, 71, 0, 10, 0, &GetTelemetrySubscriptionsRequest::default()).await;
            let s: GetTelemetrySubscriptionsResponse = answer(&conn, 10, 0, true).await;
            assert_eq!(s.error_code, 0);
            assert_ne!(s.client_instance_id, [0; 16], "a new instance id");
            assert_eq!(s.client_instance_id[6] >> 4, 4, "a UUID of version 4");
            assert_eq!((s.push_interval_ms, s.requested_metrics.len()), (300_000, 0), "{s:?}");
            let again =
                GetTelemetrySubscriptionsRequest { client_instance_id: s.client_instance_id, ..Default::default() };
            send(&conn, 71, 0, 11, 0, &again).await;
            let t: GetTelemetrySubscriptionsResponse = answer(&conn, 11, 0, true).await;
            assert_eq!(t.client_instance_id, s.client_instance_id, "its own id kept");
            let before: Vec<(u64, u64)> =
                [1, 2, AUDIT].iter().map(|g| (*g, node.handle().status(*g).unwrap().commit)).collect();
            let push = PushTelemetryRequest {
                client_instance_id: s.client_instance_id,
                subscription_id: s.subscription_id,
                metrics: Bytes::from_static(b"some metrics"),
                ..Default::default()
            };
            send(&conn, 72, 0, 12, 0, &push).await;
            let p: PushTelemetryResponse = answer(&conn, 12, 0, true).await;
            assert_eq!(p.error_code, 0);
            rt.sleep(TICK * 20).await;
            let after: Vec<(u64, u64)> =
                [1, 2, AUDIT].iter().map(|g| (*g, node.handle().status(*g).unwrap().commit)).collect();
            assert_eq!(before, after, "nothing written");
            stop(node).await;
        })
    });
}

#[test]
fn list_config_resources_lists_the_topics_the_principal_may_see() {
    lotse_sim::check_few_seeds(2, |seed| {
        Sim::new(seed).run(|rt| async move {
            let (node, root) = with_orders_at_0_5(&rt).await;
            audit_on(&rt, &root).await;
            root.create_stream("pay", 1, 1).await.unwrap();
            rt.sleep(TICK * 20).await;
            let conn = kafka_as(&rt, "c1", KAFKA_ADDR, "alice", "alice-pw").await;
            let list = |types: Vec<i8>| ListConfigResourcesRequest { resource_types: types, ..Default::default() };
            let names = |r: &ListConfigResourcesResponse| -> Vec<(String, i8)> {
                r.config_resources.iter().map(|c| (c.resource_name.clone(), c.resource_type)).collect()
            };
            let topics = vec![("orders".to_string(), 2i8), ("pay".to_string(), 2)];
            send(&conn, 74, 1, 10, 0, &list(Vec::new())).await;
            let r: ListConfigResourcesResponse = answer(&conn, 10, 1, true).await;
            assert_eq!((r.error_code, names(&r)), (0, topics.clone()));
            send(&conn, 74, 1, 11, 0, &list(vec![2])).await;
            let r: ListConfigResourcesResponse = answer(&conn, 11, 1, true).await;
            assert_eq!((r.error_code, names(&r)), (0, topics));
            // No group holds configs here, and Lotse answers no broker's; version 0 asks for client metrics only.
            send(&conn, 74, 1, 12, 0, &list(vec![4, 32])).await;
            let r: ListConfigResourcesResponse = answer(&conn, 12, 1, true).await;
            assert_eq!((r.error_code, names(&r)), (0, vec![]));
            send(&conn, 74, 0, 13, 0, &list(Vec::new())).await;
            let r: ListConfigResourcesResponse = answer(&conn, 13, 0, true).await;
            assert_eq!((r.error_code, names(&r)), (0, vec![]));
            send(&conn, 74, 1, 14, 0, &list(vec![99])).await;
            let r: ListConfigResourcesResponse = answer(&conn, 14, 1, true).await;
            assert_eq!(r.error_code, UNSUPPORTED_VERSION);
            // carol may not describe the cluster's configs.
            let carol = kafka_as(&rt, "k1", KAFKA_ADDR, "carol", "carol-pw").await;
            send(&carol, 74, 1, 15, 0, &list(Vec::new())).await;
            let r: ListConfigResourcesResponse = answer(&carol, 15, 1, true).await;
            assert_eq!((r.error_code, names(&r)), (CLUSTER_AUTHORIZATION_FAILED, vec![]));
            assert!(
                denied_in_audit(&rt, &root, "user:carol", "ListConfigResources", "kafka-cluster:DescribeConfigs").await
            );
            stop(node).await;
        })
    });
}

#[test]
fn describe_answers_stay_within_the_listeners_tenant() {
    lotse_sim::check_few_seeds(2, |seed| {
        Sim::new(seed).run(|rt| async move {
            let listeners = vec![listener("payments"), KafkaListener { port: Some(9093), ..listener("billing") }];
            let node = node_with(&rt, listeners).await;
            let root = native(&rt, "admin", "alice", "alice-pw", "payments");
            root.create_tenant("payments").await.unwrap();
            root.create_tenant("billing").await.unwrap();
            kafka_groups_on(&rt, &root).await;
            root.create_stream("orders", 1, 1).await.unwrap();
            native(&rt, "admin", "alice", "alice-pw", "billing").create_stream("invoices", 1, 1).await.unwrap();
            rt.sleep(TICK * 20).await;
            let producer = |host: &'static str, addr: &'static str, id: &'static str| {
                let rt = rt.clone();
                async move {
                    let mut config = testing::Config::new(vec![addr.to_string()], "alice", "alice-pw");
                    config.retry_for = Duration::from_secs(10);
                    let client = testing::Client::connect(rt.node(host), config);
                    testing::TxnProducer::init(client, id, 60_000, testing::TxnVersion::V1).await.expect("initialised")
                }
            };
            let mut p = producer("p1", "n1:9092", "tx-p").await;
            p.produce("orders", 0, &[Bytes::from_static(b"p")]).await.unwrap();
            let mut b = producer("p2", "n1:9093", "tx-b").await;
            b.produce("invoices", 0, &[Bytes::from_static(b"b")]).await.unwrap();
            let billing = kafka_as(&rt, "c1", "n1:9093", "alice", "alice-pw").await;
            let l = list_txns(&billing, 10, 0, &ListTransactionsRequest::default()).await;
            assert_eq!(listed(&l), [("tx-b".to_string(), "Ongoing".to_string())]);
            let codes: Vec<i16> =
                describe_txns(&billing, 11, &["tx-p", "tx-b"]).await.iter().map(|t| t.error_code).collect();
            assert_eq!(codes, [TRANSACTIONAL_ID_NOT_FOUND, 0], "payments' id is not billing's");
            let d = describe_producers(&billing, 12, "orders", 0).await;
            assert_eq!(d.error_code, UNKNOWN_TOPIC_OR_PARTITION, "payments' topic is unknown here");
            let names: Vec<String> =
                dir_sizes(&log_dirs(&billing, 13, 4, None).await).into_iter().map(|t| t.0).collect();
            assert_eq!(names, ["invoices"]);
            assert_eq!(
                page(&topic_partitions(&billing, 14, &[], 10, None).await),
                page_of(&[("invoices", 0, &[0])], None)
            );
            send(&billing, 74, 1, 15, 0, &ListConfigResourcesRequest::default()).await;
            let r: ListConfigResourcesResponse = answer(&billing, 15, 1, true).await;
            let listed: Vec<&str> = r.config_resources.iter().map(|c| c.resource_name.as_str()).collect();
            assert_eq!(listed, ["invoices"]);
            stop(node).await;
        })
    });
}

/// ADR 0160: an operator's pin (native `MoveLeader`) stays once its voter leads; only an election's pin goes.
#[test]
fn an_operators_pin_is_never_released() {
    lotse_sim::check_few_seeds(2, |seed| {
        Sim::new(seed).run(|rt| async move {
            let nodes = cluster(&rt, |_| Default::default()).await;
            let root = cluster_admin(&rt);
            cluster_version_is(&rt, &root, lotse_proto::cluster_version::of(0, 5)).await;
            let g = placed_stream(&rt, &root, &nodes, "o", &[2, 3]).await;
            keep_on(&rt, &root, "o", &[2, 3]).await;
            let to = leader_of(&nodes, &[2, 3], g).map_or(2, |(l, _)| if l == 2 { 3 } else { 2 });
            root.move_leader("o", 0, Some(to)).await.unwrap();
            led_by(&rt, &nodes, &[2, 3], g, to).await;
            // Many membership passes later the pin holds.
            rt.sleep(TICK * 500).await;
            assert_eq!(native_partition(&rt, &root, "o", 0).await.1, to as u32, "an operator's pin stays");
            stop_all(nodes).await;
        })
    });
}

/// ADR 0160: an election's pin whose voter cannot take over stays as it is, also across a change of the metadata
/// leader, and goes once the voter leads: the new metadata leader releases it from the state it applied.
#[test]
fn an_elections_pin_waits_for_its_voter_across_a_metadata_leader_change() {
    lotse_sim::check_few_seeds(2, |seed| {
        Sim::new(seed).run(|rt| async move {
            // Five nodes, so the metadata group keeps a quorum with the preferred voter cut off and its leader gone.
            let nodes = cluster_of(&rt, 5, |_| Default::default()).await;
            let root = Client::new(
                rt.node("admin"),
                ClientConfig {
                    retry_for: Duration::from_secs(10),
                    credentials: Some(Credentials::Scram { user: "alice".into(), password: "alice-pw".into() }),
                    ..ClientConfig::new((1..=5).map(|i| format!("n{i}:9000")).collect())
                },
            );
            cluster_version_is(&rt, &root, lotse_proto::cluster_version::of(0, 5)).await;
            let leader = metadata_leader(&rt, &nodes).await;
            // The partition lives on three nodes other than the metadata leader.
            let voters: Vec<NodeId> = (1..=5).filter(|n| *n != leader).take(3).collect();
            let g = placed_stream(&rt, &root, &nodes, "w", &voters).await;
            keep_on(&rt, &root, "w", &voters).await;
            let conn = kafka_as(&rt, "m", &format!("n{leader}:9092"), "alice", "alice-pw").await;
            let mut cid = 10;
            let preferred = off_preferred(&rt, &root, &nodes, &conn, &mut cid, "w", &voters, g).await;
            // The preferred voter cut off: the election pins it, and it cannot take over.
            rt.net().isolate(&format!("n{preferred}"));
            let mut alice = acl_admin(&rt, "k", &format!("n{leader}:9092"), "alice", "alice-pw");
            let e = alice.elect_leaders(1, 0, Some(vec![("w", vec![0])])).await.unwrap();
            assert_eq!(elected(&e), [part_row("w", 0, 0)], "{e:?}");
            pinned_to(&rt, &root, "w", 0, preferred as u32).await;
            // The metadata leader stops; another takes over, and the pin stays while its voter is away.
            let mut nodes = nodes;
            let gone = nodes.remove(&leader).expect("the metadata leader");
            gone.handle().stop();
            gone.join().await.unwrap();
            rt.sleep(TICK * 300).await;
            assert_eq!(native_partition(&rt, &root, "w", 0).await.1, preferred as u32, "waits for its voter");
            assert_ne!(leader_of(&nodes, &voters, g).map(|(l, _)| l), Some(preferred));
            // Back: it takes over, and the new metadata leader releases the pin.
            rt.net().reconnect(&format!("n{preferred}"));
            led_by(&rt, &nodes, &voters, g, preferred).await;
            pinned_to(&rt, &root, "w", 0, 0).await;
            stop_all(nodes).await;
        })
    });
}

/// ADR 0160: an election on a partition an operator pinned to a voter that does not lead yet writes nothing: the
/// operator's pin is not turned into an election's, and it is never released once its voter leads.
#[test]
fn an_election_leaves_an_operators_pin_as_it_is() {
    lotse_sim::check_few_seeds(2, |seed| {
        Sim::new(seed).run(|rt| async move {
            let nodes = cluster(&rt, |_| Default::default()).await;
            let root = cluster_admin(&rt);
            cluster_version_is(&rt, &root, lotse_proto::cluster_version::of(0, 5)).await;
            let voters = [2, 3, 4];
            let g = placed_stream(&rt, &root, &nodes, "q", &voters).await;
            keep_on(&rt, &root, "q", &voters).await;
            let leader = metadata_leader(&rt, &nodes).await;
            let led = leader_of(&nodes, &voters, g).map(|(l, _)| l);
            // A voter that leads neither the partition nor the metadata group, cut off so it cannot take over.
            let to = *voters.iter().find(|v| Some(**v) != led && **v != leader).expect("a third voter");
            rt.net().isolate(&format!("n{to}"));
            root.move_leader("q", 0, Some(to)).await.unwrap();
            pinned_to(&rt, &root, "q", 0, to as u32).await;
            let mut alice = acl_admin(&rt, "k", &format!("n{leader}:9092"), "alice", "alice-pw");
            let e = alice.elect_leaders(1, 0, Some(vec![("q", vec![0])])).await.unwrap();
            assert_eq!(elected(&e), [part_row("q", 0, 0)], "the hand-over under way: {e:?}");
            // Back: it leads, and the operator's pin stays through many passes.
            rt.net().reconnect(&format!("n{to}"));
            led_by(&rt, &nodes, &voters, g, to).await;
            rt.sleep(TICK * 500).await;
            assert_eq!(native_partition(&rt, &root, "q", 0).await.1, to as u32, "an operator's pin stays");
            stop_all(nodes).await;
        })
    });
}

// Group configs over Kafka's config requests: resource type 32 in DescribeConfigs, IncrementalAlterConfigs,
// AlterConfigs and ListConfigResources, on the native AlterGroupConfigs and the metadata state (Kafka 4.4.0's
// ConfigHelper, ControllerApis and ConfigAdminManager).

/// Kafka's config resource type of a group.
const GROUP: i8 = 32;
/// Kafka's config sources: the broker's static config (Lotse's cluster file), and a group's own value.
const STATIC_BROKER_CONFIG: i8 = 4;
const GROUP_CONFIG: i8 = 8;
/// Kafka's config type of an INT.
const CONFIG_TYPE_INT: i8 = 3;
/// Kafka's ACL operations `DESCRIBE_CONFIGS` and `ALTER_CONFIGS`.
const DESCRIBE_CONFIGS_OP: i8 = 10;
const ALTER_CONFIGS_OP: i8 = 11;

/// One node for the default tenant at cluster version 0.5 with these share group defaults in its cluster file, a
/// native client and a Kafka connection as alice.
async fn group_configs_node(
    rt: &SimRuntime,
    share_defaults: lotse_server::KafkaGroupDefaults,
) -> (Node<SimRuntime>, Client<SimRuntime>, SimConn) {
    rt.net().verify_peers(true);
    let host = rt.node("n1").with_identity(Some(PeerIdentity::Node(1)));
    let mut config = config_with(vec![listener(lotse_server::DEFAULT_TENANT)]);
    config.kafka =
        Some(KafkaConfig { port: None, listeners: vec![listener(lotse_server::DEFAULT_TENANT)], share_defaults });
    let node = Node::start(host, config, |_| Nothing).await.unwrap();
    rt.sleep(TICK * 50).await;
    let root = native(rt, "admin", "alice", "alice-pw", lotse_server::DEFAULT_TENANT);
    cluster_version_is(rt, &root, lotse_proto::cluster_version::of(0, 5)).await;
    let conn = kafka_as(rt, "c1", KAFKA_ADDR, "alice", "alice-pw").await;
    (node, root, conn)
}

/// `IncrementalAlterConfigs` v1 of one group: `(name, operation, value)`.
async fn alter_group_incrementally(
    conn: &SimConn,
    id: i32,
    group: &str,
    ops: &[(&str, i8, Option<&str>)],
    validate_only: bool,
) -> (i16, Option<String>) {
    let configs = ops
        .iter()
        .map(|(n, op, v)| incremental::AlterableConfig {
            name: n.to_string(),
            config_operation: *op,
            value: v.map(str::to_string),
            ..Default::default()
        })
        .collect();
    let resources = vec![incremental::AlterConfigsResource {
        resource_type: GROUP,
        resource_name: group.into(),
        configs,
        ..Default::default()
    }];
    send(conn, 44, 1, id, 1, &IncrementalAlterConfigsRequest { resources, validate_only, ..Default::default() }).await;
    let r: IncrementalAlterConfigsResponse = answer(conn, id, 1, true).await;
    assert_eq!(r.responses.len(), 1, "{r:?}");
    assert_eq!((r.responses[0].resource_type, r.responses[0].resource_name.as_str()), (GROUP, group));
    (r.responses[0].error_code, r.responses[0].error_message.clone())
}

/// `AlterConfigs` v2 of one group: the group's configs become these.
async fn alter_group_legacy(
    conn: &SimConn,
    id: i32,
    group: &str,
    set: &[(&str, Option<&str>)],
) -> (i16, Option<String>) {
    let configs = set
        .iter()
        .map(|(n, v)| AlterableConfig { name: n.to_string(), value: v.map(str::to_string), ..Default::default() })
        .collect();
    let resources =
        vec![AlterConfigsResource { resource_type: GROUP, resource_name: group.into(), configs, ..Default::default() }];
    send(conn, 33, 2, id, 2, &AlterConfigsRequest { resources, validate_only: false, ..Default::default() }).await;
    let r: AlterConfigsResponse = answer(conn, id, 2, true).await;
    assert_eq!(r.responses.len(), 1, "{r:?}");
    assert_eq!((r.responses[0].resource_type, r.responses[0].resource_name.as_str()), (GROUP, group));
    (r.responses[0].error_code, r.responses[0].error_message.clone())
}

/// `DescribeConfigs` v4 of one group with its synonyms.
async fn describe_group_with_synonyms(conn: &SimConn, id: i32, group: &str) -> DescribeConfigsResult {
    let resources = vec![DescribeConfigsResource {
        resource_type: GROUP,
        resource_name: group.into(),
        configuration_keys: None,
        ..Default::default()
    }];
    let req = DescribeConfigsRequest { resources, include_synonyms: true, ..Default::default() };
    send(conn, 32, 4, id, 4, &req).await;
    let mut r: DescribeConfigsResponse = answer(conn, id, 4, true).await;
    assert_eq!(r.results.len(), 1, "{r:?}");
    r.results.remove(0)
}

/// A config's value and source as `DescribeConfigs` shows it.
fn shown(r: &DescribeConfigsResult, name: &str) -> (Option<String>, i8) {
    let c = kafka_config(r, name);
    (c.value.clone(), c.config_source)
}

/// Kafka's synonyms of a config: name, value, source.
fn synonyms_of(r: &DescribeConfigsResult, name: &str) -> Vec<(String, Option<String>, i8)> {
    kafka_config(r, name).synonyms.iter().map(|s| (s.name.clone(), s.value.clone(), s.source)).collect()
}

#[test]
fn incremental_alter_configs_sets_a_share_group_config_and_describe_shows_its_source() {
    lotse_sim::check_few_seeds(2, |seed| {
        Sim::new(seed).run(|rt| async move {
            let defaults = lotse_server::KafkaGroupDefaults { delivery_count_limit: Some(7), ..Default::default() };
            let (node, root, conn) = group_configs_node(&rt, defaults).await;
            let ops = [
                ("share.record.lock.duration.ms", SET, Some("45000")),
                ("share.isolation.level", SET, Some("read_committed")),
            ];
            assert_eq!(alter_group_incrementally(&conn, 4, "workers", &ops, false).await, (0, None));

            let d = describe_configs(&conn, 5, GROUP, "workers").await;
            assert_eq!((d.error_code, d.resource_type, d.resource_name.as_str()), (0, GROUP, "workers"));
            assert_eq!(shown(&d, "share.record.lock.duration.ms"), (Some("45000".into()), GROUP_CONFIG));
            assert_eq!(shown(&d, "share.isolation.level"), (Some("read_committed".into()), GROUP_CONFIG));
            // The cluster file's default, as a broker's static config; Kafka's own default.
            assert_eq!(shown(&d, "share.delivery.count.limit"), (Some("7".into()), STATIC_BROKER_CONFIG));
            assert_eq!(shown(&d, "share.partition.max.record.locks"), (Some("2000".into()), DEFAULT_CONFIG));
            assert_eq!(shown(&d, "share.auto.offset.reset"), (Some("latest".into()), DEFAULT_CONFIG));
            let c = kafka_config(&d, "share.record.lock.duration.ms");
            assert_eq!((c.config_type, c.read_only, c.is_sensitive), (CONFIG_TYPE_INT, false, false));
            assert!(c.synonyms.is_empty(), "synonyms only when asked for");
            // Internal configs are listed only when set for the group, as Kafka's createResponseConfig does.
            assert!(d.configs.iter().all(|c| c.name != "consumer.assignor.offload.enable"), "{d:?}");
            assert_eq!(d.configs.len(), 21, "Kafka's 27 group configs less its 6 internal ones");

            // With synonyms: the group's value, then the broker's (by its broker name), then Kafka's default.
            let d = describe_group_with_synonyms(&conn, 6, "workers").await;
            assert_eq!(
                synonyms_of(&d, "share.record.lock.duration.ms"),
                [
                    ("share.record.lock.duration.ms".to_string(), Some("45000".to_string()), GROUP_CONFIG),
                    ("group.share.record.lock.duration.ms".to_string(), Some("30000".to_string()), DEFAULT_CONFIG),
                ]
            );
            assert_eq!(
                synonyms_of(&d, "share.delivery.count.limit"),
                [
                    ("group.share.delivery.count.limit".to_string(), Some("7".to_string()), STATIC_BROKER_CONFIG),
                    ("group.share.delivery.count.limit".to_string(), Some("5".to_string()), DEFAULT_CONFIG),
                ]
            );
            assert_eq!(
                synonyms_of(&d, "share.auto.offset.reset"),
                [("share.auto.offset.reset".to_string(), Some("latest".to_string()), DEFAULT_CONFIG)],
                "no broker synonym: Kafka's default under the group config's own name"
            );

            // A native client reads what the Kafka client set.
            let native = root.describe_group_configs(&["workers"]).await.unwrap();
            let lock = native[0].configs.iter().find(|c| c.key == "share.record.lock.duration.ms").unwrap();
            assert_eq!((lock.value.as_deref(), lock.source), (Some("45000"), lotse_proto::group_config_source::GROUP));

            // Deleted: back to the default.
            let ops = [("share.record.lock.duration.ms", DELETE, None)];
            assert_eq!(alter_group_incrementally(&conn, 7, "workers", &ops, false).await.0, 0);
            let d = describe_configs(&conn, 8, GROUP, "workers").await;
            assert_eq!(shown(&d, "share.record.lock.duration.ms"), (Some("30000".into()), DEFAULT_CONFIG));
            assert_eq!(shown(&d, "share.isolation.level"), (Some("read_committed".into()), GROUP_CONFIG));
            stop(node).await;
        })
    });
}

#[test]
fn an_unknown_group_config_key_is_invalid_config_40() {
    lotse_sim::check_few_seeds(2, |seed| {
        Sim::new(seed).run(|rt| async move {
            let (node, _root, conn) = group_configs_node(&rt, Default::default()).await;
            let (code, why) = alter_group_incrementally(&conn, 4, "workers", &[("nope", SET, Some("1"))], false).await;
            assert_eq!((code, why.as_deref()), (INVALID_CONFIG, Some("Unknown group config name: nope")));
            // No group config is a list in Kafka's config schema: APPEND and SUBTRACT are refused for all.
            let ops = [("streams.rack.aware.assignment.tags", APPEND, Some("zone"))];
            let (code, why) = alter_group_incrementally(&conn, 5, "workers", &ops, false).await;
            assert_eq!(
                (code, why.as_deref()),
                (
                    INVALID_CONFIG,
                    Some("Can't APPEND to key streams.rack.aware.assignment.tags because its type is not LIST.")
                )
            );
            // Checked as Kafka's broker checks a request before it forwards it.
            let ops = [("share.delivery.count.limit", SET, Some("3")), ("share.delivery.count.limit", DELETE, None)];
            let (code, why) = alter_group_incrementally(&conn, 6, "workers", &ops, false).await;
            assert_eq!((code, why.as_deref()), (INVALID_REQUEST, Some("Error due to duplicate config keys")));
            let ops = [("share.delivery.count.limit", SET, None)];
            let (code, why) = alter_group_incrementally(&conn, 7, "workers", &ops, false).await;
            assert_eq!(
                (code, why.as_deref()),
                (INVALID_REQUEST, Some("Null value not supported for : share.delivery.count.limit"))
            );
            let (code, why) =
                alter_group_incrementally(&conn, 8, "", &[("share.delivery.count.limit", SET, Some("3"))], false).await;
            assert_eq!((code, why.as_deref()), (INVALID_REQUEST, Some("Default group resources are not allowed.")));
            let d = describe_configs(&conn, 9, GROUP, "workers").await;
            assert_eq!(shown(&d, "share.delivery.count.limit"), (Some("5".into()), DEFAULT_CONFIG), "nothing written");
            stop(node).await;
        })
    });
}

#[test]
fn a_value_out_of_range_is_invalid_config() {
    lotse_sim::check_few_seeds(2, |seed| {
        Sim::new(seed).run(|rt| async move {
            let (node, _root, conn) = group_configs_node(&rt, Default::default()).await;
            for (i, (key, value)) in [
                ("share.delivery.count.limit", "11"),
                ("share.record.lock.duration.ms", "999"),
                ("share.isolation.level", "serializable"),
                ("share.partition.max.record.locks", "many"),
            ]
            .into_iter()
            .enumerate()
            {
                let (code, why) =
                    alter_group_incrementally(&conn, 4 + i as i32, "workers", &[(key, SET, Some(value))], false).await;
                assert_eq!(code, INVALID_CONFIG, "{key}={value}: {why:?}");
                assert!(why.is_some_and(|w| !w.is_empty()), "Kafka's message says why");
            }
            // One bad value refuses the whole resource: the good one is not written either.
            let ops = [
                ("share.isolation.level", SET, Some("read_committed")),
                ("share.delivery.count.limit", SET, Some("1")),
            ];
            assert_eq!(alter_group_incrementally(&conn, 10, "workers", &ops, false).await.0, INVALID_CONFIG);
            let d = describe_configs(&conn, 11, GROUP, "workers").await;
            assert_eq!(shown(&d, "share.isolation.level"), (Some("read_uncommitted".into()), DEFAULT_CONFIG));
            stop(node).await;
        })
    });
}

#[test]
fn validate_only_changes_nothing() {
    lotse_sim::check_few_seeds(2, |seed| {
        Sim::new(seed).run(|rt| async move {
            let (node, root, conn) = group_configs_node(&rt, Default::default()).await;
            let ops = [("share.delivery.count.limit", SET, Some("3"))];
            assert_eq!(alter_group_incrementally(&conn, 4, "workers", &ops, true).await, (0, None));
            let bad = [("share.delivery.count.limit", SET, Some("30"))];
            assert_eq!(alter_group_incrementally(&conn, 5, "workers", &bad, true).await.0, INVALID_CONFIG);
            rt.sleep(TICK * 20).await;
            let d = describe_configs(&conn, 6, GROUP, "workers").await;
            assert_eq!(shown(&d, "share.delivery.count.limit"), (Some("5".into()), DEFAULT_CONFIG));
            let native = root.describe_group_configs(&["workers"]).await.unwrap();
            assert!(native[0].configs.iter().all(|c| c.source != lotse_proto::group_config_source::GROUP));
            stop(node).await;
        })
    });
}

#[test]
fn a_principal_without_alter_configs_on_the_group_gets_30() {
    lotse_sim::check_few_seeds(2, |seed| {
        Sim::new(seed).run(|rt| async move {
            let (node, root, _conn) = group_configs_node(&rt, Default::default()).await;
            audit_on(&rt, &root).await;
            let bob = user_binding("bob", role::CONSUMER, lotse_server::DEFAULT_TENANT);
            root.alter_role_bindings(vec![bob], Vec::new()).await.unwrap();
            rt.sleep(TICK * 20).await;
            let b = kafka_as(&rt, "c2", KAFKA_ADDR, "bob", "bob-pw").await;
            let ops = [("share.delivery.count.limit", SET, Some("3"))];
            assert_eq!(alter_group_incrementally(&b, 4, "workers", &ops, false).await.0, GROUP_AUTHORIZATION_FAILED);
            assert_eq!(
                alter_group_incrementally(&b, 5, "workers", &ops, true).await.0,
                GROUP_AUTHORIZATION_FAILED,
                "validating needs the same right"
            );
            // Authorization comes before the configs are judged, as Kafka's controller orders it.
            let bad = [("nope", SET, Some("1"))];
            assert_eq!(alter_group_incrementally(&b, 6, "workers", &bad, false).await.0, GROUP_AUTHORIZATION_FAILED);
            assert_eq!(
                alter_group_legacy(&b, 7, "workers", &[("share.delivery.count.limit", Some("3"))]).await.0,
                GROUP_AUTHORIZATION_FAILED
            );
            assert!(denied_in_audit(&rt, &root, "user:bob", "AlterGroupConfigs", "workers").await, "audited");
            // A consumer may describe the group's configs; dave, with no binding, may not.
            let d = describe_configs(&b, 8, GROUP, "workers").await;
            assert_eq!(
                (d.error_code, shown(&d, "share.delivery.count.limit")),
                (0, (Some("5".into()), DEFAULT_CONFIG))
            );
            let dave = kafka_as(&rt, "c3", KAFKA_ADDR, "dave", "dave-pw").await;
            let d = describe_configs(&dave, 9, GROUP, "workers").await;
            assert_eq!((d.error_code, d.configs.len()), (GROUP_AUTHORIZATION_FAILED, 0));
            // An ACL allowing ALTER_CONFIGS on the group lets dave change it.
            let mut admin = acl_admin(&rt, "k", KAFKA_ADDR, "alice", "alice-pw");
            let created = admin
                .create_acls(
                    3,
                    vec![creation(k::GROUP, "workers", k::LITERAL, "User:dave", ALTER_CONFIGS_OP, k::ALLOW)],
                )
                .await
                .unwrap();
            assert!(created.results.iter().all(|r| r.error_code == 0), "{created:?}");
            rt.sleep(TICK * 20).await;
            assert_eq!(alter_group_incrementally(&dave, 10, "workers", &ops, false).await.0, 0);
            let d = describe_configs(&b, 11, GROUP, "workers").await;
            assert_eq!(shown(&d, "share.delivery.count.limit"), (Some("3".into()), GROUP_CONFIG));
            stop(node).await;
        })
    });
}

#[test]
fn describe_of_a_group_without_configs_shows_the_defaults() {
    lotse_sim::check_few_seeds(2, |seed| {
        Sim::new(seed).run(|rt| async move {
            let (node, _root, conn) = group_configs_node(&rt, Default::default()).await;
            // Kafka answers any group id, whether or not such a group exists.
            let d = describe_configs(&conn, 4, GROUP, "never-seen").await;
            assert_eq!((d.error_code, d.configs.len()), (0, 21), "{d:?}");
            assert!(d.configs.iter().all(|c| c.config_source == DEFAULT_CONFIG), "{d:?}");
            assert_eq!(shown(&d, "share.delivery.count.limit"), (Some("5".into()), DEFAULT_CONFIG));
            assert_eq!(shown(&d, "streams.assignor.name"), (None, DEFAULT_CONFIG), "Kafka's null default");
            let d = describe_configs(&conn, 5, GROUP, "").await;
            assert_eq!(
                (d.error_code, d.error_message.as_deref(), d.configs.len()),
                (INVALID_REQUEST, Some("Group name must not be empty"), 0)
            );
            // Internal configs show once the group sets them; the value as Kafka parses it.
            let ops = [("consumer.assignor.offload.enable", SET, Some("FALSE"))];
            assert_eq!(alter_group_incrementally(&conn, 6, "workers", &ops, false).await.0, 0);
            let d = describe_configs(&conn, 7, GROUP, "workers").await;
            assert_eq!(d.configs.len(), 22);
            assert_eq!(shown(&d, "consumer.assignor.offload.enable"), (Some("false".into()), GROUP_CONFIG));
            stop(node).await;
        })
    });
}

#[test]
fn legacy_alter_configs_replaces_a_group_s_configs() {
    lotse_sim::check_few_seeds(2, |seed| {
        Sim::new(seed).run(|rt| async move {
            let (node, _root, conn) = group_configs_node(&rt, Default::default()).await;
            let ops = [
                ("share.delivery.count.limit", SET, Some("3")),
                ("share.isolation.level", SET, Some("read_committed")),
            ];
            assert_eq!(alter_group_incrementally(&conn, 4, "workers", &ops, false).await.0, 0);
            // Kafka's controller takes a group in the legacy AlterConfigs: what it does not name goes back to the
            // default.
            assert_eq!(
                alter_group_legacy(&conn, 5, "workers", &[("share.record.lock.duration.ms", Some("20000"))]).await,
                (0, None)
            );
            let d = describe_configs(&conn, 6, GROUP, "workers").await;
            assert_eq!(shown(&d, "share.record.lock.duration.ms"), (Some("20000".into()), GROUP_CONFIG));
            assert_eq!(shown(&d, "share.delivery.count.limit"), (Some("5".into()), DEFAULT_CONFIG));
            assert_eq!(shown(&d, "share.isolation.level"), (Some("read_uncommitted".into()), DEFAULT_CONFIG));
            // A null value is refused before anything is sent, as Kafka's broker refuses it.
            let (code, why) = alter_group_legacy(&conn, 7, "workers", &[("share.delivery.count.limit", None)]).await;
            assert_eq!(
                (code, why.as_deref()),
                (INVALID_REQUEST, Some("Null value not supported for : share.delivery.count.limit"))
            );
            let (code, _) =
                alter_group_legacy(&conn, 8, "workers", &[("share.delivery.count.limit", Some("99"))]).await;
            assert_eq!(code, INVALID_CONFIG);
            let d = describe_configs(&conn, 9, GROUP, "workers").await;
            assert_eq!(shown(&d, "share.record.lock.duration.ms"), (Some("20000".into()), GROUP_CONFIG), "unchanged");
            stop(node).await;
        })
    });
}

#[test]
fn group_configs_need_0_5() {
    lotse_sim::check_few_seeds(2, |seed| {
        Sim::new(seed).run(|rt| async move {
            use lotse_proto::cluster_version::of;
            let old = lotse_server::version::Versions { release: "0.4.2".into(), oldest: of(0, 3), newest: of(0, 4) };
            let host = rt.node("n1").with_identity(Some(PeerIdentity::Node(1)));
            let node = node_at(&rt, &host, old).await;
            let root = native(&rt, "admin", "alice", "alice-pw", lotse_server::DEFAULT_TENANT);
            cluster_version_is(&rt, &root, of(0, 4)).await;
            let conn = kafka_as(&rt, "c1", KAFKA_ADDR, "alice", "alice-pw").await;
            let ops = [("share.delivery.count.limit", SET, Some("3"))];
            let (code, why) = alter_group_incrementally(&conn, 4, "workers", &ops, false).await;
            assert_eq!(code, UNSUPPORTED_VERSION, "a 0.4 node could not read the record");
            assert!(why.is_some_and(|w| w.contains("0.5")), "the refusal says from when");
            assert_eq!(alter_group_incrementally(&conn, 5, "workers", &ops, true).await.0, UNSUPPORTED_VERSION);
            assert_eq!(
                alter_group_legacy(&conn, 6, "workers", &[("share.delivery.count.limit", Some("3"))]).await.0,
                UNSUPPORTED_VERSION
            );
            // A describe reads either way: the defaults.
            let d = describe_configs(&conn, 7, GROUP, "workers").await;
            assert_eq!(
                (d.error_code, shown(&d, "share.delivery.count.limit")),
                (0, (Some("5".into()), DEFAULT_CONFIG))
            );
            stop(node).await;
        })
    });
}

#[test]
fn list_config_resources_lists_the_groups_with_configs_the_principal_may_describe() {
    lotse_sim::check_few_seeds(2, |seed| {
        Sim::new(seed).run(|rt| async move {
            let (node, root, conn) = group_configs_node(&rt, Default::default()).await;
            root.create_stream("orders", 1, 1).await.unwrap();
            let ops = [("share.delivery.count.limit", SET, Some("3"))];
            assert_eq!(alter_group_incrementally(&conn, 4, "workers", &ops, false).await.0, 0);
            assert_eq!(alter_group_incrementally(&conn, 5, "secret-batch", &ops, false).await.0, 0);
            rt.sleep(TICK * 20).await;
            let list = |types: Vec<i8>| ListConfigResourcesRequest { resource_types: types, ..Default::default() };
            let names = |r: &ListConfigResourcesResponse| -> Vec<(String, i8)> {
                r.config_resources.iter().map(|c| (c.resource_name.clone(), c.resource_type)).collect()
            };
            send(&conn, 74, 1, 6, 0, &list(vec![GROUP])).await;
            let r: ListConfigResourcesResponse = answer(&conn, 6, 1, true).await;
            let groups = vec![("secret-batch".to_string(), GROUP), ("workers".to_string(), GROUP)];
            assert_eq!((r.error_code, names(&r)), (0, groups.clone()));
            // Every type: groups first, then topics, as Kafka lists them.
            send(&conn, 74, 1, 7, 0, &list(Vec::new())).await;
            let r: ListConfigResourcesResponse = answer(&conn, 7, 1, true).await;
            let mut all = groups;
            all.push(("orders".to_string(), TOPIC));
            assert_eq!((r.error_code, names(&r)), (0, all));
            // Carol sees the whole tenant's configs through a viewer binding on `w` only: the other group is left
            // out, as a topic she may not see is.
            let carol = RoleBindingData {
                prefix: "w".into(),
                ..user_binding("carol", role::VIEWER, lotse_server::DEFAULT_TENANT)
            };
            root.alter_role_bindings(vec![carol], Vec::new()).await.unwrap();
            let mut admin = acl_admin(&rt, "k", KAFKA_ADDR, "alice", "alice-pw");
            let created = admin
                .create_acls(
                    3,
                    vec![creation(
                        k::CLUSTER,
                        "kafka-cluster",
                        k::LITERAL,
                        "User:carol",
                        DESCRIBE_CONFIGS_OP,
                        k::ALLOW,
                    )],
                )
                .await
                .unwrap();
            assert!(created.results.iter().all(|r| r.error_code == 0), "{created:?}");
            rt.sleep(TICK * 20).await;
            let c = kafka_as(&rt, "c2", KAFKA_ADDR, "carol", "carol-pw").await;
            send(&c, 74, 1, 8, 0, &list(vec![GROUP])).await;
            let r: ListConfigResourcesResponse = answer(&c, 8, 1, true).await;
            assert_eq!((r.error_code, names(&r)), (0, vec![("workers".to_string(), GROUP)]));
            stop(node).await;
        })
    });
}

// Kafka's share groups (KIP-932): the group kind `share` on the native group state, `ShareGroupHeartbeat` translated
// into the native `GroupHeartbeat` and `ShareGroupDescribe` answered from the coordinator leader's state, with Kafka's
// `simple` assignor.

use std::collections::BTreeSet;

use lotse_kafka::messages::{
    ShareGroupDescribeRequest, ShareGroupDescribeResponse, ShareGroupHeartbeatRequest, ShareGroupHeartbeatResponse,
};

/// A raw `ShareGroupHeartbeat` v1: the answer.
async fn share_heartbeat_raw(conn: &SimConn, id: i32, req: &ShareGroupHeartbeatRequest) -> ShareGroupHeartbeatResponse {
    send(conn, ShareGroupHeartbeatRequest::API_KEY, 1, id, 0, req).await;
    answer(conn, id, 1, true).await
}

/// A raw `ShareGroupDescribe` v1 of `groups`.
async fn share_group_describe(conn: &SimConn, id: i32, groups: &[&str]) -> ShareGroupDescribeResponse {
    let req =
        ShareGroupDescribeRequest { group_ids: groups.iter().map(|g| g.to_string()).collect(), ..Default::default() };
    send(conn, ShareGroupDescribeRequest::API_KEY, 1, id, 0, &req).await;
    answer(conn, id, 1, true).await
}

/// A share group member as Kafka's share consumer heartbeats: its own member id, its topic names when it joins, its
/// epoch after; the assignment as the last answer that carried one said.
#[derive(Debug)]
struct ShareMember {
    conn: SimConn,
    group: String,
    member_id: String,
    epoch: i32,
    topics: Vec<String>,
    assignment: BTreeSet<([u8; 16], i32)>,
    next: i32,
}

impl ShareMember {
    async fn new(rt: &SimRuntime, host: &str, user: (&str, &str), group: &str, topics: &[&str]) -> Self {
        let conn = kafka_as(rt, host, KAFKA_ADDR, user.0, user.1).await;
        ShareMember {
            conn,
            group: group.into(),
            member_id: format!("share-{host}"),
            epoch: 0,
            topics: topics.iter().map(|t| t.to_string()).collect(),
            assignment: BTreeSet::new(),
            next: 0,
        }
    }

    fn request(&self) -> ShareGroupHeartbeatRequest {
        ShareGroupHeartbeatRequest {
            group_id: self.group.clone(),
            member_id: self.member_id.clone(),
            member_epoch: self.epoch,
            subscribed_topic_names: (self.epoch == 0).then(|| self.topics.clone()),
            ..Default::default()
        }
    }

    async fn send(&mut self, req: &ShareGroupHeartbeatRequest) -> ShareGroupHeartbeatResponse {
        self.next += 1;
        share_heartbeat_raw(&self.conn, self.next, req).await
    }

    async fn heartbeat(&mut self) -> ShareGroupHeartbeatResponse {
        let r = self.send(&self.request()).await;
        if r.error_code == 0 {
            self.epoch = r.member_epoch;
            if let Some(a) = &r.assignment {
                self.assignment = a
                    .topic_partitions
                    .iter()
                    .flat_map(|t| t.partitions.iter().map(move |p| (t.topic_id, *p)))
                    .collect();
            }
        }
        r
    }

    async fn leave(&mut self) -> ShareGroupHeartbeatResponse {
        let req = ShareGroupHeartbeatRequest { member_epoch: -1, subscribed_topic_names: None, ..self.request() };
        self.send(&req).await
    }
}

/// Heartbeat rounds of `members` until `done` holds of their assignments; each answer a success or a code Kafka's
/// share consumer retries.
async fn share_rounds(rt: &SimRuntime, members: &mut [&mut ShareMember], done: impl Fn(&[&mut ShareMember]) -> bool) {
    for _ in 0..300 {
        for m in members.iter_mut() {
            let r = m.heartbeat().await;
            assert!(r.error_code == 0 || retriable(r.error_code), "{r:?}");
        }
        if done(members) {
            return;
        }
        rt.sleep(TICK * 2).await;
    }
    panic!("the share members did not get there: {members:?}");
}

/// How many members hold each partition.
fn holders(members: &[&mut ShareMember]) -> BTreeMap<([u8; 16], i32), usize> {
    let mut n = BTreeMap::new();
    for m in members {
        for tp in &m.assignment {
            *n.entry(*tp).or_default() += 1;
        }
    }
    n
}

#[test]
fn share_group_heartbeat_and_describe_are_in_the_api_versions_table() {
    let table = lotse_kafka::frame::api_versions_table();
    let range = |key: i16| table.iter().find(|a| a.api_key == key).map(|a| (a.min_version, a.max_version));
    assert_eq!(range(ShareGroupHeartbeatRequest::API_KEY), Some((1, 1)), "ShareGroupHeartbeat");
    assert_eq!(range(ShareGroupDescribeRequest::API_KEY), Some((1, 1)), "ShareGroupDescribe");
}

#[test]
fn a_share_group_splits_partitions_with_the_simple_assignor() {
    lotse_sim::check_few_seeds(3, |seed| {
        Sim::new(seed).run(|rt| async move {
            let (node, _root) = kip848_node(&rt).await;
            let alice = ("alice", "alice-pw");
            let mut a = ShareMember::new(&rt, "c1", alice, "workers", &["orders"]).await;
            let mut b = ShareMember::new(&rt, "c2", alice, "workers", &["orders"]).await;
            let mut c = ShareMember::new(&rt, "c3", alice, "workers", &["orders"]).await;
            share_rounds(&rt, &mut [&mut a], |m| m[0].assignment.len() == 6).await;
            // Members no more than partitions: each partition goes to one member, two each.
            share_rounds(&rt, &mut [&mut a, &mut b, &mut c], |m| {
                let h = holders(m);
                m.iter().all(|m| m.assignment.len() == 2) && h.len() == 6 && h.values().all(|&n| n == 1)
            })
            .await;
            stop(node).await;
        })
    });
}

#[test]
fn more_members_than_partitions_share_a_partition() {
    lotse_sim::check_few_seeds(3, |seed| {
        Sim::new(seed).run(|rt| async move {
            let (node, root) = kip848_node(&rt).await;
            root.create_stream("pair", 2, 1).await.unwrap();
            rt.sleep(TICK * 20).await;
            let alice = ("alice", "alice-pw");
            let mut members = Vec::new();
            for host in ["c1", "c2", "c3", "c4"] {
                members.push(ShareMember::new(&rt, host, alice, "workers", &["pair"]).await);
            }
            let mut refs: Vec<&mut ShareMember> = members.iter_mut().collect();
            // Four members, two partitions: each partition shared by two members, each member one partition.
            share_rounds(&rt, &mut refs, |m| {
                let h = holders(m);
                m.iter().all(|m| m.assignment.len() == 1) && h.len() == 2 && h.values().all(|&n| n == 2)
            })
            .await;
            stop(node).await;
        })
    });
}

#[test]
fn a_heartbeat_with_epoch_minus_one_leaves() {
    lotse_sim::check_few_seeds(3, |seed| {
        Sim::new(seed).run(|rt| async move {
            let (node, _root) = kip848_node(&rt).await;
            let alice = ("alice", "alice-pw");
            let mut a = ShareMember::new(&rt, "c1", alice, "workers", &["orders"]).await;
            let mut b = ShareMember::new(&rt, "c2", alice, "workers", &["orders"]).await;
            share_rounds(&rt, &mut [&mut a, &mut b], |m| m.iter().all(|m| m.assignment.len() == 3)).await;
            let left = b.leave().await;
            assert_eq!((left.error_code, left.member_epoch, left.member_id.as_deref()), (0, -1, Some("share-c2")));
            share_rounds(&rt, &mut [&mut a], |m| m[0].assignment.len() == 6).await;
            // A member the group does not know cannot leave it, nor a group with no members, as Kafka answers.
            let r = b.leave().await;
            assert_eq!(r.error_code, UNKNOWN_MEMBER_ID, "{r:?}");
            let mut stranger = ShareMember::new(&rt, "c3", alice, "nobody-here", &["orders"]).await;
            let r = stranger.leave().await;
            assert_eq!(r.error_code, GROUP_ID_NOT_FOUND_CODE, "{r:?}");
            // An epoch the member never had is fenced; the one before is taken, its answer may have been lost.
            let ahead = ShareGroupHeartbeatRequest { member_epoch: a.epoch + 1, ..a.request() };
            assert_eq!(a.send(&ahead).await.error_code, FENCED_MEMBER_EPOCH);
            let before = ShareGroupHeartbeatRequest { member_epoch: a.epoch - 1, ..a.request() };
            let r = a.send(&before).await;
            assert_eq!((r.error_code, r.member_epoch), (0, a.epoch), "{r:?}");
            stop(node).await;
        })
    });
}

#[test]
fn share_heartbeat_fields_are_checked_as_kafka_checks_them() {
    lotse_sim::check_few_seeds(2, |seed| {
        Sim::new(seed).run(|rt| async move {
            let (node, _root) = kip848_node(&rt).await;
            let conn = kafka_as(&rt, "c1", KAFKA_ADDR, "alice", "alice-pw").await;
            let join = ShareGroupHeartbeatRequest {
                group_id: "workers".into(),
                member_id: "m1".into(),
                member_epoch: 0,
                subscribed_topic_names: Some(vec!["orders".into()]),
                ..Default::default()
            };
            // KafkaApis: a member id empty or longer than 36 characters.
            for member_id in [String::new(), "x".repeat(37)] {
                let r = share_heartbeat_raw(&conn, 1, &ShareGroupHeartbeatRequest { member_id, ..join.clone() }).await;
                assert_eq!((r.error_code, r.member_id.as_deref()), (INVALID_REQUEST, None), "{r:?}");
            }
            // The coordinator's checks: no topics when joining, an empty rack, an epoch below −1, an empty group id.
            let checks = [
                ShareGroupHeartbeatRequest { subscribed_topic_names: None, ..join.clone() },
                ShareGroupHeartbeatRequest { subscribed_topic_names: Some(Vec::new()), ..join.clone() },
                ShareGroupHeartbeatRequest { rack_id: Some(String::new()), ..join.clone() },
                ShareGroupHeartbeatRequest { member_epoch: -2, ..join.clone() },
                ShareGroupHeartbeatRequest { group_id: String::new(), ..join.clone() },
            ];
            for (i, req) in checks.iter().enumerate() {
                let r = share_heartbeat_raw(&conn, 10 + i as i32, req).await;
                assert_eq!(r.error_code, INVALID_REQUEST, "{req:?}: {r:?}");
                assert!(r.error_message.is_some(), "{r:?}");
            }
            // A member the group does not know with an epoch above 0: no group yet, then no such member.
            let unknown = ShareGroupHeartbeatRequest { member_epoch: 3, subscribed_topic_names: None, ..join.clone() };
            assert_eq!(share_heartbeat_raw(&conn, 20, &unknown).await.error_code, GROUP_ID_NOT_FOUND_CODE);
            let r = share_heartbeat_raw(&conn, 21, &join).await;
            assert_eq!((r.error_code, r.member_id.as_deref(), r.member_epoch > 0), (0, Some("m1"), true), "{r:?}");
            let unknown = ShareGroupHeartbeatRequest { member_id: "m2".into(), ..unknown };
            assert_eq!(share_heartbeat_raw(&conn, 22, &unknown).await.error_code, UNKNOWN_MEMBER_ID);
            stop(node).await;
        })
    });
}

#[test]
fn a_share_heartbeat_to_a_consumer_group_with_members_is_group_id_not_found_69_and_the_reverse() {
    // Kafka 4.4.0 answers a heartbeat of either modern protocol for a group of the other type with GROUP_ID_NOT_FOUND
    // ("Group g is not a share group", `getOrMaybeCreateShareGroup`, and "is not a consumer group"), and a classic
    // JoinGroup for a share group with INCONSISTENT_GROUP_PROTOCOL; either way the members keep their partitions.
    lotse_sim::check_few_seeds(2, |seed| {
        Sim::new(seed).run(|rt| async move {
            let (node, _root) = kip848_node(&rt).await;
            let alice = ("alice", "alice-pw");
            let mut k = kip848(&rt, "c1", "modern", &["orders"]);
            rounds_until_split(&rt, &mut [&mut k], 6).await;
            let mut s = ShareMember::new(&rt, "c2", alice, "modern", &["orders"]).await;
            let r = s.heartbeat().await;
            assert_eq!(r.error_code, GROUP_ID_NOT_FOUND_CODE, "{r:?}");
            heartbeat_round(&mut [&mut k]).await;
            assert_eq!(k.assignment_by_id().values().map(Vec::len).sum::<usize>(), 6, "the member keeps its place");

            let mut share = ShareMember::new(&rt, "c3", alice, "shared", &["orders"]).await;
            share_rounds(&rt, &mut [&mut share], |m| m[0].assignment.len() == 6).await;
            let mut late = kip848(&rt, "c4", "shared", &["orders"]);
            assert_eq!(late.heartbeat().await.unwrap().error_code, GROUP_ID_NOT_FOUND_CODE);
            let mut classic = classic_member(&rt, "c5", "shared", 1);
            assert_eq!(classic.join().await.unwrap().error_code, INCONSISTENT_GROUP_PROTOCOL);
            // A native member is refused with the native protocol's own code.
            let native = native_conn(&rt, "nat", "n1:9000").await;
            let refused = native_join(&native, 1, "shared").await;
            assert_eq!(refused.error, lotse_proto::ErrorCode::INCONSISTENT_GROUP_PROTOCOL, "{refused:?}");
            share_rounds(&rt, &mut [&mut share], |m| m[0].assignment.len() == 6).await;
            // And a share heartbeat for a classic group with members.
            let mut c = classic_member(&rt, "c6", "old", 1);
            assert_eq!(c.join().await.unwrap().error_code, 0);
            assert_eq!(c.sync().await.unwrap().error_code, 0);
            let mut s = ShareMember::new(&rt, "c7", alice, "old", &["orders"]).await;
            assert_eq!(s.heartbeat().await.error_code, GROUP_ID_NOT_FOUND_CODE);
            assert_eq!(c.heartbeat().await.unwrap().error_code, 0, "the classic member keeps its place");
            stop(node).await;
        })
    });
}

#[test]
fn the_kind_changes_only_when_the_group_is_empty() {
    lotse_sim::check_few_seeds(2, |seed| {
        Sim::new(seed).run(|rt| async move {
            let (node, _root) = kip848_node(&rt).await;
            let alice = ("alice", "alice-pw");
            let mut k = kip848(&rt, "c1", "turns", &["orders"]);
            rounds_until_split(&rt, &mut [&mut k], 6).await;
            let left = k.leave(-1).await.unwrap();
            assert_eq!(left.error_code, 0, "{left:?}");
            // The consumer group has no members now: a share member may take the id.
            let mut s = ShareMember::new(&rt, "c2", alice, "turns", &["orders"]).await;
            share_rounds(&rt, &mut [&mut s], |m| m[0].assignment.len() == 6).await;
            let conn = kafka_as(&rt, "c3", KAFKA_ADDR, "alice", "alice-pw").await;
            let d = share_group_describe(&conn, 1, &["turns"]).await;
            assert_eq!((d.groups[0].error_code, d.groups[0].members.len()), (0, 1), "{d:?}");
            assert_eq!(s.leave().await.error_code, 0);
            // And back.
            let mut again = kip848(&rt, "c4", "turns", &["orders"]);
            rounds_until_split(&rt, &mut [&mut again], 6).await;
            stop(node).await;
        })
    });
}

#[test]
fn share_group_describe_shows_members_assignments_and_the_epoch() {
    lotse_sim::check_few_seeds(2, |seed| {
        Sim::new(seed).run(|rt| async move {
            let (node, _root) = kip848_node(&rt).await;
            let alice = ("alice", "alice-pw");
            let mut a = ShareMember::new(&rt, "c1", alice, "workers", &["orders"]).await;
            let mut b = ShareMember::new(&rt, "c2", alice, "workers", &["orders"]).await;
            share_rounds(&rt, &mut [&mut a, &mut b], |m| m.iter().all(|m| m.assignment.len() == 3)).await;
            let mut k = kip848(&rt, "c3", "consumers", &["orders"]);
            rounds_until_split(&rt, &mut [&mut k], 6).await;
            let conn = kafka_as(&rt, "c4", KAFKA_ADDR, "alice", "alice-pw").await;
            let d = share_group_describe(&conn, 1, &["workers", "consumers", "missing", ""]).await;
            let g = &d.groups[0];
            assert_eq!((g.error_code, g.group_id.as_str(), g.group_state.as_str()), (0, "workers", "Stable"), "{g:?}");
            assert_eq!(g.assignor_name, "simple");
            assert!(g.group_epoch > 0 && g.assignment_epoch == g.group_epoch, "{g:?}");
            assert_eq!(g.members.len(), 2, "{g:?}");
            let mut all = BTreeSet::new();
            for (m, mine) in g.members.iter().zip([&a, &b]) {
                assert_eq!((m.member_id.as_str(), m.member_epoch), (mine.member_id.as_str(), mine.epoch), "{m:?}");
                assert_eq!(m.subscribed_topic_names, vec!["orders".to_string()]);
                assert!(!m.client_host.is_empty(), "{m:?}");
                for t in &m.assignment.topic_partitions {
                    assert_eq!(t.topic_name, "orders");
                    all.extend(t.partitions.iter().copied());
                }
            }
            assert_eq!(all, (0..6).collect::<BTreeSet<i32>>());
            // A consumer group is not a share group, an id no group has is not found, and the empty id is invalid.
            assert_eq!(d.groups[1].error_code, GROUP_ID_NOT_FOUND_CODE, "{d:?}");
            assert_eq!(d.groups[2].error_code, GROUP_ID_NOT_FOUND_CODE, "{d:?}");
            assert_eq!(d.groups[3].error_code, INVALID_GROUP_ID, "{d:?}");
            // The other descriptions and the listing see a share group as Kafka shows it.
            let c = consumer_group_describe(&conn, 2, &["workers"]).await;
            assert_eq!(c.groups[0].error_code, GROUP_ID_NOT_FOUND_CODE, "{c:?}");
            let (code, listed) = list_groups(&conn, 3, 5, &[], &["share"]).await;
            assert_eq!(code, 0);
            assert_eq!(
                listed,
                vec![("workers".to_string(), "share".to_string(), "Stable".to_string(), "share".to_string())]
            );
            stop(node).await;
        })
    });
}

#[test]
fn read_on_the_group_and_describe_on_topics_are_checked() {
    lotse_sim::check_few_seeds(2, |seed| {
        Sim::new(seed).run(|rt| async move {
            let (node, root) = kip848_node(&rt).await;
            root.create_stream("app-in", 2, 1).await.unwrap();
            let binding = RoleBindingData {
                prefix: "app-".into(),
                ..user_binding("bob", role::CONSUMER, lotse_server::DEFAULT_TENANT)
            };
            root.alter_role_bindings(vec![binding], Vec::new()).await.unwrap();
            rt.sleep(TICK * 20).await;
            let bob = ("bob", "bob-pw");
            // READ on the group: a group outside the binding is refused.
            let mut other = ShareMember::new(&rt, "c1", bob, "other", &["app-in"]).await;
            assert_eq!(other.heartbeat().await.error_code, GROUP_AUTHORIZATION_FAILED);
            // DESCRIBE on every topic named, existing or not (ADR 0165): one the principal may not describe refuses the
            // heartbeat as a whole.
            for topics in [&["app-in", "orders"][..], &["app-in", "nope"]] {
                let mut m = ShareMember::new(&rt, "c2", bob, "app-g", topics).await;
                let r = m.heartbeat().await;
                assert_eq!((r.error_code, r.member_id.as_deref()), (TOPIC_AUTHORIZATION_FAILED, None), "{r:?}");
            }
            // A name it may describe that no stream has is kept, as Kafka keeps it.
            let mut m = ShareMember::new(&rt, "c3", bob, "app-g", &["app-in", "app-later"]).await;
            share_rounds(&rt, &mut [&mut m], |m| m[0].assignment.len() == 2).await;
            // ShareGroupDescribe needs DESCRIBE on the group, and every topic the members hold.
            let alice = ("alice", "alice-pw");
            let mut a = ShareMember::new(&rt, "c4", alice, "app-wide", &["orders"]).await;
            share_rounds(&rt, &mut [&mut a], |m| m[0].assignment.len() == 6).await;
            let conn = kafka_as(&rt, "c5", KAFKA_ADDR, "bob", "bob-pw").await;
            let d = share_group_describe(&conn, 1, &["app-g", "other", "app-wide"]).await;
            let codes: Vec<i16> = d.groups.iter().map(|g| g.error_code).collect();
            assert_eq!(codes, vec![0, GROUP_AUTHORIZATION_FAILED, TOPIC_AUTHORIZATION_FAILED], "{d:?}");
            assert!(d.groups[2].members.is_empty(), "{d:?}");

            let denied = |log: &[lotse_proto::AuditRecord], resource: &str| {
                log.iter().any(|r| r.kind == "denied" && r.principal == "user:bob" && r.resource == resource)
            };
            let mut log = Vec::new();
            for _ in 0..300 {
                log = audit_log(&root).await;
                if denied(&log, "other") && denied(&log, "orders") {
                    break;
                }
                rt.sleep(TICK * 10).await;
            }
            assert!(denied(&log, "other") && denied(&log, "orders"), "{log:?}");
            stop(node).await;
        })
    });
}

#[test]
fn heartbeat_below_cluster_version_0_5_is_unsupported_version_35() {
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
            let before = node.handle().status(COORDINATOR_GROUP).unwrap();
            let mut m = ShareMember::new(&rt, "c1", ("alice", "alice-pw"), "workers", &["orders"]).await;
            let r = m.heartbeat().await;
            assert_eq!((r.error_code, r.member_id.as_deref()), (UNSUPPORTED_VERSION, None), "{r:?}");
            rt.sleep(TICK * 50).await;
            let after = node.handle().status(COORDINATOR_GROUP).unwrap();
            assert_eq!((after.commit, after.applied), (before.commit, before.applied), "nothing was written");
            stop(node).await;
        })
    });
}

#[test]
fn consumer_offsets_of_a_share_group_are_group_id_not_found() {
    // A share group has no consumer offsets: Kafka's `ShareGroup.validateOffsetCommit`, `validateOffsetFetch` and
    // `validateOffsetDelete` answer GROUP_ID_NOT_FOUND whoever asks, a member of the group or an admin.
    lotse_sim::check_few_seeds(2, |seed| {
        Sim::new(seed).run(|rt| async move {
            let (node, _root) = kip848_node(&rt).await;
            let mut s = ShareMember::new(&rt, "c1", ("alice", "alice-pw"), "workers", &["orders"]).await;
            share_rounds(&rt, &mut [&mut s], |m| m[0].assignment.len() == 6).await;
            let mut k = kip848(&rt, "c2", "workers", &["orders"]);
            k.member_id = s.member_id.clone();
            let r = k.commit_with_epoch(10, s.epoch, &[("orders", 0, 5, None)]).await.unwrap();
            assert_eq!(commit_codes(&r), vec![GROUP_ID_NOT_FOUND_CODE], "as the member: {r:?}");
            let r = k.commit_with_epoch(10, -1, &[("orders", 0, 5, None)]).await.unwrap();
            assert_eq!(commit_codes(&r), vec![GROUP_ID_NOT_FOUND_CODE], "as an admin: {r:?}");
            let c = k.committed(Some(&[("orders", &[0])])).await.unwrap();
            assert_eq!(c.error_code, GROUP_ID_NOT_FOUND_CODE, "{c:?}");
            let conn = kafka_as(&rt, "c3", KAFKA_ADDR, "alice", "alice-pw").await;
            let (code, _) = offset_delete(&conn, 1, "workers", &[("orders", &[0])]).await;
            assert_eq!(code, GROUP_ID_NOT_FOUND_CODE);
            stop(node).await;
        })
    });
}
