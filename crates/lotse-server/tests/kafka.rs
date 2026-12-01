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
use lotse_kafka::messages::{
    ApiVersionsRequest, ApiVersionsResponse, MetadataRequest, MetadataResponse, SaslAuthenticateRequest,
    SaslAuthenticateResponse, SaslHandshakeRequest, SaslHandshakeResponse,
};
use lotse_kafka::wire::{Decode, Encode};
use lotse_log::LogConfig;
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
const UNSUPPORTED_SASL_MECHANISM: i16 = 33;
const UNSUPPORTED_VERSION: i16 = 35;
const SASL_AUTHENTICATION_FAILED: i16 = 58;

fn auth() -> AuthConfig {
    let mut users = BTreeMap::new();
    users.insert("alice".to_string(), ScramCredential::new("alice-pw", b"salt-of-alice", 4096));
    users.insert("bob".to_string(), ScramCredential::new("bob-pw", b"salt-of-bob", 4096));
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

fn config(tenant: &str) -> NodeConfig {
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
        kafka: Some(KafkaConfig { port: None, listeners: vec![listener(tenant)] }),
        audit: lotse_server::AuditConfig { group: Some(AUDIT), ..lotse_server::AuditConfig::default() },
        versions: Default::default(),
        retention: lotse_server::RetentionConfig::keep(),
        join: false,
        auth: auth(),
    }
}

/// One node proving its id, with a Kafka listener for `tenant`, once it leads its groups.
async fn node(rt: &SimRuntime, tenant: &str) -> Node<SimRuntime> {
    rt.net().verify_peers(true);
    let host = rt.node("n1").with_identity(Some(PeerIdentity::Node(1)));
    let node = Node::start(host, config(tenant), |_| Nothing).await.unwrap();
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
            send_raw(&other, 0, 9, 1, true, &[0, 0]).await;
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
