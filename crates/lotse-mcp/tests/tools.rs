//! The tools against real nodes in the simulation: a cluster that requires
//! authentication, principals with different roles, and each tool run as
//! the principal its client signed in as.
//!
//! Checked: a viewer looks but cannot produce, and the refusal is the
//! broker's, as a tool result; `read_stream` stops at 100 records or 1 MiB
//! of record data; keys and values that are not UTF-8 come back as base64;
//! the destructive tools do nothing unless `confirm` names the resource;
//! invalid arguments are tool errors, never panics; ACLs, group configs and
//! deleted records go through the tools as the principal, who needs the role
//! for them; a share group is deleted like any other group.

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use lotse_auth::scram::{ScramCredential, ScramHash};
use lotse_client::{Client, ClientConfig, Credentials};
use lotse_kafka::testing::{self as kafka, ShareConsumer};
use lotse_log::LogConfig;
use lotse_mcp::{ToolResult, Tools};
use lotse_proto::{RoleBindingData, role, subject_kind};
use lotse_raft::NodeId;
use lotse_record::Batch;
use lotse_rt::{Clock, PeerIdentity};
use lotse_server::{AuthConfig, KafkaConfig, KafkaListener, Node, NodeConfig, StateMachine};
use lotse_sim::{Sim, SimRuntime};
use serde_json::{Value, json};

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
const USERS: [&str; 4] = ["root", "ta", "v", "c"];

fn config(id: NodeId) -> NodeConfig {
    let peers: BTreeMap<NodeId, String> = (1..=3).map(|i| (i, format!("n{i}:7000"))).collect();
    let users = USERS
        .iter()
        .map(|u| (u.to_string(), ScramCredential::new(ScramHash::Sha512, &format!("{u}-pw"), u.as_bytes(), 4096)))
        .collect();
    NodeConfig {
        id,
        listen: peers[&id].clone(),
        peers,
        // 1 metadata, 2 coordinator, 3 the audit log.
        groups: vec![1, 2, 3],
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
        max_batch_bytes: None,
        // Only a Kafka client makes a share group.
        kafka: Some(KafkaConfig {
            port: None,
            listeners: vec![KafkaListener {
                tenant: "shop".into(),
                port: Some(9092),
                server_names: Vec::new(),
                advertise: lotse_server::DEFAULT_ADVERTISE.into(),
                auto_create_topics: false,
            }],
            share_defaults: lotse_server::KafkaGroupDefaults {
                record_lock_duration_ms: Some(20_000),
                ..Default::default()
            },
            offsets_partitions: 1,
        }),
        audit: lotse_server::AuditConfig { group: Some(3), ..lotse_server::AuditConfig::default() },
        versions: Default::default(),
        retention: lotse_server::RetentionConfig::keep(),
        join: false,
        auth: AuthConfig {
            required: true,
            mtls: true,
            scram: true,
            users,
            admins: vec!["root".into()],
            ..AuthConfig::none()
        },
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
    for n in nodes {
        n.handle().stop();
        n.join().await.unwrap();
    }
}

/// The tools as `user`, whose resources go to `tenant`.
fn tools(rt: &SimRuntime, user: &str, tenant: &str) -> Tools<SimRuntime> {
    let client = Client::new(
        rt.node(&format!("c-{user}")),
        ClientConfig {
            retry_for: Duration::from_secs(10),
            credentials: Some(Credentials::Scram { user: user.into(), password: format!("{user}-pw") }),
            tenant: tenant.into(),
            ..ClientConfig::new((1..=3).map(|i| format!("n{i}:9000")).collect())
        },
    );
    Tools::new(Arc::new(client))
}

/// Lets the metadata group's latest change reach every node.
async fn settle(rt: &SimRuntime) {
    rt.sleep(TICK * 50).await;
}

/// A call that must succeed.
async fn ok(t: &Tools<SimRuntime>, name: &str, args: Value) -> Value {
    let r = t.call(name, args.clone()).await;
    assert!(!r.is_error, "{name} {args} failed: {}", r.text);
    assert!(!r.text.is_empty(), "{name} says what it did");
    r.structured
}

/// A call that must fail, with the error code it must name.
async fn fails(t: &Tools<SimRuntime>, name: &str, args: Value, code: &str) -> ToolResult {
    let r = t.call(name, args.clone()).await;
    assert!(r.is_error, "{name} {args} should fail: {}", r.structured);
    assert!(r.text.starts_with(&format!("{code}: ")), "{name} {args}: {}", r.text);
    assert_eq!(r.structured["error"]["code"], code, "{}", r.structured);
    r
}

fn names(list: &Value) -> Vec<String> {
    list["resources"].as_array().unwrap().iter().map(|r| r["name"].as_str().unwrap().to_string()).collect()
}

#[test]
fn a_viewer_can_look_but_not_produce() {
    lotse_sim::check_few_seeds(3, |seed| {
        Sim::new(seed).run(|rt| async move {
            let nodes = cluster(&rt).await;
            let root = tools(&rt, "root", "shop");
            // Tenants and role bindings are not tools: set them up with the
            // client directly.
            let admin = Client::new(
                rt.node("c-setup"),
                ClientConfig {
                    credentials: Some(Credentials::Scram { user: "root".into(), password: "root-pw".into() }),
                    ..ClientConfig::new((1..=3).map(|i| format!("n{i}:9000")).collect())
                },
            );
            admin.create_tenant("shop").await.unwrap();
            let bind = |who: &str, role| RoleBindingData {
                subject_kind: subject_kind::USER,
                subject: who.into(),
                role,
                tenant: "shop".into(),
                prefix: String::new(),
            };
            admin
                .alter_role_bindings(vec![bind("ta", role::TENANT_ADMIN), bind("v", role::VIEWER)], vec![])
                .await
                .unwrap();
            settle(&rt).await;

            let ta = tools(&rt, "ta", "shop");
            ok(&ta, "create_stream", json!({"name": "orders", "partitions": 2, "replication": 3})).await;
            ok(&ta, "create_queue", json!({"name": "jobs", "replication": 3})).await;
            ok(&ta, "produce", json!({"name": "orders", "records": [{"value": "o1"}]})).await;
            settle(&rt).await;

            let v = tools(&rt, "v", "shop");
            let overview = ok(&v, "cluster_overview", json!({})).await;
            assert_eq!(overview["nodes"].as_array().unwrap().len(), 3, "{overview}");
            // A viewer of one tenant is refused the upgrade state: that is "not shown", not a failure.
            assert_eq!(overview["cluster_version"], Value::Null, "{overview}");
            assert_eq!(overview["cluster_version_error"], Value::Null, "a refusal is not an error: {overview}");
            let mut seen = names(&ok(&v, "list_resources", json!({})).await);
            seen.sort();
            // The tenant has a Kafka listener, so it has an offsets topic, under its native name (ADR 0169).
            let expected = ["__consumer_offsets.shop", "jobs", "orders"].map(str::to_string);
            assert_eq!(seen, expected, "what the viewer may see");
            let stream = ok(&v, "describe_stream", json!({"name": "orders"})).await;
            assert_eq!(stream["partitions"].as_array().unwrap().len(), 2, "{stream}");
            ok(&v, "describe_queue", json!({"name": "jobs"})).await;
            ok(&v, "node_metrics", json!({})).await;
            ok(&v, "list_sessions", json!({})).await;
            ok(&v, "list_tokens", json!({})).await;

            let refused =
                fails(&v, "produce", json!({"name": "orders", "records": [{"value": "x"}]}), "UNAUTHORIZED").await;
            assert!(refused.text.len() > "UNAUTHORIZED: ".len(), "the broker's reason: {}", refused.text);
            fails(&v, "create_stream", json!({"name": "more", "partitions": 1}), "UNAUTHORIZED").await;

            // Nothing was written by the refused produce. (Offsets count Raft
            // entries too, so count the records.)
            let mut values = Vec::new();
            for partition in 0..2 {
                let read = ok(&root, "read_stream", json!({"stream": "orders", "partition": partition})).await;
                values.extend(read["records"].as_array().unwrap().iter().map(|r| r["value"].clone()));
            }
            assert_eq!(values, vec![json!("o1")], "only the tenant admin's record");
            stop(nodes).await;
        });
    });
}

#[test]
fn read_stream_stops_at_100_records_or_1_mib() {
    lotse_sim::check_few_seeds(3, |seed| {
        Sim::new(seed).run(|rt| async move {
            let nodes = cluster(&rt).await;
            let t = tools(&rt, "root", "default");
            ok(&t, "create_stream", json!({"name": "many", "partitions": 1})).await;
            for chunk in 0..3 {
                let records: Vec<Value> = (0..50).map(|i| json!({"value": format!("r{}", chunk * 50 + i)})).collect();
                ok(&t, "produce", json!({"name": "many", "records": records})).await;
            }
            // Offsets count Raft entries too: the records' offsets rise, with
            // gaps.
            let first = ok(&t, "read_stream", json!({"stream": "many", "offset": 0})).await;
            let records = first["records"].as_array().unwrap();
            assert_eq!(records.len(), 100, "at most 100 records");
            let values: Vec<String> = records.iter().map(|r| r["value"].as_str().unwrap().to_string()).collect();
            assert_eq!(values, (0..100).map(|i| format!("r{i}")).collect::<Vec<_>>());
            assert!(records.windows(2).all(|w| w[0]["offset"].as_u64() < w[1]["offset"].as_u64()));
            assert_eq!(first["limited_by"], "records");
            let next = first["next_offset"].as_u64().unwrap();
            assert!(next > records[99]["offset"].as_u64().unwrap());
            let rest = ok(&t, "read_stream", json!({"stream": "many", "offset": next})).await;
            let rest_values: Vec<&str> =
                rest["records"].as_array().unwrap().iter().map(|r| r["value"].as_str().unwrap()).collect();
            assert_eq!(rest_values.len(), 50, "the rest");
            assert_eq!(rest_values[0], "r100", "next_offset is the first record not returned");
            assert_eq!(rest["limited_by"], Value::Null);
            let tenth = records[10]["offset"].as_u64().unwrap();
            let fewer = ok(&t, "read_stream", json!({"stream": "many", "offset": tenth, "max_records": 5})).await;
            assert_eq!(fewer["records"].as_array().unwrap().len(), 5);
            assert_eq!(fewer["records"][0]["value"], "r10");
            assert_eq!(fewer["limited_by"], "records");
            let from_start = ok(&t, "read_stream", json!({"stream": "many", "time_ms": 0, "max_records": 1})).await;
            assert_eq!(from_start["records"][0]["value"], "r0", "time 0 is before every record");

            // 300,000 bytes a record: three fit in 1 MiB (1,048,576 bytes),
            // four do not.
            ok(&t, "create_stream", json!({"name": "big", "partitions": 1})).await;
            for _ in 0..5 {
                ok(&t, "produce", json!({"name": "big", "records": [{"value": "x".repeat(300_000)}]})).await;
            }
            let big = ok(&t, "read_stream", json!({"stream": "big"})).await;
            assert_eq!(big["records"].as_array().unwrap().len(), 3, "at most 1 MiB");
            assert_eq!(big["limited_by"], "bytes");
            let more = ok(&t, "read_stream", json!({"stream": "big", "offset": big["next_offset"]})).await;
            assert_eq!(more["records"].as_array().unwrap().len(), 2, "the next read goes on with the fourth");
            assert_eq!(more["limited_by"], Value::Null);
            stop(nodes).await;
        });
    });
}

#[test]
fn a_consumer_group_shows_its_members_and_lag() {
    lotse_sim::check_few_seeds(2, |seed| {
        Sim::new(seed).run(|rt| async move {
            let nodes = cluster(&rt).await;
            let t = tools(&rt, "root", "default");
            ok(&t, "create_stream", json!({"name": "events", "partitions": 1})).await;
            let ten: Vec<Value> = (0..10).map(|i| json!({"value": format!("e{i}")})).collect();
            ok(&t, "produce", json!({"name": "events", "records": ten})).await;
            let consumer = Client::new(
                rt.node("c-group"),
                ClientConfig {
                    credentials: Some(Credentials::Scram { user: "root".into(), password: "root-pw".into() }),
                    ..ClientConfig::new((1..=3).map(|i| format!("n{i}:9000")).collect())
                },
            );
            let mut member = consumer.join_group("g", &["events"], lotse_client::GroupConfig::default()).await.unwrap();
            let mut got = 0;
            for _ in 0..100 {
                got += member.poll(TICK * 10).await.unwrap().len();
                if got == 10 {
                    break;
                }
            }
            assert_eq!(got, 10, "the member read everything");
            member.commit().await.unwrap();
            let committed = member.positions()[&("events".to_string(), 0)];
            let five: Vec<Value> = (0..5).map(|i| json!({"value": format!("late {i}")})).collect();
            ok(&t, "produce", json!({"name": "events", "records": five})).await;
            member.poll(TICK).await.unwrap();
            settle(&rt).await;
            member.poll(TICK).await.unwrap();

            let latest =
                ok(&t, "list_offsets", json!({"stream": "events"})).await["partitions"][0]["latest"].as_u64().unwrap();
            let described = ok(&t, "describe_consumer_group", json!({"group_id": "g"})).await;
            let g = &described["groups"][0];
            assert_eq!(g["members"].as_array().unwrap().len(), 1, "{described}");
            assert_eq!(g["kind"], "native", "{described}");
            assert_eq!(g["members"][0]["partitions"][0]["stream"], "events", "{described}");
            assert_eq!(g["partitions"][0]["committed_offset"], committed, "{described}");
            assert_eq!(g["partitions"][0]["lag"], latest - committed, "lag is the end less the committed offset");
            assert!(latest > committed, "five records came after the commit");
            fails(&t, "describe_consumer_group", json!({"group_id": "nobody"}), "UNKNOWN_RESOURCE").await;
            let stream = ok(&t, "describe_stream", json!({"name": "events"})).await;
            assert_eq!(stream["consumer_groups"][0]["lag"], latest - committed, "{stream}");
            stop(nodes).await;
        });
    });
}

#[test]
fn exchanges_bindings_settings_and_partitions_change_through_the_tools() {
    lotse_sim::check_few_seeds(2, |seed| {
        Sim::new(seed).run(|rt| async move {
            let nodes = cluster(&rt).await;
            let t = tools(&rt, "root", "default");
            ok(&t, "create_queue", json!({"name": "eu", "configs": {"max.deliveries": "5"}})).await;
            ok(&t, "create_queue", json!({"name": "us"})).await;
            ok(&t, "declare_exchange", json!({"name": "orders", "type": "topic"})).await;
            ok(&t, "bind", json!({"exchange": "orders", "queue": "eu", "routing_key": "eu.#"})).await;
            ok(&t, "bind", json!({"exchange": "orders", "queue": "us", "routing_key": "us.#"})).await;
            settle(&rt).await;
            let sent = ok(&t, "publish", json!({"exchange": "orders", "routing_key": "eu.de", "value": "o1"})).await;
            assert_eq!(sent["routed"].as_array().unwrap().len(), 1, "{sent}");
            assert_eq!(sent["routed"][0]["queue"], "eu");
            let exchanges = ok(&t, "list_resources", json!({"kind": "exchange"})).await;
            assert_eq!(exchanges["resources"][0]["exchange_type"], "topic", "{exchanges}");
            assert_eq!(exchanges["resources"][0]["bindings"].as_array().unwrap().len(), 2, "{exchanges}");

            ok(&t, "unbind", json!({"exchange": "orders", "queue": "eu", "routing_key": "eu.#"})).await;
            settle(&rt).await;
            let dropped = ok(&t, "publish", json!({"exchange": "orders", "routing_key": "eu.de", "value": "o2"})).await;
            assert_eq!(dropped["routed"], json!([]), "no binding left for eu");
            fails(
                &t,
                "publish",
                json!({"exchange": "orders", "routing_key": "eu.de", "value": "o3", "mandatory": true}),
                "UNROUTABLE",
            )
            .await;

            // A setting that deletes nothing changes without confirm.
            ok(&t, "alter_configs", json!({"name": "eu", "set": {"ack.timeout.ms": "45000"}})).await;
            let eu = ok(&t, "describe_queue", json!({"name": "eu"})).await;
            assert_eq!(eu["configs"]["ack.timeout.ms"], "45000", "{eu}");
            // Without a dead-letter queue, a delivery limit or a lifetime drops messages.
            for args in [
                json!({"name": "eu", "set": {"max.deliveries": "7"}}),
                json!({"name": "eu", "set": {"message.ttl.ms": "1000"}}),
                json!({"name": "eu", "reset": ["max.deliveries"]}),
            ] {
                fails(&t, "alter_configs", args, "CONFIRMATION_MISMATCH").await;
            }
            ok(&t, "alter_configs", json!({"name": "eu", "set": {"max.deliveries": "7"}, "confirm": "eu"})).await;
            let eu = ok(&t, "describe_queue", json!({"name": "eu"})).await;
            assert_eq!(eu["configs"]["max.deliveries"], "7", "{eu}");
            ok(&t, "alter_configs", json!({"name": "eu", "reset": ["max.deliveries"], "confirm": "eu"})).await;
            let eu = ok(&t, "describe_queue", json!({"name": "eu"})).await;
            assert_ne!(eu["configs"]["max.deliveries"], "7", "{eu}");
            // A length limit can drop messages: without confirm nothing changes.
            for args in [
                json!({"name": "eu", "set": {"max.length": "1"}}),
                json!({"name": "eu", "set": {"max.deliveries": "3", "overflow": "drop-head"}, "confirm": "EU"}),
                json!({"name": "eu", "reset": ["max.length.bytes"]}),
            ] {
                let r = fails(&t, "alter_configs", args, "CONFIRMATION_MISMATCH").await;
                assert!(r.text.contains("can delete data"), "{}", r.text);
            }
            let eu = ok(&t, "describe_queue", json!({"name": "eu"})).await;
            assert_ne!(eu["configs"]["max.length"], "1", "{eu}");
            assert_ne!(eu["configs"]["max.deliveries"], "3", "nothing of a refused change is applied: {eu}");
            ok(&t, "alter_configs", json!({"name": "eu", "set": {"max.length": "1"}, "confirm": "eu"})).await;
            let eu = ok(&t, "describe_queue", json!({"name": "eu"})).await;
            assert_eq!(eu["configs"]["max.length"], "1", "{eu}");

            ok(&t, "create_stream", json!({"name": "s", "partitions": 1})).await;
            ok(&t, "create_partitions", json!({"name": "s", "count": 3})).await;
            fails(&t, "alter_configs", json!({"name": "s", "set": {"retention.ms": "1000"}}), "CONFIRMATION_MISMATCH")
                .await;
            ok(&t, "alter_configs", json!({"name": "s", "set": {"retention.ms": "1000"}, "confirm": "s"})).await;
            let s = ok(&t, "describe_stream", json!({"name": "s"})).await;
            assert_eq!(s["configs"]["retention.ms"], "1000", "{s}");
            // The stream's batch limit (ADR 0150): the cluster's by default, its own once set; no data goes.
            assert_eq!(s["configs"]["max.message.bytes"], "1048588", "{s}");
            ok(&t, "alter_configs", json!({"name": "s", "set": {"max.message.bytes": "2000"}})).await;
            let s = ok(&t, "describe_stream", json!({"name": "s"})).await;
            assert_eq!(s["configs"]["max.message.bytes"], "2000", "{s}");
            // The voters a leader needs in sync for new data (ADR 0150): 1 by default, at most the replicas; no data
            // goes, so no confirm.
            assert_eq!(s["configs"]["min.insync.replicas"], "1", "{s}");
            fails(&t, "alter_configs", json!({"name": "s", "set": {"min.insync.replicas": "9"}}), "INVALID_REQUEST")
                .await;
            ok(&t, "alter_configs", json!({"name": "s", "set": {"min.insync.replicas": "1"}})).await;
            settle(&rt).await;
            let offsets = ok(&t, "list_offsets", json!({"stream": "s", "time_ms": 0})).await;
            assert_eq!(offsets["partitions"].as_array().unwrap().len(), 3, "{offsets}");
            let upgrade = ok(&t, "describe_upgrade", json!({})).await;
            assert_eq!(upgrade["nodes"].as_array().unwrap().len(), 3, "{upgrade}");
            stop(nodes).await;
        });
    });
}

#[test]
fn binary_keys_and_values_come_back_as_base64() {
    lotse_sim::check_few_seeds(2, |seed| {
        Sim::new(seed).run(|rt| async move {
            let nodes = cluster(&rt).await;
            let t = tools(&rt, "root", "default");
            ok(&t, "create_stream", json!({"name": "bin", "partitions": 1})).await;
            let records = json!([
                // 0xff 0x00 and 0x80 0x81: not UTF-8.
                {"key": "/wA=", "value": "gIE=", "headers": {"h": "/w=="}, "encoding": "base64"},
                {"key": "k", "value": "plain text", "headers": {"h": "v"}},
                // Valid UTF-8 sent as base64 comes back as text.
                {"value": "aGk=", "encoding": "base64"},
            ]);
            ok(&t, "produce", json!({"name": "bin", "records": records})).await;
            let read = ok(&t, "read_stream", json!({"stream": "bin"})).await;
            let r = read["records"].as_array().unwrap();
            assert_eq!(r.len(), 3);
            assert_eq!(r[0]["encoding"], "base64", "{}", r[0]);
            assert_eq!(r[0]["key"], "/wA=");
            assert_eq!(r[0]["value"], "gIE=");
            assert_eq!(r[0]["headers"]["h"], "/w==");
            assert_eq!(r[1]["encoding"], "utf8", "{}", r[1]);
            assert_eq!(r[1]["key"], "k");
            assert_eq!(r[1]["value"], "plain text");
            assert_eq!(r[1]["headers"]["h"], "v");
            assert_eq!(r[2]["encoding"], "utf8");
            assert_eq!(r[2]["key"], Value::Null, "no key");
            assert_eq!(r[2]["value"], "hi");
            assert!(r[0]["timestamp_ms"].as_i64().unwrap() > 0, "stamped with the runtime's clock");
            stop(nodes).await;
        });
    });
}

#[test]
fn destructive_tools_need_the_name_to_confirm() {
    lotse_sim::check_few_seeds(3, |seed| {
        Sim::new(seed).run(|rt| async move {
            let nodes = cluster(&rt).await;
            let t = tools(&rt, "root", "default");
            ok(&t, "create_stream", json!({"name": "doomed", "partitions": 1})).await;
            ok(&t, "create_queue", json!({"name": "jobs"})).await;
            ok(&t, "create_queue", json!({"name": "dead"})).await;
            let three: Vec<Value> = (0..3).map(|i| json!({"value": format!("job {i}")})).collect();
            ok(&t, "produce", json!({"name": "jobs", "records": three})).await;
            settle(&rt).await;

            fails(&t, "delete_resource", json!({"name": "doomed"}), "INVALID_ARGUMENT").await;
            fails(&t, "delete_resource", json!({"name": "doomed", "confirm": "doome"}), "CONFIRMATION_MISMATCH").await;
            fails(&t, "delete_resource", json!({"name": "doomed", "confirm": "DOOMED"}), "CONFIRMATION_MISMATCH").await;
            fails(&t, "purge_queue", json!({"queue": "jobs"}), "INVALID_ARGUMENT").await;
            fails(&t, "purge_queue", json!({"queue": "jobs", "confirm": "job"}), "CONFIRMATION_MISMATCH").await;
            fails(&t, "requeue_dead_letters", json!({"queue": "dead", "confirm": "jobs"}), "CONFIRMATION_MISMATCH")
                .await;
            settle(&rt).await;
            assert!(names(&ok(&t, "list_resources", json!({})).await).contains(&"doomed".to_string()), "still there");

            // With the name, they act: all three jobs were still there.
            let purged = ok(&t, "purge_queue", json!({"queue": "jobs", "confirm": "jobs"})).await;
            assert_eq!(purged["purged"], 3, "{purged}");
            let moved = ok(&t, "requeue_dead_letters", json!({"queue": "dead", "confirm": "dead"})).await;
            assert_eq!(moved["requeued"], 0, "{moved}");
            ok(&t, "delete_resource", json!({"name": "doomed", "confirm": "doomed"})).await;
            settle(&rt).await;
            assert!(!names(&ok(&t, "list_resources", json!({})).await).contains(&"doomed".to_string()), "deleted");
            stop(nodes).await;
        });
    });
}

/// A group's member as a native client of `user`, reading `stream` from the start: polls until it has a position.
async fn member<'c>(
    rt: &SimRuntime,
    c: &'c Client<SimRuntime>,
    group: &str,
    stream: &str,
) -> lotse_client::GroupConsumer<'c, SimRuntime> {
    let mut m = c.join_group(group, &[stream], lotse_client::GroupConfig::default()).await.expect("joined");
    for _ in 0..100 {
        m.poll(TICK * 20).await.expect("polled");
        if !m.positions().is_empty() {
            break;
        }
    }
    let _ = rt;
    m
}

#[test]
fn delete_consumer_group_needs_confirm() {
    lotse_sim::check_few_seeds(3, |seed| {
        Sim::new(seed).run(|rt| async move {
            let nodes = cluster(&rt).await;
            let t = tools(&rt, "root", "default");
            ok(&t, "create_stream", json!({"name": "s", "partitions": 2})).await;
            ok(&t, "create_stream", json!({"name": "old", "partitions": 1})).await;
            ok(&t, "produce", json!({"name": "s", "records": [{"value": "a"}]})).await;
            settle(&rt).await;
            let c = Client::new(
                rt.node("c-member"),
                ClientConfig {
                    retry_for: Duration::from_secs(10),
                    credentials: Some(Credentials::Scram { user: "root".into(), password: "root-pw".into() }),
                    ..ClientConfig::new((1..=3).map(|i| format!("n{i}:9000")).collect())
                },
            );
            // Offsets of `old` from an earlier member, then a member reading `s`.
            let mut m = member(&rt, &c, "g", "old").await;
            m.commit().await.expect("committed");
            m.close().await;
            let mut m = member(&rt, &c, "g", "s").await;
            m.commit().await.expect("committed");

            fails(&t, "delete_consumer_group", json!({"group_id": "g"}), "INVALID_ARGUMENT").await;
            fails(&t, "delete_consumer_group", json!({"group_id": "g", "confirm": "G"}), "CONFIRMATION_MISMATCH").await;
            let wrong = json!({"group_id": "g", "stream": "old", "confirm": "old"});
            fails(&t, "delete_consumer_group_offsets", wrong, "CONFIRMATION_MISMATCH").await;
            // A group with a member is not deleted, and a stream it reads keeps its offsets.
            fails(&t, "delete_consumer_group", json!({"group_id": "g", "confirm": "g"}), "GROUP_NOT_EMPTY").await;
            let kept =
                ok(&t, "delete_consumer_group_offsets", json!({"group_id": "g", "stream": "s", "confirm": "g"})).await;
            assert_eq!(kept["deleted"], json!([]), "{kept}");
            let refused: Vec<&str> =
                kept["refused"].as_array().unwrap().iter().map(|p| p["error"].as_str().unwrap()).collect();
            assert_eq!(refused, ["GROUP_SUBSCRIBED_TO_TOPIC", "GROUP_SUBSCRIBED_TO_TOPIC"], "both partitions: {kept}");
            let gone = json!({"group_id": "g", "stream": "old", "partitions": [0], "confirm": "g"});
            let gone = ok(&t, "delete_consumer_group_offsets", gone).await;
            assert_eq!(gone["deleted"], json!([0]), "{gone}");
            m.close().await;
            let deleted = ok(&t, "delete_consumer_group", json!({"group_id": "g", "confirm": "g"})).await;
            assert_eq!(deleted["deleted"], true, "{deleted}");
            fails(&t, "delete_consumer_group", json!({"group_id": "g", "confirm": "g"}), "GROUP_NOT_FOUND").await;
            // A viewer may not delete the group of another.
            let v = tools(&rt, "v", "default");
            fails(&v, "delete_consumer_group", json!({"group_id": "x", "confirm": "x"}), "UNAUTHORIZED").await;
            stop(nodes).await;
        });
    });
}

#[test]
fn invalid_arguments_are_tool_errors_not_panics() {
    lotse_sim::check_few_seeds(2, |seed| {
        Sim::new(seed).run(|rt| async move {
            let nodes = cluster(&rt).await;
            let t = tools(&rt, "root", "default");
            ok(&t, "create_stream", json!({"name": "s", "partitions": 1})).await;
            let bad = [
                ("no_such_tool", json!({})),
                ("list_resources", json!([1, 2])),
                ("list_resources", json!("text")),
                ("list_resources", json!({"kind": "topic"})),
                ("list_resources", json!({"surprise": 1})),
                ("describe_stream", json!({})),
                ("describe_stream", json!({"name": 7})),
                ("create_stream", json!({"name": "x", "partitions": "three"})),
                ("create_stream", json!({"name": "x", "partitions": -1})),
                ("create_stream", json!({"name": "x", "partitions": 1, "replication": 300})),
                ("create_stream", json!({"name": "x", "partitions": 1, "configs": {"retention.ms": 5}})),
                ("read_stream", json!({"stream": "s", "offset": 0, "time_ms": 0})),
                ("read_stream", json!({"stream": "s", "max_records": 101})),
                ("read_stream", json!({"stream": "s", "max_records": 0})),
                ("read_stream", json!({"stream": "s", "partition": 4294967296u64})),
                ("produce", json!({"name": "s", "records": []})),
                ("produce", json!({"name": "s", "records": [{"value": "%%", "encoding": "base64"}]})),
                ("produce", json!({"name": "s", "records": [{"value": "v", "encoding": "latin1"}]})),
                ("produce", json!({"name": "s", "records": [{"value": "v", "colour": "red"}]})),
                ("produce", json!({"name": "s", "records": ["v"]})),
                ("declare_exchange", json!({"name": "x", "type": "bogus"})),
                ("alter_configs", json!({"name": "s"})),
                ("delete_resource", json!({"name": "s", "confirm": 1})),
            ];
            for (name, args) in bad {
                fails(&t, name, args, "INVALID_ARGUMENT").await;
            }
            // Arguments that are well formed but that the cluster refuses.
            let r = t.call("read_stream", json!({"stream": "s", "partition": 9})).await;
            assert!(r.is_error && !r.text.is_empty(), "{}", r.text);
            let r = t.call("describe_stream", json!({"name": "nowhere"})).await;
            assert!(r.is_error, "{}", r.text);
            let r = t.call("create_stream", json!({"name": "s", "partitions": 1})).await;
            assert!(r.is_error && r.text.starts_with("RESOURCE_EXISTS: "), "{}", r.text);
            stop(nodes).await;
        });
    });
}

/// Storage limits (ADR 0147): a cluster admin sets a tenant's limit and
/// reads it back with its usage; a viewer reads but sets nothing.
#[test]
fn storage_limits_are_set_and_read_through_the_tools() {
    lotse_sim::check_few_seeds(2, |seed| {
        Sim::new(seed).run(|rt| async move {
            let nodes = cluster(&rt).await;
            let root = tools(&rt, "root", "default");
            // Quotas need cluster version 0.2, which a new cluster takes
            // once every node has reported its release.
            let deadline = rt.now() + Duration::from_secs(60);
            loop {
                let up = root.call("describe_upgrade", json!({})).await;
                if up.structured["cluster_version"].as_str().is_some_and(|v| v != "0.0" && v != "0.1") {
                    break;
                }
                assert!(rt.now() < deadline, "no cluster version 0.2: {}", up.structured);
                rt.sleep(TICK * 20).await;
            }
            ok(&root, "create_stream", json!({"name": "s", "partitions": 1, "replication": 3})).await;
            ok(&root, "set_quota", json!({"tenant": "default", "bytes": 1_000_000})).await;
            ok(&root, "set_quota", json!({"tenant": "default", "prefix": "s", "bytes": 500_000})).await;
            let q = ok(&root, "describe_quotas", json!({"tenant": "default"})).await;
            let limits = q["quotas"].as_array().unwrap();
            let own = limits.iter().find(|l| l["prefix"] == "").expect("the tenant's own limit");
            assert_eq!((own["bytes"].as_u64(), own["full"].as_bool()), (Some(1_000_000), Some(false)), "{q}");
            assert!(limits.iter().any(|l| l["prefix"] == "s" && l["bytes"] == 500_000), "{q}");
            ok(&root, "set_quota", json!({"tenant": "default", "prefix": "s"})).await;
            let q = ok(&root, "describe_quotas", json!({})).await;
            assert!(!q["quotas"].as_array().unwrap().iter().any(|l| l["prefix"] == "s"), "removed: {q}");

            let admin = Client::new(
                rt.node("c-setup"),
                ClientConfig {
                    credentials: Some(Credentials::Scram { user: "root".into(), password: "root-pw".into() }),
                    ..ClientConfig::new((1..=3).map(|i| format!("n{i}:9000")).collect())
                },
            );
            let viewer = RoleBindingData {
                subject_kind: subject_kind::USER,
                subject: "v".into(),
                role: role::VIEWER,
                tenant: "default".into(),
                prefix: String::new(),
            };
            admin.alter_role_bindings(vec![viewer], vec![]).await.unwrap();
            settle(&rt).await;
            let v = tools(&rt, "v", "default");
            ok(&v, "describe_quotas", json!({})).await;
            fails(&v, "set_quota", json!({"tenant": "default", "prefix": "x.", "bytes": 1}), "UNAUTHORIZED").await;
            stop(nodes).await;
        });
    });
}

/// Rates and connection limits (ADR 0148): a cluster admin sets a
/// tenant's rate, a user's rate and a connection limit, and reads them
/// back; a viewer reads but sets nothing.
#[test]
fn rates_and_connection_limits_are_set_and_read_through_the_tools() {
    lotse_sim::check_few_seeds(2, |seed| {
        Sim::new(seed).run(|rt| async move {
            let nodes = cluster(&rt).await;
            let root = tools(&rt, "root", "default");
            // Limits need cluster version 0.3, which a new cluster takes
            // once every node has reported its release.
            let deadline = rt.now() + Duration::from_secs(60);
            loop {
                let up = root.call("describe_upgrade", json!({})).await;
                if up.structured["cluster_version"].as_str().is_some_and(|v| v == "0.3" || v == "0.4" || v == "0.5") {
                    break;
                }
                assert!(rt.now() < deadline, "no cluster version 0.3: {}", up.structured);
                rt.sleep(TICK * 20).await;
            }
            ok(&root, "set_rate", json!({"tenant": "default", "in_bytes_per_second": 1_000_000})).await;
            ok(&root, "set_rate", json!({"tenant": "default", "user": "v", "out_bytes_per_second": 5_000})).await;
            ok(&root, "set_connection_limit", json!({"connections": 100})).await;
            ok(&root, "set_connection_limit", json!({"group": "ops", "connections": 5})).await;
            settle(&rt).await;
            let l = ok(&root, "describe_limits", json!({"tenant": "default"})).await;
            let rates = l["rates"].as_array().unwrap();
            let own =
                rates.iter().find(|r| r["user"].is_null() && r["group"].is_null()).expect("the tenant's own rate");
            assert_eq!(
                (own["in_bytes_per_second"].as_u64(), own["out_bytes_per_second"].as_u64()),
                (Some(1_000_000), None),
                "{l}"
            );
            assert!(rates.iter().any(|r| r["user"] == "v" && r["out_bytes_per_second"] == 5_000), "{l}");
            let conns = l["connection_limits"].as_array().unwrap();
            assert!(conns.iter().any(|c| c["group"] == "ops" && c["connections"] == 5), "{l}");
            fails(
                &root,
                "set_rate",
                json!({"tenant": "default", "user": "a", "group": "b", "in_bytes_per_second": 1}),
                "INVALID_ARGUMENT",
            )
            .await;
            ok(&root, "set_rate", json!({"tenant": "default", "user": "v"})).await;
            settle(&rt).await;
            let l = ok(&root, "describe_limits", json!({})).await;
            assert!(!l["rates"].as_array().unwrap().iter().any(|r| r["user"] == "v"), "removed: {l}");

            let admin = Client::new(
                rt.node("c-setup"),
                ClientConfig {
                    credentials: Some(Credentials::Scram { user: "root".into(), password: "root-pw".into() }),
                    ..ClientConfig::new((1..=3).map(|i| format!("n{i}:9000")).collect())
                },
            );
            let viewer = RoleBindingData {
                subject_kind: subject_kind::USER,
                subject: "v".into(),
                role: role::VIEWER,
                tenant: "default".into(),
                prefix: String::new(),
            };
            admin.alter_role_bindings(vec![viewer], vec![]).await.unwrap();
            settle(&rt).await;
            let v = tools(&rt, "v", "default");
            let mine = ok(&v, "describe_limits", json!({})).await;
            let conns = mine["connection_limits"].as_array().unwrap();
            assert!(conns.iter().all(|c| c["group"].is_null()), "v is not in ops: {mine}");
            fails(&v, "set_rate", json!({"tenant": "default", "user": "x", "in_bytes_per_second": 1}), "UNAUTHORIZED")
                .await;
            fails(&v, "set_connection_limit", json!({"connections": 1}), "UNAUTHORIZED").await;
            stop(nodes).await;
        });
    });
}

/// `describe_audit` reads the audit log as the signed-in principal: the
/// cluster admin sees the changes made, a viewer is refused (ADR 0149).
#[test]
fn describe_audit_reads_as_the_principal() {
    lotse_sim::check_few_seeds(2, |seed| {
        Sim::new(seed).run(|rt| async move {
            let nodes = cluster(&rt).await;
            let root = tools(&rt, "root", "default");
            let deadline = rt.now() + Duration::from_secs(60);
            loop {
                let up = root.call("describe_upgrade", json!({})).await;
                if up.structured["cluster_version"].as_str().is_some_and(|v| v == "0.4" || v == "0.5") {
                    break;
                }
                assert!(rt.now() < deadline, "no cluster version 0.4: {}", up.structured);
                rt.sleep(TICK * 20).await;
            }
            ok(&root, "create_stream", json!({"name": "audited", "partitions": 1, "replication": 1})).await;
            let mut found = Value::Null;
            for _ in 0..100 {
                let a = ok(&root, "describe_audit", json!({"kind": "change", "limit": 50})).await;
                if a["events"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .any(|e| e["action"] == "create_stream" && e["resource"] == "audited")
                {
                    found = a;
                    break;
                }
                rt.sleep(TICK * 10).await;
            }
            let e = found["events"]
                .as_array()
                .expect("the change arrived")
                .iter()
                .find(|e| e["resource"] == "audited")
                .unwrap()
                .clone();
            assert_eq!(e["principal"], "user:root");
            assert!(found["next"].as_u64().is_some(), "{found}");
            fails(&tools(&rt, "v", "default"), "describe_audit", json!({}), "UNAUTHORIZED").await;
            stop(nodes).await;
        });
    });
}

/// Waits until the cluster runs at version 0.5, which ACLs and deleted
/// records need, as reported through the tools.
async fn at_0_5(rt: &SimRuntime, root: &Tools<SimRuntime>) {
    let deadline = rt.now() + Duration::from_secs(60);
    loop {
        let up = root.call("describe_upgrade", json!({})).await;
        if up.structured["cluster_version"].as_str() == Some("0.5") {
            return;
        }
        assert!(rt.now() < deadline, "no cluster version 0.5: {}", up.structured);
        rt.sleep(TICK * 20).await;
    }
}

/// Tenants `shop` and `lab`; in `shop` the tenant admin `ta`, the viewer `v`
/// and the consumer `c`. Returns the tools as `root`, a cluster admin.
async fn acl_tenants(rt: &SimRuntime) -> Tools<SimRuntime> {
    let root = tools(rt, "root", "shop");
    at_0_5(rt, &root).await;
    let admin = Client::new(
        rt.node("c-setup"),
        ClientConfig {
            retry_for: Duration::from_secs(10),
            credentials: Some(Credentials::Scram { user: "root".into(), password: "root-pw".into() }),
            ..ClientConfig::new((1..=3).map(|i| format!("n{i}:9000")).collect())
        },
    );
    admin.create_tenant("shop").await.unwrap();
    admin.create_tenant("lab").await.unwrap();
    let bind = |who: &str, role| RoleBindingData {
        subject_kind: subject_kind::USER,
        subject: who.into(),
        role,
        tenant: "shop".into(),
        prefix: String::new(),
    };
    admin
        .alter_role_bindings(
            vec![bind("ta", role::TENANT_ADMIN), bind("v", role::VIEWER), bind("c", role::CONSUMER)],
            vec![],
        )
        .await
        .unwrap();
    settle(rt).await;
    root
}

fn acl(tenant: &str, principal: &str, name: &str, operation: &str, permission: &str) -> Value {
    json!({
        "tenant": tenant,
        "resource_type": "topic",
        "resource_name": name,
        "principal": principal,
        "operation": operation,
        "permission": permission,
    })
}

/// The ACLs `describe_acls` lists for `args`, each as `principal operation
/// permission name`.
async fn listed(t: &Tools<SimRuntime>, args: Value) -> Vec<String> {
    let d = ok(t, "describe_acls", args).await;
    d["acls"]
        .as_array()
        .unwrap()
        .iter()
        .map(|a| {
            format!(
                "{} {} {} {}",
                a["principal"].as_str().unwrap(),
                a["operation"].as_str().unwrap(),
                a["permission"].as_str().unwrap(),
                a["resource_name"].as_str().unwrap()
            )
        })
        .collect()
}

#[test]
fn describe_acls_lists_the_tenants_acls() {
    lotse_sim::check_few_seeds(2, |seed| {
        Sim::new(seed).run(|rt| async move {
            let nodes = cluster(&rt).await;
            let root = acl_tenants(&rt).await;
            ok(&root, "create_acl", acl("shop", "User:alice", "orders", "read", "allow")).await;
            ok(&root, "create_acl", acl("shop", "User:bob", "pay", "write", "deny")).await;
            ok(&root, "create_acl", acl("lab", "User:alice", "orders", "read", "allow")).await;
            settle(&rt).await;
            let mut all = listed(&root, json!({"tenant": "shop"})).await;
            all.sort();
            assert_eq!(all, ["User:alice read allow orders", "User:bob write deny pay"], "shop's only");
            assert_eq!(listed(&root, json!({"tenant": "lab"})).await, ["User:alice read allow orders"]);
            let bob = listed(&root, json!({"tenant": "shop", "principal": "User:bob"})).await;
            assert_eq!(bob, ["User:bob write deny pay"], "a filter narrows it");
            let denies = listed(&root, json!({"tenant": "shop", "permission": "deny"})).await;
            assert_eq!(denies, ["User:bob write deny pay"]);
            let d = ok(&root, "describe_acls", json!({"tenant": "shop", "principal": "User:alice"})).await;
            assert_eq!(
                d["acls"][0],
                json!({"resource_type": "topic", "resource_name": "orders", "pattern": "literal",
                       "principal": "User:alice", "host": "*", "operation": "read", "permission": "allow"}),
                "every field by name"
            );
            // The tenant admin of shop reads shop's, not lab's; a viewer neither.
            assert_eq!(listed(&tools(&rt, "ta", "shop"), json!({"tenant": "shop"})).await.len(), 2);
            fails(&tools(&rt, "ta", "shop"), "describe_acls", json!({"tenant": "lab"}), "UNAUTHORIZED").await;
            fails(&tools(&rt, "v", "shop"), "describe_acls", json!({"tenant": "shop"}), "UNAUTHORIZED").await;
            fails(&root, "describe_acls", json!({"tenant": "shop", "operation": "peek"}), "INVALID_ARGUMENT").await;
            fails(&root, "describe_acls", json!({"tenant": "shop", "pattern": "match"}), "INVALID_ARGUMENT").await;
            stop(nodes).await;
        });
    });
}

#[test]
fn create_acl_then_describe() {
    lotse_sim::check_few_seeds(2, |seed| {
        Sim::new(seed).run(|rt| async move {
            let nodes = cluster(&rt).await;
            let root = acl_tenants(&rt).await;
            let ta = tools(&rt, "ta", "shop");
            ok(&ta, "create_stream", json!({"name": "orders", "partitions": 1, "replication": 3})).await;
            ok(&ta, "produce", json!({"name": "orders", "records": [{"value": "a"}]})).await;
            // The tenant admin makes a deny for themselves, with a prefix: their own writes are refused after it.
            let deny = json!({
                "tenant": "shop", "resource_type": "topic", "resource_name": "ord", "pattern": "prefixed",
                "principal": "User:ta", "operation": "write", "permission": "deny",
            });
            let made = ok(&ta, "create_acl", deny).await;
            assert_eq!(made["acl"]["pattern"], "prefixed", "{made}");
            assert_eq!(made["acl"]["host"], "*", "the default host: {made}");
            assert_eq!(listed(&root, json!({"tenant": "shop"})).await, ["User:ta write deny ord"]);
            settle(&rt).await;
            fails(&ta, "produce", json!({"name": "orders", "records": [{"value": "b"}]}), "UNAUTHORIZED").await;
            // The same entry again changes nothing.
            ok(&root, "create_acl", acl("shop", "User:v", "orders", "write", "allow")).await;
            ok(&root, "create_acl", acl("shop", "User:v", "orders", "write", "allow")).await;
            assert_eq!(listed(&root, json!({"tenant": "shop", "principal": "User:v"})).await.len(), 1);
            // An entry that could never match is refused by the broker, a name the tool does not know by the tool.
            fails(&root, "create_acl", acl("shop", "Group:*", "orders", "read", "allow"), "INVALID_REQUEST").await;
            fails(&root, "create_acl", acl("shop", "User:v", "orders", "read", "maybe"), "INVALID_ARGUMENT").await;
            stop(nodes).await;
        });
    });
}

#[test]
fn a_consumer_cannot_create_an_acl() {
    lotse_sim::check_few_seeds(2, |seed| {
        Sim::new(seed).run(|rt| async move {
            let nodes = cluster(&rt).await;
            let root = acl_tenants(&rt).await;
            let c = tools(&rt, "c", "shop");
            let refused =
                fails(&c, "create_acl", acl("shop", "User:c", "orders", "all", "allow"), "UNAUTHORIZED").await;
            assert!(refused.text.len() > "UNAUTHORIZED: ".len(), "the broker's reason: {}", refused.text);
            fails(&c, "describe_acls", json!({"tenant": "shop"}), "UNAUTHORIZED").await;
            ok(&root, "create_acl", acl("shop", "User:c", "orders", "read", "allow")).await;
            let gone = json!({"tenant": "shop", "principal": "User:c", "resource_type": "topic",
                              "resource_name": "orders", "confirm": "User:c orders"});
            fails(&c, "delete_acls", gone, "UNAUTHORIZED").await;
            settle(&rt).await;
            assert_eq!(listed(&root, json!({"tenant": "shop"})).await, ["User:c read allow orders"], "nothing changed");
            stop(nodes).await;
        });
    });
}

#[test]
fn delete_acls_needs_confirm_naming_the_principal() {
    lotse_sim::check_few_seeds(2, |seed| {
        Sim::new(seed).run(|rt| async move {
            let nodes = cluster(&rt).await;
            let root = acl_tenants(&rt).await;
            ok(&root, "create_acl", acl("shop", "User:alice", "orders", "read", "allow")).await;
            ok(&root, "create_acl", acl("shop", "User:alice", "orders", "write", "allow")).await;
            ok(&root, "create_acl", acl("shop", "User:alice", "pay", "read", "allow")).await;
            ok(&root, "create_acl", acl("shop", "User:bob", "orders", "read", "allow")).await;
            let alice = |confirm: Option<&str>| {
                let mut a = json!({"tenant": "shop", "principal": "User:alice", "resource_type": "topic",
                                   "resource_name": "orders"});
                if let Some(c) = confirm {
                    a["confirm"] = json!(c);
                }
                a
            };
            fails(&root, "delete_acls", alice(None), "INVALID_ARGUMENT").await;
            for wrong in
                ["User:alice", "orders", "User:bob orders", "User:alice pay", "user:alice orders", "User:alice  orders"]
            {
                fails(&root, "delete_acls", alice(Some(wrong)), "CONFIRMATION_MISMATCH").await;
            }
            settle(&rt).await;
            assert_eq!(listed(&root, json!({"tenant": "shop"})).await.len(), 4, "nothing removed");
            // With the principal and the name, alice's two entries on orders go; her entry on pay and bob's stay.
            let removed = ok(&root, "delete_acls", alice(Some("User:alice orders"))).await;
            assert_eq!(removed["removed"].as_array().unwrap().len(), 2, "{removed}");
            let mut left = listed(&root, json!({"tenant": "shop"})).await;
            left.sort();
            assert_eq!(left, ["User:alice read allow pay", "User:bob read allow orders"]);
            // A narrower delete: only an operation that is not there, nothing removed.
            let mut write = alice(Some("User:alice pay"));
            write["resource_name"] = json!("pay");
            write["operation"] = json!("write");
            let none = ok(&root, "delete_acls", write).await;
            assert_eq!(none["removed"], json!([]), "{none}");
            stop(nodes).await;
        });
    });
}

#[test]
fn delete_acls_removes_only_the_pattern_its_confirm_shows() {
    lotse_sim::check_few_seeds(2, |seed| {
        Sim::new(seed).run(|rt| async move {
            let nodes = cluster(&rt).await;
            let root = acl_tenants(&rt).await;
            let prefixed = |operation: &str| {
                let mut a = acl("shop", "User:alice", "orders", operation, "allow");
                a["pattern"] = json!("prefixed");
                a
            };
            ok(&root, "create_acl", acl("shop", "User:alice", "orders", "read", "allow")).await;
            ok(&root, "create_acl", prefixed("read")).await;
            ok(&root, "create_acl", prefixed("write")).await;
            let patterns = |acls: Value| -> Vec<String> {
                let mut p: Vec<String> = acls["acls"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .map(|a| format!("{} {}", a["pattern"].as_str().unwrap(), a["operation"].as_str().unwrap()))
                    .collect();
                p.sort();
                p
            };
            let delete = |pattern: Option<&str>, confirm: &str| {
                let mut a = json!({"tenant": "shop", "principal": "User:alice", "resource_type": "topic",
                                   "resource_name": "orders", "confirm": confirm});
                if let Some(p) = pattern {
                    a["pattern"] = json!(p);
                }
                a
            };
            // Any and match would remove more than the confirm shows: refused, nothing removed.
            for wide in ["any", "match"] {
                let r = fails(&root, "delete_acls", delete(Some(wide), "User:alice orders"), "INVALID_ARGUMENT").await;
                assert!(r.text.contains("literal") && r.text.contains("prefixed"), "{}", r.text);
            }
            // Prefixed entries need the * in confirm; the plain name is refused.
            fails(&root, "delete_acls", delete(Some("prefixed"), "User:alice orders"), "CONFIRMATION_MISMATCH").await;
            // A literal delete's confirm has no *.
            fails(&root, "delete_acls", delete(None, "User:alice orders*"), "CONFIRMATION_MISMATCH").await;
            settle(&rt).await;
            let all = ok(&root, "describe_acls", json!({"tenant": "shop"})).await;
            assert_eq!(patterns(all), ["literal read", "prefixed read", "prefixed write"], "nothing removed");
            // Without pattern, only the literal entry goes; the prefixed ones stay.
            let removed = ok(&root, "delete_acls", delete(None, "User:alice orders")).await;
            assert_eq!(patterns(json!({"acls": removed["removed"]})), ["literal read"], "{removed}");
            let left = ok(&root, "describe_acls", json!({"tenant": "shop"})).await;
            assert_eq!(patterns(left), ["prefixed read", "prefixed write"]);
            // With pattern prefixed and the * in confirm, the prefixed ones go.
            ok(&root, "create_acl", acl("shop", "User:alice", "orders", "write", "allow")).await;
            let removed = ok(&root, "delete_acls", delete(Some("prefixed"), "User:alice orders*")).await;
            assert_eq!(patterns(json!({"acls": removed["removed"]})), ["prefixed read", "prefixed write"], "{removed}");
            let left = ok(&root, "describe_acls", json!({"tenant": "shop"})).await;
            assert_eq!(patterns(left), ["literal write"], "the literal entry stays");
            stop(nodes).await;
        });
    });
}

#[test]
fn delete_records_needs_confirm_naming_the_stream() {
    lotse_sim::check_few_seeds(2, |seed| {
        Sim::new(seed).run(|rt| async move {
            let nodes = cluster(&rt).await;
            let root = acl_tenants(&rt).await;
            let ta = tools(&rt, "ta", "shop");
            ok(&ta, "create_stream", json!({"name": "events", "partitions": 1, "replication": 3})).await;
            let three: Vec<Value> = (0..3).map(|i| json!({"value": format!("e{i}")})).collect();
            ok(&ta, "produce", json!({"name": "events", "records": three})).await;
            let offsets = ok(&ta, "list_offsets", json!({"stream": "events", "partition": 0})).await;
            let latest = offsets["partitions"][0]["latest"].as_u64().unwrap();
            let earliest = offsets["partitions"][0]["earliest"].as_u64().unwrap();

            fails(&ta, "delete_records", json!({"stream": "events", "partition": 0}), "INVALID_ARGUMENT").await;
            for wrong in ["event", "Events", "shop", "0"] {
                let args = json!({"stream": "events", "partition": 0, "confirm": wrong});
                fails(&ta, "delete_records", args, "CONFIRMATION_MISMATCH").await;
            }
            let read = ok(&ta, "read_stream", json!({"stream": "events", "partition": 0, "offset": earliest})).await;
            assert_eq!(read["records"].as_array().unwrap().len(), 3, "nothing deleted: {read}");
            // A viewer may not; past the high watermark is refused.
            let v = tools(&rt, "v", "shop");
            fails(
                &v,
                "delete_records",
                json!({"stream": "events", "partition": 0, "confirm": "events"}),
                "UNAUTHORIZED",
            )
            .await;
            let past = json!({"stream": "events", "partition": 0, "offset": latest + 1, "confirm": "events"});
            fails(&ta, "delete_records", past, "OFFSET_OUT_OF_RANGE").await;

            let deleted =
                ok(&ta, "delete_records", json!({"stream": "events", "partition": 0, "confirm": "events"})).await;
            assert_eq!(deleted["log_start"], latest, "everything committed: {deleted}");
            let after = ok(&ta, "list_offsets", json!({"stream": "events", "partition": 0})).await;
            assert_eq!(after["partitions"][0]["earliest"], latest, "the log starts there: {after}");
            let _ = root;
            stop(nodes).await;
        });
    });
}

/// What `describe_group_configs` says of `key` in `group`: value and source.
async fn group_config(t: &Tools<SimRuntime>, group: &str, key: &str) -> (Value, String) {
    let d = ok(t, "describe_group_configs", json!({"group": group})).await;
    assert_eq!(d["group"], group, "{d}");
    let found: Vec<&Value> = d["configs"].as_array().unwrap().iter().filter(|c| c["key"] == key).collect();
    assert_eq!(found.len(), 1, "{key} once: {d}");
    (found[0]["value"].clone(), found[0]["source"].as_str().unwrap().to_string())
}

#[test]
fn set_group_config_then_describe_with_its_source() {
    const LIMIT: &str = "share.delivery.count.limit";
    const DEAD: &str = "errors.deadletterqueue.topic.name";
    lotse_sim::check_few_seeds(2, |seed| {
        Sim::new(seed).run(|rt| async move {
            let nodes = cluster(&rt).await;
            let _root = acl_tenants(&rt).await;
            let ta = tools(&rt, "ta", "shop");
            let from = |v: &str, source: &str| (json!(v), source.to_string());
            assert_eq!(group_config(&ta, "g", LIMIT).await, from("5", "kafka"), "Kafka's default");
            let lock = group_config(&ta, "g", "share.record.lock.duration.ms").await;
            assert_eq!(lock, from("20000", "cluster"), "the cluster file's default");

            // Lowering the limit and naming a dead-letter topic need no confirm.
            let set = ok(&ta, "set_group_config", json!({"group": "g", "key": LIMIT, "value": "3"})).await;
            assert_eq!(set, json!({"group": "g", "key": LIMIT, "value": "3"}));
            ok(&ta, "set_group_config", json!({"group": "g", "key": DEAD, "value": "dlq.jobs"})).await;
            assert_eq!(group_config(&ta, "g", LIMIT).await, from("3", "group"), "one key leaves the other");
            assert_eq!(group_config(&ta, "g", DEAD).await, from("dlq.jobs", "group"));
            assert_eq!(group_config(&ta, "other", LIMIT).await, from("5", "kafka"), "only that group");

            // Without a value the config returns to its default.
            let reset = ok(&ta, "set_group_config", json!({"group": "g", "key": LIMIT})).await;
            assert_eq!(reset["value"], Value::Null, "{reset}");
            assert_eq!(group_config(&ta, "g", LIMIT).await, from("5", "kafka"));
            assert_eq!(group_config(&ta, "g", DEAD).await, from("dlq.jobs", "group"), "the other stays");

            // Whom only an ACL lets alter the group's configs names no other dead-letter topic, but takes it away.
            let acl = json!({"tenant": "shop", "resource_type": "group", "resource_name": "g", "principal": "User:c",
                             "operation": "alter_configs", "permission": "allow"});
            ok(&ta, "create_acl", acl).await;
            rt.sleep(Duration::from_secs(1)).await;
            let c = tools(&rt, "c", "shop");
            ok(&c, "set_group_config", json!({"group": "g", "key": LIMIT, "value": "5"})).await;
            let other = json!({"group": "g", "key": DEAD, "value": "dlq.mine"});
            let refused = fails(&c, "set_group_config", other, "UNAUTHORIZED").await;
            assert!(refused.text.contains(DEAD), "says why: {}", refused.text);
            ok(&c, "set_group_config", json!({"group": "g", "key": DEAD, "value": "dlq.jobs"})).await;
            assert_eq!(group_config(&ta, "g", DEAD).await, from("dlq.jobs", "group"));
            ok(&c, "set_group_config", json!({"group": "g", "key": DEAD})).await;
            assert_eq!(group_config(&ta, "g", DEAD).await, from("", "kafka"));
            ok(&c, "set_group_config", json!({"group": "g", "key": LIMIT})).await;

            // What Kafka would refuse is refused with the broker's reason; a value is a string.
            for (key, value) in [(LIMIT, "many"), (LIMIT, "0"), ("share.no.such.key", "1")] {
                let r = fails(
                    &ta,
                    "set_group_config",
                    json!({"group": "g", "key": key, "value": value}),
                    "INVALID_REQUEST",
                )
                .await;
                assert!(r.text.contains(key), "names the key: {}", r.text);
            }
            fails(&ta, "set_group_config", json!({"group": "g", "key": LIMIT, "value": 3}), "INVALID_ARGUMENT").await;
            fails(&ta, "set_group_config", json!({"group": "g", "value": "3"}), "INVALID_ARGUMENT").await;
            fails(&ta, "set_group_config", json!({"group": "", "key": LIMIT, "value": "3"}), "INVALID_REQUEST").await;
            fails(&ta, "describe_group_configs", json!({"group": ""}), "INVALID_REQUEST").await;
            fails(&ta, "describe_group_configs", json!({}), "INVALID_ARGUMENT").await;
            assert_eq!(group_config(&ta, "g", LIMIT).await, from("5", "kafka"), "nothing changed");
            stop(nodes).await;
        });
    });
}

#[test]
fn set_group_config_is_refused_without_the_role() {
    const LIMIT: &str = "share.delivery.count.limit";
    lotse_sim::check_few_seeds(2, |seed| {
        Sim::new(seed).run(|rt| async move {
            let nodes = cluster(&rt).await;
            let root = acl_tenants(&rt).await;
            // A viewer and a consumer of shop read the configs and set none.
            for user in ["v", "c"] {
                let t = tools(&rt, user, "shop");
                let set = json!({"group": "g", "key": LIMIT, "value": "3"});
                fails(&t, "set_group_config", set, "UNAUTHORIZED").await;
                fails(&t, "set_group_config", json!({"group": "g", "key": LIMIT}), "UNAUTHORIZED").await;
                assert_eq!(group_config(&t, "g", LIMIT).await, (json!("5"), "kafka".to_string()), "{user}");
            }
            // Someone with no role in the tenant reads none either.
            let lab = tools(&rt, "v", "lab");
            fails(&lab, "describe_group_configs", json!({"group": "g"}), "UNAUTHORIZED").await;
            assert_eq!(group_config(&root, "g", LIMIT).await, (json!("5"), "kafka".to_string()), "nothing set");
            stop(nodes).await;
        });
    });
}

/// A share group (KIP-932) is one of the groups `delete_consumer_group`
/// deletes: refused while it has a member, then gone.
#[test]
fn delete_consumer_group_deletes_a_share_group() {
    lotse_sim::check_few_seeds(2, |seed| {
        Sim::new(seed).run(|rt| async move {
            let nodes = cluster(&rt).await;
            let root = acl_tenants(&rt).await;
            ok(&root, "create_stream", json!({"name": "work", "partitions": 1, "replication": 3})).await;
            settle(&rt).await;
            let brokers = (1..=3).map(|i| format!("n{i}:9092")).collect();
            let mut m =
                ShareConsumer::new(rt.node("c-share"), kafka::Config::new(brokers, "root", "root-pw"), "sg", &["work"]);
            for _ in 0..100 {
                let _ = m.heartbeat().await;
                if !m.assignment().is_empty() {
                    break;
                }
                rt.sleep(TICK * 5).await;
            }
            assert_eq!(m.assignment(), [("work".to_string(), 0)], "a member of the share group");
            let described = ok(&root, "describe_consumer_group", json!({"group_id": "sg"})).await;
            let g = &described["groups"][0];
            assert_eq!((g["kind"].as_str(), g["total_lag"].is_null()), (Some("share"), true), "{described}");
            let delete = json!({"group_id": "sg", "confirm": "sg"});
            fails(&root, "delete_consumer_group", json!({"group_id": "sg", "confirm": "s"}), "CONFIRMATION_MISMATCH")
                .await;
            fails(&root, "delete_consumer_group", delete.clone(), "GROUP_NOT_EMPTY").await;
            assert_eq!(m.leave().await.expect("left").error_code, 0);
            assert_eq!(ok(&root, "delete_consumer_group", delete.clone()).await["deleted"], true);
            fails(&root, "delete_consumer_group", delete, "GROUP_NOT_FOUND").await;
            stop(nodes).await;
        });
    });
}
