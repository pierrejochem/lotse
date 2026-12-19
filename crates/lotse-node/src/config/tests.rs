use super::*;

const THREE: &str = r#"
[cluster]
data_dir = "/var/lib/lotse/node-{id}"

[[node]]
id = 1
peer = "10.0.0.1:7000"
client = "10.0.0.1:9000"
peer_bind = "0.0.0.0:7000"

[[node]]
id = 2
peer = "10.0.0.2:7000"
client = "broker-2.example:9000"

[[node]]
id = 3
peer = "[fd00::3]:7000"
client = "[fd00::3]:9000"

[tls]
ca = "/etc/lotse/ca.pem"
cert = "/etc/lotse/node-{id}.pem"
key = "/etc/lotse/node-{id}.key"

[retention]
bytes = 1073741824

[auth]
admins = ["alice"]
tenants = ["shop"]
"#;

fn err(text: &str) -> String {
    ClusterFile::parse(text, "test.toml").unwrap_err().to_string()
}

#[test]
fn a_cluster_file_becomes_each_nodes_configuration() {
    let f = ClusterFile::parse(THREE, "test.toml").unwrap();
    let c = f.node_config(1).unwrap();
    assert_eq!(c.listen, "0.0.0.0:7000", "it listens where peer_bind says");
    assert_eq!(c.peers[&1], "10.0.0.1:7000", "and is dialled at its peer address");
    assert_eq!(c.peers.len(), 3);
    assert_eq!(c.client_listen.as_deref(), Some("10.0.0.1:9000"));
    assert_eq!(c.client_addrs[&2], "broker-2.example:9000");
    assert_eq!(c.groups, vec![METADATA_GROUP, COORDINATOR_GROUP, AUDIT_GROUP]);
    assert_eq!((c.metadata, c.coordinator), (Some(METADATA_GROUP), Some(COORDINATOR_GROUP)));
    assert!(c.streams.is_empty() && c.queues.is_empty() && c.exchanges.is_empty(), "resources come at runtime");
    assert_eq!(c.tick, Duration::from_millis(10));
    assert_eq!(c.retention.ms, lotse_server::RetentionConfig::default().ms, "the default age");
    assert_eq!(c.retention.bytes, Some(1 << 30));
    assert!(c.auth.required && c.auth.mtls && c.auth.scram, "secure unless the file says otherwise");
    assert!(c.auth.tokens, "access tokens sign in unless the file says otherwise");
    assert_eq!(c.auth.admins, vec!["alice".to_string()]);
    assert_eq!(f.data_dir(2), PathBuf::from("/var/lib/lotse/node-2"));
    let (ca, cert, key) = f.tls_paths(3).unwrap();
    assert_eq!(
        (ca.to_str().unwrap(), cert.to_str().unwrap(), key.to_str().unwrap()),
        ("/etc/lotse/ca.pem", "/etc/lotse/node-3.pem", "/etc/lotse/node-3.key")
    );
    assert!(f.node_config(4).unwrap_err().to_string().contains("1, 2, 3"));
}

#[test]
fn the_compaction_map_has_a_default_and_may_be_set() {
    let c = ClusterFile::parse(THREE, "t").unwrap().node_config(1).unwrap();
    assert_eq!(c.retention.compaction_map_bytes, lotse_server::DEFAULT_COMPACTION_MAP_BYTES);
    let set = format!("{THREE}\n[compaction]\nmap_bytes = 1048576\n");
    let c = ClusterFile::parse(&set, "t").unwrap().node_config(1).unwrap();
    assert_eq!(c.retention.compaction_map_bytes, 1 << 20);
    assert!(ClusterFile::parse(&format!("{THREE}\n[compaction]\nmap = 1\n"), "t").is_err(), "an unknown key");
}

#[test]
fn the_disk_limit_has_a_default_and_takes_bytes_or_a_share() {
    use lotse_server::FreeLimit;
    let c = ClusterFile::parse(THREE, "t").unwrap().node_config(1).unwrap();
    assert_eq!(c.disk_free_limit, FreeLimit::default());
    let limit = |v: &str| {
        let f = ClusterFile::parse(&format!("{THREE}\n[disk]\nfree_limit = {v}\n"), "t")?;
        Ok::<_, ConfigError>(f.node_config(1)?.disk_free_limit)
    };
    let bytes = |b| FreeLimit { bytes: b, permille: 0 };
    assert_eq!(limit("2147483648").unwrap(), bytes(2 << 30));
    assert_eq!(limit("\"2GiB\"").unwrap(), bytes(2 << 30));
    assert_eq!(limit("\"500 MB\"").unwrap(), bytes(500_000_000));
    assert_eq!(limit("\"5%\"").unwrap(), FreeLimit { bytes: 0, permille: 50 });
    assert_eq!(limit("\"2.5 %\"").unwrap(), FreeLimit { bytes: 0, permille: 25 });
    assert_eq!(limit("0").unwrap(), FreeLimit::OFF);
    for bad in ["\"5 apples\"", "\"101%\"", "\"2.55%\"", "\"-1GB\"", "\"99999999999TB\"", "-1"] {
        assert!(limit(bad).is_err(), "{bad}");
    }
}

#[test]
fn the_disk_is_read_every_second_unless_set() {
    let c = ClusterFile::parse(THREE, "t").unwrap().node_config(1).unwrap();
    assert_eq!(c.disk_check_interval, lotse_server::DEFAULT_DISK_CHECK_INTERVAL);
    let read = |v: &str| {
        let f = ClusterFile::parse(&format!("{THREE}\n[disk]\ncheck_interval_ms = {v}\n"), "t")?;
        Ok::<_, ConfigError>(f.node_config(1)?.disk_check_interval)
    };
    assert_eq!(read("250").unwrap(), std::time::Duration::from_millis(250));
    for bad in ["0", "9", "60001"] {
        assert!(read(bad).is_err(), "{bad}");
    }
}

#[test]
fn producers_have_defaults_and_may_be_set() {
    let c = ClusterFile::parse(THREE, "t").unwrap().node_config(1).unwrap();
    assert_eq!(c.max_producers, lotse_server::DEFAULT_MAX_PRODUCERS);
    assert_eq!(c.producer_expiration, lotse_server::DEFAULT_PRODUCER_EXPIRATION);
    let set = format!("{THREE}\n[producers]\nmax = 500\nexpiration_ms = 3600000\n");
    let c = ClusterFile::parse(&set, "t").unwrap().node_config(1).unwrap();
    assert_eq!((c.max_producers, c.producer_expiration), (500, std::time::Duration::from_secs(3600)));
    for bad in ["max = 0", "expiration_ms = 0", "keep = 1"] {
        assert!(ClusterFile::parse(&format!("{THREE}\n[producers]\n{bad}\n"), "t").is_err(), "{bad}");
    }
}

#[test]
fn minus_one_means_no_limit() {
    let f = ClusterFile::parse(&THREE.replace("bytes = 1073741824", "ms = -1"), "t").unwrap();
    let c = f.node_config(2).unwrap();
    assert_eq!((c.retention.ms, c.retention.bytes), (None, None));
}

#[test]
fn files_that_could_not_run_are_refused_with_the_reason() {
    assert!(err(&THREE.replace("id = 3", "id = 2")).contains("node 2 is named twice"));
    assert!(err(&THREE.replace("id = 3", "id = 0")).contains("start at 1"));
    assert!(err(&THREE.replace("10.0.0.2:7000", "10.0.0.1:7000")).contains("used twice"));
    assert!(err(&THREE.replace("10.0.0.2:7000", "10.0.0.2")).contains("not host:port"));
    assert!(err(&THREE.replace("admins = [\"alice\"]", "")).contains("nobody could create tenants"));
    assert!(err(&THREE.replace("key = \"/etc/lotse/node-{id}.key\"", "")).contains("lotse certs"));
    assert!(err(&THREE.replace("bytes = 1073741824", "bytes = 0")).contains("retention.bytes"));
    assert!(err(&THREE.replace("[auth]", "[auth]\nmtls = false\nscram = false")).contains("nobody could sign in"));
    assert!(err(&format!("{THREE}\nsurprise = 1")).contains("surprise"), "unknown keys are refused");
    let empty = "node = []\n[cluster]\ndata_dir = \"d\"\n[tls]\nplaintext_on_loopback = true\n[auth]\nrequired = false";
    assert!(err(empty).contains("[[node]]"));
}

#[test]
fn without_tls_only_loopback_and_no_authentication() {
    let local = r#"
[cluster]
data_dir = "data/{id}"
[[node]]
id = 1
peer = "127.0.0.1:7001"
client = "localhost:9001"
[tls]
plaintext_on_loopback = true
[auth]
required = false
"#;
    let f = ClusterFile::parse(local, "t").unwrap();
    assert_eq!(f.tls_paths(1), None);
    assert!(!f.node_config(1).unwrap().auth.required);
    assert!(err(&local.replace("127.0.0.1:7001", "10.0.0.1:7001")).contains("not on loopback"));
    assert!(err(&local.replace("required = false", "admins = [\"a\"]")).contains("auth.required needs TLS"));
    assert!(
        err(&local.replace("plaintext_on_loopback = true", "plaintext_on_loopback = true\nca = \"x\""))
            .contains("choose one")
    );
    assert!(
        err(&local.replace("plaintext_on_loopback = true", "plaintext_on_loopback = true\ncrl = \"x\""))
            .contains("choose one"),
        "a revocation list without TLS would protect nothing"
    );
}

#[test]
fn hosts_and_ports() {
    assert_eq!(host_of("10.0.0.1:7000"), Some("10.0.0.1"));
    assert_eq!(host_of("[::1]:7000"), Some("::1"));
    assert_eq!(host_of("broker:7000"), Some("broker"));
    assert_eq!(host_of("broker"), None);
    assert_eq!(host_of(":7000"), None);
    assert!(is_loopback("[::1]:1") && is_loopback("127.0.0.2:1") && !is_loopback("0.0.0.0:1"));
}

#[test]
fn access_tokens_can_be_switched_off() {
    let f = ClusterFile::parse(&THREE.replace("[auth]", "[auth]\ntokens = false"), "test.toml").unwrap();
    let c = f.node_config(1).unwrap();
    assert!(!c.auth.tokens);
    assert!(!c.auth.mechanisms().contains(&"LOTSE-TOKEN".to_string()));
}

#[test]
fn groups_elect_after_a_second_unless_the_file_says_otherwise() {
    let c = ClusterFile::parse(THREE, "t").unwrap().node_config(1).unwrap();
    assert_eq!(c.election_timeout, Duration::from_secs(1));
    assert_eq!(c.heartbeat_interval, Duration::from_millis(100));
    let set = |lines: &str| {
        let text = THREE.replace("data_dir = \"/var/lib/lotse/node-{id}\"", &format!("data_dir = \"d\"\n{lines}"));
        ClusterFile::parse(&text, "t").and_then(|f| f.node_config(1))
    };
    let c = set("election_timeout_ms = 300\nheartbeat_ms = 50").unwrap();
    assert_eq!((c.election_timeout, c.heartbeat_interval), (Duration::from_millis(300), Duration::from_millis(50)));
    let refused = |lines: &str| set(lines).unwrap_err().to_string();
    assert!(refused("heartbeat_ms = 5").contains("at least cluster.tick_ms"));
    assert!(refused("election_timeout_ms = 150").contains("at least twice cluster.heartbeat_ms"));
    assert!(refused("election_timeout_ms = 200\nheartbeat_ms = 150").contains("twice"));
}

#[test]
fn segment_ms_has_a_default_and_a_floor() {
    let c = ClusterFile::parse(THREE, "t").unwrap().node_config(1).unwrap();
    assert_eq!(c.retention.segment_ms, 3_600_000, "an hour");
    let set = THREE.replace("[cluster]\n", "[cluster]\nsegment_ms = 120000\n");
    let c = ClusterFile::parse(&set, "t").unwrap().node_config(1).unwrap();
    assert_eq!(c.retention.segment_ms, 120_000);
    let short = THREE.replace("[cluster]\n", "[cluster]\nsegment_ms = 59999\n");
    assert!(err(&short).contains("segment_ms"), "{}", err(&short));
}

#[test]
fn check_interval_ms_is_read_and_bounded() {
    let c = ClusterFile::parse(THREE, "t").unwrap().node_config(1).unwrap();
    assert_eq!(c.quota_check_interval, Duration::from_secs(10), "ten seconds by default");
    let set = format!("{THREE}\n[quotas]\ncheck_interval_ms = 2000\n");
    let c = ClusterFile::parse(&set, "t").unwrap().node_config(1).unwrap();
    assert_eq!(c.quota_check_interval, Duration::from_millis(2_000));
    for bad in [999, 600_001] {
        let text = format!("{THREE}\n[quotas]\ncheck_interval_ms = {bad}\n");
        assert!(err(&text).contains("quotas.check_interval_ms"), "{}", err(&text));
    }
    assert!(ClusterFile::parse(&format!("{THREE}\n[quotas]\ninterval = 1\n"), "t").is_err(), "an unknown key");
}

#[test]
fn connections_per_ip_per_s_has_a_default_and_bounds() {
    let c = ClusterFile::parse(THREE, "t").unwrap().node_config(1).unwrap();
    assert_eq!(c.connections_per_ip_per_s, 100, "a hundred by default");
    let set = format!("{THREE}\n[limits]\nconnections_per_ip_per_s = 0\n");
    let c = ClusterFile::parse(&set, "t").unwrap().node_config(1).unwrap();
    assert_eq!(c.connections_per_ip_per_s, 0, "no limit");
    let text = format!("{THREE}\n[limits]\nconnections_per_ip_per_s = 100001\n");
    assert!(err(&text).contains("limits.connections_per_ip_per_s"), "{}", err(&text));
    assert!(ClusterFile::parse(&format!("{THREE}\n[limits]\nper_ip = 1\n"), "t").is_err(), "an unknown key");
}

#[test]
fn audit_section_parses_and_defaults() {
    let c = ClusterFile::parse(THREE, "t").unwrap().node_config(1).unwrap();
    assert_eq!(c.audit.group, Some(AUDIT_GROUP), "the audit group is group 3");
    assert!(c.groups.contains(&AUDIT_GROUP));
    assert_eq!(c.audit.retention_ms, 365 * 24 * 3_600_000, "a year by default");
    assert_eq!(c.audit.retention_bytes, None);
    let set = format!("{THREE}\n[audit]\nretention_days = 30\nretention_bytes = 1000000\n");
    let c = ClusterFile::parse(&set, "t").unwrap().node_config(1).unwrap();
    assert_eq!((c.audit.retention_ms, c.audit.retention_bytes), (30 * 24 * 3_600_000, Some(1_000_000)));
    let text = format!("{THREE}\n[audit]\nretention_days = 0\n");
    assert!(err(&text).contains("audit.retention_days"), "{}", err(&text));
    assert!(ClusterFile::parse(&format!("{THREE}\n[audit]\ndays = 1\n"), "t").is_err(), "an unknown key");
}

/// Two Kafka listeners: one on the shared port, told apart by its server name, one on a port of its own.
#[cfg(feature = "kafka")]
const KAFKA: &str = r#"
[kafka]
port = 9092

[[kafka.listener]]
tenant = "payments"
server_names = ["payments-*.kafka.example.com"]
advertise = "payments-{node}.kafka.example.com:9092"
auto_create_topics = true

[[kafka.listener]]
tenant = "billing"
port = 9093
"#;

#[cfg(feature = "kafka")]
#[test]
fn a_kafka_section_parses() {
    let c = ClusterFile::parse(&format!("{THREE}{KAFKA}"), "t").unwrap().node_config(1).unwrap();
    let kafka = c.kafka.expect("the node serves Kafka clients");
    assert_eq!(kafka.port, Some(9092));
    assert_eq!(
        kafka.listeners,
        vec![
            lotse_server::KafkaListener {
                tenant: "payments".into(),
                port: None,
                server_names: vec!["payments-*.kafka.example.com".into()],
                advertise: "payments-{node}.kafka.example.com:9092".into(),
                auto_create_topics: true,
            },
            lotse_server::KafkaListener {
                tenant: "billing".into(),
                port: Some(9093),
                server_names: Vec::new(),
                advertise: "{host}:{port}".into(),
                auto_create_topics: true,
            },
        ]
    );
    let without = ClusterFile::parse(THREE, "t").unwrap().node_config(1).unwrap();
    assert_eq!(without.kafka, None, "no [kafka] section, no Kafka listener");
    let unknown = format!("{THREE}{KAFKA}\nsni = true\n");
    assert!(ClusterFile::parse(&unknown, "t").is_err(), "an unknown key");
}

#[cfg(feature = "kafka")]
#[test]
fn two_listeners_on_one_port_need_server_names() {
    let shared = format!(
        "{THREE}\n[kafka]\nport = 9092\n\n[[kafka.listener]]\ntenant = \"payments\"\nserver_names = \
         [\"payments.kafka.example.com\"]\n\n[[kafka.listener]]\ntenant = \"billing\"\n"
    );
    let e = err(&shared);
    assert!(e.contains("server_names") && e.contains("9092"), "{e}");
    let named = shared
        .replace("tenant = \"billing\"\n", "tenant = \"billing\"\nserver_names = [\"billing.kafka.example.com\"]\n");
    ClusterFile::parse(&named, "t").expect("each listener on the shared port has its names");
    let no_port = format!("{THREE}\n[kafka]\n\n[[kafka.listener]]\ntenant = \"payments\"\n");
    assert!(err(&no_port).contains("port"), "{}", err(&no_port));
    let two_stars = named.replace("billing.kafka", "*-*.kafka");
    assert!(err(&two_stars).contains("*-*.kafka.example.com"), "{}", err(&two_stars));
}

#[cfg(feature = "kafka")]
#[test]
fn a_listener_may_name_a_tenant_not_created_yet() {
    // Tenants are created at runtime: the file names `shop` only, and the listener's tenant may come later.
    let text = format!("{THREE}\n[kafka]\n\n[[kafka.listener]]\ntenant = \"payments\"\nport = 9092\n");
    let c = ClusterFile::parse(&text, "t").unwrap().node_config(1).unwrap();
    assert_eq!(c.kafka.unwrap().listeners[0].tenant, "payments");
    let empty = text.replace("\"payments\"", "\"\"");
    assert!(err(&empty).contains("tenant"), "{}", err(&empty));
}

#[cfg(not(feature = "kafka"))]
#[test]
fn without_the_feature_kafka_is_refused() {
    let text = format!("{THREE}\n[kafka]\n\n[[kafka.listener]]\ntenant = \"payments\"\nport = 9092\n");
    assert!(err(&text).contains("this build has no Kafka support"), "{}", err(&text));
}

#[test]
fn max_batch_bytes_has_kafka_s_default_and_bounds() {
    let c = ClusterFile::parse(THREE, "t").unwrap().node_config(1).unwrap();
    assert_eq!(c.max_batch_bytes, 1_048_592, "Kafka's default max.message.bytes plus 4");
    let set = THREE.replace("[cluster]\n", "[cluster]\nmax_batch_bytes = 4194304\n");
    assert_eq!(ClusterFile::parse(&set, "t").unwrap().node_config(1).unwrap().max_batch_bytes, 4 << 20);
    // The top leaves 64 KiB of a frame for framing (ADR 0150).
    for ok in [1_048_576, 16_711_680] {
        let set = THREE.replace("[cluster]\n", &format!("[cluster]\nmax_batch_bytes = {ok}\n"));
        assert!(ClusterFile::parse(&set, "t").is_ok(), "{ok}");
    }
    for bad in [1_048_575, 16_711_681, 16_777_216] {
        let set = THREE.replace("[cluster]\n", &format!("[cluster]\nmax_batch_bytes = {bad}\n"));
        assert!(err(&set).contains("cluster.max_batch_bytes"), "{}", err(&set));
    }
}

#[cfg(feature = "kafka")]
#[test]
fn share_group_defaults_come_from_the_kafka_section() {
    // The keys belong to `[kafka]`, before its first listener.
    let keys = "share_record_lock_duration_ms = 20000\nshare_delivery_count_limit = 3\n\
                share_partition_max_record_locks = 500\nshare_session_timeout_ms = 50000\n\
                share_heartbeat_interval_ms = 6000\n";
    let with = format!("{THREE}{}", KAFKA.replacen("port = 9092\n", &format!("port = 9092\n{keys}"), 1));
    let c = ClusterFile::parse(&with, "t").unwrap().node_config(1).unwrap();
    assert_eq!(
        c.kafka.unwrap().share_defaults,
        lotse_server::KafkaGroupDefaults {
            record_lock_duration_ms: Some(20_000),
            delivery_count_limit: Some(3),
            partition_max_record_locks: Some(500),
            session_timeout_ms: Some(50_000),
            heartbeat_interval_ms: Some(6000),
        }
    );
    let none = ClusterFile::parse(&format!("{THREE}{KAFKA}"), "t").unwrap().node_config(1).unwrap();
    assert_eq!(none.kafka.unwrap().share_defaults, lotse_server::KafkaGroupDefaults::default(), "Kafka's");
    // Outside the group config's range, as Kafka's broker refuses to start.
    let short =
        format!("{THREE}{}", KAFKA.replacen("port = 9092\n", "port = 9092\nshare_record_lock_duration_ms = 1000\n", 1));
    assert!(err(&short).contains("share_record_lock_duration_ms"), "{}", err(&short));
    let many =
        format!("{THREE}{}", KAFKA.replacen("port = 9092\n", "port = 9092\nshare_delivery_count_limit = 11\n", 1));
    assert!(err(&many).contains("share.delivery.count.limit must be in the range 2 to 10"), "{}", err(&many));
}
