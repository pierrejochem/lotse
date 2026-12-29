use super::*;

fn listener(tenant: &str, port: Option<u16>, names: &[&str]) -> KafkaListener {
    KafkaListener {
        tenant: tenant.into(),
        port,
        server_names: names.iter().map(|n| n.to_string()).collect(),
        advertise: DEFAULT_ADVERTISE.into(),
        auto_create_topics: true,
    }
}

fn port(tls: bool, listeners: &[KafkaListener]) -> Port {
    Port { listeners: listeners.iter().cloned().map(Arc::new).collect(), tls }
}

fn chosen(p: &Port, name: Option<&str>) -> Option<String> {
    p.choose(name).map(|l| l.tenant.clone())
}

#[test]
fn a_star_stands_for_part_of_the_first_label() {
    assert!(matches_name("payments-*.kafka.example.com", "payments-1.kafka.example.com"));
    assert!(matches_name("payments-*.kafka.example.com", "PAYMENTS-12.Kafka.Example.com"), "DNS ignores case");
    assert!(!matches_name("payments-*.kafka.example.com", "payments-.kafka.example.com"), "at least one character");
    assert!(!matches_name("payments-*.kafka.example.com", "payments-1.x.kafka.example.com"), "never a dot");
    assert!(!matches_name("payments-*.kafka.example.com", "billing-1.kafka.example.com"));
    assert!(matches_name("*.kafka.example.com", "a.kafka.example.com"));
    assert!(!matches_name("*.kafka.example.com", "kafka.example.com"));
    assert!(matches_name("b-*-z.example.com", "b-1-z.example.com"));
    assert!(matches_name("billing.example.com", "billing.example.com"));
    assert!(!matches_name("billing.example.com", "billing.example.org"));
}

#[test]
fn patterns_are_checked() {
    for good in ["payments-*.kafka.example.com", "*.example.com", "billing.example.com", "localhost"] {
        assert!(check_pattern(good).is_ok(), "{good}");
    }
    for bad in ["*-*.example.com", "a.*.example.com", "a..example.com", "", "a_b.example.com", "a.example.com."] {
        assert!(check_pattern(bad).is_err(), "{bad}");
    }
}

#[test]
fn a_listener_advertises_each_node() {
    let mut l = listener("payments", Some(9092), &[]);
    assert_eq!(l.advertised(2, "10.0.0.2", 9092), "10.0.0.2:9092", "by default the node's host and the port");
    l.advertise = "payments-{node}.kafka.example.com:{port}".into();
    assert_eq!(l.advertised(2, "10.0.0.2", 9092), "payments-2.kafka.example.com:9092");
    for bad in ["{host}", "{host}:{node}x", "{zone}:9092", ":9092"] {
        assert!(check_advertise(bad).is_err(), "{bad}");
    }
}

#[test]
fn the_server_name_chooses_on_a_shared_port() {
    let shared = port(
        true,
        &[
            listener("payments", None, &["payments-*.kafka.example.com"]),
            listener("billing", None, &["billing.example.com"]),
        ],
    );
    assert_eq!(chosen(&shared, Some("payments-3.kafka.example.com")).as_deref(), Some("payments"));
    assert_eq!(chosen(&shared, Some("billing.example.com")).as_deref(), Some("billing"));
    assert_eq!(chosen(&shared, Some("other.example.com")), None, "no listener has the name: closed");
    assert_eq!(chosen(&shared, None), None, "no name sent: closed");
}

#[test]
fn a_listener_alone_on_its_port_serves_every_connection_there() {
    let own = port(true, &[listener("billing", Some(9093), &[])]);
    assert_eq!(chosen(&own, None).as_deref(), Some("billing"));
    assert_eq!(chosen(&own, Some("anything.example.com")).as_deref(), Some("billing"));
    // With names, alone or not, the name must match.
    let named = port(true, &[listener("billing", Some(9093), &["billing.example.com"])]);
    assert_eq!(chosen(&named, Some("other.example.com")), None);
}

#[test]
fn without_tls_the_listener_without_names_serves_a_shared_port() {
    let listeners = [listener("payments", None, &["payments.example.com"]), listener("dev", None, &[])];
    assert_eq!(chosen(&port(false, &listeners), None).as_deref(), Some("dev"));
    assert_eq!(chosen(&port(true, &listeners), None), None, "with TLS a connection without a name is closed");
    assert_eq!(chosen(&port(true, &listeners), Some("x.example.com")), None, "and one with a name no listener has");
}

#[test]
fn listeners_sharing_a_port_need_names() {
    let config = |listeners: Vec<KafkaListener>| KafkaConfig {
        port: Some(9092),
        listeners,
        share_defaults: Default::default(),
        offsets_partitions: 1,
    };
    let two = config(vec![listener("payments", None, &["payments.example.com"]), listener("billing", None, &[])]);
    let e = two.check(true).unwrap_err();
    assert!(e.contains("9092") && e.contains("billing") && e.contains("server_names"), "{e}");
    assert!(two.check(false).is_ok(), "without TLS one may go without: it serves the port");
    let both = config(vec![listener("payments", None, &[]), listener("billing", None, &[])]);
    assert!(both.check(false).is_err(), "but only one");
    let apart = config(vec![listener("payments", None, &[]), listener("billing", Some(9093), &[])]);
    assert!(apart.check(true).is_ok(), "a port of its own needs no names");
    let twice = config(vec![listener("a", None, &["x.example.com"]), listener("b", None, &["X.example.com"])]);
    assert!(twice.check(true).unwrap_err().contains("twice"));
    let portless = KafkaConfig {
        port: None,
        listeners: vec![listener("payments", None, &[])],
        share_defaults: Default::default(),
        offsets_partitions: 1,
    };
    assert!(portless.check(true).unwrap_err().contains("no port"));
    let nameless = config(vec![listener("", None, &[])]);
    assert!(nameless.check(true).unwrap_err().contains("tenant"));
}

/// A throttled connection holds only produces and fetches (ADR 0148). The transaction requests are handed to the main
/// loop in the step that reads their frame: the Kafka transactions simulation's oracle relies on it to tell when a
/// request whose answer was lost can no longer reach the coordinator (`settled` in `tests/kafka.rs`, ADR 0155). If
/// one of them is ever held, that oracle must wait for the hold too.
#[test]
fn transaction_requests_are_never_held() {
    use lotse_kafka::messages::{
        AddOffsetsToTxnRequest, AddPartitionsToTxnRequest, EndTxnRequest, InitProducerIdRequest, TxnOffsetCommitRequest,
    };
    let requests = [
        KafkaRequest::InitProducerId(InitProducerIdRequest::default()),
        KafkaRequest::AddPartitionsToTxn(AddPartitionsToTxnRequest::default()),
        KafkaRequest::AddOffsetsToTxn(AddOffsetsToTxnRequest::default()),
        KafkaRequest::TxnOffsetCommit(TxnOffsetCommitRequest::default()),
        KafkaRequest::EndTxn(EndTxnRequest::default()),
    ];
    for request in &requests {
        assert_eq!(turn(request), Turn::Free, "{request:?} is held by a throttled connection");
    }
}

/// What a pause for the byte rate out does to share requests (ADR 0148): only one that asks for data is held, and
/// none overtakes it.
#[test]
fn a_share_fetch_is_held_and_acknowledgements_only_stay_behind_it() {
    use lotse_kafka::messages::{ShareAcknowledgeRequest, ShareFetchRequest};
    let fetch = || ShareFetchRequest { max_bytes: 1, max_records: 1, ..Default::default() };
    assert_eq!(turn(&KafkaRequest::ShareFetch(fetch())), Turn::Data(Dir::Out));
    let ack = KafkaRequest::ShareAcknowledge(ShareAcknowledgeRequest::default());
    assert_eq!(turn(&ack), Turn::After(Dir::Out));
    for r in [
        ShareFetchRequest { is_renew_ack: true, ..fetch() },
        ShareFetchRequest { share_session_epoch: -1, ..fetch() },
        ShareFetchRequest { max_bytes: 0, ..fetch() },
        ShareFetchRequest { max_records: 0, ..fetch() },
    ] {
        assert_eq!(turn(&KafkaRequest::ShareFetch(r.clone())), Turn::After(Dir::Out), "{r:?}");
    }
}
