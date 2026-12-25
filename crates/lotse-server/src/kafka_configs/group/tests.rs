use super::*;
use crate::share::{DlqConfig, Isolation, ShareConfig};

/// Kafka 4.4.0's group configs, written out from `GroupConfig.java` (the `define` and `defineInternal` calls of
/// its `CONFIG_DEF`, in order), not taken from the table under test.
const KAFKA_4_4_GROUP_CONFIGS: [&str; 27] = [
    "consumer.session.timeout.ms",
    "consumer.heartbeat.interval.ms",
    "consumer.assignment.interval.ms",
    "consumer.assignor.offload.enable",
    "share.session.timeout.ms",
    "share.heartbeat.interval.ms",
    "share.record.lock.duration.ms",
    "share.delivery.count.limit",
    "share.partition.max.record.locks",
    "share.auto.offset.reset",
    "share.isolation.level",
    "share.renew.acknowledge.enable",
    "share.assignment.interval.ms",
    "share.assignor.offload.enable",
    "streams.session.timeout.ms",
    "streams.heartbeat.interval.ms",
    "streams.num.standby.replicas",
    "streams.initial.rebalance.delay.ms",
    "streams.assignment.interval.ms",
    "streams.assignor.offload.enable",
    "streams.task.offset.interval.ms",
    "streams.num.warmup.replicas",
    "streams.rack.aware.assignment.tags",
    "streams.acceptable.recovery.lag",
    "streams.assignor.name",
    "errors.deadletterqueue.topic.name",
    "errors.deadletterqueue.copy.record.enable",
];

fn configs(pairs: &[(&str, &str)]) -> GroupConfigs {
    pairs.iter().map(|(k, v)| (k.to_string(), v.to_string())).collect()
}

#[test]
fn every_key_of_group_config_java_is_known() {
    for name in KAFKA_4_4_GROUP_CONFIGS {
        let c = config(name).unwrap_or_else(|| panic!("{name} is in the table"));
        // A default is a value the config takes.
        if let Some(d) = c.default {
            assert_eq!(validate(name, d), Ok(()), "{name}'s default {d:?}");
        }
    }
    let names: Vec<&str> = GROUP_CONFIGS.iter().map(|c| c.name).collect();
    assert_eq!(names, KAFKA_4_4_GROUP_CONFIGS, "nothing Kafka does not define, in its order");
    // `defineInternal` in Kafka: known, settable, not documented.
    let internal: Vec<&str> = GROUP_CONFIGS.iter().filter(|c| c.internal).map(|c| c.name).collect();
    assert_eq!(
        internal,
        [
            "consumer.assignor.offload.enable",
            "share.assignor.offload.enable",
            "streams.assignor.offload.enable",
            "streams.task.offset.interval.ms",
            "streams.num.warmup.replicas",
            "streams.acceptable.recovery.lag",
        ]
    );
    // Kafka's defaults for the share group's own keys, by hand.
    let default = |n| config(n).unwrap().default;
    assert_eq!(default("share.record.lock.duration.ms"), Some("30000"));
    assert_eq!(default("share.delivery.count.limit"), Some("5"));
    assert_eq!(default("share.partition.max.record.locks"), Some("2000"));
    assert_eq!(default("share.session.timeout.ms"), Some("45000"));
    assert_eq!(default("share.heartbeat.interval.ms"), Some("5000"));
    assert_eq!(default("share.auto.offset.reset"), Some("latest"));
    assert_eq!(default("share.isolation.level"), Some("read_uncommitted"));
    assert_eq!(default("share.renew.acknowledge.enable"), Some("true"));
    assert_eq!(default("errors.deadletterqueue.topic.name"), Some(""));
    assert_eq!(default("errors.deadletterqueue.copy.record.enable"), Some("false"));
    assert_eq!(default("streams.assignor.name"), None, "Kafka's null");
    assert_eq!(
        validate("share.lock.duration.ms", "30000"),
        Err(GroupConfigError::Unknown("share.lock.duration.ms".into()))
    );
    assert_eq!(GroupConfigError::Unknown("x".into()).to_string(), "Unknown group config name: x", "Kafka's message");
}

#[test]
fn a_value_out_of_range_is_refused() {
    let refused = |name: &str, value: &str| match validate(name, value) {
        Err(GroupConfigError::Invalid(m)) => m,
        other => panic!("{name}={value} gave {other:?}"),
    };
    // The type, then `ConfigDef`'s validator, then the broker's bounds (Kafka's defaults of
    // `group.share.min/max.*` and `group.*.min/max.*`), each with Kafka's message.
    assert_eq!(
        refused("share.record.lock.duration.ms", "soon"),
        "Invalid value soon for configuration share.record.lock.duration.ms: Not a number of type INT"
    );
    assert_eq!(
        refused("share.record.lock.duration.ms", "999"),
        "Invalid value 999 for configuration share.record.lock.duration.ms: Value must be at least 1000"
    );
    assert_eq!(
        refused("share.record.lock.duration.ms", "14999"),
        "share.record.lock.duration.ms must be in the range 15000 to 60000 inclusive."
    );
    assert_eq!(validate("share.record.lock.duration.ms", "15000"), Ok(()));
    assert_eq!(validate("share.record.lock.duration.ms", "60000"), Ok(()));
    refused("share.record.lock.duration.ms", "60001");
    refused("share.record.lock.duration.ms", "2147483648");
    for (name, lo, hi) in [
        ("share.delivery.count.limit", 2, 10),
        ("share.partition.max.record.locks", 100, 4000),
        ("share.session.timeout.ms", 45_000, 60_000),
        ("share.heartbeat.interval.ms", 5000, 15_000),
        ("share.assignment.interval.ms", 0, 15_000),
        ("consumer.session.timeout.ms", 45_000, 60_000),
        ("consumer.heartbeat.interval.ms", 5000, 15_000),
        ("consumer.assignment.interval.ms", 0, 15_000),
        ("streams.session.timeout.ms", 45_000, 60_000),
        ("streams.heartbeat.interval.ms", 5000, 15_000),
        ("streams.assignment.interval.ms", 0, 15_000),
        ("streams.num.standby.replicas", 0, 2),
        ("streams.num.warmup.replicas", 0, 20),
    ] {
        assert_eq!(validate(name, &lo.to_string()), Ok(()), "{name}");
        assert_eq!(validate(name, &hi.to_string()), Ok(()), "{name}");
        refused(name, &(lo - 1).to_string());
        refused(name, &(hi + 1).to_string());
    }
    assert_eq!(validate("streams.task.offset.interval.ms", "15000"), Ok(()));
    assert_eq!(
        refused("streams.task.offset.interval.ms", "14999"),
        "streams.task.offset.interval.ms must be greater than or equal to 15000"
    );
    assert_eq!(
        refused("streams.num.standby.replicas", "3"),
        "streams.num.standby.replicas must be less than or equal to 2"
    );
    assert_eq!(validate("streams.acceptable.recovery.lag", "9223372036854775807"), Ok(()));
    refused("streams.acceptable.recovery.lag", "-1");
    // Valid values.
    assert_eq!(validate("share.isolation.level", "read_committed"), Ok(()));
    assert_eq!(validate("share.isolation.level", " read_uncommitted "), Ok(()), "ConfigDef trims");
    assert_eq!(
        refused("share.isolation.level", "READ_COMMITTED"),
        "Invalid value READ_COMMITTED for configuration share.isolation.level: String must be one of: read_committed, \
         read_uncommitted"
    );
    for ok in ["earliest", "latest", "by_duration:PT0S", "by_duration:P1DT2H3M4.5S", "by_duration:pt10m"] {
        assert_eq!(validate("share.auto.offset.reset", ok), Ok(()), "{ok}");
    }
    for bad in ["none", "by_duration", "by_duration:", "by_duration:-PT1S", "by_duration:P", "by_duration:PT", "Latest"]
    {
        refused("share.auto.offset.reset", bad);
    }
    assert_eq!(validate("share.renew.acknowledge.enable", "FALSE"), Ok(()), "booleans in any case");
    refused("share.renew.acknowledge.enable", "yes");
    assert_eq!(validate("errors.deadletterqueue.topic.name", "dead"), Ok(()));
    assert_eq!(
        refused("errors.deadletterqueue.topic.name", "__dead"),
        "errors.deadletterqueue.topic.name: DLQ topic name must not start with '__'"
    );
    assert_eq!(validate("streams.assignor.name", "sticky"), Ok(()));
    refused("streams.assignor.name", "greedy");
    assert_eq!(validate("streams.rack.aware.assignment.tags", "zone, rack"), Ok(()));
    assert_eq!(validate("streams.rack.aware.assignment.tags", ""), Ok(()));
    assert_eq!(
        refused("streams.rack.aware.assignment.tags", "zone,rack, zone"),
        "streams.rack.aware.assignment.tags must not contain duplicate tag keys."
    );
    refused("share.partition.max.record.locks", &"9".repeat(MAX_VALUE_BYTES + 1));

    // Together: every key on its own.
    let both = configs(&[("share.session.timeout.ms", "45000"), ("share.heartbeat.interval.ms", "15000")]);
    assert_eq!(validate_all(&both), Ok(()));
    assert!(matches!(validate_all(&configs(&[("share.x", "1")])), Err(GroupConfigError::Unknown(_))));
    assert!(matches!(
        validate_all(&configs(&[("share.delivery.count.limit", "3"), ("share.delivery.count.limit.x", "11")])),
        Err(GroupConfigError::Unknown(_))
    ));
    assert!(matches!(
        validate_all(&configs(&[("share.delivery.count.limit", "11")])),
        Err(GroupConfigError::Invalid(_))
    ));
    // Kafka's check that a session timeout exceeds its heartbeat interval holds of every value in range, which is
    // why nothing checks it beyond the ranges.
    for (session, heartbeat) in SESSION_AND_HEARTBEAT {
        let (Bounds::Range(lowest, _), Bounds::Range(_, highest)) =
            (config(session).unwrap().bounds, config(heartbeat).unwrap().bounds)
        else {
            panic!("{session} and {heartbeat} have ranges")
        };
        assert!(lowest > highest, "{session} {lowest} against {heartbeat} {highest}");
    }
    // A cluster default outside the group config's range is refused when the file is read.
    let wide = ClusterDefaults { record_lock_duration_ms: Some(10_000), ..ClusterDefaults::default() };
    assert_eq!(
        wide.check(),
        Err("[kafka] share_record_lock_duration_ms: share.record.lock.duration.ms must be in the range 15000 to \
             60000 inclusive."
            .into())
    );
    assert_eq!(ClusterDefaults::default().check(), Ok(()));
}

#[test]
fn share_config_takes_the_group_value_then_the_cluster_default_then_kafkas() {
    // Nothing set anywhere: Kafka's.
    assert_eq!(share_config(&GroupConfigs::new(), &ClusterDefaults::default()), ShareConfig::default());
    // The cluster file's defaults where the group sets nothing.
    let cluster = ClusterDefaults {
        record_lock_duration_ms: Some(20_000),
        delivery_count_limit: Some(3),
        partition_max_record_locks: Some(500),
        session_timeout_ms: Some(50_000),
        heartbeat_interval_ms: Some(6000),
    };
    let from_cluster = share_config(&GroupConfigs::new(), &cluster);
    assert_eq!(
        from_cluster,
        ShareConfig { lock_duration_ms: 20_000, delivery_limit: 3, max_record_locks: 500, ..ShareConfig::default() }
    );
    // The group's own values over both.
    let own = configs(&[
        ("share.record.lock.duration.ms", "45000"),
        ("share.delivery.count.limit", "10"),
        ("share.isolation.level", "read_committed"),
        ("share.renew.acknowledge.enable", "FALSE"),
        ("errors.deadletterqueue.topic.name", " dead "),
        ("errors.deadletterqueue.copy.record.enable", "true"),
    ]);
    assert_eq!(
        share_config(&own, &cluster),
        ShareConfig {
            lock_duration_ms: 45_000,
            delivery_limit: 10,
            max_record_locks: 500,
            isolation: Isolation::ReadCommitted,
            dlq: Some(DlqConfig { topic: "dead".into(), copy_record: true }),
            renew_enabled: false,
        }
    );
    // A blank topic name is no dead-letter topic, whatever copying says.
    let blank =
        configs(&[("errors.deadletterqueue.topic.name", "  "), ("errors.deadletterqueue.copy.record.enable", "true")]);
    assert_eq!(share_config(&blank, &ClusterDefaults::default()).dlq, None);
    // Where each value comes from, for `DescribeConfigs`.
    assert_eq!(effective("share.record.lock.duration.ms", &own, &cluster), Some(("45000".to_string(), Source::Group)));
    assert_eq!(
        effective("share.partition.max.record.locks", &own, &cluster),
        Some(("500".to_string(), Source::Cluster))
    );
    assert_eq!(
        effective("share.partition.max.record.locks", &own, &ClusterDefaults::default()),
        Some(("2000".to_string(), Source::Kafka))
    );
    assert_eq!(effective("share.session.timeout.ms", &own, &cluster), Some(("50000".to_string(), Source::Cluster)));
    assert_eq!(effective("share.heartbeat.interval.ms", &own, &cluster), Some(("6000".to_string(), Source::Cluster)));
    assert_eq!(effective("streams.assignor.name", &own, &cluster), None, "Kafka's null default");
    assert_eq!(effective("no.such.key", &own, &cluster), None);
}

#[test]
fn a_share_reset_is_read_as_kafka_reads_it() {
    let of = |v: &str| {
        let configs = GroupConfigs::from([("share.auto.offset.reset".to_string(), v.to_string())]);
        share_reset(&configs, &ClusterDefaults::default())
    };
    assert_eq!(share_reset(&GroupConfigs::new(), &ClusterDefaults::default()), ShareReset::Latest);
    assert_eq!((of("latest"), of(" earliest ")), (ShareReset::Latest, ShareReset::Earliest));
    assert_eq!(of("by_duration:PT0S"), ShareReset::ByDuration(0));
    assert_eq!(of("by_duration:P1DT2H3M4.5S"), ShareReset::ByDuration(93_784_500));
    assert_eq!(of("by_duration:PT0.0000001S"), ShareReset::ByDuration(1), "a record's time is in milliseconds");
    assert_eq!(of("by_duration:P100000000000000D"), ShareReset::ByDuration(i64::MAX), "longer than any time");
}
