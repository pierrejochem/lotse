use super::*;

/// Kafka 4.4.0's documented topic configs, written out from `LogConfig.java` (the `define` calls of its `CONFIG`
/// after the broker's own), not taken from the table under test.
const KAFKA_4_4_TOPIC_CONFIGS: [&str; 37] = [
    "segment.bytes",
    "segment.ms",
    "segment.jitter.ms",
    "segment.index.bytes",
    "flush.messages",
    "flush.ms",
    "retention.bytes",
    "retention.ms",
    "max.message.bytes",
    "max.decompressed.message.bytes",
    "index.interval.bytes",
    "delete.retention.ms",
    "min.compaction.lag.ms",
    "max.compaction.lag.ms",
    "file.delete.delay.ms",
    "min.cleanable.dirty.ratio",
    "cleanup.policy",
    "unclean.leader.election.enable",
    "min.insync.replicas",
    "compression.type",
    "compression.gzip.level",
    "compression.lz4.level",
    "compression.zstd.level",
    "preallocate",
    "message.timestamp.type",
    "message.timestamp.before.max.ms",
    "message.timestamp.after.max.ms",
    "leader.replication.throttled.replicas",
    "follower.replication.throttled.replicas",
    "remote.storage.enable",
    "local.retention.ms",
    "local.retention.bytes",
    "remote.log.copy.disable",
    "remote.copy.lag.ms",
    "remote.copy.lag.bytes",
    "remote.log.delete.on.disable",
    "errors.deadletterqueue.group.enable",
];

#[test]
fn every_documented_topic_config_has_a_mapping() {
    for name in KAFKA_4_4_TOPIC_CONFIGS {
        assert_ne!(mapping(name), ConfigMapping::Unknown, "{name}");
        let c = config(name).unwrap_or_else(|| panic!("{name} is in the table"));
        // A stored config's default is a value it takes.
        if stored(name) && !c.default.is_empty() {
            assert_eq!(check(name, c.default).as_deref(), Ok(c.default), "{name}'s default");
        }
    }
    assert_eq!(TOPIC_CONFIGS.len(), KAFKA_4_4_TOPIC_CONFIGS.len(), "nothing Kafka does not document");
    for name in ["retention.ms", "retention.bytes", "cleanup.policy", "segment.ms", "delete.retention.ms"] {
        assert_eq!(mapping(name), ConfigMapping::Native(name), "the native setting of the same name");
        assert!(!stored(name));
    }
    for name in ["max.message.bytes", "min.insync.replicas"] {
        assert_eq!(mapping(name), ConfigMapping::Real(name));
        assert!(stored(name), "kept as a Kafka config until it has a setting of its own");
    }
    for name in ["compression.type", "min.cleanable.dirty.ratio", "message.timestamp.type", "preallocate"] {
        assert_eq!(mapping(name), ConfigMapping::Stored);
    }
}

#[test]
fn unknown_configs_are_invalid() {
    // Lotse's own settings, Kafka's broker configs, a config Kafka 4 dropped, and nonsense.
    for name in ["replication.factor", "ack.timeout.ms", "log.retention.ms", "message.downconversion.enable", "x", ""] {
        assert_eq!(mapping(name), ConfigMapping::Unknown, "{name}");
        assert!(!stored(name));
        assert_eq!(check(name, "1"), Err(format!("Unknown topic config name: {name}")));
    }
}

#[test]
fn stored_values_are_checked_as_kafka_checks_them() {
    assert_eq!(check("compression.type", "zstd").as_deref(), Ok("zstd"));
    assert!(check("compression.type", "brotli").is_err());
    assert_eq!(check("preallocate", "TRUE").as_deref(), Ok("true"));
    assert!(check("preallocate", "yes").is_err());
    assert!(check("min.insync.replicas", "0").is_err());
    assert!(check("max.message.bytes", "3000000000").is_err(), "an INT");
    assert!(check("min.cleanable.dirty.ratio", "1.5").is_err());
    assert_eq!(check("compression.gzip.level", "-1").as_deref(), Ok("-1"));
    assert!(check("compression.gzip.level", "0").is_err());
    assert!(check("remote.storage.enable", "true").is_err(), "Lotse keeps no data elsewhere");
    assert_eq!(check("leader.replication.throttled.replicas", " 0:1 , 1:2 ").as_deref(), Ok("0:1,1:2"));
    // At most Kafka's longest string.
    let longest = "0:1,".repeat(MAX_VALUE_BYTES / 4) + "0:1";
    assert!(longest.len() <= MAX_VALUE_BYTES);
    assert!(check("leader.replication.throttled.replicas", &longest).is_ok());
    let over = "x".repeat(MAX_VALUE_BYTES + 1);
    assert!(check("leader.replication.throttled.replicas", &over).is_err());
    assert!(check("compression.type", &over).is_err());
}
