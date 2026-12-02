//! Kafka's topic configs and what Lotse does with each (ADR 0150).
//!
//! The list is the one Apache Kafka 4.4.0 documents for topics: the configs
//! `LogConfig` defines in
//! `storage/src/main/java/org/apache/kafka/storage/internals/log/LogConfig.java`,
//! with the names of `clients/src/main/java/org/apache/kafka/common/config/TopicConfig.java`
//! and `QuotaConfig`, and the defaults of `LogConfig`, `ServerLogConfigs`,
//! `CompressionType` and `RemoteLogManagerConfig` (the internal
//! `internal.segment.bytes` is not documented and left out).
//!
//! A config maps to a native setting of the same name where Lotse has one;
//! two become real settings of their own; every other one is stored in the
//! metadata group (`Change::CreateTopic`, `Change::AlterTopic`) and reported, so that tools
//! that set them do not fail, though it changes nothing.

/// What Lotse does with a Kafka topic config.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum ConfigMapping {
    /// The native stream setting of this name.
    Native(&'static str),
    /// A setting Lotse acts on that Kafka has and Lotse had not:
    /// `max.message.bytes` and `min.insync.replicas`. Until their own tasks
    /// make them native settings, they are stored like [`Self::Stored`] and
    /// reported with Kafka's defaults.
    Real(&'static str),
    /// Stored and reported; it changes nothing.
    Stored,
    /// Not a topic config of Kafka's: refused with `INVALID_CONFIG`.
    Unknown,
}

/// A config's type, as Kafka's `DescribeConfigs` (from version 3) names it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Kind {
    Boolean,
    String,
    Int,
    Long,
    Double,
    List,
}

impl Kind {
    /// Kafka's `ConfigType` number.
    pub(crate) fn code(self) -> i8 {
        match self {
            Kind::Boolean => 1,
            Kind::String => 2,
            Kind::Int => 3,
            Kind::Long => 5,
            Kind::Double => 6,
            Kind::List => 7,
        }
    }
}

/// The values a config takes, beyond its type.
#[derive(Debug, Clone, Copy)]
enum Valid {
    Any,
    AtLeast(i64),
    /// A whole number in the range, or the extra value.
    Between(i64, i64, Option<i64>),
    Ratio,
    OneOf(&'static [&'static str]),
    /// Lotse keeps no data elsewhere: only `false`.
    NoTieredStorage,
}

/// One documented topic config.
#[derive(Debug, Clone, Copy)]
pub(crate) struct TopicConfig {
    pub(crate) name: &'static str,
    pub(crate) kind: Kind,
    /// Kafka's default, as Kafka writes it; for a native setting Lotse
    /// reports its own.
    pub(crate) default: &'static str,
    valid: Valid,
}

const fn c(name: &'static str, kind: Kind, default: &'static str, valid: Valid) -> TopicConfig {
    TopicConfig { name, kind, default, valid }
}

const LONG_MAX: &str = "9223372036854775807";

/// Kafka 4.4.0's topic configs, in `LogConfig`'s order.
pub(crate) const TOPIC_CONFIGS: [TopicConfig; 37] = [
    c("segment.bytes", Kind::Int, "1073741824", Valid::AtLeast(1024 * 1024)),
    c("segment.ms", Kind::Long, "604800000", Valid::AtLeast(1)),
    c("segment.jitter.ms", Kind::Long, "0", Valid::AtLeast(0)),
    c("segment.index.bytes", Kind::Int, "10485760", Valid::AtLeast(4)),
    c("flush.messages", Kind::Long, LONG_MAX, Valid::AtLeast(1)),
    c("flush.ms", Kind::Long, LONG_MAX, Valid::AtLeast(0)),
    c("retention.bytes", Kind::Long, "-1", Valid::Any),
    c("retention.ms", Kind::Long, "604800000", Valid::AtLeast(-1)),
    // 1 MiB plus Kafka's 12-byte log overhead.
    c("max.message.bytes", Kind::Int, "1048588", Valid::AtLeast(0)),
    c("max.decompressed.message.bytes", Kind::Int, "2147483639", Valid::Between(1, 2_147_483_639, None)),
    c("index.interval.bytes", Kind::Int, "4096", Valid::AtLeast(0)),
    c("delete.retention.ms", Kind::Long, "86400000", Valid::AtLeast(0)),
    c("min.compaction.lag.ms", Kind::Long, "0", Valid::AtLeast(0)),
    c("max.compaction.lag.ms", Kind::Long, LONG_MAX, Valid::AtLeast(1)),
    c("file.delete.delay.ms", Kind::Long, "60000", Valid::AtLeast(0)),
    c("min.cleanable.dirty.ratio", Kind::Double, "0.5", Valid::Ratio),
    c("cleanup.policy", Kind::List, "delete", Valid::Any),
    c("unclean.leader.election.enable", Kind::Boolean, "false", Valid::Any),
    c("min.insync.replicas", Kind::Int, "1", Valid::AtLeast(1)),
    c(
        "compression.type",
        Kind::String,
        "producer",
        Valid::OneOf(&["uncompressed", "zstd", "lz4", "snappy", "gzip", "producer"]),
    ),
    // Deflater's default (-1), or 1 to 9.
    c("compression.gzip.level", Kind::Int, "-1", Valid::Between(1, 9, Some(-1))),
    c("compression.lz4.level", Kind::Int, "9", Valid::Between(1, 17, None)),
    c("compression.zstd.level", Kind::Int, "3", Valid::Between(-131_072, 22, None)),
    c("preallocate", Kind::Boolean, "false", Valid::Any),
    c("message.timestamp.type", Kind::String, "CreateTime", Valid::OneOf(&["CreateTime", "LogAppendTime"])),
    c("message.timestamp.before.max.ms", Kind::Long, LONG_MAX, Valid::AtLeast(0)),
    c("message.timestamp.after.max.ms", Kind::Long, "3600000", Valid::AtLeast(0)),
    c("leader.replication.throttled.replicas", Kind::List, "", Valid::Any),
    c("follower.replication.throttled.replicas", Kind::List, "", Valid::Any),
    c("remote.storage.enable", Kind::Boolean, "false", Valid::NoTieredStorage),
    c("local.retention.ms", Kind::Long, "-2", Valid::AtLeast(-2)),
    c("local.retention.bytes", Kind::Long, "-2", Valid::AtLeast(-2)),
    c("remote.log.copy.disable", Kind::Boolean, "false", Valid::Any),
    c("remote.copy.lag.ms", Kind::Long, "0", Valid::AtLeast(-1)),
    c("remote.copy.lag.bytes", Kind::Long, "-1", Valid::AtLeast(-1)),
    c("remote.log.delete.on.disable", Kind::Boolean, "false", Valid::Any),
    c("errors.deadletterqueue.group.enable", Kind::Boolean, "false", Valid::Any),
];

/// The longest value a stored config takes, bytes: Kafka's string limit.
pub(crate) const MAX_VALUE_BYTES: usize = 32_767;

/// The native stream settings Kafka configs of the same name map to.
const NATIVE: [&str; 5] = ["retention.ms", "retention.bytes", "cleanup.policy", "segment.ms", "delete.retention.ms"];

/// The configs that become real settings (ADR 0150): stored until they
/// get native settings of their own, when [`stored`] stops naming them and
/// the translation sends them as those settings.
const REAL: [&str; 2] = ["max.message.bytes", "min.insync.replicas"];

/// The documented topic config `name`, if it is one.
pub(crate) fn config(name: &str) -> Option<&'static TopicConfig> {
    TOPIC_CONFIGS.iter().find(|c| c.name == name)
}

/// What Lotse does with the Kafka topic config `kafka_name`.
pub(crate) fn mapping(kafka_name: &str) -> ConfigMapping {
    if let Some(n) = NATIVE.iter().find(|n| **n == kafka_name) {
        return ConfigMapping::Native(n);
    }
    if let Some(n) = REAL.iter().find(|n| **n == kafka_name) {
        return ConfigMapping::Real(n);
    }
    if config(kafka_name).is_some() { ConfigMapping::Stored } else { ConfigMapping::Unknown }
}

/// Whether `name` is kept in the metadata group as a Kafka config rather
/// than as a native setting: a stored config, or a real one until it has a
/// setting of its own.
pub(crate) fn stored(name: &str) -> bool {
    matches!(mapping(name), ConfigMapping::Stored | ConfigMapping::Real(_))
}

/// Kafka's message for a name it does not know.
pub(crate) fn unknown(name: &str) -> String {
    format!("Unknown topic config name: {name}")
}

/// `value` of the stored config `name` as it is kept, or why Kafka would
/// refuse it: its type and range as `LogConfig` defines them. A native
/// setting is checked where it is set.
pub(crate) fn check(name: &str, value: &str) -> Result<String, String> {
    let Some(c) = config(name) else { return Err(unknown(name)) };
    // Kafka's longest string: a value kept in every snapshot of the
    // metadata group stays within it.
    if value.len() > MAX_VALUE_BYTES {
        return Err(format!("Invalid value for configuration {name}: at most {MAX_VALUE_BYTES} bytes"));
    }
    let v = value.trim();
    let invalid = |why: &str| Err(format!("Invalid value {value} for configuration {name}: {why}"));
    let whole = |v: &str| v.parse::<i64>().ok();
    match c.kind {
        Kind::Boolean => {
            return match v.to_ascii_lowercase().as_str() {
                "true" if matches!(c.valid, Valid::NoTieredStorage) => Err(
                    "Tiered Storage functionality is disabled in the broker. Topic cannot be configured with remote log storage."
                        .into(),
                ),
                b @ ("true" | "false") => Ok(b.to_string()),
                _ => invalid("Expected value to be either true or false"),
            };
        }
        Kind::Int if whole(v).is_none_or(|n| i32::try_from(n).is_err()) => {
            return invalid("Not a number of type INT");
        }
        Kind::Long if whole(v).is_none() => return invalid("Not a number of type LONG"),
        Kind::Double if v.parse::<f64>().is_err() => return invalid("Not a number of type DOUBLE"),
        Kind::List => {
            let items: Vec<&str> = v.split(',').map(str::trim).filter(|s| !s.is_empty()).collect();
            return Ok(items.join(","));
        }
        _ => {}
    }
    match c.valid {
        Valid::AtLeast(min) if whole(v).is_some_and(|n| n < min) => invalid(&format!("Value must be at least {min}")),
        Valid::Between(lo, hi, extra) if whole(v).is_some_and(|n| (n < lo || n > hi) && Some(n) != extra) => {
            invalid(&format!("Value must be between {lo} and {hi}"))
        }
        Valid::Ratio if v.parse::<f64>().is_ok_and(|r| !(0.0..=1.0).contains(&r)) => {
            invalid("Value must be between 0 and 1")
        }
        Valid::OneOf(names) if !names.contains(&v) => invalid(&format!("String must be one of: {}", names.join(", "))),
        _ => Ok(v.to_string()),
    }
}

#[cfg(test)]
mod tests;
