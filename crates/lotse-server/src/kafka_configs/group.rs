//! Kafka's group configs (KIP-848, KIP-932, KIP-1191): every key Apache
//! Kafka 4.4.0 defines in
//! `group-coordinator/src/main/java/org/apache/kafka/coordinator/group/GroupConfig.java`,
//! checked as Kafka checks it, and what a share group takes from them.
//!
//! A group's configs are kept in the metadata group per tenant and group id
//! ([`crate::metadata::Change::AlterGroupConfig`]), only the keys set. Lotse
//! acts on the share group's keys and the two of the dead-letter topic
//! ([`share_config`], [`share_reset`], [`share_session`]), but not on
//! `share.assignment.interval.ms` and `share.assignor.offload.enable`: the
//! coordinator assigns in the heartbeat that changes a group. Those two and
//! the consumer and streams keys are known and kept so that Kafka's tools
//! that set them do not fail, though they change nothing.
//!
//! Kafka bounds several keys by broker configs (`group.share.min.*`,
//! `group.share.max.*`, `group.consumer.min.*`, ...). Lotse has no such
//! settings: the bounds are those configs' Kafka defaults, fixed. The
//! cluster file sets only the defaults Kafka's broker sets with
//! `group.share.*` ([`ClusterDefaults`]).

// The native requests that set and read group configs use this
// (`client/group_configs.rs`), and Kafka's config requests for groups
// (`client/kafka/topics/group_configs.rs`); share partitions and heartbeats
// take what they act on from it.

use std::collections::BTreeMap;

use super::{Kind, MAX_VALUE_BYTES};
use crate::metadata::{Change, MetadataState};
use crate::share::{DlqConfig, Isolation, ShareConfig};

/// A group's configs: the keys set for it, name to value as it was given.
pub(crate) type GroupConfigs = BTreeMap<String, String>;

/// The values a key takes beyond its type: the validator of its `define`
/// call in `GroupConfig.java`.
#[derive(Debug, Clone, Copy)]
enum Valid {
    Any,
    /// `atLeast(n)`.
    AtLeast(i64),
    /// `in(...)`: exactly one of these, case and all.
    OneOf(&'static [&'static str]),
    /// `ShareGroupAutoOffsetResetStrategy.Validator`.
    ResetStrategy,
    /// `ValidList.anyNonDuplicateValues(true, false)`.
    NoDuplicates,
}

/// The bounds `GroupConfig.validateValues` puts on a key, from broker
/// configs Lotse fixes at their Kafka defaults.
#[derive(Debug, Clone, Copy)]
enum Bounds {
    None,
    /// `validateIntRange`.
    Range(i64, i64),
    /// `validateIntMin`.
    Min(i64),
    /// `validateIntMax`.
    Max(i64),
    /// One of the broker's registered streams task assignors
    /// (`group.streams.assignors`, by default Kafka's one built-in assignor).
    Assignor(&'static [&'static str]),
    /// A dead-letter topic: blank, or a name not starting with `__`.
    DlqTopic,
}

/// One group config Kafka defines.
#[derive(Debug, Clone, Copy)]
pub(crate) struct GroupConfig {
    /// Its name.
    pub(crate) name: &'static str,
    /// Its type.
    pub(crate) kind: Kind,
    /// Kafka's default as Kafka writes it; `None` for Kafka's `null`.
    pub(crate) default: Option<&'static str>,
    /// Defined with `defineInternal`: known and settable, not documented.
    pub(crate) internal: bool,
    valid: Valid,
    bounds: Bounds,
}

const fn c(name: &'static str, kind: Kind, default: &'static str, valid: Valid, bounds: Bounds) -> GroupConfig {
    GroupConfig { name, kind, default: Some(default), internal: false, valid, bounds }
}

const fn internal(name: &'static str, kind: Kind, default: &'static str, valid: Valid, bounds: Bounds) -> GroupConfig {
    GroupConfig { name, kind, default: Some(default), internal: true, valid, bounds }
}

/// `share.record.lock.duration.ms`.
pub(crate) const SHARE_RECORD_LOCK_DURATION_MS: &str = "share.record.lock.duration.ms";
/// `share.delivery.count.limit`.
pub(crate) const SHARE_DELIVERY_COUNT_LIMIT: &str = "share.delivery.count.limit";
/// `share.partition.max.record.locks`.
pub(crate) const SHARE_PARTITION_MAX_RECORD_LOCKS: &str = "share.partition.max.record.locks";
/// `share.session.timeout.ms`.
pub(crate) const SHARE_SESSION_TIMEOUT_MS: &str = "share.session.timeout.ms";
/// `share.heartbeat.interval.ms`.
pub(crate) const SHARE_HEARTBEAT_INTERVAL_MS: &str = "share.heartbeat.interval.ms";
/// `share.auto.offset.reset`.
pub(crate) const SHARE_AUTO_OFFSET_RESET: &str = "share.auto.offset.reset";
/// `share.isolation.level`.
pub(crate) const SHARE_ISOLATION_LEVEL: &str = "share.isolation.level";
/// `share.renew.acknowledge.enable`.
pub(crate) const SHARE_RENEW_ACKNOWLEDGE_ENABLE: &str = "share.renew.acknowledge.enable";
/// `errors.deadletterqueue.topic.name`.
pub(crate) const DLQ_TOPIC_NAME: &str = "errors.deadletterqueue.topic.name";
/// `errors.deadletterqueue.copy.record.enable`.
pub(crate) const DLQ_COPY_RECORD_ENABLE: &str = "errors.deadletterqueue.copy.record.enable";

/// The longest key a change names, bytes. Every key Kafka defines is far
/// shorter (the longest has 41); a removal may name a key Kafka does not
/// define, and this keeps it well within the two-byte length a metadata
/// record writes a string with.
pub(crate) const MAX_KEY_BYTES: usize = 255;

/// The most keys one change sets or removes: every key Kafka defines and
/// as many again for removals of keys it does not, so that one record stays
/// bounded (at most about 64 KiB of values and 16 KiB of keys).
pub(crate) const MAX_CHANGE_ENTRIES: usize = 2 * GROUP_CONFIGS.len();

/// The streams task assignors a Kafka 4.4.0 broker registers by default.
const STREAMS_ASSIGNORS: &[&str] = &["sticky"];

/// Kafka 4.4.0's group configs, in `GroupConfig.CONFIG_DEF`'s order, with
/// the defaults of `GroupCoordinatorConfig` and `ShareGroupConfig` and the
/// bounds of `GroupConfig.validateValues` at those classes' defaults.
pub(crate) const GROUP_CONFIGS: [GroupConfig; 27] = [
    c("consumer.session.timeout.ms", Kind::Int, "45000", Valid::AtLeast(1), Bounds::Range(45_000, 60_000)),
    c("consumer.heartbeat.interval.ms", Kind::Int, "5000", Valid::AtLeast(1), Bounds::Range(5000, 15_000)),
    c("consumer.assignment.interval.ms", Kind::Int, "1000", Valid::AtLeast(0), Bounds::Range(0, 15_000)),
    internal("consumer.assignor.offload.enable", Kind::Boolean, "true", Valid::Any, Bounds::None),
    c(SHARE_SESSION_TIMEOUT_MS, Kind::Int, "45000", Valid::AtLeast(1), Bounds::Range(45_000, 60_000)),
    c(SHARE_HEARTBEAT_INTERVAL_MS, Kind::Int, "5000", Valid::AtLeast(1), Bounds::Range(5000, 15_000)),
    c(SHARE_RECORD_LOCK_DURATION_MS, Kind::Int, "30000", Valid::AtLeast(1000), Bounds::Range(15_000, 60_000)),
    c(SHARE_DELIVERY_COUNT_LIMIT, Kind::Int, "5", Valid::AtLeast(2), Bounds::Range(2, 10)),
    c(SHARE_PARTITION_MAX_RECORD_LOCKS, Kind::Int, "2000", Valid::AtLeast(100), Bounds::Range(100, 4000)),
    c(SHARE_AUTO_OFFSET_RESET, Kind::String, "latest", Valid::ResetStrategy, Bounds::None),
    c(
        SHARE_ISOLATION_LEVEL,
        Kind::String,
        "read_uncommitted",
        Valid::OneOf(&["read_committed", "read_uncommitted"]),
        Bounds::None,
    ),
    c(SHARE_RENEW_ACKNOWLEDGE_ENABLE, Kind::Boolean, "true", Valid::Any, Bounds::None),
    c("share.assignment.interval.ms", Kind::Int, "1000", Valid::AtLeast(0), Bounds::Range(0, 15_000)),
    internal("share.assignor.offload.enable", Kind::Boolean, "true", Valid::Any, Bounds::None),
    c("streams.session.timeout.ms", Kind::Int, "45000", Valid::AtLeast(1), Bounds::Range(45_000, 60_000)),
    c("streams.heartbeat.interval.ms", Kind::Int, "5000", Valid::AtLeast(1), Bounds::Range(5000, 15_000)),
    c("streams.num.standby.replicas", Kind::Int, "0", Valid::AtLeast(0), Bounds::Max(2)),
    c("streams.initial.rebalance.delay.ms", Kind::Int, "3000", Valid::AtLeast(0), Bounds::None),
    c("streams.assignment.interval.ms", Kind::Int, "1000", Valid::AtLeast(0), Bounds::Range(0, 15_000)),
    internal("streams.assignor.offload.enable", Kind::Boolean, "true", Valid::Any, Bounds::None),
    internal("streams.task.offset.interval.ms", Kind::Int, "60000", Valid::AtLeast(1), Bounds::Min(15_000)),
    internal("streams.num.warmup.replicas", Kind::Int, "2", Valid::AtLeast(0), Bounds::Max(20)),
    c("streams.rack.aware.assignment.tags", Kind::List, "", Valid::NoDuplicates, Bounds::None),
    internal("streams.acceptable.recovery.lag", Kind::Long, "10000", Valid::AtLeast(0), Bounds::None),
    GroupConfig {
        name: "streams.assignor.name",
        kind: Kind::String,
        default: None,
        internal: false,
        valid: Valid::Any,
        bounds: Bounds::Assignor(STREAMS_ASSIGNORS),
    },
    c(DLQ_TOPIC_NAME, Kind::String, "", Valid::Any, Bounds::DlqTopic),
    c(DLQ_COPY_RECORD_ENABLE, Kind::Boolean, "false", Valid::Any, Bounds::None),
];

#[allow(dead_code)] // only a test reads it, to keep the reasoning above true
/// The session timeouts that must exceed their heartbeat intervals, as
/// `GroupConfig.validateSessionExceedsHeartbeat` checks them. With the
/// bounds fixed at Kafka's defaults it always holds of values in range:
/// every session timeout is at least 45,000 and every heartbeat interval at
/// most 15,000, so nothing checks it beyond the ranges (a test keeps it
/// so).
const SESSION_AND_HEARTBEAT: [(&str, &str); 3] = [
    ("consumer.session.timeout.ms", "consumer.heartbeat.interval.ms"),
    (SHARE_SESSION_TIMEOUT_MS, SHARE_HEARTBEAT_INTERVAL_MS),
    ("streams.session.timeout.ms", "streams.heartbeat.interval.ms"),
];

/// Why a group config is refused.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub(crate) enum GroupConfigError {
    /// A name Kafka does not define: `INVALID_CONFIG` (40).
    #[error("Unknown group config name: {0}")]
    Unknown(String),
    /// A value of the wrong type or out of range, with Kafka's message:
    /// `INVALID_CONFIG` (40).
    #[error("{0}")]
    Invalid(String),
    /// The empty group id, which Kafka keeps for defaults it does not
    /// allow: `INVALID_REQUEST` (42).
    #[error("Default group resources are not allowed.")]
    DefaultGroup,
    /// A group id longer than a Kafka string: `INVALID_REQUEST` (42).
    #[error("a group id is at most {MAX_VALUE_BYTES} bytes")]
    GroupTooLong,
    /// The tenant holds configs for [`crate::metadata::MAX_CONFIGURED_GROUPS_PER_TENANT`]
    /// groups already: `INVALID_REQUEST` (42).
    #[error(
        "a tenant holds configs for at most {} groups; remove some first",
        crate::metadata::MAX_CONFIGURED_GROUPS_PER_TENANT
    )]
    TooMany,
    /// The cluster version in force does not write group configs yet:
    /// `UNSUPPORTED_VERSION` (35).
    #[error("group configs need cluster version {}", crate::version::display(crate::version::KAFKA_SINCE))]
    TooEarly,
}

impl GroupConfigError {
    /// Kafka's error code.
    pub(crate) fn code(&self) -> i16 {
        match self {
            GroupConfigError::Unknown(_) | GroupConfigError::Invalid(_) => 40,
            GroupConfigError::DefaultGroup | GroupConfigError::GroupTooLong | GroupConfigError::TooMany => 42,
            GroupConfigError::TooEarly => 35,
        }
    }
}

/// The defaults a cluster sets for share groups, as Kafka's broker sets
/// them with `group.share.*`: `[kafka]` `share_*` in the cluster file.
/// `None` leaves Kafka's default. Each lies in the group config's range.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct ClusterDefaults {
    /// `group.share.record.lock.duration.ms`, the default of
    /// `share.record.lock.duration.ms`.
    pub record_lock_duration_ms: Option<u32>,
    /// `group.share.delivery.count.limit`, the default of
    /// `share.delivery.count.limit`.
    pub delivery_count_limit: Option<u16>,
    /// `group.share.partition.max.record.locks`, the default of
    /// `share.partition.max.record.locks`.
    pub partition_max_record_locks: Option<u32>,
    /// `group.share.session.timeout.ms`, the default of
    /// `share.session.timeout.ms`.
    pub session_timeout_ms: Option<u32>,
    /// `group.share.heartbeat.interval.ms`, the default of
    /// `share.heartbeat.interval.ms`.
    pub heartbeat_interval_ms: Option<u32>,
}

impl ClusterDefaults {
    /// Each default with the cluster file's key and the group config it is
    /// the default of.
    fn named(&self) -> [(&'static str, &'static str, Option<u32>); 5] {
        [
            ("share_record_lock_duration_ms", SHARE_RECORD_LOCK_DURATION_MS, self.record_lock_duration_ms),
            ("share_delivery_count_limit", SHARE_DELIVERY_COUNT_LIMIT, self.delivery_count_limit.map(u32::from)),
            ("share_partition_max_record_locks", SHARE_PARTITION_MAX_RECORD_LOCKS, self.partition_max_record_locks),
            ("share_session_timeout_ms", SHARE_SESSION_TIMEOUT_MS, self.session_timeout_ms),
            ("share_heartbeat_interval_ms", SHARE_HEARTBEAT_INTERVAL_MS, self.heartbeat_interval_ms),
        ]
    }

    /// The default of the group config `name`, where the cluster sets one.
    fn of(&self, name: &str) -> Option<u32> {
        self.named().into_iter().find(|(_, n, _)| *n == name).and_then(|(_, _, v)| v)
    }

    /// Why the cluster file's defaults cannot be used: one outside the
    /// group config's range, or a session timeout not above the heartbeat
    /// interval, as Kafka's broker refuses to start with them.
    pub fn check(&self) -> Result<(), String> {
        for (key, name, value) in self.named() {
            if let Some(v) = value {
                validate(name, &v.to_string()).map_err(|e| format!("[kafka] {key}: {e}"))?;
            }
        }
        // A session timeout above the heartbeat interval follows from the
        // ranges ([`SESSION_AND_HEARTBEAT`]).
        Ok(())
    }
}

/// Where a group config's value in force comes from.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Source {
    /// Set for the group.
    Group,
    /// The cluster file's default ([`ClusterDefaults`]).
    Cluster,
    /// Kafka's default.
    Kafka,
}

/// The group config `name`, if Kafka defines it.
pub(crate) fn config(name: &str) -> Option<&'static GroupConfig> {
    GROUP_CONFIGS.iter().find(|c| c.name == name)
}

/// The value of `name` in force for a group with `configs` and where it
/// comes from: the group's own, else the cluster's default, else Kafka's;
/// `None` for a name Kafka does not define and for one whose default is
/// Kafka's `null`.
pub(crate) fn effective(name: &str, configs: &GroupConfigs, defaults: &ClusterDefaults) -> Option<(String, Source)> {
    let c = config(name)?;
    if let Some(v) = configs.get(name) {
        return Some((v.clone(), Source::Group));
    }
    if let Some(v) = defaults.of(name) {
        return Some((v.to_string(), Source::Cluster));
    }
    c.default.map(|d| (d.to_string(), Source::Kafka))
}

/// What a share group with `configs` does on each of its partitions: each
/// setting from [`effective`]. A value kept was [`validate`]d when it was
/// set, so it parses; one that would not counts as unset.
pub(crate) fn share_config(configs: &GroupConfigs, defaults: &ClusterDefaults) -> ShareConfig {
    let kafka = ShareConfig::default();
    let value = |name: &str| effective(name, configs, defaults).map(|(v, _)| v);
    let whole = |name: &str| value(name).and_then(|v| v.trim().parse::<u32>().ok());
    let boolean = |name: &str| value(name).and_then(|v| v.trim().to_ascii_lowercase().parse::<bool>().ok());
    let topic = value(DLQ_TOPIC_NAME).map(|t| t.trim().to_string()).filter(|t| !t.is_empty());
    ShareConfig {
        lock_duration_ms: whole(SHARE_RECORD_LOCK_DURATION_MS).unwrap_or(kafka.lock_duration_ms),
        delivery_limit: whole(SHARE_DELIVERY_COUNT_LIMIT)
            .and_then(|n| u16::try_from(n).ok())
            .unwrap_or(kafka.delivery_limit),
        max_record_locks: whole(SHARE_PARTITION_MAX_RECORD_LOCKS).unwrap_or(kafka.max_record_locks),
        isolation: match value(SHARE_ISOLATION_LEVEL).as_deref().map(str::trim) {
            Some("read_committed") => Isolation::ReadCommitted,
            Some("read_uncommitted") => Isolation::ReadUncommitted,
            _ => kafka.isolation,
        },
        dlq: topic.map(|topic| DlqConfig { topic, copy_record: boolean(DLQ_COPY_RECORD_ENABLE).unwrap_or(false) }),
        renew_enabled: boolean(SHARE_RENEW_ACKNOWLEDGE_ENABLE).unwrap_or(kafka.renew_enabled),
    }
}

/// Where a share partition the group has no start offset for starts: `share.auto.offset.reset`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum ShareReset {
    /// At the log start.
    Earliest,
    /// At the end of what readers see when the partition is loaded.
    Latest,
    /// At the first record no older than so many milliseconds then.
    ByDuration(i64),
}

/// What comes before the ISO-8601 duration in `share.auto.offset.reset`.
const BY_DURATION: &str = "by_duration:";

/// `share.auto.offset.reset` in force for a group with `configs`, Kafka's `latest` for a value that does not parse.
pub(crate) fn share_reset(configs: &GroupConfigs, defaults: &ClusterDefaults) -> ShareReset {
    let value = effective(SHARE_AUTO_OFFSET_RESET, configs, defaults).map(|(v, _)| v.trim().to_string());
    match value.as_deref() {
        Some("earliest") => ShareReset::Earliest,
        Some(v) => match v.strip_prefix(BY_DURATION).and_then(iso_duration_nanos) {
            // Up to the next millisecond: a record's time, in whole milliseconds, is at or after now less the
            // duration or it is not.
            Some(nanos) => ShareReset::ByDuration(i64::try_from((nanos + 999_999) / 1_000_000).unwrap_or(i64::MAX)),
            None => ShareReset::Latest,
        },
        None => ShareReset::Latest,
    }
}

/// A share group's session timeout and heartbeat interval in milliseconds: `share.session.timeout.ms` and
/// `share.heartbeat.interval.ms` from [`effective`], Kafka's 45,000 and 5,000 for a value that does not parse.
pub(crate) fn share_session(configs: &GroupConfigs, defaults: &ClusterDefaults) -> (u32, u32) {
    let whole = |name: &str, kafka: u32| {
        effective(name, configs, defaults).and_then(|(v, _)| v.trim().parse::<u32>().ok()).unwrap_or(kafka)
    };
    (whole(SHARE_SESSION_TIMEOUT_MS, 45_000), whole(SHARE_HEARTBEAT_INTERVAL_MS, 5_000))
}

/// Why Kafka would refuse `value` for the group config `name` on its own:
/// a name it does not define, then the type and validator of its `define`
/// call (`ConfigDef`, which trims the value first), then the bounds of
/// `GroupConfig.validateValues`, each with Kafka's message. What holds only
/// of several keys together is [`validate_all`]'s.
pub(crate) fn validate(name: &str, value: &str) -> Result<(), GroupConfigError> {
    let Some(c) = config(name) else { return Err(GroupConfigError::Unknown(name.to_string())) };
    // Kafka's longest string: a value kept in every snapshot of the
    // metadata group stays within it.
    if value.len() > MAX_VALUE_BYTES {
        return Err(GroupConfigError::Invalid(format!(
            "Invalid value for configuration {name}: at most {MAX_VALUE_BYTES} bytes"
        )));
    }
    let v = value.trim();
    let invalid =
        |why: &str| Err(GroupConfigError::Invalid(format!("Invalid value {v} for configuration {name}: {why}")));
    let refused = |why: String| Err(GroupConfigError::Invalid(why));
    // The type.
    let number = match c.kind {
        Kind::Boolean => {
            return if v.eq_ignore_ascii_case("true") || v.eq_ignore_ascii_case("false") {
                Ok(())
            } else {
                invalid("Expected value to be either true or false")
            };
        }
        Kind::Int => match v.parse::<i32>() {
            Ok(n) => Some(i64::from(n)),
            Err(_) => return invalid("Not a number of type INT"),
        },
        Kind::Long => match v.parse::<i64>() {
            Ok(n) => Some(n),
            Err(_) => return invalid("Not a number of type LONG"),
        },
        Kind::String | Kind::List | Kind::Double => None,
    };
    // The validator of its `define` call.
    match c.valid {
        Valid::AtLeast(min) if number.is_some_and(|n| n < min) => {
            return invalid(&format!("Value must be at least {min}"));
        }
        Valid::OneOf(names) if !names.contains(&v) => {
            return invalid(&format!("String must be one of: {}", names.join(", ")));
        }
        Valid::ResetStrategy if !is_reset_strategy(v) => {
            return invalid(&format!(
                "Invalid value `{v}` for configuration {name}. The value must be either 'earliest', 'latest' or of \
                 the format 'by_duration:<PnDTnHnMn.nS>'."
            ));
        }
        // Checked on the raw value before parsing, as Kafka does, since
        // `ConfigDef` drops duplicates from a list.
        Valid::NoDuplicates => {
            let tags: Vec<&str> = if v.is_empty() { Vec::new() } else { v.split(',').map(str::trim).collect() };
            let distinct: std::collections::BTreeSet<&str> = tags.iter().copied().collect();
            if distinct.len() != tags.len() {
                return refused(format!("{name} must not contain duplicate tag keys."));
            }
        }
        _ => {}
    }
    // The broker's bounds.
    match (c.bounds, number) {
        (Bounds::Range(lo, hi), Some(n)) if n < lo || n > hi => {
            refused(format!("{name} must be in the range {lo} to {hi} inclusive."))
        }
        (Bounds::Min(lo), Some(n)) if n < lo => refused(format!("{name} must be greater than or equal to {lo}")),
        (Bounds::Max(hi), Some(n)) if n > hi => refused(format!("{name} must be less than or equal to {hi}")),
        (Bounds::Assignor(names), _) if !names.contains(&v) => refused(format!(
            "{name} '{v}' is not a registered task assignor. Registered assignors are: [{}].",
            names.join(", ")
        )),
        (Bounds::DlqTopic, _) if v.starts_with("__") => {
            refused(format!("{name}: DLQ topic name must not start with '__'"))
        }
        _ => Ok(()),
    }
}

/// Why Kafka would refuse a group whose configs would be `configs`, as
/// `GroupConfig.validate` checks the configs a change leaves: each key on
/// its own ([`validate`]). Kafka's one check across keys, a session timeout
/// above its heartbeat interval, holds of every set of values in range
/// ([`SESSION_AND_HEARTBEAT`]).
pub(crate) fn validate_all(configs: &GroupConfigs) -> Result<(), GroupConfigError> {
    for (name, value) in configs {
        validate(name, value)?;
    }
    Ok(())
}

/// The record that sets (`Some`) and removes (`None`) `changes` of group
/// `group` in `tenant`, or why it is refused, judged against the applied
/// `state`: only while cluster version 0.5 is in force, every config it
/// would leave valid, and a group new to the tenant's configs
/// only below the cap. A key removed need not be one Kafka defines, so
/// that a key a later release knows can still be removed; every key is at
/// most [`MAX_KEY_BYTES`], a key set one Kafka defines and its value at
/// most 32,767 bytes, the group id too, and a change names at most
/// [`MAX_CHANGE_ENTRIES`] keys, so a record it makes always decodes.
pub(crate) fn alter_change(
    state: &MetadataState,
    tenant: &str,
    group: &str,
    changes: &BTreeMap<String, Option<String>>,
) -> Result<Change, GroupConfigError> {
    if !state.writes(crate::version::KAFKA_SINCE) {
        return Err(GroupConfigError::TooEarly);
    }
    if group.is_empty() {
        return Err(GroupConfigError::DefaultGroup);
    }
    if group.len() > MAX_VALUE_BYTES {
        return Err(GroupConfigError::GroupTooLong);
    }
    // Bounded before anything else: the record writes each key with a
    // two-byte length, and the state every snapshot holds stays bounded.
    if changes.len() > MAX_CHANGE_ENTRIES {
        return Err(GroupConfigError::Invalid(format!(
            "a change names at most {MAX_CHANGE_ENTRIES} group configs, not {}",
            changes.len()
        )));
    }
    if let Some(name) = changes.keys().find(|k| k.len() > MAX_KEY_BYTES) {
        return Err(GroupConfigError::Invalid(format!(
            "a group config name is at most {MAX_KEY_BYTES} bytes, not {}",
            name.len()
        )));
    }
    let held = state.group_config(tenant, group);
    let mut after = held.clone();
    for (name, value) in changes {
        match value {
            Some(v) => after.insert(name.clone(), v.clone()),
            None => after.remove(name),
        };
    }
    validate_all(&after)?;
    if held.is_empty()
        && !after.is_empty()
        && state.configured_groups_in(tenant) >= crate::metadata::MAX_CONFIGURED_GROUPS_PER_TENANT
    {
        return Err(GroupConfigError::TooMany);
    }
    Ok(Change::AlterGroupConfig { tenant: tenant.to_string(), group: group.to_string(), configs: changes.clone() })
}

/// Whether `v` is a strategy `ShareGroupAutoOffsetResetStrategy.fromString`
/// takes: `earliest`, `latest`, or `by_duration:` and an ISO-8601 duration
/// that is not negative. `none`, which consumers take, is not one.
fn is_reset_strategy(v: &str) -> bool {
    match v {
        "earliest" | "latest" => true,
        _ => v.strip_prefix(BY_DURATION).and_then(iso_duration_nanos).is_some_and(|n| n >= 0),
    }
}

/// An ISO-8601 duration as Java's `Duration.parse` reads it
/// (`[-+]PnDTnHnMn.nS`, any case, each number signed, at least one part,
/// a `T` followed by at least one), in nanoseconds; `None` where Java
/// throws, the seconds overflowing a `long` included.
fn iso_duration_nanos(text: &str) -> Option<i128> {
    let s = text.to_ascii_lowercase();
    let mut rest = s.as_str();
    let negate = match rest.as_bytes().first() {
        Some(b'-') => {
            rest = &rest[1..];
            true
        }
        Some(b'+') => {
            rest = &rest[1..];
            false
        }
        _ => false,
    };
    rest = rest.strip_prefix('p')?;
    // A signed whole number and the unit letter after it, if the text
    // starts with one followed by `unit`.
    fn part<'a>(rest: &mut &'a str, unit: char) -> Option<&'a str> {
        let r = *rest;
        let sign = usize::from(r.starts_with(['-', '+']));
        let digits = r[sign..].bytes().take_while(u8::is_ascii_digit).count();
        if digits == 0 || !r[sign + digits..].starts_with(unit) {
            return None;
        }
        *rest = &r[sign + digits + 1..];
        Some(&r[..sign + digits])
    }
    let mut seconds: i64 = 0;
    let mut nanos: i64 = 0;
    let mut any = false;
    let add = |seconds: i64, n: &str, per: i64| -> Option<i64> {
        seconds.checked_add(n.parse::<i64>().ok()?.checked_mul(per)?)
    };
    if let Some(d) = part(&mut rest, 'd') {
        seconds = add(seconds, d, 86_400)?;
        any = true;
    }
    if let Some(t) = rest.strip_prefix('t') {
        rest = t;
        let mut timed = false;
        if let Some(h) = part(&mut rest, 'h') {
            seconds = add(seconds, h, 3600)?;
            timed = true;
        }
        if let Some(m) = part(&mut rest, 'm') {
            seconds = add(seconds, m, 60)?;
            timed = true;
        }
        // Seconds, with up to nine digits of fraction after `.` or `,`,
        // which take the sign of the seconds.
        let r = rest;
        let sign = usize::from(r.starts_with(['-', '+']));
        let digits = r[sign..].bytes().take_while(u8::is_ascii_digit).count();
        if digits > 0 {
            let whole = &r[..sign + digits];
            let mut after = &r[sign + digits..];
            let mut fraction = 0i64;
            if let Some(f) = after.strip_prefix(['.', ',']) {
                let n = f.bytes().take_while(u8::is_ascii_digit).count();
                if n > 9 {
                    return None;
                }
                fraction = if n == 0 { 0 } else { format!("{:0<9}", &f[..n]).parse().ok()? };
                after = &f[n..];
            }
            if let Some(a) = after.strip_prefix('s') {
                seconds = add(seconds, whole, 1)?;
                nanos = if whole.starts_with('-') { -fraction } else { fraction };
                rest = a;
                timed = true;
            }
        }
        if !timed {
            return None;
        }
        any = true;
    }
    if !any || !rest.is_empty() {
        return None;
    }
    let total = i128::from(seconds) * 1_000_000_000 + i128::from(nanos);
    Some(if negate { -total } else { total })
}

#[cfg(test)]
mod tests;
