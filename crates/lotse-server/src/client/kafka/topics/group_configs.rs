//! Kafka's config requests for a group (resource type `GROUP`, 32):
//! `DescribeConfigs`, `IncrementalAlterConfigs` and the legacy
//! `AlterConfigs`, on the group configs of the metadata state
//! (`MetadataState::group_config`) and the native `AlterGroupConfigs`.
//!
//! Kafka 4.4.0 answers them as follows, and so does Lotse:
//!
//! - A describe (`ConfigHelper.handleDescribeConfigsRequest`) needs
//!   `DESCRIBE_CONFIGS` on the group, else `GROUP_AUTHORIZATION_FAILED`
//!   (30); the empty name is `INVALID_REQUEST` (42). Any other group id is
//!   answered, whether or not such a group exists, with every config Kafka
//!   defines that is not internal, and an internal one only when the group
//!   sets it (`ConfigHelperUtils.createResponseConfig`). A value's source is
//!   the group's own (`GROUP_CONFIG`, 8), else the broker's synonym: here the
//!   cluster file's `[kafka]` default as a static broker config
//!   (`STATIC_BROKER_CONFIG`, 4), else Kafka's default (`DEFAULT_CONFIG`, 5);
//!   the synonyms list them in that order, the broker's under the broker
//!   config's name (`GroupConfig.ALL_GROUP_CONFIG_SYNONYMS`). A value is
//!   shown as Kafka parses it and prints it back (`ConfigDef.convertToString`).
//! - An alter is checked as Kafka's broker checks it before it forwards
//!   (`ConfigAdminManager.preprocess`: a resource named twice, a key named
//!   twice, a null value, each `INVALID_REQUEST`), then as its controller
//!   does (`ControllerApis.authorizeAlterResource`: `ALTER_CONFIGS` on the
//!   group, else 30; then `ConfigurationControlManager`: `APPEND` and
//!   `SUBTRACT` are `INVALID_CONFIG` (40) for every group config, since no
//!   group config is a list in Kafka's config schema; then
//!   `ControllerConfigurationValidator`: the empty name 42, an unknown key or
//!   a bad value 40). The legacy `AlterConfigs` takes a group too, as
//!   Kafka's controller does: the group's configs become those named.
//!
//! Lotse adds the cluster version: group configs are a format of 0.5, so
//! below it an alter is `UNSUPPORTED_VERSION` (35), and while this node
//! cannot tell `LEADER_NOT_AVAILABLE`, which clients retry (ADR 0164). All
//! of it is judged on this node before anything is sent, so `validate_only`
//! writes nothing; the rest is one native `AlterGroupConfigs` forwarded to
//! the metadata leader, which judges it again against its own state.
//!
//! Stricter than Kafka, only an admin of the whole tenant names a group's
//! dead-letter topic or switches the copy into it on (ADR 0166). Whether a
//! request does depends on what the group holds, which this node may know
//! too late, so the leader alone judges it: a request with either is forwarded with
//! `validate_only` too, and a refusal comes back as 30.

use std::collections::{BTreeMap, BTreeSet};

use lotse_kafka::messages::describe_configs_response::{DescribeConfigsResourceResult, DescribeConfigsSynonym};
use lotse_proto::{AlterGroupConfigsRequest, DescribeGroupConfigsRequest, Request};

use super::{APPEND, DELETE, Decided, Forwarded, How, Op, SET, SUBTRACT, Translating, VERSION_UNKNOWN, code};
use crate::client::group_configs::gives_away;
use crate::kafka_configs::Kind;
use crate::kafka_configs::group::{self, GROUP_CONFIGS, GroupConfig, GroupConfigs, Source};
use crate::replica::StateMachine;

/// Kafka's config sources a group config's value comes from.
const STATIC_BROKER_CONFIG: i8 = 4;
const DEFAULT_CONFIG: i8 = 5;
const GROUP_CONFIG: i8 = 8;

/// The broker config Kafka 4.4.0 names as a group config's synonym
/// (`GroupConfig.ALL_GROUP_CONFIG_SYNONYMS`): `group.` and the group
/// config's name, but for the streams assignor, and none for the keys a
/// broker has no default of.
fn broker_synonym(name: &str) -> Option<String> {
    match name {
        "share.auto.offset.reset"
        | "share.isolation.level"
        | "share.renew.acknowledge.enable"
        | group::DLQ_TOPIC_NAME
        | group::DLQ_COPY_RECORD_ENABLE => None,
        "streams.assignor.name" => Some("group.streams.assignors".into()),
        other => Some(format!("group.{other}")),
    }
}

/// A value as Kafka shows it: parsed by its type (`ConfigDef.parseType`,
/// which trims it) and printed back (`ConfigDef.convertToString`). A value
/// kept was validated when it was set, so it parses; one that would not is
/// shown trimmed.
fn kafka_value(kind: Kind, raw: &str) -> String {
    let v = raw.trim();
    match kind {
        Kind::Int | Kind::Long => v.parse::<i64>().map_or_else(|_| v.to_string(), |n| n.to_string()),
        Kind::Boolean => v.to_ascii_lowercase(),
        Kind::List if v.is_empty() => String::new(),
        Kind::List => v.split(',').map(str::trim).collect::<Vec<_>>().join(","),
        Kind::String | Kind::Double => v.to_string(),
    }
}

/// One group config as Kafka's `ConfigHelper.createGroupConfigEntry`
/// describes it for a group with `held`.
fn entry(
    c: &GroupConfig,
    held: &GroupConfigs,
    defaults: &crate::KafkaGroupDefaults,
    with_synonyms: bool,
) -> DescribeConfigsResourceResult {
    let synonym = |name: &str, value: Option<String>, source: i8| DescribeConfigsSynonym {
        name: name.to_string(),
        value,
        source,
        ..Default::default()
    };
    let mut synonyms = Vec::new();
    if let Some(v) = held.get(c.name) {
        synonyms.push(synonym(c.name, Some(kafka_value(c.kind, v)), GROUP_CONFIG));
    }
    // Without the group's own value, what `effective` gives is the cluster's default or Kafka's.
    let cluster = group::effective(c.name, &GroupConfigs::new(), defaults).filter(|(_, s)| *s == Source::Cluster);
    let kafka_default = c.default.map(|d| kafka_value(c.kind, d));
    match broker_synonym(c.name) {
        Some(broker) => {
            if let Some((v, _)) = cluster {
                synonyms.push(synonym(&broker, Some(v), STATIC_BROKER_CONFIG));
            }
            if let Some(d) = kafka_default {
                synonyms.push(synonym(&broker, Some(d), DEFAULT_CONFIG));
            }
        }
        None => {
            if let Some(d) = kafka_default {
                synonyms.push(synonym(c.name, Some(d), DEFAULT_CONFIG));
            }
        }
    }
    let source = synonyms.first().map_or(DEFAULT_CONFIG, |s| s.source);
    let value = group::effective(c.name, held, defaults).map(|(v, _)| kafka_value(c.kind, &v));
    DescribeConfigsResourceResult {
        name: c.name.into(),
        value,
        read_only: false,
        config_source: source,
        is_sensitive: false,
        synonyms: if with_synonyms { synonyms } else { Vec::new() },
        config_type: c.kind.code(),
        documentation: None,
        ..Default::default()
    }
}

/// `DescribeConfigs` of group `name` in the listener's tenant: its configs,
/// those in `keys` when given, from this node's metadata state, as a Kafka
/// broker answers from its own metadata image; or Kafka's error and message.
/// A principal refused is recorded in `denied`, to be audited.
pub(super) fn describe<R: lotse_rt::Runtime, S: StateMachine>(
    at: &Translating<'_, R, S>,
    name: &str,
    keys: Option<&BTreeSet<String>>,
    synonyms: bool,
    denied: &mut Vec<Request>,
) -> Result<Vec<DescribeConfigsResourceResult>, (i16, Option<String>)> {
    let tenant = at.listener.tenant.clone();
    let asked = Request::DescribeGroupConfigs(DescribeGroupConfigsRequest { groups: vec![name.to_string()], tenant });
    // Authorized by name first, as Kafka does: the answer says nothing of whether the group exists.
    if at.view.access.check(at.principal, at.host, &asked).is_err() {
        denied.push(asked);
        return Err((code::GROUP_AUTHORIZATION_FAILED, None));
    }
    if name.is_empty() {
        return Err((code::INVALID_REQUEST, Some("Group name must not be empty".into())));
    }
    let Some(state) = at.state() else {
        let why = "this broker holds no copy of the cluster's metadata yet; ask again";
        return Err((code::LEADER_NOT_AVAILABLE, Some(why.into())));
    };
    let held = state.group_config(&at.listener.tenant, name);
    let defaults = &at.view.node.kafka_group_defaults;
    Ok(GROUP_CONFIGS
        .iter()
        .filter(|c| !c.internal || held.contains_key(c.name))
        .filter(|c| keys.is_none_or(|k| k.contains(c.name)))
        .map(|c| entry(c, held, defaults, synonyms))
        .collect())
}

/// `IncrementalAlterConfigs` (`replace` false) or `AlterConfigs` (`replace`
/// true) of group `name` in the listener's tenant, `once` false when the
/// request names the group more than once: what it comes to, the native
/// `AlterGroupConfigs` added to `requests` when it is to be written, a
/// refused principal to `denied`.
pub(super) fn alter<R: lotse_rt::Runtime, S: StateMachine>(
    at: &Translating<'_, R, S>,
    name: &str,
    ops: &[Op],
    (once, replace, validate_only): (bool, bool, bool),
    requests: &mut Vec<Forwarded>,
    denied: &mut Vec<Request>,
) -> Decided {
    let tenant = at.listener.tenant.clone();
    // What Kafka's broker checks before it forwards.
    if !once {
        return Decided::fail(code::INVALID_REQUEST, "Each resource must appear at most once.");
    }
    if !super::repeated(ops.iter().map(|o| o.0.as_str())).is_empty() {
        return Decided::fail(code::INVALID_REQUEST, "Error due to duplicate config keys");
    }
    // A legacy `AlterConfigs`' null value comes here as a DELETE; an incremental DELETE needs no value.
    let nulls: Vec<&str> =
        ops.iter().filter(|(_, op, v)| v.is_none() && (replace || *op != DELETE)).map(|o| o.0.as_str()).collect();
    if !nulls.is_empty() {
        return Decided::fail(code::INVALID_REQUEST, format!("Null value not supported for : {}", nulls.join(", ")));
    }
    // Then what Kafka's controller checks, authorization first.
    let request = |set, delete, validate_only| {
        Request::AlterGroupConfigs(AlterGroupConfigsRequest {
            group: name.to_string(),
            tenant: tenant.clone(),
            set,
            delete,
            validate_only,
        })
    };
    let asked = request(Vec::new(), Vec::new(), validate_only);
    if at.view.access.check(at.principal, at.host, &asked).is_err() {
        denied.push(asked);
        return Decided::Done(code::GROUP_AUTHORIZATION_FAILED, None);
    }
    let Some(state) = at.state() else {
        return Decided::fail(code::LEADER_NOT_AVAILABLE, "this broker holds no copy of the cluster's metadata yet");
    };
    let mut changes: BTreeMap<String, Option<String>> = BTreeMap::new();
    for (key, op, value) in ops {
        let change = match (*op, value) {
            (SET, Some(v)) => Some(v.clone()),
            (DELETE, _) => None,
            (APPEND | SUBTRACT, _) => {
                let verb = if *op == APPEND { "APPEND" } else { "SUBTRACT" };
                let why = format!("Can't {verb} to key {key} because its type is not LIST.");
                return Decided::fail(code::INVALID_CONFIG, why);
            }
            (op, _) => return Decided::fail(code::INVALID_REQUEST, format!("Unknown config operation {op} for {key}")),
        };
        changes.insert(key.clone(), change);
    }
    if replace {
        // The legacy request's configs are the group's whole: every key it does not name goes.
        for key in state.group_config(&tenant, name).keys() {
            changes.entry(key.clone()).or_insert(None);
        }
    }
    if let Some((e, why)) = at.kafka_version().refusal(
        (code::UNSUPPORTED_VERSION, group::GroupConfigError::TooEarly.to_string()),
        (code::LEADER_NOT_AVAILABLE, VERSION_UNKNOWN.to_string()),
    ) {
        return Decided::fail(e, why);
    }
    if let Err(e) = group::alter_change(state, &tenant, name, &changes) {
        return Decided::fail(e.code(), e.to_string());
    }
    let restricted = changes.iter().any(|(k, v)| v.as_ref().is_some_and(|v| gives_away(k, v)));
    if (validate_only && !restricted) || changes.is_empty() {
        return Decided::ok();
    }
    let (mut set, mut delete) = (Vec::new(), Vec::new());
    for (key, value) in changes {
        match value {
            Some(v) => set.push((key, v)),
            None => delete.push(key),
        }
    }
    // The metadata leader judges it again against its own state, and answers once it is applied.
    Decided::send(requests, request(set, delete, validate_only), None, How::Group)
}
