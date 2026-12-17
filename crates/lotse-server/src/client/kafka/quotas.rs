//! Kafka's client quota requests (ADR 0158): `DescribeClientQuotas` and `AlterClientQuotas`, checked as Kafka
//! checks them and run as the native `DescribeLimits` and `AlterRate` of ADR 0148 in the listener's tenant.
//!
//! Lotse limits by principal, not by client id or address: the one entity taken is a named `user`, alone. Its
//! `producer_byte_rate` and `consumer_byte_rate` are that user's byte rates in and out of the tenant, in bytes per
//! second. The default user, an entity of type `client-id` or `ip`, a user combined with a client id, and any other
//! key (`request_percentage`, `controller_mutation_rate`, `connection_creation_rate`) are `INVALID_REQUEST`, naming
//! what Lotse does not take. Lotse has no per-user default: Kafka's default is each user's own limit, replaced by a
//! quota of their own, while the tenant's own rate is one meter for everyone in the tenant on a node, which applies
//! beside each user's; it is set natively by a cluster admin and never described here as the default user
//! (ADR 0158).
//!
//! Kafka asks `ALTER_CONFIGS` on the Cluster resource for an alter and `DESCRIBE_CONFIGS` for a describe. Rates are
//! set by admins of the whole tenant and cluster admins (ADR 0148), so here those are asked by role and never by an
//! ACL (ADR 0156): an alter needs a role that sets user rates in the tenant, a describe one that lists every rate
//! of it ([`lists_rates`]). Without it the whole request is refused with `CLUSTER_AUTHORIZATION_FAILED`, audited
//! in the listener's tenant.
//!
//! Each alter entry is validated as Kafka's `ClientQuotaControlManager` validates it, then judged as the metadata
//! leader judges an `AlterRate` ([`alter_rate_change`]) against this node's applied state: a rate a cluster admin
//! set only a cluster admin changes, and while cluster version 0.2 is in force every entry is `UNSUPPORTED_VERSION`
//! and nothing is sent; while this node's metadata view may be behind and does not have 0.5 in force, every entry is
//! `LEADER_NOT_AVAILABLE`, which clients retry, and nothing is sent (ADR 0164). `validate_only` stops there. Otherwise each user is one native `AlterRate` forwarded to the
//! metadata leader (ADR 0152), which judges it again. From cluster version 0.5 it names the directions it changes
//! (tag 0), and the leader writes them so that the other is kept as it is when the change applies; before 0.5 a
//! node does not send the tag, and a direction the entry leaves alone is taken from this node's applied state, so
//! a change of it in flight can be undone (a known gap).

use std::collections::{BTreeMap, BTreeSet};

use lotse_auth::roles::Subject;
use lotse_kafka::frame::{self, KafkaResponse, RequestHeader};
use lotse_kafka::messages::alter_client_quotas_request::EntryData as AlterEntry;
use lotse_kafka::messages::alter_client_quotas_response::{EntityData as AlteredEntity, EntryData as AlteredEntry};
use lotse_kafka::messages::describe_client_quotas_response::{
    EntityData as DescribedEntity, EntryData as DescribedEntry, ValueData,
};
use lotse_kafka::messages::{
    AlterClientQuotasRequest, AlterClientQuotasResponse, DescribeClientQuotasRequest, DescribeClientQuotasResponse,
};
use lotse_kafka::wire;
use lotse_proto::{AlterRateRequest, DescribeLimitsRequest, ErrorCode, GroupIndex, Request, Response, SubjectRef};
use lotse_rt::Runtime;

use super::topics::Writes;
use super::{KafkaCtx, Plan, Reply, Then, Translating, code, kafka_error, refusal};
use crate::client::limits::{alter_rate_change, lists_rates};
use crate::metadata::MetadataState;
use crate::replica::StateMachine;
use crate::version::KAFKA_SINCE;

/// Kafka's entity types (`ClientQuotaEntity`).
const USER: &str = "user";
const CLIENT_ID: &str = "client-id";
const IP: &str = "ip";

/// The quota keys Lotse takes: a user's byte rate in and out.
const PRODUCER_BYTE_RATE: &str = "producer_byte_rate";
const CONSUMER_BYTE_RATE: &str = "consumer_byte_rate";

/// Kafka's other quota keys (`QuotaConfig`), which Lotse does not take.
const NOT_TAKEN: [&str; 3] = ["request_percentage", "controller_mutation_rate", "connection_creation_rate"];

/// Kafka's filter match types (`ClientQuotaFilterComponent`).
const MATCH_EXACT: i8 = 0;
const MATCH_DEFAULT: i8 = 1;
const MATCH_SPECIFIED: i8 = 2;

/// An entity's or a request's code and message in an answer.
type Outcome = (i16, Option<String>);

fn invalid(why: impl Into<String>) -> Outcome {
    (code::INVALID_REQUEST, Some(wire::fit(why.into())))
}

/// Kafka's code for a native answer to an `AlterRate` or a `DescribeLimits`: one refused before anything was written
/// (`NOT_LEADER`, also from a forward that was not sent) is `LEADER_NOT_AVAILABLE`, which clients retry; one whose
/// fate is unknown `REQUEST_TIMED_OUT`; a refusal of access the Cluster's; a tenant gone `INVALID_REQUEST`; the rest
/// as [`kafka_error`] says.
fn quota_code(native: ErrorCode) -> i16 {
    match native {
        ErrorCode::NOT_LEADER | ErrorCode::COORDINATOR_NOT_AVAILABLE => code::LEADER_NOT_AVAILABLE,
        ErrorCode::REQUEST_TIMED_OUT => code::REQUEST_TIMED_OUT,
        ErrorCode::UNKNOWN_RESOURCE => code::INVALID_REQUEST,
        other => kafka_error(other, code::CLUSTER_AUTHORIZATION_FAILED),
    }
}

/// The native answer as Kafka's code and message.
fn outcome(response: &Response) -> Outcome {
    let (error, why) = match response {
        Response::Admin(a) => (a.error, a.error_msg.clone()),
        Response::DescribeLimits(d) => (d.error, None),
        other => match refusal(other) {
            Some(r) => r,
            None => return (code::UNKNOWN_SERVER_ERROR, None),
        },
    };
    if error == ErrorCode::NONE { (code::NONE, None) } else { (quota_code(error), why.map(wire::fit)) }
}

fn answered(header: &RequestHeader, response: KafkaResponse, denied: Vec<Request>) -> Plan {
    let reply = Reply::Frame(frame::encode_response(header, &response));
    Plan { side: Vec::new(), then: Then::Answer(reply), denied }
}

/// This node's applied metadata state.
fn applied<'a, R: Runtime, S: StateMachine>(at: &Translating<'a, R, S>) -> Option<&'a MetadataState> {
    at.view.admin.metadata.and_then(|g| at.groups.get(&g)).map(|r| r.metadata())
}

/// The subject of a user entity's name: `None` for the default user, the tenant's own rate.
fn subject_of(name: Option<&str>) -> Option<SubjectRef> {
    name.map(|n| SubjectRef { group: false, name: n.to_string() })
}

/// A Kafka filter, as Kafka's `ClientQuotasImage.describe` reads it: each entity type an exact name (`Some`), the
/// default (`None`), or any.
struct Filter {
    exact: BTreeMap<String, Option<String>>,
    any: BTreeSet<String>,
    strict: bool,
}

impl Filter {
    /// The filter of `r`, or Kafka's refusal of it.
    fn of(r: &DescribeClientQuotasRequest) -> Result<Filter, Outcome> {
        let mut f = Filter { exact: BTreeMap::new(), any: BTreeSet::new(), strict: r.strict };
        for c in &r.components {
            let t = c.entity_type.as_str();
            if t.is_empty() {
                return Err(invalid("Invalid empty entity type."));
            }
            if f.exact.contains_key(t) || f.any.contains(t) {
                return Err(invalid(format!("Entity type {t} cannot appear more than once in the filter.")));
            }
            if ![USER, CLIENT_ID, IP].contains(&t) {
                return Err((code::UNSUPPORTED_VERSION, Some(wire::fit(format!("Unsupported entity type {t}")))));
            }
            match c.match_type {
                MATCH_EXACT => match &c.r#match {
                    Some(name) => {
                        f.exact.insert(t.to_string(), Some(name.clone()));
                    }
                    None => return Err(invalid("Request specified MATCH_TYPE_EXACT, but set match string to null.")),
                },
                MATCH_DEFAULT if c.r#match.is_some() => {
                    return Err(invalid("Request specified MATCH_TYPE_DEFAULT, but also specified a match string."));
                }
                MATCH_DEFAULT => {
                    f.exact.insert(t.to_string(), None);
                }
                MATCH_SPECIFIED if c.r#match.is_some() => {
                    return Err(invalid("Request specified MATCH_TYPE_SPECIFIED, but also specified a match string."));
                }
                MATCH_SPECIFIED => {
                    f.any.insert(t.to_string());
                }
                other => {
                    let why = format!("Unknown match type {other}");
                    return Err((code::UNSUPPORTED_VERSION, Some(wire::fit(why))));
                }
            }
        }
        let has = |t: &str| f.exact.contains_key(t) || f.any.contains(t);
        if has(IP) && (has(USER) || has(CLIENT_ID)) {
            return Err(invalid(
                "Invalid entity filter component combination. IP filter component should not be used with user or \
                 clientId filter component.",
            ));
        }
        Ok(f)
    }

    /// Whether the entity of one user, `None` the default, matches: a strict filter names every type the entity
    /// has, and each type named must be the entity's with the name asked for.
    fn matches(&self, user: Option<&str>) -> bool {
        // Lotse's entities have one type: `user`.
        if self.strict && self.exact.len() + self.any.len() != 1 {
            return false;
        }
        let exact = self.exact.iter().all(|(t, name)| t == USER && name.as_deref() == user);
        exact && self.any.iter().all(|t| t == USER)
    }
}

/// What a `DescribeClientQuotas` answer needs.
pub(crate) struct DescribeQuotasCtx {
    header: RequestHeader,
    tenant: String,
    filter: Filter,
}

impl DescribeQuotasCtx {
    pub(crate) fn header(&self) -> &RequestHeader {
        &self.header
    }

    /// Kafka's answer: each user rate of the tenant the filter matches, with the directions it limits. IdP group
    /// rates have no Kafka entity and are left out.
    pub(crate) fn answer(self, response: &Response) -> DescribeClientQuotasResponse {
        let rates = match response {
            Response::DescribeLimits(d) if d.error == ErrorCode::NONE => &d.rates,
            other => {
                let (error_code, error_message) = outcome(other);
                return DescribeClientQuotasResponse { error_code, error_message, entries: None, ..Default::default() };
            }
        };
        let entries = rates
            .iter()
            .filter(|r| r.tenant == self.tenant)
            // The tenant's own rate is not Kafka's default user, and IdP groups have no entity: neither is shown.
            .filter_map(|r| match &r.subject {
                Some(s) if !s.group => Some((Some(s.name.as_str()), r)),
                _ => None,
            })
            .filter(|(user, _)| self.filter.matches(*user))
            .map(|(user, r)| {
                let values = [(PRODUCER_BYTE_RATE, r.in_bps), (CONSUMER_BYTE_RATE, r.out_bps)]
                    .into_iter()
                    .filter_map(|(key, bps)| {
                        bps.map(|bps| ValueData { key: key.to_string(), value: bps as f64, ..Default::default() })
                    })
                    .collect();
                let entity = DescribedEntity {
                    entity_type: USER.to_string(),
                    entity_name: user.map(str::to_string),
                    ..Default::default()
                };
                DescribedEntry { entity: vec![entity], values, ..Default::default() }
            })
            .collect();
        DescribeClientQuotasResponse { entries: Some(entries), ..Default::default() }
    }
}

/// `DescribeClientQuotas`, versions 0 and 1.
pub(super) fn describe<R: Runtime, S: StateMachine>(at: Translating<'_, R, S>, r: DescribeClientQuotasRequest) -> Plan {
    let tenant = at.listener.tenant.clone();
    let native = Request::DescribeLimits(DescribeLimitsRequest { tenant: Some(tenant.clone()) });
    if !lists_rates(at.view.access, at.principal, &tenant) {
        let why =
            format!("{} may not list the rates of tenant {tenant}; an admin of the whole tenant may", at.principal);
        let response = DescribeClientQuotasResponse {
            error_code: code::CLUSTER_AUTHORIZATION_FAILED,
            error_message: Some(wire::fit(why)),
            entries: None,
            ..Default::default()
        };
        return answered(&at.header, KafkaResponse::DescribeClientQuotas(response), vec![native]);
    }
    let filter = match Filter::of(&r) {
        Ok(f) => f,
        Err((error_code, error_message)) => {
            let response =
                DescribeClientQuotasResponse { error_code, error_message, entries: None, ..Default::default() };
            return answered(&at.header, KafkaResponse::DescribeClientQuotas(response), Vec::new());
        }
    };
    let ctx = KafkaCtx::DescribeClientQuotas(DescribeQuotasCtx { header: at.header.clone(), tenant, filter });
    // Served by any node whose replica of the metadata group keeps up, as the native `DescribeLimits` is.
    let at_least = at.view.admin.metadata.map(|group| GroupIndex { group, index: 0 }).into_iter().collect();
    Plan { side: Vec::new(), then: Then::Read(Box::new((native, ctx)), at_least), denied: Vec::new() }
}

/// The rates an entry sets: `Some(Some(bps))` sets a direction, `Some(None)` removes it, `None` leaves it.
#[derive(Default)]
struct Ops {
    in_bps: Option<Option<u64>>,
    out_bps: Option<Option<u64>>,
}

/// The user an entry names, validated as Kafka's `validateEntity` validates it and then as Lotse takes it: a
/// named user alone.
fn entity(entry: &AlterEntry) -> Result<String, Outcome> {
    if entry.entity.is_empty() {
        return Err(invalid("Invalid empty client quota entity"));
    }
    let mut types: BTreeMap<&str, Option<&str>> = BTreeMap::new();
    for e in &entry.entity {
        let t = e.entity_type.as_str();
        if ![USER, CLIENT_ID, IP].contains(&t) {
            return Err(invalid(format!("Unhandled client quota entity type: {t}")));
        }
        if e.entity_name.as_deref() == Some("") {
            return Err(invalid(format!("Empty {t} not supported")));
        }
        if types.insert(t, e.entity_name.as_deref()).is_some() {
            return Err(invalid(format!("Entity type {t} appears more than once in the entity")));
        }
    }
    if types.contains_key(IP) && types.len() > 1 {
        return Err(invalid(
            "Invalid quota entity combination, IP entity should not be combined with User or ClientId",
        ));
    }
    match types.into_iter().collect::<Vec<_>>().as_slice() {
        [(USER, Some(name))] => Ok(name.to_string()),
        [(USER, None)] => Err(invalid(
            "Lotse has no default user quota: each user is limited by their own rate. The tenant-wide rate, one \
             limit for all users of the tenant together on a node, is set natively by a cluster admin (AlterRate, \
             set_rate)",
        )),
        _ => Err(invalid(
            "Lotse limits by principal: it takes quotas of a user alone, not of a client id or an IP address",
        )),
    }
}

/// The rates an entry's operations set, validated as Kafka's `validateQuotaKeyValue` validates a value: a later
/// operation on a key replaces an earlier one, as in Kafka.
fn ops(entry: &AlterEntry) -> Result<Ops, Outcome> {
    let mut ops = Ops::default();
    for op in &entry.ops {
        let key = op.key.as_str();
        let slot = match key {
            PRODUCER_BYTE_RATE => &mut ops.in_bps,
            CONSUMER_BYTE_RATE => &mut ops.out_bps,
            k if NOT_TAKEN.contains(&k) => {
                return Err(invalid(format!(
                    "Lotse does not take the quota {k}; it limits a user's producer_byte_rate and consumer_byte_rate"
                )));
            }
            k => return Err(invalid(format!("Invalid configuration key {k}"))),
        };
        if op.remove {
            *slot = Some(None);
            continue;
        }
        let v = op.value;
        if !v.is_finite() || v.fract() != 0.0 {
            return Err(invalid(format!("Integer value required for {key}, got {v}")));
        }
        // Kafka takes a byte rate as a long; Lotse's rates are at least 1 byte per second.
        if v < 1.0 || v >= i64::MAX as f64 {
            return Err(invalid(format!("Quota {key} must be between 1 and {} bytes per second, got {v}", i64::MAX)));
        }
        *slot = Some(Some(v as u64));
    }
    Ok(ops)
}

/// An entry's entity as the answer echoes it.
fn echoed(entry: &AlterEntry) -> Vec<AlteredEntity> {
    entry
        .entity
        .iter()
        .map(|e| AlteredEntity {
            entity_type: e.entity_type.clone(),
            entity_name: e.entity_name.clone(),
            ..Default::default()
        })
        .collect()
}

/// `AlterClientQuotas`, versions 0 and 1.
pub(super) fn alter<R: Runtime, S: StateMachine>(at: Translating<'_, R, S>, r: AlterClientQuotasRequest) -> Plan {
    let header = at.header.clone();
    let tenant = at.listener.tenant.clone();
    let rate = |user: Option<String>, in_bps, out_bps, directions| AlterRateRequest {
        tenant: tenant.clone(),
        subject: subject_of(user.as_deref()),
        in_bps,
        out_bps,
        directions,
    };
    let result = |entry: &AlterEntry, (error_code, error_message): Outcome| AlteredEntry {
        error_code,
        error_message,
        entity: echoed(entry),
        ..Default::default()
    };
    // Whether the principal sets user rates in the tenant at all, as the native request asks it. The access check
    // of an `AlterRate` for a user looks at the tenant alone, never the name, so an empty one stands for any user;
    // it is never sent, only checked and, refused, audited.
    let probe = Request::AlterRate(rate(Some(String::new()), None, None, None));
    if let Err(why) = at.view.access.check(at.principal, at.host, &probe) {
        let why = wire::fit(why);
        let entries =
            r.entries.iter().map(|e| result(e, (code::CLUSTER_AUTHORIZATION_FAILED, Some(why.clone())))).collect();
        let response = AlterClientQuotasResponse { entries, ..Default::default() };
        return answered(&header, KafkaResponse::AlterClientQuotas(response), vec![probe]);
    }
    let Some(state) = applied(&at) else {
        let why = "this node holds no metadata state yet".to_string();
        let entries = r.entries.iter().map(|e| result(e, (code::LEADER_NOT_AVAILABLE, Some(why.clone())))).collect();
        let response = AlterClientQuotasResponse { entries, ..Default::default() };
        return answered(&header, KafkaResponse::AlterClientQuotas(response), Vec::new());
    };
    // Which form each entry takes, and whether rates may be set at all, follow the cluster version: while this
    // node cannot tell whether 0.5 is in force (ADR 0164), every entry is asked again and nothing is sent.
    if at.kafka_version() == crate::client::Version::Unknown {
        let why = crate::client::VERSION_UNKNOWN.to_string();
        let entries = r.entries.iter().map(|e| result(e, (code::LEADER_NOT_AVAILABLE, Some(why.clone())))).collect();
        let response = AlterClientQuotasResponse { entries, ..Default::default() };
        return answered(&header, KafkaResponse::AlterClientQuotas(response), Vec::new());
    }

    // A user named in more than one entry is refused in each: which one would win is not said.
    let mut named: BTreeMap<String, usize> = BTreeMap::new();
    for e in &r.entries {
        if let Ok(user) = entity(e) {
            *named.entry(user).or_default() += 1;
        }
    }
    let mut outcomes: Vec<Option<Outcome>> = Vec::with_capacity(r.entries.len());
    let mut sends: Vec<(usize, AlterRateRequest)> = Vec::new();
    let mut denied = Vec::new();
    for (i, e) in r.entries.iter().enumerate() {
        let checked = entity(e).and_then(|user| {
            if named.get(&user).is_some_and(|n| *n > 1) {
                return Err(invalid("the entity is named in more than one entry of the request"));
            }
            Ok((user, ops(e)?))
        });
        let (user, ops) = match checked {
            Ok(c) => c,
            Err(o) => {
                outcomes.push(Some(o));
                continue;
            }
        };
        let directions = u8::from(ops.in_bps.is_some()) | u8::from(ops.out_bps.is_some()) << 1;
        let req = if directions != 0 && state.writes(KAFKA_SINCE) {
            // The leader keeps the direction not named as it is when the change applies (ADR 0158).
            rate(Some(user), ops.in_bps.flatten(), ops.out_bps.flatten(), Some(directions))
        } else {
            // Before 0.5 the tag is not sent: a direction the entry leaves alone keeps what this node has applied.
            let held = state.rates.get(&(tenant.clone(), Some(Subject::User(user.clone()))));
            let in_bps = ops.in_bps.unwrap_or_else(|| held.and_then(|h| h.in_bps));
            let out_bps = ops.out_bps.unwrap_or_else(|| held.and_then(|h| h.out_bps));
            rate(Some(user), in_bps, out_bps, None)
        };
        // Judged as the metadata leader judges it: the version in force, the role, a rate a cluster admin set.
        match alter_rate_change(at.view.access, state, at.principal, &req) {
            Err((error, why)) => {
                if error == ErrorCode::UNAUTHORIZED {
                    denied.push(Request::AlterRate(req));
                }
                outcomes.push(Some((quota_code(error), Some(wire::fit(why)))));
            }
            // An entry with no operation changes nothing: judged, and not sent.
            Ok(_) if r.validate_only || directions == 0 => outcomes.push(Some((code::NONE, None))),
            Ok(_) => {
                sends.push((i, req));
                outcomes.push(None);
            }
        }
    }

    let requests: Vec<_> = sends.iter().map(|(_, req)| (Request::AlterRate(req.clone()), None)).collect();
    let entries = r.entries;
    let answer = move |responses: &[Response]| {
        let mut outcomes = outcomes;
        for ((i, _), response) in sends.iter().zip(responses) {
            outcomes[*i] = Some(outcome(response));
        }
        let entries = entries
            .iter()
            .zip(outcomes)
            .map(|(e, o)| result(e, o.unwrap_or((code::UNKNOWN_SERVER_ERROR, None))))
            .collect();
        let response = AlterClientQuotasResponse { entries, ..Default::default() };
        Reply::Frame(frame::encode_response(&header, &KafkaResponse::AlterClientQuotas(response)))
    };
    if requests.is_empty() {
        return Plan { side: Vec::new(), then: Then::Answer(answer(&[])), denied };
    }
    Plan { side: Vec::new(), then: Then::Writes(Writes { requests, answer: Box::new(answer) }), denied }
}
