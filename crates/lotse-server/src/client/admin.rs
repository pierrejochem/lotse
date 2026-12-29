//! The metadata group's side of the protocol: `CreateStream`,
//! `CreateQueue`, `DeclareExchange`, `Bind`, `Unbind`, `DeleteResource`,
//! `DescribeConfigs` and `AlterConfigs` (state in [`crate::metadata`]),
//! including the Kafka topic configs a stream stores (ADR 0150).
//!
//! Only the metadata group's leader takes admin requests, and only once it
//! has applied an entry of its own term, so it checks names against
//! everything committed before. It places the new groups, proposes one
//! record and answers once that record is committed and applied here, under
//! the commit rule of the other writes: then it looks at the applied state
//! to tell the client whether this record created the resource or a
//! concurrent one did (`RESOURCE_EXISTS`, with that resource's id).
//!
//! The answer rests on the applied state, not on the record's term: a
//! create is acknowledged only if the resource with that name has exactly
//! the id this record's index gives. Even if this record was replaced, a
//! resource with that name and id exists, so the answer is true. The commit
//! rule still decides when to give up (`NOT_LEADER`, `REQUEST_TIMED_OUT`).
//! The other answers follow the same rule: a bind succeeded only if neither
//! side was deleted before it, an alter only if the queue still exists, and
//! a delete once the resource is gone, whoever deleted it.
//!
//! Only resources created at runtime can be deleted or changed: configured
//! ones would come back with the next restart. `DescribeConfigs` is served
//! by the leader too, from its applied state, so a client reads its own
//! acknowledged changes.

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

use lotse_auth::roles::{Role as AccessRole, RoleBinding, Subject, Who};
use lotse_auth::scram::{ScramCredential, ScramHash};
use lotse_proto::{
    AdminResponse, AlterConfigsRequest, AlterRoleBindingsRequest, AlterUserRequest, BindRequest, ConfigEntry,
    CreatePartitionsRequest, CreateQueueRequest, CreateResponse, CreateStreamRequest, CreateTenantRequest,
    DeclareExchangeRequest, DeleteResourceRequest, DeleteTenantRequest, DescribeConfigsRequest,
    DescribeConfigsResponse, DescribeRoleBindingsResponse, DescribeTenantsResponse, DescribeUsersResponse, ErrorCode,
    LeaderHint, OutcomeResponse, ResourceConfigs, Response, RevokeCertificateRequest, RevokeSessionsRequest,
    RoleBindingData, TenantEntry, UserEntry, WhoAmIResponse, config_source, principal_kind, subject_kind,
};
use lotse_raft::{NodeId, Role};
use lotse_route::{Binding, ExchangeKind};
use lotse_rt::{Instant, Runtime};

use super::{Clients, ClusterView, Outbox, hint, outcome, write_applied};
use crate::auth::Principal;
use crate::kafka_configs;
use crate::metadata::{
    self, CertKey, Change, Cleanup, DEFAULT_DELETE_RETENTION_MS, MAX_PARTITIONS, MetadataState, QueueChange,
    QueueLimits, StreamChange, StreamSettings,
};
use crate::replica::{Proposed, Replica, StateMachine};
use crate::version::KAFKA_SINCE;
use crate::wire::GroupId;

type Groups<R, S> = BTreeMap<GroupId, Replica<R, S>>;

/// How long an admin record may take to commit.
const WRITE_TIMEOUT: Duration = Duration::from_secs(5);

/// What the cluster looks like to the admin handlers.
#[derive(Debug, Clone, Copy)]
pub(crate) struct AdminView<'a> {
    /// The metadata group, if there is one.
    pub(crate) metadata: Option<GroupId>,
    /// The audit group, if there is one (ADR 0149).
    pub(crate) audit: Option<GroupId>,
    /// Every node.
    pub(crate) nodes: &'a [NodeId],
    /// Groups every node hosts from the configuration.
    pub(crate) configured_groups: usize,
    /// Voters of the groups created at runtime.
    pub(crate) voters: &'a BTreeMap<GroupId, Vec<NodeId>>,
    /// SCRAM users from the node configuration.
    pub(crate) configured_users: &'a BTreeMap<String, ScramCredential>,
    /// The cluster's nodes, `(peer, client)`, those draining included.
    pub(crate) members: &'a BTreeMap<NodeId, (String, String)>,
    /// The first voters of the configured groups (the metadata and
    /// coordinator groups): the nodes of the configuration.
    pub(crate) configured_voters: &'a [NodeId],
    /// The node's retention for streams that set none of their own.
    pub(crate) retention: crate::RetentionConfig,
    /// The cluster's CA certificates, for recorded certificates.
    pub(crate) client_cas: &'a crate::auth::ClientCas,
    /// The renewal CA, for renewed certificates (ADR 0123).
    pub(crate) renewal: &'a crate::auth::RenewalSlot,
    /// The batch limit of the node's cluster file (ADR 0150), which applies
    /// from cluster version 0.5 ([`crate::version::batch_limit`]).
    pub(crate) max_batch_bytes: Option<usize>,
}

static NO_VOTERS: BTreeMap<GroupId, Vec<NodeId>> = BTreeMap::new();
static NO_USERS: BTreeMap<String, ScramCredential> = BTreeMap::new();
static NO_MEMBERS: BTreeMap<NodeId, (String, String)> = BTreeMap::new();
static NO_CAS: std::sync::LazyLock<crate::auth::ClientCas> = std::sync::LazyLock::new(Default::default);
static NO_RENEWAL: std::sync::LazyLock<crate::auth::RenewalSlot> = std::sync::LazyLock::new(Default::default);

impl Default for AdminView<'_> {
    fn default() -> Self {
        AdminView {
            metadata: None,
            audit: None,
            nodes: &[],
            configured_groups: 0,
            voters: &NO_VOTERS,
            configured_users: &NO_USERS,
            retention: crate::RetentionConfig::keep(),
            members: &NO_MEMBERS,
            configured_voters: &[],
            client_cas: &NO_CAS,
            renewal: &NO_RENEWAL,
            max_batch_bytes: None,
        }
    }
}

/// A stream's `max.message.bytes` when it sets none (ADR 0150): what the
/// cluster's batch limit in force allows.
fn max_message_bytes_default(state: Option<&metadata::MetadataState>, view: &ClusterView<'_>) -> ConfigEntry {
    ConfigEntry {
        key: kafka_configs::MAX_MESSAGE_BYTES.into(),
        value: kafka_configs::default_max_message_bytes(state, view.admin.max_batch_bytes).to_string(),
        source: config_source::DEFAULT,
    }
}

/// A stream's `min.insync.replicas` when it sets none (ADR 0150): 1, the
/// leader alone.
fn min_insync_default() -> ConfigEntry {
    ConfigEntry { key: kafka_configs::MIN_INSYNC_REPLICAS.into(), value: "1".into(), source: config_source::DEFAULT }
}

/// What to answer once an admin record is applied.
pub(crate) enum AdminThen {
    /// A create: the name, its tenant and the id this record gives it.
    Created { name: String, tenant: String, id: u64 },
    /// A bind, which holds only if neither side was deleted before it.
    Bound { exchange_id: u64, queue_id: u64 },
    /// An unbind.
    Unbound,
    /// A delete, which a queue named as a dead-letter queue survives.
    Deleted { resource_id: u64 },
    /// A changed setting of a queue that may have been deleted since.
    Altered { resource_id: u64 },
    /// Changed settings of a queue; refused when applied if its dead-letter
    /// queue no longer fits.
    AlteredQueue { resource_id: u64, change: QueueChange },
    /// A user's credential, a tenant or role bindings changed.
    Changed,
    /// A renewed certificate was recorded (ADR 0123): the answer carries
    /// its chain.
    Renewed { cert: crate::metadata::CertKey, chain: Vec<bytes::Bytes>, not_after_ms: u64 },
    /// A claim of the restart turn (ADR 0127), which holds only if the
    /// node has the turn once it applied: another claim may have come
    /// first.
    Turn { node: lotse_raft::NodeId },
    /// An access token (ADR 0133): its id is the record's index, and the
    /// answer carries it with the expiry. A Kafka delegation token (ADR
    /// 0159) names its own id and the hash it was made with: it holds only
    /// if the state keeps that token once the record applied, as a token
    /// that held the id already leaves the record without effect.
    Token { id: u64, expires_at_ms: u64, kept: Option<[u8; 32]> },
    /// Kafka ACLs removed (ADR 0156): the answer names, per filter, the
    /// entries it matched when the record was proposed.
    AclsDeleted { results: Vec<Vec<lotse_proto::AclBinding>> },
    /// Kafka ACLs added (ADR 0156), which hold only if the tenant holds
    /// them once the record applied: a tenant deleted meanwhile, or other
    /// creates that took it to its cap first, leave the record without
    /// effect.
    AclsAdded { tenant: String, acls: Vec<lotse_auth::acl::Acl> },
    /// A user's SCRAM credentials of the mechanisms named set (`Some`) or
    /// removed (`None`), the others kept (ADR 0157). It holds only if the
    /// user holds exactly that once the record applied: a write ahead of it
    /// in the log can leave it without effect (SCRAM-SHA-256's is never
    /// held alone), and it is then refused, not answered success.
    ScramAltered { user: String, set: Vec<(ScramHash, Option<ScramCredential>)> },
    /// A rate's directions named set (`Some`) or removed (`None`), the other
    /// kept (ADR 0158). It holds only if the rate is so once the record
    /// applied ([`super::limits::rate_held`]), and is then refused, not
    /// answered success.
    RateAltered {
        tenant: String,
        subject: Option<lotse_auth::roles::Subject>,
        directions: u8,
        in_bps: Option<u64>,
        out_bps: Option<u64>,
    },
    /// A partition's leader pinned to `node` for Kafka's preferred election
    /// (ADR 0160). It holds only if the pin is to `node` and `node` is still
    /// one of the group's voters once the record applied: a placement ahead
    /// of it can move the partition off `node`, which leaves the pin without
    /// effect, and it is then refused, not answered success.
    Pinned { group: GroupId, node: lotse_raft::NodeId },
}

impl AdminThen {
    /// The answer `code` in this request's response type.
    fn answer(&self, code: ErrorCode, resource_id: u64, h: Option<LeaderHint>) -> Response {
        match self {
            AdminThen::Created { .. } => created(code, resource_id, None, h),
            AdminThen::Bound { .. } | AdminThen::Unbound => outcome_response(code, h),
            AdminThen::Deleted { .. }
            | AdminThen::Altered { .. }
            | AdminThen::AlteredQueue { .. }
            | AdminThen::Turn { .. }
            | AdminThen::AclsAdded { .. }
            | AdminThen::ScramAltered { .. }
            | AdminThen::RateAltered { .. }
            | AdminThen::Pinned { .. }
            | AdminThen::Changed => admin_response(code, None, h),
            AdminThen::Renewed { chain, not_after_ms, .. } => renewed_response(code, None, h, chain, *not_after_ms),
            AdminThen::Token { id, expires_at_ms, .. } => super::tokens::created(code, None, h, *id, *expires_at_ms),
            AdminThen::AclsDeleted { results } => super::acls::deleted(code, None, h, results),
        }
    }
}

/// An admin record in flight.
pub(super) struct AdminWrite {
    reply: (Arc<Outbox>, u32),
    deadline: Instant,
    last: u64,
    term: u64,
    then: AdminThen,
}

impl Clients {
    /// The names this node has proposed or forwarded to create in `tenant`
    /// and not yet answered (ADR 0152): a Kafka client asking again for a
    /// topic it is creating does not propose it again.
    pub(super) fn creating_in(&self, tenant: &str) -> std::collections::BTreeSet<String> {
        self.admin_writes
            .iter()
            .filter_map(|w| match &w.then {
                AdminThen::Created { name, tenant: t, .. } if t == tenant => Some(name.clone()),
                _ => None,
            })
            .chain(self.forwarding_creates(tenant))
            .collect()
    }
}

fn created(error: ErrorCode, resource_id: u64, why: Option<&str>, leader_hint: Option<LeaderHint>) -> Response {
    Response::Create(CreateResponse { error, resource_id, error_msg: why.map(str::to_string), leader_hint })
}

fn outcome_response(error: ErrorCode, leader_hint: Option<LeaderHint>) -> Response {
    Response::Outcome(OutcomeResponse { error, leader_hint })
}

/// A `RenewCertificate` answer; the chain goes only with success.
pub(super) fn renewed_response(
    error: ErrorCode,
    why: Option<&str>,
    leader_hint: Option<LeaderHint>,
    chain: &[bytes::Bytes],
    not_after_ms: u64,
) -> Response {
    let ok = error == ErrorCode::NONE;
    Response::RenewCertificate(lotse_proto::RenewCertificateResponse {
        error,
        error_msg: why.map(str::to_string),
        leader_hint,
        chain: if ok { chain.to_vec() } else { Vec::new() },
        not_after_ms: if ok { not_after_ms } else { 0 },
    })
}

pub(super) fn admin_response(error: ErrorCode, why: Option<&str>, leader_hint: Option<LeaderHint>) -> Response {
    Response::Admin(AdminResponse { error, error_msg: why.map(str::to_string), leader_hint })
}

/// Why a resource from the configuration cannot be changed at runtime.
const CONFIGURED: &str = "the resource is in the node configuration; change it there";

/// Longest tenant name, bytes.
const MAX_TENANT_NAME: usize = 255;

/// A binding as the protocol carries it.
fn binding_data(b: &RoleBinding) -> RoleBindingData {
    let (subject_kind, subject) = match &b.subject {
        Subject::User(u) => (subject_kind::USER, u.clone()),
        Subject::Group(g) => (subject_kind::GROUP, g.clone()),
    };
    RoleBindingData { subject_kind, subject, role: b.role.code(), tenant: b.tenant.clone(), prefix: b.prefix.clone() }
}

/// Longest user name, bytes.
const MAX_USER_NAME: usize = 255;

/// The settings of a queue.
const ACK_TIMEOUT: &str = "ack.timeout.ms";
const MAX_DELIVERIES: &str = "max.deliveries";
const MESSAGE_TTL: &str = "message.ttl.ms";
const DEAD_LETTER: &str = "dead.letter.queue";
const SINGLE_ACTIVE: &str = "single.active.consumer";
const PRIORITY_LEVELS: &str = "priority.levels";
const RESUME_WINDOW: &str = "resume.window.ms";
/// A queue's length limit (ADR 0118).
const MAX_LENGTH: &str = "max.length";
const MAX_LENGTH_BYTES: &str = "max.length.bytes";
const OVERFLOW: &str = "overflow";
/// The most priority levels a queue may have.
const MAX_PRIORITY_LEVELS: u8 = 10;
/// The most deliveries a limit may name: a delivery count is 16 bits.
const MAX_DELIVERIES_LIMIT: u32 = u16::MAX as u32;
const RETENTION_MS: &str = "retention.ms";
const RETENTION_BYTES: &str = "retention.bytes";

const CLEANUP_POLICY: &str = "cleanup.policy";
/// How many replicas each partition of a stream or queue is to have
/// (ADR 0115); set on its own.
const REPLICATION_FACTOR: &str = "replication.factor";
const DELETE_RETENTION_MS: &str = "delete.retention.ms";
/// How old a stream's or queue's active segment may get before it closes
/// (ADR 0146); set on its own.
pub(super) const SEGMENT_MS: &str = "segment.ms";
/// The shortest segment age: more segments than one a minute per partition
/// would be files for nothing.
pub(super) const MIN_SEGMENT_MS: u64 = 60_000;
/// Why a Kafka topic config is refused below cluster version 0.5.
pub(super) fn kafka_configs_need_0_5() -> String {
    format!(
        "Kafka topic configs need cluster version {}; raise it with `lotse upgrade finalize`",
        crate::version::display(KAFKA_SINCE)
    )
}

/// Why `segment.ms` is not taken at creation.
const SEGMENT_MS_AT_CREATE: &str = "segment.ms is set on its own with AlterConfigs once the resource exists, \
                                    or at creation from cluster version 0.5";

/// A `segment.ms` value: a number of ms from [`MIN_SEGMENT_MS`].
pub(super) fn parse_segment_ms(v: &str) -> Result<u64, String> {
    match v.trim().parse::<u64>() {
        Ok(n) if n >= MIN_SEGMENT_MS => Ok(n),
        _ => Err(format!("{SEGMENT_MS} = {v}: a number of ms from {MIN_SEGMENT_MS}")),
    }
}

/// Sets (`Some`) or resets (`None`) one of a stream's settings: for the
/// retention limits a positive number or -1 for no limit, for
/// `cleanup.policy` `delete`, `compact` or both, for `delete.retention.ms`
/// a number of ms from 0, or -1 for keeping tombstones.
pub(super) fn set_stream(s: &mut StreamChange, key: &str, value: Option<&String>) -> Result<(), String> {
    if key == CLEANUP_POLICY {
        let parsed = match value {
            None => None,
            Some(v) => {
                Some(Cleanup::parse(v).ok_or_else(|| format!("{key} = {v}: delete, compact, or compact,delete"))?)
            }
        };
        if s.cleanup.is_some() {
            return Err(format!("{key} is given twice"));
        }
        s.cleanup = Some(parsed);
        return Ok(());
    }
    let tombstones = key == DELETE_RETENTION_MS;
    let parsed = match value {
        None => None,
        Some(v) => match v.parse::<i64>() {
            Ok(n) if n > 0 || n == -1 || (tombstones && n == 0) => Some(n),
            _ if tombstones => return Err(format!("{key} = {v}: a number of ms from 0, or -1 to keep tombstones")),
            _ => return Err(format!("{key} = {v}: a positive number, or -1 for no limit")),
        },
    };
    let slot = match key {
        RETENTION_MS => &mut s.retention_ms,
        RETENTION_BYTES => &mut s.retention_bytes,
        DELETE_RETENTION_MS => &mut s.delete_retention_ms,
        _ => {
            return Err(format!(
                "streams have no setting {key}; {RETENTION_MS}, {RETENTION_BYTES}, {CLEANUP_POLICY} and \
                 {DELETE_RETENTION_MS} can change"
            ));
        }
    };
    if slot.is_some() {
        return Err(format!("{key} is given twice"));
    }
    *slot = Some(parsed);
    Ok(())
}

/// The queue `name` as a dead-letter queue of the queue `from` (0: one that
/// is being created) of `tenant`: it must exist, belong to the same tenant,
/// and not lead back to `from`.
fn dead_letter_target(
    view: &ClusterView<'_>,
    state: &MetadataState,
    from: u64,
    tenant: &str,
    name: &str,
) -> Result<u64, String> {
    let Some(target) = view.queues.iter().find(|q| q.name == name).map(|q| q.resource_id) else {
        return Err(format!("there is no queue {name:?} to dead-letter into"));
    };
    if view.access.resources.get(&target).is_some_and(|(_, t)| t != tenant) {
        return Err(format!("queue {name:?} belongs to another tenant than the queue"));
    }
    if target == from {
        return Err("a queue cannot be its own dead-letter queue".into());
    }
    if !state.dead_letter_fits(from, tenant, target) {
        return Err(format!("queue {name:?} would lead back to this queue (or is not a queue of tenant {tenant:?})"));
    }
    Ok(target)
}

/// Parses a queue setting a request gives: the key and, for a set, the
/// value. `queue` resolves a dead-letter queue's name. A key given twice is
/// refused.
fn set_queue(
    change: &mut QueueChange,
    key: &str,
    value: Option<&String>,
    queue: &dyn Fn(&str) -> Result<u64, String>,
) -> Result<(), String> {
    let number = |what: &str, max: u64| -> Result<u64, String> {
        match value {
            None => Ok(0),
            Some(v) => match v.parse::<u64>() {
                Ok(n) if n > 0 && n <= max => Ok(n),
                _ => Err(format!("{key} = {v}: {what}")),
            },
        }
    };
    let twice = || format!("{key} is given twice");
    match key {
        ACK_TIMEOUT if change.ack_timeout_ms.is_none() => {
            change.ack_timeout_ms = Some(number("a number of milliseconds above 0", u64::MAX)?)
        }
        MAX_DELIVERIES if change.max_deliveries.is_none() => {
            let what = format!("a number of deliveries from 1 to {MAX_DELIVERIES_LIMIT}");
            change.max_deliveries = Some(number(&what, u64::from(MAX_DELIVERIES_LIMIT))? as u32);
        }
        MESSAGE_TTL if change.message_ttl_ms.is_none() => {
            change.message_ttl_ms = Some(number("a number of milliseconds above 0", i64::MAX as u64)?);
        }
        DEAD_LETTER if change.dead_letter.is_none() => {
            change.dead_letter = Some(match value {
                None => 0,
                Some(name) => queue(name)?,
            });
        }
        SINGLE_ACTIVE if change.single_active.is_none() => {
            change.single_active = Some(match value.map(String::as_str) {
                None | Some("false") => false,
                Some("true") => true,
                Some(v) => return Err(format!("{key} = {v}: true or false")),
            });
        }
        PRIORITY_LEVELS if change.priority_levels.is_none() => {
            let what = format!("a number of levels from 1 to {MAX_PRIORITY_LEVELS}");
            let n = number(&what, u64::from(MAX_PRIORITY_LEVELS))?;
            // One level is no priorities: stored as none.
            change.priority_levels = Some(if n <= 1 { 0 } else { n as u8 });
        }
        RESUME_WINDOW if change.resume_window_ms.is_none() => {
            change.resume_window_ms = Some(number("a number of milliseconds above 0", u64::MAX)?);
        }
        MAX_LENGTH if change.max_length.is_none() => {
            change.max_length = Some(number("a number of messages above 0", u64::MAX)?);
        }
        MAX_LENGTH_BYTES if change.max_length_bytes.is_none() => {
            change.max_length_bytes = Some(number("a number of bytes above 0", u64::MAX)?);
        }
        OVERFLOW if change.overflow.is_none() => {
            change.overflow = Some(match value {
                None => lotse_queue::Overflow::default(),
                Some(v) => lotse_queue::Overflow::parse(v)
                    .ok_or_else(|| format!("{key} = {v}: reject-publish or drop-head"))?,
            });
        }
        ACK_TIMEOUT | MAX_DELIVERIES | MESSAGE_TTL | DEAD_LETTER | SINGLE_ACTIVE | PRIORITY_LEVELS | RESUME_WINDOW
        | MAX_LENGTH | MAX_LENGTH_BYTES | OVERFLOW => {
            return Err(twice());
        }
        _ => {
            return Err(format!(
                "queues have no setting {key}; {ACK_TIMEOUT}, {MAX_DELIVERIES}, {MESSAGE_TTL}, {DEAD_LETTER}, \
                 {SINGLE_ACTIVE}, {PRIORITY_LEVELS}, {RESUME_WINDOW}, {MAX_LENGTH}, {MAX_LENGTH_BYTES} and \
                 {OVERFLOW} can be set"
            ));
        }
    }
    Ok(())
}

/// The id of the resource called `name`, configured or created.
fn existing(view: &ClusterView<'_>, name: &str) -> Option<u64> {
    let streams = view.streams.iter().map(|s| (&s.name, s.resource_id));
    let queues = view.queues.iter().map(|q| (&q.name, q.resource_id));
    let exchanges = view.exchanges.iter().map(|x| (&x.name, x.resource_id));
    streams.chain(queues).chain(exchanges).find(|(n, _)| n.as_str() == name).map(|(_, id)| id)
}

/// Whether `id` is in this node's view at all.
fn in_view(view: &ClusterView<'_>, id: u64) -> bool {
    view.streams.iter().any(|s| s.resource_id == id)
        || view.queues.iter().any(|q| q.resource_id == id)
        || view.exchanges.iter().any(|x| x.resource_id == id)
}

/// Whether `id` is a configured id: configured ids are below the runtime
/// ones.
fn configured(id: u64) -> bool {
    id < metadata::DYNAMIC_BASE
}

/// Checks that `id` names a resource created at runtime that still exists.
fn runtime_resource<R: Runtime, S: StateMachine>(
    view: &ClusterView<'_>,
    replica: &Replica<R, S>,
    id: u64,
) -> Result<(), (ErrorCode, Option<&'static str>)> {
    let state = replica.metadata();
    if state.streams.contains_key(&id) || state.queues.contains_key(&id) || state.exchanges.contains_key(&id) {
        Ok(())
    } else if configured(id) && in_view(view, id) {
        Err((ErrorCode::INVALID_REQUEST, Some(CONFIGURED)))
    } else {
        Err((ErrorCode::UNKNOWN_RESOURCE, None))
    }
}

impl Clients {
    /// The metadata group's replica, if this node leads it and has applied
    /// an entry of its own term; otherwise the error and leader hint.
    pub(super) fn metadata_leader<'a, R: Runtime, S: StateMachine>(
        view: &ClusterView<'_>,
        groups: &'a mut Groups<R, S>,
    ) -> Result<&'a mut Replica<R, S>, (ErrorCode, Option<LeaderHint>)> {
        let g = view.admin.metadata.ok_or((ErrorCode::UNSUPPORTED_VERSION, None))?;
        let replica = groups.get_mut(&g).ok_or((ErrorCode::NOT_LEADER, None))?;
        let raft = replica.raft_ref();
        if raft.role() != Role::Leader {
            return Err((ErrorCode::NOT_LEADER, hint(raft)));
        }
        if raft.log().term_at(replica.applied()) != Some(raft.term()) {
            return Err((ErrorCode::COORDINATOR_NOT_AVAILABLE, None));
        }
        Ok(replica)
    }

    /// The replica a zone read of `group` is answered from (the zone reads
    /// design, section 2). Without `at_least`, today's leader check: the
    /// metadata group's [`Clients::metadata_leader`], the coordinator
    /// group's `coordinator`; the two are never the same group. With it, a
    /// follower serves too, once it has applied `at_least`, the highest
    /// index the client saw, and is not lagging (ADR 0116): its applied
    /// state then holds everything the client saw, the role bindings that
    /// filter the answer included. The leader passes the leader check and,
    /// with `at_least`, must have applied it too: a leader applies what is
    /// committed before it tells anyone, and a newer leader's entries sit
    /// above everything committed before, so a leader that has applied less
    /// than the client saw has been deposed without knowing it yet. It says
    /// NOT_LEADER with no hint, since a hint would name itself (as
    /// `DescribeNodes` with `applied_at_least` does, ADR 0105), and the
    /// client looks for the leader.
    pub(super) fn read_replica<'a, R: Runtime, S: StateMachine>(
        view: &ClusterView<'_>,
        groups: &'a mut Groups<R, S>,
        group: GroupId,
        at_least: Option<u64>,
    ) -> Result<&'a mut Replica<R, S>, (ErrorCode, Option<LeaderHint>)> {
        if let Some(n) = at_least
            && let Some(replica) = groups.get(&group)
            && replica.raft_ref().role() != Role::Leader
        {
            if replica.applied() < n || view.lagging.contains(&group) {
                return Err((ErrorCode::NOT_LEADER, hint(replica.raft_ref())));
            }
            return Ok(groups.get_mut(&group).expect("found above"));
        }
        let replica = if view.admin.metadata == Some(group) {
            Self::metadata_leader(view, groups)?
        } else {
            Self::coordinator(view, groups).map(|(_, replica)| replica)?
        };
        if at_least.is_some_and(|n| replica.applied() < n) {
            return Err((ErrorCode::NOT_LEADER, None));
        }
        Ok(replica)
    }

    /// [`Clients::read_replica`] for the metadata group; without one,
    /// today's answer.
    pub(super) fn metadata_read<'a, R: Runtime, S: StateMachine>(
        view: &ClusterView<'_>,
        groups: &'a mut Groups<R, S>,
        at_least: Option<u64>,
    ) -> Result<&'a mut Replica<R, S>, (ErrorCode, Option<LeaderHint>)> {
        match view.admin.metadata {
            Some(g) => Self::read_replica(view, groups, g, at_least),
            None => Self::metadata_leader(view, groups),
        }
    }

    /// Proposes `change`; answered by `then` once applied.
    pub(super) fn propose_admin<R: Runtime, S: StateMachine>(
        &mut self,
        replica: &mut Replica<R, S>,
        now: Instant,
        change: &Change,
        reply: (Arc<Outbox>, u32),
        then: AdminThen,
    ) {
        // Who made it, from cluster version 0.4 (ADR 0149).
        let change = crate::audit::changes::attribute(replica.metadata(), &self.acting, change.clone());
        match replica.propose_internal(metadata::record(&change)) {
            Ok(Proposed { last, term: Some(term), .. }) => {
                let then = match then {
                    // The id is the record's index: known now.
                    AdminThen::Created { name, tenant, .. } => {
                        AdminThen::Created { name, tenant, id: metadata::resource_id(last) }
                    }
                    // A token's id is the index its record applies at.
                    AdminThen::Token { expires_at_ms, kept: None, .. } => {
                        AdminThen::Token { id: last, expires_at_ms, kept: None }
                    }
                    t => t,
                };
                self.admin_writes.push(AdminWrite { reply, deadline: now + WRITE_TIMEOUT, last, term, then });
            }
            Ok(_) => unreachable!("an admin record is never a duplicate"),
            Err(_) => {
                let (outbox, id) = reply;
                outbox.push(id, &then.answer(ErrorCode::NOT_LEADER, 0, hint(replica.raft_ref())));
            }
        }
    }

    /// Checks what every create needs; on refusal answers and returns `None`.
    fn admit<'a, R: Runtime, S: StateMachine>(
        outbox: &Outbox,
        id: u32,
        view: &ClusterView<'_>,
        groups: &'a mut Groups<R, S>,
        name: &str,
        tenant: &str,
        replication: Option<u8>,
    ) -> Option<&'a mut Replica<R, S>> {
        if name.is_empty() {
            outbox.push(id, &created(ErrorCode::INVALID_REQUEST, 0, Some("a name is needed"), None));
            return None;
        }
        if name == crate::audit::NAME {
            let why = format!("{} is the audit log's name (ADR 0149)", crate::audit::NAME);
            outbox.push(id, &created(ErrorCode::INVALID_REQUEST, 0, Some(&why), None));
            return None;
        }
        if name.starts_with(crate::offsets_topic::PREFIX) {
            let why = format!("names starting with {} are the broker's (ADR 0169)", crate::offsets_topic::PREFIX);
            outbox.push(id, &created(ErrorCode::INVALID_REQUEST, 0, Some(&why), None));
            return None;
        }
        if let Some(r) = replication
            && (r == 0 || usize::from(r) > view.admin.nodes.len())
        {
            let why = format!("replication must be between 1 and the {} nodes", view.admin.nodes.len());
            outbox.push(id, &created(ErrorCode::INVALID_REQUEST, 0, Some(&why), None));
            return None;
        }
        let replica = match Self::metadata_leader(view, groups) {
            Ok(r) => r,
            Err((code, h)) => {
                outbox.push(id, &created(code, 0, None, h));
                return None;
            }
        };
        // Checked on the leader, whose applied state holds every change it
        // acknowledged.
        if !view.access.tenants.contains_key(tenant) {
            let why = format!("there is no tenant {tenant:?}; a cluster admin creates it first");
            outbox.push(id, &created(ErrorCode::INVALID_REQUEST, 0, Some(&why), None));
            return None;
        }
        if let Some(existing) = existing(view, name) {
            outbox.push(id, &created(ErrorCode::RESOURCE_EXISTS, existing, None, None));
            return None;
        }
        Some(replica)
    }

    /// Voters for `count` new groups of `replication` replicas each.
    fn place<R: Runtime, S: StateMachine>(
        view: &ClusterView<'_>,
        replica: &Replica<R, S>,
        replication: u8,
        count: usize,
    ) -> Vec<Vec<NodeId>> {
        let mut load = metadata::load(view.admin.nodes, view.admin.configured_groups, replica.metadata());
        metadata::place(view.admin.nodes, &mut load, usize::from(replication), count)
    }

    pub(super) fn create_stream<R: Runtime, S: StateMachine>(
        &mut self,
        outbox: Arc<Outbox>,
        id: u32,
        req: CreateStreamRequest,
        view: &ClusterView<'_>,
        groups: &mut Groups<R, S>,
    ) {
        if req.partitions == 0 || req.partitions > MAX_PARTITIONS {
            let why = format!("1 to {MAX_PARTITIONS} partitions");
            return outbox.push(id, &created(ErrorCode::INVALID_REQUEST, 0, Some(&why), None));
        }
        let mut given = StreamChange::default();
        // A stream's own segment age and the Kafka topic configs Lotse
        // stores (ADR 0150) ride in the create record itself, from cluster
        // version 0.5 (`Change::CreateTopic`).
        let mut segment_ms = None;
        let mut kafka = BTreeMap::new();
        for (k, v) in &req.configs {
            let checked = if k == SEGMENT_MS {
                match parse_segment_ms(v) {
                    Ok(ms) if segment_ms.replace(ms).is_none() => Ok(()),
                    Ok(_) => Err(format!("{k} is given twice")),
                    Err(why) => Err(why),
                }
            } else if kafka_configs::stored(k) {
                match kafka_configs::check(k, v, view.admin.max_batch_bytes) {
                    Ok(v) if !kafka.contains_key(k) => {
                        kafka.insert(k.clone(), v);
                        Ok(())
                    }
                    Ok(_) => Err(format!("{k} is given twice")),
                    Err(why) => Err(why),
                }
            } else {
                set_stream(&mut given, k, Some(v))
            };
            if let Err(why) = checked {
                return outbox.push(id, &created(ErrorCode::INVALID_REQUEST, 0, Some(&why), None));
            }
        }
        // No more voters in sync than the stream has (ADR 0150).
        if let Some(v) = kafka.get(kafka_configs::MIN_INSYNC_REPLICAS)
            && let Err(why) = kafka_configs::check_min_insync(v, usize::from(req.replication))
        {
            return outbox.push(id, &created(ErrorCode::INVALID_REQUEST, 0, Some(&why), None));
        }
        let settings = given.applied_to(StreamSettings::default());
        let Some(replica) = Self::admit(&outbox, id, view, groups, &req.name, &req.tenant, Some(req.replication))
        else {
            return;
        };
        let topic = segment_ms.is_some() || !kafka.is_empty();
        if topic && !replica.metadata().writes(KAFKA_SINCE) {
            if segment_ms.is_some() {
                return outbox.push(id, &created(ErrorCode::INVALID_REQUEST, 0, Some(SEGMENT_MS_AT_CREATE), None));
            }
            let why = kafka_configs_need_0_5();
            return outbox.push(id, &created(ErrorCode::UNSUPPORTED_VERSION, 0, Some(&why), None));
        }
        let partitions = Self::place(view, replica, req.replication, req.partitions as usize);
        let (name, tenant) = (req.name.clone(), req.tenant.clone());
        let change = if topic {
            let segment_ms = segment_ms.unwrap_or(0);
            Change::CreateTopic { name, tenant, partitions, settings, segment_ms, kafka_configs: kafka }
        } else {
            Change::CreateStream { name, tenant, partitions, settings }
        };
        let then = AdminThen::Created { name: req.name, tenant: req.tenant, id: 0 };
        self.propose_admin(replica, view.now, &change, (outbox, id), then);
    }

    /// `CreatePartitions` (ADR 0074): raises a runtime stream's partition
    /// count. The new partitions are placed like a new stream's, with as
    /// many replicas as its first partition has now.
    pub(super) fn create_partitions<R: Runtime, S: StateMachine>(
        &mut self,
        outbox: Arc<Outbox>,
        id: u32,
        req: CreatePartitionsRequest,
        view: &ClusterView<'_>,
        groups: &mut Groups<R, S>,
    ) {
        let replica = match Self::metadata_leader(view, groups) {
            Ok(r) => r,
            Err((code, h)) => return outbox.push(id, &admin_response(code, None, h)),
        };
        let Some(stream) = replica.metadata().streams.get(&req.resource_id) else {
            let why = "only streams created at runtime get more partitions";
            return outbox.push(id, &admin_response(ErrorCode::UNKNOWN_RESOURCE, Some(why), None));
        };
        let now = stream.partitions.len() as u32;
        if req.count <= now || req.count > MAX_PARTITIONS {
            let why = format!("the stream has {now} partitions: ask for more, at most {MAX_PARTITIONS}");
            return outbox.push(id, &admin_response(ErrorCode::INVALID_REQUEST, Some(&why), None));
        }
        // As many replicas as the stream's factor, or its first partition
        // (ADR 0115).
        let replication = match replica.metadata().replication.get(&req.resource_id) {
            Some(n) => (*n).clamp(1, u32::from(u8::MAX)) as u8,
            None => stream.partitions.first().map_or(1, |(_, v)| v.len().clamp(1, usize::from(u8::MAX)) as u8),
        };
        let partitions = Self::place(view, replica, replication, (req.count - now) as usize);
        let change = Change::AddPartitions { resource_id: req.resource_id, partitions };
        self.propose_admin(replica, view.now, &change, (outbox, id), AdminThen::Changed);
    }

    pub(super) fn create_queue<R: Runtime, S: StateMachine>(
        &mut self,
        outbox: Arc<Outbox>,
        id: u32,
        req: CreateQueueRequest,
        view: &ClusterView<'_>,
        groups: &mut Groups<R, S>,
    ) {
        let mut refused = None;
        if req.priority_levels == 0 || req.priority_levels > MAX_PRIORITY_LEVELS {
            refused = Some(format!("priority levels: from 1 to {MAX_PRIORITY_LEVELS}"));
        }
        if req.configs.iter().any(|(k, _)| k == SEGMENT_MS) {
            return outbox.push(id, &created(ErrorCode::INVALID_REQUEST, 0, Some(SEGMENT_MS_AT_CREATE), None));
        }
        let mut given = QueueChange::default();
        let mut wanted_dlq = req.dlq.clone();
        for (k, v) in &req.configs {
            if k == DEAD_LETTER {
                // The queue's own field and the setting say the same.
                match &wanted_dlq {
                    Some(other) if other != v => refused = Some(format!("{DEAD_LETTER} is given twice")),
                    _ => wanted_dlq = Some(v.clone()),
                }
            } else if let Err(why) = set_queue(&mut given, k, Some(v), &|_| Ok(0)) {
                refused = Some(why);
            }
        }
        // The request's own field and the setting must not disagree.
        if req.single_active && given.single_active == Some(false) {
            refused = Some(format!("{SINGLE_ACTIVE} = false, but the request asks for a single active consumer"));
        }
        given.single_active = given.single_active.or(Some(req.single_active));
        let field = if req.priority_levels <= 1 { 0 } else { req.priority_levels };
        if given.priority_levels.is_some_and(|n| n != field) && field != 0 {
            refused = Some(format!("{PRIORITY_LEVELS} and the request's priority levels differ"));
        }
        given.priority_levels = given.priority_levels.or(Some(field));
        if let Some(why) = refused {
            return outbox.push(id, &created(ErrorCode::INVALID_REQUEST, 0, Some(&why), None));
        }
        let Some(replica) = Self::admit(&outbox, id, view, groups, &req.name, &req.tenant, Some(req.replication))
        else {
            return;
        };
        let mut limits = given.applied_to(QueueLimits::default());
        // 0: the default, which `DescribeConfigs` reports as such.
        let ack_timeout_ms = given.ack_timeout_ms.unwrap_or(0);
        if let Some(name) = wanted_dlq {
            match dead_letter_target(view, replica.metadata(), 0, &req.tenant, &name) {
                Ok(target) => limits.dead_letter = target,
                Err(why) => return outbox.push(id, &created(ErrorCode::INVALID_REQUEST, 0, Some(&why), None)),
            }
        }
        let voters = Self::place(view, replica, req.replication, 1).remove(0);
        let change =
            Change::CreateQueue { name: req.name.clone(), tenant: req.tenant.clone(), voters, ack_timeout_ms, limits };
        let then = AdminThen::Created { name: req.name, tenant: req.tenant, id: 0 };
        self.propose_admin(replica, view.now, &change, (outbox, id), then);
    }

    pub(super) fn declare_exchange<R: Runtime, S: StateMachine>(
        &mut self,
        outbox: Arc<Outbox>,
        id: u32,
        req: DeclareExchangeRequest,
        view: &ClusterView<'_>,
        groups: &mut Groups<R, S>,
    ) {
        let Some(kind) = ExchangeKind::from_code(req.exchange_type).filter(|_| req.configs.is_empty()) else {
            let why = "unknown exchange type, or settings (none are supported yet)";
            return outbox.push(id, &created(ErrorCode::INVALID_REQUEST, 0, Some(why), None));
        };
        let Some(replica) = Self::admit(&outbox, id, view, groups, &req.name, &req.tenant, None) else { return };
        let change = Change::DeclareExchange { name: req.name.clone(), tenant: req.tenant.clone(), kind };
        let then = AdminThen::Created { name: req.name, tenant: req.tenant, id: 0 };
        self.propose_admin(replica, view.now, &change, (outbox, id), then);
    }

    pub(super) fn bind<R: Runtime, S: StateMachine>(
        &mut self,
        outbox: Arc<Outbox>,
        id: u32,
        req: BindRequest,
        unbind: bool,
        view: &ClusterView<'_>,
        groups: &mut Groups<R, S>,
    ) {
        let replica = match Self::metadata_leader(view, groups) {
            Ok(r) => r,
            Err((code, h)) => return outbox.push(id, &outcome_response(code, h)),
        };
        let known = view.exchanges.iter().any(|x| x.resource_id == req.exchange_id)
            && view.queues.iter().any(|q| q.resource_id == req.queue_id);
        if !known {
            return outbox.push(id, &outcome_response(ErrorCode::UNKNOWN_RESOURCE, None));
        }
        let binding = Binding {
            queue_id: req.queue_id,
            key: req.binding_key,
            headers: req.header_match,
            match_all: req.match_all,
        };
        let (exchange_id, queue_id) = (req.exchange_id, req.queue_id);
        let (change, then) = if unbind {
            (Change::Unbind { exchange_id, binding }, AdminThen::Unbound)
        } else {
            (Change::Bind { exchange_id, binding }, AdminThen::Bound { exchange_id, queue_id })
        };
        self.propose_admin(replica, view.now, &change, (outbox, id), then);
    }

    pub(super) fn delete_resource<R: Runtime, S: StateMachine>(
        &mut self,
        outbox: Arc<Outbox>,
        id: u32,
        req: DeleteResourceRequest,
        view: &ClusterView<'_>,
        groups: &mut Groups<R, S>,
    ) {
        let replica = match Self::metadata_leader(view, groups) {
            Ok(r) => r,
            Err((code, h)) => return outbox.push(id, &admin_response(code, None, h)),
        };
        if let Err((code, why)) = runtime_resource(view, replica, req.resource_id) {
            return outbox.push(id, &admin_response(code, why, None));
        }
        if let Some(user) = replica.metadata().is_dead_letter_of_any(req.resource_id) {
            let why = format!("queue {user:?} dead-letters into it; change that setting first");
            return outbox.push(id, &admin_response(ErrorCode::INVALID_REQUEST, Some(&why), None));
        }
        if req.if_empty {
            // Asked of the partitions' leaders first; an exchange holds no
            // messages (ADR 0063).
            let meta = replica.metadata();
            let partitions = match (meta.streams.get(&req.resource_id), meta.queues.contains_key(&req.resource_id)) {
                (Some(s), _) => Some((0..s.partitions.len() as u32).collect()),
                (None, true) => Some(vec![0]),
                (None, false) => None,
            };
            if let Some(partitions) = partitions {
                return self.delete_if_empty(outbox, id, req.resource_id, partitions);
            }
        }
        let change = Change::Delete { resource_id: req.resource_id };
        self.propose_admin(
            replica,
            view.now,
            &change,
            (outbox, id),
            AdminThen::Deleted { resource_id: req.resource_id },
        );
    }

    pub(super) fn alter_configs<R: Runtime, S: StateMachine>(
        &mut self,
        outbox: Arc<Outbox>,
        id: u32,
        req: AlterConfigsRequest,
        view: &ClusterView<'_>,
        groups: &mut Groups<R, S>,
    ) {
        let replica = match Self::metadata_leader(view, groups) {
            Ok(r) => r,
            Err((code, h)) => return outbox.push(id, &admin_response(code, None, h)),
        };
        if let Err((code, why)) = runtime_resource(view, replica, req.resource_id) {
            return outbox.push(id, &admin_response(code, why, None));
        }
        let refuse = |why: String| admin_response(ErrorCode::INVALID_REQUEST, Some(&why), None);
        if req.set.is_empty() && req.delete.is_empty() {
            return outbox.push(id, &refuse("nothing to change".into()));
        }
        let names_replication =
            req.set.iter().any(|(k, _)| k == REPLICATION_FACTOR) || req.delete.iter().any(|k| k == REPLICATION_FACTOR);
        if names_replication {
            // Its own record: it moves replicas, the others change settings.
            if req.set.len() + req.delete.len() != 1 {
                return outbox.push(id, &refuse(format!("{REPLICATION_FACTOR} is changed on its own")));
            }
            let state = replica.metadata();
            if !state.streams.contains_key(&req.resource_id) && !state.queues.contains_key(&req.resource_id) {
                return outbox.push(id, &refuse("exchanges have no replicas".into()));
            }
            let active = view.admin.nodes.iter().filter(|n| !state.draining.contains(n)).count();
            let replication = match req.set.first() {
                None => 0,
                Some((_, v)) => match v.parse::<u32>() {
                    Ok(n) if n >= 1 && n as usize <= active => n,
                    _ => {
                        let why =
                            format!("{REPLICATION_FACTOR} is a number of replicas from 1 to the {active} active nodes");
                        return outbox.push(id, &refuse(why));
                    }
                },
            };
            let change = Change::SetReplication { resource_id: req.resource_id, replication };
            return self.propose_admin(replica, view.now, &change, (outbox, id), AdminThen::Changed);
        }
        let names_segment = req.set.iter().any(|(k, _)| k == SEGMENT_MS) || req.delete.iter().any(|k| k == SEGMENT_MS);
        let names_kafka = req.set.iter().any(|(k, _)| kafka_configs::stored(k))
            || req.delete.iter().any(|k| kafka_configs::stored(k));
        let mixed = names_segment && req.set.len() + req.delete.len() > 1;
        let state = replica.metadata();
        if (names_kafka || mixed) && state.streams.contains_key(&req.resource_id) && state.writes(KAFKA_SINCE) {
            // A stream's settings, its segment age and its stored Kafka
            // configs change together, in one record (ADR 0150).
            let mut change = StreamChange::default();
            let mut segment_ms = None;
            let mut kafka = BTreeMap::new();
            let changes = req.set.iter().map(|(k, v)| (k, Some(v))).chain(req.delete.iter().map(|k| (k, None)));
            for (k, v) in changes {
                let checked = if k == SEGMENT_MS {
                    let ms = match v {
                        Some(v) => parse_segment_ms(v),
                        None => Ok(0),
                    };
                    match ms {
                        Ok(ms) if segment_ms.replace(ms).is_none() => Ok(()),
                        Ok(_) => Err(format!("{k} is given twice")),
                        Err(why) => Err(why),
                    }
                } else if kafka_configs::stored(k) {
                    let value = match v {
                        Some(v) => kafka_configs::check(k, v, view.admin.max_batch_bytes).map(Some),
                        None => Ok(None),
                    };
                    match value {
                        Ok(_) if kafka.contains_key(k) => Err(format!("{k} is given twice")),
                        Ok(value) => {
                            kafka.insert(k.clone(), value);
                            Ok(())
                        }
                        Err(why) => Err(why),
                    }
                } else {
                    set_stream(&mut change, k, v)
                };
                if let Err(why) = checked {
                    return outbox.push(id, &refuse(why));
                }
            }
            if let Some(Some(v)) = kafka.get(kafka_configs::MIN_INSYNC_REPLICAS)
                && let Err(why) =
                    kafka_configs::check_min_insync(v, kafka_configs::replication_of(state, req.resource_id))
            {
                return outbox.push(id, &refuse(why));
            }
            let change = Change::AlterTopic { resource_id: req.resource_id, change, segment_ms, kafka_configs: kafka };
            let then = AdminThen::Altered { resource_id: req.resource_id };
            return self.propose_admin(replica, view.now, &change, (outbox, id), then);
        }
        if names_kafka {
            if !state.streams.contains_key(&req.resource_id) {
                return outbox.push(id, &refuse("only streams have Kafka topic configs".into()));
            }
            let why = kafka_configs_need_0_5();
            return outbox.push(id, &admin_response(ErrorCode::UNSUPPORTED_VERSION, Some(&why), None));
        }
        if names_segment {
            // Its own record (ADR 0146), a format of cluster version 0.2;
            // together with other settings from 0.5, above.
            if req.set.len() + req.delete.len() != 1 {
                return outbox.push(id, &refuse(format!("{SEGMENT_MS} is changed on its own")));
            }
            if !state.streams.contains_key(&req.resource_id) && !state.queues.contains_key(&req.resource_id) {
                return outbox.push(id, &refuse("exchanges have no segments".into()));
            }
            if !state.writes(crate::version::SEGMENT_AGE_SINCE) {
                let why = format!(
                    "{SEGMENT_MS} needs cluster version {}; raise it with `lotse upgrade finalize`",
                    crate::version::display(crate::version::SEGMENT_AGE_SINCE)
                );
                return outbox.push(id, &admin_response(ErrorCode::UNSUPPORTED_VERSION, Some(&why), None));
            }
            let ms = match req.set.first().map(|(_, v)| parse_segment_ms(v)) {
                None => 0,
                Some(Ok(n)) => n,
                Some(Err(why)) => return outbox.push(id, &refuse(why)),
            };
            let change = Change::SetSegmentMs { resource_id: req.resource_id, ms };
            return self.propose_admin(replica, view.now, &change, (outbox, id), AdminThen::Changed);
        }
        let (change, then) = if replica.metadata().streams.contains_key(&req.resource_id) {
            // A stream: its retention, each key set or reset once.
            let mut change = StreamChange::default();
            let changes = req.set.iter().map(|(k, v)| (k, Some(v))).chain(req.delete.iter().map(|k| (k, None)));
            for (k, v) in changes {
                if let Err(why) = set_stream(&mut change, k, v) {
                    return outbox.push(id, &refuse(why));
                }
            }
            (
                Change::AlterStream { resource_id: req.resource_id, change },
                AdminThen::Altered { resource_id: req.resource_id },
            )
        } else if let Some(queue) = replica.metadata().queues.get(&req.resource_id) {
            // Each key once; 0 returns a setting to its default (off).
            let state = replica.metadata();
            let resolve = |name: &str| dead_letter_target(view, state, req.resource_id, &queue.tenant, name);
            let mut change = QueueChange::default();
            let changes = req.set.iter().map(|(k, v)| (k, Some(v))).chain(req.delete.iter().map(|k| (k, None)));
            for (k, v) in changes {
                if let Err(why) = set_queue(&mut change, k, v, &resolve) {
                    return outbox.push(id, &refuse(why));
                }
            }
            let then = AdminThen::AlteredQueue { resource_id: req.resource_id, change };
            (Change::AlterQueue { resource_id: req.resource_id, change }, then)
        } else {
            return outbox.push(id, &refuse("exchanges have no settings that can change".into()));
        };
        self.propose_admin(replica, view.now, &change, (outbox, id), then);
    }

    /// Sets or removes a user's SCRAM credentials: SHA-512's, and SHA-256's
    /// beside it, which is kept only from cluster version 0.5 (ADR 0157).
    pub(super) fn alter_user<R: Runtime, S: StateMachine>(
        &mut self,
        outbox: Arc<Outbox>,
        id: u32,
        req: AlterUserRequest,
        view: &ClusterView<'_>,
        groups: &mut Groups<R, S>,
    ) {
        let stored = |c: lotse_proto::ScramCredentialData| ScramCredential {
            iterations: c.iterations,
            salt: c.salt.to_vec(),
            stored_key: c.stored_key.to_vec(),
            server_key: c.server_key.to_vec(),
        };
        if let Some(code) = req.mechanisms {
            return self.alter_one_mechanism(
                outbox,
                id,
                req.user,
                code,
                req.credential,
                req.credential_256,
                view,
                groups,
            );
        }
        let credential = req.credential.map(stored);
        let credential_256 = req.credential_256.map(|c| stored(*c));
        let (min, max) = (lotse_auth::scram::MIN_ITERATIONS, lotse_auth::scram::MAX_ITERATIONS);
        let refused = if req.user.is_empty() || req.user.len() > MAX_USER_NAME {
            Some(format!("a user name has 1 to {MAX_USER_NAME} bytes"))
        } else if credential.as_ref().is_some_and(|c| !c.is_valid(ScramHash::Sha512)) {
            Some(format!("a SCRAM-SHA-512 credential has a salt, 64-byte keys and {min} to {max} iterations"))
        } else if credential_256.as_ref().is_some_and(|c| !c.is_valid(ScramHash::Sha256)) {
            Some(format!("a SCRAM-SHA-256 credential has a salt, 32-byte keys and {min} to {max} iterations"))
        } else if credential.is_none() && credential_256.is_some() {
            Some("a SCRAM-SHA-256 credential comes with a SCRAM-SHA-512 one".into())
        } else if view.admin.configured_users.contains_key(&req.user) {
            Some("the user is in the node configuration; change it there".into())
        } else {
            None
        };
        if let Some(why) = refused {
            return outbox.push(id, &admin_response(ErrorCode::INVALID_REQUEST, Some(&why), None));
        }
        let replica = match Self::metadata_leader(view, groups) {
            Ok(r) => r,
            Err((code, h)) => return outbox.push(id, &admin_response(code, None, h)),
        };
        // A new format (ADR 0127): before 0.5 the SHA-256 credential is
        // dropped, and the user signs in with SHA-512 alone until the
        // password is set again.
        let credential_256 = credential_256.filter(|_| replica.metadata().writes(crate::version::KAFKA_SINCE));
        let change = Change::SetUser { user: req.user, credential, credential_256 };
        self.propose_admin(replica, view.now, &change, (outbox, id), AdminThen::Changed);
    }

    /// Sets or removes a user's SCRAM credentials of the mechanisms named
    /// (`AlterUser` tag 1, ADR 0157), as Kafka's `AlterUserScramCredentials`
    /// asks: from cluster version 0.5. Refused here, from the applied state,
    /// with what Kafka's client is told: removing what the user does not
    /// have is `UNKNOWN_RESOURCE`, and SCRAM-SHA-256's alone, which cannot be
    /// held, `INVALID_REQUEST`. One mechanism's change keeps the other as it
    /// is when it applies ([`Change::AlterScram`]); both are one `SetUser`.
    /// The answer is decided once it applied ([`AdminThen::ScramAltered`]).
    #[allow(clippy::too_many_arguments)]
    fn alter_one_mechanism<R: Runtime, S: StateMachine>(
        &mut self,
        outbox: Arc<Outbox>,
        id: u32,
        user: String,
        code: u8,
        credential: Option<lotse_proto::ScramCredentialData>,
        credential_256: Option<Box<lotse_proto::ScramCredentialData>>,
        view: &ClusterView<'_>,
        groups: &mut Groups<R, S>,
    ) {
        let refuse = |code: ErrorCode, why: &str| admin_response(code, Some(why), None);
        let stored = |c: lotse_proto::ScramCredentialData| ScramCredential {
            iterations: c.iterations,
            salt: c.salt.to_vec(),
            stored_key: c.stored_key.to_vec(),
            server_key: c.server_key.to_vec(),
        };
        let (min, max) = (lotse_auth::scram::MIN_ITERATIONS, lotse_auth::scram::MAX_ITERATIONS);
        // Which mechanisms: 1 SCRAM-SHA-256, 2 SCRAM-SHA-512 (Kafka's
        // numbers), 3 both; each set from its field, or removed when absent.
        let (sha512, sha256) = match (code, credential, credential_256) {
            (2, c, None) => (Some(c.map(stored)), None),
            (1, None, c) => (None, Some(c.map(|c| stored(*c)))),
            (3, c512, c256) if c512.is_some() == c256.is_some() => {
                (Some(c512.map(stored)), Some(c256.map(|c| stored(*c))))
            }
            (1..=3, _, _) => {
                let why = "a credential only for each mechanism named, and both or neither of two";
                return outbox.push(id, &refuse(ErrorCode::INVALID_REQUEST, why));
            }
            _ => return outbox.push(id, &refuse(ErrorCode::INVALID_REQUEST, "an unknown SCRAM mechanism")),
        };
        let parts: Vec<(ScramHash, &Option<ScramCredential>)> =
            [(ScramHash::Sha512, &sha512), (ScramHash::Sha256, &sha256)]
                .into_iter()
                .filter_map(|(hash, c)| c.as_ref().map(|c| (hash, c)))
                .collect();
        let invalid = parts.iter().find(|(hash, c)| c.as_ref().is_some_and(|c| !c.is_valid(*hash)));
        let refused = if user.is_empty() || user.len() > MAX_USER_NAME {
            Some(format!("a user name has 1 to {MAX_USER_NAME} bytes"))
        } else if let Some((hash, _)) = invalid {
            let len = hash.key_len();
            Some(format!("a {} credential has a salt, {len}-byte keys and {min} to {max} iterations", hash.mechanism()))
        } else if view.admin.configured_users.contains_key(&user) {
            Some("the user is in the node configuration; change it there".into())
        } else {
            None
        };
        if let Some(why) = refused {
            return outbox.push(id, &refuse(ErrorCode::INVALID_REQUEST, &why));
        }
        let replica = match Self::metadata_leader(view, groups) {
            Ok(r) => r,
            Err((code, h)) => return outbox.push(id, &admin_response(code, None, h)),
        };
        // A new format (ADR 0127): nothing is written before 0.5.
        if !replica.metadata().writes(crate::version::KAFKA_SINCE) {
            let why = format!(
                "changing one SCRAM mechanism needs cluster version {}; raise it with `lotse upgrade finalize`",
                crate::version::display(crate::version::KAFKA_SINCE)
            );
            return outbox.push(id, &refuse(ErrorCode::UNSUPPORTED_VERSION, &why));
        }
        let held = replica.metadata().users.get(&user);
        let has = |hash: ScramHash| held.is_some_and(|u| u.get(hash).is_some());
        let refused = match (&sha512, &sha256) {
            // Both set, or both removed.
            (Some(Some(_)), Some(Some(_))) => None,
            (Some(None), Some(None)) if !has(ScramHash::Sha512) || !has(ScramHash::Sha256) => Some((
                ErrorCode::UNKNOWN_RESOURCE,
                "the user does not have both a SCRAM-SHA-512 and a SCRAM-SHA-256 credential to delete",
            )),
            (None, Some(Some(_))) if !has(ScramHash::Sha512) => Some((
                ErrorCode::INVALID_REQUEST,
                "the user has no SCRAM-SHA-512 credential; set it first, as SCRAM-SHA-256 is held only beside it",
            )),
            (Some(None), None) if !has(ScramHash::Sha512) => {
                Some((ErrorCode::UNKNOWN_RESOURCE, "the user has no SCRAM-SHA-512 credential to delete"))
            }
            (None, Some(None)) if !has(ScramHash::Sha256) => {
                Some((ErrorCode::UNKNOWN_RESOURCE, "the user has no SCRAM-SHA-256 credential to delete"))
            }
            (Some(None), None) if has(ScramHash::Sha256) => Some((
                ErrorCode::INVALID_REQUEST,
                "the user keeps a SCRAM-SHA-256 credential, which is held only beside SCRAM-SHA-512's; delete it \
                 first",
            )),
            _ => None,
        };
        if let Some((code, why)) = refused {
            return outbox.push(id, &refuse(code, why));
        }
        let set: Vec<(ScramHash, Option<ScramCredential>)> = [(ScramHash::Sha512, sha512), (ScramHash::Sha256, sha256)]
            .into_iter()
            .filter_map(|(hash, c)| c.map(|c| (hash, c)))
            .collect();
        // Both mechanisms at once replace everything the user holds, which
        // one `SetUser` does without reading what is there; one mechanism
        // keeps the other as it is when the change applies.
        let change = match &set[..] {
            [(_, c512), (_, c256)] => {
                Change::SetUser { user: user.clone(), credential: c512.clone(), credential_256: c256.clone() }
            }
            [(hash, credential)] => {
                Change::AlterScram { user: user.clone(), hash: *hash, credential: credential.clone() }
            }
            _ => unreachable!("one or two mechanisms"),
        };
        self.propose_admin(replica, view.now, &change, (outbox, id), AdminThen::ScramAltered { user, set });
    }

    /// Lists the users with a credential: configured and runtime ones.
    pub(super) fn describe_users<R: Runtime, S: StateMachine>(
        &mut self,
        outbox: Arc<Outbox>,
        id: u32,
        req: lotse_proto::DescribeUsersRequest,
        at_least: Option<u64>,
        view: &ClusterView<'_>,
        groups: &mut Groups<R, S>,
    ) {
        let replica = match Self::metadata_read(view, groups, at_least) {
            Ok(r) => r,
            Err((error, leader_hint)) => {
                let resp = DescribeUsersResponse { error, leader_hint, users: Vec::new() };
                return outbox.push(id, &Response::DescribeUsers(resp));
            }
        };
        let entry = |name: &String, c: &ScramCredential, source| UserEntry {
            name: name.clone(),
            mechanism: lotse_auth::scram::MECHANISM.into(),
            iterations: c.iterations,
            source,
        };
        let mut users: BTreeMap<&String, Vec<UserEntry>> = replica
            .metadata()
            .users
            .iter()
            .map(|(n, c)| {
                let mut entries = vec![entry(n, &c.sha512, config_source::DYNAMIC)];
                // SCRAM-SHA-256's too, only when asked (ADR 0157): a client
                // that does not know the tag reads one entry per user.
                if let Some(c256) = c.sha256.as_ref().filter(|_| req.each_mechanism) {
                    let mechanism = ScramHash::Sha256.mechanism().into();
                    entries.push(UserEntry { mechanism, ..entry(n, c256, config_source::DYNAMIC) });
                }
                (n, entries)
            })
            .collect();
        // Configured users win, as when logging in.
        for (n, c) in view.admin.configured_users {
            users.insert(n, vec![entry(n, c, config_source::STATIC)]);
        }
        let users = users.into_values().flatten().collect();
        let resp = DescribeUsersResponse { error: ErrorCode::NONE, leader_hint: None, users };
        outbox.push(id, &Response::DescribeUsers(resp));
    }

    /// Creates a tenant.
    pub(super) fn create_tenant<R: Runtime, S: StateMachine>(
        &mut self,
        outbox: Arc<Outbox>,
        id: u32,
        req: CreateTenantRequest,
        view: &ClusterView<'_>,
        groups: &mut Groups<R, S>,
    ) {
        // NUL would make the coordinator's keys ambiguous (ADR 0069).
        if req.name.is_empty() || req.name.len() > MAX_TENANT_NAME || req.name.contains('\0') {
            let why = format!("a tenant name has 1 to {MAX_TENANT_NAME} bytes and no NUL");
            return outbox.push(id, &admin_response(ErrorCode::INVALID_REQUEST, Some(&why), None));
        }
        let replica = match Self::metadata_leader(view, groups) {
            Ok(r) => r,
            Err((code, h)) => return outbox.push(id, &admin_response(code, None, h)),
        };
        if view.access.tenants.contains_key(&req.name) {
            return outbox.push(id, &admin_response(ErrorCode::RESOURCE_EXISTS, None, None));
        }
        let change = Change::CreateTenant { name: req.name, incarnated: true };
        self.propose_admin(replica, view.now, &change, (outbox, id), AdminThen::Changed);
    }

    /// Deletes a tenant created at runtime that holds no resources, with
    /// its role bindings.
    pub(super) fn delete_tenant<R: Runtime, S: StateMachine>(
        &mut self,
        outbox: Arc<Outbox>,
        id: u32,
        req: DeleteTenantRequest,
        view: &ClusterView<'_>,
        groups: &mut Groups<R, S>,
    ) {
        let replica = match Self::metadata_leader(view, groups) {
            Ok(r) => r,
            Err((code, h)) => return outbox.push(id, &admin_response(code, None, h)),
        };
        let refused = match view.access.tenants.get(&req.name) {
            None => Some((ErrorCode::UNKNOWN_RESOURCE, None)),
            Some(&config_source::STATIC) => {
                Some((ErrorCode::INVALID_REQUEST, Some("the tenant is in the node configuration; change it there")))
            }
            Some(_) => None,
        };
        if let Some((code, why)) = refused {
            return outbox.push(id, &admin_response(code, why, None));
        }
        let held = replica.metadata().resources_in(&req.name);
        if held > 0 {
            let why = format!("the tenant holds {held} resources; delete them first");
            return outbox.push(id, &admin_response(ErrorCode::INVALID_REQUEST, Some(&why), None));
        }
        let change = Change::DeleteTenant { name: req.name };
        self.propose_admin(replica, view.now, &change, (outbox, id), AdminThen::Changed);
    }

    /// `RevokeSessions` (ADR 0070): from when the change applies, every node
    /// ends the sessions of the user or group that authenticated before
    /// `before_ms` and refuses its tokens issued before it.
    pub(super) fn revoke_sessions<R: Runtime, S: StateMachine>(
        &mut self,
        outbox: Arc<Outbox>,
        id: u32,
        req: RevokeSessionsRequest,
        view: &ClusterView<'_>,
        groups: &mut Groups<R, S>,
    ) {
        let subject = match req.subject_kind {
            _ if req.subject.is_empty() => None,
            subject_kind::USER => Some(Subject::User(req.subject)),
            subject_kind::GROUP => Some(Subject::Group(req.subject)),
            _ => None,
        };
        let Some(subject) = subject else {
            let why = "name a user or a group";
            return outbox.push(id, &admin_response(ErrorCode::INVALID_REQUEST, Some(why), None));
        };
        let replica = match Self::metadata_leader(view, groups) {
            Ok(r) => r,
            Err((code, h)) => return outbox.push(id, &admin_response(code, None, h)),
        };
        let before_ms = if req.before_ms == 0 { view.unix_ms } else { req.before_ms };
        let change = Change::RevokeSessions { subject, before_ms };
        self.propose_admin(replica, view.now, &change, (outbox, id), AdminThen::Changed);
    }

    /// `RevokeCertificate` (ADR 0090): from when the change applies, every
    /// node ends the connections that showed the certificate and refuses it
    /// at login, until it expires.
    pub(super) fn revoke_certificate<R: Runtime, S: StateMachine>(
        &mut self,
        outbox: Arc<Outbox>,
        id: u32,
        req: RevokeCertificateRequest,
        view: &ClusterView<'_>,
        groups: &mut Groups<R, S>,
    ) {
        let invalid = |why: &str| outbox.push(id, &admin_response(ErrorCode::INVALID_REQUEST, Some(why), None));
        let Ok(issuer) = <[u8; 32]>::try_from(&req.issuer[..]) else {
            return invalid("the issuer is the 32 bytes of a SHA-256");
        };
        if req.serial.is_empty() || req.serial.len() > 64 {
            return invalid("a serial has 1 to 64 bytes");
        }
        if req.reason.len() > 256 {
            return invalid("the reason has at most 256 bytes");
        }
        if req.not_after_ms < view.unix_ms {
            return invalid("the certificate has expired already: it is refused without a revocation");
        }
        let replica = match Self::metadata_leader(view, groups) {
            Ok(r) => r,
            Err((code, h)) => return outbox.push(id, &admin_response(code, None, h)),
        };
        let cert = CertKey { issuer, serial: req.serial.to_vec() };
        let change =
            Change::RevokeCertificate { cert, not_after_ms: req.not_after_ms, at_ms: view.unix_ms, reason: req.reason };
        self.propose_admin(replica, view.now, &change, (outbox, id), AdminThen::Changed);
    }

    /// The tenants `who` has a role in, with how many resources each holds.
    /// From any node without `at_least`, as before zone reads; with it,
    /// only from one [`Clients::read_replica`] allows.
    pub(super) fn describe_tenants<R: Runtime, S: StateMachine>(
        &mut self,
        outbox: &Outbox,
        id: u32,
        at_least: Option<u64>,
        view: &ClusterView<'_>,
        groups: &mut Groups<R, S>,
        who: &Principal,
    ) {
        if at_least.is_some()
            && let Err((error, leader_hint)) = Self::metadata_read(view, groups, at_least)
        {
            let resp = DescribeTenantsResponse { error, leader_hint, tenants: Vec::new() };
            return outbox.push(id, &Response::DescribeTenants(resp));
        }
        // `view.access` is built from the metadata group's applied state,
        // which is what the check above judged.
        let held = |t: &str| view.access.resources.values().filter(|(_, x)| x == t).count() as u32;
        let tenants = view
            .access
            .tenants
            .iter()
            .filter(|(t, _)| view.access.knows_tenant(who, t))
            .map(|(t, &source)| TenantEntry { name: t.clone(), source, resources: held(t) })
            .collect();
        let resp = DescribeTenantsResponse { error: ErrorCode::NONE, leader_hint: None, tenants };
        outbox.push(id, &Response::DescribeTenants(resp));
    }

    /// Adds and removes role bindings.
    pub(super) fn alter_role_bindings<R: Runtime, S: StateMachine>(
        &mut self,
        outbox: Arc<Outbox>,
        id: u32,
        req: AlterRoleBindingsRequest,
        view: &ClusterView<'_>,
        groups: &mut Groups<R, S>,
    ) {
        // On the leader, whose applied state holds every tenant it
        // acknowledged.
        let replica = match Self::metadata_leader(view, groups) {
            Ok(r) => r,
            Err((code, h)) => return outbox.push(id, &admin_response(code, None, h)),
        };
        let convert = |b: &RoleBindingData| -> Result<RoleBinding, String> {
            let subject = match b.subject_kind {
                _ if b.subject.is_empty() => return Err("a binding names a user or group".into()),
                subject_kind::USER => Subject::User(b.subject.clone()),
                subject_kind::GROUP => Subject::Group(b.subject.clone()),
                k => return Err(format!("unknown subject kind {k}")),
            };
            let role = AccessRole::from_code(b.role).ok_or_else(|| format!("unknown role {}", b.role))?;
            // A cluster-wide role holds everywhere: no tenant, no prefix.
            let (tenant, prefix) =
                if role.cluster_wide() { (String::new(), String::new()) } else { (b.tenant.clone(), b.prefix.clone()) };
            Ok(RoleBinding { subject, role, tenant, prefix })
        };
        let parsed = (|| -> Result<(Vec<RoleBinding>, Vec<RoleBinding>), String> {
            let add = req.add.iter().map(convert).collect::<Result<Vec<_>, _>>()?;
            let remove = req.remove.iter().map(convert).collect::<Result<Vec<_>, _>>()?;
            if let Some(b) = add.iter().find(|b| !b.role.cluster_wide() && !view.access.tenants.contains_key(&b.tenant))
            {
                return Err(format!("there is no tenant {:?}", b.tenant));
            }
            if let Some(b) = remove.iter().find(|b| view.access.configured.contains(b)) {
                return Err(format!("{:?} is in the node configuration; change it there", b.subject));
            }
            if add.is_empty() && remove.is_empty() {
                return Err("nothing to change".into());
            }
            Ok((add, remove))
        })();
        let (add, remove) = match parsed {
            Ok(x) => x,
            Err(why) => return outbox.push(id, &admin_response(ErrorCode::INVALID_REQUEST, Some(&why), None)),
        };
        let need = crate::access::bindings_need(&add);
        if need > 0 && !replica.metadata().writes(need) {
            let why = format!(
                "the cluster-auditor role needs cluster version {}; raise it with `lotse upgrade finalize`",
                crate::version::display(need)
            );
            return outbox.push(id, &admin_response(ErrorCode::UNSUPPORTED_VERSION, Some(&why), None));
        }
        let change = Change::SetBindings { add, remove };
        self.propose_admin(replica, view.now, &change, (outbox, id), AdminThen::Changed);
    }

    /// Every role binding, configured and made at runtime.
    /// From any node without `at_least`, as before zone reads; with it,
    /// only from one [`Clients::read_replica`] allows.
    pub(super) fn describe_role_bindings<R: Runtime, S: StateMachine>(
        &mut self,
        outbox: &Outbox,
        id: u32,
        at_least: Option<u64>,
        view: &ClusterView<'_>,
        groups: &mut Groups<R, S>,
    ) {
        if at_least.is_some()
            && let Err((error, leader_hint)) = Self::metadata_read(view, groups, at_least)
        {
            let resp = DescribeRoleBindingsResponse { error, leader_hint, bindings: Vec::new() };
            return outbox.push(id, &Response::DescribeRoleBindings(resp));
        }
        let bindings = view
            .access
            .grants
            .bindings
            .iter()
            .map(|b| {
                let source =
                    if view.access.configured.contains(b) { config_source::STATIC } else { config_source::DYNAMIC };
                (binding_data(b), source)
            })
            .collect();
        let resp = DescribeRoleBindingsResponse { error: ErrorCode::NONE, leader_hint: None, bindings };
        outbox.push(id, &Response::DescribeRoleBindings(resp));
    }

    /// Who the connection acts as, and the bindings that apply to it.
    pub(super) fn who_am_i(&mut self, outbox: &Outbox, id: u32, view: &ClusterView<'_>, who: &Principal) {
        let resp = match who {
            Principal::Anonymous => WhoAmIResponse {
                kind: principal_kind::ANONYMOUS,
                name: String::new(),
                groups: Vec::new(),
                bindings: Vec::new(),
            },
            Principal::Node(n) => WhoAmIResponse {
                kind: principal_kind::NODE,
                name: n.to_string(),
                groups: Vec::new(),
                bindings: Vec::new(),
            },
            Principal::User { name, groups } => {
                let w = Who { name, groups };
                WhoAmIResponse {
                    kind: principal_kind::USER,
                    name: name.clone(),
                    groups: groups.clone(),
                    bindings: view.access.grants.of(&w).map(binding_data).collect(),
                }
            }
        };
        outbox.push(id, &Response::WhoAmI(resp));
    }

    pub(super) fn describe_configs<R: Runtime, S: StateMachine>(
        &mut self,
        outbox: Arc<Outbox>,
        id: u32,
        req: DescribeConfigsRequest,
        at_least: Option<u64>,
        view: &ClusterView<'_>,
        groups: &mut Groups<R, S>,
    ) {
        let replica = match Self::metadata_read(view, groups, at_least) {
            Ok(r) => r,
            Err((error, leader_hint)) => {
                let resp = DescribeConfigsResponse { error, leader_hint, resources: Vec::new() };
                return outbox.push(id, &Response::DescribeConfigs(resp));
            }
        };
        let state = replica.metadata();
        let default_ms = super::QueueConfig::DEFAULT_ACK_TIMEOUT.as_millis() as u64;
        let entry = |ms: u64, source| ConfigEntry { key: ACK_TIMEOUT.into(), value: ms.to_string(), source };
        // A queue's limits: 0 (off) and no dead-letter queue are the defaults.
        let window_default = super::QueueConfig::DEFAULT_RESUME_WINDOW.as_millis() as u64;
        let limit_entries = |max: u32,
                             ttl: u64,
                             dlq: u64,
                             single: bool,
                             levels: u8,
                             window: u64,
                             length: lotse_queue::LengthLimit,
                             source| {
            let on = |set: bool| if set { source } else { config_source::DEFAULT };
            let dlq_name = view.queues.iter().find(|q| q.resource_id == dlq).map_or(String::new(), |q| q.name.clone());
            vec![
                ConfigEntry { key: MAX_DELIVERIES.into(), value: max.to_string(), source: on(max != 0) },
                ConfigEntry { key: MESSAGE_TTL.into(), value: ttl.to_string(), source: on(ttl != 0) },
                ConfigEntry { key: DEAD_LETTER.into(), value: dlq_name, source: on(dlq != 0) },
                ConfigEntry { key: SINGLE_ACTIVE.into(), value: single.to_string(), source: on(single) },
                ConfigEntry { key: PRIORITY_LEVELS.into(), value: levels.max(1).to_string(), source: on(levels > 1) },
                ConfigEntry {
                    key: RESUME_WINDOW.into(),
                    value: if window == 0 { window_default } else { window }.to_string(),
                    source: on(window != 0),
                },
                ConfigEntry {
                    key: MAX_LENGTH.into(),
                    value: length.max_messages.to_string(),
                    source: on(length.max_messages != 0),
                },
                ConfigEntry {
                    key: MAX_LENGTH_BYTES.into(),
                    value: length.max_bytes.to_string(),
                    source: on(length.max_bytes != 0),
                },
                ConfigEntry {
                    key: OVERFLOW.into(),
                    value: length.overflow.name().into(),
                    source: on(length.overflow != lotse_queue::Overflow::default()),
                },
            ]
        };
        // A runtime resource's replica count: the factor set at runtime, or
        // what its first partition has (ADR 0115).
        let replication = |resource_id: u64, voters: usize| match state.replication.get(&resource_id) {
            Some(n) => {
                ConfigEntry { key: REPLICATION_FACTOR.into(), value: n.to_string(), source: config_source::DYNAMIC }
            }
            None => ConfigEntry {
                key: REPLICATION_FACTOR.into(),
                value: voters.to_string(),
                source: config_source::DEFAULT,
            },
        };
        // A runtime resource's segment age: its own, or the node's (ADR 0146).
        let segment = |resource_id: u64| match state.segment_ms.get(&resource_id) {
            Some(ms) => ConfigEntry { key: SEGMENT_MS.into(), value: ms.to_string(), source: config_source::DYNAMIC },
            None => ConfigEntry {
                key: SEGMENT_MS.into(),
                value: view.admin.retention.segment_ms.to_string(),
                source: config_source::DEFAULT,
            },
        };
        let resources = req
            .resource_ids
            .iter()
            .map(|&resource_id| {
                let configs = if let Some(q) = state.queues.get(&resource_id) {
                    let ack = match q.ack_timeout_ms {
                        0 => entry(default_ms, config_source::DEFAULT),
                        ms => entry(ms, config_source::DYNAMIC),
                    };
                    let l = q.limits;
                    let mut all = vec![ack];
                    all.extend(limit_entries(
                        l.max_deliveries,
                        l.message_ttl_ms,
                        l.dead_letter,
                        l.single_active,
                        l.priority_levels,
                        l.resume_window_ms,
                        l.length,
                        config_source::DYNAMIC,
                    ));
                    all.push(replication(resource_id, q.voters.len()));
                    all.push(segment(resource_id));
                    Some(all)
                } else if let Some(st) = state.streams.get(&resource_id) {
                    let mut all = stream_configs(st.settings, view.admin.retention);
                    all.push(replication(resource_id, st.partitions.first().map_or(0, |(_, v)| v.len())));
                    all.push(segment(resource_id));
                    // Kafka topic configs it stores (ADR 0150).
                    let stored = state.kafka_configs.get(&resource_id);
                    all.extend(stored.into_iter().flatten().map(|(key, value)| ConfigEntry {
                        key: key.clone(),
                        value: value.clone(),
                        source: config_source::DYNAMIC,
                    }));
                    // The batch limit every stream has: the cluster's unless
                    // it sets its own.
                    if !stored.is_some_and(|c| c.contains_key(kafka_configs::MAX_MESSAGE_BYTES)) {
                        all.push(max_message_bytes_default(Some(state), view));
                    }
                    // And the voters it needs in sync: 1 unless it sets more.
                    if !stored.is_some_and(|c| c.contains_key(kafka_configs::MIN_INSYNC_REPLICAS)) {
                        all.push(min_insync_default());
                    }
                    Some(all)
                } else if state.exchanges.contains_key(&resource_id) {
                    Some(Vec::new())
                } else if configured(resource_id) && view.streams.iter().any(|st| st.resource_id == resource_id) {
                    let mut all = stream_configs(StreamSettings::default(), view.admin.retention);
                    all.push(max_message_bytes_default(Some(state), view));
                    all.push(min_insync_default());
                    Some(all)
                } else if let Some(q) =
                    view.queues.iter().find(|q| q.resource_id == resource_id && configured(q.resource_id))
                {
                    let mut all = vec![entry(q.ack_timeout.as_millis() as u64, config_source::STATIC)];
                    let l = q.limits;
                    all.extend(limit_entries(
                        l.max_deliveries,
                        l.message_ttl_ms,
                        q.dead_letter.unwrap_or(0),
                        q.single_active,
                        q.priority_levels,
                        if q.resume_window == super::QueueConfig::DEFAULT_RESUME_WINDOW {
                            0
                        } else {
                            q.resume_window.as_millis() as u64
                        },
                        q.length,
                        config_source::STATIC,
                    ));
                    Some(all)
                } else if in_view(view, resource_id) && configured(resource_id) {
                    Some(Vec::new())
                } else {
                    None
                };
                match configs {
                    Some(configs) => ResourceConfigs { resource_id, error: ErrorCode::NONE, configs },
                    None => ResourceConfigs { resource_id, error: ErrorCode::UNKNOWN_RESOURCE, configs: Vec::new() },
                }
            })
            .collect();
        let resp = DescribeConfigsResponse { error: ErrorCode::NONE, leader_hint: None, resources };
        outbox.push(id, &Response::DescribeConfigs(resp));
    }

    /// Answers admin records that are decided and applied.
    pub(super) fn settle_admin<R: Runtime, S: StateMachine>(&mut self, view: &ClusterView<'_>, groups: &Groups<R, S>) {
        let Some((group, replica)) = view.admin.metadata.and_then(|g| groups.get(&g).map(|r| (g, r))) else {
            return;
        };
        let writes = std::mem::take(&mut self.admin_writes);
        for w in writes {
            let raft = replica.raft_ref();
            let decided = outcome(raft, w.last, w.term);
            let (outbox, id) = &w.reply;
            let state = replica.metadata();
            match decided {
                // Written; the answer needs the applied state.
                Some(ErrorCode::NONE) if replica.applied() < w.last => self.admin_writes.push(w),
                Some(ErrorCode::NONE) => {
                    let resp = match &w.then {
                        AdminThen::Created { name, tenant, id: mine } => match state.id_of(name) {
                            Some(found) if found == *mine => created(ErrorCode::NONE, found, None, None),
                            Some(found) => created(ErrorCode::RESOURCE_EXISTS, found, None, None),
                            // The tenant was deleted between proposing and applying.
                            None if state.deleted_tenants.contains(tenant) => {
                                let why = format!("tenant {tenant:?} was deleted meanwhile");
                                created(ErrorCode::INVALID_REQUEST, 0, Some(&why), None)
                            }
                            None => created(ErrorCode::RESOURCE_EXISTS, existing(view, name).unwrap_or(0), None, None),
                        },
                        AdminThen::Bound { exchange_id, queue_id }
                            if state.is_deleted(*exchange_id) || state.is_deleted(*queue_id) =>
                        {
                            outcome_response(ErrorCode::UNKNOWN_RESOURCE, None)
                        }
                        AdminThen::Altered { resource_id }
                            if !state.queues.contains_key(resource_id) && !state.streams.contains_key(resource_id) =>
                        {
                            admin_response(ErrorCode::UNKNOWN_RESOURCE, None, None)
                        }
                        AdminThen::AlteredQueue { resource_id, change } => match state.queues.get(resource_id) {
                            None => admin_response(ErrorCode::UNKNOWN_RESOURCE, None, None),
                            Some(q) if !change.refused_in(q) => admin_response(ErrorCode::NONE, None, None),
                            Some(_) => {
                                let why = "the change was refused when it applied (its dead-letter queue was deleted or no longer fits) or replaced since";
                                admin_response(ErrorCode::INVALID_REQUEST, Some(why), None)
                            }
                        },
                        // Replaced by a renewal of the same certificate that
                        // came after: this one would not work.
                        AdminThen::Renewed { cert, .. } if !state.renewed.contains_key(cert) => {
                            let why = "a later renewal of the same certificate replaced this one; renew again";
                            renewed_response(ErrorCode::INVALID_REQUEST, Some(why), None, &[], 0)
                        }
                        AdminThen::Token { id, kept: Some(hash), .. }
                            if !state.tokens.get(id).is_some_and(|t| t.hash == *hash) =>
                        {
                            let why = "a token with this id came first; ask again for a new one";
                            super::tokens::created(ErrorCode::INVALID_REQUEST, Some(why), None, 0, 0)
                        }
                        AdminThen::Turn { node } if !state.turn.is_some_and(|t| t.node == *node) => {
                            let why = super::upgrade::turn_refused(state, *node)
                                .unwrap_or_else(|| "another claim came first".into());
                            admin_response(ErrorCode::TURN_UNAVAILABLE, Some(&why), None)
                        }
                        AdminThen::AclsAdded { tenant, acls }
                            if !acls.iter().all(|a| state.acls_of(tenant).acls.contains(a)) =>
                        {
                            let why = super::acls::not_kept(tenant);
                            admin_response(ErrorCode::INVALID_REQUEST, Some(&why), None)
                        }
                        AdminThen::ScramAltered { user, set }
                            if !set
                                .iter()
                                .all(|(hash, c)| state.users.get(user).and_then(|u| u.get(*hash)) == c.as_ref()) =>
                        {
                            let why = "the change did nothing when it applied: a change of the user ahead of it \
                                       left SCRAM-SHA-256's alone or replaced it; look at the user and send it again";
                            admin_response(ErrorCode::INVALID_REQUEST, Some(why), None)
                        }
                        AdminThen::RateAltered { tenant, subject, directions, in_bps, out_bps }
                            if !super::limits::rate_held(state, tenant, subject, *directions, *in_bps, *out_bps) =>
                        {
                            let why = "the change did nothing when it applied: a change ahead of it deleted the \
                                       tenant, set the rate as a cluster admin or filled the tenant's rates; look at \
                                       the rate and send it again";
                            admin_response(ErrorCode::INVALID_REQUEST, Some(why), None)
                        }
                        AdminThen::Pinned { group, node }
                            if state.pins.get(group) != Some(node)
                                || !state.voters_of(*group).unwrap_or_default().contains(node) =>
                        {
                            let why = format!(
                                "the pin did nothing when it applied: a change ahead of it moved the partition off \
                                 node {node} or pinned it elsewhere; look at the partition and elect again"
                            );
                            admin_response(ErrorCode::INVALID_REQUEST, Some(&why), None)
                        }
                        AdminThen::Deleted { resource_id } if state.queues.contains_key(resource_id) => {
                            let why = "a queue dead-letters into it; change that setting first";
                            admin_response(ErrorCode::INVALID_REQUEST, Some(why), None)
                        }
                        then => then.answer(ErrorCode::NONE, 0, None),
                    };
                    outbox.push_applied(*id, &resp, &write_applied(group, replica, Some(w.last)));
                }
                Some(code) => {
                    let h = if code == ErrorCode::NOT_LEADER { hint(raft) } else { None };
                    outbox.push_applied(*id, &w.then.answer(code, 0, h), &write_applied(group, replica, None));
                }
                None if view.now >= w.deadline => {
                    let resp = w.then.answer(ErrorCode::REQUEST_TIMED_OUT, 0, None);
                    outbox.push_applied(*id, &resp, &write_applied(group, replica, None));
                }
                None => self.admin_writes.push(w),
            }
        }
    }
}

/// A stream's settings as `DescribeConfigs` lists them: each value with
/// where it comes from; -1 is no limit.
fn stream_configs(s: StreamSettings, defaults: crate::RetentionConfig) -> Vec<ConfigEntry> {
    let entry = |key: &str, own: Option<i64>, default: Option<i64>| {
        let (value, source) = match own {
            Some(v) => (v, config_source::DYNAMIC),
            None => (default.unwrap_or(-1), config_source::DEFAULT),
        };
        ConfigEntry { key: key.into(), value: value.to_string(), source }
    };
    let limit = |d: Option<u64>| d.map(|d| d as i64);
    let cleanup = match s.cleanup {
        Some(c) => ConfigEntry { key: CLEANUP_POLICY.into(), value: c.name().into(), source: config_source::DYNAMIC },
        None => ConfigEntry {
            key: CLEANUP_POLICY.into(),
            value: Cleanup::Delete.name().into(),
            source: config_source::DEFAULT,
        },
    };
    vec![
        entry(RETENTION_MS, s.retention_ms, limit(defaults.ms)),
        entry(RETENTION_BYTES, s.retention_bytes, limit(defaults.bytes)),
        cleanup,
        entry(DELETE_RETENTION_MS, s.delete_retention_ms, Some(DEFAULT_DELETE_RETENTION_MS)),
    ]
}
