//! Everything the console API returns or accepts.
//!
//! Numbers are raw (bytes, bytes/s, milliseconds, counts); the frontend
//! formats them. A value the cluster does not report (yet) is `null`, and
//! the UI says so instead of showing a number: a rate needs two samples,
//! and a real cluster has no tenants, zones or disk limits yet. Every type derives `ToSchema`, so the OpenAPI document and
//! the generated TypeScript client always match these definitions.

use serde::{Deserialize, Serialize};
use utoipa::ToSchema;

/// Health of something, as the UI colours it.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "snake_case")]
pub enum Tone {
    /// Healthy, committed, in sync.
    Ok,
    /// Throttled, catching up, near a limit.
    Warn,
    /// Error, hard limit, writes rejected.
    Critical,
    /// Neutral information.
    Info,
}

/// The signed-in user, as the cluster sees them.
#[derive(Debug, Clone, Serialize, ToSchema)]
pub struct Me {
    /// Principal name the cluster authorises.
    pub principal: String,
    /// Name to show.
    pub display_name: String,
    /// `dev` or `oidc`.
    pub auth_mode: String,
}

/// A cluster this console manages.
#[derive(Debug, Clone, Serialize, ToSchema)]
pub struct ClusterRef {
    /// Cluster ID from the console config.
    pub id: String,
    /// Number of broker nodes.
    pub nodes: u32,
    /// One-line status, e.g. "upgrading to 0.4.1".
    pub status: String,
    /// Colour of the status.
    pub tone: Tone,
    /// `true` when served by the built-in demo cluster.
    pub demo: bool,
    /// Whether the cluster has tenants (quotas, role bindings).
    pub tenants: bool,
    /// Whether queues can have priorities, single active consumer, a TTL
    /// and dead-letter queues.
    pub queue_options: bool,
    /// Whether the signed-in user may read the audit log: a cluster admin
    /// or auditor, or the admin of a whole tenant (ADR 0149).
    pub audit: bool,
}

/// A banner that needs attention.
#[derive(Debug, Clone, Serialize, ToSchema)]
pub struct Alert {
    /// Stable ID, for dismissing.
    pub id: String,
    /// Severity.
    pub tone: Tone,
    /// Short headline.
    pub title: String,
    /// What happened and what to do.
    pub detail: String,
    /// Node the alert is about, if any.
    pub node: Option<String>,
}

/// Headline numbers for the overview.
#[derive(Debug, Clone, Serialize, ToSchema)]
pub struct Throughput {
    /// Produce and publish, bytes/s.
    pub in_bytes_per_sec: Option<f64>,
    /// Fetch and deliver, bytes/s.
    pub out_bytes_per_sec: Option<f64>,
    /// Records in per second.
    pub records_per_sec: Option<f64>,
    /// p99 time until a produce is acknowledged by a quorum, ms; `null`
    /// without produces to measure.
    pub commit_p99_ms: Option<f64>,
    /// Bytes stored, all replicas.
    pub stored_bytes: u64,
    /// Connected consumers.
    pub consumers: u32,
}

/// One line of the health list.
#[derive(Debug, Clone, Serialize, ToSchema)]
pub struct HealthItem {
    /// What is measured.
    pub label: String,
    /// The value, already in words ("1,284").
    pub value: String,
    /// Extra context.
    pub detail: String,
    /// Status chip, if the item has one.
    pub chip: Option<Chip>,
}

/// A status chip: colour plus word, never colour alone.
#[derive(Debug, Clone, Serialize, ToSchema)]
pub struct Chip {
    /// Colour.
    pub tone: Tone,
    /// Word shown next to the colour.
    pub text: String,
}

/// A broker node.
#[derive(Debug, Clone, Serialize, ToSchema)]
pub struct Node {
    /// Node ID.
    pub id: String,
    /// "Metadata leader", "Voter", …
    pub role: String,
    /// Availability zone.
    pub zone: Option<String>,
    /// Uptime in seconds.
    pub uptime_secs: u64,
    /// Raft groups this node leads.
    pub leads: u32,
    /// Raft groups with a replica on this node.
    pub replicas: u32,
    /// Free bytes on the log volume.
    pub disk_free_bytes: Option<u64>,
    /// Size of the log volume.
    pub disk_total_bytes: Option<u64>,
    /// Below this much free space the groups the node votes in take no new
    /// data (ADR 0122); 0 for no limit, `None` when the node did not say.
    pub disk_free_limit_bytes: Option<u64>,
    /// Whether the node is below its limit now; it is again above it only
    /// once its free space is a tenth above the limit.
    pub disk_low: Option<bool>,
    /// Client produce traffic into this node, bytes/s.
    pub produce_bytes_per_sec: Option<f64>,
    /// Network in, bytes/s (clients and replication).
    pub net_in_bytes_per_sec: Option<f64>,
    /// Network out, bytes/s.
    pub net_out_bytes_per_sec: Option<f64>,
    /// Open client connections.
    pub connections: u32,
    /// CPU use, 0–1.
    pub cpu: Option<f64>,
    /// Resident memory, bytes.
    pub memory_bytes: Option<u64>,
    /// Memory limit, bytes.
    pub memory_limit_bytes: Option<u64>,
    /// Running version.
    pub version: String,
    /// Status chip.
    pub status: Chip,
}

/// A row in "busiest streams".
#[derive(Debug, Clone, Serialize, ToSchema)]
pub struct StreamRow {
    /// Stream name.
    pub name: String,
    /// Tenant.
    pub tenant: Option<String>,
    /// Partition count.
    pub partitions: u32,
    /// Produce rate, bytes/s.
    pub in_bytes_per_sec: Option<f64>,
    /// Stored bytes, all replicas.
    pub stored_bytes: u64,
}

/// A row in queue lists.
#[derive(Debug, Clone, Serialize, ToSchema)]
pub struct QueueRow {
    /// Queue name.
    pub name: String,
    /// Tenant.
    pub tenant: Option<String>,
    /// Messages ready for delivery.
    pub ready: u64,
    /// Messages in the dead-letter queue.
    pub dead_lettered: Option<u64>,
    /// Why the queue needs attention, if it does.
    pub attention: Option<Chip>,
}

/// The cluster overview screen.
#[derive(Debug, Clone, Serialize, ToSchema)]
pub struct Overview {
    /// Cluster ID.
    pub cluster: String,
    /// Raft groups in the cluster.
    pub raft_groups: u32,
    /// Node that leads the metadata group.
    pub metadata_leader: String,
    /// Term of the metadata group.
    pub metadata_term: u64,
    /// Banners.
    pub alerts: Vec<Alert>,
    /// Headline numbers.
    pub throughput: Throughput,
    /// Health list.
    pub health: Vec<HealthItem>,
    /// Nodes.
    pub nodes: Vec<Node>,
    /// Busiest streams by produce rate.
    pub busiest_streams: Vec<StreamRow>,
    /// Queues that need attention.
    pub attention_queues: Vec<QueueRow>,
    /// Total streams.
    pub stream_count: u32,
    /// Total queues.
    pub queue_count: u32,
}

/// One node's progress through a rolling upgrade.
#[derive(Debug, Clone, Serialize, ToSchema)]
pub struct UpgradeStep {
    /// Node ID.
    pub node: String,
    /// Status chip.
    pub status: Chip,
    /// Phases in order, with their state.
    pub phases: Vec<UpgradePhase>,
    /// Explanation.
    pub note: String,
}

/// A phase of upgrading one node.
#[derive(Debug, Clone, Serialize, ToSchema)]
pub struct UpgradePhase {
    /// What happens.
    pub name: String,
    /// `done`, `running` or `pending`.
    pub state: PhaseState,
}

/// State of an upgrade phase.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, ToSchema)]
#[serde(rename_all = "snake_case")]
pub enum PhaseState {
    /// Finished.
    Done,
    /// In progress.
    Running,
    /// Not started.
    Pending,
}

/// A rolling upgrade (ADR 0127): run by the operator, or node by node
/// with the cluster's restart turn.
#[derive(Debug, Clone, Serialize, ToSchema)]
pub struct Upgrade {
    /// Version before.
    pub from: String,
    /// Version after.
    pub to: String,
    /// Who started it, where known.
    pub started_by: Option<String>,
    /// Start, RFC 3339, where known.
    pub started_at: Option<String>,
    /// The cluster version in force, `major.minor`: the formats every node
    /// writes.
    pub cluster_version: Option<String>,
    /// A newer cluster version every node runs with, which a cluster admin
    /// may raise it to; `None` while some node does not.
    pub raise_to: Option<String>,
    /// Nodes done.
    pub nodes_done: u32,
    /// Nodes in total.
    pub nodes_total: u32,
    /// Raft groups still catching up on the current node.
    pub groups_catching_up: u32,
    /// Steps, one per node in upgrade order.
    pub steps: Vec<UpgradeStep>,
    /// `true` once the upgrade stops after the current node: restart turns
    /// are paused.
    pub paused_after_current: bool,
}

/// Something the operator did.
#[derive(Debug, Clone, Serialize, ToSchema)]
pub struct OperatorEvent {
    /// Time, RFC 3339.
    pub at: String,
    /// Node it concerns.
    pub node: String,
    /// What happened.
    pub text: String,
}

/// The nodes screen.
#[derive(Debug, Clone, Serialize, ToSchema)]
pub struct NodesView {
    /// Nodes.
    pub nodes: Vec<Node>,
    /// Running upgrade, if any.
    pub upgrade: Option<Upgrade>,
    /// Recent operator events, newest first.
    pub events: Vec<OperatorEvent>,
}

/// Role of a replica in a Raft group.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, ToSchema)]
#[serde(rename_all = "snake_case")]
pub enum ReplicaState {
    /// Leads the group.
    Leader,
    /// In sync with the leader.
    InSync,
    /// Behind the leader.
    CatchingUp,
}

/// A replica of a partition.
#[derive(Debug, Clone, Serialize, ToSchema)]
pub struct Replica {
    /// Node ID.
    pub node: String,
    /// State.
    pub state: ReplicaState,
    /// Entries behind the leader.
    pub behind: u64,
}

/// A stream partition.
#[derive(Debug, Clone, Serialize, ToSchema)]
pub struct Partition {
    /// Partition number.
    pub id: u32,
    /// Leader node.
    pub leader: String,
    /// Raft term.
    pub term: u64,
    /// Replicas.
    pub replicas: Vec<Replica>,
    /// First offset still stored.
    pub log_start: u64,
    /// Committed by a quorum.
    pub high_watermark: u64,
    /// Below the first open transaction; `read_committed` stops here.
    pub last_stable: u64,
    /// Bytes on one replica.
    pub size_bytes: u64,
    /// The node a cluster admin pinned its leader to (ADR 0065).
    pub pinned: Option<String>,
    /// Placed on named nodes by a cluster admin (ADR 0115): rebalancing
    /// and the replication factor leave it alone.
    pub placed: bool,
}

/// A consumer group reading a stream.
#[derive(Debug, Clone, Serialize, ToSchema)]
pub struct Group {
    /// Group ID.
    pub id: String,
    /// Members.
    pub members: u32,
    /// State chip.
    pub state: Chip,
    /// Assignment epoch.
    pub epoch: u32,
    /// Whose group it is: `native`, `consumer` (Kafka consumers) or `share`
    /// (Kafka share consumers, who read a partition together).
    pub kind: String,
    /// Records behind, summed over partitions; `None` for a share group,
    /// which commits no offsets.
    pub lag: Option<u64>,
    /// Lag samples over the last hour, oldest first.
    pub lag_trend: Vec<u64>,
}

/// Who owns which partition in a group.
#[derive(Debug, Clone, Serialize, ToSchema)]
pub struct Assignment {
    /// Group ID.
    pub group: String,
    /// Whose group it is, as in the group list.
    pub kind: String,
    /// Coordinator partition and node.
    pub coordinator: String,
    /// One entry per member.
    pub members: Vec<AssignedMember>,
    /// Explanation of a handover in progress.
    pub note: Option<String>,
}

/// A group member's partitions.
#[derive(Debug, Clone, Serialize, ToSchema)]
pub struct AssignedMember {
    /// Member ID and host.
    pub id: String,
    /// Partitions it owns.
    pub owned: Vec<u32>,
    /// Partitions on their way to it.
    pub incoming: Vec<u32>,
}

/// How long and how much a stream keeps.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, ToSchema)]
pub struct StreamRetention {
    /// Records older than this many milliseconds go; `None`: no limit by age.
    pub ms: Option<u64>,
    /// Each partition keeps about this many bytes; `None`: no limit by size.
    pub bytes: Option<u64>,
}

/// The stream detail screen.
#[derive(Debug, Clone, Serialize, ToSchema)]
pub struct StreamDetail {
    /// Stream name.
    pub name: String,
    /// Tenant.
    pub tenant: Option<String>,
    /// Replication factor.
    pub replication: u32,
    /// What the stream keeps; `None` when the cluster did not say.
    pub retention: Option<StreamRetention>,
    /// Log compaction on.
    pub compaction: bool,
    /// Produce rate, bytes/s.
    pub in_bytes_per_sec: Option<f64>,
    /// Fetch rate, bytes/s.
    pub out_bytes_per_sec: Option<f64>,
    /// Records in per second.
    pub records_per_sec: Option<f64>,
    /// Bytes stored, all replicas.
    pub stored_bytes: u64,
    /// Age of the oldest record, ms.
    pub oldest_record_age_ms: Option<u64>,
    /// Open transactions, summed over the stream's partitions: a
    /// transaction that writes to two partitions counts in each.
    pub open_transactions: Option<u32>,
    /// Partitions.
    pub partitions: Vec<Partition>,
    /// Consumer groups.
    pub groups: Vec<Group>,
    /// Assignment of the group the UI highlights.
    pub assignment: Option<Assignment>,
}

/// A queue priority level (ADR 0078: levels share the queue's one log).
#[derive(Debug, Clone, Serialize, ToSchema)]
pub struct PriorityLevel {
    /// Level number; higher is delivered first.
    pub level: u8,
    /// Leader of the queue the level belongs to.
    pub leader: String,
    /// Messages ready.
    pub ready: u64,
    /// Age of the oldest ready message, ms.
    pub oldest_ms: Option<u64>,
}

/// A queue consumer.
#[derive(Debug, Clone, Serialize, ToSchema)]
pub struct QueueConsumer {
    /// Consumer tag.
    pub tag: String,
    /// Principal; `null` while the cluster has no authentication.
    pub principal: Option<String>,
    /// Client address and broker.
    pub connection: String,
    /// Messages in flight.
    pub in_flight: u32,
    /// Credit window, messages.
    pub credit_messages: u32,
    /// Bytes in flight.
    pub in_flight_bytes: Option<u64>,
    /// Credit window, bytes.
    pub credit_bytes: Option<u64>,
    /// Acks per second.
    pub acks_per_sec: Option<f64>,
    /// State chip ("Active", "Standby").
    pub state: Chip,
}

/// A dead-lettered message.
#[derive(Debug, Clone, Serialize, ToSchema)]
pub struct DeadLetter {
    /// Offset in the dead-letter queue.
    pub offset: u64,
    /// Message key.
    pub key: Option<String>,
    /// Why it was dead-lettered.
    pub reason: String,
    /// Deliveries before it was dead-lettered.
    pub deliveries: u32,
    /// Time, RFC 3339.
    pub at: String,
}

/// An entry in the single-active-consumer handover log.
#[derive(Debug, Clone, Serialize, ToSchema)]
pub struct HandoverEvent {
    /// Time, RFC 3339.
    pub at: String,
    /// What happened.
    pub text: String,
}

/// The queue detail screen.
#[derive(Debug, Clone, Serialize, ToSchema)]
pub struct QueueDetail {
    /// Queue name.
    pub name: String,
    /// Tenant.
    pub tenant: Option<String>,
    /// Single active consumer.
    pub single_active: bool,
    /// Message TTL, ms; `None` = until acked.
    pub ttl_ms: Option<u64>,
    /// Dead-letter queue.
    pub dlq: Option<String>,
    /// Deliveries before dead-lettering.
    pub max_deliveries: Option<u32>,
    /// Exchange and binding key, if bound.
    pub binding: Option<String>,
    /// Ready, all levels.
    pub ready: u64,
    /// Delivered and not acked.
    pub in_flight: u64,
    /// Acks waiting for their transaction to commit.
    pub in_open_txns: u64,
    /// Publish rate, messages/s.
    pub publish_per_sec: Option<f64>,
    /// Ack rate, messages/s.
    pub ack_per_sec: Option<f64>,
    /// Dead-lettered.
    pub dead_lettered: Option<u64>,
    /// Priority levels, highest first.
    pub levels: Vec<PriorityLevel>,
    /// Ready messages whose level the queue's leader has not read yet: a
    /// new leader reads the backlog for levels (ADR 0120).
    pub levels_unread: u64,
    /// The nodes that hold the queue's replicas.
    pub replicas: Vec<String>,
    /// The node a cluster admin pinned its leader to (ADR 0065).
    pub pinned: Option<String>,
    /// Placed on named nodes by a cluster admin (ADR 0115).
    pub placed: bool,
    /// Consumers.
    pub consumers: Vec<QueueConsumer>,
    /// Latest dead letters.
    pub dead_letters: Vec<DeadLetter>,
    /// Last single-active-consumer handover.
    pub handover: Vec<HandoverEvent>,
}

/// Request to create a queue.
#[derive(Debug, Clone, Deserialize, ToSchema)]
pub struct CreateQueue {
    /// Name: lowercase letters, digits, dots and hyphens.
    pub name: String,
    /// Tenant; required where the cluster has tenants, absent elsewhere.
    pub tenant: Option<String>,
    /// 1 to 10.
    pub priority_levels: u8,
    /// Single active consumer.
    pub single_active: bool,
    /// Message TTL, ms; `None` = until acked.
    pub ttl_ms: Option<u64>,
    /// Dead-letter queue name.
    pub dlq: Option<String>,
    /// Deliveries before dead-lettering.
    pub max_deliveries: Option<u32>,
    /// Create the DLQ if missing.
    pub create_dlq: bool,
}

/// Request to purge a queue's ready messages (ADR 0064). Destructive, so
/// the queue's name must be typed again.
#[derive(Debug, Clone, Deserialize, ToSchema)]
pub struct PurgeQueue {
    /// The queue's name, typed by the user.
    pub confirm: String,
}

/// Request to pin a partition's leader to one of its replicas, or to unpin
/// it (ADR 0065).
#[derive(Debug, Clone, Deserialize, ToSchema)]
pub struct MoveLeader {
    /// The stream or queue.
    pub resource: String,
    /// The partition; 0 for a queue.
    pub partition: u32,
    /// The node to lead it, as the console names nodes; `None` unpins it so
    /// that leaders spread by themselves again.
    pub node: Option<String>,
}

/// Request to give every partition of a stream or queue a number of
/// replicas (`replication.factor`, ADR 0115). Releases its placed
/// partitions.
#[derive(Debug, Clone, Deserialize, ToSchema)]
pub struct SetReplication {
    /// The stream or queue.
    pub resource: String,
    /// Replicas per partition, from 1 to the active nodes.
    pub factor: u32,
}

/// Request to place a partition's replicas on named nodes, or to release
/// it to the planner with no nodes (ADR 0115).
#[derive(Debug, Clone, Deserialize, ToSchema)]
pub struct PlacePartition {
    /// The stream or queue.
    pub resource: String,
    /// The partition; 0 for a queue.
    pub partition: u32,
    /// The nodes, as the console names them; empty releases the partition.
    pub nodes: Vec<String>,
}

/// One open client session on a node (ADR 0121).
#[derive(Debug, Clone, Serialize, ToSchema)]
pub struct SessionRow {
    /// The node that holds the connection.
    pub node: String,
    /// Who it acts as: a user's name, a node's name, or `anonymous`.
    pub principal: String,
    /// `user`, `node` or `anonymous`.
    pub kind: String,
    /// How it signed in: `certificate`, `SCRAM-SHA-512`, `SCRAM-SHA-256`,
    /// `PLAIN`, `OAUTHBEARER`, `LOTSE-TOKEN` or `none`.
    pub mechanism: String,
    /// Groups at the identity provider (OAUTHBEARER only).
    pub groups: Vec<String>,
    /// The other end's address as the node sees it.
    pub peer: String,
    /// When the connection was made, ms since the Unix epoch.
    pub connected_ms: u64,
    /// When its credential dates from, ms since the Unix epoch; a session
    /// revocation after it ends the session.
    pub credential_ms: u64,
    /// When it ends unless renewed, ms since the Unix epoch; none for one
    /// that lasts as long as its connection.
    pub expires_ms: Option<u64>,
}

/// The open client sessions the signed-in user may see: every session for
/// a cluster admin or viewer, their own otherwise (ADR 0121).
#[derive(Debug, Clone, Serialize, ToSchema)]
pub struct SessionsView {
    /// The sessions, by node and then oldest first.
    pub sessions: Vec<SessionRow>,
    /// Nodes that did not answer.
    pub unreachable: Vec<String>,
    /// Whether the user sees every session or only their own.
    pub everyone: bool,
    /// Open-connection limits on each node (ADR 0148): every one for a
    /// cluster admin or viewer, those that concern the user otherwise.
    pub connection_limits: Vec<ConnectionLimit>,
}

/// Result of a write, with the CLI command that does the same.
#[derive(Debug, Clone, Serialize, ToSchema)]
pub struct Done {
    /// What was done.
    pub message: String,
    /// The equivalent `lotse-cli` command.
    pub cli: String,
}

/// Transaction state of a record as a reader sees it.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "snake_case")]
pub enum TxnState {
    /// Not transactional.
    None,
    /// Part of a committed transaction.
    Committed,
    /// Part of an aborted transaction.
    Aborted,
    /// Part of a transaction not yet ended.
    Open,
    /// A COMMIT marker.
    CommitMarker,
    /// An ABORT marker.
    AbortMarker,
}

/// Isolation level for reads.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize, ToSchema)]
#[serde(rename_all = "snake_case")]
pub enum Isolation {
    /// Everything, including open and aborted transactions.
    Uncommitted,
    /// Only up to the last stable offset, without aborted data.
    Committed,
}

/// A record header.
#[derive(Debug, Clone, Serialize, ToSchema)]
pub struct RecordHeader {
    /// Name.
    pub key: String,
    /// Value as UTF-8, if it is.
    pub value: Option<String>,
}

/// A record read through the browser.
#[derive(Debug, Clone, Serialize, ToSchema)]
pub struct RecordView {
    /// Offset.
    pub offset: u64,
    /// Timestamp, RFC 3339 with milliseconds.
    pub timestamp: String,
    /// Key as UTF-8.
    pub key: Option<String>,
    /// Value as UTF-8, if it is.
    pub value: Option<String>,
    /// Value size in bytes.
    pub size_bytes: u32,
    /// Headers.
    pub headers: Vec<RecordHeader>,
    /// Transaction state.
    pub txn: TxnState,
    /// Producer ID, 0 if not idempotent.
    pub producer_id: u64,
    /// Producer epoch.
    pub producer_epoch: u16,
    /// Sequence of this record.
    pub sequence: i32,
    /// First offset of its batch.
    pub batch_base: u64,
    /// Last offset of its batch.
    pub batch_last: u64,
    /// Raft term of the batch.
    pub term: u64,
}

/// A page of records.
#[derive(Debug, Clone, Serialize, ToSchema)]
pub struct RecordPage {
    /// Records in offset order.
    pub records: Vec<RecordView>,
    /// Offset to continue from.
    pub next_offset: u64,
    /// The equivalent `lotse-cli` command.
    pub cli: String,
}

/// A tenant.
#[derive(Debug, Clone, Serialize, ToSchema)]
pub struct Tenant {
    /// Tenant name.
    pub name: String,
    /// Bytes stored, all replicas.
    pub used_bytes: u64,
    /// Storage quota, bytes; `None` where the cluster has no quotas.
    pub quota_bytes: Option<u64>,
    /// The tenant's own limit is full: new data is refused (ADR 0147).
    pub quota_full: bool,
    /// Limits on name prefixes inside the tenant (ADR 0147).
    pub prefix_quotas: Vec<PrefixQuota>,
    /// Byte rates on each node (ADR 0148): the tenant's own first, then
    /// its users' and groups'; empty where the cluster has none or the
    /// user may not see them.
    pub rates: Vec<RateLimit>,
    /// Streams.
    pub streams: u32,
    /// Queues.
    pub queues: u32,
    /// Principals with bindings.
    pub principals: u32,
    /// State chip.
    pub state: Chip,
}

/// A storage limit on a name prefix inside a tenant (ADR 0147).
#[derive(Debug, Clone, Serialize, ToSchema)]
pub struct PrefixQuota {
    /// The name prefix.
    pub prefix: String,
    /// The limit, bytes, every replica counted.
    pub bytes: u64,
    /// Bytes used at the cluster's last count; `None` before the first.
    pub used_bytes: Option<u64>,
    /// New data under it is refused.
    pub full: bool,
    /// A cluster admin set it, so only a cluster admin changes it.
    pub set_by_cluster_admin: bool,
}

/// A user or an identity provider group a byte rate or connection limit
/// names (ADR 0148).
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize, ToSchema)]
pub struct LimitSubject {
    /// `user` or `group`.
    pub auth: String,
    /// The user's or group's name.
    pub name: String,
}

/// A byte rate on each node (ADR 0148).
#[derive(Debug, Clone, Serialize, ToSchema)]
pub struct RateLimit {
    /// The user or group; absent for the tenant's own rate.
    pub subject: Option<LimitSubject>,
    /// Bytes per second in (produced and published) on each node; absent
    /// for no limit that way.
    pub in_bps: Option<u64>,
    /// Bytes per second out (fetched and delivered) on each node; absent
    /// for no limit that way.
    pub out_bps: Option<u64>,
    /// A cluster admin set it, so only a cluster admin changes it.
    pub set_by_cluster_admin: bool,
}

/// How many connections a principal may hold open on one node (ADR 0148).
#[derive(Debug, Clone, Serialize, ToSchema)]
pub struct ConnectionLimit {
    /// The user or group; absent for the default of every principal.
    pub subject: Option<LimitSubject>,
    /// Open connections on one node.
    pub max: u32,
}

/// Request to set or remove a byte rate (ADR 0148).
#[derive(Debug, Clone, Deserialize, ToSchema)]
pub struct SetRate {
    /// The tenant.
    pub tenant: String,
    /// A user or group in it; absent for the tenant's own rate.
    #[serde(default)]
    pub subject: Option<LimitSubject>,
    /// Bytes per second in; absent or `null` for no limit that way.
    #[serde(default)]
    pub in_bps: Option<u64>,
    /// Bytes per second out; absent or `null` for no limit that way. Both
    /// absent removes the rate.
    #[serde(default)]
    pub out_bps: Option<u64>,
}

/// Request to set or remove a connection limit (ADR 0148).
#[derive(Debug, Clone, Deserialize, ToSchema)]
pub struct SetConnectionLimit {
    /// A user or group; absent for the default of every principal.
    #[serde(default)]
    pub subject: Option<LimitSubject>,
    /// Open connections on one node; absent or `null` removes the limit.
    #[serde(default)]
    pub max: Option<u32>,
}

/// Request to set or remove a storage limit (ADR 0147).
#[derive(Debug, Clone, Deserialize, ToSchema)]
pub struct SetQuota {
    /// The tenant.
    pub tenant: String,
    /// A name prefix; empty for the tenant's own limit.
    #[serde(default)]
    pub prefix: String,
    /// The limit in bytes, every replica counted; absent or `null` removes it.
    #[serde(default)]
    pub bytes: Option<u64>,
}

/// A role binding.
#[derive(Debug, Clone, Serialize, ToSchema)]
pub struct RoleBinding {
    /// Principal.
    pub principal: String,
    /// How the subject is recognised: `user` or `group` (a group at the
    /// identity provider); the demo says `mTLS` or `OIDC`.
    pub auth: String,
    /// Role.
    pub role: String,
    /// Resource patterns.
    pub resources: Vec<String>,
}

/// The tenants screen.
#[derive(Debug, Clone, Serialize, ToSchema)]
pub struct TenantsView {
    /// Tenants, most critical first.
    pub tenants: Vec<Tenant>,
    /// Role bindings per tenant.
    pub bindings: Vec<TenantBindings>,
}

/// Bindings of one tenant.
#[derive(Debug, Clone, Serialize, ToSchema)]
pub struct TenantBindings {
    /// Tenant.
    pub tenant: String,
    /// Bindings.
    pub bindings: Vec<RoleBinding>,
}

/// A SCRAM user. Key material never leaves the cluster, so a row says only
/// how the user is stored.
#[derive(Debug, Clone, Serialize, ToSchema)]
pub struct UserRow {
    /// User name, the principal in role bindings.
    pub name: String,
    /// `SCRAM-SHA-512`.
    pub mechanism: String,
    /// PBKDF2 iterations of the stored credential.
    pub iterations: u32,
    /// `configuration` (read only) or `runtime`.
    pub source: String,
    /// Bindings that name this user, as `role (tenant)` texts.
    pub roles: Vec<String>,
}

/// The users screen.
#[derive(Debug, Clone, Serialize, ToSchema)]
pub struct UsersView {
    /// SCRAM users, by name.
    pub users: Vec<UserRow>,
}

/// A SCRAM-SHA-512 credential derived in the browser (ADR 0089), with the
/// SCRAM-SHA-256 one for Kafka clients beside it (ADR 0157). There is no
/// password field: the console never sees one.
#[derive(Debug, Clone, Deserialize, ToSchema)]
pub struct Credential {
    /// Salt, base64.
    pub salt: String,
    /// PBKDF2 iterations; the broker refuses fewer than its minimum.
    pub iterations: u32,
    /// `H(ClientKey)`, base64.
    pub stored_key: String,
    /// `ServerKey`, base64.
    pub server_key: String,
    /// The SCRAM-SHA-256 credential, with a salt of its own; the cluster
    /// keeps it from cluster version 0.5.
    #[serde(default)]
    pub scram_sha_256: Option<Sha256Credential>,
}

/// A SCRAM-SHA-256 credential derived in the browser (ADR 0157).
#[derive(Debug, Clone, Deserialize, ToSchema)]
pub struct Sha256Credential {
    /// Salt, base64.
    pub salt: String,
    /// PBKDF2 iterations; the broker refuses fewer than its minimum.
    pub iterations: u32,
    /// `H(ClientKey)`, base64.
    pub stored_key: String,
    /// `ServerKey`, base64.
    pub server_key: String,
}

/// Request to create a user with a credential.
#[derive(Debug, Clone, Deserialize, ToSchema)]
pub struct CreateUser {
    /// New user name.
    pub name: String,
    /// The credential.
    #[serde(flatten)]
    pub credential: Credential,
}

/// Request to delete a user. Destructive: names the user again.
#[derive(Debug, Clone, Deserialize, ToSchema)]
pub struct DeleteUser {
    /// The user's name, typed again.
    pub confirm: String,
}

/// A role binding with its tenant, prefix and where it comes from.
#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
pub struct BindingRow {
    /// `user` or `group` (a group at the identity provider).
    pub subject_kind: String,
    /// User name or group name.
    pub subject: String,
    /// `cluster-admin`, `cluster-viewer`, `cluster-auditor`,
    /// `tenant-admin`, `producer`, `consumer` or `viewer`.
    pub role: String,
    /// Tenant; empty for the three cluster-wide roles.
    pub tenant: String,
    /// Name prefix the binding covers; empty means every name.
    pub prefix: String,
    /// `configuration` (read only) or `runtime`. Ignored in requests.
    #[serde(default)]
    pub source: String,
}

/// One client certificate the cluster has seen or had revoked (ADR 0091).
#[derive(Debug, Clone, Serialize, ToSchema)]
pub struct CertificateRow {
    /// SHA-256 of the issuer's DER name and authority key identifier (ADR 0096), 64 hex digits.
    pub issuer: String,
    /// The serial number, hex.
    pub serial: String,
    /// The principal it names; empty for one revoked before any node saw it.
    pub principal: String,
    /// First millisecond it is valid in, since the Unix epoch; 0 if unknown.
    pub not_before_ms: u64,
    /// Millisecond it stops being valid in, since the Unix epoch.
    pub not_after_ms: u64,
    /// When a node first accepted it; 0 if none did.
    pub first_seen_ms: u64,
    /// When a node last accepted it; connections that stay open are noted
    /// again every ten minutes and the cluster records it at most hourly.
    pub last_seen_ms: u64,
    /// `valid`, `expiring` (within 30 days), `expired` or `revoked`.
    pub state: String,
    /// Why it was revoked; empty if it was not.
    pub reason: String,
    /// When it was revoked; 0 if it was not.
    pub revoked_at_ms: u64,
}

/// The certificates screen.
#[derive(Debug, Clone, Serialize, ToSchema)]
pub struct CertificatesView {
    /// By expiry.
    pub certificates: Vec<CertificateRow>,
    /// The cluster's clock when the list was made, ms since the Unix epoch.
    pub now_ms: u64,
}

/// Request to revoke one client certificate (ADR 0090). Destructive: the
/// serial is typed again.
#[derive(Debug, Clone, Deserialize, ToSchema)]
pub struct RevokeCertificate {
    /// SHA-256 of the issuer's DER name and authority key identifier (ADR 0096), 64 hex digits.
    pub issuer: String,
    /// The serial number, hex.
    pub serial: String,
    /// When the certificate stops being valid, ms since the Unix epoch. The
    /// revocation is forgotten after that: an expired certificate is refused
    /// anyway.
    pub not_after_ms: u64,
    /// Why; may be empty.
    #[serde(default)]
    pub reason: String,
    /// The serial, typed again.
    pub confirm: String,
}

/// One request for a client certificate (ADR 0092).
#[derive(Debug, Clone, Serialize, ToSchema)]
pub struct CertificateRequestRow {
    /// SHA-256 of the signing request, 64 hex digits.
    pub id: String,
    /// The principal the certificate will name.
    pub principal: String,
    /// Who asked.
    pub requested_by: String,
    /// When, ms since the Unix epoch.
    pub requested_at_ms: u64,
    /// When an unsigned request lapses, ms since the Unix epoch.
    pub expires_at_ms: u64,
    /// `pending`, `signed` or `expired`.
    pub state: String,
    /// SHA-256 of the requester's public key, 64 hex digits: what
    /// `lotse certs --sign` shows the CA holder, to compare with the key
    /// the browser made. Empty if the request cannot be read.
    pub key_fingerprint: String,
    /// The signed certificate, PEM; empty until signed.
    pub certificate: String,
    /// When it was signed; 0 if not yet.
    pub signed_at_ms: u64,
}

/// The certificate requests screen.
#[derive(Debug, Clone, Serialize, ToSchema)]
pub struct CertificateRequestsView {
    /// Newest first: every request for a cluster admin, the caller's own
    /// for everyone else (ADR 0119).
    pub requests: Vec<CertificateRequestRow>,
    /// The cluster's clock when the list was made, ms since the Unix epoch.
    pub now_ms: u64,
    /// Whether `requests` lists every request: the caller is a cluster
    /// admin and may ask in any name.
    pub all: bool,
    /// Requests in the list that wait for the CA holder.
    pub pending: u32,
    /// The name a certificate for the caller carries; empty if the caller
    /// has none (not signed in as a user).
    pub principal: String,
    /// Whether a role is bound to that name itself. A certificate signs in
    /// without the identity provider's groups, so roles bound only to a
    /// group do not come with it.
    pub bound_by_name: bool,
}

/// A request for a client certificate (ADR 0092). The browser made the key
/// and the signing request; the console never sees the private key.
#[derive(Debug, Clone, Deserialize, ToSchema)]
pub struct RequestCertificate {
    /// The principal the certificate will name: letters, digits, `.`, `_`,
    /// `-` and `@`.
    pub principal: String,
    /// The PKCS#10 signing request, DER, base64.
    pub csr: String,
}

/// The role bindings screen.
#[derive(Debug, Clone, Serialize, ToSchema)]
pub struct BindingsView {
    /// Every binding the caller may see: all of them for a cluster admin,
    /// the caller's own for everyone else.
    pub bindings: Vec<BindingRow>,
    /// Whether the caller may change bindings.
    pub can_edit: bool,
}

/// Request to revoke the sessions of a user or an IdP group (ADR 0070).
/// Destructive: names the subject again.
#[derive(Debug, Clone, Deserialize, ToSchema)]
pub struct RevokeSessions {
    /// User name or group name.
    pub subject: String,
    /// `true` for a group at the identity provider.
    pub group: bool,
    /// The subject's name, typed again.
    pub confirm: String,
}

/// One access token as it is listed (ADR 0133): what the cluster keeps,
/// which is never the secret.
#[derive(Debug, Clone, Serialize, ToSchema)]
pub struct TokenRow {
    /// The token's id.
    pub id: u64,
    /// Its label.
    pub name: String,
    /// The user it acts as.
    pub owner: String,
    /// When it was made, ms since the Unix epoch.
    pub created_ms: u64,
    /// When it stops being valid, ms since the Unix epoch.
    pub expires_ms: u64,
    /// Who made it: the owner, or a cluster admin.
    pub created_by: String,
}

/// The access tokens the signed-in user may see: their own, or with an
/// owner named and the role for it, that user's.
#[derive(Debug, Clone, Serialize, ToSchema)]
pub struct TokensView {
    /// The tokens still valid, oldest first.
    pub tokens: Vec<TokenRow>,
}

/// One audit event (ADR 0149).
#[derive(Debug, Clone, Serialize, ToSchema)]
pub struct AuditEventRow {
    /// Its offset in the audit log.
    pub offset: u64,
    /// When, ms since the Unix epoch, by the clock of the node that saw it.
    pub time_ms: u64,
    /// The node that saw it.
    pub node: u64,
    /// `change`, `sign_in`, `sign_in_refused`, `denied`, `revoked` or
    /// `dropped`.
    pub kind: String,
    /// Who: `user:alice`, `node:3`, `anonymous`.
    pub principal: String,
    /// How they signed in, if known.
    pub mechanism: Option<String>,
    /// The identity provider group whose binding let them act, if any.
    pub group: Option<String>,
    /// The tenant it concerns; empty for cluster-wide events.
    pub tenant: String,
    /// A change's or refused request's name.
    pub action: String,
    /// The name it concerns.
    pub resource: String,
    /// For a change, what it touched as it was, JSON; empty for a create.
    pub before: String,
    /// For a change, what it touched after, JSON.
    pub after: String,
    /// For refusals, the error's name, such as `UNAUTHORIZED`.
    pub outcome: Option<String>,
    /// The client's address.
    pub peer: String,
    /// How many identical events of one round it stands for.
    pub count: u32,
}

/// A page of the audit log (ADR 0149).
#[derive(Debug, Clone, Serialize, ToSchema)]
pub struct AuditView {
    /// The events that match, oldest first.
    pub events: Vec<AuditEventRow>,
    /// The offset to read on from, also when nothing matched.
    pub next: u64,
}

/// What to read of the audit log (ADR 0149); every field is optional.
#[derive(Debug, Clone, Default, Deserialize, utoipa::IntoParams)]
#[into_params(parameter_in = Query)]
pub struct AuditParams {
    /// The offset to start at; the log's start if absent.
    pub from: Option<u64>,
    /// Events at most, 1 to 1000; 200 if absent.
    pub limit: Option<u32>,
    /// Only this tenant's events.
    pub tenant: Option<String>,
    /// Only this principal's events, such as `user:alice`.
    pub principal: Option<String>,
    /// Only events of this kind.
    pub kind: Option<String>,
    /// Only events at or after this time, ms since the Unix epoch.
    pub since_ms: Option<u64>,
    /// Only events before this time, ms since the Unix epoch.
    pub until_ms: Option<u64>,
}

/// Request to make an access token (ADR 0133).
#[derive(Debug, Clone, Deserialize, ToSchema)]
pub struct CreateTokenBody {
    /// A label to tell the token by, 1 to 64 bytes.
    pub name: String,
    /// How long it lasts: `1w` (7 days), `1m` (30), `3m` (90), `6m` (180) or `1y` (365).
    pub lifetime: String,
    /// The user it acts as; only a cluster admin may name someone but
    /// themselves. Absent: the signed-in user.
    #[serde(default)]
    pub owner: Option<String>,
}

impl CreateTokenBody {
    /// The lifetime asked for, or a request error that names the choices.
    pub fn lifetime(&self) -> Result<lotse_client::Lifetime, crate::error::ApiError> {
        use lotse_client::Lifetime;
        match self.lifetime.as_str() {
            "1w" => Ok(Lifetime::Week),
            "1m" => Ok(Lifetime::Month),
            "3m" => Ok(Lifetime::Quarter),
            "6m" => Ok(Lifetime::Half),
            "1y" => Ok(Lifetime::Year),
            other => Err(crate::error::ApiError::BadRequest(format!(
                "The lifetime \"{other}\" is not one of 1w (7 days), 1m (30 days), 3m (90 days), 6m (180 days) or 1y (365 days)."
            ))),
        }
    }
}

/// A token just made. This answer is the only place its text exists: the
/// cluster keeps a hash, so nobody can show the text again.
#[derive(Clone, Serialize, ToSchema)]
pub struct CreatedTokenView {
    /// The token's id, to revoke it by.
    pub id: u64,
    /// The text to give to scripts and tools. Shown once.
    pub text: String,
    /// When it stops being valid, ms since the Unix epoch.
    pub expires_ms: u64,
}

// By hand, so that a log line or a failed assertion never carries the text.
impl std::fmt::Debug for CreatedTokenView {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("CreatedTokenView")
            .field("id", &self.id)
            .field("text", &"<hidden>")
            .field("expires_ms", &self.expires_ms)
            .finish()
    }
}

/// One point of a time series.
#[derive(Debug, Clone, Copy, Serialize, ToSchema)]
pub struct Point {
    /// Unix time, ms.
    pub t: u64,
    /// Value.
    pub v: f64,
}

/// A time series for charts.
#[derive(Debug, Clone, Serialize, ToSchema)]
pub struct Series {
    /// Series name.
    pub name: String,
    /// Unit of `v`.
    pub unit: String,
    /// Points, oldest first.
    pub points: Vec<Point>,
}

/// Error body for every failed request.
#[derive(Debug, Clone, Serialize, ToSchema)]
pub struct ErrorBody {
    /// Machine-readable code, e.g. `NOT_FOUND`.
    pub code: String,
    /// What went wrong and what to do.
    pub message: String,
}

/// One Kafka ACL entry of a tenant (ADR 0156), every field by the
/// lower-case name `lotse mcp` uses too.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize, ToSchema)]
pub struct AclRow {
    /// `topic`, `group`, `cluster`, `transactional_id` or `delegation_token`.
    pub resource_type: String,
    /// The resource's name, a prefix, or `*` for every name of its type;
    /// `kafka-cluster` for the cluster.
    pub resource_name: String,
    /// `literal` (the name itself, or `*`) or `prefixed` (every name that
    /// starts with it).
    pub pattern: String,
    /// `User:<name>`, `User:*` or `Group:<name>`.
    pub principal: String,
    /// The client's address, or `*` for any.
    pub host: String,
    /// `all`, `read`, `write`, `create`, `delete`, `alter`, `describe`,
    /// `cluster_action`, `describe_configs`, `alter_configs`,
    /// `idempotent_write`, `create_tokens` or `describe_tokens`.
    pub operation: String,
    /// `allow` or `deny`.
    pub permission: String,
}

/// A tenant's ACLs: only an admin of the whole tenant or a cluster admin
/// sees them.
#[derive(Debug, Clone, Serialize, ToSchema)]
pub struct AclsView {
    /// The tenant.
    pub tenant: String,
    /// Its entries, in the cluster's order.
    pub acls: Vec<AclRow>,
}

/// One ACL entry of a tenant to add or delete. A delete removes exactly
/// this entry, every field as given.
#[derive(Debug, Clone, Deserialize, ToSchema)]
pub struct AclChange {
    /// The tenant.
    pub tenant: String,
    /// The entry.
    pub acl: AclRow,
}
