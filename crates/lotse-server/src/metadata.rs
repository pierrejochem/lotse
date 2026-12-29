//! The cluster's resources created at runtime, kept in the metadata group.
//!
//! Every admin change is one record (`Metadata`, an internal control batch)
//! applied in log order by every replica of the metadata group, so every
//! node learns the same resources. Ids come from the record's Raft index,
//! which is unique: a resource gets `DYNAMIC_BASE + index`, partition `p` of
//! a stream (or a queue, `p = 0`) the Raft group `DYNAMIC_BASE + index *
//! 4096 + p`. Configured resources use small ids, so the two never collide.
//!
//! Which nodes replicate a new group is chosen by the metadata leader when
//! it proposes the record and stored in it: applying never decides
//! anything that could differ between nodes. A record that names a resource
//! that exists already changes nothing; the leader tells the client by
//! looking at the applied state.
//!
//! Users' SCRAM credentials live here too, so every node can check a login
//! without asking anyone: SHA-512's for every user, and SHA-256's beside it
//! for a password set from cluster version 0.5 (ADR 0157).

use std::collections::{BTreeMap, BTreeSet};

use bytes::{Buf, BufMut, Bytes, BytesMut};
use lotse_auth::acl::{Acl, AclOperation, Acls, PatternType, Permission, ResourceType};
use lotse_auth::roles::{Role, RoleBinding, Subject};
use lotse_auth::scram::{SaltKey, ScramCredential, ScramHash};
use lotse_raft::NodeId;
use lotse_route::{Binding, ExchangeKind};

use crate::wire::GroupId;

/// Ids of resources and groups created at runtime start here.
pub const DYNAMIC_BASE: u64 = 1 << 40;

/// Partitions a created stream may have at most.
pub const MAX_PARTITIONS: u32 = 4096;

/// The resource id of the resource created by the record at `index`.
pub(crate) fn resource_id(index: u64) -> u64 {
    DYNAMIC_BASE + index
}

/// The Raft group of partition `p` of the resource created at `index`.
pub(crate) fn group_id(index: u64, p: u32) -> GroupId {
    DYNAMIC_BASE + index * u64::from(MAX_PARTITIONS) + u64::from(p)
}

/// A change to the cluster's resources.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum Change {
    /// A stream; one voter set per partition.
    CreateStream { name: String, tenant: String, partitions: Vec<Vec<NodeId>>, settings: StreamSettings },
    /// A queue and its voters; an ack timeout of 0 is the default.
    CreateQueue { name: String, tenant: String, voters: Vec<NodeId>, ack_timeout_ms: u64, limits: QueueLimits },
    /// An exchange.
    DeclareExchange { name: String, tenant: String, kind: ExchangeKind },
    /// A binding added to an exchange.
    Bind { exchange_id: u64, binding: Binding },
    /// A binding removed from an exchange.
    Unbind { exchange_id: u64, binding: Binding },
    /// A resource deleted, with its groups.
    Delete { resource_id: u64 },
    /// Tombstones forgotten: every node listed had removed their groups'
    /// files (ADR 0100). The metadata leader proposes it; an id is deleted
    /// for good without one, as ids are never reused.
    ForgetDeleted { resource_ids: Vec<u64> },
    /// Some of a queue's settings set or reset: the ack timeout (0 returns
    /// it to the default) and the limits of ADR 0055 (0 switches them off).
    /// The others stay as they are when this applies, so two changes of
    /// different keys both hold.
    AlterQueue { resource_id: u64, change: QueueChange },
    /// Some of a stream's settings set or reset; the others stay as they
    /// are when this applies, so two changes of different keys both hold.
    AlterStream { resource_id: u64, change: StreamChange },
    /// A user's SCRAM credentials set, or removed with `None`: SHA-512's,
    /// and SHA-256's beside it (ADR 0157; written only from cluster version
    /// 0.5). Setting them replaces both, so a SHA-256 credential of an
    /// earlier password goes when one is set without it.
    SetUser { user: String, credential: Option<ScramCredential>, credential_256: Option<ScramCredential> },
    /// A tenant created.
    /// A tenant is created. `incarnated` (every create since ADR 0069)
    /// gives it the record's index as its incarnation; an older record's
    /// tenant keeps incarnation 0.
    CreateTenant { name: String, incarnated: bool },
    /// An empty tenant deleted, with its role bindings.
    DeleteTenant { name: String },
    /// Role bindings removed, then added.
    SetBindings { add: Vec<RoleBinding>, remove: Vec<RoleBinding> },
    /// A node joins the cluster (ADR 0048). Ids are never used twice.
    AddNode { id: NodeId, peer: String, client: String, zone: String },
    /// A node is to leave: nothing new is placed on it, and its replicas
    /// move to other nodes.
    DrainNode { id: NodeId },
    /// A drained node is gone: nodes drop it, its id stays taken.
    ForgetNode { id: NodeId },
    /// The voters a group is to have; its leader changes the group's Raft
    /// membership until it has them.
    SetVoters { group: GroupId, voters: Vec<NodeId> },
    /// A group's leader reports that the group has these voters (and no
    /// one else) in its Raft membership.
    Settled { group: GroupId, voters: Vec<NodeId> },
    /// An operator pins a group's preferred leader to a node, or unpins it
    /// with `None` (ADR 0065). A pin with `releases` is a Kafka preferred
    /// election's (ADR 0160): the metadata leader removes it with
    /// [`Change::ReleasePin`] once the node leads the group. Such a pin is
    /// written only from cluster version 0.5, as tag 17 with the flag 2;
    /// every other pin, and an unpin, replaces it.
    PinLeader { group: GroupId, node: Option<NodeId>, releases: bool },
    /// Sessions of a user or group authenticated before `before_ms`, and
    /// its tokens issued before it, no longer count (ADR 0070).
    RevokeSessions { subject: Subject, before_ms: u64 },
    /// A client certificate, by issuer and serial, no longer counts
    /// (ADR 0090). `at_ms` is the proposing leader's clock; a revocation
    /// whose certificate ended before it is dropped when this one applies.
    RevokeCertificate { cert: CertKey, not_after_ms: u64, at_ms: u64, reason: String },
    /// Nodes report client certificates they accepted (ADR 0091). `at_ms` is
    /// the proposing leader's clock; entries whose certificate ended long
    /// before it are dropped when this applies.
    RecordCertificates { seen: Vec<(CertKey, SeenCert)>, at_ms: u64 },
    /// A cluster admin asks the CA holder for a client certificate
    /// (ADR 0092). `id` is the SHA-256 of `csr`. `at_ms` is the proposing
    /// leader's clock: requests that lapsed before it are dropped when this
    /// applies.
    RequestCertificate { id: [u8; 32], principal: String, csr: Vec<u8>, requested_by: String, at_ms: u64 },
    /// A user asks for a client certificate in their own name (ADR 0119):
    /// like [`Change::RequestCertificate`] with `principal` as the one who
    /// asked, and it replaces that user's pending request in their own
    /// name, so each user has at most one.
    RequestOwnCertificate { id: [u8; 32], principal: String, csr: Vec<u8>, at_ms: u64 },
    /// The CA holder records the certificate it signed for a request
    /// (ADR 0092); it joins the inventory of [`Change::RecordCertificates`].
    RecordCertificate {
        id: [u8; 32],
        certificate: Vec<u8>,
        cert: CertKey,
        not_before_ms: u64,
        not_after_ms: u64,
        at_ms: u64,
    },
    /// New partitions for a runtime stream, one voter set each, numbered on
    /// from its last (ADR 0074).
    AddPartitions { resource_id: u64, partitions: Vec<Vec<NodeId>> },
    /// A runtime stream's or queue's `replication.factor` (ADR 0115): the
    /// planner moves each of its partitions to that many voters, and the
    /// partitions an operator placed are released. 0 removes the setting:
    /// partitions keep the voters they have.
    SetReplication { resource_id: u64, replication: u32 },
    /// A runtime stream's or queue's own segment age, `segment.ms`
    /// (ADR 0146), in ms; 0 returns it to the node's default. Written only
    /// from cluster version 0.2.
    SetSegmentMs { resource_id: u64, ms: u64 },
    /// Sets (`Some`) or removes (`None`) a storage limit of a tenant
    /// (`prefix` empty) or of its resources whose names start with
    /// `prefix` (ADR 0147). A changed limit keeps whether it is full until
    /// the next count. Written only from cluster version 0.2.
    SetQuota { tenant: String, prefix: String, bytes: Option<u64>, by_cluster_admin: bool },
    /// The metadata leader's count found a limit full, or below 95 % of it
    /// again (ADR 0147). Does nothing for a limit that no longer exists.
    QuotaFull { tenant: String, prefix: String, full: bool },
    /// Sets a byte rate of a tenant (`subject` `None`) or of one user's or
    /// IdP group's traffic in it (ADR 0148), both directions at once; both
    /// `None` removes it. Written only from cluster version 0.3.
    SetRate {
        tenant: String,
        subject: Option<Subject>,
        in_bps: Option<u64>,
        out_bps: Option<u64>,
        by_cluster_admin: bool,
    },
    /// Sets (`Some`) or removes (`None`) the open-connection limit of a user
    /// or IdP group, or the default (`subject` `None`) for every principal,
    /// on each node (ADR 0148). Written only from cluster version 0.3.
    SetConnectionLimit { subject: Option<Subject>, max: Option<u32> },
    /// An operator places a runtime group on these voters (ADR 0115), like
    /// [`Change::SetVoters`], and the spreading of replicas leaves it there.
    /// No voters releases it.
    Reassign { group: GroupId, voters: Vec<NodeId> },
    /// A node's disk went below its free space limit, or back above it
    /// (ADR 0122). The metadata leader proposes it from what each node's
    /// `DescribeMetrics` says; while a group has a voter here, its leader
    /// takes no new data.
    DiskLow { node: NodeId, low: bool },
    /// A node's release and the cluster versions it supports (ADR 0127).
    /// `cluster_default` is the version the metadata leader found for a
    /// cluster that has none yet, once every node has reported: the lowest
    /// of their newest versions.
    ReportVersion { node: NodeId, release: String, oldest: u32, newest: u32, cluster_default: Option<u32> },
    /// A node takes the cluster's restart turn (ADR 0127), if no other node
    /// holds it and turns are not paused. A node that holds it already
    /// keeps the instance that took it, so that the restarted process, not
    /// the one that asked, gives it back. `at_ms` is the leader's clock.
    ClaimTurn { node: NodeId, instance: u64, at_ms: u64 },
    /// A node gives the restart turn back, or an admin gives it back for
    /// the node (ADR 0127).
    ReleaseTurn { node: NodeId },
    /// A cluster admin raises the cluster version (ADR 0127); it never goes
    /// down.
    SetClusterVersion { version: u32 },
    /// A cluster admin pauses restart turns, or resumes them (ADR 0127).
    HoldTurns { held: bool },
    /// The metadata leader renewed a client certificate with the renewal CA
    /// (ADR 0123). A certificate an intermediate issued works only while it
    /// is recorded here; a renewal of the same certificate replaces an
    /// earlier one, which stops working. `at_ms` is the leader's clock:
    /// renewed certificates that expired before it are dropped.
    RenewCertificate {
        cert: CertKey,
        principal: String,
        not_before_ms: u64,
        not_after_ms: u64,
        renews: CertKey,
        at_ms: u64,
    },
    /// An access token was created (ADR 0133). Only the SHA-256 hash of its
    /// secret is kept. `id` is 0 in the proposal and becomes the index the
    /// change applies at, so every replica derives the same one; tokens
    /// that expired before `created_at_ms` are dropped. Proposed only once
    /// the cluster version allows it.
    ///
    /// A Kafka delegation token (ADR 0159) carries its SCRAM credentials in
    /// `scram` and its own `id`, which the node that drew the secret chose
    /// (at least 2^63): it is kept under that id, and is without effect if
    /// a token holds the id already. Written as tag 50, only from cluster
    /// version 0.5.
    CreateToken {
        id: u64,
        name: String,
        owner: String,
        hash: [u8; 32],
        created_at_ms: u64,
        expires_at_ms: u64,
        created_by: String,
        scram: Option<Box<TokenScram>>,
    },
    /// An access token was revoked; one that is not there stays absent.
    RevokeToken { id: u64 },
    /// A change and who made it, with what it touched as it was, and its
    /// tenant and the name it concerns while that still exists (ADR 0149):
    /// applied as the change; written only from cluster version 0.4. Never
    /// nested.
    Attributed { by: crate::audit::Actor, before: String, tenant: String, resource: String, change: Box<Change> },
    /// The metadata leader's pump copied every change up to `index` into
    /// the audit log; the log is trimmed only below it (ADR 0149).
    AuditCopied { index: u64 },
    /// A stream created as [`Change::CreateStream`] creates it, with its
    /// own segment age (`segment.ms`, 0 for the node's) and the Kafka topic
    /// configs Lotse stores and reports but has no setting for (ADR 0150,
    /// [`crate::kafka_configs`]): one record, so a stream never exists
    /// without what it was created with. Written only from cluster version
    /// 0.5.
    CreateTopic {
        name: String,
        tenant: String,
        partitions: Vec<Vec<NodeId>>,
        settings: StreamSettings,
        segment_ms: u64,
        kafka_configs: BTreeMap<String, String>,
    },
    /// A runtime stream's settings as [`Change::AlterStream`] changes them,
    /// its segment age (`Some(0)` returns it to the node's) and its stored
    /// Kafka topic configs (`None` removes one; those not named stay),
    /// together in one record (ADR 0150). Does nothing for a stream that is
    /// gone. Written only from cluster version 0.5.
    AlterTopic {
        resource_id: u64,
        change: StreamChange,
        segment_ms: Option<u64>,
        kafka_configs: BTreeMap<String, Option<String>>,
    },
    /// Kafka ACLs added to a tenant (ADR 0156); an entry already there
    /// stays as it is. Does nothing in a deleted tenant, nor when the
    /// tenant would hold more than [`MAX_ACLS_PER_TENANT`]. Written only
    /// from cluster version 0.5.
    AddAcls { tenant: String, acls: Vec<Acl> },
    /// Kafka ACLs removed from a tenant (ADR 0156); one not there is
    /// skipped. Written only from cluster version 0.5.
    RemoveAcls { tenant: String, acls: Vec<Acl> },
    /// One of a user's SCRAM credentials set, or removed with `None`, the
    /// other kept as it is when this applies (ADR 0157), as Kafka's
    /// `AlterUserScramCredentials` changes one mechanism. SCRAM-SHA-256's
    /// is held only beside SCRAM-SHA-512's: setting it for a user without
    /// one, or removing SCRAM-SHA-512's while it stays, does nothing (the
    /// metadata leader refuses both before it writes, so only a change
    /// that came between its check and this does); removing the last one
    /// removes the user, as `SetUser` with `None` does. Written only from
    /// cluster version 0.5.
    AlterScram { user: String, hash: ScramHash, credential: Option<ScramCredential> },
    /// The byte rate of a tenant or of a user or IdP group in it in the
    /// directions named (1 in, 2 out, 3 both), set from `in_bps` and
    /// `out_bps` or removed when absent, the other kept as it is when this
    /// applies (ADR 0158), as Kafka's `AlterClientQuotas` changes one quota
    /// key; no direction left removes the rate. Does nothing for a deleted
    /// tenant, for a rate a cluster admin set when this was not written by
    /// one, or for a new subject over a tenant's cap (the metadata leader
    /// refuses each before it writes, so only a change that came between
    /// its check and this does). Written only from cluster version 0.5.
    AlterRate {
        tenant: String,
        subject: Option<Subject>,
        directions: u8,
        in_bps: Option<u64>,
        out_bps: Option<u64>,
        by_cluster_admin: bool,
    },
    /// Removes `group`'s pin if it is still the releasing pin of a Kafka
    /// preferred election on `node` (ADR 0160): the metadata leader saw
    /// `node` lead the group. Any other pin stays. Written only from cluster
    /// version 0.5, as tag 52.
    ReleasePin { group: GroupId, node: NodeId },
    /// The key SCRAM's made-up salts are keyed under (ADR 0163), drawn by
    /// the metadata leader once the cluster version allows it. The first
    /// one applied stays: a second, from a leader that drew before it
    /// applied the first, does nothing, so every node holds the same key.
    /// Written only from cluster version 0.5, as tag 51.
    ScramSaltKey { key: SaltKey },
    /// Kafka group configs of `group` in `tenant` set (`Some`) or removed
    /// (`None`); those not named stay (Kafka's group configs,
    /// [`crate::kafka_configs::group`]). Checked when proposed
    /// ([`crate::kafka_configs::group::alter_change`]); applied as written.
    /// Does nothing in a deleted tenant, nor for a group new to the
    /// tenant's configs while it holds [`MAX_CONFIGURED_GROUPS_PER_TENANT`].
    /// Written only from cluster version 0.5, as tag 53.
    AlterGroupConfig { tenant: String, group: String, configs: BTreeMap<String, Option<String>> },
    /// The metadata leader creates `tenant`'s offsets stream (ADR 0169), from cluster version 0.5: a compacted
    /// stream under [`crate::offsets_topic::stream_name`] that no client writes, changes or deletes.
    CreateOffsetsStream { tenant: String, partitions: Vec<Vec<NodeId>> },
}

/// Which runtime resources a node knows to be deleted: those with a
/// tombstone, and those created at or before the metadata index it has
/// applied that are not there any more, whose tombstone may be forgotten
/// (ADR 0100). An id newer than that may be one this node has not heard of
/// yet.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(crate) struct Deleted {
    pub(crate) tombstones: BTreeSet<u64>,
    pub(crate) live: BTreeSet<u64>,
    pub(crate) applied: u64,
}

impl Deleted {
    /// Nothing deleted, nothing known.
    #[cfg(test)]
    pub(crate) const NONE: Deleted = Deleted { tombstones: BTreeSet::new(), live: BTreeSet::new(), applied: 0 };

    /// What `state`, applied through `applied`, says.
    pub(crate) fn of(state: &MetadataState, applied: u64) -> Self {
        let live = state.streams.keys().chain(state.queues.keys()).chain(state.exchanges.keys()).copied().collect();
        Deleted { tombstones: state.deleted.keys().copied().collect(), live, applied }
    }

    /// Whether `id` is a deleted resource.
    pub(crate) fn contains(&self, id: &u64) -> bool {
        let id = *id;
        self.tombstones.contains(&id)
            || (id >= DYNAMIC_BASE && id - DYNAMIC_BASE <= self.applied && !self.live.contains(&id))
    }
}

/// A deleted resource, until every node has removed its groups' files.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Tombstone {
    /// How many groups it had.
    pub(crate) groups: u32,
    /// The index of the record that deleted it; 0 for a tombstone from a
    /// snapshot that did not record it.
    pub(crate) at: u64,
}

/// A node added at runtime: where nodes and clients reach it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct NodeMeta {
    pub(crate) peer: String,
    pub(crate) client: String,
    /// Its zone; empty for none (ADR 0104).
    pub(crate) zone: String,
}

/// A stream's own settings; `None` is the node configuration's default,
/// `Some(-1)` no limit (ADR 0046).
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(crate) struct StreamSettings {
    /// `retention.ms`.
    pub(crate) retention_ms: Option<i64>,
    /// `retention.bytes`, per partition.
    pub(crate) retention_bytes: Option<i64>,
    /// `cleanup.policy`; `None` is [`Cleanup::Delete`] (ADR 0067).
    pub(crate) cleanup: Option<Cleanup>,
    /// `delete.retention.ms`: how long compaction keeps tombstones; `None`
    /// is [`DEFAULT_DELETE_RETENTION_MS`], -1 forever.
    pub(crate) delete_retention_ms: Option<i64>,
}

/// What a stream does with old data (ADR 0067).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Cleanup {
    /// Deletes by age and size.
    Delete,
    /// Keeps the newest record of each key, and deletes nothing by age or
    /// size.
    Compact,
    /// Both.
    CompactDelete,
}

impl Cleanup {
    /// The setting's value.
    pub(crate) fn name(self) -> &'static str {
        match self {
            Cleanup::Delete => "delete",
            Cleanup::Compact => "compact",
            Cleanup::CompactDelete => "compact,delete",
        }
    }

    /// The policy a setting's value names; the order of a pair does not
    /// matter.
    pub(crate) fn parse(v: &str) -> Option<Cleanup> {
        let mut parts: Vec<&str> = v.split(',').map(str::trim).collect();
        parts.sort_unstable();
        match parts[..] {
            ["delete"] => Some(Cleanup::Delete),
            ["compact"] => Some(Cleanup::Compact),
            ["compact", "delete"] => Some(Cleanup::CompactDelete),
            _ => None,
        }
    }

    fn code(self) -> i64 {
        match self {
            Cleanup::Delete => 0,
            Cleanup::Compact => 1,
            Cleanup::CompactDelete => 2,
        }
    }

    fn from_code(c: i64) -> Result<Cleanup, String> {
        match c {
            0 => Ok(Cleanup::Delete),
            1 => Ok(Cleanup::Compact),
            2 => Ok(Cleanup::CompactDelete),
            _ => Err(format!("unknown cleanup policy {c}")),
        }
    }
}

/// How long compaction keeps a tombstone unless a stream says otherwise:
/// a day, as in Kafka.
pub(crate) const DEFAULT_DELETE_RETENTION_MS: i64 = 86_400_000;

/// What an `AlterStream` does to each setting: `None` leaves it,
/// `Some(None)` returns it to the default, `Some(Some(v))` sets it.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(crate) struct StreamChange {
    /// `retention.ms`.
    pub(crate) retention_ms: Option<Option<i64>>,
    /// `retention.bytes`.
    pub(crate) retention_bytes: Option<Option<i64>>,
    /// `cleanup.policy`.
    pub(crate) cleanup: Option<Option<Cleanup>>,
    /// `delete.retention.ms`.
    pub(crate) delete_retention_ms: Option<Option<i64>>,
}

impl StreamChange {
    /// `s` with this change.
    pub(crate) fn applied_to(&self, mut s: StreamSettings) -> StreamSettings {
        self.apply(&mut s);
        s
    }

    fn apply(&self, s: &mut StreamSettings) {
        if let Some(v) = self.retention_ms {
            s.retention_ms = v;
        }
        if let Some(v) = self.retention_bytes {
            s.retention_bytes = v;
        }
        if let Some(v) = self.cleanup {
            s.cleanup = v;
        }
        if let Some(v) = self.delete_retention_ms {
            s.delete_retention_ms = v;
        }
    }

    /// Whether it touches a setting that came with compaction; records
    /// without one stay readable by nodes from before it.
    fn has_compaction(&self) -> bool {
        self.cleanup.is_some() || self.delete_retention_ms.is_some()
    }
}

impl StreamSettings {
    /// What a partition may delete, with `defaults` where unset.
    pub(crate) fn retention(&self, defaults: crate::RetentionConfig) -> crate::Retention {
        let pick = |own: Option<i64>, default: Option<u64>| match own {
            None => default,
            Some(v) if v < 0 => None,
            Some(v) => Some(v as u64),
        };
        let cleanup = self.cleanup.unwrap_or(Cleanup::Delete);
        let deletes = cleanup != Cleanup::Compact;
        let compact = (cleanup != Cleanup::Delete).then(|| {
            let ms = self.delete_retention_ms.unwrap_or(DEFAULT_DELETE_RETENTION_MS);
            u64::try_from(ms).unwrap_or(u64::MAX)
        });
        crate::Retention::Stream {
            ms: pick(self.retention_ms, defaults.ms).filter(|_| deletes),
            bytes: pick(self.retention_bytes, defaults.bytes).filter(|_| deletes),
            compact,
        }
    }

    /// Whether a setting that came with compaction is set.
    fn has_compaction(&self) -> bool {
        self.cleanup.is_some() || self.delete_retention_ms.is_some()
    }
}

/// A stream created at runtime.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct DynStream {
    pub(crate) name: String,
    pub(crate) tenant: String,
    pub(crate) resource_id: u64,
    /// Per partition: its group and voters.
    pub(crate) partitions: Vec<(GroupId, Vec<NodeId>)>,
    pub(crate) settings: StreamSettings,
}

/// What a queue does with a message it will not deliver (again) (ADR 0055);
/// 0 switches each off.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(crate) struct QueueLimits {
    /// `max.deliveries`.
    pub(crate) max_deliveries: u32,
    /// `message.ttl.ms`.
    pub(crate) message_ttl_ms: u64,
    /// `dead.letter.queue`: the resource id of a queue of the same tenant.
    pub(crate) dead_letter: u64,
    /// `single.active.consumer` (ADR 0076).
    pub(crate) single_active: bool,
    /// `priority.levels` (ADR 0078): 2 to 10; 0 for one level, none.
    pub(crate) priority_levels: u8,
    /// `resume.window.ms` (ADR 0109); 0 for the default.
    pub(crate) resume_window_ms: u64,
    /// `max.length`, `max.length.bytes` and `overflow` (ADR 0118).
    pub(crate) length: lotse_queue::LengthLimit,
}

/// What an `AlterQueue` does: each field is left (`None`) or set, 0
/// returning it to its default or off.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(crate) struct QueueChange {
    pub(crate) ack_timeout_ms: Option<u64>,
    pub(crate) max_deliveries: Option<u32>,
    pub(crate) message_ttl_ms: Option<u64>,
    pub(crate) dead_letter: Option<u64>,
    pub(crate) single_active: Option<bool>,
    /// 0 for one level.
    pub(crate) priority_levels: Option<u8>,
    /// 0 for the default.
    pub(crate) resume_window_ms: Option<u64>,
    /// 0 for no limit (ADR 0118).
    pub(crate) max_length: Option<u64>,
    /// 0 for no limit.
    pub(crate) max_length_bytes: Option<u64>,
    pub(crate) overflow: Option<lotse_queue::Overflow>,
}

impl QueueChange {
    /// Whether it changes the length limit (ADR 0118).
    fn changes_length(&self) -> bool {
        self.max_length.is_some() || self.max_length_bytes.is_some() || self.overflow.is_some()
    }

    /// Whether the queue is as this change would leave it.
    pub(crate) fn holds_in(&self, q: &DynQueue) -> bool {
        self.ack_timeout_ms.is_none_or(|v| q.ack_timeout_ms == v) && self.applied_to(q.limits) == q.limits
    }

    /// Whether the change, decided and applied, was refused rather than
    /// applied and perhaps replaced since. Only a dead-letter queue can make
    /// `apply` refuse; any other change always applies, so a queue that no
    /// longer shows it was overwritten by a later change, which is no error.
    pub(crate) fn refused_in(&self, q: &DynQueue) -> bool {
        self.dead_letter.is_some() && !self.holds_in(q)
    }

    /// `l` with this change.
    pub(crate) fn applied_to(&self, mut l: QueueLimits) -> QueueLimits {
        l.max_deliveries = self.max_deliveries.unwrap_or(l.max_deliveries);
        l.message_ttl_ms = self.message_ttl_ms.unwrap_or(l.message_ttl_ms);
        l.dead_letter = self.dead_letter.unwrap_or(l.dead_letter);
        l.single_active = self.single_active.unwrap_or(l.single_active);
        l.priority_levels = self.priority_levels.unwrap_or(l.priority_levels);
        l.resume_window_ms = self.resume_window_ms.unwrap_or(l.resume_window_ms);
        l.length.max_messages = self.max_length.unwrap_or(l.length.max_messages);
        l.length.max_bytes = self.max_length_bytes.unwrap_or(l.length.max_bytes);
        l.length.overflow = self.overflow.unwrap_or(l.length.overflow);
        l
    }
}

/// A queue created at runtime.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct DynQueue {
    pub(crate) name: String,
    pub(crate) tenant: String,
    pub(crate) resource_id: u64,
    pub(crate) group: GroupId,
    pub(crate) voters: Vec<NodeId>,
    /// 0: the default.
    pub(crate) ack_timeout_ms: u64,
    pub(crate) limits: QueueLimits,
}

/// An exchange created at runtime.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct DynExchange {
    pub(crate) name: String,
    pub(crate) tenant: String,
    pub(crate) resource_id: u64,
    pub(crate) kind: ExchangeKind,
}

/// See the module docs.
/// One storage limit (ADR 0147).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Quota {
    /// The limit, bytes, every voter replica counted.
    pub(crate) bytes: u64,
    /// A cluster admin set it: only a cluster admin changes it.
    pub(crate) by_cluster_admin: bool,
    /// The last count found it full: new data under it is refused.
    pub(crate) full: bool,
}

/// The most prefix limits a tenant holds (ADR 0147).
pub(crate) const MAX_PREFIX_QUOTAS: usize = 100;

/// A byte rate (ADR 0148): bytes per second on each node, in and out.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Rate {
    /// Produced and published bytes per second, if limited.
    pub(crate) in_bps: Option<u64>,
    /// Fetched and delivered bytes per second, if limited.
    pub(crate) out_bps: Option<u64>,
    /// A cluster admin set it: only a cluster admin changes it.
    pub(crate) by_cluster_admin: bool,
}

/// The most rates of users and IdP groups a tenant holds (ADR 0148).
pub(crate) const MAX_SUBJECT_RATES: usize = 1_000;

/// The most open-connection limits the cluster holds, the default
/// included (ADR 0148).
pub(crate) const MAX_CONNECTION_LIMITS: usize = 10_000;

/// The most Kafka ACLs a tenant holds (ADR 0156).
pub(crate) const MAX_ACLS_PER_TENANT: usize = 10_000;

/// The most groups of one tenant that hold Kafka group configs, so that the
/// metadata state, which every snapshot holds whole, stays bounded.
pub(crate) const MAX_CONFIGURED_GROUPS_PER_TENANT: usize = 10_000;

/// A group's configs where it has none.
static NO_GROUP_CONFIGS: crate::kafka_configs::group::GroupConfigs = BTreeMap::new();

/// What [`MetadataState::acls_of`] gives for a tenant without ACLs.
const NO_ACLS: &Acls = &Acls { acls: BTreeSet::new() };

/// A runtime user's SCRAM credentials (ADR 0157).
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct UserCredentials {
    /// SCRAM-SHA-512's: every user has it.
    pub(crate) sha512: ScramCredential,
    /// SCRAM-SHA-256's, for Kafka clients: only for a password set from
    /// cluster version 0.5.
    pub(crate) sha256: Option<ScramCredential>,
}

impl UserCredentials {
    /// The credential for the mechanism built on `hash`, if the user has one.
    pub(crate) fn get(&self, hash: ScramHash) -> Option<&ScramCredential> {
        match hash {
            ScramHash::Sha512 => Some(&self.sha512),
            ScramHash::Sha256 => self.sha256.as_ref(),
        }
    }
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(crate) struct MetadataState {
    pub(crate) streams: BTreeMap<u64, DynStream>,
    pub(crate) queues: BTreeMap<u64, DynQueue>,
    pub(crate) exchanges: BTreeMap<u64, DynExchange>,
    /// Bindings added at runtime, per exchange (configured ones included).
    pub(crate) bindings: BTreeMap<u64, Vec<Binding>>,
    /// Tombstones: deleted resources whose groups' files some node may
    /// still hold (ADR 0035, ADR 0100).
    pub(crate) deleted: BTreeMap<u64, Tombstone>,
    /// Users with a SCRAM credential, set at runtime.
    pub(crate) users: BTreeMap<String, UserCredentials>,
    /// Tenants created at runtime.
    pub(crate) tenants: BTreeSet<String>,
    /// Role bindings made at runtime.
    pub(crate) bindings_of_roles: BTreeSet<RoleBinding>,
    /// Tenants deleted at runtime and not created again: nothing may be
    /// created in them, even by a create proposed before the delete.
    pub(crate) deleted_tenants: BTreeSet<String>,
    /// Each runtime tenant's incarnation, live or deleted, where it is not
    /// 0: the index of the record that created it (ADR 0069). Transactional
    /// and group ids are keyed by it, so a tenant created again under a
    /// name starts without the ids of the one deleted before.
    pub(crate) incarnations: BTreeMap<String, u64>,
    /// Revoked sessions (ADR 0070): for a user or group, the time in ms
    /// since the Unix epoch before which its sessions and tokens no longer
    /// count. Only ever raised.
    pub(crate) revocations: BTreeMap<Subject, u64>,
    /// Revoked client certificates (ADR 0090), until they expire.
    pub(crate) revoked_certs: BTreeMap<CertKey, RevokedCert>,
    /// The client certificates nodes accepted (ADR 0091), until they have
    /// been expired for [`CERT_KEEP_MS`].
    pub(crate) certs: BTreeMap<CertKey, SeenCert>,
    /// Requests for client certificates (ADR 0092), by the SHA-256 of their
    /// signing request: unsigned ones for [`REQUEST_TTL_MS`], signed ones
    /// for [`SIGNED_KEEP_MS`] after signing.
    pub(crate) cert_requests: BTreeMap<[u8; 32], CertRequest>,
    /// Nodes added at runtime; those from the configuration are not here.
    pub(crate) nodes: BTreeMap<NodeId, NodeMeta>,
    /// Nodes being drained.
    pub(crate) draining: BTreeSet<NodeId>,
    /// Nodes that left; their ids are never used again.
    pub(crate) gone: BTreeSet<NodeId>,
    /// Voters set at runtime for groups from the configuration (the
    /// metadata and coordinator groups); a runtime group's voters live
    /// with its resource.
    pub(crate) targets: BTreeMap<GroupId, Vec<NodeId>>,
    /// The voters each group's leader last reported in place.
    pub(crate) settled: BTreeMap<GroupId, Vec<NodeId>>,
    /// Nodes that were voters of a group and were moved off it: while such
    /// a move is under way, a drained node is not forgotten.
    pub(crate) left: BTreeMap<GroupId, BTreeSet<NodeId>>,
    /// For each group, the nodes that were no voters when a decision was
    /// reported in place, with that decision's tag (ADR 0108). A replica on
    /// such a node whose membership is no newer holds a log from before it
    /// left: placed there again, it starts over instead of going on from it.
    pub(crate) moved_off: BTreeMap<GroupId, BTreeMap<NodeId, u64>>,
    /// A group's voters before its first change at runtime: what a new
    /// replica of it starts from, as every replica of the group did. A
    /// replica placed later starts outside the group and learns who the
    /// members are from the group's log.
    pub(crate) initial: BTreeMap<GroupId, Vec<NodeId>>,
    /// The metadata index of each group's last `SetVoters`: the tag its
    /// leader puts on the Raft membership that carries it out, so that a
    /// leader whose view of the metadata group lags never undoes a newer
    /// change (ADR 0048).
    pub(crate) target_at: BTreeMap<GroupId, u64>,
    /// Groups whose preferred leader an operator chose (ADR 0065); it
    /// counts only while the node is one of the group's voters.
    pub(crate) pins: BTreeMap<GroupId, NodeId>,
    /// The pins of [`MetadataState::pins`] that a Kafka preferred election
    /// set and that go once their node leads (ADR 0160); every other pin
    /// stays until an operator removes it.
    pub(crate) releasing_pins: BTreeSet<GroupId>,
    /// Runtime resources' `replication.factor`, where one is set
    /// (ADR 0115).
    pub(crate) replication: BTreeMap<u64, u32>,
    /// Runtime resources' own segment age, `segment.ms` (ADR 0146), where
    /// one is set; the rest close their segments at the node's default.
    pub(crate) segment_ms: BTreeMap<u64, u64>,
    /// Storage limits (ADR 0147), by tenant and name prefix; the empty
    /// prefix is the tenant's own limit.
    pub(crate) quotas: BTreeMap<(String, String), Quota>,
    /// Byte rates (ADR 0148), by tenant and subject; no subject is the
    /// tenant's own rate.
    pub(crate) rates: BTreeMap<(String, Option<Subject>), Rate>,
    /// Open-connection limits on each node (ADR 0148), by subject; no
    /// subject is the default for every principal.
    pub(crate) connection_limits: BTreeMap<Option<Subject>, u32>,
    /// Every change up to this index is in the audit log (ADR 0149).
    pub(crate) audit_copied: u64,
    /// Runtime streams' stored Kafka topic configs (ADR 0150), where one is
    /// set: name to value.
    pub(crate) kafka_configs: BTreeMap<u64, BTreeMap<String, String>>,
    /// Kafka ACLs (ADR 0156), by tenant; a tenant without any has no entry.
    pub(crate) acls: BTreeMap<String, Acls>,
    /// Kafka group configs, by tenant and group id: the keys set, name to
    /// value; a group without any has no entry. They go with their tenant.
    pub(crate) group_configs: BTreeMap<(String, String), crate::kafka_configs::group::GroupConfigs>,
    /// The streams the broker made as tenants' offsets topics (ADR 0169); they go with their tenant.
    pub(crate) offsets_streams: BTreeSet<u64>,
    /// The index of the `AuditCopied` record that said so: itself nothing
    /// the audit log waits for.
    pub(crate) audit_copied_at: u64,
    /// Groups an operator placed (ADR 0115): rebalancing and the
    /// replication factor leave them alone; a drain still moves them.
    pub(crate) placed: BTreeSet<GroupId>,
    /// Nodes whose disk is below their free space limit (ADR 0122).
    pub(crate) disk_low: BTreeSet<NodeId>,
    /// Certificates the renewal CA issued, until they expire (ADR 0123).
    pub(crate) renewed: BTreeMap<CertKey, RenewedCert>,
    /// Access tokens by id, which is the index of the change that created
    /// them (ADR 0133); never a secret, only its hash.
    pub(crate) tokens: BTreeMap<u64, StoredToken>,
    /// The cluster version in force (ADR 0127); `None` until every node has
    /// reported its versions.
    pub(crate) cluster_version: Option<u32>,
    /// Each node's release and supported cluster versions, as it reported
    /// them (ADR 0127).
    pub(crate) versions: BTreeMap<NodeId, NodeVersion>,
    /// The node holding the restart turn (ADR 0127).
    pub(crate) turn: Option<Turn>,
    /// Whether restart turns are paused (ADR 0127).
    pub(crate) turns_held: bool,
    /// The key SCRAM's made-up salts are keyed under (ADR 0163); `None`
    /// until the metadata leader drew it, which it does once the cluster
    /// version is at least 0.5. Never shown to anyone.
    pub(crate) scram_salt_key: Option<SaltKey>,
}

/// An access token as the state keeps it (ADR 0133): the SHA-256 hash of
/// its secret, never the secret.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct StoredToken {
    pub(crate) name: String,
    /// The user the token acts as.
    pub(crate) owner: String,
    pub(crate) hash: [u8; 32],
    pub(crate) created_at_ms: u64,
    pub(crate) expires_at_ms: u64,
    /// Who asked for it: the owner, or a cluster admin for them.
    pub(crate) created_by: String,
    /// A Kafka delegation token's SCRAM credentials (ADR 0159); `None` for
    /// a token made natively, which signs in natively only.
    pub(crate) scram: Option<Box<TokenScram>>,
}

/// A Kafka delegation token's SCRAM credentials (ADR 0159), derived from
/// its text with a random salt each: neither is the secret, and neither
/// signs anyone in without it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct TokenScram {
    pub(crate) sha256: ScramCredential,
    pub(crate) sha512: ScramCredential,
}

impl TokenScram {
    /// The credential for the mechanism built on `hash`.
    pub(crate) fn get(&self, hash: ScramHash) -> &ScramCredential {
        match hash {
            ScramHash::Sha256 => &self.sha256,
            ScramHash::Sha512 => &self.sha512,
        }
    }
}

/// The lowest id of a Kafka delegation token (ADR 0159): the node that
/// draws its secret draws its id at or above it, where no record's index
/// reaches.
pub(crate) const KAFKA_TOKEN_IDS: u64 = 1 << 63;

/// A node's release and the cluster versions it runs with (ADR 0127).
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct NodeVersion {
    pub(crate) release: String,
    pub(crate) oldest: u32,
    pub(crate) newest: u32,
}

/// The cluster's restart turn (ADR 0127).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Turn {
    pub(crate) node: NodeId,
    /// The instance of the node's process that took it.
    pub(crate) instance: u64,
    /// When, by the metadata leader's clock.
    pub(crate) since_ms: u64,
}

const VERSION: u8 = 4;

impl MetadataState {
    /// The last metadata index the audit log holds (ADR 0149).
    pub(crate) fn audit_copied(&self) -> u64 {
        self.audit_copied
    }

    /// Records applied up to `applied` that the audit log still waits for:
    /// those after the copied index, but for the record of the copy itself.
    pub(crate) fn audit_lag(&self, applied: u64) -> u64 {
        let own = u64::from(self.audit_copied_at > self.audit_copied && self.audit_copied_at <= applied);
        applied.saturating_sub(self.audit_copied).saturating_sub(own)
    }

    /// Removes the runtime resource `resource_id` at `index`, leaving a tombstone.
    fn delete_resource(&mut self, index: u64, resource_id: u64) {
        // A queue that another names as its dead-letter queue stays:
        // what it receives would have nowhere to go.
        if self.is_dead_letter_of_any(resource_id).is_some() {
            return;
        }
        self.replication.remove(&resource_id);
        self.segment_ms.remove(&resource_id);
        self.kafka_configs.remove(&resource_id);
        self.offsets_streams.remove(&resource_id);
        let groups = if let Some(s) = self.streams.remove(&resource_id) {
            for (g, _) in &s.partitions {
                self.pins.remove(g);
                self.placed.remove(g);
            }
            s.partitions.len() as u32
        } else if let Some(q) = self.queues.remove(&resource_id) {
            for list in self.bindings.values_mut() {
                list.retain(|b| b.queue_id != resource_id);
            }
            self.pins.remove(&q.group);
            self.placed.remove(&q.group);
            1
        } else if self.exchanges.remove(&resource_id).is_some() {
            0
        } else {
            // Unknown or deleted already: nothing to do.
            return;
        };
        self.bindings.remove(&resource_id);
        self.deleted.insert(resource_id, Tombstone { groups, at: index });
    }

    /// Creates a stream from a create record at `index`, unless its name is
    /// taken or its tenant gone; whether it did.
    fn create_stream(
        &mut self,
        index: u64,
        name: String,
        tenant: String,
        partitions: Vec<Vec<NodeId>>,
        settings: StreamSettings,
    ) -> bool {
        if self.id_of(&name).is_some() || !self.tenant_open(&tenant) {
            return false;
        }
        let id = resource_id(index);
        let partitions =
            partitions.into_iter().enumerate().map(|(p, voters)| (group_id(index, p as u32), voters)).collect();
        self.streams.insert(id, DynStream { name, tenant, resource_id: id, partitions, settings });
        true
    }

    /// `user`'s runtime credential for the SCRAM mechanism built on `hash`:
    /// none for a user without one, as one whose password was set before
    /// cluster version 0.5 has none for SHA-256 (ADR 0157). Sessions read
    /// the node's copy of the users instead (`Auth::credential`, which
    /// SASL PLAIN uses too), as they run outside the main loop.
    #[cfg(test)]
    pub(crate) fn user_credential(&self, user: &str, hash: ScramHash) -> Option<&ScramCredential> {
        self.users.get(user)?.get(hash)
    }

    /// Removes a runtime user's credentials, and the tokens that act as them.
    fn remove_user(&mut self, user: &str) {
        self.users.remove(user);
        // A token acts as its owner; without the user it must not outlive
        // them.
        self.tokens.retain(|_, t| t.owner != user);
    }

    /// `tenant`'s Kafka ACLs (ADR 0156): none for a tenant without any, or
    /// one that does not exist.
    pub(crate) fn acls_of(&self, tenant: &str) -> &Acls {
        self.acls.get(tenant).unwrap_or(NO_ACLS)
    }

    /// The Kafka group configs set for `group` in `tenant`: none for a group
    /// without any, or a tenant that does not exist.
    pub(crate) fn group_config(&self, tenant: &str, group: &str) -> &crate::kafka_configs::group::GroupConfigs {
        self.group_configs.get(&(tenant.to_string(), group.to_string())).unwrap_or(&NO_GROUP_CONFIGS)
    }

    /// How many groups of `tenant` hold Kafka group configs.
    pub(crate) fn configured_groups_in(&self, tenant: &str) -> usize {
        self.configured_groups(tenant).count()
    }

    /// The ids of `tenant`'s groups that hold Kafka group configs, in order:
    /// what Kafka's `ListConfigResources` lists for resource type `GROUP`.
    pub(crate) fn configured_groups<'a>(&'a self, tenant: &'a str) -> impl Iterator<Item = &'a str> + 'a {
        let from = (tenant.to_string(), String::new());
        self.group_configs.range(from..).take_while(move |((t, _), _)| t == tenant).map(|((_, g), _)| g.as_str())
    }

    /// Whether a format introduced by cluster version `since` may be
    /// written (ADR 0127): only once the cluster version in force is at
    /// least that, so it is not before every node has reported.
    pub(crate) fn writes(&self, since: u32) -> bool {
        self.cluster_version.is_some_and(|v| v >= since)
    }

    /// Whether a renewal of `renews` may be signed at `now_ms`: it replaces
    /// an earlier one, or fewer than [`MAX_RENEWED`] renewed certificates
    /// are still valid. Expired ones are pruned only when a renewal applies,
    /// so they must not count, or a full map would never empty.
    pub(crate) fn room_for_renewal(&self, renews: &CertKey, now_ms: u64) -> bool {
        self.renewed.values().any(|r| r.renews == *renews)
            || self.renewed.values().filter(|r| r.not_after_ms > now_ms).count() < MAX_RENEWED
    }

    /// Whether `owner` may get one more token at `now_ms`: at most
    /// [`MAX_TOKENS_PER_OWNER`] live ones each and [`MAX_TOKENS`] in all.
    /// Expired ones are pruned only when a token is created, so they must
    /// not count.
    pub(crate) fn token_room(&self, owner: &str, now_ms: u64) -> Result<(), String> {
        let live = || self.tokens.values().filter(|t| t.expires_at_ms > now_ms);
        if live().count() >= MAX_TOKENS {
            return Err(format!("the cluster holds {MAX_TOKENS} tokens; revoke some first"));
        }
        if live().filter(|t| t.owner == owner).count() >= MAX_TOKENS_PER_OWNER {
            return Err(format!("{owner} holds {MAX_TOKENS_PER_OWNER} tokens; revoke one first"));
        }
        Ok(())
    }

    /// The token `id`, if it exists and has not expired at `now_ms`.
    pub(crate) fn live_token(&self, id: u64, now_ms: u64) -> Option<&StoredToken> {
        self.tokens.get(&id).filter(|t| t.expires_at_ms > now_ms)
    }

    /// How many tokens have not expired at `now_ms`.
    pub(crate) fn live_tokens(&self, now_ms: u64) -> usize {
        self.tokens.values().filter(|t| t.expires_at_ms > now_ms).count()
    }

    /// Applies the voters a group is to have, from the planner or an
    /// operator (ADR 0048, ADR 0115).
    fn set_voters(&mut self, index: u64, group: GroupId, mut voters: Vec<NodeId>) {
        voters.sort_unstable();
        voters.dedup();
        self.target_at.insert(group, index);
        let Some(old) = self.voters_of(group).map(<[NodeId]>::to_vec) else {
            // A configured group (not runtime, no target yet).
            self.targets.insert(group, voters);
            return;
        };
        self.initial.entry(group).or_insert_with(|| old.clone());
        let left = self.left.entry(group).or_default();
        left.extend(old.iter().copied().filter(|n| !voters.contains(n)));
        if let Some(slot) = self.runtime_voters_mut(group) {
            *slot = voters;
        } else {
            self.targets.insert(group, voters);
        }
    }

    /// The id of the runtime resource called `name`, if any.
    pub(crate) fn id_of(&self, name: &str) -> Option<u64> {
        self.streams
            .values()
            .map(|s| (&s.name, s.resource_id))
            .chain(self.queues.values().map(|q| (&q.name, q.resource_id)))
            .chain(self.exchanges.values().map(|x| (&x.name, x.resource_id)))
            .find(|(n, _)| n.as_str() == name)
            .map(|(_, id)| id)
    }

    /// Whether `target` is a fit dead-letter queue for the queue `from` of
    /// `tenant`: another queue of the same tenant that does not (through its
    /// own dead-letter queues) lead back to `from`. A configured queue (an
    /// id below the runtime ones) is not known here: whoever proposed the
    /// change checked it against the configuration, and it has no
    /// dead-letter queue of its own.
    pub(crate) fn dead_letter_fits(&self, from: u64, tenant: &str, target: u64) -> bool {
        if target == from {
            return false;
        }
        if target < DYNAMIC_BASE {
            return true;
        }
        let Some(q) = self.queues.get(&target) else { return false };
        if q.tenant != tenant {
            return false;
        }
        let mut next = q.limits.dead_letter;
        for _ in 0..=self.queues.len() {
            if next == 0 {
                return true;
            }
            if next == from {
                return false;
            }
            next = self.queues.get(&next).map_or(0, |q| q.limits.dead_letter);
        }
        false
    }

    /// Whether some queue names `id` as its dead-letter queue.
    pub(crate) fn is_dead_letter_of_any(&self, id: u64) -> Option<&str> {
        self.queues.values().find(|q| q.limits.dead_letter == id).map(|q| q.name.as_str())
    }

    /// Whether applying a create in `tenant` may go ahead. Whether the
    /// tenant exists (created here or configured) was checked when the
    /// create was proposed; applying only refuses a tenant deleted since,
    /// so that it never depends on a node's configuration.
    pub(crate) fn tenant_open(&self, tenant: &str) -> bool {
        !self.deleted_tenants.contains(tenant)
    }

    /// How many runtime resources `tenant` holds.
    pub(crate) fn resources_in(&self, tenant: &str) -> usize {
        let own = |s: &&DynStream| s.tenant == tenant && !self.offsets_streams.contains(&s.resource_id);
        self.streams.values().filter(own).count()
            + self.queues.values().filter(|q| q.tenant == tenant).count()
            + self.exchanges.values().filter(|x| x.tenant == tenant).count()
    }

    /// Whether `id`, which existed when a change naming it was checked, is
    /// a deleted resource: a runtime id that is no longer there. Its
    /// tombstone may be forgotten already (ADR 0100).
    pub(crate) fn is_deleted(&self, id: u64) -> bool {
        self.deleted.contains_key(&id) || (id >= DYNAMIC_BASE && !self.is_live(id))
    }

    /// Whether the runtime resource `id` is there.
    pub(crate) fn is_live(&self, id: u64) -> bool {
        self.streams.contains_key(&id) || self.queues.contains_key(&id) || self.exchanges.contains_key(&id)
    }

    /// The groups of deleted resources whose tombstones are kept.
    pub(crate) fn deleted_groups(&self) -> BTreeSet<GroupId> {
        let groups = |(&id, t): (&u64, &Tombstone)| (0..t.groups).map(move |p| group_id(id - DYNAMIC_BASE, p));
        self.deleted.iter().flat_map(groups).collect()
    }

    /// The tombstones every node has removed the files of: those deleted
    /// at or before the least index through which `nodes` report having
    /// removed them (ADR 0100). A node that has not reported holds them all.
    pub(crate) fn forgettable(&self, nodes: impl IntoIterator<Item = Option<u64>>) -> Vec<u64> {
        // No node listed is no node that answered.
        let through = nodes.into_iter().map(|n| n.unwrap_or(0)).min().unwrap_or(0);
        if through == 0 {
            return Vec::new();
        }
        self.deleted.iter().filter(|(_, t)| t.at <= through).map(|(id, _)| *id).collect()
    }

    /// The voters `g` is to have, if set at runtime (a runtime group's
    /// always are).
    pub(crate) fn voters_of(&self, g: GroupId) -> Option<&[NodeId]> {
        if let Some(v) = self.targets.get(&g) {
            return Some(v);
        }
        self.groups().find(|(group, ..)| *group == g).map(|(_, v, _)| v)
    }

    /// The voters a new replica of runtime group `g` starts from: the
    /// group's voters when it was created.
    pub(crate) fn initial_voters(&self, g: GroupId) -> Option<&[NodeId]> {
        self.initial.get(&g).map(Vec::as_slice).or_else(|| self.voters_of(g))
    }

    /// Whether `g` has the voters it is to have, as its leader reported.
    pub(crate) fn is_settled(&self, g: GroupId, voters: &[NodeId]) -> bool {
        let mut want = voters.to_vec();
        want.sort_unstable();
        self.settled.get(&g).is_some_and(|v| *v == want)
    }

    /// Every runtime group and its voters.
    pub(crate) fn groups(&self) -> impl Iterator<Item = (GroupId, &[NodeId], bool)> + '_ {
        let streams = self.streams.values().flat_map(|s| s.partitions.iter().map(|(g, v)| (*g, v.as_slice(), false)));
        streams.chain(self.queues.values().map(|q| (q.group, q.voters.as_slice(), true)))
    }

    /// Applies a committed `Metadata` record at `index`.
    pub(crate) fn apply(&mut self, index: u64, payload: &[u8]) -> Result<(), String> {
        let applied = self.apply_change(index, payload);
        // A pin removed in any way (a deleted resource, a forgotten node, a
        // placement elsewhere) takes its releasing mark with it.
        let pins = &self.pins;
        self.releasing_pins.retain(|g| pins.contains_key(g));
        applied
    }

    fn apply_change(&mut self, index: u64, payload: &[u8]) -> Result<(), String> {
        let change = match decode_change(payload)? {
            Change::Attributed { change, .. } => *change,
            change => change,
        };
        let id = resource_id(index);
        match change {
            Change::Attributed { .. } => return Err("an attributed metadata change inside another".into()),
            Change::ScramSaltKey { key } => {
                self.scram_salt_key.get_or_insert(key);
            }
            Change::AuditCopied { index: copied } => {
                if copied >= self.audit_copied {
                    self.audit_copied = copied;
                    self.audit_copied_at = index;
                }
            }
            Change::CreateStream { name, tenant, partitions, settings } => {
                self.create_stream(index, name, tenant, partitions, settings);
            }
            Change::CreateTopic { name, tenant, partitions, settings, segment_ms, kafka_configs } => {
                if self.create_stream(index, name, tenant, partitions, settings) {
                    if segment_ms != 0 {
                        self.segment_ms.insert(id, segment_ms);
                    }
                    if !kafka_configs.is_empty() {
                        self.kafka_configs.insert(id, kafka_configs);
                    }
                }
            }
            Change::CreateQueue { name, tenant, voters, ack_timeout_ms, limits } => {
                // A dead-letter queue deleted since the create was checked,
                // or one of another tenant, leaves the queue unchanged:
                // better not created than dead-lettering into the wrong place.
                let fits = limits.dead_letter == 0 || self.dead_letter_fits(id, &tenant, limits.dead_letter);
                if fits && self.id_of(&name).is_none() && self.tenant_open(&tenant) {
                    let group = group_id(index, 0);
                    let q = DynQueue { name, tenant, resource_id: id, group, voters, ack_timeout_ms, limits };
                    self.queues.insert(id, q);
                }
            }
            Change::DeclareExchange { name, tenant, kind } => {
                if self.id_of(&name).is_none() && self.tenant_open(&tenant) {
                    self.exchanges.insert(id, DynExchange { name, tenant, resource_id: id, kind });
                }
            }
            Change::Bind { exchange_id, binding } => {
                // The bind was checked against what existed then; a delete
                // may have come before it in the log.
                if self.is_deleted(exchange_id) || self.is_deleted(binding.queue_id) {
                    return Ok(());
                }
                let list = self.bindings.entry(exchange_id).or_default();
                if !list.contains(&binding) {
                    list.push(binding);
                }
            }
            Change::Unbind { exchange_id, binding } => {
                if let Some(list) = self.bindings.get_mut(&exchange_id) {
                    list.retain(|b| *b != binding);
                }
            }
            Change::Delete { resource_id } => self.delete_resource(index, resource_id),
            Change::ForgetDeleted { resource_ids } => {
                for id in resource_ids {
                    self.deleted.remove(&id);
                }
            }
            Change::AlterQueue { resource_id, change } => {
                if let Some(q) = self.queues.get(&resource_id) {
                    // All or nothing: a dead-letter queue that does not fit
                    // (deleted, other tenant, a loop) refuses the whole change.
                    let limits = change.applied_to(q.limits);
                    let fits = limits.dead_letter == 0
                        || limits.dead_letter == q.limits.dead_letter
                        || self.dead_letter_fits(resource_id, &q.tenant, limits.dead_letter);
                    if fits {
                        let q = self.queues.get_mut(&resource_id).expect("checked");
                        q.limits = limits;
                        if let Some(ms) = change.ack_timeout_ms {
                            q.ack_timeout_ms = ms;
                        }
                    }
                }
            }
            Change::AlterStream { resource_id, change } => {
                if let Some(s) = self.streams.get_mut(&resource_id) {
                    change.apply(&mut s.settings);
                }
            }
            Change::SetUser { user, credential: Some(c), credential_256 } => {
                self.users.insert(user, UserCredentials { sha512: c, sha256: credential_256 });
            }
            Change::SetUser { user, credential: None, .. } => self.remove_user(&user),
            Change::AlterScram { user, hash, credential } => match (hash, credential, self.users.get_mut(&user)) {
                (ScramHash::Sha512, Some(c), Some(u)) => u.sha512 = c,
                (ScramHash::Sha512, Some(c), None) => {
                    self.users.insert(user, UserCredentials { sha512: c, sha256: None });
                }
                (ScramHash::Sha256, c, Some(u)) => u.sha256 = c,
                (ScramHash::Sha512, None, Some(u)) if u.sha256.is_none() => self.remove_user(&user),
                // SCRAM-SHA-256's alone, which cannot be held.
                (ScramHash::Sha256, _, None) | (ScramHash::Sha512, None, _) => {}
            },
            Change::CreateTenant { name, incarnated } => {
                self.deleted_tenants.remove(&name);
                if incarnated {
                    self.incarnations.insert(name.clone(), index);
                } else {
                    self.incarnations.remove(&name);
                }
                self.tenants.insert(name);
            }
            Change::DeleteTenant { name } => {
                // Checked when proposed; a create may have come in between.
                if self.resources_in(&name) == 0 {
                    let offsets: Vec<u64> = self
                        .offsets_streams
                        .iter()
                        .copied()
                        .filter(|id| self.streams.get(id).is_some_and(|s| s.tenant == name))
                        .collect();
                    for id in offsets {
                        self.delete_resource(index, id);
                    }
                    self.tenants.remove(&name);
                    self.deleted_tenants.insert(name.clone());
                    self.bindings_of_roles.retain(|b| b.role.cluster_wide() || b.tenant != name);
                    self.quotas.retain(|(t, _), _| *t != name);
                    self.rates.retain(|(t, _), _| *t != name);
                    self.acls.remove(&name);
                    // A tenant created again starts without them.
                    self.group_configs.retain(|(t, _), _| *t != name);
                }
            }
            Change::CreateOffsetsStream { tenant, partitions } => {
                // A name taken, by a client of an earlier release say, stays theirs.
                let name = crate::offsets_topic::stream_name(&tenant);
                let settings = StreamSettings { cleanup: Some(Cleanup::Compact), ..StreamSettings::default() };
                if self.create_stream(index, name, tenant, partitions, settings) {
                    self.offsets_streams.insert(resource_id(index));
                }
            }
            Change::AddAcls { tenant, acls } => {
                // Checked when proposed; a delete of the tenant, or other
                // ACLs, may have come in between.
                if !self.tenant_open(&tenant) {
                    return Ok(());
                }
                let held = self.acls_of(&tenant);
                let new: BTreeSet<Acl> = acls.into_iter().filter(|a| !held.acls.contains(a)).collect();
                if held.acls.len() + new.len() > MAX_ACLS_PER_TENANT {
                    return Ok(());
                }
                if !new.is_empty() {
                    self.acls.entry(tenant).or_default().acls.extend(new);
                }
            }
            Change::AlterGroupConfig { tenant, group, configs } => {
                // Checked when proposed; a delete of the tenant, or other
                // groups' configs, may have come in between.
                if !self.tenant_open(&tenant) {
                    return Ok(());
                }
                let key = (tenant, group);
                if !self.group_configs.contains_key(&key)
                    && self.configured_groups_in(&key.0) >= MAX_CONFIGURED_GROUPS_PER_TENANT
                {
                    return Ok(());
                }
                let own = self.group_configs.entry(key.clone()).or_default();
                for (name, value) in configs {
                    match value {
                        Some(v) => own.insert(name, v),
                        None => own.remove(&name),
                    };
                }
                if own.is_empty() {
                    self.group_configs.remove(&key);
                }
            }
            Change::RemoveAcls { tenant, acls } => {
                if let Some(held) = self.acls.get_mut(&tenant) {
                    for a in &acls {
                        held.acls.remove(a);
                    }
                    if held.acls.is_empty() {
                        self.acls.remove(&tenant);
                    }
                }
            }
            Change::SetBindings { add, remove } => {
                for b in &remove {
                    self.bindings_of_roles.remove(b);
                }
                self.bindings_of_roles.extend(add);
            }
            Change::AddNode { id, peer, client, zone } => {
                // Checked against the configuration when proposed; here
                // only against what applied since.
                if !self.gone.contains(&id) && !self.nodes.contains_key(&id) {
                    self.nodes.insert(id, NodeMeta { peer, client, zone });
                }
            }
            Change::DrainNode { id } => {
                if !self.gone.contains(&id) {
                    self.draining.insert(id);
                }
            }
            Change::ForgetNode { id } => {
                self.nodes.remove(&id);
                self.draining.remove(&id);
                self.gone.insert(id);
                self.disk_low.remove(&id);
                self.pins.retain(|_, n| *n != id);
                self.versions.remove(&id);
                if self.turn.is_some_and(|t| t.node == id) {
                    self.turn = None;
                }
            }
            Change::SetVoters { group, voters } => self.set_voters(index, group, voters),
            Change::SetReplication { resource_id, replication } => {
                let groups: Vec<GroupId> = if let Some(st) = self.streams.get(&resource_id) {
                    st.partitions.iter().map(|(g, _)| *g).collect()
                } else if let Some(q) = self.queues.get(&resource_id) {
                    vec![q.group]
                } else {
                    return Ok(());
                };
                if replication == 0 {
                    self.replication.remove(&resource_id);
                } else {
                    self.replication.insert(resource_id, replication);
                }
                for g in groups {
                    self.placed.remove(&g);
                }
            }
            Change::SetQuota { tenant, prefix, bytes, by_cluster_admin } => {
                if self.deleted_tenants.contains(&tenant) {
                    return Ok(());
                }
                let key = (tenant, prefix);
                match bytes {
                    None => {
                        self.quotas.remove(&key);
                    }
                    Some(bytes) => {
                        let new_prefix = !key.1.is_empty() && !self.quotas.contains_key(&key);
                        let held = self.quotas.keys().filter(|(t, p)| *t == key.0 && !p.is_empty()).count();
                        // Checked when proposed; only a race gets here.
                        if new_prefix && held >= MAX_PREFIX_QUOTAS {
                            return Ok(());
                        }
                        let full = self.quotas.get(&key).is_some_and(|q| q.full);
                        self.quotas.insert(key, Quota { bytes, by_cluster_admin, full });
                    }
                }
            }
            Change::QuotaFull { tenant, prefix, full } => {
                if let Some(q) = self.quotas.get_mut(&(tenant, prefix)) {
                    q.full = full;
                }
            }
            Change::SetRate { tenant, subject, in_bps, out_bps, by_cluster_admin } => {
                if self.deleted_tenants.contains(&tenant) {
                    return Ok(());
                }
                let key = (tenant, subject);
                if in_bps.is_none() && out_bps.is_none() {
                    self.rates.remove(&key);
                    return Ok(());
                }
                let new_subject = key.1.is_some() && !self.rates.contains_key(&key);
                let held = self.rates.keys().filter(|(t, s)| *t == key.0 && s.is_some()).count();
                // Checked when proposed; only a race gets here.
                if new_subject && held >= MAX_SUBJECT_RATES {
                    return Ok(());
                }
                self.rates.insert(key, Rate { in_bps, out_bps, by_cluster_admin });
            }
            Change::AlterRate { tenant, subject, directions, in_bps, out_bps, by_cluster_admin } => {
                if self.deleted_tenants.contains(&tenant) {
                    return Ok(());
                }
                let key = (tenant, subject);
                let held = self.rates.get(&key);
                if held.is_some_and(|r| r.by_cluster_admin) && !by_cluster_admin {
                    return Ok(());
                }
                let (in_bps, out_bps) = merged_rate(held, directions, in_bps, out_bps);
                if in_bps.is_none() && out_bps.is_none() {
                    self.rates.remove(&key);
                    return Ok(());
                }
                let new_subject = key.1.is_some() && held.is_none();
                let count = self.rates.keys().filter(|(t, s)| *t == key.0 && s.is_some()).count();
                if new_subject && count >= MAX_SUBJECT_RATES {
                    return Ok(());
                }
                self.rates.insert(key, Rate { in_bps, out_bps, by_cluster_admin });
            }
            Change::SetConnectionLimit { subject, max } => match max {
                None => {
                    self.connection_limits.remove(&subject);
                }
                Some(max) => {
                    let new = !self.connection_limits.contains_key(&subject);
                    // Checked when proposed; only a race gets here.
                    if new && self.connection_limits.len() >= MAX_CONNECTION_LIMITS {
                        return Ok(());
                    }
                    self.connection_limits.insert(subject, max);
                }
            },
            Change::AlterTopic { resource_id, change, segment_ms, kafka_configs } => {
                let Some(s) = self.streams.get_mut(&resource_id) else { return Ok(()) };
                change.apply(&mut s.settings);
                match segment_ms {
                    Some(0) => {
                        self.segment_ms.remove(&resource_id);
                    }
                    Some(ms) => {
                        self.segment_ms.insert(resource_id, ms);
                    }
                    None => {}
                }
                let own = self.kafka_configs.entry(resource_id).or_default();
                for (name, value) in kafka_configs {
                    match value {
                        Some(v) => own.insert(name, v),
                        None => own.remove(&name),
                    };
                }
                if own.is_empty() {
                    self.kafka_configs.remove(&resource_id);
                }
            }
            Change::SetSegmentMs { resource_id, ms } => {
                if !self.streams.contains_key(&resource_id) && !self.queues.contains_key(&resource_id) {
                    return Ok(());
                }
                if ms == 0 {
                    self.segment_ms.remove(&resource_id);
                } else {
                    self.segment_ms.insert(resource_id, ms);
                }
            }
            Change::RenewCertificate { cert, principal, not_before_ms, not_after_ms, renews, at_ms } => {
                self.renewed.retain(|_, r| r.not_after_ms > at_ms && r.renews != renews);
                if not_after_ms > at_ms {
                    let seen = SeenCert {
                        principal: principal.clone(),
                        not_before_ms,
                        not_after_ms,
                        first_seen_ms: 0,
                        last_seen_ms: 0,
                    };
                    self.certs.entry(cert.clone()).or_insert(seen);
                    self.renewed.insert(cert, RenewedCert { principal, not_after_ms, renews });
                }
            }
            Change::CreateToken { id, name, owner, hash, created_at_ms, expires_at_ms, created_by, scram } => {
                self.tokens.retain(|_, t| t.expires_at_ms > created_at_ms);
                // A Kafka token keeps the id its text names, and never
                // replaces a token: a second record with the id does nothing.
                let id = if scram.is_some() { id } else { index };
                // A Kafka token's id is never one an index could give: a
                // record that says otherwise does nothing.
                if scram.is_some() && id < KAFKA_TOKEN_IDS {
                    return Ok(());
                }
                if let std::collections::btree_map::Entry::Vacant(e) = self.tokens.entry(id) {
                    e.insert(StoredToken { name, owner, hash, created_at_ms, expires_at_ms, created_by, scram });
                }
            }
            Change::RevokeToken { id } => {
                self.tokens.remove(&id);
            }
            Change::DiskLow { node, low } => {
                // A node that is gone has no disk to speak of.
                if low && !self.gone.contains(&node) {
                    self.disk_low.insert(node);
                } else {
                    self.disk_low.remove(&node);
                }
            }
            Change::ReportVersion { node, release, oldest, newest, cluster_default } => {
                if !self.gone.contains(&node) {
                    self.versions.insert(node, NodeVersion { release, oldest, newest });
                }
                if self.cluster_version.is_none() {
                    self.cluster_version = cluster_default;
                }
            }
            Change::ClaimTurn { node, instance, at_ms } => {
                // The one rule a rolling restart rests on: one turn at a
                // time. Two claims committed before either applied both
                // passed the leader's check; only the first takes it. A
                // claim by the node holding it changes nothing, so the
                // instance that took it stays.
                if self.turn.is_none() && !self.turns_held && !self.gone.contains(&node) {
                    self.turn = Some(Turn { node, instance, since_ms: at_ms });
                }
            }
            Change::ReleaseTurn { node } => {
                if self.turn.is_some_and(|t| t.node == node) {
                    self.turn = None;
                }
            }
            Change::SetClusterVersion { version } => {
                if self.cluster_version.is_none_or(|v| version > v) {
                    self.cluster_version = Some(version);
                }
            }
            Change::HoldTurns { held } => self.turns_held = held,
            Change::Reassign { group, voters } => {
                if self.runtime_voters_mut(group).is_none() {
                    return Ok(());
                }
                if voters.is_empty() {
                    self.placed.remove(&group);
                    return Ok(());
                }
                self.set_voters(index, group, voters);
                self.placed.insert(group);
                // A pin counts only on a voter; one placed elsewhere goes.
                if self.pins.get(&group).is_some_and(|n| !self.voters_of(group).unwrap_or_default().contains(n)) {
                    self.pins.remove(&group);
                }
            }
            Change::Settled { group, mut voters } => {
                voters.sort_unstable();
                // Only a report of what the metadata group wants now settles
                // a move; one of an older decision changes nothing here.
                if self.voters_of(group).is_some_and(|v| {
                    let mut want = v.to_vec();
                    want.sort_unstable();
                    want == voters
                }) && let Some(&at) = self.target_at.get(&group)
                {
                    let gone: Vec<NodeId> = self
                        .left
                        .get(&group)
                        .map(|l| l.iter().copied().filter(|n| !voters.contains(n)).collect())
                        .unwrap_or_default();
                    if !gone.is_empty() {
                        let off = self.moved_off.entry(group).or_default();
                        for n in gone {
                            off.insert(n, at);
                        }
                    }
                }
                self.settled.insert(group, voters);
            }
            Change::PinLeader { group, node, releases } => match node {
                Some(n) => {
                    self.pins.insert(group, n);
                    if releases {
                        self.releasing_pins.insert(group);
                    } else {
                        self.releasing_pins.remove(&group);
                    }
                }
                None => {
                    self.pins.remove(&group);
                }
            },
            Change::ReleasePin { group, node } => {
                if self.releasing_pins.contains(&group) && self.pins.get(&group) == Some(&node) {
                    self.pins.remove(&group);
                }
            }
            Change::AddPartitions { resource_id, partitions } => {
                // A stream deleted since, or one that would pass the limit,
                // stays as it is. The groups keep the stream's own index,
                // so deleting it later finds them all.
                if let Some(st) = self.streams.get_mut(&resource_id)
                    && st.partitions.len() + partitions.len() <= MAX_PARTITIONS as usize
                {
                    let first = st.partitions.len() as u32;
                    for (k, voters) in partitions.into_iter().enumerate() {
                        let p = first + k as u32;
                        st.partitions.push((group_id(resource_id - DYNAMIC_BASE, p), voters));
                    }
                }
            }
            Change::RevokeSessions { subject, before_ms } => {
                // A later revocation with an earlier time does not undo one.
                let at = self.revocations.entry(subject).or_insert(0);
                *at = (*at).max(before_ms);
            }
            Change::RecordCertificates { seen, at_ms } => {
                // An entry stays visible for a while after its certificate
                // ended, then goes, by the leader's time carried here.
                self.certs.retain(|_, c| c.not_after_ms.saturating_add(CERT_KEEP_MS) >= at_ms);
                for (key, c) in seen {
                    if c.not_after_ms.saturating_add(CERT_KEEP_MS) < at_ms {
                        continue;
                    }
                    match self.certs.get_mut(&key) {
                        Some(known) => {
                            // 0 is "no node has seen it yet", as for a certificate
                            // recorded at signing (ADR 0092): any time beats it.
                            known.first_seen_ms = match known.first_seen_ms {
                                0 => c.first_seen_ms,
                                t => t.min(c.first_seen_ms),
                            };
                            known.last_seen_ms = known.last_seen_ms.max(c.last_seen_ms);
                        }
                        None => {
                            self.certs.insert(key, c);
                        }
                    }
                }
            }
            Change::RequestCertificate { id, principal, csr, requested_by, at_ms } => {
                self.prune_requests(at_ms);
                // The same signing request is one request, and a signed one stays so.
                self.cert_requests.entry(id).or_insert(CertRequest {
                    principal,
                    csr,
                    requested_by,
                    at_ms,
                    signed: None,
                });
            }
            Change::RequestOwnCertificate { id, principal, csr, at_ms } => {
                self.prune_requests(at_ms);
                if self.cert_requests.contains_key(&id) {
                    return Ok(());
                }
                // One pending request each: the new one replaces the old.
                self.cert_requests.retain(|_, r| !(r.signed.is_none() && r.own() && r.principal == principal));
                let requested_by = principal.clone();
                self.cert_requests.insert(id, CertRequest { principal, csr, requested_by, at_ms, signed: None });
            }
            Change::RecordCertificate { id, certificate, cert, not_before_ms, not_after_ms, at_ms } => {
                self.prune_requests(at_ms);
                // Only an open request takes a certificate, once.
                let Some(req) = self.cert_requests.get_mut(&id).filter(|r| r.signed.is_none()) else {
                    return Ok(());
                };
                req.signed = Some(SignedCert { certificate, at_ms });
                // Known to the inventory from now on; no node has seen it yet.
                let seen = SeenCert {
                    principal: req.principal.clone(),
                    not_before_ms,
                    not_after_ms,
                    first_seen_ms: 0,
                    last_seen_ms: 0,
                };
                self.certs.entry(cert).or_insert(seen);
            }
            Change::RevokeCertificate { cert, not_after_ms, at_ms, reason } => {
                // An expired certificate is refused by its validity anyway:
                // forget those, by the time the leader proposed this at, so
                // that every replica forgets the same ones.
                self.revoked_certs.retain(|_, r| r.not_after_ms >= at_ms);
                // The first revocation stands; a repeat changes nothing.
                if not_after_ms >= at_ms {
                    self.revoked_certs.entry(cert).or_insert(RevokedCert { not_after_ms, at_ms, reason });
                }
            }
        }
        Ok(())
    }

    fn runtime_voters_mut(&mut self, g: GroupId) -> Option<&mut Vec<NodeId>> {
        for s in self.streams.values_mut() {
            if let Some((_, v)) = s.partitions.iter_mut().find(|(group, _)| *group == g) {
                return Some(v);
            }
        }
        self.queues.values_mut().find(|q| q.group == g).map(|q| &mut q.voters)
    }

    /// The applied state, for a snapshot.
    pub(crate) fn encode(&self) -> Bytes {
        let mut b = BytesMut::new();
        b.put_u32_le(self.streams.len() as u32);
        for s in self.streams.values() {
            put_str(&mut b, &s.name);
            put_str(&mut b, &s.tenant);
            b.put_u64_le(s.resource_id);
            b.put_u32_le(s.partitions.len() as u32);
            for (g, voters) in &s.partitions {
                b.put_u64_le(*g);
                put_nodes(&mut b, voters);
            }
            put_settings(&mut b, &s.settings);
        }
        b.put_u32_le(self.queues.len() as u32);
        for q in self.queues.values() {
            put_str(&mut b, &q.name);
            put_str(&mut b, &q.tenant);
            b.put_u64_le(q.resource_id);
            b.put_u64_le(q.group);
            put_nodes(&mut b, &q.voters);
            b.put_u64_le(q.ack_timeout_ms);
            put_limits(&mut b, &q.limits);
        }
        b.put_u32_le(self.exchanges.len() as u32);
        for x in self.exchanges.values() {
            put_str(&mut b, &x.name);
            put_str(&mut b, &x.tenant);
            b.put_u64_le(x.resource_id);
            b.put_u8(x.kind.code());
        }
        b.put_u32_le(self.bindings.len() as u32);
        for (x, list) in &self.bindings {
            b.put_u64_le(*x);
            b.put_u32_le(list.len() as u32);
            for binding in list {
                put_binding(&mut b, binding);
            }
        }
        b.put_u32_le(self.deleted.len() as u32);
        for (id, t) in &self.deleted {
            b.put_u64_le(*id);
            b.put_u32_le(t.groups);
        }
        b.put_u32_le(self.users.len() as u32);
        for (name, c) in &self.users {
            put_str(&mut b, name);
            put_credential(&mut b, &c.sha512);
        }
        for set in [&self.tenants, &self.deleted_tenants] {
            b.put_u32_le(set.len() as u32);
            for t in set {
                put_str(&mut b, t);
            }
        }
        put_role_bindings(&mut b, self.bindings_of_roles.iter());
        b.put_u32_le(self.nodes.len() as u32);
        for (id, n) in &self.nodes {
            b.put_u64_le(*id);
            put_str(&mut b, &n.peer);
            put_str(&mut b, &n.client);
        }
        for set in [&self.draining, &self.gone] {
            put_nodes(&mut b, &set.iter().copied().collect::<Vec<_>>());
        }
        for map in [&self.targets, &self.settled] {
            b.put_u32_le(map.len() as u32);
            for (g, v) in map {
                b.put_u64_le(*g);
                put_nodes(&mut b, v);
            }
        }
        b.put_u32_le(self.left.len() as u32);
        for (g, v) in &self.left {
            b.put_u64_le(*g);
            put_nodes(&mut b, &v.iter().copied().collect::<Vec<_>>());
        }
        b.put_u32_le(self.initial.len() as u32);
        for (g, v) in &self.initial {
            b.put_u64_le(*g);
            put_nodes(&mut b, v);
        }
        b.put_u32_le(self.target_at.len() as u32);
        for (g, at) in &self.target_at {
            b.put_u64_le(*g);
            b.put_u64_le(*at);
        }
        // Sections added since are optional and written only up to the
        // last that holds something, so a snapshot without them reads on a
        // node from before them: pins (ADR 0065), compaction settings (ADR
        // 0067), tenants' incarnations (ADR 0069), revoked sessions (ADR
        // 0070), single active consumer queues (ADR 0076), priority levels
        // (ADR 0078), revoked certificates (ADR 0090), the certificate
        // inventory (ADR 0091), certificate requests (ADR 0092), the index
        // that made each tombstone (ADR 0100), the zones of nodes added at
        // runtime (ADR 0104), the nodes moved off each group (ADR 0108),
        // queues' resume windows (ADR 0109), replication factors and placed
        // groups (ADR 0115), queues' length limits (ADR 0118), nodes low on
        // disk (ADR 0122), renewed certificates (ADR 0123), access tokens (ADR
        // 0133, written only once the cluster version allows), resources'
        // segment ages (ADR 0146, the same), storage limits (ADR 0147, the
        // same), rates and connection limits (ADR 0148, the same), the audit
        // copy (ADR 0149, the same), streams' stored Kafka configs (ADR 0150,
        // the same), Kafka ACLs (ADR 0156, the same), users' SCRAM-SHA-256
        // credentials (ADR 0157, the same), Kafka delegation tokens' SCRAM
        // credentials (ADR 0159, the same), the made-up salt key (ADR
        // 0163, the same), the pins a Kafka preferred election set, which
        // go once their node leads (ADR 0160, the same), Kafka group configs
        // (part 5a, the same), the offsets streams (ADR 0169, the same). A later section needs
        // the ones before it, empty or not.
        let compacting: Vec<&DynStream> = self.streams.values().filter(|s| s.settings.has_compaction()).collect();
        let single: Vec<u64> = self.queues.values().filter(|q| q.limits.single_active).map(|q| q.resource_id).collect();
        let levels: Vec<(u64, u8)> = self
            .queues
            .values()
            .filter(|q| q.limits.priority_levels != 0)
            .map(|q| (q.resource_id, q.limits.priority_levels))
            .collect();
        let zoned: Vec<(&NodeId, &NodeMeta)> = self.nodes.iter().filter(|(_, n)| !n.zone.is_empty()).collect();
        let windows: Vec<(u64, u64)> = self
            .queues
            .values()
            .filter(|q| q.limits.resume_window_ms != 0)
            .map(|q| (q.resource_id, q.limits.resume_window_ms))
            .collect();
        let lengths: Vec<(u64, lotse_queue::LengthLimit)> = self
            .queues
            .values()
            .filter(|q| q.limits.length != lotse_queue::LengthLimit::default())
            .map(|q| (q.resource_id, q.limits.length))
            .collect();
        let sha256: Vec<(&String, &ScramCredential)> =
            self.users.iter().filter_map(|(n, c)| Some((n, c.sha256.as_ref()?))).collect();
        let token_scram: Vec<(&u64, &TokenScram)> =
            self.tokens.iter().filter_map(|(id, t)| Some((id, t.scram.as_deref()?))).collect();
        let sections = if !self.offsets_streams.is_empty() && self.writes(crate::version::KAFKA_SINCE) {
            31
        } else if !self.group_configs.is_empty() && self.writes(crate::version::KAFKA_SINCE) {
            30
        } else if !self.releasing_pins.is_empty() && self.writes(crate::version::KAFKA_SINCE) {
            29
        } else if self.scram_salt_key.is_some() && self.writes(crate::version::SCRAM_SALT_KEY_SINCE) {
            28
        } else if !token_scram.is_empty() && self.writes(crate::version::KAFKA_SINCE) {
            27
        } else if !sha256.is_empty() && self.writes(crate::version::KAFKA_SINCE) {
            26
        } else if !self.acls.is_empty() && self.writes(crate::version::KAFKA_SINCE) {
            25
        } else if !self.kafka_configs.is_empty() && self.writes(crate::version::KAFKA_SINCE) {
            24
        } else if self.audit_copied > 0 && self.writes(crate::version::AUDIT_SINCE) {
            23
        } else if (!self.rates.is_empty() || !self.connection_limits.is_empty())
            && self.writes(crate::version::THROTTLING_SINCE)
        {
            22
        } else if !self.quotas.is_empty() && self.writes(crate::version::QUOTAS_SINCE) {
            21
        } else if !self.segment_ms.is_empty() && self.writes(crate::version::SEGMENT_AGE_SINCE) {
            20
        } else if !self.tokens.is_empty() && self.writes(crate::version::TOKENS_SINCE) {
            19
        } else if self.cluster_version.is_some() || !self.versions.is_empty() || self.turn.is_some() || self.turns_held
        {
            18
        } else if !self.renewed.is_empty() {
            17
        } else if !self.disk_low.is_empty() {
            16
        } else if !lengths.is_empty() {
            15
        } else if !self.replication.is_empty() || !self.placed.is_empty() {
            14
        } else if !windows.is_empty() {
            13
        } else if !self.moved_off.is_empty() {
            12
        } else if !zoned.is_empty() {
            11
        } else if !self.deleted.is_empty() {
            10
        } else if !self.cert_requests.is_empty() {
            9
        } else if !self.certs.is_empty() {
            8
        } else if !self.revoked_certs.is_empty() {
            7
        } else if !levels.is_empty() {
            6
        } else if !single.is_empty() {
            5
        } else if !self.revocations.is_empty() {
            4
        } else if !self.incarnations.is_empty() {
            3
        } else if !compacting.is_empty() {
            2
        } else {
            usize::from(!self.pins.is_empty())
        };
        if sections >= 1 {
            b.put_u32_le(self.pins.len() as u32);
            for (g, n) in &self.pins {
                b.put_u64_le(*g);
                b.put_u64_le(*n);
            }
        }
        if sections >= 2 {
            b.put_u32_le(compacting.len() as u32);
            for s in compacting {
                b.put_u64_le(s.resource_id);
                put_compaction(&mut b, &s.settings);
            }
        }
        if sections >= 3 {
            b.put_u32_le(self.incarnations.len() as u32);
            for (t, i) in &self.incarnations {
                put_str(&mut b, t);
                b.put_u64_le(*i);
            }
        }
        if sections >= 4 {
            b.put_u32_le(self.revocations.len() as u32);
            for (subject, before) in &self.revocations {
                put_subject(&mut b, subject);
                b.put_u64_le(*before);
            }
        }
        if sections >= 5 {
            b.put_u32_le(single.len() as u32);
            for id in single {
                b.put_u64_le(id);
            }
        }
        if sections >= 6 {
            b.put_u32_le(levels.len() as u32);
            for (id, n) in levels {
                b.put_u64_le(id);
                b.put_u8(n);
            }
        }
        if sections >= 7 {
            b.put_u32_le(self.revoked_certs.len() as u32);
            for (cert, r) in &self.revoked_certs {
                put_cert_key(&mut b, cert);
                b.put_u64_le(r.not_after_ms);
                b.put_u64_le(r.at_ms);
                put_str(&mut b, &r.reason);
            }
        }
        if sections >= 8 {
            b.put_u32_le(self.certs.len() as u32);
            for (cert, c) in &self.certs {
                put_cert_key(&mut b, cert);
                put_seen(&mut b, c);
            }
        }
        if sections >= 9 {
            b.put_u32_le(self.cert_requests.len() as u32);
            for (id, r) in &self.cert_requests {
                b.put_slice(id);
                put_request(&mut b, r);
            }
        }
        if sections >= 10 {
            b.put_u32_le(self.deleted.len() as u32);
            for (id, t) in &self.deleted {
                b.put_u64_le(*id);
                b.put_u64_le(t.at);
            }
        }
        if sections >= 11 {
            b.put_u32_le(zoned.len() as u32);
            for (id, n) in zoned {
                b.put_u64_le(*id);
                put_str(&mut b, &n.zone);
            }
        }
        if sections >= 12 {
            b.put_u32_le(self.moved_off.len() as u32);
            for (g, off) in &self.moved_off {
                b.put_u64_le(*g);
                b.put_u32_le(off.len() as u32);
                for (n, at) in off {
                    b.put_u64_le(*n);
                    b.put_u64_le(*at);
                }
            }
        }
        if sections >= 13 {
            b.put_u32_le(windows.len() as u32);
            for (id, ms) in &windows {
                b.put_u64_le(*id);
                b.put_u64_le(*ms);
            }
        }
        if sections >= 14 {
            b.put_u32_le(self.replication.len() as u32);
            for (id, n) in &self.replication {
                b.put_u64_le(*id);
                b.put_u32_le(*n);
            }
            b.put_u32_le(self.placed.len() as u32);
            for g in &self.placed {
                b.put_u64_le(*g);
            }
        }
        if sections >= 15 {
            b.put_u32_le(lengths.len() as u32);
            for (id, l) in &lengths {
                b.put_u64_le(*id);
                put_length(&mut b, l);
            }
        }
        if sections >= 16 {
            b.put_u32_le(self.disk_low.len() as u32);
            for n in &self.disk_low {
                b.put_u64_le(*n);
            }
        }
        if sections >= 17 {
            b.put_u32_le(self.renewed.len() as u32);
            for (cert, r) in &self.renewed {
                put_cert_key(&mut b, cert);
                put_str(&mut b, &r.principal);
                b.put_u64_le(r.not_after_ms);
                put_cert_key(&mut b, &r.renews);
            }
        }
        if sections >= 18 {
            // Version 0.0 is a version: whether there is one is a flag.
            b.put_u8(u8::from(self.cluster_version.is_some()));
            b.put_u32_le(self.cluster_version.unwrap_or(0));
            b.put_u8(u8::from(self.turns_held));
            match self.turn {
                Some(t) => {
                    b.put_u8(1);
                    b.put_u64_le(t.node);
                    b.put_u64_le(t.instance);
                    b.put_u64_le(t.since_ms);
                }
                None => b.put_u8(0),
            }
            b.put_u32_le(self.versions.len() as u32);
            for (n, v) in &self.versions {
                b.put_u64_le(*n);
                put_str(&mut b, &v.release);
                b.put_u32_le(v.oldest);
                b.put_u32_le(v.newest);
            }
        }
        if sections >= 19 {
            b.put_u32_le(self.tokens.len() as u32);
            for (id, t) in &self.tokens {
                b.put_u64_le(*id);
                put_str(&mut b, &t.name);
                put_str(&mut b, &t.owner);
                b.put_slice(&t.hash);
                b.put_u64_le(t.created_at_ms);
                b.put_u64_le(t.expires_at_ms);
                put_str(&mut b, &t.created_by);
            }
        }
        if sections >= 20 {
            b.put_u32_le(self.segment_ms.len() as u32);
            for (id, ms) in &self.segment_ms {
                b.put_u64_le(*id);
                b.put_u64_le(*ms);
            }
        }
        if sections >= 21 {
            b.put_u32_le(self.quotas.len() as u32);
            for ((tenant, prefix), q) in &self.quotas {
                put_str(&mut b, tenant);
                put_str(&mut b, prefix);
                b.put_u64_le(q.bytes);
                b.put_u8(u8::from(q.by_cluster_admin) | u8::from(q.full) << 1);
            }
        }
        if sections >= 22 {
            b.put_u32_le(self.rates.len() as u32);
            for ((tenant, subject), rate) in &self.rates {
                put_str(&mut b, tenant);
                put_opt_subject(&mut b, subject.as_ref());
                put_rate(&mut b, rate.in_bps, rate.out_bps, rate.by_cluster_admin);
            }
            b.put_u32_le(self.connection_limits.len() as u32);
            for (subject, max) in &self.connection_limits {
                put_opt_subject(&mut b, subject.as_ref());
                b.put_u32_le(*max);
            }
        }
        if sections >= 23 {
            b.put_u64_le(self.audit_copied);
            b.put_u64_le(self.audit_copied_at);
        }
        if sections >= 24 {
            b.put_u32_le(self.kafka_configs.len() as u32);
            for (id, configs) in &self.kafka_configs {
                b.put_u64_le(*id);
                b.put_u32_le(configs.len() as u32);
                for (name, value) in configs {
                    put_str(&mut b, name);
                    put_str(&mut b, value);
                }
            }
        }
        if sections >= 25 {
            b.put_u32_le(self.acls.len() as u32);
            for (tenant, acls) in &self.acls {
                put_str(&mut b, tenant);
                put_acls(&mut b, acls.acls.iter());
            }
        }
        if sections >= 26 {
            b.put_u32_le(sha256.len() as u32);
            for (name, c) in sha256 {
                put_str(&mut b, name);
                put_credential(&mut b, c);
            }
        }
        if sections >= 27 {
            b.put_u32_le(token_scram.len() as u32);
            for (id, c) in token_scram {
                b.put_u64_le(*id);
                put_credential(&mut b, &c.sha256);
                put_credential(&mut b, &c.sha512);
            }
        }
        if sections >= 28 {
            // Whether a key is held, then the key.
            b.put_u8(u8::from(self.scram_salt_key.is_some()));
            if let Some(key) = &self.scram_salt_key {
                b.put_slice(key.as_bytes());
            }
        }
        if sections >= 29 {
            b.put_u32_le(self.releasing_pins.len() as u32);
            for g in &self.releasing_pins {
                b.put_u64_le(*g);
            }
        }
        if sections >= 30 {
            b.put_u32_le(self.group_configs.len() as u32);
            for ((tenant, group), configs) in &self.group_configs {
                put_str(&mut b, tenant);
                put_str(&mut b, group);
                put_str_map(&mut b, configs);
            }
        }
        if sections >= 31 {
            b.put_u32_le(self.offsets_streams.len() as u32);
            for id in &self.offsets_streams {
                b.put_u64_le(*id);
            }
        }
        b.freeze()
    }

    /// Forgets requests that lapsed unsigned or were signed long ago, by the
    /// leader's time carried in the change, so every replica forgets the same.
    fn prune_requests(&mut self, at_ms: u64) {
        self.cert_requests.retain(|_, r| match &r.signed {
            Some(s) => s.at_ms.saturating_add(SIGNED_KEEP_MS) >= at_ms,
            None => r.at_ms.saturating_add(REQUEST_TTL_MS) >= at_ms,
        });
    }

    /// The state a snapshot holds.
    pub(crate) fn decode(mut b: &[u8]) -> Result<Self, String> {
        let b = &mut b;
        let mut s = MetadataState::default();
        for _ in 0..count(b)? {
            let (name, tenant) = (get_str(b)?, get_str(b)?);
            need(b, 12)?;
            let resource_id = b.get_u64_le();
            let mut partitions = Vec::new();
            for _ in 0..b.get_u32_le() {
                need(b, 8)?;
                let g = b.get_u64_le();
                partitions.push((g, get_nodes(b)?));
            }
            let settings = get_settings(b)?;
            s.streams.insert(resource_id, DynStream { name, tenant, resource_id, partitions, settings });
        }
        for _ in 0..count(b)? {
            let (name, tenant) = (get_str(b)?, get_str(b)?);
            need(b, 16)?;
            let (resource_id, group) = (b.get_u64_le(), b.get_u64_le());
            let voters = get_nodes(b)?;
            need(b, 8)?;
            let ack_timeout_ms = b.get_u64_le();
            let limits = get_limits(b)?;
            s.queues.insert(resource_id, DynQueue { name, tenant, resource_id, group, voters, ack_timeout_ms, limits });
        }
        for _ in 0..count(b)? {
            let (name, tenant) = (get_str(b)?, get_str(b)?);
            need(b, 9)?;
            let resource_id = b.get_u64_le();
            let kind = ExchangeKind::from_code(b.get_u8()).ok_or("unknown exchange kind")?;
            s.exchanges.insert(resource_id, DynExchange { name, tenant, resource_id, kind });
        }
        for _ in 0..count(b)? {
            need(b, 12)?;
            let x = b.get_u64_le();
            let mut list = Vec::new();
            for _ in 0..b.get_u32_le() {
                list.push(get_binding(b)?);
            }
            s.bindings.insert(x, list);
        }
        for _ in 0..count(b)? {
            need(b, 12)?;
            let id = b.get_u64_le();
            s.deleted.insert(id, Tombstone { groups: b.get_u32_le(), at: 0 });
        }
        for _ in 0..count(b)? {
            let name = get_str(b)?;
            s.users.insert(name, UserCredentials { sha512: get_credential(b)?, sha256: None });
        }
        for _ in 0..count(b)? {
            s.tenants.insert(get_str(b)?);
        }
        for _ in 0..count(b)? {
            s.deleted_tenants.insert(get_str(b)?);
        }
        s.bindings_of_roles = get_role_bindings(b)?.into_iter().collect();
        for _ in 0..count(b)? {
            need(b, 8)?;
            let id = b.get_u64_le();
            let (peer, client) = (get_str(b)?, get_str(b)?);
            s.nodes.insert(id, NodeMeta { peer, client, zone: String::new() });
        }
        s.draining = get_nodes(b)?.into_iter().collect();
        s.gone = get_nodes(b)?.into_iter().collect();
        for map in [&mut s.targets, &mut s.settled] {
            for _ in 0..count(b)? {
                need(b, 8)?;
                let g = b.get_u64_le();
                map.insert(g, get_nodes(b)?);
            }
        }
        for _ in 0..count(b)? {
            need(b, 8)?;
            let g = b.get_u64_le();
            s.left.insert(g, get_nodes(b)?.into_iter().collect());
        }
        for _ in 0..count(b)? {
            need(b, 8)?;
            let g = b.get_u64_le();
            s.initial.insert(g, get_nodes(b)?);
        }
        for _ in 0..count(b)? {
            need(b, 16)?;
            let g = b.get_u64_le();
            s.target_at.insert(g, b.get_u64_le());
        }
        if b.has_remaining() {
            for _ in 0..count(b)? {
                need(b, 16)?;
                let g = b.get_u64_le();
                s.pins.insert(g, b.get_u64_le());
            }
        }
        if b.has_remaining() {
            for _ in 0..count(b)? {
                need(b, 8)?;
                let id = b.get_u64_le();
                let stream = s.streams.get_mut(&id).ok_or("compaction settings of an unknown stream")?;
                get_compaction(b, &mut stream.settings)?;
            }
        }
        if b.has_remaining() {
            for _ in 0..count(b)? {
                let t = get_str(b)?;
                need(b, 8)?;
                s.incarnations.insert(t, b.get_u64_le());
            }
        }
        if b.has_remaining() {
            for _ in 0..count(b)? {
                let subject = get_subject(b)?;
                need(b, 8)?;
                s.revocations.insert(subject, b.get_u64_le());
            }
        }
        if b.has_remaining() {
            for _ in 0..count(b)? {
                need(b, 8)?;
                let id = b.get_u64_le();
                s.queues.get_mut(&id).ok_or("single active consumer of an unknown queue")?.limits.single_active = true;
            }
        }
        if b.has_remaining() {
            for _ in 0..count(b)? {
                need(b, 9)?;
                let id = b.get_u64_le();
                let levels = b.get_u8();
                s.queues.get_mut(&id).ok_or("priority levels of an unknown queue")?.limits.priority_levels = levels;
            }
        }
        if b.has_remaining() {
            for _ in 0..count(b)? {
                let cert = get_cert_key(b)?;
                need(b, 16)?;
                let (not_after_ms, at_ms) = (b.get_u64_le(), b.get_u64_le());
                s.revoked_certs.insert(cert, RevokedCert { not_after_ms, at_ms, reason: get_str(b)? });
            }
        }
        if b.has_remaining() {
            for _ in 0..count(b)? {
                let cert = get_cert_key(b)?;
                s.certs.insert(cert, get_seen(b)?);
            }
        }
        if b.has_remaining() {
            for _ in 0..count(b)? {
                need(b, 32)?;
                let mut id = [0u8; 32];
                b.copy_to_slice(&mut id);
                s.cert_requests.insert(id, get_request(b)?);
            }
        }
        if b.has_remaining() {
            for _ in 0..count(b)? {
                need(b, 16)?;
                let id = b.get_u64_le();
                s.deleted.get_mut(&id).ok_or("the index of an unknown tombstone")?.at = b.get_u64_le();
            }
        }
        if b.has_remaining() {
            for _ in 0..count(b)? {
                need(b, 8)?;
                let id = b.get_u64_le();
                s.nodes.get_mut(&id).ok_or("the zone of an unknown node")?.zone = get_str(b)?;
            }
        }
        if b.has_remaining() {
            for _ in 0..count(b)? {
                need(b, 8)?;
                let g = b.get_u64_le();
                let off = s.moved_off.entry(g).or_default();
                for _ in 0..count(b)? {
                    need(b, 16)?;
                    let n = b.get_u64_le();
                    off.insert(n, b.get_u64_le());
                }
            }
        }
        if b.has_remaining() {
            for _ in 0..count(b)? {
                need(b, 16)?;
                let id = b.get_u64_le();
                let ms = b.get_u64_le();
                s.queues.get_mut(&id).ok_or("resume window of an unknown queue")?.limits.resume_window_ms = ms;
            }
        }
        if b.has_remaining() {
            for _ in 0..count(b)? {
                need(b, 12)?;
                let id = b.get_u64_le();
                s.replication.insert(id, b.get_u32_le());
            }
            for _ in 0..count(b)? {
                need(b, 8)?;
                s.placed.insert(b.get_u64_le());
            }
        }
        if b.has_remaining() {
            for _ in 0..count(b)? {
                need(b, 8)?;
                let id = b.get_u64_le();
                let length = get_length(b)?;
                s.queues.get_mut(&id).ok_or("length limit of an unknown queue")?.limits.length = length;
            }
        }
        if b.has_remaining() {
            for _ in 0..count(b)? {
                need(b, 8)?;
                s.disk_low.insert(b.get_u64_le());
            }
        }
        if b.has_remaining() {
            for _ in 0..count(b)? {
                let cert = get_cert_key(b)?;
                let principal = get_str(b)?;
                need(b, 8)?;
                let not_after_ms = b.get_u64_le();
                let renews = get_cert_key(b)?;
                s.renewed.insert(cert, RenewedCert { principal, not_after_ms, renews });
            }
        }
        if b.has_remaining() {
            need(b, 7)?;
            let set = b.get_u8() != 0;
            let version = b.get_u32_le();
            s.cluster_version = set.then_some(version);
            s.turns_held = b.get_u8() != 0;
            if b.get_u8() != 0 {
                need(b, 24)?;
                s.turn = Some(Turn { node: b.get_u64_le(), instance: b.get_u64_le(), since_ms: b.get_u64_le() });
            }
            for _ in 0..count(b)? {
                need(b, 8)?;
                let node = b.get_u64_le();
                let release = get_str(b)?;
                need(b, 8)?;
                s.versions.insert(node, NodeVersion { release, oldest: b.get_u32_le(), newest: b.get_u32_le() });
            }
        }
        if b.has_remaining() {
            for _ in 0..count(b)? {
                need(b, 8)?;
                let id = b.get_u64_le();
                let name = get_str(b)?;
                let owner = get_str(b)?;
                need(b, 48)?;
                let mut hash = [0u8; 32];
                b.copy_to_slice(&mut hash);
                let (created_at_ms, expires_at_ms) = (b.get_u64_le(), b.get_u64_le());
                let created_by = get_str(b)?;
                let t = StoredToken { name, owner, hash, created_at_ms, expires_at_ms, created_by, scram: None };
                s.tokens.insert(id, t);
            }
        }
        if b.has_remaining() {
            for _ in 0..count(b)? {
                need(b, 16)?;
                let id = b.get_u64_le();
                s.segment_ms.insert(id, b.get_u64_le());
            }
        }
        if b.has_remaining() {
            for _ in 0..count(b)? {
                let (tenant, prefix) = (get_str(b)?, get_str(b)?);
                need(b, 9)?;
                let bytes = b.get_u64_le();
                let flags = b.get_u8();
                let q = Quota { bytes, by_cluster_admin: flags & 1 != 0, full: flags & 2 != 0 };
                s.quotas.insert((tenant, prefix), q);
            }
        }
        if b.has_remaining() {
            for _ in 0..count(b)? {
                let tenant = get_str(b)?;
                let subject = get_opt_subject(b)?;
                let (in_bps, out_bps, by_cluster_admin) = get_rate(b)?;
                s.rates.insert((tenant, subject), Rate { in_bps, out_bps, by_cluster_admin });
            }
            for _ in 0..count(b)? {
                let subject = get_opt_subject(b)?;
                need(b, 4)?;
                s.connection_limits.insert(subject, b.get_u32_le());
            }
        }
        if b.has_remaining() {
            need(b, 16)?;
            s.audit_copied = b.get_u64_le();
            s.audit_copied_at = b.get_u64_le();
        }
        if b.has_remaining() {
            for _ in 0..count(b)? {
                need(b, 8)?;
                let id = b.get_u64_le();
                let mut configs = BTreeMap::new();
                for _ in 0..count(b)? {
                    configs.insert(get_str(b)?, get_str(b)?);
                }
                s.kafka_configs.insert(id, configs);
            }
        }
        if b.has_remaining() {
            for _ in 0..count(b)? {
                let tenant = get_str(b)?;
                s.acls.insert(tenant, Acls { acls: get_acls(b)?.into_iter().collect() });
            }
        }
        if b.has_remaining() {
            for _ in 0..count(b)? {
                let name = get_str(b)?;
                let c = get_credential(b)?;
                s.users.get_mut(&name).ok_or("a SHA-256 credential of a user without one")?.sha256 = Some(c);
            }
        }
        if b.has_remaining() {
            for _ in 0..count(b)? {
                need(b, 8)?;
                let id = b.get_u64_le();
                let c = TokenScram { sha256: get_credential(b)?, sha512: get_credential(b)? };
                s.tokens.get_mut(&id).ok_or("SCRAM credentials of a token that is not there")?.scram =
                    Some(Box::new(c));
            }
        }
        if b.has_remaining() {
            need(b, 1)?;
            match b.get_u8() {
                0 => {}
                1 => {
                    need(b, 32)?;
                    let mut key = [0; 32];
                    b.copy_to_slice(&mut key);
                    s.scram_salt_key = Some(SaltKey::from_bytes(key));
                }
                _ => return Err("bad salt key flag".into()),
            }
        }
        if b.has_remaining() {
            for _ in 0..count(b)? {
                need(b, 8)?;
                let g = b.get_u64_le();
                if !s.pins.contains_key(&g) {
                    return Err("a releasing pin that is no pin".into());
                }
                s.releasing_pins.insert(g);
            }
        }
        if b.has_remaining() {
            for _ in 0..count(b)? {
                let key = (get_str(b)?, get_str(b)?);
                let configs = get_str_map(b)?;
                if configs.is_empty() {
                    return Err("a group with no configs".into());
                }
                s.group_configs.insert(key, configs);
            }
        }
        if b.has_remaining() {
            for _ in 0..count(b)? {
                need(b, 8)?;
                let id = b.get_u64_le();
                if !s.streams.contains_key(&id) {
                    return Err("an offsets stream that is no stream".into());
                }
                s.offsets_streams.insert(id);
            }
        }
        if b.has_remaining() {
            return Err("metadata state has trailing bytes".into());
        }
        Ok(s)
    }
}

/// The record for `change`, as an internal control batch.
pub(crate) fn record(change: &Change) -> Bytes {
    lotse_record::internal_control_batch(lotse_record::InternalControl::Metadata, &change_bytes(change))
        .expect("one record")
}

/// The record's payload, as [`MetadataState::apply`] takes it.
#[cfg(test)]
pub(crate) fn record_payload(change: &Change) -> Bytes {
    change_bytes(change)
}

fn change_bytes(change: &Change) -> Bytes {
    let mut b = BytesMut::new();
    b.put_u8(VERSION);
    match change {
        Change::CreateStream { name, tenant, partitions, settings } => {
            b.put_u8(0);
            put_str(&mut b, name);
            put_str(&mut b, tenant);
            b.put_u32_le(partitions.len() as u32);
            for voters in partitions {
                put_nodes(&mut b, voters);
            }
            put_settings(&mut b, settings);
            if settings.has_compaction() {
                put_compaction(&mut b, settings);
            }
        }
        Change::CreateQueue { name, tenant, voters, ack_timeout_ms, limits } => {
            b.put_u8(1);
            put_str(&mut b, name);
            put_str(&mut b, tenant);
            put_nodes(&mut b, voters);
            b.put_u64_le(*ack_timeout_ms);
            put_limits(&mut b, limits);
            // A trailing flag byte only when a flag is set, then what the
            // flags say comes: older records read as before.
            put_flags(&mut b, limits);
        }
        Change::DeclareExchange { name, tenant, kind } => {
            b.put_u8(2);
            put_str(&mut b, name);
            put_str(&mut b, tenant);
            b.put_u8(kind.code());
        }
        Change::Bind { exchange_id, binding } | Change::Unbind { exchange_id, binding } => {
            b.put_u8(if matches!(change, Change::Bind { .. }) { 3 } else { 4 });
            b.put_u64_le(*exchange_id);
            put_binding(&mut b, binding);
        }
        Change::Delete { resource_id } => {
            b.put_u8(5);
            b.put_u64_le(*resource_id);
        }
        Change::AlterQueue { resource_id, change } => {
            b.put_u8(6);
            b.put_u64_le(*resource_id);
            let mask = u8::from(change.ack_timeout_ms.is_some())
                | u8::from(change.max_deliveries.is_some()) << 1
                | u8::from(change.message_ttl_ms.is_some()) << 2
                | u8::from(change.dead_letter.is_some()) << 3
                | u8::from(change.single_active.is_some()) << 4
                | u8::from(change.priority_levels.is_some()) << 5
                | u8::from(change.resume_window_ms.is_some()) << 6
                | u8::from(change.changes_length()) << 7;
            b.put_u8(mask);
            b.put_u64_le(change.ack_timeout_ms.unwrap_or(0));
            b.put_u32_le(change.max_deliveries.unwrap_or(0));
            b.put_u64_le(change.message_ttl_ms.unwrap_or(0));
            b.put_u64_le(change.dead_letter.unwrap_or(0));
            if let Some(on) = change.single_active {
                b.put_u8(u8::from(on));
            }
            if let Some(n) = change.priority_levels {
                b.put_u8(n);
            }
            if let Some(ms) = change.resume_window_ms {
                b.put_u64_le(ms);
            }
            // Bit 7: a second mask for the length limit (ADR 0118), then
            // what it says comes.
            if change.changes_length() {
                let more = u8::from(change.max_length.is_some())
                    | u8::from(change.max_length_bytes.is_some()) << 1
                    | u8::from(change.overflow.is_some()) << 2;
                b.put_u8(more);
                if let Some(n) = change.max_length {
                    b.put_u64_le(n);
                }
                if let Some(n) = change.max_length_bytes {
                    b.put_u64_le(n);
                }
                if let Some(o) = change.overflow {
                    b.put_u8(o.code());
                }
            }
        }
        Change::AlterStream { resource_id, change } => {
            b.put_u8(11);
            b.put_u64_le(*resource_id);
            let mut slots = vec![change.retention_ms, change.retention_bytes];
            if change.has_compaction() {
                slots.push(change.cleanup.map(|c| c.map(Cleanup::code)));
                slots.push(change.delete_retention_ms);
            }
            for v in slots {
                match v {
                    None => b.put_u8(0),
                    Some(None) => b.put_u8(1),
                    Some(Some(v)) => {
                        b.put_u8(2);
                        b.put_i64_le(v);
                    }
                }
            }
        }
        Change::AddNode { id, peer, client, zone } => {
            b.put_u8(12);
            b.put_u64_le(*id);
            put_str(&mut b, peer);
            put_str(&mut b, client);
            // Only when set: a node without zones writes what older nodes read.
            if !zone.is_empty() {
                put_str(&mut b, zone);
            }
        }
        Change::DrainNode { id } => {
            b.put_u8(13);
            b.put_u64_le(*id);
        }
        Change::ForgetNode { id } => {
            b.put_u8(14);
            b.put_u64_le(*id);
        }
        Change::SetVoters { group, voters } => {
            b.put_u8(15);
            b.put_u64_le(*group);
            put_nodes(&mut b, voters);
        }
        Change::Settled { group, voters } => {
            b.put_u8(16);
            b.put_u64_le(*group);
            put_nodes(&mut b, voters);
        }
        Change::PinLeader { group, node, releases } => {
            b.put_u8(17);
            b.put_u64_le(*group);
            // 0 an unpin, 1 a pin, 2 a releasing pin (ADR 0160), which a
            // release that reads only `!= 0` takes as a pin.
            b.put_u8(match (node, releases) {
                (None, _) => 0,
                (Some(_), false) => 1,
                (Some(_), true) => 2,
            });
            b.put_u64_le(node.unwrap_or(0));
        }
        Change::ReleasePin { group, node } => {
            b.put_u8(52);
            b.put_u64_le(*group);
            b.put_u64_le(*node);
        }
        Change::SetQuota { tenant, prefix, bytes, by_cluster_admin } => {
            b.put_u8(38);
            put_str(&mut b, tenant);
            put_str(&mut b, prefix);
            b.put_u8(u8::from(bytes.is_some()) | u8::from(*by_cluster_admin) << 1);
            if let Some(n) = bytes {
                b.put_u64_le(*n);
            }
        }
        Change::SetRate { tenant, subject, in_bps, out_bps, by_cluster_admin } => {
            b.put_u8(40);
            put_str(&mut b, tenant);
            put_opt_subject(&mut b, subject.as_ref());
            put_rate(&mut b, *in_bps, *out_bps, *by_cluster_admin);
        }
        Change::ScramSaltKey { key } => {
            b.put_u8(51);
            b.put_slice(key.as_bytes());
        }
        Change::AlterRate { tenant, subject, directions, in_bps, out_bps, by_cluster_admin } => {
            b.put_u8(49);
            put_str(&mut b, tenant);
            put_opt_subject(&mut b, subject.as_ref());
            b.put_u8(*directions);
            put_rate(&mut b, *in_bps, *out_bps, *by_cluster_admin);
        }
        Change::SetConnectionLimit { subject, max } => {
            b.put_u8(41);
            put_opt_subject(&mut b, subject.as_ref());
            b.put_u8(u8::from(max.is_some()));
            b.put_u32_le(max.unwrap_or(0));
        }
        Change::QuotaFull { tenant, prefix, full } => {
            b.put_u8(39);
            put_str(&mut b, tenant);
            put_str(&mut b, prefix);
            b.put_u8(u8::from(*full));
        }
        Change::SetSegmentMs { resource_id, ms } => {
            b.put_u8(37);
            b.put_u64_le(*resource_id);
            b.put_u64_le(*ms);
        }
        Change::SetReplication { resource_id, replication } => {
            b.put_u8(25);
            b.put_u64_le(*resource_id);
            b.put_u32_le(*replication);
        }
        Change::RenewCertificate { cert, principal, not_before_ms, not_after_ms, renews, at_ms } => {
            b.put_u8(29);
            put_cert_key(&mut b, cert);
            put_str(&mut b, principal);
            b.put_u64_le(*not_before_ms);
            b.put_u64_le(*not_after_ms);
            put_cert_key(&mut b, renews);
            b.put_u64_le(*at_ms);
        }
        Change::DiskLow { node, low } => {
            b.put_u8(28);
            b.put_u64_le(*node);
            b.put_u8(u8::from(*low));
        }
        Change::ReportVersion { node, release, oldest, newest, cluster_default } => {
            b.put_u8(30);
            b.put_u64_le(*node);
            put_str(&mut b, release);
            b.put_u32_le(*oldest);
            b.put_u32_le(*newest);
            b.put_u8(u8::from(cluster_default.is_some()));
            b.put_u32_le(cluster_default.unwrap_or(0));
        }
        Change::ClaimTurn { node, instance, at_ms } => {
            b.put_u8(31);
            b.put_u64_le(*node);
            b.put_u64_le(*instance);
            b.put_u64_le(*at_ms);
        }
        Change::ReleaseTurn { node } => {
            b.put_u8(32);
            b.put_u64_le(*node);
        }
        Change::SetClusterVersion { version } => {
            b.put_u8(33);
            b.put_u32_le(*version);
        }
        Change::HoldTurns { held } => {
            b.put_u8(34);
            b.put_u8(u8::from(*held));
        }
        Change::CreateToken { id, name, owner, hash, created_at_ms, expires_at_ms, created_by, scram } => {
            // A Kafka token's is a new format (ADR 0159): tag 50, the same
            // fields, then its two credentials.
            b.put_u8(if scram.is_some() { 50 } else { 35 });
            b.put_u64_le(*id);
            put_str(&mut b, name);
            put_str(&mut b, owner);
            b.put_slice(hash);
            b.put_u64_le(*created_at_ms);
            b.put_u64_le(*expires_at_ms);
            put_str(&mut b, created_by);
            if let Some(c) = scram {
                put_credential(&mut b, &c.sha256);
                put_credential(&mut b, &c.sha512);
            }
        }
        Change::RevokeToken { id } => {
            b.put_u8(36);
            b.put_u64_le(*id);
        }
        Change::Attributed { by, before, tenant, resource, change } => {
            b.put_u8(42);
            put_str(&mut b, &by.principal);
            put_opt_str(&mut b, by.mechanism.as_deref());
            put_opt_str(&mut b, by.group.as_deref());
            put_str(&mut b, before);
            put_str(&mut b, tenant);
            put_str(&mut b, resource);
            put_bytes(&mut b, &change_bytes(change));
        }
        Change::AuditCopied { index } => {
            b.put_u8(43);
            b.put_u64_le(*index);
        }
        Change::CreateTopic { name, tenant, partitions, settings, segment_ms, kafka_configs } => {
            b.put_u8(44);
            put_str(&mut b, name);
            put_str(&mut b, tenant);
            b.put_u32_le(partitions.len() as u32);
            for voters in partitions {
                put_nodes(&mut b, voters);
            }
            put_settings(&mut b, settings);
            put_compaction(&mut b, settings);
            b.put_u64_le(*segment_ms);
            b.put_u32_le(kafka_configs.len() as u32);
            for (name, value) in kafka_configs {
                put_str(&mut b, name);
                put_str(&mut b, value);
            }
        }
        Change::AlterTopic { resource_id, change, segment_ms, kafka_configs } => {
            b.put_u8(45);
            b.put_u64_le(*resource_id);
            let cleanup = change.cleanup.map(|c| c.map(Cleanup::code));
            for v in [change.retention_ms, change.retention_bytes, cleanup, change.delete_retention_ms] {
                put_setting_change(&mut b, v);
            }
            put_setting_change(&mut b, segment_ms.map(|ms| Some(ms as i64)));
            b.put_u32_le(kafka_configs.len() as u32);
            for (name, value) in kafka_configs {
                put_str(&mut b, name);
                b.put_u8(u8::from(value.is_some()));
                if let Some(v) = value {
                    put_str(&mut b, v);
                }
            }
        }
        Change::AddAcls { tenant, acls } => {
            b.put_u8(46);
            put_str(&mut b, tenant);
            put_acls(&mut b, acls.iter());
        }
        Change::RemoveAcls { tenant, acls } => {
            b.put_u8(47);
            put_str(&mut b, tenant);
            put_acls(&mut b, acls.iter());
        }
        Change::CreateOffsetsStream { tenant, partitions } => {
            b.put_u8(54);
            put_str(&mut b, tenant);
            b.put_u32_le(partitions.len() as u32);
            for voters in partitions {
                put_nodes(&mut b, voters);
            }
        }
        Change::AlterGroupConfig { tenant, group, configs } => {
            b.put_u8(53);
            put_str(&mut b, tenant);
            put_str(&mut b, group);
            b.put_u32_le(configs.len() as u32);
            for (name, value) in configs {
                put_str(&mut b, name);
                // Whether it is set, then its value.
                b.put_u8(u8::from(value.is_some()));
                if let Some(v) = value {
                    put_str(&mut b, v);
                }
            }
        }
        Change::AlterScram { user, hash, credential } => {
            b.put_u8(48);
            put_str(&mut b, user);
            // Kafka's mechanism numbers: 1 SCRAM-SHA-256, 2 SCRAM-SHA-512.
            b.put_u8(scram_code(*hash));
            b.put_u8(u8::from(credential.is_some()));
            if let Some(c) = credential {
                put_credential(&mut b, c);
            }
        }
        Change::Reassign { group, voters } => {
            b.put_u8(26);
            b.put_u64_le(*group);
            put_nodes(&mut b, voters);
        }
        Change::AddPartitions { resource_id, partitions } => {
            b.put_u8(19);
            b.put_u64_le(*resource_id);
            b.put_u32_le(partitions.len() as u32);
            for voters in partitions {
                put_nodes(&mut b, voters);
            }
        }
        Change::RevokeSessions { subject, before_ms } => {
            b.put_u8(18);
            put_subject(&mut b, subject);
            b.put_u64_le(*before_ms);
        }
        Change::RecordCertificates { seen, at_ms } => {
            b.put_u8(21);
            b.put_u64_le(*at_ms);
            b.put_u32_le(seen.len() as u32);
            for (cert, c) in seen {
                put_cert_key(&mut b, cert);
                put_seen(&mut b, c);
            }
        }
        Change::RequestCertificate { id, principal, csr, requested_by, at_ms } => {
            b.put_u8(22);
            b.put_slice(id);
            b.put_u64_le(*at_ms);
            put_str(&mut b, principal);
            put_bytes(&mut b, csr);
            put_str(&mut b, requested_by);
        }
        Change::RequestOwnCertificate { id, principal, csr, at_ms } => {
            b.put_u8(27);
            b.put_slice(id);
            b.put_u64_le(*at_ms);
            put_str(&mut b, principal);
            put_bytes(&mut b, csr);
        }
        Change::ForgetDeleted { resource_ids } => {
            b.put_u8(24);
            b.put_u32_le(resource_ids.len() as u32);
            for id in resource_ids {
                b.put_u64_le(*id);
            }
        }
        Change::RecordCertificate { id, certificate, cert, not_before_ms, not_after_ms, at_ms } => {
            b.put_u8(23);
            b.put_slice(id);
            b.put_u64_le(*at_ms);
            b.put_u64_le(*not_before_ms);
            b.put_u64_le(*not_after_ms);
            put_cert_key(&mut b, cert);
            put_bytes(&mut b, certificate);
        }
        Change::RevokeCertificate { cert, not_after_ms, at_ms, reason } => {
            b.put_u8(20);
            put_cert_key(&mut b, cert);
            b.put_u64_le(*not_after_ms);
            b.put_u64_le(*at_ms);
            put_str(&mut b, reason);
        }
        Change::SetUser { user, credential, credential_256 } => {
            b.put_u8(7);
            put_str(&mut b, user);
            // 2: SHA-256's follows SHA-512's (ADR 0157), a flag a node
            // before 0.5 refuses, so the metadata leader writes it only
            // from cluster version 0.5.
            match (credential, credential_256) {
                (Some(c), Some(c256)) => {
                    b.put_u8(2);
                    put_credential(&mut b, c);
                    put_credential(&mut b, c256);
                }
                (Some(c), None) => {
                    b.put_u8(1);
                    put_credential(&mut b, c);
                }
                (None, _) => b.put_u8(0),
            }
        }
        Change::CreateTenant { name, incarnated } => {
            b.put_u8(8);
            put_str(&mut b, name);
            // Absent in records from before ADR 0069.
            if *incarnated {
                b.put_u8(1);
            }
        }
        Change::DeleteTenant { name } => {
            b.put_u8(9);
            put_str(&mut b, name);
        }
        Change::SetBindings { add, remove } => {
            b.put_u8(10);
            put_role_bindings(&mut b, add.iter());
            put_role_bindings(&mut b, remove.iter());
        }
    }
    b.freeze()
}

/// The change a metadata record's payload holds.
pub(crate) fn decode_record(payload: &[u8]) -> Result<Change, String> {
    decode_change(payload)
}

fn decode_change(mut b: &[u8]) -> Result<Change, String> {
    let b = &mut b;
    need(b, 2)?;
    if b.get_u8() != VERSION {
        return Err("metadata record has an unknown version".into());
    }
    let tag = b.get_u8();
    let change = match tag {
        0 => {
            let (name, tenant) = (get_str(b)?, get_str(b)?);
            let partitions = (0..count(b)?).map(|_| get_nodes(b)).collect::<Result<_, _>>()?;
            let mut settings = get_settings(b)?;
            if b.has_remaining() {
                get_compaction(b, &mut settings)?;
            }
            Change::CreateStream { name, tenant, partitions, settings }
        }
        1 => {
            let (name, tenant, voters) = (get_str(b)?, get_str(b)?, get_nodes(b)?);
            need(b, 8)?;
            let ack_timeout_ms = b.get_u64_le();
            let mut limits = get_limits(b)?;
            if b.has_remaining() {
                let flags = get_flags(b)?;
                (limits.single_active, limits.priority_levels, limits.resume_window_ms, limits.length) = flags;
            }
            Change::CreateQueue { name, tenant, voters, ack_timeout_ms, limits }
        }
        2 => {
            let (name, tenant) = (get_str(b)?, get_str(b)?);
            need(b, 1)?;
            let kind = ExchangeKind::from_code(b.get_u8()).ok_or("unknown exchange kind")?;
            Change::DeclareExchange { name, tenant, kind }
        }
        t @ (3 | 4) => {
            need(b, 8)?;
            let exchange_id = b.get_u64_le();
            let binding = get_binding(b)?;
            if t == 3 { Change::Bind { exchange_id, binding } } else { Change::Unbind { exchange_id, binding } }
        }
        5 => {
            need(b, 8)?;
            Change::Delete { resource_id: b.get_u64_le() }
        }
        6 => {
            need(b, 8 + 1 + 8 + 4 + 8 + 8)?;
            let resource_id = b.get_u64_le();
            let mask = b.get_u8();
            let (ack, max, ttl, dlq) = (b.get_u64_le(), b.get_u32_le(), b.get_u64_le(), b.get_u64_le());
            let mut change = QueueChange {
                ack_timeout_ms: (mask & 1 != 0).then_some(ack),
                max_deliveries: (mask & 2 != 0).then_some(max),
                message_ttl_ms: (mask & 4 != 0).then_some(ttl),
                dead_letter: (mask & 8 != 0).then_some(dlq),
                single_active: if mask & 16 != 0 { Some(get_flags(b)?.0) } else { None },
                priority_levels: if mask & 32 != 0 {
                    need(b, 1)?;
                    Some(b.get_u8())
                } else {
                    None
                },
                resume_window_ms: if mask & 64 != 0 {
                    need(b, 8)?;
                    Some(b.get_u64_le())
                } else {
                    None
                },
                ..QueueChange::default()
            };
            if mask & 128 != 0 {
                need(b, 1)?;
                let more = b.get_u8();
                if more == 0 || more > 7 {
                    return Err("unknown queue length change".into());
                }
                if more & 1 != 0 {
                    need(b, 8)?;
                    change.max_length = Some(b.get_u64_le());
                }
                if more & 2 != 0 {
                    need(b, 8)?;
                    change.max_length_bytes = Some(b.get_u64_le());
                }
                if more & 4 != 0 {
                    need(b, 1)?;
                    change.overflow = Some(get_overflow(b)?);
                }
            }
            Change::AlterQueue { resource_id, change }
        }
        7 => {
            let user = get_str(b)?;
            need(b, 1)?;
            let (credential, credential_256) = match b.get_u8() {
                0 => (None, None),
                1 => (Some(get_credential(b)?), None),
                2 => (Some(get_credential(b)?), Some(get_credential(b)?)),
                _ => return Err("bad credential flag".into()),
            };
            Change::SetUser { user, credential, credential_256 }
        }
        8 => {
            let name = get_str(b)?;
            let incarnated = match b.first() {
                None => false,
                Some(1) => {
                    b.advance(1);
                    true
                }
                Some(_) => return Err("unknown tenant record".into()),
            };
            Change::CreateTenant { name, incarnated }
        }
        9 => Change::DeleteTenant { name: get_str(b)? },
        10 => Change::SetBindings { add: get_role_bindings(b)?, remove: get_role_bindings(b)? },
        11 => {
            need(b, 8)?;
            let resource_id = b.get_u64_le();
            fn get(b: &mut &[u8]) -> Result<Option<Option<i64>>, String> {
                need(b, 1)?;
                match b.get_u8() {
                    0 => Ok(None),
                    1 => Ok(Some(None)),
                    2 => {
                        need(b, 8)?;
                        Ok(Some(Some(b.get_i64_le())))
                    }
                    _ => Err("unknown stream setting change".into()),
                }
            }
            let (retention_ms, retention_bytes) = (get(b)?, get(b)?);
            // Written only by nodes that know compaction.
            let (cleanup, delete_retention_ms) = if b.has_remaining() {
                let cleanup = match get(b)? {
                    Some(Some(c)) => Some(Some(Cleanup::from_code(c)?)),
                    Some(None) => Some(None),
                    None => None,
                };
                (cleanup, get(b)?)
            } else {
                (None, None)
            };
            let change = StreamChange { retention_ms, retention_bytes, cleanup, delete_retention_ms };
            Change::AlterStream { resource_id, change }
        }
        12 => {
            need(b, 8)?;
            let id = b.get_u64_le();
            let (peer, client) = (get_str(b)?, get_str(b)?);
            let zone = if b.has_remaining() { get_str(b)? } else { String::new() };
            Change::AddNode { id, peer, client, zone }
        }
        13 | 14 => {
            need(b, 8)?;
            let id = b.get_u64_le();
            if tag == 13 { Change::DrainNode { id } } else { Change::ForgetNode { id } }
        }
        15 | 16 => {
            need(b, 8)?;
            let group = b.get_u64_le();
            let voters = get_nodes(b)?;
            if tag == 15 { Change::SetVoters { group, voters } } else { Change::Settled { group, voters } }
        }
        17 => {
            need(b, 17)?;
            let group = b.get_u64_le();
            let flag = b.get_u8();
            if flag > 2 {
                return Err("bad pin flag".into());
            }
            let node = b.get_u64_le();
            Change::PinLeader { group, node: (flag != 0).then_some(node), releases: flag == 2 }
        }
        19 => {
            need(b, 8)?;
            let resource_id = b.get_u64_le();
            let partitions = (0..count(b)?).map(|_| get_nodes(b)).collect::<Result<_, _>>()?;
            Change::AddPartitions { resource_id, partitions }
        }
        21 => {
            need(b, 8)?;
            let at_ms = b.get_u64_le();
            let seen =
                (0..count(b)?).map(|_| Ok((get_cert_key(b)?, get_seen(b)?))).collect::<Result<Vec<_>, String>>()?;
            Change::RecordCertificates { seen, at_ms }
        }
        22 => {
            need(b, 40)?;
            let mut id = [0u8; 32];
            b.copy_to_slice(&mut id);
            let at_ms = b.get_u64_le();
            let principal = get_str(b)?;
            let csr = get_bytes(b)?.to_vec();
            Change::RequestCertificate { id, principal, csr, requested_by: get_str(b)?, at_ms }
        }
        23 => {
            need(b, 56)?;
            let mut id = [0u8; 32];
            b.copy_to_slice(&mut id);
            let (at_ms, not_before_ms, not_after_ms) = (b.get_u64_le(), b.get_u64_le(), b.get_u64_le());
            let cert = get_cert_key(b)?;
            let certificate = get_bytes(b)?.to_vec();
            Change::RecordCertificate { id, certificate, cert, not_before_ms, not_after_ms, at_ms }
        }
        20 => {
            let cert = get_cert_key(b)?;
            need(b, 16)?;
            let (not_after_ms, at_ms) = (b.get_u64_le(), b.get_u64_le());
            Change::RevokeCertificate { cert, not_after_ms, at_ms, reason: get_str(b)? }
        }
        18 => {
            let subject = get_subject(b)?;
            need(b, 8)?;
            Change::RevokeSessions { subject, before_ms: b.get_u64_le() }
        }
        24 => {
            let n = count(b)?;
            need(b, n as usize * 8)?;
            Change::ForgetDeleted { resource_ids: (0..n).map(|_| b.get_u64_le()).collect() }
        }
        25 => {
            need(b, 12)?;
            Change::SetReplication { resource_id: b.get_u64_le(), replication: b.get_u32_le() }
        }
        26 => {
            need(b, 8)?;
            let group = b.get_u64_le();
            Change::Reassign { group, voters: get_nodes(b)? }
        }
        27 => {
            need(b, 40)?;
            let mut id = [0u8; 32];
            b.copy_to_slice(&mut id);
            let at_ms = b.get_u64_le();
            let principal = get_str(b)?;
            Change::RequestOwnCertificate { id, principal, csr: get_bytes(b)?.to_vec(), at_ms }
        }
        28 => {
            need(b, 9)?;
            let node = b.get_u64_le();
            Change::DiskLow { node, low: b.get_u8() != 0 }
        }
        29 => {
            let cert = get_cert_key(b)?;
            let principal = get_str(b)?;
            need(b, 16)?;
            let (not_before_ms, not_after_ms) = (b.get_u64_le(), b.get_u64_le());
            let renews = get_cert_key(b)?;
            need(b, 8)?;
            Change::RenewCertificate { cert, principal, not_before_ms, not_after_ms, renews, at_ms: b.get_u64_le() }
        }
        30 => {
            need(b, 8)?;
            let node = b.get_u64_le();
            let release = get_str(b)?;
            need(b, 13)?;
            let (oldest, newest, set, default) = (b.get_u32_le(), b.get_u32_le(), b.get_u8() != 0, b.get_u32_le());
            Change::ReportVersion { node, release, oldest, newest, cluster_default: set.then_some(default) }
        }
        31 => {
            need(b, 24)?;
            Change::ClaimTurn { node: b.get_u64_le(), instance: b.get_u64_le(), at_ms: b.get_u64_le() }
        }
        32 => {
            need(b, 8)?;
            Change::ReleaseTurn { node: b.get_u64_le() }
        }
        33 => {
            need(b, 4)?;
            Change::SetClusterVersion { version: b.get_u32_le() }
        }
        34 => {
            need(b, 1)?;
            Change::HoldTurns { held: b.get_u8() != 0 }
        }
        tag @ (35 | 50) => {
            need(b, 8)?;
            let id = b.get_u64_le();
            let name = get_str(b)?;
            let owner = get_str(b)?;
            need(b, 48)?;
            let mut hash = [0u8; 32];
            b.copy_to_slice(&mut hash);
            let (created_at_ms, expires_at_ms) = (b.get_u64_le(), b.get_u64_le());
            let created_by = get_str(b)?;
            let scram = if tag == 50 {
                Some(Box::new(TokenScram { sha256: get_credential(b)?, sha512: get_credential(b)? }))
            } else {
                None
            };
            Change::CreateToken { id, name, owner, hash, created_at_ms, expires_at_ms, created_by, scram }
        }
        36 => {
            need(b, 8)?;
            Change::RevokeToken { id: b.get_u64_le() }
        }
        37 => {
            need(b, 16)?;
            Change::SetSegmentMs { resource_id: b.get_u64_le(), ms: b.get_u64_le() }
        }
        38 => {
            let (tenant, prefix) = (get_str(b)?, get_str(b)?);
            need(b, 1)?;
            let flags = b.get_u8();
            let bytes = if flags & 1 != 0 {
                need(b, 8)?;
                Some(b.get_u64_le())
            } else {
                None
            };
            Change::SetQuota { tenant, prefix, bytes, by_cluster_admin: flags & 2 != 0 }
        }
        39 => {
            let (tenant, prefix) = (get_str(b)?, get_str(b)?);
            need(b, 1)?;
            Change::QuotaFull { tenant, prefix, full: b.get_u8() != 0 }
        }
        40 => {
            let tenant = get_str(b)?;
            let subject = get_opt_subject(b)?;
            let (in_bps, out_bps, by_cluster_admin) = get_rate(b)?;
            Change::SetRate { tenant, subject, in_bps, out_bps, by_cluster_admin }
        }
        41 => {
            let subject = get_opt_subject(b)?;
            need(b, 5)?;
            let some = b.get_u8() != 0;
            let max = b.get_u32_le();
            Change::SetConnectionLimit { subject, max: some.then_some(max) }
        }
        42 => {
            let principal = get_str(b)?;
            let (mechanism, group) = (get_audit_opt_str(b)?, get_audit_opt_str(b)?);
            let before = get_str(b)?;
            let (tenant, resource) = (get_str(b)?, get_str(b)?);
            let change = decode_change(&get_bytes(b)?)?;
            if matches!(change, Change::Attributed { .. }) {
                return Err("an attributed metadata change inside another".into());
            }
            Change::Attributed {
                by: crate::audit::Actor { principal, mechanism, group },
                before,
                tenant,
                resource,
                change: Box::new(change),
            }
        }
        43 => {
            need(b, 8)?;
            Change::AuditCopied { index: b.get_u64_le() }
        }
        44 => {
            let (name, tenant) = (get_str(b)?, get_str(b)?);
            let partitions = (0..count(b)?).map(|_| get_nodes(b)).collect::<Result<_, _>>()?;
            let mut settings = get_settings(b)?;
            get_compaction(b, &mut settings)?;
            need(b, 8)?;
            let segment_ms = b.get_u64_le();
            let mut kafka_configs = BTreeMap::new();
            for _ in 0..count(b)? {
                kafka_configs.insert(get_str(b)?, get_str(b)?);
            }
            Change::CreateTopic { name, tenant, partitions, settings, segment_ms, kafka_configs }
        }
        45 => {
            need(b, 8)?;
            let resource_id = b.get_u64_le();
            let (retention_ms, retention_bytes) = (get_setting_change(b)?, get_setting_change(b)?);
            let cleanup = match get_setting_change(b)? {
                Some(Some(c)) => Some(Some(Cleanup::from_code(c)?)),
                Some(None) => Some(None),
                None => None,
            };
            let delete_retention_ms = get_setting_change(b)?;
            let segment_ms = match get_setting_change(b)? {
                None => None,
                Some(None) => Some(0),
                Some(Some(ms)) => Some(u64::try_from(ms).map_err(|_| "a negative segment age".to_string())?),
            };
            let mut kafka_configs = BTreeMap::new();
            for _ in 0..count(b)? {
                let name = get_str(b)?;
                need(b, 1)?;
                let value = if b.get_u8() != 0 { Some(get_str(b)?) } else { None };
                kafka_configs.insert(name, value);
            }
            let change = StreamChange { retention_ms, retention_bytes, cleanup, delete_retention_ms };
            Change::AlterTopic { resource_id, change, segment_ms, kafka_configs }
        }
        46 => Change::AddAcls { tenant: get_str(b)?, acls: get_acls(b)? },
        47 => Change::RemoveAcls { tenant: get_str(b)?, acls: get_acls(b)? },
        48 => {
            let user = get_str(b)?;
            need(b, 2)?;
            let hash = scram_hash(b.get_u8()).ok_or("unknown SCRAM mechanism")?;
            let credential = match b.get_u8() {
                0 => None,
                1 => Some(get_credential(b)?),
                _ => return Err("bad credential flag".into()),
            };
            Change::AlterScram { user, hash, credential }
        }
        49 => {
            let tenant = get_str(b)?;
            let subject = get_opt_subject(b)?;
            need(b, 1)?;
            let directions = b.get_u8();
            if !(1..=3).contains(&directions) {
                return Err("bad rate directions".into());
            }
            let (in_bps, out_bps, by_cluster_admin) = get_rate(b)?;
            Change::AlterRate { tenant, subject, directions, in_bps, out_bps, by_cluster_admin }
        }
        52 => {
            need(b, 16)?;
            Change::ReleasePin { group: b.get_u64_le(), node: b.get_u64_le() }
        }
        51 => {
            need(b, 32)?;
            let mut key = [0; 32];
            b.copy_to_slice(&mut key);
            Change::ScramSaltKey { key: SaltKey::from_bytes(key) }
        }
        53 => {
            let (tenant, group) = (get_str(b)?, get_str(b)?);
            let mut configs = BTreeMap::new();
            for _ in 0..count(b)? {
                let name = get_str(b)?;
                need(b, 1)?;
                let value = match b.get_u8() {
                    0 => None,
                    1 => Some(get_str(b)?),
                    _ => return Err("bad group config flag".into()),
                };
                configs.insert(name, value);
            }
            Change::AlterGroupConfig { tenant, group, configs }
        }
        54 => {
            let tenant = get_str(b)?;
            let partitions = (0..count(b)?).map(|_| get_nodes(b)).collect::<Result<_, _>>()?;
            Change::CreateOffsetsStream { tenant, partitions }
        }
        _ => return Err("unknown metadata change".into()),
    };
    if b.has_remaining() {
        return Err("metadata record has trailing bytes".into());
    }
    Ok(change)
}

/// Kafka ACL entries (ADR 0156): each field by Kafka's code or as text.
fn put_acls<'a>(b: &mut BytesMut, acls: impl ExactSizeIterator<Item = &'a Acl>) {
    b.put_u32_le(acls.len() as u32);
    for a in acls {
        b.put_u8(a.resource_type.code());
        put_str(b, &a.resource_name);
        b.put_u8(a.pattern.code());
        put_str(b, &a.principal);
        put_str(b, &a.host);
        b.put_u8(a.operation.code());
        b.put_u8(a.permission.code());
    }
}

fn get_acls(b: &mut &[u8]) -> Result<Vec<Acl>, String> {
    let code = |b: &mut &[u8]| -> Result<u8, String> {
        need(b, 1)?;
        Ok(b.get_u8())
    };
    let unknown = |what: &str, c: u8| format!("an ACL with an unknown {what} {c}");
    let mut acls = Vec::new();
    for _ in 0..count(b)? {
        let t = code(b)?;
        let resource_type = ResourceType::from_code(t).ok_or_else(|| unknown("resource type", t))?;
        let resource_name = get_str(b)?;
        let p = code(b)?;
        let pattern = PatternType::from_code(p).ok_or_else(|| unknown("pattern type", p))?;
        let (principal, host) = (get_str(b)?, get_str(b)?);
        let o = code(b)?;
        let operation = AclOperation::from_code(o).ok_or_else(|| unknown("operation", o))?;
        let m = code(b)?;
        let permission = Permission::from_code(m).ok_or_else(|| unknown("permission", m))?;
        acls.push(Acl { resource_type, resource_name, pattern, principal, host, operation, permission });
    }
    Ok(acls)
}

fn put_limits(b: &mut BytesMut, l: &QueueLimits) {
    b.put_u32_le(l.max_deliveries);
    b.put_u64_le(l.message_ttl_ms);
    b.put_u64_le(l.dead_letter);
}

fn get_limits(b: &mut &[u8]) -> Result<QueueLimits, String> {
    need(b, 20)?;
    Ok(QueueLimits {
        max_deliveries: b.get_u32_le(),
        message_ttl_ms: b.get_u64_le(),
        dead_letter: b.get_u64_le(),
        single_active: false,
        priority_levels: 0,
        resume_window_ms: 0,
        length: lotse_queue::LengthLimit::default(),
    })
}

/// A queue's flags, written only when one is set: bit 0 single active
/// consumer; bit 1 priority levels, whose count follows; bit 2 a resume
/// window, whose ms follow (ADR 0109); bit 3 a length limit, whose messages,
/// bytes and overflow follow (ADR 0118).
fn put_flags(b: &mut BytesMut, l: &QueueLimits) {
    let (levels, window) = (l.priority_levels, l.resume_window_ms);
    let length = l.length != lotse_queue::LengthLimit::default();
    let flags =
        u8::from(l.single_active) | u8::from(levels != 0) << 1 | u8::from(window != 0) << 2 | u8::from(length) << 3;
    if flags != 0 {
        b.put_u8(flags);
    }
    if levels != 0 {
        b.put_u8(levels);
    }
    if window != 0 {
        b.put_u64_le(window);
    }
    if length {
        put_length(b, &l.length);
    }
}

/// A length limit (ADR 0118): messages, bytes, overflow.
fn put_length(b: &mut BytesMut, l: &lotse_queue::LengthLimit) {
    b.put_u64_le(l.max_messages);
    b.put_u64_le(l.max_bytes);
    b.put_u8(l.overflow.code());
}

fn get_length(b: &mut &[u8]) -> Result<lotse_queue::LengthLimit, String> {
    need(b, 16)?;
    let (max_messages, max_bytes) = (b.get_u64_le(), b.get_u64_le());
    Ok(lotse_queue::LengthLimit { max_messages, max_bytes, overflow: get_overflow(b)? })
}

fn get_overflow(b: &mut &[u8]) -> Result<lotse_queue::Overflow, String> {
    need(b, 1)?;
    lotse_queue::Overflow::from_code(b.get_u8()).ok_or_else(|| "unknown queue overflow".to_string())
}

/// The flags [`put_flags`] writes; in an `AlterQueue` record only bit 0
/// is ever set.
fn get_flags(b: &mut &[u8]) -> Result<(bool, u8, u64, lotse_queue::LengthLimit), String> {
    need(b, 1)?;
    let flags = b.get_u8();
    if flags > 15 {
        return Err("unknown queue flags".into());
    }
    let levels = if flags & 2 != 0 {
        need(b, 1)?;
        b.get_u8()
    } else {
        0
    };
    let window = if flags & 4 != 0 {
        need(b, 8)?;
        b.get_u64_le()
    } else {
        0
    };
    let length = if flags & 8 != 0 { get_length(b)? } else { lotse_queue::LengthLimit::default() };
    Ok((flags & 1 != 0, levels, window, length))
}

fn need(b: &&[u8], n: usize) -> Result<(), String> {
    if b.remaining() < n { Err("metadata is truncated".into()) } else { Ok(()) }
}

/// Names and values, each a string, after their count.
fn put_str_map(b: &mut BytesMut, map: &BTreeMap<String, String>) {
    b.put_u32_le(map.len() as u32);
    for (name, value) in map {
        put_str(b, name);
        put_str(b, value);
    }
}

fn get_str_map(b: &mut &[u8]) -> Result<BTreeMap<String, String>, String> {
    let mut map = BTreeMap::new();
    for _ in 0..count(b)? {
        map.insert(get_str(b)?, get_str(b)?);
    }
    Ok(map)
}

fn count(b: &mut &[u8]) -> Result<u32, String> {
    need(b, 4)?;
    Ok(b.get_u32_le())
}

fn put_str(b: &mut BytesMut, s: &str) {
    b.put_u16_le(s.len() as u16);
    b.put_slice(s.as_bytes());
}

fn get_str(b: &mut &[u8]) -> Result<String, String> {
    need(b, 2)?;
    let n = usize::from(b.get_u16_le());
    need(b, n)?;
    let s = String::from_utf8(b[..n].to_vec()).map_err(|_| "a name is not UTF-8".to_string())?;
    b.advance(n);
    Ok(s)
}

fn put_opt_str(b: &mut BytesMut, v: Option<&str>) {
    match v {
        Some(v) => {
            b.put_u8(1);
            put_str(b, v);
        }
        None => b.put_u8(0),
    }
}

fn get_audit_opt_str(b: &mut &[u8]) -> Result<Option<String>, String> {
    need(b, 1)?;
    if b.get_u8() == 0 { Ok(None) } else { get_str(b).map(Some) }
}

fn put_bytes(b: &mut BytesMut, v: &[u8]) {
    b.put_u32_le(v.len() as u32);
    b.put_slice(v);
}

fn get_bytes(b: &mut &[u8]) -> Result<Bytes, String> {
    let n = count(b)? as usize;
    need(b, n)?;
    let v = Bytes::copy_from_slice(&b[..n]);
    b.advance(n);
    Ok(v)
}

/// A subject that may be absent: a presence byte, then the subject.
fn put_opt_subject(b: &mut BytesMut, subject: Option<&Subject>) {
    b.put_u8(u8::from(subject.is_some()));
    if let Some(subject) = subject {
        put_subject(b, subject);
    }
}

fn get_opt_subject(b: &mut &[u8]) -> Result<Option<Subject>, String> {
    need(b, 1)?;
    if b.get_u8() == 0 {
        return Ok(None);
    }
    get_subject(b).map(Some)
}

/// The rate `held` becomes when the `directions` named (1 in, 2 out) are set
/// to `in_bps` and `out_bps` and the others kept (ADR 0158).
pub(crate) fn merged_rate(
    held: Option<&Rate>,
    directions: u8,
    in_bps: Option<u64>,
    out_bps: Option<u64>,
) -> (Option<u64>, Option<u64>) {
    let in_bps = if directions & 1 != 0 { in_bps } else { held.and_then(|r| r.in_bps) };
    let out_bps = if directions & 2 != 0 { out_bps } else { held.and_then(|r| r.out_bps) };
    (in_bps, out_bps)
}

/// A rate: flags (1 in, 2 out, 4 set by a cluster admin), then each
/// direction present.
fn put_rate(b: &mut BytesMut, in_bps: Option<u64>, out_bps: Option<u64>, by_cluster_admin: bool) {
    b.put_u8(u8::from(in_bps.is_some()) | u8::from(out_bps.is_some()) << 1 | u8::from(by_cluster_admin) << 2);
    for n in [in_bps, out_bps].into_iter().flatten() {
        b.put_u64_le(n);
    }
}

fn get_rate(b: &mut &[u8]) -> Result<(Option<u64>, Option<u64>, bool), String> {
    need(b, 1)?;
    let flags = b.get_u8();
    let mut one = |bit: u8| -> Result<Option<u64>, String> {
        if flags & bit == 0 {
            return Ok(None);
        }
        need(b, 8)?;
        Ok(Some(b.get_u64_le()))
    };
    let in_bps = one(1)?;
    let out_bps = one(2)?;
    Ok((in_bps, out_bps, flags & 4 != 0))
}

fn put_role_bindings<'a>(b: &mut BytesMut, list: impl ExactSizeIterator<Item = &'a RoleBinding>) {
    b.put_u32_le(list.len() as u32);
    for r in list {
        let (kind, subject) = match &r.subject {
            Subject::User(u) => (0, u),
            Subject::Group(g) => (1, g),
        };
        b.put_u8(kind);
        put_str(b, subject);
        b.put_u8(r.role.code());
        put_str(b, &r.tenant);
        put_str(b, &r.prefix);
    }
}

fn get_role_bindings(b: &mut &[u8]) -> Result<Vec<RoleBinding>, String> {
    (0..count(b)?)
        .map(|_| {
            need(b, 1)?;
            let kind = b.get_u8();
            let subject = get_str(b)?;
            let subject = match kind {
                0 => Subject::User(subject),
                1 => Subject::Group(subject),
                _ => return Err("unknown subject kind".to_string()),
            };
            need(b, 1)?;
            let role = Role::from_code(b.get_u8()).ok_or("unknown role")?;
            Ok(RoleBinding { subject, role, tenant: get_str(b)?, prefix: get_str(b)? })
        })
        .collect()
}

/// Kafka's number for the SCRAM mechanism on `hash` (`ScramMechanism.type`).
pub(crate) fn scram_code(hash: ScramHash) -> u8 {
    match hash {
        ScramHash::Sha256 => 1,
        ScramHash::Sha512 => 2,
    }
}

/// The hash of Kafka's SCRAM mechanism number `code`; `None` for `UNKNOWN`
/// (0) and any other.
pub(crate) fn scram_hash(code: u8) -> Option<ScramHash> {
    match code {
        1 => Some(ScramHash::Sha256),
        2 => Some(ScramHash::Sha512),
        _ => None,
    }
}

fn put_credential(b: &mut BytesMut, c: &ScramCredential) {
    b.put_u32_le(c.iterations);
    put_bytes(b, &c.salt);
    put_bytes(b, &c.stored_key);
    put_bytes(b, &c.server_key);
}

fn get_credential(b: &mut &[u8]) -> Result<ScramCredential, String> {
    need(b, 4)?;
    let iterations = b.get_u32_le();
    let salt = get_bytes(b)?.to_vec();
    let stored_key = get_bytes(b)?.to_vec();
    Ok(ScramCredential { iterations, salt, stored_key, server_key: get_bytes(b)?.to_vec() })
}

/// What a change does to one setting: leaves it (0), resets it (1) or
/// sets it (2 and the value), as `AlterStream` writes it.
fn put_setting_change(b: &mut BytesMut, v: Option<Option<i64>>) {
    match v {
        None => b.put_u8(0),
        Some(None) => b.put_u8(1),
        Some(Some(v)) => {
            b.put_u8(2);
            b.put_i64_le(v);
        }
    }
}

fn get_setting_change(b: &mut &[u8]) -> Result<Option<Option<i64>>, String> {
    need(b, 1)?;
    match b.get_u8() {
        0 => Ok(None),
        1 => Ok(Some(None)),
        2 => {
            need(b, 8)?;
            Ok(Some(Some(b.get_i64_le())))
        }
        _ => Err("unknown stream setting change".into()),
    }
}

/// A setting: unset (the default) is `i64::MIN`.
fn put_settings(b: &mut BytesMut, s: &StreamSettings) {
    for v in [s.retention_ms, s.retention_bytes] {
        b.put_i64_le(v.unwrap_or(i64::MIN));
    }
}

fn get_settings(b: &mut &[u8]) -> Result<StreamSettings, String> {
    need(b, 16)?;
    let mut get = || Some(b.get_i64_le()).filter(|v| *v != i64::MIN);
    Ok(StreamSettings { retention_ms: get(), retention_bytes: get(), ..StreamSettings::default() })
}

/// The settings that came with compaction: unset is `i64::MIN`.
fn put_compaction(b: &mut BytesMut, s: &StreamSettings) {
    b.put_i64_le(s.cleanup.map_or(i64::MIN, Cleanup::code));
    b.put_i64_le(s.delete_retention_ms.unwrap_or(i64::MIN));
}

fn get_compaction(b: &mut &[u8], s: &mut StreamSettings) -> Result<(), String> {
    need(b, 16)?;
    let cleanup = b.get_i64_le();
    s.cleanup = if cleanup == i64::MIN { None } else { Some(Cleanup::from_code(cleanup)?) };
    s.delete_retention_ms = Some(b.get_i64_le()).filter(|v| *v != i64::MIN);
    Ok(())
}

/// A client certificate as revocation names it (ADR 0090): the issuer by the
/// SHA-256 of its name, and the serial.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) struct CertKey {
    pub(crate) issuer: [u8; 32],
    pub(crate) serial: Vec<u8>,
}

/// Most renewed certificates still valid that the state holds at once
/// (ADR 0123): each certificate has at most one, so this bounds a flood, not
/// normal use.
pub(crate) const MAX_RENEWED: usize = 4096;

/// Most live access tokens one owner holds (ADR 0133).
pub const MAX_TOKENS_PER_OWNER: usize = 50;

/// Most live access tokens the state holds at once (ADR 0133).
pub const MAX_TOKENS: usize = 10_000;

/// A certificate the renewal CA issued (ADR 0123).
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct RenewedCert {
    /// The principal it names.
    pub(crate) principal: String,
    /// Millisecond it stops being valid in, since the Unix epoch.
    pub(crate) not_after_ms: u64,
    /// The certificate it renews.
    pub(crate) renews: CertKey,
}

/// A revoked certificate, until it expires.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct RevokedCert {
    /// Milliseconds since the Unix epoch at which the certificate expires.
    pub(crate) not_after_ms: u64,
    /// The leader's clock when it was revoked.
    pub(crate) at_ms: u64,
    pub(crate) reason: String,
}

/// How long an inventory entry stays after its certificate ended: 30 days.
pub(crate) const CERT_KEEP_MS: u64 = 30 * 24 * 3_600_000;

/// A client certificate a node accepted (ADR 0091).
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct SeenCert {
    /// The principal it names.
    pub(crate) principal: String,
    pub(crate) not_before_ms: u64,
    pub(crate) not_after_ms: u64,
    /// When a node first accepted it, ms since the Unix epoch.
    pub(crate) first_seen_ms: u64,
    /// When a node last accepted it, as nodes report.
    pub(crate) last_seen_ms: u64,
}

fn put_seen(b: &mut BytesMut, c: &SeenCert) {
    put_str(b, &c.principal);
    b.put_u64_le(c.not_before_ms);
    b.put_u64_le(c.not_after_ms);
    b.put_u64_le(c.first_seen_ms);
    b.put_u64_le(c.last_seen_ms);
}

fn get_seen(b: &mut &[u8]) -> Result<SeenCert, String> {
    let principal = get_str(b)?;
    need(b, 32)?;
    Ok(SeenCert {
        principal,
        not_before_ms: b.get_u64_le(),
        not_after_ms: b.get_u64_le(),
        first_seen_ms: b.get_u64_le(),
        last_seen_ms: b.get_u64_le(),
    })
}

/// How long a certificate request waits for the CA holder: 7 days.
pub(crate) const REQUEST_TTL_MS: u64 = 7 * 24 * 3_600_000;

/// How long a signed request stays, for the requester to fetch the
/// certificate: 30 days after signing.
pub(crate) const SIGNED_KEEP_MS: u64 = 30 * 24 * 3_600_000;

/// A request for a client certificate (ADR 0092).
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct CertRequest {
    /// The principal the certificate will name.
    pub(crate) principal: String,
    /// The PKCS#10 signing request, DER.
    pub(crate) csr: Vec<u8>,
    /// Who asked.
    pub(crate) requested_by: String,
    /// The leader's clock when it was asked, ms since the Unix epoch.
    pub(crate) at_ms: u64,
    /// The answer, once the CA holder signed.
    pub(crate) signed: Option<SignedCert>,
}

impl CertRequest {
    /// Whether it is in the name of the one who asked (ADR 0119).
    pub(crate) fn own(&self) -> bool {
        self.principal == self.requested_by
    }

    /// Whether it waits for the CA holder at `now_ms`: unsigned and not
    /// lapsed.
    pub(crate) fn pending(&self, now_ms: u64) -> bool {
        self.signed.is_none() && self.at_ms.saturating_add(REQUEST_TTL_MS) >= now_ms
    }
}

/// The certificate the CA holder signed for a request.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct SignedCert {
    /// DER.
    pub(crate) certificate: Vec<u8>,
    /// The leader's clock when it was recorded.
    pub(crate) at_ms: u64,
}

fn put_request(b: &mut BytesMut, r: &CertRequest) {
    put_str(b, &r.principal);
    put_bytes(b, &r.csr);
    put_str(b, &r.requested_by);
    b.put_u64_le(r.at_ms);
    match &r.signed {
        None => b.put_u8(0),
        Some(s) => {
            b.put_u8(1);
            put_bytes(b, &s.certificate);
            b.put_u64_le(s.at_ms);
        }
    }
}

fn get_request(b: &mut &[u8]) -> Result<CertRequest, String> {
    let principal = get_str(b)?;
    let csr = get_bytes(b)?.to_vec();
    let requested_by = get_str(b)?;
    need(b, 9)?;
    let at_ms = b.get_u64_le();
    let signed = match b.get_u8() {
        0 => None,
        _ => {
            let certificate = get_bytes(b)?.to_vec();
            need(b, 8)?;
            Some(SignedCert { certificate, at_ms: b.get_u64_le() })
        }
    };
    Ok(CertRequest { principal, csr, requested_by, at_ms, signed })
}

fn put_cert_key(b: &mut BytesMut, k: &CertKey) {
    b.put_slice(&k.issuer);
    b.put_u16_le(k.serial.len() as u16);
    b.put_slice(&k.serial);
}

fn get_cert_key(b: &mut &[u8]) -> Result<CertKey, String> {
    need(b, 34)?;
    let mut issuer = [0u8; 32];
    b.copy_to_slice(&mut issuer);
    let n = usize::from(b.get_u16_le());
    need(b, n)?;
    let mut serial = vec![0u8; n];
    b.copy_to_slice(&mut serial);
    Ok(CertKey { issuer, serial })
}

fn put_subject(b: &mut BytesMut, subject: &Subject) {
    let (kind, name) = match subject {
        Subject::User(u) => (0, u),
        Subject::Group(g) => (1, g),
    };
    b.put_u8(kind);
    put_str(b, name);
}

fn get_subject(b: &mut &[u8]) -> Result<Subject, String> {
    need(b, 1)?;
    match b.get_u8() {
        0 => Ok(Subject::User(get_str(b)?)),
        1 => Ok(Subject::Group(get_str(b)?)),
        _ => Err("unknown subject kind".into()),
    }
}

fn put_nodes(b: &mut BytesMut, nodes: &[NodeId]) {
    b.put_u32_le(nodes.len() as u32);
    for n in nodes {
        b.put_u64_le(*n);
    }
}

fn get_nodes(b: &mut &[u8]) -> Result<Vec<NodeId>, String> {
    let n = count(b)? as usize;
    need(b, n.saturating_mul(8))?;
    Ok((0..n).map(|_| b.get_u64_le()).collect())
}

fn put_binding(b: &mut BytesMut, x: &Binding) {
    b.put_u64_le(x.queue_id);
    put_str(b, &x.key);
    b.put_u32_le(x.headers.len() as u32);
    for (k, v) in &x.headers {
        put_bytes(b, k);
        b.put_u8(u8::from(v.is_some()));
        if let Some(v) = v {
            put_bytes(b, v);
        }
    }
    b.put_u8(u8::from(x.match_all));
}

fn get_binding(b: &mut &[u8]) -> Result<Binding, String> {
    need(b, 8)?;
    let queue_id = b.get_u64_le();
    let key = get_str(b)?;
    let mut headers = Vec::new();
    for _ in 0..count(b)? {
        let k = get_bytes(b)?;
        need(b, 1)?;
        let v = if b.get_u8() != 0 { Some(get_bytes(b)?) } else { None };
        headers.push((k, v));
    }
    need(b, 1)?;
    Ok(Binding { queue_id, key, headers, match_all: b.get_u8() != 0 })
}

/// Chooses `replication` voters for each of `groups` new groups: each time
/// the nodes with the fewest groups, ties by node id. `load` counts groups
/// per node so far and is updated.
pub(crate) fn place(
    nodes: &[NodeId],
    load: &mut BTreeMap<NodeId, usize>,
    replication: usize,
    groups: usize,
) -> Vec<Vec<NodeId>> {
    (0..groups)
        .map(|_| {
            let mut order: Vec<NodeId> = nodes.to_vec();
            order.sort_by_key(|n| (load.get(n).copied().unwrap_or(0), *n));
            let chosen: Vec<NodeId> = order.into_iter().take(replication).collect();
            for n in &chosen {
                *load.entry(*n).or_default() += 1;
            }
            let mut sorted = chosen;
            sorted.sort_unstable();
            sorted
        })
        .collect()
}

/// Groups per node: configured ones (on every node) and runtime ones.
pub(crate) fn load(nodes: &[NodeId], configured: usize, state: &MetadataState) -> BTreeMap<NodeId, usize> {
    let mut load: BTreeMap<NodeId, usize> = nodes.iter().map(|n| (*n, configured)).collect();
    for (_, voters, _) in state.groups() {
        for v in voters {
            *load.entry(*v).or_default() += 1;
        }
    }
    load
}

#[cfg(test)]
mod tests;
