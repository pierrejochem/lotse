//! Request and response bodies, version 0.
//!
//! Data-path requests address resources only by the `u64` ids from
//! `Metadata`. Every partition in a response carries its own error code, so
//! a request can partly succeed.

use bytes::Bytes;

use crate::codec::{Reader, Writer};
use crate::{ApiKey, ApiVersionRange, DecodeError, ErrorCode};

/// Tag of [`LeaderHint`] in a partition response.
const TAG_LEADER_HINT: u64 = 0;

/// Tag of the tenant in a request that names a transactional or group id
/// (ADR 0062). Absent means [`DEFAULT_TENANT`].
const TAG_TENANT: u64 = 1;
/// A consumer group member's stable instance id (ADR 0072).
const TAG_INSTANCE: u64 = 2;
/// A consumer group member's subscription by pattern (ADR 0073).
const TAG_PATTERN: u64 = 3;
/// The producer id and epoch of a transactional ack (ADR 0075).
const TAG_PRODUCER: u64 = 2;
/// A subscription asks to hear that it became active (ADR 0076).
const TAG_NOTIFY_ACTIVE: u64 = 1;
/// A subscription waits as a standby (ADR 0076), next to the leader hint.
const TAG_STANDBY: u64 = 1;
/// The consumer a subscription resumes (ADR 0109).
const TAG_RESUME: u64 = 2;
/// The consumer id the leader gave a subscription (ADR 0109).
const TAG_CONSUMER: u64 = 2;
/// The messages a resuming consumer holds (ADR 0112).
const TAG_HELD: u64 = 3;
/// `VerifyTxn` asks the coordinator to add the partition (ADR 0155).
const TAG_VERIFY_ADD: u64 = 2;
/// The metadata index through which a node has removed the files of every
/// deleted resource (ADR 0100), in its `DescribeMetrics` answer.
const TAG_REMOVED_THROUGH: u64 = 1;
/// The members each group's leader heard from within an election timeout
/// (ADR 0117), in a node's `DescribeMetrics` answer.
const TAG_RESPONSIVE: u64 = 2;
/// A queue's ready messages per priority level and its subscriptions'
/// states (ADR 0120), in a node's `DescribeMetrics` answer.
const TAG_QUEUE_DETAILS: u64 = 3;
/// `DescribeMetrics`: per partition, when its oldest record was written and
/// its open transactions (ADR 0122).
const TAG_PARTITION_DETAILS: u64 = 4;
/// `DescribeMetrics`: the bytes each queue consumer holds (ADR 0122).
const TAG_IN_FLIGHT_BYTES: u64 = 5;
/// `DescribeMetrics`: the node's free disk limit and whether it is below it
/// (ADR 0122).
const TAG_DISK: u64 = 6;
/// `DescribeMetrics`: Kafka share groups on the partitions the node leads.
const TAG_SHARES: u64 = 7;
/// `DescribeMetrics`: the kind of each consumer group, in the groups' order.
const TAG_GROUP_KINDS: u64 = 8;
/// `DescribeSessions`: the access token a session signed in with.
const TAG_TOKEN_ID: u64 = 0;

/// The tenant that always exists, and the one a request means when it names
/// none.
pub const DEFAULT_TENANT: &str = "default";

/// Writes the tags of a request in `tenant`: none for the default tenant, so
/// such requests are as they were before tenants scoped ids.
fn put_tenant(w: &mut Writer, tenant: &str) {
    if tenant == DEFAULT_TENANT {
        w.no_tags();
    } else {
        let mut v = Writer::new();
        v.string(tenant);
        w.tags(&[(TAG_TENANT, v.finish())]);
    }
}

fn get_tenant(r: &mut Reader) -> Result<String, DecodeError> {
    let mut tenant = DEFAULT_TENANT.to_string();
    for (tag, value) in r.tags()? {
        if tag == TAG_TENANT {
            let mut v = Reader::new(value);
            tenant = v.string()?;
            v.finish()?;
        }
        // Unknown tags come from newer versions: skipped.
    }
    Ok(tenant)
}

/// Where a partition's leader is, sent with [`ErrorCode::NOT_LEADER`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct LeaderHint {
    /// The leader's node id.
    pub leader: u32,
    /// Its term.
    pub term: u64,
}

fn put_hint(w: &mut Writer, hint: Option<LeaderHint>) {
    match hint {
        Some(h) => {
            let mut v = Writer::new();
            v.u32(h.leader);
            v.u64(h.term);
            w.tags(&[(TAG_LEADER_HINT, v.finish())]);
        }
        None => w.no_tags(),
    }
}

fn get_hint(r: &mut Reader) -> Result<Option<LeaderHint>, DecodeError> {
    let mut hint = None;
    for (tag, value) in r.tags()? {
        if tag == TAG_LEADER_HINT {
            let mut v = Reader::new(value);
            hint = Some(LeaderHint { leader: v.u32()?, term: v.u64()? });
            v.finish()?;
        }
        // Unknown tags come from newer versions: skipped.
    }
    Ok(hint)
}

/// Kinds of resources in [`MetadataResponse`].
pub mod kind {
    /// A stream with partitions.
    pub const STREAM: u8 = 0;
    /// A queue: one partition, 0.
    pub const QUEUE: u8 = 1;
    /// An exchange: routes into queues, has no partitions.
    pub const EXCHANGE: u8 = 2;
}

/// The node's answer to `ApiVersions`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ApiVersionsResponse {
    /// Version range per API key.
    pub versions: Vec<ApiVersionRange>,
    /// Feature names.
    pub features: Vec<String>,
}

impl ApiVersionsResponse {
    pub(crate) fn put(&self, w: &mut Writer) {
        w.array(&self.versions, |w, v| {
            w.u16(v.api_key.0);
            w.u16(v.min);
            w.u16(v.max);
        });
        w.array(&self.features, |w, f| w.string(f));
        w.no_tags();
    }
    pub(crate) fn get(r: &mut Reader) -> Result<Self, DecodeError> {
        let versions =
            r.array(6, |r| Ok(ApiVersionRange { api_key: ApiKey(r.u16()?), min: r.u16()?, max: r.u16()? }))?;
        let features = r.array(2, Reader::string)?;
        r.tags()?;
        Ok(ApiVersionsResponse { versions, features })
    }
}

/// Asks for nodes and resources.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct MetadataRequest {
    /// Resource names; empty asks for all.
    pub names: Vec<String>,
}

impl MetadataRequest {
    pub(crate) fn put(&self, w: &mut Writer) {
        w.array(&self.names, |w, n| w.string(n));
        w.no_tags();
    }
    pub(crate) fn get(r: &mut Reader) -> Result<Self, DecodeError> {
        let names = r.array(2, Reader::string)?;
        r.tags()?;
        Ok(MetadataRequest { names })
    }
}

/// A broker node.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Broker {
    /// Node id.
    pub node_id: u32,
    /// Host clients connect to.
    pub host: String,
    /// Port clients connect to.
    pub port: u16,
    /// Rack, or empty.
    pub rack: String,
}

/// One partition of a resource.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PartitionMetadata {
    /// Partition number.
    pub partition: u32,
    /// Leader node, `0` if none is known.
    pub leader: u32,
    /// The leader's term.
    pub leader_term: u64,
    /// Voters of the partition's Raft group.
    pub voters: Vec<u32>,
    /// The node a cluster admin pinned its leader to (ADR 0065), 0 for
    /// none; tag 0 (ADR 0121).
    pub pinned_leader: u32,
    /// Whether a cluster admin placed it on named nodes (ADR 0115), so
    /// rebalancing and `replication.factor` leave it alone; tag 1.
    pub placed: bool,
}

/// Tag of a partition's pinned leader in a `Metadata` answer (ADR 0121).
const TAG_PINNED_LEADER: u64 = 0;
/// Tag of a placed partition in a `Metadata` answer: present, empty, when
/// it is placed (ADR 0121).
const TAG_PLACED: u64 = 1;

/// A resource.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ResourceMetadata {
    /// [`ErrorCode::UNKNOWN_RESOURCE`] for a name that does not exist.
    pub error: ErrorCode,
    /// Name.
    pub name: String,
    /// The tenant it belongs to; empty for a name that does not exist.
    pub tenant: String,
    /// Id used by data-path requests.
    pub resource_id: u64,
    /// [`kind`].
    pub kind: u8,
    /// Partitions.
    pub partitions: Vec<PartitionMetadata>,
    /// For an exchange: its type and bindings.
    pub exchange: Option<ExchangeMetadata>,
}

/// Types of exchanges in [`ExchangeMetadata`].
pub mod exchange_type {
    /// The binding key equals the routing key.
    pub const DIRECT: u8 = 0;
    /// `.`-separated words, `*` one word, `#` zero or more.
    pub const TOPIC: u8 = 1;
    /// Every bound queue.
    pub const FANOUT: u8 = 2;
    /// By message headers.
    pub const HEADERS: u8 = 3;
}

/// An exchange's type and bindings: clients route with them.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ExchangeMetadata {
    /// [`exchange_type`].
    pub exchange_type: u8,
    /// The bound queues.
    pub bindings: Vec<BindingMetadata>,
}

/// A queue bound to an exchange.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BindingMetadata {
    /// The queue.
    pub queue_id: u64,
    /// Matched against the routing key (direct, topic).
    pub binding_key: String,
    /// Headers to match (headers exchange); a `None` value is null.
    pub header_match: Vec<(Bytes, Option<Bytes>)>,
    /// All headers must match (`true`) or any one.
    pub match_all: bool,
}

/// Nodes and resources.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct MetadataResponse {
    /// Every broker node.
    pub brokers: Vec<Broker>,
    /// The resources asked for.
    pub resources: Vec<ResourceMetadata>,
}

impl MetadataResponse {
    pub(crate) fn put(&self, w: &mut Writer) {
        w.array(&self.brokers, |w, b| {
            w.u32(b.node_id);
            w.string(&b.host);
            w.u16(b.port);
            w.string(&b.rack);
            w.no_tags();
        });
        w.array(&self.resources, |w, res| {
            w.u16(res.error.0);
            w.string(&res.name);
            w.string(&res.tenant);
            w.u64(res.resource_id);
            w.u8(res.kind);
            w.array(&res.partitions, |w, p| {
                w.u32(p.partition);
                w.u32(p.leader);
                w.u64(p.leader_term);
                w.array(&p.voters, |w, v| w.u32(*v));
                let mut tags = Vec::new();
                if p.pinned_leader != 0 {
                    let mut v = Writer::new();
                    v.u32(p.pinned_leader);
                    tags.push((TAG_PINNED_LEADER, v.finish()));
                }
                if p.placed {
                    tags.push((TAG_PLACED, Bytes::new()));
                }
                w.tags(&tags);
            });
            w.u8(u8::from(res.exchange.is_some()));
            if let Some(x) = &res.exchange {
                w.u8(x.exchange_type);
                w.array(&x.bindings, |w, b| {
                    w.u64(b.queue_id);
                    w.string(&b.binding_key);
                    w.array(&b.header_match, |w, (k, v)| {
                        w.bytes(k);
                        w.u8(u8::from(v.is_some()));
                        if let Some(v) = v {
                            w.bytes(v);
                        }
                    });
                    w.u8(u8::from(b.match_all));
                    w.no_tags();
                });
            }
            w.no_tags();
        });
        w.no_tags();
    }
    pub(crate) fn get(r: &mut Reader) -> Result<Self, DecodeError> {
        let brokers = r.array(11, |r| {
            let b = Broker { node_id: r.u32()?, host: r.string()?, port: r.u16()?, rack: r.string()? };
            r.tags()?;
            Ok(b)
        })?;
        // error, name, tenant, id, kind, no partitions, no exchange, no tags.
        let resources = r.array(18, |r| {
            let (error, name, tenant) = (ErrorCode(r.u16()?), r.string()?, r.string()?);
            let (resource_id, kind) = (r.u64()?, r.u8()?);
            let partitions = r.array(18, |r| {
                let mut p = PartitionMetadata {
                    partition: r.u32()?,
                    leader: r.u32()?,
                    leader_term: r.u64()?,
                    voters: r.array(4, Reader::u32)?,
                    pinned_leader: 0,
                    placed: false,
                };
                for (tag, value) in r.tags()? {
                    match tag {
                        TAG_PINNED_LEADER => {
                            let mut v = Reader::new(value);
                            p.pinned_leader = v.u32()?;
                            v.finish()?;
                        }
                        TAG_PLACED => p.placed = true,
                        _ => {}
                    }
                }
                Ok(p)
            })?;
            let exchange = match r.u8()? {
                0 => None,
                _ => Some(ExchangeMetadata {
                    exchange_type: r.u8()?,
                    bindings: r.array(13, |r| {
                        let b = BindingMetadata {
                            queue_id: r.u64()?,
                            binding_key: r.string()?,
                            header_match: r.array(5, |r| {
                                let k = r.bytes()?;
                                let v = if r.u8()? != 0 { Some(r.bytes()?) } else { None };
                                Ok((k, v))
                            })?,
                            match_all: r.u8()? != 0,
                        };
                        r.tags()?;
                        Ok(b)
                    })?,
                }),
            };
            r.tags()?;
            Ok(ResourceMetadata { error, name, tenant, resource_id, kind, partitions, exchange })
        })?;
        r.tags()?;
        Ok(MetadataResponse { brokers, resources })
    }
}

/// A batch for one partition.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ProducePartition {
    /// Partition number.
    pub partition: u32,
    /// One record batch, as built by the producer.
    pub batch: Bytes,
}

/// Batches for one resource.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ProduceResource {
    /// Resource id.
    pub resource_id: u64,
    /// Its partitions.
    pub partitions: Vec<ProducePartition>,
}

/// Appends batches to stream partitions.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ProduceRequest {
    /// Transaction, if the batches belong to one.
    pub txn_id: Option<String>,
    /// The tenant the transactional id lives in (ADR 0062); sent as a tag,
    /// absent for [`DEFAULT_TENANT`].
    pub tenant: String,
    /// How long to wait for the quorum.
    pub timeout_ms: u32,
    /// The batches.
    pub resources: Vec<ProduceResource>,
}

impl ProduceRequest {
    pub(crate) fn put(&self, w: &mut Writer) {
        w.opt_string(self.txn_id.as_deref());
        w.u32(self.timeout_ms);
        w.array(&self.resources, |w, res| {
            w.u64(res.resource_id);
            w.array(&res.partitions, |w, p| {
                w.u32(p.partition);
                w.bytes(&p.batch);
                w.no_tags();
            });
            w.no_tags();
        });
        put_tenant(w, &self.tenant);
    }
    pub(crate) fn get(r: &mut Reader) -> Result<Self, DecodeError> {
        let (txn_id, timeout_ms) = (r.opt_string()?, r.u32()?);
        let resources = r.array(10, |r| {
            let resource_id = r.u64()?;
            let partitions = r.array(9, |r| {
                let p = ProducePartition { partition: r.u32()?, batch: r.bytes()? };
                r.tags()?;
                Ok(p)
            })?;
            r.tags()?;
            Ok(ProduceResource { resource_id, partitions })
        })?;
        let tenant = get_tenant(r)?;
        Ok(ProduceRequest { txn_id, tenant, timeout_ms, resources })
    }
}

/// The outcome for one partition.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ProducePartitionResponse {
    /// Partition number.
    pub partition: u32,
    /// Outcome.
    pub error: ErrorCode,
    /// Offset of the batch's first record.
    pub base_offset: u64,
    /// Append time, milliseconds since the epoch, or `-1`.
    pub append_ts: i64,
    /// Details for humans.
    pub error_msg: Option<String>,
    /// The leader, with [`ErrorCode::NOT_LEADER`].
    pub leader_hint: Option<LeaderHint>,
}

/// Outcomes for one resource.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ProduceResourceResponse {
    /// Resource id.
    pub resource_id: u64,
    /// Its partitions.
    pub partitions: Vec<ProducePartitionResponse>,
}

/// The node's answer to `Produce`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ProduceResponse {
    /// How long the client should wait before its next request.
    pub throttle_ms: u32,
    /// Per resource.
    pub resources: Vec<ProduceResourceResponse>,
}

impl ProduceResponse {
    pub(crate) fn put(&self, w: &mut Writer) {
        w.u32(self.throttle_ms);
        w.array(&self.resources, |w, res| {
            w.u64(res.resource_id);
            w.array(&res.partitions, |w, p| {
                w.u32(p.partition);
                w.u16(p.error.0);
                w.u64(p.base_offset);
                w.i64(p.append_ts);
                w.opt_string(p.error_msg.as_deref());
                put_hint(w, p.leader_hint);
            });
            w.no_tags();
        });
        w.no_tags();
    }
    pub(crate) fn get(r: &mut Reader) -> Result<Self, DecodeError> {
        let throttle_ms = r.u32()?;
        let resources = r.array(10, |r| {
            let resource_id = r.u64()?;
            let partitions = r.array(25, |r| {
                Ok(ProducePartitionResponse {
                    partition: r.u32()?,
                    error: ErrorCode(r.u16()?),
                    base_offset: r.u64()?,
                    append_ts: r.i64()?,
                    error_msg: r.opt_string()?,
                    leader_hint: get_hint(r)?,
                })
            })?;
            r.tags()?;
            Ok(ProduceResourceResponse { resource_id, partitions })
        })?;
        r.tags()?;
        Ok(ProduceResponse { throttle_ms, resources })
    }
}

/// Isolation levels for [`FetchRequest`].
pub mod isolation {
    /// Everything up to the high watermark.
    pub const UNCOMMITTED: u8 = 0;
    /// Up to the last stable offset; aborted transactions listed.
    pub const COMMITTED: u8 = 1;
}

/// Where to read in one partition.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FetchPartition {
    /// Partition number.
    pub partition: u32,
    /// First offset wanted.
    pub fetch_offset: u64,
    /// The leader term the client knows, or `0` not to check.
    pub leader_term: u64,
    /// Byte limit for this partition (at least one batch is returned).
    pub max_bytes: u32,
}

/// Partitions to read of one resource.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FetchResource {
    /// Resource id.
    pub resource_id: u64,
    /// Its partitions.
    pub partitions: Vec<FetchPartition>,
}

/// Reads batches from stream partitions, waiting up to `max_wait_ms` for at
/// least `min_bytes`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FetchRequest {
    /// Longest wait for `min_bytes`.
    pub max_wait_ms: u32,
    /// Bytes to wait for.
    pub min_bytes: u32,
    /// Byte limit for the whole response.
    pub max_bytes: u32,
    /// [`isolation`].
    pub isolation: u8,
    /// What to read.
    pub resources: Vec<FetchResource>,
    /// A follower may answer with the committed data it has instead of
    /// `NOT_LEADER` (ADR 0104). Tag 0.
    pub allow_follower: bool,
    /// The zone the client reads from, for a leader that points it at a
    /// replica there. Tag 1; absent encodes as no tag.
    pub zone: Option<String>,
}

/// Fetch: a follower may answer (ADR 0104).
const TAG_ALLOW_FOLLOWER: u64 = 0;
/// Fetch: the client's zone.
const TAG_FETCH_ZONE: u64 = 1;

impl FetchRequest {
    pub(crate) fn put(&self, w: &mut Writer) {
        w.u32(self.max_wait_ms);
        w.u32(self.min_bytes);
        w.u32(self.max_bytes);
        w.u8(self.isolation);
        w.array(&self.resources, |w, res| {
            w.u64(res.resource_id);
            w.array(&res.partitions, |w, p| {
                w.u32(p.partition);
                w.u64(p.fetch_offset);
                w.u64(p.leader_term);
                w.u32(p.max_bytes);
                w.no_tags();
            });
            w.no_tags();
        });
        // Ascending tag order, only what is set.
        let mut tags = Vec::new();
        if self.allow_follower {
            tags.push((TAG_ALLOW_FOLLOWER, Bytes::from_static(&[1])));
        }
        if let Some(zone) = &self.zone {
            let mut v = Writer::new();
            v.string(zone);
            tags.push((TAG_FETCH_ZONE, v.finish()));
        }
        w.tags(&tags);
    }
    pub(crate) fn get(r: &mut Reader) -> Result<Self, DecodeError> {
        let (max_wait_ms, min_bytes, max_bytes, isolation) = (r.u32()?, r.u32()?, r.u32()?, r.u8()?);
        let resources = r.array(10, |r| {
            let resource_id = r.u64()?;
            let partitions = r.array(25, |r| {
                let p = FetchPartition {
                    partition: r.u32()?,
                    fetch_offset: r.u64()?,
                    leader_term: r.u64()?,
                    max_bytes: r.u32()?,
                };
                r.tags()?;
                Ok(p)
            })?;
            r.tags()?;
            Ok(FetchResource { resource_id, partitions })
        })?;
        let mut allow_follower = false;
        let mut zone = None;
        for (tag, value) in r.tags()? {
            match tag {
                TAG_ALLOW_FOLLOWER => {
                    let mut v = Reader::new(value);
                    allow_follower = v.u8()? != 0;
                    v.finish()?;
                }
                TAG_FETCH_ZONE => {
                    let mut v = Reader::new(value);
                    zone = Some(v.string()?);
                    v.finish()?;
                }
                // Unknown tags come from newer versions: skipped.
                _ => continue,
            }
        }
        Ok(FetchRequest { max_wait_ms, min_bytes, max_bytes, isolation, resources, allow_follower, zone })
    }
}

/// A transaction aborted inside the returned range.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct AbortedTxn {
    /// Its producer.
    pub producer_id: u64,
    /// Its first offset.
    pub first_offset: u64,
}

/// What was read from one partition.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FetchPartitionResponse {
    /// Partition number.
    pub partition: u32,
    /// Outcome.
    pub error: ErrorCode,
    /// Offsets below this are committed.
    pub high_watermark: u64,
    /// Offsets below this are committed and not in an open transaction.
    pub last_stable_offset: u64,
    /// First offset still in the log.
    pub log_start_offset: u64,
    /// Aborted transactions in `records`, for `read_committed`.
    pub aborted_txns: Vec<AbortedTxn>,
    /// Whole record batches as stored, control batches included.
    pub records: Bytes,
    /// The leader, with [`ErrorCode::NOT_LEADER`].
    pub leader_hint: Option<LeaderHint>,
    /// A node in the client's zone that may serve this partition (tag 1).
    pub preferred_replica: Option<u32>,
}

/// Fetch partition response: the preferred replica.
const TAG_PREFERRED_REPLICA: u64 = 1;

/// What was read from one resource.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FetchResourceResponse {
    /// Resource id.
    pub resource_id: u64,
    /// Its partitions.
    pub partitions: Vec<FetchPartitionResponse>,
}

/// The node's answer to `Fetch`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FetchResponse {
    /// How long the client should wait before its next request.
    pub throttle_ms: u32,
    /// Per resource.
    pub resources: Vec<FetchResourceResponse>,
}

impl FetchResponse {
    pub(crate) fn put(&self, w: &mut Writer) {
        w.u32(self.throttle_ms);
        w.array(&self.resources, |w, res| {
            w.u64(res.resource_id);
            w.array(&res.partitions, |w, p| {
                w.u32(p.partition);
                w.u16(p.error.0);
                w.u64(p.high_watermark);
                w.u64(p.last_stable_offset);
                w.u64(p.log_start_offset);
                w.array(&p.aborted_txns, |w, a| {
                    w.u64(a.producer_id);
                    w.u64(a.first_offset);
                });
                w.bytes(&p.records);
                // Tags 0 (leader hint) and 1, ascending, only what is set.
                let mut tags = Vec::new();
                if let Some(h) = p.leader_hint {
                    let mut v = Writer::new();
                    v.u32(h.leader);
                    v.u64(h.term);
                    tags.push((TAG_LEADER_HINT, v.finish()));
                }
                if let Some(node) = p.preferred_replica {
                    let mut v = Writer::new();
                    v.u32(node);
                    tags.push((TAG_PREFERRED_REPLICA, v.finish()));
                }
                w.tags(&tags);
            });
            w.no_tags();
        });
        w.no_tags();
    }
    pub(crate) fn get(r: &mut Reader) -> Result<Self, DecodeError> {
        let throttle_ms = r.u32()?;
        let resources = r.array(10, |r| {
            let resource_id = r.u64()?;
            let partitions = r.array(36, |r| {
                let mut p = FetchPartitionResponse {
                    partition: r.u32()?,
                    error: ErrorCode(r.u16()?),
                    high_watermark: r.u64()?,
                    last_stable_offset: r.u64()?,
                    log_start_offset: r.u64()?,
                    aborted_txns: r.array(16, |r| Ok(AbortedTxn { producer_id: r.u64()?, first_offset: r.u64()? }))?,
                    records: r.bytes()?,
                    leader_hint: None,
                    preferred_replica: None,
                };
                for (tag, value) in r.tags()? {
                    let mut v = Reader::new(value);
                    match tag {
                        TAG_LEADER_HINT => p.leader_hint = Some(LeaderHint { leader: v.u32()?, term: v.u64()? }),
                        TAG_PREFERRED_REPLICA => p.preferred_replica = Some(v.u32()?),
                        // Unknown tags come from newer versions: skipped.
                        _ => continue,
                    }
                    v.finish()?;
                }
                Ok(p)
            })?;
            r.tags()?;
            Ok(FetchResourceResponse { resource_id, partitions })
        })?;
        r.tags()?;
        Ok(FetchResponse { throttle_ms, resources })
    }
}

/// What [`FindCoordinatorRequest::key`] names.
pub mod coordinator {
    /// A consumer group.
    pub const GROUP: u8 = 0;
    /// A producer (idempotent or transactional); the key is the
    /// transactional id, or empty.
    pub const PRODUCER: u8 = 1;
}

/// Asks which node coordinates a group or producer.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FindCoordinatorRequest {
    /// [`coordinator`].
    pub key_type: u8,
    /// Group name or transactional id.
    pub key: String,
}

impl FindCoordinatorRequest {
    pub(crate) fn put(&self, w: &mut Writer) {
        w.u8(self.key_type);
        w.string(&self.key);
        w.no_tags();
    }
    pub(crate) fn get(r: &mut Reader) -> Result<Self, DecodeError> {
        let req = FindCoordinatorRequest { key_type: r.u8()?, key: r.string()? };
        r.tags()?;
        Ok(req)
    }
}

/// The coordinating node.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FindCoordinatorResponse {
    /// [`ErrorCode::COORDINATOR_NOT_AVAILABLE`] while there is none.
    pub error: ErrorCode,
    /// Its node id.
    pub node_id: u32,
    /// Host clients connect to.
    pub host: String,
    /// Port clients connect to.
    pub port: u16,
    /// Details for humans.
    pub error_msg: Option<String>,
    /// The nodes that vote in the coordinator group, so a client can read
    /// from one in its zone (tag 0). Empty encodes as no tag.
    pub voters: Vec<u32>,
}

/// FindCoordinator response: the coordinator group's voters.
const TAG_COORDINATOR_VOTERS: u64 = 0;

impl FindCoordinatorResponse {
    pub(crate) fn put(&self, w: &mut Writer) {
        w.u16(self.error.0);
        w.u32(self.node_id);
        w.string(&self.host);
        w.u16(self.port);
        w.opt_string(self.error_msg.as_deref());
        if self.voters.is_empty() {
            w.no_tags();
        } else {
            let mut v = Writer::new();
            v.u32(self.voters.len() as u32);
            for node in &self.voters {
                v.u32(*node);
            }
            w.tags(&[(TAG_COORDINATOR_VOTERS, v.finish())]);
        }
    }
    pub(crate) fn get(r: &mut Reader) -> Result<Self, DecodeError> {
        let mut resp = FindCoordinatorResponse {
            error: ErrorCode(r.u16()?),
            node_id: r.u32()?,
            host: r.string()?,
            port: r.u16()?,
            error_msg: r.opt_string()?,
            voters: Vec::new(),
        };
        for (tag, value) in r.tags()? {
            if tag == TAG_COORDINATOR_VOTERS {
                let mut v = Reader::new(value);
                let n = v.u32()? as usize;
                // Each id takes four bytes, so a count beyond what is left is a lie.
                if n > v.remaining() / 4 {
                    return Err(DecodeError::Malformed("voter count exceeds the field"));
                }
                for _ in 0..n {
                    resp.voters.push(v.u32()?);
                }
                v.finish()?;
            }
            // Unknown tags come from newer versions: skipped.
        }
        Ok(resp)
    }
}

/// Asks the coordinator for a producer id and epoch.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct InitProducerRequest {
    /// Transactional id; `None` for an idempotent producer.
    pub txn_id: Option<String>,
    /// The tenant the transactional id lives in (ADR 0062); sent as a tag,
    /// absent for [`DEFAULT_TENANT`].
    pub tenant: String,
    /// Transaction timeout.
    pub txn_timeout_ms: u32,
}

impl InitProducerRequest {
    pub(crate) fn put(&self, w: &mut Writer) {
        w.opt_string(self.txn_id.as_deref());
        w.u32(self.txn_timeout_ms);
        put_tenant(w, &self.tenant);
    }
    pub(crate) fn get(r: &mut Reader) -> Result<Self, DecodeError> {
        let (txn_id, txn_timeout_ms) = (r.opt_string()?, r.u32()?);
        let tenant = get_tenant(r)?;
        Ok(InitProducerRequest { txn_id, tenant, txn_timeout_ms })
    }
}

/// A producer id and epoch.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct InitProducerResponse {
    /// Outcome.
    pub error: ErrorCode,
    /// The id; never `0`.
    pub producer_id: u64,
    /// The epoch.
    pub producer_epoch: u16,
    /// The coordinator, with [`ErrorCode::NOT_LEADER`].
    pub leader_hint: Option<LeaderHint>,
}

impl InitProducerResponse {
    pub(crate) fn put(&self, w: &mut Writer) {
        w.u16(self.error.0);
        w.u64(self.producer_id);
        w.u16(self.producer_epoch);
        put_hint(w, self.leader_hint);
    }
    pub(crate) fn get(r: &mut Reader) -> Result<Self, DecodeError> {
        Ok(InitProducerResponse {
            error: ErrorCode(r.u16()?),
            producer_id: r.u64()?,
            producer_epoch: r.u16()?,
            leader_hint: get_hint(r)?,
        })
    }
}

/// Partitions of one resource in a transaction request.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TxnResource {
    /// Resource id.
    pub resource_id: u64,
    /// Its partitions.
    pub partitions: Vec<u32>,
}

fn put_txn_resources(w: &mut Writer, resources: &[TxnResource]) {
    w.array(resources, |w, r| {
        w.u64(r.resource_id);
        w.array(&r.partitions, |w, p| w.u32(*p));
        w.no_tags();
    });
}

fn get_txn_resources(r: &mut Reader) -> Result<Vec<TxnResource>, DecodeError> {
    r.array(10, |r| {
        let res = TxnResource { resource_id: r.u64()?, partitions: r.array(4, Reader::u32)? };
        r.tags()?;
        Ok(res)
    })
}

/// The outcome for one partition of a transaction request.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct TxnPartitionResult {
    /// Partition number.
    pub partition: u32,
    /// Outcome.
    pub error: ErrorCode,
}

/// Outcomes for one resource.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TxnResourceResult {
    /// Resource id.
    pub resource_id: u64,
    /// Its partitions.
    pub partitions: Vec<TxnPartitionResult>,
}

fn put_txn_results(w: &mut Writer, resources: &[TxnResourceResult]) {
    w.array(resources, |w, r| {
        w.u64(r.resource_id);
        w.array(&r.partitions, |w, p| {
            w.u32(p.partition);
            w.u16(p.error.0);
            w.no_tags();
        });
        w.no_tags();
    });
}

fn get_txn_results(r: &mut Reader) -> Result<Vec<TxnResourceResult>, DecodeError> {
    r.array(10, |r| {
        let resource_id = r.u64()?;
        let partitions = r.array(7, |r| {
            let p = TxnPartitionResult { partition: r.u32()?, error: ErrorCode(r.u16()?) };
            r.tags()?;
            Ok(p)
        })?;
        r.tags()?;
        Ok(TxnResourceResult { resource_id, partitions })
    })
}

/// Adds partitions to the producer's transaction.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AddPartitionsToTxnRequest {
    /// Transactional id.
    pub txn_id: String,
    /// The tenant the transactional id lives in (ADR 0062); sent as a tag,
    /// absent for [`DEFAULT_TENANT`].
    pub tenant: String,
    /// Producer id from `InitProducer`.
    pub producer_id: u64,
    /// Its epoch.
    pub producer_epoch: u16,
    /// The partitions.
    pub resources: Vec<TxnResource>,
}

impl AddPartitionsToTxnRequest {
    pub(crate) fn put(&self, w: &mut Writer) {
        w.string(&self.txn_id);
        w.u64(self.producer_id);
        w.u16(self.producer_epoch);
        put_txn_resources(w, &self.resources);
        put_tenant(w, &self.tenant);
    }
    pub(crate) fn get(r: &mut Reader) -> Result<Self, DecodeError> {
        let mut req = AddPartitionsToTxnRequest {
            tenant: String::new(),
            txn_id: r.string()?,
            producer_id: r.u64()?,
            producer_epoch: r.u16()?,
            resources: get_txn_resources(r)?,
        };
        req.tenant = get_tenant(r)?;
        Ok(req)
    }
}

/// Per partition, whether it was added.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AddPartitionsToTxnResponse {
    /// Per resource.
    pub resources: Vec<TxnResourceResult>,
}

impl AddPartitionsToTxnResponse {
    pub(crate) fn put(&self, w: &mut Writer) {
        put_txn_results(w, &self.resources);
        w.no_tags();
    }
    pub(crate) fn get(r: &mut Reader) -> Result<Self, DecodeError> {
        let resp = AddPartitionsToTxnResponse { resources: get_txn_results(r)? };
        r.tags()?;
        Ok(resp)
    }
}

/// Commits or aborts the producer's transaction.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EndTxnRequest {
    /// Transactional id.
    pub txn_id: String,
    /// The tenant the transactional id lives in (ADR 0062); sent as a tag,
    /// absent for [`DEFAULT_TENANT`].
    pub tenant: String,
    /// Producer id.
    pub producer_id: u64,
    /// Its epoch.
    pub producer_epoch: u16,
    /// Commit (`true`) or abort.
    pub commit: bool,
}

impl EndTxnRequest {
    pub(crate) fn put(&self, w: &mut Writer) {
        w.string(&self.txn_id);
        w.u64(self.producer_id);
        w.u16(self.producer_epoch);
        w.u8(u8::from(self.commit));
        put_tenant(w, &self.tenant);
    }
    pub(crate) fn get(r: &mut Reader) -> Result<Self, DecodeError> {
        let mut req = EndTxnRequest {
            tenant: String::new(),
            txn_id: r.string()?,
            producer_id: r.u64()?,
            producer_epoch: r.u16()?,
            commit: r.u8()? != 0,
        };
        req.tenant = get_tenant(r)?;
        Ok(req)
    }
}

/// The decision is durable; markers follow. Ending a transaction raises the
/// producer epoch: the producer's next transaction uses the one returned.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EndTxnResponse {
    /// Outcome.
    pub error: ErrorCode,
    /// Producer id for the next transaction.
    pub producer_id: u64,
    /// Epoch for the next transaction.
    pub producer_epoch: u16,
}

impl EndTxnResponse {
    pub(crate) fn put(&self, w: &mut Writer) {
        w.u16(self.error.0);
        w.u64(self.producer_id);
        w.u16(self.producer_epoch);
        w.no_tags();
    }
    pub(crate) fn get(r: &mut Reader) -> Result<Self, DecodeError> {
        let resp = EndTxnResponse { error: ErrorCode(r.u16()?), producer_id: r.u64()?, producer_epoch: r.u16()? };
        r.tags()?;
        Ok(resp)
    }
}

/// One marker to write, in some partitions.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TxnMarker {
    /// Producer id.
    pub producer_id: u64,
    /// The epoch the transaction ended with.
    pub producer_epoch: u16,
    /// Commit (`true`) or abort.
    pub commit: bool,
    /// The coordinator's epoch (its group's Raft term).
    pub coordinator_epoch: u32,
    /// Tag 0: the decision's number when the decision kept the epoch (a
    /// version-1 Kafka `EndTxn`, ADR 0155); absent otherwise. The marker
    /// closes a transaction of its own epoch only with a decision newer than
    /// the last one the partition applied for the producer.
    pub decision: Option<u64>,
    /// Where.
    pub resources: Vec<TxnResource>,
}

/// `TxnMarker`: the decision of a same-epoch transaction end.
const TAG_DECISION: u64 = 0;

/// Internal: writes transaction markers into partitions led by this node.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WriteTxnMarkersRequest {
    /// The markers.
    pub markers: Vec<TxnMarker>,
}

impl WriteTxnMarkersRequest {
    pub(crate) fn put(&self, w: &mut Writer) {
        w.array(&self.markers, |w, m| {
            w.u64(m.producer_id);
            w.u16(m.producer_epoch);
            w.u8(u8::from(m.commit));
            w.u32(m.coordinator_epoch);
            put_txn_resources(w, &m.resources);
            match m.decision {
                Some(d) => {
                    let mut v = Writer::new();
                    v.u64(d);
                    w.tags(&[(TAG_DECISION, v.finish())]);
                }
                None => w.no_tags(),
            }
        });
        w.no_tags();
    }
    pub(crate) fn get(r: &mut Reader) -> Result<Self, DecodeError> {
        let markers = r.array(17, |r| {
            let mut m = TxnMarker {
                producer_id: r.u64()?,
                producer_epoch: r.u16()?,
                commit: r.u8()? != 0,
                coordinator_epoch: r.u32()?,
                decision: None,
                resources: get_txn_resources(r)?,
            };
            for (tag, value) in r.tags()? {
                if tag == TAG_DECISION {
                    let mut v = Reader::new(value);
                    m.decision = Some(v.u64()?);
                    v.finish()?;
                }
                // Unknown tags come from newer versions: skipped.
            }
            Ok(m)
        })?;
        r.tags()?;
        Ok(WriteTxnMarkersRequest { markers })
    }
}

/// Per marker and partition, whether it is written (or not needed).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MarkerResult {
    /// Producer id of the marker.
    pub producer_id: u64,
    /// Per resource.
    pub resources: Vec<TxnResourceResult>,
}

/// The partition leaders' answers.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WriteTxnMarkersResponse {
    /// In request order.
    pub markers: Vec<MarkerResult>,
}

impl WriteTxnMarkersResponse {
    pub(crate) fn put(&self, w: &mut Writer) {
        w.array(&self.markers, |w, m| {
            w.u64(m.producer_id);
            put_txn_results(w, &m.resources);
            w.no_tags();
        });
        w.no_tags();
    }
    pub(crate) fn get(r: &mut Reader) -> Result<Self, DecodeError> {
        let markers = r.array(10, |r| {
            let m = MarkerResult { producer_id: r.u64()?, resources: get_txn_results(r)? };
            r.tags()?;
            Ok(m)
        })?;
        r.tags()?;
        Ok(WriteTxnMarkersResponse { markers })
    }
}

/// Publishes messages through exchanges (ADR 0079): the node that gets it
/// routes each message by the exchange's bindings as it knows them and
/// writes it to every queue it routes to. Not atomic across queues; a
/// transaction publishes by producing to each queue itself.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PublishRequest {
    /// A transaction: not supported here, refused.
    pub txn_id: Option<String>,
    /// How long the node may take, in ms.
    pub timeout_ms: u32,
    /// The messages.
    pub entries: Vec<PublishEntry>,
}

/// One message to publish.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PublishEntry {
    /// The exchange.
    pub exchange_id: u64,
    /// The routing key.
    pub routing_key: String,
    /// Refuse the message with [`ErrorCode::UNROUTABLE`] if it routes to no
    /// queue, rather than drop it.
    pub mandatory: bool,
    /// A batch of exactly one record: the message, its headers routing it
    /// through a headers exchange.
    pub batch: Bytes,
}

impl PublishRequest {
    pub(crate) fn put(&self, w: &mut Writer) {
        w.opt_string(self.txn_id.as_deref());
        w.u32(self.timeout_ms);
        w.array(&self.entries, |w, e| {
            w.u64(e.exchange_id);
            w.string(&e.routing_key);
            w.u8(u8::from(e.mandatory));
            w.bytes(&e.batch);
            w.no_tags();
        });
        w.no_tags();
    }
    pub(crate) fn get(r: &mut Reader) -> Result<Self, DecodeError> {
        let txn_id = r.opt_string()?;
        let timeout_ms = r.u32()?;
        let entries = r.array(15, |r| {
            let e = PublishEntry {
                exchange_id: r.u64()?,
                routing_key: r.string()?,
                mandatory: r.u8()? != 0,
                batch: r.bytes()?,
            };
            r.tags()?;
            Ok(e)
        })?;
        r.tags()?;
        Ok(PublishRequest { txn_id, timeout_ms, entries })
    }
}

/// What became of each published message, in the request's order.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PublishResponse {
    /// How long the client should wait before its next request.
    pub throttle_ms: u32,
    /// Per message.
    pub entries: Vec<PublishResult>,
}

/// What became of one message.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PublishResult {
    /// `NONE` once routed (each queue's own outcome is in `routed`);
    /// otherwise why nothing was written: `UNKNOWN_RESOURCE`,
    /// `UNAUTHORIZED` (the exchange, or a queue it routes to),
    /// `UNROUTABLE`, `INVALID_REQUEST`.
    pub error: ErrorCode,
    /// The queues it routes to.
    pub routed: Vec<RoutedMessage>,
}

/// One queue's copy of a published message.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RoutedMessage {
    /// The queue.
    pub queue_id: u64,
    /// Its name, which the publisher may never have seen: a queue bound
    /// and deleted between two of its lookups. Empty when the node no
    /// longer knows the queue either.
    pub name: String,
    /// `NONE`: the queue holds it at `base_offset`. `REQUEST_TIMED_OUT`:
    /// unknown whether it does. Anything else: it does not.
    pub error: ErrorCode,
    /// Where, with `NONE`.
    pub base_offset: u64,
}

impl PublishResponse {
    pub(crate) fn put(&self, w: &mut Writer) {
        w.u32(self.throttle_ms);
        w.array(&self.entries, |w, e| {
            w.u16(e.error.0);
            w.array(&e.routed, |w, q| {
                w.u64(q.queue_id);
                w.string(&q.name);
                w.u16(q.error.0);
                w.u64(q.base_offset);
            });
            w.no_tags();
        });
        w.no_tags();
    }
    pub(crate) fn get(r: &mut Reader) -> Result<Self, DecodeError> {
        let throttle_ms = r.u32()?;
        let entries = r.array(4, |r| {
            let error = ErrorCode(r.u16()?);
            let routed = r.array(20, |r| {
                Ok(RoutedMessage {
                    queue_id: r.u64()?,
                    name: r.string()?,
                    error: ErrorCode(r.u16()?),
                    base_offset: r.u64()?,
                })
            })?;
            r.tags()?;
            Ok(PublishResult { error, routed })
        })?;
        r.tags()?;
        Ok(PublishResponse { throttle_ms, entries })
    }
}

/// Subscribes to a queue; deliveries follow as pushes on this connection.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SubscribeRequest {
    /// The queue.
    pub queue_id: u64,
    /// The consumer's name for itself.
    pub consumer_tag: String,
    /// Initial credit in messages.
    pub credit_msgs: u32,
    /// Initial credit in bytes.
    pub credit_bytes: u32,
    /// An exclusive consumer, the only one the queue may have (AMQP's):
    /// not built, refused. A single active consumer is the queue's setting
    /// `single.active.consumer` (ADR 0076).
    pub exclusive: bool,
    /// Asks for a push when the subscription becomes the queue's single
    /// active consumer (ADR 0076); sent as a tag.
    pub notify_active: bool,
    /// The consumer this subscription continues (ADR 0109): the id an
    /// earlier subscription's answer gave. The messages a leader handed to
    /// that consumer and that no one has settled are this subscription's
    /// again, and its connection may ack them in a transaction. Sent as a
    /// tag.
    pub resume: Option<u64>,
    /// With `resume`: the messages the consumer holds, received and not yet
    /// settled, as `[from, to)` ranges (ADR 0112). The leader takes back
    /// only these and hands the consumer's other messages out again at
    /// once: their pushes never reached it. Absent, the subscription takes
    /// back everything handed to the consumer. Sent as a tag.
    pub held: Option<Vec<(u64, u64)>>,
}

impl SubscribeRequest {
    pub(crate) fn put(&self, w: &mut Writer) {
        w.u64(self.queue_id);
        w.string(&self.consumer_tag);
        w.u32(self.credit_msgs);
        w.u32(self.credit_bytes);
        w.u8(u8::from(self.exclusive));
        let mut tags = Vec::new();
        if self.notify_active {
            tags.push((TAG_NOTIFY_ACTIVE, Bytes::from_static(&[1])));
        }
        if let Some(c) = self.resume {
            let mut v = Writer::new();
            v.u64(c);
            tags.push((TAG_RESUME, v.finish()));
        }
        if let Some(held) = &self.held {
            let mut v = Writer::new();
            put_ranges(&mut v, held);
            tags.push((TAG_HELD, v.finish()));
        }
        if tags.is_empty() {
            w.no_tags();
        } else {
            w.tags(&tags);
        }
    }
    pub(crate) fn get(r: &mut Reader) -> Result<Self, DecodeError> {
        let mut req = SubscribeRequest {
            queue_id: r.u64()?,
            consumer_tag: r.string()?,
            credit_msgs: r.u32()?,
            credit_bytes: r.u32()?,
            exclusive: r.u8()? != 0,
            notify_active: false,
            resume: None,
            held: None,
        };
        for (tag, value) in r.tags()? {
            let mut v = Reader::new(value);
            match tag {
                TAG_NOTIFY_ACTIVE => req.notify_active = v.u8()? != 0,
                TAG_RESUME => req.resume = Some(v.u64()?),
                TAG_HELD => req.held = Some(get_ranges(&mut v)?),
                // Unknown tags come from newer versions: skipped.
                _ => continue,
            }
            v.finish()?;
        }
        Ok(req)
    }
}

/// The subscription, or why not.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SubscribeResponse {
    /// Outcome.
    pub error: ErrorCode,
    /// Names the subscription in pushes, `Credit` and `Unsubscribe`.
    pub subscription_id: u32,
    /// The queue's leader, with [`ErrorCode::NOT_LEADER`].
    pub leader_hint: Option<LeaderHint>,
    /// The queue has a single active consumer and this subscription waits
    /// for its turn (ADR 0076); a tag in the hint's block, sent only when
    /// set.
    pub standby: bool,
    /// The consumer this subscription is (ADR 0109): a new one's id, drawn
    /// by the leader, or the one it resumed. A client keeps it and resumes
    /// with it after a failover or a broken connection. 0 from a node that
    /// does not know consumer ids; a tag, sent when not 0.
    pub consumer_id: u64,
}

impl SubscribeResponse {
    pub(crate) fn put(&self, w: &mut Writer) {
        w.u16(self.error.0);
        w.u32(self.subscription_id);
        let mut tags = Vec::new();
        if let Some(h) = self.leader_hint {
            let mut v = Writer::new();
            v.u32(h.leader);
            v.u64(h.term);
            tags.push((TAG_LEADER_HINT, v.finish()));
        }
        if self.standby {
            tags.push((TAG_STANDBY, Bytes::from_static(&[1])));
        }
        if self.consumer_id != 0 {
            let mut v = Writer::new();
            v.u64(self.consumer_id);
            tags.push((TAG_CONSUMER, v.finish()));
        }
        if tags.is_empty() {
            w.no_tags();
        } else {
            w.tags(&tags);
        }
    }
    pub(crate) fn get(r: &mut Reader) -> Result<Self, DecodeError> {
        let (error, subscription_id) = (ErrorCode(r.u16()?), r.u32()?);
        let mut resp = SubscribeResponse { error, subscription_id, leader_hint: None, standby: false, consumer_id: 0 };
        for (tag, value) in r.tags()? {
            let mut v = Reader::new(value);
            match tag {
                TAG_LEADER_HINT => resp.leader_hint = Some(LeaderHint { leader: v.u32()?, term: v.u64()? }),
                TAG_STANDBY => resp.standby = v.u8()? != 0,
                TAG_CONSUMER => resp.consumer_id = v.u64()?,
                // Unknown tags come from newer versions: skipped.
                _ => continue,
            }
            v.finish()?;
        }
        Ok(resp)
    }
}

/// One message of a delivered batch, for this subscription.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct DeliveredOffset {
    /// The message's offset.
    pub offset: u64,
    /// How often it has been delivered, this time included.
    pub delivery_count: u16,
}

/// A push to a subscription: a batch as stored and the messages in it that
/// are this subscription's. With an error, the subscription has ended
/// (e.g. `NOT_LEADER` after a leader change) and carries no batch. Without
/// an error, a batch or deliveries, the subscription has become its queue's
/// single active consumer; only a subscription that asked for it
/// ([`SubscribeRequest::notify_active`]) gets that (ADR 0076).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DeliverPush {
    /// The subscription.
    pub subscription_id: u32,
    /// `NONE` for a delivery; otherwise why the subscription ended.
    pub error: ErrorCode,
    /// One record batch from the log, unchanged.
    pub batch: Bytes,
    /// The offsets in `batch` delivered to this subscription.
    pub deliveries: Vec<DeliveredOffset>,
    /// The queue's leader, after `NOT_LEADER`.
    pub leader_hint: Option<LeaderHint>,
}

impl DeliverPush {
    /// The push that tells a subscription it became its queue's single
    /// active consumer.
    pub fn activated(subscription_id: u32) -> Self {
        DeliverPush {
            subscription_id,
            error: ErrorCode::NONE,
            batch: Bytes::new(),
            deliveries: Vec::new(),
            leader_hint: None,
        }
    }

    /// Whether this is the push [`DeliverPush::activated`] makes.
    pub fn is_activation(&self) -> bool {
        self.error == ErrorCode::NONE && self.batch.is_empty() && self.deliveries.is_empty()
    }

    pub(crate) fn put(&self, w: &mut Writer) {
        w.u32(self.subscription_id);
        w.u16(self.error.0);
        w.bytes(&self.batch);
        w.array(&self.deliveries, |w, d| {
            w.u64(d.offset);
            w.u16(d.delivery_count);
        });
        put_hint(w, self.leader_hint);
    }
    pub(crate) fn get(r: &mut Reader) -> Result<Self, DecodeError> {
        Ok(DeliverPush {
            subscription_id: r.u32()?,
            error: ErrorCode(r.u16()?),
            batch: r.bytes()?,
            deliveries: r.array(10, |r| Ok(DeliveredOffset { offset: r.u64()?, delivery_count: r.u16()? }))?,
            leader_hint: get_hint(r)?,
        })
    }
}

/// Adds credit to a subscription. Never answered.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CreditRequest {
    /// The subscription.
    pub subscription_id: u32,
    /// Messages to add.
    pub add_msgs: u32,
    /// Bytes to add.
    pub add_bytes: u32,
}

impl CreditRequest {
    pub(crate) fn put(&self, w: &mut Writer) {
        w.u32(self.subscription_id);
        w.u32(self.add_msgs);
        w.u32(self.add_bytes);
        w.no_tags();
    }
    pub(crate) fn get(r: &mut Reader) -> Result<Self, DecodeError> {
        let req = CreditRequest { subscription_id: r.u32()?, add_msgs: r.u32()?, add_bytes: r.u32()? };
        r.tags()?;
        Ok(req)
    }
}

fn put_ranges(w: &mut Writer, ranges: &[(u64, u64)]) {
    w.array(ranges, |w, (f, t)| {
        w.u64(*f);
        w.u64(*t);
    });
}

fn get_ranges(r: &mut Reader) -> Result<Vec<(u64, u64)>, DecodeError> {
    r.array(16, |r| Ok((r.u64()?, r.u64()?)))
}

/// Acknowledges messages `[from, to)` of a queue.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AckRequest {
    /// The queue.
    pub queue_id: u64,
    /// Transaction, for an ack that takes effect with its commit (ADR 0075):
    /// sent on the connection the messages were delivered on, after the
    /// queue was added to the transaction.
    pub txn_id: Option<String>,
    /// The tenant the transactional id lives in; sent as a tag, absent for
    /// [`DEFAULT_TENANT`].
    pub tenant: String,
    /// The transaction's producer id and epoch; sent as a tag with a
    /// transactional id, never without.
    pub producer: Option<(u64, u16)>,
    /// Offset ranges `[from, to)`.
    pub ranges: Vec<(u64, u64)>,
}

impl AckRequest {
    /// A plain ack, outside any transaction.
    pub fn plain(queue_id: u64, ranges: Vec<(u64, u64)>) -> Self {
        AckRequest { queue_id, txn_id: None, tenant: DEFAULT_TENANT.into(), producer: None, ranges }
    }

    pub(crate) fn put(&self, w: &mut Writer) {
        w.u64(self.queue_id);
        w.opt_string(self.txn_id.as_deref());
        put_ranges(w, &self.ranges);
        let mut tags = Vec::new();
        if self.tenant != DEFAULT_TENANT {
            let mut v = Writer::new();
            v.string(&self.tenant);
            tags.push((TAG_TENANT, v.finish()));
        }
        if let Some((id, epoch)) = self.producer {
            let mut v = Writer::new();
            v.u64(id);
            v.u16(epoch);
            tags.push((TAG_PRODUCER, v.finish()));
        }
        if tags.is_empty() {
            w.no_tags();
        } else {
            w.tags(&tags);
        }
    }
    pub(crate) fn get(r: &mut Reader) -> Result<Self, DecodeError> {
        let mut req = AckRequest::plain(r.u64()?, Vec::new());
        req.txn_id = r.opt_string()?;
        req.ranges = get_ranges(r)?;
        for (tag, value) in r.tags()? {
            let mut v = Reader::new(value);
            match tag {
                TAG_TENANT => req.tenant = v.string()?,
                TAG_PRODUCER => req.producer = Some((v.u64()?, v.u16()?)),
                // Unknown tags come from newer versions: skipped.
                _ => continue,
            }
            v.finish()?;
        }
        Ok(req)
    }
}

/// Rejects messages `[from, to)`: back to the queue, or discarded.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NackRequest {
    /// The queue.
    pub queue_id: u64,
    /// Offset ranges `[from, to)`.
    pub ranges: Vec<(u64, u64)>,
    /// Deliver again (`true`) or discard.
    pub requeue: bool,
    /// Wait before delivering again (ADR 0077).
    pub delay_ms: u32,
    /// The subscription the messages came on (ADR 0106): a requeue then
    /// takes back only what that subscription holds, not what a newer
    /// subscription on the same connection received since. Tag 0; absent,
    /// every subscription of the connection counts, as before.
    pub subscription_id: Option<u32>,
}

/// Tag of [`NackRequest::subscription_id`].
const TAG_NACK_SUBSCRIPTION: u64 = 0;

impl NackRequest {
    pub(crate) fn put(&self, w: &mut Writer) {
        w.u64(self.queue_id);
        put_ranges(w, &self.ranges);
        w.u8(u8::from(self.requeue));
        w.u32(self.delay_ms);
        match self.subscription_id {
            Some(id) => {
                let mut v = Writer::new();
                v.u32(id);
                w.tags(&[(TAG_NACK_SUBSCRIPTION, v.finish())]);
            }
            None => w.no_tags(),
        }
    }
    pub(crate) fn get(r: &mut Reader) -> Result<Self, DecodeError> {
        let mut req = NackRequest {
            queue_id: r.u64()?,
            ranges: get_ranges(r)?,
            requeue: r.u8()? != 0,
            delay_ms: r.u32()?,
            subscription_id: None,
        };
        for (tag, value) in r.tags()? {
            if tag == TAG_NACK_SUBSCRIPTION {
                let mut v = Reader::new(value);
                req.subscription_id = Some(v.u32()?);
                v.finish()?;
            }
            // Unknown tags come from newer versions: skipped.
        }
        Ok(req)
    }
}

/// Ends a subscription; its messages in flight stay with it until acked or
/// the connection closes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct UnsubscribeRequest {
    /// The subscription.
    pub subscription_id: u32,
}

impl UnsubscribeRequest {
    pub(crate) fn put(&self, w: &mut Writer) {
        w.u32(self.subscription_id);
        w.no_tags();
    }
    pub(crate) fn get(r: &mut Reader) -> Result<Self, DecodeError> {
        let req = UnsubscribeRequest { subscription_id: r.u32()? };
        r.tags()?;
        Ok(req)
    }
}

/// Only an outcome (for `Ack`, `Nack`, `Unsubscribe`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct OutcomeResponse {
    /// Outcome.
    pub error: ErrorCode,
    /// The queue's leader, with [`ErrorCode::NOT_LEADER`].
    pub leader_hint: Option<LeaderHint>,
}

impl OutcomeResponse {
    pub(crate) fn put(&self, w: &mut Writer) {
        w.u16(self.error.0);
        put_hint(w, self.leader_hint);
    }
    pub(crate) fn get(r: &mut Reader) -> Result<Self, DecodeError> {
        Ok(OutcomeResponse { error: ErrorCode(r.u16()?), leader_hint: get_hint(r)? })
    }
}

/// Writes optional resources: a presence byte, then the list.
fn put_opt_resources(w: &mut Writer, resources: Option<&[TxnResource]>) {
    w.u8(u8::from(resources.is_some()));
    if let Some(r) = resources {
        put_txn_resources(w, r);
    }
}

fn get_opt_resources(r: &mut Reader) -> Result<Option<Vec<TxnResource>>, DecodeError> {
    Ok(if r.u8()? != 0 { Some(get_txn_resources(r)?) } else { None })
}

/// Joins, stays in or leaves a consumer group, and reconciles the member's
/// partitions (KIP-848 style).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct GroupHeartbeatRequest {
    /// The group.
    pub group_id: String,
    /// The tenant the group id lives in (ADR 0062); sent as a tag,
    /// absent for [`DEFAULT_TENANT`].
    pub tenant: String,
    /// Empty to join; the coordinator names the member.
    pub member_id: String,
    /// 0 to join, -1 to leave, otherwise the member's current epoch.
    pub member_epoch: i32,
    /// How long the member may take to release a revoked partition.
    pub rebalance_timeout_ms: u32,
    /// The streams it reads; only when joining or when they change.
    pub subscribed: Option<Vec<u64>>,
    /// The partitions it still owns; only when that changes.
    pub owned: Option<Vec<TxnResource>>,
    /// A stable id for this member across restarts (ADR 0072), sent when
    /// joining; tag 2. A member that joins with the instance id of one
    /// already in the group takes over its place and partitions.
    pub instance_id: Option<String>,
    /// Subscribe to every stream of the tenant whose whole name matches
    /// this regular expression and that the member may read (ADR 0073),
    /// instead of `subscribed`; tag 3, sent when joining. The coordinator
    /// matches it again with every heartbeat, so streams created later
    /// join the subscription.
    pub subscribed_pattern: Option<String>,
}

impl GroupHeartbeatRequest {
    pub(crate) fn put(&self, w: &mut Writer) {
        w.string(&self.group_id);
        w.string(&self.member_id);
        w.i32(self.member_epoch);
        w.u32(self.rebalance_timeout_ms);
        w.u8(u8::from(self.subscribed.is_some()));
        if let Some(s) = &self.subscribed {
            w.array(s, |w, id| w.u64(*id));
        }
        put_opt_resources(w, self.owned.as_deref());
        let mut tags = Vec::new();
        if self.tenant != DEFAULT_TENANT {
            let mut v = Writer::new();
            v.string(&self.tenant);
            tags.push((TAG_TENANT, v.finish()));
        }
        if let Some(i) = &self.instance_id {
            let mut v = Writer::new();
            v.string(i);
            tags.push((TAG_INSTANCE, v.finish()));
        }
        if let Some(p) = &self.subscribed_pattern {
            let mut v = Writer::new();
            v.string(p);
            tags.push((TAG_PATTERN, v.finish()));
        }
        if tags.is_empty() {
            w.no_tags();
        } else {
            w.tags(&tags);
        }
    }
    pub(crate) fn get(r: &mut Reader) -> Result<Self, DecodeError> {
        let mut req = GroupHeartbeatRequest {
            tenant: String::new(),
            group_id: r.string()?,
            member_id: r.string()?,
            member_epoch: r.i32()?,
            rebalance_timeout_ms: r.u32()?,
            subscribed: if r.u8()? != 0 { Some(r.array(8, Reader::u64)?) } else { None },
            owned: get_opt_resources(r)?,
            instance_id: None,
            subscribed_pattern: None,
        };
        req.tenant = DEFAULT_TENANT.to_string();
        for (tag, value) in r.tags()? {
            let mut v = Reader::new(value);
            match tag {
                TAG_TENANT => req.tenant = v.string()?,
                TAG_INSTANCE => req.instance_id = Some(v.string()?),
                TAG_PATTERN => req.subscribed_pattern = Some(v.string()?),
                // Unknown tags come from newer versions: skipped.
                _ => continue,
            }
            v.finish()?;
        }
        Ok(req)
    }
}

/// The member's state after a heartbeat.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct GroupHeartbeatResponse {
    /// Throttle time.
    pub throttle_ms: u32,
    /// Outcome.
    pub error: ErrorCode,
    /// The member's id (new after a join).
    pub member_id: String,
    /// The member's epoch now.
    pub member_epoch: i32,
    /// When to send the next heartbeat.
    pub heartbeat_interval_ms: u32,
    /// The member's full assignment, whenever its epoch changed.
    pub assignment: Option<Vec<TxnResource>>,
}

impl GroupHeartbeatResponse {
    pub(crate) fn put(&self, w: &mut Writer) {
        w.u32(self.throttle_ms);
        w.u16(self.error.0);
        w.string(&self.member_id);
        w.i32(self.member_epoch);
        w.u32(self.heartbeat_interval_ms);
        put_opt_resources(w, self.assignment.as_deref());
        w.no_tags();
    }
    pub(crate) fn get(r: &mut Reader) -> Result<Self, DecodeError> {
        let resp = GroupHeartbeatResponse {
            throttle_ms: r.u32()?,
            error: ErrorCode(r.u16()?),
            member_id: r.string()?,
            member_epoch: r.i32()?,
            heartbeat_interval_ms: r.u32()?,
            assignment: get_opt_resources(r)?,
        };
        r.tags()?;
        Ok(resp)
    }
}

/// An offset to commit for one partition.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OffsetCommitPartition {
    /// Partition number.
    pub partition: u32,
    /// The next offset to read.
    pub offset: u64,
    /// The leader term the offset was read under, or 0.
    pub leader_term: u64,
    /// Free text kept with the offset.
    pub metadata: Option<String>,
}

/// Offsets to commit for one resource.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OffsetCommitResource {
    /// Resource id.
    pub resource_id: u64,
    /// Its partitions.
    pub partitions: Vec<OffsetCommitPartition>,
}

fn put_commits(w: &mut Writer, resources: &[OffsetCommitResource]) {
    w.array(resources, |w, r| {
        w.u64(r.resource_id);
        w.array(&r.partitions, |w, p| {
            w.u32(p.partition);
            w.u64(p.offset);
            w.u64(p.leader_term);
            w.opt_string(p.metadata.as_deref());
            w.no_tags();
        });
        w.no_tags();
    });
}

fn get_commits(r: &mut Reader) -> Result<Vec<OffsetCommitResource>, DecodeError> {
    r.array(10, |r| {
        let resource_id = r.u64()?;
        let partitions = r.array(23, |r| {
            let p = OffsetCommitPartition {
                partition: r.u32()?,
                offset: r.u64()?,
                leader_term: r.u64()?,
                metadata: r.opt_string()?,
            };
            r.tags()?;
            Ok(p)
        })?;
        r.tags()?;
        Ok(OffsetCommitResource { resource_id, partitions })
    })
}

/// Commits a member's offsets for its group.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CommitOffsetsRequest {
    /// The group.
    pub group_id: String,
    /// The tenant the group id lives in (ADR 0062); sent as a tag,
    /// absent for [`DEFAULT_TENANT`].
    pub tenant: String,
    /// The member committing.
    pub member_id: String,
    /// Its epoch.
    pub member_epoch: i32,
    /// The offsets.
    pub resources: Vec<OffsetCommitResource>,
}

impl CommitOffsetsRequest {
    pub(crate) fn put(&self, w: &mut Writer) {
        w.string(&self.group_id);
        w.string(&self.member_id);
        w.i32(self.member_epoch);
        put_commits(w, &self.resources);
        put_tenant(w, &self.tenant);
    }
    pub(crate) fn get(r: &mut Reader) -> Result<Self, DecodeError> {
        let mut req = CommitOffsetsRequest {
            tenant: String::new(),
            group_id: r.string()?,
            member_id: r.string()?,
            member_epoch: r.i32()?,
            resources: get_commits(r)?,
        };
        req.tenant = get_tenant(r)?;
        Ok(req)
    }
}

/// The outcome per partition of `CommitOffsets` or `AddOffsetsToTxn`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CommitOffsetsResponse {
    /// Per resource and partition.
    pub resources: Vec<TxnResourceResult>,
}

impl CommitOffsetsResponse {
    pub(crate) fn put(&self, w: &mut Writer) {
        put_txn_results(w, &self.resources);
        w.no_tags();
    }
    pub(crate) fn get(r: &mut Reader) -> Result<Self, DecodeError> {
        let resp = CommitOffsetsResponse { resources: get_txn_results(r)? };
        r.tags()?;
        Ok(resp)
    }
}

/// Reads a group's committed offsets.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OffsetFetchRequest {
    /// The group.
    pub group_id: String,
    /// The tenant the group id lives in (ADR 0062); sent as a tag,
    /// absent for [`DEFAULT_TENANT`].
    pub tenant: String,
    /// Refuse with `UNSTABLE_OFFSET_COMMIT` while a transaction holds an
    /// uncommitted offset for a partition.
    pub require_stable: bool,
    /// The partitions.
    pub resources: Vec<TxnResource>,
}

impl OffsetFetchRequest {
    pub(crate) fn put(&self, w: &mut Writer) {
        w.string(&self.group_id);
        w.u8(u8::from(self.require_stable));
        put_txn_resources(w, &self.resources);
        put_tenant(w, &self.tenant);
    }
    pub(crate) fn get(r: &mut Reader) -> Result<Self, DecodeError> {
        let mut req = OffsetFetchRequest {
            tenant: String::new(),
            group_id: r.string()?,
            require_stable: r.u8()? != 0,
            resources: get_txn_resources(r)?,
        };
        req.tenant = get_tenant(r)?;
        Ok(req)
    }
}

/// No committed offset.
pub const NO_OFFSET: u64 = u64::MAX;

/// One partition's committed offset.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OffsetFetchPartition {
    /// Partition number.
    pub partition: u32,
    /// Outcome.
    pub error: ErrorCode,
    /// The next offset to read, or [`NO_OFFSET`].
    pub offset: u64,
    /// The leader term it was committed with.
    pub leader_term: u64,
    /// What was kept with it.
    pub metadata: Option<String>,
}

/// One resource's committed offsets.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OffsetFetchResource {
    /// Resource id.
    pub resource_id: u64,
    /// Its partitions.
    pub partitions: Vec<OffsetFetchPartition>,
}

/// The committed offsets.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OffsetFetchResponse {
    /// Per resource and partition.
    pub resources: Vec<OffsetFetchResource>,
}

impl OffsetFetchResponse {
    pub(crate) fn put(&self, w: &mut Writer) {
        w.array(&self.resources, |w, r| {
            w.u64(r.resource_id);
            w.array(&r.partitions, |w, p| {
                w.u32(p.partition);
                w.u16(p.error.0);
                w.u64(p.offset);
                w.u64(p.leader_term);
                w.opt_string(p.metadata.as_deref());
                w.no_tags();
            });
            w.no_tags();
        });
        w.no_tags();
    }
    pub(crate) fn get(r: &mut Reader) -> Result<Self, DecodeError> {
        let resources = r.array(10, |r| {
            let resource_id = r.u64()?;
            let partitions = r.array(25, |r| {
                let p = OffsetFetchPartition {
                    partition: r.u32()?,
                    error: ErrorCode(r.u16()?),
                    offset: r.u64()?,
                    leader_term: r.u64()?,
                    metadata: r.opt_string()?,
                };
                r.tags()?;
                Ok(p)
            })?;
            r.tags()?;
            Ok(OffsetFetchResource { resource_id, partitions })
        })?;
        r.tags()?;
        Ok(OffsetFetchResponse { resources })
    }
}

/// Deletes consumer groups that have no members, each with its committed
/// offsets (ADR 0154): a group of any kind, native, classic Kafka or
/// KIP-848. Needs the consumer role on every group named; from cluster
/// version 0.5.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DeleteGroupsRequest {
    /// The groups.
    pub group_ids: Vec<String>,
    /// The tenant the group ids live in (ADR 0062); sent as a tag, absent
    /// for [`DEFAULT_TENANT`].
    pub tenant: String,
}

impl DeleteGroupsRequest {
    pub(crate) fn put(&self, w: &mut Writer) {
        w.array(&self.group_ids, |w, g| w.string(g));
        put_tenant(w, &self.tenant);
    }
    pub(crate) fn get(r: &mut Reader) -> Result<Self, DecodeError> {
        let group_ids = r.array(2, Reader::string)?;
        Ok(DeleteGroupsRequest { group_ids, tenant: get_tenant(r)? })
    }
}

/// One group's outcome of a `DeleteGroups`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DeleteGroupResult {
    /// The group, as the request named it.
    pub group_id: String,
    /// `NONE` once deleted; `GROUP_NOT_EMPTY` while it has members,
    /// `GROUP_NOT_FOUND` for a group with neither members nor committed
    /// offsets.
    pub error: ErrorCode,
}

/// The answer to [`DeleteGroupsRequest`]: one result per group, in the
/// request's order.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DeleteGroupsResponse {
    /// Per group.
    pub results: Vec<DeleteGroupResult>,
}

impl DeleteGroupsResponse {
    pub(crate) fn put(&self, w: &mut Writer) {
        w.array(&self.results, |w, g| {
            w.string(&g.group_id);
            w.u16(g.error.0);
            w.no_tags();
        });
        w.no_tags();
    }
    pub(crate) fn get(r: &mut Reader) -> Result<Self, DecodeError> {
        let results = r.array(5, |r| {
            let g = DeleteGroupResult { group_id: r.string()?, error: ErrorCode(r.u16()?) };
            r.tags()?;
            Ok(g)
        })?;
        r.tags()?;
        Ok(DeleteGroupsResponse { results })
    }
}

/// Deletes a group's committed offsets for some partitions (ADR 0154): only
/// of partitions of streams no member of the group subscribes to. Needs the
/// consumer role on the group and on each stream; from cluster version 0.5.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DeleteOffsetsRequest {
    /// The group.
    pub group_id: String,
    /// The tenant the group id lives in (ADR 0062); sent as a tag, absent
    /// for [`DEFAULT_TENANT`].
    pub tenant: String,
    /// The partitions.
    pub resources: Vec<TxnResource>,
}

impl DeleteOffsetsRequest {
    pub(crate) fn put(&self, w: &mut Writer) {
        w.string(&self.group_id);
        put_txn_resources(w, &self.resources);
        put_tenant(w, &self.tenant);
    }
    pub(crate) fn get(r: &mut Reader) -> Result<Self, DecodeError> {
        let group_id = r.string()?;
        let resources = get_txn_resources(r)?;
        Ok(DeleteOffsetsRequest { group_id, tenant: get_tenant(r)?, resources })
    }
}

/// The answer to [`DeleteOffsetsRequest`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DeleteOffsetsResponse {
    /// The group's outcome: `NONE`, or why nothing was deleted
    /// (`GROUP_NOT_FOUND`; `GROUP_NOT_EMPTY` for a classic group with
    /// members whose subscriptions the coordinator cannot read).
    pub error: ErrorCode,
    /// Per partition, in the request's order: `NONE` once deleted (also
    /// when nothing was committed), `GROUP_SUBSCRIBED_TO_TOPIC` for a
    /// partition of a stream a member subscribes to.
    pub resources: Vec<TxnResourceResult>,
}

impl DeleteOffsetsResponse {
    pub(crate) fn put(&self, w: &mut Writer) {
        w.u16(self.error.0);
        put_txn_results(w, &self.resources);
        w.no_tags();
    }
    pub(crate) fn get(r: &mut Reader) -> Result<Self, DecodeError> {
        let resp = DeleteOffsetsResponse { error: ErrorCode(r.u16()?), resources: get_txn_results(r)? };
        r.tags()?;
        Ok(resp)
    }
}

/// Commits a group's offsets within a transaction: they take effect when it
/// commits, and are dropped when it aborts. Answered like `CommitOffsets`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AddOffsetsToTxnRequest {
    /// Transactional id.
    pub txn_id: String,
    /// The tenant the transactional id and the group id live in (ADR
    /// 0062); sent as a tag, absent for [`DEFAULT_TENANT`].
    pub tenant: String,
    /// Producer id from `InitProducer`.
    pub producer_id: u64,
    /// Its epoch.
    pub producer_epoch: u16,
    /// The group.
    pub group_id: String,
    /// The member whose partitions these are; a member that no longer owns
    /// them is fenced.
    pub member_id: String,
    /// Its epoch.
    pub member_epoch: i32,
    /// The offsets.
    pub resources: Vec<OffsetCommitResource>,
}

impl AddOffsetsToTxnRequest {
    pub(crate) fn put(&self, w: &mut Writer) {
        w.string(&self.txn_id);
        w.u64(self.producer_id);
        w.u16(self.producer_epoch);
        w.string(&self.group_id);
        w.string(&self.member_id);
        w.i32(self.member_epoch);
        put_commits(w, &self.resources);
        put_tenant(w, &self.tenant);
    }
    pub(crate) fn get(r: &mut Reader) -> Result<Self, DecodeError> {
        let mut req = AddOffsetsToTxnRequest {
            tenant: String::new(),
            txn_id: r.string()?,
            producer_id: r.u64()?,
            producer_epoch: r.u16()?,
            group_id: r.string()?,
            member_id: r.string()?,
            member_epoch: r.i32()?,
            resources: get_commits(r)?,
        };
        req.tenant = get_tenant(r)?;
        Ok(req)
    }
}

fn put_configs(w: &mut Writer, configs: &[(String, String)]) {
    w.array(configs, |w, (k, v)| {
        w.string(k);
        w.string(v);
    });
}

fn get_configs(r: &mut Reader) -> Result<Vec<(String, String)>, DecodeError> {
    r.array(4, |r| Ok((r.string()?, r.string()?)))
}

/// Creates a stream (admin).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CreateStreamRequest {
    /// Its name; unique among all resources.
    pub name: String,
    /// The tenant it belongs to, which must exist.
    pub tenant: String,
    /// Number of partitions.
    pub partitions: u32,
    /// Replicas per partition.
    pub replication: u8,
    /// Settings, `key = value`.
    pub configs: Vec<(String, String)>,
}

impl CreateStreamRequest {
    pub(crate) fn put(&self, w: &mut Writer) {
        w.string(&self.name);
        w.string(&self.tenant);
        w.u32(self.partitions);
        w.u8(self.replication);
        put_configs(w, &self.configs);
        w.no_tags();
    }
    pub(crate) fn get(r: &mut Reader) -> Result<Self, DecodeError> {
        let req = CreateStreamRequest {
            name: r.string()?,
            tenant: r.string()?,
            partitions: r.u32()?,
            replication: r.u8()?,
            configs: get_configs(r)?,
        };
        r.tags()?;
        Ok(req)
    }
}

/// Creates a queue (admin).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CreateQueueRequest {
    /// Its name; unique among all resources.
    pub name: String,
    /// The tenant it belongs to, which must exist.
    pub tenant: String,
    /// Priority levels, 1-10 (only 1 is supported so far).
    pub priority_levels: u8,
    /// Single active consumer (ADR 0076): the same as
    /// `single.active.consumer = true` among the settings.
    pub single_active: bool,
    /// Dead-letter queue (not supported so far).
    pub dlq: Option<String>,
    /// Replicas.
    pub replication: u8,
    /// Settings, `key = value` (`ack.timeout.ms`).
    pub configs: Vec<(String, String)>,
}

impl CreateQueueRequest {
    pub(crate) fn put(&self, w: &mut Writer) {
        w.string(&self.name);
        w.string(&self.tenant);
        w.u8(self.priority_levels);
        w.u8(u8::from(self.single_active));
        w.opt_string(self.dlq.as_deref());
        w.u8(self.replication);
        put_configs(w, &self.configs);
        w.no_tags();
    }
    pub(crate) fn get(r: &mut Reader) -> Result<Self, DecodeError> {
        let req = CreateQueueRequest {
            name: r.string()?,
            tenant: r.string()?,
            priority_levels: r.u8()?,
            single_active: r.u8()? != 0,
            dlq: r.opt_string()?,
            replication: r.u8()?,
            configs: get_configs(r)?,
        };
        r.tags()?;
        Ok(req)
    }
}

/// Declares an exchange (admin).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DeclareExchangeRequest {
    /// Its name; unique among all resources.
    pub name: String,
    /// The tenant it belongs to, which must exist.
    pub tenant: String,
    /// [`exchange_type`].
    pub exchange_type: u8,
    /// Settings, `key = value`.
    pub configs: Vec<(String, String)>,
}

impl DeclareExchangeRequest {
    pub(crate) fn put(&self, w: &mut Writer) {
        w.string(&self.name);
        w.string(&self.tenant);
        w.u8(self.exchange_type);
        put_configs(w, &self.configs);
        w.no_tags();
    }
    pub(crate) fn get(r: &mut Reader) -> Result<Self, DecodeError> {
        let req = DeclareExchangeRequest {
            name: r.string()?,
            tenant: r.string()?,
            exchange_type: r.u8()?,
            configs: get_configs(r)?,
        };
        r.tags()?;
        Ok(req)
    }
}

/// The resource created, or why not.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CreateResponse {
    /// Outcome; [`ErrorCode::RESOURCE_EXISTS`] names the existing one.
    pub error: ErrorCode,
    /// The resource's id.
    pub resource_id: u64,
    /// Why, for a refusal.
    pub error_msg: Option<String>,
    /// The metadata group's leader, with [`ErrorCode::NOT_LEADER`].
    pub leader_hint: Option<LeaderHint>,
}

impl CreateResponse {
    pub(crate) fn put(&self, w: &mut Writer) {
        w.u16(self.error.0);
        w.u64(self.resource_id);
        w.opt_string(self.error_msg.as_deref());
        put_hint(w, self.leader_hint);
    }
    pub(crate) fn get(r: &mut Reader) -> Result<Self, DecodeError> {
        Ok(CreateResponse {
            error: ErrorCode(r.u16()?),
            resource_id: r.u64()?,
            error_msg: r.opt_string()?,
            leader_hint: get_hint(r)?,
        })
    }
}

/// Binds a queue to an exchange, or unbinds it (admin). Answered with an
/// outcome only.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BindRequest {
    /// The exchange.
    pub exchange_id: u64,
    /// The queue.
    pub queue_id: u64,
    /// Matched against routing keys (direct, topic).
    pub binding_key: String,
    /// Headers to match (headers exchange); a `None` value is null.
    pub header_match: Vec<(Bytes, Option<Bytes>)>,
    /// All headers must match (`true`) or any one.
    pub match_all: bool,
}

impl BindRequest {
    pub(crate) fn put(&self, w: &mut Writer) {
        w.u64(self.exchange_id);
        w.u64(self.queue_id);
        w.string(&self.binding_key);
        w.array(&self.header_match, |w, (k, v)| {
            w.bytes(k);
            w.u8(u8::from(v.is_some()));
            if let Some(v) = v {
                w.bytes(v);
            }
        });
        w.u8(u8::from(self.match_all));
        w.no_tags();
    }
    pub(crate) fn get(r: &mut Reader) -> Result<Self, DecodeError> {
        let req = BindRequest {
            exchange_id: r.u64()?,
            queue_id: r.u64()?,
            binding_key: r.string()?,
            header_match: r.array(5, |r| {
                let k = r.bytes()?;
                let v = if r.u8()? != 0 { Some(r.bytes()?) } else { None };
                Ok((k, v))
            })?,
            match_all: r.u8()? != 0,
        };
        r.tags()?;
        Ok(req)
    }
}

/// Deletes a stream, queue or exchange created at runtime (admin).
/// Answered with [`AdminResponse`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct DeleteResourceRequest {
    /// The resource.
    pub resource_id: u64,
    /// Only if it holds nothing: no unsettled message in a queue, no record
    /// in any partition of a stream (ADR 0063). A resource that is not
    /// empty is answered [`ErrorCode::RESOURCE_NOT_EMPTY`].
    pub if_empty: bool,
}

impl DeleteResourceRequest {
    pub(crate) fn put(&self, w: &mut Writer) {
        w.u64(self.resource_id);
        w.u8(u8::from(self.if_empty));
        w.no_tags();
    }
    pub(crate) fn get(r: &mut Reader) -> Result<Self, DecodeError> {
        let req = DeleteResourceRequest { resource_id: r.u64()?, if_empty: r.u8()? != 0 };
        r.tags()?;
        Ok(req)
    }
}

/// Changes a resource's settings (admin). Answered with [`AdminResponse`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AlterConfigsRequest {
    /// The resource.
    pub resource_id: u64,
    /// Settings to set, `key = value`.
    pub set: Vec<(String, String)>,
    /// Settings to return to their default.
    pub delete: Vec<String>,
}

impl AlterConfigsRequest {
    pub(crate) fn put(&self, w: &mut Writer) {
        w.u64(self.resource_id);
        put_configs(w, &self.set);
        w.array(&self.delete, |w, k| w.string(k));
        w.no_tags();
    }
    pub(crate) fn get(r: &mut Reader) -> Result<Self, DecodeError> {
        let req =
            AlterConfigsRequest { resource_id: r.u64()?, set: get_configs(r)?, delete: r.array(2, |r| r.string())? };
        r.tags()?;
        Ok(req)
    }
}

/// The outcome of an admin change that creates nothing (`DeleteResource`,
/// `AlterConfigs`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AdminResponse {
    /// Outcome.
    pub error: ErrorCode,
    /// Why, for a refusal.
    pub error_msg: Option<String>,
    /// The metadata group's leader, with [`ErrorCode::NOT_LEADER`].
    pub leader_hint: Option<LeaderHint>,
}

impl AdminResponse {
    pub(crate) fn put(&self, w: &mut Writer) {
        w.u16(self.error.0);
        w.opt_string(self.error_msg.as_deref());
        put_hint(w, self.leader_hint);
    }
    pub(crate) fn get(r: &mut Reader) -> Result<Self, DecodeError> {
        Ok(AdminResponse { error: ErrorCode(r.u16()?), error_msg: r.opt_string()?, leader_hint: get_hint(r)? })
    }
}

/// Reads resources' settings (admin).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DescribeConfigsRequest {
    /// The resources.
    pub resource_ids: Vec<u64>,
}

impl DescribeConfigsRequest {
    pub(crate) fn put(&self, w: &mut Writer) {
        w.array(&self.resource_ids, |w, id| w.u64(*id));
        w.no_tags();
    }
    pub(crate) fn get(r: &mut Reader) -> Result<Self, DecodeError> {
        let req = DescribeConfigsRequest { resource_ids: r.array(8, |r| r.u64())? };
        r.tags()?;
        Ok(req)
    }
}

/// Where a setting's value comes from.
pub mod config_source {
    /// Not set: the default.
    pub const DEFAULT: u8 = 0;
    /// Set at runtime (`CreateQueue`, `AlterConfigs`).
    pub const DYNAMIC: u8 = 1;
    /// From the node configuration; cannot be changed at runtime.
    pub const STATIC: u8 = 2;
}

/// One setting of a resource.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ConfigEntry {
    /// Its key.
    pub key: String,
    /// Its value.
    pub value: String,
    /// [`config_source`].
    pub source: u8,
}

/// One resource's settings, or why not.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ResourceConfigs {
    /// The resource.
    pub resource_id: u64,
    /// [`ErrorCode::UNKNOWN_RESOURCE`] if there is no such resource.
    pub error: ErrorCode,
    /// Its settings.
    pub configs: Vec<ConfigEntry>,
}

/// The settings asked for.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DescribeConfigsResponse {
    /// Whether the request could be served here at all.
    pub error: ErrorCode,
    /// The metadata group's leader, with [`ErrorCode::NOT_LEADER`].
    pub leader_hint: Option<LeaderHint>,
    /// Per resource, in the order asked.
    pub resources: Vec<ResourceConfigs>,
}

impl DescribeConfigsResponse {
    pub(crate) fn put(&self, w: &mut Writer) {
        w.u16(self.error.0);
        put_hint(w, self.leader_hint);
        w.array(&self.resources, |w, r| {
            w.u64(r.resource_id);
            w.u16(r.error.0);
            w.array(&r.configs, |w, c| {
                w.string(&c.key);
                w.string(&c.value);
                w.u8(c.source);
            });
        });
    }
    pub(crate) fn get(r: &mut Reader) -> Result<Self, DecodeError> {
        Ok(DescribeConfigsResponse {
            error: ErrorCode(r.u16()?),
            leader_hint: get_hint(r)?,
            // resource id, error, an empty settings array: 8 + 2 + 1 bytes.
            resources: r.array(11, |r| {
                Ok(ResourceConfigs {
                    resource_id: r.u64()?,
                    error: ErrorCode(r.u16()?),
                    configs: r
                        .array(5, |r| Ok(ConfigEntry { key: r.string()?, value: r.string()?, source: r.u8()? }))?,
                })
            })?,
        })
    }
}

/// Asks one node for its metrics (admin). Every node answers for itself:
/// its host and traffic, the groups it hosts, and the queues and consumer
/// groups it leads.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct DescribeMetricsRequest;

impl DescribeMetricsRequest {
    pub(crate) fn put(&self, w: &mut Writer) {
        w.no_tags();
    }
    pub(crate) fn get(r: &mut Reader) -> Result<Self, DecodeError> {
        r.tags()?;
        Ok(DescribeMetricsRequest)
    }
}

/// Buckets of the commit latency histogram: bucket `i` counts produces
/// acknowledged in under `2^i` ms, the last one all slower ones.
pub const LATENCY_BUCKETS: usize = 17;

/// One node's metrics. Counters run since the node started; rates are the
/// difference of two answers.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct DescribeMetricsResponse {
    /// Whether the node answered at all.
    pub error: ErrorCode,
    /// The node.
    pub node_id: u32,
    /// Its version.
    pub version: String,
    /// Milliseconds since it started.
    pub uptime_ms: u64,
    /// The metadata group, 0 if there is none.
    pub metadata_group: u64,
    /// The coordinator group, 0 if there is none.
    pub coordinator_group: u64,
    /// Open client connections.
    pub connections: u32,
    /// Bytes received from clients.
    pub client_in_bytes: u64,
    /// Bytes sent to clients.
    pub client_out_bytes: u64,
    /// Bytes received from other nodes.
    pub peer_in_bytes: u64,
    /// Bytes sent to other nodes.
    pub peer_out_bytes: u64,
    /// Acknowledged produces by latency: see [`LATENCY_BUCKETS`].
    pub commit_latency: Vec<u64>,
    /// The machine.
    pub host: HostMetrics,
    /// Every Raft group hosted here.
    pub partitions: Vec<PartitionMetrics>,
    /// Queues this node leads.
    pub queues: Vec<QueueMetrics>,
    /// Consumer groups, if this node leads the coordinator group.
    pub groups: Vec<GroupMetrics>,
    /// The metadata index through which this node has removed the files of
    /// every resource deleted by then (ADR 0100); `None` until it has looked
    /// once since it started. A tag: other clients may ignore it.
    pub removed_through: Option<u64>,
    /// For each group this node leads with a quorum, the members that
    /// answered it within an election timeout, itself included (ADR 0117):
    /// what tells a node whether it may stop. A tag between nodes: other
    /// clients may ignore it.
    pub responsive: Vec<GroupResponsive>,
    /// The node's free space limit on its data volume and whether it is
    /// below it (ADR 0122); `None` while it cannot tell. A tag.
    pub disk: Option<DiskMetrics>,
    /// Kafka share groups on the partitions this node leads, or led since it
    /// started, as many as the answer has room for: the ones with the
    /// shortest ids first. Not told to other nodes, which do not need them.
    /// A tag, with `shares_left_out`.
    pub shares: Vec<ShareMetrics>,
    /// How many more of them the asker may see, left out for want of room.
    pub shares_left_out: u64,
}

/// A Kafka share group (KIP-932) on one stream partition, from the
/// partition's leader and from every node that led it since it started: a
/// former leader has nothing in flight and still reports what it counted,
/// so summing over the nodes counts every record once. The counters run
/// since the node started, as far as it led the partition; a node keeps
/// them for a bounded number of partitions, so one may start again at 0.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ShareMetrics {
    /// The group's tenant.
    pub tenant: String,
    /// Group id.
    pub group_id: String,
    /// The stream.
    pub resource_id: u64,
    /// The partition.
    pub partition: u32,
    /// Offsets from the group's start offset to its end offset, Kafka's
    /// in-flight count: what `share.partition.max.record.locks` limits.
    pub in_flight: u64,
    /// Records the group gave up, once written: rejected, or delivered as
    /// often as it allows.
    pub archived: u64,
    /// Of those, records written to the group's dead-letter topic.
    pub dead_letters: u64,
    /// Of those, records archived without a copy in it, because the topic
    /// did not take them.
    pub dead_letters_failed: u64,
}

impl ShareMetrics {
    /// The bytes one takes in the answer, for ids of these lengths.
    pub fn encoded_len(tenant: &str, group_id: &str) -> usize {
        // Two lengths, the stream, the partition and four counts.
        2 + tenant.len() + 2 + group_id.len() + 8 + 4 + 4 * 8
    }
}

/// A node's free space limit (ADR 0122).
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct DiskMetrics {
    /// The leaders of the groups it votes in take no new data while its
    /// data volume has fewer free bytes than this; 0 for no limit.
    pub free_limit_bytes: u64,
    /// Whether it is below the limit now: it goes below when free space
    /// falls under the limit and back once it is a tenth above it.
    pub low: bool,
}

/// The members of one group that answered its leader lately (ADR 0117).
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct GroupResponsive {
    /// The group.
    pub group: u64,
    /// The leader's term.
    pub term: u64,
    /// Its members, learners included, that answered within an election
    /// timeout.
    pub nodes: Vec<u32>,
}

/// The machine a node runs on; `None` where it cannot tell.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct HostMetrics {
    /// CPU use, per mille.
    pub cpu_permille: Option<u16>,
    /// Memory the node uses, bytes.
    pub memory_bytes: Option<u64>,
    /// Memory available to it, bytes.
    pub memory_limit_bytes: Option<u64>,
    /// Free bytes on the data volume.
    pub disk_free_bytes: Option<u64>,
    /// Size of the data volume, bytes.
    pub disk_total_bytes: Option<u64>,
}

/// One Raft group hosted on the node.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct PartitionMetrics {
    /// The group.
    pub group: u64,
    /// The stream or queue it belongs to; 0 for the node's own groups
    /// (metadata, coordinator).
    pub resource_id: u64,
    /// Partition (0 for a queue).
    pub partition: u32,
    /// Whether this node leads the group.
    pub leader: bool,
    /// Raft term here.
    pub term: u64,
    /// Committed offsets end here (the high watermark).
    pub high_watermark: u64,
    /// Below the first open transaction.
    pub last_stable: u64,
    /// First offset still stored.
    pub log_start: u64,
    /// Offset after the last one in the log, committed or not.
    pub log_end: u64,
    /// Bytes of the log on this node.
    pub size_bytes: u64,
    /// Acknowledged produce bytes, while this node led the group.
    pub produce_bytes: u64,
    /// Acknowledged produce records, likewise.
    pub produce_records: u64,
    /// Bytes fetched, or for a queue delivered, likewise.
    pub fetch_bytes: u64,
    /// On the leader: the last offset each replica holds (plus one).
    pub replicas: Vec<ReplicaProgress>,
    /// When the oldest data record still stored was written (the leader's
    /// append time of its batch, ms since the epoch); `None` for an empty
    /// log or a node's own groups (ADR 0122). A tag.
    pub oldest_timestamp_ms: Option<i64>,
    /// Transactions open on this partition, as this replica knows them
    /// (ADR 0122). A tag.
    pub open_transactions: u32,
}

/// How far a replica is.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ReplicaProgress {
    /// The replica's node.
    pub node_id: u32,
    /// Offset after the last one it holds.
    pub log_end: u64,
}

/// A queue the node leads.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct QueueMetrics {
    /// The queue.
    pub resource_id: u64,
    /// Messages ready for delivery.
    pub ready: u64,
    /// Delivered and not yet acknowledged.
    pub in_flight: u64,
    /// Waiting for their transaction to end.
    pub in_open_txns: u64,
    /// Messages delivered, while this node led the queue.
    pub delivered: u64,
    /// Messages acknowledged, likewise.
    pub acked: u64,
    /// Subscriptions.
    pub consumers: Vec<ConsumerMetrics>,
    /// On a queue with priority levels (ADR 0078): ready messages per
    /// level, level 0 first; empty otherwise (ADR 0120).
    pub ready_by_level: Vec<u64>,
    /// On a queue with priority levels: ready messages whose level the
    /// leader has not read yet. With `ready_by_level` they sum to `ready`.
    pub ready_level_unread: u64,
}

/// What a subscription does on its queue (ADR 0120).
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum ConsumerState {
    /// The queue has no single active consumer: every subscription gets
    /// messages.
    #[default]
    Shared,
    /// The single active consumer (ADR 0076).
    Active,
    /// Waits for its turn as a single active consumer.
    Standby,
}

impl ConsumerState {
    /// The code on the wire.
    pub fn code(self) -> u8 {
        match self {
            ConsumerState::Shared => 0,
            ConsumerState::Active => 1,
            ConsumerState::Standby => 2,
        }
    }

    /// The state a code stands for; a code from a newer version reads as
    /// shared.
    pub fn from_code(code: u8) -> ConsumerState {
        match code {
            1 => ConsumerState::Active,
            2 => ConsumerState::Standby,
            _ => ConsumerState::Shared,
        }
    }

    /// As OpenMetrics and the console name it.
    pub fn name(self) -> &'static str {
        match self {
            ConsumerState::Shared => "shared",
            ConsumerState::Active => "active",
            ConsumerState::Standby => "standby",
        }
    }
}

/// A queue subscription.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ConsumerMetrics {
    /// Subscription id.
    pub subscription_id: u32,
    /// The client's address.
    pub peer: String,
    /// Messages delivered to it and not acknowledged.
    pub in_flight: u32,
    /// Messages it may still be sent.
    pub credit: u32,
    /// Shared, active or standby (ADR 0120).
    pub state: ConsumerState,
    /// Bytes of the messages it holds, each message's share of its batch
    /// as stored (ADR 0122). A tag.
    pub in_flight_bytes: u64,
}

/// A consumer group, from the coordinator's leader.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct GroupMetrics {
    /// Group id.
    pub group_id: String,
    /// The tenant the group id lives in (ADR 0062).
    pub tenant: String,
    /// Assignment epoch.
    pub epoch: i32,
    /// Members and what they own.
    pub members: Vec<GroupMemberMetrics>,
    /// Committed offsets; a share group has none.
    pub offsets: Vec<CommittedOffset>,
    /// Whose group it is. A tag: other clients may ignore it.
    pub kind: GroupKind,
}

/// The consumers a group is for: a group has members of one kind at a time
/// (ADR 0154, ADR 0166).
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum GroupKind {
    /// Native consumers.
    #[default]
    Native,
    /// Kafka consumers of the KIP-848 protocol.
    Consumer,
    /// Kafka share consumers (KIP-932).
    Share,
}

impl GroupKind {
    /// The code on the wire.
    pub fn code(self) -> u8 {
        match self {
            GroupKind::Native => 0,
            GroupKind::Consumer => 1,
            GroupKind::Share => 2,
        }
    }

    /// The kind a code stands for; a code from a newer version reads as
    /// native.
    pub fn from_code(code: u8) -> GroupKind {
        match code {
            1 => GroupKind::Consumer,
            2 => GroupKind::Share,
            _ => GroupKind::Native,
        }
    }

    /// As the console and `lotse mcp` name it.
    pub fn name(self) -> &'static str {
        match self {
            GroupKind::Native => "native",
            GroupKind::Consumer => "consumer",
            GroupKind::Share => "share",
        }
    }
}

/// A member of a consumer group.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct GroupMemberMetrics {
    /// Member id.
    pub member_id: String,
    /// Partitions it owns.
    pub owned: Vec<TxnResource>,
}

/// A group's committed offset for one partition.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CommittedOffset {
    /// The stream.
    pub resource_id: u64,
    /// The partition.
    pub partition: u32,
    /// Next offset to read.
    pub offset: u64,
}

fn put_opt_u64(w: &mut Writer, v: Option<u64>) {
    w.u8(u8::from(v.is_some()));
    if let Some(v) = v {
        w.u64(v);
    }
}

fn get_opt_u64(r: &mut Reader) -> Result<Option<u64>, DecodeError> {
    Ok(if r.u8()? != 0 { Some(r.u64()?) } else { None })
}

impl DescribeMetricsResponse {
    pub(crate) fn put(&self, w: &mut Writer) {
        w.u16(self.error.0);
        w.u32(self.node_id);
        w.string(&self.version);
        for v in [
            self.uptime_ms,
            self.metadata_group,
            self.coordinator_group,
            u64::from(self.connections),
            self.client_in_bytes,
            self.client_out_bytes,
            self.peer_in_bytes,
            self.peer_out_bytes,
        ] {
            w.u64(v);
        }
        w.array(&self.commit_latency, |w, v| w.u64(*v));
        let h = &self.host;
        w.u8(u8::from(h.cpu_permille.is_some()));
        if let Some(c) = h.cpu_permille {
            w.u16(c);
        }
        for v in [h.memory_bytes, h.memory_limit_bytes, h.disk_free_bytes, h.disk_total_bytes] {
            put_opt_u64(w, v);
        }
        w.array(&self.partitions, |w, p| {
            w.u64(p.group);
            w.u64(p.resource_id);
            w.u32(p.partition);
            w.u8(u8::from(p.leader));
            for v in [
                p.term,
                p.high_watermark,
                p.last_stable,
                p.log_start,
                p.log_end,
                p.size_bytes,
                p.produce_bytes,
                p.produce_records,
                p.fetch_bytes,
            ] {
                w.u64(v);
            }
            w.array(&p.replicas, |w, r| {
                w.u32(r.node_id);
                w.u64(r.log_end);
            });
        });
        w.array(&self.queues, |w, q| {
            for v in [q.resource_id, q.ready, q.in_flight, q.in_open_txns, q.delivered, q.acked] {
                w.u64(v);
            }
            w.array(&q.consumers, |w, c| {
                w.u32(c.subscription_id);
                w.string(&c.peer);
                w.u32(c.in_flight);
                w.u32(c.credit);
            });
        });
        w.array(&self.groups, |w, g| {
            w.string(&g.group_id);
            w.string(&g.tenant);
            w.i32(g.epoch);
            w.array(&g.members, |w, m| {
                w.string(&m.member_id);
                put_txn_resources(w, &m.owned);
            });
            w.array(&g.offsets, |w, o| {
                w.u64(o.resource_id);
                w.u32(o.partition);
                w.u64(o.offset);
            });
        });
        let mut tags = Vec::new();
        if let Some(index) = self.removed_through {
            let mut v = Writer::new();
            v.u64(index);
            tags.push((TAG_REMOVED_THROUGH, v.finish()));
        }
        if !self.responsive.is_empty() {
            let mut v = Writer::new();
            v.array(&self.responsive, |w, g| {
                w.u64(g.group);
                w.u64(g.term);
                w.array(&g.nodes, |w, n| w.u32(*n));
            });
            tags.push((TAG_RESPONSIVE, v.finish()));
        }
        // Only queues with something to say: priority levels, or a
        // subscription that is not shared.
        let details: Vec<&QueueMetrics> = self
            .queues
            .iter()
            .filter(|q| {
                !q.ready_by_level.is_empty()
                    || q.ready_level_unread > 0
                    || q.consumers.iter().any(|c| c.state != ConsumerState::Shared)
            })
            .collect();
        if !details.is_empty() {
            let mut v = Writer::new();
            v.array(&details, |w, q| {
                w.u64(q.resource_id);
                w.array(&q.ready_by_level, |w, n| w.u64(*n));
                w.u64(q.ready_level_unread);
                w.array(&q.consumers, |w, c| {
                    w.u32(c.subscription_id);
                    w.u8(c.state.code());
                });
            });
            tags.push((TAG_QUEUE_DETAILS, v.finish()));
        }
        let parts: Vec<&PartitionMetrics> =
            self.partitions.iter().filter(|p| p.oldest_timestamp_ms.is_some() || p.open_transactions > 0).collect();
        if !parts.is_empty() {
            let mut v = Writer::new();
            v.array(&parts, |w, p| {
                w.u64(p.group);
                // -1: nothing stored.
                w.i64(p.oldest_timestamp_ms.unwrap_or(-1));
                w.u32(p.open_transactions);
            });
            tags.push((TAG_PARTITION_DETAILS, v.finish()));
        }
        let holding: Vec<&QueueMetrics> =
            self.queues.iter().filter(|q| q.consumers.iter().any(|c| c.in_flight_bytes > 0)).collect();
        if !holding.is_empty() {
            let mut v = Writer::new();
            v.array(&holding, |w, q| {
                w.u64(q.resource_id);
                w.array(&q.consumers, |w, c| {
                    w.u32(c.subscription_id);
                    w.u64(c.in_flight_bytes);
                });
            });
            tags.push((TAG_IN_FLIGHT_BYTES, v.finish()));
        }
        if let Some(d) = self.disk {
            let mut v = Writer::new();
            v.u64(d.free_limit_bytes);
            v.u8(u8::from(d.low));
            tags.push((TAG_DISK, v.finish()));
        }
        if !self.shares.is_empty() || self.shares_left_out > 0 {
            let mut v = Writer::new();
            v.array(&self.shares, |w, s| {
                w.string(&s.tenant);
                w.string(&s.group_id);
                w.u64(s.resource_id);
                w.u32(s.partition);
                for n in [s.in_flight, s.archived, s.dead_letters, s.dead_letters_failed] {
                    w.u64(n);
                }
            });
            v.u64(self.shares_left_out);
            tags.push((TAG_SHARES, v.finish()));
        }
        if self.groups.iter().any(|g| g.kind != GroupKind::Native) {
            let mut v = Writer::new();
            v.array(&self.groups, |w, g| w.u8(g.kind.code()));
            tags.push((TAG_GROUP_KINDS, v.finish()));
        }
        if tags.is_empty() {
            w.no_tags();
        } else {
            w.tags(&tags);
        }
    }

    pub(crate) fn get(r: &mut Reader) -> Result<Self, DecodeError> {
        let (error, node_id, version) = (ErrorCode(r.u16()?), r.u32()?, r.string()?);
        let (uptime_ms, metadata_group, coordinator_group) = (r.u64()?, r.u64()?, r.u64()?);
        let connections = u32::try_from(r.u64()?).map_err(|_| DecodeError::Malformed("connections"))?;
        let (client_in_bytes, client_out_bytes, peer_in_bytes, peer_out_bytes) =
            (r.u64()?, r.u64()?, r.u64()?, r.u64()?);
        let commit_latency = r.array(8, Reader::u64)?;
        let cpu_permille = if r.u8()? != 0 { Some(r.u16()?) } else { None };
        let host = HostMetrics {
            cpu_permille,
            memory_bytes: get_opt_u64(r)?,
            memory_limit_bytes: get_opt_u64(r)?,
            disk_free_bytes: get_opt_u64(r)?,
            disk_total_bytes: get_opt_u64(r)?,
        };
        // group, resource, partition, leader, nine counters, an empty array.
        let partitions = r.array(8 + 8 + 4 + 1 + 9 * 8 + 1, |r| {
            let (group, resource_id, partition, leader) = (r.u64()?, r.u64()?, r.u32()?, r.u8()? != 0);
            let mut v = [0u64; 9];
            for x in &mut v {
                *x = r.u64()?;
            }
            let replicas = r.array(12, |r| Ok(ReplicaProgress { node_id: r.u32()?, log_end: r.u64()? }))?;
            let [
                term,
                high_watermark,
                last_stable,
                log_start,
                log_end,
                size_bytes,
                produce_bytes,
                produce_records,
                fetch_bytes,
            ] = v;
            Ok(PartitionMetrics {
                group,
                resource_id,
                partition,
                leader,
                term,
                high_watermark,
                last_stable,
                log_start,
                log_end,
                size_bytes,
                produce_bytes,
                produce_records,
                fetch_bytes,
                replicas,
                oldest_timestamp_ms: None,
                open_transactions: 0,
            })
        })?;
        // six counters and an empty array.
        let queues = r.array(6 * 8 + 1, |r| {
            let mut v = [0u64; 6];
            for x in &mut v {
                *x = r.u64()?;
            }
            // id, an empty peer, in flight, credit.
            let consumers = r.array(4 + 2 + 4 + 4, |r| {
                Ok(ConsumerMetrics {
                    subscription_id: r.u32()?,
                    peer: r.string()?,
                    in_flight: r.u32()?,
                    credit: r.u32()?,
                    state: ConsumerState::Shared,
                    in_flight_bytes: 0,
                })
            })?;
            let [resource_id, ready, in_flight, in_open_txns, delivered, acked] = v;
            Ok(QueueMetrics {
                resource_id,
                ready,
                in_flight,
                in_open_txns,
                delivered,
                acked,
                consumers,
                ready_by_level: Vec::new(),
                ready_level_unread: 0,
            })
        })?;
        // an empty id and tenant, the epoch, two empty arrays.
        let groups = r.array(2 + 2 + 4 + 1 + 1, |r| {
            let (group_id, tenant, epoch) = (r.string()?, r.string()?, r.i32()?);
            // an empty id and an empty array.
            let members =
                r.array(2 + 1, |r| Ok(GroupMemberMetrics { member_id: r.string()?, owned: get_txn_resources(r)? }))?;
            let offsets = r.array(8 + 4 + 8, |r| {
                Ok(CommittedOffset { resource_id: r.u64()?, partition: r.u32()?, offset: r.u64()? })
            })?;
            Ok(GroupMetrics { group_id, tenant, epoch, members, offsets, kind: GroupKind::Native })
        })?;
        let mut removed_through = None;
        let mut responsive = Vec::new();
        let (mut queues, mut partitions, mut groups, mut disk) = (queues, partitions, groups, None);
        let (mut shares, mut shares_left_out) = (Vec::new(), 0);
        for (tag, value) in r.tags()? {
            let mut v = Reader::new(value);
            match tag {
                TAG_REMOVED_THROUGH => removed_through = Some(v.u64()?),
                // group, term and an empty array.
                TAG_RESPONSIVE => {
                    responsive = v.array(8 + 8 + 1, |r| {
                        Ok(GroupResponsive { group: r.u64()?, term: r.u64()?, nodes: r.array(4, Reader::u32)? })
                    })?
                }
                TAG_QUEUE_DETAILS => {
                    // id, an empty array, unread, an empty array.
                    let details = v.array(8 + 1 + 8 + 1, |r| {
                        let (id, levels, unread) = (r.u64()?, r.array(8, Reader::u64)?, r.u64()?);
                        let states = r.array(4 + 1, |r| Ok((r.u32()?, ConsumerState::from_code(r.u8()?))))?;
                        Ok((id, levels, unread, states))
                    })?;
                    for (id, levels, unread, states) in details {
                        let Some(q) = queues.iter_mut().find(|q| q.resource_id == id) else { continue };
                        (q.ready_by_level, q.ready_level_unread) = (levels, unread);
                        for (sub, state) in states {
                            if let Some(c) = q.consumers.iter_mut().find(|c| c.subscription_id == sub) {
                                c.state = state;
                            }
                        }
                    }
                }
                TAG_PARTITION_DETAILS => {
                    for (group, oldest, open) in v.array(8 + 8 + 4, |r| Ok((r.u64()?, r.i64()?, r.u32()?)))? {
                        if let Some(p) = partitions.iter_mut().find(|p| p.group == group) {
                            p.oldest_timestamp_ms = (oldest >= 0).then_some(oldest);
                            p.open_transactions = open;
                        }
                    }
                }
                TAG_IN_FLIGHT_BYTES => {
                    // id and an empty array.
                    let held = v.array(8 + 1, |r| Ok((r.u64()?, r.array(4 + 8, |r| Ok((r.u32()?, r.u64()?)))?)))?;
                    for (id, subs) in held {
                        let Some(q) = queues.iter_mut().find(|q| q.resource_id == id) else { continue };
                        for (sub, bytes) in subs {
                            if let Some(c) = q.consumers.iter_mut().find(|c| c.subscription_id == sub) {
                                c.in_flight_bytes = bytes;
                            }
                        }
                    }
                }
                TAG_DISK => disk = Some(DiskMetrics { free_limit_bytes: v.u64()?, low: v.u8()? != 0 }),
                // an empty tenant and id, resource, partition, four counts.
                TAG_SHARES => {
                    shares = v.array(2 + 2 + 8 + 4 + 4 * 8, |r| {
                        Ok(ShareMetrics {
                            tenant: r.string()?,
                            group_id: r.string()?,
                            resource_id: r.u64()?,
                            partition: r.u32()?,
                            in_flight: r.u64()?,
                            archived: r.u64()?,
                            dead_letters: r.u64()?,
                            dead_letters_failed: r.u64()?,
                        })
                    })?;
                    shares_left_out = v.u64()?;
                }
                TAG_GROUP_KINDS => {
                    let kinds = v.array(1, Reader::u8)?;
                    if kinds.len() != groups.len() {
                        return Err(DecodeError::Malformed("group kinds"));
                    }
                    for (g, kind) in groups.iter_mut().zip(kinds) {
                        g.kind = GroupKind::from_code(kind);
                    }
                }
                // Unknown tags come from newer versions: skipped.
                _ => continue,
            }
            v.finish()?;
        }
        Ok(DescribeMetricsResponse {
            error,
            node_id,
            version,
            uptime_ms,
            metadata_group,
            coordinator_group,
            connections,
            client_in_bytes,
            client_out_bytes,
            peer_in_bytes,
            peer_out_bytes,
            commit_latency,
            host,
            partitions,
            queues,
            groups,
            removed_through,
            responsive,
            disk,
            shares,
            shares_left_out,
        })
    }
}

/// Starts authenticating with a SASL mechanism (`SaslHandshake`), or starts
/// over to authenticate again before the session ends.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SaslHandshakeRequest {
    /// `SCRAM-SHA-512` or `OAUTHBEARER`.
    pub mechanism: String,
}

impl SaslHandshakeRequest {
    pub(crate) fn put(&self, w: &mut Writer) {
        w.string(&self.mechanism);
        w.no_tags();
    }
    pub(crate) fn get(r: &mut Reader) -> Result<Self, DecodeError> {
        let req = SaslHandshakeRequest { mechanism: r.string()? };
        r.tags()?;
        Ok(req)
    }
}

/// The answer to `SaslHandshake`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SaslHandshakeResponse {
    /// [`ErrorCode::UNSUPPORTED_SASL_MECHANISM`] if the mechanism is not
    /// enabled here.
    pub error: ErrorCode,
    /// The mechanisms this node takes.
    pub mechanisms: Vec<String>,
}

impl SaslHandshakeResponse {
    pub(crate) fn put(&self, w: &mut Writer) {
        w.u16(self.error.0);
        w.array(&self.mechanisms, |w, m| w.string(m));
    }
    pub(crate) fn get(r: &mut Reader) -> Result<Self, DecodeError> {
        Ok(SaslHandshakeResponse { error: ErrorCode(r.u16()?), mechanisms: r.array(2, |r| r.string())? })
    }
}

/// One step of the mechanism chosen with `SaslHandshake`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SaslAuthenticateRequest {
    /// The mechanism's message.
    pub auth_bytes: Bytes,
}

impl SaslAuthenticateRequest {
    pub(crate) fn put(&self, w: &mut Writer) {
        w.bytes(&self.auth_bytes);
        w.no_tags();
    }
    pub(crate) fn get(r: &mut Reader) -> Result<Self, DecodeError> {
        let req = SaslAuthenticateRequest { auth_bytes: r.bytes()? };
        r.tags()?;
        Ok(req)
    }
}

/// The answer to one `SaslAuthenticate` step.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SaslAuthenticateResponse {
    /// [`ErrorCode::AUTHENTICATION_FAILED`] ends the attempt.
    pub error: ErrorCode,
    /// Why, for a failure.
    pub error_msg: Option<String>,
    /// The mechanism's answer.
    pub auth_bytes: Bytes,
    /// Once authenticated: how long the session lasts, ms. Authenticate
    /// again on the same connection before it ends; after it, requests are
    /// refused with [`ErrorCode::UNAUTHORIZED`].
    pub session_lifetime_ms: u64,
}

impl SaslAuthenticateResponse {
    pub(crate) fn put(&self, w: &mut Writer) {
        w.u16(self.error.0);
        w.opt_string(self.error_msg.as_deref());
        w.bytes(&self.auth_bytes);
        w.u64(self.session_lifetime_ms);
    }
    pub(crate) fn get(r: &mut Reader) -> Result<Self, DecodeError> {
        Ok(SaslAuthenticateResponse {
            error: ErrorCode(r.u16()?),
            error_msg: r.opt_string()?,
            auth_bytes: r.bytes()?,
            session_lifetime_ms: r.u64()?,
        })
    }
}

/// A user's SCRAM credential as the broker keeps it, SHA-512's or
/// SHA-256's: never the password.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ScramCredentialData {
    /// PBKDF2 iterations, at least 4096.
    pub iterations: u32,
    /// The salt.
    pub salt: Bytes,
    /// `H(ClientKey)`.
    pub stored_key: Bytes,
    /// `HMAC(SaltedPassword, "Server Key")`.
    pub server_key: Bytes,
}

impl ScramCredentialData {
    fn put(&self, w: &mut Writer) {
        w.u32(self.iterations);
        w.bytes(&self.salt);
        w.bytes(&self.stored_key);
        w.bytes(&self.server_key);
    }
    fn get(r: &mut Reader) -> Result<Self, DecodeError> {
        Ok(ScramCredentialData {
            iterations: r.u32()?,
            salt: r.bytes()?,
            stored_key: r.bytes()?,
            server_key: r.bytes()?,
        })
    }
}

/// `AlterUserRequest` tag: the SCRAM-SHA-256 credential (ADR 0157).
const TAG_CREDENTIAL_256: u64 = 0;
/// `AlterUserRequest` tag: change one mechanism's credential only (ADR 0157).
const TAG_MECHANISMS: u64 = 1;

/// Sets or removes a user's SCRAM credentials (admin). Answered with
/// [`AdminResponse`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AlterUserRequest {
    /// The user name.
    pub user: String,
    /// The new SCRAM-SHA-512 credential; `None` removes the user's
    /// credentials.
    pub credential: Option<ScramCredentialData>,
    /// Tag 0: the new SCRAM-SHA-256 credential beside it, with its own salt,
    /// for Kafka clients (ADR 0157). Only with `credential`; a node stores
    /// it from cluster version 0.5, and drops it before. Boxed: every
    /// request is as large as the largest.
    pub credential_256: Option<Box<ScramCredentialData>>,
    /// Tag 1: change only the credentials of these SCRAM mechanisms, by
    /// Kafka's numbers added (1 SCRAM-SHA-256, 2 SCRAM-SHA-512, 3 both),
    /// and keep the other as it is (ADR 0157): each set from `credential`
    /// (SHA-512) or `credential_256` (SHA-256), or removed when that is
    /// absent; a field of a mechanism not named must be absent, and with
    /// both named both fields are present or neither. Send it only while
    /// cluster version 0.5 is in force: a node takes it from then, and a
    /// node of an earlier release does not know the tag and would read the
    /// request as removing the user. Only a node sends it, for Kafka.
    pub mechanisms: Option<u8>,
}

impl AlterUserRequest {
    pub(crate) fn put(&self, w: &mut Writer) {
        w.string(&self.user);
        match &self.credential {
            Some(c) => {
                w.u8(1);
                c.put(w);
            }
            None => w.u8(0),
        }
        let mut tags = Vec::new();
        if let Some(c) = &self.credential_256 {
            let mut v = Writer::new();
            c.put(&mut v);
            tags.push((TAG_CREDENTIAL_256, v.finish()));
        }
        if let Some(m) = self.mechanisms {
            let mut v = Writer::new();
            v.u8(m);
            tags.push((TAG_MECHANISMS, v.finish()));
        }
        w.tags(&tags);
    }
    pub(crate) fn get(r: &mut Reader) -> Result<Self, DecodeError> {
        let user = r.string()?;
        let credential = match r.u8()? {
            0 => None,
            1 => Some(ScramCredentialData::get(r)?),
            _ => return Err(DecodeError::Malformed("credential flag is neither 0 nor 1")),
        };
        let (mut credential_256, mut mechanisms) = (None, None);
        for (tag, value) in r.tags()? {
            if tag == TAG_CREDENTIAL_256 {
                let mut v = Reader::new(value);
                credential_256 = Some(Box::new(ScramCredentialData::get(&mut v)?));
                v.finish()?;
            } else if tag == TAG_MECHANISMS {
                let mut v = Reader::new(value);
                mechanisms = Some(v.u8()?);
                v.finish()?;
            }
        }
        Ok(AlterUserRequest { user, credential, credential_256, mechanisms })
    }
}

/// `DescribeUsersRequest` tag: an entry per mechanism (ADR 0157).
const TAG_EACH_MECHANISM: u64 = 0;

/// Lists the users with a SCRAM credential (admin).
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct DescribeUsersRequest {
    /// Tag 0: an entry for each mechanism a user has a credential of,
    /// `SCRAM-SHA-256` beside `SCRAM-SHA-512` (ADR 0157); without it, one
    /// entry per user, SCRAM-SHA-512's, as before.
    pub each_mechanism: bool,
}

impl DescribeUsersRequest {
    pub(crate) fn put(&self, w: &mut Writer) {
        if self.each_mechanism {
            w.tags(&[(TAG_EACH_MECHANISM, Bytes::new())]);
        } else {
            w.no_tags();
        }
    }
    pub(crate) fn get(r: &mut Reader) -> Result<Self, DecodeError> {
        let each_mechanism = r.tags()?.iter().any(|(tag, _)| *tag == TAG_EACH_MECHANISM);
        Ok(DescribeUsersRequest { each_mechanism })
    }
}

/// One user with a credential.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct UserEntry {
    /// The user name.
    pub name: String,
    /// `SCRAM-SHA-512`, or `SCRAM-SHA-256` for an entry of its own when
    /// [`DescribeUsersRequest::each_mechanism`] asked for one.
    pub mechanism: String,
    /// The credential's iterations.
    pub iterations: u32,
    /// [`config_source`]: set at runtime, or from the node configuration.
    pub source: u8,
}

/// The users, sorted by name.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DescribeUsersResponse {
    /// Outcome.
    pub error: ErrorCode,
    /// The metadata group's leader, with [`ErrorCode::NOT_LEADER`].
    pub leader_hint: Option<LeaderHint>,
    /// The users.
    pub users: Vec<UserEntry>,
}

impl DescribeUsersResponse {
    pub(crate) fn put(&self, w: &mut Writer) {
        w.u16(self.error.0);
        put_hint(w, self.leader_hint);
        w.array(&self.users, |w, u| {
            w.string(&u.name);
            w.string(&u.mechanism);
            w.u32(u.iterations);
            w.u8(u.source);
        });
    }
    pub(crate) fn get(r: &mut Reader) -> Result<Self, DecodeError> {
        Ok(DescribeUsersResponse {
            error: ErrorCode(r.u16()?),
            leader_hint: get_hint(r)?,
            // name, mechanism, iterations, source: 2 + 2 + 4 + 1 bytes.
            users: r.array(9, |r| {
                Ok(UserEntry { name: r.string()?, mechanism: r.string()?, iterations: r.u32()?, source: r.u8()? })
            })?,
        })
    }
}

/// Creates a tenant (cluster admin). Answered with [`AdminResponse`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CreateTenantRequest {
    /// Its name.
    pub name: String,
}

impl CreateTenantRequest {
    pub(crate) fn put(&self, w: &mut Writer) {
        w.string(&self.name);
        w.no_tags();
    }
    pub(crate) fn get(r: &mut Reader) -> Result<Self, DecodeError> {
        let req = CreateTenantRequest { name: r.string()? };
        r.tags()?;
        Ok(req)
    }
}

/// Deletes a tenant that holds no resources (cluster admin), with its role
/// bindings. Answered with [`AdminResponse`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DeleteTenantRequest {
    /// Its name.
    pub name: String,
}

impl DeleteTenantRequest {
    pub(crate) fn put(&self, w: &mut Writer) {
        w.string(&self.name);
        w.no_tags();
    }
    pub(crate) fn get(r: &mut Reader) -> Result<Self, DecodeError> {
        let req = DeleteTenantRequest { name: r.string()? };
        r.tags()?;
        Ok(req)
    }
}

/// Lists the tenants the caller has a role in (every tenant for a cluster
/// admin).
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct DescribeTenantsRequest;

impl DescribeTenantsRequest {
    pub(crate) fn put(&self, w: &mut Writer) {
        w.no_tags();
    }
    pub(crate) fn get(r: &mut Reader) -> Result<Self, DecodeError> {
        r.tags()?;
        Ok(DescribeTenantsRequest)
    }
}

/// One tenant.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TenantEntry {
    /// The name.
    pub name: String,
    /// [`config_source`]: created at runtime, or from the node configuration.
    pub source: u8,
    /// How many resources it holds.
    pub resources: u32,
}

/// The tenants, sorted by name.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DescribeTenantsResponse {
    /// Outcome.
    pub error: ErrorCode,
    /// The metadata group's leader, with [`ErrorCode::NOT_LEADER`].
    pub leader_hint: Option<LeaderHint>,
    /// The tenants.
    pub tenants: Vec<TenantEntry>,
}

impl DescribeTenantsResponse {
    pub(crate) fn put(&self, w: &mut Writer) {
        w.u16(self.error.0);
        put_hint(w, self.leader_hint);
        w.array(&self.tenants, |w, t| {
            w.string(&t.name);
            w.u8(t.source);
            w.u32(t.resources);
        });
    }
    pub(crate) fn get(r: &mut Reader) -> Result<Self, DecodeError> {
        Ok(DescribeTenantsResponse {
            error: ErrorCode(r.u16()?),
            leader_hint: get_hint(r)?,
            // name, source, resources: 2 + 1 + 4 bytes.
            tenants: r.array(7, |r| Ok(TenantEntry { name: r.string()?, source: r.u8()?, resources: r.u32()? }))?,
        })
    }
}

/// Kinds of subjects in [`RoleBindingData`].
pub mod subject_kind {
    /// A principal by name.
    pub const USER: u8 = 0;
    /// A group at the identity provider.
    pub const GROUP: u8 = 1;
}

/// Roles in [`RoleBindingData`].
pub mod role {
    /// Everything, everywhere.
    pub const CLUSTER_ADMIN: u8 = 0;
    /// Creating, changing, deleting and binding resources in a tenant, and
    /// what the roles below may.
    pub const TENANT_ADMIN: u8 = 1;
    /// Writing to resources.
    pub const PRODUCER: u8 = 2;
    /// Reading from resources.
    pub const CONSUMER: u8 = 3;
    /// Seeing resources.
    pub const VIEWER: u8 = 4;
    /// Seeing everything, everywhere, and nothing else.
    pub const CLUSTER_VIEWER: u8 = 5;
    /// Seeing everything, the cluster's users, bindings, certificates and
    /// audit log, and changing nothing (ADR 0149).
    pub const CLUSTER_AUDITOR: u8 = 6;
}

/// A role granted to a user or group, in a tenant, for the resources whose
/// names start with `prefix`.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
pub struct RoleBindingData {
    /// [`subject_kind`].
    pub subject_kind: u8,
    /// The user or group.
    pub subject: String,
    /// [`role`].
    pub role: u8,
    /// The tenant; empty for [`role::CLUSTER_ADMIN`] and
    /// [`role::CLUSTER_VIEWER`].
    pub tenant: String,
    /// Only resources whose names start with this; empty for all.
    pub prefix: String,
}

fn put_binding_data(w: &mut Writer, b: &RoleBindingData) {
    w.u8(b.subject_kind);
    w.string(&b.subject);
    w.u8(b.role);
    w.string(&b.tenant);
    w.string(&b.prefix);
}

fn get_binding_data(r: &mut Reader) -> Result<RoleBindingData, DecodeError> {
    Ok(RoleBindingData {
        subject_kind: r.u8()?,
        subject: r.string()?,
        role: r.u8()?,
        tenant: r.string()?,
        prefix: r.string()?,
    })
}

/// The smallest [`RoleBindingData`]: two flags and three empty strings.
const BINDING_DATA_MIN: usize = 1 + 2 + 1 + 2 + 2;

/// Adds and removes role bindings (cluster admin). Answered with
/// [`AdminResponse`]. Removals apply before additions.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AlterRoleBindingsRequest {
    /// Bindings to add.
    pub add: Vec<RoleBindingData>,
    /// Bindings to remove.
    pub remove: Vec<RoleBindingData>,
}

impl AlterRoleBindingsRequest {
    pub(crate) fn put(&self, w: &mut Writer) {
        w.array(&self.add, put_binding_data);
        w.array(&self.remove, put_binding_data);
        w.no_tags();
    }
    pub(crate) fn get(r: &mut Reader) -> Result<Self, DecodeError> {
        let req = AlterRoleBindingsRequest {
            add: r.array(BINDING_DATA_MIN, get_binding_data)?,
            remove: r.array(BINDING_DATA_MIN, get_binding_data)?,
        };
        r.tags()?;
        Ok(req)
    }
}

/// Lists every role binding (cluster admin).
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct DescribeRoleBindingsRequest;

impl DescribeRoleBindingsRequest {
    pub(crate) fn put(&self, w: &mut Writer) {
        w.no_tags();
    }
    pub(crate) fn get(r: &mut Reader) -> Result<Self, DecodeError> {
        r.tags()?;
        Ok(DescribeRoleBindingsRequest)
    }
}

/// The role bindings, each with [`config_source`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DescribeRoleBindingsResponse {
    /// Outcome.
    pub error: ErrorCode,
    /// The metadata group's leader, with [`ErrorCode::NOT_LEADER`].
    pub leader_hint: Option<LeaderHint>,
    /// The bindings and where each comes from.
    pub bindings: Vec<(RoleBindingData, u8)>,
}

impl DescribeRoleBindingsResponse {
    pub(crate) fn put(&self, w: &mut Writer) {
        w.u16(self.error.0);
        put_hint(w, self.leader_hint);
        w.array(&self.bindings, |w, (b, source)| {
            put_binding_data(w, b);
            w.u8(*source);
        });
    }
    pub(crate) fn get(r: &mut Reader) -> Result<Self, DecodeError> {
        Ok(DescribeRoleBindingsResponse {
            error: ErrorCode(r.u16()?),
            leader_hint: get_hint(r)?,
            bindings: r.array(BINDING_DATA_MIN + 1, |r| Ok((get_binding_data(r)?, r.u8()?)))?,
        })
    }
}

/// Asks who the connection acts as, and with which roles.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct WhoAmIRequest;

impl WhoAmIRequest {
    pub(crate) fn put(&self, w: &mut Writer) {
        w.no_tags();
    }
    pub(crate) fn get(r: &mut Reader) -> Result<Self, DecodeError> {
        r.tags()?;
        Ok(WhoAmIRequest)
    }
}

/// Kinds of principals in [`WhoAmIResponse`].
pub mod principal_kind {
    /// Not authenticated, on a node that does not require it: may do
    /// everything.
    pub const ANONYMOUS: u8 = 0;
    /// A broker node.
    pub const NODE: u8 = 1;
    /// A user or service.
    pub const USER: u8 = 2;
}

/// Who the connection acts as.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WhoAmIResponse {
    /// [`principal_kind`].
    pub kind: u8,
    /// The name (the node id for a node).
    pub name: String,
    /// Groups at the identity provider.
    pub groups: Vec<String>,
    /// The bindings that apply, by name or by group.
    pub bindings: Vec<RoleBindingData>,
}

impl WhoAmIResponse {
    pub(crate) fn put(&self, w: &mut Writer) {
        w.u8(self.kind);
        w.string(&self.name);
        w.array(&self.groups, |w, g| w.string(g));
        w.array(&self.bindings, put_binding_data);
    }
    pub(crate) fn get(r: &mut Reader) -> Result<Self, DecodeError> {
        Ok(WhoAmIResponse {
            kind: r.u8()?,
            name: r.string()?,
            groups: r.array(2, Reader::string)?,
            bindings: r.array(BINDING_DATA_MIN, get_binding_data)?,
        })
    }
}

/// Adds a node to the cluster (cluster admin). Answered with
/// [`AdminResponse`] once the metadata group has it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AddNodeRequest {
    /// Its id: never used in this cluster before.
    pub node_id: u64,
    /// Where the other nodes reach it (`host:port`).
    pub peer: String,
    /// Where clients reach it (`host:port`).
    pub client: String,
    /// Its zone, for clients that fetch from a replica in theirs (ADR
    /// 0104). Tag 0.
    pub zone: Option<String>,
}

/// AddNode: the node's zone (ADR 0104).
const TAG_ZONE: u64 = 0;

impl AddNodeRequest {
    pub(crate) fn put(&self, w: &mut Writer) {
        w.u64(self.node_id);
        w.string(&self.peer);
        w.string(&self.client);
        match &self.zone {
            Some(zone) => {
                let mut v = Writer::new();
                v.string(zone);
                w.tags(&[(TAG_ZONE, v.finish())]);
            }
            None => w.no_tags(),
        }
    }
    pub(crate) fn get(r: &mut Reader) -> Result<Self, DecodeError> {
        let mut req = AddNodeRequest { node_id: r.u64()?, peer: r.string()?, client: r.string()?, zone: None };
        for (tag, value) in r.tags()? {
            let mut v = Reader::new(value);
            match tag {
                TAG_ZONE => req.zone = Some(v.string()?),
                // Unknown tags come from newer versions: skipped.
                _ => continue,
            }
            v.finish()?;
        }
        Ok(req)
    }
}

/// Starts draining a node: its replicas move to other nodes, then it
/// leaves the cluster (cluster admin). Answered with [`AdminResponse`]
/// once the drain has started, not when it is done.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RemoveNodeRequest {
    /// The node.
    pub node_id: u64,
}

impl RemoveNodeRequest {
    pub(crate) fn put(&self, w: &mut Writer) {
        w.u64(self.node_id);
        w.no_tags();
    }
    pub(crate) fn get(r: &mut Reader) -> Result<Self, DecodeError> {
        let req = RemoveNodeRequest { node_id: r.u64()? };
        r.tags()?;
        Ok(req)
    }
}

/// Lists the cluster's nodes.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct DescribeNodesRequest {
    /// Internal, for nodes (ADR 0105): the metadata index the asking node
    /// has applied. The metadata leader answers only once it has applied as
    /// much, so a node its own state lists, and that the answer leaves out,
    /// knows it was forgotten. Tag 0; clients leave it out.
    pub applied_at_least: Option<u64>,
}

/// Tag of [`DescribeNodesRequest::applied_at_least`].
const TAG_APPLIED_AT_LEAST: u64 = 0;

impl DescribeNodesRequest {
    pub(crate) fn put(&self, w: &mut Writer) {
        match self.applied_at_least {
            Some(index) => {
                let mut v = Writer::new();
                v.u64(index);
                w.tags(&[(TAG_APPLIED_AT_LEAST, v.finish())]);
            }
            None => w.no_tags(),
        }
    }
    pub(crate) fn get(r: &mut Reader) -> Result<Self, DecodeError> {
        let mut applied_at_least = None;
        for (tag, value) in r.tags()? {
            if tag == TAG_APPLIED_AT_LEAST {
                let mut v = Reader::new(value);
                applied_at_least = Some(v.u64()?);
                v.finish()?;
            }
            // Unknown tags come from newer versions: skipped.
        }
        Ok(DescribeNodesRequest { applied_at_least })
    }
}

/// States of a node in [`NodeEntry`].
pub mod node_state {
    /// Holds replicas; new ones may be placed on it.
    pub const ACTIVE: u8 = 0;
    /// Its replicas are moving to other nodes; then it leaves.
    pub const DRAINING: u8 = 1;
}

/// One node of the cluster.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NodeEntry {
    /// Its id.
    pub node_id: u64,
    /// Where the other nodes reach it.
    pub peer: String,
    /// Where clients reach it.
    pub client: String,
    /// [`node_state`].
    pub state: u8,
    /// Groups it is to be a voter of.
    pub replicas: u32,
    /// Of those, groups whose voters are not yet in place.
    pub moving: u32,
}

/// The cluster's nodes, from the metadata group's leader.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DescribeNodesResponse {
    /// Outcome.
    pub error: ErrorCode,
    /// The metadata group's leader, with [`ErrorCode::NOT_LEADER`].
    pub leader_hint: Option<LeaderHint>,
    /// The nodes, by id.
    pub nodes: Vec<NodeEntry>,
}

impl DescribeNodesResponse {
    pub(crate) fn put(&self, w: &mut Writer) {
        w.u16(self.error.0);
        put_hint(w, self.leader_hint);
        w.array(&self.nodes, |w, n| {
            w.u64(n.node_id);
            w.string(&n.peer);
            w.string(&n.client);
            w.u8(n.state);
            w.u32(n.replicas);
            w.u32(n.moving);
        });
    }
    pub(crate) fn get(r: &mut Reader) -> Result<Self, DecodeError> {
        Ok(DescribeNodesResponse {
            error: ErrorCode(r.u16()?),
            leader_hint: get_hint(r)?,
            nodes: r.array(30, |r| {
                Ok(NodeEntry {
                    node_id: r.u64()?,
                    peer: r.string()?,
                    client: r.string()?,
                    state: r.u8()?,
                    replicas: r.u32()?,
                    moving: r.u32()?,
                })
            })?,
        })
    }
}

/// A group's leader reports that the group's Raft membership has exactly
/// these voters and nothing in flight (internal, from a node). Answered
/// with [`AdminResponse`] once the metadata group has it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SettleVotersRequest {
    /// The group.
    pub group: u64,
    /// Its voters.
    pub voters: Vec<u64>,
}

impl SettleVotersRequest {
    pub(crate) fn put(&self, w: &mut Writer) {
        w.u64(self.group);
        w.array(&self.voters, |w, v| w.u64(*v));
        w.no_tags();
    }
    pub(crate) fn get(r: &mut Reader) -> Result<Self, DecodeError> {
        let req = SettleVotersRequest { group: r.u64()?, voters: r.array(8, |r| r.u64())? };
        r.tags()?;
        Ok(req)
    }
}

/// A node tells the metadata group's leader that it went low on disk or
/// back (internal, from a node, ADR 0124), at once and again until its own
/// view of the metadata state agrees. Answered with [`AdminResponse`] once
/// the change is committed, or at once when the state already says so.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ReportDiskRequest {
    /// The node reporting; a node reports only for itself.
    pub node_id: u32,
    /// Whether it is low now.
    pub low: bool,
}

impl ReportDiskRequest {
    pub(crate) fn put(&self, w: &mut Writer) {
        w.u32(self.node_id);
        w.u8(u8::from(self.low));
        w.no_tags();
    }
    pub(crate) fn get(r: &mut Reader) -> Result<Self, DecodeError> {
        let req = ReportDiskRequest { node_id: r.u32()?, low: r.u8()? != 0 };
        r.tags()?;
        Ok(req)
    }
}

/// Internal, from a node to the audit group's leader: audit events, each
/// in the audit log's own encoding, unchained (ADR 0149). Answered with
/// [`AdminResponse`] once they are applied.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AppendAuditRequest {
    /// The events.
    pub events: Vec<Bytes>,
}

impl AppendAuditRequest {
    pub(crate) fn put(&self, w: &mut Writer) {
        w.array(&self.events, |w, e| w.bytes(e));
        w.no_tags();
    }
    pub(crate) fn get(r: &mut Reader) -> Result<Self, DecodeError> {
        let events = r.array(4, |r| r.bytes())?;
        let req = AppendAuditRequest { events };
        r.tags()?;
        Ok(req)
    }
}

/// Internal, from a node to the metadata leader: an admin write the node
/// took from a client, to be run as the principal it names, as Kafka
/// forwards to its controller (KIP-590, ADR 0152). Answered with
/// [`ForwardResponse`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ForwardRequest {
    /// The signed-in user's name; empty for anonymous.
    pub principal: String,
    /// How its session signed in, [`crate::session_mechanism`].
    pub mechanism: u8,
    /// The groups its identity provider lists.
    pub idp_groups: Vec<String>,
    /// The client's address, as the forwarding node saw it.
    pub peer: String,
    /// The admin write: a whole native request frame, without the length
    /// prefix.
    pub request: Bytes,
    /// Tag 0: the Kafka topic the write concerns, which the metadata leader
    /// resolves to the resource the write names, in the broker's own
    /// encoding (ADR 0150). Absent for a write that names its resource.
    pub kafka_topic: Option<Bytes>,
}

/// [`ForwardRequest`]'s tag of the Kafka topic.
const TAG_KAFKA_TOPIC: u64 = 0;

impl ForwardRequest {
    pub(crate) fn put(&self, w: &mut Writer) {
        w.string(&self.principal);
        w.u8(self.mechanism);
        w.array(&self.idp_groups, |w, g| w.string(g));
        w.string(&self.peer);
        w.bytes(&self.request);
        match &self.kafka_topic {
            Some(topic) => w.tags(&[(TAG_KAFKA_TOPIC, topic.clone())]),
            None => w.no_tags(),
        }
    }
    pub(crate) fn get(r: &mut Reader) -> Result<Self, DecodeError> {
        let principal = r.string()?;
        let mechanism = r.u8()?;
        let idp_groups = r.array(2, |r| r.string())?;
        let peer = r.string()?;
        let request = r.bytes()?;
        let mut kafka_topic = None;
        for (tag, value) in r.tags()? {
            if tag == TAG_KAFKA_TOPIC {
                kafka_topic = Some(value);
            }
        }
        Ok(ForwardRequest { principal, mechanism, idp_groups, peer, request, kafka_topic })
    }
}

/// The answer to a [`ForwardRequest`]: the metadata leader's answer to the
/// admin write, as it would have gone to the client.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ForwardResponse {
    /// A whole native response frame, without the length prefix.
    pub response: Bytes,
}

impl ForwardResponse {
    pub(crate) fn put(&self, w: &mut Writer) {
        w.bytes(&self.response);
        w.no_tags();
    }
    pub(crate) fn get(r: &mut Reader) -> Result<Self, DecodeError> {
        let response = r.bytes()?;
        r.tags()?;
        Ok(ForwardResponse { response })
    }
}

/// Audit events (ADR 0149): from `from` on, at most `limit` (and at most
/// 1,000 or 1 MiB), those that match every filter given.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DescribeAuditRequest {
    /// The offset to start at; absent for the log's start.
    pub from: Option<u64>,
    /// Records at most; 0 for the node's most.
    pub limit: u32,
    /// Only events of this tenant.
    pub tenant: Option<String>,
    /// Only events of this principal (`user:alice`, `node:3`).
    pub principal: Option<String>,
    /// Only events of this kind (`change`, `sign_in`, `sign_in_refused`,
    /// `denied`, `revoked`, `dropped`).
    pub kind: Option<String>,
    /// Only events at or after this ms since the Unix epoch.
    pub since_ms: Option<u64>,
    /// Only events before this ms since the Unix epoch.
    pub until_ms: Option<u64>,
}

impl DescribeAuditRequest {
    pub(crate) fn put(&self, w: &mut Writer) {
        put_opt_u64(w, self.from);
        w.u32(self.limit);
        w.opt_string(self.tenant.as_deref());
        w.opt_string(self.principal.as_deref());
        w.opt_string(self.kind.as_deref());
        put_opt_u64(w, self.since_ms);
        put_opt_u64(w, self.until_ms);
        w.no_tags();
    }
    pub(crate) fn get(r: &mut Reader) -> Result<Self, DecodeError> {
        let req = DescribeAuditRequest {
            from: get_opt_u64(r)?,
            limit: r.u32()?,
            tenant: r.opt_string()?,
            principal: r.opt_string()?,
            kind: r.opt_string()?,
            since_ms: get_opt_u64(r)?,
            until_ms: get_opt_u64(r)?,
        };
        r.tags()?;
        Ok(req)
    }
}

/// One audit event in [`DescribeAuditResponse`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AuditRecord {
    /// Its offset in the audit log.
    pub offset: u64,
    /// When, ms since the Unix epoch, by the clock of the node that saw it.
    pub time_ms: u64,
    /// The node that saw it.
    pub node: u64,
    /// What happened.
    pub kind: String,
    /// Who: `user:alice`, `node:3`, `anonymous`.
    pub principal: String,
    /// How they signed in.
    pub mechanism: Option<String>,
    /// The identity provider group whose binding let them act.
    pub group: Option<String>,
    /// The tenant it concerns; empty for cluster-wide events.
    pub tenant: String,
    /// A change's or denied request's name.
    pub action: String,
    /// The name it concerns.
    pub resource: String,
    /// For a change, what it touched as it was, JSON.
    pub before: String,
    /// For a change, what it touched after, JSON.
    pub after: String,
    /// For refusals and denials, the error code.
    pub outcome: Option<u16>,
    /// The client's address.
    pub peer: String,
    /// How many identical events of one round it stands for.
    pub count: u32,
    /// For a change, its index in the metadata log.
    pub meta_index: Option<u64>,
    /// SHA-256 of the record before.
    pub prev_hash: Bytes,
    /// SHA-256 of this record.
    pub hash: Bytes,
}

/// [`ApiKey::DESCRIBE_AUDIT`]'s answer.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DescribeAuditResponse {
    /// Outcome.
    pub error: ErrorCode,
    /// The audit group's leader, with [`ErrorCode::NOT_LEADER`].
    pub leader_hint: Option<LeaderHint>,
    /// The matching events.
    pub records: Vec<AuditRecord>,
    /// Where to go on from: past what was read, matching or not.
    pub next: u64,
}

impl DescribeAuditResponse {
    pub(crate) fn put(&self, w: &mut Writer) {
        w.u16(self.error.0);
        w.array(&self.records, |w, e| {
            w.u64(e.offset);
            w.u64(e.time_ms);
            w.u64(e.node);
            for s in [&e.kind, &e.principal] {
                w.string(s);
            }
            w.opt_string(e.mechanism.as_deref());
            w.opt_string(e.group.as_deref());
            for s in [&e.tenant, &e.action, &e.resource, &e.before, &e.after] {
                w.string(s);
            }
            w.u8(u8::from(e.outcome.is_some()));
            w.u16(e.outcome.unwrap_or(0));
            w.string(&e.peer);
            w.u32(e.count);
            put_opt_u64(w, e.meta_index);
            w.bytes(&e.prev_hash);
            w.bytes(&e.hash);
            w.no_tags();
        });
        w.u64(self.next);
        put_hint(w, self.leader_hint);
    }
    pub(crate) fn get(r: &mut Reader) -> Result<Self, DecodeError> {
        let error = ErrorCode(r.u16()?);
        let records = r.array(8 * 3 + 2 * 9 + 2 + 3 + 2 + 4 + 1 + 8 + 1, |r| {
            let (offset, time_ms, node) = (r.u64()?, r.u64()?, r.u64()?);
            let (kind, principal) = (r.string()?, r.string()?);
            let (mechanism, group) = (r.opt_string()?, r.opt_string()?);
            let (tenant, action, resource, before, after) =
                (r.string()?, r.string()?, r.string()?, r.string()?, r.string()?);
            let some = r.u8()? != 0;
            let code = r.u16()?;
            let e = AuditRecord {
                offset,
                time_ms,
                node,
                kind,
                principal,
                mechanism,
                group,
                tenant,
                action,
                resource,
                before,
                after,
                outcome: some.then_some(code),
                peer: r.string()?,
                count: r.u32()?,
                meta_index: get_opt_u64(r)?,
                prev_hash: r.bytes()?,
                hash: r.bytes()?,
            };
            r.tags()?;
            Ok(e)
        })?;
        let next = r.u64()?;
        let leader_hint = get_hint(r)?;
        Ok(DescribeAuditResponse { error, leader_hint, records, next })
    }
}

/// A cluster version, the `major.minor` of a release, as one number:
/// `major << 16 | minor` (ADR 0127). Larger is newer.
pub mod cluster_version {
    /// The number for `major.minor`.
    pub const fn of(major: u16, minor: u16) -> u32 {
        (major as u32) << 16 | minor as u32
    }
    /// The major version.
    pub const fn major(v: u32) -> u16 {
        (v >> 16) as u16
    }
    /// The minor version.
    pub const fn minor(v: u32) -> u16 {
        v as u16
    }
}

/// What a [`TurnRequest`] asks for.
pub mod turn_action {
    /// To the node about to restart, from `lotse turn take` on its machine:
    /// the node checks that no group of its loses a quorum without it, then
    /// claims the turn for itself.
    pub const TAKE: u8 = 0;
    /// To the metadata leader, from the node: give it the turn.
    pub const CLAIM: u8 = 1;
    /// To the metadata leader: give the turn back. From the node once it
    /// restarted and is ready, or from `lotse turn release` on its machine.
    pub const RELEASE: u8 = 2;
}

/// The cluster's restart turn (internal, ADR 0127): one node at a time
/// restarts for an upgrade. A node asks only for itself. Answered with
/// [`AdminResponse`]: [`ErrorCode::TURN_UNAVAILABLE`], with the reason,
/// while the turn cannot be had now.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct TurnRequest {
    /// The node restarting.
    pub node_id: u32,
    /// [`turn_action`].
    pub action: u8,
    /// With [`turn_action::CLAIM`]: the instance of the node's process, a
    /// number it drew at start. The node gives the turn back only under
    /// another instance, once it restarted.
    pub instance: u64,
}

impl TurnRequest {
    pub(crate) fn put(&self, w: &mut Writer) {
        w.u32(self.node_id);
        w.u8(self.action);
        w.u64(self.instance);
        w.no_tags();
    }
    pub(crate) fn get(r: &mut Reader) -> Result<Self, DecodeError> {
        let req = TurnRequest { node_id: r.u32()?, action: r.u8()?, instance: r.u64()? };
        r.tags()?;
        Ok(req)
    }
}

/// A node tells the metadata leader its release and the cluster versions
/// it supports (internal, ADR 0127), at start and again while the metadata
/// state says otherwise; a node reports only for itself. Answered with
/// [`AdminResponse`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ReportVersionRequest {
    /// The node reporting.
    pub node_id: u32,
    /// Its release, such as `0.5.2`.
    pub release: String,
    /// The oldest cluster version it runs with ([`cluster_version`]).
    pub oldest: u32,
    /// The newest, its own.
    pub newest: u32,
}

impl ReportVersionRequest {
    pub(crate) fn put(&self, w: &mut Writer) {
        w.u32(self.node_id);
        w.string(&self.release);
        w.u32(self.oldest);
        w.u32(self.newest);
        w.no_tags();
    }
    pub(crate) fn get(r: &mut Reader) -> Result<Self, DecodeError> {
        let req = ReportVersionRequest { node_id: r.u32()?, release: r.string()?, oldest: r.u32()?, newest: r.u32()? };
        r.tags()?;
        Ok(req)
    }
}

/// Changes a rolling upgrade (cluster admin, ADR 0127): pauses or resumes
/// restart turns, gives back the turn a node holds, or raises the cluster
/// version. Absent fields change nothing. Answered with [`AdminResponse`]
/// once committed.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct AlterUpgradeRequest {
    /// Pause turns (`true`) or resume them (`false`). Tag 0.
    pub hold: Option<bool>,
    /// Give back the turn this node holds. Tag 1.
    pub release_turn: Option<u64>,
    /// Raise the cluster version to this ([`cluster_version`]). Tag 2.
    pub cluster_version: Option<u32>,
}

const TAG_HOLD: u64 = 0;
const TAG_RELEASE_TURN: u64 = 1;
const TAG_CLUSTER_VERSION: u64 = 2;

impl AlterUpgradeRequest {
    pub(crate) fn put(&self, w: &mut Writer) {
        let mut tags = Vec::new();
        if let Some(hold) = self.hold {
            let mut v = Writer::new();
            v.u8(u8::from(hold));
            tags.push((TAG_HOLD, v.finish()));
        }
        if let Some(node) = self.release_turn {
            let mut v = Writer::new();
            v.u64(node);
            tags.push((TAG_RELEASE_TURN, v.finish()));
        }
        if let Some(version) = self.cluster_version {
            let mut v = Writer::new();
            v.u32(version);
            tags.push((TAG_CLUSTER_VERSION, v.finish()));
        }
        w.tags(&tags);
    }
    pub(crate) fn get(r: &mut Reader) -> Result<Self, DecodeError> {
        let mut req = AlterUpgradeRequest::default();
        for (tag, value) in r.tags()? {
            let mut v = Reader::new(value);
            match tag {
                TAG_HOLD => req.hold = Some(v.u8()? != 0),
                TAG_RELEASE_TURN => req.release_turn = Some(v.u64()?),
                TAG_CLUSTER_VERSION => req.cluster_version = Some(v.u32()?),
                // Unknown tags come from newer versions: skipped.
                _ => continue,
            }
            v.finish()?;
        }
        Ok(req)
    }
}

/// Asks where a rolling upgrade stands (a cluster admin or viewer, ADR
/// 0127).
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct DescribeUpgradeRequest;

impl DescribeUpgradeRequest {
    pub(crate) fn put(&self, w: &mut Writer) {
        w.no_tags();
    }
    pub(crate) fn get(r: &mut Reader) -> Result<Self, DecodeError> {
        r.tags()?;
        Ok(DescribeUpgradeRequest)
    }
}

/// One node in [`DescribeUpgradeResponse`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct UpgradeNode {
    /// Its id.
    pub node_id: u64,
    /// Its release; empty until it reported, and then the versions mean
    /// nothing.
    pub release: String,
    /// The oldest cluster version it runs with.
    pub oldest: u32,
    /// The newest, its own.
    pub newest: u32,
}

/// The node holding the restart turn, in [`DescribeUpgradeResponse`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct UpgradeTurn {
    /// The node.
    pub node_id: u64,
    /// Millisecond it got the turn in, by the metadata leader's clock, since
    /// the Unix epoch.
    pub since_ms: u64,
}

/// Where a rolling upgrade stands, from the metadata group's leader.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DescribeUpgradeResponse {
    /// Outcome.
    pub error: ErrorCode,
    /// The metadata group's leader, with [`ErrorCode::NOT_LEADER`].
    pub leader_hint: Option<LeaderHint>,
    /// The cluster version in force ([`cluster_version`]); `None` while it
    /// has none yet. Version 0.0 is a version too.
    pub cluster_version: Option<u32>,
    /// Whether turns are paused.
    pub held: bool,
    /// The node holding the turn, if any.
    pub turn: Option<UpgradeTurn>,
    /// Every node of the cluster, by id.
    pub nodes: Vec<UpgradeNode>,
}

impl DescribeUpgradeResponse {
    pub(crate) fn put(&self, w: &mut Writer) {
        w.u16(self.error.0);
        match self.cluster_version {
            Some(v) => {
                w.u8(1);
                w.u32(v);
            }
            None => w.u8(0),
        }
        w.u8(u8::from(self.held));
        match self.turn {
            Some(t) => {
                w.u8(1);
                w.u64(t.node_id);
                w.u64(t.since_ms);
            }
            None => w.u8(0),
        }
        w.array(&self.nodes, |w, n| {
            w.u64(n.node_id);
            w.string(&n.release);
            w.u32(n.oldest);
            w.u32(n.newest);
        });
        // The leader hint is the structure's block of tagged fields.
        put_hint(w, self.leader_hint);
    }
    pub(crate) fn get(r: &mut Reader) -> Result<Self, DecodeError> {
        let error = ErrorCode(r.u16()?);
        let cluster_version = match r.u8()? {
            0 => None,
            _ => Some(r.u32()?),
        };
        let held = r.u8()? != 0;
        let turn = match r.u8()? {
            0 => None,
            _ => Some(UpgradeTurn { node_id: r.u64()?, since_ms: r.u64()? }),
        };
        let nodes = r.array(17, |r| {
            Ok(UpgradeNode { node_id: r.u64()?, release: r.string()?, oldest: r.u32()?, newest: r.u32()? })
        })?;
        Ok(DescribeUpgradeResponse { error, leader_hint: get_hint(r)?, cluster_version, held, turn, nodes })
    }
}

/// A queue's leader forwards messages to its dead-letter queue (internal,
/// from a node). Answered with [`OutcomeResponse`] once the queue's leader
/// has them committed. Sending a message again is harmless: the receiving
/// queue knows what it took from the source (ADR 0055).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DeadLetterRequest {
    /// The dead-letter queue.
    pub queue_id: u64,
    /// The messages, each a one-record batch that carries its origin in
    /// its headers.
    pub batches: Vec<Bytes>,
}

impl DeadLetterRequest {
    pub(crate) fn put(&self, w: &mut Writer) {
        w.u64(self.queue_id);
        w.array(&self.batches, |w, b| w.bytes(b));
        w.no_tags();
    }
    pub(crate) fn get(r: &mut Reader) -> Result<Self, DecodeError> {
        let req = DeadLetterRequest { queue_id: r.u64()?, batches: r.array(4, |r| r.bytes())? };
        r.tags()?;
        Ok(req)
    }
}

/// A partition's leader asks the transaction coordinator, before it takes a
/// producer's first transactional batch of an epoch, whether that
/// transaction is open and holds the partition (internal, from a node).
/// Pins the leader of a partition of a stream or queue created at runtime to
/// one of its voters, or unpins it (cluster admin, ADR 0065). The pin is
/// stored in the metadata group: the group's leader hands over to the node
/// and the automatic spreading of leaders (ADR 0050) leaves it there while
/// the node is a voter. Answered with [`AdminResponse`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MoveLeaderRequest {
    /// The stream or queue.
    pub resource_id: u64,
    /// The partition (0 for a queue).
    pub partition: u32,
    /// The node to lead it; 0 unpins it, so leaders spread by themselves.
    pub node_id: u64,
}

impl MoveLeaderRequest {
    pub(crate) fn put(&self, w: &mut Writer) {
        w.u64(self.resource_id);
        w.u32(self.partition);
        w.u64(self.node_id);
        w.no_tags();
    }
    pub(crate) fn get(r: &mut Reader) -> Result<Self, DecodeError> {
        let req = MoveLeaderRequest { resource_id: r.u64()?, partition: r.u32()?, node_id: r.u64()? };
        r.tags()?;
        Ok(req)
    }
}

/// Places a partition of a stream or queue created at runtime on the named
/// nodes (cluster admin, ADR 0115), as Kafka's partition reassignment does.
/// The metadata group records the voters, the group's leader moves its
/// replicas through learners and joint consensus, and the spreading of
/// replicas (ADR 0050) leaves the partition where it was placed; a drained
/// node's replica still moves. An empty `voters` lets the planner manage
/// the partition again. Answered with [`AdminResponse`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ReassignPartitionRequest {
    /// The stream or queue.
    pub resource_id: u64,
    /// The partition (0 for a queue).
    pub partition: u32,
    /// The nodes to hold it, distinct; empty to release it.
    pub voters: Vec<u64>,
}

impl ReassignPartitionRequest {
    pub(crate) fn put(&self, w: &mut Writer) {
        w.u64(self.resource_id);
        w.u32(self.partition);
        w.array(&self.voters, |w, v| w.u64(*v));
        w.no_tags();
    }
    pub(crate) fn get(r: &mut Reader) -> Result<Self, DecodeError> {
        let req =
            ReassignPartitionRequest { resource_id: r.u64()?, partition: r.u32()?, voters: r.array(8, Reader::u64)? };
        r.tags()?;
        Ok(req)
    }
}

/// Raises the partition count of a stream created at runtime to `count`
/// (tenant admin, ADR 0074). New partitions are placed like those of a new
/// stream, with as many replicas as the stream's first partition; existing
/// partitions are not touched, and a count is never lowered. Answered with
/// [`AdminResponse`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CreatePartitionsRequest {
    /// The stream.
    pub resource_id: u64,
    /// The partition count it is to have.
    pub count: u32,
}

impl CreatePartitionsRequest {
    pub(crate) fn put(&self, w: &mut Writer) {
        w.u64(self.resource_id);
        w.u32(self.count);
        w.no_tags();
    }
    pub(crate) fn get(r: &mut Reader) -> Result<Self, DecodeError> {
        let req = CreatePartitionsRequest { resource_id: r.u64()?, count: r.u32()? };
        r.tags()?;
        Ok(req)
    }
}

/// Revokes a user's or an IdP group's sessions (cluster admin, ADR 0070):
/// every node ends the sessions that authenticated before `before_ms` and
/// refuses tokens issued before it. Answered with [`AdminResponse`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RevokeSessionsRequest {
    /// [`subject_kind`]: a user or a group.
    pub subject_kind: u8,
    /// The user or group.
    pub subject: String,
    /// Milliseconds since the Unix epoch; 0 for now, by the metadata
    /// leader's clock.
    pub before_ms: u64,
}

impl RevokeSessionsRequest {
    pub(crate) fn put(&self, w: &mut Writer) {
        w.u8(self.subject_kind);
        w.string(&self.subject);
        w.u64(self.before_ms);
        w.no_tags();
    }
    pub(crate) fn get(r: &mut Reader) -> Result<Self, DecodeError> {
        let req = RevokeSessionsRequest { subject_kind: r.u8()?, subject: r.string()?, before_ms: r.u64()? };
        r.tags()?;
        Ok(req)
    }
}

/// Revokes one client certificate (cluster admin, ADR 0090): every node
/// refuses it from the moment it applies the entry and ends the connections
/// that showed it. The CRL file stays as it is. Answered with
/// [`AdminResponse`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RevokeCertificateRequest {
    /// SHA-256 of the issuer's DER name and authority key identifier (ADR 0096) (32 bytes),
    /// as `lotse_rt::CertInfo` has it.
    pub issuer: Bytes,
    /// The serial number, big-endian, as the certificate has it.
    pub serial: Bytes,
    /// Milliseconds since the Unix epoch at which the certificate stops being
    /// valid. The entry is dropped after that: an expired certificate is
    /// refused anyway.
    pub not_after_ms: u64,
    /// Why, for the people who read the list later; may be empty.
    pub reason: String,
}

impl RevokeCertificateRequest {
    pub(crate) fn put(&self, w: &mut Writer) {
        w.bytes(&self.issuer);
        w.bytes(&self.serial);
        w.u64(self.not_after_ms);
        w.string(&self.reason);
        w.no_tags();
    }
    pub(crate) fn get(r: &mut Reader) -> Result<Self, DecodeError> {
        let req = RevokeCertificateRequest {
            issuer: r.bytes()?,
            serial: r.bytes()?,
            not_after_ms: r.u64()?,
            reason: r.string()?,
        };
        r.tags()?;
        Ok(req)
    }
}

/// How a certificate stands in an inventory entry (ADR 0091).
pub mod certificate_state {
    /// Valid, and not ending within 30 days.
    pub const VALID: u8 = 0;
    /// Valid, and ending within 30 days.
    pub const EXPIRING: u8 = 1;
    /// Past its end.
    pub const EXPIRED: u8 = 2;
    /// Revoked by a cluster admin (`RevokeCertificate`).
    pub const REVOKED: u8 = 3;
}

/// Where a certificate request stands (ADR 0092).
pub mod certificate_request_state {
    /// Waiting for the CA holder.
    pub const PENDING: u8 = 0;
    /// Signed; the certificate is in the entry.
    pub const SIGNED: u8 = 1;
    /// Unsigned past its seven days.
    pub const EXPIRED: u8 = 2;
}

/// Lists the client certificates the cluster has seen or had revoked
/// (cluster admin, ADR 0091).
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct DescribeCertificatesRequest;

impl DescribeCertificatesRequest {
    pub(crate) fn put(&self, w: &mut Writer) {
        w.no_tags();
    }
    pub(crate) fn get(r: &mut Reader) -> Result<Self, DecodeError> {
        r.tags()?;
        Ok(DescribeCertificatesRequest)
    }
}

/// One client certificate in the inventory.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CertificateEntry {
    /// SHA-256 of the issuer's DER name and authority key identifier (ADR 0096) (32 bytes).
    pub issuer: Bytes,
    /// The serial number, big-endian.
    pub serial: Bytes,
    /// The principal it names (its common name); empty for a certificate
    /// that was revoked before any node saw it.
    pub principal: String,
    /// First millisecond it is valid in, since the Unix epoch; 0 if unknown.
    pub not_before_ms: u64,
    /// Millisecond it stops being valid in, since the Unix epoch.
    pub not_after_ms: u64,
    /// When a node first accepted it, ms since the Unix epoch; 0 if none did.
    pub first_seen_ms: u64,
    /// When a node last accepted it, as far as nodes report: at most an
    /// hour late.
    pub last_seen_ms: u64,
    /// [`certificate_state`].
    pub state: u8,
    /// Why it was revoked; empty if it was not.
    pub reason: String,
    /// When it was revoked, ms since the Unix epoch; 0 if it was not.
    pub revoked_at_ms: u64,
}

/// The inventory, by expiry.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DescribeCertificatesResponse {
    /// Outcome.
    pub error: ErrorCode,
    /// The metadata group's leader, with [`ErrorCode::NOT_LEADER`].
    pub leader_hint: Option<LeaderHint>,
    /// The answering node's clock, ms since the Unix epoch, which the
    /// states are computed against.
    pub now_ms: u64,
    /// The certificates.
    pub certificates: Vec<CertificateEntry>,
}

impl DescribeCertificatesResponse {
    pub(crate) fn put(&self, w: &mut Writer) {
        w.u16(self.error.0);
        put_hint(w, self.leader_hint);
        w.u64(self.now_ms);
        w.array(&self.certificates, |w, c| {
            w.bytes(&c.issuer);
            w.bytes(&c.serial);
            w.string(&c.principal);
            w.u64(c.not_before_ms);
            w.u64(c.not_after_ms);
            w.u64(c.first_seen_ms);
            w.u64(c.last_seen_ms);
            w.u8(c.state);
            w.string(&c.reason);
            w.u64(c.revoked_at_ms);
        });
    }
    pub(crate) fn get(r: &mut Reader) -> Result<Self, DecodeError> {
        Ok(DescribeCertificatesResponse {
            error: ErrorCode(r.u16()?),
            leader_hint: get_hint(r)?,
            now_ms: r.u64()?,
            // 4 + 4 + 2 + 4 * 8 + 1 + 2 + 8 bytes at least.
            certificates: r.array(53, |r| {
                Ok(CertificateEntry {
                    issuer: r.bytes()?,
                    serial: r.bytes()?,
                    principal: r.string()?,
                    not_before_ms: r.u64()?,
                    not_after_ms: r.u64()?,
                    first_seen_ms: r.u64()?,
                    last_seen_ms: r.u64()?,
                    state: r.u8()?,
                    reason: r.string()?,
                    revoked_at_ms: r.u64()?,
                })
            })?,
        })
    }
}

/// Lists the open client sessions of the node it is sent to (ADR 0121).
/// Cluster admins and cluster viewers get every session; anyone else the
/// sessions made with their own name.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct DescribeSessionsRequest;

impl DescribeSessionsRequest {
    pub(crate) fn put(&self, w: &mut Writer) {
        w.no_tags();
    }
    pub(crate) fn get(r: &mut Reader) -> Result<Self, DecodeError> {
        r.tags()?;
        Ok(DescribeSessionsRequest)
    }
}

/// Who a session acts as, in [`SessionEntry`].
pub mod session_principal {
    /// Nobody in particular: the node requires no authentication.
    pub const ANONYMOUS: u8 = 0;
    /// A user or service, by name.
    pub const USER: u8 = 1;
    /// A broker node, by its certificate; the name is its id.
    pub const NODE: u8 = 2;
}

/// How a session signed in, in [`SessionEntry`].
pub mod session_mechanism {
    /// It did not: the node requires no authentication.
    pub const NONE: u8 = 0;
    /// With its TLS client certificate.
    pub const CERTIFICATE: u8 = 1;
    /// SASL SCRAM-SHA-512.
    pub const SCRAM_SHA_512: u8 = 2;
    /// SASL OAUTHBEARER.
    pub const OAUTHBEARER: u8 = 3;
    /// An access token (`lotse_auth::token`); the entry names it in
    /// `token_id`.
    pub const TOKEN: u8 = 4;
    /// SASL SCRAM-SHA-256, on a Kafka listener only (ADR 0157).
    pub const SCRAM_SHA_256: u8 = 5;
    /// SASL PLAIN, on a Kafka listener over TLS only (ADR 0157).
    pub const PLAIN: u8 = 6;
}

/// One open client session on a node.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SessionEntry {
    /// [`session_principal`].
    pub principal_kind: u8,
    /// The user's name, or the node's id; empty for anonymous.
    pub name: String,
    /// Groups at the identity provider (OAUTHBEARER only).
    pub groups: Vec<String>,
    /// [`session_mechanism`].
    pub mechanism: u8,
    /// The other end's address as the node sees it.
    pub peer: String,
    /// When the connection was made, ms since the Unix epoch.
    pub connected_ms: u64,
    /// When its credential dates from, ms since the Unix epoch: a token's
    /// issue time (0 without one), the SCRAM login, or the connection. A
    /// session revocation (ADR 0070) after it ends the session.
    pub credential_ms: u64,
    /// When the session ends unless renewed, ms since the Unix epoch; 0 for
    /// one that lasts as long as the connection.
    pub expires_ms: u64,
    /// The id of the access token the session signed in with; absent for
    /// every other mechanism (tag 0).
    pub token_id: Option<u64>,
}

/// A node's open client sessions, oldest first.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DescribeSessionsResponse {
    /// Outcome.
    pub error: ErrorCode,
    /// The answering node.
    pub node_id: u32,
    /// The answering node's clock, ms since the Unix epoch.
    pub now_ms: u64,
    /// The sessions the asker may see.
    pub sessions: Vec<SessionEntry>,
}

impl DescribeSessionsResponse {
    pub(crate) fn put(&self, w: &mut Writer) {
        w.u16(self.error.0);
        w.u32(self.node_id);
        w.u64(self.now_ms);
        w.array(&self.sessions, |w, s| {
            w.u8(s.principal_kind);
            w.string(&s.name);
            w.array(&s.groups, |w, g| w.string(g));
            w.u8(s.mechanism);
            w.string(&s.peer);
            w.u64(s.connected_ms);
            w.u64(s.credential_ms);
            w.u64(s.expires_ms);
            match s.token_id {
                Some(id) => {
                    let mut v = Writer::new();
                    v.u64(id);
                    w.tags(&[(TAG_TOKEN_ID, v.finish())]);
                }
                None => w.no_tags(),
            }
        });
        w.no_tags();
    }
    pub(crate) fn get(r: &mut Reader) -> Result<Self, DecodeError> {
        let (error, node_id, now_ms) = (ErrorCode(r.u16()?), r.u32()?, r.u64()?);
        // kind, name, no groups, mechanism, peer, three times, no tags.
        let sessions = r.array(1 + 2 + 1 + 1 + 2 + 3 * 8 + 1, |r| {
            let mut s = SessionEntry {
                principal_kind: r.u8()?,
                name: r.string()?,
                groups: r.array(2, Reader::string)?,
                mechanism: r.u8()?,
                peer: r.string()?,
                connected_ms: r.u64()?,
                credential_ms: r.u64()?,
                expires_ms: r.u64()?,
                token_id: None,
            };
            for (tag, value) in r.tags()? {
                if tag == TAG_TOKEN_ID {
                    let mut v = Reader::new(value);
                    s.token_id = Some(v.u64()?);
                    v.finish()?;
                }
            }
            Ok(s)
        })?;
        r.tags()?;
        Ok(DescribeSessionsResponse { error, node_id, now_ms, sessions })
    }
}

/// One accepted client certificate, as a node reports it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SeenCertificate {
    /// SHA-256 of the issuer's DER name and authority key identifier (ADR 0096) (32 bytes).
    pub issuer: Bytes,
    /// The serial number, big-endian.
    pub serial: Bytes,
    /// The principal it names.
    pub principal: String,
    /// First millisecond it is valid in.
    pub not_before_ms: u64,
    /// Millisecond it stops being valid in.
    pub not_after_ms: u64,
    /// When the node accepted it, by its clock.
    pub seen_ms: u64,
}

/// A node reports client certificates it accepted (internal: only broker
/// nodes may send it, ADR 0091). Answered with [`AdminResponse`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RecordCertificatesRequest {
    /// The certificates, at most a few hundred.
    pub certificates: Vec<SeenCertificate>,
}

impl RecordCertificatesRequest {
    pub(crate) fn put(&self, w: &mut Writer) {
        w.array(&self.certificates, |w, c| {
            w.bytes(&c.issuer);
            w.bytes(&c.serial);
            w.string(&c.principal);
            w.u64(c.not_before_ms);
            w.u64(c.not_after_ms);
            w.u64(c.seen_ms);
        });
        w.no_tags();
    }
    pub(crate) fn get(r: &mut Reader) -> Result<Self, DecodeError> {
        // 4 + 4 + 2 + 3 * 8 bytes at least.
        let certificates = r.array(34, |r| {
            Ok(SeenCertificate {
                issuer: r.bytes()?,
                serial: r.bytes()?,
                principal: r.string()?,
                not_before_ms: r.u64()?,
                not_after_ms: r.u64()?,
                seen_ms: r.u64()?,
            })
        })?;
        r.tags()?;
        Ok(RecordCertificatesRequest { certificates })
    }
}

/// Asks the CA holder for a client certificate (cluster admin, ADR 0092).
/// Answered with [`AdminResponse`]. The request's id is the SHA-256 of
/// `csr`, so the same request sent twice is one request.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RequestCertificateRequest {
    /// The principal the certificate will name: its common name.
    pub principal: String,
    /// A PKCS#10 certificate signing request in DER form, made by the
    /// requester; its private key never reaches the cluster.
    pub csr: Bytes,
}

impl RequestCertificateRequest {
    pub(crate) fn put(&self, w: &mut Writer) {
        w.string(&self.principal);
        w.bytes(&self.csr);
        w.no_tags();
    }
    pub(crate) fn get(r: &mut Reader) -> Result<Self, DecodeError> {
        let principal = r.string()?;
        let csr = r.bytes()?;
        r.tags()?;
        Ok(RequestCertificateRequest { principal, csr })
    }
}

/// Lists the certificate requests (cluster admin, ADR 0092).
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct DescribeCertificateRequestsRequest;

impl DescribeCertificateRequestsRequest {
    pub(crate) fn put(&self, w: &mut Writer) {
        w.no_tags();
    }
    pub(crate) fn get(r: &mut Reader) -> Result<Self, DecodeError> {
        r.tags()?;
        Ok(DescribeCertificateRequestsRequest)
    }
}

/// One certificate request.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CertificateRequestEntry {
    /// SHA-256 of the signing request (32 bytes).
    pub id: Bytes,
    /// The principal asked for.
    pub principal: String,
    /// The signing request, DER.
    pub csr: Bytes,
    /// Who asked.
    pub requested_by: String,
    /// When, ms since the Unix epoch.
    pub requested_at_ms: u64,
    /// When an unsigned request lapses, ms since the Unix epoch.
    pub expires_at_ms: u64,
    /// [`certificate_request_state`].
    pub state: u8,
    /// The signed certificate, DER; empty until signed.
    pub certificate: Bytes,
    /// When it was signed, ms since the Unix epoch; 0 if not yet.
    pub signed_at_ms: u64,
}

/// The requests, newest first.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DescribeCertificateRequestsResponse {
    /// Outcome.
    pub error: ErrorCode,
    /// The metadata group's leader, with [`ErrorCode::NOT_LEADER`].
    pub leader_hint: Option<LeaderHint>,
    /// The answering node's clock, ms since the Unix epoch.
    pub now_ms: u64,
    /// The requests.
    pub requests: Vec<CertificateRequestEntry>,
}

impl DescribeCertificateRequestsResponse {
    pub(crate) fn put(&self, w: &mut Writer) {
        w.u16(self.error.0);
        put_hint(w, self.leader_hint);
        w.u64(self.now_ms);
        w.array(&self.requests, |w, c| {
            w.bytes(&c.id);
            w.string(&c.principal);
            w.bytes(&c.csr);
            w.string(&c.requested_by);
            w.u64(c.requested_at_ms);
            w.u64(c.expires_at_ms);
            w.u8(c.state);
            w.bytes(&c.certificate);
            w.u64(c.signed_at_ms);
        });
    }
    pub(crate) fn get(r: &mut Reader) -> Result<Self, DecodeError> {
        Ok(DescribeCertificateRequestsResponse {
            error: ErrorCode(r.u16()?),
            leader_hint: get_hint(r)?,
            now_ms: r.u64()?,
            // 4 + 2 + 4 + 2 + 2 * 8 + 1 + 4 + 8 bytes at least.
            requests: r.array(41, |r| {
                Ok(CertificateRequestEntry {
                    id: r.bytes()?,
                    principal: r.string()?,
                    csr: r.bytes()?,
                    requested_by: r.string()?,
                    requested_at_ms: r.u64()?,
                    expires_at_ms: r.u64()?,
                    state: r.u8()?,
                    certificate: r.bytes()?,
                    signed_at_ms: r.u64()?,
                })
            })?,
        })
    }
}

/// The CA holder records the certificate it signed for a request
/// (cluster admin, ADR 0092). Answered with [`AdminResponse`]. The broker
/// takes it only if it has the request's key and principal, is signed by
/// one of the cluster's CA certificates and says of itself what the facts
/// beside it say (ADR 0096).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RecordCertificateRequest {
    /// The request it answers: SHA-256 of its signing request.
    pub id: Bytes,
    /// The signed certificate, DER.
    pub certificate: Bytes,
    /// SHA-256 of the issuer's DER name and authority key identifier (ADR 0096) (32 bytes).
    pub issuer: Bytes,
    /// The serial number, big-endian.
    pub serial: Bytes,
    /// First millisecond it is valid in.
    pub not_before_ms: u64,
    /// Millisecond it stops being valid in.
    pub not_after_ms: u64,
}

impl RecordCertificateRequest {
    pub(crate) fn put(&self, w: &mut Writer) {
        w.bytes(&self.id);
        w.bytes(&self.certificate);
        w.bytes(&self.issuer);
        w.bytes(&self.serial);
        w.u64(self.not_before_ms);
        w.u64(self.not_after_ms);
        w.no_tags();
    }
    pub(crate) fn get(r: &mut Reader) -> Result<Self, DecodeError> {
        let req = RecordCertificateRequest {
            id: r.bytes()?,
            certificate: r.bytes()?,
            issuer: r.bytes()?,
            serial: r.bytes()?,
            not_before_ms: r.u64()?,
            not_after_ms: r.u64()?,
        };
        r.tags()?;
        Ok(req)
    }
}

/// `RenewCertificate` (ADR 0123): renews the client certificate the
/// connection was made with. Only a connection that authenticated with a
/// client certificate may send it, once that certificate is in its renewal
/// window. The metadata leader signs a certificate with the request's key,
/// for the principal the connection's certificate names, and records it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RenewCertificateRequest {
    /// A PKCS #10 signing request, DER, signed with the new key. Its
    /// subject and extensions are ignored.
    pub csr: Bytes,
}

impl RenewCertificateRequest {
    pub(crate) fn put(&self, w: &mut Writer) {
        w.bytes(&self.csr);
        w.no_tags();
    }
    pub(crate) fn get(r: &mut Reader) -> Result<Self, DecodeError> {
        let req = RenewCertificateRequest { csr: r.bytes()? };
        r.tags()?;
        Ok(req)
    }
}

/// Answer to [`RenewCertificateRequest`].
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct RenewCertificateResponse {
    /// Outcome.
    pub error: ErrorCode,
    /// Why, for a refusal.
    pub error_msg: Option<String>,
    /// The metadata group's leader, with [`ErrorCode::NOT_LEADER`].
    pub leader_hint: Option<LeaderHint>,
    /// The new certificate first, then the renewal CA's, DER: what the
    /// client shows from now on, with its new key.
    pub chain: Vec<Bytes>,
    /// Millisecond the new certificate stops being valid in, since the
    /// Unix epoch.
    pub not_after_ms: u64,
}

impl RenewCertificateResponse {
    pub(crate) fn put(&self, w: &mut Writer) {
        w.u16(self.error.0);
        w.opt_string(self.error_msg.as_deref());
        w.array(&self.chain, |w, c| w.bytes(c));
        w.u64(self.not_after_ms);
        // The leader hint is the structure's block of tagged fields.
        put_hint(w, self.leader_hint);
    }
    pub(crate) fn get(r: &mut Reader) -> Result<Self, DecodeError> {
        let error = ErrorCode(r.u16()?);
        let error_msg = r.opt_string()?;
        // A certificate is at least its length prefix.
        let chain = r.array(4, |r| r.bytes())?;
        let not_after_ms = r.u64()?;
        Ok(RenewCertificateResponse { error, error_msg, leader_hint: get_hint(r)?, chain, not_after_ms })
    }
}

/// `CreateToken`: records an access token. The client makes the secret and
/// sends only its hash, so no node ever sees the secret. Answered with
/// [`CreateTokenResponse`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CreateTokenRequest {
    /// A label for the owner's own use.
    pub name: String,
    /// The user the token acts as.
    pub owner: String,
    /// The lifetime class the server maps to a duration.
    pub lifetime: u8,
    /// SHA-256 of the secret (32 bytes); the server checks the length, the
    /// codec does not.
    pub secret_hash: Bytes,
    /// Tag 0: a Kafka delegation token (ADR 0159): the id the node that drew
    /// the secret chose for it and the token's SCRAM credentials, derived
    /// from its text. Sent only by a node, only while cluster version 0.5
    /// is in force; a node of an earlier release does not know the tag. A
    /// client's own request with it is refused with `INVALID_REQUEST`.
    /// Boxed: every request is as large as the largest.
    pub kafka: Option<Box<KafkaTokenData>>,
}

/// [`CreateTokenRequest`]'s tag of a Kafka delegation token.
const TAG_KAFKA_TOKEN: u64 = 0;

/// What a Kafka delegation token adds to an access token (ADR 0159): an id
/// chosen before the record is written, because its SCRAM password, the
/// token's text, names the id, and the SCRAM credentials of that password.
/// Never the secret.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct KafkaTokenData {
    /// The token's id, at least 2^63, so it never meets an id a record's
    /// index gives.
    pub id: u64,
    /// The SCRAM-SHA-256 credential.
    pub sha256: ScramCredentialData,
    /// The SCRAM-SHA-512 credential.
    pub sha512: ScramCredentialData,
}

impl CreateTokenRequest {
    pub(crate) fn put(&self, w: &mut Writer) {
        w.string(&self.name);
        w.string(&self.owner);
        w.u8(self.lifetime);
        w.bytes(&self.secret_hash);
        let mut tags = Vec::new();
        if let Some(k) = &self.kafka {
            let mut v = Writer::new();
            v.u64(k.id);
            k.sha256.put(&mut v);
            k.sha512.put(&mut v);
            tags.push((TAG_KAFKA_TOKEN, v.finish()));
        }
        w.tags(&tags);
    }
    pub(crate) fn get(r: &mut Reader) -> Result<Self, DecodeError> {
        let (name, owner, lifetime, secret_hash) = (r.string()?, r.string()?, r.u8()?, r.bytes()?);
        let mut kafka = None;
        for (tag, value) in r.tags()? {
            if tag == TAG_KAFKA_TOKEN {
                let mut v = Reader::new(value);
                let id = v.u64()?;
                let (sha256, sha512) = (ScramCredentialData::get(&mut v)?, ScramCredentialData::get(&mut v)?);
                v.finish()?;
                kafka = Some(Box::new(KafkaTokenData { id, sha256, sha512 }));
            }
        }
        Ok(CreateTokenRequest { name, owner, lifetime, secret_hash, kafka })
    }
}

/// Answer to [`CreateTokenRequest`].
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct CreateTokenResponse {
    /// Outcome.
    pub error: ErrorCode,
    /// Why, for a refusal.
    pub error_msg: Option<String>,
    /// The metadata group's leader, with [`ErrorCode::NOT_LEADER`].
    pub leader_hint: Option<LeaderHint>,
    /// The token's id; 0 on a refusal.
    pub id: u64,
    /// Millisecond the token stops being valid in, since the Unix epoch.
    pub expires_at_ms: u64,
}

impl CreateTokenResponse {
    pub(crate) fn put(&self, w: &mut Writer) {
        w.u16(self.error.0);
        w.opt_string(self.error_msg.as_deref());
        w.u64(self.id);
        w.u64(self.expires_at_ms);
        // The leader hint is the structure's block of tagged fields.
        put_hint(w, self.leader_hint);
    }
    pub(crate) fn get(r: &mut Reader) -> Result<Self, DecodeError> {
        let error = ErrorCode(r.u16()?);
        let error_msg = r.opt_string()?;
        let (id, expires_at_ms) = (r.u64()?, r.u64()?);
        Ok(CreateTokenResponse { error, error_msg, leader_hint: get_hint(r)?, id, expires_at_ms })
    }
}

/// `DescribeTokens`: lists access tokens, never their secrets. A cluster
/// admin sees everyone's; anyone else only their own. Answered with
/// [`DescribeTokensResponse`].
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct DescribeTokensRequest {
    /// Only this owner's tokens; absent for all the asker may see.
    pub owner: Option<String>,
}

impl DescribeTokensRequest {
    pub(crate) fn put(&self, w: &mut Writer) {
        w.opt_string(self.owner.as_deref());
        w.no_tags();
    }
    pub(crate) fn get(r: &mut Reader) -> Result<Self, DecodeError> {
        let req = DescribeTokensRequest { owner: r.opt_string()? };
        r.tags()?;
        Ok(req)
    }
}

/// One access token in [`DescribeTokensResponse`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TokenEntry {
    /// The token's id.
    pub id: u64,
    /// Its label.
    pub name: String,
    /// The user it acts as.
    pub owner: String,
    /// When it was created, ms since the Unix epoch.
    pub created_at_ms: u64,
    /// When it stops being valid, ms since the Unix epoch.
    pub expires_at_ms: u64,
    /// Who created it.
    pub created_by: String,
}

/// Answer to [`DescribeTokensRequest`].
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct DescribeTokensResponse {
    /// Outcome.
    pub error: ErrorCode,
    /// The metadata group's leader, with [`ErrorCode::NOT_LEADER`].
    pub leader_hint: Option<LeaderHint>,
    /// The tokens the asker may see.
    pub tokens: Vec<TokenEntry>,
}

impl DescribeTokensResponse {
    pub(crate) fn put(&self, w: &mut Writer) {
        w.u16(self.error.0);
        w.array(&self.tokens, |w, t| {
            w.u64(t.id);
            w.string(&t.name);
            w.string(&t.owner);
            w.u64(t.created_at_ms);
            w.u64(t.expires_at_ms);
            w.string(&t.created_by);
            w.no_tags();
        });
        // The leader hint is the structure's block of tagged fields.
        put_hint(w, self.leader_hint);
    }
    pub(crate) fn get(r: &mut Reader) -> Result<Self, DecodeError> {
        let error = ErrorCode(r.u16()?);
        // id, name, owner, two times, created_by, no tags.
        let tokens = r.array(8 + 2 + 2 + 8 + 8 + 2 + 1, |r| {
            let t = TokenEntry {
                id: r.u64()?,
                name: r.string()?,
                owner: r.string()?,
                created_at_ms: r.u64()?,
                expires_at_ms: r.u64()?,
                created_by: r.string()?,
            };
            r.tags()?;
            Ok(t)
        })?;
        Ok(DescribeTokensResponse { error, leader_hint: get_hint(r)?, tokens })
    }
}

/// `RevokeToken`: ends an access token by id; every node refuses it from
/// the moment it applies the entry and ends the sessions that used it.
/// Answered with [`AdminResponse`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RevokeTokenRequest {
    /// The token's id.
    pub id: u64,
}

impl RevokeTokenRequest {
    pub(crate) fn put(&self, w: &mut Writer) {
        w.u64(self.id);
        w.no_tags();
    }
    pub(crate) fn get(r: &mut Reader) -> Result<Self, DecodeError> {
        let req = RevokeTokenRequest { id: r.u64()? };
        r.tags()?;
        Ok(req)
    }
}

/// `AlterQuota` (ADR 0147): sets or removes a storage limit of a tenant
/// (`prefix` empty) or of the resources whose names start with `prefix` in
/// it. Served by the metadata group's leader; answered with
/// [`AdminResponse`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AlterQuotaRequest {
    /// The tenant.
    pub tenant: String,
    /// A name prefix; empty for the tenant's own limit.
    pub prefix: String,
    /// The limit in bytes, every replica counted; absent removes it.
    pub bytes: Option<u64>,
}

impl AlterQuotaRequest {
    pub(crate) fn put(&self, w: &mut Writer) {
        w.string(&self.tenant);
        w.string(&self.prefix);
        put_opt_u64(w, self.bytes);
        w.no_tags();
    }
    pub(crate) fn get(r: &mut Reader) -> Result<Self, DecodeError> {
        let req = AlterQuotaRequest { tenant: r.string()?, prefix: r.string()?, bytes: get_opt_u64(r)? };
        r.tags()?;
        Ok(req)
    }
}

/// `DescribeQuotas` (ADR 0147): the storage limits and usage of the
/// tenants the asker may see. Served by the metadata group's leader, which
/// counts the usage; answered with [`DescribeQuotasResponse`].
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct DescribeQuotasRequest {
    /// Only this tenant; absent for every tenant the asker may see.
    pub tenant: Option<String>,
}

impl DescribeQuotasRequest {
    pub(crate) fn put(&self, w: &mut Writer) {
        w.opt_string(self.tenant.as_deref());
        w.no_tags();
    }
    pub(crate) fn get(r: &mut Reader) -> Result<Self, DecodeError> {
        let req = DescribeQuotasRequest { tenant: r.opt_string()? };
        r.tags()?;
        Ok(req)
    }
}

/// One limit, or one tenant without a limit, in [`DescribeQuotasResponse`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct QuotaEntry {
    /// The tenant.
    pub tenant: String,
    /// The name prefix; empty for the tenant's own limit, or for a tenant
    /// listed without one.
    pub prefix: String,
    /// The limit in bytes; absent for a tenant listed without a limit.
    pub bytes: Option<u64>,
    /// A cluster admin set it, so only a cluster admin changes it.
    pub set_by_cluster_admin: bool,
    /// The limit is full: new data under it is refused.
    pub full: bool,
    /// Bytes used at the last count, every replica counted; absent before
    /// the first count.
    pub used_bytes: Option<u64>,
}

/// Answer to [`DescribeQuotasRequest`].
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct DescribeQuotasResponse {
    /// Outcome.
    pub error: ErrorCode,
    /// The metadata group's leader, with [`ErrorCode::NOT_LEADER`].
    pub leader_hint: Option<LeaderHint>,
    /// When usage was last counted, ms since the Unix epoch; absent before
    /// the first count.
    pub counted_at_ms: Option<u64>,
    /// The limits, and the tenants without one.
    pub quotas: Vec<QuotaEntry>,
}

impl DescribeQuotasResponse {
    pub(crate) fn put(&self, w: &mut Writer) {
        w.u16(self.error.0);
        put_opt_u64(w, self.counted_at_ms);
        w.array(&self.quotas, |w, q| {
            w.string(&q.tenant);
            w.string(&q.prefix);
            put_opt_u64(w, q.bytes);
            w.u8(u8::from(q.set_by_cluster_admin));
            w.u8(u8::from(q.full));
            put_opt_u64(w, q.used_bytes);
            w.no_tags();
        });
        // The leader hint is the structure's block of tagged fields.
        put_hint(w, self.leader_hint);
    }
    pub(crate) fn get(r: &mut Reader) -> Result<Self, DecodeError> {
        let error = ErrorCode(r.u16()?);
        let counted_at_ms = get_opt_u64(r)?;
        // tenant, prefix, bytes?, two flags, used?, no tags.
        let quotas = r.array(2 + 2 + 1 + 1 + 1 + 1 + 1, |r| {
            let q = QuotaEntry {
                tenant: r.string()?,
                prefix: r.string()?,
                bytes: get_opt_u64(r)?,
                set_by_cluster_admin: r.u8()? != 0,
                full: r.u8()? != 0,
                used_bytes: get_opt_u64(r)?,
            };
            r.tags()?;
            Ok(q)
        })?;
        Ok(DescribeQuotasResponse { error, leader_hint: get_hint(r)?, counted_at_ms, quotas })
    }
}

/// A user or an identity provider group a limit applies to (ADR 0148).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SubjectRef {
    /// An IdP group rather than a user.
    pub group: bool,
    /// The user's or group's name.
    pub name: String,
}

fn put_opt_subject(w: &mut Writer, s: Option<&SubjectRef>) {
    match s {
        None => w.u8(0),
        Some(s) => {
            w.u8(1);
            w.u8(u8::from(s.group));
            w.string(&s.name);
        }
    }
}

fn get_opt_subject(r: &mut Reader) -> Result<Option<SubjectRef>, DecodeError> {
    if r.u8()? == 0 {
        return Ok(None);
    }
    Ok(Some(SubjectRef { group: r.u8()? != 0, name: r.string()? }))
}

/// `AlterRate` (ADR 0148): sets or removes a byte rate of a tenant
/// (`subject` absent) or of one user's or IdP group's traffic in it, on
/// each node, both directions at once. Served by the metadata group's
/// leader; answered with [`AdminResponse`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AlterRateRequest {
    /// The tenant.
    pub tenant: String,
    /// The user or group; absent for the tenant's own rate.
    pub subject: Option<SubjectRef>,
    /// Produced and published bytes per second; absent for no limit.
    pub in_bps: Option<u64>,
    /// Fetched and delivered bytes per second; absent for no limit. Both
    /// absent removes the rate.
    pub out_bps: Option<u64>,
    /// Tag 0: change only these directions, added (1 in, 2 out, 3 both),
    /// and keep the other as it is when the change applies (ADR 0158): each
    /// set from `in_bps` or `out_bps`, or removed when that is absent; a
    /// direction not named must be absent. Without it both are set, as
    /// before. Send it only while cluster version 0.5 is in force: a node
    /// takes it from then, and a node of an earlier release does not know
    /// the tag and would read the request as removing the other direction.
    /// Only a node sends it, for Kafka.
    pub directions: Option<u8>,
}

/// `AlterRateRequest` tag: the directions it changes (ADR 0158).
const TAG_DIRECTIONS: u64 = 0;

impl AlterRateRequest {
    pub(crate) fn put(&self, w: &mut Writer) {
        w.string(&self.tenant);
        put_opt_subject(w, self.subject.as_ref());
        put_opt_u64(w, self.in_bps);
        put_opt_u64(w, self.out_bps);
        match self.directions {
            Some(d) => {
                let mut v = Writer::new();
                v.u8(d);
                w.tags(&[(TAG_DIRECTIONS, v.finish())]);
            }
            None => w.no_tags(),
        }
    }
    pub(crate) fn get(r: &mut Reader) -> Result<Self, DecodeError> {
        let mut req = AlterRateRequest {
            tenant: r.string()?,
            subject: get_opt_subject(r)?,
            in_bps: get_opt_u64(r)?,
            out_bps: get_opt_u64(r)?,
            directions: None,
        };
        for (tag, value) in r.tags()? {
            if tag == TAG_DIRECTIONS {
                let mut v = Reader::new(value);
                req.directions = Some(v.u8()?);
                v.finish()?;
            }
        }
        Ok(req)
    }
}

/// `AlterConnectionLimit` (ADR 0148): sets or removes how many connections
/// a user or IdP group's member (each on their own), or every principal by
/// default (`subject` absent), may hold open on one node. Served by the
/// metadata group's leader; answered with [`AdminResponse`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AlterConnectionLimitRequest {
    /// The user or group; absent for the default.
    pub subject: Option<SubjectRef>,
    /// The limit; absent removes it.
    pub max: Option<u32>,
}

impl AlterConnectionLimitRequest {
    pub(crate) fn put(&self, w: &mut Writer) {
        put_opt_subject(w, self.subject.as_ref());
        w.u8(u8::from(self.max.is_some()));
        w.u32(self.max.unwrap_or(0));
        w.no_tags();
    }
    pub(crate) fn get(r: &mut Reader) -> Result<Self, DecodeError> {
        let subject = get_opt_subject(r)?;
        let some = r.u8()? != 0;
        let max = r.u32()?;
        let req = AlterConnectionLimitRequest { subject, max: some.then_some(max) };
        r.tags()?;
        Ok(req)
    }
}

/// `DescribeLimits` (ADR 0148): the rates of the tenants the asker may see
/// and the connection limits that concern it (all of them for a cluster
/// admin or viewer). Answered by any node from its applied metadata state;
/// answered with [`DescribeLimitsResponse`].
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct DescribeLimitsRequest {
    /// Only this tenant's rates; absent for every tenant the asker may see.
    pub tenant: Option<String>,
}

impl DescribeLimitsRequest {
    pub(crate) fn put(&self, w: &mut Writer) {
        w.opt_string(self.tenant.as_deref());
        w.no_tags();
    }
    pub(crate) fn get(r: &mut Reader) -> Result<Self, DecodeError> {
        let req = DescribeLimitsRequest { tenant: r.opt_string()? };
        r.tags()?;
        Ok(req)
    }
}

/// One rate in [`DescribeLimitsResponse`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RateEntry {
    /// The tenant.
    pub tenant: String,
    /// The user or group; absent for the tenant's own rate.
    pub subject: Option<SubjectRef>,
    /// Produced and published bytes per second, if limited.
    pub in_bps: Option<u64>,
    /// Fetched and delivered bytes per second, if limited.
    pub out_bps: Option<u64>,
    /// A cluster admin set it, so only a cluster admin changes it.
    pub set_by_cluster_admin: bool,
}

/// One connection limit in [`DescribeLimitsResponse`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ConnectionLimitEntry {
    /// The user or group; absent for the default.
    pub subject: Option<SubjectRef>,
    /// Open connections on one node.
    pub max: u32,
}

/// Answer to [`DescribeLimitsRequest`].
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct DescribeLimitsResponse {
    /// Outcome.
    pub error: ErrorCode,
    /// The metadata group's leader, with [`ErrorCode::NOT_LEADER`].
    pub leader_hint: Option<LeaderHint>,
    /// The rates.
    pub rates: Vec<RateEntry>,
    /// The connection limits.
    pub connection_limits: Vec<ConnectionLimitEntry>,
}

impl DescribeLimitsResponse {
    pub(crate) fn put(&self, w: &mut Writer) {
        w.u16(self.error.0);
        w.array(&self.rates, |w, e| {
            w.string(&e.tenant);
            put_opt_subject(w, e.subject.as_ref());
            put_opt_u64(w, e.in_bps);
            put_opt_u64(w, e.out_bps);
            w.u8(u8::from(e.set_by_cluster_admin));
            w.no_tags();
        });
        w.array(&self.connection_limits, |w, e| {
            put_opt_subject(w, e.subject.as_ref());
            w.u32(e.max);
            w.no_tags();
        });
        // The leader hint is the structure's block of tagged fields.
        put_hint(w, self.leader_hint);
    }
    pub(crate) fn get(r: &mut Reader) -> Result<Self, DecodeError> {
        let error = ErrorCode(r.u16()?);
        // tenant, subject, in?, out?, flag, no tags.
        let rates = r.array(2 + 1 + 1 + 1 + 1 + 1, |r| {
            let e = RateEntry {
                tenant: r.string()?,
                subject: get_opt_subject(r)?,
                in_bps: get_opt_u64(r)?,
                out_bps: get_opt_u64(r)?,
                set_by_cluster_admin: r.u8()? != 0,
            };
            r.tags()?;
            Ok(e)
        })?;
        // subject, max, no tags.
        let connection_limits = r.array(1 + 4 + 1, |r| {
            let e = ConnectionLimitEntry { subject: get_opt_subject(r)?, max: r.u32()? };
            r.tags()?;
            Ok(e)
        })?;
        Ok(DescribeLimitsResponse { error, leader_hint: get_hint(r)?, rates, connection_limits })
    }
}

/// `PurgeQueue` and `Requeue` (ADR 0064): an action on a queue's ready
/// messages, served by the queue's leader. Each request acts on at most a
/// few thousand messages below `up_to`; the answer says whether more are
/// left, and the client sends the same request with the answer's `up_to`
/// until none are, so that messages produced meanwhile are left alone.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct QueueActionRequest {
    /// The queue; for `Requeue`, a dead-letter queue.
    pub queue_id: u64,
    /// Act only below this offset; 0: below the queue's end as the leader
    /// sees it now.
    pub up_to: u64,
}

impl QueueActionRequest {
    pub(crate) fn put(&self, w: &mut Writer) {
        w.u64(self.queue_id);
        w.u64(self.up_to);
        w.no_tags();
    }
    pub(crate) fn get(r: &mut Reader) -> Result<Self, DecodeError> {
        let req = QueueActionRequest { queue_id: r.u64()?, up_to: r.u64()? };
        r.tags()?;
        Ok(req)
    }
}

/// The answer to a [`QueueActionRequest`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct QueueActionResponse {
    /// Outcome.
    pub error: ErrorCode,
    /// Why, for a refusal.
    pub error_msg: Option<String>,
    /// Messages purged or requeued by this request, once written.
    pub count: u64,
    /// The bound it acted below; send it again to go on.
    pub up_to: u64,
    /// Whether ready messages below `up_to` are left for another request.
    pub more: bool,
    /// The queue's leader, with [`ErrorCode::NOT_LEADER`].
    pub leader_hint: Option<LeaderHint>,
}

impl QueueActionResponse {
    pub(crate) fn put(&self, w: &mut Writer) {
        w.u16(self.error.0);
        w.opt_string(self.error_msg.as_deref());
        w.u64(self.count);
        w.u64(self.up_to);
        w.u8(u8::from(self.more));
        put_hint(w, self.leader_hint);
    }
    pub(crate) fn get(r: &mut Reader) -> Result<Self, DecodeError> {
        Ok(QueueActionResponse {
            error: ErrorCode(r.u16()?),
            error_msg: r.opt_string()?,
            count: r.u64()?,
            up_to: r.u64()?,
            more: r.u8()? != 0,
            leader_hint: get_hint(r)?,
        })
    }
}

/// Whether a partition holds anything (internal, [`ApiKey::CHECK_EMPTY`],
/// ADR 0063): sent by the metadata leader to the partition's leader before a
/// conditional delete. Answered with [`OutcomeResponse`]: `NONE` if it holds
/// nothing, [`ErrorCode::RESOURCE_NOT_EMPTY`] if it does, `NOT_LEADER` with a
/// hint elsewhere.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CheckEmptyRequest {
    /// The stream or queue.
    pub resource_id: u64,
    /// The partition (0 for a queue).
    pub partition: u32,
}

impl CheckEmptyRequest {
    pub(crate) fn put(&self, w: &mut Writer) {
        w.u64(self.resource_id);
        w.u32(self.partition);
        w.no_tags();
    }
    pub(crate) fn get(r: &mut Reader) -> Result<Self, DecodeError> {
        let req = CheckEmptyRequest { resource_id: r.u64()?, partition: r.u32()? };
        r.tags()?;
        Ok(req)
    }
}

/// Answered with [`OutcomeResponse`]: `NONE` if so, `INVALID_TXN_STATE` if
/// not, `PRODUCER_FENCED` for an older epoch (ADR 0057).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct VerifyTxnRequest {
    /// The transactional id the produce came with.
    pub txn_id: String,
    /// The tenant the transactional id lives in (ADR 0062); sent as a tag,
    /// absent for [`DEFAULT_TENANT`].
    pub tenant: String,
    /// The batch's producer id.
    pub producer_id: u64,
    /// The batch's producer epoch.
    pub producer_epoch: u16,
    /// The partition's stream or queue.
    pub resource_id: u64,
    /// The partition.
    pub partition: u32,
    /// Tag 2: add the partition to the transaction if it does not hold it
    /// (Kafka's transaction version 2, ADR 0155), instead of only asking.
    /// Absent when false; sent only while cluster version 0.5 is in force,
    /// so a node of an earlier release never meets it.
    pub add: bool,
}

impl VerifyTxnRequest {
    pub(crate) fn put(&self, w: &mut Writer) {
        w.string(&self.txn_id);
        w.u64(self.producer_id);
        w.u16(self.producer_epoch);
        w.u64(self.resource_id);
        w.u32(self.partition);
        if !self.add {
            return put_tenant(w, &self.tenant);
        }
        let mut tags = Vec::new();
        if self.tenant != DEFAULT_TENANT {
            let mut v = Writer::new();
            v.string(&self.tenant);
            tags.push((TAG_TENANT, v.finish()));
        }
        let mut v = Writer::new();
        v.u8(1);
        tags.push((TAG_VERIFY_ADD, v.finish()));
        w.tags(&tags);
    }
    pub(crate) fn get(r: &mut Reader) -> Result<Self, DecodeError> {
        let mut req = VerifyTxnRequest {
            tenant: DEFAULT_TENANT.to_string(),
            txn_id: r.string()?,
            producer_id: r.u64()?,
            producer_epoch: r.u16()?,
            resource_id: r.u64()?,
            partition: r.u32()?,
            add: false,
        };
        for (tag, value) in r.tags()? {
            let mut v = Reader::new(value);
            match tag {
                TAG_TENANT => req.tenant = v.string()?,
                TAG_VERIFY_ADD => req.add = v.u8()? != 0,
                // Unknown tags come from newer versions: skipped.
                _ => continue,
            }
            v.finish()?;
        }
        Ok(req)
    }
}

/// What [`ListOffsetsPartition::timestamp`] may ask for besides a time.
pub mod list_offsets {
    /// The offset after the last one a reader may see: the high watermark,
    /// or the last stable offset for read_committed.
    pub const LATEST: i64 = -1;
    /// The first offset still in the log.
    pub const EARLIEST: i64 = -2;
}

/// Looks up offsets in stream partitions by time, or at either end (ADR 0059).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ListOffsetsRequest {
    /// [`isolation`]: what `LATEST` means and where a time lookup stops.
    pub isolation: u8,
    /// The partitions, per stream.
    pub resources: Vec<ListOffsetsResource>,
    /// Tag 0: a follower may answer from what it has committed and applied,
    /// as for [`FetchRequest::allow_follower`] (ADR 0116). Its end may lag
    /// the leader's. A follower that lags too far answers `NOT_LEADER`.
    pub allow_follower: bool,
}

/// The partitions of one stream to look up.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ListOffsetsResource {
    /// The stream.
    pub resource_id: u64,
    /// Its partitions.
    pub partitions: Vec<ListOffsetsPartition>,
}

/// One partition to look up.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ListOffsetsPartition {
    /// Partition number.
    pub partition: u32,
    /// Milliseconds since the epoch, or [`list_offsets::LATEST`] or
    /// [`list_offsets::EARLIEST`].
    pub timestamp: i64,
}

impl ListOffsetsRequest {
    pub(crate) fn put(&self, w: &mut Writer) {
        w.u8(self.isolation);
        w.array(&self.resources, |w, res| {
            w.u64(res.resource_id);
            w.array(&res.partitions, |w, p| {
                w.u32(p.partition);
                w.i64(p.timestamp);
                w.no_tags();
            });
            w.no_tags();
        });
        if self.allow_follower {
            w.tags(&[(TAG_ALLOW_FOLLOWER, Bytes::from_static(&[1]))]);
        } else {
            w.no_tags();
        }
    }
    pub(crate) fn get(r: &mut Reader) -> Result<Self, DecodeError> {
        let isolation = r.u8()?;
        let resources = r.array(10, |r| {
            let resource_id = r.u64()?;
            let partitions = r.array(13, |r| {
                let p = ListOffsetsPartition { partition: r.u32()?, timestamp: r.i64()? };
                r.tags()?;
                Ok(p)
            })?;
            r.tags()?;
            Ok(ListOffsetsResource { resource_id, partitions })
        })?;
        let mut allow_follower = false;
        for (tag, value) in r.tags()? {
            let mut v = Reader::new(value);
            match tag {
                TAG_ALLOW_FOLLOWER => allow_follower = v.u8()? != 0,
                // Unknown tags come from newer versions: skipped.
                _ => continue,
            }
            v.finish()?;
        }
        Ok(ListOffsetsRequest { isolation, resources, allow_follower })
    }
}

/// The answer for one partition.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ListOffsetsPartitionResponse {
    /// Partition number.
    pub partition: u32,
    /// Outcome.
    pub error: ErrorCode,
    /// The offset: for a time, the first offset of the first data batch
    /// with a record at or after it, or the latest offset if there is none.
    pub offset: u64,
    /// For a time lookup that found a batch, its newest record's
    /// timestamp; -1 otherwise.
    pub timestamp: i64,
    /// The leader, with [`ErrorCode::NOT_LEADER`].
    pub leader_hint: Option<LeaderHint>,
}

/// The answers for one stream.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ListOffsetsResourceResponse {
    /// The stream.
    pub resource_id: u64,
    /// Its partitions.
    pub partitions: Vec<ListOffsetsPartitionResponse>,
}

/// Answer to [`ListOffsetsRequest`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ListOffsetsResponse {
    /// Per stream, in the order asked.
    pub resources: Vec<ListOffsetsResourceResponse>,
}

impl ListOffsetsResponse {
    pub(crate) fn put(&self, w: &mut Writer) {
        w.array(&self.resources, |w, res| {
            w.u64(res.resource_id);
            w.array(&res.partitions, |w, p| {
                w.u32(p.partition);
                w.u16(p.error.0);
                w.u64(p.offset);
                w.i64(p.timestamp);
                put_hint(w, p.leader_hint);
            });
            w.no_tags();
        });
        w.no_tags();
    }
    pub(crate) fn get(r: &mut Reader) -> Result<Self, DecodeError> {
        let resources = r.array(10, |r| {
            let resource_id = r.u64()?;
            let partitions = r.array(23, |r| {
                Ok(ListOffsetsPartitionResponse {
                    partition: r.u32()?,
                    error: ErrorCode(r.u16()?),
                    offset: r.u64()?,
                    timestamp: r.i64()?,
                    leader_hint: get_hint(r)?,
                })
            })?;
            r.tags()?;
            Ok(ListOffsetsResourceResponse { resource_id, partitions })
        })?;
        r.tags()?;
        Ok(ListOffsetsResponse { resources })
    }
}

/// The codes of a Kafka ACL's fields as the ACL requests carry them (ADR
/// 0156): Kafka's own numbers for resource types, pattern types, operations
/// and permissions, with Kafka's two filter values.
pub mod acl_code {
    /// In a filter: any value of the field.
    pub const ANY: u8 = 1;
    /// In a filter's pattern type: every literal, `*` or prefixed entry
    /// that covers the filter's resource name (Kafka's `MATCH`).
    pub const MATCH: u8 = 2;
}

/// One Kafka ACL entry (ADR 0156), each field as Kafka numbers it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AclBinding {
    /// Topic 2, Group 3, Cluster 4, TransactionalId 5, DelegationToken 6.
    pub resource_type: u8,
    /// The resource's name, a prefix, or `*`.
    pub resource_name: String,
    /// Literal 3 or Prefixed 4.
    pub pattern: u8,
    /// `User:<name>`, `User:*` or `Group:<name>`.
    pub principal: String,
    /// An address, or `*`.
    pub host: String,
    /// All 2, Read 3, Write 4, Create 5, Delete 6, Alter 7, Describe 8,
    /// ClusterAction 9, DescribeConfigs 10, AlterConfigs 11,
    /// IdempotentWrite 12, CreateTokens 13, DescribeTokens 14.
    pub operation: u8,
    /// Deny 2 or Allow 3.
    pub permission: u8,
}

fn put_acl(w: &mut Writer, a: &AclBinding) {
    w.u8(a.resource_type);
    w.string(&a.resource_name);
    w.u8(a.pattern);
    w.string(&a.principal);
    w.string(&a.host);
    w.u8(a.operation);
    w.u8(a.permission);
    w.no_tags();
}

fn get_acl(r: &mut Reader) -> Result<AclBinding, DecodeError> {
    let a = AclBinding {
        resource_type: r.u8()?,
        resource_name: r.string()?,
        pattern: r.u8()?,
        principal: r.string()?,
        host: r.string()?,
        operation: r.u8()?,
        permission: r.u8()?,
    };
    r.tags()?;
    Ok(a)
}

/// type, name, pattern, principal, host, operation, permission, no tags.
const ACL_MIN: usize = 1 + 2 + 1 + 2 + 2 + 1 + 1 + 1;

fn put_acls(w: &mut Writer, acls: &[AclBinding]) {
    w.array(acls, put_acl);
}

fn get_acls(r: &mut Reader) -> Result<Vec<AclBinding>, DecodeError> {
    r.array(ACL_MIN, get_acl)
}

/// Which ACLs a describe or delete asks for (ADR 0156): [`acl_code::ANY`]
/// or an absent string matches every value of a field.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AclFilter {
    /// A resource type, or [`acl_code::ANY`].
    pub resource_type: u8,
    /// The resource name exactly (with [`acl_code::MATCH`], the name an
    /// entry must cover); absent for any.
    pub resource_name: Option<String>,
    /// A pattern type, [`acl_code::ANY`] or [`acl_code::MATCH`].
    pub pattern: u8,
    /// The principal exactly; absent for any.
    pub principal: Option<String>,
    /// The host exactly; absent for any.
    pub host: Option<String>,
    /// An operation, or [`acl_code::ANY`].
    pub operation: u8,
    /// A permission, or [`acl_code::ANY`].
    pub permission: u8,
}

impl Default for AclFilter {
    fn default() -> Self {
        AclFilter {
            resource_type: acl_code::ANY,
            resource_name: None,
            pattern: acl_code::ANY,
            principal: None,
            host: None,
            operation: acl_code::ANY,
            permission: acl_code::ANY,
        }
    }
}

fn put_acl_filter(w: &mut Writer, f: &AclFilter) {
    w.u8(f.resource_type);
    w.opt_string(f.resource_name.as_deref());
    w.u8(f.pattern);
    w.opt_string(f.principal.as_deref());
    w.opt_string(f.host.as_deref());
    w.u8(f.operation);
    w.u8(f.permission);
    w.no_tags();
}

fn get_acl_filter(r: &mut Reader) -> Result<AclFilter, DecodeError> {
    let f = AclFilter {
        resource_type: r.u8()?,
        resource_name: r.opt_string()?,
        pattern: r.u8()?,
        principal: r.opt_string()?,
        host: r.opt_string()?,
        operation: r.u8()?,
        permission: r.u8()?,
    };
    r.tags()?;
    Ok(f)
}

/// `CreateAcls` (ADR 0156): adds Kafka ACLs to a tenant, all in one
/// metadata change; an entry already there stays as it is. Needs a tenant
/// admin role of the whole tenant or a cluster admin's, whatever ACLs hold;
/// from cluster version 0.5. Answered with [`AdminResponse`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CreateAclsRequest {
    /// The tenant.
    pub tenant: String,
    /// The entries.
    pub acls: Vec<AclBinding>,
}

impl CreateAclsRequest {
    pub(crate) fn put(&self, w: &mut Writer) {
        w.string(&self.tenant);
        put_acls(w, &self.acls);
        w.no_tags();
    }
    pub(crate) fn get(r: &mut Reader) -> Result<Self, DecodeError> {
        let req = CreateAclsRequest { tenant: r.string()?, acls: get_acls(r)? };
        r.tags()?;
        Ok(req)
    }
}

/// `DescribeAcls` (ADR 0156): a tenant's Kafka ACLs a filter matches. Needs
/// the same role as [`CreateAclsRequest`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DescribeAclsRequest {
    /// The tenant.
    pub tenant: String,
    /// Which entries.
    pub filter: AclFilter,
}

impl DescribeAclsRequest {
    pub(crate) fn put(&self, w: &mut Writer) {
        w.string(&self.tenant);
        put_acl_filter(w, &self.filter);
        w.no_tags();
    }
    pub(crate) fn get(r: &mut Reader) -> Result<Self, DecodeError> {
        let req = DescribeAclsRequest { tenant: r.string()?, filter: get_acl_filter(r)? };
        r.tags()?;
        Ok(req)
    }
}

/// Answer to [`DescribeAclsRequest`].
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct DescribeAclsResponse {
    /// Outcome.
    pub error: ErrorCode,
    /// Why, for a refusal.
    pub error_msg: Option<String>,
    /// The metadata group's leader, with [`ErrorCode::NOT_LEADER`].
    pub leader_hint: Option<LeaderHint>,
    /// The entries, in a fixed order.
    pub acls: Vec<AclBinding>,
}

impl DescribeAclsResponse {
    pub(crate) fn put(&self, w: &mut Writer) {
        w.u16(self.error.0);
        w.opt_string(self.error_msg.as_deref());
        put_acls(w, &self.acls);
        put_hint(w, self.leader_hint);
    }
    pub(crate) fn get(r: &mut Reader) -> Result<Self, DecodeError> {
        let (error, error_msg, acls) = (ErrorCode(r.u16()?), r.opt_string()?, get_acls(r)?);
        Ok(DescribeAclsResponse { error, error_msg, leader_hint: get_hint(r)?, acls })
    }
}

/// `DeleteAcls` (ADR 0156): removes a tenant's Kafka ACLs that any of the
/// filters matches, all in one metadata change. Needs the same role as
/// [`CreateAclsRequest`]; from cluster version 0.5.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DeleteAclsRequest {
    /// The tenant.
    pub tenant: String,
    /// The filters.
    pub filters: Vec<AclFilter>,
}

impl DeleteAclsRequest {
    pub(crate) fn put(&self, w: &mut Writer) {
        w.string(&self.tenant);
        w.array(&self.filters, put_acl_filter);
        w.no_tags();
    }
    pub(crate) fn get(r: &mut Reader) -> Result<Self, DecodeError> {
        // type, name?, pattern, principal?, host?, operation, permission, no tags.
        let req =
            DeleteAclsRequest { tenant: r.string()?, filters: r.array(1 + 2 + 1 + 2 + 2 + 1 + 1 + 1, get_acl_filter)? };
        r.tags()?;
        Ok(req)
    }
}

/// Answer to [`DeleteAclsRequest`].
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct DeleteAclsResponse {
    /// Outcome.
    pub error: ErrorCode,
    /// Why, for a refusal.
    pub error_msg: Option<String>,
    /// The metadata group's leader, with [`ErrorCode::NOT_LEADER`].
    pub leader_hint: Option<LeaderHint>,
    /// Per filter, in the request's order, the entries it matched, which are
    /// gone; an entry two filters match is named for each.
    pub results: Vec<Vec<AclBinding>>,
}

impl DeleteAclsResponse {
    pub(crate) fn put(&self, w: &mut Writer) {
        w.u16(self.error.0);
        w.opt_string(self.error_msg.as_deref());
        w.array(&self.results, |w, acls| put_acls(w, acls));
        put_hint(w, self.leader_hint);
    }
    pub(crate) fn get(r: &mut Reader) -> Result<Self, DecodeError> {
        let (error, error_msg) = (ErrorCode(r.u16()?), r.opt_string()?);
        let results = r.array(1, get_acls)?;
        Ok(DeleteAclsResponse { error, error_msg, leader_hint: get_hint(r)?, results })
    }
}

/// What [`DeleteRecordsPartition::offset`] may ask for besides an offset.
pub mod delete_records {
    /// Everything committed: the partition's high watermark, as Kafka's
    /// `DeleteRecords` reads −1.
    pub const HIGH_WATERMARK: i64 = -1;
}

/// Moves stream partitions' log starts forward (ADR 0161): records below
/// the new start are no longer read and go with whole segments later.
/// Served by each partition's leader, which writes one log-start batch
/// and answers once it applied it; from cluster version 0.5.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DeleteRecordsRequest {
    /// The partitions, per stream.
    pub resources: Vec<DeleteRecordsResource>,
    /// How long the leader waits for its batch to apply.
    pub timeout_ms: u32,
}

/// The partitions of one stream whose records to delete.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DeleteRecordsResource {
    /// The stream.
    pub resource_id: u64,
    /// Its partitions.
    pub partitions: Vec<DeleteRecordsPartition>,
}

/// One partition and where its log is to start.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct DeleteRecordsPartition {
    /// Partition number.
    pub partition: u32,
    /// The offset the log is to start at, at most the high watermark, or
    /// [`delete_records::HIGH_WATERMARK`].
    pub offset: i64,
}

impl DeleteRecordsRequest {
    pub(crate) fn put(&self, w: &mut Writer) {
        w.array(&self.resources, |w, res| {
            w.u64(res.resource_id);
            w.array(&res.partitions, |w, p| {
                w.u32(p.partition);
                w.i64(p.offset);
                w.no_tags();
            });
            w.no_tags();
        });
        w.u32(self.timeout_ms);
        w.no_tags();
    }
    pub(crate) fn get(r: &mut Reader) -> Result<Self, DecodeError> {
        let resources = r.array(10, |r| {
            let resource_id = r.u64()?;
            let partitions = r.array(13, |r| {
                let p = DeleteRecordsPartition { partition: r.u32()?, offset: r.i64()? };
                r.tags()?;
                Ok(p)
            })?;
            r.tags()?;
            Ok(DeleteRecordsResource { resource_id, partitions })
        })?;
        let timeout_ms = r.u32()?;
        r.tags()?;
        Ok(DeleteRecordsRequest { resources, timeout_ms })
    }
}

/// The answer for one partition.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct DeleteRecordsPartitionResponse {
    /// Partition number.
    pub partition: u32,
    /// Outcome: [`ErrorCode::OFFSET_OUT_OF_RANGE`] for an offset above the
    /// high watermark, nothing written.
    pub error: ErrorCode,
    /// The partition's log start once the batch applied (Kafka's low
    /// watermark); 0 with an error.
    pub low_watermark: u64,
    /// The leader, with [`ErrorCode::NOT_LEADER`].
    pub leader_hint: Option<LeaderHint>,
}

/// The answers for one stream.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DeleteRecordsResourceResponse {
    /// The stream.
    pub resource_id: u64,
    /// Its partitions, in the order asked.
    pub partitions: Vec<DeleteRecordsPartitionResponse>,
}

/// Answer to [`DeleteRecordsRequest`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DeleteRecordsResponse {
    /// Per stream, in the order asked.
    pub resources: Vec<DeleteRecordsResourceResponse>,
}

impl DeleteRecordsResponse {
    pub(crate) fn put(&self, w: &mut Writer) {
        w.array(&self.resources, |w, res| {
            w.u64(res.resource_id);
            w.array(&res.partitions, |w, p| {
                w.u32(p.partition);
                w.u16(p.error.0);
                w.u64(p.low_watermark);
                put_hint(w, p.leader_hint);
            });
            w.no_tags();
        });
        w.no_tags();
    }
    pub(crate) fn get(r: &mut Reader) -> Result<Self, DecodeError> {
        let resources = r.array(10, |r| {
            let resource_id = r.u64()?;
            let partitions = r.array(15, |r| {
                Ok(DeleteRecordsPartitionResponse {
                    partition: r.u32()?,
                    error: ErrorCode(r.u16()?),
                    low_watermark: r.u64()?,
                    leader_hint: get_hint(r)?,
                })
            })?;
            r.tags()?;
            Ok(DeleteRecordsResourceResponse { resource_id, partitions })
        })?;
        r.tags()?;
        Ok(DeleteRecordsResponse { resources })
    }
}

/// Sets and removes a consumer or share group's Kafka group configs, such
/// as `share.delivery.count.limit`. Needs the tenant admin role on the
/// group's name or a Kafka ACL `AlterConfigs` on the group, and cluster
/// version 0.5 (`UNSUPPORTED_VERSION` before, nothing written). Answered
/// with an [`AdminResponse`] once applied; with `validate_only`, once
/// checked, and nothing is written.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AlterGroupConfigsRequest {
    /// The group.
    pub group: String,
    /// The tenant the group id lives in (ADR 0062); sent as a tag, absent
    /// for [`DEFAULT_TENANT`].
    pub tenant: String,
    /// Configs to set, `key = value`.
    pub set: Vec<(String, String)>,
    /// Configs to return to their default.
    pub delete: Vec<String>,
    /// Check the change as if it were made, and make nothing.
    pub validate_only: bool,
}

impl AlterGroupConfigsRequest {
    pub(crate) fn put(&self, w: &mut Writer) {
        w.string(&self.group);
        put_configs(w, &self.set);
        w.array(&self.delete, |w, k| w.string(k));
        w.u8(u8::from(self.validate_only));
        put_tenant(w, &self.tenant);
    }
    pub(crate) fn get(r: &mut Reader) -> Result<Self, DecodeError> {
        let (group, set, delete) = (r.string()?, get_configs(r)?, r.array(2, Reader::string)?);
        let validate_only = r.u8()? != 0;
        Ok(AlterGroupConfigsRequest { group, tenant: get_tenant(r)?, set, delete, validate_only })
    }
}

/// The group configs in force for some groups, every config Kafka defines
/// with its value and where that comes from. Needs the consumer or viewer
/// role on every group named, or a Kafka ACL `DescribeConfigs` on it, all
/// or nothing.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DescribeGroupConfigsRequest {
    /// The groups.
    pub groups: Vec<String>,
    /// The tenant the group ids live in (ADR 0062); sent as a tag, absent
    /// for [`DEFAULT_TENANT`].
    pub tenant: String,
}

impl DescribeGroupConfigsRequest {
    pub(crate) fn put(&self, w: &mut Writer) {
        w.array(&self.groups, |w, g| w.string(g));
        put_tenant(w, &self.tenant);
    }
    pub(crate) fn get(r: &mut Reader) -> Result<Self, DecodeError> {
        let groups = r.array(2, Reader::string)?;
        Ok(DescribeGroupConfigsRequest { groups, tenant: get_tenant(r)? })
    }
}

/// Where a group config's value in force comes from
/// ([`GroupConfigEntry::source`]).
pub mod group_config_source {
    /// Set for the group.
    pub const GROUP: u8 = 1;
    /// The cluster's default for share groups (`[kafka]` in the cluster
    /// file).
    pub const CLUSTER: u8 = 2;
    /// Kafka's default.
    pub const KAFKA: u8 = 3;
}

/// One group config in force.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct GroupConfigEntry {
    /// Its key.
    pub key: String,
    /// Its value; `None` where Kafka's default is `null` and nothing sets
    /// one.
    pub value: Option<String>,
    /// Where the value comes from ([`group_config_source`]).
    pub source: u8,
}

/// One group's configs in a [`DescribeGroupConfigsResponse`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct GroupConfigsResult {
    /// The group, as the request named it.
    pub group: String,
    /// `NONE`, or `INVALID_REQUEST` for the empty group id, which names no
    /// group.
    pub error: ErrorCode,
    /// Every config Kafka defines, in Kafka's order; none with an error.
    pub configs: Vec<GroupConfigEntry>,
}

/// The answer to [`DescribeGroupConfigsRequest`].
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct DescribeGroupConfigsResponse {
    /// Whether the request could be served here at all.
    pub error: ErrorCode,
    /// Why, for a refusal.
    pub error_msg: Option<String>,
    /// The metadata group's leader, with [`ErrorCode::NOT_LEADER`].
    pub leader_hint: Option<LeaderHint>,
    /// Per group, in the request's order; none with an error.
    pub groups: Vec<GroupConfigsResult>,
}

impl DescribeGroupConfigsResponse {
    pub(crate) fn put(&self, w: &mut Writer) {
        w.u16(self.error.0);
        w.opt_string(self.error_msg.as_deref());
        w.array(&self.groups, |w, g| {
            w.string(&g.group);
            w.u16(g.error.0);
            w.array(&g.configs, |w, c| {
                w.string(&c.key);
                w.opt_string(c.value.as_deref());
                w.u8(c.source);
                w.no_tags();
            });
            w.no_tags();
        });
        put_hint(w, self.leader_hint);
    }
    pub(crate) fn get(r: &mut Reader) -> Result<Self, DecodeError> {
        let (error, error_msg) = (ErrorCode(r.u16()?), r.opt_string()?);
        // group, error, an empty configs array, no tags: 2 + 2 + 1 + 1 bytes.
        let groups = r.array(6, |r| {
            let (group, error) = (r.string()?, ErrorCode(r.u16()?));
            // key, a null value, source, no tags: 2 + 2 + 1 + 1 bytes.
            let configs = r.array(6, |r| {
                let c = GroupConfigEntry { key: r.string()?, value: r.opt_string()?, source: r.u8()? };
                r.tags()?;
                Ok(c)
            })?;
            r.tags()?;
            Ok(GroupConfigsResult { group, error, configs })
        })?;
        Ok(DescribeGroupConfigsResponse { error, error_msg, leader_hint: get_hint(r)?, groups })
    }
}

/// What one run of offsets in a share state is ([`ShareStateBatch::state`]),
/// as Kafka's `RecordState` numbers them; acquired offsets are never written.
pub mod share_batch_state {
    /// May be delivered again.
    pub const AVAILABLE: u8 = 0;
    /// Accepted by a member: done.
    pub const ACKNOWLEDGED: u8 = 2;
    /// Rejected or delivered too often: done.
    pub const ARCHIVED: u8 = 3;
    /// On its way to the group's dead-letter topic, then archived.
    pub const ARCHIVING: u8 = 4;
}

/// A run of offsets of a share partition in one settled state.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ShareStateBatch {
    /// Its first offset.
    pub first: i64,
    /// Its last offset, inclusive.
    pub last: i64,
    /// How often its offsets were delivered.
    pub delivery_count: u16,
    /// [`share_batch_state`].
    pub state: u8,
}

fn put_share_batches(w: &mut Writer, batches: &[ShareStateBatch]) {
    w.array(batches, |w, b| {
        w.i64(b.first);
        w.i64(b.last);
        w.u16(b.delivery_count);
        w.u8(b.state);
    });
}

fn get_share_batches(r: &mut Reader) -> Result<Vec<ShareStateBatch>, DecodeError> {
    // first, last, delivery count, state: 8 + 8 + 2 + 1 bytes.
    r.array(19, |r| Ok(ShareStateBatch { first: r.i64()?, last: r.i64()?, delivery_count: r.u16()?, state: r.u8()? }))
}

/// The settled state of a share group on one stream partition, as the
/// coordinator group keeps it (internal: only nodes send it, the
/// partition's leader when it loads the partition for the group). Served
/// by the coordinator's leader once it applied an entry of its term.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ReadShareStateRequest {
    /// The share group.
    pub group: String,
    /// The tenant the group id lives in (ADR 0062); sent as a tag, absent
    /// for [`DEFAULT_TENANT`].
    pub tenant: String,
    /// The stream.
    pub resource: u64,
    /// The partition.
    pub partition: u32,
    /// The data partition's leader epoch of the leader that loads the
    /// state, or −1 to read only. With one, the coordinator raises the
    /// state's leader epoch to it with a record before it answers (a state
    /// not found is written not initialised, start offset −1), so no write
    /// of an earlier leader applies after the answer: Kafka's
    /// `readStateAndMaybeUpdateLeaderEpoch`. With the leader epoch held
    /// already the record changes nothing: the request arriving again, late
    /// or after a lost answer, does not disturb the leader that has loaded
    /// meanwhile. An epoch below the one held is refused with
    /// [`ErrorCode::FENCED_STATE_EPOCH`], and a group that is not a share
    /// group with members with [`ErrorCode::GROUP_NOT_FOUND`]: nothing is
    /// written for either.
    pub leader_epoch: i32,
}

impl ReadShareStateRequest {
    pub(crate) fn put(&self, w: &mut Writer) {
        w.string(&self.group);
        w.u64(self.resource);
        w.u32(self.partition);
        w.i32(self.leader_epoch);
        put_tenant(w, &self.tenant);
    }
    pub(crate) fn get(r: &mut Reader) -> Result<Self, DecodeError> {
        let (group, resource, partition, leader_epoch) = (r.string()?, r.u64()?, r.u32()?, r.i32()?);
        Ok(ReadShareStateRequest { group, tenant: get_tenant(r)?, resource, partition, leader_epoch })
    }
}

/// The answer to [`ReadShareStateRequest`].
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ReadShareStateResponse {
    /// `NONE`, or why it was not served here.
    pub error: ErrorCode,
    /// The coordinator group's leader, with [`ErrorCode::NOT_LEADER`].
    pub leader_hint: Option<LeaderHint>,
    /// Whether the group has a state for the partition; the rest is zero
    /// without one.
    pub found: bool,
    /// The data partition's leader epoch the state was last written with.
    pub leader_epoch: i32,
    /// The state epoch.
    pub state_epoch: i32,
    /// The number of the write that set it
    /// ([`WriteShareStateRequest::write`]), 0 for none at these epochs.
    pub write: u64,
    /// The share-partition start offset; −1 for one not initialised.
    pub start_offset: i64,
    /// The settled runs at or above the start, in order.
    pub batches: Vec<ShareStateBatch>,
}

impl ReadShareStateResponse {
    pub(crate) fn put(&self, w: &mut Writer) {
        w.u16(self.error.0);
        w.u8(u8::from(self.found));
        w.i32(self.leader_epoch);
        w.i32(self.state_epoch);
        w.u64(self.write);
        w.i64(self.start_offset);
        put_share_batches(w, &self.batches);
        put_hint(w, self.leader_hint);
    }
    pub(crate) fn get(r: &mut Reader) -> Result<Self, DecodeError> {
        let (error, found) = (ErrorCode(r.u16()?), r.u8()? != 0);
        let (leader_epoch, state_epoch) = (r.i32()?, r.i32()?);
        let (write, start_offset) = (r.u64()?, r.i64()?);
        let batches = get_share_batches(r)?;
        Ok(ReadShareStateResponse {
            error,
            leader_hint: get_hint(r)?,
            found,
            leader_epoch,
            state_epoch,
            write,
            start_offset,
            batches,
        })
    }
}

/// Sets the settled state of a share group on one stream partition
/// (internal: only nodes send it, the partition's leader). Answered with
/// an [`OutcomeResponse`] once applied: `FENCED_STATE_EPOCH` when the
/// state held has a higher state epoch or leader epoch, or a later write
/// at the same ones, and nothing changes; `NONE`, with nothing written, when
/// it is the write held already, sent again after a lost answer; `MESSAGE_TOO_LARGE` when the state does not fit one batch;
/// `UNSUPPORTED_VERSION` below cluster version 0.5.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WriteShareStateRequest {
    /// The share group.
    pub group: String,
    /// The tenant the group id lives in (ADR 0062); sent as a tag, absent
    /// for [`DEFAULT_TENANT`].
    pub tenant: String,
    /// The stream.
    pub resource: u64,
    /// The partition.
    pub partition: u32,
    /// The data partition's leader epoch (its Raft term) of the writer.
    pub leader_epoch: i32,
    /// The state epoch.
    pub state_epoch: i32,
    /// The number of this write, higher than that of any the writer sent
    /// before at the same epochs, so that a copy of an earlier one that
    /// arrives late does not take the state back.
    pub write: u64,
    /// The share-partition start offset; −1 for one not initialised.
    pub start_offset: i64,
    /// The settled runs at or above the start, in order, not overlapping.
    pub batches: Vec<ShareStateBatch>,
}

impl WriteShareStateRequest {
    pub(crate) fn put(&self, w: &mut Writer) {
        w.string(&self.group);
        w.u64(self.resource);
        w.u32(self.partition);
        w.i32(self.leader_epoch);
        w.i32(self.state_epoch);
        w.u64(self.write);
        w.i64(self.start_offset);
        put_share_batches(w, &self.batches);
        put_tenant(w, &self.tenant);
    }
    pub(crate) fn get(r: &mut Reader) -> Result<Self, DecodeError> {
        let (group, resource, partition) = (r.string()?, r.u64()?, r.u32()?);
        let (leader_epoch, state_epoch) = (r.i32()?, r.i32()?);
        let (write, start_offset) = (r.u64()?, r.i64()?);
        let batches = get_share_batches(r)?;
        Ok(WriteShareStateRequest {
            group,
            tenant: get_tenant(r)?,
            resource,
            partition,
            leader_epoch,
            state_epoch,
            write,
            start_offset,
            batches,
        })
    }
}
