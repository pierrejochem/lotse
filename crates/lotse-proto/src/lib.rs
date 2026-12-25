//! The Lotse native protocol.
//!
//! A frame is what a `lotse_rt::Conn` carries in one piece; its length comes from the transport (a `u32` prefix on TCP), so
//! the layouts here start after it:
//!
//! ```text
//! Request:  api_key u16 | api_version u16 | correlation_id u32 | flags u16 | tagged_fields | body
//! Response: correlation_id u32 | flags u16 | tagged_fields | body
//! ```
//!
//! Requests on a connection are pipelined; responses carry the request's
//! correlation id and may come back in another order. Every structure ends
//! with tagged fields, so later versions can add fields old readers skip.
//! Field conventions are in [`codec`].
//!
//! Implemented so far: `ApiVersions`, `Metadata`, `FindCoordinator`,
//! `Produce`, `Fetch`, `InitProducer`, `AddPartitionsToTxn`, `EndTxn` and
//! the internal `WriteTxnMarkers`, and for queues `Subscribe`, `Deliver`
//! (a push), `Credit`, `Ack`, `Nack` and `Unsubscribe`, all at version 0.
//!
//! A push frame (a delivery to a queue consumer) uses the response layout
//! with correlation id 0 and flag [`flags::PUSH`], followed by its API key
//! and version: see [`encode_push`].

#![warn(missing_docs)]

pub mod codec;
mod messages;
#[cfg(any(test, feature = "samples"))]
pub mod samples;

pub use messages::*;

use bytes::Bytes;
use codec::{Reader, Writer};

/// A frame that cannot be decoded.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum DecodeError {
    /// The frame ends inside a field.
    #[error("frame is truncated")]
    Truncated,
    /// A field holds something no version allows.
    #[error("malformed frame: {0}")]
    Malformed(&'static str),
    /// The request header is fine, but this node does not know the API key
    /// or version: answer with [`ErrorCode::UNSUPPORTED_VERSION`].
    #[error("unsupported API key {} version {}", .0.api_key.0, .0.api_version)]
    Unsupported(RequestHeader),
}

/// An API key.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct ApiKey(pub u16);

impl ApiKey {
    /// Versions and features of the node.
    pub const API_VERSIONS: ApiKey = ApiKey(0);
    /// Nodes, resources and partition leaders.
    pub const METADATA: ApiKey = ApiKey(1);
    /// The node coordinating a consumer group or producers.
    pub const FIND_COORDINATOR: ApiKey = ApiKey(2);
    /// Append batches to stream partitions.
    pub const PRODUCE: ApiKey = ApiKey(3);
    /// Read batches from stream partitions.
    pub const FETCH: ApiKey = ApiKey(4);
    /// A producer id and epoch for idempotent (and later transactional)
    /// produce. Keys 6 to 15 are the stream and queue keys of the design.
    pub const INIT_PRODUCER: ApiKey = ApiKey(16);
    /// Looks up offsets by time or at either end of a partition.
    pub const LIST_OFFSETS: ApiKey = ApiKey(5);
    /// Joins, stays in or leaves a consumer group.
    pub const GROUP_HEARTBEAT: ApiKey = ApiKey(6);
    /// Commits a group's offsets.
    pub const COMMIT_OFFSETS: ApiKey = ApiKey(7);
    /// Reads a group's committed offsets.
    pub const OFFSET_FETCH: ApiKey = ApiKey(8);
    /// Commits a group's offsets within a transaction.
    pub const ADD_OFFSETS_TO_TXN: ApiKey = ApiKey(19);
    /// Creates a stream (admin).
    pub const CREATE_STREAM: ApiKey = ApiKey(21);
    /// Creates a queue (admin).
    pub const CREATE_QUEUE: ApiKey = ApiKey(22);
    /// Declares an exchange (admin).
    pub const DECLARE_EXCHANGE: ApiKey = ApiKey(23);
    /// Binds a queue to an exchange (admin).
    pub const BIND: ApiKey = ApiKey(24);
    /// Deletes a resource created at runtime (admin).
    pub const DELETE_RESOURCE: ApiKey = ApiKey(25);
    /// Reads resources' settings (admin).
    pub const DESCRIBE_CONFIGS: ApiKey = ApiKey(26);
    /// Changes a resource's settings (admin).
    pub const ALTER_CONFIGS: ApiKey = ApiKey(27);
    /// Removes a binding (admin).
    pub const UNBIND: ApiKey = ApiKey(28);
    /// One node's metrics (admin).
    pub const DESCRIBE_METRICS: ApiKey = ApiKey(29);
    /// Chooses a SASL mechanism.
    pub const SASL_HANDSHAKE: ApiKey = ApiKey(30);
    /// One step of SASL authentication.
    pub const SASL_AUTHENTICATE: ApiKey = ApiKey(31);
    /// Sets or removes a user's SCRAM credential (admin).
    pub const ALTER_USER: ApiKey = ApiKey(32);
    /// Lists the users with a SCRAM credential (admin).
    pub const DESCRIBE_USERS: ApiKey = ApiKey(33);
    /// Creates a tenant (cluster admin).
    pub const CREATE_TENANT: ApiKey = ApiKey(34);
    /// Deletes an empty tenant (cluster admin).
    pub const DELETE_TENANT: ApiKey = ApiKey(35);
    /// Lists tenants.
    pub const DESCRIBE_TENANTS: ApiKey = ApiKey(36);
    /// Adds and removes role bindings (cluster admin).
    pub const ALTER_ROLE_BINDINGS: ApiKey = ApiKey(37);
    /// Lists role bindings (cluster admin).
    pub const DESCRIBE_ROLE_BINDINGS: ApiKey = ApiKey(38);
    /// Who the connection acts as.
    pub const WHO_AM_I: ApiKey = ApiKey(39);
    /// Adds a node to the cluster (cluster admin).
    pub const ADD_NODE: ApiKey = ApiKey(40);
    /// Drains a node and then removes it (cluster admin).
    pub const REMOVE_NODE: ApiKey = ApiKey(41);
    /// Lists the cluster's nodes (cluster viewers).
    pub const DESCRIBE_NODES: ApiKey = ApiKey(42);
    /// A group's leader reports the voters in place (internal, node to node).
    pub const SETTLE_VOTERS: ApiKey = ApiKey(43);
    /// A queue's leader forwards messages to its dead-letter queue (internal,
    /// node to node).
    pub const DEAD_LETTER: ApiKey = ApiKey(44);
    /// A partition's leader asks the transaction coordinator whether a
    /// transaction it gets a first write for is open and holds the partition
    /// (internal, node to node).
    pub const VERIFY_TXN: ApiKey = ApiKey(45);
    /// The metadata leader asks a partition's leader whether the partition
    /// holds anything, before a conditional delete (internal, node to node).
    pub const CHECK_EMPTY: ApiKey = ApiKey(46);
    /// Settles a queue's ready messages, on the queue's leader (tenant
    /// admin, ADR 0064).
    pub const PURGE_QUEUE: ApiKey = ApiKey(47);
    /// Moves a dead-letter queue's ready messages back to the queues they
    /// came from, on its leader (tenant admin, ADR 0064).
    pub const REQUEUE: ApiKey = ApiKey(48);
    /// Pins a partition's leader to one of its voters, or unpins it
    /// (cluster admin, ADR 0065).
    pub const MOVE_LEADER: ApiKey = ApiKey(49);
    /// Ends a user's or group's sessions and refuses their tokens issued
    /// before a time (cluster admin, ADR 0070).
    pub const REVOKE_SESSIONS: ApiKey = ApiKey(50);
    /// Raises a runtime stream's partition count (tenant admin, ADR 0074).
    pub const CREATE_PARTITIONS: ApiKey = ApiKey(51);
    /// Revokes a client certificate by issuer and serial (ADR 0090).
    pub const REVOKE_CERTIFICATE: ApiKey = ApiKey(52);
    /// Lists the client certificates the cluster has seen (ADR 0091).
    pub const DESCRIBE_CERTIFICATES: ApiKey = ApiKey(53);
    /// A node reports client certificates it accepted (internal, ADR 0091).
    pub const RECORD_CERTIFICATES: ApiKey = ApiKey(54);
    /// Asks the CA holder for a client certificate (cluster admin, ADR 0092).
    pub const REQUEST_CERTIFICATE: ApiKey = ApiKey(55);
    /// Lists the certificate requests (cluster admin, ADR 0092).
    pub const DESCRIBE_CERTIFICATE_REQUESTS: ApiKey = ApiKey(56);
    /// Records the certificate the CA holder signed for a request (cluster
    /// admin, ADR 0092).
    pub const RECORD_CERTIFICATE: ApiKey = ApiKey(57);
    /// Places a partition's replicas on named nodes (cluster admin,
    /// ADR 0115).
    pub const REASSIGN_PARTITION: ApiKey = ApiKey(58);
    /// Lists the open client sessions of the node asked (ADR 0121).
    pub const DESCRIBE_SESSIONS: ApiKey = ApiKey(59);
    /// Renews the client certificate the connection was made with (ADR
    /// 0123): the metadata leader signs a new one with the renewal CA.
    pub const RENEW_CERTIFICATE: ApiKey = ApiKey(60);
    /// Internal, from a node: it tells the metadata leader that it went low
    /// on disk or back (ADR 0124).
    pub const REPORT_DISK: ApiKey = ApiKey(61);
    /// Internal: takes or gives back the cluster's restart turn (ADR 0127).
    pub const TURN: ApiKey = ApiKey(62);
    /// Internal, from a node: its release and the cluster versions it
    /// supports (ADR 0127).
    pub const REPORT_VERSION: ApiKey = ApiKey(63);
    /// Pauses or resumes restart turns, gives back a node's turn, or raises
    /// the cluster version (cluster admin, ADR 0127).
    pub const ALTER_UPGRADE: ApiKey = ApiKey(64);
    /// Where a rolling upgrade stands (ADR 0127).
    pub const DESCRIBE_UPGRADE: ApiKey = ApiKey(65);
    /// Creates an access token: the client sends the hash of a secret it
    /// made, the cluster records the hash (cluster admin for anyone, a user
    /// for themselves).
    pub const CREATE_TOKEN: ApiKey = ApiKey(66);
    /// Lists access tokens, never their secrets.
    pub const DESCRIBE_TOKENS: ApiKey = ApiKey(67);
    /// Revokes an access token by id.
    pub const REVOKE_TOKEN: ApiKey = ApiKey(68);
    /// Sets or removes a storage limit (ADR 0147).
    pub const ALTER_QUOTA: ApiKey = ApiKey(69);
    /// The storage limits and usage the asker may see (ADR 0147).
    pub const DESCRIBE_QUOTAS: ApiKey = ApiKey(70);
    /// [`Request::AlterRate`] (ADR 0148).
    pub const ALTER_RATE: ApiKey = ApiKey(71);
    /// [`Request::AlterConnectionLimit`] (ADR 0148).
    pub const ALTER_CONNECTION_LIMIT: ApiKey = ApiKey(72);
    /// [`Request::DescribeLimits`] (ADR 0148).
    pub const DESCRIBE_LIMITS: ApiKey = ApiKey(73);
    /// Internal, from a node: audit events for the audit group's leader to
    /// chain and append (ADR 0149).
    pub const APPEND_AUDIT: ApiKey = ApiKey(75);
    /// Audit events from a position, filtered, for cluster admins and
    /// auditors and, of their tenant, its admins (ADR 0149).
    pub const DESCRIBE_AUDIT: ApiKey = ApiKey(74);
    /// Internal, from a node to the metadata leader: an admin write a client
    /// sent the node, run as the principal it names (ADR 0152). Never
    /// advertised to clients: it is in [`ApiKey::INTERNAL`], not in
    /// [`ApiKey::SUPPORTED`].
    pub const FORWARD: ApiKey = ApiKey(76);
    /// [`Request::DeleteGroups`] (ADR 0154).
    pub const DELETE_GROUPS: ApiKey = ApiKey(77);
    /// [`Request::DeleteOffsets`] (ADR 0154).
    pub const DELETE_OFFSETS: ApiKey = ApiKey(78);
    /// [`Request::CreateAcls`]: Kafka ACLs added to a tenant (ADR 0156).
    pub const CREATE_ACLS: ApiKey = ApiKey(79);
    /// [`Request::DescribeAcls`]: a tenant's Kafka ACLs a filter matches.
    pub const DESCRIBE_ACLS: ApiKey = ApiKey(80);
    /// [`Request::DeleteAcls`]: a tenant's Kafka ACLs filters match removed.
    pub const DELETE_ACLS: ApiKey = ApiKey(81);
    /// [`Request::DeleteRecords`]: stream partitions' log starts moved
    /// forward (ADR 0161).
    pub const DELETE_RECORDS: ApiKey = ApiKey(82);
    /// [`Request::AlterGroupConfigs`]: a group's Kafka group configs set
    /// and removed.
    pub const ALTER_GROUP_CONFIGS: ApiKey = ApiKey(83);
    /// [`Request::DescribeGroupConfigs`]: groups' Kafka group configs in
    /// force.
    pub const DESCRIBE_GROUP_CONFIGS: ApiKey = ApiKey(84);
    /// [`Request::ReadShareState`]: a share group's settled state on a
    /// partition; only nodes send it.
    pub const READ_SHARE_STATE: ApiKey = ApiKey(85);
    /// [`Request::WriteShareState`]: a share group's settled state on a
    /// partition written; only nodes send it.
    pub const WRITE_SHARE_STATE: ApiKey = ApiKey(86);
    /// Publishes messages through exchanges; the node routes (ADR 0079).
    pub const PUBLISH: ApiKey = ApiKey(9);
    /// Subscribes to a queue.
    pub const SUBSCRIBE: ApiKey = ApiKey(10);
    /// Pushes messages to a subscription (never a request).
    pub const DELIVER: ApiKey = ApiKey(11);
    /// Adds credit to a subscription; never answered.
    pub const CREDIT: ApiKey = ApiKey(12);
    /// Acknowledges queue messages.
    pub const ACK: ApiKey = ApiKey(13);
    /// Rejects queue messages: back to the queue, or discarded.
    pub const NACK: ApiKey = ApiKey(14);
    /// Ends a subscription.
    pub const UNSUBSCRIBE: ApiKey = ApiKey(15);
    /// Adds partitions to a transaction.
    pub const ADD_PARTITIONS_TO_TXN: ApiKey = ApiKey(17);
    /// Commits or aborts a transaction. Key 19 is `AddOffsetsToTxn`; 18 stays
    /// free, as queue acks join a transaction through `Ack` (ADR 0075).
    pub const END_TXN: ApiKey = ApiKey(20);
    /// Internal, between nodes: the coordinator asks a partition leader to
    /// write a transaction marker. Internal keys start at 1000.
    pub const WRITE_TXN_MARKERS: ApiKey = ApiKey(1000);

    /// The keys this crate encodes, with their version range.
    pub const SUPPORTED: [ApiVersionRange; 85] = [
        ApiVersionRange { api_key: ApiKey::API_VERSIONS, min: 0, max: 0 },
        ApiVersionRange { api_key: ApiKey::METADATA, min: 0, max: 0 },
        ApiVersionRange { api_key: ApiKey::FIND_COORDINATOR, min: 0, max: 0 },
        ApiVersionRange { api_key: ApiKey::PRODUCE, min: 0, max: 0 },
        ApiVersionRange { api_key: ApiKey::FETCH, min: 0, max: 0 },
        ApiVersionRange { api_key: ApiKey::LIST_OFFSETS, min: 0, max: 0 },
        ApiVersionRange { api_key: ApiKey::INIT_PRODUCER, min: 0, max: 0 },
        ApiVersionRange { api_key: ApiKey::ADD_PARTITIONS_TO_TXN, min: 0, max: 0 },
        ApiVersionRange { api_key: ApiKey::END_TXN, min: 0, max: 0 },
        ApiVersionRange { api_key: ApiKey::WRITE_TXN_MARKERS, min: 0, max: 0 },
        ApiVersionRange { api_key: ApiKey::SUBSCRIBE, min: 0, max: 0 },
        ApiVersionRange { api_key: ApiKey::CREDIT, min: 0, max: 0 },
        ApiVersionRange { api_key: ApiKey::ACK, min: 0, max: 0 },
        ApiVersionRange { api_key: ApiKey::NACK, min: 0, max: 0 },
        ApiVersionRange { api_key: ApiKey::UNSUBSCRIBE, min: 0, max: 0 },
        ApiVersionRange { api_key: ApiKey::GROUP_HEARTBEAT, min: 0, max: 0 },
        ApiVersionRange { api_key: ApiKey::COMMIT_OFFSETS, min: 0, max: 0 },
        ApiVersionRange { api_key: ApiKey::OFFSET_FETCH, min: 0, max: 0 },
        ApiVersionRange { api_key: ApiKey::ADD_OFFSETS_TO_TXN, min: 0, max: 0 },
        ApiVersionRange { api_key: ApiKey::CREATE_STREAM, min: 0, max: 0 },
        ApiVersionRange { api_key: ApiKey::CREATE_QUEUE, min: 0, max: 0 },
        ApiVersionRange { api_key: ApiKey::DECLARE_EXCHANGE, min: 0, max: 0 },
        ApiVersionRange { api_key: ApiKey::BIND, min: 0, max: 0 },
        ApiVersionRange { api_key: ApiKey::DELETE_RESOURCE, min: 0, max: 0 },
        ApiVersionRange { api_key: ApiKey::DESCRIBE_CONFIGS, min: 0, max: 0 },
        ApiVersionRange { api_key: ApiKey::ALTER_CONFIGS, min: 0, max: 0 },
        ApiVersionRange { api_key: ApiKey::UNBIND, min: 0, max: 0 },
        ApiVersionRange { api_key: ApiKey::DESCRIBE_METRICS, min: 0, max: 0 },
        ApiVersionRange { api_key: ApiKey::SASL_HANDSHAKE, min: 0, max: 0 },
        ApiVersionRange { api_key: ApiKey::SASL_AUTHENTICATE, min: 0, max: 0 },
        ApiVersionRange { api_key: ApiKey::ALTER_USER, min: 0, max: 0 },
        ApiVersionRange { api_key: ApiKey::DESCRIBE_USERS, min: 0, max: 0 },
        ApiVersionRange { api_key: ApiKey::CREATE_TENANT, min: 0, max: 0 },
        ApiVersionRange { api_key: ApiKey::DELETE_TENANT, min: 0, max: 0 },
        ApiVersionRange { api_key: ApiKey::DESCRIBE_TENANTS, min: 0, max: 0 },
        ApiVersionRange { api_key: ApiKey::ALTER_ROLE_BINDINGS, min: 0, max: 0 },
        ApiVersionRange { api_key: ApiKey::DESCRIBE_ROLE_BINDINGS, min: 0, max: 0 },
        ApiVersionRange { api_key: ApiKey::WHO_AM_I, min: 0, max: 0 },
        ApiVersionRange { api_key: ApiKey::ADD_NODE, min: 0, max: 0 },
        ApiVersionRange { api_key: ApiKey::REMOVE_NODE, min: 0, max: 0 },
        ApiVersionRange { api_key: ApiKey::DESCRIBE_NODES, min: 0, max: 0 },
        ApiVersionRange { api_key: ApiKey::SETTLE_VOTERS, min: 0, max: 0 },
        ApiVersionRange { api_key: ApiKey::DEAD_LETTER, min: 0, max: 0 },
        ApiVersionRange { api_key: ApiKey::VERIFY_TXN, min: 0, max: 0 },
        ApiVersionRange { api_key: ApiKey::CHECK_EMPTY, min: 0, max: 0 },
        ApiVersionRange { api_key: ApiKey::PURGE_QUEUE, min: 0, max: 0 },
        ApiVersionRange { api_key: ApiKey::REQUEUE, min: 0, max: 0 },
        ApiVersionRange { api_key: ApiKey::MOVE_LEADER, min: 0, max: 0 },
        ApiVersionRange { api_key: ApiKey::REVOKE_SESSIONS, min: 0, max: 0 },
        ApiVersionRange { api_key: ApiKey::CREATE_PARTITIONS, min: 0, max: 0 },
        ApiVersionRange { api_key: ApiKey::REVOKE_CERTIFICATE, min: 0, max: 0 },
        ApiVersionRange { api_key: ApiKey::DESCRIBE_CERTIFICATES, min: 0, max: 0 },
        ApiVersionRange { api_key: ApiKey::RECORD_CERTIFICATES, min: 0, max: 0 },
        ApiVersionRange { api_key: ApiKey::REQUEST_CERTIFICATE, min: 0, max: 0 },
        ApiVersionRange { api_key: ApiKey::DESCRIBE_CERTIFICATE_REQUESTS, min: 0, max: 0 },
        ApiVersionRange { api_key: ApiKey::RECORD_CERTIFICATE, min: 0, max: 0 },
        ApiVersionRange { api_key: ApiKey::REASSIGN_PARTITION, min: 0, max: 0 },
        ApiVersionRange { api_key: ApiKey::DESCRIBE_SESSIONS, min: 0, max: 0 },
        ApiVersionRange { api_key: ApiKey::RENEW_CERTIFICATE, min: 0, max: 0 },
        ApiVersionRange { api_key: ApiKey::REPORT_DISK, min: 0, max: 0 },
        ApiVersionRange { api_key: ApiKey::TURN, min: 0, max: 0 },
        ApiVersionRange { api_key: ApiKey::REPORT_VERSION, min: 0, max: 0 },
        ApiVersionRange { api_key: ApiKey::ALTER_UPGRADE, min: 0, max: 0 },
        ApiVersionRange { api_key: ApiKey::DESCRIBE_UPGRADE, min: 0, max: 0 },
        ApiVersionRange { api_key: ApiKey::CREATE_TOKEN, min: 0, max: 0 },
        ApiVersionRange { api_key: ApiKey::DESCRIBE_TOKENS, min: 0, max: 0 },
        ApiVersionRange { api_key: ApiKey::REVOKE_TOKEN, min: 0, max: 0 },
        ApiVersionRange { api_key: ApiKey::ALTER_QUOTA, min: 0, max: 0 },
        ApiVersionRange { api_key: ApiKey::DESCRIBE_QUOTAS, min: 0, max: 0 },
        ApiVersionRange { api_key: ApiKey::ALTER_RATE, min: 0, max: 0 },
        ApiVersionRange { api_key: ApiKey::ALTER_CONNECTION_LIMIT, min: 0, max: 0 },
        ApiVersionRange { api_key: ApiKey::DESCRIBE_LIMITS, min: 0, max: 0 },
        ApiVersionRange { api_key: ApiKey::DESCRIBE_AUDIT, min: 0, max: 0 },
        ApiVersionRange { api_key: ApiKey::APPEND_AUDIT, min: 0, max: 0 },
        ApiVersionRange { api_key: ApiKey::DELETE_GROUPS, min: 0, max: 0 },
        ApiVersionRange { api_key: ApiKey::DELETE_OFFSETS, min: 0, max: 0 },
        ApiVersionRange { api_key: ApiKey::CREATE_ACLS, min: 0, max: 0 },
        ApiVersionRange { api_key: ApiKey::DESCRIBE_ACLS, min: 0, max: 0 },
        ApiVersionRange { api_key: ApiKey::DELETE_ACLS, min: 0, max: 0 },
        ApiVersionRange { api_key: ApiKey::DELETE_RECORDS, min: 0, max: 0 },
        ApiVersionRange { api_key: ApiKey::ALTER_GROUP_CONFIGS, min: 0, max: 0 },
        ApiVersionRange { api_key: ApiKey::DESCRIBE_GROUP_CONFIGS, min: 0, max: 0 },
        ApiVersionRange { api_key: ApiKey::READ_SHARE_STATE, min: 0, max: 0 },
        ApiVersionRange { api_key: ApiKey::WRITE_SHARE_STATE, min: 0, max: 0 },
        ApiVersionRange { api_key: ApiKey::PUBLISH, min: 0, max: 0 },
    ];
}

impl ApiKey {
    /// Keys only nodes send each other, which a node decodes but never
    /// lists in its `ApiVersions` answer.
    pub const INTERNAL: [ApiVersionRange; 1] = [ApiVersionRange { api_key: ApiKey::FORWARD, min: 0, max: 0 }];
}

/// The versions a node speaks for one API key.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ApiVersionRange {
    /// The key.
    pub api_key: ApiKey,
    /// Oldest version.
    pub min: u16,
    /// Newest version.
    pub max: u16,
}

/// An error code; every partition in a response carries its own. The
/// default is [`ErrorCode::NONE`].
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct ErrorCode(pub u16);

impl ErrorCode {
    /// Success.
    pub const NONE: ErrorCode = ErrorCode(0);
    /// Wrong node; the response carries a [`LeaderHint`] if one is known.
    pub const NOT_LEADER: ErrorCode = ErrorCode(1);
    /// The client's leader term is outdated: reload metadata.
    pub const FENCED_LEADER_TERM: ErrorCode = ErrorCode(2);
    /// The id does not exist (any more).
    pub const UNKNOWN_RESOURCE: ErrorCode = ErrorCode(3);
    /// Offset before the log start or after the leader's log end.
    pub const OFFSET_OUT_OF_RANGE: ErrorCode = ErrorCode(4);
    /// Fewer voters in sync than the stream's `min.insync.replicas`
    /// (ADR 0150), or no quorum reachable: nothing was written. Retriable.
    pub const NOT_ENOUGH_REPLICAS: ErrorCode = ErrorCode(5);
    /// No quorum confirmation within `timeout_ms`; the batch may or may not
    /// have been written.
    pub const REQUEST_TIMED_OUT: ErrorCode = ErrorCode(6);
    /// Gap in the producer sequence.
    pub const OUT_OF_ORDER_SEQUENCE: ErrorCode = ErrorCode(7);
    /// A newer producer epoch is active.
    pub const PRODUCER_FENCED: ErrorCode = ErrorCode(8);
    /// The operation does not fit the transaction's state.
    pub const INVALID_TXN_STATE: ErrorCode = ErrorCode(9);
    /// The tenant's storage quota is used up.
    pub const QUOTA_EXCEEDED: ErrorCode = ErrorCode(10);
    /// A voter of the partition has less free disk space than its limit
    /// (ADR 0122): the leader takes no new data until it has room again.
    /// Nothing was written; retry later.
    pub const STORAGE_FULL: ErrorCode = ErrorCode(11);
    /// CRC or format invalid.
    pub const CORRUPT_BATCH: ErrorCode = ErrorCode(12);
    /// Access denied.
    pub const UNAUTHORIZED: ErrorCode = ErrorCode(13);
    /// API version outside the node's range.
    pub const UNSUPPORTED_VERSION: ErrorCode = ErrorCode(14);
    /// The member's epoch is outdated: join again.
    pub const FENCED_MEMBER_EPOCH: ErrorCode = ErrorCode(15);
    /// The member is not known: join again.
    pub const UNKNOWN_MEMBER_ID: ErrorCode = ErrorCode(16);
    /// The frame is larger than the limit; the connection is closed.
    pub const FRAME_TOO_LARGE: ErrorCode = ErrorCode(17);
    /// No coordinator is configured, or it has no leader right now.
    pub const COORDINATOR_NOT_AVAILABLE: ErrorCode = ErrorCode(18);
    /// Another change to the same transaction is in progress: retry.
    pub const CONCURRENT_TRANSACTIONS: ErrorCode = ErrorCode(19);
    /// A newer coordinator has taken over this producer's markers.
    pub const COORDINATOR_FENCED: ErrorCode = ErrorCode(20);
    /// The request is not valid (e.g. acknowledges offsets that were never
    /// delivered); retrying it unchanged will not help.
    pub const INVALID_REQUEST: ErrorCode = ErrorCode(21);
    /// The subscription does not exist (any more) on this connection.
    pub const UNKNOWN_SUBSCRIPTION: ErrorCode = ErrorCode(22);
    /// The subscription held a message unacknowledged longer than the queue's
    /// ack timeout; it has ended and its messages go to other consumers.
    pub const ACK_TIMED_OUT: ErrorCode = ErrorCode(23);
    /// A transaction holds an uncommitted offset for the partition: retry
    /// once it ends.
    pub const UNSTABLE_OFFSET_COMMIT: ErrorCode = ErrorCode(24);
    /// Another change to the same consumer group is in progress: retry.
    pub const CONCURRENT_GROUP_CHANGE: ErrorCode = ErrorCode(25);
    /// A resource with that name exists already; the answer names its id.
    pub const RESOURCE_EXISTS: ErrorCode = ErrorCode(26);
    /// The credentials or token were not accepted. The node does not say
    /// whether the user or the password was wrong (SCRAM's made-up salt for
    /// an unknown user is keyed from cluster version 0.5, ADR 0163).
    pub const AUTHENTICATION_FAILED: ErrorCode = ErrorCode(27);
    /// The SASL mechanism is not enabled on this node; the answer lists the
    /// ones that are.
    pub const UNSUPPORTED_SASL_MECHANISM: ErrorCode = ErrorCode(28);
    /// A delete asked for only if the resource is empty, and it is not: a
    /// queue with unsettled messages, a stream with records (ADR 0063).
    pub const RESOURCE_NOT_EMPTY: ErrorCode = ErrorCode(29);
    /// Another member joined the group with this member's instance id and
    /// took its place (ADR 0072): this one must not join again.
    pub const FENCED_INSTANCE_ID: ErrorCode = ErrorCode(30);
    /// A transactional ack names a message the connection does not hold:
    /// not delivered on it, gone to another consumer since, or taken by
    /// another transaction (ADR 0075). The transaction must abort.
    pub const MESSAGE_NOT_HELD: ErrorCode = ErrorCode(31);
    /// A mandatory published message routes to no queue (ADR 0079).
    pub const UNROUTABLE: ErrorCode = ErrorCode(32);
    /// A new producer, and the partition holds as many producers as it
    /// admits: retry once an idle one is forgotten (ADR 0110). Nothing was
    /// written.
    pub const PRODUCER_LIMIT: ErrorCode = ErrorCode(33);
    /// The queue holds as many messages, or bytes, as its length limit
    /// admits and its overflow is `reject-publish` (ADR 0118). Nothing was
    /// written; the caller decides whether to try again once consumers have
    /// made room.
    pub const QUEUE_FULL: ErrorCode = ErrorCode(34);
    /// The restart turn cannot be had now (ADR 0127): another node holds
    /// it, turns are paused, or a group would lose its quorum without the
    /// node. The message says which; the caller asks again later.
    pub const TURN_UNAVAILABLE: ErrorCode = ErrorCode(35);
    /// The principal holds as many connections on this node as its limit
    /// allows (ADR 0148): the sign-in is refused and the connection closes.
    /// Retriable once one of its connections has closed.
    pub const CONNECTION_LIMIT: ErrorCode = ErrorCode(36);
    /// The batch is longer than its resource takes: its `max.message.bytes`,
    /// or the cluster's batch limit (ADR 0150). Nothing was written; the
    /// same batch will not be taken.
    pub const MESSAGE_TOO_LARGE: ErrorCode = ErrorCode(37);
    /// The batch was written and committed, but fewer voters hold it than
    /// its stream's `min.insync.replicas` asks for, within the produce's
    /// timeout (ADR 0150). Retriable: the same batch sent again is a
    /// duplicate, answered with its offset once enough voters hold it.
    pub const NOT_ENOUGH_REPLICAS_AFTER_APPEND: ErrorCode = ErrorCode(38);
    /// The group is of another kind and has members: a native group joined
    /// by a Kafka consumer, or a Kafka group by a native one (ADR 0154). A
    /// group changes kind only once its members are gone, and a share group
    /// only once its share states are too (ADR 0166); Kafka calls this
    /// `INCONSISTENT_GROUP_PROTOCOL`.
    pub const INCONSISTENT_GROUP_PROTOCOL: ErrorCode = ErrorCode(39);
    /// The group has members (ADR 0154): a group is deleted only once they
    /// are gone. Kafka calls this `NON_EMPTY_GROUP`.
    pub const GROUP_NOT_EMPTY: ErrorCode = ErrorCode(40);
    /// No such group: it has neither members nor committed offsets (ADR
    /// 0154). Kafka calls this `GROUP_ID_NOT_FOUND`.
    pub const GROUP_NOT_FOUND: ErrorCode = ErrorCode(41);
    /// A member of the group subscribes to the partition's stream, so its
    /// committed offset is in use and stays (ADR 0154).
    pub const GROUP_SUBSCRIBED_TO_TOPIC: ErrorCode = ErrorCode(42);
    /// A share state was written with a lower state epoch or leader epoch
    /// than the one held: the writer is fenced and nothing changed. Kafka
    /// calls this `FENCED_STATE_EPOCH` (and `FENCED_LEADER_EPOCH`).
    pub const FENCED_STATE_EPOCH: ErrorCode = ErrorCode(43);

    /// The name used in documentation and logs.
    pub fn name(self) -> &'static str {
        const NAMES: [&str; 44] = [
            "NONE",
            "NOT_LEADER",
            "FENCED_LEADER_TERM",
            "UNKNOWN_RESOURCE",
            "OFFSET_OUT_OF_RANGE",
            "NOT_ENOUGH_REPLICAS",
            "REQUEST_TIMED_OUT",
            "OUT_OF_ORDER_SEQUENCE",
            "PRODUCER_FENCED",
            "INVALID_TXN_STATE",
            "QUOTA_EXCEEDED",
            "STORAGE_FULL",
            "CORRUPT_BATCH",
            "UNAUTHORIZED",
            "UNSUPPORTED_VERSION",
            "FENCED_MEMBER_EPOCH",
            "UNKNOWN_MEMBER_ID",
            "FRAME_TOO_LARGE",
            "COORDINATOR_NOT_AVAILABLE",
            "CONCURRENT_TRANSACTIONS",
            "COORDINATOR_FENCED",
            "INVALID_REQUEST",
            "UNKNOWN_SUBSCRIPTION",
            "ACK_TIMED_OUT",
            "UNSTABLE_OFFSET_COMMIT",
            "CONCURRENT_GROUP_CHANGE",
            "RESOURCE_EXISTS",
            "AUTHENTICATION_FAILED",
            "UNSUPPORTED_SASL_MECHANISM",
            "RESOURCE_NOT_EMPTY",
            "FENCED_INSTANCE_ID",
            "MESSAGE_NOT_HELD",
            "UNROUTABLE",
            "PRODUCER_LIMIT",
            "QUEUE_FULL",
            "TURN_UNAVAILABLE",
            "CONNECTION_LIMIT",
            "MESSAGE_TOO_LARGE",
            "NOT_ENOUGH_REPLICAS_AFTER_APPEND",
            "INCONSISTENT_GROUP_PROTOCOL",
            "GROUP_NOT_EMPTY",
            "GROUP_NOT_FOUND",
            "GROUP_SUBSCRIBED_TO_TOPIC",
            "FENCED_STATE_EPOCH",
        ];
        NAMES.get(usize::from(self.0)).copied().unwrap_or("UNKNOWN")
    }

    /// Whether the same request may succeed later (after reloading metadata).
    pub fn retriable(self) -> bool {
        matches!(
            self,
            ErrorCode::NOT_LEADER
                | ErrorCode::FENCED_LEADER_TERM
                | ErrorCode::NOT_ENOUGH_REPLICAS
                | ErrorCode::REQUEST_TIMED_OUT
                | ErrorCode::COORDINATOR_NOT_AVAILABLE
                | ErrorCode::CONCURRENT_TRANSACTIONS
                | ErrorCode::UNSTABLE_OFFSET_COMMIT
                | ErrorCode::CONCURRENT_GROUP_CHANGE
                | ErrorCode::PRODUCER_LIMIT
                | ErrorCode::STORAGE_FULL
                | ErrorCode::CONNECTION_LIMIT
                | ErrorCode::NOT_ENOUGH_REPLICAS_AFTER_APPEND
        )
    }
}

impl std::fmt::Display for ErrorCode {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{} ({})", self.name(), self.0)
    }
}

/// Tag of the reason in a frame-level error ([`Response::Refused`]).
const TAG_REASON: u64 = 0;

/// Frame flags.
pub mod flags {
    /// A push frame (delivery to a queue consumer), not a response.
    pub const PUSH: u16 = 1;
    /// A response whose body is only an error code: the request could not be
    /// served at all.
    pub const ERROR: u16 = 2;
}

/// The header of a request frame.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RequestHeader {
    /// What is asked.
    pub api_key: ApiKey,
    /// In which version.
    pub api_version: u16,
    /// Echoed in the response; `0` is reserved for push frames.
    pub correlation_id: u32,
    /// [`flags`].
    pub flags: u16,
}

/// A request.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Request {
    /// [`ApiKey::API_VERSIONS`].
    ApiVersions,
    /// [`ApiKey::METADATA`].
    Metadata(MetadataRequest),
    /// [`ApiKey::FIND_COORDINATOR`].
    FindCoordinator(FindCoordinatorRequest),
    /// [`ApiKey::PRODUCE`].
    Produce(ProduceRequest),
    /// [`ApiKey::FETCH`].
    Fetch(FetchRequest),
    /// [`ApiKey::LIST_OFFSETS`].
    ListOffsets(ListOffsetsRequest),
    /// [`ApiKey::INIT_PRODUCER`].
    InitProducer(InitProducerRequest),
    /// [`ApiKey::ADD_PARTITIONS_TO_TXN`].
    AddPartitionsToTxn(AddPartitionsToTxnRequest),
    /// [`ApiKey::END_TXN`].
    EndTxn(EndTxnRequest),
    /// [`ApiKey::WRITE_TXN_MARKERS`].
    WriteTxnMarkers(WriteTxnMarkersRequest),
    /// [`ApiKey::SUBSCRIBE`].
    Subscribe(SubscribeRequest),
    /// [`ApiKey::CREDIT`]; never answered.
    Credit(CreditRequest),
    /// [`ApiKey::ACK`].
    Ack(AckRequest),
    /// [`ApiKey::NACK`].
    Nack(NackRequest),
    /// [`ApiKey::UNSUBSCRIBE`].
    Unsubscribe(UnsubscribeRequest),
    /// [`ApiKey::GROUP_HEARTBEAT`].
    GroupHeartbeat(GroupHeartbeatRequest),
    /// [`ApiKey::COMMIT_OFFSETS`].
    CommitOffsets(CommitOffsetsRequest),
    /// [`ApiKey::OFFSET_FETCH`].
    OffsetFetch(OffsetFetchRequest),
    /// [`ApiKey::ADD_OFFSETS_TO_TXN`].
    AddOffsetsToTxn(AddOffsetsToTxnRequest),
    /// [`ApiKey::CREATE_STREAM`].
    CreateStream(CreateStreamRequest),
    /// [`ApiKey::CREATE_QUEUE`].
    CreateQueue(CreateQueueRequest),
    /// [`ApiKey::DECLARE_EXCHANGE`].
    DeclareExchange(DeclareExchangeRequest),
    /// [`ApiKey::BIND`].
    Bind(BindRequest),
    /// [`ApiKey::UNBIND`].
    Unbind(BindRequest),
    /// [`ApiKey::DELETE_RESOURCE`].
    DeleteResource(DeleteResourceRequest),
    /// [`ApiKey::DESCRIBE_CONFIGS`].
    DescribeConfigs(DescribeConfigsRequest),
    /// [`ApiKey::ALTER_CONFIGS`].
    AlterConfigs(AlterConfigsRequest),
    /// [`ApiKey::DESCRIBE_METRICS`].
    DescribeMetrics(DescribeMetricsRequest),
    /// [`ApiKey::SASL_HANDSHAKE`].
    SaslHandshake(SaslHandshakeRequest),
    /// [`ApiKey::SASL_AUTHENTICATE`].
    SaslAuthenticate(SaslAuthenticateRequest),
    /// [`ApiKey::ALTER_USER`].
    AlterUser(AlterUserRequest),
    /// [`ApiKey::DESCRIBE_USERS`].
    DescribeUsers(DescribeUsersRequest),
    /// [`ApiKey::CREATE_TENANT`].
    CreateTenant(CreateTenantRequest),
    /// [`ApiKey::DELETE_TENANT`].
    DeleteTenant(DeleteTenantRequest),
    /// [`ApiKey::DESCRIBE_TENANTS`].
    DescribeTenants(DescribeTenantsRequest),
    /// [`ApiKey::ALTER_ROLE_BINDINGS`].
    AlterRoleBindings(AlterRoleBindingsRequest),
    /// [`ApiKey::DESCRIBE_ROLE_BINDINGS`].
    DescribeRoleBindings(DescribeRoleBindingsRequest),
    /// [`ApiKey::WHO_AM_I`].
    WhoAmI(WhoAmIRequest),
    /// [`ApiKey::ADD_NODE`].
    AddNode(AddNodeRequest),
    /// [`ApiKey::REMOVE_NODE`].
    RemoveNode(RemoveNodeRequest),
    /// [`ApiKey::DESCRIBE_NODES`].
    DescribeNodes(DescribeNodesRequest),
    /// [`ApiKey::SETTLE_VOTERS`].
    SettleVoters(SettleVotersRequest),
    /// [`ApiKey::DEAD_LETTER`].
    DeadLetter(DeadLetterRequest),
    /// [`ApiKey::VERIFY_TXN`].
    VerifyTxn(VerifyTxnRequest),
    /// [`ApiKey::CHECK_EMPTY`].
    CheckEmpty(CheckEmptyRequest),
    /// [`ApiKey::PURGE_QUEUE`].
    PurgeQueue(QueueActionRequest),
    /// [`ApiKey::REQUEUE`].
    Requeue(QueueActionRequest),
    /// [`ApiKey::MOVE_LEADER`].
    MoveLeader(MoveLeaderRequest),
    /// [`ApiKey::REVOKE_SESSIONS`].
    RevokeSessions(RevokeSessionsRequest),
    /// [`ApiKey::CREATE_PARTITIONS`].
    CreatePartitions(CreatePartitionsRequest),
    /// [`ApiKey::REVOKE_CERTIFICATE`].
    RevokeCertificate(RevokeCertificateRequest),
    /// [`ApiKey::DESCRIBE_CERTIFICATES`].
    DescribeCertificates(DescribeCertificatesRequest),
    /// [`ApiKey::RECORD_CERTIFICATES`].
    RecordCertificates(RecordCertificatesRequest),
    /// [`ApiKey::REQUEST_CERTIFICATE`].
    RequestCertificate(RequestCertificateRequest),
    /// [`ApiKey::DESCRIBE_CERTIFICATE_REQUESTS`].
    DescribeCertificateRequests(DescribeCertificateRequestsRequest),
    /// [`ApiKey::RECORD_CERTIFICATE`].
    RecordCertificate(RecordCertificateRequest),
    /// [`ApiKey::REASSIGN_PARTITION`].
    ReassignPartition(ReassignPartitionRequest),
    /// [`ApiKey::DESCRIBE_SESSIONS`].
    DescribeSessions(DescribeSessionsRequest),
    /// [`ApiKey::RENEW_CERTIFICATE`].
    RenewCertificate(RenewCertificateRequest),
    /// [`ApiKey::REPORT_DISK`].
    ReportDisk(ReportDiskRequest),
    /// [`ApiKey::TURN`].
    Turn(TurnRequest),
    /// [`ApiKey::REPORT_VERSION`].
    ReportVersion(ReportVersionRequest),
    /// [`ApiKey::ALTER_UPGRADE`].
    AlterUpgrade(AlterUpgradeRequest),
    /// [`ApiKey::DESCRIBE_UPGRADE`].
    DescribeUpgrade(DescribeUpgradeRequest),
    /// [`ApiKey::CREATE_TOKEN`].
    CreateToken(CreateTokenRequest),
    /// [`ApiKey::DESCRIBE_TOKENS`].
    DescribeTokens(DescribeTokensRequest),
    /// [`ApiKey::REVOKE_TOKEN`].
    RevokeToken(RevokeTokenRequest),
    /// [`ApiKey::ALTER_QUOTA`].
    AlterQuota(AlterQuotaRequest),
    /// [`ApiKey::DESCRIBE_QUOTAS`].
    DescribeQuotas(DescribeQuotasRequest),
    /// [`ApiKey::ALTER_RATE`].
    AlterRate(AlterRateRequest),
    /// [`ApiKey::ALTER_CONNECTION_LIMIT`].
    AlterConnectionLimit(AlterConnectionLimitRequest),
    /// [`ApiKey::DESCRIBE_LIMITS`].
    DescribeLimits(DescribeLimitsRequest),
    /// [`ApiKey::APPEND_AUDIT`].
    AppendAudit(AppendAuditRequest),
    /// [`ApiKey::DESCRIBE_AUDIT`].
    DescribeAudit(DescribeAuditRequest),
    /// [`ApiKey::DELETE_GROUPS`].
    DeleteGroups(DeleteGroupsRequest),
    /// [`ApiKey::DELETE_OFFSETS`].
    DeleteOffsets(DeleteOffsetsRequest),
    /// [`ApiKey::CREATE_ACLS`].
    CreateAcls(CreateAclsRequest),
    /// [`ApiKey::DESCRIBE_ACLS`].
    DescribeAcls(DescribeAclsRequest),
    /// [`ApiKey::DELETE_ACLS`].
    DeleteAcls(DeleteAclsRequest),
    /// [`ApiKey::DELETE_RECORDS`].
    DeleteRecords(DeleteRecordsRequest),
    /// [`ApiKey::ALTER_GROUP_CONFIGS`].
    AlterGroupConfigs(AlterGroupConfigsRequest),
    /// [`ApiKey::DESCRIBE_GROUP_CONFIGS`].
    DescribeGroupConfigs(DescribeGroupConfigsRequest),
    /// [`ApiKey::READ_SHARE_STATE`].
    ReadShareState(ReadShareStateRequest),
    /// [`ApiKey::WRITE_SHARE_STATE`].
    WriteShareState(WriteShareStateRequest),
    /// [`ApiKey::PUBLISH`].
    Publish(PublishRequest),
    /// [`ApiKey::FORWARD`].
    Forward(ForwardRequest),
}

impl Request {
    /// The request's key.
    pub fn api_key(&self) -> ApiKey {
        match self {
            Request::ApiVersions => ApiKey::API_VERSIONS,
            Request::Metadata(_) => ApiKey::METADATA,
            Request::FindCoordinator(_) => ApiKey::FIND_COORDINATOR,
            Request::Produce(_) => ApiKey::PRODUCE,
            Request::Fetch(_) => ApiKey::FETCH,
            Request::ListOffsets(_) => ApiKey::LIST_OFFSETS,
            Request::InitProducer(_) => ApiKey::INIT_PRODUCER,
            Request::AddPartitionsToTxn(_) => ApiKey::ADD_PARTITIONS_TO_TXN,
            Request::EndTxn(_) => ApiKey::END_TXN,
            Request::WriteTxnMarkers(_) => ApiKey::WRITE_TXN_MARKERS,
            Request::Subscribe(_) => ApiKey::SUBSCRIBE,
            Request::Credit(_) => ApiKey::CREDIT,
            Request::Ack(_) => ApiKey::ACK,
            Request::Nack(_) => ApiKey::NACK,
            Request::Unsubscribe(_) => ApiKey::UNSUBSCRIBE,
            Request::GroupHeartbeat(_) => ApiKey::GROUP_HEARTBEAT,
            Request::CommitOffsets(_) => ApiKey::COMMIT_OFFSETS,
            Request::OffsetFetch(_) => ApiKey::OFFSET_FETCH,
            Request::AddOffsetsToTxn(_) => ApiKey::ADD_OFFSETS_TO_TXN,
            Request::CreateStream(_) => ApiKey::CREATE_STREAM,
            Request::CreateQueue(_) => ApiKey::CREATE_QUEUE,
            Request::DeclareExchange(_) => ApiKey::DECLARE_EXCHANGE,
            Request::Bind(_) => ApiKey::BIND,
            Request::Unbind(_) => ApiKey::UNBIND,
            Request::DeleteResource(_) => ApiKey::DELETE_RESOURCE,
            Request::DescribeConfigs(_) => ApiKey::DESCRIBE_CONFIGS,
            Request::AlterConfigs(_) => ApiKey::ALTER_CONFIGS,
            Request::DescribeMetrics(_) => ApiKey::DESCRIBE_METRICS,
            Request::SaslHandshake(_) => ApiKey::SASL_HANDSHAKE,
            Request::SaslAuthenticate(_) => ApiKey::SASL_AUTHENTICATE,
            Request::AlterUser(_) => ApiKey::ALTER_USER,
            Request::DescribeUsers(_) => ApiKey::DESCRIBE_USERS,
            Request::CreateTenant(_) => ApiKey::CREATE_TENANT,
            Request::DeleteTenant(_) => ApiKey::DELETE_TENANT,
            Request::DescribeTenants(_) => ApiKey::DESCRIBE_TENANTS,
            Request::AlterRoleBindings(_) => ApiKey::ALTER_ROLE_BINDINGS,
            Request::DescribeRoleBindings(_) => ApiKey::DESCRIBE_ROLE_BINDINGS,
            Request::WhoAmI(_) => ApiKey::WHO_AM_I,
            Request::AddNode(_) => ApiKey::ADD_NODE,
            Request::RemoveNode(_) => ApiKey::REMOVE_NODE,
            Request::DescribeNodes(_) => ApiKey::DESCRIBE_NODES,
            Request::SettleVoters(_) => ApiKey::SETTLE_VOTERS,
            Request::DeadLetter(_) => ApiKey::DEAD_LETTER,
            Request::VerifyTxn(_) => ApiKey::VERIFY_TXN,
            Request::CheckEmpty(_) => ApiKey::CHECK_EMPTY,
            Request::PurgeQueue(_) => ApiKey::PURGE_QUEUE,
            Request::Requeue(_) => ApiKey::REQUEUE,
            Request::MoveLeader(_) => ApiKey::MOVE_LEADER,
            Request::RevokeSessions(_) => ApiKey::REVOKE_SESSIONS,
            Request::CreatePartitions(_) => ApiKey::CREATE_PARTITIONS,
            Request::RevokeCertificate(_) => ApiKey::REVOKE_CERTIFICATE,
            Request::DescribeCertificates(_) => ApiKey::DESCRIBE_CERTIFICATES,
            Request::RecordCertificates(_) => ApiKey::RECORD_CERTIFICATES,
            Request::RequestCertificate(_) => ApiKey::REQUEST_CERTIFICATE,
            Request::DescribeCertificateRequests(_) => ApiKey::DESCRIBE_CERTIFICATE_REQUESTS,
            Request::RecordCertificate(_) => ApiKey::RECORD_CERTIFICATE,
            Request::ReassignPartition(_) => ApiKey::REASSIGN_PARTITION,
            Request::DescribeSessions(_) => ApiKey::DESCRIBE_SESSIONS,
            Request::RenewCertificate(_) => ApiKey::RENEW_CERTIFICATE,
            Request::ReportDisk(_) => ApiKey::REPORT_DISK,
            Request::Turn(_) => ApiKey::TURN,
            Request::ReportVersion(_) => ApiKey::REPORT_VERSION,
            Request::AlterUpgrade(_) => ApiKey::ALTER_UPGRADE,
            Request::DescribeUpgrade(_) => ApiKey::DESCRIBE_UPGRADE,
            Request::CreateToken(_) => ApiKey::CREATE_TOKEN,
            Request::DescribeTokens(_) => ApiKey::DESCRIBE_TOKENS,
            Request::RevokeToken(_) => ApiKey::REVOKE_TOKEN,
            Request::AlterQuota(_) => ApiKey::ALTER_QUOTA,
            Request::DescribeQuotas(_) => ApiKey::DESCRIBE_QUOTAS,
            Request::AlterRate(_) => ApiKey::ALTER_RATE,
            Request::AlterConnectionLimit(_) => ApiKey::ALTER_CONNECTION_LIMIT,
            Request::DescribeLimits(_) => ApiKey::DESCRIBE_LIMITS,
            Request::AppendAudit(_) => ApiKey::APPEND_AUDIT,
            Request::DescribeAudit(_) => ApiKey::DESCRIBE_AUDIT,
            Request::DeleteGroups(_) => ApiKey::DELETE_GROUPS,
            Request::DeleteOffsets(_) => ApiKey::DELETE_OFFSETS,
            Request::CreateAcls(_) => ApiKey::CREATE_ACLS,
            Request::DescribeAcls(_) => ApiKey::DESCRIBE_ACLS,
            Request::DeleteAcls(_) => ApiKey::DELETE_ACLS,
            Request::DeleteRecords(_) => ApiKey::DELETE_RECORDS,
            Request::AlterGroupConfigs(_) => ApiKey::ALTER_GROUP_CONFIGS,
            Request::DescribeGroupConfigs(_) => ApiKey::DESCRIBE_GROUP_CONFIGS,
            Request::ReadShareState(_) => ApiKey::READ_SHARE_STATE,
            Request::WriteShareState(_) => ApiKey::WRITE_SHARE_STATE,
            Request::Publish(_) => ApiKey::PUBLISH,
            Request::Forward(_) => ApiKey::FORWARD,
        }
    }
}

/// A response; which variant follows from the request it answers.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Response {
    /// To [`Request::ApiVersions`].
    ApiVersions(ApiVersionsResponse),
    /// To [`Request::Metadata`].
    Metadata(MetadataResponse),
    /// To [`Request::FindCoordinator`].
    FindCoordinator(FindCoordinatorResponse),
    /// To [`Request::InitProducer`].
    InitProducer(InitProducerResponse),
    /// To [`Request::AddPartitionsToTxn`].
    AddPartitionsToTxn(AddPartitionsToTxnResponse),
    /// To [`Request::EndTxn`].
    EndTxn(EndTxnResponse),
    /// To [`Request::WriteTxnMarkers`].
    WriteTxnMarkers(WriteTxnMarkersResponse),
    /// To [`Request::Subscribe`].
    Subscribe(SubscribeResponse),
    /// To [`Request::Ack`], [`Request::Nack`] and [`Request::Unsubscribe`]:
    /// only an outcome.
    Outcome(OutcomeResponse),
    /// The answer to `PurgeQueue` and `Requeue`.
    QueueAction(QueueActionResponse),
    /// To [`Request::GroupHeartbeat`].
    GroupHeartbeat(GroupHeartbeatResponse),
    /// To [`Request::CommitOffsets`] and [`Request::AddOffsetsToTxn`].
    CommitOffsets(CommitOffsetsResponse),
    /// To [`Request::OffsetFetch`].
    OffsetFetch(OffsetFetchResponse),
    /// To [`Request::CreateStream`], [`Request::CreateQueue`] and
    /// [`Request::DeclareExchange`].
    Create(CreateResponse),
    /// To [`Request::DeleteResource`] and [`Request::AlterConfigs`].
    Admin(AdminResponse),
    /// To [`Request::DescribeConfigs`].
    DescribeConfigs(DescribeConfigsResponse),
    /// To [`Request::DescribeMetrics`].
    DescribeMetrics(Box<DescribeMetricsResponse>),
    /// To [`Request::SaslHandshake`].
    SaslHandshake(SaslHandshakeResponse),
    /// To [`Request::SaslAuthenticate`].
    SaslAuthenticate(SaslAuthenticateResponse),
    /// To [`Request::DescribeUsers`].
    DescribeUsers(DescribeUsersResponse),
    /// Answer to [`Request::DescribeCertificates`].
    DescribeCertificates(DescribeCertificatesResponse),
    /// Answer to [`Request::DescribeSessions`].
    DescribeSessions(DescribeSessionsResponse),
    /// To [`Request::DescribeUpgrade`].
    DescribeUpgrade(DescribeUpgradeResponse),
    /// Answer to [`Request::CreateToken`].
    CreateToken(CreateTokenResponse),
    /// Answer to [`Request::DescribeTokens`].
    DescribeTokens(DescribeTokensResponse),
    /// Answer to [`Request::DescribeQuotas`].
    DescribeQuotas(DescribeQuotasResponse),
    /// Answer to [`Request::DescribeLimits`].
    DescribeLimits(DescribeLimitsResponse),
    /// [`ApiKey::DESCRIBE_AUDIT`].
    DescribeAudit(DescribeAuditResponse),
    /// Answer to [`Request::DeleteGroups`].
    DeleteGroups(DeleteGroupsResponse),
    /// Answer to [`Request::DeleteOffsets`].
    DeleteOffsets(DeleteOffsetsResponse),
    /// Answer to [`Request::DescribeAcls`].
    DescribeAcls(DescribeAclsResponse),
    /// Answer to [`Request::DeleteAcls`].
    DeleteAcls(DeleteAclsResponse),
    /// Answer to [`Request::DeleteRecords`].
    DeleteRecords(DeleteRecordsResponse),
    /// Answer to [`Request::DescribeGroupConfigs`].
    DescribeGroupConfigs(DescribeGroupConfigsResponse),
    /// Answer to [`Request::ReadShareState`].
    ReadShareState(ReadShareStateResponse),
    /// Answer to [`Request::Forward`].
    Forward(ForwardResponse),
    /// Answer to [`Request::RenewCertificate`].
    RenewCertificate(RenewCertificateResponse),
    /// Answer to [`Request::DescribeCertificateRequests`].
    DescribeCertificateRequests(DescribeCertificateRequestsResponse),
    /// To [`Request::DescribeTenants`].
    DescribeTenants(DescribeTenantsResponse),
    /// To [`Request::DescribeRoleBindings`].
    DescribeRoleBindings(DescribeRoleBindingsResponse),
    /// To [`Request::WhoAmI`].
    WhoAmI(WhoAmIResponse),
    /// To [`Request::DescribeNodes`].
    DescribeNodes(DescribeNodesResponse),
    /// To [`Request::Produce`].
    Produce(ProduceResponse),
    /// To [`Request::Fetch`].
    Fetch(FetchResponse),
    /// To [`Request::ListOffsets`].
    ListOffsets(ListOffsetsResponse),
    /// To [`Request::Publish`].
    Publish(PublishResponse),
    /// The request could not be served at all: an unsupported version
    /// ([`ErrorCode::UNSUPPORTED_VERSION`]), or a connection not
    /// authenticated or whose session ended ([`ErrorCode::UNAUTHORIZED`]).
    Error(ErrorCode),
    /// The request was refused as a whole, with a reason: the principal
    /// lacks a role for it ([`ErrorCode::UNAUTHORIZED`]). Encoded as
    /// [`Response::Error`] with the reason in a tagged field.
    Refused {
        /// Why, as a code.
        code: ErrorCode,
        /// Why, for people.
        message: String,
    },
}

/// A position in one Raft group's log: the group and the index applied or
/// wanted there.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub struct GroupIndex {
    /// The group, such as 1 for metadata and 2 for the coordinator.
    pub group: u64,
    /// A log index in it.
    pub index: u64,
}

/// What a frame header carries besides the body (header tag 0).
///
/// A request holds `read_at_least`: a read the node may serve only once it
/// has applied at least these indexes. A response holds `applied`: what the
/// node had applied when it answered. Each side ignores the other's field,
/// and a frame without the tag decodes to the default.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct FrameTags {
    /// In a request: the indexes the answer must reflect.
    pub read_at_least: Vec<GroupIndex>,
    /// In a response: the indexes the node had applied.
    pub applied: Vec<GroupIndex>,
}

/// Header tag 0: `read_at_least` in a request, `applied` in a response.
const TAG_HEADER_INDEXES: u64 = 0;

fn put_header_tags(w: &mut Writer, indexes: &[GroupIndex]) {
    if indexes.is_empty() {
        w.no_tags();
        return;
    }
    let mut v = Writer::new();
    v.u32(indexes.len() as u32);
    for e in indexes {
        v.u64(e.group);
        v.u64(e.index);
    }
    w.tags(&[(TAG_HEADER_INDEXES, v.finish())]);
}

/// The indexes of header tag 0; other tags come from newer versions and are skipped.
fn get_header_tags(raw: Vec<(u64, Bytes)>) -> Result<Vec<GroupIndex>, DecodeError> {
    let mut out = Vec::new();
    for (tag, value) in raw {
        if tag != TAG_HEADER_INDEXES {
            continue;
        }
        let mut v = Reader::new(value);
        let n = v.u32()? as usize;
        // Each entry takes sixteen bytes, so a count beyond what is left is a lie.
        if n > v.remaining() / 16 {
            return Err(DecodeError::Malformed("index count exceeds the field"));
        }
        for _ in 0..n {
            out.push(GroupIndex { group: v.u64()?, index: v.u64()? });
        }
        v.finish()?;
    }
    Ok(out)
}

/// Encodes a version-0 request.
pub fn encode_request(correlation_id: u32, request: &Request) -> Bytes {
    encode_request_tagged(correlation_id, &FrameTags::default(), request)
}

/// Encodes a version-0 request with header tags (`read_at_least`).
pub fn encode_request_tagged(correlation_id: u32, tags: &FrameTags, request: &Request) -> Bytes {
    let mut w = Writer::new();
    w.u16(request.api_key().0);
    w.u16(0);
    w.u32(correlation_id);
    w.u16(0);
    put_header_tags(&mut w, &tags.read_at_least);
    match request {
        Request::ApiVersions => w.no_tags(),
        Request::Metadata(r) => r.put(&mut w),
        Request::FindCoordinator(r) => r.put(&mut w),
        Request::Produce(r) => r.put(&mut w),
        Request::Fetch(r) => r.put(&mut w),
        Request::ListOffsets(r) => r.put(&mut w),
        Request::InitProducer(r) => r.put(&mut w),
        Request::AddPartitionsToTxn(r) => r.put(&mut w),
        Request::EndTxn(r) => r.put(&mut w),
        Request::WriteTxnMarkers(r) => r.put(&mut w),
        Request::Subscribe(r) => r.put(&mut w),
        Request::Credit(r) => r.put(&mut w),
        Request::Ack(r) => r.put(&mut w),
        Request::Nack(r) => r.put(&mut w),
        Request::Unsubscribe(r) => r.put(&mut w),
        Request::GroupHeartbeat(r) => r.put(&mut w),
        Request::CommitOffsets(r) => r.put(&mut w),
        Request::OffsetFetch(r) => r.put(&mut w),
        Request::AddOffsetsToTxn(r) => r.put(&mut w),
        Request::CreateStream(r) => r.put(&mut w),
        Request::CreateQueue(r) => r.put(&mut w),
        Request::DeclareExchange(r) => r.put(&mut w),
        Request::Bind(r) | Request::Unbind(r) => r.put(&mut w),
        Request::DeleteResource(r) => r.put(&mut w),
        Request::DescribeConfigs(r) => r.put(&mut w),
        Request::AlterConfigs(r) => r.put(&mut w),
        Request::DescribeMetrics(r) => r.put(&mut w),
        Request::SaslHandshake(r) => r.put(&mut w),
        Request::SaslAuthenticate(r) => r.put(&mut w),
        Request::AlterUser(r) => r.put(&mut w),
        Request::DescribeUsers(r) => r.put(&mut w),
        Request::CreateTenant(r) => r.put(&mut w),
        Request::DeleteTenant(r) => r.put(&mut w),
        Request::DescribeTenants(r) => r.put(&mut w),
        Request::AlterRoleBindings(r) => r.put(&mut w),
        Request::DescribeRoleBindings(r) => r.put(&mut w),
        Request::WhoAmI(r) => r.put(&mut w),
        Request::AddNode(r) => r.put(&mut w),
        Request::RemoveNode(r) => r.put(&mut w),
        Request::DescribeNodes(r) => r.put(&mut w),
        Request::SettleVoters(r) => r.put(&mut w),
        Request::DeadLetter(r) => r.put(&mut w),
        Request::VerifyTxn(r) => r.put(&mut w),
        Request::CheckEmpty(r) => r.put(&mut w),
        Request::PurgeQueue(r) | Request::Requeue(r) => r.put(&mut w),
        Request::MoveLeader(r) => r.put(&mut w),
        Request::RevokeSessions(r) => r.put(&mut w),
        Request::CreatePartitions(r) => r.put(&mut w),
        Request::RevokeCertificate(r) => r.put(&mut w),
        Request::DescribeCertificates(r) => r.put(&mut w),
        Request::RecordCertificates(r) => r.put(&mut w),
        Request::RequestCertificate(r) => r.put(&mut w),
        Request::DescribeCertificateRequests(r) => r.put(&mut w),
        Request::RecordCertificate(r) => r.put(&mut w),
        Request::ReassignPartition(r) => r.put(&mut w),
        Request::DescribeSessions(r) => r.put(&mut w),
        Request::RenewCertificate(r) => r.put(&mut w),
        Request::ReportDisk(r) => r.put(&mut w),
        Request::Turn(r) => r.put(&mut w),
        Request::ReportVersion(r) => r.put(&mut w),
        Request::AlterUpgrade(r) => r.put(&mut w),
        Request::DescribeUpgrade(r) => r.put(&mut w),
        Request::CreateToken(r) => r.put(&mut w),
        Request::DescribeTokens(r) => r.put(&mut w),
        Request::RevokeToken(r) => r.put(&mut w),
        Request::AlterQuota(r) => r.put(&mut w),
        Request::DescribeQuotas(r) => r.put(&mut w),
        Request::AlterRate(r) => r.put(&mut w),
        Request::AlterConnectionLimit(r) => r.put(&mut w),
        Request::DescribeLimits(r) => r.put(&mut w),
        Request::AppendAudit(r) => r.put(&mut w),
        Request::DescribeAudit(r) => r.put(&mut w),
        Request::DeleteGroups(r) => r.put(&mut w),
        Request::DeleteOffsets(r) => r.put(&mut w),
        Request::CreateAcls(r) => r.put(&mut w),
        Request::DescribeAcls(r) => r.put(&mut w),
        Request::DeleteAcls(r) => r.put(&mut w),
        Request::DeleteRecords(r) => r.put(&mut w),
        Request::AlterGroupConfigs(r) => r.put(&mut w),
        Request::DescribeGroupConfigs(r) => r.put(&mut w),
        Request::ReadShareState(r) => r.put(&mut w),
        Request::WriteShareState(r) => r.put(&mut w),
        Request::Publish(r) => r.put(&mut w),
        Request::Forward(r) => r.put(&mut w),
    }
    w.finish()
}

/// Decodes a request. A header this node does not speak gives
/// [`DecodeError::Unsupported`], so it can still answer.
pub fn decode_request(frame: Bytes) -> Result<(RequestHeader, Request), DecodeError> {
    decode_request_tagged(frame).map(|(header, _, request)| (header, request))
}

/// Decodes a request with its header tags.
pub fn decode_request_tagged(frame: Bytes) -> Result<(RequestHeader, FrameTags, Request), DecodeError> {
    let mut r = Reader::new(frame);
    let header =
        RequestHeader { api_key: ApiKey(r.u16()?), api_version: r.u16()?, correlation_id: r.u32()?, flags: r.u16()? };
    // The tags' content is read after the support check, so a header this node does not speak
    // still gives `Unsupported` and it can answer.
    let raw_tags = r.tags()?;
    let supported = ApiKey::SUPPORTED
        .iter()
        .chain(&ApiKey::INTERNAL)
        .any(|v| v.api_key == header.api_key && (v.min..=v.max).contains(&header.api_version));
    if !supported {
        return Err(DecodeError::Unsupported(header));
    }
    let tags = FrameTags { read_at_least: get_header_tags(raw_tags)?, applied: Vec::new() };
    let request = match header.api_key {
        ApiKey::API_VERSIONS => {
            r.tags()?;
            Request::ApiVersions
        }
        ApiKey::METADATA => Request::Metadata(MetadataRequest::get(&mut r)?),
        ApiKey::FIND_COORDINATOR => Request::FindCoordinator(FindCoordinatorRequest::get(&mut r)?),
        ApiKey::PRODUCE => Request::Produce(ProduceRequest::get(&mut r)?),
        ApiKey::FETCH => Request::Fetch(FetchRequest::get(&mut r)?),
        ApiKey::LIST_OFFSETS => Request::ListOffsets(ListOffsetsRequest::get(&mut r)?),
        ApiKey::INIT_PRODUCER => Request::InitProducer(InitProducerRequest::get(&mut r)?),
        ApiKey::ADD_PARTITIONS_TO_TXN => Request::AddPartitionsToTxn(AddPartitionsToTxnRequest::get(&mut r)?),
        ApiKey::END_TXN => Request::EndTxn(EndTxnRequest::get(&mut r)?),
        ApiKey::WRITE_TXN_MARKERS => Request::WriteTxnMarkers(WriteTxnMarkersRequest::get(&mut r)?),
        ApiKey::SUBSCRIBE => Request::Subscribe(SubscribeRequest::get(&mut r)?),
        ApiKey::CREDIT => Request::Credit(CreditRequest::get(&mut r)?),
        ApiKey::ACK => Request::Ack(AckRequest::get(&mut r)?),
        ApiKey::NACK => Request::Nack(NackRequest::get(&mut r)?),
        ApiKey::UNSUBSCRIBE => Request::Unsubscribe(UnsubscribeRequest::get(&mut r)?),
        ApiKey::GROUP_HEARTBEAT => Request::GroupHeartbeat(GroupHeartbeatRequest::get(&mut r)?),
        ApiKey::COMMIT_OFFSETS => Request::CommitOffsets(CommitOffsetsRequest::get(&mut r)?),
        ApiKey::OFFSET_FETCH => Request::OffsetFetch(OffsetFetchRequest::get(&mut r)?),
        ApiKey::ADD_OFFSETS_TO_TXN => Request::AddOffsetsToTxn(AddOffsetsToTxnRequest::get(&mut r)?),
        ApiKey::CREATE_STREAM => Request::CreateStream(CreateStreamRequest::get(&mut r)?),
        ApiKey::CREATE_QUEUE => Request::CreateQueue(CreateQueueRequest::get(&mut r)?),
        ApiKey::DECLARE_EXCHANGE => Request::DeclareExchange(DeclareExchangeRequest::get(&mut r)?),
        ApiKey::BIND => Request::Bind(BindRequest::get(&mut r)?),
        ApiKey::UNBIND => Request::Unbind(BindRequest::get(&mut r)?),
        ApiKey::DELETE_RESOURCE => Request::DeleteResource(DeleteResourceRequest::get(&mut r)?),
        ApiKey::DESCRIBE_CONFIGS => Request::DescribeConfigs(DescribeConfigsRequest::get(&mut r)?),
        ApiKey::ALTER_CONFIGS => Request::AlterConfigs(AlterConfigsRequest::get(&mut r)?),
        ApiKey::DESCRIBE_METRICS => Request::DescribeMetrics(DescribeMetricsRequest::get(&mut r)?),
        ApiKey::SASL_HANDSHAKE => Request::SaslHandshake(SaslHandshakeRequest::get(&mut r)?),
        ApiKey::SASL_AUTHENTICATE => Request::SaslAuthenticate(SaslAuthenticateRequest::get(&mut r)?),
        ApiKey::ALTER_USER => Request::AlterUser(AlterUserRequest::get(&mut r)?),
        ApiKey::DESCRIBE_USERS => Request::DescribeUsers(DescribeUsersRequest::get(&mut r)?),
        ApiKey::CREATE_TENANT => Request::CreateTenant(CreateTenantRequest::get(&mut r)?),
        ApiKey::DELETE_TENANT => Request::DeleteTenant(DeleteTenantRequest::get(&mut r)?),
        ApiKey::DESCRIBE_TENANTS => Request::DescribeTenants(DescribeTenantsRequest::get(&mut r)?),
        ApiKey::ALTER_ROLE_BINDINGS => Request::AlterRoleBindings(AlterRoleBindingsRequest::get(&mut r)?),
        ApiKey::DESCRIBE_ROLE_BINDINGS => Request::DescribeRoleBindings(DescribeRoleBindingsRequest::get(&mut r)?),
        ApiKey::WHO_AM_I => Request::WhoAmI(WhoAmIRequest::get(&mut r)?),
        ApiKey::ADD_NODE => Request::AddNode(AddNodeRequest::get(&mut r)?),
        ApiKey::REMOVE_NODE => Request::RemoveNode(RemoveNodeRequest::get(&mut r)?),
        ApiKey::DESCRIBE_NODES => Request::DescribeNodes(DescribeNodesRequest::get(&mut r)?),
        ApiKey::SETTLE_VOTERS => Request::SettleVoters(SettleVotersRequest::get(&mut r)?),
        ApiKey::DEAD_LETTER => Request::DeadLetter(DeadLetterRequest::get(&mut r)?),
        ApiKey::VERIFY_TXN => Request::VerifyTxn(VerifyTxnRequest::get(&mut r)?),
        ApiKey::CHECK_EMPTY => Request::CheckEmpty(CheckEmptyRequest::get(&mut r)?),
        ApiKey::PURGE_QUEUE => Request::PurgeQueue(QueueActionRequest::get(&mut r)?),
        ApiKey::REQUEUE => Request::Requeue(QueueActionRequest::get(&mut r)?),
        ApiKey::MOVE_LEADER => Request::MoveLeader(MoveLeaderRequest::get(&mut r)?),
        ApiKey::REVOKE_SESSIONS => Request::RevokeSessions(RevokeSessionsRequest::get(&mut r)?),
        ApiKey::CREATE_PARTITIONS => Request::CreatePartitions(CreatePartitionsRequest::get(&mut r)?),
        ApiKey::REVOKE_CERTIFICATE => Request::RevokeCertificate(RevokeCertificateRequest::get(&mut r)?),
        ApiKey::DESCRIBE_CERTIFICATES => Request::DescribeCertificates(DescribeCertificatesRequest::get(&mut r)?),
        ApiKey::RECORD_CERTIFICATES => Request::RecordCertificates(RecordCertificatesRequest::get(&mut r)?),
        ApiKey::REQUEST_CERTIFICATE => Request::RequestCertificate(RequestCertificateRequest::get(&mut r)?),
        ApiKey::DESCRIBE_CERTIFICATE_REQUESTS => {
            Request::DescribeCertificateRequests(DescribeCertificateRequestsRequest::get(&mut r)?)
        }
        ApiKey::RECORD_CERTIFICATE => Request::RecordCertificate(RecordCertificateRequest::get(&mut r)?),
        ApiKey::REASSIGN_PARTITION => Request::ReassignPartition(ReassignPartitionRequest::get(&mut r)?),
        ApiKey::DESCRIBE_SESSIONS => Request::DescribeSessions(DescribeSessionsRequest::get(&mut r)?),
        ApiKey::RENEW_CERTIFICATE => Request::RenewCertificate(RenewCertificateRequest::get(&mut r)?),
        ApiKey::REPORT_DISK => Request::ReportDisk(ReportDiskRequest::get(&mut r)?),
        ApiKey::TURN => Request::Turn(TurnRequest::get(&mut r)?),
        ApiKey::REPORT_VERSION => Request::ReportVersion(ReportVersionRequest::get(&mut r)?),
        ApiKey::ALTER_UPGRADE => Request::AlterUpgrade(AlterUpgradeRequest::get(&mut r)?),
        ApiKey::DESCRIBE_UPGRADE => Request::DescribeUpgrade(DescribeUpgradeRequest::get(&mut r)?),
        ApiKey::CREATE_TOKEN => Request::CreateToken(CreateTokenRequest::get(&mut r)?),
        ApiKey::DESCRIBE_TOKENS => Request::DescribeTokens(DescribeTokensRequest::get(&mut r)?),
        ApiKey::REVOKE_TOKEN => Request::RevokeToken(RevokeTokenRequest::get(&mut r)?),
        ApiKey::ALTER_QUOTA => Request::AlterQuota(AlterQuotaRequest::get(&mut r)?),
        ApiKey::DESCRIBE_QUOTAS => Request::DescribeQuotas(DescribeQuotasRequest::get(&mut r)?),
        ApiKey::ALTER_RATE => Request::AlterRate(AlterRateRequest::get(&mut r)?),
        ApiKey::ALTER_CONNECTION_LIMIT => Request::AlterConnectionLimit(AlterConnectionLimitRequest::get(&mut r)?),
        ApiKey::DESCRIBE_LIMITS => Request::DescribeLimits(DescribeLimitsRequest::get(&mut r)?),
        ApiKey::APPEND_AUDIT => Request::AppendAudit(AppendAuditRequest::get(&mut r)?),
        ApiKey::DESCRIBE_AUDIT => Request::DescribeAudit(DescribeAuditRequest::get(&mut r)?),
        ApiKey::DELETE_GROUPS => Request::DeleteGroups(DeleteGroupsRequest::get(&mut r)?),
        ApiKey::DELETE_OFFSETS => Request::DeleteOffsets(DeleteOffsetsRequest::get(&mut r)?),
        ApiKey::CREATE_ACLS => Request::CreateAcls(CreateAclsRequest::get(&mut r)?),
        ApiKey::DESCRIBE_ACLS => Request::DescribeAcls(DescribeAclsRequest::get(&mut r)?),
        ApiKey::DELETE_ACLS => Request::DeleteAcls(DeleteAclsRequest::get(&mut r)?),
        ApiKey::DELETE_RECORDS => Request::DeleteRecords(DeleteRecordsRequest::get(&mut r)?),
        ApiKey::ALTER_GROUP_CONFIGS => Request::AlterGroupConfigs(AlterGroupConfigsRequest::get(&mut r)?),
        ApiKey::DESCRIBE_GROUP_CONFIGS => Request::DescribeGroupConfigs(DescribeGroupConfigsRequest::get(&mut r)?),
        ApiKey::READ_SHARE_STATE => Request::ReadShareState(ReadShareStateRequest::get(&mut r)?),
        ApiKey::WRITE_SHARE_STATE => Request::WriteShareState(WriteShareStateRequest::get(&mut r)?),
        ApiKey::PUBLISH => Request::Publish(PublishRequest::get(&mut r)?),
        ApiKey::FORWARD => Request::Forward(ForwardRequest::get(&mut r)?),
        _ => unreachable!("checked against SUPPORTED and INTERNAL"),
    };
    r.finish()?;
    Ok((header, tags, request))
}

/// Encodes a response to the request with `correlation_id`.
pub fn encode_response(correlation_id: u32, response: &Response) -> Bytes {
    encode_response_tagged(correlation_id, &FrameTags::default(), response)
}

/// Encodes a response with header tags (`applied`).
pub fn encode_response_tagged(correlation_id: u32, tags: &FrameTags, response: &Response) -> Bytes {
    let mut w = Writer::new();
    w.u32(correlation_id);
    w.u16(if matches!(response, Response::Error(_) | Response::Refused { .. }) { flags::ERROR } else { 0 });
    put_header_tags(&mut w, &tags.applied);
    match response {
        Response::ApiVersions(r) => r.put(&mut w),
        Response::Metadata(r) => r.put(&mut w),
        Response::FindCoordinator(r) => r.put(&mut w),
        Response::InitProducer(r) => r.put(&mut w),
        Response::AddPartitionsToTxn(r) => r.put(&mut w),
        Response::EndTxn(r) => r.put(&mut w),
        Response::WriteTxnMarkers(r) => r.put(&mut w),
        Response::Subscribe(r) => r.put(&mut w),
        Response::Outcome(r) => r.put(&mut w),
        Response::QueueAction(r) => r.put(&mut w),
        Response::GroupHeartbeat(r) => r.put(&mut w),
        Response::CommitOffsets(r) => r.put(&mut w),
        Response::OffsetFetch(r) => r.put(&mut w),
        Response::Create(r) => r.put(&mut w),
        Response::Admin(r) => r.put(&mut w),
        Response::DescribeConfigs(r) => r.put(&mut w),
        Response::DescribeMetrics(r) => r.put(&mut w),
        Response::SaslHandshake(r) => r.put(&mut w),
        Response::SaslAuthenticate(r) => r.put(&mut w),
        Response::DescribeUsers(r) => r.put(&mut w),
        Response::DescribeCertificates(r) => r.put(&mut w),
        Response::DescribeSessions(r) => r.put(&mut w),
        Response::DescribeUpgrade(r) => r.put(&mut w),
        Response::CreateToken(r) => r.put(&mut w),
        Response::DescribeTokens(r) => r.put(&mut w),
        Response::DescribeQuotas(r) => r.put(&mut w),
        Response::DescribeLimits(r) => r.put(&mut w),
        Response::DescribeAudit(r) => r.put(&mut w),
        Response::DeleteGroups(r) => r.put(&mut w),
        Response::DeleteOffsets(r) => r.put(&mut w),
        Response::DescribeAcls(r) => r.put(&mut w),
        Response::DeleteAcls(r) => r.put(&mut w),
        Response::DeleteRecords(r) => r.put(&mut w),
        Response::DescribeGroupConfigs(r) => r.put(&mut w),
        Response::ReadShareState(r) => r.put(&mut w),
        Response::Forward(r) => r.put(&mut w),
        Response::RenewCertificate(r) => r.put(&mut w),
        Response::DescribeCertificateRequests(r) => r.put(&mut w),
        Response::DescribeTenants(r) => r.put(&mut w),
        Response::DescribeRoleBindings(r) => r.put(&mut w),
        Response::WhoAmI(r) => r.put(&mut w),
        Response::DescribeNodes(r) => r.put(&mut w),
        Response::Produce(r) => r.put(&mut w),
        Response::Fetch(r) => r.put(&mut w),
        Response::ListOffsets(r) => r.put(&mut w),
        Response::Publish(r) => r.put(&mut w),
        Response::Error(code) => {
            w.u16(code.0);
            w.no_tags();
        }
        Response::Refused { code, message } => {
            w.u16(code.0);
            w.tags(&[(TAG_REASON, Bytes::copy_from_slice(message.as_bytes()))]);
        }
    }
    w.finish()
}

/// Encodes a push frame: correlation id 0, flag [`flags::PUSH`], then the
/// API key and version and the body.
pub fn encode_push(push: &DeliverPush) -> Bytes {
    let mut w = Writer::new();
    w.u32(0);
    w.u16(flags::PUSH);
    w.no_tags();
    w.u16(ApiKey::DELIVER.0);
    w.u16(0);
    push.put(&mut w);
    w.finish()
}

/// Whether a frame from the broker is a push rather than a response.
pub fn is_push(frame: &[u8]) -> bool {
    frame.len() >= 6 && frame[..4] == [0, 0, 0, 0] && u16::from_le_bytes([frame[4], frame[5]]) & flags::PUSH != 0
}

/// Decodes a push frame.
pub fn decode_push(frame: Bytes) -> Result<DeliverPush, DecodeError> {
    let mut r = Reader::new(frame);
    let (correlation_id, flags) = (r.u32()?, r.u16()?);
    if correlation_id != 0 || flags & flags::PUSH == 0 {
        return Err(DecodeError::Malformed("not a push frame"));
    }
    r.tags()?;
    if ApiKey(r.u16()?) != ApiKey::DELIVER || r.u16()? != 0 {
        return Err(DecodeError::Malformed("unknown push"));
    }
    let push = DeliverPush::get(&mut r)?;
    r.finish()?;
    Ok(push)
}

/// The correlation id of a response frame, to find the request it answers.
pub fn response_correlation_id(frame: &[u8]) -> Result<u32, DecodeError> {
    let id = frame.get(..4).ok_or(DecodeError::Truncated)?;
    Ok(u32::from_le_bytes(id.try_into().expect("four bytes")))
}

/// Decodes a response to a request of type `api_key`.
pub fn decode_response(frame: Bytes, api_key: ApiKey) -> Result<(u32, Response), DecodeError> {
    decode_response_tagged(frame, api_key).map(|(id, _, response)| (id, response))
}

/// Decodes a response to a request of type `api_key`, with its header tags.
pub fn decode_response_tagged(frame: Bytes, api_key: ApiKey) -> Result<(u32, FrameTags, Response), DecodeError> {
    let mut r = Reader::new(frame);
    let correlation_id = r.u32()?;
    let flags = r.u16()?;
    let tags = FrameTags { read_at_least: Vec::new(), applied: get_header_tags(r.tags()?)? };
    if flags & flags::ERROR != 0 {
        let code = ErrorCode(r.u16()?);
        let reason = r.tags()?.into_iter().find(|(t, _)| *t == TAG_REASON).map(|(_, v)| v);
        r.finish()?;
        let response = match reason {
            Some(m) => Response::Refused {
                code,
                message: String::from_utf8(m.to_vec()).map_err(|_| DecodeError::Malformed("reason is not UTF-8"))?,
            },
            None => Response::Error(code),
        };
        return Ok((correlation_id, tags, response));
    }
    let response = match api_key {
        ApiKey::API_VERSIONS => Response::ApiVersions(ApiVersionsResponse::get(&mut r)?),
        ApiKey::METADATA => Response::Metadata(MetadataResponse::get(&mut r)?),
        ApiKey::FIND_COORDINATOR => Response::FindCoordinator(FindCoordinatorResponse::get(&mut r)?),
        ApiKey::INIT_PRODUCER => Response::InitProducer(InitProducerResponse::get(&mut r)?),
        ApiKey::ADD_PARTITIONS_TO_TXN => Response::AddPartitionsToTxn(AddPartitionsToTxnResponse::get(&mut r)?),
        ApiKey::END_TXN => Response::EndTxn(EndTxnResponse::get(&mut r)?),
        ApiKey::WRITE_TXN_MARKERS => Response::WriteTxnMarkers(WriteTxnMarkersResponse::get(&mut r)?),
        ApiKey::SUBSCRIBE => Response::Subscribe(SubscribeResponse::get(&mut r)?),
        ApiKey::ACK
        | ApiKey::NACK
        | ApiKey::UNSUBSCRIBE
        | ApiKey::BIND
        | ApiKey::UNBIND
        | ApiKey::DEAD_LETTER
        | ApiKey::VERIFY_TXN
        | ApiKey::WRITE_SHARE_STATE
        | ApiKey::CHECK_EMPTY => Response::Outcome(OutcomeResponse::get(&mut r)?),
        ApiKey::PURGE_QUEUE | ApiKey::REQUEUE => Response::QueueAction(QueueActionResponse::get(&mut r)?),
        ApiKey::CREATE_STREAM | ApiKey::CREATE_QUEUE | ApiKey::DECLARE_EXCHANGE => {
            Response::Create(CreateResponse::get(&mut r)?)
        }
        ApiKey::DELETE_RESOURCE
        | ApiKey::ALTER_CONFIGS
        | ApiKey::ALTER_GROUP_CONFIGS
        | ApiKey::ALTER_USER
        | ApiKey::CREATE_TENANT
        | ApiKey::DELETE_TENANT
        | ApiKey::ALTER_ROLE_BINDINGS
        | ApiKey::ADD_NODE
        | ApiKey::REMOVE_NODE
        | ApiKey::MOVE_LEADER
        | ApiKey::REVOKE_SESSIONS
        | ApiKey::CREATE_PARTITIONS
        | ApiKey::REVOKE_CERTIFICATE
        | ApiKey::RECORD_CERTIFICATES
        | ApiKey::REPORT_DISK
        | ApiKey::TURN
        | ApiKey::REPORT_VERSION
        | ApiKey::ALTER_UPGRADE
        | ApiKey::REVOKE_TOKEN
        | ApiKey::ALTER_QUOTA
        | ApiKey::ALTER_RATE
        | ApiKey::ALTER_CONNECTION_LIMIT
        | ApiKey::APPEND_AUDIT
        | ApiKey::CREATE_ACLS
        | ApiKey::REQUEST_CERTIFICATE
        | ApiKey::RECORD_CERTIFICATE
        | ApiKey::REASSIGN_PARTITION
        | ApiKey::SETTLE_VOTERS => Response::Admin(AdminResponse::get(&mut r)?),
        ApiKey::DESCRIBE_NODES => Response::DescribeNodes(DescribeNodesResponse::get(&mut r)?),
        ApiKey::DESCRIBE_CONFIGS => Response::DescribeConfigs(DescribeConfigsResponse::get(&mut r)?),
        ApiKey::DESCRIBE_METRICS => Response::DescribeMetrics(Box::new(DescribeMetricsResponse::get(&mut r)?)),
        ApiKey::SASL_HANDSHAKE => Response::SaslHandshake(SaslHandshakeResponse::get(&mut r)?),
        ApiKey::SASL_AUTHENTICATE => Response::SaslAuthenticate(SaslAuthenticateResponse::get(&mut r)?),
        ApiKey::DESCRIBE_USERS => Response::DescribeUsers(DescribeUsersResponse::get(&mut r)?),
        ApiKey::DESCRIBE_CERTIFICATES => Response::DescribeCertificates(DescribeCertificatesResponse::get(&mut r)?),
        ApiKey::DESCRIBE_SESSIONS => Response::DescribeSessions(DescribeSessionsResponse::get(&mut r)?),
        ApiKey::DESCRIBE_UPGRADE => Response::DescribeUpgrade(DescribeUpgradeResponse::get(&mut r)?),
        ApiKey::CREATE_TOKEN => Response::CreateToken(CreateTokenResponse::get(&mut r)?),
        ApiKey::DESCRIBE_TOKENS => Response::DescribeTokens(DescribeTokensResponse::get(&mut r)?),
        ApiKey::DESCRIBE_QUOTAS => Response::DescribeQuotas(DescribeQuotasResponse::get(&mut r)?),
        ApiKey::DESCRIBE_LIMITS => Response::DescribeLimits(DescribeLimitsResponse::get(&mut r)?),
        ApiKey::DESCRIBE_AUDIT => Response::DescribeAudit(DescribeAuditResponse::get(&mut r)?),
        ApiKey::DELETE_GROUPS => Response::DeleteGroups(DeleteGroupsResponse::get(&mut r)?),
        ApiKey::DELETE_OFFSETS => Response::DeleteOffsets(DeleteOffsetsResponse::get(&mut r)?),
        ApiKey::DESCRIBE_ACLS => Response::DescribeAcls(DescribeAclsResponse::get(&mut r)?),
        ApiKey::DELETE_ACLS => Response::DeleteAcls(DeleteAclsResponse::get(&mut r)?),
        ApiKey::DELETE_RECORDS => Response::DeleteRecords(DeleteRecordsResponse::get(&mut r)?),
        ApiKey::DESCRIBE_GROUP_CONFIGS => Response::DescribeGroupConfigs(DescribeGroupConfigsResponse::get(&mut r)?),
        ApiKey::READ_SHARE_STATE => Response::ReadShareState(ReadShareStateResponse::get(&mut r)?),
        ApiKey::RENEW_CERTIFICATE => Response::RenewCertificate(RenewCertificateResponse::get(&mut r)?),
        ApiKey::DESCRIBE_CERTIFICATE_REQUESTS => {
            Response::DescribeCertificateRequests(DescribeCertificateRequestsResponse::get(&mut r)?)
        }
        ApiKey::DESCRIBE_TENANTS => Response::DescribeTenants(DescribeTenantsResponse::get(&mut r)?),
        ApiKey::DESCRIBE_ROLE_BINDINGS => Response::DescribeRoleBindings(DescribeRoleBindingsResponse::get(&mut r)?),
        ApiKey::WHO_AM_I => Response::WhoAmI(WhoAmIResponse::get(&mut r)?),
        ApiKey::GROUP_HEARTBEAT => Response::GroupHeartbeat(GroupHeartbeatResponse::get(&mut r)?),
        ApiKey::COMMIT_OFFSETS | ApiKey::ADD_OFFSETS_TO_TXN => {
            Response::CommitOffsets(CommitOffsetsResponse::get(&mut r)?)
        }
        ApiKey::OFFSET_FETCH => Response::OffsetFetch(OffsetFetchResponse::get(&mut r)?),
        ApiKey::PRODUCE => Response::Produce(ProduceResponse::get(&mut r)?),
        ApiKey::FETCH => Response::Fetch(FetchResponse::get(&mut r)?),
        ApiKey::LIST_OFFSETS => Response::ListOffsets(ListOffsetsResponse::get(&mut r)?),
        ApiKey::PUBLISH => Response::Publish(PublishResponse::get(&mut r)?),
        ApiKey::FORWARD => Response::Forward(ForwardResponse::get(&mut r)?),
        _ => return Err(DecodeError::Malformed("unknown API key")),
    };
    r.finish()?;
    Ok((correlation_id, tags, response))
}

#[cfg(test)]
mod tests;
