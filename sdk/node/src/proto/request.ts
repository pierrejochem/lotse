import { ApiKey } from "./api-key.js";
import { DecodeError } from "./error.js";
import * as m from "./messages.js";
import { Reader, type Tag } from "./reader.js";
import { Writer } from "./writer.js";

/**
 * Every request a client sends, one interface per message and a codec per message below. Optional wire fields are
 * optional here and `null` when read. `tenant` is the tenant of a transactional or group id (ADR 0062); absent means
 * `default`, and only another tenant is written.
 */

export interface ApiVersionsRequest {
  readonly type: "ApiVersions";
}
export interface MetadataRequest {
  readonly type: "Metadata";
  readonly names: readonly string[];
}
export interface FindCoordinatorRequest {
  readonly type: "FindCoordinator";
  readonly keyType: number;
  readonly key: string;
}
export interface ProduceRequest {
  readonly type: "Produce";
  readonly txnId?: string | null;
  readonly timeoutMs: number;
  readonly resources: readonly m.ProduceResource[];
  readonly tenant?: string;
}
export interface ListOffsetsRequest {
  readonly type: "ListOffsets";
  readonly isolation: number;
  readonly resources: readonly m.ListOffsetsResource[];
  /** Tag 0: a follower may answer from what it has committed and applied (ADR 0116). */
  readonly allowFollower?: boolean;
}
/** Fetch's tag: a follower may answer (ADR 0104). */
const TAG_ALLOW_FOLLOWER = 0;
/** Fetch's tag: the client's zone. */
const TAG_ZONE = 1;

export interface FetchRequest {
  readonly type: "Fetch";
  readonly maxWaitMs: number;
  readonly minBytes: number;
  readonly maxBytes: number;
  readonly isolation: number;
  readonly resources: readonly m.FetchResource[];
  /** A follower may answer with the committed data it has instead of NOT_LEADER (ADR 0104). Tag 0. */
  readonly allowFollower?: boolean;
  /** The zone the client reads from, for a leader that points it at a replica there. Tag 1, written only when set. */
  readonly zone?: string;
}
export interface InitProducerRequest {
  readonly type: "InitProducer";
  readonly txnId?: string | null;
  readonly txnTimeoutMs: number;
  readonly tenant?: string;
}
export interface AddPartitionsToTxnRequest {
  readonly type: "AddPartitionsToTxn";
  readonly txnId: string;
  readonly producerId: bigint;
  readonly producerEpoch: number;
  readonly resources: readonly m.TxnResource[];
  readonly tenant?: string;
}
export interface EndTxnRequest {
  readonly type: "EndTxn";
  readonly txnId: string;
  readonly producerId: bigint;
  readonly producerEpoch: number;
  readonly commit: boolean;
  readonly tenant?: string;
}
export interface SubscribeRequest {
  readonly type: "Subscribe";
  readonly queueId: bigint;
  readonly consumerTag: string;
  readonly creditMsgs: number;
  readonly creditBytes: number;
  readonly exclusive: boolean;
  /** Tag 1: ask for a push when a standby subscription becomes the active one (ADR 0076). */
  readonly notifyActive?: boolean;
  /**
   * Tag 2: the consumer this subscription continues (ADR 0109), the id an earlier subscription's answer gave. The
   * messages a leader handed to it and no one has settled are this subscription's again.
   */
  readonly resume?: bigint;
  /**
   * Tag 3, with `resume`: the messages the consumer holds, received and not settled (ADR 0112). The leader takes back
   * only these and hands its other messages out again at once: their pushes never reached it. Absent, the subscription
   * takes back everything handed to the consumer.
   */
  readonly held?: readonly m.Range[];
}
export interface CreditRequest {
  readonly type: "Credit";
  readonly subscriptionId: number;
  readonly addMsgs: number;
  readonly addBytes: number;
}
export interface AckRequest {
  readonly type: "Ack";
  readonly queueId: bigint;
  readonly txnId?: string | null;
  readonly ranges: readonly m.Range[];
  readonly tenant?: string;
  /** Written (tag 2) only with a `txnId`. */
  readonly producerId?: bigint;
  readonly producerEpoch?: number;
}
export interface NackRequest {
  readonly type: "Nack";
  readonly queueId: bigint;
  readonly ranges: readonly m.Range[];
  readonly requeue: boolean;
  readonly delayMs: number;
  /**
   * The subscription the messages came on, tag 0 (ADR 0106): a requeue then takes back only what that subscription
   * holds, not what a newer one on the connection received since. Absent: every subscription of the connection.
   */
  readonly subscriptionId?: number;
}
export interface UnsubscribeRequest {
  readonly type: "Unsubscribe";
  readonly subscriptionId: number;
}
export interface GroupHeartbeatRequest {
  readonly type: "GroupHeartbeat";
  readonly groupId: string;
  readonly memberId: string;
  readonly memberEpoch: number;
  readonly rebalanceTimeoutMs: number;
  /** Stream ids; `null` when the subscription is unchanged. */
  readonly subscribed: readonly bigint[] | null;
  readonly owned: readonly m.TxnResource[] | null;
  readonly tenant?: string;
  readonly instanceId?: string | null;
  readonly subscribedPattern?: string | null;
}
export interface CommitOffsetsRequest {
  readonly type: "CommitOffsets";
  readonly groupId: string;
  readonly memberId: string;
  readonly memberEpoch: number;
  readonly resources: readonly m.OffsetCommitResource[];
  readonly tenant?: string;
}
export interface OffsetFetchRequest {
  readonly type: "OffsetFetch";
  readonly groupId: string;
  readonly requireStable: boolean;
  readonly resources: readonly m.TxnResource[];
  readonly tenant?: string;
}
export interface AddOffsetsToTxnRequest {
  readonly type: "AddOffsetsToTxn";
  readonly txnId: string;
  readonly producerId: bigint;
  readonly producerEpoch: number;
  readonly groupId: string;
  readonly memberId: string;
  readonly memberEpoch: number;
  readonly resources: readonly m.OffsetCommitResource[];
  readonly tenant?: string;
}
export interface CreateStreamRequest {
  readonly type: "CreateStream";
  readonly name: string;
  readonly tenant: string;
  readonly partitions: number;
  readonly replication: number;
  readonly configs: readonly m.Config[];
}
export interface CreateQueueRequest {
  readonly type: "CreateQueue";
  readonly name: string;
  readonly tenant: string;
  readonly priorityLevels: number;
  readonly singleActive: boolean;
  readonly dlq?: string | null;
  readonly replication: number;
  readonly configs: readonly m.Config[];
}
export interface DeclareExchangeRequest {
  readonly type: "DeclareExchange";
  readonly name: string;
  readonly tenant: string;
  readonly exchangeType: number;
  readonly configs: readonly m.Config[];
}
export interface BindRequest {
  readonly type: "Bind";
  readonly exchangeId: bigint;
  readonly queueId: bigint;
  readonly bindingKey: string;
  readonly headerMatch: readonly m.HeaderMatch[];
  readonly matchAll: boolean;
}
export interface UnbindRequest {
  readonly type: "Unbind";
  readonly exchangeId: bigint;
  readonly queueId: bigint;
  readonly bindingKey: string;
  readonly headerMatch: readonly m.HeaderMatch[];
  readonly matchAll: boolean;
}
export interface DeleteResourceRequest {
  readonly type: "DeleteResource";
  readonly resourceId: bigint;
  readonly ifEmpty: boolean;
}
export interface MoveLeaderRequest {
  readonly type: "MoveLeader";
  readonly resourceId: bigint;
  readonly partition: number;
  readonly nodeId: bigint;
}
/** Places a partition on the named nodes, or releases it with none (cluster admin, ADR 0115). */
export interface ReassignPartitionRequest {
  readonly type: "ReassignPartition";
  readonly resourceId: bigint;
  readonly partition: number;
  readonly voters: readonly bigint[];
}
export interface PublishRequest {
  readonly type: "Publish";
  readonly txnId?: string | null;
  readonly timeoutMs: number;
  readonly entries: readonly m.PublishEntry[];
}
export interface CreatePartitionsRequest {
  readonly type: "CreatePartitions";
  readonly resourceId: bigint;
  readonly count: number;
}
export interface RevokeSessionsRequest {
  readonly type: "RevokeSessions";
  readonly subjectKind: number;
  readonly subject: string;
  readonly beforeMs: bigint;
}
/** `RevokeCertificate` (key 52): one client certificate, named by its issuer hash and serial. */
export interface RevokeCertificateRequest {
  readonly type: "RevokeCertificate";
  /** SHA-256 of the issuer's DER name and authority key identifier (ADR 0096) (32 bytes). */
  readonly issuer: Uint8Array;
  /** The serial number, big-endian. */
  readonly serial: Uint8Array;
  /** Milliseconds since the Unix epoch at which the certificate stops being valid. */
  readonly notAfterMs: bigint;
  readonly reason: string;
}
/**
 * `RenewCertificate` (key 60): renews the client certificate the connection was made with, in its renewal window
 * (ADR 0123). The metadata leader signs a certificate for the request's key, naming the principal the connection's
 * certificate names, and records it.
 */
export interface RenewCertificateRequest {
  readonly type: "RenewCertificate";
  /** A PKCS #10 signing request, DER, signed with the new key; its subject and extensions are ignored. */
  readonly csr: Uint8Array;
}
/** `DescribeCertificates` (key 53): the client certificates the cluster has seen or had revoked. Cluster admin. */
export interface DescribeCertificatesRequest {
  readonly type: "DescribeCertificates";
}
/**
 * `DescribeSessions` (key 59): the open client sessions of the node it is sent to (ADR 0121). Cluster admins and
 * cluster viewers get every session; anyone else the sessions made with their own name.
 */
export interface DescribeSessionsRequest {
  readonly type: "DescribeSessions";
}
/**
 * `AlterUpgrade` (key 64): changes a rolling upgrade (cluster admin, ADR 0127). Exactly one field is set. Answered with
 * `Admin` once committed.
 */
export interface AlterUpgradeRequest {
  readonly type: "AlterUpgrade";
  /** Pause restart turns (`true`) or resume them (`false`). Tag 0. */
  readonly hold?: boolean;
  /** Give back the turn this node holds. Tag 1. */
  readonly releaseTurn?: bigint;
  /** Raise the cluster version to this, `major << 16 | minor`. Tag 2. */
  readonly clusterVersion?: number;
}
/** `DescribeUpgrade` (key 65): where a rolling upgrade stands (cluster admin or viewer, ADR 0127). */
export interface DescribeUpgradeRequest {
  readonly type: "DescribeUpgrade";
}
/**
 * `CreateToken` (key 66): records an access token (ADR 0133). The client draws the secret and sends only its SHA-256,
 * so no node ever sees it. Answered with `CreateToken`.
 */
export interface CreateTokenRequest {
  readonly type: "CreateToken";
  /** A label for the owner's own use, 1 to 64 bytes. */
  readonly name: string;
  /** The user the token acts as; empty for the caller (only a cluster admin names someone else). */
  readonly owner: string;
  /** The lifetime's code, a `u8`: 1 is 7 days, 2 is 30, 3 is 90, 4 is 180, 5 is 365. */
  readonly lifetime: number;
  /** SHA-256 of the 32 secret bytes; the node checks that it is 32 bytes, the codec does not. */
  readonly secretHash: Uint8Array;
}
/** `DescribeTokens` (key 67): lists access tokens, never their secrets (ADR 0133). */
export interface DescribeTokensRequest {
  readonly type: "DescribeTokens";
  /** Only this owner's tokens, or `null` for all the asker may see. */
  readonly owner: string | null;
}
/** `RevokeToken` (key 68): ends an access token by id (ADR 0133). Answered with `Admin`. */
export interface RevokeTokenRequest {
  readonly type: "RevokeToken";
  readonly id: bigint;
}
/** `AlterQuota` (key 69): sets or removes a storage limit (ADR 0147). Answered with `Admin`. */
export interface AlterQuotaRequest {
  readonly type: "AlterQuota";
  readonly tenant: string;
  /** A name prefix; empty for the tenant's own limit. */
  readonly prefix: string;
  /** The limit in bytes, every replica counted; `null` removes it. */
  readonly bytes: bigint | null;
}
/** `AlterRate` (key 71): sets or removes a byte rate on each node, both directions at once (ADR 0148). */
export interface AlterRateRequest {
  readonly type: "AlterRate";
  readonly tenant: string;
  /** The user or group; `null` for the tenant's own rate. */
  readonly subject: m.SubjectRef | null;
  /** Bytes per second in, or `null` for no limit; both `null` removes the rate. */
  readonly inBps: bigint | null;
  /** Bytes per second out, or `null` for no limit. */
  readonly outBps: bigint | null;
}
/** `AlterConnectionLimit` (key 72): sets or removes an open-connection limit on each node (ADR 0148). */
export interface AlterConnectionLimitRequest {
  readonly type: "AlterConnectionLimit";
  /** The user or group; `null` for the default. */
  readonly subject: m.SubjectRef | null;
  /** The limit; `null` removes it. */
  readonly max: number | null;
}
/** `DescribeLimits` (key 73): the rates and connection limits the asker may see (ADR 0148). */
export interface DescribeLimitsRequest {
  readonly type: "DescribeLimits";
  /** Only this tenant's rates, or `null` for every tenant the asker may see. */
  readonly tenant: string | null;
}
/**
 * `DescribeAudit` (key 74): audit events from `from` on, at most `limit` (and at most 1,000 or 1 MiB), those that match
 * every filter given (ADR 0149).
 */
export interface DescribeAuditRequest {
  readonly type: "DescribeAudit";
  /** The offset to start at; `null` for the log's start. */
  readonly from: bigint | null;
  /** Records at most; 0 for the node's most. */
  readonly limit: number;
  /** Only events of this tenant. */
  readonly tenant: string | null;
  /** Only events of this principal (`user:alice`, `node:3`). */
  readonly principal: string | null;
  /** Only events of this kind (`change`, `sign_in`, `sign_in_refused`, `denied`, `revoked`, `dropped`). */
  readonly kind: string | null;
  /** Only events at or after this time, ms since the Unix epoch. */
  readonly sinceMs: bigint | null;
  /** Only events before this time, ms since the Unix epoch. */
  readonly untilMs: bigint | null;
}
/** `DeleteGroups` (key 77): deletes groups without members, each with its committed offsets (ADR 0154). */
export interface DeleteGroupsRequest {
  readonly type: "DeleteGroups";
  readonly groupIds: readonly string[];
  readonly tenant?: string;
}
/** `DeleteOffsets` (key 78): deletes a group's committed offsets of partitions of streams no member reads (ADR 0154). */
export interface DeleteOffsetsRequest {
  readonly type: "DeleteOffsets";
  readonly groupId: string;
  readonly resources: readonly m.TxnResource[];
  readonly tenant?: string;
}
/** `CreateAcls` (key 79): adds Kafka ACLs to a tenant (ADR 0156). Answered with `Admin`. */
export interface CreateAclsRequest {
  readonly type: "CreateAcls";
  readonly tenant: string;
  readonly acls: readonly m.AclBinding[];
}
/** `DescribeAcls` (key 80): a tenant's Kafka ACLs that the filter matches (ADR 0156). */
export interface DescribeAclsRequest {
  readonly type: "DescribeAcls";
  readonly tenant: string;
  readonly filter: m.AclFilter;
}
/** `DeleteAcls` (key 81): removes a tenant's Kafka ACLs that any of the filters matches (ADR 0156). */
export interface DeleteAclsRequest {
  readonly type: "DeleteAcls";
  readonly tenant: string;
  readonly filters: readonly m.AclFilter[];
}
/** One partition of a `DeleteRecords` and where its log is to start; -1n for the high watermark. */
export interface DeleteRecordsPartition {
  readonly partition: number;
  readonly offset: bigint;
}
/** `DeleteRecords` (key 82): moves stream partitions' log starts forward, on each partition's leader (ADR 0161). */
export interface DeleteRecordsRequest {
  readonly type: "DeleteRecords";
  readonly resources: readonly { readonly resourceId: bigint; readonly partitions: readonly DeleteRecordsPartition[] }[];
  readonly timeoutMs: number;
}
/**
 * `AlterGroupConfigs` (key 83): sets and removes a group's Kafka group configs, all in one change. Answered with `Admin`
 * once applied or, with `validateOnly`, once checked.
 */
export interface AlterGroupConfigsRequest {
  readonly type: "AlterGroupConfigs";
  readonly group: string;
  readonly set: readonly m.Config[];
  /** Configs to return to their default. */
  readonly delete: readonly string[];
  /** Check the change as if it were made, and make nothing. */
  readonly validateOnly: boolean;
  readonly tenant?: string;
}
/** `DescribeGroupConfigs` (key 84): the Kafka group configs in force for some groups. */
export interface DescribeGroupConfigsRequest {
  readonly type: "DescribeGroupConfigs";
  readonly groups: readonly string[];
  readonly tenant?: string;
}
/** `ReadShareState` (key 85): between nodes only, here for the vectors: a share group's settled state on a partition. */
export interface ReadShareStateRequest {
  readonly type: "ReadShareState";
  readonly group: string;
  readonly resourceId: bigint;
  readonly partition: number;
  /** The leader epoch the state is claimed for, or -1 to read only. */
  readonly leaderEpoch: number;
  readonly tenant?: string;
}
/** `WriteShareState` (key 86): between nodes only, here for the vectors. Answered with `Outcome`. */
export interface WriteShareStateRequest {
  readonly type: "WriteShareState";
  readonly group: string;
  readonly resourceId: bigint;
  readonly partition: number;
  readonly leaderEpoch: number;
  readonly stateEpoch: number;
  /** The write's number, higher than any the writer sent before at the same epochs. */
  readonly write: bigint;
  /** The share-partition start offset; -1 for one not initialised. */
  readonly startOffset: bigint;
  readonly batches: readonly m.ShareStateBatch[];
  readonly tenant?: string;
}
/** `DescribeQuotas` (key 70): the storage limits and usage the asker may see (ADR 0147). */
export interface DescribeQuotasRequest {
  readonly type: "DescribeQuotas";
  /** Only this tenant, or `null` for every tenant the asker may see. */
  readonly tenant: string | null;
}
/** `RequestCertificate` (key 55): asks for a certificate with a signing request (ADR 0092). Cluster admin. */
export interface RequestCertificateRequest {
  readonly type: "RequestCertificate";
  /** The principal the certificate will name: its common name. */
  readonly principal: string;
  /** A PKCS#10 certificate signing request in DER form. */
  readonly csr: Uint8Array;
}
/** `DescribeCertificateRequests` (key 56): lists the certificate requests. Cluster admin. */
export interface DescribeCertificateRequestsRequest {
  readonly type: "DescribeCertificateRequests";
}
/** `RecordCertificate` (key 57): the CA holder records the certificate it signed for a request. Cluster admin. */
export interface RecordCertificateRequest {
  readonly type: "RecordCertificate";
  /** The request it answers: SHA-256 of its signing request. */
  readonly id: Uint8Array;
  /** The signed certificate, DER. */
  readonly certificate: Uint8Array;
  /** SHA-256 of the issuer's DER name and authority key identifier (ADR 0096) (32 bytes). */
  readonly issuer: Uint8Array;
  /** The serial number, big-endian. */
  readonly serial: Uint8Array;
  readonly notBeforeMs: bigint;
  readonly notAfterMs: bigint;
}
/** `RecordCertificates` (key 54, internal: only broker nodes send it): certificates a node accepted. */
export interface RecordCertificatesRequest {
  readonly type: "RecordCertificates";
  readonly certificates: readonly m.SeenCertificate[];
}
/** `PurgeQueue` (key 47) or `Requeue` (key 48). */
export interface QueueActionRequest {
  readonly type: "QueueAction";
  readonly requeue: boolean;
  readonly queueId: bigint;
  readonly upTo: bigint;
}
export interface DescribeConfigsRequest {
  readonly type: "DescribeConfigs";
  readonly resourceIds: readonly bigint[];
}
export interface AlterConfigsRequest {
  readonly type: "AlterConfigs";
  readonly resourceId: bigint;
  readonly set: readonly m.Config[];
  readonly delete: readonly string[];
}
export interface DescribeMetricsRequest {
  readonly type: "DescribeMetrics";
}
export interface SaslHandshakeRequest {
  readonly type: "SaslHandshake";
  readonly mechanism: string;
}
export interface SaslAuthenticateRequest {
  readonly type: "SaslAuthenticate";
  readonly authBytes: Uint8Array;
}
export interface AlterUserRequest {
  readonly type: "AlterUser";
  readonly user: string;
  /** The SCRAM-SHA-512 credential; `null` removes the user's credentials. */
  readonly credential: m.ScramCredentialData | null;
  /**
   * Tag 0: a SCRAM-SHA-256 credential beside it, with its own salt, for Kafka clients (ADR 0157); only with
   * `credential`. A node keeps it from cluster version 0.5 and drops it before; without it, a SHA-256 credential the
   * user had goes. Left out when not set.
   */
  readonly credential256?: m.ScramCredentialData;
}
export interface DescribeUsersRequest {
  readonly type: "DescribeUsers";
}
export interface CreateTenantRequest {
  readonly type: "CreateTenant";
  readonly name: string;
}
export interface DeleteTenantRequest {
  readonly type: "DeleteTenant";
  readonly name: string;
}
export interface DescribeTenantsRequest {
  readonly type: "DescribeTenants";
}
export interface AlterRoleBindingsRequest {
  readonly type: "AlterRoleBindings";
  readonly add: readonly m.RoleBinding[];
  readonly remove: readonly m.RoleBinding[];
}
export interface DescribeRoleBindingsRequest {
  readonly type: "DescribeRoleBindings";
}
export interface WhoAmIRequest {
  readonly type: "WhoAmI";
}
export interface AddNodeRequest {
  readonly type: "AddNode";
  readonly nodeId: bigint;
  readonly peer: string;
  readonly client: string;
}
export interface RemoveNodeRequest {
  readonly type: "RemoveNode";
  readonly nodeId: bigint;
}
export interface DescribeNodesRequest {
  readonly type: "DescribeNodes";
}

export type Request =
  | ApiVersionsRequest
  | MetadataRequest
  | FindCoordinatorRequest
  | ProduceRequest
  | ListOffsetsRequest
  | FetchRequest
  | InitProducerRequest
  | AddPartitionsToTxnRequest
  | EndTxnRequest
  | SubscribeRequest
  | CreditRequest
  | AckRequest
  | NackRequest
  | UnsubscribeRequest
  | GroupHeartbeatRequest
  | CommitOffsetsRequest
  | OffsetFetchRequest
  | AddOffsetsToTxnRequest
  | CreateStreamRequest
  | CreateQueueRequest
  | DeclareExchangeRequest
  | BindRequest
  | UnbindRequest
  | DeleteResourceRequest
  | MoveLeaderRequest
  | ReassignPartitionRequest
  | PublishRequest
  | CreatePartitionsRequest
  | RevokeSessionsRequest
  | RevokeCertificateRequest
  | DescribeCertificatesRequest
  | DescribeSessionsRequest
  | AlterUpgradeRequest
  | DescribeUpgradeRequest
  | CreateTokenRequest
  | DescribeTokensRequest
  | RevokeTokenRequest
  | AlterQuotaRequest
  | DescribeQuotasRequest
  | AlterRateRequest
  | AlterConnectionLimitRequest
  | DescribeLimitsRequest
  | DescribeAuditRequest
  | DeleteGroupsRequest
  | DeleteOffsetsRequest
  | CreateAclsRequest
  | DescribeAclsRequest
  | DeleteAclsRequest
  | DeleteRecordsRequest
  | AlterGroupConfigsRequest
  | DescribeGroupConfigsRequest
  | ReadShareStateRequest
  | WriteShareStateRequest
  | RenewCertificateRequest
  | RecordCertificatesRequest
  | RequestCertificateRequest
  | DescribeCertificateRequestsRequest
  | RecordCertificateRequest
  | QueueActionRequest
  | DescribeConfigsRequest
  | AlterConfigsRequest
  | DescribeMetricsRequest
  | SaslHandshakeRequest
  | SaslAuthenticateRequest
  | AlterUserRequest
  | DescribeUsersRequest
  | CreateTenantRequest
  | DeleteTenantRequest
  | DescribeTenantsRequest
  | AlterRoleBindingsRequest
  | DescribeRoleBindingsRequest
  | WhoAmIRequest
  | AddNodeRequest
  | RemoveNodeRequest
  | DescribeNodesRequest;

const KEYS: { readonly [T in Request["type"]]: number } = {
  ApiVersions: ApiKey.API_VERSIONS,
  Metadata: ApiKey.METADATA,
  FindCoordinator: ApiKey.FIND_COORDINATOR,
  Produce: ApiKey.PRODUCE,
  ListOffsets: ApiKey.LIST_OFFSETS,
  Fetch: ApiKey.FETCH,
  InitProducer: ApiKey.INIT_PRODUCER,
  AddPartitionsToTxn: ApiKey.ADD_PARTITIONS_TO_TXN,
  EndTxn: ApiKey.END_TXN,
  Subscribe: ApiKey.SUBSCRIBE,
  Credit: ApiKey.CREDIT,
  Ack: ApiKey.ACK,
  Nack: ApiKey.NACK,
  Unsubscribe: ApiKey.UNSUBSCRIBE,
  GroupHeartbeat: ApiKey.GROUP_HEARTBEAT,
  CommitOffsets: ApiKey.COMMIT_OFFSETS,
  OffsetFetch: ApiKey.OFFSET_FETCH,
  AddOffsetsToTxn: ApiKey.ADD_OFFSETS_TO_TXN,
  CreateStream: ApiKey.CREATE_STREAM,
  CreateQueue: ApiKey.CREATE_QUEUE,
  DeclareExchange: ApiKey.DECLARE_EXCHANGE,
  Bind: ApiKey.BIND,
  Unbind: ApiKey.UNBIND,
  DeleteResource: ApiKey.DELETE_RESOURCE,
  MoveLeader: ApiKey.MOVE_LEADER,
  ReassignPartition: ApiKey.REASSIGN_PARTITION,
  Publish: ApiKey.PUBLISH,
  CreatePartitions: ApiKey.CREATE_PARTITIONS,
  RevokeSessions: ApiKey.REVOKE_SESSIONS,
  RevokeCertificate: ApiKey.REVOKE_CERTIFICATE,
  DescribeCertificates: ApiKey.DESCRIBE_CERTIFICATES,
  DescribeSessions: ApiKey.DESCRIBE_SESSIONS,
  AlterUpgrade: ApiKey.ALTER_UPGRADE,
  DescribeUpgrade: ApiKey.DESCRIBE_UPGRADE,
  CreateToken: ApiKey.CREATE_TOKEN,
  DescribeTokens: ApiKey.DESCRIBE_TOKENS,
  RevokeToken: ApiKey.REVOKE_TOKEN,
  AlterQuota: ApiKey.ALTER_QUOTA,
  DescribeQuotas: ApiKey.DESCRIBE_QUOTAS,
  AlterRate: ApiKey.ALTER_RATE,
  AlterConnectionLimit: ApiKey.ALTER_CONNECTION_LIMIT,
  DescribeLimits: ApiKey.DESCRIBE_LIMITS,
  DescribeAudit: ApiKey.DESCRIBE_AUDIT,
  DeleteGroups: ApiKey.DELETE_GROUPS,
  DeleteOffsets: ApiKey.DELETE_OFFSETS,
  CreateAcls: ApiKey.CREATE_ACLS,
  DescribeAcls: ApiKey.DESCRIBE_ACLS,
  DeleteAcls: ApiKey.DELETE_ACLS,
  DeleteRecords: ApiKey.DELETE_RECORDS,
  AlterGroupConfigs: ApiKey.ALTER_GROUP_CONFIGS,
  DescribeGroupConfigs: ApiKey.DESCRIBE_GROUP_CONFIGS,
  ReadShareState: ApiKey.READ_SHARE_STATE,
  WriteShareState: ApiKey.WRITE_SHARE_STATE,
  RenewCertificate: ApiKey.RENEW_CERTIFICATE,
  RecordCertificates: ApiKey.RECORD_CERTIFICATES,
  RequestCertificate: ApiKey.REQUEST_CERTIFICATE,
  DescribeCertificateRequests: ApiKey.DESCRIBE_CERTIFICATE_REQUESTS,
  RecordCertificate: ApiKey.RECORD_CERTIFICATE,
  QueueAction: ApiKey.PURGE_QUEUE, // or REQUEUE: see requestApiKey
  DescribeConfigs: ApiKey.DESCRIBE_CONFIGS,
  AlterConfigs: ApiKey.ALTER_CONFIGS,
  DescribeMetrics: ApiKey.DESCRIBE_METRICS,
  SaslHandshake: ApiKey.SASL_HANDSHAKE,
  SaslAuthenticate: ApiKey.SASL_AUTHENTICATE,
  AlterUser: ApiKey.ALTER_USER,
  DescribeUsers: ApiKey.DESCRIBE_USERS,
  CreateTenant: ApiKey.CREATE_TENANT,
  DeleteTenant: ApiKey.DELETE_TENANT,
  DescribeTenants: ApiKey.DESCRIBE_TENANTS,
  AlterRoleBindings: ApiKey.ALTER_ROLE_BINDINGS,
  DescribeRoleBindings: ApiKey.DESCRIBE_ROLE_BINDINGS,
  WhoAmI: ApiKey.WHO_AM_I,
  AddNode: ApiKey.ADD_NODE,
  RemoveNode: ApiKey.REMOVE_NODE,
  DescribeNodes: ApiKey.DESCRIBE_NODES,
};

/** The API key a request is sent under. */
/** `AlterUser` tag: the SCRAM-SHA-256 credential (ADR 0157). */
const TAG_ALTER_USER_CREDENTIAL_256 = 0;

function writeCredential(w: Writer, c: m.ScramCredentialData): void {
  w.u32(c.iterations).bytes(c.salt).bytes(c.storedKey).bytes(c.serverKey);
}

function readCredential(r: Reader): m.ScramCredentialData {
  return { iterations: r.u32(), salt: r.bytes(), storedKey: r.bytes(), serverKey: r.bytes() };
}

export function requestApiKey(req: Request): number {
  if (req.type === "QueueAction") {
    return req.requeue ? ApiKey.REQUEUE : ApiKey.PURGE_QUEUE;
  }
  return KEYS[req.type];
}

function writeBinding(
  w: Writer,
  r: { exchangeId: bigint; queueId: bigint; bindingKey: string; headerMatch: readonly m.HeaderMatch[]; matchAll: boolean },
): void {
  w.u64(r.exchangeId).u64(r.queueId).string(r.bindingKey);
  w.array(r.headerMatch, m.putHeaderMatch);
  w.bool(r.matchAll).noTags();
}

function readBinding(r: Reader) {
  const x = {
    exchangeId: r.u64(),
    queueId: r.u64(),
    bindingKey: r.string(),
    headerMatch: r.array(5, m.getHeaderMatch),
    matchAll: r.bool(),
  };
  r.tags();
  return x;
}

// AlterUpgrade's tagged fields (ADR 0127).
const TAG_UPGRADE_HOLD = 0;
const TAG_UPGRADE_RELEASE_TURN = 1;
const TAG_UPGRADE_CLUSTER_VERSION = 2;

/** Writes a request's body (everything after the frame header). */
export function writeRequest(w: Writer, req: Request): void {
  switch (req.type) {
    case "ApiVersions":
    case "DescribeMetrics":
    case "DescribeUsers":
    case "DescribeCertificates":
    case "DescribeSessions":
    case "DescribeUpgrade":
    case "DescribeCertificateRequests":
    case "DescribeTenants":
    case "DescribeRoleBindings":
    case "WhoAmI":
    case "DescribeNodes":
      w.noTags();
      return;
    case "Metadata":
      w.array(req.names, (w1, s) => w1.string(s)).noTags();
      return;
    case "FindCoordinator":
      w.u8(req.keyType).string(req.key).noTags();
      return;
    case "Produce":
      w.optString(req.txnId).u32(req.timeoutMs);
      w.array(req.resources, (w1, res) => {
        w1.u64(res.resourceId);
        w1.array(res.partitions, (w2, p) => {
          w2.u32(p.partition);
          w2.bytes(p.batch);
          w2.noTags();
        });
        w1.noTags();
      });
      m.putTenant(w, m.tenantOrDefault(req.tenant));
      return;
    case "ListOffsets":
      w.u8(req.isolation);
      w.array(req.resources, (w1, res) => {
        w1.u64(res.resourceId);
        w1.array(res.partitions, (w2, p) => {
          w2.u32(p.partition);
          w2.i64(p.timestamp);
          w2.noTags();
        });
        w1.noTags();
      });
      if (req.allowFollower) {
        w.tags([{ tag: TAG_ALLOW_FOLLOWER, value: Uint8Array.of(1) }]);
      } else {
        w.noTags();
      }
      return;
    case "Fetch":
      w.u32(req.maxWaitMs).u32(req.minBytes).u32(req.maxBytes).u8(req.isolation);
      w.array(req.resources, (w1, res) => {
        w1.u64(res.resourceId);
        w1.array(res.partitions, (w2, p) => {
          w2.u32(p.partition);
          w2.u64(p.fetchOffset);
          w2.u64(p.leaderTerm);
          w2.u32(p.maxBytes);
          w2.noTags();
        });
        w1.noTags();
      });
      {
        // Ascending tag order, only what is set.
        const tags: Tag[] = [];
        if (req.allowFollower) {
          tags.push({ tag: TAG_ALLOW_FOLLOWER, value: Uint8Array.of(1) });
        }
        if (req.zone !== undefined) {
          tags.push(m.stringTag(TAG_ZONE, req.zone));
        }
        w.tags(tags);
      }
      return;
    case "InitProducer":
      w.optString(req.txnId).u32(req.txnTimeoutMs);
      m.putTenant(w, m.tenantOrDefault(req.tenant));
      return;
    case "AddPartitionsToTxn":
      w.string(req.txnId).u64(req.producerId).u16(req.producerEpoch);
      m.putTxnResources(w, req.resources);
      m.putTenant(w, m.tenantOrDefault(req.tenant));
      return;
    case "EndTxn":
      w.string(req.txnId).u64(req.producerId).u16(req.producerEpoch).bool(req.commit);
      m.putTenant(w, m.tenantOrDefault(req.tenant));
      return;
    case "Subscribe":
      w.u64(req.queueId).string(req.consumerTag).u32(req.creditMsgs).u32(req.creditBytes).bool(req.exclusive);
      {
        const tags: Tag[] = [];
        if (req.notifyActive === true) {
          tags.push({ tag: m.TAG_NOTIFY_ACTIVE, value: new Uint8Array([1]) });
        }
        if (req.resume !== undefined && req.resume !== 0n) {
          tags.push({ tag: m.TAG_RESUME, value: new Writer().u64(req.resume).toBytes() });
        }
        if (req.held !== undefined) {
          const v = new Writer();
          m.putRanges(v, req.held);
          tags.push({ tag: m.TAG_HELD, value: v.toBytes() });
        }
        m.putTagList(w, tags);
      }
      return;
    case "AlterUpgrade": {
      const tags: Tag[] = [];
      if (req.hold !== undefined) {
        tags.push({ tag: TAG_UPGRADE_HOLD, value: new Uint8Array([req.hold ? 1 : 0]) });
      }
      if (req.releaseTurn !== undefined) {
        tags.push({ tag: TAG_UPGRADE_RELEASE_TURN, value: new Writer().u64(req.releaseTurn).toBytes() });
      }
      if (req.clusterVersion !== undefined) {
        tags.push({ tag: TAG_UPGRADE_CLUSTER_VERSION, value: new Writer().u32(req.clusterVersion).toBytes() });
      }
      m.putTagList(w, tags);
      return;
    }
    case "Credit":
      w.u32(req.subscriptionId).u32(req.addMsgs).u32(req.addBytes).noTags();
      return;
    case "Ack": {
      w.u64(req.queueId).optString(req.txnId);
      m.putRanges(w, req.ranges);
      const tags: Tag[] = [];
      const tenant = m.tenantOrDefault(req.tenant);
      if (tenant !== m.DEFAULT_TENANT) {
        tags.push(m.stringTag(m.TAG_TENANT, tenant));
      }
      if (req.txnId !== null && req.txnId !== undefined) {
        tags.push({
          tag: m.TAG_PRODUCER,
          value: new Writer().u64(req.producerId ?? 0n).u16(req.producerEpoch ?? 0).toBytes(),
        });
      }
      m.putTagList(w, tags);
      return;
    }
    case "Nack":
      w.u64(req.queueId);
      m.putRanges(w, req.ranges);
      w.bool(req.requeue).u32(req.delayMs);
      m.putTagList(
        w,
        req.subscriptionId === undefined
          ? []
          : [{ tag: m.TAG_NACK_SUBSCRIPTION, value: new Writer().u32(req.subscriptionId).toBytes() }],
      );
      return;
    case "Unsubscribe":
      w.u32(req.subscriptionId).noTags();
      return;
    case "GroupHeartbeat": {
      w.string(req.groupId).string(req.memberId).i32(req.memberEpoch).u32(req.rebalanceTimeoutMs);
      w.bool(req.subscribed !== null);
      if (req.subscribed !== null) {
        w.array(req.subscribed, (w1, id) => w1.u64(id));
      }
      m.putOptResources(w, req.owned);
      const tags: Tag[] = [];
      const tenant = m.tenantOrDefault(req.tenant);
      if (tenant !== m.DEFAULT_TENANT) {
        tags.push(m.stringTag(m.TAG_TENANT, tenant));
      }
      if (req.instanceId !== undefined && req.instanceId !== null) {
        tags.push(m.stringTag(m.TAG_INSTANCE, req.instanceId));
      }
      if (req.subscribedPattern !== undefined && req.subscribedPattern !== null) {
        tags.push(m.stringTag(m.TAG_PATTERN, req.subscribedPattern));
      }
      m.putTagList(w, tags);
      return;
    }
    case "CommitOffsets":
      w.string(req.groupId).string(req.memberId).i32(req.memberEpoch);
      m.putCommits(w, req.resources);
      m.putTenant(w, m.tenantOrDefault(req.tenant));
      return;
    case "OffsetFetch":
      w.string(req.groupId).bool(req.requireStable);
      m.putTxnResources(w, req.resources);
      m.putTenant(w, m.tenantOrDefault(req.tenant));
      return;
    case "AddOffsetsToTxn":
      w.string(req.txnId).u64(req.producerId).u16(req.producerEpoch);
      w.string(req.groupId).string(req.memberId).i32(req.memberEpoch);
      m.putCommits(w, req.resources);
      m.putTenant(w, m.tenantOrDefault(req.tenant));
      return;
    case "CreateStream":
      w.string(req.name).string(req.tenant).u32(req.partitions).u8(req.replication);
      m.putConfigs(w, req.configs);
      w.noTags();
      return;
    case "CreateQueue":
      w.string(req.name).string(req.tenant).u8(req.priorityLevels).bool(req.singleActive).optString(req.dlq);
      w.u8(req.replication);
      m.putConfigs(w, req.configs);
      w.noTags();
      return;
    case "DeclareExchange":
      w.string(req.name).string(req.tenant).u8(req.exchangeType);
      m.putConfigs(w, req.configs);
      w.noTags();
      return;
    case "Bind":
    case "Unbind":
      writeBinding(w, req);
      return;
    case "DeleteResource":
      w.u64(req.resourceId).bool(req.ifEmpty).noTags();
      return;
    case "MoveLeader":
      w.u64(req.resourceId).u32(req.partition).u64(req.nodeId).noTags();
      return;
    case "ReassignPartition":
      w.u64(req.resourceId).u32(req.partition);
      w.array(req.voters, (w1, v) => w1.u64(v));
      w.noTags();
      return;
    case "Publish":
      w.optString(req.txnId).u32(req.timeoutMs);
      w.array(req.entries, (w1, e) => {
        w1.u64(e.exchangeId).string(e.routingKey).bool(e.mandatory).bytes(e.batch);
        w1.noTags();
      });
      w.noTags();
      return;
    case "CreatePartitions":
      w.u64(req.resourceId).u32(req.count).noTags();
      return;
    case "RevokeSessions":
      w.u8(req.subjectKind).string(req.subject).u64(req.beforeMs).noTags();
      return;
    case "CreateToken":
      w.string(req.name).string(req.owner).u8(req.lifetime).bytes(req.secretHash).noTags();
      return;
    case "DescribeTokens":
      w.optString(req.owner).noTags();
      return;
    case "RevokeToken":
      w.u64(req.id).noTags();
      return;
    case "AlterQuota":
      w.string(req.tenant).string(req.prefix);
      if (req.bytes === null) {
        w.u8(0);
      } else {
        w.u8(1).u64(req.bytes);
      }
      w.noTags();
      return;
    case "DescribeQuotas":
      w.optString(req.tenant).noTags();
      return;
    case "AlterRate":
      w.string(req.tenant);
      m.putOptSubject(w, req.subject);
      putOptU64(w, req.inBps);
      putOptU64(w, req.outBps);
      w.noTags();
      return;
    case "AlterConnectionLimit":
      m.putOptSubject(w, req.subject);
      w.u8(req.max === null ? 0 : 1).u32(req.max ?? 0).noTags();
      return;
    case "DescribeLimits":
      w.optString(req.tenant).noTags();
      return;
    case "DescribeAudit":
      putOptU64(w, req.from);
      w.u32(req.limit).optString(req.tenant).optString(req.principal).optString(req.kind);
      putOptU64(w, req.sinceMs);
      putOptU64(w, req.untilMs);
      w.noTags();
      return;
    case "DeleteGroups":
      w.array(req.groupIds, (w1, g) => w1.string(g));
      m.putTenant(w, m.tenantOrDefault(req.tenant));
      return;
    case "DeleteOffsets":
      w.string(req.groupId);
      m.putTxnResources(w, req.resources);
      m.putTenant(w, m.tenantOrDefault(req.tenant));
      return;
    case "CreateAcls":
      w.string(req.tenant);
      m.putAcls(w, req.acls);
      w.noTags();
      return;
    case "DescribeAcls":
      w.string(req.tenant);
      m.putAclFilter(w, req.filter);
      w.noTags();
      return;
    case "DeleteAcls":
      w.string(req.tenant);
      w.array(req.filters, m.putAclFilter);
      w.noTags();
      return;
    case "DeleteRecords":
      w.array(req.resources, (w1, res) => {
        w1.u64(res.resourceId);
        w1.array(res.partitions, (w2, p) => w2.u32(p.partition).i64(p.offset).noTags());
        w1.noTags();
      });
      w.u32(req.timeoutMs).noTags();
      return;
    case "AlterGroupConfigs":
      w.string(req.group);
      m.putConfigs(w, req.set);
      w.array(req.delete, (w1, s) => w1.string(s)).bool(req.validateOnly);
      m.putTenant(w, m.tenantOrDefault(req.tenant));
      return;
    case "DescribeGroupConfigs":
      w.array(req.groups, (w1, g) => w1.string(g));
      m.putTenant(w, m.tenantOrDefault(req.tenant));
      return;
    case "ReadShareState":
      w.string(req.group).u64(req.resourceId).u32(req.partition).i32(req.leaderEpoch);
      m.putTenant(w, m.tenantOrDefault(req.tenant));
      return;
    case "WriteShareState":
      w.string(req.group).u64(req.resourceId).u32(req.partition).i32(req.leaderEpoch).i32(req.stateEpoch);
      w.u64(req.write).i64(req.startOffset);
      m.putShareBatches(w, req.batches);
      m.putTenant(w, m.tenantOrDefault(req.tenant));
      return;
    case "RevokeCertificate":
      w.bytes(req.issuer).bytes(req.serial).u64(req.notAfterMs).string(req.reason).noTags();
      return;
    case "RequestCertificate":
      w.string(req.principal).bytes(req.csr).noTags();
      return;
    case "RenewCertificate":
      w.bytes(req.csr).noTags();
      return;
    case "RecordCertificate":
      w.bytes(req.id)
        .bytes(req.certificate)
        .bytes(req.issuer)
        .bytes(req.serial)
        .u64(req.notBeforeMs)
        .u64(req.notAfterMs)
        .noTags();
      return;
    case "RecordCertificates":
      w.array(req.certificates, (w1, c) =>
        w1.bytes(c.issuer).bytes(c.serial).string(c.principal).u64(c.notBeforeMs).u64(c.notAfterMs).u64(c.seenMs),
      ).noTags();
      return;
    case "QueueAction":
      w.u64(req.queueId).u64(req.upTo).noTags();
      return;
    case "DescribeConfigs":
      w.array(req.resourceIds, (w1, id) => w1.u64(id)).noTags();
      return;
    case "AlterConfigs":
      w.u64(req.resourceId);
      m.putConfigs(w, req.set);
      w.array(req.delete, (w1, s) => w1.string(s)).noTags();
      return;
    case "SaslHandshake":
      w.string(req.mechanism).noTags();
      return;
    case "SaslAuthenticate":
      w.bytes(req.authBytes).noTags();
      return;
    case "AlterUser":
      w.string(req.user);
      if (req.credential === null) {
        w.u8(0);
      } else {
        w.u8(1);
        writeCredential(w, req.credential);
      }
      if (req.credential256 === undefined) {
        w.noTags();
      } else {
        const v = new Writer();
        writeCredential(v, req.credential256);
        w.tags([{ tag: TAG_ALTER_USER_CREDENTIAL_256, value: v.toBytes() }]);
      }
      return;
    case "CreateTenant":
    case "DeleteTenant":
      w.string(req.name).noTags();
      return;
    case "AlterRoleBindings":
      w.array(req.add, m.putRoleBinding).array(req.remove, m.putRoleBinding).noTags();
      return;
    case "AddNode":
      w.u64(req.nodeId).string(req.peer).string(req.client).noTags();
      return;
    case "RemoveNode":
      w.u64(req.nodeId).noTags();
      return;
  }
}

/** Reads a request's body for `apiKey`. The caller has checked that the key is a client key at version 0. */
export function readRequest(apiKey: number, r: Reader): Request {
  switch (apiKey) {
    case ApiKey.API_VERSIONS:
      r.tags();
      return { type: "ApiVersions" };
    case ApiKey.METADATA: {
      const names = r.array(2, (r1) => r1.string());
      r.tags();
      return { type: "Metadata", names };
    }
    case ApiKey.FIND_COORDINATOR: {
      const x: FindCoordinatorRequest = { type: "FindCoordinator", keyType: r.u8(), key: r.string() };
      r.tags();
      return x;
    }
    case ApiKey.PRODUCE: {
      const txnId = r.optString();
      const timeoutMs = r.u32();
      const resources = r.array(10, (r1) => {
        const resourceId = r1.u64();
        const partitions = r1.array(9, (r2) => {
          const p = { partition: r2.u32(), batch: r2.bytes() };
          r2.tags();
          return p;
        });
        r1.tags();
        return { resourceId, partitions };
      });
      return { type: "Produce", txnId, timeoutMs, resources, tenant: m.getTenant(r) };
    }
    case ApiKey.LIST_OFFSETS: {
      const isolation = r.u8();
      const resources = r.array(10, (r1) => {
        const resourceId = r1.u64();
        const partitions = r1.array(13, (r2) => {
          const p = { partition: r2.u32(), timestamp: r2.i64() };
          r2.tags();
          return p;
        });
        r1.tags();
        return { resourceId, partitions };
      });
      let allowFollower = false;
      for (const t of r.tags()) {
        if (t.tag === TAG_ALLOW_FOLLOWER) {
          const vr = new Reader(t.value);
          allowFollower = vr.u8() !== 0;
          vr.finish();
        }
      }
      return { type: "ListOffsets", isolation, resources, ...(allowFollower ? { allowFollower } : {}) };
    }
    case ApiKey.FETCH: {
      const maxWaitMs = r.u32();
      const minBytes = r.u32();
      const maxBytes = r.u32();
      const isolation = r.u8();
      const resources = r.array(10, (r1) => {
        const resourceId = r1.u64();
        const partitions = r1.array(25, (r2) => {
          const p = { partition: r2.u32(), fetchOffset: r2.u64(), leaderTerm: r2.u64(), maxBytes: r2.u32() };
          r2.tags();
          return p;
        });
        r1.tags();
        return { resourceId, partitions };
      });
      let allowFollower = false;
      let zone: string | undefined;
      for (const t of r.tags()) {
        if (t.tag === TAG_ALLOW_FOLLOWER) {
          const vr = new Reader(t.value);
          allowFollower = vr.u8() !== 0;
          vr.finish();
        } else if (t.tag === TAG_ZONE) {
          const vr = new Reader(t.value);
          zone = vr.string();
          vr.finish();
        }
      }
      // Left out when not set, as a request made without them has them.
      return {
        type: "Fetch",
        maxWaitMs,
        minBytes,
        maxBytes,
        isolation,
        resources,
        ...(allowFollower ? { allowFollower } : {}),
        ...(zone !== undefined ? { zone } : {}),
      };
    }
    case ApiKey.INIT_PRODUCER:
      return { type: "InitProducer", txnId: r.optString(), txnTimeoutMs: r.u32(), tenant: m.getTenant(r) };
    case ApiKey.ADD_PARTITIONS_TO_TXN:
      return {
        type: "AddPartitionsToTxn",
        txnId: r.string(),
        producerId: r.u64(),
        producerEpoch: r.u16(),
        resources: m.getTxnResources(r),
        tenant: m.getTenant(r),
      };
    case ApiKey.END_TXN:
      return {
        type: "EndTxn",
        txnId: r.string(),
        producerId: r.u64(),
        producerEpoch: r.u16(),
        commit: r.bool(),
        tenant: m.getTenant(r),
      };
    case ApiKey.SUBSCRIBE: {
      const queueId = r.u64();
      const consumerTag = r.string();
      const creditMsgs = r.u32();
      const creditBytes = r.u32();
      const exclusive = r.bool();
      let notifyActive = false;
      let resume: bigint | undefined;
      let held: m.Range[] | undefined;
      for (const t of r.tags()) {
        const vr = new Reader(t.value);
        if (t.tag === m.TAG_NOTIFY_ACTIVE) {
          notifyActive = vr.u8() !== 0;
        } else if (t.tag === m.TAG_RESUME) {
          resume = vr.u64();
        } else if (t.tag === m.TAG_HELD) {
          held = m.getRanges(vr);
        } else {
          continue; // from a newer version: skipped
        }
        vr.finish();
      }
      const out: SubscribeRequest = { type: "Subscribe", queueId, consumerTag, creditMsgs, creditBytes, exclusive, notifyActive };
      return { ...out, ...(resume === undefined ? {} : { resume }), ...(held === undefined ? {} : { held }) };
    }
    case ApiKey.CREDIT: {
      const x: CreditRequest = { type: "Credit", subscriptionId: r.u32(), addMsgs: r.u32(), addBytes: r.u32() };
      r.tags();
      return x;
    }
    case ApiKey.ACK: {
      const queueId = r.u64();
      const txnId = r.optString();
      const ranges = m.getRanges(r);
      let tenant = m.DEFAULT_TENANT;
      let producerId = 0n;
      let producerEpoch = 0;
      for (const t of r.tags()) {
        const vr = new Reader(t.value);
        if (t.tag === m.TAG_TENANT) {
          tenant = vr.string();
        } else if (t.tag === m.TAG_PRODUCER) {
          producerId = vr.u64();
          producerEpoch = vr.u16();
        } else {
          continue; // from a newer version: skipped
        }
        vr.finish();
      }
      return { type: "Ack", queueId, txnId, ranges, tenant, producerId, producerEpoch };
    }
    case ApiKey.NACK: {
      const queueId = r.u64();
      const ranges = m.getRanges(r);
      const requeue = r.bool();
      const delayMs = r.u32();
      let subscriptionId: number | undefined;
      for (const t of r.tags()) {
        if (t.tag === m.TAG_NACK_SUBSCRIPTION) {
          const vr = new Reader(t.value);
          subscriptionId = vr.u32();
          vr.finish();
        }
      }
      const x: NackRequest = { type: "Nack", queueId, ranges, requeue, delayMs };
      return subscriptionId === undefined ? x : { ...x, subscriptionId };
    }
    case ApiKey.UNSUBSCRIBE: {
      const x: UnsubscribeRequest = { type: "Unsubscribe", subscriptionId: r.u32() };
      r.tags();
      return x;
    }
    case ApiKey.GROUP_HEARTBEAT: {
      const groupId = r.string();
      const memberId = r.string();
      const memberEpoch = r.i32();
      const rebalanceTimeoutMs = r.u32();
      const subscribed = r.bool() ? r.array(8, (r1) => r1.u64()) : null;
      const owned = m.getOptResources(r);
      let tenant = m.DEFAULT_TENANT;
      let instanceId: string | null = null;
      let subscribedPattern: string | null = null;
      for (const t of r.tags()) {
        if (t.tag === m.TAG_TENANT || t.tag === m.TAG_INSTANCE || t.tag === m.TAG_PATTERN) {
          const vr = new Reader(t.value);
          const v = vr.string();
          vr.finish();
          if (t.tag === m.TAG_TENANT) {
            tenant = v;
          } else if (t.tag === m.TAG_INSTANCE) {
            instanceId = v;
          } else {
            subscribedPattern = v;
          }
        }
      }
      return {
        type: "GroupHeartbeat",
        groupId,
        memberId,
        memberEpoch,
        rebalanceTimeoutMs,
        subscribed,
        owned,
        tenant,
        instanceId,
        subscribedPattern,
      };
    }
    case ApiKey.COMMIT_OFFSETS:
      return {
        type: "CommitOffsets",
        groupId: r.string(),
        memberId: r.string(),
        memberEpoch: r.i32(),
        resources: m.getCommits(r),
        tenant: m.getTenant(r),
      };
    case ApiKey.OFFSET_FETCH:
      return {
        type: "OffsetFetch",
        groupId: r.string(),
        requireStable: r.bool(),
        resources: m.getTxnResources(r),
        tenant: m.getTenant(r),
      };
    case ApiKey.ADD_OFFSETS_TO_TXN:
      return {
        type: "AddOffsetsToTxn",
        txnId: r.string(),
        producerId: r.u64(),
        producerEpoch: r.u16(),
        groupId: r.string(),
        memberId: r.string(),
        memberEpoch: r.i32(),
        resources: m.getCommits(r),
        tenant: m.getTenant(r),
      };
    case ApiKey.CREATE_STREAM: {
      const x: CreateStreamRequest = {
        type: "CreateStream",
        name: r.string(),
        tenant: r.string(),
        partitions: r.u32(),
        replication: r.u8(),
        configs: m.getConfigs(r),
      };
      r.tags();
      return x;
    }
    case ApiKey.CREATE_QUEUE: {
      const x: CreateQueueRequest = {
        type: "CreateQueue",
        name: r.string(),
        tenant: r.string(),
        priorityLevels: r.u8(),
        singleActive: r.bool(),
        dlq: r.optString(),
        replication: r.u8(),
        configs: m.getConfigs(r),
      };
      r.tags();
      return x;
    }
    case ApiKey.DECLARE_EXCHANGE: {
      const x: DeclareExchangeRequest = {
        type: "DeclareExchange",
        name: r.string(),
        tenant: r.string(),
        exchangeType: r.u8(),
        configs: m.getConfigs(r),
      };
      r.tags();
      return x;
    }
    case ApiKey.BIND:
      return { type: "Bind", ...readBinding(r) };
    case ApiKey.UNBIND:
      return { type: "Unbind", ...readBinding(r) };
    case ApiKey.DELETE_RESOURCE: {
      const x: DeleteResourceRequest = { type: "DeleteResource", resourceId: r.u64(), ifEmpty: r.bool() };
      r.tags();
      return x;
    }
    case ApiKey.MOVE_LEADER: {
      const x: MoveLeaderRequest = { type: "MoveLeader", resourceId: r.u64(), partition: r.u32(), nodeId: r.u64() };
      r.tags();
      return x;
    }
    case ApiKey.REASSIGN_PARTITION: {
      const resourceId = r.u64();
      const partition = r.u32();
      const voters = r.array(8, (r1) => r1.u64());
      r.tags();
      const x: ReassignPartitionRequest = { type: "ReassignPartition", resourceId, partition, voters };
      return x;
    }
    case ApiKey.PUBLISH: {
      const txnId = r.optString();
      const timeoutMs = r.u32();
      const entries = r.array(15, (r1) => {
        const e = { exchangeId: r1.u64(), routingKey: r1.string(), mandatory: r1.bool(), batch: r1.bytes() };
        r1.tags();
        return e;
      });
      r.tags();
      return { type: "Publish", txnId, timeoutMs, entries };
    }
    case ApiKey.CREATE_PARTITIONS: {
      const x: CreatePartitionsRequest = { type: "CreatePartitions", resourceId: r.u64(), count: r.u32() };
      r.tags();
      return x;
    }
    case ApiKey.REVOKE_SESSIONS: {
      const x: RevokeSessionsRequest = {
        type: "RevokeSessions",
        subjectKind: r.u8(),
        subject: r.string(),
        beforeMs: r.u64(),
      };
      r.tags();
      return x;
    }
    case ApiKey.CREATE_TOKEN: {
      const x: CreateTokenRequest = {
        type: "CreateToken",
        name: r.string(),
        owner: r.string(),
        lifetime: r.u8(),
        secretHash: r.bytes(),
      };
      r.tags();
      return x;
    }
    case ApiKey.DESCRIBE_TOKENS: {
      const x: DescribeTokensRequest = { type: "DescribeTokens", owner: r.optString() };
      r.tags();
      return x;
    }
    case ApiKey.REVOKE_TOKEN: {
      const x: RevokeTokenRequest = { type: "RevokeToken", id: r.u64() };
      r.tags();
      return x;
    }
    case ApiKey.ALTER_QUOTA: {
      const tenant = r.string();
      const prefix = r.string();
      const bytes = r.u8() === 0 ? null : r.u64();
      const x: AlterQuotaRequest = { type: "AlterQuota", tenant, prefix, bytes };
      r.tags();
      return x;
    }
    case ApiKey.DESCRIBE_QUOTAS: {
      const x: DescribeQuotasRequest = { type: "DescribeQuotas", tenant: r.optString() };
      r.tags();
      return x;
    }
    case ApiKey.ALTER_RATE: {
      const tenant = r.string();
      const subject = m.getOptSubject(r);
      const inBps = getOptU64(r);
      const x: AlterRateRequest = { type: "AlterRate", tenant, subject, inBps, outBps: getOptU64(r) };
      r.tags();
      return x;
    }
    case ApiKey.ALTER_CONNECTION_LIMIT: {
      const subject = m.getOptSubject(r);
      const some = r.u8() !== 0;
      const max = r.u32();
      const x: AlterConnectionLimitRequest = { type: "AlterConnectionLimit", subject, max: some ? max : null };
      r.tags();
      return x;
    }
    case ApiKey.DESCRIBE_LIMITS: {
      const x: DescribeLimitsRequest = { type: "DescribeLimits", tenant: r.optString() };
      r.tags();
      return x;
    }
    case ApiKey.DESCRIBE_AUDIT: {
      const from = getOptU64(r);
      const limit = r.u32();
      const tenant = r.optString();
      const principal = r.optString();
      const kind = r.optString();
      const sinceMs = getOptU64(r);
      const x: DescribeAuditRequest = {
        type: "DescribeAudit",
        from,
        limit,
        tenant,
        principal,
        kind,
        sinceMs,
        untilMs: getOptU64(r),
      };
      r.tags();
      return x;
    }
    case ApiKey.DELETE_GROUPS: {
      const groupIds = r.array(2, (r1) => r1.string());
      const x: DeleteGroupsRequest = { type: "DeleteGroups", groupIds, tenant: m.getTenant(r) };
      return x;
    }
    case ApiKey.DELETE_OFFSETS: {
      const groupId = r.string();
      const resources = m.getTxnResources(r);
      const x: DeleteOffsetsRequest = { type: "DeleteOffsets", groupId, resources, tenant: m.getTenant(r) };
      return x;
    }
    case ApiKey.CREATE_ACLS: {
      const x: CreateAclsRequest = { type: "CreateAcls", tenant: r.string(), acls: m.getAcls(r) };
      r.tags();
      return x;
    }
    case ApiKey.DESCRIBE_ACLS: {
      const x: DescribeAclsRequest = { type: "DescribeAcls", tenant: r.string(), filter: m.getAclFilter(r) };
      r.tags();
      return x;
    }
    case ApiKey.DELETE_ACLS: {
      const tenant = r.string();
      const x: DeleteAclsRequest = { type: "DeleteAcls", tenant, filters: r.array(m.ACL_FILTER_MIN, m.getAclFilter) };
      r.tags();
      return x;
    }
    case ApiKey.DELETE_RECORDS: {
      const resources = r.array(10, (r1) => {
        const resourceId = r1.u64();
        const partitions = r1.array(13, (r2) => {
          const p = { partition: r2.u32(), offset: r2.i64() };
          r2.tags();
          return p;
        });
        r1.tags();
        return { resourceId, partitions };
      });
      const x: DeleteRecordsRequest = { type: "DeleteRecords", resources, timeoutMs: r.u32() };
      r.tags();
      return x;
    }
    case ApiKey.ALTER_GROUP_CONFIGS: {
      const x: AlterGroupConfigsRequest = {
        type: "AlterGroupConfigs",
        group: r.string(),
        set: m.getConfigs(r),
        delete: r.array(2, (r1) => r1.string()),
        validateOnly: r.bool(),
        tenant: m.getTenant(r),
      };
      return x;
    }
    case ApiKey.DESCRIBE_GROUP_CONFIGS: {
      const groups = r.array(2, (r1) => r1.string());
      const x: DescribeGroupConfigsRequest = { type: "DescribeGroupConfigs", groups, tenant: m.getTenant(r) };
      return x;
    }
    case ApiKey.READ_SHARE_STATE: {
      const x: ReadShareStateRequest = {
        type: "ReadShareState",
        group: r.string(),
        resourceId: r.u64(),
        partition: r.u32(),
        leaderEpoch: r.i32(),
        tenant: m.getTenant(r),
      };
      return x;
    }
    case ApiKey.WRITE_SHARE_STATE: {
      const x: WriteShareStateRequest = {
        type: "WriteShareState",
        group: r.string(),
        resourceId: r.u64(),
        partition: r.u32(),
        leaderEpoch: r.i32(),
        stateEpoch: r.i32(),
        write: r.u64(),
        startOffset: r.i64(),
        batches: m.getShareBatches(r),
        tenant: m.getTenant(r),
      };
      return x;
    }
    case ApiKey.REVOKE_CERTIFICATE: {
      const x: RevokeCertificateRequest = {
        type: "RevokeCertificate",
        issuer: r.bytes(),
        serial: r.bytes(),
        notAfterMs: r.u64(),
        reason: r.string(),
      };
      r.tags();
      return x;
    }
    case ApiKey.RENEW_CERTIFICATE: {
      const x: RenewCertificateRequest = { type: "RenewCertificate", csr: r.bytes() };
      r.tags();
      return x;
    }
    case ApiKey.REQUEST_CERTIFICATE: {
      const x: RequestCertificateRequest = { type: "RequestCertificate", principal: r.string(), csr: r.bytes() };
      r.tags();
      return x;
    }
    case ApiKey.RECORD_CERTIFICATE: {
      const x: RecordCertificateRequest = {
        type: "RecordCertificate",
        id: r.bytes(),
        certificate: r.bytes(),
        issuer: r.bytes(),
        serial: r.bytes(),
        notBeforeMs: r.u64(),
        notAfterMs: r.u64(),
      };
      r.tags();
      return x;
    }
    case ApiKey.RECORD_CERTIFICATES: {
      // 4 + 4 + 2 + 3 * 8 bytes at least.
      const certificates = r.array(34, (r1) => ({
        issuer: r1.bytes(),
        serial: r1.bytes(),
        principal: r1.string(),
        notBeforeMs: r1.u64(),
        notAfterMs: r1.u64(),
        seenMs: r1.u64(),
      }));
      r.tags();
      return { type: "RecordCertificates", certificates };
    }
    case ApiKey.PURGE_QUEUE:
    case ApiKey.REQUEUE: {
      const x: QueueActionRequest = {
        type: "QueueAction",
        requeue: apiKey === ApiKey.REQUEUE,
        queueId: r.u64(),
        upTo: r.u64(),
      };
      r.tags();
      return x;
    }
    case ApiKey.DESCRIBE_CONFIGS: {
      const resourceIds = r.array(8, (r1) => r1.u64());
      r.tags();
      return { type: "DescribeConfigs", resourceIds };
    }
    case ApiKey.ALTER_CONFIGS: {
      const x: AlterConfigsRequest = {
        type: "AlterConfigs",
        resourceId: r.u64(),
        set: m.getConfigs(r),
        delete: r.array(2, (r1) => r1.string()),
      };
      r.tags();
      return x;
    }
    case ApiKey.DESCRIBE_METRICS:
      r.tags();
      return { type: "DescribeMetrics" };
    case ApiKey.SASL_HANDSHAKE: {
      const x: SaslHandshakeRequest = { type: "SaslHandshake", mechanism: r.string() };
      r.tags();
      return x;
    }
    case ApiKey.SASL_AUTHENTICATE: {
      const x: SaslAuthenticateRequest = { type: "SaslAuthenticate", authBytes: r.bytes() };
      r.tags();
      return x;
    }
    case ApiKey.ALTER_USER: {
      const user = r.string();
      let credential: m.ScramCredentialData | null;
      switch (r.u8()) {
        case 0:
          credential = null;
          break;
        case 1:
          credential = readCredential(r);
          break;
        default:
          throw DecodeError.malformed("credential flag is neither 0 nor 1");
      }
      let credential256: m.ScramCredentialData | undefined;
      for (const t of r.tags()) {
        if (t.tag === TAG_ALTER_USER_CREDENTIAL_256) {
          const vr = new Reader(t.value);
          credential256 = readCredential(vr);
          vr.finish();
        }
      }
      return { type: "AlterUser", user, credential, ...(credential256 !== undefined ? { credential256 } : {}) };
    }
    case ApiKey.DESCRIBE_USERS:
      r.tags();
      return { type: "DescribeUsers" };
    case ApiKey.DESCRIBE_CERTIFICATES:
      r.tags();
      return { type: "DescribeCertificates" };
    case ApiKey.DESCRIBE_SESSIONS:
      r.tags();
      return { type: "DescribeSessions" };
    case ApiKey.DESCRIBE_UPGRADE:
      r.tags();
      return { type: "DescribeUpgrade" };
    case ApiKey.ALTER_UPGRADE: {
      let hold: boolean | undefined;
      let releaseTurn: bigint | undefined;
      let clusterVersion: number | undefined;
      for (const t of r.tags()) {
        const vr = new Reader(t.value);
        if (t.tag === TAG_UPGRADE_HOLD) {
          hold = vr.u8() !== 0;
        } else if (t.tag === TAG_UPGRADE_RELEASE_TURN) {
          releaseTurn = vr.u64();
        } else if (t.tag === TAG_UPGRADE_CLUSTER_VERSION) {
          clusterVersion = vr.u32();
        } else {
          continue; // from a newer version: skipped
        }
        vr.finish();
      }
      return {
        type: "AlterUpgrade",
        ...(hold === undefined ? {} : { hold }),
        ...(releaseTurn === undefined ? {} : { releaseTurn }),
        ...(clusterVersion === undefined ? {} : { clusterVersion }),
      };
    }
    case ApiKey.DESCRIBE_CERTIFICATE_REQUESTS:
      r.tags();
      return { type: "DescribeCertificateRequests" };
    case ApiKey.CREATE_TENANT: {
      const x: CreateTenantRequest = { type: "CreateTenant", name: r.string() };
      r.tags();
      return x;
    }
    case ApiKey.DELETE_TENANT: {
      const x: DeleteTenantRequest = { type: "DeleteTenant", name: r.string() };
      r.tags();
      return x;
    }
    case ApiKey.DESCRIBE_TENANTS:
      r.tags();
      return { type: "DescribeTenants" };
    case ApiKey.ALTER_ROLE_BINDINGS: {
      const x: AlterRoleBindingsRequest = {
        type: "AlterRoleBindings",
        add: r.array(m.BINDING_MIN, m.getRoleBinding),
        remove: r.array(m.BINDING_MIN, m.getRoleBinding),
      };
      r.tags();
      return x;
    }
    case ApiKey.DESCRIBE_ROLE_BINDINGS:
      r.tags();
      return { type: "DescribeRoleBindings" };
    case ApiKey.WHO_AM_I:
      r.tags();
      return { type: "WhoAmI" };
    case ApiKey.ADD_NODE: {
      const x: AddNodeRequest = { type: "AddNode", nodeId: r.u64(), peer: r.string(), client: r.string() };
      r.tags();
      return x;
    }
    case ApiKey.REMOVE_NODE: {
      const x: RemoveNodeRequest = { type: "RemoveNode", nodeId: r.u64() };
      r.tags();
      return x;
    }
    case ApiKey.DESCRIBE_NODES:
      r.tags();
      return { type: "DescribeNodes" };
    default:
      throw new Error("checked against the implemented keys");
  }
}

function putOptU64(w: Writer, v: bigint | null): void {
  if (v === null) {
    w.u8(0);
  } else {
    w.u8(1).u64(v);
  }
}

function getOptU64(r: Reader): bigint | null {
  return r.u8() === 0 ? null : r.u64();
}
