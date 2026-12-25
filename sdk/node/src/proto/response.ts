import { ApiKey, type ApiVersionRange } from "./api-key.js";
import { DecodeError } from "./error.js";
import type { ErrorCodeValue } from "./error-code.js";
import * as m from "./messages.js";
import { Reader, type Tag } from "./reader.js";
import { U32_MAX } from "../record/unsigned.js";
import { Writer } from "./writer.js";

/**
 * Every typed response. A response has no API key on the wire, so the reader is told which request it answers.
 * `Error` and `Refused` are the two shapes of a frame with the ERROR flag and are not decoded from a key.
 */

export interface ApiVersionsResponse {
  readonly type: "ApiVersions";
  readonly versions: readonly ApiVersionRange[];
  readonly features: readonly string[];
}
export interface MetadataResponse {
  readonly type: "Metadata";
  readonly brokers: readonly m.Broker[];
  readonly resources: readonly m.ResourceMetadata[];
}
export interface FindCoordinatorResponse {
  readonly type: "FindCoordinator";
  readonly error: ErrorCodeValue;
  readonly nodeId: number;
  readonly host: string;
  readonly port: number;
  readonly errorMsg: string | null;
  /** The nodes that vote in the coordinator group, so a client can read from one in its zone. Tag 0, left out when empty. */
  readonly voters?: readonly number[];
}
/** FindCoordinator's tag: the coordinator group's voters. */
const TAG_VOTERS = 0;
/** A fetched partition's tag: a node in the client's zone that may serve it. */
const TAG_PREFERRED_REPLICA = 1;
export interface InitProducerResponse {
  readonly type: "InitProducer";
  readonly error: ErrorCodeValue;
  readonly producerId: bigint;
  readonly producerEpoch: number;
  readonly leaderHint: m.LeaderHint | null;
}
export interface AddPartitionsToTxnResponse {
  readonly type: "AddPartitionsToTxn";
  readonly resources: readonly m.TxnResourceResult[];
}
export interface EndTxnResponse {
  readonly type: "EndTxn";
  readonly error: ErrorCodeValue;
  readonly producerId: bigint;
  readonly producerEpoch: number;
}
export interface SubscribeResponse {
  readonly type: "Subscribe";
  readonly error: ErrorCodeValue;
  readonly subscriptionId: number;
  readonly leaderHint: m.LeaderHint | null;
  /** Tag 1: accepted, but gets nothing until its turn (ADR 0076). */
  readonly standby: boolean;
  /** Tag 2: the consumer this subscription is (ADR 0109), to resume with; absent or 0 from an older node. */
  readonly consumerId?: bigint;
}
export interface PublishResponse {
  readonly type: "Publish";
  readonly throttleMs: number;
  readonly entries: readonly m.PublishResult[];
}
/** The answer to `Ack`, `Nack`, `Unsubscribe`, `Bind` and `Unbind`. */
export interface OutcomeResponse {
  readonly type: "Outcome";
  readonly error: ErrorCodeValue;
  readonly leaderHint: m.LeaderHint | null;
}
export interface GroupHeartbeatResponse {
  readonly type: "GroupHeartbeat";
  readonly throttleMs: number;
  readonly error: ErrorCodeValue;
  readonly memberId: string;
  readonly memberEpoch: number;
  readonly heartbeatIntervalMs: number;
  /** `null` when the assignment is unchanged. */
  readonly assignment: readonly m.TxnResource[] | null;
}
/** The answer to `CommitOffsets` and `AddOffsetsToTxn`. */
export interface CommitOffsetsResponse {
  readonly type: "CommitOffsets";
  readonly resources: readonly m.TxnResourceResult[];
}
export interface OffsetFetchResponse {
  readonly type: "OffsetFetch";
  readonly resources: readonly m.OffsetFetchResource[];
}
/** The answer to `CreateStream`, `CreateQueue` and `DeclareExchange`. */
export interface CreateResponse {
  readonly type: "Create";
  readonly error: ErrorCodeValue;
  readonly resourceId: bigint;
  readonly errorMsg: string | null;
  readonly leaderHint: m.LeaderHint | null;
}
/** The answer to the admin requests that return only an outcome. */
export interface AdminResponse {
  readonly type: "Admin";
  readonly error: ErrorCodeValue;
  readonly errorMsg: string | null;
  readonly leaderHint: m.LeaderHint | null;
}
export interface QueueActionResponse {
  readonly type: "QueueAction";
  readonly error: ErrorCodeValue;
  readonly errorMsg: string | null;
  readonly count: bigint;
  readonly upTo: bigint;
  readonly more: boolean;
  readonly leaderHint: m.LeaderHint | null;
}
export interface DescribeConfigsResponse {
  readonly type: "DescribeConfigs";
  readonly error: ErrorCodeValue;
  readonly leaderHint: m.LeaderHint | null;
  readonly resources: readonly m.ResourceConfigs[];
}
export interface DescribeMetricsResponse {
  readonly type: "DescribeMetrics";
  readonly error: ErrorCodeValue;
  readonly nodeId: number;
  readonly version: string;
  readonly uptimeMs: bigint;
  readonly metadataGroup: bigint;
  readonly coordinatorGroup: bigint;
  /** Sent as a `u64`, but must fit a `u32`. */
  readonly connections: bigint;
  readonly clientInBytes: bigint;
  readonly clientOutBytes: bigint;
  readonly peerInBytes: bigint;
  readonly peerOutBytes: bigint;
  readonly commitLatency: readonly bigint[];
  readonly host: m.HostMetrics;
  readonly partitions: readonly m.PartitionMetrics[];
  readonly queues: readonly m.QueueMetrics[];
  readonly groups: readonly m.GroupMetrics[];
  /** The node's free space limit and whether it is below it; `null` while it cannot tell (ADR 0122). */
  readonly disk: m.DiskMetrics | null;
  /**
   * Kafka share groups on the partitions the node leads or led since it started, as many as the answer has room for.
   * Empty from a node of an earlier release.
   */
  readonly shares: readonly m.ShareMetrics[];
  /** How many more of them the asker may see, left out for want of room. */
  readonly sharesLeftOut: bigint;
}
export interface SaslHandshakeResponse {
  readonly type: "SaslHandshake";
  readonly error: ErrorCodeValue;
  readonly mechanisms: readonly string[];
}
export interface SaslAuthenticateResponse {
  readonly type: "SaslAuthenticate";
  readonly error: ErrorCodeValue;
  readonly errorMsg: string | null;
  readonly authBytes: Uint8Array;
  readonly sessionLifetimeMs: bigint;
}
export interface DescribeUsersResponse {
  readonly type: "DescribeUsers";
  readonly error: ErrorCodeValue;
  readonly leaderHint: m.LeaderHint | null;
  readonly users: readonly m.UserEntry[];
}
export interface DescribeCertificatesResponse {
  readonly type: "DescribeCertificates";
  readonly error: ErrorCodeValue;
  readonly leaderHint: m.LeaderHint | null;
  /** The answering node's clock, ms since the Unix epoch, which the states are computed against. */
  readonly nowMs: bigint;
  readonly certificates: readonly m.CertificateEntry[];
}
/** `RenewCertificate` (key 60): the renewed certificate (ADR 0123). The leader hint is the block of tagged fields. */
export interface RenewCertificateResponse {
  readonly type: "RenewCertificate";
  readonly error: ErrorCodeValue;
  readonly errorMsg: string | null;
  /** The new certificate first, then the renewal CA's, DER. */
  readonly chain: readonly Uint8Array[];
  /** Milliseconds since the Unix epoch at which the new certificate stops being valid. */
  readonly notAfterMs: bigint;
  readonly leaderHint: m.LeaderHint | null;
}
/** The node holding the restart turn, in `DescribeUpgrade`. */
export interface UpgradeTurn {
  readonly nodeId: bigint;
  /** When it got the turn, by the metadata leader's clock, ms since the Unix epoch. */
  readonly sinceMs: bigint;
}
/** One node in `DescribeUpgrade`. */
export interface UpgradeNode {
  readonly nodeId: bigint;
  /** Its release; empty until it reported, and then the versions mean nothing. */
  readonly release: string;
  /** The oldest cluster version it runs with, `major << 16 | minor`. */
  readonly oldest: number;
  /** The newest, its own. */
  readonly newest: number;
}
/** `DescribeUpgrade` (key 65): where a rolling upgrade stands, from the metadata group's leader (ADR 0127). */
export interface DescribeUpgradeResponse {
  readonly type: "DescribeUpgrade";
  readonly error: ErrorCodeValue;
  readonly leaderHint: m.LeaderHint | null;
  /** The cluster version in force, `major << 16 | minor`, or `null` while there is none yet; 0.0 is a version too. */
  readonly clusterVersion: number | null;
  /** Whether restart turns are paused. */
  readonly held: boolean;
  /** The node holding the restart turn, or `null`. */
  readonly turn: UpgradeTurn | null;
  /** Every node of the cluster, by id. */
  readonly nodes: readonly UpgradeNode[];
}
/** `CreateToken` (key 66): the token the metadata leader recorded (ADR 0133). */
export interface CreateTokenResponse {
  readonly type: "CreateToken";
  readonly error: ErrorCodeValue;
  /** Why, for a refusal. */
  readonly errorMsg: string | null;
  /** The token's id, a `u64`; 0 on a refusal. */
  readonly id: bigint;
  /** When the token stops being valid, ms since the Unix epoch; 0 on a refusal. */
  readonly expiresAtMs: bigint;
  readonly leaderHint: m.LeaderHint | null;
}
/** `DescribeTokens` (key 67): the access tokens the asker may see, never a secret or hash (ADR 0133). */
export interface DescribeTokensResponse {
  readonly type: "DescribeTokens";
  readonly error: ErrorCodeValue;
  readonly leaderHint: m.LeaderHint | null;
  readonly tokens: readonly m.TokenEntry[];
}
/** `DescribeLimits` (key 73): rates and connection limits, from any node (ADR 0148). */
export interface DescribeLimitsResponse {
  readonly type: "DescribeLimits";
  readonly error: ErrorCodeValue;
  readonly leaderHint: m.LeaderHint | null;
  readonly rates: readonly m.RateEntry[];
  readonly connectionLimits: readonly m.ConnectionLimitEntry[];
}
/** `DescribeAudit` (key 74): audit events and where to go on from, from the audit group's leader (ADR 0149). */
export interface DescribeAuditResponse {
  readonly type: "DescribeAudit";
  readonly error: ErrorCodeValue;
  /** The audit group's leader, with `NOT_LEADER`. */
  readonly leaderHint: m.LeaderHint | null;
  readonly records: readonly m.AuditRecord[];
  /** The offset to go on from: past what was read, matching or not. */
  readonly next: bigint;
}
/** `DeleteGroups` (key 77): one outcome per group, in the request's order (ADR 0154). */
export interface DeleteGroupsResponse {
  readonly type: "DeleteGroups";
  /** `NONE` once deleted; `GROUP_NOT_EMPTY` while it has members; `GROUP_NOT_FOUND` with neither members nor offsets. */
  readonly results: readonly { readonly groupId: string; readonly error: ErrorCodeValue }[];
}
/** `DeleteOffsets` (key 78): the group's outcome and one per partition, in the request's order (ADR 0154). */
export interface DeleteOffsetsResponse {
  readonly type: "DeleteOffsets";
  readonly error: ErrorCodeValue;
  /** `NONE` once deleted; `GROUP_SUBSCRIBED_TO_TOPIC` for a partition of a stream a member reads. */
  readonly resources: readonly m.TxnResourceResult[];
}
/** `DescribeAcls` (key 80): a tenant's Kafka ACLs, from the metadata group (ADR 0156). */
export interface DescribeAclsResponse {
  readonly type: "DescribeAcls";
  readonly error: ErrorCodeValue;
  readonly errorMsg: string | null;
  readonly leaderHint: m.LeaderHint | null;
  readonly acls: readonly m.AclBinding[];
}
/** `DeleteAcls` (key 81): per filter, in the request's order, the entries it matched, which are gone (ADR 0156). */
export interface DeleteAclsResponse {
  readonly type: "DeleteAcls";
  readonly error: ErrorCodeValue;
  readonly errorMsg: string | null;
  readonly leaderHint: m.LeaderHint | null;
  readonly results: readonly (readonly m.AclBinding[])[];
}
/** One partition's outcome of a `DeleteRecords`: its log start once applied, 0 with an error (ADR 0161). */
export interface DeleteRecordsPartitionResponse {
  readonly partition: number;
  readonly error: ErrorCodeValue;
  readonly lowWatermark: bigint;
  readonly leaderHint: m.LeaderHint | null;
}
/** `DeleteRecords` (key 82): per stream and partition, in the order asked (ADR 0161). */
export interface DeleteRecordsResponse {
  readonly type: "DeleteRecords";
  readonly resources: readonly {
    readonly resourceId: bigint;
    readonly partitions: readonly DeleteRecordsPartitionResponse[];
  }[];
}
/** `DescribeGroupConfigs` (key 84): the Kafka group configs in force, from the metadata group. */
export interface DescribeGroupConfigsResponse {
  readonly type: "DescribeGroupConfigs";
  readonly error: ErrorCodeValue;
  readonly errorMsg: string | null;
  readonly leaderHint: m.LeaderHint | null;
  /** Per group, in the request's order; none with an error. */
  readonly groups: readonly m.GroupConfigsResult[];
}
/** `ReadShareState` (key 85): between nodes only, here for the vectors. */
export interface ReadShareStateResponse {
  readonly type: "ReadShareState";
  readonly error: ErrorCodeValue;
  readonly leaderHint: m.LeaderHint | null;
  /** Whether the group has a state for the partition; the rest is zero without one. */
  readonly found: boolean;
  readonly leaderEpoch: number;
  readonly stateEpoch: number;
  /** The number of the write that set it, 0 for none at these epochs. */
  readonly write: bigint;
  /** The share-partition start offset; -1 for one not initialised. */
  readonly startOffset: bigint;
  readonly batches: readonly m.ShareStateBatch[];
}
/** `DescribeQuotas` (key 70): storage limits and usage, from the metadata leader (ADR 0147). */
export interface DescribeQuotasResponse {
  readonly type: "DescribeQuotas";
  readonly error: ErrorCodeValue;
  readonly leaderHint: m.LeaderHint | null;
  /** When usage was last counted, ms since the Unix epoch; `null` before the first count. */
  readonly countedAtMs: bigint | null;
  readonly quotas: readonly m.QuotaEntry[];
}
/** `DescribeSessions` (key 59): a node's open client sessions, oldest first (ADR 0121). */
export interface DescribeSessionsResponse {
  readonly type: "DescribeSessions";
  readonly error: ErrorCodeValue;
  /** The answering node. */
  readonly nodeId: number;
  /** The answering node's clock, ms since the Unix epoch. */
  readonly nowMs: bigint;
  /** The sessions the asker may see. */
  readonly sessions: readonly m.SessionEntry[];
}
export interface DescribeCertificateRequestsResponse {
  readonly type: "DescribeCertificateRequests";
  readonly error: ErrorCodeValue;
  readonly leaderHint: m.LeaderHint | null;
  /** The answering node's clock, ms since the Unix epoch. */
  readonly nowMs: bigint;
  readonly requests: readonly m.CertificateRequestEntry[];
}
export interface DescribeTenantsResponse {
  readonly type: "DescribeTenants";
  readonly error: ErrorCodeValue;
  readonly leaderHint: m.LeaderHint | null;
  readonly tenants: readonly m.TenantEntry[];
}
export interface DescribeRoleBindingsResponse {
  readonly type: "DescribeRoleBindings";
  readonly error: ErrorCodeValue;
  readonly leaderHint: m.LeaderHint | null;
  readonly bindings: readonly m.SourcedBinding[];
}
export interface WhoAmIResponse {
  readonly type: "WhoAmI";
  readonly kind: number;
  readonly name: string;
  readonly groups: readonly string[];
  readonly bindings: readonly m.RoleBinding[];
}
export interface DescribeNodesResponse {
  readonly type: "DescribeNodes";
  readonly error: ErrorCodeValue;
  readonly leaderHint: m.LeaderHint | null;
  readonly nodes: readonly m.NodeEntry[];
}
export interface ProduceResponse {
  readonly type: "Produce";
  readonly throttleMs: number;
  readonly resources: readonly m.ProduceResourceResponse[];
}
export interface ListOffsetsResponse {
  readonly type: "ListOffsets";
  readonly resources: readonly m.ListOffsetsResourceResponse[];
}
export interface FetchResponse {
  readonly type: "Fetch";
  readonly throttleMs: number;
  readonly resources: readonly m.FetchResourceResponse[];
}
/** A frame with the ERROR flag and no reason: whole-request refusal, such as an unsupported version. */
export interface ErrorResponse {
  readonly type: "Error";
  readonly code: ErrorCodeValue;
}
/** A frame with the ERROR flag and a reason in tag 0 (a missing role, say). */
export interface RefusedResponse {
  readonly type: "Refused";
  readonly code: ErrorCodeValue;
  readonly message: string;
}

export type Response =
  | ApiVersionsResponse
  | MetadataResponse
  | FindCoordinatorResponse
  | InitProducerResponse
  | AddPartitionsToTxnResponse
  | EndTxnResponse
  | SubscribeResponse
  | PublishResponse
  | OutcomeResponse
  | GroupHeartbeatResponse
  | CommitOffsetsResponse
  | OffsetFetchResponse
  | CreateResponse
  | AdminResponse
  | QueueActionResponse
  | DescribeConfigsResponse
  | DescribeMetricsResponse
  | SaslHandshakeResponse
  | SaslAuthenticateResponse
  | DescribeUsersResponse
  | DescribeCertificatesResponse
  | DescribeSessionsResponse
  | DescribeUpgradeResponse
  | CreateTokenResponse
  | DescribeTokensResponse
  | DescribeQuotasResponse
  | DescribeLimitsResponse
  | DescribeAuditResponse
  | DeleteGroupsResponse
  | DeleteOffsetsResponse
  | DescribeAclsResponse
  | DeleteAclsResponse
  | DeleteRecordsResponse
  | DescribeGroupConfigsResponse
  | ReadShareStateResponse
  | RenewCertificateResponse
  | DescribeCertificateRequestsResponse
  | DescribeTenantsResponse
  | DescribeRoleBindingsResponse
  | WhoAmIResponse
  | DescribeNodesResponse
  | ProduceResponse
  | ListOffsetsResponse
  | FetchResponse
  | ErrorResponse
  | RefusedResponse;

/** Whether the frame carrying this response needs the ERROR flag. */
export function isErrorResponse(res: Response): res is ErrorResponse | RefusedResponse {
  return res.type === "Error" || res.type === "Refused";
}

function putOptU64(w: Writer, v: bigint | null): void {
  w.bool(v !== null);
  if (v !== null) {
    w.u64(v);
  }
}

function getOptU64(r: Reader): bigint | null {
  return r.bool() ? r.u64() : null;
}

/** Writes a response's body (everything after the frame header). */
export function writeResponse(w: Writer, res: Response): void {
  switch (res.type) {
    case "ApiVersions":
      w.array(res.versions, (w1, v) => w1.u16(v.apiKey).u16(v.min).u16(v.max));
      w.array(res.features, (w1, s) => w1.string(s));
      w.noTags();
      return;
    case "Metadata":
      w.array(res.brokers, (w1, b) => {
        w1.u32(b.nodeId).string(b.host).u16(b.port).string(b.rack);
        w1.noTags();
      });
      w.array(res.resources, (w1, x) => {
        w1.u16(x.error).string(x.name).string(x.tenant);
        w1.u64(x.resourceId).u8(x.kind);
        w1.array(x.partitions, (w2, p) => {
          w2.u32(p.partition).u32(p.leader).u64(p.leaderTerm);
          w2.array(p.voters, (w3, v) => w3.u32(v));
          const tags: { tag: number; value: Uint8Array }[] = [];
          if ((p.pinnedLeader ?? 0) !== 0) {
            tags.push({ tag: m.TAG_PINNED_LEADER, value: new Writer().u32(p.pinnedLeader ?? 0).toBytes() });
          }
          if (p.placed === true) {
            tags.push({ tag: m.TAG_PLACED, value: new Uint8Array(0) });
          }
          w2.tags(tags);
        });
        w1.bool(x.exchange !== null);
        if (x.exchange !== null) {
          w1.u8(x.exchange.exchangeType);
          w1.array(x.exchange.bindings, (w2, b) => {
            w2.u64(b.queueId).string(b.bindingKey);
            w2.array(b.headerMatch, m.putHeaderMatch);
            w2.bool(b.matchAll);
            w2.noTags();
          });
        }
        w1.noTags();
      });
      w.noTags();
      return;
    case "FindCoordinator": {
      w.u16(res.error).u32(res.nodeId).string(res.host).u16(res.port).optString(res.errorMsg);
      const voters = res.voters ?? [];
      if (voters.length === 0) {
        w.noTags();
        return;
      }
      const v = new Writer().u32(voters.length);
      for (const node of voters) {
        v.u32(node);
      }
      w.tags([{ tag: TAG_VOTERS, value: v.toBytes() }]);
      return;
    }
    case "InitProducer":
      w.u16(res.error).u64(res.producerId).u16(res.producerEpoch);
      m.putHint(w, res.leaderHint);
      return;
    case "AddPartitionsToTxn":
    case "CommitOffsets":
      m.putTxnResults(w, res.resources);
      w.noTags();
      return;
    case "EndTxn":
      w.u16(res.error).u64(res.producerId).u16(res.producerEpoch).noTags();
      return;
    case "Subscribe": {
      w.u16(res.error).u32(res.subscriptionId);
      const tags: Tag[] = [];
      if (res.leaderHint !== null) {
        tags.push({ tag: m.TAG_LEADER_HINT, value: m.hintBytes(res.leaderHint) });
      }
      if (res.standby) {
        tags.push({ tag: m.TAG_STANDBY, value: new Uint8Array([1]) });
      }
      if (res.consumerId !== undefined && res.consumerId !== 0n) {
        tags.push({ tag: m.TAG_CONSUMER, value: new Writer().u64(res.consumerId).toBytes() });
      }
      m.putTagList(w, tags);
      return;
    }
    case "Publish":
      w.u32(res.throttleMs);
      w.array(res.entries, (w1, e) => {
        w1.u16(e.error);
        w1.array(e.routed, (w2, q) => w2.u64(q.queueId).string(q.name).u16(q.error).u64(q.baseOffset));
        w1.noTags();
      });
      w.noTags();
      return;
    case "Outcome":
      w.u16(res.error);
      m.putHint(w, res.leaderHint);
      return;
    case "GroupHeartbeat":
      w.u32(res.throttleMs).u16(res.error).string(res.memberId).i32(res.memberEpoch).u32(res.heartbeatIntervalMs);
      m.putOptResources(w, res.assignment);
      w.noTags();
      return;
    case "OffsetFetch":
      w.array(res.resources, (w1, x) => {
        w1.u64(x.resourceId);
        w1.array(x.partitions, (w2, p) => {
          w2.u32(p.partition).u16(p.error).u64(p.offset).u64(p.leaderTerm);
          w2.optString(p.metadata);
          w2.noTags();
        });
        w1.noTags();
      });
      w.noTags();
      return;
    case "Create":
      w.u16(res.error).u64(res.resourceId).optString(res.errorMsg);
      m.putHint(w, res.leaderHint);
      return;
    case "Admin":
      w.u16(res.error).optString(res.errorMsg);
      m.putHint(w, res.leaderHint);
      return;
    case "QueueAction":
      w.u16(res.error).optString(res.errorMsg).u64(res.count).u64(res.upTo).bool(res.more);
      m.putHint(w, res.leaderHint);
      return;
    case "DescribeConfigs":
      w.u16(res.error);
      m.putHint(w, res.leaderHint);
      w.array(res.resources, (w1, x) => {
        w1.u64(x.resourceId).u16(x.error);
        w1.array(x.configs, (w2, c) => w2.string(c.key).string(c.value).u8(c.source));
      });
      return;
    case "DescribeMetrics":
      w.u16(res.error).u32(res.nodeId).string(res.version);
      w.u64(res.uptimeMs).u64(res.metadataGroup).u64(res.coordinatorGroup).u64(res.connections);
      w.u64(res.clientInBytes).u64(res.clientOutBytes).u64(res.peerInBytes).u64(res.peerOutBytes);
      w.array(res.commitLatency, (w1, v) => w1.u64(v));
      w.bool(res.host.cpuPermille !== null);
      if (res.host.cpuPermille !== null) {
        w.u16(res.host.cpuPermille);
      }
      putOptU64(w, res.host.memoryBytes);
      putOptU64(w, res.host.memoryLimitBytes);
      putOptU64(w, res.host.diskFreeBytes);
      putOptU64(w, res.host.diskTotalBytes);
      w.array(res.partitions, (w1, p) => {
        w1.u64(p.group).u64(p.resourceId).u32(p.partition).bool(p.leader);
        w1.u64(p.term).u64(p.highWatermark).u64(p.lastStable).u64(p.logStart).u64(p.logEnd);
        w1.u64(p.sizeBytes).u64(p.produceBytes).u64(p.produceRecords).u64(p.fetchBytes);
        w1.array(p.replicas, (w2, rp) => w2.u32(rp.nodeId).u64(rp.logEnd));
      });
      w.array(res.queues, (w1, q) => {
        w1.u64(q.resourceId).u64(q.ready).u64(q.inFlight).u64(q.inOpenTxns);
        w1.u64(q.delivered).u64(q.acked);
        w1.array(q.consumers, (w2, c) => w2.u32(c.subscriptionId).string(c.peer).u32(c.inFlight).u32(c.credit));
      });
      w.array(res.groups, (w1, g) => {
        w1.string(g.groupId).string(g.tenant).i32(g.epoch);
        w1.array(g.members, (w2, mem) => {
          w2.string(mem.memberId);
          m.putTxnResources(w2, mem.owned);
        });
        w1.array(g.offsets, (w2, o) => w2.u64(o.resourceId).u32(o.partition).u64(o.offset));
      });
      {
        const details = res.queues.filter(
          (q) => q.readyByLevel.length > 0 || q.readyLevelUnread !== 0n || q.consumers.some((c) => c.state !== "shared"),
        );
        const tags: { tag: number; value: Uint8Array }[] = [];
        if (details.length > 0) {
          const v = new Writer();
          v.array(details, (w1, q) => {
            w1.u64(q.resourceId);
            w1.array(q.readyByLevel, (w2, n) => w2.u64(n));
            w1.u64(q.readyLevelUnread);
            w1.array(q.consumers, (w2, c) => w2.u32(c.subscriptionId).u8(m.consumerStateCode(c.state)));
          });
          tags.push({ tag: m.TAG_QUEUE_DETAILS, value: v.toBytes() });
        }
        const parts = res.partitions.filter((p) => p.oldestTimestampMs !== null || p.openTransactions !== 0);
        if (parts.length > 0) {
          const v = new Writer();
          v.array(parts, (w1, p) => w1.u64(p.group).i64(p.oldestTimestampMs ?? -1n).u32(p.openTransactions));
          tags.push({ tag: m.TAG_PARTITION_DETAILS, value: v.toBytes() });
        }
        const holding = res.queues.filter((q) => q.consumers.some((c) => c.inFlightBytes !== 0n));
        if (holding.length > 0) {
          const v = new Writer();
          v.array(holding, (w1, q) => {
            w1.u64(q.resourceId);
            w1.array(q.consumers, (w2, c) => w2.u32(c.subscriptionId).u64(c.inFlightBytes));
          });
          tags.push({ tag: m.TAG_IN_FLIGHT_BYTES, value: v.toBytes() });
        }
        if (res.disk !== null) {
          const v = new Writer();
          v.u64(res.disk.freeLimitBytes).bool(res.disk.low);
          tags.push({ tag: m.TAG_DISK, value: v.toBytes() });
        }
        if (res.shares.length > 0 || res.sharesLeftOut !== 0n) {
          const v = new Writer();
          v.array(res.shares, m.putShareMetrics);
          v.u64(res.sharesLeftOut);
          tags.push({ tag: m.TAG_SHARES, value: v.toBytes() });
        }
        if (tags.length === 0) {
          w.noTags();
        } else {
          w.tags(tags);
        }
      }
      return;
    case "SaslHandshake":
      w.u16(res.error).array(res.mechanisms, (w1, s) => w1.string(s));
      return;
    case "SaslAuthenticate":
      w.u16(res.error).optString(res.errorMsg).bytes(res.authBytes).u64(res.sessionLifetimeMs);
      return;
    case "DescribeUsers":
      w.u16(res.error);
      m.putHint(w, res.leaderHint);
      w.array(res.users, (w1, u) => w1.string(u.name).string(u.mechanism).u32(u.iterations).u8(u.source));
      return;
    case "DescribeCertificateRequests":
      w.u16(res.error);
      m.putHint(w, res.leaderHint);
      w.u64(res.nowMs);
      w.array(res.requests, (w1, c) =>
        w1
          .bytes(c.id)
          .string(c.principal)
          .bytes(c.csr)
          .string(c.requestedBy)
          .u64(c.requestedAtMs)
          .u64(c.expiresAtMs)
          .u8(c.state)
          .bytes(c.certificate)
          .u64(c.signedAtMs),
      );
      return;
    case "RenewCertificate":
      w.u16(res.error)
        .optString(res.errorMsg)
        .array(res.chain, (w1, c) => w1.bytes(c))
        .u64(res.notAfterMs);
      m.putHint(w, res.leaderHint);
      return;
    case "DescribeUpgrade":
      w.u16(res.error);
      if (res.clusterVersion === null) {
        w.u8(0);
      } else {
        w.u8(1).u32(res.clusterVersion);
      }
      w.bool(res.held);
      if (res.turn === null) {
        w.u8(0);
      } else {
        w.u8(1).u64(res.turn.nodeId).u64(res.turn.sinceMs);
      }
      w.array(res.nodes, (w1, n) => w1.u64(n.nodeId).string(n.release).u32(n.oldest).u32(n.newest));
      m.putHint(w, res.leaderHint);
      return;
    case "CreateToken":
      w.u16(res.error).optString(res.errorMsg).u64(res.id).u64(res.expiresAtMs);
      m.putHint(w, res.leaderHint);
      return;
    case "DescribeQuotas":
      w.u16(res.error);
      putOptU64(w, res.countedAtMs);
      w.array(res.quotas, (w1, q) => {
        w1.string(q.tenant).string(q.prefix);
        putOptU64(w1, q.bytes);
        w1.u8(q.setByClusterAdmin ? 1 : 0).u8(q.full ? 1 : 0);
        putOptU64(w1, q.usedBytes);
        w1.noTags();
      });
      m.putHint(w, res.leaderHint);
      return;
    case "DescribeLimits":
      w.u16(res.error);
      w.array(res.rates, (w1, e) => {
        w1.string(e.tenant);
        m.putOptSubject(w1, e.subject);
        putOptU64(w1, e.inBps);
        putOptU64(w1, e.outBps);
        w1.u8(e.setByClusterAdmin ? 1 : 0).noTags();
      });
      w.array(res.connectionLimits, (w1, e) => {
        m.putOptSubject(w1, e.subject);
        w1.u32(e.max).noTags();
      });
      m.putHint(w, res.leaderHint);
      return;
    case "DescribeAudit":
      w.u16(res.error);
      w.array(res.records, (w1, e) => {
        w1.u64(e.offset).u64(e.timeMs).u64(e.node).string(e.kind).string(e.principal);
        w1.optString(e.mechanism).optString(e.group);
        w1.string(e.tenant).string(e.action).string(e.resource).string(e.before).string(e.after);
        w1.u8(e.outcome === null ? 0 : 1).u16(e.outcome ?? 0);
        w1.string(e.peer).u32(e.count);
        putOptU64(w1, e.metaIndex);
        w1.bytes(e.prevHash).bytes(e.hash).noTags();
      });
      w.u64(res.next);
      m.putHint(w, res.leaderHint);
      return;
    case "DeleteGroups":
      w.array(res.results, (w1, g) => w1.string(g.groupId).u16(g.error).noTags());
      w.noTags();
      return;
    case "DeleteOffsets":
      w.u16(res.error);
      m.putTxnResults(w, res.resources);
      w.noTags();
      return;
    case "DescribeAcls":
      w.u16(res.error).optString(res.errorMsg);
      m.putAcls(w, res.acls);
      m.putHint(w, res.leaderHint);
      return;
    case "DeleteAcls":
      w.u16(res.error).optString(res.errorMsg);
      w.array(res.results, m.putAcls);
      m.putHint(w, res.leaderHint);
      return;
    case "DeleteRecords":
      w.array(res.resources, (w1, x) => {
        w1.u64(x.resourceId);
        w1.array(x.partitions, (w2, p) => {
          w2.u32(p.partition).u16(p.error).u64(p.lowWatermark);
          m.putHint(w2, p.leaderHint);
        });
        w1.noTags();
      });
      w.noTags();
      return;
    case "DescribeGroupConfigs":
      w.u16(res.error).optString(res.errorMsg);
      w.array(res.groups, (w1, g) => {
        w1.string(g.group).u16(g.error);
        w1.array(g.configs, (w2, c) => w2.string(c.key).optString(c.value).u8(c.source).noTags());
        w1.noTags();
      });
      m.putHint(w, res.leaderHint);
      return;
    case "ReadShareState":
      w.u16(res.error).bool(res.found).i32(res.leaderEpoch).i32(res.stateEpoch).u64(res.write).i64(res.startOffset);
      m.putShareBatches(w, res.batches);
      m.putHint(w, res.leaderHint);
      return;
    case "DescribeTokens":
      w.u16(res.error);
      w.array(res.tokens, (w1, t) => {
        w1.u64(t.id).string(t.name).string(t.owner).u64(t.createdAtMs).u64(t.expiresAtMs).string(t.createdBy);
        w1.noTags();
      });
      m.putHint(w, res.leaderHint);
      return;
    case "DescribeSessions":
      w.u16(res.error).u32(res.nodeId).u64(res.nowMs);
      w.array(res.sessions, (w1, s) => {
        w1.u8(s.principalKind).string(s.name);
        w1.array(s.groups, (w2, g) => w2.string(g));
        w1.u8(s.mechanism).string(s.peer);
        w1.u64(s.connectedMs).u64(s.credentialMs).u64(s.expiresMs);
        if (s.tokenId === undefined) {
          w1.noTags();
        } else {
          w1.tags([{ tag: m.TAG_SESSION_TOKEN_ID, value: new Writer().u64(s.tokenId).toBytes() }]);
        }
      });
      w.noTags();
      return;
    case "DescribeCertificates":
      w.u16(res.error);
      m.putHint(w, res.leaderHint);
      w.u64(res.nowMs);
      w.array(res.certificates, (w1, c) =>
        w1
          .bytes(c.issuer)
          .bytes(c.serial)
          .string(c.principal)
          .u64(c.notBeforeMs)
          .u64(c.notAfterMs)
          .u64(c.firstSeenMs)
          .u64(c.lastSeenMs)
          .u8(c.state)
          .string(c.reason)
          .u64(c.revokedAtMs),
      );
      return;
    case "DescribeTenants":
      w.u16(res.error);
      m.putHint(w, res.leaderHint);
      w.array(res.tenants, (w1, t) => w1.string(t.name).u8(t.source).u32(t.resources));
      return;
    case "DescribeRoleBindings":
      w.u16(res.error);
      m.putHint(w, res.leaderHint);
      w.array(res.bindings, (w1, b) => {
        m.putRoleBinding(w1, b.binding);
        w1.u8(b.source);
      });
      return;
    case "WhoAmI":
      w.u8(res.kind).string(res.name);
      w.array(res.groups, (w1, s) => w1.string(s));
      w.array(res.bindings, m.putRoleBinding);
      return;
    case "DescribeNodes":
      w.u16(res.error);
      m.putHint(w, res.leaderHint);
      w.array(res.nodes, (w1, n) =>
        w1.u64(n.nodeId).string(n.peer).string(n.client).u8(n.state).u32(n.replicas).u32(n.moving),
      );
      return;
    case "Produce":
      w.u32(res.throttleMs);
      w.array(res.resources, (w1, x) => {
        w1.u64(x.resourceId);
        w1.array(x.partitions, (w2, p) => {
          w2.u32(p.partition).u16(p.error).u64(p.baseOffset).i64(p.appendTs);
          w2.optString(p.errorMsg);
          m.putHint(w2, p.leaderHint);
        });
        w1.noTags();
      });
      w.noTags();
      return;
    case "ListOffsets":
      w.array(res.resources, (w1, x) => {
        w1.u64(x.resourceId);
        w1.array(x.partitions, (w2, p) => {
          w2.u32(p.partition).u16(p.error);
          w2.u64(p.offset).i64(p.timestamp);
          m.putHint(w2, p.leaderHint);
        });
        w1.noTags();
      });
      w.noTags();
      return;
    case "Fetch":
      w.u32(res.throttleMs);
      w.array(res.resources, (w1, x) => {
        w1.u64(x.resourceId);
        w1.array(x.partitions, (w2, p) => {
          w2.u32(p.partition).u16(p.error);
          w2.u64(p.highWatermark).u64(p.lastStableOffset).u64(p.logStartOffset);
          w2.array(p.abortedTxns, (w3, a) => w3.u64(a.producerId).u64(a.firstOffset));
          w2.bytes(p.records);
          // Tags 0 (leader hint) and 1 (preferred replica), ascending, only what is set.
          const tags: Tag[] = [];
          if (p.leaderHint !== null) {
            tags.push({ tag: m.TAG_LEADER_HINT, value: m.hintBytes(p.leaderHint) });
          }
          if (p.preferredReplica !== undefined) {
            tags.push({ tag: TAG_PREFERRED_REPLICA, value: new Writer().u32(p.preferredReplica).toBytes() });
          }
          w2.tags(tags);
        });
        w1.noTags();
      });
      w.noTags();
      return;
    case "Error":
      w.u16(res.code).noTags();
      return;
    case "Refused":
      w.u16(res.code);
      w.tags([{ tag: m.TAG_REASON, value: new TextEncoder().encode(res.message) }]);
      return;
  }
}

/** Reads the typed body of the answer to the request under `apiKey`. */
export function readResponse(apiKey: number, r: Reader): Response {
  switch (apiKey) {
    case ApiKey.API_VERSIONS: {
      const versions = r.array(6, (r1) => ({ apiKey: r1.u16(), min: r1.u16(), max: r1.u16() }));
      const features = r.array(2, (r1) => r1.string());
      r.tags();
      return { type: "ApiVersions", versions, features };
    }
    case ApiKey.METADATA: {
      const brokers = r.array(11, (r1) => {
        const b = { nodeId: r1.u32(), host: r1.string(), port: r1.u16(), rack: r1.string() };
        r1.tags();
        return b;
      });
      const resources = r.array(18, (r1) => {
        const error = r1.u16();
        const name = r1.string();
        const tenant = r1.string();
        const resourceId = r1.u64();
        const kind = r1.u8();
        const partitions = r1.array(18, (r2) => {
          const p = {
            partition: r2.u32(),
            leader: r2.u32(),
            leaderTerm: r2.u64(),
            voters: r2.array(4, (r3) => r3.u32()),
          };
          let pinnedLeader = 0;
          let placed = false;
          for (const t of r2.tags()) {
            if (t.tag === m.TAG_PINNED_LEADER) {
              const v = new Reader(t.value);
              pinnedLeader = v.u32();
              v.finish();
            } else if (t.tag === m.TAG_PLACED) {
              placed = true;
            }
          }
          return { ...p, pinnedLeader, placed };
        });
        let exchange: m.ExchangeMetadata | null = null;
        if (r1.bool()) {
          exchange = {
            exchangeType: r1.u8(),
            bindings: r1.array(13, (r2) => {
              const b = {
                queueId: r2.u64(),
                bindingKey: r2.string(),
                headerMatch: r2.array(5, m.getHeaderMatch),
                matchAll: r2.bool(),
              };
              r2.tags();
              return b;
            }),
          };
        }
        r1.tags();
        return { error, name, tenant, resourceId, kind, partitions, exchange };
      });
      r.tags();
      return { type: "Metadata", brokers, resources };
    }
    case ApiKey.FIND_COORDINATOR: {
      const error = r.u16();
      const nodeId = r.u32();
      const host = r.string();
      const port = r.u16();
      const errorMsg = r.optString();
      const voters: number[] = [];
      for (const t of r.tags()) {
        if (t.tag !== TAG_VOTERS) {
          continue; // from a newer version: skipped
        }
        const vr = new Reader(t.value);
        const n = vr.u32();
        // Each id takes four bytes, so a count beyond what is left is a lie.
        if (n > Math.floor(vr.remaining / 4)) {
          throw DecodeError.malformed("voter count exceeds the field");
        }
        for (let k = 0; k < n; k++) {
          voters.push(vr.u32());
        }
        vr.finish();
      }
      // Left out when empty, as an answer made without them has it.
      const x: FindCoordinatorResponse = {
        type: "FindCoordinator",
        error,
        nodeId,
        host,
        port,
        errorMsg,
        ...(voters.length > 0 ? { voters } : {}),
      };
      return x;
    }
    case ApiKey.INIT_PRODUCER:
      return {
        type: "InitProducer",
        error: r.u16(),
        producerId: r.u64(),
        producerEpoch: r.u16(),
        leaderHint: m.getHint(r),
      };
    case ApiKey.ADD_PARTITIONS_TO_TXN: {
      const resources = m.getTxnResults(r);
      r.tags();
      return { type: "AddPartitionsToTxn", resources };
    }
    case ApiKey.END_TXN: {
      const x: EndTxnResponse = { type: "EndTxn", error: r.u16(), producerId: r.u64(), producerEpoch: r.u16() };
      r.tags();
      return x;
    }
    case ApiKey.SUBSCRIBE: {
      const error = r.u16();
      const subscriptionId = r.u32();
      let leaderHint: m.LeaderHint | null = null;
      let standby = false;
      let consumerId = 0n;
      for (const t of r.tags()) {
        const vr = new Reader(t.value);
        if (t.tag === m.TAG_LEADER_HINT) {
          leaderHint = { leader: vr.u32(), term: vr.u64() };
        } else if (t.tag === m.TAG_STANDBY) {
          standby = vr.u8() !== 0;
        } else if (t.tag === m.TAG_CONSUMER) {
          consumerId = vr.u64();
        } else {
          continue; // from a newer version: skipped
        }
        vr.finish();
      }
      return { type: "Subscribe", error, subscriptionId, leaderHint, standby, consumerId };
    }
    case ApiKey.ACK:
    case ApiKey.NACK:
    case ApiKey.UNSUBSCRIBE:
    case ApiKey.BIND:
    case ApiKey.UNBIND:
    case ApiKey.WRITE_SHARE_STATE: // between nodes
    case 44: // DeadLetter, between nodes: answered like an outcome
      return { type: "Outcome", error: r.u16(), leaderHint: m.getHint(r) };
    case ApiKey.CREATE_STREAM:
    case ApiKey.CREATE_QUEUE:
    case ApiKey.DECLARE_EXCHANGE:
      return {
        type: "Create",
        error: r.u16(),
        resourceId: r.u64(),
        errorMsg: r.optString(),
        leaderHint: m.getHint(r),
      };
    case ApiKey.DELETE_RESOURCE:
    case ApiKey.ALTER_CONFIGS:
    case ApiKey.ALTER_USER:
    case ApiKey.CREATE_TENANT:
    case ApiKey.DELETE_TENANT:
    case ApiKey.ALTER_ROLE_BINDINGS:
    case ApiKey.ADD_NODE:
    case ApiKey.REMOVE_NODE:
    case ApiKey.SETTLE_VOTERS:
    case ApiKey.MOVE_LEADER:
    case ApiKey.REASSIGN_PARTITION:
    case ApiKey.REVOKE_SESSIONS:
    case ApiKey.REVOKE_CERTIFICATE:
    case ApiKey.RECORD_CERTIFICATES:
    case ApiKey.REQUEST_CERTIFICATE:
    case ApiKey.RECORD_CERTIFICATE:
    case ApiKey.CREATE_PARTITIONS:
    case ApiKey.ALTER_UPGRADE:
    case ApiKey.REVOKE_TOKEN:
    case ApiKey.ALTER_QUOTA:
    case ApiKey.ALTER_RATE:
    case ApiKey.ALTER_CONNECTION_LIMIT:
    case ApiKey.CREATE_ACLS:
    case ApiKey.ALTER_GROUP_CONFIGS:
      return { type: "Admin", error: r.u16(), errorMsg: r.optString(), leaderHint: m.getHint(r) };
    case ApiKey.DESCRIBE_NODES: {
      const error = r.u16();
      const leaderHint = m.getHint(r);
      const nodes = r.array(30, (r1) => ({
        nodeId: r1.u64(),
        peer: r1.string(),
        client: r1.string(),
        state: r1.u8(),
        replicas: r1.u32(),
        moving: r1.u32(),
      }));
      return { type: "DescribeNodes", error, leaderHint, nodes };
    }
    case ApiKey.DESCRIBE_CONFIGS: {
      const error = r.u16();
      const leaderHint = m.getHint(r);
      const resources = r.array(11, (r1) => ({
        resourceId: r1.u64(),
        error: r1.u16(),
        configs: r1.array(5, (r2) => ({ key: r2.string(), value: r2.string(), source: r2.u8() })),
      }));
      return { type: "DescribeConfigs", error, leaderHint, resources };
    }
    case ApiKey.DESCRIBE_METRICS:
      return readMetrics(r);
    case ApiKey.SASL_HANDSHAKE:
      return { type: "SaslHandshake", error: r.u16(), mechanisms: r.array(2, (r1) => r1.string()) };
    case ApiKey.SASL_AUTHENTICATE:
      return {
        type: "SaslAuthenticate",
        error: r.u16(),
        errorMsg: r.optString(),
        authBytes: r.bytes(),
        sessionLifetimeMs: r.u64(),
      };
    case ApiKey.DESCRIBE_USERS: {
      const error = r.u16();
      const leaderHint = m.getHint(r);
      const users = r.array(9, (r1) => ({
        name: r1.string(),
        mechanism: r1.string(),
        iterations: r1.u32(),
        source: r1.u8(),
      }));
      return { type: "DescribeUsers", error, leaderHint, users };
    }
    case ApiKey.DESCRIBE_CERTIFICATE_REQUESTS: {
      const error = r.u16();
      const leaderHint = m.getHint(r);
      const nowMs = r.u64();
      // 4 + 2 + 4 + 2 + 2 * 8 + 1 + 4 + 8 bytes at least.
      const requests = r.array(41, (r1) => ({
        id: r1.bytes(),
        principal: r1.string(),
        csr: r1.bytes(),
        requestedBy: r1.string(),
        requestedAtMs: r1.u64(),
        expiresAtMs: r1.u64(),
        state: r1.u8(),
        certificate: r1.bytes(),
        signedAtMs: r1.u64(),
      }));
      return { type: "DescribeCertificateRequests", error, leaderHint, nowMs, requests };
    }
    case ApiKey.RENEW_CERTIFICATE: {
      const error = r.u16();
      const errorMsg = r.optString();
      // A certificate is at least its length prefix.
      const chain = r.array(4, (r1) => r1.bytes());
      const notAfterMs = r.u64();
      return { type: "RenewCertificate", error, errorMsg, chain, notAfterMs, leaderHint: m.getHint(r) };
    }
    case ApiKey.DESCRIBE_UPGRADE: {
      const error = r.u16();
      const clusterVersion = r.u8() === 0 ? null : r.u32();
      const held = r.u8() !== 0;
      const turn = r.u8() === 0 ? null : { nodeId: r.u64(), sinceMs: r.u64() };
      // At least: id, release, two u32 (the bound the Rust codec uses).
      const nodes = r.array(17, (r1) => ({ nodeId: r1.u64(), release: r1.string(), oldest: r1.u32(), newest: r1.u32() }));
      return { type: "DescribeUpgrade", error, leaderHint: m.getHint(r), clusterVersion, held, turn, nodes };
    }
    case ApiKey.CREATE_TOKEN: {
      const error = r.u16();
      const errorMsg = r.optString();
      const id = r.u64();
      const expiresAtMs = r.u64();
      return { type: "CreateToken", error, errorMsg, id, expiresAtMs, leaderHint: m.getHint(r) };
    }
    case ApiKey.DESCRIBE_TOKENS: {
      const error = r.u16();
      // id, name, owner, two times, created by, no tags.
      const tokens = r.array(8 + 2 + 2 + 8 + 8 + 2 + 1, (r1) => {
        const t = {
          id: r1.u64(),
          name: r1.string(),
          owner: r1.string(),
          createdAtMs: r1.u64(),
          expiresAtMs: r1.u64(),
          createdBy: r1.string(),
        };
        r1.tags();
        return t;
      });
      return { type: "DescribeTokens", error, leaderHint: m.getHint(r), tokens };
    }
    case ApiKey.DESCRIBE_LIMITS: {
      const error = r.u16();
      // tenant, subject, in?, out?, flag, no tags.
      const rates = r.array(2 + 1 + 1 + 1 + 1 + 1, (r1) => {
        const tenant = r1.string();
        const subject = m.getOptSubject(r1);
        const inBps = getOptU64(r1);
        const e = { tenant, subject, inBps, outBps: getOptU64(r1), setByClusterAdmin: r1.u8() !== 0 };
        r1.tags();
        return e;
      });
      // subject, max, no tags.
      const connectionLimits = r.array(1 + 4 + 1, (r1) => {
        const subject = m.getOptSubject(r1);
        const e = { subject, max: r1.u32() };
        r1.tags();
        return e;
      });
      return { type: "DescribeLimits", error, leaderHint: m.getHint(r), rates, connectionLimits };
    }
    case ApiKey.DELETE_GROUPS: {
      const results = r.array(5, (r1) => {
        const g = { groupId: r1.string(), error: r1.u16() };
        r1.tags();
        return g;
      });
      r.tags();
      return { type: "DeleteGroups", results };
    }
    case ApiKey.DELETE_OFFSETS: {
      const error = r.u16();
      const resources = m.getTxnResults(r);
      r.tags();
      return { type: "DeleteOffsets", error, resources };
    }
    case ApiKey.DESCRIBE_ACLS: {
      const error = r.u16();
      const errorMsg = r.optString();
      const acls = m.getAcls(r);
      return { type: "DescribeAcls", error, errorMsg, leaderHint: m.getHint(r), acls };
    }
    case ApiKey.DELETE_ACLS: {
      const error = r.u16();
      const errorMsg = r.optString();
      const results = r.array(1, m.getAcls);
      return { type: "DeleteAcls", error, errorMsg, leaderHint: m.getHint(r), results };
    }
    case ApiKey.DELETE_RECORDS: {
      const resources = r.array(10, (r1) => {
        const resourceId = r1.u64();
        const partitions = r1.array(15, (r2) => ({
          partition: r2.u32(),
          error: r2.u16(),
          lowWatermark: r2.u64(),
          leaderHint: m.getHint(r2),
        }));
        r1.tags();
        return { resourceId, partitions };
      });
      r.tags();
      return { type: "DeleteRecords", resources };
    }
    case ApiKey.DESCRIBE_GROUP_CONFIGS: {
      const error = r.u16();
      const errorMsg = r.optString();
      // group, error, an empty array of configs, no tags
      const groups = r.array(2 + 2 + 1 + 1, (r1) => {
        const group = r1.string();
        const groupError = r1.u16();
        // key, a null value, source, no tags
        const configs = r1.array(2 + 2 + 1 + 1, (r2) => {
          const c = { key: r2.string(), value: r2.optString(), source: r2.u8() };
          r2.tags();
          return c;
        });
        r1.tags();
        return { group, error: groupError, configs };
      });
      return { type: "DescribeGroupConfigs", error, errorMsg, leaderHint: m.getHint(r), groups };
    }
    case ApiKey.READ_SHARE_STATE: {
      const error = r.u16();
      const found = r.bool();
      const leaderEpoch = r.i32();
      const stateEpoch = r.i32();
      const write = r.u64();
      const startOffset = r.i64();
      const batches = m.getShareBatches(r);
      const leaderHint = m.getHint(r);
      return { type: "ReadShareState", error, leaderHint, found, leaderEpoch, stateEpoch, write, startOffset, batches };
    }
    case ApiKey.DESCRIBE_AUDIT: {
      const error = r.u16();
      // Three u64, nine strings, two absent strings, the outcome, the count, an absent index, two byte strings, no tags.
      const records = r.array(8 * 3 + 2 * 9 + 2 + 3 + 2 + 4 + 1 + 8 + 1, (r1) => {
        const offset = r1.u64();
        const timeMs = r1.u64();
        const node = r1.u64();
        const kind = r1.string();
        const principal = r1.string();
        const mechanism = r1.optString();
        const group = r1.optString();
        const tenant = r1.string();
        const action = r1.string();
        const resource = r1.string();
        const before = r1.string();
        const after = r1.string();
        const some = r1.u8() !== 0;
        const code = r1.u16();
        const peer = r1.string();
        const count = r1.u32();
        const metaIndex = getOptU64(r1);
        const prevHash = r1.bytes();
        const e: m.AuditRecord = {
          offset,
          timeMs,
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
          outcome: some ? code : null,
          peer,
          count,
          metaIndex,
          prevHash,
          hash: r1.bytes(),
        };
        r1.tags();
        return e;
      });
      const next = r.u64();
      return { type: "DescribeAudit", error, leaderHint: m.getHint(r), records, next };
    }
    case ApiKey.DESCRIBE_QUOTAS: {
      const error = r.u16();
      const countedAtMs = getOptU64(r);
      // tenant, prefix, bytes?, two flags, used?, no tags.
      const quotas = r.array(2 + 2 + 1 + 1 + 1 + 1 + 1, (r1) => {
        const q = {
          tenant: r1.string(),
          prefix: r1.string(),
          bytes: getOptU64(r1),
          setByClusterAdmin: r1.u8() !== 0,
          full: r1.u8() !== 0,
          usedBytes: getOptU64(r1),
        };
        r1.tags();
        return q;
      });
      return { type: "DescribeQuotas", error, leaderHint: m.getHint(r), countedAtMs, quotas };
    }
    case ApiKey.DESCRIBE_SESSIONS: {
      const error = r.u16();
      const nodeId = r.u32();
      const nowMs = r.u64();
      // kind, name, no groups, mechanism, peer, three u64, no tags.
      const sessions = r.array(1 + 2 + 1 + 1 + 2 + 3 * 8 + 1, (r1) => {
        const s = {
          principalKind: r1.u8(),
          name: r1.string(),
          groups: r1.array(2, (r2) => r2.string()),
          mechanism: r1.u8(),
          peer: r1.string(),
          connectedMs: r1.u64(),
          credentialMs: r1.u64(),
          expiresMs: r1.u64(),
        };
        let tokenId: bigint | undefined;
        for (const t of r1.tags()) {
          if (t.tag === m.TAG_SESSION_TOKEN_ID) {
            const vr = new Reader(t.value);
            tokenId = vr.u64();
            vr.finish();
          } // any other tag is from a newer version: skipped
        }
        return tokenId === undefined ? s : { ...s, tokenId };
      });
      r.tags();
      return { type: "DescribeSessions", error, nodeId, nowMs, sessions };
    }
    case ApiKey.DESCRIBE_CERTIFICATES: {
      const error = r.u16();
      const leaderHint = m.getHint(r);
      const nowMs = r.u64();
      // 4 + 4 + 2 + 4 * 8 + 1 + 2 + 8 bytes at least.
      const certificates = r.array(53, (r1) => ({
        issuer: r1.bytes(),
        serial: r1.bytes(),
        principal: r1.string(),
        notBeforeMs: r1.u64(),
        notAfterMs: r1.u64(),
        firstSeenMs: r1.u64(),
        lastSeenMs: r1.u64(),
        state: r1.u8(),
        reason: r1.string(),
        revokedAtMs: r1.u64(),
      }));
      return { type: "DescribeCertificates", error, leaderHint, nowMs, certificates };
    }
    case ApiKey.DESCRIBE_TENANTS: {
      const error = r.u16();
      const leaderHint = m.getHint(r);
      const tenants = r.array(7, (r1) => ({ name: r1.string(), source: r1.u8(), resources: r1.u32() }));
      return { type: "DescribeTenants", error, leaderHint, tenants };
    }
    case ApiKey.DESCRIBE_ROLE_BINDINGS: {
      const error = r.u16();
      const leaderHint = m.getHint(r);
      const bindings = r.array(m.BINDING_MIN + 1, (r1) => ({ binding: m.getRoleBinding(r1), source: r1.u8() }));
      return { type: "DescribeRoleBindings", error, leaderHint, bindings };
    }
    case ApiKey.WHO_AM_I:
      return {
        type: "WhoAmI",
        kind: r.u8(),
        name: r.string(),
        groups: r.array(2, (r1) => r1.string()),
        bindings: r.array(m.BINDING_MIN, m.getRoleBinding),
      };
    case ApiKey.GROUP_HEARTBEAT: {
      const x: GroupHeartbeatResponse = {
        type: "GroupHeartbeat",
        throttleMs: r.u32(),
        error: r.u16(),
        memberId: r.string(),
        memberEpoch: r.i32(),
        heartbeatIntervalMs: r.u32(),
        assignment: m.getOptResources(r),
      };
      r.tags();
      return x;
    }
    case ApiKey.COMMIT_OFFSETS:
    case ApiKey.ADD_OFFSETS_TO_TXN: {
      const resources = m.getTxnResults(r);
      r.tags();
      return { type: "CommitOffsets", resources };
    }
    case ApiKey.OFFSET_FETCH: {
      const resources = r.array(10, (r1) => {
        const resourceId = r1.u64();
        const partitions = r1.array(25, (r2) => {
          const p = {
            partition: r2.u32(),
            error: r2.u16(),
            offset: r2.u64(),
            leaderTerm: r2.u64(),
            metadata: r2.optString(),
          };
          r2.tags();
          return p;
        });
        r1.tags();
        return { resourceId, partitions };
      });
      r.tags();
      return { type: "OffsetFetch", resources };
    }
    case ApiKey.PRODUCE: {
      const throttleMs = r.u32();
      const resources = r.array(10, (r1) => {
        const resourceId = r1.u64();
        const partitions = r1.array(25, (r2) => ({
          partition: r2.u32(),
          error: r2.u16(),
          baseOffset: r2.u64(),
          appendTs: r2.i64(),
          errorMsg: r2.optString(),
          leaderHint: m.getHint(r2),
        }));
        r1.tags();
        return { resourceId, partitions };
      });
      r.tags();
      return { type: "Produce", throttleMs, resources };
    }
    case ApiKey.FETCH: {
      const throttleMs = r.u32();
      const resources = r.array(10, (r1) => {
        const resourceId = r1.u64();
        const partitions = r1.array(36, (r2) => {
          const partition = r2.u32();
          const error = r2.u16();
          const highWatermark = r2.u64();
          const lastStableOffset = r2.u64();
          const logStartOffset = r2.u64();
          const abortedTxns = r2.array(16, (r3) => ({ producerId: r3.u64(), firstOffset: r3.u64() }));
          const records = r2.bytes();
          let leaderHint: m.LeaderHint | null = null;
          let preferredReplica: number | undefined;
          for (const t of r2.tags()) {
            if (t.tag === m.TAG_LEADER_HINT) {
              leaderHint = m.hintFromBytes(t.value);
            } else if (t.tag === TAG_PREFERRED_REPLICA) {
              const vr = new Reader(t.value);
              preferredReplica = vr.u32();
              vr.finish();
            }
          }
          // Left out when not set, as an answer made without it has it.
          return {
            partition,
            error,
            highWatermark,
            lastStableOffset,
            logStartOffset,
            abortedTxns,
            records,
            leaderHint,
            ...(preferredReplica !== undefined ? { preferredReplica } : {}),
          };
        });
        r1.tags();
        return { resourceId, partitions };
      });
      r.tags();
      return { type: "Fetch", throttleMs, resources };
    }
    case ApiKey.LIST_OFFSETS: {
      const resources = r.array(10, (r1) => {
        const resourceId = r1.u64();
        const partitions = r1.array(23, (r2) => ({
          partition: r2.u32(),
          error: r2.u16(),
          offset: r2.u64(),
          timestamp: r2.i64(),
          leaderHint: m.getHint(r2),
        }));
        r1.tags();
        return { resourceId, partitions };
      });
      r.tags();
      return { type: "ListOffsets", resources };
    }
    case ApiKey.PURGE_QUEUE:
    case ApiKey.REQUEUE:
      return {
        type: "QueueAction",
        error: r.u16(),
        errorMsg: r.optString(),
        count: r.u64(),
        upTo: r.u64(),
        more: r.bool(),
        leaderHint: m.getHint(r),
      };
    case ApiKey.PUBLISH: {
      const throttleMs = r.u32();
      const entries = r.array(4, (r1) => {
        const error = r1.u16();
        const routed = r1.array(20, (r2) => ({
          queueId: r2.u64(),
          name: r2.string(),
          error: r2.u16(),
          baseOffset: r2.u64(),
        }));
        r1.tags();
        return { error, routed };
      });
      r.tags();
      return { type: "Publish", throttleMs, entries };
    }
    default:
      throw DecodeError.malformed("unknown API key");
  }
}

function readMetrics(r: Reader): DescribeMetricsResponse {
  const error = r.u16();
  const nodeId = r.u32();
  const version = r.string();
  const uptimeMs = r.u64();
  const metadataGroup = r.u64();
  const coordinatorGroup = r.u64();
  const connections = r.u64();
  if (BigInt.asUintN(64, connections) > BigInt(U32_MAX)) {
    throw DecodeError.malformed("connections");
  }
  const clientInBytes = r.u64();
  const clientOutBytes = r.u64();
  const peerInBytes = r.u64();
  const peerOutBytes = r.u64();
  const commitLatency = r.array(8, (r1) => r1.u64());
  const cpuPermille = r.bool() ? r.u16() : null;
  const host: m.HostMetrics = {
    cpuPermille,
    memoryBytes: getOptU64(r),
    memoryLimitBytes: getOptU64(r),
    diskFreeBytes: getOptU64(r),
    diskTotalBytes: getOptU64(r),
  };
  const partitions = r.array(8 + 8 + 4 + 1 + 9 * 8 + 1, (r1) => {
    const group = r1.u64();
    const resourceId = r1.u64();
    const partition = r1.u32();
    const leader = r1.bool();
    const v: bigint[] = [];
    for (let i = 0; i < 9; i++) {
      v.push(r1.u64());
    }
    const replicas = r1.array(12, (r2) => ({ nodeId: r2.u32(), logEnd: r2.u64() }));
    const [term, highWatermark, lastStable, logStart, logEnd, sizeBytes, produceBytes, produceRecords, fetchBytes] =
      v as [bigint, bigint, bigint, bigint, bigint, bigint, bigint, bigint, bigint];
    return {
      group,
      resourceId,
      partition,
      leader,
      term,
      highWatermark,
      lastStable,
      logStart,
      logEnd,
      sizeBytes,
      produceBytes,
      produceRecords,
      fetchBytes,
      replicas,
      oldestTimestampMs: null as bigint | null,
      openTransactions: 0,
    };
  });
  const queues = r.array(6 * 8 + 1, (r1) => {
    const resourceId = r1.u64();
    const ready = r1.u64();
    const inFlight = r1.u64();
    const inOpenTxns = r1.u64();
    const delivered = r1.u64();
    const acked = r1.u64();
    const consumers = r1.array(4 + 2 + 4 + 4, (r2) => ({
      subscriptionId: r2.u32(),
      peer: r2.string(),
      inFlight: r2.u32(),
      credit: r2.u32(),
      state: "shared" as m.ConsumerState,
      inFlightBytes: 0n,
    }));
    return {
      resourceId,
      ready,
      inFlight,
      inOpenTxns,
      delivered,
      acked,
      consumers,
      readyByLevel: [] as bigint[],
      readyLevelUnread: 0n,
    };
  });
  const groups = r.array(2 + 2 + 4 + 1 + 1, (r1) => {
    const groupId = r1.string();
    const tenant = r1.string();
    const epoch = r1.i32();
    const members = r1.array(2 + 1, (r2) => ({ memberId: r2.string(), owned: m.getTxnResources(r2) }));
    const offsets = r1.array(8 + 4 + 8, (r2) => ({ resourceId: r2.u64(), partition: r2.u32(), offset: r2.u64() }));
    return { groupId, tenant, epoch, members, offsets };
  });
  let withDetails: m.QueueMetrics[] = queues;
  let withPartitions: m.PartitionMetrics[] = partitions;
  let disk: m.DiskMetrics | null = null;
  let shares: m.ShareMetrics[] = [];
  let sharesLeftOut = 0n;
  for (const t of r.tags()) {
    const vr = new Reader(t.value);
    if (t.tag === m.TAG_PARTITION_DETAILS) {
      // group, oldest, open transactions
      const details = vr.array(8 + 8 + 4, (r1) => ({ group: r1.u64(), oldest: r1.i64(), open: r1.u32() }));
      vr.finish();
      withPartitions = withPartitions.map((p) => {
        const d = details.find((x) => x.group === p.group);
        return d === undefined ? p : { ...p, oldestTimestampMs: d.oldest >= 0n ? d.oldest : null, openTransactions: d.open };
      });
      continue;
    }
    if (t.tag === m.TAG_IN_FLIGHT_BYTES) {
      // id and an empty array
      const held = vr.array(8 + 1, (r1) => ({
        resourceId: r1.u64(),
        bytes: r1.array(4 + 8, (r2) => ({ subscriptionId: r2.u32(), inFlightBytes: r2.u64() })),
      }));
      vr.finish();
      withDetails = withDetails.map((q) => {
        const h = held.find((x) => x.resourceId === q.resourceId);
        if (h === undefined) {
          return q;
        }
        const consumers = q.consumers.map((c) => {
          const b = h.bytes.find((x) => x.subscriptionId === c.subscriptionId);
          return b === undefined ? c : { ...c, inFlightBytes: b.inFlightBytes };
        });
        return { ...q, consumers };
      });
      continue;
    }
    if (t.tag === m.TAG_DISK) {
      disk = { freeLimitBytes: vr.u64(), low: vr.bool() };
      vr.finish();
      continue;
    }
    if (t.tag === m.TAG_SHARES) {
      shares = vr.array(m.SHARE_METRICS_MIN, m.getShareMetrics);
      sharesLeftOut = vr.u64();
      vr.finish();
      continue;
    }
    if (t.tag !== m.TAG_QUEUE_DETAILS) {
      continue; // between nodes, or from a newer version: skipped
    }
    // id, an empty array, unread, an empty array
    const details = vr.array(8 + 1 + 8 + 1, (r1) => ({
      resourceId: r1.u64(),
      readyByLevel: r1.array(8, (r2) => r2.u64()),
      readyLevelUnread: r1.u64(),
      states: r1.array(4 + 1, (r2) => ({ subscriptionId: r2.u32(), state: m.consumerStateOf(r2.u8()) })),
    }));
    vr.finish();
    withDetails = withDetails.map((q) => {
      const d = details.find((x) => x.resourceId === q.resourceId);
      if (d === undefined) {
        return q;
      }
      const consumers = q.consumers.map((c) => {
        const s = d.states.find((x) => x.subscriptionId === c.subscriptionId);
        return s === undefined ? c : { ...c, state: s.state };
      });
      return { ...q, consumers, readyByLevel: d.readyByLevel, readyLevelUnread: d.readyLevelUnread };
    });
  }
  return {
    type: "DescribeMetrics",
    error,
    nodeId,
    version,
    uptimeMs,
    metadataGroup,
    coordinatorGroup,
    connections,
    clientInBytes,
    clientOutBytes,
    peerInBytes,
    peerOutBytes,
    commitLatency,
    host,
    partitions: withPartitions,
    queues: withDetails,
    groups,
    disk,
    shares,
    sharesLeftOut,
  };
}
