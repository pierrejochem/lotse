/** API keys of the native protocol. All of them are version 0. */
export const ApiKey = {
  API_VERSIONS: 0,
  METADATA: 1,
  FIND_COORDINATOR: 2,
  PRODUCE: 3,
  FETCH: 4,
  LIST_OFFSETS: 5,
  GROUP_HEARTBEAT: 6,
  COMMIT_OFFSETS: 7,
  OFFSET_FETCH: 8,
  PUBLISH: 9,
  SUBSCRIBE: 10,
  DELIVER: 11,
  CREDIT: 12,
  ACK: 13,
  NACK: 14,
  UNSUBSCRIBE: 15,
  INIT_PRODUCER: 16,
  ADD_PARTITIONS_TO_TXN: 17,
  ADD_OFFSETS_TO_TXN: 19,
  END_TXN: 20,
  CREATE_STREAM: 21,
  CREATE_QUEUE: 22,
  DECLARE_EXCHANGE: 23,
  BIND: 24,
  DELETE_RESOURCE: 25,
  DESCRIBE_CONFIGS: 26,
  ALTER_CONFIGS: 27,
  UNBIND: 28,
  DESCRIBE_METRICS: 29,
  SASL_HANDSHAKE: 30,
  SASL_AUTHENTICATE: 31,
  ALTER_USER: 32,
  DESCRIBE_USERS: 33,
  CREATE_TENANT: 34,
  DELETE_TENANT: 35,
  DESCRIBE_TENANTS: 36,
  ALTER_ROLE_BINDINGS: 37,
  DESCRIBE_ROLE_BINDINGS: 38,
  WHO_AM_I: 39,
  ADD_NODE: 40,
  REMOVE_NODE: 41,
  DESCRIBE_NODES: 42,
  // Between nodes only; a client never sends these, and a node refuses them from a client.
  SETTLE_VOTERS: 43,
  DEAD_LETTER: 44,
  VERIFY_TXN: 45,
  CHECK_EMPTY: 46,
  PURGE_QUEUE: 47,
  REQUEUE: 48,
  MOVE_LEADER: 49,
  REVOKE_SESSIONS: 50,
  CREATE_PARTITIONS: 51,
  REVOKE_CERTIFICATE: 52,
  DESCRIBE_CERTIFICATES: 53,
  RECORD_CERTIFICATES: 54,
  REQUEST_CERTIFICATE: 55,
  DESCRIBE_CERTIFICATE_REQUESTS: 56,
  RECORD_CERTIFICATE: 57,
  REASSIGN_PARTITION: 58,
  /** The open client sessions of the node asked (ADR 0121). */
  DESCRIBE_SESSIONS: 59,
  /** Renews the client certificate the connection was made with (ADR 0123). */
  RENEW_CERTIFICATE: 60,
  /** Changes a rolling upgrade: pauses or resumes restart turns, gives one back, raises the cluster version (ADR 0127). */
  ALTER_UPGRADE: 64,
  /** Where a rolling upgrade stands (cluster admin or viewer, ADR 0127). */
  DESCRIBE_UPGRADE: 65,
  /** Records an access token whose secret the client drew; only its hash is sent (ADR 0133). */
  CREATE_TOKEN: 66,
  /** Lists access tokens, never their secrets (ADR 0133). */
  DESCRIBE_TOKENS: 67,
  /** Revokes an access token: its sessions end on every node (ADR 0133). */
  REVOKE_TOKEN: 68,
  /** Sets or removes a storage limit of a tenant or a name prefix in it (ADR 0147). */
  ALTER_QUOTA: 69,
  /** The storage limits and usage the asker may see, from the metadata leader (ADR 0147). */
  DESCRIBE_QUOTAS: 70,
  /** Sets or removes a byte rate of a tenant, or of a user or group in it, on each node (ADR 0148). */
  ALTER_RATE: 71,
  /** Sets or removes an open-connection limit of a user, a group or every principal, on each node (ADR 0148). */
  ALTER_CONNECTION_LIMIT: 72,
  /** The rates and connection limits the asker may see, from any node (ADR 0148). */
  DESCRIBE_LIMITS: 73,
  /** Audit events from an offset on, filtered, with a cursor; on the audit group's leader (ADR 0149). */
  DESCRIBE_AUDIT: 74,
  /** Deletes consumer groups without members, each with its committed offsets, on the coordinator (ADR 0154). */
  DELETE_GROUPS: 77,
  /** Deletes a group's committed offsets of partitions of streams no member reads (ADR 0154). */
  DELETE_OFFSETS: 78,
  /** Adds Kafka ACLs to a tenant (ADR 0156). */
  CREATE_ACLS: 79,
  /** A tenant's Kafka ACLs that a filter matches (ADR 0156). */
  DESCRIBE_ACLS: 80,
  /** Removes a tenant's Kafka ACLs that any of the filters matches (ADR 0156). */
  DELETE_ACLS: 81,
  /** Moves stream partitions' log starts forward, on each partition's leader (ADR 0161). */
  DELETE_RECORDS: 82,
  /** Sets and removes a group's Kafka group configs, on the metadata leader. */
  ALTER_GROUP_CONFIGS: 83,
  /** The Kafka group configs in force for some groups. */
  DESCRIBE_GROUP_CONFIGS: 84,
  /** Node to node, not for clients: a share group's settled state on a partition, read; here for the vectors only. */
  READ_SHARE_STATE: 85,
  /** Node to node, not for clients: a share group's settled state on a partition, written; here for the vectors only. */
  WRITE_SHARE_STATE: 86,
  WRITE_TXN_MARKERS: 1000,
} as const;

export type ApiKeyValue = number;

/** The client-facing keys, all at version 0. */
export const IMPLEMENTED_KEYS: readonly number[] = [
  ApiKey.API_VERSIONS,
  ApiKey.METADATA,
  ApiKey.FIND_COORDINATOR,
  ApiKey.PRODUCE,
  ApiKey.FETCH,
  ApiKey.LIST_OFFSETS,
  ApiKey.INIT_PRODUCER,
  ApiKey.ADD_PARTITIONS_TO_TXN,
  ApiKey.END_TXN,
  ApiKey.SUBSCRIBE,
  ApiKey.CREDIT,
  ApiKey.ACK,
  ApiKey.NACK,
  ApiKey.UNSUBSCRIBE,
  ApiKey.GROUP_HEARTBEAT,
  ApiKey.COMMIT_OFFSETS,
  ApiKey.OFFSET_FETCH,
  ApiKey.ADD_OFFSETS_TO_TXN,
  ApiKey.CREATE_STREAM,
  ApiKey.CREATE_QUEUE,
  ApiKey.DECLARE_EXCHANGE,
  ApiKey.BIND,
  ApiKey.DELETE_RESOURCE,
  ApiKey.DESCRIBE_CONFIGS,
  ApiKey.ALTER_CONFIGS,
  ApiKey.UNBIND,
  ApiKey.DESCRIBE_METRICS,
  ApiKey.SASL_HANDSHAKE,
  ApiKey.SASL_AUTHENTICATE,
  ApiKey.ALTER_USER,
  ApiKey.DESCRIBE_USERS,
  ApiKey.CREATE_TENANT,
  ApiKey.DELETE_TENANT,
  ApiKey.DESCRIBE_TENANTS,
  ApiKey.ALTER_ROLE_BINDINGS,
  ApiKey.DESCRIBE_ROLE_BINDINGS,
  ApiKey.WHO_AM_I,
  ApiKey.ADD_NODE,
  ApiKey.REMOVE_NODE,
  ApiKey.DESCRIBE_NODES,
  ApiKey.PURGE_QUEUE,
  ApiKey.REQUEUE,
  ApiKey.MOVE_LEADER,
  ApiKey.REVOKE_SESSIONS,
  ApiKey.CREATE_PARTITIONS,
  ApiKey.REVOKE_CERTIFICATE,
  ApiKey.DESCRIBE_CERTIFICATES,
  ApiKey.RECORD_CERTIFICATES,
  ApiKey.REQUEST_CERTIFICATE,
  ApiKey.DESCRIBE_CERTIFICATE_REQUESTS,
  ApiKey.RECORD_CERTIFICATE,
  ApiKey.REASSIGN_PARTITION,
  ApiKey.DESCRIBE_SESSIONS,
  ApiKey.RENEW_CERTIFICATE,
  ApiKey.ALTER_UPGRADE,
  ApiKey.DESCRIBE_UPGRADE,
  ApiKey.CREATE_TOKEN,
  ApiKey.DESCRIBE_TOKENS,
  ApiKey.REVOKE_TOKEN,
  ApiKey.ALTER_QUOTA,
  ApiKey.DESCRIBE_QUOTAS,
  ApiKey.ALTER_RATE,
  ApiKey.ALTER_CONNECTION_LIMIT,
  ApiKey.DESCRIBE_LIMITS,
  ApiKey.DESCRIBE_AUDIT,
  ApiKey.DELETE_GROUPS,
  ApiKey.DELETE_OFFSETS,
  ApiKey.CREATE_ACLS,
  ApiKey.DESCRIBE_ACLS,
  ApiKey.DELETE_ACLS,
  ApiKey.DELETE_RECORDS,
  ApiKey.ALTER_GROUP_CONFIGS,
  ApiKey.DESCRIBE_GROUP_CONFIGS,
  ApiKey.READ_SHARE_STATE,
  ApiKey.WRITE_SHARE_STATE,
  ApiKey.PUBLISH,
];

const IMPLEMENTED = new Set(IMPLEMENTED_KEYS);

/** Whether a client may send this key at this version. */
export function isImplemented(key: number, version: number): boolean {
  return version === 0 && IMPLEMENTED.has(key);
}

/** Header flags. */
export const Flags = { PUSH: 1, ERROR: 2 } as const;

export interface RequestHeader {
  readonly apiKey: number;
  readonly apiVersion: number;
  readonly correlationId: number;
  readonly flags: number;
}

export interface ApiVersionRange {
  readonly apiKey: number;
  readonly min: number;
  readonly max: number;
}
