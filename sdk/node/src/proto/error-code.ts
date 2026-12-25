/** Error codes of the native protocol. A code a client does not know is kept as it came and named `UNKNOWN`. */
export const ErrorCode = {
  NONE: 0,
  NOT_LEADER: 1,
  FENCED_LEADER_TERM: 2,
  UNKNOWN_RESOURCE: 3,
  OFFSET_OUT_OF_RANGE: 4,
  /**
   * Fewer voters in sync than the stream's `min.insync.replicas` (ADR 0150), or no quorum reachable: nothing was
   * written. Retriable.
   */
  NOT_ENOUGH_REPLICAS: 5,
  REQUEST_TIMED_OUT: 6,
  OUT_OF_ORDER_SEQUENCE: 7,
  PRODUCER_FENCED: 8,
  INVALID_TXN_STATE: 9,
  QUOTA_EXCEEDED: 10,
  STORAGE_FULL: 11,
  CORRUPT_BATCH: 12,
  UNAUTHORIZED: 13,
  UNSUPPORTED_VERSION: 14,
  FENCED_MEMBER_EPOCH: 15,
  UNKNOWN_MEMBER_ID: 16,
  FRAME_TOO_LARGE: 17,
  COORDINATOR_NOT_AVAILABLE: 18,
  CONCURRENT_TRANSACTIONS: 19,
  COORDINATOR_FENCED: 20,
  INVALID_REQUEST: 21,
  UNKNOWN_SUBSCRIPTION: 22,
  ACK_TIMED_OUT: 23,
  UNSTABLE_OFFSET_COMMIT: 24,
  CONCURRENT_GROUP_CHANGE: 25,
  RESOURCE_EXISTS: 26,
  AUTHENTICATION_FAILED: 27,
  UNSUPPORTED_SASL_MECHANISM: 28,
  RESOURCE_NOT_EMPTY: 29,
  FENCED_INSTANCE_ID: 30,
  MESSAGE_NOT_HELD: 31,
  UNROUTABLE: 32,
  PRODUCER_LIMIT: 33,
  /** The queue holds as many messages, or bytes, as its length limit admits and refuses more (ADR 0118); nothing was written. */
  QUEUE_FULL: 34,
  /**
   * The cluster's restart turn is not to be had: another node holds it, turns are paused, a group would lose its quorum,
   * or the node is not one of the cluster (ADR 0127). Not retriable as such; wait and ask again.
   */
  TURN_UNAVAILABLE: 35,
  /**
   * The principal holds as many connections on the node as its limit allows (ADR 0148): the sign-in is refused and the
   * connection closes. Retriable once one of its connections closes.
   */
  CONNECTION_LIMIT: 36,
  /**
   * The batch is longer than its resource takes: its `max.message.bytes`, or the cluster's batch limit (ADR 0150).
   * Nothing was written; the same batch will not be taken.
   */
  MESSAGE_TOO_LARGE: 37,
  /**
   * The batch was written and committed, but fewer voters hold it than its stream's `min.insync.replicas` asks for,
   * within the produce's timeout (ADR 0150). Retriable: the same batch sent again is a duplicate, answered with its
   * offset once enough voters hold it.
   */
  NOT_ENOUGH_REPLICAS_AFTER_APPEND: 38,
  /**
   * The group is of another kind and has members: a native group joined by a Kafka consumer, or a Kafka group by a
   * native one (ADR 0154). A group changes kind only once its members are gone.
   */
  INCONSISTENT_GROUP_PROTOCOL: 39,
  /** The group has members (ADR 0154): a group is deleted only once they are gone. */
  GROUP_NOT_EMPTY: 40,
  /** No such group: it has neither members nor committed offsets (ADR 0154). */
  GROUP_NOT_FOUND: 41,
  /** A member of the group subscribes to the partition's stream, so its committed offset stays (ADR 0154). */
  GROUP_SUBSCRIBED_TO_TOPIC: 42,
  /**
   * A share group's state was written, or claimed, with an older epoch than the one held; nothing changed. Between nodes
   * only: a client never gets it.
   */
  FENCED_STATE_EPOCH: 43,
} as const;

/** An error code as it travels: a `u16`. Known codes are the values of `ErrorCode`. */
export type ErrorCodeValue = number;

const NAMES: readonly string[] = Object.keys(ErrorCode);

/** The code's name, or `UNKNOWN` for one this SDK does not list. */
export function errorName(code: ErrorCodeValue): string {
  return NAMES[code] ?? "UNKNOWN";
}

/** Whether the same request may succeed later. `REQUEST_TIMED_OUT` also means the outcome is unknown. */
export function isRetriable(code: ErrorCodeValue): boolean {
  switch (code) {
    case ErrorCode.NOT_LEADER:
    case ErrorCode.FENCED_LEADER_TERM:
    case ErrorCode.NOT_ENOUGH_REPLICAS:
    case ErrorCode.REQUEST_TIMED_OUT:
    case ErrorCode.COORDINATOR_NOT_AVAILABLE:
    case ErrorCode.CONCURRENT_TRANSACTIONS:
    case ErrorCode.UNSTABLE_OFFSET_COMMIT:
    case ErrorCode.CONCURRENT_GROUP_CHANGE:
    case ErrorCode.PRODUCER_LIMIT:
    case ErrorCode.STORAGE_FULL:
    case ErrorCode.CONNECTION_LIMIT:
    case ErrorCode.NOT_ENOUGH_REPLICAS_AFTER_APPEND:
      return true;
    default:
      return false;
  }
}

/** `NOT_LEADER (1)` */
export function describeError(code: ErrorCodeValue): string {
  return `${errorName(code)} (${code})`;
}
