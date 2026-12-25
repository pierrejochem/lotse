package dev.lotse.proto;

import java.util.List;

/**
 * An error code, a {@code u16}; every partition in a response carries its own. Codes this library does not know
 * are kept as they came and named {@code UNKNOWN}.
 *
 * @param code the code as sent
 */
public record ErrorCode(int code) {
    /** Success. */
    public static final ErrorCode NONE = new ErrorCode(0);
    /** Wrong node; the response carries a {@link LeaderHint} if one is known. */
    public static final ErrorCode NOT_LEADER = new ErrorCode(1);
    /** The client's leader term is outdated: reload metadata. */
    public static final ErrorCode FENCED_LEADER_TERM = new ErrorCode(2);
    /** The id does not exist (any more). */
    public static final ErrorCode UNKNOWN_RESOURCE = new ErrorCode(3);
    /** Offset before the log start or after the leader's log end. */
    public static final ErrorCode OFFSET_OUT_OF_RANGE = new ErrorCode(4);
    /**
     * Fewer voters in sync than the stream's {@code min.insync.replicas} (ADR 0150), or no quorum reachable: nothing
     * was written. Retriable.
     */
    public static final ErrorCode NOT_ENOUGH_REPLICAS = new ErrorCode(5);
    /** No quorum confirmation within the timeout; the batch may or may not have been written. */
    public static final ErrorCode REQUEST_TIMED_OUT = new ErrorCode(6);
    /** Gap in the producer sequence. */
    public static final ErrorCode OUT_OF_ORDER_SEQUENCE = new ErrorCode(7);
    /** A newer producer epoch is active. */
    public static final ErrorCode PRODUCER_FENCED = new ErrorCode(8);
    /** The operation does not fit the transaction's state. */
    public static final ErrorCode INVALID_TXN_STATE = new ErrorCode(9);
    /** The tenant's storage quota is used up. */
    public static final ErrorCode QUOTA_EXCEEDED = new ErrorCode(10);
    /**
     * A voter of the partition has less free disk space than its limit (ADR 0122): nothing was written, retry later.
     */
    public static final ErrorCode STORAGE_FULL = new ErrorCode(11);
    /** CRC or format invalid. */
    public static final ErrorCode CORRUPT_BATCH = new ErrorCode(12);
    /** Access denied. */
    public static final ErrorCode UNAUTHORIZED = new ErrorCode(13);
    /** API version outside the node's range. */
    public static final ErrorCode UNSUPPORTED_VERSION = new ErrorCode(14);
    /** The member's epoch is outdated: join again. */
    public static final ErrorCode FENCED_MEMBER_EPOCH = new ErrorCode(15);
    /** The member is not known: join again. */
    public static final ErrorCode UNKNOWN_MEMBER_ID = new ErrorCode(16);
    /** The frame is larger than the limit; the connection is closed. */
    public static final ErrorCode FRAME_TOO_LARGE = new ErrorCode(17);
    /** No coordinator is configured, or it has no leader right now. */
    public static final ErrorCode COORDINATOR_NOT_AVAILABLE = new ErrorCode(18);
    /** Another change to the same transaction is in progress: retry. */
    public static final ErrorCode CONCURRENT_TRANSACTIONS = new ErrorCode(19);
    /** A newer coordinator has taken over this producer's markers. */
    public static final ErrorCode COORDINATOR_FENCED = new ErrorCode(20);
    /** The request is not valid; retrying it unchanged will not help. */
    public static final ErrorCode INVALID_REQUEST = new ErrorCode(21);
    /** The subscription does not exist (any more) on this connection. */
    public static final ErrorCode UNKNOWN_SUBSCRIPTION = new ErrorCode(22);
    /** The subscription held a message unacknowledged longer than the ack timeout; it has ended. */
    public static final ErrorCode ACK_TIMED_OUT = new ErrorCode(23);
    /** A transaction holds an uncommitted offset for the partition: retry once it ends. */
    public static final ErrorCode UNSTABLE_OFFSET_COMMIT = new ErrorCode(24);
    /** Another change to the same consumer group is in progress: retry. */
    public static final ErrorCode CONCURRENT_GROUP_CHANGE = new ErrorCode(25);
    /** A resource with that name exists already; the answer names its id. */
    public static final ErrorCode RESOURCE_EXISTS = new ErrorCode(26);
    /** The credentials or token were not accepted. The node says no more than that. */
    public static final ErrorCode AUTHENTICATION_FAILED = new ErrorCode(27);
    /** The SASL mechanism is not enabled on this node; the answer lists the ones that are. */
    public static final ErrorCode UNSUPPORTED_SASL_MECHANISM = new ErrorCode(28);
    /** A delete asked for only if the resource is empty, and it is not (ADR 0063). */
    public static final ErrorCode RESOURCE_NOT_EMPTY = new ErrorCode(29);
    /** Another member joined the group with this member's instance id and took its place (ADR 0072). */
    public static final ErrorCode FENCED_INSTANCE_ID = new ErrorCode(30);
    /** A transactional ack names a message the connection does not hold; the transaction must abort (ADR 0075). */
    public static final ErrorCode MESSAGE_NOT_HELD = new ErrorCode(31);
    /** A mandatory published message routes to no queue (ADR 0079). */
    public static final ErrorCode UNROUTABLE = new ErrorCode(32);
    /** A new producer, and the partition holds as many as it admits: retry once an idle one is forgotten (ADR 0110). */
    public static final ErrorCode PRODUCER_LIMIT = new ErrorCode(33);
    /**
     * The queue holds as many messages, or bytes, as its length limit admits and refuses more (ADR 0118); nothing
     * was written.
     */
    public static final ErrorCode QUEUE_FULL = new ErrorCode(34);
    /**
     * The cluster's restart turn is not to be had: another node holds it, turns are paused, a group would lose its
     * quorum, or the node is not one of the cluster (ADR 0127). Not retriable as such; wait and ask again.
     */
    public static final ErrorCode TURN_UNAVAILABLE = new ErrorCode(35);
    /**
     * The principal holds as many connections on the node as its limit allows (ADR 0148): the sign-in is refused and
     * the connection closes. Retriable once one of its connections closes.
     */
    public static final ErrorCode CONNECTION_LIMIT = new ErrorCode(36);
    /**
     * The batch is longer than its resource takes: its {@code max.message.bytes}, or the cluster's batch limit
     * (ADR 0150). Nothing was written; the same batch will not be taken.
     */
    public static final ErrorCode MESSAGE_TOO_LARGE = new ErrorCode(37);
    /**
     * The batch was written and committed, but fewer voters hold it than its stream's {@code min.insync.replicas} asks
     * for, within the produce's timeout (ADR 0150). Retriable: the same batch sent again is a duplicate, answered with
     * its offset once enough voters hold it.
     */
    public static final ErrorCode NOT_ENOUGH_REPLICAS_AFTER_APPEND = new ErrorCode(38);
    /**
     * The group is of another kind and has members: a native group joined by a Kafka consumer, or a Kafka group by a
     * native one (ADR 0154). A group changes kind only once its members are gone.
     */
    public static final ErrorCode INCONSISTENT_GROUP_PROTOCOL = new ErrorCode(39);
    /** The group has members (ADR 0154): a group is deleted only once they are gone. */
    public static final ErrorCode GROUP_NOT_EMPTY = new ErrorCode(40);
    /** No such group: it has neither members nor committed offsets (ADR 0154). */
    public static final ErrorCode GROUP_NOT_FOUND = new ErrorCode(41);
    /** A member of the group subscribes to the partition's stream, so its committed offset stays (ADR 0154). */
    public static final ErrorCode GROUP_SUBSCRIBED_TO_TOPIC = new ErrorCode(42);
    /**
     * A share group's state was written, or claimed, with an older epoch than the one held; nothing changed. Between
     * nodes only: a client never gets it.
     */
    public static final ErrorCode FENCED_STATE_EPOCH = new ErrorCode(43);

    private static final List<String> NAMES = List.of(
            "NONE", "NOT_LEADER", "FENCED_LEADER_TERM", "UNKNOWN_RESOURCE", "OFFSET_OUT_OF_RANGE",
            "NOT_ENOUGH_REPLICAS", "REQUEST_TIMED_OUT", "OUT_OF_ORDER_SEQUENCE", "PRODUCER_FENCED",
            "INVALID_TXN_STATE", "QUOTA_EXCEEDED", "STORAGE_FULL", "CORRUPT_BATCH", "UNAUTHORIZED",
            "UNSUPPORTED_VERSION", "FENCED_MEMBER_EPOCH", "UNKNOWN_MEMBER_ID", "FRAME_TOO_LARGE",
            "COORDINATOR_NOT_AVAILABLE", "CONCURRENT_TRANSACTIONS", "COORDINATOR_FENCED", "INVALID_REQUEST",
            "UNKNOWN_SUBSCRIPTION", "ACK_TIMED_OUT", "UNSTABLE_OFFSET_COMMIT", "CONCURRENT_GROUP_CHANGE",
            "RESOURCE_EXISTS", "AUTHENTICATION_FAILED", "UNSUPPORTED_SASL_MECHANISM",
            "RESOURCE_NOT_EMPTY", "FENCED_INSTANCE_ID", "MESSAGE_NOT_HELD", "UNROUTABLE", "PRODUCER_LIMIT",
            "QUEUE_FULL", "TURN_UNAVAILABLE", "CONNECTION_LIMIT", "MESSAGE_TOO_LARGE",
            "NOT_ENOUGH_REPLICAS_AFTER_APPEND", "INCONSISTENT_GROUP_PROTOCOL", "GROUP_NOT_EMPTY", "GROUP_NOT_FOUND",
            "GROUP_SUBSCRIBED_TO_TOPIC", "FENCED_STATE_EPOCH");

    /** Creates a code. */
    public ErrorCode {
        if (code < 0 || code > 0xFFFF) {
            throw new IllegalArgumentException("not a u16: " + code);
        }
    }

    /** Whether this is {@link #NONE}. */
    public boolean isOk() {
        return code == 0;
    }

    /** The name used in documentation and logs; {@code UNKNOWN} for a code this library does not know. */
    public String codeName() {
        return code < NAMES.size() ? NAMES.get(code) : "UNKNOWN";
    }

    /**
     * Whether the same request may succeed later, after reloading metadata. Retrying a request whose outcome is
     * unknown ({@link #REQUEST_TIMED_OUT}) is only safe where the request is idempotent.
     */
    public boolean retriable() {
        return switch (code) {
            case 1, 2, 5, 6, 11, 18, 19, 24, 25, 33, 36, 38 -> true;
            default -> false;
        };
    }

    @Override
    public String toString() {
        return codeName() + " (" + code + ")";
    }
}
