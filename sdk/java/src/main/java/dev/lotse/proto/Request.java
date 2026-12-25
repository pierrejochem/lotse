package dev.lotse.proto;

import dev.lotse.proto.Messages.*;
import dev.lotse.record.ByteString;
import java.util.List;
import java.util.Objects;

/**
 * A request, version 0. Each nested type is one API key; {@link #write} writes the body that follows the
 * request header, {@code read} on the nested type reads it. Use {@link Frames} for whole frames.
 *
 * <p>The node-to-node keys ({@code SettleVoters}, {@code DeadLetter}, {@code WriteTxnMarkers}) have no type here.
 */
public sealed interface Request {
    /** The key of this request. */
    ApiKey apiKey();

    /** Writes the request body, tagged fields included. */
    void write(Writer w);

    /** Asks for the versions and features of the node. The body is an empty block of tagged fields. */
    record ApiVersions() implements Request {
        @Override
        public ApiKey apiKey() {
            return ApiKey.API_VERSIONS;
        }

        @Override
        public void write(Writer w) {
            w.noTags();
        }

        static ApiVersions read(Reader r) {
            r.tags();
            return new ApiVersions();
        }
    }

    /**
     * Asks for nodes and resources.
     *
     * @param names resource names; empty asks for all
     */
    record Metadata(List<String> names) implements Request {
        /** Creates the request. */
        public Metadata {
            names = List.copyOf(names);
        }

        @Override
        public ApiKey apiKey() {
            return ApiKey.METADATA;
        }

        @Override
        public void write(Writer w) {
            w.array(names, Writer::string);
            w.noTags();
        }

        static Metadata read(Reader r) {
            Metadata m = new Metadata(r.array(2, Reader::string));
            r.tags();
            return m;
        }
    }

    /**
     * Asks which node coordinates a group or producer.
     *
     * @param keyType see {@link CoordinatorType}
     * @param key group name or transactional id
     */
    record FindCoordinator(int keyType, String key) implements Request {
        @Override
        public ApiKey apiKey() {
            return ApiKey.FIND_COORDINATOR;
        }

        @Override
        public void write(Writer w) {
            w.u8(keyType).string(key).noTags();
        }

        static FindCoordinator read(Reader r) {
            FindCoordinator x = new FindCoordinator(r.u8(), r.string());
            r.tags();
            return x;
        }
    }

    /**
     * Appends batches to stream partitions.
     *
     * @param txnId the transaction, if the batches belong to one, otherwise {@code null}
     * @param timeoutMs how long to wait for the quorum, a {@code u32}
     * @param resources the batches
     * @param tenant the tenant the transactional id lives in (ADR 0062); written as a tag, left out for {@code default}
     */
    record Produce(String txnId, long timeoutMs, List<ProduceResource> resources, String tenant) implements Request {
        /** Creates the request. */
        public Produce {
            tenant = Messages.tenantOrDefault(tenant);
            resources = List.copyOf(resources);
        }

        /** The request in the default tenant. */
        public Produce(String txnId, long timeoutMs, List<ProduceResource> resources) {
            this(txnId, timeoutMs, resources, Messages.DEFAULT_TENANT);
        }

        @Override
        public ApiKey apiKey() {
            return ApiKey.PRODUCE;
        }

        @Override
        public void write(Writer w) {
            w.optString(txnId).u32(timeoutMs);
            w.array(resources, (w1, res) -> {
                w1.u64(res.resourceId());
                w1.array(res.partitions(), (w2, p) -> {
                    w2.u32(p.partition());
                    w2.bytes(p.batch());
                    w2.noTags();
                });
                w1.noTags();
            });
            Messages.putTenant(w, tenant);
        }

        static Produce read(Reader r) {
            String txnId = r.optString();
            long timeoutMs = r.u32();
            List<ProduceResource> resources = r.array(10, r1 -> {
                long id = r1.u64();
                List<ProducePartition> partitions = r1.array(9, r2 -> {
                    ProducePartition p = new ProducePartition(r2.u32(), r2.bytes());
                    r2.tags();
                    return p;
                });
                r1.tags();
                return new ProduceResource(id, partitions);
            });
            return new Produce(txnId, timeoutMs, resources, Messages.getTenant(r));
        }
    }

    /**
     * Looks up offsets in stream partitions by time, or at either end.
     *
     * @param isolation see {@link Isolation}: what latest means and where a time lookup stops
     * @param resources what to look up
     */
    record ListOffsets(int isolation, List<ListOffsetsResource> resources, boolean allowFollower) implements Request {
        /** Creates the request. */
        public ListOffsets {
            resources = List.copyOf(resources);
        }

        /** A request only the leader answers. */
        public ListOffsets(int isolation, List<ListOffsetsResource> resources) {
            this(isolation, resources, false);
        }

        @Override
        public ApiKey apiKey() {
            return ApiKey.LIST_OFFSETS;
        }

        @Override
        public void write(Writer w) {
            w.u8(isolation);
            w.array(resources, (w1, res) -> {
                w1.u64(res.resourceId());
                w1.array(res.partitions(), (w2, p) -> {
                    w2.u32(p.partition());
                    w2.i64(p.timestamp());
                    w2.noTags();
                });
                w1.noTags();
            });
            if (allowFollower) {
                w.tags(List.of(new Tag(Fetch.TAG_ALLOW_FOLLOWER, ByteString.copyOf(new byte[] {1}))));
            } else {
                w.noTags();
            }
        }

        static ListOffsets read(Reader r) {
            int isolation = r.u8();
            List<ListOffsetsResource> resources = r.array(10, r1 -> {
                long id = r1.u64();
                List<ListOffsetsPartition> partitions = r1.array(13, r2 -> {
                    ListOffsetsPartition p = new ListOffsetsPartition(r2.u32(), r2.i64());
                    r2.tags();
                    return p;
                });
                r1.tags();
                return new ListOffsetsResource(id, partitions);
            });
            boolean allowFollower = false;
            for (Tag t : r.tags()) {
                if (t.tag() == Fetch.TAG_ALLOW_FOLLOWER) {
                    Reader vr = new Reader(t.value().toByteArray());
                    allowFollower = vr.u8() != 0;
                    vr.finish();
                }
            }
            return new ListOffsets(isolation, resources, allowFollower);
        }
    }

    /**
     * Reads batches from stream partitions, waiting up to {@code maxWaitMs} for at least {@code minBytes}.
     *
     * @param maxWaitMs longest wait for {@code minBytes}, a {@code u32}
     * @param minBytes bytes to wait for, a {@code u32}
     * @param maxBytes byte limit for the whole response, a {@code u32}
     * @param isolation see {@link Isolation}
     * @param resources what to read
     * @param allowFollower a follower may answer with the committed data it has instead of {@code NOT_LEADER}
     *     (ADR 0104); tag 0
     * @param zone the zone the client reads from, for a leader that points it at a replica there, or {@code null};
     *     tag 1, written only when set
     */
    record Fetch(long maxWaitMs, long minBytes, long maxBytes, int isolation, List<FetchResource> resources,
            boolean allowFollower, String zone) implements Request {
        /** Fetch's tag: a follower may answer. */
        static final long TAG_ALLOW_FOLLOWER = 0;

        /** Fetch's tag: the client's zone. */
        static final long TAG_ZONE = 1;

        /** Creates the request. */
        public Fetch {
            resources = List.copyOf(resources);
        }

        /** The request without a zone. */
        public Fetch(long maxWaitMs, long minBytes, long maxBytes, int isolation, List<FetchResource> resources,
                boolean allowFollower) {
            this(maxWaitMs, minBytes, maxBytes, isolation, resources, allowFollower, null);
        }

        /** The request for the leader only. */
        public Fetch(long maxWaitMs, long minBytes, long maxBytes, int isolation, List<FetchResource> resources) {
            this(maxWaitMs, minBytes, maxBytes, isolation, resources, false, null);
        }

        @Override
        public ApiKey apiKey() {
            return ApiKey.FETCH;
        }

        @Override
        public void write(Writer w) {
            w.u32(maxWaitMs).u32(minBytes).u32(maxBytes).u8(isolation);
            w.array(resources, (w1, res) -> {
                w1.u64(res.resourceId());
                w1.array(res.partitions(), (w2, p) -> {
                    w2.u32(p.partition());
                    w2.u64(p.fetchOffset());
                    w2.u64(p.leaderTerm());
                    w2.u32(p.maxBytes());
                    w2.noTags();
                });
                w1.noTags();
            });
            // Ascending tag order, only what is set.
            List<Tag> tags = new java.util.ArrayList<>();
            if (allowFollower) {
                tags.add(new Tag(Fetch.TAG_ALLOW_FOLLOWER, ByteString.copyOf(new byte[] {1})));
            }
            if (zone != null) {
                tags.add(Messages.stringTag(Fetch.TAG_ZONE, zone));
            }
            w.tags(tags);
        }

        static Fetch read(Reader r) {
            long maxWait = r.u32();
            long minBytes = r.u32();
            long maxBytes = r.u32();
            int isolation = r.u8();
            List<FetchResource> resources = r.array(10, r1 -> {
                long id = r1.u64();
                List<FetchPartition> partitions = r1.array(25, r2 -> {
                    FetchPartition p = new FetchPartition(r2.u32(), r2.u64(), r2.u64(), r2.u32());
                    r2.tags();
                    return p;
                });
                r1.tags();
                return new FetchResource(id, partitions);
            });
            boolean allowFollower = false;
            String zone = null;
            for (Tag t : r.tags()) {
                Reader vr = new Reader(t.value().toByteArray());
                if (t.tag() == Fetch.TAG_ALLOW_FOLLOWER) {
                    allowFollower = vr.u8() != 0;
                } else if (t.tag() == Fetch.TAG_ZONE) {
                    zone = vr.string();
                } else {
                    continue; // from a newer version: skipped
                }
                vr.finish();
            }
            return new Fetch(maxWait, minBytes, maxBytes, isolation, resources, allowFollower, zone);
        }
    }

    /**
     * Asks the coordinator for a producer id and epoch.
     *
     * @param txnId the transactional id; {@code null} for an idempotent producer
     * @param txnTimeoutMs transaction timeout, a {@code u32}
     * @param tenant the tenant the transactional id lives in (ADR 0062); written as a tag, left out for {@code default}
     */
    record InitProducer(String txnId, long txnTimeoutMs, String tenant) implements Request {
        /** Creates the request. */
        public InitProducer {
            tenant = Messages.tenantOrDefault(tenant);
        }

        /** The request in the default tenant. */
        public InitProducer(String txnId, long txnTimeoutMs) {
            this(txnId, txnTimeoutMs, Messages.DEFAULT_TENANT);
        }

        @Override
        public ApiKey apiKey() {
            return ApiKey.INIT_PRODUCER;
        }

        @Override
        public void write(Writer w) {
            w.optString(txnId).u32(txnTimeoutMs);
            Messages.putTenant(w, tenant);
        }

        static InitProducer read(Reader r) {
            InitProducer x = new InitProducer(r.optString(), r.u32(), Messages.getTenant(r));
            return x;
        }
    }

    /**
     * Adds partitions to the producer's transaction.
     *
     * @param txnId transactional id
     * @param producerId producer id from {@code InitProducer}, a {@code u64}
     * @param producerEpoch its epoch, a {@code u16}
     * @param resources the partitions
     * @param tenant the tenant the transactional id lives in (ADR 0062); written as a tag, left out for {@code default}
     */
    record AddPartitionsToTxn(
            String txnId, long producerId, int producerEpoch, List<TxnResource> resources, String tenant)
            implements Request {
        /** Creates the request. */
        public AddPartitionsToTxn {
            tenant = Messages.tenantOrDefault(tenant);
            resources = List.copyOf(resources);
        }

        /** The request in the default tenant. */
        public AddPartitionsToTxn(String txnId, long producerId, int producerEpoch, List<TxnResource> resources) {
            this(txnId, producerId, producerEpoch, resources, Messages.DEFAULT_TENANT);
        }

        @Override
        public ApiKey apiKey() {
            return ApiKey.ADD_PARTITIONS_TO_TXN;
        }

        @Override
        public void write(Writer w) {
            w.string(txnId).u64(producerId).u16(producerEpoch);
            Messages.putTxnResources(w, resources);
            Messages.putTenant(w, tenant);
        }

        static AddPartitionsToTxn read(Reader r) {
            AddPartitionsToTxn x =
                    new AddPartitionsToTxn(
                            r.string(), r.u64(), r.u16(), Messages.getTxnResources(r), Messages.getTenant(r));
            return x;
        }
    }

    /**
     * Commits or aborts the producer's transaction.
     *
     * @param txnId transactional id
     * @param producerId producer id, a {@code u64}
     * @param producerEpoch its epoch, a {@code u16}
     * @param commit commit ({@code true}) or abort
     * @param tenant the tenant the transactional id lives in (ADR 0062); written as a tag, left out for {@code default}
     */
    record EndTxn(String txnId, long producerId, int producerEpoch, boolean commit, String tenant) implements Request {
        /** Creates the request. */
        public EndTxn {
            tenant = Messages.tenantOrDefault(tenant);
        }

        /** The request in the default tenant. */
        public EndTxn(String txnId, long producerId, int producerEpoch, boolean commit) {
            this(txnId, producerId, producerEpoch, commit, Messages.DEFAULT_TENANT);
        }

        @Override
        public ApiKey apiKey() {
            return ApiKey.END_TXN;
        }

        @Override
        public void write(Writer w) {
            w.string(txnId).u64(producerId).u16(producerEpoch).bool(commit);
            Messages.putTenant(w, tenant);
        }

        static EndTxn read(Reader r) {
            EndTxn x = new EndTxn(r.string(), r.u64(), r.u16(), r.bool(), Messages.getTenant(r));
            return x;
        }
    }

    /**
     * Subscribes to a queue; deliveries follow as pushes on this connection.
     *
     * @param queueId the queue, a {@code u64}
     * @param consumerTag the consumer's name for itself
     * @param creditMsgs initial credit in messages, a {@code u32}
     * @param creditBytes initial credit in bytes, a {@code u32}
     * @param exclusive an exclusive consumer, the only one the queue may have: not built, refused; a single active
     *     consumer is the queue's setting {@code single.active.consumer} (ADR 0076)
     * @param notifyActive asks for a push when the subscription becomes the queue's single active consumer; a tag
     * @param resume the consumer this subscription continues (ADR 0109), 0 for a new one; a tag
     * @param held with {@code resume}: the messages the consumer holds, received and not settled (ADR 0112); the leader
     *     takes back only these and hands its other messages out again at once, since their pushes never reached it;
     *     {@code null} (absent) takes back everything handed to the consumer; a tag
     */
    record Subscribe(
            long queueId,
            String consumerTag,
            long creditMsgs,
            long creditBytes,
            boolean exclusive,
            boolean notifyActive,
            long resume,
            List<Range> held)
            implements Request {
        /** Without asking to hear about becoming active. */
        public Subscribe(long queueId, String consumerTag, long creditMsgs, long creditBytes, boolean exclusive) {
            this(queueId, consumerTag, creditMsgs, creditBytes, exclusive, false, 0, null);
        }

        /** A new consumer: resuming none. */
        public Subscribe(
                long queueId, String consumerTag, long creditMsgs, long creditBytes, boolean exclusive, boolean notifyActive) {
            this(queueId, consumerTag, creditMsgs, creditBytes, exclusive, notifyActive, 0, null);
        }

        /** Resuming without naming what it holds. */
        public Subscribe(
                long queueId,
                String consumerTag,
                long creditMsgs,
                long creditBytes,
                boolean exclusive,
                boolean notifyActive,
                long resume) {
            this(queueId, consumerTag, creditMsgs, creditBytes, exclusive, notifyActive, resume, null);
        }

        public Subscribe {
            held = held == null ? null : List.copyOf(held);
        }

        @Override
        public ApiKey apiKey() {
            return ApiKey.SUBSCRIBE;
        }

        @Override
        public void write(Writer w) {
            w.u64(queueId).string(consumerTag).u32(creditMsgs).u32(creditBytes).bool(exclusive);
            List<Tag> tags = new java.util.ArrayList<>();
            if (notifyActive) {
                tags.add(new Tag(Messages.TAG_NOTIFY_ACTIVE, ByteString.copyOf(new byte[] {1})));
            }
            if (resume != 0) {
                Writer v = new Writer();
                v.u64(resume);
                tags.add(new Tag(Messages.TAG_RESUME, ByteString.copyOf(v.toByteArray())));
            }
            if (held != null) {
                Writer v = new Writer();
                Messages.putRanges(v, held);
                tags.add(new Tag(Messages.TAG_HELD, ByteString.copyOf(v.toByteArray())));
            }
            if (tags.isEmpty()) {
                w.noTags();
            } else {
                w.tags(tags);
            }
        }

        static Subscribe read(Reader r) {
            long queueId = r.u64();
            String tag = r.string();
            long msgs = r.u32();
            long bytes = r.u32();
            boolean exclusive = r.bool();
            boolean notify = false;
            long resume = 0;
            List<Range> held = null;
            for (Tag t : r.tags()) {
                Reader vr = new Reader(t.value().toByteArray());
                if (t.tag() == Messages.TAG_NOTIFY_ACTIVE) {
                    notify = vr.u8() != 0;
                } else if (t.tag() == Messages.TAG_RESUME) {
                    resume = vr.u64();
                } else if (t.tag() == Messages.TAG_HELD) {
                    held = Messages.getRanges(vr);
                } else {
                    continue; // from a newer version: skipped
                }
                vr.finish();
            }
            return new Subscribe(queueId, tag, msgs, bytes, exclusive, notify, resume, held);
        }
    }

    /**
     * Adds credit to a subscription. Never answered.
     *
     * @param subscriptionId the subscription, a {@code u32}
     * @param addMsgs messages to add, a {@code u32}
     * @param addBytes bytes to add, a {@code u32}
     */
    record Credit(long subscriptionId, long addMsgs, long addBytes) implements Request {
        @Override
        public ApiKey apiKey() {
            return ApiKey.CREDIT;
        }

        @Override
        public void write(Writer w) {
            w.u32(subscriptionId).u32(addMsgs).u32(addBytes).noTags();
        }

        static Credit read(Reader r) {
            Credit x = new Credit(r.u32(), r.u32(), r.u32());
            r.tags();
            return x;
        }
    }

    /**
     * Acknowledges messages {@code [from, to)} of a queue.
     *
     * <p>With a transactional id (ADR 0075) the ack takes effect with the transaction's commit: it goes on the
     * connection the messages were delivered on, after the queue was added to the transaction, and carries the
     * transaction's producer id and epoch.
     *
     * @param queueId the queue, a {@code u64}
     * @param txnId a transaction, or {@code null} for a plain ack
     * @param ranges offset ranges {@code [from, to)}
     * @param tenant the tenant the transactional id lives in; sent as a tag, absent for {@code default}
     * @param producerId the transaction's producer id, a {@code u64}; sent as a tag with {@code producerEpoch} when
     *     {@code txnId} is set, ignored otherwise
     * @param producerEpoch the transaction's producer epoch, a {@code u16}
     */
    record Ack(long queueId, String txnId, List<Range> ranges, String tenant, long producerId, int producerEpoch)
            implements Request {
        /** Creates the request. */
        public Ack {
            ranges = List.copyOf(ranges);
            tenant = tenant == null ? Messages.DEFAULT_TENANT : tenant;
        }

        /** A plain ack, outside any transaction. */
        public Ack(long queueId, List<Range> ranges) {
            this(queueId, null, ranges, Messages.DEFAULT_TENANT, 0, 0);
        }

        @Override
        public ApiKey apiKey() {
            return ApiKey.ACK;
        }

        @Override
        public void write(Writer w) {
            w.u64(queueId).optString(txnId);
            Messages.putRanges(w, ranges);
            List<Tag> tags = new java.util.ArrayList<>();
            if (!Messages.DEFAULT_TENANT.equals(tenant)) {
                tags.add(Messages.stringTag(Messages.TAG_TENANT, tenant));
            }
            if (txnId != null) {
                Writer v = new Writer();
                v.u64(producerId).u16(producerEpoch);
                tags.add(new Tag(Messages.TAG_PRODUCER, ByteString.copyOf(v.toByteArray())));
            }
            if (tags.isEmpty()) {
                w.noTags();
            } else {
                w.tags(tags);
            }
        }

        static Ack read(Reader r) {
            long queueId = r.u64();
            String txnId = r.optString();
            List<Range> ranges = Messages.getRanges(r);
            String tenant = Messages.DEFAULT_TENANT;
            long producerId = 0;
            int epoch = 0;
            for (Tag t : r.tags()) {
                Reader vr = new Reader(t.value().toByteArray());
                if (t.tag() == Messages.TAG_TENANT) {
                    tenant = vr.string();
                } else if (t.tag() == Messages.TAG_PRODUCER) {
                    producerId = vr.u64();
                    epoch = vr.u16();
                } else {
                    continue; // from a newer version: skipped
                }
                vr.finish();
            }
            return new Ack(queueId, txnId, ranges, tenant, producerId, epoch);
        }
    }

    /**
     * Rejects messages {@code [from, to)}: back to the queue, or discarded.
     *
     * @param queueId the queue, a {@code u64}
     * @param ranges offset ranges {@code [from, to)}
     * @param requeue deliver again ({@code true}) or discard
     * @param delayMs wait before delivering again (ADR 0077), a {@code u32}
     * @param subscriptionId the subscription the messages came on, or {@code -1} for none; a tag (ADR 0106): a requeue
     *     then takes back only what that subscription holds, not what a newer one on the connection received since
     */
    record Nack(long queueId, List<Range> ranges, boolean requeue, long delayMs, long subscriptionId)
            implements Request {
        /** Creates the request. */
        public Nack {
            ranges = List.copyOf(ranges);
        }

        /** Without naming a subscription: every subscription of the connection counts. */
        public Nack(long queueId, List<Range> ranges, boolean requeue, long delayMs) {
            this(queueId, ranges, requeue, delayMs, -1);
        }

        @Override
        public ApiKey apiKey() {
            return ApiKey.NACK;
        }

        @Override
        public void write(Writer w) {
            w.u64(queueId);
            Messages.putRanges(w, ranges);
            w.bool(requeue).u32(delayMs);
            if (subscriptionId >= 0) {
                Writer v = new Writer();
                v.u32(subscriptionId);
                w.tags(List.of(new Tag(Messages.TAG_NACK_SUBSCRIPTION, ByteString.copyOf(v.toByteArray()))));
            } else {
                w.noTags();
            }
        }

        static Nack read(Reader r) {
            long queueId = r.u64();
            List<Range> ranges = Messages.getRanges(r);
            boolean requeue = r.bool();
            long delayMs = r.u32();
            long subscription = -1;
            for (Tag t : r.tags()) {
                if (t.tag() == Messages.TAG_NACK_SUBSCRIPTION) {
                    Reader vr = new Reader(t.value().toByteArray());
                    subscription = vr.u32();
                    vr.finish();
                }
            }
            return new Nack(queueId, ranges, requeue, delayMs, subscription);
        }
    }

    /**
     * Ends a subscription; its messages in flight stay with it until acked or the connection closes.
     *
     * @param subscriptionId the subscription, a {@code u32}
     */
    record Unsubscribe(long subscriptionId) implements Request {
        @Override
        public ApiKey apiKey() {
            return ApiKey.UNSUBSCRIBE;
        }

        @Override
        public void write(Writer w) {
            w.u32(subscriptionId).noTags();
        }

        static Unsubscribe read(Reader r) {
            Unsubscribe x = new Unsubscribe(r.u32());
            r.tags();
            return x;
        }
    }

    /**
     * Joins, stays in or leaves a consumer group, and reconciles the member's partitions.
     *
     * @param groupId the group
     * @param memberId empty to join; the coordinator names the member
     * @param memberEpoch 0 to join, -1 to leave, otherwise the member's current epoch
     * @param rebalanceTimeoutMs how long the member may take to release a revoked partition, a {@code u32}
     * @param subscribed the streams it reads (each a {@code u64}); only when joining or when they change, otherwise {@code null}
     * @param owned the partitions it still owns; only when that changes, otherwise {@code null}
     * @param tenant the tenant the group id lives in (ADR 0062); written as a tag, left out for {@code default}
     * @param instanceId a stable id for the member across restarts (ADR 0072), tag 2; {@code null} for none
     * @param subscribedPattern subscribe to the streams whose whole name matches this regular expression (ADR 0073),
     *     tag 3, sent when joining; {@code null} to subscribe by {@code subscribed}
     */
    record GroupHeartbeat(
            String groupId,
            String memberId,
            int memberEpoch,
            long rebalanceTimeoutMs,
            List<Long> subscribed,
            List<TxnResource> owned,
            String tenant,
            String instanceId,
            String subscribedPattern)
            implements Request {
        /** Creates the request. */
        public GroupHeartbeat {
            tenant = Messages.tenantOrDefault(tenant);
            subscribed = Messages.copy(subscribed);
            owned = Messages.copy(owned);
        }

        /** The request without an instance id. */
        public GroupHeartbeat(
                String groupId,
                String memberId,
                int memberEpoch,
                long rebalanceTimeoutMs,
                List<Long> subscribed,
                List<TxnResource> owned,
                String tenant) {
            this(groupId, memberId, memberEpoch, rebalanceTimeoutMs, subscribed, owned, tenant, null, null);
        }

        /** The request in the default tenant. */
        public GroupHeartbeat(
                String groupId,
                String memberId,
                int memberEpoch,
                long rebalanceTimeoutMs,
                List<Long> subscribed,
                List<TxnResource> owned) {
            this(groupId, memberId, memberEpoch, rebalanceTimeoutMs, subscribed, owned, Messages.DEFAULT_TENANT, null, null);
        }

        @Override
        public ApiKey apiKey() {
            return ApiKey.GROUP_HEARTBEAT;
        }

        @Override
        public void write(Writer w) {
            w.string(groupId).string(memberId).i32(memberEpoch).u32(rebalanceTimeoutMs);
            w.bool(subscribed != null);
            if (subscribed != null) {
                w.array(subscribed, Writer::u64);
            }
            Messages.putOptResources(w, owned);
            List<Tag> tags = new java.util.ArrayList<>();
            if (!Messages.DEFAULT_TENANT.equals(tenant)) {
                tags.add(Messages.stringTag(Messages.TAG_TENANT, tenant));
            }
            if (instanceId != null) {
                tags.add(Messages.stringTag(Messages.TAG_INSTANCE, instanceId));
            }
            if (subscribedPattern != null) {
                tags.add(Messages.stringTag(Messages.TAG_PATTERN, subscribedPattern));
            }
            if (tags.isEmpty()) {
                w.noTags();
            } else {
                w.tags(tags);
            }
        }

        static GroupHeartbeat read(Reader r) {
            String groupId = r.string();
            String memberId = r.string();
            int epoch = r.i32();
            long timeout = r.u32();
            List<Long> subscribed = r.bool() ? r.array(8, Reader::u64) : null;
            List<TxnResource> owned = Messages.getOptResources(r);
            String tenant = Messages.DEFAULT_TENANT;
            String instanceId = null;
            String pattern = null;
            for (Tag t : r.tags()) {
                if (t.tag() == Messages.TAG_TENANT || t.tag() == Messages.TAG_INSTANCE || t.tag() == Messages.TAG_PATTERN) {
                    Reader vr = new Reader(t.value().toByteArray());
                    String v = vr.string();
                    vr.finish();
                    if (t.tag() == Messages.TAG_TENANT) {
                        tenant = v;
                    } else if (t.tag() == Messages.TAG_INSTANCE) {
                        instanceId = v;
                    } else {
                        pattern = v;
                    }
                }
            }
            return new GroupHeartbeat(
                    groupId, memberId, epoch, timeout, subscribed, owned, tenant, instanceId, pattern);
        }
    }

    /**
     * Commits a member's offsets for its group.
     *
     * @param groupId the group
     * @param memberId the member committing
     * @param memberEpoch its epoch
     * @param resources the offsets
     * @param tenant the tenant the group id lives in (ADR 0062); written as a tag, left out for {@code default}
     */
    record CommitOffsets(
            String groupId, String memberId, int memberEpoch, List<OffsetCommitResource> resources, String tenant)
            implements Request {
        /** Creates the request. */
        public CommitOffsets {
            tenant = Messages.tenantOrDefault(tenant);
            resources = List.copyOf(resources);
        }

        /** The request in the default tenant. */
        public CommitOffsets(String groupId, String memberId, int memberEpoch, List<OffsetCommitResource> resources) {
            this(groupId, memberId, memberEpoch, resources, Messages.DEFAULT_TENANT);
        }

        @Override
        public ApiKey apiKey() {
            return ApiKey.COMMIT_OFFSETS;
        }

        @Override
        public void write(Writer w) {
            w.string(groupId).string(memberId).i32(memberEpoch);
            Messages.putCommits(w, resources);
            Messages.putTenant(w, tenant);
        }

        static CommitOffsets read(Reader r) {
            CommitOffsets x =
                    new CommitOffsets(r.string(), r.string(), r.i32(), Messages.getCommits(r), Messages.getTenant(r));
            return x;
        }
    }

    /**
     * Reads a group's committed offsets.
     *
     * @param groupId the group
     * @param requireStable refuse with {@code UNSTABLE_OFFSET_COMMIT} while a transaction holds an uncommitted offset for a partition
     * @param resources the partitions
     * @param tenant the tenant the group id lives in (ADR 0062); written as a tag, left out for {@code default}
     */
    record OffsetFetch(String groupId, boolean requireStable, List<TxnResource> resources, String tenant)
            implements Request {
        /** Creates the request. */
        public OffsetFetch {
            tenant = Messages.tenantOrDefault(tenant);
            resources = List.copyOf(resources);
        }

        /** The request in the default tenant. */
        public OffsetFetch(String groupId, boolean requireStable, List<TxnResource> resources) {
            this(groupId, requireStable, resources, Messages.DEFAULT_TENANT);
        }

        @Override
        public ApiKey apiKey() {
            return ApiKey.OFFSET_FETCH;
        }

        @Override
        public void write(Writer w) {
            w.string(groupId).bool(requireStable);
            Messages.putTxnResources(w, resources);
            Messages.putTenant(w, tenant);
        }

        static OffsetFetch read(Reader r) {
            OffsetFetch x = new OffsetFetch(r.string(), r.bool(), Messages.getTxnResources(r), Messages.getTenant(r));
            return x;
        }
    }

    /**
     * Commits a group's offsets within a transaction: they take effect when it commits and are dropped when it
     * aborts. Answered like {@link CommitOffsets}.
     *
     * @param txnId transactional id
     * @param producerId producer id from {@code InitProducer}, a {@code u64}
     * @param producerEpoch its epoch, a {@code u16}
     * @param groupId the group
     * @param memberId the member whose partitions these are; a member that no longer owns them is fenced
     * @param memberEpoch its epoch
     * @param resources the offsets
     * @param tenant the tenant the transactional id and the group id live in (ADR 0062); written as a tag, left out
     *     for {@code default}
     */
    record AddOffsetsToTxn(
            String txnId,
            long producerId,
            int producerEpoch,
            String groupId,
            String memberId,
            int memberEpoch,
            List<OffsetCommitResource> resources,
            String tenant)
            implements Request {
        /** Creates the request. */
        public AddOffsetsToTxn {
            tenant = Messages.tenantOrDefault(tenant);
            resources = List.copyOf(resources);
        }

        /** The request in the default tenant. */
        public AddOffsetsToTxn(
                String txnId,
                long producerId,
                int producerEpoch,
                String groupId,
                String memberId,
                int memberEpoch,
                List<OffsetCommitResource> resources) {
            this(txnId, producerId, producerEpoch, groupId, memberId, memberEpoch, resources, Messages.DEFAULT_TENANT);
        }

        @Override
        public ApiKey apiKey() {
            return ApiKey.ADD_OFFSETS_TO_TXN;
        }

        @Override
        public void write(Writer w) {
            w.string(txnId).u64(producerId).u16(producerEpoch).string(groupId).string(memberId).i32(memberEpoch);
            Messages.putCommits(w, resources);
            Messages.putTenant(w, tenant);
        }

        static AddOffsetsToTxn read(Reader r) {
            AddOffsetsToTxn x = new AddOffsetsToTxn(
                    r.string(),
                    r.u64(),
                    r.u16(),
                    r.string(),
                    r.string(),
                    r.i32(),
                    Messages.getCommits(r),
                    Messages.getTenant(r));
            return x;
        }
    }

    /**
     * Creates a stream (admin).
     *
     * @param name its name; unique among all resources
     * @param tenant the tenant it belongs to, which must exist
     * @param partitions number of partitions, a {@code u32}
     * @param replication replicas per partition, a {@code u8}
     * @param configs settings
     */
    record CreateStream(String name, String tenant, long partitions, int replication, List<Config> configs)
            implements Request {
        /** Creates the request. */
        public CreateStream {
            configs = List.copyOf(configs);
        }

        @Override
        public ApiKey apiKey() {
            return ApiKey.CREATE_STREAM;
        }

        @Override
        public void write(Writer w) {
            w.string(name).string(tenant).u32(partitions).u8(replication);
            Messages.putConfigs(w, configs);
            w.noTags();
        }

        static CreateStream read(Reader r) {
            CreateStream x = new CreateStream(r.string(), r.string(), r.u32(), r.u8(), Messages.getConfigs(r));
            r.tags();
            return x;
        }
    }

    /**
     * Creates a queue (admin).
     *
     * @param name its name; unique among all resources
     * @param tenant the tenant it belongs to, which must exist
     * @param priorityLevels priority levels, 1 to 10 (only 1 is supported so far), a {@code u8}
     * @param singleActive single active consumer (not supported so far)
     * @param dlq the dead-letter queue, or {@code null}
     * @param replication replicas, a {@code u8}
     * @param configs settings
     */
    record CreateQueue(
            String name,
            String tenant,
            int priorityLevels,
            boolean singleActive,
            String dlq,
            int replication,
            List<Config> configs)
            implements Request {
        /** Creates the request. */
        public CreateQueue {
            configs = List.copyOf(configs);
        }

        @Override
        public ApiKey apiKey() {
            return ApiKey.CREATE_QUEUE;
        }

        @Override
        public void write(Writer w) {
            w.string(name).string(tenant).u8(priorityLevels).bool(singleActive).optString(dlq).u8(replication);
            Messages.putConfigs(w, configs);
            w.noTags();
        }

        static CreateQueue read(Reader r) {
            CreateQueue x = new CreateQueue(
                    r.string(), r.string(), r.u8(), r.bool(), r.optString(), r.u8(), Messages.getConfigs(r));
            r.tags();
            return x;
        }
    }

    /**
     * Declares an exchange (admin).
     *
     * @param name its name; unique among all resources
     * @param tenant the tenant it belongs to, which must exist
     * @param exchangeType see {@link ExchangeType}
     * @param configs settings
     */
    record DeclareExchange(String name, String tenant, int exchangeType, List<Config> configs) implements Request {
        /** Creates the request. */
        public DeclareExchange {
            configs = List.copyOf(configs);
        }

        @Override
        public ApiKey apiKey() {
            return ApiKey.DECLARE_EXCHANGE;
        }

        @Override
        public void write(Writer w) {
            w.string(name).string(tenant).u8(exchangeType);
            Messages.putConfigs(w, configs);
            w.noTags();
        }

        static DeclareExchange read(Reader r) {
            DeclareExchange x = new DeclareExchange(r.string(), r.string(), r.u8(), Messages.getConfigs(r));
            r.tags();
            return x;
        }
    }

    /**
     * Binds a queue to an exchange (admin). Answered with an outcome only.
     *
     * @param exchangeId the exchange, a {@code u64}
     * @param queueId the queue, a {@code u64}
     * @param bindingKey matched against routing keys (direct, topic)
     * @param headerMatch headers to match (headers exchange)
     * @param matchAll all headers must match ({@code true}) or any one
     */
    record Bind(long exchangeId, long queueId, String bindingKey, List<HeaderMatch> headerMatch, boolean matchAll)
            implements Request {
        /** Creates the request. */
        public Bind {
            headerMatch = List.copyOf(headerMatch);
        }

        @Override
        public ApiKey apiKey() {
            return ApiKey.BIND;
        }

        @Override
        public void write(Writer w) {
            Request.writeBinding(w, exchangeId, queueId, bindingKey, headerMatch, matchAll);
        }

        static Bind read(Reader r) {
            Bind x = new Bind(r.u64(), r.u64(), r.string(), Request.readHeaderMatches(r), r.bool());
            r.tags();
            return x;
        }
    }

    /**
     * Removes a binding (admin); the fields are those of {@link Bind}.
     *
     * @param exchangeId the exchange, a {@code u64}
     * @param queueId the queue, a {@code u64}
     * @param bindingKey matched against routing keys (direct, topic)
     * @param headerMatch headers to match (headers exchange)
     * @param matchAll all headers must match ({@code true}) or any one
     */
    record Unbind(long exchangeId, long queueId, String bindingKey, List<HeaderMatch> headerMatch, boolean matchAll)
            implements Request {
        /** Creates the request. */
        public Unbind {
            headerMatch = List.copyOf(headerMatch);
        }

        @Override
        public ApiKey apiKey() {
            return ApiKey.UNBIND;
        }

        @Override
        public void write(Writer w) {
            Request.writeBinding(w, exchangeId, queueId, bindingKey, headerMatch, matchAll);
        }

        static Unbind read(Reader r) {
            Unbind x = new Unbind(r.u64(), r.u64(), r.string(), Request.readHeaderMatches(r), r.bool());
            r.tags();
            return x;
        }
    }

    private static void writeBinding(
            Writer w, long exchangeId, long queueId, String key, List<HeaderMatch> headers, boolean matchAll) {
        w.u64(exchangeId).u64(queueId).string(key);
        w.array(headers, HeaderMatch::write);
        w.bool(matchAll).noTags();
    }

    private static List<HeaderMatch> readHeaderMatches(Reader r) {
        return r.array(5, HeaderMatch::read);
    }

    /**
     * Deletes a stream, queue or exchange created at runtime (admin).
     *
     * @param resourceId the resource, a {@code u64}
     * @param ifEmpty only if it holds nothing: no unsettled message in a queue, no record in a stream (ADR 0063)
     */
    record DeleteResource(long resourceId, boolean ifEmpty) implements Request {
        @Override
        public ApiKey apiKey() {
            return ApiKey.DELETE_RESOURCE;
        }

        @Override
        public void write(Writer w) {
            w.u64(resourceId).bool(ifEmpty).noTags();
        }

        static DeleteResource read(Reader r) {
            DeleteResource x = new DeleteResource(r.u64(), r.bool());
            r.tags();
            return x;
        }
    }

    /**
     * Pins the leader of a partition of a stream or queue created at runtime to one of its voters, or unpins it
     * (cluster admin, ADR 0065). Answered with {@link Response.Admin}.
     *
     * @param resourceId the stream or queue, a {@code u64}
     * @param partition the partition, a {@code u32} (0 for a queue)
     * @param nodeId the node to lead it, a {@code u64}; 0 unpins it
     */
    record MoveLeader(long resourceId, long partition, long nodeId) implements Request {
        @Override
        public ApiKey apiKey() {
            return ApiKey.MOVE_LEADER;
        }

        @Override
        public void write(Writer w) {
            w.u64(resourceId).u32(partition).u64(nodeId).noTags();
        }

        static MoveLeader read(Reader r) {
            MoveLeader x = new MoveLeader(r.u64(), r.u32(), r.u64());
            r.tags();
            return x;
        }
    }

    /**
     * Places a partition of a stream or queue created at runtime on the named nodes (cluster admin, ADR 0115), as
     * Kafka's partition reassignment does; rebalancing then leaves it there and only a drain moves it. No voters
     * release it. Answered with {@link Response.Admin}.
     *
     * @param resourceId the stream or queue, a {@code u64}
     * @param partition the partition, a {@code u32} (0 for a queue)
     * @param voters the nodes to hold it, distinct {@code u64}s; empty to release it
     */
    record ReassignPartition(long resourceId, long partition, List<Long> voters) implements Request {
        /** Copies {@code voters}. */
        public ReassignPartition {
            voters = List.copyOf(voters);
        }

        @Override
        public ApiKey apiKey() {
            return ApiKey.REASSIGN_PARTITION;
        }

        @Override
        public void write(Writer w) {
            w.u64(resourceId).u32(partition).array(voters, Writer::u64).noTags();
        }

        static ReassignPartition read(Reader r) {
            ReassignPartition x = new ReassignPartition(r.u64(), r.u32(), r.array(8, Reader::u64));
            r.tags();
            return x;
        }
    }

    /**
     * Publishes messages through exchanges (ADR 0079): the node that gets it routes each message by the exchange's
     * bindings as it knows them and writes it to every queue it routes to, if the publisher may write each of them.
     * Not atomic across queues.
     *
     * @param txnId a transaction: refused; a transaction publishes by producing to each queue itself
     * @param timeoutMs how long the node may take, a {@code u32}
     * @param entries the messages
     */
    record Publish(String txnId, long timeoutMs, List<Messages.PublishEntry> entries) implements Request {
        /** Creates the request. */
        public Publish {
            entries = List.copyOf(entries);
        }

        @Override
        public ApiKey apiKey() {
            return ApiKey.PUBLISH;
        }

        @Override
        public void write(Writer w) {
            w.optString(txnId).u32(timeoutMs);
            w.array(entries, (w1, e) -> {
                w1.u64(e.exchangeId()).string(e.routingKey()).bool(e.mandatory()).bytes(e.batch());
                w1.noTags();
            });
            w.noTags();
        }

        static Publish read(Reader r) {
            String txnId = r.optString();
            long timeout = r.u32();
            List<Messages.PublishEntry> entries = r.array(15, r1 -> {
                Messages.PublishEntry e = new Messages.PublishEntry(r1.u64(), r1.string(), r1.bool(), r1.bytes());
                r1.tags();
                return e;
            });
            r.tags();
            return new Publish(txnId, timeout, entries);
        }
    }

    /**
     * Raises the partition count of a stream created at runtime (tenant admin, ADR 0074); never lowers it.
     * Answered with {@link Response.Admin}.
     *
     * @param resourceId the stream, a {@code u64}
     * @param count the partition count it is to have, a {@code u32}
     */
    record CreatePartitions(long resourceId, long count) implements Request {
        @Override
        public ApiKey apiKey() {
            return ApiKey.CREATE_PARTITIONS;
        }

        @Override
        public void write(Writer w) {
            w.u64(resourceId).u32(count).noTags();
        }

        static CreatePartitions read(Reader r) {
            CreatePartitions x = new CreatePartitions(r.u64(), r.u32());
            r.tags();
            return x;
        }
    }

    /**
     * Revokes a user's or an IdP group's sessions (cluster admin, ADR 0070): every node ends the sessions that
     * authenticated before {@code beforeMs} and refuses tokens issued before it. Answered with
     * {@link Response.Admin}.
     *
     * @param subjectKind 0 for a user, 1 for a group
     * @param subject the user or group
     * @param beforeMs milliseconds since the Unix epoch, a {@code u64}; 0 for now, by the metadata leader's clock
     */
    record RevokeSessions(int subjectKind, String subject, long beforeMs) implements Request {
        @Override
        public ApiKey apiKey() {
            return ApiKey.REVOKE_SESSIONS;
        }

        @Override
        public void write(Writer w) {
            w.u8(subjectKind).string(subject).u64(beforeMs).noTags();
        }

        static RevokeSessions read(Reader r) {
            RevokeSessions x = new RevokeSessions(r.u8(), r.string(), r.u64());
            r.tags();
            return x;
        }
    }

    /**
     * Adds a certificate to the cluster's revocation list (cluster admin): every node refuses it from then on and
     * ends its connections. Answered with {@link Response.Admin}.
     *
     * @param issuer SHA-256 of the issuer's DER name and authority key identifier (ADR 0096), 32 bytes
     * @param serial the serial number, big-endian, as the certificate has it
     * @param notAfterMs milliseconds since the Unix epoch at which the certificate stops being valid, a
     *     {@code u64}; the entry is dropped after that
     * @param reason why, for the people who read the list later; may be empty
     */
    record RevokeCertificate(ByteString issuer, ByteString serial, long notAfterMs, String reason)
            implements Request {
        @Override
        public ApiKey apiKey() {
            return ApiKey.REVOKE_CERTIFICATE;
        }

        @Override
        public void write(Writer w) {
            w.bytes(issuer).bytes(serial).u64(notAfterMs).string(reason).noTags();
        }

        static RevokeCertificate read(Reader r) {
            RevokeCertificate x = new RevokeCertificate(r.bytes(), r.bytes(), r.u64(), r.string());
            r.tags();
            return x;
        }
    }

    /** Lists the client certificates the cluster has seen or had revoked (cluster admin, ADR 0091). */
    record DescribeCertificates() implements Request {
        @Override
        public ApiKey apiKey() {
            return ApiKey.DESCRIBE_CERTIFICATES;
        }

        @Override
        public void write(Writer w) {
            w.noTags();
        }

        static DescribeCertificates read(Reader r) {
            r.tags();
            return new DescribeCertificates();
        }
    }

    /**
     * {@code DescribeSessions} (59): the open client sessions of the node it is sent to (ADR 0121). Cluster admins and
     * cluster viewers get every session; anyone else the sessions made with their own name.
     */
    record DescribeSessions() implements Request {
        @Override
        public ApiKey apiKey() {
            return ApiKey.DESCRIBE_SESSIONS;
        }

        @Override
        public void write(Writer w) {
            w.noTags();
        }

        static DescribeSessions read(Reader r) {
            r.tags();
            return new DescribeSessions();
        }
    }

    /**
     * {@code AlterUpgrade} (64): changes a rolling upgrade (cluster admin, ADR 0127). Exactly one field is set; the
     * others are {@code null}. Answered with {@link Response.Admin} once committed.
     *
     * @param hold pause restart turns ({@code true}) or resume them ({@code false}); tag 0
     * @param releaseTurn give back the turn this node holds; tag 1
     * @param clusterVersion raise the cluster version to this, {@code major << 16 | minor}, a {@code u32}; tag 2
     */
    record AlterUpgrade(Boolean hold, Long releaseTurn, Long clusterVersion) implements Request {
        static final int TAG_HOLD = 0;
        static final int TAG_RELEASE_TURN = 1;
        static final int TAG_CLUSTER_VERSION = 2;

        @Override
        public ApiKey apiKey() {
            return ApiKey.ALTER_UPGRADE;
        }

        @Override
        public void write(Writer w) {
            List<Tag> tags = new java.util.ArrayList<>();
            if (hold != null) {
                tags.add(new Tag(TAG_HOLD, ByteString.copyOf(new byte[] {(byte) (hold ? 1 : 0)})));
            }
            if (releaseTurn != null) {
                Writer v = new Writer();
                v.u64(releaseTurn);
                tags.add(new Tag(TAG_RELEASE_TURN, ByteString.copyOf(v.toByteArray())));
            }
            if (clusterVersion != null) {
                Writer v = new Writer();
                v.u32(clusterVersion);
                tags.add(new Tag(TAG_CLUSTER_VERSION, ByteString.copyOf(v.toByteArray())));
            }
            if (tags.isEmpty()) {
                w.noTags();
            } else {
                w.tags(tags);
            }
        }

        static AlterUpgrade read(Reader r) {
            Boolean hold = null;
            Long release = null;
            Long version = null;
            for (Tag t : r.tags()) {
                Reader vr = new Reader(t.value().toByteArray());
                if (t.tag() == TAG_HOLD) {
                    hold = vr.u8() != 0;
                } else if (t.tag() == TAG_RELEASE_TURN) {
                    release = vr.u64();
                } else if (t.tag() == TAG_CLUSTER_VERSION) {
                    version = vr.u32();
                } else {
                    continue; // from a newer version: skipped
                }
                vr.finish();
            }
            return new AlterUpgrade(hold, release, version);
        }
    }

    /** {@code DescribeUpgrade} (65): where a rolling upgrade stands (cluster admin or viewer, ADR 0127). */
    record DescribeUpgrade() implements Request {
        @Override
        public ApiKey apiKey() {
            return ApiKey.DESCRIBE_UPGRADE;
        }

        @Override
        public void write(Writer w) {
            w.noTags();
        }

        static DescribeUpgrade read(Reader r) {
            r.tags();
            return new DescribeUpgrade();
        }
    }

    /**
     * {@code CreateToken} (66): records an access token (ADR 0133). The client draws the secret and sends only its
     * SHA-256, so no node ever sees it. Answered with {@link Response.CreateToken}.
     *
     * @param name a label for the owner's own use, 1 to 64 bytes
     * @param owner the user the token acts as; empty for the caller (only a cluster admin names someone else)
     * @param lifetime the lifetime's code, a {@code u8}: 1 is 7 days, 2 is 30, 3 is 90, 4 is 180, 5 is 365
     * @param secretHash SHA-256 of the 32 secret bytes; the node checks that it is 32 bytes, the codec does not
     */
    record CreateToken(String name, String owner, int lifetime, ByteString secretHash) implements Request {
        /** Creates the request. */
        public CreateToken {
            Objects.requireNonNull(name, "name");
            Objects.requireNonNull(owner, "owner");
            Objects.requireNonNull(secretHash, "secretHash");
        }

        @Override
        public ApiKey apiKey() {
            return ApiKey.CREATE_TOKEN;
        }

        @Override
        public void write(Writer w) {
            w.string(name).string(owner).u8(lifetime).bytes(secretHash).noTags();
        }

        static CreateToken read(Reader r) {
            CreateToken x = new CreateToken(r.string(), r.string(), r.u8(), r.bytes());
            r.tags();
            return x;
        }
    }

    /**
     * {@code DescribeTokens} (67): lists access tokens, never their secrets (ADR 0133). A user sees their own; a
     * cluster admin or viewer sees all. Answered with {@link Response.DescribeTokens}.
     *
     * @param owner only this owner's tokens, or {@code null} for all the asker may see
     */
    record DescribeTokens(String owner) implements Request {
        @Override
        public ApiKey apiKey() {
            return ApiKey.DESCRIBE_TOKENS;
        }

        @Override
        public void write(Writer w) {
            w.optString(owner).noTags();
        }

        static DescribeTokens read(Reader r) {
            DescribeTokens x = new DescribeTokens(r.optString());
            r.tags();
            return x;
        }
    }

    /**
     * {@code RevokeToken} (68): ends an access token by id (ADR 0133); every node ends the sessions it opened.
     * Answered with {@link Response.Admin}.
     *
     * @param id the token's id, a {@code u64}
     */
    record RevokeToken(long id) implements Request {
        @Override
        public ApiKey apiKey() {
            return ApiKey.REVOKE_TOKEN;
        }

        @Override
        public void write(Writer w) {
            w.u64(id).noTags();
        }

        static RevokeToken read(Reader r) {
            RevokeToken x = new RevokeToken(r.u64());
            r.tags();
            return x;
        }
    }

    /**
     * {@code AlterQuota} (69): sets or removes a storage limit (ADR 0147). Answered with {@link Response.Admin}.
     *
     * @param tenant the tenant
     * @param prefix a name prefix; empty for the tenant's own limit
     * @param bytes the limit in bytes, every replica counted; {@code null} removes it
     */
    record AlterQuota(String tenant, String prefix, Long bytes) implements Request {
        @Override
        public ApiKey apiKey() {
            return ApiKey.ALTER_QUOTA;
        }

        @Override
        public void write(Writer w) {
            w.string(tenant).string(prefix);
            w.bool(bytes != null);
            if (bytes != null) {
                w.u64(bytes);
            }
            w.noTags();
        }

        static AlterQuota read(Reader r) {
            String tenant = r.string();
            String prefix = r.string();
            Long bytes = r.bool() ? r.u64() : null;
            AlterQuota x = new AlterQuota(tenant, prefix, bytes);
            r.tags();
            return x;
        }
    }

    /**
     * {@code AlterRate} (71): sets or removes a byte rate on each node, both directions at once (ADR 0148).
     * Answered with {@link Response.Admin}.
     *
     * @param tenant the tenant
     * @param subject the user or group; {@code null} for the tenant's own rate
     * @param inBps bytes per second in, or {@code null} for no limit; both {@code null} removes the rate
     * @param outBps bytes per second out, or {@code null} for no limit
     */
    record AlterRate(String tenant, Messages.SubjectRef subject, Long inBps, Long outBps) implements Request {
        @Override
        public ApiKey apiKey() {
            return ApiKey.ALTER_RATE;
        }

        @Override
        public void write(Writer w) {
            w.string(tenant);
            Messages.putOptSubject(w, subject);
            Messages.putOptU64(w, inBps);
            Messages.putOptU64(w, outBps);
            w.noTags();
        }

        static AlterRate read(Reader r) {
            String tenant = r.string();
            Messages.SubjectRef subject = Messages.getOptSubject(r);
            Long inBps = Messages.getOptU64(r);
            AlterRate x = new AlterRate(tenant, subject, inBps, Messages.getOptU64(r));
            r.tags();
            return x;
        }
    }

    /**
     * {@code AlterConnectionLimit} (72): sets or removes an open-connection limit on each node (ADR 0148). Answered
     * with {@link Response.Admin}.
     *
     * @param subject the user or group; {@code null} for the default
     * @param max the limit; {@code null} removes it
     */
    record AlterConnectionLimit(Messages.SubjectRef subject, Long max) implements Request {
        @Override
        public ApiKey apiKey() {
            return ApiKey.ALTER_CONNECTION_LIMIT;
        }

        @Override
        public void write(Writer w) {
            Messages.putOptSubject(w, subject);
            w.bool(max != null).u32(max == null ? 0 : max);
            w.noTags();
        }

        static AlterConnectionLimit read(Reader r) {
            Messages.SubjectRef subject = Messages.getOptSubject(r);
            boolean some = r.bool();
            long max = r.u32();
            AlterConnectionLimit x = new AlterConnectionLimit(subject, some ? max : null);
            r.tags();
            return x;
        }
    }

    /**
     * {@code DescribeLimits} (73): the rates and connection limits the asker may see (ADR 0148). Answered with
     * {@link Response.DescribeLimits}.
     *
     * @param tenant only this tenant's rates, or {@code null} for every tenant the asker may see
     */
    record DescribeLimits(String tenant) implements Request {
        @Override
        public ApiKey apiKey() {
            return ApiKey.DESCRIBE_LIMITS;
        }

        @Override
        public void write(Writer w) {
            w.optString(tenant).noTags();
        }

        static DescribeLimits read(Reader r) {
            DescribeLimits x = new DescribeLimits(r.optString());
            r.tags();
            return x;
        }
    }

    /**
     * {@code DescribeAudit} (74): audit events from {@code from} on, at most {@code limit} (and at most 1,000 or
     * 1 MiB), those that match every filter given (ADR 0149). Answered with {@link Response.DescribeAudit}.
     *
     * @param from the offset to start at, or {@code null} for the log's start
     * @param limit records at most; 0 for the node's most
     * @param tenant only events of this tenant, or {@code null}
     * @param principal only events of this principal ({@code user:alice}), or {@code null}
     * @param kind only events of this kind ({@code change}, {@code sign_in}, ...), or {@code null}
     * @param sinceMs only events at or after this time, ms since the Unix epoch, or {@code null}
     * @param untilMs only events before this time, ms since the Unix epoch, or {@code null}
     */
    record DescribeAudit(
            Long from, long limit, String tenant, String principal, String kind, Long sinceMs, Long untilMs)
            implements Request {
        @Override
        public ApiKey apiKey() {
            return ApiKey.DESCRIBE_AUDIT;
        }

        @Override
        public void write(Writer w) {
            Messages.putOptU64(w, from);
            w.u32(limit).optString(tenant).optString(principal).optString(kind);
            Messages.putOptU64(w, sinceMs);
            Messages.putOptU64(w, untilMs);
            w.noTags();
        }

        static DescribeAudit read(Reader r) {
            Long from = Messages.getOptU64(r);
            long limit = r.u32();
            String tenant = r.optString();
            String principal = r.optString();
            String kind = r.optString();
            Long sinceMs = Messages.getOptU64(r);
            DescribeAudit x = new DescribeAudit(from, limit, tenant, principal, kind, sinceMs, Messages.getOptU64(r));
            r.tags();
            return x;
        }
    }

    /**
     * {@code DeleteGroups} (77): deletes consumer groups that have no members, each with its committed offsets
     * (ADR 0154). Needs the consumer role on every group and cluster version 0.5. Answered with
     * {@link Response.DeleteGroups}.
     *
     * @param groupIds the groups
     * @param tenant the tenant the group ids live in (sent as a tag, absent for {@code default})
     */
    record DeleteGroups(List<String> groupIds, String tenant) implements Request {
        /** Creates the request. */
        public DeleteGroups {
            groupIds = List.copyOf(groupIds);
            tenant = Messages.tenantOrDefault(tenant);
        }

        @Override
        public ApiKey apiKey() {
            return ApiKey.DELETE_GROUPS;
        }

        @Override
        public void write(Writer w) {
            w.array(groupIds, Writer::string);
            Messages.putTenant(w, tenant);
        }

        static DeleteGroups read(Reader r) {
            List<String> groupIds = r.array(2, Reader::string);
            return new DeleteGroups(groupIds, Messages.getTenant(r));
        }
    }

    /**
     * {@code DeleteOffsets} (78): deletes a group's committed offsets of some partitions, only of streams no member of
     * the group subscribes to (ADR 0154). Needs the consumer role on the group and each stream, and cluster version
     * 0.5. Answered with {@link Response.DeleteOffsets}.
     *
     * @param groupId the group
     * @param resources the partitions, per stream
     * @param tenant the tenant the group id lives in (sent as a tag, absent for {@code default})
     */
    record DeleteOffsets(String groupId, List<TxnResource> resources, String tenant) implements Request {
        /** Creates the request. */
        public DeleteOffsets {
            Objects.requireNonNull(groupId);
            resources = List.copyOf(resources);
            tenant = Messages.tenantOrDefault(tenant);
        }

        @Override
        public ApiKey apiKey() {
            return ApiKey.DELETE_OFFSETS;
        }

        @Override
        public void write(Writer w) {
            w.string(groupId);
            Messages.putTxnResources(w, resources);
            Messages.putTenant(w, tenant);
        }

        static DeleteOffsets read(Reader r) {
            String groupId = r.string();
            List<TxnResource> resources = Messages.getTxnResources(r);
            return new DeleteOffsets(groupId, resources, Messages.getTenant(r));
        }
    }

    /**
     * {@code CreateAcls} (79): adds Kafka ACLs to a tenant, all in one change (ADR 0156). Needs an admin role of the
     * whole tenant or a cluster admin's, and cluster version 0.5. Answered with {@link Response.Admin}.
     *
     * @param tenant the tenant
     * @param acls the entries
     */
    record CreateAcls(String tenant, List<AclBinding> acls) implements Request {
        /** Creates the request. */
        public CreateAcls {
            Objects.requireNonNull(tenant);
            acls = List.copyOf(acls);
        }

        @Override
        public ApiKey apiKey() {
            return ApiKey.CREATE_ACLS;
        }

        @Override
        public void write(Writer w) {
            w.string(tenant);
            Messages.putAcls(w, acls);
            w.noTags();
        }

        static CreateAcls read(Reader r) {
            CreateAcls x = new CreateAcls(r.string(), Messages.getAcls(r));
            r.tags();
            return x;
        }
    }

    /**
     * {@code DescribeAcls} (80): a tenant's Kafka ACLs that a filter matches (ADR 0156). Needs the same role as
     * {@link CreateAcls}. Answered with {@link Response.DescribeAcls}.
     *
     * @param tenant the tenant
     * @param filter which entries
     */
    record DescribeAcls(String tenant, AclFilter filter) implements Request {
        /** Creates the request. */
        public DescribeAcls {
            Objects.requireNonNull(tenant);
            Objects.requireNonNull(filter);
        }

        @Override
        public ApiKey apiKey() {
            return ApiKey.DESCRIBE_ACLS;
        }

        @Override
        public void write(Writer w) {
            w.string(tenant);
            AclFilter.write(w, filter);
            w.noTags();
        }

        static DescribeAcls read(Reader r) {
            DescribeAcls x = new DescribeAcls(r.string(), AclFilter.read(r));
            r.tags();
            return x;
        }
    }

    /**
     * {@code DeleteAcls} (81): removes a tenant's Kafka ACLs that any of the filters matches, all in one change (ADR
     * 0156). Needs the same role and cluster version as {@link CreateAcls}. Answered with {@link Response.DeleteAcls}.
     *
     * @param tenant the tenant
     * @param filters the filters
     */
    record DeleteAcls(String tenant, List<AclFilter> filters) implements Request {
        /** Creates the request. */
        public DeleteAcls {
            Objects.requireNonNull(tenant);
            filters = List.copyOf(filters);
        }

        @Override
        public ApiKey apiKey() {
            return ApiKey.DELETE_ACLS;
        }

        @Override
        public void write(Writer w) {
            w.string(tenant);
            w.array(filters, AclFilter::write);
            w.noTags();
        }

        static DeleteAcls read(Reader r) {
            DeleteAcls x = new DeleteAcls(r.string(), r.array(AclFilter.MIN, AclFilter::read));
            r.tags();
            return x;
        }
    }

    /**
     * {@code DeleteRecords} (82): moves stream partitions' log starts forward (ADR 0161), each on its partition's
     * leader, which answers once its log-start batch applied. Needs the tenant admin role (or a Kafka ACL
     * {@code Delete} on the stream) and cluster version 0.5. Answered with {@link Response.DeleteRecords}.
     *
     * @param resources the partitions, per stream
     * @param timeoutMs how long the leader waits for its batch to apply, a {@code u32}
     */
    record DeleteRecords(List<DeleteRecordsResource> resources, long timeoutMs) implements Request {
        /** Creates the request. */
        public DeleteRecords {
            resources = List.copyOf(resources);
        }

        @Override
        public ApiKey apiKey() {
            return ApiKey.DELETE_RECORDS;
        }

        @Override
        public void write(Writer w) {
            w.array(resources, (w1, res) -> {
                w1.u64(res.resourceId());
                w1.array(res.partitions(), (w2, p) -> w2.u32(p.partition()).i64(p.offset()).noTags());
                w1.noTags();
            });
            w.u32(timeoutMs).noTags();
        }

        static DeleteRecords read(Reader r) {
            List<DeleteRecordsResource> resources = r.array(10, r1 -> {
                long resourceId = r1.u64();
                List<DeleteRecordsPartition> partitions = r1.array(13, r2 -> {
                    DeleteRecordsPartition p = new DeleteRecordsPartition(r2.u32(), r2.i64());
                    r2.tags();
                    return p;
                });
                r1.tags();
                return new DeleteRecordsResource(resourceId, partitions);
            });
            DeleteRecords x = new DeleteRecords(resources, r.u32());
            r.tags();
            return x;
        }
    }

    /**
     * {@code AlterGroupConfigs} (83): sets and removes a group's Kafka group configs, all in one change. Needs the
     * tenant admin role on the group's name (or a Kafka ACL {@code AlterConfigs} on the group) and cluster version 0.5.
     * Answered with {@link Response.Admin} once applied or, with {@code validateOnly}, once checked.
     *
     * @param group the group
     * @param set configs to set
     * @param delete configs to return to their default
     * @param validateOnly check the change as if it were made, and make nothing
     * @param tenant the tenant the group id lives in (sent as a tag, absent for {@code default})
     */
    record AlterGroupConfigs(String group, List<Config> set, List<String> delete, boolean validateOnly, String tenant)
            implements Request {
        /** Creates the request. */
        public AlterGroupConfigs {
            set = List.copyOf(set);
            delete = List.copyOf(delete);
        }

        @Override
        public ApiKey apiKey() {
            return ApiKey.ALTER_GROUP_CONFIGS;
        }

        @Override
        public void write(Writer w) {
            w.string(group);
            Messages.putConfigs(w, set);
            w.array(delete, Writer::string).bool(validateOnly);
            Messages.putTenant(w, tenant);
        }

        static AlterGroupConfigs read(Reader r) {
            return new AlterGroupConfigs(
                    r.string(), Messages.getConfigs(r), r.array(2, Reader::string), r.bool(), Messages.getTenant(r));
        }
    }

    /**
     * {@code DescribeGroupConfigs} (84): the Kafka group configs in force for some groups. Needs a role that sees every
     * group named (or a Kafka ACL {@code DescribeConfigs} on it), all or nothing. Answered with
     * {@link Response.DescribeGroupConfigs}.
     *
     * @param groups the groups
     * @param tenant the tenant the group ids live in (sent as a tag, absent for {@code default})
     */
    record DescribeGroupConfigs(List<String> groups, String tenant) implements Request {
        /** Creates the request. */
        public DescribeGroupConfigs {
            groups = List.copyOf(groups);
        }

        @Override
        public ApiKey apiKey() {
            return ApiKey.DESCRIBE_GROUP_CONFIGS;
        }

        @Override
        public void write(Writer w) {
            w.array(groups, Writer::string);
            Messages.putTenant(w, tenant);
        }

        static DescribeGroupConfigs read(Reader r) {
            return new DescribeGroupConfigs(r.array(2, Reader::string), Messages.getTenant(r));
        }
    }

    /**
     * {@code ReadShareState} (85): between nodes only, here for the golden vectors: a share group's settled state on a
     * partition. Answered with {@link Response.ReadShareState}.
     *
     * @param group the share group
     * @param resourceId the stream, a {@code u64}
     * @param partition the partition, a {@code u32}
     * @param leaderEpoch the leader epoch the state is claimed for, or -1 to read only
     * @param tenant the tenant the group id lives in (sent as a tag, absent for {@code default})
     */
    record ReadShareState(String group, long resourceId, long partition, int leaderEpoch, String tenant)
            implements Request {
        @Override
        public ApiKey apiKey() {
            return ApiKey.READ_SHARE_STATE;
        }

        @Override
        public void write(Writer w) {
            w.string(group).u64(resourceId).u32(partition).i32(leaderEpoch);
            Messages.putTenant(w, tenant);
        }

        static ReadShareState read(Reader r) {
            return new ReadShareState(r.string(), r.u64(), r.u32(), r.i32(), Messages.getTenant(r));
        }
    }

    /**
     * {@code WriteShareState} (86): between nodes only, here for the golden vectors: sets a share group's settled state
     * on a partition. Answered with {@link Response.Outcome}.
     *
     * @param group the share group
     * @param resourceId the stream, a {@code u64}
     * @param partition the partition, a {@code u32}
     * @param leaderEpoch the writer's leader epoch
     * @param stateEpoch the state epoch
     * @param writeNumber the write's number, higher than any the writer sent before at the same epochs, a {@code u64}
     * @param startOffset the share-partition start offset; -1 for one not initialised
     * @param batches the settled runs at or above the start, in order
     * @param tenant the tenant the group id lives in (sent as a tag, absent for {@code default})
     */
    record WriteShareState(
            String group,
            long resourceId,
            long partition,
            int leaderEpoch,
            int stateEpoch,
            long writeNumber,
            long startOffset,
            List<ShareStateBatch> batches,
            String tenant)
            implements Request {
        /** Creates the request. */
        public WriteShareState {
            batches = List.copyOf(batches);
        }

        @Override
        public ApiKey apiKey() {
            return ApiKey.WRITE_SHARE_STATE;
        }

        @Override
        public void write(Writer w) {
            w.string(group).u64(resourceId).u32(partition).i32(leaderEpoch).i32(stateEpoch);
            w.u64(writeNumber).i64(startOffset);
            w.array(batches, ShareStateBatch::write);
            Messages.putTenant(w, tenant);
        }

        static WriteShareState read(Reader r) {
            return new WriteShareState(
                    r.string(), r.u64(), r.u32(), r.i32(), r.i32(), r.u64(), r.i64(),
                    r.array(ShareStateBatch.MIN, ShareStateBatch::read), Messages.getTenant(r));
        }
    }

    /**
     * {@code DescribeQuotas} (70): the storage limits and usage the asker may see (ADR 0147). Answered with
     * {@link Response.DescribeQuotas}.
     *
     * @param tenant only this tenant, or {@code null} for every tenant the asker may see
     */
    record DescribeQuotas(String tenant) implements Request {
        @Override
        public ApiKey apiKey() {
            return ApiKey.DESCRIBE_QUOTAS;
        }

        @Override
        public void write(Writer w) {
            w.optString(tenant).noTags();
        }

        static DescribeQuotas read(Reader r) {
            DescribeQuotas x = new DescribeQuotas(r.optString());
            r.tags();
            return x;
        }
    }

    /**
     * {@code RequestCertificate} (55): asks the CA holder for a client certificate (cluster admin, ADR 0092). The
     * request's id is the SHA-256 of {@code csr}, so the same request twice is one request. Answered with
     * {@link Response.Admin}.
     *
     * @param principal the principal the certificate will name: its common name
     * @param csr a PKCS#10 signing request in DER form; its private key never reaches the cluster
     */
    record RequestCertificate(String principal, ByteString csr) implements Request {
        @Override
        public ApiKey apiKey() {
            return ApiKey.REQUEST_CERTIFICATE;
        }

        @Override
        public void write(Writer w) {
            w.string(principal).bytes(csr).noTags();
        }

        static RequestCertificate read(Reader r) {
            RequestCertificate x = new RequestCertificate(r.string(), r.bytes());
            r.tags();
            return x;
        }
    }

    /** Lists the certificate requests (cluster admin, ADR 0092). */
    record DescribeCertificateRequests() implements Request {
        @Override
        public ApiKey apiKey() {
            return ApiKey.DESCRIBE_CERTIFICATE_REQUESTS;
        }

        @Override
        public void write(Writer w) {
            w.noTags();
        }

        static DescribeCertificateRequests read(Reader r) {
            r.tags();
            return new DescribeCertificateRequests();
        }
    }

    /**
     * {@code RecordCertificate} (57): records the certificate the CA holder signed for a request (cluster admin,
     * ADR 0092). Answered with {@link Response.Admin}.
     *
     * @param id the request it answers: SHA-256 of its signing request
     * @param certificate the signed certificate, DER
     * @param issuer SHA-256 of the issuer's DER name and authority key identifier (ADR 0096), 32 bytes
     * @param serial the serial number, big-endian
     * @param notBeforeMs first millisecond it is valid in, a {@code u64}
     * @param notAfterMs millisecond it stops being valid in, a {@code u64}
     */
    record RecordCertificate(
            ByteString id,
            ByteString certificate,
            ByteString issuer,
            ByteString serial,
            long notBeforeMs,
            long notAfterMs)
            implements Request {
        @Override
        public ApiKey apiKey() {
            return ApiKey.RECORD_CERTIFICATE;
        }

        @Override
        public void write(Writer w) {
            w.bytes(id).bytes(certificate).bytes(issuer).bytes(serial).u64(notBeforeMs).u64(notAfterMs).noTags();
        }

        static RecordCertificate read(Reader r) {
            RecordCertificate x = new RecordCertificate(
                    r.bytes(), r.bytes(), r.bytes(), r.bytes(), r.u64(), r.u64());
            r.tags();
            return x;
        }
    }

    /**
     * {@code RecordCertificates} (54): a node reports client certificates it accepted. Internal: only broker nodes
     * may send it, so the client has no call for it; the codec exists for the golden vectors. Answered with
     * {@link Response.Admin}.
     *
     * @param certificates the certificates, at most a few hundred
     */
    record RecordCertificates(List<SeenCertificate> certificates) implements Request {
        /** Creates the request. */
        public RecordCertificates {
            certificates = List.copyOf(certificates);
        }

        @Override
        public ApiKey apiKey() {
            return ApiKey.RECORD_CERTIFICATES;
        }

        @Override
        public void write(Writer w) {
            w.array(certificates, (w1, c) -> w1.bytes(c.issuer())
                    .bytes(c.serial())
                    .string(c.principal())
                    .u64(c.notBeforeMs())
                    .u64(c.notAfterMs())
                    .u64(c.seenMs()));
            w.noTags();
        }

        static RecordCertificates read(Reader r) {
            // issuer, serial, principal, three u64: 4 + 4 + 2 + 3 * 8 bytes at least
            List<SeenCertificate> certificates = r.array(
                    34, r1 -> new SeenCertificate(r1.bytes(), r1.bytes(), r1.string(), r1.u64(), r1.u64(), r1.u64()));
            r.tags();
            return new RecordCertificates(certificates);
        }
    }

    /**
     * {@code PurgeQueue} (47) or {@code Requeue} (48): an action on a queue's ready messages, served by its leader
     * (ADR 0064). Each request acts on a bounded number of messages; send it again with the answer's {@code upTo}
     * while the answer says {@code more}.
     *
     * @param requeue {@code true} for {@code Requeue}, which moves a dead-letter queue's messages back to their
     *     source; not on the wire, it picks the key
     * @param queueId the queue, a {@code u64}
     * @param upTo act only below this offset, a {@code u64}; 0 for the queue's end now
     */
    record QueueAction(boolean requeue, long queueId, long upTo) implements Request {
        @Override
        public ApiKey apiKey() {
            return requeue ? ApiKey.REQUEUE : ApiKey.PURGE_QUEUE;
        }

        @Override
        public void write(Writer w) {
            w.u64(queueId).u64(upTo).noTags();
        }

        static QueueAction read(Reader r, boolean requeue) {
            QueueAction x = new QueueAction(requeue, r.u64(), r.u64());
            r.tags();
            return x;
        }
    }

    /**
     * Reads resources' settings (admin).
     *
     * @param resourceIds the resources, each a {@code u64}
     */
    record DescribeConfigs(List<Long> resourceIds) implements Request {
        /** Creates the request. */
        public DescribeConfigs {
            resourceIds = List.copyOf(resourceIds);
        }

        @Override
        public ApiKey apiKey() {
            return ApiKey.DESCRIBE_CONFIGS;
        }

        @Override
        public void write(Writer w) {
            w.array(resourceIds, Writer::u64).noTags();
        }

        static DescribeConfigs read(Reader r) {
            DescribeConfigs x = new DescribeConfigs(r.array(8, Reader::u64));
            r.tags();
            return x;
        }
    }

    /**
     * Changes a resource's settings (admin).
     *
     * @param resourceId the resource, a {@code u64}
     * @param set settings to set
     * @param delete settings to return to their default
     */
    record AlterConfigs(long resourceId, List<Config> set, List<String> delete) implements Request {
        /** Creates the request. */
        public AlterConfigs {
            set = List.copyOf(set);
            delete = List.copyOf(delete);
        }

        @Override
        public ApiKey apiKey() {
            return ApiKey.ALTER_CONFIGS;
        }

        @Override
        public void write(Writer w) {
            w.u64(resourceId);
            Messages.putConfigs(w, set);
            w.array(delete, Writer::string).noTags();
        }

        static AlterConfigs read(Reader r) {
            AlterConfigs x = new AlterConfigs(r.u64(), Messages.getConfigs(r), r.array(2, Reader::string));
            r.tags();
            return x;
        }
    }

    /** Asks one node for its metrics (admin). The body is an empty block of tagged fields. */
    record DescribeMetrics() implements Request {
        @Override
        public ApiKey apiKey() {
            return ApiKey.DESCRIBE_METRICS;
        }

        @Override
        public void write(Writer w) {
            w.noTags();
        }

        static DescribeMetrics read(Reader r) {
            r.tags();
            return new DescribeMetrics();
        }
    }

    /**
     * Starts authenticating with a SASL mechanism, or starts over before the session ends.
     *
     * @param mechanism {@code SCRAM-SHA-512} or {@code OAUTHBEARER}
     */
    record SaslHandshake(String mechanism) implements Request {
        @Override
        public ApiKey apiKey() {
            return ApiKey.SASL_HANDSHAKE;
        }

        @Override
        public void write(Writer w) {
            w.string(mechanism).noTags();
        }

        static SaslHandshake read(Reader r) {
            SaslHandshake x = new SaslHandshake(r.string());
            r.tags();
            return x;
        }
    }

    /**
     * One step of the mechanism chosen with {@link SaslHandshake}.
     *
     * @param authBytes the mechanism's message
     */
    record SaslAuthenticate(ByteString authBytes) implements Request {
        /** Creates the request. */
        public SaslAuthenticate {
            Objects.requireNonNull(authBytes);
        }

        @Override
        public ApiKey apiKey() {
            return ApiKey.SASL_AUTHENTICATE;
        }

        @Override
        public void write(Writer w) {
            w.bytes(authBytes).noTags();
        }

        static SaslAuthenticate read(Reader r) {
            SaslAuthenticate x = new SaslAuthenticate(r.bytes());
            r.tags();
            return x;
        }
    }

    /**
     * Sets or removes a user's SCRAM credential (admin).
     *
     * @param user the user name
     * @param credential the new SCRAM-SHA-512 credential; {@code null} removes the user's credentials
     * @param credential256 tag 0: a SCRAM-SHA-256 credential beside it, with its own salt, for Kafka clients (ADR
     *     0157); only with {@code credential}, {@code null} for none. A node keeps it from cluster version 0.5 and
     *     drops it before; without it, a SCRAM-SHA-256 credential the user had goes
     */
    record AlterUser(String user, ScramCredentialData credential, ScramCredentialData credential256)
            implements Request {
        /** Tag 0: the SCRAM-SHA-256 credential (ADR 0157). */
        static final long TAG_CREDENTIAL_256 = 0;

        /**
         * Sets {@code credential} alone, or with {@code null} removes the user's credentials.
         *
         * @param user the user name
         * @param credential the new SCRAM-SHA-512 credential; {@code null} removes the user's credentials
         */
        public AlterUser(String user, ScramCredentialData credential) {
            this(user, credential, null);
        }

        @Override
        public ApiKey apiKey() {
            return ApiKey.ALTER_USER;
        }

        @Override
        public void write(Writer w) {
            w.string(user);
            if (credential == null) {
                w.u8(0);
            } else {
                w.u8(1);
                writeCredential(w, credential);
            }
            if (credential256 == null) {
                w.noTags();
            } else {
                Writer v = new Writer();
                writeCredential(v, credential256);
                w.tags(List.of(new Tag(TAG_CREDENTIAL_256, ByteString.copyOf(v.toByteArray()))));
            }
        }

        private static void writeCredential(Writer w, ScramCredentialData c) {
            w.u32(c.iterations()).bytes(c.salt()).bytes(c.storedKey()).bytes(c.serverKey());
        }

        private static ScramCredentialData readCredential(Reader r) {
            return new ScramCredentialData(r.u32(), r.bytes(), r.bytes(), r.bytes());
        }

        static AlterUser read(Reader r) {
            String user = r.string();
            ScramCredentialData credential;
            switch (r.u8()) {
                case 0 -> credential = null;
                case 1 -> credential = readCredential(r);
                default -> throw new DecodeException(
                        DecodeException.Kind.MALFORMED, "malformed frame: credential flag is neither 0 nor 1");
            }
            ScramCredentialData credential256 = null;
            for (Tag t : r.tags()) {
                if (t.tag() == TAG_CREDENTIAL_256) {
                    Reader v = new Reader(t.value().toByteArray());
                    credential256 = readCredential(v);
                    v.finish();
                }
            }
            return new AlterUser(user, credential, credential256);
        }
    }

    /** Lists the users with a SCRAM credential (admin). The body is an empty block of tagged fields. */
    record DescribeUsers() implements Request {
        @Override
        public ApiKey apiKey() {
            return ApiKey.DESCRIBE_USERS;
        }

        @Override
        public void write(Writer w) {
            w.noTags();
        }

        static DescribeUsers read(Reader r) {
            r.tags();
            return new DescribeUsers();
        }
    }

    /**
     * Creates a tenant (cluster admin).
     *
     * @param name its name
     */
    record CreateTenant(String name) implements Request {
        @Override
        public ApiKey apiKey() {
            return ApiKey.CREATE_TENANT;
        }

        @Override
        public void write(Writer w) {
            w.string(name).noTags();
        }

        static CreateTenant read(Reader r) {
            CreateTenant x = new CreateTenant(r.string());
            r.tags();
            return x;
        }
    }

    /**
     * Deletes a tenant that holds no resources (cluster admin), with its role bindings.
     *
     * @param name its name
     */
    record DeleteTenant(String name) implements Request {
        @Override
        public ApiKey apiKey() {
            return ApiKey.DELETE_TENANT;
        }

        @Override
        public void write(Writer w) {
            w.string(name).noTags();
        }

        static DeleteTenant read(Reader r) {
            DeleteTenant x = new DeleteTenant(r.string());
            r.tags();
            return x;
        }
    }

    /** Lists the tenants the caller has a role in (every tenant for a cluster admin). Empty block of tagged fields. */
    record DescribeTenants() implements Request {
        @Override
        public ApiKey apiKey() {
            return ApiKey.DESCRIBE_TENANTS;
        }

        @Override
        public void write(Writer w) {
            w.noTags();
        }

        static DescribeTenants read(Reader r) {
            r.tags();
            return new DescribeTenants();
        }
    }

    /**
     * Adds and removes role bindings (cluster admin). Removals apply before additions.
     *
     * @param add bindings to add
     * @param remove bindings to remove
     */
    record AlterRoleBindings(List<RoleBinding> add, List<RoleBinding> remove) implements Request {
        /** Creates the request. */
        public AlterRoleBindings {
            add = List.copyOf(add);
            remove = List.copyOf(remove);
        }

        @Override
        public ApiKey apiKey() {
            return ApiKey.ALTER_ROLE_BINDINGS;
        }

        @Override
        public void write(Writer w) {
            w.array(add, RoleBinding::write).array(remove, RoleBinding::write).noTags();
        }

        static AlterRoleBindings read(Reader r) {
            AlterRoleBindings x = new AlterRoleBindings(
                    r.array(Messages.BINDING_MIN, RoleBinding::read), r.array(Messages.BINDING_MIN, RoleBinding::read));
            r.tags();
            return x;
        }
    }

    /** Lists every role binding (cluster admin). The body is an empty block of tagged fields. */
    record DescribeRoleBindings() implements Request {
        @Override
        public ApiKey apiKey() {
            return ApiKey.DESCRIBE_ROLE_BINDINGS;
        }

        @Override
        public void write(Writer w) {
            w.noTags();
        }

        static DescribeRoleBindings read(Reader r) {
            r.tags();
            return new DescribeRoleBindings();
        }
    }

    /** Asks who the connection acts as, and with which roles. The body is an empty block of tagged fields. */
    record WhoAmI() implements Request {
        @Override
        public ApiKey apiKey() {
            return ApiKey.WHO_AM_I;
        }

        @Override
        public void write(Writer w) {
            w.noTags();
        }

        static WhoAmI read(Reader r) {
            r.tags();
            return new WhoAmI();
        }
    }

    /**
     * Adds a node to the cluster (cluster admin).
     *
     * @param nodeId its id, a {@code u64}: never used in this cluster before
     * @param peer where the other nodes reach it ({@code host:port})
     * @param client where clients reach it ({@code host:port})
     */
    record AddNode(long nodeId, String peer, String client) implements Request {
        @Override
        public ApiKey apiKey() {
            return ApiKey.ADD_NODE;
        }

        @Override
        public void write(Writer w) {
            w.u64(nodeId).string(peer).string(client).noTags();
        }

        static AddNode read(Reader r) {
            AddNode x = new AddNode(r.u64(), r.string(), r.string());
            r.tags();
            return x;
        }
    }

    /**
     * Starts draining a node: its replicas move to other nodes, then it leaves the cluster (cluster admin).
     *
     * @param nodeId the node, a {@code u64}
     */
    record RemoveNode(long nodeId) implements Request {
        @Override
        public ApiKey apiKey() {
            return ApiKey.REMOVE_NODE;
        }

        @Override
        public void write(Writer w) {
            w.u64(nodeId).noTags();
        }

        static RemoveNode read(Reader r) {
            RemoveNode x = new RemoveNode(r.u64());
            r.tags();
            return x;
        }
    }

    /** Lists the cluster's nodes. The body is an empty block of tagged fields. */
    record DescribeNodes() implements Request {
        @Override
        public ApiKey apiKey() {
            return ApiKey.DESCRIBE_NODES;
        }

        @Override
        public void write(Writer w) {
            w.noTags();
        }

        static DescribeNodes read(Reader r) {
            r.tags();
            return new DescribeNodes();
        }
    }

    /**
     * {@code RenewCertificate} (60): renews the client certificate the connection was made with, in its renewal
     * window (ADR 0123). The metadata leader signs a certificate for the request's key, naming the principal the
     * connection's certificate names, and records it.
     *
     * @param csr a PKCS #10 signing request, DER, signed with the new key; its subject and extensions are ignored
     */
    record RenewCertificate(ByteString csr) implements Request {
        @Override
        public ApiKey apiKey() {
            return ApiKey.RENEW_CERTIFICATE;
        }

        @Override
        public void write(Writer w) {
            w.bytes(csr).noTags();
        }

        static RenewCertificate read(Reader r) {
            RenewCertificate x = new RenewCertificate(r.bytes());
            r.tags();
            return x;
        }
    }
}
