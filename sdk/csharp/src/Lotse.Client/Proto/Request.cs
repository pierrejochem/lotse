using System.Collections.Generic;
using Lotse.Record;
using static Lotse.Proto.Messages;

namespace Lotse.Proto;

/// <summary>
/// The requests a client sends, all at version 0. Each is written and read by its own code, in the layout of the
/// broker; <see cref="Frames"/> adds the frame header.
/// </summary>
public abstract record Request
{
    private protected Request()
    {
    }

    /// <summary>The key this request is sent with.</summary>
    public abstract ApiKey ApiKey { get; }

    /// <summary>Writes the body, the part after the frame header.</summary>
    public abstract void Write(Writer w);

    /// <summary>Asks for the versions and features the node speaks.</summary>
    public sealed record ApiVersions : Request
    {
        /// <inheritdoc/>
        public override ApiKey ApiKey => ApiKey.ApiVersions;

        /// <inheritdoc/>
        public override void Write(Writer w) => w.NoTags();

        internal static ApiVersions Read(Reader r)
        {
            r.Tags();
            return new ApiVersions();
        }
    }

    /// <summary>Asks for brokers and the named resources; no name asks for all.</summary>
    /// <param name="Names">The resource names.</param>
    public sealed record Metadata(IReadOnlyList<string> Names) : Request
    {
        /// <inheritdoc/>
        public override ApiKey ApiKey => ApiKey.Metadata;

        /// <inheritdoc/>
        public override void Write(Writer w)
        {
            w.Array(Names, (w1, n) => w1.String(n));
            w.NoTags();
        }

        internal static Metadata Read(Reader r)
        {
            var m = new Metadata(r.Array(2, r1 => r1.String()));
            r.Tags();
            return m;
        }
    }

    /// <summary>Asks which node coordinates a group or producer.</summary>
    /// <param name="KeyType">See <see cref="CoordinatorType"/>.</param>
    /// <param name="Key">The group id, or the transactional id (empty for an idempotent producer).</param>
    public sealed record FindCoordinator(byte KeyType, string Key) : Request
    {
        /// <inheritdoc/>
        public override ApiKey ApiKey => ApiKey.FindCoordinator;

        /// <inheritdoc/>
        public override void Write(Writer w) => w.U8(KeyType).String(Key).NoTags();

        internal static FindCoordinator Read(Reader r)
        {
            var x = new FindCoordinator(r.U8(), r.String());
            r.Tags();
            return x;
        }
    }

    /// <summary>Appends batches to partitions.</summary>
    /// <param name="TxnId">The transactional id, or <c>null</c>.</param>
    /// <param name="TimeoutMs">How long the leader waits for a quorum.</param>
    /// <param name="Resources">The batches, per resource and partition.</param>
    /// <param name="Tenant">The tenant of the transactional id.</param>
    public sealed record Produce(
        string? TxnId, uint TimeoutMs, IReadOnlyList<ProduceResource> Resources, string Tenant = DefaultTenant) : Request
    {
        /// <inheritdoc/>
        public override ApiKey ApiKey => ApiKey.Produce;

        /// <inheritdoc/>
        public override void Write(Writer w)
        {
            w.OptString(TxnId).U32(TimeoutMs);
            w.Array(Resources, (w1, res) =>
            {
                w1.U64(res.ResourceId);
                w1.Array(res.Partitions, (w2, p) =>
                {
                    w2.U32(p.Partition);
                    w2.Bytes(p.Batch);
                    w2.NoTags();
                });
                w1.NoTags();
            });
            PutTenant(w, Tenant);
        }

        internal static Produce Read(Reader r)
        {
            string? txnId = r.OptString();
            uint timeoutMs = r.U32();
            List<ProduceResource> resources = r.Array(10, r1 =>
            {
                ulong id = r1.U64();
                List<ProducePartition> partitions = r1.Array(9, r2 =>
                {
                    var p = new ProducePartition(r2.U32(), r2.Bytes());
                    r2.Tags();
                    return p;
                });
                r1.Tags();
                return new ProduceResource(id, partitions);
            });
            return new Produce(txnId, timeoutMs, resources, GetTenant(r));
        }
    }

    /// <summary>Looks up offsets by time or at either end of partitions.</summary>
    /// <param name="Isolation">See <see cref="Messages.Isolation"/>.</param>
    /// <param name="Resources">The partitions to look up.</param>
    /// <param name="AllowFollower">A follower may answer from what it has committed and applied (ADR 0116).</param>
    public sealed record ListOffsets(byte Isolation, IReadOnlyList<ListOffsetsResource> Resources, bool AllowFollower = false) : Request
    {
        /// <inheritdoc/>
        public override ApiKey ApiKey => ApiKey.ListOffsets;

        /// <inheritdoc/>
        public override void Write(Writer w)
        {
            w.U8(Isolation);
            w.Array(Resources, (w1, res) =>
            {
                w1.U64(res.ResourceId);
                w1.Array(res.Partitions, (w2, p) =>
                {
                    w2.U32(p.Partition);
                    w2.I64(p.Timestamp);
                    w2.NoTags();
                });
                w1.NoTags();
            });
            if (AllowFollower)
            {
                w.Tags(new[] { new Tag(Fetch.TagAllowFollower, ByteString.CopyOf(new byte[] { 1 })) });
            }
            else
            {
                w.NoTags();
            }
        }

        internal static ListOffsets Read(Reader r)
        {
            byte isolation = r.U8();
            List<ListOffsetsResource> resources = r.Array(10, r1 =>
            {
                ulong id = r1.U64();
                List<ListOffsetsPartition> partitions = r1.Array(13, r2 =>
                {
                    var p = new ListOffsetsPartition(r2.U32(), r2.I64());
                    r2.Tags();
                    return p;
                });
                r1.Tags();
                return new ListOffsetsResource(id, partitions);
            });
            bool allowFollower = false;
            foreach (Tag t in r.Tags())
            {
                if (t.Number == Fetch.TagAllowFollower)
                {
                    var vr = new Reader(t.Value.ToByteArray());
                    allowFollower = vr.U8() != 0;
                    vr.Finish();
                }
            }
            return new ListOffsets(isolation, resources, allowFollower);
        }
    }

    /// <summary>Reads batches from partitions.</summary>
    /// <param name="MaxWaitMs">How long the leader holds the request when there is nothing to return.</param>
    /// <param name="MinBytes">Return as soon as this many bytes are ready.</param>
    /// <param name="MaxBytes">The limit for the whole response.</param>
    /// <param name="Isolation">See <see cref="Messages.Isolation"/>.</param>
    /// <param name="Resources">The partitions to read.</param>
    /// <param name="AllowFollower">A follower may answer with the committed data it has instead of NOT_LEADER (ADR 0104); tag 0.</param>
    /// <param name="Zone">
    /// The zone the client reads from, for a leader that points it at a replica there, or <c>null</c>; tag 1, written only
    /// when set.
    /// </param>
    public sealed record Fetch(
        uint MaxWaitMs, uint MinBytes, uint MaxBytes, byte Isolation, IReadOnlyList<FetchResource> Resources,
        bool AllowFollower = false, string? Zone = null) : Request
    {
        /// <summary>Fetch's tag: a follower may answer.</summary>
        internal const long TagAllowFollower = 0;

        /// <summary>Fetch's tag: the client's zone.</summary>
        internal const long TagZone = 1;

        /// <inheritdoc/>
        public override ApiKey ApiKey => ApiKey.Fetch;

        /// <inheritdoc/>
        public override void Write(Writer w)
        {
            w.U32(MaxWaitMs).U32(MinBytes).U32(MaxBytes).U8(Isolation);
            w.Array(Resources, (w1, res) =>
            {
                w1.U64(res.ResourceId);
                w1.Array(res.Partitions, (w2, p) =>
                {
                    w2.U32(p.Partition);
                    w2.U64(p.FetchOffset);
                    w2.U64(p.LeaderTerm);
                    w2.U32(p.MaxBytes);
                    w2.NoTags();
                });
                w1.NoTags();
            });
            // Ascending tag order, only what is set.
            var tags = new List<Tag>();
            if (AllowFollower)
            {
                tags.Add(new Tag(TagAllowFollower, ByteString.CopyOf(new byte[] { 1 })));
            }
            if (Zone is not null)
            {
                tags.Add(StringTag(TagZone, Zone));
            }
            w.Tags(tags);
        }

        internal static Fetch Read(Reader r)
        {
            uint maxWait = r.U32();
            uint minBytes = r.U32();
            uint maxBytes = r.U32();
            byte isolation = r.U8();
            List<FetchResource> resources = r.Array(10, r1 =>
            {
                ulong id = r1.U64();
                List<FetchPartition> partitions = r1.Array(25, r2 =>
                {
                    var p = new FetchPartition(r2.U32(), r2.U64(), r2.U64(), r2.U32());
                    r2.Tags();
                    return p;
                });
                r1.Tags();
                return new FetchResource(id, partitions);
            });
            bool allowFollower = false;
            string? zone = null;
            foreach (Tag t in r.Tags())
            {
                var vr = new Reader(t.Value.ToByteArray());
                if (t.Number == TagAllowFollower)
                {
                    allowFollower = vr.U8() != 0;
                }
                else if (t.Number == TagZone)
                {
                    zone = vr.String();
                }
                else
                {
                    continue; // from a newer version: skipped
                }
                vr.Finish();
            }
            return new Fetch(maxWait, minBytes, maxBytes, isolation, resources, allowFollower, zone);
        }
    }

    /// <summary>Asks the coordinator for a producer id and epoch.</summary>
    /// <param name="TxnId">The transactional id, or <c>null</c> for an idempotent producer.</param>
    /// <param name="TxnTimeoutMs">How long an open transaction may idle.</param>
    /// <param name="Tenant">The tenant of the transactional id.</param>
    public sealed record InitProducer(string? TxnId, uint TxnTimeoutMs, string Tenant = DefaultTenant) : Request
    {
        /// <inheritdoc/>
        public override ApiKey ApiKey => ApiKey.InitProducer;

        /// <inheritdoc/>
        public override void Write(Writer w)
        {
            w.OptString(TxnId).U32(TxnTimeoutMs);
            PutTenant(w, Tenant);
        }

        internal static InitProducer Read(Reader r) => new(r.OptString(), r.U32(), GetTenant(r));
    }

    /// <summary>Adds partitions to a transaction.</summary>
    /// <param name="TxnId">The transactional id.</param>
    /// <param name="ProducerId">The producer.</param>
    /// <param name="ProducerEpoch">Its epoch.</param>
    /// <param name="Resources">The partitions.</param>
    /// <param name="Tenant">The tenant of the transactional id.</param>
    public sealed record AddPartitionsToTxn(
        string TxnId, ulong ProducerId, ushort ProducerEpoch, IReadOnlyList<TxnResource> Resources, string Tenant = DefaultTenant)
        : Request
    {
        /// <inheritdoc/>
        public override ApiKey ApiKey => ApiKey.AddPartitionsToTxn;

        /// <inheritdoc/>
        public override void Write(Writer w)
        {
            w.String(TxnId).U64(ProducerId).U16(ProducerEpoch);
            PutTxnResources(w, Resources);
            PutTenant(w, Tenant);
        }

        internal static AddPartitionsToTxn Read(Reader r) =>
            new(r.String(), r.U64(), r.U16(), GetTxnResources(r), GetTenant(r));
    }

    /// <summary>Commits or aborts a transaction.</summary>
    /// <param name="TxnId">The transactional id.</param>
    /// <param name="ProducerId">The producer.</param>
    /// <param name="ProducerEpoch">Its epoch.</param>
    /// <param name="Commit"><c>true</c> to commit, <c>false</c> to abort.</param>
    /// <param name="Tenant">The tenant of the transactional id.</param>
    public sealed record EndTxn(string TxnId, ulong ProducerId, ushort ProducerEpoch, bool Commit, string Tenant = DefaultTenant)
        : Request
    {
        /// <inheritdoc/>
        public override ApiKey ApiKey => ApiKey.EndTxn;

        /// <inheritdoc/>
        public override void Write(Writer w)
        {
            w.String(TxnId).U64(ProducerId).U16(ProducerEpoch).Bool(Commit);
            PutTenant(w, Tenant);
        }

        internal static EndTxn Read(Reader r) => new(r.String(), r.U64(), r.U16(), r.Bool(), GetTenant(r));
    }

    /// <summary>Subscribes to a queue.</summary>
    /// <param name="QueueId">The queue.</param>
    /// <param name="ConsumerTag">A tag for the subscription.</param>
    /// <param name="CreditMsgs">How many messages may be pushed before more credit.</param>
    /// <param name="CreditBytes">How many bytes may be pushed before more credit.</param>
    /// <param name="Exclusive">Refused by the broker; do not set.</param>
    /// <param name="NotifyActive">Ask for a push when this subscription becomes the single active consumer (ADR 0076).</param>
    /// <param name="Resume">The consumer this subscription continues, the id an earlier answer gave; 0 for a new one (ADR 0109).</param>
    /// <param name="Held">With <paramref name="Resume"/>: the messages the consumer holds, received and not settled (ADR 0112). The
    /// leader takes back only these and hands its other messages out again at once, since their pushes never reached it;
    /// <c>null</c> (absent) takes back everything handed to the consumer.</param>
    public sealed record Subscribe(
        ulong QueueId,
        string ConsumerTag,
        uint CreditMsgs,
        uint CreditBytes,
        bool Exclusive,
        bool NotifyActive = false,
        ulong Resume = 0,
        IReadOnlyList<OffsetRange>? Held = null)
        : Request
    {
        /// <inheritdoc/>
        public override ApiKey ApiKey => ApiKey.Subscribe;

        /// <inheritdoc/>
        public override void Write(Writer w)
        {
            w.U64(QueueId).String(ConsumerTag).U32(CreditMsgs).U32(CreditBytes).Bool(Exclusive);
            var tags = new List<Tag>();
            if (NotifyActive)
            {
                tags.Add(new Tag(TagNotifyActive, ByteString.CopyOf(new byte[] { 1 })));
            }
            if (Resume != 0)
            {
                var v = new Writer();
                v.U64(Resume);
                tags.Add(new Tag(TagResume, ByteString.CopyOf(v.ToByteArray())));
            }
            if (Held is not null)
            {
                var v = new Writer();
                PutRanges(v, Held);
                tags.Add(new Tag(TagHeld, ByteString.CopyOf(v.ToByteArray())));
            }
            if (tags.Count == 0)
            {
                w.NoTags();
            }
            else
            {
                w.Tags(tags);
            }
        }

        internal static Subscribe Read(Reader r)
        {
            ulong queueId = r.U64();
            string tag = r.String();
            uint msgs = r.U32();
            uint bytes = r.U32();
            bool exclusive = r.Bool();
            bool notify = false;
            ulong resume = 0;
            List<OffsetRange>? held = null;
            foreach (Tag t in r.Tags())
            {
                var vr = new Reader(t.Value.ToByteArray());
                if (t.Number == TagNotifyActive)
                {
                    notify = vr.U8() != 0;
                }
                else if (t.Number == TagResume)
                {
                    resume = vr.U64();
                }
                else if (t.Number == TagHeld)
                {
                    held = GetRanges(vr);
                }
                else
                {
                    continue; // from a newer version: skipped
                }
                vr.Finish();
            }
            return new Subscribe(queueId, tag, msgs, bytes, exclusive, notify, resume, held);
        }
    }

    /// <summary>Adds credit to a subscription. Never answered.</summary>
    /// <param name="SubscriptionId">The subscription.</param>
    /// <param name="AddMsgs">Messages to add.</param>
    /// <param name="AddBytes">Bytes to add.</param>
    public sealed record Credit(uint SubscriptionId, uint AddMsgs, uint AddBytes) : Request
    {
        /// <inheritdoc/>
        public override ApiKey ApiKey => ApiKey.Credit;

        /// <inheritdoc/>
        public override void Write(Writer w) => w.U32(SubscriptionId).U32(AddMsgs).U32(AddBytes).NoTags();

        internal static Credit Read(Reader r)
        {
            var x = new Credit(r.U32(), r.U32(), r.U32());
            r.Tags();
            return x;
        }
    }

    /// <summary>Acknowledges queue messages.</summary>
    /// <param name="QueueId">The queue.</param>
    /// <param name="TxnId">The transactional id when acknowledging within a transaction, otherwise <c>null</c>.</param>
    /// <param name="Ranges">The offsets, as ranges.</param>
    /// <param name="Tenant">The tenant of the transactional id.</param>
    /// <param name="ProducerId">With a transaction: the producer.</param>
    /// <param name="ProducerEpoch">With a transaction: its epoch.</param>
    public sealed record Ack(
        ulong QueueId,
        string? TxnId,
        IReadOnlyList<OffsetRange> Ranges,
        string Tenant = DefaultTenant,
        ulong ProducerId = 0,
        ushort ProducerEpoch = 0) : Request
    {
        /// <inheritdoc/>
        public override ApiKey ApiKey => ApiKey.Ack;

        /// <inheritdoc/>
        public override void Write(Writer w)
        {
            w.U64(QueueId).OptString(TxnId);
            PutRanges(w, Ranges);
            var tags = new List<Tag>();
            if (DefaultTenant != Tenant)
            {
                tags.Add(StringTag(TagTenant, Tenant));
            }
            if (TxnId is not null)
            {
                var v = new Writer();
                v.U64(ProducerId).U16(ProducerEpoch);
                tags.Add(new Tag(TagProducer, ByteString.CopyOf(v.ToByteArray())));
            }
            if (tags.Count == 0)
            {
                w.NoTags();
            }
            else
            {
                w.Tags(tags);
            }
        }

        internal static Ack Read(Reader r)
        {
            ulong queueId = r.U64();
            string? txnId = r.OptString();
            List<OffsetRange> ranges = GetRanges(r);
            string tenant = DefaultTenant;
            ulong producerId = 0;
            ushort epoch = 0;
            foreach (Tag t in r.Tags())
            {
                var vr = new Reader(t.Value.ToByteArray());
                if (t.Number == TagTenant)
                {
                    tenant = vr.String();
                }
                else if (t.Number == TagProducer)
                {
                    producerId = vr.U64();
                    epoch = vr.U16();
                }
                else
                {
                    continue; // from a newer version: skipped
                }
                vr.Finish();
            }
            return new Ack(queueId, txnId, ranges, tenant, producerId, epoch);
        }
    }

    /// <summary>Rejects queue messages: back to the queue, or discarded.</summary>
    /// <param name="QueueId">The queue.</param>
    /// <param name="Ranges">The offsets, as ranges.</param>
    /// <param name="Requeue">Deliver them again.</param>
    /// <param name="DelayMs">With requeue: how long they wait first (ADR 0077).</param>
    /// <param name="SubscriptionId">
    /// The subscription the messages came on, a tag (ADR 0106): a requeue then takes back only what that subscription
    /// holds, not what a newer one on the connection received since. Null: every subscription of the connection.
    /// </param>
    public sealed record Nack(
        ulong QueueId, IReadOnlyList<OffsetRange> Ranges, bool Requeue, uint DelayMs, uint? SubscriptionId = null) : Request
    {
        /// <inheritdoc/>
        public override ApiKey ApiKey => ApiKey.Nack;

        /// <inheritdoc/>
        public override void Write(Writer w)
        {
            w.U64(QueueId);
            PutRanges(w, Ranges);
            w.Bool(Requeue).U32(DelayMs);
            if (SubscriptionId is uint id)
            {
                var v = new Writer();
                v.U32(id);
                w.Tags(new[] { new Tag(TagNackSubscription, ByteString.CopyOf(v.ToByteArray())) });
            }
            else
            {
                w.NoTags();
            }
        }

        internal static Nack Read(Reader r)
        {
            ulong queueId = r.U64();
            List<OffsetRange> ranges = GetRanges(r);
            bool requeue = r.Bool();
            uint delayMs = r.U32();
            uint? subscription = null;
            foreach (Tag t in r.Tags())
            {
                if (t.Number == TagNackSubscription)
                {
                    var vr = new Reader(t.Value.ToByteArray());
                    subscription = vr.U32();
                    vr.Finish();
                }
            }
            return new Nack(queueId, ranges, requeue, delayMs, subscription);
        }
    }

    /// <summary>Ends a subscription.</summary>
    /// <param name="SubscriptionId">The subscription.</param>
    public sealed record Unsubscribe(uint SubscriptionId) : Request
    {
        /// <inheritdoc/>
        public override ApiKey ApiKey => ApiKey.Unsubscribe;

        /// <inheritdoc/>
        public override void Write(Writer w) => w.U32(SubscriptionId).NoTags();

        internal static Unsubscribe Read(Reader r)
        {
            var x = new Unsubscribe(r.U32());
            r.Tags();
            return x;
        }
    }

    /// <summary>Joins, stays in or leaves a consumer group.</summary>
    /// <param name="GroupId">The group.</param>
    /// <param name="MemberId">The member; empty to join.</param>
    /// <param name="MemberEpoch">The member's epoch; 0 to join, -1 to leave.</param>
    /// <param name="RebalanceTimeoutMs">How long the member may take to release partitions.</param>
    /// <param name="Subscribed">The subscribed stream ids (on joining), or <c>null</c>.</param>
    /// <param name="Owned">The partitions the member owns, or <c>null</c>.</param>
    /// <param name="Tenant">The tenant of the group id.</param>
    /// <param name="InstanceId">A static member's instance id (ADR 0072), or <c>null</c>.</param>
    /// <param name="SubscribedPattern">A subscription by regular expression (ADR 0073), or <c>null</c>.</param>
    public sealed record GroupHeartbeat(
        string GroupId,
        string MemberId,
        int MemberEpoch,
        uint RebalanceTimeoutMs,
        IReadOnlyList<ulong>? Subscribed,
        IReadOnlyList<TxnResource>? Owned,
        string Tenant = DefaultTenant,
        string? InstanceId = null,
        string? SubscribedPattern = null) : Request
    {
        /// <inheritdoc/>
        public override ApiKey ApiKey => ApiKey.GroupHeartbeat;

        /// <inheritdoc/>
        public override void Write(Writer w)
        {
            w.String(GroupId).String(MemberId).I32(MemberEpoch).U32(RebalanceTimeoutMs);
            w.Bool(Subscribed is not null);
            if (Subscribed is not null)
            {
                w.Array(Subscribed, (w1, id) => w1.U64(id));
            }
            PutOptResources(w, Owned);
            var tags = new List<Tag>();
            if (DefaultTenant != Tenant)
            {
                tags.Add(StringTag(TagTenant, Tenant));
            }
            if (InstanceId is not null)
            {
                tags.Add(StringTag(TagInstance, InstanceId));
            }
            if (SubscribedPattern is not null)
            {
                tags.Add(StringTag(TagPattern, SubscribedPattern));
            }
            if (tags.Count == 0)
            {
                w.NoTags();
            }
            else
            {
                w.Tags(tags);
            }
        }

        internal static GroupHeartbeat Read(Reader r)
        {
            string groupId = r.String();
            string memberId = r.String();
            int epoch = r.I32();
            uint timeout = r.U32();
            List<ulong>? subscribed = r.Bool() ? r.Array(8, r1 => r1.U64()) : null;
            List<TxnResource>? owned = GetOptResources(r);
            string tenant = DefaultTenant;
            string? instanceId = null;
            string? pattern = null;
            foreach (Tag t in r.Tags())
            {
                if (t.Number is TagTenant or TagInstance or TagPattern)
                {
                    var vr = new Reader(t.Value.ToByteArray());
                    string v = vr.String();
                    vr.Finish();
                    if (t.Number == TagTenant)
                    {
                        tenant = v;
                    }
                    else if (t.Number == TagInstance)
                    {
                        instanceId = v;
                    }
                    else
                    {
                        pattern = v;
                    }
                }
            }
            return new GroupHeartbeat(groupId, memberId, epoch, timeout, subscribed, owned, tenant, instanceId, pattern);
        }
    }

    /// <summary>Commits a group's offsets.</summary>
    /// <param name="GroupId">The group.</param>
    /// <param name="MemberId">The member.</param>
    /// <param name="MemberEpoch">The member's epoch.</param>
    /// <param name="Resources">The offsets.</param>
    /// <param name="Tenant">The tenant of the group id.</param>
    public sealed record CommitOffsets(
        string GroupId, string MemberId, int MemberEpoch, IReadOnlyList<OffsetCommitResource> Resources, string Tenant = DefaultTenant)
        : Request
    {
        /// <inheritdoc/>
        public override ApiKey ApiKey => ApiKey.CommitOffsets;

        /// <inheritdoc/>
        public override void Write(Writer w)
        {
            w.String(GroupId).String(MemberId).I32(MemberEpoch);
            PutCommits(w, Resources);
            PutTenant(w, Tenant);
        }

        internal static CommitOffsets Read(Reader r) =>
            new(r.String(), r.String(), r.I32(), GetCommits(r), GetTenant(r));
    }

    /// <summary>Reads a group's committed offsets.</summary>
    /// <param name="GroupId">The group.</param>
    /// <param name="RequireStable">Wait for offsets an open transaction holds.</param>
    /// <param name="Resources">The partitions to read.</param>
    /// <param name="Tenant">The tenant of the group id.</param>
    public sealed record OffsetFetch(
        string GroupId, bool RequireStable, IReadOnlyList<TxnResource> Resources, string Tenant = DefaultTenant) : Request
    {
        /// <inheritdoc/>
        public override ApiKey ApiKey => ApiKey.OffsetFetch;

        /// <inheritdoc/>
        public override void Write(Writer w)
        {
            w.String(GroupId).Bool(RequireStable);
            PutTxnResources(w, Resources);
            PutTenant(w, Tenant);
        }

        internal static OffsetFetch Read(Reader r) => new(r.String(), r.Bool(), GetTxnResources(r), GetTenant(r));
    }

    /// <summary>Commits a group's offsets within a transaction.</summary>
    /// <param name="TxnId">The transactional id.</param>
    /// <param name="ProducerId">The producer.</param>
    /// <param name="ProducerEpoch">Its epoch.</param>
    /// <param name="GroupId">The group.</param>
    /// <param name="MemberId">The member.</param>
    /// <param name="MemberEpoch">The member's epoch.</param>
    /// <param name="Resources">The offsets.</param>
    /// <param name="Tenant">The tenant of the ids.</param>
    public sealed record AddOffsetsToTxn(
        string TxnId,
        ulong ProducerId,
        ushort ProducerEpoch,
        string GroupId,
        string MemberId,
        int MemberEpoch,
        IReadOnlyList<OffsetCommitResource> Resources,
        string Tenant = DefaultTenant) : Request
    {
        /// <inheritdoc/>
        public override ApiKey ApiKey => ApiKey.AddOffsetsToTxn;

        /// <inheritdoc/>
        public override void Write(Writer w)
        {
            w.String(TxnId).U64(ProducerId).U16(ProducerEpoch).String(GroupId).String(MemberId).I32(MemberEpoch);
            PutCommits(w, Resources);
            PutTenant(w, Tenant);
        }

        internal static AddOffsetsToTxn Read(Reader r) =>
            new(r.String(), r.U64(), r.U16(), r.String(), r.String(), r.I32(), GetCommits(r), GetTenant(r));
    }

    /// <summary>Creates a stream (admin).</summary>
    /// <param name="Name">The name.</param>
    /// <param name="Tenant">The tenant.</param>
    /// <param name="Partitions">How many partitions.</param>
    /// <param name="Replication">How many replicas of each.</param>
    /// <param name="Configs">Settings.</param>
    public sealed record CreateStream(string Name, string Tenant, uint Partitions, byte Replication, IReadOnlyList<Config> Configs)
        : Request
    {
        /// <inheritdoc/>
        public override ApiKey ApiKey => ApiKey.CreateStream;

        /// <inheritdoc/>
        public override void Write(Writer w)
        {
            w.String(Name).String(Tenant).U32(Partitions).U8(Replication);
            PutConfigs(w, Configs);
            w.NoTags();
        }

        internal static CreateStream Read(Reader r)
        {
            var x = new CreateStream(r.String(), r.String(), r.U32(), r.U8(), GetConfigs(r));
            r.Tags();
            return x;
        }
    }

    /// <summary>Creates a queue (admin).</summary>
    /// <param name="Name">The name.</param>
    /// <param name="Tenant">The tenant.</param>
    /// <param name="PriorityLevels">0, or 2 to 10 priority levels.</param>
    /// <param name="SingleActive">Deliver to one subscription at a time.</param>
    /// <param name="Dlq">The dead-letter queue, or <c>null</c>.</param>
    /// <param name="Replication">How many replicas.</param>
    /// <param name="Configs">Settings.</param>
    public sealed record CreateQueue(
        string Name,
        string Tenant,
        byte PriorityLevels,
        bool SingleActive,
        string? Dlq,
        byte Replication,
        IReadOnlyList<Config> Configs) : Request
    {
        /// <inheritdoc/>
        public override ApiKey ApiKey => ApiKey.CreateQueue;

        /// <inheritdoc/>
        public override void Write(Writer w)
        {
            w.String(Name).String(Tenant).U8(PriorityLevels).Bool(SingleActive).OptString(Dlq).U8(Replication);
            PutConfigs(w, Configs);
            w.NoTags();
        }

        internal static CreateQueue Read(Reader r)
        {
            var x = new CreateQueue(r.String(), r.String(), r.U8(), r.Bool(), r.OptString(), r.U8(), GetConfigs(r));
            r.Tags();
            return x;
        }
    }

    /// <summary>Declares an exchange (admin).</summary>
    /// <param name="Name">The name.</param>
    /// <param name="Tenant">The tenant.</param>
    /// <param name="ExchangeType">See <see cref="Messages.ExchangeType"/>.</param>
    /// <param name="Configs">Settings.</param>
    public sealed record DeclareExchange(string Name, string Tenant, byte ExchangeType, IReadOnlyList<Config> Configs) : Request
    {
        /// <inheritdoc/>
        public override ApiKey ApiKey => ApiKey.DeclareExchange;

        /// <inheritdoc/>
        public override void Write(Writer w)
        {
            w.String(Name).String(Tenant).U8(ExchangeType);
            PutConfigs(w, Configs);
            w.NoTags();
        }

        internal static DeclareExchange Read(Reader r)
        {
            var x = new DeclareExchange(r.String(), r.String(), r.U8(), GetConfigs(r));
            r.Tags();
            return x;
        }
    }

    /// <summary>Binds a queue to an exchange (admin).</summary>
    /// <param name="ExchangeId">The exchange.</param>
    /// <param name="QueueId">The queue.</param>
    /// <param name="BindingKey">Matched against the routing key.</param>
    /// <param name="HeaderMatch">Headers to match (headers exchange).</param>
    /// <param name="MatchAll">All headers must match, or any one.</param>
    public sealed record Bind(
        ulong ExchangeId, ulong QueueId, string BindingKey, IReadOnlyList<HeaderMatch> HeaderMatch, bool MatchAll) : Request
    {
        /// <inheritdoc/>
        public override ApiKey ApiKey => ApiKey.Bind;

        /// <inheritdoc/>
        public override void Write(Writer w) => WriteBinding(w, ExchangeId, QueueId, BindingKey, HeaderMatch, MatchAll);

        internal static Bind Read(Reader r)
        {
            var x = new Bind(r.U64(), r.U64(), r.String(), ReadHeaderMatches(r), r.Bool());
            r.Tags();
            return x;
        }
    }

    /// <summary>Removes a binding (admin).</summary>
    /// <param name="ExchangeId">The exchange.</param>
    /// <param name="QueueId">The queue.</param>
    /// <param name="BindingKey">Matched against the routing key.</param>
    /// <param name="HeaderMatch">Headers to match (headers exchange).</param>
    /// <param name="MatchAll">All headers must match, or any one.</param>
    public sealed record Unbind(
        ulong ExchangeId, ulong QueueId, string BindingKey, IReadOnlyList<HeaderMatch> HeaderMatch, bool MatchAll) : Request
    {
        /// <inheritdoc/>
        public override ApiKey ApiKey => ApiKey.Unbind;

        /// <inheritdoc/>
        public override void Write(Writer w) => WriteBinding(w, ExchangeId, QueueId, BindingKey, HeaderMatch, MatchAll);

        internal static Unbind Read(Reader r)
        {
            var x = new Unbind(r.U64(), r.U64(), r.String(), ReadHeaderMatches(r), r.Bool());
            r.Tags();
            return x;
        }
    }

    private static void WriteBinding(
        Writer w, ulong exchangeId, ulong queueId, string key, IReadOnlyList<HeaderMatch> headers, bool matchAll)
    {
        w.U64(exchangeId).U64(queueId).String(key);
        w.Array(headers, HeaderMatch.Write);
        w.Bool(matchAll).NoTags();
    }

    private static List<HeaderMatch> ReadHeaderMatches(Reader r) => r.Array(5, HeaderMatch.Read);

    /// <summary>Deletes a resource created at runtime (admin).</summary>
    /// <param name="ResourceId">The resource.</param>
    /// <param name="IfEmpty">Only if it holds nothing (ADR 0063).</param>
    public sealed record DeleteResource(ulong ResourceId, bool IfEmpty) : Request
    {
        /// <inheritdoc/>
        public override ApiKey ApiKey => ApiKey.DeleteResource;

        /// <inheritdoc/>
        public override void Write(Writer w) => w.U64(ResourceId).Bool(IfEmpty).NoTags();

        internal static DeleteResource Read(Reader r)
        {
            var x = new DeleteResource(r.U64(), r.Bool());
            r.Tags();
            return x;
        }
    }

    /// <summary>Pins a partition's leader to one of its voters, or unpins it (cluster admin, ADR 0065).</summary>
    /// <param name="ResourceId">The resource.</param>
    /// <param name="Partition">The partition.</param>
    /// <param name="NodeId">The node to pin to; 0 to unpin.</param>
    public sealed record MoveLeader(ulong ResourceId, uint Partition, ulong NodeId) : Request
    {
        /// <inheritdoc/>
        public override ApiKey ApiKey => ApiKey.MoveLeader;

        /// <inheritdoc/>
        public override void Write(Writer w) => w.U64(ResourceId).U32(Partition).U64(NodeId).NoTags();

        internal static MoveLeader Read(Reader r)
        {
            var x = new MoveLeader(r.U64(), r.U32(), r.U64());
            r.Tags();
            return x;
        }
    }

    /// <summary>
    /// Places a partition of a stream or queue created at runtime on the named nodes (cluster admin, ADR 0115), as
    /// Kafka's partition reassignment does; rebalancing then leaves it there and only a drain moves it. No voters
    /// release it. Answered with <see cref="Response.Admin"/>.
    /// </summary>
    /// <param name="ResourceId">The stream or queue.</param>
    /// <param name="Partition">The partition (0 for a queue).</param>
    /// <param name="Voters">The nodes to hold it, distinct; empty to release it.</param>
    public sealed record ReassignPartition(ulong ResourceId, uint Partition, IReadOnlyList<ulong> Voters) : Request
    {
        /// <inheritdoc/>
        public override ApiKey ApiKey => ApiKey.ReassignPartition;

        /// <inheritdoc/>
        public override void Write(Writer w) =>
            w.U64(ResourceId).U32(Partition).Array(Voters, (w1, v) => w1.U64(v)).NoTags();

        internal static ReassignPartition Read(Reader r)
        {
            var x = new ReassignPartition(r.U64(), r.U32(), r.Array(8, r1 => r1.U64()));
            r.Tags();
            return x;
        }
    }

    /// <summary>Publishes messages through exchanges; the node routes (ADR 0079).</summary>
    /// <param name="TxnId">Must be <c>null</c>.</param>
    /// <param name="TimeoutMs">How long the node waits for each queue.</param>
    /// <param name="Entries">The messages.</param>
    public sealed record Publish(string? TxnId, uint TimeoutMs, IReadOnlyList<PublishEntry> Entries) : Request
    {
        /// <inheritdoc/>
        public override ApiKey ApiKey => ApiKey.Publish;

        /// <inheritdoc/>
        public override void Write(Writer w)
        {
            w.OptString(TxnId).U32(TimeoutMs);
            w.Array(Entries, (w1, e) =>
            {
                w1.U64(e.ExchangeId).String(e.RoutingKey).Bool(e.Mandatory).Bytes(e.Batch);
                w1.NoTags();
            });
            w.NoTags();
        }

        internal static Publish Read(Reader r)
        {
            string? txnId = r.OptString();
            uint timeout = r.U32();
            List<PublishEntry> entries = r.Array(15, r1 =>
            {
                var e = new PublishEntry(r1.U64(), r1.String(), r1.Bool(), r1.Bytes());
                r1.Tags();
                return e;
            });
            r.Tags();
            return new Publish(txnId, timeout, entries);
        }
    }

    /// <summary>Raises a runtime stream's partition count (tenant admin, ADR 0074).</summary>
    /// <param name="ResourceId">The stream.</param>
    /// <param name="Count">The new partition count.</param>
    public sealed record CreatePartitions(ulong ResourceId, uint Count) : Request
    {
        /// <inheritdoc/>
        public override ApiKey ApiKey => ApiKey.CreatePartitions;

        /// <inheritdoc/>
        public override void Write(Writer w) => w.U64(ResourceId).U32(Count).NoTags();

        internal static CreatePartitions Read(Reader r)
        {
            var x = new CreatePartitions(r.U64(), r.U32());
            r.Tags();
            return x;
        }
    }

    /// <summary>Ends a user's or group's sessions and refuses their tokens issued before a time (ADR 0070).</summary>
    /// <param name="SubjectKind">See <see cref="Messages.SubjectKind"/>.</param>
    /// <param name="Subject">The user or group.</param>
    /// <param name="BeforeMs">Tokens issued before this time, in milliseconds since the epoch, are refused.</param>
    public sealed record RevokeSessions(byte SubjectKind, string Subject, ulong BeforeMs) : Request
    {
        /// <inheritdoc/>
        public override ApiKey ApiKey => ApiKey.RevokeSessions;

        /// <inheritdoc/>
        public override void Write(Writer w) => w.U8(SubjectKind).String(Subject).U64(BeforeMs).NoTags();

        internal static RevokeSessions Read(Reader r)
        {
            var x = new RevokeSessions(r.U8(), r.String(), r.U64());
            r.Tags();
            return x;
        }
    }

    /// <summary>
    /// <c>CreateToken</c> (66): records an access token (ADR 0133). The client draws the secret and sends only its
    /// SHA-256, so no node ever sees it. Answered with <see cref="Response.CreateToken"/>.
    /// </summary>
    /// <param name="Name">A label for the owner's own use, 1 to 64 bytes.</param>
    /// <param name="Owner">The user the token acts as; empty for the caller (only a cluster admin names someone else).</param>
    /// <param name="Lifetime">The lifetime's code (see <see cref="Lotse.Auth.TokenLifetime"/>): 1 is 7 days, 2 is 30, 3 is 90, 4 is 180, 5 is 365.</param>
    /// <param name="SecretHash">SHA-256 of the 32 secret bytes; the node checks that it is 32 bytes, the codec does not.</param>
    public sealed record CreateToken(string Name, string Owner, byte Lifetime, ByteString SecretHash) : Request
    {
        /// <inheritdoc/>
        public override ApiKey ApiKey => ApiKey.CreateToken;

        /// <inheritdoc/>
        public override void Write(Writer w) => w.String(Name).String(Owner).U8(Lifetime).Bytes(SecretHash).NoTags();

        internal static CreateToken Read(Reader r)
        {
            var x = new CreateToken(r.String(), r.String(), r.U8(), r.Bytes());
            r.Tags();
            return x;
        }
    }

    /// <summary>
    /// <c>DescribeTokens</c> (67): lists access tokens, never their secrets (ADR 0133). A user sees their own; a cluster
    /// admin or viewer sees all. Answered with <see cref="Response.DescribeTokens"/>.
    /// </summary>
    /// <param name="Owner">Only this owner's tokens, or <c>null</c> for all the asker may see.</param>
    public sealed record DescribeTokens(string? Owner) : Request
    {
        /// <inheritdoc/>
        public override ApiKey ApiKey => ApiKey.DescribeTokens;

        /// <inheritdoc/>
        public override void Write(Writer w) => w.OptString(Owner).NoTags();

        internal static DescribeTokens Read(Reader r)
        {
            var x = new DescribeTokens(r.OptString());
            r.Tags();
            return x;
        }
    }

    /// <summary>
    /// <c>RevokeToken</c> (68): ends an access token by id (ADR 0133); every node ends the sessions it opened. Answered
    /// with <see cref="Response.Admin"/>.
    /// </summary>
    /// <param name="Id">The token's id.</param>
    public sealed record RevokeToken(ulong Id) : Request
    {
        /// <inheritdoc/>
        public override ApiKey ApiKey => ApiKey.RevokeToken;

        /// <inheritdoc/>
        public override void Write(Writer w) => w.U64(Id).NoTags();

        internal static RevokeToken Read(Reader r)
        {
            var x = new RevokeToken(r.U64());
            r.Tags();
            return x;
        }
    }

    /// <summary>
    /// <c>AlterQuota</c> (69): sets or removes a storage limit (ADR 0147). Answered with <see cref="Response.Admin"/>.
    /// </summary>
    /// <param name="Tenant">The tenant.</param>
    /// <param name="Prefix">A name prefix; empty for the tenant's own limit.</param>
    /// <param name="Bytes">The limit in bytes, every replica counted; <c>null</c> removes it.</param>
    public sealed record AlterQuota(string Tenant, string Prefix, ulong? Bytes) : Request
    {
        /// <inheritdoc/>
        public override ApiKey ApiKey => ApiKey.AlterQuota;

        /// <inheritdoc/>
        public override void Write(Writer w)
        {
            w.String(Tenant).String(Prefix);
            w.Bool(Bytes.HasValue);
            if (Bytes.HasValue)
            {
                w.U64(Bytes.Value);
            }
            w.NoTags();
        }

        internal static AlterQuota Read(Reader r)
        {
            string tenant = r.String();
            string prefix = r.String();
            ulong? bytes = r.Bool() ? r.U64() : null;
            var x = new AlterQuota(tenant, prefix, bytes);
            r.Tags();
            return x;
        }
    }

    /// <summary>
    /// <c>DeleteGroups</c> (77): deletes consumer groups that have no members, each with its committed offsets (ADR
    /// 0154). Needs the consumer role on every group and cluster version 0.5. Answered with
    /// <see cref="Response.DeleteGroups"/>.
    /// </summary>
    /// <param name="GroupIds">The groups.</param>
    /// <param name="Tenant">The tenant the group ids live in (sent as a tag, absent for <c>default</c>).</param>
    public sealed record DeleteGroups(IReadOnlyList<string> GroupIds, string Tenant = DefaultTenant) : Request
    {
        /// <inheritdoc/>
        public override ApiKey ApiKey => ApiKey.DeleteGroups;

        /// <inheritdoc/>
        public override void Write(Writer w)
        {
            w.Array(GroupIds, (w1, g) => w1.String(g));
            PutTenant(w, Tenant);
        }

        internal static DeleteGroups Read(Reader r)
        {
            List<string> groupIds = r.Array(2, r1 => r1.String());
            return new DeleteGroups(groupIds, GetTenant(r));
        }
    }

    /// <summary>
    /// <c>DeleteOffsets</c> (78): deletes a group's committed offsets of some partitions, only of streams no member of
    /// the group subscribes to (ADR 0154). Needs the consumer role on the group and each stream, and cluster version
    /// 0.5. Answered with <see cref="Response.DeleteOffsets"/>.
    /// </summary>
    /// <param name="GroupId">The group.</param>
    /// <param name="Resources">The partitions, per stream.</param>
    /// <param name="Tenant">The tenant the group id lives in (sent as a tag, absent for <c>default</c>).</param>
    public sealed record DeleteOffsets(string GroupId, IReadOnlyList<TxnResource> Resources, string Tenant = DefaultTenant)
        : Request
    {
        /// <inheritdoc/>
        public override ApiKey ApiKey => ApiKey.DeleteOffsets;

        /// <inheritdoc/>
        public override void Write(Writer w)
        {
            w.String(GroupId);
            PutTxnResources(w, Resources);
            PutTenant(w, Tenant);
        }

        internal static DeleteOffsets Read(Reader r)
        {
            string groupId = r.String();
            List<TxnResource> resources = GetTxnResources(r);
            return new DeleteOffsets(groupId, resources, GetTenant(r));
        }
    }

    /// <summary>
    /// <c>CreateAcls</c> (79): adds Kafka ACLs to a tenant, all in one change (ADR 0156). Needs an admin role of the
    /// whole tenant or a cluster admin's, and cluster version 0.5. Answered with <see cref="Response.Admin"/>.
    /// </summary>
    /// <param name="Tenant">The tenant.</param>
    /// <param name="Acls">The entries.</param>
    public sealed record CreateAcls(string Tenant, IReadOnlyList<AclBinding> Acls) : Request
    {
        /// <inheritdoc/>
        public override ApiKey ApiKey => ApiKey.CreateAcls;

        /// <inheritdoc/>
        public override void Write(Writer w)
        {
            w.String(Tenant);
            PutAcls(w, Acls);
            w.NoTags();
        }

        internal static CreateAcls Read(Reader r)
        {
            var x = new CreateAcls(r.String(), GetAcls(r));
            r.Tags();
            return x;
        }
    }

    /// <summary>
    /// <c>DescribeAcls</c> (80): a tenant's Kafka ACLs that a filter matches (ADR 0156). Needs the same role as
    /// <see cref="CreateAcls"/>. Answered with <see cref="Response.DescribeAcls"/>.
    /// </summary>
    /// <param name="Tenant">The tenant.</param>
    /// <param name="Filter">Which entries.</param>
    public sealed record DescribeAcls(string Tenant, AclFilter Filter) : Request
    {
        /// <inheritdoc/>
        public override ApiKey ApiKey => ApiKey.DescribeAcls;

        /// <inheritdoc/>
        public override void Write(Writer w)
        {
            w.String(Tenant);
            AclFilter.Write(w, Filter);
            w.NoTags();
        }

        internal static DescribeAcls Read(Reader r)
        {
            var x = new DescribeAcls(r.String(), AclFilter.Read(r));
            r.Tags();
            return x;
        }
    }

    /// <summary>
    /// <c>DeleteAcls</c> (81): removes a tenant's Kafka ACLs that any of the filters matches, all in one change (ADR
    /// 0156). Needs the same role and cluster version as <see cref="CreateAcls"/>. Answered with
    /// <see cref="Response.DeleteAcls"/>.
    /// </summary>
    /// <param name="Tenant">The tenant.</param>
    /// <param name="Filters">The filters.</param>
    public sealed record DeleteAcls(string Tenant, IReadOnlyList<AclFilter> Filters) : Request
    {
        /// <inheritdoc/>
        public override ApiKey ApiKey => ApiKey.DeleteAcls;

        /// <inheritdoc/>
        public override void Write(Writer w)
        {
            w.String(Tenant);
            w.Array(Filters, AclFilter.Write);
            w.NoTags();
        }

        internal static DeleteAcls Read(Reader r)
        {
            var x = new DeleteAcls(r.String(), r.Array(AclFilter.MinSize, AclFilter.Read));
            r.Tags();
            return x;
        }
    }

    /// <summary>
    /// <c>DeleteRecords</c> (82): moves stream partitions' log starts forward (ADR 0161), each on its partition's
    /// leader, which answers once its log-start batch applied. Needs the tenant admin role (or a Kafka ACL
    /// <c>Delete</c> on the stream) and cluster version 0.5. Answered with <see cref="Response.DeleteRecords"/>.
    /// </summary>
    /// <param name="Resources">The partitions, per stream.</param>
    /// <param name="TimeoutMs">How long the leader waits for its batch to apply.</param>
    public sealed record DeleteRecords(IReadOnlyList<DeleteRecordsResource> Resources, uint TimeoutMs) : Request
    {
        /// <inheritdoc/>
        public override ApiKey ApiKey => ApiKey.DeleteRecords;

        /// <inheritdoc/>
        public override void Write(Writer w)
        {
            w.Array(Resources, (w1, res) =>
            {
                w1.U64(res.ResourceId);
                w1.Array(res.Partitions, (w2, p) => w2.U32(p.Partition).I64(p.Offset).NoTags());
                w1.NoTags();
            });
            w.U32(TimeoutMs).NoTags();
        }

        internal static DeleteRecords Read(Reader r)
        {
            List<DeleteRecordsResource> resources = r.Array(10, r1 =>
            {
                ulong resourceId = r1.U64();
                List<DeleteRecordsPartition> partitions = r1.Array(13, r2 =>
                {
                    var p = new DeleteRecordsPartition(r2.U32(), r2.I64());
                    r2.Tags();
                    return p;
                });
                r1.Tags();
                return new DeleteRecordsResource(resourceId, partitions);
            });
            var x = new DeleteRecords(resources, r.U32());
            r.Tags();
            return x;
        }
    }

    /// <summary>
    /// <c>AlterGroupConfigs</c> (83): sets and removes a group's Kafka group configs, all in one change. Needs the tenant
    /// admin role on the group's name (or a Kafka ACL <c>AlterConfigs</c> on the group) and cluster version 0.5. Answered
    /// with <see cref="Response.Admin"/> once applied or, with <paramref name="ValidateOnly"/>, once checked.
    /// </summary>
    /// <param name="Group">The group.</param>
    /// <param name="Set">Configs to set.</param>
    /// <param name="Delete">Configs to return to their default.</param>
    /// <param name="ValidateOnly">Check the change as if it were made, and make nothing.</param>
    /// <param name="Tenant">The tenant the group id lives in (sent as a tag, absent for <c>default</c>).</param>
    public sealed record AlterGroupConfigs(
        string Group, IReadOnlyList<Config> Set, IReadOnlyList<string> Delete, bool ValidateOnly, string Tenant = DefaultTenant)
        : Request
    {
        /// <inheritdoc/>
        public override ApiKey ApiKey => ApiKey.AlterGroupConfigs;

        /// <inheritdoc/>
        public override void Write(Writer w)
        {
            w.String(Group);
            PutConfigs(w, Set);
            w.Array(Delete, (w1, k) => w1.String(k)).Bool(ValidateOnly);
            PutTenant(w, Tenant);
        }

        internal static AlterGroupConfigs Read(Reader r) =>
            new(r.String(), GetConfigs(r), r.Array(2, r1 => r1.String()), r.Bool(), GetTenant(r));
    }

    /// <summary>
    /// <c>DescribeGroupConfigs</c> (84): the Kafka group configs in force for some groups. Needs a role that sees every
    /// group named (or a Kafka ACL <c>DescribeConfigs</c> on it), all or nothing. Answered with
    /// <see cref="Response.DescribeGroupConfigs"/>.
    /// </summary>
    /// <param name="Groups">The groups.</param>
    /// <param name="Tenant">The tenant the group ids live in (sent as a tag, absent for <c>default</c>).</param>
    public sealed record DescribeGroupConfigs(IReadOnlyList<string> Groups, string Tenant = DefaultTenant) : Request
    {
        /// <inheritdoc/>
        public override ApiKey ApiKey => ApiKey.DescribeGroupConfigs;

        /// <inheritdoc/>
        public override void Write(Writer w)
        {
            w.Array(Groups, (w1, g) => w1.String(g));
            PutTenant(w, Tenant);
        }

        internal static DescribeGroupConfigs Read(Reader r)
        {
            List<string> groups = r.Array(2, r1 => r1.String());
            return new DescribeGroupConfigs(groups, GetTenant(r));
        }
    }

    /// <summary>
    /// <c>ReadShareState</c> (85): between nodes only, here for the golden vectors: a share group's settled state on a
    /// partition. Answered with <see cref="Response.ReadShareState"/>.
    /// </summary>
    /// <param name="Group">The share group.</param>
    /// <param name="ResourceId">The stream.</param>
    /// <param name="Partition">The partition.</param>
    /// <param name="LeaderEpoch">The leader epoch the state is claimed for, or -1 to read only.</param>
    /// <param name="Tenant">The tenant the group id lives in (sent as a tag, absent for <c>default</c>).</param>
    public sealed record ReadShareState(
        string Group, ulong ResourceId, uint Partition, int LeaderEpoch, string Tenant = DefaultTenant) : Request
    {
        /// <inheritdoc/>
        public override ApiKey ApiKey => ApiKey.ReadShareState;

        /// <inheritdoc/>
        public override void Write(Writer w)
        {
            w.String(Group).U64(ResourceId).U32(Partition).I32(LeaderEpoch);
            PutTenant(w, Tenant);
        }

        internal static ReadShareState Read(Reader r) => new(r.String(), r.U64(), r.U32(), r.I32(), GetTenant(r));
    }

    /// <summary>
    /// <c>WriteShareState</c> (86): between nodes only, here for the golden vectors: sets a share group's settled state
    /// on a partition. Answered with <see cref="Response.Outcome"/>.
    /// </summary>
    /// <param name="Group">The share group.</param>
    /// <param name="ResourceId">The stream.</param>
    /// <param name="Partition">The partition.</param>
    /// <param name="LeaderEpoch">The writer's leader epoch.</param>
    /// <param name="StateEpoch">The state epoch.</param>
    /// <param name="WriteNumber">The write's number, higher than any the writer sent before at the same epochs.</param>
    /// <param name="StartOffset">The share-partition start offset; -1 for one not initialised.</param>
    /// <param name="Batches">The settled runs at or above the start, in order.</param>
    /// <param name="Tenant">The tenant the group id lives in (sent as a tag, absent for <c>default</c>).</param>
    public sealed record WriteShareState(
        string Group,
        ulong ResourceId,
        uint Partition,
        int LeaderEpoch,
        int StateEpoch,
        ulong WriteNumber,
        long StartOffset,
        IReadOnlyList<ShareStateBatch> Batches,
        string Tenant = DefaultTenant) : Request
    {
        /// <inheritdoc/>
        public override ApiKey ApiKey => ApiKey.WriteShareState;

        /// <inheritdoc/>
        public override void Write(Writer w)
        {
            w.String(Group).U64(ResourceId).U32(Partition).I32(LeaderEpoch).I32(StateEpoch);
            w.U64(WriteNumber).I64(StartOffset);
            PutShareBatches(w, Batches);
            PutTenant(w, Tenant);
        }

        internal static WriteShareState Read(Reader r) => new(
            r.String(), r.U64(), r.U32(), r.I32(), r.I32(), r.U64(), r.I64(), GetShareBatches(r), GetTenant(r));
    }

    /// <summary>
    /// <c>DescribeQuotas</c> (70): the storage limits and usage the asker may see (ADR 0147). Answered with
    /// <see cref="Response.DescribeQuotas"/>.
    /// </summary>
    /// <param name="Tenant">Only this tenant, or <c>null</c> for every tenant the asker may see.</param>
    public sealed record DescribeQuotas(string? Tenant) : Request
    {
        /// <inheritdoc/>
        public override ApiKey ApiKey => ApiKey.DescribeQuotas;

        /// <inheritdoc/>
        public override void Write(Writer w) => w.OptString(Tenant).NoTags();

        internal static DescribeQuotas Read(Reader r)
        {
            var x = new DescribeQuotas(r.OptString());
            r.Tags();
            return x;
        }
    }

    /// <summary>
    /// <c>AlterRate</c> (71): sets or removes a byte rate on each node (ADR 0148). Answered with <see cref="Response.Admin"/>.
    /// </summary>
    /// <param name="Tenant">The tenant.</param>
    /// <param name="Subject">A user or group in it; <c>null</c> for the tenant's own rate.</param>
    /// <param name="InBps">Bytes per second in; <c>null</c> for no limit that way.</param>
    /// <param name="OutBps">Bytes per second out; <c>null</c> for no limit that way. Both <c>null</c> removes the rate.</param>
    public sealed record AlterRate(string Tenant, SubjectRef? Subject, ulong? InBps, ulong? OutBps) : Request
    {
        /// <inheritdoc/>
        public override ApiKey ApiKey => ApiKey.AlterRate;

        /// <inheritdoc/>
        public override void Write(Writer w)
        {
            w.String(Tenant);
            PutOptSubject(w, Subject);
            PutOptU64(w, InBps);
            PutOptU64(w, OutBps);
            w.NoTags();
        }

        internal static AlterRate Read(Reader r)
        {
            string tenant = r.String();
            SubjectRef? subject = GetOptSubject(r);
            ulong? inBps = GetOptU64(r);
            var x = new AlterRate(tenant, subject, inBps, GetOptU64(r));
            r.Tags();
            return x;
        }
    }

    /// <summary>
    /// <c>AlterConnectionLimit</c> (72): sets or removes how many connections a principal may hold open on one node
    /// (ADR 0148). Answered with <see cref="Response.Admin"/>.
    /// </summary>
    /// <param name="Subject">A user or group; <c>null</c> for the default of every principal.</param>
    /// <param name="Max">The limit; <c>null</c> removes it.</param>
    public sealed record AlterConnectionLimit(SubjectRef? Subject, uint? Max) : Request
    {
        /// <inheritdoc/>
        public override ApiKey ApiKey => ApiKey.AlterConnectionLimit;

        /// <inheritdoc/>
        public override void Write(Writer w)
        {
            PutOptSubject(w, Subject);
            w.Bool(Max.HasValue).U32(Max ?? 0);
            w.NoTags();
        }

        internal static AlterConnectionLimit Read(Reader r)
        {
            SubjectRef? subject = GetOptSubject(r);
            bool some = r.Bool();
            uint max = r.U32();
            var x = new AlterConnectionLimit(subject, some ? max : (uint?)null);
            r.Tags();
            return x;
        }
    }

    /// <summary>
    /// <c>DescribeAudit</c> (74): audit events from <c>From</c> on, at most <c>Limit</c> (and at most 1,000 or 1 MiB),
    /// those that match every filter given (ADR 0149). Answered with <see cref="Response.DescribeAudit"/>.
    /// </summary>
    /// <param name="From">The offset to start at, or <c>null</c> for the log's start.</param>
    /// <param name="Limit">Records at most; 0 for the node's most.</param>
    /// <param name="Tenant">Only events of this tenant, or <c>null</c>.</param>
    /// <param name="Principal">Only events of this principal (<c>user:alice</c>), or <c>null</c>.</param>
    /// <param name="Kind">Only events of this kind (<c>change</c>, <c>sign_in</c>, ...), or <c>null</c>.</param>
    /// <param name="SinceMs">Only events at or after this time, ms since the Unix epoch, or <c>null</c>.</param>
    /// <param name="UntilMs">Only events before this time, ms since the Unix epoch, or <c>null</c>.</param>
    public sealed record DescribeAudit(
        ulong? From, uint Limit, string? Tenant, string? Principal, string? Kind, ulong? SinceMs, ulong? UntilMs) : Request
    {
        /// <inheritdoc/>
        public override ApiKey ApiKey => ApiKey.DescribeAudit;

        /// <inheritdoc/>
        public override void Write(Writer w)
        {
            PutOptU64(w, From);
            w.U32(Limit).OptString(Tenant).OptString(Principal).OptString(Kind);
            PutOptU64(w, SinceMs);
            PutOptU64(w, UntilMs);
            w.NoTags();
        }

        internal static DescribeAudit Read(Reader r)
        {
            ulong? from = GetOptU64(r);
            uint limit = r.U32();
            string? tenant = r.OptString();
            string? principal = r.OptString();
            string? kind = r.OptString();
            ulong? sinceMs = GetOptU64(r);
            var x = new DescribeAudit(from, limit, tenant, principal, kind, sinceMs, GetOptU64(r));
            r.Tags();
            return x;
        }
    }

    /// <summary>
    /// <c>DescribeLimits</c> (73): the rates and connection limits the asker may see, from any node (ADR 0148).
    /// Answered with <see cref="Response.DescribeLimits"/>.
    /// </summary>
    /// <param name="Tenant">Only this tenant's rates, or <c>null</c> for every tenant the asker may see.</param>
    public sealed record DescribeLimits(string? Tenant) : Request
    {
        /// <inheritdoc/>
        public override ApiKey ApiKey => ApiKey.DescribeLimits;

        /// <inheritdoc/>
        public override void Write(Writer w) => w.OptString(Tenant).NoTags();

        internal static DescribeLimits Read(Reader r)
        {
            var x = new DescribeLimits(r.OptString());
            r.Tags();
            return x;
        }
    }

    /// <summary>Adds a certificate to the cluster's revocation list.</summary>
    /// <param name="Issuer">SHA-256 of the issuer's DER name and authority key identifier (ADR 0096) (32 bytes).</param>
    /// <param name="Serial">The serial number, big-endian, as the certificate has it.</param>
    /// <param name="NotAfterMs">When the certificate stops being valid, in milliseconds since the epoch; the entry is dropped after that.</param>
    /// <param name="Reason">Why, for the people who read the list later; may be empty.</param>
    public sealed record RevokeCertificate(ByteString Issuer, ByteString Serial, ulong NotAfterMs, string Reason) : Request
    {
        /// <inheritdoc/>
        public override ApiKey ApiKey => ApiKey.RevokeCertificate;

        /// <inheritdoc/>
        public override void Write(Writer w) => w.Bytes(Issuer).Bytes(Serial).U64(NotAfterMs).String(Reason).NoTags();

        internal static RevokeCertificate Read(Reader r)
        {
            var x = new RevokeCertificate(r.Bytes(), r.Bytes(), r.U64(), r.String());
            r.Tags();
            return x;
        }
    }

    /// <summary>Asks for a certificate: a signing request the requester made, whose private key stays with them (ADR 0092).</summary>
    /// <param name="Principal">The principal the certificate will name: its common name.</param>
    /// <param name="Csr">A PKCS#10 certificate signing request in DER form.</param>
    public sealed record RequestCertificate(string Principal, ByteString Csr) : Request
    {
        /// <inheritdoc/>
        public override ApiKey ApiKey => ApiKey.RequestCertificate;

        /// <inheritdoc/>
        public override void Write(Writer w) => w.String(Principal).Bytes(Csr).NoTags();

        internal static RequestCertificate Read(Reader r)
        {
            var x = new RequestCertificate(r.String(), r.Bytes());
            r.Tags();
            return x;
        }
    }

    /// <summary>Lists the certificate requests (cluster admin, ADR 0092).</summary>
    public sealed record DescribeCertificateRequests : Request
    {
        /// <inheritdoc/>
        public override ApiKey ApiKey => ApiKey.DescribeCertificateRequests;

        /// <inheritdoc/>
        public override void Write(Writer w) => w.NoTags();

        internal static DescribeCertificateRequests Read(Reader r)
        {
            r.Tags();
            return new DescribeCertificateRequests();
        }
    }

    /// <summary>The CA holder records the certificate it signed for a request (ADR 0092).</summary>
    /// <param name="Id">The request it answers: SHA-256 of its signing request.</param>
    /// <param name="Certificate">The signed certificate, DER.</param>
    /// <param name="Issuer">SHA-256 of the issuer's DER name and authority key identifier (ADR 0096) (32 bytes).</param>
    /// <param name="Serial">The serial number, big-endian.</param>
    /// <param name="NotBeforeMs">First millisecond it is valid in.</param>
    /// <param name="NotAfterMs">Millisecond it stops being valid in.</param>
    public sealed record RecordCertificate(
        ByteString Id, ByteString Certificate, ByteString Issuer, ByteString Serial, ulong NotBeforeMs, ulong NotAfterMs) : Request
    {
        /// <inheritdoc/>
        public override ApiKey ApiKey => ApiKey.RecordCertificate;

        /// <inheritdoc/>
        public override void Write(Writer w) =>
            w.Bytes(Id).Bytes(Certificate).Bytes(Issuer).Bytes(Serial).U64(NotBeforeMs).U64(NotAfterMs).NoTags();

        internal static RecordCertificate Read(Reader r)
        {
            var x = new RecordCertificate(r.Bytes(), r.Bytes(), r.Bytes(), r.Bytes(), r.U64(), r.U64());
            r.Tags();
            return x;
        }
    }

    /// <summary>
    /// <c>DescribeSessions</c> (59): the open client sessions of the node it is sent to (ADR 0121). Cluster admins and
    /// cluster viewers get every session; anyone else the sessions made with their own name.
    /// </summary>
    public sealed record DescribeSessions : Request
    {
        /// <inheritdoc/>
        public override ApiKey ApiKey => ApiKey.DescribeSessions;

        /// <inheritdoc/>
        public override void Write(Writer w) => w.NoTags();

        internal static DescribeSessions Read(Reader r)
        {
            r.Tags();
            return new DescribeSessions();
        }
    }

    /// <summary>
    /// <c>AlterUpgrade</c> (64): changes a rolling upgrade (cluster admin, ADR 0127). Exactly one field is set; the
    /// others are <c>null</c>. Answered with <see cref="Response.Admin"/> once committed.
    /// </summary>
    /// <param name="Hold">Pause restart turns (<c>true</c>) or resume them (<c>false</c>); tag 0.</param>
    /// <param name="ReleaseTurn">Give back the turn this node holds; tag 1.</param>
    /// <param name="ClusterVersion">Raise the cluster version to this, <c>major &lt;&lt; 16 | minor</c>; tag 2.</param>
    public sealed record AlterUpgrade(bool? Hold = null, ulong? ReleaseTurn = null, uint? ClusterVersion = null) : Request
    {
        private const long TagHold = 0;
        private const long TagReleaseTurn = 1;
        private const long TagClusterVersion = 2;

        /// <inheritdoc/>
        public override ApiKey ApiKey => ApiKey.AlterUpgrade;

        /// <inheritdoc/>
        public override void Write(Writer w)
        {
            var tags = new List<Tag>();
            if (Hold is bool hold)
            {
                tags.Add(new Tag(TagHold, ByteString.CopyOf(new byte[] { hold ? (byte)1 : (byte)0 })));
            }
            if (ReleaseTurn is ulong node)
            {
                var v = new Writer();
                v.U64(node);
                tags.Add(new Tag(TagReleaseTurn, ByteString.CopyOf(v.ToByteArray())));
            }
            if (ClusterVersion is uint version)
            {
                var v = new Writer();
                v.U32(version);
                tags.Add(new Tag(TagClusterVersion, ByteString.CopyOf(v.ToByteArray())));
            }
            if (tags.Count == 0)
            {
                w.NoTags();
            }
            else
            {
                w.Tags(tags);
            }
        }

        internal static AlterUpgrade Read(Reader r)
        {
            bool? hold = null;
            ulong? release = null;
            uint? version = null;
            foreach (Tag t in r.Tags())
            {
                var vr = new Reader(t.Value.ToByteArray());
                if (t.Number == TagHold)
                {
                    hold = vr.U8() != 0;
                }
                else if (t.Number == TagReleaseTurn)
                {
                    release = vr.U64();
                }
                else if (t.Number == TagClusterVersion)
                {
                    version = vr.U32();
                }
                else
                {
                    continue; // from a newer version: skipped
                }
                vr.Finish();
            }
            return new AlterUpgrade(hold, release, version);
        }
    }

    /// <summary><c>DescribeUpgrade</c> (65): where a rolling upgrade stands (cluster admin or viewer, ADR 0127).</summary>
    public sealed record DescribeUpgrade : Request
    {
        /// <inheritdoc/>
        public override ApiKey ApiKey => ApiKey.DescribeUpgrade;

        /// <inheritdoc/>
        public override void Write(Writer w) => w.NoTags();

        internal static DescribeUpgrade Read(Reader r)
        {
            r.Tags();
            return new DescribeUpgrade();
        }
    }

    /// <summary>Lists the client certificates the cluster has seen or had revoked (cluster admin, ADR 0091).</summary>
    public sealed record DescribeCertificates : Request
    {
        /// <inheritdoc/>
        public override ApiKey ApiKey => ApiKey.DescribeCertificates;

        /// <inheritdoc/>
        public override void Write(Writer w) => w.NoTags();

        internal static DescribeCertificates Read(Reader r)
        {
            r.Tags();
            return new DescribeCertificates();
        }
    }

    /// <summary>
    /// A node reports client certificates it accepted. Internal: only broker nodes may send it, and the client has no
    /// method for it (ADR 0091). Answered with <see cref="Response.Admin"/>.
    /// </summary>
    /// <param name="Certificates">The certificates, at most a few hundred.</param>
    public sealed record RecordCertificates(IReadOnlyList<Messages.SeenCertificate> Certificates) : Request
    {
        /// <inheritdoc/>
        public override ApiKey ApiKey => ApiKey.RecordCertificates;

        /// <inheritdoc/>
        public override void Write(Writer w)
        {
            w.Array(Certificates, (w1, c) => w1.Bytes(c.Issuer).Bytes(c.Serial).String(c.Principal)
                .U64(c.NotBeforeMs).U64(c.NotAfterMs).U64(c.SeenMs));
            w.NoTags();
        }

        internal static RecordCertificates Read(Reader r)
        {
            // issuer, serial, principal: 4 + 4 + 2 bytes at least, then three u64
            List<Messages.SeenCertificate> certificates = r.Array(
                34, r1 => new Messages.SeenCertificate(r1.Bytes(), r1.Bytes(), r1.String(), r1.U64(), r1.U64(), r1.U64()));
            r.Tags();
            return new RecordCertificates(certificates);
        }
    }

    /// <summary>Purges a queue's ready messages, or moves a dead-letter queue's back (ADR 0064).</summary>
    /// <param name="Requeue"><c>true</c>: requeue (key 48); <c>false</c>: purge (key 47).</param>
    /// <param name="QueueId">The queue.</param>
    /// <param name="UpTo">0 for the first round, then the <c>up_to</c> the last answer gave.</param>
    public sealed record QueueAction(bool Requeue, ulong QueueId, ulong UpTo) : Request
    {
        /// <inheritdoc/>
        public override ApiKey ApiKey => Requeue ? ApiKey.Requeue : ApiKey.PurgeQueue;

        /// <inheritdoc/>
        public override void Write(Writer w) => w.U64(QueueId).U64(UpTo).NoTags();

        internal static QueueAction Read(Reader r, bool requeue)
        {
            var x = new QueueAction(requeue, r.U64(), r.U64());
            r.Tags();
            return x;
        }
    }

    /// <summary>Reads resources' settings (admin).</summary>
    /// <param name="ResourceIds">The resources.</param>
    public sealed record DescribeConfigs(IReadOnlyList<ulong> ResourceIds) : Request
    {
        /// <inheritdoc/>
        public override ApiKey ApiKey => ApiKey.DescribeConfigs;

        /// <inheritdoc/>
        public override void Write(Writer w) => w.Array(ResourceIds, (w1, id) => w1.U64(id)).NoTags();

        internal static DescribeConfigs Read(Reader r)
        {
            var x = new DescribeConfigs(r.Array(8, r1 => r1.U64()));
            r.Tags();
            return x;
        }
    }

    /// <summary>Changes a resource's settings (admin).</summary>
    /// <param name="ResourceId">The resource.</param>
    /// <param name="Set">Settings to set.</param>
    /// <param name="Delete">Settings to remove.</param>
    public sealed record AlterConfigs(ulong ResourceId, IReadOnlyList<Config> Set, IReadOnlyList<string> Delete) : Request
    {
        /// <inheritdoc/>
        public override ApiKey ApiKey => ApiKey.AlterConfigs;

        /// <inheritdoc/>
        public override void Write(Writer w)
        {
            w.U64(ResourceId);
            PutConfigs(w, Set);
            w.Array(Delete, (w1, k) => w1.String(k)).NoTags();
        }

        internal static AlterConfigs Read(Reader r)
        {
            var x = new AlterConfigs(r.U64(), GetConfigs(r), r.Array(2, r1 => r1.String()));
            r.Tags();
            return x;
        }
    }

    /// <summary>One node's metrics (admin).</summary>
    public sealed record DescribeMetrics : Request
    {
        /// <inheritdoc/>
        public override ApiKey ApiKey => ApiKey.DescribeMetrics;

        /// <inheritdoc/>
        public override void Write(Writer w) => w.NoTags();

        internal static DescribeMetrics Read(Reader r)
        {
            r.Tags();
            return new DescribeMetrics();
        }
    }

    /// <summary>Chooses a SASL mechanism.</summary>
    /// <param name="Mechanism">The mechanism's name.</param>
    public sealed record SaslHandshake(string Mechanism) : Request
    {
        /// <inheritdoc/>
        public override ApiKey ApiKey => ApiKey.SaslHandshake;

        /// <inheritdoc/>
        public override void Write(Writer w) => w.String(Mechanism).NoTags();

        internal static SaslHandshake Read(Reader r)
        {
            var x = new SaslHandshake(r.String());
            r.Tags();
            return x;
        }
    }

    /// <summary>One step of SASL authentication.</summary>
    /// <param name="AuthBytes">The mechanism's message.</param>
    public sealed record SaslAuthenticate(ByteString AuthBytes) : Request
    {
        /// <inheritdoc/>
        public override ApiKey ApiKey => ApiKey.SaslAuthenticate;

        /// <inheritdoc/>
        public override void Write(Writer w) => w.Bytes(AuthBytes).NoTags();

        internal static SaslAuthenticate Read(Reader r)
        {
            var x = new SaslAuthenticate(r.Bytes());
            r.Tags();
            return x;
        }
    }

    /// <summary>Sets or removes a user's SCRAM credential (admin).</summary>
    /// <param name="User">The user.</param>
    /// <param name="Credential">The SCRAM-SHA-512 credential to set, or <c>null</c> to remove the user's credentials.</param>
    /// <param name="Credential256">
    /// Tag 0: a SCRAM-SHA-256 credential beside it, with its own salt, for Kafka clients (ADR 0157); only with
    /// <paramref name="Credential"/>, <c>null</c> for none. A node keeps it from cluster version 0.5 and drops it before;
    /// without it, a SCRAM-SHA-256 credential the user had goes.
    /// </param>
    public sealed record AlterUser(string User, ScramCredentialData? Credential, ScramCredentialData? Credential256 = null)
        : Request
    {
        /// <summary>Tag 0: the SCRAM-SHA-256 credential (ADR 0157).</summary>
        internal const long TagCredential256 = 0;

        /// <inheritdoc/>
        public override ApiKey ApiKey => ApiKey.AlterUser;

        /// <inheritdoc/>
        public override void Write(Writer w)
        {
            w.String(User);
            if (Credential is null)
            {
                w.U8(0);
            }
            else
            {
                w.U8(1);
                WriteCredential(w, Credential);
            }
            if (Credential256 is null)
            {
                w.NoTags();
            }
            else
            {
                var v = new Writer();
                WriteCredential(v, Credential256);
                w.Tags(new[] { new Tag(TagCredential256, ByteString.CopyOf(v.ToByteArray())) });
            }
        }

        private static void WriteCredential(Writer w, ScramCredentialData c) =>
            w.U32(c.Iterations).Bytes(c.Salt).Bytes(c.StoredKey).Bytes(c.ServerKey);

        private static ScramCredentialData ReadCredential(Reader r) => new(r.U32(), r.Bytes(), r.Bytes(), r.Bytes());

        internal static AlterUser Read(Reader r)
        {
            string user = r.String();
            ScramCredentialData? credential;
            switch (r.U8())
            {
                case 0:
                    credential = null;
                    break;
                case 1:
                    credential = ReadCredential(r);
                    break;
                default:
                    throw DecodeException.Malformed("credential flag is neither 0 nor 1");
            }
            ScramCredentialData? credential256 = null;
            foreach (Tag t in r.Tags())
            {
                if (t.Number == TagCredential256)
                {
                    var vr = new Reader(t.Value.ToByteArray());
                    credential256 = ReadCredential(vr);
                    vr.Finish();
                }
            }
            return new AlterUser(user, credential, credential256);
        }
    }

    /// <summary>Lists the users with a SCRAM credential (admin).</summary>
    public sealed record DescribeUsers : Request
    {
        /// <inheritdoc/>
        public override ApiKey ApiKey => ApiKey.DescribeUsers;

        /// <inheritdoc/>
        public override void Write(Writer w) => w.NoTags();

        internal static DescribeUsers Read(Reader r)
        {
            r.Tags();
            return new DescribeUsers();
        }
    }

    /// <summary>Creates a tenant (cluster admin).</summary>
    /// <param name="Name">The name.</param>
    public sealed record CreateTenant(string Name) : Request
    {
        /// <inheritdoc/>
        public override ApiKey ApiKey => ApiKey.CreateTenant;

        /// <inheritdoc/>
        public override void Write(Writer w) => w.String(Name).NoTags();

        internal static CreateTenant Read(Reader r)
        {
            var x = new CreateTenant(r.String());
            r.Tags();
            return x;
        }
    }

    /// <summary>Deletes an empty tenant (cluster admin).</summary>
    /// <param name="Name">The name.</param>
    public sealed record DeleteTenant(string Name) : Request
    {
        /// <inheritdoc/>
        public override ApiKey ApiKey => ApiKey.DeleteTenant;

        /// <inheritdoc/>
        public override void Write(Writer w) => w.String(Name).NoTags();

        internal static DeleteTenant Read(Reader r)
        {
            var x = new DeleteTenant(r.String());
            r.Tags();
            return x;
        }
    }

    /// <summary>Lists tenants.</summary>
    public sealed record DescribeTenants : Request
    {
        /// <inheritdoc/>
        public override ApiKey ApiKey => ApiKey.DescribeTenants;

        /// <inheritdoc/>
        public override void Write(Writer w) => w.NoTags();

        internal static DescribeTenants Read(Reader r)
        {
            r.Tags();
            return new DescribeTenants();
        }
    }

    /// <summary>Adds and removes role bindings (cluster admin).</summary>
    /// <param name="Add">Bindings to add.</param>
    /// <param name="Remove">Bindings to remove.</param>
    public sealed record AlterRoleBindings(IReadOnlyList<RoleBinding> Add, IReadOnlyList<RoleBinding> Remove) : Request
    {
        /// <inheritdoc/>
        public override ApiKey ApiKey => ApiKey.AlterRoleBindings;

        /// <inheritdoc/>
        public override void Write(Writer w) => w.Array(Add, RoleBinding.Write).Array(Remove, RoleBinding.Write).NoTags();

        internal static AlterRoleBindings Read(Reader r)
        {
            var x = new AlterRoleBindings(
                r.Array(BindingMin, RoleBinding.Read), r.Array(BindingMin, RoleBinding.Read));
            r.Tags();
            return x;
        }
    }

    /// <summary>Lists role bindings (cluster admin).</summary>
    public sealed record DescribeRoleBindings : Request
    {
        /// <inheritdoc/>
        public override ApiKey ApiKey => ApiKey.DescribeRoleBindings;

        /// <inheritdoc/>
        public override void Write(Writer w) => w.NoTags();

        internal static DescribeRoleBindings Read(Reader r)
        {
            r.Tags();
            return new DescribeRoleBindings();
        }
    }

    /// <summary>Asks who the connection acts as.</summary>
    public sealed record WhoAmI : Request
    {
        /// <inheritdoc/>
        public override ApiKey ApiKey => ApiKey.WhoAmI;

        /// <inheritdoc/>
        public override void Write(Writer w) => w.NoTags();

        internal static WhoAmI Read(Reader r)
        {
            r.Tags();
            return new WhoAmI();
        }
    }

    /// <summary>Adds a node to the cluster (cluster admin).</summary>
    /// <param name="NodeId">The node's id.</param>
    /// <param name="Peer">Where the other nodes reach it.</param>
    /// <param name="Client">Where clients reach it.</param>
    public sealed record AddNode(ulong NodeId, string Peer, string Client) : Request
    {
        /// <inheritdoc/>
        public override ApiKey ApiKey => ApiKey.AddNode;

        /// <inheritdoc/>
        public override void Write(Writer w) => w.U64(NodeId).String(Peer).String(Client).NoTags();

        internal static AddNode Read(Reader r)
        {
            var x = new AddNode(r.U64(), r.String(), r.String());
            r.Tags();
            return x;
        }
    }

    /// <summary>Drains a node and then removes it (cluster admin).</summary>
    /// <param name="NodeId">The node's id.</param>
    public sealed record RemoveNode(ulong NodeId) : Request
    {
        /// <inheritdoc/>
        public override ApiKey ApiKey => ApiKey.RemoveNode;

        /// <inheritdoc/>
        public override void Write(Writer w) => w.U64(NodeId).NoTags();

        internal static RemoveNode Read(Reader r)
        {
            var x = new RemoveNode(r.U64());
            r.Tags();
            return x;
        }
    }

    /// <summary>Lists the cluster's nodes (cluster viewers).</summary>
    public sealed record DescribeNodes : Request
    {
        /// <inheritdoc/>
        public override ApiKey ApiKey => ApiKey.DescribeNodes;

        /// <inheritdoc/>
        public override void Write(Writer w) => w.NoTags();

        internal static DescribeNodes Read(Reader r)
        {
            r.Tags();
            return new DescribeNodes();
        }
    }

    /// <summary>
    /// Renews the client certificate the connection was made with, in its renewal window (ADR 0123). The metadata leader
    /// signs a certificate for the request's key, naming the principal the connection's certificate names, and records it.
    /// </summary>
    /// <param name="Csr">A PKCS#10 signing request in DER form, signed with the new key; its subject and extensions are ignored.</param>
    public sealed record RenewCertificate(ByteString Csr) : Request
    {
        /// <inheritdoc/>
        public override ApiKey ApiKey => ApiKey.RenewCertificate;

        /// <inheritdoc/>
        public override void Write(Writer w) => w.Bytes(Csr).NoTags();

        internal static RenewCertificate Read(Reader r)
        {
            var x = new RenewCertificate(r.Bytes());
            r.Tags();
            return x;
        }
    }
}
