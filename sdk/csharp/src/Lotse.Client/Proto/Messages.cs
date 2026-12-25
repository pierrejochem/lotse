using System;
using System.Collections.Generic;
using Lotse.Record;

namespace Lotse.Proto;

/// <summary>
/// The structures that requests and responses share or contain, and the constants their fields take. Each
/// structure has a <c>Write</c> and a <c>Read</c> for its fields in the layout the broker uses. The messages
/// themselves are the nested types of <see cref="Request"/> and <see cref="Response"/>.
/// </summary>
public static class Messages
{
    /// <summary>
    /// The offset of "no committed offset": <c>u64::MAX</c>. Offsets are <c>ulong</c> in this SDK, so this is
    /// <c>ulong.MaxValue</c>; <see cref="NoOffsetSigned"/> is the same bit pattern as a signed value.
    /// </summary>
    public const ulong NoOffset = ulong.MaxValue;

    /// <summary>The same value as <see cref="NoOffset"/> seen as a signed 64-bit integer: -1.</summary>
    public const long NoOffsetSigned = -1L;

    /// <summary>Buckets of the commit latency histogram: bucket <c>i</c> counts produces acknowledged in under <c>2^i</c> ms, the last all slower ones.</summary>
    public const int LatencyBuckets = 17;

    /// <summary>The tenant that always exists, and the one a request means when it names none.</summary>
    public const string DefaultTenant = "default";

    /// <summary>Tag number of the <see cref="LeaderHint"/> in a response.</summary>
    internal const long TagLeaderHint = 0;

    /// <summary>Tag number of the reason in a frame-level error.</summary>
    internal const long TagReason = 0;

    /// <summary>Tag of the tenant in a request that names a transactional or group id (ADR 0062).</summary>
    internal const long TagTenant = 1;

    /// <summary>Tag of a group member's instance id (ADR 0072).</summary>
    internal const long TagInstance = 2;

    /// <summary>Tag of a group member's subscription pattern (ADR 0073).</summary>
    internal const long TagPattern = 3;

    /// <summary>Tag of a subscription that asks to hear it became the single active consumer (ADR 0076).</summary>
    internal const long TagNotifyActive = 1;

    /// <summary>Tag of a subscription that waits as a standby, next to the leader hint (ADR 0076).</summary>
    internal const long TagStandby = 1;

    /// <summary>Tag of the consumer a subscription resumes (ADR 0109).</summary>
    internal const long TagResume = 2;

    /// <summary>Tag of the consumer id the leader gave a subscription (ADR 0109).</summary>
    internal const long TagConsumer = 2;

    /// <summary>Tag of the messages a resuming consumer holds (ADR 0112).</summary>
    internal const long TagHeld = 3;

    /// <summary>Tag of a transactional ack's producer id and epoch (ADR 0075).</summary>
    internal const long TagProducer = 2;

    /// <summary>Tag of the subscription a requeueing <c>Nack</c> came on (ADR 0106).</summary>
    internal const long TagNackSubscription = 0;

    /// <summary>Tag of a queue's ready messages per priority level and its subscriptions' states, in a <c>DescribeMetrics</c> answer (ADR 0120).</summary>
    internal const long TagQueueDetails = 3;

    /// <summary>Tag of each partition's oldest record and open transactions, in a <c>DescribeMetrics</c> answer (ADR 0122).</summary>
    internal const long TagPartitionDetails = 4;

    /// <summary>Tag of the bytes each queue consumer holds, in a <c>DescribeMetrics</c> answer (ADR 0122).</summary>
    internal const long TagInFlightBytes = 5;

    /// <summary>Tag of the node's free disk limit, in a <c>DescribeMetrics</c> answer (ADR 0122).</summary>
    internal const long TagDisk = 6;

    /// <summary>Tag of the Kafka share groups on the partitions the node leads or led, in a <c>DescribeMetrics</c> answer.</summary>
    internal const long TagShares = 7;

    /// <summary>The smallest <see cref="RoleBinding"/>: two flags and three empty strings.</summary>
    internal const int BindingMin = 1 + 2 + 1 + 2 + 2;

    // ---- constants ----

    /// <summary>Kinds of resources in a <see cref="ResourceMetadata"/>.</summary>
    public static class ResourceKind
    {
        /// <summary>A stream with partitions.</summary>
        public const byte Stream = 0;

        /// <summary>A queue: one partition, 0.</summary>
        public const byte Queue = 1;

        /// <summary>An exchange: routes into queues, has no partitions.</summary>
        public const byte Exchange = 2;
    }

    /// <summary>Types of exchanges.</summary>
    public static class ExchangeType
    {
        /// <summary>The binding key equals the routing key.</summary>
        public const byte Direct = 0;

        /// <summary><c>.</c>-separated words, <c>*</c> one word, <c>#</c> zero or more.</summary>
        public const byte Topic = 1;

        /// <summary>Every bound queue.</summary>
        public const byte Fanout = 2;

        /// <summary>By message headers.</summary>
        public const byte Headers = 3;
    }

    /// <summary>Isolation levels for a fetch.</summary>
    public static class Isolation
    {
        /// <summary>Everything up to the high watermark.</summary>
        public const byte Uncommitted = 0;

        /// <summary>Up to the last stable offset; aborted transactions are listed.</summary>
        public const byte Committed = 1;
    }

    /// <summary>What a <c>FindCoordinator</c> key names.</summary>
    public static class CoordinatorType
    {
        /// <summary>A consumer group.</summary>
        public const byte Group = 0;

        /// <summary>A producer (idempotent or transactional); the key is the transactional id, or empty.</summary>
        public const byte Producer = 1;
    }

    /// <summary>Where a setting, user, tenant or binding comes from.</summary>
    public static class ConfigSource
    {
        /// <summary>Not set: the default.</summary>
        public const byte Default = 0;

        /// <summary>Set at runtime.</summary>
        public const byte Dynamic = 1;

        /// <summary>From the node configuration; cannot be changed at runtime.</summary>
        public const byte Static = 2;
    }

    /// <summary>Kinds of subjects in a <see cref="RoleBinding"/>.</summary>
    public static class SubjectKind
    {
        /// <summary>A principal by name.</summary>
        public const byte User = 0;

        /// <summary>A group at the identity provider.</summary>
        public const byte Group = 1;
    }

    /// <summary>Roles in a <see cref="RoleBinding"/>.</summary>
    public static class Role
    {
        /// <summary>Everything, everywhere.</summary>
        public const byte ClusterAdmin = 0;

        /// <summary>Creating, changing, deleting and binding resources in a tenant, and what the roles below may.</summary>
        public const byte TenantAdmin = 1;

        /// <summary>Writing to resources.</summary>
        public const byte Producer = 2;

        /// <summary>Reading from resources.</summary>
        public const byte Consumer = 3;

        /// <summary>Seeing resources.</summary>
        public const byte Viewer = 4;

        /// <summary>Seeing everything, everywhere, and nothing else.</summary>
        public const byte ClusterViewer = 5;

        /// <summary>Reading the audit log, users, bindings and certificates, and what a cluster viewer sees (ADR 0149).</summary>
        public const byte ClusterAuditor = 6;
    }

    /// <summary>Kinds of principals in a <see cref="Response.WhoAmI"/>.</summary>
    public static class PrincipalKind
    {
        /// <summary>Not authenticated, on a node that does not require it: may do everything.</summary>
        public const byte Anonymous = 0;

        /// <summary>A broker node.</summary>
        public const byte Node = 1;

        /// <summary>A user or service.</summary>
        public const byte User = 2;
    }

    /// <summary>States of a node in a <see cref="NodeEntry"/>.</summary>
    public static class NodeState
    {
        /// <summary>Holds replicas; new ones may be placed on it.</summary>
        public const byte Active = 0;

        /// <summary>Its replicas are moving to other nodes; then it leaves.</summary>
        public const byte Draining = 1;
    }

    /// <summary>What <see cref="ListOffsetsPartition.Timestamp"/> may ask for besides a time.</summary>
    public static class ListOffsets
    {
        /// <summary>The offset after the last one a reader may see: the high watermark, or the last stable offset.</summary>
        public const long Latest = -1;

        /// <summary>The first offset still in the log.</summary>
        public const long Earliest = -2;
    }

    // ---- leader hint: a block of tagged fields ----

    /// <summary>Writes a leader hint as a block of tagged fields: tag 0 holds it, no hint is an empty block.</summary>
    internal static void PutHint(Writer w, LeaderHint? hint)
    {
        if (hint is null)
        {
            w.NoTags();
            return;
        }
        var v = new Writer();
        v.U32(hint.Leader);
        v.U64(hint.Term);
        w.Tags(new[] { new Tag(TagLeaderHint, ByteString.CopyOf(v.ToByteArray())) });
    }

    /// <summary>Reads a block of tagged fields and picks the leader hint out of it; other tags are skipped.</summary>
    internal static LeaderHint? GetHint(Reader r)
    {
        LeaderHint? hint = null;
        foreach (Tag t in r.Tags())
        {
            if (t.Number == TagLeaderHint)
            {
                var vr = new Reader(t.Value.ToByteArray());
                hint = new LeaderHint(vr.U32(), vr.U64());
                vr.Finish();
            }
        }
        return hint;
    }

    // ---- tenant of an id: a block of tagged fields ----

    /// <summary>A tag holding one string.</summary>
    internal static Tag StringTag(long tag, string value)
    {
        var v = new Writer();
        v.String(value);
        return new Tag(tag, ByteString.CopyOf(v.ToByteArray()));
    }

    /// <summary>Writes a request's tags: none in the default tenant, otherwise tag 1 holding the tenant.</summary>
    internal static void PutTenant(Writer w, string tenant)
    {
        if (DefaultTenant == tenant)
        {
            w.NoTags();
            return;
        }
        w.Tags(new[] { StringTag(TagTenant, tenant) });
    }

    /// <summary>Reads a request's tags and picks the tenant out of them; other tags are skipped.</summary>
    internal static string GetTenant(Reader r)
    {
        string tenant = DefaultTenant;
        foreach (Tag t in r.Tags())
        {
            if (t.Number == TagTenant)
            {
                var vr = new Reader(t.Value.ToByteArray());
                tenant = vr.String();
                vr.Finish();
            }
        }
        return tenant;
    }

    // ---- small shared structures ----

    /// <summary>A pair of strings, for settings.</summary>
    /// <param name="Key">The setting.</param>
    /// <param name="Value">Its value.</param>
    public sealed record Config(string Key, string Value)
    {
        internal static void Write(Writer w, Config c) => w.String(c.Key).String(c.Value);

        internal static Config Read(Reader r) => new(r.String(), r.String());
    }

    internal static void PutConfigs(Writer w, IReadOnlyList<Config> configs) => w.Array(configs, Config.Write);

    internal static List<Config> GetConfigs(Reader r) => r.Array(4, Config.Read);

    /// <summary>An offset range <c>[from, to)</c>, both <c>u64</c>.</summary>
    /// <param name="From">First offset.</param>
    /// <param name="To">Offset after the last.</param>
    public sealed record OffsetRange(ulong From, ulong To)
    {
        internal static void Write(Writer w, OffsetRange x) => w.U64(x.From).U64(x.To);

        internal static OffsetRange Read(Reader r) => new(r.U64(), r.U64());
    }

    internal static void PutRanges(Writer w, IReadOnlyList<OffsetRange> ranges) => w.Array(ranges, OffsetRange.Write);

    internal static List<OffsetRange> GetRanges(Reader r) => r.Array(16, OffsetRange.Read);

    /// <summary>A match on one header of a binding.</summary>
    /// <param name="Key">The header's name.</param>
    /// <param name="Value">The value to match, or <c>null</c> to match a header whose value is null.</param>
    public sealed record HeaderMatch(ByteString Key, ByteString? Value)
    {
        internal static void Write(Writer w, HeaderMatch h)
        {
            w.Bytes(h.Key);
            w.Bool(h.Value is not null);
            if (h.Value is not null)
            {
                w.Bytes(h.Value);
            }
        }

        internal static HeaderMatch Read(Reader r)
        {
            ByteString k = r.Bytes();
            return new HeaderMatch(k, r.Bool() ? r.Bytes() : null);
        }
    }

    // ---- partitions in requests and responses ----

    /// <summary>Partitions of one resource.</summary>
    /// <param name="ResourceId">The resource.</param>
    /// <param name="Partitions">Partition numbers.</param>
    public sealed record TxnResource(ulong ResourceId, IReadOnlyList<uint> Partitions)
    {
        internal static void Write(Writer w, TxnResource t)
        {
            w.U64(t.ResourceId);
            w.Array(t.Partitions, (w2, p) => w2.U32(p));
            w.NoTags();
        }

        internal static TxnResource Read(Reader r)
        {
            var t = new TxnResource(r.U64(), r.Array(4, r2 => r2.U32()));
            r.Tags();
            return t;
        }
    }

    internal static void PutTxnResources(Writer w, IReadOnlyList<TxnResource> resources) =>
        w.Array(resources, TxnResource.Write);

    internal static List<TxnResource> GetTxnResources(Reader r) => r.Array(10, TxnResource.Read);

    internal static void PutOptResources(Writer w, IReadOnlyList<TxnResource>? resources)
    {
        w.Bool(resources is not null);
        if (resources is not null)
        {
            PutTxnResources(w, resources);
        }
    }

    internal static List<TxnResource>? GetOptResources(Reader r) => r.Bool() ? GetTxnResources(r) : null;

    /// <summary>The outcome for one partition of a transaction or commit request.</summary>
    /// <param name="Partition">Partition number.</param>
    /// <param name="Error">The outcome.</param>
    public sealed record TxnPartitionResult(uint Partition, ErrorCode Error);

    /// <summary>Outcomes for one resource.</summary>
    /// <param name="ResourceId">The resource.</param>
    /// <param name="Partitions">Per partition.</param>
    public sealed record TxnResourceResult(ulong ResourceId, IReadOnlyList<TxnPartitionResult> Partitions)
    {
        internal static void Write(Writer w, TxnResourceResult t)
        {
            w.U64(t.ResourceId);
            w.Array(t.Partitions, (w2, p) =>
            {
                w2.U32(p.Partition);
                w2.U16(p.Error.Code);
                w2.NoTags();
            });
            w.NoTags();
        }

        internal static TxnResourceResult Read(Reader r)
        {
            ulong id = r.U64();
            List<TxnPartitionResult> partitions = r.Array(7, r2 =>
            {
                var p = new TxnPartitionResult(r2.U32(), new ErrorCode(r2.U16()));
                r2.Tags();
                return p;
            });
            r.Tags();
            return new TxnResourceResult(id, partitions);
        }
    }

    internal static void PutTxnResults(Writer w, IReadOnlyList<TxnResourceResult> results) =>
        w.Array(results, TxnResourceResult.Write);

    internal static List<TxnResourceResult> GetTxnResults(Reader r) => r.Array(10, TxnResourceResult.Read);

    // ---- Kafka ACLs (ADR 0156) ----

    /// <summary>The codes an <see cref="AclFilter"/> takes besides a value.</summary>
    public static class AclCode
    {
        /// <summary>Any value of the field.</summary>
        public const byte Any = 1;

        /// <summary>In a filter's pattern type: every literal, <c>*</c> or prefixed entry that covers its resource name.</summary>
        public const byte Match = 2;
    }

    /// <summary>One Kafka ACL entry, each field as Kafka numbers it (ADR 0156).</summary>
    /// <param name="ResourceType">Topic 2, Group 3, Cluster 4, TransactionalId 5, DelegationToken 6.</param>
    /// <param name="ResourceName">The resource's name, a prefix, or <c>*</c>.</param>
    /// <param name="Pattern">Literal 3 or Prefixed 4.</param>
    /// <param name="Principal"><c>User:&lt;name&gt;</c>, <c>User:*</c> or <c>Group:&lt;name&gt;</c>.</param>
    /// <param name="Host">An address, or <c>*</c>.</param>
    /// <param name="Operation">All 2, Read 3, Write 4, Create 5, Delete 6, Alter 7, Describe 8, ClusterAction 9,
    /// DescribeConfigs 10, AlterConfigs 11, IdempotentWrite 12, CreateTokens 13, DescribeTokens 14.</param>
    /// <param name="Permission">Deny 2 or Allow 3.</param>
    public sealed record AclBinding(
        byte ResourceType, string ResourceName, byte Pattern, string Principal, string Host, byte Operation, byte Permission)
    {
        /// <summary>type, name, pattern, principal, host, operation, permission, no tags.</summary>
        internal const int MinSize = 1 + 2 + 1 + 2 + 2 + 1 + 1 + 1;

        internal static void Write(Writer w, AclBinding a)
        {
            w.U8(a.ResourceType).String(a.ResourceName).U8(a.Pattern).String(a.Principal).String(a.Host);
            w.U8(a.Operation).U8(a.Permission).NoTags();
        }

        internal static AclBinding Read(Reader r)
        {
            var a = new AclBinding(r.U8(), r.String(), r.U8(), r.String(), r.String(), r.U8(), r.U8());
            r.Tags();
            return a;
        }
    }

    internal static void PutAcls(Writer w, IReadOnlyList<AclBinding> acls) => w.Array(acls, AclBinding.Write);

    internal static List<AclBinding> GetAcls(Reader r) => r.Array(AclBinding.MinSize, AclBinding.Read);

    /// <summary>
    /// Which ACLs a describe or delete asks for (ADR 0156): <see cref="AclCode.Any"/> or a <c>null</c> string matches
    /// every value of a field.
    /// </summary>
    /// <param name="ResourceType">A resource type, or <see cref="AclCode.Any"/>.</param>
    /// <param name="ResourceName">The name exactly (with <see cref="AclCode.Match"/>, the name an entry must cover), or <c>null</c>.</param>
    /// <param name="Pattern">A pattern type, <see cref="AclCode.Any"/> or <see cref="AclCode.Match"/>.</param>
    /// <param name="Principal">The principal exactly, or <c>null</c>.</param>
    /// <param name="Host">The host exactly, or <c>null</c>.</param>
    /// <param name="Operation">An operation, or <see cref="AclCode.Any"/>.</param>
    /// <param name="Permission">A permission, or <see cref="AclCode.Any"/>.</param>
    public sealed record AclFilter(
        byte ResourceType, string? ResourceName, byte Pattern, string? Principal, string? Host, byte Operation, byte Permission)
    {
        /// <summary>A filter that matches every entry.</summary>
        public static readonly AclFilter All =
            new(AclCode.Any, null, AclCode.Any, null, null, AclCode.Any, AclCode.Any);

        /// <summary>type, name?, pattern, principal?, host?, operation, permission, no tags.</summary>
        internal const int MinSize = 1 + 2 + 1 + 2 + 2 + 1 + 1 + 1;

        internal static void Write(Writer w, AclFilter f)
        {
            w.U8(f.ResourceType).OptString(f.ResourceName).U8(f.Pattern).OptString(f.Principal).OptString(f.Host);
            w.U8(f.Operation).U8(f.Permission).NoTags();
        }

        internal static AclFilter Read(Reader r)
        {
            var f = new AclFilter(r.U8(), r.OptString(), r.U8(), r.OptString(), r.OptString(), r.U8(), r.U8());
            r.Tags();
            return f;
        }
    }

    // ---- group admin (ADR 0154) and DeleteRecords (ADR 0161) ----

    /// <summary>One group's outcome of a <c>DeleteGroups</c>.</summary>
    /// <param name="GroupId">The group, as the request named it.</param>
    /// <param name="Error"><see cref="ErrorCode.None"/> once deleted; <see cref="ErrorCode.GroupNotEmpty"/> while it has
    /// members, <see cref="ErrorCode.GroupNotFound"/> with neither members nor committed offsets.</param>
    public sealed record DeleteGroupResult(string GroupId, ErrorCode Error);

    /// <summary>One partition of a <c>DeleteRecords</c> and where its log is to start.</summary>
    /// <param name="Partition">Partition number.</param>
    /// <param name="Offset">The offset the log is to start at, at most the high watermark, or -1 for the high watermark.</param>
    public sealed record DeleteRecordsPartition(uint Partition, long Offset);

    /// <summary>The partitions of one stream whose records to delete.</summary>
    /// <param name="ResourceId">The stream.</param>
    /// <param name="Partitions">Its partitions.</param>
    public sealed record DeleteRecordsResource(ulong ResourceId, IReadOnlyList<DeleteRecordsPartition> Partitions);

    /// <summary>One partition's outcome of a <c>DeleteRecords</c>.</summary>
    /// <param name="Partition">Partition number.</param>
    /// <param name="Error">The outcome: <see cref="ErrorCode.OffsetOutOfRange"/> for an offset above the high watermark.</param>
    /// <param name="LowWatermark">The partition's log start once the batch applied; 0 with an error.</param>
    /// <param name="LeaderHint">The leader, with <see cref="ErrorCode.NotLeader"/>, or <c>null</c>.</param>
    public sealed record DeleteRecordsPartitionResult(uint Partition, ErrorCode Error, ulong LowWatermark, LeaderHint? LeaderHint);

    /// <summary>The outcomes for one stream of a <c>DeleteRecords</c>.</summary>
    /// <param name="ResourceId">The stream.</param>
    /// <param name="Partitions">Its partitions, in the order asked.</param>
    public sealed record DeleteRecordsResult(ulong ResourceId, IReadOnlyList<DeleteRecordsPartitionResult> Partitions);

    // ---- group configs and share states ----

    /// <summary>Where a group config's value in force comes from (<see cref="GroupConfigEntry.Source"/>).</summary>
    public static class GroupConfigSource
    {
        /// <summary>Set for the group.</summary>
        public const byte Group = 1;

        /// <summary>The cluster's default for share groups (<c>[kafka]</c> in the cluster file).</summary>
        public const byte Cluster = 2;

        /// <summary>Kafka's default.</summary>
        public const byte Kafka = 3;
    }

    /// <summary>One Kafka group config in force.</summary>
    /// <param name="Key">Its key.</param>
    /// <param name="Value">Its value; <c>null</c> where Kafka's default is <c>null</c> and nothing sets one.</param>
    /// <param name="Source">See <see cref="GroupConfigSource"/>.</param>
    public sealed record GroupConfigEntry(string Key, string? Value, byte Source);

    /// <summary>One group's configs in a <c>DescribeGroupConfigs</c> answer.</summary>
    /// <param name="Group">The group, as the request named it.</param>
    /// <param name="Error"><see cref="ErrorCode.None"/>, or <see cref="ErrorCode.InvalidRequest"/> for the empty group id,
    /// which names no group.</param>
    /// <param name="Configs">Every config Kafka defines, in Kafka's order; none with an error.</param>
    public sealed record GroupConfigsResult(string Group, ErrorCode Error, IReadOnlyList<GroupConfigEntry> Configs);

    /// <summary>What a run of offsets in a share state is (<see cref="ShareStateBatch.State"/>), as Kafka numbers it.</summary>
    public static class ShareBatchState
    {
        /// <summary>May be delivered again.</summary>
        public const byte Available = 0;

        /// <summary>Accepted by a member: done.</summary>
        public const byte Acknowledged = 2;

        /// <summary>Rejected or delivered too often: done.</summary>
        public const byte Archived = 3;

        /// <summary>On its way to the group's dead-letter topic, then archived.</summary>
        public const byte Archiving = 4;
    }

    /// <summary>A run of offsets of a share partition in one settled state (between nodes only).</summary>
    /// <param name="First">Its first offset.</param>
    /// <param name="Last">Its last offset, inclusive.</param>
    /// <param name="DeliveryCount">How often its offsets were delivered.</param>
    /// <param name="State">See <see cref="ShareBatchState"/>.</param>
    public sealed record ShareStateBatch(long First, long Last, ushort DeliveryCount, byte State);

    internal static void PutShareBatches(Writer w, IReadOnlyList<ShareStateBatch> batches) =>
        w.Array(batches, (w1, b) => w1.I64(b.First).I64(b.Last).U16(b.DeliveryCount).U8(b.State));

    // first, last, delivery count, state
    internal static List<ShareStateBatch> GetShareBatches(Reader r) =>
        r.Array(8 + 8 + 2 + 1, r1 => new ShareStateBatch(r1.I64(), r1.I64(), r1.U16(), r1.U8()));

    // ---- metadata ----

    /// <summary>A broker node.</summary>
    /// <param name="NodeId">Node id.</param>
    /// <param name="Host">Host clients connect to.</param>
    /// <param name="Port">Port clients connect to.</param>
    /// <param name="Rack">Rack, or empty.</param>
    public sealed record Broker(uint NodeId, string Host, ushort Port, string Rack);

    /// <summary>One partition of a resource.</summary>
    /// <param name="Partition">Partition number.</param>
    /// <param name="Leader">Leader node; <c>0</c> if none is known.</param>
    /// <param name="LeaderTerm">The leader's term.</param>
    /// <param name="Voters">Voters of the partition's Raft group.</param>
    /// <param name="PinnedLeader">The node a cluster admin pinned its leader to; 0 for none (tag 0, ADR 0121).</param>
    /// <param name="Placed">Whether a cluster admin placed it on named nodes (tag 1, ADR 0121).</param>
    public sealed record PartitionMetadata(
        uint Partition, uint Leader, ulong LeaderTerm, IReadOnlyList<uint> Voters, uint PinnedLeader = 0, bool Placed = false);

    /// <summary>Tag of a partition's pinned leader in a <c>Metadata</c> answer (ADR 0121).</summary>
    internal const long TagPinnedLeader = 0;

    /// <summary>Tag of a placed partition in a <c>Metadata</c> answer: present, empty, when it is placed (ADR 0121).</summary>
    internal const long TagPlaced = 1;

    /// <summary>A queue bound to an exchange.</summary>
    /// <param name="QueueId">The queue.</param>
    /// <param name="BindingKey">Matched against the routing key (direct, topic).</param>
    /// <param name="HeaderMatch">Headers to match (headers exchange).</param>
    /// <param name="MatchAll">All headers must match (<c>true</c>) or any one.</param>
    public sealed record BindingMetadata(
        ulong QueueId, string BindingKey, IReadOnlyList<HeaderMatch> HeaderMatch, bool MatchAll);

    /// <summary>An exchange's type and bindings: clients route with them.</summary>
    /// <param name="ExchangeType">See <see cref="Messages.ExchangeType"/>.</param>
    /// <param name="Bindings">The bound queues.</param>
    public sealed record ExchangeMetadata(byte ExchangeType, IReadOnlyList<BindingMetadata> Bindings);

    /// <summary>A resource.</summary>
    /// <param name="Error"><see cref="ErrorCode.UnknownResource"/> for a name that does not exist.</param>
    /// <param name="Name">The name.</param>
    /// <param name="Tenant">The tenant it belongs to; empty for a name that does not exist.</param>
    /// <param name="ResourceId">The id used by data-path requests.</param>
    /// <param name="Kind">See <see cref="ResourceKind"/>.</param>
    /// <param name="Partitions">The partitions.</param>
    /// <param name="Exchange">For an exchange: its type and bindings, otherwise <c>null</c>.</param>
    public sealed record ResourceMetadata(
        ErrorCode Error,
        string Name,
        string Tenant,
        ulong ResourceId,
        byte Kind,
        IReadOnlyList<PartitionMetadata> Partitions,
        ExchangeMetadata? Exchange);

    // ---- produce and fetch ----

    /// <summary>A batch for one partition.</summary>
    /// <param name="Partition">Partition number.</param>
    /// <param name="Batch">One record batch, as built by the producer.</param>
    public sealed record ProducePartition(uint Partition, ByteString Batch);

    /// <summary>Batches for one resource.</summary>
    /// <param name="ResourceId">The resource.</param>
    /// <param name="Partitions">Its partitions.</param>
    public sealed record ProduceResource(ulong ResourceId, IReadOnlyList<ProducePartition> Partitions);

    /// <summary>The outcome for one partition of a produce.</summary>
    /// <param name="Partition">Partition number.</param>
    /// <param name="Error">The outcome.</param>
    /// <param name="BaseOffset">Offset of the batch's first record.</param>
    /// <param name="AppendTs">Append time in milliseconds since the epoch, or <c>-1</c>.</param>
    /// <param name="ErrorMsg">Details for humans, or <c>null</c>.</param>
    /// <param name="LeaderHint">The leader, with <see cref="ErrorCode.NotLeader"/>, or <c>null</c>.</param>
    public sealed record ProducePartitionResponse(
        uint Partition, ErrorCode Error, ulong BaseOffset, long AppendTs, string? ErrorMsg, LeaderHint? LeaderHint);

    /// <summary>Outcomes for one resource.</summary>
    /// <param name="ResourceId">The resource.</param>
    /// <param name="Partitions">Its partitions.</param>
    public sealed record ProduceResourceResponse(ulong ResourceId, IReadOnlyList<ProducePartitionResponse> Partitions);

    /// <summary>Where to read in one partition.</summary>
    /// <param name="Partition">Partition number.</param>
    /// <param name="FetchOffset">First offset wanted.</param>
    /// <param name="LeaderTerm">The leader term the client knows; <c>0</c> not to check.</param>
    /// <param name="MaxBytes">Byte limit for this partition (at least one batch is returned).</param>
    public sealed record FetchPartition(uint Partition, ulong FetchOffset, ulong LeaderTerm, uint MaxBytes);

    /// <summary>Partitions to read of one resource.</summary>
    /// <param name="ResourceId">The resource.</param>
    /// <param name="Partitions">Its partitions.</param>
    public sealed record FetchResource(ulong ResourceId, IReadOnlyList<FetchPartition> Partitions);

    /// <summary>A transaction aborted inside the returned range.</summary>
    /// <param name="ProducerId">Its producer.</param>
    /// <param name="FirstOffset">Its first offset.</param>
    public sealed record AbortedTxn(ulong ProducerId, ulong FirstOffset);

    /// <summary>One partition to look up with <c>ListOffsets</c>.</summary>
    /// <param name="Partition">Partition number.</param>
    /// <param name="Timestamp">Milliseconds since the epoch, or <see cref="ListOffsets.Latest"/> or <see cref="ListOffsets.Earliest"/>.</param>
    public sealed record ListOffsetsPartition(uint Partition, long Timestamp);

    /// <summary>The partitions of one stream to look up.</summary>
    /// <param name="ResourceId">The stream.</param>
    /// <param name="Partitions">Its partitions.</param>
    public sealed record ListOffsetsResource(ulong ResourceId, IReadOnlyList<ListOffsetsPartition> Partitions);

    /// <summary>The answer for one partition.</summary>
    /// <param name="Partition">Partition number.</param>
    /// <param name="Error">Outcome.</param>
    /// <param name="Offset">For a time, the first offset of the first data batch with a record at or after it, or the latest offset if there is none.</param>
    /// <param name="Timestamp">For a time lookup that found a batch, its newest record's timestamp; -1 otherwise.</param>
    /// <param name="LeaderHint">The leader, with <see cref="ErrorCode.NotLeader"/>; <c>null</c> if none.</param>
    public sealed record ListOffsetsPartitionResponse(
        uint Partition, ErrorCode Error, ulong Offset, long Timestamp, LeaderHint? LeaderHint);

    /// <summary>The answers for one stream.</summary>
    /// <param name="ResourceId">The stream.</param>
    /// <param name="Partitions">Its partitions.</param>
    public sealed record ListOffsetsResourceResponse(
        ulong ResourceId, IReadOnlyList<ListOffsetsPartitionResponse> Partitions);

    /// <summary>What was read from one partition.</summary>
    /// <param name="Partition">Partition number.</param>
    /// <param name="Error">The outcome.</param>
    /// <param name="HighWatermark">Offsets below this are committed.</param>
    /// <param name="LastStableOffset">Offsets below this are committed and not in an open transaction.</param>
    /// <param name="LogStartOffset">First offset still in the log.</param>
    /// <param name="AbortedTxns">Aborted transactions in <paramref name="Records"/>, for read-committed.</param>
    /// <param name="Records">Whole record batches as stored, control batches included.</param>
    /// <param name="LeaderHint">The leader, with <see cref="ErrorCode.NotLeader"/>, or <c>null</c>.</param>
    /// <param name="PreferredReplica">A node in the client's zone that may serve this partition, or <c>null</c>; tag 1.</param>
    public sealed record FetchPartitionResponse(
        uint Partition,
        ErrorCode Error,
        ulong HighWatermark,
        ulong LastStableOffset,
        ulong LogStartOffset,
        IReadOnlyList<AbortedTxn> AbortedTxns,
        ByteString Records,
        LeaderHint? LeaderHint,
        uint? PreferredReplica = null);

    /// <summary>What was read from one resource.</summary>
    /// <param name="ResourceId">The resource.</param>
    /// <param name="Partitions">Its partitions.</param>
    public sealed record FetchResourceResponse(ulong ResourceId, IReadOnlyList<FetchPartitionResponse> Partitions);

    // ---- queues ----

    /// <summary>One message of a delivered batch, for this subscription.</summary>
    /// <param name="Offset">The message's offset.</param>
    /// <param name="DeliveryCount">How often it has been delivered, this time included.</param>
    public sealed record DeliveredOffset(ulong Offset, ushort DeliveryCount);

    // ---- publishing (ADR 0079) ----

    /// <summary>One message to publish.</summary>
    /// <param name="ExchangeId">The exchange.</param>
    /// <param name="RoutingKey">The routing key.</param>
    /// <param name="Mandatory">Refuse the message with <c>UNROUTABLE</c> if it routes to no queue, rather than drop it.</param>
    /// <param name="Batch">A batch of exactly one record, the message; its headers route it through a headers exchange.</param>
    public sealed record PublishEntry(ulong ExchangeId, string RoutingKey, bool Mandatory, ByteString Batch);

    /// <summary>What became of one published message.</summary>
    /// <param name="Error"><c>NONE</c> once routed (each queue's outcome is in <paramref name="Routed"/>); otherwise why nothing was written.</param>
    /// <param name="Routed">The queues it routes to.</param>
    public sealed record PublishResult(ErrorCode Error, IReadOnlyList<RoutedMessage> Routed);

    /// <summary>One queue's copy of a published message; <paramref name="Name"/> is empty when the node no longer knows the queue.</summary>
    /// <param name="QueueId">The queue.</param>
    /// <param name="Name">Its name.</param>
    /// <param name="Error"><c>NONE</c>: the queue holds it at <paramref name="BaseOffset"/>; <c>REQUEST_TIMED_OUT</c>: unknown; anything else: it does not.</param>
    /// <param name="BaseOffset">Where, with <c>NONE</c>.</param>
    public sealed record RoutedMessage(ulong QueueId, string Name, ErrorCode Error, ulong BaseOffset);

    // ---- consumer groups ----

    /// <summary>An offset to commit for one partition.</summary>
    /// <param name="Partition">Partition number.</param>
    /// <param name="Offset">The next offset to read.</param>
    /// <param name="LeaderTerm">The leader term the offset was read under, or 0.</param>
    /// <param name="Metadata">Free text kept with the offset, or <c>null</c>.</param>
    public sealed record OffsetCommitPartition(uint Partition, ulong Offset, ulong LeaderTerm, string? Metadata);

    /// <summary>Offsets to commit for one resource.</summary>
    /// <param name="ResourceId">The resource.</param>
    /// <param name="Partitions">Its partitions.</param>
    public sealed record OffsetCommitResource(ulong ResourceId, IReadOnlyList<OffsetCommitPartition> Partitions);

    internal static void PutCommits(Writer w, IReadOnlyList<OffsetCommitResource> resources) =>
        w.Array(resources, (w1, r) =>
        {
            w1.U64(r.ResourceId);
            w1.Array(r.Partitions, (w2, p) =>
            {
                w2.U32(p.Partition);
                w2.U64(p.Offset);
                w2.U64(p.LeaderTerm);
                w2.OptString(p.Metadata);
                w2.NoTags();
            });
            w1.NoTags();
        });

    internal static List<OffsetCommitResource> GetCommits(Reader r) =>
        r.Array(10, r1 =>
        {
            ulong id = r1.U64();
            List<OffsetCommitPartition> partitions = r1.Array(23, r2 =>
            {
                var p = new OffsetCommitPartition(r2.U32(), r2.U64(), r2.U64(), r2.OptString());
                r2.Tags();
                return p;
            });
            r1.Tags();
            return new OffsetCommitResource(id, partitions);
        });

    /// <summary>One partition's committed offset.</summary>
    /// <param name="Partition">Partition number.</param>
    /// <param name="Error">The outcome.</param>
    /// <param name="Offset">The next offset to read, or <see cref="NoOffset"/>.</param>
    /// <param name="LeaderTerm">The leader term it was committed with.</param>
    /// <param name="Metadata">What was kept with it, or <c>null</c>.</param>
    public sealed record OffsetFetchPartition(uint Partition, ErrorCode Error, ulong Offset, ulong LeaderTerm, string? Metadata);

    /// <summary>One resource's committed offsets.</summary>
    /// <param name="ResourceId">The resource.</param>
    /// <param name="Partitions">Its partitions.</param>
    public sealed record OffsetFetchResource(ulong ResourceId, IReadOnlyList<OffsetFetchPartition> Partitions);

    // ---- configs ----

    /// <summary>One setting of a resource.</summary>
    /// <param name="Key">Its key.</param>
    /// <param name="Value">Its value.</param>
    /// <param name="Source">See <see cref="ConfigSource"/>.</param>
    public sealed record ConfigEntry(string Key, string Value, byte Source);

    /// <summary>One resource's settings, or why not.</summary>
    /// <param name="ResourceId">The resource.</param>
    /// <param name="Error"><see cref="ErrorCode.UnknownResource"/> if there is no such resource.</param>
    /// <param name="Configs">Its settings.</param>
    public sealed record ResourceConfigs(ulong ResourceId, ErrorCode Error, IReadOnlyList<ConfigEntry> Configs);

    // ---- metrics ----

    /// <summary>The machine a node runs on; a <c>null</c> field is unknown.</summary>
    /// <param name="CpuPermille">CPU use, per mille.</param>
    /// <param name="MemoryBytes">Memory the node uses.</param>
    /// <param name="MemoryLimitBytes">Memory available to it.</param>
    /// <param name="DiskFreeBytes">Free bytes on the data volume.</param>
    /// <param name="DiskTotalBytes">Size of the data volume.</param>
    public sealed record HostMetrics(
        ushort? CpuPermille, ulong? MemoryBytes, ulong? MemoryLimitBytes, ulong? DiskFreeBytes, ulong? DiskTotalBytes);

    /// <summary>A node's free space limit (ADR 0122).</summary>
    /// <param name="FreeLimitBytes">The leaders of the groups it votes in take no new data while its data volume has fewer free bytes than this; 0 for no limit.</param>
    /// <param name="Low">Whether it is below the limit now: it goes below when free space falls under the limit and back once it is a tenth above it.</param>
    public sealed record DiskMetrics(ulong FreeLimitBytes, bool Low);

    /// <summary>
    /// A Kafka share group on one stream partition, from its leader and from every node that led it since it started: a
    /// former leader has nothing in flight and still reports what it counted, so summing over the nodes counts every
    /// record once. The counters run since the node started, for a bounded number of partitions, so one may start again
    /// at 0.
    /// </summary>
    /// <param name="Tenant">The group's tenant.</param>
    /// <param name="GroupId">The group.</param>
    /// <param name="ResourceId">The stream.</param>
    /// <param name="Partition">The partition.</param>
    /// <param name="InFlight">Offsets from the group's start offset to its end offset: what
    /// <c>share.partition.max.record.locks</c> limits.</param>
    /// <param name="Archived">Records the group gave up: rejected, or delivered as often as it allows.</param>
    /// <param name="DeadLetters">Of those, records written to the group's dead-letter topic.</param>
    /// <param name="DeadLettersFailed">Of those, records archived without a copy in it, because the topic did not take them.</param>
    public sealed record ShareMetrics(
        string Tenant,
        string GroupId,
        ulong ResourceId,
        uint Partition,
        ulong InFlight,
        ulong Archived,
        ulong DeadLetters,
        ulong DeadLettersFailed)
    {
        /// <summary>An empty tenant and id, the stream, the partition, four counts.</summary>
        internal const int MinSize = 2 + 2 + 8 + 4 + (4 * 8);

        internal static void Write(Writer w, ShareMetrics s)
        {
            w.String(s.Tenant).String(s.GroupId).U64(s.ResourceId).U32(s.Partition);
            w.U64(s.InFlight).U64(s.Archived).U64(s.DeadLetters).U64(s.DeadLettersFailed);
        }

        internal static ShareMetrics Read(Reader r) =>
            new(r.String(), r.String(), r.U64(), r.U32(), r.U64(), r.U64(), r.U64(), r.U64());
    }

    /// <summary>How far a replica is.</summary>
    /// <param name="NodeId">The replica's node.</param>
    /// <param name="LogEnd">Offset after the last one it holds.</param>
    public sealed record ReplicaProgress(uint NodeId, ulong LogEnd);

    /// <summary>One Raft group hosted on the node.</summary>
    /// <param name="Group">The group.</param>
    /// <param name="ResourceId">The stream or queue it belongs to; 0 for the node's own groups.</param>
    /// <param name="Partition">Partition (0 for a queue).</param>
    /// <param name="Leader">Whether this node leads the group.</param>
    /// <param name="Term">Raft term here.</param>
    /// <param name="HighWatermark">Committed offsets end here.</param>
    /// <param name="LastStable">Below the first open transaction.</param>
    /// <param name="LogStart">First offset still stored.</param>
    /// <param name="LogEnd">Offset after the last one in the log, committed or not.</param>
    /// <param name="SizeBytes">Bytes of the log on this node.</param>
    /// <param name="ProduceBytes">Acknowledged produce bytes, while this node led the group.</param>
    /// <param name="ProduceRecords">Acknowledged produce records, likewise.</param>
    /// <param name="FetchBytes">Bytes fetched, or for a queue delivered, likewise.</param>
    /// <param name="Replicas">On the leader: the last offset each replica holds (plus one).</param>
    /// <param name="OldestTimestampMs">When the oldest data record still stored was written, ms since the epoch; <c>null</c> for an empty log or a node's own groups (ADR 0122).</param>
    /// <param name="OpenTransactions">Transactions open on this partition, as this replica knows them (ADR 0122).</param>
    public sealed record PartitionMetrics(
        ulong Group,
        ulong ResourceId,
        uint Partition,
        bool Leader,
        ulong Term,
        ulong HighWatermark,
        ulong LastStable,
        ulong LogStart,
        ulong LogEnd,
        ulong SizeBytes,
        ulong ProduceBytes,
        ulong ProduceRecords,
        ulong FetchBytes,
        IReadOnlyList<ReplicaProgress> Replicas,
        long? OldestTimestampMs = null,
        uint OpenTransactions = 0);

    /// <summary>A queue subscription.</summary>
    /// <param name="SubscriptionId">The subscription.</param>
    /// <param name="Peer">The client's address.</param>
    /// <param name="InFlight">Messages delivered to it and not acknowledged.</param>
    /// <param name="Credit">Messages it may still be sent.</param>
    /// <param name="State">Shared, active or standby (ADR 0120).</param>
    /// <param name="InFlightBytes">Bytes of the messages it holds, each message's share of its batch as stored (ADR 0122).</param>
    public sealed record ConsumerMetrics(
        uint SubscriptionId,
        string Peer,
        uint InFlight,
        uint Credit,
        ConsumerState State = ConsumerState.Shared,
        ulong InFlightBytes = 0);

    /// <summary>What a subscription does on its queue (ADR 0120). Codes from a newer version read as shared.</summary>
    public enum ConsumerState : byte
    {
        /// <summary>The queue has no single active consumer: every subscription gets messages.</summary>
        Shared = 0,

        /// <summary>The single active consumer (ADR 0076).</summary>
        Active = 1,

        /// <summary>Waits for its turn as a single active consumer.</summary>
        Standby = 2,
    }

    /// <summary>A queue the node leads.</summary>
    /// <param name="ResourceId">The queue.</param>
    /// <param name="Ready">Messages ready for delivery.</param>
    /// <param name="InFlight">Delivered and not yet acknowledged.</param>
    /// <param name="InOpenTxns">Waiting for their transaction to end.</param>
    /// <param name="Delivered">Messages delivered, while this node led the queue.</param>
    /// <param name="Acked">Messages acknowledged, likewise.</param>
    /// <param name="Consumers">Subscriptions.</param>
    /// <param name="ReadyByLevel">On a queue with priority levels: ready messages per level, level 0 first; empty otherwise (ADR 0120).</param>
    /// <param name="ReadyLevelUnread">On a queue with priority levels: ready messages whose level the leader has not read yet; with <paramref name="ReadyByLevel"/> they sum to <paramref name="Ready"/>.</param>
    public sealed record QueueMetrics(
        ulong ResourceId,
        ulong Ready,
        ulong InFlight,
        ulong InOpenTxns,
        ulong Delivered,
        ulong Acked,
        IReadOnlyList<ConsumerMetrics> Consumers,
        IReadOnlyList<ulong> ReadyByLevel,
        ulong ReadyLevelUnread);

    /// <summary>A member of a consumer group.</summary>
    /// <param name="MemberId">The member.</param>
    /// <param name="Owned">Partitions it owns.</param>
    public sealed record GroupMemberMetrics(string MemberId, IReadOnlyList<TxnResource> Owned);

    /// <summary>A group's committed offset for one partition.</summary>
    /// <param name="ResourceId">The stream.</param>
    /// <param name="Partition">The partition.</param>
    /// <param name="Offset">The next offset to read.</param>
    public sealed record CommittedOffset(ulong ResourceId, uint Partition, ulong Offset);

    /// <summary>A consumer group, from the coordinator's leader.</summary>
    /// <param name="GroupId">The group.</param>
    /// <param name="Tenant">The tenant its id lives in (ADR 0062).</param>
    /// <param name="Epoch">Assignment epoch.</param>
    /// <param name="Members">Members and what they own.</param>
    /// <param name="Offsets">Committed offsets.</param>
    public sealed record GroupMetrics(
        string GroupId, string Tenant, int Epoch, IReadOnlyList<GroupMemberMetrics> Members, IReadOnlyList<CommittedOffset> Offsets);

    // ---- authentication, users, tenants, roles ----

    /// <summary>A user's SCRAM-SHA-512 credential as the broker keeps it: never the password.</summary>
    /// <param name="Iterations">PBKDF2 iterations, at least 4096.</param>
    /// <param name="Salt">The salt.</param>
    /// <param name="StoredKey"><c>H(ClientKey)</c>.</param>
    /// <param name="ServerKey"><c>HMAC(SaltedPassword, "Server Key")</c>.</param>
    public sealed record ScramCredentialData(uint Iterations, ByteString Salt, ByteString StoredKey, ByteString ServerKey);

    /// <summary>One user with a credential.</summary>
    /// <param name="Name">The user name.</param>
    /// <param name="Mechanism"><c>SCRAM-SHA-512</c>.</param>
    /// <param name="Iterations">The credential's iterations.</param>
    /// <param name="Source">See <see cref="ConfigSource"/>.</param>
    public sealed record UserEntry(string Name, string Mechanism, uint Iterations, byte Source);

    /// <summary>States of a certificate in a <see cref="CertificateEntry"/>.</summary>
    public static class CertificateState
    {
        /// <summary>Valid, and not ending within 30 days.</summary>
        public const byte Valid = 0;

        /// <summary>Valid, and ending within 30 days.</summary>
        public const byte Expiring = 1;

        /// <summary>Past its end.</summary>
        public const byte Expired = 2;

        /// <summary>Revoked by a cluster admin (<c>RevokeCertificate</c>).</summary>
        public const byte Revoked = 3;
    }

    /// <summary>Who a session acts as, in <see cref="SessionEntry.PrincipalKind"/> (ADR 0121).</summary>
    public static class SessionPrincipal
    {
        /// <summary>Nobody in particular: the node requires no authentication.</summary>
        public const byte Anonymous = 0;

        /// <summary>A user or service, by name.</summary>
        public const byte User = 1;

        /// <summary>A broker node, by its certificate; the name is its id.</summary>
        public const byte Node = 2;
    }

    /// <summary>How a session signed in, in <see cref="SessionEntry.Mechanism"/> (ADR 0121).</summary>
    public static class SessionMechanism
    {
        /// <summary>It did not: the node requires no authentication.</summary>
        public const byte None = 0;

        /// <summary>With its TLS client certificate.</summary>
        public const byte Certificate = 1;

        /// <summary>SASL SCRAM-SHA-512.</summary>
        public const byte ScramSha512 = 2;

        /// <summary>SASL OAUTHBEARER.</summary>
        public const byte OAuthBearer = 3;

        /// <summary>An access token (<c>LOTSE-TOKEN</c>, ADR 0133); the entry names it in <see cref="SessionEntry.TokenId"/>.</summary>
        public const byte Token = 4;
    }

    /// <summary>One open client session on a node (ADR 0121).</summary>
    /// <param name="PrincipalKind">See <see cref="SessionPrincipal"/>.</param>
    /// <param name="Name">The user's name, or the node's id; empty for anonymous.</param>
    /// <param name="Groups">Groups at the identity provider (OAUTHBEARER only).</param>
    /// <param name="Mechanism">See <see cref="SessionMechanism"/>.</param>
    /// <param name="Peer">The other end's address as the node sees it.</param>
    /// <param name="ConnectedMs">When the connection was made, in milliseconds since the epoch.</param>
    /// <param name="CredentialMs">When its credential dates from: a token's issue time (0 without one), the SCRAM login, or the connection; a session revocation after it ends the session.</param>
    /// <param name="ExpiresMs">When the session ends unless renewed; 0 for one that lasts the connection.</param>
    /// <param name="TokenId">The id of the access token the session signed in with; <c>null</c> for every other mechanism (tag 0, ADR 0133).</param>
    public sealed record SessionEntry(
        byte PrincipalKind,
        string Name,
        IReadOnlyList<string> Groups,
        byte Mechanism,
        string Peer,
        ulong ConnectedMs,
        ulong CredentialMs,
        ulong ExpiresMs,
        ulong? TokenId = null);

    /// <summary>The tag of <see cref="SessionEntry.TokenId"/> in a session entry's block.</summary>
    internal const long TagTokenId = 0;

    /// <summary>One access token in <see cref="Response.DescribeTokens"/> (ADR 0133): only what describes it, never a secret or hash.</summary>
    /// <param name="Id">The token's id.</param>
    /// <param name="Name">Its label.</param>
    /// <param name="Owner">The user it acts as.</param>
    /// <param name="CreatedAtMs">When it was created, in milliseconds since the epoch.</param>
    /// <param name="ExpiresAtMs">When it stops being valid, in milliseconds since the epoch.</param>
    /// <param name="CreatedBy">Who created it.</param>
    public sealed record TokenEntry(ulong Id, string Name, string Owner, ulong CreatedAtMs, ulong ExpiresAtMs, string CreatedBy);

    /// <summary>One storage limit, or one tenant without a limit of its own, in <see cref="Response.DescribeQuotas"/> (ADR 0147).</summary>
    /// <param name="Tenant">The tenant.</param>
    /// <param name="Prefix">The name prefix; empty for the tenant's own limit, or for a tenant listed without one.</param>
    /// <param name="Bytes">The limit in bytes, every replica counted; <c>null</c> for a tenant listed without a limit.</param>
    /// <param name="SetByClusterAdmin">A cluster admin set it, so only a cluster admin changes it.</param>
    /// <param name="Full">The limit is full: new data under it is refused.</param>
    /// <param name="UsedBytes">Bytes used at the last count, every replica counted; <c>null</c> before the first count.</param>
    public sealed record QuotaEntry(string Tenant, string Prefix, ulong? Bytes, bool SetByClusterAdmin, bool Full, ulong? UsedBytes);

    /// <summary>A user or an identity provider group a byte rate or connection limit names (ADR 0148).</summary>
    /// <param name="Group">An identity provider group rather than a user.</param>
    /// <param name="Name">The user's or group's name.</param>
    public sealed record SubjectRef(bool Group, string Name);

    internal static void PutOptSubject(Writer w, SubjectRef? s)
    {
        w.Bool(s is not null);
        if (s is not null)
        {
            w.Bool(s.Group).String(s.Name);
        }
    }

    internal static SubjectRef? GetOptSubject(Reader r)
    {
        if (!r.Bool())
        {
            return null;
        }
        bool group = r.Bool();
        return new SubjectRef(group, r.String());
    }

    internal static void PutOptU64(Writer w, ulong? v)
    {
        w.Bool(v.HasValue);
        if (v.HasValue)
        {
            w.U64(v.Value);
        }
    }

    internal static ulong? GetOptU64(Reader r) => r.Bool() ? r.U64() : null;

    /// <summary>One byte rate in <see cref="Response.DescribeLimits"/> (ADR 0148).</summary>
    /// <param name="Tenant">The tenant.</param>
    /// <param name="Subject">The user or group in it; <c>null</c> for the tenant's own rate.</param>
    /// <param name="InBps">Bytes per second in, on each node; <c>null</c> for no limit that way.</param>
    /// <param name="OutBps">Bytes per second out, on each node; <c>null</c> for no limit that way.</param>
    /// <param name="SetByClusterAdmin">A cluster admin set it, so only a cluster admin changes it.</param>
    public sealed record RateEntry(string Tenant, SubjectRef? Subject, ulong? InBps, ulong? OutBps, bool SetByClusterAdmin);

    /// <summary>One open-connection limit in <see cref="Response.DescribeLimits"/> (ADR 0148).</summary>
    /// <param name="Subject">The user or group; <c>null</c> for the default of every principal.</param>
    /// <param name="Max">Connections it may hold open on one node.</param>
    public sealed record ConnectionLimitEntry(SubjectRef? Subject, uint Max);

    /// <summary>One audit event in <see cref="Response.DescribeAudit"/> (ADR 0149).</summary>
    /// <param name="Offset">Its offset in the audit log.</param>
    /// <param name="TimeMs">When, ms since the Unix epoch, by the clock of the node that saw it.</param>
    /// <param name="Node">The node that saw it.</param>
    /// <param name="Kind"><c>change</c>, <c>sign_in</c>, <c>sign_in_refused</c>, <c>denied</c>, <c>revoked</c> or <c>dropped</c>.</param>
    /// <param name="Principal">Who: <c>user:alice</c>, <c>node:3</c>, <c>anonymous</c>.</param>
    /// <param name="Mechanism">How they signed in, or <c>null</c>.</param>
    /// <param name="Group">The identity provider group whose binding let them act, or <c>null</c>.</param>
    /// <param name="Tenant">The tenant it concerns; empty for cluster-wide events.</param>
    /// <param name="Action">A change's or denied request's name.</param>
    /// <param name="Resource">The name it concerns.</param>
    /// <param name="Before">For a change, what it touched as it was, JSON; empty for a create.</param>
    /// <param name="After">For a change, what it touched after, JSON.</param>
    /// <param name="Outcome">For refusals and denials, the error code, or <c>null</c>.</param>
    /// <param name="Peer">The client's address.</param>
    /// <param name="Count">How many identical events of one round it stands for.</param>
    /// <param name="MetaIndex">For a change, its index in the metadata log, or <c>null</c>.</param>
    /// <param name="PrevHash">SHA-256 of the record before.</param>
    /// <param name="Hash">SHA-256 of this record.</param>
    public sealed record AuditRecord(
        ulong Offset,
        ulong TimeMs,
        ulong Node,
        string Kind,
        string Principal,
        string? Mechanism,
        string? Group,
        string Tenant,
        string Action,
        string Resource,
        string Before,
        string After,
        ushort? Outcome,
        string Peer,
        uint Count,
        ulong? MetaIndex,
        ByteString PrevHash,
        ByteString Hash);

    /// <summary>One client certificate in the cluster's inventory.</summary>
    /// <param name="Issuer">SHA-256 of the issuer's DER name and authority key identifier (ADR 0096) (32 bytes).</param>
    /// <param name="Serial">The serial number, big-endian.</param>
    /// <param name="Principal">The principal it names (its common name); empty for a certificate revoked before any node saw it.</param>
    /// <param name="NotBeforeMs">First millisecond it is valid in, since the epoch; 0 if unknown.</param>
    /// <param name="NotAfterMs">Millisecond it stops being valid in, since the epoch.</param>
    /// <param name="FirstSeenMs">When a node first accepted it, in milliseconds since the epoch; 0 if none did.</param>
    /// <param name="LastSeenMs">When a node last accepted it, as far as nodes report: at most an hour late.</param>
    /// <param name="State">See <see cref="CertificateState"/>.</param>
    /// <param name="Reason">Why it was revoked; empty if it was not.</param>
    /// <param name="RevokedAtMs">When it was revoked, in milliseconds since the epoch; 0 if it was not.</param>
    public sealed record CertificateEntry(
        ByteString Issuer, ByteString Serial, string Principal, ulong NotBeforeMs, ulong NotAfterMs, ulong FirstSeenMs,
        ulong LastSeenMs, byte State, string Reason, ulong RevokedAtMs);

    /// <summary>The certificate inventory with the answering node's clock.</summary>
    /// <param name="NowMs">The node's clock in milliseconds since the epoch, which the states are computed against.</param>
    /// <param name="Certificates">The certificates.</param>
    public sealed record CertificateInventory(ulong NowMs, IReadOnlyList<CertificateEntry> Certificates);

    /// <summary>States of a certificate request in a <see cref="CertificateRequestEntry"/>.</summary>
    public static class CertificateRequestState
    {
        /// <summary>Waiting for the CA holder.</summary>
        public const byte Pending = 0;

        /// <summary>Signed; the certificate is in the entry.</summary>
        public const byte Signed = 1;

        /// <summary>Unsigned past its seven days.</summary>
        public const byte Expired = 2;
    }

    /// <summary>One certificate request.</summary>
    /// <param name="Id">SHA-256 of the signing request (32 bytes).</param>
    /// <param name="Principal">The principal asked for.</param>
    /// <param name="Csr">The signing request, DER.</param>
    /// <param name="RequestedBy">Who asked.</param>
    /// <param name="RequestedAtMs">When, in milliseconds since the epoch.</param>
    /// <param name="ExpiresAtMs">When an unsigned request lapses, in milliseconds since the epoch.</param>
    /// <param name="State">See <see cref="CertificateRequestState"/>.</param>
    /// <param name="Certificate">The signed certificate, DER; empty until signed.</param>
    /// <param name="SignedAtMs">When it was signed, in milliseconds since the epoch; 0 if not yet.</param>
    public sealed record CertificateRequestEntry(
        ByteString Id, string Principal, ByteString Csr, string RequestedBy, ulong RequestedAtMs, ulong ExpiresAtMs,
        byte State, ByteString Certificate, ulong SignedAtMs);

    /// <summary>The certificate requests, newest first, with the answering node's clock.</summary>
    /// <param name="NowMs">The node's clock in milliseconds since the epoch.</param>
    /// <param name="Requests">The requests.</param>
    public sealed record CertificateRequests(ulong NowMs, IReadOnlyList<CertificateRequestEntry> Requests);

    /// <summary>One accepted client certificate, as a node reports it (internal, ADR 0091).</summary>
    /// <param name="Issuer">SHA-256 of the issuer's DER name and authority key identifier (ADR 0096) (32 bytes).</param>
    /// <param name="Serial">The serial number, big-endian.</param>
    /// <param name="Principal">The principal it names.</param>
    /// <param name="NotBeforeMs">First millisecond it is valid in.</param>
    /// <param name="NotAfterMs">Millisecond it stops being valid in.</param>
    /// <param name="SeenMs">When the node accepted it, by its clock.</param>
    public sealed record SeenCertificate(
        ByteString Issuer, ByteString Serial, string Principal, ulong NotBeforeMs, ulong NotAfterMs, ulong SeenMs);

    /// <summary>One tenant.</summary>
    /// <param name="Name">The name.</param>
    /// <param name="Source">See <see cref="ConfigSource"/>.</param>
    /// <param name="Resources">How many resources it holds.</param>
    public sealed record TenantEntry(string Name, byte Source, uint Resources);

    /// <summary>A role granted to a user or group, in a tenant, for the resources whose names start with a prefix.</summary>
    /// <param name="SubjectKind">See <see cref="Messages.SubjectKind"/>.</param>
    /// <param name="Subject">The user or group.</param>
    /// <param name="Role">See <see cref="Messages.Role"/>.</param>
    /// <param name="Tenant">The tenant; empty for the two cluster-wide roles.</param>
    /// <param name="Prefix">Only resources whose names start with this; empty for all.</param>
    public sealed record RoleBinding(byte SubjectKind, string Subject, byte Role, string Tenant, string Prefix)
    {
        internal static void Write(Writer w, RoleBinding b) =>
            w.U8(b.SubjectKind).String(b.Subject).U8(b.Role).String(b.Tenant).String(b.Prefix);

        internal static RoleBinding Read(Reader r) => new(r.U8(), r.String(), r.U8(), r.String(), r.String());
    }

    /// <summary>A role binding and where it comes from.</summary>
    /// <param name="Binding">The binding.</param>
    /// <param name="Source">See <see cref="ConfigSource"/>.</param>
    public sealed record SourcedBinding(RoleBinding Binding, byte Source);

    /// <summary>One node of the cluster.</summary>
    /// <param name="NodeId">Its id.</param>
    /// <param name="Peer">Where the other nodes reach it.</param>
    /// <param name="Client">Where clients reach it.</param>
    /// <param name="State">See <see cref="NodeState"/>.</param>
    /// <param name="Replicas">Groups it is to be a voter of.</param>
    /// <param name="Moving">Of those, groups whose voters are not yet in place.</param>
    public sealed record NodeEntry(ulong NodeId, string Peer, string Client, byte State, uint Replicas, uint Moving);
}
