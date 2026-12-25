using System.Collections.Generic;

namespace Lotse.Proto;

/// <summary>An API key, a <c>u16</c>. The constants are the keys of the protocol; the numbers are fixed.</summary>
/// <param name="Id">The key as sent.</param>
public readonly record struct ApiKey(ushort Id)
{
    /// <summary>Versions and features of the node.</summary>
    public static readonly ApiKey ApiVersions = new(0);

    /// <summary>Nodes, resources and partition leaders.</summary>
    public static readonly ApiKey Metadata = new(1);

    /// <summary>The node coordinating a consumer group or producers.</summary>
    public static readonly ApiKey FindCoordinator = new(2);

    /// <summary>Appends batches to stream partitions.</summary>
    public static readonly ApiKey Produce = new(3);

    /// <summary>Reads batches from stream partitions.</summary>
    public static readonly ApiKey Fetch = new(4);

    /// <summary>Looks up offsets by time or at either end of a partition.</summary>
    public static readonly ApiKey ListOffsets = new(5);

    /// <summary>Joins, stays in or leaves a consumer group.</summary>
    public static readonly ApiKey GroupHeartbeat = new(6);

    /// <summary>Commits a group's offsets.</summary>
    public static readonly ApiKey CommitOffsets = new(7);

    /// <summary>Reads a group's committed offsets.</summary>
    public static readonly ApiKey OffsetFetch = new(8);

    /// <summary>Publishes messages through exchanges; the node routes (ADR 0079).</summary>
    public static readonly ApiKey Publish = new(9);

    /// <summary>Subscribes to a queue.</summary>
    public static readonly ApiKey Subscribe = new(10);

    /// <summary>Pushes messages to a subscription (never a request).</summary>
    public static readonly ApiKey Deliver = new(11);

    /// <summary>Adds credit to a subscription; never answered.</summary>
    public static readonly ApiKey Credit = new(12);

    /// <summary>Acknowledges queue messages.</summary>
    public static readonly ApiKey Ack = new(13);

    /// <summary>Rejects queue messages: back to the queue, or discarded.</summary>
    public static readonly ApiKey Nack = new(14);

    /// <summary>Ends a subscription.</summary>
    public static readonly ApiKey Unsubscribe = new(15);

    /// <summary>A producer id and epoch for idempotent and transactional produce.</summary>
    public static readonly ApiKey InitProducer = new(16);

    /// <summary>Adds partitions to a transaction.</summary>
    public static readonly ApiKey AddPartitionsToTxn = new(17);

    /// <summary>Commits a group's offsets within a transaction.</summary>
    public static readonly ApiKey AddOffsetsToTxn = new(19);

    /// <summary>Commits or aborts a transaction.</summary>
    public static readonly ApiKey EndTxn = new(20);

    /// <summary>Creates a stream (admin).</summary>
    public static readonly ApiKey CreateStream = new(21);

    /// <summary>Creates a queue (admin).</summary>
    public static readonly ApiKey CreateQueue = new(22);

    /// <summary>Declares an exchange (admin).</summary>
    public static readonly ApiKey DeclareExchange = new(23);

    /// <summary>Binds a queue to an exchange (admin).</summary>
    public static readonly ApiKey Bind = new(24);

    /// <summary>Deletes a resource created at runtime (admin).</summary>
    public static readonly ApiKey DeleteResource = new(25);

    /// <summary>Reads resources' settings (admin).</summary>
    public static readonly ApiKey DescribeConfigs = new(26);

    /// <summary>Changes a resource's settings (admin).</summary>
    public static readonly ApiKey AlterConfigs = new(27);

    /// <summary>Removes a binding (admin).</summary>
    public static readonly ApiKey Unbind = new(28);

    /// <summary>One node's metrics (admin).</summary>
    public static readonly ApiKey DescribeMetrics = new(29);

    /// <summary>Chooses a SASL mechanism.</summary>
    public static readonly ApiKey SaslHandshake = new(30);

    /// <summary>One step of SASL authentication.</summary>
    public static readonly ApiKey SaslAuthenticate = new(31);

    /// <summary>Sets or removes a user's SCRAM credential (admin).</summary>
    public static readonly ApiKey AlterUser = new(32);

    /// <summary>Lists the users with a SCRAM credential (admin).</summary>
    public static readonly ApiKey DescribeUsers = new(33);

    /// <summary>Creates a tenant (cluster admin).</summary>
    public static readonly ApiKey CreateTenant = new(34);

    /// <summary>Deletes an empty tenant (cluster admin).</summary>
    public static readonly ApiKey DeleteTenant = new(35);

    /// <summary>Lists tenants.</summary>
    public static readonly ApiKey DescribeTenants = new(36);

    /// <summary>Adds and removes role bindings (cluster admin).</summary>
    public static readonly ApiKey AlterRoleBindings = new(37);

    /// <summary>Lists role bindings (cluster admin).</summary>
    public static readonly ApiKey DescribeRoleBindings = new(38);

    /// <summary>Who the connection acts as.</summary>
    public static readonly ApiKey WhoAmI = new(39);

    /// <summary>Adds a node to the cluster (cluster admin).</summary>
    public static readonly ApiKey AddNode = new(40);

    /// <summary>Drains a node and then removes it (cluster admin).</summary>
    public static readonly ApiKey RemoveNode = new(41);

    /// <summary>Lists the cluster's nodes (cluster viewers).</summary>
    public static readonly ApiKey DescribeNodes = new(42);

    /// <summary>Node to node, not for clients: a group's leader reports the voters in place.</summary>
    public static readonly ApiKey SettleVoters = new(43);

    /// <summary>Node to node, not for clients: a queue's leader forwards messages to its dead-letter queue.</summary>
    public static readonly ApiKey DeadLetter = new(44);

    /// <summary>Node to node, not for clients: a partition leader asks the coordinator whether a transaction is open.</summary>
    public static readonly ApiKey VerifyTxn = new(45);

    /// <summary>Node to node, not for clients: the metadata leader asks a partition leader whether it holds anything.</summary>
    public static readonly ApiKey CheckEmpty = new(46);

    /// <summary>Settles a queue's ready messages, on the queue's leader (tenant admin, ADR 0064).</summary>
    public static readonly ApiKey PurgeQueue = new(47);

    /// <summary>Moves a dead-letter queue's ready messages back to where they came from (tenant admin, ADR 0064).</summary>
    public static readonly ApiKey Requeue = new(48);

    /// <summary>Pins a partition's leader to one of its voters, or unpins it (cluster admin, ADR 0065).</summary>
    public static readonly ApiKey MoveLeader = new(49);

    /// <summary>Ends a user's or group's sessions and refuses their tokens issued before a time (cluster admin, ADR 0070).</summary>
    public static readonly ApiKey RevokeSessions = new(50);

    /// <summary>Raises a runtime stream's partition count (tenant admin, ADR 0074).</summary>
    public static readonly ApiKey CreatePartitions = new(51);

    /// <summary>Adds a client certificate to the cluster's revocation list (cluster admin).</summary>
    public static readonly ApiKey RevokeCertificate = new(52);

    /// <summary>Lists the client certificates the cluster has seen or had revoked (cluster admin, ADR 0091).</summary>
    public static readonly ApiKey DescribeCertificates = new(53);

    /// <summary>Broker nodes only: a node reports client certificates it accepted (ADR 0091). Clients must not send it.</summary>
    public static readonly ApiKey RecordCertificates = new(54);

    /// <summary>Asks for a client certificate with a signing request (cluster admin, ADR 0092).</summary>
    public static readonly ApiKey RequestCertificate = new(55);

    /// <summary>Lists the certificate requests (cluster admin, ADR 0092).</summary>
    public static readonly ApiKey DescribeCertificateRequests = new(56);

    /// <summary>The CA holder records the certificate it signed for a request (cluster admin, ADR 0092).</summary>
    public static readonly ApiKey RecordCertificate = new(57);

    /// <summary>Places a partition's replicas on named nodes (cluster admin, ADR 0115).</summary>
    public static readonly ApiKey ReassignPartition = new(58);

    /// <summary>Lists the open client sessions of the node asked (ADR 0121).</summary>
    public static readonly ApiKey DescribeSessions = new(59);

    /// <summary>Renews the client certificate the connection was made with (ADR 0123).</summary>
    public static readonly ApiKey RenewCertificate = new(60);

    /// <summary>Changes a rolling upgrade: pauses or resumes restart turns, gives one back, raises the cluster version (ADR 0127).</summary>
    public static readonly ApiKey AlterUpgrade = new(64);

    /// <summary>Where a rolling upgrade stands (cluster admin or viewer, ADR 0127).</summary>
    public static readonly ApiKey DescribeUpgrade = new(65);

    /// <summary>Records an access token whose secret the client drew; only its hash is sent (ADR 0133).</summary>
    public static readonly ApiKey CreateToken = new(66);

    /// <summary>Lists access tokens, never their secrets (ADR 0133).</summary>
    public static readonly ApiKey DescribeTokens = new(67);

    /// <summary>Revokes an access token: its sessions end on every node (ADR 0133).</summary>
    public static readonly ApiKey RevokeToken = new(68);

    /// <summary>Sets or removes a storage limit of a tenant or a name prefix in it (ADR 0147).</summary>
    public static readonly ApiKey AlterQuota = new(69);

    /// <summary>The storage limits and usage the asker may see, from the metadata leader (ADR 0147).</summary>
    public static readonly ApiKey DescribeQuotas = new(70);

    /// <summary>Sets or removes a byte rate of a tenant, or of a user or group in it, on each node (ADR 0148).</summary>
    public static readonly ApiKey AlterRate = new(71);

    /// <summary>Sets or removes an open-connection limit of a user, a group or every principal, on each node (ADR 0148).</summary>
    public static readonly ApiKey AlterConnectionLimit = new(72);

    /// <summary>The rates and connection limits the asker may see, from any node (ADR 0148).</summary>
    public static readonly ApiKey DescribeLimits = new(73);

    /// <summary>Audit events from an offset on, filtered, with a cursor; on the audit group's leader (ADR 0149).</summary>
    public static readonly ApiKey DescribeAudit = new(74);

    /// <summary>Deletes consumer groups without members, each with its committed offsets, on the coordinator (ADR 0154).</summary>
    public static readonly ApiKey DeleteGroups = new(77);

    /// <summary>Deletes a group's committed offsets of partitions of streams no member reads (ADR 0154).</summary>
    public static readonly ApiKey DeleteOffsets = new(78);

    /// <summary>Adds Kafka ACLs to a tenant (ADR 0156).</summary>
    public static readonly ApiKey CreateAcls = new(79);

    /// <summary>A tenant's Kafka ACLs that a filter matches (ADR 0156).</summary>
    public static readonly ApiKey DescribeAcls = new(80);

    /// <summary>Removes a tenant's Kafka ACLs that any of the filters matches (ADR 0156).</summary>
    public static readonly ApiKey DeleteAcls = new(81);

    /// <summary>Moves stream partitions' log starts forward, on each partition's leader (ADR 0161).</summary>
    public static readonly ApiKey DeleteRecords = new(82);

    /// <summary>Sets and removes a group's Kafka group configs, on the metadata leader.</summary>
    public static readonly ApiKey AlterGroupConfigs = new(83);

    /// <summary>The Kafka group configs in force for some groups.</summary>
    public static readonly ApiKey DescribeGroupConfigs = new(84);

    /// <summary>Node to node, not for clients: a share group's settled state on a partition, read.</summary>
    public static readonly ApiKey ReadShareState = new(85);

    /// <summary>Node to node, not for clients: a share group's settled state on a partition, written.</summary>
    public static readonly ApiKey WriteShareState = new(86);

    /// <summary>Node to node, not for clients: the coordinator asks a partition leader to write a transaction marker.</summary>
    public static readonly ApiKey WriteTxnMarkers = new(1000);

    /// <summary>
    /// The keys this library has request and response types for, all at version 0. Keys 54, 85 and 86 are for broker
    /// nodes only; they are here so the codec reads and writes them, and the client has no method for them. The node-internal
    /// keys 43, 44, 45, 46 and 1000 are constants only.
    /// </summary>
    public static readonly IReadOnlyList<ApiVersionRange> Implemented = new[]
    {
        Range(ApiVersions), Range(Metadata), Range(FindCoordinator), Range(Produce), Range(Fetch),
        Range(ListOffsets),
        Range(InitProducer), Range(AddPartitionsToTxn), Range(EndTxn), Range(Subscribe), Range(Credit),
        Range(Ack), Range(Nack), Range(Unsubscribe), Range(GroupHeartbeat), Range(CommitOffsets),
        Range(OffsetFetch), Range(AddOffsetsToTxn), Range(CreateStream), Range(CreateQueue),
        Range(DeclareExchange), Range(Bind), Range(DeleteResource), Range(DescribeConfigs),
        Range(AlterConfigs), Range(Unbind), Range(DescribeMetrics), Range(SaslHandshake),
        Range(SaslAuthenticate), Range(AlterUser), Range(DescribeUsers), Range(CreateTenant),
        Range(DeleteTenant), Range(DescribeTenants), Range(AlterRoleBindings),
        Range(DescribeRoleBindings), Range(WhoAmI), Range(AddNode), Range(RemoveNode),
        Range(DescribeNodes), Range(PurgeQueue), Range(Requeue), Range(MoveLeader), Range(RevokeSessions),
        Range(CreatePartitions), Range(RevokeCertificate), Range(DescribeCertificates), Range(RecordCertificates),
        Range(RequestCertificate), Range(DescribeCertificateRequests), Range(RecordCertificate), Range(ReassignPartition), Range(DescribeSessions), Range(RenewCertificate),
        Range(AlterUpgrade), Range(DescribeUpgrade), Range(CreateToken), Range(DescribeTokens), Range(RevokeToken),
        Range(AlterQuota), Range(DescribeQuotas), Range(AlterRate), Range(AlterConnectionLimit),
        Range(DescribeLimits), Range(DescribeAudit), Range(DeleteGroups), Range(DeleteOffsets), Range(CreateAcls),
        Range(DescribeAcls), Range(DeleteAcls), Range(DeleteRecords), Range(AlterGroupConfigs),
        Range(DescribeGroupConfigs), Range(ReadShareState), Range(WriteShareState), Range(Publish),
    };

    private static ApiVersionRange Range(ApiKey key) => new(key, 0, 0);

    /// <summary>Whether <paramref name="key"/> is a client-facing key this library has request types for.</summary>
    internal static bool IsClientKey(ApiKey key)
    {
        foreach (ApiVersionRange r in Implemented)
        {
            if (r.ApiKey == key)
            {
                return true;
            }
        }
        return false;
    }

    /// <summary>Whether this library speaks <paramref name="version"/> of this key.</summary>
    public bool IsImplemented(int version)
    {
        foreach (ApiVersionRange r in Implemented)
        {
            if (r.ApiKey == this)
            {
                return r.Contains(version);
            }
        }
        return false;
    }
}
