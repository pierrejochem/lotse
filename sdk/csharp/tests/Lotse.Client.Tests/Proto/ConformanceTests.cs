using System;
using System.Collections.Generic;
using System.Linq;
using Lotse.Proto;
using Xunit;

namespace Lotse.Client.Tests.Proto;

/// <summary>Every frame the broker's codec wrote is decoded here and written again byte for byte.</summary>
public class ConformanceTests
{
    [Fact]
    public void EveryRequestRoundTrips()
    {
        List<string[]> vectors = Vectors.Lines("requests.hex");
        Assert.True(vectors.Count >= 40, "the vectors cover every client request");
        foreach (string[] v in vectors)
        {
            if (Tagged(v))
            {
                continue; // AHeaderTagRidesOnItsFrame
            }
            byte[] frame = Vectors.Hex(v[1]);
            Frames.DecodedRequest decoded = Frames.DecodeRequest(frame);
            Assert.Empty(decoded.ReadAtLeast);
            uint correlationId = uint.Parse(v[0].Split('-')[1]) + 1;
            Assert.Equal(correlationId, decoded.Header.CorrelationId);
            Assert.Equal(0, decoded.Header.ApiVersion);
            Assert.Equal(0, decoded.Header.Flags);
            Assert.Equal(decoded.Request.ApiKey, decoded.Header.ApiKey);
            Assert.Equal(v[1], Vectors.Hex(Frames.EncodeRequest(correlationId, decoded.Request)));
        }
    }

    /// <summary>The samples of header tag 0 ride on a frame of their own, labelled <c>-tagged-</c> with correlation id 900.</summary>
    private static bool Tagged(string[] v) => v[0].Contains("-tagged-", StringComparison.Ordinal);

    /// <summary>
    /// Header tag 0: <c>read_at_least</c> on a request, <c>applied</c> on a response, read as the broker wrote them and
    /// written again byte for byte; an empty list writes no tag.
    /// </summary>
    [Fact]
    public void AHeaderTagRidesOnItsFrame()
    {
        string[] req = Vectors.Lines("requests.hex").First(Tagged);
        Frames.DecodedRequest r = Frames.DecodeRequest(Vectors.Hex(req[1]));
        Assert.Equal(900u, r.Header.CorrelationId);
        Assert.Equal(new Request.DescribeNodes(), r.Request);
        var wanted = new[] { new GroupIndex(1, 7), new GroupIndex(2, ulong.MaxValue) };
        Assert.Equal(wanted, r.ReadAtLeast);
        Assert.Equal(req[1], Vectors.Hex(Frames.EncodeRequest(900, wanted, r.Request)));
        Assert.Equal(Frames.EncodeRequest(900, r.Request), Frames.EncodeRequest(900, Array.Empty<GroupIndex>(), r.Request));

        string[] res = Vectors.Lines("responses.hex").First(Tagged);
        var key = new ApiKey(ushort.Parse(res[1]));
        Frames.DecodedResponse d = Frames.DecodeResponse(Vectors.Hex(res[2]), key);
        Assert.Equal(900u, d.CorrelationId);
        Assert.Equal(new Response.Outcome(ErrorCode.None, null), d.Response);
        Assert.Equal(new[] { new GroupIndex(1, 9) }, d.Applied);
        Assert.Equal(res[2], Vectors.Hex(Frames.EncodeResponse(900, d.Applied, d.Response)));
    }

    /// <summary>A header index count larger than the field holds is refused, not trusted.</summary>
    [Fact]
    public void AHeaderIndexCountBeyondTheFieldIsRefused()
    {
        var w = new Writer();
        w.U16(ApiKey.DescribeNodes.Id).U16(0).U32(1).U16(0);
        var v = new Writer();
        v.U32(2).U64(1).U64(7);
        w.Tags(new[] { new Tag(0, Lotse.Record.ByteString.CopyOf(v.ToByteArray())) });
        new Request.DescribeNodes().Write(w);
        var e = Assert.Throws<DecodeException>(() => Frames.DecodeRequest(w.ToByteArray()));
        Assert.Equal(DecodeErrorKind.Malformed, e.Kind);
    }

    /// <summary>
    /// The zone reads' message tags: <c>Fetch</c> tag 1 <c>zone</c>, a fetched partition's tag 1
    /// <c>preferred_replica</c> and <c>FindCoordinator</c>'s tag 0 <c>voters</c>.
    /// </summary>
    [Fact]
    public void ZoneTagsAreReadAsTheBrokerWroteThem()
    {
        bool zone = false;
        foreach (string[] v in Vectors.Lines("requests.hex"))
        {
            if (Frames.DecodeRequest(Vectors.Hex(v[1])).Request is Request.Fetch { Zone: not null } f)
            {
                zone = true;
                Assert.Equal("eu-1", f.Zone);
                Assert.True(f.AllowFollower);
            }
        }
        bool preferred = false;
        bool voters = false;
        foreach (string[] v in Vectors.Lines("responses.hex"))
        {
            Response r = Frames.DecodeResponse(Vectors.Hex(v[2]), new ApiKey(ushort.Parse(v[1]))).Response;
            if (r is Response.Fetch f)
            {
                foreach (Messages.FetchPartitionResponse p in f.Resources.SelectMany(x => x.Partitions))
                {
                    if (p.PreferredReplica is not null)
                    {
                        preferred = true;
                        Assert.Equal(2u, p.PreferredReplica);
                    }
                }
            }
            if (r is Response.FindCoordinator c && c.Voters.Count > 0)
            {
                voters = true;
                Assert.Equal(new uint[] { 1, 2, 3 }, c.Voters);
            }
        }
        Assert.True(zone && preferred && voters);
    }

    [Fact]
    public void EveryRequestKeyIsCovered()
    {
        var seen = new SortedSet<int>();
        foreach (string[] v in Vectors.Lines("requests.hex"))
        {
            seen.Add(Frames.DecodeRequest(Vectors.Hex(v[1])).Header.ApiKey.Id);
        }
        foreach (ApiVersionRange r in ApiKey.Implemented)
        {
            Assert.True(seen.Contains(r.ApiKey.Id), "no vector for API key " + r.ApiKey.Id);
        }
    }

    [Fact]
    public void EveryResponseRoundTrips()
    {
        List<string[]> vectors = Vectors.Lines("responses.hex");
        Assert.True(vectors.Count >= 40);
        foreach (string[] v in vectors)
        {
            if (Tagged(v))
            {
                continue; // AHeaderTagRidesOnItsFrame
            }
            byte[] frame = Vectors.Hex(v[2]);
            var key = new ApiKey(ushort.Parse(v[1]));
            Frames.DecodedResponse decoded = Frames.DecodeResponse(frame, key);
            Assert.Empty(decoded.Applied);
            uint correlationId = uint.Parse(v[0].Split('-')[1]);
            Assert.Equal(correlationId, decoded.CorrelationId);
            Assert.Equal(correlationId, Frames.ResponseCorrelationId(frame));
            Assert.Equal(v[2], Vectors.Hex(Frames.EncodeResponse(correlationId, decoded.Response)));
        }
    }

    [Fact]
    public void EveryPushRoundTrips()
    {
        foreach (string[] v in Vectors.Lines("pushes.hex"))
        {
            byte[] frame = Vectors.Hex(v[1]);
            Assert.True(Frames.IsPush(frame), v[0]);
            Frames.DeliverPush push = Frames.DecodePush(frame);
            Assert.Equal(v[1], Vectors.Hex(Frames.EncodePush(push)));
        }
    }

    [Fact]
    public void ThePushLayoutPutsTheSubscriptionIdFirstInTheBody()
    {
        // correlation 0 | flags PUSH | no tags | api key 11 | version 0 | subscription id | error | ...
        byte[] frame = Vectors.Hex(Vectors.Lines("pushes.hex")[0][1]);
        Assert.Equal(new byte[] { 0, 0, 0, 0, 1, 0, 0, 11, 0, 0, 0, 3, 0, 0, 0, 0, 0 }, Vectors.Cut(frame, 17));
        Frames.DeliverPush push = Frames.DecodePush(frame);
        Assert.Equal(3u, push.SubscriptionId);
        Assert.Equal(ErrorCode.None, push.Error);
        Assert.Equal(2, push.Deliveries.Count);
        Assert.Equal(42UL, push.Deliveries[1].Offset);
        Assert.Equal(3, push.Deliveries[1].DeliveryCount);
        Frames.DeliverPush ended = Frames.DecodePush(Vectors.Hex(Vectors.Lines("pushes.hex")[1][1]));
        Assert.Equal(ErrorCode.NotLeader, ended.Error);
        Assert.Equal(new LeaderHint(1, 7), ended.LeaderHint);
    }

    [Fact]
    public void ATruncatedFrameIsRefusedAtEveryCut()
    {
        foreach (string[] v in Vectors.Lines("requests.hex"))
        {
            byte[] frame = Vectors.Hex(v[1]);
            for (int cut = 0; cut < frame.Length; cut++)
            {
                byte[] part = Vectors.Cut(frame, cut);
                Assert.Throws<DecodeException>(() => Frames.DecodeRequest(part));
            }
        }
        foreach (string[] v in Vectors.Lines("responses.hex"))
        {
            byte[] frame = Vectors.Hex(v[2]);
            var key = new ApiKey(ushort.Parse(v[1]));
            for (int cut = 0; cut < frame.Length; cut++)
            {
                byte[] part = Vectors.Cut(frame, cut);
                Assert.Throws<DecodeException>(() => Frames.DecodeResponse(part, key));
            }
        }
        foreach (string[] v in Vectors.Lines("pushes.hex"))
        {
            byte[] frame = Vectors.Hex(v[1]);
            for (int cut = 0; cut < frame.Length; cut++)
            {
                byte[] part = Vectors.Cut(frame, cut);
                Assert.Throws<DecodeException>(() => Frames.DecodePush(part));
            }
        }
    }

    [Fact]
    public void AFrameWithTrailingBytesIsRefused()
    {
        foreach (string[] v in Vectors.Lines("requests.hex"))
        {
            byte[] longer = Vectors.Longer(Vectors.Hex(v[1]));
            var e = Assert.Throws<DecodeException>(() => Frames.DecodeRequest(longer));
            Assert.Equal(DecodeErrorKind.Malformed, e.Kind);
        }
        foreach (string[] v in Vectors.Lines("responses.hex"))
        {
            byte[] longer = Vectors.Longer(Vectors.Hex(v[2]));
            var key = new ApiKey(ushort.Parse(v[1]));
            var e = Assert.Throws<DecodeException>(() => Frames.DecodeResponse(longer, key));
            Assert.Equal(DecodeErrorKind.Malformed, e.Kind);
        }
        foreach (string[] v in Vectors.Lines("pushes.hex"))
        {
            byte[] longer = Vectors.Longer(Vectors.Hex(v[1]));
            Assert.Throws<DecodeException>(() => Frames.DecodePush(longer));
        }
    }

    [Fact]
    public void ErrorCodesHaveTheBrokersNamesAndRetryClasses()
    {
        foreach (string[] v in Vectors.Lines("error-codes.txt"))
        {
            var code = new ErrorCode(ushort.Parse(v[0]));
            Assert.Equal(v[1], code.CodeName);
            Assert.Equal(bool.Parse(v[2]), code.Retriable);
        }
    }

    [Fact]
    public void TheErrorFlagIsCheckedBeforeTheTypedBody()
    {
        // A response with the ERROR flag whose body would be nonsense as a Produce response.
        foreach (string[] v in Vectors.Lines("responses.hex"))
        {
            byte[] frame = Vectors.Hex(v[2]);
            if ((frame[4] & Flags.Error) == 0)
            {
                continue;
            }
            foreach (ApiKey key in new[] { ApiKey.Produce, ApiKey.Fetch, ApiKey.Metadata, ApiKey.DescribeMetrics })
            {
                Response r = Frames.DecodeResponse(frame, key).Response;
                Assert.True(r is Response.Failed or Response.Refused, v[0]);
            }
        }
        // And without the flag the same bytes are read as the typed body, which fails for the wrong key.
        byte[] failed = Vectors.Hex(Vectors.Lines("responses.hex").Find(v => v[0].EndsWith("Error"))![2]);
        failed[4] = 0;
        Assert.Throws<DecodeException>(() => Frames.DecodeResponse(failed, ApiKey.Produce));
    }

    [Fact]
    public void ARefusalCarriesItsReason()
    {
        bool found = false;
        foreach (string[] v in Vectors.Lines("responses.hex"))
        {
            Response r = Frames.DecodeResponse(Vectors.Hex(v[2]), new ApiKey(ushort.Parse(v[1]))).Response;
            if (r is Response.Refused refused)
            {
                found = true;
                Assert.Equal(ErrorCode.Unauthorized, refused.Code);
                Assert.Equal("no producer role for orders in shop", refused.Message);
            }
        }
        Assert.True(found);
    }

    /// <summary>
    /// The access token messages (ADR 0133), keys 66 to 68, read into the values the broker's samples hold; the round
    /// trip byte for byte is <see cref="EveryRequestRoundTrips"/> and <see cref="EveryResponseRoundTrips"/>.
    /// </summary>
    [Fact]
    public void TokenMessagesReadAsTheBrokerWroteThem()
    {
        var requests = new List<Request>();
        foreach (string[] v in Vectors.Lines("requests.hex"))
        {
            Request r = Frames.DecodeRequest(Vectors.Hex(v[1])).Request;
            if (r is Request.CreateToken or Request.DescribeTokens or Request.RevokeToken)
            {
                requests.Add(r);
            }
        }
        byte[] hash = new byte[32];
        Array.Fill(hash, (byte)0xab);
        Assert.Equal(
            new Request[]
            {
                new Request.CreateToken("ci", "alice", 2, Lotse.Record.ByteString.CopyOf(hash)),
                new Request.DescribeTokens(null),
                new Request.DescribeTokens("alice"),
                new Request.RevokeToken(41),
            },
            requests);

        var responses = new List<Response>();
        foreach (string[] v in Vectors.Lines("responses.hex"))
        {
            ushort key = ushort.Parse(v[1]);
            if (key is >= 66 and <= 68)
            {
                responses.Add(Frames.DecodeResponse(Vectors.Hex(v[2]), new ApiKey(key)).Response);
            }
        }
        Assert.Equal(4, responses.Count);
        Assert.Equal(new Response.CreateToken(ErrorCode.None, null, 41, 1_757_776_000_000UL, null), responses[0]);
        Assert.Equal(new Response.CreateToken(ErrorCode.NotLeader, null, 0, 0, new LeaderHint(2, 7)), responses[1]);
        // A record's list compares by reference: the entries are compared one by one.
        var described = Assert.IsType<Response.DescribeTokens>(responses[2]);
        Assert.Equal(ErrorCode.None, described.Error);
        Assert.Null(described.LeaderHint);
        Assert.Equal(
            new[]
            {
                new Messages.TokenEntry(41, "ci", "alice", 1_749_995_000_000UL, 1_757_776_000_000UL, "admin"),
                new Messages.TokenEntry(42, "laptop", "bob", 1_749_996_000_000UL, 1_752_588_000_000UL, "bob"),
            },
            described.Tokens);
        Assert.Equal(new Response.Admin(ErrorCode.None, null, null), responses[3]);
    }

    /// <summary>Tag 0 of a session entry: the id of the access token it signed in with, only for mechanism 4 (ADR 0133).</summary>
    [Fact]
    public void ASessionNamesItsTokenId()
    {
        bool found = false;
        foreach (string[] v in Vectors.Lines("responses.hex"))
        {
            Response r = Frames.DecodeResponse(Vectors.Hex(v[2]), new ApiKey(ushort.Parse(v[1]))).Response;
            if (r is Response.DescribeSessions d)
            {
                found = true;
                Assert.Equal(3, d.Sessions.Count);
                foreach (Messages.SessionEntry s in d.Sessions)
                {
                    bool token = s.Mechanism == Messages.SessionMechanism.Token;
                    Assert.Equal(token ? 41UL : (ulong?)null, s.TokenId);
                }
                Assert.Equal(Messages.SessionMechanism.Token, d.Sessions[1].Mechanism);
            }
        }
        Assert.True(found);
    }

    /// <summary>Tags 0 and 1 of a partition in a metadata answer: its pinned leader and placement (ADR 0121).</summary>
    [Fact]
    public void PinsAndPlacementsAreReadFromTheirPartitions()
    {
        bool found = false;
        foreach (string[] v in Vectors.Lines("responses.hex"))
        {
            Response r = Frames.DecodeResponse(Vectors.Hex(v[2]), new ApiKey(ushort.Parse(v[1]))).Response;
            if (r is Response.Metadata m)
            {
                foreach (Messages.ResourceMetadata res in m.Resources)
                {
                    foreach (Messages.PartitionMetadata p in res.Partitions)
                    {
                        // Only partition 0 of "orders" has a pin (node 2) and a placement.
                        bool set = res.Name == "orders" && p.Partition == 0;
                        found |= set;
                        Assert.Equal(set ? 2u : 0u, p.PinnedLeader);
                        Assert.Equal(set, p.Placed);
                    }
                }
            }
        }
        Assert.True(found);
    }

    /// <summary>Tag 3 of a metrics answer: ready messages per priority level and the subscriptions' states (ADR 0120).</summary>
    [Fact]
    public void QueueDetailsAreReadIntoTheirQueues()
    {
        bool found = false;
        foreach (string[] v in Vectors.Lines("responses.hex"))
        {
            Response r = Frames.DecodeResponse(Vectors.Hex(v[2]), new ApiKey(ushort.Parse(v[1]))).Response;
            if (r is Response.DescribeMetrics m && m.Queues.Count > 0)
            {
                found = true;
                Messages.QueueMetrics q = m.Queues[0];
                Assert.Equal(new ulong[] { 2, 1, 1 }, q.ReadyByLevel);
                Assert.Equal(1UL, q.ReadyLevelUnread);
                Assert.Equal(Messages.ConsumerState.Active, q.Consumers[0].State);
                Assert.Equal(Messages.ConsumerState.Standby, q.Consumers[1].State);
                Assert.Equal("10.0.0.9:40100", q.Consumers[1].Peer);
                // Tags 4 to 6 (ADR 0122).
                Messages.PartitionMetrics p = m.Partitions[0];
                Assert.Equal(1_763_000_000_000L, p.OldestTimestampMs);
                Assert.Equal(1U, p.OpenTransactions);
                Assert.Equal(2048UL, q.Consumers[0].InFlightBytes);
                Assert.Equal(0UL, q.Consumers[1].InFlightBytes);
                Assert.Equal(new Messages.DiskMetrics(1UL << 30, true), m.Disk);
                // Tag 7: Kafka share groups.
                Assert.Equal(
                    new[]
                    {
                        new Messages.ShareMetrics("default", "pipe", 7, 2, 12, 1UL << 33, 5, 1),
                        new Messages.ShareMetrics("shop", "pipe", 9, 0, 0, 3, 0, 0),
                    },
                    m.Shares);
                Assert.Equal(4UL, m.SharesLeftOut);
            }
        }
        Assert.True(found);
    }

    [Fact]
    public void LeaderHintsAreDecodedWhereTheyAreTagBlocks()
    {
        bool produce = false;
        bool describe = false;
        foreach (string[] v in Vectors.Lines("responses.hex"))
        {
            Response r = Frames.DecodeResponse(Vectors.Hex(v[2]), new ApiKey(ushort.Parse(v[1]))).Response;
            if (r is Response.Produce p)
            {
                foreach (var res in p.Resources)
                {
                    foreach (var part in res.Partitions)
                    {
                        if (part.Error == ErrorCode.NotLeader)
                        {
                            Assert.Equal(new LeaderHint(2, 9), part.LeaderHint);
                            produce = true;
                        }
                        else
                        {
                            Assert.Null(part.LeaderHint);
                        }
                    }
                }
            }
            if (r is Response.DescribeRoleBindings { LeaderHint: not null } d)
            {
                Assert.Equal(new LeaderHint(3, 9), d.LeaderHint);
                describe = true;
            }
        }
        Assert.True(produce && describe);
        Assert.False(Frames.IsPush(Vectors.Hex(Vectors.Lines("responses.hex")[0][2])));
    }

    /// <summary>
    /// The group admin, ACL and record deletion requests (keys 77 to 82, ADR 0154, 0156, 0161) read as the broker's
    /// samples wrote them, field by field; the tests above write them again byte for byte.
    /// </summary>
    [Fact]
    public void the_vector_round_trips()
    {
        List<Request> requests = Vectors.Lines("requests.hex").Select(v => Frames.DecodeRequest(Vectors.Hex(v[1])).Request).ToList();
        List<Request.DeleteGroups> groups = requests.OfType<Request.DeleteGroups>().ToList();
        Assert.Equal(2, groups.Count);
        Assert.Equal(new[] { "pipe" }, groups[0].GroupIds);
        Assert.Equal(Messages.DefaultTenant, groups[0].Tenant);
        Assert.Equal(new[] { "pipe", "old" }, groups[1].GroupIds);
        Assert.Equal("shop", groups[1].Tenant);
        Request.DeleteOffsets offsets = requests.OfType<Request.DeleteOffsets>().Single();
        Assert.Equal(("pipe", "shop"), (offsets.GroupId, offsets.Tenant));
        Assert.Equal(7ul, offsets.Resources.Single().ResourceId);
        Assert.Equal(new uint[] { 0, 2 }, offsets.Resources.Single().Partitions);
        Request.CreateAcls create = requests.OfType<Request.CreateAcls>().Single();
        Assert.Equal("shop", create.Tenant);
        Assert.Equal(new Messages.AclBinding(2, "pay", 4, "Group:ops", "10.0.0.7", 4, 2), create.Acls[1]);
        Assert.Equal(
            new Messages.AclFilter(2, "orders", Messages.AclCode.Match, null, null, Messages.AclCode.Any, 3),
            requests.OfType<Request.DescribeAcls>().ElementAt(1).Filter);
        Request.DeleteAcls delete = requests.OfType<Request.DeleteAcls>().Single();
        Assert.Equal(new[] { "User:alice", null }, delete.Filters.Select(f => f.Principal));
        Assert.Equal(Messages.AclFilter.All, delete.Filters[1]);
        Request.DeleteRecords records = requests.OfType<Request.DeleteRecords>().Single();
        Assert.Equal(30_000u, records.TimeoutMs);
        Assert.Equal(
            new[] { new Messages.DeleteRecordsPartition(0, 120), new Messages.DeleteRecordsPartition(2, -1) },
            records.Resources.Single().Partitions);

        List<Response> responses = Vectors.Lines("responses.hex")
            .Where(v => !Tagged(v))
            .Select(v => Frames.DecodeResponse(Vectors.Hex(v[2]), new ApiKey(ushort.Parse(v[1]))).Response)
            .ToList();
        Assert.Equal(
            new[] { ErrorCode.None, ErrorCode.GroupNotEmpty, ErrorCode.GroupNotFound },
            responses.OfType<Response.DeleteGroups>().Single().Results.Select(g => g.Error));
        Assert.Equal(
            new[]
            {
                new Messages.DeleteRecordsPartitionResult(0, ErrorCode.None, 120, null),
                new Messages.DeleteRecordsPartitionResult(2, ErrorCode.NotLeader, 0, new LeaderHint(3, 4)),
            },
            responses.OfType<Response.DeleteRecords>().Single().Resources.Single().Partitions);
        List<Response.DeleteAcls> deleted = responses.OfType<Response.DeleteAcls>().ToList();
        Assert.Equal(new[] { 2, 0 }, deleted.Select(d => d.Results.Count));
        Assert.Equal("ACLs need cluster version 0.5", deleted[1].ErrorMsg);
    }

    /// <summary>The group config and share state requests (keys 83 to 86) read as the broker's samples wrote them, field by field.</summary>
    [Fact]
    public void group_configs_and_share_states_read_as_the_broker_wrote_them()
    {
        List<Request> requests = Vectors.Lines("requests.hex").Select(v => Frames.DecodeRequest(Vectors.Hex(v[1])).Request).ToList();
        List<Request.AlterGroupConfigs> alter = requests.OfType<Request.AlterGroupConfigs>().ToList();
        Assert.Equal(2, alter.Count);
        Assert.Equal(("pipe", "shop", false), (alter[0].Group, alter[0].Tenant, alter[0].ValidateOnly));
        Assert.Equal(new[] { new Messages.Config("share.delivery.count.limit", "7") }, alter[0].Set);
        Assert.Equal(new[] { "share.record.lock.duration.ms" }, alter[0].Delete);
        Assert.Equal(("pipe", "default", true), (alter[1].Group, alter[1].Tenant, alter[1].ValidateOnly));
        Assert.Equal(new[] { new Messages.Config("share.auto.offset.reset", "earliest") }, alter[1].Set);
        Assert.Empty(alter[1].Delete);
        Request.DescribeGroupConfigs describe = requests.OfType<Request.DescribeGroupConfigs>().Single();
        Assert.Equal(new[] { "pipe", "batch" }, describe.Groups);
        Assert.Equal("shop", describe.Tenant);
        Assert.Equal(
            new Request.ReadShareState("pipe", 1UL << 40, 3, 4, "shop"),
            requests.OfType<Request.ReadShareState>().Single());
        Request.WriteShareState write = requests.OfType<Request.WriteShareState>().Single();
        Assert.Equal(("pipe", 1UL << 40, 3u, "default"), (write.Group, write.ResourceId, write.Partition, write.Tenant));
        Assert.Equal((4, 1, 7UL, 120L), (write.LeaderEpoch, write.StateEpoch, write.WriteNumber, write.StartOffset));
        Assert.Equal(
            new[]
            {
                new Messages.ShareStateBatch(120, 124, 1, Messages.ShareBatchState.Acknowledged),
                new Messages.ShareStateBatch(125, 125, 5, Messages.ShareBatchState.Archived),
                new Messages.ShareStateBatch(126, 130, 2, Messages.ShareBatchState.Available),
            },
            write.Batches);

        List<Response> Answers(ApiKey key) => Vectors.Lines("responses.hex")
            .Where(v => !Tagged(v) && ushort.Parse(v[1]) == key.Id)
            .Select(v => Frames.DecodeResponse(Vectors.Hex(v[2]), key).Response)
            .ToList();
        Assert.Equal(
            new Response.Admin(ErrorCode.UnsupportedVersion, "group configs need cluster version 0.5", null),
            Assert.Single(Answers(ApiKey.AlterGroupConfigs)));
        var hint = new LeaderHint(3, 4);
        List<Response.DescribeGroupConfigs> described =
            Answers(ApiKey.DescribeGroupConfigs).Cast<Response.DescribeGroupConfigs>().ToList();
        Assert.Equal(2, described.Count);
        Assert.Equal((ErrorCode.None, null, null), (described[0].Error, described[0].ErrorMsg, described[0].LeaderHint));
        Assert.Equal(2, described[0].Groups.Count);
        Assert.Equal(("pipe", ErrorCode.None), (described[0].Groups[0].Group, described[0].Groups[0].Error));
        Assert.Equal(
            new[]
            {
                new Messages.GroupConfigEntry("share.delivery.count.limit", "7", Messages.GroupConfigSource.Group),
                new Messages.GroupConfigEntry("share.record.lock.duration.ms", "15000", Messages.GroupConfigSource.Cluster),
                new Messages.GroupConfigEntry("streams.assignor.name", null, Messages.GroupConfigSource.Kafka),
            },
            described[0].Groups[0].Configs);
        Assert.Equal(("", ErrorCode.InvalidRequest), (described[0].Groups[1].Group, described[0].Groups[1].Error));
        Assert.Empty(described[0].Groups[1].Configs);
        Assert.Equal((ErrorCode.NotLeader, hint), (described[1].Error, described[1].LeaderHint));
        Assert.Empty(described[1].Groups);
        List<Response.ReadShareState> read = Answers(ApiKey.ReadShareState).Cast<Response.ReadShareState>().ToList();
        Assert.Equal(2, read.Count);
        Assert.Equal((ErrorCode.None, null, true), (read[0].Error, read[0].LeaderHint, read[0].Found));
        Assert.Equal((4, 1, 7UL, 120L), (read[0].LeaderEpoch, read[0].StateEpoch, read[0].WriteNumber, read[0].StartOffset));
        Assert.Equal(new[] { new Messages.ShareStateBatch(125, 125, 5, Messages.ShareBatchState.Archiving) }, read[0].Batches);
        Assert.Equal((ErrorCode.NotLeader, hint, false), (read[1].Error, read[1].LeaderHint, read[1].Found));
        Assert.Equal((0, 0, 0UL, 0L), (read[1].LeaderEpoch, read[1].StateEpoch, read[1].WriteNumber, read[1].StartOffset));
        Assert.Empty(read[1].Batches);
        Assert.Equal(
            new Response.Outcome(ErrorCode.FencedStateEpoch, null), Assert.Single(Answers(ApiKey.WriteShareState)));
    }
}
