using System;
using System.Collections.Generic;
using System.Threading.Tasks;
using Lotse.Proto;
using Xunit;

namespace Lotse.Client.Tests.Client;

/// <summary>
/// The group admin calls against three real <c>lotse</c> processes (ADR 0154): <c>DeleteGroupsAsync</c> and
/// <c>DeleteOffsetsAsync</c>, as the Rust client's <c>delete_groups</c> and <c>delete_offsets</c>, and the group
/// configs. The changes need cluster version 0.5, which a new cluster reaches once every node has reported its release, so the first call is retried
/// while it is refused for the version. Skipped, with a message, when <c>LOTSE_BIN</c> is not set.
/// </summary>
[Collection("real cluster")]
public sealed class RealGroupAdminTests : IClassFixture<RealCluster>, IAsyncLifetime
{
    private readonly RealCluster _cluster;
    private readonly List<LotseClient> _clients = new();

    public RealGroupAdminTests(RealCluster cluster) => _cluster = cluster;

    public Task InitializeAsync() => Task.CompletedTask;

    public Task DisposeAsync()
    {
        foreach (LotseClient c in _clients)
        {
            c.Dispose();
        }
        return Task.CompletedTask;
    }

    private LotseClient NewClient()
    {
        var client = new LotseClient(ClientConfig.CreateBuilder(_cluster.Bootstrap)
            .PlaintextOnLoopback()
            .WithRequestTimeout(TimeSpan.FromSeconds(5))
            .WithRetryFor(TimeSpan.FromSeconds(60))
            .Build());
        _clients.Add(client);
        return client;
    }

    /// <summary>Retries <paramref name="action"/> while the cluster has not reached version 0.5 yet.</summary>
    private static async Task<T> AtVersion05Async<T>(Func<Task<T>> action)
    {
        DateTime deadline = DateTime.UtcNow.AddSeconds(60);
        while (true)
        {
            try
            {
                return await action();
            }
            catch (BrokerErrorException e) when (e.Code == ErrorCode.UnsupportedVersion && DateTime.UtcNow < deadline)
            {
                await Task.Delay(200);
            }
        }
    }

    /// <summary>A member of <paramref name="group"/> reading <paramref name="stream"/>, polled until it holds a position, which it commits.</summary>
    private async Task<GroupConsumer> MemberAsync(string group, string stream)
    {
        var config = GroupConfig.CreateBuilder().WithAutoCommit(false).Build();
        GroupConsumer g = await NewClient().JoinGroupAsync(group, new[] { stream }, config);
        DateTime deadline = DateTime.UtcNow.AddSeconds(30);
        while (g.Positions.Count == 0)
        {
            Assert.True(DateTime.UtcNow < deadline, "the member got partitions");
            await g.PollAsync(TimeSpan.FromMilliseconds(200));
        }
        await g.CommitAsync();
        return g;
    }

    [LotseFact]
    public async Task delete_groups_removes_an_empty_group_and_refuses_a_group_with_members()
    {
        LotseClient client = NewClient();
        await RealWaits.CreateStreamEverywhereAsync(_cluster, client, "ga-s", 1);
        await client.ProduceAsync("ga-s", 0, OutMessage.FromValue("a"));
        GroupConsumer m = await MemberAsync("ga-busy", "ga-s");
        IReadOnlyList<Messages.DeleteGroupResult> busy =
            await AtVersion05Async(() => client.DeleteGroupsAsync(new[] { "ga-busy", "ga-none" }));
        Assert.Equal(
            new[]
            {
                new Messages.DeleteGroupResult("ga-busy", ErrorCode.GroupNotEmpty),
                new Messages.DeleteGroupResult("ga-none", ErrorCode.GroupNotFound),
            },
            busy);
        await m.DisposeAsync();
        Assert.Equal(
            new[] { new Messages.DeleteGroupResult("ga-busy", ErrorCode.None) },
            await client.DeleteGroupsAsync(new[] { "ga-busy" }));
        Assert.Equal(
            new[] { new Messages.DeleteGroupResult("ga-busy", ErrorCode.GroupNotFound) },
            await client.DeleteGroupsAsync(new[] { "ga-busy" }));
    }

    [LotseFact]
    public async Task delete_offsets_removes_offsets_of_unsubscribed_streams()
    {
        LotseClient client = NewClient();
        await RealWaits.CreateStreamEverywhereAsync(_cluster, client, "go-read", 2);
        await RealWaits.CreateStreamEverywhereAsync(_cluster, client, "go-old", 1);
        await client.ProduceAsync("go-read", 0, OutMessage.FromValue("a"));
        await client.ProduceAsync("go-old", 0, OutMessage.FromValue("b"));
        // Offsets of go-old from an earlier member, then a member reading go-read.
        await (await MemberAsync("go-g", "go-old")).DisposeAsync();
        GroupConsumer m = await MemberAsync("go-g", "go-read");
        // One call, two outcomes: a stream a member reads keeps its offsets, the other loses them.
        IReadOnlyList<OffsetDeletion> mixed = await AtVersion05Async(() => client.DeleteOffsetsAsync(
            "go-g", new[] { new StreamPartition("go-read", 1), new StreamPartition("go-old", 0) }));
        Assert.Equal(
            new[]
            {
                new OffsetDeletion("go-read", 1, ErrorCode.GroupSubscribedToTopic),
                new OffsetDeletion("go-old", 0, ErrorCode.None),
            },
            mixed);
        Assert.Equal(
            new[] { new OffsetDeletion("go-read", 0, ErrorCode.GroupSubscribedToTopic) },
            await client.DeleteOffsetsAsync("go-g", new[] { new StreamPartition("go-read", 0) }));
        await m.DisposeAsync();
        BrokerErrorException e = await Assert.ThrowsAsync<BrokerErrorException>(
            () => client.DeleteOffsetsAsync("no-such-group", new[] { new StreamPartition("go-old", 0) }));
        Assert.Equal(ErrorCode.GroupNotFound, e.Code);
    }

    [LotseFact]
    public async Task group_configs_are_checked_set_read_and_returned_to_their_default()
    {
        const string limit = "share.delivery.count.limit";
        LotseClient client = NewClient();
        async Task<(string?, byte)> InForceAsync()
        {
            Messages.GroupConfigsResult g = Assert.Single(await client.DescribeGroupConfigsAsync(new[] { "gc-g" }));
            Assert.Equal(("gc-g", ErrorCode.None), (g.Group, g.Error));
            Messages.GroupConfigEntry c = Assert.Single(g.Configs, x => x.Key == limit);
            return (c.Value, c.Source);
        }
        (string?, byte) byDefault = ("5", Messages.GroupConfigSource.Kafka);
        var seven = new Dictionary<string, string> { [limit] = "7" };
        await AtVersion05Async(async () =>
        {
            await client.AlterGroupConfigsAsync("gc-g", seven, validateOnly: true);
            return 0;
        });
        Assert.Equal(byDefault, await InForceAsync()); // checked, not made
        await client.AlterGroupConfigsAsync("gc-g", seven);
        Assert.Equal(("7", Messages.GroupConfigSource.Group), await InForceAsync());
        await client.AlterGroupConfigsAsync("gc-g", null, new[] { limit });
        Assert.Equal(byDefault, await InForceAsync());
        BrokerErrorException e = await Assert.ThrowsAsync<BrokerErrorException>(
            () => client.AlterGroupConfigsAsync("gc-g", new Dictionary<string, string> { ["no.such.config"] = "1" }));
        Assert.Equal(ErrorCode.InvalidRequest, e.Code);
        Assert.NotNull(e.BrokerMessage);
        // Tag 7 of the metrics is read; without a share group it says nothing.
        foreach (NodeMetrics n in await client.NodeMetricsAsync())
        {
            Assert.NotNull(n.Metrics);
            Assert.Empty(n.Metrics.Shares);
            Assert.Equal(0UL, n.Metrics.SharesLeftOut);
        }
    }
}
