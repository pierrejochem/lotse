using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Diagnostics;
using System.Linq;
using System.Runtime.CompilerServices;
using System.Threading;
using System.Threading.Tasks;
using Lotse.Auth;
using Lotse.Net;
using Lotse.Proto;
using Lotse.Record;

namespace Lotse.Client;

/// <summary>
/// A client for Lotse streams, written to behave like the Rust client (<c>lotse-client</c>) and the Java one.
/// <para>
/// It looks up streams with <c>Metadata</c>, sends <c>Produce</c> and <c>Fetch</c> straight to each partition's
/// leader, and follows <c>NOT_LEADER</c> hints and metadata changes on its own. It connects on first use, keeps one
/// connection per broker address, and is safe to share between threads and tasks.
/// </para>
/// <para>
/// <b>Produce is idempotent by default</b> (<see cref="ClientConfig.Builder.WithIdempotence"/>). The client gets a
/// producer id from the coordinator (<c>FindCoordinator</c>, <c>InitProducer</c>), stamps every batch with it and a
/// sequence number per partition, and retries a batch whose outcome is unknown (the connection broke after sending,
/// or <c>REQUEST_TIMED_OUT</c>) with the <em>same</em> sequence; the leader recognises a batch it already has and
/// answers with its offset. Produces to one partition go out one at a time, so sequences arrive in order. Only when
/// retrying runs out of time with the outcome still unknown does the caller get <see cref="OutcomeUnknownException"/>;
/// the client then starts over with a new producer id, so later batches do not wait for a gap that may never fill. A
/// produce abandoned before its outcome is known, by cancelling its token, does the same. Without idempotence an
/// unknown outcome is never retried, since a retry could write the batch twice.
/// </para>
/// <para>
/// A <see cref="InsecureTransportException"/> (no TLS configured, or plain TCP to an address that is not loopback) is a
/// mistake in the configuration and is thrown as it is, not retried. Cancelling a token throws
/// <see cref="OperationCanceledException"/>.
/// </para>
/// </summary>
public sealed partial class LotseClient : IDisposable, IAsyncDisposable
{
    private const uint U32Max = uint.MaxValue;

    private readonly ClientConfig _cfg;
    private readonly ConnectionPool _pool;
    private volatile bool _closed;

    // Guards _brokers, _routes, _names and _exchanges.
    private readonly object _state = new();
    private readonly SortedDictionary<uint, Address> _brokers = new();
    private readonly Dictionary<PartitionKey, Route> _routes = new();
    // Each node's zone and each partition's voters, for fetching in this client's zone (ADR 0104); and partitions whose
    // replica in the zone failed, read from the leader until metadata is asked for again.
    private readonly SortedDictionary<uint, string> _zones = new();
    private readonly Dictionary<PartitionKey, IReadOnlyList<uint>> _voters = new();
    private readonly HashSet<PartitionKey> _notInZone = new();
    // The nodes the latest Metadata answer listed: the only candidates for a zone read. The maps above only grow, and a
    // node that left would otherwise cost every zone read a failed call first.
    private readonly SortedSet<uint> _listed = new();
    // The replica in this client's zone a partition's leader named as current, until metadata is asked for again.
    private readonly Dictionary<PartitionKey, uint> _zoneReplica = new();
    private readonly Dictionary<ulong, string> _names = new();

    // The metadata and coordinator groups' indexes the answers named, which a zone read asks a node to have applied.
    private readonly Zone.Indexes _indexes = new();

    // How long requests waited for throttle_ms, in ms (ADR 0148).
    private long _throttledMs;

    // Exchanges by name, and when metadata said so (Stopwatch ticks). Guarded by _state.
    private readonly Dictionary<string, (Exchange Exchange, long At)> _exchanges = new();

    private readonly object _sessionLock = new();
    private Session? _session;
    private volatile Address? _coordinatorAddress;
    // The coordinator group's voters, as the last FindCoordinator named them: where a zone offset read may go.
    private volatile IReadOnlyList<uint> _coordinatorVoters = Array.Empty<uint>();
    private readonly ConcurrentDictionary<PartitionKey, SemaphoreSlim> _partitionLocks = new();

    private long _metadataLeader = -1;
    // The audit group's leader, as last heard (ADR 0149); -1 if not known.
    private long _auditLeader = -1;
    private int _adminTurn;
    private ClientException? _fatal;
    private readonly ConditionalWeakTable<Connection, object> _seen = new();

    /// <summary>One partition's place in the cluster, as metadata last said.</summary>
    internal readonly record struct Route(ulong ResourceId, uint Leader, ulong Term);

    /// <summary>A route and the leader's address.</summary>
    internal readonly record struct Routed(Route Route, Address Address);

    private readonly record struct PartitionKey(string Stream, int Partition);

    /// <summary>A partition of one incarnation of a stream: sequences belong to it (ADR 0107).</summary>
    private readonly record struct IncarnationKey(ulong ResourceId, int Partition);

    /// <summary>The producer id this client writes with.</summary>
    private sealed class Session
    {
        internal Session(ulong producerId, ushort epoch)
        {
            ProducerId = producerId;
            Epoch = epoch;
        }

        internal ulong ProducerId { get; }

        internal ushort Epoch { get; }

        /// <summary>By resource id: a stream deleted and created again under its name has sequences of its own.</summary>
        internal Dictionary<IncarnationKey, int> Next { get; } = new();
    }

    /// <summary>What a produce is stamped with.</summary>
    private readonly record struct Stamp(ulong ProducerId, ushort Epoch, int Sequence);

    /// <summary>Creates a client. It connects on first use.</summary>
    public LotseClient(ClientConfig config)
    {
        _cfg = config ?? throw new ArgumentNullException(nameof(config));
        _pool = new ConnectionPool(config.ConnectionOptions(_indexes.Raise, ms => Interlocked.Add(ref _throttledMs, ms)));
        if (config.RenewCertificateFiles is { } files)
        {
            CancellationToken stop = _stopRenewing.Token;
            _ = Task.Run(() => KeepRenewedAsync(files.CertPemFile, files.KeyPemFile, stop));
        }
    }

    /// <summary>Stops the automatic renewal when the client closes.</summary>
    private readonly CancellationTokenSource _stopRenewing = new();

    /// <summary>Closes every connection. Calls in progress fail.</summary>
    public void Dispose()
    {
        if (_closed)
        {
            return;
        }
        _closed = true;
        _stopRenewing.Cancel();
        _stopRenewing.Dispose();
        _pool.Dispose();
    }

    /// <inheritdoc/>
    public ValueTask DisposeAsync()
    {
        Dispose();
        return ValueTask.CompletedTask;
    }

    // ---- metadata ----

    /// <summary>
    /// Asks any reachable broker for metadata and remembers the leaders.
    /// </summary>
    /// <param name="names">The resources to ask for; none asks for all.</param>
    /// <param name="cancellationToken">Stops the call.</param>
    /// <exception cref="GaveUpException">No broker answers within <see cref="ClientConfig.RetryFor"/>.</exception>
    /// <exception cref="ClientAuthenticationException">A broker does not accept the credentials.</exception>
    public async Task<Response.Metadata> MetadataAsync(
        IReadOnlyList<string>? names = null, CancellationToken cancellationToken = default)
    {
        IReadOnlyList<string> asked = names ?? Array.Empty<string>();
        var clock = Stopwatch.StartNew();
        string why = "no broker known";
        while (true)
        {
            foreach (Address addr in Candidates())
            {
                try
                {
                    Response r = await CallAsync(addr, new Request.Metadata(asked), cancellationToken).ConfigureAwait(false);
                    if (r is Response.Metadata m)
                    {
                        Learn(m);
                        return m;
                    }
                    why = "unexpected response " + r;
                }
                catch (CallFailure e)
                {
                    if (e.Outcome == CallFailure.Kind.Denied)
                    {
                        throw new ClientAuthenticationException(e.Message);
                    }
                    why = addr + ": " + e.Describe();
                }
            }
            if (clock.Elapsed >= _cfg.RetryFor)
            {
                throw new GaveUpException(_cfg.RetryFor, why);
            }
            await Task.Delay(_cfg.Backoff, cancellationToken).ConfigureAwait(false);
        }
    }

    /// <summary>Brokers known so far, then the bootstrap list, without repeats.</summary>
    private List<Address> Candidates()
    {
        var output = new List<Address>();
        lock (_state)
        {
            output.AddRange(_brokers.Values);
        }
        foreach (Address a in _cfg.Bootstrap)
        {
            if (!output.Contains(a))
            {
                output.Add(a);
            }
        }
        return output;
    }

    /// <summary>Asks every known broker and merges what they know: per name, the newest resource any of them knows.</summary>
    private async Task<List<Messages.ResourceMetadata>> MetadataFromAllAsync(string[] asked, CancellationToken ct)
    {
        return (await MetadataFromEveryAsync(asked, ct).ConfigureAwait(false)).Resources;
    }

    /// <summary>What every broker knows, as <see cref="MetadataFromAllAsync"/>, and whether every broker answered.</summary>
    private async Task<(List<Messages.ResourceMetadata> Resources, bool AllAnswered)> MetadataFromEveryAsync(
        string[] asked, CancellationToken ct)
    {
        var sorted = Candidates().OrderBy(a => a.ToString(), StringComparer.Ordinal).ToList();
        var merged = new List<Messages.ResourceMetadata>();
        bool all = true;
        foreach (Address addr in sorted)
        {
            try
            {
                if (await CallAsync(addr, new Request.Metadata(asked), ct).ConfigureAwait(false) is Response.Metadata m)
                {
                    Learn(m);
                    // A broker whose metadata may be behind its leader's answers a name it lacks with a
                    // retriable error (ADR 0145): it has not answered for that name.
                    if (m.Resources.Any(r => r.Error.Retriable))
                    {
                        all = false;
                    }
                    MergeNewest(merged, m.Resources);
                }
                else
                {
                    all = false;
                }
            }
            catch (CallFailure)
            {
                all = false; // a broker that does not answer knows nothing
            }
        }
        return (merged, all);
    }

    /// <summary>
    /// Adds what one broker knows to <paramref name="merged"/>, keeping per name the newest resource: a name deleted
    /// and created again has a new, higher id (ids grow with the metadata log), and a broker that lags may still
    /// report the old one. A resource with an error names nothing.
    /// </summary>
    internal static void MergeNewest(List<Messages.ResourceMetadata> merged, IReadOnlyList<Messages.ResourceMetadata> more)
    {
        foreach (Messages.ResourceMetadata r in more)
        {
            if (!r.Error.IsOk)
            {
                continue;
            }
            int at = merged.FindIndex(x => x.Name == r.Name);
            if (at < 0)
            {
                merged.Add(r);
            }
            else if (merged[at].ResourceId < r.ResourceId)
            {
                merged[at] = r;
            }
        }
    }

    private void Learn(Response.Metadata m)
    {
        lock (_state)
        {
            _listed.Clear();
            foreach (Messages.Broker b in m.Brokers)
            {
                if (b.Port != 0)
                {
                    _brokers[b.NodeId] = new Address(b.Host, b.Port);
                }
                _zones[b.NodeId] = b.Rack;
                _listed.Add(b.NodeId);
            }
            foreach (Messages.ResourceMetadata r in m.Resources)
            {
                if (!r.Error.IsOk)
                {
                    continue;
                }
                _names[r.ResourceId] = r.Name;
                if (r.Exchange is not null)
                {
                    _exchanges[r.Name] = (Exchange.Of(r.Name, r.ResourceId, r.Exchange), Stopwatch.GetTimestamp());
                }
                foreach (Messages.PartitionMetadata p in r.Partitions)
                {
                    var key = new PartitionKey(r.Name, (int)p.Partition);
                    _routes[key] = new Route(r.ResourceId, p.Leader, p.LeaderTerm);
                    _voters[key] = p.Voters;
                    _notInZone.Remove(key);
                    _zoneReplica.Remove(key);
                }
            }
        }
    }

    // ---- routing ----

    /// <summary>The leader's address, refreshing metadata if none is known.</summary>
    internal async Task<Routed> RouteAsync(string stream, int partition, CancellationToken ct)
    {
        Route? known;
        lock (_state)
        {
            known = _routes.TryGetValue(new PartitionKey(stream, partition), out Route r) ? r : null;
        }
        Route route = known is { Leader: not 0 } k ? k : await ResolveAsync(stream, partition, ct).ConfigureAwait(false);
        Address? addr;
        lock (_state)
        {
            addr = _brokers.GetValueOrDefault(route.Leader);
        }
        if (addr is null)
        {
            Forget(stream, partition);
            throw Attempt.Retry("no address for node " + route.Leader);
        }
        return new Routed(route, addr);
    }

    private async Task<Route> ResolveAsync(string stream, int partition, CancellationToken ct)
    {
        Response.Metadata m;
        try
        {
            m = await MetadataAsync(new[] { stream }, ct).ConfigureAwait(false);
        }
        catch (ClientException e)
        {
            throw Attempt.Fail(e);
        }
        IReadOnlyList<Messages.ResourceMetadata> resources = m.Resources;
        bool allAnswered = true;
        if (Find(resources, stream) is null)
        {
            // A resource created a moment ago may not have reached that broker yet: any broker that knows it will do.
            (List<Messages.ResourceMetadata> merged, allAnswered) =
                await MetadataFromEveryAsync(new[] { stream }, ct).ConfigureAwait(false);
            resources = merged;
        }
        Messages.ResourceMetadata? res = Find(resources, stream);
        Messages.PartitionMetadata? p = res?.Partitions.FirstOrDefault(c => c.Partition == (uint)partition);
        if (res is null || p is null)
        {
            // Only every broker saying so makes it unknown: the one that did not answer may be the metadata leader,
            // the only one that has applied a creation just answered.
            if (!allAnswered)
            {
                throw Attempt.Retry("no broker that answered knows " + stream + " yet");
            }
            throw Attempt.Fail(new UnknownStreamException(stream, partition));
        }
        uint leader = p.Leader;
        ulong term = p.LeaderTerm;
        if (leader == 0)
        {
            // Partitions created at runtime live on some nodes only: their voters know the leader.
            foreach (uint voter in p.Voters)
            {
                Address? addr;
                lock (_state)
                {
                    addr = _brokers.GetValueOrDefault(voter);
                }
                if (addr is null)
                {
                    continue;
                }
                try
                {
                    if (await CallAsync(addr, new Request.Metadata(new[] { stream }), ct).ConfigureAwait(false) is not Response.Metadata vm)
                    {
                        continue;
                    }
                    Learn(vm);
                    Messages.ResourceMetadata? vr = Find(vm.Resources, stream, mustBeOk: false);
                    if (vr is null)
                    {
                        continue;
                    }
                    foreach (Messages.PartitionMetadata vp in vr.Partitions)
                    {
                        if (vp.Partition == (uint)partition && vp.Leader != 0)
                        {
                            leader = vp.Leader;
                            term = vp.LeaderTerm;
                        }
                    }
                    if (leader != 0)
                    {
                        break;
                    }
                }
                catch (CallFailure)
                {
                    // the next voter may know
                }
            }
        }
        if (leader == 0)
        {
            throw Attempt.Retry("the partition has no leader");
        }
        return new Route(res.ResourceId, leader, term);
    }

    private static Messages.ResourceMetadata? Find(
        IReadOnlyList<Messages.ResourceMetadata> resources, string name, bool mustBeOk = true) =>
        resources.FirstOrDefault(r => r.Name == name && (!mustBeOk || r.Error.IsOk));

    internal void Forget(string stream, int partition)
    {
        lock (_state)
        {
            _routes.Remove(new PartitionKey(stream, partition));
        }
    }

    /// <summary>
    /// Follows a leader hint, or forgets the route so metadata is reloaded. A hint is followed only if its term is
    /// not older than the route's and it names another leader: an older hint comes from a node that lags.
    /// </summary>
    internal void Redirect(string stream, int partition, LeaderHint? hint)
    {
        var key = new PartitionKey(stream, partition);
        lock (_state)
        {
            if (hint is not null && _routes.TryGetValue(key, out Route r) && hint.Term >= r.Term && hint.Leader != r.Leader)
            {
                _routes[key] = new Route(r.ResourceId, hint.Leader, hint.Term);
            }
            else
            {
                _routes.Remove(key);
            }
        }
    }

    // ---- the retry loop ----

    internal async Task<T> RetryingAsync<T>(Func<Task<T>> attempt, CancellationToken ct)
    {
        var clock = Stopwatch.StartNew();
        bool maybeDone = false;
        // An attempt answered NOT_ENOUGH_REPLICAS_AFTER_APPEND wrote the batch (ADR 0150), whatever the attempts after
        // it are answered: the produce ends with that code, so its sequence stays taken.
        string? written = null;
        while (true)
        {
            ct.ThrowIfCancellationRequested();
            string why;
            ErrorCode? refused = null;
            try
            {
                return await attempt().ConfigureAwait(false);
            }
            catch (Attempt a)
            {
                switch (a.Outcome)
                {
                    case Attempt.Kind.Fail:
                        // A failed login or a refusal now says nothing of an earlier attempt whose answer was lost:
                        // that one may have been carried out. So does a full queue (ADR 0118) or a full storage
                        // limit (ADR 0147): an earlier attempt may commit at a leader that has it in its log. (An
                        // answer about the request itself, such as RESOURCE_EXISTS, is the caller's to read.)
                        ClientException e = a.Error!;
                        bool refusal = e is ClientAuthenticationException
                            || (e is BrokerErrorException b
                                && (b.Code.Equals(ErrorCode.Unauthorized)
                                    || b.Code.Equals(ErrorCode.QueueFull)
                                    || b.Code.Equals(ErrorCode.QuotaExceeded)));
                        if ((maybeDone || written is not null) && refusal)
                        {
                            throw new OutcomeUnknownException("an earlier attempt may have been carried out; then " + e.Message);
                        }
                        throw e;
                    case Attempt.Kind.Retry:
                        why = a.Message;
                        break;
                    case Attempt.Kind.Refused:
                        if (a.Code is { } c && c.Equals(ErrorCode.NotEnoughReplicasAfterAppend))
                        {
                            written = a.Message;
                        }
                        refused = a.Code;
                        why = a.Message;
                        break;
                    default:
                        maybeDone = true;
                        why = a.Message;
                        break;
                }
            }
            // A connection that could not authenticate: the same credentials will not do better on the next try.
            ClientException? failedLogin = Interlocked.Exchange(ref _fatal, null);
            if (failedLogin is not null)
            {
                throw maybeDone || written is not null
                    ? new OutcomeUnknownException("an earlier attempt may have been carried out; then " + failedLogin.Message)
                    : failedLogin;
            }
            if (clock.Elapsed >= _cfg.RetryFor)
            {
                if (maybeDone)
                {
                    throw new OutcomeUnknownException($"still unknown after {_cfg.RetryFor}: {why}");
                }
                if (written is not null)
                {
                    throw new BrokerErrorException(ErrorCode.NotEnoughReplicasAfterAppend, written + "; then " + why);
                }
                throw refused is { } code
                    ? new BrokerErrorException(code, why)
                    : new GaveUpException(_cfg.RetryFor, why);
            }
            await Task.Delay(_cfg.Backoff, ct).ConfigureAwait(false);
        }
    }

    // ---- produce ----

    /// <summary>
    /// Appends messages to a partition as one batch and returns where it went once it is committed.
    /// </summary>
    /// <param name="stream">The stream.</param>
    /// <param name="partition">The partition; Lotse's client does not choose one for you.</param>
    /// <param name="messages">At least one message.</param>
    /// <param name="cancellationToken">
    /// Stops the call. A produce cancelled before its outcome is known leaves the sequence in doubt, so an idempotent
    /// client starts over with a new producer id.
    /// </param>
    /// <exception cref="OutcomeUnknownException">The outcome is unknown after retrying; see the class description.</exception>
    /// <exception cref="GaveUpException">Nothing was written and no broker could be reached in time.</exception>
    /// <exception cref="UnknownStreamException">The stream or partition does not exist.</exception>
    public Task<ProduceResult> ProduceAsync(
        string stream, int partition, IReadOnlyList<OutMessage> messages, CancellationToken cancellationToken = default) =>
        ProduceBatchAsync(stream, partition, Build(messages), cancellationToken);

    /// <summary>Appends one message to a partition; see <see cref="ProduceAsync(string, int, IReadOnlyList{OutMessage}, CancellationToken)"/>.</summary>
    public Task<ProduceResult> ProduceAsync(
        string stream, int partition, OutMessage message, CancellationToken cancellationToken = default) =>
        ProduceAsync(stream, partition, new[] { message }, cancellationToken);

    internal static ByteString Build(IReadOnlyList<OutMessage> messages)
    {
        ArgumentNullException.ThrowIfNull(messages);
        if (messages.Count == 0)
        {
            throw new ArgumentException("there is no message to produce", nameof(messages));
        }
        long now = DateTimeOffset.UtcNow.ToUnixTimeMilliseconds();
        var b = new BatchBuilder();
        foreach (OutMessage m in messages)
        {
            b.Push(m.Timestamp ?? now, m.Key, m.Value, m.Headers);
        }
        try
        {
            return b.Finish();
        }
        catch (RecordFormatException e)
        {
            throw new ArgumentException(e.Message, nameof(messages), e);
        }
    }

    /// <summary>
    /// Appends a record batch built with <see cref="BatchBuilder"/> to a partition. Returns the offset of its first
    /// record once the batch is committed. The batch is sent as it is, with the producer fields of this client written
    /// into a copy. A compressed batch is sent compressed.
    /// </summary>
    public async Task<ProduceResult> ProduceBatchAsync(
        string stream, int partition, ByteString batch, CancellationToken cancellationToken = default)
    {
        CheckOpen();
        ArgumentNullException.ThrowIfNull(stream);
        ArgumentNullException.ThrowIfNull(batch);
        if (!_cfg.Idempotent)
        {
            return await RetryingAsync(() => ProduceOnceAsync(stream, partition, batch, false, null, cancellationToken), cancellationToken)
                .ConfigureAwait(false);
        }
        uint records;
        try
        {
            records = Batch.Parse(batch).Batch.RecordCount;
        }
        catch (RecordFormatException e)
        {
            throw new BrokerErrorException(ErrorCode.CorruptBatch, e.Message);
        }
        var key = new PartitionKey(stream, partition);
        // One produce per partition at a time, so sequence numbers reach the leader in order.
        SemaphoreSlim turn = _partitionLocks.GetOrAdd(key, _ => new SemaphoreSlim(1, 1));
        await turn.WaitAsync(cancellationToken).ConfigureAwait(false);
        try
        {
            // The sequence belongs to the incarnation the stream has now; the produce stays with it (ADR 0107).
            ulong resourceId = await RetryingAsync(
                async () => (await RouteAsync(stream, partition, cancellationToken).ConfigureAwait(false)).Route.ResourceId,
                cancellationToken).ConfigureAwait(false);
            var incarnation = new IncarnationKey(resourceId, partition);
            Stamp stamp = await NextSequenceAsync(incarnation, cancellationToken).ConfigureAwait(false);
            byte[] bytes = batch.ToByteArray();
            Batch.SetProducer(bytes, stamp.ProducerId, stamp.Epoch, stamp.Sequence);
            ByteString stamped = ByteString.View(bytes, 0, bytes.Length);
            ProduceResult result;
            // Abandoned before the outcome is known (a cancelled token, a client closed meanwhile) counts as unknown:
            // reusing the sequence would let the leader take the next batch for this one, answer with its offset and
            // write nothing.
            bool decided = false;
            bool inDoubt = false;
            try
            {
                // Every attempt sends the same bytes: the same producer id and the same sequence.
                result = await RetryingAsync(
                    async () =>
                    {
                        try
                        {
                            return await ProduceOnceAsync(stream, partition, stamped, true, null, cancellationToken, resourceId)
                                .ConfigureAwait(false);
                        }
                        catch (Attempt a) when (a.Outcome == Attempt.Kind.RetryMaybeDone)
                        {
                            inDoubt = true;
                            throw;
                        }
                    },
                    cancellationToken)
                    .ConfigureAwait(false);
                decided = true;
            }
            catch (ClientException e)
            {
                decided = true;
                // Written or not, nobody can tell: later batches would wait behind a gap that may never fill. Start
                // over with a new producer id. Anything else was definitely not written, and the sequence is free for
                // the next batch. A named producer that is fenced has a newer instance: it keeps its fenced id rather
                // than start over, which would fence that one in turn (ADR 0071).
                bool fencedByName = _cfg.ProducerName is not null
                    && e is BrokerErrorException f
                    && f.Code.Equals(ErrorCode.ProducerFenced);
                // The stream went to another incarnation after an attempt that may have been written to this one: in
                // doubt as well.
                bool startOver = !fencedByName
                    && (e is OutcomeUnknownException
                        || (e is UnknownStreamException && inDoubt)
                        || (e is BrokerErrorException b
                            && (b.Code.Equals(ErrorCode.OutOfOrderSequence) || b.Code.Equals(ErrorCode.ProducerFenced))));
                if (startOver)
                {
                    EndSession(stamp.ProducerId);
                }
                // Written, if on fewer voters than asked for (ADR 0150): the sequence is taken.
                if (e is BrokerErrorException w && w.Code.Equals(ErrorCode.NotEnoughReplicasAfterAppend))
                {
                    lock (_sessionLock)
                    {
                        if (_session is not null && _session.ProducerId == stamp.ProducerId)
                        {
                            _session.Next[incarnation] = unchecked(stamp.Sequence + (int)records);
                        }
                    }
                }
                throw;
            }
            finally
            {
                if (!decided)
                {
                    EndSession(stamp.ProducerId);
                }
            }
            lock (_sessionLock)
            {
                if (_session is not null && _session.ProducerId == stamp.ProducerId)
                {
                    _session.Next[incarnation] = unchecked(stamp.Sequence + (int)records);
                }
            }
            return result;
        }
        finally
        {
            turn.Release();
        }
    }

    private void EndSession(ulong producerId)
    {
        lock (_sessionLock)
        {
            if (_session is not null && _session.ProducerId == producerId)
            {
                _session = null;
            }
        }
    }

    /// <summary>The producer id, epoch and next sequence for a partition, getting a producer id first if there is none.</summary>
    private async Task<Stamp> NextSequenceAsync(IncarnationKey key, CancellationToken ct)
    {
        lock (_sessionLock)
        {
            if (_session is not null)
            {
                return StampOf(_session, key);
            }
        }
        (ulong id, ushort epoch) = await RetryingAsync(() => InitProducerOnceAsync(_cfg.ProducerName, ct), ct).ConfigureAwait(false);
        lock (_sessionLock)
        {
            // Another partition's produce may have started a session meanwhile.
            _session ??= new Session(id, epoch);
            return StampOf(_session, key);
        }
    }

    private static Stamp StampOf(Session s, IncarnationKey key) => new(s.ProducerId, s.Epoch, s.Next.GetValueOrDefault(key, 0));

    /// <summary>
    /// One produce attempt. Pinned to the incarnation <paramref name="pin"/>, a route to another one (the stream was
    /// deleted and created again) ends the produce with <see cref="UnknownStreamException"/>, since its sequence
    /// belongs to the one it was taken for (ADR 0107).
    /// </summary>
    internal async Task<ProduceResult> ProduceOnceAsync(
        string stream, int partition, ByteString batch, bool idempotent, string? txnId, CancellationToken ct, ulong? pin = null)
    {
        // An idempotent batch may be sent again whatever happened to it.
        Routed routed = await RouteAsync(stream, partition, ct).ConfigureAwait(false);
        if (pin is ulong pinned && routed.Route.ResourceId != pinned)
        {
            throw Attempt.Fail(new UnknownStreamException(stream, partition));
        }
        var req = new Request.Produce(
            txnId,
            (uint)Math.Min(_cfg.ProduceTimeout.TotalMilliseconds, U32Max),
            new[] { new Messages.ProduceResource(routed.Route.ResourceId, new[] { new Messages.ProducePartition((uint)partition, batch) }) },
            _cfg.Tenant);
        Response resp;
        try
        {
            resp = await CallAsync(routed.Address, req, ct).ConfigureAwait(false);
        }
        catch (CallFailure e)
        {
            switch (e.Outcome)
            {
                case CallFailure.Kind.NotSent:
                    // Not sent at all: safe to try again.
                    Forget(stream, partition);
                    throw Attempt.Retry(e.Message);
                case CallFailure.Kind.Lost:
                    Forget(stream, partition);
                    throw Unknown(idempotent, e.Message);
                default:
                    throw e.ToAttempt();
            }
        }
        if (resp is not Response.Produce produced)
        {
            throw Unknown(idempotent, "unexpected response " + resp);
        }
        if (produced.Resources.Count == 0 || produced.Resources[0].Partitions.Count == 0)
        {
            throw Unknown(idempotent, "empty produce response");
        }
        Messages.ProducePartitionResponse p = produced.Resources[0].Partitions[0];
        ErrorCode code = p.Error;
        if (code.IsOk)
        {
            return new ProduceResult(p.BaseOffset, p.AppendTs);
        }
        if (code.Equals(ErrorCode.NotLeader) || code.Equals(ErrorCode.FencedLeaderTerm))
        {
            // Refused before it was proposed, or definitely not written.
            Redirect(stream, partition, p.LeaderHint);
            throw Attempt.Retry(code.ToString());
        }
        if (code.Equals(ErrorCode.ProducerLimit))
        {
            // Not written either: the partition takes a new producer once it has forgotten an idle one (ADR 0110).
            throw Attempt.Retry(p.ErrorMsg ?? code.ToString());
        }
        if (code.Equals(ErrorCode.StorageFull) || code.Equals(ErrorCode.NotEnoughReplicas))
        {
            // Not written: the partition takes new data once its voters have room again (ADR 0122), and once
            // enough of them are in sync for its stream's min.insync.replicas (ADR 0150).
            throw Attempt.Refused(code, p.ErrorMsg ?? code.ToString());
        }
        if (code.Equals(ErrorCode.RequestTimedOut))
        {
            Forget(stream, partition);
            throw Unknown(idempotent, p.ErrorMsg ?? code.ToString());
        }
        if (code.Equals(ErrorCode.NotEnoughReplicasAfterAppend) && idempotent)
        {
            // Written and committed, on fewer voters than min.insync.replicas asks for (ADR 0150). The same batch sent
            // again is the duplicate, answered once enough voters hold it; out of time, the produce ends with this
            // code, the batch written. A batch without a producer would be written twice: the caller decides.
            throw Attempt.Refused(code, p.ErrorMsg ?? code.ToString());
        }
        if (code.Equals(ErrorCode.UnknownResource))
        {
            // Deleted: the name may come back as a new resource.
            Forget(stream, partition);
        }
        throw Attempt.Fail(new BrokerErrorException(code, p.ErrorMsg));
    }

    private static Attempt Unknown(bool idempotent, string why) =>
        idempotent ? Attempt.RetryMaybeDone(why) : Attempt.Fail(new OutcomeUnknownException(why));

    // ---- the producer id ----

    /// <summary>The coordinator's address, asking any broker for it if needed.</summary>
    private async Task<Address> CoordinatorAsync(string key, CancellationToken ct)
    {
        Address? known = _coordinatorAddress;
        if (known is not null)
        {
            return known;
        }
        var find = new Request.FindCoordinator(Messages.CoordinatorType.Producer, key);
        string why = "no broker answered";
        foreach (Address addr in Candidates())
        {
            try
            {
                Response r = await CallAsync(addr, find, ct).ConfigureAwait(false);
                if (r is Response.FindCoordinator f)
                {
                    if (f.Error.IsOk)
                    {
                        Address a;
                        try
                        {
                            a = new Address(f.Host, f.Port);
                        }
                        catch (ArgumentException)
                        {
                            why = $"the coordinator's address {f.Host}:{f.Port} is not valid";
                            continue;
                        }
                        _coordinatorVoters = f.Voters;
                        _coordinatorAddress = a;
                        return a;
                    }
                    why = f.ErrorMsg ?? f.Error.ToString();
                    if (!f.Error.Retriable)
                    {
                        throw Attempt.Fail(new BrokerErrorException(f.Error, why));
                    }
                }
                else
                {
                    why = "unexpected response " + r;
                }
            }
            catch (CallFailure e)
            {
                why = e.Describe();
            }
        }
        throw Attempt.Retry(why);
    }

    internal void ForgetCoordinator() => _coordinatorAddress = null;

    /// <summary>One request to the coordinator; failures become attempts (every coordinator request may be repeated).</summary>
    internal Task<Response> CallCoordinatorAsync(string key, Request req, CancellationToken ct) =>
        CallCoordinatorAsync(key, req, Array.Empty<GroupIndex>(), ct);

    /// <summary>
    /// <see cref="CallCoordinatorAsync(string, Request, CancellationToken)"/> with the request header's
    /// <c>read_at_least</c>; empty, no tag.
    /// </summary>
    private async Task<Response> CallCoordinatorAsync(
        string key, Request req, IReadOnlyList<GroupIndex> readAtLeast, CancellationToken ct)
    {
        Address addr = await CoordinatorAsync(key, ct).ConfigureAwait(false);
        try
        {
            return await CallAsync(addr, req, readAtLeast, ct).ConfigureAwait(false);
        }
        catch (CallFailure e)
        {
            ForgetCoordinator();
            throw e.ToAttempt();
        }
    }

    /// <summary>
    /// A read of the coordinator group's state (<c>OffsetFetch</c>): from the lowest-id voter in this client's zone,
    /// which answers once it has applied what this client saw (the zone reads design). A refusal, an error or a failed
    /// call sends that one read to the coordinator with the same indexes, which a coordinator deposed without knowing
    /// it refuses (ADR 0141); the next read tries the zone again.
    /// </summary>
    internal async Task<Response> CallCoordinatorReadAsync(string key, Request req, CancellationToken ct)
    {
        string? zone = _cfg.Zone;
        IReadOnlyList<GroupIndex> atLeast = Array.Empty<GroupIndex>();
        if (zone is not null)
        {
            // Learns the voters, if no FindCoordinator did yet.
            await CoordinatorAsync(key, ct).ConfigureAwait(false);
            atLeast = _indexes.Snapshot();
            Address? addr = null;
            lock (_state)
            {
                IEnumerable<uint> candidates = _coordinatorVoters.Where(_listed.Contains);
                if (Zone.ZoneNode(zone, candidates, _zones) is uint node)
                {
                    addr = _brokers.GetValueOrDefault(node);
                }
            }
            if (addr is not null)
            {
                try
                {
                    Response resp = await CallAsync(addr, req, atLeast, ct).ConfigureAwait(false);
                    if (!Zone.Refused(resp))
                    {
                        return resp;
                    }
                }
                catch (CallFailure)
                {
                    // the coordinator answers instead
                }
            }
        }
        return await CallCoordinatorAsync(key, req, atLeast, ct).ConfigureAwait(false);
    }

    internal async Task<(ulong ProducerId, ushort Epoch)> InitProducerOnceAsync(string? txn, CancellationToken ct)
    {
        var init = new Request.InitProducer(txn, (uint)Math.Min(_cfg.TxnTimeout.TotalMilliseconds, U32Max), _cfg.Tenant);
        Response resp = await CallCoordinatorAsync(txn ?? string.Empty, init, ct).ConfigureAwait(false);
        if (resp is not Response.InitProducer r)
        {
            throw Attempt.Retry("unexpected response " + resp);
        }
        if (r.Error.IsOk)
        {
            return (r.ProducerId, r.ProducerEpoch);
        }
        if (r.Error.Retriable)
        {
            // An id that was handed out but never received is just unused.
            ForgetCoordinator();
            throw Attempt.Retry(r.Error.ToString());
        }
        throw Attempt.Fail(new BrokerErrorException(r.Error, null));
    }

    // ---- list offsets (ADR 0059) ----

    /// <summary>
    /// Where <paramref name="at"/> falls in a partition, as a read_committed reader sees it (ADR 0059):
    /// <see cref="OffsetAt.Earliest"/> is the first offset still stored, <see cref="OffsetAt.Latest"/> the offset after
    /// the last one it may read, and <see cref="OffsetAt.Time"/> the first offset of the first batch with a record at
    /// or after that time, or the latest offset if there is none yet.
    /// </summary>
    public Task<ulong> ListOffsetAsync(string stream, int partition, OffsetAt at, CancellationToken cancellationToken = default)
    {
        CheckOpen();
        ArgumentNullException.ThrowIfNull(stream);
        return RetryingAsync(() => ListOffsetOnceAsync(stream, partition, at, cancellationToken), cancellationToken);
    }

    private async Task<ulong> ListOffsetOnceAsync(string stream, int partition, OffsetAt at, CancellationToken ct)
    {
        Routed routed = await RouteAsync(stream, partition, ct).ConfigureAwait(false);
        // Like a fetch, from the replica in this client's zone, which may lag the leader (ADR 0116).
        Address? replica = ReplicaInZone(stream, partition, routed.Route.Leader);
        bool allowFollower = replica is not null;
        Address addr = replica ?? routed.Address;
        var req = new Request.ListOffsets(
            Messages.Isolation.Committed,
            new[]
            {
                new Messages.ListOffsetsResource(
                    routed.Route.ResourceId, new[] { new Messages.ListOffsetsPartition((uint)partition, at.Timestamp) }),
            },
            allowFollower);
        Response resp;
        try
        {
            resp = await CallAsync(addr, req, ct).ConfigureAwait(false);
        }
        catch (CallFailure e)
        {
            if (allowFollower)
            {
                throw LeaveReplica(stream, partition, addr + ": " + e.Message);
            }
            Forget(stream, partition);
            throw e.ToAttempt();
        }
        if (resp is not Response.ListOffsets r)
        {
            throw Attempt.Retry("unexpected response " + resp);
        }
        if (r.Resources.Count == 0 || r.Resources[0].Partitions.Count == 0)
        {
            throw Attempt.Retry("empty list-offsets response");
        }
        Messages.ListOffsetsPartitionResponse p = r.Resources[0].Partitions[0];
        ErrorCode code = p.Error;
        if (allowFollower && !code.IsOk)
        {
            throw LeaveReplica(stream, partition, addr + ": " + code);
        }
        if (code.IsOk)
        {
            return p.Offset;
        }
        if (code.Retriable)
        {
            Redirect(stream, partition, p.LeaderHint);
            throw Attempt.Retry(code.ToString());
        }
        if (code.Equals(ErrorCode.UnknownResource))
        {
            Forget(stream, partition);
        }
        throw Attempt.Fail(new BrokerErrorException(code, null));
    }

    // ---- fetch ----

    /// <summary>
    /// Reads committed batches from <paramref name="offset"/>, waiting up to <paramref name="maxWait"/> at the broker
    /// for some to arrive (a long poll). Keep <paramref name="maxWait"/> well below <see cref="ClientConfig.RequestTimeout"/>.
    /// <para>
    /// This is read_committed: reading stops at the last stable offset. Use <see cref="Fetched.CommittedBatches"/> or
    /// <see cref="Fetched.CommittedMessages"/> to leave out control batches and aborted transactions.
    /// </para>
    /// </summary>
    /// <exception cref="OffsetOutOfRangeException">Retention deleted the offset, or it is past the end; the exception says where the partition starts.</exception>
    public Task<Fetched> FetchAsync(
        string stream, int partition, ulong offset, TimeSpan maxWait, CancellationToken cancellationToken = default) =>
        FetchAsync(stream, partition, offset, maxWait, Messages.Isolation.Committed, cancellationToken);

    /// <summary>
    /// Like <see cref="FetchAsync(string, int, ulong, TimeSpan, CancellationToken)"/>, but also past the last stable
    /// offset: batches of open and aborted transactions and their markers, up to the high watermark. For inspecting a
    /// log, not for processing it.
    /// </summary>
    public Task<Fetched> FetchUncommittedAsync(
        string stream, int partition, ulong offset, TimeSpan maxWait, CancellationToken cancellationToken = default) =>
        FetchAsync(stream, partition, offset, maxWait, Messages.Isolation.Uncommitted, cancellationToken);

    private Task<Fetched> FetchAsync(
        string stream, int partition, ulong offset, TimeSpan maxWait, byte isolation, CancellationToken ct)
    {
        CheckOpen();
        ArgumentNullException.ThrowIfNull(stream);
        if (maxWait < TimeSpan.Zero)
        {
            throw new ArgumentOutOfRangeException(nameof(maxWait), "the wait is not negative");
        }
        return RetryingAsync(() => FetchOnceAsync(stream, partition, offset, maxWait, isolation, ct), ct);
    }

    /// <summary>
    /// A replica of the partition in this client's zone other than the leader: where fetches go (ADR 0104). The one the
    /// leader last named, if any, else a voter in the zone as metadata has them. <c>null</c> without a zone, when the
    /// leader is in it, or when there is none.
    /// </summary>
    private Address? ReplicaInZone(string stream, int partition, uint leader)
    {
        string? zone = _cfg.Zone;
        if (zone is null)
        {
            return null;
        }
        var key = new PartitionKey(stream, partition);
        lock (_state)
        {
            if (_notInZone.Contains(key) || (_zones.TryGetValue(leader, out string? z) && z == zone))
            {
                return null;
            }
            if (_zoneReplica.TryGetValue(key, out uint named) && named != leader
                && _brokers.TryGetValue(named, out Address? namedAddr))
            {
                return namedAddr;
            }
            if (!_voters.TryGetValue(key, out IReadOnlyList<uint>? voters))
            {
                return null;
            }
            foreach (uint v in voters)
            {
                if (_zones.TryGetValue(v, out string? vz) && vz == zone && _brokers.TryGetValue(v, out Address? a))
                {
                    return a;
                }
            }
            return null;
        }
    }

    /// <summary>
    /// Leaves a partition's replica in the zone for the leader until metadata is asked for again: an older node, one
    /// that left, or one whose log starts later.
    /// </summary>
    private Attempt LeaveReplica(string stream, int partition, string why)
    {
        lock (_state)
        {
            _notInZone.Add(new PartitionKey(stream, partition));
        }
        return Attempt.Retry(why);
    }

    private async Task<Fetched> FetchOnceAsync(
        string stream, int partition, ulong offset, TimeSpan maxWait, byte isolation, CancellationToken ct)
    {
        Routed routed = await RouteAsync(stream, partition, ct).ConfigureAwait(false);
        Address? replica = ReplicaInZone(stream, partition, routed.Route.Leader);
        bool allowFollower = replica is not null;
        Address addr = replica ?? routed.Address;
        var req = new Request.Fetch(
            (uint)Math.Min(maxWait.TotalMilliseconds, U32Max),
            1,
            4u << 20,
            isolation,
            new[]
            {
                new Messages.FetchResource(
                    routed.Route.ResourceId,
                    new[] { new Messages.FetchPartition((uint)partition, offset, routed.Route.Term, 1u << 20) }),
            },
            allowFollower,
            // Only the leader names a replica to come back to.
            allowFollower ? null : _cfg.Zone);
        Response resp;
        try
        {
            resp = await CallAsync(addr, req, ct).ConfigureAwait(false);
        }
        catch (CallFailure e)
        {
            if (allowFollower)
            {
                throw LeaveReplica(stream, partition, addr + ": " + e.Message);
            }
            Forget(stream, partition);
            throw e.ToAttempt();
        }
        if (resp is not Response.Fetch fetched)
        {
            throw Attempt.Retry("unexpected response " + resp);
        }
        if (fetched.Resources.Count == 0 || fetched.Resources[0].Partitions.Count == 0)
        {
            throw Attempt.Retry("empty fetch response");
        }
        Messages.FetchPartitionResponse p = fetched.Resources[0].Partitions[0];
        ErrorCode code = p.Error;
        if (allowFollower && !code.IsOk)
        {
            throw LeaveReplica(stream, partition, addr + ": " + code);
        }
        // The leader names a replica in this client's zone that is current again: the next fetch goes there, without
        // asking for metadata. An answer with an error says nothing about the partition's replicas, and a node without a
        // known address cannot be asked: clearing the fallback for it would send the next fetch to the replica that
        // failed.
        if (!allowFollower && code.IsOk && p.PreferredReplica is uint preferred && preferred != routed.Route.Leader)
        {
            lock (_state)
            {
                if (_brokers.ContainsKey(preferred))
                {
                    var key = new PartitionKey(stream, partition);
                    _notInZone.Remove(key);
                    _zoneReplica[key] = preferred;
                }
            }
        }
        if (code.IsOk)
        {
            return new Fetched(p.Records, p.HighWatermark, p.LastStableOffset, p.LogStartOffset, p.AbortedTxns);
        }
        if (code.Retriable)
        {
            Redirect(stream, partition, p.LeaderHint);
            throw Attempt.Retry(code.ToString());
        }
        if (code.Equals(ErrorCode.OffsetOutOfRange))
        {
            throw Attempt.Fail(new OffsetOutOfRangeException(stream, partition, offset, p.LogStartOffset));
        }
        if (code.Equals(ErrorCode.UnknownResource))
        {
            Forget(stream, partition);
        }
        throw Attempt.Fail(new BrokerErrorException(code, null));
    }

    // ---- admin (ADR 0034) ----
    //
    // Admin requests go to the metadata group's leader. Any broker answers NOT_LEADER with a hint to it, which the
    // client follows. A create whose outcome is unknown is retried; if the first attempt did create the resource, the
    // retry finds it and the call fails with ResourceExistsException with its id.

    /// <summary>
    /// Creates a stream in the configured tenant and returns its id.
    /// <para>
    /// A create whose outcome is unknown is retried. If the first attempt did create the stream, the retry finds it and
    /// the call fails with <see cref="ResourceExistsException"/>, which carries the id.
    /// </para>
    /// </summary>
    /// <param name="name">The name.</param>
    /// <param name="partitions">The number of partitions.</param>
    /// <param name="replication">The number of nodes holding each partition.</param>
    /// <param name="configs">Settings such as <c>retention.ms</c> and <c>retention.bytes</c>; may be <c>null</c> or empty.</param>
    /// <param name="cancellationToken">Stops the call.</param>
    public Task<ulong> CreateStreamAsync(
        string name,
        int partitions,
        int replication,
        IReadOnlyDictionary<string, string>? configs = null,
        CancellationToken cancellationToken = default)
    {
        CheckOpen();
        ArgumentNullException.ThrowIfNull(name);
        if (partitions < 1)
        {
            throw new ArgumentOutOfRangeException(nameof(partitions), "a stream has at least one partition");
        }
        if (replication < 1 || replication > byte.MaxValue)
        {
            throw new ArgumentOutOfRangeException(nameof(replication), "replication is from 1 to 255");
        }
        List<Messages.Config> list = configs is null
            ? new List<Messages.Config>()
            : configs.Select(kv => new Messages.Config(kv.Key, kv.Value)).ToList();
        return CreateAsync(
            name, new Request.CreateStream(name, _cfg.Tenant, (uint)partitions, (byte)replication, list), cancellationToken);
    }

    /// <summary>
    /// Creates a queue in the configured tenant and returns its id. A create whose outcome is unknown is retried and
    /// may then fail with <see cref="ResourceExistsException"/>, as for <see cref="CreateStreamAsync"/>.
    /// </summary>
    /// <param name="name">The name.</param>
    /// <param name="options">Replication, limits and the dead-letter queue; <c>null</c> for <see cref="QueueOptions.Defaults"/>.</param>
    /// <param name="cancellationToken">Stops the call.</param>
    public Task<ulong> CreateQueueAsync(string name, QueueOptions? options = null, CancellationToken cancellationToken = default)
    {
        CheckOpen();
        ArgumentNullException.ThrowIfNull(name);
        QueueOptions o = options ?? QueueOptions.Defaults;
        return CreateAsync(
            name,
            new Request.CreateQueue(
                name, _cfg.Tenant, (byte)o.PriorityLevels, o.SingleActiveConsumer, o.DeadLetterQueue, (byte)o.Replication, o.Configs()),
            cancellationToken);
    }

    // ---- queues ----

    /// <summary>
    /// Subscribes to a queue. The consumer is connected to the queue's leader when this returns. Messages are produced to
    /// a queue with <see cref="ProduceAsync(string, int, OutMessage, CancellationToken)"/> to partition 0.
    /// </summary>
    /// <param name="queue">The queue.</param>
    /// <param name="options">The credit; <c>null</c> for <see cref="SubscribeOptions.Default"/>.</param>
    /// <param name="cancellationToken">Stops the call.</param>
    /// <exception cref="UnknownStreamException">The queue does not exist.</exception>
    /// <exception cref="GaveUpException">No leader can be reached within <see cref="ClientConfig.RetryFor"/>.</exception>
    public async Task<QueueConsumer> SubscribeAsync(
        string queue, SubscribeOptions? options = null, CancellationToken cancellationToken = default)
    {
        CheckOpen();
        ArgumentNullException.ThrowIfNull(queue);
        var consumer = new QueueConsumer(this, queue, (options ?? SubscribeOptions.Default).Credit);
        try
        {
            await consumer.StartAsync(cancellationToken).ConfigureAwait(false);
        }
        catch
        {
            consumer.Dispose();
            throw;
        }
        return consumer;
    }

    /// <summary>Sends a create request to the metadata leader and returns the id of what was created.</summary>
    internal Task<ulong> CreateAsync(string name, Request req, CancellationToken ct) =>
        RetryingAsync(
            async () =>
            {
                Response r = await CallAdminAsync(req, ct).ConfigureAwait(false);
                if (r is not Response.Create c)
                {
                    throw Attempt.Retry("unexpected response " + r);
                }
                ErrorCode code = c.Error;
                if (code.IsOk)
                {
                    return c.ResourceId;
                }
                if (code.Equals(ErrorCode.ResourceExists))
                {
                    throw Attempt.Fail(new ResourceExistsException(name, c.ResourceId));
                }
                if (code.Retriable)
                {
                    Interlocked.Exchange(ref _metadataLeader, c.LeaderHint is null ? -1 : c.LeaderHint.Leader);
                    throw Attempt.RetryMaybeDone(code.ToString());
                }
                throw Attempt.Fail(new BrokerErrorException(code, c.ErrorMsg));
            },
            ct);

    /// <summary>
    /// Learns the address of node <paramref name="node"/> from the first broker whose metadata lists it. Not from the
    /// first broker that answers: one that lags (cut off from the metadata group) may not know the leader the others
    /// name, and would answer first every time. Only that address is taken; what else the answer says is left alone.
    /// </summary>
    private async Task FindBrokerAsync(uint node, CancellationToken ct)
    {
        var sorted = Candidates().OrderBy(a => a.ToString(), StringComparer.Ordinal).ToList();
        foreach (Address addr in sorted)
        {
            try
            {
                if (await CallAsync(addr, new Request.Metadata(Array.Empty<string>()), ct).ConfigureAwait(false) is Response.Metadata m)
                {
                    foreach (Messages.Broker b in m.Brokers)
                    {
                        if (b.NodeId == node && b.Port != 0)
                        {
                            lock (_state)
                            {
                                _brokers[node] = new Address(b.Host, b.Port);
                            }
                            return;
                        }
                    }
                }
            }
            catch (CallFailure)
            {
                // a broker that does not answer knows nothing
            }
        }
    }

    /// <summary>
    /// An admin read (one of the zone reads): to the lowest-id node in this client's zone that the latest metadata
    /// listed, which answers once it has applied what this client saw (the zone reads design). A refusal, an error or a
    /// failed call sends that one read to the metadata leader, whom a refusal may name, with the same indexes: a leader
    /// deposed without knowing it refuses a read it has not applied (ADR 0141), so the retry finds the new one. The
    /// next read tries the zone again.
    /// </summary>
    private async Task<Response> CallAdminReadAsync(Request req, CancellationToken ct)
    {
        string? zone = _cfg.Zone;
        IReadOnlyList<GroupIndex> atLeast = Array.Empty<GroupIndex>();
        if (zone is not null)
        {
            atLeast = _indexes.Snapshot();
            Address? addr = null;
            lock (_state)
            {
                if (Zone.ZoneNode(zone, _listed, _zones) is uint node)
                {
                    addr = _brokers.GetValueOrDefault(node);
                }
            }
            if (addr is not null)
            {
                try
                {
                    Response resp = await CallAsync(addr, req, atLeast, ct).ConfigureAwait(false);
                    if (!Zone.Refused(resp))
                    {
                        return resp;
                    }
                    if (Zone.LeaderHint(resp) is { } hint)
                    {
                        Interlocked.Exchange(ref _metadataLeader, hint.Leader);
                    }
                }
                catch (CallFailure)
                {
                    // the leader answers instead
                }
            }
        }
        return await CallAdminAsync(req, atLeast, ct).ConfigureAwait(false);
    }

    /// <summary>Sends an admin request to the metadata leader, or any broker if it is not known.</summary>
    private Task<Response> CallAdminAsync(Request req, CancellationToken ct) =>
        CallAdminAsync(req, Array.Empty<GroupIndex>(), ct);

    /// <summary>
    /// <see cref="CallAdminAsync(Request, CancellationToken)"/> with the request header's <c>read_at_least</c>; empty,
    /// no tag.
    /// </summary>
    private Task<Response> CallAdminAsync(Request req, IReadOnlyList<GroupIndex> readAtLeast, CancellationToken ct) =>
        CallLeaderAsync(false, req, readAtLeast, ct);

    /// <summary>
    /// Sends a request to the leader of the metadata or, with <paramref name="audit"/>, the audit group, or any broker
    /// if it is not known.
    /// </summary>
    private async Task<Response> CallLeaderAsync(bool audit, Request req, IReadOnlyList<GroupIndex> readAtLeast, CancellationToken ct)
    {
        long leader = audit ? Interlocked.Read(ref _auditLeader) : Interlocked.Read(ref _metadataLeader);
        // A leader whose address this client has not seen (a node added since it last asked): learn the cluster's
        // nodes first, or it keeps asking the others. If the broker that answers does not know it either (one that
        // lags), ask the others for its address.
        if (leader >= 0 && AddressOf((uint)leader) is null)
        {
            try
            {
                await MetadataAsync(null, ct).ConfigureAwait(false);
            }
            catch (ClientException)
            {
                // the retry loop reports what is still wrong
            }
            if (AddressOf((uint)leader) is null)
            {
                await FindBrokerAsync((uint)leader, ct).ConfigureAwait(false);
            }
        }
        Address? addr = leader >= 0 ? AddressOf((uint)leader) : null;
        if (addr is null)
        {
            List<Address> targets = KnownBrokers();
            if (targets.Count == 0)
            {
                targets = _cfg.Bootstrap.ToList();
            }
            int turn = Interlocked.Increment(ref _adminTurn) - 1;
            addr = targets[((turn % targets.Count) + targets.Count) % targets.Count];
        }
        try
        {
            return await CallAsync(addr, req, readAtLeast, ct).ConfigureAwait(false);
        }
        catch (CallFailure e)
        {
            if (e.Outcome is CallFailure.Kind.Denied or CallFailure.Kind.Refused)
            {
                throw e.ToAttempt();
            }
            if (audit)
            {
                Interlocked.Exchange(ref _auditLeader, -1);
            }
            else
            {
                Interlocked.Exchange(ref _metadataLeader, -1);
            }
            // The request may have arrived: a retry finds what it did.
            throw Attempt.RetryMaybeDone(e.Describe());
        }
    }

    private Address? AddressOf(uint node)
    {
        lock (_state)
        {
            return _brokers.GetValueOrDefault(node);
        }
    }

    private List<Address> KnownBrokers()
    {
        lock (_state)
        {
            return _brokers.Values.ToList();
        }
    }

    // ---- one request to one broker ----

    /// <summary>
    /// Sends one request to <paramref name="addr"/> and waits for its response. A connection that failed once is not
    /// trusted again: it is closed and the next call opens a new one.
    /// </summary>
    /// <exception cref="CallFailure">There is no response.</exception>
    internal async Task<Response> CallAsync(Address addr, Request req, CancellationToken ct)
    {
        Connection c = await ConnectAsync(addr, ct).ConfigureAwait(false);
        return await CallOnAsync(c, req, ct).ConfigureAwait(false);
    }

    /// <summary>
    /// <see cref="CallAsync(Address, Request, CancellationToken)"/> with the request header's <c>read_at_least</c>: a
    /// zone read the node may answer only once it has applied these indexes.
    /// </summary>
    internal async Task<Response> CallAsync(
        Address addr, Request req, IReadOnlyList<GroupIndex> readAtLeast, CancellationToken ct)
    {
        Connection c = await ConnectAsync(addr, ct).ConfigureAwait(false);
        return await CallOnAsync(c, req, readAtLeast, ct).ConfigureAwait(false);
    }

    /// <summary>The pooled connection to <paramref name="addr"/>, logged in.</summary>
    /// <exception cref="CallFailure">There is none.</exception>
    internal async Task<Connection> ConnectAsync(Address addr, CancellationToken ct)
    {
        CheckOpen();
        Connection c;
        try
        {
            c = await _pool.GetAsync(addr, ct).ConfigureAwait(false);
        }
        catch (InsecureTransportException)
        {
            throw;
        }
        catch (AuthenticationException e) when (ErrorCode.ConnectionLimit.Equals(e.Code))
        {
            // Over the principal's connection limit (ADR 0148): tried again like a request that was not sent.
            throw CallFailure.NotSent(e.Message);
        }
        catch (AuthenticationException e)
        {
            CallFailure f = CallFailure.Denied(e.Message);
            NoteFatal(f);
            throw f;
        }
        catch (ConnectionException e)
        {
            throw CallFailure.NotSent(e.Message);
        }
        if (_seen.TryAdd(c, c))
        {
            // A new connection logged in (if it has credentials): an earlier failed login no longer holds.
            Interlocked.Exchange(ref _fatal, null);
        }
        return c;
    }

    /// <summary>
    /// Sends one request on a given connection and waits for its response; failures are handled as in
    /// <see cref="CallAsync(Address, Request, CancellationToken)"/>.
    /// </summary>
    internal Task<Response> CallOnAsync(Connection c, Request req, CancellationToken ct) =>
        CallOnAsync(c, req, Array.Empty<GroupIndex>(), ct);

    private async Task<Response> CallOnAsync(
        Connection c, Request req, IReadOnlyList<GroupIndex> readAtLeast, CancellationToken ct)
    {
        try
        {
            return await c.CallAsync(req, readAtLeast, ct).ConfigureAwait(false);
        }
        catch (BrokerException e)
        {
            _pool.Discard(c);
            // Not authenticated, or the session ended: sending again with the same credentials gets the same answer.
            // Refused as a whole with a reason: not carried out, and the same request would be refused again.
            CallFailure f;
            if (e.Code.Equals(ErrorCode.Unauthorized) && e.Reason is null)
            {
                f = CallFailure.Denied("the node requires authentication");
            }
            else if (e.Reason is null)
            {
                f = CallFailure.NotSent("refused: " + e.Code);
            }
            else
            {
                f = CallFailure.Refused(e.Code, e.Reason);
            }
            NoteFatal(f);
            throw f;
        }
        catch (ConnectionException e)
        {
            _pool.Discard(c);
            throw e.RequestSent ? CallFailure.Lost(e.Message) : CallFailure.NotSent(e.Message);
        }
    }

    /// <summary>
    /// Keeps a failed login for the retry loop to report: it is the client's credentials that fail, so it holds for
    /// every request, also one whose attempt only saw a metadata lookup fail. A refused request is not kept: its own
    /// caller gets the refusal, and keeping it would report it for another request.
    /// </summary>
    private void NoteFatal(CallFailure f)
    {
        if (f.Outcome == CallFailure.Kind.Denied)
        {
            Interlocked.Exchange(ref _fatal, new ClientAuthenticationException(f.Message));
        }
    }

    /// <summary>Closes a connection that must not be trusted any more, and forgets it.</summary>
    internal void DiscardConnection(Connection c) => _pool.Discard(c);

    /// <summary>How long a request waits for its response; the consumer bounds its fire-and-forget writes with it.</summary>
    internal TimeSpan RequestTimeout => _cfg.RequestTimeout;

    private void CheckOpen()
    {
        if (_closed)
        {
            throw new ObjectDisposedException(nameof(LotseClient), "the client is closed");
        }
    }

    // ---- for tests ----

    /// <summary>The route this client holds for a partition, or <c>null</c>.</summary>
    internal Route? RouteOf(string stream, int partition)
    {
        lock (_state)
        {
            return _routes.TryGetValue(new PartitionKey(stream, partition), out Route r) ? r : null;
        }
    }

    /// <summary>The producer id of the current session, or 0 if there is none.</summary>
    internal ulong ProducerId
    {
        get
        {
            lock (_sessionLock)
            {
                return _session?.ProducerId ?? 0;
            }
        }
    }
}
