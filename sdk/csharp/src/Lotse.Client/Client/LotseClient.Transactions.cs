using System;
using System.Collections.Generic;
using System.Diagnostics;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using Lotse.Proto;
using Lotse.Record;

namespace Lotse.Client;

// Transactions (ADR 0029), exchanges routed by the client inside a transaction (ADR 0032) and consumer groups
// (ADR 0033): what the client holds for them. The rules are in Transaction and GroupConsumer.
public sealed partial class LotseClient
{
    // One transaction at a time. The producer id and epoch for the next one, or null to ask anew; only the holder of
    // the turn reads or writes it.
    private readonly SemaphoreSlim _txnTurn = new(1, 1);
    private (ulong ProducerId, ushort Epoch)? _txnProducer;

    // ---- transactions (ADR 0029) ----

    /// <summary>
    /// Starts a transaction for the configured transactional id (<see cref="ClientConfig.Builder.WithTransactionalId"/>),
    /// getting its producer id from the coordinator first, which fences any older client with the same id. One
    /// transaction at a time per client: a second call waits until the first ends. End it with
    /// <see cref="Transaction.CommitAsync"/> or <see cref="Transaction.AbortAsync"/>, or dispose it: a transaction that
    /// is disposed without either is aborted.
    /// </summary>
    /// <exception cref="NotTransactionalException">No transactional id is configured.</exception>
    public async Task<Transaction> BeginTransactionAsync(CancellationToken cancellationToken = default)
    {
        CheckOpen();
        string txnId = _cfg.TransactionalId ?? throw new NotTransactionalException();
        await _txnTurn.WaitAsync(cancellationToken).ConfigureAwait(false);
        try
        {
            (ulong ProducerId, ushort Epoch)? ids = _txnProducer;
            if (ids is null)
            {
                ids = await RetryingAsync(() => InitProducerOnceAsync(txnId, cancellationToken), cancellationToken).ConfigureAwait(false);
                _txnProducer = ids;
            }
            return new Transaction(this, txnId, ids.Value.ProducerId, ids.Value.Epoch);
        }
        catch
        {
            _txnTurn.Release();
            throw;
        }
    }

    /// <summary>A transaction ended: <paramref name="next"/> is the producer id for the next one, <c>null</c> to ask anew.</summary>
    internal void TransactionEnded((ulong ProducerId, ushort Epoch)? next)
    {
        _txnProducer = next;
        _txnTurn.Release();
    }

    internal ClientConfig Config => _cfg;

    // ---- exchanges routed by the client, in a transaction (ADR 0032) ----

    /// <summary>The exchange as metadata last said within <see cref="ClientConfig.MetadataMaxAge"/>, asking for it otherwise.</summary>
    internal async Task<Exchange> ExchangeAsync(string name, CancellationToken ct)
    {
        lock (_state)
        {
            if (_exchanges.TryGetValue(name, out (Exchange Exchange, long At) known)
                && Stopwatch.GetElapsedTime(known.At) < _cfg.MetadataMaxAge)
            {
                return known.Exchange;
            }
        }
        // Learn keeps the exchange and the queues bound to it.
        Response.Metadata m = await MetadataAsync(new[] { name }, ct).ConfigureAwait(false);
        if (Find(m.Resources, name) is null)
        {
            // Declared a moment ago: not every broker knows it yet.
            await MetadataFromAllAsync(new[] { name }, ct).ConfigureAwait(false);
        }
        lock (_state)
        {
            if (!_exchanges.TryGetValue(name, out (Exchange Exchange, long At) learnt))
            {
                throw new UnknownStreamException(name, 0);
            }
            return learnt.Exchange;
        }
    }

    /// <summary>The queues <paramref name="message"/> goes to, by name, sorted. With <paramref name="mandatory"/>, a message no queue takes is refused.</summary>
    internal async Task<List<string>> RouteMessageAsync(
        string exchange, string routingKey, OutMessage message, bool mandatory, CancellationToken ct)
    {
        Exchange x = await ExchangeAsync(exchange, ct).ConfigureAwait(false);
        SortedSet<ulong> ids = x.Route(routingKey, message.Headers);
        if (ids.Count == 0 && mandatory)
        {
            throw new UnroutableException(exchange, routingKey);
        }
        var queues = new List<string>();
        lock (_state)
        {
            foreach (ulong id in ids)
            {
                if (!_names.TryGetValue(id, out string? n))
                {
                    throw new UnknownStreamException($"queue {id} bound to {exchange}", 0);
                }
                queues.Add(n);
            }
        }
        queues.Sort(StringComparer.Ordinal);
        return queues;
    }

    private void ForgetExchange(string name)
    {
        lock (_state)
        {
            _exchanges.Remove(name);
        }
    }

    // ---- consumer groups (ADR 0033) ----

    /// <summary>
    /// Joins <paramref name="group"/> to read <paramref name="streams"/>; partitions arrive with the first calls to
    /// <see cref="GroupConsumer.PollAsync"/>. The group's id lives in the configured tenant (ADR 0062).
    /// </summary>
    public async Task<GroupConsumer> JoinGroupAsync(
        string group, IReadOnlyList<string> streams, GroupConfig? config = null, CancellationToken cancellationToken = default)
    {
        CheckOpen();
        ArgumentNullException.ThrowIfNull(group);
        ArgumentNullException.ThrowIfNull(streams);
        // Learn the streams' ids (and names) first.
        await MetadataAsync(streams, cancellationToken).ConfigureAwait(false);
        return new GroupConsumer(this, group, streams.ToArray(), null, config ?? GroupConfig.Defaults);
    }

    /// <summary>
    /// Joins <paramref name="group"/> to read every stream of the tenant whose whole name matches the regular
    /// expression <paramref name="pattern"/> and that this principal may read (ADR 0073). The coordinator matches it with
    /// every heartbeat, so streams created later join in.
    /// </summary>
    public async Task<GroupConsumer> JoinGroupMatchingAsync(
        string group, string pattern, GroupConfig? config = null, CancellationToken cancellationToken = default)
    {
        CheckOpen();
        ArgumentNullException.ThrowIfNull(group);
        ArgumentNullException.ThrowIfNull(pattern);
        await MetadataAsync(null, cancellationToken).ConfigureAwait(false);
        return new GroupConsumer(this, group, Array.Empty<string>(), pattern, config ?? GroupConfig.Defaults);
    }

    /// <summary>
    /// Deletes consumer groups that have no members, each with its committed offsets (ADR 0154), whatever their kind:
    /// native, classic Kafka or KIP-848. Each group's outcome, in the order given: <see cref="ErrorCode.None"/> once
    /// deleted, <see cref="ErrorCode.GroupNotEmpty"/> while it has members, <see cref="ErrorCode.GroupNotFound"/> for a
    /// group with neither members nor offsets. A group whose outcome is retriable (a change on its way, a coordinator
    /// moving) is asked for again until the retry time runs out; after an attempt whose answer was lost, a group deleted
    /// by it reads <c>GROUP_NOT_FOUND</c>. Needs the consumer role on every group and cluster version 0.5.
    /// </summary>
    public async Task<IReadOnlyList<Messages.DeleteGroupResult>> DeleteGroupsAsync(
        IReadOnlyList<string> groups, CancellationToken cancellationToken = default)
    {
        CheckOpen();
        ArgumentNullException.ThrowIfNull(groups);
        var done = new Dictionary<string, ErrorCode>();
        await RetryingAsync<object?>(async () =>
        {
            List<string> pending = groups.Where(g => !done.ContainsKey(g)).ToList();
            if (pending.Count == 0)
            {
                return null;
            }
            Response resp = await CallCoordinatorAsync(pending[0], new Request.DeleteGroups(pending, _cfg.Tenant), cancellationToken)
                .ConfigureAwait(false);
            if (resp is not Response.DeleteGroups r)
            {
                throw Attempt.Retry("unexpected response to DeleteGroups: " + resp);
            }
            ErrorCode? retry = null;
            foreach (Messages.DeleteGroupResult g in r.Results)
            {
                if (g.Error.Retriable)
                {
                    retry = g.Error;
                }
                else
                {
                    done[g.GroupId] = g.Error;
                }
            }
            if (retry is ErrorCode code)
            {
                ForgetCoordinator();
                throw Attempt.Refused(code, "deleting a group: " + code);
            }
            return null;
        }, cancellationToken).ConfigureAwait(false);
        return groups.Select(g => new Messages.DeleteGroupResult(g, done.TryGetValue(g, out ErrorCode e) ? e : ErrorCode.None))
            .ToList();
    }

    /// <summary>
    /// Deletes group <paramref name="group"/>'s committed offsets of <paramref name="partitions"/> (ADR 0154): only of
    /// streams no member of the group subscribes to. Each partition's outcome, in the order given:
    /// <see cref="ErrorCode.None"/> once deleted (also when nothing was committed),
    /// <see cref="ErrorCode.GroupSubscribedToTopic"/> for a stream a member subscribes to. Needs the consumer role on
    /// the group and on each stream, and cluster version 0.5.
    /// </summary>
    /// <exception cref="UnknownStreamException">A stream does not exist.</exception>
    /// <exception cref="BrokerErrorException">The group's refusal, <see cref="ErrorCode.GroupNotFound"/> for a group with
    /// neither members nor offsets.</exception>
    public async Task<IReadOnlyList<OffsetDeletion>> DeleteOffsetsAsync(
        string group, IReadOnlyList<StreamPartition> partitions, CancellationToken cancellationToken = default)
    {
        CheckOpen();
        ArgumentNullException.ThrowIfNull(group);
        ArgumentNullException.ThrowIfNull(partitions);
        var by = new SortedDictionary<ulong, List<uint>>();
        var ids = new List<ulong>(partitions.Count);
        foreach (StreamPartition p in partitions)
        {
            ulong id = await ResourceIdAsync(p.Stream, cancellationToken).ConfigureAwait(false);
            if (!by.TryGetValue(id, out List<uint>? ps))
            {
                ps = new List<uint>();
                by[id] = ps;
            }
            ps.Add((uint)p.Partition);
            ids.Add(id);
        }
        var req = new Request.DeleteOffsets(
            group, by.Select(e => new Messages.TxnResource(e.Key, e.Value)).ToList(), _cfg.Tenant);
        Response.DeleteOffsets r = await RetryingAsync(async () =>
        {
            Response resp = await CallCoordinatorAsync(group, req, cancellationToken).ConfigureAwait(false);
            if (resp is not Response.DeleteOffsets d)
            {
                throw Attempt.Retry("unexpected response to DeleteOffsets: " + resp);
            }
            if (d.Error.IsOk)
            {
                return d;
            }
            if (d.Error.Retriable)
            {
                ForgetCoordinator();
                throw Attempt.Refused(d.Error, "deleting offsets: " + d.Error);
            }
            throw Attempt.Fail(new BrokerErrorException(d.Error, null));
        }, cancellationToken).ConfigureAwait(false);
        var output = new List<OffsetDeletion>(partitions.Count);
        for (int i = 0; i < partitions.Count; i++)
        {
            StreamPartition p = partitions[i];
            ulong id = ids[i];
            ErrorCode code = r.Resources
                .Where(res => res.ResourceId == id)
                .SelectMany(res => res.Partitions)
                .Where(x => x.Partition == (uint)p.Partition)
                .Select(x => x.Error)
                .DefaultIfEmpty(ErrorCode.None)
                .First();
            output.Add(new OffsetDeletion(p.Stream, p.Partition, code));
        }
        return output;
    }

    /// <summary>The id of a stream this client has looked up, or <c>null</c>.</summary>
    internal ulong? StreamId(string stream)
    {
        lock (_state)
        {
            foreach (KeyValuePair<ulong, string> e in _names)
            {
                if (e.Value == stream)
                {
                    return e.Key;
                }
            }
            return null;
        }
    }

    /// <summary>The name of a resource this client has looked up, or <c>null</c>.</summary>
    internal string? StreamName(ulong id)
    {
        lock (_state)
        {
            return _names.GetValueOrDefault(id);
        }
    }
}
