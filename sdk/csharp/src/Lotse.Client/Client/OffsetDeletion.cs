using System;
using Lotse.Proto;

namespace Lotse.Client;

/// <summary>One partition's outcome of <see cref="LotseClient.DeleteOffsetsAsync"/> (ADR 0154).</summary>
/// <param name="Stream">The stream.</param>
/// <param name="Partition">The partition.</param>
/// <param name="Error"><see cref="ErrorCode.None"/> once deleted (also when nothing was committed),
/// <see cref="ErrorCode.GroupSubscribedToTopic"/> for a stream a member of the group subscribes to.</param>
public sealed record OffsetDeletion(string Stream, int Partition, ErrorCode Error)
{
    /// <summary>The stream.</summary>
    public string Stream { get; } = Stream ?? throw new ArgumentNullException(nameof(Stream));
}
