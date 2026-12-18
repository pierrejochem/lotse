using System;

namespace Lotse.Client;

/// <summary>A partition of a stream, by the stream's name.</summary>
/// <param name="Stream">The stream.</param>
/// <param name="Partition">The partition.</param>
public sealed record StreamPartition(string Stream, int Partition)
{
    /// <summary>The stream.</summary>
    public string Stream { get; } = Stream ?? throw new ArgumentNullException(nameof(Stream));
}
