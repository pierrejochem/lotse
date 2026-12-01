namespace Lotse.Client;

/// <summary>
/// What <see cref="LotseClient.DescribeAuditAsync"/> reads (ADR 0149). Every field may be <c>null</c>: no filter, or the
/// log's start for <see cref="From"/>. Start from <see cref="All"/> and narrow with <c>with</c> expressions.
/// </summary>
/// <param name="From">The offset to start at; go on from an answer's <c>Next</c>.</param>
/// <param name="Limit">Records at most; 0 for the node's most (1,000).</param>
/// <param name="Tenant">Only events of this tenant.</param>
/// <param name="Principal">Only events of this principal, such as <c>user:alice</c>.</param>
/// <param name="Kind">Only events of this kind: <c>change</c>, <c>sign_in</c>, <c>sign_in_refused</c>, <c>denied</c>,
/// <c>revoked</c> or <c>dropped</c>.</param>
/// <param name="SinceMs">Only events at or after this time, ms since the Unix epoch.</param>
/// <param name="UntilMs">Only events before this time, ms since the Unix epoch.</param>
public sealed record AuditQuery(
    ulong? From = null,
    uint Limit = 0,
    string? Tenant = null,
    string? Principal = null,
    string? Kind = null,
    ulong? SinceMs = null,
    ulong? UntilMs = null)
{
    /// <summary>Every event the caller may see, from the log's start.</summary>
    public static AuditQuery All { get; } = new();
}
