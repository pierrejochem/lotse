package dev.lotse.client;

/**
 * What {@link LotseClient#describeAudit} reads (ADR 0149). Every field may be {@code null}: no filter, or the log's
 * start for {@code from}. Start from {@link #all()} and narrow with the {@code with...} methods.
 *
 * @param from the offset to start at; go on from an answer's {@code next}
 * @param limit records at most; 0 for the node's most (1,000)
 * @param tenant only events of this tenant
 * @param principal only events of this principal, such as {@code user:alice}
 * @param kind only events of this kind: {@code change}, {@code sign_in}, {@code sign_in_refused}, {@code denied},
 *     {@code revoked} or {@code dropped}
 * @param sinceMs only events at or after this time, ms since the Unix epoch
 * @param untilMs only events before this time, ms since the Unix epoch
 */
public record AuditQuery(
        Long from, long limit, String tenant, String principal, String kind, Long sinceMs, Long untilMs) {
    /** Every event the caller may see, from the log's start. */
    public static AuditQuery all() {
        return new AuditQuery(null, 0, null, null, null, null, null);
    }

    /** This query from {@code offset} on. */
    public AuditQuery withFrom(Long offset) {
        return new AuditQuery(offset, limit, tenant, principal, kind, sinceMs, untilMs);
    }

    /** This query with at most {@code n} records. */
    public AuditQuery withLimit(long n) {
        return new AuditQuery(from, n, tenant, principal, kind, sinceMs, untilMs);
    }

    /** This query for one tenant's events. */
    public AuditQuery withTenant(String t) {
        return new AuditQuery(from, limit, t, principal, kind, sinceMs, untilMs);
    }

    /** This query for one principal's events. */
    public AuditQuery withPrincipal(String p) {
        return new AuditQuery(from, limit, tenant, p, kind, sinceMs, untilMs);
    }

    /** This query for one kind of event. */
    public AuditQuery withKind(String k) {
        return new AuditQuery(from, limit, tenant, principal, k, sinceMs, untilMs);
    }

    /** This query for events in {@code [sinceMs, untilMs)}, ms since the Unix epoch; either may be {@code null}. */
    public AuditQuery withTime(Long since, Long until) {
        return new AuditQuery(from, limit, tenant, principal, kind, since, until);
    }
}
