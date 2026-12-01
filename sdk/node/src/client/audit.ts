import type { AuditRecord } from "../proto/messages.js";

/** What `LotseClient.describeAudit` reads (ADR 0149); every field is optional. */
export interface AuditQuery {
  /** The offset to start at; the log's start if absent. Go on from an answer's `next`. */
  readonly from?: bigint | null;
  /** Records at most; the node's most (1,000) if absent or 0. */
  readonly limit?: number;
  /** Only events of this tenant. */
  readonly tenant?: string | null;
  /** Only events of this principal, such as `user:alice`. */
  readonly principal?: string | null;
  /** Only events of this kind: `change`, `sign_in`, `sign_in_refused`, `denied`, `revoked` or `dropped`. */
  readonly kind?: string | null;
  /** Only events at or after this time, ms since the Unix epoch. */
  readonly sinceMs?: bigint | null;
  /** Only events before this time, ms since the Unix epoch. */
  readonly untilMs?: bigint | null;
}

/** Where the audit log's chain breaks: the record's offset, the hash the record before has, and the one it names. */
export interface AuditBreak {
  readonly offset: bigint;
  readonly before: Uint8Array;
  readonly named: Uint8Array;
}

/** What `LotseClient.verifyAudit` found (ADR 0149). */
export interface AuditVerified {
  /** Records checked. */
  checked: number;
  /** The first record's `prevHash`: where the check started from. */
  anchor: Uint8Array;
  /** The first break, or `null` if the chain holds. */
  brokenAt: AuditBreak | null;
}

function equal(a: Uint8Array, b: Uint8Array): boolean {
  return a.length === b.length && a.every((x, i) => x === b[i]);
}

/**
 * Checks that each of `records` names the hash of the one before, `last.hash` being the hash of the record before them
 * (`null` at the start); counts into `out` and notes the anchor and the first break there. `false` once the chain is
 * broken. As `check_chain` in the Rust client.
 */
export function checkAuditChain(
  records: readonly AuditRecord[],
  last: { hash: Uint8Array | null },
  out: AuditVerified,
): boolean {
  for (const r of records) {
    if (last.hash === null) {
      out.anchor = r.prevHash;
    } else if (!equal(last.hash, r.prevHash)) {
      out.brokenAt = { offset: r.offset, before: last.hash, named: r.prevHash };
      return false;
    }
    last.hash = r.hash;
    out.checked += 1;
  }
  return true;
}
