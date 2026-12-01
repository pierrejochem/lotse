package dev.lotse.client;

import dev.lotse.proto.Messages;
import dev.lotse.record.ByteString;
import java.util.List;

/**
 * What {@link LotseClient#verifyAudit} found (ADR 0149).
 *
 * @param checked records checked
 * @param anchor the first record's {@code prevHash}: where the check started from
 * @param brokenAt the first break, or {@code null} if the chain holds
 */
public record AuditVerified(long checked, ByteString anchor, Break brokenAt) {
    /**
     * Where the chain breaks.
     *
     * @param offset the record's offset
     * @param before the hash the record before has
     * @param named the hash this record names
     */
    public record Break(long offset, ByteString before, ByteString named) {}

    /** Whether the chain holds over what was checked. */
    public boolean holds() {
        return brokenAt == null;
    }

    /** The check in progress, page by page; as {@code check_chain} in the Rust client. */
    static final class Check {
        long checked;
        ByteString anchor = ByteString.EMPTY;
        Break brokenAt;
        ByteString last;

        /** Checks that each record names the hash of the one before; {@code false} once the chain is broken. */
        boolean add(List<Messages.AuditRecord> records) {
            for (Messages.AuditRecord r : records) {
                if (last == null) {
                    anchor = r.prevHash();
                } else if (!last.equals(r.prevHash())) {
                    brokenAt = new Break(r.offset(), last, r.prevHash());
                    return false;
                }
                last = r.hash();
                checked++;
            }
            return true;
        }

        AuditVerified result() {
            return new AuditVerified(checked, anchor, brokenAt);
        }
    }
}
