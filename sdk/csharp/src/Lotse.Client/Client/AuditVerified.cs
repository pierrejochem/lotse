using System.Collections.Generic;
using Lotse.Proto;
using Lotse.Record;

namespace Lotse.Client;

/// <summary>What <see cref="LotseClient.VerifyAuditAsync"/> found (ADR 0149).</summary>
/// <param name="Checked">Records checked.</param>
/// <param name="Anchor">The first record's <c>PrevHash</c>: where the check started from.</param>
/// <param name="BrokenAt">The first break, or <c>null</c> if the chain holds.</param>
public sealed record AuditVerified(ulong Checked, ByteString Anchor, AuditVerified.Break? BrokenAt)
{
    /// <summary>Where the chain breaks.</summary>
    /// <param name="Offset">The record's offset.</param>
    /// <param name="Before">The hash the record before has.</param>
    /// <param name="Named">The hash this record names.</param>
    public sealed record Break(ulong Offset, ByteString Before, ByteString Named);

    /// <summary>Whether the chain holds over what was checked.</summary>
    public bool Holds => BrokenAt is null;

    /// <summary>The check in progress, page by page; as <c>check_chain</c> in the Rust client.</summary>
    internal sealed class Check
    {
        private ulong _checked;
        private ByteString _anchor = ByteString.Empty;
        private Break? _brokenAt;
        private ByteString? _last;

        /// <summary>Checks that each record names the hash of the one before; <c>false</c> once the chain is broken.</summary>
        internal bool Add(IReadOnlyList<Messages.AuditRecord> records)
        {
            foreach (Messages.AuditRecord r in records)
            {
                if (_last is null)
                {
                    _anchor = r.PrevHash;
                }
                else if (!_last.Equals(r.PrevHash))
                {
                    _brokenAt = new Break(r.Offset, _last, r.PrevHash);
                    return false;
                }
                _last = r.Hash;
                _checked++;
            }
            return true;
        }

        internal AuditVerified Result() => new(_checked, _anchor, _brokenAt);
    }
}
