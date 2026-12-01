//! The metadata leader's pump (ADR 0149): it copies applied, attributed
//! metadata records into the audit log in index order, through
//! `AppendAudit` to the audit group's leader, and records how far it got
//! with an `AuditCopied` change. The audit leader drops what it holds
//! already, by metadata index, so a copy sent twice lands once.

use std::sync::{Arc, Mutex};

use lotse_raft::NodeId;

use super::{Event, Kind, changes};
use crate::metadata::{Change, MetadataState};
use crate::replica::{Error, Replica, StateMachine};

/// Records copied in one go at most.
pub(crate) const MAX_RECORDS: usize = 256;
/// Bytes of the metadata log read in one go at most.
const MAX_BYTES: usize = 1 << 20;

/// What the pump's job and the node loop share.
#[derive(Debug, Default)]
pub(crate) struct Pump {
    /// A copy is on its way to the audit leader.
    pub(crate) in_flight: bool,
    /// The audit leader took everything up to this metadata index; the
    /// node loop records it with `AuditCopied`.
    pub(crate) done_through: Option<u64>,
    /// The `AuditCopied` the node loop proposed, and in which term: until
    /// it applies the pump reads nothing again, unless the term moved on.
    pub(crate) recorded: Option<(u64, u64)>,
}

/// The shared slot.
pub(crate) type PumpSlot = Arc<Mutex<Pump>>;

/// What one read of the metadata log found.
#[derive(Debug)]
pub(crate) struct Scan {
    /// The attributed changes, as events.
    pub(crate) events: Vec<Event>,
    /// The last metadata index read.
    pub(crate) last: u64,
    /// Whether anything but `AuditCopied` records was read: only then is
    /// the copy worth recording, or recording it would be read next time
    /// and recorded again, for ever.
    pub(crate) more_than_copies: bool,
}

/// The event an attributed change at `index` makes.
pub(crate) fn event(state: &MetadataState, node: NodeId, now_ms: u64, index: u64, change: &Change) -> Option<Event> {
    let Change::Attributed { by, before, tenant, resource, change } = change else { return None };
    let d = changes::describe(state, change);
    Some(Event {
        time_ms: now_ms,
        node,
        kind: Kind::Change,
        actor: by.clone(),
        tenant: tenant.clone(),
        action: d.action,
        resource: resource.clone(),
        before: before.clone(),
        after: d.after,
        outcome: None,
        peer: String::new(),
        count: 1,
        meta_index: Some(index),
        node_seq: None,
    })
}

/// Reads the applied metadata records after index `copied`, at most
/// [`MAX_RECORDS`]; `None` if there are none. Indexes are log offsets + 1,
/// as everywhere in a replica: the entry at offset `applied` is not
/// applied, and may not even be committed.
pub(crate) async fn scan<R: lotse_rt::Runtime, S: StateMachine>(
    replica: &Replica<R, S>,
    node: NodeId,
    now_ms: u64,
    copied: u64,
) -> Result<Option<Scan>, Error> {
    let applied = replica.applied();
    let log = replica.log();
    // The offset of the entry after `copied`. The hold keeps every
    // replica's log from starting past it; if one ever did, the changes in
    // between are lost to the audit log, and that must not pass quietly.
    if copied > 0 && log.start_offset() > copied {
        tracing::warn!(
            target: "lotse::audit",
            copied,
            log_start = log.start_offset(),
            "metadata changes after index {copied} up to the log start were trimmed before the audit log held them"
        );
    }
    let mut at = copied.max(log.start_offset());
    if at >= applied {
        return Ok(None);
    }
    let mut scan = Scan { events: Vec::new(), last: copied, more_than_copies: false };
    let mut records = 0;
    let mut bytes = 0;
    'read: while at < applied && records < MAX_RECORDS {
        let read = log.read(at, MAX_BYTES).await?;
        if read.is_empty() {
            break;
        }
        for batch in crate::replica::batches(read)? {
            if batch.base_offset() >= applied || records >= MAX_RECORDS {
                break 'read;
            }
            at = batch.next_offset();
            scan.last = batch.last_offset() + 1;
            records += 1;
            let Ok(Some(lotse_record::Control::Internal(lotse_record::InternalControl::Metadata, payload))) =
                lotse_record::control(&batch)
            else {
                continue;
            };
            let change = crate::metadata::decode_record(&payload).map_err(Error::Corrupt)?;
            if !matches!(change, Change::AuditCopied { .. }) {
                scan.more_than_copies = true;
            }
            if let Some(e) = event(replica.metadata(), node, now_ms, batch.last_offset() + 1, &change) {
                bytes += super::encode_event(&e).len();
                scan.events.push(e);
                // One write's worth: the next copy goes on from here.
                if bytes > super::WRITE_BYTES {
                    break 'read;
                }
            }
        }
    }
    Ok((scan.last > copied).then_some(scan))
}
