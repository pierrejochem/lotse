//! Kafka share groups (KIP-932): the state of a share group on one
//! partition.
//!
//! A [`SharePartition`] lives in the memory of the data partition's leader.
//! It hands out records to members (acquiring them under a lock with a
//! deadline), counts their deliveries and keeps what was acknowledged,
//! released or archived. Only its [`Settled`] state is ever written down, so
//! a failover or restart loses every acquisition and the records come out
//! again: delivery is at least once, as in Kafka.
//!
//! Everything here is free of I/O; time arrives as milliseconds from the
//! caller's clock.

pub(crate) mod dlq;
mod partition;
pub(crate) mod record;
pub(crate) mod states;

pub(crate) use partition::SharePartition;

/// A share group's settings that bear on one partition, Kafka 4.4.0's group
/// configs of the same meaning.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct ShareConfig {
    /// `share.record.lock.duration.ms`: how long an acquired record stays
    /// with its member before it is available again.
    pub(crate) lock_duration_ms: u32,
    /// `share.delivery.count.limit`: deliveries after which a record that
    /// comes back is archived instead of delivered again.
    pub(crate) delivery_limit: u16,
    /// `share.partition.max.record.locks`: the most offsets in flight, from
    /// the start offset to the end offset.
    pub(crate) max_record_locks: u32,
    /// `share.isolation.level`.
    pub(crate) isolation: Isolation,
    /// The dead-letter topic, if the group has one.
    pub(crate) dlq: Option<DlqConfig>,
    /// `share.renew.acknowledge.enable`: whether a member may extend its
    /// locks with the acknowledge type renew.
    pub(crate) renew_enabled: bool,
}

impl Default for ShareConfig {
    /// Kafka 4.4.0's defaults.
    fn default() -> Self {
        ShareConfig {
            lock_duration_ms: 30_000,
            delivery_limit: 5,
            max_record_locks: 2_000,
            isolation: Isolation::ReadUncommitted,
            dlq: None,
            renew_enabled: true,
        }
    }
}

/// A share group's dead-letter topic: `errors.deadletterqueue.topic.name`
/// and `errors.deadletterqueue.copy.record.enable`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct DlqConfig {
    /// The topic records go to once they are archived for good.
    pub(crate) topic: String,
    /// Whether the record itself is copied, not only its coordinates.
    pub(crate) copy_record: bool,
}

/// `share.isolation.level`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub(crate) enum Isolation {
    /// Every record up to the high watermark.
    #[default]
    ReadUncommitted,
    /// Only below the last stable offset, without aborted transactions.
    ReadCommitted,
}

/// The state of an offset in flight, Kafka's `RecordState`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum BatchState {
    /// May be acquired.
    Available,
    /// Held by a member under a lock; never written down.
    Acquired,
    /// Accepted by a member: done.
    Acknowledged,
    /// Rejected or delivered too often: done.
    Archived,
    /// On its way to the dead-letter topic, then archived.
    Archiving,
}

impl BatchState {
    /// Whether nothing more happens to the offset: the start offset may pass it.
    pub(crate) fn is_terminal(self) -> bool {
        matches!(self, BatchState::Acknowledged | BatchState::Archived)
    }
}

/// What is written down of a share partition: Kafka's share-group state as
/// its persister keeps it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Settled {
    /// The share-partition start offset (SPSO): everything below it is done.
    pub(crate) start_offset: i64,
    /// The state epoch, raised when the state is reset.
    pub(crate) state_epoch: i32,
    /// The number of the write that set it, 0 while its leader wrote
    /// nothing at these epochs yet.
    pub(crate) write: u64,
    /// Offsets at or above the start in a settled state, in order, not
    /// overlapping; offsets not named are not known to have been delivered.
    pub(crate) batches: Vec<StateBatch>,
}

/// A run of offsets in one settled state.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct StateBatch {
    /// Its first offset.
    pub(crate) first: i64,
    /// Its last offset, inclusive.
    pub(crate) last: i64,
    /// How often its records were delivered.
    pub(crate) delivery_count: u16,
    /// Available, acknowledged, archived or archiving; never acquired.
    pub(crate) state: BatchState,
}

/// A batch the log returned to a fetch: its first and last offsets, inclusive.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Range {
    /// The batch's first (base) offset.
    pub(crate) first: i64,
    /// The batch's last offset.
    pub(crate) last: i64,
}

/// Records handed to a member, Kafka's `AcquiredRecords`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Acquired {
    /// The first offset acquired.
    pub(crate) first: i64,
    /// The last offset acquired, inclusive.
    pub(crate) last: i64,
    /// The delivery count of these records, this delivery included.
    pub(crate) delivery_count: u16,
}

/// How strictly a fetch's record count holds, Kafka's `ShareAcquireMode`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub(crate) enum AcquireMode {
    /// The count may be exceeded to hand out whole log batches (0).
    #[default]
    BatchOptimized,
    /// Never more records than asked for (1).
    RecordLimit,
}

/// What a fetch asks to acquire of one share partition.
#[derive(Debug, Clone, Copy)]
pub(crate) struct Ask {
    /// At most so many records, in batch-optimized mode by whole log batches.
    pub(crate) max_records: u32,
    /// Offsets a new batch holds before it is cut (batch-optimized mode).
    pub(crate) batch_size: i64,
    /// At most so many ranges: what the answer has room to name.
    pub(crate) max_ranges: usize,
    /// How strictly `max_records` holds.
    pub(crate) mode: AcquireMode,
}

/// An acknowledge type, Kafka's `AcknowledgeType` with 0 for a gap.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum AckType {
    /// 0: no record at the offset (a control batch, a compacted or aborted
    /// record): archived.
    Gap,
    /// 1: processed: acknowledged.
    Accept,
    /// 2: not processed: available again, its delivery count kept.
    Release,
    /// 3: not processable: archived, or archiving with a dead-letter topic.
    Reject,
    /// 4: still being processed: the lock starts again, nothing else changes.
    Renew,
}

impl AckType {
    /// The type of Kafka's number for it.
    pub(crate) fn of(id: i8) -> Option<AckType> {
        Some(match id {
            0 => AckType::Gap,
            1 => AckType::Accept,
            2 => AckType::Release,
            3 => AckType::Reject,
            4 => AckType::Renew,
            _ => return None,
        })
    }
}

/// Acknowledgements of offsets `first..=last`, Kafka's
/// `AcknowledgementBatch`: one type for the whole range, or one per offset.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct AckBatch {
    /// The first offset.
    pub(crate) first: i64,
    /// The last offset, inclusive.
    pub(crate) last: i64,
    /// One type for every offset, or one per offset in order.
    pub(crate) types: Vec<AckType>,
}

/// What became of one [`AckBatch`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct AckOutcome {
    /// The batch's first offset.
    pub(crate) first: i64,
    /// The batch's last offset.
    pub(crate) last: i64,
    /// Why it was refused, if it was.
    pub(crate) error: Option<ShareError>,
}

/// Why an acknowledgement was refused, as Kafka answers it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum ShareError {
    /// An offset not acquired, or held by another member, or a renew the
    /// group does not allow: `INVALID_RECORD_STATE` (121).
    InvalidRecordState,
    /// A batch malformed or reaching past what is in flight:
    /// `INVALID_REQUEST` (42).
    InvalidRequest,
}

impl ShareError {
    /// Kafka's error code.
    pub(crate) fn code(self) -> i16 {
        match self {
            ShareError::InvalidRecordState => 121,
            ShareError::InvalidRequest => 42,
        }
    }
}

/// Offsets whose lock ran out, and what they became.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Expired {
    /// The first offset.
    pub(crate) first: i64,
    /// The last offset, inclusive.
    pub(crate) last: i64,
    /// The member that held them.
    pub(crate) member: String,
    /// Available, or archived or archiving at the delivery limit.
    pub(crate) state: BatchState,
}

/// Offsets that went into the archiving state and are to be written to
/// the group's dead-letter topic, Kafka's `DlqBatch`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Archive {
    /// The first offset.
    pub(crate) first: i64,
    /// The last offset, inclusive.
    pub(crate) last: i64,
    /// Their delivery count.
    pub(crate) delivery_count: u16,
    /// Why they are archived.
    pub(crate) cause: ArchiveCause,
}

/// Why records go to the dead-letter topic, Kafka's DLQ causes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum ArchiveCause {
    /// A member rejected them (`CLIENT_REJECT`).
    Rejected,
    /// They came back after the last delivery the limit allows
    /// (`DELIVERY_COUNT_EXCEEDED`).
    DeliveryLimit,
}

/// `settled` with each run of adjacent offsets (the next batch's first
/// offset is the previous one's last plus one) that has the same state and
/// the same delivery count joined into one batch. The offsets and states
/// covered stay exactly as they were, only fewer batches name them, so the
/// record that holds them is shorter. `batches` must be in order.
pub(crate) fn merge_adjacent(settled: &Settled) -> Settled {
    let mut batches: Vec<StateBatch> = Vec::with_capacity(settled.batches.len());
    for x in &settled.batches {
        match batches.last_mut() {
            Some(prev)
                if prev.state == x.state
                    && prev.delivery_count == x.delivery_count
                    && prev.last.checked_add(1) == Some(x.first) =>
            {
                prev.last = x.last;
            }
            _ => batches.push(*x),
        }
    }
    Settled { batches, ..*settled }
}

#[cfg(test)]
mod tests;
