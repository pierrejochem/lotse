//! The share-state record: what the coordinator group writes for a share
//! partition (internal control batch of type 13, written from cluster
//! version 0.5).
//!
//! The group id is written as the coordinator keys it, which is how
//! `classic.rs` carries a group: the id the coordinator already scoped to
//! its tenant, and the coordinator's own incarnation handling (`Forget`,
//! ADR 0069) drops what belongs to an earlier incarnation. The record
//! carries no tenant fields of its own.
//!
//! Layout, little endian, after a version byte of 1 and a tag byte (0 write,
//! 1 delete, 2 alter, 3 gone, 4 init, 5 claim): a string is a `u16` length and UTF-8 bytes. A write holds the
//! group, resource (`u64`), partition (`u32`), leader epoch (`i32`), start
//! offset (`i64`), state epoch (`i32`), the write's number (`u64`) and a
//! `u32` count of batches, each
//! first (`i64`), last (`i64`), delivery count (`u16`) and state (`u8`). A
//! delete holds the group and a flag, then the resource (`u64`) if the flag
//! is set. An alter holds the group and a `u32` count of start offsets, each
//! resource (`u64`), partition (`u32`) and offset (`i64`). A gone holds a
//! `u32` count of resources (`u64`). An init holds the group, a resource
//! (`u64`) and its number of partitions (`u32`). A claim holds the group, a
//! resource (`u64`), a partition (`u32`), the claimer's leader epoch (`i32`)
//! and a state epoch (`i32`).
//!
//! The start offset is −1 (not initialised, as Kafka's persister has it) or
//! an offset; batches name offsets (never negative) and none lies wholly
//! below the start, which Kafka's share coordinator drops before it writes
//! and so never writes. A batch that crosses the start is kept, as Kafka
//! keeps it. Anything else is refused by the writer and by the reader alike.

use bytes::{Buf, BufMut, Bytes, BytesMut};
use thiserror::Error;

use super::{BatchState, Settled, StateBatch};

/// The record's version.
const VERSION: u8 = 1;
const WRITE: u8 = 0;
const DELETE: u8 = 1;
const ALTER: u8 = 2;
const GONE: u8 = 3;
const INIT: u8 = 4;
const CLAIM: u8 = 5;
/// Bytes one start offset takes in an alter.
const START_LEN: usize = 8 + 4 + 8;
/// Bytes one batch takes in the record.
const BATCH_LEN: usize = 8 + 8 + 2 + 1;

/// A change to the share states the coordinator group keeps.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum ShareRecord {
    /// Sets the settled state of one partition of a resource.
    Write {
        /// The group, as the coordinator keys it.
        group: String,
        /// The stream's resource id.
        resource: u64,
        /// The partition's index.
        partition: u32,
        /// The data partition's leader epoch when the leader wrote it.
        leader_epoch: i32,
        /// The state; [`supersedes`] compares its `state_epoch` and `write`.
        settled: Settled,
    },
    /// Removes the states of one resource of the group, or of all of it.
    Delete {
        /// The group, as the coordinator keys it.
        group: String,
        /// The resource, or `None` for every state of the group.
        resource: Option<u64>,
    },
    /// Starts partitions of a group anew at the offsets named (Kafka's
    /// `AlterShareGroupOffsets`), −1 where `share.auto.offset.reset` says,
    /// each at a state epoch above the one held.
    Alter {
        /// The group, as the coordinator keys it.
        group: String,
        /// Resource, partition and start offset; a partition named twice
        /// gets the last one.
        starts: Vec<(u64, u32, i64)>,
    },
    /// Removes every group's states of these resources: the streams were
    /// deleted.
    Gone {
        /// The streams' resource ids.
        resources: Vec<u64>,
    },
    /// Makes the group know the partitions a resource has: each without a
    /// state gets one without a start offset (−1), or, where the group knew
    /// the resource already, one at offset 0. What is held stays.
    Init {
        /// The group, as the coordinator keys it.
        group: String,
        /// The resource.
        resource: u64,
        /// How many partitions it has.
        partitions: u32,
    },
    /// Raises the leader epoch of one partition's state to that of a leader
    /// that loads it, and keeps the state as it is when this applies: a
    /// write or an alter that was still on its way when the claim was made
    /// may be answered before the claim applies, and must stand. Where no
    /// state is held it makes one, unless it was deleted since.
    Claim {
        /// The group, as the coordinator keys it.
        group: String,
        /// The stream's resource id.
        resource: u64,
        /// The partition's index.
        partition: u32,
        /// The data partition's leader epoch.
        leader_epoch: i32,
        /// The state epoch held when the claim was made, or the floor where
        /// no state was: below the floor when it applies, the state was
        /// deleted since.
        state_epoch: i32,
    },
}

/// Why a share-state record was not written or did not parse.
#[derive(Debug, Clone, PartialEq, Eq, Error)]
pub(crate) enum RecordError {
    /// A string is longer than the `u16` length that carries it.
    #[error("a string of {0} bytes is longer than 65,535 bytes")]
    StringTooLong(usize),
    /// The settled batches do not fit one batch; merge adjacent ones first.
    #[error("the share state does not fit one batch")]
    TooLarge,
    /// A batch holds a state that is not written down (acquired).
    #[error("a batch is in a state that is not settled")]
    NotSettled,
    /// Batches overlap, are out of order or run backwards.
    #[error("the batches are not in order, or overlap, or run backwards, or a start offset is below -1")]
    BadBatches,
    /// The payload is cut short, longer than it says, of another version
    /// or otherwise not what [`share_batch`] writes.
    #[error("the share-state record is malformed: {0}")]
    Malformed(&'static str),
}

fn put_str(b: &mut BytesMut, s: &str) -> Result<(), RecordError> {
    let n = u16::try_from(s.len()).map_err(|_| RecordError::StringTooLong(s.len()))?;
    b.put_u16_le(n);
    b.put_slice(s.as_bytes());
    Ok(())
}

fn need(b: &&[u8], n: usize) -> Result<(), RecordError> {
    if b.remaining() < n { Err(RecordError::Malformed("truncated")) } else { Ok(()) }
}

fn get_str(b: &mut &[u8]) -> Result<String, RecordError> {
    need(b, 2)?;
    let n = usize::from(b.get_u16_le());
    need(b, n)?;
    let s = String::from_utf8(b[..n].to_vec()).map_err(|_| RecordError::Malformed("a string is not UTF-8"))?;
    b.advance(n);
    Ok(s)
}

/// A `u32` count of items of `len` bytes, checked against the bytes left
/// before anything is reserved for them.
fn get_count(b: &mut &[u8], len: usize) -> Result<usize, RecordError> {
    need(b, 4)?;
    let n = b.get_u32_le() as usize;
    if b.remaining() / len < n { Err(RecordError::Malformed("truncated")) } else { Ok(n) }
}

fn state_code(s: BatchState) -> Result<u8, RecordError> {
    match s {
        BatchState::Available => Ok(0),
        BatchState::Acknowledged => Ok(2),
        BatchState::Archived => Ok(3),
        BatchState::Archiving => Ok(4),
        BatchState::Acquired => Err(RecordError::NotSettled),
    }
}

fn state_of(code: u8) -> Result<BatchState, RecordError> {
    match code {
        0 => Ok(BatchState::Available),
        2 => Ok(BatchState::Acknowledged),
        3 => Ok(BatchState::Archived),
        4 => Ok(BatchState::Archiving),
        _ => Err(RecordError::NotSettled),
    }
}

/// Whether `start` is −1 or an offset and `batches` are each non-empty, in
/// a settled state, at offsets, not wholly below `start` and strictly
/// ascending without overlap.
fn check_batches(start: i64, batches: &[StateBatch]) -> Result<(), RecordError> {
    if start < -1 {
        return Err(RecordError::BadBatches);
    }
    let mut next = 0;
    for x in batches {
        state_code(x.state)?;
        if x.first > x.last || x.first < next || x.last < start {
            return Err(RecordError::BadBatches);
        }
        next = x.last.checked_add(1).ok_or(RecordError::BadBatches)?;
    }
    Ok(())
}

/// The record as one internal control batch (type 13). Refused when a
/// string is too long, a batch is not settled or not in order, or the
/// record is longer than a batch may be; the leader then merges adjacent
/// batches ([`super::merge_adjacent`]) before it tries again.
pub(crate) fn share_batch(r: &ShareRecord) -> Result<Bytes, RecordError> {
    let mut b = BytesMut::new();
    b.put_u8(VERSION);
    match r {
        ShareRecord::Write { group, resource, partition, leader_epoch, settled } => {
            b.put_u8(WRITE);
            put_write(&mut b, group, (*resource, *partition), *leader_epoch, settled)?;
        }
        ShareRecord::Delete { group, resource } => {
            b.put_u8(DELETE);
            put_str(&mut b, group)?;
            b.put_u8(u8::from(resource.is_some()));
            if let Some(r) = resource {
                b.put_u64_le(*r);
            }
        }
        ShareRecord::Alter { group, starts } => {
            if starts.iter().any(|(_, _, start)| *start < -1) {
                return Err(RecordError::BadBatches);
            }
            b.put_u8(ALTER);
            put_str(&mut b, group)?;
            b.put_u32_le(u32::try_from(starts.len()).map_err(|_| RecordError::TooLarge)?);
            for (resource, partition, start) in starts {
                b.put_u64_le(*resource);
                b.put_u32_le(*partition);
                b.put_i64_le(*start);
            }
        }
        ShareRecord::Gone { resources } => {
            b.put_u8(GONE);
            b.put_u32_le(u32::try_from(resources.len()).map_err(|_| RecordError::TooLarge)?);
            resources.iter().for_each(|r| b.put_u64_le(*r));
        }
        ShareRecord::Init { group, resource, partitions } => {
            b.put_u8(INIT);
            put_str(&mut b, group)?;
            b.put_u64_le(*resource);
            b.put_u32_le(*partitions);
        }
        ShareRecord::Claim { group, resource, partition, leader_epoch, state_epoch } => {
            b.put_u8(CLAIM);
            put_str(&mut b, group)?;
            b.put_u64_le(*resource);
            b.put_u32_le(*partition);
            b.put_i32_le(*leader_epoch);
            b.put_i32_le(*state_epoch);
        }
    }
    lotse_record::internal_control_batch(lotse_record::InternalControl::ShareState, &b)
        .map_err(|_| RecordError::TooLarge)
}

/// Writes the body of a write record: the group, resource, partition,
/// leader epoch and the settled state. The coordinator's snapshot keeps
/// each state in the same form.
pub(crate) fn put_write(
    b: &mut BytesMut,
    group: &str,
    (resource, partition): (u64, u32),
    leader_epoch: i32,
    settled: &Settled,
) -> Result<(), RecordError> {
    check_batches(settled.start_offset, &settled.batches)?;
    put_str(b, group)?;
    b.put_u64_le(resource);
    b.put_u32_le(partition);
    b.put_i32_le(leader_epoch);
    b.put_i64_le(settled.start_offset);
    b.put_i32_le(settled.state_epoch);
    b.put_u64_le(settled.write);
    b.put_u32_le(u32::try_from(settled.batches.len()).map_err(|_| RecordError::TooLarge)?);
    for x in &settled.batches {
        b.put_i64_le(x.first);
        b.put_i64_le(x.last);
        b.put_u16_le(x.delivery_count);
        b.put_u8(state_code(x.state)?);
    }
    Ok(())
}

/// Reads what [`put_write`] wrote, as a [`ShareRecord::Write`], and refuses
/// what it would not write.
pub(crate) fn get_write(b: &mut &[u8]) -> Result<ShareRecord, RecordError> {
    let group = get_str(b)?;
    need(b, 8 + 4 + 4 + 8 + 4 + 8 + 4)?;
    let resource = b.get_u64_le();
    let partition = b.get_u32_le();
    let leader_epoch = b.get_i32_le();
    let start_offset = b.get_i64_le();
    let state_epoch = b.get_i32_le();
    let write = b.get_u64_le();
    let n = b.get_u32_le() as usize;
    // The count is checked against the bytes left before anything is
    // reserved for it.
    if b.remaining() / BATCH_LEN < n {
        return Err(RecordError::Malformed("truncated"));
    }
    let mut batches = Vec::with_capacity(n);
    for _ in 0..n {
        let (first, last, delivery_count) = (b.get_i64_le(), b.get_i64_le(), b.get_u16_le());
        batches.push(StateBatch { first, last, delivery_count, state: state_of(b.get_u8())? });
    }
    check_batches(start_offset, &batches)?;
    Ok(ShareRecord::Write {
        group,
        resource,
        partition,
        leader_epoch,
        settled: Settled { start_offset, state_epoch, write, batches },
    })
}

/// Reads the payload of a type-13 batch. Anything [`share_batch`] would not
/// write is refused: an unknown version or tag, trailing bytes, a state that
/// is not settled, and batches that overlap, are out of order or run
/// backwards.
pub(crate) fn parse_share(payload: &[u8]) -> Result<ShareRecord, RecordError> {
    let mut b = payload;
    need(&b, 2)?;
    if b.get_u8() != VERSION {
        return Err(RecordError::Malformed("unknown version"));
    }
    let record = match b.get_u8() {
        WRITE => get_write(&mut b)?,
        DELETE => {
            let group = get_str(&mut b)?;
            need(&b, 1)?;
            let resource = match b.get_u8() {
                0 => None,
                1 => {
                    need(&b, 8)?;
                    Some(b.get_u64_le())
                }
                _ => return Err(RecordError::Malformed("bad flag")),
            };
            ShareRecord::Delete { group, resource }
        }
        ALTER => {
            let group = get_str(&mut b)?;
            let n = get_count(&mut b, START_LEN)?;
            let starts: Vec<_> = (0..n).map(|_| (b.get_u64_le(), b.get_u32_le(), b.get_i64_le())).collect();
            if starts.iter().any(|(_, _, start)| *start < -1) {
                return Err(RecordError::BadBatches);
            }
            ShareRecord::Alter { group, starts }
        }
        GONE => {
            let n = get_count(&mut b, 8)?;
            ShareRecord::Gone { resources: (0..n).map(|_| b.get_u64_le()).collect() }
        }
        INIT => {
            let group = get_str(&mut b)?;
            need(&b, 8 + 4)?;
            ShareRecord::Init { group, resource: b.get_u64_le(), partitions: b.get_u32_le() }
        }
        CLAIM => {
            let group = get_str(&mut b)?;
            need(&b, 8 + 4 + 4 + 4)?;
            ShareRecord::Claim {
                group,
                resource: b.get_u64_le(),
                partition: b.get_u32_le(),
                leader_epoch: b.get_i32_le(),
                state_epoch: b.get_i32_le(),
            }
        }
        _ => return Err(RecordError::Malformed("unknown tag")),
    };
    if b.has_remaining() {
        return Err(RecordError::Malformed("trailing bytes"));
    }
    Ok(record)
}

/// Whether a write of state `new` by a leader of `leader_epoch` may replace
/// the state `held`, written by a leader of `held_leader_epoch`: neither
/// epoch is lower than the one held, as Kafka's share coordinator checks a
/// write (`FENCED_LEADER_EPOCH`, then `FENCED_STATE_EPOCH`). A lower
/// leader epoch is a partition leader that was deposed and does not know
/// it yet; a lower state epoch was written before the state was reset. At
/// equal epochs the same leader writes again and again, and only a later
/// write counts: one sent again after a lost answer may arrive twice, the
/// second time after writes that followed it, and would take the state back
/// to before them, with what was accepted since.
pub(crate) fn supersedes(held_leader_epoch: i32, held: &Settled, leader_epoch: i32, new: &Settled) -> bool {
    let (at, by) = ((held_leader_epoch, held.state_epoch), (leader_epoch, new.state_epoch));
    by.0 >= at.0 && by.1 >= at.1 && (by != at || new.write > held.write)
}
