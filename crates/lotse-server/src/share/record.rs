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
//! 1 delete): a string is a `u16` length and UTF-8 bytes. A write holds the
//! group, resource (`u64`), partition (`u32`), leader epoch (`i32`), start
//! offset (`i64`), state epoch (`i32`) and a `u32` count of batches, each
//! first (`i64`), last (`i64`), delivery count (`u16`) and state (`u8`). A
//! delete holds the group and a flag, then the resource (`u64`) if the flag
//! is set.

use bytes::{Buf, BufMut, Bytes, BytesMut};
use thiserror::Error;

use super::{BatchState, Settled, StateBatch};

/// The record's version.
const VERSION: u8 = 1;
const WRITE: u8 = 0;
const DELETE: u8 = 1;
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
        /// The state; its `state_epoch` is the one [`supersedes`] compares.
        settled: Settled,
    },
    /// Removes the states of one resource of the group, or of all of it.
    Delete {
        /// The group, as the coordinator keys it.
        group: String,
        /// The resource, or `None` for every state of the group.
        resource: Option<u64>,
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
    #[error("the batches are not in order, or overlap, or run backwards")]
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

/// Whether `batches` are each non-empty, in a settled state and strictly
/// ascending without overlap.
fn check_batches(batches: &[StateBatch]) -> Result<(), RecordError> {
    let mut next = i64::MIN;
    for x in batches {
        state_code(x.state)?;
        if x.first > x.last || x.first < next {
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
            check_batches(&settled.batches)?;
            b.put_u8(WRITE);
            put_str(&mut b, group)?;
            b.put_u64_le(*resource);
            b.put_u32_le(*partition);
            b.put_i32_le(*leader_epoch);
            b.put_i64_le(settled.start_offset);
            b.put_i32_le(settled.state_epoch);
            b.put_u32_le(u32::try_from(settled.batches.len()).map_err(|_| RecordError::TooLarge)?);
            for x in &settled.batches {
                b.put_i64_le(x.first);
                b.put_i64_le(x.last);
                b.put_u16_le(x.delivery_count);
                b.put_u8(state_code(x.state)?);
            }
        }
        ShareRecord::Delete { group, resource } => {
            b.put_u8(DELETE);
            put_str(&mut b, group)?;
            b.put_u8(u8::from(resource.is_some()));
            if let Some(r) = resource {
                b.put_u64_le(*r);
            }
        }
    }
    lotse_record::internal_control_batch(lotse_record::InternalControl::ShareState, &b)
        .map_err(|_| RecordError::TooLarge)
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
    let tag = b.get_u8();
    let group = get_str(&mut b)?;
    let record = match tag {
        WRITE => {
            need(&b, 8 + 4 + 4 + 8 + 4 + 4)?;
            let resource = b.get_u64_le();
            let partition = b.get_u32_le();
            let leader_epoch = b.get_i32_le();
            let start_offset = b.get_i64_le();
            let state_epoch = b.get_i32_le();
            let n = b.get_u32_le() as usize;
            // The count is checked against the bytes left before anything
            // is reserved for it.
            if b.remaining() / BATCH_LEN < n {
                return Err(RecordError::Malformed("truncated"));
            }
            let mut batches = Vec::with_capacity(n);
            for _ in 0..n {
                let (first, last, delivery_count) = (b.get_i64_le(), b.get_i64_le(), b.get_u16_le());
                batches.push(StateBatch { first, last, delivery_count, state: state_of(b.get_u8())? });
            }
            check_batches(&batches)?;
            ShareRecord::Write {
                group,
                resource,
                partition,
                leader_epoch,
                settled: Settled { start_offset, state_epoch, batches },
            }
        }
        DELETE => {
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
        _ => return Err(RecordError::Malformed("unknown tag")),
    };
    if b.has_remaining() {
        return Err(RecordError::Malformed("trailing bytes"));
    }
    Ok(record)
}

/// Whether a write of state `new` may replace the state `held`: its state
/// epoch is not lower. This is the epoch comparison alone: what an equal
/// epoch from an older leader means is for the state store that applies
/// records, not decided here.
pub(crate) fn supersedes(held: &Settled, new: &Settled) -> bool {
    new.state_epoch >= held.state_epoch
}
