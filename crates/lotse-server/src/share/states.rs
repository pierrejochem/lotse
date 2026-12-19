//! The settled share states the coordinator group keeps: one per share
//! group (as the coordinator keys it), stream and partition, each with the
//! leader epoch of the write that set it.
//!
//! Applying a record is a pure function of the state and the record, so
//! every replica holds the same states: a write whose leader epoch or state
//! epoch is lower than the one held ([`supersedes`]) is ignored, on every
//! replica alike, and the coordinator's leader answers the writer
//! `FENCED_STATE_EPOCH` from the state after the record applied.

use std::collections::BTreeMap;

use bytes::{Buf, BufMut, BytesMut};

use super::Settled;
use super::record::{ShareRecord, get_write, put_write, supersedes};

/// One partition's state and the leader epoch it was written with.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Held {
    /// The data partition's leader epoch of the write that set it.
    pub(crate) leader_epoch: i32,
    /// The settled state.
    pub(crate) settled: Settled,
}

/// See the module docs.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(crate) struct ShareStates {
    states: BTreeMap<(String, u64, u32), Held>,
}

impl ShareStates {
    /// The state of group `key` on `partition` of `resource`.
    pub(crate) fn get(&self, key: &str, resource: u64, partition: u32) -> Option<&Held> {
        self.states.get(&(key.to_string(), resource, partition))
    }

    /// Whether no state is held.
    pub(crate) fn is_empty(&self) -> bool {
        self.states.is_empty()
    }

    /// The groups that hold a state, once per state.
    pub(crate) fn keys(&self) -> impl Iterator<Item = &str> {
        self.states.keys().map(|(g, _, _)| g.as_str())
    }

    /// Applies a record: a write that [`supersedes`] what is held replaces
    /// it, any other is ignored; a delete drops what it names.
    pub(crate) fn apply(&mut self, record: ShareRecord) {
        match record {
            ShareRecord::Write { group, resource, partition, leader_epoch, settled } => {
                let key = (group, resource, partition);
                if let Some(held) = self.states.get(&key)
                    && !supersedes(held.leader_epoch, &held.settled, leader_epoch, &settled)
                {
                    return;
                }
                self.states.insert(key, Held { leader_epoch, settled });
            }
            ShareRecord::Delete { group, resource: None } => self.drop_group(&group),
            ShareRecord::Delete { group, resource: Some(r) } => {
                self.states.retain(|(g, res, _), _| !(g == &group && *res == r));
            }
        }
    }

    /// Drops every state of group `key`: the group was deleted, or its
    /// tenant incarnation is gone (ADR 0069).
    pub(crate) fn drop_group(&mut self, key: &str) {
        self.states.retain(|(g, _, _), _| g != key);
    }

    /// Drops every group's states on `resource`: the stream was deleted.
    pub(crate) fn drop_resource(&mut self, resource: u64) {
        self.states.retain(|(_, r, _), _| *r != resource);
    }

    /// Appends the states for a snapshot: a `u32` count, then each in the
    /// form of a write record's body.
    pub(crate) fn encode(&self, b: &mut BytesMut) {
        b.put_u32_le(self.states.len() as u32);
        for ((group, resource, partition), held) in &self.states {
            // Only what a record applied is held, and every record applied
            // was written by `put_write`, so it writes again.
            put_write(b, group, (*resource, *partition), held.leader_epoch, &held.settled)
                .expect("a state held was written by a record");
        }
    }

    /// Reads what [`ShareStates::encode`] wrote.
    pub(crate) fn decode(b: &mut &[u8]) -> Result<ShareStates, String> {
        if b.remaining() < 4 {
            return Err("share states are truncated".into());
        }
        let mut states = BTreeMap::new();
        for _ in 0..b.get_u32_le() {
            match get_write(b).map_err(|e| format!("a share state does not read: {e}"))? {
                ShareRecord::Write { group, resource, partition, leader_epoch, settled } => {
                    if states.insert((group, resource, partition), Held { leader_epoch, settled }).is_some() {
                        return Err("a share state is named twice".into());
                    }
                }
                ShareRecord::Delete { .. } => unreachable!("get_write reads writes"),
            }
        }
        Ok(ShareStates { states })
    }
}

#[cfg(test)]
mod tests;
