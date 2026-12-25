//! The settled share states the coordinator group keeps: one per share
//! group (as the coordinator keys it), stream and partition, each with the
//! leader epoch of the write that set it.
//!
//! Applying a record is a pure function of the state and the record, so
//! every replica holds the same states: a write whose leader epoch or state
//! epoch is lower than the one held, or that is no later than it at the same
//! ones ([`supersedes`]), is ignored, on every
//! replica alike, and the coordinator's leader answers the writer
//! `FENCED_STATE_EPOCH` from the state after the record applied.
//!
//! A deleted state leaves nothing behind but the floor: one state epoch for
//! all of them, above that of every state deleted so far. A state that is
//! not held is written only at the floor or above, and a new one starts
//! there. So whoever still holds a deleted state in memory (a partition's
//! leader that has not heard of the deletion) is fenced, both while the
//! state is gone and after another took its place, without a tombstone per
//! state.

use std::collections::{BTreeMap, BTreeSet};

use bytes::{Buf, BufMut, BytesMut};

use super::Settled;
use super::record::{ShareRecord, get_write, put_write, supersedes};
use super::{BatchState, StateBatch};

/// One partition's state and the leader epoch it was written with.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Held {
    /// The data partition's leader epoch of the write that set it.
    pub(crate) leader_epoch: i32,
    /// The settled state.
    pub(crate) settled: Settled,
}

impl Held {
    /// How many offsets at or above the start offset are done with
    /// (acknowledged or archived): Kafka's `deliveryCompleteCount`. `None`
    /// while the start offset is not resolved.
    pub(crate) fn delivery_complete(&self) -> Option<i64> {
        let start = self.settled.start_offset;
        let done = |b: &&StateBatch| matches!(b.state, BatchState::Acknowledged | BatchState::Archived);
        (start >= 0).then(|| self.settled.batches.iter().filter(done).map(|b| b.last - b.first.max(start) + 1).sum())
    }
}

/// See the module docs.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(crate) struct ShareStates {
    /// By group, then stream and partition: a lookup by a borrowed group key
    /// allocates nothing. No group is held without a state.
    states: BTreeMap<String, BTreeMap<(u64, u32), Held>>,
    /// Above the state epoch of every state deleted so far; see the module
    /// docs.
    floor: i32,
}

impl ShareStates {
    /// The state of group `key` on `partition` of `resource`.
    pub(crate) fn get(&self, key: &str, resource: u64, partition: u32) -> Option<&Held> {
        self.states.get(key)?.get(&(resource, partition))
    }

    /// Whether any state of group `key` is held: its id then stays a share
    /// group's.
    pub(crate) fn holds(&self, key: &str) -> bool {
        self.states.contains_key(key)
    }

    /// Whether there is nothing to keep in a snapshot: no state is held and
    /// none was ever deleted.
    pub(crate) fn is_empty(&self) -> bool {
        self.states.is_empty() && self.floor == 0
    }

    /// The state epoch a state that is not held starts with.
    pub(crate) fn floor(&self) -> i32 {
        self.floor
    }

    /// The states of group `key`: stream, partition and state.
    pub(crate) fn of_group(&self, key: &str) -> impl Iterator<Item = ((u64, u32), &Held)> {
        self.states.get(key).into_iter().flatten().map(|(tp, held)| (*tp, held))
    }

    /// The streams some state is held of.
    pub(crate) fn resources(&self) -> BTreeSet<u64> {
        self.states.values().flat_map(|held| held.keys().map(|(r, _)| *r)).collect()
    }

    /// Whether a write of `settled` by a leader of `leader_epoch` changes
    /// nothing: it does not supersede the state held, or the state it was
    /// made from was deleted.
    pub(crate) fn fences(
        &self,
        key: &str,
        resource: u64,
        partition: u32,
        leader_epoch: i32,
        settled: &Settled,
    ) -> bool {
        match self.get(key, resource, partition) {
            Some(held) => !supersedes(held.leader_epoch, &held.settled, leader_epoch, settled),
            None => settled.state_epoch < self.floor,
        }
    }

    /// Where group `key` starts a partition of `resource` it holds no state
    /// of, as Kafka's group coordinator initialises it: −1, which leaves it
    /// to `share.auto.offset.reset`, while the group holds none of the
    /// resource, and else offset 0. The partition was then added since the
    /// group came to the resource, and what was produced to it before its
    /// first fetch is not to be skipped.
    pub(crate) fn first_start(&self, key: &str, resource: u64) -> i64 {
        let of = |held: &BTreeMap<(u64, u32), Held>| held.range((resource, 0)..=(resource, u32::MAX)).next().is_some();
        if self.states.get(key).is_some_and(of) { 0 } else { -1 }
    }

    /// The groups that hold a state, once per state.
    pub(crate) fn keys(&self) -> impl Iterator<Item = &str> {
        self.states.iter().flat_map(|(g, held)| held.keys().map(move |_| g.as_str()))
    }

    /// Whether a state at these epochs was altered, deleted or claimed by a
    /// newer leader since it was read. Epochs only rise, so what an older
    /// state says stays true: a replica that is behind may miss it, but
    /// never says so of a state that is current.
    pub(crate) fn outdates(
        &self,
        key: &str,
        resource: u64,
        partition: u32,
        leader_epoch: i32,
        state_epoch: i32,
    ) -> bool {
        let at = Settled { start_offset: -1, state_epoch, write: u64::MAX, batches: Vec::new() };
        self.fences(key, resource, partition, leader_epoch, &at)
    }

    /// Applies a record: a write replaces what is held unless it is fenced
    /// ([`ShareStates::fences`]), and is ignored if it is; an alter sets
    /// start offsets, whatever is held; an init adds what is missing of a
    /// stream; a claim raises the leader epoch of whatever is held; a delete
    /// drops what it names.
    pub(crate) fn apply(&mut self, record: ShareRecord) {
        match record {
            ShareRecord::Write { group, resource, partition, leader_epoch, settled } => {
                if self.fences(&group, resource, partition, leader_epoch, &settled) {
                    return;
                }
                self.states.entry(group).or_default().insert((resource, partition), Held { leader_epoch, settled });
            }
            ShareRecord::Delete { group, resource: None } => self.drop_group(&group),
            ShareRecord::Delete { group, resource: Some(r) } => {
                if let Some(mut held) = self.states.remove(&group) {
                    held.retain(|(res, _), h| *res != r || !self.raise(h));
                    if !held.is_empty() {
                        self.states.insert(group, held);
                    }
                }
            }
            ShareRecord::Alter { group, starts } => {
                let floor = self.floor;
                let states = self.states.entry(group.clone()).or_default();
                for (resource, partition, start_offset) in starts {
                    // Above the epoch held, so a leader that still holds the state as it was is fenced; decided
                    // here and not where the record is made, so nothing that applies between can make it stale.
                    // The leader epoch starts over, as Kafka's share coordinator initialises a state.
                    let state_epoch = states
                        .get(&(resource, partition))
                        .map_or(floor, |held| held.settled.state_epoch.saturating_add(1));
                    let settled = Settled { start_offset, state_epoch, write: 0, batches: Vec::new() };
                    states.insert((resource, partition), Held { leader_epoch: 0, settled });
                }
                if states.is_empty() {
                    self.states.remove(&group);
                }
            }
            ShareRecord::Init { group, resource, partitions } => {
                let start_offset = self.first_start(&group, resource);
                let state_epoch = self.floor;
                let states = self.states.entry(group.clone()).or_default();
                for partition in 0..partitions {
                    // The leader epoch starts at 0, as for an alter: any leader's claim takes the state.
                    let settled = Settled { start_offset, state_epoch, write: 0, batches: Vec::new() };
                    states.entry((resource, partition)).or_insert(Held { leader_epoch: 0, settled });
                }
                if states.is_empty() {
                    self.states.remove(&group);
                }
            }
            ShareRecord::Claim { group, resource, partition, leader_epoch, state_epoch } => {
                let start_offset = self.first_start(&group, resource);
                let held = self.states.get_mut(&group).and_then(|held| held.get_mut(&(resource, partition)));
                if let Some(held) = held {
                    // Decided here, as for an alter: what applied since the claim was made stands.
                    held.leader_epoch = held.leader_epoch.max(leader_epoch);
                } else if state_epoch >= self.floor {
                    let settled = Settled { start_offset, state_epoch: self.floor, write: 0, batches: Vec::new() };
                    self.states.entry(group).or_default().insert((resource, partition), Held { leader_epoch, settled });
                }
            }
            ShareRecord::Gone { resources } => resources.into_iter().for_each(|r| self.drop_resource(r)),
        }
    }

    /// Raises the floor above `held`, which is deleted. Always true, for a
    /// `retain` that drops it.
    fn raise(&mut self, held: &Held) -> bool {
        self.floor = self.floor.max(held.settled.state_epoch.saturating_add(1));
        true
    }

    /// Drops every state of group `key`: the group was deleted, or its
    /// tenant incarnation is gone (ADR 0069).
    pub(crate) fn drop_group(&mut self, key: &str) {
        for held in self.states.remove(key).unwrap_or_default().values() {
            self.raise(held);
        }
    }

    /// Drops every group's states on `resource`: the stream was deleted.
    pub(crate) fn drop_resource(&mut self, resource: u64) {
        let mut states = std::mem::take(&mut self.states);
        states.retain(|_, held| {
            held.retain(|(r, _), h| *r != resource || !self.raise(h));
            !held.is_empty()
        });
        self.states = states;
    }

    /// Appends the states for a snapshot: a `u32` count, then each in the
    /// form of a write record's body, in order of group, stream and
    /// partition, then the floor as an `i32`.
    pub(crate) fn encode(&self, b: &mut BytesMut) {
        let count: usize = self.states.values().map(BTreeMap::len).sum();
        b.put_u32_le(count as u32);
        for (group, held) in &self.states {
            for ((resource, partition), held) in held {
                // Only what a record applied is held, and every record
                // applied was written by `put_write`, so it writes again.
                put_write(b, group, (*resource, *partition), held.leader_epoch, &held.settled)
                    .expect("a state held was written by a record");
            }
        }
        b.put_i32_le(self.floor);
    }

    /// Reads what [`ShareStates::encode`] wrote.
    pub(crate) fn decode(b: &mut &[u8]) -> Result<ShareStates, String> {
        if b.remaining() < 4 {
            return Err("share states are truncated".into());
        }
        let mut states: BTreeMap<String, BTreeMap<(u64, u32), Held>> = BTreeMap::new();
        for _ in 0..b.get_u32_le() {
            match get_write(b).map_err(|e| format!("a share state does not read: {e}"))? {
                ShareRecord::Write { group, resource, partition, leader_epoch, settled } => {
                    let held = states.entry(group).or_default();
                    if held.insert((resource, partition), Held { leader_epoch, settled }).is_some() {
                        return Err("a share state is named twice".into());
                    }
                }
                _ => unreachable!("get_write reads writes"),
            }
        }
        if b.remaining() < 4 {
            return Err("share states are truncated".into());
        }
        let floor = b.get_i32_le();
        if floor < 0 {
            return Err("the share states' floor is negative".into());
        }
        Ok(ShareStates { states, floor })
    }
}

#[cfg(test)]
mod tests;
