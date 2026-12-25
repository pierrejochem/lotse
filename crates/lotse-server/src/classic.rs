//! Classic Kafka consumer groups (ADR 0154), kept in the coordinator group
//! next to native and KIP-848 groups.
//!
//! A classic group's rebalance runs on the coordinator's leader: joins and
//! syncs wait in memory there. Only a completed generation is persisted, as
//! one `ClassicGroup` record (an internal control batch of type 11, written
//! from cluster version 0.5) holding the whole stable group, so a
//! coordinator failover keeps the stable generation and its members, and
//! loses only a rebalance in progress, as Kafka does. The record replaces
//! the group's entry; a record with no members and generation −1 deletes
//! it, while an empty group with any other generation stays, as Kafka keeps
//! an empty group's generation.
//!
//! Strings are written as the group records write them (`u16` lengths);
//! member metadata and assignments are opaque bytes with `u32` lengths,
//! since a client may send up to Kafka's request limits.

use std::collections::BTreeMap;

use bytes::{Buf, BufMut, Bytes, BytesMut};

use crate::groups::{GroupKind, GroupsState, Unwritten, get_opt, get_str, need, put_opt, put_str};

pub(crate) mod group;

/// The record's version.
const VERSION: u8 = 1;

/// One member of a classic group's stable generation.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(crate) struct ClassicMember {
    /// Its static instance id (KIP-345), if it has one.
    pub(crate) instance_id: Option<String>,
    pub(crate) client_id: String,
    /// The member's address as the coordinator saw it.
    pub(crate) client_host: String,
    pub(crate) session_timeout_ms: u32,
    pub(crate) rebalance_timeout_ms: u32,
    /// The protocols it supports, in its order of preference, each with its
    /// opaque metadata.
    pub(crate) protocols: Vec<(String, Bytes)>,
    /// What the leader assigned it, opaque to the coordinator.
    pub(crate) assignment: Bytes,
}

/// A classic group at its last stable generation.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(crate) struct ClassicStable {
    /// `consumer` for Kafka consumers; any other client's name otherwise.
    pub(crate) protocol_type: String,
    /// The protocol the generation chose; `None` while empty.
    pub(crate) protocol: Option<String>,
    pub(crate) generation: i32,
    pub(crate) leader: Option<String>,
    /// Empty for an empty group, whose generation is kept.
    pub(crate) members: BTreeMap<String, ClassicMember>,
}

fn put_bytes(b: &mut BytesMut, v: &[u8]) {
    b.put_u32_le(v.len() as u32);
    b.put_slice(v);
}

fn get_bytes(b: &mut &[u8]) -> Result<Bytes, String> {
    need(b, 4)?;
    let n = b.get_u32_le() as usize;
    need(b, n)?;
    let v = Bytes::copy_from_slice(&b[..n]);
    b.advance(n);
    Ok(v)
}

/// Writes group `id` at `g`: the record's body, and a classic group in a
/// coordinator snapshot.
pub(crate) fn put_classic(b: &mut BytesMut, id: &str, g: &ClassicStable) {
    put_str(b, id);
    put_str(b, &g.protocol_type);
    put_opt(b, &g.protocol);
    b.put_i32_le(g.generation);
    put_opt(b, &g.leader);
    b.put_u32_le(g.members.len() as u32);
    for (mid, m) in &g.members {
        put_str(b, mid);
        put_opt(b, &m.instance_id);
        put_str(b, &m.client_id);
        put_str(b, &m.client_host);
        b.put_u32_le(m.session_timeout_ms);
        b.put_u32_le(m.rebalance_timeout_ms);
        b.put_u32_le(m.protocols.len() as u32);
        for (name, metadata) in &m.protocols {
            put_str(b, name);
            put_bytes(b, metadata);
        }
        put_bytes(b, &m.assignment);
    }
}

/// Reads what [`put_classic`] wrote.
pub(crate) fn get_classic(b: &mut &[u8]) -> Result<(String, ClassicStable), String> {
    let id = get_str(b)?;
    let protocol_type = get_str(b)?;
    let protocol = get_opt(b)?;
    need(b, 4)?;
    let generation = b.get_i32_le();
    let leader = get_opt(b)?;
    need(b, 4)?;
    let mut members = BTreeMap::new();
    for _ in 0..b.get_u32_le() {
        let mid = get_str(b)?;
        let instance_id = get_opt(b)?;
        let (client_id, client_host) = (get_str(b)?, get_str(b)?);
        need(b, 12)?;
        let (session_timeout_ms, rebalance_timeout_ms) = (b.get_u32_le(), b.get_u32_le());
        let mut protocols = Vec::new();
        for _ in 0..b.get_u32_le() {
            protocols.push((get_str(b)?, get_bytes(b)?));
        }
        let assignment = get_bytes(b)?;
        let m = ClassicMember {
            instance_id,
            client_id,
            client_host,
            session_timeout_ms,
            rebalance_timeout_ms,
            protocols,
            assignment,
        };
        members.insert(mid, m);
    }
    Ok((id, ClassicStable { protocol_type, protocol, generation, leader, members }))
}

/// The record that sets classic group `id` to `g`: [`Unwritten::BeforeKafka`] unless `writes_kafka`, while the
/// cluster version in force is below 0.5, which introduced the record (ADR 0154), and [`Unwritten::TooLarge`]
/// when it would be longer than a batch may be: members' metadata and assignments are the clients' and as long as
/// they make them, and a client's request must never stop the node.
pub(crate) fn classic_record(id: &str, g: &ClassicStable, writes_kafka: bool) -> Result<Bytes, Unwritten> {
    if !writes_kafka {
        return Err(Unwritten::BeforeKafka);
    }
    let mut b = BytesMut::new();
    b.put_u8(VERSION);
    put_classic(&mut b, id, g);
    lotse_record::internal_control_batch(lotse_record::InternalControl::ClassicGroup, &b)
        .map_err(|_| Unwritten::TooLarge)
}

/// Whether classic group `id` at `g` fits one record: what a join or the leader's sync is checked against before
/// the group takes it, so that a change that could not be written is refused and the group stays as it was.
pub(crate) fn classic_fits(id: &str, g: &ClassicStable) -> bool {
    classic_record(id, g, true).is_ok()
}

impl GroupsState {
    /// Applies a `ClassicGroup` record.
    /// Returns the id of the group it was for. An empty share group gives
    /// its id up to a classic group with members, but not while it holds
    /// share states (`holds`) or has members: the record then changes
    /// nothing, whatever it was made from.
    pub(crate) fn apply_classic(&mut self, mut b: &[u8], holds: impl Fn(&str) -> bool) -> Result<String, String> {
        if b.remaining() < 1 || b.get_u8() != VERSION {
            return Err("classic group record has an unknown version".into());
        }
        let (id, g) = get_classic(&mut b)?;
        if b.has_remaining() {
            return Err("classic group record has trailing bytes".into());
        }
        if g.members.is_empty() && g.generation == -1 {
            self.classic.remove(&id);
        } else {
            let share = self.groups.get(&id).filter(|g| g.kind == GroupKind::Share);
            if !g.members.is_empty() && (share.is_some_and(|s| !s.members.is_empty()) || holds(&id)) {
                return Ok(id);
            }
            if !g.members.is_empty() && share.is_some() {
                self.groups.remove(&id);
            }
            self.classic.insert(id.clone(), g);
        }
        Ok(id)
    }
}

#[cfg(test)]
mod tests;
