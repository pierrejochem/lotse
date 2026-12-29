//! What Kafka's offsets topic has not been told yet (ADR 0169).
//!
//! The coordinator group keeps, for each tenant whose topic is being filled, the keys of the records that changed
//! since they were last written there. Only keys are kept: the value is read from the state when it is written, so a
//! key changed twice is written once, and a key with nothing behind it is written as a tombstone.

pub(crate) mod copy;

use std::collections::{BTreeMap, BTreeSet};

use bytes::{Buf, BufMut, Bytes, BytesMut};
use lotse_record::{InternalControl, internal_control_batch};

use crate::groups::{OffsetKey, get_offset_key, get_str, need, put_offset_key, put_str};
use crate::metadata::MetadataState;

/// Names the broker keeps for itself: a client creates nothing whose name starts with it.
pub(crate) const PREFIX: &str = "__consumer_offsets";

/// The offsets stream of `tenant`: stream names are unique across tenants (ADR 0039).
pub(crate) fn stream_name(tenant: &str) -> String {
    format!("{PREFIX}.{tenant}")
}

const VERSION: u8 = 1;
const ENABLE: u8 = 1;
const DISABLE: u8 = 2;
const COPIED: u8 = 3;

/// The key of one record of the offsets topic; strings are the coordinator's keys ([`crate::client::ids`]).
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) enum DirtyKey {
    /// A group's committed offset of a partition.
    Offset(OffsetKey),
    /// A classic group's metadata.
    Classic(String),
    /// A KIP-848 group's records.
    Consumer(String),
    /// One KIP-848 member's records: the group and the member.
    Member(String, String),
}

impl DirtyKey {
    /// The coordinator key of the group this is about.
    pub(crate) fn group(&self) -> &str {
        match self {
            DirtyKey::Offset((g, ..)) | DirtyKey::Classic(g) | DirtyKey::Consumer(g) | DirtyKey::Member(g, _) => g,
        }
    }
}

/// When a key last changed.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Dirty {
    /// The index of the record that changed it.
    pub(crate) seq: u64,
    /// That record's timestamp, in milliseconds since the Unix epoch.
    pub(crate) time_ms: i64,
}

/// See the module docs.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(crate) struct DirtyState {
    /// The tenants whose topic is being filled, and the incarnation it is filled for.
    pub(crate) tenants: BTreeMap<String, u64>,
    pub(crate) keys: BTreeMap<DirtyKey, Dirty>,
}

impl DirtyState {
    /// Whether changes under the coordinator key `group` are kept.
    pub(crate) fn wants(&self, group: &str) -> bool {
        let (tenant, incarnation, _) = crate::client::ids::parse(group);
        self.tenants.get(tenant) == Some(&incarnation)
    }

    pub(crate) fn mark(&mut self, key: DirtyKey, dirty: Dirty) {
        if self.wants(key.group()) {
            self.keys.insert(key, dirty);
        }
    }

    pub(crate) fn encode(&self, b: &mut BytesMut) {
        b.put_u32_le(self.tenants.len() as u32);
        for (tenant, incarnation) in &self.tenants {
            put_str(b, tenant);
            b.put_u64_le(*incarnation);
        }
        b.put_u32_le(self.keys.len() as u32);
        for (key, d) in &self.keys {
            match key {
                DirtyKey::Offset(k) => {
                    b.put_u8(1);
                    put_offset_key(b, k);
                }
                DirtyKey::Classic(g) => {
                    b.put_u8(2);
                    put_str(b, g);
                }
                DirtyKey::Consumer(g) => {
                    b.put_u8(3);
                    put_str(b, g);
                }
                DirtyKey::Member(g, m) => {
                    b.put_u8(4);
                    put_str(b, g);
                    put_str(b, m);
                }
            }
            b.put_u64_le(d.seq);
            b.put_i64_le(d.time_ms);
        }
    }

    pub(crate) fn decode(b: &mut &[u8]) -> Result<Self, String> {
        let mut s = DirtyState::default();
        need(b, 4)?;
        for _ in 0..b.get_u32_le() {
            let tenant = get_str(b)?;
            need(b, 8)?;
            s.tenants.insert(tenant, b.get_u64_le());
        }
        need(b, 4)?;
        for _ in 0..b.get_u32_le() {
            need(b, 1)?;
            let key = match b.get_u8() {
                1 => DirtyKey::Offset(get_offset_key(b)?),
                2 => DirtyKey::Classic(get_str(b)?),
                3 => DirtyKey::Consumer(get_str(b)?),
                4 => DirtyKey::Member(get_str(b)?, get_str(b)?),
                _ => return Err("coordinator state has an unknown kind of dirty key".into()),
            };
            need(b, 16)?;
            s.keys.insert(key, Dirty { seq: b.get_u64_le(), time_ms: b.get_i64_le() });
        }
        Ok(s)
    }
}

/// A record of the coordinator group about the offsets topic, written only from cluster version 0.5.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum OffsetsRecord {
    /// The tenant's topic exists: keep its changes, and queue all there is.
    Enable { tenant: String, incarnation: u64 },
    /// The tenant or its topic is gone.
    Disable { tenant: String },
    /// Every key of the tenant that changed at or before `through` has been written. Each tenant's topic is filled
    /// on its own, so that one that takes no data holds no other back.
    Copied { tenant: String, through: u64 },
}

/// The batch that carries `record`.
pub(crate) fn offsets_topic_record(record: &OffsetsRecord) -> Bytes {
    let mut b = BytesMut::new();
    b.put_u8(VERSION);
    match record {
        OffsetsRecord::Enable { tenant, incarnation } => {
            b.put_u8(ENABLE);
            put_str(&mut b, tenant);
            b.put_u64_le(*incarnation);
        }
        OffsetsRecord::Disable { tenant } => {
            b.put_u8(DISABLE);
            put_str(&mut b, tenant);
        }
        OffsetsRecord::Copied { tenant, through } => {
            b.put_u8(COPIED);
            put_str(&mut b, tenant);
            b.put_u64_le(*through);
        }
    }
    internal_control_batch(InternalControl::OffsetsTopic, &b).expect("one record")
}

/// Reads what [`offsets_topic_record`] carried.
pub(crate) fn parse_offsets_topic_record(mut b: &[u8]) -> Result<OffsetsRecord, String> {
    need(&b, 2)?;
    if b.get_u8() != VERSION {
        return Err("offsets topic record has an unknown version".into());
    }
    let record = match b.get_u8() {
        ENABLE => {
            let tenant = get_str(&mut b)?;
            need(&b, 8)?;
            OffsetsRecord::Enable { tenant, incarnation: b.get_u64_le() }
        }
        DISABLE => OffsetsRecord::Disable { tenant: get_str(&mut b)? },
        COPIED => {
            let tenant = get_str(&mut b)?;
            need(&b, 8)?;
            OffsetsRecord::Copied { tenant, through: b.get_u64_le() }
        }
        _ => return Err("offsets topic record has an unknown kind".into()),
    };
    if !b.is_empty() {
        return Err("offsets topic record has trailing bytes".into());
    }
    Ok(record)
}

/// The tenants that have an offsets stream in `metadata`.
pub(crate) fn tenants_with_stream(metadata: &MetadataState) -> BTreeSet<&str> {
    metadata.offsets_streams.iter().filter_map(|id| metadata.streams.get(id)).map(|s| s.tenant.as_str()).collect()
}

/// What the coordinator group is told about which tenants have a topic to fill, from `metadata` applied through
/// `applied`.
pub(crate) fn switches(dirty: &DirtyState, metadata: &MetadataState, applied: u64) -> Vec<OffsetsRecord> {
    let with_stream = tenants_with_stream(metadata);
    let mut records = Vec::new();
    for tenant in &with_stream {
        let now = metadata.incarnations.get(*tenant).copied().unwrap_or(0);
        if dirty.tenants.get(*tenant).is_none_or(|held| *held < now) {
            records.push(OffsetsRecord::Enable { tenant: tenant.to_string(), incarnation: now });
        }
    }
    for (tenant, held) in &dirty.tenants {
        // Only a tenant the view saw deleted: one without its stream may only be a view behind. A view that has not
        // applied the tenant's creation knows nothing of its end.
        if metadata.deleted_tenants.contains(tenant) && applied >= *held {
            records.push(OffsetsRecord::Disable { tenant: tenant.clone() });
        }
    }
    records
}

/// Where one tenant's writer of one term is.
#[derive(Debug, Default)]
pub(crate) struct WriterState {
    /// A job of the writer is under way.
    pub(crate) in_flight: bool,
    /// The producer has its id: the writer of an earlier term is fenced.
    pub(crate) started: bool,
    /// The coordinator group was asked for a record since.
    confirmed: bool,
    /// The writer of a later term, or of a node no longer leading, took the producer's place.
    pub(crate) fenced: bool,
    /// The round that was written, not yet recorded.
    pub(crate) written: Option<u64>,
    /// When what did not get through is tried again.
    pub(crate) not_before: Option<lotse_rt::Instant>,
}

/// What the writer does next.
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum Step {
    /// Get the producer's id.
    Start,
    /// Have the group take a record of this term. A node deposed meanwhile may have taken the id after its successor
    /// did, and would fence that one and write what is old: nothing is written until this has applied.
    Confirm,
    /// Tell the group that everything through this is written.
    Record(u64),
    /// Write the next round, if there is one.
    Write,
}

impl WriterState {
    /// The next step at `now`, `None` while there is nothing to do. `Start` and `Write` begin a job: the writer is
    /// in flight until the caller says otherwise.
    pub(crate) fn next(&mut self, now: lotse_rt::Instant) -> Option<Step> {
        if self.in_flight || self.not_before.is_some_and(|t| now < t) {
            return None;
        }
        if !self.started {
            self.in_flight = true;
            return Some(Step::Start);
        }
        if !self.confirmed {
            self.confirmed = true;
            return Some(Step::Confirm);
        }
        if let Some(through) = self.written.take() {
            return Some(Step::Record(through));
        }
        self.in_flight = true;
        Some(Step::Write)
    }
}

#[cfg(test)]
mod tests;
