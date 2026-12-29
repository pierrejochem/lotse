//! The records of Kafka's `__consumer_offsets` topic, as Kafka 4.4.0's group coordinator writes them.
//!
//! A key starts with its record type as an `int16`, a value with its schema version. A key without a value is the
//! tombstone that removes the record.

use bytes::{Bytes, BytesMut};

use crate::wire;

/// The record type of a committed offset's key.
const OFFSET_COMMIT_KEY: i16 = 1;
/// The newest version of `OffsetCommitValue` that names its topic by name alone, the one Kafka writes for that.
const OFFSET_COMMIT_VALUE: i16 = 3;
/// The record type of a classic group's key.
const GROUP_METADATA_KEY: i16 = 2;
/// The newest version of `GroupMetadataValue` that is not flexible.
const GROUP_METADATA_VALUE: i16 = 3;
/// The record types of a KIP-848 group's keys.
const CONSUMER_GROUP_KEY: i16 = 3;
const MEMBER_KEY: i16 = 5;
const TARGET_KEY: i16 = 6;
const TARGET_MEMBER_KEY: i16 = 7;
const CURRENT_ASSIGNMENT_KEY: i16 = 8;

/// The partition of the topic that holds a group's records: Kafka's `Utils.abs(groupId.hashCode()) % partitions`.
///
/// `partitions` must not be 0.
pub fn partition_of(group_id: &str, partitions: u32) -> u32 {
    let hash = group_id.encode_utf16().fold(0i32, |h, c| h.wrapping_mul(31).wrapping_add(i32::from(c)));
    // Kafka's `abs` gives 0 for the one value that has no positive counterpart.
    hash.checked_abs().map_or(0, i32::unsigned_abs) % partitions
}

/// What `OffsetCommitValue` holds.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct OffsetValue<'a> {
    /// The offset committed.
    pub offset: i64,
    /// The leader epoch of the last record consumed, −1 when the client named none.
    pub leader_epoch: i32,
    /// What the client stored with the offset.
    pub metadata: &'a str,
    /// When the offset was committed, in milliseconds since the Unix epoch.
    pub commit_ms: i64,
}

/// The record of a group's committed offset for a partition; `None` is its removal.
pub fn offset_commit(
    group: &str,
    topic: &str,
    partition: i32,
    value: Option<OffsetValue<'_>>,
) -> (Bytes, Option<Bytes>) {
    let mut key = BytesMut::new();
    wire::put_i16(&mut key, OFFSET_COMMIT_KEY);
    wire::put_string(&mut key, group);
    wire::put_string(&mut key, topic);
    wire::put_i32(&mut key, partition);
    let value = value.map(|v| {
        let mut out = BytesMut::new();
        wire::put_i16(&mut out, OFFSET_COMMIT_VALUE);
        wire::put_i64(&mut out, v.offset);
        wire::put_i32(&mut out, v.leader_epoch);
        wire::put_string(&mut out, v.metadata);
        wire::put_i64(&mut out, v.commit_ms);
        out.freeze()
    });
    (key.freeze(), value)
}

/// One member in a classic group's record.
#[derive(Clone, Copy, Debug)]
pub struct ClassicGroupMember<'a> {
    /// The member's id.
    pub member_id: &'a str,
    /// Its static instance id, if it has one.
    pub instance_id: Option<&'a str>,
    /// The client id it names.
    pub client_id: &'a str,
    /// Its address as the broker saw it.
    pub client_host: &'a str,
    /// How long a rebalance waits for it, in milliseconds.
    pub rebalance_timeout_ms: i32,
    /// How long it may stay silent, in milliseconds.
    pub session_timeout_ms: i32,
    /// What it subscribed with.
    pub subscription: &'a [u8],
    /// What the leader assigned to it.
    pub assignment: &'a [u8],
}

/// A classic group's stable generation.
#[derive(Clone, Debug)]
pub struct ClassicGroupValue<'a> {
    /// The protocol type, `consumer` for consumers.
    pub protocol_type: &'a str,
    /// The generation id.
    pub generation: i32,
    /// The protocol chosen.
    pub protocol: Option<&'a str>,
    /// The leading member's id.
    pub leader: Option<&'a str>,
    /// When the group reached this state, in milliseconds since the Unix epoch.
    pub state_ms: i64,
    /// Its members.
    pub members: Vec<ClassicGroupMember<'a>>,
}

/// What a KIP-848 member says about itself.
#[derive(Clone, Debug)]
pub struct MemberValue<'a> {
    /// Its static instance id, if it has one.
    pub instance_id: Option<&'a str>,
    /// The rack it names.
    pub rack_id: Option<&'a str>,
    /// The client id it names.
    pub client_id: &'a str,
    /// Its address as the broker saw it.
    pub client_host: &'a str,
    /// The topics it subscribes to by name.
    pub topic_names: Vec<&'a str>,
    /// The pattern it subscribes by.
    pub regex: Option<&'a str>,
    /// How long a rebalance waits for it, in milliseconds.
    pub rebalance_timeout_ms: i32,
    /// The assignor it asks for.
    pub server_assignor: Option<&'a str>,
}

/// A topic id and the partitions of that topic.
pub type TopicPartitions = ([u8; 16], Vec<i32>);

/// Where a KIP-848 member is.
#[derive(Clone, Copy, Debug)]
pub struct CurrentAssignment<'a> {
    /// The member's epoch.
    pub epoch: i32,
    /// The epoch before it, −1 when the broker does not keep it.
    pub previous_epoch: i32,
    /// Kafka's `MemberState`: 0 stable, 1 partitions still to be revoked.
    pub state: i8,
    /// What it may read.
    pub assigned: &'a [TopicPartitions],
    /// What it was asked to give up.
    pub revoking: &'a [TopicPartitions],
}

fn key_of(kind: i16, group: &str, member: Option<&str>) -> Bytes {
    let mut key = BytesMut::new();
    wire::put_i16(&mut key, kind);
    wire::put_string(&mut key, group);
    if let Some(member) = member {
        wire::put_string(&mut key, member);
    }
    key.freeze()
}

/// A value of the given schema version with what `body` writes.
fn value_of(version: i16, body: impl FnOnce(&mut BytesMut)) -> Bytes {
    let mut out = BytesMut::new();
    wire::put_i16(&mut out, version);
    body(&mut out);
    out.freeze()
}

/// The end of a flexible structure without tagged fields.
fn no_tags(out: &mut BytesMut) {
    wire::put_uvarint(out, 0);
}

fn put_partitions(out: &mut BytesMut, topics: &[TopicPartitions]) {
    wire::put_array_len(out, Some(topics.len()), true);
    for (id, partitions) in topics {
        wire::put_uuid(out, id);
        wire::put_array_len(out, Some(partitions.len()), true);
        for p in partitions {
            wire::put_i32(out, *p);
        }
        no_tags(out);
    }
}

/// The record of a classic group; `None` is its removal.
pub fn group_metadata(group: &str, value: Option<ClassicGroupValue<'_>>) -> (Bytes, Option<Bytes>) {
    let value = value.map(|v| {
        value_of(GROUP_METADATA_VALUE, |out| {
            wire::put_string(out, v.protocol_type);
            wire::put_i32(out, v.generation);
            wire::put_nullable_string(out, v.protocol);
            wire::put_nullable_string(out, v.leader);
            wire::put_i64(out, v.state_ms);
            wire::put_array_len(out, Some(v.members.len()), false);
            for m in &v.members {
                wire::put_string(out, m.member_id);
                wire::put_nullable_string(out, m.instance_id);
                wire::put_string(out, m.client_id);
                wire::put_string(out, m.client_host);
                wire::put_i32(out, m.rebalance_timeout_ms);
                wire::put_i32(out, m.session_timeout_ms);
                wire::put_bytes(out, m.subscription);
                wire::put_bytes(out, m.assignment);
            }
        })
    });
    (key_of(GROUP_METADATA_KEY, group, None), value)
}

/// The record of a KIP-848 group's epoch.
pub fn consumer_group_metadata(group: &str, epoch: Option<i32>) -> (Bytes, Option<Bytes>) {
    let value = epoch.map(|epoch| {
        value_of(0, |out| {
            wire::put_i32(out, epoch);
            no_tags(out);
        })
    });
    (key_of(CONSUMER_GROUP_KEY, group, None), value)
}

/// The record of a KIP-848 member.
pub fn member_metadata(group: &str, member: &str, value: Option<MemberValue<'_>>) -> (Bytes, Option<Bytes>) {
    let value = value.map(|v| {
        value_of(0, |out| {
            wire::put_compact_nullable_string(out, v.instance_id);
            wire::put_compact_nullable_string(out, v.rack_id);
            wire::put_compact_string(out, v.client_id);
            wire::put_compact_string(out, v.client_host);
            wire::put_array_len(out, Some(v.topic_names.len()), true);
            for name in &v.topic_names {
                wire::put_compact_string(out, name);
            }
            wire::put_compact_nullable_string(out, v.regex);
            wire::put_i32(out, v.rebalance_timeout_ms);
            wire::put_compact_nullable_string(out, v.server_assignor);
            no_tags(out);
        })
    });
    (key_of(MEMBER_KEY, group, Some(member)), value)
}

/// The record of a KIP-848 group's assignment epoch: the epoch and when the assignment was made.
pub fn target_assignment_metadata(group: &str, value: Option<(i32, i64)>) -> (Bytes, Option<Bytes>) {
    let value = value.map(|(epoch, at_ms)| {
        value_of(0, |out| {
            wire::put_i32(out, epoch);
            // One tagged field, number 0, of 8 bytes.
            wire::put_uvarint(out, 1);
            wire::put_uvarint(out, 0);
            wire::put_uvarint(out, 8);
            wire::put_i64(out, at_ms);
        })
    });
    (key_of(TARGET_KEY, group, None), value)
}

/// The record of what the assignor wants a KIP-848 member to hold.
pub fn target_assignment_member(
    group: &str,
    member: &str,
    topics: Option<&[TopicPartitions]>,
) -> (Bytes, Option<Bytes>) {
    let value = topics.map(|topics| {
        value_of(0, |out| {
            put_partitions(out, topics);
            no_tags(out);
        })
    });
    (key_of(TARGET_MEMBER_KEY, group, Some(member)), value)
}

/// The record of where a KIP-848 member is.
pub fn current_assignment(group: &str, member: &str, value: Option<CurrentAssignment<'_>>) -> (Bytes, Option<Bytes>) {
    let value = value.map(|v| {
        value_of(0, |out| {
            wire::put_i32(out, v.epoch);
            wire::put_i32(out, v.previous_epoch);
            wire::put_i8(out, v.state);
            put_partitions(out, v.assigned);
            put_partitions(out, v.revoking);
            no_tags(out);
        })
    });
    (key_of(CURRENT_ASSIGNMENT_KEY, group, Some(member)), value)
}

#[cfg(test)]
mod tests;
