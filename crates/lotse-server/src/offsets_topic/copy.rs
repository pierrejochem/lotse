//! What goes into a tenant's offsets topic next (ADR 0169): free of I/O. The node writes it and then tells the
//! coordinator group, which forgets those keys.

use std::collections::BTreeMap;

use bytes::Bytes;
use lotse_kafka::offsets_topic::{
    ClassicGroupMember, ClassicGroupValue, CurrentAssignment, MemberValue, OffsetValue, TopicPartitions,
    consumer_group_metadata, current_assignment, group_metadata, member_metadata, offset_commit, partition_of,
    target_assignment_member, target_assignment_metadata,
};
use lotse_record::{BatchBuilder, BatchOptions, HEADER_LEN};

use crate::access::Access;
use crate::groups::{GroupKind, GroupMeta, GroupsState, MemberMeta, OffsetKey, Tp};
use crate::metadata::{Deleted, MetadataState};
use crate::offsets_topic::{Dirty, DirtyKey, DirtyState, PREFIX};

/// How many keys are written before the coordinator group is told. Keys that changed with one record go together,
/// so there may be more.
const AT_A_TIME: usize = 256;
/// What a record takes beside its key and value, at most.
const RECORD_OVERHEAD: usize = 32;

/// One round of a tenant's copy.
#[derive(Debug)]
pub(crate) struct Round {
    /// Every key of the tenant that changed at or before this is in the batches, or is left out for good.
    pub(crate) through: u64,
    /// The offsets stream: its name, resource id and the batches for its partitions.
    pub(crate) stream: String,
    pub(crate) resource_id: u64,
    pub(crate) batches: Vec<(u32, Bytes)>,
}

/// The next round for `tenant`, with batches of at most `limit` bytes; `None` when nothing is to be told or its
/// stream is not there.
pub(crate) fn round(
    dirty: &DirtyState,
    groups: &GroupsState,
    metadata: &MetadataState,
    access: &Access,
    deleted: &Deleted,
    tenant: &str,
    limit: usize,
) -> Option<Round> {
    let stream =
        metadata.offsets_streams.iter().filter_map(|id| metadata.streams.get(id)).find(|s| s.tenant == tenant)?;
    let partitions = stream.partitions.len() as u32;
    let mut keys: Vec<_> =
        dirty.keys.iter().filter(|(k, _)| crate::client::ids::parse(k.group()).0 == tenant).collect();
    // Within one change members come before their group, as Kafka writes and removes them.
    keys.sort_by_key(|(k, d)| (d.seq, matches!(k, DirtyKey::Classic(_) | DirtyKey::Consumer(_))));
    // A stream the view does not know yet has no name to write: the round ends before its offset.
    let behind = keys.iter().find(|(k, _)| {
        matches!(k, DirtyKey::Offset((_, id, _)) if !access.resources.contains_key(id) && !deleted.contains(id))
    });
    if let Some(stop) = behind.map(|(_, d)| d.seq) {
        keys.retain(|(_, d)| d.seq < stop);
    }
    let through = keys.get(AT_A_TIME - 1).or(keys.last())?.1.seq;

    let mut open: BTreeMap<u32, (BatchBuilder, usize)> = BTreeMap::new();
    let mut batches = Vec::new();
    for (key, d) in keys.into_iter().take_while(|(_, d)| d.seq <= through) {
        let group = crate::client::ids::parse(key.group()).2;
        if !fits([group]) {
            tracing::warn!(tenant, "a group id is too long for the offsets topic");
            continue;
        }
        let records = match key {
            DirtyKey::Offset(key) => offset_records(groups, metadata, access, group, key, d),
            DirtyKey::Classic(id) => classic_record(groups, id, group, d),
            DirtyKey::Consumer(id) => consumer_records(groups, id, group, d),
            DirtyKey::Member(id, member) if fits([member.as_str()]) => {
                member_records(groups, access, id, group, member)
            }
            DirtyKey::Member(..) => {
                tracing::warn!(tenant, group, "a member id is too long for the offsets topic");
                continue;
            }
        };
        let p = partition_of(group, partitions);
        for (k, v) in records {
            let size = k.len() + v.as_ref().map_or(0, |v| v.len()) + RECORD_OVERHEAD;
            if HEADER_LEN + size > limit {
                tracing::warn!(tenant, group, "a record is too long for one batch of the offsets topic");
                continue;
            }
            let (mut builder, mut bytes) =
                open.remove(&p).unwrap_or_else(|| (BatchBuilder::new(BatchOptions::default()), HEADER_LEN));
            if bytes + size > limit {
                batches.push((p, builder.finish_within(limit).expect("sized to fit")));
                (builder, bytes) = (BatchBuilder::new(BatchOptions::default()), HEADER_LEN);
            }
            builder.push(d.time_ms, Some(&k), v.as_deref(), &[]);
            bytes += size;
            open.insert(p, (builder, bytes));
        }
    }
    batches.extend(open.into_iter().map(|(p, (b, _))| (p, b.finish_within(limit).expect("sized to fit"))));
    Some(Round { through, stream: stream.name.clone(), resource_id: stream.resource_id, batches })
}

/// Kafka's keys and classic group records say a string's length in 16 bits.
fn fits<'a>(strings: impl IntoIterator<Item = &'a str>) -> bool {
    strings.into_iter().all(|s| s.len() <= i16::MAX as usize)
}

/// A record of the topic: its key, and its value unless it removes what was there.
type Record = (Bytes, Option<Bytes>);

fn offset_records(
    groups: &GroupsState,
    metadata: &MetadataState,
    access: &Access,
    group: &str,
    key: &OffsetKey,
    d: &Dirty,
) -> Vec<Record> {
    let (_, resource_id, partition) = key;
    // A stream deleted since has no name left to write a record for.
    let Some((name, _)) = access.resources.get(resource_id) else { return Vec::new() };
    let topic = if metadata.offsets_streams.contains(resource_id) { PREFIX } else { name.as_str() };
    let held = groups.offsets.get(key);
    let comment = held.and_then(|c| c.metadata.as_deref()).unwrap_or("");
    if !fits([topic, comment]) {
        tracing::warn!(group, topic, partition, "a committed offset is too long for the offsets topic");
        return Vec::new();
    }
    let value = held.map(|c| OffsetValue {
        offset: c.offset as i64,
        leader_epoch: if c.leader_term == 0 { -1 } else { i32::try_from(c.leader_term).unwrap_or(i32::MAX) },
        metadata: comment,
        commit_ms: d.time_ms,
    });
    vec![offset_commit(group, topic, *partition as i32, value)]
}

/// A duration in Kafka's signed milliseconds.
fn millis(ms: u32) -> i32 {
    i32::try_from(ms).unwrap_or(i32::MAX)
}

fn classic_record(groups: &GroupsState, id: &str, group: &str, d: &Dirty) -> Vec<Record> {
    let too_long = groups.classic.get(id).is_some_and(|c| {
        let head = [c.protocol.as_deref(), c.leader.as_deref()].into_iter().flatten();
        let members = c.members.iter().flat_map(|(id, m)| {
            [Some(id.as_str()), m.instance_id.as_deref(), Some(&m.client_id), Some(&m.client_host)]
        });
        !fits(head.chain(members.flatten()).chain([c.protocol_type.as_str()]))
    });
    if too_long {
        tracing::warn!(group, "a classic group holds a string too long for the offsets topic");
        return Vec::new();
    }
    let value = groups.classic.get(id).map(|c| ClassicGroupValue {
        protocol_type: &c.protocol_type,
        generation: c.generation,
        protocol: c.protocol.as_deref(),
        leader: c.leader.as_deref(),
        state_ms: d.time_ms,
        members: c
            .members
            .iter()
            .map(|(member_id, m)| ClassicGroupMember {
                member_id,
                instance_id: m.instance_id.as_deref(),
                client_id: &m.client_id,
                client_host: &m.client_host,
                rebalance_timeout_ms: millis(m.rebalance_timeout_ms),
                session_timeout_ms: millis(m.session_timeout_ms),
                // What the member sent for the protocol that was chosen.
                subscription: m
                    .protocols
                    .iter()
                    .find(|(name, _)| c.protocol.as_ref() == Some(name))
                    .map_or(&[][..], |(_, bytes)| bytes),
                assignment: &m.assignment,
            })
            .collect(),
    });
    vec![group_metadata(group, value)]
}

/// A KIP-848 group as the topic shows it: of that kind alone.
fn kafka_group<'a>(groups: &'a GroupsState, id: &str) -> Option<&'a GroupMeta> {
    groups.groups.get(id).filter(|g| g.kind == GroupKind::Kafka)
}

fn consumer_records(groups: &GroupsState, id: &str, group: &str, d: &Dirty) -> Vec<Record> {
    let held = kafka_group(groups, id);
    vec![
        target_assignment_metadata(group, held.map(|g| (g.epoch, d.time_ms))),
        consumer_group_metadata(group, held.map(|g| g.epoch)),
    ]
}

fn by_topic(partitions: &std::collections::BTreeSet<Tp>) -> Vec<TopicPartitions> {
    let mut topics: BTreeMap<u64, Vec<i32>> = BTreeMap::new();
    for (resource_id, p) in partitions {
        topics.entry(*resource_id).or_default().push(*p as i32);
    }
    topics.into_iter().map(|(id, ps)| (crate::client::topic_id(id), ps)).collect()
}

/// The topics a member names, or the streams it was given by name when none were kept.
fn topic_names<'a>(access: &'a Access, m: &'a MemberMeta) -> Vec<&'a str> {
    match &m.topic_names {
        Some(names) => names.iter().map(String::as_str).collect(),
        None if m.pattern.is_some() => Vec::new(),
        None => m.subscribed.iter().filter_map(|id| access.resources.get(id)).map(|(n, _)| n.as_str()).collect(),
    }
}

fn member_records(groups: &GroupsState, access: &Access, id: &str, group: &str, member: &str) -> Vec<Record> {
    let held = kafka_group(groups, id).and_then(|g| g.members.get(member));
    let Some(m) = held else {
        return vec![
            current_assignment(group, member, None),
            target_assignment_member(group, member, None),
            member_metadata(group, member, None),
        ];
    };
    let value = MemberValue {
        instance_id: m.instance_id.as_deref(),
        rack_id: m.rack.as_deref(),
        client_id: &m.client_id,
        client_host: &m.client_host,
        topic_names: topic_names(access, m),
        regex: m.pattern.as_deref(),
        rebalance_timeout_ms: millis(m.rebalance_timeout_ms),
        server_assignor: m.server_assignor.as_deref(),
    };
    let (assigned, revoking) = (by_topic(&m.assigned), by_topic(&m.revoking));
    let current = CurrentAssignment {
        epoch: m.epoch,
        previous_epoch: -1,
        state: i8::from(!revoking.is_empty()),
        assigned: &assigned,
        revoking: &revoking,
    };
    vec![
        member_metadata(group, member, Some(value)),
        target_assignment_member(group, member, Some(&by_topic(&m.target))),
        current_assignment(group, member, Some(current)),
    ]
}
