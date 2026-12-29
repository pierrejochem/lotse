use super::*;
use crate::access::Access;
use crate::groups::{Committed, GroupsState};
use crate::metadata::{Deleted, DynStream, MetadataState, StreamSettings};

/// The offsets stream of `default` as resource 100 of `metadata`.
fn with_offsets_stream() -> MetadataState {
    let mut metadata = MetadataState::default();
    let stream = DynStream {
        name: stream_name("default"),
        tenant: "default".into(),
        resource_id: 100,
        partitions: vec![(10, vec![1])],
        settings: StreamSettings::default(),
    };
    metadata.streams.insert(100, stream);
    metadata.offsets_streams.insert(100);
    metadata
}

#[test]
fn a_tenant_is_switched_off_only_once_it_is_deleted() {
    let mut dirty = DirtyState::default();
    dirty.tenants.insert("acme".into(), 5);
    let mut metadata = MetadataState::default();
    metadata.tenants.insert("acme".into());
    // A view behind: the tenant is there, its offsets stream not yet.
    assert_eq!(switches(&dirty, &metadata, 10), []);
    metadata.tenants.remove("acme");
    metadata.deleted_tenants.insert("acme".into());
    assert_eq!(switches(&dirty, &metadata, 10), [OffsetsRecord::Disable { tenant: "acme".into() }]);
    // A view from before the tenant was created again knows nothing of its end.
    assert_eq!(switches(&dirty, &metadata, 4), []);
}

#[test]
fn an_offset_of_a_stream_the_view_lacks_is_kept_for_later() {
    let metadata = with_offsets_stream();
    let mut access = Access::default();
    access.resources.insert(7, ("orders".into(), "default".into()));
    let mut groups = GroupsState::default();
    let mut dirty = DirtyState::default();
    for (seq, resource_id, partition) in [(5, 7, 0), (6, 99, 0), (7, 7, 1)] {
        let key = ("g".to_string(), resource_id, partition);
        groups.offsets.insert(key.clone(), Committed { offset: 1, leader_term: 0, metadata: None });
        dirty.keys.insert(DirtyKey::Offset(key), Dirty { seq, time_ms: 0 });
    }
    let mut known = Deleted { tombstones: Default::default(), live: [7, 100].into(), applied: 50 };
    let through = |deleted: &Deleted| {
        copy::round(&dirty, &groups, &metadata, &access, deleted, "default", 1 << 20).map(|r| r.through)
    };
    // Resource 99 is newer than what the view has applied.
    assert_eq!(through(&known), Some(5));
    // Deleted: there is nothing to write for it.
    known.tombstones = [99].into();
    assert_eq!(through(&known), Some(7));
}

#[test]
fn a_classic_group_with_a_string_too_long_is_left_out() {
    use crate::classic::{ClassicMember, ClassicStable};
    let metadata = with_offsets_stream();
    let known = Deleted { tombstones: Default::default(), live: [100].into(), applied: 50 };
    let member = ClassicMember {
        instance_id: Some("i".repeat(40_000)),
        client_id: "c".into(),
        client_host: "/h".into(),
        session_timeout_ms: 1,
        rebalance_timeout_ms: 1,
        protocols: Vec::new(),
        assignment: Default::default(),
    };
    let group = ClassicStable { members: [("m".to_string(), member)].into(), ..ClassicStable::default() };
    let mut groups = GroupsState::default();
    groups.classic.insert("g".into(), group);
    let mut dirty = DirtyState::default();
    dirty.keys.insert(DirtyKey::Classic("g".into()), Dirty { seq: 1, time_ms: 0 });
    let round = copy::round(&dirty, &groups, &metadata, &Access::default(), &known, "default", 1 << 20).unwrap();
    assert_eq!((round.through, round.batches.len()), (1, 0));
}

#[test]
fn a_writer_writes_only_once_the_group_took_a_record_after_it_had_its_id() {
    let now = lotse_rt::Instant::from_nanos(1_000);
    let mut writer = WriterState::default();
    assert_eq!(writer.next(now), Some(Step::Start));
    assert_eq!(writer.next(now), None, "one thing at a time");
    writer.in_flight = false;
    writer.started = true;
    // A node deposed meanwhile could not get this past the group, and so never comes to write.
    assert_eq!(writer.next(now), Some(Step::Confirm));
    assert_eq!(writer.next(now), Some(Step::Write));
    writer.in_flight = false;
    writer.written = Some(7);
    assert_eq!(writer.next(now), Some(Step::Record(7)));
}
