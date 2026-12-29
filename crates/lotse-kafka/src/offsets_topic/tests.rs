use super::*;

#[test]
fn a_group_hashes_to_the_partition_kafka_gives_it() {
    assert_eq!(partition_of("a", 50), 47);
    // Java's hash of this id is Integer.MIN_VALUE, which Kafka's `abs` turns into 0.
    assert_eq!(partition_of("polygenelubricants", 50), 0);
    // Java hashes UTF-16 units: U+1F600 is the pair D83D DE00, 0xD83D * 31 + 0xDE00 = 1772899.
    assert_eq!(partition_of("\u{1F600}", 50), 1_772_899 % 50);
}

#[test]
fn an_offset_commit_is_written_as_kafka_writes_it() {
    let value = OffsetValue { offset: 5, leader_epoch: -1, metadata: "", commit_ms: 1000 };
    let (key, value) = offset_commit("g", "t", 0, Some(value));
    assert_eq!(&key[..], [0, 1, 0, 1, b'g', 0, 1, b't', 0, 0, 0, 0]);
    assert_eq!(&value.unwrap()[..], [0, 3, 0, 0, 0, 0, 0, 0, 0, 5, 255, 255, 255, 255, 0, 0, 0, 0, 0, 0, 0, 0, 3, 232]);
}

#[test]
fn a_removed_offset_is_a_tombstone_under_the_same_key() {
    let (key, value) = offset_commit("g", "t", 0, None);
    assert_eq!(&key[..], [0, 1, 0, 1, b'g', 0, 1, b't', 0, 0, 0, 0]);
    assert_eq!(value, None);
}

/// A key of type `kind` that names a group, and a member when given.
fn key(kind: u8, group: &str, member: Option<&str>) -> Vec<u8> {
    let mut k = vec![0, kind, 0, group.len() as u8];
    k.extend_from_slice(group.as_bytes());
    if let Some(m) = member {
        k.extend_from_slice(&[0, m.len() as u8]);
        k.extend_from_slice(m.as_bytes());
    }
    k
}

#[test]
fn a_classic_group_is_written_as_kafka_writes_it() {
    let member = ClassicGroupMember {
        member_id: "m",
        instance_id: None,
        client_id: "c",
        client_host: "h",
        rebalance_timeout_ms: 2,
        session_timeout_ms: 3,
        subscription: b"s",
        assignment: b"a",
    };
    let value = ClassicGroupValue {
        protocol_type: "consumer",
        generation: 7,
        protocol: Some("range"),
        leader: Some("m"),
        state_ms: 1000,
        members: vec![member],
    };
    let (k, v) = group_metadata("g", Some(value));
    assert_eq!(&k[..], key(2, "g", None));
    #[rustfmt::skip]
    let want = [
        &[0, 3][..], &[0, 8], b"consumer", &[0, 0, 0, 7], &[0, 5], b"range", &[0, 1], b"m",
        &[0, 0, 0, 0, 0, 0, 3, 232], &[0, 0, 0, 1],
        &[0, 1], b"m", &[255, 255], &[0, 1], b"c", &[0, 1], b"h", &[0, 0, 0, 2], &[0, 0, 0, 3],
        &[0, 0, 0, 1], b"s", &[0, 0, 0, 1], b"a",
    ]
    .concat();
    assert_eq!(&v.unwrap()[..], want);
    assert_eq!(group_metadata("g", None), (k, None));
}

#[test]
fn the_records_of_a_consumer_group_are_written_as_kafka_writes_them() {
    let (k, v) = consumer_group_metadata("g", Some(4));
    assert_eq!((&k[..], &v.unwrap()[..]), (&key(3, "g", None)[..], &[0, 0, 0, 0, 0, 4, 0][..]));

    // The timestamp is a tagged field: one tag, number 0, 8 bytes.
    let (k, v) = target_assignment_metadata("g", Some((4, 1000)));
    assert_eq!(&k[..], key(6, "g", None));
    assert_eq!(&v.unwrap()[..], [0, 0, 0, 0, 0, 4, 1, 0, 8, 0, 0, 0, 0, 0, 0, 3, 232]);

    let member = MemberValue {
        instance_id: None,
        rack_id: Some("r"),
        client_id: "c",
        client_host: "h",
        topic_names: vec!["t"],
        regex: None,
        rebalance_timeout_ms: 2,
        server_assignor: None,
    };
    let (k, v) = member_metadata("g", "m", Some(member));
    assert_eq!(&k[..], key(5, "g", Some("m")));
    // Compact strings and arrays say one more than their length, 0 for null.
    let want = [0, 0, 0, 2, b'r', 2, b'c', 2, b'h', 2, 2, b't', 0, 0, 0, 0, 2, 0, 0];
    assert_eq!(&v.unwrap()[..], want);

    let partitions: Vec<TopicPartitions> = vec![([9; 16], vec![1])];
    let one = [&[2][..], &[9; 16], &[2, 0, 0, 0, 1], &[0]].concat();
    let (k, v) = target_assignment_member("g", "m", Some(&partitions));
    assert_eq!(&k[..], key(7, "g", Some("m")));
    assert_eq!(&v.unwrap()[..], [&[0, 0][..], &one, &[0]].concat());

    let current = CurrentAssignment { epoch: 4, previous_epoch: -1, state: 1, assigned: &partitions, revoking: &[] };
    let (k, v) = current_assignment("g", "m", Some(current));
    assert_eq!(&k[..], key(8, "g", Some("m")));
    let want = [&[0, 0, 0, 0, 0, 4, 255, 255, 255, 255, 1][..], &one, &[1], &[0]].concat();
    assert_eq!(&v.unwrap()[..], want);
}
