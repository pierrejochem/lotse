use super::*;

/// The payload of a classic group record.
fn payload_of(record: &Bytes) -> Bytes {
    match lotse_record::control(&lotse_record::Batch::parse(record).unwrap().0) {
        Ok(Some(lotse_record::Control::Internal(lotse_record::InternalControl::ClassicGroup, p))) => p,
        other => panic!("{other:?}"),
    }
}

fn member(instance_id: Option<&str>, assignment: &'static [u8]) -> ClassicMember {
    ClassicMember {
        instance_id: instance_id.map(str::to_string),
        client_id: "rdkafka".into(),
        client_host: "/10.0.0.7".into(),
        session_timeout_ms: 45_000,
        rebalance_timeout_ms: 300_000,
        protocols: vec![
            ("range".into(), Bytes::from_static(b"\x00\x03range-metadata")),
            ("cooperative-sticky".into(), Bytes::new()),
        ],
        assignment: Bytes::from_static(assignment),
    }
}

fn stable() -> ClassicStable {
    ClassicStable {
        protocol_type: "consumer".into(),
        protocol: Some("range".into()),
        generation: 7,
        leader: Some("rdkafka-1".into()),
        members: [
            ("rdkafka-1".to_string(), member(None, b"\x00\x01first")),
            ("rdkafka-2".to_string(), member(Some("worker-2"), b"")),
        ]
        .into(),
    }
}

#[test]
fn classic_record_round_trips() {
    let g = stable();
    let record = classic_record("billing", &g);
    let mut s = GroupsState::default();
    s.apply_classic(&payload_of(&record)).unwrap();
    assert_eq!(s.classic["billing"], g);
    // A later generation replaces it whole.
    let mut next = g.clone();
    next.generation = 8;
    next.members.remove("rdkafka-2");
    s.apply_classic(&payload_of(&classic_record("billing", &next))).unwrap();
    assert_eq!(s.classic["billing"], next);
    // Damaged: every cut is refused, as are trailing bytes.
    let payload = payload_of(&record);
    for cut in 0..payload.len() {
        assert!(GroupsState::default().apply_classic(&payload[..cut]).is_err(), "cut at {cut}");
    }
    let mut longer = payload.to_vec();
    longer.push(0);
    assert!(GroupsState::default().apply_classic(&longer).is_err(), "trailing bytes");
    // And so is the snapshot form.
    let mut b = BytesMut::new();
    put_classic(&mut b, "billing", &g);
    assert_eq!(get_classic(&mut &b[..]).unwrap(), ("billing".to_string(), g));
}

#[test]
fn an_empty_classic_record_with_generation_minus_1_deletes_the_group() {
    let mut s = GroupsState::default();
    s.apply_classic(&payload_of(&classic_record("billing", &stable()))).unwrap();
    // Its members gone, the group stays empty with its generation, as
    // Kafka keeps an empty group.
    let empty = ClassicStable { members: BTreeMap::new(), leader: None, generation: 8, ..stable() };
    s.apply_classic(&payload_of(&classic_record("billing", &empty))).unwrap();
    assert_eq!(s.classic["billing"], empty);
    let gone = ClassicStable { generation: -1, ..empty };
    s.apply_classic(&payload_of(&classic_record("billing", &gone))).unwrap();
    assert!(!s.classic.contains_key("billing"));
}
