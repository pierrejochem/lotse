use super::*;

fn member(subscribed: &[u64]) -> MemberMeta {
    MemberMeta {
        subscribed: subscribed.iter().copied().collect(),
        rebalance_timeout_ms: 1_000,
        ..MemberMeta::default()
    }
}

fn four(_: u64) -> u32 {
    4
}

#[test]
fn targets_are_even_and_sticky() {
    let mut g = GroupMeta::default();
    g.members.insert("a".into(), member(&[7]));
    g.retarget(four);
    assert_eq!(g.members["a"].target.len(), 4);
    g.members.insert("b".into(), member(&[7]));
    g.retarget(four);
    let (a, b) = (g.members["a"].target.clone(), g.members["b"].target.clone());
    assert_eq!((a.len(), b.len()), (2, 2));
    assert!(a.is_disjoint(&b));
    g.members.insert("c".into(), member(&[7]));
    g.retarget(four);
    let a2 = &g.members["a"].target;
    assert!(a2.is_subset(&a) || a.is_subset(a2), "a keeps what it can: {a:?} then {a2:?}");
    let total: usize = g.members.values().map(|m| m.target.len()).sum();
    assert_eq!(total, 4, "every partition has one target");
    // Only subscribers of a stream get its partitions.
    g.members.insert("d".into(), member(&[8]));
    g.retarget(four);
    assert!(g.members["d"].target.iter().all(|tp| tp.0 == 8) && g.members["d"].target.len() == 4);
}

/// A tiny deterministic generator, so the test needs no runtime.
struct Lcg(u64);

impl Lcg {
    fn below(&mut self, n: u64) -> u64 {
        self.0 = self.0.wrapping_mul(6364136223846793005).wrapping_add(1442695040888963407);
        (self.0 >> 33) % n
    }
}

/// However members join, leave, change subscriptions and report what they
/// own, no partition is ever held by two members, and a member that
/// releases what it was told to gets its whole target eventually.
#[test]
fn no_partition_ever_has_two_holders() {
    for seed in 0..300 {
        let mut rng = Lcg(seed);
        let mut g = GroupMeta::default();
        // What each member really reads: it gives up revoked partitions
        // only when it reports them released.
        let mut reading: BTreeMap<String, BTreeSet<Tp>> = BTreeMap::new();
        let mut next = 0;
        for _ in 0..200 {
            match rng.below(10) {
                0 | 1 => {
                    next += 1;
                    let id = format!("m{next}");
                    let subs: Vec<u64> = [7, 8].into_iter().filter(|_| rng.below(3) > 0).collect();
                    g.members.insert(id.clone(), member(&subs));
                    g.epoch += 1;
                    g.retarget(four);
                    reading.insert(id, BTreeSet::new());
                }
                2 if !g.members.is_empty() => {
                    // Leaves (or is removed after its timeout): it has stopped.
                    let id = g.members.keys().nth(rng.below(g.members.len() as u64) as usize).unwrap().clone();
                    g.members.remove(&id);
                    reading.remove(&id);
                    g.epoch += 1;
                    g.retarget(four);
                }
                _ if !g.members.is_empty() => {
                    let id = g.members.keys().nth(rng.below(g.members.len() as u64) as usize).unwrap().clone();
                    // Sometimes it has released what was revoked by now.
                    let r = reading.get_mut(&id).unwrap();
                    let report = if rng.below(2) == 0 {
                        r.retain(|tp| g.members[&id].assigned.contains(tp));
                        Some(r.clone())
                    } else {
                        None
                    };
                    g.reconcile(&id, report.as_ref());
                    let m = &g.members[&id];
                    r.extend(m.assigned.iter().copied());
                    assert!(r.iter().all(|tp| m.holds(tp)), "seed {seed}: {id} reads what it does not hold");
                }
                _ => {}
            }
            let mut holders: BTreeMap<Tp, &String> = BTreeMap::new();
            for (id, m) in &g.members {
                for tp in m.assigned.iter().chain(m.revoking.iter()) {
                    if let Some(other) = holders.insert(*tp, id) {
                        panic!("seed {seed}: {tp:?} held by {other} and {id}");
                    }
                }
            }
        }
        // Settling: everyone releases what it should and heartbeats.
        for _ in 0..3 {
            let ids: Vec<String> = g.members.keys().cloned().collect();
            for id in ids {
                let owned = g.members[&id].assigned.clone();
                g.reconcile(&id, Some(&owned));
            }
        }
        for (id, m) in &g.members {
            assert_eq!(m.assigned, m.target, "seed {seed}: {id} did not converge");
            assert!(m.revoking.is_empty());
        }
    }
}

#[test]
fn records_and_state_round_trip() {
    let mut g = GroupMeta { epoch: 3, ..GroupMeta::default() };
    let mut m = member(&[7]);
    m.epoch = 2;
    m.target = [(7, 0), (7, 1)].into();
    m.assigned = [(7, 0)].into();
    m.revoking = [(7, 3)].into();
    g.members.insert("m1.1".into(), m);
    let mut s = GroupsState::default();
    let rec = group_record("billing", &g);
    let batch = lotse_record::Batch::parse(&rec).unwrap().0;
    let Ok(Some(lotse_record::Control::Internal(_, payload))) = lotse_record::control(&batch) else { panic!() };
    s.apply_group(&payload, |_| false).unwrap();
    assert_eq!(s.groups["billing"], g);
    let c = Committed { offset: 42, leader_term: 3, metadata: Some("x".into()) };
    let rec = offsets_record("billing", &[((7, 0), c.clone())]).unwrap();
    let batch = lotse_record::Batch::parse(&rec).unwrap().0;
    let Ok(Some(lotse_record::Control::Internal(_, payload))) = lotse_record::control(&batch) else { panic!() };
    s.apply_offsets(&payload).unwrap();
    assert_eq!(s.offsets[&("billing".to_string(), 7, 0)], c);
    let mut b = BytesMut::new();
    s.encode(&mut b);
    let bytes = b.freeze();
    assert_eq!(GroupsState::decode(&mut &bytes[..]).unwrap(), s);
    for cut in 0..bytes.len() {
        assert!(GroupsState::decode(&mut &bytes[..cut]).is_err(), "cut at {cut}");
    }
    // A group without members is gone.
    let rec = group_record("billing", &GroupMeta { epoch: 4, ..GroupMeta::default() });
    let batch = lotse_record::Batch::parse(&rec).unwrap().0;
    let Ok(Some(lotse_record::Control::Internal(_, payload))) = lotse_record::control(&batch) else { panic!() };
    s.apply_group(&payload, |_| false).unwrap();
    assert!(!s.groups.contains_key("billing"));
}

#[test]
fn instance_ids_and_patterns_round_trip_and_old_forms_stay_readable() {
    let mut g = GroupMeta { epoch: 3, ..GroupMeta::default() };
    g.members.insert("a".into(), member(&[7]));
    g.members.insert("b".into(), MemberMeta { instance_id: Some("w1".into()), ..member(&[7]) });
    g.members.insert(
        "c".into(),
        MemberMeta { instance_id: Some("w2".into()), pattern: Some("orders-.*".into()), ..member(&[7, 8]) },
    );
    g.members.insert("d".into(), MemberMeta { pattern: Some("x|y".into()), ..member(&[]) });
    let record = group_record("g", &g);
    let mut s = GroupsState::default();
    let payload = match lotse_record::control(&lotse_record::Batch::parse(&record).unwrap().0) {
        Ok(Some(lotse_record::Control::Internal(_, p))) => p,
        other => panic!("{other:?}"),
    };
    assert_eq!(payload[0], VERSION_EXTRAS);
    s.apply_group(&payload, |_| false).unwrap();
    assert_eq!(s.groups["g"], g, "a record carries both");
    let mut b = BytesMut::new();
    s.encode(&mut b);
    s.encode_instances(&mut b);
    let mut r = &b[..];
    let mut back = GroupsState::decode(&mut r).unwrap();
    back.decode_instances(&mut r).unwrap();
    assert!(r.is_empty());
    assert_eq!(back, s, "and so does a snapshot");

    // Without either, the record is version 1 and the snapshot has nothing
    // at its end: as before instance ids and patterns.
    let mut plain = GroupMeta::default();
    plain.members.insert("a".into(), member(&[7]));
    let record = group_record("p", &plain);
    let payload = match lotse_record::control(&lotse_record::Batch::parse(&record).unwrap().0) {
        Ok(Some(lotse_record::Control::Internal(_, p))) => p,
        other => panic!("{other:?}"),
    };
    assert_eq!(payload[0], VERSION);
    let mut only = GroupsState::default();
    only.apply_group(&payload, |_| false).unwrap();
    let mut b = BytesMut::new();
    only.encode_instances(&mut b);
    assert!(b.is_empty());
}

/// The payload of a coordinator record.
fn payload_of(record: &Bytes) -> Bytes {
    match lotse_record::control(&lotse_record::Batch::parse(record).unwrap().0) {
        Ok(Some(lotse_record::Control::Internal(lotse_record::InternalControl::GroupState, p))) => p,
        other => panic!("{other:?}"),
    }
}

/// Takes group `id` in `s` from what it holds to `after` with a record of
/// what changed, as the coordinator does, and returns the record's size.
fn step(s: &mut GroupsState, id: &str, after: &GroupMeta) -> usize {
    let before = s.groups.get(id).cloned();
    let record = group_change_record(id, before.as_ref(), after, false).expect("a native group");
    s.apply_group(&payload_of(&record), |_| false).unwrap();
    record.len()
}

#[test]
fn a_change_record_brings_a_replica_to_what_the_coordinator_computed() {
    // The coordinator's own view, changed step by step as a heartbeat or an
    // expiry would, and a replica that only applies the records.
    let mut g = GroupMeta::default();
    let mut replica = GroupsState::default();
    let mut check = |g: &GroupMeta, what: &str| {
        step(&mut replica, "g", g);
        if g.members.is_empty() {
            assert!(!replica.groups.contains_key("g"), "{what}: a group without members is gone");
        } else {
            assert_eq!(replica.groups["g"], *g, "{what}");
        }
    };
    g.members.insert("a".into(), MemberMeta { epoch: 1, ..member(&[7]) });
    g.epoch += 1;
    g.retarget(four);
    check(&g, "a joins a group that did not exist");
    g.reconcile("a", None);
    check(&g, "a takes its partitions");
    g.members.insert("b".into(), MemberMeta { epoch: 1, instance_id: Some("w1".into()), ..member(&[7]) });
    g.members.insert("c".into(), MemberMeta { epoch: 1, pattern: Some("orders-.*".into()), ..member(&[7, 8]) });
    g.epoch += 1;
    g.retarget(four);
    check(&g, "b and c join, every target moves");
    g.reconcile("a", None);
    check(&g, "a revokes what goes to the others");
    let released = g.members["a"].assigned.clone();
    g.reconcile("a", Some(&released));
    check(&g, "a releases");
    for m in ["b", "c"] {
        g.reconcile(m, None);
        check(&g, m);
    }
    g.members.remove("b");
    g.epoch += 1;
    g.retarget(four);
    check(&g, "b leaves");
    g.members.get_mut("c").expect("c").rebalance_timeout_ms = 9_000;
    check(&g, "a member changes one setting");
    check(&g, "nothing changed");
    g.members.clear();
    g.epoch += 1;
    check(&g, "the last members expire");
}

#[test]
fn a_reconcile_writes_only_the_member_it_moves() {
    let mut g = GroupMeta { epoch: 1, ..GroupMeta::default() };
    for i in 0..100 {
        g.members.insert(format!("m{i:03}"), MemberMeta { epoch: 1, ..member(&[7]) });
    }
    let hundred = |_: u64| 100;
    g.retarget(hundred);
    let mut s = GroupsState::default();
    step(&mut s, "g", &g);
    let mut after = g.clone();
    assert!(after.reconcile("m042", None));
    let one = step(&mut s, "g", &after);
    assert_eq!(s.groups["g"], after);
    // Before ADR 0125 this step wrote all hundred members; now it writes
    // one, plus the batch's own header.
    let whole = group_record("g", &after).len();
    assert!(one * 25 < whole, "one member: {one} bytes, the whole group: {whole} bytes");
    let payload = payload_of(&group_change_record("g", Some(&g), &after, false).unwrap());
    assert_eq!(payload[0], VERSION_DELTA);
}

#[test]
fn a_change_to_a_forgotten_group_leaves_it_forgotten() {
    let mut g = GroupMeta { epoch: 1, ..GroupMeta::default() };
    g.members.insert("a".into(), MemberMeta { epoch: 1, ..member(&[7]) });
    g.members.insert("b".into(), MemberMeta { epoch: 1, ..member(&[7]) });
    let mut after = g.clone();
    after.members.get_mut("a").expect("a").epoch = 2;
    // Computed while the group existed; applied after a Forget dropped it.
    let record = group_change_record("g", Some(&g), &after, false).unwrap();
    let mut s = GroupsState::default();
    s.apply_group(&payload_of(&record), |_| false).unwrap();
    assert!(!s.groups.contains_key("g"), "not back with only member a");
    // A group that did not exist is created by its first record.
    let record = group_change_record("g", None, &after, false).unwrap();
    s.apply_group(&payload_of(&record), |_| false).unwrap();
    assert_eq!(s.groups["g"], after);
}

#[test]
fn a_damaged_change_record_is_refused() {
    let mut g = GroupMeta { epoch: 2, ..GroupMeta::default() };
    g.members.insert("a".into(), MemberMeta { pattern: Some("p".into()), ..member(&[7]) });
    g.members.insert("b".into(), MemberMeta { instance_id: Some("i".into()), ..member(&[7]) });
    let before = GroupMeta { epoch: 1, members: [("z".to_string(), member(&[7]))].into(), ..GroupMeta::default() };
    let payload = payload_of(&group_change_record("g", Some(&before), &g, false).unwrap());
    for cut in 1..payload.len() {
        let mut s = GroupsState { groups: [("g".to_string(), before.clone())].into(), ..GroupsState::default() };
        assert!(s.apply_group(&payload[..cut], |_| false).is_err(), "cut at {cut}");
    }
    let mut longer = payload.to_vec();
    longer.push(0);
    assert!(GroupsState::default().apply_group(&longer, |_| false).is_err(), "trailing bytes");
}

/// A KIP-848 member as Kafka describes it (ADR 0154).
fn kafka_member(subscribed: &[u64], rack: Option<&str>) -> MemberMeta {
    MemberMeta {
        epoch: 1,
        client_id: "rdkafka".into(),
        client_host: "/10.0.0.7".into(),
        rack: rack.map(str::to_string),
        server_assignor: Some("range".into()),
        // Kept as named, a name no stream has yet among them (ADR 0154).
        topic_names: Some(["orders".to_string(), "not-yet".to_string()].into()),
        ..member(subscribed)
    }
}

#[test]
fn group_record_version_5_round_trips_kind_and_member_details() {
    let mut g = GroupMeta { epoch: 2, kind: GroupKind::Kafka, ..GroupMeta::default() };
    g.members.insert("Zk3x-member".into(), kafka_member(&[7], Some("eu-1a")));
    g.members.insert(
        "other".into(),
        MemberMeta {
            instance_id: Some("w1".into()),
            pattern: Some("orders-.*".into()),
            topic_names: None,
            ..kafka_member(&[7, 8], None)
        },
    );
    g.retarget(four);
    let mut s = GroupsState::default();
    let record = group_change_record("g", None, &g, true).expect("written from 0.5");
    let payload = payload_of(&record);
    assert_eq!(payload[0], VERSION_KAFKA);
    s.apply_group(&payload, |_| false).unwrap();
    assert_eq!(s.groups["g"], g, "kind and every member detail come back");
    // A later change writes only the member it changes, details and all.
    let mut after = g.clone();
    after.members.get_mut("other").expect("other").client_host = "/10.0.0.8".into();
    s.apply_group(&payload_of(&group_change_record("g", Some(&g), &after, true).unwrap()), |_| false).unwrap();
    assert_eq!(s.groups["g"], after);
    // A native group is written as version 5 too once 0.5 is in force, and
    // stays native.
    let mut native = GroupMeta { epoch: 1, ..GroupMeta::default() };
    native.members.insert("n".into(), member(&[7]));
    let payload = payload_of(&group_change_record("n", None, &native, true).unwrap());
    assert_eq!(payload[0], VERSION_KAFKA);
    s.apply_group(&payload, |_| false).unwrap();
    assert_eq!(s.groups["n"], native);
    // Damaged: every cut is refused, as are trailing bytes.
    let payload = payload_of(&record);
    for cut in 1..payload.len() {
        assert!(GroupsState::default().apply_group(&payload[..cut], |_| false).is_err(), "cut at {cut}");
    }
    let mut longer = payload.to_vec();
    longer.push(0);
    assert!(GroupsState::default().apply_group(&longer, |_| false).is_err(), "trailing bytes");
}

#[test]
fn a_deleted_group_record_removes_the_group_and_its_offsets() {
    let mut s = GroupsState::default();
    let mut g = GroupMeta { epoch: 4, kind: GroupKind::Kafka, ..GroupMeta::default() };
    g.members.insert("m".into(), kafka_member(&[7], None));
    s.groups.insert("g".into(), g.clone());
    s.groups.insert("h".into(), GroupMeta { epoch: 1, members: [("x".to_string(), member(&[7]))].into(), ..g });
    let c = Committed { offset: 9, leader_term: 2, metadata: None };
    for key in [("g".to_string(), 7, 0), ("g".to_string(), 7, 1), ("h".to_string(), 7, 0)] {
        s.offsets.insert(key, c.clone());
    }
    s.classic.insert("g".into(), crate::classic::ClassicStable { generation: 3, ..Default::default() });
    assert!(group_delete_record("g", false).is_none(), "not while 0.4 is in force");
    let record = group_delete_record("g", true).expect("written from 0.5");
    let payload = payload_of(&record);
    assert_eq!(payload[0], VERSION_KAFKA);
    s.apply_group(&payload, |_| false).unwrap();
    assert!(!s.groups.contains_key("g") && !s.classic.contains_key("g"), "the group is gone, whatever its kind");
    assert_eq!(s.offsets.keys().collect::<Vec<_>>(), [&("h".to_string(), 7, 0)], "only its own offsets go");
    assert!(s.groups.contains_key("h"));
    // Deleting a group that is not there changes nothing.
    let before = s.clone();
    s.apply_group(&payload, |_| false).unwrap();
    assert_eq!(s, before);
}

#[test]
fn group_records_before_version_5_read_as_native() {
    let mut g = GroupMeta { epoch: 1, ..GroupMeta::default() };
    g.members.insert("a".into(), MemberMeta { instance_id: Some("w".into()), ..member(&[7]) });
    for payload in [payload_of(&group_record("g", &g)), payload_of(&group_change_record("g", None, &g, false).unwrap())]
    {
        assert!(payload[0] < VERSION_KAFKA);
        // Even over a Kafka group of the same id: an older record cannot
        // name a kind, and only native groups are written in one.
        let mut kafka = g.clone();
        kafka.kind = GroupKind::Kafka;
        let mut s = GroupsState { groups: [("g".to_string(), kafka)].into(), ..GroupsState::default() };
        s.apply_group(&payload, |_| false).unwrap();
        let back = &s.groups["g"];
        assert_eq!(back.kind, GroupKind::Native);
        assert!(back.members.values().all(|m| m.client_id.is_empty() && m.rack.is_none()));
    }
}

#[test]
fn a_native_group_is_written_as_version_4_while_0_4_is_in_force() {
    let mut g = GroupMeta { epoch: 1, ..GroupMeta::default() };
    g.members.insert("a".into(), member(&[7]));
    let payload = payload_of(&group_change_record("g", None, &g, false).expect("a native group is written"));
    assert_eq!(payload[0], VERSION_DELTA);
    let mut s = GroupsState::default();
    s.apply_group(&payload, |_| false).unwrap();
    assert_eq!(s.groups["g"], g);
}

#[test]
fn a_kafka_group_is_not_written_while_0_4_is_in_force() {
    let mut g = GroupMeta { epoch: 1, kind: GroupKind::Kafka, ..GroupMeta::default() };
    g.members.insert("a".into(), kafka_member(&[7], None));
    assert!(group_change_record("g", None, &g, false) == Err(Unwritten::BeforeKafka), "a new Kafka group");
    let mut after = g.clone();
    after.members.get_mut("a").expect("a").epoch = 2;
    assert!(group_change_record("g", Some(&g), &after, false) == Err(Unwritten::BeforeKafka), "a change to one");
    let mut emptied = g.clone();
    emptied.members.clear();
    assert!(
        group_change_record("g", Some(&g), &emptied, false) == Err(Unwritten::BeforeKafka),
        "its last member leaving"
    );
}

#[test]
fn an_offsets_record_longer_than_a_batch_is_not_made() {
    let c = Committed { offset: 1, leader_term: 0, metadata: Some("m".repeat(4_096)) };
    let fits: Vec<(Tp, Committed)> = (0..200).map(|p| ((7, p), c.clone())).collect();
    assert!(offsets_record("g", &fits).is_some());
    let over: Vec<(Tp, Committed)> = (0..300).map(|p| ((7, p), c.clone())).collect();
    assert!(offsets_record("g", &over).is_none(), "about 1.2 MiB");
}

fn seven(_: u64) -> u32 {
    7
}

/// The members' targets of stream 7 as partition lists, by member id.
fn targets_of(g: &GroupMeta) -> BTreeMap<String, Vec<u32>> {
    g.members
        .iter()
        .map(|(id, m)| (id.clone(), m.target.iter().filter(|tp| tp.0 == 7).map(|tp| tp.1).collect()))
        .collect()
}

#[test]
fn range_gives_contiguous_ranges_by_member_id() {
    let mut g = GroupMeta { kind: GroupKind::Kafka, ..GroupMeta::default() };
    // Inserted out of order: the ranges follow the member ids, not the order members came in.
    for id in ["c", "a", "b"] {
        g.members.insert(id.into(), MemberMeta { server_assignor: Some("range".into()), ..member(&[7]) });
    }
    g.retarget_range(seven);
    let expected: BTreeMap<String, Vec<u32>> =
        [("a".into(), vec![0, 1, 2]), ("b".into(), vec![3, 4]), ("c".into(), vec![5, 6])].into();
    assert_eq!(targets_of(&g), expected);
    // Only the members subscribed to a stream share it.
    g.members.insert("d".into(), MemberMeta { server_assignor: Some("range".into()), ..member(&[8]) });
    g.retarget_range(seven);
    assert_eq!(targets_of(&g)["a"], vec![0, 1, 2]);
    assert_eq!(g.members["d"].target, (0..7).map(|p| (8, p)).collect::<BTreeSet<Tp>>());
}

#[test]
fn the_assignor_most_members_name_is_used() {
    let named = |assignor: Option<&str>| MemberMeta { server_assignor: assignor.map(str::to_string), ..member(&[7]) };
    let mut g = GroupMeta { kind: GroupKind::Kafka, ..GroupMeta::default() };
    assert_eq!(g.assignor(), "uniform", "uniform when nobody names one");
    g.members.insert("a".into(), named(Some("range")));
    g.members.insert("b".into(), named(None));
    g.members.insert("c".into(), named(Some("range")));
    assert_eq!(g.assignor(), "range", "named by two, against none");
    // `c` targets everything now; uniform, which is sticky, would leave it the most.
    g.members.get_mut("c").unwrap().target = (0..7).map(|p| (7, p)).collect();
    g.retarget_by_assignor(seven);
    let expected: BTreeMap<String, Vec<u32>> =
        [("a".into(), vec![0, 1, 2]), ("b".into(), vec![3, 4]), ("c".into(), vec![5, 6])].into();
    assert_eq!(targets_of(&g), expected, "range's contiguous ranges");
    g.members.insert("d".into(), named(Some("uniform")));
    g.members.insert("e".into(), named(Some("uniform")));
    g.members.insert("f".into(), named(Some("uniform")));
    assert_eq!(g.assignor(), "uniform", "three against two");
    // A tie goes to uniform, Kafka's default and first assignor.
    g.members.remove("f");
    assert_eq!(g.assignor(), "uniform");
    // Uniform is the native assignor: sticky, so a member keeps what its share allows.
    let before = g.clone();
    g.retarget_by_assignor(seven);
    let mut native = before;
    native.retarget(seven);
    assert_eq!(targets_of(&g), targets_of(&native));
}

#[test]
fn a_group_change_longer_than_a_batch_is_not_made() {
    // Forty members at the bound on their subscribed names: well over a batch, as one change that moves them all.
    let names: BTreeSet<String> = (0..120).map(|i| format!("{i:0>249}")).collect();
    assert!(topic_names_bytes(&names) <= MAX_TOPIC_NAMES_BYTES);
    let mut g = GroupMeta { epoch: 1, kind: GroupKind::Kafka, ..GroupMeta::default() };
    for m in 0..40 {
        g.members.insert(format!("m{m}"), MemberMeta { topic_names: Some(names.clone()), ..kafka_member(&[7], None) });
    }
    assert_eq!(group_change_record("g", None, &g, true), Err(Unwritten::TooLarge));
    // One such member fits.
    g.members.retain(|id, _| id == "m0");
    assert!(group_change_record("g", None, &g, true).is_ok());
}

#[test]
fn an_offsets_delete_record_removes_only_the_partitions_it_names() {
    let mut s = GroupsState::default();
    let c = Committed { offset: 9, leader_term: 2, metadata: Some("m".into()) };
    for key in [("g".to_string(), 7, 0), ("g".to_string(), 7, 1), ("g".to_string(), 8, 0), ("h".to_string(), 7, 0)] {
        s.offsets.insert(key, c.clone());
    }
    assert_eq!(
        offsets_delete_record("g", &[(7, 0), (8, 0)], false),
        Err(Unwritten::BeforeKafka),
        "not while 0.4 is in force"
    );
    let record = offsets_delete_record("g", &[(7, 0), (8, 0), (9, 3)], true).expect("written from 0.5");
    let payload = match lotse_record::control(&lotse_record::Batch::parse(&record).unwrap().0) {
        Ok(Some(lotse_record::Control::Internal(lotse_record::InternalControl::GroupOffsets, p))) => p,
        other => panic!("{other:?}"),
    };
    assert_eq!(payload[0], VERSION_OFFSETS_DELETE);
    s.apply_offsets(&payload).unwrap();
    assert_eq!(
        s.offsets.keys().collect::<Vec<_>>(),
        [&("g".to_string(), 7, 1), &("h".to_string(), 7, 0)],
        "only the partitions named, of that group"
    );
    // Applying it again, or for partitions nothing was committed for, changes nothing.
    let before = s.clone();
    s.apply_offsets(&payload).unwrap();
    assert_eq!(s, before);
    // A record cut short is refused.
    assert!(s.apply_offsets(&payload[..payload.len() - 1]).is_err());
}

#[test]
fn an_offsets_delete_record_too_long_for_a_batch_is_not_made() {
    let many: Vec<Tp> = (0..200_000).map(|p| (7, p)).collect();
    assert_eq!(offsets_delete_record("g", &many, true), Err(Unwritten::TooLarge));
}

/// A share group of two members of stream 7, in the state a change leaves it.
fn share_group() -> GroupMeta {
    let mut g = GroupMeta { epoch: 3, kind: GroupKind::Share, ..GroupMeta::default() };
    g.members.insert("a".into(), kafka_member(&[7], None));
    g.members.insert("b".into(), kafka_member(&[7], None));
    g.retarget_by_assignor(seven);
    for id in ["a", "b"] {
        g.reconcile(id, None);
    }
    g
}

#[test]
fn a_share_group_is_kind_2_of_version_5_and_reads_back() {
    let g = share_group();
    let payload = payload_of(&group_change_record("g", None, &g, true).expect("written while 0.5 is in force"));
    assert_eq!(payload[0], VERSION_KAFKA, "no new version: the kind byte carries it");
    let mut s = GroupsState::default();
    s.apply_group(&payload, |_| false).unwrap();
    assert_eq!(s.groups["g"], g);
    assert_eq!(s.groups["g"].kind, GroupKind::Share);
    // And in a snapshot.
    assert!(s.needs_kafka_form());
    let mut b = BytesMut::new();
    s.encode_kafka(&mut b);
    assert_eq!(GroupsState::decode_kafka(&mut &b[..]).unwrap(), s);
}

#[test]
fn a_share_group_is_not_written_while_0_4_is_in_force() {
    let g = share_group();
    assert!(group_change_record("g", None, &g, false) == Err(Unwritten::BeforeKafka), "a new share group");
    let mut after = g.clone();
    after.members.remove("b");
    assert!(group_change_record("g", Some(&g), &after, false) == Err(Unwritten::BeforeKafka), "a change to one");
}

#[test]
fn a_share_member_takes_its_target_at_once_and_revokes_nothing() {
    let mut g = share_group();
    assert_eq!(g.assignor(), "simple");
    // Seven partitions over two members: four and three, each partition held once.
    let (a, b) = (&g.members["a"], &g.members["b"]);
    assert_eq!((a.assigned.len(), b.assigned.len()), (4, 3), "{g:?}");
    assert!(a.assigned.is_disjoint(&b.assigned));
    // `b` leaves: `a`'s target is everything, and it holds everything at its next heartbeat, nothing revoked first.
    g.members.remove("b");
    g.retarget_by_assignor(seven);
    let epoch = g.members["a"].epoch;
    assert!(g.reconcile("a", None));
    let a = &g.members["a"];
    assert_eq!(a.assigned.len(), 7);
    assert!(a.revoking.is_empty());
    assert_eq!(a.epoch, epoch + 1, "the assignment changed");
    // Three join: `a` gives up what its new target leaves out at its next heartbeat, nothing kept back.
    for id in ["c", "d", "e"] {
        g.members.insert(id.into(), kafka_member(&[7], None));
    }
    g.retarget_by_assignor(seven);
    g.reconcile("a", None);
    assert!(g.members["a"].revoking.is_empty() && g.members["a"].assigned == g.members["a"].target);
}
