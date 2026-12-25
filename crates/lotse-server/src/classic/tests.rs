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
    let record = classic_record("billing", &g, true).unwrap();
    let mut s = GroupsState::default();
    s.apply_classic(&payload_of(&record), |_| false).unwrap();
    assert_eq!(s.classic["billing"], g);
    // A later generation replaces it whole.
    let mut next = g.clone();
    next.generation = 8;
    next.members.remove("rdkafka-2");
    s.apply_classic(&payload_of(&classic_record("billing", &next, true).unwrap()), |_| false).unwrap();
    assert_eq!(s.classic["billing"], next);
    // Damaged: every cut is refused, as are trailing bytes.
    let payload = payload_of(&record);
    for cut in 0..payload.len() {
        assert!(GroupsState::default().apply_classic(&payload[..cut], |_| false).is_err(), "cut at {cut}");
    }
    let mut longer = payload.to_vec();
    longer.push(0);
    assert!(GroupsState::default().apply_classic(&longer, |_| false).is_err(), "trailing bytes");
    // And so is the snapshot form.
    let mut b = BytesMut::new();
    put_classic(&mut b, "billing", &g);
    assert_eq!(get_classic(&mut &b[..]).unwrap(), ("billing".to_string(), g));
}

#[test]
fn an_empty_classic_record_with_generation_minus_1_deletes_the_group() {
    let mut s = GroupsState::default();
    s.apply_classic(&payload_of(&classic_record("billing", &stable(), true).unwrap()), |_| false).unwrap();
    // Its members gone, the group stays empty with its generation, as
    // Kafka keeps an empty group.
    let empty = ClassicStable { members: BTreeMap::new(), leader: None, generation: 8, ..stable() };
    s.apply_classic(&payload_of(&classic_record("billing", &empty, true).unwrap()), |_| false).unwrap();
    assert_eq!(s.classic["billing"], empty);
    let gone = ClassicStable { generation: -1, ..empty };
    s.apply_classic(&payload_of(&classic_record("billing", &gone, true).unwrap()), |_| false).unwrap();
    assert!(!s.classic.contains_key("billing"));
}

// The classic group state machine (Kafka 4.4.0's `ClassicGroup` and
// `GroupMetadataManager`), driven with explicit times in milliseconds.
// Waiters are plain numbers here; the coordinator's are (outbox, request id).

use super::group::*;

const RANGE_FIRST: &[&str] = &["range", "roundrobin"];

fn protocols(names: &[&str]) -> Vec<(String, Bytes)> {
    names.iter().map(|n| (n.to_string(), Bytes::from(format!("{n}-meta")))).collect()
}

fn args(member_id: &str, names: &[&str]) -> JoinArgs {
    JoinArgs {
        member_id: member_id.into(),
        instance_id: None,
        protocol_type: "consumer".into(),
        protocols: protocols(names),
        session_timeout_ms: 45_000,
        rebalance_timeout_ms: 60_000,
        client_id: "rdkafka".into(),
        client_host: "/10.0.0.7".into(),
        require_known_member_id: false,
        supports_skip_assignment: false,
    }
}

/// Member ids handed out in order: `m-1`, `m-2`, ...
struct Ids(u32);

impl Ids {
    fn next(&mut self) -> impl FnOnce() -> String + use<> {
        self.0 += 1;
        let id = format!("m-{}", self.0);
        move || id
    }
}

fn no_id() -> String {
    panic!("no new member id expected")
}

/// One member of a loaded generation, rebalance timeout 60 s.
fn loaded_member(instance_id: Option<&str>, assignment: &'static [u8]) -> ClassicMember {
    ClassicMember {
        instance_id: instance_id.map(str::to_string),
        client_id: "rdkafka".into(),
        client_host: "/10.0.0.7".into(),
        session_timeout_ms: 45_000,
        rebalance_timeout_ms: 60_000,
        protocols: protocols(RANGE_FIRST),
        assignment: Bytes::from_static(assignment),
    }
}

/// A stable generation 7 of `a` (static, `worker-a`, the leader) and `b`.
fn generation_7() -> ClassicStable {
    ClassicStable {
        protocol_type: "consumer".into(),
        protocol: Some("range".into()),
        generation: 7,
        leader: Some("a".into()),
        members: [
            ("a".to_string(), loaded_member(Some("worker-a"), b"for-a")),
            ("b".to_string(), loaded_member(None, b"for-b")),
        ]
        .into(),
    }
}

type Group = ClassicGroup<u32>;

fn new_group() -> Group {
    Group::loaded(ClassicStable::default(), 0)
}

/// The join answer to `waiter` among `out`.
fn join_of(out: &[Completion<u32>], waiter: u32) -> (i16, i32, Option<String>, Option<String>, String, Vec<String>) {
    let found = out.iter().find_map(|c| match c {
        Completion::Join { waiter: w, error, generation, protocol, leader, member_id, members, .. } if *w == waiter => {
            Some((
                *error,
                *generation,
                protocol.clone(),
                leader.clone(),
                member_id.clone(),
                members.iter().map(|(id, _, _)| id.clone()).collect(),
            ))
        }
        _ => None,
    });
    found.unwrap_or_else(|| panic!("no join answer to {waiter} in {out:?}"))
}

/// The sync answer to `waiter` among `out`.
fn sync_of(out: &[Completion<u32>], waiter: u32) -> (i16, Option<String>, Bytes) {
    let found = out.iter().find_map(|c| match c {
        Completion::Sync { waiter: w, error, protocol, assignment } if *w == waiter => {
            Some((*error, protocol.clone(), assignment.clone()))
        }
        _ => None,
    });
    found.unwrap_or_else(|| panic!("no sync answer to {waiter} in {out:?}"))
}

fn persisted(out: &[Completion<u32>]) -> Vec<ClassicStable> {
    out.iter()
        .filter_map(|c| match c {
            Completion::Persist { record, .. } => Some(record.clone()),
            _ => None,
        })
        .collect()
}

/// The sequence number of the one record `out` asks for.
fn seq_of(out: &[Completion<u32>]) -> u64 {
    let seqs: Vec<u64> = out
        .iter()
        .filter_map(|c| match c {
            Completion::Persist { seq, .. } => Some(*seq),
            _ => None,
        })
        .collect();
    let [seq] = seqs[..] else { panic!("one Persist: {out:?}") };
    seq
}

/// Three members `m-1` to `m-3` joined at 0, 1 and 2 ms and the initial
/// rebalance completed: generation 1, waiting for syncs.
fn three_joined(ids: &mut Ids) -> (Group, Vec<Completion<u32>>, u64) {
    let mut g = new_group();
    let mut out = Vec::new();
    for (i, names) in [RANGE_FIRST, &["roundrobin", "range"][..], RANGE_FIRST].into_iter().enumerate() {
        out.extend(g.join(i as u64, args("", names), i as u32 + 1, ids.next()));
    }
    assert!(out.is_empty(), "{out:?}");
    let mut now = 2;
    // The initial delay, extended once by the members that came after the
    // first: two timer firings, a few to spare.
    for _ in 0..4 {
        if g.state == ClassicState::CompletingRebalance {
            break;
        }
        now = g.next_deadline().expect("a deadline while rebalancing");
        out.extend(g.tick(now));
    }
    assert_eq!(g.state, ClassicState::CompletingRebalance, "the join phase ends at its deadline");
    (g, out, now)
}

#[test]
fn a_first_join_without_a_member_id_gets_member_id_required() {
    let mut g = new_group();
    let mut ids = Ids(0);
    let out = g.join(0, JoinArgs { require_known_member_id: true, ..args("", RANGE_FIRST) }, 1, ids.next());
    let (error, _, _, _, member_id, _) = join_of(&out, 1);
    assert_eq!((error, member_id.as_str()), (MEMBER_ID_REQUIRED, "m-1"));
    assert_eq!(g.state, ClassicState::Empty);
    assert!(g.stable.members.is_empty(), "a pending member is no member yet");
    // With its id it joins, and the group waits for the initial delay.
    assert!(g.join(10, args("m-1", RANGE_FIRST), 2, no_id).is_empty());
    assert_eq!(g.state, ClassicState::PreparingRebalance);
    // A member id the group never handed out is unknown.
    let out = g.join(20, args("nobody", RANGE_FIRST), 3, no_id);
    assert_eq!(join_of(&out, 3).0, UNKNOWN_MEMBER_ID);
    // A pending id is remembered for one session timeout only.
    let out = g.join(100, JoinArgs { require_known_member_id: true, ..args("", RANGE_FIRST) }, 4, ids.next());
    assert_eq!(join_of(&out, 4).4, "m-2");
    g.tick(100 + 45_000);
    let out = g.join(100 + 45_000, args("m-2", RANGE_FIRST), 5, no_id);
    assert_eq!(join_of(&out, 5).0, UNKNOWN_MEMBER_ID);
}

#[test]
fn three_members_join_and_the_leader_receives_every_members_metadata() {
    let mut ids = Ids(0);
    let (g, out, _) = three_joined(&mut ids);
    // Two of three list range first: Kafka's vote picks it.
    for waiter in 1..=3 {
        let (error, generation, protocol, leader, member_id, members) = join_of(&out, waiter);
        assert_eq!((error, generation), (0, 1));
        assert_eq!(protocol.as_deref(), Some("range"));
        assert_eq!(leader.as_deref(), Some("m-1"), "the first to join leads");
        assert_eq!(member_id, format!("m-{waiter}"));
        if waiter == 1 {
            assert_eq!(members, ["m-1", "m-2", "m-3"]);
        } else {
            assert!(members.is_empty(), "only the leader gets the members");
        }
    }
    // The leader's list carries each member's metadata for range.
    let Some(Completion::Join { members, .. }) = out.iter().find(|c| matches!(c, Completion::Join { waiter: 1, .. }))
    else {
        unreachable!()
    };
    assert!(members.iter().all(|(_, instance, meta)| instance.is_none() && meta == "range-meta"));
    assert_eq!(g.stable.generation, 1);
    assert!(persisted(&out).is_empty(), "a generation is persisted at the leader's sync");
}

#[test]
fn the_initial_delay_waits_3000_ms_for_more_members() {
    // Alone, a member waits the initial delay, then gets its generation.
    let mut g = new_group();
    let mut ids = Ids(0);
    assert!(g.join(0, args("", RANGE_FIRST), 1, ids.next()).is_empty());
    assert_eq!(g.next_deadline(), Some(3_000));
    assert!(g.tick(2_999).is_empty());
    let out = g.tick(3_000);
    assert_eq!(join_of(&out, 1).1, 1);

    // A member that comes within the delay extends it by another delay, as
    // Kafka's initial rebalance does while members keep arriving.
    let mut g = new_group();
    let mut ids = Ids(0);
    assert!(g.join(0, args("", RANGE_FIRST), 1, ids.next()).is_empty());
    assert!(g.join(1_000, args("", RANGE_FIRST), 2, ids.next()).is_empty());
    assert!(g.tick(3_000).is_empty());
    assert_eq!(g.state, ClassicState::PreparingRebalance);
    assert!(g.tick(5_999).is_empty());
    let out = g.tick(6_000);
    assert_eq!(join_of(&out, 1).5, ["m-1", "m-2"]);
    assert_eq!(join_of(&out, 2).1, 1);
}

#[test]
fn the_leaders_sync_completes_every_members_sync_and_persists_the_generation() {
    let mut ids = Ids(0);
    let (mut g, _, now) = three_joined(&mut ids);
    // Followers wait for the leader.
    assert!(g.sync(now, "m-2", None, 1, Some("consumer"), Some("range"), vec![], 12).is_empty());
    assert!(g.sync(now, "m-3", None, 1, None, None, vec![], 13).is_empty());
    let assignments = vec![
        ("m-1".to_string(), Bytes::from_static(b"p0")),
        ("m-2".to_string(), Bytes::from_static(b"p1")),
        // m-3 is not named: it gets an empty assignment.
    ];
    let out = g.sync(now, "m-1", None, 1, Some("consumer"), Some("range"), assignments, 11);
    // The generation is persisted first; its record carries the assignments.
    let [record] = &out[..] else { panic!("only a Persist: {out:?}") };
    let Completion::Persist { record, seq } = record else { panic!("{record:?}") };
    assert_eq!(*seq, 1, "the group's first record");
    assert_eq!((record.generation, record.leader.as_deref()), (1, Some("m-1")));
    assert_eq!(record.members["m-2"].assignment, Bytes::from_static(b"p1"));
    assert_eq!(record.members["m-3"].assignment, Bytes::new());
    assert_eq!(g.state, ClassicState::CompletingRebalance);
    let out = g.persisted(now, 1, 1);
    assert_eq!(g.state, ClassicState::Stable);
    assert_eq!(sync_of(&out, 11), (0, Some("range".into()), Bytes::from_static(b"p0")));
    assert_eq!(sync_of(&out, 12), (0, Some("range".into()), Bytes::from_static(b"p1")));
    assert_eq!(sync_of(&out, 13), (0, Some("range".into()), Bytes::new()));
    assert_eq!(&g.stable, record, "the state is what was written");
    // Once stable, a sync is answered at once with the member's assignment.
    let out = g.sync(now + 1, "m-2", None, 1, None, None, vec![], 14);
    assert_eq!(sync_of(&out, 14).2, Bytes::from_static(b"p1"));
}

#[test]
fn a_new_member_starts_a_rebalance_and_heartbeats_answer_rebalance_in_progress() {
    let mut g = Group::loaded(generation_7(), 0);
    let mut ids = Ids(0);
    assert!(g.join(1_000, args("", RANGE_FIRST), 1, ids.next()).is_empty());
    assert_eq!(g.state, ClassicState::PreparingRebalance);
    assert_eq!(g.heartbeat(1_100, "a", Some("worker-a"), 7), REBALANCE_IN_PROGRESS);
    assert_eq!(g.heartbeat(1_100, "b", None, 7), REBALANCE_IN_PROGRESS);
    // Once every known member has rejoined, the rebalance completes at once.
    let a = JoinArgs { instance_id: Some("worker-a".into()), ..args("a", RANGE_FIRST) };
    assert!(g.join(1_200, a, 2, no_id).is_empty());
    let out = g.join(1_300, args("b", RANGE_FIRST), 3, no_id);
    assert_eq!(g.state, ClassicState::CompletingRebalance);
    let (error, generation, _, leader, _, members) = join_of(&out, 2);
    assert_eq!((error, generation, leader.as_deref()), (0, 8, Some("a")), "the leader that rejoined stays");
    assert_eq!(members.len(), 3);
    assert_eq!(join_of(&out, 1).1, 8);
    assert_eq!(g.heartbeat(1_400, "b", None, 8), 0);
}

#[test]
fn a_member_that_does_not_rejoin_is_dropped_after_the_rebalance_timeout() {
    let mut g = Group::loaded(generation_7(), 0);
    let mut ids = Ids(0);
    assert!(g.join(1_000, args("", RANGE_FIRST), 1, ids.next()).is_empty());
    let a = JoinArgs { instance_id: Some("worker-a".into()), ..args("a", RANGE_FIRST) };
    assert!(g.join(2_000, a, 2, no_id).is_empty());
    // b keeps its session with heartbeats but never rejoins.
    for t in (10_000..=60_000).step_by(10_000) {
        assert_eq!(g.heartbeat(t, "b", None, 7), REBALANCE_IN_PROGRESS);
        assert!(g.tick(t).is_empty());
    }
    // The largest rebalance timeout is 60 s from the rebalance's start.
    assert_eq!(g.next_deadline(), Some(61_000));
    assert!(g.tick(60_999).is_empty());
    assert_eq!(g.state, ClassicState::PreparingRebalance);
    let out = g.tick(61_000);
    assert_eq!(g.state, ClassicState::CompletingRebalance);
    let (_, generation, _, _, _, members) = join_of(&out, 2);
    assert_eq!((generation, members), (8, vec!["m-1".to_string(), "a".to_string()]));
    assert!(!g.stable.members.contains_key("b"));
    assert_eq!(g.heartbeat(61_001, "b", None, 8), UNKNOWN_MEMBER_ID);
}

#[test]
fn a_member_whose_session_times_out_is_removed_and_the_last_one_leaves_the_group_empty() {
    let mut g = Group::loaded(generation_7(), 0);
    assert_eq!(g.heartbeat(30_000, "a", Some("worker-a"), 7), 0);
    assert!(g.tick(44_999).is_empty());
    // b's session passes: it is removed and a rebalance starts.
    assert!(g.tick(45_000).is_empty());
    assert!(!g.stable.members.contains_key("b"));
    assert_eq!(g.state, ClassicState::PreparingRebalance);
    // a, static, neither rejoins nor heartbeats: its session ends it too,
    // and the group is empty at the next generation.
    assert!(g.tick(74_999).is_empty());
    let out = g.tick(75_000);
    assert_eq!(g.state, ClassicState::Empty);
    let [empty] = &persisted(&out)[..] else { panic!("one Persist: {out:?}") };
    assert!(empty.members.is_empty());
    assert_eq!((empty.generation, empty.leader.as_ref(), empty.protocol.as_ref()), (8, None, None));
    assert_eq!(g.next_deadline(), None);
}

#[test]
fn a_sync_with_an_old_generation_gets_illegal_generation() {
    let mut g = Group::loaded(generation_7(), 0);
    let out = g.sync(10, "b", None, 6, None, None, vec![], 1);
    assert_eq!(sync_of(&out, 1).0, ILLEGAL_GENERATION);
    let out = g.sync(10, "nobody", None, 7, None, None, vec![], 2);
    assert_eq!(sync_of(&out, 2).0, UNKNOWN_MEMBER_ID);
    let out = g.sync(10, "b", None, 7, None, Some("roundrobin"), vec![], 3);
    assert_eq!(sync_of(&out, 3).0, INCONSISTENT_GROUP_PROTOCOL);
    // During a rebalance a sync is refused...
    let mut ids = Ids(0);
    g.join(100, args("", RANGE_FIRST), 4, ids.next());
    let out = g.sync(110, "b", None, 7, None, None, vec![], 5);
    assert_eq!(sync_of(&out, 5).0, REBALANCE_IN_PROGRESS);
    // ...and once it completed, a sync of the generation before is old.
    let a = JoinArgs { instance_id: Some("worker-a".into()), ..args("a", RANGE_FIRST) };
    g.join(120, a, 6, no_id);
    g.join(130, args("b", RANGE_FIRST), 7, no_id);
    assert_eq!(g.state, ClassicState::CompletingRebalance);
    let out = g.sync(140, "a", Some("worker-a"), 7, None, None, vec![("a".into(), Bytes::from_static(b"x"))], 8);
    assert_eq!(sync_of(&out, 8).0, ILLEGAL_GENERATION);
    assert!(persisted(&out).is_empty());
    assert_eq!(g.state, ClassicState::CompletingRebalance);
}

#[test]
fn a_leader_that_never_syncs_starts_a_new_rebalance() {
    // The leader goes silent: its session passes and a new rebalance starts.
    let mut ids = Ids(0);
    let (mut g, _, done) = three_joined(&mut ids);
    assert!(g.sync(done, "m-2", None, 1, None, None, vec![], 12).is_empty());
    assert_eq!(g.heartbeat(done + 30_000, "m-3", None, 1), 0);
    assert!(g.tick(done + 44_999).is_empty());
    let out = g.tick(done + 45_000);
    assert!(!g.stable.members.contains_key("m-1"));
    assert_eq!(g.state, ClassicState::PreparingRebalance);
    assert_eq!(sync_of(&out, 12).0, REBALANCE_IN_PROGRESS, "a waiting sync is told to rejoin");
    // The others rejoin, and the member named leader when m-1 went (the
    // first remaining by id) leads the next generation, as it rejoined.
    assert!(g.join(done + 45_100, args("m-3", &["roundrobin", "range"]), 23, no_id).is_empty());
    let out = g.join(done + 45_200, args("m-2", &["roundrobin", "range"]), 22, no_id);
    let (_, generation, protocol, leader, _, _) = join_of(&out, 22);
    assert_eq!((generation, leader.as_deref()), (2, Some("m-2")));
    assert_eq!(protocol.as_deref(), Some("roundrobin"), "both now list roundrobin first");

    // A leader that heartbeats but never syncs: the sync wait ends at the
    // largest rebalance timeout, and the members that did not sync go.
    let mut ids = Ids(0);
    let (mut g, _, done) = three_joined(&mut ids);
    assert!(g.sync(done, "m-2", None, 1, None, None, vec![], 12).is_empty());
    assert!(g.sync(done, "m-3", None, 1, None, None, vec![], 13).is_empty());
    for t in (done + 20_000..done + 60_000).step_by(20_000) {
        assert_eq!(g.heartbeat(t, "m-1", None, 1), 0);
        assert!(g.tick(t).is_empty());
    }
    assert!(g.tick(done + 59_999).is_empty());
    let out = g.tick(done + 60_000);
    assert!(!g.stable.members.contains_key("m-1"));
    assert_eq!(g.state, ClassicState::PreparingRebalance);
    assert_eq!(sync_of(&out, 12).0, REBALANCE_IN_PROGRESS);
    assert_eq!(sync_of(&out, 13).0, REBALANCE_IN_PROGRESS);
}

#[test]
fn a_static_member_rejoining_with_a_new_member_id_keeps_its_assignment_without_a_rebalance_and_fences_the_old_id() {
    let mut g = Group::loaded(generation_7(), 0);
    let restarted = JoinArgs { instance_id: Some("worker-a".into()), ..args("", RANGE_FIRST) };
    let out = g.join(5_000, restarted, 1, || "a-2".to_string());
    assert_eq!(g.state, ClassicState::Stable, "no rebalance");
    let [stable] = &persisted(&out)[..] else { panic!("one Persist: {out:?}") };
    assert_eq!(out.len(), 1, "the join is answered once its record is written: {out:?}");
    assert!(stable.members.contains_key("a-2") && !stable.members.contains_key("a"));
    assert_eq!(stable.leader.as_deref(), Some("a-2"));
    assert_eq!(stable.generation, 7);
    let out = g.persisted(5_050, 7, seq_of(&out));
    let (error, generation, protocol, leader, member_id, members) = join_of(&out, 1);
    assert_eq!((error, generation, protocol.as_deref(), member_id.as_str()), (0, 7, Some("range"), "a-2"));
    // As Kafka answers a JoinGroup below v9: the leader before the
    // replacement, so the new instance syncs as a follower and gets its
    // assignment back.
    assert_eq!(leader.as_deref(), Some("a"));
    assert!(members.is_empty());
    assert!(matches!(out[..], [Completion::Join { skip_assignment: false, .. }]));
    let out = g.sync(5_100, "a-2", Some("worker-a"), 7, None, None, vec![], 2);
    assert_eq!(sync_of(&out, 2), (0, Some("range".into()), Bytes::from_static(b"for-a")));
    // The old member id is fenced from then on.
    assert_eq!(g.heartbeat(5_200, "a", Some("worker-a"), 7), FENCED_INSTANCE_ID);
    let out = g.sync(5_200, "a", Some("worker-a"), 7, None, None, vec![], 3);
    assert_eq!(sync_of(&out, 3).0, FENCED_INSTANCE_ID);
    let out = g.join(5_200, JoinArgs { instance_id: Some("worker-a".into()), ..args("a", RANGE_FIRST) }, 4, no_id);
    assert_eq!(join_of(&out, 4).0, FENCED_INSTANCE_ID);
    let (codes, _) = g.leave(5_300, vec![("a".into(), Some("worker-a".into()))]);
    assert_eq!(codes, [FENCED_INSTANCE_ID]);
    assert_eq!(g.heartbeat(5_300, "a-2", Some("worker-a"), 7), 0);
    assert_eq!(g.state, ClassicState::Stable);
}

#[test]
fn protocols_with_no_common_name_get_inconsistent_group_protocol() {
    let mut g = Group::loaded(generation_7(), 0);
    let out = g.join(10, args("", &["sticky"]), 1, || "x".into());
    assert_eq!(join_of(&out, 1).0, INCONSISTENT_GROUP_PROTOCOL);
    let out = g.join(10, JoinArgs { protocol_type: "connect".into(), ..args("", RANGE_FIRST) }, 2, || "y".into());
    assert_eq!(join_of(&out, 2).0, INCONSISTENT_GROUP_PROTOCOL);
    assert_eq!(g.state, ClassicState::Stable, "the group is untouched");
    // An empty group takes any type, but not an empty list of protocols.
    let mut g = new_group();
    let out = g.join(10, args("", &[]), 3, || "z".into());
    assert_eq!(join_of(&out, 3).0, INCONSISTENT_GROUP_PROTOCOL);
    assert_eq!(g.state, ClassicState::Empty);
}

#[test]
fn a_session_timeout_below_6000_ms_gets_invalid_session_timeout() {
    let mut g = new_group();
    for (ms, waiter) in [(5_999, 1), (1_800_001, 2)] {
        let out = g.join(0, JoinArgs { session_timeout_ms: ms, ..args("", RANGE_FIRST) }, waiter, no_id);
        assert_eq!(join_of(&out, waiter).0, INVALID_SESSION_TIMEOUT);
    }
    assert_eq!(g.state, ClassicState::Empty);
    let out = g.join(0, JoinArgs { session_timeout_ms: 6_000, ..args("", RANGE_FIRST) }, 3, || "m-1".into());
    assert!(out.is_empty(), "6000 ms is allowed: {out:?}");
}

#[test]
fn a_loaded_stable_group_answers_heartbeats_of_its_generation() {
    let mut g = Group::loaded(generation_7(), 1_000);
    assert_eq!(g.state, ClassicState::Stable);
    // Every session starts at the load.
    assert_eq!(g.next_deadline(), Some(1_000 + 45_000));
    assert_eq!(g.heartbeat(2_000, "a", Some("worker-a"), 7), 0);
    assert_eq!(g.heartbeat(2_000, "b", None, 7), 0);
    assert_eq!(g.heartbeat(2_000, "b", None, 6), ILLEGAL_GENERATION);
    assert_eq!(g.heartbeat(2_000, "nobody", None, 7), UNKNOWN_MEMBER_ID);
    assert_eq!(g.heartbeat(2_000, "b", Some("worker-a"), 7), FENCED_INSTANCE_ID);
    assert_eq!(g.heartbeat(2_000, "a", Some("worker-x"), 7), UNKNOWN_MEMBER_ID);
    assert_eq!(g.next_deadline(), Some(2_000 + 45_000), "heartbeats renew the sessions");
    // An empty group loads empty, its generation kept.
    let empty = ClassicStable { members: BTreeMap::new(), leader: None, protocol: None, ..generation_7() };
    let g = Group::loaded(empty, 0);
    assert_eq!((g.state, g.stable.generation), (ClassicState::Empty, 7));
}

#[test]
fn a_leave_removes_the_member_and_rebalances() {
    let mut g = Group::loaded(generation_7(), 0);
    let (codes, out) = g.leave(10, vec![("b".into(), None), ("nobody".into(), None)]);
    assert_eq!(codes, [0, UNKNOWN_MEMBER_ID]);
    assert!(out.is_empty());
    assert_eq!(g.state, ClassicState::PreparingRebalance);
    // An administrator removes a static member by its instance id alone.
    let (codes, out) = g.leave(20, vec![(String::new(), Some("worker-a".into()))]);
    assert_eq!(codes, [0]);
    assert_eq!(g.state, ClassicState::Empty);
    assert_eq!(persisted(&out)[0].generation, 8);
}

#[test]
fn a_followers_sync_before_the_generation_is_persisted_waits_for_it() {
    let mut ids = Ids(0);
    let (mut g, _, now) = three_joined(&mut ids);
    let assignments = vec![("m-1".to_string(), Bytes::from_static(b"p0")), ("m-2".into(), Bytes::from_static(b"p1"))];
    let out = g.sync(now, "m-1", None, 1, None, None, assignments, 11);
    let seq = seq_of(&out);
    // Before the record is written a follower's sync waits, and the
    // assignment it would get is not in effect yet.
    assert!(g.sync(now + 1, "m-2", None, 1, None, None, vec![], 12).is_empty());
    assert_eq!(g.state, ClassicState::CompletingRebalance);
    assert_eq!(g.stable.members["m-2"].assignment, Bytes::new());
    assert_eq!(g.heartbeat(now + 2, "m-3", None, 1), 0);
    // A second sync of the same member replaces the first, which is told
    // to rejoin rather than left unanswered.
    let out = g.sync(now + 3, "m-2", None, 1, None, None, vec![], 22);
    assert_eq!(sync_of(&out, 12).0, REBALANCE_IN_PROGRESS);
    let out = g.persisted(now + 4, 1, seq);
    assert_eq!(sync_of(&out, 11).2, Bytes::from_static(b"p0"));
    assert_eq!(sync_of(&out, 22), (0, Some("range".into()), Bytes::from_static(b"p1")));
    assert_eq!(g.state, ClassicState::Stable);
    // Applied again, the record changes nothing.
    assert!(g.persisted(now + 5, 1, seq).is_empty());
}

#[test]
fn a_rebalance_before_the_generation_is_persisted_answers_waiting_syncs_rebalance_in_progress_and_persisted_does_nothing()
 {
    let mut ids = Ids(0);
    let (mut g, _, now) = three_joined(&mut ids);
    assert!(g.sync(now, "m-2", None, 1, None, None, vec![], 12).is_empty());
    let out = g.sync(now, "m-1", None, 1, None, None, vec![("m-2".into(), Bytes::from_static(b"p1"))], 11);
    let first = seq_of(&out);
    // A new member starts generation 2 before generation 1 is written.
    let out = g.join(now + 10, args("", RANGE_FIRST), 4, ids.next());
    assert_eq!(g.state, ClassicState::PreparingRebalance);
    assert_eq!(sync_of(&out, 11).0, REBALANCE_IN_PROGRESS);
    assert_eq!(sync_of(&out, 12).0, REBALANCE_IN_PROGRESS);
    // The record of generation 1 written late gives out nothing.
    assert!(g.persisted(now + 20, 1, first).is_empty());
    assert_eq!(g.state, ClassicState::PreparingRebalance);
    assert_eq!(g.stable.members["m-2"].assignment, Bytes::new());
    // Generation 2 completes and its leader syncs; generation 1's record,
    // applied only now, still gives out nothing, and 2's takes effect.
    g.join(now + 30, args("m-1", RANGE_FIRST), 21, no_id);
    g.join(now + 30, args("m-2", &["roundrobin", "range"]), 22, no_id);
    let out = g.join(now + 30, args("m-3", RANGE_FIRST), 23, no_id);
    assert_eq!(join_of(&out, 21).1, 2);
    let out = g.sync(now + 40, "m-1", None, 2, None, None, vec![("m-4".into(), Bytes::from_static(b"p4"))], 31);
    assert_eq!(persisted(&out)[0].generation, 2);
    let second = seq_of(&out);
    assert!(g.persisted(now + 50, 1, first).is_empty());
    assert_eq!(g.state, ClassicState::CompletingRebalance);
    let out = g.persisted(now + 60, 2, second);
    assert_eq!(sync_of(&out, 31).0, 0);
    assert_eq!(g.state, ClassicState::Stable);
    assert_eq!(g.stable.members["m-4"].assignment, Bytes::from_static(b"p4"));
}

#[test]
fn a_static_leader_rejoining_at_v9_gets_skip_assignment_and_the_member_list() {
    let mut g = Group::loaded(generation_7(), 0);
    let restarted =
        JoinArgs { instance_id: Some("worker-a".into()), supports_skip_assignment: true, ..args("", RANGE_FIRST) };
    let out = g.join(5_000, restarted, 1, || "a-2".to_string());
    let seq = seq_of(&out);
    assert_eq!(out.len(), 1, "the join waits for its record: {out:?}");
    assert!(g.persisted(5_010, 6, seq).is_empty(), "another generation's record");
    let out = g.persisted(5_020, 7, seq);
    let (error, generation, _, leader, member_id, members) = join_of(&out, 1);
    assert_eq!((error, generation, member_id.as_str()), (0, 7, "a-2"));
    assert_eq!(leader.as_deref(), Some("a-2"), "the new id is named leader");
    assert_eq!(members, ["a-2", "b"]);
    assert!(matches!(out[..], [Completion::Join { skip_assignment: true, .. }]));
    assert_eq!(g.state, ClassicState::Stable);
    assert!(g.persisted(5_030, 7, seq).is_empty(), "answered once");
}

#[test]
fn a_waiter_that_is_replaced_or_left_behind_is_answered() {
    let mut g = Group::loaded(generation_7(), 0);
    assert!(g.join(10, args("", RANGE_FIRST), 1, || "m-1".into()).is_empty());
    // The same member joins again: its first join is told to rejoin.
    let out = g.join(20, args("m-1", RANGE_FIRST), 2, no_id);
    assert_eq!(join_of(&out, 1).0, REBALANCE_IN_PROGRESS);
    // It leaves while its second join waits: that one is answered too.
    let (codes, out) = g.leave(30, vec![("m-1".into(), None)]);
    assert_eq!(codes, [0]);
    let (error, _, _, _, member_id, _) = join_of(&out, 2);
    assert_eq!((error, member_id.as_str()), (UNKNOWN_MEMBER_ID, ""));
}

#[test]
fn a_static_rejoin_while_completing_starts_a_rebalance() {
    let mut g = Group::loaded(generation_7(), 0);
    g.join(10, args("", RANGE_FIRST), 1, || "m-1".into());
    g.join(20, JoinArgs { instance_id: Some("worker-a".into()), ..args("a", RANGE_FIRST) }, 2, no_id);
    g.join(30, args("b", RANGE_FIRST), 3, no_id);
    assert_eq!(g.state, ClassicState::CompletingRebalance);
    assert!(g.sync(40, "b", None, 8, None, None, vec![], 13).is_empty());
    // The leader may already have assigned to the old id: rebalance.
    let restarted = JoinArgs { instance_id: Some("worker-a".into()), ..args("", RANGE_FIRST) };
    let out = g.join(50, restarted, 4, || "a-2".into());
    assert_eq!(g.state, ClassicState::PreparingRebalance);
    assert_eq!(sync_of(&out, 13).0, REBALANCE_IN_PROGRESS);
    assert!(persisted(&out).is_empty());
    assert_eq!(g.heartbeat(60, "a", Some("worker-a"), 8), FENCED_INSTANCE_ID);
}

#[test]
fn a_pending_member_id_that_expires_completes_the_join_phase() {
    let mut g = Group::loaded(generation_7(), 0);
    // The leader's rejoin starts a rebalance; a member id handed out
    // meanwhile holds its completion back.
    let a = JoinArgs { instance_id: Some("worker-a".into()), ..args("a", RANGE_FIRST) };
    assert!(g.join(100, a, 1, no_id).is_empty());
    let out = g.join(150, JoinArgs { require_known_member_id: true, ..args("", RANGE_FIRST) }, 2, || "m-1".into());
    assert_eq!(join_of(&out, 2).0, MEMBER_ID_REQUIRED);
    assert!(g.join(200, args("b", RANGE_FIRST), 3, no_id).is_empty());
    assert_eq!(g.state, ClassicState::PreparingRebalance);
    assert!(g.tick(45_149).is_empty());
    // Its session ends before the rebalance timeout (60,100 ms).
    let out = g.tick(45_150);
    assert_eq!(g.state, ClassicState::CompletingRebalance);
    assert_eq!(join_of(&out, 1).5, ["a", "b"]);
}

#[test]
fn a_second_static_replacements_join_waits_for_its_own_record() {
    // A rolling restart: worker-a and then b (made static here) restart
    // close together, each in a record of its own within generation 7.
    let mut stable = generation_7();
    stable.members.get_mut("b").unwrap().instance_id = Some("worker-b".into());
    let mut g = Group::loaded(stable.clone(), 0);
    let restart = |instance: &str| JoinArgs { instance_id: Some(instance.into()), ..args("", RANGE_FIRST) };
    let out = g.join(5_000, restart("worker-a"), 1, || "a-2".into());
    let first = seq_of(&out);
    let out = g.join(5_010, restart("worker-b"), 2, || "b-2".into());
    let second = seq_of(&out);
    assert!(out.len() == 1 && second > first, "{out:?}");
    // Only the first record is written: only a-2 is answered.
    let out = g.persisted(5_020, 7, first);
    assert_eq!(join_of(&out, 1).4, "a-2");
    assert_eq!(out.len(), 1, "b-2 waits for its own record: {out:?}");
    // The second answers b-2.
    let out = g.persisted(5_030, 7, second);
    assert_eq!(join_of(&out, 2).4, "b-2");
    assert_eq!(out.len(), 1);

    // A later record of the generation holds the earlier one's state too,
    // so applying it releases both.
    let mut g = Group::loaded(stable, 0);
    g.join(5_000, restart("worker-a"), 1, || "a-2".into());
    let out = g.join(5_010, restart("worker-b"), 2, || "b-2".into());
    let out = g.persisted(5_020, 7, seq_of(&out));
    assert_eq!((join_of(&out, 1).0, join_of(&out, 2).0), (0, 0));

    // The same instance's join retried with no member id: a-2 is fenced at
    // once, and a-3 is answered only by its own record.
    let mut g = Group::loaded(generation_7(), 0);
    let out = g.join(5_000, restart("worker-a"), 1, || "a-2".into());
    let first = seq_of(&out);
    let out = g.join(5_010, restart("worker-a"), 2, || "a-3".into());
    assert_eq!(join_of(&out, 1).0, FENCED_INSTANCE_ID);
    let second = seq_of(&out);
    assert!(g.persisted(5_020, 7, first).is_empty(), "a-3's record is not written yet");
    let out = g.persisted(5_030, 7, second);
    assert_eq!(join_of(&out, 2).4, "a-3");
}

#[test]
fn a_repeated_leader_sync_takes_effect_with_its_own_record() {
    let mut ids = Ids(0);
    let (mut g, _, now) = three_joined(&mut ids);
    let out = g.sync(now, "m-1", None, 1, None, None, vec![("m-2".into(), Bytes::from_static(b"old"))], 11);
    let first = seq_of(&out);
    // The leader syncs again: its first sync is told to rejoin, and a new
    // record holds the new assignments.
    let out = g.sync(now + 10, "m-1", None, 1, None, None, vec![("m-2".into(), Bytes::from_static(b"new"))], 12);
    assert_eq!(sync_of(&out, 11).0, REBALANCE_IN_PROGRESS);
    let second = seq_of(&out);
    assert_eq!(persisted(&out)[0].members["m-2"].assignment, Bytes::from_static(b"new"));
    // The first record's commit gives out nothing it does not hold.
    assert!(g.persisted(now + 20, 1, first).is_empty());
    assert_eq!(g.state, ClassicState::CompletingRebalance);
    assert_eq!(g.stable.members["m-2"].assignment, Bytes::new());
    let out = g.persisted(now + 30, 1, second);
    assert_eq!(sync_of(&out, 12).0, 0);
    assert_eq!(g.state, ClassicState::Stable);
    assert_eq!(g.stable.members["m-2"].assignment, Bytes::from_static(b"new"));
}

#[test]
fn a_commit_needs_the_current_generation_and_a_member_and_is_taken_until_the_generation_awaits_its_assignment() {
    let mut g = Group::loaded(generation_7(), 0);
    assert_eq!(g.commit_check(100, "a", Some("worker-a"), 7, false), Ok(()));
    assert_eq!(g.commit_check(100, "b", None, 7, false), Ok(()));
    assert_eq!(g.commit_check(100, "b", None, 6, false), Err(ILLEGAL_GENERATION), "an old generation");
    assert_eq!(g.commit_check(100, "b", None, 8, false), Err(ILLEGAL_GENERATION), "a generation to come");
    assert_eq!(g.commit_check(100, "c", None, 7, false), Err(UNKNOWN_MEMBER_ID));
    assert_eq!(g.commit_check(100, "b", Some("worker-a"), 7, false), Err(FENCED_INSTANCE_ID));
    assert_eq!(
        g.commit_check(100, "", None, -1, false),
        Err(UNKNOWN_MEMBER_ID),
        "no member id while the group has members"
    );
    // A new member starts a rebalance: the generation's members still commit, as Kafka's consumers do before they
    // rejoin.
    let mut ids = Ids(0);
    assert!(g.join(1_000, args("", RANGE_FIRST), 1, ids.next()).is_empty());
    assert_eq!(g.state, ClassicState::PreparingRebalance);
    assert_eq!(g.commit_check(1_100, "b", None, 7, false), Ok(()));
    let a = JoinArgs { instance_id: Some("worker-a".into()), ..args("a", RANGE_FIRST) };
    assert!(g.join(1_200, a, 2, no_id).is_empty());
    g.join(1_300, args("b", RANGE_FIRST), 3, no_id);
    assert_eq!(g.state, ClassicState::CompletingRebalance);
    assert_eq!(g.commit_check(1_400, "b", None, 8, false), Err(REBALANCE_IN_PROGRESS));
    assert_eq!(g.commit_check(1_400, "b", None, 7, false), Err(ILLEGAL_GENERATION));
}

/// A `TxnOffsetCommit` (Kafka's `validateTransactionalOffsetCommit`): no member fields are taken whatever the group
/// holds, fields that are given are checked as for a plain commit, and the generation awaiting its assignment does not
/// refuse it.
#[test]
fn a_transactional_commit_needs_no_member_fields_and_checks_the_ones_given() {
    let mut g = Group::loaded(generation_7(), 0);
    assert_eq!(g.commit_check(100, "", None, -1, true), Ok(()), "no member fields while the group has members");
    assert_eq!(g.commit_check(100, "b", None, 7, true), Ok(()));
    assert_eq!(g.commit_check(100, "b", None, 6, true), Err(ILLEGAL_GENERATION), "an old generation");
    assert_eq!(g.commit_check(100, "c", None, 7, true), Err(UNKNOWN_MEMBER_ID));
    assert_eq!(g.commit_check(100, "b", Some("worker-a"), 7, true), Err(FENCED_INSTANCE_ID));
    assert_eq!(g.commit_check(100, "", None, 0, true), Err(UNKNOWN_MEMBER_ID), "a generation without a member");
    let mut ids = Ids(0);
    assert!(g.join(1_000, args("", RANGE_FIRST), 1, ids.next()).is_empty());
    let a = JoinArgs { instance_id: Some("worker-a".into()), ..args("a", RANGE_FIRST) };
    assert!(g.join(1_200, a, 2, no_id).is_empty());
    g.join(1_300, args("b", RANGE_FIRST), 3, no_id);
    assert_eq!(g.state, ClassicState::CompletingRebalance);
    assert_eq!(g.commit_check(1_400, "b", None, 8, true), Ok(()), "taken while the generation awaits its assignment");
    assert_eq!(g.commit_check(1_400, "b", None, 7, true), Err(ILLEGAL_GENERATION));
}

#[test]
fn a_commit_without_a_member_id_is_taken_only_while_the_group_is_empty() {
    let mut g = new_group();
    assert_eq!(g.commit_check(0, "", None, -1, false), Ok(()));
    // Generation −1 is enough while the group is empty, whatever member id comes with it, as in Kafka.
    assert_eq!(g.commit_check(0, "x", None, -1, false), Ok(()));
    assert_eq!(g.commit_check(0, "", None, 0, false), Err(UNKNOWN_MEMBER_ID));
}

#[test]
fn a_commit_renews_the_member_s_session() {
    let mut g = Group::loaded(generation_7(), 0);
    // Sessions of 45 s from 0; commits alone keep b in the group past that.
    for now in [30_000, 60_000, 90_000] {
        g.tick(now);
        assert_eq!(g.commit_check(now, "b", None, 7, false), Ok(()), "at {now}");
        g.heartbeat(now, "a", Some("worker-a"), 7);
    }
    g.tick(100_000);
    assert!(g.stable.members.contains_key("b"), "b kept its place by committing");
}

#[test]
fn a_classic_record_longer_than_a_batch_is_not_made() {
    let mut g = stable();
    let member = |len: usize| ClassicMember {
        client_id: "c".into(),
        session_timeout_ms: 10_000,
        rebalance_timeout_ms: 10_000,
        protocols: vec![("range".into(), Bytes::from(vec![7u8; len]))],
        ..ClassicMember::default()
    };
    g.members = [("a".to_string(), member(400 * 1024)), ("b".to_string(), member(400 * 1024))].into();
    assert!(classic_fits("billing", &g), "two of 400 KiB fit");
    g.members.insert("c".into(), member(400 * 1024));
    assert!(!classic_fits("billing", &g), "a third does not");
    assert_eq!(classic_record("billing", &g, true), Err(crate::groups::Unwritten::TooLarge));
}

/// Generation 7 with `a`'s assignment `len` bytes long, the group bounded as the coordinator bounds it, by its key.
fn generation_7_assigned(len: usize) -> Group {
    let mut stable = generation_7();
    stable.members.get_mut("a").unwrap().assignment = Bytes::from(vec![1u8; len]);
    Group::loaded(stable, 0).keyed("g")
}

#[test]
fn a_static_replacement_that_would_not_fit_one_record_is_refused_and_nothing_is_asked_to_be_written() {
    // `a`'s new instance keeps `a`'s 600 KiB assignment, as Kafka moves it, and brings 500 KiB of metadata: the
    // record it would ask for is longer than a batch, though the new member alone would fit.
    let mut g = generation_7_assigned(600 * 1024);
    let before = g.stable.clone();
    let big = vec![("range".to_string(), Bytes::from(vec![7u8; 500 * 1024]))];
    let replacement = JoinArgs { instance_id: Some("worker-a".into()), protocols: big, ..args("", RANGE_FIRST) };
    let out = g.join(1, replacement, 1, || "a-2".into());
    assert!(persisted(&out).is_empty(), "no record too long for a batch is asked for: {} asked", persisted(&out).len());
    assert_eq!(join_of(&out, 1).0, UNKNOWN_SERVER_ERROR);
    assert_eq!(g.stable, before, "the group stays as it was");
    assert_eq!(g.heartbeat(2, "a", Some("worker-a"), 7), NONE, "the old instance keeps its place");
    // With metadata that fits beside the assignment it moves, the replacement is written as before.
    let small = JoinArgs { instance_id: Some("worker-a".into()), ..args("", RANGE_FIRST) };
    let out = g.join(3, small, 2, || "a-3".into());
    let records = persisted(&out);
    assert_eq!(records.len(), 1, "{} completions", out.len());
    assert_eq!(records[0].members["a-3"].assignment.len(), 600 * 1024, "the assignment moves with the place");
}

#[test]
fn a_join_is_measured_without_the_assignments_the_next_generation_replaces() {
    // 900 KiB of assignments now; a new member of 300 KiB of metadata starts a rebalance whose record carries the
    // leader's new assignments, so it is taken, and the leader's sync is what must fit.
    let mut g = generation_7_assigned(900 * 1024);
    let joining = JoinArgs {
        protocols: vec![("range".to_string(), Bytes::from(vec![7u8; 300 * 1024]))],
        ..args("", RANGE_FIRST)
    };
    let out = g.join(1, joining, 1, || "c".into());
    assert!(
        out.iter().all(|c| !matches!(c, Completion::Join { error, .. } if *error == UNKNOWN_SERVER_ERROR)),
        "the join is taken"
    );
    assert!(g.stable.members.contains_key("c"));
}
