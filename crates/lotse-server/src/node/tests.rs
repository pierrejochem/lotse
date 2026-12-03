use super::*;
use lotse_sim::Sim;

fn config(peers: &[NodeId], id: NodeId, join: bool) -> NodeConfig {
    NodeConfig {
        id,
        listen: format!("n{id}:7000"),
        peers: peers.iter().map(|p| (*p, format!("n{p}:7000"))).collect(),
        groups: vec![1, 2],
        tick: Duration::from_millis(10),
        election_timeout: Duration::from_millis(10) * 10,
        heartbeat_interval: Duration::from_millis(10) * 2,
        pre_vote: true,
        log: LogConfig::default(),
        client_listen: None,
        client_addrs: BTreeMap::new(),
        zones: Default::default(),
        streams: Vec::new(),
        queues: Vec::new(),
        exchanges: Vec::new(),
        group_session_timeout: crate::DEFAULT_GROUP_SESSION_TIMEOUT,
        group_heartbeat_interval: crate::DEFAULT_GROUP_HEARTBEAT_INTERVAL,
        metadata: Some(1),
        coordinator: Some(2),
        max_producers: crate::DEFAULT_MAX_PRODUCERS,
        producer_expiration: crate::DEFAULT_PRODUCER_EXPIRATION,
        leader_settle: crate::DEFAULT_LEADER_SETTLE,
        follower_max_lag: crate::DEFAULT_FOLLOWER_MAX_LAG,
        disk_free_limit: crate::FreeLimit::default(),
        disk_check_interval: crate::DEFAULT_DISK_CHECK_INTERVAL,
        quota_check_interval: crate::DEFAULT_QUOTA_CHECK_INTERVAL,
        connections_per_ip_per_s: crate::DEFAULT_CONNECTIONS_PER_IP_PER_S,
        max_batch_bytes: crate::DEFAULT_MAX_BATCH_BYTES,
        kafka: None,
        audit: crate::AuditConfig::default(),
        versions: Default::default(),
        auth: AuthConfig::none(),
        retention: RetentionConfig::keep(),
        join,
    }
}

#[test]
fn the_first_voters_are_those_of_the_first_start() {
    Sim::new(1).run(|rt| async move {
        let first = first_voters(&rt, &config(&[1, 2, 3], 1, false)).await.unwrap();
        assert_eq!(first, vec![1, 2, 3]);
        // A power loss, then a configuration that lists a node added since.
        rt.crash();
        let again = first_voters(&rt, &config(&[1, 2, 3, 4], 1, false)).await.unwrap();
        assert_eq!(again, vec![1, 2, 3], "a longer node list never changes who the groups started with");
        let host = rt.node("n4");
        let joining = first_voters(&host, &config(&[1, 2, 3, 4], 4, true)).await.unwrap();
        assert_eq!(joining, vec![1, 2, 3], "a joining node starts outside them");
    });
}

#[test]
fn a_moved_replica_leaves_only_its_term_and_vote() {
    use lotse_raft::HardState;
    use lotse_rt::{Disk, OpenMode, SegmentFile};
    Sim::new(2).run(|rt| async move {
        let dir = group_dir(42);
        rt.create_dir_all(&dir.join("log")).await.unwrap();
        let hs = HardState { term: 7, vote: Some(2), commit: 9 };
        crate::replica::write_atomic(&rt, &dir, crate::replica::HARD_STATE, crate::replica::encode_hard_state(&hs))
            .await
            .unwrap();
        for f in [dir.join("snapshot"), dir.join("log").join("00000000000000000000.log")] {
            let file = rt.open(&f, OpenMode::CreateOrOpen).await.unwrap();
            file.append(Bytes::from_static(b"data")).await.unwrap();
            file.sync().await.unwrap();
        }
        forget_group_log(&rt, &dir, 31).await.unwrap();
        let kept = crate::replica::read_file(&rt, &dir.join(crate::replica::HARD_STATE)).await.unwrap().unwrap();
        let kept = crate::replica::decode_hard_state(kept).unwrap();
        assert_eq!(
            kept,
            HardState { term: 7, vote: Some(2), commit: 0 },
            "the term and vote stay, nothing is committed"
        );
        let mut left = rt.list(&dir).await.unwrap();
        left.sort();
        assert_eq!(left, vec![dir.join(crate::replica::MOVED), dir.join(crate::replica::HARD_STATE)]);
        assert!(rt.list(&dir.join("log")).await.is_err(), "the log is gone");
        // A replica of the group opens from that state again, empty.
        let raft = Config::new(1, vec![1]);
        let r = Replica::open_with(rt.clone(), dir, raft, NoState, LogConfig::default(), ReplicaOptions::default())
            .await
            .unwrap();
        assert_eq!(r.raft_ref().term(), 7);
        assert_eq!(r.raft_ref().last_index(), 0);
        // It grants no vote, not even to a candidate in a newer term, until
        // it holds a membership newer than the move.
        let mut r = r;
        let ask = |term| lotse_raft::Message::Vote { term, last_index: 3, last_term: 7, pre: false, transfer: false };
        r.step(1, ask(8));
        assert_eq!(r.raft_ref().term(), 7, "the request did not even reach Raft");
        // Nor does it elect itself, though the group started with this node
        // alone: an empty replica must not win a term of its own and commit
        // what contradicts the group's log.
        for _ in 0..200 {
            r.tick();
        }
        assert_ne!(r.raft_ref().role(), lotse_raft::Role::Leader, "a replica that may not vote never campaigns");
        assert_eq!(r.raft_ref().term(), 7);
        // A group never held here leaves nothing behind.
        forget_group_log(&rt, &group_dir(43), 31).await.unwrap();
        assert!(rt.list(&group_dir(43)).await.is_err());
    });
}

#[test]
fn a_moved_replica_votes_again_once_placed_here_again() {
    use crate::replica::may_vote;
    assert!(may_vote(None, 0), "a replica never moved votes");
    assert!(!may_vote(Some(31), 0) && !may_vote(Some(31), 31), "not with the membership it had, or older");
    assert!(may_vote(Some(31), 32), "with the membership that placed it here again");
}

#[derive(Debug, Default)]
struct NoState;

impl StateMachine for NoState {
    fn apply(&mut self, _: &lotse_record::Batch) {}
    fn snapshot(&self) -> Bytes {
        Bytes::new()
    }
    fn restore(&mut self, _: &[u8]) -> Result<(), String> {
        Ok(())
    }
}

#[test]
fn a_node_not_listed_yet_is_heard_only_for_the_metadata_group() {
    let beat = |g| (g, lotse_raft::Message::TimeoutNow { term: 9 });
    let frame = || (5, vec![beat(1), beat(7)]);
    let groups = |i: Option<Incoming>| i.map(|(_, m)| m.into_iter().map(|(g, _)| g).collect::<Vec<_>>());
    assert_eq!(groups(heard(5, true, false, Some(1), frame())), Some(vec![1, 7]), "a listed node, for every group");
    assert_eq!(groups(heard(5, false, true, Some(1), frame())), Some(vec![1]), "a learned one, for the metadata group");
    assert_eq!(groups(heard(5, false, false, Some(1), frame())), None, "anyone else, not at all");
    assert_eq!(groups(heard(6, true, false, Some(1), frame())), None, "nor a node speaking for another");
}

#[test]
fn a_follower_serves_reads_only_while_it_hears_its_leader_and_keeps_up() {
    let at = |ms: u64| lotse_rt::Instant::from_nanos(ms * 1_000_000);
    let lag = Duration::from_secs(10);
    assert!(follower_current(true, Some(at(1_000)), at(1_000), lag));
    assert!(follower_current(true, Some(at(1_000)), at(11_000), lag), "behind for exactly the limit");
    assert!(!follower_current(true, Some(at(1_000)), at(11_001), lag), "behind for longer");
    assert!(!follower_current(true, None, at(5), lag), "never caught up");
    assert!(!follower_current(false, Some(at(1_000)), at(1_000), lag), "does not hear its leader");
}

#[test]
fn a_leader_report_is_taken_skipped_or_drops_the_link() {
    assert_eq!(take_report(Some(5), true, 5), Report::Take, "a member, for itself");
    assert_eq!(take_report(Some(5), false, 5), Report::Skip, "a learned node: its metadata link stays");
    assert_eq!(take_report(Some(5), true, 6), Report::Drop, "a node speaking for another");
    assert_eq!(take_report(Some(5), false, 6), Report::Drop, "a learned node speaking for another");
    assert_eq!(take_report(None, true, 6), Report::Take, "a network that does not verify peers");
}

#[test]
fn a_change_is_reported_at_most_once_a_heartbeat() {
    let at = |ms: u64| lotse_rt::Instant::from_nanos(ms * 1_000_000);
    let beat = Duration::from_millis(100);
    let next = at(2_000);
    assert!(report_due(true, at(0), None, next, beat), "the first change goes at once");
    assert!(!report_due(true, at(50), Some(at(0)), next, beat), "a change within a heartbeat waits");
    assert!(report_due(true, at(100), Some(at(0)), next, beat), "and goes a heartbeat after the last report");
    assert!(!report_due(false, at(1_999), Some(at(0)), next, beat), "no change: only at the interval");
    assert!(report_due(false, at(2_000), Some(at(0)), next, beat), "the interval's report");
}

#[test]
fn a_leader_report_never_pushes_a_raft_frame_out() {
    let peer = Peer {
        queue: Mutex::new(VecDeque::new()),
        report: Mutex::new(None),
        ready: Signal::default(),
        closed: Signal::default(),
    };
    for i in 0..PEER_QUEUE {
        peer.push(Bytes::from(vec![1, i as u8]));
    }
    for term in 0..10u8 {
        peer.set_report(Bytes::from(vec![2, term]));
    }
    assert_eq!(peer.next_frame(), Some(Bytes::from(vec![2, 9])), "the newest report, once");
    let mut raft = 0;
    while let Some(f) = peer.next_frame() {
        assert_eq!(f[0], 1, "only Raft frames after it");
        raft += 1;
    }
    assert_eq!(raft, PEER_QUEUE, "every Raft frame still queued");
}

#[test]
fn a_learned_node_s_report_leaves_its_metadata_link_alone() {
    use lotse_rt::{Clock, Net};
    Sim::new(1).run(|rt| async move {
        rt.net().verify_peers(true);
        let shared = Arc::new(Shared::default());
        // Node 5 is not listed yet, but learned from the metadata leader (ADR 0050).
        shared.metadata_only.lock().unwrap().insert(5);
        let me = rt.node("n1").with_identity(Some(PeerIdentity::Node(1)));
        let listener = me.listen("n1:7000", Link::Node).await.unwrap();
        let five = rt.node("n5").with_identity(Some(PeerIdentity::Node(5)));
        let conn = five.connect("n1:7000", Link::Node).await.unwrap();
        let (accepted, _) = listener.accept().await.unwrap();
        let reader = rt.spawn(read_from(accepted, shared.clone(), Some(5), Some(1)));
        let beat = |term| wire::encode(5, &[(1, Message::TimeoutNow { term })]);
        let inbox = |s: &Shared| s.inbox.lock().unwrap().iter().map(|(from, m)| (*from, m.len())).collect::<Vec<_>>();

        conn.send(wire::encode_leaders(5, &[(1, 3), (7, 4)])).await.unwrap();
        conn.send(beat(9)).await.unwrap();
        rt.sleep(Duration::from_millis(100)).await;
        assert_eq!(shared.leader_reports_heard.load(std::sync::atomic::Ordering::Relaxed), 0, "the report is skipped");
        assert!(shared.leader_reports.lock().unwrap().is_empty());
        assert_eq!(inbox(&shared), vec![(5, 1)], "the metadata group's frame after it is still heard");

        // A report speaking for another node drops the link: nothing after it is heard.
        conn.send(wire::encode_leaders(6, &[(1, 3)])).await.unwrap();
        conn.send(beat(10)).await.unwrap();
        rt.sleep(Duration::from_millis(100)).await;
        assert_eq!(inbox(&shared), vec![(5, 1)]);
        shared.stop.set();
        reader.await;
    });
}
