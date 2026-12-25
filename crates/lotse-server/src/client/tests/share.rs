//! The share partitions on the data partition's leader (KIP-932,
//! `client/kafka/share.rs`), driven as the node drives them: `G` is the
//! metadata group, the coordinator group and partition 0 of stream 7 at
//! once, and the share-state requests the node would send are served by the
//! coordinator here and their answers handed back.

use std::time::Duration;

use lotse_proto::{DEFAULT_TENANT, ReadShareStateResponse, share_batch_state};

use super::*;
use crate::client::kafka::share::{ShareAck, ShareAnswer, ShareJob, ShareKey, ShareRequest};
use crate::groups::{GroupKind, GroupMeta, MemberMeta};
use crate::share::{AckBatch, AckType, AcquireMode, Range};

fn key() -> ShareKey {
    (DEFAULT_TENANT.into(), "g".into(), 7, 0)
}

/// What the node's task does with a job: sends it to the coordinator's leader and hands the answer back. A code the
/// client would retry and still get stands, like a coordinator not reached, for `COORDINATOR_NOT_AVAILABLE`.
async fn answer_of(d: &mut CoordDriver, groups: &mut Groups, job: &ShareJob) -> ShareAnswer {
    let code = |e: ErrorCode| if e.retriable() { ErrorCode::COORDINATOR_NOT_AVAILABLE } else { e };
    match &job.request {
        ShareRequest::Read(r) => match d.ask(groups, Some(Request::ReadShareState(r.clone()))).await {
            Some(Response::ReadShareState(resp)) if resp.error == ErrorCode::NONE => ShareAnswer::Read(Ok(resp)),
            Some(Response::ReadShareState(resp)) => ShareAnswer::Read(Err(code(resp.error))),
            other => panic!("{other:?}"),
        },
        ShareRequest::Write(w) => match d.ask(groups, Some(Request::WriteShareState(w.clone()))).await {
            Some(Response::Outcome(o)) => ShareAnswer::Written(code(o.error)),
            other => panic!("{other:?}"),
        },
    }
}

/// Serves every share job until none is left, as the node's tasks would; the number served.
async fn serve(d: &mut CoordDriver, groups: &mut Groups) -> usize {
    let mut served = 0;
    loop {
        let jobs = d.clients.take_share_jobs();
        if jobs.is_empty() {
            return served;
        }
        for job in jobs {
            let answer = answer_of(d, groups, &job).await;
            let view = d.view();
            d.clients.share_answered(&job.key, job.generation, answer, &view, groups).await.unwrap();
            served += 1;
        }
    }
}

/// The share partition, loading it first if it is not.
async fn loaded<'a>(d: &'a mut CoordDriver, groups: &mut Groups) -> &'a mut crate::share::SharePartition {
    let view = d.view();
    if !d.clients.shares.is_loaded(&key()) {
        assert!(matches!(d.clients.shares.partition(&key(), &view, groups), Ok(None)), "starts loading");
        serve(d, groups).await;
    }
    match d.clients.shares.partition(&key(), &view, groups) {
        Ok(Some(p)) => p,
        Ok(None) => panic!("still loading"),
        Err(code) => panic!("not served: {code}"),
    }
}

/// The state the coordinator holds.
async fn held(d: &mut CoordDriver, groups: &mut Groups) -> ReadShareStateResponse {
    match d.ask(groups, Some(share_read())).await {
        Some(Response::ReadShareState(r)) => r,
        other => panic!("{other:?}"),
    }
}

/// Writes share group `g` with `members`, each subscribed to stream 7, straight into the coordinator.
async fn put_share_group(groups: &mut Groups, members: &[&str]) {
    let r = groups.get_mut(&G).unwrap();
    let before = r.coordinator().groups().groups.get("g").cloned();
    let mut g =
        GroupMeta { epoch: before.as_ref().map_or(1, |b| b.epoch + 1), kind: GroupKind::Share, ..Default::default() };
    for m in members {
        let member = MemberMeta { epoch: 1, subscribed: BTreeSet::from([7]), ..Default::default() };
        g.members.insert((*m).to_string(), member);
    }
    let record = crate::groups::group_change_record("g", before.as_ref(), &g, true).unwrap();
    r.propose_internal(record).unwrap();
    for _ in 0..3 {
        r.process().await.unwrap();
    }
    let held = r.coordinator().groups().groups.get("g").map_or(0, |g| g.members.len());
    assert_eq!(held, members.len());
}

/// Sets group `g`'s configs in the metadata state.
async fn set_group_configs(groups: &mut Groups, configs: &[(&str, &str)]) {
    let r = groups.get_mut(&G).unwrap();
    let configs = configs.iter().map(|(k, v)| ((*k).to_string(), Some((*v).to_string()))).collect();
    let change =
        crate::metadata::Change::AlterGroupConfig { tenant: DEFAULT_TENANT.into(), group: "g".into(), configs };
    r.propose_internal(crate::metadata::record(&change)).unwrap();
    for _ in 0..3 {
        r.process().await.unwrap();
    }
}

/// A coordinator at cluster version 0.5 whose share group `g` has members `m1` and `m2`.
async fn with_group(rt: &SimRuntime) -> Groups {
    let mut groups = coordinator_at(rt, crate::version::KAFKA_SINCE).await;
    put_share_group(&mut groups, &["m1", "m2"]).await;
    groups
}

/// `G`'s node restarted: the same files, not leading yet.
async fn restarted(rt: &SimRuntime, groups: &mut Groups) {
    groups.remove(&G);
    groups.insert(G, single(rt).await);
}

/// A new term for `G`'s single voter, led with an entry of it applied: a failover to the same node, restarted.
async fn new_term(rt: &SimRuntime, groups: &mut Groups) -> u64 {
    let term = groups[&G].raft_ref().term();
    restarted(rt, groups).await;
    lead(groups.get_mut(&G).unwrap()).await;
    assert!(groups[&G].raft_ref().term() > term);
    groups[&G].raft_ref().term()
}

/// Appends `raw` to partition 0 of stream 7 and commits it; its first offset.
async fn put(groups: &mut Groups, raw: Bytes) -> i64 {
    put_in(groups, G, raw).await
}

/// [`put`] for the partition of group `g`.
async fn put_in(groups: &mut Groups, g: GroupId, raw: Bytes) -> i64 {
    let r = groups.get_mut(&g).unwrap();
    let first = r.raft_ref().last_index() as i64;
    r.propose(raw).unwrap();
    for _ in 0..3 {
        r.process().await.unwrap();
    }
    assert!(r.raft_ref().commit() as i64 > first);
    first
}

/// Appends a batch of six records of which compaction left those at the offsets `keep` names, counted from the
/// batch's first; its first offset. No producer may write one, so it goes past the replica's checks.
async fn put_compacted(groups: &mut Groups, keep: fn(u64) -> bool) -> i64 {
    let mut options = BatchOptions::default();
    options.attributes.compression = lotse_record::Compression::Zstd;
    let mut b = BatchBuilder::new(options);
    for _ in 0..6 {
        b.push(0, None, Some(b"v"), &[]);
    }
    let (b, _) = Batch::parse(&b.finish().unwrap()).unwrap();
    let raw = lotse_record::compact(&b, |r| keep(r.offset)).unwrap().unwrap();
    let r = groups.get_mut(&G).unwrap();
    let (first, _) = r.raft().propose(6, raw).unwrap();
    for _ in 0..3 {
        r.process().await.unwrap();
    }
    first as i64 - 1
}

/// A batch of `n` records.
fn data(n: usize) -> Bytes {
    let mut b = BatchBuilder::new(BatchOptions::default());
    for i in 0..n {
        b.push(0, None, Some(format!("v{i}").as_bytes()), &[]);
    }
    b.finish().unwrap()
}

fn range(first: i64, last: i64) -> [Range; 1] {
    [Range { first, last }]
}

fn accept(first: i64, last: i64) -> AckBatch {
    AckBatch { first, last, types: vec![AckType::Accept] }
}

fn acquire(
    p: &mut crate::share::SharePartition,
    now: Instant,
    member: &str,
    first: i64,
    last: i64,
) -> Vec<(i64, i64, u16)> {
    let now_ms = crate::throttle::millis(now);
    p.acquire(now_ms, member, &range(first, last), 500, AcquireMode::BatchOptimized)
        .into_iter()
        .map(|a| (a.first, a.last, a.delivery_count))
        .collect()
}

#[test]
fn a_new_leader_loads_state_before_it_serves() {
    Sim::new(81).run(|rt| async move {
        let mut groups = with_group(&rt).await;
        let mut d = CoordDriver::new(&rt);
        // An earlier leader's state: 10 to 12 accepted, 13 back once.
        assert_eq!(share_write_code(&mut d, &mut groups, share_write(0, 1, 10)).await, ErrorCode::NONE);

        // Restarted, the node does not serve before it leads, nor as a leader in a term it has applied nothing of
        // yet, and asks nothing meanwhile.
        restarted(&rt, &mut groups).await;
        let view = d.view();
        assert_eq!(d.clients.shares.partition(&key(), &view, &groups).err(), Some(ErrorCode::NOT_LEADER));
        let r = groups.get_mut(&G).unwrap();
        for _ in 0..50 {
            if r.raft_ref().role() == Role::Leader {
                break;
            }
            r.raft().tick();
        }
        assert_eq!(r.raft_ref().role(), Role::Leader);
        assert_ne!(r.raft_ref().log().term_at(r.applied()), Some(r.raft_ref().term()), "nothing of its term applied");
        assert_eq!(d.clients.shares.partition(&key(), &view, &groups).err(), Some(ErrorCode::NOT_LEADER));
        assert!(d.clients.take_share_jobs().is_empty());
        lead(groups.get_mut(&G).unwrap()).await;
        let term = groups[&G].raft_ref().term();

        // Leading, it loads first: one read naming its term, however often it is asked meanwhile.
        assert!(matches!(d.clients.shares.partition(&key(), &view, &groups), Ok(None)));
        assert!(matches!(d.clients.shares.partition(&key(), &view, &groups), Ok(None)));
        let jobs = d.clients.take_share_jobs();
        let [ShareJob { request: ShareRequest::Read(read), .. }] = &jobs[..] else { panic!("{jobs:?}") };
        assert_eq!(read.leader_epoch, term as i32);
        let answer = answer_of(&mut d, &mut groups, &jobs[0]).await;
        d.clients.share_answered(&jobs[0].key, jobs[0].generation, answer, &view, &groups).await.unwrap();

        let p = loaded(&mut d, &mut groups).await;
        assert_eq!(p.next_fetch_offset(), 13, "the record that came back is delivered first");
        assert_eq!(p.settled().start_offset, 13, "10 to 12 are done");
        assert_eq!(acquire(p, view.now, "m1", 13, 13), vec![(13, 13, 3)], "its count goes on");
        // The read claimed the state: a write of the earlier leader is fenced now, wherever it comes from.
        assert_eq!(held(&mut d, &mut groups).await.leader_epoch, term as i32);
        assert_eq!(share_write_code(&mut d, &mut groups, share_write(0, 1, 11)).await, ErrorCode::FENCED_STATE_EPOCH);
    });
}

#[test]
fn latest_starts_at_the_end() {
    Sim::new(82).run(|rt| async move {
        let mut groups = with_group(&rt).await;
        let mut d = CoordDriver::new(&rt);
        let before = groups[&G].readable_end(false) as i64;
        assert!(before > 0);
        let p = loaded(&mut d, &mut groups).await;
        let start = p.settled().start_offset;
        // The claim's record is in the log before the state loads: the end then is one or two past.
        assert!(before < start && start <= groups[&G].readable_end(false) as i64, "latest: the end readers see");
        let state = held(&mut d, &mut groups).await;
        assert_eq!((state.found, state.start_offset), (true, start), "written at once, so a failover keeps it");
    });
}

#[test]
fn earliest_starts_at_the_log_start() {
    Sim::new(95).run(|rt| async move {
        let mut groups = with_group(&rt).await;
        let mut d = CoordDriver::new(&rt);
        set_group_configs(&mut groups, &[("share.auto.offset.reset", "earliest")]).await;
        let start = groups[&G].log_start() as i64;
        assert_eq!(loaded(&mut d, &mut groups).await.settled().start_offset, start);
    });
}

#[test]
fn a_member_that_leaves_gives_its_records_back() {
    Sim::new(83).run(|rt| async move {
        let mut groups = coordinator_at(&rt, crate::version::KAFKA_SINCE).await;
        put_share_group(&mut groups, &["m1", "m2"]).await;
        let mut d = CoordDriver::new(&rt);
        let now = d.now;
        let p = loaded(&mut d, &mut groups).await;
        let s = p.next_fetch_offset();
        assert_eq!(acquire(p, now, "m1", s, s + 4), vec![(s, s + 4, 1)]);
        d.rounds(&mut groups).await;
        serve(&mut d, &mut groups).await;
        // Still a member: nothing changes.
        assert_eq!(loaded(&mut d, &mut groups).await.next_fetch_offset(), s + 5);

        put_share_group(&mut groups, &["m2"]).await;
        d.rounds(&mut groups).await;
        assert!(loaded(&mut d, &mut groups).await.holders().is_empty());
        assert_eq!(serve(&mut d, &mut groups).await, 1, "written in the background");
        let p = loaded(&mut d, &mut groups).await;
        assert_eq!(p.next_fetch_offset(), s, "m1's records are available again");
        let state = held(&mut d, &mut groups).await;
        let batch = state.batches.iter().find(|b| b.first <= s && s <= b.last).expect("named");
        assert_eq!((batch.state, batch.delivery_count), (share_batch_state::AVAILABLE, 1));
        let p = loaded(&mut d, &mut groups).await;
        assert_eq!(acquire(p, now, "m2", s, s + 4), vec![(s, s + 4, 2)], "another member gets them");
    });
}

#[test]
fn a_share_member_times_out_by_the_groups_own_session_timeout() {
    Sim::new(84).run(|rt| async move {
        let mut groups = coordinator_at(&rt, crate::version::KAFKA_SINCE).await;
        set_group_configs(&mut groups, &[("share.session.timeout.ms", "60000")]).await;
        put_share_group(&mut groups, &["m1"]).await;
        let mut d = CoordDriver::new(&rt);
        let start = d.now;
        let p = loaded(&mut d, &mut groups).await;
        let s = p.next_fetch_offset();
        acquire(p, start, "m1", s, s);
        d.rounds(&mut groups).await;
        // The node's session timeout is 45 s; the group's 60 s holds.
        d.now = start + Duration::from_secs(50);
        d.rounds(&mut groups).await;
        assert!(groups[&G].coordinator().groups().groups["g"].members.contains_key("m1"));
        d.now = start + Duration::from_secs(61);
        d.rounds(&mut groups).await;
        let g = groups[&G].coordinator().groups().groups.get("g");
        assert!(g.is_none_or(|g| !g.members.contains_key("m1")), "gone");
        d.rounds(&mut groups).await;
        // Its lock (30 s) ran out first anyway; the record is available and m1 holds nothing.
        serve(&mut d, &mut groups).await;
        let p = loaded(&mut d, &mut groups).await;
        assert!(p.holders().is_empty());
        assert_eq!(p.next_fetch_offset(), s);
    });
}

#[test]
fn a_member_that_leaves_before_its_locks_run_out_is_released_at_once() {
    Sim::new(85).run(|rt| async move {
        let mut groups = coordinator_at(&rt, crate::version::KAFKA_SINCE).await;
        set_group_configs(&mut groups, &[("share.record.lock.duration.ms", "60000")]).await;
        put_share_group(&mut groups, &["m1"]).await;
        let mut d = CoordDriver::new(&rt);
        let start = d.now;
        d.rounds(&mut groups).await;
        let p = loaded(&mut d, &mut groups).await;
        assert_eq!(p.config().lock_duration_ms, 60_000, "the group's own");
        let s = p.next_fetch_offset();
        acquire(p, start, "m1", s, s);
        d.rounds(&mut groups).await;
        // Its session (45 s) ends before its lock (60 s).
        d.now = start + Duration::from_secs(46);
        d.rounds(&mut groups).await;
        d.rounds(&mut groups).await;
        serve(&mut d, &mut groups).await;
        let p = loaded(&mut d, &mut groups).await;
        assert!(p.holders().is_empty(), "released with its session, not its lock");
        assert_eq!(p.next_fetch_offset(), s);
    });
}

#[test]
fn locks_expire_on_the_runtimes_clock() {
    Sim::new(86).run(|rt| async move {
        let mut groups = with_group(&rt).await;
        let mut d = CoordDriver::new(&rt);
        let start = d.now;
        let p = loaded(&mut d, &mut groups).await;
        let s = p.next_fetch_offset();
        assert_eq!(acquire(p, start, "m1", s, s + 2), vec![(s, s + 2, 1)]);
        let before = groups[&G].raft_ref().last_index();
        // Just short of the 30 s lock: still held, and nothing is written.
        d.now = start + Duration::from_millis(29_999);
        d.rounds(&mut groups).await;
        assert_eq!(serve(&mut d, &mut groups).await, 0);
        assert_eq!(groups[&G].raft_ref().last_index(), before);
        assert_eq!(loaded(&mut d, &mut groups).await.next_fetch_offset(), s + 3);
        // At the deadline the round ends the lock: available with the count kept, and written.
        d.now = start + Duration::from_secs(30);
        d.rounds(&mut groups).await;
        assert!(loaded(&mut d, &mut groups).await.holders().is_empty());
        assert_eq!(serve(&mut d, &mut groups).await, 1);
        assert_eq!(loaded(&mut d, &mut groups).await.next_fetch_offset(), s);
        let state = held(&mut d, &mut groups).await;
        let batch = state.batches.iter().find(|b| b.first <= s && s <= b.last).expect("named");
        assert_eq!((batch.state, batch.delivery_count), (share_batch_state::AVAILABLE, 1));
        let now = d.now;
        let p = loaded(&mut d, &mut groups).await;
        assert_eq!(acquire(p, now, "m2", s, s + 2), vec![(s, s + 2, 2)]);
    });
}

#[test]
fn a_failover_makes_acquired_records_available_again() {
    Sim::new(87).run(|rt| async move {
        let mut groups = with_group(&rt).await;
        let mut d = CoordDriver::new(&rt);
        let now = d.now;
        let p = loaded(&mut d, &mut groups).await;
        let s = p.next_fetch_offset();
        assert_eq!(acquire(p, now, "m1", s, s + 4), vec![(s, s + 4, 1)]);
        let view = d.view();
        let ShareAck::Waiting(ticket) = d.clients.shares.acknowledge(&key(), "m1", &[accept(s, s + 1)], &view, &groups)
        else {
            panic!("a change waits for its write")
        };
        assert!(d.clients.shares.take_acks().is_empty(), "not answered before it is written");
        serve(&mut d, &mut groups).await;
        let acks = d.clients.shares.take_acks();
        assert_eq!(acks.len(), 1);
        assert_eq!(acks[0].0, ticket);
        assert!(acks[0].1.as_ref().is_ok_and(|o| o.iter().all(|o| o.error.is_none())), "{acks:?}");
        // m1 still holds s + 2 to s + 4, and acknowledges one more, unwritten when the term ends.
        let ShareAck::Waiting(late) =
            d.clients.shares.acknowledge(&key(), "m1", &[accept(s + 2, s + 2)], &view, &groups)
        else {
            panic!()
        };
        // Its write never reaches the coordinator.
        let [stale] = &d.clients.take_share_jobs()[..] else { panic!() };
        let stale = stale.clone();
        let term = new_term(&rt, &mut groups).await;
        let view = d.view();
        d.clients.shares.round(&view, &groups);
        assert!(!d.clients.shares.is_loaded(&key()), "dropped with the term");
        assert_eq!(d.clients.shares.take_acks(), vec![(late, Err(ErrorCode::NOT_LEADER))], "told to retry");

        let p = loaded(&mut d, &mut groups).await;
        assert_eq!(p.leader_epoch(), term as i32);
        assert_eq!(p.next_fetch_offset(), s + 2, "the accepted records are not delivered again");
        assert!(p.holders().is_empty());
        let got = acquire(p, now, "m2", s, s + 4);
        assert_eq!(got.first().map(|g| (g.0, g.2)), Some((s + 2, 2)), "{got:?}");
        assert_eq!(got.last().map(|g| g.1), Some(s + 4));
        // m2 accepts one; the answer to the earlier load's write, coming late meanwhile, does not answer it.
        let view = d.view();
        let ShareAck::Waiting(mine) =
            d.clients.shares.acknowledge(&key(), "m2", &[accept(s + 2, s + 2)], &view, &groups)
        else {
            panic!()
        };
        d.clients
            .share_answered(&stale.key, stale.generation, ShareAnswer::Written(ErrorCode::NONE), &view, &groups)
            .await
            .unwrap();
        assert!(d.clients.shares.take_acks().is_empty(), "a stale answer answers nothing");
        serve(&mut d, &mut groups).await;
        assert_eq!(d.clients.shares.take_acks().iter().map(|a| a.0).collect::<Vec<_>>(), vec![mine]);
    });
}

#[test]
fn acknowledgements_during_a_write_wait_for_the_next_one() {
    Sim::new(88).run(|rt| async move {
        let mut groups = with_group(&rt).await;
        let mut d = CoordDriver::new(&rt);
        let now = d.now;
        let p = loaded(&mut d, &mut groups).await;
        let s = p.next_fetch_offset();
        acquire(p, now, "m1", s, s + 1);
        let view = d.view();
        let ShareAck::Waiting(first) = d.clients.shares.acknowledge(&key(), "m1", &[accept(s, s)], &view, &groups)
        else {
            panic!()
        };
        let jobs = d.clients.take_share_jobs();
        assert_eq!(jobs.len(), 1);
        let ShareAck::Waiting(second) =
            d.clients.shares.acknowledge(&key(), "m1", &[accept(s + 1, s + 1)], &view, &groups)
        else {
            panic!()
        };
        assert!(d.clients.take_share_jobs().is_empty(), "one write at a time");
        let ShareRequest::Write(w) = &jobs[0].request else { panic!() };
        assert_eq!(w.start_offset, s + 1, "the first accept alone: {w:?}");
        let answer = answer_of(&mut d, &mut groups, &jobs[0]).await;
        d.clients.share_answered(&jobs[0].key, jobs[0].generation, answer, &view, &groups).await.unwrap();
        let acks = d.clients.shares.take_acks();
        assert_eq!(acks.iter().map(|a| a.0).collect::<Vec<_>>(), vec![first]);
        // The next write carries the whole state: both offsets.
        let jobs = d.clients.take_share_jobs();
        let [ShareJob { request: ShareRequest::Write(w), .. }] = &jobs[..] else { panic!("{jobs:?}") };
        assert_eq!(w.start_offset, s + 2, "{w:?}");
        let answer = answer_of(&mut d, &mut groups, &jobs[0]).await;
        d.clients.share_answered(&jobs[0].key, jobs[0].generation, answer, &view, &groups).await.unwrap();
        assert_eq!(d.clients.shares.take_acks().iter().map(|a| a.0).collect::<Vec<_>>(), vec![second]);
    });
}

#[test]
fn a_refused_or_empty_acknowledgement_is_answered_at_once() {
    Sim::new(89).run(|rt| async move {
        let mut groups = with_group(&rt).await;
        let mut d = CoordDriver::new(&rt);
        let now = d.now;
        let p = loaded(&mut d, &mut groups).await;
        let s = p.next_fetch_offset();
        acquire(p, now, "m1", s, s);
        let view = d.view();
        // Another member's record: refused, nothing changed, nothing written.
        let ShareAck::Answered(o) = d.clients.shares.acknowledge(&key(), "m2", &[accept(s, s)], &view, &groups) else {
            panic!()
        };
        assert!(o.iter().all(|o| o.error.is_some()));
        // A renewal changes nothing that is written.
        let renew = AckBatch { first: s, last: s, types: vec![AckType::Renew] };
        let ShareAck::Answered(o) = d.clients.shares.acknowledge(&key(), "m1", &[renew], &view, &groups) else {
            panic!()
        };
        assert!(o.iter().all(|o| o.error.is_none()));
        assert!(d.clients.take_share_jobs().is_empty());
        // Not leading: refused before anything.
        restarted(&rt, &mut groups).await;
        let ack = d.clients.shares.acknowledge(&key(), "m1", &[accept(s, s)], &view, &groups);
        assert_eq!(ack, ShareAck::Refused(ErrorCode::NOT_LEADER));
    });
}

/// Kafka's leader keeps a partition in memory when its state cannot be written. Dropping it would hand out again, on the
/// same leader, what other members hold, and refuse their acknowledgements.
#[test]
fn a_write_that_does_not_get_through_is_made_again_and_members_keep_what_they_hold() {
    Sim::new(90).run(|rt| async move {
        let mut groups = with_group(&rt).await;
        let mut d = CoordDriver::new(&rt);
        let now = d.now;
        let p = loaded(&mut d, &mut groups).await;
        let s = p.next_fetch_offset();
        acquire(p, now, "m1", s, s);
        acquire(p, now, "m2", s + 1, s + 1);
        let view = d.view();
        let ShareAck::Waiting(ticket) = d.clients.shares.acknowledge(&key(), "m1", &[accept(s, s)], &view, &groups)
        else {
            panic!()
        };
        // The coordinator is not reached, twice; the second write has what changed since.
        let mut last = 0;
        for changed in [false, true] {
            let [ShareJob { generation, request: ShareRequest::Write(w), .. }] = &d.clients.take_share_jobs()[..]
            else {
                panic!()
            };
            assert!(w.write > last, "each write has a number of its own");
            last = w.write;
            if changed {
                d.clients.shares.release(&key(), "m2");
                assert!(d.clients.take_share_jobs().is_empty(), "one at a time");
            }
            let lost = ShareAnswer::Written(ErrorCode::COORDINATOR_NOT_AVAILABLE);
            d.clients.share_answered(&key(), *generation, lost, &view, &groups).await.unwrap();
            assert!(d.clients.shares.take_acks().is_empty(), "nobody knows yet");
            assert!(d.clients.shares.is_loaded(&key()));
        }
        serve(&mut d, &mut groups).await;
        let acks = d.clients.shares.take_acks();
        assert!(matches!(&acks[..], [(t, Ok(_))] if *t == ticket), "{acks:?}");
        let state = held(&mut d, &mut groups).await;
        assert_eq!((state.start_offset, state.batches[0].delivery_count), (s + 1, 1));
        let p = loaded(&mut d, &mut groups).await;
        assert_eq!(acquire(p, now, "m1", s, s + 1), [(s + 1, s + 1, 2)], "what was accepted is not handed out");
    });
}

/// A failover forgets the delivery under way, whose count nothing wrote. It must not forget more: a record given back is
/// not handed out again before that is written, as Kafka holds back a record whose state is changing.
#[test]
fn a_record_given_back_is_handed_out_once_that_is_written() {
    Sim::new(126).run(|rt| async move {
        let (mut d, mut groups, conn, s) = holding(&rt, 2, &[]).await;
        share_ack(&mut d, &mut groups, &conn, 2, ("m1", 1, 0), &[(s, s, &[2])]).await;
        d.rounds(&mut groups).await;
        let other = kafka_outbox();
        share_fetch(&mut d, &mut groups, &other, 1, ("m2", 0, 0)).await;
        assert_eq!(acquired(&share_answer(&other).unwrap()), [], "released, and not written yet");
        // A second one comes back while the first is being written: it waits for the write after.
        let [first] = &d.clients.take_share_jobs()[..] else { panic!() };
        let first = first.clone();
        let now = d.now;
        d.now = now + Duration::from_secs(30);
        d.rounds(&mut groups).await;
        let view = d.view();
        let answer = answer_of(&mut d, &mut groups, &first).await;
        d.clients.share_answered(&first.key, first.generation, answer, &view, &groups).await.unwrap();
        share_fetch(&mut d, &mut groups, &other, 2, ("m2", 1, 0)).await;
        assert_eq!(acquired(&share_answer(&other).unwrap()), [(s, s, 2)]);
        serve(&mut d, &mut groups).await;
        share_fetch(&mut d, &mut groups, &other, 3, ("m2", 2, 0)).await;
        assert_eq!(acquired(&share_answer(&other).unwrap()), [(s + 1, s + 1, 2)]);
    });
}

/// A write refused for good is not made again: the state is loaded as the coordinator holds it.
#[test]
fn a_write_refused_for_good_answers_a_retriable_code_and_the_state_is_loaded_again() {
    Sim::new(90).run(|rt| async move {
        let mut groups = with_group(&rt).await;
        let mut d = CoordDriver::new(&rt);
        let now = d.now;
        let p = loaded(&mut d, &mut groups).await;
        let s = p.next_fetch_offset();
        acquire(p, now, "m1", s, s);
        let view = d.view();
        let ShareAck::Waiting(ticket) = d.clients.shares.acknowledge(&key(), "m1", &[accept(s, s)], &view, &groups)
        else {
            panic!()
        };
        let [job] = &d.clients.take_share_jobs()[..] else { panic!() };
        let refused = ShareAnswer::Written(ErrorCode::MESSAGE_TOO_LARGE);
        d.clients.share_answered(&job.key, job.generation, refused, &view, &groups).await.unwrap();
        assert_eq!(d.clients.shares.take_acks(), vec![(ticket, Err(ErrorCode::COORDINATOR_NOT_AVAILABLE))]);
        assert!(!d.clients.shares.is_loaded(&key()));
        // Asked again at once, the failure stands a moment; then it loads what the coordinator holds.
        let err = d.clients.shares.partition(&key(), &view, &groups).err();
        assert_eq!(err, Some(ErrorCode::COORDINATOR_NOT_AVAILABLE));
        assert!(d.clients.take_share_jobs().is_empty());
        d.now = now + Duration::from_millis(100);
        let p = loaded(&mut d, &mut groups).await;
        assert_eq!(p.next_fetch_offset(), s, "the accept was not written, and the record is delivered again");
    });
}

#[test]
fn a_fenced_write_drops_the_partition_and_answers_not_leader() {
    Sim::new(91).run(|rt| async move {
        let mut groups = with_group(&rt).await;
        let mut d = CoordDriver::new(&rt);
        let now = d.now;
        let p = loaded(&mut d, &mut groups).await;
        let s = p.next_fetch_offset();
        acquire(p, now, "m1", s, s);
        // A newer leader of the partition claims the state (this node, between two rounds, does not know it yet).
        let term = groups[&G].raft_ref().term() as i32;
        let view = d.view();
        let Request::ReadShareState(claim) = share_read_at(term + 1) else { unreachable!() };
        d.clients.read_share_state(d.outbox.clone(), 1, &claim, &view, &mut groups);
        for _ in 0..3 {
            groups.get_mut(&G).unwrap().process().await.unwrap();
        }
        assert_eq!(groups[&G].coordinator().shares().get("g", 7, 0).unwrap().leader_epoch, term + 1);
        d.clients.busy.clear();
        let ShareAck::Waiting(ticket) = d.clients.shares.acknowledge(&key(), "m1", &[accept(s, s)], &view, &groups)
        else {
            panic!()
        };
        // The coordinator refuses the write.
        let jobs = d.clients.take_share_jobs();
        let [ShareJob { generation, request: ShareRequest::Write(w), .. }] = &jobs[..] else { panic!("{jobs:?}") };
        let writer = Arc::new(Outbox::default());
        d.clients.write_share_state(writer.clone(), 1, w.clone(), &view, &mut groups);
        let refused = match &drain(&writer, ApiKey::WRITE_SHARE_STATE).0[..] {
            [Response::Outcome(o)] => o.error,
            other => panic!("{other:?}"),
        };
        assert_eq!(refused, ErrorCode::FENCED_STATE_EPOCH);
        d.clients.share_answered(&key(), *generation, ShareAnswer::Written(refused), &view, &groups).await.unwrap();
        assert_eq!(d.clients.shares.take_acks(), vec![(ticket, Err(ErrorCode::NOT_LEADER))]);
        assert!(!d.clients.shares.is_loaded(&key()));
        d.rounds(&mut groups).await;
        drain(&d.outbox, ApiKey::READ_SHARE_STATE);
        let state = held(&mut d, &mut groups).await;
        assert_eq!(state.leader_epoch, term + 1, "the newer leader's state stands");
        assert!(state.batches.iter().all(|b| b.state != share_batch_state::ACKNOWLEDGED), "{state:?}");
        // Loading again, it is told it is behind.
        d.now = now + Duration::from_millis(100);
        let view = d.view();
        assert!(matches!(d.clients.shares.partition(&key(), &view, &groups), Ok(None)));
        serve(&mut d, &mut groups).await;
        assert_eq!(d.clients.shares.partition(&key(), &view, &groups).err(), Some(ErrorCode::NOT_LEADER));
    });
}

#[test]
fn a_changed_group_config_reaches_a_loaded_partition() {
    Sim::new(92).run(|rt| async move {
        let mut groups = with_group(&rt).await;
        let mut d = CoordDriver::new(&rt);
        assert_eq!(loaded(&mut d, &mut groups).await.config().delivery_limit, 5);
        set_group_configs(
            &mut groups,
            &[("share.delivery.count.limit", "3"), ("share.partition.max.record.locks", "100")],
        )
        .await;
        d.rounds(&mut groups).await;
        let config = loaded(&mut d, &mut groups).await.config().clone();
        assert_eq!((config.delivery_limit, config.max_record_locks), (3, 100));
    });
}

/// The coordinator's side: a read naming a leader epoch claims the state for it, as Kafka's
/// `readStateAndMaybeUpdateLeaderEpoch`.
#[test]
fn a_read_with_a_leader_epoch_claims_the_state() {
    Sim::new(93).run(|rt| async move {
        let mut groups = with_group(&rt).await;
        let mut d = CoordDriver::new(&rt);
        // Nothing held: claimed not initialised.
        let before = groups[&G].raft_ref().last_index();
        let Some(Response::ReadShareState(r)) = d.ask(&mut groups, Some(share_read_at(2))).await else { panic!() };
        assert_eq!((r.error, r.found, r.leader_epoch, r.start_offset), (ErrorCode::NONE, true, 2, -1));
        assert_eq!(groups[&G].raft_ref().last_index(), before + 1, "one record");
        // The same claim again changes nothing: its answer was lost, or it is a copy that comes late, when the leader
        // may have loaded and written.
        let at = groups[&G].raft_ref().last_index();
        let Some(Response::ReadShareState(r)) = d.ask(&mut groups, Some(share_read_at(2))).await else { panic!() };
        assert_eq!((r.error, r.leader_epoch, r.state_epoch, r.write), (ErrorCode::NONE, 2, 0, 0));
        // Its record changes nothing either, but only a leader whose records commit answers.
        assert_eq!(groups[&G].raft_ref().last_index(), at + 1, "one record");
        assert_eq!(share_write_code(&mut d, &mut groups, share_write(2, 0, 9)).await, ErrorCode::NONE);
        let Some(Response::ReadShareState(r)) = d.ask(&mut groups, Some(share_read_at(2))).await else { panic!() };
        assert_eq!((r.error, r.state_epoch, r.write, r.start_offset), (ErrorCode::NONE, 0, 9, 9), "it goes on from 9");
        assert_eq!(share_write_code(&mut d, &mut groups, share_write(2, 0, 10)).await, ErrorCode::NONE, "not fenced");
        let at = groups[&G].raft_ref().last_index();
        // A lower leader epoch is fenced.
        let Some(Response::ReadShareState(r)) = d.ask(&mut groups, Some(share_read_at(1))).await else { panic!() };
        assert_eq!(r.error, ErrorCode::FENCED_STATE_EPOCH);
        assert_eq!(groups[&G].raft_ref().last_index(), at);
        // A higher one keeps the state and raises the epoch.
        assert_eq!(share_write_code(&mut d, &mut groups, share_write(2, 1, 10)).await, ErrorCode::NONE);
        let Some(Response::ReadShareState(r)) = d.ask(&mut groups, Some(share_read_at(3))).await else { panic!() };
        assert_eq!((r.error, r.leader_epoch, r.state_epoch, r.start_offset), (ErrorCode::NONE, 3, 1, 10));
        assert_eq!((r.batches.len(), r.write), (2, 10), "it goes on from the number held");
        assert_eq!(share_write_code(&mut d, &mut groups, share_write(2, 1, 11)).await, ErrorCode::FENCED_STATE_EPOCH);
        // While a write is in flight a claim waits: it would overtake it.
        let view = d.view();
        let Request::WriteShareState(w) = share_write(3, 1, 12) else { unreachable!() };
        let writes = Arc::new(Outbox::default());
        d.clients.write_share_state(writes.clone(), 9, w, &view, &mut groups);
        let Request::ReadShareState(claim) = share_read_at(4) else { unreachable!() };
        let claims = Arc::new(Outbox::default());
        d.clients.read_share_state(claims.clone(), 10, &claim, &view, &mut groups);
        let (answers, _) = drain(&claims, ApiKey::READ_SHARE_STATE);
        let [Response::ReadShareState(r)] = &answers[..] else { panic!("{answers:?}") };
        assert_eq!(r.error, ErrorCode::CONCURRENT_GROUP_CHANGE);
        d.rounds(&mut groups).await;
        assert_eq!(held(&mut d, &mut groups).await.leader_epoch, 3, "the write applied; no claim did");
    });
}

/// A write is sent again after a lost answer: the coordinator answers the one it holds as written, and a copy that
/// comes after later writes changes nothing.
#[test]
fn a_share_write_sent_again_is_answered_and_a_late_copy_is_fenced() {
    Sim::new(97).run(|rt| async move {
        let mut groups = with_group(&rt).await;
        let mut d = CoordDriver::new(&rt);
        assert_eq!(share_write_code(&mut d, &mut groups, share_write(2, 1, 10)).await, ErrorCode::NONE);
        let at = groups[&G].raft_ref().last_index();
        assert_eq!(share_write_code(&mut d, &mut groups, share_write(2, 1, 10)).await, ErrorCode::NONE, "again");
        assert_eq!(groups[&G].raft_ref().last_index(), at, "no record");
        assert_eq!(share_write_code(&mut d, &mut groups, share_write(2, 1, 12)).await, ErrorCode::NONE);
        assert_eq!(share_write_code(&mut d, &mut groups, share_write(2, 1, 10)).await, ErrorCode::FENCED_STATE_EPOCH);
        assert_eq!(held(&mut d, &mut groups).await.start_offset, 12, "the later write stands");
    });
}

/// Only the version stands in the way here: a stream of two partitions, whose first claim also writes an `Init`, and a
/// share group with members, so nothing else refuses the claim.
#[test]
fn no_claim_is_written_below_cluster_version_0_5() {
    Sim::new(94).run(|rt| async move {
        let mut groups = coordinator_at(&rt, crate::version::KAFKA_SINCE - 1).await;
        put_share_group(&mut groups, &["m1"]).await;
        let mut d = CoordDriver::new(&rt);
        d.two_partitions = true;
        let before = groups[&G].raft_ref().last_index();
        let Some(Response::ReadShareState(r)) = d.ask(&mut groups, Some(share_read_at(2))).await else { panic!() };
        assert_eq!(r.error, ErrorCode::UNSUPPORTED_VERSION);
        assert_eq!(groups[&G].raft_ref().last_index(), before, "nothing written");
        // A plain read still answers.
        let Some(Response::ReadShareState(r)) = d.ask(&mut groups, Some(share_read())).await else { panic!() };
        assert_eq!((r.error, r.found), (ErrorCode::NONE, false));
    });
}

/// A coordinator's leader that cannot tell the cluster version (ADR 0164) writes neither a claim nor a state. The load is
/// answered `COORDINATOR_NOT_AVAILABLE` (15) and tried again; a write already made waits, with what it answers and what
/// members hold, for a coordinator that can tell.
#[test]
fn a_claim_and_a_write_wait_for_a_coordinator_that_can_tell_the_version() {
    Sim::new(95).run(|rt| async move {
        let mut groups = with_group(&rt).await;
        // The coordinator's leader is another node, whose state lacks the version and may be behind.
        let mut elsewhere = coordinator_at(&rt.node("elsewhere"), crate::version::KAFKA_SINCE - 1).await;
        put_share_group(&mut elsewhere, &["m1", "m2"]).await;
        let last = elsewhere[&G].raft_ref().last_index();
        let mut other = CoordDriver::new(&rt);
        other.behind = true;
        let mut d = CoordDriver::new(&rt);

        let conn = kafka_outbox();
        share_fetch(&mut d, &mut groups, &conn, 1, ("m1", 0, 1_000)).await;
        let [claim] = &d.clients.take_share_jobs()[..] else { panic!("one claim") };
        let answer = answer_of(&mut other, &mut elsewhere, claim).await;
        let view = d.view();
        d.clients.share_answered(&claim.key, claim.generation, answer, &view, &groups).await.unwrap();
        d.rounds(&mut groups).await;
        let r = share_answer(&conn).expect("answered");
        assert_eq!((r.error_code, r.responses[0].partitions[0].error_code), (0, 15), "{r:?}");
        d.now = d.now + Duration::from_millis(100);
        loaded(&mut d, &mut groups).await;

        let s = put(&mut groups, data(2)).await;
        share_fetch(&mut d, &mut groups, &conn, 2, ("m1", 1, 0)).await;
        assert_eq!(acquired(&share_answer(&conn).expect("answered")), [(s, s + 1, 1)]);
        share_ack(&mut d, &mut groups, &conn, 3, ("m1", 2, 0), &[(s, s, &[1])]).await;
        let [write] = &d.clients.take_share_jobs()[..] else { panic!("one write") };
        let answer = answer_of(&mut other, &mut elsewhere, write).await;
        let view = d.view();
        d.clients.share_answered(&write.key, write.generation, answer, &view, &groups).await.unwrap();
        d.rounds(&mut groups).await;
        assert_eq!(ack_answer(&conn), None, "it waits");
        assert_eq!(elsewhere[&G].raft_ref().last_index(), last, "nothing written there");
        // The write made again finds a coordinator that can tell.
        assert_eq!(serve(&mut d, &mut groups).await, 1);
        d.rounds(&mut groups).await;
        assert_eq!(ack_answer(&conn), Some((0, vec![0])));
        assert_eq!(held(&mut d, &mut groups).await.start_offset, s + 1);
        assert_eq!(loaded(&mut d, &mut groups).await.holders(), BTreeSet::from(["m1".to_string()]), "still held");
    });
}

/// An acknowledgement sent again while the write holding the first is in flight is answered by that write: had it
/// been answered at once, a failed write would leave a member told "accepted" while the records go out again.
#[test]
fn a_repeated_acknowledgement_waits_for_the_write_in_flight() {
    Sim::new(96).run(|rt| async move {
        let mut groups = with_group(&rt).await;
        let mut d = CoordDriver::new(&rt);
        let now = d.now;
        let p = loaded(&mut d, &mut groups).await;
        let s = p.next_fetch_offset();
        acquire(p, now, "m1", s, s + 1);
        let view = d.view();
        let ShareAck::Waiting(first) = d.clients.shares.acknowledge(&key(), "m1", &[accept(s, s + 1)], &view, &groups)
        else {
            panic!()
        };
        let [job] = &d.clients.take_share_jobs()[..] else { panic!() };
        let job = job.clone();
        // The same acknowledgement again: below the start now, so it changes nothing in memory.
        let again = d.clients.shares.acknowledge(&key(), "m1", &[accept(s, s + 1)], &view, &groups);
        let ShareAck::Waiting(second) = again else { panic!("answered before its write: {again:?}") };
        assert!(d.clients.take_share_jobs().is_empty(), "nothing new to write");
        let refused = ShareAnswer::Written(ErrorCode::MESSAGE_TOO_LARGE);
        d.clients.share_answered(&job.key, job.generation, refused, &view, &groups).await.unwrap();
        let mut acks = d.clients.shares.take_acks();
        acks.sort_by_key(|a| a.0);
        let unavailable = Err(ErrorCode::COORDINATOR_NOT_AVAILABLE);
        assert_eq!(acks, vec![(first, unavailable.clone()), (second, unavailable)]);
        d.now = now + Duration::from_millis(100);
        assert_eq!(loaded(&mut d, &mut groups).await.next_fetch_offset(), s, "delivered again");
    });
}

/// A write whose answer was lost may still reach the coordinator after the one made in its place, and after others:
/// it cannot take back what a later one answered.
#[test]
fn a_write_held_up_on_its_way_cannot_take_back_a_later_one() {
    Sim::new(97).run(|rt| async move {
        let mut groups = with_group(&rt).await;
        let mut d = CoordDriver::new(&rt);
        let now = d.now;
        let p = loaded(&mut d, &mut groups).await;
        let s = p.next_fetch_offset();
        acquire(p, now, "m1", s, s + 1);
        let view = d.view();
        let ShareAck::Waiting(_) = d.clients.shares.acknowledge(&key(), "m1", &[accept(s, s)], &view, &groups) else {
            panic!()
        };
        let [late] = &d.clients.take_share_jobs()[..] else { panic!() };
        let late = late.clone();
        let lost = ShareAnswer::Written(ErrorCode::COORDINATOR_NOT_AVAILABLE);
        d.clients.share_answered(&late.key, late.generation, lost, &view, &groups).await.unwrap();
        let ack = d.clients.shares.acknowledge(&key(), "m1", &[accept(s + 1, s + 1)], &view, &groups);
        let ShareAck::Waiting(later) = ack else { panic!("{ack:?}") };
        serve(&mut d, &mut groups).await;
        assert!(d.clients.shares.take_acks().iter().any(|a| a.0 == later && a.1.is_ok()));
        assert_eq!(held(&mut d, &mut groups).await.start_offset, s + 2);
        // The held-up write arrives now.
        let ShareRequest::Write(w) = late.request else { panic!() };
        let code = share_write_code(&mut d, &mut groups, Request::WriteShareState(w)).await;
        assert_eq!(code, ErrorCode::FENCED_STATE_EPOCH);
        assert_eq!(held(&mut d, &mut groups).await.start_offset, s + 2, "what was answered stands");
    });
}

/// A start resolved by `share.auto.offset.reset` is written before anything is served from it, so a failover finds
/// the same start.
#[test]
fn a_resolved_start_is_written_before_the_partition_serves() {
    Sim::new(98).run(|rt| async move {
        let mut groups = with_group(&rt).await;
        let mut d = CoordDriver::new(&rt);
        let view = d.view();
        assert!(matches!(d.clients.shares.partition(&key(), &view, &groups), Ok(None)));
        let [read] = &d.clients.take_share_jobs()[..] else { panic!() };
        let read = read.clone();
        let answer = answer_of(&mut d, &mut groups, &read).await;
        d.clients.share_answered(&read.key, read.generation, answer, &view, &groups).await.unwrap();
        let [write] = &d.clients.take_share_jobs()[..] else { panic!("the start is written at once") };
        let write = write.clone();
        assert!(matches!(d.clients.shares.partition(&key(), &view, &groups), Ok(None)), "not before it is written");
        assert!(matches!(
            d.clients.shares.acknowledge(&key(), "m1", &[accept(0, 0)], &view, &groups),
            ShareAck::Loading
        ));
        let answer = answer_of(&mut d, &mut groups, &write).await;
        d.clients.share_answered(&write.key, write.generation, answer, &view, &groups).await.unwrap();
        assert!(matches!(d.clients.shares.partition(&key(), &view, &groups), Ok(Some(_))));
    });
}

/// A claimed state that does not read is the coordinator's trouble, not a sign this node was deposed.
#[test]
fn a_state_that_does_not_read_is_a_load_failure() {
    Sim::new(99).run(|rt| async move {
        let groups = with_group(&rt).await;
        let mut d = CoordDriver::new(&rt);
        let view = d.view();
        assert!(matches!(d.clients.shares.partition(&key(), &view, &groups), Ok(None)));
        let [read] = &d.clients.take_share_jobs()[..] else { panic!() };
        let ShareRequest::Read(r) = &read.request else { panic!() };
        let bad = ReadShareStateResponse {
            found: true,
            leader_epoch: r.leader_epoch,
            start_offset: 0,
            batches: vec![lotse_proto::ShareStateBatch { first: 0, last: 1, delivery_count: 1, state: 1 }],
            ..ReadShareStateResponse::default()
        };
        d.clients.share_answered(&read.key, read.generation, ShareAnswer::Read(Ok(bad)), &view, &groups).await.unwrap();
        let err = d.clients.shares.partition(&key(), &view, &groups).err();
        assert_eq!(err, Some(ErrorCode::COORDINATOR_NOT_AVAILABLE));
    });
}

/// `latest` is the high watermark whatever the group's isolation, as Kafka's `offsetForLatestTimestamp` reads it
/// (`READ_UNCOMMITTED`): a read_committed group does not start at a last stable offset an open transaction holds
/// back, which would deliver records produced before it was created once the transaction commits.
#[test]
fn latest_is_the_high_watermark_for_a_read_committed_group() {
    Sim::new(100).run(|rt| async move {
        let mut groups = with_group(&rt).await;
        set_group_configs(&mut groups, &[("share.isolation.level", "read_committed")]).await;
        let r = groups.get_mut(&G).unwrap();
        r.propose(transactional_batch(5, 0, 0)).unwrap();
        for _ in 0..3 {
            r.process().await.unwrap();
        }
        let (lso, hw) = (r.readable_end(true) as i64, r.readable_end(false) as i64);
        assert!(lso < hw, "an open transaction holds the last stable offset back: {lso} < {hw}");
        let mut d = CoordDriver::new(&rt);
        let p = loaded(&mut d, &mut groups).await;
        assert_eq!(p.config().isolation, crate::share::Isolation::ReadCommitted);
        let start = p.settled().start_offset;
        // The claim's record and the start's write come after the high watermark read here.
        assert!(start >= hw, "the high watermark, not the last stable offset {lso}: {start} < {hw}");
        assert!(start <= groups[&G].readable_end(false) as i64);
    });
}

/// The Kafka listener of the default tenant.
fn listener() -> Arc<crate::kafka::KafkaListener> {
    Arc::new(crate::kafka::KafkaListener {
        tenant: DEFAULT_TENANT.into(),
        port: Some(9092),
        server_names: Vec::new(),
        advertise: crate::kafka::DEFAULT_ADVERTISE.into(),
        auto_create_topics: false,
    })
}

/// A Kafka connection's outbox.
fn kafka_outbox() -> Arc<Outbox> {
    Arc::new(Outbox::kafka(listener()))
}

/// Sends a `ShareFetch` of `member` in group `g` at `epoch` for partition 0 of stream 7: up to `max_wait_ms` for
/// more bytes than there are, so it waits its time and then takes what there is.
async fn share_fetch(
    d: &mut CoordDriver,
    groups: &mut Groups,
    outbox: &Arc<Outbox>,
    id: i32,
    (member, epoch, max_wait_ms): (&str, i32, i32),
) {
    share_fetch_with(d, groups, outbox, id, (member, epoch, max_wait_ms), |_| ()).await;
}

/// [`share_fetch`] with its request changed by `change`, at version 2.
async fn share_fetch_with(
    d: &mut CoordDriver,
    groups: &mut Groups,
    outbox: &Arc<Outbox>,
    id: i32,
    (member, epoch, max_wait_ms): (&str, i32, i32),
    change: impl FnOnce(&mut lotse_kafka::messages::ShareFetchRequest),
) {
    use lotse_kafka::frame::{KafkaRequest, RequestHeader as KafkaHeader};
    use lotse_kafka::messages::{ShareFetchRequest, share_fetch_request};
    let mut r = ShareFetchRequest {
        group_id: Some("g".into()),
        member_id: Some(member.into()),
        share_session_epoch: epoch,
        max_wait_ms,
        min_bytes: 1 << 20,
        max_bytes: 1 << 20,
        max_records: 500,
        batch_size: 500,
        topics: vec![share_fetch_request::FetchTopic {
            topic_id: crate::client::kafka::topic_id(7),
            partitions: vec![share_fetch_request::FetchPartition::default()],
            ..Default::default()
        }],
        ..Default::default()
    };
    change(&mut r);
    let header = KafkaHeader { api_key: 78, api_version: 2, correlation_id: id, client_id: None };
    assert!(outbox.kafka_reserve(id as u32));
    let call = crate::kafka::KafkaCall { header, request: KafkaRequest::ShareFetch(r), listener: listener() };
    let req = ClientRequest::kafka(outbox.clone(), call, Principal::Anonymous, 0);
    let view = d.view();
    d.clients.handle(req, &view, groups).await.unwrap();
}

/// The next answer to a `ShareFetch` on `outbox`, if one is written.
fn share_answer(outbox: &Outbox) -> Option<lotse_kafka::messages::ShareFetchResponse> {
    use lotse_kafka::wire::Decode;
    let mut frame = outbox.queue.lock().unwrap().pop_front()?.slice(5..);
    Some(lotse_kafka::messages::ShareFetchResponse::decode(&mut frame, 2).unwrap())
}

/// A share group `g` of `m1` and `m2` whose partition is loaded and has data, and `m1`'s fetch waiting for more.
async fn waiting_fetch(rt: &SimRuntime) -> (CoordDriver, Groups, Arc<Outbox>) {
    let mut groups = coordinator_at(rt, crate::version::KAFKA_SINCE).await;
    set_group_configs(&mut groups, &[("share.auto.offset.reset", "earliest")]).await;
    put_share_group(&mut groups, &["m1", "m2"]).await;
    put(&mut groups, data(1)).await;
    let mut d = CoordDriver::new(rt);
    loaded(&mut d, &mut groups).await;
    let conn = kafka_outbox();
    share_fetch(&mut d, &mut groups, &conn, 1, ("m1", 0, 1_000)).await;
    d.rounds(&mut groups).await;
    assert!(share_answer(&conn).is_none(), "it waits");
    (d, groups, conn)
}

/// Runs past the waiting fetch's deadline.
async fn past_the_wait(d: &mut CoordDriver, groups: &mut Groups) {
    d.now = d.now + Duration::from_millis(1_001);
    d.rounds(groups).await;
}

#[test]
fn a_waiting_share_fetch_acquires_when_its_wait_is_over() {
    Sim::new(101).run(|rt| async move {
        let (mut d, mut groups, conn) = waiting_fetch(&rt).await;
        assert!(loaded(&mut d, &mut groups).await.holders().is_empty(), "nothing is acquired while it waits");
        past_the_wait(&mut d, &mut groups).await;
        let r = share_answer(&conn).expect("answered");
        assert_eq!((r.error_code, r.responses[0].partitions[0].acquired_records.len()), (0, 1), "{r:?}");
        assert_eq!(loaded(&mut d, &mut groups).await.holders(), BTreeSet::from(["m1".to_string()]));
    });
}

#[test]
fn a_waiting_share_fetch_of_a_closed_connection_acquires_nothing() {
    Sim::new(102).run(|rt| async move {
        let (mut d, mut groups, conn) = waiting_fetch(&rt).await;
        conn.closed.store(true, std::sync::atomic::Ordering::Release);
        past_the_wait(&mut d, &mut groups).await;
        assert!(d.clients.share_fetches.is_empty(), "it is gone");
        assert!(loaded(&mut d, &mut groups).await.holders().is_empty(), "no lock no one can end");
    });
}

#[test]
fn a_waiting_share_fetch_whose_session_was_closed_acquires_nothing() {
    Sim::new(103).run(|rt| async move {
        let (mut d, mut groups, conn) = waiting_fetch(&rt).await;
        // The member closes its session while its fetch waits: what it holds was released with that.
        share_fetch(&mut d, &mut groups, &conn, 2, ("m1", -1, 0)).await;
        past_the_wait(&mut d, &mut groups).await;
        assert_eq!(share_answer(&conn).expect("answered").error_code, 122);
        assert_eq!(share_answer(&conn).expect("the closing fetch").error_code, 0);
        assert!(loaded(&mut d, &mut groups).await.holders().is_empty());
    });
}

#[test]
fn a_waiting_share_fetch_of_a_member_that_left_acquires_nothing() {
    Sim::new(104).run(|rt| async move {
        let (mut d, mut groups, conn) = waiting_fetch(&rt).await;
        put_share_group(&mut groups, &["m2"]).await;
        past_the_wait(&mut d, &mut groups).await;
        assert_eq!(share_answer(&conn).expect("answered").error_code, 25);
        assert!(loaded(&mut d, &mut groups).await.holders().is_empty());
    });
}

#[test]
fn a_share_session_over_the_limit_is_refused_133_after_the_wait() {
    Sim::new(105).run(|rt| async move {
        let mut groups = coordinator_at(&rt, crate::version::KAFKA_SINCE).await;
        put_share_group(&mut groups, &["m1"]).await;
        let mut d = CoordDriver::new(&rt);
        d.clients.share_sessions = crate::client::kafka::share_sessions::ShareSessions::with_limits(
            crate::client::kafka::share_sessions::Limits { sessions: 0, ..Default::default() },
        );
        let conn = kafka_outbox();
        share_fetch(&mut d, &mut groups, &conn, 1, ("m1", 0, 1_000)).await;
        d.rounds(&mut groups).await;
        assert!(share_answer(&conn).is_none(), "refused only once the wait is over, so the client does not spin");
        past_the_wait(&mut d, &mut groups).await;
        let r = share_answer(&conn).expect("answered");
        assert_eq!((r.error_code, r.responses.len()), (133, 0));
        assert!(!d.clients.shares.is_loaded(&key()), "nothing is loaded for it");

        // One whose connection closes meanwhile does not stay for its wait.
        share_fetch(&mut d, &mut groups, &conn, 2, ("m1", 0, i32::MAX)).await;
        assert_eq!(d.clients.share_fetches.len(), 1);
        conn.closed.store(true, std::sync::atomic::Ordering::Release);
        d.rounds(&mut groups).await;
        assert!(d.clients.share_fetches.is_empty());
    });
}

#[test]
fn a_share_fetch_of_someone_who_is_no_member_opens_no_session_and_claims_nothing() {
    Sim::new(106).run(|rt| async move {
        let mut groups = coordinator_at(&rt, crate::version::KAFKA_SINCE).await;
        put_share_group(&mut groups, &["m2"]).await;
        let mut d = CoordDriver::new(&rt);
        let conn = kafka_outbox();
        share_fetch(&mut d, &mut groups, &conn, 1, ("m1", 0, 0)).await;
        assert_eq!(share_answer(&conn).expect("answered").error_code, 25);
        assert_eq!(d.clients.share_sessions.len(), 0);
        assert!(d.clients.take_share_jobs().is_empty(), "no share state is claimed");
    });
}

#[test]
fn a_read_committed_share_fetch_stops_at_the_last_stable_offset() {
    Sim::new(107).run(|rt| async move {
        let mut groups = coordinator_at(&rt, crate::version::KAFKA_SINCE).await;
        let configs = [("share.isolation.level", "read_committed"), ("share.auto.offset.reset", "earliest")];
        set_group_configs(&mut groups, &configs).await;
        put_share_group(&mut groups, &["m1"]).await;
        put(&mut groups, data(2)).await;
        put(&mut groups, transactional_batch(5, 0, 0)).await;
        let mut d = CoordDriver::new(&rt);
        loaded(&mut d, &mut groups).await;
        let (lso, hw) = (groups[&G].readable_end(true) as i64, groups[&G].readable_end(false) as i64);
        assert!(lso < hw, "an open transaction holds the last stable offset back: {lso} < {hw}");
        let conn = kafka_outbox();
        share_fetch(&mut d, &mut groups, &conn, 1, ("m1", 0, 0)).await;
        let r = share_answer(&conn).expect("answered");
        let acquired = &r.responses[0].partitions[0].acquired_records;
        assert_eq!(acquired.last().map(|a| a.last_offset), Some(lso - 1), "{r:?}");
    });
}

#[test]
fn a_claim_for_no_share_group_with_members_is_refused_and_writes_nothing() {
    Sim::new(108).run(|rt| async move {
        let mut groups = coordinator_at(&rt, crate::version::KAFKA_SINCE).await;
        let mut d = CoordDriver::new(&rt);
        async fn claim(d: &mut CoordDriver, groups: &mut Groups) -> (ErrorCode, u64) {
            let before = groups[&G].raft_ref().last_index();
            let Some(Response::ReadShareState(r)) = d.ask(groups, Some(share_read_at(2))).await else { panic!() };
            (r.error, groups[&G].raft_ref().last_index() - before)
        }
        assert_eq!(claim(&mut d, &mut groups).await, (ErrorCode::GROUP_NOT_FOUND, 0), "no such group");
        // A consumer group with a member of that id.
        let r = groups.get_mut(&G).unwrap();
        let mut g = GroupMeta { epoch: 1, kind: GroupKind::Kafka, ..Default::default() };
        g.members.insert("m1".into(), MemberMeta { epoch: 1, ..Default::default() });
        r.propose_internal(crate::groups::group_change_record("g", None, &g, true).unwrap()).unwrap();
        for _ in 0..3 {
            r.process().await.unwrap();
        }
        assert_eq!(claim(&mut d, &mut groups).await, (ErrorCode::GROUP_NOT_FOUND, 0), "of another kind");
        // Its member leaves: only then may a share group take the id.
        let none = GroupMeta { members: BTreeMap::new(), ..g.clone() };
        let r = groups.get_mut(&G).unwrap();
        r.propose_internal(crate::groups::group_change_record("g", Some(&g), &none, true).unwrap()).unwrap();
        for _ in 0..3 {
            r.process().await.unwrap();
        }
        put_share_group(&mut groups, &["m1"]).await;
        assert_eq!(claim(&mut d, &mut groups).await, (ErrorCode::NONE, 1), "one record");
        put_share_group(&mut groups, &[]).await;
        assert_eq!(claim(&mut d, &mut groups).await, (ErrorCode::GROUP_NOT_FOUND, 0), "without members");
    });
}

#[test]
fn a_refused_claim_is_answered_retriably_and_tried_again() {
    Sim::new(109).run(|rt| async move {
        let mut groups = with_group(&rt).await;
        let mut d = CoordDriver::new(&rt);
        let conn = kafka_outbox();
        share_fetch(&mut d, &mut groups, &conn, 1, ("m1", 0, 10_000)).await;
        let jobs = d.clients.take_share_jobs();
        assert_eq!(jobs.len(), 1, "it claims the state");
        // The coordinator's leader knows no such group: the member's fetch goes on, only the partition is refused, with
        // the one code Kafka's consumer takes for such a partition without giving up.
        let view = d.view();
        let refused = ShareAnswer::Read(Err(ErrorCode::GROUP_NOT_FOUND));
        d.clients.share_answered(&jobs[0].key, jobs[0].generation, refused, &view, &groups).await.unwrap();
        d.rounds(&mut groups).await;
        let r = share_answer(&conn).expect("answered at once, not at the end of its wait");
        assert_eq!((r.error_code, r.responses[0].partitions[0].error_code), (0, -1), "{r:?}");
        // A moment later the next fetch claims it again.
        d.now = d.now + Duration::from_millis(101);
        d.rounds(&mut groups).await;
        share_fetch(&mut d, &mut groups, &conn, 2, ("m1", 1, 0)).await;
        assert_eq!(serve(&mut d, &mut groups).await, 2, "claimed, and its start written");
        assert!(d.clients.shares.is_loaded(&key()));
    });
}

#[test]
fn only_the_coordinator_s_leader_calls_a_member_unknown() {
    Sim::new(110).run(|rt| async move {
        // This node leads the partition's group and holds a replica of the coordinator group that knows no such
        // member and does not lead: it may be behind the member's join.
        const COORDINATOR: GroupId = G + 1;
        let mut groups = coordinator_at(&rt, crate::version::KAFKA_SINCE).await;
        let cfg = Config { pre_vote: false, ..Config::new(1, vec![1]) };
        let r = Replica::open(rt.clone(), "coordinator", cfg, Nothing, LogConfig::default()).await.unwrap();
        groups.insert(COORDINATOR, r);
        let mut d = CoordDriver::new(&rt);
        d.coordinator = COORDINATOR;
        let conn = kafka_outbox();
        share_fetch(&mut d, &mut groups, &conn, 1, ("m1", 0, 0)).await;
        assert_eq!(share_answer(&conn).expect("answered").error_code, 0);
        assert_eq!(d.clients.take_share_jobs().len(), 1, "the coordinator's leader decides about the claim");
        // Leading, but with nothing of its term applied yet, it cannot tell either.
        let r = groups.get_mut(&COORDINATOR).unwrap();
        for _ in 0..50 {
            if r.raft_ref().role() == Role::Leader {
                break;
            }
            r.raft().tick();
        }
        assert_eq!(r.raft_ref().role(), Role::Leader);
        share_fetch(&mut d, &mut groups, &conn, 2, ("m1", 1, 0)).await;
        assert_eq!(share_answer(&conn).expect("answered").error_code, 0);
        lead(groups.get_mut(&COORDINATOR).unwrap()).await;
        share_fetch(&mut d, &mut groups, &conn, 3, ("m1", 2, 0)).await;
        assert_eq!(share_answer(&conn).expect("answered").error_code, 25);
    });
}

#[test]
fn a_partition_no_longer_led_wakes_the_fetches_that_wait_for_it() {
    Sim::new(111).run(|rt| async move {
        let mut groups = with_group(&rt).await;
        let mut d = CoordDriver::new(&rt);
        loaded(&mut d, &mut groups).await;
        d.clients.shares.take_changed();
        let view = d.view();
        d.clients.shares.round(&view, &groups);
        assert!(!d.clients.shares.take_changed(), "nothing changed");
        restarted(&rt, &mut groups).await;
        d.clients.shares.round(&view, &groups);
        assert!(d.clients.shares.take_changed(), "loaded, then not led");

        lead(groups.get_mut(&G).unwrap()).await;
        assert!(matches!(d.clients.shares.partition(&key(), &view, &groups), Ok(None)), "loading");
        d.clients.shares.take_changed();
        restarted(&rt, &mut groups).await;
        d.clients.shares.round(&view, &groups);
        assert!(d.clients.shares.take_changed(), "loading, then not led");
    });
}

#[test]
fn a_waiting_share_fetch_of_an_earlier_session_acquires_nothing() {
    Sim::new(112).run(|rt| async move {
        let (mut d, mut groups, conn) = waiting_fetch(&rt).await;
        // The member opens its session again on another connection, for no partition: what its first fetch acquired
        // would be in no session.
        let other = kafka_outbox();
        share_fetch_with(&mut d, &mut groups, &other, 1, ("m1", 0, 0), |r| r.topics.clear()).await;
        assert_eq!(share_answer(&other).expect("answered").error_code, 0);
        past_the_wait(&mut d, &mut groups).await;
        assert_eq!(share_answer(&conn).expect("answered").error_code, 122);
        assert!(loaded(&mut d, &mut groups).await.holders().is_empty());
    });
}

#[test]
fn a_share_fetch_of_more_partitions_than_a_session_holds_is_refused_133() {
    use lotse_kafka::messages::share_fetch_request::FetchPartition;
    Sim::new(113).run(|rt| async move {
        let mut groups = with_group(&rt).await;
        let mut d = CoordDriver::new(&rt);
        let conn = kafka_outbox();
        let of = |n: i32| {
            move |r: &mut lotse_kafka::messages::ShareFetchRequest| {
                r.topics[0].partitions =
                    (0..n).map(|partition_index| FetchPartition { partition_index, ..Default::default() }).collect();
            }
        };
        share_fetch_with(&mut d, &mut groups, &conn, 1, ("m1", 0, 1_000), of(5001)).await;
        d.rounds(&mut groups).await;
        assert!(share_answer(&conn).is_none(), "refused once its wait is over");
        assert_eq!(d.clients.share_sessions.len(), 0);
        past_the_wait(&mut d, &mut groups).await;
        assert_eq!(share_answer(&conn).expect("answered").error_code, 133);
        // One partition named 5,001 times is as much work.
        let again = |r: &mut lotse_kafka::messages::ShareFetchRequest| {
            r.topics[0].partitions = vec![FetchPartition::default(); 5001];
        };
        share_fetch_with(&mut d, &mut groups, &conn, 3, ("m1", 0, 0), again).await;
        assert_eq!(share_answer(&conn).expect("answered").error_code, 133);
        share_fetch_with(&mut d, &mut groups, &conn, 2, ("m1", 0, 0), of(5000)).await;
        let r = share_answer(&conn).expect("answered");
        assert_eq!((r.error_code, r.responses[0].partitions.len()), (0, 5000));
    });
}

#[test]
fn min_bytes_above_max_bytes_does_not_keep_a_share_fetch_waiting() {
    Sim::new(114).run(|rt| async move {
        let mut groups = coordinator_at(&rt, crate::version::KAFKA_SINCE).await;
        set_group_configs(&mut groups, &[("share.auto.offset.reset", "earliest")]).await;
        put_share_group(&mut groups, &["m1"]).await;
        put(&mut groups, data(1)).await;
        let mut d = CoordDriver::new(&rt);
        loaded(&mut d, &mut groups).await;
        // The one record there is fits what it may take, and it asks for more than that at least.
        let conn = kafka_outbox();
        let all = data(1).len() as i32;
        share_fetch_with(&mut d, &mut groups, &conn, 1, ("m1", 0, 1_000), |r| r.max_bytes = all).await;
        let r = share_answer(&conn).expect("answered at once");
        assert_eq!(r.responses[0].partitions[0].acquired_records.len(), 1, "{r:?}");
    });
}

#[test]
fn a_renewing_share_fetch_answers_only_its_acknowledgements() {
    use lotse_kafka::messages::share_fetch_request::AcknowledgementBatch;
    Sim::new(115).run(|rt| async move {
        let mut groups = with_group(&rt).await;
        let mut d = CoordDriver::new(&rt);
        loaded(&mut d, &mut groups).await;
        let conn = kafka_outbox();
        // Partition 9 is not there: named in the first answer.
        share_fetch_with(&mut d, &mut groups, &conn, 1, ("m1", 0, 0), |r| {
            let mut gone = r.topics[0].partitions[0].clone();
            gone.partition_index = 9;
            r.topics[0].partitions.push(gone);
        })
        .await;
        let codes = |r: &lotse_kafka::messages::ShareFetchResponse| -> Vec<(i32, i16, i16)> {
            let parts = r.responses.iter().flat_map(|t| &t.partitions);
            parts.map(|p| (p.partition_index, p.error_code, p.acknowledge_error_code)).collect()
        };
        assert_eq!(codes(&share_answer(&conn).unwrap()), [(0, 0, 0), (9, 3, 0)]);
        // A renewing fetch that asks for data is refused, and its session stays where it is.
        share_fetch_with(&mut d, &mut groups, &conn, 2, ("m1", 1, 0), |r| r.is_renew_ack = true).await;
        assert_eq!(share_answer(&conn).unwrap().error_code, 42);
        // One that does not is answered with the acknowledgements' outcomes and nothing of its partitions.
        let s = loaded(&mut d, &mut groups).await.next_fetch_offset();
        let batch = move |ty: i8| {
            vec![AcknowledgementBatch {
                first_offset: s,
                last_offset: s,
                acknowledge_types: vec![ty],
                ..Default::default()
            }]
        };
        let renew = |r: &mut lotse_kafka::messages::ShareFetchRequest| {
            (r.is_renew_ack, r.max_bytes, r.min_bytes, r.max_records, r.max_wait_ms) = (true, 0, 0, 0, 0);
            r.topics[0].partitions[0].acknowledgement_batches = batch(4);
        };
        share_fetch_with(&mut d, &mut groups, &conn, 3, ("m1", 1, 0), renew).await;
        let r = share_answer(&conn).unwrap();
        assert_eq!((r.error_code, codes(&r)), (0, vec![(0, 0, 121)]), "nothing is held: {r:?}");
        // An acknowledgement's outcome stands on its partition beside the fetch's own.
        share_fetch_with(&mut d, &mut groups, &conn, 4, ("m1", 2, 0), |r| {
            r.topics[0].partitions[0].acknowledgement_batches = batch(1);
        })
        .await;
        let r = share_answer(&conn).unwrap();
        assert!(codes(&r).contains(&(0, 0, 121)) && codes(&r).contains(&(9, 3, 0)), "{r:?}");
        // A renewal in a fetch that does not say it renews.
        share_fetch_with(&mut d, &mut groups, &conn, 5, ("m1", 3, 0), |r| {
            r.topics[0].partitions[0].acknowledgement_batches = batch(4);
        })
        .await;
        let r = share_answer(&conn).unwrap();
        assert!(codes(&r).contains(&(0, 0, 42)), "{r:?}");
    });
}

#[test]
fn an_unknown_share_acquire_mode_is_refused() {
    Sim::new(116).run(|rt| async move {
        let mut groups = with_group(&rt).await;
        let mut d = CoordDriver::new(&rt);
        let conn = kafka_outbox();
        share_fetch_with(&mut d, &mut groups, &conn, 1, ("m1", 0, 0), |r| r.share_acquire_mode = 2).await;
        assert_eq!(share_answer(&conn).unwrap().error_code, 42);
        assert_eq!(d.clients.share_sessions.len(), 0);
    });
}

/// Kafka's acknowledgement of offsets `first..=last` with `types`.
type Ack<'a> = (i64, i64, &'a [i8]);

/// Sends a `ShareAcknowledge` (version 2) of `member` at `epoch` for partition `partition` of stream 7.
async fn share_ack(
    d: &mut CoordDriver,
    groups: &mut Groups,
    outbox: &Arc<Outbox>,
    id: i32,
    (member, epoch, partition): (&str, i32, i32),
    acks: &[Ack<'_>],
) {
    use lotse_kafka::frame::{KafkaRequest, RequestHeader as KafkaHeader};
    use lotse_kafka::messages::{ShareAcknowledgeRequest, share_acknowledge_request as req};
    let batches = acks.iter().map(|(first, last, types)| req::AcknowledgementBatch {
        first_offset: *first,
        last_offset: *last,
        acknowledge_types: types.to_vec(),
        ..Default::default()
    });
    let r = ShareAcknowledgeRequest {
        group_id: Some("g".into()),
        member_id: Some(member.into()),
        share_session_epoch: epoch,
        is_renew_ack: acks.iter().any(|a| a.2.contains(&4)),
        topics: vec![req::AcknowledgeTopic {
            topic_id: crate::client::kafka::topic_id(7),
            partitions: vec![req::AcknowledgePartition {
                partition_index: partition,
                acknowledgement_batches: batches.collect(),
                ..Default::default()
            }],
            ..Default::default()
        }],
        ..Default::default()
    };
    let header = KafkaHeader { api_key: 79, api_version: 2, correlation_id: id, client_id: None };
    assert!(outbox.kafka_reserve(id as u32));
    let call = crate::kafka::KafkaCall { header, request: KafkaRequest::ShareAcknowledge(r), listener: listener() };
    let req = ClientRequest::kafka(outbox.clone(), call, Principal::Anonymous, 0);
    let view = d.view();
    d.clients.handle(req, &view, groups).await.unwrap();
}

/// The next answer to a `ShareAcknowledge`, if one is written: its top-level code and its partitions' codes.
fn ack_answer(outbox: &Outbox) -> Option<(i16, Vec<i16>)> {
    use lotse_kafka::wire::Decode;
    let mut frame = outbox.queue.lock().unwrap().pop_front()?.slice(5..);
    let r = lotse_kafka::messages::ShareAcknowledgeResponse::decode(&mut frame, 2).unwrap();
    Some((r.error_code, r.responses.iter().flat_map(|t| t.partitions.iter().map(|p| p.error_code)).collect()))
}

/// The ranges a share fetch's answer acquired: first, last and delivery count.
fn acquired(r: &lotse_kafka::messages::ShareFetchResponse) -> Vec<(i64, i64, i16)> {
    let parts = r.responses.iter().flat_map(|t| &t.partitions);
    parts.flat_map(|p| p.acquired_records.iter().map(|a| (a.first_offset, a.last_offset, a.delivery_count))).collect()
}

/// A share group `g` of `m1` and `m2` with `configs`, whose partition starts at `n` records, and `m1`'s session with
/// all of them acquired on the connection given back, its next epoch 1. The first record's offset.
async fn holding(rt: &SimRuntime, n: usize, configs: &[(&str, &str)]) -> (CoordDriver, Groups, Arc<Outbox>, i64) {
    let mut groups = with_group(rt).await;
    if !configs.is_empty() {
        set_group_configs(&mut groups, configs).await;
    }
    let mut d = CoordDriver::new(rt);
    loaded(&mut d, &mut groups).await;
    let s = put(&mut groups, data(n)).await;
    let conn = kafka_outbox();
    share_fetch(&mut d, &mut groups, &conn, 1, ("m1", 0, 0)).await;
    let r = share_answer(&conn).expect("answered");
    assert_eq!(acquired(&r), [(s, s + n as i64 - 1, 1)], "{r:?}");
    serve(&mut d, &mut groups).await;
    (d, groups, conn, s)
}

#[test]
fn a_share_acknowledge_is_answered_once_its_write_is_done() {
    Sim::new(120).run(|rt| async move {
        let (mut d, mut groups, conn, s) = holding(&rt, 3, &[]).await;
        share_ack(&mut d, &mut groups, &conn, 2, ("m1", 1, 0), &[(s, s, &[1])]).await;
        d.rounds(&mut groups).await;
        assert_eq!(ack_answer(&conn), None, "not before it is written");
        assert_eq!(serve(&mut d, &mut groups).await, 1);
        d.rounds(&mut groups).await;
        assert_eq!(ack_answer(&conn), Some((0, vec![0])));
        assert_eq!(held(&mut d, &mut groups).await.start_offset, s + 1, "it is written");
        // Refused, or nothing to write: answered at once. An empty list of batches is no error.
        share_ack(&mut d, &mut groups, &conn, 3, ("m1", 2, 0), &[(s + 9, s + 9, &[1])]).await;
        assert_eq!(ack_answer(&conn), Some((0, vec![42])), "past what is in flight");
        share_ack(&mut d, &mut groups, &conn, 4, ("m1", 3, 0), &[]).await;
        assert_eq!(ack_answer(&conn), Some((0, vec![0])));
        share_ack(&mut d, &mut groups, &conn, 5, ("m1", 4, 1), &[(s, s, &[1])]).await;
        assert_eq!(ack_answer(&conn), Some((0, vec![3])), "a partition the stream lacks");
    });
}

#[test]
fn a_refused_write_answers_a_share_acknowledge_with_a_retriable_code() {
    for (code, answer) in [(ErrorCode::MESSAGE_TOO_LARGE, 15), (ErrorCode::FENCED_STATE_EPOCH, 6)] {
        Sim::new(121).run(move |rt| async move {
            let (mut d, mut groups, conn, s) = holding(&rt, 1, &[]).await;
            share_ack(&mut d, &mut groups, &conn, 2, ("m1", 1, 0), &[(s, s, &[1])]).await;
            let [job] = &d.clients.take_share_jobs()[..] else { panic!() };
            let view = d.view();
            d.clients
                .share_answered(&job.key, job.generation, ShareAnswer::Written(code), &view, &groups)
                .await
                .unwrap();
            d.rounds(&mut groups).await;
            assert_eq!(ack_answer(&conn), Some((0, vec![answer])));
            assert!(d.clients.share_acks.is_empty());
        });
    }
}

#[test]
fn a_share_fetch_with_acknowledgements_waits_for_their_write() {
    use lotse_kafka::messages::share_fetch_request::AcknowledgementBatch;
    for written in [true, false] {
        Sim::new(122).run(move |rt| async move {
            let (mut d, mut groups, conn, s) = holding(&rt, 1, &[]).await;
            let next = put(&mut groups, data(1)).await;
            let accept = move |r: &mut lotse_kafka::messages::ShareFetchRequest| {
                r.topics[0].partitions[0].acknowledgement_batches = vec![AcknowledgementBatch {
                    first_offset: s,
                    last_offset: s,
                    acknowledge_types: vec![1],
                    ..Default::default()
                }];
            };
            share_fetch_with(&mut d, &mut groups, &conn, 2, ("m1", 1, 0), accept).await;
            d.rounds(&mut groups).await;
            assert!(share_answer(&conn).is_none(), "the acknowledgement is not written yet");
            let p = loaded(&mut d, &mut groups).await;
            assert!(p.holders().is_empty(), "nothing is acquired before it is");
            if written {
                serve(&mut d, &mut groups).await;
            } else {
                let [job] = &d.clients.take_share_jobs()[..] else { panic!() };
                let view = d.view();
                let refused = ShareAnswer::Written(ErrorCode::MESSAGE_TOO_LARGE);
                d.clients.share_answered(&job.key, job.generation, refused, &view, &groups).await.unwrap();
            }
            d.rounds(&mut groups).await;
            let r = share_answer(&conn).expect("answered");
            let p = &r.responses[0].partitions[0];
            assert_eq!((r.error_code, p.acknowledge_error_code), (0, if written { 0 } else { 15 }), "{r:?}");
            assert_eq!(acquired(&r), if written { vec![(next, next, 1)] } else { vec![] }, "{r:?}");
        });
    }
}

#[test]
fn a_closing_request_takes_its_acknowledgements_before_it_releases_the_rest() {
    Sim::new(123).run(|rt| async move {
        let (mut d, mut groups, conn, s) = holding(&rt, 3, &[]).await;
        // The last member's acknowledgement counts although it left the group already.
        put_share_group(&mut groups, &["m2"]).await;
        share_ack(&mut d, &mut groups, &conn, 2, ("m1", -1, 0), &[(s, s, &[1])]).await;
        serve(&mut d, &mut groups).await;
        d.rounds(&mut groups).await;
        assert_eq!(ack_answer(&conn), Some((0, vec![0])));
        assert_eq!(d.clients.share_sessions.len(), 0);
        let other = kafka_outbox();
        share_fetch(&mut d, &mut groups, &other, 1, ("m2", 0, 0)).await;
        assert_eq!(acquired(&share_answer(&other).unwrap()), [(s + 1, s + 2, 2)]);
        share_ack(&mut d, &mut groups, &conn, 3, ("m1", -1, 0), &[]).await;
        assert_eq!(ack_answer(&conn), Some((122, vec![])));
    });
}

/// While the partition's state is compared with the coordinator's, for another member's session, acknowledgements wait;
/// what a closing request releases waits for them, or the member would have given back what it acknowledges.
#[test]
fn a_closing_request_releases_the_rest_after_acknowledgements_that_wait() {
    for (fetch, gone) in [(false, false), (true, false), (false, true), (true, true)] {
        Sim::new(125).run(move |rt| async move {
            let (mut d, mut groups, conn, s) = holding(&rt, 3, &[]).await;
            d.coordinator = G + 5;
            let view = d.view();
            d.clients.shares.check(&key(), &view, &groups);
            let accept: &[Ack<'_>] = &[(s, s, &[1])];
            if fetch {
                let batches = |r: &mut lotse_kafka::messages::ShareFetchRequest| {
                    r.topics[0].partitions[0].acknowledgement_batches =
                        vec![lotse_kafka::messages::share_fetch_request::AcknowledgementBatch {
                            first_offset: s,
                            last_offset: s,
                            acknowledge_types: vec![1],
                            ..Default::default()
                        }];
                };
                share_fetch_with(&mut d, &mut groups, &conn, 2, ("m1", -1, 0), batches).await;
            } else {
                share_ack(&mut d, &mut groups, &conn, 2, ("m1", -1, 0), accept).await;
            }
            assert_eq!(d.clients.share_sessions.len(), 0);
            if gone {
                conn.closed.store(true, std::sync::atomic::Ordering::Release);
            }
            d.rounds(&mut groups).await;
            // The state is as it was.
            d.coordinator = G;
            serve(&mut d, &mut groups).await;
            d.rounds(&mut groups).await;
            serve(&mut d, &mut groups).await;
            d.rounds(&mut groups).await;
            if !gone && fetch {
                let r = share_answer(&conn).expect("answered");
                assert_eq!(r.responses[0].partitions[0].acknowledge_error_code, 0, "{r:?}");
            } else if !gone {
                assert_eq!(ack_answer(&conn), Some((0, vec![0])));
            }
            let other = kafka_outbox();
            share_fetch(&mut d, &mut groups, &other, 1, ("m2", 0, 0)).await;
            let first = if gone { s } else { s + 1 };
            assert_eq!(acquired(&share_answer(&other).unwrap()), [(first, s + 2, 2)], "fetch {fetch}, gone {gone}");
        });
    }
}

#[test]
fn a_share_acknowledge_checks_its_session_and_its_member() {
    Sim::new(124).run(|rt| async move {
        let (mut d, mut groups, conn, s) = holding(&rt, 1, &[]).await;
        let accept: &[Ack<'_>] = &[(s, s, &[1])];
        let cases = [(2, ("m1", 0), 123), (3, ("m1", 2), 123), (4, ("m2", 1), 122), (7, ("m2", 0), 123)];
        for (id, (member, epoch), code) in cases {
            share_ack(&mut d, &mut groups, &conn, id, (member, epoch, 0), accept).await;
            assert_eq!(ack_answer(&conn), Some((code, vec![])), "{member} {epoch}");
        }
        put_share_group(&mut groups, &["m2"]).await;
        share_ack(&mut d, &mut groups, &conn, 5, ("m1", 1, 0), accept).await;
        assert_eq!(ack_answer(&conn), Some((25, vec![])));
        assert!(d.clients.take_share_jobs().is_empty(), "nothing was taken");
        // Its session is where it was.
        put_share_group(&mut groups, &["m1", "m2"]).await;
        share_ack(&mut d, &mut groups, &conn, 6, ("m1", 1, 0), &[(s, s, &[4])]).await;
        assert_eq!(ack_answer(&conn), Some((0, vec![0])), "a renewal");
    });
}

#[test]
fn a_share_acknowledge_for_a_partition_that_loads_waits_for_it() {
    Sim::new(125).run(|rt| async move {
        let (mut d, mut groups, conn, s) = holding(&rt, 1, &[]).await;
        // A failover to this node: what m1 held is gone with the term.
        new_term(&rt, &mut groups).await;
        share_ack(&mut d, &mut groups, &conn, 2, ("m1", 1, 0), &[(s, s, &[1])]).await;
        d.rounds(&mut groups).await;
        assert_eq!(ack_answer(&conn), None, "loading");
        serve(&mut d, &mut groups).await;
        d.rounds(&mut groups).await;
        assert_eq!(ack_answer(&conn), Some((0, vec![121])), "held no more");
        // A request whose connection closes does not stay.
        new_term(&rt, &mut groups).await;
        share_ack(&mut d, &mut groups, &conn, 3, ("m1", 2, 0), &[(s, s, &[1])]).await;
        assert_eq!(d.clients.share_acks.len(), 1);
        conn.closed.store(true, std::sync::atomic::Ordering::Release);
        d.rounds(&mut groups).await;
        assert!(d.clients.share_acks.is_empty());
    });
}

/// Appends the marker that ends producer 5's transaction of epoch 0, at the epoch it raises; its offset.
async fn put_marker(groups: &mut Groups, commit: bool) -> i64 {
    let r = groups.get_mut(&G).unwrap();
    let at = r.raft_ref().last_index() as i64;
    r.propose_marker(5, 1, commit, 0, None).unwrap();
    for _ in 0..3 {
        r.process().await.unwrap();
    }
    at
}

#[test]
fn aborted_records_and_markers_are_archived_by_the_leader() {
    for committed in [true, false] {
        Sim::new(126).run(move |rt| async move {
            let level = if committed { "read_committed" } else { "read_uncommitted" };
            let mut groups = with_group(&rt).await;
            set_group_configs(&mut groups, &[("share.isolation.level", level)]).await;
            let mut d = CoordDriver::new(&rt);
            loaded(&mut d, &mut groups).await;
            let a = put(&mut groups, data(2)).await;
            let aborted = put(&mut groups, transactional_batch(5, 0, 0)).await;
            let marker = put_marker(&mut groups, false).await;
            let b = put(&mut groups, data(1)).await;
            assert_eq!((aborted, marker, b), (a + 2, a + 3, a + 4));
            let conn = kafka_outbox();
            share_fetch(&mut d, &mut groups, &conn, 1, ("m1", 0, 0)).await;
            let r = share_answer(&conn).unwrap();
            let expected = if committed { vec![(a, a + 1, 1), (b, b, 1)] } else { vec![(a, aborted, 1), (b, b, 1)] };
            assert_eq!(acquired(&r), expected, "{level}");
            // What nobody may take is not sent either.
            let mut kafka = r.responses[0].partitions[0].records.clone().unwrap();
            let mut bases = Vec::new();
            while !kafka.is_empty() {
                bases.push(i64::from_be_bytes(kafka[..8].try_into().unwrap()));
                let len = i32::from_be_bytes(kafka[8..12].try_into().unwrap()) as usize;
                kafka = kafka.slice(12 + len..);
            }
            assert_eq!(bases, if committed { vec![a, b] } else { vec![a, aborted, b] }, "{level}");
            // Once the member accepted what it got, the start passes all of it.
            serve(&mut d, &mut groups).await;
            let acks: Vec<Ack<'_>> = expected.iter().map(|&(first, last, _)| (first, last, &[1i8][..])).collect();
            share_ack(&mut d, &mut groups, &conn, 2, ("m1", 1, 0), &acks).await;
            serve(&mut d, &mut groups).await;
            d.rounds(&mut groups).await;
            assert_eq!(ack_answer(&conn), Some((0, vec![0])));
            assert_eq!(held(&mut d, &mut groups).await.start_offset, b + 1, "{level}");
        });
    }
}

#[test]
fn holes_compaction_left_are_archived_by_the_leader() {
    Sim::new(127).run(|rt| async move {
        let mut groups = with_group(&rt).await;
        let mut d = CoordDriver::new(&rt);
        loaded(&mut d, &mut groups).await;
        let first = put_compacted(&mut groups, |o| o == 2 || o == 4).await;
        let empty = put_compacted(&mut groups, |_| false).await;
        let last = put(&mut groups, data(1)).await;
        assert_eq!((empty, last), (first + 6, first + 12));
        let conn = kafka_outbox();
        // In record-limit mode a hole must not count as the one record asked for.
        share_fetch_with(&mut d, &mut groups, &conn, 1, ("m1", 0, 0), |r| {
            (r.share_acquire_mode, r.max_records) = (1, 1);
        })
        .await;
        assert_eq!(acquired(&share_answer(&conn).unwrap()), [(first + 2, first + 2, 1)]);
        share_fetch(&mut d, &mut groups, &conn, 2, ("m1", 1, 0)).await;
        assert_eq!(acquired(&share_answer(&conn).unwrap()), [(first + 4, first + 4, 1), (last, last, 1)]);
        serve(&mut d, &mut groups).await;
        let accept: Vec<Ack<'_>> = [first + 2, first + 4, last].map(|o| (o, o, &[1i8][..])).to_vec();
        share_ack(&mut d, &mut groups, &conn, 3, ("m1", 2, 0), &accept).await;
        serve(&mut d, &mut groups).await;
        d.rounds(&mut groups).await;
        assert_eq!(ack_answer(&conn), Some((0, vec![0])));
        assert_eq!(held(&mut d, &mut groups).await.start_offset, last + 1);
    });
}

#[test]
fn a_share_fetch_reads_past_gaps_that_fill_what_it_may_read() {
    // More aborted data than one read takes, and more gaps than one try reads.
    for batches in [10u64, 200] {
        Sim::new(128).run(move |rt| async move {
            let mut groups = with_group(&rt).await;
            set_group_configs(&mut groups, &[("share.isolation.level", "read_committed")]).await;
            let mut d = CoordDriver::new(&rt);
            loaded(&mut d, &mut groups).await;
            for seq in 0..batches {
                put(&mut groups, transactional_batch(5, 0, seq as i32)).await;
            }
            put_marker(&mut groups, false).await;
            let conn = kafka_outbox();
            let narrow = |r: &mut lotse_kafka::messages::ShareFetchRequest| (r.max_bytes, r.min_bytes) = (100, 1);
            let at = put(&mut groups, data(1)).await;
            share_fetch_with(&mut d, &mut groups, &conn, 1, ("m1", 0, 60_000), narrow).await;
            let mut answer = share_answer(&conn);
            // Without new data and long before its wait is over, each round goes on from where the last one was.
            for _ in 0..batches / 60 + 1 {
                if answer.is_none() {
                    d.rounds(&mut groups).await;
                    answer = share_answer(&conn);
                }
            }
            assert_eq!(acquired(&answer.expect("answered")), [(at, at, 1)], "{batches} batches");
        });
    }
}

#[test]
fn a_share_fetch_goes_on_once_its_acknowledgements_are_written() {
    use lotse_kafka::messages::share_fetch_request::AcknowledgementBatch;
    Sim::new(129).run(|rt| async move {
        let (mut d, mut groups, conn, s) = holding(&rt, 1, &[]).await;
        let next = put(&mut groups, data(1)).await;
        share_fetch_with(&mut d, &mut groups, &conn, 2, ("m1", 1, 60_000), |r| {
            r.min_bytes = 1;
            r.topics[0].partitions[0].acknowledgement_batches = vec![AcknowledgementBatch {
                first_offset: s,
                last_offset: s,
                acknowledge_types: vec![1],
                ..Default::default()
            }];
        })
        .await;
        d.rounds(&mut groups).await;
        assert!(share_answer(&conn).is_none());
        // Only the answer to the write: nothing is committed here, and its wait is far from over.
        let [job] = &d.clients.take_share_jobs()[..] else { panic!() };
        let view = d.view();
        d.clients
            .share_answered(&job.key, job.generation, ShareAnswer::Written(ErrorCode::NONE), &view, &groups)
            .await
            .unwrap();
        d.rounds(&mut groups).await;
        assert_eq!(acquired(&share_answer(&conn).expect("answered")), [(next, next, 1)]);
    });
}

#[test]
fn what_a_share_fetch_over_gaps_alone_passed_is_written() {
    Sim::new(130).run(|rt| async move {
        let mut groups = with_group(&rt).await;
        let mut d = CoordDriver::new(&rt);
        let s = loaded(&mut d, &mut groups).await.next_fetch_offset();
        assert!(groups[&G].raft_ref().commit() as i64 > s, "the log goes on with control batches");
        let conn = kafka_outbox();
        // It may not wait: here the write of what it passed is a control batch of the same log, which a waiting fetch
        // would pass and write in turn, for ever. The coordinator group is never a stream's.
        share_fetch_with(&mut d, &mut groups, &conn, 1, ("m1", 0, 0), |r| r.min_bytes = 1).await;
        assert_eq!(acquired(&share_answer(&conn).unwrap()), [], "there is nothing to hand out");
        let passed = loaded(&mut d, &mut groups).await.next_fetch_offset();
        assert!(passed > s);
        assert_eq!(serve(&mut d, &mut groups).await, 1);
        assert_eq!(held(&mut d, &mut groups).await.start_offset, passed);
    });
}

/// `batches` compacted batches of offsets 0 to 5 with records at 0 and 4, the first one's offset and the log's end.
async fn compacted_log(rt: &SimRuntime, batches: usize) -> (CoordDriver, Groups, i64) {
    let mut groups = with_group(rt).await;
    let mut d = CoordDriver::new(rt);
    loaded(&mut d, &mut groups).await;
    let first = put_compacted(&mut groups, |o| o == 0 || o == 4).await;
    for _ in 1..batches {
        put_compacted(&mut groups, |o| o == 0 || o == 4).await;
    }
    (d, groups, first)
}

/// The offsets of the records in the first `batches` batches of [`compacted_log`].
fn kept(first: i64, batches: i64) -> Vec<i64> {
    (0..batches).flat_map(|b| [first + 6 * b, first + 6 * b + 4]).collect()
}

fn offsets(r: &lotse_kafka::messages::ShareFetchResponse) -> Vec<i64> {
    acquired(r).iter().flat_map(|(first, last, _)| *first..=*last).collect()
}

#[test]
fn a_share_fetch_decodes_only_the_compacted_batches_it_hands_out() {
    Sim::new(131).run(|rt| async move {
        let (mut d, mut groups, first) = compacted_log(&rt, 40).await;
        let conn = kafka_outbox();
        let mut seen = Vec::new();
        for epoch in 0..20 {
            let before = d.clients.share_scan.batches;
            share_fetch_with(&mut d, &mut groups, &conn, epoch + 1, ("m1", epoch, 0), |r| r.max_records = 2).await;
            seen.extend(offsets(&share_answer(&conn).expect("answered")));
            let decoded = d.clients.share_scan.batches - before;
            assert!(decoded <= 2, "decoded {decoded} batches for two records");
            d.rounds(&mut groups).await;
        }
        assert_eq!(seen, kept(first, 40)[..seen.len()], "in order, none passed over");
        assert!(seen.len() >= 20, "{seen:?}");
    });
}

#[test]
fn a_round_decodes_a_bounded_number_of_bytes_and_the_next_goes_on() {
    Sim::new(132).run(|rt| async move {
        let (mut d, mut groups, first) = compacted_log(&rt, 6).await;
        // Every batch is longer than the bound: one a round, not none.
        d.clients.share_scan.limit = 1;
        let conn = kafka_outbox();
        let mut seen = Vec::new();
        for epoch in 0..6 {
            let before = d.clients.share_scan.batches;
            share_fetch(&mut d, &mut groups, &conn, epoch + 1, ("m1", epoch, 0)).await;
            assert!(d.clients.share_scan.batches <= before + 1);
            seen.extend(offsets(&share_answer(&conn).expect("answered")));
            d.rounds(&mut groups).await;
        }
        assert_eq!(seen, kept(first, 6));
    });
}

#[test]
fn a_share_fetch_the_round_had_no_decoding_left_for_is_served_in_the_next() {
    Sim::new(133).run(|rt| async move {
        let (mut d, mut groups, first) = compacted_log(&rt, 4).await;
        d.clients.share_scan.limit = 1;
        let conns = [kafka_outbox(), kafka_outbox()];
        share_fetch(&mut d, &mut groups, &conns[0], 1, ("m1", 0, 0)).await;
        assert_eq!(offsets(&share_answer(&conns[0]).unwrap()), kept(first, 1));
        // It may not wait, yet an empty answer would call the partition empty and starve it as often as it asks.
        let before = d.clients.share_scan.batches;
        share_fetch(&mut d, &mut groups, &conns[1], 1, ("m2", 0, 0)).await;
        assert_eq!(d.clients.share_scan.batches, before, "the round's decoding is used up");
        assert!(share_answer(&conns[1]).is_none());
        assert!(d.clients.share_fetches_deferred(), "the node is to run the next round at once");
        d.rounds(&mut groups).await;
        let r = share_answer(&conns[1]).expect("answered in the next round");
        assert_eq!(offsets(&r), [first + 6, first + 10]);
        assert!(!d.clients.share_fetches_deferred());
    });
}

/// `m1`'s fetch at epoch 1, waiting for data with the acknowledgement of its one record written; its connection and
/// the record's offset.
async fn waiting_with_a_written_accept(rt: &SimRuntime) -> (CoordDriver, Groups, Arc<Outbox>, i64) {
    use lotse_kafka::messages::share_fetch_request::AcknowledgementBatch;
    let (mut d, mut groups, conn, s) = holding(rt, 1, &[]).await;
    share_fetch_with(&mut d, &mut groups, &conn, 2, ("m1", 1, 1_000), |r| {
        r.topics[0].partitions[0].acknowledgement_batches = vec![AcknowledgementBatch {
            first_offset: s,
            last_offset: s,
            acknowledge_types: vec![1],
            ..Default::default()
        }];
    })
    .await;
    // The write's answer without what the coordinator's own log would add to the partition's here.
    let [job] = &d.clients.take_share_jobs()[..] else { panic!() };
    let view = d.view();
    d.clients
        .share_answered(&job.key, job.generation, ShareAnswer::Written(ErrorCode::NONE), &view, &groups)
        .await
        .unwrap();
    d.rounds(&mut groups).await;
    assert!(share_answer(&conn).is_none(), "it waits for data");
    put(&mut groups, data(1)).await;
    (d, groups, conn, s)
}

/// An answer's code, the outcomes of the acknowledgements it names and what it acquired.
fn outcome(r: &lotse_kafka::messages::ShareFetchResponse) -> (i16, Vec<i16>, usize) {
    let parts = r.responses.iter().flat_map(|t| &t.partitions);
    (r.error_code, parts.map(|p| p.acknowledge_error_code).collect(), acquired(r).len())
}

#[test]
fn written_acknowledgements_are_answered_though_the_member_left_meanwhile() {
    Sim::new(134).run(|rt| async move {
        let (mut d, mut groups, conn, _) = waiting_with_a_written_accept(&rt).await;
        put_share_group(&mut groups, &["m2"]).await;
        past_the_wait(&mut d, &mut groups).await;
        assert_eq!(outcome(&share_answer(&conn).expect("answered")), (0, vec![0], 0), "accepted, and nothing new");
        assert!(loaded(&mut d, &mut groups).await.holders().is_empty());
    });
}

#[test]
fn written_acknowledgements_are_answered_though_the_session_ended_or_moved_on_meanwhile() {
    // Kafka answers the outcomes too: beside 123 when the session moved on, without an error when it ended.
    for (epoch, code) in [(-1, 0), (2, 123)] {
        Sim::new(135).run(move |rt| async move {
            let (mut d, mut groups, conn, _) = waiting_with_a_written_accept(&rt).await;
            share_ack(&mut d, &mut groups, &kafka_outbox(), 3, ("m1", epoch, 0), &[]).await;
            past_the_wait(&mut d, &mut groups).await;
            assert_eq!(outcome(&share_answer(&conn).expect("answered")), (code, vec![0], 0), "epoch {epoch}");
            assert!(loaded(&mut d, &mut groups).await.holders().is_empty());
        });
    }
}

#[test]
fn a_share_fetch_left_without_decoding_comes_first_in_the_next_round() {
    Sim::new(136).run(|rt| async move {
        let (mut d, mut groups, first) = compacted_log(&rt, 1).await;
        d.clients.share_scan.limit = 1;
        // The first one decodes the batch and waits for more bytes, as it would again with every commit.
        let conns = [kafka_outbox(), kafka_outbox()];
        share_fetch(&mut d, &mut groups, &conns[0], 1, ("m1", 0, 60_000)).await;
        share_fetch_with(&mut d, &mut groups, &conns[1], 1, ("m2", 0, 60_000), |r| r.min_bytes = 1).await;
        assert!(share_answer(&conns[0]).is_none() && share_answer(&conns[1]).is_none());
        put(&mut groups, data(1)).await;
        let view = d.view();
        d.clients.after_round(&view, &mut groups).await.unwrap();
        assert_eq!(offsets(&share_answer(&conns[1]).expect("its turn"))[..1], [first]);
    });
}

#[test]
fn a_deferred_share_fetch_goes_on_though_nothing_changed() {
    Sim::new(137).run(|rt| async move {
        let (mut d, mut groups, first) = compacted_log(&rt, 2).await;
        d.clients.share_scan.limit = 1;
        let conns = [kafka_outbox(), kafka_outbox()];
        d.rounds(&mut groups).await;
        share_fetch(&mut d, &mut groups, &conns[0], 1, ("m1", 0, 0)).await;
        serve(&mut d, &mut groups).await;
        d.clients.share_scan.decoded = 1;
        d.clients.shares.take_changed();
        share_fetch_with(&mut d, &mut groups, &conns[1], 1, ("m2", 0, 60_000), |r| r.min_bytes = 1).await;
        assert!(share_answer(&conns[1]).is_none());
        d.clients.shares.take_changed();
        let view = d.view();
        d.clients.after_round(&view, &mut groups).await.unwrap();
        assert_eq!(offsets(&share_answer(&conns[1]).expect("answered")), [first + 6, first + 10]);
    });
}

/// Stream 7 with compacted batches in partition 0, as [`compacted_log`], and partition 1 plain, both loaded, and `m1`'s
/// session of partition 1, then 0, its next epoch 1.
async fn plain_beside_compacted(rt: &SimRuntime) -> (CoordDriver, Groups, Arc<Outbox>, i64) {
    let mut groups = with_group(rt).await;
    let mut plain =
        Replica::open(rt.clone(), "plain", Config::new(1, vec![1]), Nothing, LogConfig::default()).await.unwrap();
    lead(&mut plain).await;
    groups.insert(G + 1, plain);
    let mut d = CoordDriver::new(rt);
    d.two_partitions = true;
    let conn = kafka_outbox();
    let both = |r: &mut lotse_kafka::messages::ShareFetchRequest| {
        let mut plain = r.topics[0].partitions[0].clone();
        plain.partition_index = 1;
        r.topics[0].partitions.insert(0, plain);
    };
    share_fetch_with(&mut d, &mut groups, &conn, 1, ("m1", 0, 0), both).await;
    assert_eq!(share_answer(&conn).expect("answered").error_code, 0);
    serve(&mut d, &mut groups).await;
    let view = d.view();
    assert!((0..2).all(|p| d.clients.shares.is_loaded(&(DEFAULT_TENANT.into(), "g".into(), 7, p))));
    d.clients.after_round(&view, &mut groups).await.unwrap();
    let first = put_compacted(&mut groups, |o| o == 0 || o == 4).await;
    for _ in 1..10 {
        put_compacted(&mut groups, |o| o == 0 || o == 4).await;
    }
    (d, groups, conn, first)
}

/// Partition `index` of an answer: its error and how many ranges it acquired.
fn part(r: &lotse_kafka::messages::ShareFetchResponse, index: i32) -> Option<(i16, usize)> {
    let mut parts = r.responses.iter().flat_map(|t| &t.partitions);
    parts.find(|p| p.partition_index == index).map(|p| (p.error_code, p.acquired_records.len()))
}

#[test]
fn a_compacted_partition_is_served_beside_one_that_always_has_an_answer() {
    // The other has data every time, or answers an error: it is not led.
    for led in [true, false] {
        Sim::new(138).run(move |rt| async move {
            let (mut d, mut groups, conn, _) = plain_beside_compacted(&rt).await;
            d.clients.share_scan.limit = 1;
            if !led {
                let cfg = Config::new(1, vec![1]);
                let r = Replica::open(rt.clone(), "other", cfg, Nothing, LogConfig::default()).await.unwrap();
                groups.insert(G + 1, r);
            }
            let mut served = 0;
            for epoch in 1..=4 {
                if led {
                    put_in(&mut groups, G + 1, data(1)).await;
                }
                // Others used up the round's decoding before the fetch came.
                d.clients.share_scan.decoded = 1;
                // An error ends the wait for more bytes, a turn at decoding or not.
                let wait = if led { 0 } else { 60_000 };
                share_fetch_with(&mut d, &mut groups, &conn, epoch + 1, ("m1", epoch, wait), |r| r.topics.clear())
                    .await;
                let view = d.view();
                d.clients.after_round(&view, &mut groups).await.unwrap();
                let r = share_answer(&conn).expect("answered within a round");
                assert_eq!(part(&r, 1), Some(if led { (0, 1) } else { (6, 0) }), "the other's answer stands: {r:?}");
                served += usize::from(part(&r, 0).is_some_and(|p| p.1 > 0));
            }
            assert_eq!(served, 4, "led {led}: every fetch had its turn at decoding");
        });
    }
}

#[test]
fn the_partitions_take_turns_though_acknowledgements_move_the_epoch_on_too() {
    Sim::new(139).run(|rt| async move {
        let (mut d, mut groups, conn, _) = plain_beside_compacted(&rt).await;
        let mut served = [0, 0];
        for i in 0..4 {
            put_in(&mut groups, G + 1, data(4)).await;
            let epoch = 1 + 2 * i;
            share_fetch_with(&mut d, &mut groups, &conn, 2 * i + 2, ("m1", epoch, 0), |r| {
                r.topics.clear();
                (r.max_records, r.share_acquire_mode) = (1, 1);
            })
            .await;
            let r = share_answer(&conn).expect("answered");
            for p in 0..2 {
                served[p as usize] += part(&r, p).map_or(0, |p| p.1);
            }
            share_ack(&mut d, &mut groups, &conn, 2 * i + 3, ("m1", epoch + 1, 0), &[]).await;
            assert_eq!(ack_answer(&conn), Some((0, vec![0])));
            d.rounds(&mut groups).await;
        }
        assert_eq!(served, [2, 2]);
    });
}

#[test]
fn with_every_lock_used_nothing_past_the_end_is_decoded() {
    Sim::new(140).run(|rt| async move {
        let (mut d, mut groups, conn, s) = holding(&rt, 100, &[("share.partition.max.record.locks", "100")]).await;
        for _ in 0..5 {
            put_compacted(&mut groups, |o| o == 0).await;
        }
        share_ack(&mut d, &mut groups, &conn, 2, ("m1", 1, 0), &[(s + 50, s + 50, &[2])]).await;
        serve(&mut d, &mut groups).await;
        // The record that came back goes out; those past the end could not, and are not looked at.
        let other = kafka_outbox();
        share_fetch(&mut d, &mut groups, &other, 1, ("m2", 0, 0)).await;
        assert_eq!(acquired(&share_answer(&other).unwrap()), [(s + 50, s + 50, 2)]);
        assert_eq!(d.clients.share_scan.batches, 0);
    });
}

#[test]
fn a_partition_s_error_still_ends_the_wait_of_a_deferred_share_fetch() {
    Sim::new(141).run(|rt| async move {
        let (mut d, mut groups, conn, first) = plain_beside_compacted(&rt).await;
        let r = Replica::open(rt.clone(), "other", Config::new(1, vec![1]), Nothing, LogConfig::default());
        groups.insert(G + 1, r.await.unwrap());
        d.clients.share_scan.decoded = usize::MAX;
        share_fetch_with(&mut d, &mut groups, &conn, 2, ("m1", 1, 60_000), |r| r.topics.clear()).await;
        assert!(share_answer(&conn).is_none(), "a turn at decoding first");
        // All there is comes with that turn, less than it asked to wait for; the error is not kept back for more.
        let view = d.view();
        d.clients.after_round(&view, &mut groups).await.unwrap();
        let r = share_answer(&conn).expect("answered");
        assert_eq!((part(&r, 1), offsets(&r)), (Some((6, 0)), kept(first, 10)));
    });
}

/// `DeleteGroups` of `g`: its code.
async fn delete_group(d: &mut CoordDriver, groups: &mut Groups) -> ErrorCode {
    let request = lotse_proto::DeleteGroupsRequest { group_ids: vec!["g".into()], tenant: DEFAULT_TENANT.into() };
    match d.ask(groups, Some(Request::DeleteGroups(request))).await {
        Some(Response::DeleteGroups(r)) => r.results[0].error,
        other => panic!("{other:?}"),
    }
}

#[test]
fn a_partition_held_while_its_group_is_deleted_writes_nothing_and_loads_again() {
    Sim::new(140).run(|rt| async move {
        let (mut d, mut groups, _conn, s) = holding(&rt, 3, &[]).await;
        assert_eq!(delete_group(&mut d, &mut groups).await, ErrorCode::GROUP_NOT_EMPTY);
        // The members are gone, the session of one is still open: the partition was held here, and what the member gave
        // back is still to be written.
        put_share_group(&mut groups, &[]).await;
        assert_eq!(delete_group(&mut d, &mut groups).await, ErrorCode::NONE);
        assert!(!d.clients.shares.is_loaded(&key()), "dropped once the replica here shows it gone");
        assert!(!held(&mut d, &mut groups).await.found);
        // The id is used again before that is written.
        put_share_group(&mut groups, &["m1"]).await;
        assert_eq!(serve(&mut d, &mut groups).await, 1, "the write of what came back");
        assert!(!held(&mut d, &mut groups).await.found, "it is fenced, and nothing came back");
        assert!(!d.clients.shares.is_loaded(&key()));
        d.now = d.now + Duration::from_millis(101);
        d.rounds(&mut groups).await;
        assert!(loaded(&mut d, &mut groups).await.settled().start_offset > s, "a new group: at the end");
        assert!(held(&mut d, &mut groups).await.state_epoch > 0, "above the deleted state's epoch");
    });
}

#[test]
fn a_deletion_waits_for_the_share_writes_in_flight() {
    // Applied after a write and before its answer, the deletion would have the write answered fenced though it was
    // written.
    Sim::new(141).run(|rt| async move {
        let mut groups = with_group(&rt).await;
        put_share_group(&mut groups, &[]).await;
        let mut d = CoordDriver::new(&rt);
        let view = d.view();
        let Request::WriteShareState(w) = share_write(3, 1, 10) else { unreachable!() };
        let writer = Arc::new(Outbox::default());
        d.clients.write_share_state(writer.clone(), 1, w, &view, &mut groups);
        assert_eq!(delete_group(&mut d, &mut groups).await, ErrorCode::CONCURRENT_GROUP_CHANGE);
        match &drain(&writer, ApiKey::WRITE_SHARE_STATE).0[..] {
            [Response::Outcome(o)] => assert_eq!(o.error, ErrorCode::NONE),
            other => panic!("{other:?}"),
        }
        assert!(held(&mut d, &mut groups).await.found);
        assert_eq!(delete_group(&mut d, &mut groups).await, ErrorCode::NONE);
        assert!(d.clients.busy.is_empty());
    });
}

/// The coordinator's answer to a read of a state at these epochs.
fn state_at(leader_epoch: i32, state_epoch: i32) -> ShareAnswer {
    ShareAnswer::Read(Ok(ReadShareStateResponse { found: true, leader_epoch, state_epoch, ..Default::default() }))
}

#[test]
fn a_session_that_opens_has_the_state_compared_with_the_coordinator_s() {
    // This node leads the partition; the coordinator group is led elsewhere, so its leader is asked.
    const ELSEWHERE: GroupId = G + 5;
    let answers = [
        (Some((0, 0)), Ok(true)),
        (Some((0, 1)), Ok(false)),
        (Some((1, 0)), Ok(false)),
        // Asked again: a new load would hand out twice what others hold here.
        (None, Ok(false)),
    ];
    for (ahead, expected) in answers {
        Sim::new(142).run(move |rt| async move {
            let mut groups = with_group(&rt).await;
            let mut d = CoordDriver::new(&rt);
            let p = loaded(&mut d, &mut groups).await;
            let at = (p.leader_epoch(), p.state_epoch());
            d.coordinator = ELSEWHERE;
            let view = d.view();
            d.clients.shares.check(&key(), &view, &groups);
            // A second session: only the answer to its own check counts.
            d.clients.shares.check(&key(), &view, &groups);
            let jobs = d.clients.take_share_jobs();
            assert_eq!(jobs.len(), 2);
            for job in &jobs {
                let ShareRequest::Read(r) = &job.request else { panic!("{job:?}") };
                assert_eq!(r.leader_epoch, -1, "it claims nothing");
            }
            d.clients.share_answered(&key(), jobs[0].generation, state_at(at.0, at.1), &view, &groups).await.unwrap();
            assert!(matches!(d.clients.shares.partition(&key(), &view, &groups), Ok(None)), "nothing served yet");
            let answer = match ahead {
                Some((leader, state)) => state_at(at.0 + leader, at.1 + state),
                None => ShareAnswer::Read(Err(ErrorCode::COORDINATOR_NOT_AVAILABLE)),
            };
            d.clients.share_answered(&key(), jobs[1].generation, answer, &view, &groups).await.unwrap();
            let got = d.clients.shares.partition(&key(), &view, &groups).map(|p| p.is_some());
            assert_eq!(got, expected, "ahead by {ahead:?}");
            assert_eq!(d.clients.take_share_jobs().len(), usize::from(expected == Ok(false)), "loaded or asked again");
        });
    }
}

#[test]
fn a_state_deleted_while_a_session_was_away_is_not_served() {
    Sim::new(143).run(|rt| async move {
        let mut groups = with_group(&rt).await;
        let mut d = CoordDriver::new(&rt);
        loaded(&mut d, &mut groups).await;
        d.coordinator = G + 5;
        let view = d.view();
        d.clients.shares.check(&key(), &view, &groups);
        let job = d.clients.take_share_jobs().remove(0);
        let none = ShareAnswer::Read(Ok(ReadShareStateResponse::default()));
        d.clients.share_answered(&key(), job.generation, none, &view, &groups).await.unwrap();
        assert!(!d.clients.shares.is_loaded(&key()));
    });
}

#[test]
fn a_session_that_opens_while_the_partition_loads_has_what_was_loaded_checked() {
    Sim::new(144).run(|rt| async move {
        let mut groups = with_group(&rt).await;
        let mut d = CoordDriver::new(&rt);
        let view = d.view();
        assert!(matches!(d.clients.shares.partition(&key(), &view, &groups), Ok(None)));
        let job = d.clients.take_share_jobs().remove(0);
        let claimed = answer_of(&mut d, &mut groups, &job).await;
        d.clients.shares.check(&key(), &view, &groups);
        // The offsets are altered after the claim and before its answer came here.
        let r = groups.get_mut(&G).unwrap();
        let alter = crate::share::record::ShareRecord::Alter { group: "g".into(), starts: vec![(7, 0, 1)] };
        r.propose_internal(crate::share::record::share_batch(&alter).unwrap()).unwrap();
        for _ in 0..3 {
            r.process().await.unwrap();
        }
        d.clients.share_answered(&key(), job.generation, claimed, &view, &groups).await.unwrap();
        assert_eq!(loaded(&mut d, &mut groups).await.settled().start_offset, 1);
    });
}

#[test]
fn a_partition_without_sessions_is_dropped_after_a_while() {
    Sim::new(145).run(|rt| async move {
        let (mut d, mut groups, conn, s) = holding(&rt, 3, &[]).await;
        let start = d.now;
        d.now = start + Duration::from_secs(70);
        d.rounds(&mut groups).await;
        serve(&mut d, &mut groups).await;
        assert!(d.clients.shares.is_loaded(&key()), "its session is open");
        share_ack(&mut d, &mut groups, &conn, 2, ("m1", -1, 0), &[]).await;
        serve(&mut d, &mut groups).await;
        d.now = start + Duration::from_secs(129);
        d.rounds(&mut groups).await;
        assert!(d.clients.shares.is_loaded(&key()), "a consumer that starts again finds it");
        d.now = start + Duration::from_secs(130);
        d.rounds(&mut groups).await;
        assert!(!d.clients.shares.is_loaded(&key()));
        // The members timed out meanwhile.
        put_share_group(&mut groups, &["m1"]).await;
        assert_eq!(loaded(&mut d, &mut groups).await.settled().start_offset, s, "what it held is written");
    });
}

#[test]
fn the_states_of_a_deleted_stream_are_removed_by_a_record() {
    Sim::new(146).run(|rt| async move {
        let mut groups = with_group(&rt).await;
        let mut d = CoordDriver::new(&rt);
        assert_eq!(share_write_code(&mut d, &mut groups, share_write(3, 1, 10)).await, ErrorCode::NONE);
        d.now = d.now + Duration::from_secs(2);
        d.rounds(&mut groups).await;
        assert!(held(&mut d, &mut groups).await.found, "the stream is there");
        d.deleted = Box::leak(Box::new(crate::metadata::Deleted {
            tombstones: BTreeSet::from([7]),
            ..crate::metadata::Deleted::NONE
        }));
        // Not while a write of it is in flight: it would be answered fenced though it was written.
        d.now = d.now + Duration::from_secs(2);
        let view = d.view();
        let Request::WriteShareState(w) = share_write(3, 1, 11) else { unreachable!() };
        let writer = Arc::new(Outbox::default());
        d.clients.write_share_state(writer.clone(), 1, w, &view, &mut groups);
        let last = groups[&G].raft_ref().last_index();
        d.clients.after_round(&view, &mut groups).await.unwrap();
        assert_eq!(groups[&G].raft_ref().last_index(), last, "the removal waits");
        d.rounds(&mut groups).await;
        match &drain(&writer, ApiKey::WRITE_SHARE_STATE).0[..] {
            [Response::Outcome(o)] => assert_eq!(o.error, ErrorCode::NONE),
            other => panic!("{other:?}"),
        }
        d.now = d.now + Duration::from_secs(2);
        d.rounds(&mut groups).await;
        assert!(groups[&G].coordinator().shares().resources().is_empty());
        // What a leader that has not heard of it still writes does not bring it back.
        assert_eq!(share_write_code(&mut d, &mut groups, share_write(3, 1, 12)).await, ErrorCode::FENCED_STATE_EPOCH);
        let last = groups[&G].raft_ref().last_index();
        d.now = d.now + Duration::from_secs(2);
        d.rounds(&mut groups).await;
        assert_eq!(groups[&G].raft_ref().last_index(), last, "nothing more to remove");
    });
}

/// Sends a Kafka request at version 0 and correlation id 1 on a new connection, run through the rounds after it; the
/// answer's body, past its header.
async fn kafka_request(
    d: &mut CoordDriver,
    groups: &mut Groups,
    api_key: i16,
    request: lotse_kafka::frame::KafkaRequest,
) -> Bytes {
    kafka_request_at(d, groups, (api_key, 0), request).await
}

/// [`kafka_request`] at a (flexible) version.
async fn kafka_request_at(
    d: &mut CoordDriver,
    groups: &mut Groups,
    (api_key, api_version): (i16, i16),
    request: lotse_kafka::frame::KafkaRequest,
) -> Bytes {
    let conn = kafka_outbox();
    assert!(conn.kafka_reserve(1));
    let header = lotse_kafka::frame::RequestHeader { api_key, api_version, correlation_id: 1, client_id: None };
    let call = crate::kafka::KafkaCall { header, request, listener: listener() };
    let view = d.view();
    d.clients.handle(ClientRequest::kafka(conn.clone(), call, Principal::Anonymous, 0), &view, groups).await.unwrap();
    d.rounds(groups).await;
    conn.queue.lock().unwrap().pop_front().expect("answered").slice(5..)
}

/// `AlterShareGroupOffsets` of `g` to `start` on partition 0 of `orders`: the answer's code.
async fn alter_to(d: &mut CoordDriver, groups: &mut Groups, start_offset: i64) -> i16 {
    use lotse_kafka::messages::*;
    use lotse_kafka::wire::Decode;
    let partition = alter_share_group_offsets_request::AlterShareGroupOffsetsRequestPartition {
        start_offset,
        ..Default::default()
    };
    let topic = alter_share_group_offsets_request::AlterShareGroupOffsetsRequestTopic {
        topic_name: "orders".into(),
        partitions: vec![partition],
        ..Default::default()
    };
    let r = AlterShareGroupOffsetsRequest { group_id: "g".into(), topics: vec![topic], ..Default::default() };
    let request = lotse_kafka::frame::KafkaRequest::AlterShareGroupOffsets(r);
    let mut body = kafka_request(d, groups, 91, request).await;
    AlterShareGroupOffsetsResponse::decode(&mut body, 0).unwrap().error_code
}

/// `DeleteShareGroupOffsets` of `g` on `orders`: the answer's code.
async fn delete_orders(d: &mut CoordDriver, groups: &mut Groups) -> i16 {
    use lotse_kafka::messages::*;
    use lotse_kafka::wire::Decode;
    let topic = delete_share_group_offsets_request::DeleteShareGroupOffsetsRequestTopic {
        topic_name: "orders".into(),
        ..Default::default()
    };
    let r = DeleteShareGroupOffsetsRequest { group_id: "g".into(), topics: vec![topic], ..Default::default() };
    let request = lotse_kafka::frame::KafkaRequest::DeleteShareGroupOffsets(r);
    let mut body = kafka_request(d, groups, 92, request).await;
    DeleteShareGroupOffsetsResponse::decode(&mut body, 0).unwrap().error_code
}

#[test]
fn an_alter_and_an_offset_deletion_wait_for_the_share_writes_in_flight() {
    for alter in [true, false] {
        Sim::new(147).run(move |rt| async move {
            let mut groups = with_group(&rt).await;
            put_share_group(&mut groups, &[]).await;
            let mut d = CoordDriver::new(&rt);
            let view = d.view();
            let Request::WriteShareState(w) = share_write(3, 1, 10) else { unreachable!() };
            let writer = Arc::new(Outbox::default());
            d.clients.write_share_state(writer.clone(), 1, w, &view, &mut groups);
            let change = async |d: &mut CoordDriver, groups: &mut Groups| {
                if alter { alter_to(d, groups, 20).await } else { delete_orders(d, groups).await }
            };
            assert_eq!(change(&mut d, &mut groups).await, 14, "asked again by Kafka's clients");
            match &drain(&writer, ApiKey::WRITE_SHARE_STATE).0[..] {
                [Response::Outcome(o)] => assert_eq!(o.error, ErrorCode::NONE, "written, and told so"),
                other => panic!("{other:?}"),
            }
            assert_eq!(held(&mut d, &mut groups).await.start_offset, 10);
            assert_eq!(change(&mut d, &mut groups).await, 0);
            let after = held(&mut d, &mut groups).await;
            assert_eq!((after.found, after.start_offset), if alter { (true, 20) } else { (false, 0) });
            // The writer, which still holds what was there, is fenced.
            let late = share_write_code(&mut d, &mut groups, share_write(3, 1, 11)).await;
            assert_eq!(late, ErrorCode::FENCED_STATE_EPOCH);
            assert!(d.clients.busy.is_empty());
        });
    }
}

#[test]
fn a_partition_without_sessions_stays_until_what_it_holds_is_written() {
    Sim::new(148).run(|rt| async move {
        let (mut d, mut groups, conn, s) = holding(&rt, 3, &[]).await;
        // The closing acknowledgement's write does not come back.
        share_ack(&mut d, &mut groups, &conn, 2, ("m1", -1, 0), &[(s, s, &[1])]).await;
        d.now = d.now + Duration::from_secs(70);
        d.rounds(&mut groups).await;
        assert!(d.clients.shares.is_loaded(&key()));
        assert_eq!(ack_answer(&conn), None);
        serve(&mut d, &mut groups).await;
        d.rounds(&mut groups).await;
        assert_eq!(ack_answer(&conn), Some((0, vec![0])), "answered with what became of it");
        d.rounds(&mut groups).await;
        assert!(!d.clients.shares.is_loaded(&key()), "then dropped");
    });
}

#[test]
fn an_alter_is_answered_only_once_it_applied() {
    use lotse_kafka::messages::*;
    Sim::new(149).run(|rt| async move {
        let mut groups = coordinator_at(&rt, crate::version::KAFKA_SINCE).await;
        let mut d = CoordDriver::new(&rt);
        let conn = kafka_outbox();
        assert!(conn.kafka_reserve(1));
        let topic = alter_share_group_offsets_request::AlterShareGroupOffsetsRequestTopic {
            topic_name: "orders".into(),
            partitions: vec![Default::default()],
            ..Default::default()
        };
        let r = AlterShareGroupOffsetsRequest { group_id: "g".into(), topics: vec![topic], ..Default::default() };
        let request = lotse_kafka::frame::KafkaRequest::AlterShareGroupOffsets(r);
        let header =
            lotse_kafka::frame::RequestHeader { api_key: 91, api_version: 0, correlation_id: 1, client_id: None };
        let call = crate::kafka::KafkaCall { header, request, listener: listener() };
        let view = d.view();
        let req = ClientRequest::kafka(conn.clone(), call, Principal::Anonymous, 0);
        d.clients.handle(req, &view, &mut groups).await.unwrap();
        let last = groups[&G].raft_ref().last_index();
        let mut committed_first = false;
        for _ in 0..5 {
            groups.get_mut(&G).unwrap().process().await.unwrap();
            d.clients.after_round(&view, &mut groups).await.unwrap();
            let applied = groups[&G].applied() >= last;
            committed_first |= groups[&G].raft_ref().commit() >= last && !applied;
            assert_eq!(!conn.queue.lock().unwrap().is_empty(), applied, "answered when it applied, not before");
            assert_eq!(groups[&G].coordinator().shares().get("g", 7, 0).is_some(), applied);
        }
        assert!(committed_first, "the record was committed for a round before it applied");
        assert!(groups[&G].applied() >= last);
    });
}

/// Where the coordinator group is led when it is not on this node, which then holds no replica of it either.
const ELSEWHERE: GroupId = G + 5;

/// The one share-state request asked for, a read that claims nothing: its number.
fn only_check(d: &mut CoordDriver) -> u64 {
    let jobs = d.clients.take_share_jobs();
    let reads = jobs.iter().filter_map(|j| match &j.request {
        ShareRequest::Read(read) => Some((j.generation, read.leader_epoch)),
        ShareRequest::Write(_) => None,
    });
    let [(generation, -1)] = reads.collect::<Vec<_>>()[..] else { panic!("one read that claims nothing: {jobs:?}") };
    generation
}

#[test]
fn a_partition_added_to_an_open_session_is_checked_before_it_is_served() {
    // A departed member's session keeps the partition loaded here while the offsets are altered; another member adds
    // it to a session it opened without it.
    for rewind in [false, true] {
        Sim::new(150).run(move |rt| async move {
            let (mut d, mut groups, conn, s) = holding(&rt, 3, &[]).await;
            // Held as `s + 1`, or as `s + 3` with nothing left to deliver.
            let done = if rewind { s + 2 } else { s };
            share_ack(&mut d, &mut groups, &conn, 2, ("m1", 1, 0), &[(s, done, &[1])]).await;
            serve(&mut d, &mut groups).await;
            d.clients.shares.release(&key(), "m1");
            serve(&mut d, &mut groups).await;
            let p = loaded(&mut d, &mut groups).await;
            let at = (p.leader_epoch(), p.state_epoch());
            d.coordinator = ELSEWHERE;
            let other = kafka_outbox();
            share_fetch_with(&mut d, &mut groups, &other, 1, ("m2", 0, 0), |r| r.topics.clear()).await;
            assert_eq!(acquired(&share_answer(&other).unwrap()), []);
            assert!(d.clients.take_share_jobs().is_empty(), "it names no partition yet");
            share_fetch(&mut d, &mut groups, &other, 2, ("m2", 1, 1_000)).await;
            let check = only_check(&mut d);
            d.rounds(&mut groups).await;
            assert!(share_answer(&other).is_none(), "nothing is handed out before the answer");
            let view = d.view();
            d.clients.share_answered(&key(), check, state_at(at.0, at.1 + 1), &view, &groups).await.unwrap();
            d.rounds(&mut groups).await;
            // Claimed again: what the alter wrote.
            let start = if rewind { s } else { s + 2 };
            let jobs = d.clients.take_share_jobs();
            let [ShareJob { generation, request: ShareRequest::Read(read), .. }] = &jobs[..] else {
                panic!("{jobs:?}")
            };
            let claimed = ReadShareStateResponse {
                found: true,
                leader_epoch: read.leader_epoch,
                state_epoch: at.1 + 1,
                start_offset: start,
                ..Default::default()
            };
            d.clients
                .share_answered(&key(), *generation, ShareAnswer::Read(Ok(claimed)), &view, &groups)
                .await
                .unwrap();
            past_the_wait(&mut d, &mut groups).await;
            assert_eq!(acquired(&share_answer(&other).unwrap()), [(start, s + 2, 1)], "rewind {rewind}");
            // Checked once: the next fetch asks nothing more.
            share_fetch(&mut d, &mut groups, &other, 3, ("m2", 2, 0)).await;
            assert!(d.clients.take_share_jobs().iter().all(|j| matches!(j.request, ShareRequest::Write(_))));
        });
    }
}

#[test]
fn a_partition_a_renewing_fetch_opened_a_session_with_is_checked_by_the_next() {
    Sim::new(151).run(|rt| async move {
        let mut groups = with_group(&rt).await;
        let mut d = CoordDriver::new(&rt);
        loaded(&mut d, &mut groups).await;
        d.coordinator = ELSEWHERE;
        let conn = kafka_outbox();
        share_fetch_with(&mut d, &mut groups, &conn, 1, ("m1", 0, 0), |r| {
            (r.is_renew_ack, r.max_bytes, r.min_bytes, r.max_records, r.max_wait_ms) = (true, 0, 0, 0, 0);
        })
        .await;
        assert_eq!(share_answer(&conn).unwrap().error_code, 0);
        assert!(d.clients.take_share_jobs().is_empty(), "it fetches nothing");
        share_fetch(&mut d, &mut groups, &conn, 2, ("m1", 1, 0)).await;
        only_check(&mut d);
    });
}

#[test]
fn a_node_with_the_coordinator_s_state_drops_what_was_altered_or_deleted() {
    // Whatever sessions are open: a member that comes back to its own opens none.
    for alter in [true, false] {
        Sim::new(152).run(move |rt| async move {
            let (mut d, mut groups, _conn, s) = holding(&rt, 3, &[]).await;
            put_share_group(&mut groups, &[]).await;
            d.rounds(&mut groups).await;
            serve(&mut d, &mut groups).await;
            assert!(d.clients.shares.is_loaded(&key()));
            let code = if alter {
                alter_to(&mut d, &mut groups, s + 1).await
            } else {
                delete_orders(&mut d, &mut groups).await
            };
            assert_eq!(code, 0);
            d.rounds(&mut groups).await;
            assert!(!d.clients.shares.is_loaded(&key()), "alter {alter}");
        });
    }
}

#[test]
fn a_node_without_the_coordinator_s_state_asks_for_it_while_sessions_are_open() {
    Sim::new(153).run(|rt| async move {
        let (mut d, mut groups, conn, _) = holding(&rt, 3, &[]).await;
        let p = loaded(&mut d, &mut groups).await;
        let at = (p.leader_epoch(), p.state_epoch());
        d.coordinator = ELSEWHERE;
        let start = d.now;
        d.now = start + Duration::from_millis(4_999);
        d.rounds(&mut groups).await;
        assert!(d.clients.take_share_jobs().is_empty(), "not yet");
        // The same state, or no answer: it goes on, and is served meanwhile.
        for (n, answer) in
            [state_at(at.0, at.1), ShareAnswer::Read(Err(ErrorCode::COORDINATOR_NOT_AVAILABLE))].into_iter().enumerate()
        {
            d.now = start + Duration::from_secs(5 * (n as u64 + 1));
            d.rounds(&mut groups).await;
            let ask = only_check(&mut d);
            d.rounds(&mut groups).await;
            assert!(d.clients.take_share_jobs().is_empty(), "one at a time");
            assert!(d.clients.shares.is_loaded(&key()));
            let view = d.view();
            assert!(matches!(d.clients.shares.partition(&key(), &view, &groups), Ok(Some(_))), "served");
            d.clients.share_answered(&key(), ask, answer, &view, &groups).await.unwrap();
            assert!(d.clients.shares.is_loaded(&key()));
        }
        // Altered since.
        d.now = start + Duration::from_secs(15);
        d.rounds(&mut groups).await;
        let ask = only_check(&mut d);
        d.now = start + Duration::from_secs(20);
        d.rounds(&mut groups).await;
        assert!(d.clients.take_share_jobs().is_empty(), "one at a time, however long it takes");
        let view = d.view();
        d.clients.share_answered(&key(), ask, state_at(0, at.1 + 1), &view, &groups).await.unwrap();
        assert!(!d.clients.shares.is_loaded(&key()));
        // Nobody reads it: nothing is asked.
        d.coordinator = G;
        loaded(&mut d, &mut groups).await;
        share_ack(&mut d, &mut groups, &conn, 2, ("m1", -1, 0), &[]).await;
        d.coordinator = ELSEWHERE;
        d.now = start + Duration::from_secs(30);
        d.rounds(&mut groups).await;
        assert!(d.clients.take_share_jobs().is_empty());
        assert!(d.clients.shares.is_loaded(&key()));
    });
}

#[test]
fn a_partition_whose_last_session_ended_while_it_loaded_is_dropped_after_a_while() {
    Sim::new(154).run(|rt| async move {
        let mut groups = with_group(&rt).await;
        let mut d = CoordDriver::new(&rt);
        let start = d.now;
        let view = d.view();
        assert!(matches!(d.clients.shares.partition(&key(), &view, &groups), Ok(None)));
        d.clients.shares.group_idle(DEFAULT_TENANT, "g", start);
        serve(&mut d, &mut groups).await;
        assert!(d.clients.shares.is_loaded(&key()));
        d.now = start + Duration::from_secs(60);
        d.rounds(&mut groups).await;
        assert!(!d.clients.shares.is_loaded(&key()));
    });
}

#[test]
fn forgetting_a_tenant_s_group_waits_for_its_share_writes_in_flight() {
    Sim::new(155).run(|rt| async move {
        let mut groups = coordinator_at(&rt, crate::version::KAFKA_SINCE).await;
        let mut d = CoordDriver::new(&rt);
        let mut access = crate::access::Access::default();
        access.gone.insert("acme".into(), 41);
        d.access = Box::leak(Box::new(access));
        let group = crate::client::ids::key("acme", 41, "g");
        let Request::WriteShareState(w) = share_write(3, 1, 10) else { unreachable!() };
        let writer = Arc::new(Outbox::default());
        let view = d.view();
        let w = lotse_proto::WriteShareStateRequest { group: group.clone(), ..w };
        d.clients.write_share_state(writer.clone(), 1, w.clone(), &view, &mut groups);
        d.rounds(&mut groups).await;
        drain(&writer, ApiKey::WRITE_SHARE_STATE);
        assert!(groups[&G].coordinator().shares().get(&group, 7, 0).is_some());
        // Another write is on its way when the tenant's keys are to be forgotten.
        d.now = d.now + Duration::from_secs(2);
        let view = d.view();
        let again =
            lotse_proto::WriteShareStateRequest { write: w.write + 1, start_offset: 11, batches: Vec::new(), ..w };
        d.clients.write_share_state(writer.clone(), 2, again, &view, &mut groups);
        let last = groups[&G].raft_ref().last_index();
        d.clients.after_round(&view, &mut groups).await.unwrap();
        assert_eq!(groups[&G].raft_ref().last_index(), last, "the removal waits");
        d.rounds(&mut groups).await;
        match &drain(&writer, ApiKey::WRITE_SHARE_STATE).0[..] {
            [Response::Outcome(o)] => assert_eq!(o.error, ErrorCode::NONE, "written, and told so"),
            other => panic!("{other:?}"),
        }
        d.now = d.now + Duration::from_secs(2);
        d.rounds(&mut groups).await;
        assert!(groups[&G].coordinator().shares().get(&group, 7, 0).is_none());
    });
}

#[test]
fn a_node_whose_replica_of_the_coordinator_group_lags_asks_its_leader_too() {
    Sim::new(156).run(|rt| async move {
        let (mut d, mut groups, _conn, _) = holding(&rt, 1, &[]).await;
        d.now = d.now + Duration::from_secs(5);
        d.rounds(&mut groups).await;
        assert!(d.clients.take_share_jobs().is_empty(), "its own replica tells");
        d.lagging = Box::leak(Box::new(BTreeSet::from([G])));
        d.rounds(&mut groups).await;
        only_check(&mut d);
    });
}

#[test]
fn a_partition_a_node_behind_could_not_check_is_checked_by_the_next_fetch() {
    Sim::new(157).run(|rt| async move {
        // The node cannot tell the cluster version when the session opens, and refuses its partition for now.
        let mut groups = coordinator_at(&rt, crate::version::KAFKA_SINCE - 1).await;
        let mut d = CoordDriver::new(&rt);
        (d.behind, d.coordinator) = (true, ELSEWHERE);
        let conn = kafka_outbox();
        share_fetch(&mut d, &mut groups, &conn, 1, ("m1", 0, 0)).await;
        assert_eq!(share_answer(&conn).unwrap().responses[0].partitions[0].error_code, 6);
        // It caught up, and holds the partition.
        let version = crate::version::KAFKA_SINCE;
        let r = groups.get_mut(&G).unwrap();
        r.propose_internal(crate::metadata::record(&crate::metadata::Change::SetClusterVersion { version })).unwrap();
        put_share_group(&mut groups, &["m1"]).await;
        (d.behind, d.coordinator) = (false, G);
        loaded(&mut d, &mut groups).await;
        d.coordinator = ELSEWHERE;
        share_fetch(&mut d, &mut groups, &conn, 2, ("m1", 1, 0)).await;
        only_check(&mut d);
    });
}

/// A batch with a record at each of `times`.
fn data_at(times: &[i64]) -> Bytes {
    let mut b = BatchBuilder::new(BatchOptions::default());
    for t in times {
        b.push(*t, None, Some(b"v"), &[]);
    }
    b.finish().unwrap()
}

/// The start offset a new group finds with `share.auto.offset.reset` at `reset` when the wall clock says `unix_ms`,
/// in a log with records at 1,000, then 1,500 and 2,500 in one batch, then 3,000, the last below nothing newer; and
/// the first record's offset.
async fn start_at(rt: &SimRuntime, reset: &str, unix_ms: u64) -> (i64, i64) {
    let mut groups = with_group(rt).await;
    set_group_configs(&mut groups, &[("share.auto.offset.reset", reset)]).await;
    let first = put(&mut groups, data_at(&[1_000])).await;
    put(&mut groups, data_at(&[1_500, 2_500])).await;
    put(&mut groups, data_at(&[3_000])).await;
    let mut d = CoordDriver::new(rt);
    d.unix_ms = unix_ms;
    let start = loaded(&mut d, &mut groups).await.settled().start_offset;
    assert_eq!(held(&mut d, &mut groups).await.start_offset, start, "written, so a failover keeps it");
    (start, first)
}

#[test]
fn by_duration_picks_the_first_record_at_or_after_now_minus_the_duration() {
    for (reset, unix_ms, expected) in [
        // 2,000: the second record of the second batch, as Kafka names the record and not its batch.
        ("by_duration:PT10S", 12_000, 2),
        // Exactly the time of a record.
        ("by_duration:PT10S", 12_500, 2),
        ("by_duration:PT9.999S", 12_500, 3),
        // Before the oldest, and before the epoch.
        ("by_duration:PT1M", 60_500, 0),
        ("by_duration:P9999D", 12_000, 0),
    ] {
        Sim::new(140).run(|rt| async move {
            let (start, first) = start_at(&rt, reset, unix_ms).await;
            assert_eq!(start - first, expected, "{reset} at {unix_ms}");
        });
    }
}

/// No record is as new: the group starts at the end, as `ListOffsets` answers such a time. (Kafka fails to load the
/// partition until there is such a record, which then is the first one past this end.)
#[test]
fn by_duration_without_a_record_as_new_starts_at_the_end() {
    Sim::new(141).run(|rt| async move {
        let (start, first) = start_at(&rt, "by_duration:PT1S", 60_000).await;
        assert!(start > first + 3, "past every record: {start}");
    });
}

/// `DeleteRecords` of partition 0 of stream 7 up to `offset`.
async fn delete_up_to(d: &mut CoordDriver, groups: &mut Groups, offset: i64) {
    let request = lotse_proto::DeleteRecordsRequest {
        resources: vec![lotse_proto::DeleteRecordsResource {
            resource_id: 7,
            partitions: vec![lotse_proto::DeleteRecordsPartition { partition: 0, offset }],
        }],
        timeout_ms: 1_000,
    };
    let Some(Response::DeleteRecords(r)) = d.ask(groups, Some(Request::DeleteRecords(request))).await else { panic!() };
    let p = &r.resources[0].partitions[0];
    assert_eq!((p.error, p.low_watermark), (ErrorCode::NONE, offset as u64));
}

/// The records before the log start are gone, whether they came back to the group or were never fetched: the group
/// goes on at the log start instead of waiting for them.
#[test]
fn delete_records_past_the_start_offset_moves_it() {
    Sim::new(142).run(|rt| async move {
        let (mut d, mut groups, conn, s) = holding(&rt, 6, &[]).await;
        // m1's session ends and its records come back; the first three of the batch are deleted.
        share_fetch(&mut d, &mut groups, &conn, 2, ("m1", -1, 0)).await;
        assert_eq!(share_answer(&conn).expect("answered").error_code, 0);
        serve(&mut d, &mut groups).await;
        delete_up_to(&mut d, &mut groups, s + 3).await;
        share_fetch(&mut d, &mut groups, &conn, 3, ("m1", 0, 0)).await;
        serve(&mut d, &mut groups).await;
        let r = match share_answer(&conn) {
            Some(r) => r,
            None => {
                d.rounds(&mut groups).await;
                share_answer(&conn).expect("answered")
            }
        };
        assert_eq!(acquired(&r), [(s + 3, s + 5, 2)], "{r:?}");
        // The next write says where the group starts now.
        share_ack(&mut d, &mut groups, &conn, 4, ("m1", 1, 0), &[(s + 3, s + 3, &[1])]).await;
        serve(&mut d, &mut groups).await;
        assert_eq!(held(&mut d, &mut groups).await.start_offset, s + 4);
        // Everything is deleted, what m1 holds too: new records are delivered all the same.
        let end = groups[&G].readable_end(false) as i64;
        delete_up_to(&mut d, &mut groups, end).await;
        let n = put(&mut groups, data(1)).await;
        let other = kafka_outbox();
        share_fetch(&mut d, &mut groups, &other, 1, ("m2", 0, 0)).await;
        serve(&mut d, &mut groups).await;
        d.rounds(&mut groups).await;
        let r = share_answer(&other).expect("answered");
        assert_eq!(acquired(&r), [(n, n, 1)], "{r:?}");
    });
}

/// The start offset the coordinator claims partition `partition` of stream 7 with for a leader of epoch 9.
async fn claimed(d: &mut CoordDriver, groups: &mut Groups, partition: u32) -> (ErrorCode, i64) {
    let Request::ReadShareState(r) = share_read_at(9) else { unreachable!() };
    let claim = lotse_proto::ReadShareStateRequest { partition, ..r };
    match d.ask(groups, Some(Request::ReadShareState(claim))).await {
        Some(Response::ReadShareState(r)) => (r.error, r.start_offset),
        other => panic!("{other:?}"),
    }
}

/// Kafka's coordinator starts the partitions a topic had when the group came to it by `share.auto.offset.reset` (−1)
/// and those added later at offset 0, so that no record produced before their first fetch is skipped.
#[test]
fn a_partition_added_to_a_stream_the_group_knows_starts_at_offset_0() {
    for restart in [false, true] {
        Sim::new(143).run(|rt| async move {
            let mut groups = with_group(&rt).await;
            let mut d = CoordDriver::new(&rt);
            assert_eq!(claimed(&mut d, &mut groups, 0).await, (ErrorCode::NONE, -1), "a new stream: the reset");
            if restart {
                new_term(&rt, &mut groups).await;
            }
            d.two_partitions = true;
            assert_eq!(claimed(&mut d, &mut groups, 1).await, (ErrorCode::NONE, 0), "added since");
            assert_eq!(claimed(&mut d, &mut groups, 0).await, (ErrorCode::NONE, -1), "as it was");
        });
        // Both were there from the start: the reset for both, however late the second is fetched.
        Sim::new(144).run(|rt| async move {
            let mut groups = with_group(&rt).await;
            let mut d = CoordDriver::new(&rt);
            d.two_partitions = true;
            assert_eq!(claimed(&mut d, &mut groups, 0).await, (ErrorCode::NONE, -1));
            if restart {
                new_term(&rt, &mut groups).await;
            }
            assert_eq!(claimed(&mut d, &mut groups, 1).await, (ErrorCode::NONE, -1), "there from the start");
        });
    }
}

/// A coordinator that does not know the partition cannot tell whether it was added: it says so, and writes nothing.
#[test]
fn a_claim_for_a_partition_the_coordinator_does_not_know_yet_is_retried() {
    Sim::new(145).run(|rt| async move {
        let mut groups = with_group(&rt).await;
        let mut d = CoordDriver::new(&rt);
        let before = groups[&G].raft_ref().last_index();
        assert_eq!(claimed(&mut d, &mut groups, 1).await.0, ErrorCode::COORDINATOR_NOT_AVAILABLE);
        assert_eq!(groups[&G].raft_ref().last_index(), before);
    });
}

/// A coordinator's leader whose metadata state may be behind may know fewer partitions than the stream has: those it
/// left out of the first claim's `Init` would count as added later and start at offset 0. It writes nothing until its
/// state is current; a state held is claimed all the same.
#[test]
fn a_coordinator_whose_metadata_may_be_behind_initialises_no_stream() {
    Sim::new(146).run(|rt| async move {
        let mut groups = with_group(&rt).await;
        let mut d = CoordDriver::new(&rt);
        d.behind = true;
        let before = groups[&G].raft_ref().last_index();
        assert_eq!(claimed(&mut d, &mut groups, 0).await.0, ErrorCode::COORDINATOR_NOT_AVAILABLE);
        assert_eq!(groups[&G].raft_ref().last_index(), before, "nothing written");
        (d.behind, d.two_partitions) = (false, true);
        assert_eq!(claimed(&mut d, &mut groups, 0).await, (ErrorCode::NONE, -1));
        d.behind = true;
        assert_eq!(claimed(&mut d, &mut groups, 1).await, (ErrorCode::NONE, -1), "held: as the others");
    });
}

// The dead-letter topic (`client/kafka/share_dlq.rs`): what the node's tasks write is only taken here, and the outcome
// handed back as they would.

use crate::client::{LetterJob, LetterOutcome};
use crate::share::ArchiveCause;

const DLQ_TOPIC: (&str, &str) = ("errors.deadletterqueue.topic.name", "dlq.open");
const DLQ_COPY: (&str, &str) = ("errors.deadletterqueue.copy.record.enable", "true");

/// Applies a change to the metadata state.
async fn change(groups: &mut Groups, change: crate::metadata::Change) {
    let r = groups.get_mut(&G).unwrap();
    r.propose_internal(crate::metadata::record(&change)).unwrap();
    for _ in 0..3 {
        r.process().await.unwrap();
    }
}

/// Creates topics, `(tenant, name, takes dead letters)`, and has the node know them beside `orders`.
async fn with_topics(d: &mut CoordDriver, groups: &mut Groups, topics: &[(&str, &str, bool)]) {
    for &(tenant, name, open) in topics {
        if tenant != DEFAULT_TENANT {
            change(groups, crate::metadata::Change::CreateTenant { name: tenant.into(), incarnated: true }).await;
        }
        let enable = ("errors.deadletterqueue.group.enable".to_string(), open.to_string());
        let create = crate::metadata::Change::CreateTopic {
            name: name.into(),
            tenant: tenant.into(),
            partitions: vec![vec![1], vec![1]],
            settings: Default::default(),
            segment_ms: 0,
            kafka_configs: BTreeMap::from([enable]),
        };
        change(groups, create).await;
    }
    let state = groups[&G].metadata();
    let mut streams = vec![StreamConfig { name: "orders".into(), resource_id: 7, partitions: vec![G] }];
    streams.extend(state.streams.values().map(|s| StreamConfig {
        name: s.name.clone(),
        resource_id: s.resource_id,
        partitions: s.partitions.iter().map(|p| p.0).collect(),
    }));
    assert_eq!(streams.len(), topics.len() + 1);
    let configured = [(7, "orders".to_string())];
    d.access = Box::leak(Box::new(crate::access::Access::build(&crate::AuthConfig::none(), &configured, state)));
    d.streams = Some(streams.leak());
}

/// [`holding`] three records in a group whose dead-letter topic is `dlq.open`, which exists and takes them.
async fn holding_with_dlq(rt: &SimRuntime, configs: &[(&str, &str)]) -> (CoordDriver, Groups, Arc<Outbox>, i64) {
    let (mut d, mut groups, conn, s) = holding(rt, 3, &[&[DLQ_TOPIC], configs].concat()).await;
    with_topics(&mut d, &mut groups, &[(DEFAULT_TENANT, "dlq.open", true)]).await;
    (d, groups, conn, s)
}

/// `m1` rejects offsets `first..=last`.
async fn reject(d: &mut CoordDriver, groups: &mut Groups, conn: &Arc<Outbox>, epoch: i32, first: i64, last: i64) {
    share_ack(d, groups, conn, 100 + epoch, ("m1", epoch, 0), &[(first, last, &[3])]).await;
}

/// The letters to write once the states changed are written, as the node's rounds go.
async fn letter_jobs(d: &mut CoordDriver, groups: &mut Groups) -> Vec<LetterJob> {
    serve(d, groups).await;
    d.rounds(groups).await;
    d.clients.take_letter_jobs()
}

/// Hands back what became of `job`, and writes the state it changes.
async fn letters_end(d: &mut CoordDriver, groups: &mut Groups, job: &LetterJob, outcome: LetterOutcome) {
    let view = d.view();
    d.clients.letters_written(job.write, &outcome, &view);
    serve(d, groups).await;
}

fn retry() -> LetterOutcome {
    LetterOutcome::Retry("no leader".into())
}

/// The state the coordinator holds offset `o` in, `None` if it names none.
async fn state_of(d: &mut CoordDriver, groups: &mut Groups, o: i64) -> Option<u8> {
    held(d, groups).await.batches.iter().find(|b| (b.first..=b.last).contains(&o)).map(|b| b.state)
}

#[test]
fn a_dlq_write_that_fails_is_retried_and_the_record_stays_archiving() {
    Sim::new(150).run(|rt| async move {
        let (mut d, mut groups, conn, s) = holding_with_dlq(&rt, &[]).await;
        reject(&mut d, &mut groups, &conn, 1, s, s + 2).await;
        let mut jobs = letter_jobs(&mut d, &mut groups).await;
        assert_eq!(jobs.len(), 1);
        let job = &jobs[0];
        assert_eq!((job.stream.as_str(), job.partition), ("dlq.open", 0));
        let a = job.letters.archives[0];
        assert_eq!((a.first, a.last, a.delivery_count, a.cause), (s, s + 2, 1, ArchiveCause::Rejected));
        // Kafka's backoff: 2, 4, 8 and 16 seconds between five tries. The records stay archiving, and nothing passes
        // them, whatever else happens.
        for wait in [2, 4, 8, 16] {
            letters_end(&mut d, &mut groups, &jobs[0], retry()).await;
            let from = d.now;
            for (at, tried) in
                [(Duration::from_secs(wait) - Duration::from_millis(1), 0), (Duration::from_secs(wait), 1)]
            {
                d.now = from + at;
                jobs = letter_jobs(&mut d, &mut groups).await;
                assert_eq!(jobs.len(), tried, "{at:?}");
                assert_eq!(state_of(&mut d, &mut groups, s).await, Some(share_batch_state::ARCHIVING));
                assert_eq!(held(&mut d, &mut groups).await.start_offset, s);
            }
        }
        letters_end(&mut d, &mut groups, &jobs[0], LetterOutcome::Written(s + 2)).await;
        assert_eq!(held(&mut d, &mut groups).await.start_offset, s + 3, "archived once written");
        assert!(letter_jobs(&mut d, &mut groups).await.is_empty(), "and written once");
    });
}

/// Kafka's "Failed to write to DLQ, proceeding to ARCHIVED regardless": a topic that takes nothing does not hold the
/// group back, whose record locks the archiving records use up.
#[test]
fn a_dlq_that_never_takes_the_records_does_not_wedge_the_group() {
    for refused in [false, true] {
        Sim::new(151).run(|rt| async move {
            let (mut d, mut groups, conn, s) = holding_with_dlq(&rt, &[]).await;
            reject(&mut d, &mut groups, &conn, 1, s, s + 2).await;
            let tries = if refused { 1 } else { 5 };
            for _ in 0..tries {
                d.now = d.now + Duration::from_secs(16);
                let [job] = &letter_jobs(&mut d, &mut groups).await[..] else { panic!() };
                assert_eq!(held(&mut d, &mut groups).await.start_offset, s);
                let outcome = if refused { LetterOutcome::Refused("too long".into()) } else { retry() };
                letters_end(&mut d, &mut groups, job, outcome).await;
            }
            assert_eq!(held(&mut d, &mut groups).await.start_offset, s + 3);
            d.now = d.now + Duration::from_secs(60);
            assert!(letter_jobs(&mut d, &mut groups).await.is_empty());
        });
    }
}

/// Before the state says archiving, a failover delivers the record again: a dead letter written by then would be of a
/// record that is still to be processed.
#[test]
fn no_dead_letter_is_written_before_the_state_that_says_so() {
    Sim::new(152).run(|rt| async move {
        let (mut d, mut groups, conn, s) = holding_with_dlq(&rt, &[]).await;
        reject(&mut d, &mut groups, &conn, 1, s, s + 2).await;
        d.rounds(&mut groups).await;
        let [write] = &d.clients.take_share_jobs()[..] else { panic!() };
        let write = write.clone();
        d.rounds(&mut groups).await;
        assert!(d.clients.take_letter_jobs().is_empty(), "the state is not written yet");
        let refused = ShareAnswer::Written(ErrorCode::MESSAGE_TOO_LARGE);
        let view = d.view();
        d.clients.share_answered(&write.key, write.generation, refused, &view, &groups).await.unwrap();
        d.now = d.now + Duration::from_millis(100);
        d.rounds(&mut groups).await;
        assert_eq!(loaded(&mut d, &mut groups).await.next_fetch_offset(), s, "delivered again");
        assert!(letter_jobs(&mut d, &mut groups).await.is_empty());
    });
}

/// A write that did not get through is made again, and what it gave up is written to the topic after that one, once.
#[test]
fn dead_letters_follow_the_write_made_again() {
    Sim::new(152).run(|rt| async move {
        let (mut d, mut groups, conn, s) = holding_with_dlq(&rt, &[]).await;
        reject(&mut d, &mut groups, &conn, 1, s, s + 1).await;
        d.rounds(&mut groups).await;
        let [write] = &d.clients.take_share_jobs()[..] else { panic!() };
        let lost = ShareAnswer::Written(ErrorCode::COORDINATOR_NOT_AVAILABLE);
        let view = d.view();
        d.clients.share_answered(&write.key, write.generation, lost, &view, &groups).await.unwrap();
        d.rounds(&mut groups).await;
        assert!(d.clients.take_letter_jobs().is_empty(), "the state is not written yet");
        assert_eq!(counted(&d).1, 0);
        let [job] = &letter_jobs(&mut d, &mut groups).await[..] else { panic!() };
        let named: Vec<i64> = job.letters.archives.iter().flat_map(|a| a.first..=a.last).collect();
        assert_eq!((named, counted(&d).1), (vec![s, s + 1], 2));
    });
}

#[test]
fn a_record_at_the_delivery_limit_goes_to_the_dlq_topic() {
    Sim::new(153).run(|rt| async move {
        let (mut d, mut groups, _conn, s) = holding_with_dlq(&rt, &[("share.delivery.count.limit", "2")]).await;
        d.now = d.now + Duration::from_secs(31);
        assert!(letter_jobs(&mut d, &mut groups).await.is_empty(), "it may be delivered once more");
        let now = d.now;
        assert_eq!(acquire(loaded(&mut d, &mut groups).await, now, "m2", s, s + 2), [(s, s + 2, 2)]);
        d.now = d.now + Duration::from_secs(31);
        d.rounds(&mut groups).await;
        let [job] = &letter_jobs(&mut d, &mut groups).await[..] else { panic!() };
        let a = job.letters.archives[0];
        assert_eq!((a.first, a.last, a.delivery_count, a.cause), (s, s + 2, 2, ArchiveCause::DeliveryLimit));
    });
}

/// A new leader finds the records archiving and goes on. What the old one had written to the topic and noted is not
/// written again; what it had written and could not note is, as in Kafka: at least once.
#[test]
fn a_new_leader_resumes_archiving_batches() {
    for (noted, name) in [(false, "not noted"), (true, "noted")] {
        Sim::new(154).run(move |rt| async move {
            let (mut d, mut groups, conn, s) = holding_with_dlq(&rt, &[]).await;
            reject(&mut d, &mut groups, &conn, 1, s, s + 2).await;
            let [job] = &letter_jobs(&mut d, &mut groups).await[..] else { panic!() };
            let (streams, access) = (d.streams, d.access);
            if noted {
                letters_end(&mut d, &mut groups, job, LetterOutcome::Written(s + 2)).await;
            }
            for resumed in [!noted, false] {
                new_term(&rt, &mut groups).await;
                d = CoordDriver::new(&rt);
                (d.streams, d.access) = (streams, access);
                loaded(&mut d, &mut groups).await;
                let jobs = letter_jobs(&mut d, &mut groups).await;
                assert_eq!(jobs.len(), usize::from(resumed), "{name}");
                for job in jobs {
                    let a = job.letters.archives[0];
                    assert_eq!((a.first, a.last, a.cause), (s, s + 2, ArchiveCause::Rejected));
                    letters_end(&mut d, &mut groups, &job, LetterOutcome::Written(s + 2)).await;
                }
                assert_eq!(held(&mut d, &mut groups).await.start_offset, s + 3);
            }
        });
    }
}

#[test]
fn a_group_without_a_topic_just_archives() {
    Sim::new(155).run(|rt| async move {
        let (mut d, mut groups, conn, s) = holding(&rt, 3, &[DLQ_COPY]).await;
        with_topics(&mut d, &mut groups, &[(DEFAULT_TENANT, "dlq.open", true)]).await;
        reject(&mut d, &mut groups, &conn, 1, s, s + 2).await;
        assert!(letter_jobs(&mut d, &mut groups).await.is_empty());
        assert_eq!(held(&mut d, &mut groups).await.start_offset, s + 3);
        // One whose topic is taken away while records are on their way: they are archived without.
        let (mut d, mut groups, conn, s) = holding_with_dlq(&rt.node("other"), &[]).await;
        reject(&mut d, &mut groups, &conn, 1, s, s + 2).await;
        serve(&mut d, &mut groups).await;
        set_group_configs(&mut groups, &[(DLQ_TOPIC.0, "")]).await;
        assert!(letter_jobs(&mut d, &mut groups).await.is_empty());
        serve(&mut d, &mut groups).await;
        assert_eq!(held(&mut d, &mut groups).await.start_offset, s + 3);
    });
}

/// The topic has to say it takes dead letters, have the prefix and be the group's tenant's: a principal who may
/// configure a group cannot have the cluster write anywhere else.
#[test]
fn letters_go_only_to_a_topic_of_the_tenant_that_takes_them() {
    let topics = [
        (DEFAULT_TENANT, "dlq.open", true),
        (DEFAULT_TENANT, "dlq.closed", false),
        (DEFAULT_TENANT, "other", true),
        ("acme", "dlq.acme", true),
    ];
    for (name, taken) in [
        ("dlq.open", true),
        ("dlq.closed", false),
        ("other", false),
        ("dlq.acme", false),
        ("dlq.missing", false),
        ("orders", false),
    ] {
        Sim::new(156).run(move |rt| async move {
            let (mut d, mut groups, conn, s) = holding(&rt, 3, &[(DLQ_TOPIC.0, name), DLQ_COPY]).await;
            with_topics(&mut d, &mut groups, &topics).await;
            reject(&mut d, &mut groups, &conn, 1, s, s + 2).await;
            let jobs = letter_jobs(&mut d, &mut groups).await;
            assert_eq!(
                jobs.iter().map(|j| j.stream.as_str()).collect::<Vec<_>>(),
                if taken { vec![name] } else { vec![] }
            );
            if let [job] = &jobs[..] {
                let id = d.streams.unwrap().iter().find(|s| s.name == name).unwrap().resource_id;
                assert_eq!(job.resource_id, id, "the very topic that was checked");
            } else {
                serve(&mut d, &mut groups).await;
                assert_eq!(held(&mut d, &mut groups).await.start_offset, s + 3, "{name}: archived without");
            }
        });
    }
}

/// A node whose metadata state may be behind does not give records up for a topic it does not know, or knows closed.
#[test]
fn a_node_behind_tries_again_for_a_topic_it_does_not_know() {
    Sim::new(157).run(|rt| async move {
        let (mut d, mut groups, conn, s) = holding(&rt, 3, &[DLQ_TOPIC]).await;
        reject(&mut d, &mut groups, &conn, 1, s, s + 2).await;
        d.behind = true;
        assert!(letter_jobs(&mut d, &mut groups).await.is_empty());
        assert_eq!(state_of(&mut d, &mut groups, s).await, Some(share_batch_state::ARCHIVING));
        d.behind = false;
        with_topics(&mut d, &mut groups, &[(DEFAULT_TENANT, "dlq.open", true)]).await;
        d.now = d.now + Duration::from_secs(2);
        assert_eq!(letter_jobs(&mut d, &mut groups).await.len(), 1);
    });
}

#[test]
fn copy_record_enable_copies_key_and_value() {
    for copy in [false, true] {
        Sim::new(158).run(move |rt| async move {
            let configs: &[(&str, &str)] = if copy { &[DLQ_COPY] } else { &[] };
            let (mut d, mut groups, conn, s) = holding_with_dlq(&rt, configs).await;
            reject(&mut d, &mut groups, &conn, 1, s, s + 2).await;
            serve(&mut d, &mut groups).await;
            // What is deleted meanwhile is not copied, though the log still holds it.
            delete_up_to(&mut d, &mut groups, s + 1).await;
            let [job] = &letter_jobs(&mut d, &mut groups).await[..] else { panic!() };
            let (batch, through) = job.letters.batch().unwrap();
            assert_eq!(through, s + 2);
            let records = Batch::parse(&batch).unwrap().0.records().unwrap();
            let values: Vec<_> = records.iter().map(|r| r.value.clone()).collect();
            let want =
                [None, Some("v1"), Some("v2")].map(|v| v.filter(|_| copy).map(|v| Bytes::from_static(v.as_bytes())));
            assert_eq!(values, want);
        });
    }
}

/// Nothing of it is written while cluster version 0.4 is in force: no share partition is held then.
#[test]
fn no_dead_letter_is_written_below_cluster_version_0_5() {
    Sim::new(159).run(|rt| async move {
        let mut groups = coordinator_at(&rt, crate::version::KAFKA_SINCE - 1).await;
        put_share_group(&mut groups, &["m1"]).await;
        set_group_configs(&mut groups, &[DLQ_TOPIC]).await;
        let mut d = CoordDriver::new(&rt);
        let before = groups[&G].raft_ref().last_index();
        let view = d.view();
        assert!(matches!(d.clients.shares.partition(&key(), &view, &groups), Ok(None)));
        assert!(letter_jobs(&mut d, &mut groups).await.is_empty());
        assert!(!d.clients.shares.is_loaded(&key()));
        assert_eq!(groups[&G].raft_ref().last_index(), before);
    });
}

#[test]
fn what_a_produce_to_a_dlq_topic_ends_with() {
    use lotse_client::ClientError;
    let of = |r| crate::client::outcome_of(r, 5);
    let broker = |code| Err(ClientError::Broker { code, message: None });
    assert_eq!(of(Ok(0)), LetterOutcome::Written(5));
    // It is in the log, if on too few voters: written again it would be there twice.
    assert_eq!(of(broker(ErrorCode::NOT_ENOUGH_REPLICAS_AFTER_APPEND)), LetterOutcome::Written(5));
    for again in [
        broker(ErrorCode::NOT_LEADER),
        broker(ErrorCode::REQUEST_TIMED_OUT),
        Err(ClientError::Unknown(String::new())),
        Err(ClientError::GaveUp(Duration::ZERO, String::new())),
        Err(ClientError::UnknownStream("dlq.open".into(), 0)),
    ] {
        assert!(matches!(of(again), LetterOutcome::Retry(_)));
    }
    // Kafka tries none of these again, though some of them pass.
    for never in [
        ErrorCode::STORAGE_FULL,
        ErrorCode::NOT_ENOUGH_REPLICAS,
        ErrorCode::PRODUCER_LIMIT,
        ErrorCode::QUOTA_EXCEEDED,
        ErrorCode::UNAUTHORIZED,
    ] {
        assert!(matches!(of(broker(never)), LetterOutcome::Refused(_)), "{never}");
    }
    assert!(matches!(of(broker(ErrorCode::MESSAGE_TOO_LARGE)), LetterOutcome::RefusedBatch(5, _)));
}

/// Every other record of 200 rejected, each a run of its own, and a topic without a leader: every write takes the
/// client's five seconds. All are tried together, so the group is held back about a minute, not 100 times that.
#[test]
fn scattered_rejects_do_not_wait_for_each_other_s_tries() {
    Sim::new(160).run(|rt| async move {
        let (mut d, mut groups, conn, s) = holding(&rt, 200, &[DLQ_TOPIC, DLQ_COPY]).await;
        with_topics(&mut d, &mut groups, &[(DEFAULT_TENANT, "dlq.open", true)]).await;
        let types: Vec<i8> = (0..200).map(|i| if i % 2 == 0 { 3 } else { 1 }).collect();
        share_ack(&mut d, &mut groups, &conn, 2, ("m1", 1, 0), &[(s, s + 199, &types)]).await;
        let (began, mut writes) = (d.now, 0);
        while held(&mut d, &mut groups).await.start_offset == s {
            assert!(d.now - began < Duration::from_secs(70), "still held back after {writes} writes");
            for job in letter_jobs(&mut d, &mut groups).await {
                assert_eq!(job.letters.archives.len(), 100, "all in one write");
                writes += 1;
                d.now = d.now + Duration::from_secs(5);
                letters_end(&mut d, &mut groups, &job, retry()).await;
            }
            d.now = d.now + Duration::from_millis(500);
        }
        assert_eq!((writes, held(&mut d, &mut groups).await.start_offset), (5, s + 200));
    });
}

/// A record rejected while its neighbour waits for its next try has all its own tries before it.
#[test]
fn a_record_rejected_beside_one_in_backoff_gets_its_own_tries() {
    Sim::new(161).run(|rt| async move {
        let (mut d, mut groups, conn, s) = holding_with_dlq(&rt, &[]).await;
        reject(&mut d, &mut groups, &conn, 1, s, s).await;
        for wait in [2, 4, 8, 0] {
            let [job] = &letter_jobs(&mut d, &mut groups).await[..] else { panic!() };
            letters_end(&mut d, &mut groups, job, retry()).await;
            d.now = d.now + Duration::from_secs(wait);
        }
        // Four tries behind it, and 16 s to wait: the neighbour goes out at once, alone.
        reject(&mut d, &mut groups, &conn, 2, s + 1, s + 1).await;
        let [job] = &letter_jobs(&mut d, &mut groups).await[..] else { panic!() };
        assert_eq!((job.letters.archives.len(), job.letters.first()), (1, s + 1));
        letters_end(&mut d, &mut groups, job, retry()).await;
        d.now = d.now + Duration::from_secs(16);
        let [job] = &letter_jobs(&mut d, &mut groups).await[..] else { panic!() };
        assert_eq!(job.letters.archives.len(), 2);
        letters_end(&mut d, &mut groups, job, retry()).await;
        assert_eq!(held(&mut d, &mut groups).await.start_offset, s + 1, "the first is given up");
        assert_eq!(state_of(&mut d, &mut groups, s + 1).await, Some(share_batch_state::ARCHIVING), "the second is not");
        d.now = d.now + Duration::from_secs(4);
        let [job] = &letter_jobs(&mut d, &mut groups).await[..] else { panic!() };
        letters_end(&mut d, &mut groups, job, LetterOutcome::Written(s + 1)).await;
        assert_eq!(held(&mut d, &mut groups).await.start_offset, s + 2);
    });
}

/// Waiting for the node's own metadata is no try, and does not go on for ever.
#[test]
fn a_node_that_stays_behind_uses_up_no_try_for_a_while() {
    Sim::new(162).run(|rt| async move {
        let (mut d, mut groups, conn, s) = holding(&rt, 3, &[DLQ_TOPIC]).await;
        reject(&mut d, &mut groups, &conn, 1, s, s + 2).await;
        d.behind = true;
        let began = d.now;
        while held(&mut d, &mut groups).await.start_offset == s {
            assert!(d.now - began < Duration::from_secs(120), "it waits for ever");
            assert!(letter_jobs(&mut d, &mut groups).await.is_empty());
            serve(&mut d, &mut groups).await;
            d.now = d.now + Duration::from_secs(1);
        }
        let took = d.now - began;
        assert!(took > Duration::from_secs(55) && took < Duration::from_secs(75), "{took:?}");
    });
}

/// A connection's requests are served one after another, as Kafka's broker does: the answer to a fetch whose turn it is
/// not would lie here while the locks of what it acquired run.
#[test]
fn a_share_fetch_acquires_nothing_while_its_answer_could_not_go_out() {
    for paused in [false, true] {
        Sim::new(170).run(move |rt| async move {
            let mut groups = with_group(&rt).await;
            let mut d = CoordDriver::new(&rt);
            loaded(&mut d, &mut groups).await;
            let s = put(&mut groups, data(2)).await;
            let conn = kafka_outbox();
            if paused {
                // Another answer on this connection went over the rate after this fetch had come.
                conn.pause(crate::throttle::Dir::Out, d.now, 40_000);
            } else {
                // An earlier request of the connection still waits for its answer.
                assert!(conn.kafka_reserve(1));
            }
            // It would be answered at once: there is a byte.
            share_fetch_with(&mut d, &mut groups, &conn, 2, ("m1", 0, 100_000), |r| r.min_bytes = 1).await;
            // Longer than a lock lasts.
            d.now = d.now + Duration::from_secs(39);
            d.rounds(&mut groups).await;
            assert!(share_answer(&conn).is_none());
            assert!(!d.clients.share_fetches_deferred(), "and the node does not spin for it");
            assert!(loaded(&mut d, &mut groups).await.holders().is_empty(), "others may have the records");
            if paused {
                d.now = d.now + Duration::from_secs(1);
            } else {
                conn.kafka_fulfil(1, crate::client::kafka::Reply::Silent);
            }
            d.rounds(&mut groups).await;
            let r = share_answer(&conn).expect("its turn");
            assert_eq!(acquired(&r), [(s, s + 1, 1)]);
            let mut p = loaded(&mut d, &mut groups).await.clone();
            let now_ms = crate::throttle::millis(d.now);
            assert!(
                p.tick(now_ms + 29_999).is_empty() && !p.tick(now_ms + 30_000).is_empty(),
                "the whole lock is left"
            );
        });
    }
}

/// What is counted of `g` on partition 0 of stream 7: in flight, given up, dead letters written and failed.
fn counted(d: &CoordDriver) -> (u64, u64, u64, u64) {
    let all: Vec<_> = d.clients.shares.observe().collect();
    let [(k, in_flight, c)] = &all[..] else { panic!("{all:?}") };
    assert_eq!(**k, key());
    (*in_flight, c.archived, c.letters, c.letters_failed)
}

#[test]
fn records_given_up_are_counted_once_that_is_written() {
    Sim::new(171).run(|rt| async move {
        let (mut d, mut groups, conn, s) = holding(&rt, 6, &[("share.delivery.count.limit", "2")]).await;
        assert_eq!(counted(&d), (6, 0, 0, 0), "from the start offset to the end offset");
        // Accepted, a gap, given back once, rejected.
        let acks: [Ack<'_>; 4] = [(s, s, &[1]), (s + 1, s + 1, &[0]), (s + 2, s + 3, &[2]), (s + 4, s + 5, &[3])];
        share_ack(&mut d, &mut groups, &conn, 2, ("m1", 1, 0), &acks).await;
        assert_eq!(counted(&d).1, 0, "not written yet");
        serve(&mut d, &mut groups).await;
        d.rounds(&mut groups).await;
        assert_eq!(ack_answer(&conn), Some((0, vec![0])));
        assert_eq!(counted(&d), (4, 2, 0, 0), "the two rejected");
        // Delivered a second time and given back again: that was the last delivery.
        share_fetch(&mut d, &mut groups, &conn, 3, ("m1", 2, 0)).await;
        assert_eq!(acquired(&share_answer(&conn).unwrap()), [(s + 2, s + 3, 2)]);
        share_ack(&mut d, &mut groups, &conn, 4, ("m1", 3, 0), &[(s + 2, s + 2, &[2])]).await;
        serve(&mut d, &mut groups).await;
        assert_eq!(counted(&d).1, 3);
        // The other one's lock runs out.
        d.now = d.now + Duration::from_secs(30);
        d.rounds(&mut groups).await;
        serve(&mut d, &mut groups).await;
        assert_eq!(counted(&d).1, 4);
        // Dropped from memory, the counts stay.
        new_term(&rt, &mut groups).await;
        d.rounds(&mut groups).await;
        assert!(!d.clients.shares.is_loaded(&key()));
        assert_eq!(counted(&d), (0, 4, 0, 0));
    });
}

#[test]
fn a_rejection_that_was_not_written_is_not_counted() {
    Sim::new(172).run(|rt| async move {
        let (mut d, mut groups, conn, s) = holding(&rt, 2, &[]).await;
        reject(&mut d, &mut groups, &conn, 1, s, s + 1).await;
        d.rounds(&mut groups).await;
        let [write] = &d.clients.take_share_jobs()[..] else { panic!() };
        let lost = ShareAnswer::Written(ErrorCode::MESSAGE_TOO_LARGE);
        let view = d.view();
        d.clients.share_answered(&write.key, write.generation, lost, &view, &groups).await.unwrap();
        d.now = d.now + Duration::from_millis(100);
        d.rounds(&mut groups).await;
        loaded(&mut d, &mut groups).await;
        assert_eq!(counted(&d).1, 0, "the records come again");
    });
}

#[test]
fn dead_letters_are_counted_by_what_became_of_them() {
    Sim::new(173).run(|rt| async move {
        let (mut d, mut groups, conn, s) = holding_with_dlq(&rt, &[]).await;
        reject(&mut d, &mut groups, &conn, 1, s, s).await;
        let [job] = &letter_jobs(&mut d, &mut groups).await[..] else { panic!() };
        assert_eq!(counted(&d), (3, 1, 0, 0), "given up, its letter on the way");
        letters_end(&mut d, &mut groups, job, LetterOutcome::Written(s)).await;
        assert_eq!(counted(&d), (2, 1, 1, 0));
        reject(&mut d, &mut groups, &conn, 2, s + 1, s + 2).await;
        let [job] = &letter_jobs(&mut d, &mut groups).await[..] else { panic!() };
        letters_end(&mut d, &mut groups, job, LetterOutcome::Refused("closed".into())).await;
        assert_eq!(counted(&d), (0, 3, 1, 2), "archived without a copy");
    });
}

#[test]
fn a_change_of_a_group_that_was_not_written_is_not_audited() {
    Sim::new(174).run(|rt| async move {
        let mut groups = with_group(&rt).await;
        put_share_group(&mut groups, &[]).await;
        let mut d = CoordDriver::new(&rt);
        d.clients.audit_sink.set_active(true);
        let changes = |d: &CoordDriver| d.clients.audit_sink.take(0).len();
        assert_eq!(alter_to(&mut d, &mut groups, 20).await, 0);
        assert_eq!(changes(&d), 1);
        // The next one is proposed and does not commit before its time is over.
        let conn = kafka_outbox();
        assert!(conn.kafka_reserve(1));
        let r = lotse_kafka::messages::DeleteGroupsRequest { groups_names: vec!["g".into()], ..Default::default() };
        let header =
            lotse_kafka::frame::RequestHeader { api_key: 42, api_version: 2, correlation_id: 1, client_id: None };
        let request = lotse_kafka::frame::KafkaRequest::DeleteGroups(r);
        let call = crate::kafka::KafkaCall { header, request, listener: listener() };
        let view = d.view();
        let req = ClientRequest::kafka(conn.clone(), call, Principal::Anonymous, 0);
        d.clients.handle(req, &view, &mut groups).await.unwrap();
        assert_eq!(d.clients.writes.len(), 1, "on its way");
        d.now = d.now + Duration::from_secs(60);
        let view = d.view();
        d.clients.coordinate(&view, &mut groups);
        assert!(d.clients.writes.is_empty());
        assert!(!conn.queue.lock().unwrap().is_empty(), "answered");
        assert_eq!(changes(&d), 0);
    });
}

/// Stream 7 with this many partitions, all of group `G`.
fn wide(d: &mut CoordDriver, partitions: usize) {
    let orders = StreamConfig { name: "orders".into(), resource_id: 7, partitions: vec![G; partitions] };
    d.streams = Some(vec![orders].leak());
}

/// `who`'s `DescribeMetrics` answer and the length of its frame.
fn described(d: &CoordDriver, groups: &Groups, who: &Principal) -> (lotse_proto::DescribeMetricsResponse, usize) {
    let conn = Outbox::default();
    d.clients.describe_metrics(&conn, 1, &d.view(), groups, who);
    let len = conn.queue.lock().unwrap()[0].len();
    match drain(&conn, ApiKey::DESCRIBE_METRICS).0.remove(0) {
        Response::DescribeMetrics(r) => (*r, len),
        other => panic!("{other:?}"),
    }
}

/// Group ids are the clients' to choose, 32,767 bytes at most: however many partitions such groups are on, every node
/// and user gets an answer, and other groups stay in it.
#[test]
fn long_share_group_ids_do_not_keep_a_node_s_metrics_from_anyone() {
    Sim::new(175).run(|rt| async move {
        let mut groups = with_group(&rt).await;
        let mut d = CoordDriver::new(&rt);
        wide(&mut d, 600);
        let one = crate::client::kafka::share::ShareCounts { archived: 1, ..Default::default() };
        for p in 0..600 {
            d.clients.shares.count(&(DEFAULT_TENANT.into(), "g".repeat(32_767), 7, p), one);
        }
        d.clients.shares.count(&(DEFAULT_TENANT.into(), "short".into(), 7, 599), one);
        let (r, len) = described(&d, &groups, &Principal::Anonymous);
        assert!(len < 3 << 20, "well under a frame of {}: {len}", lotse_rt::MAX_FRAME);
        assert_eq!(r.shares.len() as u64 + r.shares_left_out, 601);
        assert!(r.shares.len() > 10 && r.shares.iter().any(|s| s.group_id == "short"), "{}", r.shares.len());
        // A node reads sizes and terms, and gets them.
        let (r, len) = described(&d, &groups, &Principal::Node(2));
        assert_eq!((r.shares.len(), r.shares_left_out, r.partitions.len()), (0, 0, groups.len()));
        assert!(len < 10_000, "{len}");
        // The operator's page has the same bound.
        let obs = d.clients.observe(&d.view(), &groups);
        let bytes: usize = obs.metrics.shares.iter().map(|s| s.group_id.len()).sum();
        assert!(bytes <= 1 << 20 && obs.metrics.shares_left_out > 500, "{bytes}");
        // What is kept is bounded with the next round, which knows which of them the coordinator has.
        d.rounds(&mut groups).await;
        assert!(d.clients.shares.observe().count() < 200);
    });
}

#[test]
fn a_node_s_metrics_list_a_bounded_number_of_share_groups() {
    Sim::new(176).run(|rt| async move {
        let groups = with_group(&rt).await;
        let mut d = CoordDriver::new(&rt);
        wide(&mut d, 10_005);
        let one = crate::client::kafka::share::ShareCounts { archived: 1, ..Default::default() };
        for p in 0..10_005 {
            d.clients.shares.count(&(DEFAULT_TENANT.into(), "g".into(), 7, p), one);
        }
        let (r, _) = described(&d, &groups, &Principal::Anonymous);
        assert_eq!((r.shares.len(), r.shares_left_out), (10_000, 5));
    });
}

/// At the bound the counts of a deleted group go, not those of one the coordinator still has.
#[test]
fn counts_of_a_deleted_group_make_room_for_the_others() {
    Sim::new(177).run(|rt| async move {
        let mut groups = with_group(&rt).await;
        let mut d = CoordDriver::new(&rt);
        wide(&mut d, 10_001);
        let one = crate::client::kafka::share::ShareCounts { archived: 1, ..Default::default() };
        // `g` is there and changed first; `gone` is not.
        d.clients.shares.count(&key(), one);
        for p in 0..10_000 {
            d.clients.shares.count(&(DEFAULT_TENANT.into(), "gone".into(), 7, p), one);
        }
        d.rounds(&mut groups).await;
        let left: Vec<_> = d.clients.shares.observe().map(|(k, ..)| k.clone()).collect();
        assert_eq!(left, [key()]);
    });
}

/// A write that commits more slowly than the coordinator waits (5 s) leaves its partition free while its record is still
/// in the log, so the next leader's claim is made from a state without it. The claim must not take it back: the old
/// leader may ask for the write again, find it applied and tell a member that its accept was taken.
#[test]
fn a_claim_keeps_what_applied_after_it_was_asked_for() {
    Sim::new(178).run(|rt| async move {
        let mut groups = with_group(&rt).await;
        let mut d = CoordDriver::new(&rt);
        assert!(matches!(
            d.ask(&mut groups, Some(share_read_at(4))).await,
            Some(Response::ReadShareState(r)) if r.error == ErrorCode::NONE
        ));
        assert_eq!(share_write_code(&mut d, &mut groups, share_write(4, 0, 9)).await, ErrorCode::NONE);
        let Request::WriteShareState(w) = share_write(4, 0, 12) else { unreachable!() };
        let slow = Arc::new(Outbox::default());
        d.clients.write_share_state(slow.clone(), 1, w, &d.view(), &mut groups);
        d.now = d.now + Duration::from_secs(5);
        let view = d.view();
        d.clients.after_round(&view, &mut groups).await.unwrap();
        match &drain(&slow, ApiKey::WRITE_SHARE_STATE).0[..] {
            [Response::Outcome(o)] => assert_eq!(o.error, ErrorCode::REQUEST_TIMED_OUT),
            other => panic!("{other:?}"),
        }
        assert!(d.clients.busy.is_empty(), "the partition is free, the write still in the log");
        let before = groups[&G].coordinator().shares().get("g", 7, 0).unwrap().settled.start_offset;
        assert_eq!(before, 9, "and not applied");

        let Some(Response::ReadShareState(r)) = d.ask(&mut groups, Some(share_read_at(5))).await else { panic!() };
        assert_eq!((r.error, r.leader_epoch, r.start_offset, r.batches.len()), (ErrorCode::NONE, 5, 12, 2), "{r:?}");
        let state = held(&mut d, &mut groups).await;
        assert_eq!((state.leader_epoch, state.start_offset, state.write), (5, 12, 12), "{state:?}");
        // The old leader is fenced from here on, and the new one goes on from the number held.
        assert_eq!(share_write_code(&mut d, &mut groups, share_write(4, 0, 13)).await, ErrorCode::FENCED_STATE_EPOCH);
        assert_eq!(share_write_code(&mut d, &mut groups, share_write(5, 0, 13)).await, ErrorCode::NONE);

        // Altered offsets on their way are kept the same.
        let alter = crate::share::record::ShareRecord::Alter { group: "g".into(), starts: vec![(7, 0, 3)] };
        let alter = crate::share::record::share_batch(&alter).unwrap();
        groups.get_mut(&G).unwrap().propose_internal(alter).unwrap();
        let Some(Response::ReadShareState(r)) = d.ask(&mut groups, Some(share_read_at(6))).await else { panic!() };
        assert_eq!((r.error, r.leader_epoch, r.state_epoch, r.start_offset), (ErrorCode::NONE, 6, 1, 3), "{r:?}");

        // Altered after the claim, but before its answer: the state held is not the claimer's.
        let Request::ReadShareState(claim) = share_read_at(7) else { unreachable!() };
        let claims = Arc::new(Outbox::default());
        d.clients.read_share_state(claims.clone(), 1, &claim, &d.view(), &mut groups);
        let alter = crate::share::record::ShareRecord::Alter { group: "g".into(), starts: vec![(7, 0, 4)] };
        let alter = crate::share::record::share_batch(&alter).unwrap();
        groups.get_mut(&G).unwrap().propose_internal(alter).unwrap();
        d.rounds(&mut groups).await;
        match &drain(&claims, ApiKey::READ_SHARE_STATE).0[..] {
            [Response::ReadShareState(r)] => assert_eq!(r.error, ErrorCode::FENCED_STATE_EPOCH),
            other => panic!("{other:?}"),
        }
    });
}

/// A claim whose state was deleted while it was on its way brings nothing back, and its leader loads again.
#[test]
fn a_claim_of_a_state_deleted_meanwhile_is_fenced() {
    Sim::new(179).run(|rt| async move {
        let mut groups = with_group(&rt).await;
        let mut d = CoordDriver::new(&rt);
        assert_eq!(share_write_code(&mut d, &mut groups, share_write(4, 0, 9)).await, ErrorCode::NONE);
        let gone = crate::share::record::ShareRecord::Delete { group: "g".into(), resource: Some(7) };
        let gone = crate::share::record::share_batch(&gone).unwrap();
        groups.get_mut(&G).unwrap().propose_internal(gone).unwrap();
        let Some(Response::ReadShareState(r)) = d.ask(&mut groups, Some(share_read_at(5))).await else { panic!() };
        assert_eq!((r.error, r.found), (ErrorCode::FENCED_STATE_EPOCH, false));
        assert!(!held(&mut d, &mut groups).await.found);
    });
}

/// A native member's `GroupHeartbeat` that joins group `g`.
fn native_joins() -> Request {
    Request::GroupHeartbeat(lotse_proto::GroupHeartbeatRequest {
        group_id: "g".into(),
        tenant: DEFAULT_TENANT.into(),
        member_id: String::new(),
        member_epoch: 0,
        rebalance_timeout_ms: 10_000,
        subscribed: Some(vec![7]),
        owned: None,
        instance_id: None,
        subscribed_pattern: None,
    })
}

async fn native_join_code(d: &mut CoordDriver, groups: &mut Groups) -> ErrorCode {
    match d.ask(groups, Some(native_joins())).await {
        Some(Response::GroupHeartbeat(h)) => h.error,
        other => panic!("{other:?}"),
    }
}

/// The id of an empty share group is another kind's only once its share states are gone.
#[test]
fn a_share_group_with_states_keeps_its_id() {
    Sim::new(180).run(|rt| async move {
        let mut groups = with_group(&rt).await;
        let mut d = CoordDriver::new(&rt);
        assert_eq!(share_write_code(&mut d, &mut groups, share_write(3, 0, 10)).await, ErrorCode::NONE);
        put_share_group(&mut groups, &[]).await;
        let at = groups[&G].raft_ref().last_index();
        assert_eq!(native_join_code(&mut d, &mut groups).await, ErrorCode::INCONSISTENT_GROUP_PROTOCOL);
        assert_eq!(groups[&G].raft_ref().last_index(), at, "nothing written");
        assert_eq!(held(&mut d, &mut groups).await.start_offset, 10);
        assert_eq!(delete_orders(&mut d, &mut groups).await, 0);
        assert_eq!(native_join_code(&mut d, &mut groups).await, ErrorCode::NONE, "nothing is lost with it now");
    });
}

/// A join computed before the id came to hold share states does nothing when it applies, and is not answered as done.
#[test]
fn a_join_overtaken_by_altered_share_offsets_changes_nothing() {
    Sim::new(181).run(|rt| async move {
        let mut groups = coordinator_at(&rt, crate::version::KAFKA_SINCE).await;
        let mut d = CoordDriver::new(&rt);
        let alter = crate::share::record::ShareRecord::Alter { group: "g".into(), starts: vec![(7, 0, 3)] };
        let alter = crate::share::record::share_batch(&alter).unwrap();
        groups.get_mut(&G).unwrap().propose_internal(alter).unwrap();
        assert_eq!(native_join_code(&mut d, &mut groups).await, ErrorCode::CONCURRENT_GROUP_CHANGE, "asked again");
        let state = groups[&G].coordinator();
        assert!(state.groups().groups["g"].is_empty_share(), "{:?}", state.groups());
        assert_eq!(state.shares().get("g", 7, 0).unwrap().settled.start_offset, 3);
        assert_eq!(native_join_code(&mut d, &mut groups).await, ErrorCode::INCONSISTENT_GROUP_PROTOCOL);
    });
}

/// The other way round: offsets altered for an id that another kind of group took meanwhile.
#[test]
fn altered_share_offsets_overtaken_by_a_join_change_nothing() {
    Sim::new(182).run(|rt| async move {
        let mut groups = coordinator_at(&rt, crate::version::KAFKA_SINCE).await;
        let mut d = CoordDriver::new(&rt);
        let mut g = GroupMeta { epoch: 1, ..Default::default() };
        g.members.insert("n1".into(), MemberMeta { epoch: 1, ..Default::default() });
        let join = crate::groups::group_change_record("g", None, &g, true).unwrap();
        groups.get_mut(&G).unwrap().propose_internal(join).unwrap();
        assert_eq!(alter_to(&mut d, &mut groups, 20).await, 14, "asked again by Kafka's clients");
        let state = groups[&G].coordinator();
        assert_eq!(state.groups().groups["g"], g, "the members keep their group");
        assert!(state.shares().is_empty());
        assert_eq!(alter_to(&mut d, &mut groups, 20).await, 69, "no share group");
    });
}

/// A share member's join that another kind of group overtook, whose member even has the same id: not answered as done.
#[test]
fn a_share_join_overtaken_by_another_kind_s_changes_nothing() {
    use lotse_kafka::messages::{ShareGroupHeartbeatRequest, ShareGroupHeartbeatResponse};
    use lotse_kafka::wire::Decode;
    Sim::new(184).run(|rt| async move {
        let mut groups = coordinator_at(&rt, crate::version::KAFKA_SINCE).await;
        let mut d = CoordDriver::new(&rt);
        let mut g = GroupMeta { epoch: 1, kind: GroupKind::Kafka, ..Default::default() };
        g.members.insert("m1".into(), MemberMeta { epoch: 1, ..Default::default() });
        let join = crate::groups::group_change_record("g", None, &g, true).unwrap();
        groups.get_mut(&G).unwrap().propose_internal(join).unwrap();
        for expected in [14, 69] {
            let r = ShareGroupHeartbeatRequest {
                group_id: "g".into(),
                member_id: "m1".into(),
                member_epoch: 0,
                subscribed_topic_names: Some(vec!["orders".into()]),
                ..Default::default()
            };
            let request = lotse_kafka::frame::KafkaRequest::ShareGroupHeartbeat(r);
            let mut body = kafka_request_at(&mut d, &mut groups, (76, 1), request).await;
            let r = ShareGroupHeartbeatResponse::decode(&mut body, 1).unwrap();
            assert_eq!(r.error_code, expected, "{r:?}");
            assert_eq!(groups[&G].coordinator().groups().groups["g"], g, "the member keeps its group");
        }
    });
}

/// A simple consumer's commit (no member, generation -1) for an id that a share group took before the commit applied:
/// refused as one after it, and nothing stays under the share group's key.
#[test]
fn a_commit_overtaken_by_a_share_group_is_refused_and_leaves_no_offset() {
    use lotse_kafka::messages::*;
    use lotse_kafka::wire::Decode;
    async fn commit(d: &mut CoordDriver, groups: &mut Groups) -> i16 {
        let partition =
            offset_commit_request::OffsetCommitRequestPartition { committed_offset: 5, ..Default::default() };
        let topic = offset_commit_request::OffsetCommitRequestTopic {
            name: "orders".into(),
            partitions: vec![partition],
            ..Default::default()
        };
        let r = OffsetCommitRequest {
            group_id: "g".into(),
            generation_id_or_member_epoch: -1,
            topics: vec![topic],
            ..Default::default()
        };
        let request = lotse_kafka::frame::KafkaRequest::OffsetCommit(r);
        let mut body = kafka_request_at(d, groups, (8, 8), request).await;
        OffsetCommitResponse::decode(&mut body, 8).unwrap().topics[0].partitions[0].error_code
    }
    Sim::new(183).run(|rt| async move {
        let mut groups = coordinator_at(&rt, crate::version::KAFKA_SINCE).await;
        let mut d = CoordDriver::new(&rt);
        let share = GroupMeta { epoch: 1, kind: GroupKind::Share, ..Default::default() };
        let join = crate::groups::group_change_record("g", None, &share, true).unwrap();
        groups.get_mut(&G).unwrap().propose_internal(join).unwrap();
        assert_eq!(commit(&mut d, &mut groups).await, 69);
        assert!(groups[&G].coordinator().groups().offsets.is_empty());
        assert_eq!(commit(&mut d, &mut groups).await, 69, "as one that comes after");
    });
}
