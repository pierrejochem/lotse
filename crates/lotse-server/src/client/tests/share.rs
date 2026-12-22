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
            d.clients.share_answered(&job.key, job.generation, answer, &view, groups);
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
    // A group without members or offsets is no longer kept.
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
        d.clients.share_answered(&jobs[0].key, jobs[0].generation, answer, &view, &groups);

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
fn a_partition_without_state_starts_at_the_end_and_writes_that_start() {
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
fn a_partition_without_state_starts_at_the_log_start_with_earliest() {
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
        let p = loaded(&mut d, &mut groups).await;
        assert_eq!(p.next_fetch_offset(), s, "m1's records are available again");
        assert!(p.holders().is_empty());
        assert_eq!(serve(&mut d, &mut groups).await, 1, "written in the background");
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
        assert_eq!(loaded(&mut d, &mut groups).await.next_fetch_offset(), s);
        assert_eq!(serve(&mut d, &mut groups).await, 1);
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
        d.rounds(&mut groups).await;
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
        d.clients.share_answered(&stale.key, stale.generation, ShareAnswer::Written(ErrorCode::NONE), &view, &groups);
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
        d.clients.share_answered(&jobs[0].key, jobs[0].generation, answer, &view, &groups);
        let acks = d.clients.shares.take_acks();
        assert_eq!(acks.iter().map(|a| a.0).collect::<Vec<_>>(), vec![first]);
        // The next write carries the whole state: both offsets.
        let jobs = d.clients.take_share_jobs();
        let [ShareJob { request: ShareRequest::Write(w), .. }] = &jobs[..] else { panic!("{jobs:?}") };
        assert_eq!(w.start_offset, s + 2, "{w:?}");
        let answer = answer_of(&mut d, &mut groups, &jobs[0]).await;
        d.clients.share_answered(&jobs[0].key, jobs[0].generation, answer, &view, &groups);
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

#[test]
fn a_failed_write_answers_a_retriable_code_and_the_state_is_loaded_again() {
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
        // The coordinator is not reached: the write is lost.
        let [job] = &d.clients.take_share_jobs()[..] else { panic!() };
        let lost = ShareAnswer::Written(ErrorCode::COORDINATOR_NOT_AVAILABLE);
        d.clients.share_answered(&job.key, job.generation, lost, &view, &groups);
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
        // A newer leader of the partition claims the state (this node does not know it yet).
        let term = groups[&G].raft_ref().term() as i32;
        let claimed = d.ask(&mut groups, Some(share_read_at(term + 1))).await;
        assert!(matches!(&claimed, Some(Response::ReadShareState(r)) if r.error == ErrorCode::NONE), "{claimed:?}");
        let view = d.view();
        let ShareAck::Waiting(ticket) = d.clients.shares.acknowledge(&key(), "m1", &[accept(s, s)], &view, &groups)
        else {
            panic!()
        };
        serve(&mut d, &mut groups).await;
        assert_eq!(d.clients.shares.take_acks(), vec![(ticket, Err(ErrorCode::NOT_LEADER))]);
        assert!(!d.clients.shares.is_loaded(&key()));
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
        // The same epoch, a reload by the same leader, raises the state epoch with a record; a lower one is fenced.
        let at = groups[&G].raft_ref().last_index();
        let Some(Response::ReadShareState(r)) = d.ask(&mut groups, Some(share_read_at(2))).await else { panic!() };
        assert_eq!((r.error, r.leader_epoch, r.state_epoch), (ErrorCode::NONE, 2, 1));
        assert_eq!(groups[&G].raft_ref().last_index(), at + 1, "one record");
        let at = at + 1;
        let Some(Response::ReadShareState(r)) = d.ask(&mut groups, Some(share_read_at(1))).await else { panic!() };
        assert_eq!(r.error, ErrorCode::FENCED_STATE_EPOCH);
        assert_eq!(groups[&G].raft_ref().last_index(), at);
        // A higher one keeps the state and raises the epoch.
        assert_eq!(share_write_code(&mut d, &mut groups, share_write(2, 1, 10)).await, ErrorCode::NONE);
        let Some(Response::ReadShareState(r)) = d.ask(&mut groups, Some(share_read_at(3))).await else { panic!() };
        assert_eq!((r.error, r.leader_epoch, r.state_epoch, r.start_offset), (ErrorCode::NONE, 3, 1, 10));
        assert_eq!(r.batches.len(), 2);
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

#[test]
fn no_claim_is_written_below_cluster_version_0_5() {
    Sim::new(94).run(|rt| async move {
        let mut groups = coordinator_at(&rt, crate::version::KAFKA_SINCE - 1).await;
        let mut d = CoordDriver::new(&rt);
        let before = groups[&G].raft_ref().last_index();
        let Some(Response::ReadShareState(r)) = d.ask(&mut groups, Some(share_read_at(2))).await else { panic!() };
        assert_eq!(r.error, ErrorCode::UNSUPPORTED_VERSION);
        assert_eq!(groups[&G].raft_ref().last_index(), before, "nothing written");
        // A plain read still answers.
        let Some(Response::ReadShareState(r)) = d.ask(&mut groups, Some(share_read())).await else { panic!() };
        assert_eq!((r.error, r.found), (ErrorCode::NONE, false));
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
        let lost = ShareAnswer::Written(ErrorCode::COORDINATOR_NOT_AVAILABLE);
        d.clients.share_answered(&job.key, job.generation, lost, &view, &groups);
        let mut acks = d.clients.shares.take_acks();
        acks.sort_by_key(|a| a.0);
        let unavailable = Err(ErrorCode::COORDINATOR_NOT_AVAILABLE);
        assert_eq!(acks, vec![(first, unavailable.clone()), (second, unavailable)]);
        d.now = now + Duration::from_millis(100);
        assert_eq!(loaded(&mut d, &mut groups).await.next_fetch_offset(), s, "delivered again");
    });
}

/// A write of a load that failed may still reach the coordinator after the state was loaded again and written: the
/// reload's claim raises the state epoch, so that write is fenced and cannot take back what a later one answered.
#[test]
fn a_write_of_an_earlier_load_cannot_overwrite_a_later_one() {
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
        // Its answer is lost; the write itself is held up on its way.
        let [stale] = &d.clients.take_share_jobs()[..] else { panic!() };
        let stale = stale.clone();
        let lost = ShareAnswer::Written(ErrorCode::COORDINATOR_NOT_AVAILABLE);
        d.clients.share_answered(&stale.key, stale.generation, lost, &view, &groups);
        d.clients.shares.take_acks();
        d.now = now + Duration::from_millis(100);
        let p = loaded(&mut d, &mut groups).await;
        assert_eq!(acquire(p, now, "m2", s, s + 1), vec![(s, s + 1, 1)], "the lost write counted nothing");
        let view = d.view();
        let ShareAck::Waiting(later) = d.clients.shares.acknowledge(&key(), "m2", &[accept(s, s + 1)], &view, &groups)
        else {
            panic!()
        };
        serve(&mut d, &mut groups).await;
        assert!(d.clients.shares.take_acks().iter().any(|a| a.0 == later && a.1.is_ok()));
        assert_eq!(held(&mut d, &mut groups).await.start_offset, s + 2);
        // The held-up write arrives now.
        let ShareRequest::Write(w) = stale.request else { panic!() };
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
        d.clients.share_answered(&read.key, read.generation, answer, &view, &groups);
        let [write] = &d.clients.take_share_jobs()[..] else { panic!("the start is written at once") };
        let write = write.clone();
        assert!(matches!(d.clients.shares.partition(&key(), &view, &groups), Ok(None)), "not before it is written");
        assert!(matches!(
            d.clients.shares.acknowledge(&key(), "m1", &[accept(0, 0)], &view, &groups),
            ShareAck::Loading
        ));
        let answer = answer_of(&mut d, &mut groups, &write).await;
        d.clients.share_answered(&write.key, write.generation, answer, &view, &groups);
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
        d.clients.share_answered(&read.key, read.generation, ShareAnswer::Read(Ok(bad)), &view, &groups);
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
        let r = groups.get_mut(&G).unwrap();
        r.propose(transactional_batch(5, 0, 0)).unwrap();
        for _ in 0..3 {
            r.process().await.unwrap();
        }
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
        d.clients.share_answered(&jobs[0].key, jobs[0].generation, refused, &view, &groups);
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
        let mut d = CoordDriver::new(&rt);
        loaded(&mut d, &mut groups).await;
        // The whole log fits what it may take, and it asks for more than that at least.
        let conn = kafka_outbox();
        let all = groups[&G].log().read(groups[&G].log_start(), 1 << 20).await.unwrap().len() as i32;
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
        let renew = |r: &mut lotse_kafka::messages::ShareFetchRequest| {
            (r.is_renew_ack, r.max_bytes, r.min_bytes, r.max_records, r.max_wait_ms) = (true, 0, 0, 0, 0);
            let batch = AcknowledgementBatch { acknowledge_types: vec![4], ..Default::default() };
            r.topics[0].partitions[0].acknowledgement_batches = vec![batch];
        };
        share_fetch_with(&mut d, &mut groups, &conn, 3, ("m1", 1, 0), renew).await;
        let r = share_answer(&conn).unwrap();
        assert_eq!((r.error_code, codes(&r)), (0, vec![(0, 0, 42)]), "{r:?}");
        // An acknowledgement's outcome stands on its partition beside the fetch's own.
        share_fetch_with(&mut d, &mut groups, &conn, 4, ("m1", 2, 0), |r| {
            let batch = AcknowledgementBatch { acknowledge_types: vec![1], ..Default::default() };
            r.topics[0].partitions[0].acknowledgement_batches = vec![batch];
        })
        .await;
        let r = share_answer(&conn).unwrap();
        assert!(codes(&r).contains(&(0, 0, 42)) && codes(&r).contains(&(9, 3, 0)), "{r:?}");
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
