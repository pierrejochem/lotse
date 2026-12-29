use std::collections::BTreeMap;
use std::path::Path;

use lotse_record::{BatchBuilder, BatchOptions};
use lotse_rt::{Clock as _, Rng as _};
use lotse_sim::{Sim, SimRuntime};

use super::*;

/// Records the first value of every applied batch.
#[derive(Debug, Default)]
struct Recorder(Vec<Bytes>);

impl StateMachine for Recorder {
    fn apply(&mut self, batch: &Batch) {
        // A compacted batch applied again may hold nothing.
        if let Some(r) = batch.records().unwrap().first() {
            self.0.push(r.value.clone().unwrap_or_default());
        }
    }
    fn snapshot(&self) -> Bytes {
        let mut b = BytesMut::new();
        for v in &self.0 {
            b.put_u32_le(v.len() as u32);
            b.put_slice(v);
        }
        b.freeze()
    }
    fn restore(&mut self, mut data: &[u8]) -> Result<(), String> {
        self.0.clear();
        while data.has_remaining() {
            let n = data.get_u32_le() as usize;
            self.0.push(Bytes::copy_from_slice(&data[..n]));
            data.advance(n);
        }
        Ok(())
    }
}

fn batch(records: usize, value: &str) -> Bytes {
    let mut b = BatchBuilder::new(BatchOptions::default());
    for _ in 0..records {
        b.push(0, None, Some(value.as_bytes()), &[]);
    }
    b.finish().unwrap()
}

async fn open(rt: &SimRuntime) -> Replica<SimRuntime, Recorder> {
    let cfg = Config::new(1, vec![1]);
    Replica::open(
        rt.clone(),
        "g",
        cfg,
        Recorder::default(),
        LogConfig { segment_bytes: 400, index_interval_bytes: 100 },
    )
    .await
    .unwrap()
}

async fn elect(r: &mut Replica<SimRuntime, Recorder>) {
    for _ in 0..40 {
        r.raft().tick();
        r.process().await.unwrap();
    }
    assert_eq!(r.raft_ref().role(), lotse_raft::Role::Leader);
}

fn applied(r: &Replica<SimRuntime, Recorder>) -> Vec<&str> {
    r.state_machine().0.iter().map(|v| std::str::from_utf8(v).unwrap()).collect()
}

#[test]
fn a_single_replica_commits_and_reapplies_after_a_power_loss() {
    Sim::new(1).run(|rt| async move {
        let mut r = open(&rt).await;
        elect(&mut r).await;
        let Proposed { first, last, .. } = r.propose(batch(3, "a")).unwrap();
        assert_eq!((first, last), (2, 4), "no-op at 1, three records");
        r.propose(batch(1, "b")).unwrap();
        r.process().await.unwrap();
        r.process().await.unwrap();
        assert_eq!(applied(&r), ["a", "b"]);
        assert_eq!(r.log().next_offset(), 5, "offsets 0 (no-op), 1..=3, 4");
        drop(r);
        rt.crash();
        let mut r = open(&rt).await;
        assert_eq!(r.raft_ref().last_index(), 5, "everything was synced before it was acknowledged");
        elect(&mut r).await;
        assert_eq!(applied(&r), ["a", "b"], "the state machine is rebuilt from the log");
    });
}

#[test]
fn a_replica_restarts_from_its_snapshot_and_replays_the_rest() {
    Sim::new(2).run(|rt| async move {
        let mut r = open(&rt).await;
        elect(&mut r).await;
        for v in ["a", "b", "c"] {
            r.propose(batch(2, v)).unwrap();
            r.process().await.unwrap();
            r.process().await.unwrap();
        }
        assert_eq!(r.compact().await.unwrap(), 7);
        r.propose(batch(1, "d")).unwrap();
        r.process().await.unwrap();
        r.process().await.unwrap();
        drop(r);
        rt.crash();
        let mut r = open(&rt).await;
        assert_eq!(r.raft_ref().log().snapshot_index(), 7);
        assert_eq!(applied(&r), ["a", "b", "c"], "restored from the snapshot");
        elect(&mut r).await;
        assert_eq!(applied(&r), ["a", "b", "c", "d"], "and the rest replayed from the log");
    });
}

#[test]
fn control_batches_cannot_be_proposed_and_followers_refuse() {
    Sim::new(3).run(|rt| async move {
        let cfg = Config::new(1, vec![1, 2, 3]);
        let mut r = Replica::open(rt.clone(), "f", cfg, Recorder::default(), LogConfig::default()).await.unwrap();
        assert!(matches!(r.propose(batch(1, "x")), Err(ProposeError::NotLeader(_))));
        let control = lotse_record::raft_control_batch(RaftControl::Noop, &[]).unwrap();
        assert!(matches!(r.propose(control), Err(ProposeError::Control)));
    });
}

#[test]
fn state_files_round_trip_and_detect_damage() {
    let hs = HardState { term: 7, vote: Some(3), commit: 42 };
    assert_eq!(decode_hard_state(encode_hard_state(&hs)).unwrap(), hs);
    let none = HardState { term: 1, vote: None, commit: 0 };
    assert_eq!(decode_hard_state(encode_hard_state(&none)).unwrap(), none);
    let meta = SnapshotMeta { index: 9, term: 2, membership: Membership::of_voters([1, 2, 3]) };
    let (m, d) = decode_snapshot(encode_snapshot(&meta, b"state")).unwrap();
    assert_eq!((m, &d[..]), (meta.clone(), &b"state"[..]));
    let mut bad = BytesMut::from(&encode_snapshot(&meta, b"state")[..]);
    bad[5] ^= 1;
    assert!(matches!(decode_snapshot(bad.freeze()), Err(Error::Corrupt(_))));
}

#[test]
fn a_write_interrupted_by_a_crash_leaves_the_old_file() {
    Sim::new(4).run(|rt| async move {
        let dir = Path::new("d");
        rt.create_dir_all(dir).await.unwrap();
        write_atomic(&rt, dir, "f", Bytes::from_static(b"old")).await.unwrap();
        // The new contents are written but never renamed into place.
        let tmp = rt.open(&dir.join("f.tmp"), OpenMode::CreateOrOpen).await.unwrap();
        tmp.append(Bytes::from_static(b"new, not yet in place")).await.unwrap();
        rt.crash();
        assert_eq!(read_file(&rt, &dir.join("f")).await.unwrap().as_deref(), Some(&b"old"[..]));
    });
}

/// An idempotent batch of one record from producer 7.
fn idempotent(seq: i32, value: &str) -> Bytes {
    let mut raw = BytesMut::from(&batch(1, value)[..]);
    lotse_record::set_producer(&mut raw, 7, 0, seq).unwrap();
    raw.freeze()
}

async fn commit(r: &mut Replica<SimRuntime, Recorder>, b: Bytes) -> Proposed {
    let p = r.propose(b).unwrap();
    r.process().await.unwrap();
    r.process().await.unwrap();
    p
}

/// An idempotent batch of one record from producer `id`.
fn from_producer(id: u64, seq: i32, value: &str) -> Bytes {
    let mut raw = BytesMut::from(&batch(1, value)[..]);
    lotse_record::set_producer(&mut raw, id, 0, seq).unwrap();
    raw.freeze()
}

#[test]
fn an_idle_producer_is_forgotten_through_the_log_and_a_live_one_never_makes_room() {
    Sim::new(6).run(|rt| async move {
        let options = ReplicaOptions { max_producers: 1, ..ReplicaOptions::default() };
        let open = || async {
            let cfg = Config::new(1, vec![1]);
            let log = LogConfig { segment_bytes: 400, index_interval_bytes: 100 };
            Replica::open_with(rt.clone(), "g", cfg, Recorder::default(), log, options).await.unwrap()
        };
        let mut r = open().await;
        elect(&mut r).await;
        let a = commit(&mut r, from_producer(7, 0, "a")).await;
        assert!(matches!(r.propose(from_producer(8, 0, "x")), Err(ProposeError::ProducerLimit(1))), "full");
        let day = std::time::Duration::from_secs(24 * 3600);
        let t0 = lotse_rt::Instant::ZERO;
        assert!(r.expire_producers(t0, day).is_none(), "first seen now");
        assert!(r.expire_producers(t0 + day / 2, day).is_none());
        assert_eq!(r.propose(from_producer(7, 0, "a")).unwrap().first, a.first, "still known: a retry is the original");
        assert!(r.expire_producers(t0 + day, day).is_some(), "a day without a write");
        r.process().await.unwrap();
        r.process().await.unwrap();
        let b = commit(&mut r, from_producer(8, 0, "b")).await;
        assert!(!b.duplicate, "room for a new producer");
        // Producer 7 is unknown now: not a duplicate, and refused while 8 fills the place.
        assert!(matches!(r.propose(from_producer(7, 0, "a")), Err(ProposeError::ProducerLimit(1))), "forgotten");

        // Every replica forgets it the same way: from the log, after a restart too.
        drop(r);
        rt.crash();
        let mut r = open().await;
        elect(&mut r).await;
        assert!(matches!(r.propose(from_producer(7, 0, "a")), Err(ProposeError::ProducerLimit(1))));
        assert_eq!(r.propose(from_producer(8, 0, "b")).unwrap().first, b.first, "8 is still known");
        assert_eq!(applied(&r), ["a", "b"], "the expiry is not data");
    });
}

#[test]
fn producer_state_survives_a_restart_and_a_snapshot() {
    Sim::new(5).run(|rt| async move {
        let mut r = open(&rt).await;
        elect(&mut r).await;
        let a = commit(&mut r, idempotent(0, "a")).await;
        assert!(!a.duplicate);
        let again = r.propose(idempotent(0, "a")).unwrap();
        assert_eq!((again.first, again.term, again.duplicate), (a.first, None, true), "applied: written");
        assert!(matches!(r.propose(idempotent(5, "x")), Err(ProposeError::OutOfOrderSequence { expected: 1 })));

        // After a power loss the state is rebuilt from the log.
        drop(r);
        rt.crash();
        let mut r = open(&rt).await;
        elect(&mut r).await;
        assert_eq!(r.propose(idempotent(0, "a")).unwrap().first, a.first, "still known after a restart");
        let b = commit(&mut r, idempotent(1, "b")).await;

        // From a snapshot, with nothing of the producer left in the log after it.
        r.compact().await.unwrap();
        drop(r);
        rt.crash();
        let mut r = open(&rt).await;
        elect(&mut r).await;
        let again = r.propose(idempotent(1, "b")).unwrap();
        assert_eq!((again.first, again.duplicate), (b.first, true), "restored from the snapshot");
        assert!(!commit(&mut r, idempotent(2, "c")).await.duplicate);
        assert_eq!(applied(&r), ["a", "b", "c"], "every batch once");
    });
}

#[test]
fn an_unapplied_batch_is_recognised_from_the_log_tail_after_a_restart() {
    Sim::new(6).run(|rt| async move {
        let mut r = open(&rt).await;
        elect(&mut r).await;
        let a = r.propose(idempotent(0, "a")).unwrap();
        assert_eq!(a.term, Some(r.raft_ref().term()), "in flight");
        // Appended and synced, but not yet applied when the power goes.
        r.process().await.unwrap();
        drop(r);
        rt.crash();
        let mut r = open(&rt).await;
        // Lead again without processing, so nothing is applied yet: only the
        // log tail can know the batch.
        while r.raft_ref().role() != lotse_raft::Role::Leader {
            r.raft().tick();
        }
        assert_eq!(r.applied(), 0);
        let again = r.propose(idempotent(0, "a")).unwrap();
        assert_eq!((again.first, again.duplicate), (a.first, true), "the retry finds the original in the log");
        assert!(again.term.is_some(), "still in flight");
        elect(&mut r).await;
        assert_eq!(applied(&r), ["a"]);
    });
}

#[test]
fn a_queues_ack_index_survives_a_restart_and_a_snapshot() {
    Sim::new(11).run(|rt| async move {
        let open_queue = || async {
            let cfg = Config::new(1, vec![1]);
            let options = ReplicaOptions { queue: true, ..ReplicaOptions::default() };
            let log = LogConfig { segment_bytes: 400, index_interval_bytes: 100 };
            Replica::open_with(rt.clone(), "q", cfg, Recorder::default(), log, options).await.unwrap()
        };
        let mut r = open_queue().await;
        elect(&mut r).await;
        for v in ["a", "b", "c"] {
            commit(&mut r, batch(1, v)).await; // offsets 1, 2, 3 after the no-op
        }
        let ack = lotse_record::ack_batch(&[(1, 3)]).unwrap();
        assert!(
            matches!(r.propose(ack.clone()), Err(ProposeError::Invalid(_))),
            "acks are the broker's own, not produced"
        );
        r.propose_internal(ack).unwrap();
        r.process().await.unwrap();
        r.process().await.unwrap();
        let q = r.queue().unwrap();
        assert!(q.is_settled(1) && q.is_settled(2) && !q.is_settled(3));
        let before = q.clone();

        r.compact().await.unwrap();
        drop(r);
        rt.crash();
        let r = open_queue().await;
        assert_eq!(r.queue(), Some(&before), "restored from the snapshot");
        assert_eq!(r.queue().unwrap().floor(), 3);
    });
}

#[test]
fn the_audit_state_survives_a_restart_and_a_snapshot() {
    use crate::audit::{AuditState, Event, Kind, chain};
    Sim::new(12).run(|rt| async move {
        let open_audit = || async {
            let cfg = Config::new(1, vec![1]);
            let options = ReplicaOptions { audit: true, ..ReplicaOptions::default() };
            let log = LogConfig { segment_bytes: 400, index_interval_bytes: 100 };
            Replica::open_with(rt.clone(), "a", cfg, Recorder::default(), log, options).await.unwrap()
        };
        let mut r = open_audit().await;
        elect(&mut r).await;
        let mut leader = AuditState::default();
        for seq in 1..=3 {
            let e = Event {
                time_ms: 1_000,
                node: 2,
                kind: Kind::SignIn,
                actor: Default::default(),
                tenant: String::new(),
                action: String::new(),
                resource: String::new(),
                before: String::new(),
                after: String::new(),
                outcome: None,
                peer: String::new(),
                count: 1,
                meta_index: None,
                node_seq: Some(seq),
            };
            r.propose_internal(chain(&mut leader, vec![e], r.batch_limit()).pop().unwrap()).unwrap();
            r.process().await.unwrap();
            r.process().await.unwrap();
        }
        assert_eq!(r.audit(), Some(&leader), "every replica derives what the leader chained");
        r.compact().await.unwrap();
        drop(r);
        rt.crash();
        let r = open_audit().await;
        assert_eq!(r.audit(), Some(&leader), "restored from the snapshot");
    });
}

const SMALL: LogConfig = LogConfig { segment_bytes: 400, index_interval_bytes: 100 };

async fn open_kept(rt: &SimRuntime, dir: &str, retention: Retention, queue: bool) -> Replica<SimRuntime, Recorder> {
    let options = ReplicaOptions { queue, retention, ..ReplicaOptions::default() };
    Replica::open_with(rt.clone(), dir, Config::new(1, vec![1]), Recorder::default(), SMALL, options).await.unwrap()
}

fn batch_at(value: &str, timestamp: i64) -> Bytes {
    let mut b = BatchBuilder::new(BatchOptions::default());
    b.push(timestamp, None, Some(value.as_bytes()), &[]);
    b.finish().unwrap()
}

/// The values the log holds from its start on.
async fn kept(r: &Replica<SimRuntime, Recorder>) -> Vec<String> {
    let mut out = Vec::new();
    let mut at = r.log().start_offset();
    while at < r.log().next_offset() {
        for b in batches(r.log().read(at, 1 << 20).await.unwrap()).unwrap() {
            if !b.attributes().control && b.attributes().kind == lotse_record::BatchKind::Data {
                out.push(String::from_utf8(b.records().unwrap()[0].value.clone().unwrap().to_vec()).unwrap());
            }
            at = b.next_offset();
        }
    }
    out
}

#[test]
fn a_stream_keeps_its_newest_bytes_and_starts_at_a_snapshot() {
    Sim::new(21).run(|rt| async move {
        let retention = Retention::Stream { ms: None, bytes: Some(800), compact: None };
        let mut r = open_kept(&rt, "s", retention, false).await;
        elect(&mut r).await;
        let values: Vec<String> = (0..40).map(|i| format!("value-{i:02}")).collect();
        // Several batches per round: segments begin inside what one round
        // applies, too.
        for chunk in values.chunks(3) {
            for v in chunk {
                r.propose(batch(1, v)).unwrap();
            }
            r.process().await.unwrap();
            r.process().await.unwrap();
        }
        assert!(r.log().segment_count() > 4);
        let start = r.retain(0).await.unwrap().expect("old segments go");
        assert_eq!(r.log().start_offset(), start);
        assert_eq!(r.raft_ref().log().snapshot_index(), start, "the log starts where the snapshot ends");
        let size: u64 = r.log().segments().map(|s| s.bytes).sum();
        assert!(size >= 800, "at least the limit stays: {size}");
        let oldest = r.log().segments().next().unwrap().bytes;
        assert!(size - oldest < 800, "but no segment more than it takes: {size}, the oldest {oldest}");
        let left = kept(&r).await;
        assert_eq!(left[..], values[values.len() - left.len()..], "the newest are kept, in order");
        assert!(left.len() < values.len());
        assert!(r.log().read(start - 1, 100).await.is_err(), "below the start is gone");
        assert_eq!(r.retain(0).await.unwrap(), None, "nothing more to go");

        // After a power loss: the snapshot at the start, the rest replayed.
        drop(r);
        rt.crash();
        let mut r = open_kept(&rt, "s", retention, false).await;
        assert_eq!(r.log().start_offset(), start, "the log starts at the snapshot again");
        elect(&mut r).await;
        assert_eq!(applied(&r), values.iter().map(String::as_str).collect::<Vec<_>>(), "the state lost nothing");
        assert_eq!(kept(&r).await, left);
    });
}

#[test]
fn a_stream_drops_records_older_than_its_retention() {
    Sim::new(22).run(|rt| async move {
        let retention = Retention::Stream { ms: Some(60_000), bytes: None, compact: None };
        let mut r = open_kept(&rt, "t", retention, false).await;
        elect(&mut r).await;
        let now: i64 = 10_000_000;
        for i in 0..20 {
            commit(&mut r, batch_at(&format!("old-{i:02}"), now - 120_000)).await;
        }
        for i in 0..20 {
            commit(&mut r, batch_at(&format!("new-{i:02}"), now - 1_000)).await;
        }
        assert_eq!(r.retain(now as u64 - 200_000).await.unwrap(), None, "nothing is old yet");
        r.retain(now as u64).await.unwrap().expect("the old ones go");
        let left = kept(&r).await;
        assert!(left.iter().filter(|v| v.starts_with("new")).count() == 20, "every new record stays: {left:?}");
        assert!(left.iter().filter(|v| v.starts_with("old")).count() < 20, "{left:?}");
    });
}

#[test]
fn retention_stops_at_an_open_transaction() {
    Sim::new(23).run(|rt| async move {
        let retention = Retention::Stream { ms: None, bytes: Some(0), compact: None };
        let mut r = open_kept(&rt, "x", retention, false).await;
        elect(&mut r).await;
        commit(&mut r, batch(1, "before")).await;
        let mut txn = BytesMut::from(&batch(1, "in-txn")[..]);
        lotse_record::set_producer(&mut txn, 9, 0, 0).unwrap();
        lotse_record::set_transactional(&mut txn, true).unwrap();
        let open = commit(&mut r, txn.freeze()).await;
        assert_eq!(r.open_transactions(), 1, "ADR 0122");
        for i in 0..30 {
            commit(&mut r, batch(1, &format!("after-{i:02}"))).await;
        }
        r.retain(0).await.unwrap();
        assert!(r.log().start_offset() < open.first, "the open transaction is kept: {}", r.log().start_offset());
        assert!(kept(&r).await.contains(&"in-txn".to_string()));

        // Committed, it may go like the rest.
        // A marker carries the next epoch (ADR 0029).
        r.propose_marker(9, 1, true, 0, None).unwrap();
        r.process().await.unwrap();
        r.process().await.unwrap();
        r.retain(0).await.unwrap().expect("now it goes");
        assert!(r.log().start_offset() > open.first - 1);
        assert_eq!(r.open_transactions(), 0);
    });
}

#[test]
fn a_queue_keeps_everything_not_yet_settled() {
    Sim::new(24).run(|rt| async move {
        let mut r = open_kept(&rt, "q", Retention::Queue, true).await;
        elect(&mut r).await;
        for i in 0..30 {
            commit(&mut r, batch(1, &format!("job-{i:02}"))).await; // offsets 1..=30
        }
        assert_eq!(r.retain(0).await.unwrap(), None, "nothing is settled");
        // Every job but the 11th (offset 11) is settled.
        r.propose_internal(lotse_record::ack_batch(&[(1, 11), (12, 31)]).unwrap()).unwrap();
        r.process().await.unwrap();
        r.process().await.unwrap();
        r.retain(0).await.unwrap();
        assert!(r.log().start_offset() <= 11, "the unsettled job stays: {}", r.log().start_offset());
        assert!(kept(&r).await.contains(&"job-10".to_string()));
        r.propose_internal(lotse_record::ack_batch(&[(11, 12)]).unwrap()).unwrap();
        r.process().await.unwrap();
        r.process().await.unwrap();
        let start = r.retain(0).await.unwrap().expect("now all of it may go");
        assert!(start > 11);
    });
}

#[test]
fn a_state_group_keeps_only_what_its_state_does_not_hold() {
    Sim::new(25).run(|rt| async move {
        let mut r = open_kept(&rt, "m", Retention::State, false).await;
        elect(&mut r).await;
        for i in 0..30 {
            commit(&mut r, batch(1, &format!("m-{i:02}"))).await;
        }
        let start = r.retain(0).await.unwrap().expect("whole segments go");
        assert_eq!(r.raft_ref().log().snapshot_index(), start);
        drop(r);
        rt.crash();
        let mut r = open_kept(&rt, "m", Retention::State, false).await;
        assert_eq!(r.log().start_offset(), start, "cut inside a segment, and again on open");
        elect(&mut r).await;
        assert_eq!(applied(&r).len(), 30, "the state holds everything");
    });
}

/// The metadata group of a cluster with an audit log (ADR 0149) keeps
/// every record above the last one the audit log holds, whatever its
/// snapshots say: a change trimmed before it is copied would be lost.
#[test]
fn the_metadata_log_waits_for_the_copy() {
    use crate::metadata::{Change, record};
    Sim::new(26).run(|rt| async move {
        let options = ReplicaOptions { audit_hold: true, retention: Retention::State, ..ReplicaOptions::default() };
        let mut r = Replica::open_with(rt.clone(), "m", Config::new(1, vec![1]), Recorder::default(), SMALL, options)
            .await
            .unwrap();
        elect(&mut r).await;
        let version = Change::SetClusterVersion { version: crate::version::AUDIT_SINCE };
        r.propose_internal(record(&version)).unwrap();
        for i in 0..30 {
            let c = Change::CreateTenant { name: format!("t{i:02}"), incarnated: true };
            r.propose_internal(record(&c)).unwrap();
            r.process().await.unwrap();
            r.process().await.unwrap();
        }
        assert_eq!(r.retain(0).await.unwrap(), None, "nothing copied, nothing goes");
        let copied = 12;
        r.propose_internal(record(&Change::AuditCopied { index: copied })).unwrap();
        r.process().await.unwrap();
        r.process().await.unwrap();
        let start = r.retain(0).await.unwrap().expect("whole segments below the copy go");
        assert!(start <= copied + 1, "the log starts at {start}, past {copied}, which is not copied beyond");
    });
}

/// A cut held back by the audit log (ADR 0149) leaves a snapshot whose
/// state is the state at its own index: a replica that opens it replays
/// what follows once, so a change that counts (new partitions) is not
/// applied twice.
#[test]
fn a_held_cut_replays_nothing_twice() {
    use crate::metadata::{Change, StreamSettings, record};
    Sim::new(27).run(|rt| async move {
        let options = ReplicaOptions { audit_hold: true, retention: Retention::State, ..ReplicaOptions::default() };
        let open = || Replica::open_with(rt.clone(), "m", Config::new(1, vec![1]), Recorder::default(), SMALL, options);
        let mut r = open().await.unwrap();
        elect(&mut r).await;
        let write = async |r: &mut Replica<SimRuntime, Recorder>, c: Change| {
            r.propose_internal(record(&c)).unwrap();
            r.process().await.unwrap();
            r.process().await.unwrap();
        };
        write(&mut r, Change::SetClusterVersion { version: crate::version::AUDIT_SINCE }).await;
        let stream = Change::CreateStream {
            name: "s".into(),
            tenant: "default".into(),
            partitions: vec![vec![1]],
            settings: StreamSettings::default(),
        };
        write(&mut r, stream).await;
        let id = r.metadata().id_of("s").expect("created");
        for i in 0..10 {
            write(&mut r, Change::CreateTenant { name: format!("a{i:02}"), incarnated: true }).await;
        }
        let copied = r.applied();
        write(&mut r, Change::AuditCopied { index: copied }).await;
        // After the copy: two partitions more, then enough for whole segments.
        write(&mut r, Change::AddPartitions { resource_id: id, partitions: vec![vec![1], vec![1]] }).await;
        for i in 0..20 {
            write(&mut r, Change::CreateTenant { name: format!("b{i:02}"), incarnated: true }).await;
        }
        let start = r.retain(0).await.unwrap().expect("whole segments below the copy go");
        assert!(start <= copied, "the log starts at {start}, past the copied index {copied}");
        let partitions = |r: &Replica<SimRuntime, Recorder>| r.metadata().streams[&id].partitions.len();
        assert_eq!(partitions(&r), 3);
        drop(r);
        rt.crash();
        let mut r = open().await.unwrap();
        elect(&mut r).await;
        r.process().await.unwrap();
        assert_eq!(partitions(&r), 3, "the partitions added after the cut are added once");
    });
}

/// Rounds of ticks and messages among `rs` (node `i + 1` is `rs[i]`);
/// messages to or from a node not `up` are lost.
async fn rounds(rs: &mut [Replica<SimRuntime, Recorder>], up: &[bool], n: usize) {
    for _ in 0..n {
        let mut mail = Vec::new();
        for (i, r) in rs.iter_mut().enumerate() {
            if !up[i] {
                continue;
            }
            r.raft().tick();
            for s in r.process().await.unwrap().messages {
                mail.push((i as u64 + 1, s.to, s.msg));
            }
        }
        for (from, to, msg) in mail {
            if up[to as usize - 1] {
                rs[to as usize - 1].raft().step(from, msg);
            }
        }
    }
}

#[test]
fn a_follower_behind_the_start_gets_the_snapshot_and_the_rest() {
    Sim::new(26).run(|rt| async move {
        let retention = Retention::Stream { ms: None, bytes: Some(800), compact: None };
        let mut rs = Vec::new();
        for id in 1..=3u64 {
            let options = ReplicaOptions { retention, ..ReplicaOptions::default() };
            let cfg = Config::new(id, vec![1, 2, 3]);
            let host = rt.node(&format!("n{id}"));
            rs.push(Replica::open_with(host, "g", cfg, Recorder::default(), SMALL, options).await.unwrap());
        }
        // Node 3 is away while the others write and trim.
        let up = [true, true, false];
        rounds(&mut rs, &up, 80).await;
        let l = (0..2).find(|&i| rs[i].raft_ref().role() == lotse_raft::Role::Leader).expect("1 or 2 leads");
        let values: Vec<String> = (0..40).map(|i| format!("value-{i:02}")).collect();
        for v in &values {
            rs[l].propose(batch(1, v)).unwrap();
            rounds(&mut rs, &up, 3).await;
        }
        let start = rs[l].retain(0).await.unwrap().expect("old segments go");

        // Node 3 comes back with nothing: it gets the snapshot at the start,
        // then everything after it.
        rounds(&mut rs, &[true, true, true], 80).await;
        let back = &rs[2];
        assert_eq!(back.raft_ref().log().snapshot_index(), start, "the snapshot where the leader's log starts");
        assert_eq!(back.log().start_offset(), start);
        assert_eq!(back.log().next_offset(), rs[l].log().next_offset());
        assert_eq!(kept(back).await, kept(&rs[l]).await, "the same data from the start on");
        assert_eq!(applied(back), applied(&rs[l]), "and the same state");
    });
}

fn keyed(key: &str, value: Option<&str>, timestamp: i64) -> Bytes {
    let mut b = BatchBuilder::new(BatchOptions::default());
    b.push(timestamp, Some(key.as_bytes()), value.map(str::as_bytes), &[]);
    b.finish().unwrap()
}

/// Every data record the log holds, as `(offset, key, value)`.
async fn records_of(r: &Replica<SimRuntime, Recorder>) -> Vec<(u64, Option<String>, Option<String>)> {
    let text = |b: Option<Bytes>| b.map(|b| String::from_utf8(b.to_vec()).unwrap());
    let mut out = Vec::new();
    let mut at = r.log().start_offset();
    while at < r.log().next_offset() {
        for b in batches(r.log().read(at, 1 << 20).await.unwrap()).unwrap() {
            if !b.attributes().control && b.attributes().kind == lotse_record::BatchKind::Data {
                for rec in b.records().unwrap() {
                    out.push((rec.offset, text(rec.key), text(rec.value)));
                }
            }
            at = b.next_offset();
        }
    }
    out
}

/// Each batch's offsets and term.
async fn shape(r: &Replica<SimRuntime, Recorder>) -> Vec<(u64, u64, u64)> {
    let mut out = Vec::new();
    let mut at = r.log().start_offset();
    while at < r.log().next_offset() {
        for b in batches(r.log().read(at, 1 << 20).await.unwrap()).unwrap() {
            out.push((b.base_offset(), b.last_offset(), b.term()));
            at = b.next_offset();
        }
    }
    out
}

#[test]
fn compaction_keeps_the_newest_record_of_each_key_and_every_batch() {
    Sim::new(24).run(|rt| async move {
        let retention = Retention::Stream { ms: None, bytes: None, compact: Some(60_000) };
        let mut r = open_kept(&rt, "c", retention, false).await;
        elect(&mut r).await;
        let now: i64 = 10_000_000;
        // An old tombstone for k0 early on, overwritten values, keyless
        // records, and a transaction that aborts.
        commit(&mut r, keyed("k0", Some("first"), now)).await;
        commit(&mut r, keyed("k0", None, now - 120_000)).await;
        let mut txn = BytesMut::from(&keyed("only-aborted", Some("aborted"), now)[..]);
        lotse_record::set_producer(&mut txn, 9, 0, 0).unwrap();
        lotse_record::set_transactional(&mut txn, true).unwrap();
        commit(&mut r, txn.freeze()).await;
        // A marker carries the next epoch (ADR 0029).
        match r.propose_marker(9, 1, false, 0, None).unwrap() {
            MarkerOutcome::Proposed { .. } => {}
            other => panic!("{other:?}"),
        }
        r.process().await.unwrap();
        r.process().await.unwrap();
        for i in 0..40 {
            commit(&mut r, keyed(&format!("k{}", 1 + i % 3), Some(&format!("v{i:02}")), now)).await;
            if i % 10 == 0 {
                commit(&mut r, batch_at(&format!("plain-{i}"), now)).await;
            }
        }
        let before = records_of(&r).await;
        let shape_before = shape(&r).await;
        assert!(r.log().segment_count() > 4);

        for _ in 0..200 {
            r.retain(now as u64).await.unwrap();
        }
        let after = records_of(&r).await;
        assert_eq!(shape(&r).await, shape_before, "every batch stays, with its offsets and term");
        assert_eq!(r.log().start_offset(), 0, "compaction deletes nothing by age or size");

        // The oracle: for each key the newest committed value, every keyless
        // record, and nothing of the aborted transaction.
        let sealed_end = {
            let segs: Vec<_> = r.log().segments().collect();
            segs[segs.len() - 2].next_offset
        };
        // Compaction knows only what is sealed: a record goes when a newer
        // one of its key is sealed too.
        let mut newest: BTreeMap<String, u64> = BTreeMap::new();
        for (o, k, v) in before.iter().filter(|(o, ..)| *o < sealed_end) {
            if v.as_deref() != Some("aborted")
                && let Some(k) = k
            {
                newest.insert(k.clone(), *o);
            }
        }
        for (o, k, v) in &before {
            let stays = after.iter().any(|(a, ..)| a == o);
            let expect = *o >= sealed_end
                || match (k, v.as_deref()) {
                    (_, Some("aborted")) => false,
                    (None, _) => true,
                    (Some(k), _) if newest[k] != *o => false,
                    (Some(_), None) => false, // the old tombstone, once swept twice
                    (Some(_), Some(_)) => true,
                };
            assert_eq!(stays, expect, "record {o} {k:?}={v:?} (sealed below {sealed_end}): {after:?}");
        }
        assert!(after.len() < before.len() / 2, "{} of {}", after.len(), before.len());

        // After a power loss the compacted log is applied again, and reads
        // the same.
        drop(r);
        rt.crash();
        let mut r = open_kept(&rt, "c", retention, false).await;
        elect(&mut r).await;
        assert_eq!(records_of(&r).await, after);
        assert_eq!(shape(&r).await[..shape_before.len()], shape_before[..]);
    });
}

#[test]
fn a_follower_keeps_tombstones_and_a_young_one_stays() {
    Sim::new(25).run(|rt| async move {
        let retention = Retention::Stream { ms: None, bytes: None, compact: Some(60_000) };
        let mut r = open_kept(&rt, "f", retention, false).await;
        elect(&mut r).await;
        let now: i64 = 10_000_000;
        commit(&mut r, keyed("young", Some("a"), now)).await;
        commit(&mut r, keyed("young", None, now - 1_000)).await;
        for i in 0..30 {
            commit(&mut r, keyed("other", Some(&format!("v{i:02}")), now)).await;
        }
        for _ in 0..200 {
            r.retain(now as u64).await.unwrap();
        }
        let after = records_of(&r).await;
        assert!(!after.iter().any(|(_, k, v)| k.as_deref() == Some("young") && v.is_some()), "{after:?}");
        assert!(
            after.iter().any(|(_, k, v)| k.as_deref() == Some("young") && v.is_none()),
            "a tombstone younger than delete.retention.ms stays: {after:?}"
        );
        // An hour later it may go, but only on a leader that knows every
        // member holds it.
        let later = now as u64 + 3_600_000;
        let limits = compaction::Limits {
            stable: r.applied,
            tombstones_below: 0,
            tombstone_ms: 60_000,
            now_ms: later,
            may_start: true,
            map_keys: usize::MAX,
        };
        for _ in 0..200 {
            r.compactor.step(&mut r.log, &r.state.txns, limits).await.unwrap();
        }
        assert!(records_of(&r).await.iter().any(|(_, k, _)| k.as_deref() == Some("young")), "kept off a leader");
        // The next sweep starts a minute after the last.
        for _ in 0..200 {
            r.retain(later + 60_000).await.unwrap();
        }
        assert!(!records_of(&r).await.iter().any(|(_, k, _)| k.as_deref() == Some("young")), "gone on the leader");
    });
}

/// Three records of key `k`, idempotent from sequence `seq`.
fn idempotent_keyed(seq: i32, value: &str) -> Bytes {
    let mut b = BatchBuilder::new(BatchOptions::default());
    for i in 0..3 {
        b.push(10_000_000, Some(b"k"), Some(format!("{value}-{i}").as_bytes()), &[]);
    }
    let mut raw = BytesMut::from(&b.finish().unwrap()[..]);
    lotse_record::set_producer(&mut raw, 7, 0, seq).unwrap();
    raw.freeze()
}

#[test]
fn a_compacted_log_applied_again_keeps_the_producers_sequences() {
    Sim::new(26).run(|rt| async move {
        let retention = Retention::Stream { ms: None, bytes: None, compact: Some(60_000) };
        let mut r = open_kept(&rt, "p", retention, false).await;
        elect(&mut r).await;
        for i in 0..20 {
            commit(&mut r, idempotent_keyed(i * 3, &format!("v{i}"))).await;
        }
        // Others write on, so the producer's last batch is sealed and
        // compacted too.
        for i in 0..20 {
            commit(&mut r, keyed("other", Some(&format!("o{i:02}")), 10_000_000)).await;
        }
        for _ in 0..100 {
            r.retain(10_000_000).await.unwrap();
        }
        let left = records_of(&r).await.len();
        assert!(left < 30, "compacted: {left} of 60 records left");
        // A produced batch is never compacted already.
        let (b, _) = Batch::parse(&idempotent_keyed(60, "x")).unwrap();
        let forged = lotse_record::compact(&b, |rec| rec.offset == 0).unwrap().unwrap();
        assert!(matches!(r.propose(forged), Err(ProposeError::Invalid(_))));
        drop(r);
        rt.crash();
        // The producer state comes from applying the compacted batches
        // again: each still counts the sequences it spans.
        let mut r = open_kept(&rt, "p", retention, false).await;
        elect(&mut r).await;
        assert!(r.propose(idempotent_keyed(57, "v19")).unwrap().duplicate, "the last batch again is a duplicate");
        assert!(!r.propose(idempotent_keyed(60, "v20")).unwrap().duplicate, "the next sequence is taken");
    });
}

#[test]
fn a_tombstone_goes_only_in_a_sweep_that_knew_it_from_the_start() {
    Sim::new(27).run(|rt| async move {
        let retention = Retention::Stream { ms: None, bytes: None, compact: None };
        let mut r = open_kept(&rt, "s", retention, false).await;
        elect(&mut r).await;
        let now: i64 = 10_000_000;
        commit(&mut r, keyed("K", Some("old"), now)).await;
        // Every segment in between has something to drop, so a sweep takes
        // a step per segment.
        for i in 0..30 {
            commit(&mut r, keyed("X", Some(&format!("x{i:02}")), now)).await;
        }
        let tombstone = commit(&mut r, keyed("K", None, 0)).await.first - 1;
        for i in 0..10 {
            commit(&mut r, keyed("Y", Some(&format!("y{i:02}")), now)).await;
        }
        let segs: Vec<lotse_log::SegmentInfo> = r.log().segments().collect();
        let at = segs.iter().position(|s| s.base_offset <= tombstone && tombstone < s.next_offset).unwrap();
        assert!(at >= 3 && at + 1 < segs.len(), "{segs:?}");
        let before_it = segs[at - 1].next_offset;
        let with_it = segs[at].next_offset;
        let limits = |stable| compaction::Limits {
            stable,
            tombstones_below: u64::MAX,
            tombstone_ms: 1,
            now_ms: now as u64,
            may_start: true,
            map_keys: usize::MAX,
        };

        // A sweep starts before the tombstone is sealed; then it is.
        r.compactor.step(&mut r.log, &r.state.txns, limits(before_it)).await.unwrap();
        for _ in 0..100 {
            r.compactor.step(&mut r.log, &r.state.txns, limits(with_it)).await.unwrap();
            let k: Vec<_> = records_of(&r).await.into_iter().filter(|(_, k, _)| k.as_deref() == Some("K")).collect();
            assert!(k.last().is_none_or(|(o, ..)| *o == tombstone), "the old value of K is the newest again: {k:?}");
        }
        assert!(!records_of(&r).await.iter().any(|(_, k, _)| k.as_deref() == Some("K")), "K is gone in the end");
    });
}

#[test]
fn a_leader_keeps_a_tombstone_a_member_lacks() {
    Sim::new(28).run(|rt| async move {
        let retention = Retention::Stream { ms: None, bytes: None, compact: Some(1) };
        let mut rs = Vec::new();
        for id in 1..=3u64 {
            let options = ReplicaOptions { retention, ..ReplicaOptions::default() };
            let host = rt.node(&format!("n{id}"));
            rs.push(
                Replica::open_with(host, "g", Config::new(id, vec![1, 2, 3]), Recorder::default(), SMALL, options)
                    .await
                    .unwrap(),
            );
        }
        let all = [true, true, true];
        rounds(&mut rs, &all, 80).await;
        let leader = |rs: &[Replica<SimRuntime, Recorder>]| {
            (0..3).find(|&i| rs[i].raft_ref().role() == lotse_raft::Role::Leader).expect("a leader")
        };
        let now = 10_000_000u64;
        let write = |key: &'static str, value: Option<&'static str>, ts: i64| keyed(key, value, ts);
        let l = leader(&rs);
        rs[l].propose(write("K", Some("old"), now as i64)).unwrap();
        for i in 0..15 {
            rs[l].propose(keyed("F", Some(&format!("f{i:02}")), now as i64)).unwrap();
            rounds(&mut rs, &all, 3).await;
        }
        for r in rs.iter_mut() {
            for _ in 0..20 {
                r.retain(now).await.unwrap();
            }
        }
        // Node 3 is away while K is deleted and the tombstone gets old.
        let two = [true, true, false];
        let away = 2;
        rounds(&mut rs, &two, 80).await;
        let l = (0..2).find(|&i| rs[i].raft_ref().role() == lotse_raft::Role::Leader).expect("1 or 2 leads");
        rs[l].propose(write("K", None, 0)).unwrap();
        for i in 0..15 {
            rs[l].propose(keyed("G", Some(&format!("g{i:02}")), now as i64)).unwrap();
            rounds(&mut rs, &two, 3).await;
        }
        for _ in 0..40 {
            rs[l].retain(now + 120_000).await.unwrap();
            rounds(&mut rs, &two, 1).await;
        }
        assert!(
            records_of(&rs[l]).await.iter().any(|(_, key, v)| key.as_deref() == Some("K") && v.is_none()),
            "the leader keeps the tombstone node 3 lacks"
        );

        // Node 3 comes back holding the old value and copies the rest.
        rounds(&mut rs, &all, 80).await;
        assert_eq!(rs[away].log().next_offset(), rs[l].log().next_offset());
        let ks: Vec<_> =
            records_of(&rs[away]).await.into_iter().filter(|(_, key, _)| key.as_deref() == Some("K")).collect();
        assert!(ks.last().is_none_or(|(_, _, v)| v.is_none()), "node 3 sees K's old value again: {ks:?}");
    });
}

#[test]
fn a_map_of_a_few_keys_compacts_as_fully_over_several_sweeps() {
    // Six keys, values and tombstones, a map that holds 1 to 4 keys: sweeps
    // map on from where the last ended, and in the end each key keeps only
    // its newest value, a tombstone goes once it is old, and no older value
    // of a key whose newest record is a tombstone comes back (ADR 0098).
    for seed in 0..16 {
        Sim::new(seed).run(|rt| async move {
            let retention = Retention::Stream { ms: None, bytes: None, compact: Some(60_000) };
            let mut r = open_kept(&rt, "m", retention, false).await;
            elect(&mut r).await;
            let now: i64 = 10_000_000;
            for i in 0..80 {
                let key = format!("k{}", rt.below(6));
                let value = (!rt.chance(1, 4)).then(|| format!("v{i:02}"));
                commit(&mut r, keyed(&key, value.as_deref(), now - 3_600_000)).await;
            }
            let before = records_of(&r).await;
            let keys = 1 + rt.below(4) as usize;
            let sweep = crate::Sweep { may_start: true, map_bytes: keys as u64 * compaction::MAP_ENTRY_BYTES };
            let mut at = now as u64;
            for step in 0..600 {
                if step % 20 == 0 {
                    at += 61_000; // the next sweep is due
                }
                r.retain_with(at, sweep).await.unwrap();
                assert!(r.compactor.mapped() <= keys, "the map holds {} of {keys} keys", r.compactor.mapped());
            }
            let after = records_of(&r).await;

            let sealed_end = {
                let segs: Vec<_> = r.log().segments().collect();
                segs[segs.len() - 2].next_offset
            };
            let mut newest: BTreeMap<String, (u64, Option<String>)> = BTreeMap::new();
            for (o, k, v) in before.iter().filter(|(o, ..)| *o < sealed_end) {
                newest.insert(k.clone().unwrap(), (*o, v.clone()));
            }
            for (key, (o, v)) in &newest {
                let left: Vec<u64> =
                    after.iter().filter(|(a, k, _)| *a < sealed_end && k.as_ref() == Some(key)).map(|x| x.0).collect();
                let expect = if v.is_some() { vec![*o] } else { Vec::new() };
                assert_eq!(left, expect, "seed {seed}, map of {keys}: key {key}, newest {o} {v:?}: {after:?}");
            }
            let unsealed = |l: &[(u64, Option<String>, Option<String>)]| {
                l.iter().filter(|(o, ..)| *o >= sealed_end).cloned().collect::<Vec<_>>()
            };
            assert_eq!(unsealed(&after), unsealed(&before), "what is not sealed stays");
        });
    }
}

#[test]
fn a_replica_that_may_not_start_a_sweep_compacts_nothing() {
    Sim::new(26).run(|rt| async move {
        let retention = Retention::Stream { ms: None, bytes: None, compact: Some(60_000) };
        let mut r = open_kept(&rt, "w", retention, false).await;
        elect(&mut r).await;
        for i in 0..40 {
            commit(&mut r, keyed("k", Some(&format!("v{i:02}")), 10_000_000)).await;
        }
        let before = records_of(&r).await;
        let wait = crate::Sweep { may_start: false, ..crate::Sweep::default() };
        for _ in 0..100 {
            r.retain_with(10_000_000, wait).await.unwrap();
            assert!(!r.sweeping());
        }
        assert_eq!(records_of(&r).await, before, "another replica of the node sweeps");
        r.retain_with(10_000_000, crate::Sweep::default()).await.unwrap();
        assert!(r.sweeping(), "its turn: the sweep starts and holds its map");
    });
}

/// The names of the snapshot files in the group's directory on `host`.
async fn snapshot_files(host: &SimRuntime) -> Vec<String> {
    let names = host.list(Path::new("g")).await.unwrap();
    names
        .iter()
        .filter_map(|p| p.file_name()?.to_str().map(String::from))
        .filter(|n| n.starts_with("snapshot"))
        .collect()
}

/// Three replicas of a stream that keeps 800 bytes, with snapshots sent in
/// chunks of 16 bytes; node 3 is away while 40 values are written and the
/// leader trims. Returns the hosts, the replicas, the leader's position and
/// where its log starts.
async fn behind_the_start(rt: &SimRuntime) -> (Vec<SimRuntime>, Vec<Replica<SimRuntime, Recorder>>, usize, u64) {
    let hosts: Vec<SimRuntime> = (1..=3).map(|id| rt.node(&format!("n{id}"))).collect();
    let mut rs = Vec::new();
    for id in 1..=3u64 {
        rs.push(open_member(&hosts[id as usize - 1], id).await);
    }
    let up = [true, true, false];
    rounds(&mut rs, &up, 80).await;
    let l = (0..2).find(|&i| rs[i].raft_ref().role() == lotse_raft::Role::Leader).expect("1 or 2 leads");
    for i in 0..40 {
        rs[l].propose(batch(1, &format!("value-{i:02}"))).unwrap();
        rounds(&mut rs, &up, 3).await;
    }
    let start = rs[l].retain(0).await.unwrap().expect("old segments go");
    (hosts, rs, l, start)
}

async fn open_member(host: &SimRuntime, id: u64) -> Replica<SimRuntime, Recorder> {
    let retention = Retention::Stream { ms: None, bytes: Some(800), compact: None };
    let options = ReplicaOptions { retention, ..ReplicaOptions::default() };
    // Without pre-vote, a node cut off campaigns (and so gives a transfer up).
    let cfg = Config { pre_vote: false, ..Config::new(id, vec![1, 2, 3]) };
    let mut r = Replica::open_with(host.clone(), "g", cfg, Recorder::default(), SMALL, options).await.unwrap();
    r.raft().set_snapshot_chunk_bytes(16);
    r
}

/// Rounds until node 3 is receiving a snapshot and has `bytes` of it.
async fn until_received(rs: &mut [Replica<SimRuntime, Recorder>], host: &SimRuntime, bytes: u64) {
    for _ in 0..400 {
        rounds(rs, &[true; 3], 1).await;
        // The chunks a node just took are written when it next processes.
        if rs[2].raft_ref().receiving_snapshot()
            && let Ok(f) = host.open(Path::new("g/snapshot.incoming"), OpenMode::Existing).await
            && f.size().await.unwrap() >= bytes
        {
            return;
        }
    }
    panic!("node 3 never received {bytes} bytes of a snapshot");
}

#[test]
fn a_snapshot_is_received_into_a_file_and_a_restart_starts_it_over() {
    Sim::new(27).run(|rt| async move {
        let (hosts, mut rs, l, start) = behind_the_start(&rt).await;
        // The leader keeps its snapshot and the boundaries above the cut in
        // files, nothing at or below it.
        let names = snapshot_files(&hosts[l]).await;
        assert!(names.contains(&"snapshot".to_string()), "{names:?}");
        for n in &names {
            if let Some(index) = n.strip_prefix("snapshot.").and_then(|n| n.strip_suffix(".boundary")) {
                assert!(index.parse::<u64>().unwrap() > start, "{n} is at or below the cut at {start}");
            } else {
                assert_eq!(n, "snapshot", "no other snapshot file: {names:?}");
            }
        }

        // Node 3 comes back: the chunks wait in a file of their own.
        until_received(&mut rs, &hosts[2], 48).await;
        assert_eq!(snapshot_files(&hosts[2]).await, ["snapshot.incoming"]);
        assert_eq!(rs[2].raft_ref().log().snapshot_index(), 0, "nothing installed before the end");

        // Cut off, node 3 campaigns and gives the transfer up: the chunks go.
        rounds(&mut rs, &[false, false, true], 40).await;
        assert!(!rs[2].raft_ref().receiving_snapshot());
        assert!(snapshot_files(&hosts[2]).await.is_empty(), "the abandoned chunks are gone");
        until_received(&mut rs, &hosts[2], 48).await;

        // A restart drops them too; the leader starts over and the transfer ends.
        rs[2] = open_member(&hosts[2], 3).await;
        assert!(snapshot_files(&hosts[2]).await.is_empty(), "the chunks are gone");
        rounds(&mut rs, &[true; 3], 600).await;
        let back = &rs[2];
        assert_eq!(back.raft_ref().log().snapshot_index(), start, "the snapshot where the leader's log starts");
        assert_eq!(kept(back).await, kept(&rs[l]).await, "the same data from the start on");
        assert_eq!(applied(back), applied(&rs[l]), "and the same state");
        let names = snapshot_files(&hosts[2]).await;
        assert!(
            names.contains(&"snapshot".to_string()) && !names.iter().any(|n| n.ends_with(".incoming")),
            "{names:?}"
        );
        // What was installed is what the replica starts from.
        let state = applied(back).iter().map(|s| s.to_string()).collect::<Vec<_>>();
        drop(rs);
        let mut again = open_member(&hosts[2], 3).await;
        again.raft().tick();
        assert_eq!(again.raft_ref().log().snapshot_index(), start);
        assert_eq!(applied(&again)[..], state[..applied(&again).len()], "the snapshot's state, then the log replayed");
    });
}

#[test]
fn a_snapshot_replaced_while_it_is_sent_goes_on_from_a_copy() {
    Sim::new(28).run(|rt| async move {
        let (hosts, mut rs, l, start) = behind_the_start(&rt).await;
        until_received(&mut rs, &hosts[2], 32).await;
        // The leader snapshots again while node 3 is part way through.
        for i in 40..44 {
            rs[l].propose(batch(1, &format!("value-{i:02}"))).unwrap();
            rounds(&mut rs, &[true; 3], 2).await;
        }
        assert!(rs[2].raft_ref().receiving_snapshot(), "still under way");
        let newer = rs[l].compact().await.unwrap();
        assert!(newer > start);
        let copy = format!("snapshot.{start}.sent");
        assert!(snapshot_files(&hosts[l]).await.contains(&copy), "the replaced snapshot is copied");
        // Node 3 installs the snapshot it began with; as the leader's core
        // forgot the entries after it, the newer one follows.
        let mut installed = Vec::new();
        for _ in 0..600 {
            rounds(&mut rs, &[true; 3], 1).await;
            let at = rs[2].raft_ref().log().snapshot_index();
            if at != 0 && installed.last() != Some(&at) {
                installed.push(at);
            }
        }
        assert_eq!(installed.first(), Some(&start), "the transfer ends with the snapshot it began: {installed:?}");
        assert_eq!(applied(&rs[2]), applied(&rs[l]));
        // Once no transfer needs it, the next snapshot removes the copy.
        rs[l].propose(batch(1, "value-44")).unwrap();
        rounds(&mut rs, &[true; 3], 5).await;
        rs[l].compact().await.unwrap();
        assert!(!snapshot_files(&hosts[l]).await.contains(&copy), "the copy goes");
    });
}

#[test]
fn a_snapshot_that_starts_over_replaces_the_chunks_of_another() {
    Sim::new(29).run(|rt| async move {
        let (hosts, mut rs, l, start) = behind_the_start(&rt).await;
        let file = read_file(&hosts[l], Path::new("g/snapshot")).await.unwrap().unwrap();
        let (meta, data) = decode_snapshot(file).unwrap();
        assert_eq!(meta.index, start);
        let term = rs[l].raft_ref().term();
        let leader = l as u64 + 1;
        let give = |meta: &SnapshotMeta, offset: usize, bytes: Bytes, done: bool| Message::Snapshot {
            term,
            meta: meta.clone(),
            offset: offset as u64,
            data: bytes,
            done,
            seq: 1,
        };
        // Part of another snapshot arrives, then the leader's starts over.
        let other = SnapshotMeta { term: meta.term + 1, ..meta.clone() };
        rs[2].raft().step(leader, give(&other, 0, Bytes::from_static(b"another snapshot's first bytes"), false));
        rs[2].process().await.unwrap();
        let half = data.len() / 2;
        rs[2].raft().step(leader, give(&meta, 0, data.slice(..half), false));
        rs[2].process().await.unwrap();
        rs[2].raft().step(leader, give(&meta, half, data.slice(half..), true));
        rs[2].process().await.unwrap();
        assert_eq!(rs[2].raft_ref().log().snapshot_index(), start);
        let installed = read_file(&hosts[2], Path::new("g/snapshot")).await.unwrap().unwrap();
        assert_eq!(decode_snapshot(installed).unwrap(), (meta, data), "exactly the leader's snapshot");
    });
}

#[test]
fn a_full_queue_refuses_only_a_batch_that_is_new_here() {
    Sim::new(7).run(|rt| async move {
        let cfg = Config::new(1, vec![1]);
        let mut r = Replica::open(rt.clone(), "g", cfg, Recorder::default(), LogConfig::default()).await.unwrap();
        elect(&mut r).await;
        let full = |_: &lotse_record::Batch| Err(ProposeError::QueueFull("full".to_string()));
        // Taken while there was room, in flight or committed: a retry is
        // answered as the original, never refused (ADR 0118).
        let a = r.propose(from_producer(7, 0, "a")).unwrap();
        let again = r.propose_admitted(from_producer(7, 0, "a"), full).unwrap();
        assert!(again.duplicate && again.last == a.last, "in flight: the original");
        r.process().await.unwrap();
        r.process().await.unwrap();
        let again = r.propose_admitted(from_producer(7, 0, "a"), full).unwrap();
        assert!(again.duplicate && again.last == a.last, "committed: the original");
        // A new batch is asked about, and refused.
        assert!(matches!(r.propose_admitted(from_producer(7, 1, "b"), full), Err(ProposeError::QueueFull(_))));
        // Refused for its sequence before it is asked: nothing changes.
        assert!(matches!(
            r.propose_admitted(from_producer(7, 5, "c"), full),
            Err(ProposeError::OutOfOrderSequence { expected: 1 })
        ));
        // With room, the refused batch's sequence is free.
        assert!(!r.propose(from_producer(7, 1, "b")).unwrap().duplicate);
    });
}

#[test]
fn the_oldest_record_is_the_first_data_batch_at_the_log_start() {
    Sim::new(8).run(|rt| async move {
        let cfg = Config::new(1, vec![1]);
        let mut r = Replica::open(rt.clone(), "g", cfg, Recorder::default(), LogConfig::default()).await.unwrap();
        r.look_at_oldest().await.unwrap();
        assert_eq!(r.oldest_timestamp_ms(), None, "an empty log");
        elect(&mut r).await;
        r.look_at_oldest().await.unwrap();
        assert_eq!(r.oldest_timestamp_ms(), None, "nothing but the leader's own entries");
        let mut stamped = BytesMut::from(&batch(2, "a")[..]);
        lotse_record::set_base_timestamp(&mut stamped, 1_000).unwrap();
        r.propose(stamped.freeze()).unwrap();
        let mut later = BytesMut::from(&batch(1, "b")[..]);
        lotse_record::set_base_timestamp(&mut later, 2_000).unwrap();
        r.propose(later.freeze()).unwrap();
        r.process().await.unwrap();
        r.process().await.unwrap();
        r.look_at_oldest().await.unwrap();
        assert_eq!(r.oldest_timestamp_ms(), Some(1_000), "the first data batch");
        // Looked at again only when the log changes, then from its start.
        r.look_at_oldest().await.unwrap();
        assert_eq!(r.oldest_timestamp_ms(), Some(1_000));
    });
}

/// The vote a replica sends, if any, in answer to a vote request.
async fn answer_vote(r: &mut Replica<SimRuntime, Recorder>, from: NodeId, term: u64) -> Option<bool> {
    r.step(from, Message::Vote { term, last_index: 0, last_term: 0, pre: false, transfer: true });
    let out = r.process().await.unwrap();
    out.messages.into_iter().find_map(|s| match s.msg {
        Message::VoteReply { granted, pre: false, .. } if s.to == from => Some(granted),
        _ => None,
    })
}

/// A hard state that changes only the vote is written: a replica that
/// already knows term 5 and then votes in it must find the vote after a power loss,
/// or it could vote for a second candidate and two leaders could share the
/// term.
#[test]
fn a_vote_in_a_term_it_already_knew_survives_a_power_loss() {
    Sim::new(1).run(|rt| async move {
        let open3 =
            || Replica::open(rt.clone(), "v", Config::new(1, vec![1, 2, 3]), Recorder::default(), LogConfig::default());
        let mut r = open3().await.unwrap();
        // Term 5 with no leader and no vote: the term alone changes.
        r.step(2, Message::AppendReply { term: 5, result: lotse_raft::AppendResult::Accepted { last: 0 }, seq: 0 });
        r.process().await.unwrap();
        assert_eq!(r.raft_ref().term(), 5);
        // A candidate in the same term: the vote alone changes.
        assert_eq!(answer_vote(&mut r, 3, 5).await, Some(true), "the first candidate of term 5 gets the vote");
        drop(r);
        rt.crash();
        let mut r = open3().await.unwrap();
        assert_eq!(r.raft_ref().term(), 5, "the term was on disk");
        assert_eq!(
            answer_vote(&mut r, 2, 5).await,
            Some(false),
            "after a power loss the replica voted again in term 5: its vote was not on disk"
        );
    });
}

async fn open_unsized(rt: &SimRuntime, dir: &str, retention: Retention) -> Replica<SimRuntime, Recorder> {
    let options = ReplicaOptions { retention, ..ReplicaOptions::default() };
    Replica::open_with(rt.clone(), dir, Config::new(1, vec![1]), Recorder::default(), LogConfig::default(), options)
        .await
        .unwrap()
}

#[test]
fn a_segment_closes_by_age() {
    Sim::new(60).run(|rt| async move {
        let retention = Retention::Stream { ms: None, bytes: None, compact: None };
        let mut r = open_unsized(&rt, "age", retention).await;
        r.set_segment_ms(Some(60_000));
        elect(&mut r).await;
        commit(&mut r, batch_at("a", 0)).await;
        r.retain(0).await.unwrap();
        r.retain(59_999).await.unwrap();
        assert_eq!(r.log().segment_count(), 1, "not old yet");
        r.retain(60_000).await.unwrap();
        assert_eq!(r.log().segment_count(), 2, "closed at its age");
        r.retain(200_000).await.unwrap();
        assert_eq!(r.log().segment_count(), 2, "an empty segment does not close");
    });
}

#[test]
fn an_aged_stream_is_cut_without_new_data() {
    Sim::new(61).run(|rt| async move {
        let retention = Retention::Stream { ms: Some(1_000), bytes: None, compact: None };
        let mut r = open_unsized(&rt, "aged", retention).await;
        r.set_segment_ms(Some(60_000));
        elect(&mut r).await;
        for i in 0..5 {
            commit(&mut r, batch_at(&format!("v{i}"), 0)).await;
        }
        let end = r.log().next_offset();
        assert_eq!(r.retain(0).await.unwrap(), None, "the active segment never goes");
        assert_eq!(r.retain(59_999).await.unwrap(), None, "not closed yet");
        // Closed by age and, its records long past their retention, gone in
        // the same pass: no new batch had to come.
        r.retain(60_000).await.unwrap().expect("the aged segment goes with no new data");
        assert_eq!(r.log().start_offset(), end);
        assert_eq!(r.log().segment_count(), 1);
        assert!(kept(&r).await.is_empty());
    });
}

#[test]
fn a_segment_aged_while_a_batch_waits_to_apply_is_cut_once_applied() {
    Sim::new(63).run(|rt| async move {
        let retention = Retention::Stream { ms: Some(1_000), bytes: None, compact: None };
        let mut r = open_unsized(&rt, "waiting", retention).await;
        r.set_segment_ms(Some(60_000));
        elect(&mut r).await;
        commit(&mut r, batch_at("v0", 0)).await;
        r.retain(0).await.unwrap();
        // The last batch is in the log but not applied when the segment's
        // age is reached: no boundary could be noted at a roll then, so the
        // segment stays open until it can be.
        r.propose(batch_at("v1", 0)).unwrap();
        r.process().await.unwrap();
        r.retain(60_000).await.unwrap();
        r.process().await.unwrap();
        let end = r.log().next_offset();
        // No new data comes; the stream still frees its space.
        r.retain(61_000).await.unwrap().expect("the aged segment goes once everything is applied");
        assert_eq!(r.log().start_offset(), end);
        assert!(kept(&r).await.is_empty());
    });
}

#[test]
fn no_roll_without_a_segment_age() {
    Sim::new(62).run(|rt| async move {
        let retention = Retention::Stream { ms: None, bytes: None, compact: None };
        let mut r = open_unsized(&rt, "never", retention).await;
        r.set_segment_ms(None);
        elect(&mut r).await;
        commit(&mut r, batch_at("a", 0)).await;
        r.retain(0).await.unwrap();
        r.retain(u64::MAX / 2).await.unwrap();
        assert_eq!(r.log().segment_count(), 1);
    });
}

/// Replica 1 of three, given entries of terms 1, 1, 3, 3, 4 by leader 2 and
/// told they are committed: a no-op of term 1 (offset 0), two records of
/// term 1 (1 and 2), a no-op of term 3 (3), a record of term 3 (4), a no-op
/// of term 4 (5).
async fn terms_1_1_3_3_4(rt: &SimRuntime) -> Replica<SimRuntime, Recorder> {
    let mut r =
        Replica::open(rt.clone(), "terms", Config::new(1, vec![1, 2, 3]), Recorder::default(), SMALL).await.unwrap();
    let noop =
        |index: u64, term: u64| Entry { first: index, last: index, term, kind: EntryKind::Noop, data: Bytes::new() };
    let data = |first: u64, records: usize, term: u64| Entry {
        first,
        last: first + records as u64 - 1,
        term,
        kind: EntryKind::Normal,
        data: batch(records, "x"),
    };
    let entries = vec![noop(1, 1), data(2, 2, 1), noop(4, 3), data(5, 1, 3), noop(6, 4)];
    r.step(2, Message::Append { term: 4, prev_index: 0, prev_term: 0, entries, commit: 6, seq: 1 });
    r.process().await.unwrap();
    r.process().await.unwrap();
    assert_eq!((r.raft_ref().last_index(), r.applied()), (6, 6));
    r
}

#[test]
fn end_offset_for_term_names_the_term_s_last_offset() {
    Sim::new(70).run(|rt| async move {
        let r = terms_1_1_3_3_4(&rt).await;
        // Kafka's OffsetForLeaderEpoch: the largest term at most the one
        // asked for, and the offset after its last entry.
        assert_eq!(r.end_offset_for_term(1).await.unwrap(), Some((1, 3)));
        assert_eq!(r.end_offset_for_term(2).await.unwrap(), Some((1, 3)), "term 2 has no entries: term 1's end");
        assert_eq!(r.end_offset_for_term(3).await.unwrap(), Some((3, 5)));
        assert_eq!(r.end_offset_for_term(4).await.unwrap(), Some((4, 6)), "the last term ends at the log's end");
        assert_eq!(r.end_offset_for_term(5).await.unwrap(), Some((4, 6)));
        assert_eq!(r.end_offset_for_term(0).await.unwrap(), None, "no term 0");
    });
}

/// The core forgets terms below its snapshot; the log keeps the batches and
/// their terms until retention takes them, and a consumer may still be
/// reading there.
#[test]
fn end_offset_for_term_reads_the_log_below_the_snapshot() {
    Sim::new(71).run(|rt| async move {
        let mut r = terms_1_1_3_3_4(&rt).await;
        assert_eq!(r.compact().await.unwrap(), 6);
        assert_eq!(r.raft_ref().log().snapshot_term(), 4);
        assert_eq!(r.log().start_offset(), 0, "the log still holds every batch");
        assert_eq!(r.end_offset_for_term(1).await.unwrap(), Some((1, 3)));
        assert_eq!(r.end_offset_for_term(2).await.unwrap(), Some((1, 3)));
        assert_eq!(r.end_offset_for_term(3).await.unwrap(), Some((3, 5)));
        assert_eq!(r.end_offset_for_term(4).await.unwrap(), Some((4, 6)));
        assert_eq!(r.end_offset_for_term(9).await.unwrap(), Some((4, 6)));
    });
}

/// Below every term the log holds, the answer is the term asked for and the
/// log's start, as Kafka's leader answers an epoch older than its cache: a
/// consumer whose position is the log start goes on from there instead of
/// starting over.
#[test]
fn a_term_below_every_term_held_ends_where_the_log_starts() {
    Sim::new(72).run(|rt| async move {
        let mut r =
            Replica::open(rt.clone(), "late", Config::new(1, vec![1, 2, 3]), Recorder::default(), SMALL).await.unwrap();
        let entries = vec![
            Entry { first: 1, last: 1, term: 3, kind: EntryKind::Noop, data: Bytes::new() },
            Entry { first: 2, last: 2, term: 3, kind: EntryKind::Normal, data: batch(1, "x") },
        ];
        r.step(2, Message::Append { term: 3, prev_index: 0, prev_term: 0, entries, commit: 2, seq: 1 });
        r.process().await.unwrap();
        r.process().await.unwrap();
        assert_eq!(r.end_offset_for_term(2).await.unwrap(), Some((2, 0)));
        assert_eq!(r.end_offset_for_term(3).await.unwrap(), Some((3, 2)));
        r.compact().await.unwrap();
        assert_eq!(r.end_offset_for_term(2).await.unwrap(), Some((2, 0)), "and below the snapshot too");
    });
}

/// A one-record batch exactly `len` bytes long, header included.
fn batch_of_len(len: usize) -> Bytes {
    let mut value = len - lotse_record::HEADER_LEN - 16;
    loop {
        let mut b = BatchBuilder::new(BatchOptions::default());
        b.push(0, None, Some(&vec![b'x'; value]), &[]);
        let bytes = b.finish_within(lotse_record::BATCH_LEN_CEILING).unwrap();
        match bytes.len().cmp(&len) {
            std::cmp::Ordering::Equal => return bytes,
            std::cmp::Ordering::Less => value += len - bytes.len(),
            std::cmp::Ordering::Greater => value -= bytes.len() - len,
        }
    }
}

#[test]
fn an_entry_of_the_cluster_limit_replicates_and_snapshots() {
    Sim::new(41).run(|rt| async move {
        let limit = 4 << 20;
        let retention = Retention::Stream { ms: None, bytes: Some(800), compact: None };
        let mut rs = Vec::new();
        for id in 1..=3u64 {
            let options = ReplicaOptions { retention, ..ReplicaOptions::default() };
            let cfg = Config::new(id, vec![1, 2, 3]);
            rs.push(
                Replica::open_with(rt.node(&format!("n{id}")), "g", cfg, Recorder::default(), SMALL, options)
                    .await
                    .unwrap(),
            );
        }
        // Node 3 is away while the others write and trim.
        let up = [true, true, false];
        rounds(&mut rs, &up, 80).await;
        let l = (0..2).find(|&i| rs[i].raft_ref().role() == lotse_raft::Role::Leader).expect("1 or 2 leads");
        // Until told otherwise a replica keeps to 1 MiB, the limit before 0.5.
        let at_limit = batch_of_len(limit);
        let legacy = batch_of_len(lotse_record::LEGACY_MAX_BATCH_LEN + 1);
        assert!(matches!(rs[l].propose(legacy), Err(ProposeError::TooLarge { .. })));
        assert!(rs[l].propose(batch_of_len(lotse_record::LEGACY_MAX_BATCH_LEN)).is_ok());
        rs[l].set_batch_limit(limit);
        assert!(matches!(rs[l].propose(batch_of_len(limit + 1)), Err(ProposeError::TooLarge { .. })));
        rs[l].propose(at_limit).unwrap();
        rounds(&mut rs, &up, 10).await;
        let f = 1 - l;
        assert_eq!(rs[f].state_machine().0.len(), 2, "the follower applied both large entries");
        assert!(rs[f].state_machine().0[1].len() > limit - 100, "with its whole value");
        assert_eq!(rs[f].state_machine().0, rs[l].state_machine().0);
        for i in 0..20 {
            rs[l].propose(batch(1, &format!("value-{i:02}"))).unwrap();
            rounds(&mut rs, &up, 3).await;
        }
        let start = rs[l].retain(0).await.unwrap().expect("old segments go");
        assert!(rs[l].log().start_offset() > 2, "the large entries are below the cut");

        // Node 3 comes back with nothing: a snapshot of more than 4 MiB of
        // state, in chunks, then the rest.
        rounds(&mut rs, &[true, true, true], 200).await;
        let back = &rs[2];
        assert_eq!(back.raft_ref().log().snapshot_index(), start);
        assert_eq!(back.log().next_offset(), rs[l].log().next_offset());
        assert_eq!(applied(back), applied(&rs[l]), "the same state, the large values included");
    });
}

#[test]
fn a_retry_of_a_batch_taken_is_a_duplicate_under_a_lower_limit() {
    Sim::new(42).run(|rt| async move {
        let mut r = open(&rt).await;
        elect(&mut r).await;
        r.set_batch_limit(4 << 20);
        let mut b = BatchBuilder::new(BatchOptions { producer_id: 9, base_sequence: 0, ..Default::default() });
        b.push(0, None, Some(&vec![b'x'; 2 << 20]), &[]);
        let big = b.finish_within(4 << 20).unwrap();
        let first = commit(&mut r, big.clone()).await;
        // The cluster file now says less, and the node restarted: the retry
        // is still the batch taken, not one refused.
        r.set_batch_limit(lotse_record::LEGACY_MAX_BATCH_LEN);
        let again = r.propose(big).unwrap();
        assert!(again.duplicate, "{again:?}");
        assert_eq!((again.first, again.last), (first.first, first.last));
    });
}

/// The node's ADR 0116 view of `r`'s group at `now`, as the node loop takes
/// it every round (`node::current_voters`): the other voters heard within an
/// election timeout that caught up within `max_lag`.
fn current_of(
    r: &Replica<SimRuntime, Recorder>,
    samples: &mut crate::node::CommitSamples,
    now: lotse_rt::Instant,
    max_lag: std::time::Duration,
) -> BTreeSet<NodeId> {
    let raft = r.raft_ref();
    let progress: Vec<_> = raft
        .membership()
        .voters
        .iter()
        .filter(|v| **v != raft.id())
        .filter_map(|v| raft.voter_progress(*v).map(|p| (*v, p)))
        .collect();
    crate::node::current_voters(samples, raft.commit(), progress, now, max_lag)
}

/// [`rounds`], but node `starved + 1` gets no appends that carry entries:
/// it answers heartbeats, so its leader hears it, and falls behind.
async fn rounds_starving(rs: &mut [Replica<SimRuntime, Recorder>], starved: usize, n: usize) {
    for _ in 0..n {
        let mut mail = Vec::new();
        for (i, r) in rs.iter_mut().enumerate() {
            r.raft().tick();
            for s in r.process().await.unwrap().messages {
                mail.push((i as u64 + 1, s.to, s.msg));
            }
        }
        for (from, to, msg) in mail {
            let carries = matches!(&msg, Message::Append { entries, .. } if !entries.is_empty());
            if !(carries && to as usize - 1 == starved) {
                rs[to as usize - 1].raft().step(from, msg);
            }
        }
    }
}

#[test]
fn in_sync_counts_voters_heard_and_caught_up() {
    Sim::new(43).run(|rt| async move {
        // Three voters and a learner (node 4), which never counts.
        let mut rs = Vec::new();
        for id in 1..=4u64 {
            let cfg = Config::new(id, if id == 4 { Vec::new() } else { vec![1, 2, 3] });
            let host = rt.node(&format!("n{id}"));
            let options = ReplicaOptions::default();
            rs.push(Replica::open_with(host, "g", cfg, Recorder::default(), SMALL, options).await.unwrap());
        }
        let all = [true; 4];
        rounds(&mut rs, &all, 80).await;
        let l = (0..3).find(|&i| rs[i].raft_ref().role() == lotse_raft::Role::Leader).expect("a voter leads");
        rs[l].raft().propose_membership([1, 2, 3].into(), [4].into()).unwrap();
        rounds(&mut rs, &all, 20).await;
        assert!(rs[l].raft_ref().responsive().unwrap().contains(&4), "the learner answers");
        // Time as the node loop sees it: a millisecond a round, a lag limit of ten.
        let max_lag = std::time::Duration::from_millis(10);
        let mut samples = crate::node::CommitSamples::default();
        let mut clock = rt.now();
        let mut current = |r: &Replica<SimRuntime, Recorder>| {
            clock = clock + std::time::Duration::from_millis(1);
            current_of(r, &mut samples, clock, max_lag)
        };
        let c = current(&rs[l]);
        assert_eq!(rs[l].in_sync(Some(&c)), 3, "every voter, the leader included, the learner not");
        let voters: BTreeSet<NodeId> = [1, 2, 3].into();
        assert_eq!(rs[l].in_sync_voters(Some(&c)), Some(voters.clone()));
        assert_eq!(rs[l].in_sync(None), 1, "the leader alone without a view of the others");
        for (i, r) in rs.iter().enumerate().filter(|(i, _)| *i != l) {
            assert_eq!((r.in_sync(Some(&c)), r.in_sync_voters(Some(&c))), (0, None), "node {} is no leader", i + 1);
        }

        // A follower goes away: it counts until an election timeout (ten
        // ticks) has passed since its last answer, then no more.
        let f = (0..3).find(|&i| i != l).unwrap();
        let f_id = f as u64 + 1;
        let mut up = all;
        up[f] = false;
        rounds(&mut rs, &up, 5).await;
        assert_eq!(rs[l].in_sync(Some(&current(&rs[l]))), 3, "not yet an election timeout");
        rounds(&mut rs, &up, 10).await;
        assert_eq!(rs[l].raft_ref().role(), lotse_raft::Role::Leader, "two of three still lead");
        let c = current(&rs[l]);
        assert_eq!(rs[l].in_sync(Some(&c)), 2);
        assert!(!rs[l].in_sync_voters(Some(&c)).unwrap().contains(&f_id));
        rounds(&mut rs, &all, 5).await;
        assert_eq!(rs[l].in_sync(Some(&current(&rs[l]))), 3, "back, it counts once it answers");

        // Heard but behind: it answers heartbeats while the others commit
        // on without it, for longer than the lag limit.
        for i in 0..20 {
            rs[l].propose(batch(1, &format!("v{i}"))).unwrap();
            rounds_starving(&mut rs, f, 1).await;
            current(&rs[l]);
        }
        // The last one reaches the other follower.
        rounds_starving(&mut rs, f, 3).await;
        assert!(rs[l].raft_ref().responsive().unwrap().contains(&f_id), "heard");
        assert!(rs[l].raft_ref().voter_progress(f_id).unwrap().matched < rs[l].raft_ref().commit(), "behind");
        let c = current(&rs[l]);
        assert_eq!(rs[l].in_sync(Some(&c)), 2, "heard but behind is not in sync");
        assert!(!rs[l].in_sync_voters(Some(&c)).unwrap().contains(&f_id));
        // The copies of the last batch: the leader and the other follower.
        let last = rs[l].raft_ref().last_index();
        assert_eq!(rs[l].copies(last), Some(2));
        assert_eq!(rs[f].copies(last), None, "only a leader counts");
        // Caught up (once its leader sends again the append it lost), it is
        // in sync again and holds the batch.
        rounds(&mut rs, &all, 40).await;
        assert_eq!(rs[l].in_sync(Some(&current(&rs[l]))), 3);
        assert_eq!(rs[l].copies(last), Some(3));

        // A joint change that removes the leader: the copies that count are
        // the incoming voters', so it no longer counts itself.
        let incoming: BTreeSet<NodeId> = [1, 2, 3, 4].into_iter().filter(|v| *v != l as u64 + 1).collect();
        rs[l].raft().propose_membership(incoming.clone(), BTreeSet::new()).unwrap();
        let c = current(&rs[l]);
        assert!(!rs[l].raft_ref().membership().outgoing.is_empty(), "joint");
        let in_sync = rs[l].in_sync_voters(Some(&incoming)).unwrap();
        assert!(!in_sync.contains(&(l as u64 + 1)), "a leader only in the outgoing set: {in_sync:?}");
        assert!(in_sync.is_subset(&incoming));
        assert_eq!(rs[l].in_sync(Some(&c)), rs[l].in_sync_voters(Some(&c)).unwrap().len());

        // The gate: fewer in sync than asked for refuses, as many passes.
        assert!(enough_in_sync(3, 3).is_ok());
        assert!(matches!(enough_in_sync(2, 3), Err(ProposeError::NotEnoughReplicas { in_sync: 2, min: 3 })));
    });
}

#[test]
fn a_retry_of_a_batch_taken_is_a_duplicate_without_enough_in_sync() {
    Sim::new(44).run(|rt| async move {
        let mut r = open(&rt).await;
        elect(&mut r).await;
        let b = idempotent(0, "a");
        let first = commit(&mut r, b.clone()).await;
        // One voter, and a stream that asks for two: new data is refused,
        // the retry of what was taken is still the batch taken.
        let need = |_: &Batch| enough_in_sync(1, 2);
        let again = r.propose_admitted(b, need).unwrap();
        assert!(again.duplicate, "{again:?}");
        assert_eq!((again.first, again.last), (first.first, first.last));
        let refused = r.propose_admitted(idempotent(1, "b"), need);
        assert!(matches!(refused, Err(ProposeError::NotEnoughReplicas { in_sync: 1, min: 2 })), "{refused:?}");
    });
}

/// Commits a log-start batch at `offset` through `r`, the only replica.
async fn delete_below(r: &mut Replica<SimRuntime, Recorder>, offset: u64) {
    r.propose_internal(lotse_record::log_start_batch(offset).unwrap()).unwrap();
    r.process().await.unwrap();
    r.process().await.unwrap();
}

#[test]
fn a_log_start_batch_raises_the_start_on_apply() {
    Sim::new(41).run(|rt| async move {
        let retention = Retention::Stream { ms: None, bytes: None, compact: None };
        let mut r = open_kept(&rt, "s", retention, false).await;
        elect(&mut r).await;
        for i in 0..6 {
            commit(&mut r, batch(1, &format!("v{i}"))).await;
        }
        let physical = r.log().start_offset();
        assert_eq!(r.log_start(), physical, "no logical start yet");
        // Proposed, not applied: readers honour it at once, retention not yet.
        r.propose_internal(lotse_record::log_start_batch(4).unwrap()).unwrap();
        assert_eq!((r.log_start(), r.logical_log_start()), (4, 0));
        r.process().await.unwrap();
        r.process().await.unwrap();
        assert_eq!((r.log_start(), r.logical_log_start()), (4, 4));
        assert_eq!(r.log().start_offset(), physical, "nothing is cut by the batch itself");
        assert_eq!(applied(&r), ["v0", "v1", "v2", "v3", "v4", "v5"], "the state machine never sees it");
    });
}

#[test]
fn a_log_start_never_moves_back() {
    Sim::new(42).run(|rt| async move {
        let retention = Retention::Stream { ms: None, bytes: None, compact: None };
        let mut r = open_kept(&rt, "s", retention, false).await;
        elect(&mut r).await;
        for i in 0..6 {
            commit(&mut r, batch(1, &format!("v{i}"))).await;
        }
        delete_below(&mut r, 5).await;
        delete_below(&mut r, 2).await;
        assert_eq!(r.log_start(), 5, "a lower start written later changes nothing");
        drop(r);
        rt.crash();
        let mut r = open_kept(&rt, "s", retention, false).await;
        elect(&mut r).await;
        assert_eq!(r.log_start(), 5, "nor when the log is applied again");
    });
}

#[test]
fn a_log_start_survives_restart_and_snapshot_install() {
    Sim::new(43).run(|rt| async move {
        let retention = Retention::Stream { ms: None, bytes: Some(800), compact: None };
        let hosts: Vec<SimRuntime> = (1..=3).map(|id| rt.node(&format!("n{id}"))).collect();
        let mut rs = Vec::new();
        for id in 1..=3u64 {
            let options = ReplicaOptions { retention, ..ReplicaOptions::default() };
            let cfg = Config::new(id, vec![1, 2, 3]);
            let host = hosts[id as usize - 1].clone();
            rs.push(Replica::open_with(host, "g", cfg, Recorder::default(), SMALL, options).await.unwrap());
        }
        // Node 3 is away while the others write, delete and trim.
        let up = [true, true, false];
        rounds(&mut rs, &up, 80).await;
        let l = (0..2).find(|&i| rs[i].raft_ref().role() == lotse_raft::Role::Leader).expect("1 or 2 leads");
        for i in 0..20 {
            rs[l].propose(batch(1, &format!("value-{i:02}"))).unwrap();
            rounds(&mut rs, &up, 3).await;
        }
        let deleted = rs[l].raft_ref().commit() - 3;
        let at = rs[l].propose_internal(lotse_record::log_start_batch(deleted).unwrap()).unwrap().last;
        rounds(&mut rs, &up, 10).await;
        for r in &rs[..2] {
            assert_eq!(r.logical_log_start(), deleted, "the leader and its follower each applied it");
        }
        for i in 20..40 {
            rs[l].propose(batch(1, &format!("value-{i:02}"))).unwrap();
            rounds(&mut rs, &up, 3).await;
        }
        let start = rs[l].retain(0).await.unwrap().expect("old segments go");
        assert!(start > deleted, "the snapshot is taken after the batch applied");
        assert_eq!(rs[l].logical_log_start(), deleted);
        // Node 3 comes back with nothing and installs the snapshot, which
        // carries the logical start: the batch itself is below it.
        rounds(&mut rs, &[true, true, true], 80).await;
        assert_eq!(rs[2].raft_ref().log().snapshot_index(), start, "node 3 installed the snapshot");
        assert_eq!(rs[2].logical_log_start(), deleted, "the logical start came with it");
        // Restarted, a replica reads it from its own snapshot.
        let follower = if l == 0 { 1 } else { 0 };
        rs[follower].retain(0).await.unwrap();
        assert!(rs[follower].raft_ref().log().snapshot_index() >= at, "its snapshot holds the batch");
        let host = hosts[follower].clone();
        drop(rs);
        let options = ReplicaOptions { retention, ..ReplicaOptions::default() };
        let cfg = Config::new(follower as u64 + 1, vec![1, 2, 3]);
        let again = Replica::open_with(host, "g", cfg, Recorder::default(), SMALL, options).await.unwrap();
        assert_eq!(again.logical_log_start(), deleted, "read back from the snapshot");
    });
}

#[test]
fn segments_wholly_below_the_log_start_go_at_the_next_boundary() {
    Sim::new(44).run(|rt| async move {
        let retention = Retention::Stream { ms: None, bytes: None, compact: None };
        let mut r = open_kept(&rt, "s", retention, false).await;
        elect(&mut r).await;
        for i in 0..40 {
            commit(&mut r, batch(1, &format!("value-{i:02}"))).await;
        }
        assert!(r.log().segment_count() > 4);
        assert_eq!(r.retain(0).await.unwrap(), None, "nothing goes without a reason");
        // A start inside a segment: the segments before it go, not that one.
        let inside = r.log().segments().nth(2).map(|s| s.base_offset + 1).unwrap();
        delete_below(&mut r, inside).await;
        let cut = r.retain(0).await.unwrap().expect("whole segments go");
        assert!(cut <= inside, "never past the start: {cut} {inside}");
        assert_eq!(r.log().start_offset(), r.log().segments().next().unwrap().base_offset);
        assert!(r.log().segments().next().unwrap().next_offset > inside, "the segment holding the start stays");
        assert_eq!(r.log_start(), inside);
        assert_eq!(r.retain(0).await.unwrap(), None, "nothing more to go");
    });
}

#[test]
fn a_leader_stamps_its_records_of_offsets_with_the_time_given() {
    use crate::offsets_topic::{OffsetsRecord, offsets_topic_record};
    Sim::new(7).run(|rt| async move {
        let mut r = open(&rt).await;
        elect(&mut r).await;
        let enable = OffsetsRecord::Enable { tenant: "default".into(), incarnation: 0 };
        r.propose_internal(offsets_topic_record(&enable)).unwrap();
        let committed = crate::groups::Committed { offset: 1, leader_term: 1, metadata: None };
        r.set_record_time(Some(5_000));
        r.propose_internal(crate::groups::offsets_record("g", &[((7, 0), committed)]).unwrap()).unwrap();
        r.process().await.unwrap();
        r.process().await.unwrap();
        let times: Vec<i64> = r.coordinator().dirty().keys.values().map(|d| d.time_ms).collect();
        assert_eq!(times, [5_000]);
    });
}
