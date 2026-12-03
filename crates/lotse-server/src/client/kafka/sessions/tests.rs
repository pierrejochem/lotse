use lotse_kafka::messages::fetch_request::FetchPartition;

use super::*;
use crate::auth::Principal;

fn user(name: &str) -> Owner {
    Owner::new("payments", &Principal::User { name: name.into(), groups: vec!["g".into()] })
}

fn part(topic: &str, partition: i32, fetch_offset: i64) -> (Topic, FetchPartition) {
    (Topic::Name(topic.into()), FetchPartition { partition, fetch_offset, ..Default::default() })
}

fn changes(owner: &Owner, version: i16, wanted: Vec<(Topic, FetchPartition)>, forgotten: Vec<Key>) -> FetchChanges {
    FetchChanges { owner: owner.clone(), version, wanted, forgotten, now: Instant::ZERO }
}

/// `n` seconds on the runtime's clock.
fn secs(n: u64) -> Instant {
    Instant::ZERO + Duration::from_secs(n)
}

/// An incremental fetch at `now` that names nothing.
fn nothing_at(owner: &Owner, now: Instant) -> FetchChanges {
    FetchChanges { now, ..changes(owner, 12, Vec::new(), Vec::new()) }
}

/// A full fetch at `now` asking for a session of one partition; the answer's session id.
fn try_open_at(s: &mut FetchSessions, owner: &Owner, now: Instant, draw: &mut dyn FnMut() -> u64) -> i32 {
    let full = FetchChanges { now, ..changes(owner, 12, vec![part("a", 0, 0)], Vec::new()) };
    let applied = s.apply(0, 0, &full, draw).unwrap();
    let answered = s.answered(&applied.view, &[sent("a", 0, 10, true)]);
    assert_eq!((answered.error, answered.include.as_slice()), (0, &[true][..]), "a full answer, whatever comes");
    answered.session_id
}

/// What a partition's answer says, for [`FetchSessions::answered`].
fn sent(topic: &str, partition: i32, hw: i64, records: bool) -> Sent {
    Sent {
        key: (Topic::Name(topic.into()), partition),
        high_watermark: hw,
        last_stable_offset: hw,
        log_start_offset: 0,
        records,
        error: 0,
        preferred_replica: false,
    }
}

/// Ids drawn in order from 1, as a runtime's random source would hand them out.
fn counter() -> impl FnMut() -> u64 {
    let mut n = 0u64;
    move || {
        n += 1;
        n
    }
}

/// A session of `owner` over `wanted`, made by a full fetch and its answer; its id.
fn open(
    s: &mut FetchSessions,
    owner: &Owner,
    wanted: Vec<(Topic, FetchPartition)>,
    draw: &mut dyn FnMut() -> u64,
) -> i32 {
    let sents: Vec<Sent> =
        wanted.iter().map(|(t, p)| Sent { key: (t.clone(), p.partition), ..sent("", 0, 10, true) }).collect();
    let applied = s.apply(0, 0, &changes(owner, 12, wanted, Vec::new()), draw).unwrap();
    assert!(matches!(applied.view, SessionView::Create { .. }), "a full fetch with epoch 0 asks for a session");
    let answered = s.answered(&applied.view, &sents);
    assert_ne!(answered.session_id, 0, "a session was made");
    assert_eq!(answered.error, 0);
    assert!(answered.include.iter().all(|i| *i), "a full answer names every partition");
    answered.session_id
}

fn offsets(fetch: &[(Topic, FetchPartition)]) -> Vec<(String, i32, i64)> {
    fetch
        .iter()
        .map(|(t, p)| {
            let Topic::Name(n) = t else { panic!("by name") };
            (n.clone(), p.partition, p.fetch_offset)
        })
        .collect()
}

#[test]
fn an_incremental_fetch_names_only_partitions_with_news() {
    let mut s = FetchSessions::default();
    let alice = user("alice");
    let mut draw = counter();
    let id = open(&mut s, &alice, vec![part("a", 0, 5), part("a", 1, 7), part("b", 0, 9)], &mut draw);

    // An incremental fetch that names nothing fetches every partition at its last offset.
    let applied = s.apply(id, 1, &changes(&alice, 12, Vec::new(), Vec::new()), &mut draw).unwrap();
    assert_eq!(offsets(&applied.fetch), [("a".into(), 0, 5), ("a".into(), 1, 7), ("b".into(), 0, 9)]);
    // a-0 has records, a-1 nothing new, b-0 a new high watermark.
    let answered =
        s.answered(&applied.view, &[sent("a", 0, 10, true), sent("a", 1, 10, false), sent("b", 0, 11, false)]);
    assert_eq!((answered.session_id, answered.error), (id, 0));
    assert_eq!(answered.include, [true, false, true]);

    // A changed offset, a new partition and a forgotten one.
    let applied = s
        .apply(
            id,
            2,
            &changes(&alice, 12, vec![part("a", 1, 8), part("c", 0, 0)], vec![(Topic::Name("b".into()), 0)]),
            &mut draw,
        )
        .unwrap();
    // a-0 had records last time, so it goes behind the others, as Kafka's broker rotates them.
    assert_eq!(offsets(&applied.fetch), [("a".into(), 1, 8), ("a".into(), 0, 5), ("c".into(), 0, 0)]);
    let mut lso = sent("a", 1, 10, false);
    lso.last_stable_offset = 9;
    let mut start = sent("a", 0, 10, false);
    start.log_start_offset = 3;
    let answered = s.answered(&applied.view, &[lso, start, sent("c", 0, -1, false)]);
    assert_eq!(answered.include, [true, true, true], "a new last stable offset, log start, and a new partition");

    // Nothing new anywhere: nothing named. Then an error: named, and named again once it clears.
    let applied = s.apply(id, 3, &changes(&alice, 12, Vec::new(), Vec::new()), &mut draw).unwrap();
    let mut lso = sent("a", 1, 10, false);
    lso.last_stable_offset = 9;
    let mut start = sent("a", 0, 10, false);
    start.log_start_offset = 3;
    let answered = s.answered(&applied.view, &[lso.clone(), start.clone(), sent("c", 0, -1, false)]);
    assert_eq!(answered.include, [false, false, false]);
    let applied = s.apply(id, 4, &changes(&alice, 12, Vec::new(), Vec::new()), &mut draw).unwrap();
    let mut failed = start.clone();
    // The same positions as last said, so only the error makes it news.
    failed.error = 6;
    let answered = s.answered(&applied.view, &[lso.clone(), failed, sent("c", 0, -1, false)]);
    assert_eq!(answered.include, [false, true, false], "an error is always named");
    let applied = s.apply(id, 5, &changes(&alice, 12, Vec::new(), Vec::new()), &mut draw).unwrap();
    let answered = s.answered(&applied.view, &[lso, start, sent("c", 0, -1, false)]);
    assert_eq!(answered.include, [false, true, false], "the partition is named again once the error is gone");
    let mut preferred = sent("c", 0, -1, false);
    preferred.preferred_replica = true;
    let applied = s.apply(id, 6, &changes(&alice, 12, Vec::new(), Vec::new()), &mut draw).unwrap();
    let answered = s.answered(&applied.view, &[sent("a", 1, 10, false), sent("a", 0, 10, false), preferred]);
    assert!(answered.include[2], "a preferred read replica is always named");

    // Forgetting every partition ends the session.
    let all = vec![(Topic::Name("a".into()), 0), (Topic::Name("a".into()), 1), (Topic::Name("c".into()), 0)];
    let applied = s.apply(id, 7, &changes(&alice, 12, Vec::new(), all), &mut draw).unwrap();
    assert!(matches!(applied.view, SessionView::None));
    assert_eq!(s.apply(id, 8, &changes(&alice, 12, Vec::new(), Vec::new()), &mut draw).unwrap_err(), NOT_FOUND);
}

#[test]
fn a_wrong_epoch_is_refused() {
    let mut s = FetchSessions::default();
    let alice = user("alice");
    let mut draw = counter();
    let id = open(&mut s, &alice, vec![part("a", 0, 0)], &mut draw);
    let none = || changes(&alice, 12, Vec::new(), Vec::new());

    assert_eq!(s.apply(id, 2, &none(), &mut draw).unwrap_err(), INVALID_EPOCH, "ahead");
    let first = s.apply(id, 1, &none(), &mut draw).unwrap();
    assert_eq!(s.apply(id, 1, &none(), &mut draw).unwrap_err(), INVALID_EPOCH, "a repeat of the last epoch");
    // A later request moved the session on before the first was answered: the first answer is refused.
    let second = s.apply(id, 2, &none(), &mut draw).unwrap();
    let answered = s.answered(&first.view, &[sent("a", 0, 10, true)]);
    assert_eq!((answered.error, answered.include.as_slice()), (INVALID_EPOCH, &[false][..]));
    assert_eq!(s.answered(&second.view, &[sent("a", 0, 10, true)]).error, 0);
    // The epoch wraps from i32::MAX to 1, as Kafka's does.
    s.sessions.get_mut(&id).unwrap().epoch = i32::MAX;
    s.apply(id, i32::MAX, &none(), &mut draw).unwrap();
    s.apply(id, 1, &none(), &mut draw).unwrap();

    // A session made by name cannot go on by topic id, nor the other way.
    assert_eq!(s.apply(id, 2, &changes(&alice, 13, Vec::new(), Vec::new()), &mut draw).unwrap_err(), TOPIC_ID_ERROR);
    let by_id = s.apply(
        0,
        0,
        &changes(&alice, 13, vec![(Topic::Id([7; 16]), FetchPartition::default())], Vec::new()),
        &mut draw,
    );
    let by_id = s.answered(&by_id.unwrap().view, &[Sent { key: (Topic::Id([7; 16]), 0), ..sent("", 0, 1, false) }]);
    assert_eq!(s.apply(by_id.session_id, 1, &none(), &mut draw).unwrap_err(), TOPIC_ID_ERROR);

    // Epoch −1 closes the session it names and opens none; so does a new full fetch with epoch 0.
    let closing = s.apply(id, -1, &changes(&alice, 12, vec![part("a", 0, 0)], Vec::new()), &mut draw).unwrap();
    assert!(matches!(closing.view, SessionView::None));
    assert_eq!(s.answered(&closing.view, &[sent("a", 0, 10, true)]).session_id, 0, "no session");
    assert_eq!(s.apply(id, 2, &none(), &mut draw).unwrap_err(), NOT_FOUND);
    let other = open(&mut s, &alice, vec![part("a", 0, 0)], &mut draw);
    s.apply(other, 0, &changes(&alice, 12, vec![part("a", 0, 0)], Vec::new()), &mut draw).unwrap();
    assert_eq!(s.apply(other, 1, &none(), &mut draw).unwrap_err(), NOT_FOUND);
    // A full fetch of nothing would only take a place: none is made.
    let empty = s.apply(0, 0, &changes(&alice, 12, Vec::new(), Vec::new()), &mut draw).unwrap();
    assert!(matches!(empty.view, SessionView::None));
    // Before version 7 a fetch has no session fields, and none is made.
    let old = s.apply(0, 0, &changes(&alice, 6, vec![part("a", 0, 0)], Vec::new()), &mut draw).unwrap();
    assert!(matches!(old.view, SessionView::None));
}

#[test]
fn the_oldest_session_goes_first() {
    let mut s = FetchSessions::default();
    let alice = user("alice");
    let mut draw = counter();
    let ids: Vec<i32> = (0..MAX_FETCH_SESSIONS).map(|_| try_open_at(&mut s, &alice, secs(0), &mut draw)).collect();
    assert!(ids.iter().all(|id| *id != 0));
    // The first one is used again; the others stay idle.
    s.apply(ids[0], 1, &nothing_at(&alice, secs(60)), &mut draw).unwrap();
    // Past the window the session idle longest goes for a new one.
    let newest = try_open_at(&mut s, &alice, secs(130), &mut draw);
    assert_ne!(newest, 0);
    assert_eq!(s.sessions.len(), MAX_FETCH_SESSIONS);
    let at = secs(131);
    assert_eq!(s.apply(ids[1], 1, &nothing_at(&alice, at), &mut draw).unwrap_err(), NOT_FOUND, "the oldest went");
    s.apply(ids[0], 2, &nothing_at(&alice, at), &mut draw).expect("the one used again stays");
    s.apply(ids[2], 1, &nothing_at(&alice, at), &mut draw).expect("the others stay");
    s.apply(newest, 1, &nothing_at(&alice, at), &mut draw).expect("the new one is there");
}

#[test]
fn with_nothing_idle_long_enough_a_new_fetch_gets_no_session() {
    let mut s = FetchSessions::default();
    let alice = user("alice");
    let mut draw = counter();
    let ids: Vec<i32> = (0..MAX_FETCH_SESSIONS).map(|_| try_open_at(&mut s, &alice, secs(0), &mut draw)).collect();
    // Just inside the window nothing may go: the fetch is served without a session, and nothing went.
    let inside = Instant::from_nanos(secs(120).as_nanos() - 1);
    assert_eq!(try_open_at(&mut s, &alice, inside, &mut draw), 0);
    assert_eq!(s.sessions.len(), MAX_FETCH_SESSIONS);
    assert!(ids.iter().all(|id| s.sessions.contains_key(id)));
    // At the window the oldest may go.
    assert_ne!(try_open_at(&mut s, &alice, secs(120), &mut draw), 0);
    assert!(!s.sessions.contains_key(&ids[0]));
    assert!(ids[1..].iter().all(|id| s.sessions.contains_key(id)));
}

#[test]
fn a_full_cache_under_churn_keeps_the_sessions_that_fetch() {
    let mut s = FetchSessions::default();
    let (alice, mallory) =
        (user("alice"), Owner::new("other", &Principal::User { name: "m".into(), groups: Vec::new() }));
    let mut draw = counter();
    let ids: Vec<i32> = (0..MAX_FETCH_SESSIONS).map(|_| try_open_at(&mut s, &alice, secs(0), &mut draw)).collect();
    // Every consumer fetches every 10 s for ten minutes, while another tenant's client asks for new sessions
    // between them.
    for round in 1..=60u64 {
        for (i, id) in ids.iter().enumerate() {
            let now = secs(round * 10) + Duration::from_millis(i as u64);
            let applied = s.apply(*id, round as i32, &nothing_at(&alice, now), &mut draw);
            applied.unwrap_or_else(|e| panic!("session {i} in round {round}: {e}"));
            assert_eq!(try_open_at(&mut s, &mallory, now, &mut draw), 0, "no room, and nothing taken");
        }
    }
    assert_eq!(s.sessions.len(), MAX_FETCH_SESSIONS);
}

#[test]
fn another_principal_cannot_use_a_session() {
    let mut s = FetchSessions::default();
    let (alice, bob) = (user("alice"), user("bob"));
    let mut draw = counter();
    let id = open(&mut s, &alice, vec![part("a", 0, 0)], &mut draw);
    assert_eq!(s.apply(id, 1, &changes(&bob, 12, Vec::new(), Vec::new()), &mut draw).unwrap_err(), NOT_FOUND);
    let elsewhere = Owner::new("billing", &Principal::User { name: "alice".into(), groups: Vec::new() });
    assert_eq!(s.apply(id, 1, &changes(&elsewhere, 12, Vec::new(), Vec::new()), &mut draw).unwrap_err(), NOT_FOUND);
    // Nor can another principal close it.
    s.apply(id, -1, &changes(&bob, 12, vec![part("a", 0, 0)], Vec::new()), &mut draw).unwrap();
    s.apply(id, 0, &changes(&bob, 12, vec![part("a", 0, 0)], Vec::new()), &mut draw).unwrap();
    // Alice goes on, whatever groups her identity provider names this time.
    let again = Owner::new("payments", &Principal::User { name: "alice".into(), groups: Vec::new() });
    s.apply(id, 1, &changes(&again, 12, Vec::new(), Vec::new()), &mut draw).expect("still alice's");
    assert_ne!(
        Owner::new("payments", &Principal::Anonymous),
        Owner::new("payments", &Principal::User { name: "anonymous".into(), groups: Vec::new() }),
        "nobody is not a user who calls themselves anonymous"
    );
}

#[test]
fn sessions_hold_a_bounded_number_of_partitions() {
    let mut s = FetchSessions::default();
    let alice = user("alice");
    let mut draw = counter();
    let many = |n: usize| (0..n).map(|i| part("a", i as i32, 0)).collect::<Vec<_>>();
    // A full fetch of more than a session may hold is served without one.
    let big = s.apply(0, 0, &changes(&alice, 12, many(MAX_SESSION_PARTITIONS + 1), Vec::new()), &mut draw).unwrap();
    assert!(matches!(big.view, SessionView::None));
    assert_eq!(big.fetch.len(), MAX_SESSION_PARTITIONS + 1, "every partition is still fetched");
    // A session that grows past it ends, and the answer names only what the request named.
    let id = open(&mut s, &alice, many(MAX_SESSION_PARTITIONS), &mut draw);
    let grown = s.apply(id, 1, &changes(&alice, 12, vec![part("b", 0, 0)], Vec::new()), &mut draw).unwrap();
    assert!(matches!(grown.view, SessionView::None));
    assert_eq!(offsets(&grown.fetch), [("b".into(), 0, 0)]);
    assert_eq!(s.apply(id, 2, &changes(&alice, 12, Vec::new(), Vec::new()), &mut draw).unwrap_err(), NOT_FOUND);
    // All sessions together hold at most MAX_CACHED_PARTITIONS; idle ones go to make room.
    let at = |n: u64, c: FetchChanges| FetchChanges { now: secs(n), ..c };
    let full: Vec<i32> = (0..MAX_CACHED_PARTITIONS / MAX_SESSION_PARTITIONS)
        .map(|_| open(&mut s, &alice, many(MAX_SESSION_PARTITIONS), &mut draw))
        .collect();
    assert_eq!(s.cached, MAX_CACHED_PARTITIONS);
    // Within the window nothing may go: no session, and nothing gone.
    assert_eq!(try_open_at(&mut s, &alice, secs(119), &mut draw), 0);
    assert_eq!(s.cached, MAX_CACHED_PARTITIONS);
    let tiny = try_open_at(&mut s, &alice, secs(120), &mut draw);
    assert_ne!(tiny, 0);
    assert!(s.cached <= MAX_CACHED_PARTITIONS, "{}", s.cached);
    assert!(!s.sessions.contains_key(&full[0]), "the one idle longest went");
    // Room for one partition less than a session's worth is there now, so nothing more goes.
    let wanted = at(120, changes(&alice, 12, many(MAX_SESSION_PARTITIONS - 1), Vec::new()));
    let applied = s.apply(0, 0, &wanted, &mut draw).unwrap();
    let sents: Vec<Sent> = (0..MAX_SESSION_PARTITIONS - 1).map(|i| sent("a", i as i32, 1, false)).collect();
    assert_ne!(s.answered(&applied.view, &sents).session_id, 0);
    assert_eq!(s.cached, MAX_CACHED_PARTITIONS);
    // Growing a session makes room the same way.
    let grow: Vec<(Topic, FetchPartition)> = (0..10).map(|i| part("z", i, 0)).collect();
    s.apply(tiny, 1, &at(120, changes(&alice, 12, grow, Vec::new())), &mut draw).unwrap();
    assert!(s.cached <= MAX_CACHED_PARTITIONS, "{}", s.cached);
    assert!(!s.sessions.contains_key(&full[1]));
    // The others fetch again; then a growth finds nothing idle long enough, and its session ends.
    for id in &full[2..] {
        s.apply(*id, 1, &nothing_at(&alice, secs(200)), &mut draw).expect("only as many as needed went");
    }
    // Fill what the growth above left free.
    let rest = MAX_CACHED_PARTITIONS - s.cached;
    let applied = s.apply(0, 0, &at(200, changes(&alice, 12, many(rest), Vec::new())), &mut draw).unwrap();
    let sents: Vec<Sent> = (0..rest).map(|i| sent("a", i as i32, 1, false)).collect();
    assert_ne!(s.answered(&applied.view, &sents).session_id, 0);
    assert_eq!(s.cached, MAX_CACHED_PARTITIONS);
    let grow: Vec<(Topic, FetchPartition)> = (10..20).map(|i| part("z", i, 0)).collect();
    let ended = s.apply(tiny, 2, &at(200, changes(&alice, 12, grow, Vec::new())), &mut draw).unwrap();
    assert!(matches!(ended.view, SessionView::None));
    assert!(s.cached <= MAX_CACHED_PARTITIONS, "{}", s.cached);
    assert_eq!(s.apply(tiny, 3, &nothing_at(&alice, secs(200)), &mut draw).unwrap_err(), NOT_FOUND);
    assert!(full[2..].iter().all(|id| s.sessions.contains_key(id)), "nothing in use went");
}

#[test]
fn session_ids_are_drawn_never_zero_negative_or_in_use() {
    let mut s = FetchSessions::default();
    let alice = user("alice");
    // 0, then a value whose low 31 bits are 0, then 5, 5 again (in use), then 6.
    let mut values = vec![0u64, 1 << 31, 5, 5, 6].into_iter();
    let mut draw = move || values.next().expect("drawn no more than needed");
    let a = open(&mut s, &alice, vec![part("a", 0, 0)], &mut draw);
    let b = open(&mut s, &alice, vec![part("a", 0, 0)], &mut draw);
    assert_eq!((a, b), (5, 6));
}
