use super::*;
use crate::auth::Principal;

const T: [u8; 16] = [7; 16];

fn key(member: &str) -> SessionKey {
    ("default".into(), "workers".into(), member.into())
}

fn owner(name: &str) -> Owner {
    Owner::new("default", &Principal::User { name: name.into(), groups: Vec::new() })
}

fn ask<'a>(epoch: i32, wanted: &'a [Tp], forgotten: &'a [Tp], conn: &'a Arc<Outbox>) -> Asked<'a> {
    Asked { owner: owner("alice"), epoch, wanted, forgotten, acknowledges: false, conn }
}

/// The partitions of what a fetch got.
fn tps(c: Result<Context, Refusal>) -> Vec<Tp> {
    match c.expect("served") {
        Context::Full { partitions, .. } | Context::Subsequent { partitions, .. } | Context::Final(partitions) => {
            partitions
        }
    }
}

/// The session a fetch got.
fn within(c: Result<Context, Refusal>) -> Within {
    match c.expect("served") {
        Context::Full { within, .. } | Context::Subsequent { within, .. } => within,
        Context::Final(_) => panic!("closed"),
    }
}

#[test]
fn session_epochs_are_checked_122_123() {
    let conn = Arc::new(Outbox::default());
    let mut s = ShareSessions::default();
    // No session: a continued or closing fetch is refused with 122.
    assert_eq!(s.context(&key("m"), ask(1, &[], &[], &conn)), Err(Refusal::Code(SHARE_SESSION_NOT_FOUND)));
    assert_eq!(s.context(&key("m"), ask(-1, &[], &[], &conn)), Err(Refusal::Code(SHARE_SESSION_NOT_FOUND)));
    // Epoch 0 opens it; the next fetch names 1, then 2.
    assert_eq!(tps(s.context(&key("m"), ask(0, &[(T, 1), (T, 0)], &[], &conn))), [(T, 1), (T, 0)], "in its order");
    assert_eq!(s.context(&key("m"), ask(2, &[], &[], &conn)), Err(Refusal::Code(INVALID_SHARE_SESSION_EPOCH)));
    assert_eq!(tps(s.context(&key("m"), ask(1, &[(T, 2)], &[(T, 0)], &conn))), [(T, 2), (T, 1)], "one turn on");
    // The same epoch again, a request sent twice, is out of order.
    assert_eq!(s.context(&key("m"), ask(1, &[], &[], &conn)), Err(Refusal::Code(INVALID_SHARE_SESSION_EPOCH)));
    assert!(matches!(
        s.context(&key("m"), ask(2, &[], &[], &conn)),
        Ok(Context::Subsequent { within: Within { continued: Some(2), .. }, .. })
    ));
    // Another principal naming the member's session is told it does not exist, and cannot continue or close it.
    let mallory = Asked { owner: owner("mallory"), ..ask(3, &[], &[], &conn) };
    assert_eq!(s.context(&key("m"), mallory), Err(Refusal::Code(SHARE_SESSION_NOT_FOUND)));
    let mallory = Asked { owner: owner("mallory"), ..ask(-1, &[], &[], &conn) };
    assert_eq!(s.context(&key("m"), mallory), Err(Refusal::Code(SHARE_SESSION_NOT_FOUND)));
    let mallory = Asked { owner: owner("mallory"), ..ask(0, &[], &[], &conn) };
    assert_eq!(s.context(&key("m"), mallory), Err(Refusal::Code(SHARE_SESSION_NOT_FOUND)));
    // −1 closes it with its partitions; after that it is gone.
    assert_eq!(s.context(&key("m"), ask(-1, &[], &[], &conn)), Ok(Context::Final(vec![(T, 1), (T, 2)])));
    assert_eq!(s.len(), 0);
    assert_eq!(s.context(&key("m"), ask(3, &[], &[], &conn)), Err(Refusal::Code(SHARE_SESSION_NOT_FOUND)));
    // Acknowledgements in the fetch that opens a session are refused (Kafka's `newContext`).
    let acks = Asked { acknowledges: true, ..ask(0, &[(T, 0)], &[], &conn) };
    assert_eq!(s.context(&key("m"), acks), Err(Refusal::Code(INVALID_REQUEST)));
    assert_eq!(next_epoch(i32::MAX), 1, "the epoch wraps to 1, never to 0");
}

#[test]
fn a_node_keeps_at_most_its_limit_of_sessions() {
    let conn = Arc::new(Outbox::default());
    let mut s = ShareSessions::with_limits(Limits { sessions: 2, ..Limits::default() });
    assert!(s.context(&key("a"), ask(0, &[(T, 0)], &[], &conn)).is_ok());
    assert!(s.context(&key("b"), ask(0, &[(T, 0)], &[], &conn)).is_ok());
    assert_eq!(s.context(&key("c"), ask(0, &[(T, 0)], &[], &conn)), Err(Refusal::LimitReached));
    // A member opening its session again takes the place of its own.
    assert!(s.context(&key("a"), ask(0, &[(T, 1)], &[], &conn)).is_ok());
    assert_eq!(s.len(), 2);
    // A closed one makes room.
    assert!(s.context(&key("b"), ask(-1, &[], &[], &conn)).is_ok());
    assert!(s.context(&key("c"), ask(0, &[(T, 0)], &[], &conn)).is_ok());
}

#[test]
fn a_continued_session_answers_only_partitions_with_news() {
    let conn = Arc::new(Outbox::default());
    let mut s = ShareSessions::default();
    s.context(&key("m"), ask(0, &[(T, 0), (T, 1)], &[], &conn)).unwrap();
    let first = within(s.context(&key("m"), ask(1, &[(T, 2)], &[], &conn)));
    // Records, an error, or a partition just added are answered; a quiet one is not.
    let parts = [((T, 0), true, false), ((T, 1), false, false), ((T, 2), false, false)];
    assert_eq!(s.answered(&key("m"), first, &parts), Ok(vec![true, false, true]));
    let second = within(s.context(&key("m"), ask(2, &[], &[], &conn)));
    let parts = [((T, 0), false, true), ((T, 1), false, false), ((T, 2), false, false)];
    assert_eq!(s.answered(&key("m"), second, &parts), Ok(vec![true, false, false]));
    // The partition that had an error is answered once more after it is gone.
    let third = within(s.context(&key("m"), ask(3, &[], &[], &conn)));
    let parts = [((T, 0), false, false), ((T, 1), false, false), ((T, 2), false, false)];
    assert_eq!(s.answered(&key("m"), third, &parts), Ok(vec![true, false, false]));
    // An answer for an epoch the session has moved past is refused.
    assert_eq!(s.answered(&key("m"), second, &parts), Err(INVALID_SHARE_SESSION_EPOCH));
}

#[test]
fn a_session_ends_with_its_connection() {
    let first = Arc::new(Outbox::default());
    let second = Arc::new(Outbox::default());
    let mut s = ShareSessions::default();
    s.context(&key("a"), ask(0, &[(T, 0)], &[], &first)).unwrap();
    s.context(&key("b"), ask(0, &[(T, 1)], &[], &second)).unwrap();
    assert!(s.closed().is_empty());
    first.closed.store(true, Ordering::Release);
    assert_eq!(s.closed(), vec![(key("a"), vec![(T, 0)])]);
    assert_eq!(s.len(), 1);
    // A member that opened its session again on a new connection keeps it when the old one closes.
    let third = Arc::new(Outbox::default());
    s.context(&key("b"), ask(0, &[(T, 1)], &[], &third)).unwrap();
    second.closed.store(true, Ordering::Release);
    assert!(s.closed().is_empty());
}

#[test]
fn a_fetch_that_waited_is_checked_against_its_own_session() {
    let conn = Arc::new(Outbox::default());
    let mut s = ShareSessions::default();
    let opened = within(s.context(&key("m"), ask(0, &[(T, 0)], &[], &conn)));
    assert_eq!(s.check(&key("m"), opened), Ok(()));
    let first = within(s.context(&key("m"), ask(1, &[], &[], &conn)));
    assert_eq!(s.check(&key("m"), first), Ok(()));
    s.context(&key("m"), ask(2, &[], &[], &conn)).unwrap();
    assert_eq!(s.check(&key("m"), first), Err(INVALID_SHARE_SESSION_EPOCH), "a later fetch took its place");
    s.context(&key("m"), ask(-1, &[], &[], &conn)).unwrap();
    assert_eq!(s.check(&key("m"), first), Err(SHARE_SESSION_NOT_FOUND));
    // Another session of the member, even at the same epoch, is not the fetch's own.
    s.context(&key("m"), ask(0, &[(T, 0)], &[], &conn)).unwrap();
    assert_eq!(s.check(&key("m"), opened), Err(SHARE_SESSION_NOT_FOUND));
    s.context(&key("m"), ask(1, &[], &[], &conn)).unwrap();
    assert_eq!(s.check(&key("m"), first), Err(SHARE_SESSION_NOT_FOUND));
}

/// `n` partitions of the topic from `from` on.
fn run(from: i32, n: i32) -> Vec<Tp> {
    (from..from + n).map(|i| (T, i)).collect()
}

#[test]
fn a_session_holds_at_most_5000_partitions() {
    let conn = Arc::new(Outbox::default());
    let mut s = ShareSessions::default();
    assert_eq!(s.context(&key("m"), ask(0, &run(0, 5001), &[], &conn)), Err(Refusal::LimitReached));
    assert_eq!((s.len(), s.cached), (0, 0));
    assert_eq!(tps(s.context(&key("m"), ask(0, &run(0, 5000), &[], &conn))).len(), 5000);
    // One more is refused and changes nothing: the same epoch goes on, with one partition for another or named again.
    assert_eq!(s.context(&key("m"), ask(1, &run(5000, 1), &[], &conn)), Err(Refusal::LimitReached));
    assert_eq!(s.cached, 5000);
    assert_eq!(tps(s.context(&key("m"), ask(1, &run(5000, 1), &run(0, 1), &conn))).len(), 5000);
    assert_eq!(tps(s.context(&key("m"), ask(2, &run(1, 5000), &[], &conn))).len(), 5000);
}

#[test]
fn all_sessions_together_hold_at_most_their_limit_of_partitions() {
    assert_eq!(Limits::default().cached, 200_000);
    let conn = Arc::new(Outbox::default());
    let mut s = ShareSessions::with_limits(Limits { cached: 10, ..Limits::default() });
    s.context(&key("a"), ask(0, &run(0, 6), &[], &conn)).unwrap();
    assert_eq!(s.context(&key("b"), ask(0, &run(0, 5), &[], &conn)), Err(Refusal::LimitReached));
    s.context(&key("b"), ask(0, &run(0, 4), &[], &conn)).unwrap();
    assert_eq!(s.context(&key("b"), ask(1, &run(4, 1), &[], &conn)), Err(Refusal::LimitReached));
    // Forgetting, closing, opening again and a closed connection give their room back.
    s.context(&key("a"), ask(1, &[], &run(0, 2), &conn)).unwrap();
    assert_eq!(s.cached, 8);
    s.context(&key("b"), ask(1, &run(4, 2), &[], &conn)).unwrap();
    s.context(&key("b"), ask(0, &run(0, 1), &[], &conn)).unwrap();
    assert_eq!(s.cached, 5);
    s.context(&key("a"), ask(-1, &[], &[], &conn)).unwrap();
    assert_eq!(s.cached, 1);
    conn.closed.store(true, Ordering::Release);
    s.closed();
    assert_eq!((s.len(), s.cached), (0, 0));
}

#[test]
fn an_acknowledgement_moves_its_owners_session_on_or_ends_it() {
    let conn = Arc::new(Outbox::default());
    let mut s = ShareSessions::default();
    let (alice, mallory) = (owner("alice"), owner("mallory"));
    assert_eq!(s.acknowledge(&key("m"), &alice, 1), Err(SHARE_SESSION_NOT_FOUND));
    assert_eq!(s.acknowledge(&key("m"), &alice, 0), Err(INVALID_SHARE_SESSION_EPOCH), "it opens none");
    let opened = within(s.context(&key("m"), ask(0, &[(T, 0)], &[], &conn)));
    assert_eq!(s.acknowledge(&key("m"), &alice, 2), Err(INVALID_SHARE_SESSION_EPOCH));
    assert_eq!(s.acknowledge(&key("m"), &mallory, 1), Err(SHARE_SESSION_NOT_FOUND));
    assert_eq!(s.acknowledge(&key("m"), &mallory, -1), Err(SHARE_SESSION_NOT_FOUND));
    assert_eq!(s.acknowledge(&key("m"), &alice, 1), Ok(None));
    assert_eq!(s.check(&key("m"), opened), Ok(()));
    assert!(s.context(&key("m"), ask(2, &[], &[], &conn)).is_ok(), "a fetch goes on from the acknowledgement");
    assert_eq!(s.acknowledge(&key("m"), &alice, -1), Ok(Some(vec![(T, 0)])));
    assert_eq!((s.len(), s.cached), (0, 0));
}
