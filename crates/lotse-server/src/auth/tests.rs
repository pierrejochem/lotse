use super::*;

fn open(principal: Option<Principal>) -> OpenSession {
    OpenSession {
        principal,
        mechanism: 0,
        peer: "10.0.0.1:1".into(),
        connected_ms: 0,
        credential_ms: 0,
        expires_ms: 0,
        token_id: None,
    }
}

fn user(name: &str, groups: &[&str]) -> Principal {
    Principal::User { name: name.into(), groups: groups.iter().map(|g| g.to_string()).collect() }
}

#[test]
fn a_principal_at_its_limit_is_refused_at_sign_in() {
    let s = OpenSessions::new();
    let first = s.open(open(Some(user("ada", &[]))));
    let second = s.open(open(None));
    assert!(!s.at_limit(&user("ada", &[]), Some(2), second), "one other, limit two");
    s.open(open(Some(user("ada", &[]))));
    assert!(s.at_limit(&user("ada", &[]), Some(2), second), "two others");
    assert!(!s.at_limit(&user("ada", &[]), None, second), "no limit");
    assert!(!s.at_limit(&user("bob", &[]), Some(1), second), "bob holds none");
    let _ = first;
}

#[test]
fn a_closed_connection_frees_its_place() {
    let s = OpenSessions::new();
    let first = s.open(open(Some(user("ada", &[]))));
    let me = s.open(open(None));
    assert!(s.at_limit(&user("ada", &[]), Some(1), me));
    s.close(first);
    assert!(!s.at_limit(&user("ada", &[]), Some(1), me), "the place is free at once");
}

#[test]
fn a_group_limit_counts_each_member_on_their_own() {
    let s = OpenSessions::new();
    s.open(open(Some(user("ada", &["ops"]))));
    s.open(open(Some(user("bob", &["ops"]))));
    let me = s.open(open(None));
    // A limit of one for the group's members: ada and bob hold one each.
    assert!(s.at_limit(&user("ada", &["ops"]), Some(1), me));
    assert!(!s.at_limit(&user("cid", &["ops"]), Some(1), me), "cid holds none of their own");
}

#[test]
fn anonymous_sessions_are_not_counted() {
    let s = OpenSessions::new();
    for _ in 0..5 {
        s.open(open(Some(Principal::Anonymous)));
    }
    let me = s.open(open(None));
    assert!(!s.at_limit(&Principal::Anonymous, Some(1), me));
    assert!(!s.at_limit(&Principal::Node(1), Some(1), me));
}

/// The node-wide budget of PLAIN derivations (ADR 0157): a burst of 32 at
/// once, then one every 1/32 s, an attempt waiting for its turn at most
/// 5 s and refused beyond that; time frees the budget again.
#[test]
fn the_plain_budget_lets_a_burst_through_then_spaces_and_refuses() {
    let t0 = Instant::from_nanos(1_000_000_000);
    let mut b = PlainBudget::default();
    for i in 0..32 {
        assert_eq!(b.reserve(t0), Some(Duration::ZERO), "attempt {i} of the burst goes at once");
    }
    let step = Duration::from_secs(1) / 32;
    assert_eq!(b.reserve(t0), Some(step), "the next waits its turn");
    assert_eq!(b.reserve(t0), Some(step * 2));
    let mut waits = 2;
    while let Some(w) = b.reserve(t0) {
        waits += 1;
        assert!(w <= Duration::from_secs(5), "never longer than 5 s: {w:?}");
    }
    assert_eq!(waits, 32 * 5, "5 s of turns at 32 a second");
    assert_eq!(b.reserve(t0), None, "and beyond them refused, without taking a turn");
    // A second later 32 more turns are free, each at the end of the queue.
    let t1 = t0 + Duration::from_secs(1);
    for _ in 0..32 {
        assert!(b.reserve(t1).is_some());
    }
    assert_eq!(b.reserve(t1), None);
    // Long idle: the full burst again, no credit beyond it.
    let t2 = t1 + Duration::from_secs(60);
    for _ in 0..32 {
        assert_eq!(b.reserve(t2), Some(Duration::ZERO));
    }
    assert_eq!(b.reserve(t2), Some(step));
}

/// ADR 0159: a delegation token's derivations take a turn only when none is waited for, and a refusal books
/// nothing, so a flood held back does not hold back later requests.
#[test]
fn a_turn_at_once_is_taken_only_when_free_and_a_refusal_books_nothing() {
    let t0 = Instant::from_nanos(1_000_000_000);
    let mut b = PlainBudget::default();
    for i in 0..32 {
        assert!(b.take_at_once(t0), "attempt {i} of the burst");
    }
    for _ in 0..1_000 {
        assert!(!b.take_at_once(t0), "the 33rd waits, so it is refused");
    }
    // One turn later exactly one is free again, however many were refused meanwhile.
    let step = Duration::from_secs(1) / 32;
    assert!(b.take_at_once(t0 + step));
    assert!(!b.take_at_once(t0 + step));
}
