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
