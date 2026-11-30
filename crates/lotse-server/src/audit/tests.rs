use lotse_proto::ErrorCode;

use super::*;

fn event() -> Event {
    Event {
        time_ms: 1_000,
        node: 2,
        kind: Kind::SignInRefused,
        actor: Actor { principal: "user:alice".into(), mechanism: Some("scram".into()), group: None },
        tenant: String::new(),
        action: String::new(),
        resource: String::new(),
        before: String::new(),
        after: String::new(),
        outcome: Some(ErrorCode::AUTHENTICATION_FAILED),
        peer: "10.0.0.1:5000".into(),
        count: 1,
        meta_index: None,
        node_seq: None,
    }
}

#[test]
fn encoding_round_trips() {
    let mut e = event();
    e.before = "{\"a\":1}".into();
    e.meta_index = Some(42);
    e.node_seq = Some(7);
    let c = Chained { event: e, prev_hash: [9; 32] };
    assert_eq!(Chained::decode(&c.encode()).unwrap(), c);
    assert!(Chained::decode(&c.encode()[..10]).is_err(), "a cut record does not decode");
}

/// One way to change a record.
type Change = Box<dyn Fn(&mut Chained)>;

#[test]
fn hash_changes_with_any_field() {
    let base = Chained { event: event(), prev_hash: [0; 32] };
    let h = base.hash();
    let changes: Vec<Change> = vec![
        Box::new(|c| c.event.time_ms += 1),
        Box::new(|c| c.event.node += 1),
        Box::new(|c| c.event.kind = Kind::SignIn),
        Box::new(|c| c.event.actor.principal.push('x')),
        Box::new(|c| c.event.actor.mechanism = None),
        Box::new(|c| c.event.actor.group = Some("ops".into())),
        Box::new(|c| c.event.tenant.push('t')),
        Box::new(|c| c.event.action.push('a')),
        Box::new(|c| c.event.resource.push('r')),
        Box::new(|c| c.event.before.push('b')),
        Box::new(|c| c.event.after.push('a')),
        Box::new(|c| c.event.outcome = None),
        Box::new(|c| c.event.peer.push('p')),
        Box::new(|c| c.event.count += 1),
        Box::new(|c| c.event.meta_index = Some(1)),
        Box::new(|c| c.event.node_seq = Some(1)),
        Box::new(|c| c.prev_hash[31] = 1),
    ];
    for (i, change) in changes.iter().enumerate() {
        let mut c = base.clone();
        change(&mut c);
        assert_ne!(c.hash(), h, "change {i} keeps the hash");
    }
}

#[test]
fn refused_sign_ins_fold_per_round() {
    let mut p = Pending::new(10_000);
    for t in 0..100 {
        let mut e = event();
        e.time_ms = t;
        p.push(e);
    }
    let mut other = event();
    other.peer = "10.0.0.2:5000".into();
    p.push(other);
    let out = p.take(5_000, 2);
    assert_eq!(out.len(), 2, "{out:?}");
    assert_eq!(out[0].count, 100);
    assert_eq!(out[0].time_ms, 0, "the first one's time");
    assert_eq!(out[1].count, 1);
    assert!(p.take(6_000, 2).is_empty(), "taken");
}

#[test]
fn pending_drops_beyond_its_cap_and_says_so() {
    let mut p = Pending::new(3);
    for i in 0..5 {
        let mut e = event();
        e.peer = format!("10.0.0.{i}:1");
        p.push(e);
    }
    let out = p.take(9_000, 4);
    assert_eq!(out.len(), 4, "{out:?}");
    let dropped = &out[3];
    assert_eq!((dropped.kind, dropped.count, dropped.node, dropped.time_ms), (Kind::Dropped, 2, 4, 9_000));
    assert_eq!(p.take(9_500, 4).len(), 0, "the drop count starts again");
}

#[test]
fn json_line_names_every_field() {
    let mut e = event();
    e.meta_index = Some(3);
    let line = json_line(&e);
    let v: serde_json::Value = serde_json::from_str(&line).unwrap();
    for key in [
        "time_ms",
        "node",
        "kind",
        "principal",
        "mechanism",
        "group",
        "tenant",
        "action",
        "resource",
        "before",
        "after",
        "outcome",
        "peer",
        "count",
        "meta_index",
        "node_seq",
    ] {
        assert!(v.get(key).is_some(), "{key} missing in {line}");
    }
    assert_eq!(v["kind"], "sign_in_refused");
    assert_eq!(v["outcome"], "AUTHENTICATION_FAILED");
    assert!(!line.contains('\n'));
}
