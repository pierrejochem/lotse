use super::*;

fn sample() -> AclRow {
    AclRow {
        resource_type: "topic".into(),
        resource_name: "orders".into(),
        pattern: "literal".into(),
        principal: "User:alice".into(),
        host: "*".into(),
        operation: "read".into(),
        permission: "allow".into(),
    }
}

#[test]
fn a_row_and_its_entry_are_the_same_acl() {
    for (n, _) in OPERATIONS {
        let r = AclRow { operation: n.into(), ..sample() };
        assert_eq!(row(&entry(&r).unwrap()), r);
    }
    for (n, _) in RESOURCE_TYPES {
        let r = AclRow { resource_type: n.into(), ..sample() };
        assert_eq!(row(&entry(&r).unwrap()), r);
    }
}

#[test]
fn an_unknown_name_is_refused_with_the_names_taken() {
    let e = entry(&AclRow { operation: "peek".into(), ..sample() }).unwrap_err().to_string();
    assert!(e.contains("operation") && e.contains("describe_configs") && e.contains("\"peek\""), "{e}");
    assert!(entry(&AclRow { pattern: "match".into(), ..sample() }).is_err(), "never Kafka's match");
}

#[test]
fn the_exact_filter_matches_its_entry_and_nothing_that_differs_in_one_field() {
    let acl = entry(&sample()).unwrap();
    let f = exactly(&acl);
    assert!(f.matches(&acl));
    let others = [
        AclRow { resource_type: "group".into(), ..sample() },
        AclRow { resource_name: "orders-eu".into(), ..sample() },
        AclRow { resource_name: "*".into(), ..sample() },
        AclRow { pattern: "prefixed".into(), ..sample() },
        AclRow { principal: "User:*".into(), ..sample() },
        AclRow { host: "10.0.0.1".into(), ..sample() },
        AclRow { operation: "all".into(), ..sample() },
        AclRow { permission: "deny".into(), ..sample() },
    ];
    for o in others {
        assert!(!f.matches(&entry(&o).unwrap()), "{o:?}");
    }
}

#[test]
fn the_text_names_a_prefix_and_a_host() {
    assert_eq!(text(&sample()), "allow read on topic orders for User:alice");
    let r = AclRow {
        pattern: "prefixed".into(),
        host: "10.0.0.1".into(),
        operation: "idempotent_write".into(),
        ..sample()
    };
    assert_eq!(text(&r), "allow idempotent write on topic orders* for User:alice from 10.0.0.1");
}
