use super::*;
use crate::metadata::record_payload;

/// Tenants `shop` and `lab` at cluster `version`.
fn world(version: u32) -> (MetadataState, Access) {
    let mut s = MetadataState::default();
    let changes = [
        Change::SetClusterVersion { version },
        Change::CreateTenant { name: "shop".into(), incarnated: true },
        Change::CreateTenant { name: "lab".into(), incarnated: true },
    ];
    for (i, c) in changes.iter().enumerate() {
        s.apply(i as u64 + 1, &record_payload(c)).unwrap();
    }
    let access = Access::build(&crate::AuthConfig::none(), &[], &s);
    (s, access)
}

fn read(name: &str, principal: &str) -> AclBinding {
    AclBinding {
        resource_type: ResourceType::Topic.code(),
        resource_name: name.into(),
        pattern: PatternType::Literal.code(),
        principal: principal.into(),
        host: "*".into(),
        operation: AclOperation::Read.code(),
        permission: Permission::Allow.code(),
    }
}

fn create(tenant: &str, acls: Vec<AclBinding>) -> CreateAclsRequest {
    CreateAclsRequest { tenant: tenant.into(), acls }
}

#[test]
fn an_entry_converts_both_ways_and_filter_values_are_no_entry() {
    let b = read("orders", "User:alice");
    assert_eq!(binding(&entry(&b).unwrap()), b);
    for bad in [
        AclBinding { resource_type: acl_code::ANY, ..b.clone() },
        AclBinding { pattern: acl_code::MATCH, ..b.clone() },
        AclBinding { operation: acl_code::ANY, ..b.clone() },
        AclBinding { permission: 0, ..b.clone() },
        AclBinding { principal: "Group:*".into(), ..b.clone() },
        AclBinding { principal: "alice".into(), ..b.clone() },
        AclBinding { resource_name: String::new(), ..b.clone() },
    ] {
        assert!(entry(&bad).is_err(), "{bad:?}");
    }
}

#[test]
fn a_filter_reads_any_and_match() {
    let any = filter(&lotse_proto::AclFilter::default()).unwrap();
    assert_eq!(any, acl::AclFilter::default());
    let m = lotse_proto::AclFilter {
        resource_name: Some("orders".into()),
        pattern: acl_code::MATCH,
        operation: AclOperation::Write.code(),
        ..lotse_proto::AclFilter::default()
    };
    let f = filter(&m).unwrap();
    assert!(f.matching && f.pattern.is_none());
    assert_eq!(f.operation, Some(AclOperation::Write));
    let prefixed =
        lotse_proto::AclFilter { pattern: PatternType::Prefixed.code(), ..lotse_proto::AclFilter::default() };
    assert_eq!(filter(&prefixed).unwrap().pattern, Some(PatternType::Prefixed));
    assert!(filter(&lotse_proto::AclFilter { resource_type: 99, ..lotse_proto::AclFilter::default() }).is_err());
}

#[test]
fn a_create_is_judged_against_the_applied_state() {
    let (s, access) = world(KAFKA_SINCE);
    let a = read("orders", "User:alice");
    match create_change(&access, &s, &create("shop", vec![a.clone(), a.clone()])) {
        Ok(Change::AddAcls { tenant, acls }) => assert_eq!((tenant.as_str(), acls.len()), ("shop", 1)),
        other => panic!("{other:?}"),
    }
    let code = |r: Result<Change, Refusal>| r.err().map(|(c, _)| c);
    assert_eq!(
        code(create_change(&access, &s, &create("nowhere", vec![a.clone()]))),
        Some(ErrorCode::UNKNOWN_RESOURCE)
    );
    assert_eq!(code(create_change(&access, &s, &create("shop", vec![]))), Some(ErrorCode::INVALID_REQUEST));
    let dead = AclBinding { principal: "Group:*".into(), ..a.clone() };
    assert_eq!(
        code(create_change(&access, &s, &create("shop", vec![a.clone(), dead]))),
        Some(ErrorCode::INVALID_REQUEST)
    );
    // 0.4 in force: refused before anything else.
    let (old, access) = world(crate::version::AUDIT_SINCE);
    assert_eq!(code(create_change(&access, &old, &create("nowhere", vec![a]))), Some(ErrorCode::UNSUPPORTED_VERSION));
}

#[test]
fn a_create_over_the_cap_is_refused_but_entries_already_held_do_not_count_twice() {
    let (mut s, access) = world(KAFKA_SINCE);
    let many: Vec<Acl> = (0..MAX_ACLS_PER_TENANT).map(|i| entry(&read(&format!("t{i}"), "User:a")).unwrap()).collect();
    s.apply(10, &record_payload(&Change::AddAcls { tenant: "shop".into(), acls: many.clone() })).unwrap();
    let again = create("shop", vec![binding(&many[0])]);
    assert!(create_change(&access, &s, &again).is_ok(), "one already there");
    let over = create("shop", vec![read("new", "User:a")]);
    assert_eq!(create_change(&access, &s, &over).err().map(|(c, _)| c), Some(ErrorCode::INVALID_REQUEST));
    assert!(create_change(&access, &s, &create("lab", vec![read("new", "User:a")])).is_ok(), "lab has room");
}

#[test]
fn a_delete_names_per_filter_what_it_matches_and_writes_nothing_for_nothing() {
    let (mut s, access) = world(KAFKA_SINCE);
    let (a, b) = (read("orders", "User:alice"), read("orders", "User:bob"));
    let acls = vec![entry(&a).unwrap(), entry(&b).unwrap()];
    s.apply(10, &record_payload(&Change::AddAcls { tenant: "shop".into(), acls })).unwrap();
    let alice = lotse_proto::AclFilter { principal: Some("User:alice".into()), ..lotse_proto::AclFilter::default() };
    let req =
        DeleteAclsRequest { tenant: "shop".into(), filters: vec![alice.clone(), lotse_proto::AclFilter::default()] };
    let (change, results) = delete_change(&access, &s, &req).unwrap();
    assert_eq!(results, vec![vec![a.clone()], vec![a.clone(), b.clone()]]);
    match change {
        Some(Change::RemoveAcls { tenant, acls }) => assert_eq!((tenant.as_str(), acls.len()), ("shop", 2)),
        other => panic!("{other:?}"),
    }
    let in_lab = DeleteAclsRequest { tenant: "lab".into(), filters: vec![alice] };
    assert_eq!(delete_change(&access, &s, &in_lab).unwrap(), (None, vec![vec![]]), "nothing to remove");
    let (old, access) = world(crate::version::AUDIT_SINCE);
    assert_eq!(delete_change(&access, &old, &req).err().map(|(c, _)| c), Some(ErrorCode::UNSUPPORTED_VERSION));
}
