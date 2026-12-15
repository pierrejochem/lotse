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
    // `*` alone is every name of its type; a prefixed name is a prefix, `*` in it no wildcard; a literal name
    // with `*` in it, which Kafka 4.4.0's controller takes, is that name alone.
    for good in [
        AclBinding { resource_name: "*".into(), ..b.clone() },
        AclBinding { resource_name: "ord*".into(), ..b.clone() },
        AclBinding { resource_name: "**".into(), ..b.clone() },
        AclBinding { resource_name: "ord*".into(), pattern: PatternType::Prefixed.code(), ..b.clone() },
    ] {
        assert!(entry(&good).is_ok(), "{good:?}");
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

// Answers once applied: a create the metadata group took but did not keep is refused, not acknowledged.

#[derive(Debug, Default)]
struct Nothing;

impl StateMachine for Nothing {
    fn apply(&mut self, _: &lotse_record::Batch) {}
    fn snapshot(&self) -> bytes::Bytes {
        bytes::Bytes::new()
    }
    fn restore(&mut self, _: &[u8]) -> Result<(), String> {
        Ok(())
    }
}

const G: GroupId = 1;

/// Ticks and processes the one-node metadata group `rounds` times.
async fn run(groups: &mut Groups<lotse_sim::SimRuntime, Nothing>, rounds: usize) {
    for _ in 0..rounds {
        let replica = groups.get_mut(&G).unwrap();
        replica.raft().tick();
        replica.process().await.unwrap();
    }
}

/// The answers written to `outbox`, as answers to `CreateAcls`.
fn create_answers(outbox: &Outbox) -> Vec<lotse_proto::AdminResponse> {
    let frames: Vec<bytes::Bytes> = outbox.queue.lock().unwrap().drain(..).collect();
    frames
        .into_iter()
        .map(|f| match lotse_proto::decode_response(f, lotse_proto::ApiKey::CREATE_ACLS).unwrap().1 {
            Response::Admin(a) => a,
            other => panic!("an admin answer: {other:?}"),
        })
        .collect()
}

#[test]
fn of_two_creates_that_each_fit_but_not_together_only_the_kept_one_is_acknowledged() {
    use lotse_rt::Clock;
    lotse_sim::Sim::new(1).run(|rt| async move {
        let cfg = lotse_raft::Config::new(1, vec![1]);
        let r = Replica::open(rt.clone(), "m", cfg, Nothing, lotse_log::LogConfig::default()).await.unwrap();
        let mut groups: Groups<lotse_sim::SimRuntime, Nothing> = BTreeMap::from([(G, r)]);
        run(&mut groups, 40).await;
        assert_eq!(groups[&G].raft_ref().role(), lotse_raft::Role::Leader);
        // Cluster version 0.5, and the default tenant one entry short of the cap.
        let tenant = crate::DEFAULT_TENANT.to_string();
        let almost: Vec<Acl> =
            (0..MAX_ACLS_PER_TENANT - 1).map(|i| entry(&read(&format!("t{i}"), "User:a")).unwrap()).collect();
        for change in [
            Change::SetClusterVersion { version: KAFKA_SINCE },
            Change::AddAcls { tenant: tenant.clone(), acls: almost },
        ] {
            groups.get_mut(&G).unwrap().propose_internal(metadata::record(&change)).unwrap();
        }
        run(&mut groups, 5).await;
        assert_eq!(groups[&G].metadata().acls_of(&tenant).acls.len(), MAX_ACLS_PER_TENANT - 1);

        let access = Access::build(&crate::AuthConfig::none(), &[], groups[&G].metadata());
        let (deleted, addrs) = (crate::metadata::Deleted::NONE, BTreeMap::new());
        let (voters, lagging, current, members) = (BTreeMap::new(), BTreeSet::new(), BTreeMap::new(), BTreeMap::new());
        let view = ClusterView {
            streams: &[],
            queues: &[],
            exchanges: &[],
            deleted: &deleted,
            group_session: std::time::Duration::from_secs(1),
            group_heartbeat: std::time::Duration::from_millis(100),
            admin: super::super::AdminView {
                metadata: Some(G),
                nodes: &[1],
                configured_groups: 1,
                voters: &voters,
                members: &members,
                ..super::super::AdminView::default()
            },
            client_addrs: &addrs,
            zones: &addrs,
            coordinator: None,
            node: super::super::NodeView::default(),
            now: rt.now(),
            unix_ms: 0,
            access: &access,
            lagging: &lagging,
            current_voters: &current,
            metadata_behind: false,
        };
        let mut clients = Clients::default();
        // Both are judged against the same applied state, where each fits.
        let (first, second) = (Arc::new(Outbox::default()), Arc::new(Outbox::default()));
        let (a, b) = (read("first", "User:alice"), read("second", "User:bob"));
        clients.create_acls(first.clone(), 1, create(&tenant, vec![a.clone()]), &view, &mut groups);
        clients.create_acls(second.clone(), 2, create(&tenant, vec![b.clone()]), &view, &mut groups);
        assert!(create_answers(&first).is_empty() && create_answers(&second).is_empty(), "answered once applied");
        run(&mut groups, 5).await;
        clients.settle_admin(&view, &groups);

        let (first, second) = (create_answers(&first), create_answers(&second));
        assert_eq!(first.len(), 1);
        assert_eq!(first[0].error, ErrorCode::NONE, "{first:?}");
        assert_eq!(second.len(), 1);
        assert_eq!(second[0].error, ErrorCode::INVALID_REQUEST, "{second:?}");
        assert!(second[0].error_msg.is_some());
        // The state holds exactly what was acknowledged.
        let held = &groups[&G].metadata().acls_of(&tenant).acls;
        assert_eq!(held.len(), MAX_ACLS_PER_TENANT);
        assert!(held.contains(&entry(&a).unwrap()));
        assert!(!held.contains(&entry(&b).unwrap()));
    });
}

#[test]
fn the_not_kept_message_reads_as_one_sentence() {
    let m = super::not_kept("acme");
    assert!(!m.contains("  "), "{m:?}");
    assert!(m.contains("first; look at its ACLs"), "{m:?}");
}
