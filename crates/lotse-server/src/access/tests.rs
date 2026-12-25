use lotse_auth::roles::{Role, RoleBinding, Subject};
use lotse_proto::*;

use super::*;
use crate::metadata::record_payload;

fn principal(name: &str) -> Principal {
    Principal::User { name: name.into(), groups: vec![] }
}

/// `aud` audits the cluster, `mon` views it, `root` is a bootstrap admin.
fn access() -> Access {
    let mut s = MetadataState::default();
    let bind = |user: &str, role| RoleBinding {
        subject: Subject::User(user.into()),
        role,
        tenant: String::new(),
        prefix: String::new(),
    };
    let change = crate::metadata::Change::SetBindings {
        add: vec![bind("aud", Role::ClusterAuditor), bind("mon", Role::ClusterViewer)],
        remove: vec![],
    };
    s.apply(1, &record_payload(&change)).unwrap();
    let auth = crate::AuthConfig { required: true, admins: vec!["root".into()], ..crate::AuthConfig::none() };
    Access::build(&auth, &[], &s)
}

#[test]
fn an_auditor_reads_metadata_but_changes_nothing() {
    let a = access();
    let aud = principal("aud");
    let reads = [
        Request::DescribeUsers(Default::default()),
        Request::DescribeRoleBindings(Default::default()),
        Request::DescribeCertificates(Default::default()),
        Request::DescribeNodes(Default::default()),
        Request::DescribeTokens(Default::default()),
        Request::DescribeSessions(Default::default()),
    ];
    for r in &reads {
        assert!(a.check(&aud, "h", r).is_ok(), "an auditor may send {r:?}");
    }
    assert!(a.sees_cluster(&aud) && a.audits_cluster(&aud));
    let mon = principal("mon");
    for r in [Request::DescribeUsers(Default::default()), Request::DescribeRoleBindings(Default::default())] {
        assert!(a.check(&mon, "h", &r).is_err(), "a cluster viewer may not send {r:?}");
    }
    assert!(!a.audits_cluster(&mon));
    let changes = [
        Request::AlterUser(AlterUserRequest {
            user: "x".into(),
            credential: None,
            credential_256: None,
            mechanisms: None,
        }),
        Request::AlterRoleBindings(AlterRoleBindingsRequest { add: vec![], remove: vec![] }),
        Request::CreateTenant(CreateTenantRequest { name: "t".into() }),
        Request::RevokeSessions(RevokeSessionsRequest { subject_kind: 0, subject: "x".into(), before_ms: 0 }),
        Request::AlterConnectionLimit(AlterConnectionLimitRequest { subject: None, max: None }),
    ];
    for r in &changes {
        assert!(a.check(&aud, "h", r).is_err(), "an auditor may not send {r:?}");
    }
    assert!(!a.may(&aud, "h", Operation::Read, "default", "s") && !a.may(&aud, "h", Operation::Write, "default", "s"));
}

#[test]
fn only_nodes_read_and_write_share_states() {
    let a = access();
    let read = Request::ReadShareState(ReadShareStateRequest {
        group: "g".into(),
        tenant: DEFAULT_TENANT.into(),
        resource: 7,
        partition: 0,
        leader_epoch: -1,
    });
    let write = Request::WriteShareState(WriteShareStateRequest {
        group: "g".into(),
        tenant: DEFAULT_TENANT.into(),
        resource: 7,
        partition: 0,
        leader_epoch: 1,
        state_epoch: 0,
        write: 1,
        start_offset: 0,
        batches: vec![],
    });
    for r in [&read, &write] {
        assert!(a.check(&Principal::Node(2), "h", r).is_ok(), "a node sends {r:?}");
        assert!(a.check(&principal("root"), "h", r).is_err(), "a cluster admin may not send {r:?}");
        assert!(a.check(&principal("mon"), "h", r).is_err());
    }
}

#[test]
fn binding_an_auditor_needs_0_4() {
    let auditor = RoleBinding {
        subject: Subject::User("aud".into()),
        role: Role::ClusterAuditor,
        tenant: String::new(),
        prefix: String::new(),
    };
    let viewer = RoleBinding { role: Role::ClusterViewer, ..auditor.clone() };
    assert_eq!(bindings_need(std::slice::from_ref(&viewer)), 0);
    assert_eq!(bindings_need(&[viewer, auditor]), crate::version::AUDIT_SINCE);
}

// Roles and Kafka ACLs in one check (ADR 0156).

mod acls {
    use lotse_auth::acl::{Acl, AclOperation as Op, Acls, PatternType, Permission, ResourceType as Rt};
    use lotse_auth::roles::{Grants, Operation, Role, RoleBinding, Subject};
    use lotse_proto::*;

    use super::super::*;

    const HOST: &str = "10.0.0.1";
    /// `orders` and `payments` in `shop`, `orders` in `lab`.
    const ORDERS: u64 = 10;
    const PAYMENTS: u64 = 11;
    const LAB_ORDERS: u64 = 20;

    fn user(name: &str) -> Principal {
        Principal::User { name: name.into(), groups: vec![] }
    }

    fn bind(user: &str, role: Role, tenant: &str, prefix: &str) -> RoleBinding {
        RoleBinding { subject: Subject::User(user.into()), role, tenant: tenant.into(), prefix: prefix.into() }
    }

    fn acl(rt: Rt, name: &str, pattern: PatternType, principal: &str, op: Op, permission: Permission) -> Acl {
        Acl {
            resource_type: rt,
            resource_name: name.into(),
            pattern,
            principal: principal.into(),
            host: "*".into(),
            operation: op,
            permission,
        }
    }

    fn allow(rt: Rt, name: &str, principal: &str, op: Op) -> Acl {
        acl(rt, name, PatternType::Literal, principal, op, Permission::Allow)
    }

    fn deny(rt: Rt, name: &str, principal: &str, op: Op) -> Acl {
        acl(rt, name, PatternType::Literal, principal, op, Permission::Deny)
    }

    fn cluster(principal: &str, op: Op, permission: Permission) -> Acl {
        acl(Rt::Cluster, lotse_auth::acl::CLUSTER_NAME, PatternType::Literal, principal, op, permission)
    }

    /// `root` a cluster admin, in `shop` a tenant admin `ta`, a producer `p`
    /// and a consumer `c`; `alice` and `bob` have no role; `shop_acls` and
    /// `lab_acls` the tenants' ACLs.
    fn access(shop_acls: Vec<Acl>, lab_acls: Vec<Acl>) -> Access {
        let bindings = [
            bind("root", Role::ClusterAdmin, "", ""),
            bind("ta", Role::TenantAdmin, "shop", ""),
            bind("p", Role::Producer, "shop", ""),
            bind("c", Role::Consumer, "shop", ""),
        ];
        let mut acls = BTreeMap::new();
        for (tenant, list) in [("shop", shop_acls), ("lab", lab_acls)] {
            if !list.is_empty() {
                acls.insert(tenant.to_string(), Acls { acls: list.into_iter().collect() });
            }
        }
        Access {
            grants: Grants { bindings: bindings.into_iter().collect() },
            tenants: ["default", "shop", "lab"].iter().map(|t| (t.to_string(), config_source::DYNAMIC)).collect(),
            resources: [
                (ORDERS, ("orders".to_string(), "shop".to_string())),
                (PAYMENTS, ("payments".to_string(), "shop".to_string())),
                (LAB_ORDERS, ("orders".to_string(), "lab".to_string())),
            ]
            .into_iter()
            .collect(),
            acls,
            ..Access::default()
        }
    }

    fn fetch(id: u64) -> Request {
        Request::Fetch(FetchRequest {
            max_wait_ms: 0,
            min_bytes: 0,
            max_bytes: 0,
            isolation: 0,
            resources: vec![FetchResource { resource_id: id, partitions: vec![] }],
            allow_follower: false,
            zone: None,
        })
    }

    fn produce(id: u64) -> Request {
        Request::Produce(ProduceRequest {
            txn_id: None,
            tenant: "shop".into(),
            timeout_ms: 0,
            resources: vec![ProduceResource { resource_id: id, partitions: vec![] }],
        })
    }

    fn create(tenant: &str, name: &str) -> Request {
        Request::CreateStream(CreateStreamRequest {
            name: name.into(),
            tenant: tenant.into(),
            partitions: 1,
            replication: 1,
            configs: vec![],
        })
    }

    fn ok(a: &Access, who: &str, r: &Request) -> bool {
        a.check(&user(who), HOST, r).is_ok()
    }

    /// A group's configs as a topic's (ADR 0156's table): changed by the tenant admin role on the group's name or
    /// an ACL `AlterConfigs` on the group, seen by any role that sees the group or an ACL `DescribeConfigs`; an
    /// ACL deny refuses either.
    #[test]
    fn group_configs_need_alter_configs_and_describe_configs_on_the_group() {
        let alter = |group: &str| {
            Request::AlterGroupConfigs(AlterGroupConfigsRequest {
                group: group.into(),
                tenant: "shop".into(),
                set: vec![],
                delete: vec![],
                validate_only: false,
            })
        };
        let describe = |groups: &[&str]| {
            Request::DescribeGroupConfigs(DescribeGroupConfigsRequest {
                groups: groups.iter().map(|g| g.to_string()).collect(),
                tenant: "shop".into(),
            })
        };
        let a = access(vec![], vec![]);
        assert!(ok(&a, "ta", &alter("pipe")) && ok(&a, "root", &alter("pipe")));
        for refused in ["c", "p", "alice"] {
            assert!(!ok(&a, refused, &alter("pipe")), "{refused} may not change a group's configs");
        }
        for seen in ["ta", "c", "p", "root"] {
            assert!(ok(&a, seen, &describe(&["pipe", "batch"])), "{seen} sees the groups' configs");
        }
        assert!(!ok(&a, "alice", &describe(&["pipe"])));
        let a = access(
            vec![
                allow(Rt::Group, "pipe", "User:alice", Op::AlterConfigs),
                allow(Rt::Group, "pipe", "User:alice", Op::DescribeConfigs),
                deny(Rt::Group, "pipe", "User:ta", Op::AlterConfigs),
                deny(Rt::Group, "pipe", "User:c", Op::DescribeConfigs),
            ],
            vec![],
        );
        assert!(ok(&a, "alice", &alter("pipe")) && ok(&a, "alice", &describe(&["pipe"])), "the ACLs allow");
        assert!(!ok(&a, "alice", &alter("batch")) && !ok(&a, "alice", &describe(&["pipe", "batch"])), "all or nothing");
        assert!(!ok(&a, "ta", &alter("pipe")) && ok(&a, "ta", &alter("batch")), "a deny refuses a tenant admin");
        assert!(!ok(&a, "c", &describe(&["pipe"])));
    }

    #[test]
    fn an_acl_allow_grants_what_no_role_does() {
        let a = access(vec![allow(Rt::Topic, "orders", "User:alice", Op::Read)], vec![]);
        assert!(ok(&a, "alice", &fetch(ORDERS)), "the ACL allows reading");
        assert!(a.may(&user("alice"), HOST, Operation::Describe, "shop", "orders"), "and seeing, which Read implies");
        assert!(!ok(&a, "alice", &produce(ORDERS)), "not writing");
        assert!(!ok(&a, "alice", &fetch(PAYMENTS)), "nor another topic");
        assert!(!ok(&a, "bob", &fetch(ORDERS)), "nor for another user");
    }

    #[test]
    fn an_acl_deny_refuses_what_a_role_allows() {
        let a = access(vec![deny(Rt::Topic, "orders", "User:c", Op::Read)], vec![]);
        assert!(!ok(&a, "c", &fetch(ORDERS)), "the deny beats the consumer role");
        assert!(ok(&a, "c", &fetch(PAYMENTS)), "other topics still allowed");
        assert!(
            a.may(&user("c"), HOST, Operation::Describe, "shop", "orders"),
            "a deny on Read leaves Describe, as in Kafka"
        );
        assert!(ok(&access(vec![], vec![]), "c", &fetch(ORDERS)), "the role alone allows");
    }

    #[test]
    fn a_prefixed_deny_beats_a_literal_allow() {
        let a = access(
            vec![
                allow(Rt::Topic, "orders", "User:alice", Op::Write),
                acl(Rt::Topic, "ord", PatternType::Prefixed, "User:alice", Op::Write, Permission::Deny),
            ],
            vec![],
        );
        assert!(!ok(&a, "alice", &produce(ORDERS)));
        assert!(ok(&a, "p", &produce(PAYMENTS)), "the producer's other topics are untouched");
    }

    #[test]
    fn a_deny_for_user_star_refuses_cluster_admins_too() {
        let a = access(vec![deny(Rt::Topic, "orders", "User:*", Op::All)], vec![]);
        for who in ["root", "ta", "p", "c"] {
            assert!(!ok(&a, who, &fetch(ORDERS)), "{who} reads");
            assert!(!ok(&a, who, &produce(ORDERS)), "{who} writes");
            assert!(!a.may(&user(who), HOST, Operation::Describe, "shop", "orders"), "{who} sees");
        }
        assert!(ok(&a, "root", &fetch(PAYMENTS)) && ok(&a, "root", &produce(PAYMENTS)), "other topics stay");
        assert!(ok(&a, "root", &fetch(LAB_ORDERS)), "the same name in another tenant stays");
        // Administration is the roles' alone: the admin stays an admin.
        assert!(a.cluster_admin(&user("root")));
        let acls = Request::CreateAcls(CreateAclsRequest { tenant: "shop".into(), acls: vec![] });
        assert!(ok(&a, "root", &acls) && ok(&a, "ta", &acls), "and manages the ACLs that lock it out");
        // A deny on the Cluster resource refuses creating where nothing else allows it.
        let no_create = access(
            vec![cluster("User:*", Op::Create, Permission::Deny), deny(Rt::Topic, "new", "User:*", Op::Create)],
            vec![],
        );
        assert!(!ok(&no_create, "root", &create("shop", "new")), "a cluster admin too");
        assert!(ok(&no_create, "root", &create("shop", "other")), "the topic's own Create still allows");
        let anon = access(vec![deny(Rt::Topic, "orders", "User:*", Op::All)], vec![]);
        assert!(anon.check(&Principal::Anonymous, HOST, &fetch(ORDERS)).is_err(), "anonymous is User:ANONYMOUS");
        assert!(anon.check(&Principal::Anonymous, HOST, &fetch(PAYMENTS)).is_ok());
    }

    #[test]
    fn an_acl_on_another_tenants_name_never_applies() {
        let a = access(
            vec![],
            vec![allow(Rt::Topic, "orders", "User:alice", Op::All), deny(Rt::Topic, "orders", "User:c", Op::Read)],
        );
        assert!(!ok(&a, "alice", &fetch(ORDERS)), "lab's allow does not reach shop's orders");
        assert!(ok(&a, "alice", &fetch(LAB_ORDERS)), "it reaches lab's");
        assert!(ok(&a, "c", &fetch(ORDERS)), "lab's deny does not reach shop");
        assert!(!a.may_acl(&user("alice"), HOST, Operation::Read, Rt::Topic, "shop", "orders"));
        let group = allow(Rt::Group, "g", "User:alice", Op::Read);
        let in_lab = access(vec![], vec![group]);
        let hb = |tenant: &str| {
            Request::GroupHeartbeat(GroupHeartbeatRequest {
                group_id: "g".into(),
                tenant: tenant.into(),
                member_id: String::new(),
                member_epoch: 0,
                rebalance_timeout_ms: 0,
                subscribed: None,
                owned: None,
                instance_id: None,
                subscribed_pattern: None,
            })
        };
        assert!(ok(&in_lab, "alice", &hb("lab")) && !ok(&in_lab, "alice", &hb("shop")), "group ids too");
    }

    #[test]
    fn an_idempotent_producer_needs_write_on_the_topic_or_idempotent_write_on_the_cluster() {
        let may = |a: &Access, who: &str| a.may_idempotent(&user(who), HOST, "shop");
        let none = access(vec![], vec![]);
        assert!(!may(&none, "alice"), "nothing allows");
        assert!(may(&none, "p"), "the producer role writes somewhere");
        assert!(may(&none, "ta"), "so does a tenant admin");
        assert!(!may(&none, "c"), "a consumer does not");
        assert!(may(&access(vec![allow(Rt::Topic, "orders", "User:alice", Op::Write)], vec![]), "alice"));
        assert!(may(&access(vec![cluster("User:alice", Op::IdempotentWrite, Permission::Allow)], vec![]), "alice"));
        assert!(!may(&access(vec![], vec![cluster("User:alice", Op::IdempotentWrite, Permission::Allow)]), "alice"));
        assert!(!may(&access(vec![allow(Rt::Topic, "orders", "User:alice", Op::Read)], vec![]), "alice"));
        let star = deny(Rt::Topic, "*", "User:*", Op::Write);
        assert!(!may(
            &access(vec![allow(Rt::Topic, "orders", "User:alice", Op::Write), star.clone()], vec![]),
            "alice"
        ));
        // A producer of the whole tenant holds IdempotentWrite on its Cluster resource by its role, whatever topics
        // deny it: an id lets it write nothing by itself.
        assert!(may(&access(vec![star.clone()], vec![]), "p"));
        let refused = cluster("User:*", Op::IdempotentWrite, Permission::Deny);
        assert!(!may(&access(vec![star.clone(), refused.clone()], vec![]), "p"), "denied both ways");
        assert!(may(&access(vec![refused], vec![]), "p"), "a Cluster deny leaves the topics' Write, as in Kafka");
        let narrow = acl(Rt::Topic, "o", PatternType::Prefixed, "User:p", Op::Write, Permission::Deny);
        assert!(may(&access(vec![narrow], vec![]), "p"), "a deny of some names leaves the role's others");
        assert!(may(&access(vec![star, cluster("User:p", Op::IdempotentWrite, Permission::Allow)], vec![]), "p"));
    }

    #[test]
    fn acl_allow_for_a_group_principal_reaches_idp_group_members() {
        let a = access(vec![allow(Rt::Topic, "orders", "Group:ops", Op::Read)], vec![]);
        let member = Principal::User { name: "bob".into(), groups: vec!["ops".into()] };
        let other = Principal::User { name: "bob".into(), groups: vec!["dev".into()] };
        assert!(a.check(&member, HOST, &fetch(ORDERS)).is_ok());
        assert!(a.check(&other, HOST, &fetch(ORDERS)).is_err());
        let d = access(vec![deny(Rt::Topic, "orders", "Group:ops", Op::Read)], vec![]);
        let consumer = Principal::User { name: "c".into(), groups: vec!["ops".into()] };
        assert!(d.check(&consumer, HOST, &fetch(ORDERS)).is_err(), "a group's deny too");
    }

    #[test]
    fn without_a_role_or_an_acl_the_request_is_refused() {
        let a = access(vec![allow(Rt::Topic, "payments", "User:bob", Op::Read)], vec![]);
        for r in [fetch(ORDERS), produce(ORDERS), create("shop", "x")] {
            assert!(!ok(&a, "alice", &r), "{r:?}");
        }
        assert!(!a.may(&user("alice"), HOST, Operation::Describe, "shop", "orders"));
    }

    #[test]
    fn an_acl_applies_from_its_host_only() {
        let from = |host: &str| Acl { host: host.into(), ..allow(Rt::Topic, "orders", "User:alice", Op::Read) };
        let a = access(vec![from("10.0.0.2")], vec![]);
        assert!(a.check(&user("alice"), "10.0.0.2", &fetch(ORDERS)).is_ok());
        assert!(a.check(&user("alice"), "10.0.0.1", &fetch(ORDERS)).is_err());
        assert_eq!(acl_host("10.0.0.2:51234"), "10.0.0.2");
        assert_eq!(acl_host("[::1]:51234"), "::1", "an IPv6 address as Kafka writes it");
        assert_eq!(acl_host("c-alice:3"), "c-alice");
    }

    #[test]
    fn native_requests_need_the_kafka_operation_of_their_kind() {
        let only = |op: Op| access(vec![allow(Rt::Topic, "orders", "User:alice", op)], vec![]);
        let delete = Request::DeleteResource(DeleteResourceRequest { resource_id: ORDERS, if_empty: false });
        let alter = Request::AlterConfigs(AlterConfigsRequest { resource_id: ORDERS, set: vec![], delete: vec![] });
        let describe = Request::DescribeConfigs(DescribeConfigsRequest { resource_ids: vec![ORDERS] });
        let offsets = Request::ListOffsets(ListOffsetsRequest {
            isolation: 0,
            resources: vec![ListOffsetsResource { resource_id: ORDERS, partitions: vec![] }],
            allow_follower: false,
        });
        assert!(ok(&only(Op::Create), "alice", &create("shop", "orders")));
        assert!(!ok(&only(Op::Alter), "alice", &create("shop", "orders")));
        assert!(ok(
            &access(vec![cluster("User:alice", Op::Create, Permission::Allow)], vec![]),
            "alice",
            &create("shop", "any")
        ));
        assert!(ok(&only(Op::Delete), "alice", &delete) && !ok(&only(Op::Alter), "alice", &delete));
        assert!(ok(&only(Op::AlterConfigs), "alice", &alter) && !ok(&only(Op::Alter), "alice", &alter));
        assert!(ok(&only(Op::DescribeConfigs), "alice", &describe) && ok(&only(Op::AlterConfigs), "alice", &describe));
        assert!(!ok(&only(Op::Describe), "alice", &describe));
        assert!(ok(&only(Op::Describe), "alice", &offsets), "ListOffsets needs Describe, as in Kafka");
        let groups = |op: Op| access(vec![allow(Rt::Group, "g", "User:alice", op)], vec![]);
        let delete_groups =
            Request::DeleteGroups(DeleteGroupsRequest { group_ids: vec!["g".into()], tenant: "shop".into() });
        assert!(ok(&groups(Op::Delete), "alice", &delete_groups) && !ok(&groups(Op::Read), "alice", &delete_groups));
        assert!(ok(&access(vec![], vec![]), "c", &delete_groups), "the consumer role still deletes (ADR 0154)");
        assert!(a_txn_id_needs_write(), "transactional ids");
    }

    fn a_txn_id_needs_write() -> bool {
        let end = Request::EndTxn(EndTxnRequest {
            tenant: "shop".into(),
            txn_id: "tx".into(),
            producer_id: 0,
            producer_epoch: 0,
            commit: false,
        });
        let with = |op: Op| access(vec![allow(Rt::TransactionalId, "tx", "User:alice", op)], vec![]);
        ok(&with(Op::Write), "alice", &end) && !ok(&with(Op::Describe), "alice", &end)
    }

    /// Review focus 2: whatever ACLs hold, administration stays the roles'.
    #[test]
    fn an_acl_never_makes_an_admin() {
        let everything = vec![
            cluster("User:alice", Op::All, Permission::Allow),
            allow(Rt::Topic, "*", "User:alice", Op::All),
            allow(Rt::Group, "*", "User:alice", Op::All),
            allow(Rt::TransactionalId, "*", "User:alice", Op::All),
            allow(Rt::DelegationToken, "*", "User:alice", Op::All),
        ];
        let a = access(everything.clone(), everything);
        let alice = user("alice");
        assert!(!a.cluster_admin(&alice) && !a.sees_cluster(&alice) && !a.audits_cluster(&alice));
        assert!(!a.knows_tenant(&alice, "shop"), "an ACL does not even show a tenant");
        let admin_only = [
            Request::CreateAcls(CreateAclsRequest { tenant: "shop".into(), acls: vec![] }),
            Request::DeleteAcls(DeleteAclsRequest { tenant: "shop".into(), filters: vec![] }),
            Request::AlterRoleBindings(AlterRoleBindingsRequest { add: vec![], remove: vec![] }),
            Request::AlterUser(AlterUserRequest {
                user: "x".into(),
                credential: None,
                credential_256: None,
                mechanisms: None,
            }),
            Request::CreateTenant(CreateTenantRequest { name: "t".into() }),
            Request::AlterQuota(AlterQuotaRequest { tenant: "shop".into(), prefix: "o".into(), bytes: None }),
            Request::AlterQuota(AlterQuotaRequest { tenant: "shop".into(), prefix: String::new(), bytes: None }),
            Request::AlterRate(AlterRateRequest {
                tenant: "shop".into(),
                subject: Some(SubjectRef { group: false, name: "x".into() }),
                in_bps: None,
                out_bps: None,
                directions: None,
            }),
            Request::AlterConnectionLimit(AlterConnectionLimitRequest { subject: None, max: None }),
            Request::DescribeUsers(Default::default()),
            Request::DescribeRoleBindings(Default::default()),
            Request::DescribeNodes(Default::default()),
        ];
        for r in &admin_only {
            assert!(!ok(&a, "alice", r), "{r:?}");
        }
        assert!(!a.role_allows(&alice, Operation::Audit, "shop", ""), "nor the tenant's audit log");
        assert!(ok(&a, "alice", &fetch(ORDERS)), "the ACLs do allow using resources");
    }

    #[test]
    fn a_refusal_by_an_acl_names_it() {
        let d = deny(Rt::Topic, "ord", "User:c", Op::Read);
        let d = Acl { pattern: PatternType::Prefixed, ..d };
        let a = access(vec![d.clone()], vec![]);
        assert_eq!(a.refusing_acl(&user("c"), HOST, &fetch(ORDERS)), Some(d));
        assert!(a.check(&user("c"), HOST, &fetch(ORDERS)).unwrap_err().contains("ACL"));
        assert_eq!(a.refusing_acl(&user("alice"), HOST, &fetch(ORDERS)), None, "no role: no ACL to name");
        assert_eq!(a.refusing_acl(&user("c"), HOST, &fetch(PAYMENTS)), None, "allowed");
    }
}

mod anonymous_unknown_tenant {
    use lotse_auth::acl::{Acl, AclOperation as Op, Acls, PatternType, Permission, ResourceType as Rt};
    use lotse_proto::*;

    use super::super::*;

    const ORDERS: u64 = 10;

    /// `orders` in `shop`, every topic op of `ops` denied to `User:*` there; `c` a consumer and `p` a producer of
    /// `shop`.
    fn access(ops: &[Op]) -> Access {
        let deny = |operation| Acl {
            resource_type: Rt::Topic,
            resource_name: "orders".into(),
            pattern: PatternType::Literal,
            principal: "User:*".into(),
            host: "*".into(),
            operation,
            permission: Permission::Deny,
        };
        let bind = |user: &str, role| lotse_auth::roles::RoleBinding {
            subject: lotse_auth::roles::Subject::User(user.into()),
            role,
            tenant: "shop".into(),
            prefix: String::new(),
        };
        Access {
            grants: lotse_auth::roles::Grants {
                bindings: [bind("c", lotse_auth::roles::Role::Consumer), bind("p", lotse_auth::roles::Role::Producer)]
                    .into_iter()
                    .collect(),
            },
            tenants: ["default", "shop"].iter().map(|t| (t.to_string(), config_source::DYNAMIC)).collect(),
            resources: [(ORDERS, ("orders".to_string(), "shop".to_string()))].into_iter().collect(),
            acls: [("shop".to_string(), Acls { acls: ops.iter().map(|o| deny(*o)).collect() })].into_iter().collect(),
            ..Access::default()
        }
    }

    /// Requests that name a transactional or group id in `tenant` and write or read `orders`.
    fn requests(tenant: &str) -> Vec<Request> {
        let orders = || vec![TxnResource { resource_id: ORDERS, partitions: vec![0] }];
        vec![
            Request::AddPartitionsToTxn(AddPartitionsToTxnRequest {
                txn_id: "tx".into(),
                tenant: tenant.into(),
                producer_id: 1,
                producer_epoch: 0,
                resources: orders(),
            }),
            Request::Produce(ProduceRequest {
                txn_id: Some("tx".into()),
                tenant: tenant.into(),
                timeout_ms: 0,
                resources: vec![ProduceResource { resource_id: ORDERS, partitions: vec![] }],
            }),
            Request::GroupHeartbeat(GroupHeartbeatRequest {
                group_id: "g".into(),
                tenant: tenant.into(),
                member_id: String::new(),
                member_epoch: 0,
                rebalance_timeout_ms: 0,
                subscribed: Some(vec![ORDERS]),
                owned: Some(orders()),
                instance_id: None,
                subscribed_pattern: None,
            }),
            Request::CommitOffsets(CommitOffsetsRequest {
                group_id: "g".into(),
                tenant: tenant.into(),
                member_id: String::new(),
                member_epoch: 0,
                resources: vec![OffsetCommitResource { resource_id: ORDERS, partitions: vec![] }],
            }),
        ]
    }

    /// Review of Task 3: an anonymous client's refusal that names no ACL is let through, so an id in a tenant that
    /// does not exist must not stop the check before the topics' ACLs are asked.
    #[test]
    fn an_unknown_tenant_does_not_let_anonymous_past_an_acl_deny() {
        let a = access(&[Op::Write, Op::Read]);
        for r in requests("zzz") {
            let acl = a.check_detail(&Principal::Anonymous, "h", &r).expect_err("the deny on orders refuses").acl;
            assert!(acl.is_some(), "the deny is what refuses {r:?}");
        }
        // Without the deny, anonymous goes on as before.
        let open = access(&[]);
        for r in requests("zzz") {
            assert!(open.check(&Principal::Anonymous, "h", &r).is_ok(), "{r:?}");
        }
    }

    /// The same requests from a signed-in principal: an unknown tenant is a real refusal, whatever ACLs say.
    #[test]
    fn an_unknown_tenant_refuses_a_signed_in_principal() {
        let open = access(&[]);
        for who in ["c", "p"] {
            let p = Principal::User { name: who.into(), groups: vec![] };
            for r in requests("zzz") {
                assert!(open.check(&p, "h", &r).is_err(), "{who} {r:?}");
            }
        }
    }
}
