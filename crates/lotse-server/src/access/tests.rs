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
        assert!(a.check(&aud, r).is_ok(), "an auditor may send {r:?}");
    }
    assert!(a.sees_cluster(&aud) && a.audits_cluster(&aud));
    let mon = principal("mon");
    for r in [Request::DescribeUsers(Default::default()), Request::DescribeRoleBindings(Default::default())] {
        assert!(a.check(&mon, &r).is_err(), "a cluster viewer may not send {r:?}");
    }
    assert!(!a.audits_cluster(&mon));
    let changes = [
        Request::AlterUser(AlterUserRequest { user: "x".into(), credential: None }),
        Request::AlterRoleBindings(AlterRoleBindingsRequest { add: vec![], remove: vec![] }),
        Request::CreateTenant(CreateTenantRequest { name: "t".into() }),
        Request::RevokeSessions(RevokeSessionsRequest { subject_kind: 0, subject: "x".into(), before_ms: 0 }),
        Request::AlterConnectionLimit(AlterConnectionLimitRequest { subject: None, max: None }),
    ];
    for r in &changes {
        assert!(a.check(&aud, r).is_err(), "an auditor may not send {r:?}");
    }
    assert!(!a.may(&aud, Operation::Read, "default", "s") && !a.may(&aud, Operation::Write, "default", "s"));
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
