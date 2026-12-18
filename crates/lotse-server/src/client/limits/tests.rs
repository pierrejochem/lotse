use lotse_auth::roles::{Role, RoleBinding, Subject};
use lotse_proto::SubjectRef;

use super::*;
use crate::metadata::record_payload;

fn binding(user: &str, role: Role, tenant: &str, prefix: &str) -> RoleBinding {
    RoleBinding { subject: Subject::User(user.into()), role, tenant: tenant.into(), prefix: prefix.into() }
}

/// Tenants `shop` and `lab`; `whole` administers all of `shop`, `ta` only
/// its `orders.` names, `v` views `shop`, `cv` views the cluster, `root`
/// is a bootstrap cluster admin.
fn world(version: u32) -> (MetadataState, Access) {
    let mut s = MetadataState::default();
    let changes = [
        Change::SetClusterVersion { version },
        Change::CreateTenant { name: "shop".into(), incarnated: true },
        Change::CreateTenant { name: "lab".into(), incarnated: true },
        Change::SetBindings {
            add: vec![
                binding("ta", Role::TenantAdmin, "shop", "orders."),
                binding("whole", Role::TenantAdmin, "shop", ""),
                binding("v", Role::Viewer, "shop", ""),
                binding("cv", Role::ClusterViewer, "", ""),
            ],
            remove: vec![],
        },
    ];
    for (i, c) in changes.iter().enumerate() {
        s.apply(i as u64 + 1, &record_payload(c)).unwrap();
    }
    let auth = crate::AuthConfig { required: true, admins: vec!["root".into()], ..crate::AuthConfig::none() };
    let access = Access::build(&auth, &[], &s);
    (s, access)
}

fn user(name: &str) -> Principal {
    Principal::User { name: name.into(), groups: vec![] }
}

fn ada() -> Option<SubjectRef> {
    Some(SubjectRef { group: false, name: "ada".into() })
}

fn rate(tenant: &str, subject: Option<SubjectRef>, in_bps: Option<u64>) -> AlterRateRequest {
    AlterRateRequest { tenant: tenant.into(), subject, in_bps, out_bps: None, directions: None }
}

fn apply(s: &mut MetadataState, at: u64, change: &Change) {
    s.apply(at, &record_payload(change)).unwrap();
}

const V: u32 = crate::version::THROTTLING_SINCE;

#[test]
fn a_tenant_admin_sets_a_users_rate() {
    let (mut s, access) = world(V);
    let c = alter_rate_change(&access, &s, &user("whole"), &rate("shop", ada(), Some(1_000))).unwrap();
    assert_eq!(
        c,
        Change::SetRate {
            tenant: "shop".into(),
            subject: Some(Subject::User("ada".into())),
            in_bps: Some(1_000),
            out_bps: None,
            by_cluster_admin: false
        }
    );
    apply(&mut s, 10, &c);
    let (code, why) = alter_rate_change(&access, &s, &user("ta"), &rate("shop", ada(), Some(5))).unwrap_err();
    assert_eq!(code, ErrorCode::UNAUTHORIZED, "a rate covers the whole tenant: {why}");
}

#[test]
fn a_tenant_admin_cannot_change_a_cluster_admins_rate() {
    let (mut s, access) = world(V);
    let c = alter_rate_change(&access, &s, &user("root"), &rate("shop", ada(), Some(1_000))).unwrap();
    apply(&mut s, 10, &c);
    let (code, why) = alter_rate_change(&access, &s, &user("whole"), &rate("shop", ada(), None)).unwrap_err();
    assert_eq!(code, ErrorCode::UNAUTHORIZED, "{why}");
    assert!(alter_rate_change(&access, &s, &user("root"), &rate("shop", ada(), None)).is_ok());
}

#[test]
fn only_a_cluster_admin_sets_tenant_rates_and_connection_limits() {
    let (s, access) = world(V);
    let (code, _) = alter_rate_change(&access, &s, &user("whole"), &rate("shop", None, Some(1))).unwrap_err();
    assert_eq!(code, ErrorCode::UNAUTHORIZED);
    assert!(alter_rate_change(&access, &s, &user("root"), &rate("shop", None, Some(1))).is_ok());
    let limit = AlterConnectionLimitRequest { subject: ada(), max: Some(3) };
    let (code, _) = alter_connection_limit_change(&access, &s, &user("whole"), &limit).unwrap_err();
    assert_eq!(code, ErrorCode::UNAUTHORIZED);
    assert_eq!(
        alter_connection_limit_change(&access, &s, &user("root"), &limit).unwrap(),
        Change::SetConnectionLimit { subject: Some(Subject::User("ada".into())), max: Some(3) }
    );
}

#[test]
fn zero_and_unknown_are_refused() {
    let (s, access) = world(V);
    let (code, _) = alter_rate_change(&access, &s, &user("root"), &rate("shop", None, Some(0))).unwrap_err();
    assert_eq!(code, ErrorCode::INVALID_REQUEST, "a rate is at least 1 byte per second");
    let none = AlterConnectionLimitRequest { subject: None, max: Some(0) };
    let (code, _) = alter_connection_limit_change(&access, &s, &user("root"), &none).unwrap_err();
    assert_eq!(code, ErrorCode::INVALID_REQUEST, "a limit is at least one connection");
    let (code, _) = alter_rate_change(&access, &s, &user("whole"), &rate("lab", ada(), Some(1))).unwrap_err();
    assert_eq!(code, ErrorCode::UNKNOWN_RESOURCE, "whole holds no role in lab");
}

#[test]
fn describe_shows_only_what_the_principal_may_see() {
    let (mut s, access) = world(V);
    let changes = [
        alter_rate_change(&access, &s, &user("root"), &rate("shop", None, Some(1_000))).unwrap(),
        alter_rate_change(&access, &s, &user("root"), &rate("lab", None, Some(2_000))).unwrap(),
        alter_connection_limit_change(
            &access,
            &s,
            &user("root"),
            &AlterConnectionLimitRequest { subject: None, max: Some(100) },
        )
        .unwrap(),
        alter_connection_limit_change(
            &access,
            &s,
            &user("root"),
            &AlterConnectionLimitRequest { subject: Some(SubjectRef { group: false, name: "v".into() }), max: Some(2) },
        )
        .unwrap(),
        alter_connection_limit_change(
            &access,
            &s,
            &user("root"),
            &AlterConnectionLimitRequest { subject: ada(), max: Some(9) },
        )
        .unwrap(),
    ];
    for (i, c) in changes.iter().enumerate() {
        apply(&mut s, 10 + i as u64, c);
    }
    let all = describe_limits_answer(&access, &s, &user("cv"), &DescribeLimitsRequest { tenant: None });
    assert_eq!((all.rates.len(), all.connection_limits.len()), (2, 3), "a cluster viewer sees everything");
    let v = describe_limits_answer(&access, &s, &user("v"), &DescribeLimitsRequest { tenant: None });
    assert!(v.rates.iter().all(|r| r.tenant == "shop"), "{:?}", v.rates);
    let mine: Vec<Option<String>> =
        v.connection_limits.iter().map(|c| c.subject.as_ref().map(|s| s.name.clone())).collect();
    assert_eq!(mine, [None, Some("v".to_string())], "the default and their own, not ada's");
    let lab = describe_limits_answer(&access, &s, &user("v"), &DescribeLimitsRequest { tenant: Some("lab".into()) });
    assert_eq!(lab.error, ErrorCode::UNKNOWN_RESOURCE);
}

/// The rates of other users and groups name them: only those who may list
/// principals (cluster admins and viewers, admins of the whole tenant) see
/// them; anyone else sees the tenant's own rate and their own.
#[test]
fn describe_names_other_principals_only_to_their_admins() {
    let (mut s, access) = world(V);
    let group = |g: &str| Some(SubjectRef { group: true, name: g.into() });
    let changes = [
        alter_rate_change(&access, &s, &user("root"), &rate("shop", None, Some(1_000))).unwrap(),
        alter_rate_change(&access, &s, &user("root"), &rate("shop", ada(), Some(10))).unwrap(),
        alter_rate_change(&access, &s, &user("root"), &rate("shop", group("oncall"), Some(20))).unwrap(),
        alter_rate_change(&access, &s, &user("root"), &rate("shop", group("readers"), Some(30))).unwrap(),
        alter_rate_change(
            &access,
            &s,
            &user("root"),
            &rate("shop", Some(SubjectRef { group: false, name: "v".into() }), Some(40)),
        )
        .unwrap(),
    ];
    for (i, c) in changes.iter().enumerate() {
        apply(&mut s, 10 + i as u64, c);
    }
    let names = |who: &Principal| -> Vec<Option<String>> {
        describe_limits_answer(&access, &s, who, &DescribeLimitsRequest { tenant: Some("shop".into()) })
            .rates
            .iter()
            .map(|r| r.subject.as_ref().map(|x| x.name.clone()))
            .collect()
    };
    for admin in ["root", "cv", "whole"] {
        assert_eq!(names(&user(admin)).len(), 5, "{admin} sees every rate");
    }
    let v = Principal::User { name: "v".into(), groups: vec!["readers".into()] };
    assert_eq!(
        names(&v),
        [None, Some("v".to_string()), Some("readers".to_string())],
        "the tenant's own, their group's and their own, not ada's or oncall's"
    );
    assert_eq!(names(&user("ta")), [None], "an admin of some names in the tenant does not list principals");
}

#[test]
fn refused_before_0_3() {
    let (s, access) = world(crate::version::QUOTAS_SINCE);
    let (code, why) = alter_rate_change(&access, &s, &user("root"), &rate("shop", None, Some(1))).unwrap_err();
    assert_eq!(code, ErrorCode::UNSUPPORTED_VERSION);
    assert!(why.contains("0.3"), "{why}");
    let req = AlterConnectionLimitRequest { subject: None, max: Some(1) };
    let (code, _) = alter_connection_limit_change(&access, &s, &user("root"), &req).unwrap_err();
    assert_eq!(code, ErrorCode::UNSUPPORTED_VERSION);
}

/// Judged on any node before the metadata leader is asked, so a refusal
/// does not wait for it.
#[test]
fn the_access_check_refuses_early_on_any_node() {
    use lotse_proto::Request;
    let (_, access) = world(V);
    let check = |who: &str, req: Request| access.check(&user(who), "h", &req).is_ok();
    let tenant_rate = || Request::AlterRate(rate("shop", None, Some(1)));
    let users_rate = || Request::AlterRate(rate("shop", ada(), Some(1)));
    let limit = || Request::AlterConnectionLimit(AlterConnectionLimitRequest { subject: None, max: Some(1) });
    let describe = || Request::DescribeLimits(DescribeLimitsRequest { tenant: None });
    assert!(check("root", tenant_rate()) && check("root", users_rate()) && check("root", limit()));
    assert!(!check("whole", tenant_rate()), "a tenant's own rate is a cluster admin's");
    assert!(check("whole", users_rate()), "an admin of the whole tenant sets users' rates");
    assert!(!check("ta", users_rate()), "an admin of a prefix does not");
    assert!(!check("whole", limit()), "connection limits are a cluster admin's");
    assert!(check("v", describe()), "anyone lists what concerns them");
}

/// One direction of `ada`'s rate in `shop` (ADR 0158): `d` 1 in, 2 out.
fn one_way(d: u8, bps: Option<u64>) -> AlterRateRequest {
    let (in_bps, out_bps) = if d == 1 { (bps, None) } else { (None, bps) };
    AlterRateRequest { tenant: "shop".into(), subject: ada(), in_bps, out_bps, directions: Some(d) }
}

fn held(s: &MetadataState) -> Option<(Option<u64>, Option<u64>)> {
    s.rates.get(&("shop".to_string(), Some(Subject::User("ada".into())))).map(|r| (r.in_bps, r.out_bps))
}

/// ADR 0158: two changes of one direction each, both judged against the
/// same applied state, both hold whichever applies first; the record and
/// back.
#[test]
fn changes_of_one_direction_keep_the_other_when_they_apply() {
    let (mut s, access) = world(crate::version::KAFKA_SINCE);
    let both = AlterRateRequest { out_bps: Some(20), ..rate("shop", ada(), Some(10)) };
    let c = alter_rate_change(&access, &s, &user("whole"), &both).unwrap();
    apply(&mut s, 10, &c);
    let a = alter_rate_change(&access, &s, &user("whole"), &one_way(1, Some(100))).unwrap();
    let b = alter_rate_change(&access, &s, &user("whole"), &one_way(2, Some(200))).unwrap();
    for c in [&a, &b] {
        assert!(matches!(c, Change::AlterRate { .. }), "{c:?}");
        assert_eq!(&crate::metadata::decode_record(&record_payload(c)).unwrap(), c, "the record and back");
    }
    apply(&mut s, 11, &a);
    apply(&mut s, 12, &b);
    assert_eq!(held(&s), Some((Some(100), Some(200))), "neither is lost");
    assert!(rate_held(&s, "shop", &Some(Subject::User("ada".into())), 1, Some(100), None));
    // Removing one direction keeps the other; removing the last removes the rate.
    let c = alter_rate_change(&access, &s, &user("whole"), &one_way(1, None)).unwrap();
    apply(&mut s, 13, &c);
    assert_eq!(held(&s), Some((None, Some(200))));
    let c = alter_rate_change(&access, &s, &user("whole"), &one_way(2, None)).unwrap();
    apply(&mut s, 14, &c);
    assert_eq!(held(&s), None);
}

/// A change that came between the leader's check and the record leaves it
/// without effect, and the answer says so: a cluster admin's rate stays.
#[test]
fn a_change_of_one_direction_does_nothing_to_a_cluster_admins_rate() {
    let (mut s, access) = world(crate::version::KAFKA_SINCE);
    let theirs = alter_rate_change(&access, &s, &user("whole"), &one_way(1, Some(5))).unwrap();
    let c = alter_rate_change(&access, &s, &user("root"), &rate("shop", ada(), Some(7))).unwrap();
    apply(&mut s, 10, &c);
    apply(&mut s, 11, &theirs);
    assert_eq!(held(&s), Some((Some(7), None)));
    assert!(!rate_held(&s, "shop", &Some(Subject::User("ada".into())), 1, Some(5), None), "refused, not success");
}

/// Tag 0 asks for a direction, values only for those named, and cluster
/// version 0.5.
#[test]
fn a_change_of_one_direction_is_checked() {
    let (s, access) = world(crate::version::KAFKA_SINCE);
    for bad in [
        AlterRateRequest { directions: Some(0), ..one_way(1, None) },
        AlterRateRequest { directions: Some(4), ..one_way(1, Some(1)) },
        AlterRateRequest { out_bps: Some(3), ..one_way(1, Some(1)) },
        AlterRateRequest { in_bps: Some(3), ..one_way(2, None) },
        one_way(1, Some(0)),
    ] {
        let (code, why) = alter_rate_change(&access, &s, &user("whole"), &bad).unwrap_err();
        assert_eq!(code, ErrorCode::INVALID_REQUEST, "{bad:?}: {why}");
    }
    let (old, access) = world(crate::version::AUDIT_SINCE);
    let (code, _) = alter_rate_change(&access, &old, &user("whole"), &one_way(1, Some(1))).unwrap_err();
    assert_eq!(code, ErrorCode::UNSUPPORTED_VERSION, "a format of 0.5");
    assert!(alter_rate_change(&access, &old, &user("whole"), &rate("shop", ada(), Some(1))).is_ok(), "as before");
}
