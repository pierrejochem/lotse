use lotse_auth::roles::{Role, RoleBinding, Subject};
use lotse_auth::scram::ScramCredential;

use super::*;
use crate::metadata::{CertKey, Change, MetadataState, QueueChange, record_payload};

const SECRET: &str = "S3CRET";

fn secret_bytes() -> Vec<u8> {
    SECRET.as_bytes().to_vec()
}

fn at(version: u32) -> MetadataState {
    MetadataState { cluster_version: Some(version), ..Default::default() }
}

/// Every change that carries a secret, with a recognisable one.
fn changes_with_secrets() -> Vec<Change> {
    let cred = ScramCredential {
        salt: secret_bytes(),
        iterations: 4096,
        stored_key: secret_bytes(),
        server_key: secret_bytes(),
    };
    let key = CertKey { issuer: [1; 32], serial: vec![2] };
    let mut hash = [0u8; 32];
    hash[..6].copy_from_slice(SECRET.as_bytes());
    vec![
        Change::SetUser { user: "alice".into(), credential: Some(cred.clone()), credential_256: Some(cred.clone()) },
        Change::RequestCertificate {
            id: [3; 32],
            principal: "alice".into(),
            csr: secret_bytes(),
            requested_by: "root".into(),
            at_ms: 1,
        },
        Change::RequestOwnCertificate { id: [3; 32], principal: "alice".into(), csr: secret_bytes(), at_ms: 1 },
        Change::RecordCertificate {
            id: [3; 32],
            certificate: secret_bytes(),
            cert: key.clone(),
            not_before_ms: 1,
            not_after_ms: 2,
            at_ms: 1,
        },
        Change::CreateToken {
            id: 9,
            name: "ci".into(),
            owner: "alice".into(),
            hash,
            created_at_ms: 1,
            expires_at_ms: 2,
            created_by: "alice".into(),
            scram: None,
        },
        // A Kafka delegation token's (ADR 0159): its credentials stay out too.
        Change::CreateToken {
            id: crate::metadata::KAFKA_TOKEN_IDS | 9,
            name: "kafka".into(),
            owner: "alice".into(),
            hash,
            created_at_ms: 1,
            expires_at_ms: 2,
            created_by: "alice".into(),
            scram: Some(Box::new(crate::metadata::TokenScram { sha256: cred.clone(), sha512: cred.clone() })),
        },
    ]
}

#[test]
fn no_change_kind_records_a_secret() {
    let state = at(crate::version::AUDIT_SINCE);
    let hex: String = SECRET.bytes().map(|b| format!("{b:02x}")).collect();
    for c in changes_with_secrets() {
        let d = describe(&state, &c);
        for text in [&d.before, &d.after, &d.resource, &d.action] {
            assert!(!text.contains(SECRET) && !text.contains(&hex), "{c:?} shows its secret: {text}");
            assert!(!text.contains("83, 51, 67"), "{c:?} shows its secret as bytes: {text}");
        }
    }
    let set = describe(&state, &changes_with_secrets()[0]);
    assert_eq!(set.action, "set_user");
    assert_eq!(set.resource, "alice");
    assert!(set.after.contains("\"credential\":\"set\""), "{}", set.after);
}

#[test]
fn before_and_after_of_a_setting_and_bindings() {
    let mut state = at(crate::version::AUDIT_SINCE);
    let q = Change::CreateQueue {
        name: "jobs".into(),
        tenant: "shop".into(),
        voters: vec![1],
        ack_timeout_ms: 0,
        limits: Default::default(),
    };
    state.apply(5, &record_payload(&q)).unwrap();
    let id = state.id_of("jobs").unwrap();
    let alter =
        Change::AlterQueue { resource_id: id, change: QueueChange { max_deliveries: Some(3), ..Default::default() } };
    let d = describe(&state, &alter);
    assert_eq!((d.tenant.as_str(), d.action.as_str(), d.resource.as_str()), ("shop", "alter_queue", "jobs"));
    assert!(d.before.contains("max_deliveries"), "{}", d.before);
    assert!(d.after.contains("\"max_deliveries\":3"), "{}", d.after);

    let ada =
        |role| RoleBinding { subject: Subject::User("ada".into()), role, tenant: "shop".into(), prefix: String::new() };
    state.apply(6, &record_payload(&Change::SetBindings { add: vec![ada(Role::Viewer)], remove: vec![] })).unwrap();
    let swap = Change::SetBindings { add: vec![ada(Role::Producer)], remove: vec![ada(Role::Viewer)] };
    let d = describe(&state, &swap);
    assert!(d.before.contains("viewer") && !d.before.contains("producer"), "{}", d.before);
    assert!(d.after.contains("producer") && d.after.contains("viewer"), "{}", d.after);
    assert_eq!(d.tenant, "shop");
}

#[test]
fn plain_records_below_0_4() {
    let actor = Actor { principal: "user:root".into(), mechanism: None, group: None };
    let c = Change::CreateTenant { name: "shop".into(), incarnated: true };
    assert_eq!(attribute(&at(crate::version::THROTTLING_SINCE), &actor, c.clone()), c, "the bare change at 0.3");
    let Change::Attributed { by, change, .. } = attribute(&at(crate::version::AUDIT_SINCE), &actor, c.clone()) else {
        panic!("not attributed at 0.4")
    };
    assert_eq!((by, *change), (actor.clone(), c));
    let copied = Change::AuditCopied { index: 4 };
    assert_eq!(attribute(&at(crate::version::AUDIT_SINCE), &actor, copied.clone()), copied, "never attributed");
}

#[test]
fn a_tenant_s_binding_change_shows_only_that_tenant_s_bindings() {
    // A tenant's events are read by its admins, who must not learn what
    // the subject holds elsewhere (ADR 0039).
    let mut state = at(crate::version::AUDIT_SINCE);
    let ada = |role, tenant: &str| RoleBinding {
        subject: Subject::User("ada".into()),
        role,
        tenant: tenant.into(),
        prefix: String::new(),
    };
    let held = vec![ada(Role::TenantAdmin, "lab"), ada(Role::ClusterAdmin, ""), ada(Role::Viewer, "shop")];
    state.apply(6, &record_payload(&Change::SetBindings { add: held, remove: vec![] })).unwrap();
    let d = describe(&state, &Change::SetBindings { add: vec![ada(Role::Producer, "shop")], remove: vec![] });
    assert_eq!(d.tenant, "shop");
    assert!(d.before.contains("viewer"), "{}", d.before);
    assert!(!d.before.contains("lab") && !d.before.contains("cluster-admin"), "{}", d.before);
}

#[test]
fn stored_kafka_configs_show_before_and_after() {
    let mut state = at(crate::version::KAFKA_SINCE);
    let create = Change::CreateTopic {
        name: "orders".into(),
        tenant: "shop".into(),
        partitions: vec![vec![1]],
        settings: Default::default(),
        segment_ms: 0,
        kafka_configs: std::collections::BTreeMap::from([("compression.type".to_string(), "gzip".to_string())]),
    };
    let made = describe(&state, &create);
    assert_eq!(
        (made.tenant.as_str(), made.action.as_str(), made.resource.as_str()),
        ("shop", "create_topic", "orders")
    );
    assert!(made.after.contains("\"compression.type\":\"gzip\""), "{}", made.after);
    state.apply(5, &record_payload(&create)).unwrap();
    let id = state.id_of("orders").unwrap();
    let alter = Change::AlterTopic {
        resource_id: id,
        change: Default::default(),
        segment_ms: Some(120_000),
        kafka_configs: std::collections::BTreeMap::from([("compression.type".to_string(), Some("zstd".to_string()))]),
    };
    let changed = describe(&state, &alter);
    assert_eq!(
        (changed.tenant.as_str(), changed.action.as_str(), changed.resource.as_str()),
        ("shop", "alter_topic", "orders")
    );
    assert!(changed.before.contains("\"compression.type\":\"gzip\""), "{}", changed.before);
    assert!(changed.after.contains("\"compression.type\":\"zstd\""), "{}", changed.after);
    assert!(changed.after.contains("120000"), "{}", changed.after);
}

#[test]
fn group_configs_name_the_group_and_keys() {
    let mut state = at(crate::version::KAFKA_SINCE);
    let set = Change::AlterGroupConfig {
        tenant: "shop".into(),
        group: "billing".into(),
        configs: std::collections::BTreeMap::from([("share.delivery.count.limit".to_string(), Some("3".to_string()))]),
    };
    let made = describe(&state, &set);
    assert_eq!(
        (made.tenant.as_str(), made.action.as_str(), made.resource.as_str(), made.before.as_str()),
        ("shop", "alter_group_config", "billing", "")
    );
    assert!(made.after.contains("\"share.delivery.count.limit\":\"3\""), "{}", made.after);
    state.apply(5, &record_payload(&set)).unwrap();
    let remove = Change::AlterGroupConfig {
        tenant: "shop".into(),
        group: "billing".into(),
        configs: std::collections::BTreeMap::from([("share.delivery.count.limit".to_string(), None)]),
    };
    let removed = describe(&state, &remove);
    assert!(removed.before.contains("\"share.delivery.count.limit\":\"3\""), "{}", removed.before);
    assert!(removed.after.contains("\"share.delivery.count.limit\":null"), "{}", removed.after);
    // Attributed from 0.4, as every change.
    assert!(matches!(attribute(&state, &Actor::default(), remove), Change::Attributed { .. }));
}
