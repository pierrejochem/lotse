use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use lotse_auth::roles::{Role, RoleBinding, Subject};
use lotse_proto::{
    AlterGroupConfigsRequest, ApiKey, DescribeGroupConfigsRequest, ErrorCode, GroupConfigEntry, Request, RequestHeader,
    Response, group_config_source,
};
use lotse_raft::{NodeId, Role as RaftRole};
use lotse_rt::Clock;
use lotse_sim::{Sim, SimRuntime};

use super::super::{AdminView, ClientRequest, Clients, ClusterView, Dialect, NodeView, Outbox};
use crate::access::Access;
use crate::auth::Principal;
use crate::metadata::{self, Change};
use crate::replica::{Replica, StateMachine};
use crate::wire::GroupId;

#[derive(Debug, Default)]
struct Nothing;

impl StateMachine for Nothing {
    fn apply(&mut self, _: &lotse_record::Batch) {}
    fn snapshot(&self) -> Bytes {
        Bytes::new()
    }
    fn restore(&mut self, _: &[u8]) -> Result<(), String> {
        Ok(())
    }
}

type Groups = BTreeMap<GroupId, Replica<SimRuntime, Nothing>>;

const G: GroupId = 1;

fn bind(user: &str, role: Role) -> RoleBinding {
    RoleBinding { subject: Subject::User(user.into()), role, tenant: "shop".into(), prefix: String::new() }
}

/// A one-node metadata group this node leads, at cluster `version`, with
/// the tenant `shop`: `adm` its admin, `con` a consumer and `view` a
/// viewer in it; `root` a bootstrap cluster admin.
async fn world(rt: &SimRuntime, version: u32) -> Groups {
    let cfg = lotse_raft::Config::new(1, vec![1]);
    let r = Replica::open(rt.clone(), "m", cfg, Nothing, lotse_log::LogConfig::default()).await.unwrap();
    let mut groups = BTreeMap::from([(G, r)]);
    let replica = groups.get_mut(&G).unwrap();
    for _ in 0..40 {
        replica.raft().tick();
        replica.process().await.unwrap();
    }
    assert_eq!(replica.raft_ref().role(), RaftRole::Leader);
    let changes = [
        Change::SetClusterVersion { version },
        Change::CreateTenant { name: "shop".into(), incarnated: true },
        Change::SetBindings {
            add: vec![bind("adm", Role::TenantAdmin), bind("con", Role::Consumer), bind("view", Role::Viewer)],
            remove: vec![],
        },
    ];
    for c in &changes {
        replica.propose_internal(metadata::record(c)).unwrap();
    }
    for _ in 0..3 {
        replica.process().await.unwrap();
    }
    groups
}

fn access_of(groups: &Groups, required: bool) -> Access {
    let auth = crate::AuthConfig { required, admins: vec!["root".into()], ..crate::AuthConfig::none() };
    Access::build(&auth, &[], groups[&G].metadata())
}

fn user(name: &str) -> Principal {
    Principal::User { name: name.into(), groups: vec![] }
}

/// What a view borrows.
struct Parts {
    access: Access,
    addrs: BTreeMap<NodeId, String>,
    voters: BTreeMap<GroupId, Vec<NodeId>>,
    lagging: BTreeSet<GroupId>,
    current: BTreeMap<GroupId, BTreeSet<NodeId>>,
    deleted: metadata::Deleted,
    defaults: crate::KafkaGroupDefaults,
}

impl Parts {
    fn new(access: Access) -> Parts {
        Parts {
            access,
            addrs: BTreeMap::new(),
            voters: BTreeMap::new(),
            lagging: BTreeSet::new(),
            current: BTreeMap::new(),
            deleted: metadata::Deleted::NONE,
            defaults: crate::KafkaGroupDefaults::default(),
        }
    }

    fn view(&self, now: lotse_rt::Instant) -> ClusterView<'_> {
        ClusterView {
            streams: &[],
            queues: &[],
            exchanges: &[],
            deleted: &self.deleted,
            group_session: Duration::from_secs(1),
            group_heartbeat: Duration::from_millis(100),
            admin: AdminView {
                metadata: Some(G),
                nodes: &[1],
                configured_groups: 1,
                voters: &self.voters,
                ..AdminView::default()
            },
            client_addrs: &self.addrs,
            zones: &self.addrs,
            coordinator: None,
            node: NodeView { kafka_group_defaults: self.defaults, ..NodeView::default() },
            now,
            unix_ms: 0,
            access: &self.access,
            lagging: &self.lagging,
            current_voters: &self.current,
            metadata_behind: false,
        }
    }
}

/// Handles `request` from `principal`, runs a few rounds, and returns its
/// one answer and how many entries it proposed.
async fn ask(
    clients: &mut Clients,
    groups: &mut Groups,
    view: &ClusterView<'_>,
    principal: Principal,
    request: Request,
) -> (Response, u64) {
    let (outbox, key) = (Arc::new(Outbox::default()), request.api_key());
    let header = RequestHeader { api_key: key, api_version: 0, correlation_id: 1, flags: 0 };
    let req = ClientRequest {
        outbox: outbox.clone(),
        header,
        request,
        principal,
        mechanism: 0,
        read_at_least: Vec::new(),
        dialect: Dialect::Native,
    };
    let before = groups[&G].raft_ref().last_index();
    clients.handle(req, view, groups).await.unwrap();
    let proposed = groups[&G].raft_ref().last_index() - before;
    for _ in 0..5 {
        groups.get_mut(&G).unwrap().process().await.unwrap();
        clients.after_round(view, groups).await.unwrap();
    }
    let frames: Vec<Bytes> = outbox.queue.lock().unwrap().drain(..).collect();
    let answers: Vec<Response> = frames.into_iter().map(|f| lotse_proto::decode_response(f, key).unwrap().1).collect();
    match answers.as_slice() {
        [r] => (r.clone(), proposed),
        other => panic!("expected one answer, got {other:?}"),
    }
}

fn alter(tenant: &str, set: &[(&str, &str)], delete: &[&str], validate_only: bool) -> Request {
    Request::AlterGroupConfigs(AlterGroupConfigsRequest {
        group: "pipe".into(),
        tenant: tenant.into(),
        set: set.iter().map(|(k, v)| (k.to_string(), v.to_string())).collect(),
        delete: delete.iter().map(|k| k.to_string()).collect(),
        validate_only,
    })
}

fn error_of(r: &Response) -> ErrorCode {
    match r {
        Response::Admin(a) => a.error,
        Response::Refused { code, .. } => *code,
        Response::DescribeGroupConfigs(d) => d.error,
        other => panic!("{other:?}"),
    }
}

const LIMIT: &str = "share.delivery.count.limit";
const LOCK: &str = "share.record.lock.duration.ms";

#[test]
fn a_tenant_admin_alters_a_group_s_configs_and_a_consumer_is_refused() {
    Sim::new(1).run(|rt| async move {
        let mut groups = world(&rt, crate::version::KAFKA_SINCE).await;
        let parts = Parts::new(access_of(&groups, true));
        let view = parts.view(rt.now());
        let mut clients = Clients::default();
        for refused in ["con", "view", "nobody"] {
            let (r, proposed) =
                ask(&mut clients, &mut groups, &view, user(refused), alter("shop", &[(LIMIT, "7")], &[], false)).await;
            assert_eq!(error_of(&r), ErrorCode::UNAUTHORIZED, "{refused}: {r:?}");
            assert_eq!(proposed, 0, "{refused}: nothing written");
        }
        assert!(groups[&G].metadata().group_config("shop", "pipe").is_empty());
        let (r, proposed) = ask(
            &mut clients,
            &mut groups,
            &view,
            user("adm"),
            alter("shop", &[(LIMIT, "7"), (LOCK, "20000")], &[], false),
        )
        .await;
        assert_eq!(error_of(&r), ErrorCode::NONE, "{r:?}");
        assert_eq!(proposed, 1, "one record");
        let held = groups[&G].metadata().group_config("shop", "pipe").clone();
        assert_eq!(held.get(LIMIT).map(String::as_str), Some("7"), "answered once applied");
        assert_eq!(held.get(LOCK).map(String::as_str), Some("20000"));
        // A delete returns a key to its default; a cluster admin may too.
        let (r, _) = ask(&mut clients, &mut groups, &view, user("root"), alter("shop", &[], &[LOCK], false)).await;
        assert_eq!(error_of(&r), ErrorCode::NONE, "{r:?}");
        assert_eq!(groups[&G].metadata().group_config("shop", "pipe").get(LOCK), None);
        // Kafka's checks: an unknown key and a value out of range.
        for bad in [("no.such.config", "1"), (LIMIT, "1")] {
            let (r, proposed) =
                ask(&mut clients, &mut groups, &view, user("adm"), alter("shop", &[bad], &[], false)).await;
            assert_eq!(error_of(&r), ErrorCode::INVALID_REQUEST, "{bad:?}: {r:?}");
            assert_eq!(proposed, 0);
        }
    });
}

#[test]
fn validate_only_checks_and_writes_nothing() {
    Sim::new(2).run(|rt| async move {
        let mut groups = world(&rt, crate::version::KAFKA_SINCE).await;
        let parts = Parts::new(access_of(&groups, true));
        let view = parts.view(rt.now());
        let mut clients = Clients::default();
        let (r, proposed) =
            ask(&mut clients, &mut groups, &view, user("adm"), alter("shop", &[(LIMIT, "7")], &[], true)).await;
        assert_eq!((error_of(&r), proposed), (ErrorCode::NONE, 0), "{r:?}");
        assert!(groups[&G].metadata().group_config("shop", "pipe").is_empty());
        let (r, proposed) =
            ask(&mut clients, &mut groups, &view, user("adm"), alter("shop", &[(LIMIT, "1")], &[], true)).await;
        assert_eq!((error_of(&r), proposed), (ErrorCode::INVALID_REQUEST, 0), "{r:?}");
        // Validating is no way around the role check.
        let (r, proposed) =
            ask(&mut clients, &mut groups, &view, user("con"), alter("shop", &[(LIMIT, "7")], &[], true)).await;
        assert_eq!((error_of(&r), proposed), (ErrorCode::UNAUTHORIZED, 0), "{r:?}");
    });
}

#[test]
fn an_unknown_tenant_is_refused_and_nothing_is_written() {
    Sim::new(3).run(|rt| async move {
        let mut groups = world(&rt, crate::version::KAFKA_SINCE).await;
        // Without authentication the access check lets it through: the handler refuses it.
        let parts = Parts::new(access_of(&groups, false));
        let view = parts.view(rt.now());
        let mut clients = Clients::default();
        for validate_only in [false, true] {
            let request = alter("nope", &[(LIMIT, "7")], &[], validate_only);
            let (r, proposed) = ask(&mut clients, &mut groups, &view, Principal::Anonymous, request).await;
            assert_eq!((error_of(&r), proposed), (ErrorCode::UNKNOWN_RESOURCE, 0), "{r:?}");
        }
        assert!(groups[&G].metadata().group_config("nope", "pipe").is_empty());
        // With it, the access check refuses a tenant that does not exist, even to a cluster admin.
        let parts = Parts::new(access_of(&groups, true));
        let view = parts.view(rt.now());
        let (r, proposed) =
            ask(&mut clients, &mut groups, &view, user("root"), alter("nope", &[(LIMIT, "7")], &[], false)).await;
        assert_eq!((error_of(&r), proposed), (ErrorCode::UNAUTHORIZED, 0), "{r:?}");
    });
}

#[test]
fn below_cluster_version_0_5_nothing_is_written() {
    Sim::new(4).run(|rt| async move {
        let mut groups = world(&rt, crate::version::AUDIT_SINCE).await;
        let parts = Parts::new(access_of(&groups, true));
        let view = parts.view(rt.now());
        let mut clients = Clients::default();
        for validate_only in [false, true] {
            let request = alter("shop", &[(LIMIT, "7")], &[], validate_only);
            let (r, proposed) = ask(&mut clients, &mut groups, &view, user("adm"), request).await;
            assert_eq!((error_of(&r), proposed), (ErrorCode::UNSUPPORTED_VERSION, 0), "{r:?}");
        }
        assert!(groups[&G].metadata().group_config("shop", "pipe").is_empty());
    });
}

#[test]
fn describe_shows_each_value_and_its_source() {
    Sim::new(5).run(|rt| async move {
        let mut groups = world(&rt, crate::version::KAFKA_SINCE).await;
        let mut parts = Parts::new(access_of(&groups, true));
        parts.defaults.record_lock_duration_ms = Some(15_000);
        let view = parts.view(rt.now());
        let mut clients = Clients::default();
        let (r, _) =
            ask(&mut clients, &mut groups, &view, user("adm"), alter("shop", &[(LIMIT, "7")], &[], false)).await;
        assert_eq!(error_of(&r), ErrorCode::NONE, "{r:?}");
        let describe = |groups: Vec<&str>| {
            Request::DescribeGroupConfigs(DescribeGroupConfigsRequest {
                groups: groups.into_iter().map(String::from).collect(),
                tenant: "shop".into(),
            })
        };
        for who in ["view", "con", "adm"] {
            let (r, proposed) =
                ask(&mut clients, &mut groups, &view, user(who), describe(vec!["pipe", "batch", ""])).await;
            assert_eq!(proposed, 0);
            let Response::DescribeGroupConfigs(d) = r else { panic!("{who}: {r:?}") };
            assert_eq!(d.error, ErrorCode::NONE, "{who}: {d:?}");
            let names: Vec<&str> = d.groups.iter().map(|g| g.group.as_str()).collect();
            assert_eq!(names, ["pipe", "batch", ""], "in the request's order");
            let pipe = &d.groups[0];
            assert_eq!(pipe.configs.len(), 27, "every config Kafka defines");
            let entry = |key: &str| pipe.configs.iter().find(|c| c.key == key).cloned().unwrap();
            let e = |key: &str, value: Option<&str>, source| GroupConfigEntry {
                key: key.into(),
                value: value.map(String::from),
                source,
            };
            assert_eq!(entry(LIMIT), e(LIMIT, Some("7"), group_config_source::GROUP));
            assert_eq!(entry(LOCK), e(LOCK, Some("15000"), group_config_source::CLUSTER));
            let level = "share.isolation.level";
            assert_eq!(entry(level), e(level, Some("read_uncommitted"), group_config_source::KAFKA));
            let assignor = "streams.assignor.name";
            assert_eq!(entry(assignor), e(assignor, None, group_config_source::KAFKA), "Kafka's null default");
            let batch = &d.groups[1];
            assert_eq!(batch.error, ErrorCode::NONE);
            assert!(batch.configs.iter().all(|c| c.source != group_config_source::GROUP), "nothing set for it");
            assert_eq!((d.groups[2].error, d.groups[2].configs.len()), (ErrorCode::INVALID_REQUEST, 0));
        }
        // A principal without a role on the groups sees none of them.
        let (r, _) = ask(&mut clients, &mut groups, &view, user("nobody"), describe(vec!["pipe"])).await;
        assert_eq!(error_of(&r), ErrorCode::UNAUTHORIZED, "{r:?}");
    });
}

#[test]
fn a_group_config_change_rides_a_forward() {
    let request = alter("shop", &[(LIMIT, "7")], &[], false);
    assert!(super::super::forward::forwardable(&request));
    let describe = Request::DescribeGroupConfigs(DescribeGroupConfigsRequest { groups: vec![], tenant: "shop".into() });
    assert!(!super::super::forward::forwardable(&describe), "a read is no write");
    assert_eq!(request.api_key(), ApiKey::ALTER_GROUP_CONFIGS);
}
