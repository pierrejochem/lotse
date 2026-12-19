use std::collections::{BTreeMap, BTreeSet};
use std::sync::{Arc, Mutex};

use bytes::Bytes;
use lotse_proto::{ApiKey, CreateStreamRequest, ForwardRequest, Request, Response};
use lotse_rt::Clock;
use lotse_sim::SimRuntime;

use super::*;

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

const G: GroupId = 1;

/// A one-node metadata group this node leads.
async fn led(rt: &SimRuntime) -> BTreeMap<GroupId, Replica<SimRuntime, Nothing>> {
    let cfg = lotse_raft::Config::new(1, vec![1]);
    let r = Replica::open(rt.clone(), "m", cfg, Nothing, lotse_log::LogConfig::default()).await.unwrap();
    let mut groups = BTreeMap::from([(G, r)]);
    for _ in 0..40 {
        let replica = groups.get_mut(&G).unwrap();
        replica.raft().tick();
        replica.process().await.unwrap();
    }
    assert_eq!(groups[&G].raft_ref().role(), Role::Leader);
    groups
}

/// What a view borrows.
struct Parts {
    access: crate::access::Access,
    addrs: BTreeMap<NodeId, String>,
    voters: BTreeMap<GroupId, Vec<NodeId>>,
    lagging: BTreeSet<GroupId>,
    current: BTreeMap<GroupId, BTreeSet<NodeId>>,
    deleted: crate::metadata::Deleted,
    /// The nodes the metadata state lists: 1 and 2.
    members: BTreeMap<NodeId, (String, String)>,
}

impl Parts {
    fn new() -> Parts {
        Parts {
            access: crate::access::Access::build(
                &crate::AuthConfig::none(),
                &[],
                &crate::metadata::MetadataState::default(),
            ),
            addrs: BTreeMap::new(),
            voters: BTreeMap::new(),
            lagging: BTreeSet::new(),
            current: BTreeMap::new(),
            deleted: crate::metadata::Deleted::NONE,
            members: [1, 2].into_iter().map(|n| (n, (format!("n{n}:7000"), format!("n{n}:9000")))).collect(),
        }
    }

    fn view(&self, now: lotse_rt::Instant, auth_required: bool) -> ClusterView<'_> {
        ClusterView {
            streams: &[],
            queues: &[],
            exchanges: &[],
            deleted: &self.deleted,
            group_session: Duration::from_secs(1),
            group_heartbeat: Duration::from_millis(100),
            admin: super::super::AdminView {
                metadata: Some(G),
                nodes: &[1],
                configured_groups: 1,
                voters: &self.voters,
                members: &self.members,
                ..super::super::AdminView::default()
            },
            client_addrs: &self.addrs,
            zones: &self.addrs,
            coordinator: None,
            node: super::super::NodeView { verifies_peers: true, auth_required, ..Default::default() },
            now,
            unix_ms: 0,
            access: &self.access,
            lagging: &self.lagging,
            current_voters: &self.current,
            metadata_behind: false,
        }
    }
}

fn create(name: &str) -> Request {
    Request::CreateStream(CreateStreamRequest {
        name: name.into(),
        tenant: crate::DEFAULT_TENANT.into(),
        partitions: 1,
        replication: 1,
        configs: Vec::new(),
    })
}

fn forward_of(principal: &str, inner: &Request) -> ForwardRequest {
    ForwardRequest {
        principal: principal.into(),
        mechanism: lotse_proto::session_mechanism::SCRAM_SHA_512,
        idp_groups: Vec::new(),
        peer: "10.0.0.7:5000".into(),
        request: lotse_proto::encode_request(3, inner),
        kafka_topic: None,
    }
}

/// The answers written to `outbox`, decoded as answers to `Forward`.
fn answers(outbox: &Outbox) -> Vec<Response> {
    let frames: Vec<Bytes> = outbox.queue.lock().unwrap().drain(..).collect();
    frames.into_iter().map(|f| lotse_proto::decode_response(f, ApiKey::FORWARD).unwrap().1).collect()
}

/// Node 2 forwards `inner` for `principal` to this node, the metadata leader.
async fn serve(
    clients: &mut Clients,
    view: &ClusterView<'_>,
    groups: &mut BTreeMap<GroupId, Replica<SimRuntime, Nothing>>,
    principal: &str,
    inner: &Request,
) -> Arc<Outbox> {
    let outbox = Arc::new(Outbox::default());
    let req = forward_of(principal, inner);
    clients.serve_forward(outbox.clone(), 9, req, (&Principal::Node(2), 1), view, groups).await.unwrap();
    outbox
}

#[test]
fn only_listed_requests_are_forwarded() {
    for listed in [
        create("a"),
        Request::DeleteResource(lotse_proto::DeleteResourceRequest { resource_id: 7, if_empty: false }),
        Request::CreatePartitions(lotse_proto::CreatePartitionsRequest { resource_id: 7, count: 2 }),
        Request::AlterConfigs(lotse_proto::AlterConfigsRequest { resource_id: 7, set: Vec::new(), delete: Vec::new() }),
        Request::CreateAcls(lotse_proto::CreateAclsRequest { tenant: "shop".into(), acls: Vec::new() }),
        Request::DeleteAcls(lotse_proto::DeleteAclsRequest { tenant: "shop".into(), filters: Vec::new() }),
        Request::AlterRate(lotse_proto::AlterRateRequest {
            tenant: "shop".into(),
            subject: None,
            in_bps: Some(1),
            out_bps: None,
            directions: None,
        }),
        Request::MoveLeader(lotse_proto::MoveLeaderRequest { resource_id: 7, partition: 0, node_id: 1 }),
        Request::ReassignPartition(lotse_proto::ReassignPartitionRequest {
            resource_id: 7,
            partition: 0,
            voters: vec![1],
        }),
        Request::AlterGroupConfigs(lotse_proto::AlterGroupConfigsRequest {
            group: "pipe".into(),
            tenant: "shop".into(),
            set: Vec::new(),
            delete: Vec::new(),
            validate_only: true,
        }),
    ] {
        assert!(forwardable(&listed), "{listed:?}");
    }
    lotse_sim::Sim::new(1).run(|rt| async move {
        let mut groups = led(&rt).await;
        let parts = Parts::new();
        let view = parts.view(rt.now(), false);
        let mut clients = Clients::default();
        // Writes a node could use a principal's name for, beyond the listed ones: none rides a forward.
        let unlisted = [
            Request::CreateTenant(lotse_proto::CreateTenantRequest { name: "t".into() }),
            Request::AlterRoleBindings(lotse_proto::AlterRoleBindingsRequest { add: Vec::new(), remove: Vec::new() }),
            Request::RevokeSessions(lotse_proto::RevokeSessionsRequest {
                subject_kind: lotse_proto::subject_kind::USER,
                subject: "ada".into(),
                before_ms: 0,
            }),
            Request::DescribeUsers(lotse_proto::DescribeUsersRequest::default()),
            Request::AlterConnectionLimit(lotse_proto::AlterConnectionLimitRequest { subject: None, max: Some(1) }),
            Request::RemoveNode(lotse_proto::RemoveNodeRequest { node_id: 2 }),
        ];
        for inner in &unlisted {
            assert!(!forwardable(inner), "{inner:?}");
            let outbox = serve(&mut clients, &view, &mut groups, "ada", inner).await;
            match answers(&outbox).as_slice() {
                [Response::Refused { code: ErrorCode::INVALID_REQUEST, .. }] => {}
                other => panic!("{inner:?} is refused, not run: {other:?}"),
            }
        }
        assert!(clients.admin_writes.is_empty(), "nothing was proposed");
        // A listed one runs, as the principal named.
        let outbox = serve(&mut clients, &view, &mut groups, "", &create("listed")).await;
        assert_eq!(clients.admin_writes.len(), 1, "the create is proposed");
        assert!(answers(&outbox).is_empty(), "answered once it applies");
    });
}

#[test]
fn a_forward_inside_a_forward_is_refused() {
    lotse_sim::Sim::new(2).run(|rt| async move {
        let mut groups = led(&rt).await;
        let parts = Parts::new();
        let view = parts.view(rt.now(), false);
        let mut clients = Clients::default();
        let nested = Request::Forward(forward_of("ada", &create("deep")));
        assert!(!forwardable(&nested));
        let outbox = serve(&mut clients, &view, &mut groups, "ada", &nested).await;
        match answers(&outbox).as_slice() {
            [Response::Refused { code: ErrorCode::INVALID_REQUEST, .. }] => {}
            other => panic!("refused: {other:?}"),
        }
        assert!(clients.admin_writes.is_empty(), "nothing was proposed");
        // Nor does a frame that is no request.
        let mut garbage = forward_of("ada", &create("x"));
        garbage.request = Bytes::from_static(b"\x00\x13");
        let outbox = Arc::new(Outbox::default());
        clients.serve_forward(outbox.clone(), 9, garbage, (&Principal::Node(2), 1), &view, &mut groups).await.unwrap();
        assert!(matches!(answers(&outbox).as_slice(), [Response::Refused { code: ErrorCode::INVALID_REQUEST, .. }]));
    });
}

/// A node naming nobody does not get what anonymous may do on a cluster where everyone must sign in; and only a
/// node forwards.
#[test]
fn anonymous_is_forwarded_only_where_nobody_must_sign_in() {
    lotse_sim::Sim::new(3).run(|rt| async move {
        let mut groups = led(&rt).await;
        let parts = Parts::new();
        let mut clients = Clients::default();
        let view = parts.view(rt.now(), true);
        let outbox = serve(&mut clients, &view, &mut groups, "", &create("a")).await;
        assert!(matches!(answers(&outbox).as_slice(), [Response::Refused { code: ErrorCode::UNAUTHORIZED, .. }]));
        // On a network that proves who peers are, an anonymous peer is no node.
        let outbox = Arc::new(Outbox::default());
        let req = forward_of("ada", &create("b"));
        clients.serve_forward(outbox.clone(), 9, req, (&Principal::Anonymous, 0), &view, &mut groups).await.unwrap();
        assert!(matches!(answers(&outbox).as_slice(), [Response::Refused { code: ErrorCode::UNAUTHORIZED, .. }]));
        // Nor is a user, whatever reached the handler: it checks the sender itself.
        let outbox = Arc::new(Outbox::default());
        let req = forward_of("ada", &create("c"));
        let root = Principal::User { name: "root".into(), groups: Vec::new() };
        clients.serve_forward(outbox.clone(), 9, req, (&root, 1), &view, &mut groups).await.unwrap();
        assert!(matches!(answers(&outbox).as_slice(), [Response::Refused { code: ErrorCode::UNAUTHORIZED, .. }]));
        assert!(clients.admin_writes.is_empty(), "nothing was proposed");
    });
}

/// A forward that fails lets go of the name it was creating: the client's next ask creates it again.
#[test]
fn a_failed_forward_releases_its_pending_create() {
    let mut clients = Clients::default();
    let got: Arc<Mutex<Option<Response>>> = Arc::default();
    let into = got.clone();
    let then: Then = Box::new(move |r| *into.lock().unwrap() = Some(r));
    let creating = Some((crate::DEFAULT_TENANT.to_string(), "fresh".to_string()));
    clients.forwards.pending.insert(4, Pending { then, creating });
    assert!(clients.creating_in(crate::DEFAULT_TENANT).contains("fresh"), "held while the forward is out");
    assert!(clients.creating_in("other").is_empty());
    clients.admin_forwarded(4, Forwarded::NotSent("no leader".into()));
    assert!(clients.creating_in(crate::DEFAULT_TENANT).is_empty(), "released when it fails");
    match got.lock().unwrap().take() {
        Some(Response::Refused { code: ErrorCode::NOT_LEADER, .. }) => {}
        other => panic!("told to ask again: {other:?}"),
    }
    clients.admin_forwarded(4, Forwarded::NotSent("no leader".into()));
    assert!(got.lock().unwrap().is_none(), "answered once");
}

/// A forward whose answer was lost may have been carried out: never told that nothing happened.
#[test]
fn a_lost_answer_is_not_told_to_ask_again() {
    let mut clients = Clients::default();
    let got: Arc<Mutex<Option<Response>>> = Arc::default();
    let into = got.clone();
    let then: Then = Box::new(move |r| *into.lock().unwrap() = Some(r));
    let creating = Some((crate::DEFAULT_TENANT.to_string(), "fresh".to_string()));
    clients.forwards.pending.insert(5, Pending { then, creating });
    clients.admin_forwarded(5, Forwarded::Lost("timed out".into()));
    assert!(clients.creating_in(crate::DEFAULT_TENANT).is_empty(), "released: the next ask finds or creates it");
    match got.lock().unwrap().take() {
        Some(Response::Refused { code: ErrorCode::REQUEST_TIMED_OUT, message }) => {
            assert!(message.contains("may have been carried out"), "{message}");
        }
        other => panic!("the outcome is unknown: {other:?}"),
    }
}

/// A node certificate outlives the node's membership: a node the metadata state no longer lists (drained and
/// removed) or never listed forwards nothing, and the refusal is in the audit log.
#[test]
fn a_node_the_cluster_does_not_list_cannot_forward() {
    lotse_sim::Sim::new(4).run(|rt| async move {
        let mut groups = led(&rt).await;
        let parts = Parts::new();
        let view = parts.view(rt.now(), false);
        let mut clients = Clients::default();
        clients.audit_sink.set_active(true);
        for gone in [3, 9] {
            let outbox = Arc::new(Outbox::default());
            let req = forward_of("root", &create("by-a-stranger"));
            clients
                .serve_forward(outbox.clone(), 9, req, (&Principal::Node(gone), 1), &view, &mut groups)
                .await
                .unwrap();
            match answers(&outbox).as_slice() {
                [Response::Refused { code: ErrorCode::UNAUTHORIZED, .. }] => {}
                other => panic!("node {gone} is refused: {other:?}"),
            }
        }
        assert!(clients.admin_writes.is_empty(), "nothing was proposed");
        let denied = clients.audit_sink.take(0);
        assert_eq!(denied.len(), 2, "both refusals are audited: {denied:?}");
        for e in &denied {
            assert_eq!((e.kind, e.action.as_str()), (crate::audit::Kind::Denied, "Forward"));
            assert!(e.actor.principal == "node:3" || e.actor.principal == "node:9", "{e:?}");
        }
        // A listed node forwards.
        let outbox = serve(&mut clients, &view, &mut groups, "", &create("by-a-member")).await;
        assert_eq!(clients.admin_writes.len(), 1, "the create is proposed");
        assert!(answers(&outbox).is_empty());
    });
}

/// Only a forward known not to have reached a leader is told to ask again.
#[test]
fn what_came_of_a_forward() {
    use lotse_client::ClientError;
    let key = ApiKey::CREATE_STREAM;
    let created =
        lotse_proto::CreateResponse { error: ErrorCode::NONE, resource_id: 9, error_msg: None, leader_hint: None };
    let answer = lotse_proto::encode_response(7, &Response::Create(created));
    assert!(matches!(Forwarded::of(Some(Ok(answer)), key), Forwarded::Answer(_)));
    assert!(matches!(Forwarded::of(Some(Ok(Bytes::from_static(b"x"))), key), Forwarded::Lost(_)), "undecodable");
    assert!(matches!(Forwarded::of(Some(Err(ClientError::Unknown("lost".into()))), key), Forwarded::Lost(_)));
    assert!(matches!(Forwarded::of(None, key), Forwarded::Lost(_)), "timed out");
    let refused = ClientError::Broker { code: ErrorCode::UNAUTHORIZED, message: None };
    assert!(matches!(Forwarded::of(Some(Err(refused)), key), Forwarded::NotSent(_)));
}

/// A group's configs are a metadata write a Kafka client may send any node
/// (Task 7): forwarded, the leader runs it as the principal named.
#[test]
fn a_forwarded_group_config_change_is_written_on_the_leader() {
    lotse_sim::Sim::new(5).run(|rt| async move {
        let mut groups = led(&rt).await;
        {
            let replica = groups.get_mut(&G).unwrap();
            let version = crate::metadata::Change::SetClusterVersion { version: KAFKA_SINCE };
            replica.propose_internal(crate::metadata::record(&version)).unwrap();
            for _ in 0..3 {
                replica.process().await.unwrap();
            }
        }
        let parts = Parts::new();
        let view = parts.view(rt.now(), false);
        let mut clients = Clients::default();
        let inner = Request::AlterGroupConfigs(lotse_proto::AlterGroupConfigsRequest {
            group: "pipe".into(),
            tenant: crate::DEFAULT_TENANT.into(),
            set: vec![("share.delivery.count.limit".into(), "7".into())],
            delete: Vec::new(),
            validate_only: false,
        });
        let outbox = serve(&mut clients, &view, &mut groups, "", &inner).await;
        assert_eq!(clients.admin_writes.len(), 1, "the change is proposed");
        assert!(answers(&outbox).is_empty(), "answered once it applies");
    });
}
