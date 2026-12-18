//! Roles and Kafka ACLs changing under load on a faulty cluster, checked over
//! many seeds: nothing is ever allowed that neither a role binding nor an
//! ACL allowed, and an ACL deny refuses what a role allows (ADR 0156).
//!
//! Three or five nodes require authentication. A cluster admin from the
//! configuration creates two tenants and keeps adding and removing role
//! bindings for four users (each role, either tenant, with and without a
//! name prefix) and Kafka ACLs (allow or deny, Read, Write, Describe, Create
//! or All, on a stream by name, a prefix, `*` or the Cluster resource, for one
//! user or `User:*`, from any host or one no client has), and sometimes
//! changes a user's password. Meanwhile each
//! user creates streams, produces, fetches and lists what it sees, as its
//! roles of the moment allow or not; pairs of hosts are partitioned and
//! nodes lose power.
//!
//! Checked:
//! - every request that succeeded was allowed by some binding or allow ACL
//!   the admin had asked for before the request completed: a produce by a
//!   producer or a Write ACL, a fetch by a consumer or a Read ACL, a create
//!   by a tenant admin or a Create ACL, in the resource's tenant and matching
//!   the binding's prefix or the ACL's pattern (cluster admins aside);
//! - every resource a user saw in a listing it could see the same way;
//! - nothing in a listing belongs to a tenant the user never had a role in;
//! - after healing, with the bindings and ACLs as the admin left them, every
//!   user can do exactly what they allow: a produce or fetch that a binding
//!   or an allow permits and no deny refuses succeeds, any other is refused
//!   or the resource is unknown to the user; a deny refuses cluster admins
//!   too.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use bytes::Bytes;
use lotse_auth::acl::{Acl, AclFilter, AclOperation, PatternType, Permission, ResourceType};
use lotse_auth::roles::{Operation, Role, RoleBinding, Subject};
use lotse_auth::scram::{ScramCredential, ScramHash};
use lotse_client::{Client, ClientConfig, ClientError, Credentials};
use lotse_log::LogConfig;
use lotse_proto::{ErrorCode, RoleBindingData, subject_kind};
use lotse_raft::NodeId;
use lotse_record::{Batch, BatchBuilder, BatchOptions};
use lotse_rt::{Clock, Instant, PeerIdentity, Rng, Spawn};
use lotse_server::{AuthConfig, Node, NodeConfig, NodeHandle, StateMachine};
use lotse_sim::{Sim, SimRuntime, check_seeds};

#[derive(Debug, Default)]
struct Nothing;

impl StateMachine for Nothing {
    fn apply(&mut self, _: &Batch) {}
    fn snapshot(&self) -> Bytes {
        Bytes::new()
    }
    fn restore(&mut self, _: &[u8]) -> Result<(), String> {
        Ok(())
    }
}

const TICK: Duration = Duration::from_millis(10);
const USERS: [&str; 4] = ["u0", "u1", "u2", "u3"];
const TENANTS: [&str; 2] = ["t1", "t2"];
/// Streams each tenant gets at the start; users may create more.
const NAMES: [&str; 2] = ["a-", "b-"];
const ROLES: [Role; 6] =
    [Role::TenantAdmin, Role::Producer, Role::Consumer, Role::Viewer, Role::ClusterViewer, Role::ClusterAuditor];

fn batch(value: &str) -> Bytes {
    let mut b = BatchBuilder::new(BatchOptions::default());
    b.push(0, None, Some(value.as_bytes()), &[]);
    b.finish().unwrap()
}

fn password(user: &str, generation: u32) -> String {
    format!("{user}-pw-{generation}")
}

/// A binding change the admin asked for, when, and whether the cluster
/// acknowledged it (`false`: an error, it may or may not have happened).
#[derive(Debug, Clone)]
struct Asked {
    binding: RoleBinding,
    add: bool,
    sent: Instant,
    acked: bool,
}

/// ACLs, each with the tenant that holds it.
type TenantAcls = BTreeSet<(String, Acl)>;

/// An ACL change the admin asked for, in which tenant, when, and whether the
/// cluster acknowledged it.
#[derive(Debug, Clone)]
struct AskedAcl {
    tenant: String,
    acl: Acl,
    add: bool,
    sent: Instant,
    acked: bool,
}

/// The ACL operations the admin writes.
const ACL_OPS: [AclOperation; 5] =
    [AclOperation::Read, AclOperation::Write, AclOperation::Describe, AclOperation::Create, AclOperation::All];

/// Kafka's ACL rules, written out here rather than taken from the code under
/// test: whether `acl`, held in `held_in`, speaks for `user` about `asked` on
/// the topic `name` of `tenant` (or, with `name` `None`, the tenant's Cluster
/// resource), from a client host, which is never `elsewhere`.
fn acl_matches(acl: &Acl, held_in: &str, user: &str, tenant: &str, name: Option<&str>) -> bool {
    let principal = acl.principal == "User:*" || acl.principal == format!("User:{user}");
    let resource = match name {
        Some(name) => {
            acl.resource_type == ResourceType::Topic
                && match acl.pattern {
                    PatternType::Literal => acl.resource_name == "*" || acl.resource_name == name,
                    PatternType::Prefixed => name.starts_with(acl.resource_name.as_str()),
                }
        }
        None => acl.resource_type == ResourceType::Cluster,
    };
    held_in == tenant && principal && acl.host == "*" && resource
}

/// Whether an allow of `held` allows `asked`: itself, All, and Kafka's
/// implications of Describe.
fn implies(held: AclOperation, asked: AclOperation) -> bool {
    use AclOperation::*;
    held == asked || held == All || (asked == Describe && matches!(held, Read | Write | Delete | Alter))
}

/// The role operation a test request needs, and the ACL operation.
fn acl_op(op: Operation) -> AclOperation {
    match op {
        Operation::Describe => AclOperation::Describe,
        Operation::Read => AclOperation::Read,
        Operation::Write => AclOperation::Write,
        _ => AclOperation::Create,
    }
}

/// Whether one of `acls` (tenant, entry) allows `user` `op` on `name`, a
/// create also by Create on the Cluster resource.
fn acl_allows<'a>(
    acls: impl IntoIterator<Item = &'a (String, Acl)>,
    user: &str,
    op: Operation,
    tenant: &str,
    name: &str,
) -> bool {
    let asked = acl_op(op);
    acls.into_iter().any(|(t, a)| {
        a.permission == Permission::Allow
            && implies(a.operation, asked)
            && (acl_matches(a, t, user, tenant, Some(name))
                || (op == Operation::Admin && acl_matches(a, t, user, tenant, None)))
    })
}

/// Whether one of `acls` denies `user` `op` on `name`: a deny covers its own
/// operation and All, never what it implies.
fn acl_denies<'a>(
    acls: impl IntoIterator<Item = &'a (String, Acl)>,
    user: &str,
    op: Operation,
    tenant: &str,
    name: &str,
) -> bool {
    let asked = acl_op(op);
    acls.into_iter().any(|(t, a)| {
        a.permission == Permission::Deny
            && (a.operation == asked || a.operation == AclOperation::All)
            && acl_matches(a, t, user, tenant, Some(name))
    })
}

/// What each role may do, written out here rather than taken from the code
/// under test, so that a mistake there is not repeated in the check.
fn permits(role: Role, op: Operation) -> bool {
    use Operation::*;
    matches!(
        (role, op),
        (Role::ClusterAdmin, _)
            | (Role::TenantAdmin, Describe | Read | Write | Admin)
            | (Role::Producer, Describe | Write)
            | (Role::Consumer, Describe | Read)
            | (Role::Viewer, Describe)
            | (Role::ClusterViewer, Describe)
            | (Role::ClusterAuditor, Describe | Audit)
    )
}

/// The roles that hold in every tenant, whatever the binding names.
fn everywhere(role: Role) -> bool {
    matches!(role, Role::ClusterAdmin | Role::ClusterViewer | Role::ClusterAuditor)
}

/// Whether one of `bindings` lets `user` do `op` on `name` in `tenant`.
fn allows<'a>(
    bindings: impl IntoIterator<Item = &'a RoleBinding>,
    user: &str,
    op: Operation,
    tenant: &str,
    name: &str,
) -> bool {
    bindings.into_iter().any(|b| {
        b.subject == Subject::User(user.into())
            && permits(b.role, op)
            && (everywhere(b.role) || (b.tenant == tenant && name.starts_with(b.prefix.as_str())))
    })
}

/// What a user got done.
#[derive(Debug, Clone)]
enum Done {
    Produced { user: usize, stream: String },
    Fetched { user: usize, stream: String },
    Created { user: usize, tenant: String, stream: String },
    Saw { user: usize, names: Vec<(String, String)> },
}

#[derive(Default)]
struct History {
    asked: Vec<Asked>,
    asked_acls: Vec<AskedAcl>,
    done: Vec<(Done, Instant)>,
    /// Every stream that exists, and its tenant.
    tenant_of: BTreeMap<String, String>,
    /// Streams whose creation had an unknown outcome: by whom and in which
    /// tenant.
    maybe_created: BTreeMap<String, (usize, String)>,
}

impl History {
    /// Every binding the admin had asked to add by `t`, whatever became of
    /// it: what could possibly be in force then.
    fn ever(&self, t: Instant) -> Vec<RoleBinding> {
        self.asked.iter().filter(|a| a.add && a.sent <= t).map(|a| a.binding.clone()).collect()
    }

    /// Every allow the admin had asked to add by `t`, whatever became of it.
    fn ever_acls(&self, t: Instant) -> Vec<(String, Acl)> {
        self.asked_acls.iter().filter(|a| a.add && a.sent <= t).map(|a| (a.tenant.clone(), a.acl.clone())).collect()
    }

    /// The ACLs certainly in force at the end, and those that may be, as
    /// [`History::at_end`] reads the bindings.
    fn acls_at_end(&self) -> (TenantAcls, TenantAcls) {
        let (mut sure, mut maybe) = (BTreeSet::new(), BTreeSet::new());
        for a in &self.asked_acls {
            let key = (a.tenant.clone(), a.acl.clone());
            match (a.add, a.acked) {
                (true, true) => {
                    maybe.remove(&key);
                    sure.insert(key);
                }
                (false, true) => {
                    maybe.remove(&key);
                    sure.remove(&key);
                }
                (_, false) => {
                    sure.remove(&key);
                    maybe.insert(key);
                }
            }
        }
        (sure, maybe)
    }

    /// The bindings certainly in force at the end, and those that may be:
    /// replaying the admin's changes, a change that was not acknowledged
    /// leaves its binding in doubt until a later acknowledged change
    /// settles it.
    fn at_end(&self) -> (BTreeSet<RoleBinding>, BTreeSet<RoleBinding>) {
        let (mut sure, mut maybe) = (BTreeSet::new(), BTreeSet::new());
        for a in &self.asked {
            match (a.add, a.acked) {
                (true, true) => {
                    maybe.remove(&a.binding);
                    sure.insert(a.binding.clone());
                }
                (false, true) => {
                    maybe.remove(&a.binding);
                    sure.remove(&a.binding);
                }
                (_, false) => {
                    sure.remove(&a.binding);
                    maybe.insert(a.binding.clone());
                }
            }
        }
        (sure, maybe)
    }
}

fn subject(b: &RoleBinding) -> RoleBindingData {
    let Subject::User(u) = &b.subject else { unreachable!("only users here") };
    RoleBindingData {
        subject_kind: subject_kind::USER,
        subject: u.clone(),
        role: b.role.code(),
        tenant: b.tenant.clone(),
        prefix: b.prefix.clone(),
    }
}

fn config(id: NodeId, n: u64) -> NodeConfig {
    let peers: BTreeMap<NodeId, String> = (1..=n).map(|i| (i, format!("n{i}:7000"))).collect();
    let mut users: BTreeMap<String, ScramCredential> = BTreeMap::new();
    users.insert("root".into(), ScramCredential::new(ScramHash::Sha512, "root-pw", b"root", 4096));
    NodeConfig {
        id,
        listen: peers[&id].clone(),
        peers,
        groups: vec![1, 2],
        tick: TICK,
        election_timeout: TICK * 10,
        heartbeat_interval: TICK * 2,
        pre_vote: true,
        log: LogConfig::default(),
        client_listen: Some(format!("n{id}:9000")),
        client_addrs: (1..=n).map(|i| (i, format!("n{i}:9000"))).collect(),
        zones: Default::default(),
        streams: Vec::new(),
        queues: Vec::new(),
        exchanges: Vec::new(),
        group_session_timeout: lotse_server::DEFAULT_GROUP_SESSION_TIMEOUT,
        group_heartbeat_interval: lotse_server::DEFAULT_GROUP_HEARTBEAT_INTERVAL,
        metadata: Some(1),
        coordinator: Some(2),
        max_producers: lotse_server::DEFAULT_MAX_PRODUCERS,
        producer_expiration: lotse_server::DEFAULT_PRODUCER_EXPIRATION,
        leader_settle: lotse_server::DEFAULT_LEADER_SETTLE,
        follower_max_lag: lotse_server::DEFAULT_FOLLOWER_MAX_LAG,
        disk_free_limit: lotse_server::FreeLimit::default(),
        disk_check_interval: lotse_server::DEFAULT_DISK_CHECK_INTERVAL,
        quota_check_interval: lotse_server::DEFAULT_QUOTA_CHECK_INTERVAL,
        connections_per_ip_per_s: lotse_server::DEFAULT_CONNECTIONS_PER_IP_PER_S,
        max_batch_bytes: lotse_server::DEFAULT_MAX_BATCH_BYTES,
        kafka: None,
        audit: lotse_server::AuditConfig::default(),
        versions: Default::default(),
        retention: lotse_server::RetentionConfig::keep(),
        join: false,
        auth: AuthConfig { required: true, scram: true, users, admins: vec!["root".into()], ..AuthConfig::none() },
    }
}

fn client(rt: &SimRuntime, host: &str, user: &str, password: String, tenant: &str, n: u64) -> Client<SimRuntime> {
    Client::new(
        rt.node(host),
        ClientConfig {
            retry_for: Duration::from_secs(2),
            request_timeout: Duration::from_millis(500),
            credentials: Some(Credentials::Scram { user: user.into(), password }),
            tenant: tenant.into(),
            ..ClientConfig::new((1..=n).map(|i| format!("n{i}:9000")).collect())
        },
    )
}

/// Errors that a faulty cluster or a missing role may cause: not a
/// failure of the check.
fn expected(e: &ClientError) -> bool {
    matches!(
        e,
        ClientError::GaveUp(..)
            | ClientError::Unknown(_)
            | ClientError::UnknownStream(..)
            | ClientError::Authentication(_)
            | ClientError::ResourceExists { .. }
            | ClientError::OffsetOutOfRange { .. }
            | ClientError::Broker {
                code: ErrorCode::UNAUTHORIZED
                    | ErrorCode::UNKNOWN_RESOURCE
                    | ErrorCode::INVALID_REQUEST
                    | ErrorCode::NOT_LEADER
                    | ErrorCode::REQUEST_TIMED_OUT
                    | ErrorCode::NOT_ENOUGH_REPLICAS,
                ..
            }
    )
}

struct World {
    hosts: BTreeMap<NodeId, SimRuntime>,
    n: u64,
    running: BTreeMap<NodeId, Option<(Node<SimRuntime>, NodeHandle)>>,
    down_until: BTreeMap<NodeId, Instant>,
}

impl World {
    async fn start(&mut self, id: NodeId) {
        let node = Node::start(self.hosts[&id].clone(), config(id, self.n), |_| Nothing)
            .await
            .unwrap_or_else(|e| panic!("node {id} cannot start from its disk: {e}"));
        let handle = node.handle();
        self.running.insert(id, Some((node, handle)));
    }

    async fn crash(&mut self, rt: &SimRuntime, id: NodeId) {
        let Some(Some((node, handle))) = self.running.insert(id, None) else { return };
        handle.stop();
        let _ = node.join().await;
        self.hosts[&id].crash();
        self.down_until.insert(id, rt.now() + TICK * (5 + rt.below(60) as u32));
    }
}

/// The admin: tenants and streams first, then bindings and passwords.
async fn admin(
    rt: SimRuntime,
    n: u64,
    h: Arc<Mutex<History>>,
    generation: Arc<Mutex<Vec<(u32, bool)>>>,
    stop: Arc<AtomicBool>,
) {
    let root = client(&rt, "admin", "root", "root-pw".into(), TENANTS[0], n);
    let patient = |r: Result<(), ClientError>| {
        matches!(r, Ok(()) | Err(ClientError::Broker { code: ErrorCode::RESOURCE_EXISTS, .. }))
    };
    for t in TENANTS {
        while !patient(root.create_tenant(t).await) {}
    }
    for t in TENANTS {
        let in_t = client(&rt, "admin-setup", "root", "root-pw".into(), t, n);
        for prefix in NAMES {
            let name = format!("{prefix}{t}");
            loop {
                match in_t.create_stream(&name, 1, 3).await {
                    Ok(_) | Err(ClientError::ResourceExists { .. }) => break,
                    Err(e) => assert!(expected(&e), "{e}"),
                }
            }
            h.lock().unwrap().tenant_of.insert(name, t.into());
        }
    }
    while !stop.load(Ordering::Relaxed) {
        if rt.chance(1, 10) {
            // A new password: sessions on the old one end, new logins need it.
            let u = rt.below(USERS.len() as u64) as usize;
            let next = generation.lock().unwrap()[u].0 + 1;
            match root.set_user_password(USERS[u], &password(USERS[u], next)).await {
                Ok(_) => generation.lock().unwrap()[u] = (next, false),
                // Applied or not: the next password may already be in force.
                Err(ClientError::Unknown(_) | ClientError::GaveUp(..)) => generation.lock().unwrap()[u].1 = true,
                Err(_) => {}
            }
        } else if rt.chance(2, 5) {
            acl_change(&rt, &root, &h).await;
        } else {
            let binding = RoleBinding {
                subject: Subject::User(USERS[rt.below(USERS.len() as u64) as usize].into()),
                role: ROLES[rt.below(ROLES.len() as u64) as usize],
                tenant: TENANTS[rt.below(2) as usize].into(),
                prefix: if rt.chance(1, 2) { String::new() } else { NAMES[rt.below(2) as usize].into() },
            };
            let add = rt.chance(3, 5);
            let sent = rt.now();
            let at = h.lock().unwrap().asked.len();
            // A cluster-wide binding is one binding whatever tenant and
            // prefix the request names: so the history keeps it.
            let kept = if everywhere(binding.role) {
                RoleBinding { tenant: String::new(), prefix: String::new(), ..binding.clone() }
            } else {
                binding.clone()
            };
            h.lock().unwrap().asked.push(Asked { binding: kept, add, sent, acked: false });
            let (a, r) = if add { (vec![subject(&binding)], vec![]) } else { (vec![], vec![subject(&binding)]) };
            match root.alter_role_bindings(a, r).await {
                Ok(()) => h.lock().unwrap().asked[at].acked = true,
                // Before every node reported its release the cluster
                // version is not 0.4, and the auditor role, a format of
                // 0.4, is refused without being written (ADR 0149).
                Err(ClientError::Broker { code: ErrorCode::UNSUPPORTED_VERSION, .. })
                    if binding.role == Role::ClusterAuditor => {}
                Err(e) => assert!(expected(&e), "{e}"),
            }
        }
        rt.sleep(TICK * (5 + rt.below(20) as u32)).await;
    }
}

/// One ACL added or taken back, at random.
async fn acl_change(rt: &SimRuntime, root: &Client<SimRuntime>, h: &Arc<Mutex<History>>) {
    let tenant = TENANTS[rt.below(2) as usize].to_string();
    let principal = if rt.chance(1, 4) {
        "User:*".to_string()
    } else {
        format!("User:{}", USERS[rt.below(USERS.len() as u64) as usize])
    };
    let operation = ACL_OPS[rt.below(ACL_OPS.len() as u64) as usize];
    let (resource_type, resource_name, pattern) = match rt.below(6) {
        0 => (ResourceType::Cluster, lotse_auth::acl::CLUSTER_NAME.to_string(), PatternType::Literal),
        1 => (ResourceType::Topic, "*".to_string(), PatternType::Literal),
        2 | 3 => (ResourceType::Topic, NAMES[rt.below(2) as usize].to_string(), PatternType::Prefixed),
        _ => (ResourceType::Topic, format!("{}{tenant}", NAMES[rt.below(2) as usize]), PatternType::Literal),
    };
    let acl = Acl {
        resource_type,
        resource_name,
        pattern,
        principal,
        // Now and then a host no client connects from: such an entry never applies.
        host: if rt.chance(1, 8) { "elsewhere".into() } else { "*".into() },
        operation,
        permission: if rt.chance(1, 3) { Permission::Deny } else { Permission::Allow },
    };
    // Mostly adds, so entries accumulate; a removal takes one the admin asked for.
    let add = rt.chance(3, 5) || h.lock().unwrap().asked_acls.iter().all(|a| !a.add);
    let (tenant, acl) = if add {
        (tenant, acl)
    } else {
        let added: Vec<AskedAcl> = h.lock().unwrap().asked_acls.iter().filter(|a| a.add).cloned().collect();
        let a = &added[rt.below(added.len() as u64) as usize];
        (a.tenant.clone(), a.acl.clone())
    };
    let at = {
        let mut h = h.lock().unwrap();
        h.asked_acls.push(AskedAcl { tenant: tenant.clone(), acl: acl.clone(), add, sent: rt.now(), acked: false });
        h.asked_acls.len() - 1
    };
    let result = if add {
        root.create_acls(&tenant, vec![acl.clone()]).await
    } else {
        let exactly = AclFilter {
            resource_type: Some(acl.resource_type),
            resource_name: Some(acl.resource_name.clone()),
            pattern: Some(acl.pattern),
            matching: false,
            principal: Some(acl.principal.clone()),
            host: Some(acl.host.clone()),
            operation: Some(acl.operation),
            permission: Some(acl.permission),
        };
        root.delete_acls(&tenant, vec![exactly]).await.map(|_| ())
    };
    match result {
        Ok(()) => h.lock().unwrap().asked_acls[at].acked = true,
        // Before the cluster runs at 0.5 nothing is written (ADR 0156):
        // the change never happened.
        Err(ClientError::Broker { code: ErrorCode::UNSUPPORTED_VERSION, .. }) => {
            h.lock().unwrap().asked_acls.remove(at);
        }
        Err(e) => assert!(expected(&e), "{e}"),
    }
}

/// One user doing whatever comes to mind.
async fn user(
    rt: SimRuntime,
    u: usize,
    n: u64,
    h: Arc<Mutex<History>>,
    generation: Arc<Mutex<Vec<(u32, bool)>>>,
    stop: Arc<AtomicBool>,
) {
    let mut serial = 0;
    while !stop.load(Ordering::Relaxed) {
        let g = generation.lock().unwrap()[u].0;
        let tenant = TENANTS[rt.below(2) as usize];
        // Sometimes the wrong password: never lets anything through.
        let pw = if rt.chance(1, 20) { password(USERS[u], g + 7) } else { password(USERS[u], g) };
        let c = client(&rt, &format!("user{u}-{serial}"), USERS[u], pw, tenant, n);
        serial += 1;
        // Nothing to work on until the admin has made the first streams.
        rt.sleep(TICK).await;
        for _ in 0..5 {
            let streams: Vec<String> = h.lock().unwrap().tenant_of.keys().cloned().collect();
            if streams.is_empty() {
                break;
            }
            let stream = streams[rt.below(streams.len() as u64) as usize].clone();
            let what = match rt.below(4) {
                0 => c.produce(&stream, 0, batch("x")).await.map(|_| Done::Produced { user: u, stream }),
                1 => c.fetch(&stream, 0, 0, TICK).await.map(|_| Done::Fetched { user: u, stream }),
                2 => {
                    let name = format!("{}{}-{u}-{serial}", NAMES[rt.below(2) as usize], tenant);
                    match c.create_stream(&name, 1, 1 + rt.below(2) as u8).await {
                        // The name is this attempt's own: if it exists, an
                        // earlier try of this same request created it and
                        // its answer was lost.
                        Ok(_) | Err(ClientError::ResourceExists { .. }) => {
                            h.lock().unwrap().tenant_of.insert(name.clone(), tenant.into());
                            Ok(Done::Created { user: u, tenant: tenant.into(), stream: name })
                        }
                        Err(e @ (ClientError::Unknown(_) | ClientError::GaveUp(..))) => {
                            h.lock().unwrap().maybe_created.insert(name.clone(), (u, tenant.into()));
                            Err(e)
                        }
                        Err(e) => Err(e),
                    }
                }
                _ => c.metadata(&[]).await.map(|m| Done::Saw {
                    user: u,
                    names: m.resources.into_iter().map(|r| (r.name, r.tenant)).collect(),
                }),
            };
            match what {
                Ok(done) => h.lock().unwrap().done.push((done, rt.now())),
                Err(e) => assert!(expected(&e), "user {u}: {e}"),
            }
            rt.sleep(TICK * (1 + rt.below(10) as u32)).await;
        }
    }
}

/// Whether `c` logs in: `Ok(Ok)` if it does, `Ok(Err)` if the node refused
/// its credentials, `Err` if no node answered in time.
async fn probe(rt: &SimRuntime, c: &Client<SimRuntime>, deadline: Instant) -> Result<Result<(), ()>, ()> {
    loop {
        match c.who_am_i().await {
            Ok(_) => return Ok(Ok(())),
            Err(ClientError::Authentication(_)) => return Ok(Err(())),
            Err(_) if rt.now() < deadline => continue,
            Err(_) => return Err(()),
        }
    }
}

async fn run(rt: SimRuntime) {
    let n = if rt.chance(1, 2) { 3 } else { 5 };
    rt.net().verify_peers(true);
    let mut w = World { hosts: BTreeMap::new(), n, running: BTreeMap::new(), down_until: BTreeMap::new() };
    for id in 1..=n {
        w.hosts.insert(id, rt.node(&format!("n{id}")).with_identity(Some(PeerIdentity::Node(id))));
        w.start(id).await;
    }
    let mut users: BTreeMap<String, ScramCredential> = BTreeMap::new();
    for u in USERS {
        users.insert(u.into(), ScramCredential::new(ScramHash::Sha512, &password(u, 0), u.as_bytes(), 4096));
    }
    let h = Arc::new(Mutex::new(History::default()));
    // Per user: the password generation certainly in force, and whether the
    // next one may be (a change whose outcome is unknown).
    let generation = Arc::new(Mutex::new(vec![(0u32, false); USERS.len()]));
    let stop = Arc::new(AtomicBool::new(false));
    // The users' first passwords, set like any other.
    let root = client(&rt, "boot", "root", "root-pw".into(), TENANTS[0], n);
    for u in USERS {
        while root.set_user_password(u, &password(u, 0)).await.is_err() {}
    }
    let mut tasks = vec![rt.spawn(admin(rt.clone(), n, h.clone(), generation.clone(), stop.clone()))];
    for u in 0..USERS.len() {
        tasks.push(rt.spawn(user(rt.clone(), u, n, h.clone(), generation.clone(), stop.clone())));
    }
    let mut hosts: Vec<String> = (1..=n).map(|i| format!("n{i}")).collect();
    hosts.push("admin".into());
    let end = rt.now() + Duration::from_secs(6);
    let mut partition_until = None;
    while rt.now() < end {
        rt.sleep(TICK * 2).await;
        let back: Vec<NodeId> = w.down_until.iter().filter(|(_, t)| **t <= rt.now()).map(|(id, _)| *id).collect();
        for id in back {
            w.down_until.remove(&id);
            w.start(id).await;
        }
        if partition_until.is_none() && rt.chance(1, 30) {
            let (a, b) = (&hosts[rt.below(hosts.len() as u64) as usize], &hosts[rt.below(hosts.len() as u64) as usize]);
            if a != b {
                rt.net().block(a, b);
                partition_until = Some(rt.now() + TICK * (10 + rt.below(80) as u32));
            }
        }
        if partition_until.is_some_and(|t| t <= rt.now()) {
            rt.net().heal();
            partition_until = None;
        }
        if w.running.values().all(|r| r.is_some()) && rt.chance(1, 60) {
            w.crash(&rt, 1 + rt.below(n)).await;
        }
    }
    stop.store(true, Ordering::Relaxed);
    for t in tasks {
        t.await;
    }
    rt.net().heal();
    for id in std::mem::take(&mut w.down_until).into_keys() {
        w.start(id).await;
    }

    // Nothing was ever allowed that no binding allowed.
    let h = Arc::try_unwrap(h).ok().expect("tasks done").into_inner().unwrap();
    // A deny that may not be in force yet on the node that answered proves
    // nothing while the admin changes ACLs: during the run only allows are
    // checked, denies after healing.
    let may = |u: usize, op: Operation, tenant: &str, name: &str, at: Instant| {
        allows(&h.ever(at), USERS[u], op, tenant, name) || acl_allows(&h.ever_acls(at), USERS[u], op, tenant, name)
    };
    let tenant = |s: &str| h.tenant_of.get(s).cloned().unwrap_or_default();
    for (done, at) in &h.done {
        match done {
            Done::Produced { user, stream } => {
                assert!(may(*user, Operation::Write, &tenant(stream), stream, *at), "{done:?} at {at:?}")
            }
            Done::Fetched { user, stream } => {
                assert!(may(*user, Operation::Read, &tenant(stream), stream, *at), "{done:?} at {at:?}")
            }
            Done::Created { user, tenant, stream } => {
                assert!(may(*user, Operation::Admin, tenant, stream, *at), "{done:?} at {at:?}")
            }
            Done::Saw { user, names } => {
                for (name, t) in names {
                    // A stream whose creation had an unknown outcome exists
                    // only if its creator was allowed to make it.
                    let expected = match (h.tenant_of.get(name), h.maybe_created.get(name)) {
                        (Some(t), _) => t.clone(),
                        (None, Some((creator, t))) => {
                            assert!(may(*creator, Operation::Admin, t, name, *at), "{name} made without a binding");
                            t.clone()
                        }
                        (None, None) => String::new(),
                    };
                    assert_eq!(t, &expected, "{name} is reported in its tenant");
                    assert!(may(*user, Operation::Describe, t, name, *at), "user {user} saw {name} at {at:?}");
                }
            }
        }
    }

    // With the bindings and ACLs as the admin left them, every user can do
    // exactly what they allow: certainly allowed works, certainly not
    // allowed is refused, a binding or ACL in doubt allows either.
    let (sure, maybe) = h.at_end();
    let (sure_acls, maybe_acls) = h.acls_at_end();
    let possible_acls: TenantAcls = sure_acls.union(&maybe_acls).cloned().collect();
    let deadline = rt.now() + Duration::from_secs(20);
    rt.sleep(TICK * 100).await;
    let generation = generation.lock().unwrap().clone();
    let mut denied_admin = 0;
    // The cluster admin, last: no binding of the admin's changes it, ACLs do.
    let everyone: Vec<(&str, (u32, bool))> =
        USERS.iter().enumerate().map(|(u, user)| (*user, generation[u])).chain([("root", (0, false))]).collect();
    for &(user, (sure_gen, next_maybe)) in &everyone {
        let pw = |g| if user == "root" { "root-pw".to_string() } else { password(user, g) };
        let mut c = client(&rt, &format!("final-{user}"), user, pw(sure_gen), TENANTS[0], n);
        if next_maybe {
            // Which of the two passwords is in force is unknown: the one
            // that logs in.
            let next = client(&rt, &format!("final-{user}-next"), user, pw(sure_gen + 1), TENANTS[0], n);
            if let Ok(Ok(_)) = probe(&rt, &next, deadline).await {
                c = next;
            }
        }
        let root_bindings: Vec<RoleBinding> = if user == "root" {
            vec![RoleBinding {
                subject: Subject::User("root".into()),
                role: Role::ClusterAdmin,
                tenant: String::new(),
                prefix: String::new(),
            }]
        } else {
            Vec::new()
        };
        for (stream, t) in &h.tenant_of {
            for op in [Operation::Write, Operation::Read] {
                // The client finds a stream through `Metadata`, which shows
                // only what the user may see: using it needs Describe too,
                // which a deny of Describe alone takes away.
                let judged = |op: Operation| {
                    let role_sure = allows(sure.iter().chain(&root_bindings), user, op, t, stream);
                    let role_maybe = allows(sure.iter().chain(&maybe).chain(&root_bindings), user, op, t, stream);
                    let surely = (role_sure || acl_allows(&sure_acls, user, op, t, stream))
                        && !acl_denies(&possible_acls, user, op, t, stream);
                    let possibly = (role_maybe || acl_allows(&possible_acls, user, op, t, stream))
                        && !acl_denies(&sure_acls, user, op, t, stream);
                    (surely, possibly)
                };
                let ((op_sure, op_maybe), (see_sure, see_maybe)) = (judged(op), judged(Operation::Describe));
                let (surely, possibly) = (op_sure && see_sure, op_maybe && see_maybe);
                let result = loop {
                    let r = match op {
                        Operation::Write => c.produce(stream, 0, batch("final")).await.map(|_| ()),
                        _ => c.fetch(stream, 0, 0, TICK).await.map(|_| ()),
                    };
                    match r {
                        Err(ClientError::GaveUp(..) | ClientError::Unknown(_)) if rt.now() < deadline => continue,
                        // Past the access check: the read was allowed.
                        Err(ClientError::OffsetOutOfRange { .. }) => break Ok(()),
                        other => break other,
                    }
                };
                match result {
                    Ok(()) => {
                        assert!(possibly, "{user} did {op:?} on {stream} without a binding or ACL that allows it")
                    }
                    Err(ClientError::Broker { code: ErrorCode::UNAUTHORIZED, .. } | ClientError::UnknownStream(..)) => {
                        assert!(!surely, "{user} may {op:?} on {stream} but was kept out: {result:?}");
                        if user == "root" {
                            denied_admin += 1;
                        }
                    }
                    Err(e) => panic!("{user} doing {op:?} on {stream} on the healed cluster: {e}"),
                }
            }
        }
    }
    // Keep the simulation honest: ACLs were written, and denies took effect.
    let written = h.asked_acls.iter().filter(|a| a.add && a.acked).count();
    STATS.lock().unwrap().push((written, denied_admin));
    for (_, r) in std::mem::take(&mut w.running) {
        if let Some((node, handle)) = r {
            handle.stop();
            let _ = node.join().await;
        }
    }
}

/// Per seed: ACLs acknowledged, and the cluster admin's final requests a deny refused.
static STATS: Mutex<Vec<(usize, usize)>> = Mutex::new(Vec::new());

#[test]
fn nothing_is_allowed_that_no_binding_or_acl_allowed() {
    check_seeds(20, |seed| Sim::new(seed).run(run));
    let stats = STATS.lock().unwrap();
    let written: usize = stats.iter().map(|s| s.0).sum();
    let admin_denied = stats.iter().filter(|s| s.1 > 0).count();
    eprintln!("access simulation: {} runs, {written} ACLs written, the admin denied in {admin_denied}", stats.len());
    assert!(written > 0, "ACLs were written");
}
