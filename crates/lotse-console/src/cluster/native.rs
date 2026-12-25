//! A real Lotse cluster, over the native protocol through `lotse-client`.
//!
//! What exists comes from `Metadata` (resources, partitions, leaders,
//! voters, bindings); the numbers from `DescribeMetrics`, asked of every
//! node (ADR 0036). Nodes count since they started, so a rate is the
//! difference of two samples: the cluster keeps the samples of the last few
//! minutes and takes each rate over the newest sample at least
//! [`RATE_WINDOW`] old. Until there is one, rates are `null`. Samples are
//! taken at most once a second, whoever asks.
//!
//! The console has no account of its own (ADR 0019). Each principal gets a
//! seat: a client signed in as them (their SCRAM password, or their access
//! token with OAUTHBEARER, renewed as the console renews it) and its own
//! samples, so every screen shows what that principal may see and nothing
//! else. Seats nobody used for [`SEAT_IDLE`] are closed.

use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use base64::Engine as _;
use base64::engine::general_purpose::STANDARD as BASE64;
use lotse_client::{Client, ClientConfig, ClientError, Credentials, DEFAULT_TENANT};
use lotse_proto::{
    ConsumerState, DescribeMetricsResponse, ErrorCode, MetadataResponse, ResourceMetadata, RoleBindingData, kind,
    principal_kind, role, subject_kind,
};
use lotse_record::{Batch, Control, ControlType};
use lotse_rt_tokio::TokioRuntime;
use sha2::{Digest, Sha256};
use tokio::time::Instant;

use super::Cluster;
use crate::auth::{Identity, Login};
use crate::error::{ApiError, ApiResult};
use crate::metrics::{ChartSample, Visibility};
use crate::model::*;
use crate::time::rfc3339;

/// Rates are taken over at least this long.
pub const RATE_WINDOW: Duration = Duration::from_secs(5);
/// Samples are kept this long.
const HISTORY: Duration = Duration::from_secs(300);
/// A sample this young is used again instead of asking the nodes.
const FRESH: Duration = Duration::from_secs(1);
/// Whether a principal may see the whole cluster is asked again after this
/// long.
const ADMIN_FRESH: Duration = Duration::from_secs(30);
/// A seat unused this long is closed.
pub const SEAT_IDLE: Duration = Duration::from_secs(900);

/// What the cluster said at one moment.
#[derive(Debug)]
struct Sample {
    at: Instant,
    meta: MetadataResponse,
    /// Every node's metrics, or why it did not answer.
    nodes: BTreeMap<u32, Result<DescribeMetricsResponse, String>>,
}

impl Sample {
    fn answered(&self) -> impl Iterator<Item = &DescribeMetricsResponse> {
        self.nodes.values().filter_map(|r| r.as_ref().ok())
    }

    fn resource(&self, name: &str, k: u8) -> Option<&ResourceMetadata> {
        self.meta.resources.iter().find(|r| r.name == name && r.kind == k && r.error == ErrorCode::NONE)
    }

    fn resources(&self, k: u8) -> impl Iterator<Item = &ResourceMetadata> {
        self.meta.resources.iter().filter(move |r| r.kind == k && r.error == ErrorCode::NONE)
    }

    /// The leader's report of `(resource, partition)`.
    fn lead(&self, resource_id: u64, partition: u32) -> Option<(u32, &lotse_proto::PartitionMetrics)> {
        self.answered().find_map(|m| {
            m.partitions
                .iter()
                .find(|p| p.leader && p.resource_id == resource_id && p.partition == partition)
                .map(|p| (m.node_id, p))
        })
    }

    /// Every replica's report of a resource's partitions.
    fn replicas(&self, resource_id: u64) -> impl Iterator<Item = &lotse_proto::PartitionMetrics> {
        self.answered().flat_map(|m| &m.partitions).filter(move |p| p.resource_id == resource_id && p.group != 0)
    }
}

/// A rate between two samples. See the module docs.
#[derive(Debug, Clone, Copy)]
struct Window<'a> {
    now: &'a Sample,
    base: Option<&'a Sample>,
}

impl Window<'_> {
    /// Per second, the growth of `counter` summed over nodes that answered
    /// both times and did not restart in between; `None` without a base or
    /// any such node.
    fn rate(&self, counter: impl Fn(&DescribeMetricsResponse) -> u64) -> Option<f64> {
        let base = self.base?;
        let secs = (self.now.at - base.at).as_secs_f64();
        let mut sum = 0u64;
        let mut any = false;
        for (id, now) in &self.now.nodes {
            let (Ok(now), Some(Ok(then))) = (now, base.nodes.get(id)) else { continue };
            if now.uptime_ms < then.uptime_ms {
                continue; // restarted: its counters started over
            }
            sum += counter(now).saturating_sub(counter(then));
            any = true;
        }
        (any && secs > 0.0).then_some(sum as f64 / secs)
    }

    /// p99 of the produces acknowledged in the window, as the upper bound
    /// of its histogram bucket; `None` without produces.
    fn commit_p99_ms(&self) -> Option<f64> {
        let base = self.base?;
        let mut buckets = vec![0u64; lotse_proto::LATENCY_BUCKETS];
        for (id, now) in &self.now.nodes {
            let (Ok(now), Some(Ok(then))) = (now, base.nodes.get(id)) else { continue };
            if now.uptime_ms < then.uptime_ms {
                continue;
            }
            for (i, b) in buckets.iter_mut().enumerate() {
                let (n, t) = (now.commit_latency.get(i).copied(), then.commit_latency.get(i).copied());
                *b += n.unwrap_or(0).saturating_sub(t.unwrap_or(0));
            }
        }
        p99(&buckets)
    }
}

/// The upper bound, in ms, of the bucket that holds the 99th percentile.
fn p99(buckets: &[u64]) -> Option<f64> {
    let total: u64 = buckets.iter().sum();
    if total == 0 {
        return None;
    }
    let want = total - total / 100;
    let mut seen = 0;
    for (i, b) in buckets.iter().enumerate() {
        seen += b;
        if seen >= want {
            return Some((1u64 << i.min(62)) as f64);
        }
    }
    None
}

/// A real cluster. See the module docs.
#[derive(Debug)]
pub struct NativeCluster {
    id: String,
    bootstrap: Vec<String>,
    rt: TokioRuntime,
    /// By principal and how it signs in (for a password, its hash: another
    /// password is another seat, which the cluster checks anew).
    seats: Mutex<BTreeMap<SeatKey, Arc<Seat>>>,
}

/// A principal and how it signs in.
type SeatKey = (String, Vec<u8>);

/// One principal's connection to the cluster.
struct Seat {
    client: Client<TokioRuntime>,
    /// The access token the client signs in with, for OAUTHBEARER, and
    /// when it expires.
    token: Arc<Mutex<(String, Option<Instant>)>>,
    samples: Mutex<VecDeque<Arc<Sample>>>,
    /// One sample at a time: concurrent callers wait and share it.
    sampling: tokio::sync::Mutex<()>,
    used: Mutex<Instant>,
    /// Whether the principal may see the whole cluster, and since when known.
    admin: Mutex<Option<(Instant, bool)>>,
    /// Whether the principal may read the audit log, and since when known.
    auditor: Mutex<Option<(Instant, bool)>>,
}

impl std::fmt::Debug for Seat {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Seat").finish_non_exhaustive()
    }
}

fn lock<T>(m: &Mutex<T>) -> std::sync::MutexGuard<'_, T> {
    m.lock().unwrap_or_else(|p| p.into_inner())
}

impl Seat {
    fn samples(&self) -> std::sync::MutexGuard<'_, VecDeque<Arc<Sample>>> {
        lock(&self.samples)
    }

    /// A fresh sample and the base its rates are taken over.
    async fn window(&self) -> ApiResult<(Arc<Sample>, Option<Arc<Sample>>)> {
        let _turn = self.sampling.lock().await;
        let now = Instant::now();
        let fresh = self.samples().back().filter(|s| now - s.at < FRESH).cloned();
        let sample = match fresh {
            Some(s) => s,
            None => {
                let meta = self.client.metadata(&[]).await.map_err(failed)?;
                let nodes = self.client.node_metrics().await.map_err(failed)?;
                let nodes = nodes.into_iter().map(|(id, r)| (id, r.map_err(|e| e.to_string()))).collect();
                let s = Arc::new(Sample { at: Instant::now(), meta, nodes });
                let mut all = self.samples();
                all.push_back(s.clone());
                while all.front().is_some_and(|f| s.at - f.at > HISTORY) {
                    all.pop_front();
                }
                s
            }
        };
        let base = self.samples().iter().rev().find(|b| sample.at - b.at >= RATE_WINDOW).cloned();
        Ok((sample, base))
    }

    /// Whether the principal may see what belongs to the whole cluster: a
    /// cluster admin or cluster viewer (anonymous clients, on a cluster
    /// without authentication, may do everything).
    async fn sees_cluster(&self) -> ApiResult<bool> {
        if let Some((at, known)) = *lock(&self.admin)
            && at.elapsed() < ADMIN_FRESH
        {
            return Ok(known);
        }
        let me = self.client.who_am_i().await.map_err(failed)?;
        let known = me.kind == principal_kind::ANONYMOUS || me.bindings.iter().any(|b| cluster_wide(b.role));
        *lock(&self.admin) = Some((Instant::now(), known));
        Ok(known)
    }

    /// Whether the principal may read the audit log (ADR 0149): a cluster
    /// admin or auditor, or the admin of a whole tenant (an empty prefix).
    async fn may_audit(&self) -> ApiResult<bool> {
        if let Some((at, known)) = *lock(&self.auditor)
            && at.elapsed() < ADMIN_FRESH
        {
            return Ok(known);
        }
        let me = self.client.who_am_i().await.map_err(failed)?;
        let known = me.kind == principal_kind::ANONYMOUS
            || me.bindings.iter().any(|b| {
                b.role == role::CLUSTER_ADMIN
                    || b.role == role::CLUSTER_AUDITOR
                    || (b.role == role::TENANT_ADMIN && b.prefix.is_empty())
            });
        *lock(&self.auditor) = Some((Instant::now(), known));
        Ok(known)
    }
}

/// How old the oldest record of a resource is at `now_ms`, from its
/// partitions' leaders (ADR 0122); `None` while no leader says.
fn oldest_age(s: &Sample, resource_id: u64, now_ms: u64) -> Option<u64> {
    let oldest = s
        .answered()
        .flat_map(|m| &m.partitions)
        .filter(|p| p.leader && p.resource_id == resource_id)
        .filter_map(|p| p.oldest_timestamp_ms)
        .min()?;
    // A producer's clock may run ahead of the console's.
    Some(now_ms.saturating_sub(u64::try_from(oldest).unwrap_or(0)))
}

fn node_name(id: u32) -> String {
    format!("node-{id}")
}

/// A cluster version as `major.minor` (ADR 0127).
fn display(v: u32) -> String {
    format!("{}.{}", lotse_proto::cluster_version::major(v), lotse_proto::cluster_version::minor(v))
}

/// A release's numbers, for ordering releases: `0.10.1` after `0.9.3`.
fn release_order(release: &str) -> Vec<u64> {
    release.split(['.', '-', '+']).map_while(|p| p.parse().ok()).collect()
}

/// The newest cluster version every node runs with, if it is newer than
/// the one in force (ADR 0127).
fn raise_to(d: &lotse_proto::DescribeUpgradeResponse) -> Option<u32> {
    if d.nodes.is_empty() || d.nodes.iter().any(|n| n.release.is_empty()) {
        return None;
    }
    let target = d.nodes.iter().map(|n| n.newest).min()?;
    let oldest = d.nodes.iter().map(|n| n.oldest).max()?;
    (target >= oldest && d.cluster_version.is_none_or(|v| target > v)).then_some(target)
}

/// The rolling upgrade a cluster is in (ADR 0127), from where its nodes'
/// releases, the restart turn and the cluster version stand; `None` while
/// every node runs one release, no turn is held or paused, and the
/// version cannot go up.
fn upgrade_view(d: &lotse_proto::DescribeUpgradeResponse) -> Option<Upgrade> {
    let releases: BTreeSet<&str> = d.nodes.iter().map(|n| n.release.as_str()).filter(|r| !r.is_empty()).collect();
    let from = releases.iter().min_by_key(|r| release_order(r))?.to_string();
    let to = releases.iter().max_by_key(|r| release_order(r))?.to_string();
    let raise = raise_to(d);
    if from == to && d.turn.is_none() && !d.held && raise.is_none() {
        return None;
    }
    let p = |name: String, state| UpgradePhase { name, state };
    use PhaseState::{Done as D, Pending as P, Running as R};
    let phases = |s: [PhaseState; 3]| {
        vec![
            p("Takes the restart turn".into(), s[0]),
            p(format!("Restarts on {to}"), s[1]),
            p("Catches up and gives the turn back".into(), s[2]),
        ]
    };
    let mut steps: Vec<UpgradeStep> = d
        .nodes
        .iter()
        .map(|n| {
            let name = node_name(n.node_id as u32);
            let holds = d.turn.is_some_and(|t| t.node_id == n.node_id);
            if holds {
                let since = d.turn.map(|t| rfc3339(t.since_ms)).unwrap_or_default();
                UpgradeStep {
                    node: name,
                    status: chip(Tone::Warn, "Restarting"),
                    phases: phases([D, R, P]),
                    note: format!(
                        "Holds the restart turn since {since}. It gives the turn back once all its groups are ready."
                    ),
                }
            } else if n.release.is_empty() {
                UpgradeStep {
                    node: name,
                    status: chip(Tone::Info, "Not reported"),
                    phases: phases([P, P, P]),
                    note: "The node has not reported its release yet.".into(),
                }
            } else if n.release == to {
                UpgradeStep {
                    node: name,
                    status: chip(Tone::Ok, "Done"),
                    phases: phases([D, D, D]),
                    note: format!("Runs {to}, with cluster versions {} to {}.", display(n.oldest), display(n.newest)),
                }
            } else {
                UpgradeStep {
                    node: name,
                    status: chip(Tone::Info, if d.held { "Paused" } else { "Waiting" }),
                    phases: phases([P, P, P]),
                    note: if d.held {
                        format!("Runs {}. Restart turns are paused; resume to go on.", n.release)
                    } else {
                        format!(
                            "Runs {}. It restarts once it takes the turn: after the node holding it is ready, and only while its groups keep a quorum without it.",
                            n.release
                        )
                    },
                }
            }
        })
        .collect();
    // The node restarting first, then those done, then those waiting.
    steps.sort_by_key(|s| match s.status.text.as_str() {
        "Restarting" => 1,
        "Done" => 0,
        _ => 2,
    });
    Some(Upgrade {
        nodes_done: d.nodes.iter().filter(|n| n.release == to).count() as u32,
        nodes_total: d.nodes.len() as u32,
        from,
        to,
        started_by: None,
        started_at: None,
        cluster_version: d.cluster_version.map(display),
        raise_to: raise.map(display),
        groups_catching_up: 0,
        steps,
        paused_after_current: d.held,
    })
}

/// The node a partition's leader is pinned to, if any (ADR 0121).
fn pinned(p: &lotse_proto::PartitionMetadata) -> Option<String> {
    (p.pinned_leader != 0).then(|| node_name(p.pinned_leader))
}

/// A node id from the console's name for it.
fn node_id(cluster: &str, name: &str) -> ApiResult<u64> {
    name.strip_prefix("node-")
        .and_then(|id| id.parse::<u64>().ok())
        .ok_or_else(|| ApiError::BadRequest(format!("There is no node \"{name}\" in {cluster}.")))
}

/// A session as the console lists it (ADR 0121).
fn session_row(node: u32, e: &lotse_proto::SessionEntry) -> SessionRow {
    use lotse_proto::{session_mechanism, session_principal};
    let (kind, principal) = match e.principal_kind {
        session_principal::USER => ("user", e.name.clone()),
        session_principal::NODE => ("node", e.name.parse::<u32>().map_or_else(|_| e.name.clone(), node_name)),
        _ => ("anonymous", "anonymous".to_string()),
    };
    let mechanism = match e.mechanism {
        session_mechanism::CERTIFICATE => "certificate",
        session_mechanism::SCRAM_SHA_512 => "SCRAM-SHA-512",
        session_mechanism::SCRAM_SHA_256 => "SCRAM-SHA-256",
        session_mechanism::PLAIN => "PLAIN",
        session_mechanism::OAUTHBEARER => "OAUTHBEARER",
        session_mechanism::TOKEN => "LOTSE-TOKEN",
        _ => "none",
    };
    SessionRow {
        node: node_name(node),
        principal,
        kind: kind.into(),
        mechanism: mechanism.into(),
        groups: e.groups.clone(),
        peer: e.peer.clone(),
        connected_ms: e.connected_ms,
        credential_ms: e.credential_ms,
        expires_ms: (e.expires_ms != 0).then_some(e.expires_ms),
    }
}

fn chip(tone: Tone, text: &str) -> Chip {
    Chip { tone, text: text.into() }
}

/// What the user is told when a call fails.
fn failed(e: ClientError) -> ApiError {
    match e {
        ClientError::Authentication(why) => ApiError::Forbidden(format!(
            "The cluster did not accept your sign-in: {}. Sign in again.",
            why.trim_end_matches('.')
        )),
        ClientError::Broker { code: ErrorCode::UNAUTHORIZED, message } => {
            ApiError::Forbidden(message.unwrap_or_else(|| {
                "Your roles on this cluster do not allow this. Ask a cluster admin for the role.".into()
            }))
        }
        e => ApiError::Unavailable(format!(
            "No node answered: {e}. Check that the nodes run and that the console can reach them."
        )),
    }
}

/// An action's error as the console reports it: refusals with the broker's
/// reason, unknown names as not found, the rest as `failed`.
/// The subject of a rate or connection limit as the cluster names it.
fn auth_subject(s: &LimitSubject) -> ApiResult<lotse_auth::roles::Subject> {
    match s.auth.as_str() {
        "user" => Ok(lotse_auth::roles::Subject::User(s.name.clone())),
        "group" => Ok(lotse_auth::roles::Subject::Group(s.name.clone())),
        other => Err(ApiError::BadRequest(format!("A limit names a user or a group, not {other:?}."))),
    }
}

fn limit_subject(s: lotse_proto::SubjectRef) -> LimitSubject {
    LimitSubject { auth: if s.group { "group" } else { "user" }.into(), name: s.name }
}

/// A tenant's byte rates, its own first, then its users' and groups' by name.
fn rates_of(all: &[lotse_proto::RateEntry], tenant: &str) -> Vec<RateLimit> {
    let mut rates: Vec<RateLimit> = all
        .iter()
        .filter(|r| r.tenant == tenant)
        .map(|r| RateLimit {
            subject: r.subject.clone().map(limit_subject),
            in_bps: r.in_bps,
            out_bps: r.out_bps,
            set_by_cluster_admin: r.set_by_cluster_admin,
        })
        .collect();
    rates.sort_by(|a, b| a.subject.cmp(&b.subject));
    rates
}

fn refused(what: &str, e: ClientError) -> ApiError {
    match e {
        ClientError::Broker { code: ErrorCode::INVALID_REQUEST, message } => ApiError::BadRequest(format!(
            "The cluster refused {what}: {}",
            message.unwrap_or_else(|| "invalid request".into())
        )),
        ClientError::Broker { code: ErrorCode::UNKNOWN_RESOURCE, message } => {
            ApiError::NotFound(message.unwrap_or_else(|| "No such resource. It may be deleted, or you may lack the role to see it.".into()))
        }
        // The cluster has not taken the version that introduced the feature
        // (ADR 0127); its message says what to do.
        ClientError::Broker { code: ErrorCode::UNSUPPORTED_VERSION, message } => ApiError::Conflict(
            message.unwrap_or_else(|| "The cluster's version does not support this yet. Raise the cluster version on the Nodes page first.".into()),
        ),
        ClientError::UnknownStream(name, _) => ApiError::NotFound(format!("There is no \"{name}\" on this cluster.")),
        e => failed(e),
    }
}

fn tenant_of(r: &ResourceMetadata) -> Option<String> {
    (!r.tenant.is_empty()).then(|| r.tenant.clone())
}

impl NativeCluster {
    /// A cluster called `id`, reached through `bootstrap` with plain TCP on
    /// loopback: for local clusters and tests.
    pub fn new(id: impl Into<String>, bootstrap: Vec<String>) -> Self {
        // The client reads no files; the runtime's root is never used.
        NativeCluster::with_runtime(id, bootstrap, TokioRuntime::new(std::env::temp_dir()).plaintext_on_loopback())
    }

    /// A cluster called `id`, reached through `bootstrap` on `rt`'s network
    /// (TLS, normally).
    pub fn with_runtime(id: impl Into<String>, bootstrap: Vec<String>, rt: TokioRuntime) -> Self {
        NativeCluster { id: id.into(), bootstrap, rt, seats: Mutex::new(BTreeMap::new()) }
    }

    /// The seat of `who`, opened if need be; closes idle ones.
    fn seat(&self, who: &Identity) -> Arc<Seat> {
        let how = match &who.login {
            Login::None => vec![0],
            Login::Password(p) => [&[1u8][..], &Sha256::digest(p.expose().as_bytes())].concat(),
            Login::Token { .. } => vec![2],
        };
        let now = Instant::now();
        let mut seats = lock(&self.seats);
        seats.retain(|_, s| now - *lock(&s.used) < SEAT_IDLE);
        let seat = seats.entry((who.principal.clone(), how)).or_insert_with(|| {
            let token = Arc::new(Mutex::new((String::new(), None)));
            let credentials = match &who.login {
                Login::None => None,
                Login::Password(p) => {
                    Some(Credentials::Scram { user: who.principal.clone(), password: p.expose().into() })
                }
                Login::Token { .. } => {
                    let t = Arc::clone(&token);
                    Some(Credentials::OAuthBearer(Arc::new(move || lock(&t).0.clone())))
                }
            };
            let cfg = ClientConfig {
                request_timeout: Duration::from_secs(2),
                retry_for: Duration::from_secs(5),
                credentials,
                ..ClientConfig::new(self.bootstrap.clone())
            };
            Arc::new(Seat {
                client: Client::new(self.rt.clone(), cfg),
                token,
                samples: Mutex::new(VecDeque::new()),
                sampling: tokio::sync::Mutex::new(()),
                used: Mutex::new(now),
                admin: Mutex::new(None),
                auditor: Mutex::new(None),
            })
        });
        *lock(&seat.used) = now;
        if let Login::Token { token, expires } = &who.login {
            // The newest token, for the next time the client signs in; a
            // caller holding an older one (a live view opened earlier)
            // does not set it back.
            let mut held = lock(&seat.token);
            if held.1.is_none_or(|e| *expires >= e) {
                *held = (token.expose().to_owned(), Some(*expires));
            }
        }
        Arc::clone(seat)
    }

    /// The stream's retention as its settings say, the node's defaults
    /// filled in; `None` if the cluster does not answer (no metadata group,
    /// or not now).
    async fn retention(&self, who: &Identity, stream: &str) -> Option<StreamRetention> {
        let configs = self.seat(who).client.describe_configs(stream).await.ok()?;
        let limit = |key: &str| {
            let v: i64 = configs.iter().find(|c| c.key == key)?.value.parse().ok()?;
            u64::try_from(v).ok()
        };
        Some(StreamRetention { ms: limit("retention.ms"), bytes: limit("retention.bytes") })
    }

    /// How many seats are open (for tests).
    pub fn seats(&self) -> usize {
        lock(&self.seats).len()
    }

    fn nodes_of(&self, w: Window<'_>) -> Vec<Node> {
        let s = w.now;
        // Zones as the nodes name them in `Metadata` (ADR 0104).
        let zone =
            |id: u32| s.meta.brokers.iter().find(|b| b.node_id == id).map(|b| b.rack.clone()).filter(|z| !z.is_empty());
        s.nodes
            .iter()
            .map(|(&id, r)| match r {
                Ok(m) => {
                    let leads = m.partitions.iter().filter(|p| p.leader).count() as u32;
                    let mine = |f: &dyn Fn(&DescribeMetricsResponse) -> u64| {
                        w.rate(|n| if n.node_id == id { f(n) } else { 0 })
                    };
                    let role = if m.partitions.iter().any(|p| p.leader && p.group == m.metadata_group) {
                        "Metadata leader"
                    } else {
                        "Voter"
                    };
                    let h = m.host;
                    let low = m.disk.is_some_and(|d| d.low);
                    Node {
                        id: node_name(id),
                        role: role.into(),
                        zone: zone(id),
                        uptime_secs: m.uptime_ms / 1000,
                        leads,
                        replicas: m.partitions.len() as u32,
                        disk_free_bytes: h.disk_free_bytes,
                        disk_total_bytes: h.disk_total_bytes,
                        disk_free_limit_bytes: m.disk.map(|d| d.free_limit_bytes),
                        disk_low: m.disk.map(|d| d.low),
                        produce_bytes_per_sec: mine(&|n| n.partitions.iter().map(|p| p.produce_bytes).sum()),
                        net_in_bytes_per_sec: mine(&|n| n.client_in_bytes + n.peer_in_bytes),
                        net_out_bytes_per_sec: mine(&|n| n.client_out_bytes + n.peer_out_bytes),
                        connections: m.connections,
                        cpu: h.cpu_permille.map(|c| f64::from(c) / 1000.0),
                        memory_bytes: h.memory_bytes,
                        memory_limit_bytes: h.memory_limit_bytes,
                        version: m.version.clone(),
                        status: if low { chip(Tone::Critical, "Low on disk") } else { chip(Tone::Ok, "Answering") },
                    }
                }
                Err(_) => Node {
                    id: node_name(id),
                    role: "Unknown".into(),
                    zone: zone(id),
                    uptime_secs: 0,
                    leads: 0,
                    replicas: 0,
                    disk_free_bytes: None,
                    disk_total_bytes: None,
                    disk_free_limit_bytes: None,
                    disk_low: None,
                    produce_bytes_per_sec: None,
                    net_in_bytes_per_sec: None,
                    net_out_bytes_per_sec: None,
                    connections: 0,
                    cpu: None,
                    memory_bytes: None,
                    memory_limit_bytes: None,
                    version: String::new(),
                    status: chip(Tone::Critical, "Not answering"),
                },
            })
            .collect()
    }

    fn stream_row(&self, w: Window<'_>, r: &ResourceMetadata) -> StreamRow {
        let id = r.resource_id;
        StreamRow {
            name: r.name.clone(),
            tenant: tenant_of(r),
            partitions: r.partitions.len() as u32,
            in_bytes_per_sec: w
                .rate(|n| n.partitions.iter().filter(|p| p.resource_id == id).map(|p| p.produce_bytes).sum()),
            stored_bytes: w.now.replicas(id).map(|p| p.size_bytes).sum(),
        }
    }

    fn queue_row(&self, s: &Sample, r: &ResourceMetadata) -> QueueRow {
        let q = s.answered().flat_map(|m| &m.queues).find(|q| q.resource_id == r.resource_id);
        let attention = match q {
            None => Some(chip(Tone::Warn, "No leader serving it")),
            Some(q) if q.ready > 0 && q.consumers.is_empty() => Some(chip(Tone::Warn, "No consumers")),
            Some(_) => None,
        };
        QueueRow {
            name: r.name.clone(),
            tenant: tenant_of(r),
            ready: q.map_or(0, |q| q.ready),
            dead_lettered: None,
            attention,
        }
    }
}

#[async_trait]
impl Cluster for NativeCluster {
    fn id(&self) -> &str {
        &self.id
    }

    async fn summary(&self, who: &Identity) -> ApiResult<ClusterRef> {
        let (s, _) = match self.seat(who).window().await {
            Ok(w) => w,
            Err(e) => {
                return Ok(ClusterRef {
                    id: self.id.clone(),
                    nodes: 0,
                    status: e.to_string(),
                    tone: Tone::Critical,
                    demo: false,
                    tenants: true,
                    queue_options: true,
                    audit: false,
                });
            }
        };
        let (all, up) = (s.nodes.len() as u32, s.answered().count() as u32);
        // Shown next to the node count.
        let (status, tone) = if up == all {
            ("all answering".to_string(), Tone::Ok)
        } else {
            (format!("{} not answering", all - up), Tone::Critical)
        };
        Ok(ClusterRef {
            id: self.id.clone(),
            nodes: all,
            status,
            tone,
            demo: false,
            tenants: true,
            queue_options: true,
            audit: self.seat(who).may_audit().await.unwrap_or(false),
        })
    }

    async fn overview(&self, who: &Identity) -> ApiResult<Overview> {
        let (s, base) = self.seat(who).window().await?;
        let w = Window { now: &s, base: base.as_deref() };
        let nodes = self.nodes_of(w);
        let groups: BTreeSet<u64> = s.answered().flat_map(|m| m.partitions.iter().map(|p| p.group)).collect();
        let led: BTreeSet<u64> =
            s.answered().flat_map(|m| m.partitions.iter().filter(|p| p.leader).map(|p| p.group)).collect();
        let meta_group = s.answered().map(|m| m.metadata_group).find(|g| *g != 0).unwrap_or(0);
        let meta_lead = s
            .answered()
            .find_map(|m| m.partitions.iter().find(|p| p.leader && p.group == meta_group).map(|p| (m.node_id, p.term)));
        // A replica behind its leader's high watermark.
        let behind: usize = s
            .answered()
            .flat_map(|m| &m.partitions)
            .filter(|p| p.leader)
            .map(|p| p.replicas.iter().filter(|r| r.log_end < p.high_watermark).count())
            .sum();
        let mut alerts = Vec::new();
        for (id, r) in &s.nodes {
            if let Err(why) = r {
                alerts.push(Alert {
                    id: format!("node-down-{id}"),
                    tone: Tone::Critical,
                    title: format!("{} does not answer", node_name(*id)),
                    detail: format!("Its numbers are missing from every screen. {why}"),
                    node: Some(node_name(*id)),
                });
            }
        }
        for m in s.answered().filter(|m| m.disk.is_some_and(|d| d.low)) {
            alerts.push(Alert {
                id: format!("disk-low-{}", m.node_id),
                tone: Tone::Critical,
                title: format!("{} is below its free space limit", node_name(m.node_id)),
                detail: "Streams and queues with a replica on it take no new data until it has room again; reads and acks go on. Free space, or move replicas off the node.".into(),
                node: Some(node_name(m.node_id)),
            });
        }
        let leaderless = groups.difference(&led).count();
        if leaderless > 0 {
            alerts.push(Alert {
                id: "leaderless".into(),
                tone: Tone::Warn,
                title: format!("{leaderless} Raft groups report no leader"),
                detail: "Writes to them wait until a leader is elected, or until their nodes answer again.".into(),
                node: None,
            });
        }
        let consumers: usize = s.answered().flat_map(|m| &m.queues).map(|q| q.consumers.len()).sum::<usize>()
            + s.answered().flat_map(|m| &m.groups).map(|g| g.members.len()).sum::<usize>();
        let versions: BTreeSet<&str> = s.answered().map(|m| m.version.as_str()).collect();
        let health = vec![
            HealthItem {
                label: "Raft groups with a leader".into(),
                value: format!("{} of {}", led.len(), groups.len()),
                detail: "Every group needs a leader to take writes.".into(),
                chip: Some(if leaderless == 0 { chip(Tone::Ok, "All led") } else { chip(Tone::Warn, "Some without") }),
            },
            HealthItem {
                label: "Replicas behind".into(),
                value: behind.to_string(),
                detail: "Replicas that do not hold everything their leader has committed.".into(),
                chip: Some(if behind == 0 { chip(Tone::Ok, "In sync") } else { chip(Tone::Warn, "Catching up") }),
            },
            HealthItem {
                label: "Versions".into(),
                value: versions.into_iter().collect::<Vec<_>>().join(", "),
                detail: "Versions the answering nodes run.".into(),
                chip: None,
            },
        ];
        let mut busiest: Vec<StreamRow> = s.resources(kind::STREAM).map(|r| self.stream_row(w, r)).collect();
        busiest.sort_by(|a, b| b.in_bytes_per_sec.unwrap_or(0.0).total_cmp(&a.in_bytes_per_sec.unwrap_or(0.0)));
        busiest.truncate(5);
        let mut attention: Vec<QueueRow> = s.resources(kind::QUEUE).map(|r| self.queue_row(&s, r)).collect();
        attention.retain(|q| q.attention.is_some());
        Ok(Overview {
            cluster: self.id.clone(),
            raft_groups: groups.len() as u32,
            metadata_leader: meta_lead.map_or_else(|| "none".into(), |(n, _)| node_name(n)),
            metadata_term: meta_lead.map_or(0, |(_, t)| t),
            alerts,
            throughput: Throughput {
                in_bytes_per_sec: w.rate(|n| n.partitions.iter().map(|p| p.produce_bytes).sum()),
                out_bytes_per_sec: w.rate(|n| n.client_out_bytes),
                records_per_sec: w.rate(|n| n.partitions.iter().map(|p| p.produce_records).sum()),
                commit_p99_ms: w.commit_p99_ms(),
                stored_bytes: s.answered().flat_map(|m| &m.partitions).map(|p| p.size_bytes).sum(),
                consumers: consumers as u32,
            },
            health,
            nodes,
            busiest_streams: busiest,
            attention_queues: attention,
            stream_count: s.resources(kind::STREAM).count() as u32,
            queue_count: s.resources(kind::QUEUE).count() as u32,
        })
    }

    async fn nodes(&self, who: &Identity) -> ApiResult<NodesView> {
        let (s, base) = self.seat(who).window().await?;
        let nodes = self.nodes_of(Window { now: &s, base: base.as_deref() });
        // Only a cluster admin or viewer sees the upgrade (ADR 0127).
        let upgrade = self.seat(who).client.describe_upgrade().await.ok().and_then(|d| upgrade_view(&d));
        Ok(NodesView { nodes, upgrade, events: Vec::new() })
    }

    async fn streams(&self, who: &Identity) -> ApiResult<Vec<StreamRow>> {
        let (s, base) = self.seat(who).window().await?;
        let w = Window { now: &s, base: base.as_deref() };
        Ok(s.resources(kind::STREAM).map(|r| self.stream_row(w, r)).collect())
    }

    async fn stream(&self, who: &Identity, name: &str) -> ApiResult<StreamDetail> {
        let (s, base) = self.seat(who).window().await?;
        let w = Window { now: &s, base: base.as_deref() };
        let r = s
            .resource(name, kind::STREAM)
            .ok_or_else(|| ApiError::NotFound(format!("There is no stream \"{name}\" in {}.", self.id)))?;
        let id = r.resource_id;
        let partitions: Vec<Partition> = r
            .partitions
            .iter()
            .map(|pm| match s.lead(id, pm.partition) {
                Some((leader, p)) => Partition {
                    id: pm.partition,
                    leader: node_name(leader),
                    term: p.term,
                    replicas: p
                        .replicas
                        .iter()
                        .map(|rp| {
                            let behind = p.high_watermark.saturating_sub(rp.log_end);
                            let state = if rp.node_id == leader {
                                ReplicaState::Leader
                            } else if behind == 0 {
                                ReplicaState::InSync
                            } else {
                                ReplicaState::CatchingUp
                            };
                            Replica { node: node_name(rp.node_id), state, behind }
                        })
                        .collect(),
                    log_start: p.log_start,
                    high_watermark: p.high_watermark,
                    last_stable: p.last_stable,
                    size_bytes: p.size_bytes,
                    pinned: pinned(pm),
                    placed: pm.placed,
                },
                None => Partition {
                    id: pm.partition,
                    leader: "none".into(),
                    term: pm.leader_term,
                    replicas: pm
                        .voters
                        .iter()
                        .map(|v| Replica { node: node_name(*v), state: ReplicaState::CatchingUp, behind: 0 })
                        .collect(),
                    log_start: 0,
                    high_watermark: 0,
                    last_stable: 0,
                    size_bytes: 0,
                    pinned: pinned(pm),
                    placed: pm.placed,
                },
            })
            .collect();
        let hw: BTreeMap<u32, u64> = partitions.iter().map(|p| (p.id, p.high_watermark)).collect();
        let reading: Vec<&lotse_proto::GroupMetrics> = s
            .answered()
            .flat_map(|m| &m.groups)
            .filter(|g| {
                g.offsets.iter().any(|o| o.resource_id == id)
                    || shares(s.answered().flat_map(|m| &m.shares), g, id)
                    || g.members.iter().any(|m| m.owned.iter().any(|o| o.resource_id == id))
            })
            .collect();
        let groups = reading.iter().map(|g| group_row(g, id, &hw)).collect();
        let coordinator = s
            .answered()
            .find_map(|m| m.partitions.iter().find(|p| p.leader && p.group == m.coordinator_group).map(|_| m.node_id));
        let assignment = reading.iter().find(|g| !g.members.is_empty()).map(|g| Assignment {
            group: g.group_id.clone(),
            kind: g.kind.name().into(),
            coordinator: coordinator.map_or_else(|| "none".into(), node_name),
            members: g
                .members
                .iter()
                .map(|m| AssignedMember {
                    id: m.member_id.clone(),
                    owned: m.owned.iter().filter(|o| o.resource_id == id).flat_map(|o| o.partitions.clone()).collect(),
                    incoming: Vec::new(),
                })
                .collect(),
            note: None,
        });
        let per = |f: fn(&lotse_proto::PartitionMetrics) -> u64| {
            w.rate(move |n| n.partitions.iter().filter(|p| p.resource_id == id).map(f).sum())
        };
        Ok(StreamDetail {
            name: r.name.clone(),
            tenant: tenant_of(r),
            replication: r.partitions.first().map_or(0, |p| p.voters.len() as u32),
            retention: self.retention(who, name).await,
            compaction: false,
            in_bytes_per_sec: per(|p| p.produce_bytes),
            out_bytes_per_sec: per(|p| p.fetch_bytes),
            records_per_sec: per(|p| p.produce_records),
            stored_bytes: s.replicas(id).map(|p| p.size_bytes).sum(),
            oldest_record_age_ms: oldest_age(&s, id, crate::time::now_ms()),
            open_transactions: Some(
                r.partitions.iter().filter_map(|p| s.lead(id, p.partition)).map(|(_, p)| p.open_transactions).sum(),
            ),
            partitions,
            groups,
            assignment,
        })
    }

    async fn queues(&self, who: &Identity) -> ApiResult<Vec<QueueRow>> {
        let (s, _) = self.seat(who).window().await?;
        Ok(s.resources(kind::QUEUE).map(|r| self.queue_row(&s, r)).collect())
    }

    async fn queue(&self, who: &Identity, name: &str) -> ApiResult<QueueDetail> {
        let (s, base) = self.seat(who).window().await?;
        let w = Window { now: &s, base: base.as_deref() };
        let r = s
            .resource(name, kind::QUEUE)
            .ok_or_else(|| ApiError::NotFound(format!("There is no queue \"{name}\" in {}.", self.id)))?;
        let id = r.resource_id;
        let served = s.answered().find_map(|m| m.queues.iter().find(|q| q.resource_id == id).map(|q| (m.node_id, q)));
        let bindings: Vec<String> = s
            .resources(kind::EXCHANGE)
            .flat_map(|x| {
                let bound = x.exchange.iter().flat_map(|e| &e.bindings).filter(|b| b.queue_id == id);
                bound.map(move |b| {
                    if b.binding_key.is_empty() { x.name.clone() } else { format!("{} ({})", x.name, b.binding_key) }
                })
            })
            .collect();
        let consumers = served.map_or_else(Vec::new, |(node, q)| {
            q.consumers
                .iter()
                .map(|c| QueueConsumer {
                    tag: format!("subscription {}", c.subscription_id),
                    principal: None,
                    connection: format!("{} on {}", c.peer, node_name(node)),
                    in_flight: c.in_flight,
                    credit_messages: c.credit,
                    in_flight_bytes: Some(c.in_flight_bytes),
                    credit_bytes: None,
                    acks_per_sec: None,
                    state: match c.state {
                        ConsumerState::Active => chip(Tone::Ok, "Active"),
                        ConsumerState::Standby => chip(Tone::Info, "Standby"),
                        ConsumerState::Shared => chip(Tone::Ok, "Shared"),
                    },
                })
                .collect()
        });
        let q = served.map(|(_, q)| q);
        // One log and one leader for every level (ADR 0078); the leader
        // counts each level's ready messages (ADR 0120), highest first here.
        let leader = served.map_or_else(|| "none".into(), |(n, _)| node_name(n));
        let levels = match q {
            Some(q) if !q.ready_by_level.is_empty() => q
                .ready_by_level
                .iter()
                .enumerate()
                .rev()
                .map(|(level, ready)| PriorityLevel {
                    level: level as u8,
                    leader: leader.clone(),
                    ready: *ready,
                    oldest_ms: None,
                })
                .collect(),
            _ => vec![PriorityLevel { level: 0, leader, ready: q.map_or(0, |q| q.ready), oldest_ms: None }],
        };
        // The queue's own settings (ADR 0055); a cluster that does not
        // answer leaves them unknown.
        let configs = self.seat(who).client.describe_configs(name).await.unwrap_or_default();
        let set = |key: &str| configs.iter().find(|c| c.key == key && !c.value.is_empty()).map(|c| c.value.clone());
        let positive = |key: &str| set(key).and_then(|v| v.parse::<u64>().ok()).filter(|v| *v > 0);
        Ok(QueueDetail {
            name: r.name.clone(),
            tenant: tenant_of(r),
            single_active: set("single.active.consumer").as_deref() == Some("true"),
            ttl_ms: positive("message.ttl.ms"),
            dlq: set("dead.letter.queue"),
            max_deliveries: positive("max.deliveries").map(|n| n as u32),
            binding: (!bindings.is_empty()).then(|| bindings.join(", ")),
            ready: q.map_or(0, |q| q.ready),
            in_flight: q.map_or(0, |q| q.in_flight),
            in_open_txns: q.map_or(0, |q| q.in_open_txns),
            publish_per_sec: w
                .rate(|n| n.partitions.iter().filter(|p| p.resource_id == id).map(|p| p.produce_records).sum()),
            ack_per_sec: w.rate(|n| n.queues.iter().filter(|q| q.resource_id == id).map(|q| q.acked).sum()),
            dead_lettered: None,
            levels,
            levels_unread: q.map_or(0, |q| q.ready_level_unread),
            replicas: r.partitions.first().map_or_else(Vec::new, |p| p.voters.iter().map(|v| node_name(*v)).collect()),
            pinned: r.partitions.first().and_then(pinned),
            placed: r.partitions.first().is_some_and(|p| p.placed),
            consumers,
            dead_letters: Vec::new(),
            handover: Vec::new(),
        })
    }

    async fn create_queue(&self, who: &Identity, req: &CreateQueue) -> ApiResult<()> {
        let seat = self.seat(who);
        let meta = seat.client.metadata(&[]).await.map_err(failed)?;
        let replication = meta.brokers.len().clamp(1, 3) as u8;
        let tenant = req.tenant.as_deref().unwrap_or(DEFAULT_TENANT);
        let client = &seat.client;
        if req.create_dlq
            && let Some(dlq) = &req.dlq
        {
            match client.create_queue_in_with(tenant, dlq, replication, &[], None).await {
                Ok(_) | Err(ClientError::ResourceExists { .. }) => {}
                Err(e) => return Err(refused("the dead-letter queue", e)),
            }
        }
        let ttl = req.ttl_ms.map(|t| t.to_string());
        let max = req.max_deliveries.map(|n| n.to_string());
        let mut configs: Vec<(&str, &str)> = Vec::new();
        if let Some(t) = &ttl {
            configs.push(("message.ttl.ms", t));
        }
        if let Some(n) = &max {
            configs.push(("max.deliveries", n));
        }
        if req.single_active {
            configs.push(("single.active.consumer", "true"));
        }
        let levels = req.priority_levels.to_string();
        if req.priority_levels > 1 {
            configs.push(("priority.levels", &levels));
        }
        match client.create_queue_in_with(tenant, &req.name, replication, &configs, req.dlq.as_deref()).await {
            Ok(_) => Ok(()),
            Err(ClientError::ResourceExists { name, .. }) => Err(ApiError::Conflict(format!("{name} exists already."))),
            Err(e) => Err(refused("the queue", e)),
        }
    }

    async fn purge_queue(&self, who: &Identity, name: &str) -> ApiResult<u64> {
        self.seat(who).client.purge(name).await.map_err(|e| refused("the purge", e))
    }

    async fn requeue(&self, who: &Identity, name: &str) -> ApiResult<u64> {
        self.seat(who).client.requeue(name).await.map_err(|e| refused("the requeue", e))
    }

    async fn move_leader(&self, who: &Identity, req: &MoveLeader) -> ApiResult<()> {
        let node = match &req.node {
            None => None,
            Some(n) => Some(node_id(&self.id, n)?),
        };
        self.seat(who).client.move_leader(&req.resource, req.partition, node).await.map_err(|e| refused("the move", e))
    }

    async fn set_replication(&self, who: &Identity, req: &SetReplication) -> ApiResult<()> {
        let factor = req.factor.to_string();
        let set = [("replication.factor", factor.as_str())];
        self.seat(who).client.alter_configs(&req.resource, &set, &[]).await.map_err(|e| refused("the change", e))
    }

    async fn set_quota(&self, who: &Identity, req: &SetQuota) -> ApiResult<()> {
        self.seat(who)
            .client
            .alter_quota(&req.tenant, &req.prefix, req.bytes)
            .await
            .map_err(|e| refused("the limit", e))
    }

    async fn set_rate(&self, who: &Identity, req: &SetRate) -> ApiResult<()> {
        let subject = req.subject.as_ref().map(auth_subject).transpose()?;
        self.seat(who)
            .client
            .alter_rate(&req.tenant, subject, req.in_bps, req.out_bps)
            .await
            .map_err(|e| refused("the rate", e))
    }

    async fn set_connection_limit(&self, who: &Identity, req: &SetConnectionLimit) -> ApiResult<()> {
        let subject = req.subject.as_ref().map(auth_subject).transpose()?;
        self.seat(who)
            .client
            .alter_connection_limit(subject, req.max)
            .await
            .map_err(|e| refused("the connection limit", e))
    }

    async fn place_partition(&self, who: &Identity, req: &PlacePartition) -> ApiResult<()> {
        let nodes = req.nodes.iter().map(|n| node_id(&self.id, n)).collect::<ApiResult<Vec<u64>>>()?;
        let seat = self.seat(who);
        seat.client
            .reassign_partition(&req.resource, req.partition, &nodes)
            .await
            .map_err(|e| refused("the placement", e))
    }

    async fn sessions(&self, who: &Identity) -> ApiResult<SessionsView> {
        let seat = self.seat(who);
        let answers = seat.client.node_sessions().await.map_err(failed)?;
        let mut sessions = Vec::new();
        let mut unreachable = Vec::new();
        for (node, answer) in answers {
            match answer {
                Ok(r) => sessions.extend(r.sessions.iter().map(|e| session_row(node, e))),
                Err(_) => unreachable.push(node_name(node)),
            }
        }
        let connection_limits = seat
            .client
            .describe_limits(None)
            .await
            .ok()
            .map(|d| {
                d.connection_limits
                    .into_iter()
                    .map(|c| ConnectionLimit { subject: c.subject.map(limit_subject), max: c.max })
                    .collect()
            })
            .unwrap_or_default();
        Ok(SessionsView { sessions, unreachable, everyone: seat.sees_cluster().await?, connection_limits })
    }

    async fn read(
        &self,
        who: &Identity,
        stream: &str,
        partition: u32,
        offset: u64,
        count: u32,
        isolation: Isolation,
    ) -> ApiResult<Vec<RecordView>> {
        let mut out: Vec<RecordView> = Vec::new();
        let mut at = offset;
        // Producers whose transaction is aborted from some offset on, until
        // their abort marker.
        let mut aborting: BTreeMap<u64, u64> = BTreeMap::new();
        let seat = self.seat(who);
        for _ in 0..8 {
            if out.len() >= count as usize {
                break;
            }
            let wait = Duration::from_millis(100);
            let f = match isolation {
                Isolation::Committed => seat.client.fetch(stream, partition, at, wait).await,
                Isolation::Uncommitted => seat.client.fetch_uncommitted(stream, partition, at, wait).await,
            };
            let f = match f {
                Ok(f) => f,
                Err(ClientError::UnknownStream(..)) => {
                    return Err(ApiError::NotFound(format!("There is no stream {stream} with partition {partition}.")));
                }
                Err(ClientError::OffsetOutOfRange { log_start, .. }) => {
                    return Err(ApiError::BadRequest(format!(
                        "Offset {at} is outside {stream} P{partition}, which starts at {log_start}."
                    )));
                }
                Err(e) => return Err(failed(e)),
            };
            if f.records.is_empty() {
                break;
            }
            for &(producer, first) in &f.aborted {
                aborting.entry(producer).or_insert(first);
            }
            let mut rest = f.records.clone();
            while !rest.is_empty() {
                let Ok((batch, more)) = Batch::parse(&rest) else { break };
                rest = more;
                at = batch.next_offset();
                let records = views(&batch, f.last_stable_offset, &mut aborting);
                for r in records {
                    let hidden = isolation == Isolation::Committed
                        && matches!(r.txn, TxnState::Aborted | TxnState::CommitMarker | TxnState::AbortMarker);
                    if r.offset >= offset && !hidden && out.len() < count as usize {
                        out.push(r);
                    }
                }
            }
        }
        Ok(out)
    }

    async fn tenants(&self, who: &Identity) -> ApiResult<TenantsView> {
        let seat = self.seat(who);
        let (s, _) = seat.window().await?;
        let tenants = seat.client.describe_tenants().await.map_err(failed)?;
        // Every binding for a cluster admin; one's own for everyone else.
        let bindings = match seat.client.describe_role_bindings().await {
            Ok(all) => all.into_iter().map(|(b, _)| b).collect(),
            Err(ClientError::Broker { code: ErrorCode::UNAUTHORIZED, .. }) => {
                seat.client.who_am_i().await.map_err(failed)?.bindings
            }
            Err(e) => return Err(failed(e)),
        };
        let applies = |b: &RoleBindingData, t: &str| cluster_wide(b.role) || b.tenant == t;
        // Storage limits (ADR 0147), from the metadata leader, which counts
        // the usage; a cluster without them (before 0.2) shows none.
        let quotas = seat.client.describe_quotas(None).await.ok().map(|d| d.quotas).unwrap_or_default();
        // Byte rates (ADR 0148), as a node applied them; none before 0.3.
        let limits = seat.client.describe_limits(None).await.ok().map(|d| d.rates).unwrap_or_default();
        let rows = tenants
            .iter()
            .map(|t| {
                let mine: Vec<&ResourceMetadata> = s.meta.resources.iter().filter(|r| r.tenant == t.name).collect();
                let subjects: BTreeSet<(u8, &str)> = bindings
                    .iter()
                    .filter(|b| applies(b, &t.name))
                    .map(|b| (b.subject_kind, b.subject.as_str()))
                    .collect();
                let own = quotas.iter().find(|q| q.tenant == t.name && q.prefix.is_empty());
                let counted = own.and_then(|q| q.used_bytes);
                let prefix_quotas = quotas
                    .iter()
                    .filter(|q| q.tenant == t.name && !q.prefix.is_empty())
                    .filter_map(|q| {
                        Some(PrefixQuota {
                            prefix: q.prefix.clone(),
                            bytes: q.bytes?,
                            used_bytes: q.used_bytes,
                            full: q.full,
                            set_by_cluster_admin: q.set_by_cluster_admin,
                        })
                    })
                    .collect();
                Tenant {
                    name: t.name.clone(),
                    used_bytes: counted.unwrap_or_else(|| {
                        mine.iter().flat_map(|r| s.replicas(r.resource_id)).map(|p| p.size_bytes).sum()
                    }),
                    quota_bytes: own.and_then(|q| q.bytes),
                    quota_full: own.is_some_and(|q| q.full),
                    prefix_quotas,
                    rates: rates_of(&limits, &t.name),
                    streams: mine.iter().filter(|r| r.kind == kind::STREAM).count() as u32,
                    queues: mine.iter().filter(|r| r.kind == kind::QUEUE).count() as u32,
                    principals: subjects.len() as u32,
                    state: if t.source == lotse_proto::config_source::STATIC {
                        chip(Tone::Info, "Configured")
                    } else {
                        chip(Tone::Ok, "Active")
                    },
                }
            })
            .collect();
        let per_tenant = tenants
            .iter()
            .map(|t| TenantBindings {
                tenant: t.name.clone(),
                bindings: bindings.iter().filter(|b| applies(b, &t.name)).map(binding_row).collect(),
            })
            .collect();
        Ok(TenantsView { tenants: rows, bindings: per_tenant })
    }

    async fn chart_sample(&self, who: &Identity) -> ApiResult<ChartSample> {
        let (s, base) = self.seat(who).window().await?;
        let w = Window { now: &s, base: base.as_deref() };
        let resources = s
            .resources(kind::STREAM)
            .chain(s.resources(kind::QUEUE))
            .map(|r| {
                let id = r.resource_id;
                let per = |f: fn(&lotse_proto::PartitionMetrics) -> u64| {
                    w.rate(move |n| n.partitions.iter().filter(|p| p.resource_id == id).map(f).sum())
                };
                (id, [per(|p| p.produce_bytes), per(|p| p.fetch_bytes), per(|p| p.produce_records)])
            })
            .collect();
        Ok(ChartSample { resources, commit_p99_ms: w.commit_p99_ms() })
    }

    async fn visibility(&self, who: &Identity) -> ApiResult<Visibility> {
        let seat = self.seat(who);
        let (s, _) = seat.window().await?;
        let resources = s.resources(kind::STREAM).chain(s.resources(kind::QUEUE)).map(|r| r.resource_id).collect();
        Ok(Visibility { resources, cluster_wide: seat.sees_cluster().await? })
    }

    async fn users(&self, who: &Identity) -> ApiResult<UsersView> {
        let seat = self.seat(who);
        let users = seat.client.describe_users().await.map_err(failed)?;
        // A viewer of bindings may be unable to read them; the user list is
        // the screen's point, so a refusal there only leaves `roles` empty.
        let bindings = seat.client.describe_role_bindings().await.map(|b| b.into_iter().map(|(b, _)| b).collect());
        let bindings: Vec<RoleBindingData> = bindings.unwrap_or_default();
        let rows = users
            .into_iter()
            .map(|u| {
                let roles = bindings
                    .iter()
                    .filter(|b| b.subject_kind == subject_kind::USER && b.subject == u.name)
                    .map(|b| {
                        if cluster_wide(b.role) {
                            role_name(b.role).into()
                        } else {
                            format!("{} ({})", role_name(b.role), b.tenant)
                        }
                    })
                    .collect();
                UserRow {
                    name: u.name,
                    mechanism: u.mechanism,
                    iterations: u.iterations,
                    source: source_name(u.source).into(),
                    roles,
                }
            })
            .collect();
        Ok(UsersView { users: rows })
    }

    async fn set_user_credential(&self, who: &Identity, name: &str, credential: &Credential) -> ApiResult<()> {
        let decode = |what: &str, v: &str| {
            BASE64.decode(v).map_err(|_| ApiError::BadRequest(format!("The {what} is not valid base64.")))
        };
        let credential_256 = match &credential.scram_sha_256 {
            Some(c) => Some(lotse_proto::ScramCredentialData {
                iterations: c.iterations,
                salt: bytes::Bytes::from(decode("SCRAM-SHA-256 salt", &c.salt)?),
                stored_key: bytes::Bytes::from(decode("SCRAM-SHA-256 stored key", &c.stored_key)?),
                server_key: bytes::Bytes::from(decode("SCRAM-SHA-256 server key", &c.server_key)?),
            }),
            None => None,
        };
        let credential = lotse_proto::ScramCredentialData {
            iterations: credential.iterations,
            salt: bytes::Bytes::from(decode("salt", &credential.salt)?),
            stored_key: bytes::Bytes::from(decode("stored key", &credential.stored_key)?),
            server_key: bytes::Bytes::from(decode("server key", &credential.server_key)?),
        };
        let client = &self.seat(who).client;
        client.set_user_credentials(name, credential, credential_256).await.map_err(|e| refused("the password", e))
    }

    async fn delete_user(&self, who: &Identity, name: &str) -> ApiResult<()> {
        self.seat(who).client.delete_user(name).await.map_err(|e| refused("the delete", e))
    }

    async fn bindings(&self, who: &Identity) -> ApiResult<BindingsView> {
        let seat = self.seat(who);
        match seat.client.describe_role_bindings().await {
            Ok(all) => Ok(BindingsView {
                bindings: all.iter().map(|(b, source)| binding_data_row(b, *source)).collect(),
                can_edit: true,
            }),
            Err(ClientError::Broker { code: ErrorCode::UNAUTHORIZED, .. }) => {
                let own = seat.client.who_am_i().await.map_err(failed)?.bindings;
                Ok(BindingsView {
                    bindings: own.iter().map(|b| binding_data_row(b, lotse_proto::config_source::DYNAMIC)).collect(),
                    can_edit: false,
                })
            }
            Err(e) => Err(failed(e)),
        }
    }

    async fn alter_binding(&self, who: &Identity, binding: &BindingRow, add: bool) -> ApiResult<()> {
        let data = binding_data(binding)?;
        let (add_list, remove_list) = if add { (vec![data], vec![]) } else { (vec![], vec![data]) };
        self.seat(who).client.alter_role_bindings(add_list, remove_list).await.map_err(|e| refused("the binding", e))
    }

    async fn acls(&self, who: &Identity, tenant: &str) -> ApiResult<AclsView> {
        let all = self
            .seat(who)
            .client
            .describe_acls(tenant, lotse_auth::acl::AclFilter::default())
            .await
            .map_err(|e| refused("the list", e))?;
        Ok(AclsView { tenant: tenant.into(), acls: all.iter().map(crate::acls::row).collect() })
    }

    async fn create_acl(&self, who: &Identity, change: &AclChange) -> ApiResult<()> {
        let acl = crate::acls::entry(&change.acl)?;
        self.seat(who).client.create_acls(&change.tenant, vec![acl]).await.map_err(|e| refused("the ACL", e))
    }

    async fn delete_acl(&self, who: &Identity, change: &AclChange) -> ApiResult<()> {
        let acl = crate::acls::entry(&change.acl)?;
        let filter = crate::acls::exactly(&acl);
        let gone = self
            .seat(who)
            .client
            .delete_acls(&change.tenant, vec![filter])
            .await
            .map_err(|e| refused("the delete", e))?;
        match gone.first().map(Vec::as_slice) {
            Some([one]) if *one == acl => Ok(()),
            // Nothing named: the entry is not there now. Someone deleted it
            // first, or an attempt whose answer was lost did (the client
            // retries); either way it is gone, which is what was asked.
            Some([]) | None => Err(ApiError::NotFound(format!(
                "{} has no ACL {} now. It may have been deleted already; reload the list.",
                change.tenant,
                crate::acls::text(&change.acl)
            ))),
            Some(other) => Err(ApiError::Unavailable(format!(
                "The cluster deleted {} entries for one exact filter; reload the list and check what is left.",
                other.len()
            ))),
        }
    }

    async fn certificates(&self, who: &Identity) -> ApiResult<CertificatesView> {
        let d = self.seat(who).client.describe_certificates().await.map_err(failed)?;
        let hex = |b: &[u8]| b.iter().map(|x| format!("{x:02x}")).collect::<String>();
        let certificates = d
            .certificates
            .iter()
            .map(|c| CertificateRow {
                issuer: hex(&c.issuer),
                serial: hex(&c.serial),
                principal: c.principal.clone(),
                not_before_ms: c.not_before_ms,
                not_after_ms: c.not_after_ms,
                first_seen_ms: c.first_seen_ms,
                last_seen_ms: c.last_seen_ms,
                state: match c.state {
                    lotse_proto::certificate_state::REVOKED => "revoked",
                    lotse_proto::certificate_state::EXPIRED => "expired",
                    lotse_proto::certificate_state::EXPIRING => "expiring",
                    _ => "valid",
                }
                .into(),
                reason: c.reason.clone(),
                revoked_at_ms: c.revoked_at_ms,
            })
            .collect();
        Ok(CertificatesView { certificates, now_ms: d.now_ms })
    }

    async fn certificate_requests(&self, who: &Identity) -> ApiResult<CertificateRequestsView> {
        let seat = self.seat(who);
        let d = seat.client.describe_certificate_requests().await.map_err(failed)?;
        let me = seat.client.who_am_i().await.map_err(failed)?;
        let user = me.kind == lotse_proto::principal_kind::USER;
        let all = !user || me.bindings.iter().any(|b| b.role == role::CLUSTER_ADMIN);
        let principal = if user { me.name.clone() } else { String::new() };
        let bound_by_name =
            !user || me.bindings.iter().any(|b| b.subject_kind == subject_kind::USER && b.subject == me.name);
        let hex = |b: &[u8]| b.iter().map(|x| format!("{x:02x}")).collect::<String>();
        let requests = d
            .requests
            .iter()
            .map(|r| CertificateRequestRow {
                id: hex(&r.id),
                principal: r.principal.clone(),
                requested_by: r.requested_by.clone(),
                requested_at_ms: r.requested_at_ms,
                expires_at_ms: r.expires_at_ms,
                state: match r.state {
                    lotse_proto::certificate_request_state::SIGNED => "signed",
                    lotse_proto::certificate_request_state::EXPIRED => "expired",
                    _ => "pending",
                }
                .into(),
                key_fingerprint: crate::certs::key_fingerprint(&r.csr).unwrap_or_default(),
                certificate: if r.certificate.is_empty() { String::new() } else { crate::certs::pem(&r.certificate) },
                signed_at_ms: r.signed_at_ms,
            })
            .collect::<Vec<_>>();
        let pending = requests.iter().filter(|r| r.state == "pending").count() as u32;
        Ok(CertificateRequestsView { requests, now_ms: d.now_ms, all, pending, principal, bound_by_name })
    }

    async fn request_certificate(&self, who: &Identity, principal: &str, csr: Vec<u8>) -> ApiResult<()> {
        self.seat(who).client.request_certificate(principal, csr).await.map_err(|e| refused("the request", e))
    }

    async fn revoke_certificate(
        &self,
        who: &Identity,
        issuer: [u8; 32],
        serial: &[u8],
        not_after_ms: u64,
        reason: &str,
    ) -> ApiResult<()> {
        self.seat(who)
            .client
            .revoke_certificate(issuer, serial, not_after_ms, reason)
            .await
            .map_err(|e| refused("the revocation", e))
    }

    async fn revoke_sessions(&self, who: &Identity, subject: &str, group: bool) -> ApiResult<()> {
        self.seat(who).client.revoke_sessions(subject, group).await.map_err(|e| refused("the revocation", e))
    }

    async fn tokens(&self, who: &Identity, owner: Option<&str>) -> ApiResult<TokensView> {
        let entries = self.seat(who).client.describe_tokens(owner).await.map_err(|e| refused("the list", e))?;
        let mut tokens: Vec<TokenRow> = entries
            .into_iter()
            .map(|t| TokenRow {
                id: t.id,
                name: t.name,
                owner: t.owner,
                created_ms: t.created_at_ms,
                expires_ms: t.expires_at_ms,
                created_by: t.created_by,
            })
            .collect();
        tokens.sort_by_key(|t| t.id);
        Ok(TokensView { tokens })
    }

    async fn audit(&self, who: &Identity, q: &AuditParams) -> ApiResult<AuditView> {
        let req = lotse_proto::DescribeAuditRequest {
            from: q.from,
            limit: q.limit.unwrap_or(200).clamp(1, 1_000),
            tenant: q.tenant.clone().filter(|t| !t.is_empty()),
            principal: q.principal.clone().filter(|p| !p.is_empty()),
            kind: q.kind.clone().filter(|k| !k.is_empty()),
            since_ms: q.since_ms,
            until_ms: q.until_ms,
        };
        let page = self.seat(who).client.describe_audit(req).await.map_err(|e| refused("the audit read", e))?;
        let events = page
            .records
            .into_iter()
            .map(|r| AuditEventRow {
                offset: r.offset,
                time_ms: r.time_ms,
                node: r.node,
                kind: r.kind,
                principal: r.principal,
                mechanism: r.mechanism,
                group: r.group,
                tenant: r.tenant,
                action: r.action,
                resource: r.resource,
                before: r.before,
                after: r.after,
                outcome: r.outcome.map(|c| ErrorCode(c).name().to_string()),
                peer: r.peer,
                count: r.count,
            })
            .collect();
        Ok(AuditView { events, next: page.next })
    }

    async fn create_token(&self, who: &Identity, req: CreateTokenBody) -> ApiResult<CreatedTokenView> {
        let lifetime = req.lifetime()?;
        let made = self
            .seat(who)
            .client
            .create_token(&req.name, req.owner.as_deref(), lifetime)
            .await
            .map_err(|e| refused("the token", e))?;
        Ok(CreatedTokenView { id: made.id, text: made.text, expires_ms: made.expires_at_ms })
    }

    async fn revoke_token(&self, who: &Identity, id: u64) -> ApiResult<()> {
        self.seat(who).client.revoke_token(id).await.map_err(|e| refused("the revocation", e))
    }

    async fn pause_upgrade(&self, who: &Identity) -> ApiResult<()> {
        let hold = lotse_proto::AlterUpgradeRequest { hold: Some(true), ..Default::default() };
        self.seat(who).client.alter_upgrade(hold).await.map_err(|e| refused("the pause", e))
    }

    async fn resume_upgrade(&self, who: &Identity) -> ApiResult<()> {
        let resume = lotse_proto::AlterUpgradeRequest { hold: Some(false), ..Default::default() };
        self.seat(who).client.alter_upgrade(resume).await.map_err(|e| refused("the resume", e))
    }

    async fn raise_cluster_version(&self, who: &Identity) -> ApiResult<String> {
        let client = &self.seat(who).client;
        let d = client.describe_upgrade().await.map_err(|e| refused("the raise", e))?;
        let target = raise_to(&d)
            .ok_or_else(|| ApiError::BadRequest("No newer cluster version runs on every node yet.".into()))?;
        let raise = lotse_proto::AlterUpgradeRequest { cluster_version: Some(target), ..Default::default() };
        client.alter_upgrade(raise).await.map_err(|e| refused("the raise", e))?;
        Ok(display(target))
    }
}

/// Group `g` as stream `id`, whose partitions end at `hw`, lists it.
fn group_row(g: &lotse_proto::GroupMetrics, id: u64, hw: &BTreeMap<u32, u64>) -> Group {
    // A share group commits no offsets: 0 would say it is up to date.
    let lag = (g.kind != lotse_proto::GroupKind::Share).then(|| {
        let read = g.offsets.iter().filter(|o| o.resource_id == id);
        read.map(|o| hw.get(&o.partition).copied().unwrap_or(0).saturating_sub(o.offset)).sum()
    });
    let state = if g.members.is_empty() { chip(Tone::Info, "No members") } else { chip(Tone::Ok, "Stable") };
    Group {
        id: g.group_id.clone(),
        members: g.members.len() as u32,
        state,
        epoch: g.epoch.max(0) as u32,
        kind: g.kind.name().into(),
        lag,
        lag_trend: Vec::new(),
    }
}

/// Whether share group `g` reads stream `id`: it commits no offsets, so
/// without members only the partitions' leaders know it.
fn shares<'a>(
    known: impl IntoIterator<Item = &'a lotse_proto::ShareMetrics>,
    g: &lotse_proto::GroupMetrics,
    id: u64,
) -> bool {
    g.kind == lotse_proto::GroupKind::Share
        && known.into_iter().any(|x| x.resource_id == id && x.group_id == g.group_id && x.tenant == g.tenant)
}

/// Whether a role holds in every tenant.
fn cluster_wide(r: u8) -> bool {
    r == role::CLUSTER_ADMIN || r == role::CLUSTER_VIEWER || r == role::CLUSTER_AUDITOR
}

fn role_name(r: u8) -> &'static str {
    match r {
        role::CLUSTER_ADMIN => "cluster-admin",
        role::TENANT_ADMIN => "tenant-admin",
        role::PRODUCER => "producer",
        role::CONSUMER => "consumer",
        role::VIEWER => "viewer",
        role::CLUSTER_VIEWER => "cluster-viewer",
        role::CLUSTER_AUDITOR => "cluster-auditor",
        _ => "unknown",
    }
}

fn source_name(source: u8) -> &'static str {
    if source == lotse_proto::config_source::STATIC { "configuration" } else { "runtime" }
}

/// A binding as the role bindings screen lists it.
fn binding_data_row(b: &RoleBindingData, source: u8) -> BindingRow {
    BindingRow {
        subject_kind: if b.subject_kind == subject_kind::GROUP { "group" } else { "user" }.into(),
        subject: b.subject.clone(),
        role: role_name(b.role).into(),
        tenant: b.tenant.clone(),
        prefix: b.prefix.clone(),
        source: source_name(source).into(),
    }
}

/// A request's binding as the broker takes it. Cluster-wide roles carry no
/// tenant and no prefix.
fn binding_data(b: &BindingRow) -> ApiResult<RoleBindingData> {
    let subject_kind = match b.subject_kind.as_str() {
        "user" => subject_kind::USER,
        "group" => subject_kind::GROUP,
        other => return Err(ApiError::BadRequest(format!("\"{other}\" is not a subject kind: use user or group."))),
    };
    let role = [
        role::CLUSTER_ADMIN,
        role::CLUSTER_VIEWER,
        role::CLUSTER_AUDITOR,
        role::TENANT_ADMIN,
        role::PRODUCER,
        role::CONSUMER,
        role::VIEWER,
    ]
    .into_iter()
    .find(|r| role_name(*r) == b.role)
    .ok_or_else(|| ApiError::BadRequest(format!("\"{}\" is not a role.", b.role)))?;
    let wide = cluster_wide(role);
    if !wide && b.tenant.is_empty() {
        return Err(ApiError::BadRequest(format!("The role {} needs a tenant.", b.role)));
    }
    Ok(RoleBindingData {
        subject_kind,
        subject: b.subject.clone(),
        role,
        tenant: if wide { String::new() } else { b.tenant.clone() },
        prefix: if wide { String::new() } else { b.prefix.clone() },
    })
}

/// A binding as the tenants screen lists it.
fn binding_row(b: &RoleBindingData) -> RoleBinding {
    let name = role_name;
    RoleBinding {
        principal: b.subject.clone(),
        auth: if b.subject_kind == subject_kind::GROUP { "group" } else { "user" }.into(),
        role: name(b.role).into(),
        resources: vec![if cluster_wide(b.role) {
            "every tenant".into()
        } else if b.prefix.is_empty() {
            "*".into()
        } else {
            format!("{}*", b.prefix)
        }],
    }
}

/// The records of one batch as the browser shows them. `last_stable`
/// separates decided transactions from open ones; `aborting` tracks
/// producers inside an aborted transaction.
fn views(batch: &Batch, last_stable: u64, aborting: &mut BTreeMap<u64, u64>) -> Vec<RecordView> {
    let a = batch.attributes();
    let pid = batch.producer_id();
    let txn = if a.control {
        match lotse_record::control(batch) {
            Ok(Some(Control::Marker(ControlType::Commit, _))) => TxnState::CommitMarker,
            Ok(Some(Control::Marker(ControlType::Abort, _))) => {
                aborting.remove(&pid);
                TxnState::AbortMarker
            }
            // Raft's and the broker's own batches are not records.
            _ => return Vec::new(),
        }
    } else if !a.transactional {
        TxnState::None
    } else if aborting.get(&pid).is_some_and(|first| *first <= batch.base_offset()) {
        TxnState::Aborted
    } else if batch.base_offset() < last_stable {
        TxnState::Committed
    } else {
        TxnState::Open
    };
    let Ok(records) = batch.records() else { return Vec::new() };
    let text = |b: &Option<bytes::Bytes>| b.as_ref().and_then(|b| std::str::from_utf8(b).ok().map(str::to_string));
    records
        .into_iter()
        .map(|r| {
            let delta = (r.offset - batch.base_offset()) as i32;
            RecordView {
                offset: r.offset,
                timestamp: rfc3339(r.timestamp.max(0) as u64),
                key: text(&r.key),
                value: text(&r.value),
                size_bytes: r.value.as_ref().map_or(0, |v| v.len() as u32),
                headers: r
                    .headers
                    .iter()
                    .map(|h| RecordHeader { key: String::from_utf8_lossy(&h.key).into_owned(), value: text(&h.value) })
                    .collect(),
                txn,
                producer_id: pid,
                producer_epoch: batch.producer_epoch(),
                sequence: if pid == 0 { -1 } else { batch.base_sequence().wrapping_add(delta) },
                batch_base: batch.base_offset(),
                batch_last: batch.last_offset(),
                term: batch.term(),
            }
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_group_shows_its_kind_and_a_share_group_no_lag() {
        use lotse_proto::{CommittedOffset, GroupKind, GroupMetrics};
        let hw = BTreeMap::from([(0, 100), (1, 50)]);
        let at = |resource_id, partition, offset| CommittedOffset { resource_id, partition, offset };
        let mut g = GroupMetrics { group_id: "g".into(), epoch: 3, ..Default::default() };
        g.offsets = vec![at(7, 0, 90), at(7, 1, 45), at(8, 0, 1)];
        let row = group_row(&g, 7, &hw);
        assert_eq!((row.kind.as_str(), row.lag, row.epoch), ("native", Some(15), 3));
        g.kind = GroupKind::Consumer;
        assert_eq!(group_row(&g, 7, &hw).kind, "consumer");
        let share = GroupMetrics { kind: GroupKind::Share, offsets: Vec::new(), ..g };
        let row = group_row(&share, 7, &hw);
        assert_eq!((row.kind.as_str(), row.lag), ("share", None));
    }

    #[test]
    fn a_share_group_without_members_reads_the_streams_their_leaders_know_it_on() {
        use lotse_proto::{GroupKind, GroupMetrics, ShareMetrics};
        let of = |tenant: &str, kind| GroupMetrics {
            group_id: "g".into(),
            tenant: tenant.into(),
            kind,
            ..Default::default()
        };
        let known =
            [ShareMetrics { tenant: "shop".into(), group_id: "g".into(), resource_id: 7, ..Default::default() }];
        assert!(shares(&known, &of("shop", GroupKind::Share), 7));
        assert!(!shares(&known, &of("shop", GroupKind::Share), 8), "another stream");
        assert!(!shares(&known, &of("lab", GroupKind::Share), 7), "another tenant's group of that id");
        // The id was a share group's once: counts stay a while.
        assert!(!shares(&known, &of("shop", GroupKind::Native), 7));
    }

    #[test]
    fn p99_is_the_bound_of_the_bucket_that_holds_it() {
        assert_eq!(p99(&[0; 17]), None);
        // 98 under 4 ms, 2 under 64 ms: the 99th is in the 64 ms bucket.
        let mut b = [0u64; 17];
        b[2] = 98;
        b[6] = 2;
        assert_eq!(p99(&b), Some(64.0));
        b[2] = 1000;
        assert_eq!(p99(&b), Some(4.0));
    }

    fn upgrade_of(
        nodes: &[(u64, &str, u32, u32)],
        turn: Option<u64>,
        version: Option<u32>,
    ) -> lotse_proto::DescribeUpgradeResponse {
        lotse_proto::DescribeUpgradeResponse {
            error: ErrorCode::NONE,
            leader_hint: None,
            cluster_version: version,
            held: false,
            turn: turn.map(|node_id| lotse_proto::UpgradeTurn { node_id, since_ms: 1_795_000_000_000 }),
            nodes: nodes
                .iter()
                .map(|(id, release, oldest, newest)| lotse_proto::UpgradeNode {
                    node_id: *id,
                    release: release.to_string(),
                    oldest: *oldest,
                    newest: *newest,
                })
                .collect(),
        }
    }

    #[test]
    fn an_upgrade_shows_from_the_nodes_releases_and_the_turn() {
        use lotse_proto::cluster_version::of;
        let (old, new) = ((of(0, 9), of(0, 9)), (of(0, 9), of(0, 10)));
        // One release everywhere, nothing to raise: no upgrade.
        let same = upgrade_of(&[(1, "0.9.3", old.0, old.1), (2, "0.9.3", old.0, old.1)], None, Some(of(0, 9)));
        assert!(upgrade_view(&same).is_none());
        // Mixed, node 2 restarting: 0.10 orders after 0.9, by number.
        let mixed = upgrade_of(
            &[(1, "0.10.0", new.0, new.1), (2, "0.9.3", old.0, old.1), (3, "0.9.3", old.0, old.1)],
            Some(2),
            Some(of(0, 9)),
        );
        let u = upgrade_view(&mixed).expect("an upgrade");
        assert_eq!((u.from.as_str(), u.to.as_str()), ("0.9.3", "0.10.0"));
        assert_eq!((u.nodes_done, u.nodes_total), (1, 3));
        assert_eq!(u.raise_to, None, "nodes 2 and 3 do not run with 0.10");
        let order: Vec<(&str, &str)> = u.steps.iter().map(|s| (s.node.as_str(), s.status.text.as_str())).collect();
        assert_eq!(order, [("node-1", "Done"), ("node-2", "Restarting"), ("node-3", "Waiting")]);
        // Every node on the new release: the version may go up.
        let done = upgrade_of(&[(1, "0.10.0", new.0, new.1), (2, "0.10.0", new.0, new.1)], None, Some(of(0, 9)));
        let u = upgrade_view(&done).expect("the version may go up");
        assert_eq!(u.raise_to.as_deref(), Some("0.10"));
        assert_eq!(u.cluster_version.as_deref(), Some("0.9"));
        let raised = upgrade_of(&[(1, "0.10.0", new.0, new.1), (2, "0.10.0", new.0, new.1)], None, Some(of(0, 10)));
        assert!(upgrade_view(&raised).is_none(), "nothing left to do");
    }
}
