//! Kafka listeners (ADR 0150): each bound to one tenant, by a port of its own or by the TLS server name (SNI) on a
//! port listeners share, so each tenant looks to Kafka clients like a cluster of its own.
//!
//! A Kafka connection is served like a native one ([`crate::client::Connection`]): the same session, revocations,
//! token expiry, connection limits and throttling holds. Its task decodes Kafka's frames, answers `ApiVersions` and
//! the SASL requests itself (translated to the native requests the session takes), and hands every other request
//! to the main loop as a [`KafkaCall`]. As in Kafka, a request before signing in, or of an API or version Lotse
//! does not list, closes the connection; an `ApiVersions` of a version Lotse lacks gets version 0's answer with
//! `UNSUPPORTED_VERSION` and the table.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use bytes::Bytes;
use lotse_kafka::frame::{self, Decoded, KafkaRequest, KafkaResponse, RequestHeader};
use lotse_kafka::messages::{ApiVersionsResponse, SaslAuthenticateResponse, SaslHandshakeResponse};
use lotse_proto::ErrorCode;
use lotse_rt::Runtime;

use crate::auth::Auth;
use crate::client::hold::Dir;
use crate::client::{ClientRequest, Commands, Connection, NetStats, Outbox};
use crate::signal::Signal;

/// Kafka's error numbers the connection task answers with.
mod code {
    pub(super) const NONE: i16 = 0;
    pub(super) const UNSUPPORTED_SASL_MECHANISM: i16 = 33;
    pub(super) const SASL_AUTHENTICATION_FAILED: i16 = 58;
}

/// The SASL mechanisms Kafka clients sign in with, of those a node offers. `LOTSE-TOKEN` is Lotse's own;
/// SCRAM-SHA-256 and PLAIN are offered on Kafka listeners alone, PLAIN only over TLS (ADR 0157).
const MECHANISMS: [&str; 4] = [
    lotse_auth::scram::MECHANISM,
    lotse_auth::scram::MECHANISM_256,
    lotse_auth::plain::MECHANISM,
    lotse_auth::oauth::MECHANISM,
];

/// A node's Kafka listeners.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct KafkaConfig {
    /// The port listeners without one of their own share; they are told apart by TLS server name.
    pub port: Option<u16>,
    /// The listeners, one tenant each.
    pub listeners: Vec<KafkaListener>,
    /// The cluster's defaults of share groups' configs, as Kafka's broker sets them with `group.share.*`.
    pub share_defaults: crate::KafkaGroupDefaults,
    /// How many partitions the offsets stream of a listener's tenant is
    /// created with (ADR 0169), 1 to [`MAX_OFFSETS_PARTITIONS`]. One that
    /// exists keeps its count.
    pub offsets_partitions: u32,
}

/// The most partitions an offsets stream is created with.
pub const MAX_OFFSETS_PARTITIONS: u32 = 100;

/// A Kafka listener: the tenant its clients act in, and how they reach it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct KafkaListener {
    /// The tenant. It may not exist yet: until it does, the listener signs nobody in.
    pub tenant: String,
    /// A port of its own; `None` for the shared [`KafkaConfig::port`].
    pub port: Option<u16>,
    /// The TLS server names it answers on a shared port: DNS names, each with at most one `*` in its first label,
    /// which stands for one or more characters other than a dot.
    pub server_names: Vec<String>,
    /// The address each node gives Kafka clients for itself: `{node}` becomes the node's id, `{host}` the host of
    /// its client address and `{port}` the listener's port. [`DEFAULT_ADVERTISE`] unless set.
    pub advertise: String,
    /// Whether a topic a client asks for is created when it is missing, as Kafka's `auto.create.topics.enable`.
    pub auto_create_topics: bool,
}

/// What a node advertises for a listener unless it says otherwise.
pub const DEFAULT_ADVERTISE: &str = "{host}:{port}";

impl KafkaListener {
    /// The port it listens on, given the shared one.
    pub fn port_in(&self, shared: Option<u16>) -> Option<u16> {
        self.port.or(shared)
    }

    /// The address node `node`, whose client address has host `host`, advertises for it on `port`.
    pub fn advertised(&self, node: u64, host: &str, port: u16) -> String {
        self.advertise.replace("{node}", &node.to_string()).replace("{host}", host).replace("{port}", &port.to_string())
    }

    /// Whether a client that asked for `server_name` reaches this listener by name.
    fn named(&self, server_name: &str) -> bool {
        self.server_names.iter().any(|p| matches_name(p, server_name))
    }
}

impl KafkaConfig {
    /// Checks the listeners; `tls` says whether connections speak TLS, without which no server name comes.
    pub fn check(&self, tls: bool) -> Result<(), String> {
        if !(1..=MAX_OFFSETS_PARTITIONS).contains(&self.offsets_partitions) {
            return Err(format!("[kafka] offsets_partitions is 1 to {MAX_OFFSETS_PARTITIONS}"));
        }
        self.share_defaults.check()?;
        let mut ports: BTreeMap<u16, Vec<&KafkaListener>> = BTreeMap::new();
        for l in &self.listeners {
            if l.tenant.is_empty() {
                return Err("a Kafka listener names no tenant".into());
            }
            let Some(port) = l.port_in(self.port) else {
                return Err(format!(
                    "the Kafka listener of tenant {} has no port: give it one, or [kafka] a shared port",
                    l.tenant
                ));
            };
            if port == 0 {
                return Err(format!(
                    "the Kafka listener of tenant {} is on port 0: give a port to listen on",
                    l.tenant
                ));
            }
            for p in &l.server_names {
                check_pattern(p).map_err(|why| format!("Kafka listener of tenant {}: {p} {why}", l.tenant))?;
            }
            check_advertise(&l.advertise)
                .map_err(|why| format!("Kafka listener of tenant {}: advertise {} {why}", l.tenant, l.advertise))?;
            ports.entry(port).or_default().push(l);
        }
        for (port, on) in &ports {
            if on.len() < 2 {
                continue;
            }
            let unnamed: Vec<&str> =
                on.iter().filter(|l| l.server_names.is_empty()).map(|l| l.tenant.as_str()).collect();
            // Without TLS no server name comes, and the one listener without names serves the port.
            let allowed = if tls { 0 } else { 1 };
            if unnamed.len() > allowed {
                return Err(format!(
                    "Kafka listeners share port {port}, and those of tenants {} have no server_names: each needs \
                     server_names to be told apart",
                    unnamed.join(", ")
                ));
            }
            let mut seen = BTreeSet::new();
            for p in on.iter().flat_map(|l| &l.server_names) {
                if !seen.insert(p.to_ascii_lowercase()) {
                    return Err(format!("the server name {p} is given twice on Kafka port {port}"));
                }
            }
        }
        Ok(())
    }

    /// The listeners by the port they listen on, each with that port as its own, so what it advertises names it.
    pub(crate) fn ports(&self) -> BTreeMap<u16, Vec<Arc<KafkaListener>>> {
        let mut ports: BTreeMap<u16, Vec<Arc<KafkaListener>>> = BTreeMap::new();
        for l in &self.listeners {
            if let Some(port) = l.port_in(self.port) {
                ports.entry(port).or_default().push(Arc::new(KafkaListener { port: Some(port), ..l.clone() }));
            }
        }
        ports
    }
}

/// Whether `pattern` is a server name pattern: DNS labels of letters, digits and hyphens, with at most one `*`,
/// in the first label.
fn check_pattern(pattern: &str) -> Result<(), &'static str> {
    if pattern.matches('*').count() > 1 {
        return Err("has more than one *");
    }
    let mut labels = pattern.split('.');
    let first = labels.next().unwrap_or_default();
    if labels.clone().any(|l| l.contains('*')) {
        return Err("has a * outside its first label");
    }
    for label in std::iter::once(first).chain(labels) {
        if label.is_empty() {
            return Err("has an empty label");
        }
        if !label.chars().all(|c| c.is_ascii_alphanumeric() || c == '-' || c == '*') {
            return Err("is not a DNS name: give letters, digits, hyphens and dots");
        }
    }
    Ok(())
}

/// Whether `advertise` is `host:port` once its placeholders are filled.
fn check_advertise(advertise: &str) -> Result<(), &'static str> {
    let filled = advertise.replace("{node}", "1").replace("{host}", "host").replace("{port}", "1");
    if filled.contains(['{', '}']) {
        return Err("has a placeholder other than {node}, {host} and {port}");
    }
    let (host, port) = filled.rsplit_once(':').ok_or("is not host:port")?;
    if host.is_empty() || port.parse::<u16>().is_err() {
        return Err("is not host:port");
    }
    Ok(())
}

/// Whether `name` matches `pattern`, ignoring case: a `*` in the first label stands for one or more characters
/// other than a dot.
fn matches_name(pattern: &str, name: &str) -> bool {
    let (pattern, name) = (pattern.to_ascii_lowercase(), name.to_ascii_lowercase());
    let (p_first, p_rest) = pattern.split_once('.').unwrap_or((&pattern, ""));
    let (n_first, n_rest) = name.split_once('.').unwrap_or((&name, ""));
    if p_rest != n_rest {
        return false;
    }
    match p_first.split_once('*') {
        None => p_first == n_first,
        Some((before, after)) => {
            n_first.len() > before.len() + after.len() && n_first.starts_with(before) && n_first.ends_with(after)
        }
    }
}

/// The listeners on one port, and how a connection there finds its own.
#[derive(Debug)]
pub(crate) struct Port {
    pub(crate) listeners: Vec<Arc<KafkaListener>>,
    /// Connections speak TLS; without it no server name comes.
    pub(crate) tls: bool,
}

impl Port {
    /// The listener a connection that asked for `server_name` reaches; `None` closes it. A listener alone on its
    /// port without server names serves every connection there; otherwise the server name chooses, and without
    /// TLS, which carries none, the one listener without server names serves.
    pub(crate) fn choose(&self, server_name: Option<&str>) -> Option<Arc<KafkaListener>> {
        if let [only] = &self.listeners[..]
            && only.server_names.is_empty()
        {
            return Some(only.clone());
        }
        match server_name {
            Some(name) => self.listeners.iter().find(|l| l.named(name)).cloned(),
            None if !self.tls => {
                let mut unnamed = self.listeners.iter().filter(|l| l.server_names.is_empty());
                match (unnamed.next(), unnamed.next()) {
                    (Some(l), None) => Some(l.clone()),
                    _ => None,
                }
            }
            None => None,
        }
    }
}

/// A Kafka request on its way to the main loop.
#[derive(Debug)]
pub(crate) struct KafkaCall {
    /// Its header, which the answer echoes.
    pub(crate) header: RequestHeader,
    /// What is asked.
    pub(crate) request: KafkaRequest,
    /// The listener it came through: its tenant is the one the request acts in.
    pub(crate) listener: Arc<KafkaListener>,
}

/// Queues the answer to the request `header` names, behind the answers to earlier requests.
fn push(outbox: &Outbox, header: &RequestHeader, response: &KafkaResponse) {
    outbox.kafka_reply(header.correlation_id as u32, frame::encode_response(header, response));
}

/// Serves one Kafka connection through `listener`, the twin of [`crate::client::serve`].
#[allow(clippy::too_many_arguments)]
pub(crate) async fn serve<R: Runtime>(
    rt: R,
    conn: R::Conn,
    peer: String,
    listener: Arc<KafkaListener>,
    commands: Commands,
    net: Arc<NetStats>,
    stop: Signal,
    auth: Arc<Auth<R>>,
) {
    let tenant_auth = auth.clone();
    let mut c = Connection::open(rt, conn, peer, commands, net, stop, auth, Some(listener.clone()));
    while let Some(bytes) = c.next().await {
        if serve_frame(&mut c, &listener, &tenant_auth, bytes).await != Some(true) {
            break;
        }
    }
    c.close().await;
}

/// Serves one frame: `Some(true)` to go on, `Some(false)` or `None` to close.
async fn serve_frame<R: Runtime>(
    c: &mut Connection<R>,
    listener: &Arc<KafkaListener>,
    auth: &Auth<R>,
    bytes: Bytes,
) -> Option<bool> {
    // Before sign-in only what Kafka reads is read: frames up to 512 KiB, and the bodies of ApiVersions and SASL
    // alone, so a client that has not signed in cannot make the node allocate more than it sent.
    let signed_in = c.principal().is_some();
    let decoded = if signed_in { frame::decode_request(bytes) } else { frame::decode_request_before_sign_in(bytes) };
    // A frame that does not decode leaves nothing to answer.
    let (header, request) = match decoded.ok()? {
        Decoded::Request(header, request) => (header, *request),
        Decoded::UnsupportedApiVersions(header) => {
            c.outbox.kafka_reply(header.correlation_id as u32, frame::unsupported_api_versions(&header));
            return Some(true);
        }
        // An API or version Lotse does not list, or a request only a signed-in client may send: Kafka closes the
        // connection.
        Decoded::Unsupported(_) | Decoded::SignInFirst(_) => return Some(false),
    };
    match request {
        // Which versions a node speaks is no secret: a client asks before it signs in.
        KafkaRequest::ApiVersions(_) => {
            // The features from version 3, as the answer's tagged fields: Kafka's clients choose their transaction
            // version by them (ADR 0155).
            let (supported_features, finalized_features_epoch, finalized_features) = frame::features();
            let answer = ApiVersionsResponse {
                api_keys: frame::api_versions_table(),
                supported_features,
                finalized_features_epoch,
                finalized_features,
                ..Default::default()
            };
            push(&c.outbox, &header, &KafkaResponse::ApiVersions(answer));
        }
        KafkaRequest::SaslHandshake(req) => {
            // Only what Kafka clients speak is chosen and named; anything else resets the exchange.
            let mechanism = if MECHANISMS.contains(&req.mechanism.as_str()) { req.mechanism } else { String::new() };
            let native = c.session.handshake(&lotse_proto::SaslHandshakeRequest { mechanism });
            let answer = SaslHandshakeResponse {
                error_code: if native.error == ErrorCode::NONE { code::NONE } else { code::UNSUPPORTED_SASL_MECHANISM },
                mechanisms: native.mechanisms.into_iter().filter(|m| MECHANISMS.contains(&m.as_str())).collect(),
                ..Default::default()
            };
            let chosen = answer.error_code == code::NONE;
            push(&c.outbox, &header, &KafkaResponse::SaslHandshake(answer));
            // As Kafka: a mechanism the broker does not offer ends the connection after the answer.
            return Some(chosen);
        }
        KafkaRequest::SaslAuthenticate(req) => {
            // A tenant that does not exist yet has nobody to sign in (Kafka's clients see a failed sign-in); it
            // is created at runtime, so the file could not require it.
            if !tenant_exists(c, listener, auth, Some(&req.auth_bytes)) {
                let answer = SaslAuthenticateResponse {
                    error_code: code::SASL_AUTHENTICATION_FAILED,
                    error_message: Some("authentication failed: this listener's tenant does not exist yet".into()),
                    ..Default::default()
                };
                push(&c.outbox, &header, &KafkaResponse::SaslAuthenticate(answer));
                return Some(false);
            }
            let native = lotse_proto::SaslAuthenticateRequest { auth_bytes: req.auth_bytes };
            let step = c.authenticate(&native).await?;
            let r = step.response;
            // Every refusal of a sign-in is Kafka's SASL_AUTHENTICATION_FAILED, a connection limit's too: Kafka
            // has no other answer to it, and the message says which.
            let answer = SaslAuthenticateResponse {
                error_code: if r.error == ErrorCode::NONE { code::NONE } else { code::SASL_AUTHENTICATION_FAILED },
                error_message: r.error_msg,
                auth_bytes: r.auth_bytes,
                // As Kafka: how long the session lasts, so the client signs in again before it ends.
                session_lifetime_ms: i64::try_from(r.session_lifetime_ms).unwrap_or(i64::MAX),
                ..Default::default()
            };
            push(&c.outbox, &header, &KafkaResponse::SaslAuthenticate(answer));
            return Some(!step.close);
        }
        request => {
            // A certificate over its principal's connection limit, or a connection not signed in: Kafka has no
            // answer for either but to close.
            if c.session.over_limit() {
                return Some(false);
            }
            let Some((principal, mechanism)) = c.principal() else { return Some(false) };
            // A certificate signs in by itself, so the tenant is checked here too.
            if !tenant_exists(c, listener, auth, None) {
                return Some(false);
            }
            // A Kafka client reads answers in the order it asked, by correlation id: one that is still waiting
            // for its answer cannot be told apart from a second, and Kafka's clients never send that.
            if !c.outbox.kafka_reserve(header.correlation_id as u32) {
                return Some(false);
            }
            let turn = turn(&request);
            let call = KafkaCall { header, request, listener: listener.clone() };
            let req = ClientRequest::kafka(c.outbox.clone(), call, principal, mechanism);
            match turn {
                Turn::Data(dir) => c.dispatch(Some(dir), req),
                Turn::After(dir) => c.dispatch_after(dir, req),
                Turn::Free => c.dispatch(None, req),
            }
        }
    }
    Some(true)
}

/// Whether the listener's tenant exists. If not, the sign-in this connection tries (`sasl`, the SASL message; `None`
/// for its certificate) is refused: recorded in the audit log like every refused sign-in (ADR 0149), and logged
/// once until the tenant exists.
fn tenant_exists<R: Runtime>(
    c: &mut Connection<R>,
    listener: &KafkaListener,
    auth: &Auth<R>,
    sasl: Option<&[u8]>,
) -> bool {
    if auth.tenant_exists(&listener.tenant) {
        return true;
    }
    if auth.note_missing_tenant(&listener.tenant) {
        tracing::warn!(tenant = %listener.tenant, "a Kafka listener's tenant does not exist: nobody signs in through it until it is created");
    }
    c.record_refused(sasl);
    false
}

/// How a connection throttled for its byte rate takes a Kafka request (ADR 0148).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Turn {
    /// Held while its direction is paused: produces in, fetches and share fetches out.
    Data(Dir),
    /// Served though the direction is paused, but never before a request held in it. Kafka mutes the whole
    /// connection, acknowledgements included; here they pass, so records are not delivered again because their
    /// member was slowed down. The epoch of a share session orders its share fetches and acknowledgements, so one
    /// that overtook a held share fetch would be refused.
    After(Dir),
    /// Served at once.
    Free,
}

fn turn(request: &KafkaRequest) -> Turn {
    match request {
        KafkaRequest::Produce(_) => Turn::Data(Dir::In),
        KafkaRequest::Fetch(_) => Turn::Data(Dir::Out),
        // One that asks for no data (it renews locks, or closes its session) is an acknowledgement.
        KafkaRequest::ShareFetch(r) if crate::client::fetches_nothing(r) => Turn::After(Dir::Out),
        KafkaRequest::ShareFetch(_) => Turn::Data(Dir::Out),
        KafkaRequest::ShareAcknowledge(_) => Turn::After(Dir::Out),
        KafkaRequest::ListOffsets(_)
        | KafkaRequest::OffsetForLeaderEpoch(_)
        | KafkaRequest::InitProducerId(_)
        | KafkaRequest::AddPartitionsToTxn(_)
        | KafkaRequest::EndTxn(_)
        | KafkaRequest::AddOffsetsToTxn(_)
        | KafkaRequest::TxnOffsetCommit(_)
        | KafkaRequest::ApiVersions(_)
        | KafkaRequest::SaslHandshake(_)
        | KafkaRequest::SaslAuthenticate(_)
        | KafkaRequest::Metadata(_)
        | KafkaRequest::FindCoordinator(_)
        | KafkaRequest::JoinGroup(_)
        | KafkaRequest::Heartbeat(_)
        | KafkaRequest::LeaveGroup(_)
        | KafkaRequest::SyncGroup(_)
        | KafkaRequest::OffsetCommit(_)
        | KafkaRequest::OffsetFetch(_)
        | KafkaRequest::DescribeCluster(_)
        | KafkaRequest::CreateTopics(_)
        | KafkaRequest::DeleteTopics(_)
        | KafkaRequest::CreatePartitions(_)
        | KafkaRequest::DescribeConfigs(_)
        | KafkaRequest::AlterConfigs(_)
        | KafkaRequest::IncrementalAlterConfigs(_)
        | KafkaRequest::ConsumerGroupHeartbeat(_)
        | KafkaRequest::ListGroups(_)
        | KafkaRequest::DescribeGroups(_)
        | KafkaRequest::ConsumerGroupDescribe(_)
        | KafkaRequest::ShareGroupHeartbeat(_)
        | KafkaRequest::ShareGroupDescribe(_)
        | KafkaRequest::DescribeShareGroupOffsets(_)
        | KafkaRequest::AlterShareGroupOffsets(_)
        | KafkaRequest::DeleteShareGroupOffsets(_)
        | KafkaRequest::DeleteGroups(_)
        | KafkaRequest::OffsetDelete(_)
        | KafkaRequest::DescribeAcls(_)
        | KafkaRequest::CreateAcls(_)
        | KafkaRequest::DeleteAcls(_)
        | KafkaRequest::DescribeUserScramCredentials(_)
        | KafkaRequest::AlterUserScramCredentials(_)
        | KafkaRequest::DescribeClientQuotas(_)
        | KafkaRequest::AlterClientQuotas(_)
        | KafkaRequest::CreateDelegationToken(_)
        | KafkaRequest::RenewDelegationToken(_)
        | KafkaRequest::ExpireDelegationToken(_)
        | KafkaRequest::DescribeDelegationToken(_)
        | KafkaRequest::ElectLeaders(_)
        | KafkaRequest::AlterPartitionReassignments(_)
        | KafkaRequest::ListPartitionReassignments(_)
        | KafkaRequest::DeleteRecords(_)
        | KafkaRequest::DescribeProducers(_)
        | KafkaRequest::DescribeTransactions(_)
        | KafkaRequest::ListTransactions(_)
        | KafkaRequest::DescribeLogDirs(_)
        | KafkaRequest::DescribeTopicPartitions(_)
        | KafkaRequest::GetTelemetrySubscriptions(_)
        | KafkaRequest::PushTelemetry(_)
        | KafkaRequest::ListConfigResources(_) => Turn::Free,
    }
}

#[cfg(test)]
mod tests;
