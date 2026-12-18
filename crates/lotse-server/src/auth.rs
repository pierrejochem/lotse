//! Who a client is: the node's authentication settings, the principals a
//! connection can be, and what the connection task needs to check SCRAM
//! credentials and OpenID Connect tokens.
//!
//! Authentication happens in the connection's own task, before anything
//! reaches the main loop: SCRAM looks up credentials the main loop
//! publishes from the applied metadata state, and tokens are checked
//! against the issuer's keys, fetched through the runtime and cached.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use lotse_auth::oauth::{self, Jwks, OidcSettings, TokenError, Verified};
use lotse_auth::roles::Subject;
use lotse_auth::scram::{ScramCredential, ScramHash};
use lotse_raft::NodeId;
use lotse_rt::{CertInfo, Clock, Http, Instant};

use crate::metadata::{CertKey, RevokedCert, SeenCert, StoredToken, UserCredentials};
use crate::signal::Signal;

/// How long a session lasts at most before the client must authenticate
/// again, by default.
pub const DEFAULT_MAX_SESSION: Duration = Duration::from_secs(3600);

/// The issuer's keys are fetched again for an unknown key id at most this
/// often, so tokens with made-up key ids cannot make the node hammer the
/// identity provider.
pub const JWKS_REFETCH_EVERY: Duration = Duration::from_secs(30);

/// A node's authentication settings.
#[derive(Debug, Clone)]
pub struct AuthConfig {
    /// Clients must authenticate before anything but `ApiVersions` and the
    /// SASL requests. Needs a network that verifies peers (TLS): nodes
    /// authenticate to each other by their certificates.
    pub required: bool,
    /// A client certificate names its principal.
    pub mtls: bool,
    /// SASL SCRAM-SHA-512 with credentials from the metadata group and
    /// [`AuthConfig::users`], and on Kafka listeners SCRAM-SHA-256 with the
    /// metadata group's (ADR 0157).
    pub scram: bool,
    /// SASL OAUTHBEARER with tokens from this issuer.
    pub oidc: Option<OidcConfig>,
    /// SASL `LOTSE-TOKEN` with access tokens from the metadata group
    /// (ADR 0133); on unless switched off.
    pub tokens: bool,
    /// Sessions end after this at the latest (and a token's at its expiry):
    /// a removed user or revoked token is cut off by then.
    pub max_session: Duration,
    /// SCRAM users from the node configuration, with their SCRAM-SHA-512
    /// credential; they cannot be changed at runtime and win over runtime
    /// users of the same name. They have no SCRAM-SHA-256 credential.
    pub users: BTreeMap<String, ScramCredential>,
    /// Principals that are cluster admins from the start (by certificate,
    /// SCRAM user or token): who creates the first tenants and bindings.
    pub admins: Vec<String>,
    /// Tenants from the configuration, besides `default`; they cannot be
    /// deleted at runtime.
    pub tenants: Vec<String>,
    /// The tenant of each configured resource, by name; those not named
    /// here belong to `default`.
    pub resource_tenants: BTreeMap<String, String>,
    /// The cluster's CA certificates: a certificate the CA holder records
    /// must be signed by one of them (ADR 0096). Empty: none is taken.
    pub client_cas: ClientCas,
    /// The renewal CA, if the node has one: the metadata leader renews
    /// client certificates with it, and every node accepts a certificate
    /// it issued only while the metadata group records it (ADR 0123).
    pub renewal: RenewalSlot,
}

/// The renewal CA (ADR 0123), shared with whoever reloads it.
#[derive(Debug, Clone, Default)]
pub struct RenewalSlot(Arc<Mutex<Option<Arc<lotse_auth::renew::RenewalCa>>>>);

impl RenewalSlot {
    /// This renewal CA.
    pub fn new(ca: Option<lotse_auth::renew::RenewalCa>) -> RenewalSlot {
        RenewalSlot(Arc::new(Mutex::new(ca.map(Arc::new))))
    }

    /// Replaces it, for every holder of a clone.
    pub fn set(&self, ca: Option<lotse_auth::renew::RenewalCa>) {
        *self.0.lock().expect("renewal lock") = ca.map(Arc::new);
    }

    /// It now.
    pub fn get(&self) -> Option<Arc<lotse_auth::renew::RenewalCa>> {
        self.0.lock().expect("renewal lock").clone()
    }

    /// Whether `issuer` (an issuer fingerprint) names the renewal CA.
    pub(crate) fn issued(&self, issuer: &[u8; 32]) -> bool {
        self.get().is_some_and(|ca| lotse_auth::renew::issued_by(ca.certificate()).contains(issuer))
    }
}

/// The cluster's CA certificates (DER), shared with whoever reloads them,
/// so a node that takes up a changed CA file checks against it at once.
#[derive(Debug, Clone, Default)]
pub struct ClientCas(Arc<Mutex<Vec<Vec<u8>>>>);

impl ClientCas {
    /// These certificates.
    pub fn new(cas: Vec<Vec<u8>>) -> ClientCas {
        ClientCas(Arc::new(Mutex::new(cas)))
    }

    /// Replaces the certificates, for every holder of a clone.
    pub fn set(&self, cas: Vec<Vec<u8>>) {
        *self.0.lock().expect("CA lock") = cas;
    }

    /// The certificates now.
    pub fn get(&self) -> Vec<Vec<u8>> {
        self.0.lock().expect("CA lock").clone()
    }
}

impl AuthConfig {
    /// No authentication: every client is anonymous and may do everything.
    /// For tests and single-machine development only.
    pub fn none() -> AuthConfig {
        AuthConfig {
            required: false,
            mtls: false,
            scram: false,
            oidc: None,
            tokens: true,
            max_session: DEFAULT_MAX_SESSION,
            users: BTreeMap::new(),
            admins: Vec::new(),
            tenants: Vec::new(),
            resource_tenants: BTreeMap::new(),
            client_cas: ClientCas::default(),
            renewal: RenewalSlot::default(),
        }
    }

    /// The SASL mechanisms enabled on a native listener, in the order
    /// offered.
    pub fn mechanisms(&self) -> Vec<String> {
        self.mechanisms_for(false, false)
    }

    /// The SASL mechanisms enabled on a Kafka listener (`kafka`) or a native
    /// one, in the order offered: SCRAM-SHA-256 only on a Kafka listener,
    /// PLAIN only there and only on a connection over TLS (`tls`), as it
    /// carries the password itself (ADR 0157). The Kafka listener names only
    /// those Kafka clients speak.
    pub(crate) fn mechanisms_for(&self, kafka: bool, tls: bool) -> Vec<String> {
        let mut m = Vec::new();
        if self.scram {
            m.push(lotse_auth::scram::MECHANISM.to_owned());
            if kafka {
                m.push(lotse_auth::scram::MECHANISM_256.to_owned());
            }
            if self.offers_plain(kafka, tls) {
                m.push(lotse_auth::plain::MECHANISM.to_owned());
            }
        }
        if self.oidc.is_some() {
            m.push(oauth::MECHANISM.to_owned());
        }
        if self.tokens {
            m.push(lotse_auth::token::MECHANISM.to_owned());
        }
        m
    }
}

impl AuthConfig {
    /// Whether SASL PLAIN is offered and taken: with SCRAM, whose SHA-512
    /// credential it is checked against, on a Kafka listener, over TLS
    /// (ADR 0157).
    pub(crate) fn offers_plain(&self, kafka: bool, tls: bool) -> bool {
        self.scram && kafka && tls
    }
}

/// Where tokens come from.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OidcConfig {
    /// The issuer, as in the tokens' `iss`; its discovery document names
    /// the key set.
    pub issuer: String,
    /// The audience tokens must be for.
    pub audience: String,
    /// The claim naming the principal.
    pub principal_claim: String,
    /// The claim listing the user's groups.
    pub groups_claim: String,
    /// The key set's URL, if not taken from the discovery document.
    pub jwks_url: Option<String>,
}

impl OidcConfig {
    /// Tokens from `issuer` for `audience`, principal in `sub`, groups in
    /// `groups`.
    pub fn new(issuer: &str, audience: &str) -> OidcConfig {
        OidcConfig {
            issuer: issuer.into(),
            audience: audience.into(),
            principal_claim: "sub".into(),
            groups_claim: "groups".into(),
            jwks_url: None,
        }
    }

    fn settings(&self) -> OidcSettings {
        OidcSettings {
            issuer: self.issuer.clone(),
            audience: self.audience.clone(),
            principal_claim: self.principal_claim.clone(),
            groups_claim: self.groups_claim.clone(),
        }
    }
}

/// Who a connection acts as.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
pub enum Principal {
    /// Nobody in particular: authentication is not required and the client
    /// did not authenticate.
    Anonymous,
    /// A broker node, by its certificate.
    Node(NodeId),
    /// A user or service, with the groups its identity provider lists.
    User {
        /// The name.
        name: String,
        /// Groups at the identity provider (OAUTHBEARER only).
        groups: Vec<String>,
    },
}

impl std::fmt::Display for Principal {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Principal::Anonymous => write!(f, "anonymous"),
            Principal::Node(id) => write!(f, "node {id}"),
            Principal::User { name, .. } => write!(f, "{name}"),
        }
    }
}

/// PLAIN derivations a node starts at once before the rest wait their turn
/// (ADR 0157).
const PLAIN_BURST: u32 = 32;
/// PLAIN derivations a node starts a second after its burst: at 16,384
/// iterations, PLAIN's cap, a derivation takes about 9 ms on one core, so
/// this bounds PLAIN to about a third of a core (ADR 0157).
const PLAIN_PER_SECOND: u32 = 32;
/// Longest an attempt waits for its turn; one that would wait longer is
/// refused at once as a wrong password is (ADR 0157).
const PLAIN_MAX_WAIT: Duration = Duration::from_secs(5);

/// The node-wide budget of SASL PLAIN derivations (ADR 0157), a generic
/// cell rate: [`PLAIN_BURST`] at once, then one every 1/[`PLAIN_PER_SECOND`]
/// s, each attempt given its turn in order of asking. Unlike SCRAM, PLAIN
/// makes the node run PBKDF2, and the limit on new connections per address
/// (ADR 0148) bounds neither many addresses nor one connection's
/// re-authentications.
#[derive(Debug, Default)]
pub(crate) struct PlainBudget {
    /// When the turn after the last one given would start with no burst
    /// left; `None` before the first.
    next: Option<Instant>,
}

impl PlainBudget {
    /// A turn at `now` only if it needs no wait: `true` books it, `false`
    /// books nothing, so a refused request does not push later ones back
    /// (ADR 0159).
    pub(crate) fn take_at_once(&mut self, now: Instant) -> bool {
        let interval = Duration::from_secs(1) / PLAIN_PER_SECOND;
        let tolerance = interval * (PLAIN_BURST - 1);
        let next = self.next.map_or(now, |n| n.max(now));
        if !next.saturating_duration_since(now + tolerance).is_zero() {
            return false;
        }
        self.next = Some(next + interval);
        true
    }

    /// The turn of an attempt asking at `now`: how long it waits, or `None`
    /// when that would be longer than [`PLAIN_MAX_WAIT`], which takes no
    /// turn.
    pub(crate) fn reserve(&mut self, now: Instant) -> Option<Duration> {
        let interval = Duration::from_secs(1) / PLAIN_PER_SECOND;
        let tolerance = interval * (PLAIN_BURST - 1);
        let next = self.next.map_or(now, |n| n.max(now));
        let wait = next.saturating_duration_since(now + tolerance);
        if wait > PLAIN_MAX_WAIT {
            return None;
        }
        self.next = Some(next + interval);
        Some(wait)
    }
}

/// What every connection task of a node shares.
pub(crate) struct Auth<R> {
    pub(crate) cfg: AuthConfig,
    /// The node's budget of PLAIN derivations (ADR 0157).
    plain_budget: Mutex<PlainBudget>,
    /// Runtime SCRAM users, as the metadata group last applied them.
    users: Mutex<BTreeMap<String, UserCredentials>>,
    /// The key SCRAM's made-up salts are keyed under, once the metadata
    /// group applied one (ADR 0163).
    salt_key: Mutex<Option<lotse_auth::scram::SaltKey>>,
    /// Revoked sessions as the metadata group last applied them (ADR
    /// 0070), and the signal set when they change, which connections wait
    /// on.
    revocations: Mutex<(BTreeMap<Subject, u64>, Signal)>,
    /// Revoked client certificates as the metadata group last applied them
    /// (ADR 0090). A change wakes the same signal.
    certs: Mutex<BTreeSet<CertKey>>,
    /// Client certificates this node accepted since the last report (ADR
    /// 0091), for the main loop to send to the metadata leader.
    seen: Mutex<BTreeMap<CertKey, SeenCert>>,
    /// The node's open client sessions, for `DescribeSessions` (ADR 0121).
    pub(crate) sessions: OpenSessions,
    /// Connection limits as the metadata group last applied them
    /// (ADR 0148).
    limits: Mutex<crate::throttle::Limits>,
    /// Connections this node refused for their principal or address
    /// (ADR 0148).
    pub(crate) refusals: crate::throttle::Refusals,
    /// Where its connections leave sign-ins, refusals and revocations for
    /// the audit log (ADR 0149).
    pub(crate) audit: crate::audit::Sink,
    /// Certificates the renewal CA issued and the principal each names, as
    /// the metadata group last applied them (ADR 0123). A change wakes the
    /// revocations' signal: a replaced one ends its connections.
    renewed: Mutex<BTreeMap<CertKey, String>>,
    /// Access tokens as the metadata group last applied them (ADR 0133). A
    /// change wakes the revocations' signal: a revoked token, or one whose
    /// owner was deleted, ends its connections.
    tokens: Mutex<BTreeMap<u64, StoredToken>>,
    /// Token sign-ins on this node, for `/metrics`.
    pub(crate) token_sign_ins: TokenSignIns,
    /// The tenants that exist, configured and as the metadata group last
    /// applied them, and those a Kafka listener named while they did not,
    /// each logged once until it exists (ADR 0150).
    tenants: Mutex<(BTreeSet<String>, BTreeSet<String>)>,
    oidc: Option<Oidc<R>>,
}

/// Token sign-ins since the node started, by outcome.
#[derive(Debug, Default)]
pub(crate) struct TokenSignIns {
    ok: AtomicU64,
    failed: AtomicU64,
}

impl TokenSignIns {
    /// None yet, usable in a `static`.
    pub(crate) const fn new() -> TokenSignIns {
        TokenSignIns { ok: AtomicU64::new(0), failed: AtomicU64::new(0) }
    }

    /// Counts one sign-in.
    pub(crate) fn count(&self, ok: bool) {
        let c = if ok { &self.ok } else { &self.failed };
        c.fetch_add(1, Ordering::Relaxed);
    }

    /// Those that succeeded and those that failed.
    pub(crate) fn get(&self) -> (u64, u64) {
        (self.ok.load(Ordering::Relaxed), self.failed.load(Ordering::Relaxed))
    }
}

/// One open client session, as its connection last told it (ADR 0121).
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct OpenSession {
    /// Who it acts as; `None` before it authenticated.
    pub(crate) principal: Option<Principal>,
    /// [`lotse_proto::session_mechanism`].
    pub(crate) mechanism: u8,
    /// The other end's address.
    pub(crate) peer: String,
    /// When the connection was made, ms since the Unix epoch.
    pub(crate) connected_ms: u64,
    /// When its credential dates from (ADR 0070), ms since the Unix epoch.
    pub(crate) credential_ms: u64,
    /// When it ends unless renewed, ms since the Unix epoch; 0 for never.
    pub(crate) expires_ms: u64,
    /// The access token it signed in with (ADR 0133).
    pub(crate) token_id: Option<u64>,
}

/// A node's open client sessions, each under the number its connection
/// got: connection tasks write, the main loop reads.
#[derive(Debug, Default)]
pub(crate) struct OpenSessions(Mutex<(u64, BTreeMap<u64, OpenSession>)>);

impl OpenSessions {
    /// An empty registry, usable in a `static`.
    pub(crate) const fn new() -> OpenSessions {
        OpenSessions(Mutex::new((0, BTreeMap::new())))
    }

    /// A new connection's session; its number.
    pub(crate) fn open(&self, session: OpenSession) -> u64 {
        let mut s = self.0.lock().expect("sessions lock");
        s.0 += 1;
        let n = s.0;
        s.1.insert(n, session);
        n
    }

    /// What session `n` is now.
    pub(crate) fn update(&self, n: u64, session: OpenSession) {
        if let Some(s) = self.0.lock().expect("sessions lock").1.get_mut(&n) {
            *s = session;
        }
    }

    /// Session `n` ended with its connection.
    pub(crate) fn close(&self, n: u64) {
        self.0.lock().expect("sessions lock").1.remove(&n);
    }

    /// Whether `principal` holds `limit` sessions or more here besides
    /// session `except`, the one asking (ADR 0148). Only users count, each
    /// by name: a group's limit applies to each member on their own.
    pub(crate) fn at_limit(&self, principal: &Principal, limit: Option<u32>, except: u64) -> bool {
        let (Some(limit), Principal::User { name, .. }) = (limit, principal) else { return false };
        let s = self.0.lock().expect("sessions lock");
        let held =
            s.1.iter()
                .filter(|(n, o)| {
                    **n != except && matches!(&o.principal, Some(Principal::User { name: x, .. }) if x == name)
                })
                .count();
        held >= limit as usize
    }

    /// Every open session, oldest first.
    pub(crate) fn list(&self) -> Vec<OpenSession> {
        self.0.lock().expect("sessions lock").1.values().cloned().collect()
    }
}

impl<R: Clock + Http + Clone> Auth<R> {
    pub(crate) fn new(rt: R, cfg: AuthConfig) -> Arc<Auth<R>> {
        let oidc = cfg.oidc.clone().map(|c| Oidc { rt, cfg: c, keys: Mutex::new(Keys::default()) });
        let tenants = Self::configured_tenants(&cfg);
        Arc::new(Auth {
            cfg,
            plain_budget: Mutex::new(PlainBudget::default()),
            users: Mutex::new(BTreeMap::new()),
            salt_key: Mutex::new(None),
            revocations: Mutex::new((BTreeMap::new(), Signal::default())),
            certs: Mutex::new(BTreeSet::new()),
            seen: Mutex::new(BTreeMap::new()),
            sessions: OpenSessions::new(),
            limits: Mutex::new(crate::throttle::Limits::NONE),
            refusals: crate::throttle::Refusals::new(),
            renewed: Mutex::new(BTreeMap::new()),
            tokens: Mutex::new(BTreeMap::new()),
            token_sign_ins: TokenSignIns::new(),
            audit: crate::audit::Sink::default(),
            tenants: Mutex::new((tenants, BTreeSet::new())),
            oidc,
        })
    }

    /// The tenants that exist before the metadata group says more: the
    /// default one and those the configuration names.
    fn configured_tenants(cfg: &AuthConfig) -> BTreeSet<String> {
        std::iter::once(crate::access::DEFAULT_TENANT.to_string())
            .chain(cfg.tenants.iter().cloned())
            .chain(cfg.resource_tenants.values().cloned())
            .collect()
    }

    /// Publishes the tenants that exist.
    pub(crate) fn set_tenants(&self, tenants: impl IntoIterator<Item = String>) {
        let mut t = self.tenants.lock().expect("tenants lock");
        t.0 = tenants.into_iter().collect();
        let (exist, missing) = &mut *t;
        missing.retain(|m| !exist.contains(m));
    }

    /// Whether `tenant` exists.
    pub(crate) fn tenant_exists(&self, tenant: &str) -> bool {
        self.tenants.lock().expect("tenants lock").0.contains(tenant)
    }

    /// Notes that a listener named `tenant`, which does not exist; true the
    /// first time since it last existed, for a log line.
    pub(crate) fn note_missing_tenant(&self, tenant: &str) -> bool {
        self.tenants.lock().expect("tenants lock").1.insert(tenant.to_owned())
    }

    /// Publishes the connection limits the metadata group applied.
    pub(crate) fn set_limits(&self, limits: &crate::throttle::Limits) {
        let mut l = self.limits.lock().expect("limits lock");
        if *l != *limits {
            l.clone_from(limits);
        }
    }

    /// Whether `principal` may not open one more session here besides
    /// session `except` (ADR 0148).
    pub(crate) fn at_connection_limit(&self, principal: &Principal, except: u64) -> bool {
        let limit = self.limits.lock().expect("limits lock").connection_limit(principal);
        self.sessions.at_limit(principal, limit, except)
    }

    /// Publishes the renewed certificates the metadata group applied.
    pub(crate) fn set_renewed(&self, renewed: &BTreeMap<CertKey, crate::metadata::RenewedCert>) {
        let now: BTreeMap<CertKey, String> = renewed.iter().map(|(k, r)| (k.clone(), r.principal.clone())).collect();
        let mut r = self.renewed.lock().expect("renewed lock");
        if *r != now {
            *r = now;
            std::mem::take(&mut self.revocations.lock().expect("revocations lock").1).set();
        }
    }

    /// Whether the metadata group records `cert` as renewed for `principal`.
    pub(crate) fn renewed_for(&self, cert: &CertInfo, principal: &str) -> bool {
        let key = CertKey { issuer: cert.issuer, serial: cert.serial.clone() };
        self.renewed.lock().expect("renewed lock").get(&key).is_some_and(|p| p == principal)
    }

    /// Publishes the access tokens the metadata group applied, and wakes
    /// every connection to check its own if they changed.
    pub(crate) fn set_tokens(&self, tokens: &BTreeMap<u64, StoredToken>) {
        let mut t = self.tokens.lock().expect("tokens lock");
        if *t != *tokens {
            t.clone_from(tokens);
            std::mem::take(&mut self.revocations.lock().expect("revocations lock").1).set();
        }
    }

    /// Whether token `id` still signs a session in at `now_ms` (ms since
    /// the Unix epoch): the metadata group, as last applied, holds it and
    /// it has not expired by the node's wall clock. Checked for every
    /// frame, so it copies nothing.
    pub(crate) fn token_live(&self, id: u64, now_ms: u64) -> bool {
        self.tokens.lock().expect("tokens lock").get(&id).is_some_and(|t| t.expires_at_ms > now_ms)
    }

    /// Token `id` as the metadata group last applied it, expired or not.
    pub(crate) fn token(&self, id: u64) -> Option<StoredToken> {
        self.tokens.lock().expect("tokens lock").get(&id).cloned()
    }

    /// The SCRAM credential of `hash` a Kafka client signs in with as
    /// delegation token `name` (ADR 0159), `name` the token's id in decimal
    /// as Lotse wrote it: only while tokens sign in, the metadata group as
    /// last applied holds the token, it has not expired at `now_ms` and it
    /// was made for Kafka. Anything else is no credential, and the exchange
    /// fails at the proof as a wrong password does.
    pub(crate) fn token_credential(&self, name: &str, hash: ScramHash, now_ms: u64) -> Option<ScramCredential> {
        if !self.cfg.tokens {
            return None;
        }
        let id = token_id(name)?;
        let tokens = self.tokens.lock().expect("tokens lock");
        let t = tokens.get(&id).filter(|t| t.expires_at_ms > now_ms)?;
        t.scram.as_ref().map(|s| s.get(hash).clone())
    }

    /// Publishes the made-up salt key the metadata group applied
    /// (ADR 0163).
    pub(crate) fn set_salt_key(&self, key: Option<lotse_auth::scram::SaltKey>) {
        *self.salt_key.lock().expect("salt key lock") = key;
    }

    /// The key a SCRAM exchange makes up a salt under: the metadata group's,
    /// as last applied; until it holds one, none, and the salt is the
    /// unkeyed one nodes of the release before answer too (ADR 0163).
    pub(crate) fn salt_key(&self) -> Option<lotse_auth::scram::SaltKey> {
        *self.salt_key.lock().expect("salt key lock")
    }

    /// Publishes the runtime users the metadata group applied.
    pub(crate) fn set_users(&self, users: &BTreeMap<String, UserCredentials>) {
        let mut u = self.users.lock().expect("users lock");
        if *u != *users {
            u.clone_from(users);
        }
    }

    /// Publishes the revoked sessions the metadata group applied, and wakes
    /// every connection to check its own if they changed.
    pub(crate) fn set_revocations(&self, revocations: &BTreeMap<Subject, u64>) {
        let mut r = self.revocations.lock().expect("revocations lock");
        if r.0 != *revocations {
            r.0.clone_from(revocations);
            std::mem::take(&mut r.1).set();
        }
    }

    /// Publishes the revoked certificates the metadata group applied, and
    /// wakes every connection to check its own if they changed.
    pub(crate) fn set_revoked_certs(&self, revoked: &BTreeMap<CertKey, RevokedCert>) {
        let keys: BTreeSet<CertKey> = revoked.keys().cloned().collect();
        let mut c = self.certs.lock().expect("certs lock");
        if *c != keys {
            *c = keys;
            std::mem::take(&mut self.revocations.lock().expect("revocations lock").1).set();
        }
    }

    /// Notes that a connection showed `cert`, naming `principal`, at
    /// `now_ms`; reported to the cluster by the main loop.
    pub(crate) fn saw_cert(&self, cert: &CertInfo, principal: &str, now_ms: u64) {
        let key = CertKey { issuer: cert.issuer, serial: cert.serial.clone() };
        let mut seen = self.seen.lock().expect("seen lock");
        // A flood of distinct certificates is bounded: the report keeps the
        // newest few hundred and the rest are noted again next time.
        if seen.len() >= 4 * crate::client::certs::MAX_REPORTED && !seen.contains_key(&key) {
            return;
        }
        let c = seen.entry(key).or_insert_with(|| SeenCert {
            principal: principal.to_owned(),
            not_before_ms: cert.not_before_ms,
            not_after_ms: cert.not_after_ms,
            first_seen_ms: now_ms,
            last_seen_ms: now_ms,
        });
        c.last_seen_ms = c.last_seen_ms.max(now_ms);
    }

    /// The certificates noted since the last call.
    pub(crate) fn take_seen(&self) -> BTreeMap<CertKey, SeenCert> {
        std::mem::take(&mut *self.seen.lock().expect("seen lock"))
    }

    /// Whether the certificate is revoked.
    pub(crate) fn cert_revoked(&self, cert: &CertInfo) -> bool {
        let key = CertKey { issuer: cert.issuer, serial: cert.serial.clone() };
        self.certs.lock().expect("certs lock").contains(&key)
    }

    /// Set once the revoked sessions change after this call.
    pub(crate) fn revocations_changed(&self) -> Signal {
        self.revocations.lock().expect("revocations lock").1.clone()
    }

    /// Whether a session of `principal` whose credential dates from
    /// `since_ms` (ms since the Unix epoch) is revoked: its user or one of
    /// its groups was revoked at a later time.
    pub(crate) fn revoked(&self, principal: &Principal, since_ms: u64) -> bool {
        let Principal::User { name, groups } = principal else { return false };
        let r = self.revocations.lock().expect("revocations lock");
        let later = |s: Subject| r.0.get(&s).is_some_and(|&before| since_ms < before);
        later(Subject::User(name.clone())) || groups.iter().any(|g| later(Subject::Group(g.clone())))
    }

    /// The credential of `user` for the SCRAM mechanism built on `hash`:
    /// configured first, then runtime. A configured user has SHA-512's
    /// alone, and a runtime user SHA-256's only for a password set from
    /// cluster version 0.5 (ADR 0157); without one the exchange fails at
    /// the proof as a wrong password does.
    pub(crate) fn credential(&self, user: &str, hash: ScramHash) -> Option<ScramCredential> {
        if let Some(c) = self.cfg.users.get(user) {
            return (hash == ScramHash::Sha512).then(|| c.clone());
        }
        self.users.lock().expect("users lock").get(user).and_then(|u| u.get(hash).cloned())
    }

    /// A turn for one PLAIN derivation asked for at `now`: how long to wait
    /// for it, or `None` when the node's budget is spent for longer than an
    /// attempt waits (ADR 0157).
    pub(crate) fn plain_turn(&self, now: Instant) -> Option<Duration> {
        self.plain_budget.lock().expect("plain budget lock").reserve(now)
    }

    /// Checks a bearer token.
    pub(crate) async fn verify_token(&self, token: &str) -> Result<Verified, TokenError> {
        match &self.oidc {
            Some(o) => o.verify(token).await,
            None => Err(TokenError::Invalid("OAUTHBEARER is not enabled".into())),
        }
    }
}

#[derive(Default)]
struct Keys {
    jwks: Jwks,
    fetched: Option<Instant>,
}

/// Tokens of one issuer, with its keys cached.
struct Oidc<R> {
    rt: R,
    cfg: OidcConfig,
    keys: Mutex<Keys>,
}

impl<R: Clock + Http> Oidc<R> {
    async fn verify(&self, token: &str) -> Result<Verified, TokenError> {
        let kid = oauth::key_id(token)?;
        let refetch = {
            let k = self.keys.lock().expect("keys lock");
            !k.jwks.has(&kid) && k.fetched.is_none_or(|t| self.rt.now() - t >= JWKS_REFETCH_EVERY)
        };
        if refetch {
            // Another connection may fetch at the same time; both store the
            // same keys.
            self.keys.lock().expect("keys lock").fetched = Some(self.rt.now());
            let jwks = self.fetch().await?;
            self.keys.lock().expect("keys lock").jwks = jwks;
        }
        let jwks = self.keys.lock().expect("keys lock").jwks.clone();
        oauth::validate(token, &jwks, &self.cfg.settings(), self.rt.unix_time().as_secs())
    }

    async fn fetch(&self) -> Result<Jwks, TokenError> {
        let get = |url: String| async move {
            self.rt.get(&url).await.map_err(|e| TokenError::Metadata(format!("{url}: {e}")))
        };
        let url = match &self.cfg.jwks_url {
            Some(u) => u.clone(),
            None => oauth::jwks_uri(&get(oauth::discovery_url(&self.cfg.issuer)).await?, &self.cfg.issuer)?,
        };
        Jwks::parse(&get(url).await?)
    }
}

#[cfg(test)]
mod tests;

/// The token id a Kafka client names as its SCRAM user (ADR 0159): the
/// decimal digits Lotse wrote it with and nothing else, so one id has one
/// name (no sign, no leading zero).
pub(crate) fn token_id(name: &str) -> Option<u64> {
    let id: u64 = name.parse().ok()?;
    (id.to_string() == name).then_some(id)
}
