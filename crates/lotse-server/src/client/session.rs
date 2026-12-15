//! Who one connection acts as, and how it gets there: a certificate, SASL
//! SCRAM-SHA-512, SASL OAUTHBEARER or an access token (`LOTSE-TOKEN`, ADR
//! 0133), on a Kafka listener SCRAM-SHA-256 and, over TLS, PLAIN too (ADR
//! 0157), and authenticating again before the session ends.
//!
//! All of this runs in the connection's own task. The main loop only ever
//! sees requests together with the principal they act as.

use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use lotse_auth::scram::{self, ScramHash, ScramServer};
use lotse_auth::token::{self, Token};
use lotse_auth::{oauth, plain};
use lotse_proto::{
    ErrorCode, SaslAuthenticateRequest, SaslAuthenticateResponse, SaslHandshakeRequest, SaslHandshakeResponse,
    session_mechanism,
};
use lotse_rt::{CertInfo, Clock, Http, Instant, PeerIdentity, Rng};

use crate::auth::{Auth, OpenSession, Principal};

enum Sasl {
    /// No exchange under way.
    Idle,
    /// `SaslHandshake` chose a mechanism; its first message comes next.
    Chosen(&'static str),
    /// SCRAM's first round is done, with the mechanism built on this hash;
    /// `true` for a Kafka client signing in with a delegation token (the
    /// extension `tokenauth=true`, ADR 0159).
    Scram(Box<ScramServer>, ScramHash, bool),
}

fn is_scram(mechanism: &str) -> bool {
    ScramHash::from_mechanism(mechanism).is_some()
}

/// The audit log's name of a SCRAM login: `token` for a Kafka delegation
/// token's (ADR 0159), as for a token's native sign-in, else the mechanism's.
fn login_audit_name(hash: ScramHash, token: bool) -> &'static str {
    if token { "token" } else { scram_audit_name(hash) }
}

/// The audit log's name of a SCRAM mechanism: `scram` for SHA-512, as
/// before ADR 0157.
fn scram_audit_name(hash: ScramHash) -> &'static str {
    match hash {
        ScramHash::Sha512 => "scram",
        ScramHash::Sha256 => "scram-sha-256",
    }
}

/// One connection's authentication.
pub(crate) struct Session<R> {
    auth: Arc<Auth<R>>,
    /// The connection came through a Kafka listener: it offers what Kafka
    /// clients speak, SCRAM-SHA-256 among it (ADR 0157).
    kafka: bool,
    /// The connection speaks TLS: only then is PLAIN, which sends the
    /// password itself, offered or taken (ADR 0157).
    tls: bool,
    principal: Option<Principal>,
    /// The certificate the connection showed, if a cluster admin may revoke
    /// it (ADR 0090).
    cert: Option<CertInfo>,
    /// The principal that certificate names, when it authenticates (ADR 0091).
    cert_name: Option<String>,
    /// The renewal CA issued that certificate: it holds only while the
    /// metadata group records it (ADR 0123).
    renewal_issued: bool,
    /// When the session ends; `None` for one that lasts the connection
    /// (a certificate, or no authentication required).
    until: Option<Instant>,
    /// The name a SASL login established; authenticating again must keep it.
    sasl_name: Option<String>,
    /// When the session's credential dates from, ms since the Unix epoch:
    /// a token's `iat` (0 without one), the time of a SCRAM login, or when
    /// the connection was made. A revocation after it ends the session
    /// (ADR 0070).
    since_ms: u64,
    sasl: Sasl,
    /// Its number among the node's open sessions (ADR 0121).
    slot: u64,
    /// How it signed in, [`lotse_proto::session_mechanism`].
    mechanism: u8,
    /// The other end's address.
    peer: String,
    /// When the connection was made, ms since the Unix epoch.
    connected_ms: u64,
    /// When the session ends, ms since the Unix epoch; 0 for never.
    expires_ms: u64,
    /// The access token the session signed in with (ADR 0133): it lasts
    /// only while the metadata group holds the token.
    token_id: Option<u64>,
    /// When that token expires: the connection closes then, also while it
    /// waits.
    token_ends: Option<Instant>,
    /// Its principal held as many connections here as its limit allows
    /// when the connection came (ADR 0148): its first request is refused
    /// with `CONNECTION_LIMIT` and the connection closes.
    over_limit: bool,
    /// The earliest a signed-in connection may authenticate again with
    /// PLAIN: half its session after it signed in (ADR 0157).
    reauth_after: Option<Instant>,
    /// The name a SCRAM or PLAIN sign-in tried, for the audit log's record
    /// of a refusal (ADR 0149).
    tried: Option<String>,
}

/// What every failed token sign-in says, whatever the reason, so a guesser
/// learns nothing (ADR 0133).
const TOKEN_FAILED: &str = "authentication failed";

/// What every failed PLAIN sign-in says, for a wrong password, an unknown
/// user and a malformed message alike, so the answer does not say whether
/// the user exists (ADR 0157).
const PLAIN_FAILED: &str = "authentication failed";

impl<R> Drop for Session<R> {
    fn drop(&mut self) {
        self.auth.sessions.close(self.slot);
    }
}

/// What became of one `SaslAuthenticate` step.
pub(crate) struct Step {
    pub(crate) response: SaslAuthenticateResponse,
    /// The attempt failed: the connection closes after the answer.
    pub(crate) close: bool,
}

impl<R: Clock + Http + Rng + Clone> Session<R> {
    /// A session for a connection whose other end proved `identity`;
    /// `kafka` for one through a Kafka listener, `tls` for one over TLS.
    pub(crate) fn new(
        auth: Arc<Auth<R>>,
        identity: Option<PeerIdentity>,
        cert: Option<CertInfo>,
        peer: String,
        now_ms: u64,
        kafka: bool,
        tls: bool,
    ) -> Session<R> {
        // Node certificates are revoked in the CRL file only (ADR 0090).
        let cert = cert.filter(|_| !matches!(identity, Some(PeerIdentity::Node(_))));
        let cert_name = match (&identity, auth.cfg.mtls) {
            (Some(PeerIdentity::Principal(name)), true) => Some(name.clone()),
            _ => None,
        };
        let renewal_issued = cert_name.is_some() && cert.as_ref().is_some_and(|c| auth.cfg.renewal.issued(&c.issuer));
        let principal = match identity {
            Some(PeerIdentity::Node(id)) => Some(Principal::Node(id)),
            Some(PeerIdentity::Principal(name)) if auth.cfg.mtls => Some(Principal::User { name, groups: Vec::new() }),
            _ if !auth.cfg.required => Some(Principal::Anonymous),
            _ => None,
        };
        let mechanism = match principal {
            Some(Principal::Node(_) | Principal::User { .. }) => session_mechanism::CERTIFICATE,
            _ => session_mechanism::NONE,
        };
        let mut session = Session {
            auth,
            kafka,
            tls,
            principal,
            cert,
            cert_name,
            renewal_issued,
            until: None,
            sasl_name: None,
            since_ms: now_ms,
            sasl: Sasl::Idle,
            slot: 0,
            mechanism,
            peer,
            connected_ms: now_ms,
            expires_ms: 0,
            token_id: None,
            token_ends: None,
            over_limit: false,
            reauth_after: None,
            tried: None,
        };
        // A certificate names its principal at once: counted before this
        // connection is (slots start at 1).
        session.over_limit = session.principal.as_ref().is_some_and(|p| session.auth.at_connection_limit(p, 0));
        if session.over_limit {
            session.auth.refusals.principal();
        }
        session.slot = session.auth.sessions.open(session.open());
        // A certificate signs a user in at once (ADR 0149).
        if let Some(p @ Principal::User { .. }) = &session.principal {
            let actor = crate::audit::Actor {
                principal: format!("user:{p}"),
                mechanism: crate::audit::mechanism_name(session.mechanism),
                group: None,
            };
            let e = crate::audit::node_event(crate::audit::Kind::SignIn, actor, now_ms, &session.peer);
            session.auth.audit.record(e);
        }
        session
    }

    /// Records that a revocation ended this connection (ADR 0149).
    pub(crate) fn record_revoked(&self, now_ms: u64) {
        let Some(p) = &self.principal else { return };
        let principal = match p {
            Principal::User { name, .. } => format!("user:{name}"),
            Principal::Node(id) => format!("node:{id}"),
            Principal::Anonymous => "anonymous".into(),
        };
        let actor =
            crate::audit::Actor { principal, mechanism: crate::audit::mechanism_name(self.mechanism), group: None };
        self.auth.audit.record(crate::audit::node_event(crate::audit::Kind::Revoked, actor, now_ms, &self.peer));
    }

    /// Records a sign-in refused before the session could judge it, as when
    /// a Kafka listener's tenant does not exist (ADR 0149, ADR 0150), like
    /// every other refusal: `sasl` holds the SASL message refused, `None`
    /// for a certificate's sign-in. A SASL exchange under way ends.
    pub(crate) fn record_refused(&mut self, now_ms: u64, sasl: Option<&[u8]>) {
        let (principal, mechanism) = match sasl {
            Some(bytes) => {
                let (tried, mechanism) = match &self.sasl {
                    Sasl::Chosen(m) if is_scram(m) => {
                        (crate::audit::scram_name(bytes), ScramHash::from_mechanism(m).map(scram_audit_name))
                    }
                    Sasl::Scram(_, hash, token) => (self.tried.clone(), Some(login_audit_name(*hash, *token))),
                    Sasl::Chosen(m) if *m == plain::MECHANISM => (plain_name(bytes), Some("plain")),
                    Sasl::Chosen(m) if *m == token::MECHANISM => (None, Some("token")),
                    Sasl::Chosen(_) => (None, Some("oauth")),
                    Sasl::Idle => (None, None),
                };
                (tried.unwrap_or_default(), mechanism.map(str::to_string))
            }
            None => {
                let principal = match &self.principal {
                    Some(Principal::User { name, .. }) => format!("user:{name}"),
                    Some(Principal::Node(id)) => format!("node:{id}"),
                    Some(Principal::Anonymous) | None => "anonymous".into(),
                };
                (principal, crate::audit::mechanism_name(self.mechanism))
            }
        };
        self.sasl = Sasl::Idle;
        let actor = crate::audit::Actor { principal, mechanism, group: None };
        let mut e = crate::audit::node_event(crate::audit::Kind::SignInRefused, actor, now_ms, &self.peer);
        e.outcome = Some(ErrorCode::AUTHENTICATION_FAILED);
        self.auth.audit.record(e);
    }

    /// The session as `DescribeSessions` lists it (ADR 0121).
    fn open(&self) -> OpenSession {
        OpenSession {
            principal: self.principal.clone(),
            mechanism: self.mechanism,
            peer: self.peer.clone(),
            connected_ms: self.connected_ms,
            credential_ms: self.since_ms,
            expires_ms: self.expires_ms,
            token_id: self.token_id,
        }
    }

    /// Whether the connection came over its principal's connection limit
    /// (ADR 0148).
    pub(crate) fn over_limit(&self) -> bool {
        self.over_limit
    }

    /// Who the connection acts as at `now`; `None` before authenticating or
    /// after the session ended.
    pub(crate) fn principal(&self, now: Instant) -> Option<&Principal> {
        if self.until.is_some_and(|u| now >= u) {
            return None;
        }
        self.principal.as_ref()
    }

    /// How the session signed in, [`lotse_proto::session_mechanism`].
    pub(crate) fn mechanism(&self) -> u8 {
        self.mechanism
    }

    /// Whether a revocation ended this session (ADR 0070), or the access
    /// token it signed in with is gone or expired at `now_ms` (ms since the
    /// Unix epoch): the connection closes, and the client authenticates
    /// afresh on a new one.
    pub(crate) fn revoked(&self, now_ms: u64) -> bool {
        // A certificate a cluster admin revoked ends the connection whoever
        // it then authenticates as (ADR 0090).
        self.cert.as_ref().is_some_and(|c| self.auth.cert_revoked(c))
            || self.principal.as_ref().is_some_and(|p| self.auth.revoked(p, self.since_ms))
            || self.unrecorded()
            // A revoked token, or one whose owner was deleted, is gone from
            // the metadata state (ADR 0133). An expired one ends the session
            // by the wall clock too: the monotonic deadline armed at sign-in
            // misses a forward step of the wall clock (an NTP step, a
            // resumed virtual machine), which would let the session outlive
            // the token.
            || self.token_id.is_some_and(|id| !self.auth.token_live(id, now_ms))
    }

    /// When the connection closes by itself: when the token it signed in
    /// with expires. `None` for every other session, which only stops
    /// serving requests when it ends.
    pub(crate) fn closes_at(&self) -> Option<Instant> {
        self.token_ends
    }

    /// The renewal CA issued the connection's certificate, and the metadata
    /// group does not record it for that principal (ADR 0123): not, or not
    /// yet, or no longer, as when a later renewal of the same certificate
    /// replaced it. Without the record a stolen renewal CA key mints
    /// nothing that works.
    fn unrecorded(&self) -> bool {
        self.renewal_issued
            && match (&self.cert, &self.cert_name) {
                (Some(cert), Some(name)) => !self.auth.renewed_for(cert, name),
                _ => true,
            }
    }

    /// The client certificate the connection authenticated with and the
    /// principal it names, for a renewal (ADR 0123).
    pub(crate) fn presented(&self) -> Option<(CertInfo, String)> {
        Some((self.cert.clone()?, self.cert_name.clone()?))
    }

    /// Tells the node that the connection's certificate was accepted, for
    /// the inventory (ADR 0091): only a certificate that authenticates.
    pub(crate) fn note_cert(&self, now_ms: u64) {
        if let (Some(cert), Some(name)) = (&self.cert, &self.cert_name) {
            self.auth.saw_cert(cert, name, now_ms);
        }
    }

    /// Set when revocations change, so a waiting connection checks again.
    pub(crate) fn revocations_changed(&self) -> crate::signal::Signal {
        self.auth.revocations_changed()
    }

    pub(crate) fn handshake(&mut self, req: &SaslHandshakeRequest) -> SaslHandshakeResponse {
        let mechanisms = self.auth.cfg.mechanisms_for(self.kafka, self.tls);
        let chosen = match req.mechanism.as_str() {
            scram::MECHANISM if self.auth.cfg.scram => Some(scram::MECHANISM),
            // Kafka clients' alone (ADR 0157): a native listener never takes it.
            scram::MECHANISM_256 if self.auth.cfg.scram && self.kafka => Some(scram::MECHANISM_256),
            // The password itself travels: over TLS on a Kafka listener only (ADR 0157).
            plain::MECHANISM if self.auth.cfg.offers_plain(self.kafka, self.tls) => Some(plain::MECHANISM),
            oauth::MECHANISM if self.auth.cfg.oidc.is_some() => Some(oauth::MECHANISM),
            token::MECHANISM if self.auth.cfg.tokens => Some(token::MECHANISM),
            _ => None,
        };
        match chosen {
            Some(m) => {
                self.sasl = Sasl::Chosen(m);
                SaslHandshakeResponse { error: ErrorCode::NONE, mechanisms }
            }
            None => {
                self.sasl = Sasl::Idle;
                SaslHandshakeResponse { error: ErrorCode::UNSUPPORTED_SASL_MECHANISM, mechanisms }
            }
        }
    }

    /// One `SaslAuthenticate`, recorded in the audit log when it signs the
    /// connection in or is refused (ADR 0149).
    pub(crate) async fn authenticate(&mut self, rt: &R, req: &SaslAuthenticateRequest) -> Step {
        let mechanism = match &self.sasl {
            Sasl::Chosen(m) if is_scram(m) => {
                self.tried = crate::audit::scram_name(&req.auth_bytes);
                ScramHash::from_mechanism(m).map(scram_audit_name)
            }
            Sasl::Scram(_, hash, token) => Some(login_audit_name(*hash, *token)),
            Sasl::Chosen(m) if *m == plain::MECHANISM => {
                self.tried = plain_name(&req.auth_bytes);
                Some("plain")
            }
            Sasl::Chosen(m) if *m == token::MECHANISM => Some("token"),
            Sasl::Chosen(_) => Some("oauth"),
            Sasl::Idle => None,
        };
        let step = self.authenticate_once(rt, req).await;
        let now = unix_ms(rt);
        let kind = if step.close {
            Some(crate::audit::Kind::SignInRefused)
        } else if step.response.error == ErrorCode::NONE && step.response.session_lifetime_ms > 0 {
            Some(crate::audit::Kind::SignIn)
        } else {
            None
        };
        if let Some(kind) = kind {
            let principal = match (&self.sasl_name, kind) {
                (Some(n), crate::audit::Kind::SignIn) => format!("user:{n}"),
                (Some(n), _) => n.clone(),
                (None, _) => self.tried.clone().unwrap_or_default(),
            };
            let actor = crate::audit::Actor { principal, mechanism: mechanism.map(str::to_string), group: None };
            let mut e = crate::audit::node_event(kind, actor, now, &self.peer);
            if kind == crate::audit::Kind::SignInRefused {
                e.outcome = Some(step.response.error);
            }
            self.auth.audit.record(e);
        }
        step
    }

    async fn authenticate_once(&mut self, rt: &R, req: &SaslAuthenticateRequest) -> Step {
        match std::mem::replace(&mut self.sasl, Sasl::Idle) {
            Sasl::Idle => failed("SaslHandshake comes first"),
            Sasl::Chosen(m) if is_scram(m) => {
                let hash = ScramHash::from_mechanism(m).expect("a SCRAM mechanism");
                // The user's credential of this exchange's hash: a user
                // without one, as one whose password was set before 0.5 has
                // none for SHA-256, fails at the proof as a wrong password does (ADR 0157).
                // A user without one gets a made-up salt, keyed under the
                // cluster's salt key once it has one (ADR 0163).
                let mut server = ScramServer::new(hash).with_salt_key(self.auth.salt_key());
                let auth = self.auth.clone();
                // A Kafka client with a delegation token (ADR 0159) names
                // the token's id and proves its text: only on a Kafka
                // listener, and a token that is unknown, expired, revoked or
                // not made for Kafka has no credential, so it fails at the
                // proof as a wrong password does, along the same path.
                let (kafka, now_ms) = (self.kafka, unix_ms(rt));
                let mut token = false;
                let lookup = |u: &str, t: bool| {
                    token = t;
                    match t {
                        true if kafka => auth.token_credential(u, hash, now_ms),
                        true => None,
                        false => auth.credential(u, hash),
                    }
                };
                match server.first_with_token(&req.auth_bytes, lookup, &nonce(rt)) {
                    Ok(first) => {
                        self.sasl = Sasl::Scram(Box::new(server), hash, token);
                        Step { response: answer(ErrorCode::NONE, None, first.into(), 0), close: false }
                    }
                    Err(_) => failed("authentication failed"),
                }
            }
            Sasl::Scram(mut server, _, true) => {
                let step = match server.last(&req.auth_bytes) {
                    Ok((name, last)) => self.with_scram_token(rt, &name, last.into()),
                    Err(_) => failed("authentication failed"),
                };
                if step.response.error != ErrorCode::CONNECTION_LIMIT {
                    self.auth.token_sign_ins.count(!step.close);
                }
                step
            }
            Sasl::Scram(mut server, hash, false) => match server.last(&req.auth_bytes) {
                Ok((name, last)) => {
                    let since = unix_ms(rt);
                    let how = match hash {
                        ScramHash::Sha512 => session_mechanism::SCRAM_SHA_512,
                        ScramHash::Sha256 => session_mechanism::SCRAM_SHA_256,
                    };
                    self.established(rt, how, name, Vec::new(), None, since, last.into(), None)
                }
                Err(_) => failed("authentication failed"),
            },
            Sasl::Chosen(plain::MECHANISM) => self.with_plain(rt, &req.auth_bytes).await,
            Sasl::Chosen(token::MECHANISM) => {
                let step = self.with_token(rt, &req.auth_bytes);
                // A connection-limit refusal is counted as a refusal, not
                // as a token that failed.
                if step.response.error != ErrorCode::CONNECTION_LIMIT {
                    self.auth.token_sign_ins.count(!step.close);
                }
                step
            }
            Sasl::Chosen(_) => {
                let token = match oauth::token_of(&req.auth_bytes) {
                    Ok(t) => t,
                    Err(e) => return failed(&e.to_string()),
                };
                match self.auth.verify_token(&token).await {
                    Ok(v) => {
                        let left = Duration::from_secs(v.expires_at).saturating_sub(rt.unix_time());
                        // Without `iat` a token counts as issued at time 0:
                        // any revocation of its principal covers it.
                        let issued = v.issued_at.unwrap_or(0).saturating_mul(1000);
                        let how = session_mechanism::OAUTHBEARER;
                        self.established(rt, how, v.principal, v.groups, Some(left), issued, Bytes::new(), None)
                    }
                    Err(e) => failed(&e.to_string()),
                }
            }
        }
    }

    /// Signs in with SASL PLAIN (ADR 0157): the password checked against
    /// the user's SCRAM-SHA-512 credential, one PBKDF2 derivation of up to
    /// `plain::MAX_ITERATIONS` an attempt, an unknown user's against a
    /// stand-in at the usual count. The node runs it, where SCRAM leaves the
    /// derivation to the client, so the node's budget gives each attempt a
    /// turn (`Auth::plain_turn`) and a connection re-authenticates only
    /// after half its session.
    async fn with_plain(&mut self, rt: &R, bytes: &[u8]) -> Step {
        // The handshake chose PLAIN only on a Kafka listener over TLS, so no
        // test reaches this: defence in depth, as it is what keeps a
        // password off a connection without TLS.
        if !self.auth.cfg.offers_plain(self.kafka, self.tls) {
            return failed(PLAIN_FAILED);
        }
        let Some(message) = plain::Message::parse(bytes) else { return failed(PLAIN_FAILED) };
        // As Kafka's PlainSaslServer: a session acts only as the user who
        // signed in. Checked before the password, so its own message says
        // nothing about the password or the user.
        let Some(user) = message.authorized() else {
            return failed("authentication failed: the authorization id must be empty or name the user");
        };
        // Kafka clients re-authenticate near the session's end: earlier, a
        // connection would only be looping derivations. Refused before any
        // work and whoever the user is.
        if self.reauth_after.is_some_and(|t| rt.now() < t) {
            return failed(PLAIN_FAILED);
        }
        // The node's budget, taken before the user is looked up, so a wait
        // or a refusal says nothing about the user.
        match self.auth.plain_turn(rt.now()) {
            None => return failed(PLAIN_FAILED),
            Some(wait) if !wait.is_zero() => rt.sleep(wait).await,
            Some(_) => {}
        }
        if !plain::verify(self.auth.credential(user, ScramHash::Sha512), &message.password) {
            return failed(PLAIN_FAILED);
        }
        let since = unix_ms(rt);
        let name = user.to_owned();
        self.established(rt, session_mechanism::PLAIN, name, Vec::new(), None, since, Bytes::new(), None)
    }

    /// Signs in with an access token's text (ADR 0133): the session acts
    /// as the token's owner with no groups, so only roles bound to the
    /// owner's name count, and dates from the token's creation, so the
    /// owner's revoked sessions cover it.
    fn with_token(&mut self, rt: &R, text: &[u8]) -> Step {
        let now_ms = unix_ms(rt);
        let presented = std::str::from_utf8(text).ok().and_then(Token::parse);
        let found = presented.and_then(|t| {
            let stored = self.auth.token(t.id)?;
            // Expired tokens stay in the state until the next token is created.
            (stored.expires_at_ms > now_ms && token::matches(&stored.hash, &t)).then_some((t.id, stored))
        });
        let Some((id, stored)) = found else { return failed(TOKEN_FAILED) };
        let left = Duration::from_millis(stored.expires_at_ms - now_ms);
        let how = session_mechanism::TOKEN;
        let step = self.established(
            rt,
            how,
            stored.owner,
            Vec::new(),
            Some(left),
            stored.created_at_ms,
            Bytes::new(),
            Some(id),
        );
        // Over the owner's connection limit (ADR 0148) the token is good:
        // the refusal says so, and clients try again.
        if step.close && step.response.error != ErrorCode::CONNECTION_LIMIT {
            return failed(TOKEN_FAILED);
        }
        self.token_ends = Some(rt.now() + left);
        step
    }

    /// A Kafka client proved a delegation token's text over SCRAM (ADR
    /// 0159), naming the token's id: the session acts as the token's owner
    /// as one signed in with the text natively does ([`Session::with_token`]),
    /// as long as the token lives. Looked up again: the token may have gone
    /// or expired since the first message; then it fails as a wrong password
    /// does.
    fn with_scram_token(&mut self, rt: &R, name: &str, last: Bytes) -> Step {
        // Only a Kafka listener looks a token login up; here as well, so a
        // proof checked against anything else never becomes a token's
        // session, whatever the first step found.
        if !self.kafka {
            return failed("authentication failed");
        }
        let now_ms = unix_ms(rt);
        let found = crate::auth::token_id(name).and_then(|id| {
            let stored = self.auth.token(id)?;
            (self.auth.cfg.tokens && stored.expires_at_ms > now_ms && stored.scram.is_some()).then_some((id, stored))
        });
        let Some((id, stored)) = found else { return failed("authentication failed") };
        let left = Duration::from_millis(stored.expires_at_ms - now_ms);
        let how = session_mechanism::TOKEN;
        let step =
            self.established(rt, how, stored.owner, Vec::new(), Some(left), stored.created_at_ms, last, Some(id));
        if step.close && step.response.error != ErrorCode::CONNECTION_LIMIT {
            return failed("authentication failed");
        }
        if !step.close {
            self.token_ends = Some(rt.now() + left);
        }
        step
    }

    /// A SASL login succeeded for `name`: the session runs until
    /// `max_session`, or until `left` if that is sooner. `token_id` names
    /// the access token it signed in with, if it did.
    #[allow(clippy::too_many_arguments)]
    fn established(
        &mut self,
        rt: &R,
        mechanism: u8,
        name: String,
        groups: Vec<String>,
        left: Option<Duration>,
        since_ms: u64,
        bytes: Bytes,
        token_id: Option<u64>,
    ) -> Step {
        // Authenticating again renews the session; it cannot change who
        // the connection is.
        if self.sasl_name.as_ref().is_some_and(|n| *n != name) {
            return failed("authenticating again must keep the same principal");
        }
        let lifetime = left.map_or(self.auth.cfg.max_session, |l| l.min(self.auth.cfg.max_session));
        if lifetime.is_zero() {
            return failed("the token has expired");
        }
        let principal = Principal::User { name: name.clone(), groups };
        if self.auth.revoked(&principal, since_ms) {
            return failed("the principal's sessions were revoked after this credential was issued");
        }
        self.until = Some(rt.now() + lifetime);
        self.sasl_name = Some(name);
        self.since_ms = since_ms;
        if self.auth.at_connection_limit(&principal, self.slot) {
            self.auth.refusals.principal();
            return Step {
                response: answer(
                    ErrorCode::CONNECTION_LIMIT,
                    Some(
                        "the principal holds as many connections on this node as its limit allows; close one or try again later",
                    ),
                    Bytes::new(),
                    0,
                ),
                close: true,
            };
        }
        self.principal = Some(principal);
        let ms = u64::try_from(lifetime.as_millis()).unwrap_or(u64::MAX);
        self.mechanism = mechanism;
        self.expires_ms = unix_ms(rt).saturating_add(ms);
        self.token_id = token_id;
        self.token_ends = None;
        self.reauth_after = Some(rt.now() + lifetime / 2);
        self.auth.sessions.update(self.slot, self.open());
        Step { response: answer(ErrorCode::NONE, None, bytes, ms), close: false }
    }
}

/// Now, in ms since the Unix epoch.
fn unix_ms<R: Clock>(rt: &R) -> u64 {
    u64::try_from(rt.unix_time().as_millis()).unwrap_or(u64::MAX)
}

fn answer(error: ErrorCode, why: Option<&str>, auth_bytes: Bytes, ms: u64) -> SaslAuthenticateResponse {
    SaslAuthenticateResponse { error, error_msg: why.map(str::to_owned), auth_bytes, session_lifetime_ms: ms }
}

fn failed(why: &str) -> Step {
    Step { response: answer(ErrorCode::AUTHENTICATION_FAILED, Some(why), Bytes::new(), 0), close: true }
}

/// The user a PLAIN message (`authzid NUL user NUL password`) tries, for a
/// refused sign-in's record: never the password.
fn plain_name(bytes: &[u8]) -> Option<String> {
    let text = std::str::from_utf8(bytes).ok()?;
    let mut parts = text.split('\0');
    parts.next()?;
    parts.next().filter(|u| !u.is_empty()).map(str::to_owned)
}

/// A fresh server nonce: 24 secret bytes, hex.
fn nonce<R: Rng>(rt: &R) -> String {
    let mut b = [0u8; 24];
    rt.fill_secret(&mut b);
    b.iter().map(|x| format!("{x:02x}")).collect()
}
