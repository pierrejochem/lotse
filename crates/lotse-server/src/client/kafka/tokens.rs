//! Kafka's delegation token requests on access tokens (ADR 0159): `CreateDelegationToken`,
//! `DescribeDelegationToken`, `RenewDelegationToken` and `ExpireDelegationToken`, run as the native `CreateToken`,
//! `DescribeTokens` and `RevokeToken` (ADR 0133).
//!
//! A delegation token is an access token that also signs in over SCRAM. Kafka's protocol hands the token's secret to
//! the client in the answer to its create, so here the node draws the secret, not the client: 32 bytes and the
//! token's id from the runtime's source of secrets, the id at or above 2^63, where no record's index reaches. The id
//! is chosen before the record is written because Kafka's clients sign in with SCRAM with the token's id as the user
//! name and the token's HMAC, in base64, as the password, and the HMAC is the token's text (`lotse_tok_<id>_<secret>`),
//! which names the id. The node derives both SCRAM credentials of that password with a random salt each and 4,096
//! iterations, and sends the metadata leader the secret's SHA-256 and the credentials, never the secret: the leader
//! keeps them with the token from cluster version 0.5. The answer carries the token's id in decimal, its text as
//! the HMAC and its expiry; the text also signs in natively (`LOTSE-TOKEN`), as any token's.
//!
//! Who may do what is the native requests' rule, by role and ownership and never by a Kafka ACL: a user makes
//! tokens for themselves, a cluster admin for anyone; a user lists their own, a cluster admin or viewer every one; a
//! user expires their own, a cluster admin anyone's. A session signed in with a token does none of this
//! (`DELEGATION_TOKEN_REQUEST_NOT_ALLOWED`), as Kafka refuses token requests over a token's session. Lifetimes are
//! fixed (ADR 0133): a create's `max_lifetime_ms` is rounded up to the next of 7, 30, 90, 180 and 365 days (0 or
//! less 7 days), and a renewal, or an expiry with a period of 0 or more, changes nothing and answers the token's
//! expiry; an expiry with a negative period revokes the token. Only tokens made through Kafka are Kafka's: a
//! describe lists those, and a renewal or expiry finds only those.

use base64::Engine as _;
use base64::engine::general_purpose::STANDARD;
use lotse_auth::scram::{MIN_ITERATIONS, ScramCredential, ScramHash};
use lotse_auth::token::{self, Lifetime, Token};
use lotse_kafka::frame::{self, KafkaResponse, RequestHeader};
use lotse_kafka::messages::describe_delegation_token_response::DescribedDelegationToken;
use lotse_kafka::messages::{
    CreateDelegationTokenRequest, CreateDelegationTokenResponse, DescribeDelegationTokenRequest,
    DescribeDelegationTokenResponse, ExpireDelegationTokenRequest, ExpireDelegationTokenResponse,
    RenewDelegationTokenRequest, RenewDelegationTokenResponse,
};
use lotse_proto::{
    CreateTokenRequest, DescribeTokensRequest, ErrorCode, GroupIndex, KafkaTokenData, Request, Response,
    RevokeTokenRequest, ScramCredentialData, session_mechanism,
};
use lotse_rt::Runtime;

use super::topics::Writes;
use super::{KafkaCtx, Plan, Reply, Then, Translating, code, kafka_error, refusal};
use crate::auth::Principal;
use crate::metadata::{KAFKA_TOKEN_IDS, StoredToken};
use crate::replica::StateMachine;

/// Kafka's delegation token error numbers.
const AUTH_DISABLED: i16 = 61;
const NOT_FOUND: i16 = 62;
const OWNER_MISMATCH: i16 = 63;
const REQUEST_NOT_ALLOWED: i16 = 64;
const AUTHORIZATION_FAILED: i16 = 65;
const EXPIRED: i16 = 66;
const INVALID_PRINCIPAL_TYPE: i16 = 67;

/// Kafka's principal type of a user, the only one a token's owner or renewer may have.
const USER: &str = "User";

/// The name every token a Kafka client makes gets: the native name is the owner's label.
const NAME: &str = "kafka";

/// The lifetime a create asks for, rounded up to the next of the five (ADR 0133); `None` over a year.
pub(crate) fn lifetime(max_lifetime_ms: i64) -> Option<Lifetime> {
    // Kafka reads 0 and less as the server's default, here the shortest.
    let Ok(asked) = u64::try_from(max_lifetime_ms) else { return Some(Lifetime::Week) };
    if asked == 0 {
        return Some(Lifetime::Week);
    }
    [Lifetime::Week, Lifetime::Month, Lifetime::Quarter, Lifetime::Half, Lifetime::Year]
        .into_iter()
        .find(|l| l.millis() >= asked)
}

/// The principal type and name Kafka shows for who asked for a token.
fn requester(who: &Principal) -> (String, String) {
    match who {
        Principal::User { name, .. } => (USER.into(), name.clone()),
        Principal::Anonymous => (USER.into(), "ANONYMOUS".into()),
        Principal::Node(id) => (USER.into(), format!("node {id}")),
    }
}

/// Kafka's code for a native refusal of a token request.
fn token_code(native: ErrorCode) -> i16 {
    match native {
        ErrorCode::NONE => code::NONE,
        ErrorCode::NOT_LEADER | ErrorCode::COORDINATOR_NOT_AVAILABLE => code::LEADER_NOT_AVAILABLE,
        ErrorCode::REQUEST_TIMED_OUT => code::REQUEST_TIMED_OUT,
        ErrorCode::UNKNOWN_RESOURCE => NOT_FOUND,
        ErrorCode::INVALID_REQUEST => code::INVALID_REQUEST,
        ErrorCode::UNSUPPORTED_VERSION => code::UNSUPPORTED_VERSION,
        ErrorCode::UNAUTHORIZED => AUTHORIZATION_FAILED,
        other => kafka_error(other, AUTHORIZATION_FAILED),
    }
}

fn answered(header: &RequestHeader, response: KafkaResponse, denied: Vec<Request>) -> Plan {
    let reply = Reply::Frame(frame::encode_response(header, &response));
    Plan { side: Vec::new(), then: Then::Answer(reply), denied }
}

/// A `CreateToken` that stands for a create in the audit log's record of its refusal: no secret, no credential.
fn create_probe(owner: &str) -> Request {
    Request::CreateToken(CreateTokenRequest {
        name: NAME.into(),
        owner: owner.into(),
        lifetime: Lifetime::Week.code(),
        secret_hash: Default::default(),
        kafka: None,
    })
}

/// Why a request of a session signed in with a token is refused, before anything else is judged: Kafka allows no
/// token request over a token's session, so a leaked token cannot mint or manage successors.
fn over_a_token(at: &Translating<'_, impl Runtime, impl StateMachine>) -> bool {
    at.mechanism == session_mechanism::TOKEN
}

/// `CreateDelegationToken`, versions 1 to 3.
pub(super) fn create<R: Runtime, S: StateMachine>(at: Translating<'_, R, S>, r: CreateDelegationTokenRequest) -> Plan {
    let header = at.header.clone();
    let refused = |error_code: i16, denied: Vec<Request>| {
        let response = CreateDelegationTokenResponse { error_code, ..Default::default() };
        answered(&header, KafkaResponse::CreateDelegationToken(response), denied)
    };
    if !at.view.node.tokens {
        return refused(AUTH_DISABLED, Vec::new());
    }
    let named = r.owner_principal_name.as_deref().filter(|n| !n.is_empty());
    if over_a_token(&at) {
        return refused(REQUEST_NOT_ALLOWED, vec![create_probe(named.unwrap_or_default())]);
    }
    if named.is_some() && r.owner_principal_type.as_deref() != Some(USER) {
        return refused(INVALID_PRINCIPAL_TYPE, Vec::new());
    }
    // Renewers are checked as Kafka checks them, and not kept: a renewal changes nothing (ADR 0159).
    if r.renewers.iter().any(|w| w.principal_type != USER) {
        return refused(INVALID_PRINCIPAL_TYPE, Vec::new());
    }
    // Who may: the native rule, by role and ownership alone (ADR 0133). An ACL never lets anyone make a token
    // that acts as someone else.
    let probe = create_probe(named.unwrap_or_default());
    if at.view.access.check(at.principal, at.host, &probe).is_err() {
        return refused(AUTHORIZATION_FAILED, vec![probe]);
    }
    let owner = match super::super::tokens::owner_for(at.view, at.principal, named.unwrap_or_default()) {
        Ok(owner) => owner,
        Err((ErrorCode::UNAUTHORIZED, _)) => return refused(AUTHORIZATION_FAILED, vec![probe]),
        Err(_) => return refused(code::INVALID_REQUEST, Vec::new()),
    };
    let Some(lifetime) = lifetime(r.max_lifetime_ms) else { return refused(code::INVALID_REQUEST, Vec::new()) };
    // A new format (ADR 0127): nothing is drawn or sent while 0.4 is in force, nor while this node cannot tell (ADR
    // 0164), which is `LEADER_NOT_AVAILABLE`.
    if let Some((error_code, _)) = at.admin_too_early(String::new) {
        return refused(error_code, Vec::new());
    }
    // The node's budget of derivations, taken only once everything else passed: two PBKDF2 derivations of 4,096
    // iterations run in the main loop.
    if !at.token_derivations.lock().expect("token derivations lock").take_at_once(at.view.now) {
        return refused(code::THROTTLING_QUOTA_EXCEEDED, Vec::new());
    }
    let Some(fill) = at.secret else { return refused(code::UNKNOWN_SERVER_ERROR, Vec::new()) };
    let mut secret = [0u8; 32];
    fill(&mut secret);
    let mut id = [0u8; 8];
    fill(&mut id);
    let token = Token::new(u64::from_le_bytes(id) | KAFKA_TOKEN_IDS, secret);
    let data = |hash: ScramHash| {
        let mut salt = [0u8; 16];
        fill(&mut salt);
        let c = ScramCredential::new(hash, &password(&token), &salt, MIN_ITERATIONS);
        ScramCredentialData {
            iterations: c.iterations,
            salt: c.salt.into(),
            stored_key: c.stored_key.into(),
            server_key: c.server_key.into(),
        }
    };
    let kafka = KafkaTokenData { id: token.id, sha256: data(ScramHash::Sha256), sha512: data(ScramHash::Sha512) };
    let native = Request::CreateToken(CreateTokenRequest {
        name: NAME.into(),
        owner: owner.clone(),
        lifetime: lifetime.code(),
        secret_hash: token.hash().to_vec().into(),
        kafka: Some(Box::new(kafka)),
    });
    // Kafka names who asked from version 3; before, the fields must stay empty.
    let (requester_type, requester_name) =
        if header.api_version >= 3 { requester(at.principal) } else { Default::default() };
    // The secret stays in this answer alone: it is never stored, logged or sent anywhere else.
    let answer = move |responses: &[Response]| {
        let response = match responses.first() {
            Some(Response::CreateToken(c)) if c.error == ErrorCode::NONE && c.id == token.id => {
                let expiry = i64::try_from(c.expires_at_ms).unwrap_or(i64::MAX);
                CreateDelegationTokenResponse {
                    principal_type: USER.into(),
                    principal_name: owner,
                    token_requester_principal_type: requester_type,
                    token_requester_principal_name: requester_name,
                    issue_timestamp_ms: expiry.saturating_sub(lifetime.millis() as i64),
                    expiry_timestamp_ms: expiry,
                    max_timestamp_ms: expiry,
                    token_id: token.id.to_string(),
                    hmac: token.text().into_bytes().into(),
                    ..Default::default()
                }
            }
            // Made under another id, as no leader of this release does: the credentials would not sign in.
            Some(Response::CreateToken(c)) if c.error == ErrorCode::NONE => {
                CreateDelegationTokenResponse { error_code: code::UNKNOWN_SERVER_ERROR, ..Default::default() }
            }
            Some(Response::CreateToken(c)) => {
                CreateDelegationTokenResponse { error_code: token_code(c.error), ..Default::default() }
            }
            other => {
                let error_code = other.and_then(refusal).map_or(code::UNKNOWN_SERVER_ERROR, |(e, _)| token_code(e));
                CreateDelegationTokenResponse { error_code, ..Default::default() }
            }
        };
        Reply::Frame(frame::encode_response(&header, &KafkaResponse::CreateDelegationToken(response)))
    };
    let writes = Writes { requests: vec![(native, None)], answer: Box::new(answer) };
    Plan { side: Vec::new(), then: Then::Writes(writes), denied: Vec::new() }
}

/// The SCRAM password of a delegation token, as Kafka's clients sign in with it: its HMAC, here its text, in
/// base64 with padding (Java's `Base64.getEncoder`).
pub(crate) fn password(token: &Token) -> String {
    STANDARD.encode(token.text())
}

/// What a `DescribeDelegationToken` answer needs.
pub(crate) struct DescribeTokensCtx {
    header: RequestHeader,
    /// The owners asked for, by Kafka's principal type and name; `None` for every owner.
    owners: Option<Vec<(String, String)>>,
}

impl DescribeTokensCtx {
    pub(crate) fn header(&self) -> &RequestHeader {
        &self.header
    }

    /// Kafka's answer: each Kafka token the native answer lists for the principal, of the owners asked for, without
    /// its HMAC, which the cluster does not keep.
    pub(crate) fn answer(self, response: &Response) -> DescribeDelegationTokenResponse {
        let tokens = match response {
            Response::DescribeTokens(d) if d.error == ErrorCode::NONE => &d.tokens,
            Response::DescribeTokens(d) => {
                return DescribeDelegationTokenResponse { error_code: token_code(d.error), ..Default::default() };
            }
            other => {
                let error_code = refusal(other).map_or(code::UNKNOWN_SERVER_ERROR, |(e, _)| token_code(e));
                return DescribeDelegationTokenResponse { error_code, ..Default::default() };
            }
        };
        let asked = |owner: &str| self.owners.as_ref().is_none_or(|o| o.iter().any(|(t, n)| t == USER && n == owner));
        // Kafka names who asked from version 3; before, the fields must stay empty.
        let named = self.header.api_version >= 3;
        let tokens = tokens
            .iter()
            .filter(|t| t.id >= KAFKA_TOKEN_IDS && asked(&t.owner))
            .map(|t| DescribedDelegationToken {
                principal_type: USER.into(),
                principal_name: t.owner.clone(),
                token_requester_principal_type: if named { USER.into() } else { String::new() },
                token_requester_principal_name: if named { t.created_by.clone() } else { String::new() },
                issue_timestamp: i64::try_from(t.created_at_ms).unwrap_or(i64::MAX),
                expiry_timestamp: i64::try_from(t.expires_at_ms).unwrap_or(i64::MAX),
                max_timestamp: i64::try_from(t.expires_at_ms).unwrap_or(i64::MAX),
                token_id: t.id.to_string(),
                ..Default::default()
            })
            .collect();
        DescribeDelegationTokenResponse { tokens, ..Default::default() }
    }
}

/// `DescribeDelegationToken`, versions 1 to 3.
pub(super) fn describe<R: Runtime, S: StateMachine>(
    at: Translating<'_, R, S>,
    r: DescribeDelegationTokenRequest,
) -> Plan {
    let native = Request::DescribeTokens(DescribeTokensRequest { owner: None });
    let refused = |error_code: i16, denied: Vec<Request>| {
        let response = DescribeDelegationTokenResponse { error_code, ..Default::default() };
        answered(&at.header, KafkaResponse::DescribeDelegationToken(response), denied)
    };
    if !at.view.node.tokens {
        return refused(AUTH_DISABLED, Vec::new());
    }
    if over_a_token(&at) {
        return refused(REQUEST_NOT_ALLOWED, vec![native]);
    }
    if at.view.access.check(at.principal, at.host, &native).is_err() {
        return refused(AUTHORIZATION_FAILED, vec![native]);
    }
    let owners = r.owners.map(|o| o.into_iter().map(|o| (o.principal_type, o.principal_name)).collect());
    let ctx = KafkaCtx::DescribeTokens(DescribeTokensCtx { header: at.header.clone(), owners });
    // Served by any node whose replica of the metadata group keeps up, as Kafka's brokers each answer it.
    let at_least = at.view.admin.metadata.map(|group| GroupIndex { group, index: 0 }).into_iter().collect();
    Plan { side: Vec::new(), then: Then::Read(Box::new((native, ctx)), at_least), denied: Vec::new() }
}

/// The Kafka token an HMAC names, as this node's replica of the metadata group holds it, and whether `at`'s
/// principal may change it: the token's id, its record, and the refusal otherwise. The HMAC is the token's text,
/// checked against the stored hash as a sign-in checks it.
fn presented<R: Runtime, S: StateMachine>(
    at: &Translating<'_, R, S>,
    hmac: &[u8],
    stand_in: fn(u64, &StoredToken) -> Request,
) -> Result<(u64, StoredToken), (i16, Vec<Request>)> {
    let token = std::str::from_utf8(hmac).ok().and_then(Token::parse).filter(|t| t.id >= KAFKA_TOKEN_IDS);
    let Some(token) = token else { return Err((NOT_FOUND, Vec::new())) };
    let state = at.view.admin.metadata.and_then(|g| at.groups.get(&g)).map(|r| r.metadata());
    let Some(stored) = state.and_then(|s| s.tokens.get(&token.id)) else { return Err((NOT_FOUND, Vec::new())) };
    if !token::matches(&stored.hash, &token) {
        return Err((NOT_FOUND, Vec::new()));
    }
    if stored.expires_at_ms <= at.view.unix_ms {
        return Err((EXPIRED, Vec::new()));
    }
    let mine = super::super::tokens::owns(at.principal, &stored.owner) || at.view.access.cluster_admin(at.principal);
    if !mine {
        return Err((OWNER_MISMATCH, vec![stand_in(token.id, stored)]));
    }
    Ok((token.id, stored.clone()))
}

/// The native request a refused renewal is audited as: a renewal only reads a token, so a `DescribeTokens`, of the
/// owner's tokens once the token is known.
fn describe_of(owner: &str) -> Request {
    Request::DescribeTokens(DescribeTokensRequest { owner: Some(owner.to_string()) })
}

/// What a renewal refused before its token is looked up is audited as: a `DescribeTokens` of no owner in
/// particular, since the HMAC is not judged then.
fn renew_stand_in(_hmac: &[u8]) -> Request {
    Request::DescribeTokens(DescribeTokensRequest { owner: None })
}

/// What an expiry refused before its token is looked up is audited as: the `RevokeToken` of the id the HMAC names
/// when it is a token's text (not checked against its hash, never the text itself), else a `DescribeTokens`, since
/// no token is named.
fn expire_stand_in(hmac: &[u8]) -> Request {
    match std::str::from_utf8(hmac).ok().and_then(Token::parse) {
        Some(t) => Request::RevokeToken(RevokeTokenRequest { id: t.id }),
        None => renew_stand_in(hmac),
    }
}

/// `RenewDelegationToken`, versions 1 and 2: lifetimes are fixed (ADR 0133), so it changes nothing and answers the
/// token's expiry.
pub(super) fn renew<R: Runtime, S: StateMachine>(at: Translating<'_, R, S>, r: RenewDelegationTokenRequest) -> Plan {
    let answer = |error_code: i16, expiry_timestamp_ms: i64, denied: Vec<Request>| {
        let response = RenewDelegationTokenResponse { error_code, expiry_timestamp_ms, ..Default::default() };
        answered(&at.header, KafkaResponse::RenewDelegationToken(response), denied)
    };
    if !at.view.node.tokens {
        return answer(AUTH_DISABLED, -1, Vec::new());
    }
    if over_a_token(&at) {
        return answer(REQUEST_NOT_ALLOWED, -1, vec![renew_stand_in(&r.hmac)]);
    }
    match presented(&at, &r.hmac, |_, stored| describe_of(&stored.owner)) {
        Ok((_, stored)) => answer(code::NONE, i64::try_from(stored.expires_at_ms).unwrap_or(i64::MAX), Vec::new()),
        Err((error_code, denied)) => answer(error_code, -1, denied),
    }
}

/// `ExpireDelegationToken`, versions 1 and 2: a negative period revokes the token through the native `RevokeToken`;
/// a period of 0 or more changes nothing and answers the token's expiry.
pub(super) fn expire<R: Runtime, S: StateMachine>(at: Translating<'_, R, S>, r: ExpireDelegationTokenRequest) -> Plan {
    let header = at.header.clone();
    let answer = |error_code: i16, expiry_timestamp_ms: i64, denied: Vec<Request>| {
        let response = ExpireDelegationTokenResponse { error_code, expiry_timestamp_ms, ..Default::default() };
        answered(&header, KafkaResponse::ExpireDelegationToken(response), denied)
    };
    if !at.view.node.tokens {
        return answer(AUTH_DISABLED, -1, Vec::new());
    }
    if over_a_token(&at) {
        return answer(REQUEST_NOT_ALLOWED, -1, vec![expire_stand_in(&r.hmac)]);
    }
    let (id, stored) = match presented(&at, &r.hmac, |id, _| Request::RevokeToken(RevokeTokenRequest { id })) {
        Ok(found) => found,
        Err((error_code, denied)) => return answer(error_code, -1, denied),
    };
    if r.expiry_time_period_ms >= 0 {
        return answer(code::NONE, i64::try_from(stored.expires_at_ms).unwrap_or(i64::MAX), Vec::new());
    }
    // Below 0.5 a node does not forward (ADR 0152): nothing is sent, nor while this node cannot tell (ADR 0164).
    if let Some((error_code, _)) = at.admin_too_early(String::new) {
        return answer(error_code, -1, Vec::new());
    }
    let now = i64::try_from(at.view.unix_ms).unwrap_or(i64::MAX);
    let reply = move |responses: &[Response]| {
        let error_code = match responses.first() {
            Some(Response::Admin(a)) => token_code(a.error),
            other => other.and_then(refusal).map_or(code::UNKNOWN_SERVER_ERROR, |(e, _)| token_code(e)),
        };
        let expiry_timestamp_ms = if error_code == code::NONE { now } else { -1 };
        let response = ExpireDelegationTokenResponse { error_code, expiry_timestamp_ms, ..Default::default() };
        Reply::Frame(frame::encode_response(&header, &KafkaResponse::ExpireDelegationToken(response)))
    };
    let native = Request::RevokeToken(RevokeTokenRequest { id });
    let writes = Writes { requests: vec![(native, None)], answer: Box::new(reply) };
    Plan { side: Vec::new(), then: Then::Writes(writes), denied: Vec::new() }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_lifetime_is_rounded_up_to_the_next_of_the_five() {
        let day = 24 * 60 * 60 * 1000;
        let of = |ms: i64| lifetime(ms).map(Lifetime::code);
        assert_eq!(of(-1), Some(1), "-1 is the default: 7 days");
        assert_eq!(of(0), Some(1));
        assert_eq!(of(i64::MIN), Some(1));
        assert_eq!(of(1), Some(1));
        assert_eq!(of(7 * day), Some(1));
        assert_eq!(of(7 * day + 1), Some(2));
        assert_eq!(of(40 * day), Some(3), "40 days asks 90");
        assert_eq!(of(180 * day), Some(4));
        assert_eq!(of(365 * day), Some(5));
        assert_eq!(of(365 * day + 1), None, "over a year is refused");
        assert_eq!(of(i64::MAX), None);
    }

    #[test]
    fn the_password_is_the_text_in_padded_base64() {
        let t = Token::new(KAFKA_TOKEN_IDS | 1, [9; 32]);
        let p = password(&t);
        assert_eq!(STANDARD.decode(&p).unwrap(), t.text().as_bytes());
        assert!(p.ends_with('='), "Java's encoder pads: {p}");
    }
}
