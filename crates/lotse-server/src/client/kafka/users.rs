//! Kafka's user SCRAM credential requests (ADR 0157): `DescribeUserScramCredentials` and
//! `AlterUserScramCredentials`, checked as Kafka checks them and run as the native `DescribeUsers` and `AlterUser`.
//!
//! Kafka asks `DESCRIBE` on the Cluster resource for a describe and `ALTER` on it for an alter. Users are the
//! whole cluster's, so here each is what the native request asks, by role and never by an ACL (ADR 0156): a describe
//! a cluster admin or auditor, an alter a cluster admin. Without it the whole request is refused with
//! `CLUSTER_AUTHORIZATION_FAILED`, audited in the listener's tenant.
//!
//! An alter is checked user by user as KIP-554 describes it: one user and one mechanism twice in the request, or a
//! user both deleted and upserted, is `DUPLICATE_RESOURCE`; an empty name, iterations outside 4,096 to 16,384
//! (Kafka's bounds, narrower than [`lotse_auth::scram::MAX_ITERATIONS`]) or an empty salt
//! `UNACCEPTABLE_CREDENTIAL`; a mechanism other than SCRAM-SHA-256 and SCRAM-SHA-512 `UNSUPPORTED_SASL_MECHANISM`.
//! The node derives the stored key and the server key from the salted password the client sent
//! ([`ScramCredential::from_salted`]); neither password reaches the node. While cluster version 0.4 is in force
//! the rest are answered `UNSUPPORTED_VERSION` and nothing is sent; else each user's change goes to the metadata
//! leader as one native `AlterUser` of the mechanisms it names (tag 1), from any node (ADR 0152): one mechanism's
//! change keeps the other's credential as it is when it applies, both mechanisms are set or deleted together. The
//! answer says what the change did once it applied: one that did nothing is `UNACCEPTABLE_CREDENTIAL`. SCRAM-SHA-256's is held only beside SCRAM-SHA-512's:
//! setting it for a user without SCRAM-SHA-512's, or deleting SCRAM-SHA-512's while it stays, is
//! `UNACCEPTABLE_CREDENTIAL`; deleting a credential the user does not have `RESOURCE_NOT_FOUND`; deleting the last
//! one removes the user.
//!
//! A describe needs no new format: this node's replica of the metadata group serves it, each user with the
//! mechanisms it has and their iterations, never a salt or a key.

use std::collections::BTreeMap;

use lotse_auth::scram::{MIN_ITERATIONS, ScramCredential, ScramHash};
use lotse_kafka::frame::{self, KafkaResponse, RequestHeader};
use lotse_kafka::messages::alter_user_scram_credentials_response::AlterUserScramCredentialsResult;
use lotse_kafka::messages::describe_user_scram_credentials_response::{
    CredentialInfo, DescribeUserScramCredentialsResult,
};
use lotse_kafka::messages::{
    AlterUserScramCredentialsRequest, AlterUserScramCredentialsResponse, DescribeUserScramCredentialsRequest,
    DescribeUserScramCredentialsResponse,
};
use lotse_kafka::wire;
use lotse_proto::{AlterUserRequest, DescribeUsersRequest, ErrorCode, GroupIndex, Request, Response};
use lotse_rt::Runtime;

use super::topics::Writes;
use super::{KafkaCtx, Plan, Reply, Then, Translating, code, kafka_error, refusal};
use crate::client::groups::writes_kafka;
use crate::metadata::{scram_code, scram_hash};
use crate::replica::StateMachine;

/// The most iterations Kafka takes for a SCRAM credential (`ScramMechanism`'s `maxIterations`, 16,384), the most
/// SASL PLAIN trusts, so a credential set through Kafka works for PLAIN too.
const KAFKA_MAX_ITERATIONS: i32 = lotse_auth::plain::MAX_ITERATIONS as i32;

/// A user's code and message in an answer.
type Outcome = (i16, Option<String>);

/// Kafka's code for a native refusal of a user request: one made before anything was written (`NOT_LEADER`, also
/// from a forward that was not sent) is `LEADER_NOT_AVAILABLE`, which clients retry; one whose fate is unknown
/// `REQUEST_TIMED_OUT`; nothing to delete `RESOURCE_NOT_FOUND`; a credential that cannot be held as asked
/// `UNACCEPTABLE_CREDENTIAL`; the rest as [`kafka_error`] says, a refusal of access as the Cluster's.
fn user_code(native: ErrorCode) -> i16 {
    match native {
        ErrorCode::NOT_LEADER | ErrorCode::COORDINATOR_NOT_AVAILABLE => code::LEADER_NOT_AVAILABLE,
        ErrorCode::REQUEST_TIMED_OUT => code::REQUEST_TIMED_OUT,
        ErrorCode::UNKNOWN_RESOURCE => code::RESOURCE_NOT_FOUND,
        ErrorCode::INVALID_REQUEST => code::UNACCEPTABLE_CREDENTIAL,
        other => kafka_error(other, code::CLUSTER_AUTHORIZATION_FAILED),
    }
}

/// The native answer as Kafka's code and message.
fn outcome(response: &Response) -> Outcome {
    let (error, why) = match response {
        Response::Admin(a) => (a.error, a.error_msg.clone()),
        Response::DescribeUsers(d) => (d.error, None),
        other => match refusal(other) {
            Some(r) => r,
            None => return (code::UNKNOWN_SERVER_ERROR, None),
        },
    };
    if error == ErrorCode::NONE { (code::NONE, None) } else { (user_code(error), why.map(wire::fit)) }
}

fn answered(header: &RequestHeader, response: KafkaResponse, denied: Vec<Request>) -> Plan {
    let reply = Reply::Frame(frame::encode_response(header, &response));
    Plan { side: Vec::new(), then: Then::Answer(reply), denied }
}

/// What a `DescribeUserScramCredentials` answer needs.
pub(crate) struct DescribeUsersCtx {
    header: RequestHeader,
    /// The users asked for, as named; `None` for every user.
    asked: Option<Vec<String>>,
}

impl DescribeUsersCtx {
    pub(crate) fn header(&self) -> &RequestHeader {
        &self.header
    }

    /// Kafka's answer, as its `ScramImage.describe` makes it: each user asked for once with its mechanisms and
    /// their iterations, one asked for twice `DUPLICATE_RESOURCE`, one without a credential `RESOURCE_NOT_FOUND`.
    pub(crate) fn answer(self, response: &Response) -> DescribeUserScramCredentialsResponse {
        let users = match response {
            Response::DescribeUsers(d) if d.error == ErrorCode::NONE => &d.users,
            other => {
                let (error_code, error_message) = outcome(other);
                return DescribeUserScramCredentialsResponse { error_code, error_message, ..Default::default() };
            }
        };
        let mut held: BTreeMap<&str, Vec<CredentialInfo>> = BTreeMap::new();
        for u in users {
            // Only the mechanism and its iterations: the native answer has nothing more, and nor has this one.
            let Some(hash) = ScramHash::from_mechanism(&u.mechanism) else { continue };
            held.entry(&u.name).or_default().push(CredentialInfo {
                mechanism: scram_code(hash) as i8,
                iterations: i32::try_from(u.iterations).unwrap_or(i32::MAX),
                ..Default::default()
            });
        }
        for infos in held.values_mut() {
            infos.sort_by_key(|i| i.mechanism);
        }
        let found = |user: &str, infos: Vec<CredentialInfo>| DescribeUserScramCredentialsResult {
            user: user.to_string(),
            credential_infos: infos,
            ..Default::default()
        };
        let results = match self.asked {
            None => held.into_iter().map(|(user, infos)| found(user, infos)).collect(),
            Some(asked) => {
                // Each name once, in the order first asked, with how often.
                let mut names: Vec<(String, usize)> = Vec::new();
                for name in asked {
                    match names.iter_mut().find(|(n, _)| *n == name) {
                        Some((_, times)) => *times += 1,
                        None => names.push((name, 1)),
                    }
                }
                names
                    .into_iter()
                    .map(|(user, times)| {
                        let refused = |error_code, why: String| DescribeUserScramCredentialsResult {
                            user: user.clone(),
                            error_code,
                            error_message: Some(wire::fit(why)),
                            ..Default::default()
                        };
                        if times > 1 {
                            let why = format!("cannot describe the SCRAM credentials of {user} twice in one request");
                            return refused(code::DUPLICATE_RESOURCE, why);
                        }
                        match held.remove(user.as_str()) {
                            Some(infos) => found(&user, infos),
                            None => refused(code::RESOURCE_NOT_FOUND, format!("{user} has no SCRAM credential")),
                        }
                    })
                    .collect()
            }
        };
        DescribeUserScramCredentialsResponse { results, ..Default::default() }
    }
}

/// `DescribeUserScramCredentials`, version 0.
pub(super) fn describe<R: Runtime, S: StateMachine>(
    at: Translating<'_, R, S>,
    r: DescribeUserScramCredentialsRequest,
) -> Plan {
    let native = Request::DescribeUsers(DescribeUsersRequest { each_mechanism: true });
    // Null and empty both ask for every user.
    let asked: Option<Vec<String>> = r.users.filter(|u| !u.is_empty()).map(|u| u.into_iter().map(|n| n.name).collect());
    if let Err(why) = at.view.access.check(at.principal, at.host, &native) {
        let why = wire::fit(why);
        let results = asked
            .unwrap_or_default()
            .into_iter()
            .map(|user| DescribeUserScramCredentialsResult {
                user,
                error_code: code::CLUSTER_AUTHORIZATION_FAILED,
                error_message: Some(why.clone()),
                ..Default::default()
            })
            .collect();
        let response = DescribeUserScramCredentialsResponse {
            error_code: code::CLUSTER_AUTHORIZATION_FAILED,
            error_message: Some(why),
            results,
            ..Default::default()
        };
        return answered(&at.header, KafkaResponse::DescribeUserScramCredentials(response), vec![native]);
    }
    let ctx = KafkaCtx::DescribeUserScram(DescribeUsersCtx { header: at.header.clone(), asked });
    // Served by any node whose replica of the metadata group keeps up, as Kafka's brokers each answer it.
    let at_least = at.view.admin.metadata.map(|group| GroupIndex { group, index: 0 }).into_iter().collect();
    Plan { side: Vec::new(), then: Then::Read(Box::new((native, ctx)), at_least), denied: Vec::new() }
}

/// What one part of an alter asks for a user, once checked.
enum Alteration {
    Delete(ScramHash),
    Upsert(ScramHash, ScramCredential),
}

impl Alteration {
    fn hash(&self) -> ScramHash {
        match self {
            Alteration::Delete(hash) | Alteration::Upsert(hash, _) => *hash,
        }
    }
}

/// The mechanism of Kafka's number `mechanism` for `user`, as Kafka's `validateScramUsernameAndMechanism` checks
/// them.
fn mechanism(user: &str, mechanism: i8) -> Result<ScramHash, Outcome> {
    if user.is_empty() {
        return Err((code::UNACCEPTABLE_CREDENTIAL, Some("the user name is empty".into())));
    }
    u8::try_from(mechanism)
        .ok()
        .and_then(scram_hash)
        .ok_or_else(|| (code::UNSUPPORTED_SASL_MECHANISM, Some(format!("unknown SCRAM mechanism {mechanism}"))))
}

/// The credential an upsertion sets, checked as Kafka checks it, and its salt not empty.
fn credential(
    hash: ScramHash,
    iterations: i32,
    salt: &[u8],
    salted_password: &[u8],
) -> Result<ScramCredential, Outcome> {
    let unacceptable = |why: String| Err((code::UNACCEPTABLE_CREDENTIAL, Some(why)));
    if iterations < MIN_ITERATIONS as i32 {
        return unacceptable(format!("too few iterations: {iterations}, at least {MIN_ITERATIONS}"));
    }
    if iterations > KAFKA_MAX_ITERATIONS {
        return unacceptable(format!("too many iterations: {iterations}, at most {KAFKA_MAX_ITERATIONS}"));
    }
    if salt.is_empty() {
        return unacceptable("the salt is empty".into());
    }
    Ok(ScramCredential::from_salted(hash, salted_password, salt, iterations as u32))
}

/// The native request that carries out a user's `parts`, all deletions or all upsertions of one or both mechanisms:
/// those mechanisms only (tag 1, Kafka's numbers added: 1, 2, or 3 for both).
fn native_alter(user: String, parts: Vec<Alteration>) -> Request {
    let data = |c: ScramCredential| lotse_proto::ScramCredentialData {
        iterations: c.iterations,
        salt: c.salt.into(),
        stored_key: c.stored_key.into(),
        server_key: c.server_key.into(),
    };
    let (mut mechanisms, mut credential, mut credential_256) = (0, None, None);
    for part in parts {
        mechanisms |= scram_code(part.hash());
        match part {
            Alteration::Upsert(ScramHash::Sha512, c) => credential = Some(data(c)),
            Alteration::Upsert(ScramHash::Sha256, c) => credential_256 = Some(Box::new(data(c))),
            Alteration::Delete(_) => {}
        }
    }
    Request::AlterUser(AlterUserRequest { user, credential, credential_256, mechanisms: Some(mechanisms) })
}

/// `AlterUserScramCredentials`, version 0.
pub(super) fn alter<R: Runtime, S: StateMachine>(
    at: Translating<'_, R, S>,
    r: AlterUserScramCredentialsRequest,
) -> Plan {
    let header = at.header.clone();
    let result = |user: String, (error_code, error_message): Outcome| AlterUserScramCredentialsResult {
        user,
        error_code,
        error_message,
        ..Default::default()
    };
    // A refusal names each user once, sorted, as Kafka's `getErrorResponse`; its audit record carries no secret.
    let named = || -> Vec<String> {
        let mut names: Vec<String> = r.deletions.iter().map(|d| d.name.clone()).collect();
        names.extend(r.upsertions.iter().map(|u| u.name.clone()));
        names.sort();
        names.dedup();
        names
    };
    let probe = |user: String| {
        Request::AlterUser(AlterUserRequest { user, credential: None, credential_256: None, mechanisms: None })
    };
    if let Err(why) = at.view.access.check(at.principal, at.host, &probe(String::new())) {
        let why = wire::fit(why);
        let users = named();
        let results =
            users.iter().map(|u| result(u.clone(), (code::CLUSTER_AUTHORIZATION_FAILED, Some(why.clone())))).collect();
        let response = AlterUserScramCredentialsResponse { results, ..Default::default() };
        let denied = users.into_iter().map(probe).collect();
        return answered(&header, KafkaResponse::AlterUserScramCredentials(response), denied);
    }

    // Deletions, then upsertions. A duplicate is one user and one mechanism twice, or a user both deleted and
    // upserted (KIP-554); a user refused for any part is refused as a whole and keeps its first refusal.
    let duplicate = || {
        let why = "a user's credential of one mechanism is altered once in a request, and a user is either deleted \
                   or upserted";
        (code::DUPLICATE_RESOURCE, Some(why.to_string()))
    };
    let mut valid: BTreeMap<String, Vec<Alteration>> = BTreeMap::new();
    type Refused = BTreeMap<String, Outcome>;
    let mut refused: Refused = BTreeMap::new();
    fn refuse(valid: &mut BTreeMap<String, Vec<Alteration>>, refused: &mut Refused, user: &str, why: Outcome) {
        valid.remove(user);
        refused.insert(user.to_string(), why);
    }
    for d in &r.deletions {
        if refused.contains_key(&d.name) {
            continue;
        }
        match mechanism(&d.name, d.mechanism) {
            Err(why) => refuse(&mut valid, &mut refused, &d.name, why),
            Ok(hash) if valid.get(&d.name).is_some_and(|parts| parts.iter().any(|p| p.hash() == hash)) => {
                refuse(&mut valid, &mut refused, &d.name, duplicate())
            }
            Ok(hash) => valid.entry(d.name.clone()).or_default().push(Alteration::Delete(hash)),
        }
    }
    for u in &r.upsertions {
        if refused.contains_key(&u.name) {
            continue;
        }
        let checked = mechanism(&u.name, u.mechanism)
            .and_then(|hash| Ok((hash, credential(hash, u.iterations, &u.salt, &u.salted_password)?)));
        match checked {
            Err(why) => refuse(&mut valid, &mut refused, &u.name, why),
            Ok((hash, _))
                if valid.get(&u.name).is_some_and(|parts| {
                    parts.iter().any(|p| p.hash() == hash || matches!(p, Alteration::Delete(_)))
                }) =>
            {
                refuse(&mut valid, &mut refused, &u.name, duplicate())
            }
            Ok((hash, c)) => valid.entry(u.name.clone()).or_default().push(Alteration::Upsert(hash, c)),
        }
    }

    if !writes_kafka(at.view, at.groups) {
        // A new format (ADR 0127): nothing is sent while 0.4 is in force.
        let why = format!(
            "SCRAM credentials are altered from cluster version {}; raise it with `lotse upgrade finalize`",
            crate::version::display(crate::version::KAFKA_SINCE)
        );
        for user in valid.into_keys() {
            refused.insert(user, (code::UNSUPPORTED_VERSION, Some(why.clone())));
        }
        let results = refused.into_iter().map(|(u, o)| result(u, o)).collect();
        let response = AlterUserScramCredentialsResponse { results, ..Default::default() };
        return answered(&header, KafkaResponse::AlterUserScramCredentials(response), Vec::new());
    }
    let users: Vec<String> = valid.keys().cloned().collect();
    let requests = valid.into_iter().map(|(user, a)| (native_alter(user, a), None)).collect::<Vec<_>>();
    let answer = move |responses: &[Response]| {
        let mut results: BTreeMap<String, Outcome> = refused;
        for (user, response) in users.into_iter().zip(responses) {
            results.insert(user, outcome(response));
        }
        let results = results.into_iter().map(|(u, o)| result(u, o)).collect();
        let response = AlterUserScramCredentialsResponse { results, ..Default::default() };
        Reply::Frame(frame::encode_response(&header, &KafkaResponse::AlterUserScramCredentials(response)))
    };
    if requests.is_empty() {
        let reply = answer(&[]);
        return Plan { side: Vec::new(), then: Then::Answer(reply), denied: Vec::new() };
    }
    Plan { side: Vec::new(), then: Then::Writes(Writes { requests, answer: Box::new(answer) }), denied: Vec::new() }
}
