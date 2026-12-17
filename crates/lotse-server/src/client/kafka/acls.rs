//! Kafka's ACL requests (ADR 0156): `CreateAcls`, `DescribeAcls` and `DeleteAcls`, checked as Kafka's `KafkaApis`
//! checks them and run as the native requests of the same names (keys 79 to 81) for the listener's tenant.
//!
//! Kafka asks `ALTER` on the Cluster resource for a create or a delete and `DESCRIBE` on it for a describe. Here each
//! means a cluster admin or an admin of the whole listener tenant, by role and never by an ACL
//! ([`Access::manages_acls`](crate::access::Access::manages_acls)), so no ACL makes an admin. Without it the whole
//! request is refused with `CLUSTER_AUTHORIZATION_FAILED`, every creation or filter of it, audited in the listener's
//! tenant. Then, as Kafka answers each creation and filter on its own: one that no ACL can hold, or no filter can be,
//! is answered `INVALID_REQUEST` with why; while cluster version 0.4 is in force, which has no format for ACLs, the
//! rest are answered `UNSUPPORTED_VERSION` (`LEADER_NOT_AVAILABLE`, which clients retry, while this node's metadata
//! view may be behind, ADR 0164) and nothing is sent; else they go to the metadata leader as one native
//! write, from any node (ADR 0152), and each is answered with its outcome.
//!
//! A describe needs no new format: this node's replica of the metadata group serves it, as each of Kafka's brokers
//! answers it, and a filter no ACL can match is refused as a whole with `INVALID_REQUEST`.

use std::collections::BTreeMap;

use lotse_kafka::frame::{self, KafkaResponse, RequestHeader};
use lotse_kafka::messages::create_acls_request::AclCreation;
use lotse_kafka::messages::create_acls_response::AclCreationResult;
use lotse_kafka::messages::delete_acls_request::DeleteAclsFilter;
use lotse_kafka::messages::delete_acls_response::{DeleteAclsFilterResult, DeleteAclsMatchingAcl};
use lotse_kafka::messages::describe_acls_response::{AclDescription, DescribeAclsResource};
use lotse_kafka::messages::{
    CreateAclsRequest, CreateAclsResponse, DeleteAclsRequest, DeleteAclsResponse, DescribeAclsRequest,
    DescribeAclsResponse,
};
use lotse_kafka::wire;
use lotse_proto::{AclBinding, AclFilter, ErrorCode, GroupIndex, Request, Response};
use lotse_rt::Runtime;

use super::topics::Writes;
use super::{KafkaCtx, Plan, Reply, Then, Translating, code, kafka_error, refusal};
use crate::client::acls::{entry, filter};
use crate::replica::StateMachine;

/// A creation's or a filter's answer when it is not sent: Kafka's code and why.
type Decided = Option<(i16, Option<String>)>;

/// Kafka's code for a native refusal of an ACL request: one made before anything was written (`NOT_LEADER`, also from
/// a forward that was not sent) is `LEADER_NOT_AVAILABLE`, which clients retry; one whose fate is unknown
/// `REQUEST_TIMED_OUT`; a tenant deleted meanwhile `INVALID_REQUEST`, as Kafka has no tenants; the rest as
/// [`kafka_error`] says, a refusal of access as the Cluster's.
fn acl_code(native: ErrorCode) -> i16 {
    match native {
        ErrorCode::NOT_LEADER | ErrorCode::COORDINATOR_NOT_AVAILABLE => code::LEADER_NOT_AVAILABLE,
        ErrorCode::REQUEST_TIMED_OUT => code::REQUEST_TIMED_OUT,
        ErrorCode::UNKNOWN_RESOURCE => code::INVALID_REQUEST,
        other => kafka_error(other, code::CLUSTER_AUTHORIZATION_FAILED),
    }
}

/// The native answer to an ACL write as Kafka's code and message: `None` for success.
fn outcome(response: &Response) -> Decided {
    let (error, why) = match response {
        Response::Admin(a) => (a.error, a.error_msg.clone()),
        Response::DeleteAcls(d) => (d.error, d.error_msg.clone()),
        Response::DescribeAcls(d) => (d.error, d.error_msg.clone()),
        other => match refusal(other) {
            Some(r) => r,
            None => return Some((code::UNKNOWN_SERVER_ERROR, None)),
        },
    };
    (error != ErrorCode::NONE).then(|| (acl_code(error), why.map(wire::fit)))
}

/// A Kafka code as the native requests carry it: Kafka's numbers, a negative one as Kafka's `UNKNOWN` (0), which no
/// ACL and no filter has.
fn native_code(code: i8) -> u8 {
    u8::try_from(code).unwrap_or(0)
}

/// The entry a creation names, its fields as they came.
fn binding(c: &AclCreation) -> AclBinding {
    AclBinding {
        resource_type: native_code(c.resource_type),
        resource_name: c.resource_name.clone(),
        pattern: native_code(c.resource_pattern_type),
        principal: c.principal.clone(),
        host: c.host.clone(),
        operation: native_code(c.operation),
        permission: native_code(c.permission_type),
    }
}

/// The native filter of Kafka's filter fields, in `DescribeAcls`' and `DeleteAcls`' order.
fn native_filter(
    resource_type: i8,
    resource_name: &Option<String>,
    pattern: i8,
    principal: &Option<String>,
    host: &Option<String>,
    operation: i8,
    permission: i8,
) -> AclFilter {
    AclFilter {
        resource_type: native_code(resource_type),
        resource_name: resource_name.clone(),
        pattern: native_code(pattern),
        principal: principal.clone(),
        host: host.clone(),
        operation: native_code(operation),
        permission: native_code(permission),
    }
}

fn delete_filter(f: &DeleteAclsFilter) -> AclFilter {
    native_filter(
        f.resource_type_filter,
        &f.resource_name_filter,
        f.pattern_type_filter,
        &f.principal_filter,
        &f.host_filter,
        f.operation,
        f.permission_type,
    )
}

fn answered(header: &RequestHeader, response: KafkaResponse, denied: Vec<Request>) -> Plan {
    let reply = Reply::Frame(frame::encode_response(header, &response));
    Plan { side: Vec::new(), then: Then::Answer(reply), denied }
}

/// One native write for the metadata leader, and Kafka's answer from its native answer.
fn write(request: Request, answer: super::topics::Answer) -> Plan {
    Plan {
        side: Vec::new(),
        then: Then::Writes(Writes { requests: vec![(request, None)], answer }),
        denied: Vec::new(),
    }
}

/// Whether the principal may manage the listener tenant's ACLs; why not if it may not.
fn manages<R: Runtime, S: StateMachine>(at: &Translating<'_, R, S>) -> Result<(), String> {
    at.view.access.manages_acls(at.principal, &at.listener.tenant)
}

/// `CreateAcls`, versions 1 to 3.
pub(super) fn create_acls<R: Runtime, S: StateMachine>(at: Translating<'_, R, S>, r: CreateAclsRequest) -> Plan {
    let tenant = at.listener.tenant.clone();
    let header = at.header.clone();
    let bindings: Vec<AclBinding> = r.creations.iter().map(binding).collect();
    let result = |(error_code, error_message): (i16, Option<String>)| AclCreationResult {
        error_code,
        error_message,
        ..Default::default()
    };
    if let Err(why) = manages(&at) {
        let results = vec![result((code::CLUSTER_AUTHORIZATION_FAILED, Some(why))); bindings.len()];
        let refused = Request::CreateAcls(lotse_proto::CreateAclsRequest { tenant, acls: bindings });
        let response = CreateAclsResponse { results, ..Default::default() };
        return answered(&header, KafkaResponse::CreateAcls(response), vec![refused]);
    }
    let too_early = at.admin_too_early(too_early);
    let mut sent = Vec::new();
    let decided: Vec<Decided> = bindings
        .into_iter()
        .map(|b| match entry(&b) {
            Err(why) => Some((code::INVALID_REQUEST, Some(wire::fit(why)))),
            Ok(_) if too_early.is_some() => too_early.clone(),
            Ok(_) => {
                sent.push(b);
                None
            }
        })
        .collect();
    let answer = move |native: Decided| {
        let results = decided.into_iter().map(|d| result(d.or_else(|| native.clone()).unwrap_or((code::NONE, None))));
        let response = CreateAclsResponse { results: results.collect(), ..Default::default() };
        Reply::Frame(frame::encode_response(&header, &KafkaResponse::CreateAcls(response)))
    };
    if sent.is_empty() {
        let reply = answer(None);
        return Plan { side: Vec::new(), then: Then::Answer(reply), denied: Vec::new() };
    }
    let request = Request::CreateAcls(lotse_proto::CreateAclsRequest { tenant, acls: sent });
    write(request, Box::new(move |responses: &[Response]| answer(responses.first().and_then(outcome))))
}

/// Why an ACL write waits for cluster version 0.5, as the native refusal says it.
fn too_early() -> String {
    crate::client::acls::too_early().1
}

/// What a `DescribeAcls` answer needs.
pub(crate) struct DescribeAclsCtx {
    header: RequestHeader,
}

impl DescribeAclsCtx {
    pub(crate) fn header(&self) -> &RequestHeader {
        &self.header
    }

    /// Kafka's answer: the entries under their resource patterns, or the refusal.
    pub(crate) fn answer(self, response: &Response) -> DescribeAclsResponse {
        let acls = match response {
            Response::DescribeAcls(d) if d.error == ErrorCode::NONE => &d.acls,
            other => {
                let (error_code, error_message) = outcome(other).unwrap_or((code::UNKNOWN_SERVER_ERROR, None));
                return DescribeAclsResponse { error_code, error_message, ..Default::default() };
            }
        };
        let mut patterns: BTreeMap<(u8, &str, u8), Vec<AclDescription>> = BTreeMap::new();
        for a in acls {
            patterns.entry((a.resource_type, &a.resource_name, a.pattern)).or_default().push(AclDescription {
                principal: a.principal.clone(),
                host: a.host.clone(),
                operation: a.operation as i8,
                permission_type: a.permission as i8,
                ..Default::default()
            });
        }
        let resources = patterns
            .into_iter()
            .map(|((resource_type, name, pattern_type), acls)| DescribeAclsResource {
                resource_type: resource_type as i8,
                resource_name: name.to_string(),
                pattern_type: pattern_type as i8,
                acls,
                ..Default::default()
            })
            .collect();
        DescribeAclsResponse { error_message: None, resources, ..Default::default() }
    }
}

/// `DescribeAcls`, versions 1 to 3.
pub(super) fn describe_acls<R: Runtime, S: StateMachine>(at: Translating<'_, R, S>, r: DescribeAclsRequest) -> Plan {
    let tenant = at.listener.tenant.clone();
    let f = native_filter(
        r.resource_type_filter,
        &r.resource_name_filter,
        r.pattern_type_filter,
        &r.principal_filter,
        &r.host_filter,
        r.operation,
        r.permission_type,
    );
    let native = Request::DescribeAcls(lotse_proto::DescribeAclsRequest { tenant, filter: f });
    if let Err(why) = manages(&at) {
        let response = DescribeAclsResponse {
            error_code: code::CLUSTER_AUTHORIZATION_FAILED,
            error_message: Some(why),
            ..Default::default()
        };
        return answered(&at.header, KafkaResponse::DescribeAcls(response), vec![native]);
    }
    let ctx = KafkaCtx::DescribeAcls(DescribeAclsCtx { header: at.header.clone() });
    // Served by any node whose replica of the metadata group keeps up, as Kafka's brokers each answer it.
    let at_least = at.view.admin.metadata.map(|group| GroupIndex { group, index: 0 }).into_iter().collect();
    Plan { side: Vec::new(), then: Then::Read(Box::new((native, ctx)), at_least), denied: Vec::new() }
}

/// `DeleteAcls`, versions 1 to 3.
pub(super) fn delete_acls<R: Runtime, S: StateMachine>(at: Translating<'_, R, S>, r: DeleteAclsRequest) -> Plan {
    let tenant = at.listener.tenant.clone();
    let header = at.header.clone();
    let filters: Vec<AclFilter> = r.filters.iter().map(delete_filter).collect();
    let refused = |(error_code, error_message): (i16, Option<String>)| DeleteAclsFilterResult {
        error_code,
        error_message,
        ..Default::default()
    };
    if let Err(why) = manages(&at) {
        let filter_results = vec![refused((code::CLUSTER_AUTHORIZATION_FAILED, Some(why))); filters.len()];
        let denied = Request::DeleteAcls(lotse_proto::DeleteAclsRequest { tenant, filters });
        let response = DeleteAclsResponse { filter_results, ..Default::default() };
        return answered(&header, KafkaResponse::DeleteAcls(response), vec![denied]);
    }
    let too_early = at.admin_too_early(too_early);
    let mut sent = Vec::new();
    let decided: Vec<Decided> = filters
        .into_iter()
        .map(|f| match filter(&f) {
            Err(why) => Some((code::INVALID_REQUEST, Some(wire::fit(why)))),
            Ok(_) if too_early.is_some() => too_early.clone(),
            Ok(_) => {
                sent.push(f);
                None
            }
        })
        .collect();
    let answer = move |native: Option<&Response>| {
        // Per filter sent, in order: what it removed, or the refusal of them all.
        let (failed, mut removed): (Decided, std::vec::IntoIter<Vec<AclBinding>>) = match native {
            Some(Response::DeleteAcls(d)) if d.error == ErrorCode::NONE => (None, d.results.clone().into_iter()),
            Some(other) => (outcome(other).or(Some((code::UNKNOWN_SERVER_ERROR, None))), Vec::new().into_iter()),
            None => (None, Vec::new().into_iter()),
        };
        let filter_results = decided
            .into_iter()
            .map(|d| match d.or_else(|| failed.clone()) {
                Some(refusal) => refused(refusal),
                None => DeleteAclsFilterResult {
                    error_code: code::NONE,
                    error_message: None,
                    matching_acls: removed.next().unwrap_or_default().iter().map(matching).collect(),
                    ..Default::default()
                },
            })
            .collect();
        let response = DeleteAclsResponse { filter_results, ..Default::default() };
        Reply::Frame(frame::encode_response(&header, &KafkaResponse::DeleteAcls(response)))
    };
    if sent.is_empty() {
        let reply = answer(None);
        return Plan { side: Vec::new(), then: Then::Answer(reply), denied: Vec::new() };
    }
    let request = Request::DeleteAcls(lotse_proto::DeleteAclsRequest { tenant, filters: sent });
    write(request, Box::new(move |responses: &[Response]| answer(responses.first())))
}

/// An entry a delete removed, as Kafka names it.
fn matching(a: &AclBinding) -> DeleteAclsMatchingAcl {
    DeleteAclsMatchingAcl {
        error_code: code::NONE,
        error_message: None,
        resource_type: a.resource_type as i8,
        resource_name: a.resource_name.clone(),
        pattern_type: a.pattern as i8,
        principal: a.principal.clone(),
        host: a.host.clone(),
        operation: a.operation as i8,
        permission_type: a.permission as i8,
        ..Default::default()
    }
}
