//! Kafka's group requests in the main loop (ADR 0154): `FindCoordinator` here, and the classic group protocol's
//! requests checked here and served by the coordinator ([`super::classic`]).
//!
//! Lotse has one coordinator for groups and transactional ids: the leader of the coordinator group. A Kafka
//! client asks any node, and every answer names that leader at the address the listener advertises for it, so a
//! client finds the node that answers its group requests whatever node it first reached.

use std::collections::BTreeMap;

use lotse_kafka::frame::{KafkaResponse, RequestHeader};
use lotse_kafka::messages::FindCoordinatorRequest;
use lotse_kafka::messages::FindCoordinatorResponse;
use lotse_kafka::messages::find_coordinator_response::Coordinator;
use lotse_proto::Request;
use lotse_raft::NodeId;

use super::classic::{ClassicCall, ClassicRequest, refusal};
use super::{KafkaListener, Plan, Reply, Then, Translating, advertised_at, code, node_id};
use crate::client::ClusterView;
use crate::leaders::Leaders;
use crate::replica::{Replica, StateMachine};
use crate::wire::GroupId;

/// Kafka's key types of `FindCoordinator`.
const GROUP: i8 = 0;
const TRANSACTION: i8 = 1;

/// The longest group or transactional id Kafka takes: a string's length is an `int16`.
const MAX_ID_BYTES: usize = 32_767;

/// Whether `id` can name a group or a transactional id: not empty, no NUL (the coordinator's keys use it to
/// separate tenant and id, ADR 0062) and at most 32,767 bytes.
pub(super) fn id_ok(id: &str) -> bool {
    !id.is_empty() && id.len() <= MAX_ID_BYTES && !id.contains('\0')
}

/// The coordinator of every group and transactional id: the leader of the coordinator group as this node knows
/// it, at the address `listener` advertises for it, as `(node id, host, port)`; or Kafka's error number when
/// there is none to name (`COORDINATOR_NOT_AVAILABLE`).
///
/// A node that hosts the group names the leader its replica knows; any other the leader as the leaders
/// reported it (ADR 0151). The answer is a hint for the client: a node that is no longer the coordinator
/// answers `NOT_COORDINATOR` to a group request and the client asks again.
pub(super) fn kafka_coordinator<R: lotse_rt::Runtime, S: StateMachine>(
    view: &ClusterView<'_>,
    groups: &BTreeMap<GroupId, Replica<R, S>>,
    leaders: &Leaders,
    listener: &KafkaListener,
) -> Result<(i32, String, i32), i16> {
    let g = view.coordinator.ok_or(code::COORDINATOR_NOT_AVAILABLE)?;
    let leader: NodeId = groups
        .get(&g)
        .and_then(|r| r.raft_ref().leader())
        .or_else(|| leaders.leader(g, view.now).map(|(node, _)| node))
        .ok_or(code::COORDINATOR_NOT_AVAILABLE)?;
    let (host, _) =
        view.client_addrs.get(&leader).and_then(|a| a.rsplit_once(':')).ok_or(code::COORDINATOR_NOT_AVAILABLE)?;
    let (host, port) = advertised_at(listener, leader, host).ok_or(code::COORDINATOR_NOT_AVAILABLE)?;
    Ok((node_id(leader), host, port))
}

/// What one key of a `FindCoordinator` comes to: the coordinator, or Kafka's error and what to tell a person.
type Found = Result<(i32, String, i32), (i16, String)>;

/// `FindCoordinator`: from version 4 each of its keys is answered, before that the one.
pub(super) fn find_coordinator<R: lotse_rt::Runtime, S: StateMachine>(
    at: Translating<'_, R, S>,
    r: FindCoordinatorRequest,
) -> Plan {
    let version = at.header.api_version;
    let keys = if version >= 4 { r.coordinator_keys } else { vec![r.key] };
    let coordinator = kafka_coordinator(at.view, at.groups, at.leaders, &at.listener);
    let tenant = at.listener.tenant.as_str();
    let mut denied = Vec::new();
    let found: Vec<(String, Found)> = keys
        .into_iter()
        .map(|key| {
            let result = match r.key_type {
                GROUP | TRANSACTION if !id_ok(&key) => {
                    let (error, what) = if r.key_type == GROUP {
                        (code::INVALID_GROUP_ID, "a group id")
                    } else {
                        (code::INVALID_REQUEST, "a transactional id")
                    };
                    Err((error, format!("{what} is not empty, holds no NUL and has at most {MAX_ID_BYTES} bytes")))
                }
                GROUP | TRANSACTION => {
                    let (allowed, error) = if r.key_type == GROUP {
                        (at.view.access.check_group_id(at.principal, tenant, &key), code::GROUP_AUTHORIZATION_FAILED)
                    } else {
                        (
                            at.view.access.check_transactional_id(at.principal, tenant, &key),
                            code::TRANSACTIONAL_ID_AUTHORIZATION_FAILED,
                        )
                    };
                    match allowed {
                        Ok(()) => coordinator
                            .clone()
                            .map_err(|e| (e, "the coordinator group has no leader this node knows of".into())),
                        Err(why) => {
                            denied.push(Request::FindCoordinator(lotse_proto::FindCoordinatorRequest {
                                key_type: r.key_type as u8,
                                key: key.clone(),
                            }));
                            Err((error, why))
                        }
                    }
                }
                // Share groups come with plan 5; a key type Kafka does not have is no request it takes.
                _ => Err((code::INVALID_REQUEST, "this key type has no coordinator here".into())),
            };
            (key, result)
        })
        .collect();
    let response = answer(&at.header, found);
    let reply =
        Reply::Frame(lotse_kafka::frame::encode_response(&at.header, &KafkaResponse::FindCoordinator(response)));
    Plan { side: Vec::new(), then: Then::Answer(reply), denied }
}

/// Kafka's answer: the keys' results in `coordinators` from version 4, and before that the one in the answer
/// itself.
fn answer(header: &RequestHeader, found: Vec<(String, Found)>) -> FindCoordinatorResponse {
    let one = |(key, result): (String, Found)| match result {
        Ok((node_id, host, port)) => {
            Coordinator { key, node_id, host, port, error_message: None, ..Default::default() }
        }
        Err((error, message)) => Coordinator {
            key,
            node_id: -1,
            host: String::new(),
            port: -1,
            error_code: error,
            error_message: Some(message),
            ..Default::default()
        },
    };
    let mut response = FindCoordinatorResponse { error_message: None, ..Default::default() };
    if header.api_version >= 4 {
        response.coordinators = found.into_iter().map(one).collect();
    } else if let Some(first) = found.into_iter().next().map(one) {
        response.error_code = first.error_code;
        response.error_message = first.error_message;
        response.node_id = first.node_id;
        response.host = first.host;
        response.port = first.port;
    }
    response
}

/// A classic group request (`JoinGroup`, `SyncGroup`, `Heartbeat`, `LeaveGroup`) for `group_id`: refused with
/// `GROUP_AUTHORIZATION_FAILED` without the consumer role on the group in the listener's tenant (audited, checked
/// first, as Kafka's broker authorizes before its coordinator looks at the id), with `INVALID_GROUP_ID` for an id
/// no group can have, and with `UNSUPPORTED_VERSION` while the cluster version in force is below 0.5, which writes
/// no classic group; otherwise handed to the coordinator.
pub(super) fn classic<R: lotse_rt::Runtime, S: StateMachine>(
    at: Translating<'_, R, S>,
    group_id: String,
    call: ClassicCall,
) -> Plan {
    let tenant = at.listener.tenant.as_str();
    let refuse =
        |code| Then::Answer(Reply::Frame(lotse_kafka::frame::encode_response(&at.header, &refusal(&at.header, code))));
    if at.view.access.check_group_id(at.principal, tenant, &group_id).is_err() {
        let denied = Request::GroupHeartbeat(lotse_proto::GroupHeartbeatRequest {
            group_id,
            tenant: tenant.to_string(),
            member_id: String::new(),
            member_epoch: 0,
            rebalance_timeout_ms: 0,
            subscribed: None,
            owned: None,
            instance_id: None,
            subscribed_pattern: None,
        });
        return Plan { side: Vec::new(), then: refuse(code::GROUP_AUTHORIZATION_FAILED), denied: vec![denied] };
    }
    let then = if !id_ok(&group_id) {
        refuse(code::INVALID_GROUP_ID)
    } else if !crate::client::groups::writes_kafka(at.view, at.groups) {
        refuse(code::UNSUPPORTED_VERSION)
    } else {
        let key = crate::client::ids::key(tenant, at.view.access.incarnation(tenant), &group_id);
        Then::Classic(Box::new(ClassicRequest { header: at.header.clone(), key, call }))
    };
    Plan { side: Vec::new(), then, denied: Vec::new() }
}
