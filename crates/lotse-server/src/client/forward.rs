//! Admin writes a node takes from a client but cannot carry out itself,
//! because only the metadata group's leader proposes them: the node
//! forwards each to that leader in the internal `Forward`, naming the
//! signed-in principal, as Kafka forwards to its controller (KIP-590, ADR
//! 0152). The leader runs the write through the same handler a client's
//! request takes, as that principal: the access check, the audit log and
//! the answer are those the client would have had there.
//!
//! Only node identities the metadata state lists send `Forward`, and on
//! plain TCP, where nodes prove no identity, anonymous peers too, as for
//! `AppendAudit`. Only the writes
//! [`forwardable`] lists ride one, never another `Forward`.

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use lotse_proto::{ErrorCode, ForwardRequest, ForwardResponse, FrameTags, GroupIndex, Request, Response};
use lotse_raft::{NodeId, Role};
use lotse_rt::Runtime;

use super::kafka::topics::{Resolved, TopicRef, resolve};
use super::{ClientRequest, Clients, ClusterView, Dialect, Outbox};
use crate::access::acl_host;
use crate::auth::Principal;
use crate::replica::{Error, Replica, StateMachine};
use crate::version::KAFKA_SINCE;
use crate::wire::GroupId;

/// How long a node waits for the metadata leader's answer to a forwarded
/// write: the leader answers within its own write timeout (5 s), so a
/// forward not back in twice that went astray.
pub(crate) const FORWARD_TIMEOUT: Duration = Duration::from_secs(10);

/// What is done with the answer to a forwarded write.
pub(crate) type Then = Box<dyn FnOnce(Response) + Send>;

/// Whether `request` may be forwarded: the admin writes a Kafka client
/// sends that only the metadata leader carries out, Kafka ACLs among them
/// (ADR 0156), a change of one SCRAM mechanism (ADR 0157), a byte rate
/// a client quota sets (ADR 0158), a Kafka delegation token made or
/// expired (ADR 0159), and a leader pinned or a partition placed for
/// Kafka's `ElectLeaders` and `AlterPartitionReassignments` (ADR 0160), and
/// a group's configs set for Kafka's `IncrementalAlterConfigs` on a group.
pub(crate) fn forwardable(request: &Request) -> bool {
    matches!(
        request,
        Request::CreateStream(_)
            | Request::DeleteResource(_)
            | Request::CreatePartitions(_)
            | Request::AlterConfigs(_)
            | Request::CreateAcls(_)
            | Request::DeleteAcls(_)
            | Request::AlterRate(_)
            | Request::RevokeToken(_)
            | Request::MoveLeader(_)
            | Request::ReassignPartition(_)
            | Request::AlterGroupConfigs(_)
    ) || matches!(request, Request::AlterUser(r) if r.mechanisms.is_some())
        || matches!(request, Request::CreateToken(r) if r.kafka.is_some())
}

/// The answer to a write that could not be forwarded, or whose answer did
/// not come back in time: nothing is known to have happened, and a client
/// asks again. A Kafka client is told `LEADER_NOT_AVAILABLE`.
pub(crate) fn unavailable(why: &str) -> Response {
    Response::Refused { code: ErrorCode::NOT_LEADER, message: why.to_string() }
}

/// The answer to a write whose `Forward` went out and whose answer did not
/// come back (it timed out, or the connection broke after it was sent): the
/// leader may have carried it out, so the client is not told that nothing
/// happened. A Kafka client is told `REQUEST_TIMED_OUT`.
pub(crate) fn lost(why: &str) -> Response {
    Response::Refused {
        code: ErrorCode::REQUEST_TIMED_OUT,
        message: format!("{why}; the write may have been carried out, look before sending it again"),
    }
}

/// What came of a forward the node sent ([`Clients::admin_forwarded`]).
#[derive(Debug)]
pub(crate) enum Forwarded {
    /// The metadata leader's answer to the inner write.
    Answer(Response),
    /// The forward was refused or never reached a leader: nothing was
    /// written.
    NotSent(String),
    /// The forward went out and its answer was lost: the write may have
    /// been carried out.
    Lost(String),
}

impl Forwarded {
    /// What came of a forward from the client's result: `None` if it did
    /// not end within [`FORWARD_TIMEOUT`]. Only a forward known never to
    /// have been carried out is [`Forwarded::NotSent`], which a Kafka client
    /// sends again; a timeout, an unknown outcome and an answer that does
    /// not decode may each hide a write that was made.
    pub(crate) fn of(
        result: Option<Result<bytes::Bytes, lotse_client::ClientError>>,
        api_key: lotse_proto::ApiKey,
    ) -> Forwarded {
        match result {
            Some(Ok(frame)) => match lotse_proto::decode_response(frame, api_key) {
                Ok((_, r)) => Forwarded::Answer(r),
                Err(e) => Forwarded::Lost(format!("the metadata leader's answer does not decode: {e}")),
            },
            Some(Err(lotse_client::ClientError::Unknown(why))) => Forwarded::Lost(why),
            Some(Err(e)) => Forwarded::NotSent(format!("the write could not be forwarded: {e}")),
            None => Forwarded::Lost("the metadata leader did not answer the forwarded write in time".into()),
        }
    }
}

/// Where the one answer of a request run on another's behalf goes, instead
/// of a connection ([`Outbox::push_applied`]).
pub(crate) struct Relay(Mutex<Option<RelayFn>>);

type RelayFn = Box<dyn FnOnce(u32, &Response, &[GroupIndex]) + Send>;

impl Relay {
    fn new(f: impl FnOnce(u32, &Response, &[GroupIndex]) + Send + 'static) -> Relay {
        Relay(Mutex::new(Some(Box::new(f))))
    }

    /// Hands on the answer; an admin write has one, and any later one is
    /// dropped.
    pub(crate) fn answer(&self, correlation_id: u32, response: &Response, applied: &[GroupIndex]) {
        let f = self.0.lock().expect("relay lock").take();
        match f {
            Some(f) => f(correlation_id, response, applied),
            None => tracing::warn!(correlation_id, "a second answer to a forwarded request"),
        }
    }
}

/// An outbox whose one answer goes to `f`; `peer` the client's address,
/// which the audit log names.
fn relaying(peer: &str, f: impl FnOnce(u32, &Response, &[GroupIndex]) + Send + 'static) -> Arc<Outbox> {
    Arc::new(Outbox { peer: peer.to_string(), relay: Some(Relay::new(f)), ..Outbox::default() })
}

/// A forward for the node to send.
pub(crate) struct AdminForwardJob {
    /// Which forward the answer belongs to.
    pub(crate) key: u64,
    /// The metadata leader as this node knows it.
    pub(crate) leader: NodeId,
    /// The inner request's key, to decode its answer.
    pub(crate) api_key: lotse_proto::ApiKey,
    pub(crate) request: ForwardRequest,
}

struct Pending {
    then: Then,
    /// A stream being created, by tenant and name: a Kafka client asking
    /// again meanwhile does not create it again.
    creating: Option<(String, String)>,
}

/// Forwards sent and not yet answered.
#[derive(Default)]
pub(crate) struct Forwards {
    next: u64,
    pending: BTreeMap<u64, Pending>,
    jobs: Vec<AdminForwardJob>,
}

impl Clients {
    /// Carries out the admin write `request` as `principal` on the metadata
    /// leader: here if this node leads the metadata group, else through a
    /// `Forward` to it (only from cluster version 0.5, which every node
    /// reads). `then` gets the answer the leader gave, or
    /// [`unavailable`] if the leader is unknown or does not answer within
    /// [`FORWARD_TIMEOUT`].
    #[allow(clippy::too_many_arguments)]
    pub(super) async fn forward<R: Runtime, S: StateMachine>(
        &mut self,
        request: Request,
        topic: Option<TopicRef>,
        principal: &Principal,
        mechanism: u8,
        peer: &str,
        then: Then,
        view: &ClusterView<'_>,
        groups: &mut BTreeMap<GroupId, Replica<R, S>>,
    ) -> Result<(), Error> {
        if !forwardable(&request) {
            then(Response::Refused { code: ErrorCode::INVALID_REQUEST, message: "not an admin write".into() });
            return Ok(());
        }
        let Some(meta) = view.admin.metadata.and_then(|g| groups.get(&g)) else {
            then(unavailable("this node has no metadata group"));
            return Ok(());
        };
        if meta.raft_ref().role() == Role::Leader {
            // A Kafka topic resolved here, from the leader's own state.
            let request = match topic {
                None => request,
                Some(topic) => match resolve(&topic, request, view, Some(meta.metadata()), (principal, acl_host(peer)))
                {
                    Resolved::Write(request) => request,
                    Resolved::Answer(response, denied) => {
                        if let Some(denied) = denied {
                            self.record_denied(principal, mechanism, view, peer, &denied, None);
                        }
                        then(response);
                        return Ok(());
                    }
                },
            };
            let outbox = relaying(peer, move |_, response, _| then(response.clone()));
            let req = native(outbox, 0, request, principal.clone(), mechanism);
            return self.handle_one(req, view, groups).await;
        }
        let Some(leader) = meta.raft_ref().leader() else {
            then(unavailable("the metadata group has no leader just now"));
            return Ok(());
        };
        if !meta.metadata().writes(KAFKA_SINCE) {
            then(unavailable("only the metadata leader takes admin writes below cluster version 0.5"));
            return Ok(());
        }
        let (name, idp_groups) = match principal {
            Principal::Anonymous => (String::new(), Vec::new()),
            Principal::User { name, groups } => (name.clone(), groups.clone()),
            // A node's own writes go to the leader as its own requests.
            Principal::Node(_) => {
                let why = "a node's own requests are not forwarded";
                then(Response::Refused { code: ErrorCode::UNAUTHORIZED, message: why.into() });
                return Ok(());
            }
        };
        let creating = match &request {
            Request::CreateStream(r) => Some((r.tenant.clone(), r.name.clone())),
            _ => None,
        };
        let key = self.forwards.next;
        self.forwards.next += 1;
        let api_key = request.api_key();
        let request = ForwardRequest {
            principal: name,
            mechanism,
            idp_groups,
            peer: peer.to_string(),
            request: lotse_proto::encode_request(1, &request),
            kafka_topic: topic.map(|t| t.encode()),
        };
        self.forwards.pending.insert(key, Pending { then, creating });
        self.forwards.jobs.push(AdminForwardJob { key, leader, api_key, request });
        Ok(())
    }

    /// Forwards for the node to send.
    pub(crate) fn take_admin_forward_jobs(&mut self) -> Vec<AdminForwardJob> {
        std::mem::take(&mut self.forwards.jobs)
    }

    /// What came of forward `key`: the metadata leader's answer, or why
    /// there is none.
    pub(crate) fn admin_forwarded(&mut self, key: u64, forwarded: Forwarded) {
        if let Some(p) = self.forwards.pending.remove(&key) {
            let response = match forwarded {
                Forwarded::Answer(r) => r,
                Forwarded::NotSent(why) => unavailable(&why),
                Forwarded::Lost(why) => lost(&why),
            };
            (p.then)(response);
        }
    }

    /// The streams of `tenant` this node forwarded a create for and has
    /// not heard back on.
    pub(super) fn forwarding_creates<'a>(&'a self, tenant: &'a str) -> impl Iterator<Item = String> + 'a {
        self.forwards.pending.values().filter_map(move |p| match &p.creating {
            Some((t, name)) if t == tenant => Some(name.clone()),
            _ => None,
        })
    }

    /// `Forward`, on the metadata leader: runs the inner write as the
    /// principal it names, at the client's address, and answers with what
    /// that write is answered.
    pub(super) async fn serve_forward<R: Runtime, S: StateMachine>(
        &mut self,
        outbox: Arc<Outbox>,
        id: u32,
        req: ForwardRequest,
        (sender, sender_mechanism): (&Principal, u8),
        view: &ClusterView<'_>,
        groups: &mut BTreeMap<GroupId, Replica<R, S>>,
    ) -> Result<(), Error> {
        let refuse = |code: ErrorCode, why: &str| {
            outbox.push(id, &Response::Refused { code, message: why.to_string() });
        };
        // Nodes only: on plain TCP they prove no identity and reach each
        // other as anonymous, who may do anything on such a cluster anyway.
        match sender {
            Principal::Node(_) => {}
            Principal::Anonymous if !view.node.verifies_peers => {}
            _ => {
                self.deny_forward(&outbox, (sender, sender_mechanism), view, "only broker nodes forward admin writes");
                refuse(ErrorCode::UNAUTHORIZED, "only broker nodes forward admin writes");
                return Ok(());
            }
        }
        let leads =
            view.admin.metadata.and_then(|g| groups.get(&g)).is_some_and(|r| r.raft_ref().role() == Role::Leader);
        if !leads {
            // Nothing was done: the forwarding node may send it again.
            refuse(ErrorCode::NOT_LEADER, "this node does not lead the metadata group");
            return Ok(());
        }
        // A new leader that has not applied an entry of its term may still
        // list a node whose removal committed under the old one (ADR 0145):
        // until it has, it judges no membership, and nothing was done, so
        // the forwarding node may send it again.
        if view.metadata_behind {
            refuse(ErrorCode::NOT_LEADER, "this node's metadata state may be behind: it has not applied its term yet");
            return Ok(());
        }
        // Only a node the metadata state lists, draining ones included: a
        // node certificate outlives the node's membership (a year), and a
        // removed node no longer votes in the metadata group, so it must not
        // act as anyone through it. Judged on the leader, whose state
        // decides.
        if let Principal::Node(n) = sender
            && !view.admin.members.contains_key(n)
        {
            let why = format!("node {n} is not a member of the cluster: only its nodes forward admin writes");
            self.deny_forward(&outbox, (sender, sender_mechanism), view, &why);
            refuse(ErrorCode::UNAUTHORIZED, &why);
            return Ok(());
        }
        let (header, inner) = match lotse_proto::decode_request(req.request) {
            Ok(decoded) => decoded,
            Err(e) => {
                refuse(ErrorCode::INVALID_REQUEST, &format!("the forwarded request does not decode: {e}"));
                return Ok(());
            }
        };
        if !forwardable(&inner) {
            let why = "only CreateStream, DeleteResource, CreatePartitions, AlterConfigs, CreateAcls, DeleteAcls, \
                       AlterUser of named mechanisms, AlterRate, CreateToken of a Kafka token, RevokeToken, \
                       MoveLeader, ReassignPartition and AlterGroupConfigs are forwarded";
            refuse(ErrorCode::INVALID_REQUEST, why);
            return Ok(());
        }
        let principal = match req.principal.as_str() {
            // Anonymous may act only where nobody must sign in; a node
            // naming nobody must not get what anonymous may do.
            "" if view.node.auth_required => {
                refuse(ErrorCode::UNAUTHORIZED, "this cluster requires authentication: nobody acts as anonymous");
                return Ok(());
            }
            "" => Principal::Anonymous,
            name => Principal::User { name: name.to_string(), groups: req.idp_groups },
        };
        let answer = relaying(&req.peer, move |inner_id, response, applied| {
            let tags = FrameTags { read_at_least: Vec::new(), applied: applied.to_vec() };
            let frame = lotse_proto::encode_response_tagged(inner_id, &tags, response);
            outbox.push(id, &Response::Forward(ForwardResponse { response: frame }));
        });
        // A Kafka topic the write concerns, resolved from this leader's state
        // as the principal sees it (ADR 0150).
        let inner = match req.kafka_topic.as_deref().map(TopicRef::decode) {
            None => inner,
            Some(Err(why)) => {
                let why = format!("the forwarded Kafka topic does not decode: {why}");
                answer
                    .push(header.correlation_id, &Response::Refused { code: ErrorCode::INVALID_REQUEST, message: why });
                return Ok(());
            }
            Some(Ok(topic)) => {
                let state = view.admin.metadata.and_then(|g| groups.get(&g)).map(|r| r.metadata());
                match resolve(&topic, inner, view, state, (&principal, acl_host(&req.peer))) {
                    Resolved::Write(inner) => inner,
                    Resolved::Answer(response, denied) => {
                        if let Some(denied) = denied {
                            self.record_denied(&principal, req.mechanism, view, &req.peer, &denied, None);
                        }
                        answer.push(header.correlation_id, &response);
                        return Ok(());
                    }
                }
            }
        };
        let inner = native(answer, header.correlation_id, inner, principal, req.mechanism);
        Box::pin(self.handle_one(inner, view, groups)).await
    }
}

impl Clients {
    /// Records a refused `Forward` in the audit log (ADR 0149), as the
    /// access check records the requests it refuses.
    fn deny_forward(&self, outbox: &Outbox, (sender, mechanism): (&Principal, u8), view: &ClusterView<'_>, why: &str) {
        let actor = crate::audit::actor(sender, mechanism, view.access);
        let mut e = crate::audit::node_event(crate::audit::Kind::Denied, actor, view.unix_ms, &outbox.peer);
        e.action = "Forward".into();
        e.outcome = Some(ErrorCode::UNAUTHORIZED);
        tracing::debug!(principal = %sender, "a Forward was refused: {why}");
        self.audit_sink.record(e);
    }
}

/// A native request as `principal`, answered into `outbox`. Only a node's
/// own translation of a Kafka request reaches here, on this node or
/// through a `Forward` that only member nodes may send: it is
/// [`Dialect::Translated`], so what only a node may write (a Kafka
/// delegation token's credentials, ADR 0159) is taken from it and never
/// from a client's own request.
fn native(outbox: Arc<Outbox>, id: u32, request: Request, principal: Principal, mechanism: u8) -> ClientRequest {
    ClientRequest {
        outbox,
        header: lotse_proto::RequestHeader { api_key: request.api_key(), api_version: 0, correlation_id: id, flags: 0 },
        request,
        principal,
        mechanism,
        read_at_least: Vec::new(),
        dialect: Dialect::Translated { acks_all: true, member: None, txn_version: None },
    }
}

#[cfg(test)]
mod tests;
