# 152. A node forwards an admin write with the principal

- Status: Accepted
- Date: 2026-12-02

## Context

Only the metadata group's leader proposes admin changes: a stream created, deleted or given more partitions, a setting changed (ADR 0034, ADR 0035, ADR 0074). Any other node answers such a request with `NOT_LEADER` and the leader's id, and the native clients send it again to the leader (ADR 0026).

A Kafka client does not. It creates topics through any broker: implicitly, when its `Metadata` asks for a topic that is missing and the listener creates topics (ADR 0150), and explicitly with `CreateTopics`, `DeleteTopics`, `CreatePartitions` and the config changes, which it sends to the broker `Metadata` named controller and retries on `NOT_CONTROLLER`. Kafka itself solved this with KIP-590: a broker forwards such a request to the controller in an envelope that names the client's principal, and the controller runs it as that principal.

In Lotse, a Kafka client that spoke only to a node that does not lead the metadata group could not have a topic created at all: the node's own `CreateStream` was refused, and the client asked again for ever.

## Decision

**A node forwards an admin write it took from a client to the metadata leader in the internal `Forward` (key 76), naming the signed-in principal. The leader runs the write through the same handler a client's request takes, as that principal, at the client's address: the access check, the audit log and the answer are those the client would have had there.**

- `ForwardRequest { principal, mechanism, idp_groups, peer, request }`: the user's name (empty for anonymous), how the session signed in, the groups its identity provider listed, the client's address, and the write as a whole native request frame. `ForwardResponse { response }` carries the leader's whole answer frame to that write (`crates/lotse-proto`).
- `Forward` is internal: nodes decode it (`ApiKey::INTERNAL`), but it is not in `ApiKey::SUPPORTED`, so no `ApiVersions` answer names it, and no SDK has it.
- Only node identities may send it; on plain TCP, where nodes prove no identity and reach each other as anonymous, anonymous peers too, as for `AppendAudit` (ADR 0149). The access check refuses anyone else, and the refusal is in the audit log; the handler checks the sender again. A node identity counts only while the leader's metadata state lists that node, draining or not: a node certificate is valid for a year and outlives a drained and removed node, so the leader refuses a node it does not list with `UNAUTHORIZED` and records the denial.
- Only `CreateStream`, `DeleteResource`, `CreatePartitions` and `AlterConfigs` ride a `Forward`, and the Kafka config change when it comes; any other inner request, another `Forward` among them, is refused with `INVALID_REQUEST` and nothing runs.
- A forward naming no principal runs as anonymous only on a cluster that does not require authentication, where anyone who connects is anonymous anyway; elsewhere it is refused with `UNAUTHORIZED`. A node's own requests are never forwarded.
- The leader runs the write with the client's address as the connection's peer, so a denial names the principal and the client's address, and the change record names the principal as actor, never `node:<id>`. Change records carry no client address, forwarded or not.
- A node that does not lead the metadata group refuses a `Forward` with `NOT_LEADER` before anything runs, and so does a leader that has not yet applied an entry of its term (ADR 0145), before it judges who sent it: until then its state may still list a node whose removal committed under the old leader, and the forwarding node sends it on to the leader its client learns of. Once a `Forward` may have arrived it is not sent again: a lost answer is unknown, so a write is never carried out twice.
- `Clients::forward` (`crates/lotse-server/src/client/forward.rs`) runs the write locally on the metadata leader and otherwise sends `Forward` to the leader this node's replica of the metadata group names. If no leader is known, or the forward is refused before it reaches one, the write is answered `NOT_LEADER`, which a Kafka client is told as `LEADER_NOT_AVAILABLE`, and the client asks again. If the forward went out and its answer does not come within 10 s (twice the leader's own write timeout), or the connection's outcome is unknown, the write may have been carried out: it is answered `REQUEST_TIMED_OUT`, never as if nothing had happened (`Forwarded::Lost`).
- A `Forward` is sent only while the cluster version is at least 0.5 (`KAFKA_SINCE`, ADR 0127): a 0.4 metadata leader does not know the key. Below it only the metadata leader carries out a Kafka client's write.
- Kafka's auto-create forwards its `CreateStream`. The guard against proposing a create again while a client retries holds a forwarded name until the forward is answered or fails, and then lets it go.

### The trust it adds

A node may act as any principal for these four writes, and only while the metadata state lists it. That is no new power: a listed node votes in the metadata group, or follows it as a learner on its way in, and could write any change into it. What is new is a way to ask for it over the client protocol, which only the listed nodes' identities and, on plain TCP, anonymous peers have. A removed node keeps its certificate until it expires or the CRL file names it, so the leader checks the list for every `Forward`; without that, the holder of a drained node's certificate could act as a cluster admin. A client, however privileged, never acts as another principal through it, whether its certificate was renewed (ADR 0123) or its name looks like a node's URI: only a certificate the cluster's CA signed as a node certificate names a node (ADR 0037, ADR 0123).

### Alternatives weighed

- **Answering from the leader only.** Name the metadata leader as Kafka's controller and let every other node refuse admin writes with `NOT_CONTROLLER`, as Kafka did before KIP-590. Kafka clients retry against the controller for explicit admin requests, but auto-create through `Metadata` has no such path: a client that sees only one broker, behind a load balancer or a single advertised name, never gets its topic.
- **Switching auto-create off.** Leave auto-create to listeners on the metadata leader, or off. Simple and safe, but a Kafka client's default behaviour would then depend on which node it reached, and `CreateTopics` from a later task would need the same answer anyway.

## Consequences

- A Kafka client creates topics through any node; Task 11's topic writes go through the same `Clients::forward`.
- A forwarded write costs one more hop and a node-to-node connection, which the nodes already hold for transaction markers.
- The leader's access check uses the bindings it has applied, which may be newer than the forwarding node's: a node may tell a client "ask again" while the leader refuses, or the other way round, never letting through what the leader's bindings refuse.
- MCP: no tools; this changes how a node carries out what clients ask, nothing an operator or agent asks for.
