# Throttling: byte rates and connection limits

Status: draft for review. Follows storage quotas ([ADR 0147](../../adr/0147-storage-quotas-per-tenant-and-prefix.md)).

## Intent

Lotse runs many tenants on one cluster. Storage limits stop a tenant from filling the disks, but nothing stops one tenant, or one runaway client, from taking a node's network and disk bandwidth or swamping it with connections, so every other tenant on that node slows down. This change limits how fast a tenant moves bytes and how many connections a principal holds, the way Kafka does, and keeps the design document's promise: overload is slowed, not refused, and reads and acks always go on so queues can drain.

## Goals

- **Byte rates per tenant**, in (produce, publish) and out (fetch, queue deliveries), each in bytes per second.
- **Narrower byte rates per principal within a tenant**: the traffic one user or IdP group sends to or reads from that tenant. The tenant's rate and the principal's rate both apply; the tighter one wins.
- **Open connections per principal**, with a cluster-wide default and overrides per user or IdP group.
- **New connections per second per IP address**, a node setting, against reconnect storms and the cost of TLS handshakes and sign-ins.
- A client over a byte rate is **slowed with `throttle_ms`**, never given an error for it.
- Every client (Rust, Java with the Kotlin layer, C#, Node.js) honours `throttle_ms`; `lotse mcp` tools, metrics and the console show and set the limits.

## Non-goals

- **Request-rate limits** (Kafka's share of request-handling time): a later change; it needs the request loop measured.
- **Cluster-wide totals.** A rate is counted on each node, as in Kafka: a 10 MB/s tenant limit allows 10 MB/s on every node that serves the tenant. The cluster-wide total grows with the number of nodes the tenant's partitions sit on.
- Limits on traffic between nodes (replication, snapshots, markers, internal requests). It is never counted.
- Limits on the number of resources (already ruled out by the design document).

## Anti-goals

- **A throttled tenant must not stop its queues draining.** Acks, nacks, credits, transaction markers (`EndTxn`), heartbeats, unsubscribes and metadata changes are never held back.
- **No error for being over a rate.** Clients must not see a retry loop or a failure; only a delay.
- **No coordination between nodes for counting.** Every decision is local to the node that serves the connection, in milliseconds; nothing goes through the Raft log per request.
- **One tenant's limit must not slow another tenant's traffic on the same connection** beyond the pause of that connection (see Open points for the one case where it does).

## Decided (by the maintainer)

1. Scope: byte rates and connection limits now; request rate later.
2. Rates count on each node, like Kafka.
3. A cluster admin sets a tenant's byte rates; a tenant admin may also set per-principal rates in their tenant, but not change one a cluster admin set (as with storage prefix limits, ADR 0147).
4. Open connections are limited per principal, with a cluster-wide default and overrides per user or IdP group; new connections per second per IP is a node setting.
5. Mechanism A: the node answers at once with `throttle_ms`, then holds the connection's data requests for that long; acks and the rest still pass.
6. A limit on an IdP group applies to each member on their own: it is a default for the group's members, and a user's own limit overrides it. One bucket per user, never one shared by the group.
7. A sign-in that would take a principal over its open-connection limit is refused with a retriable error and the connection closes, as in RabbitMQ and Kafka; too many new connections from one IP address are delayed, not refused. This changes the design document's line that connection limits use `throttle_ms`; the ADR says so.

## Calls made in writing this up (the maintainer may overturn them)

- **Separate pauses for in and out.** Clients keep one connection per node for producing, fetching, consuming and admin alike, so one pause would stop a consume-then-publish application from draining its queue. Over the in-rate, the node holds that connection's `Produce` and `Publish`; over the out-rate, its `Fetch` and pushed queue deliveries. Each direction's traffic goes on while the other is paused.
- **Anonymous sessions** (a cluster without authentication, where every client is `Principal::Anonymous`) are not limited per principal; the per-IP connection rate still applies. `Principal::Node` is never limited.
- **Publish bytes count once, on the node the client sends them to,** charged to each routed queue's tenant once per message, not once per queue. That node then writes each queue as itself (`Principal::Node`, ADR 0079), which is traffic between nodes and not counted. So a queue leader is not protected from published traffic, only the node the client talks to; the guide says so.

## Approaches considered (mechanism)

- **A. Answer at once, then pause the connection's data requests (chosen).** Kafka's model. The answer carries `throttle_ms`; the node holds the connection's next produce, publish and fetch requests until the pause ends, and pauses pushed queue deliveries to that connection's subscriptions; everything else is served at once. A client that honours `throttle_ms` waits before its next data request; one that ignores it is held anyway. Most work: the connection loop and the queue dispatcher change.
- **B. Hold the answer back for `throttle_ms`.** No client change, but every pipelined request behind it waits and it looks like a slow broker, so client timeouts trip.
- **C. Refuse with a retriable error.** Least work, but breaks "slowed, not refused" and makes every client retry in a loop.

## How it works

### Limits and where they live

Limits are part of the metadata state, set and read like storage limits, and written only from the next cluster version (0.3; reading either way, a test with 0.2 in force, per "formats follow the cluster version"). This raises the release to 0.3.0.

- **Tenant byte rates:** `in` and `out` bytes per second, each optional. Set by a cluster admin.
- **Principal byte rates within a tenant:** keyed by tenant and principal (a user name or an IdP group), `in` and `out`, each optional, with whether a cluster admin set it. A tenant admin of that tenant may set them, but not change one a cluster admin set. A user's own limit applies to their traffic; without one, a limit on one of their IdP groups does, each member counted on their own (decision 6). With limits on several of their groups, the most generous applies, as a user in two teams gets the larger allowance (a call; the maintainer may overturn it).
- **Connection limits:** a cluster-wide default for every principal (unset until a cluster admin sets it) and overrides per user or IdP group, each a count of one principal's open connections on one node, resolved the same way: the user's own, else the most generous of their groups', else the default. Set by a cluster admin only.
- A deleted tenant drops its rates, as it drops its storage limits. Caps on how many limits exist, like the 100 prefix limits per tenant, keep the state bounded.
- Every node applies the limits from its own view of the metadata state; a new limit takes effect once the node has applied it.

### Counting a byte rate

Each node keeps, per tenant and per (tenant, user) with a limit, a rate measured over a sliding window of a few seconds, as Kafka does (a number of one-second samples), so short bursts pass and a steady overshoot is slowed. Bytes counted:

- **In:** the record batch bytes of a `Produce` the node takes as leader, and the bytes a `Publish` brings to the node that routes it, charged to the tenant of each resource written.
- **Out:** the batch bytes of a `Fetch` answer (from a leader or a follower), and the bytes of each queue delivery pushed, charged to the resource's tenant.

Counting reads the clock through the `Clock` seam, and the buckets live in `BTreeMap`s (rule 1).

### Slowing a client

When an answer to a produce, publish or fetch takes a bucket over its rate (in or out), the node computes how long the connection must wait for the measured rate to fall back to the limit (Kafka's formula: excess bytes over the limit, as time), takes the largest delay over every bucket the request touched, caps it (Kafka caps at its window length; a cap of the same kind), and:

1. Sends the answer at once with that `throttle_ms` (fields already present in `Produce`, `Fetch` and `Publish` answers; today always 0).
2. Over an in-rate, holds the connection's `Produce` and `Publish` requests received until its in-pause ends; over an out-rate, its `Fetch` requests until its out-pause ends. Every other request (acks, nacks, credit, markers, heartbeats, offsets, admin and metadata requests, sign-in) is served at once. The node keeps reading frames meanwhile, but stops reading once a bounded number of held requests wait, so a client that ignores `throttle_ms` cannot grow the node's memory.
3. Over an out-rate, also pauses pushes to the connection's subscriptions until the out-pause ends. Their credit stays; nothing is redelivered; acks still flow.

A pause covers the whole connection in that direction, not only the tenant's traffic on it; a client that mixes tenants on one connection is slowed for all of them in that direction.

### Clients

Every client reads `throttle_ms` and waits that long before its next data request in that direction to that node (not to other nodes). It counts the time waited (so its callers can see it) and treats it as part of a request's time budget, never as an error. Pushed deliveries need no change.

### Connection limits

- **Per principal:** a node counts its open client sessions per principal (the registry `DescribeSessions` already keeps). A sign-in that would take a principal over its limit on that node (its user's override, else the default; and each of its IdP groups' overrides) is refused with a new error code, retriable after a delay, and the connection closes (decision 7). Clients retry with backoff within their time budget. A certificate session is checked when its first request arrives, a SASL session when it authenticates.
- **New connections per IP:** a node setting with a generous default; a node delays or drops new connections from an address over the rate where it accepts them, before the TLS handshake where the runtime allows it.

### Visibility

- Requests to set and read the limits; the Rust client, the SDKs and `lotse mcp` tools to use them (AGENTS.md "MCP follows the features").
- Metrics on every node: each limit, the measured rate per limited bucket, the throttle time given out, connections refused per reason.
- The console: rates and connection limits on the tenants and people pages, set as the signed-in user, in the style of storage limits.

## Constraints

- Rules 1 to 8 of AGENTS.md: no real clock or `HashMap` above `lotse-rt`; the user acts as themselves; safety and fairness rules mutation-checked.
- Formats follow the cluster version (0.3).
- Brand voice in UI copy and docs; an ADR, the design document (German), `status.md`, the guide and AGENTS.md updated in the same change.
- Every SDK follows the Rust client rule for rule.

## Left to the builder

- Names and numbers of the new requests, error code, metadata tags and snapshot section.
- Window length and sample count, the throttle cap, the bound on held requests, the default per-IP connection rate (proposed: generous enough that only a reconnect storm trips it).
- How the queue dispatcher learns a connection is paused.
- How a simulation exercises it: a deterministic test of the delay arithmetic, and a simulation that a throttled tenant's queues still drain and other tenants' throughput holds.

## Open points

- A client mixing tenants on one connection is slowed for all of them in the paused direction; the guide says so.
- Published traffic is limited only on the node the client sends it to (see the calls above); the guide says so.
