# 148. Throttling: byte rates and connection limits

- Status: Accepted
- Date: 2026-11-30

## Context

Storage quotas ([ADR 0147](0147-storage-quotas-per-tenant-and-prefix.md)) keep one tenant from filling the disks, but nothing kept a tenant, or one runaway client, from taking a node's network and disk bandwidth or swamping it with connections, so every other tenant on that node slowed down. [ADR 0011](0011-flow-control-throttle-never-drop.md) planned byte-rate, connection and request-rate quotas through the `throttle_ms` field every `Produce`, `Fetch` and `Publish` answer already carries; nodes always sent 0 and no client read it.

Kafka limits bytes per second per user or client id, counted on each broker, and slows a client down with `throttle_time_ms`, muting its connection for that long; it caps connections per broker and per IP address, and new connections per second. RabbitMQ has no byte rates; it limits connections and channels per virtual host and per user.

## Decision

**Byte rates per tenant, and per user or IdP group within it, are counted on each node; a client over its rate is slowed with `throttle_ms`, never refused. Open connections are limited per principal on each node, new connections per address per second.**

### Limits

- **Byte rates:** bytes per second in (produce, publish) and out (fetch, queue deliveries), each optional.
  - A tenant's own rate: set by a cluster admin.
  - A user's or IdP group's rate in a tenant: also by an admin of the whole tenant (binding prefix empty), but not one a cluster admin set.
  - Both apply, the tighter wins. A group's rate applies to each member on their own; a user's own rate, per direction, wins over their groups'; of several groups' rates the most generous applies.
- **Open connections:** a cluster-wide default and overrides per user or IdP group, each a count of one principal's connections on one node, resolved the same way. Set by a cluster admin.
- **New connections per address:** `[limits] connections_per_ip_per_s`, 100 by default, 0 for none, at most 100,000; a node setting, not in the metadata state. A connection over the rate waits for the next second, and closes if it is still over after 10 s; at most as many of one address wait at a time as the rate admits in a second, and the rest close at once. The node checks after the TLS handshake, which the runtime does before it hands a connection over.
- **Who is not limited:** traffic between nodes (`Principal::Node`), and anonymous sessions per principal; the per-address rate still applies to them.
- **Lifetime:** rates and connection limits live in the metadata state (`SetRate`, change tag 40; `SetConnectionLimit`, tag 41; snapshot section 22), at most 1,000 user and group rates per tenant and 10,000 connection limits; a deleted tenant drops its rates. Written only from cluster version 0.3 ([ADR 0127](0127-rolling-upgrades-with-a-cluster-version-and-restart-turns.md)), the first in release 0.3.0.

### Counting a rate

- **Where:** on each node, as Kafka does. A 10 MB/s limit allows 10 MB/s on every node that serves the tenant; nothing is coordinated between nodes.
- **How:** a sliding window of eleven one-second samples per limited bucket (a tenant, or a user in a tenant, one way); buckets without a limit are not metered, and one idle for a window goes.
- **What counts:** the batches a leader takes for a `Produce`; a `Publish`'s message once per tenant it is routed into, on the node the client sent it to; a `Fetch` answer's records, from a leader or a follower; each queue delivery pushed.

### Slowing a client

- **The delay:** Kafka's `(O − T) / T × W`, the measured rate `O` over the limit `T`, as a share of the window measured `W`, at most 10 s, the largest over the buckets a request touched.
- **The answer:** carries `throttle_ms` and is sent at once. Being over a rate is never an error.
- **The pause:** the node then holds that connection's data requests in that direction until the pause ends: `Produce` and `Publish` for in, `Fetch` for out, and pushes to its queue subscriptions for out, whose credit stays. In and out pause separately, so a consumer that publishes too fast still drains its queue.
- **Never held:** acks, nacks, credit, transaction markers, heartbeats, offsets, sign-in, admin and metadata requests.
- **A client that ignores it:** is held anyway; once 64 requests wait, the node stops reading the connection until the next pause ends.
- **Clients:** wait out a pause before their next data request in that direction to that node, count the time, and never fail for it.

### Connection limits

- **Over a principal's limit:** a sign-in is refused with `CONNECTION_LIMIT` (36, retriable) and the connection closes; a certificate session is refused at its first request. Clients try again within their time budget. This replaces ADR 0011's plan to slow connections through `throttle_ms`: an open connection is itself what costs the node, and RabbitMQ and Kafka refuse too.
- **Over an address's rate:** a new connection waits for the next second in its own task, so the accept loop serves other addresses, and closes if it is still over after 10 s.

### Requests and around it

- **`AlterRate`** (71) and **`AlterConnectionLimit`** (72), answered with an `AdminResponse`, refused with `UNSUPPORTED_VERSION` before cluster version 0.3; any node judges the role, the metadata leader whether a cluster admin set a rate.
- **`DescribeLimits`** (73): any node answers from its applied state, a zone read ([ADR 0141](0141-reads-in-the-client-s-zone-with-read-your-writes.md)): the rates of the tenants the asker may see, and every connection limit for a cluster admin or viewer, else the default and their own. A rate of another user or group names them, so it goes only to cluster admins and viewers and, of a tenant's rates, to admins of the whole tenant; anyone else sees the tenant's own rate and those of their name and groups.
- **`/metrics`:** `lotse_rate_limit_bytes_per_second`, `lotse_rate_bytes_per_second`, `lotse_throttle_ms_total`, `lotse_connection_limit`, `lotse_connections_refused_total`.
- **`lotse mcp`:** `describe_limits`, `set_rate` and `set_connection_limit`.
- **Clients:** the Rust client has `alter_rate`, `alter_connection_limit`, `describe_limits` and `throttled_ms_total`; the SDKs follow.

## Consequences

- **A noisy tenant no longer slows the others on a node**, and a reconnect storm costs a node its handshakes but not its sign-ins or sessions, nor sockets held open for long. Admitting a connection before its handshake needs a hook in the runtime seam; it is a known gap.
- **Per node, not per cluster:** a tenant's total grows with the nodes its partitions sit on, and a new leader meters afresh, so a failover lets a window's worth through again.
- **Publishes are limited only on the node the client sends them to:** that node writes each queue as itself, which is traffic between nodes. A queue leader is not protected from published traffic.
- **A connection that mixes tenants** is paused for all of them in the paused direction.
- **Kafka's `ShareFetch`** counts out as a fetch does and is held as one; `ShareAcknowledge`, and a `ShareFetch` that asks for no data, pass the pause as acks do. A pause is at most 10 s and a share group's lock at least 15 s, so one pause alone does not run a lock out ([ADR 0166](0166-kafka-share-groups.md)).
- **Request-rate limits are not built.** Kafka's share of request-handling time needs the request loop measured.
- **Mutation-checked:** the window's cap; the most generous group; a deleted tenant keeping its rates; section 22 before 0.3; Publish charged per queue; nodes charged; a fetch answered without `throttle_ms`; acks held; held requests reordered; an in-pause stopping deliveries; deliveries never paused; the connection count off by one, across users, or with ports; a cluster admin's rate changed by a tenant admin; a prefix admin setting rates; others' connection limits shown; the client not waiting, or waiting in the wrong direction; a SASL `CONNECTION_LIMIT` treated as final; the sign-in check and the hold skipped end to end; throttle time not counted.
