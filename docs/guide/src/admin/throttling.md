# Throttling

Throttling keeps one tenant, or one runaway client, from taking a node's bandwidth or swamping it with connections ([ADR 0148](https://github.com/pierrejochem/lotse/blob/main/docs/adr/0148-throttling-byte-rates-and-connection-limits.md)). Rates and connection limits need cluster version 0.3 (see [Upgrades](upgrades.md)).

## Byte rates

| Rate | Who sets it | Covers |
| --- | --- | --- |
| A tenant's own | a cluster admin | all traffic in the tenant |
| A user's or IdP group's | a cluster admin, or an admin of the whole tenant | that user's traffic in the tenant, or each group member's on their own |

- **Units:** bytes per second, in (produce and publish) and out (fetch and queue deliveries), each optional.
- **On each node:** a rate applies on every node by itself, as in Kafka. A tenant limited to 10 MB/s may move 10 MB/s on each node that serves it.
- **Several limits:** the tenant's rate and a user's rate both apply; the tighter wins. A user's own rate wins over their groups'; of several groups' rates the most generous applies.
- **Ownership:** a rate a cluster admin set can be changed only by a cluster admin.

## What a client over its rate sees

- **No error.** The answer carries `throttle_ms`, how long to wait, and the client waits before its next request that way to that node. The Rust client and the SDKs do this by themselves and report the time waited.
- **Bursts pass.** A node measures over about 11 s, so a short burst is not slowed; a steady overshoot is, for at most 10 s at a time.
- **In and out are separate.** A consumer that publishes too fast still receives and acknowledges its queue's messages, so the queue drains.
- **A client that ignores `throttle_ms`** is held anyway: the node serves its next produce, publish or fetch that way only once the pause ends, and stops reading the connection while 64 requests wait.

## Connection limits

- **Open connections:** a cluster admin sets a default for every principal and overrides per user or IdP group (each member on their own), counted on each node. A sign-in over the limit is refused with `CONNECTION_LIMIT`; clients try again, and succeed once one of the principal's connections closes.
- **New connections per address:** `[limits] connections_per_ip_per_s` in the [cluster file](cluster-file.md#limits), 100 by default. A connection over the rate waits for the next second, and closes if it is still over after 10 s; at most as many from one address wait at a time as the rate, and the rest close at once. This protects a node from a client reconnecting in a loop. The check comes after the TLS handshake, so the handshakes themselves still cost the node.
- **Not counted:** other nodes, and, on a cluster without sign-in, anonymous clients per principal.

## Setting and reading limits

| With | Set | Read |
| --- | --- | --- |
| Rust client | `alter_rate`, `alter_connection_limit` | `describe_limits` |
| Java SDK | `alterRate`, `alterConnectionLimit` | `describeLimits` |
| Kotlin layer | `alterRate`, `alterConnectionLimit` (`suspend`) | `describeLimits` |
| C# SDK | `AlterRateAsync`, `AlterConnectionLimitAsync` | `DescribeLimitsAsync` |
| Node.js SDK | `alterRate`, `alterConnectionLimit` | `describeLimits` |
| `lotse mcp` | `set_rate`, `set_connection_limit` | `describe_limits` |
| Console | *Tenants*, *Byte rates* in a tenant's panel, in MB/s; *People*, the *Sessions* tab, *Connection limits* | the same |

Every client counts how long a node made it wait: `throttled_ms_total` in Rust, `throttledMsTotal` in Java, Kotlin and Node.js, `ThrottledMsTotal` in C#.

`describe_limits` lists the rates of the tenants you may see, and the connection limits that concern you; a cluster admin or viewer sees every one. The rates of other users and groups go only to cluster admins and viewers and to admins of the whole tenant; anyone else sees the tenant's own rate and their own.

## Watching it

| Metric | Meaning |
| --- | --- |
| `lotse_rate_limit_bytes_per_second` | each rate, as the node applied it |
| `lotse_rate_bytes_per_second` | what the node measured for each limited tenant and user |
| `lotse_throttle_ms_total` | throttle time the node asked of clients, per tenant |
| `lotse_connection_limit` | each connection limit |
| `lotse_connections_refused_total` | connections refused, for a principal's limit or an address's rate |

## Limits of throttling

- **Published messages** are counted on the node the client sends them to, not on the queues' leaders.
- **A connection that mixes tenants** is slowed for all of them in the direction that went over.
- **After a failover** a new leader measures afresh, so a window's worth passes again.
- **Requests per second** are not limited yet.
