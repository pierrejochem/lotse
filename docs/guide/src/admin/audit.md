# The audit log

The audit log records who changed what in the cluster, who signed in and who was refused, in a replicated group that nobody can write to or shorten through the API ([ADR 0149](https://github.com/pierrejochem/lotse/blob/main/docs/adr/0149-an-audit-log-in-a-replicated-hash-chained-group.md)). It needs cluster version 0.4 (see [Upgrades](upgrades.md)); below it nothing is recorded.

## What is recorded

| Kind | When | Holds |
| --- | --- | --- |
| `change` | every change to the cluster's metadata: tenants, streams, queues, exchanges and bindings, settings, users, role bindings, certificates, tokens, quotas, rates, nodes | who, the change's name as `action`, the resource and tenant, the affected state before and after as JSON, and its index in the metadata log; deleted records of a stream and deleted consumer groups too, which are not in the metadata log and so have no index |
| `sign_in` | a client signs in | who, the mechanism (certificate, SCRAM, OAUTHBEARER, token) and the client address |
| `sign_in_refused` | a sign-in fails | the name tried, the mechanism, the reason and the client address |
| `revoked` | a node closes a connection whose session or certificate was revoked | who and the client address |
| `denied` | a request is refused for a missing role | who, the request's name, the resource and the client address |
| `dropped` | a node had to drop events (below) | how many |

- **Who:** the principal (`user:alice`, `node:2` for what a node changes by itself), its sign-in mechanism, and the IdP group whose binding allowed it, if any.
- **Never recorded:** passwords, SCRAM credentials, token texts or hashes, private keys. Setting a password is recorded as set, not the password.
- **Not recorded yet:** reads and writes of data (produce, fetch, publish, consume).
- **Folded:** identical refused sign-ins and denials from one client host within a node's round become one record with a `count`, so a script retrying a bad password does not flood the log. A node holds at most 10,000 events between writes; beyond that it counts what it drops and records one `dropped` event with the count.
- **Size:** an event keeps at most 1 KiB of each name and address it records. A change whose before and after would not fit a record (1 MiB) is kept with a note that they were omitted.

Every committed change appears exactly once, in the order the metadata group applied it, across crashes and leader changes: the metadata log is the source, and the metadata group keeps a change until the audit log holds it. Sign-ins and denials are written by each node once per round; a node that crashes loses the events of its last round from the audit log, but not from its own log (below).

## Retention

Set only in the cluster file, `[audit]`, the same on every node; the API cannot change it.

| Key | Type, unit | Default | Meaning |
| --- | --- | --- | --- |
| `retention_days` | integer, days | 365 | How long a record is kept. 1 to 36500. |
| `retention_bytes` | integer, bytes | none | How many bytes each replica keeps at most. |

While the audit group cannot be written to, the metadata group holds its log back from trimming, so nothing is lost; `lotse_audit_pump_lag` shows how far behind the copy is.

## Who reads it

| Principal | Sees |
| --- | --- |
| `cluster-admin` | every event |
| `cluster-auditor` | every event |
| `tenant-admin` of a whole tenant (empty prefix) | the events of that tenant |
| anyone else | nothing: `UNAUTHORIZED` |

The role `cluster-auditor` is for people who check, not operate: it reads the audit log, users, role bindings, certificates, open sessions and tokens (never a token's text), and what a `cluster-viewer` sees. It reads no messages and changes nothing. Binding it needs a cluster admin and cluster version 0.4; see [Authentication and roles](authentication-and-roles.md#roles).

## Reading it

| With | Read | Check the chain |
| --- | --- | --- |
| Command line | | `lotse audit verify --config cluster.toml <admin>` |
| Rust client | `describe_audit` | `verify_audit` |
| Java SDK, Kotlin layer | `describeAudit` | `verifyAudit` |
| C# SDK | `DescribeAuditAsync` | `VerifyAuditAsync` |
| Node.js SDK | `describeAudit` | `verifyAudit` |
| `lotse mcp` | `describe_audit` | |
| Console | *Audit*, and a tenant's *Audit* tab | |

A read starts at an offset (or the log's start) and returns at most 1,000 records or 1 MiB, filtered by tenant, principal, kind and a time range in milliseconds since the epoch. The answer's `next` is the offset to go on from: keep it, and the next read picks up exactly there, also when nothing matched.

## The chain

Each record names the SHA-256 hash of the record before it. A record changed or removed on a node's disk breaks the chain at that point. `lotse audit verify` reads the whole log and prints either the number of records checked and the hash the chain starts from, or the offset where it breaks with both hashes, and then exits 1.

The chain shows that records were changed; it does not prove who wrote them. Keep a copy elsewhere (below) if you need that.

## Sending it to a SIEM

Nodes open no connections of their own. Two ways out:

- **Log lines:** every node writes each event it records at once as one line of JSON at `info` on the log target `lotse::audit`, changes on the metadata leader once the audit log took them. With systemd, `journalctl -u 'lotse@*'` shows them; any log shipper can forward them. A line may repeat after a failover; `meta_index` for changes and `node` with `node_seq` for the rest tell repeats apart.
- **Reading:** a forwarder signed in as a `cluster-auditor` calls `describe_audit` in a loop, keeping `next`.

A line looks like this (wrapped here):

```json
{"time_ms":1764590400000,"node":1,"kind":"change","principal":"user:alice","mechanism":"scram",
 "group":null,"tenant":"payments","action":"create_stream","resource":"orders","before":"",
 "after":"{\"partitions\":6}","outcome":null,"peer":"","count":1,"meta_index":4711,"node_seq":null}
```

## Watching it

| Metric | Meaning |
| --- | --- |
| `lotse_audit_events_total{kind}` | events the node recorded, by kind |
| `lotse_audit_dropped_total` | events the node had to drop |
| `lotse_audit_pump_lag` | on the metadata leader: metadata changes not yet in the audit log |

A `lotse_audit_pump_lag` that keeps growing means the audit group has no leader or cannot be reached; see [Monitoring](monitoring.md).
