# Audit log — design

Status: draft for the maintainer's approval. Release 0.4.0, cluster version 0.4.

## Intent

An enterprise operator has to answer, months later and to someone outside the team: who changed this, who signed in, who was refused. Lotse records none of that today beyond logs that rotate away. The design document (Benutzergruppen, Audit-Log) and ADR 0020 already promise a replicated, hash-chained `__audit` stream read by auditors; this builds it.

## Decisions taken with the maintainer

1. **What is recorded:** every change to the metadata group (who, through which group, before and after), sign-ins, refused sign-ins, session and certificate revocations, and access denials. Reads of data (fetch, consume, publish) are not recorded in this cut.
2. **Where:** one replicated stream `__audit`, hash-chained, with its own retention. Nodes batch their sign-in and denial events each round. Every node also logs each event it records as a JSON line (tracing target `lotse::audit`).
3. **Readers:** a new seventh role, `cluster-auditor`: it reads the audit log and the cluster's metadata (users, bindings, limits, quotas, certificates, sessions, tokens), reads no data and changes nothing. Cluster admins read the audit log too.
4. **Protection:** nobody, cluster admins included, deletes, writes to or reconfigures `__audit` through the API. Its retention is set only in the cluster file (`[audit]`, 365 days by default). The hash chain shows a record changed or removed, and `lotse audit verify` checks it.
5. **Tenant view:** an admin of a whole tenant reads the events that name the tenant, through `DescribeAudit`, filtered by the node.
6. **SIEM:** JSON log lines plus `DescribeAudit` with a cursor; no outbound connections from nodes in this cut.

## Approaches considered for getting metadata changes into the log

- **A. The metadata leader appends an audit event after each change commits.** Simple, but a leader that crashes between the commit and the append loses the event, and a new leader cannot tell. Rejected: an audit log with silent holes fails its one job.
- **B. The metadata log is the source; a pump copies it (chosen).** Each metadata record carries who made it (principal, mechanism, the binding's group if any) from cluster version 0.4. The metadata leader copies applied records into `__audit` in index order, each audit record naming its metadata index; a new leader reads the last copied index from the tail of `__audit` and goes on from there, so every change is copied once. The metadata group trims its log only below the copied index (as streams never trim past the last stable offset), so nothing is trimmed before it is copied.
- **C. Write both in one Raft entry.** Two groups cannot commit atomically without a transaction per change; far more machinery for the same guarantee as B.

## The design

### The `__audit` group

- A fixed system group, id 3, placed and moved like the coordinator group (group 2): up to five voters, every node a learner of nothing extra. Created when the cluster version reaches 0.4; before that nothing is written and `DescribeAudit` answers `UNSUPPORTED_VERSION`.
- One partition. Records are batches in the ordinary batch format; each record is one event.
- Retention by age and size from `[audit] retention_days` (365) and `[audit] retention_bytes` (none). Not changeable at runtime; `AlterConfigs`, `DeleteResource`, `Produce`, `Publish` and `CreatePartitions` on `__audit` are refused for everyone with `UNAUTHORIZED` (it is not a resource of any tenant). The planner may move its replicas like any group's.

### The event

A record's value is a canonical encoding (the native codec, fixed field order) of:

| Field | Meaning |
| --- | --- |
| `time_ms` | The writer's clock (the metadata leader's apply time, or the node's time of the sign-in). |
| `node` | The node that saw it. |
| `kind` | `change`, `sign_in`, `sign_in_refused`, `denied`, `revoked`. |
| `principal` | Who, with mechanism (certificate, scram, oauth, token) and, for an IdP group grant, the group. |
| `tenant` | The tenant it concerns, empty for cluster-wide events. |
| `action` | For a change, the change's name (`create_stream`, `set_bindings`, `set_rate`, …); for a denial, the request's name. |
| `resource` | The name it concerns, if any. |
| `before`, `after` | For a change, the affected state before and after, as compact JSON; secrets never appear. |
| `outcome` | For refusals and denials, the error code. |
| `peer` | The client address, for sign-ins and denials. |
| `count` | How many identical denials or refused sign-ins this record stands for within one round (see below). |
| `meta_index` | For a change, its index in the metadata log. |
| `prev_hash` | SHA-256 of the previous record's canonical bytes, chained across batches and leaders. |

**Never recorded:** passwords, SCRAM credentials, token texts and hashes, private keys, signing requests' keys. `AlterUser` records that a credential was set, not the credential.

**Before and after:** the pump reads the metadata state before applying the change it copies (it applies in order, so it has it) and records the part the change touches: a setting's old value, a binding set's removed and added bindings, a limit's old and new value. Changes with no prior state (creates) have an empty `before`.

### Writing

- **Changes:** the pump on the metadata leader, as above. It writes with an idempotent producer of its own; a duplicate after a failover is recognised by `meta_index` at or below the last copied one and skipped.
- **Sign-ins, refusals, revocations, denials:** each node collects them in memory and writes one batch per round to the `__audit` leader through the internal `AppendAudit` request (key 75), with an idempotent producer per node. Identical denials (same principal, action, resource, outcome) and identical refused sign-ins (same principal or name, mechanism, peer, outcome) within one round fold into one record with `count`. A node keeps at most 10,000 pending events; beyond that it counts what it drops (`lotse_audit_dropped_total`) and records one `dropped` event with the count when it can write again. Events of a node that crashes before its round's write are lost; the JSON log line was written at once.
- **The chain:** only the `__audit` leader assigns `prev_hash`, when it appends; a new leader starts from the last record it has applied. The first record kept after trimming keeps its `prev_hash` as the anchor, so the chain verifies from wherever the log starts.

### Reading: `DescribeAudit` (key 74)

- Request: `from` (an offset; absent: the log start), `limit` (at most 1,000 records or 1 MiB), filters `tenant`, `principal`, `kind`, `since_ms`, `until_ms`.
- Answer: the matching events with their offsets and hashes, and `next` (the offset to continue from, past what was scanned, also when nothing matched) — a cursor a forwarder keeps.
- Who: cluster admins and cluster auditors see everything; an admin of a whole tenant sees the events whose `tenant` is theirs; anyone else gets `UNAUTHORIZED`. Served by the `__audit` leader, or a follower in the client's zone under the zone-read rules (ADR 0141).

### The role `cluster-auditor`

- Seventh role, wire value 6, bound like `cluster-viewer` (cluster-wide, no tenant). Grants: `DescribeAudit` in full; the metadata reads a cluster viewer has, plus `DescribeUsers`, `DescribeRoleBindings`, `DescribeCertificates`, `DescribeSessions` in full and `DescribeTokens` for everyone (never a token's text). No data reads, no changes. Binding it needs a cluster admin, and that binding is itself audited.
- Written only from cluster version 0.4.

### Verify

`lotse audit verify --config cluster.toml [--from OFFSET]` reads the log through `DescribeAudit` and checks every `prev_hash`, printing the first break (offset and both hashes) or the number of records checked and the anchor. The Rust client has `describe_audit` and `verify_audit`.

### Operator endpoint and logs

- Every event a node records is also logged at `info` as JSON on target `lotse::audit`, at once.
- `/metrics`: `lotse_audit_events_total{kind}`, `lotse_audit_dropped_total`, `lotse_audit_pump_lag` (metadata index minus copied index, on the metadata leader).

### Clients, MCP, console

- Rust client, Java, Kotlin, C# and Node.js SDKs: `describeAudit` and the role value; vectors for key 74.
- `lotse mcp`: `describe_audit` (look), filtered as the signed-in principal.
- Console: an *Audit* page for cluster admins and auditors (filters by tenant, principal, kind and time; each event's before and after), and an *Audit* tab on a tenant for its admins. The role appears wherever roles are bound.

## Goals, non-goals, anti-goals

- Goals: every metadata change appears exactly once, with who and before/after; sign-ins and denials appear, folded when repeated; the log survives a node's loss and an admin cannot shorten or edit it unnoticed through the API.
- Non-goals for this cut: data reads, break-glass elevation, a built-in syslog sink, signing the chain with a key (the chain shows edits; it does not prove who wrote).
- Anti-goals: an audit log that records secrets; one that a reconnect storm turns into a Raft write per attempt; one with holes after a failover.

## Testing

- A simulation (`tests/audit.rs`, in the release workflow at 5,000 seeds): metadata changes from several principals under crashes, partitions and leader changes; its oracle, written in the test, checks that every committed metadata change appears exactly once in `__audit`, in metadata order, with its principal, and that the chain verifies.
- Unit tests: canonical encoding and hashing, folding, the drop counter, before/after per change kind, the access rules for `DescribeAudit` and the role, refusal of every write to `__audit`, nothing written below cluster version 0.4.
- Mutation checks: skipping the trim hold, skipping duplicate detection by `meta_index`, a leader not chaining from the last record, and the tenant filter each make a test fail.

## Left to the builder

The names of the change kinds in `action`, the exact JSON shape of `before`/`after` per change, the console's layout within the brand rules, and how the pump batches records per round.
