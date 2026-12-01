# 149. An audit log in a replicated, hash-chained group

- Status: Accepted
- Date: 2026-12-01

## Context

An operator has to answer, months later and to someone outside the team: who changed this, who signed in, who was refused. Lotse kept none of that beyond node logs that rotate away. [ADR 0020](0020-console-user-groups-role-mapping-and-audit.md) promised a replicated, hash-chained `__audit` stream for auditors, forwarded to a SIEM; nothing built it.

The hard part is completeness. A metadata leader that appends an audit event after each change commits loses the event when it crashes in between, and a new leader cannot tell. Writing both in one entry needs a transaction per change across two Raft groups. An audit log with silent holes after a failover fails its one job.

Kafka has no audit log of its own (authorizer logs per broker, Confluent's audit log as a commercial add-on into a topic); RabbitMQ has the event exchange and the firehose, neither durable by default. Both leave the guarantee to the operator's log pipeline.

## Decision

**The metadata log is the source of every change; a pump on the metadata leader copies it, in index order, into a replicated audit group whose leader chains each record to the one before with SHA-256. Nodes add their sign-ins, refused sign-ins, revocations and denials, folded per round. Nobody writes to the audit log or changes its retention through the API.**

### The audit group

- A fixed group, `[audit]` in the cluster file: group 3 in the `lotse` binary, a voter group on every node like the coordinator group, placed and moved by the planner like it. Its name `__audit` is reserved: no tenant's resource may take it, and `Metadata` does not list it.
- It exists from a node's start and stays idle below cluster version 0.4 ([ADR 0127](0127-rolling-upgrades-with-a-cluster-version-and-restart-turns.md)), the first of release 0.4.0: nothing is written, and `DescribeAudit` answers `UNSUPPORTED_VERSION`.
- Retention by age and size only from `[audit] retention_days` (365 by default, 1 to 36,500) and `[audit] retention_bytes` (none by default). The group has no resource id, so `Produce`, `AlterConfigs`, `DeleteResource` and `CreatePartitions` cannot name it.

### The event

A record's value is a canonical encoding (fixed field order) of: `time_ms`, `node`, `kind` (`change`, `sign_in`, `sign_in_refused`, `denied`, `revoked`, `dropped`), the principal with its mechanism and, for a grant through an IdP group, the group, `tenant` (empty for cluster-wide events), `action` (a change's name such as `create_stream` or `set_bindings`, a denied request's name), `resource`, `before` and `after` (compact JSON, for changes), `outcome` (the error code of a refusal or denial), `peer` (the client address), `count` (how many identical events it stands for), `meta_index` (a change's index in the metadata log), `node_seq` (a node's own events, numbered), and `prev_hash`, the SHA-256 of the previous record.

Never recorded: passwords, SCRAM credentials, token texts and hashes, private keys. Setting a user's credential is recorded as set, not the credential.

### Changes: attributed, then copied

- From cluster version 0.4, every change a request makes is written as `Change::Attributed` (metadata tag 42): the acting principal, the affected state before the change as JSON, its tenant and the name it concerns, all read from the leader's applied state when it is proposed (a deleted resource is gone by the time it is copied), and the change itself. A change the node makes on its own (membership, quotas, disk) names `node:<id>`; a change proposed later than its request (a conditional delete waits for every partition's answer) carries who asked with it.
- A change of role bindings in a tenant shows in `before` only what the subject holds in that tenant: that tenant's admins read it (ADR 0039).
- The pump, on the metadata leader once it has applied an entry of its term, reads the applied records after the copied index, at most 256 at a time, describes each attributed one (`resource`, `tenant`, `after`, from the state at copy time), and sends them to the audit leader with the internal `AppendAudit` (key 75). Once the audit leader answers, the pump records how far it got with `Change::AuditCopied` (tag 43, kept in snapshot section 23). A new metadata leader goes on from the copied index, so every change is copied, and the audit leader drops a change whose `meta_index` is at or below the last one it holds, so a copy sent twice lands once.
- Only applied records are read: indexes are log offsets + 1, and the entry at offset `applied` may not be committed. An entry read early and lost in an election would appear in the audit log as a change that never happened.
- From 0.4 the metadata group trims its log only below the copied index, as streams never trim past the last stable offset: a change cannot be trimmed before it is copied, however long the audit group is down. Held below what it applied, the metadata group cuts at a snapshot it took when applying reached that segment boundary, as streams do, never at a snapshot of its state now, which would hold changes past its own index and have them applied twice by a replica that opens it.

### Node events

- A node records sign-ins (with mechanism) and refused sign-ins in its sessions, revoked connections where its connections end, and requests refused by access checks with the request's name and resource.
- Identical refused sign-ins and denials (same principal, action, resource, outcome, client host) within a round fold into one record with `count`. A node holds at most 10,000 events; beyond that it counts what it drops and records one `dropped` event with the count. A storm of bad passwords is one Raft write per node and round.
- Each node sends one `AppendAudit` a round with its events, at most 4 MiB, the rest in its next write, numbered from its start time in milliseconds shifted left by 20 bits, so numbers rise across restarts without being stored; a write that fails is sent again. A recorded event keeps at most 1 KiB of each field. The audit leader takes events only for the node that sends them, and drops numbers it holds; on plain TCP, where nodes prove no identity and reach each other as anonymous, it takes them from anonymous peers too. A node that crashes before its round's write loses those events; their log lines (below) were written at once.

### The chain

Only the audit leader assigns `prev_hash`. It keeps a copy of the chain per term and takes it, in a new term, only once it has applied everything its log holds, so the chain never forks. Events come off the wire, so their size is not trusted: a round that does not fit one batch (1 MiB) goes in several, and an event that would not fit one alone keeps its kind, who and when, with `before` and `after` replaced by a note that they were omitted. The first record kept after trimming keeps its `prev_hash`; the chain verifies from wherever the log starts. The chain shows a record changed or removed; it does not prove who wrote it (no signing key).

### Reading

- `DescribeAudit` (key 74), on the audit leader, never in the client's zone (audit reads are rare, and the zone reads' indexes cover the metadata and coordinator groups only), and only what it has applied: a record a leader holds but has not committed may be replaced after an election. From an offset, at most 1,000 records or 1 MiB, filtered by tenant, principal, kind and time; the answer holds each record with its offset and hashes and `next`, the offset to go on from, past what was scanned even when nothing matched: a cursor a forwarder keeps.
- Cluster admins and the new role `cluster-auditor` (wire value 6, cluster-wide, bindable only from 0.4) read every event; an admin of a whole tenant (binding prefix empty) reads the events of that tenant; anyone else gets `UNAUTHORIZED`. The auditor also reads users, role bindings and certificates, and sees sessions and tokens in full as a cluster viewer does (never a token's text); it reads no data and changes nothing.
- `lotse audit verify --config <file>` reads the whole log and checks every `prev_hash`, printing the first break or how many records it checked. The Rust client has `describe_audit` and `verify_audit`, every SDK `describeAudit` and `verifyAudit`, `lotse mcp` the tool `describe_audit`, the console an *Audit* page and a tenant's *Audit* tab.

### Logs and metrics

Every event a node records is logged at once as one JSON line at `info` on target `lotse::audit`, changes by the metadata leader once the audit leader took them. `/metrics` has `lotse_audit_events_total{kind}`, `lotse_audit_dropped_total` and, on the metadata leader, `lotse_audit_pump_lag` (metadata records applied and not yet copied, the record of the copy itself left out, so an idle cluster reads 0). Nodes open no connections to a SIEM: a forwarder reads the JSON lines or `DescribeAudit`.

### Not recorded in this cut

Reads of data (fetch, consume, publish), the break-glass elevation ADR 0020 describes, and a built-in syslog sink.

## Consequences

- Every committed change appears in the audit log exactly once, in metadata order, with who made it, across crashes, partitions and leader changes; a simulation in the release workflow checks it at 5,000 seeds with an oracle written in the test.
- An audit group that is down holds the metadata log back from trimming, the way an open transaction holds a stream: `lotse_audit_pump_lag` shows it.
- `before` is read when a change is proposed: two changes of the same thing racing within a round may show a `before` one change stale. The record still names the change.
- Every SDK, the console and `lotse mcp` gain a read; nothing in the data path changes.
