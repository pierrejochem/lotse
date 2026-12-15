# Kafka protocol: design

Status: draft for approval. Date: 2026-12-01. Release: 0.5.0, cluster version 0.5.

## Intent and why

Lotse is to be a drop-in replacement for Kafka and RabbitMQ: an application written for either points its existing client at Lotse and works unchanged, with the same library, code and configuration apart from the bootstrap address. The maintainer chose the widest boundary: every protocol those brokers speak, plus live migration from Kafka. This document designs the first of those projects, the Kafka client protocol, and records the programme around it.

The test of success is that real Kafka clients and the tools built on them work against Lotse as they do against Apache Kafka, proven in CI with the clients' own libraries.

## The programme (decided)

Each is a project of its own, with its own design, plan and pull requests, in this order:

1. **Kafka client protocol** (this document).
2. AMQP 0-9-1 with RabbitMQ's extensions; a RabbitMQ virtual host is a Lotse tenant.
3. RabbitMQ's operator surface (management HTTP API, `rabbitmqctl`) and the metric names both systems' dashboards expect.
4. AMQP 1.0.
5. MQTT 3.1.1 and 5.
6. STOMP.
7. The RabbitMQ Streams protocol.
8. Kafka migration: a Lotse cluster follows a running Kafka cluster live (topics, consumer groups, ACLs) as MirrorMaker 2 does, translating committed offsets; clients reconnect to Lotse at cutover (decided). So this project needs no offset mapping layer: Lotse's own offsets, topic ids and Raft terms are what Kafka clients see.
9. RabbitMQ migration (proposed by the implementer, not yet confirmed): import definitions and move messages across.

## Goals

- Every request that current Kafka clients send works, as Apache Kafka answers it: Java `kafka-clients` (producer, consumer, admin), librdkafka (and what wraps it: confluent-kafka-python, -go, -dotnet, node-rdkafka), franz-go. Kafka Streams, Kafka Connect and the `kafka-*.sh` scripts work, being clients.
- The request versions of the newest Apache Kafka release when work starts, its `ApiVersions` table, including the consumer group protocol of KIP-848 and share groups (KIP-932).
- Idempotence and transactions with Kafka's guarantees, on Lotse's own coordinator.
- No client change but the bootstrap address.

## Non-goals (this project)

- Kerberos (SASL GSSAPI): a later step (decided).
- The other protocols and the migrations: later projects.
- ZooKeeper, KRaft controller APIs and broker-to-broker requests (`AlterPartition`, `Fetch` from a broker as a follower, `BrokerRegistration`, `Vote` and the rest): not client protocol; migration (project 8) decides what it needs.
- Kafka's metric names and JMX: project 3.
- Request versions older than the newest release still serves: Apache Kafka 4 dropped them too.

## Anti-goals

- A client that must be configured differently for Lotse than for Kafka (beyond the bootstrap address), or that sees topic names other than its own.
- A guarantee weaker than Kafka's for idempotence, transactions, ordering or committed offsets.
- Recompressing or re-encoding records on the hot path, or a second storage format.
- Anything a Kafka client can do that skips Lotse's access checks, quotas, throttling or audit log.

## Constraints

- AGENTS.md rules hold: nothing above `lotse-rt` touches the real world; no `HashMap`; simulations seeded and repeatable; every safety rule mutation-checked; a changed decision gets an ADR and the design document (German) follows.
- New formats (stored codecs gzip and snappy, ACL records, SCRAM-SHA-256 credentials, listener settings in the metadata state if any) are written only from cluster version 0.5 and read either way; tests run with 0.4 in force.
- MCP follows the features: ACL tools in `lotse mcp`.
- Licence: Apache Kafka's message definitions (`clients/src/main/resources/common/message/*.json`) are Apache-2.0 and may be used to generate codecs, with attribution.

## Approaches considered

1. **Translate the batch header at the edge, inside the node** (chosen). Kafka listeners in the node serve through the same request handling as native clients. Lotse's records are encoded as Kafka v2 records are; only the batch header differs (Lotse: little-endian, 64-bit Raft term, 65 bytes; Kafka: big-endian, 32-bit leader epoch, 61 bytes), and both CRCs cover attributes to the end. So produce and fetch rewrite the header, pass the record block through untouched and without a copy, and translate the CRC arithmetically (a CRC32C over the same records under a different header is derived from the old CRC, the two headers and the block's length, without reading the block). gzip and snappy become stored codecs, so nothing is recompressed. One format on disk; everything built so far applies.
2. Store Kafka's format next to Lotse's: no translation for Kafka clients, but two formats through the log, Raft, compaction, indexes, queues and every SDK.
3. Make Kafka's format Lotse's only one: one format, but a migration of every log, snapshot and SDK, and the Raft term squeezed into 32 bits.

A separate proxy process was ruled out: a network hop more, no view of ACLs or advertised addresses, and no way to keep Kafka's idempotence and transaction guarantees.

## Decided

### Listeners and tenants

- A Kafka listener is bound to one tenant, by its own port or by a TLS server name (SNI) on a shared port. Each tenant looks to Kafka clients like a cluster of its own.
- Every node advertises the listener's address for itself (per node: host and port, or the server name pattern), as Kafka's `advertised.listeners` does; `Metadata` and `FindCoordinator` answer with those.
- TLS as everywhere in Lotse (ADR 0037); plain TCP only on loopback.

### One namespace

- A Kafka topic is a Lotse stream of the listener's tenant. Kafka, native clients and the console see the same data; keys, values, headers and timestamps carry across both ways.
- Lotse queues and exchanges are not Kafka topics (the implementer's call: they are AMQP's, project 2).
- Kafka's topic id (UUID, used by newer `Fetch` and `Metadata`) is derived stably from the stream's resource id and incarnation.
- Consumer group ids, committed offsets and transactional ids share one namespace with native ones, per tenant (the implementer's call): a native reader resumes from offsets a Kafka consumer committed. A group is native, classic Kafka or KIP-848 at a time, and switches between the two Kafka kinds as Kafka allows.
- A Kafka listener creates a topic the client asks for when the topic is missing, as Kafka's `auto.create.topics.enable` does: a per-listener setting, on by default, with the tenant's defaults; the principal still needs the right to create it (the implementer's call).

### Versions and features

- The newest Apache Kafka release's `ApiVersions` table when work starts.
- Groups: the classic protocol (`JoinGroup`, `SyncGroup`, `Heartbeat`, `LeaveGroup`, client-side assignors with opaque metadata, static membership) and KIP-848 (`ConsumerGroupHeartbeat`, server-side `uniform` and `range` assignors), and share groups (KIP-932) on streams.
- Transactions: `InitProducerId`, `AddPartitionsToTxn` (with the server-side verification of KIP-890, which matches ADR 0057), `AddOffsetsToTxn`, `TxnOffsetCommit`, `EndTxn`; read_committed fetch with aborted ranges.
- Fetch sessions (KIP-227); fetch from a follower in the client's rack (KIP-392) maps to zone reads (ADR 0104, ADR 0141), a node's zone being its rack.
- `OffsetForLeaderEpoch` from the Raft log's terms; the leader epoch a client sees is the Raft term.

### Topic settings

- Kafka topic configs map to Lotse settings where Lotse has one (`retention.ms`, `retention.bytes`, `cleanup.policy`, `segment.ms`, `delete.retention.ms` among them); configs Lotse does not act on are stored and reported, so tools that set them do not fail.
- Two become real (the implementer's calls): `max.message.bytes`, a per-topic batch limit up to a maximum in the cluster file, since today's fixed 1 MiB would refuse batches Kafka takes at its own default (and the Raft log, snapshot chunks and the audit group follow the larger limit); and `min.insync.replicas`, so that with `acks=all` a leader that has not heard from that many voters within an election timeout answers `NOT_ENOUGH_REPLICAS`, as Kafka does.

### Authorization: Kafka ACLs as a second model

- Kafka ACLs (resource type, name, literal or prefixed pattern, principal, host, operation, allow or deny) are stored in the metadata group per tenant and checked with Kafka's rules.
- A request passes if a Lotse role or a Kafka ACL allows it; an ACL deny refuses even what a role allows. This holds for every protocol, so a resource has one answer.
- `CreateAcls`, `DescribeAcls` and `DeleteAcls` work as Kafka's; principals `User:<name>` and, for identity provider groups, `Group:<name>`.
- Only tenant and cluster admins manage ACLs; an ACL never grants managing ACLs or role bindings, so only roles make someone an admin. Kafka's Cluster resource is the listener's tenant. Where neither an ACL nor a role allows, the request is refused: Kafka's `allow.everyone.if.no.acl.found` never applies (the implementer's calls).
- The console and the audit log show ACLs next to role bindings; the access simulation covers roles and ACLs together.

### Sign-in

- SASL PLAIN (over TLS only), checked against the stored SCRAM-SHA-512 credential.
- SASL SCRAM-SHA-256: a second credential stored next to the first when a password is set (from cluster version 0.5); users set before have none until their password is set again.
- SASL SCRAM-SHA-512, OAUTHBEARER, and mutual TLS, as native clients have them.
- Kerberos later.

### Mapped onto what exists

- Kafka client quotas (`DescribeClientQuotas`, `AlterClientQuotas`) onto the byte rates of ADR 0148; `throttle_time_ms` from the same measurement.
- Delegation tokens onto access tokens (ADR 0133).
- `DescribeUserScramCredentials` and `AlterUserScramCredentials` onto users.
- `ElectLeaders` onto pinned leaders (ADR 0065); `AlterPartitionReassignments` onto `ReassignPartition` (ADR 0115).
- Every refusal uses Kafka's own error code, so client retries behave as against Kafka.

### Codecs

- gzip and snappy join zstd and lz4 as stored codecs (from cluster version 0.5). The native SDKs read them; where an SDK takes codecs as optional dependencies (ADR 0061, 0084, 0085), these two are optional too.

### Release

- Kafka support ships all at once, in one release (decided): produce and fetch, topics, classic and KIP-848 groups, share groups, transactions, admin, ACLs, quotas, SCRAM-SHA-256 and tokens together, with the client suites green.
- The work still lands on `main` in several pull requests. Until the last one, the node refuses a cluster file with a Kafka listener and the guide does not mention it, so no release in between offers half of it (the implementer's call).

## Left to the builder

- The exact Kafka release to match, and the code generator for the codecs (generated from Kafka's message JSON or hand-written against it).
- The CRC translation's arithmetic (CRC32C combination) and its test against real batches.
- How offsets that Lotse uses for its own batches (Raft entries, queue state) show to Kafka clients: as gaps, as Kafka clients see after compaction, or otherwise, as long as clients accept them.
- `DeleteRecords`: Lotse trims whole segments; a logical log start per partition is likely needed.
- How listener settings live in the cluster file and, if tenants come and go at runtime, in the metadata state.
- Which requests the newest release has that Lotse answers trivially (`GetTelemetrySubscriptions`, for example), and how.
- The split into pull requests (all within the one release). The implementer's proposal: wire foundation, metadata, produce and fetch, topics; then groups (classic, then KIP-848); then transactions; then admin, ACLs, quotas, SCRAM-SHA-256, tokens; then share groups.
- The CI suites: which client test suites run against Lotse and how (librdkafka's test suite and franz-go's integration tests accept an external broker; a Kafka Streams and a Kafka Connect run; `kafka-*.sh` smoke tests), and a simulation that drives the Kafka protocol under faults with an oracle for idempotence, transactions and committed offsets.
- MCP tools for ACLs, the console's ACL view and the guide page for Kafka clients.
