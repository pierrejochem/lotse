# 150. Kafka clients speak to Lotse through listeners in the node

- Status: Accepted
- Date: 2026-12-01

## Context

Lotse is to be a drop-in replacement for Kafka and RabbitMQ: an application written for either points its existing client library at Lotse and works, with the same code and configuration apart from the bootstrap address. This is the first of the protocol projects (Kafka, then AMQP 0-9-1, RabbitMQ's operator surface, AMQP 1.0, MQTT, STOMP, RabbitMQ Streams, and the migrations from Kafka and RabbitMQ). The design is in [the Kafka protocol design](../superpowers/specs/2026-12-01-kafka-protocol-design.md); this record keeps the decisions and the reasons.

The two formats are close. Lotse encodes records as Kafka's v2 records are. Only the batch header differs: Lotse's is little-endian, carries a 64-bit Raft term and takes 65 bytes; Kafka's is big-endian, carries a 32-bit leader epoch and takes 61 bytes. Both CRCs (CRC32C) cover the attributes to the end of the batch.

The other ways to serve Kafka clients cost more. Storing Kafka's format next to Lotse's puts two formats through the log, Raft, compaction, indexes, queues and every SDK. Making Kafka's format the only one needs a migration of every log, snapshot and SDK and squeezes the Raft term into 32 bits. A proxy process adds a network hop, sees neither ACLs nor advertised addresses, and cannot keep Kafka's idempotence and transaction guarantees.

## Decision

**Kafka listeners run inside the node and serve through the same request handling as native clients. Produce and fetch rewrite the batch header and pass the record block through untouched; everything else (topics, groups, transactions, access, quotas, throttling, audit) maps onto what Lotse has. Kafka support ships in one release, 0.5.0, and stays switched off until its last part is merged.**

### Wire and translation

- The matched release is Apache Kafka 4.4.0: its message definitions generate the codecs, and `ApiVersions` lists the request versions that release serves (versions marked unstable left out), for the APIs Lotse answers. The classic group protocol, KIP-848 (`ConsumerGroupHeartbeat`, server-side `uniform` and `range` assignors) and share groups (KIP-932) are in; Kerberos, ZooKeeper, KRaft controller APIs, broker-to-broker requests and request versions older than 4.4.0 serves are not.
- Produce and fetch translate the batch header in the node: byte order, the 64-bit term to the 32-bit leader epoch and back, and the CRC arithmetically (a CRC32C over the same records under another header derives from the old CRC, the two headers and the block's length, without reading the block). The record block is not copied and not recompressed. gzip and snappy join zstd and lz4 as stored codecs, written only from cluster version 0.5 and read either way.
- The leader epoch a client sees is the Raft term, and `OffsetForLeaderEpoch` reads it from the log's terms.
- Kafka's answers where Lotse's native ones differ: `ListOffsets` for a time names the first record at or after it, as Kafka's does, where the native answer names that record's batch (ADR 0059), since a Kafka consumer that seeks there would read the older records before it; bytes left over after a request are not checked, as a Kafka broker does not check them, since librdkafka 2.12 writes the topics of a `Metadata` for every topic at v9+ as a 4-byte array count where the schema has a compact varint, and a reader of the schema, Kafka's too, takes null topics and AllowAutoTopicCreation false from it and leaves three bytes.

### Listeners and namespace

- A listener is bound to one tenant, by its own port or by a TLS server name on a shared port, so each tenant looks like a cluster of its own. Every node advertises its own address for the listener, as `advertised.listeners` does. TLS as everywhere (ADR 0037); plain TCP only on loopback.
- A Kafka topic is a stream of the listener's tenant, and native clients, Kafka clients and the console see the same data. Consumer group ids, committed offsets and transactional ids share one namespace with native ones per tenant. A topic that is missing is created when the client asks for it, per listener and on by default, if the principal may create it.
- Kafka topic configs map to Lotse settings where Lotse has one; others are stored and reported, so tools that set them do not fail. `max.message.bytes` (a per-topic batch limit up to a maximum in the cluster file) and `min.insync.replicas` (a leader that has not heard from that many voters within an election timeout answers `NOT_ENOUGH_REPLICAS` under `acks=all`) become real.
- The stored configs are part of the native surface too: native `CreateStream` and `AlterConfigs`, and so `lotse mcp`'s `alter_configs`, take and `DescribeConfigs` reports them. A topic's create is one metadata record with its settings, its own `segment.ms` and its stored configs (`CreateTopic`), and a change of a topic's configs is one record whatever it touches (`AlterTopic`), both written from cluster version 0.5: a create or change whose answer is lost or refused is either wholly there or not at all, and a stream never exists without what it was created with. So `segment.ms` is taken at creation from 0.5, which ADR 0146 refused only because it took a second record.
- Writes to an existing topic name it as the client did, by name or topic id, and the metadata leader resolves it from its own state (existence, visibility, and for an alter what the configs become), since Kafka's admin clients send consecutive requests to different brokers and a broker that has not applied a create must not call the new topic unknown.
- Fetches from a follower in the client's rack map to zone reads (ADR 0104, ADR 0141); `AddPartitionsToTxn` with the verification of KIP-890 matches ADR 0057.

### Authorization and sign-in

- Kafka ACLs are a second model, stored in the metadata group per tenant. A request passes if a role or an ACL allows it, and an ACL deny refuses even what a role allows, for every protocol. An ACL never grants managing ACLs or role bindings, and where neither allows, the request is refused: `allow.everyone.if.no.acl.found` never applies.
- Sign-in: SASL PLAIN over TLS only, checked against the stored SCRAM-SHA-512 credential; SCRAM-SHA-256 as a second credential stored from cluster version 0.5; SCRAM-SHA-512, OAUTHBEARER and mutual TLS as native clients have them.
- Before sign-in a connection reads only what Kafka's broker reads: frames of at most 512 KiB (Kafka's `sasl.server.max.receive.size`), and only the bodies of `ApiVersions`, `SaslHandshake` and `SaslAuthenticate`; any other request closes the connection with its body unread, and so does a longer frame. A connection signed in with a client certificate, or on a cluster that requires no sign-in, is signed in from the start. The wire decoder reserves room for an array by the bytes left in the frame, never by its count alone. So a client that has not signed in cannot make a node allocate more than it sent.
- Kafka's client quotas map onto the byte rates of ADR 0148, delegation tokens onto access tokens (ADR 0133), `ElectLeaders` onto pinned leaders (ADR 0065) and `AlterPartitionReassignments` onto `ReassignPartition` (ADR 0115). Every refusal carries Kafka's own error code.

### One release, behind a feature

- The work is five plans: the wire foundation with metadata, produce, fetch and topics; consumer groups; transactions; admin, ACLs, quotas, SCRAM-SHA-256, tokens and the codecs in the SDKs; share groups, the client test suites in CI, the guide and switching it on. They land on `main` as separate pull requests and ship together in 0.5.0, with the client suites green.
- Until the last, `lotse-node` takes a `[kafka]` section only when built with the cargo feature `kafka`, which is off by default; without it a cluster file with a Kafka listener is refused. The guide does not mention Kafka before then, so no release in between offers half of it.
- New formats follow the cluster version (ADR 0127): `KAFKA_SINCE` is cluster version 0.5, and a test runs each format with 0.4 in force.

### Migration

Moving a running Kafka cluster to Lotse is a later project and works as MirrorMaker 2 does: a Lotse cluster follows the Kafka cluster live (topics, consumer groups, ACLs), translating committed offsets, and clients reconnect to Lotse at cutover. This project needs no offset mapping layer: Kafka clients see Lotse's own offsets, topic ids (derived stably from the stream's resource id, which is never reused (ADR 0100), so a topic created again under its name gets a new id) and Raft terms.

## Consequences

- One format on disk: the log, Raft, compaction, indexes, queues and the SDKs stay as they are, and Kafka clients cost a header rewrite on the hot path, not a re-encode.
- A resource has one access answer whichever protocol asks, because roles and ACLs are combined in one check; the access simulation has to cover both.
- Lotse's own offsets (Raft entries, queue state) show to Kafka clients as gaps in a topic's offsets, which Kafka clients accept after compaction; how is left to the build.
- The batch limit and its consequences (Raft log, snapshot chunks, the audit group) follow `max.message.bytes`; see below.
- Users set before cluster version 0.5 have no SCRAM-SHA-256 credential until their password is set again.
- MCP: this part adds no tools to `lotse mcp`; the ACL tools come with the fourth plan, in the same change as ACLs (AGENTS.md, conventions).

### Consequences: the batch limit

Added when `max.message.bytes` became real.

- The batch limit belongs to the cluster: `[cluster] max_batch_bytes`, 1,048,592 bytes by default (Kafka's default `max.message.bytes`, 1,048,588, plus the 4 bytes Lotse's header is longer). It is the same on every node, because each leader enforces its own file's value.
- It ranges from 1 MiB to 16,711,680 bytes: `MAX_FRAME` (16 MiB) less 64 KiB of headroom. An entry of the limit has to fit one node-link frame and one fetch answer, together with their framing; a limit of a whole frame would stall a group or drop a fetch.
- A fetch answer is capped the same way: what it carries stays within a frame less the headroom, less 128 bytes for each partition it names and 24 for each aborted transaction, whatever `max_bytes` the client asks for, as Kafka's broker keeps an answer within `fetch.max.bytes`. The first batch of an answer's first partition with data comes whole even when it is larger than that, so a reader always moves on (a batch is at most the limit, which fits); after it only whole batches within what is left. A reader asking for more gets the rest from its next fetch. A connection whose answer cannot be written closes, so a client connects again at once instead of waiting for its request timeout.
- It applies from cluster version 0.5. Before, a group keeps 1 MiB whatever the file says, because a node of the release before refuses a longer entry and would stop following its group.
- Readers (the log, recovery, followers, clients and SDKs) accept batches up to 16 MiB, whatever the limit in force. A limit lowered in the file must never make a stored batch look damaged. This is a protocol change for SDK implementers, whose parsers checked 1 MiB before (`sdk/PROTOCOL.md`).
- A batch over the limit is refused with the new native code `MESSAGE_TOO_LARGE` (37), which Kafka clients see as their 10. The leader checks only batches that are new to it, so a retry of a batch it already took is never refused.
- `max.message.bytes` exists on streams only, where it can lower the limit (counted as Kafka counts it, the batch's length less 4). Queues take the cluster's limit.
- The native clients and SDKs build batches of at most the default limit, 1,048,592 bytes, whatever the cluster allows, as Kafka's client keeps to its own `max.request.size`.

### Consequences: min.insync.replicas

Added when `min.insync.replicas` became real, and made to give Kafka's guarantee in a second step.

- **What is guaranteed.** For a produce with `acks=all` to a stream whose `min.insync.replicas` is N: the leader refuses the batch while fewer than N voters are in sync, and answers once the batch is committed and at least N voters, the leader included, hold it. If those copies do not come within the produce's timeout, the answer is `NOT_ENOUGH_REPLICAS_AFTER_APPEND`. Either way the batch is committed, at a Raft majority.
- **In sync** means the leader itself and every voter that answered it within an election timeout and held, within `follower_max_lag`, everything committed then. This is the ADR 0116 measure a leader already keeps, from samples of its commit index (ADR 0141); no second one was added. A voter that answers heartbeats but lags is not in sync. Learners never count. Kafka's `Metadata` reports these voters as the ISR when the node asked leads the partition. Any other node has no view of them and reports every voter; the leader's own answer is the one a client acts on.
- **Refusal.** A leader refuses a batch new to it through the gate a low disk uses, after the duplicate check, so a retry of a batch it took is never refused. It uses the existing native code `NOT_ENOUGH_REPLICAS` (5, retriable, until now never sent), which Kafka clients see as their 19. Clients retry it as they retry `STORAGE_FULL`.
- **Copies.** A voter holds a batch once its acknowledged index reaches the batch's last entry; the leader counts by what it persisted. With N at most a majority, commit already gives that many, so nothing waits longer; only N above a majority does. A batch committed without N copies within the timeout gets the new native code `NOT_ENOUGH_REPLICAS_AFTER_APPEND` (38, retriable), which Kafka clients see as their 20. It means written and committed on fewer copies than asked: the same batch sent again is a duplicate, which also waits for N copies and is then answered with its offset. Above a majority, a leader that loses leadership before it counted N copies answers 38 at once. Up to a majority, commit proves the copies, so even a node deposed since answers success with the offset: a 20 there would make a Kafka producer without idempotence write the batch twice. The idempotent native clients and the SDKs retry 38, and when time runs out fail with it and keep the batch's sequence as taken, also when the attempts after the one answered 38 were only refused (found by the Kafka simulation: a later `NOT_LEADER` until time ran out had freed the sequence, so the next batch was refused `OUT_OF_ORDER_SEQUENCE`, or with as many records taken for the written one); a client without a producer id does not retry it, since a retry would write the batch twice.
- **Joint membership changes.** Both counts use the voters of the incoming configuration: those copies stay once the change is done. A leader only in the outgoing set does not count itself; its refusals until it hands over are retriable.
- **acks.** As in Kafka, only `acks=all` asks for `min.insync.replicas`. A Kafka produce with `acks=0` or `acks=1` is neither refused nor held for copies; `acks=1` is still answered at a Raft majority, which is stronger than Kafka's answer once the leader wrote it. A native produce counts as `acks=all`: the native protocol has no acks setting. Under `acks=0` a batch written on too few copies is not a refusal, so the connection stays open.
- **The value** is 1 to the replication factor, refused above it when set. A replication factor lowered below it later is not refused: the stream then takes no new `acks=all` data until the value changes, as Kafka's broker answers `NOT_ENOUGH_REPLICAS` at produce time.

### Consequences: the describe requests

Added when Kafka's describe requests were answered (part 4).

- **No `lotse mcp` tool.** None of these requests adds a native request: `DescribeProducers`, `DescribeTransactions` and `ListTransactions` read a partition's producers and the coordinator's transactions, which no native request lists (`DescribeMetrics` counts only open transactions per partition, which `describe_stream` shows), and `DescribeLogDirs`, `DescribeTopicPartitions` and `ListConfigResources` answer what `describe_stream` (each partition's size and offsets), `node_metrics` (each node's disk) and `list_resources` already show an agent. A tool for a partition's producers or the coordinator's transactions would need a native request first; whether an operator wants one is the maintainer's to decide; until then no tool is planned.

- **Telemetry.** `GetTelemetrySubscriptions` and `PushTelemetry` (KIP-714) are answered when a client sends them (an instance id, a subscription that asks for no metrics, every push dropped) but left out of `ApiVersions`, as a Kafka broker leaves them out without a client-telemetry reporter: Lotse keeps no client metrics, so it does not invite clients to send any. A client with telemetry enabled therefore pushes nothing.
- **One log directory.** `DescribeLogDirs` names one directory per node, `/lotse`, with the size and free space of the volume that holds the node's data and each partition's bytes on that node, those below a logical log start (ADR 0161) included until retention removes them. A node keeps all its groups under one data directory; Kafka's `AlterReplicaLogDirs` is not answered.
- **A transaction's start.** The coordinator keeps no start time in its records. `DescribeTransactions` and `ListTransactions` give a start only while a transaction is ongoing, from when the coordinator's current leader first saw it so (a failover moves it later), and −1 in every other state, where Kafka keeps the start; a `ListTransactions` duration filter so lists ongoing transactions only.
- **Refusals on the Cluster resource.** `DescribeLogDirs` and `ListConfigResources` need an operation on Kafka's Cluster resource, the listener's tenant, which no native request stands for. Their refusal is audited as denied with the Kafka request's name as the action and `kafka-cluster:<operation>` as the resource, naming the ACL that denied it, if one did.
