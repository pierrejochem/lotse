# Kafka protocol, part 3: transactions — Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Kafka transactional producers work on Lotse, behind the `kafka` feature: `InitProducerId` with a transactional id, `AddPartitionsToTxn`, `AddOffsetsToTxn`, `TxnOffsetCommit` and `EndTxn` for clients on Kafka's transaction version 1 (librdkafka, Java clients before 4.0) and version 2 (KIP-890 part 2: implicit partition adding by produce, an epoch bump at every `EndTxn`), with Kafka 4.4.0's fencing and error codes, a check of the transactional id on every request, and read_committed consumers that see only committed data. Part 2's deferred minors m1 and m2 are settled.

**Architecture:** The native transaction coordinator in the coordinator group (ADR 0029, 0057) serves Kafka. Each Kafka request runs on the coordinator group's leader as the native request it maps to, with a `KafkaTxn` beside it that names the API and version; Kafka's own refusals (`INVALID_PRODUCER_ID_MAPPING`, `PRODUCER_FENCED` against `INVALID_PRODUCER_EPOCH` by version, `INVALID_TRANSACTION_TIMEOUT`) are decided from the same applied state by one shared check (`txn_refusal`) before the native handler runs, so no native error code is added. Version 2 maps onto what Lotse already does natively (every `EndTxn` raises the epoch, markers close only an older epoch). Version 1 keeps the epoch, so its markers close a transaction of the same epoch: each version-1 decision gets a number, the marker carries it (marker record version 1), and a partition closes a same-epoch transaction only with a decision newer than the last it applied for the producer, so a marker delivered twice never closes the next transaction. Implicit adding is a `VerifyTxn` that may add (ADR 0057 extended), which the partition leader retries on `CONCURRENT_TRANSACTIONS` as Kafka's broker does.

**Tech Stack:** Rust (workspace crates); the generated messages of `lotse-kafka` (Apache Kafka 4.4.0); Python `confluent-kafka` 2.12 (librdkafka) for the real-client test; the Java, C# and Node.js SDKs only to read the new marker version.

**Spec:** `docs/superpowers/specs/2026-12-01-kafka-protocol-design.md` (sections "One namespace", "Versions and features": "Transactions: `InitProducerId`, `AddPartitionsToTxn` (with the server-side verification of KIP-890, which matches ADR 0057), `AddOffsetsToTxn`, `TxnOffsetCommit`, `EndTxn`; read_committed fetch with aborted ranges"). Decisions it builds on: ADR 0029 (transactions), 0057 (verification), 0075 (queue acks in transactions), 0150 (Kafka listeners), 0154 (groups). Part 2's plan, `docs/superpowers/plans/2026-12-03-kafka-groups.md`, shows the structure.

Kafka behaviour was checked against Apache Kafka 4.4.0's source (tag `4.4.0`): `TransactionCoordinator.scala`, `TransactionMetadata.java`, `TransactionVersion.java`, `AddPartitionsToTxnManager.java`, `AddPartitionsToTxnConfig.java`, `TransactionStateManagerConfig.java`, `KafkaApis.scala` (the five handlers), `ReplicaManager.scala` (produce verification errors), `OffsetMetadataManager.java`, `ConsumerGroup.java`, `ClassicGroup.java`, the client's `TransactionManager.java`, and the vendored schemas. Not verifiable from source, and named where it matters: which transaction version librdkafka 2.12 speaks (its changelog names no KIP-890 part 2 work; this plan serves both versions and the client test passes either way), and the exact code `GroupCoordinatorService` answers a `TxnOffsetCommit` whose transaction verification fails (Task 6 rules on it).

## Global Constraints

- Everything in part 1's and part 2's Global Constraints that concerns this work holds: AGENTS.md rules, Kafka 4.4.0's definitions and `validVersions` (no `latestVersionUnstable` versions: `InitProducerId` stops at 5, version 6 is 2PC), Kafka's own error codes and numbers, the `kafka` feature off until part 5, the guide silent about Kafka, commits as `Pierre Jochem <pierrejochem@msn.com>` with no AI attribution or trailers, the brand voice.
- An API enters the `ApiVersions` table in the task that answers it. One exception, since the table lists a request's whole stable range: `EndTxn` enters with Task 4 (versions 0 to 4 answered) and its version 5 is answered in Task 5; no client picks version 5 before Task 5 advertises the finalized feature `transaction.version` = 2, which enters only then, with everything version 2 needs.
- New formats are written only from cluster version 0.5 (`version::KAFKA_SINCE`) and read either way; each has a test with 0.4 in force. In this plan: transaction record version 3, coordinator snapshot version 4, marker record version 1 (`TxnMarker` tag `decision`), the partition transaction state's decisions section, and `VerifyTxn`'s tag `add` (sent only from 0.5).
- Every Kafka transaction request is refused with `UNSUPPORTED_VERSION` (35) while 0.4 is in force, and nothing is written, as part 2 refuses group requests.
- Kafka's numbers used here: `transaction.max.timeout.ms` 900,000 (a timeout ≤ 0 or above it is `INVALID_TRANSACTION_TIMEOUT` 50); an epoch is exhausted at 32,766 (`Short.MAX_VALUE − 1`), and a Kafka client never sees an epoch above 32,767; `add.partitions.to.txn.retry.backoff.ms` 20 and `.max.ms` 100.
- Kafka's codes used here: `NOT_COORDINATOR` 16, `COORDINATOR_LOAD_IN_PROGRESS` 14, `NOT_ENOUGH_REPLICAS` 19, `GROUP_AUTHORIZATION_FAILED` 30, `CLUSTER_AUTHORIZATION_FAILED` 31, `INVALID_PRODUCER_EPOCH` 47, `INVALID_TXN_STATE` 48, `INVALID_PRODUCER_ID_MAPPING` 49, `INVALID_TRANSACTION_TIMEOUT` 50, `CONCURRENT_TRANSACTIONS` 51, `TRANSACTIONAL_ID_AUTHORIZATION_FAILED` 53, `OPERATION_NOT_ATTEMPTED` 55, `PRODUCER_FENCED` 90, `TRANSACTION_ABORTABLE` 120; each goes into `client/kafka.rs`'s `mod code` in the task that first answers it.
- Every request checks the transactional id itself, as `KafkaApis` does, because `FindCoordinator` only asks for `DESCRIBE` (ADR 0154): `WRITE` on the transactional id (the producer role with the binding's prefix, ADR 0062) for all five; `READ` on the group (consumer role) for `AddOffsetsToTxn` and `TxnOffsetCommit`; `WRITE` on each topic for `AddPartitionsToTxn`, `READ` on each topic for `TxnOffsetCommit`. No request in this part asks for `DESCRIBE` alone (`DescribeTransactions`, `ListTransactions` and `DescribeProducers` are part 4's admin). Every refusal is audited as a denial in the listener's tenant.
- A transaction request on any node but the coordinator group's leader is `NOT_COORDINATOR` (16); on the leader before it applied an entry of its term, `COORDINATOR_LOAD_IN_PROGRESS` (14), as for groups.
- Native clients see no change of behaviour; native transactions keep ADR 0029's rules (the epoch raised by every `EndTxn`, producer id rotation at 65,535). No native error code is added.
- MCP, the Rust client and the SDKs: no native feature appears, so no tool or call (ADR 0155 says so); the SDKs only learn to read marker record version 1, in Task 2, since their readers refuse a marker they cannot parse.

## Review Focus

1. A version-1 marker delivered twice (a retried `WriteTxnMarkers` on a new connection, or one already in a new partition leader's log) after the producer's next transaction, at the same epoch, has data in the partition: it must not close that transaction. (Tests in Task 2.)
2. A second producer instance with the same transactional id initialises while the first has a transaction open, and the coordinator's leader changes in between: the first instance's later produce, `AddPartitionsToTxn`, `TxnOffsetCommit` and `EndTxn` are all fenced, none of its data becomes visible, and the second instance commits. (Tests in Task 4 and the simulation in Task 8.)
3. A version-2 produce reaches a partition while the coordinator is still writing the previous transaction's markers: the partition leader retries `CONCURRENT_TRANSACTIONS` and the batch joins the new transaction once the old one completes, never the transaction being decided, and is refused with nothing written if the produce's timeout passes first. (Test in Task 5.)
4. A zombie consumer-transform-producer commits offsets in its transaction with a classic generation or KIP-848 epoch that is gone: refused (`ILLEGAL_GENERATION` below version 6, `STALE_MEMBER_EPOCH` from 6), so its transaction must abort; while a `TxnOffsetCommit` with no member fields is taken even while the group has members, as Kafka takes it. (Tests in Task 6.)
5. A transaction that its client abandons holds a read_committed consumer back only until the transaction timeout: the coordinator aborts it, the last stable offset moves past it, and the consumer reads on without the aborted records, also when the transaction's first batch lies in a segment that has since rolled. (Test in Task 7.)

---

### Task 1: The decision record and the coordinator formats

**Files:**
- Create: `docs/adr/0155-kafka-transactions-on-the-native-coordinator.md`; Modify: `docs/adr/README.md`, `docs/design.md` (German: "Transaktions-Koordinator" gains the two transaction versions, the "Kafka-Protokoll" section gains "Transaktionen"), `docs/status.md`
- Modify: `crates/lotse-server/src/coordinator.rs`, `crates/lotse-server/src/coordinator/tests.rs` (or the existing tests module), every caller of `coordinator::record` (`client/coord.rs`, `client/groups.rs`)

**Interfaces:**
- Produces in `coordinator.rs`:
  - `TxnMeta` gains `pub(crate) same_epoch: bool` (the decision kept the epoch: a version-1 `EndTxn`; its markers carry `decisions`), `pub(crate) decisions: u64` (how many same-epoch decisions this transactional id has had; rises by one with each), `pub(crate) prev_producer_id: u64` (0: none; the id before a version-2 rotation, for a retried `EndTxn`), `pub(crate) last_epoch: Option<u16>` (the epoch before the last `InitProducerId` bump, for a retried KIP-360 `InitProducerId`). All default for native writes.
  - `impl TxnMeta { pub(crate) fn has_kafka_fields(&self) -> bool }`.
  - `const VERSION_KAFKA: u8 = 3;` `pub(crate) fn record(txn_id: &str, meta: &TxnMeta, writes_kafka: bool) -> Option<Bytes>`: version 3 when `has_kafka_fields()`, version 2 otherwise; `None` for a meta with Kafka fields without `writes_kafka`, or one longer than a batch. Versions 2 and 3 are read; version 2 reads with defaults.
  - Coordinator snapshot version 4 (after `SNAPSHOT_MARK`, `const SNAPSHOT_TXN_KAFKA: u8 = 4`): version 3's layout with every transaction in record version 3's fields; written only when some meta `has_kafka_fields()`, else as today (version 3 or 2); 2, 3 and 4 are read.
- Produces: ADR 0155, which the later tasks cite and Task 9 completes with what verification found.

- [ ] **Step 1: Write the failing tests** in the coordinator's tests: `txn_record_version_3_round_trips_the_kafka_fields`, `txn_record_version_2_reads_with_defaults`, `a_native_meta_is_written_as_version_2_while_0_4_is_in_force`, `a_meta_with_kafka_fields_is_not_written_while_0_4_is_in_force` (`record(.., false)` is `None`), `coordinator_snapshot_version_4_round_trips_kafka_fields`, `coordinator_snapshot_versions_2_and_3_still_read`, `a_snapshot_without_kafka_fields_is_not_written_as_version_4`.
- [ ] **Step 2: Run**: `cargo test -p lotse-server --lib coordinator` → FAIL (fields missing).
- [ ] **Step 3: Implement** the fields and codecs; callers pass `writes_kafka(view, groups)` (part 2's helper in `client/groups.rs`).
- [ ] **Step 4: Write ADR 0155** from `template.md`. Context: spec "Transactions"; ADR 0029's epoch rule; Kafka 4.4.0's two transaction versions (`TransactionVersion.java`: version 2 when `EndTxn` ≥ 5, `AddPartitionsToTxn` ≥ 4 from a broker, `Produce` ≥ 12, `TxnOffsetCommit` ≥ 5; the Java client turns it on from the finalized feature `transaction.version` ≥ 2). Decision, one paragraph each: the Kafka requests on the native coordinator with `KafkaTxn` and the shared `txn_refusal`; version 2 as native behaviour plus Kafka's `EndTxn` table, epoch limit 32,766 and producer id rotation; version 1's same-epoch decisions and numbered markers, with the invariant "a marker closes a transaction of its own epoch only with a decision newer than the last one the partition applied for the producer"; implicit adding as `VerifyTxn` with `add`, retried every 20 ms up to 100 ms apart until the produce times out; `AddOffsetsToTxn` and `TxnOffsetCommit` on the native transactional offsets with part 2's commit check per group kind; the per-request authorization; m1 and m2 (see "Rulings"); the formats and their cluster version. Consequences: a version-1 producer keeps Kafka's version-1 guarantee for data (a late batch of a finished transaction can join the next one at the same epoch, where sequence checks do not refuse it, as in Kafka); deviations listed in the rulings; MCP: no tool, since nothing native is added (a tool to list transactions comes with `DescribeTransactions` in part 4). Index entry, German design text, status line ("Kafka, part 3" built, with the deviations).
- [ ] **Step 5: Run** → PASS; `cargo clippy -p lotse-server --all-targets -- -D warnings` clean.
- [ ] **Step 6: Commit** "Record Kafka's transaction fields in the coordinator group" (body: the formats from cluster version 0.5; ADR 0155).

### Task 2: Same-epoch markers with a decision number

The safety core of version 1. Invariant: *a marker closes a producer's open transaction in a partition only if its epoch is above the transaction's, or it carries a decision `d`, its epoch equals the transaction's, and `d` is above the last decision the partition applied for the producer.* Checked by the leader before it appends (`check_marker`) and by every replica when it applies (`TxnState::applied`), the same way.

**Files:**
- Modify: `crates/lotse-record/src/lib.rs`, its tests (marker record version 1)
- Modify: `crates/lotse-proto/src/messages.rs` (`TxnMarker` tag 0 `decision`), `crates/lotse-proto/examples/vectors.rs`, `sdk/conformance/*` (`make sdk-vectors`), `sdk/PROTOCOL.md`
- Modify: `crates/lotse-server/src/txns.rs`, `crates/lotse-server/src/txns/tests.rs`, `crates/lotse-server/src/replica.rs` (passing the decision), `crates/lotse-server/src/client.rs` (`write_markers`), `crates/lotse-server/src/client/coord.rs` (`MarkerJob`), `crates/lotse-server/src/node.rs` (`write_markers` job)
- Modify: `crates/lotse-kafka/src/batch.rs` (`to_kafka` reads either marker version)
- Modify: the SDK record readers: `sdk/java/src/main/java/dev/lotse/record/ControlBatches.java`, the C# and Node.js control batch readers in `sdk/csharp/src/Lotse.Record` and `sdk/node/src/record`, with their tests
- Test: `crates/lotse-server/src/txns/tests.rs`, `crates/lotse-server/src/client/tests.rs`

**Interfaces:**
- Consumes: Task 1's `TxnMeta::{same_epoch, decisions}`.
- Produces in `lotse-record`: `pub fn control_batch(producer_id: u64, producer_epoch: u16, marker: ControlType, coordinator_epoch: u32, decision: Option<u64>, timestamp: i64) -> Result<Bytes, Error>` (key version 1 and a 12-byte value, the coordinator epoch then the decision, both little-endian, when `decision` is `Some`; key version 0 and 4 bytes otherwise) and `pub fn marker_decision(batch: &Batch) -> Result<Option<u64>, Error>`; `Control::Marker` and `control_marker` read both versions; a version-0 key with 12 bytes or a version-1 key with 4 is malformed.
- Produces in `lotse-proto`: `TxnMarker { .., pub decision: Option<u64> }`, tag 0, absent for `None`.
- Produces in `txns.rs`: `TxnState` keeps `decisions: BTreeMap<u64, u64>` (producer → last applied decision); `check_marker(&self, producer_id: u64, epoch: u16, coordinator_epoch: u32, decision: Option<u64>) -> MarkerCheck`: `Append` when it closes (the invariant above), raises the epoch, or carries a decision above the last one (so the next copy finds it recorded); `Done` otherwise; `Covered` as today. `encode` appends the decisions section only when it is not empty; `restore` reads it when present.
- Produces in `coord.rs`: `MarkerJob { .., pub(crate) decision: Option<u64> }`, `Some(meta.decisions)` exactly when `meta.same_epoch`; the node's job puts it into each `TxnMarker`.

- [ ] **Step 1: Write the failing tests**:
  - `lotse-record`: `a_marker_with_a_decision_round_trips`, `a_marker_without_a_decision_is_version_0`, `a_marker_whose_value_does_not_fit_its_version_is_malformed`.
  - `txns/tests.rs`: `a_same_epoch_marker_with_a_new_decision_closes_the_open_transaction`, `a_same_epoch_marker_without_a_decision_closes_nothing` (today's rule kept), `a_same_epoch_marker_delivered_twice_does_not_close_the_next_transaction` (decision 1 closes transaction N at epoch 5; data of N+1 at epoch 5; the same marker again is `Done` and applying it leaves N+1 open and the last stable offset at N+1's first offset), `a_decision_marker_with_nothing_open_is_appended_once`, `an_older_epoch_marker_with_a_decision_is_done`, `the_decisions_section_round_trips_and_is_absent_without_decisions`, `replay_from_the_log_gives_the_same_decisions_as_applying`.
  - `client/tests.rs`: `a_retried_same_epoch_marker_on_a_new_leader_closes_nothing` (Review Focus 1: leader A appends the marker of decision 1 and the next transaction's data; leadership moves to B; `WriteTxnMarkers` with decision 1 again: answered as done, nothing appended, a read_committed fetch still stops at the open transaction).
  - Format gating: `a_marker_job_carries_no_decision_while_0_4_is_in_force` (a meta with `same_epoch` cannot exist then: `record` refuses it, Task 1; this test pins that the job reads the flag only from the meta).
  - SDKs: each reader's test `reads_a_version_1_marker` from the new conformance vector.
- [ ] **Step 2: Run**: `cargo test -p lotse-record marker`, `cargo test -p lotse-server --lib txns`, the client test → FAIL.
- [ ] **Step 3: Implement** the format, the rule in `check_marker` and `applied`, the tag, the job field, `to_kafka` (Kafka's control record still carries coordinator epoch 0 and no decision), the SDK readers; `make sdk-vectors` (only the new marker vector and `WriteTxnMarkers`' tag change in `git diff --stat sdk/conformance`).
- [ ] **Step 4: Run** → PASS; `make sdk-test` where the tools exist (otherwise CI). Mutation checks, each failing a test: (a) compare `d >= last` instead of `>`, (b) let a same-epoch marker close without a decision, (c) skip recording the decision on apply, (d) let `check_marker` answer `Done` for a new decision with nothing open.
- [ ] **Step 5: Run** the native transaction simulations, which must not notice: `LOTSE_SIM_SEEDS=500 cargo test -p lotse-server --release --test clients` → PASS.
- [ ] **Step 6: Commit** "Number same-epoch transaction decisions in their markers" (body: the invariant, ADR 0155; marker record version 1 from cluster version 0.5).

### Task 3: `InitProducerId` with a transactional id, and m1

**Files:**
- Create: `crates/lotse-server/src/client/kafka/txn.rs` (Kafka's transaction requests; this task `InitProducerId`)
- Modify: `crates/lotse-server/src/client/kafka/producer_id.rs` (a transactional id goes to `txn.rs`), `crates/lotse-server/src/client/kafka.rs` (`Then::Txn`, `mod code`), `crates/lotse-server/src/client/coord.rs`
- Test: `crates/lotse-server/src/client/coord.rs`'s tests (or `client/tests.rs`), `crates/lotse-server/tests/kafka.rs`

**Interfaces:**
- Consumes: Task 1's `TxnMeta` fields and `record(.., writes_kafka)`; part 2's `kafka_coordinator` and the coordinator checks.
- Produces in `coord.rs`:
  - `pub(crate) struct KafkaTxn { pub(crate) api_key: i16, pub(crate) version: i16 }` with `pub(crate) fn tv2(&self) -> bool` (`EndTxn` ≥ 5, `Produce` ≥ 12, `TxnOffsetCommit` ≥ 5; never for `AddPartitionsToTxn` ≤ 3, `AddOffsetsToTxn` or `InitProducerId`).
  - `pub(crate) enum TxnRefusal { UnknownId, OtherProducer, Fenced, Concurrent }`, `pub(crate) fn txn_refusal(meta: Option<&TxnMeta>, busy: bool, producer_id: u64, epoch: u16) -> Option<TxnRefusal>` (busy or a phase being decided: `Concurrent`, checked first as Kafka's `pendingTransitionInProgress`; none: `UnknownId`; another producer id: `OtherProducer`; another epoch: `Fenced`), `impl TxnRefusal { pub(crate) fn native(self) -> ErrorCode }` (`INVALID_TXN_STATE`, `PRODUCER_FENCED`, `PRODUCER_FENCED`, `CONCURRENT_TRANSACTIONS`). `add_partitions`, `add_offsets_to_txn` and `end_txn` use it for their native codes, unchanged in effect.
  - `pub(crate) const KAFKA_EPOCH_LIMIT: u16 = 32_766;`
  - `pub(crate) struct KafkaInit { pub(crate) txn: KafkaTxn, pub(crate) expected: Option<(u64, u16)> }`; `Clients::init_transactional(.., kafka: Option<KafkaInit>)` (native callers `None`). With `Some`: an epoch at or above `KAFKA_EPOCH_LIMIT` rotates to a new producer id (producer id 0 in the record, its index the id, epoch 0, `prev_producer_id` the old one), as Kafka's `prepareProducerIdRotation`; `expected` follows `prepareInitProducerIdTransit`: the current id, or the previous id with an exhausted epoch, else `PRODUCER_FENCED`; the current epoch bumps, `last_epoch` answers a retry with the current id and epoch, anything else is `PRODUCER_FENCED`.
- Produces in `txn.rs`: `pub(super) fn init_producer_id_txn<R: Runtime, S: StateMachine>(at: Translating<'_, R, S>, r: InitProducerIdRequest) -> Plan`; `pub(crate) struct KafkaTxnCall` (header, tenant, principal's request, `KafkaTxn`, the answer's context) run by `Clients::kafka_txn(&mut self, outbox: Arc<Outbox>, call: KafkaTxnCall, view: &ClusterView<'_>, groups: &mut Groups<R, S>)` on the coordinator's leader; `fn txn_code(native: ErrorCode, api_key: i16, version: i16) -> i16` (`PRODUCER_FENCED` → 90, or 47 for `InitProducerId` < 4, `AddPartitionsToTxn`, `AddOffsetsToTxn` and `EndTxn` < 2, and 47 always for `TxnOffsetCommit` (Task 6); `NOT_LEADER` → 16; the coordinator not yet loaded → 14; else `kafka_error`) and `fn refusal_code(r: TxnRefusal, api_key: i16, version: i16) -> i16` (`UnknownId` and `OtherProducer` → 49, `Fenced` through `txn_code`, `Concurrent` → 51).
- Produces: `InitProducerId` versions 0 to 5 with a transactional id: `WRITE` on it, else 53 (audited); an empty id, after the check, `INVALID_REQUEST` (42) as Kafka (part 1's reading of `""` as none goes); a timeout ≤ 0 or above 900,000 ms `INVALID_TRANSACTION_TIMEOUT` (50); `producer_id`/`producer_epoch` one −1 and not the other `INVALID_REQUEST`; an ongoing transaction aborted with a raised epoch and answered `CONCURRENT_TRANSACTIONS`, as natively; 0.4 in force `UNSUPPORTED_VERSION` and nothing written.
- Produces (m1): `propose_record` answers `ProposeError::TooLarge` with `MESSAGE_TOO_LARGE`, never `COORDINATOR_NOT_AVAILABLE`, for every coordinator record (transactions and groups).

- [ ] **Step 1: Write the failing tests**:
  - unit: `txn_refusal_orders_concurrent_before_unknown_and_fenced`, `kafka_init_rotates_the_producer_id_at_epoch_32766`, `kafka_init_with_the_expected_epoch_bumps_and_a_retry_gets_the_same_answer`, `kafka_init_with_another_producer_id_is_fenced`, `native_init_still_rotates_only_at_65535`.
  - `tests/kafka.rs`: `init_producer_id_with_a_transactional_id_answers_an_id_and_epoch_0`, `a_second_init_bumps_the_epoch`, `init_producer_id_needs_write_on_the_transactional_id` (a viewer, who may `FindCoordinator` for the id, gets 53, audited as denied), `a_producer_binding_on_a_prefix_covers_transactional_ids_under_it` (m2's ruling pinned: producer role on prefix `orders` allows `orders-tx`, a consumer-only binding on `orders` does not), `an_empty_transactional_id_is_invalid_request`, `a_transaction_timeout_above_900000_ms_is_refused`, `init_on_a_node_that_is_not_the_coordinator_answers_not_coordinator`, `init_with_an_open_transaction_aborts_it_and_answers_concurrent_transactions`, `kafka_transactions_while_0_4_is_in_force_are_refused_and_nothing_is_written`, `a_kafka_epoch_never_exceeds_32767` (a native id driven to epoch 40,000, then a Kafka `InitProducerId`: a new id, epoch 0).
  - m1: `a_coordinator_record_just_over_the_batch_limit_below_0_5_is_message_too_large` (0.4 in force, limit 1,048,576 bytes: a native `AddOffsetsToTxn` whose record is between 1,048,576 and 1,048,592 bytes → `MESSAGE_TOO_LARGE`, the transaction unchanged; the same for a group change record).
- [ ] **Step 2: Run** → FAIL.
- [ ] **Step 3: Implement**; the native `InitProducerRequest` carries what the native coordinator needs, `KafkaInit` the rest.
- [ ] **Step 4: Run** → PASS; `cargo test -p lotse-server` → PASS. Mutation checks: drop the transactional id check in `init_producer_id_txn` (the viewer test fails); rotate at 32,767 (the 32,766 test fails).
- [ ] **Step 5: Commit** "Answer Kafka's InitProducerId with a transactional id" (body: KIP-360 for transactional ids, the epoch limit; m1 fixed, the code was wrong).

### Task 4: `AddPartitionsToTxn` and `EndTxn` for transaction version 1

**Files:**
- Modify: `crates/lotse-server/src/client/kafka/txn.rs`, `crates/lotse-server/src/client/coord.rs`, `crates/lotse-kafka/src/frame.rs` (`AddPartitionsToTxn` 0–5, `EndTxn` 0–5 listed; version 5 of `EndTxn` answered in Task 5, see Step 3)
- Modify: `crates/lotse-kafka/src/testing.rs`, Create: `crates/lotse-kafka/src/testing/txn.rs` (a transactional producer, version 1 here)
- Test: `crates/lotse-server/tests/kafka.rs`

**Interfaces:**
- Consumes: Task 3's `KafkaTxn`, `txn_refusal`, `refusal_code`, `Clients::kafka_txn`; Task 2's markers.
- Produces in `coord.rs`: `Clients::end_txn(.., kafka: Option<KafkaTxn>)`. With version 1 (`!tv2()`), Kafka's `endTransactionWithTV1`: the epoch must equal the current one (`Fenced`), `Ongoing` becomes `PrepareCommit`/`PrepareAbort` at the same epoch with `same_epoch` set and `decisions` + 1; `CompleteCommit` + commit and `CompleteAbort` + abort answer `NONE`; the same decision being written answers 51; `Empty` and every mismatch `INVALID_TXN_STATE` (48). The answer has no producer id or epoch below version 5.
- Produces: `AddPartitionsToTxn` versions 0 to 3 from clients: `WRITE` on the transactional id (53 for every partition), then `WRITE` per topic: an unauthorized topic 29, an unknown one 3, and when any failed the rest `OPERATION_NOT_ATTEMPTED` (55) with nothing added, as `KafkaApis`; then `txn_refusal` (49, 90 or 47, 51), a phase being decided 51, already held answered at once; version 4 and 5, which only brokers send, `CLUSTER_AUTHORIZATION_FAILED` (31) at the top level, as Kafka answers a client without `CLUSTER_ACTION`.
- Produces in `lotse_kafka::testing::txn`: `pub enum TxnVersion { V1, V2 }`, `pub struct TxnProducer<R: Runtime>`, `impl<R: Runtime> TxnProducer<R> { pub async fn init(client: Client<R>, transactional_id: &str, timeout_ms: i32, version: TxnVersion) -> Result<Self, KafkaError>; pub async fn produce(&mut self, topic: &str, partition: i32, values: &[Bytes]) -> Result<i64, KafkaError>; pub async fn commit(&mut self) -> Result<(), KafkaError>; pub async fn abort(&mut self) -> Result<(), KafkaError>; pub fn producer(&self) -> (i64, i16) }` (V1: `AddPartitionsToTxn` v3 before a partition's first batch, `Produce` v11, `EndTxn` v4; it finds its coordinator with `FindCoordinator` key type 1 and follows `NOT_COORDINATOR`).

- [ ] **Step 1: Write the failing tests** (version 1 throughout):
  - `a_v1_transaction_commits_across_two_topics_and_a_read_committed_fetch_sees_both`
  - `a_v1_abort_hides_its_records_from_read_committed_and_lists_them_as_aborted`
  - `a_v1_producer_runs_ten_transactions_at_one_epoch` (the epoch `producer()` reports never changes; every commit visible)
  - `end_txn_v1_follows_kafkas_states` (`Empty` + commit 48; a retried commit after `CompleteCommit` `NONE`; abort after `CompleteCommit` 48; `EndTxn` v1 with an old epoch 47, v2 90)
  - `add_partitions_refuses_the_whole_request_when_one_topic_is_not_writable` (29, the others 55, the coordinator's state unchanged, audited)
  - `add_partitions_v4_from_a_client_is_cluster_authorization_failed`
  - `add_partitions_and_end_txn_need_write_on_the_transactional_id` (53 each, audited)
  - `add_partitions_with_an_unknown_producer_id_is_invalid_producer_id_mapping`
  - `an_older_instance_is_fenced_everywhere_after_a_coordinator_failover` (Review Focus 2: instance A opens a transaction and writes; instance B initialises, A's transaction is aborted; group 2's leadership moves; A's produce answers 47, its `AddPartitionsToTxn` 90, its `EndTxn` 90; B commits; a read_committed fetch shows only B's records)
- [ ] **Step 2: Run** → FAIL.
- [ ] **Step 3: Implement** the handlers, the version-1 path of `end_txn` and the testing producer. `EndTxn` v5 is listed now but answered `UNSUPPORTED_VERSION` until Task 5, which no client chooses before the feature is advertised there.
- [ ] **Step 4: Run** → PASS; `cargo test -p lotse-server` → PASS. Mutation checks: let a version-1 decision raise the epoch (the ten-transactions test fails); skip `decisions + 1` (Task 2's double-delivery test, driven through `end_txn`, fails); answer 55 partitions as added.
- [ ] **Step 5: Commit** "Serve Kafka transactions of version 1".

### Task 5: Transaction version 2: implicit adding and the epoch bump

**Files:**
- Modify: `crates/lotse-proto/src/messages.rs` (`VerifyTxnRequest` tag `add`, the next free tag; `make sdk-vectors`), `crates/lotse-server/src/client/coord.rs` (`verify_txn` with `add`, `end_txn` version 2), `crates/lotse-server/src/client/verify.rs` (the partition leader asks with `add` and retries), `crates/lotse-server/src/client.rs` (`Dialect::Translated` gains `txn_version: Option<i16>`, the Kafka produce's version when it has a transactional id)
- Modify: `crates/lotse-server/src/client/kafka/produce.rs` (version-dependent transaction codes), `crates/lotse-kafka/src/frame.rs` and `crates/lotse-server/src/kafka.rs` (the finalized feature in `ApiVersions`), `crates/lotse-kafka/src/testing/txn.rs` (V2)
- Test: `crates/lotse-server/src/client/tests.rs`, `crates/lotse-server/tests/kafka.rs`

**Interfaces:**
- Consumes: Tasks 3 and 4.
- Produces in `lotse-proto`: `VerifyTxnRequest { .., pub add: bool }`, absent when false; sent only while 0.5 is in force, so a node of the previous release never meets it.
- Produces in `coord.rs`: `verify_txn` with `add`: `txn_refusal` first; then for a partition the transaction does not hold, in `Empty`, `CompleteCommit`, `CompleteAbort` or `Ongoing` at the producer's id and epoch, one record adds it (`Ongoing`; the timeout counted from then) and the answer `NONE` follows its commit (`Then::Verified`); held already: `NONE` at once. `end_txn` with version 2 follows Kafka's table (TransactionCoordinator.scala, "Transaction V2"): `Ongoing` decides with epoch + 1; `Empty` + abort at the current epoch bumps the epoch (`PrepareAbort` with no partitions, completed at once) and answers it, + commit 48; `CompleteAbort` + abort and `CompleteCommit` + commit at epoch − 1 (a retry) answer `NONE` with the current id and epoch, at the current epoch abort bumps, commit 48; at an exhausted epoch (≥ 32,766) the decision rotates the producer id, and a retry with the previous id and epoch 32,766 is answered from `prev_producer_id`; the answer (v5) names the producer id and epoch.
- Produces in `verify.rs`: a transactional batch of a translated produce with `txn_version` ≥ 12 asks with `add`; `CONCURRENT_TRANSACTIONS` is asked again after 20 ms, doubling to at most 100 ms, until the produce's timeout, which answers it `REQUEST_TIMED_OUT` with nothing written (ADR 0057's rule).
- Produces in `produce.rs`: `fn produce_txn_code(native: ErrorCode, version: i16) -> i16`, used for refusals that come from verification: `INVALID_TXN_STATE` → 120 from version 11, else 48; `CONCURRENT_TRANSACTIONS` → 51 from version 12, else 19 (`NOT_ENOUGH_REPLICAS`, which older clients retry without a metadata refresh); `COORDINATOR_NOT_AVAILABLE` → 19; `PRODUCER_FENCED` → 47 as today.
- Produces in `frame.rs`: `pub const TRANSACTION_VERSION: i16 = 2;` and `pub fn features() -> (Vec<SupportedFeatureKey>, i64, Vec<FinalizedFeatureKey>)`: `transaction.version` supported 0 to 2, finalized 2 to 2, epoch 1 (constant until a feature level changes); `ApiVersions` v3+ answers carry it.
- Produces in testing: `TxnVersion::V2`: no `AddPartitionsToTxn`, `Produce` v12, `EndTxn` v5, the next transaction at the epoch `EndTxn` answered.

- [ ] **Step 1: Write the failing tests**:
  - client: `a_verify_with_add_adds_the_partition_once_written`, `a_verify_with_add_for_a_transaction_being_decided_is_retried_until_it_completes` (Review Focus 3: the produce arrives during `PrepareCommit` of transaction N; it is written into N+1 after `CompleteCommit`, and the read_committed view of N lacks it), `a_verify_with_add_that_outlasts_the_produce_timeout_writes_nothing`, `a_transactional_kafka_produce_v12_while_0_4_is_in_force_is_only_verified` (no `add`; refused 48 or 120, nothing written).
  - Kafka: `a_v2_transaction_commits_without_add_partitions_and_bumps_the_epoch`, `end_txn_v2_follows_kafkas_table` (each row above), `a_v2_producer_rotates_its_producer_id_at_epoch_32766`, `api_versions_names_transaction_version_2`, `produce_codes_follow_the_produce_version` (a transactional batch for a partition never added: v10 → 48, v11 → 120), `a_v1_and_a_v2_producer_of_one_transactional_id_in_turn_both_commit` (a client upgrade: a v1 transaction completes, the next instance runs v2).
- [ ] **Step 2: Run** → FAIL.
- [ ] **Step 3: Implement**; answer `EndTxn` v5; add the feature to the `ApiVersions` answer.
- [ ] **Step 4: Run** → PASS; `LOTSE_SIM_SEEDS=500 cargo test -p lotse-server --release --test clients` → PASS (native verification unchanged). Mutation checks: add the partition without a record (the "once written" test fails); stop retrying `CONCURRENT_TRANSACTIONS` (Review Focus 3's test fails); bump on `Empty` + commit.
- [ ] **Step 5: Commit** "Serve Kafka transactions of version 2".

### Task 6: `AddOffsetsToTxn` and `TxnOffsetCommit`

**Files:**
- Modify: `crates/lotse-server/src/client/kafka/txn.rs`, `crates/lotse-server/src/client/groups.rs` (`add_offsets_to_txn` takes a Kafka commit check instead of `check_owner`; `KafkaCommitter` gains `transactional: bool`), `crates/lotse-kafka/src/frame.rs` (`AddOffsetsToTxn` 0–4, `TxnOffsetCommit` 0–6), `crates/lotse-kafka/src/testing/txn.rs` (`send_offsets`)
- Test: `crates/lotse-server/tests/kafka.rs`

**Interfaces:**
- Consumes: part 2's `kafka_commit_check(key, by, tps, state, now)` and `KafkaCommitter`; the native `AddOffsetsToTxnRequest` and transactional offsets (ADR 0033).
- Produces: `AddOffsetsToTxn`: `WRITE` on the transactional id (53), `READ` on the group (30), then `txn_refusal` (49, 90 or 47 below version 2, 51); an `Empty` or completed transaction becomes `Ongoing` with no partitions, as Kafka's adding of the offsets partition makes it; an ongoing one answers `NONE` at once.
- Produces: `TxnOffsetCommit` versions 0 to 6, topics by name below 6 and by id from 6: `WRITE` on the transactional id (53 for all), `READ` on the group (30 for all), `READ` per topic (29), unknown 3 or 100 (from 6); metadata over 4,096 bytes 12 per partition; then `txn_refusal` (49, 47, 51: Kafka's group coordinator verifies the transaction first through `AddPartitionsToTxnManager`, which turns the coordinator's 90 into 47 for every verification it runs; how `GroupCoordinatorService` passes a retriable 51 on could not be verified from source, and Lotse answers 51, which clients retry); then `kafka_commit_check` with `transactional: true`, as Kafka's `validateTransactionalOffsetCommit`: no member fields (generation −1, empty member id, no instance id) are taken whatever the group holds; a classic member's id and generation (`ILLEGAL_GENERATION`, `UNKNOWN_MEMBER_ID`, `FENCED_INSTANCE_ID`), not refused in `CompletingRebalance`; a KIP-848 member's epoch (`STALE_MEMBER_EPOCH` from 6, `ILLEGAL_GENERATION` before, with part 2's ownership rule); a group that does not exist with generation ≥ 0 `GROUP_ID_NOT_FOUND` from 6, `ILLEGAL_GENERATION` before. The offsets go into the transaction (native `AddOffsetsToTxn`) and become the group's committed offsets at `PrepareCommit`, as natively; version 5 and later need no `AddOffsetsToTxn` first (version 2).
- Produces in testing: `TxnProducer::send_offsets(&mut self, group_id: &str, member: Option<(&str, i32)>, offsets: &[(&str, i32, i64)]) -> Result<(), KafkaError>` (`AddOffsetsToTxn` then `TxnOffsetCommit` v4 for V1; `TxnOffsetCommit` v5 alone for V2).

- [ ] **Step 1: Write the failing tests**:
  - `consume_transform_produce_commits_output_and_offsets_together` (a classic member reads, a transaction writes the output and commits the input's offsets; after commit `OffsetFetch` answers them and read_committed sees the output; after abort neither moved)
  - `txn_offset_commit_from_an_old_generation_is_illegal_generation` and `txn_offset_commit_v6_from_a_stale_kip_848_epoch_is_stale_member_epoch` (Review Focus 4; the committed offset unchanged after the abort)
  - `txn_offset_commit_without_member_fields_is_taken_while_the_group_has_members` (Review Focus 4)
  - `txn_offset_commit_v5_needs_no_add_offsets_to_txn`
  - `offset_fetch_with_require_stable_answers_unstable_while_a_transaction_holds_offsets` (part 2's rule, now reachable over Kafka)
  - `add_offsets_and_txn_offset_commit_need_write_on_the_transactional_id_and_read_on_the_group` (53 and 30, audited)
  - `txn_offset_commit_v6_names_topics_by_id`
- [ ] **Step 2: Run** → FAIL.
- [ ] **Step 3: Implement**; native `AddOffsetsToTxn` keeps `check_owner` for native callers.
- [ ] **Step 4: Run** → PASS; `cargo test -p lotse-server --test groups` → PASS. Mutation check: skip the generation comparison for transactional commits (the old-generation test fails).
- [ ] **Step 5: Commit** "Commit offsets in Kafka transactions".

### Task 7: read_committed over Kafka

Part 1 translates the native `Fetch` with its last stable offset and aborted ranges; nothing has yet driven it with Kafka transactions, version-1 markers or a transaction that times out.

**Files:**
- Modify: `crates/lotse-server/src/client/kafka/fetch.rs` (whatever the tests show), `crates/lotse-kafka/src/testing.rs` (`fetch_committed`)
- Test: `crates/lotse-server/tests/kafka.rs`

**Interfaces:**
- Produces in testing: `Client::fetch_committed(&mut self, topic: &str, partition: i32, offset: i64) -> Result<Vec<KafkaRecord>, KafkaError>`: `Fetch` with `isolation_level` 1, dropping each aborted transaction's batches from its first offset to its producer's abort marker and every control batch, as Kafka's consumer does.
- Produces: Kafka's `Fetch` with read_committed answers `last_stable_offset`, stops there, lists each aborted transaction (producer id, first offset) whose range meets the answer, and writes markers of both versions as Kafka control batches; read_uncommitted answers `aborted_transactions` null, as Kafka.

- [ ] **Step 1: Write the failing tests**:
  - `a_read_committed_fetch_stops_at_an_open_transaction_and_reads_on_after_its_commit`
  - `a_hanging_kafka_transaction_holds_the_lso_only_until_its_timeout` (Review Focus 5: a v1 producer opens a transaction with timeout 5,000 ms, writes, rolls the segment (`segment.ms`), and stops; read_committed waits at the transaction's first offset; after the timeout the coordinator aborts, the fetch reads past it, the records listed as aborted and dropped by `fetch_committed`)
  - `aborted_ranges_and_markers_of_both_versions_reach_a_kafka_reader` (a v1 abort, a v2 abort, a commit in one partition: `fetch_committed` returns only the commit's records)
  - `read_uncommitted_answers_no_aborted_transactions`
- [ ] **Step 2: Run** → FAIL or PASS; a test that passes at once is kept as a regression test, and the step notes which.
- [ ] **Step 3: Fix** what failed in `fetch.rs` or below.
- [ ] **Step 4: Run** → PASS; `cargo test -p lotse-server --test kafka` → PASS.
- [ ] **Step 5: Commit** "Read committed Kafka transactions over Kafka's Fetch".

### Task 8: Kafka transactions under faults

**Files:**
- Modify: `crates/lotse-server/tests/kafka.rs` (the simulation), `crates/lotse-kafka/src/testing/txn.rs`
- Modify: `.github/workflows/release.yml` (the new simulation in the `kafka-simulation` job's filter and in the general job's `--skip` list), `AGENTS.md` (the CI paragraph: fifteen simulations)

**Interfaces:**
- Consumes: `TxnProducer` (V1 and V2), `send_offsets`, `fetch_committed`, part 2's classic member.

- [ ] **Step 1: Write the simulation** `kafka_transactions_keep_kafka_s_guarantees_under_faults` (`check_seeds(10, ..)`): three nodes, two topics of 3 partitions; two version-1 and two version-2 transactional producers with their own ids, each running transactions of 1 to 4 batches over both topics, committing or aborting at random; a consume-transform-producer per version reading an input topic in a classic group and committing offsets in its transactions; a second instance of one transactional id started now and then (fencing); under the existing faults (crashes, partitions, message loss, leader transfers of the coordinator group and of the partitions). The oracle, written in the test:
  - (a) after the faults stop, a read_committed reader of every partition sees each transaction answered committed whole, none answered aborted, and each transaction whose outcome is unknown whole or not at all, across partitions and topics;
  - (b) no record of a fenced instance written after its fencing is visible;
  - (c) each input record appears in the transformed output exactly once among committed transactions up to the group's committed offset, and the committed offset never moves without its output;
  - (d) no read_committed answer ever returns a record of a transaction that was not then decided (each answer's records lie below a last stable offset that never passes an open transaction's first offset);
  - (e) every version-1 producer's epoch stays fixed between its fencings, and every version-2 producer's epoch rises by one per `EndTxn`.
  Count per run, printed with the seed: commits, aborts, fencings, timeouts, version-1 markers sent twice (the node's marker job counts a resend), coordinator failovers. Check with a quick statistic over 50 seeds that each is non-zero in most runs.
- [ ] **Step 2: Run** at depth: `LOTSE_SIM_SEEDS=500 cargo test -p lotse-server --release --test kafka kafka_transactions` → PASS (a failing seed is a bug until proven otherwise: reproduce with `LOTSE_SIM_SEED`, fix the code or the check and say which in the commit).
- [ ] **Step 3: Run** the release depth once: `LOTSE_SIM_SEEDS=5000 cargo test -p lotse-server --release --test kafka` → PASS; time it, and if the Kafka job's shards exceed the longest other job, raise its shard count (ADR 0131) in the same change.
- [ ] **Step 4: Commit** "Simulate Kafka transactions under faults".

### Task 9: Real Kafka transactional clients against real nodes

**Files:**
- Create: `tests/kafka-clients/test_transactions.py`; Modify: `tests/kafka-clients/run.sh` (runs it), `tests/kafka-clients/README.md`
- Modify: `docs/status.md`, `docs/crates.md`, `docs/testing.md`, `AGENTS.md` (map: `client/kafka/txn.rs`, `testing/txn.rs`, marker record version 1 in `lotse-record`, `txns.rs` decisions, `test_transactions.py`; current state: part 3), `docs/design.md`, ADR 0155 (anything verification changed)

- [ ] **Step 1: Write the tests** with confluent-kafka (librdkafka), each with its own transactional id and topics:
  - `test_commit_is_seen_by_read_committed` (`init_transactions`, `begin_transaction`, produce to 3 partitions, `commit_transaction`; a consumer with `isolation.level=read_committed` reads all of them)
  - `test_abort_is_never_seen` (an aborted transaction then a committed one: read_committed reads only the second; `read_uncommitted` reads both)
  - `test_consume_transform_produce_exactly_once` (a classic consumer reads an input topic, `send_offsets_to_transaction` with `consumer_group_metadata()`, commits; a second run after a crash between batches (a producer closed without commit) leaves each input value in the output exactly once, read with read_committed)
  - `test_older_producer_is_fenced` (two producers with one transactional id: after the second's `init_transactions`, the first's produce or commit raises a fatal error (`_FENCED` or `PRODUCER_FENCED`); the second commits)
  - `test_transaction_timeout_aborts` (`transaction.timeout.ms=5000`, produce, wait 8 s: `commit_transaction` raises; read_committed never sees the records; a new producer with the same id commits)
- [ ] **Step 2: Run**: `make kafka-clients-test` → PASS (fix the broker, never the test, where it disagrees with Kafka). Note in the commit which `EndTxn` version librdkafka sent (the node's debug log names each request's version), which settles the unverified point in this plan's header.
- [ ] **Step 3: Verify the whole branch**: `cargo fmt --all --check`; `cargo clippy --workspace --all-targets -- -D warnings`; `cargo clippy -p lotse-node --all-targets --features kafka -- -D warnings`; `cargo test --workspace`; `cargo test -p lotse-node --features kafka`; the client, group and Kafka simulations at 500 seeds (`LOTSE_SIM_SEEDS=500 cargo test -p lotse-server --release --test clients --test groups --test kafka`); `make sdk-test` where the tools exist, otherwise CI; `cd console/web && npm run api` leaves no diff.
- [ ] **Step 4: Update the docs**: status ("Kafka, part 3" built, the deviations from the rulings below, part 1's line about `COORDINATOR_NOT_AVAILABLE` for transactional ids goes, m2's ruling under access), crates, testing (the new simulation and suite), AGENTS map and current state, design (German). The guide stays silent.
- [ ] **Step 5: Commit** "Test Kafka transactions with librdkafka" and open the pull request "Kafka protocol, part 3: transactions" (body: what it adds, the listener still off until part 5, how it was verified, the two settled minors), with the release workflow dispatched on the branch.

---

## Rulings in this plan

Each was decided here; the cost is what changes if it proves wrong.

1. **Both transaction versions are served.** Version 1 is needed by librdkafka (no KIP-890 part 2 work in its changelog; unverified, Task 9 records what it sends) and by Java clients before 4.0. Cost if wrong (only version 2 needed): Task 2 and the version-1 paths of Task 4 were unnecessary; nothing breaks.
2. **Version 1 keeps the epoch and numbers its decisions** (marker record version 1, decisions in the partition's transaction state) rather than weakening ADR 0029's marker rule to Kafka's version-1 behaviour or rewriting a Kafka producer's epochs. A leader-side guard was rejected because a new leader would not know the last decision. Cost: one marker format, read by the SDKs in this part; if wrong, a later ADR removes the version.
3. **Kafka's refusals come from one shared check on the coordinator's state** (`txn_refusal`), mapped per dialect, instead of new native error codes (49 has no native twin). Cost if wrong: if a refusal must be decided after a write, native codes 43 and up are added with the SDKs' code tables.
4. **The Kafka epoch limit is 32,766, and only Kafka requests rotate there**; native ids keep 65,535. A native id above the limit is rotated by its first Kafka `InitProducerId`. Cost: none for native clients; a mixed id loses its producer id once.
5. **Unknown transactional ids and other producer ids met while verifying a produce are answered 48 or 120**, not 49 as Kafka's coordinator would through its broker, since the native `VerifyTxn` answer carries `INVALID_TXN_STATE` for both. Clients abort either way. Cost if wrong: a tag on the `VerifyTxn` answer.
6. **`TxnOffsetCommit` without `AddOffsetsToTxn` is taken at every version**, where Kafka's version 1 verification refuses it; Lotse holds transactional offsets in the coordinator itself, so nothing can hang. Cost: a client bug Kafka would surface is not surfaced.
7. **`AddOffsetsToTxn` makes the transaction `Ongoing` with no partitions**, as Kafka's offsets partition makes it; the coordinator completes such a transaction without markers, as natively.
8. **`AddPartitionsToTxn` 4 and 5 are refused with 31** at the top level: only brokers send them, and Lotse's brokers use `VerifyTxn`. Cost: none.
9. **The finalized feature `transaction.version` = 2 is advertised with epoch 1**, a constant until a feature level changes. Cost if a client compares epochs across brokers in another way: a per-cluster epoch from the metadata state.
10. **Kafka transaction requests are refused while 0.4 is in force** (35), as part 2's group requests: version 1 needs the new formats, and one rule is simpler than two. Cost: none; Kafka support ships with 0.5.
11. **m1, fixed:** `propose_record` maps `ProposeError::TooLarge` to `MESSAGE_TOO_LARGE`, for transaction and group records alike (Task 3). The window was 16 bytes below 0.5 (a batch limit of 1,048,576 against records built up to 1,048,592) and also at 0.5 with `max_batch_bytes` at its 1 MiB floor.
12. **m2, documented with a ruling:** group ids and transactional ids keep one prefix space with resource names in role bindings (ADR 0062): a producer binding on `orders` grants the transactional id `orders-tx` and the stream `orders-in` alike; a consumer binding grants group ids the same way. Kafka separates `TOPIC`, `GROUP` and `TRANSACTIONAL_ID`; Kafka ACLs in part 4 bring that separation where an operator wants it. Pinned by `a_producer_binding_on_a_prefix_covers_transactional_ids_under_it` (Task 3), recorded in ADR 0155 and the status. Cost if wrong: a binding field for the id kind, with a migration of existing bindings.
13. **A version-1 producer keeps Kafka's version-1 data guarantee**: a late batch of a finished transaction at the same epoch can join the next transaction where its sequence still fits, as in Kafka; verification (ADR 0057) keeps it from opening a transaction the coordinator does not hold. Stated in ADR 0155's consequences.
14. **Implicit adding is retried by the partition leader** every 20 ms to at most 100 ms apart, Kafka's defaults, until the produce's timeout; not configurable in this part. Cost: a setting later.
