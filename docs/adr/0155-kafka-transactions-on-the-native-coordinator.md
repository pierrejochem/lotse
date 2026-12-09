# 155. Kafka transactions on the native coordinator

- Status: Accepted
- Date: 2026-12-09

## Context

Kafka support ([ADR 0150](0150-kafka-clients-speak-to-lotse-through-listeners-in-the-node.md)) is built in five parts that ship together in 0.5.0. Parts 1 and 2 let a Kafka client produce, consume and join groups; part 3 lets a transactional producer work: `InitProducerId` with a transactional id, `AddPartitionsToTxn`, `AddOffsetsToTxn`, `TxnOffsetCommit` and `EndTxn`, with read_committed consumers seeing only committed data. The [Kafka protocol design](../superpowers/specs/2026-12-01-kafka-protocol-design.md) ("Transactions") asks for exactly these, with the server-side verification of KIP-890, which [ADR 0057](0057-partitions-verify-transactions-with-the-coordinator.md) already does.

Lotse has a transaction coordinator in the coordinator group ([ADR 0029](0029-transactions.md)). Its rule is simple: every `EndTxn` raises the producer's epoch, so a marker closes a transaction only of an older epoch, and a marker delivered twice never closes the next transaction. Kafka 4.4.0 has two transaction versions (`TransactionVersion.java`). Version 2 (KIP-890 part 2) is in force for a client when `EndTxn` is at version 5 or above, `AddPartitionsToTxn` at 4 or above (from a broker only), `Produce` at 12 or above and `TxnOffsetCommit` at 5 or above; the Java client turns it on from the finalized feature `transaction.version` of 2 or more. It matches ADR 0029: an epoch bump at every end, partitions added by the produce itself. Version 1 does not: `EndTxn` keeps the epoch, and a marker closes a transaction of the same epoch. Clients before Kafka 4.0 speak version 1, and librdkafka 2.12's changelog names no KIP-890 part 2 work, so it probably does too (not verifiable from source; the client test of this part passes either way). Both are served.

## Decision

**The Kafka requests run on the native coordinator, as the native request each maps to, with a `KafkaTxn` beside it that names the API and its version. Version 2 is native behaviour plus Kafka's tables. Version 1 keeps the epoch and numbers its decisions, so a marker carries which decision it belongs to.**

### Requests on the native coordinator

Each Kafka request is translated and runs on the coordinator group's leader against its applied state, as part 2's group requests do; any other node answers `NOT_COORDINATOR` (16) and the leader before it applied an entry of its term `COORDINATOR_LOAD_IN_PROGRESS` (14). Kafka's own refusals (`INVALID_PRODUCER_ID_MAPPING`, `PRODUCER_FENCED` against `INVALID_PRODUCER_EPOCH` by version, `INVALID_TRANSACTION_TIMEOUT`) are decided from the same applied state by one shared check, `txn_refusal`, before the native handler runs and mapped per dialect, so no native error code is added. Every request checks the transactional id itself, because `FindCoordinator` asks only for `DESCRIBE` (ADR 0154): `WRITE` on the transactional id (the producer role with the binding's prefix, [ADR 0062](0062-transactional-and-group-ids-live-in-a-tenant.md)) for all five, `READ` on the group for `AddOffsetsToTxn` and `TxnOffsetCommit`, `WRITE` on each topic for `AddPartitionsToTxn` and `READ` on each topic for `TxnOffsetCommit`; every refusal is audited as a denial in the listener's tenant.

### Version 2

Version 2 needs nothing new in the coordinator: every `EndTxn` raises the epoch, and the markers close only an older epoch. The additions are Kafka's `EndTxn` table (what a retried `EndTxn` is answered at each phase), the epoch limit of 32,766 (`Short.MAX_VALUE` less one; a Kafka client never sees an epoch above 32,767) and the rotation of the producer id when it is reached (at `InitProducerId` as Kafka's `prepareProducerIdRotation`: the id and epoch a client holds must be the current id, or the previous id with an exhausted epoch; the current epoch is raised and kept in `last_epoch`, a retry naming it gets the same id and epoch, anything else `PRODUCER_FENCED`), the id before it kept in `prev_producer_id` so a retried `EndTxn` of the rotating end is answered. Native ids keep their limit of 65,535; a native id above Kafka's is rotated by its first Kafka `InitProducerId`.

### Version 1

A version-1 `EndTxn` keeps the epoch (`same_epoch`) and raises the transactional id's count of decisions (`decisions`), which its markers carry (marker record version 1). The count never starts over, not at a new `InitProducerId` either, since a partition knows the last decision by producer id alone; `same_epoch` belongs to one decision and is cleared when the transaction moves on (added to again, aborted with a raised epoch, ended natively). The invariant: **a marker closes a transaction of its own epoch only with a decision newer than the last one the partition applied for the producer.** The leader checks it before it appends a marker and every replica when it applies one, the same way. A marker with a new decision is appended even when nothing is open, so a later copy finds the decision recorded; one of an older epoch than the producer's records nothing. A partition keeps that last decision per producer in its transaction state, so a marker delivered twice, by a retried `WriteTxnMarkers` on a new connection or from a log a new leader holds, never closes the next transaction at the same epoch. `last_epoch` keeps the epoch before the last `InitProducerId` bump, for a retried KIP-360 `InitProducerId`.

### Implicit adding

A version-2 produce adds its partition by itself. The partition's leader asks the coordinator with `VerifyTxn` (ADR 0057), now with the tag `add`, and adds the partition when the transaction is open or empty and the producer is current; it retries `CONCURRENT_TRANSACTIONS` every 20 ms, up to 100 ms apart, until the produce's timeout, as Kafka's `AddPartitionsToTxnManager` does with its defaults, so a batch never joins the transaction that is being decided and is refused with nothing written when time runs out.

### Offsets

`AddOffsetsToTxn` and `TxnOffsetCommit` use the native transactional offsets of ADR 0033: they wait in the transaction's state and take effect with its commit decision. `TxnOffsetCommit` is checked by the group's kind as part 2 checks `OffsetCommit` (ADR 0154): a classic generation, a KIP-848 epoch, no member fields taken as Kafka takes them. It is taken without a preceding `AddOffsetsToTxn` at every version, where Kafka's version 1 verification refuses it; Lotse holds the offsets in the coordinator itself, so nothing can hang.

### Minors from part 2

- **m1, fixed:** `propose_record` maps `ProposeError::TooLarge` to `MESSAGE_TOO_LARGE`, for transaction and group records alike. The window was 16 bytes below cluster version 0.5 and also at 0.5 with `max_batch_bytes` at its floor. A record refused for its form rather than its length (`Unwritten::BeforeKafka`) is no longer answered `MESSAGE_TOO_LARGE` by `AddPartitionsToTxn` and `AddOffsetsToTxn`, but `COORDINATOR_NOT_AVAILABLE`, which clients retry.
- **m2, a ruling:** group ids and transactional ids keep one prefix space with resource names in role bindings (ADR 0062): a producer binding on `orders` grants the transactional id `orders-tx` and the stream `orders-in` alike, a consumer binding grants group ids the same way. Kafka separates `TOPIC`, `GROUP` and `TRANSACTIONAL_ID`; Kafka ACLs in part 4 bring that separation where an operator wants it. If wrong: a binding field for the id kind, with a migration of existing bindings.

### Formats

These are written only from cluster version 0.5 ([ADR 0127](0127-rolling-upgrades-with-a-cluster-version-and-restart-turns.md)) and read either way; a test runs each with 0.4 in force.

- **Transaction record version 3** (`TxnState`): version 2's fields followed by `same_epoch` (one byte), `decisions` (`u64`), `prev_producer_id` (`u64`) and `last_epoch` (a flag byte, then a `u16` when set), all little-endian. A meta with none of the four set is written as version 2, so a node of 0.4 reads it; a meta with one set is not written at all before 0.5 (`coordinator::record` answers `Unwritten::BeforeKafka`, which a coordinator answers with a retriable code, never a panic). A meta whose applied state already has one was written under 0.5, which never goes back, so its next state is written as version 3 also by a coordinator whose metadata view still says 0.4 (`txn_record`). Versions 2 and 3 are read; version 2 reads with the defaults.
- **Coordinator snapshot version 4**: begins with the mark of version 3 and the version 4, then version 3's layout with every transaction in record version 3's fields. It is written only when some transaction has a Kafka field, otherwise as before (version 3 when the state holds Kafka groups, version 2 else); 2, 3 and 4 are read.
- **Marker record version 1**: key version 1; the value the coordinator epoch (`u32`) followed by the decision (`u64`), both little-endian, 12 bytes. Version 0 keeps its 4 bytes; a version-0 key with 12 bytes, a version-1 key with 4 or a higher version is malformed. `WriteTxnMarkers` carries the decision in tag 0 `decision` of each marker, absent for none. Kafka's control record (`to_kafka`) is the same for both versions. The SDKs read both.
- **The partition transaction state's decisions section**: after the aborted ranges, a count (`u32`) and per producer its id and last decision (two `u64`), written only when not empty, so a state without same-epoch decisions is written as before; read when present.

The last two exist only once a coordinator has decided with `same_epoch`, which record version 3 alone carries, so they follow the cluster version through it. `VerifyTxn`'s tag `add` is described with its task and follows the same rule.

## Consequences

- A Kafka transaction request is refused with `UNSUPPORTED_VERSION` (35) while 0.4 is in force and nothing is written, as part 2 refuses group requests; Kafka transactions ship with 0.5.
- A version-1 producer keeps Kafka's version-1 guarantee for data: a late batch of a finished transaction can join the next one at the same epoch, where its sequence still fits and the sequence checks do not refuse it, as in Kafka. Verification (ADR 0057) keeps it from opening a transaction the coordinator does not hold.
- Deviations from Kafka, each named with its cost in the plan's rulings and listed in the status: unknown transactional ids and other producer ids met while verifying a produce are answered `INVALID_TXN_STATE` (48) or `TRANSACTION_ABORTABLE` (120) rather than 49, since the native `VerifyTxn` answer carries one code for both (clients abort either way); `AddPartitionsToTxn` versions 4 and 5, which only brokers send, are refused with 31; `AddOffsetsToTxn` makes the transaction ongoing with no partitions, which the coordinator completes without markers as it does natively; the finalized feature `transaction.version` = 2 is advertised with epoch 1.
- Native clients see no change of behaviour: ADR 0029's rules stay, and no native error code is added.
- MCP: no tool and no SDK call, since nothing native is added; the SDKs only learn to read marker record version 1. A tool to list transactions comes with `DescribeTransactions` in part 4.
- Task 9 of the part completes this record with what verification against librdkafka found, including which `EndTxn` version it sends.
