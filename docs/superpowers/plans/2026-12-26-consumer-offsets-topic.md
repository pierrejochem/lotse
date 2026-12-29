# `__consumer_offsets` Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Each tenant with a Kafka listener reads its committed offsets and group data from `__consumer_offsets` in Kafka 4.4.0's format.

**Architecture:** The coordinator state keeps a set of dirty keys, filled as records apply. The coordinator leader encodes each dirty key's current value (absent: a tombstone), writes it to the tenant's compacted stream `__consumer_offsets.<tenant>`, and records how far it got. Kafka listeners show that stream as `__consumer_offsets`.

**Tech Stack:** Rust; `lotse-kafka` for wire formats, `lotse-server` for state, copy job and listeners.

**Spec:** `docs/superpowers/specs/2026-12-26-consumer-offsets-topic-design.md`. Where this plan says "dirty key", the spec says "pending map": the value is read from the state when written.

## Global Constraints

- Written only from cluster version 0.5 (`KAFKA_SINCE`); read either way. A test runs with 0.4 in force.
- `AGENTS.md` rules: no real clock or `HashMap` above `lotse-rt`; safety rules mutation-checked; never weaken a check.
- Stream `__consumer_offsets.<tenant>`, `cleanup.policy=compact`, `[kafka] offsets_partitions` default 1, replication factor `min(3, active nodes)`.
- A commit or heartbeat never fails or waits for the copy.
- Commits by Pierre Jochem (author and committer), no AI trailers. No push or merge without approval.
- Env: `CARGO_TARGET_DIR=/home/claude/target-snap CARGO_PROFILE_DEV_DEBUG=line-tables-only CARGO_INCREMENTAL=0`.
- Starts after tasks 4–6 of the client-suites plan, on branch `consumer-offsets-topic`, rebased on `kafka-client-suites`.

## Review Focus

- Upgrade with groups already committed: every offset appears once the topic exists (Task 4).
- A tenant deleted and created again: the new topic holds nothing of the old incarnation (Task 4).
- A stream deleted while offsets for it are dirty: a tombstone or nothing is written, the copy goes on (Task 4).
- A regex subscription `.*` over Kafka: the topic is offered as internal and as `__consumer_offsets`, never under its internal name (Task 5).
- A group with so many partitions or members that a record exceeds the batch limit: it is skipped with a warning, the queue moves on (Task 4).

---

### Task 1: Record encodings

**Files:** Create `crates/lotse-kafka/src/offsets_topic.rs`, `crates/lotse-kafka/src/offsets_topic/tests.rs`.

**Produces:**
- `pub fn partition_of(group_id: &str, partitions: u32) -> u32`
- `pub fn offset_commit(group: &str, topic: &str, partition: i32, value: Option<OffsetValue<'_>>) -> (Bytes, Option<Bytes>)` with `OffsetValue { offset: i64, leader_epoch: i32, metadata: &str, commit_ms: i64 }` (key version 1, value version 3; `None` is the tombstone).

- [ ] **Step 1: Failing tests**

```rust
assert_eq!(partition_of("a", 50), 47);
assert_eq!(partition_of("polygenelubricants", 50), 0); // Java hash is Integer.MIN_VALUE
let v = OffsetValue { offset: 5, leader_epoch: -1, metadata: "", commit_ms: 1000 };
let (k, v) = offset_commit("g", "t", 0, Some(v));
assert_eq!(&k[..], [0,1, 0,1,b'g', 0,1,b't', 0,0,0,0]);
assert_eq!(&v.unwrap()[..], [0,3, 0,0,0,0,0,0,0,5, 255,255,255,255, 0,0, 0,0,0,0,0,0,3,232]);
```

- [ ] **Step 2:** `cargo test -p lotse-kafka offsets_topic` — FAIL, not defined.
- [ ] **Step 3:** Implement; hash over UTF-16 units, `h = h*31 + c` wrapping.
- [ ] **Step 4:** Same command — PASS. Commit "Encode Kafka's offset records".

### Task 2: Dirty keys in the coordinator state

**Files:** Create `crates/lotse-server/src/offsets_topic.rs`; modify `coordinator.rs` (apply, snapshot), `groups.rs`, `lotse-record/src/lib.rs` (`InternalControl::OffsetsTopic` = 14).

**Produces:**
- `enum DirtyKey { Offset(OffsetKey), Classic(String), Consumer(String), Member(String, String) }` (strings are coordinator keys, `client/ids.rs`)
- `struct Dirty { seq: u64, time_ms: i64 }`, `DirtyState { tenants: BTreeMap<String, u64 /*incarnation*/>, keys: BTreeMap<DirtyKey, Dirty> }`
- `enum OffsetsRecord { Enable { tenant, incarnation }, Disable { tenant }, Copied { through: u64 } }`
- `CoordinatorState::dirty(&self) -> &DirtyState`

Rules: `seq` is the applying record's index; `Enable` queues every offset and group of that tenant and incarnation; keys of a tenant that is not enabled are never queued; `Copied` removes entries with `seq <= through`; `Disable` removes the tenant's entries. Sources: `GroupOffsets` (write and delete), transaction `PrepareCommit`, `GroupState`, `ClassicGroup`, `Forget`. The snapshot gets a new version only while a tenant is enabled. `time_ms` is the applying batch's timestamp; the coordinator's leader stamps these batches with its clock from 0.5 (`internal_control_batch` gets the timestamp as a parameter).

- [ ] **Step 1: Failing tests** in `coordinator.rs`: `a_commit_of_an_enabled_tenant_is_dirty`, `a_tenant_not_enabled_queues_nothing`, `enable_queues_what_exists`, `copied_keeps_what_changed_since` (commit at 5, commit again at 7, `Copied{through:6}` keeps it), `a_transaction_s_offsets_are_dirty_at_prepare_commit`, `a_deleted_offset_stays_dirty_as_a_key`, `the_snapshot_round_trips_and_is_unchanged_without_tenants`.
- [ ] **Step 2:** `cargo test -p lotse-server --lib coordinator` — FAIL.
- [ ] **Step 3:** Implement. **Step 4:** PASS. Commit "Track what the offsets topic has not been told".

### Task 3: The stream

**Files:** modify `node.rs` (`membership_pass`), `access.rs`, `client/admin.rs`, `lotse-server` and `lotse-node` config.

**Produces:** `pub(crate) const PREFIX: &str = "__consumer_offsets"`; `stream_name(tenant: &str) -> String`; `KafkaConfig::offsets_partitions: u32` (1 to 100).

The metadata leader creates the stream for each listener tenant that exists, from 0.5, if the name is free; otherwise it logs a warning once. For any client: create of a name starting with `PREFIX` is `INVALID_REQUEST`; produce, `DeleteRecords`, delete, `CreatePartitions` and config changes on it are refused. A node's own identity is exempt.

- [ ] **Step 1: Failing tests** in `tests/kafka.rs` and `tests/access.rs`: `the_offsets_stream_exists_for_a_listener_tenant`, `no_offsets_stream_before_0_5`, `a_client_cannot_create_write_or_delete_the_offsets_stream` (a cluster admin too).
- [ ] **Step 2:** run them — FAIL. **Step 3:** implement. **Step 4:** PASS. Commit "Create the offsets stream per Kafka tenant".

### Task 4: The copy

**Files:** Create `crates/lotse-server/src/offsets_topic/copy.rs`; modify `node.rs` (next to `audit_pump`).

**Consumes:** `DirtyState`, `OffsetsRecord`, `offset_commit`, `partition_of`, `stream_name`.

The coordinator leader, after applying an entry of its term: proposes `Enable` when a listener tenant's stream exists and it is not enabled with the current incarnation, `Disable` when tenant or stream is gone. One write at a time, at most 256 entries in `seq` order, then `Copied`. A client per term with `producer_name` `lotse-offsets-<tenant>`, writing with `produce_to` the stream's resource id, so a new leader fences the old one. A failed write retries; nothing else waits.

- [ ] **Step 1: Failing tests** in `tests/kafka.rs`: `a_commit_appears_in_the_offsets_stream`, `a_deleted_group_leaves_tombstones`, `commits_before_the_upgrade_are_copied`, `a_commit_succeeds_while_the_copy_cannot_be_written`, `a_recreated_tenant_s_stream_holds_nothing_old`, `a_record_too_large_is_skipped`.
- [ ] **Step 2:** FAIL. **Step 3:** implement. **Step 4:** PASS.
- [ ] **Step 5:** Mutations, each must fail a test: a producer without name; `Copied` removing regardless of `seq`; the tenant filter dropped. Commit "Copy committed offsets into the offsets stream".

### Task 5: The name on Kafka listeners

**Files:** Create `crates/lotse-server/src/client/kafka/names.rs`; modify every handler under `client/kafka/` that looks a stream up by name or writes a stream name.

**Produces:** `fn internal(tenant: &str, asked: &str) -> Cow<str>` (`__consumer_offsets` → internal name; an internal name asked directly → unknown), `fn shown(name: &str) -> &str`.

Call sites: `grep -rn "stream_by_id\|\.name\.clone()\|resolve(" crates/lotse-server/src/client/kafka*`. ACLs and roles are checked against the shown name. `is_internal` is true in `Metadata` and `DescribeTopicPartitions`.

- [ ] **Step 1: Failing test** `the_offsets_topic_has_kafka_s_name_in_every_answer`: with the test client, `Metadata` (all, by name, by id), `DescribeTopicPartitions`, `Fetch`, `ListOffsets`, a classic and a KIP-848 group with regex `.*`, `OffsetCommit` on it, `DescribeConfigs`, `DescribeProducers`, `DescribeLogDirs`; no answer contains `__consumer_offsets.`, and `Metadata` for `__consumer_offsets.<tenant>` answers `UNKNOWN_TOPIC_OR_PARTITION`.
- [ ] **Step 2:** FAIL. **Step 3:** implement. **Step 4:** PASS. Commit "Show the offsets stream under Kafka's name".

### Task 6: Group data

**Files:** modify `lotse-kafka/src/offsets_topic.rs`, `lotse-server/src/offsets_topic/copy.rs`.

**Produces:** `group_metadata` (key 2, value 3, not flexible) and `consumer_group_metadata`, `member_metadata`, `target_assignment_metadata`, `target_assignment_member`, `current_assignment` (keys 3, 5, 6, 7, 8; value 0, flexible), each `(Bytes, Option<Bytes>)`, fields in the order of `group-coordinator/src/main/resources/common/message/*.json` in Kafka 4.4.0.

Unkept fields: `MetadataHash` 0, `PreviousMemberEpoch` -1, timestamps the dirty entry's `time_ms`; no `PartitionMetadata` or regex records. Native groups write none. Tombstones: member records before the group's.

- [ ] **Step 1: Failing golden tests** per record, bytes written out from the schema; then `a_classic_group_s_generation_is_copied`, `a_kip_848_member_leaving_leaves_tombstones`.
- [ ] **Step 2:** FAIL. **Step 3:** implement. **Step 4:** PASS. Commit "Copy group data into the offsets stream".

### Task 7: Proof and documents

**Files:** `tests/kafka.rs` (simulation), `tests/kafka-suites/scripts.sh`, `tests/kafka-suites/franz.sh`, `docs/adr/0169-*.md` and index, `docs/design.md` (German), `AGENTS.md`, `docs/status.md`.

- [ ] **Step 1:** Simulation `the_offsets_topic_matches_the_coordinator`: commits, deletes, joins and leaves under faults; its own model of what was acknowledged; once quiet, the latest record per key equals the model and no tenant sees another's key.
- [ ] **Step 2:** `LOTSE_SIM_SEEDS=200 cargo test -p lotse-server --release --test kafka` — PASS.
- [ ] **Step 3:** `scripts.sh`: consume the topic with Kafka's offsets and group formatters; assert the group and topic names appear and no error line.
- [ ] **Step 4:** franz-go: run the three regex tests locally — PASS, none skipped.
- [ ] **Step 5:** ADR (copy, naming, one partition; no `mcp` tool and why), design, AGENTS.md. `cargo fmt --all --check`, clippy, `cargo test --workspace` — clean. Commit.
