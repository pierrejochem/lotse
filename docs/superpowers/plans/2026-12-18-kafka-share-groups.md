# Kafka protocol, part 5a: share groups — Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Kafka's share groups (KIP-932) work as Apache Kafka 4.4.0 answers them: `ShareGroupHeartbeat`, `ShareGroupDescribe`, `ShareFetch` (versions 1 to 2), `ShareAcknowledge` (1 to 2), `DescribeShareGroupOffsets`, `AlterShareGroupOffsets` and `DeleteShareGroupOffsets`, with Kafka's group configs, `read_uncommitted` and `read_committed`, and the dead-letter topic. All behind the `kafka` feature, off until part 5c.

**Architecture:** A share group is a third group kind, `share`, on the coordinator group's native group state (ADR 0154). Each (group, topic partition) has a `SharePartition` state machine free of I/O (`share/partition.rs`) that the data partition's leader holds in memory: offsets acquired with a lock timer, acknowledged, released, archived, with delivery counts. Only the settled state (start offset, state epoch and batches that are acknowledged, archived, available or archiving) is persisted, as one record in the coordinator group written through two internal requests, so a failover makes acquired records available again (at least once, as Kafka). Group configs are a new part of the metadata state. The Kafka requests translate onto these like parts 2 to 4: checked as Kafka checks them, then run in the listener's tenant as the signed-in principal.

**Tech Stack:** Rust (workspace crates); generated messages of `lotse-kafka` (Kafka 4.4.0, already generated, all share requests included); Kafka 4.4.0's source for reference under `core/src/main/java/kafka/server/share`, `server/src/main/java/org/apache/kafka/server/share`, `group-coordinator/.../modern/share` and `GroupConfig.java`.

**Spec:** `docs/superpowers/specs/2026-12-18-kafka-part-5-design.md` (decisions: share state, limits, group kind, dead-letter topic, isolation) and `docs/superpowers/specs/2026-12-01-kafka-protocol-design.md`. Plans 1 to 4 (`2026-12-01-kafka-foundation.md` to `2026-12-12-kafka-admin.md`) show the structure this builds on; ADR 0154 is the precedent for a group kind with its own machine, record and snapshot version. Start from `main` after pull request 184.

## Global Constraints

- Everything in the Global Constraints of parts 1 to 4 holds: AGENTS.md rules, Kafka 4.4.0's definitions and `validVersions`, Kafka's own error codes, the `kafka` feature off until part 5c, the guide silent about Kafka, commits as `Pierre Jochem <pierrejochem@msn.com>` with no AI attribution, no `HashMap`, no real clock outside `lotse-rt`.
- New formats are written only from cluster version 0.5 (`version::KAFKA_SINCE`) and read either way; each has a test with 0.4 in force. Here: the share-state record (internal control type 13), coordinator snapshot version 6 (the share states), the group record's kind value 2, group configs (metadata tag 53, snapshot section 30). A Kafka share request that would write one answers `UNSUPPORTED_VERSION` (35) while 0.4 is in force, or the retriable code on a node whose view may be behind (ADR 0164, `client::Version`), and writes nothing.
- Defaults are Kafka 4.4.0's: `share.record.lock.duration.ms` 30,000, `share.delivery.count.limit` 5, `share.partition.max.record.locks` 2,000, `share.session.timeout.ms`, `share.heartbeat.interval.ms`, `share.auto.offset.reset` latest, `share.isolation.level` read_uncommitted, `share.renew.acknowledge.enable`, `errors.deadletterqueue.topic.name` blank, `errors.deadletterqueue.copy.record.enable` false. Read each default and range from `GroupConfig.java` and `ShareGroupConfig.java` in Task 5.
- Acknowledge types are Kafka's: 1 accept (acknowledged), 2 release (available again, delivery count kept), 3 reject (archived), 4 renew; a gap is archived. A record delivered `share.delivery.count.limit` times and released or timed out again is archived (dead-lettered when the group has a topic).
- A principal needs what `KafkaApis` checks: `READ` on the group and `READ` on each topic for `ShareFetch`, `READ` on the group for `ShareAcknowledge`, and so on per request (Task 8). A name it may not describe answers 29 (ADR 0165). Every refusal is audited as a denial in the listener's tenant; every change is a `Change::Attributed` (ADR 0149).
- Native requests added here take the next free API keys: 83 `AlterGroupConfigs`, 84 `DescribeGroupConfigs`, 85 `ReadShareState` (internal), 86 `WriteShareState` (internal); `make sdk-vectors` after any message change.
- MCP follows the features (AGENTS.md): Task 20.

## Review Focus

1. A record acknowledged with accept and answered is never delivered again, also after the partition's leader changes or the coordinator's leader changes between the write and the answer. (Tasks 9 and 17.)
2. A record whose lock times out or is released is delivered again with the delivery count raised by one, and one that reaches the limit is archived and never delivered again. (Tasks 2 and 3.)
3. A member that leaves or whose session expires gives back what it holds; another member then gets it. (Task 10.)
4. Acknowledging part of a batch splits it, and acknowledging an offset the member does not hold is refused per offset with Kafka's code and changes nothing else. (Task 3.)
5. `read_committed` never delivers a record of an aborted or open transaction, and a stream whose offsets contain gaps (control batches, compaction) is acquired without delivering or hanging on the gap. (Task 12.)

---

### Task 1: The share-state control type

**Files:**
- Modify: `crates/lotse-record/src/lib.rs` (`InternalControl::ShareState` = control type 13 in `internal_control_batch` and `control`), `crates/lotse-record/src/tests.rs`

**Interfaces:**
- Produces: `lotse_record::InternalControl::ShareState`, read back as `Control::Internal(InternalControl::ShareState, payload)`.

- [ ] **Step 1: Write the failing test** `share_state_batch_round_trips_as_type_13` next to the `ClassicGroup` one at `tests.rs:597`: build with `internal_control_batch(InternalControl::ShareState, b"s")`, assert `control(&batch) == Some(Control::Internal(InternalControl::ShareState, "s"))` and that the key's type field reads 13.
- [ ] **Step 2:** Run `cargo test -p lotse-record share_state` — FAIL, variant missing.
- [ ] **Step 3:** Add the variant and the 13 arm in both directions.
- [ ] **Step 4:** Same command — PASS. **Step 5:** commit "Add the share-state control type".

### Task 2: The share partition state machine, acquiring

**Files:**
- Create: `crates/lotse-server/src/share.rs`, `crates/lotse-server/src/share/partition.rs`, `crates/lotse-server/src/share/tests.rs`
- Modify: `crates/lotse-server/src/lib.rs` (`mod share`)

**Interfaces:**
- Produces: `ShareConfig { lock_duration_ms: u32, delivery_limit: u16, max_record_locks: u32, isolation: Isolation, dlq: Option<DlqConfig> }`; `Isolation { ReadUncommitted, ReadCommitted }`; `BatchState { Available, Acquired, Acknowledged, Archived, Archiving }`; `Settled { start_offset: i64, state_epoch: i32, batches: Vec<StateBatch> }` with `StateBatch { first: i64, last: i64, delivery_count: u16, state: BatchState }` (only the four settled states); `SharePartition::new(config: ShareConfig, settled: Settled, leader_epoch: i32) -> SharePartition`; `SharePartition::acquire(&mut self, now_ms: u64, member: &str, fetched: &[Range], max_records: u32, mode: AcquireMode) -> Vec<Acquired>` where `Range { first: i64, last: i64 }`, `Acquired { first, last, delivery_count: u16 }`, `AcquireMode { BatchOptimized, RecordLimit }`; `next_fetch_offset(&self) -> i64`; `fn settled(&self) -> Settled`.

Behaviour follows `SharePartition.java` (`acquire`, `findNextFetchOffset`, `maybeUpdateReadGapWindow`): the start offset (SPSO) and end offset (SPEO), offsets below the start dropped, available records delivered before new ones, a fetch that covers records in flight returns only what is available, acquiring raises the delivery count, and no more than `max_record_locks` offsets are in flight (`INVALID_RECORD_STATE`-free: the fetch is just cut).

- [ ] **Step 1: Write failing tests** in `share/tests.rs`: `a_new_partition_acquires_what_is_fetched_from_the_start_offset`, `acquired_records_are_not_acquired_again`, `available_records_come_before_new_ones`, `the_in_flight_limit_cuts_a_fetch`, `batch_optimized_may_exceed_max_records_by_whole_batches_and_record_limit_may_not` (Kafka's `ShareAcquireMode`), `a_partition_rebuilt_from_settled_state_has_nothing_acquired` — each with explicit offsets and counts.
- [ ] **Step 2:** `cargo test -p lotse-server share::` — FAIL. **Step 3:** Implement with a `BTreeMap<i64, Batch>` of in-flight batches keyed by first offset; no I/O, no clock beyond `now_ms`. **Step 4:** PASS. **Step 5:** commit.

### Task 3: Acknowledging, releasing, timeouts and the delivery limit

**Files:** Modify `share/partition.rs`, `share/tests.rs`

**Interfaces:**
- Produces: `AckBatch { first: i64, last: i64, types: Vec<AckType> }` (one type for the whole range, or one per offset as Kafka's `AcknowledgementBatch.acknowledgeTypes`), `AckType { Gap, Accept, Release, Reject, Renew }`; `SharePartition::acknowledge(&mut self, now_ms, member: &str, batches: &[AckBatch]) -> Vec<AckOutcome>` with `AckOutcome { first, last, error: Option<ShareError> }`; `ShareError { InvalidRecordState, InvalidRequest, ... }` mapped to Kafka's 121 `INVALID_RECORD_STATE` and 42; `release_member(&mut self, member: &str)`; `tick(&mut self, now_ms: u64) -> Vec<Expired>`; `fn dirty(&self) -> bool` (settled state changed since the last `mark_persisted`), `mark_persisted(&mut self)`; `take_archiving(&mut self) -> Vec<Archive>` (for Task 16).

- [ ] **Step 1: Write failing tests:** `accept_makes_a_record_acknowledged_and_moves_the_start_offset`, `release_makes_it_available_with_the_same_delivery_count`, `reject_archives_it`, `a_partial_acknowledgement_splits_the_batch`, `an_offset_another_member_holds_is_refused_per_offset_and_nothing_else_changes`, `a_lock_that_runs_out_makes_the_record_available_and_the_next_acquire_raises_the_count`, `a_record_at_the_delivery_limit_is_archived_on_release_and_on_timeout`, `releasing_a_member_gives_back_only_its_records`, `renew_extends_the_lock_and_is_refused_when_disabled`.
- [ ] **Step 2:** FAIL. **Step 3:** Implement per `SharePartition.acknowledge`, `releaseAcquiredRecords` and the timeout handler (`AcquisitionLockTimerTask`); the timer is a sorted set of `(deadline, first offset)`, advanced by `tick`. **Step 4:** PASS. **Step 5:** commit.
- [ ] **Step 6: Mutation check** (AGENTS.md rule 5): make `acknowledge` ignore the member, then skip the delivery-limit archive; each must fail a test above. Record both in the commit message.

### Task 4: The share-state record and its form on disk

**Files:** Create `crates/lotse-server/src/share/record.rs`; modify `share.rs`, `share/tests.rs`

**Interfaces:**
- Produces: `ShareRecord::{Write { group: String, resource: u64, partition: u32, tenant incarnation fields as in `classic.rs`, leader_epoch: i32, settled: Settled }, Delete { group, resource: Option<u64> }}`, `fn share_batch(&ShareRecord) -> Result<Bytes, ShareError>` (internal control type 13), `fn parse_share(payload: &[u8]) -> Result<ShareRecord, ShareError>`; refused when the settled batches do not fit one batch limit (`MESSAGE_TOO_LARGE`-free: Task 9 splits by writing a smaller `Settled` after archiving).

- [ ] **Step 1: Write failing tests:** `a_share_record_round_trips`, `a_write_with_an_older_state_epoch_is_ignored_by_the_state`, `a_record_with_overlapping_batches_does_not_parse`, `strings_longer_than_u16_are_refused` (as `classic.rs`). **Step 2–5** as above; follow `classic.rs` for the encoding style and its limits.

### Task 5: Group configs in the metadata state

**Files:** Create `crates/lotse-server/src/kafka_configs/group.rs`; modify `crates/lotse-server/src/metadata.rs` (`Change::AlterGroupConfig` tag 53, `MetadataState::group_config(tenant, group)`, snapshot section 30), `crates/lotse-server/src/kafka_configs.rs`, `crates/lotse-server/src/metadata/tests.rs`

**Interfaces:**
- Produces: `GroupConfigs` per tenant and group id (`BTreeMap<String, String>` of set keys only); `kafka_configs::group::GROUP_CONFIGS` — every key of Kafka 4.4.0's `GroupConfig.java` with type, default, range and `valid values`; `fn validate(key: &str, value: &str) -> Result<(), GroupConfigError>`; `fn share_config(&GroupConfigs, &ClusterDefaults) -> ShareConfig`; cluster defaults from the cluster file's `[kafka]` section (`share_*` keys), as Kafka's `group.share.*` broker configs.

- [ ] **Step 1: Write failing tests:** `every_key_of_group_config_java_is_known` (list copied from the vendored source), `a_value_out_of_range_is_refused`, `share_config_takes_the_group_value_then_the_cluster_default_then_kafkas`, `group_configs_survive_a_snapshot`, `a_group_config_is_not_written_below_cluster_version_0_5`, `a_deleted_group_loses_its_configs_with_the_tenant_incarnation`.
- [ ] **Steps 2–5** as above; the audit change names the group and keys, never values of secret kind (none here).

### Task 6: Native group-config requests

**Files:** Modify `crates/lotse-proto/src/{lib.rs,messages.rs,tests.rs}` (keys 83 and 84), `crates/lotse-server/src/client/admin.rs` (or a new `client/group_configs.rs`), `crates/lotse-server/src/client/forward.rs` (`AlterGroupConfigs` forwardable, ADR 0152), `crates/lotse-client/src/lib.rs`, `crates/lotse-server/src/client/tests.rs`; then `make sdk-vectors`

**Interfaces:**
- Produces: `AlterGroupConfigsRequest { group: String, set: Vec<(String, String)>, delete: Vec<String>, validate_only: bool }`, `DescribeGroupConfigsRequest { groups: Vec<String> }` with the effective value and its source (group, cluster default, Kafka default); client calls `alter_group_configs` and `describe_group_configs`; role: tenant admin on the group's name for alter, consumer role or viewer for describe.

- [ ] **Step 1: Write failing tests** for the codec round trip, a tenant admin altering and a consumer refused (31-equivalent native code), `validate_only` writing nothing, and the forward to the metadata leader. **Steps 2–5**; run `make sdk-vectors` and commit the vectors.

### Task 7: Kafka's config requests for groups

**Files:** Modify `crates/lotse-server/src/client/kafka/topics.rs` (or a new `client/kafka/group_configs.rs`), `crates/lotse-kafka/src/frame.rs` (nothing: `DescribeConfigs`, `IncrementalAlterConfigs` already advertised), `crates/lotse-server/tests/kafka.rs`

**Interfaces:** Consumes Task 6. Produces: resource type 32 (`GROUP`) in `DescribeConfigs` (`DESCRIBE_CONFIGS` on the group), `IncrementalAlterConfigs` (`ALTER_CONFIGS` on the group; set and delete ops; `AlterConfigs` the legacy request answers `INVALID_REQUEST` for a group as Kafka does) and `ListConfigResources` (type 32 lists groups the principal may describe).

- [ ] **Step 1: Write failing tests** in `tests/kafka.rs`: `incremental_alter_configs_sets_a_share_group_config_and_describe_shows_its_source`, `an_unknown_group_config_key_is_invalid_config_40`, `a_value_out_of_range_is_invalid_config`, `validate_only_changes_nothing`, `a_principal_without_alter_configs_on_the_group_gets_30`. **Steps 2–5.**

### Task 8: The share group kind, `ShareGroupHeartbeat` and `ShareGroupDescribe`

**Files:** Modify `crates/lotse-server/src/groups.rs` (`GroupKind::Share` = 2, group record version 6 only if the kind byte needs it — keep version 5 if `to_u8` already carries kinds), `crates/lotse-server/src/client/groups.rs`, create `crates/lotse-server/src/client/kafka/share_groups.rs`, modify `client/kafka.rs` (dispatch and `ApiVersions` entries for keys 76 and 77), `crates/lotse-server/tests/kafka.rs`

**Interfaces:** Produces `GroupKind::Share`; the assignor `simple` (Kafka's `SimpleAssignor`: partitions spread over members, and a partition shared by several members only when there are more members than partitions; verify in `group-coordinator/.../assignor/`); `ShareGroupHeartbeat` checked like `ConsumerGroupHeartbeat` (same field checks, `UNSUPPORTED_ASSIGNOR` is not applicable: share heartbeats name none) and translated into the native `GroupHeartbeat` with a `KafkaMember` of kind Share; `ShareGroupDescribe` from the coordinator leader's state.

- [ ] **Step 1: Write failing tests:** `a_share_group_splits_partitions_with_the_simple_assignor`, `more_members_than_partitions_share_a_partition`, `a_heartbeat_with_epoch_minus_one_leaves`, `a_share_heartbeat_to_a_consumer_group_with_members_is_inconsistent_group_protocol_23_and_the_reverse` (both ways, members keep their partitions), `the_kind_changes_only_when_the_group_is_empty`, `share_group_describe_shows_members_assignments_and_the_epoch`, `read_on_the_group_and_describe_on_topics_are_checked`, `heartbeat_below_cluster_version_0_5_is_unsupported_version_35`.
- [ ] **Steps 2–5.** Authorization per `KafkaApis.handleShareGroupHeartbeat` (`READ` on the group; subscribed topics filtered by `DESCRIBE`).

### Task 9: Reading and writing settled share state

**Files:** Modify `crates/lotse-proto` (keys 85 and 86), `crates/lotse-server/src/coordinator.rs` (apply `InternalControl::ShareState`, snapshot version 6 with the share states), `crates/lotse-server/src/client/share_state.rs` (new: the two handlers), `client/forward.rs`; `crates/lotse-server/src/share.rs` (`ShareStates` in the coordinator state: `get(tenant, group, resource, partition)`), tests in `coordinator/tests.rs` and `client/tests.rs`

**Interfaces:** Produces `ReadShareStateRequest { group, resource, partition } -> { found: bool, state_epoch, start_offset, batches }` and `WriteShareStateRequest { group, resource, partition, leader_epoch, state_epoch, start_offset, batches }` answered after applied; both run only on the coordinator's leader that applied an entry of its term (`NOT_LEADER` otherwise), and only for a node of the cluster (internal, like `VerifyTxn`); a write with a lower `state_epoch` or `leader_epoch` than held answers `FENCED_STATE_EPOCH` and changes nothing; a write that does not fit the batch limit is refused `MESSAGE_TOO_LARGE`; `ShareStates::drop_group`, `drop_resource` for deletions.

- [ ] **Step 1: Write failing tests:** `a_written_state_is_read_back_after_a_leader_change`, `a_stale_leader_epoch_cannot_overwrite_a_newer_one`, `the_snapshot_keeps_share_states_and_version_5_snapshots_still_read`, `no_share_state_is_written_below_cluster_version_0_5`, `deleting_a_group_or_a_stream_removes_its_share_states`. **Steps 2–5.** Mutation: drop the epoch comparison; a test must fail.

### Task 10: The share partition runtime on the data partition's leader

**Files:** Create `crates/lotse-server/src/client/kafka/share.rs`; modify `client.rs` (a `SharePartitions` registry beside the other leader-local state), `node.rs` (tick, leader-change hooks)

**Interfaces:** Produces `SharePartitions` (`BTreeMap<(tenant, group, resource, partition), SharePartition>`), loaded by `ReadShareState` the first time a request needs it and only once the leader applied an entry of its term (before: `NOT_LEADER_OR_FOLLOWER` 6 retriable; load failing: `COORDINATOR_NOT_AVAILABLE` 15); dropped when the node stops leading; ticked every round with the runtime clock; a dirty partition persisted with `WriteShareState` before the answer that depends on it (acknowledge) and in the background for timeouts; members known from the group state (a member that left or whose session ended is released at the next round, `release_member`); `max_record_locks` and the config re-read when the group's configs change.

- [ ] **Step 1: Write failing tests** in `client/tests.rs` with the in-memory node driver: `a_new_leader_loads_state_before_it_serves`, `a_member_that_leaves_gives_its_records_back`, `locks_expire_on_the_runtimes_clock`, `a_failover_makes_acquired_records_available_again`. **Steps 2–5.**

### Task 11: `ShareFetch`

**Files:** Modify `client/kafka/share.rs`, `client/kafka.rs` (key 78 in `ApiVersions`, versions 1 to 2), `client/kafka/sessions.rs` (or a new `share_sessions.rs`), `crates/lotse-server/tests/kafka.rs`

**Interfaces:** Produces Kafka's share sessions (`ShareSessionEpoch` 0 opens, -1 closes, n continues; an epoch out of order `INVALID_SHARE_SESSION_EPOCH` 123, an unknown session `SHARE_SESSION_NOT_FOUND` 122, at most `group.share.max.share.sessions` per node, ADR 0150's session limits as the model); the fetch itself: for each named partition this node leads, read from `next_fetch_offset` (the leader's own `Replica` read, `to_kafka` translation), call `acquire`, answer the acquired ranges with `AcquiredRecords` (first, last, delivery count) and the batches; wait as a native fetch waits (`MaxWaitMs`, `MinBytes`); `MaxRecords`, `BatchSize`, `ShareAcquireMode` (v2); piggy-backed `AcknowledgementBatches` processed first (Task 12), their per-partition result in `AcknowledgeErrorCode`; the connection is the member's (member id checked against the group's state: `UNKNOWN_MEMBER_ID` 25, a member without the partition assigned `NOT_LEADER_OR_FOLLOWER`-free: Kafka lets any member of the group fetch any partition it names that is in the group's subscription, verify in `KafkaApis.handleShareFetchRequest`).

- [ ] **Step 1: Write failing tests:** `a_share_fetch_acquires_records_and_reports_delivery_counts`, `a_second_fetch_does_not_return_acquired_records`, `session_epochs_are_checked_122_123`, `fetch_waits_for_min_bytes_and_max_wait`, `a_fetch_from_a_follower_is_refused_not_leader_6`, `a_member_of_another_group_kind_is_refused`, `read_on_group_and_topic_is_checked_and_a_hidden_topic_is_29`. **Steps 2–5.**

### Task 12: `ShareAcknowledge`, isolation and gaps

**Files:** Modify `client/kafka/share.rs`, `client/kafka.rs` (key 79, versions 1 to 2), `crates/lotse-server/tests/kafka.rs`

**Interfaces:** Produces `ShareAcknowledge` (acknowledge batches by accept, release, reject, renew in v2; the answer persisted before it is sent; per-partition `ErrorCode` and per-offset `INVALID_RECORD_STATE` 121 from Task 3); `read_committed` in `ShareFetch`: reads stop at the partition's last stable offset (`Replica::last_stable_offset`), aborted batches and control batches become gaps that are acknowledged as `Gap` (archived) by the leader itself, so the start offset can move past them; stream gaps (compaction, control batches) the same way.

- [ ] **Step 1: Write failing tests:** `accept_is_persisted_before_the_answer`, `release_makes_a_record_available_to_another_member`, `an_unheld_offset_is_121_per_offset`, `a_closed_session_releases_what_it_holds`, `read_committed_skips_aborted_transactions_and_stops_at_the_last_stable_offset`, `a_gap_in_the_log_does_not_stall_the_partition`, `renew_is_refused_when_the_group_disables_it`. **Steps 2–5.**

### Task 13: Offsets requests

**Files:** Create `client/kafka/share_offsets.rs`; modify `client/kafka.rs` (keys 90, 91, 92), `share.rs`, tests in `tests/kafka.rs`

**Interfaces:** Produces `DescribeShareGroupOffsets` (the start offset of each requested partition from the settled state, for an empty group too; `READ`-free: `DESCRIBE` on the group), `AlterShareGroupOffsets` (only an empty group, `GROUP_NOT_EMPTY` 68; sets the start offset through `WriteShareState` with a raised state epoch, `READ` on the group and topics), `DeleteShareGroupOffsets` (an empty group, removes the partitions' states; `READ` on the group; the group is deleted when none is left? verify in `GroupCoordinatorService`), and `DeleteGroups` for a share group removes all its states, offsets and configs.

- [ ] Tests: `describe_offsets_of_an_unused_partition_is_the_auto_offset_reset_position`, `alter_offsets_needs_an_empty_group`, `delete_offsets_forgets_state`, `delete_groups_removes_a_share_group_with_its_state_and_configs`, `a_stream_deleted_and_created_again_starts_afresh`. Steps 2–5 as above.

### Task 14: Auto offset reset and a stream's lifecycle

**Files:** Modify `share/partition.rs`, `client/kafka/share.rs`, `client/records.rs`

**Interfaces:** Produces the first position of a partition without state: `latest` (the end a reader sees) or `earliest` (`Replica::log_start`) per `share.auto.offset.reset`, `by_duration:<ISO-8601>` as in `GroupConfig`; `DeleteRecords` or retention moving the log start past the start offset moves the start offset up and archives what fell below (`SharePartition.maybeUpdateStartOffset…`); a partition added to a stream starts with no state.

- [ ] Tests: `latest_starts_at_the_end`, `earliest_starts_at_the_log_start`, `by_duration_picks_the_first_record_at_or_after_now_minus_the_duration` (uses the segment index, `ListOffsets`' path), `delete_records_past_the_start_offset_moves_it`, `a_new_partition_is_picked_up_on_the_next_heartbeat`.

### Task 15: The dead-letter topic, writing

**Files:** Create `crates/lotse-server/src/share/dlq.rs`, `client/kafka/share_dlq.rs`; modify `share/partition.rs`, `client/publish.rs` (reuse its idempotent producer helpers)

**Interfaces:** Produces the flow of `DefaultShareGroupDLQManager` and `ShareGroupDLQStateManager`: a record that is rejected or reaches the delivery limit goes to `ARCHIVING` (persisted as a settled state), the leader writes one record to the topic named by `errors.deadletterqueue.topic.name` in the group's tenant with an idempotent producer of its own (headers `__dlq.errors.…` as in `ShareGroupDLQRecordParameter`; the original key and value only with `errors.deadletterqueue.copy.record.enable`), and on success moves the batch to `ARCHIVED` (persisted); a failed or lost write is retried (`ARCHIVING` stays), and after a failover the new leader finds `ARCHIVING` batches and resumes; the topic must exist and the group's principal need `WRITE`-free: the leader writes as the cluster, the check is at config time (`ALTER_CONFIGS` and the topic existing, as Kafka validates).

- [ ] **Step 1: Write failing tests:** `a_rejected_record_is_written_to_the_dlq_topic_with_headers_and_archived`, `copy_record_enable_copies_key_and_value`, `a_dlq_write_that_fails_is_retried_and_the_record_stays_archiving`, `a_new_leader_resumes_archiving_batches_without_a_duplicate_dlq_record` (the producer's idempotence plus the persisted state), `a_group_without_a_topic_just_archives`, `a_dlq_topic_that_does_not_exist_is_refused_at_config_time`. **Steps 2–5.** Mutation: archive before the DLQ write succeeds; a test must fail.

### Task 16: Quotas, throttling, audit, metrics

**Files:** Modify `client/kafka/share.rs`, `client/hold.rs` (share fetch bytes count as fetch bytes of the principal), `audit/changes.rs`, `client/stats.rs`, `ops.rs`

- [ ] Tests: `share_fetch_bytes_are_throttled_like_fetch_bytes`, `a_denied_share_fetch_is_audited_in_the_listeners_tenant`, `group_config_changes_are_audited_without_secrets`, `lotse_share_in_flight_records` and `lotse_share_archived_total` on `/metrics` and in `DescribeMetrics`.

### Task 17: The share groups simulation

**Files:** Create `crates/lotse-kafka/src/testing/share.rs` (feature `testing`: `ShareConsumer` finding its coordinator, heartbeating with the group's epoch, `ShareFetch` per leader with session epochs, `ShareAcknowledge`, following leader changes, `Config::share_isolation`); modify `crates/lotse-server/tests/kafka.rs` (`kafka_share_groups_simulation`), `docs/testing.md`, `.github/workflows/release.yml` (the simulation joins the sharded depth jobs, 3 shards as the other Kafka simulations, ADR 0131)

**Oracle (written in the test, never read from the code):** producers write known records, some in transactions that abort; consumers of one share group acknowledge with a seeded mix of accept, release and reject, and some crash without acknowledging; nodes crash and partition under the seeded faults. Afterwards: (1) every record offset that was accepted and answered is never delivered after the answer, (2) every committed record is eventually accepted or archived, none lost, (3) no record is delivered more than `share.delivery.count.limit` times plus the redeliveries a failover may cause (bounded by the number of failovers), (4) with `read_committed` no record of an aborted transaction is ever delivered, (5) a record reaching the limit appears in the DLQ topic exactly once, (6) a group's members never hold the same offset at the same time on the same leader term.

- [ ] Steps: write the test client with its own tests first (a single-node round trip), then the simulation at 5 seeds, then `LOTSE_SIM_SEEDS=500 cargo test -p lotse-server --release --test kafka kafka_share_groups_simulation`; fix causes, never the oracle; mutation-check the three safety rules (answer before persist, no member check on acknowledge, no epoch check on write) and record which test failed.

### Task 18: Cluster version 0.4 behaviour and the node behind

**Files:** Modify `client/kafka/share*.rs`, `client/tests/behind.rs`

- [ ] Tests: with 0.4 in force every share request that would write answers 35 and writes nothing, reads that need no new format (`ShareGroupDescribe` of nothing) work; on a node whose metadata view may be behind the retriable codes of ADR 0164 (`ShareGroupHeartbeat` 14, `ShareFetch` 6 and 15) and no record is written with a form that depends on the version.

### Task 19: The Rust client and the SDKs

**Files:** Modify `crates/lotse-client/src/lib.rs` (`describe_group_configs`, `alter_group_configs`), `sdk/java`, `sdk/csharp`, `sdk/node` (the same two calls), `sdk/PROTOCOL.md`, `sdk/conformance` by `make sdk-vectors`

- [ ] Tests: each SDK's codec test against the vectors and one real-node call where `LOTSE_BIN` is set; no share consumer in the SDKs (they speak the native protocol).

### Task 20: MCP tools

**Files:** Modify `crates/lotse-mcp/src/{look.rs,change.rs}`, `crates/lotse-mcp/tests/tools.rs`, `docs/guide/src/user/ai-agents.md` stays silent about Kafka

**Interfaces:** `describe_group_configs { group }` and `set_group_config { group, key, value }` (a change that can delete data needs `confirm`: lowering `share.delivery.count.limit` or setting `errors.deadletterqueue.topic.name` do not; none needs it), tool count 35 to 37; `delete_consumer_group` already covers a share group.

- [ ] Tests in `tests/tools.rs` against real nodes: set, describe with source, refused without the role, the tool list names both.

### Task 21: The console and the documentation

**Files:** Modify `console/web` (group list and detail show the kind `share`; no new page), `crates/lotse-console/src/cluster/{native.rs,demo.rs}`, `docs/adr/0166-kafka-share-groups.md` (copy `template.md`; Status Proposed; the decisions of the spec: state, limits, kind, DLQ, isolation, formats, keys 83 to 86), `docs/adr/README.md`, `docs/design.md` (German), `docs/status.md`, `docs/crates.md`, `docs/testing.md`, `AGENTS.md` (map and current state: part 5a built), `tests/kafka-clients/README.md` (share consumers have no librdkafka client: covered in 5b by the Java client)

- [ ] Steps: update each file in the same change; `cd console/web && npm run typecheck && npm test`; `cargo fmt --all`, `cargo clippy --workspace --all-targets -- -D warnings`, `cargo test --workspace`, the three Kafka simulations and the share simulation at 500 seeds; `make sdk-vectors-check`; commit and open the pull request through the REST API without attribution.

## Self-review notes

- Spec coverage: state (Tasks 2 to 4, 9, 10), limits (5 to 7), kind (8), DLQ (15), isolation (12), formats and cluster version (4, 5, 9, 18), requests 76 to 79 and 90 to 92 (8, 11, 12, 13), keys 80, 81, 82-style admin (7), ACLs and audit (8, 11, 16), simulation (17), MCP (20), docs (21). `ShareGroupDescribe` and group admin for the kind (8, 13).
- Known unknowns to settle while building, each by reading Kafka 4.4.0's source named in the task: the exact `SimpleAssignor` rules, the member check in `handleShareFetchRequest`, the DLQ headers and how `DeleteShareGroupOffsets` treats an emptied group. A task that finds a rule differing from its text follows Kafka and records a `Ruling:` in the ledger.
- Size: Tasks 2, 3, 10, 15 and 17 are each as large as a part 3 task and may be split by their reviewer.
