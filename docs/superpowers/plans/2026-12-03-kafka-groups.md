# Kafka protocol, part 2: consumer groups — Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Kafka consumers join groups on Lotse with the classic protocol and with KIP-848, commit and fetch offsets in the namespace native groups use, and Kafka's group admin requests work, all behind the `kafka` feature, plus the two part-1 fixes that must land before part 5.

**Architecture:** Groups stay in the coordinator group (group 2). A KIP-848 group is a native group (`GroupMeta`) marked as Kafka's: `ConsumerGroupHeartbeat` translates to the native heartbeat, which gains client-chosen member ids, a range assignor and the member details Kafka describes. A classic group gets a state machine of its own, free of I/O (`classic.rs`), driven by the coordinator leader: joins and syncs wait in memory, and each completed generation is persisted as one record, so a coordinator failover keeps the stable generation and members only rejoin from a rebalance in progress. Offsets are the native committed offsets, keyed by the tenant-scoped group id (ADR 0062), so a native reader resumes where a Kafka consumer committed.

**Tech Stack:** Rust (workspace crates); the generated messages of `lotse-kafka` (Apache Kafka 4.4.0); Python `confluent-kafka` 2.12 (librdkafka) for the real-client test.

**Spec:** `docs/superpowers/specs/2026-12-01-kafka-protocol-design.md` (sections "One namespace", "Versions and features"). Part 1's plan, `docs/superpowers/plans/2026-12-01-kafka-foundation.md`, shows the structure this plan builds on.

## Global Constraints

- Everything in part 1's Global Constraints holds: AGENTS.md rules, Kafka 4.4.0's definitions and `validVersions` (no `latestVersionUnstable` versions), Kafka's own error codes and numbers, the `kafka` feature off until part 5, the guide silent about Kafka, commits as `Pierre Jochem <pierrejochem@msn.com>` with no AI attribution, the brand voice.
- An API enters the `ApiVersions` table in the task that answers it (part 1's Task 3 ruling).
- New formats are written only from cluster version 0.5 (`version::KAFKA_SINCE`) and read either way; each has a test with 0.4 in force. In this plan: group record version 5, the classic group record (internal control type 11), coordinator snapshot version 3.
- Kafka's group defaults, unless this plan names a Lotse setting: `group.min.session.timeout.ms` 6,000, `group.max.session.timeout.ms` 1,800,000, `group.initial.rebalance.delay.ms` 3,000, `offset.metadata.max.bytes` 4,096, KIP-848 session timeout the node's `group_session_timeout` and heartbeat interval its `group_heartbeat_interval`.
- A group id is checked against the consumer role with the binding's prefix in the listener's tenant, as native group ids are (ADR 0062); a group or topic the principal may not see answers `GROUP_AUTHORIZATION_FAILED` (30) or `TOPIC_AUTHORIZATION_FAILED` (29) as Kafka does, and every refusal is audited as a denial.
- A group is native, classic or KIP-848 at a time (spec). It changes kind only while it has no members (the implementer's call: Kafka's behaviour with `group.consumer.migration.policy = disabled`; online migration is a known gap); otherwise the request is refused with `INCONSISTENT_GROUP_PROTOCOL` (23) and the group's members are untouched.
- Group ids that are empty, hold a NUL or exceed 32,767 bytes are refused with `INVALID_GROUP_ID` (24).
- Native group admin (`DeleteGroups`, `DeleteOffsets`) gets the Rust client and `lotse mcp` in this plan; the Java, Kotlin, C# and Node.js SDK calls come with plan 4, which carries the SDK work (the implementer's call).

## Review Focus

1. A coordinator failover during a classic rebalance: members waiting in `JoinGroup` or `SyncGroup` on the old leader get `NOT_COORDINATOR` (16), find the new coordinator and rejoin with their member ids; a member of the last stable generation that keeps heartbeating keeps its assignment until the rebalance completes. (Test in Task 6.)
2. A classic member that never rejoins a rebalance is dropped once the rebalance timeout passes, and the others complete the generation without it, never waiting longer. (Test in Task 4.)
3. A commit from a member that was fenced (a classic generation that is gone, a KIP-848 member that no longer holds the partition) is refused with `ILLEGAL_GENERATION` (22), `UNKNOWN_MEMBER_ID` (25) or `STALE_MEMBER_EPOCH` (113), so a zombie never moves a committed offset back. (Tests in Task 7.)
4. A topic deleted and created again under the same name: the group's assignment drops the old one, and `OffsetFetch` for the new topic answers offset −1, never the old incarnation's offset (offsets are keyed by resource id). (Test in Task 7.)
5. A group id a native consumer uses while a Kafka consumer joins it: refused with `INCONSISTENT_GROUP_PROTOCOL` while the native group has members, the native members keep their partitions; once empty, the Kafka consumer takes it and the committed offsets carry over. (Test in Task 9.)

---

### Task 1: A native batch's record count must match its records

The part-1 final review's deferred finding: an uncompressed native batch whose header claims more records than it holds is accepted, and a Kafka consumer of the topic would then fail on it.

**Files:**
- Modify: `crates/lotse-record/src/lib.rs` (the produce-side validation a leader runs; the compressed path already decodes the block once), `crates/lotse-record/src/tests.rs`
- Modify: `crates/lotse-server/src/replica.rs` or wherever the leader calls that validation for native produces, if it calls a weaker check
- Test: `crates/lotse-server/tests/clients.rs` (or the Kafka tests, whichever already builds raw batches)

**Interfaces:**
- Produces: the leader refuses such a batch with `CORRUPT_MESSAGE` natively and `CORRUPT_MESSAGE` (2) to Kafka, as a compressed batch that does not decode is refused (ADR 0058).

- [ ] **Step 1: Write the failing tests** `a_batch_claiming_more_records_than_it_holds_is_refused` and `a_batch_claiming_fewer_records_than_it_holds_is_refused` in `lotse-record`'s tests (a batch built normally, then its record count raised or lowered by one and its CRC fixed), asserting the validation returns an error; and `a_native_produce_with_a_wrong_record_count_is_refused_and_nothing_is_written` in the server tests (`CORRUPT_MESSAGE`, the log end unchanged).
- [ ] **Step 2: Run them**: `cargo test -p lotse-record count` and the server test → FAIL.
- [ ] **Step 3: Count the records while validating** an uncompressed block (the walk over record lengths the varint format already needs); a count that differs, or bytes left over, is an error.
- [ ] **Step 4: Run**: both tests PASS; `cargo test -p lotse-record -p lotse-server` → PASS. Mutation check: drop the comparison, a test fails.
- [ ] **Step 5: Commit** "Refuse a batch whose record count differs from its records".

### Task 2: `ListOffsets` names the leader epoch

The other deferred finding: a Kafka `ListOffsets` answer names leader epoch −1 where the native answer has the batch's term, so a Kafka consumer cannot validate the position with `OffsetForLeaderEpoch`.

**Files:**
- Modify: `crates/lotse-server/src/client/kafka/offsets.rs`, and the native `ListOffsets` answer if it does not carry the term (`crates/lotse-proto/src/messages.rs`, a tag on the partition answer, written always since tags are free; `make sdk-vectors` if a vector changes)
- Test: `crates/lotse-server/tests/kafka.rs`

**Interfaces:**
- Produces: Kafka `ListOffsets` v4+ answers `leader_epoch` = the term of the batch holding the answered offset for a time lookup, and the leader's current term for −1 (latest), −2 (earliest) and −3, as Kafka 4.4.0's `UnifiedLog.fetchOffsetByTimestamp` does; −1 only where Kafka answers −1 (no offset found).

- [ ] **Step 1: Write the failing test** `list_offsets_names_the_leader_epoch`: a topic written in term T1, a leader change to T2, more data; a time lookup into the first data answers epoch T1, latest and earliest answer T2.
- [ ] **Step 2: Run it** → FAIL (−1).
- [ ] **Step 3: Carry the term** from the native answer (or the leader's batch header for a time lookup) into the Kafka answer.
- [ ] **Step 4: Run** → PASS; `cargo test -p lotse-server --test kafka` → PASS.
- [ ] **Step 5: Commit** "Name the leader epoch in a Kafka ListOffsets answer".

### Task 3: The decision record and the group formats

**Files:**
- Create: `docs/adr/0154-kafka-consumer-groups-on-the-coordinator.md`; Modify: `docs/adr/README.md`, `docs/design.md` (German: the Kafka section gains "Consumer Groups"), `docs/status.md`
- Modify: `crates/lotse-server/src/groups.rs` and `groups/tests.rs` (record version 5), `crates/lotse-record/src/lib.rs` (`InternalControl::ClassicGroup`, type 11), `crates/lotse-server/src/coordinator.rs` (apply type 11; snapshot version 3)
- Create: `crates/lotse-server/src/classic.rs` (only the persisted types and their codec in this task; the state machine comes in Task 4), `crates/lotse-server/src/classic/tests.rs`

**Interfaces:**
- Produces in `groups.rs`:
  - `pub(crate) enum GroupKind { Native, Kafka }` on `GroupMeta` as `kind`, `Native` by default and for every record older than version 5.
  - On `MemberMeta`: `client_id: String`, `client_host: String`, `rack: Option<String>`, `server_assignor: Option<String>` (empty for native members).
  - `const VERSION_KAFKA: u8 = 5;` a delta record (ADR 0125) with these fields and a `deleted` flag (the group and its committed offsets go; Task 9's `DeleteGroups`). `group_change_record(id, before, after, writes_kafka: bool) -> Option<Bytes>` writes version 5 only with `writes_kafka`, version 4 for a native group without it, and `None` for a Kafka group or a deletion without it (callers refuse before that: Tasks 6, 8 and 9).
- Produces in `classic.rs`:
  - `pub(crate) struct ClassicMember { pub(crate) instance_id: Option<String>, pub(crate) client_id: String, pub(crate) client_host: String, pub(crate) session_timeout_ms: u32, pub(crate) rebalance_timeout_ms: u32, pub(crate) protocols: Vec<(String, Bytes)>, pub(crate) assignment: Bytes }`
  - `pub(crate) struct ClassicStable { pub(crate) protocol_type: String, pub(crate) protocol: Option<String>, pub(crate) generation: i32, pub(crate) leader: Option<String>, pub(crate) members: BTreeMap<String, ClassicMember> }` (an empty group has no members, generation kept)
  - `pub(crate) fn classic_record(id: &str, g: &ClassicStable) -> Bytes` and `GroupsState::apply_classic(&mut self, b: &[u8]) -> Result<(), String>` into `GroupsState::classic: BTreeMap<String, ClassicStable>`; a record with no members and generation −1 deletes the entry.
  - Coordinator snapshot version 3 holds `classic` after the groups and offsets; version 2 still reads (no classic groups); version 3 is written only from 0.5.

- [ ] **Step 1: Write the failing tests**: `group_record_version_5_round_trips_kind_and_member_details`, `a_deleted_group_record_removes_the_group_and_its_offsets`, `group_records_before_version_5_read_as_native`, `a_native_group_is_written_as_version_4_while_0_4_is_in_force`, `a_kafka_group_is_not_written_while_0_4_is_in_force` (`group_change_record` returns `None`), `classic_record_round_trips`, `an_empty_classic_record_with_generation_minus_1_deletes_the_group`, `coordinator_snapshot_version_3_round_trips_classic_groups`, `coordinator_snapshot_version_2_still_reads`.
- [ ] **Step 2: Run**: `cargo test -p lotse-server --lib groups classic coordinator` → FAIL (types missing).
- [ ] **Step 3: Implement** the types and codecs; lengths as the existing group codec writes them (`u16` strings, `u32` counts, `u32` byte lengths for metadata and assignment, which may reach Kafka's request limits).
- [ ] **Step 4: Write ADR 0154** from `template.md`: context (spec "One namespace" and "Groups"); decision (KIP-848 groups on the native state with a kind; classic groups as a state machine on the coordinator leader, persisted per generation; offsets shared; kind changes only while empty; uniform and range server assignors; client-chosen KIP-848 member ids; FindCoordinator from the leader reports of ADR 0151; group admin requests, native `DeleteGroups` and `DeleteOffsets`; the formats and their cluster version); consequences (a classic rebalance in progress is lost on failover, as in Kafka; online migration between kinds is a gap); MCP: `delete_consumer_group` and `delete_consumer_group_offsets` (Task 9), describing groups already exists (`describe_consumer_group`). Index, German design section, status line.
- [ ] **Step 5: Run** → PASS; clippy clean.
- [ ] **Step 6: Commit** "Record Kafka consumer groups in the coordinator group" (body: the formats from cluster version 0.5; ADR 0154).

### Task 4: The classic group state machine

**Files:**
- Modify: `crates/lotse-server/src/classic.rs`, `crates/lotse-server/src/classic/tests.rs`

**Interfaces:**
- Consumes: Task 3's `ClassicStable`, `ClassicMember`.
- Produces (free of I/O; time is a `u64` of milliseconds passed in; waiters are opaque `W: Clone`, the coordinator's `(outbox, request id)`):
  - `pub(crate) enum ClassicState { Empty, PreparingRebalance, CompletingRebalance, Stable }`
  - `pub(crate) struct ClassicGroup<W> { pub(crate) stable: ClassicStable, pub(crate) state: ClassicState, ... }` with `ClassicGroup::loaded(stable: ClassicStable, now: u64) -> Self` (state `Stable`, or `Empty` with no members; every member's session starts at `now`).
  - `pub(crate) struct JoinArgs { pub(crate) member_id: String, pub(crate) instance_id: Option<String>, pub(crate) protocol_type: String, pub(crate) protocols: Vec<(String, Bytes)>, pub(crate) session_timeout_ms: u32, pub(crate) rebalance_timeout_ms: u32, pub(crate) client_id: String, pub(crate) client_host: String, pub(crate) require_known_member_id: bool }`
  - `fn join(&mut self, now: u64, args: JoinArgs, waiter: W, new_member_id: impl FnOnce() -> String) -> Vec<Completion<W>>`
  - `fn sync(&mut self, now: u64, member_id: &str, instance_id: Option<&str>, generation: i32, protocol_type: Option<&str>, protocol: Option<&str>, assignments: Vec<(String, Bytes)>, waiter: W) -> Vec<Completion<W>>`
  - `fn heartbeat(&mut self, now: u64, member_id: &str, instance_id: Option<&str>, generation: i32) -> i16` (Kafka error code)
  - `fn leave(&mut self, now: u64, members: Vec<(String, Option<String>)>) -> (Vec<i16>, Vec<Completion<W>>)`
  - `fn tick(&mut self, now: u64) -> Vec<Completion<W>>`
  - `fn next_deadline(&self) -> Option<u64>`
  - `pub(crate) enum Completion<W> { Join { waiter: W, error: i16, generation: i32, protocol: Option<String>, leader: Option<String>, member_id: String, members: Vec<(String, Option<String>, Bytes)> }, Sync { waiter: W, error: i16, protocol: Option<String>, assignment: Bytes }, Persist(ClassicStable) }`

Rules, as Kafka 4.4.0's `ClassicGroup` and `GroupMetadataManager` apply them:
- A first join with an empty member id and `require_known_member_id` (JoinGroup v4+) gets `MEMBER_ID_REQUIRED` (79) with a new member id, remembered as pending for one session timeout; a join naming an unknown member id gets `UNKNOWN_MEMBER_ID` (25).
- A session timeout outside 6,000..=1,800,000 ms gets `INVALID_SESSION_TIMEOUT` (26); a protocol type differing from the group's, or protocols sharing no name with every member's, `INCONSISTENT_GROUP_PROTOCOL` (23).
- A join into `Empty` waits `group.initial.rebalance.delay.ms` (3,000 ms) for others, then completes; a join into `Stable` from a new member, or from a known member with changed protocols, starts a rebalance (`PreparingRebalance`). A rebalance completes when every known member has rejoined or the largest rebalance timeout passes; members that did not rejoin are dropped. The generation rises by one, the protocol is the one most members list first among those all support (Kafka's vote), the leader is kept if it rejoined, otherwise the first member in join order; the leader's `Join` completion carries every member's metadata for the chosen protocol, the others' none.
- In `CompletingRebalance`, a `SyncGroup` from the leader completes every waiting sync with its assignment and emits `Persist`; syncs from others wait for it; a wrong generation gets `ILLEGAL_GENERATION` (22), an unknown member `UNKNOWN_MEMBER_ID` (25), a sync during `PreparingRebalance` `REBALANCE_IN_PROGRESS` (27). If the leader does not sync within the session timeout, a new rebalance starts.
- `heartbeat` answers 0 in `Stable` and `CompletingRebalance` for the current generation, `REBALANCE_IN_PROGRESS` (27) in `PreparingRebalance`, `ILLEGAL_GENERATION` or `UNKNOWN_MEMBER_ID` otherwise, and renews the member's session; a member whose session passes is removed (a rebalance starts, or `Empty` with `Persist` when it was the last).
- Static membership (KIP-345): a join with a known instance id but a new member id in `Stable` with unchanged protocols replaces the old member id without a rebalance (the old one gets `FENCED_INSTANCE_ID` (82) from then on) and returns the current assignment through the next sync; `leave` with an instance id whose member id differs gets `FENCED_INSTANCE_ID`; a member with an instance id that stops heartbeating is removed only by its session timeout.

- [ ] **Step 1: Write the failing tests** in `classic/tests.rs`, each driving the machine with explicit times:
  - `a_first_join_without_a_member_id_gets_member_id_required`
  - `three_members_join_and_the_leader_receives_every_members_metadata` (generation 1, one leader, protocol `range` when all list it first)
  - `the_initial_delay_waits_3000_ms_for_more_members`
  - `the_leaders_sync_completes_every_members_sync_and_persists_the_generation`
  - `a_new_member_starts_a_rebalance_and_heartbeats_answer_rebalance_in_progress`
  - `a_member_that_does_not_rejoin_is_dropped_after_the_rebalance_timeout` (Review Focus 2: completion at exactly the largest rebalance timeout, not later)
  - `a_member_whose_session_times_out_is_removed_and_the_last_one_leaves_the_group_empty`
  - `a_sync_with_an_old_generation_gets_illegal_generation`
  - `a_leader_that_never_syncs_starts_a_new_rebalance`
  - `a_static_member_rejoining_with_a_new_member_id_keeps_its_assignment_without_a_rebalance_and_fences_the_old_id`
  - `protocols_with_no_common_name_get_inconsistent_group_protocol`
  - `a_session_timeout_below_6000_ms_gets_invalid_session_timeout`
  - `a_loaded_stable_group_answers_heartbeats_of_its_generation`
- [ ] **Step 2: Run**: `cargo test -p lotse-server --lib classic` → FAIL.
- [ ] **Step 3: Implement** the machine. Waiters live in the group, never in the coordinator; `tick` is the only place time acts.
- [ ] **Step 4: Run** → PASS. Mutation checks: (a) complete a rebalance without waiting for known members, (b) accept a sync of an old generation, (c) let a static rejoin skip fencing — each fails a test.
- [ ] **Step 5: Commit** "Add the classic group state machine".

### Task 5: `FindCoordinator`

**Files:**
- Create: `crates/lotse-server/src/client/kafka/groups.rs` (Kafka's group requests in the main loop; this task only `FindCoordinator`)
- Modify: `crates/lotse-server/src/client/kafka.rs` (dispatch), `crates/lotse-kafka/src/frame.rs` (`KafkaRequest` variant, `ApiVersions` entry)
- Test: `crates/lotse-server/tests/kafka.rs`

**Interfaces:**
- Consumes: part 1's `leaders.rs` (each group's leader as reported, ADR 0151) and the listener's advertised address per node.
- Produces: `FindCoordinator` v0 to Kafka 4.4.0's newest stable version; key type 0 (group) and 1 (transaction) both answer the leader of the coordinator group (group 2) at its advertised address for this listener; key type 2 (share) answers `INVALID_REQUEST` (42) until plan 5; no known leader answers `COORDINATOR_NOT_AVAILABLE` (15); batched keys (v4+) answer each; an invalid group id `INVALID_GROUP_ID` (24); a group the principal may not read `GROUP_AUTHORIZATION_FAILED` (30), a transactional id it may not write `TRANSACTIONAL_ID_AUTHORIZATION_FAILED` (53).
- Produces: `fn kafka_coordinator(view: &ClusterView<'_>, listener: &KafkaListener) -> Result<(i32, String, i32), i16>` (node id, host, port), reused by later tasks to answer `NOT_COORDINATOR` (16) on any other node.

- [ ] **Step 1: Write the failing tests**: `find_coordinator_names_the_coordinator_groups_leader_at_its_advertised_address` (three nodes; the answer equals the leader `DescribeMetrics` names; after a leader transfer of group 2 a new request names the new one), `find_coordinator_answers_each_batched_key`, `find_coordinator_refuses_a_group_the_principal_may_not_read` (30, audited), `find_coordinator_refuses_an_empty_group_id`.
- [ ] **Step 2: Run** → FAIL.
- [ ] **Step 3: Implement** and add the `ApiVersions` entry.
- [ ] **Step 4: Run** → PASS.
- [ ] **Step 5: Commit** "Answer Kafka's FindCoordinator".

### Task 6: Classic groups: `JoinGroup`, `SyncGroup`, `Heartbeat`, `LeaveGroup`

**Files:**
- Modify: `crates/lotse-server/src/client/kafka/groups.rs`, `crates/lotse-server/src/client/groups.rs` (the coordinator holds `ClassicGroup`s next to its timers), `crates/lotse-server/src/client/kafka.rs`, `crates/lotse-kafka/src/frame.rs`
- Modify: `crates/lotse-kafka/src/testing.rs` (a classic group member: join, sync with a range assignment it computes, heartbeat, leave)
- Test: `crates/lotse-server/tests/kafka.rs`

**Interfaces:**
- Consumes: Task 4's machine, Task 5's `kafka_coordinator`, Task 3's `classic_record` and `GroupsState::classic`.
- Produces: the four requests from Kafka 4.4.0's lowest to newest stable versions; on any node but the coordinator leader `NOT_COORDINATOR` (16); before the leader applied an entry of its term `COORDINATOR_LOAD_IN_PROGRESS` (14).
- Produces: the coordinator leader loads `ClassicGroup::loaded` for every persisted group when it takes over (its first round as leader with its term applied), drops all waiters when it loses leadership (each answered `NOT_COORDINATOR`), runs `tick` from its round with the runtime's clock, and writes each `Persist` as a classic record; a group is busy while its record is on its way (`Busy::Group`, as native changes are), and a completion that persists answers only once the record is applied.
- Produces: in `lotse_kafka::testing`, `ClassicMember::{join, sync, heartbeat, leave}` returning the decoded answers.

- [ ] **Step 1: Write the failing tests** against three nodes through a listener:
  - `three_classic_members_join_sync_and_split_a_topics_partitions` (each gets a disjoint assignment covering all partitions; generation 1)
  - `a_classic_member_leaving_gives_its_partitions_to_the_others_in_the_next_generation`
  - `a_classic_join_on_a_node_that_is_not_the_coordinator_answers_not_coordinator`
  - `a_classic_generation_survives_a_coordinator_failover` (stable generation N, transfer group 2's leadership: heartbeats of generation N answer 0 on the new leader)
  - `a_rebalance_in_progress_at_a_failover_is_rejoined_on_the_new_coordinator` (Review Focus 1: a join waiting on the old leader gets `NOT_COORDINATOR`; the members rejoin with their member ids and complete generation N+1)
  - `a_classic_join_while_0_4_is_in_force_is_refused_and_nothing_is_written` (`UNSUPPORTED_VERSION` (35), as part 1 refuses topic configs; the coordinator log unchanged)
  - `a_classic_join_without_the_consumer_role_on_the_group_is_refused` (30, audited)
- [ ] **Step 2: Run** → FAIL.
- [ ] **Step 3: Implement** the four handlers, the coordinator hooks and the testing member; `ApiVersions` entries.
- [ ] **Step 4: Run** → PASS; `cargo test -p lotse-server` → PASS. Mutation check: answer a completion before its record is applied; the failover test fails.
- [ ] **Step 5: Commit** "Serve Kafka's classic group protocol".

### Task 7: `OffsetCommit` and `OffsetFetch`

**Files:**
- Modify: `crates/lotse-server/src/client/kafka/groups.rs`, `crates/lotse-server/src/client/groups.rs` (the commit check by group kind), `crates/lotse-kafka/src/frame.rs`, `crates/lotse-kafka/src/testing.rs` (commit and fetch offsets)
- Test: `crates/lotse-server/tests/kafka.rs`

**Interfaces:**
- Consumes: Task 6's classic groups; the native committed offsets (`GroupsState::offsets`, `GroupOffsets` records); part 1's topic resolution by name and by id.
- Produces: `OffsetCommit` and `OffsetFetch` across Kafka 4.4.0's stable versions, topics by name or (newest versions) by id. The commit check:
  - classic group: member id and generation must be the current ones in `Stable` (`ILLEGAL_GENERATION` (22), `UNKNOWN_MEMBER_ID` (25)); in `PreparingRebalance` or `CompletingRebalance` `REBALANCE_IN_PROGRESS` (27);
  - KIP-848 group: the member must hold the partition (the native `check_owner`) and its epoch must be its current one (`STALE_MEMBER_EPOCH` (113), `UNKNOWN_MEMBER_ID` (25));
  - generation −1 with no member id (admin and simple consumers): only while the group has no members (`UNKNOWN_MEMBER_ID` otherwise, as Kafka); creates no group;
  - metadata over 4,096 bytes `OFFSET_METADATA_TOO_LARGE` (12); an unknown topic `UNKNOWN_TOPIC_OR_PARTITION` (3) or `UNKNOWN_TOPIC_ID` (100); a topic the principal may not read `TOPIC_AUTHORIZATION_FAILED` (29).
- Produces: `OffsetFetch` answers the committed offset and its leader epoch (the `leader_term` stored), −1 where none; `require_stable` (v7+) answers `UNSTABLE_OFFSET_COMMIT` (88) while a transaction holds a pending commit for the partition; a v8+ request for several groups answers each.

- [ ] **Step 1: Write the failing tests**:
  - `a_classic_member_commits_and_a_restarted_member_fetches_the_offset`
  - `a_commit_from_an_old_generation_is_refused_and_the_offset_stays` (Review Focus 3)
  - `a_simple_consumer_commits_with_generation_minus_1_only_while_the_group_is_empty`
  - `a_native_reader_resumes_from_the_offset_a_kafka_consumer_committed` (the native client's `GroupConsumer` in the same tenant reads from the committed offset)
  - `offset_fetch_for_a_topic_created_again_answers_minus_1` (Review Focus 4)
  - `commit_metadata_over_4096_bytes_is_refused`
  - `offset_fetch_answers_several_groups`
- [ ] **Step 2: Run** → FAIL.
- [ ] **Step 3: Implement**; native commits go through the same record path, so a commit from either dialect is one `GroupOffsets` record.
- [ ] **Step 4: Run** → PASS. Mutation check: skip the generation comparison; the old-generation test fails.
- [ ] **Step 5: Commit** "Commit and fetch offsets for Kafka groups".

### Task 8: KIP-848: `ConsumerGroupHeartbeat`

**Files:**
- Modify: `crates/lotse-server/src/client/groups.rs` (the native heartbeat takes a chosen member id and the Kafka member details; kind checks), `crates/lotse-server/src/groups.rs` (`retarget_range`), `crates/lotse-server/src/client/kafka/groups.rs`, `crates/lotse-kafka/src/frame.rs`, `crates/lotse-kafka/src/testing.rs` (a KIP-848 member)
- Test: `crates/lotse-server/src/groups/tests.rs`, `crates/lotse-server/tests/kafka.rs`

**Interfaces:**
- Consumes: Task 3's `GroupKind`, member fields and `group_change_record(…, writes_kafka)`; part 1's `topic_id(resource_id)` and resolution of names and ids.
- Produces: `pub(crate) struct KafkaMember { pub(crate) member_id: String, pub(crate) client_id: String, pub(crate) client_host: String, pub(crate) rack: Option<String>, pub(crate) server_assignor: Option<String> }` passed as `Option<KafkaMember>` to `Clients::group_heartbeat` (native callers pass `None`; nothing on the native wire changes).
- Produces: `GroupMeta::retarget_range(&mut self, partitions_of: impl Fn(u64) -> u32)`: per topic, partitions in order split into contiguous ranges over the subscribed members sorted by member id, the first `n % m` members one more, as Kafka's server-side `range` assignor; the group uses the assignor most of its members name (`uniform` when none), `uniform` being the native `retarget`; an assignor other than `uniform` or `range` gets `UNSUPPORTED_ASSIGNOR` (112).
- Produces: `ConsumerGroupHeartbeat` across Kafka 4.4.0's stable versions: epoch 0 with the client's member id joins (an empty member id `INVALID_REQUEST` (42) on versions that require one); topic names or a regular expression subscribe (the regex matched as native patterns are, ADR 0073); the answer's assignment names topic ids; a fenced epoch `FENCED_MEMBER_EPOCH` (110); epoch −1 leaves, −2 leaves keeping a static member's place (ADR 0072's rule); a classic or native group with members `INCONSISTENT_GROUP_PROTOCOL` (23); heartbeat interval the node's `group_heartbeat_interval`.

- [ ] **Step 1: Write the failing tests**:
  - in `groups/tests.rs`: `range_gives_contiguous_ranges_by_member_id` (7 partitions, 3 members `a`, `b`, `c` → 0–2, 3–4, 5–6) and `the_assignor_most_members_name_is_used`
  - in `tests/kafka.rs`: `three_kip_848_members_split_a_topic_with_no_partition_owned_twice` (after every heartbeat round, no partition is assigned to two members), `a_kip_848_member_keeps_the_member_id_it_chose`, `a_regex_subscription_picks_up_a_topic_created_later`, `an_unknown_server_assignor_is_refused`, `a_kip_848_join_into_a_classic_group_with_members_is_refused`, `kip_848_while_0_4_is_in_force_is_refused_and_nothing_is_written`
- [ ] **Step 2: Run** → FAIL.
- [ ] **Step 3: Implement**; the heartbeat translation maps names and ids to resource ids and back and keeps the rest native.
- [ ] **Step 4: Run** → PASS; the native group tests and the group simulation (`cargo test -p lotse-server --test groups`) still PASS. Mutation check: let a chosen member id replace an existing member's; a test fails.
- [ ] **Step 5: Commit** "Serve KIP-848 consumer groups on the native coordinator".

### Task 9: Group admin

**Files:**
- Modify: `crates/lotse-proto/src/lib.rs`, `crates/lotse-proto/src/messages.rs` (`DeleteGroups` key 77, `DeleteOffsets` key 78; `make sdk-vectors`, `sdk/PROTOCOL.md`), `crates/lotse-server/src/client/groups.rs`, `crates/lotse-server/src/access.rs`, `crates/lotse-client/src/lib.rs` (`delete_groups`, `delete_offsets`)
- Modify: `crates/lotse-mcp/src/destroy.rs` (`delete_consumer_group`, `delete_consumer_group_offsets`, each with `confirm` the group id), `crates/lotse-mcp/tests/tools.rs`
- Modify: `crates/lotse-server/src/client/kafka/groups.rs`, `crates/lotse-kafka/src/frame.rs`
- Test: `crates/lotse-server/tests/groups.rs`, `crates/lotse-server/tests/kafka.rs`

**Interfaces:**
- Produces native: `DeleteGroups { tenant, group_ids }` → per group `NONE`, `GROUP_NOT_EMPTY` (a new native code, next free number) or `GROUP_NOT_FOUND`; deletes the group's state and its committed offsets in one coordinator record (Task 3's `deleted` group record; not `Forget`, which also drops a transactional id of the same key), from cluster version 0.5; needs the consumer role on the group, as Kafka's DELETE on Group maps to it (the implementer's call: no separate admin role for one's own groups). `DeleteOffsets { tenant, group_id, partitions }` removes committed offsets of partitions no member is subscribed to, otherwise per partition `GROUP_SUBSCRIBED_TO_TOPIC`.
- Produces Kafka: `ListGroups` (every group of the listener's tenant the principal may see, with protocol type, state and, from the newest versions, type `classic` or `consumer`; filters by state and type; native groups listed as `consumer` with protocol type `consumer`), `DescribeGroups` (classic groups in Kafka's shape; KIP-848 and native groups answer as Kafka answers a consumer group to `DescribeGroups`), `ConsumerGroupDescribe` (members, their assignment and target, client id and host, the assignor), `DeleteGroups` (through the native request; `NON_EMPTY_GROUP` (68), `GROUP_ID_NOT_FOUND` (69)), `OffsetDelete` (through `DeleteOffsets`; `GROUP_SUBSCRIBED_TO_TOPIC` (86)). `ListGroups` is answered by the coordinator leader from its state and with an empty list by other nodes, as Kafka's brokers answer for groups they do not coordinate.

- [ ] **Step 1: Write the failing tests**:
  - native: `delete_groups_removes_an_empty_groups_state_and_offsets`, `delete_groups_refuses_a_group_with_members`, `delete_offsets_refuses_a_partition_of_a_subscribed_stream`; the access simulation's request table names both keys
  - MCP: `delete_consumer_group_needs_confirm`
  - Kafka: `list_groups_names_classic_kip_848_and_native_groups_of_the_tenant_only`, `describe_groups_and_consumer_group_describe_name_members_and_assignments`, `a_kafka_consumer_takes_a_native_group_only_once_it_is_empty` (Review Focus 5: while native members exist, `INCONSISTENT_GROUP_PROTOCOL` and the native members' partitions unchanged; after they leave, the classic join succeeds and `OffsetFetch` answers the native commits), `kafka_delete_groups_and_offset_delete_answer_kafkas_codes`
- [ ] **Step 2: Run** → FAIL.
- [ ] **Step 3: Implement**; update `sdk/PROTOCOL.md` with the two requests and note that the SDKs gain them in plan 4.
- [ ] **Step 4: Run** → PASS; `make sdk-vectors` leaves the vectors consistent (`git diff --stat sdk/conformance` shows only the new ones).
- [ ] **Step 5: Commit** "Add group admin for native and Kafka clients" (body: ADR 0154; the MCP tools).

### Task 10: Kafka groups under faults

**Files:**
- Modify: `crates/lotse-server/tests/kafka.rs` (the Kafka simulation), `crates/lotse-kafka/src/testing.rs`

**Interfaces:**
- Consumes: the testing client's classic and KIP-848 members (Tasks 6 to 8).

- [ ] **Step 1: Write the simulation** `kafka_groups_keep_kafka_s_guarantees_under_faults` (`check_seeds`): three nodes, a topic of 6 partitions with data, three classic members and three KIP-848 members in two groups, under the existing faults (crashes, partitions, message loss, leader transfers of the coordinator group). The oracle, written in the test: (a) within one classic generation, as answered by `SyncGroup`, no partition is assigned to two members; (b) in a KIP-848 group, no partition is assigned to two members by answers of the same moment (track each member's latest assignment and its epoch); (c) every commit the coordinator accepted came from the member that held the partition then; (d) once faults stop, each group settles and between them its members read every record at least once; (e) a committed offset accepted later is never one a fenced member sent.
- [ ] **Step 2: Run** at depth: `LOTSE_SIM_SEEDS=500 cargo test -p lotse-server --release --test kafka kafka_groups` → PASS (fix the code, never the oracle, for a failing seed; reproduce with `LOTSE_SIM_SEED`).
- [ ] **Step 3: Run** the release depth once: `LOTSE_SIM_SEEDS=5000 cargo test -p lotse-server --release --test kafka` → PASS; the release workflow already runs the Kafka simulation in two shards, so no workflow change.
- [ ] **Step 4: Commit** "Simulate Kafka consumer groups under faults".

### Task 11: Real Kafka consumers against real nodes

**Files:**
- Modify: `tests/kafka-clients/test_basic.py` (or a new `test_groups.py` that `run.sh` also runs), `tests/kafka-clients/README.md`
- Modify: `docs/status.md`, `docs/crates.md`, `docs/testing.md`, `AGENTS.md` (map: `classic.rs`, `client/kafka/groups.rs`; current state), `docs/design.md`

- [ ] **Step 1: Write the tests** with confluent-kafka (librdkafka): `test_classic_group_splits_partitions` (two consumers, `group.protocol=classic`, `subscribe`, every message of a 6-partition topic read once between them, commits, a third consumer resumes from the commits), `test_consumer_protocol_group_splits_partitions` (the same with `group.protocol=consumer`), `test_rebalance_after_a_consumer_closes` (the other takes over and reads the rest), `test_admin_lists_describes_and_deletes_groups` (`list_consumer_groups`, `describe_consumer_groups`, `list_consumer_group_offsets`, `alter_consumer_group_offsets` on an empty group, `delete_consumer_groups`).
- [ ] **Step 2: Run**: `make kafka-clients-test` → PASS (fix the broker, never the test, where it disagrees with Kafka).
- [ ] **Step 3: Verify the whole branch**: `cargo fmt --all --check`; `cargo clippy --workspace --all-targets -- -D warnings`; `cargo clippy -p lotse-node --all-targets --features kafka -- -D warnings`; `cargo test --workspace`; `cargo test -p lotse-node --features kafka`; the group and client simulations at 500 seeds (`LOTSE_SIM_SEEDS=500 cargo test -p lotse-server --release --test groups --test clients`); `cd console/web && npm run api` leaves no diff; `make sdk-test` where the tools exist, otherwise CI.
- [ ] **Step 4: Update the docs**: status (part 2 built; online migration between group kinds and offset expiry for empty groups as known gaps), crates, testing, AGENTS map and current state, design (German). The guide stays silent.
- [ ] **Step 5: Commit** "Test Kafka consumer groups with librdkafka" and open the pull request "Kafka protocol, part 2: consumer groups" (body: what it adds, the listener still off until part 5, how it was verified), with the release workflow dispatched on the branch.
