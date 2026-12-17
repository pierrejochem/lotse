# 164. A node behind does not call a cluster version unsupported

- Status: Proposed
- Date: 2026-12-17

## Context

Formats and requests that a cluster version introduced are written and answered only once that version is in force (ADR 0127). Every gate asks the node's own replica of the metadata group: `MetadataState::writes`, or for Kafka's requests `client::groups::writes_kafka`. A node whose state lacks the version refuses with `UNSUPPORTED_VERSION` (35), which no client retries.

A node's state may be behind (ADR 0145): it follows the metadata group and lags, or it leads it and has not yet applied an entry of its own term. Right after a restart its state may not even hold the cluster version that has been in force since the cluster started. Seed 4521 of the Kafka groups simulation showed it: a node restarted, a classic group's `Heartbeat` reached it before it caught up, and it answered 35 for a version it advertises. Kafka never does that, and the oracle failed. ADR 0145 fixed the same mistake for names; it left the versions as they were.

About twenty gates do this, in three kinds:

- the front door of a request on the node that received it: Kafka's group, transaction and admin requests, and native reads and partition leaders' requests (`DescribeAudit`, `DeleteRecords`, a produce's batch limit and codecs);
- the coordinator, which chooses a record's form from the same view: group records are of version 4 before 0.5 and of version 5 from it, and a classic group's record and a transaction's with Kafka's fields exist only from 0.5. A coordinator group's leader may have a lagging metadata replica, and a classic group whose record could not be made went back and answered every waiting member 35;
- the metadata leader's own handlers. These run only once that leader has applied an entry of its term (`Clients::metadata_leader`), so its state is current there.

## Decision

**A node whose metadata state may be behind (ADR 0145's flag) and does not have a cluster version in force does not refuse for that version. It answers a code the client retries, and it writes nothing whose form depends on the version.**

- One rule, in one place: `client::Version`, computed by `ClusterView::version` from the node's metadata replica and the flag. `InForce` when the state has the version, which never falls, however far behind the state is. `NotYet` when it lacks it and is current: refused as before. `Unknown` when it lacks it and may be behind. Every gate takes a `Version` and gives `Version::refusal(not_yet, unknown)` its two codes.
- The codes, per kind of request:
  - Kafka's group and transaction requests (classic `JoinGroup`, `SyncGroup`, `Heartbeat`, `LeaveGroup`, `ConsumerGroupHeartbeat`, `DeleteGroups`, `OffsetDelete`, `InitProducerId` with a transactional id, `AddPartitionsToTxn`, `AddOffsetsToTxn`, `TxnOffsetCommit`, `EndTxn`): `COORDINATOR_LOAD_IN_PROGRESS` (14), Kafka's answer while a coordinator loads, which its clients retry against the same coordinator.
  - Kafka's admin writes of what 0.5 brought (`CreateAcls`, `DeleteAcls`, `AlterUserScramCredentials`, `CreateDelegationToken`, `ExpireDelegationToken` with a negative period, `CreateTopics` and `IncrementalAlterConfigs` or `AlterConfigs` naming a stored config or `segment.ms` at creation, `AlterClientQuotas`): `LEADER_NOT_AVAILABLE` (5), which every admin translation already answers for a write refused before anything was written. Nothing is sent.
  - Kafka's `DeleteRecords` and a `Produce` batch only 0.5 takes (gzip or snappy): `NOT_LEADER_OR_FOLLOWER` (6), as a partition's leader answers it.
  - Native requests a node serves for itself (`DescribeAudit`, `DeleteRecords` on a partition's leader, a produce): `NOT_LEADER`. Clients already count it as a broker that did not answer, or retry it, as ADR 0145 and the zone reads (ADR 0141) set out.
  - Native requests to the coordinator (`DeleteGroups`, `DeleteOffsets`, a group heartbeat that changes the group): `COORDINATOR_NOT_AVAILABLE`, which `txn_code` makes Kafka's 14 for transaction requests.
- **The coordinator does not choose a record's form from a view that may be behind.** Every group record's form depends on the version, so a coordinator that cannot tell writes none: a heartbeat that would change its group is answered `COORDINATOR_NOT_AVAILABLE`, and members past their timeout are removed in a later round. A classic group's record waits in the group's queue, as one a leader handing over refused does, and its members wait for their answers; it is written in the first round that can tell. A transaction's record keeps its rule (ADR 0155): a meta without Kafka's fields takes the older form whatever the version, and one with them that was not written so before is refused retriably.
- **A produce:** the batch limit is 1 MiB before 0.5 and the configured one from it (ADR 0150). A leader that cannot tell refuses a batch between the two with `NOT_LEADER`, and one past the configured limit with `MESSAGE_TOO_LARGE` as before. The replica checks its own batch limit before the produce's admission sees the batch, and its node sets that limit from the same view, so it is 1 MiB there too: its `MESSAGE_TOO_LARGE` for a batch between the two is answered as the admission's, `NOT_LEADER` (`Admission::replica_refusal`). A gzip or snappy batch is refused the same way. A Kafka producer of transaction version 2 whose batch opens a transaction on a leader that cannot tell gets `NOT_LEADER`: the leader would otherwise ask the coordinator without `add`, which is refused for good.
- The metadata leader's handlers keep their checks: they run only on a leader that applied an entry of its term, which is not behind.

## Consequences

- After a restart, a node answers every version-gated request the way it answers while its coordinator loads or while it is not the leader. Clients retry and are served once it caught up, about an election timeout later. A node that is really below the version and lagging answers a retriable code until it has caught up, and only then 35. The cost is a short retry loop, never a wrong answer.
- Kafka's admin clients surface `LEADER_NOT_AVAILABLE` on an entry of `CreateAcls`, `AlterUserScramCredentials` and the like to the application, as Kafka's own retriable exception, rather than retrying it themselves. That is what they already get when a forward cannot reach the metadata leader.
- Clients: the Rust client and the Java, C# and Node.js SDKs retry `NOT_LEADER` and `COORDINATOR_NOT_AVAILABLE` for every request named here (`ErrorCode::retriable`). librdkafka and Kafka's Java clients retry 14 for group and transaction requests and 6 for produces and `DeleteRecords`.
- Tested in `crates/lotse-server/src/client/tests/behind.rs` (Kafka coordinator requests, Kafka admin requests, native requests, a coordinator writing no group record, a produce's batch limit and codecs, a long batch through `Clients::produce` with a real replica (`a_leader_behind_refuses_a_long_produce_retriably`), a transaction version 2 producer) and `client/kafka/classic/tests.rs` (`a_record_asked_for_while_the_version_is_unknown_waits`), each with the state current and behind; seed 4521 of the Kafka groups simulation is the regression seed.
- Mutation-checked: when `Version::at` ignores the flag, every test above and seed 4521 fail; when the coordinator writes a group record while it cannot tell, when the classic record does not wait, when the produce's limit or codec check ignores the flag, when the replica's own refusal of a long batch is answered as it is, when a long batch is refused retriably whatever the flag, when a transaction version 2 batch is not refused, and when the Kafka coordinator or admin code is 35 while behind, the matching test fails.
- What stays as it was:
  - a node that hosts no replica of the metadata group, as a joining node before it becomes a learner, has no metadata state and is not behind by ADR 0145's flag, so it still answers 35;
  - a coordinator record between 1 MiB and the configured limit, proposed while the node's view lags, is refused by the replica's own batch limit (`MESSAGE_TOO_LARGE`), which the node sets from its own view;
  - a metadata leader deposed without knowing it decides from its state until check-quorum makes it step down, as for every other admin request.
- No format, stored state or request changes, so there is no cluster-version gate of its own and nothing new for the SDKs. No `lotse mcp` tools: the tools use the Rust client and get its retries; there is nothing an operator or a developer would ask for here.
