# A `__consumer_offsets` topic in Kafka's format

Status: approved; the naming rule below was corrected after approval, by the maintainer's choice. Date: 2026-12-26. Continues ADR 0033 and ADR 0154. The decision gets ADR 0169 (0168 is reserved for the client suites).

## Intent

Tools that read `__consumer_offsets` directly (lag monitoring such as Burrow, `kafka-console-consumer` with Kafka's offsets and group formatters) work against Lotse, and franz-go's three regex tests that need an internal topic pass without being skipped. The coordinator group stays the only source of truth; the topic is a copy that nothing in Lotse reads back.

That such tools are the point is an assumption; the maintainer chose the real topic with group data.

## Goals

- Committed offsets and classic and KIP-848 group data, in Kafka 4.4.0's record format, including tombstones.
- One topic per tenant. A tenant sees only its own groups.
- A normal stream underneath: fetch, consumer groups, compaction, replication, ACLs.

## Non-goals

- Share group records, streams group records, and `__transaction_state` or `__share_group_state`.
- Restoring coordinator state from the topic.
- Offset expiry, which Lotse does not have.

## Anti-goals

- A commit or a heartbeat that fails or waits because the copy cannot be written.
- A client writing into the topic.

## Approaches

- **A, chosen: a real compacted stream the broker fills.** Costs extra writes and storage and lags slightly. Everything a reader needs already exists.
- **B: translate the coordinator log on fetch.** No copy, but that log holds every tenant and is trimmed at snapshots, so a reader from the start misses older offsets.
- **Not offered: generate the topic from current state on each fetch.** No stable offsets.

## The topic

- Stream names are unique across tenants (ADR 0039), so the stream of tenant `t` is `__consumer_offsets.t`. On `t`'s Kafka listener, and only there, it is named `__consumer_offsets`, in every request and answer; its internal name does not exist for Kafka clients. Native clients see the internal name. The alternative, an exception to unique names, would have reached into name resolution everywhere.
- Names starting with `__consumer_offsets` cannot be created by a client.
- `cleanup.policy=compact`, internal in `Metadata` and `DescribeTopicPartitions`.
- Exists for each tenant that has a Kafka listener. The broker creates it; other tenants get nothing and cost nothing.
- Partitions: **1 by default**, set in the cluster file (`[kafka] offsets_partitions`). Kafka uses 50, but in Lotse each partition is a Raft group and one coordinator writes them all, so more partitions add cost without throughput. A group's partition is Kafka's rule: `abs(groupId.hashCode()) % partitions` (Java's string hash; `Integer.MIN_VALUE` gives 0).
- Replication factor: 3, or the number of nodes if smaller.
- Read access is the ordinary check on the name (roles and Kafka ACLs, `Read` and `Describe`).
- Produce, `DeleteRecords`, delete, `CreatePartitions` and config changes by a client are refused, natively too.
- A tenant whose internal name is already taken keeps that stream: nothing is copied, and the coordinator logs a warning.

## What is written

| Records (key version) | When |
| --- | --- |
| `OffsetCommit` (1), value version 3 | a commit applies, also a transaction's offsets at `PrepareCommit` and Kafka's alter; a tombstone on deletion |
| `GroupMetadata` (2), value version 3 | a classic group's stable generation applies; a tombstone when the group goes |
| `ConsumerGroupMetadata` (3), `MemberMetadata` (5), `TargetAssignmentMetadata` (6), `TargetAssignmentMember` (7), `CurrentMemberAssignment` (8) | a KIP-848 group changes; tombstones for removed members and groups |

Offsets of native Lotse groups are written too, so lag is visible for every group. Their group data is not: native members have no Kafka form. Fields Lotse does not keep (the metadata hash, a regex record) are written as Kafka's empty value or left out; the plan verifies for each field that Kafka's formatters and Burrow accept it.

## The copy

- Applying a coordinator record puts the affected keys, with their latest value or a tombstone, into a **pending map** that is part of the coordinator state and its snapshot. A newer value of a key replaces the pending one, so the map is bounded by the number of live and just-deleted keys, and the coordinator log can be trimmed as before.
- The coordinator group's leader writes pending entries in the order they were queued, in batches, to the tenant's topic, then records in the coordinator group that they were written, which removes them. An entry changed in the meantime stays.
- A leader writes with a named idempotent producer, so a new leader fences the old one and a late write cannot put an old value after a new one. After a failover entries may be written again: delivery is at least once, and the latest value per key wins.
- While the topic cannot be written (no leader, low disk), entries wait and coalesce. Intermediate states are then skipped. A storage quota does not block the copy.
- **First fill:** when a topic is created, everything committed and every group that exists is queued once.

## Cluster version

The pending map, the "written" record and the topic are written only from cluster version 0.5 (ADR 0127). Before that the topic does not exist.

## Checks

- Golden records against Kafka 4.4.0's schemas, and Kafka's formatters in `tests/kafka-suites/scripts.sh`.
- A simulation under faults with an oracle of its own: once quiet, the latest record per key in the topic equals the coordinator state, and no key of another tenant appears.
- Mutation checks for the fencing, the removal of only unchanged entries, and the tenant separation.
- franz-go's `TestConsumeRegex`, `TestConsumeRegexShareSkipsInternal` and `Test848RegexBrokerResolves`.
- Burrow is not run in CI.

No new `lotse mcp` tool: `read_stream` reads the topic and `describe_group` already answers the same questions in readable form.

## Order of work (proposal)

A branch of its own on top of `kafka-client-suites`, built after part 5b's remaining suites and before 5c. Until it lands, the three franz-go tests stay red and pull request 190 stays a draft.

## Left to the builder

Module layout, batch sizes, how the pending map is encoded, and how the copy is paced.
