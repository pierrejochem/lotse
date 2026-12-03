# 154. Kafka consumer groups on the coordinator

- Status: Accepted
- Date: 2026-12-03

## Context

Kafka support ([ADR 0150](0150-kafka-clients-speak-to-lotse-through-listeners-in-the-node.md)) is built in five parts that ship together in 0.5.0. Part 1 lets a Kafka consumer `assign` partitions and read; part 2 lets it join a group and commit offsets. The [Kafka protocol design](../superpowers/specs/2026-12-01-kafka-protocol-design.md) settles two things this part must keep:

- **One namespace.** Consumer group ids and committed offsets share one namespace with native ones, per tenant: a native reader resumes from offsets a Kafka consumer committed. A group is native, classic Kafka or KIP-848 at a time.
- **Groups.** Kafka 4.4.0 has two consumer group protocols, both in use: the classic one (`JoinGroup`, `SyncGroup`, `Heartbeat`, `LeaveGroup`; the group's leader assigns partitions on the client with an assignor the coordinator never reads; static membership, KIP-345), and KIP-848 (`ConsumerGroupHeartbeat`; the coordinator assigns with a server-side `uniform` or `range` assignor and moves partitions cooperatively).

Native groups already work much like KIP-848 ([ADR 0033](0033-consumer-groups-first-cut.md)): membership, epochs and assignments persisted in the coordinator group (group 2) as one record per change of only the members it changes ([ADR 0125](0125-a-group-change-writes-only-the-members-it-changes.md)), cooperative moves so no partition has two owners, static members ([ADR 0072](0072-static-group-membership.md)), pattern subscriptions ([ADR 0073](0073-pattern-subscriptions.md)), and group ids scoped to a tenant ([ADR 0062](0062-transactional-and-group-ids-live-in-a-tenant.md), [ADR 0069](0069-tenant-incarnations.md)). The classic protocol is different in kind: a rebalance is a barrier in which the coordinator waits for every member's `JoinGroup`, hands every member's opaque metadata to the leader, and waits for the leader's `SyncGroup`.

## Decision

**Kafka groups live in the coordinator group next to native ones, under the same tenant-scoped ids and the same committed offsets. A KIP-848 group is a native group marked as Kafka's; a classic group is a state machine of its own on the coordinator's leader, persisted once per completed generation. A group changes kind only while it has no members.**

### Kinds

- **KIP-848** groups run on the native group state (`GroupMeta`), which gains a kind (`GroupKind::Native` or `Kafka`) and, per member, what Kafka describes of it: client id, client host, rack and the server assignor it asks for (empty for native members). `ConsumerGroupHeartbeat` translates into the native heartbeat, which takes the member id the client chose, as KIP-848 has the client choose it; a chosen id never replaces another member's. The coordinator assigns with `uniform` (the native assignor) or `range` (contiguous ranges per topic over the members sorted by member id, the first `n % m` one more, as Kafka's server-side `range`); the group uses the assignor most of its members name, `uniform` when none; any other assignor is refused with `UNSUPPORTED_ASSIGNOR` (112).
- **Classic** groups are a state machine free of I/O (`classic.rs`: `Empty`, `PreparingRebalance`, `CompletingRebalance`, `Stable`, with Kafka 4.4.0's rules for joins, the initial delay of 3,000 ms, rebalance and session timeouts, the protocol vote and static membership) that the coordinator's leader drives with the runtime's clock. Joins and syncs wait in memory on the leader. Each completed generation, and each change that empties the group, is persisted as one record holding the whole stable group, and its answers go out only once that record is applied. A group has one record on its way at a time; a newer one waits in place of an older one that waits, and its own sequence number releases what both held. A record is never given up on for taking long, where Kafka's coordinator gives up on a write after `offsets.commit.timeout.ms` (5 s) and answers its waiters with an error: one proposed in a term is applied or the leader loses that term (check-quorum), and a record a leader refuses while it hands over in its term (a leader transfer) is proposed again. The client's own request timeout bounds the wait. A new leader loads every persisted group as `Stable`, or `Empty` without members, once it has applied an entry of its term; what ran in an earlier term, waiting requests (answered `NOT_COORDINATOR`) and records on their way alike, is dropped, so no record of an earlier load reaches a group loaded later.
- **Kind changes** only while the group has no members, as Kafka does with `group.consumer.migration.policy = disabled`. A request of another kind for a group with members is refused with `INCONSISTENT_GROUP_PROTOCOL` (23), and the members keep their partitions; a native heartbeat is refused with the native `INCONSISTENT_GROUP_PROTOCOL` (39), also for a classic group whose members have only joined its first rebalance, which nothing persisted yet.

### Offsets, coordinator and admin

- Offsets are the native committed offsets (`GroupOffsets` records), keyed by group id and resource id, so a commit from either dialect is one record and a topic created again starts without offsets. A commit is checked by kind: a classic member's id and generation in `Stable`, a KIP-848 member's ownership of the partition and its epoch, and generation −1 with no member id only while the group has no members.
- `FindCoordinator` names the leader of the coordinator group at the listener's advertised address for that node, from the node's own replica or the leaders' reports ([ADR 0151](0151-nodes-tell-each-other-which-groups-they-lead.md)); any other node answers a group request with `NOT_COORDINATOR` (16). Group and transaction keys both name it.
- Kafka's group admin (`ListGroups`, `DescribeGroups`, `ConsumerGroupDescribe`, `DeleteGroups`, `OffsetDelete`) works on all three kinds. Native clients gain `DeleteGroups` (key 77) and `DeleteOffsets` (key 78), which the Kafka requests use: a group is deleted only without members, with its committed offsets, and only offsets of partitions no member is subscribed to are deleted.

### Formats

All three are written only from cluster version 0.5 ([ADR 0127](0127-rolling-upgrades-with-a-cluster-version-and-restart-turns.md)) and read either way:

- **Group record version 5** (`GroupState`): the change record of ADR 0125 with the group's kind, each changed member's details, and flags that say whether the group existed when the record was computed and whether the record deletes the group with its committed offsets. From 0.5 every group change is written in it; before 0.5 a native group is written as version 4 and a Kafka group or a deletion not at all, which callers refuse first. Records before version 5 read as native.
- **The classic group record** (internal control type 11, `ClassicGroup`): protocol type, chosen protocol, generation, leader and every member (member id, instance id, client id and host, session and rebalance timeouts, each protocol with its metadata, the assignment). Strings carry `u16` lengths as group records do; metadata and assignments `u32` lengths, since a client may send up to Kafka's request limits. A record without members keeps the empty group and its generation; without members and with generation −1 it deletes the entry.
- **Coordinator snapshot version 3**: begins with a mark no version 2 snapshot can begin with (`u32::MAX`, a count of transactional ids that would not fit) and the version, then the transactions, every group with its kind and members in full, the offsets, and the classic groups. It is written only when the state holds a Kafka group, a member's Kafka details or a classic group, which only records of 0.5 make, so a cluster still at 0.4 keeps writing version 2.

`Forget` ([ADR 0069](0069-tenant-incarnations.md)) drops a key's group of any kind.

## Consequences

- A native reader and a Kafka consumer of the same tenant resume from each other's commits, and a group id can move from native to Kafka consumers, or between Kafka's two protocols, once its members are gone.
- A classic rebalance in progress is lost when the coordinator's leader changes, as in Kafka: waiting members get `NOT_COORDINATOR`, find the new leader and rejoin with their member ids. The stable generation survives, so members that keep heartbeating keep their assignment.
- Online migration between the classic protocol and KIP-848 with members in the group, which Kafka offers with `group.consumer.migration.policy`, is a known gap ([status](../status.md)).
- Group deletion is a record of its own and not a `Forget`, which would also drop a transactional id of the same key.
- MCP: `lotse mcp` gains `delete_consumer_group` and `delete_consumer_group_offsets`, each with `confirm` the group id, for an operator who asks an agent to clean up a group no one uses; describing groups needs no new tool (`describe_consumer_group`). The Java, Kotlin, C# and Node.js SDKs gain the two admin calls with the fourth plan, which carries the SDK work.
