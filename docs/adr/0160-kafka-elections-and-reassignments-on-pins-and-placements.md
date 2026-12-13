# 160. Kafka elections and reassignments on pins and placements

- Status: Accepted
- Date: 2026-12-13

## Context

Kafka's admin tools move partition leaders and replicas with three requests: `ElectLeaders` (KIP-460: a preferred election hands leadership to the first replica of the assignment, an unclean one elects a live replica outside the in-sync set), `AlterPartitionReassignments` (KIP-455: place a partition on a new replica list, or cancel a reassignment under way) and `ListPartitionReassignments` (the reassignments under way, with the replicas being added and removed).

Lotse has the native counterparts: a cluster admin pins a partition's leader to one of its voters with `MoveLeader` ([ADR 0065](0065-pinned-leaders.md)), and places a partition on named nodes with `ReassignPartition`, which marks it placed so rebalancing and `replication.factor` leave it there; no nodes release it ([ADR 0115](0115-replication-changes-at-runtime.md)). The planner carries a placement out through learners and joint consensus, and the group's leader reports it settled (`SettleVoters`, [ADR 0048](0048-adding-and-removing-nodes.md)). `Metadata` names each partition's pin and whether it is placed ([ADR 0121](0121-the-console-places-partitions-and-lists-open-sessions.md)). Raft elects only voters that hold the committed log: there is nothing like an unclean election. Part 4 of the Kafka work ([ADR 0150](0150-kafka-clients-speak-to-lotse-through-listeners-in-the-node.md)) answers Kafka's three requests on that.

## Decision

**`ElectLeaders` pins a partition to its first voter, `AlterPartitionReassignments` places or releases it, and `ListPartitionReassignments` lists the placements still moving, all on the listener tenant's streams. The writes run on the metadata leader as the native `MoveLeader` and `ReassignPartition`, which decide what Kafka's controller decides from the leader's applied state. No new format and no native message change.**

### Authorization

- Kafka asks `ALTER` on the Cluster resource for an election and a reassignment. Pins and placements are cluster-wide placement, which natively only a cluster admin changes, so both requests need the cluster admin role, the check of the native `MoveLeader` and `ReassignPartition`, never an ACL ([ADR 0156](0156-kafka-acls-as-a-second-authorization-model.md)): an `All` ACL on the Cluster resource makes no admin, and nor does a tenant admin role. Without it every partition named is `CLUSTER_AUTHORIZATION_FAILED` (31), as is the top-level code, and the refusal is audited as a denial in the listener's tenant; a null topic list then answers no partitions.
- `ListPartitionReassignments` (Kafka: `DESCRIBE` on the Cluster resource) is judged as the native `Metadata` judges placement, which shows every partition's voters, pin and placement to whoever may see its stream: it is never refused, and it lists only streams of the tenant the principal may see (`Access::may` with `Describe`). Natively nothing more restrictive reads placement (`DescribeNodes` counts moving replicas per node, and `DescribeMetrics` reports what a node hosts, neither by partition), so a stricter Kafka check would only hide what `Metadata` already shows.

### Partitions

- Each partition is resolved in the listener's tenant on the receiving node: a topic that is no stream of it, that Kafka cannot spell, or that the principal may not see (audited as denied, the native request named) is `UNKNOWN_TOPIC_OR_PARTITION` (3), as is a partition past the last; while the node's metadata state may be behind ([ADR 0145](0145-a-node-behind-does-not-call-a-name-unknown.md)) a name it lacks is `LEADER_NOT_AVAILABLE` (5).
- The rest become one native write each, carried out on the metadata leader, from any other node through `Forward` ([ADR 0152](0152-a-node-forwards-an-admin-write-with-the-principal.md)), which now carries `MoveLeader` and `ReassignPartition` too. Forwarding runs from cluster version 0.5, so below it only the metadata leader's own listener takes them and another node answers 5; nothing new is written either way. A write refused before it was made is 5, one whose answer was lost `REQUEST_TIMED_OUT` (7).
- A write a node made from a Kafka request reaches the leader's handler as a translated request (`Dialect::Translated`, also through `Forward`), and only then does the handler judge it as Kafka's controller does; a native client's `MoveLeader` and `ReassignPartition` are answered as before.

### `ElectLeaders`

- **Preferred (type 0, and every version 0 request):** the leader pins the partition to its first voter as its own applied state lists them (voters are kept in ascending order, and Kafka's `Metadata` lists them in that order, so the first voter is the first replica a Kafka client sees). The node names the first voter it sees, but the leader uses its own. When that voter leads already (by the leader's own replica of the group, else the leader reports of [ADR 0151](0151-nodes-tell-each-other-which-groups-they-lead.md)) and no pin points elsewhere, nothing is written and the answer is `ELECTION_NOT_NEEDED` (84); when the pin is on it already, nothing is written and the answer is success, the hand-over under way; else the pin is written and answered once it applied, by whether the pin is still on that voter and the voter still one of the group's (`AdminThen::Pinned`): a placement ahead of it in the log can move the partition off the voter, and that pin does nothing, so it is refused with `PREFERRED_LEADER_NOT_AVAILABLE` (80), never answered success.
- The pin stays, as every pin does: leaders no longer spread by themselves for that partition until it is unpinned natively (`MoveLeader` with node 0). Kafka's preferred election moves the leader once and leaves its periodic rebalancing to keep it there; Lotse keeps it there with the pin.
- **Unclean (type 1):** `ELIGIBLE_LEADERS_NOT_AVAILABLE` (83) for every partition named that exists, nothing written: Lotse never elects outside the voters that hold the committed log. Another type is `INVALID_REQUEST` (42) per partition.
- **A null topic list** asks for every partition of the tenant's streams the principal may see, sorted by name; partitions answered 84 are left out, as Kafka's controller leaves out partitions that needed no election when asked for all. Another tenant's partitions are never touched.

### `AlterPartitionReassignments`

- **Replicas** place the partition on those nodes (`ReassignPartition`). They must be a list that is not empty, of distinct ids that are active nodes of the cluster (not draining or gone), else `INVALID_REPLICA_ASSIGNMENT` (39) and nothing is sent; the leader checks the nodes again against its own state, and a refusal there is 39 too. With `AllowReplicationFactorChange` false (version 1) a list of another length than the partition's voters is `INVALID_REPLICATION_FACTOR` (38). Lotse keeps voters in ascending order, so the order of the list is not kept. A placement while the partition is still moving is `REASSIGNMENT_IN_PROGRESS` (60), decided by the leader (natively `INVALID_REQUEST`; Kafka would replace the reassignment under way). The answer comes once the record applied, by whether the stream still exists (`AdminThen::Altered`); a stream deleted meanwhile is 3.
- **Null replicas** release the placement (`ReassignPartition` with no nodes), so the planner manages the partition again. The leader answers `NO_REASSIGNMENT_IN_PROGRESS` (85) from its applied state when no one placed the partition, and writes nothing. A release does not move the partition back where it was: Kafka's cancel reverts to the replicas before the reassignment, Lotse leaves the voters as they are and lets rebalancing and the replication factor take over.

### `ListPartitionReassignments`

- Served by the receiving node from its replica of the metadata group, like the native `Metadata`. A reassignment in progress is a placed partition whose move the planner has not settled (the voters the metadata state wants are not yet those the group's leader reported in place). Its replicas are the target voters followed by those still to be removed; adding are the target voters not among those last reported in place (or the first voters, before any report), removing the reverse. A settled placement, and a move the planner started on its own, are no reassignment in progress. A null topic list lists every visible stream; a topic asked for that is unknown or hidden, and a partition not asked for, are left out.

### Around it

- The three requests enter the `ApiVersions` table: `ElectLeaders` 0 to 2, `AlterPartitionReassignments` 0 to 1, `ListPartitionReassignments` 0. They are not held for throttling.
- **`lotse mcp` needs no new tool for this change:** it adds no native request, and Kafka's requests are a Kafka client's way to the native pins and placements. That `lotse mcp` has no tool to pin a leader or place a partition at all is a gap that predates this ADR; the MCP task of part 4 decides it with the rest of the admin surface.
- Written from Kafka's message definitions, KIP-455 and KIP-460, not yet checked against a Kafka client or broker (confirm with a real client in Task 16): the order of the checks (authorization, then the topic, then the type or replicas), the top-level code of a refused election, that a null topic list leaves out partitions that needed no election, that a cancel without a reassignment is 85 per partition, that an empty replica list and a repeated broker are 39, that unknown topics are left out of a listing rather than refused, and what Kafka answers for an unclean election where the leader is in sync.

## Consequences

- `kafka-leader-election --election-type preferred`, `kafka-reassign-partitions` (execute, cancel, verify) and admin clients' `electLeaders`, `alterPartitionReassignments` and `listPartitionReassignments` work on Lotse streams for cluster admins.
- A preferred election for every partition pins each to its lowest-numbered voter, so leaders gather on low node ids until the pins are removed natively. This follows Kafka's meaning of the preferred replica; spreading leaders is what Lotse does by itself without pins (ADR 0113).
- An unclean election is never possible; Kafka tools get 83 for it.
- A cancelled reassignment stays where it got to rather than moving back.
- The decisions that need the applied state (whether a pin holds, whether there is a placement to release, whether the partition moves) are made on the metadata leader, so a receiving node with a lagging view does not answer them wrongly; only the topic and partition are resolved on the receiving node.
