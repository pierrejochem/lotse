# 169. A `__consumer_offsets` topic in Kafka's format, copied from the coordinator

- Status: Proposed
- Date: 2026-12-27

## Context
Tools read Kafka's `__consumer_offsets` directly: lag monitors, `kafka-console-consumer` with Kafka's offsets and
group formatters, and three of franz-go's regex tests, which need an internal topic. Lotse keeps offsets and groups
in the coordinator group (ADR 0033, ADR 0154). That log holds every tenant and is trimmed at snapshots, so it cannot
be served as the topic.

## Decision
- The coordinator group stays the only source of truth. The topic is a copy that nothing in Lotse reads back.
- Each tenant with a Kafka listener has a compacted stream `__consumer_offsets.<tenant>`, which the metadata leader
  creates from cluster version 0.5. On that tenant's Kafka listener it is named `__consumer_offsets`, in every
  request and answer. One partition by default (`[kafka] offsets_partitions`, 1 to 100): each partition is a Raft
  group and one coordinator writes them all. A group's partition is Kafka's rule.
- No client creates a name starting with `__consumer_offsets`, writes into the stream, changes it or deletes it.
- Records are Kafka 4.4.0's: `OffsetCommit` (key 1, value 3) for every group, native ones too; `GroupMetadata`
  (key 2, value 3) for a classic group; keys 3, 5, 6, 7 and 8 (value 0) for a KIP-848 group; tombstones for what is
  gone. Share groups and `__transaction_state` have none.
- Applying a coordinator record marks the changed keys. The coordinator group's leader writes them, then records
  `Copied { tenant, through }` in the coordinator group, which forgets what changed at or before `through`. It
  writes with a named idempotent producer per tenant, so a later leader fences an earlier one. A new writer gets its
  producer id first and then writes nothing until the group has taken a record of its term: a node deposed meanwhile
  that took the id after its successor cannot come to write what is old. Delivery is at least once; the last value of
  a key wins.
- The first fill of a tenant gives each offset and each group a place of its own, so it is written and recorded a
  round at a time. A round ends before an offset whose stream the writer's metadata view does not have yet. A tenant
  is switched off only when the view has seen it deleted.
- A record that cannot be written in Kafka's format (a string of more than 32,767 bytes where Kafka's length has 16
  bits, or a record larger than the stream's batches) is left out and logged.
- A Kafka ACL on `__consumer_offsets` holds for the stream under either name.
- The writers' producer names are the broker's: no client takes one, and Kafka's `ListTransactions` and
  `DescribeTransactions` leave them out.
- A full storage quota does not stop the copy. Its bytes count toward the tenant's usage.

Where Lotse keeps nothing for a field: the previous member epoch is −1, a member is in state 1 while it has
partitions to revoke and 0 otherwise, and there are no partition metadata, regular expression or classic member
records.

## Consequences
- A commit and a heartbeat never wait for the copy. The copy lags, and states in between may be skipped.
- Lotse removes a KIP-848 group with its last member, where Kafka keeps it empty: the topic gets tombstones for the
  group and keeps its offsets.
- Every commit costs a second write.
- While the stream takes nothing (a node low on disk), the marked keys wait in the coordinator group's state and its
  snapshots. Their number is bounded only by the keys that exist and those deleted since; nothing caps it.
- No `lotse mcp` tool: `read_stream` reads the topic, and `describe_group` answers the same questions readably.
