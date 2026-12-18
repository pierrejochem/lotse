# Kafka protocol, part 5: design notes

Status: draft, decisions recorded as the maintainer takes them. Date: 2026-12-18. Continues [the Kafka protocol design](2026-12-01-kafka-protocol-design.md) and ADR 0150; parts 1 to 4 are on `main` or in pull request 184.

## Split (decided)

Part 5 is three plans, in this order, each with its own pull request and testable on its own:

- **5a Share groups** (KIP-932): the client requests `ShareGroupHeartbeat`, `ShareGroupDescribe`, `ShareFetch`, `ShareAcknowledge`, `DescribeShareGroupOffsets`, `AlterShareGroupOffsets` and `DeleteShareGroupOffsets`, answered as Kafka 4.4.0 answers them. The `*ShareGroupState` requests are broker to broker and stay out. The codecs exist (`crates/lotse-kafka/src/messages`).
- **5b Client suites in CI**: Java `kafka-clients`, franz-go, Kafka Streams, Kafka Connect and the `kafka-*.sh` scripts against three nodes, a client that speaks transaction version 2, and share consumers from 5a.
- **5c Switching it on**: the `kafka` feature on by default and the refusal of a Kafka listener gone, the guide page for Kafka clients (ACLs included), the 0.5.0 release notes, and the open gaps weighed first (below).

## Share-group state (decided for 5a)

The state of a share group on a partition (which offsets are acquired, acknowledged, released or rejected, with their delivery counts and acquisition locks) is held in memory by the partition's leader and written as records to the coordinator group, which keeps it in its snapshots. No data is copied, a failover keeps every acquisition (as the queue checkouts of ADR 0109 do), and the format is written only from cluster version 0.5.

## Share-group limits (decided for 5a)

A share group has Kafka's group configs: `share.record.lock.duration.ms` (default 30,000), `share.delivery.count.limit` (default 5), `share.partition.max.record.locks` (default 2,000) and `share.auto.offset.reset`, set per group through Kafka's config requests for groups, so Kafka's tools work unchanged. A record delivered the limit's number of times is archived and not delivered again. Lotse's queue settings (`ack.timeout`, `max.deliveries`) are not used: a share group sits on a stream, not on a queue.

## Share groups and the group kinds (decided for 5a)

A share group is a third kind, `share`, beside `classic` and `consumer` (ADR 0154), with the same rules: the kind changes only while the group has no members, and a request for the other kind on a group with members is refused as Kafka refuses it (`INCONSISTENT_GROUP_PROTOCOL`). A group id has one kind, as in Kafka.

Left to the 5a design: the record formats and snapshot section; ACLs (`READ` on the group and topics); `ShareFetch` sessions; the simulation and its oracle (no record acknowledged twice, none lost, delivery counts bounded) under faults; MCP tools; the console.

## Gaps to weigh before 5c

From `docs/status.md`: a native producer can write a record whose inside does not parse, which a Kafka consumer reports as corrupt; a listener's port is not checked against the node's own ports; ADR 0164's two open cases; named topics answered 3 instead of 29 for `DescribeConfigs`, `AlterConfigs`, `IncrementalAlterConfigs`, `CreatePartitions`, `DeleteTopics` and the reassignment requests (ADR 0165); ADRs 0160 to 0165 still Proposed.
