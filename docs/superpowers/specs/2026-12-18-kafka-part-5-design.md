# Kafka protocol, part 5: design notes

Status: draft, decisions recorded as the maintainer takes them. Date: 2026-12-18. Continues [the Kafka protocol design](2026-12-01-kafka-protocol-design.md) and ADR 0150; parts 1 to 4 are on `main` or in pull request 184.

## Split (decided)

Part 5 is three plans, in this order, each with its own pull request and testable on its own:

- **5a Share groups** (KIP-932): the client requests `ShareGroupHeartbeat`, `ShareGroupDescribe`, `ShareFetch`, `ShareAcknowledge`, `DescribeShareGroupOffsets`, `AlterShareGroupOffsets` and `DeleteShareGroupOffsets`, answered as Kafka 4.4.0 answers them. The `*ShareGroupState` requests are broker to broker and stay out. The codecs exist (`crates/lotse-kafka/src/messages`).
- **5b Client suites in CI**: Java `kafka-clients`, franz-go, Kafka Streams, Kafka Connect and the `kafka-*.sh` scripts against three nodes, a client that speaks transaction version 2, and share consumers from 5a.
- **5c Switching it on**: the `kafka` feature on by default and the refusal of a Kafka listener gone, the guide page for Kafka clients (ACLs included), the 0.5.0 release notes, and the open gaps weighed first (below).

## Share-group state (decided for 5a)

Only the settled state of a share group on a partition is written, as Kafka's persister writes it: the start offset and batches of offsets that are acknowledged, archived or available again, each with its delivery count. It is records in the coordinator group, kept in its snapshots, written only from cluster version 0.5. Acquisitions (which member holds which offsets, and their lock timers) live in the memory of the partition's leader. After a failover or restart every acquired record is available again and is delivered once more, so delivery is at least once, as in Kafka. No data is copied. (This corrects an earlier note that a failover keeps every acquisition: Kafka does not, and the guarantee asked for is Kafka's.)

## Share-group limits (decided for 5a)

A share group has Kafka's group configs: `share.record.lock.duration.ms` (default 30,000), `share.delivery.count.limit` (default 5), `share.partition.max.record.locks` (default 2,000) and `share.auto.offset.reset`, set per group through Kafka's config requests for groups, so Kafka's tools work unchanged. A record delivered the limit's number of times is archived and not delivered again. Lotse's queue settings (`ack.timeout`, `max.deliveries`) are not used: a share group sits on a stream, not on a queue.

## Share groups and the group kinds (decided for 5a)

A share group is a third kind, `share`, beside `classic` and `consumer` (ADR 0154), with the same rules: the kind changes only while the group has no members, and a request for the other kind on a group with members is refused as Kafka refuses it (`INCONSISTENT_GROUP_PROTOCOL`). A group id has one kind, as in Kafka.

## Dead-letter topics (decided for 5a)

5a includes Kafka 4.4's dead-letter topic of a share group, in full: `errors.deadletterqueue.topic.name` (blank = none) and `errors.deadletterqueue.copy.record.enable`, a record that is rejected or reaches the delivery limit going through the intermediate state `ARCHIVING` into the topic, and the flow resumed after a failover. This was chosen against the recommendation to leave it for later; it makes 5a the largest of the three plans and its own task group, which can be cut from 5a if it holds up the release.

## Isolation (decided for 5a)

`share.isolation.level` takes both `read_uncommitted` (default) and `read_committed`. A share group reading committed data reads only below the last stable offset and leaves out aborted transactions and control batches, with the means part 3 built (the replica's last stable offset and aborted ranges).

Left to the 5a design: the record formats and snapshot section; ACLs (`READ` on the group and topics); `ShareFetch` sessions; the simulation and its oracle (no record acknowledged twice, none lost, delivery counts bounded) under faults; MCP tools; the console.

## Gaps to weigh before 5c

From `docs/status.md`: a native producer can write a record whose inside does not parse, which a Kafka consumer reports as corrupt; a listener's port is not checked against the node's own ports; ADR 0164's two open cases; named topics answered 3 instead of 29 for `DescribeConfigs`, `AlterConfigs`, `IncrementalAlterConfigs`, `CreatePartitions`, `DeleteTopics` and the reassignment requests (ADR 0165); ADRs 0160 to 0165 still Proposed.
