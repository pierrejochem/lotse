# 166. Kafka share groups

- Status: Proposed
- Date: 2026-12-25

## Context

Part 5a of Kafka support ([ADR 0150](0150-kafka-clients-speak-to-lotse-through-listeners-in-the-node.md)) brings share groups (KIP-932) with the dead-letter topic of KIP-1191, as Apache Kafka 4.4.0 answers them. The members of a share group read a partition together: each record goes to one member under a lock, is accepted, released, rejected or renewed by it, and comes back when the lock runs out, up to a number of deliveries.

Lotse has queues that do much of this ([ADR 0031](0031-queues-first-cut.md), [ADR 0109](0109-deliveries-are-written-to-the-log.md)), but a queue is a resource of its own whose log holds its acks. A share group sits on a stream that others read too, and one stream has any number of share groups. The [design notes of part 5](../superpowers/specs/2026-12-18-kafka-part-5-design.md) settle that a share group's guarantee is Kafka's (at least once), its limits are Kafka's group configs, a group has one kind at a time, and the dead-letter topic is part of 5a.

## Decision

**A share group is a third kind of group on the coordinator group. Who holds which record lives in the memory of the data partition's leader; what is settled is written to the coordinator group, whole, before anyone is told.**

### Kind and membership

- `share` is a kind of the native group state beside native and KIP-848 ([ADR 0154](0154-kafka-consumer-groups-on-the-coordinator.md)); classic groups stay machines of their own. A group changes kind only while it has no members, and a share group only while it holds no share states either. Kafka never changes a share group's kind.
- A share group without members stays until `DeleteGroups` removes it, with its share states, as in Kafka; a consumer group goes with its last member. While it holds share states its id stays a share group's, or a consumer started with the wrong protocol would delete them. Once they are gone, or if nothing was ever fetched, another kind of group may take the id. Both are decided again where a record applies, on every replica alike, since another may apply between: a join of one kind for a group that the other has by then changes nothing and is answered with a code the client retries, and offsets altered for an id that another kind took change nothing.
- Requests of the wrong kind get what Kafka 4.4.0 answers: a heartbeat of either modern protocol where a share group is involved and has members or share states, and every consumer offset request for a share group, `GROUP_ID_NOT_FOUND` (69); a classic `JoinGroup` 23, a native heartbeat the native 39. Offsets committed, in a transaction or not, before the group became a share group and applied after leave none for it; a commit outside a transaction is then refused with 69.
- `ShareGroupHeartbeat` (version 1) needs `READ` on the group and `DESCRIBE` on every topic named. Members name topics only. The coordinator assigns with Kafka's `simple` assignor, made deterministic: choices Kafka leaves to the order of a hash map go by member and partition order. An assignment is the target at once, since partitions are shared and nothing need be revoked. Members time out by the group's `share.session.timeout.ms`.

### State

- Each group and stream partition has a `SharePartition`, a state machine free of I/O (`share/partition.rs`) that follows Kafka's class of that name: offsets acquired under a lock with a deadline, delivery counts, acknowledgements that take part of a batch, all or none of a partition's request (121), `share.partition.max.record.locks` from the start to the end offset. The data partition's leader holds it once it has applied an entry of its term.
- **An acquisition is never written**, as in Kafka. A failover makes every held record available again, so delivery is at least once and one delivery is forgotten per change of the partition's leader. What a write does carry includes deliveries under way, counted, as if their locks had run out; Kafka's writes carry those only once an acknowledgement or a release changed them.
- **What is settled is one record in the coordinator group:** the start offset, the state epoch, and runs of offsets that are available, acknowledged, archived or archiving, each with its delivery count. A write replaces the whole state. One write per group and partition is on its way at a time; changes made meanwhile go into the next.
- **An acknowledgement is answered only once the write that holds it has succeeded.** One that changes nothing waits for a write in flight, which may be the only place its effect is.
- **A write that did not get through is made again** for as long as the node leads the partition. Members keep what they hold and an acknowledgement waits. Kafka takes the acknowledgement back and answers an error. Waiting is safe: the client's own timeout bounds it, and nothing is said to be undone that may have been written. A write refused for good drops the partition from memory (15), and the next request loads what the coordinator holds.
- **A record that comes back is handed out again only once its return is written**, whether it was released or its lock ran out. A failover therefore forgets at most the delivery under way. Kafka waits after a release and not after a lock that ran out.

### Fencing, claims and write numbers

- A write names the leader epoch (the data partition's term) and the state epoch. Applying it changes nothing if either is lower than the one held, on every replica alike, and the writer is told `FENCED_STATE_EPOCH` (native 43) from the state after the record applied.
- **Loading claims the state.** `ReadShareState` with a leader epoch writes a record that raises the stored leader epoch, as Kafka's `readStateAndMaybeUpdateLeaderEpoch`, and nothing else: it keeps the state as it is when it applies, and the answer names that. A write can still be in the log when the claim is made, since the coordinator waits 5 s for one to commit and then lets the next change go; were the claim to bring the state it was made from, it would take back a write whose leader had been told meanwhile that it was taken. Without it a deposed leader's write could apply between the new leader's read and its first write and be answered as taken, and records a member accepted would be delivered again. A claim at the epoch held changes nothing, since it may be a copy that arrives late; its record is still written, so only a coordinator whose records commit answers. A read without a leader epoch claims nothing.
- **Writes are numbered** by their leader. At the same epochs only a higher number changes the state, so a copy of an earlier write that arrives late cannot take a later one back. A leader that loads again in its term goes on from the number held.
- **Deleted states leave one number behind,** the floor: a state epoch above that of every state ever deleted. New states start there, so whoever still holds a deleted state in memory is fenced, with no tombstone per state.
- **An alter** starts each partition named anew, without batches, at the state epoch held plus one, or at the floor where none is held. The partition's leader learns of it from its replica of the coordinator group each round, or, without a current one, by a read every 5 s while the group has sessions there, and drops what it holds. A partition that comes into a share session is compared first. A member that returns to a session it left open can be handed records from the old position until then: `follower_max_lag` (10 s) and 5 s more at worst, longer while the coordinator cannot be reached. Its acknowledgements of them are refused.
- The coordinator's leader refuses a claim for anything but a share group with members (`GROUP_NOT_FOUND`; the partition is then answered −1, as Kafka answers a state never initialised). Only it can tell; another node that does not know the member lets the fetch go on.

### Where a group starts

- A partition starts by `share.auto.offset.reset`: `latest` at the high watermark, also for a read_committed group, `earliest` at the log start, `by_duration:` at the first record no older. The resolved start is written before anything is served, so a failover does not move it.
- The group's first claim on a stream writes a state without a start for every partition the stream has. A partition without a state later was added since and starts at offset 0, so nothing written to it before its first fetch is skipped. Kafka does this at the heartbeat, Lotse at the first fetch.
- When the log start passes the group's start (retention, `DeleteRecords`), the next fetch moves it there.

### Fetching

- `ShareFetch` and `ShareAcknowledge` (versions 1 and 2) run on the data partition's leader. Share sessions belong to the node, the connection and the principal that opened them; anyone else naming one is told 122. Closing a session takes the acknowledgements it carries first and then releases the rest.
- **Isolation** is `share.isolation.level`: up to the high watermark, or below the last stable offset without aborted transactions, with what [ADR 0155](0155-kafka-transactions-on-the-native-coordinator.md) built.
- **The leader archives offsets without a record itself** (control batches, records compaction removed, aborted transactions of a read_committed group). Kafka hands out most of them for the client to acknowledge as gaps. A run of gaps costs a write of the state. Where a compacted batch has more holes than the answer can name ranges, holes stay in a range.
- A fetch acquires nothing while it waits, while acknowledgements it carries are not written, or while an earlier request of its connection is unanswered, so no lock runs before the answer can go out.
- **Limits:** 2,000 share sessions per node, as Kafka, of at most 5,000 partitions each and 200,000 in all, beyond which a fetch gets 133; at most 4 MiB and one batch of compacted records decoded per round for all share fetches. Partitions of a session take turns, and the bytes are divided among those with something to read.

### Access and audit

- As `KafkaApis` checks: `READ` on the group for heartbeat, fetch and acknowledge, `READ` on each topic for fetch and acknowledge, `DESCRIBE` to describe, `READ` to alter offsets, `DELETE` to delete them. A topic id the principal may not see is `UNKNOWN_TOPIC_ID` (100), since Kafka cannot find it without the id either; a name it may not describe 29 ([ADR 0165](0165-a-kafka-listener-answers-29-for-a-name-the-principal-may-not-describe.md)). Refusals are audited.
- Altered and deleted share offsets are changes in the audit log, written by the coordinator's leader once they applied, since the metadata pump does not see that group. So is every `DeleteGroups` now, of any kind, which amends ADR 0154.

### Group configs

- Kafka's 27 group configs live in the metadata group per tenant and group id, checked as Kafka checks them, with the broker's bounds fixed at Kafka's defaults. `[kafka] share_*` in the cluster file sets the defaults `group.share.*` sets in Kafka. Ten have an effect, on share groups only: the session timeout, the heartbeat interval, the lock duration, the delivery limit, the record locks, the reset, the isolation, renewing, and the two of the dead-letter topic. The others are kept so that Kafka's tools work.
- They are set through Kafka's config requests for resource type `GROUP` and natively through `AlterGroupConfigs` (key 83) and `DescribeGroupConfigs` (84). Access is that of a topic's configs ([ADR 0156](0156-kafka-acls-as-a-second-authorization-model.md)): the tenant admin role on the group's name or an ACL `AlterConfigs` to set, any role that sees the group (the producer's too) or an ACL `DescribeConfigs` to read; naming a dead-letter topic and switching the copy into it on take more, see below. The legacy `AlterConfigs` replaces a group's configs, as Kafka's controller does.
- **They stay when the group is deleted**, as in Kafka 4.4.0: they may be set before a group exists. They go with the tenant. At most 10,000 groups per tenant hold any.

### Dead-letter topic

- A record rejected or back after its last delivery becomes `archiving`, and that is written. Only then does the partition's leader write it to the topic, and only once the topic has it is it archived. Without a topic it is archived at once.
- **At least once:** a new leader goes on with what is archiving, so a letter whose success the old one could not note is written twice.
- Kafka's record: one per offset with its six `__dlq.errors.*` headers, key and value only with `errors.deadletterqueue.copy.record.enable`. Nothing below the log start is copied. A record too long for the topic is written without key and value, and so is every record of a compressed batch whose record block is longer, decompressed, than the longest batch the topic takes, however short each record is, as in Kafka.
- **Only a tenant admin names the topic and switches the copy on** (maintainer's choice), where Kafka asks for no more than `ALTER_CONFIGS` on the group. The node writes to the topic as the cluster, so whoever names it decides where records go that they may not be able to read, and whoever switches the copy on decides that their keys and values go there. Setting `errors.deadletterqueue.topic.name` to a value that is not blank, or `errors.deadletterqueue.copy.record.enable` to `true`, therefore needs an admin of the whole tenant or of the cluster, by role and never by an ACL, as managing ACLs does (ADR 0156); an admin of a name prefix is not enough. Removing either (deleting the config, setting the topic blank or the copy `false`, leaving it out of a legacy `AlterConfigs`) and repeating what the group holds stay allowed with `ALTER_CONFIGS`, so tools that send a group's whole configs keep working. No other config is affected.
  - The metadata leader judges it on its applied state, for every way in: native, forwarded from a Kafka listener, `lotse mcp`, the SDKs, and `validate_only`, which a Kafka listener forwards for these keys instead of answering itself. A repeated value is left out of the record: an admin's change ahead of it in the log may have removed or replaced it, and the repeat must not bring it back. Another node refuses a native request early from its own state, as the access check does, but only while that state is not behind; it may so refuse a repeat of a topic set a moment ago.
  - The whole change is refused, with `UNAUTHORIZED` natively and `GROUP_AUTHORIZATION_FAILED` (30) in Kafka, and audited as denied. A Kafka listener checks the values first, so an invalid one is 40 for anyone who may alter the group.
- **What else is checked follows Kafka.** A topic that does not exist is taken. Before every write the topic must start with `dlq.` (Kafka's default prefix, fixed here), say `errors.deadletterqueue.group.enable=true` itself, and, Lotse's own rule, be in the group's tenant. It is never created. It follows that a topic opts in for every share group of its tenant, and that a group may name its own opted-in stream. Once an admin named the topic, whoever may alter the group's configs can still send more records there with a lower `share.delivery.count.limit`.
- **A topic never holds a group back:** five tries, 2 to 16 s apart, then the records are archived without a copy, logged and counted; a refusal for good (a full disk, no opt-in) ends it at once. While the node's metadata may be behind, a topic that seems missing or not opted in is looked at again up to 15 times, 2 s apart, before that counts as a try. A write answered `NOT_ENOUGH_REPLICAS_AFTER_APPEND` counts as written: it is in the topic's log, and made again would be there twice. Failures of the topic count for every run due for the same partition of it, where Kafka counts those in the request. At most 16 writes per node, 4 per tenant.

### Throttling and metrics

- A `ShareFetch` counts against the byte rate out ([ADR 0148](0148-throttling-byte-rates-and-connection-limits.md)). An answer over the rate carries its records and the pause; Kafka's is empty although the records were acquired, which locks them for nobody. The connection's next `ShareFetch` that asks for data is held; acknowledgements pass a pause but not a request held before them, since the session's epoch orders them. One fetch takes no more than the rate allows in a whole window, as in Kafka. A pause is at most 10 s and a lock at least 15 s, so a member that acknowledges with its next fetch does not lose its records to one pause.
- `DescribeMetrics` tag 7 and `lotse_share_*` give, per group and partition led, the offsets in flight, the records given up, and the letters written and failed, bounded in number and bytes. Tag 8 names each group's kind, which the console and `lotse mcp` show; neither gives a share group a lag, since it commits no offsets; `DescribeShareGroupOffsets` does.

### Formats and requests

All written only from cluster version 0.5 ([ADR 0127](0127-rolling-upgrades-with-a-cluster-version-and-restart-turns.md)) and read either way:

- the share-state record, internal control type 13: write, delete, alter, gone (states of deleted streams) and init;
- coordinator snapshot version 6: version 5 followed by the share states and the floor, written once any state was held;
- kind value 2 in the group record of version 5, which only nodes of 0.5 read;
- group configs, metadata tag 53 and snapshot section 30.

`ReadShareState` (85) and `WriteShareState` (86) go between nodes only. Below 0.5 every share request but `ShareGroupDescribe`, which finds no group (69), is refused with 35, and on a node that cannot tell with a code the client retries ([ADR 0164](0164-a-node-behind-does-not-call-a-cluster-version-unsupported.md)).

## Consequences

- Kafka's share consumers and group tools read a stream that native and Kafka consumers read as well, unchanged. No data is copied.
- Every settled change costs a commit in the coordinator group, which one leader serves for the cluster. An acknowledgement waits for that commit; while the group has no leader, acknowledgements wait and records that came back are not handed out.
- **Where Lotse differs from Kafka 4.4.0,** besides what is named above (who may name a dead-letter topic and switch the copy on among it): `by_duration` without a record that new starts at the high watermark, where Kafka fails the partition until one comes; the start offset never goes back when a lock on deleted records ends; a partition named twice in an acknowledgement has the batches of both, where Kafka drops the first; a start offset below −1 is refused (42), where Kafka stores it; an unfetched partition is not listed once its members left, and deleting its offsets answers 3 where Kafka answers 0; a change of offsets that meets another change or a write in flight is 14, which clients retry; members of a group are not limited (Kafka: 200).
- Known gaps are in [status](../status.md).
- MCP: `describe_group_configs` and `set_group_config`, which without a value restores the default. Neither asks for `confirm`: no group config deletes records of a stream, and each can be set back, though what a group gave up under a lower limit stays given up. `delete_consumer_group` deletes share groups too.
- SDKs: calls for keys 83 and 84, codecs for 85 and 86, and tag 7; they skip tag 8.
- Tested by unit tests of the state machine, the record and the states, driver tests with failing writes, end-to-end and multi-node scenarios, and the simulation `kafka_share_groups_keep_kafka_s_guarantees_under_faults`, whose oracle is in [testing](../testing.md). Mutation-checked: answering before the write, the member check, the epoch check, the write number, claims, the floor, the wait for the return's write, the delivery limit, archiving before the topic has the record, the topic checks, who may name the topic (the role, the repeat, the change in flight, `validate_only`), the version gates. librdkafka 2.16's share consumer, a preview, was run once by hand against three nodes (implicit and explicit acknowledgement, release, reject, two members); no real share consumer runs in CI before part 5b, which brings Kafka's Java client.
