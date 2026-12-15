# 161. DeleteRecords writes a log start into the log

- Status: Proposed (the rulings below await the maintainer's confirmation)
- Date: 2026-12-13

## Context

Kafka's `DeleteRecords` (API key 21) moves a partition's log start forward: records below the offset given are no longer read, `ListOffsets` earliest answers the new start, and a fetch below it is `OFFSET_OUT_OF_RANGE`. Kafka keeps this start per replica (`logStartOffset`), raises it on the leader at once, hands it to followers in fetch answers, and answers the request only once every replica's start has reached the offset (`DelayedDeleteRecords`). Its segments go later, whole, when the log cleaner's retention pass runs.

Lotse has no such start. A partition's log starts where retention last cut, and retention cuts only at snapshot points that are segment bases ([ADR 0046](0046-retention.md)), so a follower that has fallen behind installs a snapshot that holds everything still kept. Every replica applies the same log, which is also the Raft log, so state that every replica must agree on is written into it. Part 4 of the Kafka work ([ADR 0150](0150-kafka-clients-speak-to-lotse-through-listeners-in-the-node.md)) needs `DeleteRecords`, and native clients and `lotse mcp` want the same thing.

## Decision

**A partition's leader writes the new start as one log-start control batch, which every replica applies, raising its logical log start; readers start at the higher of the physical and the logical start; retention later drops the segments wholly below it. A native `DeleteRecords` (key 82) carries it, and Kafka's `DeleteRecords` runs as the native request.**

### The batch and the state

- **The log-start batch** is an internal control batch (control type 12, `InternalControl::LogStart`) whose one record's value is the offset, a little-endian `u64`, outside any transaction and without a producer. It is a format of cluster version 0.5 (`version::KAFKA_SINCE`): a leader writes one only while 0.5 is in force, and every release reads it.
- **Every replica applies it,** raising its logical log start to the offset if that is higher: the start never moves back. A failover, a restart (the log applied again) and a snapshot install all keep it. The logical start rides in the transaction state's part of a snapshot, after its decisions section, written only once a batch raised it, and read as 0 from a snapshot without it.
- **`Replica::log_start`** is the start every reader uses: the higher of the physical start, the applied logical start and the start of any log-start batch this replica holds but has not applied. The last counts because a new leader applies the entries of earlier terms only once an entry of its own term commits: until then a delete an earlier leader acknowledged is in its log (Raft's leader completeness) but not applied, and a reader must not see the records it removed. Such a batch may yet be truncated if it was never committed; a start shown from it can then fall back, but only for a delete that was never acknowledged, as Kafka's leader shows its start before its followers have it.
- **A start inside a batch:** a fetch from it answers the whole batch that holds it, records below the start included, as Kafka answers a fetch from inside a batch; clients drop the records below the offset they asked for. Lotse's own readers and the simulation start at batch bases.
- **Readers start there:** the native and Kafka `Fetch` (below it `OFFSET_OUT_OF_RANGE` and `log_start_offset` it), `ListOffsets` earliest (and Kafka's earliest local), the lookups by time (a batch the start cuts through counts by its records from the start on, and the native answer names the start; a newest timestamp below the start is none), `OffsetForLeaderEpoch` below every term held, the oldest timestamp `DescribeMetrics` reports, its `log_start`, conditional deletes ([ADR 0063](0063-conditional-delete.md)) and Kafka's `Produce` answer. A consumer group whose committed position falls below it goes on from it, as from a start retention moved (ADR 0046). Queues never get the batch.
- **Retention cuts by the applied start only:** a stream's retention point is at least the physical or applied logical start, and the cut goes, as always, to the newest boundary at or below the point, so only segments wholly below the start go, never part of one, and every replica cuts at its own boundaries. A log-start batch not yet applied never moves a cut. Compaction, the last stable offset and the aborted ranges are unchanged: aborted ranges below the start are forgotten as below a cut.
- **The batch takes an offset of its own,** as Raft's entries and transaction markers do: the high watermark moves past it, and a Kafka consumer meets it as an empty batch it skips (`lotse_kafka::batch::to_kafka`, as every batch that is not data); the SDKs read it as a control batch and skip it (`ControlKind` 12). Kafka's `DeleteRecords` writes nothing to the log.

### `DeleteRecords` (native, key 82)

- Served by each partition's leader, once it has applied an entry of its own term (before that its high watermark can lag offsets already read), else `NOT_LEADER` with the leader. Per partition: an offset, or −1 for the high watermark (`delete_records::HIGH_WATERMARK`); above the high watermark `OFFSET_OUT_OF_RANGE` with nothing written; at or below the applied start nothing written and that start answered; else one batch, also when only a log-start batch not yet applied covers the offset (that batch may never commit, so a delete is never acknowledged by a start that can fall back; the request's own batch, applied after it, settles it), answered once applied with the start it raised as `low_watermark`, or `REQUEST_TIMED_OUT` at the request's timeout. Below cluster version 0.5 `UNSUPPORTED_VERSION`, nothing written. A stream whose `cleanup.policy` is `compact` alone is refused (`INVALID_REQUEST`): its records go by key, not by offset.
- **Audited:** every delete answered as written goes to the audit log ([ADR 0149](0149-an-audit-log-in-a-replicated-hash-chained-group.md)). The batch is a write of the partition's group, which the metadata pump does not copy, so the leader's node records it as its own event, as it records sign-ins and denials: kind `change`, action `DeleteRecords`, the principal and mechanism, the tenant, the stream as the resource, the client's address, and the partition with the applied start before and after as JSON. No new audit format: a node event of an existing kind. A delete that wrote nothing is not recorded.
- Access: the ACL operation `DELETE` on the topic, by role the tenant admin's, as a purge ([ADR 0064](0064-purge-and-requeue.md)); the producer and consumer roles do not delete.
- The answer is given once the leader applied its batch, which needs a Raft majority to hold it; Kafka waits until every replica's start has moved. A follower behind may serve reads below the start for as long as it may lag ([ADR 0116](0116-followers-answer-listoffsets-and-stop-serving-when-they-lag.md)).
- The Rust client has `delete_records(stream, partition, offset)`, `None` for the high watermark, retried after a lost answer (a delete sent twice deletes once). `lotse mcp` has `delete_records` (a stream, a partition and an offset, every committed record without one), which runs only with `confirm` the stream's name, as `delete_resource` and `purge_queue` do ([ADR 0134](0134-lotse-mcp-a-separate-command-for-ai-agents.md)), and answers with the new log start. The SDKs read and write the request and its answer, which are in the golden vectors; none has a call for it yet.

### Kafka's `DeleteRecords` (versions 0 to 2)

- Each topic in the listener's tenant as Kafka's `handleDeleteRecordsRequest` checks it, with Lotse's rule that what a principal may not see is unknown to it ([ADR 0039](0039-tenants-and-roles.md)): a topic it does not see is `UNKNOWN_TOPIC_OR_PARTITION` (3); one it sees but may not delete from `TOPIC_AUTHORIZATION_FAILED` (29), audited as a denial; a node whose state may be behind ([ADR 0145](0145-a-node-behind-does-not-call-a-name-unknown.md)) `NOT_LEADER_OR_FOLLOWER` (6). Then each partition: one the topic does not have 3; an offset below −1 `OFFSET_OUT_OF_RANGE` (1); a `compact`-only topic `POLICY_VIOLATION` (44); while 0.4 is in force `UNSUPPORTED_VERSION` (35); nothing is sent for any of these. The rest go as one native request to the leader's handler; its codes map as every Kafka answer's do, a failed partition's `low_watermark` is −1.
- `DeleteRecords` enters the `ApiVersions` table at versions 0 to 2.

### Rulings awaiting confirmation

1. An offset at or below the log start is not an error: nothing is written and the current start is the answer, as Kafka's `maybeIncrementLogStartOffset` leaves a start that is further (the plan said `OFFSET_OUT_OF_RANGE`).
2. The request is answered once the leader applied the batch, not once every replica's start moved as in Kafka.
3. The log-start batch takes an offset in the log, which Kafka's `DeleteRecords` does not.
4. The tenant admin role, not the producer role, deletes records natively.

### Checked

Against Kafka 4.4.0's `Partition.deleteRecordsOnLeader`, `UnifiedLog.maybeIncrementLogStartOffset` and `KafkaApis.handleDeleteRecordsRequest`: a `compact`-only topic is 44, checked first; −1 is the high watermark; any other negative offset 1; an offset above the high watermark 1; one at or below the start changes nothing and succeeds (ruling 1 holds); Kafka authorizes before it looks the topic up, which Lotse's visibility rule reverses for topics the principal may not see. With librdkafka through confluent-kafka (`tests/kafka-clients/test_admin.py`): `delete_records` answers the new low watermark, `list_offsets` earliest is the new start, a consumer from the start reads from there and never sees the log-start batch, an offset at or below the start answers the start, one beyond the high watermark is 1, and −1 deletes everything.

## Consequences

- One mechanism serves native clients, Kafka clients and, later, `lotse mcp`: the start is replicated state, so nothing beyond the log and the snapshot keeps it, and a replica that installs a snapshot has it.
- Records below the start stay on disk until the segment holding the start closes and retention's next cut; a stream with large segments frees its space late, as Kafka's does.
- Every reader of a partition's start must ask the replica, never the log: a reader that reads the log's start serves deleted records. The mutation checks hold the replicated rule (applied by every replica, kept in snapshots, never moving back) and the readers (native and Kafka fetch, `ListOffsets`).
- A Kafka consumer reading across a delete sees one more empty batch; offsets stay dense for Lotse's own readers.
