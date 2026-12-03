# 151. Nodes tell each other which groups they lead

- Status: Accepted
- Date: 2026-12-02

## Context

A Kafka client asks any broker for `Metadata` and sends each partition's produce and fetch to the leader that answer names. It does not ask the partition's replicas, and it has no other way to find a leader: a partition answered with `LEADER_NOT_AVAILABLE` is retried after the client's backoff, again and again, while a leader is up all along.

A Lotse node knows the leader only of the groups it hosts. For any other group its native `Metadata` names the voters and no leader, and the native clients ask a voter, which answers `NOT_LEADER` with the leader (ADR 0026). Kafka's `Metadata` (ADR 0150) was built on that answer, so a Kafka client that asked a node hosting none of a partition's replicas never learned its leader. In a cluster of more nodes than the replication factor, that is most partitions for most nodes.

## Decision

**Every node tells every node of its view which groups it leads, with their terms, in a node frame of its own. Kafka's `Metadata` names that leader, and its term as the leader epoch, for every partition whose group the answering node does not host.**

- The frame is `LeaderReport`: the first byte 2 (a Raft frame's is 1), the sender, and each group with its term (`crates/lotse-server/src/wire.rs`). A node names a group only while it leads it and a quorum of voters answered a round it sent within an election timeout (ADR 0095), so a deposed leader that has not heard of the new term yet, or one cut off from the others, claims nothing.
- A node sends its report to every member it links to every `LEADER_REPORT_INTERVAL` (2 s), and sooner when the set of groups and terms it names changes, but then at most once a heartbeat interval (100 ms by default). A failover is known to the other nodes about a heartbeat after the new leader is heard by a quorum. A node it knows only from the metadata leader's node list (ADR 0050) gets no report.
- A link holds at most one report waiting to be sent, apart from its queue of Raft frames: a newer report replaces it, and it is sent before the next Raft frame. A report never pushes a Raft frame out of the queue.
- The receiver keeps one entry per group (`crates/lotse-server/src/leaders.rs`): the report with the highest term wins; a report naming a group at a lower term than the entry's is stale and changes nothing; a report that leaves out a group the sender's entry holds removes that entry; an entry not reported again within three intervals (6 s) is forgotten, so a crashed leader is not named for longer than that. The map holds at most one entry per group reported within those 6 s.
- On a network that verifies peers (ADR 0037) a node reports only for itself: a report whose sender is not the node the connection proved to be is dropped with the connection, as such a Raft frame would be. A report from a node this node knows only from the metadata leader (ADR 0050) is skipped and the link kept, since this node catches up through that link's metadata group frames.
- The receiver keeps only the newest report of each sender until its main loop takes it.
- The frame is written only while the cluster version is at least 0.5 (`KAFKA_SINCE`, ADR 0127) and read either way: a node of 0.4 refuses a frame whose first byte it does not know and drops the link, so during a rolling upgrade from 0.4 nothing is sent.
- Kafka's `Metadata` answers a group the node hosts from its replica, as before, and any other from the reports. A group no report names is answered `LEADER_NOT_AVAILABLE` with leader -1, as before.

A report is a hint for clients, never a safety decision: a client sent to a node that no longer leads gets `NOT_LEADER_OR_FOLLOWER` and asks again.

### Alternatives weighed

- **The preferred voter, with KIP-951 hints.** Name the group's preferred leader (ADR 0050, ADR 0113), which every node computes the same, and let the produce and fetch answers of a wrong broker carry the current leader, as KIP-951 lets a broker do. No new frame, but the first request after every failover goes to the wrong node, and clients older than KIP-951 (or those that ignore it) only retry after their backoff.
- **Asking a voter on demand.** The node answering `Metadata` asks one of the group's voters, as a native client does. Always current, but every `Metadata` of many partitions waits for a round trip to several nodes, and a slow or absent voter holds the whole answer up.

## Consequences

- A Kafka client learns every partition's leader from any node, and a failover within about one election plus a link's latency.
- Each node sends one small frame (13 bytes and 16 per group it leads) to each other member every 2 s and on a change, at most once a heartbeat interval: during a mass failover or while a quorum flaps, at most one report per peer per heartbeat, never one per round. At most one report waits per link and one per sender at the receiver, and a report never displaces a Raft frame from a link's queue of 256. The cost grows with groups times nodes, as Raft's heartbeats already do.
- What a node says about another group's leader can be up to 6 s old after that leader crashed without a successor, and the term it names may be behind by an election; Kafka clients handle both, since a wrong leader answers `NOT_LEADER_OR_FOLLOWER`.
- The native `Metadata` answer is unchanged: native clients still find a leader through the voters.
- MCP: no tools; this changes what Kafka clients are told, nothing an operator or agent asks for.
