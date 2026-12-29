# 167. A leader of an empty stream partition writes no no-op

- Status: Proposed
- Date: 2026-12-26

## Context
A Raft index i is log offset i − 1 (ADR 0046). A new leader writes a no-op entry, so the first leader of a new
partition took offset 0 and the first record a client produced got offset 1. Kafka clients treat a new partition
as starting at 0: franz-go's own tests failed on it, and Kafka's `kafka-consumer-groups.sh` showed a lag of 1 on
partitions that never held a record.

The no-op exists so that a leader can commit what earlier terms left in the log. A leader whose log is empty (no
entry and no snapshot) has nothing of that kind: a committed entry is in the log of every leader that follows.

## Decision
- `lotse_raft::Config::skip_noop_on_empty_log` (off by default): a new leader whose last index is 0 writes no
  entry. With any entry or a snapshot it writes the no-op as before.
- `RaftGroup::term_started(applied)` says whether this node leads and has applied what the term began with: the
  no-op, or nothing when it wrote none. `read_index` waits for the same point to commit.
- The broker sets the option for stream partition groups only. Queue, metadata, coordinator and audit groups keep
  the no-op. Code that serves a stream partition asks `Replica::term_started`, not for an applied entry of the
  term: an empty partition has none.
- No format changes and no cluster version: a node of an earlier release writes the no-op when it leads, which
  is safe either way.

## Consequences
- With no entry there is no term in the log: `OffsetForLeaderEpoch` answers a term up to the leader's own with the log's start, as Kafka does.
- A new stream partition starts at offset 0 and an empty one shows no lag.
- Gaps in offsets after later elections remain, as ADR 0150 says.
- A partition that existed before this release keeps its offsets.
