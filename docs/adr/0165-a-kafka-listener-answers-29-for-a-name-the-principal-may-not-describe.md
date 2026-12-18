# 165. A Kafka listener answers 29 for a name the principal may not describe

- Status: Proposed
- Date: 2026-12-18

## Context

[ADR 0039](0039-tenants-and-roles.md) makes what a principal may not see unknown to it, and every request on every protocol followed that: a stream the principal had no role or ACL for was `UNKNOWN_TOPIC_OR_PARTITION` (3), indistinguishable from a stream that is not there. Kafka does it the other way round. It authorizes by name first and looks for the topic after: a client that may not describe or use a topic gets `TOPIC_AUTHORIZATION_FAILED` (29) whether or not the topic exists, and only a client that is allowed gets 3 for a name that is missing. Kafka's clients depend on it: librdkafka zeroes a topic's partition count itself after a 29 on `Produce` (the "partition count changed from 1 to 0" it logs is its own reaction, also against Kafka), and operators read a 29 as "my credentials lack a binding", a 3 as "the topic is not there". The deviation was a known gap in `docs/status.md` since part 4 and showed in the first real-client run.

Answering 29 only for topics that exist, but a role forbids, would tell a principal which names exist, which ADR 0039 rules out. Kafka does not do that either, since its answer does not depend on existence.

## Decision

**On a Kafka listener, a topic named in a request that the principal's view lacks is `TOPIC_AUTHORIZATION_FAILED` when the principal may not describe that name, and otherwise as before** (3, `UNKNOWN_TOPIC_ID` for an id, `LEADER_NOT_AVAILABLE` or `NOT_LEADER_OR_FOLLOWER` for a node that may be behind, ADR 0145). "May not describe" is the check a listing applies: `Access::may` for `Operation::Describe` on the tenant and the name, a role or an ACL allowing it and no ACL denying it (ADR 0156). It depends on the principal, its host and the name alone, never on whether a stream of that name exists, so the answer tells nothing that a request for a name no stream has does not tell too.

`client::kafka::unseen_code` makes the decision for `Metadata` (a named topic), `Produce`, `Fetch`, `ListOffsets`, `DeleteRecords`, `OffsetCommit`, `OffsetFetch`, `TxnOffsetCommit` and `AddPartitionsToTxn` (versions 0 to 3), and `DescribeProducers`. A topic asked for by id stays unknown by id, as Kafka cannot find it without the id either. A name Kafka cannot spell stays 3. No audit record is written for a name that has no stream: there is no resource to name; a refusal of a visible stream is audited as before.

Everything that lists topics is unchanged: a request for every topic, `DescribeTopicPartitions`' listing and `ListConfigResources` leave out what the principal may not see. `ElectLeaders`, `AlterPartitionReassignments`, `ListPartitionReassignments`, `DescribeConfigs`, `AlterConfigs`, `IncrementalAlterConfigs`, `CreatePartitions`, `DeleteTopics` and `DescribeTopicPartitions` for a named topic keep 3, because they are judged by role alone or already hide the name together with its audit trail (ADR 0160); Kafka answers 29 there too, and these stay open gaps in `docs/status.md`. The native protocol is unchanged: it keeps ADR 0039's answer.

## Consequences

- A librdkafka client with no binding for a topic sees the 29 it sees against Kafka, with the same reaction.
- No new fact leaks: a principal with no right to describe `orders` gets 29 for `orders` and for `nope` alike, and one that may describe both gets 3 for `nope`. A binding by prefix does give a principal an answer by name: it may find out which prefixes it may describe by asking, which it can already read from `WhoAmI`.
- Tests: `a_produce_without_the_producer_role_is_refused_with_29` (existing and missing name, `Metadata` by name and in a listing, and a principal that may describe every name, 3), `without_delete_rights_the_answer_is_29` and `a_topic_the_principal_may_not_read_is_29_in_describe_producers`. Mutation: making `unseen_code` return its `unknown` argument fails all three.
- ADR 0039 stands for the native protocol and for every listing; this ADR amends it for the named topics of a Kafka request.
