# Apache Kafka's own suites against Lotse

The tools and test suites of Kafka users against three real Lotse nodes (ADR 0168). `tests/kafka-clients` checks single requests with librdkafka and kafka-python; these run what operators and applications run. Where Lotse answers otherwise than Kafka, the broker is fixed, never the test.

| Make target | What runs |
| --- | --- |
| `kafka-franz-test` | franz-go v1.22.5's own integration tests (`franz.sh`), over a proxy that signs in with a certificate |
| `kafka-scripts-test` | Kafka 4.4.0's `kafka-*.sh` tools (`scripts.sh`): topics, console clients, groups, configs, ACLs, offsets, record deletion, log directories, elections, reassignments, delegation tokens, share groups |
| `kafka-java-test` | the Java clients (`java/Clients.java`): idempotent produce, classic and KIP-848 groups, transaction version 2, share groups, the admin client; and Kafka Streams (`java/Streams.java`): an exactly-once word count rebuilt from its changelog |
| `kafka-connect-test` | Kafka Connect standalone (`connect.sh`): a file source and sink across a worker restart |

All need Linux and Python 3; franz-go needs Go 1.26, git and socat, the others Java 17 and curl. `KEEP=1` keeps the node logs of a failed run.

They run on pull requests that touch what a Kafka client can see and on every release tag, where franz-go's heavier tests produce 500,000 records instead of 50,000. The workflow is not a required check: a path-filtered check would block pull requests that do not touch those paths.

## Known failures

Three of franz-go's regex tests (`TestConsumeRegex`, `TestConsumeRegexShareSkipsInternal`, `Test848RegexBrokerResolves`) need an internal topic, which Lotse does not have yet. They are not skipped. A failing run ends with the line `franz-go failures beyond the known ones:`, which should say `none`.

Kafka Streams keeps its consumers on the classic group protocol, so KIP-848 is not tested under Streams.
