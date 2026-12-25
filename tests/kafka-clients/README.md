# Kafka clients against Lotse

Real Kafka clients against real Lotse nodes, to prove that a Kafka listener (ADR 0150) answers as a Kafka broker does. The simulation in `crates/lotse-server/tests/kafka.rs` drives the protocol under faults with Lotse's own small Kafka client; these tests use the clients applications use.

## What runs

`run.sh` builds `lotse` with the cargo feature `kafka`, makes the cluster's CA and node certificates with `lotse certs`, and starts three nodes on loopback, at 127.0.0.1, 127.0.0.2 and 127.0.0.3, each with a Kafka listener for the tenant `default` on the same port of its own address, as on three machines. An admin with a client certificate sets the passwords of five users, each getting a SCRAM-SHA-512 and a SCRAM-SHA-256 credential (`crates/lotse-node/examples/set_password.rs`): `kafka`, who the clients sign in as with SASL SCRAM-SHA-512, `kafka-256` (SCRAM-SHA-256), `kafka-plain` (PLAIN) and `kafka-quota` (under a client quota), these four bootstrap admins in the cluster file, and `kafka-app`, no admin, whose role bindings in the tenant `default` (`set_password --bind`) make it a producer and consumer of the names starting with `app-`, a consumer of those starting with `readonly-` and of the groups starting with `reader-`, and nothing else. Every connection is TLS, and the clients check the nodes' host names against the cluster's CA.

`test_basic.py` uses librdkafka through confluent-kafka 2.16:

| Test | What it checks |
| --- | --- |
| `test_admin_creates_and_describes_a_topic` | `CreateTopics` with configs, `Metadata` (partitions, leaders, replicas, in-sync replicas), `DescribeConfigs`, `TOPIC_ALREADY_EXISTS` |
| `test_produce_and_consume` | 1,000 messages to three partitions with an idempotent producer and `acks=all`, once each with gzip, snappy, lz4 and zstd; a consumer with `assign` reads them all, in order, with keys, values, headers and timestamps |
| `test_offsets_for_times` | `ListOffsets` by time (the first record at or after it, within a batch), after the last record, and the watermarks |
| `test_sasl_scram_sha_512` | signing in, and a wrong password and an unknown user refused as an authentication error |
| `test_auto_created_topic` | a producer's `Metadata` creates a missing topic, as Kafka's `auto.create.topics.enable` |

`test_groups.py` covers consumer groups (ADR 0154) with the same clients:

| Test | What it checks |
| --- | --- |
| `test_classic_group_splits_partitions` | two consumers with `group.protocol=classic` split a six-partition topic, each owning some partitions and none twice; every message is read once between them; their commits are where each partition ended, and a third consumer resumes there and reads only what came after; the admin client lists and describes the group as a stable classic group with both members' partitions |
| `test_consumer_protocol_group_splits_partitions` | the same with `group.protocol=consumer` (KIP-848, `ConsumerGroupHeartbeat`), the group listed and described as a consumer group |
| `test_rebalance_after_a_consumer_closes` | with each protocol, once one of two consumers closes, the other owns every partition, starts from the closed one's commits and reads what follows, nothing twice |
| `test_admin_lists_describes_and_deletes_groups` | `list_consumer_groups` and `describe_consumer_groups` (stable with one member and the `range` assignor, then empty), `list_consumer_group_offsets`, `alter_consumer_group_offsets` on the empty group, `delete_consumer_groups`, after which the group is not listed and has no offsets |

`test_transactions.py` covers transactions (ADR 0155), each test with its own transactional id and topics:

| Test | What it checks |
| --- | --- |
| `test_commit_is_seen_by_read_committed` | `init_transactions`, a transaction over three partitions committed, and a read_committed consumer reads all of it |
| `test_abort_is_never_seen` | an aborted transaction, then a committed one: read_committed reads only the second, read_uncommitted both, neither the markers |
| `test_consume_transform_produce_exactly_once` | a classic group member reads an input topic and writes each value's transform in a transaction with its positions (`send_offsets_to_transaction`); the first run crashes after writing a third batch without ending its transaction, the second resumes from the committed offsets, and the output read with read_committed holds every input value exactly once |
| `test_older_producer_is_fenced` | a second producer's `init_transactions` with the same transactional id fences the first, whose commit fails with a fatal `_FENCED`; the second commits |
| `test_transaction_timeout_aborts` | with `transaction.timeout.ms` 5,000 the coordinator aborts a transaction left open for 8 s: the commit fails, read_committed sees nothing of it, and a new producer with the same transactional id commits |

`test_admin.py` covers part 4 (ADRs 0156 to 0161): Kafka's ACLs, the sign-in mechanisms, user credentials, deleting records and the admin and describe requests. librdkafka through confluent-kafka where it has a call; where it has none, kafka-python 3.0.13, a Kafka client written independently of librdkafka and of Lotse:

| Test | What it checks |
| --- | --- |
| `test_acls_create_describe_delete` | `create_acls` of four entries (literal, prefixed, `*`, and a literal name holding `*`, which Kafka 4.4.0 takes), creating one that exists, `describe_acls` with an `ANY` filter and with `MATCH` (the literal and the prefixed entry that apply to a name), `delete_acls` answering what it removed |
| `test_a_deny_acl_stops_a_producer_a_role_would_allow` | a deny on `Write` for the signed-in user, a cluster admin by role, refuses its produce with `TOPIC_AUTHORIZATION_FAILED`, while the topic is still described and read; deleting the ACL lets it write again |
| `test_a_user_without_admin_roles_gets_what_its_role_bindings_allow` | as `kafka-app`: it writes and reads a topic of its producer and consumer bindings; its write to a topic it only consumes is refused with `TOPIC_AUTHORIZATION_FAILED`, as Kafka refuses a `Write` to a topic the principal may describe, while it still reads what an admin wrote there; listing every topic leaves out one it has no binding for; creating a topic outside its bindings is refused with `TOPIC_AUTHORIZATION_FAILED` |
| `test_scram_sha_256_and_plain_sign_in` | users signed in with SCRAM-SHA-256 and with PLAIN produce and consume; a wrong password and an unknown user are refused alike |
| `test_user_scram_credentials` | `alter_user_scram_credentials`: both mechanisms of one user in one request `DUPLICATE_RESOURCE` (Kafka's controller takes a user once per request), one request each works, 16,385 iterations `UNACCEPTABLE_CREDENTIAL`; `describe_user_scram_credentials` lists mechanisms and iterations; the user signs in with each mechanism and not with a wrong password; deleting SCRAM-SHA-256's leaves SCRAM-SHA-512's, deleting it again `RESOURCE_NOT_FOUND` |
| `test_delete_records_moves_the_earliest_offset` | `delete_records` answers the new low watermark, `list_offsets` earliest is there and a consumer from the start reads from there; an offset at or below the start answers the start, one beyond the high watermark `OFFSET_OUT_OF_RANGE`, −1 deletes everything |
| `test_describe_producers_and_transactions` | (kafka-python) a committed and an open transaction from librdkafka: `describe_transactions` (`CompleteCommit`; `Ongoing` with its partition and start), `list_transactions` by state, `describe_producers` (the open one with its start offset) |
| `test_leaders_reassignments_and_log_dirs` | (kafka-python) `ApiVersions` offers the part-4 requests and not the telemetry ones; an unclean election of partitions with a leader `ELECTION_NOT_NEEDED`; cancelling a reassignment that is not under way `NO_REASSIGNMENT_IN_PROGRESS`, nothing listed; `describe_log_dirs` (one directory per node, each replica) and `describe_topic_partitions` |
| `test_client_quota_throttles_a_producer` | (kafka-python's `AlterClientQuotas` and `DescribeClientQuotas` messages, which neither Python admin client has a call for) the default user refused with `INVALID_REQUEST`; a user's `producer_byte_rate` set and described; librdkafka producing as that user reports `throttle_time_ms` in its statistics |

The delegation token requests have no call in either Python client, so only Lotse's own test client (`crates/lotse-server/tests/kafka.rs`) speaks them.

Share groups (KIP-932, ADR 0166) have no test here yet: Lotse's own test client speaks them in `crates/lotse-server/tests/kafka.rs`, and part 5b brings Kafka's Java client. librdkafka 2.16 has a share consumer it calls a preview (`ShareConsumer` in confluent-kafka); tried once by hand against these three nodes, two members shared 300 messages with none read twice, and in explicit mode released messages came back once and rejected ones did not.

After a produce refused with `TOPIC_AUTHORIZATION_FAILED` librdkafka logs `PARTCNT ... partition count changed from 1 to 0` at notice level. That is the client, not the broker: its `rd_kafka_handle_Produce_error` marks the topic as failed for good (`rd_kafka_topic_set_error`), which sets its partition count to 0 whatever `Metadata` said, and it does the same against Kafka 4.4.0, whose `KafkaApis.handleProduceRequest` answers a missing `Write` with 29 as well. With `LOTSE_KAFKA_DEBUG=topic,metadata,protocol,msg` the line follows the `ProduceResponse` (`TOPICERROR`), and every `Metadata` answer before it named the topic with its partition.

librdkafka 2.16 speaks Kafka's transaction version 1: it sends `EndTxn` v1, `AddPartitionsToTxn` v0, `AddOffsetsToTxn` v0, `TxnOffsetCommit` v3 and `Produce` v10, as `LOTSE_KAFKA_DEBUG=protocol,eos` shows.

A Lotse partition's first offset need not be 0, as its log is its Raft log, so the tests compare commits with each partition's high watermark rather than with a count of messages.

Where Lotse answers otherwise than Kafka, the broker is fixed, never the test.

## Running

```sh
pip install 'confluent-kafka==2.16.*' 'kafka-python==3.0.13'    # confluent-kafka's wheels bundle librdkafka
make kafka-clients-test                  # or tests/kafka-clients/run.sh -k offsets, arguments go to unittest
```

It needs Linux, where all of 127.0.0.0/8 is loopback; macOS answers only 127.0.0.1 unless the other addresses are added to `lo0`. On a failure the script prints the end of every node's log; `KEEP=1` keeps the cluster's directory, and `LOTSE_KAFKA_DEBUG=cgrp,protocol` turns on librdkafka's debug output (its `debug` setting) for the group tests' consumers, the transaction tests' producers and group members, and every librdkafka client of the admin tests. CI runs it in the job `kafka-clients`.
