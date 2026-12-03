# Kafka clients against Lotse

Real Kafka clients against real Lotse nodes, to prove that a Kafka listener (ADR 0150) answers as a Kafka broker does. The simulation in `crates/lotse-server/tests/kafka.rs` drives the protocol under faults with Lotse's own small Kafka client; these tests use the clients applications use.

## What runs

`run.sh` builds `lotse` with the cargo feature `kafka`, makes the cluster's CA and node certificates with `lotse certs`, and starts three nodes on loopback, at 127.0.0.1, 127.0.0.2 and 127.0.0.3, each with a Kafka listener for the tenant `default` on the same port of its own address, as on three machines. An admin with a client certificate sets the password of the user `kafka` (`crates/lotse-node/examples/set_password.rs`); the clients sign in as that user with SASL SCRAM-SHA-512 over TLS and check the nodes' host names against the cluster's CA.

`test_basic.py` uses librdkafka through confluent-kafka 2.12:

| Test | What it checks |
| --- | --- |
| `test_admin_creates_and_describes_a_topic` | `CreateTopics` with configs, `Metadata` (partitions, leaders, replicas, in-sync replicas), `DescribeConfigs`, `TOPIC_ALREADY_EXISTS` |
| `test_produce_and_consume` | 1,000 messages to three partitions with an idempotent producer and `acks=all`, once each with gzip, snappy, lz4 and zstd; a consumer with `assign` reads them all, in order, with keys, values, headers and timestamps |
| `test_offsets_for_times` | `ListOffsets` by time (the first record at or after it, within a batch), after the last record, and the watermarks |
| `test_sasl_scram_sha_512` | signing in, and a wrong password and an unknown user refused as an authentication error |
| `test_auto_created_topic` | a producer's `Metadata` creates a missing topic, as Kafka's `auto.create.topics.enable` |

Where Lotse answers otherwise than Kafka, the broker is fixed, never the test.

## Running

```sh
pip install 'confluent-kafka==2.12.*'    # its wheels bundle librdkafka
make kafka-clients-test                  # or tests/kafka-clients/run.sh -k offsets, arguments go to unittest
```

It needs Linux, where all of 127.0.0.0/8 is loopback; macOS answers only 127.0.0.1 unless the other addresses are added to `lo0`. On a failure the script prints the end of every node's log; `KEEP=1` keeps the cluster's directory. CI runs it in the job `kafka-clients`.
