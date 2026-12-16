"""Transactions through librdkafka (confluent-kafka) against a Lotse cluster's Kafka listener (ADR 0155).

run.sh starts the cluster and passes it in the environment, as for test_basic.py. A transactional producer
(InitProducerId with a transactional id, AddPartitionsToTxn, EndTxn) commits and aborts, read_committed consumers see
only what was committed, a consumer's offsets go into the transaction (AddOffsetsToTxn, TxnOffsetCommit), a second
producer with the same transactional id fences the first, and the coordinator aborts a transaction that outlives its
timeout. Each test has its own transactional id and topics and expects what Apache Kafka 4.4.0 answers. Where Lotse
answers otherwise, the broker is fixed, never the test.
"""

import os
import time
import unittest
from collections import Counter

from confluent_kafka import Consumer, KafkaError, KafkaException, Producer, TopicPartition
from confluent_kafka.admin import AdminClient

from test_basic import WAIT, config, create_topic, unique, wait_for_leaders

PARTITIONS = 3

# How long a test waits for what it reads to arrive, s.
READ_WAIT = 30


def debug(settings):
    """librdkafka's debug output when LOTSE_KAFKA_DEBUG names its contexts (`eos,protocol` names every request with
    its version)."""
    if os.environ.get("LOTSE_KAFKA_DEBUG"):
        settings["debug"] = os.environ["LOTSE_KAFKA_DEBUG"]
    return settings


def transactional(txn_id, **extra):
    """A transactional producer, initialised: InitProducerId with `txn_id` has been answered."""
    producer = Producer(config(**debug({"transactional.id": txn_id, "linger.ms": 5, **extra})))
    producer.init_transactions(WAIT)
    return producer


def reader(isolation, **extra):
    return Consumer(
        config(
            **{
                "group.id": unique("reader"),
                "enable.auto.commit": False,
                "isolation.level": isolation,
                "enable.partition.eof": True,
                **extra,
            }
        )
    )


def read_until(topic, isolation, expected, partitions=PARTITIONS):
    """What a consumer with `isolation` reads from `topic`, each partition from its start, once it holds every value
    of `expected` (a list; repeats count) and then every partition has reported its end; values in partition and
    offset order. Fails after READ_WAIT s with what it read.

    A read_committed consumer sees a transaction only once its markers are written, which follows the `EndTxn`
    answer, and reports the end of a partition at its last stable offset: a reader that stopped at the first ends it
    saw could stop before the markers and read nothing. So the test names what must arrive, and an exclusion is only
    proven by values committed after what must not be seen, on every partition."""
    consumer = reader(isolation)
    try:
        consumer.assign([TopicPartition(topic, p, 0) for p in range(partitions)])
        got = []
        at_end = set()
        deadline = time.monotonic() + READ_WAIT
        want = Counter(expected)
        while not (Counter(v for (_, _, v) in got) >= want and len(at_end) == partitions):
            if time.monotonic() > deadline:
                values = [v for (_, _, v) in sorted(got)]
                raise AssertionError(
                    f"{topic} ({isolation}): after {READ_WAIT} s read {values}, waiting for {sorted(expected)}"
                )
            msg = consumer.poll(0.5)
            if msg is None:
                continue
            if msg.error():
                if msg.error().code() == KafkaError._PARTITION_EOF:
                    at_end.add(msg.partition())
                    continue
                raise KafkaException(msg.error())
            at_end.discard(msg.partition())
            got.append((msg.partition(), msg.offset(), msg.value().decode()))
        return [v for (_, _, v) in sorted(got)]
    finally:
        consumer.close()


def one_per_partition(name, partitions=PARTITIONS):
    """Values produce_values puts one on each partition: committed after what a test must not see, they prove a
    read_committed reader is past that transaction's markers everywhere."""
    return [f"{name} {p}" for p in range(partitions)]


def produce_values(producer, topic, values, partitions=PARTITIONS):
    """Produces `values` round-robin over the partitions and waits for every delivery; fails on any error."""
    errors = []

    def report(err, _msg):
        if err is not None:
            errors.append(err)

    for i, v in enumerate(values):
        producer.produce(topic, value=v.encode(), partition=i % partitions, on_delivery=report)
        producer.poll(0)
    remaining = producer.flush(WAIT)
    if errors:
        raise AssertionError(f"{len(errors)} deliveries failed, the first: {errors[0]}")
    if remaining:
        raise AssertionError(f"{remaining} messages not delivered within {WAIT} s")


class TransactionTest(unittest.TestCase):
    def setUp(self):
        self.admin = AdminClient(config())

    def topic(self, name, partitions=PARTITIONS):
        topic = unique(name)
        create_topic(self.admin, topic, partitions=partitions)
        wait_for_leaders(self.admin, topic)
        return topic

    def test_commit_is_seen_by_read_committed(self):
        topic = self.topic("txn-commit")
        producer = transactional(unique("txn-commit"))
        producer.begin_transaction()
        values = [f"committed {i}" for i in range(30)]
        produce_values(producer, topic, values)
        producer.commit_transaction(WAIT)

        self.assertEqual(sorted(read_until(topic, "read_committed", values)), sorted(values))

    def test_abort_is_never_seen(self):
        topic = self.topic("txn-abort")
        producer = transactional(unique("txn-abort"))

        producer.begin_transaction()
        aborted = [f"aborted {i}" for i in range(30)]
        produce_values(producer, topic, aborted)
        producer.abort_transaction(WAIT)

        producer.begin_transaction()
        committed = [f"committed {i}" for i in range(30)]
        produce_values(producer, topic, committed)
        producer.commit_transaction(WAIT)

        # The committed transaction lies behind the aborted one on every partition, so once it is read the aborted
        # one's markers are too.
        self.assertEqual(sorted(read_until(topic, "read_committed", committed)), sorted(committed))
        # read_uncommitted reads the aborted records too, but never the markers.
        both = aborted + committed
        self.assertEqual(sorted(read_until(topic, "read_uncommitted", both)), sorted(both))

    def test_consume_transform_produce_exactly_once(self):
        source = self.topic("txn-in")
        sink = self.topic("txn-out")
        group = unique("txn-group")
        txn_id = unique("txn-ctp")
        count = 90
        plain = Producer(config(**{"enable.idempotence": True, "acks": "all", "linger.ms": 5}))
        produce_values(plain, source, [str(i) for i in range(count)])

        def member():
            c = Consumer(
                config(
                    **debug(
                        {
                            "group.id": group,
                            "group.protocol": "classic",
                            "enable.auto.commit": False,
                            "auto.offset.reset": "earliest",
                            "isolation.level": "read_committed",
                        }
                    )
                )
            )
            c.subscribe([source])
            return c

        def transform_batch(consumer, producer, commit):
            """Reads up to 15 messages, writes each one's transform into a transaction with the consumer's
            positions, and commits it when `commit`; returns how many it read."""
            batch = []
            deadline = time.monotonic() + WAIT
            while not batch:
                if time.monotonic() > deadline:
                    raise AssertionError(f"nothing to read from {source} within {WAIT} s")
                batch = [m for m in consumer.consume(15, 1.0) if m.error() is None]
            producer.begin_transaction()
            produce_values(producer, sink, [f"out {int(m.value())}" for m in batch])
            producer.send_offsets_to_transaction(
                consumer.position(consumer.assignment()), consumer.consumer_group_metadata(), WAIT
            )
            if commit:
                producer.commit_transaction(WAIT)
            return len(batch)

        # The first run commits two batches, then writes a third and crashes before its commit: the producer goes
        # without ending the transaction and the consumer without committing anything outside one.
        consumer, producer = member(), transactional(txn_id)
        done = 0
        for _ in range(2):
            done += transform_batch(consumer, producer, commit=True)
        transform_batch(consumer, producer, commit=False)
        del producer
        consumer.close()

        # The second run starts from the committed offsets; its InitProducerId aborts the first run's transaction.
        consumer, producer = member(), transactional(txn_id)
        try:
            while done < count:
                done += transform_batch(consumer, producer, commit=True)
        finally:
            consumer.close()
        self.assertEqual(done, count, "the second run read only what the first did not commit")

        expected = [f"out {i}" for i in range(count)]
        self.assertEqual(sorted(read_until(sink, "read_committed", expected)), sorted(expected))

    def test_older_producer_is_fenced(self):
        topic = self.topic("txn-fence")
        txn_id = unique("txn-fence")
        first = transactional(txn_id)
        first.begin_transaction()
        produce_values(first, topic, ["from the first"])

        second = transactional(txn_id)

        # The first is fenced: its commit is refused with an error librdkafka treats as fatal.
        with self.assertRaises(KafkaException) as raised:
            first.commit_transaction(WAIT)
        error = raised.exception.args[0]
        self.assertTrue(error.fatal(), f"not fatal: {error}")
        self.assertIn(error.code(), (KafkaError._FENCED, KafkaError.PRODUCER_FENCED))

        second.begin_transaction()
        sentinel = one_per_partition("from the second")
        produce_values(second, topic, sentinel)
        second.commit_transaction(WAIT)
        self.assertEqual(sorted(read_until(topic, "read_committed", sentinel)), sorted(sentinel))

    def test_transaction_timeout_aborts(self):
        topic = self.topic("txn-timeout")
        txn_id = unique("txn-timeout")
        producer = transactional(txn_id, **{"transaction.timeout.ms": 5000})
        producer.begin_transaction()
        produce_values(producer, topic, [f"late {i}" for i in range(10)])

        # The coordinator aborts the transaction after 5 s, raising the epoch; the commit after it is refused.
        time.sleep(8)
        with self.assertRaises(KafkaException):
            producer.commit_transaction(WAIT)

        # read_committed never sees the late records: proven behind a transaction committed after them on every
        # partition.
        again = transactional(txn_id)
        again.begin_transaction()
        sentinel = one_per_partition("on time")
        produce_values(again, topic, sentinel)
        again.commit_transaction(WAIT)
        self.assertEqual(sorted(read_until(topic, "read_committed", sentinel)), sorted(sentinel))


if __name__ == "__main__":
    unittest.main(verbosity=2)
