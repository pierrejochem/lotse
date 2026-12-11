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

from confluent_kafka import Consumer, KafkaError, KafkaException, Producer, TopicPartition
from confluent_kafka.admin import AdminClient

from test_basic import WAIT, config, create_topic, unique, wait_for_leaders

PARTITIONS = 3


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


def read_to_end(topic, isolation, partitions=PARTITIONS):
    """Every message a consumer with `isolation` reads from `topic`, each partition from its start until the end it
    sees (the last stable offset for read_committed), as values in partition and offset order."""
    consumer = reader(isolation)
    try:
        consumer.assign([TopicPartition(topic, p, 0) for p in range(partitions)])
        got = []
        at_end = set()
        deadline = time.monotonic() + WAIT
        while len(at_end) < partitions:
            if time.monotonic() > deadline:
                raise AssertionError(f"{topic}: only partitions {sorted(at_end)} reached their end within {WAIT} s")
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

        self.assertEqual(sorted(read_to_end(topic, "read_committed")), sorted(values))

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

        self.assertEqual(sorted(read_to_end(topic, "read_committed")), sorted(committed))
        # read_uncommitted reads the aborted records too, but never the markers.
        self.assertEqual(sorted(read_to_end(topic, "read_uncommitted")), sorted(aborted + committed))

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

        out = read_to_end(sink, "read_committed")
        self.assertEqual(sorted(out), sorted(f"out {i}" for i in range(count)))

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
        self.assertIn(error.code(), (KafkaError._FENCED, KafkaError.PRODUCER_FENCED, KafkaError.INVALID_PRODUCER_EPOCH))

        second.begin_transaction()
        produce_values(second, topic, ["from the second"])
        second.commit_transaction(WAIT)
        self.assertEqual(read_to_end(topic, "read_committed"), ["from the second"])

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
        self.assertEqual(read_to_end(topic, "read_committed"), [])

        again = transactional(txn_id)
        again.begin_transaction()
        produce_values(again, topic, ["on time"])
        again.commit_transaction(WAIT)
        self.assertEqual(read_to_end(topic, "read_committed"), ["on time"])


if __name__ == "__main__":
    unittest.main(verbosity=2)
