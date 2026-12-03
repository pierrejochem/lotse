"""librdkafka, through confluent-kafka, against a Lotse cluster's Kafka listener (ADR 0150).

run.sh starts the cluster and passes it in the environment:

  LOTSE_KAFKA_BOOTSTRAP  the nodes' Kafka addresses, host:port separated by commas
  LOTSE_KAFKA_CA         the cluster CA's certificate (PEM), which the listener's certificates chain to
  LOTSE_KAFKA_USER       a SCRAM-SHA-512 user who may create topics, produce and consume
  LOTSE_KAFKA_PASSWORD   that user's password

Each test asks what a Kafka client asks of a Kafka broker and expects what Apache Kafka answers. Where Lotse
answers otherwise, the broker is fixed, never the test.
"""

import os
import time
import unittest
import uuid

from confluent_kafka import Consumer, KafkaError, KafkaException, Producer, TopicPartition
from confluent_kafka.admin import AdminClient, ConfigResource, NewTopic

BOOTSTRAP = os.environ["LOTSE_KAFKA_BOOTSTRAP"]
CA = os.environ["LOTSE_KAFKA_CA"]
USER = os.environ["LOTSE_KAFKA_USER"]
PASSWORD = os.environ["LOTSE_KAFKA_PASSWORD"]

# How long a test waits for the cluster, s; generous for loaded CI runners.
WAIT = 60

MESSAGES = 1_000
PARTITIONS = 3


def config(**extra):
    """A client's settings: TLS with the cluster's CA, the host name checked, and SCRAM-SHA-512."""
    c = {
        "bootstrap.servers": BOOTSTRAP,
        "security.protocol": "SASL_SSL",
        "ssl.ca.location": CA,
        "ssl.endpoint.identification.algorithm": "https",
        "sasl.mechanisms": "SCRAM-SHA-512",
        "sasl.username": USER,
        "sasl.password": PASSWORD,
    }
    c.update(extra)
    return c


def unique(name):
    return f"{name}-{uuid.uuid4().hex[:8]}"


def create_topic(admin, name, partitions=PARTITIONS, replication=3, configs=None):
    futures = admin.create_topics(
        [NewTopic(name, num_partitions=partitions, replication_factor=replication, config=configs or {})],
        operation_timeout=WAIT,
        request_timeout=WAIT,
    )
    futures[name].result(timeout=WAIT)


def wait_for_leaders(admin, topic):
    """The cluster's metadata once every partition of `topic` has a leader."""
    deadline = time.monotonic() + WAIT
    while True:
        metadata = admin.list_topics(topic, timeout=WAIT)
        described = metadata.topics[topic]
        if described.error is None and all(p.leader >= 0 for p in described.partitions.values()):
            return metadata
        if time.monotonic() > deadline:
            raise AssertionError(f"{topic} has partitions without a leader after {WAIT} s: {described.partitions}")
        time.sleep(0.2)


def produce_all(producer, messages):
    """Produces `messages` (dicts of produce() arguments) and returns the delivered ones in the order they were
    given; fails on any delivery error."""
    delivered = [None] * len(messages)
    errors = []

    def report(i):
        def cb(err, msg):
            if err is not None:
                errors.append(err)
            else:
                delivered[i] = msg

        return cb

    for i, m in enumerate(messages):
        while True:
            try:
                producer.produce(on_delivery=report(i), **m)
                break
            except BufferError:
                producer.poll(0.1)
        producer.poll(0)
    remaining = producer.flush(WAIT)
    if errors:
        raise AssertionError(f"{len(errors)} deliveries failed, the first: {errors[0]}")
    if remaining:
        raise AssertionError(f"{remaining} messages not delivered within {WAIT} s")
    return delivered


def consume_assigned(consumer, partitions, count):
    """Reads `count` messages from `partitions`, assigned from their start, and returns them in arrival order."""
    consumer.assign(partitions)
    got = []
    deadline = time.monotonic() + WAIT
    while len(got) < count and time.monotonic() < deadline:
        msg = consumer.poll(1.0)
        if msg is None:
            continue
        if msg.error():
            if msg.error().code() == KafkaError._PARTITION_EOF:
                continue
            raise KafkaException(msg.error())
        got.append(msg)
    return got


class KafkaClientTest(unittest.TestCase):
    def setUp(self):
        self.admin = AdminClient(config())

    def test_admin_creates_and_describes_a_topic(self):
        topic = unique("admin")
        create_topic(self.admin, topic, configs={"retention.ms": "3600000", "cleanup.policy": "delete"})

        # As against Kafka, a new topic's partitions may briefly have no leader (LEADER_NOT_AVAILABLE): wait.
        metadata = wait_for_leaders(self.admin, topic)
        described = metadata.topics[topic]
        self.assertIsNone(described.error)
        self.assertEqual(sorted(described.partitions), list(range(PARTITIONS)))
        brokers = set(metadata.brokers)
        self.assertEqual(len(brokers), 3)
        for p in described.partitions.values():
            self.assertIn(p.leader, brokers)
            self.assertEqual(sorted(p.replicas), sorted(brokers))
            self.assertIn(p.leader, p.isrs)
            self.assertLessEqual(set(p.isrs), brokers)

        resource = ConfigResource(ConfigResource.Type.TOPIC, topic)
        configs = self.admin.describe_configs([resource], request_timeout=WAIT)[resource].result(timeout=WAIT)
        self.assertEqual(configs["retention.ms"].value, "3600000")
        self.assertEqual(configs["cleanup.policy"].value, "delete")
        # Kafka reports every topic config, set or not.
        self.assertIn("max.message.bytes", configs)
        self.assertIn("min.insync.replicas", configs)

        # A second create of the same name is Kafka's TOPIC_ALREADY_EXISTS.
        with self.assertRaises(KafkaException) as raised:
            create_topic(self.admin, topic)
        self.assertEqual(raised.exception.args[0].code(), KafkaError.TOPIC_ALREADY_EXISTS)

    def test_produce_and_consume(self):
        for codec in ("gzip", "snappy", "lz4", "zstd"):
            with self.subTest(codec=codec):
                self._produce_and_consume(codec)

    def _produce_and_consume(self, codec):
        topic = unique(f"records-{codec}")
        create_topic(self.admin, topic)
        producer = Producer(
            config(**{"enable.idempotence": True, "acks": "all", "compression.type": codec, "linger.ms": 20})
        )
        messages = [
            {
                "topic": topic,
                "partition": i % PARTITIONS,
                "key": f"key-{i}".encode(),
                "value": f"value {i} {codec}".encode() * (1 + i % 7),
                "headers": [("n", str(i).encode()), ("codec", codec.encode())],
            }
            for i in range(MESSAGES)
        ]
        delivered = produce_all(producer, messages)
        # Offsets grow within each partition in the order the messages were produced.
        for p in range(PARTITIONS):
            offsets = [d.offset() for d in delivered if d.partition() == p]
            self.assertEqual(offsets, sorted(offsets))
            self.assertEqual(len(set(offsets)), len(offsets))

        consumer = Consumer(config(**{"group.id": unique("reader"), "enable.auto.commit": False}))
        try:
            got = consume_assigned(
                consumer, [TopicPartition(topic, p, 0) for p in range(PARTITIONS)], MESSAGES
            )
        finally:
            consumer.close()
        self.assertEqual(len(got), MESSAGES)
        by_offset = {(d.partition(), d.offset()): i for i, d in enumerate(delivered)}
        for p in range(PARTITIONS):
            read = [m for m in got if m.partition() == p]
            expected = [i for i in range(MESSAGES) if i % PARTITIONS == p]
            self.assertEqual([by_offset[(p, m.offset())] for m in read], expected)
            for m in read:
                i = by_offset[(p, m.offset())]
                self.assertEqual(m.key(), messages[i]["key"])
                self.assertEqual(m.value(), messages[i]["value"])
                self.assertEqual(m.headers(), messages[i]["headers"])
                self.assertEqual(m.timestamp(), delivered[i].timestamp())

    def test_offsets_for_times(self):
        topic = unique("times")
        create_topic(self.admin, topic, partitions=1)
        start = int(time.time() * 1000) - 60_000
        # One batch: Kafka answers with the first record at or after the time, not the batch's first.
        producer = Producer(config(**{"enable.idempotence": True, "acks": "all", "linger.ms": 100}))
        messages = [
            {"topic": topic, "partition": 0, "value": f"at {i}".encode(), "timestamp": start + i * 1_000}
            for i in range(10)
        ]
        delivered = produce_all(producer, messages)

        consumer = Consumer(config(**{"group.id": unique("times"), "enable.auto.commit": False}))
        try:
            for i in (0, 3, 9):
                [found] = consumer.offsets_for_times([TopicPartition(topic, 0, start + i * 1_000)], timeout=WAIT)
                self.assertIsNone(found.error)
                self.assertEqual(found.offset, delivered[i].offset(), f"the message at {i} s")
            # Between two messages: the later one.
            [found] = consumer.offsets_for_times([TopicPartition(topic, 0, start + 4_500)], timeout=WAIT)
            self.assertEqual(found.offset, delivered[5].offset())
            # After the last: Kafka answers -1, which librdkafka reports as the end.
            [found] = consumer.offsets_for_times([TopicPartition(topic, 0, start + 60_000)], timeout=WAIT)
            self.assertEqual(found.offset, -1)
            low, high = consumer.get_watermark_offsets(TopicPartition(topic, 0), timeout=WAIT)
            self.assertLessEqual(low, delivered[0].offset())
            self.assertEqual(high, delivered[-1].offset() + 1)
        finally:
            consumer.close()

    def test_sasl_scram_sha_512(self):
        # The right password signs in.
        self.assertEqual(len(self.admin.list_topics(timeout=WAIT).brokers), 3)

        # A wrong one is Kafka's SASL_AUTHENTICATION_FAILED, which librdkafka reports as an authentication error.
        self.assert_refused(config(**{"sasl.password": PASSWORD + "-wrong"}))
        # So is a user who does not exist.
        self.assert_refused(config(**{"sasl.username": "nobody"}))

    def assert_refused(self, settings):
        errors = []
        client = AdminClient({**settings, "error_cb": errors.append})
        with self.assertRaises(KafkaException):
            client.list_topics(timeout=10)
        # librdkafka hands errors to error_cb from poll().
        client.poll(1)
        self.assertTrue(any(e.code() == KafkaError._AUTHENTICATION for e in errors), f"errors reported: {errors}")

    def test_auto_created_topic(self):
        topic = unique("auto")
        self.assertNotIn(topic, self.admin.list_topics(timeout=WAIT).topics)
        # A producer asks for a topic it does not know with auto-creation allowed, as Kafka's producer does.
        producer = Producer(config(**{"enable.idempotence": True, "acks": "all"}))
        [delivered] = produce_all(producer, [{"topic": topic, "value": b"first"}])
        self.assertEqual(delivered.topic(), topic)

        described = self.admin.list_topics(topic, timeout=WAIT).topics[topic]
        self.assertIsNone(described.error)
        self.assertGreaterEqual(len(described.partitions), 1)

        consumer = Consumer(config(**{"group.id": unique("auto"), "enable.auto.commit": False}))
        try:
            [m] = consume_assigned(consumer, [TopicPartition(topic, delivered.partition(), 0)], 1)
        finally:
            consumer.close()
        self.assertEqual(m.value(), b"first")


if __name__ == "__main__":
    unittest.main(verbosity=2)
