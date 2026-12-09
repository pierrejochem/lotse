"""Consumer groups through librdkafka (confluent-kafka) against a Lotse cluster's Kafka listener (ADR 0154).

run.sh starts the cluster and passes it in the environment, as for test_basic.py. Classic groups (JoinGroup,
SyncGroup, Heartbeat, LeaveGroup) and KIP-848 groups (ConsumerGroupHeartbeat) both split a topic's partitions between
their members, commit offsets and hand partitions over when a member leaves; the admin client lists, describes and
deletes groups and reads and changes their offsets. Each test expects what Apache Kafka 4.4.0 answers. Where Lotse
answers otherwise, the broker is fixed, never the test.
"""

import os
import time
import unittest

from confluent_kafka import (
    Consumer,
    ConsumerGroupState,
    ConsumerGroupTopicPartitions,
    ConsumerGroupType,
    KafkaError,
    KafkaException,
    Producer,
    TopicPartition,
)
from confluent_kafka.admin import AdminClient

from test_basic import WAIT, config, create_topic, produce_all, unique, wait_for_leaders

PARTITIONS = 6
MESSAGES = 300

# How long a group waits after the last message for one read twice, s.
QUIET = 3


def member(group, protocol):
    """A consumer of `group` speaking `protocol` ("classic" or "consumer"), committing by hand from the start."""
    settings = {
        "group.id": group,
        "group.protocol": protocol,
        "enable.auto.commit": False,
        "auto.offset.reset": "earliest",
    }
    if os.environ.get("LOTSE_KAFKA_DEBUG"):
        settings["debug"] = os.environ["LOTSE_KAFKA_DEBUG"]
    return Consumer(config(**settings))


def ends(consumer, topic):
    """Each partition's high watermark, by partition. A partition's first offset need not be 0: a Lotse partition's
    log is its Raft log, which also holds the leader's entries."""
    return [consumer.get_watermark_offsets(TopicPartition(topic, p), timeout=WAIT)[1] for p in range(PARTITIONS)]


def topic_with_partitions(admin, name):
    create_topic(admin, name, partitions=PARTITIONS)
    wait_for_leaders(admin, name)


def produce_numbered(topic, first, count):
    """Produces values `first` to `first + count - 1`, spread over every partition in turn."""
    producer = Producer(config(**{"enable.idempotence": True, "acks": "all", "linger.ms": 5}))
    produce_all(
        producer,
        [{"topic": topic, "partition": i % PARTITIONS, "value": str(i).encode()} for i in range(first, first + count)],
    )


def wait_until_split(consumers):
    """Polls `consumers` until each owns some partitions, none owns one another owns and together they own all;
    returns each one's partitions. The topic is empty while this runs, so a poll returns no message."""
    deadline = time.monotonic() + WAIT
    while True:
        for c in consumers:
            msg = c.poll(0.2)
            if msg is not None and msg.error() is None:
                raise AssertionError(f"a message before any was produced: {msg.value()}")
        owned = [{tp.partition for tp in c.assignment()} for c in consumers]
        union = set().union(*owned)
        if all(owned) and sum(map(len, owned)) == len(union) == PARTITIONS:
            return owned
        if time.monotonic() > deadline:
            raise AssertionError(f"the group has not split {PARTITIONS} partitions within {WAIT} s: {owned}")


def consume_between(consumers, count):
    """Reads from `consumers` in turn until they have `count` messages between them, then for QUIET seconds more
    to catch any read twice; returns each consumer's messages as (partition, offset, value)."""
    got = [[] for _ in consumers]
    deadline = time.monotonic() + WAIT
    quiet_until = None
    while True:
        for i, c in enumerate(consumers):
            msg = c.poll(0.2)
            if msg is None:
                continue
            if msg.error():
                if msg.error().code() == KafkaError._PARTITION_EOF:
                    continue
                raise KafkaException(msg.error())
            got[i].append((msg.partition(), msg.offset(), int(msg.value())))
        total = sum(map(len, got))
        now = time.monotonic()
        if total >= count and quiet_until is None:
            quiet_until = now + QUIET
        if quiet_until is not None and now > quiet_until:
            return got
        if now > deadline:
            raise AssertionError(f"read {total} of {count} messages within {WAIT} s")


class ConsumerGroupTest(unittest.TestCase):
    def setUp(self):
        self.admin = AdminClient(config())

    def assert_read_once(self, got, values):
        """Every one of `values` read, by exactly one consumer and once."""
        read = [v for messages in got for (_, _, v) in messages]
        self.assertEqual(sorted(read), sorted(values))
        positions = [(p, o) for messages in got for (p, o, _) in messages]
        self.assertEqual(len(set(positions)), len(positions))

    def test_classic_group_splits_partitions(self):
        self._group_splits_partitions("classic")

    def test_consumer_protocol_group_splits_partitions(self):
        self._group_splits_partitions("consumer")

    def _group_splits_partitions(self, protocol):
        topic = unique(f"split-{protocol}")
        group = unique(f"split-{protocol}")
        topic_with_partitions(self.admin, topic)

        a, b = member(group, protocol), member(group, protocol)
        try:
            a.subscribe([topic])
            b.subscribe([topic])
            owned = wait_until_split([a, b])
            produce_numbered(topic, 0, MESSAGES)
            got = consume_between([a, b], MESSAGES)
            self.assert_read_once(got, range(MESSAGES))
            # Each read only from the partitions it owns.
            for messages, partitions in zip(got, owned):
                self.assertTrue(messages)
                self.assertLessEqual({p for (p, _, _) in messages}, partitions)
            for c in (a, b):
                c.commit(asynchronous=False)
            self.ends_before = ends(a, topic)

            # The admin client sees the group of its kind, with both members and their partitions.
            kind = ConsumerGroupType.CLASSIC if protocol == "classic" else ConsumerGroupType.CONSUMER
            listing = self.listed(group)
            self.assertEqual((listing.type, listing.state), (kind, ConsumerGroupState.STABLE))
            described = self.described(group)
            self.assertEqual((described.type, described.state), (kind, ConsumerGroupState.STABLE))
            self.assertEqual(
                sorted(sorted(tp.partition for tp in m.assignment.topic_partitions) for m in described.members),
                sorted(sorted(p) for p in owned),
            )
        finally:
            a.close()
            b.close()

        # A new member starts where the group committed: it reads only what came after.
        produce_numbered(topic, MESSAGES, 60)
        c = member(group, protocol)
        try:
            committed = c.committed([TopicPartition(topic, p) for p in range(PARTITIONS)], timeout=WAIT)
            # What the group committed is where each partition ended before the last 60.
            self.assertEqual([tp.offset for tp in committed], self.ends_before)
            c.subscribe([topic])
            [got] = consume_between([c], 60)
            self.assert_read_once([got], range(MESSAGES, MESSAGES + 60))
            self.assertEqual({p for (p, _, _) in got}, set(range(PARTITIONS)))
        finally:
            c.close()

    def test_rebalance_after_a_consumer_closes(self):
        for protocol in ("classic", "consumer"):
            with self.subTest(protocol=protocol):
                self._rebalance_after_a_consumer_closes(protocol)

    def _rebalance_after_a_consumer_closes(self, protocol):
        topic = unique(f"handover-{protocol}")
        group = unique(f"handover-{protocol}")
        topic_with_partitions(self.admin, topic)

        a, b = member(group, protocol), member(group, protocol)
        try:
            a.subscribe([topic])
            b.subscribe([topic])
            wait_until_split([a, b])
            produce_numbered(topic, 0, MESSAGES)
            self.assert_read_once(consume_between([a, b], MESSAGES), range(MESSAGES))
            for c in (a, b):
                c.commit(asynchronous=False)
            b.close()

            # The one left takes over the other's partitions from its commits and reads the rest, nothing twice. It
            # owns them all before more is produced: a classic member that reads before the rebalance ends starts
            # again from the commits after it, as against Kafka.
            [owned] = wait_until_split([a])
            self.assertEqual(owned, set(range(PARTITIONS)))
            produce_numbered(topic, MESSAGES, MESSAGES)
            [got] = consume_between([a], MESSAGES)
            self.assert_read_once([got], range(MESSAGES, 2 * MESSAGES))
        finally:
            a.close()

    def test_admin_lists_describes_and_deletes_groups(self):
        topic = unique("admin-groups")
        group = unique("admin-groups")
        topic_with_partitions(self.admin, topic)
        produce_numbered(topic, 0, 60)

        c = member(group, "classic")
        try:
            c.subscribe([topic])
            [got] = consume_between([c], 60)
            self.assertEqual(len(got), 60)
            c.commit(asynchronous=False)
            high = ends(c, topic)

            listing = self.listed(group)
            self.assertEqual(listing.state, ConsumerGroupState.STABLE)
            self.assertEqual(listing.type, ConsumerGroupType.CLASSIC)
            self.assertFalse(listing.is_simple_consumer_group)

            described = self.described(group)
            self.assertEqual(described.state, ConsumerGroupState.STABLE)
            self.assertEqual(described.partition_assignor, "range")
            [one] = described.members
            self.assertEqual({tp.partition for tp in one.assignment.topic_partitions}, set(range(PARTITIONS)))
            self.assertEqual({tp.topic for tp in one.assignment.topic_partitions}, {topic})
        finally:
            c.close()

        # Empty once its only member left.
        self.assertEqual(self.listed(group).state, ConsumerGroupState.EMPTY)
        described = self.described(group)
        self.assertEqual(described.state, ConsumerGroupState.EMPTY)
        self.assertEqual(described.members, [])

        partitions = [TopicPartition(topic, p) for p in range(PARTITIONS)]
        self.assertEqual([tp.offset for tp in self.offsets(group, partitions)], high)

        # An empty group's offsets can be changed from outside it.
        altered = self.admin.alter_consumer_group_offsets(
            [ConsumerGroupTopicPartitions(group, [TopicPartition(topic, 0, 3), TopicPartition(topic, 5, 7)])],
            request_timeout=WAIT,
        )[group].result(timeout=WAIT)
        self.assertTrue(all(tp.error is None for tp in altered.topic_partitions))
        self.assertEqual([tp.offset for tp in self.offsets(group, partitions)], [3] + high[1:5] + [7])

        self.admin.delete_consumer_groups([group], request_timeout=WAIT)[group].result(timeout=WAIT)
        self.assertNotIn(group, self.listed_ids())
        # A group that does not exist has no committed offsets.
        self.assertEqual([tp.offset for tp in self.offsets(group, partitions)], [-1001] * PARTITIONS)

    def listed_ids(self):
        result = self.admin.list_consumer_groups(request_timeout=WAIT).result(timeout=WAIT)
        self.assertEqual(result.errors, [])
        return {g.group_id: g for g in result.valid}

    def listed(self, group):
        listed = self.listed_ids()
        self.assertIn(group, listed)
        return listed[group]

    def described(self, group):
        return self.admin.describe_consumer_groups([group], request_timeout=WAIT)[group].result(timeout=WAIT)

    def offsets(self, group, partitions):
        result = self.admin.list_consumer_group_offsets(
            [ConsumerGroupTopicPartitions(group, partitions)], request_timeout=WAIT
        )[group].result(timeout=WAIT)
        for tp in result.topic_partitions:
            self.assertIsNone(tp.error)
        return sorted(result.topic_partitions, key=lambda tp: tp.partition)


if __name__ == "__main__":
    unittest.main(verbosity=2)
