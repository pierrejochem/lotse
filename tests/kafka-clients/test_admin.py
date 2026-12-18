"""Kafka's admin requests and sign-in mechanisms against a Lotse cluster's Kafka listener (ADR 0156 to 0161).

librdkafka, through confluent-kafka 2.16, for everything it has a call for. Where it has none (DescribeProducers,
DescribeTransactions, ListTransactions, DescribeClientQuotas and AlterClientQuotas), kafka-python 3.0.13, a second
Kafka client written independently of librdkafka and of Lotse; for the client quotas, which kafka-python's admin
client has no call for either, its own message classes sent through its admin client's connection manager.

run.sh starts the cluster and passes it in the environment, as for test_basic.py, and five users whose passwords an
admin set (each with SCRAM-SHA-512's and SCRAM-SHA-256's credential):

  LOTSE_KAFKA_USER, LOTSE_KAFKA_PASSWORD              signs in with SCRAM-SHA-512, a cluster admin
  LOTSE_KAFKA_USER_256, LOTSE_KAFKA_PASSWORD_256      signs in with SCRAM-SHA-256
  LOTSE_KAFKA_USER_PLAIN, LOTSE_KAFKA_PASSWORD_PLAIN  signs in with PLAIN
  LOTSE_KAFKA_USER_QUOTA, LOTSE_KAFKA_PASSWORD_QUOTA  gets a producer byte rate
  LOTSE_KAFKA_USER_APP, LOTSE_KAFKA_PASSWORD_APP      no admin: producer and consumer of `app-*`, consumer of
                                                      `readonly-*` and of the groups `reader-*`, by role bindings

Each test expects what Apache Kafka 4.4.0 answers. Where Lotse answers otherwise, the broker is fixed, never the test.
"""

import asyncio
import os
import time
import unittest
import uuid

from confluent_kafka import Consumer, KafkaError, KafkaException, Producer, TopicPartition
from confluent_kafka.admin import (
    AclBinding,
    AclBindingFilter,
    AclOperation,
    AclPermissionType,
    AdminClient,
    NewTopic,
    OffsetSpec,
    ResourcePatternType,
    ResourceType,
    ScramCredentialInfo,
    ScramMechanism,
    UserScramCredentialDeletion,
    UserScramCredentialUpsertion,
)

BOOTSTRAP = os.environ["LOTSE_KAFKA_BOOTSTRAP"]
CA = os.environ["LOTSE_KAFKA_CA"]
USER = os.environ["LOTSE_KAFKA_USER"]
PASSWORD = os.environ["LOTSE_KAFKA_PASSWORD"]
USER_256 = os.environ["LOTSE_KAFKA_USER_256"]
PASSWORD_256 = os.environ["LOTSE_KAFKA_PASSWORD_256"]
USER_PLAIN = os.environ["LOTSE_KAFKA_USER_PLAIN"]
PASSWORD_PLAIN = os.environ["LOTSE_KAFKA_PASSWORD_PLAIN"]
USER_QUOTA = os.environ["LOTSE_KAFKA_USER_QUOTA"]
PASSWORD_QUOTA = os.environ["LOTSE_KAFKA_PASSWORD_QUOTA"]
USER_APP = os.environ["LOTSE_KAFKA_USER_APP"]
PASSWORD_APP = os.environ["LOTSE_KAFKA_PASSWORD_APP"]

# How long a test waits for the cluster, s; generous for loaded CI runners.
WAIT = 60


def config(user=USER, password=PASSWORD, mechanism="SCRAM-SHA-512", **extra):
    """A librdkafka client's settings: TLS with the cluster's CA, the host name checked, and SASL."""
    c = {
        "bootstrap.servers": BOOTSTRAP,
        "security.protocol": "SASL_SSL",
        "ssl.ca.location": CA,
        "ssl.endpoint.identification.algorithm": "https",
        "sasl.mechanisms": mechanism,
        "sasl.username": user,
        "sasl.password": password,
    }
    if os.environ.get("LOTSE_KAFKA_DEBUG"):
        c["debug"] = os.environ["LOTSE_KAFKA_DEBUG"]
    c.update(extra)
    return c


def kafka_python_admin():
    """kafka-python's admin client, signed in as the cluster admin with SCRAM-SHA-512 over TLS."""
    from kafka.admin import KafkaAdminClient

    return KafkaAdminClient(
        bootstrap_servers=BOOTSTRAP.split(","),
        security_protocol="SASL_SSL",
        ssl_cafile=CA,
        ssl_check_hostname=True,
        sasl_mechanism="SCRAM-SHA-512",
        sasl_plain_username=USER,
        sasl_plain_password=PASSWORD,
        request_timeout_ms=WAIT * 1000,
    )


def unique(name):
    return f"{name}-{uuid.uuid4().hex[:8]}"


def create_topic(admin, name, partitions=1, replication=3, configs=None):
    futures = admin.create_topics(
        [NewTopic(name, num_partitions=partitions, replication_factor=replication, config=configs or {})],
        operation_timeout=WAIT,
        request_timeout=WAIT,
    )
    futures[name].result(timeout=WAIT)
    deadline = time.monotonic() + WAIT
    while True:
        described = admin.list_topics(name, timeout=WAIT).topics[name]
        if described.error is None and all(p.leader >= 0 for p in described.partitions.values()):
            return
        if time.monotonic() > deadline:
            raise AssertionError(f"{name} has partitions without a leader after {WAIT} s")
        time.sleep(0.2)


def produce(producer, topic, values, partition=0):
    """Produces `values` to one partition and waits for each; returns the delivery errors, None for each delivered.
    Everything is flushed before it returns, so a producer made for one call is released with its last reference."""
    errors = []
    for v in values:
        producer.produce(topic, value=v, partition=partition, on_delivery=lambda err, _msg: errors.append(err))
    remaining = producer.flush(WAIT)
    if remaining:
        raise AssertionError(f"{remaining} messages not delivered after {WAIT} s")
    return errors


def read_all(settings, topic, count, partition=0, wait=WAIT):
    """The values of the first `count` messages of a partition from its start, as a consumer that is assigned it,
    or what it read in `wait` s."""
    consumer = Consumer({**settings, "group.id": unique("reader"), "enable.auto.commit": False})
    try:
        consumer.assign([TopicPartition(topic, partition, -2)])
        values = []
        deadline = time.monotonic() + wait
        while len(values) < count and time.monotonic() < deadline:
            msg = consumer.poll(0.5)
            if msg is None:
                continue
            if msg.error():
                if msg.error().code() == KafkaError._PARTITION_EOF:
                    continue
                raise KafkaException(msg.error())
            values.append(msg.value())
        return values
    finally:
        consumer.close()


def release(producer):
    """Lets go of a librdkafka producer: what it holds is delivered or dropped, then it is closed, so its threads and
    connections end here rather than whenever its last reference goes."""
    producer.flush(WAIT)
    producer.purge()
    producer.close()


def eventually(check, what):
    """Calls `check` until it returns something true, at most WAIT s; returns that."""
    deadline = time.monotonic() + WAIT
    last = None
    while time.monotonic() < deadline:
        try:
            last = check()
            if last:
                return last
        except KafkaException as e:
            last = e
        time.sleep(0.3)
    raise AssertionError(f"{what} after {WAIT} s; last: {last!r}")


def error_code(future):
    """The Kafka error code a future of the admin client ended with, 0 when it succeeded."""
    try:
        future.result(timeout=WAIT)
        return 0
    except KafkaException as e:
        return e.args[0].code()


class AdminTest(unittest.TestCase):
    def setUp(self):
        self.admin = AdminClient(config())

    # -- ACLs (ADR 0156) -------------------------------------------------------------------------------------------

    def test_acls_create_describe_delete(self):
        topic = unique("acl")
        principal = f"User:{unique('reader')}"
        created = {
            AclBinding(ResourceType.TOPIC, topic, ResourcePatternType.LITERAL, principal, "*",
                       AclOperation.READ, AclPermissionType.ALLOW),
            AclBinding(ResourceType.TOPIC, topic[:5], ResourcePatternType.PREFIXED, principal, "*",
                       AclOperation.WRITE, AclPermissionType.ALLOW),
            AclBinding(ResourceType.GROUP, "*", ResourcePatternType.LITERAL, principal, "*",
                       AclOperation.READ, AclPermissionType.ALLOW),
            # Kafka 4.4.0 takes a literal name with `*` in it: it is that name alone, not a pattern.
            AclBinding(ResourceType.TRANSACTIONAL_ID, f"{topic}*", ResourcePatternType.LITERAL, principal,
                       "127.0.0.1", AclOperation.DESCRIBE, AclPermissionType.DENY),
        }
        for binding, future in self.admin.create_acls(list(created), request_timeout=WAIT).items():
            self.assertIsNone(future.result(timeout=WAIT), binding)
        # Creating one that exists is no error, and makes no second entry.
        again = list(created)[0]
        self.assertIsNone(self.admin.create_acls([again], request_timeout=WAIT)[again].result(timeout=WAIT))

        everything = AclBindingFilter(ResourceType.ANY, None, ResourcePatternType.ANY, principal, None,
                                      AclOperation.ANY, AclPermissionType.ANY)

        def described(f):
            return set(self.admin.describe_acls(f, request_timeout=WAIT).result(timeout=WAIT))

        # Any node answers from its replica of the metadata group, which may lag the create a little.
        eventually(lambda: described(everything) == created, "the four entries are not all described")

        # MATCH: the entries that apply to the name, the literal one, the prefix and no other.
        matching = AclBindingFilter(ResourceType.TOPIC, topic, ResourcePatternType.MATCH, None, None,
                                    AclOperation.ANY, AclPermissionType.ANY)
        topic_entries = {b for b in created if b.restype == ResourceType.TOPIC}
        self.assertEqual({b for b in described(matching) if b.principal == principal}, topic_entries)
        exact = AclBindingFilter(ResourceType.TOPIC, topic, ResourcePatternType.LITERAL, None, None,
                                 AclOperation.ANY, AclPermissionType.ANY)
        self.assertEqual({b for b in described(exact) if b.principal == principal},
                         {b for b in topic_entries if b.resource_pattern_type == ResourcePatternType.LITERAL})

        # A delete answers with what it removed; afterwards nothing is described.
        [result] = self.admin.delete_acls([everything], request_timeout=WAIT).values()
        self.assertEqual(set(result.result(timeout=WAIT)), created)
        eventually(lambda: described(everything) == set(), "the entries are still described")

    def test_a_deny_acl_stops_a_producer_a_role_would_allow(self):
        topic = unique("deny")
        create_topic(self.admin, topic)
        settings = config(**{"enable.idempotence": False, "acks": "all", "retries": 0})
        self.assertEqual(produce(Producer(settings), topic, [b"before"]), [None])

        # The user is a cluster admin by role; a deny for it on the topic refuses its writes all the same.
        deny = AclBinding(ResourceType.TOPIC, topic, ResourcePatternType.LITERAL, f"User:{USER}", "*",
                          AclOperation.WRITE, AclPermissionType.DENY)
        self.assertIsNone(self.admin.create_acls([deny], request_timeout=WAIT)[deny].result(timeout=WAIT))

        def refused():
            [err] = produce(Producer(settings), topic, [b"denied"])
            return err is not None and err.code() == KafkaError.TOPIC_AUTHORIZATION_FAILED

        eventually(refused, "the deny did not refuse the produce")
        # A deny on Write leaves Describe and Read alone: the topic is described and what was written before is read.
        described = self.admin.list_topics(topic, timeout=WAIT).topics[topic]
        self.assertIsNone(described.error)
        self.assertEqual(len(described.partitions), 1)
        self.assertEqual(read_all(config(), topic, 1), [b"before"])

        f = AclBindingFilter(ResourceType.TOPIC, topic, ResourcePatternType.LITERAL, None, None,
                             AclOperation.ANY, AclPermissionType.ANY)
        [deleted] = self.admin.delete_acls([f], request_timeout=WAIT).values()
        self.assertEqual(deleted.result(timeout=WAIT), [deny])
        eventually(lambda: produce(Producer(settings), topic, [b"after"]) == [None], "the produce is still refused")

    def test_a_user_without_admin_roles_gets_what_its_role_bindings_allow(self):
        # unique() names start with the name and a dash: the user's bindings are on the prefixes app-, readonly- and
        # (for read_all's group) reader-, and none on hidden-.
        mine, readonly, hidden = unique("app"), unique("readonly"), unique("hidden")
        for topic in (mine, readonly, hidden):
            create_topic(self.admin, topic)
        self.assertEqual(produce(Producer(config()), readonly, [b"from-admin"]), [None])
        app = config(USER_APP, PASSWORD_APP)
        settings = config(USER_APP, PASSWORD_APP, **{"enable.idempotence": False, "acks": "all", "retries": 0})

        # Producer and consumer of app-*: it writes and reads there.
        self.assertEqual(produce(Producer(settings), mine, [b"mine"]), [None])
        self.assertEqual(read_all(app, mine, 1), [b"mine"])

        # Only a consumer of readonly-*: it reads there, and its write is refused with 29, as Kafka refuses a Write
        # to a topic the principal may describe but not write.
        [err] = produce(Producer(settings), readonly, [b"denied"])
        self.assertIsNotNone(err, "a consumer's write was taken")
        self.assertEqual(err.code(), KafkaError.TOPIC_AUTHORIZATION_FAILED, err)
        self.assertEqual(read_all(app, readonly, 1), [b"from-admin"])

        # Listing every topic shows only those it may describe, as Kafka leaves the others out.
        admin = AdminClient(app)
        listed = admin.list_topics(timeout=WAIT).topics
        self.assertIn(mine, listed)
        self.assertIn(readonly, listed)
        self.assertNotIn(hidden, listed)

        # A name it may not describe is 29 when asked for by name, as Kafka answers it (ADR 0165), whether a topic of
        # that name is there or not.
        for name in (hidden, unique("hidden")):
            [err] = produce(Producer(settings), name, [b"denied"])
            self.assertIsNotNone(err, f"a write to {name} was taken")
            self.assertEqual(err.code(), KafkaError.TOPIC_AUTHORIZATION_FAILED, err)

        # Nothing an admin may: creating a topic outside its bindings is refused with 29, as Kafka refuses a create
        # without Create on the cluster or the topic.
        refused = admin.create_topics([NewTopic(unique("other"), num_partitions=1, replication_factor=3)],
                                      operation_timeout=WAIT, request_timeout=WAIT)
        [future] = refused.values()
        with self.assertRaises(KafkaException) as caught:
            future.result(timeout=WAIT)
        self.assertEqual(caught.exception.args[0].code(), KafkaError.TOPIC_AUTHORIZATION_FAILED)

    # -- Sign-in (ADR 0157) ----------------------------------------------------------------------------------------

    def test_scram_sha_256_and_plain_sign_in(self):
        topic = unique("mechanisms")
        create_topic(self.admin, topic)
        for mechanism, user, password in [
            ("SCRAM-SHA-256", USER_256, PASSWORD_256),
            ("PLAIN", USER_PLAIN, PASSWORD_PLAIN),
        ]:
            with self.subTest(mechanism=mechanism):
                settings = config(user, password, mechanism)
                value = f"by {mechanism}".encode()
                self.assertEqual(produce(Producer({**settings, "acks": "all"}), topic, [value]), [None])
                self.assertIn(value, read_all(settings, topic, 2 if mechanism == "PLAIN" else 1))
                # A wrong password and an unknown user are refused alike, as an authentication error.
                self.assert_refused(config(user, password + "-wrong", mechanism))
                self.assert_refused(config("nobody", password, mechanism))

    def assert_refused(self, settings):
        errors = []
        client = AdminClient({**settings, "error_cb": errors.append})
        with self.assertRaises(KafkaException):
            client.list_topics(timeout=10)
        client.poll(1)
        self.assertTrue(any(e.code() == KafkaError._AUTHENTICATION for e in errors), f"errors reported: {errors}")

    def signs_in(self, user, password, mechanism):
        try:
            AdminClient(config(user, password, mechanism)).list_topics(timeout=10)
            return True
        except KafkaException:
            return False

    def test_user_scram_credentials(self):
        user = unique("scram")
        password = "first-" + uuid.uuid4().hex

        def alter(alterations):
            futures = self.admin.alter_user_scram_credentials(alterations, request_timeout=WAIT)
            return {u: error_code(f) for u, f in futures.items()}

        def upsert(mechanism, iterations, pw=password):
            return UserScramCredentialUpsertion(user, ScramCredentialInfo(mechanism, iterations), pw.encode())

        # Kafka's controller takes a user once per request: both mechanisms at once are a duplicate, nothing set.
        both = [upsert(ScramMechanism.SCRAM_SHA_512, 4096), upsert(ScramMechanism.SCRAM_SHA_256, 8192)]
        self.assertEqual(alter(both), {user: KafkaError.DUPLICATE_RESOURCE})
        # One request each, SCRAM-SHA-512's first (Lotse holds SCRAM-SHA-256's only beside it).
        self.assertEqual(alter([upsert(ScramMechanism.SCRAM_SHA_512, 4096)]), {user: 0})
        self.assertEqual(alter([upsert(ScramMechanism.SCRAM_SHA_256, 8192)]), {user: 0})
        # Iterations outside 4,096 to 16,384 are UNACCEPTABLE_CREDENTIAL.
        self.assertEqual(alter([upsert(ScramMechanism.SCRAM_SHA_512, 16385)]),
                         {user: KafkaError.UNACCEPTABLE_CREDENTIAL})

        def described():
            [f] = self.admin.describe_user_scram_credentials([user], request_timeout=WAIT).values()
            return {(i.mechanism, i.iterations) for i in f.result(timeout=WAIT).scram_credential_infos}

        want = {(ScramMechanism.SCRAM_SHA_512, 4096), (ScramMechanism.SCRAM_SHA_256, 8192)}
        eventually(lambda: described() == want, "the credentials are not described")

        # The user signs in with either mechanism and the password; a wrong one is refused.
        for mechanism in ["SCRAM-SHA-512", "SCRAM-SHA-256"]:
            eventually(lambda: self.signs_in(user, password, mechanism), f"{mechanism} does not sign in")
            self.assertFalse(self.signs_in(user, password + "-wrong", mechanism))

        # Deleting SCRAM-SHA-256's leaves SCRAM-SHA-512's.
        self.assertEqual(alter([UserScramCredentialDeletion(user, ScramMechanism.SCRAM_SHA_256)]), {user: 0})
        eventually(lambda: described() == {(ScramMechanism.SCRAM_SHA_512, 4096)}, "SCRAM-SHA-256's is described")
        # Every node applies the deletion; the one that answered the describe may be ahead of the others.
        eventually(lambda: not self.signs_in(user, password, "SCRAM-SHA-256"), "SCRAM-SHA-256 still signs in")
        self.assertTrue(self.signs_in(user, password, "SCRAM-SHA-512"))
        # Deleting what is not there is RESOURCE_NOT_FOUND.
        self.assertEqual(alter([UserScramCredentialDeletion(user, ScramMechanism.SCRAM_SHA_256)]),
                         {user: KafkaError.RESOURCE_NOT_FOUND})

    # -- DeleteRecords (ADR 0161) ----------------------------------------------------------------------------------

    def test_delete_records_moves_the_earliest_offset(self):
        topic = unique("delete")
        create_topic(self.admin, topic)
        producer = Producer(config(**{"enable.idempotence": True, "acks": "all"}))
        values = [f"m{i}".encode() for i in range(20)]
        self.assertEqual(produce(producer, topic, values), [None] * 20)
        release(producer)
        tp = TopicPartition(topic, 0)
        consumer = Consumer(config(**{"group.id": unique("wm")}))
        low, high = consumer.get_watermark_offsets(tp, timeout=WAIT)
        consumer.close()
        self.assertGreaterEqual(high - low, 20)
        # The partition's first offset need not be 0: the 20 values end at the high watermark.
        first = high - 20

        def delete(offset):
            [f] = self.admin.delete_records([TopicPartition(topic, 0, offset)], request_timeout=WAIT).values()
            return f.result(timeout=WAIT).low_watermark

        def earliest():
            got = self.admin.list_offsets({tp: OffsetSpec.earliest()}, request_timeout=WAIT)
            return got[tp].result(timeout=WAIT).offset

        self.assertEqual(delete(first + 5), first + 5)
        self.assertEqual(earliest(), first + 5)
        # A consumer from the start reads from there; Lotse's log-start batch is never handed to it.
        self.assertEqual(read_all(config(), topic, 15), values[5:])

        # An offset at or below the start changes nothing and answers the start.
        self.assertEqual(delete(first + 2), first + 5)
        # One beyond the high watermark is OFFSET_OUT_OF_RANGE.
        with self.assertRaises(KafkaException) as raised:
            delete(high + 100)
        self.assertEqual(raised.exception.args[0].code(), KafkaError.OFFSET_OUT_OF_RANGE)

        # −1 is the high watermark: everything goes.
        everything = delete(-1)
        self.assertEqual(earliest(), everything)
        self.assertEqual(read_all(config(), topic, 1, wait=5), [])

    # -- Describe requests (kafka-python) --------------------------------------------------------------------------

    def test_describe_producers_and_transactions(self):
        from kafka import TopicPartition as KTopicPartition

        topic = unique("described")
        create_topic(self.admin, topic)
        committed, ongoing = unique("txn-done"), unique("txn-open")
        for txn_id in [committed, ongoing]:
            producer = Producer(config(**{"transactional.id": txn_id}))
            producer.init_transactions(WAIT)
            producer.begin_transaction()
            producer.produce(topic, value=txn_id.encode(), partition=0)
            producer.flush(WAIT)
            if txn_id == committed:
                producer.commit_transaction(WAIT)
                release(producer)
            else:
                open_producer = producer

                def abort():
                    # A cleanup: a failure here is reported beside the test's own, never in place of it.
                    open_producer.abort_transaction(WAIT)
                    release(open_producer)

                self.addCleanup(abort)

        kp = kafka_python_admin()
        self.addCleanup(kp.close)
        txns = kp.describe_transactions([committed, ongoing])
        self.assertEqual(txns[committed].state.value, "CompleteCommit")
        self.assertEqual(txns[ongoing].state.value, "Ongoing")
        self.assertEqual(txns[ongoing].topic_partitions, {KTopicPartition(topic, 0)})
        self.assertGreater(txns[ongoing].transaction_start_time_ms, 0)

        listed = [t for per_broker in kp.list_transactions(state_filters=["Ongoing"]).values() for t in per_broker]
        self.assertIn(ongoing, {t.transactional_id for t in listed})
        self.assertNotIn(committed, {t.transactional_id for t in listed})

        producers = kp.describe_producers([KTopicPartition(topic, 0)])[KTopicPartition(topic, 0)]
        by_id = {p.producer_id: p for p in producers.active_producers}
        done, still_open = by_id[txns[committed].producer_id], by_id[txns[ongoing].producer_id]
        self.assertEqual(done.current_transaction_start_offset, -1)
        self.assertGreaterEqual(still_open.current_transaction_start_offset, 0)
        self.assertEqual(still_open.producer_epoch, txns[ongoing].producer_epoch)

    def test_leaders_reassignments_and_log_dirs(self):
        """Requests librdkafka's Python client has no call for, or only part of, through kafka-python (ADR 0160,
        and Kafka's describe requests); and the telemetry requests left out of ApiVersions."""
        from kafka import TopicPartition as KTopicPartition
        from kafka.protocol.api_key import ApiKey

        topic = unique("placed")
        create_topic(self.admin, topic, partitions=2)
        kp = kafka_python_admin()
        try:
            # Telemetry is answered but not offered, as a Kafka broker without a telemetry exporter: a client never
            # asks for a subscription.
            offered = kp.api_versions()
            for key in [ApiKey.GetTelemetrySubscriptions, ApiKey.PushTelemetry]:
                self.assertNotIn(key, offered)
            for key in [ApiKey.DescribeProducers, ApiKey.DescribeTransactions, ApiKey.ListTransactions,
                        ApiKey.ElectLeaders, ApiKey.DescribeLogDirs, ApiKey.DescribeTopicPartitions,
                        ApiKey.AlterPartitionReassignments, ApiKey.ListPartitionReassignments]:
                self.assertIn(key, offered)

            # An unclean election of partitions that have a leader is not needed (84), which kafka-python takes as
            # no error.
            response = kp.elect_leaders(1, {topic: [0, 1]})
            codes = {p.partition_id: p.error_code for r in response.replica_election_results
                     for p in r.partition_result}
            self.assertEqual(codes, {0: 84, 1: 84})

            # Cancelling a reassignment that is not in progress is NO_REASSIGNMENT_IN_PROGRESS (85); nothing is in
            # progress for the topic.
            cancelled = kp.alter_partition_reassignments({KTopicPartition(topic, 0): None})
            self.assertEqual(cancelled[KTopicPartition(topic, 0)].errno, 85)
            ongoing = kp.list_partition_reassignments({topic: [0, 1]})
            self.assertEqual(ongoing, {})

            # One log directory per node, with this topic's partitions on the nodes that hold them.
            dirs = kp.describe_log_dirs([topic])
            self.assertEqual(len(dirs), 3)
            held = 0
            for broker in dirs:
                for log_dir in broker["log_dirs"]:
                    self.assertEqual(log_dir["error_code"], 0)
                    for t in log_dir["topics"]:
                        if t["name"] == topic:
                            held += len(t["partitions"])
            self.assertEqual(held, 2 * 3, "two partitions on three replicas each")

            # DescribeTopicPartitions: both partitions, each with its leader among its replicas.
            described = kp.describe_topic_partitions([topic])
            [t] = [t for t in described["topics"] if t["name"] == topic]
            self.assertEqual(t["error_code"], 0)
            self.assertEqual(sorted(p["partition_index"] for p in t["partitions"]), [0, 1])
            for p in t["partitions"]:
                self.assertIn(p["leader_id"], p["replica_nodes"])
        finally:
            kp.close()

    # -- Client quotas (ADR 0158, kafka-python's messages) ---------------------------------------------------------

    def test_client_quota_throttles_a_producer(self):
        from kafka.protocol.admin.client_quotas import AlterClientQuotasRequest, DescribeClientQuotasRequest

        rate = 20_000  # bytes per second
        kp = kafka_python_admin()
        self.addCleanup(kp.close)

        def send(request):
            async def call():
                node = kp._manager.cluster.brokers().pop().node_id
                return await kp._manager.send(request, node_id=node)

            return kp._manager.run(call)

        def alter(remove):
            entry = AlterClientQuotasRequest.EntryData(
                entity=[AlterClientQuotasRequest.EntryData.EntityData(entity_type="user", entity_name=USER_QUOTA)],
                ops=[AlterClientQuotasRequest.EntryData.OpData(key="producer_byte_rate", value=float(rate),
                                                               remove=remove)],
            )
            response = send(AlterClientQuotasRequest(entries=[entry], validate_only=False))
            return [e.error_code for e in response.entries]

        def described():
            component = DescribeClientQuotasRequest.ComponentData(entity_type="user", match_type=0,
                                                                  match=USER_QUOTA)
            response = send(DescribeClientQuotasRequest(components=[component], strict=False))
            self.assertEqual(response.error_code, 0)
            return {v.key: v.value for e in response.entries for v in e.values}

        # The default user is refused: Lotse has no per-user default rate (ADR 0158).
        default = AlterClientQuotasRequest.EntryData(
            entity=[AlterClientQuotasRequest.EntryData.EntityData(entity_type="user", entity_name=None)],
            ops=[AlterClientQuotasRequest.EntryData.OpData(key="producer_byte_rate", value=1000.0,
                                                           remove=False)],
        )
        response = send(AlterClientQuotasRequest(entries=[default], validate_only=True))
        self.assertEqual([e.error_code for e in response.entries], [KafkaError.INVALID_REQUEST])

        self.assertEqual(alter(remove=False), [0])
        # A cleanup: a failure to remove the rate is reported beside the test's own, never in place of it.
        self.addCleanup(lambda: self.assertEqual(alter(remove=True), [0]))
        eventually(lambda: described() == {"producer_byte_rate": float(rate)}, "the rate is not described")

        topic = unique("quota")
        create_topic(self.admin, topic)
        throttled = []

        def stats(raw):
            import json

            for broker in json.loads(raw).get("brokers", {}).values():
                throttle = broker.get("throttle", {})
                if throttle.get("max", 0) > 0:
                    throttled.append(throttle["max"])

        producer = Producer(config(USER_QUOTA, PASSWORD_QUOTA, **{
            "acks": "all", "statistics.interval.ms": 200, "stats_cb": stats, "linger.ms": 5,
        }))
        self.addCleanup(release, producer)
        # 400 KB at 20 KB/s: the node holds the producer back and says so in throttle_time_ms.
        payload = os.urandom(4_000)
        deadline = time.monotonic() + WAIT
        sent = 0
        while not throttled and time.monotonic() < deadline:
            errors = produce(producer, topic, [payload] * 10)
            self.assertEqual(errors, [None] * 10)
            sent += 10
            producer.poll(0.3)
        self.assertTrue(throttled, f"no throttle_time_ms reported after {sent} messages of 4 KB")


if __name__ == "__main__":
    unittest.main()
