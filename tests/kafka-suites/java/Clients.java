import java.io.FileReader;
import java.io.Reader;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.Set;
import java.util.UUID;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.AlterConfigOp;
import org.apache.kafka.clients.admin.ConfigEntry;
import org.apache.kafka.clients.admin.GroupListing;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.consumer.AcknowledgeType;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.consumer.KafkaShareConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.config.ConfigResource;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;

/**
 * Apache Kafka's Java clients against Lotse. The argument is a properties file with how to reach and sign in to the
 * cluster. The first failed check ends the run with the scenario's name.
 */
public class Clients {
    static final Properties BASE = new Properties();
    static final Duration POLL = Duration.ofMillis(200);

    interface Scenario {
        void run() throws Exception;
    }

    public static void main(String[] args) throws Exception {
        try (Reader r = new FileReader(args[0])) {
            BASE.load(r);
        }
        run("idempotentProduceConsume", Clients::idempotentProduceConsume);
        run("consumerGroups classic", () -> consumerGroups("classic"));
        run("consumerGroups consumer", () -> consumerGroups("consumer"));
        run("transactionsV2", Clients::transactionsV2);
        run("shareGroup", Clients::shareGroup);
        run("admin", Clients::admin);
    }

    static void run(String name, Scenario s) {
        System.out.println("=== " + name);
        try {
            s.run();
        } catch (Throwable t) {
            System.err.println("scenario " + name + " failed");
            t.printStackTrace();
            System.exit(1);
        }
    }

    static void check(boolean ok, String what) {
        if (!ok) {
            throw new AssertionError(what);
        }
    }

    static Properties with(String... pairs) {
        Properties p = new Properties();
        p.putAll(BASE);
        for (int i = 0; i < pairs.length; i += 2) {
            p.put(pairs[i], pairs[i + 1]);
        }
        return p;
    }

    static KafkaProducer<String, String> producer(String... pairs) {
        return new KafkaProducer<>(with(pairs), new StringSerializer(), new StringSerializer());
    }

    static KafkaConsumer<String, String> consumer(String group, String... pairs) {
        Properties p = with(pairs);
        p.put("group.id", group);
        p.put("enable.auto.commit", "false");
        p.put("auto.offset.reset", "earliest");
        return new KafkaConsumer<>(p, new StringDeserializer(), new StringDeserializer());
    }

    static void createTopic(String name, int partitions) throws Exception {
        try (Admin a = Admin.create(with())) {
            a.createTopics(List.of(new NewTopic(name, partitions, (short) 3))).all().get();
        }
    }

    /** Produces the values {@code from..to} as strings, each keyed by itself. */
    static void produce(String topic, int from, int to) throws Exception {
        try (KafkaProducer<String, String> p = producer("acks", "all")) {
            List<java.util.concurrent.Future<RecordMetadata>> sent = new ArrayList<>();
            for (int i = from; i < to; i++) {
                sent.add(p.send(new ProducerRecord<>(topic, Integer.toString(i), Integer.toString(i))));
            }
            for (var f : sent) {
                f.get();
            }
        }
    }

    /** Polls until {@code n} records came, then a little longer for any that should not come. */
    static List<ConsumerRecord<String, String>> read(KafkaConsumer<String, String> c, int n) {
        List<ConsumerRecord<String, String>> out = new ArrayList<>();
        long end = System.currentTimeMillis() + 60_000;
        while (out.size() < n && System.currentTimeMillis() < end) {
            c.poll(POLL).forEach(out::add);
        }
        for (int i = 0; i < 10; i++) {
            c.poll(POLL).forEach(out::add);
        }
        check(out.size() == n, "read " + out.size() + " records, expected " + n);
        return out;
    }

    static void idempotentProduceConsume() throws Exception {
        createTopic("java-idem", 6);
        produce("java-idem", 0, 10_000);
        try (var c = consumer("java-idem")) {
            c.subscribe(List.of("java-idem"));
            Set<Integer> seen = new HashSet<>();
            Map<Integer, Integer> last = new HashMap<>();
            for (var r : read(c, 10_000)) {
                int v = Integer.parseInt(r.value());
                check(seen.add(v), "record " + v + " read twice");
                Integer before = last.put(r.partition(), v);
                check(before == null || before < v, "partition " + r.partition() + " out of order at " + v);
            }
        }
    }

    /** Whether the consumer has read every partition it holds to its end. */
    static boolean atEnd(KafkaConsumer<String, String> c) {
        return c.endOffsets(c.assignment()).entrySet().stream().allMatch(e -> c.position(e.getKey()) >= e.getValue());
    }

    static void consumerGroups(String protocol) throws Exception {
        String topic = "java-groups-" + protocol;
        createTopic(topic, 6);
        produce(topic, 0, 600);
        try (var a = consumer(topic, "group.protocol", protocol);
                var b = consumer(topic, "group.protocol", protocol)) {
            a.subscribe(List.of(topic));
            b.subscribe(List.of(topic));
            // Records read before a partition moved are read again by its next owner, so count values, not records.
            Set<String> seen = new HashSet<>();
            boolean settled = false;
            long end = System.currentTimeMillis() + 90_000;
            while (!settled && System.currentTimeMillis() < end) {
                a.poll(POLL).forEach(r -> seen.add(r.value()));
                b.poll(POLL).forEach(r -> seen.add(r.value()));
                Set<TopicPartition> both = new HashSet<>(a.assignment());
                both.addAll(b.assignment());
                settled = seen.size() == 600 && a.assignment().size() == 3 && b.assignment().size() == 3
                        && both.size() == 6 && atEnd(a) && atEnd(b);
            }
            check(settled, "members hold " + a.assignment() + " and " + b.assignment() + " and read " + seen.size());
            a.commitSync();
            b.commitSync();
        }
        produce(topic, 600, 660);
        try (var c = consumer(topic, "group.protocol", protocol)) {
            c.subscribe(List.of(topic));
            for (var r : read(c, 60)) {
                check(Integer.parseInt(r.value()) >= 600, "committed record " + r.value() + " read again");
            }
        }
    }

    static void transactionsV2() throws Exception {
        createTopic("java-txn", 1);
        try (var p = producer("transactional.id", "java-txn-" + UUID.randomUUID())) {
            p.initTransactions();
            for (int i = 0; i < 4; i++) {
                p.beginTransaction();
                p.send(new ProducerRecord<>("java-txn", Integer.toString(i))).get();
                if (i == 2) {
                    p.abortTransaction();
                } else {
                    p.commitTransaction();
                }
            }
            try (Admin a = Admin.create(with())) {
                var tp = new TopicPartition("java-txn", 0);
                var state = a.describeProducers(List.of(tp)).all().get().get(tp);
                int epoch = state.activeProducers().stream().mapToInt(s -> s.producerEpoch()).max().orElse(-1);
                check(epoch >= 4, "producer epoch " + epoch + ", transaction version 2 raises it at each end");
            }
        }
        try (var c = consumer("java-txn", "isolation.level", "read_committed")) {
            c.subscribe(List.of("java-txn"));
            var values = read(c, 3).stream().map(ConsumerRecord::value).toList();
            check(values.equals(List.of("0", "1", "3")), "read_committed saw " + values);
        }
    }

    static KafkaShareConsumer<String, String> shareConsumer(String group) {
        Properties p = with("group.id", group, "share.acknowledgement.mode", "explicit");
        return new KafkaShareConsumer<>(p, new StringDeserializer(), new StringDeserializer());
    }

    static void earliest(String group) throws Exception {
        try (Admin a = Admin.create(with())) {
            var set = new AlterConfigOp(new ConfigEntry("share.auto.offset.reset", "earliest"),
                    AlterConfigOp.OpType.SET);
            a.incrementalAlterConfigs(Map.of(new ConfigResource(ConfigResource.Type.GROUP, group),
                    (Collection<AlterConfigOp>) List.of(set))).all().get();
        }
    }

    static void commit(KafkaShareConsumer<String, String> c) {
        c.commitSync().forEach((tp, error) -> check(error.isEmpty(), "acknowledging " + tp + ": " + error));
    }

    static void shareGroup() throws Exception {
        createTopic("java-share", 1);
        earliest("java-share");
        produce("java-share", 0, 30);
        Map<Integer, Integer> deliveries = new HashMap<>();
        try (var a = shareConsumer("java-share"); var b = shareConsumer("java-share")) {
            a.subscribe(List.of("java-share"));
            b.subscribe(List.of("java-share"));
            long end = System.currentTimeMillis() + 90_000;
            long quietSince = System.currentTimeMillis();
            while (System.currentTimeMillis() < end) {
                for (var c : List.of(a, b)) {
                    var records = c.poll(POLL);
                    for (var r : records) {
                        int v = Integer.parseInt(r.value());
                        int times = deliveries.merge(v, 1, Integer::sum);
                        AcknowledgeType type = v % 3 == 2 ? AcknowledgeType.REJECT
                                : v % 3 == 1 && times == 1 ? AcknowledgeType.RELEASE : AcknowledgeType.ACCEPT;
                        c.acknowledge(r, type);
                    }
                    if (!records.isEmpty()) {
                        commit(c);
                        quietSince = System.currentTimeMillis();
                    }
                }
                if (deliveries.size() == 30 && System.currentTimeMillis() - quietSince > 5_000) {
                    break;
                }
            }
        }
        for (int v = 0; v < 30; v++) {
            int want = v % 3 == 1 ? 2 : 1;
            check(deliveries.getOrDefault(v, 0) == want,
                    "record " + v + " delivered " + deliveries.get(v) + " times, expected " + want);
        }

        createTopic("java-share-close", 1);
        earliest("java-share-close");
        produce("java-share-close", 0, 10);
        try (var b = shareConsumer("java-share-close")) {
            try (var a = shareConsumer("java-share-close")) {
                a.subscribe(List.of("java-share-close"));
                int held = 0;
                long end = System.currentTimeMillis() + 60_000;
                while (held == 0 && System.currentTimeMillis() < end) {
                    held = a.poll(POLL).count();
                }
                check(held > 0, "the first member got nothing");
                // Closed without acknowledging anything: what it holds is released.
            }
            b.subscribe(List.of("java-share-close"));
            Set<String> got = new HashSet<>();
            // Shorter than the record lock (30 s), so only the release can hand the records on.
            long end = System.currentTimeMillis() + 20_000;
            while (got.size() < 10 && System.currentTimeMillis() < end) {
                var records = b.poll(POLL);
                for (var r : records) {
                    got.add(r.value());
                    b.acknowledge(r, AcknowledgeType.ACCEPT);
                }
                if (!records.isEmpty()) {
                    commit(b);
                }
            }
            check(got.size() == 10, "the second member got " + got.size() + " of 10");
        }
    }

    static void admin() throws Exception {
        try (Admin a = Admin.create(with())) {
            a.createTopics(List.of(new NewTopic("java-admin", 3, (short) 3))).all().get();
            int nodes = a.describeCluster().nodes().get().size();
            check(nodes == 3, "describeCluster names " + nodes + " nodes");
            var topic = new ConfigResource(ConfigResource.Type.TOPIC, "java-admin");
            var configs = a.describeConfigs(List.of(topic)).all().get().get(topic);
            check(configs.get("retention.ms") != null, "no retention.ms among the topic's configs");
            var groups = a.listGroups().all().get().stream().map(GroupListing::groupId).toList();
            check(groups.contains("java-idem") && groups.contains("java-share"), "listGroups: " + groups);
            a.deleteTopics(List.of("java-admin")).all().get();
            long end = System.currentTimeMillis() + 30_000;
            while (a.listTopics().names().get().contains("java-admin")) {
                check(System.currentTimeMillis() < end, "java-admin still listed");
                Thread.sleep(200);
            }
        }
    }
}
