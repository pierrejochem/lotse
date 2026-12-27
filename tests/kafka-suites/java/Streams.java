import java.io.File;
import java.io.FileReader;
import java.io.Reader;
import java.nio.file.Files;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.concurrent.Future;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.LongDeserializer;
import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.apache.kafka.common.utils.Utils;
import org.apache.kafka.streams.KafkaStreams;
import org.apache.kafka.streams.StreamsBuilder;
import org.apache.kafka.streams.StreamsConfig;
import org.apache.kafka.streams.kstream.Consumed;
import org.apache.kafka.streams.kstream.Grouped;
import org.apache.kafka.streams.kstream.Produced;

/**
 * Kafka Streams against Lotse: a word count with exactly-once processing that is restarted without its state
 * directory, so that it rebuilds from the changelog. The argument is a client properties file. Streams keeps its
 * consumers on the classic group protocol.
 */
public class Streams {
    static final Properties BASE = new Properties();

    public static void main(String[] args) throws Exception {
        try (Reader r = new FileReader(args[0])) {
            BASE.load(r);
        }
        System.out.println("=== streams word count");
        try (Admin a = Admin.create(copy())) {
            a.createTopics(List.of(new NewTopic("words", 3, (short) 3), new NewTopic("counts", 3, (short) 3)))
                    .all().get();
        }
        File state = Files.createTempDirectory("streams-state").toFile();
        produceWords();
        count(state, 100, Map.of());
        Utils.delete(state);
        // What the first run wrote ends here: a restart that rebuilds from the changelog counts on from 100.
        Map<TopicPartition, Long> written = ends();
        produceWords();
        count(state, 200, written);
        Utils.delete(state);
    }

    static Properties copy() {
        Properties p = new Properties();
        p.putAll(BASE);
        return p;
    }

    /** 1,000 words: each of ten words 100 times. */
    static void produceWords() throws Exception {
        try (var p = new KafkaProducer<>(copy(), new StringSerializer(), new StringSerializer())) {
            List<Future<RecordMetadata>> sent = new ArrayList<>();
            for (int i = 0; i < 1_000; i++) {
                sent.add(p.send(new ProducerRecord<>("words", "word" + i % 10)));
            }
            for (var f : sent) {
                f.get();
            }
        }
    }

    static Map<TopicPartition, Long> ends() {
        Properties p = copy();
        p.put("isolation.level", "read_committed");
        try (var c = new KafkaConsumer<>(p, new StringDeserializer(), new LongDeserializer())) {
            return c.endOffsets(c.partitionsFor("counts").stream()
                    .map(i -> new TopicPartition(i.topic(), i.partition())).toList());
        }
    }

    /**
     * Runs the application until the output's latest count of every word is {@code want}. No count written from the
     * offsets {@code before} on may be 100 or less where they are given: that would be counting from the start again.
     */
    static void count(File state, long want, Map<TopicPartition, Long> before) throws Exception {
        Properties p = copy();
        p.put(StreamsConfig.APPLICATION_ID_CONFIG, "word-count");
        p.put(StreamsConfig.PROCESSING_GUARANTEE_CONFIG, StreamsConfig.EXACTLY_ONCE_V2);
        p.put(StreamsConfig.REPLICATION_FACTOR_CONFIG, 3);
        p.put(StreamsConfig.STATE_DIR_CONFIG, state.getPath());
        var builder = new StreamsBuilder();
        builder.stream("words", Consumed.with(Serdes.String(), Serdes.String()))
                .groupBy((key, word) -> word, Grouped.with(Serdes.String(), Serdes.String()))
                .count()
                .toStream()
                .to("counts", Produced.with(Serdes.String(), Serdes.Long()));
        Properties read = copy();
        read.put("group.id", "counts-reader-" + want);
        read.put("auto.offset.reset", "earliest");
        read.put("isolation.level", "read_committed");
        Map<String, Long> latest = new HashMap<>();
        try (var streams = new KafkaStreams(builder.build(), p);
                var c = new KafkaConsumer<>(read, new StringDeserializer(), new LongDeserializer())) {
            streams.start();
            c.subscribe(List.of("counts"));
            long end = System.currentTimeMillis() + 120_000;
            long reached = 0;
            while (System.currentTimeMillis() < end) {
                c.poll(Duration.ofMillis(200)).forEach(r -> {
                    Long from = before.get(new TopicPartition(r.topic(), r.partition()));
                    if (from != null && r.offset() >= from && r.value() <= want - 100) {
                        System.err.println("counted again from the start: " + r.key() + " " + r.value()
                                + " at offset " + r.offset() + " of partition " + r.partition());
                        System.exit(1);
                    }
                    latest.put(r.key(), r.value());
                });
                boolean all = latest.size() == 10 && latest.values().stream().allMatch(v -> v == want);
                if (all && reached == 0) {
                    reached = System.currentTimeMillis();
                }
                // A little longer: a count that goes past what is wanted was counted twice.
                if (reached != 0 && System.currentTimeMillis() - reached > 3_000) {
                    break;
                }
            }
        }
        if (latest.size() != 10 || latest.values().stream().anyMatch(v -> v != want)) {
            System.err.println("expected each of 10 words " + want + " times, got " + latest);
            System.exit(1);
        }
    }
}
