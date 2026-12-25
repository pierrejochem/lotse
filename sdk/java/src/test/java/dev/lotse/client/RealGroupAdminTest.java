package dev.lotse.client;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import dev.lotse.net.LotseBinary;
import dev.lotse.proto.ErrorCode;
import dev.lotse.proto.Messages;
import dev.lotse.proto.Messages.DeleteGroupResult;
import java.nio.file.Path;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.function.Supplier;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

/**
 * The group admin calls against three real {@code lotse} processes (ADR 0154): {@link LotseClient#deleteGroups} and
 * {@link LotseClient#deleteOffsets}, as the Rust client's {@code delete_groups} and {@code delete_offsets}, and the
 * group configs. The changes need cluster version 0.5, which a new cluster reaches once every node has reported its release, so the first call is
 * retried while it is refused for the version. Skipped when no executable is found; see {@link LotseBinary}.
 */
class RealGroupAdminTest {
    private static RealCluster cluster;
    private static LotseClient client;

    @BeforeAll
    static void startCluster() throws Exception {
        Path bin = LotseBinary.require();
        cluster = new RealCluster(bin, 3, false);
        cluster.startAll();
        client = newClient();
    }

    @AfterAll
    static void stopCluster() {
        if (client != null) {
            client.close();
        }
        if (cluster != null) {
            cluster.close();
        }
    }

    private static LotseClient newClient() {
        return new LotseClient(ClientConfig.builder(cluster.bootstrap())
                .plaintextOnLoopback()
                .requestTimeout(Duration.ofSeconds(5))
                .retryFor(Duration.ofSeconds(60))
                .build());
    }

    /** Retries {@code action} while the cluster has not reached version 0.5 yet. */
    private static <T> T atVersion05(Supplier<T> action) throws InterruptedException {
        long deadline = System.nanoTime() + Duration.ofSeconds(60).toNanos();
        while (true) {
            try {
                return action.get();
            } catch (ClientException.Broker e) {
                if (!e.code().equals(ErrorCode.UNSUPPORTED_VERSION) || System.nanoTime() > deadline) {
                    throw e;
                }
                Thread.sleep(200);
            }
        }
    }

    /** A member of {@code group} reading {@code stream}, polled until it holds a position, which it commits. */
    private static GroupConsumer member(LotseClient c, String group, String stream) {
        GroupConsumer g = c.joinGroup(group, List.of(stream), GroupConfig.builder().autoCommit(false).build());
        long deadline = System.nanoTime() + Duration.ofSeconds(30).toNanos();
        while (g.positions().isEmpty()) {
            assertTrue(System.nanoTime() < deadline, "the member got partitions");
            g.poll(Duration.ofMillis(200));
        }
        g.commit();
        return g;
    }

    @Test
    void delete_groups_removes_an_empty_group_and_refuses_a_group_with_members() throws Exception {
        cluster.createStreamEverywhere(client, "ga-s", 1);
        client.produce("ga-s", 0, OutMessage.value("a"));
        try (LotseClient other = newClient()) {
            GroupConsumer m = member(other, "ga-busy", "ga-s");
            List<DeleteGroupResult> busy = atVersion05(() -> client.deleteGroups(List.of("ga-busy", "ga-none")));
            assertEquals(
                    List.of(new DeleteGroupResult("ga-busy", ErrorCode.GROUP_NOT_EMPTY),
                            new DeleteGroupResult("ga-none", ErrorCode.GROUP_NOT_FOUND)),
                    busy);
            m.close();
        }
        assertEquals(List.of(new DeleteGroupResult("ga-busy", ErrorCode.NONE)), client.deleteGroups(List.of("ga-busy")));
        assertEquals(
                List.of(new DeleteGroupResult("ga-busy", ErrorCode.GROUP_NOT_FOUND)),
                client.deleteGroups(List.of("ga-busy")));
    }

    @Test
    void delete_offsets_removes_offsets_of_unsubscribed_streams() throws Exception {
        cluster.createStreamEverywhere(client, "go-read", 2);
        cluster.createStreamEverywhere(client, "go-old", 1);
        client.produce("go-read", 0, OutMessage.value("a"));
        client.produce("go-old", 0, OutMessage.value("b"));
        try (LotseClient other = newClient()) {
            // Offsets of go-old from an earlier member, then a member reading go-read.
            member(other, "go-g", "go-old").close();
            GroupConsumer m = member(other, "go-g", "go-read");
            // One call, two outcomes: a stream a member reads keeps its offsets, the other loses them.
            List<OffsetDeletion> mixed = atVersion05(() -> client.deleteOffsets(
                    "go-g", List.of(new StreamPartition("go-read", 1), new StreamPartition("go-old", 0))));
            assertEquals(
                    List.of(new OffsetDeletion("go-read", 1, ErrorCode.GROUP_SUBSCRIBED_TO_TOPIC),
                            new OffsetDeletion("go-old", 0, ErrorCode.NONE)),
                    mixed);
            assertEquals(
                    List.of(new OffsetDeletion("go-read", 0, ErrorCode.GROUP_SUBSCRIBED_TO_TOPIC)),
                    client.deleteOffsets("go-g", List.of(new StreamPartition("go-read", 0))));
            m.close();
        }
        ClientException.Broker e = assertThrows(
                ClientException.Broker.class,
                () -> client.deleteOffsets("no-such-group", List.of(new StreamPartition("go-old", 0))));
        assertEquals(ErrorCode.GROUP_NOT_FOUND, e.code());
    }

    /** What is in force for {@code key} of group {@code gc-g}. */
    private static Messages.GroupConfigEntry inForce(String key) {
        List<Messages.GroupConfigsResult> groups = client.describeGroupConfigs(List.of("gc-g"));
        assertEquals(1, groups.size());
        assertEquals("gc-g", groups.get(0).group());
        assertEquals(ErrorCode.NONE, groups.get(0).error());
        return groups.get(0).configs().stream().filter(c -> c.key().equals(key)).findFirst().orElseThrow();
    }

    @Test
    void group_configs_are_checked_set_read_and_returned_to_their_default() throws Exception {
        String limit = "share.delivery.count.limit";
        Messages.GroupConfigEntry byDefault =
                new Messages.GroupConfigEntry(limit, "5", Messages.GroupConfigSource.KAFKA);
        atVersion05(() -> {
            client.alterGroupConfigs("gc-g", Map.of(limit, "7"), List.of(), true);
            return null;
        });
        assertEquals(byDefault, inForce(limit), "checked, not made");
        client.alterGroupConfigs("gc-g", Map.of(limit, "7"), List.of(), false);
        assertEquals(new Messages.GroupConfigEntry(limit, "7", Messages.GroupConfigSource.GROUP), inForce(limit));
        client.alterGroupConfigs("gc-g", Map.of(), List.of(limit), false);
        assertEquals(byDefault, inForce(limit));
        ClientException.Broker e = assertThrows(
                ClientException.Broker.class,
                () -> client.alterGroupConfigs("gc-g", Map.of("no.such.config", "1"), List.of(), false));
        assertEquals(ErrorCode.INVALID_REQUEST, e.code());
        // Tag 7 of the metrics is read; without a share group it says nothing.
        for (NodeMetrics n : client.nodeMetrics()) {
            assertEquals(List.of(), n.metrics().shares());
            assertEquals(0, n.metrics().sharesLeftOut());
        }
    }
}
