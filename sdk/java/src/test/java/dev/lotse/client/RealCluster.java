package dev.lotse.client;

import dev.lotse.net.Address;
import dev.lotse.net.LotseBinary;
import dev.lotse.net.TlsConfig;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.TimeUnit;

/**
 * Real {@code lotse} processes started from a generated cluster file: plain TCP on loopback with no authentication,
 * or TLS with {@code alice} as the cluster admin (certificate login).
 */
final class RealCluster implements AutoCloseable {
    final Path dir;
    final Path config;
    final Path bin;
    final boolean tls;
    final List<Address> clientAddresses = new ArrayList<>();
    private final Process[] processes;

    RealCluster(Path bin, int nodes, boolean tls) throws IOException, InterruptedException {
        this.bin = bin;
        this.tls = tls;
        this.dir = Files.createTempDirectory("lotse-sdk-cluster");
        this.config = dir.resolve("cluster.toml");
        this.processes = new Process[nodes + 1];
        StringBuilder text = new StringBuilder("[cluster]\ndata_dir = \"" + dir + "/data/node-{id}\"\n\n");
        if (tls) {
            text.append("[tls]\nca = \"").append(dir).append("/tls/ca.pem\"\ncert = \"").append(dir)
                    .append("/tls/node-{id}.pem\"\nkey = \"").append(dir).append("/tls/node-{id}.key\"\n")
                    .append("renewal_ca = \"").append(dir).append("/tls/renewal-ca.pem\"\n\n");
        } else {
            text.append("[tls]\nplaintext_on_loopback = true\n\n");
        }
        // A test on a real disk sets no free space limit: a runner low on disk would refuse new data (ADR 0122).
        text.append("[retention]\nms = -1\n\n[disk]\nfree_limit = 0\n\n[auth]\n");
        text.append(tls ? "admins = [\"alice\"]\n" : "required = false\n");
        for (int id = 1; id <= nodes; id++) {
            int peer = LotseBinary.freePort();
            int client = LotseBinary.freePort();
            clientAddresses.add(new Address("127.0.0.1", client));
            text.append("\n[[node]]\nid = ").append(id).append("\npeer = \"127.0.0.1:").append(peer)
                    .append("\"\nclient = \"127.0.0.1:").append(client).append("\"\n");
        }
        Files.writeString(config, text.toString());
        if (tls) {
            LotseBinary.run(bin, "certs", "--config", config.toString());
            LotseBinary.run(bin, "certs", "--config", config.toString(), "--client", "alice", "--out",
                    dir.resolve("clients").toString());
            // For renewal (ADR 0123): the renewal CA, and two users whose certificates are in their window from
            // the start, 20 days long.
            LotseBinary.run(bin, "certs", "--config", config.toString(), "--renewal-ca");
            for (String user : List.of("carol", "dave")) {
                LotseBinary.run(bin, "certs", "--config", config.toString(), "--client", user, "--out",
                        dir.resolve("clients").toString(), "--days", "20");
            }
        }
    }

    TlsConfig adminTls() throws IOException {
        return TlsConfig.fromFiles(
                dir.resolve("tls/ca.pem"), dir.resolve("clients/alice.pem"), dir.resolve("clients/alice.key"));
    }

    /** TLS as {@code user}, from the files {@code lotse certs} wrote, read again when they change. */
    TlsConfig userTls(String user) throws IOException {
        return TlsConfig.fromFiles(dir.resolve("tls/ca.pem"), certFile(user), keyFile(user));
    }

    Path certFile(String user) {
        return dir.resolve("clients/" + user + ".pem");
    }

    Path keyFile(String user) {
        return dir.resolve("clients/" + user + ".key");
    }

    TlsConfig anonymousTls() throws IOException {
        return TlsConfig.fromFiles(dir.resolve("tls/ca.pem"));
    }

    List<String> bootstrap() {
        return clientAddresses.stream().map(Address::toString).toList();
    }

    Address address(int node) {
        return clientAddresses.get(node - 1);
    }

    void startAll() throws IOException {
        for (int id = 1; id < processes.length; id++) {
            start(id);
        }
    }

    void start(int id) throws IOException {
        processes[id] = new ProcessBuilder(bin.toString(), "run", "--config", config.toString(), "--node", String.valueOf(id))
                .redirectErrorStream(true)
                .redirectOutput(ProcessBuilder.Redirect.appendTo(dir.resolve("node-" + id + ".log").toFile()))
                .start();
    }

    /** Kills the node without warning (SIGKILL), as a crash. */
    void kill(int id) throws InterruptedException {
        Process p = processes[id];
        if (p != null) {
            p.destroyForcibly();
            p.waitFor(10, TimeUnit.SECONDS);
            processes[id] = null;
        }
    }

    String log(int id) {
        try {
            return Files.readString(dir.resolve("node-" + id + ".log"));
        } catch (IOException e) {
            return "(no log)";
        }
    }

    @Override
    public void close() {
        for (Process p : processes) {
            if (p != null) {
                p.destroyForcibly();
            }
        }
    }

    /**
     * Pins the leader of {@code name}'s first partition to the node that leads it now ({@code moveLeader}, ADR 0065)
     * and waits until that node has led it in one term for five reads in a row. A new group's leader moves to the
     * group's preferred node in its first seconds (ADR 0050), and a test that relies on what its leader keeps in memory
     * (what is in flight, delivery counts, a single active consumer, produce counters) breaks if that move falls inside
     * it; waiting for "the same leader for a while" only guesses when the move comes. A pinned leader is left where it
     * is.
     */
    static void pinLeader(LotseClient client, String name) throws InterruptedException {
        long deadline = System.nanoTime() + java.time.Duration.ofSeconds(60).toNanos();
        dev.lotse.proto.Messages.PartitionMetadata p = partition0(client, name);
        while (p == null || p.leader() == 0) {
            if (System.nanoTime() > deadline) {
                throw new AssertionError("no leader for " + name);
            }
            Thread.sleep(100);
            p = partition0(client, name);
        }
        long leader = p.leader();
        client.moveLeader(name, 0, leader);
        long lastLeader = 0;
        long lastTerm = -1;
        int same = 0;
        while (same < 5) {
            if (System.nanoTime() > deadline) {
                throw new AssertionError("node " + leader + " does not settle as the leader of " + name);
            }
            Thread.sleep(100);
            p = partition0(client, name);
            long nowLeader = p == null ? 0 : p.leader();
            long nowTerm = p == null ? -1 : p.leaderTerm();
            same = nowLeader == leader && nowLeader == lastLeader && nowTerm == lastTerm ? same + 1 : 0;
            lastLeader = nowLeader;
            lastTerm = nowTerm;
        }
    }

    /**
     * Creates a stream and waits until every node knows it, with all its partitions. A node that coordinates a group
     * keeps only the streams it knows from a member's subscription when it joins: a stream that node has not applied
     * yet is dropped from the subscription for good, so a member that joins in that moment never gets a partition. The
     * tests do not want to measure that race (the C# tests' {@code RealWaits} waits the same way). Plain TCP only.
     */
    void createStreamEverywhere(LotseClient client, String name, int partitions) throws InterruptedException {
        client.createStream(name, partitions, 3);
        for (int node = 1; node < processes.length; node++) {
            try (LotseClient probe = new LotseClient(ClientConfig.builder(List.of(address(node).toString()))
                    .plaintextOnLoopback()
                    .requestTimeout(java.time.Duration.ofSeconds(5))
                    .retryFor(java.time.Duration.ofSeconds(60))
                    .build())) {
                long deadline = System.nanoTime() + java.time.Duration.ofSeconds(60).toNanos();
                while (probe.metadata(name).resources().stream()
                        .noneMatch(r -> r.name().equals(name) && r.error().isOk() && r.partitions().size() == partitions)) {
                    if (System.nanoTime() > deadline) {
                        throw new AssertionError("node " + node + " does not know " + name + "\n" + log(node));
                    }
                    Thread.sleep(50);
                }
            }
        }
    }

    /** Who leads {@code name}'s first partition and since which term: {@code "leader@term"}, or {@code "none"}. */
    static String leaderTerm(LotseClient client, String name) {
        dev.lotse.proto.Messages.PartitionMetadata p = partition0(client, name);
        return p == null || p.leader() == 0 ? "none" : p.leader() + "@" + p.leaderTerm();
    }

    /** What a scenario watches: the leaders of the partitions it relies on, as they were when it began to rely on them. */
    static final class Steady {
        private final LotseClient client;
        private final java.util.Map<String, String> seen = new java.util.LinkedHashMap<>();

        Steady(LotseClient client) {
            this.client = client;
        }

        /** Starts watching {@code name}'s first partition, once it has a leader the scenario relies on. */
        void watch(String name) {
            seen.put(name, leaderTerm(client, name));
        }

        /** Whether any watched partition has another leader or term than when it was first watched. */
        boolean moved() {
            return seen.entrySet().stream().anyMatch(e -> !leaderTerm(client, e.getKey()).equals(e.getValue()));
        }
    }

    /** A scenario: the attempt number goes into its names, so an attempt starts on new queues or streams. */
    @FunctionalInterface
    interface Scenario {
        void run(Steady steady, int attempt) throws Exception;
    }

    /**
     * Runs a scenario that relies on its leaders staying where they are, and runs it again, with new names, if it
     * fails after one of them moved or with {@code NOT_LEADER}. A leader that a starved node's lost election moves is no
     * fault, and an application meets it too. A failure with every leader where it was is a failure: it is thrown at
     * once, so the check stays as strict as it was. As the Node.js tests do.
     */
    static void retryIfLeaderMoved(LotseClient client, Scenario body) throws Exception {
        int attempts = 4;
        for (int attempt = 1; ; attempt++) {
            Steady steady = new Steady(client);
            try {
                body.run(steady, attempt);
                return;
            } catch (Exception | AssertionError e) {
                boolean notLeader =
                        e instanceof ClientException.Broker b && b.code().equals(dev.lotse.proto.ErrorCode.NOT_LEADER);
                if (attempt >= attempts || !(notLeader || steady.moved())) {
                    throw e;
                }
            }
        }
    }

    private static dev.lotse.proto.Messages.PartitionMetadata partition0(LotseClient client, String name) {
        for (var r : client.metadata(name).resources()) {
            if (r.name().equals(name)) {
                for (var p : r.partitions()) {
                    if (p.partition() == 0) {
                        return p;
                    }
                }
            }
        }
        return null;
    }
}
