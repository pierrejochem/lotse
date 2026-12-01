package dev.lotse.client;

import dev.lotse.auth.Credentials;
import dev.lotse.net.Address;
import dev.lotse.net.ConnectionOptions;
import dev.lotse.net.TlsConfig;
import dev.lotse.proto.GroupIndex;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.function.Consumer;

/**
 * How a {@link LotseClient} behaves. Immutable; make one with {@link #builder}.
 *
 * <p>The defaults are the Rust client's: 10 s per request, 30 s of retrying, 50 ms between attempts, 5 s for the
 * leader to wait for the quorum on a produce, idempotent produce, tenant {@code default}. There is no default for
 * the transport: call {@link Builder#tls} or {@link Builder#plaintextOnLoopback}, or the client refuses to connect.
 */
public final class ClientConfig {
    /** The tenant every cluster has. */
    public static final String DEFAULT_TENANT = "default";

    private final List<Address> bootstrap;
    private final Duration requestTimeout;
    private final Duration retryFor;
    private final Duration backoff;
    private final Duration produceTimeout;
    private final boolean idempotent;
    private final Duration txnTimeout;
    private final String producerName;
    private final String transactionalId;
    private final Duration metadataMaxAge;
    private final String tenant;
    private final String zone;
    private final Credentials credentials;
    private final TlsConfig tls;
    private final boolean plaintextOnLoopback;
    private final List<java.nio.file.Path> renewCertificateFiles;
    private final Duration renewCheck;

    private ClientConfig(Builder b) {
        this.bootstrap = List.copyOf(b.bootstrap);
        this.requestTimeout = b.requestTimeout;
        this.retryFor = b.retryFor;
        this.backoff = b.backoff;
        this.produceTimeout = b.produceTimeout;
        this.idempotent = b.idempotent;
        this.txnTimeout = b.txnTimeout;
        this.producerName = b.producerName;
        this.transactionalId = b.transactionalId;
        this.metadataMaxAge = b.metadataMaxAge;
        this.tenant = b.tenant;
        this.zone = b.zone;
        this.credentials = b.credentials;
        this.tls = b.tls;
        this.plaintextOnLoopback = b.plaintextOnLoopback;
        this.renewCertificateFiles = b.renewCertificateFiles;
        this.renewCheck = b.renewCheck;
    }

    /**
     * Starts a configuration.
     *
     * @param bootstrap brokers to ask for metadata first, each {@code host:port}; at least one
     */
    public static Builder builder(String... bootstrap) {
        return builder(List.of(bootstrap));
    }

    /** Starts a configuration; see {@link #builder(String...)}. */
    public static Builder builder(List<String> bootstrap) {
        return new Builder(bootstrap);
    }

    /** Brokers to ask for metadata first. */
    public List<Address> bootstrap() {
        return bootstrap;
    }

    /** How long one request may take before it counts as lost. */
    public Duration requestTimeout() {
        return requestTimeout;
    }

    /** How long retriable failures (no leader, broken connections) are retried before {@link ClientException.GaveUp}. */
    public Duration retryFor() {
        return retryFor;
    }

    /** The pause between retries. */
    public Duration backoff() {
        return backoff;
    }

    /** How long the leader waits for the quorum on a produce. */
    public Duration produceTimeout() {
        return produceTimeout;
    }

    /** Whether produce is idempotent. */
    public boolean idempotent() {
        return idempotent;
    }

    /** How long a transaction may stay open before the coordinator aborts it. */
    public Duration txnTimeout() {
        return txnTimeout;
    }

    /** The idempotent producer's stable name, or {@code null} (ADR 0071). */
    public String producerName() {
        return producerName;
    }

    /** The transactional id, or {@code null}: {@link LotseClient#beginTransaction} needs one. */
    public String transactionalId() {
        return transactionalId;
    }

    /**
     * How long exchange bindings learnt from metadata are used before they are asked for again. Routes of streams
     * do not expire by age: they are used until a request fails, as in the Rust client.
     */
    public Duration metadataMaxAge() {
        return metadataMaxAge;
    }

    /**
     * The tenant resources created by this client go to, and the one its transactional and group ids live in (ADR
     * 0062).
     */
    public String tenant() {
        return tenant;
    }

    /**
     * The zone this client runs in, or {@code null}. With one, it fetches from a replica of the partition in that
     * zone, which serves the committed data it has, and from the leader if there is none (ADR 0104); a leader it
     * fetched from may send it back there. Committed group offsets and the admin {@code describe} calls are read from
     * a node in that zone that has applied what this client saw, else from the leader.
     */
    public String zone() {
        return zone;
    }

    /** The SASL credentials, or {@code null}. */
    public Credentials credentials() {
        return credentials;
    }

    /**
     * The certificate and key files the client renews by itself in the renewal window (ADR 0123), certificate first,
     * or {@code null} if it does not.
     */
    public List<java.nio.file.Path> renewCertificateFiles() {
        return renewCertificateFiles;
    }

    /** How often the client looks whether its certificate may be renewed, when it renews by itself. */
    public Duration renewCheck() {
        return renewCheck;
    }

    ConnectionOptions connectionOptions(Consumer<List<GroupIndex>> onApplied, java.util.function.LongConsumer onThrottled) {
        ConnectionOptions.Builder b = ConnectionOptions.builder()
                .requestTimeout(requestTimeout)
                .credentials(credentials)
                .onApplied(onApplied)
                .onThrottled(onThrottled);
        if (tls != null) {
            b.tls(tls);
        } else if (plaintextOnLoopback) {
            b.plaintextOnLoopback();
        }
        return b.build();
    }

    /** Builds a {@link ClientConfig}. */
    public static final class Builder {
        private final List<Address> bootstrap = new ArrayList<>();
        private Duration requestTimeout = Duration.ofSeconds(10);
        private Duration retryFor = Duration.ofSeconds(30);
        private Duration backoff = Duration.ofMillis(50);
        private Duration produceTimeout = Duration.ofSeconds(5);
        private boolean idempotent = true;
        private Duration txnTimeout = Duration.ofSeconds(60);
        private String producerName;
        private String transactionalId;
        private Duration metadataMaxAge = Duration.ofSeconds(30);
        private String tenant = DEFAULT_TENANT;
        private String zone;
        private Credentials credentials;
        private TlsConfig tls;
        private boolean plaintextOnLoopback;
        private List<java.nio.file.Path> renewCertificateFiles;
        private Duration renewCheck = Duration.ofHours(1);

        private Builder(List<String> bootstrap) {
            for (String b : bootstrap) {
                this.bootstrap.add(Address.parse(b));
            }
            if (this.bootstrap.isEmpty()) {
                throw new IllegalArgumentException("a client needs at least one bootstrap address");
            }
        }

        /** How long one request may take before it counts as lost. Default 10 s. */
        public Builder requestTimeout(Duration d) {
            this.requestTimeout = positive(d);
            return this;
        }

        /** How long retriable failures are retried. Default 30 s. */
        public Builder retryFor(Duration d) {
            this.retryFor = positive(d);
            return this;
        }

        /** The pause between retries. Default 50 ms. */
        public Builder backoff(Duration d) {
            this.backoff = positive(d);
            return this;
        }

        /** How long the leader waits for the quorum on a produce. Default 5 s. */
        public Builder produceTimeout(Duration d) {
            this.produceTimeout = positive(d);
            return this;
        }

        /**
         * Produce idempotently (the default). Needs the coordinator group, which every cluster started from a
         * cluster file has. Without it an unknown outcome is never retried, since a retry could write twice.
         */
        public Builder idempotent(boolean on) {
            this.idempotent = on;
            return this;
        }

        /** How long a transaction may stay open. Default 60 s. */
        public Builder txnTimeout(Duration d) {
            this.txnTimeout = positive(d);
            return this;
        }

        /**
         * A stable name for the idempotent producer (ADR 0071): the producer id comes from the coordinator under the
         * name, and every start raises its epoch, so a restarted client fences its earlier instance. Names share one
         * namespace with transactional ids; one client instance per name. Default none: a fresh id per client.
         */
        public Builder producerName(String name) {
            if (name != null && (name.isEmpty() || name.indexOf('\0') >= 0)) {
                throw new IllegalArgumentException("a producer name is not empty and has no NUL");
            }
            this.producerName = name;
            return this;
        }

        /**
         * The transactional id for {@link LotseClient#beginTransaction} (ADR 0029). The first transaction gets the
         * producer id from the coordinator under it, which fences an earlier client with the same id; an
         * unfinished transaction of that client is aborted. One client instance per id. It lives in the configured
         * tenant (ADR 0062). Default none: no transactions.
         */
        public Builder transactionalId(String id) {
            if (id != null && (id.isEmpty() || id.indexOf('\0') >= 0)) {
                throw new IllegalArgumentException("a transactional id is not empty and has no NUL");
            }
            this.transactionalId = id;
            return this;
        }

        /** How long exchange bindings are used before they are asked for again. Default 30 s. */
        public Builder metadataMaxAge(Duration d) {
            this.metadataMaxAge = positive(d);
            return this;
        }

        /**
         * The tenant resources created by this client go to, and its transactional and group ids live in. Default
         * {@code default}.
         */
        public Builder tenant(String tenant) {
            this.tenant = Objects.requireNonNull(tenant);
            return this;
        }

        /**
         * The zone this client runs in: fetches go to a replica there, the leader if there is none (ADR 0104), and
         * offset and admin reads to a node there that has applied what this client saw. Default none: reads go to the
         * leader.
         */
        public Builder zone(String zone) {
            this.zone = zone;
            return this;
        }

        /** Logs in on every connection. Without it only a client certificate, if any, identifies the client. */
        public Builder credentials(Credentials credentials) {
            this.credentials = credentials;
            return this;
        }

        /** Connects with TLS 1.3 as {@code tls} says. */
        public Builder tls(TlsConfig tls) {
            this.tls = Objects.requireNonNull(tls);
            this.plaintextOnLoopback = false;
            return this;
        }

        /** Allows plain TCP to loopback addresses only; for development and tests. */
        public Builder plaintextOnLoopback() {
            this.plaintextOnLoopback = true;
            this.tls = null;
            return this;
        }

        /**
         * Renews the client certificate in these files by itself (ADR 0123): the client looks at the certificate
         * when it starts and every {@link #renewCheck}, and once its renewal window is open renews it over a
         * connection and writes the new key and chain over the files. Give the same files to
         * {@link TlsConfig.Builder#clientIdentity(java.nio.file.Path, java.nio.file.Path)}, which reads them again
         * for the next connection. Off by default.
         */
        public Builder renewCertificate(java.nio.file.Path certPem, java.nio.file.Path keyPem) {
            this.renewCertificateFiles = List.of(certPem, keyPem);
            return this;
        }

        /** How often to look whether the certificate may be renewed; an hour by default. */
        public Builder renewCheck(Duration every) {
            if (every.isNegative() || every.isZero()) {
                throw new IllegalArgumentException("renewCheck must be positive");
            }
            this.renewCheck = every;
            return this;
        }

        /** Builds the configuration. */
        public ClientConfig build() {
            return new ClientConfig(this);
        }

        private static Duration positive(Duration d) {
            if (d.isZero() || d.isNegative()) {
                throw new IllegalArgumentException("a duration must be positive");
            }
            return d;
        }
    }
}
