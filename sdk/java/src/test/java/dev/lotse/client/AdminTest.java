package dev.lotse.client;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import dev.lotse.auth.AccessToken;
import dev.lotse.auth.ScramCredential;
import dev.lotse.auth.TokenLifetime;
import dev.lotse.proto.ErrorCode;
import dev.lotse.proto.LeaderHint;
import dev.lotse.proto.Messages;
import dev.lotse.proto.Messages.BindingMetadata;
import dev.lotse.proto.Messages.ExchangeMetadata;
import dev.lotse.proto.Messages.ResourceMetadata;
import dev.lotse.proto.Request;
import dev.lotse.proto.Response;
import dev.lotse.record.ByteString;
import dev.lotse.record.Header;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/** Admin calls against scripted brokers: node 2 leads the metadata group, node 1 points to it. */
class AdminTest {
    private static final long EXCHANGE_ID = 20;
    private static final long QUEUE_ID = 21;
    private static final long STREAM_ID = 7;

    private FakeNode a;
    private FakeNode b;
    private LotseClient client;
    private final AtomicInteger calls = new AtomicInteger();

    @BeforeEach
    void start() throws IOException {
        a = new FakeNode(1);
        b = new FakeNode(2);
    }

    @AfterEach
    void stop() {
        if (client != null) {
            client.close();
        }
        a.close();
        b.close();
    }

    private Response metadata() {
        ExchangeMetadata x = new ExchangeMetadata(
                Messages.ExchangeType.DIRECT, List.of(new BindingMetadata(QUEUE_ID, "k", List.of(), true)));
        return Fx.metadata(
                List.of(a, b),
                Fx.stream("s", STREAM_ID, Fx.partition(0, 2, 1, 2L)),
                new ResourceMetadata(
                        ErrorCode.NONE, "x", "default", EXCHANGE_ID, Messages.ResourceKind.EXCHANGE, List.of(), x),
                new ResourceMetadata(
                        ErrorCode.NONE, "q", "default", QUEUE_ID, Messages.ResourceKind.QUEUE,
                        List.of(Fx.partition(0, 2, 1, 2L)), null));
    }

    /** Node 1 answers metadata and sends admin requests to node 2; node 2 answers with {@code admin}. */
    private void serve(FakeNode.Handler admin) {
        a.on((n, r) -> r instanceof Request.Metadata ? metadata() : pointToB(r));
        b.on((n, r) -> r instanceof Request.Metadata ? metadata() : admin.handle(n, r));
        client = new LotseClient(Fx.config(a).retryFor(Duration.ofSeconds(1)).build());
    }

    private static Response pointToB(Request r) {
        LeaderHint hint = new LeaderHint(2, 1);
        if (r instanceof Request.CreateStream || r instanceof Request.CreateQueue || r instanceof Request.DeclareExchange) {
            return new Response.Create(ErrorCode.NOT_LEADER, 0, null, hint);
        }
        if (r instanceof Request.Bind || r instanceof Request.Unbind) {
            return new Response.Outcome(ErrorCode.NOT_LEADER, hint);
        }
        if (r instanceof Request.DescribeConfigs) {
            return new Response.DescribeConfigs(ErrorCode.NOT_LEADER, hint, List.of());
        }
        if (r instanceof Request.DescribeCertificates) {
            return new Response.DescribeCertificates(ErrorCode.NOT_LEADER, hint, 0L, List.of());
        }
        if (r instanceof Request.DescribeCertificateRequests) {
            return new Response.DescribeCertificateRequests(ErrorCode.NOT_LEADER, hint, 0L, List.of());
        }
        if (r instanceof Request.DescribeQuotas) {
            return new Response.DescribeQuotas(ErrorCode.NOT_LEADER, hint, null, List.of());
        }
        if (r instanceof Request.DescribeLimits) {
            return new Response.DescribeLimits(ErrorCode.NOT_LEADER, hint, List.of(), List.of());
        }
        if (r instanceof Request.DescribeGroupConfigs) {
            return new Response.DescribeGroupConfigs(ErrorCode.NOT_LEADER, null, hint, List.of());
        }
        if (r instanceof Request.DescribeAudit) {
            return new Response.DescribeAudit(ErrorCode.NOT_LEADER, hint, List.of(), 0);
        }
        if (r instanceof Request.DescribeUpgrade) {
            return new Response.DescribeUpgrade(ErrorCode.NOT_LEADER, hint, null, false, null, List.of());
        }
        if (r instanceof Request.CreateToken) {
            return new Response.CreateToken(ErrorCode.NOT_LEADER, null, 0, 0, hint);
        }
        if (r instanceof Request.DescribeTokens) {
            return new Response.DescribeTokens(ErrorCode.NOT_LEADER, hint, List.of());
        }
        return new Response.Admin(ErrorCode.NOT_LEADER, null, hint);
    }

    private static Response.Admin ok() {
        return new Response.Admin(ErrorCode.NONE, null, null);
    }

    @Test
    void aCreateFollowsTheHintToTheMetadataLeader() {
        serve((n, r) -> new Response.Create(ErrorCode.NONE, EXCHANGE_ID, null, null));
        assertEquals(EXCHANGE_ID, client.declareExchange("x", Messages.ExchangeType.TOPIC));
        Request.DeclareExchange d = b.requests(Request.DeclareExchange.class).get(0);
        assertEquals(Messages.ExchangeType.TOPIC, d.exchangeType());
        assertEquals("default", d.tenant());
        client.createStream("t", 1, 3);
        assertEquals(1, a.requests(Request.CreateStream.class).size() + a.requests(Request.DeclareExchange.class).size(),
                "the leader, once known, is asked directly");
        assertThrows(IllegalArgumentException.class, () -> client.declareExchange("y", 4));
    }

    @Test
    void aCreateWhoseAnswerWasLostFindsItAndSaysSo() {
        serve((n, r) -> {
            if (calls.incrementAndGet() == 1) {
                throw new FakeNode.Drop();
            }
            return new Response.Create(ErrorCode.RESOURCE_EXISTS, 9, null, null);
        });
        ClientException.ResourceExists e =
                assertThrows(ClientException.ResourceExists.class, () -> client.declareExchange("x", 0));
        assertEquals(9, e.resourceId());
    }

    @Test
    void aDeleteIsDoneOnceTheResourceIsGone() {
        serve((n, r) -> {
            Request.DeleteResource d = (Request.DeleteResource) r;
            if (d.ifEmpty()) {
                return new Response.Admin(ErrorCode.RESOURCE_NOT_EMPTY, "2 messages", null);
            }
            return new Response.Admin(ErrorCode.UNKNOWN_RESOURCE, null, null);
        });
        assertEquals(QUEUE_ID, client.delete("q"), "deleted by someone else: done");
        assertEquals(QUEUE_ID, b.requests(Request.DeleteResource.class).get(0).resourceId());
        ClientException.Broker e = assertThrows(ClientException.Broker.class, () -> client.deleteIfEmpty("q"));
        assertEquals(ErrorCode.RESOURCE_NOT_EMPTY, e.code());
        assertEquals("2 messages", e.brokerMessage());
        assertThrows(ClientException.UnknownStream.class, () -> client.delete("nothing"));
    }

    @Test
    void bindingsNameBothResourcesAndAPublishInATransactionSeesThem() {
        serve((n, r) -> new Response.Outcome(ErrorCode.NONE, null));
        client.exchange("x");
        int before = a.requests(Request.Metadata.class).size() + b.requests(Request.Metadata.class).size();
        client.exchange("x");
        assertEquals(before, a.requests(Request.Metadata.class).size() + b.requests(Request.Metadata.class).size(),
                "kept for metadataMaxAge");
        client.bind("x", "q", "k2");
        Request.Bind bind = b.requests(Request.Bind.class).get(0);
        assertEquals(EXCHANGE_ID, bind.exchangeId());
        assertEquals(QUEUE_ID, bind.queueId());
        assertEquals("k2", bind.bindingKey());
        int afterBind = a.requests(Request.Metadata.class).size() + b.requests(Request.Metadata.class).size();
        client.exchange("x");
        assertTrue(a.requests(Request.Metadata.class).size() + b.requests(Request.Metadata.class).size() > afterBind,
                "asked again after a bind");
        client.bindHeaders("x", "q", List.of(new Header(ByteString.utf8("region"), ByteString.utf8("eu")),
                new Header(ByteString.utf8("flag"), null)), false);
        Request.Bind headers = b.requests(Request.Bind.class).get(1);
        assertEquals(List.of(new Messages.HeaderMatch(ByteString.utf8("region"), ByteString.utf8("eu")),
                new Messages.HeaderMatch(ByteString.utf8("flag"), null)), headers.headerMatch());
        assertEquals(false, headers.matchAll());
        client.unbind("x", "q", "k2");
        assertEquals("k2", b.requests(Request.Unbind.class).get(0).bindingKey());
    }

    @Test
    void purgeGoesOnUntilTheLeaderSaysThereIsNoMore() {
        a.on((n, r) -> metadata());
        b.on((n, r) -> {
            if (r instanceof Request.Metadata) {
                return metadata();
            }
            Request.QueueAction q = (Request.QueueAction) r;
            return q.upTo() == 0
                    ? new Response.QueueAction(ErrorCode.NONE, null, 3, 10, true, null)
                    : new Response.QueueAction(ErrorCode.NONE, null, 2, 12, false, null);
        });
        client = new LotseClient(Fx.config(a).build());
        assertEquals(5, client.purge("q"));
        List<Request.QueueAction> sent = b.requests(Request.QueueAction.class);
        assertEquals(2, sent.size());
        assertEquals(10, sent.get(1).upTo(), "the next round starts where the last ended");
        assertEquals(false, sent.get(0).requeue());
        assertEquals(QUEUE_ID, sent.get(0).queueId());
        client.requeue("q");
        assertEquals(true, b.requests(Request.QueueAction.class).get(2).requeue());
    }

    @Test
    void settingsAreChangedAndRead() {
        serve((n, r) -> {
            if (r instanceof Request.DescribeConfigs) {
                return new Response.DescribeConfigs(ErrorCode.NONE, null, List.of(new Messages.ResourceConfigs(
                        QUEUE_ID, ErrorCode.NONE,
                        List.of(new Messages.ConfigEntry("ack.timeout.ms", "500", Messages.ConfigSource.DYNAMIC)))));
            }
            return ok();
        });
        client.alterConfigs("q", Map.of("ack.timeout.ms", "500"), List.of("max.deliveries"));
        Request.AlterConfigs alter = b.requests(Request.AlterConfigs.class).get(0);
        assertEquals(QUEUE_ID, alter.resourceId());
        assertEquals(List.of(new Messages.Config("ack.timeout.ms", "500")), alter.set());
        assertEquals(List.of("max.deliveries"), alter.delete());
        assertEquals("500", client.describeConfigs("q").get(0).value());
    }

    @Test
    void aPasswordLeavesTheClientOnlyAsASaltedCredential() {
        serve((n, r) -> ok());
        client.setUserPassword("alice", "s3cret");
        Request.AlterUser u = b.requests(Request.AlterUser.class).get(0);
        assertEquals("alice", u.user());
        Messages.ScramCredentialData c = u.credential();
        assertEquals(16, c.salt().size());
        assertTrue(c.iterations() >= 4096);
        ScramCredential expected = ScramCredential.of("s3cret", c.salt().toByteArray(), (int) c.iterations());
        assertArrayEquals(expected.storedKey(), c.storedKey().toByteArray());
        assertArrayEquals(expected.serverKey(), c.serverKey().toByteArray());
        // SCRAM-SHA-256's beside it, for Kafka clients (ADR 0157), with a salt of its own, as lotse-client sends both.
        Messages.ScramCredentialData c256 = u.credential256();
        assertNotNull(c256, "the SCRAM-SHA-256 credential is sent");
        assertEquals(16, c256.salt().size());
        assertTrue(!c256.salt().equals(c.salt()), "a salt of its own");
        ScramCredential expected256 =
                ScramCredential.ofSha256("s3cret", c256.salt().toByteArray(), (int) c256.iterations());
        assertEquals(32, c256.storedKey().size());
        assertArrayEquals(expected256.storedKey(), c256.storedKey().toByteArray());
        assertArrayEquals(expected256.serverKey(), c256.serverKey().toByteArray());
        client.setUserPassword("alice", "s3cret");
        Messages.ScramCredentialData again = b.requests(Request.AlterUser.class).get(1).credential();
        assertTrue(!again.salt().equals(c.salt()), "a new salt each time");
        client.deleteUser("alice");
        assertNull(b.requests(Request.AlterUser.class).get(2).credential());
    }

    @Test
    void aRetriableAnswerIsRetriedAndARefusalKeepsItsReason() {
        serve((n, r) -> calls.incrementAndGet() == 1
                ? new Response.Admin(ErrorCode.NOT_ENOUGH_REPLICAS, null, new LeaderHint(2, 1))
                : new Response.Admin(ErrorCode.INVALID_REQUEST, "no such role", null));
        ClientException.Broker e = assertThrows(ClientException.Broker.class, () -> client.createTenant("t"));
        assertEquals(ErrorCode.INVALID_REQUEST, e.code());
        assertEquals("no such role", e.brokerMessage());
        assertEquals(2, b.requests(Request.CreateTenant.class).size());
    }

    @Test
    void describeCertificatesReturnsTheInventoryAndTheNodesClock() {
        ByteString issuer = ByteString.copyOf(new byte[32]);
        Messages.CertificateEntry entry = new Messages.CertificateEntry(
                issuer, ByteString.copyOf(new byte[] {1, (byte) 0xab}), "alice", 10L, 20L, 11L, 12L,
                Messages.CertificateState.REVOKED, "lost", 13L);
        serve((n, r) -> r instanceof Request.DescribeCertificates
                ? new Response.DescribeCertificates(ErrorCode.NONE, null, 15L, List.of(entry))
                : ok());
        LotseClient.CertificateInventory inventory = client.describeCertificates();
        assertEquals(1, b.requests(Request.DescribeCertificates.class).size(), "node 1 pointed to the leader");
        assertEquals(15L, inventory.nowMs());
        assertEquals(List.of(entry), inventory.certificates());
    }

    @Test
    void describeCertificateRequestsReturnsTheRequestsAndTheNodesClock() {
        Messages.CertificateRequestEntry entry = new Messages.CertificateRequestEntry(
                ByteString.copyOf(new byte[32]), "alice", ByteString.copyOf(new byte[] {1, 2}), "root", 10L, 20L,
                Messages.CertificateRequestState.SIGNED, ByteString.copyOf(new byte[] {3}), 12L);
        serve((n, r) -> r instanceof Request.DescribeCertificateRequests
                ? new Response.DescribeCertificateRequests(ErrorCode.NONE, null, 15L, List.of(entry))
                : ok());
        LotseClient.CertificateRequests requests = client.describeCertificateRequests();
        assertEquals(1, b.requests(Request.DescribeCertificateRequests.class).size(), "node 1 pointed to the leader");
        assertEquals(15L, requests.nowMs());
        assertEquals(List.of(entry), requests.requests());
    }

    @Test
    void describeUpgradeFollowsTheHintAndKeepsVersionZeroZero() {
        Response.DescribeUpgrade state = new Response.DescribeUpgrade(
                ErrorCode.NONE, null, 0L, true, new Response.UpgradeTurn(2, 15L),
                List.of(new Response.UpgradeNode(1, "0.0.1", 0, 0), new Response.UpgradeNode(2, "", 0, 0)));
        serve((n, r) -> r instanceof Request.DescribeUpgrade ? state : ok());
        Response.DescribeUpgrade got = client.describeUpgrade();
        assertEquals(1, b.requests(Request.DescribeUpgrade.class).size(), "node 1 pointed to the leader");
        assertEquals(state, got);
        assertEquals(0L, got.clusterVersion(), "version 0.0 is a version, not none");
    }

    @Test
    void alterAndDescribeLimitsReachANode() {
        // ADR 0148: rates and connection limits are set on the metadata leader and read from a node.
        Messages.SubjectRef ops = new Messages.SubjectRef(true, "ops");
        Response.DescribeLimits state = new Response.DescribeLimits(
                ErrorCode.NONE,
                null,
                List.of(new Messages.RateEntry("shop", ops, 1_000L, null, true)),
                List.of(new Messages.ConnectionLimitEntry(null, 100)));
        serve((n, r) -> r instanceof Request.DescribeLimits ? state : ok());
        client.alterRate("shop", ops, 1_000L, null);
        client.alterConnectionLimit(null, 100L);
        assertEquals(state, client.describeLimits("shop"));
        assertEquals(List.of(new Request.AlterRate("shop", ops, 1_000L, null)), b.requests(Request.AlterRate.class));
        assertEquals(
                List.of(new Request.AlterConnectionLimit(null, 100L)), b.requests(Request.AlterConnectionLimit.class));
    }

    @Test
    void alterAndDescribeQuotasReachTheMetadataLeader() {
        // ADR 0147: limits are set and read on the leader, which counts the usage.
        Response.DescribeQuotas state = new Response.DescribeQuotas(
                ErrorCode.NONE, null, 5L, List.of(new Messages.QuotaEntry("shop", "", 10L, true, false, 3L)));
        serve((n, r) -> r instanceof Request.DescribeQuotas ? state : ok());
        client.alterQuota("shop", "orders.", 10L);
        client.alterQuota("shop", "orders.", null);
        assertEquals(state, client.describeQuotas("shop"));
        assertEquals(
                List.of(new Request.AlterQuota("shop", "orders.", 10L), new Request.AlterQuota("shop", "orders.", null)),
                b.requests(Request.AlterQuota.class));
        assertEquals(List.of(new Request.DescribeQuotas("shop")), b.requests(Request.DescribeQuotas.class));
    }

    private static ByteString hash(int b) {
        byte[] h = new byte[32];
        java.util.Arrays.fill(h, (byte) b);
        return ByteString.copyOf(h);
    }

    private static Messages.AuditRecord audit(long offset, int prev, int hash) {
        return new Messages.AuditRecord(offset, 1_764_590_400_000L + offset, 1, "change", "user:ada", "scram", null,
                "shop", "create_stream", "s" + offset, "", "{}", null, "", 1, offset + 100, hash(prev), hash(hash));
    }

    private static Response.DescribeAudit page(long next, Messages.AuditRecord... records) {
        return new Response.DescribeAudit(ErrorCode.NONE, null, List.of(records), next);
    }

    @Test
    void describeAuditFollowsTheHintToTheAuditLeaderAndSendsTheFilters() {
        // ADR 0149: audit reads go to the audit group's leader, which the client remembers.
        Response.DescribeAudit answer = page(5, audit(4, 1, 2));
        serve((n, r) -> answer);
        AuditQuery q = AuditQuery.all()
                .withFrom(4L)
                .withLimit(10)
                .withTenant("shop")
                .withPrincipal("user:ada")
                .withKind("change")
                .withTime(1L, 2L);
        assertEquals(answer, client.describeAudit(q));
        client.describeAudit(AuditQuery.all());
        assertEquals(
                List.of(
                        new Request.DescribeAudit(4L, 10, "shop", "user:ada", "change", 1L, 2L),
                        new Request.DescribeAudit(null, 0, null, null, null, null, null)),
                b.requests(Request.DescribeAudit.class));
        assertEquals(1, a.requests(Request.DescribeAudit.class).size(), "the leader is remembered: node 1 asked once");
    }

    @Test
    void describeAuditFailsAtOnceOnARefusal() {
        serve((n, r) -> new Response.DescribeAudit(ErrorCode.UNSUPPORTED_VERSION, null, List.of(), 0));
        ClientException.Broker e = assertThrows(ClientException.Broker.class, () -> client.describeAudit(AuditQuery.all()));
        assertEquals(ErrorCode.UNSUPPORTED_VERSION, e.code());
    }

    @Test
    void verifyAuditReadsEveryPageFromNextAndChecksTheChainAcrossThem() {
        serve((n, r) -> {
            Long from = ((Request.DescribeAudit) r).from();
            if (from == null) {
                return page(2, audit(0, 9, 1), audit(1, 1, 2));
            }
            return from == 2 ? page(3, audit(2, 2, 3)) : page(3);
        });
        AuditVerified v = client.verifyAudit(null);
        assertEquals(new AuditVerified(3, hash(9), null), v);
        assertTrue(v.holds());
        assertEquals(
                java.util.Arrays.asList(null, 2L, 3L),
                b.requests(Request.DescribeAudit.class).stream().map(Request.DescribeAudit::from).toList());
    }

    @Test
    void verifyAuditNamesTheFirstBreakAlsoAcrossPages() {
        serve((n, r) -> ((Request.DescribeAudit) r).from() == null
                ? page(2, audit(0, 9, 1), audit(1, 1, 2))
                : page(3, audit(2, 7, 3)));
        AuditVerified v = client.verifyAudit(null);
        assertEquals(new AuditVerified(2, hash(9), new AuditVerified.Break(2, hash(2), hash(7))), v);
        assertFalse(v.holds());
    }

    @Test
    void theClusterAuditorRoleIsWireValueSix() {
        assertEquals(6, Messages.Role.CLUSTER_AUDITOR);
    }

    @Test
    void upgradeCallsSetOneFieldEach() {
        serve((n, r) -> ok());
        client.holdUpgrade(true);
        client.holdUpgrade(false);
        client.releaseTurn(3);
        client.raiseClusterVersion(1, 2);
        assertEquals(
                List.of(
                        new Request.AlterUpgrade(true, null, null),
                        new Request.AlterUpgrade(false, null, null),
                        new Request.AlterUpgrade(null, 3L, null),
                        new Request.AlterUpgrade(null, null, 0x1_0002L)),
                b.requests(Request.AlterUpgrade.class));
        assertThrows(IllegalArgumentException.class, () -> client.raiseClusterVersion(0x1_0000, 0));
    }

    @Test
    void certificateRequestCallsCarryWhatTheyName() {
        serve((n, r) -> ok());
        client.requestCertificate("alice", new byte[] {1, 2});
        client.recordCertificate(new byte[] {9}, new byte[] {3}, new byte[32], new byte[] {7}, 5L, 6L);
        Request.RequestCertificate asked = b.requests(Request.RequestCertificate.class).get(0);
        assertEquals("alice", asked.principal());
        assertEquals(ByteString.copyOf(new byte[] {1, 2}), asked.csr());
        Request.RecordCertificate recorded = b.requests(Request.RecordCertificate.class).get(0);
        assertEquals(ByteString.copyOf(new byte[] {9}), recorded.id());
        assertEquals(ByteString.copyOf(new byte[] {3}), recorded.certificate());
        assertEquals(5L, recorded.notBeforeMs());
        assertEquals(6L, recorded.notAfterMs());
    }

    @Test
    void clusterCallsCarryWhatTheyName() {
        serve((n, r) -> ok());
        client.moveLeader("s", 0, 3L);
        client.moveLeader("s", 0, null);
        assertEquals(3, b.requests(Request.MoveLeader.class).get(0).nodeId());
        assertEquals(0, b.requests(Request.MoveLeader.class).get(1).nodeId(), "unpinned");
        assertEquals(STREAM_ID, b.requests(Request.MoveLeader.class).get(0).resourceId());
        client.reassignPartition("s", 1, List.of(2L, 4L, 5L));
        client.reassignPartition("s", 0, List.of());
        assertEquals(
                new Request.ReassignPartition(STREAM_ID, 1, List.of(2L, 4L, 5L)),
                b.requests(Request.ReassignPartition.class).get(0));
        assertEquals(List.of(), b.requests(Request.ReassignPartition.class).get(1).voters(), "released");
        client.revokeSessions("ops", true);
        assertEquals(Messages.SubjectKind.GROUP, b.requests(Request.RevokeSessions.class).get(0).subjectKind());
        client.revokeSessions("bob", false);
        assertEquals(Messages.SubjectKind.USER, b.requests(Request.RevokeSessions.class).get(1).subjectKind());
        client.revokeCertificate(new byte[32], new byte[] {1, (byte) 0xab}, 1_800_000_000_000L, "lost");
        Request.RevokeCertificate rc = b.requests(Request.RevokeCertificate.class).get(0);
        assertEquals(32, rc.issuer().size());
        assertEquals(2, rc.serial().size());
        assertEquals(1_800_000_000_000L, rc.notAfterMs());
        assertEquals("lost", rc.reason());
        client.createPartitions("s", 4);
        assertEquals(4, b.requests(Request.CreatePartitions.class).get(0).count());
        client.addNode(4, "n4:9100", "n4:9000");
        assertEquals("n4:9000", b.requests(Request.AddNode.class).get(0).client());
        client.removeNode(4);
        assertEquals(4, b.requests(Request.RemoveNode.class).get(0).nodeId());
        client.deleteTenant("t");
        assertEquals("t", b.requests(Request.DeleteTenant.class).get(0).name());
    }

    private static boolean contains(byte[] hay, byte[] needle) {
        outer:
        for (int i = 0; i + needle.length <= hay.length; i++) {
            for (int j = 0; j < needle.length; j++) {
                if (hay[i + j] != needle[j]) {
                    continue outer;
                }
            }
            return true;
        }
        return false;
    }

    /**
     * What {@code createToken} sends is the hash of the secret and nothing else of it: the cluster never sees the
     * secret, and the text the caller gets carries the id the cluster chose (ADR 0133).
     */
    @Test
    void createTokenSendsOnlyTheHash() {
        serve((n, r) -> new Response.CreateToken(ErrorCode.NONE, null, 0x2a, 5_000, null));
        CreatedToken created = client.createToken("laptop", null, TokenLifetime.MONTH);
        assertEquals(0x2a, created.id());
        assertEquals(5_000, created.expiresAtMs());
        AccessToken token = AccessToken.parse(created.text()).orElseThrow();
        assertEquals(0x2a, token.id(), "the id is the cluster's");

        List<Request.CreateToken> sent = b.requests(Request.CreateToken.class);
        assertEquals(1, sent.size(), "the leader, after node 1 pointed to it");
        assertEquals(1, a.requests(Request.CreateToken.class).size(), "node 1 got the same request first");
        for (Request.CreateToken req : List.of(a.requests(Request.CreateToken.class).get(0), sent.get(0))) {
            assertEquals("laptop", req.name());
            assertEquals("", req.owner(), "no owner: the caller");
            assertEquals(TokenLifetime.MONTH.code(), req.lifetime());
            assertEquals(32, req.secretHash().size());
            assertArrayEquals(token.hash(), req.secretHash().toByteArray(), "the hash of the secret");
            byte[] frame = dev.lotse.proto.Frames.encodeRequest(1, req);
            assertFalse(contains(frame, token.secret()), "the secret is in the frame");
            assertFalse(contains(frame, created.text().getBytes(StandardCharsets.UTF_8)), "the text is in the frame");
        }
        assertFalse(created.toString().contains(created.text()), created.toString());

        client.createToken("ci", "bob", TokenLifetime.YEAR);
        Request.CreateToken forBob = b.requests(Request.CreateToken.class).get(1);
        assertEquals("bob", forBob.owner());
        assertEquals(5, forBob.lifetime());
        assertFalse(java.util.Arrays.equals(token.hash(), forBob.secretHash().toByteArray()), "a new secret each");
    }

    @Test
    void aRefusedTokenSaysWhy() {
        String why = "tokens need cluster version 0.1; raise it with `lotse upgrade finalize`";
        serve((n, r) -> new Response.CreateToken(ErrorCode.UNSUPPORTED_VERSION, why, 0, 0, null));
        ClientException.Broker e = assertThrows(
                ClientException.Broker.class, () -> client.createToken("early", null, TokenLifetime.WEEK));
        assertEquals(ErrorCode.UNSUPPORTED_VERSION, e.code());
        assertTrue(e.getMessage().contains(why), e.getMessage());
    }

    @Test
    void tokensAreListedAndRevokedOnTheMetadataLeader() {
        List<Messages.TokenEntry> tokens = List.of(new Messages.TokenEntry(41, "ci", "alice", 1, 2, "admin"));
        serve((n, r) -> r instanceof Request.DescribeTokens
                ? new Response.DescribeTokens(ErrorCode.NONE, null, tokens)
                : ok());
        assertEquals(tokens, client.describeTokens("alice"));
        assertEquals("alice", b.requests(Request.DescribeTokens.class).get(0).owner());
        assertEquals(tokens, client.describeTokens(null));
        assertNull(b.requests(Request.DescribeTokens.class).get(1).owner());
        client.revokeToken(41);
        assertEquals(41, b.requests(Request.RevokeToken.class).get(0).id());
    }

    @Test
    void groupConfigsAreChangedAndReadInTheClientsTenantAndARefusalKeepsItsReason() {
        Messages.GroupConfigsResult pipe = new Messages.GroupConfigsResult("pipe", ErrorCode.NONE, List.of(
                new Messages.GroupConfigEntry("share.delivery.count.limit", "7", Messages.GroupConfigSource.GROUP)));
        Messages.GroupConfigsResult nowhere =
                new Messages.GroupConfigsResult("", ErrorCode.INVALID_REQUEST, List.of());
        serve((n, r) -> {
            if (r instanceof Request.AlterGroupConfigs g) {
                return g.group().equals("bad")
                        ? new Response.Admin(ErrorCode.INVALID_REQUEST, "Unknown group config name: x", null)
                        : ok();
            }
            return ((Request.DescribeGroupConfigs) r).groups().contains("secret")
                    ? new Response.DescribeGroupConfigs(ErrorCode.UNAUTHORIZED, "not yours", null, List.of())
                    : new Response.DescribeGroupConfigs(ErrorCode.NONE, null, null, List.of(pipe, nowhere));
        });
        client.close();
        client = new LotseClient(Fx.config(a).tenant("shop").build());
        client.alterGroupConfigs(
                "pipe",
                Map.of("share.session.timeout.ms", "45000", "share.delivery.count.limit", "7"),
                List.of("share.record.lock.duration.ms"),
                false);
        client.alterGroupConfigs("pipe", Map.of("share.auto.offset.reset", "earliest"), List.of(), true);
        assertEquals(
                List.of(
                        new Request.AlterGroupConfigs(
                                "pipe",
                                List.of(new Messages.Config("share.delivery.count.limit", "7"),
                                        new Messages.Config("share.session.timeout.ms", "45000")),
                                List.of("share.record.lock.duration.ms"), false, "shop"),
                        new Request.AlterGroupConfigs(
                                "pipe", List.of(new Messages.Config("share.auto.offset.reset", "earliest")),
                                List.of(), true, "shop")),
                b.requests(Request.AlterGroupConfigs.class));
        // A group's own refusal is its entry's, not the call's.
        assertEquals(List.of(pipe, nowhere), client.describeGroupConfigs(List.of("pipe", "")));
        assertEquals(
                List.of(new Request.DescribeGroupConfigs(List.of("pipe", ""), "shop")),
                b.requests(Request.DescribeGroupConfigs.class));

        ClientException.Broker e = assertThrows(
                ClientException.Broker.class,
                () -> client.alterGroupConfigs("bad", Map.of("x", "1"), List.of(), false));
        assertEquals(ErrorCode.INVALID_REQUEST, e.code());
        assertTrue(e.getMessage().contains("Unknown group config name: x"), e.getMessage());
        e = assertThrows(ClientException.Broker.class, () -> client.describeGroupConfigs(List.of("secret")));
        assertEquals(ErrorCode.UNAUTHORIZED, e.code());
        assertTrue(e.getMessage().contains("not yours"), e.getMessage());
    }

    @Test
    void everyNodeIsAskedForItsMetricsAndOneThatIsDownIsReported() {
        Response.DescribeMetrics m = new Response.DescribeMetrics(
                ErrorCode.NONE, 1, "0.0.1", 10, 1, 2, 0, 0, 0, 0, 0, List.of(),
                new Messages.HostMetrics(null, null, null, null, null), List.of(), List.of(), List.of(), null,
                List.of(), 0);
        a.on((n, r) -> r instanceof Request.Metadata ? metadata() : m);
        client = new LotseClient(Fx.config(a).build());
        client.metadata();
        b.close();
        List<NodeMetrics> got = client.nodeMetrics();
        assertEquals(2, got.size());
        assertEquals(1, got.get(0).nodeId());
        assertEquals(m, got.get(0).metrics());
        assertNull(got.get(1).metrics());
        assertTrue(got.get(1).error() instanceof ClientException.NoAnswer);
    }

    @Test
    void everyNodeIsAskedForItsSessionsAndOneThatIsDownIsReported() {
        Response.DescribeSessions sessions = new Response.DescribeSessions(
                ErrorCode.NONE,
                1,
                1_750_000_000_000L,
                List.of(new Messages.SessionEntry(
                        Messages.SessionPrincipal.USER,
                        "alice",
                        List.of("ops"),
                        Messages.SessionMechanism.OAUTHBEARER,
                        "10.0.0.7:5000",
                        1,
                        2,
                        3)));
        a.on((n, r) -> r instanceof Request.Metadata ? metadata() : sessions);
        client = new LotseClient(Fx.config(a).build());
        client.metadata();
        b.close();
        List<NodeSessions> got = client.nodeSessions();
        assertEquals(2, got.size());
        assertEquals(sessions, got.get(0).sessions());
        assertTrue(a.requests(Request.DescribeSessions.class).size() == 1);
        assertNull(got.get(1).sessions());
        assertTrue(got.get(1).error() instanceof ClientException.NoAnswer);
    }

    /**
     * A leader this client has no address for is looked up with every broker, not only the first that answers: here
     * that one lags and lists neither the leader nor the node that names it (seed 4638 of the membership simulation).
     */
    @Test
    void aLeaderOnlySomeBrokersKnowIsFound() throws IOException {
        try (FakeNode c = new FakeNode(3)) {
            a.on((n, r) -> r instanceof Request.Metadata
                    ? Fx.metadata(List.of(a))
                    : new Response.DescribeNodes(ErrorCode.NOT_LEADER, null, List.of()));
            b.on((n, r) -> r instanceof Request.Metadata
                    ? Fx.metadata(List.of(a, b, c))
                    : new Response.DescribeNodes(ErrorCode.NOT_LEADER, new LeaderHint(3, 1), List.of()));
            c.on((n, r) -> r instanceof Request.Metadata
                    ? Fx.metadata(List.of(a, b, c))
                    : new Response.DescribeNodes(
                            ErrorCode.NONE, null, List.of(new Messages.NodeEntry(3, "c:7000", "c:9000", 0, 0, 0))));
            client = new LotseClient(Fx.config(a, b).retryFor(Duration.ofSeconds(2)).build());
            assertEquals(List.of(3L), client.describeNodes().stream().map(Messages.NodeEntry::nodeId).toList());
        }
    }
}
