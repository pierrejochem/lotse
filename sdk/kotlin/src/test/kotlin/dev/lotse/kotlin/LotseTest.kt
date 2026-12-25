package dev.lotse.kotlin

import dev.lotse.auth.AccessToken
import dev.lotse.auth.TokenLifetime
import dev.lotse.client.AuditQuery
import dev.lotse.client.AuditVerified
import dev.lotse.client.ClientException
import dev.lotse.client.OffsetDeletion
import dev.lotse.client.StreamPartition
import dev.lotse.proto.ErrorCode
import dev.lotse.proto.Messages
import dev.lotse.proto.Request
import dev.lotse.proto.Response
import dev.lotse.record.Batch
import dev.lotse.record.BatchBuilder
import dev.lotse.record.ByteString
import java.time.Duration
import java.util.concurrent.atomic.AtomicInteger
import java.util.concurrent.atomic.AtomicLong
import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.delay
import kotlinx.coroutines.flow.take
import kotlinx.coroutines.flow.toList
import kotlinx.coroutines.launch
import kotlinx.coroutines.runBlocking
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertFalse
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.Test

/** What the Kotlin layer adds to the Java core: suspending without blocking, transactions in a block, flows. */
class LotseTest {
    private val offsets = AtomicLong()

    /** A broker that serves stream `s` and transactions; [produce] answers produces. */
    private fun broker(produce: (Request.Produce) -> Response? = { FakeBroker.produced(offsets.getAndIncrement()) }): FakeBroker {
        lateinit var b: FakeBroker
        b = FakeBroker { r ->
            when (r) {
                is Request.Metadata -> FakeBroker.metadata(b.port)
                is Request.FindCoordinator -> Response.FindCoordinator(ErrorCode.NONE, 1, "127.0.0.1", b.port, null)
                is Request.InitProducer -> Response.InitProducer(ErrorCode.NONE, 100, 1, null)
                is Request.AddPartitionsToTxn -> FakeBroker.added(r)
                is Request.Produce -> produce(r)
                is Request.EndTxn -> Response.EndTxn(ErrorCode.NONE, r.producerId(), r.producerEpoch() + 1)
                else -> throw AssertionError("unexpected $r")
            }
        }
        return b
    }

    private fun client(b: FakeBroker): Lotse = lotse(b.hostPort) {
        plaintextOnLoopback()
        transactionalId("t")
        retryFor(Duration.ofMillis(500))
        requestTimeout(Duration.ofSeconds(5))
        backoff(Duration.ofMillis(5))
    }

    private fun ends(b: FakeBroker): List<Boolean> = b.requests<Request.EndTxn>().map { it.commit() }

    @Test
    fun aSuspendedCallLeavesTheCallersThreadFree() = runBlocking {
        // The produce is answered after 300 ms; runBlocking has one thread, which must keep running other coroutines.
        broker { Thread.sleep(300); FakeBroker.produced(0) }.use { b ->
            client(b).use { lotse ->
                lotse.metadata()
                val ticks = AtomicInteger()
                val ticker = launch {
                    while (true) {
                        delay(10)
                        ticks.incrementAndGet()
                    }
                }
                lotse.produce("s", 0, message("a"))
                ticker.cancel()
                assertTrue(ticks.get() >= 10, "the caller's thread ran other work meanwhile: ${ticks.get()} ticks")
            }
        }
    }

    @Test
    fun aTransactionBlockCommitsAndReturnsItsResult() = runBlocking {
        broker().use { b ->
            client(b).use { lotse ->
                val offset = lotse.transaction {
                    produce("s", 0, message("a"))
                    produce("s", 0, message("b")).baseOffset()
                }
                assertEquals(1L, offset)
                assertEquals(listOf(true), ends(b))
                assertTrue(b.requests<Request.Produce>().all { it.txnId() == "t" })
            }
        }
    }

    @Test
    fun aTransactionBlockThatThrowsAborts() = runBlocking {
        broker().use { b ->
            client(b).use { lotse ->
                val e = runCatching {
                    lotse.transaction {
                        produce("s", 0, message("a"))
                        throw IllegalStateException("the work failed")
                    }
                }.exceptionOrNull()
                assertEquals("the work failed", e?.message)
                assertEquals(listOf(false), ends(b))
                // The client is free for the next one.
                lotse.transaction { produce("s", 0, message("b")) }
                assertEquals(listOf(false, true), ends(b))
            }
        }
    }

    @Test
    fun aCommitRefusedAsMustAbortIsAborted() = runBlocking {
        broker { FakeBroker.produced(0, ErrorCode.INVALID_REQUEST) }.use { b ->
            client(b).use { lotse ->
                val e = runCatching {
                    lotse.transaction {
                        // The block swallows the error; the commit then refuses.
                        runCatching { produce("s", 0, message("a")) }
                    }
                }.exceptionOrNull()
                assertTrue(e is ClientException.MustAbort, "got $e")
                assertEquals(listOf(false), ends(b))
            }
        }
    }

    @Test
    fun aCancelledTransactionIsAborted() = runBlocking {
        broker().use { b ->
            client(b).use { lotse ->
                val inside = CompletableDeferred<Unit>()
                val job = launch {
                    lotse.transaction {
                        produce("s", 0, message("a"))
                        inside.complete(Unit)
                        delay(60_000)
                    }
                }
                inside.await()
                job.cancel()
                job.join()
                assertEquals(listOf(false), ends(b))
                lotse.transaction { produce("s", 0, message("b")) }
                assertEquals(listOf(false, true), ends(b))
            }
        }
    }

    @Test
    fun recordsFollowThePartitionFromFetchToFetch() = runBlocking {
        // Each fetch returns two records from the offset asked for.
        lateinit var b: FakeBroker
        b = FakeBroker { r ->
            when (r) {
                is Request.Metadata -> FakeBroker.metadata(b.port)
                is Request.Fetch -> {
                    val from = r.resources()[0].partitions()[0].fetchOffset()
                    val bytes = BatchBuilder().push(1, null, "r$from".toByteArray()).push(1, null, "r${from + 1}".toByteArray())
                        .finish().toByteArray()
                    Batch.stamp(bytes, from, 1)
                    Response.Fetch(
                        0,
                        listOf(
                            Messages.FetchResourceResponse(
                                FakeBroker.STREAM_ID,
                                listOf(
                                    Messages.FetchPartitionResponse(
                                        0, ErrorCode.NONE, 100, 100, 0, listOf(), ByteString.view(bytes, 0, bytes.size), null,
                                    ),
                                ),
                            ),
                        ),
                    )
                }
                else -> throw AssertionError("unexpected $r")
            }
        }
        b.use {
            client(b).use { lotse ->
                val values = lotse.records("s", 0, from = 5).take(5).toList().map { it.value().toUtf8() }
                assertEquals(listOf("r5", "r6", "r7", "r8", "r9"), values)
                assertEquals(listOf(5L, 7L, 9L), b.requests<Request.Fetch>().map { it.resources()[0].partitions()[0].fetchOffset() })
            }
        }
    }

    @Test
    fun buildersGiveTheJavaConfigurations() {
        val g = groupConfig {
            autoCommit(false)
            sessionTimeout(Duration.ofSeconds(10))
        }
        assertFalse(g.autoCommit())
        assertEquals(Duration.ofSeconds(10), g.sessionTimeout())
        val q = queueOptions {
            replication(1)
            deadLetterQueue("dead")
        }
        assertEquals(1, q.replication())
        assertEquals("dead", q.deadLetterQueue())
        val m = message("v", key = "k", headers = mapOf("x-lotse-priority" to "2"))
        assertEquals("k", m.key().toUtf8())
        assertEquals("2", m.headers()[0].value().toUtf8())
    }

    @Test
    fun aTokenIsCreatedListedAndRevokedFromACoroutine() = runBlocking {
        val tokens = listOf(Messages.TokenEntry(42, "ci", "alice", 1, 2, "alice"))
        FakeBroker { r ->
            when (r) {
                is Request.CreateToken -> Response.CreateToken(ErrorCode.NONE, null, 42, 9_000, null)
                is Request.DescribeTokens -> Response.DescribeTokens(ErrorCode.NONE, null, tokens)
                is Request.RevokeToken -> Response.Admin(ErrorCode.NONE, null, null)
                else -> throw AssertionError("unexpected $r")
            }
        }.use { b ->
            client(b).use { lotse ->
                val created = lotse.createToken("ci", null, TokenLifetime.QUARTER)
                assertEquals(42L, created.id())
                assertEquals(9_000L, created.expiresAtMs())
                val token = AccessToken.parse(created.text()).orElseThrow()
                assertEquals(42L, token.id())
                val sent = b.requests<Request.CreateToken>().single()
                assertEquals(3, sent.lifetime())
                assertEquals("", sent.owner())
                assertTrue(token.hash().contentEquals(sent.secretHash().toByteArray()), "only the hash is sent")
                assertEquals(tokens, lotse.describeTokens())
                lotse.revokeToken(42)
                assertEquals(42L, b.requests<Request.RevokeToken>().single().id())
            }
        }
    }

    @Test
    fun storageLimitsAreSetAndReadFromACoroutine() = runBlocking {
        val state = Response.DescribeQuotas(
            ErrorCode.NONE, null, 5L, listOf(Messages.QuotaEntry("shop", "", 10L, true, false, 3L)),
        )
        FakeBroker { r ->
            when (r) {
                is Request.AlterQuota -> Response.Admin(ErrorCode.NONE, null, null)
                is Request.DescribeQuotas -> state
                else -> throw AssertionError("unexpected $r")
            }
        }.use { b ->
            client(b).use { lotse ->
                lotse.alterQuota("shop", bytes = 10L)
                lotse.alterQuota("shop", "orders.", null)
                assertEquals(state, lotse.describeQuotas("shop"))
                assertEquals(
                    listOf(Request.AlterQuota("shop", "", 10L), Request.AlterQuota("shop", "orders.", null)),
                    b.requests<Request.AlterQuota>(),
                )
            }
        }
    }

    @Test
    fun limitsAreSetAndReadFromACoroutine() = runBlocking {
        val ops = Messages.SubjectRef(true, "ops")
        val state = Response.DescribeLimits(
            ErrorCode.NONE, null,
            listOf(Messages.RateEntry("shop", ops, 1_000L, null, true)),
            listOf(Messages.ConnectionLimitEntry(null, 100L)),
        )
        FakeBroker { r ->
            when (r) {
                is Request.AlterRate, is Request.AlterConnectionLimit -> Response.Admin(ErrorCode.NONE, null, null)
                is Request.DescribeLimits -> state
                else -> throw AssertionError("unexpected $r")
            }
        }.use { b ->
            client(b).use { lotse ->
                lotse.alterRate("shop", ops, inBps = 1_000L, outBps = null)
                lotse.alterConnectionLimit(max = 100L)
                assertEquals(state, lotse.describeLimits("shop"))
                assertEquals(listOf(Request.AlterRate("shop", ops, 1_000L, null)), b.requests<Request.AlterRate>())
                assertEquals(listOf(Request.AlterConnectionLimit(null, 100L)), b.requests<Request.AlterConnectionLimit>())
                assertEquals(0L, lotse.throttledMsTotal)
            }
        }
    }

    @Test
    fun theAuditLogIsReadAndVerifiedFromACoroutine() = runBlocking {
        fun hash(b: Int) = ByteString.copyOf(ByteArray(32) { b.toByte() })
        val record = Messages.AuditRecord(
            0L, 1L, 1L, "change", "user:ada", "scram", null, "shop", "create_stream", "orders", "", "{}",
            null, "", 1L, 100L, hash(9), hash(1),
        )
        val page = Response.DescribeAudit(ErrorCode.NONE, null, listOf(record), 1L)
        val end = Response.DescribeAudit(ErrorCode.NONE, null, listOf(), 1L)
        FakeBroker { r ->
            when (r) {
                is Request.DescribeAudit -> if (r.from() == null) page else end
                else -> throw AssertionError("unexpected $r")
            }
        }.use { b ->
            client(b).use { lotse ->
                assertEquals(page, lotse.describeAudit(AuditQuery.all().withTenant("shop")))
                assertEquals(AuditVerified(1L, hash(9), null), lotse.verifyAudit())
                assertEquals(
                    Request.DescribeAudit(null, 0L, "shop", null, null, null, null),
                    b.requests<Request.DescribeAudit>().first(),
                )
            }
        }
    }

    @Test
    fun groupsAndTheirOffsetsAreDeletedFromACoroutine() = runBlocking {
        lateinit var b: FakeBroker
        b = FakeBroker { r ->
            when (r) {
                is Request.Metadata -> FakeBroker.metadata(b.port)
                is Request.FindCoordinator -> Response.FindCoordinator(ErrorCode.NONE, 1, "127.0.0.1", b.port, null)
                is Request.DeleteGroups -> Response.DeleteGroups(
                    listOf(
                        Messages.DeleteGroupResult("busy", ErrorCode.GROUP_NOT_EMPTY),
                        Messages.DeleteGroupResult("gone", ErrorCode.NONE),
                    ),
                )
                is Request.DeleteOffsets -> Response.DeleteOffsets(
                    ErrorCode.NONE,
                    listOf(
                        Messages.TxnResourceResult(
                            FakeBroker.STREAM_ID,
                            listOf(Messages.TxnPartitionResult(0, ErrorCode.GROUP_SUBSCRIBED_TO_TOPIC)),
                        ),
                    ),
                )
                else -> throw AssertionError("unexpected $r")
            }
        }
        b.use {
            client(b).use { lotse ->
                assertEquals(
                    listOf(
                        Messages.DeleteGroupResult("busy", ErrorCode.GROUP_NOT_EMPTY),
                        Messages.DeleteGroupResult("gone", ErrorCode.NONE),
                    ),
                    lotse.deleteGroups(listOf("busy", "gone")),
                )
                assertEquals(
                    listOf(OffsetDeletion("s", 0, ErrorCode.GROUP_SUBSCRIBED_TO_TOPIC)),
                    lotse.deleteOffsets("g", listOf(StreamPartition("s", 0))),
                )
                assertEquals(
                    listOf(Request.DeleteOffsets("g", listOf(Messages.TxnResource(FakeBroker.STREAM_ID, listOf(0L))), "default")),
                    b.requests<Request.DeleteOffsets>(),
                )
            }
        }
    }

    @Test
    fun groupConfigsAreChangedAndReadFromACoroutine() = runBlocking {
        val pipe = Messages.GroupConfigsResult(
            "pipe",
            ErrorCode.NONE,
            listOf(Messages.GroupConfigEntry("share.delivery.count.limit", "7", Messages.GroupConfigSource.GROUP)),
        )
        lateinit var b: FakeBroker
        b = FakeBroker { r ->
            when (r) {
                is Request.Metadata -> FakeBroker.metadata(b.port)
                is Request.AlterGroupConfigs -> Response.Admin(ErrorCode.NONE, null, null)
                is Request.DescribeGroupConfigs ->
                    Response.DescribeGroupConfigs(ErrorCode.NONE, null, null, listOf(pipe))
                else -> throw AssertionError("unexpected $r")
            }
        }
        b.use {
            client(b).use { lotse ->
                lotse.alterGroupConfigs("pipe", mapOf("share.delivery.count.limit" to "7"))
                lotse.alterGroupConfigs("pipe", emptyMap(), listOf("share.delivery.count.limit"), validateOnly = true)
                assertEquals(
                    listOf(
                        Request.AlterGroupConfigs(
                            "pipe", listOf(Messages.Config("share.delivery.count.limit", "7")), emptyList(), false, "default",
                        ),
                        Request.AlterGroupConfigs(
                            "pipe", emptyList(), listOf("share.delivery.count.limit"), true, "default",
                        ),
                    ),
                    b.requests<Request.AlterGroupConfigs>(),
                )
                assertEquals(listOf(pipe), lotse.describeGroupConfigs(listOf("pipe")))
            }
        }
    }
}
