package io.rhizome.orchestrator.metastore

import com.google.protobuf.ByteString
import io.rhizome.proto.v1.Command
import io.rhizome.proto.v1.KvEntry
import io.rhizome.proto.v1.ProposeResponse
import io.rhizome.proto.v1.WatchEvent
import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.ExperimentalCoroutinesApi
import kotlinx.coroutines.flow.Flow
import kotlinx.coroutines.flow.emptyFlow
import kotlinx.coroutines.launch
import kotlinx.coroutines.test.TestScope
import kotlinx.coroutines.test.advanceTimeBy
import kotlinx.coroutines.test.advanceUntilIdle
import kotlinx.coroutines.test.runCurrent
import kotlinx.coroutines.test.runTest
import java.util.concurrent.atomic.AtomicInteger
import java.util.concurrent.atomic.AtomicLong
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFalse
import kotlin.test.assertNotNull
import kotlin.test.assertNull
import kotlin.test.assertTrue

@OptIn(ExperimentalCoroutinesApi::class)
class LeaderElectorTest {

    @Test
    fun `parseCmdResult decodes Ok primitive`() {
        val bytes = "\"Ok\"".toByteArray()
        val parsed = parseCmdResult(bytes)
        assertTrue(parsed is ParsedCmdResult.Ok)
    }

    @Test
    fun `parseCmdResult decodes LeaderAcquired`() {
        // Exact shape produced by Rust serde for CmdResult::LeaderAcquired.
        val json = """{"LeaderAcquired":{"lease":{"holder_id":7,"expire_ms":12345}}}"""
        val parsed = parseCmdResult(json.toByteArray())
        assertTrue(parsed is ParsedCmdResult.LeaderAcquired)
        assertEquals(7L, parsed.lease.holderId)
        assertEquals(12345L, parsed.lease.expireMs)
    }

    @Test
    fun `parseCmdResult decodes Rejected with struct variant`() {
        val json =
            """{"Rejected":{"LeaseHeldByOther":{"current_holder":7,"caller":1}}}"""
        val parsed = parseCmdResult(json.toByteArray())
        assertTrue(parsed is ParsedCmdResult.Rejected)
        assertTrue(parsed.error.contains("LeaseHeldByOther"))
    }

    @Test
    fun `parseCmdResult decodes Rejected with unit variant`() {
        val json = """{"Rejected":"LeaseNotFound"}"""
        val parsed = parseCmdResult(json.toByteArray())
        assertTrue(parsed is ParsedCmdResult.Rejected)
        assertTrue(parsed.error.contains("LeaseNotFound"))
    }

    @Test
    fun `tryAcquireLeadership returns handle on LeaderAcquired`() = runTest {
        val now = AtomicLong(1000)
        val client = FakeMetastoreClient { _ ->
            leaderAcquiredResponse(holderId = 42, expireMs = now.get() + TTL)
        }
        val elector = elector(client, holderId = 42, now = now::get, scope = this)

        val handle = elector.tryAcquireLeadership()
        assertNotNull(handle)
        assertEquals(42L, handle.holderId)
        assertEquals(1000L + TTL, handle.leaseExpireMs)
        assertTrue(elector.isLeader())
    }

    @Test
    fun `tryAcquireLeadership returns null on Rejected`() = runTest {
        val now = AtomicLong(1000)
        val client = FakeMetastoreClient { _ ->
            rejectedResponse("""{"LeaseHeldByOther":{"current_holder":9,"caller":42}}""")
        }
        val elector = elector(client, holderId = 42, now = now::get, scope = this)

        val handle = elector.tryAcquireLeadership()
        assertNull(handle)
        assertFalse(elector.isLeader())
    }

    @Test
    fun `tryAcquireLeadership returns null on propose exception`() = runTest {
        val client = FakeMetastoreClient { _ -> throw FakeBoom() }
        val elector = elector(client, holderId = 1, scope = this)

        val handle = elector.tryAcquireLeadership()
        assertNull(handle)
        assertFalse(elector.isLeader())
    }

    @Test
    fun `isLeader false once clock passes lease expiry`() = runTest {
        val now = AtomicLong(1000)
        val client = FakeMetastoreClient { _ ->
            leaderAcquiredResponse(holderId = 1, expireMs = now.get() + TTL)
        }
        val elector = elector(client, holderId = 1, now = now::get, scope = this)

        elector.tryAcquireLeadership()
        assertTrue(elector.isLeader())

        now.set(1000L + TTL + 1)
        assertFalse(elector.isLeader(), "clock advanced past expire_ms -> not leader")
    }

    @Test
    fun `renewLoop periodically extends lease`() = runTest {
        val now = AtomicLong(1000)
        val counter = AtomicInteger(0)
        val client = FakeMetastoreClient { _ ->
            counter.incrementAndGet()
            leaderAcquiredResponse(holderId = 1, expireMs = now.get() + TTL)
        }
        val elector = elector(
            client,
            holderId = 1,
            now = now::get,
            renewInterval = RENEW_MS,
            scope = this,
        )

        val handle = assertNotNull(elector.tryAcquireLeadership())
        val renew = elector.renewLoop(handle)

        // Three renew ticks.
        advanceTimeBy(RENEW_MS * 3 + 1)
        runCurrent()

        assertTrue(counter.get() >= 4, "1 acquire + >=3 renews, got ${counter.get()}")
        assertTrue(elector.isLeader())
        renew.cancel()
    }

    @Test
    fun `renewLoop exits and clears state on Rejected`() = runTest {
        val now = AtomicLong(1000)
        val stage = AtomicInteger(0)
        val client = FakeMetastoreClient { _ ->
            if (stage.getAndIncrement() == 0) {
                leaderAcquiredResponse(holderId = 1, expireMs = now.get() + TTL)
            } else {
                rejectedResponse("\"LeaseNotFound\"")
            }
        }
        val elector = elector(
            client,
            holderId = 1,
            now = now::get,
            renewInterval = RENEW_MS,
            scope = this,
        )

        val handle = assertNotNull(elector.tryAcquireLeadership())
        val renew = elector.renewLoop(handle)

        advanceTimeBy(RENEW_MS + 1)
        runCurrent()

        assertTrue(renew.isCompleted, "renew loop exits after rejection")
        assertFalse(elector.isLeader(), "local state cleared after rejection")
    }

    @Test
    fun `release clears local state and emits ReleaseLeader`() = runTest {
        val now = AtomicLong(1000)
        val commandsSeen = mutableListOf<Command>()
        val client = FakeMetastoreClient { cmd ->
            commandsSeen.add(cmd)
            if (cmd.hasAcquireLeader()) {
                leaderAcquiredResponse(holderId = 1, expireMs = now.get() + TTL)
            } else {
                okResponse()
            }
        }
        val elector = elector(client, holderId = 1, now = now::get, scope = this)

        elector.tryAcquireLeadership()
        assertTrue(elector.isLeader())

        elector.release()
        assertFalse(elector.isLeader())
        assertEquals(1, commandsSeen.count { it.hasReleaseLeader() })
        assertEquals(1L, commandsSeen.last().releaseLeader.holderId)
    }

    @Test
    fun `release is no-op when never acquired`() = runTest {
        val commandsSeen = mutableListOf<Command>()
        val client = FakeMetastoreClient { cmd ->
            commandsSeen.add(cmd)
            okResponse()
        }
        val elector = elector(client, holderId = 1, scope = this)

        elector.release()
        assertEquals(0, commandsSeen.size, "no release emitted without a prior acquire")
    }

    @Test
    fun `whenLeader runs block and releases after completion`() = runTest {
        val now = AtomicLong(1000)
        val commandsSeen = mutableListOf<Command>()
        val client = FakeMetastoreClient { cmd ->
            commandsSeen.add(cmd)
            when {
                cmd.hasAcquireLeader() ->
                    leaderAcquiredResponse(holderId = 1, expireMs = now.get() + TTL)
                cmd.hasRenewLeader() ->
                    leaderAcquiredResponse(holderId = 1, expireMs = now.get() + TTL)
                else -> okResponse()
            }
        }
        val elector = elector(
            client,
            holderId = 1,
            now = now::get,
            renewInterval = RENEW_MS,
            scope = this,
        )

        val ran = CompletableDeferred<Unit>()
        val job = launch {
            elector.whenLeader {
                ran.complete(Unit)
            }
        }
        advanceUntilIdle()

        assertTrue(ran.isCompleted, "block ran")
        assertTrue(job.isCompleted, "whenLeader returned")
        assertEquals(1, commandsSeen.count { it.hasAcquireLeader() })
        assertEquals(1, commandsSeen.count { it.hasReleaseLeader() })
    }

    @Test
    fun `whenLeader no-op when acquire rejected`() = runTest {
        val client = FakeMetastoreClient { _ ->
            rejectedResponse("\"LeaseNotFound\"")
        }
        val elector = elector(client, holderId = 1, scope = this)

        var ran = false
        elector.whenLeader { ran = true }
        assertFalse(ran)
        assertFalse(elector.isLeader())
    }

    companion object {
        private const val TTL = 3000L
        private const val RENEW_MS = 1000L

        private fun leaderAcquiredResponse(holderId: Long, expireMs: Long): ProposeResponse {
            // Byte-exact Rust serde format for CmdResult::LeaderAcquired.
            val json = """{"LeaderAcquired":{"lease":{"holder_id":$holderId,"expire_ms":$expireMs}}}"""
            return ProposeResponse.newBuilder()
                .setAppliedIndex(1)
                .setResult(ByteString.copyFromUtf8(json))
                .build()
        }

        private fun rejectedResponse(inner: String): ProposeResponse {
            val json = """{"Rejected":$inner}"""
            return ProposeResponse.newBuilder()
                .setAppliedIndex(1)
                .setResult(ByteString.copyFromUtf8(json))
                .build()
        }

        private fun okResponse(): ProposeResponse =
            ProposeResponse.newBuilder()
                .setAppliedIndex(1)
                .setResult(ByteString.copyFromUtf8("\"Ok\""))
                .build()

        private fun elector(
            client: MetastoreClient,
            holderId: Long,
            now: () -> Long = { System.currentTimeMillis() },
            ttl: Long = TTL,
            renewInterval: Long = RENEW_MS,
            scope: TestScope,
        ): MetastoreLeaderElector = MetastoreLeaderElector(
            client = client,
            holderId = holderId,
            scope = scope,
            leaseTtlMs = ttl,
            renewIntervalMs = renewInterval,
            clock = now,
        )
    }
}

private class FakeMetastoreClient(
    private val onPropose: suspend (Command) -> ProposeResponse,
) : MetastoreClient {
    override suspend fun propose(cmd: Command): ProposeResponse = onPropose(cmd)

    override suspend fun read(key: String, linearizable: Boolean): ByteString? = null

    override suspend fun readPrefix(prefix: String, linearizable: Boolean): List<KvEntry> =
        emptyList()

    override fun watch(prefix: String, sinceIndex: Long): Flow<WatchEvent> = emptyFlow()

    override fun close() = Unit
}

private class FakeBoom : RuntimeException("boom")
