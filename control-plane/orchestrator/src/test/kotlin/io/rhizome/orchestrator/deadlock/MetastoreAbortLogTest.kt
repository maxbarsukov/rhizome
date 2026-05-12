package io.rhizome.orchestrator.deadlock

import com.google.protobuf.ByteString
import io.rhizome.orchestrator.metastore.MetastoreClient
import io.rhizome.proto.v1.Command
import io.rhizome.proto.v1.KvEntry
import io.rhizome.proto.v1.ProposeResponse
import io.rhizome.proto.v1.WatchEvent
import kotlinx.coroutines.flow.Flow
import kotlinx.coroutines.flow.emptyFlow
import kotlinx.coroutines.test.runTest
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertTrue

class MetastoreAbortLogTest {

    @Test
    fun `record emits RecordAbort command with victim, cycle, nowMs, ttlMs`() = runTest {
        val client = CapturingClient()
        val log = MetastoreAbortLog(client, ttlMs = 5000L)

        log.record(victim = 42, cycle = listOf(1, 2, 42, 1), nowMs = 1_234_567)

        assertEquals(1, client.commands.size)
        val cmd = client.commands.single()
        assertTrue(cmd.hasRecordAbort())
        val ra = cmd.recordAbort
        assertEquals(42L, ra.txId)
        assertEquals(listOf(1L, 2L, 42L, 1L), ra.cycleList)
        assertEquals(1_234_567L, ra.nowMs)
        assertEquals(5000L, ra.ttlMs)
    }

    @Test
    fun `record swallows propose exceptions (best-effort)`() = runTest {
        val client = ThrowingClient()
        val log = MetastoreAbortLog(client)

        // Must not re-throw - a dropped RecordAbort is safe.
        log.record(victim = 1, cycle = listOf(1, 2, 1), nowMs = 1_000)
    }

    @Test
    fun `Noop drops every record`() = runTest {
        // Just proves the companion object compiles and runs.
        AbortLog.Noop.record(victim = 1, cycle = listOf(1, 2, 1), nowMs = 0)
    }
}

private class CapturingClient : MetastoreClient {
    val commands = mutableListOf<Command>()

    override suspend fun propose(cmd: Command): ProposeResponse {
        commands.add(cmd)
        return ProposeResponse.newBuilder().setAppliedIndex(1).build()
    }

    override suspend fun read(key: String, linearizable: Boolean): ByteString? = null

    override suspend fun readPrefix(prefix: String, linearizable: Boolean): List<KvEntry> =
        emptyList()

    override fun watch(prefix: String, sinceIndex: Long): Flow<WatchEvent> = emptyFlow()

    override fun close() = Unit
}

private class ThrowingClient : MetastoreClient {
    override suspend fun propose(cmd: Command): ProposeResponse =
        error("propose boom")

    override suspend fun read(key: String, linearizable: Boolean): ByteString? = null

    override suspend fun readPrefix(prefix: String, linearizable: Boolean): List<KvEntry> =
        emptyList()

    override fun watch(prefix: String, sinceIndex: Long): Flow<WatchEvent> = emptyFlow()

    override fun close() = Unit
}
