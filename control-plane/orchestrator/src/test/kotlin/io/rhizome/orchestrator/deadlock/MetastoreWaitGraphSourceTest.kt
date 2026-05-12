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

class MetastoreWaitGraphSourceTest {

    @Test
    fun `empty prefix yields empty merged graph`() = runTest {
        val source = MetastoreWaitGraphSource(StubClient(emptyList()))
        val merged = source.merge()
        assertTrue(merged.edges.isEmpty())
        assertTrue(merged.costs.isEmpty())
        assertTrue(merged.txShards.isEmpty())
    }

    @Test
    fun `two shards merge into cross-shard wait graph`() = runTest {
        // Shard 0: 1 -> 2, shard 1: 2 -> 1 - classic cross-shard cycle.
        val shard0 = waitSnapshotJson(
            shardId = 0,
            edges = listOf(EdgeJson(1, 2, "6b")),
            costs = listOf(CostJson(1, 3, 100), CostJson(2, 10, 100)),
        )
        val shard1 = waitSnapshotJson(
            shardId = 1,
            edges = listOf(EdgeJson(2, 1, "6b")),
            costs = listOf(CostJson(1, 3, 100), CostJson(2, 10, 100)),
        )
        val client = StubClient(
            listOf(
                kv("/control/deadlock/wait/0", shard0),
                kv("/control/deadlock/wait/1", shard1),
            ),
        )

        val merged = MetastoreWaitGraphSource(client).merge()

        assertEquals(2, merged.edges.size)
        assertEquals(2, merged.costs.size)
        assertEquals(3L, merged.costs[1L]?.opCount)
        assertEquals(10L, merged.costs[2L]?.opCount)
        assertEquals(setOf(0, 1), merged.txShards[1L])
        assertEquals(setOf(0, 1), merged.txShards[2L])
    }

    @Test
    fun `malformed json is skipped, remaining shards are parsed`() = runTest {
        val goodShard = waitSnapshotJson(
            shardId = 0,
            edges = listOf(EdgeJson(1, 2, "")),
            costs = listOf(CostJson(1, 1, 100), CostJson(2, 1, 100)),
        )
        val client = StubClient(
            listOf(
                kv("/control/deadlock/wait/0", goodShard),
                kv("/control/deadlock/wait/1", "{ this is not valid json"),
            ),
        )

        val merged = MetastoreWaitGraphSource(client).merge()
        assertEquals(1, merged.edges.size, "good shard parsed, bad one skipped")
    }

    @Test
    fun `cost map merges with max opCount and min startedMs across shards`() = runTest {
        // Same tx 7 reports in both shards with different opCount/startedMs.
        val a = waitSnapshotJson(
            shardId = 0,
            edges = emptyList(),
            costs = listOf(CostJson(7, 3, 200)),
            reportedAtMs = 500,
        )
        val b = waitSnapshotJson(
            shardId = 1,
            edges = emptyList(),
            costs = listOf(CostJson(7, 9, 100)),
            reportedAtMs = 500,
        )
        val client = StubClient(
            listOf(
                kv("/control/deadlock/wait/0", a),
                kv("/control/deadlock/wait/1", b),
            ),
        )

        val merged = MetastoreWaitGraphSource(client).merge()
        val cost = merged.costs[7L]
        assertEquals(9L, cost?.opCount)
        assertEquals(100L, cost?.startedMs)
        assertEquals(setOf(0, 1), merged.txShards[7L])
    }

    @Test
    fun `lockKey hex decodes to bytes in merged edges`() = runTest {
        val snap = waitSnapshotJson(
            shardId = 0,
            edges = listOf(EdgeJson(1, 2, "deadbeef")),
            costs = emptyList(),
        )
        val merged = MetastoreWaitGraphSource(
            StubClient(listOf(kv("/control/deadlock/wait/0", snap))),
        ).merge()
        val key = merged.edges.single().lockKey
        assertEquals(4, key.size())
        assertEquals(0xDE.toByte(), key.byteAt(0))
        assertEquals(0xAD.toByte(), key.byteAt(1))
        assertEquals(0xBE.toByte(), key.byteAt(2))
        assertEquals(0xEF.toByte(), key.byteAt(3))
    }

    companion object {
        private data class EdgeJson(val waiter: Long, val holder: Long, val hex: String)
        private data class CostJson(val txId: Long, val opCount: Long, val startedMs: Long)

        private fun waitSnapshotJson(
            shardId: Int,
            edges: List<EdgeJson>,
            costs: List<CostJson>,
            reportedAtMs: Long = 0,
            expireMs: Long = 0,
        ): String {
            val edgesJson = edges.joinToString(",") {
                """{"waiter":${it.waiter},"holder":${it.holder},"lock_key_hex":"${it.hex}"}"""
            }
            val costsJson = costs.joinToString(",") {
                """{"tx_id":${it.txId},"op_count":${it.opCount},"started_ms":${it.startedMs}}"""
            }
            return """{"shard_id":$shardId,""" +
                """"edges":[$edgesJson],""" +
                """"costs":[$costsJson],""" +
                """"reported_at_ms":$reportedAtMs,""" +
                """"expire_ms":$expireMs}"""
        }

        private fun kv(key: String, value: String): KvEntry =
            KvEntry.newBuilder()
                .setKey(key)
                .setValue(ByteString.copyFromUtf8(value))
                .setModIndex(1)
                .build()
    }
}

private class StubClient(private val entries: List<KvEntry>) : MetastoreClient {
    override suspend fun propose(cmd: Command): ProposeResponse =
        error("not used in this test")

    override suspend fun read(key: String, linearizable: Boolean): ByteString? = null

    override suspend fun readPrefix(prefix: String, linearizable: Boolean): List<KvEntry> = entries

    override fun watch(prefix: String, sinceIndex: Long): Flow<WatchEvent> = emptyFlow()

    override fun close() = Unit
}
