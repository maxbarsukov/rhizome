package io.rhizome.orchestrator.deadlock

import com.google.protobuf.ByteString
import kotlinx.coroutines.test.runTest
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertTrue

class GlobalWaitGraphTest {
    private fun edge(waiter: Long, holder: Long, lockKey: String = "k") =
        WaitEdge(waiter, holder, ByteString.copyFromUtf8(lockKey), 100)

    @Test
    fun `merge empty graph returns empty edges and costs`() = runTest {
        val graph = GlobalWaitGraph()
        val merged = graph.merge()
        assertTrue(merged.edges.isEmpty())
        assertTrue(merged.costs.isEmpty())
        assertTrue(merged.txShards.isEmpty())
    }

    @Test
    fun `merge unions edges across shards`() = runTest {
        val graph = GlobalWaitGraph()
        graph.ingest(
            ShardSnapshot(
                shardId = 0,
                epochMs = 1,
                edges = listOf(edge(1, 2)),
                costs = mapOf(1L to TxCost(10, 100), 2L to TxCost(5, 50)),
            ),
        )
        graph.ingest(
            ShardSnapshot(
                shardId = 1,
                epochMs = 1,
                edges = listOf(edge(2, 3)),
                costs = mapOf(2L to TxCost(7, 50), 3L to TxCost(1, 20)),
            ),
        )
        val merged = graph.merge()
        assertEquals(2, merged.edges.size)
        // Cost merge takes the max opCount.
        assertEquals(TxCost(10, 100), merged.costs[1])
        assertEquals(TxCost(7, 50), merged.costs[2])
        assertEquals(TxCost(1, 20), merged.costs[3])
        // Tx 2 was seen by both shards - routing fan-out must reflect that.
        assertEquals(setOf(0, 1), merged.txShards[2])
        assertEquals(setOf(0), merged.txShards[1])
        assertEquals(setOf(1), merged.txShards[3])
    }

    @Test
    fun `ingest replaces previous snapshot for the same shard`() = runTest {
        val graph = GlobalWaitGraph()
        graph.ingest(
            ShardSnapshot(0, 1, listOf(edge(1, 2)), mapOf(1L to TxCost(1, 100))),
        )
        graph.ingest(
            ShardSnapshot(0, 2, listOf(edge(3, 4)), mapOf(3L to TxCost(2, 200))),
        )
        val merged = graph.merge()
        assertEquals(1, merged.edges.size)
        assertEquals(3L, merged.edges.first().waiter)
        assertEquals(null, merged.costs[1])
    }

    @Test
    fun `forget drops a shard's contribution`() = runTest {
        val graph = GlobalWaitGraph()
        graph.ingest(ShardSnapshot(0, 1, listOf(edge(1, 2)), emptyMap()))
        graph.ingest(ShardSnapshot(1, 1, listOf(edge(3, 4)), emptyMap()))
        graph.forget(0)
        val merged = graph.merge()
        assertEquals(1, merged.edges.size)
        assertEquals(3L, merged.edges.first().waiter)
    }

    @Test
    fun `cost merge prefers min startedMs on disagreement`() = runTest {
        val graph = GlobalWaitGraph()
        graph.ingest(
            ShardSnapshot(0, 0, emptyList(), mapOf(9L to TxCost(3, 200))),
        )
        graph.ingest(
            ShardSnapshot(1, 0, emptyList(), mapOf(9L to TxCost(3, 100))),
        )
        val merged = graph.merge()
        assertEquals(TxCost(3, 100), merged.costs[9])
    }

    @Test
    fun `reportedShards returns every shard that has ingested at least once`() = runTest {
        val graph = GlobalWaitGraph()
        graph.ingest(ShardSnapshot(0, 0, emptyList(), emptyMap()))
        graph.ingest(ShardSnapshot(3, 0, emptyList(), emptyMap()))
        assertEquals(setOf(0, 3), graph.reportedShards())
    }
}
