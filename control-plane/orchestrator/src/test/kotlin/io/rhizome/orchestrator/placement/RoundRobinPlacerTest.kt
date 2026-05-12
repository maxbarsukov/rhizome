package io.rhizome.orchestrator.placement

import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith
import kotlin.test.assertNull
import kotlin.test.assertTrue

class RoundRobinPlacerTest {
    private val placer = RoundRobinPlacer()

    @Test
    fun `place picks a replicationFactor-sized window starting at shardId mod n`() {
        val nodes = listOf(1L, 2, 3, 4, 5)
        assertEquals(listOf(1L, 2, 3), placer.place(shardId = 0, nodes, replicationFactor = 3))
        assertEquals(listOf(2L, 3, 4), placer.place(shardId = 1, nodes, replicationFactor = 3))
        // wraps around at the end
        assertEquals(listOf(5L, 1, 2), placer.place(shardId = 4, nodes, replicationFactor = 3))
    }

    @Test
    fun `place sorts the healthy node set so unordered input still produces a stable plan`() {
        val unsorted = listOf(7L, 3, 9, 1, 5)
        assertEquals(listOf(1L, 3, 5), placer.place(shardId = 0, unsorted, replicationFactor = 3))
    }

    @Test
    fun `place rejects replicationFactor larger than the healthy set`() {
        assertFailsWith<IllegalArgumentException> {
            placer.place(shardId = 0, healthyNodes = listOf(1, 2), replicationFactor = 3)
        }
    }

    @Test
    fun `place rejects non-positive replicationFactor`() {
        assertFailsWith<IllegalArgumentException> {
            placer.place(shardId = 0, healthyNodes = listOf(1, 2, 3), replicationFactor = 0)
        }
    }

    @Test
    fun `replace returns the lowest-id node not already in the replica set`() {
        val healthy = listOf(1L, 2, 3, 4, 5)
        assertEquals(4L, placer.replace(shardId = 0, currentReplicas = listOf(1, 2, 3), healthyNodes = healthy))
    }

    @Test
    fun `replace returns null when every healthy node is already a replica`() {
        val healthy = listOf(1L, 2, 3)
        assertNull(placer.replace(shardId = 0, currentReplicas = listOf(1, 2, 3), healthyNodes = healthy))
    }

    @Test
    fun `placement distributes load evenly across nodes for a dense shard id range`() {
        val nodes = listOf(1L, 2, 3, 4, 5)
        val counts = IntArray(nodes.size)
        for (shardId in 0L until 15L) {
            for (replica in placer.place(shardId, nodes, replicationFactor = 3)) {
                counts[(replica - 1).toInt()] += 1
            }
        }
        // 15 shards x 3 replicas = 45 placements across 5 nodes -> 9 each
        assertTrue(counts.all { it == 9 }, "uneven distribution: ${counts.toList()}")
    }
}
