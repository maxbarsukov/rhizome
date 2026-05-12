package io.rhizome.orchestrator.autonomy

import io.rhizome.orchestrator.registry.ShardEntry
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith

class ActionTest {
    @Test
    fun `add replica appends node to the set`() {
        val shard = ShardEntry(id = 0, replicas = listOf(1, 2), leader = 1)
        val after = Action.AddReplica(shardId = 0, nodeId = 3).apply(shard)
        assertEquals(listOf(1L, 2L, 3L), after.replicas)
        assertEquals(1L, after.leader)
    }

    @Test
    fun `replace swaps the departing node`() {
        val shard = ShardEntry(id = 0, replicas = listOf(1, 2, 3), leader = 2)
        val after = Action.ReplaceReplica(shardId = 0, out = 2, into = 4).apply(shard)
        assertEquals(listOf(1L, 4L, 3L), after.replicas)
        assertEquals(4L, after.leader, "leader should migrate with the swap")
    }

    @Test
    fun `replace preserves leader when it is not the outgoing node`() {
        val shard = ShardEntry(id = 0, replicas = listOf(1, 2, 3), leader = 1)
        val after = Action.ReplaceReplica(shardId = 0, out = 2, into = 4).apply(shard)
        assertEquals(1L, after.leader)
    }

    @Test
    fun `replace rejects self-swap`() {
        assertFailsWith<IllegalArgumentException> {
            Action.ReplaceReplica(shardId = 0, out = 1, into = 1)
        }
    }
}
