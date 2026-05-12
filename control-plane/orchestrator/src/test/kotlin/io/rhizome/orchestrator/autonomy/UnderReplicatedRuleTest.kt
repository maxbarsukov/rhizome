package io.rhizome.orchestrator.autonomy

import io.rhizome.orchestrator.placement.RoundRobinPlacer
import io.rhizome.orchestrator.registry.ShardEntry
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertTrue

class UnderReplicatedRuleTest {
    private val placer = RoundRobinPlacer()
    private val rule = UnderReplicatedRule()

    @Test
    fun `no actions when every shard is at target replication`() {
        val ctx = RuleContext(
            shards = listOf(ShardEntry(0, listOf(1, 2, 3), leader = 1)),
            healthy = setOf(1, 2, 3, 4),
            replicationFactor = 3,
            placer = placer,
        )
        assertTrue(rule.evaluate(ctx).isEmpty())
    }

    @Test
    fun `one AddReplica per under-replicated shard`() {
        val ctx = RuleContext(
            shards = listOf(
                ShardEntry(0, listOf(1, 2), leader = 1),
                ShardEntry(1, listOf(1), leader = 1),
            ),
            healthy = setOf(1, 2, 3, 4),
            replicationFactor = 3,
            placer = placer,
        )
        val actions = rule.evaluate(ctx)
        assertEquals(2, actions.size)
        assertTrue(actions.all { it is Action.AddReplica })
    }

    @Test
    fun `chosen node is healthy and not already in the replica set`() {
        val ctx = RuleContext(
            shards = listOf(ShardEntry(0, listOf(1, 2), leader = 1)),
            healthy = setOf(1, 2, 3),
            replicationFactor = 3,
            placer = placer,
        )
        val actions = rule.evaluate(ctx)
        assertEquals(1, actions.size)
        val add = actions.single() as Action.AddReplica
        assertEquals(3L, add.nodeId)
    }

    @Test
    fun `stays silent when no healthy node is available for the gap`() {
        val ctx = RuleContext(
            shards = listOf(ShardEntry(0, listOf(1, 2), leader = 1)),
            healthy = setOf(1, 2),
            replicationFactor = 3,
            placer = placer,
        )
        assertTrue(rule.evaluate(ctx).isEmpty(), "no candidate node available")
    }
}
