package io.rhizome.orchestrator.autonomy

import io.rhizome.orchestrator.placement.RoundRobinPlacer
import io.rhizome.orchestrator.registry.ShardEntry
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertTrue

class UnhealthyReplicaRuleTest {
    private val placer = RoundRobinPlacer()
    private val rule = UnhealthyReplicaRule()

    @Test
    fun `swaps out the unhealthy replica for a healthy spare`() {
        val ctx = RuleContext(
            shards = listOf(ShardEntry(0, listOf(1, 2, 3), leader = 1)),
            healthy = setOf(1, 3, 4),
            replicationFactor = 3,
            placer = placer,
        )
        val actions = rule.evaluate(ctx)
        assertEquals(1, actions.size)
        val swap = actions.single() as Action.ReplaceReplica
        assertEquals(2L, swap.out)
        assertEquals(4L, swap.into)
    }

    @Test
    fun `only fires once per shard even with several unhealthy replicas`() {
        val ctx = RuleContext(
            shards = listOf(ShardEntry(0, listOf(1, 2, 3), leader = 1)),
            healthy = setOf(1, 4, 5),
            replicationFactor = 3,
            placer = placer,
        )
        val actions = rule.evaluate(ctx)
        assertEquals(1, actions.size)
        val swap = actions.single() as Action.ReplaceReplica
        assertEquals(2L, swap.out, "lowest-id unhealthy replica goes first")
    }

    @Test
    fun `silent when all replicas are healthy`() {
        val ctx = RuleContext(
            shards = listOf(ShardEntry(0, listOf(1, 2, 3), leader = 1)),
            healthy = setOf(1, 2, 3, 4),
            replicationFactor = 3,
            placer = placer,
        )
        assertTrue(rule.evaluate(ctx).isEmpty())
    }

    @Test
    fun `silent when no healthy replacement is available`() {
        val ctx = RuleContext(
            shards = listOf(ShardEntry(0, listOf(1, 2, 3), leader = 1)),
            healthy = setOf(1, 3),
            replicationFactor = 3,
            placer = placer,
        )
        assertTrue(rule.evaluate(ctx).isEmpty())
    }
}
