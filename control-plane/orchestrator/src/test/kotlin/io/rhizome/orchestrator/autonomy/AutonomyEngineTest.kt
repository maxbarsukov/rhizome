package io.rhizome.orchestrator.autonomy

import io.rhizome.orchestrator.placement.RoundRobinPlacer
import io.rhizome.orchestrator.registry.InMemoryShardRegistry
import io.rhizome.orchestrator.registry.ShardEntry
import kotlinx.coroutines.flow.MutableStateFlow
import kotlinx.coroutines.flow.asStateFlow
import kotlinx.coroutines.test.runTest
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertTrue

class AutonomyEngineTest {
    private val placer = RoundRobinPlacer()

    private fun engine(
        shards: InMemoryShardRegistry,
        healthy: MutableStateFlow<Set<Long>>,
        rules: List<Rule>,
        rf: Int = 3,
    ): AutonomyEngine = AutonomyEngine(
        shards = shards,
        healthy = healthy.asStateFlow(),
        rules = rules,
        replicationFactor = rf,
        placer = placer,
        // Drive `tick()` manually - a running background loop races the
        // explicit call in `runTest` (first iteration fires `tick()` with
        // no leading delay and mutates `shards` under the assertion).
        autoStart = false,
    )

    @Test
    fun `tick grows an under-replicated shard by one`() = runTest {
        val shards = InMemoryShardRegistry()
        shards.put(ShardEntry(0, listOf(1, 2), leader = 1))
        val healthy = MutableStateFlow(setOf<Long>(1, 2, 3, 4))
        val eng = engine(shards, healthy, rules = listOf(UnderReplicatedRule()))

        val actions = eng.tick()
        eng.close()

        assertEquals(1, actions.size)
        val updated = shards.list().single()
        assertEquals(listOf(1L, 2L, 3L), updated.replicas)
    }

    @Test
    fun `tick swaps a failing replica for a healthy one`() = runTest {
        val shards = InMemoryShardRegistry()
        shards.put(ShardEntry(0, listOf(1, 2, 3), leader = 2))
        val healthy = MutableStateFlow(setOf<Long>(1, 3, 4))
        val eng = engine(shards, healthy, rules = listOf(UnhealthyReplicaRule()))

        eng.tick()
        eng.close()

        val updated = shards.list().single()
        assertEquals(listOf(1L, 4L, 3L), updated.replicas, "2 swapped for 4")
        assertEquals(4L, updated.leader, "leader migrated with the swap")
    }

    @Test
    fun `multiple rules collapse to one action per shard with first-wins priority`() = runTest {
        // Shard 0 is both short-staffed (rf=3, only two replicas) and
        // has an unhealthy replica (node 2 is not in healthy). Both
        // rules fire; putting UnhealthyReplicaRule first means we
        // swap instead of growing - the intended priority.
        val shards = InMemoryShardRegistry()
        shards.put(ShardEntry(0, listOf(1, 2), leader = 1))
        val healthy = MutableStateFlow(setOf<Long>(1, 3, 4))
        val eng = engine(
            shards,
            healthy,
            rules = listOf(UnhealthyReplicaRule(), UnderReplicatedRule()),
        )

        val actions = eng.tick()
        eng.close()

        assertEquals(1, actions.size)
        assertTrue(actions.single() is Action.ReplaceReplica)
        val after = shards.list().single()
        assertEquals(listOf(1L, 3L), after.replicas, "2 replaced by 3, not grown")
    }

    @Test
    fun `tick is a no-op when every shard meets target replication`() = runTest {
        val shards = InMemoryShardRegistry()
        shards.put(ShardEntry(0, listOf(1, 2, 3), leader = 1))
        val healthy = MutableStateFlow(setOf<Long>(1, 2, 3, 4))
        val eng = engine(
            shards,
            healthy,
            rules = listOf(UnhealthyReplicaRule(), UnderReplicatedRule()),
        )

        val actions = eng.tick()
        eng.close()

        assertTrue(actions.isEmpty())
        assertEquals(listOf(1L, 2L, 3L), shards.list().single().replicas)
    }
}
