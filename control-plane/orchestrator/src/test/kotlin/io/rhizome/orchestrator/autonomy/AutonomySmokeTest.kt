package io.rhizome.orchestrator.autonomy

import io.rhizome.orchestrator.placement.RoundRobinPlacer
import io.rhizome.orchestrator.registry.InMemoryShardRegistry
import io.rhizome.orchestrator.registry.ShardEntry
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.SupervisorJob
import kotlinx.coroutines.cancel
import kotlinx.coroutines.delay
import kotlinx.coroutines.flow.MutableStateFlow
import kotlinx.coroutines.flow.asStateFlow
import kotlinx.coroutines.withTimeout
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.time.Duration.Companion.milliseconds
import kotlin.time.Duration.Companion.seconds

/**
 * End-to-end smoke for the L1 autonomy slice: spin up the real engine
 * with its background loop and watch it converge on a live shard
 * registry. Complements the unit tests in [AutonomyEngineTest] which
 * drive `tick()` directly.
 */
class AutonomySmokeTest {
    @Test
    fun `under-replicated shard converges without manual ticks`() {
        val scope = CoroutineScope(SupervisorJob() + Dispatchers.Default)
        try {
            val shards = InMemoryShardRegistry()
            kotlinx.coroutines.runBlocking {
                shards.put(ShardEntry(0, listOf(1, 2), leader = 1))
            }
            val healthy = MutableStateFlow(setOf<Long>(1, 2, 3))
            val engine = AutonomyEngine(
                shards = shards,
                healthy = healthy.asStateFlow(),
                rules = listOf(UnhealthyReplicaRule(), UnderReplicatedRule()),
                replicationFactor = 3,
                placer = RoundRobinPlacer(),
                tickInterval = 50.milliseconds,
                scope = scope,
            )

            kotlinx.coroutines.runBlocking {
                withTimeout(5.seconds) {
                    while (shards.list().single().replicas.size < 3) {
                        delay(25)
                    }
                }
            }
            engine.close()
            kotlinx.coroutines.runBlocking {
                assertEquals(listOf(1L, 2L, 3L), shards.list().single().replicas)
            }
        } finally {
            scope.cancel()
        }
    }

    @Test
    fun `failing replica is swapped live as health flips`() {
        val scope = CoroutineScope(SupervisorJob() + Dispatchers.Default)
        try {
            val shards = InMemoryShardRegistry()
            kotlinx.coroutines.runBlocking {
                shards.put(ShardEntry(0, listOf(1, 2, 3), leader = 1))
            }
            val healthy = MutableStateFlow(setOf<Long>(1, 2, 3, 4))
            val engine = AutonomyEngine(
                shards = shards,
                healthy = healthy.asStateFlow(),
                rules = listOf(UnhealthyReplicaRule(), UnderReplicatedRule()),
                replicationFactor = 3,
                placer = RoundRobinPlacer(),
                tickInterval = 50.milliseconds,
                scope = scope,
            )

            // Node 2 goes dark - engine should pick 4 to fill in.
            healthy.value = setOf(1, 3, 4)

            kotlinx.coroutines.runBlocking {
                withTimeout(5.seconds) {
                    while (2L in shards.list().single().replicas) {
                        delay(25)
                    }
                }
            }
            engine.close()
            kotlinx.coroutines.runBlocking {
                val final = shards.list().single().replicas
                assertEquals(3, final.size)
                assertEquals(true, 4L in final, "replacement node 4 is present: $final")
                assertEquals(false, 2L in final, "failing node 2 is gone: $final")
            }
        } finally {
            scope.cancel()
        }
    }
}
