package io.rhizome.orchestrator.autonomy

import io.rhizome.orchestrator.placement.Placer
import io.rhizome.orchestrator.registry.ShardRegistry
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.Job
import kotlinx.coroutines.SupervisorJob
import kotlinx.coroutines.cancel
import kotlinx.coroutines.delay
import kotlinx.coroutines.flow.StateFlow
import kotlinx.coroutines.launch
import org.slf4j.LoggerFactory
import kotlin.time.Duration
import kotlin.time.Duration.Companion.seconds

/**
 * Self-healing tick loop: build context, run rules, collapse to at most one
 * action per shard, apply to the registry. Earlier rules win on conflict, so
 * UnhealthyReplicaRule must precede UnderReplicatedRule (urgent before growth).
 * Single-writer; LeadershipGate keeps fanout from competing replicas safe.
 */
class AutonomyEngine(
    private val shards: ShardRegistry,
    private val healthy: StateFlow<Set<Long>>,
    private val rules: List<Rule>,
    private val replicationFactor: Int,
    private val placer: Placer,
    private val tickInterval: Duration = 2.seconds,
    scope: CoroutineScope = CoroutineScope(SupervisorJob() + Dispatchers.Default),
    autoStart: Boolean = true,
) : AutoCloseable {
    private val log = LoggerFactory.getLogger(AutonomyEngine::class.java)
    private val ownedScope = scope

    // Tests driving tick() directly pass autoStart=false to avoid racing the loop.
    private val loop: Job? = if (autoStart) launchLoop() else null

    private fun launchLoop(): Job = ownedScope.launch {
        while (true) {
            runCatching { tick() }.onFailure { log.warn("autonomy tick failed", it) }
            delay(tickInterval)
        }
    }

    override fun close() {
        loop?.cancel()
        ownedScope.cancel()
    }

    /** Exposed for tests; production uses the background loop. */
    suspend fun tick(): List<Action> {
        val snapshot = shards.list()
        val ctx = RuleContext(
            shards = snapshot,
            healthy = healthy.value,
            replicationFactor = replicationFactor,
            placer = placer,
        )
        val actions = collapse(rules.flatMap { it.evaluate(ctx) })
        if (actions.isEmpty()) return emptyList()

        val byId = snapshot.associateBy { it.id }
        for (action in actions) {
            val current = byId[action.shardId] ?: continue
            val next = action.apply(current)
            if (next == current) continue
            shards.put(next)
            log.info("applied {} on shard {}: {} -> {}", action::class.simpleName, action.shardId, current.replicas, next.replicas)
        }
        return actions
    }

    private fun collapse(all: List<Action>): List<Action> {
        val seen = mutableSetOf<Long>()
        val out = mutableListOf<Action>()
        for (action in all) {
            if (seen.add(action.shardId)) out.add(action)
        }
        return out
    }
}
