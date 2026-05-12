package io.rhizome.orchestrator.deadlock

import io.rhizome.orchestrator.metrics.OrchestratorMetrics
import io.rhizome.orchestrator.registry.NodeRegistry
import io.rhizome.orchestrator.registry.ShardRegistry
import io.rhizome.proto.v1.DeadlockAbortRequest
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.Job
import kotlinx.coroutines.SupervisorJob
import kotlinx.coroutines.cancel
import kotlinx.coroutines.delay
import kotlinx.coroutines.launch
import org.slf4j.LoggerFactory
import kotlin.time.Duration
import kotlin.time.Duration.Companion.milliseconds
import kotlin.time.Duration.Companion.seconds

data class AbortDispatch(
    val victim: Long,
    val cycle: List<Long>,
    val dispatched: List<Pair<Int, String>>,
    val failed: List<Pair<Int, String>>,
)

/** Wall-clock source; injectable so tests can drive ticks on a virtual clock. */
fun interface DeadlockClock {
    fun nowMs(): Long

    companion object {
        val System: DeadlockClock = DeadlockClock { java.lang.System.currentTimeMillis() }
    }
}

data class DeadlockEngineConfig(
    val tickInterval: Duration = DEFAULT_TICK,
    val abortCooldown: Duration = DEFAULT_COOLDOWN,
    val clock: DeadlockClock = DeadlockClock.System,
    val metrics: OrchestratorMetrics = OrchestratorMetrics.disabled(),
) {
    companion object {
        val DEFAULT_TICK: Duration = 200.milliseconds

        /** Must cover one shard->reporter->orchestrator round trip plus one reporter tick. */
        val DEFAULT_COOLDOWN: Duration = 5.seconds
    }
}

class DeadlockEngine(
    private val graph: WaitGraphSource,
    private val shards: ShardRegistry,
    private val nodes: NodeRegistry,
    private val clientPool: DeadlockAbortSink,
    private val leadership: LeadershipGate = LeadershipGate.AlwaysLeader,
    private val abortLog: AbortLog = AbortLog.Noop,
    private val config: DeadlockEngineConfig = DeadlockEngineConfig(),
    scope: CoroutineScope = CoroutineScope(SupervisorJob() + Dispatchers.Default),
    autoStart: Boolean = true,
) : AutoCloseable {
    private val tickInterval: Duration get() = config.tickInterval
    private val abortCooldown: Duration get() = config.abortCooldown
    private val clock: DeadlockClock get() = config.clock
    private val metrics: OrchestratorMetrics get() = config.metrics
    private val log = LoggerFactory.getLogger(DeadlockEngine::class.java)
    private val ownedScope = scope
    private val recentAborts = mutableMapOf<Long, Long>()
    private val loop: Job? = if (autoStart) launchLoop() else null

    private fun launchLoop(): Job = ownedScope.launch {
        while (true) {
            runCatching { tick() }.onFailure { log.warn("deadlock tick failed", it) }
            delay(tickInterval)
        }
    }

    override fun close() {
        loop?.cancel()
        ownedScope.cancel()
    }

    /** Single pipeline pass. Exposed for tests; production uses the background loop. */
    suspend fun tick(): List<AbortDispatch> {
        val tickStartNanos = java.lang.System.nanoTime()
        var cyclesCount = 0
        var fanoutCount = 0
        try {
            if (!leadership.isLeader()) return emptyList()
            val merged = graph.merge()
            if (merged.edges.isEmpty()) return emptyList()
            val cycles = CycleDetector.findCycles(merged.edges.map { it.waiter to it.holder })
            if (cycles.isEmpty()) return emptyList()
            cyclesCount = cycles.size

            val now = clock.nowMs()
            // Hydrate from the replicated ledger BEFORE pruning - a fresh leader
            // after failover starts with empty `recentAborts` and would otherwise
            // re-select a tx the previous leader aborted within the cooldown window.
            // Seed each entry with the original chosenAtMs (not `now`) so cooldown
            // ages from the same timestamp on every replica.
            for (entry in abortLog.snapshot()) {
                recentAborts.putIfAbsent(entry.txId, entry.chosenAtMs)
            }
            pruneCooldown(now)

            val shardsById = shards.list().associateBy { it.id }
            val nodesById = nodes.snapshot().associateBy { it.id }

            val dispatched = mutableListOf<AbortDispatch>()
            for (cycle in cycles) {
                val victim = VictimSelector.pickVictim(cycle, merged.costs, now)
                if (victim == null || victim in recentAborts) continue
                val targets = merged.txShards[victim].orEmpty()
                val outcome = dispatchAbort(victim, cycle, targets, shardsById, nodesById)
                logOutcome(outcome)
                if (outcome.dispatched.isNotEmpty()) {
                    recentAborts[victim] = now
                    abortLog.record(victim, cycle, now)
                }
                fanoutCount += outcome.dispatched.size
                dispatched.add(outcome)
            }
            return dispatched
        } finally {
            val elapsedMs = (java.lang.System.nanoTime() - tickStartNanos) / NANOS_PER_MILLI
            metrics.observeTick(elapsedMs)
            metrics.observeCyclesDetected(cyclesCount)
            metrics.observeAbortsFanout(fanoutCount)
        }
    }

    private fun logOutcome(outcome: AbortDispatch) {
        if (outcome.dispatched.isNotEmpty()) {
            log.info(
                "deadlock abort victim={} cycle={} dispatched={} failed={}",
                outcome.victim,
                outcome.cycle,
                outcome.dispatched,
                outcome.failed,
            )
        } else if (outcome.failed.isNotEmpty()) {
            log.warn(
                "deadlock abort victim={} failed fully (retry next tick): {}",
                outcome.victim,
                outcome.failed,
            )
        }
    }

    private suspend fun dispatchAbort(
        victim: Long,
        cycle: List<Long>,
        targetShards: Set<Int>,
        shardsById: Map<Long, io.rhizome.orchestrator.registry.ShardEntry>,
        nodesById: Map<Long, io.rhizome.orchestrator.registry.NodeEntry>,
    ): AbortDispatch {
        val dispatched = mutableListOf<Pair<Int, String>>()
        val failed = mutableListOf<Pair<Int, String>>()
        for (shardId in targetShards) {
            val resolution = resolveLeaderAddress(shardId, shardsById, nodesById)
            resolution.fold(
                onSuccess = { addr ->
                    val req = buildAbortRequest(victim, shardId, cycle)
                    runCatching { clientPool.abort(addr, req) }.fold(
                        onSuccess = { dispatched.add(shardId to addr) },
                        onFailure = { failed.add(shardId to "$addr: ${it.message}") },
                    )
                },
                onFailure = { failed.add(shardId to (it.message ?: "unknown")) },
            )
        }
        return AbortDispatch(victim, cycle, dispatched, failed)
    }

    private fun resolveLeaderAddress(
        shardId: Int,
        shardsById: Map<Long, io.rhizome.orchestrator.registry.ShardEntry>,
        nodesById: Map<Long, io.rhizome.orchestrator.registry.NodeEntry>,
    ): Result<String> {
        val shard = shardsById[shardId.toLong()]
            ?: return Result.failure(IllegalStateException("shard ${shardId.toLong()} not in registry"))
        val leader = shard.leader ?: shard.replicas.firstOrNull()
            ?: return Result.failure(IllegalStateException("shard $shardId has no replicas"))
        val address = nodesById[leader]?.clientAddr
            ?: return Result.failure(IllegalStateException("node $leader not in registry"))
        return Result.success(address)
    }

    private fun buildAbortRequest(victim: Long, shardId: Int, cycle: List<Long>): DeadlockAbortRequest =
        DeadlockAbortRequest.newBuilder()
            .setTxId(victim)
            .setShardId(shardId)
            .setReason("cycle ${cycle.joinToString("->")}")
            .build()

    private fun pruneCooldown(nowMs: Long) {
        val cutoff = nowMs - abortCooldown.inWholeMilliseconds
        recentAborts.values.removeAll { it < cutoff }
    }

    companion object {
        private const val NANOS_PER_MILLI: Long = 1_000_000L
    }
}
