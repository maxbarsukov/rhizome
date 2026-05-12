package io.rhizome.orchestrator.bootstrap

import io.rhizome.orchestrator.placement.Placer
import io.rhizome.orchestrator.registry.NodeRegistry
import io.rhizome.orchestrator.registry.ShardEntry
import io.rhizome.orchestrator.registry.ShardRegistry
import kotlinx.coroutines.delay
import kotlinx.coroutines.withTimeout
import org.slf4j.LoggerFactory
import kotlin.time.Duration
import kotlin.time.Duration.Companion.milliseconds
import kotlin.time.Duration.Companion.seconds

private val log = LoggerFactory.getLogger("io.rhizome.orchestrator.bootstrap.ShardBootstrap")

/**
 * Idempotent seed of /rhizome/shards/. Existing shard ids are skipped, so a
 * restarted orchestrator never clobbers assignments or operator-driven edits.
 * Blocks until at least replicationFactor nodes are registered - otherwise
 * shards would be pinned to an incomplete set and autonomy would churn.
 */
object ShardBootstrap {
    val DefaultNodeWait: Duration = 30.seconds
    val NodePollInterval: Duration = 100.milliseconds

    suspend fun ensureInitialLayout(
        nodes: NodeRegistry,
        shards: ShardRegistry,
        placer: Placer,
        shardCount: Int,
        replicationFactor: Int,
        waitForNodes: Duration = DefaultNodeWait,
    ): List<ShardEntry> {
        require(shardCount > 0) { "shardCount must be positive, got $shardCount" }
        require(replicationFactor > 0) { "replicationFactor must be positive, got $replicationFactor" }

        val existing = shards.list().associateBy { it.id }
        val missing = (0 until shardCount).map { it.toLong() }.filter { it !in existing }
        if (missing.isEmpty()) {
            log.info("shard bootstrap: all {} shards already present, skipping", shardCount)
            return emptyList()
        }

        val healthy = awaitEnoughNodes(nodes, replicationFactor, waitForNodes)
        log.info(
            "shard bootstrap: seeding {} new shard(s) across {} node(s), replication={}",
            missing.size,
            healthy.size,
            replicationFactor,
        )

        val created = mutableListOf<ShardEntry>()
        for (shardId in missing) {
            val replicas = placer.place(shardId, healthy, replicationFactor)
            // First replica is the leader hint (Placer contract).
            val entry = ShardEntry(id = shardId, replicas = replicas, leader = replicas.first())
            shards.put(entry)
            created += entry
            log.info("shard bootstrap: shard {} -> replicas {} leader {}", shardId, replicas, entry.leader)
        }
        return created
    }

    private suspend fun awaitEnoughNodes(
        nodes: NodeRegistry,
        needed: Int,
        budget: Duration,
    ): List<Long> = withTimeout(budget) {
        while (true) {
            val snap = nodes.snapshot()
            if (snap.size >= needed) {
                return@withTimeout snap.map { it.id }.sorted()
            }
            delay(NodePollInterval)
        }
        @Suppress("UNREACHABLE_CODE")
        error("unreachable")
    }
}
