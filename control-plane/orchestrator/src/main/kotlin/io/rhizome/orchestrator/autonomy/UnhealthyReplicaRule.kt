package io.rhizome.orchestrator.autonomy

/**
 * Detects replicas currently marked unhealthy by [health monitor] and
 * proposes a swap for a healthy node not yet in the replica set.
 *
 * Deterministic selection: for each shard we swap out the lowest-id
 * unhealthy replica and swap in the placer's pick. Limiting to one
 * swap per shard per tick keeps the raft config-change pipeline from
 * batching several membership edits back to back.
 *
 * Interacts with [UnderReplicatedRule] via the engine - the engine
 * dedupes and applies actions in a fixed order so a single-node
 * failure on an already-under-replicated shard produces exactly one
 * remediation per tick.
 */
class UnhealthyReplicaRule : Rule {
    override val name: String = "unhealthy_replica"

    override fun evaluate(ctx: RuleContext): List<Action> {
        val healthy = ctx.healthy.sorted()
        return ctx.shards.mapNotNull { shard ->
            val failing = shard.replicas
                .filter { it !in ctx.healthy }
                .minOrNull() ?: return@mapNotNull null
            val replacement = ctx.placer.replace(shard.id, shard.replicas, healthy) ?: return@mapNotNull null
            Action.ReplaceReplica(shardId = shard.id, out = failing, into = replacement)
        }
    }
}
