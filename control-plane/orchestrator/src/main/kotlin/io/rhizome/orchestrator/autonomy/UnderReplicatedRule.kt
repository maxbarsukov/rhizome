package io.rhizome.orchestrator.autonomy

/**
 * Fires when `replicas.size < replicationFactor`. Proposes an
 * [Action.AddReplica] for one missing slot per evaluation tick - the
 * engine will call us again next tick to fill the next slot.
 *
 * Why one-at-a-time: adding a replica triggers a raft config change
 * that needs time to settle. Firing N add actions at once would ask
 * the node to absorb several config transitions back to back and
 * would fight [UnhealthyReplicaRule]. One slot per tick keeps the
 * system moving forward at a predictable rate.
 *
 * If the placer has no candidate (every healthy node already holds a
 * replica), the shard stays under-replicated - a structural shortage
 * that L1 autonomy cannot fix by itself, so we stay quiet rather than
 * churn.
 */
class UnderReplicatedRule : Rule {
    override val name: String = "under_replicated"

    override fun evaluate(ctx: RuleContext): List<Action> {
        val healthy = ctx.healthy.sorted()
        return ctx.shards.mapNotNull { shard ->
            if (shard.replicas.size >= ctx.replicationFactor) return@mapNotNull null
            val node = ctx.placer.replace(shard.id, shard.replicas, healthy) ?: return@mapNotNull null
            Action.AddReplica(shardId = shard.id, nodeId = node)
        }
    }
}
