package io.rhizome.orchestrator.autonomy

import io.rhizome.orchestrator.registry.ShardEntry

/**
 * A remediation a [Rule] proposes. Actions are pure data - the
 * engine decides whether to apply them and in what order. Keeping
 * them flat lets the engine batch, deduplicate, and budget them
 * without rules having to coordinate.
 *
 * The names describe the shard-replica-set mutation, not the
 * underlying etcd call: `AddReplica` results in a new `ShardEntry`
 * with one more node; `ReplaceReplica` swaps `out` for `into`.
 */
sealed class Action {
    abstract val shardId: Long

    /** Grow an under-replicated shard by adding [nodeId] to the set. */
    data class AddReplica(override val shardId: Long, val nodeId: Long) : Action()

    /** Swap a failing replica ([out]) for a healthy one ([into]). */
    data class ReplaceReplica(
        override val shardId: Long,
        val out: Long,
        val into: Long,
    ) : Action() {
        init {
            require(out != into) { "replace action on shard $shardId has out == into == $out" }
        }
    }

    /**
     * Apply this action to [shard] and return the resulting replica
     * set. The engine uses this to serialise the next `ShardEntry`
     * without re-deriving the replica-set update per action kind.
     */
    fun apply(shard: ShardEntry): ShardEntry = when (this) {
        is AddReplica -> shard.copy(replicas = shard.replicas + nodeId)
        is ReplaceReplica -> {
            val replicas = shard.replicas.map { if (it == out) into else it }
            val leader = if (shard.leader == out) into else shard.leader
            shard.copy(replicas = replicas, leader = leader)
        }
    }
}
