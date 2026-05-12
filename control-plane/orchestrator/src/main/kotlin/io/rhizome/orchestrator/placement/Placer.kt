package io.rhizome.orchestrator.placement

/**
 * Chooses which nodes host a shard's replicas. Today this is a
 * deterministic round-robin; semantic placers (Leiden, HDBSCAN,
 * digital-twin scored) swap in without changing this contract.
 *
 * Two shapes of placement we care about right now:
 *
 *  * `place` - fresh shard, no prior assignment. Pick `replicationFactor`
 *    nodes from the healthy set.
 *  * `replace` - an existing replica went away, choose a replacement that
 *    is not already in the replica set.
 *
 * Both operations are pure - the orchestrator is responsible for wrapping
 * the decision in a `ShardEntry` put to etcd and dispatching the
 * corresponding control-plane RPC.
 */
interface Placer {
    /**
     * Pick a replica set for [shardId]. The first element is the initial
     * leader (semantics: single-group Raft elects its own leader eventually,
     * but we hint one to avoid an immediate campaign).
     *
     * Throws `IllegalArgumentException` if fewer than [replicationFactor]
     * nodes are available - the caller decides whether to fail the command
     * or run under-replicated.
     */
    fun place(shardId: Long, healthyNodes: List<Long>, replicationFactor: Int): List<Long>

    /**
     * Pick a replacement node for a failed replica of [shardId]. Returns
     * `null` if every healthy node is already in [currentReplicas] - in
     * that case the shard stays under-replicated until a new node joins.
     */
    fun replace(shardId: Long, currentReplicas: List<Long>, healthyNodes: List<Long>): Long?
}

/**
 * Deterministic round-robin placer. Sorts the healthy node ids and picks
 * a contiguous window of size `replicationFactor` starting at
 * `shardId mod |nodes|`.
 *
 * Why deterministic and stateless: two orchestrators (or an orchestrator
 * that just restarted) must agree on placement for the same input; a
 * stateful counter would drift. The scheme also gives an even
 * distribution across nodes as long as `shardId` is dense - which it
 * is today because shard ids are allocated `0..N_SHARDS-1` from the
 * bootstrap sequencer.
 */
class RoundRobinPlacer : Placer {
    override fun place(shardId: Long, healthyNodes: List<Long>, replicationFactor: Int): List<Long> {
        require(replicationFactor > 0) { "replicationFactor must be positive, got $replicationFactor" }
        require(healthyNodes.size >= replicationFactor) {
            "only ${healthyNodes.size} healthy node(s), need $replicationFactor for shard $shardId"
        }
        val sorted = healthyNodes.sorted()
        val start = Math.floorMod(shardId, sorted.size.toLong()).toInt()
        return List(replicationFactor) { sorted[(start + it) % sorted.size] }
    }

    override fun replace(shardId: Long, currentReplicas: List<Long>, healthyNodes: List<Long>): Long? {
        require(shardId >= 0) { "shardId must be non-negative, got $shardId" }
        val existing = currentReplicas.toSet()
        // Pick the lowest-id node not already in the set - deterministic
        // and cheap. Future placers can prefer balance or locality.
        return healthyNodes.sorted().firstOrNull { it !in existing }
    }
}
