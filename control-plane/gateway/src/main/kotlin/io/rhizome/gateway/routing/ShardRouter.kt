package io.rhizome.gateway.routing

import io.rhizome.proto.v1.RhizomeGrpc

/** Cause is preserved in the message so callers can pick a targeted gRPC status. */
class RoutingException(message: String) : RuntimeException(message)

/** Resolves vertex ids to leader stubs. Current rule: shard_id = vertex_id mod shardCount. */
class ShardRouter(
    private val view: ClusterView,
    private val pool: NodeClientPool,
    private val shardCount: Int,
) {
    init {
        require(shardCount > 0) { "shardCount must be positive, got $shardCount" }
    }

    // floorMod handles negative Long ids (vertex ids are unsigned on the wire).
    fun shardFor(vertexId: Long): Long = Math.floorMod(vertexId, shardCount.toLong())

    /** Throws RoutingException when topology is not yet known. */
    suspend fun route(vertexId: Long): Route {
        val shardId = shardFor(vertexId)
        val snap = view.snapshot()
        val shard = snap.shards[shardId]
            ?: throw RoutingException("shard $shardId not present in cluster view")
        val leader = shard.leader
            ?: throw RoutingException("shard $shardId has no elected leader")
        val node = snap.nodes[leader]
            ?: throw RoutingException("shard $shardId leader=$leader has no node entry")
        val stub = try {
            pool.stub(leader)
        } catch (e: IllegalStateException) {
            throw RoutingException("shard $shardId leader=$leader not registered in pool: ${e.message}")
        }
        val blockingStub = try {
            pool.blockingStub(leader)
        } catch (e: IllegalStateException) {
            throw RoutingException("shard $shardId leader=$leader not registered in pool: ${e.message}")
        }
        return Route(shardId, leader, node.clientAddr, stub, blockingStub)
    }

    data class Route(
        val shardId: Long,
        val leaderNodeId: Long,
        val leaderAddress: String,
        val stub: RhizomeGrpc.RhizomeFutureStub,
        val blockingStub: RhizomeGrpc.RhizomeBlockingStub,
    )
}
