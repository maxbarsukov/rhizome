package io.rhizome.orchestrator.registry

import kotlinx.serialization.SerialName
import kotlinx.serialization.Serializable

/**
 * Shared shapes for the orchestrator's view of cluster state. Mirrors
 * the `NodeEntry` / `ShardEntry` records the Rust node serialises into
 * etcd under `/rhizome/nodes/<id>` and `/rhizome/shards/<id>`.
 *
 * The orchestrator and the nodes must agree on these wire shapes - the
 * field names and JSON encoding are the contract, not the types. Any
 * change here also needs a change in `crates/rhizome-node/src/registry.rs`.
 */

/** Addresses a node advertises to the cluster. */
@Serializable
data class NodeEntry(
    val id: Long,
    @SerialName("client_addr") val clientAddr: String,
    @SerialName("peer_addr") val peerAddr: String,
)

/** Replica set for a single shard. */
@Serializable
data class ShardEntry(
    val id: Long,
    val replicas: List<Long>,
    val leader: Long? = null,
) {
    init {
        require(replicas.toSet().size == replicas.size) {
            "shard $id has duplicate replicas: $replicas"
        }
        if (leader != null) {
            require(leader in replicas) {
                "shard $id leader=$leader not in replica set $replicas"
            }
        }
    }
}

/** etcd keyspace constants - single source of truth across impls. */
object Keyspace {
    const val NODES_PREFIX: String = "/rhizome/nodes/"
    const val SHARDS_PREFIX: String = "/rhizome/shards/"

    fun nodeKey(id: Long): String = "$NODES_PREFIX$id"
    fun shardKey(id: Long): String = "$SHARDS_PREFIX$id"
}
