package io.rhizome.gateway.routing

import kotlinx.serialization.SerialName
import kotlinx.serialization.Serializable

// Wire shapes under /rhizome/nodes/<id> and /rhizome/shards/<id>. JSON encoding
// is the contract the Rust node serialises against - keep it in sync.

@Serializable
data class NodeEntry(
    val id: Long,
    @SerialName("client_addr") val clientAddr: String,
    @SerialName("peer_addr") val peerAddr: String,
)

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

object Keyspace {
    const val NODES_PREFIX: String = "/rhizome/nodes/"
    const val SHARDS_PREFIX: String = "/rhizome/shards/"

    fun nodeKey(id: Long): String = "$NODES_PREFIX$id"
    fun shardKey(id: Long): String = "$SHARDS_PREFIX$id"
}
