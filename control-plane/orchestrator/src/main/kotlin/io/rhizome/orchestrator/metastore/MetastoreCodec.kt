package io.rhizome.orchestrator.metastore

import kotlinx.serialization.SerialName
import kotlinx.serialization.Serializable
import kotlinx.serialization.json.Json

// Byte-compatible JSON shapes for metastore state. Renames or wrappers must
// update both this file and the metastore-side codec.
object MetastoreCodec {
    val json = Json {
        ignoreUnknownKeys = true
        encodeDefaults = true
    }
}

@Serializable
data class LeaderLease(
    @SerialName("holder_id") val holderId: Long,
    @SerialName("expire_ms") val expireMs: Long,
)

@Serializable
data class WaitSnapshotJson(
    @SerialName("shard_id") val shardId: Int,
    val edges: List<WaitEdgeJson>,
    val costs: List<TxCostJson>,
    @SerialName("reported_at_ms") val reportedAtMs: Long,
    @SerialName("expire_ms") val expireMs: Long,
)

@Serializable
data class WaitEdgeJson(
    val waiter: Long,
    val holder: Long,
    @SerialName("lock_key_hex") val lockKeyHex: String,
)

@Serializable
data class TxCostJson(
    @SerialName("tx_id") val txId: Long,
    @SerialName("op_count") val opCount: Long,
    @SerialName("started_ms") val startedMs: Long,
)

@Serializable
data class RecentAbortJson(
    @SerialName("tx_id") val txId: Long,
    val cycle: List<Long>,
    @SerialName("chosen_at_ms") val chosenAtMs: Long,
    @SerialName("expire_ms") val expireMs: Long,
)
