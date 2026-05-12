package io.rhizome.orchestrator.deadlock

import com.google.protobuf.ByteString
import io.rhizome.orchestrator.metastore.MetastoreClient
import io.rhizome.orchestrator.metastore.MetastoreCodec
import io.rhizome.orchestrator.metastore.WaitSnapshotJson
import kotlinx.serialization.decodeFromString
import org.slf4j.LoggerFactory

/** Tests plug in GlobalWaitGraph; production plugs in MetastoreWaitGraphSource. */
interface WaitGraphSource {
    suspend fun merge(): MergedGraph
}

/**
 * Linearizable readPrefix over /control/deadlock/wait/, folded into a MergedGraph.
 * Malformed entries are skipped with a warn so one bad shard doesn't break the sweep.
 */
class MetastoreWaitGraphSource(
    private val client: MetastoreClient,
    private val prefix: String = WAIT_PREFIX,
) : WaitGraphSource {
    private val log = LoggerFactory.getLogger(MetastoreWaitGraphSource::class.java)

    override suspend fun merge(): MergedGraph {
        val entries = client.readPrefix(prefix, linearizable = true)
        val edges = mutableListOf<WaitEdge>()
        val costs = mutableMapOf<Long, TxCost>()
        val txShards = mutableMapOf<Long, MutableSet<Int>>()

        for (kv in entries) {
            val snap = decodeSnapshot(kv.key, kv.value.toStringUtf8()) ?: continue
            foldSnapshot(snap, edges, costs, txShards)
        }

        return MergedGraph(
            edges = edges,
            costs = costs,
            txShards = txShards.mapValues { it.value.toSet() },
        )
    }

    private fun decodeSnapshot(key: String, raw: String): WaitSnapshotJson? = try {
        MetastoreCodec.json.decodeFromString<WaitSnapshotJson>(raw)
    } catch (e: kotlinx.serialization.SerializationException) {
        log.warn("skipping malformed wait snapshot at {}: {}", key, e.message)
        null
    } catch (e: IllegalArgumentException) {
        log.warn("skipping malformed wait snapshot at {}: {}", key, e.message)
        null
    }

    private fun foldSnapshot(
        snap: WaitSnapshotJson,
        edges: MutableList<WaitEdge>,
        costs: MutableMap<Long, TxCost>,
        txShards: MutableMap<Long, MutableSet<Int>>,
    ) {
        val shardId = snap.shardId
        for (e in snap.edges) {
            edges.add(
                WaitEdge(
                    waiter = e.waiter,
                    holder = e.holder,
                    lockKey = ByteString.copyFrom(hexToBytes(e.lockKeyHex)),
                    recordedMs = snap.reportedAtMs,
                ),
            )
            txShards.getOrPut(e.waiter) { mutableSetOf() }.add(shardId)
            txShards.getOrPut(e.holder) { mutableSetOf() }.add(shardId)
        }
        for (c in snap.costs) {
            val prev = costs[c.txId]
            val merged = if (prev == null) {
                TxCost(opCount = c.opCount, startedMs = c.startedMs)
            } else {
                TxCost(
                    opCount = maxOf(prev.opCount, c.opCount),
                    startedMs = minOf(prev.startedMs, c.startedMs),
                )
            }
            costs[c.txId] = merged
            txShards.getOrPut(c.txId) { mutableSetOf() }.add(shardId)
        }
    }

    companion object {
        const val WAIT_PREFIX: String = "/control/deadlock/wait/"
    }
}

internal fun hexToBytes(hex: String): ByteArray {
    if (hex.isEmpty()) return ByteArray(0)
    require(hex.length % 2 == 0) { "hex length must be even: ${hex.length}" }
    return ByteArray(hex.length / 2) { i ->
        val hi = Character.digit(hex[i * 2], HEX_RADIX)
        val lo = Character.digit(hex[i * 2 + 1], HEX_RADIX)
        require(hi >= 0 && lo >= 0) { "non-hex char in $hex" }
        ((hi shl HEX_SHIFT) or lo).toByte()
    }
}

private const val HEX_RADIX = 16
private const val HEX_SHIFT = 4
