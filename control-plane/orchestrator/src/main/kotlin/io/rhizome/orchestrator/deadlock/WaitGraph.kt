package io.rhizome.orchestrator.deadlock

import com.google.protobuf.ByteString
import kotlinx.coroutines.sync.Mutex
import kotlinx.coroutines.sync.withLock

/** Per-shard wait-for snapshot. Mirrors the ReportWaits proto payload. */
data class ShardSnapshot(
    val shardId: Int,
    val epochMs: Long,
    val edges: List<WaitEdge>,
    val costs: Map<Long, TxCost>,
)

/** `waiter` is blocked by `holder`; [lockKey] is the resource (diagnostic). */
data class WaitEdge(
    val waiter: Long,
    val holder: Long,
    val lockKey: ByteString,
    val recordedMs: Long,
)

/** Inputs to the victim heuristic (minimise opCount * age). */
data class TxCost(
    val opCount: Long,
    val startedMs: Long,
)

data class MergedGraph(
    val edges: List<WaitEdge>,
    val costs: Map<Long, TxCost>,
    /** Shards that reported each tx; used to fan out Abort. */
    val txShards: Map<Long, Set<Int>>,
)

/**
 * Per-shard snapshot store. Each ReportWaits replaces the entry atomically;
 * missed ticks self-heal on the next push.
 */
class GlobalWaitGraph : WaitGraphSource {
    private val mutex = Mutex()
    private val snapshots = mutableMapOf<Int, ShardSnapshot>()

    suspend fun ingest(snapshot: ShardSnapshot) {
        mutex.withLock {
            snapshots[snapshot.shardId] = snapshot
        }
    }

    suspend fun forget(shardId: Int) {
        mutex.withLock {
            snapshots.remove(shardId)
        }
    }

    suspend fun reportedShards(): Set<Int> = mutex.withLock { snapshots.keys.toSet() }

    /** Union edges; merge costs by max opCount, min startedMs (tie-break for clock skew). */
    override suspend fun merge(): MergedGraph = mutex.withLock {
        val edges = mutableListOf<WaitEdge>()
        val costs = mutableMapOf<Long, TxCost>()
        val txShards = mutableMapOf<Long, MutableSet<Int>>()
        for ((shardId, snap) in snapshots) {
            edges.addAll(snap.edges)
            for (e in snap.edges) {
                txShards.getOrPut(e.waiter) { mutableSetOf() }.add(shardId)
                txShards.getOrPut(e.holder) { mutableSetOf() }.add(shardId)
            }
            for ((txId, cost) in snap.costs) {
                val prev = costs[txId]
                costs[txId] = if (prev == null) {
                    cost
                } else {
                    TxCost(
                        opCount = maxOf(prev.opCount, cost.opCount),
                        startedMs = minOf(prev.startedMs, cost.startedMs),
                    )
                }
                txShards.getOrPut(txId) { mutableSetOf() }.add(shardId)
            }
        }
        MergedGraph(
            edges = edges,
            costs = costs,
            txShards = txShards.mapValues { it.value.toSet() },
        )
    }
}
