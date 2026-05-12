package io.rhizome.gateway.routing

import kotlinx.coroutines.flow.Flow
import kotlinx.coroutines.flow.MutableSharedFlow
import kotlinx.coroutines.flow.asSharedFlow
import kotlinx.coroutines.sync.Mutex
import kotlinx.coroutines.sync.withLock

/** Joint snapshot of nodes (id -> address) and shards (id -> replica set + leader). */
data class ClusterSnapshot(
    val nodes: Map<Long, NodeEntry>,
    val shards: Map<Long, ShardEntry>,
) {
    companion object {
        val EMPTY: ClusterSnapshot = ClusterSnapshot(emptyMap(), emptyMap())
    }
}

interface ClusterView : AutoCloseable {
    suspend fun snapshot(): ClusterSnapshot
    fun watch(): Flow<ClusterSnapshot>
}

/** In-memory ClusterView for tests and `--no-etcd` smoke runs. */
class InMemoryClusterView(
    initialNodes: Map<Long, NodeEntry> = emptyMap(),
    initialShards: Map<Long, ShardEntry> = emptyMap(),
) : ClusterView {
    private val mutex = Mutex()
    private val nodes = initialNodes.toMutableMap()
    private val shards = initialShards.toMutableMap()
    private val changes = MutableSharedFlow<ClusterSnapshot>(
        replay = 1,
        extraBufferCapacity = 16,
    )

    init {
        // Seed the replay=1 buffer so late subscribers don't block.
        changes.tryEmit(ClusterSnapshot(nodes.toMap(), shards.toMap()))
    }

    override suspend fun snapshot(): ClusterSnapshot = mutex.withLock {
        ClusterSnapshot(nodes.toMap(), shards.toMap())
    }

    override fun watch(): Flow<ClusterSnapshot> = changes.asSharedFlow()

    suspend fun putNode(entry: NodeEntry) {
        mutex.withLock { nodes[entry.id] = entry }
        emitSnapshot()
    }

    suspend fun removeNode(id: Long) {
        val changed = mutex.withLock { nodes.remove(id) != null }
        if (changed) emitSnapshot()
    }

    suspend fun putShard(entry: ShardEntry) {
        mutex.withLock { shards[entry.id] = entry }
        emitSnapshot()
    }

    suspend fun removeShard(id: Long) {
        val changed = mutex.withLock { shards.remove(id) != null }
        if (changed) emitSnapshot()
    }

    override fun close() = Unit

    private suspend fun emitSnapshot() {
        val snap = mutex.withLock { ClusterSnapshot(nodes.toMap(), shards.toMap()) }
        changes.emit(snap)
    }
}
