package io.rhizome.orchestrator.registry

import kotlinx.coroutines.flow.Flow
import kotlinx.coroutines.flow.MutableSharedFlow
import kotlinx.coroutines.flow.SharedFlow
import kotlinx.coroutines.flow.asSharedFlow
import kotlinx.coroutines.sync.Mutex
import kotlinx.coroutines.sync.withLock

/**
 * Live view of cluster nodes. `watch()` emits the current snapshot on subscribe
 * then on every change, and never completes until the registry is closed.
 */
interface NodeRegistry {
    suspend fun snapshot(): List<NodeEntry>
    fun watch(): Flow<List<NodeEntry>>
    suspend fun close() {}
}

/** In-memory NodeRegistry for tests and single-process dev runs. */
class InMemoryNodeRegistry : NodeRegistry {
    private val mutex = Mutex()
    private val nodes = mutableMapOf<Long, NodeEntry>()
    private val changes = MutableSharedFlow<List<NodeEntry>>(
        replay = 1,
        extraBufferCapacity = 16,
    )

    init {
        // Seed replay so late subscribers don't block.
        changes.tryEmit(emptyList())
    }

    suspend fun put(entry: NodeEntry) {
        val snap = mutex.withLock {
            nodes[entry.id] = entry
            nodes.values.sortedBy { it.id }
        }
        changes.emit(snap)
    }

    suspend fun remove(id: Long) {
        val snap = mutex.withLock {
            nodes.remove(id)
            nodes.values.sortedBy { it.id }
        }
        changes.emit(snap)
    }

    override suspend fun snapshot(): List<NodeEntry> = mutex.withLock {
        nodes.values.sortedBy { it.id }
    }

    override fun watch(): SharedFlow<List<NodeEntry>> = changes.asSharedFlow()
}
