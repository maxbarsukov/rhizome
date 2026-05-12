package io.rhizome.orchestrator.registry

import kotlinx.coroutines.flow.Flow
import kotlinx.coroutines.flow.MutableSharedFlow
import kotlinx.coroutines.flow.asSharedFlow
import kotlinx.coroutines.sync.Mutex
import kotlinx.coroutines.sync.withLock

/** Authoritative shard placement. Writes are single-owner (orchestrator); reads are public. */
interface ShardRegistry {
    suspend fun list(): List<ShardEntry>

    suspend fun put(entry: ShardEntry)

    suspend fun delete(id: Long)

    fun watch(): Flow<List<ShardEntry>>

    suspend fun close() {}
}

/** In-memory impl for unit tests and single-process dev. */
class InMemoryShardRegistry : ShardRegistry {
    private val mutex = Mutex()
    private val shards = mutableMapOf<Long, ShardEntry>()
    private val changes = MutableSharedFlow<List<ShardEntry>>(
        replay = 1,
        extraBufferCapacity = 16,
    )

    init {
        changes.tryEmit(emptyList())
    }

    override suspend fun list(): List<ShardEntry> = mutex.withLock {
        shards.values.sortedBy { it.id }
    }

    override suspend fun put(entry: ShardEntry) {
        val snap = mutex.withLock {
            shards[entry.id] = entry
            shards.values.sortedBy { it.id }
        }
        changes.emit(snap)
    }

    override suspend fun delete(id: Long) {
        val snap = mutex.withLock {
            shards.remove(id)
            shards.values.sortedBy { it.id }
        }
        changes.emit(snap)
    }

    override fun watch(): Flow<List<ShardEntry>> = changes.asSharedFlow()
}
