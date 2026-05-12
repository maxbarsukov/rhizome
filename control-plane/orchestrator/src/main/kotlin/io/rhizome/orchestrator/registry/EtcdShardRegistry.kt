package io.rhizome.orchestrator.registry

import io.etcd.jetcd.ByteSequence
import io.etcd.jetcd.Client
import io.etcd.jetcd.Watch
import io.etcd.jetcd.options.GetOption
import io.etcd.jetcd.options.WatchOption
import io.etcd.jetcd.watch.WatchEvent
import io.etcd.jetcd.watch.WatchResponse
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.SupervisorJob
import kotlinx.coroutines.cancel
import kotlinx.coroutines.flow.Flow
import kotlinx.coroutines.flow.MutableSharedFlow
import kotlinx.coroutines.flow.asSharedFlow
import kotlinx.coroutines.future.await
import kotlinx.coroutines.launch
import kotlinx.coroutines.sync.Mutex
import kotlinx.coroutines.sync.withLock
import kotlinx.serialization.json.Json
import org.slf4j.LoggerFactory
import java.nio.charset.StandardCharsets

/**
 * jetcd-backed `ShardRegistry`. Same bootstrap-then-watch pattern as
 * [EtcdNodeRegistry]; extra put/delete surface because shard placement
 * is the orchestrator's write responsibility.
 */
class EtcdShardRegistry private constructor(
    private val client: Client,
    private val scope: CoroutineScope,
    private val json: Json,
) : ShardRegistry {
    private val log = LoggerFactory.getLogger(EtcdShardRegistry::class.java)
    private val mutex = Mutex()
    private val shards = mutableMapOf<Long, ShardEntry>()
    private val changes = MutableSharedFlow<List<ShardEntry>>(
        replay = 1,
        extraBufferCapacity = 16,
    )
    private var watcher: Watch.Watcher? = null

    override suspend fun list(): List<ShardEntry> = mutex.withLock {
        shards.values.sortedBy { it.id }
    }

    override suspend fun put(entry: ShardEntry) {
        val payload = json.encodeToString(ShardEntry.serializer(), entry)
        client.kvClient
            .put(bytes(Keyspace.shardKey(entry.id)), bytes(payload))
            .await()
        // The watch stream will also fire; updating the local mirror
        // eagerly means readers don't observe a put-then-stale read.
        mutex.withLock { shards[entry.id] = entry }
        emitSnapshot()
    }

    override suspend fun delete(id: Long) {
        client.kvClient.delete(bytes(Keyspace.shardKey(id))).await()
        mutex.withLock { shards.remove(id) }
        emitSnapshot()
    }

    override fun watch(): Flow<List<ShardEntry>> = changes.asSharedFlow()

    override suspend fun close() {
        watcher?.close()
        scope.cancel()
    }

    private suspend fun bootstrap() {
        val prefix = bytes(Keyspace.SHARDS_PREFIX)
        val resp = client.kvClient
            .get(prefix, GetOption.builder().isPrefix(true).build())
            .await()
        mutex.withLock {
            for (kv in resp.kvs) {
                val entry = decode(kv.value.bytes)
                if (entry != null) shards[entry.id] = entry
            }
        }
        emitSnapshot()
    }

    private fun startWatcher() {
        val prefix = bytes(Keyspace.SHARDS_PREFIX)
        val opts = WatchOption.builder().isPrefix(true).build()
        watcher = client.watchClient.watch(
            prefix,
            opts,
            { resp: WatchResponse -> scope.launch { onWatch(resp) } },
            { err: Throwable -> log.error("etcd shard watch failed", err) },
        )
    }

    private suspend fun onWatch(resp: WatchResponse) {
        var changed = false
        mutex.withLock {
            for (event in resp.events) {
                when (event.eventType) {
                    WatchEvent.EventType.PUT -> {
                        val entry = decode(event.keyValue.value.bytes)
                        if (entry != null) {
                            shards[entry.id] = entry
                            changed = true
                        }
                    }
                    WatchEvent.EventType.DELETE -> {
                        val id = idFromKey(event.keyValue.key.bytes) ?: continue
                        if (shards.remove(id) != null) changed = true
                    }
                    else -> { /* UNRECOGNIZED - ignore */ }
                }
            }
        }
        if (changed) emitSnapshot()
    }

    private suspend fun emitSnapshot() {
        val snap = mutex.withLock { shards.values.sortedBy { it.id } }
        changes.emit(snap)
    }

    private fun decode(bytes: ByteArray): ShardEntry? = try {
        json.decodeFromString(ShardEntry.serializer(), String(bytes, StandardCharsets.UTF_8))
    } catch (e: Exception) {
        log.warn("skipping malformed shard entry: {}", e.message)
        null
    }

    private fun idFromKey(keyBytes: ByteArray): Long? {
        val s = String(keyBytes, StandardCharsets.UTF_8)
        if (!s.startsWith(Keyspace.SHARDS_PREFIX)) return null
        return s.removePrefix(Keyspace.SHARDS_PREFIX).toLongOrNull()
    }

    companion object {
        suspend fun open(
            client: Client,
            scope: CoroutineScope = CoroutineScope(SupervisorJob() + Dispatchers.IO),
            json: Json = RegistryJson,
        ): EtcdShardRegistry {
            val reg = EtcdShardRegistry(client, scope, json)
            reg.bootstrap()
            reg.startWatcher()
            return reg
        }

        private fun bytes(s: String): ByteSequence =
            ByteSequence.from(s, StandardCharsets.UTF_8)
    }
}
