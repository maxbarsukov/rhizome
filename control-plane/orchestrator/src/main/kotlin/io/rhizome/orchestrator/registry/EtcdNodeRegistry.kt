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
 * jetcd-backed NodeRegistry. Local mirror seeded from a range read and kept fresh
 * by a watch stream. Caller owns the jetcd Client; this class owns scope + watcher.
 */
class EtcdNodeRegistry private constructor(
    private val client: Client,
    private val scope: CoroutineScope,
    private val json: Json,
) : NodeRegistry {
    private val log = LoggerFactory.getLogger(EtcdNodeRegistry::class.java)
    private val mutex = Mutex()
    private val nodes = mutableMapOf<Long, NodeEntry>()
    private val changes = MutableSharedFlow<List<NodeEntry>>(
        replay = 1,
        extraBufferCapacity = 16,
    )
    private var watcher: Watch.Watcher? = null

    override suspend fun snapshot(): List<NodeEntry> = mutex.withLock {
        nodes.values.sortedBy { it.id }
    }

    override fun watch(): Flow<List<NodeEntry>> = changes.asSharedFlow()

    override suspend fun close() {
        watcher?.close()
        scope.cancel()
    }

    private suspend fun bootstrap() {
        val prefix = bytes(Keyspace.NODES_PREFIX)
        val resp = client.kvClient
            .get(prefix, GetOption.builder().isPrefix(true).build())
            .await()
        mutex.withLock {
            for (kv in resp.kvs) {
                val entry = decode(kv.value.bytes)
                if (entry != null) nodes[entry.id] = entry
            }
        }
        emitSnapshot()
    }

    private fun startWatcher() {
        val prefix = bytes(Keyspace.NODES_PREFIX)
        val opts = WatchOption.builder().isPrefix(true).build()
        watcher = client.watchClient.watch(
            prefix,
            opts,
            { resp: WatchResponse -> scope.launch { onWatch(resp) } },
            { err: Throwable -> log.error("etcd node watch failed", err) },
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
                            nodes[entry.id] = entry
                            changed = true
                        }
                    }
                    WatchEvent.EventType.DELETE -> {
                        val id = idFromKey(event.keyValue.key.bytes) ?: continue
                        if (nodes.remove(id) != null) changed = true
                    }
                    else -> { /* UNRECOGNIZED - ignore */ }
                }
            }
        }
        if (changed) emitSnapshot()
    }

    private suspend fun emitSnapshot() {
        val snap = mutex.withLock { nodes.values.sortedBy { it.id } }
        changes.emit(snap)
    }

    private fun decode(bytes: ByteArray): NodeEntry? = try {
        json.decodeFromString(NodeEntry.serializer(), String(bytes, StandardCharsets.UTF_8))
    } catch (e: Exception) {
        log.warn("skipping malformed node entry: {}", e.message)
        null
    }

    private fun idFromKey(keyBytes: ByteArray): Long? {
        val s = String(keyBytes, StandardCharsets.UTF_8)
        if (!s.startsWith(Keyspace.NODES_PREFIX)) return null
        return s.removePrefix(Keyspace.NODES_PREFIX).toLongOrNull()
    }

    companion object {
        /** Initial range read + start watcher; [scope] is cancelled by [close]. */
        suspend fun open(
            client: Client,
            scope: CoroutineScope = CoroutineScope(SupervisorJob() + Dispatchers.IO),
            json: Json = RegistryJson,
        ): EtcdNodeRegistry {
            val reg = EtcdNodeRegistry(client, scope, json)
            reg.bootstrap()
            reg.startWatcher()
            return reg
        }
    }
}

internal fun bytes(s: String): ByteSequence =
    ByteSequence.from(s, StandardCharsets.UTF_8)
