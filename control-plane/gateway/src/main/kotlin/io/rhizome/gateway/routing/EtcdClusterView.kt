package io.rhizome.gateway.routing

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
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.sync.Mutex
import kotlinx.coroutines.sync.withLock
import kotlinx.serialization.json.Json
import org.slf4j.LoggerFactory
import java.nio.charset.StandardCharsets

/**
 * Jetcd-backed read-only ClusterView. Bootstraps node and shard maps from a range
 * read and keeps them fresh with two watch streams. Caller owns the jetcd Client.
 */
class EtcdClusterView private constructor(
    private val client: Client,
    private val scope: CoroutineScope,
    private val json: Json,
) : ClusterView {
    private val log = LoggerFactory.getLogger(EtcdClusterView::class.java)
    private val mutex = Mutex()
    private val nodes = mutableMapOf<Long, NodeEntry>()
    private val shards = mutableMapOf<Long, ShardEntry>()
    private val changes = MutableSharedFlow<ClusterSnapshot>(
        replay = 1,
        extraBufferCapacity = 16,
    )
    private var nodeWatcher: Watch.Watcher? = null
    private var shardWatcher: Watch.Watcher? = null

    override suspend fun snapshot(): ClusterSnapshot = mutex.withLock {
        ClusterSnapshot(nodes.toMap(), shards.toMap())
    }

    override fun watch(): Flow<ClusterSnapshot> = changes.asSharedFlow()

    override fun close() {
        nodeWatcher?.close()
        shardWatcher?.close()
        // Bridge from JVM shutdown hook (non-suspend). Scope only hosts watchers, cancel is fast.
        runBlocking { scope.cancel() }
    }

    private suspend fun bootstrap() {
        val nodeResp = client.kvClient
            .get(bytes(Keyspace.NODES_PREFIX), GetOption.builder().isPrefix(true).build())
            .await()
        val shardResp = client.kvClient
            .get(bytes(Keyspace.SHARDS_PREFIX), GetOption.builder().isPrefix(true).build())
            .await()
        mutex.withLock {
            for (kv in nodeResp.kvs) {
                decodeNode(kv.value.bytes)?.let { nodes[it.id] = it }
            }
            for (kv in shardResp.kvs) {
                decodeShard(kv.value.bytes)?.let { shards[it.id] = it }
            }
        }
        emitSnapshot()
    }

    private fun startWatchers() {
        val opts = WatchOption.builder().isPrefix(true).build()
        nodeWatcher = client.watchClient.watch(
            bytes(Keyspace.NODES_PREFIX),
            opts,
            { resp: WatchResponse -> scope.launch { onNodeWatch(resp) } },
            { err: Throwable -> log.error("etcd node watch failed", err) },
        )
        shardWatcher = client.watchClient.watch(
            bytes(Keyspace.SHARDS_PREFIX),
            opts,
            { resp: WatchResponse -> scope.launch { onShardWatch(resp) } },
            { err: Throwable -> log.error("etcd shard watch failed", err) },
        )
    }

    private suspend fun onNodeWatch(resp: WatchResponse) {
        var changed = false
        mutex.withLock {
            for (event in resp.events) {
                when (event.eventType) {
                    WatchEvent.EventType.PUT -> {
                        decodeNode(event.keyValue.value.bytes)?.let {
                            nodes[it.id] = it
                            changed = true
                        }
                    }
                    WatchEvent.EventType.DELETE -> {
                        val id = idFromKey(event.keyValue.key.bytes, Keyspace.NODES_PREFIX) ?: continue
                        if (nodes.remove(id) != null) changed = true
                    }
                    else -> { /* ignore */ }
                }
            }
        }
        if (changed) emitSnapshot()
    }

    private suspend fun onShardWatch(resp: WatchResponse) {
        var changed = false
        mutex.withLock {
            for (event in resp.events) {
                when (event.eventType) {
                    WatchEvent.EventType.PUT -> {
                        decodeShard(event.keyValue.value.bytes)?.let {
                            shards[it.id] = it
                            changed = true
                        }
                    }
                    WatchEvent.EventType.DELETE -> {
                        val id = idFromKey(event.keyValue.key.bytes, Keyspace.SHARDS_PREFIX) ?: continue
                        if (shards.remove(id) != null) changed = true
                    }
                    else -> { /* ignore */ }
                }
            }
        }
        if (changed) emitSnapshot()
    }

    private suspend fun emitSnapshot() {
        val snap = mutex.withLock { ClusterSnapshot(nodes.toMap(), shards.toMap()) }
        changes.emit(snap)
    }

    private fun decodeNode(bytes: ByteArray): NodeEntry? = try {
        json.decodeFromString(NodeEntry.serializer(), String(bytes, StandardCharsets.UTF_8))
    } catch (e: Exception) {
        log.warn("skipping malformed node entry: {}", e.message)
        null
    }

    private fun decodeShard(bytes: ByteArray): ShardEntry? = try {
        json.decodeFromString(ShardEntry.serializer(), String(bytes, StandardCharsets.UTF_8))
    } catch (e: Exception) {
        log.warn("skipping malformed shard entry: {}", e.message)
        null
    }

    private fun idFromKey(keyBytes: ByteArray, prefix: String): Long? {
        val s = String(keyBytes, StandardCharsets.UTF_8)
        if (!s.startsWith(prefix)) return null
        return s.removePrefix(prefix).toLongOrNull()
    }

    companion object {
        suspend fun open(
            client: Client,
            scope: CoroutineScope = CoroutineScope(SupervisorJob() + Dispatchers.IO),
            json: Json = RegistryJson,
        ): EtcdClusterView {
            val view = EtcdClusterView(client, scope, json)
            view.bootstrap()
            view.startWatchers()
            return view
        }
    }
}

internal fun bytes(s: String): ByteSequence =
    ByteSequence.from(s, StandardCharsets.UTF_8)
