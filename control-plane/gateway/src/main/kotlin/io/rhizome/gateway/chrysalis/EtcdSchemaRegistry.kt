package io.rhizome.gateway.chrysalis

import io.etcd.jetcd.ByteSequence
import io.etcd.jetcd.Client
import io.etcd.jetcd.Watch
import io.etcd.jetcd.kv.PutResponse
import io.etcd.jetcd.watch.WatchEvent
import io.etcd.jetcd.watch.WatchResponse
import io.rhizome.chrysalis.SchemaDocument
import io.rhizome.chrysalis.SchemaJson
import io.rhizome.chrysalis.SchemaRegistry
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
import kotlinx.serialization.Serializable
import kotlinx.serialization.builtins.ListSerializer
import kotlinx.serialization.builtins.serializer
import kotlinx.serialization.json.Json
import org.slf4j.LoggerFactory
import java.nio.charset.StandardCharsets
import java.util.concurrent.atomic.AtomicReference

/**
 * Etcd-backed [SchemaRegistry] over the versioned layout:
 *
 *   /rhizome/schema/current               -> {"version": <v>} pointer
 *   /rhizome/schema/versions/<v>          -> SchemaDocument JSON
 *   /rhizome/schema/versions/<v>/parents  -> [<parent_v>, ...] JSON array
 *
 * The watcher subscribes to the pointer key; rolls flip the pointer
 * after the version blob is uploaded, so reacting to the PUT always
 * finds the target blob already in place.
 */
class EtcdSchemaRegistry private constructor(
    private val client: Client,
    private val scope: CoroutineScope,
    private val json: Json,
) : SchemaRegistry {
    private val log = LoggerFactory.getLogger(EtcdSchemaRegistry::class.java)
    private val cursor = AtomicReference(SchemaDocument.EMPTY)
    private val changes = MutableSharedFlow<SchemaDocument>(
        replay = 1,
        extraBufferCapacity = 16,
    )
    private var watcher: Watch.Watcher? = null

    override fun current(): SchemaDocument = cursor.get()

    override fun watch(): Flow<SchemaDocument> = changes.asSharedFlow()

    override fun close() {
        watcher?.close()
        runBlocking { scope.cancel() }
    }

    private suspend fun bootstrap() {
        val doc = resolveCurrent() ?: SchemaDocument.EMPTY
        cursor.set(doc)
        changes.emit(doc)
    }

    private fun startWatcher() {
        watcher = client.watchClient.watch(
            bytes(CURRENT_KEY),
            { resp: WatchResponse -> scope.launch { onWatch(resp) } },
            { err: Throwable -> log.error("etcd schema watch failed", err) },
        )
    }

    private suspend fun onWatch(resp: WatchResponse) {
        for (event in resp.events) {
            when (event.eventType) {
                WatchEvent.EventType.PUT -> {
                    val doc = resolveCurrent() ?: continue
                    cursor.set(doc)
                    changes.emit(doc)
                }
                WatchEvent.EventType.DELETE -> {
                    cursor.set(SchemaDocument.EMPTY)
                    changes.emit(SchemaDocument.EMPTY)
                }
                else -> Unit // jetcd only emits PUT/DELETE
            }
        }
    }

    /** Read `/current`, follow to `versions/<v>`, decode. `null` on any miss. */
    private suspend fun resolveCurrent(): SchemaDocument? {
        val pointerBytes = client.kvClient.get(bytes(CURRENT_KEY)).await()
            .kvs.firstOrNull()?.value?.bytes ?: return null
        val pointer = decodePointer(pointerBytes) ?: return null
        val docBytes = client.kvClient.get(bytes(versionKey(pointer.version))).await()
            .kvs.firstOrNull()?.value?.bytes ?: return null
        return decodeDoc(docBytes)
    }

    private fun decodePointer(raw: ByteArray): Pointer? = try {
        json.decodeFromString(Pointer.serializer(), String(raw, StandardCharsets.UTF_8))
    } catch (e: Exception) {
        log.warn("skipping malformed schema pointer: {}", e.message)
        null
    }

    private fun decodeDoc(raw: ByteArray): SchemaDocument? = try {
        json.decodeFromString(SchemaDocument.serializer(), String(raw, StandardCharsets.UTF_8))
    } catch (e: Exception) {
        log.warn("skipping malformed schema document: {}", e.message)
        null
    }

    /**
     * Publish a new schema version and flip `current` to it. Write order is
     * blob -> parents -> pointer so any watcher reacting to the pointer flip
     * always finds the blob already present. [parents] is the version DAG
     * (empty for genesis, multiple for a merge).
     */
    suspend fun publish(doc: SchemaDocument, parents: List<Long> = emptyList()): PutResponse {
        val docJson = json.encodeToString(SchemaDocument.serializer(), doc)
        val parentsJson = json.encodeToString(parentsSerializer, parents)
        val pointerJson = json.encodeToString(Pointer.serializer(), Pointer(doc.version))
        client.kvClient.put(bytes(versionKey(doc.version)), bytes(docJson)).await()
        client.kvClient.put(bytes(parentsKey(doc.version)), bytes(parentsJson)).await()
        return client.kvClient.put(bytes(CURRENT_KEY), bytes(pointerJson)).await()
    }

    /**
     * Roll `current` back to an already-published version. Pure pointer flip;
     * no rewrite, no new version. Throws if `/versions/<toVersion>` is absent.
     */
    suspend fun rollback(toVersion: Long): PutResponse {
        require(toVersion >= 0) { "version must be non-negative (got $toVersion)" }
        val exists = client.kvClient.get(bytes(versionKey(toVersion))).await()
            .kvs.firstOrNull() != null
        check(exists) { "cannot roll back: /versions/$toVersion not found" }
        val pointerJson = json.encodeToString(Pointer.serializer(), Pointer(toVersion))
        return client.kvClient.put(bytes(CURRENT_KEY), bytes(pointerJson)).await()
    }

    @Serializable
    private data class Pointer(val version: Long)

    companion object {
        const val CURRENT_KEY: String = "/rhizome/schema/current"
        const val VERSIONS_PREFIX: String = "/rhizome/schema/versions/"

        fun versionKey(v: Long): String = "$VERSIONS_PREFIX$v"
        fun parentsKey(v: Long): String = "$VERSIONS_PREFIX$v/parents"

        private val parentsSerializer = ListSerializer(Long.serializer())

        suspend fun open(
            client: Client,
            scope: CoroutineScope = CoroutineScope(SupervisorJob() + Dispatchers.IO),
            json: Json = SchemaJson,
        ): EtcdSchemaRegistry {
            val reg = EtcdSchemaRegistry(client, scope, json)
            reg.bootstrap()
            reg.startWatcher()
            return reg
        }
    }
}

private fun bytes(s: String): ByteSequence =
    ByteSequence.from(s, StandardCharsets.UTF_8)
