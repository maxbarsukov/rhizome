package io.rhizome.chrysalis

import kotlinx.coroutines.flow.Flow
import kotlinx.coroutines.flow.MutableSharedFlow
import kotlinx.coroutines.flow.asSharedFlow
import java.util.concurrent.atomic.AtomicReference

/**
 * Live view of the active schema document. Implementations must guarantee that
 * even a late watcher receives the currently-active document as its first element.
 */
interface SchemaRegistry : AutoCloseable {
    fun current(): SchemaDocument
    fun watch(): Flow<SchemaDocument>
}

/** In-memory implementation for tests, dev, and unit wiring. */
class InMemorySchemaRegistry(initial: SchemaDocument = SchemaDocument.EMPTY) : SchemaRegistry {
    private val cursor = AtomicReference(initial)
    private val changes = MutableSharedFlow<SchemaDocument>(replay = 1, extraBufferCapacity = 16)

    init {
        changes.tryEmit(initial)
    }

    fun set(doc: SchemaDocument) {
        cursor.set(doc)
        changes.tryEmit(doc)
    }

    override fun current(): SchemaDocument = cursor.get()

    override fun watch(): Flow<SchemaDocument> = changes.asSharedFlow()

    override fun close() = Unit
}
