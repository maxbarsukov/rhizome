package io.rhizome.chrysalis

import kotlinx.coroutines.async
import kotlinx.coroutines.flow.take
import kotlinx.coroutines.flow.toList
import kotlinx.coroutines.test.runTest
import kotlinx.coroutines.yield
import kotlin.test.Test
import kotlin.test.assertEquals

class InMemorySchemaRegistryTest {
    private val v1 = SchemaDocument(
        version = 1,
        vertexTypes = listOf(VertexTypeSchema("user")),
    )
    private val v2 = SchemaDocument(
        version = 2,
        vertexTypes = listOf(
            VertexTypeSchema(
                name = "user",
                fields = listOf(FieldSchema("email", FieldType.STRING, required = true)),
            ),
        ),
    )

    @Test
    fun `current returns the seed before any updates`() {
        val reg = InMemorySchemaRegistry(v1)
        assertEquals(v1, reg.current())
    }

    @Test
    fun `set overwrites the cursor`() {
        val reg = InMemorySchemaRegistry(v1)
        reg.set(v2)
        assertEquals(v2, reg.current())
    }

    @Test
    fun `late subscriber still sees the initial document via replay`() = runTest {
        val reg = InMemorySchemaRegistry(v1)
        val first = reg.watch().take(1).toList().single()
        assertEquals(v1, first)
    }

    @Test
    fun `watch emits each set in order`() = runTest {
        val reg = InMemorySchemaRegistry(v1)
        val collected = async { reg.watch().take(3).toList() }
        yield()
        reg.set(v2)
        yield()
        reg.set(v1.copy(version = 3))
        val out = collected.await()
        assertEquals(listOf(1L, 2L, 3L), out.map { it.version })
    }
}
