package io.rhizome.chrysalis

import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith
import kotlin.test.assertNull
import kotlin.test.assertTrue

class SchemaTest {
    private val sample = SchemaDocument(
        version = 3,
        vertexTypes = listOf(
            VertexTypeSchema(
                name = "user",
                fields = listOf(
                    FieldSchema("email", FieldType.STRING, required = true),
                    FieldSchema("age", FieldType.INT),
                    FieldSchema("embedding", FieldType.VECTOR),
                ),
            ),
            VertexTypeSchema(name = "post"),
        ),
        edgeTypes = listOf(
            EdgeTypeSchema(
                name = "follows",
                fields = listOf(FieldSchema("since", FieldType.TIMESTAMP, required = true)),
            ),
        ),
    )

    @Test
    fun `round-trips through JSON without losing fields`() {
        val encoded = SchemaJson.encodeToString(SchemaDocument.serializer(), sample)
        val decoded = SchemaJson.decodeFromString(SchemaDocument.serializer(), encoded)
        assertEquals(sample, decoded)
    }

    @Test
    fun `tolerates unknown keys so old gateways can read newer documents`() {
        val future = """
            {"version":7,"vertexTypes":[],"edgeTypes":[],"futureKnob":"ignore me"}
        """.trimIndent()
        val decoded = SchemaJson.decodeFromString(SchemaDocument.serializer(), future)
        assertEquals(7L, decoded.version)
    }

    @Test
    fun `lookup by name returns null for unknown types`() {
        assertEquals("user", sample.vertexType("user")?.name)
        assertNull(sample.vertexType("ghost"))
        assertEquals("follows", sample.edgeType("follows")?.name)
        assertNull(sample.edgeType("rival"))
    }

    @Test
    fun `EMPTY is a valid document at version zero`() {
        assertEquals(0L, SchemaDocument.EMPTY.version)
        assertTrue(SchemaDocument.EMPTY.vertexTypes.isEmpty())
        assertTrue(SchemaDocument.EMPTY.edgeTypes.isEmpty())
    }

    @Test
    fun `negative version is rejected at construction`() {
        assertFailsWith<IllegalArgumentException> { SchemaDocument(version = -1) }
    }

    @Test
    fun `duplicate vertex type names are rejected`() {
        assertFailsWith<IllegalArgumentException> {
            SchemaDocument(
                version = 1,
                vertexTypes = listOf(VertexTypeSchema("user"), VertexTypeSchema("user")),
            )
        }
    }

    @Test
    fun `duplicate edge type names are rejected`() {
        assertFailsWith<IllegalArgumentException> {
            SchemaDocument(
                version = 1,
                edgeTypes = listOf(EdgeTypeSchema("follows"), EdgeTypeSchema("follows")),
            )
        }
    }

    @Test
    fun `duplicate field names within a type are rejected`() {
        assertFailsWith<IllegalArgumentException> {
            VertexTypeSchema(
                name = "user",
                fields = listOf(
                    FieldSchema("email", FieldType.STRING),
                    FieldSchema("email", FieldType.STRING_LIST),
                ),
            )
        }
    }

    @Test
    fun `blank names are rejected`() {
        assertFailsWith<IllegalArgumentException> { VertexTypeSchema(name = "") }
        assertFailsWith<IllegalArgumentException> { EdgeTypeSchema(name = " ") }
        assertFailsWith<IllegalArgumentException> { FieldSchema(name = "", FieldType.INT) }
    }
}
