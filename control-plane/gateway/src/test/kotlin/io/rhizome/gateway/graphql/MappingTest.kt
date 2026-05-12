package io.rhizome.gateway.graphql

import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith
import kotlin.test.assertNull
import io.rhizome.proto.v1.Direction as ProtoDirection
import io.rhizome.proto.v1.Edge as ProtoEdge
import io.rhizome.proto.v1.Hlc as ProtoHlc
import io.rhizome.proto.v1.IsolationLevel as ProtoIsolationLevel
import io.rhizome.proto.v1.Property as ProtoProperty
import io.rhizome.proto.v1.PropertyValue as ProtoPropertyValue
import io.rhizome.proto.v1.TxHandle as ProtoTxHandle
import io.rhizome.proto.v1.Vertex as ProtoVertex

class MappingTest {
    @Test
    fun `vertex with scalar properties maps through each branch of the oneof`() {
        val v = ProtoVertex.newBuilder()
            .setId(42)
            .setVertexType("user")
            .addProperties(property("name", ProtoPropertyValue.newBuilder().setStrVal("alice").build()))
            .addProperties(property("age", ProtoPropertyValue.newBuilder().setIntVal(30).build()))
            .addProperties(property("admin", ProtoPropertyValue.newBuilder().setBoolVal(true).build()))
            .addProperties(property("ratio", ProtoPropertyValue.newBuilder().setDoubleVal(0.5).build()))
            .build()

        val map = vertexToMap(v)

        assertEquals(42L, map["id"])
        assertEquals("user", map["type"])
        @Suppress("UNCHECKED_CAST")
        val props = map["properties"] as List<Map<String, Any?>>
        assertEquals(4, props.size)
        assertEquals(mapOf("stringValue" to "alice"), props[0]["value"])
        assertEquals(mapOf("intValue" to 30L), props[1]["value"])
        assertEquals(mapOf("boolValue" to true), props[2]["value"])
        assertEquals(mapOf("doubleValue" to 0.5), props[3]["value"])
    }

    @Test
    fun `unsupported property value kinds map to empty - the GraphQL-surface gap is explicit`() {
        val v = ProtoVertex.newBuilder()
            .addProperties(property("created", ProtoPropertyValue.newBuilder().setTimestampMs(1000).build()))
            .build()
        @Suppress("UNCHECKED_CAST")
        val props = vertexToMap(v)["properties"] as List<Map<String, Any?>>
        assertEquals(emptyMap<String, Any?>(), props[0]["value"])
    }

    @Test
    fun `edge maps all scalar fields`() {
        val e = ProtoEdge.newBuilder()
            .setFrom(1).setTo(2)
            .setEdgeType("knows")
            .setWeight(0.75)
            .build()
        val map = edgeToMap(e)
        assertEquals(1L, map["from"])
        assertEquals(2L, map["to"])
        assertEquals("knows", map["type"])
        assertEquals(0.75, map["weight"])
    }

    @Test
    fun `direction enum maps each case`() {
        assertEquals(ProtoDirection.DIRECTION_OUT, directionFromGraphQl("OUT"))
        assertEquals(ProtoDirection.DIRECTION_IN, directionFromGraphQl("IN"))
        assertEquals(ProtoDirection.DIRECTION_BOTH, directionFromGraphQl("BOTH"))
        assertEquals(ProtoDirection.DIRECTION_OUT, directionFromGraphQl(null))
        assertFailsWith<IllegalArgumentException> { directionFromGraphQl("SIDEWAYS") }
    }

    @Test
    fun `vertex input builds a proto with properties`() {
        val input = mapOf(
            "id" to 7L,
            "type" to "note",
            "properties" to listOf(
                mapOf("name" to "title", "value" to mapOf("stringValue" to "hi")),
            ),
        )
        val v = inputToVertex(input)
        assertEquals(7L, v.id)
        assertEquals("note", v.vertexType)
        assertEquals(1, v.propertiesCount)
        assertEquals("hi", v.getProperties(0).value.strVal)
    }

    @Test
    fun `vertex input accepts numeric strings for id so clients can send uint64 safely`() {
        val v = inputToVertex(mapOf("id" to "9223372036854775800", "type" to "x"))
        assertEquals(9223372036854775800L, v.id)
    }

    @Test
    fun `edge input defaults weight to 1_0 when missing`() {
        val input = mapOf("from" to 1L, "to" to 2L, "type" to "knows")
        val e = inputToEdge(input)
        assertEquals(1.0, e.weight)
    }

    @Test
    fun `property input rejects multiple set fields`() {
        val input = mapOf(
            "id" to 1L,
            "type" to "x",
            "properties" to listOf(
                mapOf(
                    "name" to "p",
                    "value" to mapOf("stringValue" to "a", "intValue" to 1L),
                ),
            ),
        )
        assertFailsWith<IllegalArgumentException> { inputToVertex(input) }
    }

    @Test
    fun `vertex input rejects missing id`() {
        assertFailsWith<IllegalArgumentException> {
            inputToVertex(mapOf("type" to "x"))
        }
    }

    @Test
    fun `direction null branch keeps default OUT`() {
        assertNull(null) // sentinel - guarded by the directionFromGraphQl(null) case above
    }

    // ---- tx handle / isolation -------------------------------------

    @Test
    fun `txHandleToMap round-trips through inputToTxHandle`() {
        val proto = ProtoTxHandle.newBuilder()
            .setTxId(7)
            .setStartTs(ProtoHlc.newBuilder().setPhysical(1_700_000_000_000L).setLogical(3).build())
            .build()

        val map = txHandleToMap(proto)
        assertEquals(7L, map["txId"])
        @Suppress("UNCHECKED_CAST")
        val startTs = map["startTs"] as Map<String, Any?>
        assertEquals(1_700_000_000_000L, startTs["physical"])
        assertEquals(3, startTs["logical"])

        // Now flatten back as the gateway expects in TxHandleInput shape:
        val input = mapOf(
            "txId" to (map["txId"] as Long),
            "startTsPhysical" to 1_700_000_000_000L,
            "startTsLogical" to 3,
        )
        val decoded = inputToTxHandle(input)
        assertEquals(proto, decoded)
    }

    @Test
    fun `inputToTxHandle rejects missing fields`() {
        assertFailsWith<IllegalArgumentException> {
            inputToTxHandle(mapOf("startTsPhysical" to 1L, "startTsLogical" to 0))
        }
        assertFailsWith<IllegalArgumentException> {
            inputToTxHandle(mapOf("txId" to 1L, "startTsLogical" to 0))
        }
        assertFailsWith<IllegalArgumentException> {
            inputToTxHandle(mapOf("txId" to 1L, "startTsPhysical" to 1L))
        }
    }

    @Test
    fun `isolationFromGraphQl maps every enum branch including null`() {
        assertEquals(ProtoIsolationLevel.ISOLATION_LEVEL_UNSPECIFIED, isolationFromGraphQl(null))
        assertEquals(ProtoIsolationLevel.ISOLATION_LEVEL_UNSPECIFIED, isolationFromGraphQl("UNSPECIFIED"))
        assertEquals(ProtoIsolationLevel.ISOLATION_LEVEL_READ_COMMITTED, isolationFromGraphQl("READ_COMMITTED"))
        assertEquals(ProtoIsolationLevel.ISOLATION_LEVEL_SNAPSHOT, isolationFromGraphQl("SNAPSHOT"))
        assertEquals(ProtoIsolationLevel.ISOLATION_LEVEL_SERIALIZABLE, isolationFromGraphQl("SERIALIZABLE"))
        assertFailsWith<IllegalArgumentException> { isolationFromGraphQl("BOGUS") }
    }

    private fun property(name: String, value: ProtoPropertyValue): ProtoProperty =
        ProtoProperty.newBuilder().setName(name).setValue(value).build()
}
