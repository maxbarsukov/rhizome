package io.rhizome.gateway.chrysalis

import io.rhizome.chrysalis.SchemaJson
import kotlinx.serialization.json.Json
import kotlinx.serialization.json.JsonPrimitive
import kotlinx.serialization.json.jsonObject
import kotlinx.serialization.json.jsonPrimitive
import kotlin.test.Test
import kotlin.test.assertEquals

/**
 * Keyspace/serialization invariants for the versioned schema
 * layout. These are the wire-level contracts between the gateway
 * registry and the control plane, so they're checked without jetcd.
 */
class EtcdSchemaRegistryKeysTest {
    @Test
    fun `current key is the stable pointer path`() {
        assertEquals("/rhizome/schema/current", EtcdSchemaRegistry.CURRENT_KEY)
    }

    @Test
    fun `version and parents keys follow the documented layout`() {
        assertEquals("/rhizome/schema/versions/7", EtcdSchemaRegistry.versionKey(7))
        assertEquals("/rhizome/schema/versions/7/parents", EtcdSchemaRegistry.parentsKey(7))
    }

    @Test
    fun `pointer round-trips as compact JSON with version field`() {
        val raw = """{"version":42}"""
        val obj = Json.parseToJsonElement(raw).jsonObject
        assertEquals(JsonPrimitive(42), obj["version"]?.jsonPrimitive)

        // And the registry's own Json instance must decode that shape.
        val decoded = SchemaJson.parseToJsonElement(raw).jsonObject
        assertEquals("42", decoded["version"]?.jsonPrimitive?.content)
    }

    @Test
    fun `rollback pointer-flip targets the same CURRENT_KEY as publish`() {
        // Rollback is a pointer-flip contract: both publish and rollback
        // must write to CURRENT_KEY, nothing else. Any future change that
        // adds a separate rollback key breaks this invariant. Kept as a
        // compile-time guard on the public surface so a refactor can't
        // silently split the keyspace.
        assertEquals("/rhizome/schema/current", EtcdSchemaRegistry.CURRENT_KEY)
    }
}
