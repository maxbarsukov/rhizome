package io.rhizome.chrysalis

import io.rhizome.proto.v1.Edge
import io.rhizome.proto.v1.GeoPoint
import io.rhizome.proto.v1.Property
import io.rhizome.proto.v1.PropertyValue
import io.rhizome.proto.v1.Vertex
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFalse
import kotlin.test.assertNotNull
import kotlin.test.assertTrue

class SchemaInferenceTest {
    private fun strProp(name: String, v: String) = Property.newBuilder()
        .setName(name)
        .setValue(PropertyValue.newBuilder().setStrVal(v))
        .build()

    private fun intProp(name: String, v: Long) = Property.newBuilder()
        .setName(name)
        .setValue(PropertyValue.newBuilder().setIntVal(v))
        .build()

    private fun geoProp(name: String, lat: Double, lon: Double) = Property.newBuilder()
        .setName(name)
        .setValue(
            PropertyValue.newBuilder()
                .setGeoVal(GeoPoint.newBuilder().setLat(lat).setLon(lon)),
        )
        .build()

    private fun tsProp(name: String, v: Long) = Property.newBuilder()
        .setName(name)
        .setValue(PropertyValue.newBuilder().setTimestampMs(v))
        .build()

    private fun vertex(id: Long, type: String, vararg props: Property) = Vertex.newBuilder()
        .setId(id)
        .setVertexType(type)
        .addAllProperties(props.toList())
        .build()

    private fun edge(from: Long, to: Long, type: String, vararg props: Property) = Edge.newBuilder()
        .setFrom(from)
        .setTo(to)
        .setEdgeType(type)
        .addAllProperties(props.toList())
        .build()

    private fun cfg(
        threshold: Double = 0.95,
        floor: Int = 10,
        policy: AmbiguousPolicy = AmbiguousPolicy.SKIP,
    ) = InferenceConfig(
        requiredThreshold = threshold,
        minRecordsPerType = floor,
        ambiguousPolicy = policy,
    )

    @Test
    fun `empty sample yields empty schema`() {
        assertTrue(SchemaInference.inferVertexTypes(emptyList()).isEmpty())
        assertTrue(SchemaInference.inferEdgeTypes(emptyList()).isEmpty())
    }

    @Test
    fun `type below the record floor is dropped`() {
        val sample = (0L..1L).map { vertex(it, "user", strProp("email", "x@y")) }
        assertTrue(SchemaInference.inferVertexTypes(sample, cfg()).isEmpty())
    }

    @Test
    fun `required threshold classifies fields as required vs optional`() {
        val sample = (0L until 10L).map { i ->
            val props = mutableListOf(strProp("email", "u$i@x"))
            if (i < 5L) props += intProp("age", i)
            vertex(i, "user", *props.toTypedArray())
        }
        val result = SchemaInference.inferVertexTypes(sample, cfg())
        val user = assertNotNull(result.firstOrNull { it.name == "user" })

        val email = assertNotNull(user.fields.firstOrNull { it.name == "email" })
        assertEquals(FieldType.STRING, email.type)
        assertTrue(email.required, "email present in 100% of records -> required")

        val age = assertNotNull(user.fields.firstOrNull { it.name == "age" })
        assertEquals(FieldType.INT, age.type)
        assertFalse(age.required, "age present in 50% of records - below 0.95 threshold")
    }

    @Test
    fun `unanimous wire type is picked for GeoPoint`() {
        val sample = (0L until 10L).map { i ->
            vertex(i, "place", geoProp("loc", lat = 1.0, lon = 2.0))
        }
        val result = SchemaInference.inferVertexTypes(sample, cfg(threshold = 0.5))
        assertEquals(FieldType.GEO_POINT, result[0].fields[0].type)
    }

    @Test
    fun `ambiguous wire types are skipped by default`() {
        val sample = (0L until 10L).map { i ->
            val p = if (i < 6L) strProp("f", "$i") else intProp("f", i)
            vertex(i, "mixed", p)
        }
        val result = SchemaInference.inferVertexTypes(sample, cfg(threshold = 0.5))
        assertTrue(result[0].fields.isEmpty(), "ambiguous field must be skipped")
    }

    @Test
    fun `MAJORITY_WINS picks the mode for ambiguous fields`() {
        val sample = (0L until 10L).map { i ->
            val p = if (i < 6L) strProp("f", "$i") else intProp("f", i)
            vertex(i, "mixed", p)
        }
        val result = SchemaInference.inferVertexTypes(
            sample,
            cfg(threshold = 0.5, policy = AmbiguousPolicy.MAJORITY_WINS),
        )
        assertEquals(FieldType.STRING, result[0].fields[0].type)
    }

    @Test
    fun `output is sorted for determinism`() {
        val sample = mutableListOf<Vertex>()
        for (i in 0L until 10L) {
            sample += vertex(i, "zebra", strProp("a", "x"), intProp("m", 1))
        }
        for (i in 10L until 20L) {
            sample += vertex(i, "alpha", intProp("m", 1), strProp("a", "x"))
        }
        val result = SchemaInference.inferVertexTypes(sample, cfg(threshold = 0.5))
        assertEquals(listOf("alpha", "zebra"), result.map { it.name })
        for (t in result) {
            assertEquals(listOf("a", "m"), t.fields.map { it.name })
        }
    }

    @Test
    fun `edge inference groups by edge type`() {
        val sample = (0L until 10L).map { i ->
            edge(i, i + 1, "FOLLOWS", tsProp("since", i))
        }
        val result = SchemaInference.inferEdgeTypes(sample, cfg(threshold = 0.9))
        assertEquals(1, result.size)
        assertEquals("FOLLOWS", result[0].name)

        val since = result[0].fields[0]
        assertEquals(FieldType.TIMESTAMP, since.type)
        assertTrue(since.required)
    }

    @Test
    fun `default config matches Rust side (0_95 threshold, 10 floor, SKIP)`() {
        val d = InferenceConfig.DEFAULT
        assertEquals(0.95, d.requiredThreshold)
        assertEquals(10, d.minRecordsPerType)
        assertEquals(AmbiguousPolicy.SKIP, d.ambiguousPolicy)
    }

    @Test
    fun `InferenceConfig rejects out-of-range threshold`() {
        runCatching { InferenceConfig(1.5, 10, AmbiguousPolicy.SKIP) }
            .onSuccess { error("expected IllegalArgumentException") }
            .onFailure { assertTrue(it is IllegalArgumentException) }
    }
}
