package io.rhizome.common.proto

import io.rhizome.proto.v1.Edge
import io.rhizome.proto.v1.Hlc
import io.rhizome.proto.v1.Property
import io.rhizome.proto.v1.PropertyValue
import io.rhizome.proto.v1.VectorValue
import io.rhizome.proto.v1.Vertex
import kotlin.test.Test
import kotlin.test.assertEquals

class ProtoRoundtripTest {
    @Test
    fun `vertex encode decode roundtrip`() {
        val v = Vertex.newBuilder()
            .setId(42L)
            .setVertexType("Person")
            .addProperties(
                Property.newBuilder()
                    .setName("name")
                    .setValue(
                        PropertyValue.newBuilder().setStrVal("Pushkin").build()
                    )
                    .build()
            )
            .setEmbedding(
                VectorValue.newBuilder()
                    .addAllComponents(listOf(0.1f, 0.2f, 0.3f))
                    .build()
            )
            .setUpdatedAt(
                Hlc.newBuilder().setPhysical(1_700_000_000_000L).setLogical(7).build()
            )
            .build()

        val bytes = v.toByteArray()
        val back = Vertex.parseFrom(bytes)

        assertEquals(v, back)
    }

    @Test
    fun `edge encode decode roundtrip`() {
        val e = Edge.newBuilder()
            .setFrom(1L)
            .setTo(2L)
            .setEdgeType("FRIEND")
            .setWeight(0.75)
            .setUpdatedAt(Hlc.newBuilder().setPhysical(123L).build())
            .build()

        assertEquals(e, Edge.parseFrom(e.toByteArray()))
    }
}
