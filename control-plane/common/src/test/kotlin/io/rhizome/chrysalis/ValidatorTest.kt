package io.rhizome.chrysalis

import io.rhizome.proto.v1.Edge
import io.rhizome.proto.v1.GeoPoint
import io.rhizome.proto.v1.Property
import io.rhizome.proto.v1.PropertyValue
import io.rhizome.proto.v1.Vertex
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertTrue

class ValidatorTest {
    private val schema = SchemaDocument(
        version = 1,
        vertexTypes = listOf(
            VertexTypeSchema(
                name = "user",
                fields = listOf(
                    FieldSchema("email", FieldType.STRING, required = true),
                    FieldSchema("age", FieldType.INT),
                    FieldSchema("premium", FieldType.BOOL, required = true),
                ),
            ),
        ),
        edgeTypes = listOf(
            EdgeTypeSchema(
                name = "follows",
                fields = listOf(FieldSchema("since", FieldType.TIMESTAMP, required = true)),
            ),
        ),
    )

    private val registry = InMemorySchemaRegistry(schema)
    private val validator = Validator(registry)

    private fun strProp(name: String, v: String) = Property.newBuilder()
        .setName(name)
        .setValue(PropertyValue.newBuilder().setStrVal(v))
        .build()

    private fun intProp(name: String, v: Long) = Property.newBuilder()
        .setName(name)
        .setValue(PropertyValue.newBuilder().setIntVal(v))
        .build()

    private fun boolProp(name: String, v: Boolean) = Property.newBuilder()
        .setName(name)
        .setValue(PropertyValue.newBuilder().setBoolVal(v))
        .build()

    private fun unsetProp(name: String) = Property.newBuilder()
        .setName(name)
        .setValue(PropertyValue.getDefaultInstance())
        .build()

    private fun user(vararg props: Property) = Vertex.newBuilder()
        .setId(1)
        .setVertexType("user")
        .addAllProperties(props.toList())
        .build()

    @Test
    fun `happy path with all required fields passes`() {
        val errs = validator.check(
            user(
                strProp("email", "alice@example.com"),
                intProp("age", 30),
                boolProp("premium", true),
            ),
        )
        assertTrue(errs.isEmpty(), "expected no errors, got $errs")
    }

    @Test
    fun `missing required field is reported`() {
        val errs = validator.check(
            user(
                intProp("age", 30),
                boolProp("premium", false),
            ),
        )
        assertEquals(
            listOf(ValidationError.MissingRequiredField("user", "email")),
            errs,
        )
    }

    @Test
    fun `type mismatch is reported with expected and actual`() {
        val errs = validator.check(
            user(
                intProp("email", 42),
                boolProp("premium", true),
            ),
        )
        assertEquals(
            listOf(ValidationError.TypeMismatch("user", "email", FieldType.STRING, FieldType.INT)),
            errs,
        )
    }

    @Test
    fun `optional field missing is fine but wrong type still fails`() {
        val ok = validator.check(
            user(
                strProp("email", "a@b.c"),
                boolProp("premium", true),
            ),
        )
        assertTrue(ok.isEmpty(), "optional 'age' missing should not error, got $ok")

        val bad = validator.check(
            user(
                strProp("email", "a@b.c"),
                strProp("age", "thirty"),
                boolProp("premium", true),
            ),
        )
        assertEquals(
            listOf(ValidationError.TypeMismatch("user", "age", FieldType.INT, FieldType.STRING)),
            bad,
        )
    }

    @Test
    fun `all violations are reported together`() {
        val errs = validator.check(user(intProp("email", 1)))
        assertEquals(
            listOf(
                ValidationError.TypeMismatch("user", "email", FieldType.STRING, FieldType.INT),
                ValidationError.MissingRequiredField("user", "premium"),
            ),
            errs,
        )
    }

    @Test
    fun `unset property value is flagged distinctly`() {
        val errs = validator.check(
            user(
                unsetProp("email"),
                boolProp("premium", true),
            ),
        )
        assertEquals(listOf(ValidationError.UnsetValue("user", "email")), errs)
    }

    @Test
    fun `unknown vertex type under open-schema rule passes`() {
        val v = Vertex.newBuilder().setId(1).setVertexType("ghost").build()
        assertTrue(validator.check(v).isEmpty())
    }

    @Test
    fun `unknown field on a declared type is allowed`() {
        val errs = validator.check(
            user(
                strProp("email", "a@b.c"),
                boolProp("premium", true),
                strProp("nickname", "al"),
            ),
        )
        assertTrue(errs.isEmpty(), "extra field should round-trip silently, got $errs")
    }

    @Test
    fun `edge validation reports missing required field`() {
        val edge = Edge.newBuilder()
            .setFrom(1)
            .setTo(2)
            .setEdgeType("follows")
            .build()
        assertEquals(
            listOf(ValidationError.MissingRequiredField("follows", "since")),
            validator.check(edge),
        )
    }

    @Test
    fun `edge with correct timestamp passes`() {
        val edge = Edge.newBuilder()
            .setFrom(1)
            .setTo(2)
            .setEdgeType("follows")
            .addProperties(
                Property.newBuilder()
                    .setName("since")
                    .setValue(PropertyValue.newBuilder().setTimestampMs(1_700_000_000_000L)),
            )
            .build()
        assertTrue(validator.check(edge).isEmpty())
    }

    @Test
    fun `geo point field passes when wire variant matches`() {
        val geoSchema = SchemaDocument(
            version = 1,
            vertexTypes = listOf(
                VertexTypeSchema(
                    name = "place",
                    fields = listOf(FieldSchema("loc", FieldType.GEO_POINT, required = true)),
                ),
            ),
        )
        val v = Validator(InMemorySchemaRegistry(geoSchema)).check(
            Vertex.newBuilder()
                .setId(1)
                .setVertexType("place")
                .addProperties(
                    Property.newBuilder()
                        .setName("loc")
                        .setValue(
                            PropertyValue.newBuilder()
                                .setGeoVal(GeoPoint.newBuilder().setLat(55.75).setLon(37.61)),
                        ),
                )
                .build(),
        )
        assertTrue(v.isEmpty(), "geo point should pass, got $v")
    }

    @Test
    fun `geo point type mismatch reports STRING vs GEO_POINT`() {
        val geoSchema = SchemaDocument(
            version = 1,
            vertexTypes = listOf(
                VertexTypeSchema(
                    name = "place",
                    fields = listOf(FieldSchema("loc", FieldType.GEO_POINT, required = true)),
                ),
            ),
        )
        val errs = Validator(InMemorySchemaRegistry(geoSchema)).check(
            Vertex.newBuilder()
                .setId(1)
                .setVertexType("place")
                .addProperties(
                    Property.newBuilder()
                        .setName("loc")
                        .setValue(PropertyValue.newBuilder().setStrVal("55.75,37.61")),
                )
                .build(),
        )
        assertEquals(
            listOf(ValidationError.TypeMismatch("place", "loc", FieldType.GEO_POINT, FieldType.STRING)),
            errs,
        )
    }

    @Test
    fun `schema hot-swap via registry takes effect immediately`() {
        val v = user(strProp("email", "a@b.c"), boolProp("premium", true))
        assertTrue(validator.check(v).isEmpty())

        registry.set(
            schema.copy(
                vertexTypes = listOf(
                    VertexTypeSchema(
                        name = "user",
                        fields = schema.vertexTypes[0].fields +
                            FieldSchema("phone", FieldType.STRING, required = true),
                    ),
                ),
            ),
        )
        assertEquals(
            listOf(ValidationError.MissingRequiredField("user", "phone")),
            validator.check(v),
        )
    }
}
