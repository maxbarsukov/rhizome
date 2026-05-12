package io.rhizome.gateway.graphql

import graphql.scalars.ExtendedScalars
import graphql.schema.GraphQLEnumType
import graphql.schema.GraphQLFieldDefinition
import graphql.schema.GraphQLInputObjectType
import graphql.schema.GraphQLNonNull
import graphql.schema.GraphQLObjectType
import graphql.schema.GraphQLTypeUtil
import graphql.schema.idl.RuntimeWiring
import graphql.schema.idl.SchemaGenerator
import graphql.schema.idl.SchemaParser
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertNotNull
import kotlin.test.assertTrue

/**
 * Schema-shape test for the GraphQL transaction surface. Parses the
 * SDL from [GraphQlSdl] without any data-fetcher wiring and asserts
 * the surface contract:
 *
 *   * `IsolationLevel` enum exposes all four ISO levels;
 *   * `TxHandle` / `TxHandleInput` / `Hlc` types are present;
 *   * `Mutation.beginTransaction` / `commitTransaction` /
 *     `abortTransaction` exist with the expected return types;
 *   * every existing CRUD/read field accepts an optional `tx`
 *     argument (the production tx wiring elsewhere already terminates
 *     the field; this test just checks the surface contract).
 *
 * If a schema bump drops one of these we fail loud, before the
 * runtime wiring in [SchemaBuilder] tries to attach a fetcher to a
 * non-existent field.
 */
class TxSurfaceSchemaTest {

    private val schema = SchemaGenerator().makeExecutableSchema(
        SchemaParser().parse(GraphQlSdl),
        // Minimal wiring - we only need a parsed schema, fetchers aren't
        // exercised here.
        RuntimeWiring.newRuntimeWiring()
            .scalar(ExtendedScalars.GraphQLLong)
            .build(),
    )

    @Test
    fun `IsolationLevel enum exposes all four standard values`() {
        val enum = schema.getType("IsolationLevel") as GraphQLEnumType
        val values = enum.values.map { it.name }.toSet()
        assertEquals(setOf("UNSPECIFIED", "READ_COMMITTED", "SNAPSHOT", "SERIALIZABLE"), values)
    }

    @Test
    fun `Hlc type carries physical Long and logical Int`() {
        val hlc = schema.getType("Hlc") as GraphQLObjectType
        assertEquals("Long!", typeRef(hlc.getFieldDefinition("physical")))
        assertEquals("Int!", typeRef(hlc.getFieldDefinition("logical")))
    }

    @Test
    fun `TxHandle output type carries txId and startTs`() {
        val handle = schema.getType("TxHandle") as GraphQLObjectType
        assertEquals("Long!", typeRef(handle.getFieldDefinition("txId")))
        assertEquals("Hlc!", typeRef(handle.getFieldDefinition("startTs")))
    }

    @Test
    fun `TxHandleInput flattens Hlc into three required fields`() {
        val input = schema.getType("TxHandleInput") as GraphQLInputObjectType
        val fields = input.fields.associate { it.name to GraphQLTypeUtil.simplePrint(it.type) }
        val expected = mapOf(
            "txId" to "Long!",
            "startTsPhysical" to "Long!",
            "startTsLogical" to "Int!",
        )
        assertEquals(expected, fields)
    }

    @Test
    fun `Mutation exposes the three lifecycle mutations`() {
        val mutation = schema.getObjectType("Mutation")
        val begin = mutation.getFieldDefinition("beginTransaction")
        assertNotNull(begin, "beginTransaction must exist")
        assertEquals("TxHandle!", typeRef(begin))
        val isolationArg = begin.arguments.first { it.name == "isolation" }
        assertEquals("IsolationLevel", GraphQLTypeUtil.simplePrint(isolationArg.type))

        val commit = mutation.getFieldDefinition("commitTransaction")
        assertNotNull(commit)
        assertEquals("Hlc!", typeRef(commit))
        assertEquals("TxHandleInput!", argType(commit, "tx"))

        val abort = mutation.getFieldDefinition("abortTransaction")
        assertNotNull(abort)
        assertEquals("Boolean!", typeRef(abort))
        assertEquals("TxHandleInput!", argType(abort, "tx"))
    }

    @Test
    fun `every existing read field accepts an optional tx argument`() {
        val query = schema.getObjectType("Query")
        for (name in listOf("vertex", "traverse", "traversePaginated")) {
            val field = query.getFieldDefinition(name)
            assertNotNull(field, "Query.$name must exist")
            assertEquals(
                "TxHandleInput",
                argType(field, "tx"),
                "Query.$name.tx must be optional TxHandleInput",
            )
        }
    }

    @Test
    fun `every existing CRUD mutation accepts an optional tx argument`() {
        val mutation = schema.getObjectType("Mutation")
        for (name in listOf("createVertex", "createEdge", "deleteVertex")) {
            val field = mutation.getFieldDefinition(name)
            assertNotNull(field, "Mutation.$name must exist")
            assertEquals(
                "TxHandleInput",
                argType(field, "tx"),
                "Mutation.$name.tx must be optional TxHandleInput",
            )
        }
    }

    @Test
    fun `tx argument is non-null on commit and abort, optional everywhere else`() {
        val mutation = schema.getObjectType("Mutation")
        // Required:
        val commitTxArg = mutation.getFieldDefinition("commitTransaction")
            .arguments.first { it.name == "tx" }.type
        val abortTxArg = mutation.getFieldDefinition("abortTransaction")
            .arguments.first { it.name == "tx" }.type
        assertTrue(commitTxArg is GraphQLNonNull)
        assertTrue(abortTxArg is GraphQLNonNull)
        // Optional:
        for (name in listOf("createVertex", "createEdge", "deleteVertex")) {
            val arg = mutation.getFieldDefinition(name)
                .arguments.first { it.name == "tx" }
            assertTrue(arg.type !is GraphQLNonNull, "Mutation.$name.tx must be optional")
        }
    }

    private fun typeRef(field: GraphQLFieldDefinition): String =
        GraphQLTypeUtil.simplePrint(field.type)

    private fun argType(field: GraphQLFieldDefinition, argName: String): String =
        GraphQLTypeUtil.simplePrint(
            field.arguments.first { it.name == argName }.type,
        )
}
