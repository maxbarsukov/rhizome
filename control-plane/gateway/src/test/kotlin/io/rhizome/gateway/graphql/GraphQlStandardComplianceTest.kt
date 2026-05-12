package io.rhizome.gateway.graphql

import io.grpc.Server
import io.grpc.netty.shaded.io.grpc.netty.NettyServerBuilder
import io.grpc.stub.StreamObserver
import io.ktor.client.request.post
import io.ktor.client.request.setBody
import io.ktor.client.statement.bodyAsText
import io.ktor.http.ContentType
import io.ktor.http.HttpStatusCode
import io.ktor.http.contentType
import io.ktor.server.application.Application
import io.ktor.server.testing.testApplication
import io.rhizome.gateway.routing.InMemoryClusterView
import io.rhizome.gateway.routing.NodeClientPool
import io.rhizome.gateway.routing.NodeEntry
import io.rhizome.gateway.routing.ShardEntry
import io.rhizome.gateway.routing.ShardRouter
import io.rhizome.proto.v1.CreateVertexRequest
import io.rhizome.proto.v1.GetVertexRequest
import io.rhizome.proto.v1.RhizomeGrpc
import io.rhizome.proto.v1.TraverseRequest
import io.rhizome.proto.v1.Vertex
import io.rhizome.proto.v1.VertexResponse
import kotlinx.serialization.json.Json
import kotlinx.serialization.json.JsonArray
import kotlinx.serialization.json.JsonObject
import kotlinx.serialization.json.JsonPrimitive
import kotlinx.serialization.json.add
import kotlinx.serialization.json.buildJsonObject
import kotlinx.serialization.json.jsonArray
import kotlinx.serialization.json.jsonObject
import kotlinx.serialization.json.jsonPrimitive
import kotlinx.serialization.json.put
import kotlinx.serialization.json.putJsonArray
import kotlinx.serialization.json.putJsonObject
import java.util.concurrent.ConcurrentHashMap
import kotlin.test.AfterTest
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertNotNull
import kotlin.test.assertNull
import kotlin.test.assertTrue

/**
 * GraphQL standard-compliance tests. They exercise the four spec
 * features graphql-java supports natively - *variables*, *named and
 * inline fragments*, *field aliases* - plus the `@include` / `@skip`
 * directives and `__schema` introspection, all through the full stack:
 * HTTP POST /graphql -> Ktor route -> graphql-java engine -> Resolvers
 * -> fake gRPC server. The aim is to prove the spec-compliance bar,
 * not to extend the schema.
 */
class GraphQlStandardComplianceTest {
    private val fake = FakeRhizomeService()
    private lateinit var server: Server
    private lateinit var pool: NodeClientPool

    private fun wire(): ShardRouter {
        server = NettyServerBuilder.forPort(0).addService(fake).build().start()
        val addr = "127.0.0.1:${server.port}"
        val view = InMemoryClusterView(
            initialNodes = mapOf(1L to NodeEntry(1, addr, addr)),
            initialShards = mapOf(0L to ShardEntry(0, listOf(1), leader = 1)),
        )
        pool = NodeClientPool()
        kotlinx.coroutines.runBlocking { pool.register(1, addr) }
        return ShardRouter(view, pool, shardCount = 1)
    }

    @AfterTest
    fun tearDown() {
        if (::pool.isInitialized) pool.close()
        if (::server.isInitialized) server.shutdownNow()
    }

    private fun Application.install(router: ShardRouter) {
        val engine = GraphQlEngine(SchemaBuilder.build(Resolvers(router)))
        installGraphQlRoutes(engine)
    }

    // --- Variables --------------------------------------------------

    @Test
    fun `scalar variable is coerced and bound to the query argument`() = testApplication {
        val router = wire()
        application { install(router) }
        fake.storedVertex(42, "user")

        val body = buildJsonObject {
            put("query", "query FetchOne(\$id: Long!) { vertex(id: \$id) { id type } }")
            putJsonObject("variables") { put("id", 42L) }
        }.toString()

        val resp = client.post("/graphql") {
            contentType(ContentType.Application.Json)
            setBody(body)
        }
        val vertex = dataObject(resp.bodyAsText())["vertex"]!!.jsonObject
        assertEquals(42L, vertex["id"]!!.jsonPrimitive.content.toLong())
        assertEquals("user", vertex["type"]!!.jsonPrimitive.content)
    }

    @Test
    fun `list variable binds to a repeated edgeTypes argument`() = testApplication {
        val router = wire()
        application { install(router) }
        fake.traverseHits(listOf(vertexProto(9, "user")))

        val body = buildJsonObject {
            put(
                "query",
                "query T(\$from: Long!, \$types: [String!]!) " +
                    "{ traverse(from: \$from, edgeTypes: \$types) { id } }",
            )
            putJsonObject("variables") {
                put("from", 1L)
                putJsonArray("types") {
                    add(JsonPrimitive("knows"))
                    add(JsonPrimitive("likes"))
                }
            }
        }.toString()

        val resp = client.post("/graphql") {
            contentType(ContentType.Application.Json)
            setBody(body)
        }
        assertEquals(HttpStatusCode.OK, resp.status)
        val arr = dataObject(resp.bodyAsText())["traverse"]!!.jsonArray
        assertEquals(1, arr.size)
        // Confirm the node actually saw the list - not an empty default.
        val req = assertNotNull(fake.lastTraverse)
        assertEquals(listOf("knows", "likes"), req.edgeTypesList)
    }

    @Test
    fun `input-object variable flows through createVertex and reaches the node`() = testApplication {
        val router = wire()
        application { install(router) }

        val body = buildJsonObject {
            put(
                "query",
                "mutation Create(\$v: VertexInput!) " +
                    "{ createVertex(input: \$v) { id type } }",
            )
            putJsonObject("variables") {
                putJsonObject("v") {
                    put("id", 7L)
                    put("type", "user")
                }
            }
        }.toString()

        val resp = client.post("/graphql") {
            contentType(ContentType.Application.Json)
            setBody(body)
        }
        assertEquals(HttpStatusCode.OK, resp.status)
        val v = dataObject(resp.bodyAsText())["createVertex"]!!.jsonObject
        assertEquals(7L, v["id"]!!.jsonPrimitive.content.toLong())
        assertEquals(1, fake.createVertexCalls.size)
        assertEquals(7L, fake.createVertexCalls.single().vertex.id)
    }

    @Test
    fun `missing optional variable falls back to the schema default`() = testApplication {
        val router = wire()
        application { install(router) }
        fake.traverseHits(listOf(vertexProto(2, "user")))

        // `depth` defaults to 1 and `direction` defaults to OUT in the
        // SDL. Both are left out of the variables map -> the node should
        // see those defaults on the wire.
        val body = buildJsonObject {
            put("query", "query T(\$from: Long!) { traverse(from: \$from) { id } }")
            putJsonObject("variables") { put("from", 1L) }
        }.toString()

        val resp = client.post("/graphql") {
            contentType(ContentType.Application.Json)
            setBody(body)
        }
        assertEquals(HttpStatusCode.OK, resp.status)
        val req = assertNotNull(fake.lastTraverse)
        assertEquals(1, req.maxDepth)
        assertEquals(io.rhizome.proto.v1.Direction.DIRECTION_OUT, req.direction)
    }

    // --- Named fragments --------------------------------------------

    @Test
    fun `named fragment expands on a concrete vertex selection`() = testApplication {
        val router = wire()
        application { install(router) }
        fake.storedVertex(3, "user")

        val query = """
            query { vertex(id: 3) { ...VertexFields } }
            fragment VertexFields on Vertex { id type }
        """.trimIndent()
        val body = buildJsonObject { put("query", query) }.toString()

        val resp = client.post("/graphql") {
            contentType(ContentType.Application.Json)
            setBody(body)
        }
        val v = dataObject(resp.bodyAsText())["vertex"]!!.jsonObject
        assertEquals(3L, v["id"]!!.jsonPrimitive.content.toLong())
        assertEquals("user", v["type"]!!.jsonPrimitive.content)
    }

    @Test
    fun `named fragments compose - one fragment spreads another`() = testApplication {
        val router = wire()
        application { install(router) }
        fake.storedVertex(5, "admin")

        val query = """
            query { vertex(id: 5) { ...Outer } }
            fragment Outer on Vertex { ...Inner }
            fragment Inner on Vertex { id type }
        """.trimIndent()
        val body = buildJsonObject { put("query", query) }.toString()

        val resp = client.post("/graphql") {
            contentType(ContentType.Application.Json)
            setBody(body)
        }
        val v = dataObject(resp.bodyAsText())["vertex"]!!.jsonObject
        assertEquals(5L, v["id"]!!.jsonPrimitive.content.toLong())
        assertEquals("admin", v["type"]!!.jsonPrimitive.content)
    }

    // --- Inline fragments -------------------------------------------

    @Test
    fun `inline fragment on the concrete vertex type narrows the selection`() = testApplication {
        val router = wire()
        application { install(router) }
        fake.storedVertex(11, "user")

        val body = buildJsonObject {
            put("query", "{ vertex(id: 11) { ... on Vertex { id type } } }")
        }.toString()

        val resp = client.post("/graphql") {
            contentType(ContentType.Application.Json)
            setBody(body)
        }
        val v = dataObject(resp.bodyAsText())["vertex"]!!.jsonObject
        assertEquals(11L, v["id"]!!.jsonPrimitive.content.toLong())
        assertEquals("user", v["type"]!!.jsonPrimitive.content)
    }

    @Test
    fun `__typename meta-field resolves to the concrete type name`() = testApplication {
        val router = wire()
        application { install(router) }
        fake.storedVertex(13, "user")

        val body = buildJsonObject {
            put("query", "{ vertex(id: 13) { __typename id } }")
        }.toString()

        val resp = client.post("/graphql") {
            contentType(ContentType.Application.Json)
            setBody(body)
        }
        val v = dataObject(resp.bodyAsText())["vertex"]!!.jsonObject
        assertEquals("Vertex", v["__typename"]!!.jsonPrimitive.content)
    }

    // --- Aliases ----------------------------------------------------

    @Test
    fun `top-level aliases let one document read several vertices`() = testApplication {
        val router = wire()
        application { install(router) }
        fake.storedVertex(1, "user")
        fake.storedVertex(2, "admin")

        val body = buildJsonObject {
            put("query", "{ alice: vertex(id: 1) { id type } bob: vertex(id: 2) { id type } }")
        }.toString()

        val resp = client.post("/graphql") {
            contentType(ContentType.Application.Json)
            setBody(body)
        }
        val data = dataObject(resp.bodyAsText())
        val alice = data["alice"]!!.jsonObject
        val bob = data["bob"]!!.jsonObject
        assertEquals("user", alice["type"]!!.jsonPrimitive.content)
        assertEquals("admin", bob["type"]!!.jsonPrimitive.content)
        // Both aliases must hit the resolver (no cross-alias caching).
        assertEquals(2, fake.getVertexCalls.size)
    }

    @Test
    fun `inner-field aliases rename fields within a selection set`() = testApplication {
        val router = wire()
        application { install(router) }
        fake.storedVertex(1, "user")

        val body = buildJsonObject {
            put("query", "{ vertex(id: 1) { vid: id vtype: type } }")
        }.toString()

        val resp = client.post("/graphql") {
            contentType(ContentType.Application.Json)
            setBody(body)
        }
        val v = dataObject(resp.bodyAsText())["vertex"]!!.jsonObject
        assertEquals(1L, v["vid"]!!.jsonPrimitive.content.toLong())
        assertEquals("user", v["vtype"]!!.jsonPrimitive.content)
        // Original names must NOT leak through the alias rename.
        assertNull(v["id"])
        assertNull(v["type"])
    }

    // --- Directives -------------------------------------------------

    @Test
    fun `@include and @skip directives honor boolean variables`() = testApplication {
        val router = wire()
        application { install(router) }
        fake.storedVertex(1, "user")

        val query = """
            query Q(${'$'}withType: Boolean!, ${'$'}hideId: Boolean!) {
              vertex(id: 1) {
                id @skip(if: ${'$'}hideId)
                type @include(if: ${'$'}withType)
              }
            }
        """.trimIndent()
        val body = buildJsonObject {
            put("query", query)
            putJsonObject("variables") {
                put("withType", true)
                put("hideId", true)
            }
        }.toString()

        val resp = client.post("/graphql") {
            contentType(ContentType.Application.Json)
            setBody(body)
        }
        val v = dataObject(resp.bodyAsText())["vertex"]!!.jsonObject
        assertNull(v["id"])
        assertEquals("user", v["type"]!!.jsonPrimitive.content)
    }

    // --- Introspection ----------------------------------------------

    @Test
    fun `__schema introspection exposes the query root and registered types`() = testApplication {
        val router = wire()
        application { install(router) }

        val body = buildJsonObject {
            put(
                "query",
                "{ __schema { queryType { name } " +
                    "types { name } } }",
            )
        }.toString()

        val resp = client.post("/graphql") {
            contentType(ContentType.Application.Json)
            setBody(body)
        }
        assertEquals(HttpStatusCode.OK, resp.status)
        val schema = dataObject(resp.bodyAsText())["__schema"]!!.jsonObject
        assertEquals("Query", schema["queryType"]!!.jsonObject["name"]!!.jsonPrimitive.content)
        val typeNames = schema["types"]!!.jsonArray
            .map { it.jsonObject["name"]!!.jsonPrimitive.content }
            .toSet()
        assertTrue(typeNames.containsAll(listOf("Vertex", "Edge", "Query", "Mutation")))
    }

    // --- Multi-operation document -----------------------------------

    @Test
    fun `operationName selects the right op in a multi-operation document`() = testApplication {
        val router = wire()
        application { install(router) }
        fake.storedVertex(20, "user")

        val doc = """
            query GetOne { vertex(id: 20) { id type } }
            query GetTwo { vertex(id: 21) { id type } }
        """.trimIndent()
        val body = buildJsonObject {
            put("query", doc)
            put("operationName", "GetOne")
        }.toString()

        val resp = client.post("/graphql") {
            contentType(ContentType.Application.Json)
            setBody(body)
        }
        val v = dataObject(resp.bodyAsText())["vertex"]!!.jsonObject
        assertEquals(20L, v["id"]!!.jsonPrimitive.content.toLong())
        // Only the selected op fired - no lookup for id=21.
        assertTrue(fake.getVertexCalls.all { it.id == 20L })
    }

    @Test
    fun `missing operationName against a multi-op document surfaces a GraphQL error`() = testApplication {
        val router = wire()
        application { install(router) }

        val doc = """
            query A { vertex(id: 1) { id } }
            query B { vertex(id: 2) { id } }
        """.trimIndent()
        val body = buildJsonObject { put("query", doc) }.toString()

        val resp = client.post("/graphql") {
            contentType(ContentType.Application.Json)
            setBody(body)
        }
        assertEquals(HttpStatusCode.OK, resp.status)
        val envelope = Json.parseToJsonElement(resp.bodyAsText()).jsonObject
        val errors = envelope["errors"]
        assertNotNull(errors)
        assertTrue(
            (errors as JsonArray).isNotEmpty(),
            "multi-op document without operationName must produce errors",
        )
    }

    // --- Helpers ----------------------------------------------------

    private fun dataObject(raw: String): JsonObject =
        Json.parseToJsonElement(raw).jsonObject["data"]!!.jsonObject

    private fun vertexProto(id: Long, type: String): Vertex =
        Vertex.newBuilder().setId(id).setVertexType(type).build()

    private class FakeRhizomeService : RhizomeGrpc.RhizomeImplBase() {
        private val vertices: ConcurrentHashMap<Long, Vertex> = ConcurrentHashMap()
        val createVertexCalls: MutableList<CreateVertexRequest> = mutableListOf()
        val getVertexCalls: MutableList<GetVertexRequest> = mutableListOf()

        @Volatile var lastTraverse: TraverseRequest? = null

        @Volatile private var traverseReply: List<Vertex> = emptyList()

        fun storedVertex(id: Long, type: String) {
            vertices[id] = Vertex.newBuilder().setId(id).setVertexType(type).build()
        }

        fun traverseHits(vs: List<Vertex>) { traverseReply = vs }

        override fun getVertex(req: GetVertexRequest, obs: StreamObserver<VertexResponse>) {
            synchronized(getVertexCalls) { getVertexCalls.add(req) }
            val v = vertices[req.id]
            val builder = VertexResponse.newBuilder()
            if (v != null) builder.vertex = v
            obs.onNext(builder.build())
            obs.onCompleted()
        }

        override fun createVertex(req: CreateVertexRequest, obs: StreamObserver<VertexResponse>) {
            synchronized(createVertexCalls) { createVertexCalls.add(req) }
            vertices[req.vertex.id] = req.vertex
            obs.onNext(VertexResponse.newBuilder().setVertex(req.vertex).build())
            obs.onCompleted()
        }

        override fun traverse(req: TraverseRequest, obs: StreamObserver<Vertex>) {
            lastTraverse = req
            for (v in traverseReply) obs.onNext(v)
            obs.onCompleted()
        }
    }
}
