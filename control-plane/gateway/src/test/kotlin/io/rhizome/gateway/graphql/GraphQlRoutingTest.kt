package io.rhizome.gateway.graphql

import com.auth0.jwt.JWT
import com.auth0.jwt.algorithms.Algorithm
import io.grpc.Server
import io.grpc.netty.shaded.io.grpc.netty.NettyServerBuilder
import io.grpc.stub.StreamObserver
import io.ktor.client.request.header
import io.ktor.client.request.post
import io.ktor.client.request.setBody
import io.ktor.client.statement.bodyAsText
import io.ktor.http.ContentType
import io.ktor.http.HttpHeaders
import io.ktor.http.HttpStatusCode
import io.ktor.http.contentType
import io.ktor.server.application.Application
import io.ktor.server.testing.testApplication
import io.rhizome.gateway.auth.JwtAuthConfig
import io.rhizome.gateway.auth.configureJwtAuth
import io.rhizome.gateway.routing.InMemoryClusterView
import io.rhizome.gateway.routing.NodeClientPool
import io.rhizome.gateway.routing.NodeEntry
import io.rhizome.gateway.routing.ShardEntry
import io.rhizome.gateway.routing.ShardRouter
import io.rhizome.proto.v1.CreateEdgeRequest
import io.rhizome.proto.v1.CreateVertexRequest
import io.rhizome.proto.v1.DeleteVertexRequest
import io.rhizome.proto.v1.DeleteVertexResponse
import io.rhizome.proto.v1.Edge
import io.rhizome.proto.v1.EdgeResponse
import io.rhizome.proto.v1.GetVertexRequest
import io.rhizome.proto.v1.RhizomeGrpc
import io.rhizome.proto.v1.TraversePaginatedRequest
import io.rhizome.proto.v1.TraversePaginatedResponse
import io.rhizome.proto.v1.TraverseRequest
import io.rhizome.proto.v1.Vertex
import io.rhizome.proto.v1.VertexResponse
import kotlinx.serialization.json.Json
import kotlinx.serialization.json.jsonArray
import kotlinx.serialization.json.jsonObject
import kotlinx.serialization.json.jsonPrimitive
import java.util.concurrent.ConcurrentHashMap
import kotlin.test.AfterTest
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertNull
import kotlin.test.assertTrue

class GraphQlRoutingTest {
    private val fake = FakeRhizomeService()
    private lateinit var server: Server
    private lateinit var pool: NodeClientPool
    private lateinit var engine: GraphQlEngine

    private fun wire(): ShardRouter {
        server = NettyServerBuilder.forPort(0).addService(fake).build().start()
        val addr = "127.0.0.1:${server.port}"
        val view = InMemoryClusterView(
            initialNodes = mapOf(1L to NodeEntry(1, addr, addr)),
            initialShards = mapOf(0L to ShardEntry(0, listOf(1), leader = 1)),
        )
        pool = NodeClientPool()
        // register is suspend but runTest's coroutine machinery isn't
        // available inside testApplication's Application block, so we
        // synchronously block - the call is purely local.
        kotlinx.coroutines.runBlocking { pool.register(1, addr) }
        return ShardRouter(view, pool, shardCount = 1)
    }

    @AfterTest
    fun tearDown() {
        if (::pool.isInitialized) pool.close()
        if (::server.isInitialized) server.shutdownNow()
    }

    private fun Application.install(router: ShardRouter, auth: JwtAuthConfig? = null) {
        configureJwtAuth(auth)
        engine = GraphQlEngine(SchemaBuilder.build(Resolvers(router)))
        installGraphQlRoutes(engine)
    }

    @Test
    fun `createVertex then vertex query roundtrips through the resolver stack`() = testApplication {
        val router = wire()
        application { install(router) }

        val create = client.post("/graphql") {
            contentType(ContentType.Application.Json)
            setBody("""{"query":"mutation { createVertex(input: {id: 7, type: \"user\"}) { id type } }"}""")
        }
        assertEquals(HttpStatusCode.OK, create.status)
        val createJson = Json.parseToJsonElement(create.bodyAsText()).jsonObject
        val createdVertex = createJson["data"]!!.jsonObject["createVertex"]!!.jsonObject
        assertEquals(7L, createdVertex["id"]!!.jsonPrimitive.content.toLong())
        assertEquals("user", createdVertex["type"]!!.jsonPrimitive.content)

        val read = client.post("/graphql") {
            contentType(ContentType.Application.Json)
            setBody("""{"query":"{ vertex(id: 7) { id type } }"}""")
        }
        val readJson = Json.parseToJsonElement(read.bodyAsText()).jsonObject
        val vertexField = readJson["data"]!!.jsonObject["vertex"]!!.jsonObject
        assertEquals("user", vertexField["type"]!!.jsonPrimitive.content)
    }

    @Test
    fun `createEdge uses the from vertex to pick a shard`() = testApplication {
        val router = wire()
        application { install(router) }

        val resp = client.post("/graphql") {
            contentType(ContentType.Application.Json)
            setBody(
                """{"query":"mutation { createEdge(input: {from: 1, to: 2, type: \"knows\"}) { from to type weight } }"}""",
            )
        }
        assertEquals(HttpStatusCode.OK, resp.status)
        val body = Json.parseToJsonElement(resp.bodyAsText()).jsonObject
        val edge = body["data"]!!.jsonObject["createEdge"]!!.jsonObject
        assertEquals("knows", edge["type"]!!.jsonPrimitive.content)
        assertEquals(1, fake.createEdgeCalls.size)
    }

    @Test
    fun `deleteVertex reports whether the node found and removed it`() = testApplication {
        val router = wire()
        application { install(router) }
        fake.storedVertex(7, "user")

        val resp = client.post("/graphql") {
            contentType(ContentType.Application.Json)
            setBody("""{"query":"mutation { deleteVertex(id: 7) }"}""")
        }
        val json = Json.parseToJsonElement(resp.bodyAsText()).jsonObject
        assertEquals(true, json["data"]!!.jsonObject["deleteVertex"]!!.jsonPrimitive.content.toBoolean())
    }

    @Test
    fun `vertex query returns null when the node reports no vertex`() = testApplication {
        val router = wire()
        application { install(router) }

        val resp = client.post("/graphql") {
            contentType(ContentType.Application.Json)
            setBody("""{"query":"{ vertex(id: 404) { id } }"}""")
        }
        val json = Json.parseToJsonElement(resp.bodyAsText()).jsonObject
        assertNull(json["data"]!!.jsonObject["vertex"]!!.jsonPrimitive.contentOrNullSafe())
    }

    @Test
    fun `traverse streams vertices from the leader and maps them to GraphQL`() = testApplication {
        val router = wire()
        application { install(router) }
        fake.traverseHits(listOf(Vertex.newBuilder().setId(2).setVertexType("user").build()))

        val resp = client.post("/graphql") {
            contentType(ContentType.Application.Json)
            setBody("""{"query":"{ traverse(from: 1) { id type } }"}""")
        }
        assertEquals(HttpStatusCode.OK, resp.status)
        val body = Json.parseToJsonElement(resp.bodyAsText()).jsonObject
        val arr = body["data"]!!.jsonObject["traverse"]!!.jsonArray
        assertEquals(1, arr.size)
        assertEquals(2L, arr[0].jsonObject["id"]!!.jsonPrimitive.content.toLong())
        assertEquals("user", arr[0].jsonObject["type"]!!.jsonPrimitive.content)
    }

    /**
     * - gateway-level test for the `traversePaginated`
     * resolver. The end-to-end suite (`tests/e2e/test_cursor_pagination_race.py`)
     * already covers the snapshot-pinning semantics against a real
     * docker stack; this test pins the gateway plumbing in
     * isolation: the resolver builds a `TraversePaginatedRequest`,
     * forwards it to the leader, and maps the proto response onto
     * the `TraversePage { vertices, nextPageToken }` GraphQL type.
     */
    @Test
    fun `traversePaginated maps vertices and nextPageToken from the leader`() = testApplication {
        val router = wire()
        application { install(router) }
        fake.traversePaginatedReply(
            vertices = listOf(
                Vertex.newBuilder().setId(11).setVertexType("Person").build(),
                Vertex.newBuilder().setId(12).setVertexType("Person").build(),
            ),
            nextPageToken = "OPAQUE",
        )

        val resp = client.post("/graphql") {
            contentType(ContentType.Application.Json)
            setBody(
                """{"query":"{ traversePaginated(from: 1, limit: 2) { """ +
                    """vertices { id type } nextPageToken } }"}""",
            )
        }
        assertEquals(HttpStatusCode.OK, resp.status)
        val page = Json.parseToJsonElement(resp.bodyAsText())
            .jsonObject["data"]!!.jsonObject["traversePaginated"]!!.jsonObject
        val vs = page["vertices"]!!.jsonArray
        assertEquals(2, vs.size)
        assertEquals(11L, vs[0].jsonObject["id"]!!.jsonPrimitive.content.toLong())
        assertEquals(12L, vs[1].jsonObject["id"]!!.jsonPrimitive.content.toLong())
        assertEquals("OPAQUE", page["nextPageToken"]!!.jsonPrimitive.content)

        // Resolver must forward `from`, `limit`, and the empty
        // pageToken into the inner `TraversePaginatedRequest` -
        // otherwise paged walks against the production node would
        // either page-1 forever or surface InvalidArgument from the
        // server. Spy the captured proto.
        val captured = fake.lastTraversePaginated()!!
        assertEquals(1L, captured.source.start)
        assertEquals(2, captured.limit)
        assertEquals("", captured.pageToken)
    }

    /**
     * - `limit <= 0` is `ResolverException.badRequest` ->
     * HTTP 400 (gateway convention; same shape as other
     * resolver-level validation paths in `Resolvers.kt`).
     */
    @Test
    fun `traversePaginated rejects limit zero with HTTP 400`() = testApplication {
        val router = wire()
        application { install(router) }

        val resp = client.post("/graphql") {
            contentType(ContentType.Application.Json)
            setBody(
                """{"query":"{ traversePaginated(from: 1, limit: 0) { """ +
                    """vertices { id } nextPageToken } }"}""",
            )
        }
        assertEquals(HttpStatusCode.BadRequest, resp.status)
    }

    @Test
    fun `routing failure returns 503 when topology isn't ready`() = testApplication {
        // a router with an empty view - no shards, no nodes - so the
        // first vertex lookup fails in ShardRouter.
        val router = ShardRouter(InMemoryClusterView(), NodeClientPool(), shardCount = 1)
        application { install(router) }

        val resp = client.post("/graphql") {
            contentType(ContentType.Application.Json)
            setBody("""{"query":"{ vertex(id: 1) { id } }"}""")
        }
        assertEquals(HttpStatusCode.ServiceUnavailable, resp.status)
    }

    @Test
    fun `malformed JSON body yields 400 with a graphql error envelope`() = testApplication {
        val router = wire()
        application { install(router) }

        val resp = client.post("/graphql") {
            contentType(ContentType.Application.Json)
            setBody("{not json")
        }
        assertEquals(HttpStatusCode.BadRequest, resp.status)
        assertTrue(resp.bodyAsText().contains("invalid JSON"))
    }

    @Test
    fun `missing query field yields 400`() = testApplication {
        val router = wire()
        application { install(router) }

        val resp = client.post("/graphql") {
            contentType(ContentType.Application.Json)
            setBody("""{"variables":{}}""")
        }
        assertEquals(HttpStatusCode.BadRequest, resp.status)
    }

    @Test
    fun `graphql route is guarded by JWT when auth is configured`() = testApplication {
        val secret = "graphql-secret"
        val router = wire()
        application { install(router, JwtAuthConfig(secret)) }

        val unauthed = client.post("/graphql") {
            contentType(ContentType.Application.Json)
            setBody("""{"query":"{ vertex(id: 1) { id } }"}""")
        }
        assertEquals(HttpStatusCode.Unauthorized, unauthed.status)

        val token = JWT.create().withSubject("alice").sign(Algorithm.HMAC256(secret))
        val authed = client.post("/graphql") {
            contentType(ContentType.Application.Json)
            header(HttpHeaders.Authorization, "Bearer $token")
            setBody("""{"query":"{ vertex(id: 1) { id } }"}""")
        }
        assertEquals(HttpStatusCode.OK, authed.status)
    }

    @Test
    fun `graphql errors bubble up as a 200 with errors array, not a crash`() = testApplication {
        val router = wire()
        application { install(router) }

        // Query refers to an unknown field - graphql-java returns this
        // in the `errors` array, not as an exception.
        val resp = client.post("/graphql") {
            contentType(ContentType.Application.Json)
            setBody("""{"query":"{ vertex(id: 1) { totallyNotAField } }"}""")
        }
        assertEquals(HttpStatusCode.OK, resp.status)
        val body = Json.parseToJsonElement(resp.bodyAsText()).jsonObject
        assertTrue(body["errors"]!!.jsonArray.isNotEmpty())
    }

    private fun kotlinx.serialization.json.JsonPrimitive.contentOrNullSafe(): String? =
        if (isString) content else content.takeIf { it != "null" }

    private class FakeRhizomeService : RhizomeGrpc.RhizomeImplBase() {
        val createEdgeCalls: MutableList<CreateEdgeRequest> = mutableListOf()
        private val vertices: ConcurrentHashMap<Long, Vertex> = ConcurrentHashMap()
        @Volatile
        private var traverseReply: List<Vertex> = emptyList()

        @Volatile
        private var traversePaginatedVertices: List<Vertex> = emptyList()

        @Volatile
        private var traversePaginatedNextToken: String = ""

        @Volatile
        private var lastPaginatedRequest: TraversePaginatedRequest? = null

        fun storedVertex(id: Long, type: String) {
            vertices[id] = Vertex.newBuilder().setId(id).setVertexType(type).build()
        }

        fun traverseHits(vertices: List<Vertex>) {
            traverseReply = vertices
        }

        fun traversePaginatedReply(vertices: List<Vertex>, nextPageToken: String) {
            traversePaginatedVertices = vertices
            traversePaginatedNextToken = nextPageToken
        }

        fun lastTraversePaginated(): TraversePaginatedRequest? = lastPaginatedRequest

        override fun traverse(req: TraverseRequest, obs: StreamObserver<Vertex>) {
            for (v in traverseReply) obs.onNext(v)
            obs.onCompleted()
        }

        override fun traversePaginated(
            req: TraversePaginatedRequest,
            obs: StreamObserver<TraversePaginatedResponse>,
        ) {
            lastPaginatedRequest = req
            val resp = TraversePaginatedResponse.newBuilder()
                .addAllVertices(traversePaginatedVertices)
                .setNextPageToken(traversePaginatedNextToken)
                .build()
            obs.onNext(resp)
            obs.onCompleted()
        }

        override fun createVertex(req: CreateVertexRequest, obs: StreamObserver<VertexResponse>) {
            vertices[req.vertex.id] = req.vertex
            obs.onNext(VertexResponse.newBuilder().setVertex(req.vertex).build())
            obs.onCompleted()
        }

        override fun getVertex(req: GetVertexRequest, obs: StreamObserver<VertexResponse>) {
            val v = vertices[req.id]
            val builder = VertexResponse.newBuilder()
            if (v != null) builder.vertex = v
            obs.onNext(builder.build())
            obs.onCompleted()
        }

        override fun createEdge(req: CreateEdgeRequest, obs: StreamObserver<EdgeResponse>) {
            synchronized(createEdgeCalls) { createEdgeCalls.add(req) }
            obs.onNext(EdgeResponse.newBuilder().setEdge(Edge.newBuilder().mergeFrom(req.edge).build()).build())
            obs.onCompleted()
        }

        override fun deleteVertex(req: DeleteVertexRequest, obs: StreamObserver<DeleteVertexResponse>) {
            val removed = vertices.remove(req.id) != null
            obs.onNext(DeleteVertexResponse.newBuilder().setDeleted(removed).build())
            obs.onCompleted()
        }
    }
}
