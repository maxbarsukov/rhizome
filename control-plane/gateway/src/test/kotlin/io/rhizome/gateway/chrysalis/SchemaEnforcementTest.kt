package io.rhizome.gateway.chrysalis

import io.grpc.Server
import io.grpc.netty.shaded.io.grpc.netty.NettyServerBuilder
import io.grpc.stub.StreamObserver
import io.ktor.client.request.post
import io.ktor.client.request.setBody
import io.ktor.client.statement.bodyAsText
import io.ktor.http.ContentType
import io.ktor.http.HttpStatusCode
import io.ktor.http.contentType
import io.ktor.server.testing.testApplication
import io.rhizome.chrysalis.FieldSchema
import io.rhizome.chrysalis.FieldType
import io.rhizome.chrysalis.InMemorySchemaRegistry
import io.rhizome.chrysalis.SchemaDocument
import io.rhizome.chrysalis.VertexTypeSchema
import io.rhizome.gateway.http.Readiness
import io.rhizome.gateway.installGateway
import io.rhizome.gateway.routing.InMemoryClusterView
import io.rhizome.gateway.routing.NodeClientPool
import io.rhizome.gateway.routing.NodeEntry
import io.rhizome.gateway.routing.ShardEntry
import io.rhizome.gateway.routing.ShardRouter
import io.rhizome.proto.v1.CreateVertexRequest
import io.rhizome.proto.v1.GetVertexRequest
import io.rhizome.proto.v1.RhizomeGrpc
import io.rhizome.proto.v1.Vertex
import io.rhizome.proto.v1.VertexResponse
import kotlinx.coroutines.runBlocking
import kotlinx.serialization.json.Json
import kotlinx.serialization.json.jsonArray
import kotlinx.serialization.json.jsonObject
import kotlinx.serialization.json.jsonPrimitive
import java.util.concurrent.ConcurrentHashMap
import kotlin.test.AfterTest
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertTrue

/**
 * End-to-end check that a live schema in [InMemorySchemaRegistry] is
 * consulted by the gateway's resolvers and that violations surface as
 * HTTP 400 with the GraphQL error envelope intact. Also exercises the
 * hot-swap path - calling `registry.set(...)` mid-flight takes effect
 * on the very next request, without a gateway restart.
 */
class SchemaEnforcementTest {
    private val fake = FakeRhizomeService()
    private lateinit var server: Server
    private lateinit var pool: NodeClientPool

    private fun router(): ShardRouter {
        server = NettyServerBuilder.forPort(0).addService(fake).build().start()
        val addr = "127.0.0.1:${server.port}"
        val view = InMemoryClusterView(
            initialNodes = mapOf(1L to NodeEntry(1, addr, addr)),
            initialShards = mapOf(0L to ShardEntry(0, listOf(1), leader = 1)),
        )
        pool = NodeClientPool()
        runBlocking { pool.register(1, addr) }
        return ShardRouter(view, pool, shardCount = 1)
    }

    @AfterTest
    fun tearDown() {
        if (::pool.isInitialized) pool.close()
        if (::server.isInitialized) server.shutdownNow()
    }

    private val userWithEmail = SchemaDocument(
        version = 1,
        vertexTypes = listOf(
            VertexTypeSchema(
                name = "user",
                fields = listOf(FieldSchema("email", FieldType.STRING, required = true)),
            ),
        ),
    )

    @Test
    fun `missing required field is rejected with 400 and error envelope`() = testApplication {
        val registry = InMemorySchemaRegistry(userWithEmail)
        val router = router()
        application {
            installGateway(Readiness(initial = true), router, auth = null, schemaRegistry = registry)
        }

        val resp = client.post("/graphql") {
            contentType(ContentType.Application.Json)
            setBody(
                """{"query":"mutation { createVertex(input: {id: 1, type: \"user\"}) { id } }"}""",
            )
        }
        assertEquals(HttpStatusCode.BadRequest, resp.status)
        val body = Json.parseToJsonElement(resp.bodyAsText()).jsonObject
        val errors = body["errors"]!!.jsonArray
        assertTrue(errors.isNotEmpty(), "expected a graphql error")
        val message = errors[0].jsonObject["message"]!!.jsonPrimitive.content
        assertTrue(message.contains("email"), "error should name the missing field, got: $message")
    }

    @Test
    fun `providing the required field succeeds and reaches the node`() = testApplication {
        val registry = InMemorySchemaRegistry(userWithEmail)
        val router = router()
        application {
            installGateway(Readiness(initial = true), router, auth = null, schemaRegistry = registry)
        }

        val resp = client.post("/graphql") {
            contentType(ContentType.Application.Json)
            setBody(
                """{"query":"mutation { createVertex(input: {id: 2, type: \"user\", properties: [{name: \"email\", value: {stringValue: \"a@b.c\"}}]}) { id } }"}""",
            )
        }
        assertEquals(HttpStatusCode.OK, resp.status)
        assertEquals(1, fake.createCalls.size)
        assertEquals(2L, fake.createCalls[0].vertex.id)
    }

    @Test
    fun `hot-swap via registry set takes effect without a restart`() = testApplication {
        val registry = InMemorySchemaRegistry(SchemaDocument.EMPTY)
        val router = router()
        application {
            installGateway(Readiness(initial = true), router, auth = null, schemaRegistry = registry)
        }

        // Empty schema - nothing required - so the write passes.
        val before = client.post("/graphql") {
            contentType(ContentType.Application.Json)
            setBody("""{"query":"mutation { createVertex(input: {id: 3, type: \"user\"}) { id } }"}""")
        }
        assertEquals(HttpStatusCode.OK, before.status)

        // Publish a stricter schema live. The validator reads
        // `registry.current()` on every request, so the next call
        // should see it immediately.
        registry.set(userWithEmail)

        val after = client.post("/graphql") {
            contentType(ContentType.Application.Json)
            setBody("""{"query":"mutation { createVertex(input: {id: 4, type: \"user\"}) { id } }"}""")
        }
        assertEquals(HttpStatusCode.BadRequest, after.status)
    }

    private class FakeRhizomeService : RhizomeGrpc.RhizomeImplBase() {
        val createCalls: MutableList<CreateVertexRequest> = mutableListOf()
        private val vertices: ConcurrentHashMap<Long, Vertex> = ConcurrentHashMap()

        override fun createVertex(req: CreateVertexRequest, obs: StreamObserver<VertexResponse>) {
            synchronized(createCalls) { createCalls.add(req) }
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
    }
}
