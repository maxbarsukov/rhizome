package io.rhizome.gateway

import com.auth0.jwt.JWT
import com.auth0.jwt.algorithms.Algorithm
import io.grpc.Server
import io.grpc.netty.shaded.io.grpc.netty.NettyServerBuilder
import io.grpc.stub.StreamObserver
import io.ktor.client.request.get
import io.ktor.client.request.header
import io.ktor.client.request.post
import io.ktor.client.request.setBody
import io.ktor.client.statement.bodyAsText
import io.ktor.http.ContentType
import io.ktor.http.HttpHeaders
import io.ktor.http.HttpStatusCode
import io.ktor.http.contentType
import io.ktor.server.testing.testApplication
import io.rhizome.gateway.auth.JwtAuthConfig
import io.rhizome.gateway.http.Readiness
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
import kotlinx.serialization.json.jsonObject
import kotlinx.serialization.json.jsonPrimitive
import java.util.concurrent.ConcurrentHashMap
import kotlin.test.AfterTest
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertTrue

/**
 * Smoke test for the assembled gateway Application. Exercises the
 * same `installGateway` entry point that Main.kt uses - only the
 * dependencies (cluster view, node pool) are in-memory. A fake
 * Rhizome gRPC server stands in for a real data-plane node so we can
 * round-trip `createVertex` -> `vertex(id)` across the full stack.
 */
class GatewayAppTest {
    private val fake = FakeRhizomeService()
    private lateinit var server: Server
    private lateinit var pool: NodeClientPool

    private fun startServer(): String {
        server = NettyServerBuilder.forPort(0).addService(fake).build().start()
        return "127.0.0.1:${server.port}"
    }

    private fun buildRouter(): ShardRouter {
        val addr = startServer()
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

    @Test
    fun `live is always 200 on the assembled app`() = testApplication {
        val router = buildRouter()
        val readiness = Readiness()
        application { installGateway(readiness, router, auth = null) }

        assertEquals(HttpStatusCode.OK, client.get("/live").status)
    }

    @Test
    fun `ready flips after markReady on the assembled app`() = testApplication {
        val router = buildRouter()
        val readiness = Readiness()
        application { installGateway(readiness, router, auth = null) }

        assertEquals(HttpStatusCode.ServiceUnavailable, client.get("/ready").status)
        readiness.markReady()
        assertEquals(HttpStatusCode.OK, client.get("/ready").status)
    }

    @Test
    fun `createVertex then vertex read roundtrips end to end with auth off`() = testApplication {
        val router = buildRouter()
        val readiness = Readiness(initial = true)
        application { installGateway(readiness, router, auth = null) }

        val create = client.post("/graphql") {
            contentType(ContentType.Application.Json)
            setBody(
                """{"query":"mutation { createVertex(input: {id: 1, type: \"user\"}) { id type } }"}""",
            )
        }
        assertEquals(HttpStatusCode.OK, create.status)

        val read = client.post("/graphql") {
            contentType(ContentType.Application.Json)
            setBody("""{"query":"{ vertex(id: 1) { id type } }"}""")
        }
        val body = Json.parseToJsonElement(read.bodyAsText()).jsonObject
        val vertex = body["data"]!!.jsonObject["vertex"]!!.jsonObject
        assertEquals("user", vertex["type"]!!.jsonPrimitive.content)
    }

    @Test
    fun `graphql requires a bearer when auth is configured but health stays open`() = testApplication {
        val secret = "smoke-secret"
        val router = buildRouter()
        val readiness = Readiness(initial = true)
        application { installGateway(readiness, router, auth = JwtAuthConfig(secret)) }

        // Health endpoints must stay open regardless of auth.
        assertEquals(HttpStatusCode.OK, client.get("/live").status)
        assertEquals(HttpStatusCode.OK, client.get("/ready").status)

        val unauthed = client.post("/graphql") {
            contentType(ContentType.Application.Json)
            setBody("""{"query":"{ vertex(id: 1) { id } }"}""")
        }
        assertEquals(HttpStatusCode.Unauthorized, unauthed.status)

        val token = JWT.create().withSubject("alice").sign(Algorithm.HMAC256(secret))
        val authed = client.post("/graphql") {
            contentType(ContentType.Application.Json)
            header(HttpHeaders.Authorization, "Bearer $token")
            setBody("""{"query":"{ vertex(id: 999) { id } }"}""")
        }
        assertEquals(HttpStatusCode.OK, authed.status)
        assertTrue(authed.bodyAsText().contains("\"data\""))
    }

    private class FakeRhizomeService : RhizomeGrpc.RhizomeImplBase() {
        private val vertices: ConcurrentHashMap<Long, Vertex> = ConcurrentHashMap()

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
    }
}
