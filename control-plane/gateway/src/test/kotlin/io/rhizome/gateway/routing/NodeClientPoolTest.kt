package io.rhizome.gateway.routing

import io.grpc.Server
import io.grpc.netty.shaded.io.grpc.netty.NettyChannelBuilder
import io.grpc.netty.shaded.io.grpc.netty.NettyServerBuilder
import io.grpc.stub.StreamObserver
import io.rhizome.proto.v1.GetVertexRequest
import io.rhizome.proto.v1.RhizomeGrpc
import io.rhizome.proto.v1.Vertex
import io.rhizome.proto.v1.VertexResponse
import kotlinx.coroutines.guava.await
import kotlinx.coroutines.test.runTest
import java.util.concurrent.ConcurrentLinkedQueue
import kotlin.test.AfterTest
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith
import kotlin.test.assertTrue

class NodeClientPoolTest {
    private val fake = FakeRhizomeService()
    private lateinit var server: Server
    private lateinit var pool: NodeClientPool

    private fun startServer(): String {
        server = NettyServerBuilder.forPort(0).addService(fake).build().start()
        return "127.0.0.1:${server.port}"
    }

    @AfterTest
    fun tearDown() {
        if (::pool.isInitialized) pool.close()
        if (::server.isInitialized) server.shutdownNow()
    }

    @Test
    fun `stub roundtrips a get vertex call to the registered node`() = runTest {
        val addr = startServer()
        pool = NodeClientPool()
        pool.register(nodeId = 7, address = addr)

        val resp = pool.stub(7).getVertex(GetVertexRequest.newBuilder().setId(42).build()).await()

        assertEquals(42, resp.vertex.id)
        assertEquals(listOf(42L), fake.getVertexCalls.map { it.id })
    }

    @Test
    fun `calling into an unregistered node fails fast`() = runTest {
        pool = NodeClientPool()
        assertFailsWith<IllegalStateException> {
            pool.stub(nodeId = 99)
        }
    }

    @Test
    fun `re-registering with the same address keeps the existing channel`() = runTest {
        var built = 0
        pool = NodeClientPool(channelFactory = { addr ->
            built += 1
            NettyChannelBuilder.forTarget(addr).usePlaintext().build()
        })
        pool.register(1, "127.0.0.1:65100")
        pool.register(1, "127.0.0.1:65100")
        assertEquals(1, built)
    }

    @Test
    fun `re-registering with a new address rebuilds the channel`() = runTest {
        var built = 0
        pool = NodeClientPool(channelFactory = { addr ->
            built += 1
            NettyChannelBuilder.forTarget(addr).usePlaintext().build()
        })
        pool.register(1, "127.0.0.1:65101")
        pool.register(1, "127.0.0.1:65102")
        assertEquals(2, built)
    }

    @Test
    fun `deregister drops the node from the pool`() = runTest {
        pool = NodeClientPool(channelFactory = { addr ->
            NettyChannelBuilder.forTarget(addr).usePlaintext().build()
        })
        pool.register(1, "127.0.0.1:65103")
        assertTrue(1L in pool.registeredNodes())
        pool.deregister(1)
        assertTrue(pool.registeredNodes().isEmpty())
    }

    private class FakeRhizomeService : RhizomeGrpc.RhizomeImplBase() {
        val getVertexCalls: MutableCollection<GetVertexRequest> = ConcurrentLinkedQueue()

        override fun getVertex(req: GetVertexRequest, obs: StreamObserver<VertexResponse>) {
            getVertexCalls.add(req)
            val v = Vertex.newBuilder().setId(req.id).setVertexType("test").build()
            obs.onNext(VertexResponse.newBuilder().setVertex(v).build())
            obs.onCompleted()
        }
    }
}
