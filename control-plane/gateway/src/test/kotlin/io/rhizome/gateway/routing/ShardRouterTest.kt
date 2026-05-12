package io.rhizome.gateway.routing

import io.grpc.ManagedChannel
import io.grpc.netty.shaded.io.grpc.netty.NettyChannelBuilder
import kotlinx.coroutines.test.runTest
import kotlin.test.AfterTest
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith
import kotlin.test.assertTrue

class ShardRouterTest {
    // We never actually dial anything in these tests; we exercise the
    // routing algebra and the pool's bookkeeping. Netty lets us build
    // channels cheaply without having to wire an in-process transport.
    private lateinit var pool: NodeClientPool

    private fun nettyFactory(): (String) -> ManagedChannel = { addr ->
        NettyChannelBuilder.forTarget(addr).usePlaintext().build()
    }

    @AfterTest
    fun tearDown() {
        if (::pool.isInitialized) pool.close()
    }

    @Test
    fun `shardFor is vertex_id mod shardCount`() {
        pool = NodeClientPool(nettyFactory())
        val router = ShardRouter(InMemoryClusterView(), pool, shardCount = 4)
        assertEquals(0L, router.shardFor(0))
        assertEquals(1L, router.shardFor(5))
        assertEquals(3L, router.shardFor(7))
    }

    @Test
    fun `shardFor handles negative vertex ids with floorMod`() {
        pool = NodeClientPool(nettyFactory())
        val router = ShardRouter(InMemoryClusterView(), pool, shardCount = 4)
        assertTrue(router.shardFor(-1) in 0..3)
        assertTrue(router.shardFor(-5) in 0..3)
    }

    @Test
    fun `shardCount must be positive`() {
        pool = NodeClientPool(nettyFactory())
        assertFailsWith<IllegalArgumentException> {
            ShardRouter(InMemoryClusterView(), pool, shardCount = 0)
        }
    }

    @Test
    fun `route resolves to the leader stub`() = runTest {
        val view = InMemoryClusterView(
            initialNodes = mapOf(
                1L to NodeEntry(1, "127.0.0.1:65201", "127.0.0.1:65202"),
                2L to NodeEntry(2, "127.0.0.1:65203", "127.0.0.1:65204"),
            ),
            initialShards = mapOf(
                0L to ShardEntry(0, listOf(1, 2), leader = 2),
                1L to ShardEntry(1, listOf(1, 2), leader = 1),
            ),
        )
        pool = NodeClientPool(nettyFactory())
        pool.register(1, "127.0.0.1:65201")
        pool.register(2, "127.0.0.1:65203")
        val router = ShardRouter(view, pool, shardCount = 2)

        val r0 = router.route(vertexId = 4)
        assertEquals(0L, r0.shardId)
        assertEquals(2L, r0.leaderNodeId)
        assertEquals("127.0.0.1:65203", r0.leaderAddress)

        val r1 = router.route(vertexId = 5)
        assertEquals(1L, r1.shardId)
        assertEquals(1L, r1.leaderNodeId)
    }

    @Test
    fun `route fails when the target shard is missing from the view`() = runTest {
        pool = NodeClientPool(nettyFactory())
        val router = ShardRouter(InMemoryClusterView(), pool, shardCount = 4)
        val ex = assertFailsWith<RoutingException> { router.route(vertexId = 0) }
        assertTrue(ex.message!!.contains("shard 0"), ex.message)
    }

    @Test
    fun `route fails when the shard has no elected leader`() = runTest {
        val view = InMemoryClusterView(
            initialShards = mapOf(0L to ShardEntry(0, listOf(1, 2), leader = null)),
        )
        pool = NodeClientPool(nettyFactory())
        val router = ShardRouter(view, pool, shardCount = 1)
        val ex = assertFailsWith<RoutingException> { router.route(vertexId = 0) }
        assertTrue(ex.message!!.contains("no elected leader"), ex.message)
    }

    @Test
    fun `route fails when the leader has no node entry yet`() = runTest {
        val view = InMemoryClusterView(
            initialShards = mapOf(0L to ShardEntry(0, listOf(1), leader = 1)),
            // nodes map intentionally empty - shard points at a node
            // the gateway hasn't learned about yet.
        )
        pool = NodeClientPool(nettyFactory())
        val router = ShardRouter(view, pool, shardCount = 1)
        val ex = assertFailsWith<RoutingException> { router.route(vertexId = 0) }
        assertTrue(ex.message!!.contains("no node entry"), ex.message)
    }

    @Test
    fun `route fails when the leader is not registered in the pool`() = runTest {
        val view = InMemoryClusterView(
            initialNodes = mapOf(1L to NodeEntry(1, "127.0.0.1:65205", "127.0.0.1:65206")),
            initialShards = mapOf(0L to ShardEntry(0, listOf(1), leader = 1)),
        )
        pool = NodeClientPool(nettyFactory())
        // deliberately skip pool.register - view knows about the node,
        // pool does not: the join race we expect during bootstrap.
        val router = ShardRouter(view, pool, shardCount = 1)
        val ex = assertFailsWith<RoutingException> { router.route(vertexId = 0) }
        assertTrue(ex.message!!.contains("not registered"), ex.message)
    }
}
