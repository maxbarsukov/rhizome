package io.rhizome.orchestrator.deadlock

import com.google.protobuf.ByteString
import io.grpc.Server
import io.grpc.netty.shaded.io.grpc.netty.NettyServerBuilder
import io.grpc.stub.StreamObserver
import io.rhizome.orchestrator.registry.InMemoryNodeRegistry
import io.rhizome.orchestrator.registry.InMemoryShardRegistry
import io.rhizome.orchestrator.registry.NodeEntry
import io.rhizome.orchestrator.registry.ShardEntry
import io.rhizome.proto.v1.DeadlockAbortRequest
import io.rhizome.proto.v1.DeadlockAbortResponse
import io.rhizome.proto.v1.DeadlockServiceGrpc
import kotlinx.coroutines.sync.Mutex
import kotlinx.coroutines.sync.withLock
import kotlinx.coroutines.test.runTest
import kotlin.test.AfterTest
import kotlin.test.BeforeTest
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertTrue

/**
 * Wire-level integration for the detector's outbound half. Stands up a mock
 * shard in-process on an ephemeral port, runs a real [DeadlockClientPool]
 * against it, and proves a [DeadlockEngine] tick over a cycle-containing
 * graph ends as a gRPC Abort(tx_id, shard_id) on the right shard.
 * Companion: [DeadlockReceiverTest] covers the inbound half.
 */
class DeadlockWireE2ETest {
    private lateinit var shardServer: Server
    private lateinit var receivedAborts: MutableList<DeadlockAbortRequest>
    private val recordMutex = Mutex()

    @BeforeTest
    fun setUp() {
        receivedAborts = mutableListOf()
        shardServer = NettyServerBuilder.forPort(0)
            .addService(MockShardAbortService())
            .build()
            .start()
    }

    @AfterTest
    fun tearDown() {
        shardServer.shutdownNow()
    }

    @Test
    fun `engine tick sends Abort over real gRPC to the target shard`() = runTest {
        val shardAddr = "127.0.0.1:${shardServer.port}"

        // Populate the graph with a cross-shard cycle so the engine
        // picks exactly one victim. Tx 1 has op_count=1, tx 2 has
        // op_count=5; the selector minimises op_count*age, so tx 1
        // wins the victim slot.
        val graph = GlobalWaitGraph()
        graph.ingest(
            ShardSnapshot(
                shardId = 0,
                epochMs = 0,
                edges = listOf(
                    WaitEdge(1L, 2L, ByteString.copyFromUtf8("k1"), 0),
                    WaitEdge(2L, 1L, ByteString.copyFromUtf8("k2"), 0),
                ),
                costs = mapOf(
                    1L to TxCost(1, 100),
                    2L to TxCost(5, 100),
                ),
            ),
        )

        // Shard 0 is backed by node id=10, whose clientAddr points at
        // the mock server's ephemeral port.
        val shards = InMemoryShardRegistry().also {
            it.put(ShardEntry(id = 0, replicas = listOf(10), leader = 10))
        }
        val nodes = InMemoryNodeRegistry().also {
            it.put(NodeEntry(id = 10, clientAddr = shardAddr, peerAddr = "ignored"))
        }

        val pool = DeadlockClientPool()
        try {
            val engine = DeadlockEngine(
                graph = graph,
                shards = shards,
                nodes = nodes,
                clientPool = pool,
                config = DeadlockEngineConfig(clock = { 1_000L }),
                autoStart = false,
            )

            val dispatches = engine.tick()

            // One cycle, one victim, one fan-out target (shard 0).
            assertEquals(1, dispatches.size)
            val d = dispatches.single()
            assertEquals(1L, d.victim)
            assertEquals(listOf(0 to shardAddr), d.dispatched)
            assertTrue(d.failed.isEmpty(), "no gRPC-level failures: ${d.failed}")

            // And the mock shard actually received one Abort RPC.
            val recorded = recordMutex.withLock { receivedAborts.toList() }
            assertEquals(1, recorded.size)
            val abort = recorded.single()
            assertEquals(1L, abort.txId)
            assertEquals(0, abort.shardId)
            assertTrue(
                abort.reason.contains("->"),
                "reason line should describe the cycle: ${abort.reason}",
            )
        } finally {
            pool.close()
        }
    }

    @Test
    fun `engine tick on healthy graph makes zero Abort RPCs`() = runTest {
        val shardAddr = "127.0.0.1:${shardServer.port}"
        val graph = GlobalWaitGraph()
        // Acyclic chain: 1 -> 2 -> 3. No cycle, no victim, no Abort.
        graph.ingest(
            ShardSnapshot(
                shardId = 0,
                epochMs = 0,
                edges = listOf(
                    WaitEdge(1L, 2L, ByteString.copyFromUtf8("k"), 0),
                    WaitEdge(2L, 3L, ByteString.copyFromUtf8("k"), 0),
                ),
                costs = mapOf(
                    1L to TxCost(1, 100),
                    2L to TxCost(2, 100),
                    3L to TxCost(3, 100),
                ),
            ),
        )
        val shards = InMemoryShardRegistry().also {
            it.put(ShardEntry(id = 0, replicas = listOf(10), leader = 10))
        }
        val nodes = InMemoryNodeRegistry().also {
            it.put(NodeEntry(id = 10, clientAddr = shardAddr, peerAddr = "ignored"))
        }
        val pool = DeadlockClientPool()
        try {
            val engine = DeadlockEngine(
                graph = graph,
                shards = shards,
                nodes = nodes,
                clientPool = pool,
                config = DeadlockEngineConfig(clock = { 1_000L }),
                autoStart = false,
            )
            assertTrue(engine.tick().isEmpty())
            val recorded = recordMutex.withLock { receivedAborts.toList() }
            assertTrue(recorded.isEmpty(), "no cycle -> no Abort: got $recorded")
        } finally {
            pool.close()
        }
    }

    /**
     * Mock shard-side `DeadlockService.Abort` handler. In production
     * this is `rhizome-node::services::deadlock::DeadlockServiceState`
     * in Rust; here we only need to record what came in so the test
     * can assert on it.
     */
    private inner class MockShardAbortService :
        DeadlockServiceGrpc.DeadlockServiceImplBase() {
        override fun abort(
            request: DeadlockAbortRequest,
            responseObserver: StreamObserver<DeadlockAbortResponse>,
        ) {
            // The real node poisons the tx and returns ok=true. We
            // only care about capturing the request here.
            kotlinx.coroutines.runBlocking {
                recordMutex.withLock { receivedAborts.add(request) }
            }
            responseObserver.onNext(
                DeadlockAbortResponse.newBuilder().setOk(true).setAlready(false).build(),
            )
            responseObserver.onCompleted()
        }
    }
}
