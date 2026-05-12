package io.rhizome.orchestrator.deadlock

import com.google.protobuf.ByteString
import io.grpc.ManagedChannel
import io.grpc.Server
import io.grpc.netty.shaded.io.grpc.netty.NettyChannelBuilder
import io.grpc.netty.shaded.io.grpc.netty.NettyServerBuilder
import io.grpc.stub.StreamObserver
import io.rhizome.orchestrator.metastore.MetastoreClient
import io.rhizome.orchestrator.registry.InMemoryNodeRegistry
import io.rhizome.orchestrator.registry.InMemoryShardRegistry
import io.rhizome.orchestrator.registry.NodeEntry
import io.rhizome.orchestrator.registry.ShardEntry
import io.rhizome.proto.v1.Command
import io.rhizome.proto.v1.DeadlockAbortRequest
import io.rhizome.proto.v1.DeadlockAbortResponse
import io.rhizome.proto.v1.DeadlockServiceGrpc
import io.rhizome.proto.v1.DeadlockTxCost
import io.rhizome.proto.v1.DeadlockWaitEdge
import io.rhizome.proto.v1.KvEntry
import io.rhizome.proto.v1.ProposeResponse
import io.rhizome.proto.v1.ReportWaitsRequest
import io.rhizome.proto.v1.WatchEvent
import kotlinx.coroutines.flow.Flow
import kotlinx.coroutines.flow.emptyFlow
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.sync.Mutex
import kotlinx.coroutines.sync.withLock
import kotlinx.coroutines.test.runTest
import java.util.concurrent.atomic.AtomicLong
import kotlin.test.AfterTest
import kotlin.test.BeforeTest
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertTrue

/**
 * End-to-end coverage for the hybrid deadlock-detection slow-path
 * pipeline (see ADR-003 slow-path, ADR-005, ADR-007 L3 orchestrator).
 * All three legs are exercised across real gRPC sockets:
 *
 *   1. **Shard -> orchestrator ingestion.** A blocking
 *      [DeadlockServiceGrpc] stub (standing in for `rhizome-node`'s
 *      reporter) sends a [ReportWaitsRequest] to the live
 *      [DeadlockReceiver] gRPC server. The receiver translates it
 *      to a `Command::PutWait` and proposes it through a
 *      [MetastoreClient]. Here the client is an
 *      [InMemoryMetastoreClient] that mimics the Rust state machine -
 *      same on-the-wire JSON, same `/control/deadlock/wait/{shardId}` prefix.
 *
 *   2. **Engine read path.** The very same in-memory metastore is
 *      read back via [MetastoreWaitGraphSource]. A single
 *      [DeadlockEngine.tick] over that snapshot must see the
 *      cross-shard cycle, pick the lower-cost victim and stamp the
 *      cooldown into [MetastoreAbortLog].
 *
 *   3. **Orchestrator -> shard fan-out.** The engine resolves the
 *      target shards through the registries and fires the resulting
 *      `DeadlockService.Abort` over real gRPC at a mock shard
 *      (also in-process, ephemeral port). The mock shard records
 *      what it received and the test asserts on (txId, shardId,
 *      reason).
 *
 * Two replicas are exercised: replica A is leader (LeadershipGate
 * always-true), replica B is the same engine wired with
 * `LeadershipGate.NeverLeader` to prove follower replicas
 * short-circuit despite seeing the same metastore state. Together
 * with [DeadlockReceiverTest] (inbound) and [DeadlockWireE2ETest]
 * (outbound over a local in-memory graph) this closes the wire
 * contract from both sides plus the metastore round-trip.
 */
class HybridDeadlockE2ETest {
    private lateinit var receiver: Server
    private lateinit var receiverChannel: ManagedChannel
    private lateinit var shard0Server: Server
    private lateinit var shard1Server: Server
    private lateinit var shard0Aborts: MutableList<DeadlockAbortRequest>
    private lateinit var shard1Aborts: MutableList<DeadlockAbortRequest>
    private val abortMutex = Mutex()
    private lateinit var metastore: InMemoryMetastoreClient

    @BeforeTest
    fun setUp() {
        shard0Aborts = mutableListOf()
        shard1Aborts = mutableListOf()
        shard0Server = NettyServerBuilder.forPort(0)
            .addService(MockShardAbortService(shard0Aborts))
            .build()
            .start()
        shard1Server = NettyServerBuilder.forPort(0)
            .addService(MockShardAbortService(shard1Aborts))
            .build()
            .start()

        metastore = InMemoryMetastoreClient()
        receiver = NettyServerBuilder.forPort(0)
            .addService(
                DeadlockReceiver(
                    client = metastore,
                    clock = { FIXED_NOW_MS },
                    ttlMs = WAIT_TTL_MS,
                ),
            )
            .build()
            .start()
        receiverChannel = NettyChannelBuilder.forTarget("127.0.0.1:${receiver.port}")
            .usePlaintext()
            .build()
    }

    @AfterTest
    fun tearDown() {
        receiverChannel.shutdownNow()
        receiver.shutdownNow()
        shard0Server.shutdownNow()
        shard1Server.shutdownNow()
    }

    @Test
    fun `cross-shard cycle reported by both shards leads to one Abort`() = runTest {
        val shard0Addr = "127.0.0.1:${shard0Server.port}"
        val shard1Addr = "127.0.0.1:${shard1Server.port}"

        // Two-shard cycle: tx 1 waits for tx 2 on shard 0; tx 2 waits
        // for tx 1 on shard 1. op_count tx1=1 tx2=5 -> tx1 picked as
        // victim (lower cost x age).
        sendReport(
            shardId = 0,
            edges = listOf(WaitEdgeProto(1, 2, byteArrayOf(0x6B))),
            costs = listOf(TxCostProto(1, 1, 100), TxCostProto(2, 5, 100)),
        )
        sendReport(
            shardId = 1,
            edges = listOf(WaitEdgeProto(2, 1, byteArrayOf(0x6B))),
            costs = listOf(TxCostProto(1, 1, 100), TxCostProto(2, 5, 100)),
        )
        waitForProposeCount(2)

        val shards = InMemoryShardRegistry().apply {
            put(ShardEntry(id = 0, replicas = listOf(10), leader = 10))
            put(ShardEntry(id = 1, replicas = listOf(11), leader = 11))
        }
        val nodes = InMemoryNodeRegistry().apply {
            put(NodeEntry(id = 10, clientAddr = shard0Addr, peerAddr = "ignored"))
            put(NodeEntry(id = 11, clientAddr = shard1Addr, peerAddr = "ignored"))
        }
        val pool = DeadlockClientPool()
        try {
            val engine = DeadlockEngine(
                graph = MetastoreWaitGraphSource(metastore),
                shards = shards,
                nodes = nodes,
                clientPool = pool,
                leadership = LeadershipGate.AlwaysLeader,
                abortLog = MetastoreAbortLog(metastore),
                config = DeadlockEngineConfig(clock = { FIXED_NOW_MS + 1_000L }),
                autoStart = false,
            )

            val dispatches = engine.tick()

            assertEquals(1, dispatches.size, "exactly one cycle dispatched")
            val d = dispatches.single()
            assertEquals(1L, d.victim, "lower-cost tx picked as victim")
            assertTrue(d.failed.isEmpty(), "no gRPC failures: ${d.failed}")
            // Victim tx 1 was reported on both shards, so the abort
            // fans out to both target shards.
            assertEquals(setOf(0, 1), d.dispatched.map { it.first }.toSet())

            val s0 = abortMutex.withLock { shard0Aborts.toList() }
            val s1 = abortMutex.withLock { shard1Aborts.toList() }
            assertEquals(1, s0.size, "shard 0 received exactly one Abort")
            assertEquals(1, s1.size, "shard 1 received exactly one Abort")
            assertEquals(1L, s0.single().txId)
            assertEquals(1L, s1.single().txId)
            assertEquals(0, s0.single().shardId)
            assertEquals(1, s1.single().shardId)

            // The abort log persisted the cooldown into the metastore
            // - a future failover replica reads this prefix instead of
            // re-electing the same victim.
            val aborts = metastore.snapshotPrefix(ABORT_PREFIX)
            assertEquals(1, aborts.size, "abort log entry recorded")

            // Second tick on the unchanged graph is a no-op: the local
            // cooldown set covers tx 1 until the cooldown window
            // expires, and the cycle never produces a duplicate Abort.
            val again = engine.tick()
            assertTrue(again.isEmpty(), "cooldown blocks re-abort: $again")
            val s0Again = abortMutex.withLock { shard0Aborts.toList() }
            assertEquals(1, s0Again.size, "no duplicate Abort to shard 0 on second tick")
        } finally {
            pool.close()
        }
    }

    @Test
    fun `follower replica with NeverLeader gate skips fan-out even with cycle in metastore`() = runTest {
        val shard0Addr = "127.0.0.1:${shard0Server.port}"

        sendReport(
            shardId = 0,
            edges = listOf(
                WaitEdgeProto(1, 2, byteArrayOf(0x6B)),
                WaitEdgeProto(2, 1, byteArrayOf(0x6B)),
            ),
            costs = listOf(TxCostProto(1, 1, 100), TxCostProto(2, 5, 100)),
        )
        waitForProposeCount(1)

        val shards = InMemoryShardRegistry().apply {
            put(ShardEntry(id = 0, replicas = listOf(10), leader = 10))
        }
        val nodes = InMemoryNodeRegistry().apply {
            put(NodeEntry(id = 10, clientAddr = shard0Addr, peerAddr = "ignored"))
        }
        val pool = DeadlockClientPool()
        try {
            val engine = DeadlockEngine(
                graph = MetastoreWaitGraphSource(metastore),
                shards = shards,
                nodes = nodes,
                clientPool = pool,
                leadership = LeadershipGate.NeverLeader,
                abortLog = MetastoreAbortLog(metastore),
                config = DeadlockEngineConfig(clock = { FIXED_NOW_MS + 1_000L }),
                autoStart = false,
            )

            val dispatches = engine.tick()
            assertTrue(dispatches.isEmpty(), "follower must not dispatch: $dispatches")
            val sent = abortMutex.withLock { shard0Aborts.toList() }
            assertTrue(sent.isEmpty(), "no Abort RPCs from a follower replica: $sent")
            assertTrue(metastore.snapshotPrefix(ABORT_PREFIX).isEmpty(), "follower must not record cooldown")
        } finally {
            pool.close()
        }
    }

    private fun sendReport(
        shardId: Int,
        edges: List<WaitEdgeProto>,
        costs: List<TxCostProto>,
    ) {
        val req = ReportWaitsRequest.newBuilder().setShardId(shardId).setEpochMs(FIXED_NOW_MS)
        for (e in edges) {
            req.addEdges(
                DeadlockWaitEdge.newBuilder()
                    .setWaiterTxId(e.waiter)
                    .setHolderTxId(e.holder)
                    .setLockKey(ByteString.copyFrom(e.lockKey))
                    .setRecordedMs(FIXED_NOW_MS)
                    .build(),
            )
        }
        for (c in costs) {
            req.addCosts(
                DeadlockTxCost.newBuilder()
                    .setTxId(c.txId)
                    .setOpCount(c.opCount)
                    .setStartedMs(c.startedMs)
                    .build(),
            )
        }
        DeadlockServiceGrpc.newBlockingStub(receiverChannel).reportWaits(req.build())
    }

    private fun waitForProposeCount(target: Int) {
        repeat(POLL_ITERATIONS) {
            if (metastore.proposeCount() >= target) return
            Thread.sleep(POLL_STEP_MS)
        }
        error("metastore never received $target proposes (got ${metastore.proposeCount()})")
    }

    private data class WaitEdgeProto(val waiter: Long, val holder: Long, val lockKey: ByteArray)
    private data class TxCostProto(val txId: Long, val opCount: Long, val startedMs: Long)

    private inner class MockShardAbortService(
        private val sink: MutableList<DeadlockAbortRequest>,
    ) : DeadlockServiceGrpc.DeadlockServiceImplBase() {
        override fun abort(
            request: DeadlockAbortRequest,
            responseObserver: StreamObserver<DeadlockAbortResponse>,
        ) {
            runBlocking { abortMutex.withLock { sink.add(request) } }
            responseObserver.onNext(
                DeadlockAbortResponse.newBuilder().setOk(true).setAlready(false).build(),
            )
            responseObserver.onCompleted()
        }
    }

    companion object {
        private const val FIXED_NOW_MS = 1_700_000_000_000L
        private const val WAIT_TTL_MS = 4_000L
        private const val POLL_ITERATIONS = 100
        private const val POLL_STEP_MS = 20L
        private const val ABORT_PREFIX = "/control/deadlock/aborts/"
    }
}

/**
 * Tiny in-process metastore stub: enough fidelity to round-trip the
 * Kotlin-side commands `DeadlockReceiver` and `MetastoreAbortLog`
 * actually emit. Stores every applied write as a UTF-8 KV under the
 * Rust-compatible prefixes so [MetastoreWaitGraphSource] reads back
 * the exact same bytes the Rust state machine would have produced.
 *
 * Not a full state machine - `RecordAbort` and `PutWait` are the only
 * commands it actually decodes; `Cmd::AcquireLeader/RenewLeader/...`
 * are not used in this test, so the propose stub is permissive but
 * leader-related commands are unimplemented.
 */
private class InMemoryMetastoreClient : MetastoreClient {
    private val kv = mutableMapOf<String, ByteString>()
    private val mutex = Mutex()
    private val modIndex = AtomicLong(0L)
    private val proposes = AtomicLong(0L)

    fun proposeCount(): Long = proposes.get()

    suspend fun snapshotPrefix(prefix: String): List<KvEntry> = mutex.withLock {
        kv.entries
            .filter { it.key.startsWith(prefix) }
            .map { (k, v) ->
                KvEntry.newBuilder()
                    .setKey(k)
                    .setValue(v)
                    .setModIndex(modIndex.get())
                    .build()
            }
    }

    override suspend fun propose(cmd: Command): ProposeResponse {
        proposes.incrementAndGet()
        when {
            cmd.hasPutWait() -> {
                val key = WAIT_PREFIX + cmd.putWait.shardId
                mutex.withLock {
                    kv[key] = cmd.putWait.snapshotJson
                    modIndex.incrementAndGet()
                }
            }
            cmd.hasRecordAbort() -> {
                val key = ABORT_PREFIX + cmd.recordAbort.txId
                // The exact bytes don't matter for this test - only
                // the presence of the entry is asserted on. Encode a
                // small JSON object so future readers can decode it
                // through MetastoreCodec without surprises.
                val payload = """{"tx_id":${cmd.recordAbort.txId},"chosen_at_ms":${cmd.recordAbort.nowMs}}"""
                mutex.withLock {
                    kv[key] = ByteString.copyFromUtf8(payload)
                    modIndex.incrementAndGet()
                }
            }
            else -> {
                // Acquire/Renew/Release/DeleteWait: not used in this
                // test, but harmless to accept silently rather than
                // throw - the leader-elector is not exercised here.
            }
        }
        return ProposeResponse.newBuilder().setAppliedIndex(modIndex.get()).build()
    }

    override suspend fun read(key: String, linearizable: Boolean): ByteString? = mutex.withLock {
        kv[key]
    }

    override suspend fun readPrefix(prefix: String, linearizable: Boolean): List<KvEntry> =
        snapshotPrefix(prefix)

    override fun watch(prefix: String, sinceIndex: Long): Flow<WatchEvent> = emptyFlow()

    override fun close() = Unit

    companion object {
        private const val WAIT_PREFIX = "/control/deadlock/wait/"
        private const val ABORT_PREFIX = "/control/deadlock/aborts/"
    }
}
