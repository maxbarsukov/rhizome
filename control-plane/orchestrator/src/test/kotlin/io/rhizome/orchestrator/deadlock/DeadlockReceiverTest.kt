package io.rhizome.orchestrator.deadlock

import com.google.protobuf.ByteString
import io.grpc.ManagedChannel
import io.grpc.Server
import io.grpc.StatusRuntimeException
import io.grpc.netty.shaded.io.grpc.netty.NettyChannelBuilder
import io.grpc.netty.shaded.io.grpc.netty.NettyServerBuilder
import io.rhizome.orchestrator.metastore.MetastoreClient
import io.rhizome.orchestrator.metastore.MetastoreCodec
import io.rhizome.orchestrator.metastore.WaitSnapshotJson
import io.rhizome.proto.v1.Command
import io.rhizome.proto.v1.DeadlockAbortRequest
import io.rhizome.proto.v1.DeadlockServiceGrpc
import io.rhizome.proto.v1.DeadlockTxCost
import io.rhizome.proto.v1.DeadlockWaitEdge
import io.rhizome.proto.v1.KvEntry
import io.rhizome.proto.v1.ProposeResponse
import io.rhizome.proto.v1.ReportWaitsRequest
import io.rhizome.proto.v1.WatchEvent
import kotlinx.coroutines.flow.Flow
import kotlinx.coroutines.flow.emptyFlow
import kotlinx.coroutines.sync.Mutex
import kotlinx.coroutines.sync.withLock
import kotlinx.serialization.decodeFromString
import kotlin.test.AfterTest
import kotlin.test.BeforeTest
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith
import kotlin.test.assertTrue

class DeadlockReceiverTest {
    private lateinit var server: Server
    private lateinit var channel: ManagedChannel
    private lateinit var client: CapturingClient

    @BeforeTest
    fun setUp() {
        client = CapturingClient()
        server = NettyServerBuilder.forPort(0)
            .addService(
                DeadlockReceiver(
                    client = client,
                    clock = { FIXED_NOW_MS },
                    ttlMs = 400L,
                ),
            )
            .build()
            .start()
        channel = NettyChannelBuilder.forTarget("127.0.0.1:${server.port}")
            .usePlaintext()
            .build()
    }

    @AfterTest
    fun tearDown() {
        channel.shutdownNow()
        server.shutdownNow()
    }

    @Test
    fun `reportWaits proposes PutWait with byte-parity WaitSnapshot`() {
        val req = ReportWaitsRequest.newBuilder()
            .setShardId(3)
            .setEpochMs(1000)
            .addEdges(
                DeadlockWaitEdge.newBuilder()
                    .setWaiterTxId(1).setHolderTxId(2)
                    .setLockKey(ByteString.copyFrom(byteArrayOf(0xDE.toByte(), 0xAD.toByte())))
                    .setRecordedMs(900).build(),
            )
            .addCosts(
                DeadlockTxCost.newBuilder()
                    .setTxId(1).setOpCount(4).setStartedMs(100).build(),
            )
            .addCosts(
                DeadlockTxCost.newBuilder()
                    .setTxId(2).setOpCount(3).setStartedMs(200).build(),
            )
            .build()

        DeadlockServiceGrpc.newBlockingStub(channel).reportWaits(req)

        // Ingest is async (the receiver hops off the grpc callback thread).
        waitForFirstPropose()
        val proposed = client.commands()
        assertEquals(1, proposed.size, "exactly one PutWait proposed")
        val cmd = proposed.single()
        assertTrue(cmd.hasPutWait(), "command is PutWait oneof")
        val put = cmd.putWait
        assertEquals(3, put.shardId)

        val snap = MetastoreCodec.json.decodeFromString<WaitSnapshotJson>(
            put.snapshotJson.toStringUtf8(),
        )
        assertEquals(3, snap.shardId)
        assertEquals(1, snap.edges.size)
        assertEquals(1L, snap.edges[0].waiter)
        assertEquals(2L, snap.edges[0].holder)
        assertEquals("dead", snap.edges[0].lockKeyHex)
        assertEquals(2, snap.costs.size)
        assertEquals(4L, snap.costs.first { it.txId == 1L }.opCount)
        assertEquals(3L, snap.costs.first { it.txId == 2L }.opCount)
        assertEquals(FIXED_NOW_MS, snap.reportedAtMs)
        assertEquals(FIXED_NOW_MS + 400L, snap.expireMs)
    }

    @Test
    fun `abort on orchestrator is UNIMPLEMENTED`() {
        val err = assertFailsWith<StatusRuntimeException> {
            DeadlockServiceGrpc.newBlockingStub(channel).abort(
                DeadlockAbortRequest.newBuilder().setTxId(1).setShardId(0).build(),
            )
        }
        assertEquals(io.grpc.Status.Code.UNIMPLEMENTED, err.status.code)
    }

    @Test
    fun `reportWaits with no edges still proposes empty PutWait`() {
        val req = ReportWaitsRequest.newBuilder()
            .setShardId(0).setEpochMs(1).build()
        DeadlockServiceGrpc.newBlockingStub(channel).reportWaits(req)
        waitForFirstPropose()
        val cmd = client.commands().single()
        assertTrue(cmd.hasPutWait())
        val snap = MetastoreCodec.json.decodeFromString<WaitSnapshotJson>(
            cmd.putWait.snapshotJson.toStringUtf8(),
        )
        assertTrue(snap.edges.isEmpty())
        assertTrue(snap.costs.isEmpty())
    }

    @Test
    fun `propose failure propagates as INTERNAL`() {
        client.failWith(IllegalStateException("raft down"))
        val req = ReportWaitsRequest.newBuilder().setShardId(0).setEpochMs(1).build()
        val err = assertFailsWith<StatusRuntimeException> {
            DeadlockServiceGrpc.newBlockingStub(channel).reportWaits(req)
        }
        assertEquals(io.grpc.Status.Code.INTERNAL, err.status.code)
        assertTrue(err.status.description?.contains("raft down") == true)
    }

    private fun waitForFirstPropose() {
        repeat(POLL_ITERATIONS) {
            if (client.commands().isNotEmpty()) return
            Thread.sleep(POLL_STEP_MS)
        }
    }

    private class CapturingClient : MetastoreClient {
        private val mutex = Mutex()
        private val recorded = mutableListOf<Command>()

        @Volatile
        private var failure: Throwable? = null

        fun failWith(t: Throwable) {
            failure = t
        }

        fun commands(): List<Command> = runBlocking { mutex.withLock { recorded.toList() } }

        override suspend fun propose(cmd: Command): ProposeResponse {
            failure?.let { throw it }
            mutex.withLock { recorded.add(cmd) }
            return ProposeResponse.newBuilder().setAppliedIndex(1).build()
        }

        override suspend fun read(key: String, linearizable: Boolean): ByteString? = null

        override suspend fun readPrefix(prefix: String, linearizable: Boolean): List<KvEntry> =
            emptyList()

        override fun watch(prefix: String, sinceIndex: Long): Flow<WatchEvent> = emptyFlow()

        override fun close() = Unit
    }

    companion object {
        private const val POLL_ITERATIONS = 50
        private const val POLL_STEP_MS = 20L
        private const val FIXED_NOW_MS = 1_700_000_000_000L
    }
}

private fun <T> runBlocking(block: suspend () -> T): T =
    kotlinx.coroutines.runBlocking { block() }
