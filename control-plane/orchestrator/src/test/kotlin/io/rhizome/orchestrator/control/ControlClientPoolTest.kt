package io.rhizome.orchestrator.control

import io.grpc.Server
import io.grpc.netty.shaded.io.grpc.netty.NettyServerBuilder
import io.grpc.stub.StreamObserver
import io.rhizome.proto.v1.AddReplicaRequest
import io.rhizome.proto.v1.ControlAck
import io.rhizome.proto.v1.ControlServiceGrpc
import io.rhizome.proto.v1.CreateShardRequest
import io.rhizome.proto.v1.GetNodeStatusRequest
import io.rhizome.proto.v1.NodeStatus
import io.rhizome.proto.v1.RemoveReplicaRequest
import io.rhizome.proto.v1.TakeSnapshotRequest
import io.rhizome.proto.v1.TransferLeaderRequest
import kotlinx.coroutines.test.runTest
import java.util.concurrent.ConcurrentLinkedQueue
import kotlin.test.AfterTest
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith
import kotlin.test.assertTrue

class ControlClientPoolTest {
    private val fake = FakeControlService()
    private lateinit var server: Server
    private lateinit var pool: ControlClientPool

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
    fun `addReplica forwards the request to the registered node`() = runTest {
        val addr = startServer()
        pool = ControlClientPool()
        pool.register(nodeId = 7, address = addr)

        val req = AddReplicaRequest.newBuilder().setShardId(3).setNodeId(7).setAddress("h:1").build()
        val ack = pool.addReplica(nodeId = 7, req)

        assertTrue(ack.ok)
        assertEquals(listOf(req), fake.addReplicaCalls.toList())
    }

    @Test
    fun `every control rpc roundtrips through the same channel`() = runTest {
        val addr = startServer()
        pool = ControlClientPool()
        pool.register(nodeId = 1, address = addr)

        pool.removeReplica(1, RemoveReplicaRequest.newBuilder().setShardId(1).setNodeId(1).build())
        pool.transferLeader(1, TransferLeaderRequest.newBuilder().setShardId(1).setTargetNodeId(2).build())
        pool.createShard(1, CreateShardRequest.newBuilder().setShardId(9).build())
        pool.takeSnapshot(1, TakeSnapshotRequest.newBuilder().setShardId(1).build())
        val status = pool.getNodeStatus(1)

        assertEquals(1, fake.removeReplicaCalls.size)
        assertEquals(1, fake.transferLeaderCalls.size)
        assertEquals(1, fake.createShardCalls.size)
        assertEquals(1, fake.takeSnapshotCalls.size)
        assertEquals(42L, status.nodeId)
    }

    @Test
    fun `calling into an unregistered node fails fast`() = runTest {
        pool = ControlClientPool()
        assertFailsWith<IllegalStateException> {
            pool.getNodeStatus(nodeId = 99)
        }
    }

    @Test
    fun `re-registering with the same address keeps the existing channel`() = runTest {
        var built = 0
        pool = ControlClientPool(channelFactory = { addr ->
            built += 1
            io.grpc.netty.shaded.io.grpc.netty.NettyChannelBuilder.forTarget(addr).usePlaintext().build()
        })
        pool.register(1, "127.0.0.1:65000")
        pool.register(1, "127.0.0.1:65000")
        assertEquals(1, built)
    }

    @Test
    fun `re-registering with a new address rebuilds the channel`() = runTest {
        var built = 0
        pool = ControlClientPool(channelFactory = { addr ->
            built += 1
            io.grpc.netty.shaded.io.grpc.netty.NettyChannelBuilder.forTarget(addr).usePlaintext().build()
        })
        pool.register(1, "127.0.0.1:65001")
        pool.register(1, "127.0.0.1:65002")
        assertEquals(2, built)
    }

    private class FakeControlService : ControlServiceGrpc.ControlServiceImplBase() {
        val addReplicaCalls: MutableCollection<AddReplicaRequest> = ConcurrentLinkedQueue()
        val removeReplicaCalls: MutableCollection<RemoveReplicaRequest> = ConcurrentLinkedQueue()
        val transferLeaderCalls: MutableCollection<TransferLeaderRequest> = ConcurrentLinkedQueue()
        val createShardCalls: MutableCollection<CreateShardRequest> = ConcurrentLinkedQueue()
        val takeSnapshotCalls: MutableCollection<TakeSnapshotRequest> = ConcurrentLinkedQueue()

        override fun addReplica(req: AddReplicaRequest, obs: StreamObserver<ControlAck>) {
            addReplicaCalls.add(req)
            obs.onNext(ControlAck.newBuilder().setOk(true).build())
            obs.onCompleted()
        }

        override fun removeReplica(req: RemoveReplicaRequest, obs: StreamObserver<ControlAck>) {
            removeReplicaCalls.add(req)
            obs.onNext(ControlAck.newBuilder().setOk(true).build())
            obs.onCompleted()
        }

        override fun transferLeader(req: TransferLeaderRequest, obs: StreamObserver<ControlAck>) {
            transferLeaderCalls.add(req)
            obs.onNext(ControlAck.newBuilder().setOk(true).build())
            obs.onCompleted()
        }

        override fun createShard(req: CreateShardRequest, obs: StreamObserver<ControlAck>) {
            createShardCalls.add(req)
            obs.onNext(ControlAck.newBuilder().setOk(true).build())
            obs.onCompleted()
        }

        override fun takeSnapshot(req: TakeSnapshotRequest, obs: StreamObserver<ControlAck>) {
            takeSnapshotCalls.add(req)
            obs.onNext(ControlAck.newBuilder().setOk(true).build())
            obs.onCompleted()
        }

        override fun getNodeStatus(req: GetNodeStatusRequest, obs: StreamObserver<NodeStatus>) {
            obs.onNext(NodeStatus.newBuilder().setNodeId(42).build())
            obs.onCompleted()
        }
    }
}
