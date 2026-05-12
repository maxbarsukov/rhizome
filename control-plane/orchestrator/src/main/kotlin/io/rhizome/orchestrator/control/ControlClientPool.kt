package io.rhizome.orchestrator.control

import io.grpc.ManagedChannel
import io.grpc.netty.shaded.io.grpc.netty.NettyChannelBuilder
import io.grpc.netty.shaded.io.netty.handler.ssl.SslContext
import io.rhizome.proto.v1.AddReplicaRequest
import io.rhizome.proto.v1.ControlAck
import io.rhizome.proto.v1.ControlServiceGrpc
import io.rhizome.proto.v1.CreateShardRequest
import io.rhizome.proto.v1.GetNodeStatusRequest
import io.rhizome.proto.v1.NodeStatus
import io.rhizome.proto.v1.RemoveReplicaRequest
import io.rhizome.proto.v1.TakeSnapshotRequest
import io.rhizome.proto.v1.TransferLeaderRequest
import io.rhizome.tls.TlsContext
import kotlinx.coroutines.guava.await
import kotlinx.coroutines.sync.Mutex
import kotlinx.coroutines.sync.withLock
import java.util.concurrent.TimeUnit

/** Pool of long-lived gRPC channels to each node's ControlService. */
class ControlClientPool(
    private val channelFactory: (String) -> ManagedChannel = ::defaultChannel,
) : AutoCloseable {
    private val mutex = Mutex()
    private val channels = mutableMapOf<Long, Entry>()

    private data class Entry(val address: String, val channel: ManagedChannel)

    /** Address change shuts the old channel down before re-dialing. */
    suspend fun register(nodeId: Long, address: String) {
        mutex.withLock {
            val existing = channels[nodeId]
            if (existing != null && existing.address == address) return
            existing?.channel?.shutdown()
            channels.remove(nodeId)
            channels[nodeId] = Entry(address, channelFactory(address))
        }
    }

    suspend fun deregister(nodeId: Long) {
        mutex.withLock {
            channels.remove(nodeId)?.channel?.shutdown()
        }
    }

    suspend fun addReplica(nodeId: Long, request: AddReplicaRequest): ControlAck =
        stub(nodeId).addReplica(request).await()

    suspend fun removeReplica(nodeId: Long, request: RemoveReplicaRequest): ControlAck =
        stub(nodeId).removeReplica(request).await()

    suspend fun transferLeader(nodeId: Long, request: TransferLeaderRequest): ControlAck =
        stub(nodeId).transferLeader(request).await()

    suspend fun createShard(nodeId: Long, request: CreateShardRequest): ControlAck =
        stub(nodeId).createShard(request).await()

    suspend fun takeSnapshot(nodeId: Long, request: TakeSnapshotRequest): ControlAck =
        stub(nodeId).takeSnapshot(request).await()

    suspend fun getNodeStatus(nodeId: Long): NodeStatus =
        stub(nodeId).getNodeStatus(GetNodeStatusRequest.getDefaultInstance()).await()

    override fun close() {
        // Blocking shutdown path called from JVM shutdown hooks - snapshot avoids the suspend lock.
        val toClose = channels.values.toList()
        channels.clear()
        for (e in toClose) {
            e.channel.shutdown()
            if (!e.channel.awaitTermination(2, TimeUnit.SECONDS)) {
                e.channel.shutdownNow()
            }
        }
    }

    private suspend fun stub(nodeId: Long): ControlServiceGrpc.ControlServiceFutureStub {
        val channel = mutex.withLock {
            channels[nodeId]?.channel
                ?: throw IllegalStateException("no control-plane endpoint registered for node $nodeId")
        }
        return ControlServiceGrpc.newFutureStub(channel)
    }

    companion object {
        private fun defaultChannel(address: String): ManagedChannel =
            NettyChannelBuilder.forTarget(address)
                .usePlaintext() // dev/CI fallback; production deploys must pass tlsAwareFactory.
                .build()

        /**
         * mTLS-wrapped channel factory. Mirrors
         * `NodeClientPool.tlsAwareFactory` - Netty SslContext is built
         * once and shared across channels.
         */
        fun tlsAwareFactory(tls: TlsContext): (String) -> ManagedChannel {
            val ssl: SslContext = tls.clientSslContext()
            return { address ->
                NettyChannelBuilder.forTarget(address)
                    .useTransportSecurity()
                    .sslContext(ssl)
                    .build()
            }
        }
    }
}
