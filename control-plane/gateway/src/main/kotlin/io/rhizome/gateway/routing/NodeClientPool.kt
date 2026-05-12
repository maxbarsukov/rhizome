package io.rhizome.gateway.routing

import io.grpc.ManagedChannel
import io.grpc.netty.shaded.io.grpc.netty.NettyChannelBuilder
import io.grpc.netty.shaded.io.netty.handler.ssl.SslContext
import io.rhizome.proto.v1.RhizomeGrpc
import io.rhizome.tls.TlsContext
import kotlinx.coroutines.sync.Mutex
import kotlinx.coroutines.sync.withLock
import java.util.concurrent.TimeUnit

/**
 * Pool of long-lived gRPC channels to each data-plane node. Channels are
 * keyed by node id and re-dialed transparently when an address changes.
 */
class NodeClientPool(
    private val channelFactory: (String) -> ManagedChannel = ::defaultChannel,
) : AutoCloseable {
    private val mutex = Mutex()
    private val channels = mutableMapOf<Long, Entry>()

    private data class Entry(val address: String, val channel: ManagedChannel)

    /** Address change shuts down the old channel and re-dials transparently. */
    suspend fun register(nodeId: Long, address: String) {
        mutex.withLock {
            val existing = channels[nodeId]
            if (existing != null && existing.address == address) return
            existing?.channel?.shutdown()
            channels[nodeId] = Entry(address, channelFactory(address))
        }
    }

    suspend fun deregister(nodeId: Long) {
        mutex.withLock {
            channels.remove(nodeId)?.channel?.shutdown()
        }
    }

    /** Throws if unregistered; callers should go through [ShardRouter]. */
    suspend fun stub(nodeId: Long): RhizomeGrpc.RhizomeFutureStub {
        val channel = mutex.withLock {
            channels[nodeId]?.channel
                ?: throw IllegalStateException("no rhizome endpoint registered for node $nodeId")
        }
        return RhizomeGrpc.newFutureStub(channel)
    }

    /** For server-streaming RPCs (Traverse) - the future stub doesn't expose streams. */
    suspend fun blockingStub(nodeId: Long): RhizomeGrpc.RhizomeBlockingStub {
        val channel = mutex.withLock {
            channels[nodeId]?.channel
                ?: throw IllegalStateException("no rhizome endpoint registered for node $nodeId")
        }
        return RhizomeGrpc.newBlockingStub(channel)
    }

    /** Snapshot of currently registered node ids. Primarily for tests. */
    suspend fun registeredNodes(): Set<Long> = mutex.withLock { channels.keys.toSet() }

    override fun close() {
        val toClose = channels.values.toList()
        channels.clear()
        for (e in toClose) {
            e.channel.shutdown()
            if (!e.channel.awaitTermination(2, TimeUnit.SECONDS)) {
                e.channel.shutdownNow()
            }
        }
    }

    companion object {
        // dev/CI fallback; production passes tlsAwareFactory().
        private fun defaultChannel(address: String): ManagedChannel =
            NettyChannelBuilder.forTarget(address)
                .usePlaintext()
                .build()

        /** mTLS channel factory; the SslContext is built once and shared across channels. */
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
