package io.rhizome.orchestrator.deadlock

import io.grpc.ManagedChannel
import io.grpc.netty.shaded.io.grpc.netty.NettyChannelBuilder
import io.grpc.netty.shaded.io.netty.handler.ssl.SslContext
import io.rhizome.proto.v1.DeadlockAbortRequest
import io.rhizome.proto.v1.DeadlockAbortResponse
import io.rhizome.proto.v1.DeadlockServiceGrpc
import io.rhizome.tls.TlsContext
import kotlinx.coroutines.guava.await
import kotlinx.coroutines.sync.Mutex
import kotlinx.coroutines.sync.withLock
import java.util.concurrent.TimeUnit

/** Narrow outbound seam for the engine; tests inject a recording stub. */
interface DeadlockAbortSink {
    suspend fun abort(address: String, request: DeadlockAbortRequest): DeadlockAbortResponse
}

/** Pool of long-lived gRPC channels for DeadlockService.Abort. */
class DeadlockClientPool(
    private val channelFactory: (String) -> ManagedChannel = ::defaultChannel,
) : DeadlockAbortSink, AutoCloseable {
    private val mutex = Mutex()
    private val channels = mutableMapOf<String, ManagedChannel>()

    /** gRPC failures propagate as StatusRuntimeException; caller logs and retries next tick. */
    override suspend fun abort(
        address: String,
        request: DeadlockAbortRequest,
    ): DeadlockAbortResponse = stub(address).abort(request).await()

    override fun close() {
        val toClose = channels.values.toList()
        channels.clear()
        for (c in toClose) {
            c.shutdown()
            if (!c.awaitTermination(CHANNEL_SHUTDOWN_SECONDS, TimeUnit.SECONDS)) c.shutdownNow()
        }
    }

    private suspend fun stub(address: String): DeadlockServiceGrpc.DeadlockServiceFutureStub {
        val channel = mutex.withLock {
            channels.getOrPut(address) { channelFactory(address) }
        }
        return DeadlockServiceGrpc.newFutureStub(channel)
    }

    companion object {
        private const val CHANNEL_SHUTDOWN_SECONDS = 2L

        // dev/CI fallback; production uses tlsAwareFactory.
        private fun defaultChannel(address: String): ManagedChannel =
            NettyChannelBuilder.forTarget(address)
                .usePlaintext()
                .build()

        /** mTLS channel factory. */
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
