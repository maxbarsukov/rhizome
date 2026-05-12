package io.rhizome.orchestrator.metastore

import com.google.protobuf.ByteString
import io.grpc.ManagedChannel
import io.grpc.Metadata
import io.grpc.Status
import io.grpc.StatusRuntimeException
import io.grpc.netty.shaded.io.grpc.netty.NettyChannelBuilder
import io.grpc.netty.shaded.io.netty.handler.ssl.SslContext
import io.grpc.stub.StreamObserver
import io.rhizome.proto.v1.Command
import io.rhizome.proto.v1.KvEntry
import io.rhizome.proto.v1.MetaReadRequest
import io.rhizome.proto.v1.MetastoreServiceGrpc
import io.rhizome.proto.v1.ProposeRequest
import io.rhizome.proto.v1.ProposeResponse
import io.rhizome.proto.v1.ReadPrefixRequest
import io.rhizome.proto.v1.WatchEvent
import io.rhizome.proto.v1.WatchRequest
import io.rhizome.tls.TlsContext
import kotlinx.coroutines.channels.trySendBlocking
import kotlinx.coroutines.delay
import kotlinx.coroutines.flow.Flow
import kotlinx.coroutines.flow.channelFlow
import kotlinx.coroutines.guava.await
import kotlinx.coroutines.sync.Mutex
import kotlinx.coroutines.sync.withLock
import org.slf4j.LoggerFactory
import java.util.concurrent.TimeUnit

/**
 * Coroutine wrapper around the metastore raft group (ADR-005, ADR-007).
 * Rotates peers on UNAVAILABLE / FAILED_PRECONDITION and honours `leader-hint` trailers.
 */
interface MetastoreClient : AutoCloseable {
    suspend fun propose(cmd: Command): ProposeResponse
    suspend fun read(key: String, linearizable: Boolean = true): ByteString?
    suspend fun readPrefix(prefix: String, linearizable: Boolean = true): List<KvEntry>
    fun watch(prefix: String, sinceIndex: Long = 0L): Flow<WatchEvent>
}

class GrpcMetastoreClient(
    private val peers: List<String>,
    private val channelFactory: (String) -> ManagedChannel = ::defaultChannel,
) : MetastoreClient {
    private val log = LoggerFactory.getLogger(GrpcMetastoreClient::class.java)
    private val lock = Mutex()
    private var current: ManagedChannel? = null
    private var currentIdx: Int = 0

    init {
        require(peers.isNotEmpty()) { "MetastoreClient needs at least one peer" }
    }

    private suspend fun getChannel(): ManagedChannel = lock.withLock {
        current ?: channelFactory(peers[currentIdx]).also { current = it }
    }

    private suspend fun rotate(hint: String? = null) = lock.withLock {
        log.info("rotating metastore peer from {} (hint={})", peers[currentIdx], hint)
        try {
            current?.shutdownNow()
        } catch (_: Throwable) {
            // best-effort
        }
        current = null
        // Comma-joined leader-hint allowed; first token wins.
        val hintedIdx = hint?.let { raw ->
            val first = raw.split(',').firstOrNull()?.trim().orEmpty()
            peers.indexOfFirst { it == first || it.endsWith(first) }
                .takeIf { it >= 0 }
        }
        currentIdx = hintedIdx ?: ((currentIdx + 1) % peers.size)
    }

    private fun isRetryable(e: StatusRuntimeException): Boolean {
        val code = e.status.code
        return code == Status.Code.UNAVAILABLE ||
            code == Status.Code.FAILED_PRECONDITION ||
            code == Status.Code.DEADLINE_EXCEEDED ||
            (code == Status.Code.UNKNOWN && e.message?.contains("leader", ignoreCase = true) == true)
    }

    private suspend fun <R> retrying(
        block: suspend (MetastoreServiceGrpc.MetastoreServiceFutureStub) -> R,
    ): R {
        var lastErr: StatusRuntimeException? = null
        repeat(peers.size * 2) {
            val channel = getChannel()
            val stub = MetastoreServiceGrpc.newFutureStub(channel)
            try {
                return block(stub)
            } catch (e: StatusRuntimeException) {
                lastErr = e
                if (isRetryable(e)) {
                    rotate(e.trailers?.get(LEADER_HINT_KEY))
                } else {
                    throw e
                }
            }
        }
        throw lastErr ?: error("MetastoreClient: all peers exhausted")
    }

    override suspend fun propose(cmd: Command): ProposeResponse = retrying { stub ->
        stub.propose(ProposeRequest.newBuilder().setCmd(cmd).build()).await()
    }

    override suspend fun read(key: String, linearizable: Boolean): ByteString? = retrying { stub ->
        val resp = stub.read(
            MetaReadRequest.newBuilder().setKey(key).setLinearizable(linearizable).build(),
        ).await()
        if (resp.hasValue()) resp.value else null
    }

    override suspend fun readPrefix(prefix: String, linearizable: Boolean): List<KvEntry> = retrying { stub ->
        stub.readPrefix(
            ReadPrefixRequest.newBuilder().setPrefix(prefix).setLinearizable(linearizable).build(),
        ).await().entriesList
    }

    /**
     * Server-streaming watch as a Flow. Reconnects on retryable errors and resumes
     * at max(sinceIndex, last_mod_index + 1) so events aren't lost or duplicated.
     */
    override fun watch(prefix: String, sinceIndex: Long): Flow<WatchEvent> = channelFlow {
        var cursor = sinceIndex
        while (!isClosedForSend) {
            val channel = getChannel()
            val asyncStub = MetastoreServiceGrpc.newStub(channel)
            val observer = ChannelWatchObserver(this)
            try {
                asyncStub.watch(
                    WatchRequest.newBuilder().setPrefix(prefix).setSinceIndex(cursor).build(),
                    observer,
                )
                val terminal = observer.await()
                cursor = maxOf(cursor, observer.lastModIndex + 1)
                if (terminal == null) return@channelFlow // server closed gracefully
                if (isRetryable(terminal)) {
                    log.warn("watch stream dropped, rotating: {}", terminal.status.code)
                    rotate(terminal.trailers?.get(LEADER_HINT_KEY))
                    delay(WATCH_RECONNECT_DELAY_MS)
                } else {
                    throw terminal
                }
            } finally {
                observer.cancel()
            }
        }
    }

    override fun close() {
        try {
            current?.shutdownNow()?.awaitTermination(CLOSE_TIMEOUT_SECS, TimeUnit.SECONDS)
        } catch (_: InterruptedException) {
            Thread.currentThread().interrupt()
        }
    }

    companion object {
        private const val WATCH_RECONNECT_DELAY_MS = 100L
        private const val CLOSE_TIMEOUT_SECS = 5L
        private const val KEEPALIVE_SECS = 30L

        internal val LEADER_HINT_KEY: Metadata.Key<String> =
            Metadata.Key.of("leader-hint", Metadata.ASCII_STRING_MARSHALLER)

        // dev/CI fallback; production uses tlsAwareFactory.
        private fun defaultChannel(endpoint: String): ManagedChannel =
            NettyChannelBuilder.forTarget(endpoint)
                .usePlaintext()
                .keepAliveTime(KEEPALIVE_SECS, TimeUnit.SECONDS)
                .build()

        /** mTLS channel factory; peers validate the orchestrator's leaf via the shared CA. */
        fun tlsAwareFactory(tls: TlsContext): (String) -> ManagedChannel {
            val ssl: SslContext = tls.clientSslContext()
            return { endpoint ->
                NettyChannelBuilder.forTarget(endpoint)
                    .useTransportSecurity()
                    .sslContext(ssl)
                    .keepAliveTime(KEEPALIVE_SECS, TimeUnit.SECONDS)
                    .build()
            }
        }
    }
}

// Bridges StreamObserver -> channelFlow. `lastModIndex` lets the watch wrapper
// resume the cursor after a mid-stream failure without losing events.
private class ChannelWatchObserver(
    private val scope: kotlinx.coroutines.channels.ProducerScope<WatchEvent>,
) : StreamObserver<WatchEvent> {
    private val completion = kotlinx.coroutines.CompletableDeferred<StatusRuntimeException?>()

    @Volatile var lastModIndex: Long = -1L

    @OptIn(kotlinx.coroutines.DelicateCoroutinesApi::class)
    override fun onNext(value: WatchEvent) {
        lastModIndex = maxOf(lastModIndex, value.modIndex)
        // trySendBlocking parks the gRPC executor thread when the channel is full -
        // gives TCP back-pressure for free. Drops if the consumer already closed.
        scope.trySendBlocking(value)
    }

    override fun onError(t: Throwable) {
        completion.complete(t as? StatusRuntimeException)
    }

    override fun onCompleted() {
        completion.complete(null)
    }

    suspend fun await(): StatusRuntimeException? = completion.await()

    fun cancel() {
        completion.complete(null)
    }
}
