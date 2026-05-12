package io.rhizome.orchestrator.metastore

import com.google.protobuf.ByteString
import io.grpc.Metadata
import io.grpc.Server
import io.grpc.ServerCall
import io.grpc.ServerCallHandler
import io.grpc.ServerInterceptor
import io.grpc.ServerInterceptors
import io.grpc.Status
import io.grpc.netty.shaded.io.grpc.netty.NettyServerBuilder
import io.grpc.stub.StreamObserver
import io.rhizome.proto.v1.Command
import io.rhizome.proto.v1.MetaReadRequest
import io.rhizome.proto.v1.MetaReadResponse
import io.rhizome.proto.v1.MetastoreServiceGrpc
import io.rhizome.proto.v1.ProposeRequest
import io.rhizome.proto.v1.ProposeResponse
import io.rhizome.proto.v1.PutWait
import kotlinx.coroutines.test.runTest
import kotlinx.serialization.encodeToString
import java.net.ServerSocket
import java.util.concurrent.atomic.AtomicInteger
import kotlin.test.AfterTest
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertTrue

class MetastoreClientTest {
    private val servers = mutableListOf<Server>()

    @AfterTest
    fun cleanup() {
        servers.forEach { it.shutdownNow() }
        servers.clear()
    }

    private fun startServer(port: Int, behaviour: FakeMetastoreService, leaderHint: String? = null): Server {
        val definition = if (leaderHint != null) {
            ServerInterceptors.intercept(behaviour, LeaderHintInterceptor(leaderHint))
        } else {
            behaviour.bindService()
        }
        val s = NettyServerBuilder.forPort(port).addService(definition).build().start()
        servers.add(s)
        return s
    }

    private fun freePort(): Int = ServerSocket(0).use { it.localPort }

    @Test
    fun `rotates to next peer on UNAVAILABLE`() = runTest {
        val port1 = freePort()
        val port2 = freePort()
        val calls1 = AtomicInteger(0)
        val calls2 = AtomicInteger(0)
        startServer(port1, FakeMetastoreService(failWith = Status.UNAVAILABLE, counter = calls1))
        startServer(port2, FakeMetastoreService(counter = calls2))

        val client = GrpcMetastoreClient(listOf("localhost:$port1", "localhost:$port2"))

        val snap = WaitSnapshotJson(0, emptyList(), emptyList(), 0, 100)
        val cmd = Command.newBuilder().setPutWait(
            PutWait.newBuilder()
                .setShardId(0)
                .setSnapshotJson(
                    ByteString.copyFromUtf8(MetastoreCodec.json.encodeToString(snap)),
                )
                .build(),
        ).build()

        val resp = client.propose(cmd)
        assertEquals(1L, resp.appliedIndex)
        assertTrue(calls1.get() >= 1, "first peer was tried at least once")
        assertEquals(1, calls2.get(), "second peer succeeded exactly once")

        client.close()
    }

    @Test
    fun `honours leader-hint trailer on FAILED_PRECONDITION`() = runTest {
        val port1 = freePort()
        val port2 = freePort()
        val port3 = freePort()
        val calls1 = AtomicInteger(0)
        val calls2 = AtomicInteger(0)
        val calls3 = AtomicInteger(0)
        // peer 1 says "not leader, try peer 3" - client must skip peer 2.
        startServer(
            port1,
            FakeMetastoreService(failWith = Status.FAILED_PRECONDITION, counter = calls1),
            leaderHint = "localhost:$port3",
        )
        startServer(port2, FakeMetastoreService(counter = calls2))
        startServer(port3, FakeMetastoreService(counter = calls3))

        val client = GrpcMetastoreClient(
            listOf("localhost:$port1", "localhost:$port2", "localhost:$port3"),
        )

        val resp = client.read(key = "/control/leader", linearizable = false)
        // FakeMetastoreService.read returns empty -> null
        assertEquals(null, resp)
        assertEquals(1, calls1.get(), "peer 1 answered once")
        assertEquals(0, calls2.get(), "peer 2 skipped because of hint")
        assertEquals(1, calls3.get(), "peer 3 answered per hint")

        client.close()
    }

    @Test
    fun `throws non-retryable status`() = runTest {
        val port1 = freePort()
        startServer(port1, FakeMetastoreService(failWith = Status.PERMISSION_DENIED))

        val client = GrpcMetastoreClient(listOf("localhost:$port1"))

        try {
            client.read("k", linearizable = false)
            error("expected to throw")
        } catch (e: io.grpc.StatusException) {
            assertEquals(Status.Code.PERMISSION_DENIED, e.status.code)
        } catch (e: io.grpc.StatusRuntimeException) {
            assertEquals(Status.Code.PERMISSION_DENIED, e.status.code)
        }
        client.close()
    }
}

private class FakeMetastoreService(
    private val failWith: Status? = null,
    private val counter: AtomicInteger = AtomicInteger(0),
) : MetastoreServiceGrpc.MetastoreServiceImplBase() {
    override fun propose(request: ProposeRequest, resp: StreamObserver<ProposeResponse>) {
        counter.incrementAndGet()
        if (failWith != null) {
            resp.onError(failWith.withDescription("fake failure").asRuntimeException())
            return
        }
        resp.onNext(ProposeResponse.newBuilder().setAppliedIndex(1).build())
        resp.onCompleted()
    }

    override fun read(request: MetaReadRequest, resp: StreamObserver<MetaReadResponse>) {
        counter.incrementAndGet()
        if (failWith != null) {
            resp.onError(failWith.withDescription("fake failure").asRuntimeException())
            return
        }
        resp.onNext(MetaReadResponse.newBuilder().setReadIndex(0).build())
        resp.onCompleted()
    }
}

private class LeaderHintInterceptor(private val hint: String) : ServerInterceptor {
    override fun <ReqT : Any, RespT : Any> interceptCall(
        call: ServerCall<ReqT, RespT>,
        headers: Metadata,
        next: ServerCallHandler<ReqT, RespT>,
    ): ServerCall.Listener<ReqT> {
        val wrapped = object : io.grpc.ForwardingServerCall.SimpleForwardingServerCall<ReqT, RespT>(call) {
            override fun close(status: Status, trailers: Metadata) {
                trailers.put(LEADER_HINT_KEY, hint)
                super.close(status, trailers)
            }
        }
        return next.startCall(wrapped, headers)
    }

    companion object {
        private val LEADER_HINT_KEY: Metadata.Key<String> =
            Metadata.Key.of("leader-hint", Metadata.ASCII_STRING_MARSHALLER)
    }
}
