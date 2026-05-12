package io.rhizome.orchestrator.deadlock

import com.google.protobuf.ByteString
import io.grpc.Status
import io.grpc.stub.StreamObserver
import io.rhizome.orchestrator.metastore.MetastoreClient
import io.rhizome.orchestrator.metastore.MetastoreCodec
import io.rhizome.orchestrator.metastore.TxCostJson
import io.rhizome.orchestrator.metastore.WaitEdgeJson
import io.rhizome.orchestrator.metastore.WaitSnapshotJson
import io.rhizome.proto.v1.Command
import io.rhizome.proto.v1.DeadlockAbortRequest
import io.rhizome.proto.v1.DeadlockAbortResponse
import io.rhizome.proto.v1.DeadlockServiceGrpc
import io.rhizome.proto.v1.PutWait
import io.rhizome.proto.v1.ReportWaitsRequest
import io.rhizome.proto.v1.ReportWaitsResponse
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.SupervisorJob
import kotlinx.coroutines.launch
import kotlinx.serialization.encodeToString

/**
 * Server side of DeadlockService on the orchestrator. ReportWaits is shard->orchestrator
 * ingestion: translate to WaitSnapshotJson and propose as PutWait so every replica
 * converges on the same merged graph. `abort` returns UNIMPLEMENTED - the orchestrator
 * never accepts Aborts (a misrouted caller gets a clear signal). The handler hops to
 * [scope] before suspending; suspending on the grpc-netty worker would deadlock the pool.
 */
class DeadlockReceiver(
    private val client: MetastoreClient,
    private val clock: () -> Long = { System.currentTimeMillis() },
    private val ttlMs: Long = DEFAULT_WAIT_TTL_MS,
    scope: CoroutineScope = CoroutineScope(SupervisorJob() + Dispatchers.Default),
) : DeadlockServiceGrpc.DeadlockServiceImplBase() {
    private val scope = scope

    override fun reportWaits(
        request: ReportWaitsRequest,
        responseObserver: StreamObserver<ReportWaitsResponse>,
    ) {
        val now = clock()
        val snap = request.toWaitSnapshotJson(reportedAtMs = now, expireMs = now + ttlMs)
        scope.launch {
            try {
                val json = MetastoreCodec.json.encodeToString(snap).toByteArray()
                val cmd = Command.newBuilder()
                    .setPutWait(
                        PutWait.newBuilder()
                            .setShardId(snap.shardId)
                            .setSnapshotJson(ByteString.copyFrom(json))
                            .build(),
                    )
                    .build()
                client.propose(cmd)
                responseObserver.onNext(ReportWaitsResponse.getDefaultInstance())
                responseObserver.onCompleted()
            } catch (t: Throwable) {
                responseObserver.onError(
                    Status.INTERNAL.withDescription("propose PutWait failed: ${t.message}").asRuntimeException(),
                )
            }
        }
    }

    override fun abort(
        request: DeadlockAbortRequest,
        responseObserver: StreamObserver<DeadlockAbortResponse>,
    ) {
        val msg = "Abort is the orchestrator->shard direction; the orchestrator only implements ReportWaits"
        responseObserver.onError(
            Status.UNIMPLEMENTED.withDescription(msg).asRuntimeException(),
        )
    }

    companion object {
        /** 2x reporter tick (200 ms); longer masks stuck reporters, shorter causes graph gaps. */
        const val DEFAULT_WAIT_TTL_MS: Long = 400L
    }
}

/** Top-level for testability; byte-parity with the metastore's WaitSnapshot encoding. */
internal fun ReportWaitsRequest.toWaitSnapshotJson(
    reportedAtMs: Long,
    expireMs: Long,
): WaitSnapshotJson = WaitSnapshotJson(
    shardId = shardId,
    edges = edgesList.map { e ->
        WaitEdgeJson(
            waiter = e.waiterTxId,
            holder = e.holderTxId,
            lockKeyHex = bytesToHex(e.lockKey.toByteArray()),
        )
    },
    costs = costsList.map { c -> TxCostJson(c.txId, c.opCount, c.startedMs) },
    reportedAtMs = reportedAtMs,
    expireMs = expireMs,
)

private fun bytesToHex(bytes: ByteArray): String {
    if (bytes.isEmpty()) return ""
    val sb = StringBuilder(bytes.size * 2)
    for (b in bytes) {
        val v = b.toInt() and HEX_MASK
        sb.append(HEX_DIGITS[v ushr HEX_SHIFT])
        sb.append(HEX_DIGITS[v and HEX_LOW])
    }
    return sb.toString()
}

private const val HEX_MASK = 0xFF
private const val HEX_SHIFT = 4
private const val HEX_LOW = 0x0F
private const val HEX_DIGITS = "0123456789abcdef"
