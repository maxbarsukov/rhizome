package io.rhizome.orchestrator.metastore

import io.rhizome.proto.v1.AcquireLeader
import io.rhizome.proto.v1.Command
import io.rhizome.proto.v1.ReleaseLeader
import io.rhizome.proto.v1.RenewLeader
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Job
import kotlinx.coroutines.coroutineScope
import kotlinx.coroutines.delay
import kotlinx.coroutines.isActive
import kotlinx.coroutines.launch
import kotlinx.serialization.SerialName
import kotlinx.serialization.Serializable
import kotlinx.serialization.json.JsonObject
import kotlinx.serialization.json.JsonPrimitive
import kotlinx.serialization.json.contentOrNull
import org.slf4j.LoggerFactory
import java.util.concurrent.atomic.AtomicReference

/**
 * Lease-based leader election over `/control/leader` (ADR-005, ADR-007). CAS happens
 * in the metastore state machine. The renew loop clears the local handle on the first
 * rejection so `isLeader()` flips false before the next CAS attempt.
 */
interface LeaderElector {
    /** One-shot CAS. Returns a handle if elected, or null if held elsewhere / transient failure. */
    suspend fun tryAcquireLeadership(): LeaderHandle?

    /** Periodic renew; exits and clears local state on first rejection. Cancel for best-effort release. */
    fun renewLoop(handle: LeaderHandle): Job

    /** Lock-free local check; no network round-trip. */
    fun isLeader(): Boolean

    /** Best-effort async release; never throws. */
    suspend fun release()

    /**
     * Holds and renews the lease for the duration of [block]. If leadership is lost,
     * structured-concurrency cancellation propagates into [block]. No-op if acquire fails.
     */
    suspend fun whenLeader(block: suspend () -> Unit)
}

data class LeaderHandle(
    val holderId: Long,
    val leaseExpireMs: Long,
)

class MetastoreLeaderElector(
    private val client: MetastoreClient,
    private val holderId: Long,
    private val scope: CoroutineScope,
    private val leaseTtlMs: Long = DEFAULT_TTL_MS,
    private val renewIntervalMs: Long = DEFAULT_RENEW_INTERVAL_MS,
    private val clock: () -> Long = { System.currentTimeMillis() },
) : LeaderElector {
    private val log = LoggerFactory.getLogger(MetastoreLeaderElector::class.java)
    private val current = AtomicReference<LeaderHandle?>(null)

    override suspend fun tryAcquireLeadership(): LeaderHandle? {
        val now = clock()
        val cmd = Command.newBuilder().setAcquireLeader(
            AcquireLeader.newBuilder()
                .setHolderId(holderId)
                .setNowMs(now)
                .setTtlMs(leaseTtlMs)
                .build(),
        ).build()
        return try {
            val resp = client.propose(cmd)
            when (val parsed = parseCmdResult(resp.result.toByteArray())) {
                is ParsedCmdResult.LeaderAcquired -> {
                    val handle = LeaderHandle(
                        holderId = parsed.lease.holderId,
                        leaseExpireMs = parsed.lease.expireMs,
                    )
                    current.set(handle)
                    log.info("acquired leadership: holder={} expires={}", handle.holderId, handle.leaseExpireMs)
                    handle
                }
                is ParsedCmdResult.Rejected -> {
                    log.debug("acquire rejected: {}", parsed.error)
                    current.set(null)
                    null
                }
                is ParsedCmdResult.Ok -> {
                    log.warn("acquire returned bare Ok (expected LeaderAcquired)")
                    current.set(null)
                    null
                }
            }
        } catch (e: Exception) {
            log.warn("acquire propose failed: {}", e.message)
            current.set(null)
            null
        }
    }

    override fun renewLoop(handle: LeaderHandle): Job = scope.launch {
        try {
            while (isActive) {
                delay(renewIntervalMs)
                if (!renewOnce()) {
                    break
                }
            }
        } finally {
            // Clear on both normal exit (rejection) and cancellation - flips isLeader() false.
            current.set(null)
        }
    }

    private suspend fun renewOnce(): Boolean {
        val now = clock()
        val cmd = Command.newBuilder().setRenewLeader(
            RenewLeader.newBuilder()
                .setHolderId(holderId)
                .setNowMs(now)
                .setTtlMs(leaseTtlMs)
                .build(),
        ).build()
        return try {
            val resp = client.propose(cmd)
            when (val parsed = parseCmdResult(resp.result.toByteArray())) {
                is ParsedCmdResult.LeaderAcquired -> {
                    current.set(
                        LeaderHandle(
                            holderId = parsed.lease.holderId,
                            leaseExpireMs = parsed.lease.expireMs,
                        ),
                    )
                    true
                }
                is ParsedCmdResult.Rejected -> {
                    log.info("renew rejected: {} - stepping down", parsed.error)
                    false
                }
                is ParsedCmdResult.Ok -> {
                    log.warn("renew returned bare Ok - treating as loss")
                    false
                }
            }
        } catch (e: Exception) {
            log.warn("renew propose failed: {} - stepping down", e.message)
            false
        }
    }

    override fun isLeader(): Boolean {
        val h = current.get() ?: return false
        return clock() < h.leaseExpireMs
    }

    override suspend fun release() {
        val h = current.getAndSet(null) ?: return
        val cmd = Command.newBuilder().setReleaseLeader(
            ReleaseLeader.newBuilder().setHolderId(h.holderId).build(),
        ).build()
        try {
            client.propose(cmd)
        } catch (e: Exception) {
            log.debug("release propose failed (best-effort): {}", e.message)
        }
    }

    override suspend fun whenLeader(block: suspend () -> Unit) {
        val handle = tryAcquireLeadership() ?: return
        coroutineScope {
            val renew = launch {
                try {
                    while (isActive) {
                        delay(renewIntervalMs)
                        if (!renewOnce()) {
                            break
                        }
                    }
                } finally {
                    current.set(null)
                }
            }
            try {
                block()
            } finally {
                renew.cancel()
            }
        }
        if (current.get() != null) {
            release()
        } else {
            log.debug("whenLeader exit: lease lost mid-block (handle={})", handle.holderId)
        }
    }

    companion object {
        const val DEFAULT_TTL_MS = 3000L
        const val DEFAULT_RENEW_INTERVAL_MS = 1000L
    }
}

// CmdResult parser. Rust serde externally-tagged enum encoding:
//   Ok                          -> "Ok"
//   LeaderAcquired { lease }    -> {"LeaderAcquired": {"lease": {...}}}
//   Rejected(CmdError)          -> {"Rejected": <CmdError>}

internal sealed interface ParsedCmdResult {
    data object Ok : ParsedCmdResult
    data class LeaderAcquired(val lease: LeaderLease) : ParsedCmdResult
    data class Rejected(val error: String) : ParsedCmdResult
}

@Serializable
private data class LeaderAcquiredWrapper(
    @SerialName("LeaderAcquired") val payload: LeaderAcquiredPayload,
)

@Serializable
private data class LeaderAcquiredPayload(
    val lease: LeaderLease,
)

internal fun parseCmdResult(bytes: ByteArray): ParsedCmdResult {
    if (bytes.isEmpty()) {
        return ParsedCmdResult.Ok
    }
    val element = MetastoreCodec.json.parseToJsonElement(String(bytes, Charsets.UTF_8))
    return when (element) {
        is JsonPrimitive -> parsePrimitive(element)
        is JsonObject -> parseObject(element)
        else -> ParsedCmdResult.Rejected("unexpected json element: $element")
    }
}

private fun parsePrimitive(element: JsonPrimitive): ParsedCmdResult =
    if (element.contentOrNull == "Ok") {
        ParsedCmdResult.Ok
    } else {
        ParsedCmdResult.Rejected("unknown primitive: ${element.content}")
    }

private fun parseObject(element: JsonObject): ParsedCmdResult = when {
    "LeaderAcquired" in element -> {
        val decoded = MetastoreCodec.json.decodeFromJsonElement(
            LeaderAcquiredWrapper.serializer(),
            element,
        )
        ParsedCmdResult.LeaderAcquired(decoded.payload.lease)
    }
    "Rejected" in element -> ParsedCmdResult.Rejected(formatRejected(element["Rejected"]))
    else -> ParsedCmdResult.Rejected("unknown object: ${element.keys}")
}

private fun formatRejected(inner: kotlinx.serialization.json.JsonElement?): String = when (inner) {
    is JsonPrimitive -> inner.contentOrNull ?: inner.toString()
    is JsonObject -> inner.keys.firstOrNull()?.let { tag ->
        val body = inner[tag]?.toString().orEmpty()
        "$tag$body"
    } ?: inner.toString()
    else -> inner.toString()
}
