package io.rhizome.orchestrator.deadlock

import io.rhizome.orchestrator.metastore.MetastoreClient
import io.rhizome.proto.v1.Command
import io.rhizome.proto.v1.RecordAbort
import kotlinx.serialization.Serializable
import kotlinx.serialization.json.Json
import org.slf4j.LoggerFactory

/**
 * Replicated cooldown ledger for aborted victim-tx ids. A failing-over replica
 * sees the same cooldowns and doesn't re-select the same victim (ADR-003).
 */
interface AbortLog {
    suspend fun record(victim: Long, cycle: List<Long>, nowMs: Long)

    /**
     * Carries the original `chosenAtMs` (not "now"), so [DeadlockEngine.pruneCooldown]
     * ages the entry out at the same wall-clock instant on every replica.
     */
    suspend fun snapshot(): List<CooldownEntry>

    data class CooldownEntry(val txId: Long, val chosenAtMs: Long)

    companion object {
        val Noop: AbortLog = object : AbortLog {
            override suspend fun record(victim: Long, cycle: List<Long>, nowMs: Long) = Unit
            override suspend fun snapshot(): List<CooldownEntry> = emptyList()
        }
    }
}

class MetastoreAbortLog(
    private val client: MetastoreClient,
    private val ttlMs: Long = DEFAULT_ABORT_TTL_MS,
) : AbortLog {
    private val log = LoggerFactory.getLogger(MetastoreAbortLog::class.java)
    private val json = Json { ignoreUnknownKeys = true }

    override suspend fun record(victim: Long, cycle: List<Long>, nowMs: Long) {
        val cmd = Command.newBuilder().setRecordAbort(
            RecordAbort.newBuilder()
                .setTxId(victim)
                .addAllCycle(cycle)
                .setNowMs(nowMs)
                .setTtlMs(ttlMs)
                .build(),
        ).build()
        try {
            client.propose(cmd)
        } catch (e: Exception) {
            // Best-effort: a dropped RecordAbort only costs a possible double-abort
            // on failover, which the shard idempotises (DeadlockAbortResponse.already).
            log.warn("RecordAbort propose failed for tx={}: {}", victim, e.message)
        }
    }

    override suspend fun snapshot(): List<AbortLog.CooldownEntry> {
        return try {
            val entries = client.readPrefix(ABORT_PREFIX, linearizable = true)
            entries.mapNotNull { entry ->
                runCatching {
                    val parsed = json.decodeFromString<RecentAbortJson>(entry.value.toStringUtf8())
                    AbortLog.CooldownEntry(txId = parsed.txId, chosenAtMs = parsed.chosenAtMs)
                }.onFailure {
                    log.warn("dropped malformed RecentAbort entry: {}", it.message)
                }.getOrNull()
            }
        } catch (e: Exception) {
            // Best-effort: a transient read failure leaves the local cooldown intact.
            // Sustained failures step the leader down via the elector's lease loop.
            log.warn("AbortLog snapshot failed: {}", e.message)
            emptyList()
        }
    }

    companion object {
        const val DEFAULT_ABORT_TTL_MS: Long = 5000L
        private const val ABORT_PREFIX = "/control/deadlock/aborts/"
    }
}

// Wire shape from the metastore-side RecentAbort. Field-name renames on the
// other side must update the @SerialName annotations here.
@Serializable
private data class RecentAbortJson(
    @kotlinx.serialization.SerialName("tx_id") val txId: Long,
    @kotlinx.serialization.SerialName("chosen_at_ms") val chosenAtMs: Long,
)
