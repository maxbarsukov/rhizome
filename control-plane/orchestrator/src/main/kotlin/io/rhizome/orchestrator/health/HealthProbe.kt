package io.rhizome.orchestrator.health

import io.rhizome.orchestrator.control.ControlClientPool
import kotlinx.coroutines.TimeoutCancellationException
import kotlinx.coroutines.withTimeout
import org.slf4j.LoggerFactory
import kotlin.time.Duration
import kotlin.time.Duration.Companion.seconds

/**
 * Readiness check for one node, abstracted so the monitor can be
 * exercised without real RPC. One probe per node per poll tick.
 */
fun interface HealthProbe {
    /** True if the node responded as ready within the probe's own timeout. */
    suspend fun isReady(nodeId: Long): Boolean
}

/**
 * Default probe: a `GetNodeStatus` RPC through the
 * [ControlClientPool]. We already hold a channel to every registered
 * node for control ops - re-using it for liveness avoids a second
 * endpoint per node and piggybacks on the same auth path when mTLS
 * lands.
 */
class ControlPoolProbe(
    private val pool: ControlClientPool,
    private val timeout: Duration = 1.seconds,
) : HealthProbe {
    private val log = LoggerFactory.getLogger(ControlPoolProbe::class.java)

    override suspend fun isReady(nodeId: Long): Boolean = try {
        withTimeout(timeout) { pool.getNodeStatus(nodeId) }
        true
    } catch (_: TimeoutCancellationException) {
        false
    } catch (e: Exception) {
        log.debug("probe for node {} failed: {}", nodeId, e.message)
        false
    }
}
