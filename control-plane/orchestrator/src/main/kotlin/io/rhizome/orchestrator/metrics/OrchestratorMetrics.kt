package io.rhizome.orchestrator.metrics

import io.micrometer.core.instrument.Counter
import io.micrometer.core.instrument.Timer
import io.micrometer.prometheusmetrics.PrometheusConfig
import io.micrometer.prometheusmetrics.PrometheusMeterRegistry
import java.util.concurrent.TimeUnit

/**
 * Slow-path metrics (ADR-003). Three Prometheus series mirror the fast-path
 * probe metrics so Grafana can plot fast/slow symmetry side-by-side:
 *  - rhizome_deadlock_slow_tick_seconds       - Timer per DeadlockEngine.tick()
 *  - rhizome_deadlock_slow_cycles_detected_total
 *  - rhizome_deadlock_slow_aborts_fanout_total
 *
 * [disabled] returns a no-op so the engine never has to special-case nullability.
 */
class OrchestratorMetrics private constructor(
    private val registry: PrometheusMeterRegistry?,
) {
    private val tickTimer: Timer? = registry?.let {
        Timer.builder(TICK_SERIES)
            .description("DeadlockEngine.tick() wall-clock latency")
            .publishPercentileHistogram()
            .minimumExpectedValue(java.time.Duration.ofMillis(1))
            .maximumExpectedValue(java.time.Duration.ofSeconds(2))
            .register(it)
    }

    private val cyclesCounter: Counter? = registry?.let {
        Counter.builder(CYCLES_DETECTED_SERIES)
            .description("Cycles detected per slow-path tick")
            .register(it)
    }

    private val abortsCounter: Counter? = registry?.let {
        Counter.builder(ABORTS_FANOUT_SERIES)
            .description("Per-shard Abort RPCs successfully dispatched on the slow path")
            .register(it)
    }

    fun observeTick(elapsedMs: Long) {
        tickTimer?.record(elapsedMs, TimeUnit.MILLISECONDS)
    }

    fun observeCyclesDetected(count: Int) {
        if (count > 0) cyclesCounter?.increment(count.toDouble())
    }

    fun observeAbortsFanout(count: Int) {
        if (count > 0) abortsCounter?.increment(count.toDouble())
    }

    /** Empty string when disabled - callers wire the same /metrics route in both modes. */
    fun render(): String = registry?.scrape().orEmpty()

    fun isEnabled(): Boolean = registry != null

    companion object {
        const val TICK_SERIES = "rhizome_deadlock_slow_tick"
        const val CYCLES_DETECTED_SERIES = "rhizome_deadlock_slow_cycles_detected"
        const val ABORTS_FANOUT_SERIES = "rhizome_deadlock_slow_aborts_fanout"

        fun create(): OrchestratorMetrics =
            OrchestratorMetrics(PrometheusMeterRegistry(PrometheusConfig.DEFAULT))

        fun disabled(): OrchestratorMetrics = OrchestratorMetrics(registry = null)
    }
}
