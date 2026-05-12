package io.rhizome.orchestrator.metrics

import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFalse
import kotlin.test.assertTrue

class OrchestratorMetricsTest {
    @Test
    fun `enabled surface emits all three series after recording`() {
        val m = OrchestratorMetrics.create()
        m.observeTick(elapsedMs = 7)
        m.observeCyclesDetected(2)
        m.observeAbortsFanout(3)

        val out = m.render()
        // Timer always emits _count and _sum series. With percentile histogram
        // enabled, `_count` is rendered as an integer (no `.0` suffix).
        assertTrue(out.contains("rhizome_deadlock_slow_tick_seconds_count 1"), "missing tick_seconds_count: $out")
        assertTrue(out.contains("rhizome_deadlock_slow_tick_seconds_sum"), "missing tick_seconds_sum: $out")
        // Counters end up as `<name>_total` in Prometheus exposition.
        assertTrue(out.contains("rhizome_deadlock_slow_cycles_detected_total 2.0"), "missing cycles_detected: $out")
        assertTrue(out.contains("rhizome_deadlock_slow_aborts_fanout_total 3.0"), "missing aborts_fanout: $out")
    }

    @Test
    fun `repeated observe accumulates counters`() {
        val m = OrchestratorMetrics.create()
        m.observeCyclesDetected(1)
        m.observeCyclesDetected(4)
        m.observeAbortsFanout(0) // 0 must not increment
        m.observeAbortsFanout(2)

        val out = m.render()
        assertTrue(out.contains("rhizome_deadlock_slow_cycles_detected_total 5.0"), out)
        assertTrue(out.contains("rhizome_deadlock_slow_aborts_fanout_total 2.0"), out)
    }

    @Test
    fun `tick timer captures count even for zero-duration ticks`() {
        val m = OrchestratorMetrics.create()
        m.observeTick(0)
        m.observeTick(1)
        m.observeTick(50)

        val out = m.render()
        // 3 observations regardless of duration. Histogram-bound `_count` is
        // emitted as a plain integer in Prometheus exposition (not `3.0` -
        // the `.0` suffix only appears on standalone Counters).
        assertTrue(out.contains("rhizome_deadlock_slow_tick_seconds_count 3"), out)
    }

    @Test
    fun `disabled surface renders empty body and reports not enabled`() {
        val m = OrchestratorMetrics.disabled()
        m.observeTick(10)
        m.observeCyclesDetected(7)
        m.observeAbortsFanout(11)

        assertEquals("", m.render())
        assertFalse(m.isEnabled())
    }

    @Test
    fun `enabled surface reports isEnabled true`() {
        assertTrue(OrchestratorMetrics.create().isEnabled())
    }
}
