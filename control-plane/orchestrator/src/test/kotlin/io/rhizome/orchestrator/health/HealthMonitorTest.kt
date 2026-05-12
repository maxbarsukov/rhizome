package io.rhizome.orchestrator.health

import io.rhizome.orchestrator.registry.InMemoryNodeRegistry
import io.rhizome.orchestrator.registry.NodeEntry
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.ExperimentalCoroutinesApi
import kotlinx.coroutines.SupervisorJob
import kotlinx.coroutines.flow.first
import kotlinx.coroutines.test.StandardTestDispatcher
import kotlinx.coroutines.test.advanceTimeBy
import kotlinx.coroutines.test.runTest
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.atomic.AtomicInteger
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.time.Duration.Companion.milliseconds

@OptIn(ExperimentalCoroutinesApi::class)
class HealthMonitorTest {
    /** Probe whose result per-node can be flipped at runtime. */
    private class ProgrammableProbe : HealthProbe {
        private val ready = ConcurrentHashMap<Long, Boolean>()
        val probeCount = AtomicInteger(0)

        fun set(id: Long, value: Boolean) { ready[id] = value }

        override suspend fun isReady(nodeId: Long): Boolean {
            probeCount.incrementAndGet()
            return ready[nodeId] ?: false
        }
    }

    private fun node(id: Long) = NodeEntry(id = id, clientAddr = "h:$id", peerAddr = "h:${id}1")

    @Test
    fun `healthy set is empty before the first successful probe`() = runTest {
        val registry = InMemoryNodeRegistry()
        registry.put(node(1))
        val probe = ProgrammableProbe() // all nodes unready by default
        val scope = CoroutineScope(SupervisorJob() + StandardTestDispatcher(testScheduler))
        val monitor = HealthMonitor(registry, probe, pollInterval = 10.milliseconds, unhealthyThreshold = 3, scope = scope)

        advanceTimeBy(50.milliseconds)
        assertEquals(emptySet(), monitor.healthy().value)
        monitor.close()
    }

    @Test
    fun `probe success promotes a node to healthy on the next tick`() = runTest {
        val registry = InMemoryNodeRegistry()
        registry.put(node(1))
        val probe = ProgrammableProbe().apply { set(1, true) }
        val scope = CoroutineScope(SupervisorJob() + StandardTestDispatcher(testScheduler))
        val monitor = HealthMonitor(registry, probe, pollInterval = 10.milliseconds, unhealthyThreshold = 3, scope = scope)

        val healthy = monitor.healthy().first { it.isNotEmpty() }
        assertEquals(setOf(1L), healthy)
        monitor.close()
    }

    @Test
    fun `three consecutive failures demote a previously-healthy node`() = runTest {
        val registry = InMemoryNodeRegistry()
        registry.put(node(1))
        val probe = ProgrammableProbe().apply { set(1, true) }
        val scope = CoroutineScope(SupervisorJob() + StandardTestDispatcher(testScheduler))
        val monitor = HealthMonitor(registry, probe, pollInterval = 10.milliseconds, unhealthyThreshold = 3, scope = scope)
        monitor.healthy().first { it.contains(1L) }

        probe.set(1, false)
        // Three failed polls past the promotion; give a little cushion for
        // the virtual-time scheduler to run the whole tick pipeline.
        advanceTimeBy(100.milliseconds)
        assertEquals(emptySet(), monitor.healthy().value)
        monitor.close()
    }

    @Test
    fun `first successful probe reinstates a previously-unhealthy node`() = runTest {
        val registry = InMemoryNodeRegistry()
        registry.put(node(1))
        val probe = ProgrammableProbe() // unready
        val scope = CoroutineScope(SupervisorJob() + StandardTestDispatcher(testScheduler))
        val monitor = HealthMonitor(registry, probe, pollInterval = 10.milliseconds, unhealthyThreshold = 3, scope = scope)
        advanceTimeBy(100.milliseconds)
        assertEquals(emptySet(), monitor.healthy().value)

        probe.set(1, true)
        val restored = monitor.healthy().first { it.contains(1L) }
        assertEquals(setOf(1L), restored)
        monitor.close()
    }

    @Test
    fun `removing a node drops it from the healthy set`() = runTest {
        val registry = InMemoryNodeRegistry()
        registry.put(node(1))
        registry.put(node(2))
        val probe = ProgrammableProbe().apply { set(1, true); set(2, true) }
        val scope = CoroutineScope(SupervisorJob() + StandardTestDispatcher(testScheduler))
        val monitor = HealthMonitor(registry, probe, pollInterval = 10.milliseconds, unhealthyThreshold = 3, scope = scope)
        monitor.healthy().first { it.size == 2 }

        registry.remove(1)
        val shrunk = monitor.healthy().first { !it.contains(1L) }
        assertEquals(setOf(2L), shrunk)
        monitor.close()
    }
}
