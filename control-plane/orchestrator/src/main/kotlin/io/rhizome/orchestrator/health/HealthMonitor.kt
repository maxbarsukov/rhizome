package io.rhizome.orchestrator.health

import io.rhizome.orchestrator.registry.NodeEntry
import io.rhizome.orchestrator.registry.NodeRegistry
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.Job
import kotlinx.coroutines.SupervisorJob
import kotlinx.coroutines.async
import kotlinx.coroutines.awaitAll
import kotlinx.coroutines.cancel
import kotlinx.coroutines.delay
import kotlinx.coroutines.flow.MutableStateFlow
import kotlinx.coroutines.flow.StateFlow
import kotlinx.coroutines.flow.asStateFlow
import kotlinx.coroutines.flow.collectLatest
import kotlinx.coroutines.launch
import kotlinx.coroutines.sync.Mutex
import kotlinx.coroutines.sync.withLock
import org.slf4j.LoggerFactory
import kotlin.time.Duration
import kotlin.time.Duration.Companion.seconds

/**
 * Asymmetric hysteresis: a node flips unhealthy after [unhealthyThreshold]
 * consecutive failures, healthy again on the first success. Avoids flapping
 * on transient RPC errors while reintegrating quickly.
 */
class HealthMonitor(
    private val nodes: NodeRegistry,
    private val probe: HealthProbe,
    private val pollInterval: Duration = 1.seconds,
    private val unhealthyThreshold: Int = 3,
    scope: CoroutineScope = CoroutineScope(SupervisorJob() + Dispatchers.Default),
) : AutoCloseable {
    private val log = LoggerFactory.getLogger(HealthMonitor::class.java)
    private val ownedScope = scope
    private val mutex = Mutex()
    private val failures = mutableMapOf<Long, Int>()
    private val healthy = MutableStateFlow<Set<Long>>(emptySet())
    private val job: Job

    init {
        job = ownedScope.launch { run() }
    }

    fun healthy(): StateFlow<Set<Long>> = healthy.asStateFlow()

    override fun close() {
        job.cancel()
        ownedScope.cancel()
    }

    private suspend fun run() {
        // collectLatest restarts the poll loop on every registry snapshot.
        nodes.watch().collectLatest { pollOn(it) }
    }

    private suspend fun pollOn(current: List<NodeEntry>) {
        val ids = current.map { it.id }.toSet()
        mutex.withLock {
            failures.keys.retainAll(ids)
            healthy.value = healthy.value.intersect(ids)
        }
        while (true) {
            tick(current)
            delay(pollInterval)
        }
    }

    private suspend fun tick(current: List<NodeEntry>) {
        val results = current.map { entry ->
            ownedScope.async {
                entry.id to runCatching { probe.isReady(entry.id) }.getOrDefault(false)
            }
        }.awaitAll()

        val toPromote = mutableSetOf<Long>()
        val toDemote = mutableSetOf<Long>()
        mutex.withLock {
            for ((id, ready) in results) {
                if (ready) {
                    failures[id] = 0
                    if (id !in healthy.value) toPromote.add(id)
                } else {
                    val count = (failures[id] ?: 0) + 1
                    failures[id] = count
                    if (count >= unhealthyThreshold && id in healthy.value) toDemote.add(id)
                }
            }
            if (toPromote.isNotEmpty() || toDemote.isNotEmpty()) {
                healthy.value = (healthy.value + toPromote) - toDemote
            }
        }
        if (toPromote.isNotEmpty()) log.info("nodes now healthy: {}", toPromote)
        if (toDemote.isNotEmpty()) log.warn("nodes marked unhealthy: {}", toDemote)
    }
}
