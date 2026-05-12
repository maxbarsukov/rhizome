package io.rhizome.orchestrator.deadlock

import com.google.protobuf.ByteString
import io.rhizome.orchestrator.metrics.OrchestratorMetrics
import io.rhizome.orchestrator.registry.InMemoryNodeRegistry
import io.rhizome.orchestrator.registry.InMemoryShardRegistry
import io.rhizome.orchestrator.registry.NodeEntry
import io.rhizome.orchestrator.registry.ShardEntry
import io.rhizome.proto.v1.DeadlockAbortRequest
import io.rhizome.proto.v1.DeadlockAbortResponse
import kotlinx.coroutines.sync.Mutex
import kotlinx.coroutines.sync.withLock
import kotlinx.coroutines.test.runTest
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertTrue

/**
 * End-to-end wiring tests for [DeadlockEngine]. Uses an in-memory
 * sink instead of a live gRPC client pool so each tick's dispatch
 * plan is directly observable.
 */
class DeadlockEngineTest {
    private fun edge(waiter: Long, holder: Long) =
        WaitEdge(waiter, holder, ByteString.copyFromUtf8("k"), 0)

    @Test
    fun `two-tx cycle fans abort to both reported shards`() = runTest {
        val graph = GlobalWaitGraph()
        // Tx 1 lives on shard 0, tx 2 lives on shard 1, and the cycle
        // crosses shards (classic write-write deadlock pattern).
        graph.ingest(
            ShardSnapshot(
                shardId = 0,
                epochMs = 0,
                edges = listOf(edge(1, 2)),
                costs = mapOf(1L to TxCost(3, 100), 2L to TxCost(10, 100)),
            ),
        )
        graph.ingest(
            ShardSnapshot(
                shardId = 1,
                epochMs = 0,
                edges = listOf(edge(2, 1)),
                costs = mapOf(1L to TxCost(3, 100), 2L to TxCost(10, 100)),
            ),
        )

        val shards = InMemoryShardRegistry().also {
            it.put(ShardEntry(id = 0, replicas = listOf(10), leader = 10))
            it.put(ShardEntry(id = 1, replicas = listOf(20), leader = 20))
        }
        val nodes = InMemoryNodeRegistry().also {
            it.put(NodeEntry(id = 10, clientAddr = "a:1", peerAddr = "a:2"))
            it.put(NodeEntry(id = 20, clientAddr = "b:1", peerAddr = "b:2"))
        }
        val sink = RecordingAbortSink()
        val engine = engineOf(graph, shards, nodes, sink, nowMs = 1_000)

        val dispatches = engine.tick()
        assertEquals(1, dispatches.size)
        val d = dispatches.single()
        // Tx 1 has work=3*900=2700; tx 2 has 10*900=9000. Tx 1 wins.
        assertEquals(1L, d.victim)
        // Fan-out hit both shards' leaders.
        assertEquals(setOf("a:1", "b:1"), d.dispatched.map { it.second }.toSet())
        assertTrue(d.failed.isEmpty())
        assertEquals(2, sink.calls.size)
        // Reason line mentions the cycle for operator eyes.
        assertTrue(sink.calls.all { it.second.reason.contains("->") })
    }

    @Test
    fun `cooldown suppresses repeat aborts on the next tick`() = runTest {
        val graph = GlobalWaitGraph()
        graph.ingest(
            ShardSnapshot(
                0,
                0,
                listOf(edge(1, 2), edge(2, 1)),
                mapOf(1L to TxCost(1, 100), 2L to TxCost(5, 100)),
            ),
        )
        val shards = InMemoryShardRegistry().also {
            it.put(ShardEntry(id = 0, replicas = listOf(10), leader = 10))
        }
        val nodes = InMemoryNodeRegistry().also {
            it.put(NodeEntry(id = 10, clientAddr = "a:1", peerAddr = "a:2"))
        }
        val sink = RecordingAbortSink()
        val engine = engineOf(graph, shards, nodes, sink, nowMs = 1_000)

        val first = engine.tick()
        assertEquals(1, first.single().dispatched.size)

        // Same graph, same tick window -> the victim is still in the
        // cooldown set, so the engine emits *no* new dispatch for it.
        val second = engine.tick()
        assertTrue(second.isEmpty(), "victim in cooldown must not be re-aborted")
        assertEquals(1, sink.calls.size)
    }

    @Test
    fun `replicated cooldown from previous leader blocks fresh victim selection`() = runTest {
        // Failover scenario: previous leader aborted tx 1 at T=950ms
        // and persisted the cooldown into MetastoreAbortLog. The new
        // leader's clock is at T=1000ms (50ms after that choice).
        // With the default 5s abortCooldown, the entry is still hot
        // - the engine must consult `abortLog.snapshot()` and refuse
        // to re-select tx 1 even though it sees the same cycle.
        val graph = GlobalWaitGraph()
        graph.ingest(
            ShardSnapshot(
                0,
                0,
                listOf(edge(1, 2), edge(2, 1)),
                mapOf(1L to TxCost(1, 100), 2L to TxCost(5, 100)),
            ),
        )
        val shards = InMemoryShardRegistry().also {
            it.put(ShardEntry(id = 0, replicas = listOf(10), leader = 10))
        }
        val nodes = InMemoryNodeRegistry().also {
            it.put(NodeEntry(id = 10, clientAddr = "a:1", peerAddr = "a:2"))
        }
        val sink = RecordingAbortSink()
        val abortLog = RecordingAbortLog(
            replicatedCooldown = listOf(AbortLog.CooldownEntry(txId = 1L, chosenAtMs = 950L)),
        )
        val engine = DeadlockEngine(
            graph = graph,
            shards = shards,
            nodes = nodes,
            clientPool = sink,
            abortLog = abortLog,
            config = DeadlockEngineConfig(clock = { 1_000L }),
            autoStart = false,
        )

        val dispatched = engine.tick()
        assertTrue(
            dispatched.isEmpty(),
            "victim cooled down by previous leader must not be re-selected: $dispatched",
        )
        assertEquals(0, sink.calls.size, "no new Abort fan-out on a tick that hits a replicated cooldown")
        assertEquals(0, abortLog.records.size, "no fresh cooldown record for a tx already in the ledger")
    }

    @Test
    fun `replicated cooldown ages out at original chosenAtMs not at hydration time`() = runTest {
        // Regression: the failover hydrate path must seed
        // `recentAborts` with the *original* `chosenAtMs` from the
        // ledger, not "now on the new leader". If we used `now`, the
        // local cooldown would extend `abortCooldown` ms past the
        // metastore TTL - global and local cooldown windows desync.
        //
        // Default abortCooldown = 5_000ms. Original choice at T=100.
        // New leader clock at T=5_200 (so original is 5.1s old -
        // *past* abortCooldown). The engine MUST still run the cycle
        // and dispatch its own abort, because the replicated entry
        // has aged out from its perspective. If hydrate used `now`
        // (=5_200) instead, the entry would be treated as fresh and
        // block the dispatch - that's the bug.
        val graph = GlobalWaitGraph()
        graph.ingest(
            ShardSnapshot(
                0,
                0,
                listOf(edge(1, 2), edge(2, 1)),
                mapOf(1L to TxCost(1, 100), 2L to TxCost(5, 100)),
            ),
        )
        val shards = InMemoryShardRegistry().also {
            it.put(ShardEntry(id = 0, replicas = listOf(10), leader = 10))
        }
        val nodes = InMemoryNodeRegistry().also {
            it.put(NodeEntry(id = 10, clientAddr = "a:1", peerAddr = "a:2"))
        }
        val sink = RecordingAbortSink()
        val abortLog = RecordingAbortLog(
            replicatedCooldown = listOf(AbortLog.CooldownEntry(txId = 1L, chosenAtMs = 100L)),
        )
        val engine = DeadlockEngine(
            graph = graph,
            shards = shards,
            nodes = nodes,
            clientPool = sink,
            abortLog = abortLog,
            config = DeadlockEngineConfig(clock = { 5_200L }),
            autoStart = false,
        )

        val dispatched = engine.tick()
        assertEquals(
            1,
            dispatched.size,
            "stale replicated cooldown (older than abortCooldown) must NOT block selection",
        )
        assertEquals(1L, dispatched.single().victim, "tx 1 is selected anyway since cooldown aged out")
        assertEquals(1, abortLog.records.size, "engine records its own fresh cooldown after dispatch")
    }

    @Test
    fun `missing leader reports failure and does not mark cooldown`() = runTest {
        val graph = GlobalWaitGraph()
        graph.ingest(
            ShardSnapshot(
                0,
                0,
                listOf(edge(1, 2), edge(2, 1)),
                mapOf(1L to TxCost(1, 100), 2L to TxCost(5, 100)),
            ),
        )
        val shards = InMemoryShardRegistry().also {
            // Shard 0 is registered but has no leader and no replicas -
            // the engine should degrade gracefully.
            it.put(ShardEntry(id = 0, replicas = emptyList(), leader = null))
        }
        val nodes = InMemoryNodeRegistry()
        val sink = RecordingAbortSink()
        val engine = engineOf(graph, shards, nodes, sink, nowMs = 1_000)

        val first = engine.tick()
        assertTrue(first.single().dispatched.isEmpty())
        assertTrue(first.single().failed.isNotEmpty())
        assertTrue(sink.calls.isEmpty())

        // No cooldown entry -> a subsequent tick (after we fix routing)
        // would re-attempt; here we just verify the same failure path
        // fires again.
        val second = engine.tick()
        assertTrue(second.single().failed.isNotEmpty())
    }

    @Test
    fun `no cycles means no dispatch`() = runTest {
        val graph = GlobalWaitGraph()
        // Linear wait, no cycle.
        graph.ingest(
            ShardSnapshot(
                0,
                0,
                listOf(edge(1, 2)),
                mapOf(1L to TxCost(1, 100), 2L to TxCost(5, 100)),
            ),
        )
        val shards = InMemoryShardRegistry().also {
            it.put(ShardEntry(id = 0, replicas = listOf(10), leader = 10))
        }
        val nodes = InMemoryNodeRegistry().also {
            it.put(NodeEntry(id = 10, clientAddr = "a:1", peerAddr = "a:2"))
        }
        val sink = RecordingAbortSink()
        val engine = engineOf(graph, shards, nodes, sink, nowMs = 1_000)

        assertTrue(engine.tick().isEmpty())
        assertTrue(sink.calls.isEmpty())
    }

    @Test
    fun `non-leader tick is a no-op`() = runTest {
        val graph = GlobalWaitGraph()
        graph.ingest(
            ShardSnapshot(
                0,
                0,
                listOf(edge(1, 2), edge(2, 1)),
                mapOf(1L to TxCost(1, 100), 2L to TxCost(5, 100)),
            ),
        )
        val shards = InMemoryShardRegistry().also {
            it.put(ShardEntry(id = 0, replicas = listOf(10), leader = 10))
        }
        val nodes = InMemoryNodeRegistry().also {
            it.put(NodeEntry(id = 10, clientAddr = "a:1", peerAddr = "a:2"))
        }
        val sink = RecordingAbortSink()
        val engine = DeadlockEngine(
            graph = graph,
            shards = shards,
            nodes = nodes,
            clientPool = sink,
            leadership = LeadershipGate.NeverLeader,
            config = DeadlockEngineConfig(clock = { 1_000L }),
            autoStart = false,
        )

        assertTrue(engine.tick().isEmpty(), "not leader -> no dispatch")
        assertTrue(sink.calls.isEmpty(), "not leader -> no Abort RPC")
    }

    @Test
    fun `abortLog records victim after successful dispatch`() = runTest {
        val graph = GlobalWaitGraph()
        graph.ingest(
            ShardSnapshot(
                0,
                0,
                listOf(edge(1, 2), edge(2, 1)),
                mapOf(1L to TxCost(1, 100), 2L to TxCost(5, 100)),
            ),
        )
        val shards = InMemoryShardRegistry().also {
            it.put(ShardEntry(id = 0, replicas = listOf(10), leader = 10))
        }
        val nodes = InMemoryNodeRegistry().also {
            it.put(NodeEntry(id = 10, clientAddr = "a:1", peerAddr = "a:2"))
        }
        val sink = RecordingAbortSink()
        val recorder = RecordingAbortLog()
        val engine = DeadlockEngine(
            graph = graph,
            shards = shards,
            nodes = nodes,
            clientPool = sink,
            abortLog = recorder,
            config = DeadlockEngineConfig(clock = { 1_000L }),
            autoStart = false,
        )

        val dispatches = engine.tick()
        assertEquals(1, dispatches.size)
        assertEquals(1, recorder.records.size, "victim recorded in AbortLog")
        val rec = recorder.records.single()
        assertEquals(1L, rec.victim)
        assertEquals(1_000L, rec.nowMs)
        assertTrue(rec.cycle.containsAll(listOf(1L, 2L)))
    }

    @Test
    fun `abortLog not called when dispatch fully fails`() = runTest {
        val graph = GlobalWaitGraph()
        graph.ingest(
            ShardSnapshot(
                0,
                0,
                listOf(edge(1, 2), edge(2, 1)),
                mapOf(1L to TxCost(1, 100), 2L to TxCost(5, 100)),
            ),
        )
        val shards = InMemoryShardRegistry().also {
            it.put(ShardEntry(id = 0, replicas = emptyList(), leader = null))
        }
        val nodes = InMemoryNodeRegistry()
        val sink = RecordingAbortSink()
        val recorder = RecordingAbortLog()
        val engine = DeadlockEngine(
            graph = graph,
            shards = shards,
            nodes = nodes,
            clientPool = sink,
            abortLog = recorder,
            config = DeadlockEngineConfig(clock = { 1_000L }),
            autoStart = false,
        )

        engine.tick()
        assertTrue(recorder.records.isEmpty(), "no successful dispatch -> no abortLog entry")
    }

    @Test
    fun `metrics record cycles and fanout after dispatch`() = runTest {
        val graph = GlobalWaitGraph()
        // Cross-shard cycle, victim shard membership = {0, 1}.
        graph.ingest(
            ShardSnapshot(
                shardId = 0,
                epochMs = 0,
                edges = listOf(edge(1, 2)),
                costs = mapOf(1L to TxCost(3, 100), 2L to TxCost(10, 100)),
            ),
        )
        graph.ingest(
            ShardSnapshot(
                shardId = 1,
                epochMs = 0,
                edges = listOf(edge(2, 1)),
                costs = mapOf(1L to TxCost(3, 100), 2L to TxCost(10, 100)),
            ),
        )
        val shards = InMemoryShardRegistry().also {
            it.put(ShardEntry(id = 0, replicas = listOf(10), leader = 10))
            it.put(ShardEntry(id = 1, replicas = listOf(20), leader = 20))
        }
        val nodes = InMemoryNodeRegistry().also {
            it.put(NodeEntry(id = 10, clientAddr = "a:1", peerAddr = "a:2"))
            it.put(NodeEntry(id = 20, clientAddr = "b:1", peerAddr = "b:2"))
        }
        val metrics = OrchestratorMetrics.create()
        val engine = DeadlockEngine(
            graph = graph,
            shards = shards,
            nodes = nodes,
            clientPool = RecordingAbortSink(),
            config = DeadlockEngineConfig(clock = { 1_000L }, metrics = metrics),
            autoStart = false,
        )

        engine.tick()

        val out = metrics.render()
        assertTrue(out.contains("rhizome_deadlock_slow_tick_seconds_count 1"), out)
        assertTrue(out.contains("rhizome_deadlock_slow_cycles_detected_total 1.0"), out)
        // Two shards, both reachable -> fanout = 2.
        assertTrue(out.contains("rhizome_deadlock_slow_aborts_fanout_total 2.0"), out)
    }

    @Test
    fun `metrics record tick even when no cycles`() = runTest {
        val graph = GlobalWaitGraph()
        // Linear, no cycles.
        graph.ingest(
            ShardSnapshot(
                0,
                0,
                listOf(edge(1, 2)),
                mapOf(1L to TxCost(1, 100), 2L to TxCost(5, 100)),
            ),
        )
        val shards = InMemoryShardRegistry().also {
            it.put(ShardEntry(id = 0, replicas = listOf(10), leader = 10))
        }
        val nodes = InMemoryNodeRegistry().also {
            it.put(NodeEntry(id = 10, clientAddr = "a:1", peerAddr = "a:2"))
        }
        val metrics = OrchestratorMetrics.create()
        val engine = DeadlockEngine(
            graph = graph,
            shards = shards,
            nodes = nodes,
            clientPool = RecordingAbortSink(),
            config = DeadlockEngineConfig(clock = { 1_000L }, metrics = metrics),
            autoStart = false,
        )

        engine.tick()

        val out = metrics.render()
        assertTrue(out.contains("rhizome_deadlock_slow_tick_seconds_count 1"), out)
        // Counter without samples: Prometheus exposition still emits a `_total 0.0` line
        // for registered counters - exact value just needs to be 0.
        assertTrue(out.contains("rhizome_deadlock_slow_cycles_detected_total 0.0"), out)
        assertTrue(out.contains("rhizome_deadlock_slow_aborts_fanout_total 0.0"), out)
    }

    @Test
    fun `cycle with no cost entries is skipped not crashed`() = runTest {
        val graph = GlobalWaitGraph()
        // Cycle exists but the selector can't pick a victim.
        graph.ingest(
            ShardSnapshot(
                0,
                0,
                listOf(edge(1, 2), edge(2, 1)),
                emptyMap(),
            ),
        )
        val shards = InMemoryShardRegistry().also {
            it.put(ShardEntry(id = 0, replicas = listOf(10), leader = 10))
        }
        val nodes = InMemoryNodeRegistry().also {
            it.put(NodeEntry(id = 10, clientAddr = "a:1", peerAddr = "a:2"))
        }
        val sink = RecordingAbortSink()
        val engine = engineOf(graph, shards, nodes, sink, nowMs = 1_000)

        assertTrue(engine.tick().isEmpty(), "no cost data -> no victim -> no dispatch")
        assertTrue(sink.calls.isEmpty())
    }

    private fun engineOf(
        graph: GlobalWaitGraph,
        shards: InMemoryShardRegistry,
        nodes: InMemoryNodeRegistry,
        sink: DeadlockAbortSink,
        nowMs: Long,
    ) = DeadlockEngine(
        graph = graph,
        shards = shards,
        nodes = nodes,
        clientPool = sink,
        config = DeadlockEngineConfig(clock = { nowMs }),
        autoStart = false,
    )

    private class RecordingAbortSink : DeadlockAbortSink {
        private val mutex = Mutex()
        val calls: MutableList<Pair<String, DeadlockAbortRequest>> = mutableListOf()

        override suspend fun abort(
            address: String,
            request: DeadlockAbortRequest,
        ): DeadlockAbortResponse {
            mutex.withLock { calls.add(address to request) }
            return DeadlockAbortResponse.newBuilder().setOk(true).setAlready(false).build()
        }
    }

    private data class AbortRecord(val victim: Long, val cycle: List<Long>, val nowMs: Long)

    private class RecordingAbortLog(
        val replicatedCooldown: List<AbortLog.CooldownEntry> = emptyList(),
    ) : AbortLog {
        val records = mutableListOf<AbortRecord>()
        override suspend fun record(victim: Long, cycle: List<Long>, nowMs: Long) {
            records.add(AbortRecord(victim, cycle.toList(), nowMs))
        }
        override suspend fun snapshot(): List<AbortLog.CooldownEntry> = replicatedCooldown
    }
}
