package io.rhizome.orchestrator.bootstrap

import io.rhizome.orchestrator.placement.RoundRobinPlacer
import io.rhizome.orchestrator.registry.InMemoryNodeRegistry
import io.rhizome.orchestrator.registry.InMemoryShardRegistry
import io.rhizome.orchestrator.registry.NodeEntry
import io.rhizome.orchestrator.registry.ShardEntry
import kotlinx.coroutines.TimeoutCancellationException
import kotlinx.coroutines.async
import kotlinx.coroutines.coroutineScope
import kotlinx.coroutines.delay
import kotlinx.coroutines.runBlocking
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith
import kotlin.test.assertTrue
import kotlin.time.Duration.Companion.milliseconds

class ShardBootstrapTest {
    @Test
    fun `seeds full layout when registry is empty`() = runBlocking {
        val nodes = InMemoryNodeRegistry().apply {
            put(NodeEntry(1, clientAddr = "127.0.0.1:7001", peerAddr = "127.0.0.1:8001"))
            put(NodeEntry(2, clientAddr = "127.0.0.1:7002", peerAddr = "127.0.0.1:8002"))
            put(NodeEntry(3, clientAddr = "127.0.0.1:7003", peerAddr = "127.0.0.1:8003"))
        }
        val shards = InMemoryShardRegistry()

        val created = ShardBootstrap.ensureInitialLayout(
            nodes = nodes,
            shards = shards,
            placer = RoundRobinPlacer(),
            shardCount = 4,
            replicationFactor = 3,
        )

        assertEquals(4, created.size)
        val layout = shards.list()
        assertEquals(listOf(0L, 1L, 2L, 3L), layout.map { it.id })
        for (entry in layout) {
            assertEquals(3, entry.replicas.size, "shard ${entry.id}")
            assertEquals(entry.replicas.first(), entry.leader, "shard ${entry.id} leader hint")
            assertTrue(
                entry.replicas.toSet().all { it in setOf(1L, 2L, 3L) },
                "shard ${entry.id} replicas drawn from registered nodes: ${entry.replicas}",
            )
        }
    }

    @Test
    fun `second call is a no-op and does not duplicate entries`() = runBlocking {
        val nodes = InMemoryNodeRegistry().apply {
            put(NodeEntry(1, "127.0.0.1:7001", "127.0.0.1:8001"))
            put(NodeEntry(2, "127.0.0.1:7002", "127.0.0.1:8002"))
            put(NodeEntry(3, "127.0.0.1:7003", "127.0.0.1:8003"))
        }
        val shards = InMemoryShardRegistry()
        val placer = RoundRobinPlacer()

        ShardBootstrap.ensureInitialLayout(nodes, shards, placer, shardCount = 4, replicationFactor = 3)
        val firstSnapshot = shards.list()

        val secondRun = ShardBootstrap.ensureInitialLayout(
            nodes = nodes,
            shards = shards,
            placer = placer,
            shardCount = 4,
            replicationFactor = 3,
        )
        assertEquals(emptyList(), secondRun)
        assertEquals(firstSnapshot, shards.list())
    }

    @Test
    fun `preserves pre-existing shard entries across restart`() = runBlocking {
        val nodes = InMemoryNodeRegistry().apply {
            put(NodeEntry(1, "127.0.0.1:7001", "127.0.0.1:8001"))
            put(NodeEntry(2, "127.0.0.1:7002", "127.0.0.1:8002"))
            put(NodeEntry(3, "127.0.0.1:7003", "127.0.0.1:8003"))
        }
        val shards = InMemoryShardRegistry()
        // Operator-overridden entry with a non-round-robin replica set.
        val pinned = ShardEntry(id = 0, replicas = listOf(3, 2, 1), leader = 3)
        shards.put(pinned)

        ShardBootstrap.ensureInitialLayout(
            nodes = nodes,
            shards = shards,
            placer = RoundRobinPlacer(),
            shardCount = 4,
            replicationFactor = 3,
        )

        assertEquals(pinned, shards.list().single { it.id == 0L })
        assertEquals(listOf(0L, 1L, 2L, 3L), shards.list().map { it.id })
    }

    @Test
    fun `waits for enough nodes before seeding`() = runBlocking {
        val nodes = InMemoryNodeRegistry().apply {
            put(NodeEntry(1, "127.0.0.1:7001", "127.0.0.1:8001"))
        }
        val shards = InMemoryShardRegistry()

        coroutineScope {
            val seeding = async {
                ShardBootstrap.ensureInitialLayout(
                    nodes = nodes,
                    shards = shards,
                    placer = RoundRobinPlacer(),
                    shardCount = 2,
                    replicationFactor = 3,
                    waitForNodes = 2_000.milliseconds,
                )
            }
            // Let the bootstrap poll once under-quorum, then fill in.
            delay(150)
            assertEquals(emptyList(), shards.list(), "bootstrap must not write before quorum")
            nodes.put(NodeEntry(2, "127.0.0.1:7002", "127.0.0.1:8002"))
            nodes.put(NodeEntry(3, "127.0.0.1:7003", "127.0.0.1:8003"))
            val created = seeding.await()
            assertEquals(2, created.size)
            assertEquals(2, shards.list().size)
        }
    }

    @Test
    fun `times out when not enough nodes ever register`() = runBlocking {
        val nodes = InMemoryNodeRegistry().apply {
            put(NodeEntry(1, "127.0.0.1:7001", "127.0.0.1:8001"))
        }
        val shards = InMemoryShardRegistry()

        assertFailsWith<TimeoutCancellationException> {
            ShardBootstrap.ensureInitialLayout(
                nodes = nodes,
                shards = shards,
                placer = RoundRobinPlacer(),
                shardCount = 1,
                replicationFactor = 3,
                waitForNodes = 200.milliseconds,
            )
        }
        assertEquals(emptyList(), shards.list())
    }
}
