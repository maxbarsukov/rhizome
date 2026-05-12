package io.rhizome.gateway.routing

import kotlinx.coroutines.async
import kotlinx.coroutines.flow.first
import kotlinx.coroutines.flow.take
import kotlinx.coroutines.flow.toList
import kotlinx.coroutines.test.runTest
import kotlinx.coroutines.yield
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertTrue

class InMemoryClusterViewTest {
    @Test
    fun `empty view starts with no nodes and no shards`() = runTest {
        val view = InMemoryClusterView()
        val snap = view.snapshot()
        assertTrue(snap.nodes.isEmpty())
        assertTrue(snap.shards.isEmpty())
    }

    @Test
    fun `initial maps seed the snapshot`() = runTest {
        val nodes = mapOf(1L to NodeEntry(1, "h:1", "h:2"))
        val shards = mapOf(0L to ShardEntry(0, listOf(1)))
        val view = InMemoryClusterView(initialNodes = nodes, initialShards = shards)
        assertEquals(nodes, view.snapshot().nodes)
        assertEquals(shards, view.snapshot().shards)
    }

    @Test
    fun `putNode and removeNode update the snapshot`() = runTest {
        val view = InMemoryClusterView()
        view.putNode(NodeEntry(1, "a:1", "a:2"))
        view.putNode(NodeEntry(2, "b:1", "b:2"))
        assertEquals(2, view.snapshot().nodes.size)

        view.removeNode(1)
        assertEquals(setOf(2L), view.snapshot().nodes.keys)
    }

    @Test
    fun `putShard and removeShard update the snapshot`() = runTest {
        val view = InMemoryClusterView()
        view.putShard(ShardEntry(0, listOf(1, 2), leader = 1))
        view.putShard(ShardEntry(1, listOf(1, 2)))
        assertEquals(setOf(0L, 1L), view.snapshot().shards.keys)

        view.removeShard(0)
        assertEquals(setOf(1L), view.snapshot().shards.keys)
    }

    @Test
    fun `watch replays the current snapshot to late subscribers`() = runTest {
        val view = InMemoryClusterView(
            initialNodes = mapOf(7L to NodeEntry(7, "x:1", "x:2")),
        )
        // subscribe *after* the seed emit - replay=1 must deliver the
        // initial snapshot synthesised in init, or a router that binds
        // after bootstrap would hang forever.
        val first = view.watch().first()
        assertTrue(first.nodes.containsKey(7))
    }

    @Test
    fun `watch emits each mutation in order`() = runTest {
        val view = InMemoryClusterView()
        // subscribe first with take(4) so we capture seed + 3 mutations
        // deterministically; async lets us produce mutations below.
        val collector = async { view.watch().take(4).toList() }
        yield() // let the subscription attach before we mutate
        view.putNode(NodeEntry(1, "a:1", "a:2"))
        view.putShard(ShardEntry(0, listOf(1), leader = 1))
        view.removeNode(1)
        val seen = collector.await()

        assertEquals(4, seen.size)
        assertTrue(seen[0].nodes.isEmpty(), "seed snapshot should be empty")
        assertTrue(seen[1].nodes.containsKey(1), "node should appear after putNode")
        assertTrue(seen[2].shards.containsKey(0), "shard should appear after putShard")
        assertTrue(seen[3].nodes.isEmpty(), "node should vanish after removeNode")
    }
}
