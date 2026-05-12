package io.rhizome.orchestrator.registry

import kotlinx.coroutines.flow.first
import kotlinx.coroutines.test.runTest
import kotlin.test.Test
import kotlin.test.assertEquals

class InMemoryShardRegistryTest {
    @Test
    fun `list starts empty and watch emits empty snapshot`() = runTest {
        val reg = InMemoryShardRegistry()
        assertEquals(emptyList(), reg.list())
        assertEquals(emptyList(), reg.watch().first())
    }

    @Test
    fun `put then list returns entries sorted by id`() = runTest {
        val reg = InMemoryShardRegistry()
        reg.put(ShardEntry(id = 2, replicas = listOf(1, 2, 3), leader = 2))
        reg.put(ShardEntry(id = 1, replicas = listOf(1, 2, 3), leader = 1))
        assertEquals(listOf(1L, 2L), reg.list().map { it.id })
    }

    @Test
    fun `delete removes the shard`() = runTest {
        val reg = InMemoryShardRegistry()
        reg.put(ShardEntry(id = 1, replicas = listOf(1, 2, 3)))
        reg.put(ShardEntry(id = 2, replicas = listOf(1, 2, 3)))
        reg.delete(1)
        assertEquals(listOf(2L), reg.list().map { it.id })
    }

    @Test
    fun `watch replays the current state to late subscribers`() = runTest {
        val reg = InMemoryShardRegistry()
        reg.put(ShardEntry(id = 7, replicas = listOf(1, 2, 3), leader = 1))
        val observed = reg.watch().first()
        assertEquals(listOf(7L), observed.map { it.id })
        assertEquals(1L, observed.single().leader)
    }

    @Test
    fun `put overwrites the previous entry for the same id`() = runTest {
        val reg = InMemoryShardRegistry()
        reg.put(ShardEntry(id = 1, replicas = listOf(1, 2, 3), leader = 1))
        reg.put(ShardEntry(id = 1, replicas = listOf(1, 2, 3), leader = 2))
        assertEquals(2L, reg.list().single().leader)
    }
}
