package io.rhizome.orchestrator.registry

import kotlinx.coroutines.flow.first
import kotlinx.coroutines.test.runTest
import kotlin.test.Test
import kotlin.test.assertEquals

class InMemoryNodeRegistryTest {
    @Test
    fun `snapshot starts empty`() = runTest {
        val reg = InMemoryNodeRegistry()
        assertEquals(emptyList(), reg.snapshot())
    }

    @Test
    fun `put then snapshot returns entries sorted by id`() = runTest {
        val reg = InMemoryNodeRegistry()
        reg.put(NodeEntry(id = 3, clientAddr = "h:3000", peerAddr = "h:3001"))
        reg.put(NodeEntry(id = 1, clientAddr = "h:1000", peerAddr = "h:1001"))
        val snap = reg.snapshot()
        assertEquals(listOf(1L, 3L), snap.map { it.id })
    }

    @Test
    fun `remove drops the matching entry`() = runTest {
        val reg = InMemoryNodeRegistry()
        reg.put(NodeEntry(id = 1, clientAddr = "h:1000", peerAddr = "h:1001"))
        reg.put(NodeEntry(id = 2, clientAddr = "h:2000", peerAddr = "h:2001"))
        reg.remove(1)
        assertEquals(listOf(2L), reg.snapshot().map { it.id })
    }

    @Test
    fun `watch replays the current snapshot to new subscribers`() = runTest {
        val reg = InMemoryNodeRegistry()
        reg.put(NodeEntry(id = 5, clientAddr = "h:5000", peerAddr = "h:5001"))
        val first = reg.watch().first()
        assertEquals(listOf(5L), first.map { it.id })
    }

    @Test
    fun `watch emits an empty list before any writes`() = runTest {
        val reg = InMemoryNodeRegistry()
        assertEquals(emptyList(), reg.watch().first())
    }
}
