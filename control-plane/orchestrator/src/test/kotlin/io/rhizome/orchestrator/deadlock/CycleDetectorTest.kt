package io.rhizome.orchestrator.deadlock

import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertTrue

class CycleDetectorTest {
    @Test
    fun `no edges means no cycle`() {
        assertTrue(CycleDetector.findCycles(emptyList()).isEmpty())
    }

    @Test
    fun `linear chain has no cycle`() {
        val edges = listOf(1L to 2L, 2L to 3L, 3L to 4L)
        assertTrue(CycleDetector.findCycles(edges).isEmpty())
    }

    @Test
    fun `classic two-tx deadlock is detected`() {
        // T1 -> T2 -> T1
        val edges = listOf(1L to 2L, 2L to 1L)
        val cycles = CycleDetector.findCycles(edges)
        assertEquals(1, cycles.size)
        assertEquals(setOf(1L, 2L), cycles[0].toSet())
    }

    @Test
    fun `three-tx cycle is detected`() {
        // T1 -> T2 -> T3 -> T1
        val edges = listOf(1L to 2L, 2L to 3L, 3L to 1L)
        val cycles = CycleDetector.findCycles(edges)
        assertEquals(1, cycles.size)
        assertEquals(setOf(1L, 2L, 3L), cycles[0].toSet())
    }

    @Test
    fun `self-loop counts as a cycle`() {
        val cycles = CycleDetector.findCycles(listOf(5L to 5L))
        assertEquals(listOf(listOf(5L)), cycles)
    }

    @Test
    fun `two disjoint cycles are both reported`() {
        val edges = listOf(
            1L to 2L,
            2L to 1L,
            7L to 8L,
            8L to 7L,
        )
        val cycles = CycleDetector.findCycles(edges)
        assertEquals(2, cycles.size)
        // Deterministic ordering: smaller min-tx first.
        assertEquals(setOf(1L, 2L), cycles[0].toSet())
        assertEquals(setOf(7L, 8L), cycles[1].toSet())
    }

    @Test
    fun `mixed linear tail and cycle only reports the cycle`() {
        //  0 -> 1 -> 2 -> 3 -> 1   (tail 0 + cycle {1,2,3})
        val edges = listOf(0L to 1L, 1L to 2L, 2L to 3L, 3L to 1L)
        val cycles = CycleDetector.findCycles(edges)
        assertEquals(1, cycles.size)
        assertEquals(setOf(1L, 2L, 3L), cycles.first().toSet())
    }

    @Test
    fun `canonical rotation starts at minimum tx id`() {
        val cycles = CycleDetector.findCycles(listOf(5L to 3L, 3L to 9L, 9L to 5L))
        assertEquals(1, cycles.size)
        assertEquals(3L, cycles[0].first(), "cycle should start at its unsigned minimum")
    }

    @Test
    fun `unsigned ordering treats large tx ids correctly`() {
        // min-tx by unsigned comparison, even though Long.MIN_VALUE's
        // signed representation is smaller.
        val neg = Long.MIN_VALUE // max unsigned
        val pos = 1L
        val cycles = CycleDetector.findCycles(listOf(neg to pos, pos to neg))
        assertEquals(1, cycles.size)
        assertEquals(pos, cycles[0].first(), "unsigned minimum starts the rotation")
    }

    @Test
    fun `results are sorted across multiple cycles`() {
        val edges = listOf(
            // cycle starting at 100
            100L to 101L,
            101L to 100L,
            // cycle starting at 5
            5L to 6L,
            6L to 5L,
            // cycle starting at 50
            50L to 51L,
            51L to 50L,
        )
        val cycles = CycleDetector.findCycles(edges)
        assertEquals(3, cycles.size)
        assertEquals(5L, cycles[0].first())
        assertEquals(50L, cycles[1].first())
        assertEquals(100L, cycles[2].first())
    }
}
