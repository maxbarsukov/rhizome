package io.rhizome.orchestrator.deadlock

import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertNull

class VictimSelectorTest {
    private val now = 1_000L

    @Test
    fun `picks the tx with the smallest opCount times age`() {
        // T1: 10 ops x 900 ms = 9000
        // T2: 20 ops x 200 ms = 4000  <- cheapest
        // T3:  5 ops x 900 ms = 4500
        val costs = mapOf(
            1L to TxCost(opCount = 10, startedMs = 100),
            2L to TxCost(opCount = 20, startedMs = 800),
            3L to TxCost(opCount = 5, startedMs = 100),
        )
        assertEquals(2L, VictimSelector.pickVictim(listOf(1L, 2L, 3L), costs, now))
    }

    @Test
    fun `zero work tx is always cheapest`() {
        // A brand-new tx that hasn't done anything yet: opCount = 0.
        val costs = mapOf(
            1L to TxCost(opCount = 10, startedMs = 100),
            2L to TxCost(opCount = 0, startedMs = 500),
        )
        assertEquals(2L, VictimSelector.pickVictim(listOf(1L, 2L), costs, now))
    }

    @Test
    fun `tie on cost breaks on lower unsigned tx id`() {
        // Both 5 ops x 100 ms = 500. Tie breaks on unsigned-min tx id.
        val costs = mapOf(
            3L to TxCost(5, 900),
            7L to TxCost(5, 900),
        )
        assertEquals(3L, VictimSelector.pickVictim(listOf(3L, 7L), costs, now))
    }

    @Test
    fun `high bit tx id is treated as larger unsigned`() {
        // signed Long.MIN_VALUE would be "smaller" than 1 under signed
        // compare, but unsigned it's the maximum - tie-break should
        // pick tx 1, not Long.MIN_VALUE.
        val costs = mapOf(
            Long.MIN_VALUE to TxCost(5, 900),
            1L to TxCost(5, 900),
        )
        assertEquals(1L, VictimSelector.pickVictim(listOf(1L, Long.MIN_VALUE), costs, now))
    }

    @Test
    fun `tx without cost entry is skipped`() {
        // Missing cost must not give the tx a free zero-cost ride.
        val costs = mapOf(2L to TxCost(5, 100))
        assertEquals(2L, VictimSelector.pickVictim(listOf(1L, 2L), costs, now))
    }

    @Test
    fun `no cost entries returns null`() {
        assertNull(VictimSelector.pickVictim(listOf(1L, 2L), emptyMap(), now))
    }

    @Test
    fun `future startedMs clamps age to zero`() {
        // Clock skew: tx claims to have started in the future. Age <= 0
        // -> work = 0, so it's the cheapest victim and the tie-break
        // hands the pick to the lower tx id.
        val costs = mapOf(
            1L to TxCost(10, now + 500),
            2L to TxCost(10, now + 500),
        )
        assertEquals(1L, VictimSelector.pickVictim(listOf(1L, 2L), costs, now))
    }
}
