package io.rhizome.orchestrator.deadlock

import kotlinx.serialization.ExperimentalSerializationApi
import kotlinx.serialization.SerialName
import kotlinx.serialization.Serializable
import kotlinx.serialization.json.Json
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.DynamicTest
import org.junit.jupiter.api.TestFactory

/**
 * Loads the shared fixture corpus authored in
 * `tests/fixtures/victim-selection.json` and asserts that the Kotlin
 * [VictimSelector.pickVictim] produces the same victim the Rust
 * `pick_victim` does in `crates/transaxxxtion/tests/victim_fixtures.rs`.
 *
 * Divergence = broken ADR-004 determinism invariant: fast-path (Rust)
 * and slow-path (Kotlin) would pick different victims from the same
 * cycle, violating the "<= 2 victims per cycle, usually 1" guarantee.
 *
 * JVM longs are signed but everywhere in the orchestrator we treat tx
 * ids as u64 bit-patterns (matching the Rust / proto definition). The
 * fixture carries `18446744073709551615` - u64::MAX - which overflows
 * a signed Long, so we deserialize ids and counts as [ULong] and then
 * reinterpret the bits via `toLong()` for the selector call. The
 * selector itself already uses [java.lang.Long.compareUnsigned] for
 * tie-breaks, which is what makes that reinterpret safe.
 */
@OptIn(ExperimentalSerializationApi::class)
class VictimSelectorFixturesTest {

    private companion object {
        private val JSON = Json { ignoreUnknownKeys = true }
    }

    @Serializable
    private data class Corpus(val cases: List<Case>)

    @Serializable
    private data class Case(
        val name: String,
        val cycle: List<ULong>,
        val costs: List<CostRow>,
        @SerialName("now_ms") val nowMs: Long,
        @SerialName("expected_victim") val expectedVictim: ULong?,
    )

    @Serializable
    private data class CostRow(
        @SerialName("tx_id") val txId: ULong,
        @SerialName("op_count") val opCount: ULong,
        @SerialName("started_ms") val startedMs: Long,
    )

    @TestFactory
    fun fixtures(): List<DynamicTest> {
        val raw = javaClass.classLoader
            .getResourceAsStream("victim-selection.json")
            .use {
                checkNotNull(it) { "victim-selection.json missing from test classpath" }
                    .readBytes()
                    .toString(Charsets.UTF_8)
            }
        val corpus = JSON.decodeFromString<Corpus>(raw)
        assertTrue(corpus.cases.isNotEmpty(), "fixture corpus must not be empty")
        return corpus.cases.map { case ->
            DynamicTest.dynamicTest(case.name) {
                val costMap: Map<Long, TxCost> = case.costs.associate {
                    it.txId.toLong() to TxCost(opCount = it.opCount.toLong(), startedMs = it.startedMs)
                }
                val cycle: List<Long> = case.cycle.map { it.toLong() }
                val actual = VictimSelector.pickVictim(cycle, costMap, case.nowMs)
                assertEquals(case.expectedVictim?.toLong(), actual, "case: ${case.name}")
            }
        }
    }
}
