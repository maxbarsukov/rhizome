package io.rhizome.orchestrator.autonomy

import io.rhizome.orchestrator.placement.Placer
import io.rhizome.orchestrator.registry.ShardEntry

/**
 * A cluster invariant and a remediation. A [Rule] reads a pure
 * [RuleContext] snapshot and proposes [Action]s to repair violations.
 * Rules never mutate state directly - the engine validates, orders,
 * and applies proposals.
 *
 * Rules run on every evaluation tick of the engine. They must be
 * cheap and deterministic: the same context must always produce the
 * same actions so two orchestrators observing the same etcd state
 * don't fight each other (engine-level arbitration is a future
 * extension; deterministic rules keep conflicts trivial).
 */
interface Rule {
    /** Stable short name used in logs and metrics labels. */
    val name: String

    fun evaluate(ctx: RuleContext): List<Action>
}

/**
 * Read-only snapshot handed to rules on each evaluation tick. Two
 * rules seeing the same context must reach the same conclusions, so
 * callers construct one [RuleContext] per tick and share it.
 */
data class RuleContext(
    val shards: List<ShardEntry>,
    val healthy: Set<Long>,
    val replicationFactor: Int,
    val placer: Placer,
)
