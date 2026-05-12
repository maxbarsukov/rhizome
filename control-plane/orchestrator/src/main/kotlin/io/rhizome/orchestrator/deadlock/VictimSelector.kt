package io.rhizome.orchestrator.deadlock

/**
 * Min-work victim heuristic. For each tx in a cycle, cost =
 * `opCount * age_ms`, where `age_ms = max(nowMs - startedMs, 0)`.
 * Aborting the tx with the minimum cost wastes the least work and is
 * the usual policy for centralised detectors (Percolator tiebreaker,
 * Spanner's "victim selection" 3.4, YugabyteDB ASOF 2020).
 *
 * Ties:
 *   1. lowest cost wins;
 *   2. on exact cost tie, lower tx id wins (unsigned compare) - purely
 *      for determinism. Any prior-investment heuristic is already
 *      folded into `opCount * age`, so breaking the tie on something
 *      richer just adds noise.
 *
 * A tx that appears in the cycle but has no cost entry (cost map
 * missing, e.g. the reporter was in the middle of swapping snapshots)
 * is not considered a selection candidate - its cost would default to
 * zero and it would always be picked, which is wrong. If *no* cycle
 * member has a cost, [pickVictim] returns `null` so the caller can
 * skip this cycle this tick and retry on the next one.
 */
object VictimSelector {
    fun pickVictim(
        cycle: List<Long>,
        costs: Map<Long, TxCost>,
        nowMs: Long,
    ): Long? {
        var bestTx: Long? = null
        var bestCost: Long = Long.MAX_VALUE
        for (tx in cycle) {
            val cost = costs[tx] ?: continue
            val age = (nowMs - cost.startedMs).coerceAtLeast(0)
            val work = cost.opCount * age
            if (work < bestCost) {
                bestTx = tx
                bestCost = work
            } else if (work == bestCost &&
                bestTx != null &&
                java.lang.Long.compareUnsigned(tx, bestTx) < 0
            ) {
                bestTx = tx
            }
        }
        return bestTx
    }
}
