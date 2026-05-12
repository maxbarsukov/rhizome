package io.rhizome.orchestrator.deadlock

/**
 * Tarjan SCC scan over the merged wait-for graph. Any SCC of size >= 2 or a
 * single-node SCC with a self-edge contains a cycle. Output is one canonical
 * rotation per SCC, sorted by minimum tx id (unsigned) for determinism.
 */
object CycleDetector {
    fun findCycles(edges: Collection<Pair<Long, Long>>): List<List<Long>> {
        if (edges.isEmpty()) return emptyList()
        val adj = buildAdjacency(edges)
        val state = TarjanState(adj)
        for (node in adj.keys) {
            if (node !in state.index) state.strongConnect(node)
        }
        return state.cycles
            .map { scc -> canonicalRotation(scc) }
            .sortedWith { a, b -> java.lang.Long.compareUnsigned(a.first(), b.first()) }
    }

    private fun buildAdjacency(edges: Collection<Pair<Long, Long>>): Map<Long, List<Long>> {
        val out = mutableMapOf<Long, MutableList<Long>>()
        for ((from, to) in edges) {
            out.getOrPut(from) { mutableListOf() }.add(to)
            out.getOrPut(to) { mutableListOf() }
        }
        return out
    }

    /** Rotate so the SCC starts at min(unsigned) - deterministic log lines. */
    private fun canonicalRotation(scc: List<Long>): List<Long> {
        if (scc.size <= 1) return scc
        val minIdx = scc.indices.minBy { scc[it].toULong() }
        return scc.drop(minIdx) + scc.take(minIdx)
    }
}

/** Singleton SCCs without self-loops are skipped - leaves in a wait-graph aren't deadlocked. */
private class TarjanState(private val adj: Map<Long, List<Long>>) {
    val index = mutableMapOf<Long, Int>()
    private val lowlink = mutableMapOf<Long, Int>()
    private val onStack = mutableSetOf<Long>()
    private val stack = ArrayDeque<Long>()
    private var counter = 0
    val cycles = mutableListOf<List<Long>>()

    fun strongConnect(v: Long) {
        index[v] = counter
        lowlink[v] = counter
        counter += 1
        stack.addLast(v)
        onStack.add(v)

        for (w in adj[v] ?: emptyList()) {
            if (w !in index) {
                strongConnect(w)
                lowlink[v] = minOf(lowlink.getValue(v), lowlink.getValue(w))
            } else if (w in onStack) {
                lowlink[v] = minOf(lowlink.getValue(v), index.getValue(w))
            }
        }

        if (lowlink.getValue(v) == index.getValue(v)) {
            val scc = mutableListOf<Long>()
            while (true) {
                val w = stack.removeLast()
                onStack.remove(w)
                scc.add(w)
                if (w == v) break
            }
            if (isCycle(scc)) cycles.add(scc)
        }
    }

    private fun isCycle(scc: List<Long>): Boolean {
        if (scc.size >= 2) return true
        val only = scc.single()
        return adj[only]?.contains(only) == true
    }
}
