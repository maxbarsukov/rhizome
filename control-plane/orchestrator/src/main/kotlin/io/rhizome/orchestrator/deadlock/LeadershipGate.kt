package io.rhizome.orchestrator.deadlock

import io.rhizome.orchestrator.metastore.LeaderElector

/**
 * Narrow, non-suspend check used by [DeadlockEngine.tick] to decide
 * whether this orchestrator replica is the acting leader. Decoupled
 * from [LeaderElector] so tests can pass a constant `true`/`false`
 * without spinning up the full lease machinery.
 */
fun interface LeadershipGate {
    fun isLeader(): Boolean

    companion object {
        /** For single-replica deployments and tests that don't exercise failover. */
        val AlwaysLeader: LeadershipGate = LeadershipGate { true }

        /** Convenience for tests that want to prove leader-gated code stays put. */
        val NeverLeader: LeadershipGate = LeadershipGate { false }
    }
}

/** Adapter: read the elector's current local lease as a gate. */
fun LeaderElector.asGate(): LeadershipGate = LeadershipGate { isLeader() }
