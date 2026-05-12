//! CMH (Chandy-Misra-Haas) probe-chasing state (ADR-006).
//!
//! Separate from `deadlock.rs` so the existing `LocalWaitGraph` module
//! stays focused on the per-shard wait-for graph. Nothing here holds
//! locks longer than a single operation; the dedup map is the only
//! state, and it is mutex-protected.

#![allow(clippy::module_name_repetitions)]

use std::collections::HashMap;
use std::sync::Mutex;

use crate::tx::TxId;

/// Default TTL for a dedup entry. 2000 ms = 20x expected probe RTT
/// (ADR-006 TTL & timeouts); wide enough that a straggling forward
/// cannot re-trigger cycle detection after the originator has moved on.
pub const DEFAULT_DEDUP_TTL_MS: u64 = 2_000;

/// Outcome of observing a `(initiator_tx, seq)` pair.
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub enum DedupOutcome {
    /// First time we have seen this pair - caller should process.
    Fresh,
    /// Pair is already live in the cache - caller must drop silently.
    Duplicate,
}

/// TTL cache for `(initiator_tx, seq)` pairs. Bounded by the fact that
/// entries self-expire; callers may call `len(now_ms)` to force a GC
/// sweep for memory hygiene on idle nodes.
pub struct ProbeDedup {
    entry_ttl_ms: u64,
    seen: Mutex<HashMap<(TxId, u64), u64>>, // (key) -> expire_at_ms
}

impl ProbeDedup {
    #[must_use]
    pub fn new(entry_ttl_ms: u64) -> Self {
        Self {
            entry_ttl_ms,
            seen: Mutex::new(HashMap::new()),
        }
    }

    #[must_use]
    pub fn with_default_ttl() -> Self {
        Self::new(DEFAULT_DEDUP_TTL_MS)
    }

    /// Returns `Fresh` if the pair has not been seen in the current
    /// TTL window (and records it), or `Duplicate` otherwise. Expired
    /// entries are swept on every call so no GC task is required for
    /// correctness - only for memory hygiene on idle nodes.
    pub fn observe(&self, initiator: TxId, seq: u64, now_ms: u64) -> DedupOutcome {
        let mut map = self.seen.lock().expect("dedup mutex poisoned");
        map.retain(|_, expire| *expire > now_ms);
        let key = (initiator, seq);
        if let std::collections::hash_map::Entry::Vacant(e) = map.entry(key) {
            e.insert(now_ms.saturating_add(self.entry_ttl_ms));
            DedupOutcome::Fresh
        } else {
            DedupOutcome::Duplicate
        }
    }

    /// Number of live entries (post-GC). Test and metric helper.
    #[must_use]
    pub fn len(&self, now_ms: u64) -> usize {
        let mut map = self.seen.lock().expect("dedup mutex poisoned");
        map.retain(|_, expire| *expire > now_ms);
        map.len()
    }
}

impl Default for ProbeDedup {
    fn default() -> Self {
        Self::with_default_ttl()
    }
}

/// Per-tx cost snapshot as carried by `TxCostHop` over the wire.
/// Kept separate from `deadlock::TxCost` so Rust <-> Kotlin fixtures
/// can round-trip through plain integers without dragging the
/// internal type's fields along.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct TxCostSnapshot {
    pub tx_id: TxId,
    pub op_count: u64,
    pub started_ms: u64,
}

/// Deterministic victim selector (ADR-004). `score = op_count *
/// age_ms`; ties are broken by unsigned-minimum `tx_id`. Txs that do
/// not have a cost entry in `costs` are skipped - zero-cost would make
/// them always-win, which is wrong. Returns `None` if no cycle member
/// has a cost.
#[must_use]
pub fn pick_victim(cycle: &[TxId], costs: &[TxCostSnapshot], now_ms: u64) -> Option<TxId> {
    let mut best: Option<(TxId, u128)> = None;
    for tx in cycle {
        let Some(cost) = costs.iter().find(|c| c.tx_id == *tx) else {
            continue;
        };
        let age = u128::from(now_ms.saturating_sub(cost.started_ms));
        let score = u128::from(cost.op_count).saturating_mul(age);
        match best {
            None => best = Some((*tx, score)),
            Some((best_tx, best_score)) => {
                if score < best_score || (score == best_score && tx.0 < best_tx.0) {
                    best = Some((*tx, score));
                }
            }
        }
    }
    best.map(|(tx, _)| tx)
}

#[cfg(test)]
mod dedup_tests {
    use super::*;

    fn tx(n: u64) -> TxId {
        TxId(n)
    }

    #[test]
    fn fresh_then_duplicate_within_ttl() {
        let d = ProbeDedup::new(1_000);
        assert_eq!(d.observe(tx(1), 7, 100), DedupOutcome::Fresh);
        assert_eq!(d.observe(tx(1), 7, 500), DedupOutcome::Duplicate);
    }

    #[test]
    fn different_seqs_are_independent() {
        let d = ProbeDedup::new(1_000);
        assert_eq!(d.observe(tx(1), 7, 100), DedupOutcome::Fresh);
        assert_eq!(d.observe(tx(1), 8, 100), DedupOutcome::Fresh);
    }

    #[test]
    fn different_initiators_are_independent() {
        let d = ProbeDedup::new(1_000);
        assert_eq!(d.observe(tx(1), 7, 100), DedupOutcome::Fresh);
        assert_eq!(d.observe(tx(2), 7, 100), DedupOutcome::Fresh);
    }

    #[test]
    fn entry_expires_and_can_be_observed_again() {
        let d = ProbeDedup::new(500);
        assert_eq!(d.observe(tx(1), 7, 0), DedupOutcome::Fresh);
        assert_eq!(d.observe(tx(1), 7, 600), DedupOutcome::Fresh);
    }

    #[test]
    fn len_reports_live_entries_only() {
        let d = ProbeDedup::new(500);
        d.observe(tx(1), 1, 0);
        d.observe(tx(1), 2, 0);
        assert_eq!(d.len(100), 2);
        assert_eq!(d.len(600), 0);
    }
}

#[cfg(test)]
mod victim_tests {
    use super::*;

    fn cost(id: u64, op_count: u64, started_ms: u64) -> TxCostSnapshot {
        TxCostSnapshot {
            tx_id: TxId(id),
            op_count,
            started_ms,
        }
    }

    #[test]
    fn picks_minimum_score() {
        let cycle = [TxId(1), TxId(2), TxId(3)];
        let costs = [cost(1, 5, 0), cost(2, 1, 0), cost(3, 10, 0)];
        assert_eq!(pick_victim(&cycle, &costs, 1_000), Some(TxId(2)));
    }

    #[test]
    fn tie_breaks_on_unsigned_min_tx_id() {
        let cycle = [TxId(3), TxId(2), TxId(1)];
        let costs = [cost(1, 1, 0), cost(2, 1, 0), cost(3, 1, 0)];
        assert_eq!(pick_victim(&cycle, &costs, 1_000), Some(TxId(1)));
    }

    #[test]
    fn skips_cost_less_members() {
        let cycle = [TxId(1), TxId(2)];
        let costs = [cost(2, 10, 0)];
        assert_eq!(pick_victim(&cycle, &costs, 1_000), Some(TxId(2)));
    }

    #[test]
    fn returns_none_when_no_member_has_cost() {
        let cycle = [TxId(1), TxId(2)];
        let costs: [TxCostSnapshot; 0] = [];
        assert_eq!(pick_victim(&cycle, &costs, 1_000), None);
    }

    #[test]
    fn handles_future_started_ms_as_zero_age() {
        let cycle = [TxId(1), TxId(2)];
        let costs = [cost(1, 10, 2_000), cost(2, 20, 500)];
        assert_eq!(pick_victim(&cycle, &costs, 1_000), Some(TxId(1)));
    }
}
