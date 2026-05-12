//! CMH probe receive-side (ADR-006).
//!
//! Responsibilities:
//! 1. Dedup by `(initiator_tx, seq)` - drop replays.
//! 2. If the receiver tx is the initiator AND the path has >= 2 hops -
//!    cycle detected; run the shared `pick_victim` on the hop list and
//!    poison locally via the shared `LocalWaitGraph`.
//! 3. Otherwise, for each out-edge of the receiver in the local wait
//!    graph: if the holder is local, recurse; if cross-shard, dispatch
//!    a fresh `DeadlockProbe` with an appended hop.
//!
//! The handler does not own IO - a `ProbeDispatch` trait abstracts the
//! outbound gRPC so unit tests can record forwarded probes without a
//! real network.

use std::sync::Arc;

use async_trait::async_trait;
use rhizome_proto::v1::{DeadlockProbe, ProbeAck, TxCostHop};
use transaxxxtion::deadlock::TxCost;
use transaxxxtion::{pick_victim, DedupOutcome, LocalWaitGraph, ProbeDedup, TxCostSnapshot, TxId};

use crate::Metrics;

/// Outbound dispatch for cross-shard probes. Real impl in
/// `probe_initiator.rs` uses a tonic client pool; tests supply a
/// recording `Vec<DeadlockProbe>`.
#[async_trait]
pub trait ProbeDispatch: Send + Sync {
    /// Deliver `probe` to `holder_shard`. A transport failure is
    /// logged and swallowed - the slow-path (Tarjan in Kotlin) will
    /// still catch the cycle.
    async fn dispatch(&self, holder_shard: u32, probe: DeadlockProbe);
}

/// Registry giving the handler the `shard_id` for a given `tx_id`. For
/// cross-shard holders we never have the mapping locally - the
/// dispatcher must inspect the probe's own `path` hop to decide where
/// to send. Plan A impls return `Some(local_shard)` iff the tx is
/// registered in the local wait graph; Plan B plugs a real shard
/// directory.
#[async_trait]
pub trait ShardLocator: Send + Sync {
    async fn shard_for(&self, tx_id: u64) -> Option<u32>;
}

/// Upper bound on forward fan-out per handler invocation. Prevents a
/// pathological star-topology graph from blowing up the probe rate.
pub const MAX_FANOUT_PER_PROBE: usize = 16;

/// Wait-graph-backed [`ShardLocator`]: a tx is "local" iff the
/// shard's [`LocalWaitGraph`] knows about it; otherwise it's assumed
/// to live on a different shard and the handler emits a cross-shard
/// probe. A future extension swaps this for a real shard directory
/// (see ADR-007).
pub struct WaitGraphShardLocator {
    local_shard: u32,
    wait_graph: Arc<LocalWaitGraph>,
}

impl WaitGraphShardLocator {
    #[must_use]
    pub fn new(local_shard: u32, wait_graph: Arc<LocalWaitGraph>) -> Self {
        Self {
            local_shard,
            wait_graph,
        }
    }
}

impl std::fmt::Debug for WaitGraphShardLocator {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("WaitGraphShardLocator")
            .field("local_shard", &self.local_shard)
            .finish_non_exhaustive()
    }
}

#[async_trait]
impl ShardLocator for WaitGraphShardLocator {
    async fn shard_for(&self, tx_id: u64) -> Option<u32> {
        if self.wait_graph.tx_cost_snapshot(TxId(tx_id)).is_some() {
            Some(self.local_shard)
        } else {
            None
        }
    }
}

/// Maximum probe path length; matches `DeadlockProbe.ttl` default in
/// ADR-006.
pub const DEFAULT_PROBE_TTL: u32 = 64;

/// Handler state, one per node. Cheap to clone (all fields are `Arc`
/// or trivially-copy).
#[derive(Clone)]
pub struct ProbeHandler {
    pub local_shard: u32,
    pub wait_graph: Arc<LocalWaitGraph>,
    pub dedup: Arc<ProbeDedup>,
    pub dispatcher: Arc<dyn ProbeDispatch>,
    pub shard_locator: Arc<dyn ShardLocator>,
    pub metrics: Metrics,
}

impl std::fmt::Debug for ProbeHandler {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ProbeHandler")
            .field("local_shard", &self.local_shard)
            .finish_non_exhaustive()
    }
}

impl ProbeHandler {
    /// Process an incoming probe according to ADR-006 Forwarding rules.
    /// Returns a `ProbeAck`; failures during forwarding do not turn this
    /// into an error - the slow-path still covers any missed cycle.
    pub async fn on_probe(&self, probe: DeadlockProbe, now_ms: u64) -> ProbeAck {
        let initiator = TxId(probe.initiator_tx);
        if matches!(
            self.dedup.observe(initiator, probe.seq, now_ms),
            DedupOutcome::Duplicate
        ) {
            return ack(false, "duplicate");
        }
        if probe.path.is_empty() || probe.ttl == 0 {
            return ack(false, "empty-path-or-ttl-exhausted");
        }
        let last = *probe.path.last().expect("non-empty checked above");
        let receiver_tx = TxId(last.tx_id);

        if receiver_tx == initiator && probe.path.len() >= 2 {
            self.on_cycle_detected(&probe.path, now_ms);
            return ack(true, "cycle-detected");
        }

        let holder_list: Vec<u64> = {
            let snap = self.wait_graph.snapshot();
            snap.edges
                .iter()
                .filter(|e| e.waiter == receiver_tx)
                .map(|e| e.holder_tx_id)
                .collect()
        };

        for holder_tx in holder_list.into_iter().take(MAX_FANOUT_PER_PROBE) {
            let next_shard = self
                .shard_locator
                .shard_for(holder_tx)
                .await
                .unwrap_or(u32::MAX);
            let cost = self
                .wait_graph
                .tx_cost_snapshot(TxId(holder_tx))
                .unwrap_or(TxCost {
                    op_count: 0,
                    started_ms: 0,
                });
            let mut next_path = probe.path.clone();
            next_path.push(TxCostHop {
                tx_id: holder_tx,
                shard_id: next_shard,
                op_count: cost.op_count,
                started_ms: cost.started_ms,
            });
            let next_probe = DeadlockProbe {
                initiator_tx: probe.initiator_tx,
                seq: probe.seq,
                ttl: probe.ttl.saturating_sub(1),
                path: next_path,
                sent_at_ms: probe.sent_at_ms,
            };
            if next_shard == self.local_shard {
                let this = self.clone();
                Box::pin(this.on_probe(next_probe, now_ms)).await;
            } else {
                self.dispatcher.dispatch(next_shard, next_probe).await;
            }
        }
        ack(true, "forwarded")
    }

    fn on_cycle_detected(&self, path: &[TxCostHop], now_ms: u64) {
        self.metrics.deadlock_probe_cycle_detected.inc();
        let cycle: Vec<TxId> = path.iter().map(|h| TxId(h.tx_id)).collect();
        let costs: Vec<TxCostSnapshot> = path
            .iter()
            .map(|h| TxCostSnapshot {
                tx_id: TxId(h.tx_id),
                op_count: h.op_count,
                started_ms: h.started_ms,
            })
            .collect();
        let Some(victim) = pick_victim(&cycle, &costs, now_ms) else {
            return;
        };
        // Fast-path only poisons locally; cross-shard abort happens lazily
        // via 2PC (see ADR-006, cycle handling on the initiator).
        if self.wait_graph.tx_cost_snapshot(victim).is_some() {
            self.wait_graph.poison(victim);
        }
    }
}

fn ack(accepted: bool, reason: &str) -> ProbeAck {
    ProbeAck {
        accepted,
        reason: reason.to_string(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::HashMap;
    use tokio::sync::Mutex as TokioMutex;

    struct RecordingDispatch(TokioMutex<Vec<(u32, DeadlockProbe)>>);
    #[async_trait]
    impl ProbeDispatch for RecordingDispatch {
        async fn dispatch(&self, holder_shard: u32, probe: DeadlockProbe) {
            self.0.lock().await.push((holder_shard, probe));
        }
    }

    struct MapLocator(HashMap<u64, u32>);
    #[async_trait]
    impl ShardLocator for MapLocator {
        async fn shard_for(&self, tx_id: u64) -> Option<u32> {
            self.0.get(&tx_id).copied()
        }
    }

    fn make_handler(
        local_shard: u32,
        wait_graph: Arc<LocalWaitGraph>,
        shard_map: HashMap<u64, u32>,
    ) -> (ProbeHandler, Arc<RecordingDispatch>, Metrics) {
        let dispatcher = Arc::new(RecordingDispatch(TokioMutex::new(Vec::new())));
        let metrics = Metrics::new();
        let handler = ProbeHandler {
            local_shard,
            wait_graph,
            dedup: Arc::new(ProbeDedup::new(1_000)),
            dispatcher: dispatcher.clone(),
            shard_locator: Arc::new(MapLocator(shard_map)),
            metrics: metrics.clone(),
        };
        (handler, dispatcher, metrics)
    }

    fn hop(tx_id: u64, shard_id: u32, op_count: u64, started_ms: u64) -> TxCostHop {
        TxCostHop {
            tx_id,
            shard_id,
            op_count,
            started_ms,
        }
    }

    #[tokio::test]
    async fn duplicate_probe_is_dropped() {
        let wg = Arc::new(LocalWaitGraph::new());
        let (handler, _, _) = make_handler(0, wg, HashMap::new());
        let probe = DeadlockProbe {
            initiator_tx: 1,
            seq: 1,
            ttl: 8,
            path: vec![hop(1, 0, 0, 0)],
            sent_at_ms: 0,
        };
        assert!(handler.on_probe(probe.clone(), 100).await.accepted);
        let ack = handler.on_probe(probe, 200).await;
        assert!(!ack.accepted);
        assert_eq!(ack.reason, "duplicate");
    }

    #[tokio::test]
    async fn cycle_on_initiator_poisons_when_victim_is_local() {
        let wg = Arc::new(LocalWaitGraph::new());
        wg.register(TxId(2), 10);
        wg.bump_ops(TxId(2), 1);
        let (handler, _, metrics) = make_handler(0, wg.clone(), HashMap::new());

        let probe = DeadlockProbe {
            initiator_tx: 1,
            seq: 1,
            ttl: 8,
            path: vec![hop(1, 0, 5, 0), hop(2, 0, 1, 10), hop(1, 0, 5, 0)],
            sent_at_ms: 0,
        };
        let ack = handler.on_probe(probe, 100).await;
        assert!(ack.accepted);
        assert_eq!(ack.reason, "cycle-detected");
        assert!(wg.is_poisoned(TxId(2)));
        assert_eq!(metrics.deadlock_probe_cycle_detected_count(), 1);
    }

    #[tokio::test]
    async fn forwards_cross_shard_on_out_edge() {
        let wg = Arc::new(LocalWaitGraph::new());
        wg.register(TxId(2), 10);
        wg.record_wait(TxId(2), 7, b"k", 100);
        let mut shard_map = HashMap::new();
        shard_map.insert(7u64, 9u32);
        let (handler, recorder, _) = make_handler(0, wg, shard_map);

        let probe = DeadlockProbe {
            initiator_tx: 1,
            seq: 1,
            ttl: 8,
            path: vec![hop(1, 4, 3, 0), hop(2, 0, 1, 10)],
            sent_at_ms: 0,
        };
        assert!(handler.on_probe(probe, 100).await.accepted);
        let captured = recorder.0.lock().await.clone();
        assert_eq!(captured.len(), 1);
        let (dest_shard, out_probe) = &captured[0];
        assert_eq!(*dest_shard, 9);
        assert_eq!(out_probe.path.len(), 3);
        assert_eq!(out_probe.path[2].tx_id, 7);
        assert_eq!(out_probe.path[2].shard_id, 9);
        assert_eq!(out_probe.ttl, 7);
    }

    #[tokio::test]
    async fn ttl_zero_drops() {
        let wg = Arc::new(LocalWaitGraph::new());
        let (handler, _, _) = make_handler(0, wg, HashMap::new());
        let probe = DeadlockProbe {
            initiator_tx: 1,
            seq: 1,
            ttl: 0,
            path: vec![hop(1, 0, 0, 0)],
            sent_at_ms: 0,
        };
        let ack = handler.on_probe(probe, 100).await;
        assert!(!ack.accepted);
        assert_eq!(ack.reason, "empty-path-or-ttl-exhausted");
    }

    #[tokio::test]
    async fn empty_path_drops() {
        let wg = Arc::new(LocalWaitGraph::new());
        let (handler, _, _) = make_handler(0, wg, HashMap::new());
        let probe = DeadlockProbe {
            initiator_tx: 1,
            seq: 1,
            ttl: 8,
            path: vec![],
            sent_at_ms: 0,
        };
        let ack = handler.on_probe(probe, 100).await;
        assert!(!ack.accepted);
    }
}
