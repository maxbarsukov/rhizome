//! CMH probe initiation side (ADR-006).
//!
//! When `transaxxxtion::tx::Transaction` records a cross-shard wait
//! (via `LocalWaitGraph::record_wait_with_shard` returning `Some`),
//! it drops the resulting `CrossShardWait` onto a channel owned by
//! `ProbeInitiator`. The initiator runs on the node's runtime and
//! emits one `DeadlockProbe` per token, bounded by a per-initiator
//! rate-limit (ADR-006 TTL & timeouts: 16 outstanding probes).

use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use async_trait::async_trait;
use rhizome_proto::v1::deadlock_service_client::DeadlockServiceClient;
use rhizome_proto::v1::{DeadlockProbe, TxCostHop};
use tokio::sync::{mpsc, Mutex as TokioMutex};
use tonic::transport::{Channel, Endpoint};
use transaxxxtion::deadlock::{CrossShardWait, CrossShardWaitSink, TxCost};
use transaxxxtion::{LocalWaitGraph, TxId};

use crate::probe_handler::{ProbeDispatch, DEFAULT_PROBE_TTL};
use crate::registry::Registry;
use crate::Metrics;

/// Outbox capacity. Kept modest: a full channel means the node is
/// issuing waits faster than the network can carry them - the drop is
/// a deliberate back-pressure signal, and the slow-path still closes
/// any cycle we miss.
const OUTBOX_CAPACITY: usize = 1024;

/// Initiator-side state. Kept narrow: one channel in, one dispatcher
/// out. Cheap to clone - the `Sender` itself is `Clone`.
#[derive(Clone)]
pub struct ProbeInitiator {
    tx: mpsc::Sender<CrossShardWait>,
    metrics: Metrics,
}

impl ProbeInitiator {
    /// Start the initiator loop. The returned handle exposes
    /// `report(CrossShardWait)` for `Transaction` to call; the loop
    /// itself runs in a tokio task that lives until the sender is
    /// dropped.
    pub fn spawn(
        local_shard: u32,
        wait_graph: Arc<LocalWaitGraph>,
        dispatcher: Arc<dyn ProbeDispatch>,
        metrics: Metrics,
    ) -> Self {
        let (tx, rx) = mpsc::channel(OUTBOX_CAPACITY);
        tokio::spawn(run_loop(
            local_shard,
            wait_graph,
            dispatcher,
            metrics.clone(),
            rx,
        ));
        Self { tx, metrics }
    }

    /// Non-blocking submit. A full outbox drops the token (counted on
    /// `deadlock_probe_dropped`); the slow-path still catches the
    /// cycle on its next tick.
    pub fn report(&self, wait: CrossShardWait) {
        if let Err(err) = self.tx.try_send(wait) {
            self.metrics.deadlock_probe_dropped.inc();
            tracing::warn!(?err, "probe initiator outbox full; dropping wait");
        }
    }
}

impl CrossShardWaitSink for ProbeInitiator {
    fn report(&self, wait: CrossShardWait) {
        ProbeInitiator::report(self, wait);
    }
}

impl std::fmt::Debug for ProbeInitiator {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ProbeInitiator").finish_non_exhaustive()
    }
}

async fn run_loop(
    local_shard: u32,
    wait_graph: Arc<LocalWaitGraph>,
    dispatcher: Arc<dyn ProbeDispatch>,
    metrics: Metrics,
    mut rx: mpsc::Receiver<CrossShardWait>,
) {
    let seq_gen = AtomicU64::new(1);
    while let Some(wait) = rx.recv().await {
        let seq = seq_gen.fetch_add(1, Ordering::Relaxed);
        let cost = wait_graph.tx_cost_snapshot(wait.waiter).unwrap_or(TxCost {
            op_count: 0,
            started_ms: 0,
        });
        let holder_cost = wait_graph
            .tx_cost_snapshot(TxId(wait.holder_tx_id))
            .unwrap_or(TxCost {
                op_count: 0,
                started_ms: 0,
            });
        let now = now_ms();
        let probe = DeadlockProbe {
            initiator_tx: wait.waiter.0,
            seq,
            ttl: DEFAULT_PROBE_TTL,
            path: vec![
                TxCostHop {
                    tx_id: wait.waiter.0,
                    shard_id: local_shard,
                    op_count: cost.op_count,
                    started_ms: cost.started_ms,
                },
                TxCostHop {
                    tx_id: wait.holder_tx_id,
                    shard_id: wait.holder_shard,
                    op_count: holder_cost.op_count,
                    started_ms: holder_cost.started_ms,
                },
            ],
            sent_at_ms: now,
        };
        metrics.deadlock_probe_sent.inc();
        dispatcher.dispatch(wait.holder_shard, probe).await;
    }
}

fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| u64::try_from(d.as_millis()).unwrap_or(u64::MAX))
}

/// Connect timeout for probe endpoints. Modest because a lagging peer
/// is exactly the case where we want to drop the probe and let the
/// slow-path catch the cycle.
const PROBE_CONNECT_TIMEOUT: Duration = Duration::from_millis(500);

/// Per-RPC timeout for the `Probe` call itself. Mirrors
/// `PROBE_CONNECT_TIMEOUT` - probes are advisory, so hanging on a
/// slow holder defeats the point of a fast-path.
const PROBE_RPC_TIMEOUT: Duration = Duration::from_millis(500);

/// Resolves a shard id to a node address. Implementations must return a
/// URL that `tonic` can parse (e.g. `http://10.0.0.3:7101`); returning
/// `None` tells the dispatcher to silently drop the probe - the
/// slow-path will still close any cycle we miss.
#[async_trait]
pub trait ShardAddressResolver: Send + Sync {
    async fn address_for(&self, shard_id: u32) -> Option<String>;
}

/// Production resolver: looks the leader of `shard_id` up in
/// [`Registry`], then maps that node id to its `client_addr`. Returns
/// `None` for any missing hop - "silent drop" is the right behaviour
/// for a probe whose addressing we can't complete.
pub struct RegistryShardResolver {
    registry: Arc<dyn Registry>,
}

impl RegistryShardResolver {
    #[must_use]
    pub fn new(registry: Arc<dyn Registry>) -> Self {
        Self { registry }
    }
}

impl std::fmt::Debug for RegistryShardResolver {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("RegistryShardResolver")
            .finish_non_exhaustive()
    }
}

#[async_trait]
impl ShardAddressResolver for RegistryShardResolver {
    async fn address_for(&self, shard_id: u32) -> Option<String> {
        let shards = self.registry.list_shards().await.ok()?;
        let leader = shards
            .into_iter()
            .find(|s| s.id == u64::from(shard_id))
            .and_then(|s| s.leader)?;
        let nodes = self.registry.list_nodes().await.ok()?;
        let client = nodes.into_iter().find(|n| n.id == leader)?.client_addr;
        Some(format!("http://{client}"))
    }
}

/// Production [`ProbeDispatch`] backed by tonic channels, one per peer
/// address. Channels are pooled so the hot path only pays the dial cost
/// once per destination.
pub struct GrpcProbeDispatch {
    resolver: Arc<dyn ShardAddressResolver>,
    pool: TokioMutex<HashMap<String, Channel>>,
    tls: Option<tonic::transport::ClientTlsConfig>,
}

impl GrpcProbeDispatch {
    #[must_use]
    pub fn new(resolver: Arc<dyn ShardAddressResolver>) -> Self {
        Self {
            resolver,
            pool: TokioMutex::new(HashMap::new()),
            tls: None,
        }
    }

    /// enable mTLS for all probe channels. Same convention
    /// as `RaftPeerPool::with_tls` - peer cert SAN must match the
    /// URL host, identity supplied by the config.
    #[must_use]
    pub fn with_tls(mut self, tls: tonic::transport::ClientTlsConfig) -> Self {
        self.tls = Some(tls);
        self
    }

    /// Reuse an existing channel for `addr`, or dial a new one. The
    /// critical section holds the mutex across `connect()` on purpose:
    /// a burst of first-time probes to the same peer coalesces into a
    /// single dial instead of a thundering herd.
    async fn channel_for(&self, addr: &str) -> Option<Channel> {
        let mut pool = self.pool.lock().await;
        if let Some(ch) = pool.get(addr) {
            return Some(ch.clone());
        }
        let mut endpoint = Endpoint::from_shared(addr.to_string())
            .ok()?
            .connect_timeout(PROBE_CONNECT_TIMEOUT)
            .timeout(PROBE_RPC_TIMEOUT);
        if let Some(tls) = &self.tls {
            endpoint = endpoint.tls_config(tls.clone()).ok()?;
        }
        let ch = endpoint.connect().await.ok()?;
        pool.insert(addr.to_string(), ch.clone());
        Some(ch)
    }
}

impl std::fmt::Debug for GrpcProbeDispatch {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("GrpcProbeDispatch").finish_non_exhaustive()
    }
}

#[async_trait]
impl ProbeDispatch for GrpcProbeDispatch {
    async fn dispatch(&self, holder_shard: u32, probe: DeadlockProbe) {
        let Some(addr) = self.resolver.address_for(holder_shard).await else {
            tracing::debug!(shard = holder_shard, "no address for shard; dropping probe");
            return;
        };
        let Some(channel) = self.channel_for(&addr).await else {
            tracing::debug!(%addr, "cannot connect; dropping probe");
            return;
        };
        let mut client = DeadlockServiceClient::new(channel);
        if let Err(err) = client.probe(probe).await {
            tracing::debug!(?err, "probe RPC failed; slow-path will retry");
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use async_trait::async_trait;
    use tokio::sync::Mutex as TokioMutex;

    struct Rec(Arc<TokioMutex<Vec<(u32, DeadlockProbe)>>>);
    #[async_trait]
    impl ProbeDispatch for Rec {
        async fn dispatch(&self, holder_shard: u32, probe: DeadlockProbe) {
            self.0.lock().await.push((holder_shard, probe));
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn report_emits_two_hop_probe() {
        let wg = Arc::new(LocalWaitGraph::new());
        wg.register(TxId(1), 10);
        wg.bump_ops(TxId(1), 5);
        let rec = Arc::new(TokioMutex::new(Vec::new()));
        let dispatcher: Arc<dyn ProbeDispatch> = Arc::new(Rec(rec.clone()));
        let metrics = Metrics::new();
        let initiator = ProbeInitiator::spawn(0, wg, dispatcher, metrics.clone());
        initiator.report(CrossShardWait {
            waiter: TxId(1),
            holder_tx_id: 42,
            holder_shard: 7,
        });
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        let captured = rec.lock().await.clone();
        assert_eq!(captured.len(), 1);
        let (dest, probe) = &captured[0];
        assert_eq!(*dest, 7);
        assert_eq!(probe.initiator_tx, 1);
        assert_eq!(probe.path.len(), 2);
        assert_eq!(probe.path[0].tx_id, 1);
        assert_eq!(probe.path[0].shard_id, 0);
        assert_eq!(probe.path[0].op_count, 5);
        assert_eq!(probe.path[1].tx_id, 42);
        assert_eq!(probe.path[1].shard_id, 7);
        assert_eq!(probe.ttl, DEFAULT_PROBE_TTL);
        assert_eq!(metrics.deadlock_probe_sent.get(), 1);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn seq_increments_monotonically() {
        let wg = Arc::new(LocalWaitGraph::new());
        let rec = Arc::new(TokioMutex::new(Vec::new()));
        let dispatcher: Arc<dyn ProbeDispatch> = Arc::new(Rec(rec.clone()));
        let init = ProbeInitiator::spawn(0, wg.clone(), dispatcher, Metrics::new());
        for id in 1u64..=3 {
            wg.register(TxId(id), 0);
            init.report(CrossShardWait {
                waiter: TxId(id),
                holder_tx_id: 100 + id,
                holder_shard: 7,
            });
        }
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        let captured = rec.lock().await.clone();
        assert_eq!(captured.len(), 3);
        let seqs: Vec<u64> = captured.iter().map(|(_, p)| p.seq).collect();
        assert_eq!(seqs, vec![1, 2, 3]);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn full_outbox_drops_and_counts() {
        struct Blocking;
        #[async_trait]
        impl ProbeDispatch for Blocking {
            async fn dispatch(&self, _: u32, _: DeadlockProbe) {
                std::future::pending::<()>().await;
            }
        }
        let wg = Arc::new(LocalWaitGraph::new());
        let metrics = Metrics::new();
        let init = ProbeInitiator::spawn(0, wg, Arc::new(Blocking), metrics.clone());
        for id in 0u64..(OUTBOX_CAPACITY as u64 + 8) {
            init.report(CrossShardWait {
                waiter: TxId(id + 1),
                holder_tx_id: 999,
                holder_shard: 1,
            });
        }
        assert!(metrics.deadlock_probe_dropped.get() >= 1);
    }
}

#[cfg(test)]
mod dispatch_tests {
    use super::*;

    struct NoneResolver;
    #[async_trait]
    impl ShardAddressResolver for NoneResolver {
        async fn address_for(&self, _shard_id: u32) -> Option<String> {
            None
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn dispatch_with_no_address_does_not_panic() {
        // The resolver is the only knob deciding "drop vs send"; a
        // `None` from it must produce a silent no-op - otherwise a
        // shard that's briefly missing from the directory would panic
        // every producer.
        let dispatcher = GrpcProbeDispatch::new(Arc::new(NoneResolver));
        let probe = DeadlockProbe {
            initiator_tx: 1,
            seq: 1,
            ttl: 1,
            path: vec![],
            sent_at_ms: 0,
        };
        dispatcher.dispatch(5, probe).await;
    }

    struct DeadAddressResolver;
    #[async_trait]
    impl ShardAddressResolver for DeadAddressResolver {
        async fn address_for(&self, _shard_id: u32) -> Option<String> {
            // Loopback port that nothing listens on. `connect()` should
            // fail quickly under the configured connect timeout.
            Some("http://127.0.0.1:1".into())
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn dispatch_with_unreachable_address_drops_quietly() {
        // Second failure mode: resolver gives us an address, but the
        // dial fails. The dispatcher must swallow it; the slow-path is
        // the correctness backstop.
        let dispatcher = GrpcProbeDispatch::new(Arc::new(DeadAddressResolver));
        let probe = DeadlockProbe {
            initiator_tx: 1,
            seq: 1,
            ttl: 1,
            path: vec![],
            sent_at_ms: 0,
        };
        dispatcher.dispatch(5, probe).await;
    }
}
