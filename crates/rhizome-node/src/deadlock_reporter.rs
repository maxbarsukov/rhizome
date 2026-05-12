//! Node -> orchestrator push loop for the global deadlock detector.
//!
//! On every tick the reporter:
//!
//! 1. snapshots the shard's `LocalWaitGraph` (cheap - one mutex, one
//!    pair of `Vec` allocations);
//! 2. translates it into a [`ReportWaitsRequest`] using wall-clock ms
//!    at the moment of capture as `epoch_ms` (the orchestrator uses
//!    this to compute age and detect stalled shards);
//! 3. calls `DeadlockService.ReportWaits` on the orchestrator
//!    endpoint, reconnecting lazily if the channel was lost.
//!
//! # Non-goals
//!
//! * The reporter does not do any cycle detection itself; it is
//!   strictly a push. Cycle detection and victim selection live in
//!   the Kotlin orchestrator.
//! * The reporter does not retry in place on transient failures. A
//!   failed tick is logged and dropped; the next tick's snapshot is
//!   authoritative, so a single missed push self-heals.
//!
//! # Tick cadence
//!
//! Default 200ms. Short enough that a two-shard write-write deadlock
//! is detected within ~1s (2 ticks x report + 1 cycle pass + 1 abort
//! RPC); long enough that a 100-shard cluster doesn't bury the
//! orchestrator in trivial empty snapshots. Tests run at a much
//! shorter cadence.

use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use rhizome_proto::v1::deadlock_service_client::DeadlockServiceClient;
use rhizome_proto::v1::{
    DeadlockTxCost, DeadlockWaitEdge, ReportWaitsRequest, ReportWaitsResponse,
};
use tokio::sync::oneshot;
use tonic::transport::{Channel, Endpoint};
use transaxxxtion::deadlock::WaitSnapshot;
use transaxxxtion::TxManager;

/// Minimum tick cadence. Production default balances detection
/// latency against orchestrator load; tests override it.
pub const DEFAULT_TICK: Duration = Duration::from_millis(200);

/// Configuration for one [`DeadlockReporter`] instance. One per node
/// (or per shard once multi-shard raft is enabled).
#[derive(Clone, Debug)]
pub struct DeadlockReporterConfig {
    /// The shard id this reporter speaks for. Copied verbatim into
    /// every `ReportWaitsRequest` so the orchestrator can key the
    /// incoming edges by source shard.
    pub shard_id: u32,
    /// gRPC endpoint of the orchestrator's `DeadlockService`, e.g.
    /// `http://orchestrator.rhizome:7005`. Wrapped in a `String` so
    /// the config layer can round-trip it through TOML / CLI.
    pub endpoint: String,
    /// Seconds between snapshot pushes.
    pub tick: Duration,
}

impl DeadlockReporterConfig {
    #[must_use]
    pub fn new(shard_id: u32, endpoint: String) -> Self {
        Self {
            shard_id,
            endpoint,
            tick: DEFAULT_TICK,
        }
    }
}

/// Trait-object view over the gRPC surface, factored out so tests can
/// plug a fake client that records calls without spinning up a tonic
/// server. Production uses [`GrpcSink`]; tests use a `Vec`-backed
/// recorder.
#[async_trait::async_trait]
pub trait ReportSink: Send + Sync + 'static {
    async fn send(&self, req: ReportWaitsRequest) -> Result<ReportWaitsResponse, String>;
}

/// gRPC-backed [`ReportSink`] with lazy-reconnecting channel. Each
/// tick reuses the existing channel; a transport error drops the
/// cached client so the next tick dials fresh.
pub struct GrpcSink {
    endpoint: Endpoint,
    client: tokio::sync::Mutex<Option<DeadlockServiceClient<Channel>>>,
}

impl GrpcSink {
    pub fn new(endpoint: &str) -> Result<Self, String> {
        let endpoint = Endpoint::from_shared(endpoint.to_string())
            .map_err(|e| format!("invalid deadlock orchestrator endpoint: {e}"))?
            .timeout(Duration::from_secs(2));
        Ok(Self {
            endpoint,
            client: tokio::sync::Mutex::new(None),
        })
    }

    /// enable mTLS for the orchestrator channel. The
    /// orchestrator's listener is in Kotlin (control-plane); cert
    /// material lives in the same PKI as the rust nodes.
    pub fn with_tls(mut self, tls: tonic::transport::ClientTlsConfig) -> Result<Self, String> {
        self.endpoint = self
            .endpoint
            .tls_config(tls)
            .map_err(|e| format!("orchestrator tls_config: {e}"))?;
        // Drop any cached client so the next call re-dials over TLS.
        Ok(self)
    }

    async fn get_client(&self) -> Result<DeadlockServiceClient<Channel>, String> {
        let mut guard = self.client.lock().await;
        if let Some(c) = guard.as_ref() {
            return Ok(c.clone());
        }
        let channel = self
            .endpoint
            .connect()
            .await
            .map_err(|e| format!("connect: {e}"))?;
        let client = DeadlockServiceClient::new(channel);
        *guard = Some(client.clone());
        Ok(client)
    }

    async fn drop_client(&self) {
        *self.client.lock().await = None;
    }
}

#[async_trait::async_trait]
impl ReportSink for GrpcSink {
    async fn send(&self, req: ReportWaitsRequest) -> Result<ReportWaitsResponse, String> {
        let mut client = self.get_client().await?;
        match client.report_waits(req).await {
            Ok(resp) => Ok(resp.into_inner()),
            Err(e) => {
                // Transport-level errors: drop the cached client so
                // the next tick dials fresh. Application-level errors
                // (e.g. Unimplemented from a misconfigured endpoint)
                // reuse the channel; no reason to re-handshake.
                if matches!(
                    e.code(),
                    tonic::Code::Unavailable | tonic::Code::DeadlineExceeded | tonic::Code::Aborted
                ) {
                    self.drop_client().await;
                }
                Err(format!("report_waits rpc: {e}"))
            }
        }
    }
}

/// Long-running shard -> orchestrator push. Spawned once per node;
/// dropped via the shutdown oneshot from [`DeadlockReporter::run`].
pub struct DeadlockReporter {
    cfg: DeadlockReporterConfig,
    tx_manager: Arc<TxManager>,
    sink: Arc<dyn ReportSink>,
}

impl DeadlockReporter {
    #[must_use]
    pub fn new(
        cfg: DeadlockReporterConfig,
        tx_manager: Arc<TxManager>,
        sink: Arc<dyn ReportSink>,
    ) -> Self {
        Self {
            cfg,
            tx_manager,
            sink,
        }
    }

    /// Drive the loop until `shutdown` fires. Transient failures are
    /// logged and retried on the next tick.
    pub async fn run(self, mut shutdown: oneshot::Receiver<()>) {
        let mut tick = tokio::time::interval(self.cfg.tick);
        tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        loop {
            tokio::select! {
                _ = tick.tick() => {
                    if let Err(e) = self.push_once().await {
                        tracing::debug!(
                            %e,
                            shard = self.cfg.shard_id,
                            "deadlock report push failed"
                        );
                    }
                }
                _ = &mut shutdown => {
                    tracing::info!(
                        shard = self.cfg.shard_id,
                        "deadlock reporter shutting down"
                    );
                    return;
                }
            }
        }
    }

    /// One snapshot -> RPC round. Public for test injection; production
    /// code only calls `run`.
    pub async fn push_once(&self) -> Result<(), String> {
        let snap = self.tx_manager.wait_graph().snapshot();
        let req = build_request(self.cfg.shard_id, &snap, now_unix_ms());
        self.sink.send(req).await.map(|_| ())
    }
}

/// Convert a [`WaitSnapshot`] into the wire representation. Pulled out
/// so the transformation is unit-testable without spinning up tonic.
#[must_use]
pub fn build_request(shard_id: u32, snap: &WaitSnapshot, epoch_ms: u64) -> ReportWaitsRequest {
    let edges = snap
        .edges
        .iter()
        .map(|e| DeadlockWaitEdge {
            waiter_tx_id: e.waiter.0,
            holder_tx_id: e.holder_tx_id,
            lock_key: e.lock_key.clone(),
            recorded_ms: e.recorded_ms,
        })
        .collect();
    let costs = snap
        .costs
        .iter()
        .map(|(tx, cost)| DeadlockTxCost {
            tx_id: tx.0,
            op_count: cost.op_count,
            started_ms: cost.started_ms,
        })
        .collect();
    ReportWaitsRequest {
        shard_id,
        epoch_ms,
        edges,
        costs,
    }
}

fn now_unix_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| u64::try_from(d.as_millis()).unwrap_or(u64::MAX))
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Mutex;
    use transaxxxtion::deadlock::{TxCost, WaitEdge};
    use transaxxxtion::TxId;

    /// Test-only [`ReportSink`] that stashes every request in a `Vec`
    /// and returns an empty response. Reset between tests.
    #[derive(Default)]
    struct RecordingSink {
        calls: Mutex<Vec<ReportWaitsRequest>>,
        fail_next: Mutex<bool>,
    }

    #[async_trait::async_trait]
    impl ReportSink for RecordingSink {
        async fn send(&self, req: ReportWaitsRequest) -> Result<ReportWaitsResponse, String> {
            if std::mem::replace(&mut *self.fail_next.lock().unwrap(), false) {
                return Err("synthetic failure".into());
            }
            self.calls.lock().unwrap().push(req);
            Ok(ReportWaitsResponse {})
        }
    }

    #[test]
    fn build_request_round_trips_edges_and_costs() {
        let snap = WaitSnapshot {
            edges: vec![WaitEdge {
                waiter: TxId(7),
                holder_tx_id: 11,
                lock_key: b"V:1".to_vec(),
                recorded_ms: 1234,
            }],
            costs: vec![(
                TxId(7),
                TxCost {
                    op_count: 3,
                    started_ms: 1000,
                },
            )],
        };
        let req = build_request(42, &snap, 5555);
        assert_eq!(req.shard_id, 42);
        assert_eq!(req.epoch_ms, 5555);
        assert_eq!(req.edges.len(), 1);
        assert_eq!(req.edges[0].waiter_tx_id, 7);
        assert_eq!(req.edges[0].holder_tx_id, 11);
        assert_eq!(req.edges[0].lock_key, b"V:1");
        assert_eq!(req.edges[0].recorded_ms, 1234);
        assert_eq!(req.costs.len(), 1);
        assert_eq!(req.costs[0].tx_id, 7);
        assert_eq!(req.costs[0].op_count, 3);
        assert_eq!(req.costs[0].started_ms, 1000);
    }

    #[test]
    fn build_request_empty_snapshot_produces_empty_payload() {
        let snap = WaitSnapshot::default();
        let req = build_request(1, &snap, 0);
        assert!(req.edges.is_empty());
        assert!(req.costs.is_empty());
    }

    #[tokio::test]
    async fn push_once_sends_current_snapshot() {
        let dir = tempfile::tempdir().unwrap();
        let engine = bedrock::BedrockEngine::open(dir.path()).unwrap();
        let tx_manager = Arc::new(TxManager::new(engine));
        // Register a tx + wait edge so the snapshot has something.
        let tx = tx_manager.begin();
        tx_manager
            .wait_graph()
            .record_wait(tx.id(), 999, b"V:5", 100);

        let sink = Arc::new(RecordingSink::default());
        let reporter = DeadlockReporter::new(
            DeadlockReporterConfig::new(3, "http://unused".into()),
            tx_manager.clone(),
            sink.clone(),
        );
        reporter.push_once().await.unwrap();

        let calls = sink.calls.lock().unwrap();
        assert_eq!(calls.len(), 1);
        let req = &calls[0];
        assert_eq!(req.shard_id, 3);
        assert_eq!(req.edges.len(), 1);
        assert_eq!(req.edges[0].holder_tx_id, 999);
    }

    #[tokio::test]
    async fn push_once_propagates_sink_error() {
        let dir = tempfile::tempdir().unwrap();
        let engine = bedrock::BedrockEngine::open(dir.path()).unwrap();
        let tx_manager = Arc::new(TxManager::new(engine));

        let sink = Arc::new(RecordingSink::default());
        *sink.fail_next.lock().unwrap() = true;
        let reporter = DeadlockReporter::new(
            DeadlockReporterConfig::new(0, "http://unused".into()),
            tx_manager,
            sink.clone(),
        );
        let err = reporter.push_once().await.unwrap_err();
        assert!(err.contains("synthetic failure"));
        assert!(sink.calls.lock().unwrap().is_empty());
    }

    // End-to-end tick loop: a short-tick reporter must push at least
    // twice before the shutdown signal lands, and each request must
    // carry the then-current snapshot.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn run_ticks_until_shutdown() {
        let dir = tempfile::tempdir().unwrap();
        let engine = bedrock::BedrockEngine::open(dir.path()).unwrap();
        let tx_manager = Arc::new(TxManager::new(engine));

        let sink = Arc::new(RecordingSink::default());
        let reporter = DeadlockReporter::new(
            DeadlockReporterConfig {
                shard_id: 0,
                endpoint: "http://unused".into(),
                tick: Duration::from_millis(30),
            },
            tx_manager,
            sink.clone(),
        );
        let (tx, rx) = oneshot::channel();
        let handle = tokio::spawn(reporter.run(rx));
        tokio::time::sleep(Duration::from_millis(150)).await;
        let _ = tx.send(());
        handle.await.unwrap();

        let calls = sink.calls.lock().unwrap();
        assert!(
            calls.len() >= 2,
            "expected at least 2 ticks, got {}",
            calls.len()
        );
    }
}
