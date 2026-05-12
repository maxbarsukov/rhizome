//! `rhizome.v1.DeadlockService` - node-side handler.
//!
//! The service is bidirectional by definition (shards push
//! `ReportWaits` to the orchestrator; the orchestrator pushes `Abort`
//! back), but **each side implements only its own half**. Nodes
//! implement `Abort`; `ReportWaits` returns `Unimplemented` so the
//! schema is exercised end-to-end in tests but misrouted callers get a
//! clear signal rather than a silent drop. The Kotlin orchestrator
//! implements the mirror image in `control-plane/orchestrator`
//!.
//!
//! # Abort semantics
//!
//! On receipt of `Abort(tx_id, shard_id)`:
//!
//! 1. Validate that `shard_id` matches this node's local shard - a
//!    misrouted abort would silently poison the wrong tx.
//! 2. Mark the tx as poisoned in the shared `LocalWaitGraph`. The
//!    poison bit persists until the tx's next touch triggers a
//!    `VictimOfDeadlock` on the client side, which in turn drives the
//!    normal `TxManager::abort` path (which calls `clear_tx` and wipes
//!    the bit). Idempotent: `poison` is a `HashSet::insert`.
//! 3. Drop every `CF_LOCK` row owned by `tx_id`. This is the same
//!    cleanup the Percolator `TxService.Abort` handler performs - even
//!    if the victim's client is sticky (never retries, never touches
//!    the tx), its locks are not left holding up other readers until
//!    TTL expiry. Safe on partial prepares and on txs that never
//!    locked anything.
//!
//! `already = true` in the response means "nothing to do here" - the
//! tx had no live lock-graph entry and no persistent locks. It is not
//! a failure signal.

use std::sync::Arc;
use std::time::Instant;

use async_trait::async_trait;
use bedrock::resolver::abort_lock;
use bedrock::BedrockEngine;
use rhizome_proto::v1::deadlock_service_server::{self, DeadlockService};
use rhizome_proto::v1::{
    DeadlockAbortRequest, DeadlockAbortResponse, DeadlockProbe, ProbeAck, ReportWaitsRequest,
    ReportWaitsResponse,
};
use tonic::{Request, Response, Status};
use transaxxxtion::{TxId, TxManager};

use crate::metrics::Metrics;
use crate::probe_handler::ProbeHandler;

/// gRPC server state for `DeadlockService`. Cheaply cloneable - every
/// field is an `Arc` or a trivially-copy wrapper.
#[derive(Clone)]
pub struct DeadlockServiceState {
    pub engine: BedrockEngine,
    pub tx_manager: Arc<TxManager>,
    pub local_shard: u32,
    pub metrics: Metrics,
    /// CMH fast-path handler. `None` means the node runs
    /// baseline-only (slow-path Tarjan over `ReportWaits`); the
    /// `Probe` RPC then returns `accepted = false` with a diagnostic
    /// reason so the peer falls back to the slow-path.
    pub probe_handler: Option<Arc<ProbeHandler>>,
}

impl std::fmt::Debug for DeadlockServiceState {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("DeadlockServiceState")
            .field("local_shard", &self.local_shard)
            .finish_non_exhaustive()
    }
}

impl DeadlockServiceState {
    #[must_use]
    pub const fn new(
        engine: BedrockEngine,
        tx_manager: Arc<TxManager>,
        local_shard: u32,
        metrics: Metrics,
    ) -> Self {
        Self {
            engine,
            tx_manager,
            local_shard,
            metrics,
            probe_handler: None,
        }
    }

    /// Attach a CMH `ProbeHandler`. Builder form so existing
    /// call-sites that predate the fast-path stay intact.
    #[must_use]
    pub fn with_probe_handler(mut self, handler: Arc<ProbeHandler>) -> Self {
        self.probe_handler = Some(handler);
        self
    }

    /// Wrap state into the tonic-generated server.
    #[must_use]
    pub fn into_service(self) -> deadlock_service_server::DeadlockServiceServer<Self> {
        deadlock_service_server::DeadlockServiceServer::new(self)
    }

    fn record_rpc(&self, started: Instant, errored: bool) {
        self.metrics.rpc_requests_total.inc();
        if errored {
            self.metrics.rpc_errors_total.inc();
        }
        self.metrics
            .rpc_duration_seconds
            .observe(started.elapsed().as_secs_f64());
    }
}

#[async_trait]
impl DeadlockService for DeadlockServiceState {
    /// Orchestrator -> node: abort a deadlock victim.
    async fn abort(
        &self,
        request: Request<DeadlockAbortRequest>,
    ) -> std::result::Result<Response<DeadlockAbortResponse>, Status> {
        let started = Instant::now();
        let result = self.abort_inner(request);
        self.record_rpc(started, result.is_err());
        result
    }

    /// Node -> orchestrator direction. Implemented by the Kotlin
    /// orchestrator. Nodes reject with `Unimplemented` so a
    /// misrouted reporter is easy to detect in logs and tests.
    async fn report_waits(
        &self,
        _request: Request<ReportWaitsRequest>,
    ) -> std::result::Result<Response<ReportWaitsResponse>, Status> {
        Err(Status::unimplemented(
            "ReportWaits is the orchestrator direction; nodes only implement Abort",
        ))
    }

    /// CMH fast-path probe receive-side (ADR-006). Delegates to the
    /// attached `ProbeHandler`; if no handler is attached (Plan A
    /// feature off), returns `accepted = false` so the peer reverts to
    /// the slow-path. Transport errors are always mapped to a
    /// non-accepted ack rather than a gRPC error so the initiator does
    /// not retry at the wrong layer.
    async fn probe(
        &self,
        request: Request<DeadlockProbe>,
    ) -> std::result::Result<Response<ProbeAck>, Status> {
        let started = Instant::now();
        let probe = request.into_inner();
        let Some(handler) = self.probe_handler.clone() else {
            self.record_rpc(started, false);
            return Ok(Response::new(ProbeAck {
                accepted: false,
                reason: "probe-handler-not-configured".into(),
            }));
        };
        let now_ms = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map_or(0, |d| u64::try_from(d.as_millis()).unwrap_or(u64::MAX));
        self.metrics.deadlock_probe_received.inc();
        let ack = handler.on_probe(probe, now_ms).await;
        if !ack.accepted {
            self.metrics.deadlock_probe_dropped.inc();
        }
        self.record_rpc(started, false);
        Ok(Response::new(ack))
    }
}

#[allow(clippy::result_large_err)]
impl DeadlockServiceState {
    fn abort_inner(
        &self,
        request: Request<DeadlockAbortRequest>,
    ) -> std::result::Result<Response<DeadlockAbortResponse>, Status> {
        let req = request.into_inner();
        if req.shard_id != self.local_shard {
            return Err(Status::failed_precondition(format!(
                "DeadlockAbort routed to shard {} but node owns shard {}",
                req.shard_id, self.local_shard
            )));
        }

        let wait = self.tx_manager.wait_graph();
        let tx = TxId(req.tx_id);
        let was_active = wait.is_active(tx);
        wait.poison(tx);

        // Also drop any CF_LOCK rows this tx owns - the orchestrator
        // will not wake the client for us, and leaving locks around
        // until TTL expiry stalls unrelated readers.
        let locks = self
            .engine
            .scan_all_locks()
            .map_err(|e| Status::internal(format!("scan_all_locks: {e}")))?;
        let mut dropped = 0usize;
        for (lock_key, meta) in locks {
            if meta.tx_id != req.tx_id {
                continue;
            }
            abort_lock(&self.engine, &lock_key)
                .map_err(|e| Status::internal(format!("abort_lock: {e}")))?;
            dropped += 1;
        }

        let already = !was_active && dropped == 0;
        if !req.reason.is_empty() {
            tracing::info!(
                tx_id = req.tx_id,
                shard = req.shard_id,
                reason = %req.reason,
                dropped_locks = dropped,
                already,
                "deadlock abort applied"
            );
        }
        Ok(Response::new(DeadlockAbortResponse { ok: true, already }))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use bedrock::lock::{vertex_lock_key, LockMeta, LockOp};
    use rhizome_common::hlc::Hlc;

    fn state() -> (tempfile::TempDir, DeadlockServiceState) {
        let dir = tempfile::tempdir().unwrap();
        let engine = BedrockEngine::open(dir.path()).unwrap();
        let tx_manager = Arc::new(TxManager::new(engine.clone()));
        let state = DeadlockServiceState::new(engine, tx_manager, 0, Metrics::new());
        (dir, state)
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn abort_rejects_mismatched_shard() {
        let (_d, state) = state();
        let err = state
            .abort(Request::new(DeadlockAbortRequest {
                tx_id: 1,
                shard_id: 99,
                reason: String::new(),
            }))
            .await
            .unwrap_err();
        assert_eq!(err.code(), tonic::Code::FailedPrecondition);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn abort_poisons_active_tx() {
        let (_d, state) = state();
        let tx = state.tx_manager.begin();
        let tx_id = tx.id().0;

        let resp = state
            .abort(Request::new(DeadlockAbortRequest {
                tx_id,
                shard_id: 0,
                reason: "cycle".into(),
            }))
            .await
            .unwrap()
            .into_inner();
        assert!(resp.ok);
        assert!(!resp.already, "active tx must not be reported as already");
        assert!(state.tx_manager.wait_graph().is_poisoned(TxId(tx_id)));
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn abort_on_unknown_tx_reports_already() {
        let (_d, state) = state();
        let resp = state
            .abort(Request::new(DeadlockAbortRequest {
                tx_id: 12345,
                shard_id: 0,
                reason: String::new(),
            }))
            .await
            .unwrap()
            .into_inner();
        assert!(resp.ok);
        assert!(
            resp.already,
            "unknown tx with no locks must be reported as already"
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn abort_drops_only_this_txs_locks() {
        let (_d, state) = state();
        let lock_key_v = vertex_lock_key(1).to_vec();
        let lock_key_other = vertex_lock_key(2).to_vec();
        let start_ts = Hlc::new(10, 0);

        // Plant two locks, one per tx.
        for (tx_id, key) in [
            (100u64, lock_key_v.clone()),
            (200u64, lock_key_other.clone()),
        ] {
            let mut batch = state.engine.batch();
            batch
                .buffer_lock_put(
                    &key,
                    &LockMeta {
                        primary_shard: 0,
                        primary_key: key.clone(),
                        start_ts,
                        tx_id,
                        ttl_expires_ms: 10_000,
                        op: LockOp::Delete,
                    },
                )
                .unwrap();
            state.engine.apply(batch).unwrap();
        }

        let resp = state
            .abort(Request::new(DeadlockAbortRequest {
                tx_id: 100,
                shard_id: 0,
                reason: String::new(),
            }))
            .await
            .unwrap()
            .into_inner();
        assert!(resp.ok);
        // `already` is false: we actually dropped a lock.
        assert!(!resp.already);

        assert!(!state.engine.has_lock(&lock_key_v).unwrap());
        assert!(state.engine.has_lock(&lock_key_other).unwrap());
    }

    // Calling Abort twice on the same tx must be a no-op the second
    // time: no error, no wrong-way locks touched.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn abort_is_idempotent() {
        let (_d, state) = state();
        let tx = state.tx_manager.begin();
        let tx_id = tx.id().0;

        let first = state
            .abort(Request::new(DeadlockAbortRequest {
                tx_id,
                shard_id: 0,
                reason: String::new(),
            }))
            .await
            .unwrap()
            .into_inner();
        assert!(first.ok);
        assert!(!first.already);

        let second = state
            .abort(Request::new(DeadlockAbortRequest {
                tx_id,
                shard_id: 0,
                reason: String::new(),
            }))
            .await
            .unwrap()
            .into_inner();
        assert!(second.ok);
        // Still active (tx object exists) - but no further work happened.
        // `already` is informational, not a strict guarantee.
        assert!(state.tx_manager.wait_graph().is_poisoned(TxId(tx_id)));
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn probe_without_handler_returns_not_configured() {
        let (_d, state) = state();
        let probe = DeadlockProbe {
            initiator_tx: 1,
            seq: 1,
            ttl: 8,
            path: vec![],
            sent_at_ms: 0,
        };
        let ack = state.probe(Request::new(probe)).await.unwrap().into_inner();
        assert!(!ack.accepted);
        assert_eq!(ack.reason, "probe-handler-not-configured");
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn report_waits_is_unimplemented_on_node() {
        let (_d, state) = state();
        let err = state
            .report_waits(Request::new(ReportWaitsRequest {
                shard_id: 0,
                epoch_ms: 0,
                edges: vec![],
                costs: vec![],
            }))
            .await
            .unwrap_err();
        assert_eq!(err.code(), tonic::Code::Unimplemented);
    }
}
