//! `rhizome.v1.TxService` - cross-shard Percolator plumbing.
//!
//! The transaction service lets a coordinator drive 2PC against
//! participant shards and lets readers resolve orphan locks whose
//! primary lives on a remote shard. Four RPCs:
//!
//! * **Prepare** - the coordinator sends a list of [`Intent`]s (key +
//!   op + payload) to every participant. Each participant verifies
//!   that no conflicting lock or newer committed write exists, then
//!   atomically materialises `CF_LOCK` rows carrying the primary's
//!   coordinates, TTL, and the fat payload. Returns `ok=false` on
//!   conflict (coordinator must follow up with `Abort`).
//! * **Commit** - coordinator supplies `commit_ts`. The participant
//!   scans its locks, matches them to `tx_id`, and calls
//!   [`bedrock::commit_lock`] on each to roll the staged mutation
//!   into MVCC + `CF_WRITE` and release the lock.
//! * **Abort** - the participant drops every lock belonging to
//!   `tx_id`. Safe on partial prepares and on fully-prepared txs the
//!   coordinator decided to roll back.
//! * **Classify** - the `PrimaryProbe` exposed over gRPC. Readers and
//!   the cleanup worker call this when a lock's `primary_shard !=
//!   local_shard` to learn whether the tx committed, aborted, or is
//!   still in flight.
//!
//! A [`TxServiceClassifyChannel`] companion type on the client side
//! implements [`ClassifyChannel`] against this service so readers can
//! route remote classify requests through tonic without plumbing
//! tokio into the resolver's sync interface.

use std::time::Instant;

use async_trait::async_trait;
use bedrock::lock::{LockMeta, LockOp};
use bedrock::resolver::{
    abort_lock, commit_lock, LocalPrimaryProbe, PrimaryProbe, TxStatus as BedrockTxStatus,
};
use bedrock::write_col::WriteOp;
use bedrock::BedrockEngine;
use rhizome_common::hlc::Hlc;
use rhizome_proto::v1::tx_service_client::TxServiceClient;
use rhizome_proto::v1::tx_service_server::{self, TxService};
use rhizome_proto::v1::{
    AbortRequest, AbortResponse, ClassifyRequest, ClassifyResponse, CommitRequest, CommitResponse,
    Hlc as ProtoHlc, Intent, PrepareRequest, PrepareResponse, TxStatus as ProtoTxStatus,
};
use tonic::transport::Channel;
use tonic::{Request, Response, Status};
use transaxxxtion::{ChannelResult, ClassifyChannel};

use crate::metrics::Metrics;

// Intent op_kind wire tags. Kept in lockstep with rhizome-proto
// Intent.op_kind so the server-side decode stays a single pattern
// match without a dependency on a generated enum.
const INTENT_OP_PUT: u32 = 0;
const INTENT_OP_DELETE: u32 = 1;

/// gRPC server state for `TxService`. Cheaply cloneable; every field
/// is an `Arc` or a trivially-copy wrapper.
#[derive(Clone)]
pub struct TxServiceState {
    pub engine: BedrockEngine,
    pub local_shard: u32,
    pub metrics: Metrics,
}

impl std::fmt::Debug for TxServiceState {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("TxServiceState")
            .field("local_shard", &self.local_shard)
            .finish_non_exhaustive()
    }
}

impl TxServiceState {
    #[must_use]
    pub const fn new(engine: BedrockEngine, local_shard: u32, metrics: Metrics) -> Self {
        Self {
            engine,
            local_shard,
            metrics,
        }
    }

    /// Wrap state into the tonic-generated server.
    #[must_use]
    pub fn into_service(self) -> tx_service_server::TxServiceServer<Self> {
        tx_service_server::TxServiceServer::new(self)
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
impl TxService for TxServiceState {
    async fn prepare(
        &self,
        request: Request<PrepareRequest>,
    ) -> std::result::Result<Response<PrepareResponse>, Status> {
        let started = Instant::now();
        let result = self.prepare_inner(request);
        self.record_rpc(started, result.is_err());
        result
    }

    async fn commit(
        &self,
        request: Request<CommitRequest>,
    ) -> std::result::Result<Response<CommitResponse>, Status> {
        let started = Instant::now();
        let result = self.commit_inner(request);
        self.record_rpc(started, result.is_err());
        result
    }

    async fn abort(
        &self,
        request: Request<AbortRequest>,
    ) -> std::result::Result<Response<AbortResponse>, Status> {
        let started = Instant::now();
        let result = self.abort_inner(request);
        self.record_rpc(started, result.is_err());
        result
    }

    async fn classify(
        &self,
        request: Request<ClassifyRequest>,
    ) -> std::result::Result<Response<ClassifyResponse>, Status> {
        let started = Instant::now();
        let result = self.classify_inner(request);
        self.record_rpc(started, result.is_err());
        result
    }
}

// Classify / Prepare / Commit / Abort are sync at the RocksDB layer
// - `BedrockEngine` holds the DB open without awaiting anything - so
// the inner bodies stay out of the async context to avoid `Send`
// problems on the RocksDB handle references and to keep the handler
// logic synchronous (easier to reason about under the Percolator
// invariants).
#[allow(clippy::result_large_err)]
impl TxServiceState {
    fn classify_inner(
        &self,
        request: Request<ClassifyRequest>,
    ) -> std::result::Result<Response<ClassifyResponse>, Status> {
        let req = request.into_inner();
        let start_ts = req
            .start_ts
            .map(|ts| Hlc::new(ts.physical, ts.logical))
            .ok_or_else(|| Status::invalid_argument("start_ts is required"))?;

        // The server-side probe is bound to *this node's* shard id.
        // If the caller mis-routed the request (e.g. stale
        // coordinator table), the probe returns Pending and the
        // caller falls back to waiting - safe by construction.
        let probe = LocalPrimaryProbe::new(&self.engine, self.local_shard);
        let status = probe
            .classify(req.primary_shard, &req.primary_key, start_ts, req.now_ms)
            .map_err(|e| Status::internal(format!("probe: {e}")))?;

        let resp = classify_status_to_wire(status);
        Ok(Response::new(resp))
    }

    fn prepare_inner(
        &self,
        request: Request<PrepareRequest>,
    ) -> std::result::Result<Response<PrepareResponse>, Status> {
        let req = request.into_inner();
        if req.shard_id != self.local_shard {
            return Err(Status::failed_precondition(format!(
                "Prepare routed to shard {} but node owns shard {}",
                req.shard_id, self.local_shard
            )));
        }
        let prepare_ts = req
            .prepare_ts
            .as_ref()
            .map(|ts| Hlc::new(ts.physical, ts.logical))
            .ok_or_else(|| Status::invalid_argument("prepare_ts is required"))?;
        if req.primary_key.is_empty() {
            return Err(Status::invalid_argument("primary_key is required"));
        }
        if req.intents.is_empty() {
            // No writes on this shard -> nothing to lock; return OK so
            // the coordinator's all-or-nothing prepare aggregates
            // cleanly over read-only participants.
            return Ok(Response::new(PrepareResponse {
                ok: true,
                reject_reason: String::new(),
            }));
        }

        // Conflict detection + lock materialisation run in a single
        // atomic batch. A lock already present or a committed write
        // newer than the tx's prepare_ts both mean "somebody else is
        // writing this key" - bail out with a reject reason so the
        // coordinator can Abort the whole tx.
        let mut batch = self.engine.batch();
        for intent in &req.intents {
            if intent.key.is_empty() {
                return Err(Status::invalid_argument("intent.key is empty"));
            }
            let op = decode_intent_op(intent)?;

            let has_lock = self
                .engine
                .has_lock(&intent.key)
                .map_err(|e| Status::internal(format!("has_lock: {e}")))?;
            if has_lock {
                return Ok(Response::new(PrepareResponse {
                    ok: false,
                    reject_reason: format!("lock conflict on key {:?}", intent.key),
                }));
            }
            let newest_write = self
                .engine
                .get_write_as_of(&intent.key, Hlc::new(u64::MAX, u32::MAX))
                .map_err(|e| Status::internal(format!("get_write_as_of: {e}")))?;
            if let Some((commit_ts, _)) = newest_write {
                if commit_ts > prepare_ts {
                    return Ok(Response::new(PrepareResponse {
                        ok: false,
                        reject_reason: format!(
                            "newer committed write at {commit_ts:?} > prepare_ts {prepare_ts:?}"
                        ),
                    }));
                }
            }
            let meta = LockMeta {
                primary_shard: req.primary_shard,
                primary_key: req.primary_key.clone(),
                start_ts: prepare_ts,
                tx_id: req.tx_id,
                ttl_expires_ms: req.ttl_ms,
                op,
            };
            batch
                .buffer_lock_put(&intent.key, &meta)
                .map_err(|e| Status::internal(format!("buffer_lock_put: {e}")))?;
        }
        self.engine
            .apply(batch)
            .map_err(|e| Status::internal(format!("apply: {e}")))?;

        Ok(Response::new(PrepareResponse {
            ok: true,
            reject_reason: String::new(),
        }))
    }

    fn commit_inner(
        &self,
        request: Request<CommitRequest>,
    ) -> std::result::Result<Response<CommitResponse>, Status> {
        let req = request.into_inner();
        if req.shard_id != self.local_shard {
            return Err(Status::failed_precondition(format!(
                "Commit routed to shard {} but node owns shard {}",
                req.shard_id, self.local_shard
            )));
        }
        let commit_ts = req
            .commit_ts
            .as_ref()
            .map(|ts| Hlc::new(ts.physical, ts.logical))
            .ok_or_else(|| Status::invalid_argument("commit_ts is required"))?;

        // Scan this shard's CF_LOCK for rows owned by `tx_id`, roll
        // each forward via `commit_lock`. Passing `primary_op = None`
        // tells `commit_lock` "the caller IS the primary - trust the
        // lock's own op direction" which is correct here: the
        // coordinator only sends Commit once the primary's `CF_WRITE`
        // is durable, so every live lock for `tx_id` agrees by
        // construction.
        let locks = self
            .engine
            .scan_all_locks()
            .map_err(|e| Status::internal(format!("scan_all_locks: {e}")))?;
        for (lock_key, meta) in locks {
            if meta.tx_id != req.tx_id {
                continue;
            }
            commit_lock(&self.engine, &lock_key, &meta, commit_ts, None)
                .map_err(|e| Status::internal(format!("commit_lock: {e}")))?;
        }

        Ok(Response::new(CommitResponse {}))
    }

    fn abort_inner(
        &self,
        request: Request<AbortRequest>,
    ) -> std::result::Result<Response<AbortResponse>, Status> {
        let req = request.into_inner();
        if req.shard_id != self.local_shard {
            return Err(Status::failed_precondition(format!(
                "Abort routed to shard {} but node owns shard {}",
                req.shard_id, self.local_shard
            )));
        }
        // Drop every lock for this tx. MVCC state is untouched (no
        // writes ever became visible) - identical to `abort_lock`'s
        // contract. Idempotent: a second Abort on a tx whose locks
        // are already gone is a no-op.
        let locks = self
            .engine
            .scan_all_locks()
            .map_err(|e| Status::internal(format!("scan_all_locks: {e}")))?;
        for (lock_key, meta) in locks {
            if meta.tx_id != req.tx_id {
                continue;
            }
            abort_lock(&self.engine, &lock_key)
                .map_err(|e| Status::internal(format!("abort_lock: {e}")))?;
        }
        Ok(Response::new(AbortResponse {}))
    }
}

#[allow(clippy::result_large_err)]
fn decode_intent_op(intent: &Intent) -> std::result::Result<LockOp, Status> {
    match intent.op_kind {
        INTENT_OP_PUT => Ok(LockOp::Put(intent.payload.clone())),
        INTENT_OP_DELETE => {
            if !intent.payload.is_empty() {
                return Err(Status::invalid_argument(
                    "Delete intent must carry empty payload",
                ));
            }
            Ok(LockOp::Delete)
        }
        other => Err(Status::invalid_argument(format!(
            "unknown intent op_kind {other}"
        ))),
    }
}

fn classify_status_to_wire(s: BedrockTxStatus) -> ClassifyResponse {
    match s {
        BedrockTxStatus::Pending => ClassifyResponse {
            status: ProtoTxStatus::Pending as i32,
            commit_ts: None,
            op: 0,
        },
        BedrockTxStatus::Aborted => ClassifyResponse {
            status: ProtoTxStatus::Aborted as i32,
            commit_ts: None,
            op: 0,
        },
        BedrockTxStatus::Committed { commit_ts, op } => ClassifyResponse {
            status: ProtoTxStatus::Committed as i32,
            commit_ts: Some(ProtoHlc {
                physical: commit_ts.physical,
                logical: commit_ts.logical,
            }),
            op: match op {
                WriteOp::Put => 0,
                WriteOp::Delete => 1,
            },
        },
    }
}

fn classify_status_from_wire(r: ClassifyResponse) -> Result<BedrockTxStatus, String> {
    match ProtoTxStatus::try_from(r.status) {
        Ok(ProtoTxStatus::Pending) => Ok(BedrockTxStatus::Pending),
        Ok(ProtoTxStatus::Aborted) => Ok(BedrockTxStatus::Aborted),
        Ok(ProtoTxStatus::Committed) => {
            let commit_ts = r
                .commit_ts
                .map(|ts| Hlc::new(ts.physical, ts.logical))
                .ok_or_else(|| "commit_ts missing on COMMITTED".to_string())?;
            let op = match r.op {
                0 => WriteOp::Put,
                1 => WriteOp::Delete,
                other => return Err(format!("unknown op {other}")),
            };
            Ok(BedrockTxStatus::Committed { commit_ts, op })
        }
        Ok(ProtoTxStatus::Unspecified) | Err(_) => {
            Err(format!("unspecified TxStatus ({})", r.status))
        }
    }
}

/// [`ClassifyChannel`] implementation backed by a tonic
/// [`TxServiceClient`]. The resolver holds this sync, but the
/// underlying RPC is async - we bridge by `block_on`-ing inside a
/// tokio runtime handle supplied at construction. This avoids having
/// to drag a runtime into the transaxxxtion crate while keeping the
/// resolver signature synchronous.
///
/// # Runtime coupling
///
/// The supplied [`tokio::runtime::Handle`] MUST belong to a
/// multi-thread runtime. Calling this from within that same runtime's
/// worker would deadlock under `block_on`; callers should either hop
/// to `spawn_blocking` before invoking the resolver, or hold a
/// dedicated runtime for classify dispatch.
#[derive(Clone)]
pub struct TxServiceClassifyChannel {
    client: TxServiceClient<Channel>,
    rt: tokio::runtime::Handle,
}

impl TxServiceClassifyChannel {
    #[must_use]
    pub const fn new(client: TxServiceClient<Channel>, rt: tokio::runtime::Handle) -> Self {
        Self { client, rt }
    }
}

impl ClassifyChannel for TxServiceClassifyChannel {
    fn classify(
        &self,
        primary_shard: u32,
        primary_key: &[u8],
        start_ts: Hlc,
        now_ms: u64,
    ) -> ChannelResult<BedrockTxStatus> {
        let req = ClassifyRequest {
            primary_shard,
            primary_key: primary_key.to_vec(),
            start_ts: Some(ProtoHlc {
                physical: start_ts.physical,
                logical: start_ts.logical,
            }),
            now_ms,
        };
        let mut client = self.client.clone();
        let resp = self
            .rt
            .block_on(async move { client.classify(req).await })
            .map_err(|e| format!("classify rpc: {e}"))?
            .into_inner();
        classify_status_from_wire(resp).map_err(Into::into)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use bedrock::lock::{vertex_lock_key, LockMeta, LockOp};
    use bedrock::write_col::{WriteMeta, WriteOp as BedrockWriteOp};
    use rhizome_common::hlc::Hlc;
    use rhizome_proto::v1::Hlc as ProtoHlc;

    fn state() -> (tempfile::TempDir, TxServiceState) {
        let dir = tempfile::tempdir().unwrap();
        let engine = BedrockEngine::open(dir.path()).unwrap();
        let state = TxServiceState::new(engine, 0, Metrics::new());
        (dir, state)
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn classify_missing_lock_returns_aborted() {
        let (_d, state) = state();
        let primary_key = vertex_lock_key(1).to_vec();
        let resp = state
            .classify(Request::new(ClassifyRequest {
                primary_shard: 0,
                primary_key,
                start_ts: Some(ProtoHlc {
                    physical: 100,
                    logical: 0,
                }),
                now_ms: 1000,
            }))
            .await
            .unwrap()
            .into_inner();
        assert_eq!(resp.status, ProtoTxStatus::Aborted as i32);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn classify_live_lock_returns_pending() {
        let (_d, state) = state();
        let primary_key = vertex_lock_key(2);
        let start_ts = Hlc::new(200, 0);
        let mut batch = state.engine.batch();
        batch
            .buffer_lock_put(
                &primary_key,
                &LockMeta {
                    primary_shard: 0,
                    primary_key: primary_key.to_vec(),
                    start_ts,
                    tx_id: 1,
                    ttl_expires_ms: 10_000,
                    op: LockOp::Put(Vec::new()),
                },
            )
            .unwrap();
        state.engine.apply(batch).unwrap();

        let resp = state
            .classify(Request::new(ClassifyRequest {
                primary_shard: 0,
                primary_key: primary_key.to_vec(),
                start_ts: Some(ProtoHlc {
                    physical: 200,
                    logical: 0,
                }),
                now_ms: 1000, // well within TTL
            }))
            .await
            .unwrap()
            .into_inner();
        assert_eq!(resp.status, ProtoTxStatus::Pending as i32);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn classify_committed_primary_returns_commit_ts_and_op() {
        let (_d, state) = state();
        let lock_key = vertex_lock_key(3);
        let start_ts = Hlc::new(300, 0);
        let commit_ts = Hlc::new(301, 0);

        let mut batch = state.engine.batch();
        batch
            .buffer_write_put(
                &lock_key,
                commit_ts,
                WriteMeta {
                    start_ts,
                    op: BedrockWriteOp::Put,
                },
            )
            .unwrap();
        state.engine.apply(batch).unwrap();

        let resp = state
            .classify(Request::new(ClassifyRequest {
                primary_shard: 0,
                primary_key: lock_key.to_vec(),
                start_ts: Some(ProtoHlc {
                    physical: 300,
                    logical: 0,
                }),
                now_ms: 1000,
            }))
            .await
            .unwrap()
            .into_inner();
        assert_eq!(resp.status, ProtoTxStatus::Committed as i32);
        assert_eq!(
            resp.commit_ts,
            Some(ProtoHlc {
                physical: 301,
                logical: 0,
            })
        );
        assert_eq!(resp.op, 0); // Put
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn classify_missing_start_ts_is_invalid_argument() {
        let (_d, state) = state();
        let err = state
            .classify(Request::new(ClassifyRequest {
                primary_shard: 0,
                primary_key: vertex_lock_key(4).to_vec(),
                start_ts: None,
                now_ms: 0,
            }))
            .await
            .unwrap_err();
        assert_eq!(err.code(), tonic::Code::InvalidArgument);
    }

    // A Prepare request whose shard_id doesn't match the node must
    // fail fast - silently accepting a misrouted Prepare would place
    // locks on the wrong shard and corrupt the 2PC decision.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn prepare_rejects_mismatched_shard_id() {
        let (_d, state) = state(); // local_shard = 0
        let err = state
            .prepare(Request::new(PrepareRequest {
                tx_id: 1,
                shard_id: 9,
                intents: vec![],
                prepare_ts: Some(ProtoHlc {
                    physical: 1,
                    logical: 0,
                }),
                primary_shard: 0,
                primary_key: vertex_lock_key(1).to_vec(),
                ttl_ms: 1_000,
            }))
            .await
            .unwrap_err();
        assert_eq!(err.code(), tonic::Code::FailedPrecondition);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn prepare_materialises_fat_locks_and_commit_rolls_forward() {
        let (_d, state) = state();
        let lock_key = vertex_lock_key(77).to_vec();
        let payload = {
            use rhizome_proto::v1::Vertex;
            let v = Vertex {
                id: 77,
                vertex_type: "hero".into(),
                properties: vec![],
                embedding: None,
                updated_at: None,
            };
            bedrock::value::encode_vertex(&v)
        };

        state
            .prepare(Request::new(PrepareRequest {
                tx_id: 100,
                shard_id: 0,
                intents: vec![Intent {
                    key: lock_key.clone(),
                    op_kind: INTENT_OP_PUT,
                    payload: payload.clone(),
                }],
                prepare_ts: Some(ProtoHlc {
                    physical: 10,
                    logical: 0,
                }),
                primary_shard: 0,
                primary_key: lock_key.clone(),
                ttl_ms: 0,
            }))
            .await
            .unwrap();

        // Fat lock must carry the full payload.
        let meta = state.engine.get_lock(&lock_key).unwrap().unwrap();
        assert_eq!(meta.tx_id, 100);
        match &meta.op {
            LockOp::Put(bytes) => assert_eq!(bytes, &payload),
            LockOp::Delete => panic!("expected Put"),
        }

        // Commit rolls the lock into MVCC and leaves the lock gone.
        state
            .commit(Request::new(CommitRequest {
                tx_id: 100,
                shard_id: 0,
                commit_ts: Some(ProtoHlc {
                    physical: 20,
                    logical: 0,
                }),
            }))
            .await
            .unwrap();
        assert!(!state.engine.has_lock(&lock_key).unwrap());
        let at_commit = Hlc::new(20, 0);
        assert!(bedrock::mvcc::get_vertex_at(&state.engine, 77, at_commit)
            .unwrap()
            .is_some());
    }

    // A second Prepare landing on an already-locked key must be
    // rejected without mutating the existing lock - otherwise two
    // overlapping txs could both "own" the same key.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn prepare_rejects_on_existing_lock() {
        let (_d, state) = state();
        let lock_key = vertex_lock_key(1).to_vec();
        let req = |tx_id| PrepareRequest {
            tx_id,
            shard_id: 0,
            intents: vec![Intent {
                key: lock_key.clone(),
                op_kind: INTENT_OP_DELETE,
                payload: vec![],
            }],
            prepare_ts: Some(ProtoHlc {
                physical: 10,
                logical: 0,
            }),
            primary_shard: 0,
            primary_key: lock_key.clone(),
            ttl_ms: 0,
        };
        let ok = state
            .prepare(Request::new(req(100)))
            .await
            .unwrap()
            .into_inner();
        assert!(ok.ok);

        let rej = state
            .prepare(Request::new(req(101)))
            .await
            .unwrap()
            .into_inner();
        assert!(!rej.ok);
        assert!(rej.reject_reason.contains("lock conflict"));

        // First lock must still be owned by tx 100 - not stomped.
        let meta = state.engine.get_lock(&lock_key).unwrap().unwrap();
        assert_eq!(meta.tx_id, 100);
    }

    // Abort must drop every lock belonging to tx_id but leave locks
    // owned by other txs alone.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn abort_drops_only_this_txs_locks() {
        let (_d, state) = state();
        let k1 = vertex_lock_key(1).to_vec();
        let k2 = vertex_lock_key(2).to_vec();

        // Plant two locks, one per tx, via Prepare.
        for (tx_id, key) in [(100u64, k1.clone()), (200u64, k2.clone())] {
            state
                .prepare(Request::new(PrepareRequest {
                    tx_id,
                    shard_id: 0,
                    intents: vec![Intent {
                        key: key.clone(),
                        op_kind: INTENT_OP_DELETE,
                        payload: vec![],
                    }],
                    prepare_ts: Some(ProtoHlc {
                        physical: 10,
                        logical: 0,
                    }),
                    primary_shard: 0,
                    primary_key: key,
                    ttl_ms: 0,
                }))
                .await
                .unwrap();
        }

        state
            .abort(Request::new(AbortRequest {
                tx_id: 100,
                shard_id: 0,
            }))
            .await
            .unwrap();

        assert!(!state.engine.has_lock(&k1).unwrap());
        assert!(state.engine.has_lock(&k2).unwrap());
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn commit_rejects_mismatched_shard_id() {
        let (_d, state) = state();
        let err = state
            .commit(Request::new(CommitRequest {
                tx_id: 1,
                shard_id: 9,
                commit_ts: Some(ProtoHlc {
                    physical: 1,
                    logical: 0,
                }),
            }))
            .await
            .unwrap_err();
        assert_eq!(err.code(), tonic::Code::FailedPrecondition);
    }

    // Full loopback: spin up TxServiceState behind a tonic server,
    // build a TxServiceClassifyChannel against it, and verify the
    // channel translates a `TxService.Classify` RPC into the right
    // `TxStatus::Committed { commit_ts, op }`. This is the acceptance
    // shape of 3c.5 - readers on one shard can learn the fate of a
    // primary on another over gRPC, with WriteOp::Delete round-tripped
    // through the enum bridge at both ends.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn classify_channel_round_trips_committed_primary_over_grpc() {
        use tokio::net::TcpListener;
        use tonic::transport::{Server, Uri};

        let dir = tempfile::tempdir().unwrap();
        let engine = BedrockEngine::open(dir.path()).unwrap();
        let srv_state = TxServiceState::new(engine.clone(), 7, Metrics::new());

        let lock_key = vertex_lock_key(42).to_vec();
        let start_ts = Hlc::new(500, 0);
        let commit_ts = Hlc::new(501, 0);
        let mut batch = engine.batch();
        batch
            .buffer_write_put(
                &lock_key,
                commit_ts,
                WriteMeta {
                    start_ts,
                    op: BedrockWriteOp::Delete,
                },
            )
            .unwrap();
        engine.apply(batch).unwrap();

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let incoming =
            tonic::transport::server::TcpIncoming::from_listener(listener, true, None).unwrap();
        let server_task = tokio::spawn(async move {
            Server::builder()
                .add_service(srv_state.into_service())
                .serve_with_incoming(incoming)
                .await
                .unwrap();
        });

        let uri: Uri = format!("http://{addr}").parse().unwrap();
        let channel = Channel::builder(uri).connect().await.unwrap();
        let grpc_client = TxServiceClient::new(channel);
        let classify_channel =
            TxServiceClassifyChannel::new(grpc_client, tokio::runtime::Handle::current());

        // block_on inside the channel -> must call from a non-worker thread.
        let probe_key = lock_key.clone();
        let out = tokio::task::spawn_blocking(move || {
            ClassifyChannel::classify(&classify_channel, 7, &probe_key, start_ts, 1000).unwrap()
        })
        .await
        .unwrap();

        match out {
            BedrockTxStatus::Committed { commit_ts: ts, op } => {
                assert_eq!(ts, commit_ts);
                assert_eq!(op, BedrockWriteOp::Delete);
            }
            other => panic!("expected Committed, got {other:?}"),
        }

        server_task.abort();
    }
}
