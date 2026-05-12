//! `rhizome.v1.Rhizome` implementation - the high-level public API
//! the gateway's GraphQL resolvers call into.
//!
//! Writes (`CreateVertex`, `DeleteVertex`, `CreateEdge`, `DeleteEdge`,
//! `RestoreVertex`, `RestoreEdge`) are packed into a `WriteCommand`
//! and proposed through the raft group. `propose(..).await` resolves
//! after the state machine has applied the entry on this node, so by
//! the time the RPC returns the mutation is durable and visible to
//! subsequent reads on the leader. Setting `tx` on a write RPC
//! returns `Code::Unimplemented` until - autocommit only.
//!
//! Reads (`GetVertex`, `Traverse`, `Aggregate`, `TraversePaginated`)
//! honour `TxHandle tx`: when set, the handler routes through
//! [`TxRegistry::with_tx`] and (for traversals) through the tx-bound
//! `pathfinder_pete::traversal::traverse_cancellable`, so vertex reads
//! are pinned to the session's `start_ts` (MVCC snapshot via
//! `bedrock::mvcc::get_vertex_at`) and registered into the SSI
//! conflict-graph for `Serializable`. Without `tx` the handler keeps
//! the live-CF fast path. `GetVertexRequest.as_of_hlc` is mutually
//! exclusive with `tx` - supplying both is `InvalidArgument`.
//! `KnnPaginated` does not accept `tx` - vectors are not
//! MVCC-versioned in this release.
//!
//! Edge reads inside a tx-bound traversal go through
//! `bedrock::mvcc::scan_*_edges_at(tx.start_ts())`, so
//! edges resolve at the same snapshot as vertices.
//!
//! `Traverse` is a server-streaming BFS: walk out of `start` up to
//! `max_depth` hops, optionally filtering edges by type, emitting
//! each newly-discovered vertex exactly once. We materialise the full
//! walk into a `Vec` (bounded by `TRAVERSE_HARD_CAP`) before handing
//! back the stream - simpler than interleaving bedrock reads with
//! channel sends, and the per-request cap keeps memory bounded.
//!
//! `BeginTx` / `CommitTx` / `AbortTx` open interactive sessions
//! against the shared `TxManager` through a `TxRegistry` -
//! `BeginTx` stashes the newly-begun `Transaction` under its `TxId`,
//! subsequent CRUD/read RPCs that carry the handle reach into the
//! registry to mutate buffered state, and
//! `CommitTx` / `AbortTx` hand the transaction back to the manager
//! for durable apply or rollback. The isolation level on `BeginTx`
//! is mapped through `isolation_from_proto`; an unspecified value
//! falls back to the node's `RhizomeServiceState::default_isolation`
//! so deployments can pick their preferred default via
//! `--default-isolation` / `RHIZOME_DEFAULT_ISOLATION`.

use std::sync::Arc;
use std::time::Instant;

use async_trait::async_trait;
use bedrock::{BedrockEngine, LocalPrimaryProbe, LockResolver};
use clockwork_ferryman::RaftNodeHandle;
use pathfinder_pete::aggregate::{
    aggregate as run_aggregate, AggValue as PathAggValue, AggregateSpec,
    Aggregator as PathAggregator,
};
use pathfinder_pete::cursor::{
    knn_paginated_cancellable, traverse_paginated_cancellable, Cursor, PageSpec,
};
use pathfinder_pete::traversal::{
    traverse_cancellable, traverse_live_cancellable, Direction as PathDirection, TraversalSpec,
};
use pathfinder_pete::vector::{knn_cancellable, KnnHit};
use pathfinder_pete::{PathError, Predicate};
use prost::Message as _;
use rhizome_common::hlc::Hlc;
use rhizome_common::time::TrueTime;
use rhizome_proto::v1::op::Kind;
use rhizome_proto::v1::rhizome_server::{self, Rhizome};
use rhizome_proto::v1::{
    agg_value, batch_query_item, batch_query_item_result, AbortTxRequest, AbortTxResponse,
    AggValue as ProtoAggValue, AggregateRequest, AggregateResponse, AggregateRow,
    Aggregator as ProtoAggregator, AggregatorKind, BatchQueryError, BatchQueryItem,
    BatchQueryItemResult, BatchQueryRequest, BatchQueryResponse, BeginTxRequest, BeginTxResponse,
    CommitTxRequest, CommitTxResponse, CreateEdgeRequest, CreateVertexRequest, DeleteEdgeRequest,
    DeleteEdgeResponse, DeleteMode, DeleteVertexRequest, DeleteVertexResponse, Direction,
    EdgeDelete, EdgeResponse, GetVertexRequest, Hlc as ProtoHlc,
    IsolationLevel as ProtoIsolationLevel, KnnPaginatedRequest, KnnPaginatedResponse, Op,
    RestoreEdgeOp, RestoreEdgeRequest, RestoreEdgeResponse, RestoreVertexOp, RestoreVertexRequest,
    RestoreVertexResponse, SoftDeleteEdge, SoftDeleteVertex, TraverseCollected,
    TraversePaginatedRequest, TraversePaginatedResponse, TraverseRequest, TxHandle,
    VectorSearchRequest, VectorSearchResponse, VectorSearchResult, Vertex, VertexDelete,
    VertexResponse, WriteCommand,
};
use std::collections::HashSet;
use tokio::sync::{mpsc, Semaphore};
use tokio::task::JoinSet;
use tokio_stream::wrappers::ReceiverStream;
use tokio_util::sync::CancellationToken;
use tonic::{Code, Request, Response, Status};
use transaxxxtion::{IsolationLevel, TxError, TxId};

use crate::metrics::Metrics;
use crate::tx_registry::{TxRegistry, TxRegistryError};

/// Same hard cap as the gateway enforces on its GraphQL `traverse`
/// resolver. Duplicating the constant avoids reaching across crates.
const TRAVERSE_HARD_CAP: usize = 1_000;

/// Hard upper bound on the number of sub-queries in a single
/// `BatchQuery` RPC. Requests over this are rejected with
/// `InvalidArgument` - callers paginate or re-plan.
const BATCH_QUERY_MAX_ITEMS: usize = 64;
/// Default fan-out when the client doesn't provide `max_parallelism`.
/// Conservative on purpose: a rogue tenant shouldn't be able to burn
/// through the blocking pool with one RPC.
const BATCH_QUERY_DEFAULT_PARALLELISM: usize = 8;
/// Hard upper bound on server-side parallelism, regardless of client
/// hint. Keeps blocking-thread usage bounded per RPC.
const BATCH_QUERY_MAX_PARALLELISM: usize = 32;

/// Server state. Mirrors `ShardServiceState` - we deliberately do NOT
/// wrap it because the two services have distinct concerns (raw KV
/// vs. typed graph API) and sharing the outer type would leak the
/// shard-service RPC-metric accounting into the rhizome handlers.
#[derive(Clone)]
pub struct RhizomeServiceState {
    pub engine: BedrockEngine,
    pub raft: Arc<RaftNodeHandle>,
    pub metrics: Metrics,
    /// Interactive-transaction registry. Shares the node's
    /// `TxManager` (the one `ShardServiceState` and
    /// `DeadlockServiceState` also hold) so begin/commit/abort
    /// through this service hit the same clock, conflict graph, and
    /// wait graph as the internal 2PC path.
    pub tx_registry: Arc<TxRegistry>,
    /// Isolation level used when `BeginTxRequest.isolation` is
    /// `ISOLATION_LEVEL_UNSPECIFIED`. Configured per-node via
    /// `--default-isolation` or `RHIZOME_DEFAULT_ISOLATION`.
    pub default_isolation: IsolationLevel,
    /// Shared `TrueTime` oracle. Used to stamp
    /// `idempotency_now_ms` / `idempotency_expires_ms` on the
    /// proposed `WriteCommand` so every replica's apply call sees
    /// deterministic timestamps. Same `Arc<dyn TrueTime>` the
    /// `TxManager` uses, kept consistent across surfaces.
    pub truetime: Arc<dyn TrueTime>,
    /// How long an idempotency claim stays fresh - every
    /// non-empty `idempotency_key` request gets stamped with
    /// `expires_ms = now + ttl`. Tuning this trades dedupe window
    /// (longer = more retries deduped) against `CF_IDEMPOTENCY` size
    /// between GC passes.
    pub idempotency_ttl_ms: u64,
    /// Recovery window stamped on every default-mode
    /// `DeleteVertex` / `DeleteEdge` (no `purge`). Restore is
    /// possible while the tombstone is still inside this window.
    pub soft_delete_ttl_ms: u64,
    /// shard id used to construct a per-call
    /// `bedrock::LocalPrimaryProbe` when an
    /// in-flight tx reads through `GetVertex(tx)`. Single-group raft
    /// today; under Multi-Raft the same constant routes per-shard
    /// probes.
    pub local_shard: u32,
}

impl std::fmt::Debug for RhizomeServiceState {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("RhizomeServiceState")
            .finish_non_exhaustive()
    }
}

impl RhizomeServiceState {
    #[must_use]
    #[allow(
        clippy::too_many_arguments,
        reason = "service aggregates many independent dependencies; a config-struct refactor is intentionally not done here"
    )]
    pub fn new(
        engine: BedrockEngine,
        raft: Arc<RaftNodeHandle>,
        metrics: Metrics,
        tx_registry: Arc<TxRegistry>,
        default_isolation: IsolationLevel,
        truetime: Arc<dyn TrueTime>,
        idempotency_ttl_ms: u64,
        soft_delete_ttl_ms: u64,
        local_shard: u32,
    ) -> Self {
        Self {
            engine,
            raft,
            metrics,
            tx_registry,
            default_isolation,
            truetime,
            idempotency_ttl_ms,
            soft_delete_ttl_ms,
            local_shard,
        }
    }

    #[must_use]
    pub fn into_service(self) -> rhizome_server::RhizomeServer<Self> {
        rhizome_server::RhizomeServer::new(self)
    }

    /// build a per-call lock resolver bound to this node's
    /// shard. Cheap (one `BedrockEngine` borrow + a u32); kept as a
    /// helper so every tx-aware read path constructs it the same way.
    /// Returns the resolver and the `truetime` midpoint that the
    /// resolver's TTL check should consult.
    fn build_resolver(&self) -> (LockResolver<'_, LocalPrimaryProbe<'_>>, u64) {
        let now_ms = self.truetime.now().midpoint();
        let probe = LocalPrimaryProbe::new(&self.engine, self.local_shard);
        (LockResolver::new(&self.engine, probe), now_ms)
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

    /// Propose `ops` with an optional idempotency key.
    ///
    /// An empty `key` keeps the historical no-dedupe behaviour.
    /// A non-empty key is stamped onto the `WriteCommand` along
    /// with the proposer's `TrueTime` midpoint as `now_ms` and
    /// `expires_ms = now + idempotency_ttl_ms`. Followers see the
    /// same field values inside the replicated entry, so the apply
    /// path's `claim_idempotency` outcome is byte-deterministic.
    /// Returns the SM apply echo so callers that need a non-empty
    /// payload - like the restore handlers, which echo the
    /// recovered entity - can decode the response. Plain mutating
    /// calls (create / delete) ignore the result.
    async fn propose_ops_with_idempotency(
        &self,
        ops: Vec<Op>,
        key: String,
    ) -> Result<Vec<u8>, Status> {
        // Every WriteCommand carries the proposer's
        // wall-clock midpoint as `commit_at_ms`. SM apply stamps it
        // onto every versioned MVCC row so `get_vertex_as_of` etc.
        // see history accumulating.
        let commit_at_ms = self.truetime.now().midpoint();
        let (idem_key, idem_now, idem_exp) = if key.is_empty() {
            (Vec::new(), 0u64, 0u64)
        } else {
            (
                key.into_bytes(),
                commit_at_ms,
                commit_at_ms.saturating_add(self.idempotency_ttl_ms),
            )
        };
        let cmd = WriteCommand {
            ops,
            commit_at_ms,
            idempotency_key: idem_key,
            idempotency_now_ms: idem_now,
            idempotency_expires_ms: idem_exp,
        };
        let mut payload = Vec::with_capacity(cmd.encoded_len());
        cmd.encode(&mut payload)
            .map_err(|e| Status::internal(format!("encode WriteCommand: {e}")))?;
        let echo = self
            .raft
            .propose(payload)
            .await
            .map_err(|e| Status::internal(format!("raft propose: {e}")))?;
        Ok(echo)
    }
}

#[async_trait]
impl Rhizome for RhizomeServiceState {
    async fn create_vertex(
        &self,
        request: Request<CreateVertexRequest>,
    ) -> Result<Response<VertexResponse>, Status> {
        let started = Instant::now();
        let result = self.create_vertex_inner(request).await;
        self.record_rpc(started, result.is_err());
        result
    }

    async fn get_vertex(
        &self,
        request: Request<GetVertexRequest>,
    ) -> Result<Response<VertexResponse>, Status> {
        let started = Instant::now();
        let result = self
            .get_vertex_inner(request.into_inner())
            .map(|v| Response::new(VertexResponse { vertex: v }));
        self.record_rpc(started, result.is_err());
        result
    }

    async fn delete_vertex(
        &self,
        request: Request<DeleteVertexRequest>,
    ) -> Result<Response<DeleteVertexResponse>, Status> {
        let started = Instant::now();
        let result = self.delete_vertex_inner(request).await;
        self.record_rpc(started, result.is_err());
        result
    }

    async fn restore_vertex(
        &self,
        request: Request<RestoreVertexRequest>,
    ) -> Result<Response<RestoreVertexResponse>, Status> {
        let started = Instant::now();
        let result = self.restore_vertex_inner(request).await;
        self.record_rpc(started, result.is_err());
        result
    }

    async fn restore_edge(
        &self,
        request: Request<RestoreEdgeRequest>,
    ) -> Result<Response<RestoreEdgeResponse>, Status> {
        let started = Instant::now();
        let result = self.restore_edge_inner(request).await;
        self.record_rpc(started, result.is_err());
        result
    }

    async fn create_edge(
        &self,
        request: Request<CreateEdgeRequest>,
    ) -> Result<Response<EdgeResponse>, Status> {
        let started = Instant::now();
        let result = self.create_edge_inner(request).await;
        self.record_rpc(started, result.is_err());
        result
    }

    async fn delete_edge(
        &self,
        request: Request<DeleteEdgeRequest>,
    ) -> Result<Response<DeleteEdgeResponse>, Status> {
        let started = Instant::now();
        let result = self.delete_edge_inner(request).await;
        self.record_rpc(started, result.is_err());
        result
    }

    type TraverseStream = ReceiverStream<Result<Vertex, Status>>;

    async fn traverse(
        &self,
        request: Request<TraverseRequest>,
    ) -> Result<Response<Self::TraverseStream>, Status> {
        let started = Instant::now();
        let response = self.traverse_inner(request);
        self.record_rpc(started, false);
        Ok(response)
    }

    async fn vector_search(
        &self,
        request: Request<VectorSearchRequest>,
    ) -> Result<Response<VectorSearchResponse>, Status> {
        let started = Instant::now();
        let result = self.vector_search_inner(request);
        self.record_rpc(started, result.is_err());
        result
    }

    async fn batch_query(
        &self,
        request: Request<BatchQueryRequest>,
    ) -> Result<Response<BatchQueryResponse>, Status> {
        let started = Instant::now();
        let result = self.batch_query_inner(request).await;
        self.record_rpc(started, result.is_err());
        result
    }

    async fn aggregate(
        &self,
        request: Request<AggregateRequest>,
    ) -> Result<Response<AggregateResponse>, Status> {
        let started = Instant::now();
        let result = self.aggregate_inner(request);
        self.record_rpc(started, result.is_err());
        result
    }

    async fn traverse_paginated(
        &self,
        request: Request<TraversePaginatedRequest>,
    ) -> Result<Response<TraversePaginatedResponse>, Status> {
        let started = Instant::now();
        let result = self.traverse_paginated_inner(request);
        self.record_rpc(started, result.is_err());
        result
    }

    async fn knn_paginated(
        &self,
        request: Request<KnnPaginatedRequest>,
    ) -> Result<Response<KnnPaginatedResponse>, Status> {
        let started = Instant::now();
        let result = self.knn_paginated_inner(request);
        self.record_rpc(started, result.is_err());
        result
    }

    async fn begin_tx(
        &self,
        request: Request<BeginTxRequest>,
    ) -> Result<Response<BeginTxResponse>, Status> {
        let started = Instant::now();
        let result = self.begin_tx_inner(request);
        self.record_rpc(started, result.is_err());
        result
    }

    async fn commit_tx(
        &self,
        request: Request<CommitTxRequest>,
    ) -> Result<Response<CommitTxResponse>, Status> {
        let started = Instant::now();
        let result = self.commit_tx_inner(request).await;
        self.record_rpc(started, result.is_err());
        result
    }

    async fn abort_tx(
        &self,
        request: Request<AbortTxRequest>,
    ) -> Result<Response<AbortTxResponse>, Status> {
        let started = Instant::now();
        let result = self.abort_tx_inner(request);
        self.record_rpc(started, result.is_err());
        result
    }
}

// Inner bodies share the `Status` error shape; boxing would churn
// allocations without shrinking the wire-level error surface.
#[allow(clippy::result_large_err)]
impl RhizomeServiceState {
    async fn create_vertex_inner(
        &self,
        request: Request<CreateVertexRequest>,
    ) -> Result<Response<VertexResponse>, Status> {
        let req = request.into_inner();
        let vertex = req
            .vertex
            .ok_or_else(|| Status::invalid_argument("CreateVertexRequest missing vertex"))?;

        // tx-bound CreateVertex buffers the put in the
        // session's `Transaction`; the actual `WriteCommand` /
        // `raft.propose` happens at `CommitTx`. The
        // proto's `idempotency_key` is intentionally ignored on the
        // tx path - idempotency is a per-RPC dedup primitive and a
        // tx commit doesn't have a single request-id semantically.
        // Per-tx idempotency (WriteCommand-level dedup keyed by
        // `tx_id`) is left as a future extension.
        if let Some(handle) = req.tx {
            let tx_id = TxId(handle.tx_id);
            let v = vertex.clone();
            self.tx_registry
                .with_tx(tx_id, |tx| tx.put_vertex(v))
                .map_err(registry_error_to_status)?
                .map_err(|e| tx_error_to_status(tx_id.0, e))?;
            return Ok(Response::new(VertexResponse {
                vertex: Some(vertex),
            }));
        }

        // Thread `idempotency_key` from the proto into
        // the WriteCommand so a retried RPC short-circuits in the
        // state machine instead of producing a duplicate row.
        self.propose_ops_with_idempotency(
            vec![Op {
                kind: Some(Kind::PutVertex(vertex.clone())),
            }],
            req.idempotency_key,
        )
        .await?;
        Ok(Response::new(VertexResponse {
            vertex: Some(vertex),
        }))
    }

    async fn delete_vertex_inner(
        &self,
        request: Request<DeleteVertexRequest>,
    ) -> Result<Response<DeleteVertexResponse>, Status> {
        let req = request.into_inner();

        // full tx-bound DeleteVertex - covers all four
        // combos of (purge: bool) x (mode: Cascade|Restrict) by
        // routing through the appropriate `Transaction` method
        // (`delete_vertex` / `soft_delete_vertex`) and, for
        // Restrict mode, calling `has_incident_edges` against the
        // engine + the tx's buffered edge writes.
        if let Some(handle) = req.tx {
            let mode = DeleteMode::try_from(req.mode).unwrap_or(DeleteMode::Unspecified);
            let cascade = !matches!(mode, DeleteMode::Restrict);
            let tx_id = TxId(handle.tx_id);
            let id = req.id;
            let purge = req.purge;
            let now = self.truetime.now().midpoint();
            let expires_at_ms = now.saturating_add(self.soft_delete_ttl_ms);
            let engine = self.engine.clone();
            let result: Result<Result<(), TxError>, _> = self.tx_registry.with_tx(tx_id, |tx| {
                if !cascade {
                    // Restrict mode refuses if any incident edges exist (live
                    // + tx's buffered adjustments). Surface as ConstraintViolation
                    // so the gRPC mapper produces FailedPrecondition cleanly
                    // (the earlier code relied on a string-match hack).
                    if tx.has_incident_edges(&engine, id)? {
                        return Err(TxError::ConstraintViolation(format!(
                            "vertex {id} has incident edges; \
                                 retry with DeleteMode::CASCADE"
                        )));
                    }
                }
                if purge {
                    tx.delete_vertex(id, cascade)
                } else {
                    tx.soft_delete_vertex(id, cascade, now, expires_at_ms)
                }
            });
            result
                .map_err(registry_error_to_status)?
                .map_err(|e| tx_error_to_status(tx_id.0, e))?;
            return Ok(Response::new(DeleteVertexResponse { deleted: true }));
        }

        let cascade = match DeleteMode::try_from(req.mode).unwrap_or(DeleteMode::Unspecified) {
            DeleteMode::Cascade | DeleteMode::Unspecified => true,
            DeleteMode::Restrict => {
                // refuse if there are any incident edges
                // visible at request entry. The check goes through
                // CF_MVCC_EDGES at a fresh `TrueTime` midpoint, not
                // the live mirror - this avoids races where a
                // concurrent writer's soft-delete tombstone hides
                // an edge from the live CF before the cascade has
                // a chance to see it.
                let snapshot_hlc = autocommit_snapshot_hlc(self.truetime.as_ref());
                let out = bedrock::mvcc::scan_out_edges_at(&self.engine, req.id, snapshot_hlc)
                    .map_err(|e| Status::internal(format!("scan_out_edges_at: {e}")))?;
                let incoming = bedrock::mvcc::scan_in_edges_at(&self.engine, req.id, snapshot_hlc)
                    .map_err(|e| Status::internal(format!("scan_in_edges_at: {e}")))?;
                if !out.is_empty() || !incoming.is_empty() {
                    return Err(Status::failed_precondition(
                        "vertex has incident edges; retry with DELETE_MODE_CASCADE",
                    ));
                }
                false
            }
        };
        // Default delete is recoverable: we issue a
        // `SoftDeleteVertex` op stamped with the proposer's
        // wall clock + soft_delete TTL. `purge = true` falls back to
        // hard `DeleteVertex` (no tombstone), reserved for compliance
        // / shredding flows.
        let op = if req.purge {
            Op {
                kind: Some(Kind::DeleteVertex(VertexDelete {
                    id: req.id,
                    cascade,
                })),
            }
        } else {
            let now = self.truetime.now().midpoint();
            Op {
                kind: Some(Kind::SoftDeleteVertex(SoftDeleteVertex {
                    id: req.id,
                    cascade,
                    deleted_at_ms: now,
                    expires_at_ms: now.saturating_add(self.soft_delete_ttl_ms),
                })),
            }
        };
        // Dedupe retries.
        self.propose_ops_with_idempotency(vec![op], req.idempotency_key)
            .await?;
        Ok(Response::new(DeleteVertexResponse { deleted: true }))
    }

    async fn create_edge_inner(
        &self,
        request: Request<CreateEdgeRequest>,
    ) -> Result<Response<EdgeResponse>, Status> {
        let req = request.into_inner();
        let edge = req
            .edge
            .ok_or_else(|| Status::invalid_argument("CreateEdgeRequest missing edge"))?;

        // tx-bound CreateEdge - buffer the put on the
        // session's `Transaction`; the actual `WriteCommand` /
        // `raft.propose` happens at CommitTx. Idempotency key
        // ignored on the tx path for the same reason as
        // create_vertex_inner (per-RPC dedup vs per-WriteCommand
        // dedup).
        if let Some(handle) = req.tx {
            let tx_id = TxId(handle.tx_id);
            let e = edge.clone();
            self.tx_registry
                .with_tx(tx_id, |tx| tx.put_edge(e))
                .map_err(registry_error_to_status)?
                .map_err(|e| tx_error_to_status(tx_id.0, e))?;
            return Ok(Response::new(EdgeResponse { edge: Some(edge) }));
        }

        // Same idempotency thread-through as create_vertex.
        self.propose_ops_with_idempotency(
            vec![Op {
                kind: Some(Kind::PutEdge(edge.clone())),
            }],
            req.idempotency_key,
        )
        .await?;
        Ok(Response::new(EdgeResponse { edge: Some(edge) }))
    }

    async fn delete_edge_inner(
        &self,
        request: Request<DeleteEdgeRequest>,
    ) -> Result<Response<DeleteEdgeResponse>, Status> {
        let req = request.into_inner();

        // tx-bound DeleteEdge - buffers on the session's
        // `Transaction`. Edges have no `Restrict` mode (no
        // dependants by definition), so the routing is just
        // (purge ? hard : soft). Timestamps stamped here so apply
        // is deterministic across replicas.
        if let Some(handle) = req.tx {
            let tx_id = TxId(handle.tx_id);
            let from = req.from;
            let to = req.to;
            let edge_type = req.edge_type;
            let purge = req.purge;
            let now = self.truetime.now().midpoint();
            let expires_at_ms = now.saturating_add(self.soft_delete_ttl_ms);
            self.tx_registry
                .with_tx(tx_id, |tx| {
                    if purge {
                        tx.delete_edge(from, &edge_type, to)
                    } else {
                        tx.soft_delete_edge(from, &edge_type, to, now, expires_at_ms)
                    }
                })
                .map_err(registry_error_to_status)?
                .map_err(|e| tx_error_to_status(tx_id.0, e))?;
            return Ok(Response::new(DeleteEdgeResponse { deleted: true }));
        }

        // Default edge delete is recoverable; `purge = true`
        // switches to hard delete.
        let op = if req.purge {
            Op {
                kind: Some(Kind::DeleteEdge(EdgeDelete {
                    from: req.from,
                    to: req.to,
                    edge_type: req.edge_type,
                })),
            }
        } else {
            let now = self.truetime.now().midpoint();
            Op {
                kind: Some(Kind::SoftDeleteEdge(SoftDeleteEdge {
                    from: req.from,
                    to: req.to,
                    edge_type: req.edge_type,
                    deleted_at_ms: now,
                    expires_at_ms: now.saturating_add(self.soft_delete_ttl_ms),
                })),
            }
        };
        self.propose_ops_with_idempotency(vec![op], req.idempotency_key)
            .await?;
        Ok(Response::new(DeleteEdgeResponse { deleted: true }))
    }

    /// Bring back a vertex that was soft-deleted within
    /// `soft_delete.ttl_ms`. Stamped with proposer-side `TrueTime` so
    /// every replica makes the same expiry-vs-now decision. Empty
    /// `vertex` in the response means "no live tombstone" - either
    /// already restored, never deleted, or the TTL window expired.
    async fn restore_vertex_inner(
        &self,
        request: Request<RestoreVertexRequest>,
    ) -> Result<Response<RestoreVertexResponse>, Status> {
        let req = request.into_inner();
        let now = self.truetime.now().midpoint();

        // tx-bound restore. Buffer the intent on the
        // `Transaction`; SM apply at commit-time decides if there
        // is a live tombstone to roll back. Response carries
        // `vertex: None` because the restored payload is only
        // visible after `CommitTx`. Subsequent `GetVertex(tx)` in
        // the same session will fall through to MVCC at start_ts
        // (Restore-buffered does not synthesise a payload).
        if let Some(handle) = req.tx {
            let tx_id = TxId(handle.tx_id);
            let id = req.id;
            self.tx_registry
                .with_tx(tx_id, |tx| tx.restore_vertex(id, now, now))
                .map_err(registry_error_to_status)?
                .map_err(|e| tx_error_to_status(tx_id.0, e))?;
            return Ok(Response::new(RestoreVertexResponse { vertex: None }));
        }

        let op = Op {
            kind: Some(Kind::RestoreVertex(RestoreVertexOp {
                id: req.id,
                restore_at_ms: now,
                expiry_check_ms: now,
            })),
        };
        let echo = self
            .propose_ops_with_idempotency(vec![op], req.idempotency_key)
            .await?;
        // Empty echo == idempotent replay short-circuit
        // - leave `vertex` empty too, the response shape is the same
        // as "no tombstone".
        let resp = if echo.is_empty() {
            RestoreVertexResponse { vertex: None }
        } else {
            RestoreVertexResponse::decode(echo.as_slice())
                .map_err(|e| Status::internal(format!("decode RestoreVertexResponse: {e}")))?
        };
        Ok(Response::new(resp))
    }

    /// Edge counterpart to `restore_vertex`.
    async fn restore_edge_inner(
        &self,
        request: Request<RestoreEdgeRequest>,
    ) -> Result<Response<RestoreEdgeResponse>, Status> {
        let req = request.into_inner();
        let now = self.truetime.now().midpoint();

        // tx-bound restore. Buffer the intent on the
        // `Transaction`; SM apply at commit-time decides if there
        // is a live tombstone to roll back. Response carries
        // `edge: None` because the restored payload is only
        // visible after `CommitTx`. RYW within the same tx surfaces
        // the pre-tombstone Edge through `Transaction::get_edge`
        //.
        if let Some(handle) = req.tx {
            let tx_id = TxId(handle.tx_id);
            let from = req.from;
            let to = req.to;
            let edge_type = req.edge_type;
            self.tx_registry
                .with_tx(tx_id, |tx| tx.restore_edge(from, &edge_type, to, now, now))
                .map_err(registry_error_to_status)?
                .map_err(|e| tx_error_to_status(tx_id.0, e))?;
            return Ok(Response::new(RestoreEdgeResponse { edge: None }));
        }

        let op = Op {
            kind: Some(Kind::RestoreEdge(RestoreEdgeOp {
                from: req.from,
                to: req.to,
                edge_type: req.edge_type,
                restore_at_ms: now,
                expiry_check_ms: now,
            })),
        };
        let echo = self
            .propose_ops_with_idempotency(vec![op], req.idempotency_key)
            .await?;
        let resp = if echo.is_empty() {
            RestoreEdgeResponse { edge: None }
        } else {
            RestoreEdgeResponse::decode(echo.as_slice())
                .map_err(|e| Status::internal(format!("decode RestoreEdgeResponse: {e}")))?
        };
        Ok(Response::new(resp))
    }

    #[allow(
        clippy::too_many_lines,
        reason = "split between predicate-validation, spec build, blocking BFS dispatch, and \
                  client-disconnect watcher inflates line count; folding any one out hides \
                  control flow"
    )]
    fn traverse_inner(
        &self,
        request: Request<TraverseRequest>,
    ) -> Response<<Self as Rhizome>::TraverseStream> {
        let req = request.into_inner();
        let direction = Direction::try_from(req.direction).unwrap_or(Direction::Unspecified);

        // Channel capacity: small - back-pressure the producer if the
        // client is slow. The full walk already fits in memory.
        // `out` carries one vertex (or terminal `Status`) per send.
        let (out, rx) = mpsc::channel::<Result<Vertex, Status>>(16);

        // Compile push-down predicates eagerly on the
        // async path so a malformed predicate is surfaced as a single
        // error on the stream instead of being burnt repeatedly in
        // the blocking BFS loop.
        let vertex_predicate = match req.vertex_predicate.as_ref().map(Predicate::from_proto) {
            Some(Ok(p)) => Some(p),
            Some(Err(e)) => {
                tokio::spawn(async move {
                    let _ = out
                        .send(Err(Status::invalid_argument(format!(
                            "vertex_predicate: {e}"
                        ))))
                        .await;
                });
                return Response::new(ReceiverStream::new(rx));
            }
            None => None,
        };
        let edge_predicate = match req.edge_predicate.as_ref().map(Predicate::from_proto) {
            Some(Ok(p)) => Some(p),
            Some(Err(e)) => {
                tokio::spawn(async move {
                    let _ = out
                        .send(Err(Status::invalid_argument(format!(
                            "edge_predicate: {e}"
                        ))))
                        .await;
                });
                return Response::new(ReceiverStream::new(rx));
            }
            None => None,
        };

        // Route through pathfinder's
        // `traverse_live_cancellable` (or tx-bound `traverse_cancellable`
        // for) so the BFS code lives in one place. The legacy
        // production semantics (skip start vertex from output, walk
        // through filtered intermediates, hard-cap results at 1000)
        // are preserved by the spec flags `include_start = false`,
        // `traverse_through_filtered_vertices = true`,
        // `max_results = TRAVERSE_HARD_CAP`.
        //
        // Cancellation: pathfinder checks the same `CancellationToken`
        // we expose to the `out.closed()` watcher below. Client-
        // disconnect fires the token, BFS exits at the next frontier
        // pop, the blocking task releases its worker thread.
        let cancel = CancellationToken::new();
        let engine = self.engine.clone();
        let edge_types = req.edge_types.clone();
        let path_direction = match direction {
            Direction::Out | Direction::Unspecified => PathDirection::Outgoing,
            Direction::In => PathDirection::Incoming,
            Direction::Both => PathDirection::Both,
        };
        let max_depth = usize::try_from(req.max_depth).unwrap_or(usize::MAX);
        let bfs_cancel = cancel.clone();
        // when the request carries a `TxHandle`, the BFS runs
        // through `TxRegistry::with_tx` so vertex reads are pinned to
        // the session's `start_ts` and recorded into the SSI conflict
        // graph (Serializable). The slot mutex is held for the
        // duration of the walk - concurrent CRUD on the same tx
        // serialises against this read, which is the intended
        // semantics of an interactive transaction.
        let tx_session = req.tx.as_ref().map(|h| TxId(h.tx_id));
        let tx_registry = tx_session.map(|_| self.tx_registry.clone());
        // autocommit traversal pins edge reads to a fresh
        // TrueTime midpoint, so a concurrent writer committing a new
        // edge mid-walk can't shift the visit order. Tx-bound path
        // pulls `start_ts` from inside `traverse_cancellable`, so
        // this Hlc is only consulted in the live branch below.
        let snapshot_hlc = autocommit_snapshot_hlc(self.truetime.as_ref());
        let local_shard = self.local_shard;
        // clone the truetime oracle into the blocking task so
        // `now_ms` for the lock probe's TTL check is sampled when the
        // walk actually starts, not when the request was queued. A
        // backed-up rayon pool would otherwise feed the probe a stale
        // midpoint and false-positive `Pending` on a long-since-expired
        // primary.
        let truetime_for_walk = self.truetime.clone();
        let mut bfs_handle = tokio::task::spawn_blocking(move || -> Result<Vec<Vertex>, Status> {
            let mut spec = TraversalSpec::new(req.start)
                .direction(path_direction)
                .max_depth(max_depth)
                .include_start(false)
                .traverse_through_filtered_vertices(true)
                .max_results(TRAVERSE_HARD_CAP);
            if let Some(p) = vertex_predicate {
                spec = spec.vertex_predicate(p);
            }
            if let Some(p) = edge_predicate {
                spec = spec.edge_predicate(p);
            }
            if !edge_types.is_empty() {
                let allowed: HashSet<String> = edge_types.iter().cloned().collect();
                spec = spec.edge_filter(move |e| allowed.contains(&e.edge_type));
            }
            // tx-bound traversal needs a `LockResolver` so
            // each `tx.get_vertex` lookup probes `CF_LOCK` and rolls
            // orphan 2PC writes forward / back. Constructed inside the
            // blocking task because `LocalPrimaryProbe<'_>` borrows the
            // engine; `now_ms` is sampled here too - a stale midpoint
            // captured before the task was scheduled would race the
            // probe's TTL check.
            let probe = LocalPrimaryProbe::new(&engine, local_shard);
            let resolver = LockResolver::new(&engine, probe);
            let now_ms = truetime_for_walk.now().midpoint();
            let walk_result = match (tx_session, tx_registry) {
                (Some(tx_id), Some(registry)) => registry
                    .with_tx(tx_id, |tx| {
                        traverse_cancellable(tx, &engine, &resolver, now_ms, &spec, &bfs_cancel)
                    })
                    .map_err(registry_error_to_status)?,
                _ => traverse_live_cancellable(&engine, &spec, snapshot_hlc, &bfs_cancel),
            };
            walk_result.map_err(|e| match e {
                PathError::Cancelled(_) => Status::cancelled("traverse cancelled"),
                other => Status::internal(format!("traverse: {other}")),
            })
        });

        tokio::spawn(async move {
            tokio::select! {
                bfs_result = &mut bfs_handle => {
                    let vertices = match bfs_result {
                        Ok(Ok(vs)) => vs,
                        Ok(Err(status)) => {
                            let _ = out.send(Err(status)).await;
                            return;
                        }
                        Err(e) => {
                            let _ = out
                                .send(Err(Status::internal(format!("traverse join: {e}"))))
                                .await;
                            return;
                        }
                    };
                    for v in vertices {
                        if out.send(Ok(v)).await.is_err() {
                            break;
                        }
                    }
                }
                () = out.closed() => {
                    // Client dropped the receiver mid-walk. Fire the
                    // token so the blocking BFS can exit at its next
                    // frontier check, then join it so the blocking
                    // worker thread is released.
                    cancel.cancel();
                    let _ = bfs_handle.await;
                }
            }
        });
        Response::new(ReceiverStream::new(rx))
    }

    /// Snapshot read of a vertex. Without a `tx` handle this is a live
    /// read from `CF_VERTICES` (autocommit fast path). With a `tx`
    /// handle we route through [`TxRegistry::with_tx`] so the read is
    /// pinned to the session's `start_ts`, picks up read-your-writes
    /// from the tx's buffer, and records the read key into the SSI
    /// conflict-graph when the session was opened at
    /// `IsolationLevel::Serializable` - mirroring the semantics
    /// `Transaction::get_vertex` enforces for direct-API readers.
    ///
    /// `at_snapshot` is currently not observable: with a `tx` handle
    /// the read always uses the tx's `start_ts`. Honouring
    /// `at_snapshot=false` (`ReadCommitted` "latest") while still
    /// crediting the read to the tx's read-set lands with once
    /// buffered writes exist - otherwise the two branches are
    /// indistinguishable.
    ///
    /// When `as_of_hlc` is set (and `tx` is not), the read goes
    /// through `engine.get_vertex_as_of(id, ts)` - the MVCC version
    /// visible at the supplied HLC. This is the gRPC surface for
    /// time-travel reads. `tx` and `as_of_hlc` are mutually
    /// exclusive.
    fn get_vertex_inner(&self, req: GetVertexRequest) -> Result<Option<Vertex>, Status> {
        if req.tx.is_some() && req.as_of_hlc.is_some() {
            return Err(Status::invalid_argument(
                "GetVertexRequest: `tx` and `as_of_hlc` are mutually exclusive",
            ));
        }
        if let Some(as_of) = req.as_of_hlc {
            let hlc = Hlc::new(as_of.physical, as_of.logical);
            return self
                .engine
                .get_vertex_as_of(req.id, hlc)
                .map_err(|e| Status::internal(format!("get_vertex_as_of: {e}")));
        }
        let Some(handle) = req.tx else {
            return self
                .engine
                .get_vertex(req.id)
                .map_err(|e| Status::internal(format!("get_vertex: {e}")));
        };
        let tx_id = TxId(handle.tx_id);
        let (resolver, now_ms) = self.build_resolver();
        let got = self
            .tx_registry
            .with_tx(tx_id, |tx| {
                tx.get_vertex(&self.engine, &resolver, req.id, now_ms)
            })
            .map_err(registry_error_to_status)?;
        got.map_err(|e| tx_error_to_status(tx_id.0, e))
    }

    fn begin_tx_inner(
        &self,
        request: Request<BeginTxRequest>,
    ) -> Result<Response<BeginTxResponse>, Status> {
        let req = request.into_inner();
        let level = self.resolve_isolation(req.isolation)?;
        let handle = self.tx_registry.begin(level);
        Ok(Response::new(BeginTxResponse {
            tx: Some(TxHandle {
                tx_id: handle.tx_id.0,
                start_ts: Some(ProtoHlc {
                    physical: handle.start_ts.physical,
                    logical: handle.start_ts.logical,
                }),
            }),
        }))
    }

    async fn commit_tx_inner(
        &self,
        request: Request<CommitTxRequest>,
    ) -> Result<Response<CommitTxResponse>, Status> {
        let id = require_tx_id(request.into_inner().tx.as_ref())?;
        let commit_ts = self
            .tx_registry
            .commit(id)
            .await
            .map_err(registry_error_to_status)?;
        Ok(Response::new(CommitTxResponse {
            commit_ts: Some(ProtoHlc {
                physical: commit_ts.physical,
                logical: commit_ts.logical,
            }),
        }))
    }

    fn abort_tx_inner(
        &self,
        request: Request<AbortTxRequest>,
    ) -> Result<Response<AbortTxResponse>, Status> {
        let id = require_tx_id(request.into_inner().tx.as_ref())?;
        self.tx_registry
            .abort(id)
            .map_err(registry_error_to_status)?;
        Ok(Response::new(AbortTxResponse {}))
    }

    /// Map the proto `IsolationLevel` on a `BeginTxRequest` into the
    /// internal enum, applying [`default_isolation`] when the wire
    /// value is `UNSPECIFIED`. Rejects values that don't correspond
    /// to a known level with `InvalidArgument`.
    ///
    /// [`default_isolation`]: Self::default_isolation
    fn resolve_isolation(&self, raw: i32) -> Result<IsolationLevel, Status> {
        let proto = ProtoIsolationLevel::try_from(raw)
            .map_err(|_| Status::invalid_argument(format!("unknown isolation level code {raw}")))?;
        Ok(match proto {
            ProtoIsolationLevel::Unspecified => self.default_isolation,
            ProtoIsolationLevel::ReadCommitted => IsolationLevel::ReadCommitted,
            ProtoIsolationLevel::Snapshot => IsolationLevel::Snapshot,
            ProtoIsolationLevel::Serializable => IsolationLevel::Serializable,
        })
    }

    fn vector_search_inner(
        &self,
        request: Request<VectorSearchRequest>,
    ) -> Result<Response<VectorSearchResponse>, Status> {
        let req = request.into_inner();
        self.exec_vector_search(req).map(Response::new)
    }

    /// Pure sync vector-search executor shared between the unary RPC
    /// and batch sub-queries - keeps the storage reads in one place.
    ///
    /// Routes through `pathfinder_pete::vector::knn_cancellable`
    /// rather than `engine.knn` directly so the query layer's cancel
    /// and spec wiring (see `pathfinder_pete::vector`) applies
    /// uniformly. Non-fired `CancellationToken` matches the
    /// fail-fast shape; stream-based callers can wire their own.
    fn exec_vector_search(&self, req: VectorSearchRequest) -> Result<VectorSearchResponse, Status> {
        let query = req
            .query
            .ok_or_else(|| Status::invalid_argument("VectorSearchRequest missing query"))?;
        let k = usize::try_from(req.k).unwrap_or(0);
        let cancel = CancellationToken::new();
        let hits: Vec<KnnHit> = knn_cancellable(&self.engine, &query.components, k, &cancel)
            .map_err(|e| match e {
                pathfinder_pete::PathError::InvalidQuery(m) => Status::invalid_argument(m),
                other => Status::internal(format!("knn: {other}")),
            })?;
        // Optional `vertex_type` filter is applied after the scan - the
        // vertex type lives in `CF_VERTICES`, not alongside the vector,
        // so we need a small lookup per hit. Empty string = no filter.
        let mut results = Vec::with_capacity(hits.len());
        for hit in hits {
            if !req.vertex_type.is_empty() {
                match self
                    .engine
                    .get_vertex(hit.id)
                    .map_err(|e| Status::internal(format!("get_vertex: {e}")))?
                {
                    Some(v) if v.vertex_type == req.vertex_type => {}
                    _ => continue,
                }
            }
            results.push(VectorSearchResult {
                vertex_id: hit.id,
                score: hit.distance,
            });
        }
        Ok(VectorSearchResponse { results })
    }

    /// Fan-out N independent reads in one RPC.
    ///
    /// Each sub-query runs on the blocking pool; concurrency is bounded
    /// by a `Semaphore` sized from `req.max_parallelism` (clamped to
    /// `[1, BATCH_QUERY_MAX_PARALLELISM]`). Per-item failures surface
    /// as `BatchQueryError` inside the same response - the batch RPC
    /// itself only fails on validation (`InvalidArgument`) or a fully
    /// broken runtime (`Internal`).
    ///
    /// Result order is completion order, **not** input order - callers
    /// correlate by `id`. Input order preservation would serialise the
    /// fan-out and defeat the purpose.
    async fn batch_query_inner(
        &self,
        request: Request<BatchQueryRequest>,
    ) -> Result<Response<BatchQueryResponse>, Status> {
        let req = request.into_inner();
        if req.queries.is_empty() {
            return Err(Status::invalid_argument("batch is empty"));
        }
        if req.queries.len() > BATCH_QUERY_MAX_ITEMS {
            return Err(Status::invalid_argument(format!(
                "batch has {} items, max is {BATCH_QUERY_MAX_ITEMS}",
                req.queries.len()
            )));
        }
        let parallelism = resolve_parallelism(req.max_parallelism);

        let semaphore = Arc::new(Semaphore::new(parallelism));
        let mut set: JoinSet<BatchQueryItemResult> = JoinSet::new();
        for item in req.queries {
            let sem = semaphore.clone();
            let state = self.clone();
            set.spawn(async move {
                // `acquire_owned` is the standard way to keep a permit
                // alive across an `await` without tying it to &self.
                // Semaphore is never closed, so `.expect` is safe.
                let _permit = sem.acquire_owned().await.expect("batch semaphore closed");
                let id = item.id.clone();
                match tokio::task::spawn_blocking(move || state.exec_batch_item_sync(item)).await {
                    Ok(r) => r,
                    Err(join_err) => BatchQueryItemResult {
                        id,
                        result: Some(batch_query_item_result::Result::Error(BatchQueryError {
                            code: Code::Internal as i32,
                            message: format!("batch join: {join_err}"),
                        })),
                    },
                }
            });
        }

        let mut results = Vec::with_capacity(set.len());
        while let Some(join) = set.join_next().await {
            match join {
                Ok(item) => results.push(item),
                Err(e) => {
                    // Outer join failure (e.g. runtime shutdown). We
                    // can't recover an id - surface as an anonymous
                    // error so the batch response is still well-formed.
                    results.push(BatchQueryItemResult {
                        id: String::new(),
                        result: Some(batch_query_item_result::Result::Error(BatchQueryError {
                            code: Code::Internal as i32,
                            message: format!("batch join outer: {e}"),
                        })),
                    });
                }
            }
        }
        Ok(Response::new(BatchQueryResponse { results }))
    }

    /// Sync dispatch for a single batch item. Runs inside
    /// `spawn_blocking` - must not call `.await` on anything.
    fn exec_batch_item_sync(&self, item: BatchQueryItem) -> BatchQueryItemResult {
        let id = item.id;
        let Some(query) = item.query else {
            return item_error(id, Code::InvalidArgument, "batch item missing query oneof");
        };
        match query {
            batch_query_item::Query::GetVertex(req) => match self.get_vertex_inner(req) {
                Ok(vertex) => BatchQueryItemResult {
                    id,
                    result: Some(batch_query_item_result::Result::Vertex(VertexResponse {
                        vertex,
                    })),
                },
                Err(status) => item_error_from_status(id, &status),
            },
            batch_query_item::Query::VectorSearch(req) => match self.exec_vector_search(req) {
                Ok(resp) => BatchQueryItemResult {
                    id,
                    result: Some(batch_query_item_result::Result::VectorSearch(resp)),
                },
                Err(status) => item_error_from_status(id, &status),
            },
            batch_query_item::Query::Traverse(req) => match self.exec_traverse_collected(&req) {
                Ok(resp) => BatchQueryItemResult {
                    id,
                    result: Some(batch_query_item_result::Result::Traverse(resp)),
                },
                Err(status) => item_error_from_status(id, &status),
            },
        }
    }

    /// Collected (non-streaming) Traverse - used by batch. Compiles
    /// the predicate push-down AST once, then runs the same pathfinder
    /// BFS as `traverse_inner` with a never-fired cancel token (batch-
    /// level cancellation maps to the outer RPC deadline / client-
    /// disconnect, not per-item).
    fn exec_traverse_collected(&self, req: &TraverseRequest) -> Result<TraverseCollected, Status> {
        let direction = Direction::try_from(req.direction).unwrap_or(Direction::Unspecified);
        let vertex_predicate = req
            .vertex_predicate
            .as_ref()
            .map(Predicate::from_proto)
            .transpose()
            .map_err(|e| Status::invalid_argument(format!("vertex_predicate: {e}")))?;
        let edge_predicate = req
            .edge_predicate
            .as_ref()
            .map(Predicate::from_proto)
            .transpose()
            .map_err(|e| Status::invalid_argument(format!("edge_predicate: {e}")))?;
        let path_direction = match direction {
            Direction::Out | Direction::Unspecified => PathDirection::Outgoing,
            Direction::In => PathDirection::Incoming,
            Direction::Both => PathDirection::Both,
        };
        let max_depth = usize::try_from(req.max_depth).unwrap_or(usize::MAX);
        let mut spec = TraversalSpec::new(req.start)
            .direction(path_direction)
            .max_depth(max_depth)
            .include_start(false)
            .traverse_through_filtered_vertices(true)
            .max_results(TRAVERSE_HARD_CAP);
        if let Some(p) = vertex_predicate {
            spec = spec.vertex_predicate(p);
        }
        if let Some(p) = edge_predicate {
            spec = spec.edge_predicate(p);
        }
        if !req.edge_types.is_empty() {
            let allowed: HashSet<String> = req.edge_types.iter().cloned().collect();
            spec = spec.edge_filter(move |e| allowed.contains(&e.edge_type));
        }
        let cancel = CancellationToken::new();
        let snapshot_hlc = autocommit_snapshot_hlc(self.truetime.as_ref());
        let vertices = traverse_live_cancellable(&self.engine, &spec, snapshot_hlc, &cancel)
            .map_err(|e| match e {
                PathError::Cancelled(_) => Status::cancelled("traverse cancelled"),
                other => Status::internal(format!("traverse: {other}")),
            })?;
        Ok(TraverseCollected { vertices })
    }

    /// Aggregate over a traversal source.
    ///
    /// Runs the same `traverse_live_cancellable` BFS as
    /// `Rhizome.Traverse` (production semantics: skip the start
    /// vertex, walk through filtered intermediates, hard-cap at
    /// 1000 results) and feeds the visited vertices into
    /// `pathfinder_pete::aggregate::aggregate`. The library is pure
    /// - it doesn't touch storage - so cancellation is the same
    /// token used by traverse: client disconnect / deadline kills
    /// the BFS, the aggregation pipeline never gets to run.
    ///
    /// when `tx` is set, the BFS phase routes through
    /// `TxRegistry::with_tx` and uses the tx-bound
    /// `pathfinder_pete::traversal::traverse_cancellable` so vertex
    /// reads are pinned to `tx.start_ts` and recorded in the SSI
    /// conflict-graph. When `tx` is unset, the live fast path is
    /// retained.
    #[allow(clippy::result_large_err)]
    fn aggregate_inner(
        &self,
        request: Request<AggregateRequest>,
    ) -> Result<Response<AggregateResponse>, Status> {
        let req = request.into_inner();
        if req.aggregators.is_empty() {
            return Err(Status::invalid_argument("aggregators must not be empty"));
        }
        let source = req
            .source
            .ok_or_else(|| Status::invalid_argument("aggregate: missing source"))?;
        let aggregators = req
            .aggregators
            .iter()
            .map(aggregator_from_proto)
            .collect::<Result<Vec<_>, _>>()
            .map_err(Status::invalid_argument)?;

        let direction = Direction::try_from(source.direction).unwrap_or(Direction::Unspecified);
        let vertex_predicate = source
            .vertex_predicate
            .as_ref()
            .map(Predicate::from_proto)
            .transpose()
            .map_err(|e| Status::invalid_argument(format!("vertex_predicate: {e}")))?;
        let edge_predicate = source
            .edge_predicate
            .as_ref()
            .map(Predicate::from_proto)
            .transpose()
            .map_err(|e| Status::invalid_argument(format!("edge_predicate: {e}")))?;
        let path_direction = match direction {
            Direction::Out | Direction::Unspecified => PathDirection::Outgoing,
            Direction::In => PathDirection::Incoming,
            Direction::Both => PathDirection::Both,
        };
        let max_depth = usize::try_from(source.max_depth).unwrap_or(usize::MAX);
        let mut spec = TraversalSpec::new(source.start)
            .direction(path_direction)
            .max_depth(max_depth)
            .include_start(false)
            .traverse_through_filtered_vertices(true)
            .max_results(TRAVERSE_HARD_CAP);
        if let Some(p) = vertex_predicate {
            spec = spec.vertex_predicate(p);
        }
        if let Some(p) = edge_predicate {
            spec = spec.edge_predicate(p);
        }
        if !source.edge_types.is_empty() {
            let allowed: HashSet<String> = source.edge_types.iter().cloned().collect();
            spec = spec.edge_filter(move |e| allowed.contains(&e.edge_type));
        }
        let cancel = CancellationToken::new();
        let snapshot_hlc = autocommit_snapshot_hlc(self.truetime.as_ref());
        let vertices = match req.tx.as_ref() {
            Some(handle) => {
                let tx_id = TxId(handle.tx_id);
                let (resolver, now_ms) = self.build_resolver();
                self.tx_registry
                    .with_tx(tx_id, |tx| {
                        traverse_cancellable(tx, &self.engine, &resolver, now_ms, &spec, &cancel)
                    })
                    .map_err(registry_error_to_status)?
            }
            None => traverse_live_cancellable(&self.engine, &spec, snapshot_hlc, &cancel),
        }
        .map_err(|e| match e {
            PathError::Cancelled(_) => Status::cancelled("aggregate: traverse cancelled"),
            other => Status::internal(format!("aggregate: traverse: {other}")),
        })?;

        let mut agg_spec = AggregateSpec::new();
        for op in aggregators {
            agg_spec = agg_spec.op(op);
        }
        if !req.group_by.is_empty() {
            agg_spec = agg_spec.group_by(req.group_by);
        }
        let result = run_aggregate(vertices.iter(), &agg_spec).map_err(|e| match e {
            PathError::InvalidQuery(m) => Status::invalid_argument(m),
            other => Status::internal(format!("aggregate: {other}")),
        })?;

        let rows = result
            .rows
            .into_iter()
            .map(|row| AggregateRow {
                key: row.key.map(agg_value_to_proto),
                values: row.values.into_iter().map(agg_value_to_proto).collect(),
            })
            .collect();
        Ok(Response::new(AggregateResponse { rows }))
    }

    /// Cursor pagination over a `Traverse` source.
    ///
    /// Two execution modes:
    ///
    /// 1. **Interactive (`req.tx` set,).** The walk runs
    ///    inside the caller's existing transaction via
    ///    `TxRegistry::with_tx` - vertex reads are pinned to the
    ///    session's `start_ts`, recorded in the SSI graph for
    ///    Serializable, and visible to subsequent reads on the same
    ///    handle. Cursor's embedded snapshot must equal the tx's
    ///    `start_ts` on page N+1 (pathfinder enforces - drift ->
    ///    `InvalidArgument`).
    /// 2. **Ephemeral (`req.tx` unset).** Page 1 opens
    ///    `TxManager::begin()`, page N+1 reopens via
    ///    `TxManager::begin_at(cursor.snapshot())`. The ephemeral tx
    ///    is aborted before the handler returns - no `active` slot
    ///    leaks across pages.
    ///
    /// Errors map cleanly to gRPC codes:
    /// - `limit == 0`, malformed cursor, kind-mismatch, snapshot
    ///   drift -> `InvalidArgument`;
    /// - unknown `tx_id` (interactive mode) -> `NotFound`;
    /// - cancel-token fired (client disconnect / deadline) ->
    ///   `Cancelled`;
    /// - everything else -> `Internal`.
    #[allow(clippy::result_large_err, clippy::too_many_lines)]
    fn traverse_paginated_inner(
        &self,
        request: Request<TraversePaginatedRequest>,
    ) -> Result<Response<TraversePaginatedResponse>, Status> {
        let req = request.into_inner();
        let source = req
            .source
            .ok_or_else(|| Status::invalid_argument("traverse_paginated: missing source"))?;
        let limit = usize::try_from(req.limit)
            .map_err(|_| Status::invalid_argument("limit overflows usize"))?;

        let cursor = if req.page_token.is_empty() {
            None
        } else {
            Some(
                Cursor::decode(&req.page_token)
                    .map_err(|e| Status::invalid_argument(format!("page_token: {e}")))?,
            )
        };

        let direction = Direction::try_from(source.direction).unwrap_or(Direction::Unspecified);
        let vertex_predicate = source
            .vertex_predicate
            .as_ref()
            .map(Predicate::from_proto)
            .transpose()
            .map_err(|e| Status::invalid_argument(format!("vertex_predicate: {e}")))?;
        let edge_predicate = source
            .edge_predicate
            .as_ref()
            .map(Predicate::from_proto)
            .transpose()
            .map_err(|e| Status::invalid_argument(format!("edge_predicate: {e}")))?;
        let path_direction = match direction {
            Direction::Out | Direction::Unspecified => PathDirection::Outgoing,
            Direction::In => PathDirection::Incoming,
            Direction::Both => PathDirection::Both,
        };
        let max_depth = usize::try_from(source.max_depth).unwrap_or(usize::MAX);
        let mut spec = TraversalSpec::new(source.start)
            .direction(path_direction)
            .max_depth(max_depth)
            .include_start(false)
            .traverse_through_filtered_vertices(true)
            .max_results(TRAVERSE_HARD_CAP);
        if let Some(p) = vertex_predicate {
            spec = spec.vertex_predicate(p);
        }
        if let Some(p) = edge_predicate {
            spec = spec.edge_predicate(p);
        }
        if !source.edge_types.is_empty() {
            let allowed: HashSet<String> = source.edge_types.iter().cloned().collect();
            spec = spec.edge_filter(move |e| allowed.contains(&e.edge_type));
        }

        // `spec` already carries `include_start=false`,
        // `traverse_through_filtered_vertices=true`,
        // `max_results=TRAVERSE_HARD_CAP=1000` - same as the unary
        // `Rhizome.Traverse` RPC. The tx-bound `traverse_cancellable`
        // in pathfinder honours all three, so `union(page_i)` equals
        // the one-shot traversal; without that the paginated walk
        // would surface vertices the streaming RPC hides.
        let page_spec = if let Some(c) = cursor {
            PageSpec::new(limit).with_cursor(c)
        } else {
            PageSpec::new(limit)
        };
        let cancel = CancellationToken::new();
        let (resolver, now_ms) = self.build_resolver();
        let result = if let Some(handle) = req.tx.as_ref() {
            // - interactive mode: caller's tx is held by
            // `TxRegistry`. `with_tx` locks the slot for the
            // duration of the walk (concurrent CRUD on the same
            // handle serialises against this read).
            let tx_id = TxId(handle.tx_id);
            self.tx_registry
                .with_tx(tx_id, |tx| {
                    traverse_paginated_cancellable(
                        tx,
                        &self.engine,
                        &resolver,
                        now_ms,
                        &spec,
                        &page_spec,
                        &cancel,
                    )
                })
                .map_err(registry_error_to_status)?
        } else {
            // Ephemeral mode: open begin / begin_at and
            // abort before returning. No `active` slot leak.
            let manager = self.tx_registry.manager();
            let mut tx = match cursor {
                Some(c) => manager.begin_at(c.snapshot()),
                None => manager.begin(),
            };
            let r = traverse_paginated_cancellable(
                &mut tx,
                &self.engine,
                &resolver,
                now_ms,
                &spec,
                &page_spec,
                &cancel,
            );
            tx.abort();
            r
        };
        let page = result.map_err(|e| match e {
            PathError::InvalidQuery(m) => Status::invalid_argument(m),
            PathError::Cancelled(_) => Status::cancelled("traverse_paginated cancelled"),
            other => Status::internal(format!("traverse_paginated: {other}")),
        })?;

        Ok(Response::new(TraversePaginatedResponse {
            vertices: page.items,
            next_page_token: page.next_cursor.map(|c| c.encode()).unwrap_or_default(),
        }))
    }

    /// Cursor pagination over `VectorSearch`.
    ///
    /// Page 1: the handler picks "now" via `truetime.now().midpoint()`
    /// as the cursor's snapshot tag and runs
    /// [`pathfinder_pete::cursor::knn_paginated_cancellable`]. Vectors
    /// are not MVCC-versioned, so the snapshot tag is currently
    /// informational - but the cursor
    /// is still kind-tagged and snapshot-checked
    /// across pages, so a cursor cannot be accidentally swapped
    /// between two paginated KNN streams.
    #[allow(clippy::result_large_err)]
    fn knn_paginated_inner(
        &self,
        request: Request<KnnPaginatedRequest>,
    ) -> Result<Response<KnnPaginatedResponse>, Status> {
        let req = request.into_inner();
        let source = req
            .source
            .ok_or_else(|| Status::invalid_argument("knn_paginated: missing source"))?;
        let query = source
            .query
            .ok_or_else(|| Status::invalid_argument("knn_paginated: missing query vector"))?;
        let limit = usize::try_from(req.limit)
            .map_err(|_| Status::invalid_argument("limit overflows usize"))?;

        let (cursor, snapshot) = if req.page_token.is_empty() {
            // Page 1: pin "now" so subsequent pages can validate against it.
            let now_ms = self.truetime.now().midpoint();
            (None, Hlc::new(now_ms, 0))
        } else {
            let c = Cursor::decode(&req.page_token)
                .map_err(|e| Status::invalid_argument(format!("page_token: {e}")))?;
            let snap = c.snapshot();
            (Some(c), snap)
        };
        let page_spec = match cursor {
            Some(c) => PageSpec::new(limit).with_cursor(c),
            None => PageSpec::new(limit),
        };
        let cancel = CancellationToken::new();
        let page = knn_paginated_cancellable(
            &self.engine,
            &query.components,
            snapshot,
            &page_spec,
            &cancel,
        )
        .map_err(|e| match e {
            PathError::InvalidQuery(m) => Status::invalid_argument(m),
            PathError::Cancelled(_) => Status::cancelled("knn_paginated cancelled"),
            other => Status::internal(format!("knn_paginated: {other}")),
        })?;

        let results = page
            .items
            .into_iter()
            .map(|hit| VectorSearchResult {
                vertex_id: hit.id,
                score: hit.distance,
            })
            .collect();
        Ok(Response::new(KnnPaginatedResponse {
            results,
            next_page_token: page.next_cursor.map(|c| c.encode()).unwrap_or_default(),
        }))
    }
}

/// Extract the `TxId` from a `CommitTxRequest` / `AbortTxRequest`'s
/// optional `TxHandle`. Reject the call with `InvalidArgument` if the
/// handle is missing - commit/abort over an empty handle is not a
/// wire-state the server should silently accept.
#[allow(clippy::result_large_err)]
/// pin an autocommit traversal's edge reads to a snapshot
/// Hlc derived from `TrueTime.now().midpoint()`. In production
/// `NtpTrueTime` / `PtpTrueTime` wrap `SystemTime::now()` returning
/// unix-epoch ms (~1.7e12 today); midpoint is always >> 0 so this
/// collapses to `Hlc::new(midpoint, 0)`.
///
/// The `midpoint == 0 -> Hlc::MAX` branch is a **test-mode safety
/// net**, not a production fallback: callers wiring a
/// `MockTrueTime(0, 0)` (paranoid fixture, defensive default in a
/// new test) would otherwise hit `Hlc::ZERO` and see every
/// committed edge as future-of-snapshot, returning an empty graph.
/// `Hlc::MAX` makes such tests "see everything" instead of "see
/// nothing", which is the more debuggable failure mode. Production
/// clocks cannot land on 0 short of total system clock corruption,
/// at which point this helper is the least of our concerns.
fn autocommit_snapshot_hlc(truetime: &dyn TrueTime) -> Hlc {
    let midpoint = truetime.now().midpoint();
    if midpoint == 0 {
        Hlc::new(u64::MAX, 0)
    } else {
        Hlc::new(midpoint, 0)
    }
}

// `tonic::Status` is large by construction; clippy's
// `result_large_err` flags any `Result<_, Status>` returner. The
// rest of the file accepts that everywhere via inference; this
// helper trips the lint as a top-level fn signature, so we silence
// it locally.
#[allow(clippy::result_large_err)]
fn require_tx_id(handle: Option<&TxHandle>) -> Result<TxId, Status> {
    let h = handle.ok_or_else(|| Status::invalid_argument("missing TxHandle"))?;
    Ok(TxId(h.tx_id))
}

/// Translate a [`TxRegistryError`] into the right `tonic::Status`.
///
/// * `Unknown` -> `NotFound` - the session was never opened or has
///   already been finalised.
/// * `AlreadyFinalising` -> `FailedPrecondition` - a concurrent RPC
///   is already completing the handle.
fn registry_error_to_status(err: TxRegistryError) -> Status {
    match err {
        TxRegistryError::Unknown(id) => Status::not_found(format!("unknown tx id {id}")),
        TxRegistryError::AlreadyFinalising(id) => {
            Status::failed_precondition(format!("tx {id} is already being finalised"))
        }
        TxRegistryError::Manager { id, source } => tx_error_to_status(id, source),
        // raft.propose rejected the WriteCommand (timeout,
        // leader lost, ...). The tx has already been rolled back via
        // `cancel_commit`. `Aborted` is a retryable code on the
        // gRPC client - same surface as SSI/deadlock aborts.
        TxRegistryError::Propose { id, message } => {
            Status::aborted(format!("tx {id} propose failed: {message}"))
        }
    }
}

/// Map a bare [`TxError`] raised *inside* a `with_tx` closure (reads
/// or writes) to the right `tonic::Status`. SSI / deadlock /
/// lock-conflict rejections are the standard retryable outcome and map
/// to `Aborted`; `InvalidState` means the caller raced with a
/// concurrent commit/abort and gets `FailedPrecondition`; storage and
/// decoding faults bubble up as `Internal`.
fn tx_error_to_status(tx_id: u64, err: TxError) -> Status {
    match err {
        TxError::SerializationFailure(msg) => {
            Status::aborted(format!("tx {tx_id} serialization failure: {msg}"))
        }
        TxError::VictimOfDeadlock(_) => {
            Status::aborted(format!("tx {tx_id} aborted by global deadlock detector"))
        }
        TxError::WriteConflict(msg) => Status::aborted(format!("tx {tx_id} write conflict: {msg}")),
        TxError::InvalidState(msg) => Status::failed_precondition(format!("tx {tx_id}: {msg}")),
        // schema-invariant violations (incident edges
        // under Restrict, Put<->Restore conflict in the buffer, ...)
        // surface as `FailedPrecondition` - distinct from
        // `InvalidState` because the caller has to fix their
        // request, not just retry on stale state.
        TxError::ConstraintViolation(msg) => {
            Status::failed_precondition(format!("tx {tx_id} constraint violation: {msg}"))
        }
        other => Status::internal(format!("tx {tx_id}: {other}")),
    }
}

/// Clamp `max_parallelism` from the wire (0 -> default) into the
/// `[1, BATCH_QUERY_MAX_PARALLELISM]` server bound.
fn resolve_parallelism(hint: u32) -> usize {
    let n = if hint == 0 {
        BATCH_QUERY_DEFAULT_PARALLELISM
    } else {
        usize::try_from(hint).unwrap_or(BATCH_QUERY_MAX_PARALLELISM)
    };
    n.clamp(1, BATCH_QUERY_MAX_PARALLELISM)
}

fn item_error(id: String, code: Code, message: impl Into<String>) -> BatchQueryItemResult {
    BatchQueryItemResult {
        id,
        result: Some(batch_query_item_result::Result::Error(BatchQueryError {
            code: code as i32,
            message: message.into(),
        })),
    }
}

fn item_error_from_status(id: String, status: &Status) -> BatchQueryItemResult {
    item_error(id, status.code(), status.message().to_owned())
}

/// Translate a proto `Aggregator` into the library type.
/// `SUM/AVG/MIN/MAX` require a non-empty `property`; `COUNT` ignores it.
fn aggregator_from_proto(a: &ProtoAggregator) -> Result<PathAggregator, String> {
    let kind = AggregatorKind::try_from(a.kind)
        .map_err(|_| format!("aggregator: unknown kind tag {}", a.kind))?;
    let needs_prop = !matches!(kind, AggregatorKind::Count | AggregatorKind::Unspecified);
    if needs_prop && a.property.is_empty() {
        return Err(format!(
            "aggregator: kind {kind:?} requires a non-empty property"
        ));
    }
    Ok(match kind {
        AggregatorKind::Unspecified => return Err("aggregator: kind unspecified".into()),
        AggregatorKind::Count => PathAggregator::Count,
        AggregatorKind::Sum => PathAggregator::Sum(a.property.clone()),
        AggregatorKind::Avg => PathAggregator::Avg(a.property.clone()),
        AggregatorKind::Min => PathAggregator::Min(a.property.clone()),
        AggregatorKind::Max => PathAggregator::Max(a.property.clone()),
    })
}

/// Translate a library `AggValue` into the proto wire type.
/// `Null` is encoded as a `ProtoAggValue` with an unset oneof - the
/// proto comment explicitly documents this convention.
fn agg_value_to_proto(v: PathAggValue) -> ProtoAggValue {
    let value = match v {
        PathAggValue::Null => None,
        PathAggValue::Int(i) => Some(agg_value::Value::IntVal(i)),
        PathAggValue::Float(f) => Some(agg_value::Value::DoubleVal(f)),
        PathAggValue::Bool(b) => Some(agg_value::Value::BoolVal(b)),
        PathAggValue::Str(s) => Some(agg_value::Value::StrVal(s)),
        PathAggValue::Timestamp(ms) => Some(agg_value::Value::TimestampMs(ms)),
    };
    ProtoAggValue { value }
}

// BFS error mapping: `traverse_inner` above maps
// `PathError::Cancelled(_)` to `tonic::Code::Cancelled` and any
// other `PathError` to `tonic::Code::Internal`.

#[cfg(test)]
mod tests {
    use super::*;
    use clockwork_ferryman::{
        BedrockRaftStorage, BedrockStateMachine, GroupRouter, RaftConfig, RaftNode, RaftPeerPool,
    };
    use rhizome_common::time::MockTrueTime;
    use rhizome_proto::v1::{Edge, VectorPut, VectorValue};
    use tokio_stream::StreamExt as _;
    use transaxxxtion::TxManager;

    async fn state() -> (tempfile::TempDir, RhizomeServiceState) {
        let dir = tempfile::tempdir().unwrap();
        let engine = BedrockEngine::open(dir.path()).unwrap();
        let storage = BedrockRaftStorage::new(engine.clone(), 0);
        let sm = BedrockStateMachine::new(engine.clone());
        let cfg = RaftConfig::single_node(1, 0);
        let router = Arc::new(GroupRouter::new());
        let pool = RaftPeerPool::new();
        let handle = RaftNode::spawn(cfg, storage, sm, pool, router)
            .await
            .unwrap();
        handle.campaign().await.unwrap();
        let tx_manager = Arc::new(TxManager::new(engine.clone()));
        let tx_registry = Arc::new(TxRegistry::new(tx_manager));
        // non-zero midpoint so SM apply takes the MVCC-versioned
        // branch (`commit_at_ms != 0`). Zero midpoint routes writes
        // through the legacy live-only fallback and bypasses
        // `CF_MVCC_EDGES_*`, which the new MVCC traversal can't read.
        // (`autocommit_snapshot_hlc` maps midpoint=0 to Hlc::MAX on
        // the read side, but that doesn't help here because the issue
        // is on the *write* side - edges never reach the MVCC CF.)
        let truetime: Arc<dyn TrueTime> = Arc::new(MockTrueTime::new(1_000_000, 0));
        let state = RhizomeServiceState::new(
            engine,
            Arc::new(handle),
            Metrics::new(),
            tx_registry,
            IsolationLevel::Snapshot,
            truetime,
            crate::config::DEFAULT_IDEMPOTENCY_TTL_MS,
            crate::config::DEFAULT_SOFT_DELETE_TTL_MS,
            0,
        );
        (dir, state)
    }

    fn vertex(id: u64, ty: &str) -> Vertex {
        Vertex {
            id,
            vertex_type: ty.into(),
            properties: vec![],
            embedding: None,
            updated_at: None,
        }
    }

    fn edge(from: u64, to: u64, ty: &str) -> Edge {
        Edge {
            from,
            to,
            edge_type: ty.into(),
            weight: 1.0,
            properties: vec![],
            updated_at: None,
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn create_then_get_vertex() {
        let (_d, s) = state().await;
        s.create_vertex(Request::new(CreateVertexRequest {
            vertex: Some(vertex(1, "Person")),
            tx: None,
            idempotency_key: String::new(),
        }))
        .await
        .unwrap();
        let got = s
            .get_vertex(Request::new(GetVertexRequest {
                id: 1,
                tx: None,
                at_snapshot: false,
                as_of_hlc: None,
            }))
            .await
            .unwrap()
            .into_inner();
        let v = got.vertex.expect("vertex present after create");
        assert_eq!(v.id, 1);
        assert_eq!(v.vertex_type, "Person");
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn get_missing_vertex_returns_none() {
        let (_d, s) = state().await;
        let got = s
            .get_vertex(Request::new(GetVertexRequest {
                id: 999,
                tx: None,
                at_snapshot: false,
                as_of_hlc: None,
            }))
            .await
            .unwrap()
            .into_inner();
        assert!(got.vertex.is_none());
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn delete_vertex_restrict_rejects_when_edges_exist() {
        let (_d, s) = state().await;
        for id in [1u64, 2] {
            s.create_vertex(Request::new(CreateVertexRequest {
                vertex: Some(vertex(id, "Person")),
                tx: None,
                idempotency_key: String::new(),
            }))
            .await
            .unwrap();
        }
        s.create_edge(Request::new(CreateEdgeRequest {
            edge: Some(edge(1, 2, "KNOWS")),
            tx: None,
            idempotency_key: String::new(),
        }))
        .await
        .unwrap();

        let err = s
            .delete_vertex(Request::new(DeleteVertexRequest {
                id: 1,
                mode: DeleteMode::Restrict as i32,
                tx: None,
                idempotency_key: String::new(),
                purge: false,
            }))
            .await
            .unwrap_err();
        assert_eq!(err.code(), tonic::Code::FailedPrecondition);

        // Cascade with purge=true so `get_vertex` returns None after the
        // delete - soft-delete keeps a tombstone restorable via RestoreVertex,
        // hard-delete (purge) does not. Soft-delete coverage lives in
        // `soft_delete_wiring.rs`.
        let ok = s
            .delete_vertex(Request::new(DeleteVertexRequest {
                id: 1,
                mode: DeleteMode::Cascade as i32,
                tx: None,
                idempotency_key: String::new(),
                purge: true,
            }))
            .await
            .unwrap()
            .into_inner();
        assert!(ok.deleted);
        let got = s
            .get_vertex(Request::new(GetVertexRequest {
                id: 1,
                tx: None,
                at_snapshot: false,
                as_of_hlc: None,
            }))
            .await
            .unwrap()
            .into_inner();
        assert!(got.vertex.is_none());
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn traverse_visits_each_neighbor_once() {
        let (_d, s) = state().await;
        //   1 -> 2 -> 3
        //   1 -> 3   (short cut: makes sure we don't double-emit)
        for id in [1u64, 2, 3] {
            s.create_vertex(Request::new(CreateVertexRequest {
                vertex: Some(vertex(id, "Person")),
                tx: None,
                idempotency_key: String::new(),
            }))
            .await
            .unwrap();
        }
        for (f, t) in [(1u64, 2), (2, 3), (1, 3)] {
            s.create_edge(Request::new(CreateEdgeRequest {
                edge: Some(edge(f, t, "KNOWS")),
                tx: None,
                idempotency_key: String::new(),
            }))
            .await
            .unwrap();
        }

        let mut stream = s
            .traverse(Request::new(TraverseRequest {
                start: 1,
                direction: Direction::Out as i32,
                max_depth: 3,
                edge_types: vec![],
                page_size: 0,
                vertex_predicate: None,
                edge_predicate: None,
                tx: None,
            }))
            .await
            .unwrap()
            .into_inner();

        let mut ids: Vec<u64> = Vec::new();
        while let Some(item) = stream.next().await {
            ids.push(item.unwrap().id);
        }
        ids.sort_unstable();
        assert_eq!(ids, vec![2, 3]);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn traverse_filters_by_edge_type() {
        let (_d, s) = state().await;
        for id in [1u64, 2, 3] {
            s.create_vertex(Request::new(CreateVertexRequest {
                vertex: Some(vertex(id, "Person")),
                tx: None,
                idempotency_key: String::new(),
            }))
            .await
            .unwrap();
        }
        s.create_edge(Request::new(CreateEdgeRequest {
            edge: Some(edge(1, 2, "KNOWS")),
            tx: None,
            idempotency_key: String::new(),
        }))
        .await
        .unwrap();
        s.create_edge(Request::new(CreateEdgeRequest {
            edge: Some(edge(1, 3, "LIKES")),
            tx: None,
            idempotency_key: String::new(),
        }))
        .await
        .unwrap();

        let mut stream = s
            .traverse(Request::new(TraverseRequest {
                start: 1,
                direction: Direction::Out as i32,
                max_depth: 1,
                edge_types: vec!["KNOWS".into()],
                page_size: 0,
                vertex_predicate: None,
                edge_predicate: None,
                tx: None,
            }))
            .await
            .unwrap()
            .into_inner();

        let mut ids: Vec<u64> = Vec::new();
        while let Some(item) = stream.next().await {
            ids.push(item.unwrap().id);
        }
        assert_eq!(ids, vec![2]);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn traverse_stream_drop_triggers_cancel_watcher() {
        // Ensures the channel-close -> CancellationToken wiring compiles
        // and runs end-to-end: opening a traverse, dropping the stream,
        // and giving the streaming task a scheduling tick so its
        // `tokio::select!` arm on `tx.closed()` can observe the drop
        // and fire the cancel token without deadlocking.
        let (_d, s) = state().await;
        for id in [1u64, 2] {
            s.create_vertex(Request::new(CreateVertexRequest {
                vertex: Some(vertex(id, "Person")),
                tx: None,
                idempotency_key: String::new(),
            }))
            .await
            .unwrap();
        }
        s.create_edge(Request::new(CreateEdgeRequest {
            edge: Some(edge(1, 2, "KNOWS")),
            tx: None,
            idempotency_key: String::new(),
        }))
        .await
        .unwrap();

        let stream = s
            .traverse(Request::new(TraverseRequest {
                start: 1,
                direction: Direction::Out as i32,
                max_depth: 1,
                edge_types: vec![],
                page_size: 0,
                vertex_predicate: None,
                edge_predicate: None,
                tx: None,
            }))
            .await
            .unwrap()
            .into_inner();

        // Drop the stream - the watcher task should observe closed() and
        // fire the cancel token. We don't have a direct probe, but the
        // path must not deadlock or panic.
        drop(stream);
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    }

    /// Traverse loops route through
    /// `pathfinder_pete::traversal::traverse_live_cancellable`. A pre-
    /// fired cancellation token has to surface as `PathError::Cancelled`
    /// here, which `traverse_inner` then maps to `tonic::Code::Cancelled`.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn traverse_live_observes_pre_fired_cancel() {
        let (_d, s) = state().await;
        for id in [1u64, 2, 3] {
            s.create_vertex(Request::new(CreateVertexRequest {
                vertex: Some(vertex(id, "Person")),
                tx: None,
                idempotency_key: String::new(),
            }))
            .await
            .unwrap();
        }
        for (f, t) in [(1u64, 2), (2, 3)] {
            s.create_edge(Request::new(CreateEdgeRequest {
                edge: Some(edge(f, t, "KNOWS")),
                tx: None,
                idempotency_key: String::new(),
            }))
            .await
            .unwrap();
        }
        let cancel = CancellationToken::new();
        cancel.cancel();
        let spec = TraversalSpec::new(1)
            .direction(PathDirection::Outgoing)
            .max_depth(3)
            .include_start(false)
            .traverse_through_filtered_vertices(true)
            .max_results(TRAVERSE_HARD_CAP);
        let err = traverse_live_cancellable(&s.engine, &spec, Hlc::new(u64::MAX, 0), &cancel)
            .unwrap_err();
        assert!(matches!(err, PathError::Cancelled(_)));
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn traverse_pushes_down_vertex_predicate() {
        use rhizome_proto::v1::{
            predicate, predicate_leaf, Predicate as ProtoPredicate,
            PredicateLeaf as ProtoPredicateLeaf, PredicateOp, Property, PropertyValue,
        };
        let (_d, s) = state().await;
        // Mixed-type graph: Person 2 and Bot 3 both reachable from 1.
        let bot_vertex = Vertex {
            id: 3,
            vertex_type: "Bot".into(),
            properties: vec![],
            embedding: None,
            updated_at: None,
        };
        for v in [vertex(1, "Person"), vertex(2, "Person"), bot_vertex] {
            s.create_vertex(Request::new(CreateVertexRequest {
                vertex: Some(v),
                tx: None,
                idempotency_key: String::new(),
            }))
            .await
            .unwrap();
        }
        for (f, t) in [(1u64, 2), (1, 3)] {
            s.create_edge(Request::new(CreateEdgeRequest {
                edge: Some(edge(f, t, "KNOWS")),
                tx: None,
                idempotency_key: String::new(),
            }))
            .await
            .unwrap();
        }

        // vertex_predicate: vertex_type == "Person" - drops the Bot.
        let pred = ProtoPredicate {
            node: Some(predicate::Node::Leaf(ProtoPredicateLeaf {
                field: String::new(),
                op: PredicateOp::Eq as i32,
                rhs: Some(predicate_leaf::Rhs::Value(PropertyValue {
                    value: Some(rhizome_proto::v1::property_value::Value::StrVal(
                        "Person".into(),
                    )),
                })),
            })),
        };

        let mut stream = s
            .traverse(Request::new(TraverseRequest {
                start: 1,
                direction: Direction::Out as i32,
                max_depth: 2,
                edge_types: vec![],
                page_size: 0,
                vertex_predicate: Some(pred),
                edge_predicate: None,
                tx: None,
            }))
            .await
            .unwrap()
            .into_inner();

        let mut ids: Vec<u64> = Vec::new();
        while let Some(item) = stream.next().await {
            ids.push(item.unwrap().id);
        }
        assert_eq!(ids, vec![2], "bot 3 must be filtered out by predicate");

        // Silence unused import on the `Property` re-export when only
        // other variants end up referenced.
        let _ = std::mem::size_of::<Property>();
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn traverse_invalid_predicate_surfaces_as_stream_error() {
        use rhizome_proto::v1::{
            predicate, predicate_leaf, Predicate as ProtoPredicate,
            PredicateLeaf as ProtoPredicateLeaf, PredicateOp, PropertyValue,
        };
        let (_d, s) = state().await;
        s.create_vertex(Request::new(CreateVertexRequest {
            vertex: Some(vertex(1, "Person")),
            tx: None,
            idempotency_key: String::new(),
        }))
        .await
        .unwrap();

        // IS_NULL must not carry a value rhs - from_proto rejects this.
        let bad_pred = ProtoPredicate {
            node: Some(predicate::Node::Leaf(ProtoPredicateLeaf {
                field: "email".into(),
                op: PredicateOp::IsNull as i32,
                rhs: Some(predicate_leaf::Rhs::Value(PropertyValue {
                    value: Some(rhizome_proto::v1::property_value::Value::IntVal(0)),
                })),
            })),
        };

        let mut stream = s
            .traverse(Request::new(TraverseRequest {
                start: 1,
                direction: Direction::Out as i32,
                max_depth: 1,
                edge_types: vec![],
                page_size: 0,
                vertex_predicate: Some(bad_pred),
                edge_predicate: None,
                tx: None,
            }))
            .await
            .unwrap()
            .into_inner();

        let first = stream
            .next()
            .await
            .expect("stream must emit error")
            .unwrap_err();
        assert_eq!(first.code(), tonic::Code::InvalidArgument);
        assert!(first.message().contains("vertex_predicate"));
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn vector_search_returns_nearest() {
        let (_d, s) = state().await;
        for (id, emb) in [(1u64, [0.0_f32, 0.0]), (2, [1.0, 0.0]), (3, [0.1, 0.1])] {
            s.create_vertex(Request::new(CreateVertexRequest {
                vertex: Some(Vertex {
                    id,
                    vertex_type: "Doc".into(),
                    properties: vec![],
                    embedding: Some(VectorValue {
                        components: emb.to_vec(),
                    }),
                    updated_at: None,
                }),
                tx: None,
                idempotency_key: String::new(),
            }))
            .await
            .unwrap();
            // Also index as a PutVector op so knn sees it.
            s.propose_ops_with_idempotency(
                vec![Op {
                    kind: Some(Kind::PutVector(VectorPut {
                        vertex_id: id,
                        vector: Some(VectorValue {
                            components: emb.to_vec(),
                        }),
                    })),
                }],
                String::new(),
            )
            .await
            .unwrap();
        }
        let resp = s
            .vector_search(Request::new(VectorSearchRequest {
                query: Some(VectorValue {
                    components: vec![0.0, 0.0],
                }),
                k: 2,
                vertex_type: String::new(),
            }))
            .await
            .unwrap()
            .into_inner();
        let ids: Vec<u64> = resp.results.iter().map(|r| r.vertex_id).collect();
        assert_eq!(ids, vec![1, 3], "nearest neighbours of origin");
    }

    // ----------------------------------------------------------------
    // Batch query
    // ----------------------------------------------------------------

    async fn create_vertex(s: &RhizomeServiceState, id: u64, ty: &str) {
        s.create_vertex(Request::new(CreateVertexRequest {
            vertex: Some(vertex(id, ty)),
            tx: None,
            idempotency_key: String::new(),
        }))
        .await
        .unwrap();
    }

    fn batch_item_get(id: &str, vertex_id: u64) -> BatchQueryItem {
        BatchQueryItem {
            id: id.into(),
            query: Some(batch_query_item::Query::GetVertex(GetVertexRequest {
                id: vertex_id,
                tx: None,
                at_snapshot: false,
                as_of_hlc: None,
            })),
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn batch_query_dispatches_all_sub_queries() {
        use std::collections::HashMap;

        let (_d, s) = state().await;
        for id in [1u64, 2, 3, 4] {
            create_vertex(&s, id, "Person").await;
        }
        let req = BatchQueryRequest {
            queries: vec![
                batch_item_get("q1", 1),
                batch_item_get("q2", 2),
                batch_item_get("q3", 3),
                batch_item_get("q4", 4),
            ],
            max_parallelism: 2,
        };
        let resp = s.batch_query(Request::new(req)).await.unwrap().into_inner();
        assert_eq!(resp.results.len(), 4);
        // Order is completion order - correlate by id.
        let by_id: HashMap<String, BatchQueryItemResult> = resp
            .results
            .into_iter()
            .map(|r| (r.id.clone(), r))
            .collect();
        for (qid, want) in [("q1", 1u64), ("q2", 2), ("q3", 3), ("q4", 4)] {
            let got = by_id.get(qid).expect("id present");
            match &got.result {
                Some(batch_query_item_result::Result::Vertex(v)) => {
                    assert_eq!(v.vertex.as_ref().unwrap().id, want);
                }
                other => panic!("{qid}: expected Vertex, got {other:?}"),
            }
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn batch_query_returns_missing_vertex_as_none() {
        let (_d, s) = state().await;
        create_vertex(&s, 1, "Person").await;
        let req = BatchQueryRequest {
            queries: vec![batch_item_get("exists", 1), batch_item_get("gone", 999)],
            max_parallelism: 0,
        };
        let resp = s.batch_query(Request::new(req)).await.unwrap().into_inner();
        let by_id: std::collections::HashMap<String, _> = resp
            .results
            .into_iter()
            .map(|r| (r.id.clone(), r))
            .collect();
        match &by_id["gone"].result {
            Some(batch_query_item_result::Result::Vertex(v)) => assert!(v.vertex.is_none()),
            other => panic!("expected Vertex(None), got {other:?}"),
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn batch_query_per_item_error_isolates_failures() {
        let (_d, s) = state().await;
        create_vertex(&s, 1, "Person").await;
        // Mix a valid item and one with an empty oneof (invalid).
        let req = BatchQueryRequest {
            queries: vec![
                batch_item_get("ok", 1),
                BatchQueryItem {
                    id: "bad".into(),
                    query: None,
                },
            ],
            max_parallelism: 0,
        };
        let resp = s.batch_query(Request::new(req)).await.unwrap().into_inner();
        let by_id: std::collections::HashMap<String, _> = resp
            .results
            .into_iter()
            .map(|r| (r.id.clone(), r))
            .collect();
        assert!(matches!(
            by_id["ok"].result,
            Some(batch_query_item_result::Result::Vertex(_))
        ));
        match &by_id["bad"].result {
            Some(batch_query_item_result::Result::Error(e)) => {
                assert_eq!(e.code, Code::InvalidArgument as i32);
                assert!(e.message.contains("missing query"));
            }
            other => panic!("expected Error, got {other:?}"),
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn batch_query_mixes_traverse_and_vector_search_with_get_vertex() {
        let (_d, s) = state().await;
        create_vertex(&s, 1, "Person").await;
        create_vertex(&s, 2, "Person").await;
        create_vertex(&s, 3, "Bot").await;
        // Edge 1 -> 2
        s.create_edge(Request::new(CreateEdgeRequest {
            edge: Some(edge(1, 2, "KNOWS")),
            tx: None,
            idempotency_key: String::new(),
        }))
        .await
        .unwrap();
        // Vectors for knn.
        let mut batch = s.engine.batch();
        for (id, v) in [(1u64, vec![1.0f32, 0.0]), (2, vec![0.9, 0.1])] {
            batch.put_vector(id, &v).unwrap();
        }
        s.engine.apply(batch).unwrap();

        let req = BatchQueryRequest {
            queries: vec![
                batch_item_get("point", 3),
                BatchQueryItem {
                    id: "walk".into(),
                    query: Some(batch_query_item::Query::Traverse(TraverseRequest {
                        start: 1,
                        direction: Direction::Out as i32,
                        max_depth: 1,
                        edge_types: vec!["KNOWS".into()],
                        page_size: 0,
                        vertex_predicate: None,
                        edge_predicate: None,
                        tx: None,
                    })),
                },
                BatchQueryItem {
                    id: "knn".into(),
                    query: Some(batch_query_item::Query::VectorSearch(VectorSearchRequest {
                        query: Some(VectorValue {
                            components: vec![1.0, 0.0],
                        }),
                        k: 1,
                        vertex_type: String::new(),
                    })),
                },
            ],
            max_parallelism: 4,
        };
        let resp = s.batch_query(Request::new(req)).await.unwrap().into_inner();
        let by_id: std::collections::HashMap<String, _> = resp
            .results
            .into_iter()
            .map(|r| (r.id.clone(), r))
            .collect();

        match &by_id["point"].result {
            Some(batch_query_item_result::Result::Vertex(v)) => {
                assert_eq!(v.vertex.as_ref().unwrap().vertex_type, "Bot");
            }
            other => panic!("point: {other:?}"),
        }
        match &by_id["walk"].result {
            Some(batch_query_item_result::Result::Traverse(t)) => {
                assert_eq!(t.vertices.len(), 1);
                assert_eq!(t.vertices[0].id, 2);
            }
            other => panic!("walk: {other:?}"),
        }
        match &by_id["knn"].result {
            Some(batch_query_item_result::Result::VectorSearch(vs)) => {
                assert_eq!(vs.results.len(), 1);
                assert_eq!(vs.results[0].vertex_id, 1);
            }
            other => panic!("knn: {other:?}"),
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn batch_query_rejects_empty_batch_with_invalid_argument() {
        let (_d, s) = state().await;
        let err = s
            .batch_query(Request::new(BatchQueryRequest {
                queries: vec![],
                max_parallelism: 0,
            }))
            .await
            .unwrap_err();
        assert_eq!(err.code(), Code::InvalidArgument);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn batch_query_rejects_oversized_batch_with_invalid_argument() {
        let (_d, s) = state().await;
        let queries = (0..=BATCH_QUERY_MAX_ITEMS)
            .map(|i| batch_item_get(&format!("q{i}"), u64::try_from(i).unwrap()))
            .collect();
        let err = s
            .batch_query(Request::new(BatchQueryRequest {
                queries,
                max_parallelism: 0,
            }))
            .await
            .unwrap_err();
        assert_eq!(err.code(), Code::InvalidArgument);
        assert!(err.message().contains("max is"));
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn batch_query_invalid_predicate_surfaces_as_per_item_error() {
        use rhizome_proto::v1::{
            predicate, predicate_leaf, property_value, Predicate as ProtoPredicate, PredicateLeaf,
            PredicateOp, PropertyValue,
        };

        let (_d, s) = state().await;
        create_vertex(&s, 1, "Person").await;
        // IS_NULL with a value rhs is malformed per the predicate validator.
        let bad = ProtoPredicate {
            node: Some(predicate::Node::Leaf(PredicateLeaf {
                field: "age".into(),
                op: PredicateOp::IsNull as i32,
                rhs: Some(predicate_leaf::Rhs::Value(PropertyValue {
                    value: Some(property_value::Value::IntVal(30)),
                })),
            })),
        };
        let req = BatchQueryRequest {
            queries: vec![
                batch_item_get("ok", 1),
                BatchQueryItem {
                    id: "bad-pred".into(),
                    query: Some(batch_query_item::Query::Traverse(TraverseRequest {
                        start: 1,
                        direction: Direction::Out as i32,
                        max_depth: 1,
                        edge_types: vec![],
                        page_size: 0,
                        vertex_predicate: Some(bad),
                        edge_predicate: None,
                        tx: None,
                    })),
                },
            ],
            max_parallelism: 0,
        };
        let resp = s.batch_query(Request::new(req)).await.unwrap().into_inner();
        let by_id: std::collections::HashMap<String, _> = resp
            .results
            .into_iter()
            .map(|r| (r.id.clone(), r))
            .collect();
        match &by_id["bad-pred"].result {
            Some(batch_query_item_result::Result::Error(e)) => {
                assert_eq!(e.code, Code::InvalidArgument as i32);
                assert!(e.message.contains("vertex_predicate"));
            }
            other => panic!("expected per-item Error, got {other:?}"),
        }
        // And the OK item still succeeded.
        assert!(matches!(
            by_id["ok"].result,
            Some(batch_query_item_result::Result::Vertex(_))
        ));
    }

    #[test]
    fn resolve_parallelism_handles_defaults_and_clamps() {
        assert_eq!(resolve_parallelism(0), BATCH_QUERY_DEFAULT_PARALLELISM);
        assert_eq!(resolve_parallelism(1), 1);
        assert_eq!(resolve_parallelism(10), 10);
        assert_eq!(resolve_parallelism(u32::MAX), BATCH_QUERY_MAX_PARALLELISM);
        // Above the cap collapses to cap (explicit 100 -> 32).
        assert_eq!(resolve_parallelism(100), BATCH_QUERY_MAX_PARALLELISM);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn begin_tx_returns_handle_and_echoes_start_ts() {
        let (_d, s) = state().await;
        let resp = s
            .begin_tx(Request::new(BeginTxRequest {
                isolation: ProtoIsolationLevel::Serializable as i32,
            }))
            .await
            .unwrap()
            .into_inner();
        let handle = resp.tx.expect("BeginTx returned TxHandle");
        assert!(handle.start_ts.is_some(), "start_ts must be populated");
        assert_eq!(s.tx_registry.active_count(), 1);
        // Abort to keep the state clean.
        s.abort_tx(Request::new(AbortTxRequest { tx: Some(handle) }))
            .await
            .unwrap();
        assert_eq!(s.tx_registry.active_count(), 0);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn begin_unspecified_falls_back_to_default_isolation() {
        let (_d, s) = state().await;
        // state() defaults to Snapshot; Serializable would also register
        // a slot in the conflict graph - Snapshot must not.
        let before = s.tx_registry.manager().conflict_graph().slot_count();
        let handle = s
            .begin_tx(Request::new(BeginTxRequest {
                isolation: ProtoIsolationLevel::Unspecified as i32,
            }))
            .await
            .unwrap()
            .into_inner()
            .tx
            .unwrap();
        assert_eq!(
            s.tx_registry.manager().conflict_graph().slot_count(),
            before,
            "Snapshot default should not register an SSI slot"
        );
        s.abort_tx(Request::new(AbortTxRequest { tx: Some(handle) }))
            .await
            .unwrap();
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn commit_unknown_tx_is_not_found() {
        let (_d, s) = state().await;
        let err = s
            .commit_tx(Request::new(CommitTxRequest {
                tx: Some(TxHandle {
                    tx_id: 987_654,
                    start_ts: None,
                }),
            }))
            .await
            .unwrap_err();
        assert_eq!(err.code(), tonic::Code::NotFound);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn commit_without_handle_is_invalid_argument() {
        let (_d, s) = state().await;
        let err = s
            .commit_tx(Request::new(CommitTxRequest { tx: None }))
            .await
            .unwrap_err();
        assert_eq!(err.code(), tonic::Code::InvalidArgument);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn begin_then_commit_round_trips_and_echoes_commit_ts() {
        let (_d, s) = state().await;
        let handle = s
            .begin_tx(Request::new(BeginTxRequest {
                isolation: ProtoIsolationLevel::Snapshot as i32,
            }))
            .await
            .unwrap()
            .into_inner()
            .tx
            .unwrap();
        let start_ts = handle.start_ts.unwrap();
        let resp = s
            .commit_tx(Request::new(CommitTxRequest { tx: Some(handle) }))
            .await
            .unwrap()
            .into_inner();
        let commit_ts = resp.commit_ts.expect("CommitTx returned commit_ts");
        // `commit_ts` must strictly dominate `start_ts` even for an
        // otherwise-empty transaction - otherwise reads pinned at the
        // start snapshot could observe this write.
        let before = (start_ts.physical, start_ts.logical);
        let after = (commit_ts.physical, commit_ts.logical);
        assert!(after > before, "commit_ts must advance past start_ts");
        assert_eq!(s.tx_registry.active_count(), 0);
    }
}
