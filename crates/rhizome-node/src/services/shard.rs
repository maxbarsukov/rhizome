//! `rhizome.v1.ShardService` implementation.
//!
//! The gateway and peer nodes talk to this service with raw
//! (key, value) bytes. Writes and reads take different paths:
//!
//! * **Writes** are translated into a `rhizome.v1.WriteCommand`
//!   (one `Op` per mutation) and proposed through `RaftNodeHandle`.
//!   The propose future resolves only after the state machine has
//!   applied the entry on this node - so by the time the RPC
//!   returns, the mutation is durable in `bedrock` and replicated
//!   according to the raft group's quorum.
//! * **Reads** are point lookups for the 2PC lock-resolver path.
//!   Vertex reads use `engine.get_vertex` (live), edge reads use
//!   `engine.get_edge` (live). The resolver wants "currently visible
//!   on this shard" semantics for orphan-lock decisions, so live is
//!   the right shape here - snapshot-pinned reads are the
//!   `RhizomeService` / `TxService` job, not this RPC.
//!
//! Scope: autocommit `Write` (shard-local raft propose),
//! point `Read` (lock-resolver primary probe), and a stubbed `Scan`
//! (returns `Status::unimplemented`; see the reason below).

use std::sync::Arc;
use std::time::Instant;

use async_trait::async_trait;
use bedrock::{keys::VERTEX_KEY_LEN, BedrockEngine};
use clockwork_ferryman::RaftNodeHandle;
use prost::Message as _;
use rhizome_proto::v1::shard_service_server::ShardService;
use rhizome_proto::v1::{
    shard_service_server, EdgeDelete, KeyValue, Mutation, Op, ReadRequest, ReadResponse,
    ScanRequest, VertexDelete, WriteCommand, WriteRequest, WriteResponse,
};
use tokio_stream::wrappers::ReceiverStream;
use tonic::{Request, Response, Status};
use transaxxxtion::TxManager;

use crate::metrics::Metrics;

/// Server state. All handles are cheap to clone.
#[derive(Clone)]
pub struct ShardServiceState {
    pub engine: BedrockEngine,
    pub tx_manager: Arc<TxManager>,
    pub raft: Arc<RaftNodeHandle>,
    pub metrics: Metrics,
}

impl std::fmt::Debug for ShardServiceState {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ShardServiceState").finish_non_exhaustive()
    }
}

impl ShardServiceState {
    #[must_use]
    pub fn new(
        engine: BedrockEngine,
        tx_manager: Arc<TxManager>,
        raft: Arc<RaftNodeHandle>,
        metrics: Metrics,
    ) -> Self {
        Self {
            engine,
            tx_manager,
            raft,
            metrics,
        }
    }

    /// Wrap state into the generated tonic service.
    #[must_use]
    pub fn into_service(self) -> shard_service_server::ShardServiceServer<Self> {
        shard_service_server::ShardServiceServer::new(self)
    }

    /// Record a finished RPC: total-request and optional-error counters,
    /// plus the duration histogram. Called from each handler's tail.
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
impl ShardService for ShardServiceState {
    async fn read(
        &self,
        request: Request<ReadRequest>,
    ) -> std::result::Result<Response<ReadResponse>, Status> {
        let started = Instant::now();
        let result = self.read_inner(request);
        self.record_rpc(started, result.is_err());
        result
    }

    async fn write(
        &self,
        request: Request<WriteRequest>,
    ) -> std::result::Result<Response<WriteResponse>, Status> {
        let started = Instant::now();
        let result = self.write_inner(request).await;
        self.record_rpc(started, result.is_err());
        result
    }

    type ScanStream = ReceiverStream<std::result::Result<KeyValue, Status>>;

    async fn scan(
        &self,
        _request: Request<ScanRequest>,
    ) -> std::result::Result<Response<Self::ScanStream>, Status> {
        let started = Instant::now();
        let err = Status::unimplemented(
            "Scan over ShardService is unscheduled - gateway-side traverse / cursor RPCs cover the streaming use cases",
        );
        self.record_rpc(started, true);
        Err(err)
    }
}

// The inner, synchronous bodies share return types with the gRPC
// trait methods, so the tonic `Status` error variant sets the size.
// `result_large_err` has no remedy we want to take here.
#[allow(clippy::result_large_err)]
impl ShardServiceState {
    // `at_ts` is accepted on the wire but not honoured here.
    // `ShardService::Read` is the 2PC primary-row probe driven by
    // `LockResolver` (see `services::shard::raw_get_edge`); the
    // resolver wants "what's currently visible at this shard" for
    // commit/abort decisions on orphan locks, not a snapshot read at
    // a caller-chosen ts. Honouring `at_ts` end-to-end on this path
    // would mean threading a snapshot through the wire protocol,
    // which is a cross-cutting + surface change without
    // a current consumer. The vertex / edge time-travel readers
    // (`engine.get_vertex_as_of`, `mvcc::get_edge_at`) are already
    // available; if a shard-side time-travel read is ever needed,
    // the hard part will be schema, not implementation.
    fn read_inner(
        &self,
        request: Request<ReadRequest>,
    ) -> std::result::Result<Response<ReadResponse>, Status> {
        let req = request.into_inner();

        if is_vertex_key(&req.key) {
            let id = u64::from_be_bytes(req.key.as_slice().try_into().unwrap());
            let vertex = self
                .engine
                .get_vertex(id)
                .map_err(|e| Status::internal(format!("get_vertex: {e}")))?;
            let (found, value) = vertex.map_or((false, Vec::new()), |v| {
                (true, bedrock::value::encode_vertex(&v))
            });
            return Ok(Response::new(ReadResponse {
                found,
                value,
                ts: None,
            }));
        }

        // Edge reads also hit the live CFs directly.
        if let Some(raw) = raw_get_edge(&self.engine, &req.key)
            .map_err(|e| Status::internal(format!("edge read: {e}")))?
        {
            return Ok(Response::new(ReadResponse {
                found: true,
                value: raw,
                ts: None,
            }));
        }
        Ok(Response::new(ReadResponse {
            found: false,
            value: Vec::new(),
            ts: None,
        }))
    }

    async fn write_inner(
        &self,
        request: Request<WriteRequest>,
    ) -> std::result::Result<Response<WriteResponse>, Status> {
        let req = request.into_inner();
        if req.tx_id != 0 {
            return Err(Status::unimplemented(
                "non-autocommit writes require TxService",
            ));
        }

        // ShardService is the internal kv-shape surface; it has no
        // proto-level idempotency_key on its request type and no
        // TrueTime handle. Idempotency dedupe and MVCC versioning
        // at apply time are wired through the public `Rhizome` API
        // only - peer/tooling traffic here stays live-CF-only.
        let mut cmd = WriteCommand {
            ops: Vec::with_capacity(req.mutations.len()),
            commit_at_ms: 0,
            idempotency_key: Vec::new(),
            idempotency_now_ms: 0,
            idempotency_expires_ms: 0,
        };
        for m in req.mutations {
            cmd.ops.push(mutation_to_op(m)?);
        }

        let mut payload = Vec::with_capacity(cmd.encoded_len());
        cmd.encode(&mut payload)
            .map_err(|e| Status::internal(format!("encode WriteCommand: {e}")))?;

        // `propose(..).await` resolves only after the state machine
        // has applied the entry on this node - so by the time we
        // return, the mutation is durable in bedrock.
        self.raft
            .propose(payload)
            .await
            .map_err(|e| Status::internal(format!("raft propose: {e}")))?;

        Ok(Response::new(WriteResponse { commit_ts: None }))
    }
}

fn is_vertex_key(key: &[u8]) -> bool {
    key.len() == VERTEX_KEY_LEN
}

// `Status` is the same error shape returned by tonic service methods,
// so the size comes with the framework - boxing it here would only
// churn allocations without making the rpc surface any slimmer.
#[allow(clippy::result_large_err)]
fn mutation_to_op(m: Mutation) -> std::result::Result<Op, Status> {
    use rhizome_proto::v1::mutation::Op as MutOp;
    use rhizome_proto::v1::op::Kind;

    match m.op {
        Some(MutOp::Put(kv)) => {
            if is_vertex_key(&kv.key) {
                let vertex = bedrock::value::decode_vertex(&kv.value)
                    .map_err(|e| Status::invalid_argument(e.to_string()))?;
                Ok(Op {
                    kind: Some(Kind::PutVertex(vertex)),
                })
            } else {
                let edge = bedrock::value::decode_edge(&kv.value)
                    .map_err(|e| Status::invalid_argument(e.to_string()))?;
                Ok(Op {
                    kind: Some(Kind::PutEdge(edge)),
                })
            }
        }
        Some(MutOp::Delete(key)) => {
            if is_vertex_key(&key) {
                let id = u64::from_be_bytes(key.try_into().unwrap());
                Ok(Op {
                    kind: Some(Kind::DeleteVertex(VertexDelete { id, cascade: false })),
                })
            } else {
                let (from, edge_type, to) = bedrock::keys::decode_edge_key(&key)
                    .map_err(|e| Status::invalid_argument(e.to_string()))?;
                Ok(Op {
                    kind: Some(Kind::DeleteEdge(EdgeDelete {
                        from,
                        to,
                        edge_type,
                    })),
                })
            }
        }
        None => Err(Status::invalid_argument("mutation missing op")),
    }
}

/// Fetch an edge row by raw `CF_EDGES_OUT` key. `None` when absent.
///
/// **Intentional live read.** This helper
/// is the storage probe behind `ShardService::Read`, which the 2PC
/// lock resolver (`LockResolver`) calls on a remote shard to ask
/// "is the primary entity currently visible at this shard". The
/// answer drives commit/abort decisions for orphan-locked rows; it
/// is *not* a snapshot read for any application-level tx, and
/// callers do not pass an `Hlc`. Live `engine.get_edge` is the
/// correct semantics here - switching to MVCC would either require
/// the resolver to invent a snapshot ts (it has none to invent) or
/// thread one through the wire protocol (cross-cutting +
/// surface change, beyond scope).
fn raw_get_edge(engine: &BedrockEngine, key: &[u8]) -> bedrock::Result<Option<Vec<u8>>> {
    let (from, edge_type, to) = bedrock::keys::decode_edge_key(key)?;
    Ok(engine
        .get_edge(from, &edge_type, to)?
        .map(|e| bedrock::value::encode_edge(&e)))
}

#[cfg(test)]
mod tests {
    use super::*;
    use clockwork_ferryman::{
        BedrockRaftStorage, BedrockStateMachine, GroupRouter, RaftConfig, RaftNode, RaftPeerPool,
    };
    use rhizome_common::hlc::HlcClock;
    use rhizome_proto::v1::{Edge, Mutation, Vertex};
    use std::sync::atomic::{AtomicU64, Ordering};

    static T: AtomicU64 = AtomicU64::new(10_000_000);
    fn ticker() -> u64 {
        T.fetch_add(10, Ordering::Relaxed)
    }

    fn vertex(id: u64) -> Vertex {
        Vertex {
            id,
            vertex_type: "Person".into(),
            properties: vec![],
            embedding: None,
            updated_at: None,
        }
    }

    fn edge(from: u64, to: u64) -> Edge {
        Edge {
            from,
            to,
            edge_type: "KNOWS".into(),
            weight: 1.0,
            properties: vec![],
            updated_at: None,
        }
    }

    async fn state() -> (tempfile::TempDir, ShardServiceState) {
        let dir = tempfile::tempdir().unwrap();
        let engine = BedrockEngine::open(dir.path()).unwrap();
        let mgr = TxManager::with_clock(engine.clone(), HlcClock::with_source(ticker));

        // Single-node raft group so propose -> apply is local and fast.
        let storage = BedrockRaftStorage::new(engine.clone(), 0);
        let sm = BedrockStateMachine::new(engine.clone());
        let cfg = RaftConfig::single_node(1, 0);
        let router = Arc::new(GroupRouter::new());
        let pool = RaftPeerPool::new();
        let handle = RaftNode::spawn(cfg, storage, sm, pool, router)
            .await
            .unwrap();
        handle.campaign().await.unwrap();

        let state = ShardServiceState::new(engine, Arc::new(mgr), Arc::new(handle), Metrics::new());
        (dir, state)
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn write_then_read_vertex() {
        let (_d, state) = state().await;
        let v = vertex(1);
        let kv = KeyValue {
            key: bedrock::keys::vertex_key(1).to_vec(),
            value: bedrock::value::encode_vertex(&v),
        };
        let write = WriteRequest {
            shard_id: 0,
            mutations: vec![Mutation {
                op: Some(rhizome_proto::v1::mutation::Op::Put(kv.clone())),
            }],
            tx_id: 0,
        };
        state.write(Request::new(write)).await.unwrap();

        let read = ReadRequest {
            shard_id: 0,
            key: kv.key.clone(),
            at_ts: None,
        };
        let resp = state.read(Request::new(read)).await.unwrap().into_inner();
        assert!(resp.found);
        assert_eq!(resp.value, kv.value);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn read_missing_vertex_returns_not_found() {
        let (_d, state) = state().await;
        let read = ReadRequest {
            shard_id: 0,
            key: bedrock::keys::vertex_key(99).to_vec(),
            at_ts: None,
        };
        let resp = state.read(Request::new(read)).await.unwrap().into_inner();
        assert!(!resp.found);
        assert!(resp.value.is_empty());
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn delete_vertex_round_trip() {
        let (_d, state) = state().await;
        // put
        let v = vertex(5);
        state
            .write(Request::new(WriteRequest {
                shard_id: 0,
                mutations: vec![Mutation {
                    op: Some(rhizome_proto::v1::mutation::Op::Put(KeyValue {
                        key: bedrock::keys::vertex_key(5).to_vec(),
                        value: bedrock::value::encode_vertex(&v),
                    })),
                }],
                tx_id: 0,
            }))
            .await
            .unwrap();
        // delete
        state
            .write(Request::new(WriteRequest {
                shard_id: 0,
                mutations: vec![Mutation {
                    op: Some(rhizome_proto::v1::mutation::Op::Delete(
                        bedrock::keys::vertex_key(5).to_vec(),
                    )),
                }],
                tx_id: 0,
            }))
            .await
            .unwrap();
        // read
        let resp = state
            .read(Request::new(ReadRequest {
                shard_id: 0,
                key: bedrock::keys::vertex_key(5).to_vec(),
                at_ts: None,
            }))
            .await
            .unwrap()
            .into_inner();
        assert!(!resp.found);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn write_then_read_edge() {
        let (_d, state) = state().await;
        let e = edge(1, 2);
        let key = bedrock::keys::edge_out_key(1, "KNOWS", 2).unwrap();
        let value = bedrock::value::encode_edge(&e);

        state
            .write(Request::new(WriteRequest {
                shard_id: 0,
                mutations: vec![Mutation {
                    op: Some(rhizome_proto::v1::mutation::Op::Put(KeyValue {
                        key: key.clone(),
                        value: value.clone(),
                    })),
                }],
                tx_id: 0,
            }))
            .await
            .unwrap();

        let resp = state
            .read(Request::new(ReadRequest {
                shard_id: 0,
                key,
                at_ts: None,
            }))
            .await
            .unwrap()
            .into_inner();
        assert!(resp.found);
        assert_eq!(resp.value, value);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn non_autocommit_tx_is_rejected() {
        let (_d, state) = state().await;
        let err = state
            .write(Request::new(WriteRequest {
                shard_id: 0,
                mutations: vec![],
                tx_id: 7,
            }))
            .await
            .unwrap_err();
        assert_eq!(err.code(), tonic::Code::Unimplemented);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn mutation_without_op_is_rejected() {
        let (_d, state) = state().await;
        let err = state
            .write(Request::new(WriteRequest {
                shard_id: 0,
                mutations: vec![Mutation { op: None }],
                tx_id: 0,
            }))
            .await
            .unwrap_err();
        assert_eq!(err.code(), tonic::Code::InvalidArgument);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn metrics_count_rpcs_and_errors() {
        let (_d, state) = state().await;
        // One successful read (miss is still OK-coded).
        state
            .read(Request::new(ReadRequest {
                shard_id: 0,
                key: bedrock::keys::vertex_key(404).to_vec(),
                at_ts: None,
            }))
            .await
            .unwrap();
        // One erroring write (non-autocommit tx_id).
        let _ = state
            .write(Request::new(WriteRequest {
                shard_id: 0,
                mutations: vec![],
                tx_id: 9,
            }))
            .await
            .unwrap_err();

        let out = state.metrics.render();
        assert!(out.contains("rhizome_rpc_requests_total 2"), "{out}");
        assert!(out.contains("rhizome_rpc_errors_total 1"), "{out}");
        // Histogram fired at least twice.
        assert!(
            out.contains("rhizome_rpc_duration_seconds_count 2"),
            "{out}"
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn scan_is_unimplemented() {
        let (_d, state) = state().await;
        let err = state
            .scan(Request::new(ScanRequest {
                shard_id: 0,
                prefix: vec![],
                limit: 0,
            }))
            .await
            .unwrap_err();
        assert_eq!(err.code(), tonic::Code::Unimplemented);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn multi_mutation_batch_is_atomic_at_commit() {
        let (_d, state) = state().await;
        let v1 = vertex(1);
        let v2 = vertex(2);
        let e = edge(1, 2);
        let req = WriteRequest {
            shard_id: 0,
            mutations: vec![
                Mutation {
                    op: Some(rhizome_proto::v1::mutation::Op::Put(KeyValue {
                        key: bedrock::keys::vertex_key(1).to_vec(),
                        value: bedrock::value::encode_vertex(&v1),
                    })),
                },
                Mutation {
                    op: Some(rhizome_proto::v1::mutation::Op::Put(KeyValue {
                        key: bedrock::keys::vertex_key(2).to_vec(),
                        value: bedrock::value::encode_vertex(&v2),
                    })),
                },
                Mutation {
                    op: Some(rhizome_proto::v1::mutation::Op::Put(KeyValue {
                        key: bedrock::keys::edge_out_key(1, "KNOWS", 2).unwrap(),
                        value: bedrock::value::encode_edge(&e),
                    })),
                },
            ],
            tx_id: 0,
        };
        state.write(Request::new(req)).await.unwrap();

        for id in [1u64, 2] {
            let resp = state
                .read(Request::new(ReadRequest {
                    shard_id: 0,
                    key: bedrock::keys::vertex_key(id).to_vec(),
                    at_ts: None,
                }))
                .await
                .unwrap()
                .into_inner();
            assert!(resp.found);
        }
        let edge_resp = state
            .read(Request::new(ReadRequest {
                shard_id: 0,
                key: bedrock::keys::edge_out_key(1, "KNOWS", 2).unwrap(),
                at_ts: None,
            }))
            .await
            .unwrap()
            .into_inner();
        assert!(edge_resp.found);
    }
}
