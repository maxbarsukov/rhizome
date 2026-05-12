//! Query layer: graph traversal, shortest-path, vector search, and
//! hybrid queries over `bedrock` + `transaxxxtion`.
//!
//! This crate sits above storage and MVCC: every query takes a live
//! `BedrockEngine` for vector reads and (for vertex/edge reads that
//! must respect transaction isolation) a `transaxxxtion::Transaction`.
//! Both vertices and edges are MVCC-versioned; vectors are
//! not - KNN reads go directly against `CF_VECTORS`. Snapshot-pinned
//! edge enumeration uses `bedrock::mvcc::scan_*_edges_at(ts)` where
//! `ts` is the transaction's `start_ts` (tx-bound) or a fresh
//! `TrueTime` midpoint (autocommit). HNSW can replace the linear KNN
//! scan without changing this surface.
//!
//! Module contents land across several commits:
//!   * `point` - `get_vertex` / `get_edge`.
//!   * `traversal` - BFS/DFS with a configurable spec.
//!   * `path` - BFS-based shortest path.
//!   * `vector` - KNN over `CF_VECTORS`.
//!   * `hybrid` - graph filter + KNN composition.
//!   * `aggregate` - COUNT/SUM/AVG/MIN/MAX/GROUP BY pipeline.
//!   * `cursor` - opaque cursor pagination over traverse/knn.
//!   * `predicate` - serialisable predicate AST for push-down.
//!
//! ## Cancellation
//!
//! Every traversal/KNN entry point has a `*_cancellable` companion
//! that threads a [`tokio_util::sync::CancellationToken`] into the
//! hot loop. The non-cancellable wrappers delegate with a fresh
//! never-fired token - existing call sites stay source-compatible.
//! Cancellation errors surface as [`PathError::Cancelled`] and map
//! to `RhizomeError::Cancelled` -> `tonic::Status::cancelled` at the
//! gateway. Client disconnects are wired at the gRPC layer by
//! watching the response `Sender::closed()`.
//!
//! ## Predicate push-down
//!
//! [`Predicate`] is a serialisable filter AST (`Eq/Ne/Lt/Gt/In/
//! Contains/...` combined with `And/Or/Not`). It's evaluated at the
//! shard-level BFS before results cross the network - gateway ships
//! the proto form on `TraverseRequest`, node compiles it into
//! `TraversalSpec::vertex_predicate` / `edge_predicate` and applies
//! the check inside the hot loop. Closure-based `vertex_filter` /
//! `edge_filter` remain for in-process callers and compose
//! conjunctively with the predicate.

pub mod aggregate;
pub mod cursor;
pub mod error;
pub mod hybrid;
pub mod path;
pub mod point;
pub mod predicate;
pub mod traversal;
pub mod vector;

pub use aggregate::{
    aggregate, AggValue, AggregatePipeline, AggregateResult, AggregateRow, AggregateSpec,
    Aggregator,
};
pub use cursor::{
    knn_paginated, knn_paginated_cancellable, traverse_paginated, traverse_paginated_cancellable,
    Cursor, PageSpec, PaginatedResult,
};
pub use error::{PathError, Result};
pub use hybrid::{hybrid, hybrid_cancellable, HybridQuery};
pub use path::{shortest_path, shortest_path_cancellable};
pub use predicate::{FieldPath, Op, Predicate, Rhs};
pub use traversal::{
    traverse, traverse_cancellable, traverse_live_cancellable, Direction, Strategy, TraversalSpec,
};
pub use vector::{knn, knn_cancellable, KnnHit};
