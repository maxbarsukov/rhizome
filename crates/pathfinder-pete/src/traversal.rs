//! Graph traversal: BFS / DFS over the edge indexes.
//!
//! `TraversalSpec` describes one traversal - start vertex, direction,
//! depth limit, and optional edge/vertex filters - and `traverse` runs
//! it. The implementation is intentionally iterative: a BSP-style
//! batched neighbour-lookup engine is a future perf optimisation;
//! the current single-row-per-frontier-pop is correct and adequate
//! for current depth limits.
//! Streaming results land in the gateway layer; this module returns a
//! `Vec<Vertex>` in visit order so callers can choose to page.
//!
//! ## Semantics
//!
//! * Depth 0 = start vertex only.
//! * Cycle-safe via a visited set keyed by vertex id.
//! * `vertex_filter` that rejects a vertex also cuts that branch -
//!   no exploration continues from a filtered-out vertex. This matches
//!   the typical use case ("traverse only Persons") and avoids paying
//!   for neighbour scans we'd discard anyway.
//! * `edge_filter` prunes individual edges at the neighbour-enumeration
//!   step.
//! * Vertex **and** edge reads are tx-snapshotted (MVCC):
//!   neighbour enumeration uses `bedrock::mvcc::scan_*_edges_at(ts)`,
//!   not the live mirror. `traverse_cancellable` derives `ts` from
//!   `tx.start_ts()`; `traverse_live_cancellable` accepts an explicit
//!   `snapshot_ts` so the autocommit caller can pin reads to a fresh
//!   `TrueTime` midpoint.

use std::collections::{HashSet, VecDeque};

use bedrock::{mvcc, BedrockEngine, LockResolver, PrimaryProbe};
use rhizome_common::hlc::Hlc;
use rhizome_proto::v1::{Edge, Vertex};
use tokio_util::sync::CancellationToken;
use transaxxxtion::Transaction;

use crate::error::{PathError, Result};
use crate::predicate::Predicate;

type EdgePredicate = Box<dyn Fn(&Edge) -> bool + 'static>;
type VertexPredicate = Box<dyn Fn(&Vertex) -> bool + 'static>;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Direction {
    Outgoing,
    Incoming,
    Both,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Strategy {
    BreadthFirst,
    DepthFirst,
}

/// Configuration for a single traversal. Build with `new` then chain
/// builder methods; filters are captured as boxed closures for
/// in-process use, or as a serialisable [`Predicate`] AST for
/// push-down from the wire (gateway -> node).
pub struct TraversalSpec {
    pub start: u64,
    pub direction: Direction,
    pub strategy: Strategy,
    pub max_depth: usize,
    pub edge_filter: Option<EdgePredicate>,
    pub vertex_filter: Option<VertexPredicate>,
    /// Serialisable predicate AST applied to each candidate vertex
    /// before the closure filter. Conjunctive with `vertex_filter`.
    pub vertex_predicate: Option<Predicate>,
    /// Serialisable predicate AST applied to each edge during
    /// neighbour enumeration. Conjunctive with `edge_filter`.
    pub edge_predicate: Option<Predicate>,
    /// When `true`, vertex predicates / filters drop the
    /// vertex from the output stream **but still expand its
    /// neighbours** - the walk passes through filtered vertices.
    /// When `false` (default for tx-bound traversal), a filtered
    /// vertex stops the walk on that branch.
    ///
    /// Used by the production `Rhizome.Traverse` RPC to keep its
    /// historical "filter the result, keep walking" semantics; tests
    /// and other library callers stay on the conservative default.
    pub traverse_through_filtered_vertices: bool,
    /// When `true`, the walk does not push the start vertex
    /// itself into the output. The production `Rhizome.Traverse` RPC
    /// returns only neighbours, not the start; tx-bound traverse
    /// keeps the historical pathfinder behaviour (start is included).
    pub include_start: bool,
    /// Hard cap on the result stream. `0` = unbounded.
    /// The production `Rhizome.Traverse` RPC sets this to 1000 to
    /// match the historical `TRAVERSE_HARD_CAP` and avoid
    /// pathological walks loading megabytes of vertices into the
    /// channel.
    pub max_results: usize,
}

impl TraversalSpec {
    #[must_use]
    pub fn new(start: u64) -> Self {
        Self {
            start,
            direction: Direction::Outgoing,
            strategy: Strategy::BreadthFirst,
            max_depth: usize::MAX,
            edge_filter: None,
            vertex_filter: None,
            vertex_predicate: None,
            edge_predicate: None,
            traverse_through_filtered_vertices: false,
            include_start: true,
            max_results: 0,
        }
    }

    /// See [`TraversalSpec::max_results`].
    #[must_use]
    pub fn max_results(mut self, n: usize) -> Self {
        self.max_results = n;
        self
    }

    /// See [`TraversalSpec::traverse_through_filtered_vertices`].
    #[must_use]
    pub fn traverse_through_filtered_vertices(mut self, on: bool) -> Self {
        self.traverse_through_filtered_vertices = on;
        self
    }

    /// See [`TraversalSpec::include_start`].
    #[must_use]
    pub fn include_start(mut self, on: bool) -> Self {
        self.include_start = on;
        self
    }

    #[must_use]
    pub fn direction(mut self, direction: Direction) -> Self {
        self.direction = direction;
        self
    }

    #[must_use]
    pub fn strategy(mut self, strategy: Strategy) -> Self {
        self.strategy = strategy;
        self
    }

    #[must_use]
    pub fn max_depth(mut self, depth: usize) -> Self {
        self.max_depth = depth;
        self
    }

    #[must_use]
    pub fn edge_filter<F>(mut self, f: F) -> Self
    where
        F: Fn(&Edge) -> bool + 'static,
    {
        self.edge_filter = Some(Box::new(f));
        self
    }

    #[must_use]
    pub fn vertex_filter<F>(mut self, f: F) -> Self
    where
        F: Fn(&Vertex) -> bool + 'static,
    {
        self.vertex_filter = Some(Box::new(f));
        self
    }

    /// Attach a serialisable vertex-side predicate (push-down).
    /// Runs before the closure `vertex_filter` - the final decision is
    /// the conjunction of both.
    #[must_use]
    pub fn vertex_predicate(mut self, pred: Predicate) -> Self {
        self.vertex_predicate = Some(pred);
        self
    }

    /// Attach a serialisable edge-side predicate (push-down).
    /// Runs before the closure `edge_filter` - the final decision is
    /// the conjunction of both.
    #[must_use]
    pub fn edge_predicate(mut self, pred: Predicate) -> Self {
        self.edge_predicate = Some(pred);
        self
    }
}

impl std::fmt::Debug for TraversalSpec {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("TraversalSpec")
            .field("start", &self.start)
            .field("direction", &self.direction)
            .field("strategy", &self.strategy)
            .field("max_depth", &self.max_depth)
            .field("edge_filter", &self.edge_filter.as_ref().map(|_| "<fn>"))
            .field(
                "vertex_filter",
                &self.vertex_filter.as_ref().map(|_| "<fn>"),
            )
            .field("vertex_predicate", &self.vertex_predicate)
            .field("edge_predicate", &self.edge_predicate)
            .field(
                "traverse_through_filtered_vertices",
                &self.traverse_through_filtered_vertices,
            )
            .field("include_start", &self.include_start)
            .field("max_results", &self.max_results)
            .finish()
    }
}

/// Run the traversal defined by `spec`. Returns visited vertices in
/// visit order.
///
/// Equivalent to [`traverse_cancellable`] with a never-fired token -
/// callers that need cooperative cancellation (client disconnects,
/// deadline exceeded) should use that variant directly.
pub fn traverse<P: PrimaryProbe>(
    tx: &mut Transaction,
    engine: &BedrockEngine,
    resolver: &LockResolver<'_, P>,
    now_ms: u64,
    spec: &TraversalSpec,
) -> Result<Vec<Vertex>> {
    traverse_cancellable(
        tx,
        engine,
        resolver,
        now_ms,
        spec,
        &CancellationToken::new(),
    )
}

/// Cancellation-aware traversal. Checks `cancel` on every frontier pop
/// and returns [`PathError::Cancelled`] if the token has been fired.
/// The partial result is discarded - pagination callers that want
/// "best-effort up to cancel" should catch the error and decide.
///
/// Honours the same `include_start`,
/// `traverse_through_filtered_vertices`, and `max_results` spec flags
/// as [`traverse_live_cancellable`]. Without this, the paginated /
/// tx-bound surface would diverge from the streaming
/// `Rhizome.Traverse` RPC: production sets `include_start=false` /
/// `traverse_through_filtered_vertices=true` for historical
/// semantics, and a paginated traversal must mirror those decisions
/// or page-1 will yield a vertex that page-0 (one-shot) never would.
pub fn traverse_cancellable<P: PrimaryProbe>(
    tx: &mut Transaction,
    engine: &BedrockEngine,
    resolver: &LockResolver<'_, P>,
    now_ms: u64,
    spec: &TraversalSpec,
    cancel: &CancellationToken,
) -> Result<Vec<Vertex>> {
    let snapshot_ts = tx.start_ts();
    let mut visited: HashSet<u64> = HashSet::new();
    let mut result: Vec<Vertex> = Vec::new();
    let mut frontier = Frontier::new(spec.strategy);
    frontier.push((spec.start, 0));

    while let Some((id, depth)) = frontier.pop() {
        if cancel.is_cancelled() {
            return Err(PathError::Cancelled("traverse".into()));
        }

        if !visited.insert(id) {
            continue;
        }

        let Some(vertex) = tx.get_vertex(engine, resolver, id, now_ms)? else {
            continue;
        };

        let passes_predicate = spec
            .vertex_predicate
            .as_ref()
            .is_none_or(|p| p.eval_vertex(&vertex));
        let passes_filter = spec.vertex_filter.as_ref().is_none_or(|f| f(&vertex));
        let passes = passes_predicate && passes_filter;

        if !passes && !spec.traverse_through_filtered_vertices {
            continue;
        }

        if passes && (id != spec.start || spec.include_start) {
            result.push(vertex);
            if spec.max_results > 0 && result.len() >= spec.max_results {
                break;
            }
        }

        if depth >= spec.max_depth {
            continue;
        }

        for neighbour in neighbours_of(
            engine,
            id,
            spec.direction,
            snapshot_ts,
            spec.edge_filter.as_deref(),
            spec.edge_predicate.as_ref(),
        )? {
            if !visited.contains(&neighbour) {
                frontier.push((neighbour, depth + 1));
            }
        }
    }

    Ok(result)
}

/// Live-CF traversal - same BFS/DFS shape as
/// [`traverse_cancellable`] but reads vertices directly from
/// `engine.get_vertex` instead of going through a `Transaction`.
/// Used by the autocommit `Rhizome.Traverse` RPC, where there is no
/// tx-bound snapshot. Tx-bound callers should still use
/// [`traverse_cancellable`].
///
/// edge enumeration is tx-snapshotted at `snapshot_ts`. The
/// caller is expected to pin this to a fresh `TrueTime` midpoint at
/// the start of the request - that gives the autocommit traversal
/// a stable view of the graph for its lifetime, just like a
/// Transaction would. Vertex reads are still served by `engine.get_vertex`
/// (live mirror); a vertex that was hard-deleted between
/// `snapshot_ts` and now can disappear mid-walk, which is the same
/// pre-behaviour for vertex paths.
pub fn traverse_live_cancellable(
    engine: &BedrockEngine,
    spec: &TraversalSpec,
    snapshot_ts: Hlc,
    cancel: &CancellationToken,
) -> Result<Vec<Vertex>> {
    let mut visited: HashSet<u64> = HashSet::new();
    let mut result: Vec<Vertex> = Vec::new();
    let mut frontier = Frontier::new(spec.strategy);
    frontier.push((spec.start, 0));

    while let Some((id, depth)) = frontier.pop() {
        if cancel.is_cancelled() {
            return Err(PathError::Cancelled("traverse".into()));
        }

        if !visited.insert(id) {
            continue;
        }

        let Some(vertex) = engine.get_vertex(id)? else {
            continue;
        };

        let passes_predicate = spec
            .vertex_predicate
            .as_ref()
            .is_none_or(|p| p.eval_vertex(&vertex));
        let passes_filter = spec.vertex_filter.as_ref().is_none_or(|f| f(&vertex));
        let passes = passes_predicate && passes_filter;

        if !passes && !spec.traverse_through_filtered_vertices {
            // Default semantics: filter stops the walk on this branch.
            continue;
        }

        if passes && (id != spec.start || spec.include_start) {
            result.push(vertex);
            if spec.max_results > 0 && result.len() >= spec.max_results {
                break;
            }
        }

        if depth >= spec.max_depth {
            continue;
        }

        for neighbour in neighbours_of(
            engine,
            id,
            spec.direction,
            snapshot_ts,
            spec.edge_filter.as_deref(),
            spec.edge_predicate.as_ref(),
        )? {
            if !visited.contains(&neighbour) {
                frontier.push((neighbour, depth + 1));
            }
        }
    }

    Ok(result)
}

enum Frontier {
    Queue(VecDeque<(u64, usize)>),
    Stack(Vec<(u64, usize)>),
}

impl Frontier {
    fn new(strategy: Strategy) -> Self {
        match strategy {
            Strategy::BreadthFirst => Self::Queue(VecDeque::new()),
            Strategy::DepthFirst => Self::Stack(Vec::new()),
        }
    }

    fn push(&mut self, item: (u64, usize)) {
        match self {
            Self::Queue(q) => q.push_back(item),
            Self::Stack(s) => s.push(item),
        }
    }

    fn pop(&mut self) -> Option<(u64, usize)> {
        match self {
            Self::Queue(q) => q.pop_front(),
            Self::Stack(s) => s.pop(),
        }
    }
}

fn neighbours_of(
    engine: &BedrockEngine,
    id: u64,
    direction: Direction,
    snapshot_ts: Hlc,
    edge_filter: Option<&(dyn Fn(&Edge) -> bool + 'static)>,
    edge_predicate: Option<&Predicate>,
) -> Result<Vec<u64>> {
    let accept = |edge: &Edge| -> bool {
        if let Some(pred) = edge_predicate {
            if !pred.eval_edge(edge) {
                return false;
            }
        }
        edge_filter.is_none_or(|f| f(edge))
    };
    let mut out = Vec::new();
    if matches!(direction, Direction::Outgoing | Direction::Both) {
        for edge in mvcc::scan_out_edges_at(engine, id, snapshot_ts)? {
            if accept(&edge) {
                out.push(edge.to);
            }
        }
    }
    if matches!(direction, Direction::Incoming | Direction::Both) {
        for edge in mvcc::scan_in_edges_at(engine, id, snapshot_ts)? {
            if accept(&edge) {
                out.push(edge.from);
            }
        }
    }
    Ok(out)
}

#[cfg(test)]
mod tests {
    use super::*;
    use rhizome_common::hlc::HlcClock;
    use rhizome_proto::v1::{Edge, Vertex};
    use std::sync::atomic::{AtomicU64, Ordering};
    use transaxxxtion::TxManager;

    fn vertex(id: u64, t: &str) -> Vertex {
        Vertex {
            id,
            vertex_type: t.into(),
            properties: vec![],
            embedding: None,
            updated_at: None,
        }
    }
    fn edge(from: u64, to: u64, t: &str) -> Edge {
        Edge {
            from,
            to,
            edge_type: t.into(),
            weight: 1.0,
            properties: vec![],
            updated_at: None,
        }
    }

    static T: AtomicU64 = AtomicU64::new(2_000_000);
    fn ticker() -> u64 {
        T.fetch_add(10, Ordering::Relaxed)
    }

    /// Seeds a small DAG and returns (engine, mgr).
    ///   1 -KNOWS-> 2 -KNOWS-> 3
    ///   1 -LIKES-> 4
    ///   3 -KNOWS-> 4   (4 has two parents)
    ///   5 isolated; 6 only incoming from 5
    fn seed() -> (tempfile::TempDir, BedrockEngine, TxManager) {
        let dir = tempfile::tempdir().unwrap();
        let engine = BedrockEngine::open(dir.path()).unwrap();
        let mgr = TxManager::with_clock(engine.clone(), HlcClock::with_source(ticker));

        let mut tx = mgr.begin();
        for id in 1u64..=6 {
            let kind = if id == 4 { "Bot" } else { "Person" };
            tx.put_vertex(vertex(id, kind)).unwrap();
        }
        mgr.commit(tx).unwrap();

        let mut batch = engine.batch();
        for e in [
            edge(1, 2, "KNOWS"),
            edge(2, 3, "KNOWS"),
            edge(1, 4, "LIKES"),
            edge(3, 4, "KNOWS"),
            edge(5, 6, "KNOWS"),
        ] {
            batch.put_edge_versioned(&e, Hlc::new(ticker(), 0)).unwrap();
        }
        engine.apply(batch).unwrap();

        (dir, engine, mgr)
    }

    fn ids(vs: &[Vertex]) -> Vec<u64> {
        vs.iter().map(|v| v.id).collect()
    }

    #[test]
    fn bfs_outgoing_visits_reachable_vertices() {
        let (_d, engine, mgr) = seed();
        let mut tx = mgr.begin();
        let spec = TraversalSpec::new(1);
        let out = traverse(&mut tx, &engine, &LockResolver::local(&engine, 0), 0, &spec).unwrap();
        // BFS from 1: 1 at depth 0, then {2,4} depth 1, then {3} depth 2, then {4} dedup.
        let visited = ids(&out);
        assert_eq!(visited[0], 1);
        let set: HashSet<_> = visited.into_iter().collect();
        assert_eq!(set, [1, 2, 3, 4].into_iter().collect());
        mgr.abort(tx);
    }

    #[test]
    fn max_depth_caps_exploration() {
        let (_d, engine, mgr) = seed();
        let mut tx = mgr.begin();
        let spec = TraversalSpec::new(1).max_depth(1);
        let visited: HashSet<u64> =
            ids(&traverse(&mut tx, &engine, &LockResolver::local(&engine, 0), 0, &spec).unwrap())
                .into_iter()
                .collect();
        assert_eq!(visited, [1, 2, 4].into_iter().collect());
        mgr.abort(tx);
    }

    #[test]
    fn depth_zero_returns_only_start() {
        let (_d, engine, mgr) = seed();
        let mut tx = mgr.begin();
        let spec = TraversalSpec::new(1).max_depth(0);
        assert_eq!(
            ids(&traverse(&mut tx, &engine, &LockResolver::local(&engine, 0), 0, &spec).unwrap()),
            vec![1]
        );
        mgr.abort(tx);
    }

    #[test]
    fn edge_filter_prunes_neighbours() {
        let (_d, engine, mgr) = seed();
        let mut tx = mgr.begin();
        // Only KNOWS edges - so 1 -> 2 -> 3 -> 4; 1 -LIKES-> 4 excluded.
        let spec = TraversalSpec::new(1).edge_filter(|e: &Edge| e.edge_type == "KNOWS");
        let visited: HashSet<u64> =
            ids(&traverse(&mut tx, &engine, &LockResolver::local(&engine, 0), 0, &spec).unwrap())
                .into_iter()
                .collect();
        assert_eq!(visited, [1, 2, 3, 4].into_iter().collect());
        mgr.abort(tx);
    }

    #[test]
    fn vertex_filter_cuts_branches() {
        let (_d, engine, mgr) = seed();
        let mut tx = mgr.begin();
        // Skip Bots (vertex 4). 4 is filtered out and we don't descend through it;
        // but 3 is still reachable via 1 -> 2 -> 3 independent of 4.
        let spec = TraversalSpec::new(1).vertex_filter(|v: &Vertex| v.vertex_type == "Person");
        let visited: HashSet<u64> =
            ids(&traverse(&mut tx, &engine, &LockResolver::local(&engine, 0), 0, &spec).unwrap())
                .into_iter()
                .collect();
        assert_eq!(visited, [1, 2, 3].into_iter().collect());
        mgr.abort(tx);
    }

    #[test]
    fn direction_incoming_walks_backwards() {
        let (_d, engine, mgr) = seed();
        let mut tx = mgr.begin();
        let spec = TraversalSpec::new(4).direction(Direction::Incoming);
        let visited: HashSet<u64> =
            ids(&traverse(&mut tx, &engine, &LockResolver::local(&engine, 0), 0, &spec).unwrap())
                .into_iter()
                .collect();
        // 4 <- 1 (LIKES); 4 <- 3 (KNOWS) <- 2 (KNOWS) <- 1 (KNOWS).
        assert_eq!(visited, [1, 2, 3, 4].into_iter().collect());
        mgr.abort(tx);
    }

    #[test]
    fn direction_both_handles_cycles_and_dedupes() {
        let (_d, engine, mgr) = seed();
        let mut tx = mgr.begin();
        let spec = TraversalSpec::new(4).direction(Direction::Both);
        let result =
            traverse(&mut tx, &engine, &LockResolver::local(&engine, 0), 0, &spec).unwrap();
        let visited: HashSet<u64> = ids(&result).into_iter().collect();
        assert_eq!(visited, [1, 2, 3, 4].into_iter().collect());
        assert_eq!(result.len(), visited.len(), "no vertex should repeat");
        mgr.abort(tx);
    }

    #[test]
    fn isolated_start_returns_only_itself() {
        let (_d, engine, mgr) = seed();
        let mut tx = mgr.begin();
        let spec = TraversalSpec::new(5).direction(Direction::Incoming);
        assert_eq!(
            ids(&traverse(&mut tx, &engine, &LockResolver::local(&engine, 0), 0, &spec).unwrap()),
            vec![5]
        );
        mgr.abort(tx);
    }

    #[test]
    fn missing_start_vertex_returns_empty() {
        let (_d, engine, mgr) = seed();
        let mut tx = mgr.begin();
        let spec = TraversalSpec::new(9999);
        assert!(
            traverse(&mut tx, &engine, &LockResolver::local(&engine, 0), 0, &spec)
                .unwrap()
                .is_empty()
        );
        mgr.abort(tx);
    }

    #[test]
    fn cancelled_before_start_errors_cancelled() {
        let (_d, engine, mgr) = seed();
        let mut tx = mgr.begin();
        let cancel = CancellationToken::new();
        cancel.cancel();
        let spec = TraversalSpec::new(1);
        let err = traverse_cancellable(
            &mut tx,
            &engine,
            &LockResolver::local(&engine, 0),
            0,
            &spec,
            &cancel,
        )
        .unwrap_err();
        assert!(matches!(err, PathError::Cancelled(_)));
        mgr.abort(tx);
    }

    #[test]
    fn not_cancelled_completes_normally() {
        let (_d, engine, mgr) = seed();
        let mut tx = mgr.begin();
        let cancel = CancellationToken::new();
        let spec = TraversalSpec::new(1);
        let result = traverse_cancellable(
            &mut tx,
            &engine,
            &LockResolver::local(&engine, 0),
            0,
            &spec,
            &cancel,
        )
        .unwrap();
        assert!(!result.is_empty());
        mgr.abort(tx);
    }

    #[test]
    fn dfs_and_bfs_visit_same_set() {
        let (_d, engine, mgr) = seed();
        let mut tx_a = mgr.begin();
        let bfs_ids: HashSet<u64> = ids(&traverse(
            &mut tx_a,
            &engine,
            &LockResolver::local(&engine, 0),
            0,
            &TraversalSpec::new(1).strategy(Strategy::BreadthFirst),
        )
        .unwrap())
        .into_iter()
        .collect();
        mgr.abort(tx_a);

        let mut tx_b = mgr.begin();
        let dfs_ids: HashSet<u64> = ids(&traverse(
            &mut tx_b,
            &engine,
            &LockResolver::local(&engine, 0),
            0,
            &TraversalSpec::new(1).strategy(Strategy::DepthFirst),
        )
        .unwrap())
        .into_iter()
        .collect();
        mgr.abort(tx_b);

        assert_eq!(bfs_ids, dfs_ids);
    }
}
