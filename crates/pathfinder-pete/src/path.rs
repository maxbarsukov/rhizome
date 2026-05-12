//! Shortest path via unweighted BFS.
//!
//! Returns a sequence of vertex ids from `from` to `to` inclusive,
//! or `None` when no path exists within `max_depth` hops. Current
//! implementation ignores `Edge::weight`; weighted shortest path
//! (Dijkstra / A*) is a future extension.
//!
//! Semantics match `traversal`:
//!   * vertex reads go through the transaction's MVCC snapshot;
//!   * **edge reads are tx-snapshotted via `mvcc::scan_*_edges_at`**
//!     - the snapshot Hlc is `tx.start_ts()`;
//!   * `direction` controls which edge mirror we follow;
//!   * `max_depth` caps the number of hops (a path `[a, b]` is one hop).

use std::collections::{HashMap, VecDeque};

use bedrock::{mvcc, BedrockEngine, LockResolver, PrimaryProbe};
use rhizome_common::hlc::Hlc;
use tokio_util::sync::CancellationToken;
use transaxxxtion::Transaction;

use crate::error::{PathError, Result};
use crate::traversal::Direction;

/// Find a shortest path from `from` to `to`. Returns `Some(path)` with
/// `path[0] == from` and `path.last() == Some(&to)`, or `None` when
/// unreachable within `max_depth`.
///
/// `from == to` short-circuits to `Some(vec![from])` only if the start
/// vertex exists in the snapshot.
#[allow(clippy::too_many_arguments)]
pub fn shortest_path<P: PrimaryProbe>(
    tx: &mut Transaction,
    engine: &BedrockEngine,
    resolver: &LockResolver<'_, P>,
    now_ms: u64,
    from: u64,
    to: u64,
    direction: Direction,
    max_depth: usize,
) -> Result<Option<Vec<u64>>> {
    shortest_path_cancellable(
        tx,
        engine,
        resolver,
        now_ms,
        from,
        to,
        direction,
        max_depth,
        &CancellationToken::new(),
    )
}

/// Cancellation-aware shortest-path. Checks `cancel` on each frontier
/// pop and returns [`PathError::Cancelled`] on cooperative abort.
#[allow(clippy::too_many_arguments)]
pub fn shortest_path_cancellable<P: PrimaryProbe>(
    tx: &mut Transaction,
    engine: &BedrockEngine,
    resolver: &LockResolver<'_, P>,
    now_ms: u64,
    from: u64,
    to: u64,
    direction: Direction,
    max_depth: usize,
    cancel: &CancellationToken,
) -> Result<Option<Vec<u64>>> {
    if tx.get_vertex(engine, resolver, from, now_ms)?.is_none() {
        return Ok(None);
    }

    if from == to {
        return Ok(Some(vec![from]));
    }

    let snapshot_ts = tx.start_ts();
    let mut parent: HashMap<u64, u64> = HashMap::new();
    let mut queue: VecDeque<(u64, usize)> = VecDeque::new();
    queue.push_back((from, 0));

    while let Some((id, depth)) = queue.pop_front() {
        if cancel.is_cancelled() {
            return Err(PathError::Cancelled("shortest_path".into()));
        }
        if depth >= max_depth {
            continue;
        }
        for next in neighbours(engine, id, direction, snapshot_ts)? {
            if next == from || parent.contains_key(&next) {
                continue;
            }
            parent.insert(next, id);
            if next == to {
                return Ok(Some(reconstruct(&parent, from, to)));
            }
            queue.push_back((next, depth + 1));
        }
    }

    Ok(None)
}

fn neighbours(
    engine: &BedrockEngine,
    id: u64,
    direction: Direction,
    snapshot_ts: Hlc,
) -> Result<Vec<u64>> {
    let mut out = Vec::new();
    if matches!(direction, Direction::Outgoing | Direction::Both) {
        for e in mvcc::scan_out_edges_at(engine, id, snapshot_ts)? {
            out.push(e.to);
        }
    }
    if matches!(direction, Direction::Incoming | Direction::Both) {
        for e in mvcc::scan_in_edges_at(engine, id, snapshot_ts)? {
            out.push(e.from);
        }
    }
    Ok(out)
}

fn reconstruct(parent: &HashMap<u64, u64>, from: u64, to: u64) -> Vec<u64> {
    let mut path = vec![to];
    let mut cur = to;
    while cur != from {
        cur = parent[&cur];
        path.push(cur);
    }
    path.reverse();
    path
}

#[cfg(test)]
mod tests {
    use super::*;
    use rhizome_common::hlc::HlcClock;
    use rhizome_proto::v1::{Edge, Vertex};
    use std::sync::atomic::{AtomicU64, Ordering};
    use transaxxxtion::TxManager;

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

    static T: AtomicU64 = AtomicU64::new(3_000_000);
    fn ticker() -> u64 {
        T.fetch_add(10, Ordering::Relaxed)
    }

    /// Seed:
    ///   1 -> 2 -> 3 -> 4
    ///   1 -> 5 -> 4      (equal-length alternate)
    ///   6 isolated
    fn seed() -> (tempfile::TempDir, BedrockEngine, TxManager) {
        let dir = tempfile::tempdir().unwrap();
        let engine = BedrockEngine::open(dir.path()).unwrap();
        let mgr = TxManager::with_clock(engine.clone(), HlcClock::with_source(ticker));

        let mut tx = mgr.begin();
        for id in 1u64..=6 {
            tx.put_vertex(vertex(id)).unwrap();
        }
        mgr.commit(tx).unwrap();

        let mut batch = engine.batch();
        for (a, b) in [(1, 2), (2, 3), (3, 4), (1, 5), (5, 4)] {
            batch
                .put_edge_versioned(&edge(a, b), Hlc::new(ticker(), 0))
                .unwrap();
        }
        engine.apply(batch).unwrap();

        (dir, engine, mgr)
    }

    #[test]
    fn finds_direct_neighbour() {
        let (_d, engine, mgr) = seed();
        let mut tx = mgr.begin();
        let p = shortest_path(
            &mut tx,
            &engine,
            &LockResolver::local(&engine, 0),
            0,
            1,
            2,
            Direction::Outgoing,
            10,
        )
        .unwrap();
        assert_eq!(p, Some(vec![1, 2]));
        mgr.abort(tx);
    }

    #[test]
    fn picks_shorter_of_two_paths() {
        let (_d, engine, mgr) = seed();
        let mut tx = mgr.begin();
        let p = shortest_path(
            &mut tx,
            &engine,
            &LockResolver::local(&engine, 0),
            0,
            1,
            4,
            Direction::Outgoing,
            10,
        )
        .unwrap()
        .unwrap();
        // 1->2->3->4 is 3 hops, 1->5->4 is 2 hops; BFS must prefer the 2-hop one.
        assert_eq!(p, vec![1, 5, 4]);
        mgr.abort(tx);
    }

    #[test]
    fn start_equals_target_returns_singleton() {
        let (_d, engine, mgr) = seed();
        let mut tx = mgr.begin();
        let p = shortest_path(
            &mut tx,
            &engine,
            &LockResolver::local(&engine, 0),
            0,
            3,
            3,
            Direction::Outgoing,
            0,
        )
        .unwrap();
        assert_eq!(p, Some(vec![3]));
        mgr.abort(tx);
    }

    #[test]
    fn unreachable_returns_none() {
        let (_d, engine, mgr) = seed();
        let mut tx = mgr.begin();
        let p = shortest_path(
            &mut tx,
            &engine,
            &LockResolver::local(&engine, 0),
            0,
            1,
            6,
            Direction::Outgoing,
            10,
        )
        .unwrap();
        assert!(p.is_none());
        mgr.abort(tx);
    }

    #[test]
    fn max_depth_cuts_off() {
        let (_d, engine, mgr) = seed();
        let mut tx = mgr.begin();
        // Shortest 1->4 is 2 hops (via 5); max_depth=1 must fail, 2 succeeds.
        let p = shortest_path(
            &mut tx,
            &engine,
            &LockResolver::local(&engine, 0),
            0,
            1,
            4,
            Direction::Outgoing,
            1,
        )
        .unwrap();
        assert!(p.is_none());
        let p = shortest_path(
            &mut tx,
            &engine,
            &LockResolver::local(&engine, 0),
            0,
            1,
            4,
            Direction::Outgoing,
            2,
        )
        .unwrap();
        assert!(p.is_some());
        mgr.abort(tx);
    }

    #[test]
    fn incoming_direction_walks_backwards() {
        let (_d, engine, mgr) = seed();
        let mut tx = mgr.begin();
        let p = shortest_path(
            &mut tx,
            &engine,
            &LockResolver::local(&engine, 0),
            0,
            4,
            1,
            Direction::Incoming,
            10,
        )
        .unwrap()
        .unwrap();
        // 4 <- 5 <- 1 is the 2-hop mirror of 1 -> 5 -> 4.
        assert_eq!(p, vec![4, 5, 1]);
        mgr.abort(tx);
    }

    #[test]
    fn cancel_fires_before_search_errors_cancelled() {
        let (_d, engine, mgr) = seed();
        let mut tx = mgr.begin();
        let cancel = CancellationToken::new();
        cancel.cancel();
        let err = shortest_path_cancellable(
            &mut tx,
            &engine,
            &LockResolver::local(&engine, 0),
            0,
            1,
            4,
            Direction::Outgoing,
            10,
            &cancel,
        )
        .unwrap_err();
        assert!(matches!(err, PathError::Cancelled(_)));
        mgr.abort(tx);
    }

    #[test]
    fn missing_source_returns_none() {
        let (_d, engine, mgr) = seed();
        let mut tx = mgr.begin();
        let p = shortest_path(
            &mut tx,
            &engine,
            &LockResolver::local(&engine, 0),
            0,
            9999,
            1,
            Direction::Outgoing,
            10,
        )
        .unwrap();
        assert!(p.is_none());
        mgr.abort(tx);
    }
}
