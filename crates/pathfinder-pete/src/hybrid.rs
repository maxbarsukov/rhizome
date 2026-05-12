//! Hybrid queries: graph traversal candidate set x vector KNN.
//!
//! Composition model is **pre-filter**: run the graph traversal to
//! produce a candidate vertex set, then score each candidate's vector
//! against the query and return the top-k. The shape `traversal o knn`
//! matches the "vector search within N hops of X" use case and avoids
//! over-fetching on the ANN side.
//!
//! Callers choose the shape today; a cost-based optimiser would let
//! the planner flip to the inverse post-filter (`knn -> graph check`)
//! when the candidate set is large relative to the vector corpus,
//! behind this same signature.
//!
//! Vertices without a stored vector are silently skipped. Dimension
//! mismatches propagate from `bedrock` as `PathError::Bedrock`.

use bedrock::{BedrockEngine, LockResolver, PrimaryProbe};
use tokio_util::sync::CancellationToken;
use transaxxxtion::Transaction;

use crate::error::{PathError, Result};
use crate::traversal::{traverse_cancellable, TraversalSpec};
use crate::vector::KnnHit;

/// Parameters for a pre-filter hybrid query.
pub struct HybridQuery {
    pub traversal: TraversalSpec,
    pub query: Vec<f32>,
    pub k: usize,
}

/// Run a hybrid query. The traversal's candidate set is scored
/// against `query` and the top `k` hits (smallest L2) are returned
/// in ascending-distance order.
pub fn hybrid<P: PrimaryProbe>(
    tx: &mut Transaction,
    engine: &BedrockEngine,
    resolver: &LockResolver<'_, P>,
    now_ms: u64,
    q: &HybridQuery,
) -> Result<Vec<KnnHit>> {
    hybrid_cancellable(tx, engine, resolver, now_ms, q, &CancellationToken::new())
}

/// Cancellation-aware variant of [`hybrid`]. Forwards `cancel` into
/// the traversal phase and re-checks between scoring batches.
pub fn hybrid_cancellable<P: PrimaryProbe>(
    tx: &mut Transaction,
    engine: &BedrockEngine,
    resolver: &LockResolver<'_, P>,
    now_ms: u64,
    q: &HybridQuery,
    cancel: &CancellationToken,
) -> Result<Vec<KnnHit>> {
    if q.k == 0 {
        return Err(PathError::InvalidQuery("k must be > 0".into()));
    }
    if q.query.is_empty() {
        return Err(PathError::InvalidQuery("query vector is empty".into()));
    }

    let candidates = traverse_cancellable(tx, engine, resolver, now_ms, &q.traversal, cancel)?;
    let mut scored: Vec<KnnHit> = Vec::new();
    for v in candidates {
        if cancel.is_cancelled() {
            return Err(PathError::Cancelled("hybrid".into()));
        }
        let Some(vec) = engine.get_vector(v.id)? else {
            continue;
        };
        if vec.len() != q.query.len() {
            return Err(PathError::Bedrock(
                bedrock::BedrockError::DimensionMismatch {
                    stored: vec.len(),
                    query: q.query.len(),
                },
            ));
        }
        scored.push(KnnHit {
            id: v.id,
            distance: l2_sq(&q.query, &vec),
        });
    }
    scored.sort_by(|a, b| {
        a.distance
            .partial_cmp(&b.distance)
            .unwrap_or(std::cmp::Ordering::Equal)
    });
    scored.truncate(q.k);
    Ok(scored)
}

fn l2_sq(a: &[f32], b: &[f32]) -> f32 {
    a.iter()
        .zip(b.iter())
        .map(|(x, y)| {
            let d = x - y;
            d * d
        })
        .sum()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::traversal::Direction;
    use rhizome_common::hlc::{Hlc, HlcClock};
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

    static T: AtomicU64 = AtomicU64::new(4_000_000);
    fn ticker() -> u64 {
        T.fetch_add(10, Ordering::Relaxed)
    }

    /// Graph: 1 -> 2 -> 3; 1 -> 4; 5 is isolated.
    /// Vectors live on ids 1..=5.
    fn seed() -> (tempfile::TempDir, BedrockEngine, TxManager) {
        let dir = tempfile::tempdir().unwrap();
        let engine = BedrockEngine::open(dir.path()).unwrap();
        let mgr = TxManager::with_clock(engine.clone(), HlcClock::with_source(ticker));

        let mut tx = mgr.begin();
        for id in 1u64..=5 {
            tx.put_vertex(vertex(id, "Person")).unwrap();
        }
        mgr.commit(tx).unwrap();

        let mut batch = engine.batch();
        batch
            .put_edge_versioned(&edge(1, 2), Hlc::new(ticker(), 0))
            .unwrap();
        batch
            .put_edge_versioned(&edge(2, 3), Hlc::new(ticker(), 0))
            .unwrap();
        batch
            .put_edge_versioned(&edge(1, 4), Hlc::new(ticker(), 0))
            .unwrap();
        // Vectors: id=n is at position [n as f32, 0, 0].
        for id in 1u64..=5 {
            #[allow(clippy::cast_precision_loss)]
            let v = [id as f32, 0.0, 0.0];
            batch.put_vector(id, &v).unwrap();
        }
        engine.apply(batch).unwrap();

        (dir, engine, mgr)
    }

    #[test]
    fn knn_restricted_to_traversal_set() {
        let (_d, engine, mgr) = seed();
        let mut tx = mgr.begin();
        // Query is at [5, 0, 0] - 5 is globally closest, but it's NOT
        // reachable from 1, so the hybrid query must not return it.
        let q = HybridQuery {
            traversal: TraversalSpec::new(1),
            query: vec![5.0, 0.0, 0.0],
            k: 5,
        };
        let hits = hybrid(&mut tx, &engine, &LockResolver::local(&engine, 0), 0, &q).unwrap();
        let ids: Vec<u64> = hits.iter().map(|h| h.id).collect();
        assert!(!ids.contains(&5), "isolated vertex must not leak in");
        // Reachable {1,2,3,4}; closest to [5,0,0] among these is 4.
        assert_eq!(hits.first().map(|h| h.id), Some(4));
        mgr.abort(tx);
    }

    #[test]
    fn respects_max_depth() {
        let (_d, engine, mgr) = seed();
        let mut tx = mgr.begin();
        let q = HybridQuery {
            traversal: TraversalSpec::new(1).max_depth(1),
            query: vec![3.0, 0.0, 0.0],
            k: 5,
        };
        let hits = hybrid(&mut tx, &engine, &LockResolver::local(&engine, 0), 0, &q).unwrap();
        // Depth 1 from 1 = {1, 2, 4}. 3 is 2 hops away and must be cut.
        let ids: Vec<u64> = hits.iter().map(|h| h.id).collect();
        assert!(!ids.contains(&3));
        mgr.abort(tx);
    }

    #[test]
    fn truncates_at_k() {
        let (_d, engine, mgr) = seed();
        let mut tx = mgr.begin();
        let q = HybridQuery {
            traversal: TraversalSpec::new(1),
            query: vec![0.0, 0.0, 0.0],
            k: 2,
        };
        let hits = hybrid(&mut tx, &engine, &LockResolver::local(&engine, 0), 0, &q).unwrap();
        assert_eq!(hits.len(), 2);
        // Closest to origin in {1,2,3,4} is 1 then 2.
        assert_eq!(hits[0].id, 1);
        assert_eq!(hits[1].id, 2);
        mgr.abort(tx);
    }

    #[test]
    fn skips_vertices_without_vectors() {
        let (_d, engine, mgr) = seed();
        // Add a vertex with no vector.
        let mut tx = mgr.begin();
        tx.put_vertex(vertex(99, "Person")).unwrap();
        mgr.commit(tx).unwrap();
        let mut edge_batch = engine.batch();
        edge_batch
            .put_edge_versioned(&edge(1, 99), Hlc::new(ticker(), 0))
            .unwrap();
        engine.apply(edge_batch).unwrap();

        let mut tx = mgr.begin();
        let q = HybridQuery {
            traversal: TraversalSpec::new(1),
            query: vec![99.0, 0.0, 0.0],
            k: 5,
        };
        let hits = hybrid(&mut tx, &engine, &LockResolver::local(&engine, 0), 0, &q).unwrap();
        let ids: Vec<u64> = hits.iter().map(|h| h.id).collect();
        assert!(!ids.contains(&99));
        mgr.abort(tx);
    }

    #[test]
    fn rejects_zero_k() {
        let (_d, engine, mgr) = seed();
        let mut tx = mgr.begin();
        let q = HybridQuery {
            traversal: TraversalSpec::new(1),
            query: vec![0.0, 0.0, 0.0],
            k: 0,
        };
        let err = hybrid(&mut tx, &engine, &LockResolver::local(&engine, 0), 0, &q).unwrap_err();
        assert!(matches!(err, PathError::InvalidQuery(_)));
        mgr.abort(tx);
    }

    #[test]
    fn vertex_filter_narrows_candidates() {
        let (_d, engine, mgr) = seed();
        // Re-type id=4 as Bot; ask only for Persons.
        let mut tx = mgr.begin();
        tx.put_vertex(vertex(4, "Bot")).unwrap();
        mgr.commit(tx).unwrap();

        let mut tx = mgr.begin();
        let q = HybridQuery {
            traversal: TraversalSpec::new(1).vertex_filter(|v: &Vertex| v.vertex_type == "Person"),
            query: vec![4.0, 0.0, 0.0],
            k: 5,
        };
        let hits = hybrid(&mut tx, &engine, &LockResolver::local(&engine, 0), 0, &q).unwrap();
        let ids: Vec<u64> = hits.iter().map(|h| h.id).collect();
        assert!(!ids.contains(&4));
        assert!(!ids.contains(&5)); // unreachable
        mgr.abort(tx);
    }

    #[test]
    fn respects_direction() {
        let (_d, engine, mgr) = seed();
        let mut tx = mgr.begin();
        // From id=3 outgoing: just {3}. From id=3 incoming: {3, 2, 1}.
        let outgoing = HybridQuery {
            traversal: TraversalSpec::new(3),
            query: vec![0.0, 0.0, 0.0],
            k: 5,
        };
        assert_eq!(
            hybrid(
                &mut tx,
                &engine,
                &LockResolver::local(&engine, 0),
                0,
                &outgoing
            )
            .unwrap()
            .len(),
            1
        );

        let incoming = HybridQuery {
            traversal: TraversalSpec::new(3).direction(Direction::Incoming),
            query: vec![0.0, 0.0, 0.0],
            k: 5,
        };
        assert_eq!(
            hybrid(
                &mut tx,
                &engine,
                &LockResolver::local(&engine, 0),
                0,
                &incoming
            )
            .unwrap()
            .len(),
            3
        );
        mgr.abort(tx);
    }
}
