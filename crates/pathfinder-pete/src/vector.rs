//! Vector KNN wrapper.
//!
//! Delegates to `BedrockEngine::knn`, currently a brute-force O(N)
//! scan over `CF_VECTORS`. HNSW can replace this behind the same
//! bedrock signature, so this wrapper does not change at the call
//! sites.
//!
//! The wrapper exists to:
//!   * give the query layer one place to hang query-layer-specific
//!     concerns later (result hydration, per-tenant filters, quotas);
//!   * convert bedrock errors into `PathError`;
//!   * validate `k` and the query vector up-front rather than failing
//!     deep inside the engine.
//!
//! Vectors are not MVCC-versioned - KNN reads live data. Per-version
//! vector storage is a future extension alongside HNSW; until then,
//! vectors mutate in place and snapshot tags on the cursor API are
//! informational.

use bedrock::BedrockEngine;
use tokio_util::sync::CancellationToken;

use crate::error::{PathError, Result};

/// One KNN hit: vertex id and squared L2 distance (smaller is closer).
/// Distances are `f32` to match the stored vector precision.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct KnnHit {
    pub id: u64,
    pub distance: f32,
}

/// Search the `k` nearest vectors to `query`.
///
/// Rejects `k == 0` and empty queries with `PathError::InvalidQuery`
/// - callers that want a "no-op" should skip the call instead of
/// sending a degenerate one.
pub fn knn(engine: &BedrockEngine, query: &[f32], k: usize) -> Result<Vec<KnnHit>> {
    knn_cancellable(engine, query, k, &CancellationToken::new())
}

/// Cancellation-aware KNN. Checks `cancel` before and after the
/// brute-force scan in bedrock. The scan itself is atomic (no
/// mid-scan checkpoint); an HNSW index walker would consult the
/// token per-level.
pub fn knn_cancellable(
    engine: &BedrockEngine,
    query: &[f32],
    k: usize,
    cancel: &CancellationToken,
) -> Result<Vec<KnnHit>> {
    if k == 0 {
        return Err(PathError::InvalidQuery("k must be > 0".into()));
    }
    if query.is_empty() {
        return Err(PathError::InvalidQuery("query vector is empty".into()));
    }
    if cancel.is_cancelled() {
        return Err(PathError::Cancelled("knn".into()));
    }
    let hits = engine.knn(query, k)?;
    if cancel.is_cancelled() {
        return Err(PathError::Cancelled("knn".into()));
    }
    Ok(hits
        .into_iter()
        .map(|(id, distance)| KnnHit { id, distance })
        .collect())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn open() -> (tempfile::TempDir, BedrockEngine) {
        let dir = tempfile::tempdir().unwrap();
        let engine = BedrockEngine::open(dir.path()).unwrap();
        (dir, engine)
    }

    fn seed(engine: &BedrockEngine, data: &[(u64, [f32; 3])]) {
        let mut batch = engine.batch();
        for (id, v) in data {
            batch.put_vector(*id, v).unwrap();
        }
        engine.apply(batch).unwrap();
    }

    #[test]
    fn returns_closest_first() {
        let (_d, engine) = open();
        seed(
            &engine,
            &[
                (1, [0.0, 0.0, 0.0]),
                (2, [1.0, 0.0, 0.0]),
                (3, [5.0, 0.0, 0.0]),
            ],
        );
        let hits = knn(&engine, &[0.1, 0.0, 0.0], 2).unwrap();
        assert_eq!(hits.len(), 2);
        assert_eq!(hits[0].id, 1);
        assert_eq!(hits[1].id, 2);
        assert!(hits[0].distance <= hits[1].distance);
    }

    #[test]
    fn caps_at_k() {
        let (_d, engine) = open();
        seed(
            &engine,
            &[
                (1, [0.0, 0.0, 0.0]),
                (2, [1.0, 1.0, 1.0]),
                (3, [2.0, 2.0, 2.0]),
            ],
        );
        let hits = knn(&engine, &[0.0, 0.0, 0.0], 2).unwrap();
        assert_eq!(hits.len(), 2);
    }

    #[test]
    fn k_larger_than_corpus_returns_all() {
        let (_d, engine) = open();
        seed(&engine, &[(1, [0.0, 0.0, 0.0]), (2, [1.0, 1.0, 1.0])]);
        let hits = knn(&engine, &[0.0, 0.0, 0.0], 10).unwrap();
        assert_eq!(hits.len(), 2);
    }

    #[test]
    fn rejects_zero_k() {
        let (_d, engine) = open();
        let err = knn(&engine, &[0.0, 0.0, 0.0], 0).unwrap_err();
        assert!(matches!(err, PathError::InvalidQuery(_)));
    }

    #[test]
    fn rejects_empty_query() {
        let (_d, engine) = open();
        let err = knn(&engine, &[], 5).unwrap_err();
        assert!(matches!(err, PathError::InvalidQuery(_)));
    }

    #[test]
    fn cancel_fires_before_scan_errors_cancelled() {
        let (_d, engine) = open();
        seed(&engine, &[(1, [0.0, 0.0, 0.0])]);
        let cancel = CancellationToken::new();
        cancel.cancel();
        let err = knn_cancellable(&engine, &[0.0, 0.0, 0.0], 1, &cancel).unwrap_err();
        assert!(matches!(err, PathError::Cancelled(_)));
    }

    #[test]
    fn propagates_dimension_mismatch() {
        let (_d, engine) = open();
        seed(&engine, &[(1, [0.0, 0.0, 0.0])]);
        let err = knn(&engine, &[0.0, 0.0], 1).unwrap_err();
        // bedrock raises DimensionMismatch -> folded into PathError::Bedrock.
        assert!(matches!(err, PathError::Bedrock(_)));
    }
}
