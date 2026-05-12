//! Point reads: `get_vertex` and `get_edge`.
//!
//! Both reads respect the transaction's snapshot timestamp via
//! `transaxxxtion::Transaction`:
//!
//! * `get_vertex` consults the tx write buffer first (RYW) and then
//!   falls back to an MVCC lookup over `CF_MVCC_VERTICES` at
//!   `tx.start_ts()`.
//! * `get_edge` reads through `mvcc::get_edge_at` over
//!   `CF_MVCC_EDGES` at `tx.start_ts()`. Pre-this was a live
//!   read against `CF_EDGES_OUT`; now that edges are versioned, the
//!   point read is tx-snapshotted in line with traversal.

use bedrock::{mvcc, BedrockEngine, LockResolver, PrimaryProbe};
use rhizome_proto::v1::{Edge, Vertex};
use transaxxxtion::Transaction;

use crate::error::Result;

/// Snapshot read of a vertex. Consults `tx`'s write buffer first
/// (read-your-writes), then probes `CF_LOCK` via `resolver` to roll
/// orphan 2PC writes forward / back, and finally falls back to an
/// MVCC lookup at `tx.start_ts()`. `now_ms` feeds the primary's TTL
/// check inside the probe.
pub fn get_vertex<P: PrimaryProbe>(
    tx: &mut Transaction,
    engine: &BedrockEngine,
    resolver: &LockResolver<'_, P>,
    id: u64,
    now_ms: u64,
) -> Result<Option<Vertex>> {
    Ok(tx.get_vertex(engine, resolver, id, now_ms)?)
}

/// Snapshot read of an outgoing edge..6: pinned to
/// `tx.start_ts()` over `CF_MVCC_EDGES` via `mvcc::get_edge_at`. A
/// concurrent writer that commits a new version after the tx began
/// is invisible; a tombstone written before the tx began hides the
/// edge - exactly the same semantics as `tx.get_vertex` for vertices.
pub fn get_edge(
    tx: &Transaction,
    engine: &BedrockEngine,
    from: u64,
    edge_type: &str,
    to: u64,
) -> Result<Option<Edge>> {
    Ok(mvcc::get_edge_at(
        engine,
        from,
        edge_type,
        to,
        tx.start_ts(),
    )?)
}

#[cfg(test)]
mod tests {
    use super::*;
    use bedrock::LockResolver;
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

    static T: AtomicU64 = AtomicU64::new(1_000_000);
    fn ticker() -> u64 {
        T.fetch_add(10, Ordering::Relaxed)
    }

    fn open() -> (tempfile::TempDir, BedrockEngine, TxManager) {
        let dir = tempfile::tempdir().unwrap();
        let engine = BedrockEngine::open(dir.path()).unwrap();
        let mgr = TxManager::with_clock(engine.clone(), HlcClock::with_source(ticker));
        (dir, engine, mgr)
    }

    #[test]
    fn vertex_read_respects_tx_snapshot() {
        let (_d, engine, mgr) = open();

        let mut setup = mgr.begin();
        setup.put_vertex(vertex(1, "v=1")).unwrap();
        mgr.commit(setup).unwrap();

        let mut reader = mgr.begin();
        // Concurrent write lands after reader's start_ts.
        let mut writer = mgr.begin();
        writer.put_vertex(vertex(1, "v=2")).unwrap();
        mgr.commit(writer).unwrap();

        let resolver = LockResolver::local(&engine, 0);
        let seen = get_vertex(&mut reader, &engine, &resolver, 1, 0)
            .unwrap()
            .unwrap();
        assert_eq!(seen, vertex(1, "v=1"));
        mgr.abort(reader);
    }

    #[test]
    fn vertex_read_sees_read_your_writes() {
        let (_d, engine, mgr) = open();
        let mut tx = mgr.begin();
        tx.put_vertex(vertex(5, "buffered")).unwrap();
        let resolver = LockResolver::local(&engine, 0);
        let seen = get_vertex(&mut tx, &engine, &resolver, 5, 0)
            .unwrap()
            .unwrap();
        assert_eq!(seen, vertex(5, "buffered"));
        mgr.abort(tx);
    }

    #[test]
    fn vertex_read_returns_none_when_absent() {
        let (_d, engine, mgr) = open();
        let mut tx = mgr.begin();
        let resolver = LockResolver::local(&engine, 0);
        assert!(get_vertex(&mut tx, &engine, &resolver, 999, 0)
            .unwrap()
            .is_none());
        mgr.abort(tx);
    }

    #[test]
    fn edge_read_round_trips() {
        let (_d, engine, mgr) = open();
        let mut batch = engine.batch();
        batch
            .put_edge_versioned(&edge(1, 2, "KNOWS"), Hlc::new(ticker(), 0))
            .unwrap();
        engine.apply(batch).unwrap();

        let tx = mgr.begin();
        let e = get_edge(&tx, &engine, 1, "KNOWS", 2).unwrap().unwrap();
        assert_eq!(e, edge(1, 2, "KNOWS"));
        assert!(get_edge(&tx, &engine, 1, "KNOWS", 3).unwrap().is_none());
        assert!(get_edge(&tx, &engine, 1, "LIKES", 2).unwrap().is_none());
        mgr.abort(tx);
    }
}
