//! Acceptance tests for transaction isolation.
//!
//! Covers:
//!   * `test_snapshot_isolation` - T1 reads v, T2 writes v+1, T1 still sees v.
//!   * `test_read_your_writes` - inside a single tx, a post-put read sees the new value.
//!   * `test_commit_is_durable` - stand-in for `test_commit_via_raft`.
//!     The original acceptance was that a commit is replicated through
//!     raft and therefore persists; that flow is wired when this crate
//!     joins the `rhizome-node` binary and the coordinator gets a
//!     `RaftNodeHandle`. Here we exercise the local half of that
//!     guarantee: a commit is durable across engine reopen, matching
//!     what raft would persist once the coordinator proposes the tx's
//!     write set as a state-machine
//!     command.

use std::sync::atomic::{AtomicU64, Ordering};

use bedrock::mvcc::get_vertex_at;
use bedrock::{BedrockEngine, LockResolver};
use rhizome_common::hlc::{Hlc, HlcClock};
use rhizome_proto::v1::Vertex;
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

// Each test gets its own deterministic tick source so concurrent
// test threads (cargo test's default) don't race on a shared ms.
fn make_ticker(seed: u64) -> (&'static AtomicU64, fn() -> u64) {
    // The ticker must be `fn`, so we keep a handful of distinct
    // statics and a matching fn pointer per test.
    static T_SI: AtomicU64 = AtomicU64::new(10_000);
    static T_RYW: AtomicU64 = AtomicU64::new(20_000);
    static T_DUR: AtomicU64 = AtomicU64::new(30_000);

    fn tick_si() -> u64 {
        T_SI.fetch_add(10, Ordering::Relaxed)
    }
    fn tick_ryw() -> u64 {
        T_RYW.fetch_add(10, Ordering::Relaxed)
    }
    fn tick_dur() -> u64 {
        T_DUR.fetch_add(10, Ordering::Relaxed)
    }

    match seed {
        0 => (&T_SI, tick_si),
        1 => (&T_RYW, tick_ryw),
        2 => (&T_DUR, tick_dur),
        _ => unreachable!("only three test seeds defined"),
    }
}

#[test]
fn test_snapshot_isolation() {
    let dir = tempfile::tempdir().unwrap();
    let engine = BedrockEngine::open(dir.path()).unwrap();
    let (_t, ticker) = make_ticker(0);
    let mgr = TxManager::with_clock(engine.clone(), HlcClock::with_source(ticker));

    // Seed: baseline vertex v=1 committed at some earlier ts.
    let mut setup = mgr.begin();
    setup.put_vertex(vertex(1, "v=1")).unwrap();
    mgr.commit(setup).unwrap();

    // T1 starts first - its snapshot pins v=1.
    let mut t1 = mgr.begin();
    let seen_before = t1
        .get_vertex(&engine, &LockResolver::local(&engine, 0), 1, 0)
        .unwrap()
        .unwrap();
    assert_eq!(seen_before, vertex(1, "v=1"));

    // T2 starts after T1, writes v=2, commits.
    let mut t2 = mgr.begin();
    t2.put_vertex(vertex(1, "v=2")).unwrap();
    mgr.commit(t2).unwrap();

    // T1 must STILL see v=1 - snapshot isolation invariant.
    let seen_after = t1
        .get_vertex(&engine, &LockResolver::local(&engine, 0), 1, 0)
        .unwrap()
        .unwrap();
    assert_eq!(
        seen_after,
        vertex(1, "v=1"),
        "snapshot isolation violated: T1 observed T2's post-start write"
    );

    // A fresh reader started after T2 commit sees v=2, confirming the
    // new version is visible at the higher timestamp.
    let mut t3 = mgr.begin();
    let seen_now = t3
        .get_vertex(&engine, &LockResolver::local(&engine, 0), 1, 0)
        .unwrap()
        .unwrap();
    assert_eq!(seen_now, vertex(1, "v=2"));

    mgr.abort(t1);
    mgr.abort(t3);
}

#[test]
fn test_read_your_writes() {
    let dir = tempfile::tempdir().unwrap();
    let engine = BedrockEngine::open(dir.path()).unwrap();
    let (_t, ticker) = make_ticker(1);
    let mgr = TxManager::with_clock(engine.clone(), HlcClock::with_source(ticker));

    let mut tx = mgr.begin();
    // Initially invisible (no version exists yet at start_ts).
    assert!(tx
        .get_vertex(&engine, &LockResolver::local(&engine, 0), 42, 0)
        .unwrap()
        .is_none());

    // After a buffered put, the tx sees its own write.
    tx.put_vertex(vertex(42, "self")).unwrap();
    let seen = tx
        .get_vertex(&engine, &LockResolver::local(&engine, 0), 42, 0)
        .unwrap()
        .unwrap();
    assert_eq!(seen, vertex(42, "self"));

    // Overwriting inside the same tx: last-write-wins from the buffer.
    tx.put_vertex(vertex(42, "self-updated")).unwrap();
    let seen = tx
        .get_vertex(&engine, &LockResolver::local(&engine, 0), 42, 0)
        .unwrap()
        .unwrap();
    assert_eq!(seen, vertex(42, "self-updated"));

    // Delete in the same tx flips it back to "not present".
    tx.delete_vertex(42, true).unwrap();
    assert!(tx
        .get_vertex(&engine, &LockResolver::local(&engine, 0), 42, 0)
        .unwrap()
        .is_none());

    // A concurrent reader sees neither - nothing was committed yet.
    let mut concurrent = mgr.begin();
    assert!(concurrent
        .get_vertex(&engine, &LockResolver::local(&engine, 0), 42, 0)
        .unwrap()
        .is_none());
    mgr.abort(concurrent);

    mgr.abort(tx);
}

#[test]
fn test_commit_is_durable() {
    let dir = tempfile::tempdir().unwrap();
    let commit_ts;
    {
        let engine = BedrockEngine::open(dir.path()).unwrap();
        let (_t, ticker) = make_ticker(2);
        let mgr = TxManager::with_clock(engine.clone(), HlcClock::with_source(ticker));

        let mut tx = mgr.begin();
        tx.put_vertex(vertex(7, "durable")).unwrap();
        tx.put_vertex(vertex(8, "also-durable")).unwrap();
        commit_ts = mgr.commit(tx).unwrap();
    }

    // Reopen the engine from scratch - simulates node restart. A raft
    // follower recovering from its log would see the same post-apply
    // state; the local durability guarantee is the same either way.
    let engine = BedrockEngine::open(dir.path()).unwrap();
    let read_ts = Hlc::new(commit_ts.physical + 1, 0);
    assert_eq!(
        get_vertex_at(&engine, 7, read_ts).unwrap().unwrap(),
        vertex(7, "durable")
    );
    assert_eq!(
        get_vertex_at(&engine, 8, read_ts).unwrap().unwrap(),
        vertex(8, "also-durable")
    );
}
