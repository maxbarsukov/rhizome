//! Verifies raft-log compaction is wired through to the
//! production binary's lifecycle, not just available as a library
//! function on `BedrockRaftStorage`.
//!
//! Three properties:
//!
//! 1. `RaftNodeHandle::compact_log(retain)` advances `first_index`
//!    after applying entries - proves the control-channel handler
//!    actually calls `Storage::compact`.
//! 2. The retention window is respected: a `retain` larger than the
//!    applied tail produces a no-op report (`log_entries_dropped =
//!    0`), so a chatty cadence on a quiet cluster doesn't churn the
//!    log.
//! 3. `CompactReport.applied_index` matches the node's current
//!    applied - the report is the only observable for the loop in
//!    `main.rs` to know whether the compaction is actually keeping
//!    up.
//!
//! These tests intentionally drive `RaftNode` directly (not the
//! whole `rhizome-node` binary) because `main.rs`'s loop just calls
//! `compact_log` on a cadence - the wiring being exercised here is
//! identical, and the fast tests stay deterministic.

use std::sync::{Arc, Mutex};

use bedrock::BedrockEngine;
use clockwork_ferryman::{
    BedrockRaftStorage, GroupRouter, RaftConfig, RaftNode, RaftPeerPool, Result, StateMachine,
};
use raft::Storage as RaftStorage;
use tempfile::TempDir;

#[derive(Default, Clone)]
struct EchoSm {
    log: Arc<Mutex<Vec<Vec<u8>>>>,
}

impl StateMachine for EchoSm {
    fn apply(&mut self, entry: &[u8]) -> Result<Vec<u8>> {
        self.log.lock().unwrap().push(entry.to_vec());
        Ok(entry.to_vec())
    }
    fn snapshot(&self) -> Result<Vec<u8>> {
        Ok(Vec::new())
    }
    fn restore(&mut self, _: &[u8]) -> Result<()> {
        Ok(())
    }
}

fn engine() -> (BedrockEngine, TempDir) {
    let dir = tempfile::tempdir().unwrap();
    (BedrockEngine::open(dir.path()).unwrap(), dir)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn compact_log_advances_first_index_after_proposals() {
    let (eng, _d) = engine();
    let storage = BedrockRaftStorage::new(eng, 7);
    let sm = EchoSm::default();

    let cfg = RaftConfig::single_node(1, 7);
    let router = Arc::new(GroupRouter::new());
    let pool = RaftPeerPool::new();
    let handle = RaftNode::spawn(cfg, storage.clone(), sm, pool, router)
        .await
        .unwrap();
    handle.campaign().await.unwrap();

    // 30 proposals + the 1 no-op leader-election entry put `applied`
    // around 31; `retain = 5` should leave entries [27..=31] alive.
    for i in 0u32..30 {
        handle
            .propose(format!("op-{i}").into_bytes())
            .await
            .unwrap();
    }
    let first_before = storage.first_index().unwrap();

    let report = handle.compact_log(5).await.unwrap();

    assert!(
        report.log_entries_dropped > 0,
        "expected entries to be dropped, got {report:?}"
    );
    let first_after = storage.first_index().unwrap();
    assert!(
        first_after > first_before,
        "first_index did not advance: {first_before} -> {first_after}"
    );
    assert_eq!(
        first_after - first_before,
        report.log_entries_dropped,
        "report.dropped {} != first_index delta {}",
        report.log_entries_dropped,
        first_after - first_before
    );
    assert!(
        report.applied_index >= report.compacted_to_index,
        "compacted past applied: applied={} compacted_to={}",
        report.applied_index,
        report.compacted_to_index
    );

    handle.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn compact_log_is_a_noop_when_retain_covers_whole_tail() {
    // Wide retention window must not drop anything - the loop in
    // main.rs runs on a fixed cadence, so a quiet cluster will tick
    // many times with nothing newly compactable. Each of those ticks
    // must complete cleanly with `dropped = 0`.
    let (eng, _d) = engine();
    let storage = BedrockRaftStorage::new(eng, 7);
    let sm = EchoSm::default();
    let handle = RaftNode::spawn(
        RaftConfig::single_node(1, 7),
        storage.clone(),
        sm,
        RaftPeerPool::new(),
        Arc::new(GroupRouter::new()),
    )
    .await
    .unwrap();
    handle.campaign().await.unwrap();

    for i in 0u32..3 {
        handle
            .propose(format!("op-{i}").into_bytes())
            .await
            .unwrap();
    }
    let first_before = storage.first_index().unwrap();

    // retain = 1_000 vastly exceeds applied - nothing to drop.
    let report = handle.compact_log(1_000).await.unwrap();

    assert_eq!(
        report.log_entries_dropped, 0,
        "wide retention dropped entries: {report:?}"
    );
    let first_after = storage.first_index().unwrap();
    assert_eq!(
        first_after, first_before,
        "first_index moved on a no-op compact: {first_before} -> {first_after}"
    );

    handle.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn repeated_compactions_keep_log_bounded_around_retain_size() {
    // Property: after K rounds of `proposexN + compact_log(retain)`,
    // `last_index - first_index < retain + slack`. Catches a
    // regression where the loop "compacts" but doesn't actually
    // shrink the log (e.g. forgets to call `Storage::compact`).
    let (eng, _d) = engine();
    let storage = BedrockRaftStorage::new(eng, 7);
    let sm = EchoSm::default();
    let handle = RaftNode::spawn(
        RaftConfig::single_node(1, 7),
        storage.clone(),
        sm,
        RaftPeerPool::new(),
        Arc::new(GroupRouter::new()),
    )
    .await
    .unwrap();
    handle.campaign().await.unwrap();

    let retain = 4u64;
    for round in 0u32..5 {
        for i in 0u32..10 {
            handle
                .propose(format!("r{round}-op-{i}").into_bytes())
                .await
                .unwrap();
        }
        handle.compact_log(retain).await.unwrap();
    }

    let first = storage.first_index().unwrap();
    let last = storage.last_index().unwrap();
    let live = last - first + 1;
    // Slack +2: one for the leader-election no-op, one for the
    // off-by-one between `applied` and `last_index` while the
    // last propose's apply hasn't necessarily ticked through Ready
    // yet at the moment compact_log returned.
    assert!(
        live <= retain + 2,
        "log not bounded: first={first} last={last} live={live} retain={retain}"
    );

    handle.shutdown().await;
}
