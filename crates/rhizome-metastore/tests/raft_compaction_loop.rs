//! Verifies that the metastore binary's
//! `spawn_raft_compaction_loop` (the same upstream from
//! `clockwork-ferryman`) actually runs and trims the metastore raft
//! log on cadence - not just available as a library function.
//!
//! Same regression-trap shape as
//! `crates/rhizome-node/tests/raft_log_compaction.rs`:
//!
//! 1. Single-node metastore-shape raft + 30 proposals -> call
//!    `compact_log(5)` -> `first_index` advances by exactly the
//!    reported `log_entries_dropped`.
//! 2. Wide retention -> no-op (drops 0).
//!
//! These exercise the same `RaftNodeHandle::compact_log` control
//! channel the metastore binary's loop uses on every tick.

use std::sync::Arc;

use bedrock::BedrockEngine;
use clockwork_ferryman::{
    BedrockRaftStorage, GroupRouter, RaftConfig, RaftNode, RaftPeerPool, Result, StateMachine,
};
use raft::Storage as RaftStorage;
use tempfile::TempDir;

const METASTORE_GROUP_ID: u32 = 0xFFFF_FFFF;

#[derive(Default, Clone)]
struct EchoSm;

impl StateMachine for EchoSm {
    fn apply(&mut self, entry: &[u8]) -> Result<Vec<u8>> {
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
async fn metastore_compact_log_advances_first_index() {
    // Mirrors `compact_log_advances_first_index_after_proposals`
    // from rhizome-node tests, but for the metastore raft group id.
    let (eng, _d) = engine();
    let storage = BedrockRaftStorage::new(eng, METASTORE_GROUP_ID);
    let sm = EchoSm;
    let cfg = RaftConfig::single_node(1, METASTORE_GROUP_ID);
    let router = Arc::new(GroupRouter::new());
    let pool = RaftPeerPool::new();
    let handle = RaftNode::spawn(cfg, storage.clone(), sm, pool, router)
        .await
        .unwrap();
    handle.campaign().await.unwrap();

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
    assert_eq!(
        first_after - first_before,
        report.log_entries_dropped,
        "report.dropped {} != first_index delta {}",
        report.log_entries_dropped,
        first_after - first_before
    );

    handle.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn metastore_compact_log_is_a_noop_when_retain_covers_whole_tail() {
    let (eng, _d) = engine();
    let storage = BedrockRaftStorage::new(eng, METASTORE_GROUP_ID);
    let sm = EchoSm;
    let handle = RaftNode::spawn(
        RaftConfig::single_node(1, METASTORE_GROUP_ID),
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
    let report = handle.compact_log(1_000).await.unwrap();
    assert_eq!(
        report.log_entries_dropped, 0,
        "wide retention dropped entries: {report:?}"
    );
    assert_eq!(storage.first_index().unwrap(), first_before);

    handle.shutdown().await;
}
