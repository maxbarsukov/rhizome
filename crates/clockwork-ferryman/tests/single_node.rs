//! End-to-end test for the single-node `RaftNode` loop.
//!
//! Bootstraps a one-voter cluster, forces a campaign, proposes a
//! batch of entries, and asserts the state machine applied them in
//! order. Transport is exercised end-to-end too: the node pushes messages
//! through a `RaftPeerPool`, but since the cluster has only one voter there
//! is nothing to send - what the test really proves is the
//! ready/persist/apply loop. Multi-node consensus over real TCP is covered
//! by a separate test.

use std::sync::{Arc, Mutex};

use bedrock::BedrockEngine;
use clockwork_ferryman::{
    BedrockRaftStorage, GroupRouter, RaftConfig, RaftNode, RaftPeerPool, Result, StateMachine,
};
use tempfile::TempDir;

/// Collects each applied payload verbatim. Tests read back the
/// order and content after proposals resolve. Uses `std::sync::Mutex`
/// because `StateMachine::apply` is sync by contract - using the
/// tokio Mutex's `blocking_lock` would panic when driven from the
/// node's tokio worker.
#[derive(Default, Clone)]
struct VecSm {
    log: Arc<Mutex<Vec<Vec<u8>>>>,
}

impl StateMachine for VecSm {
    fn apply(&mut self, entry: &[u8]) -> Result<Vec<u8>> {
        let payload = entry.to_vec();
        self.log.lock().unwrap().push(payload.clone());
        Ok(payload)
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
async fn single_node_proposes_and_applies_in_order() {
    let (engine, _d) = engine();
    let storage = BedrockRaftStorage::new(engine, 7);
    let sm = VecSm::default();
    let log_handle = sm.log.clone();

    let cfg = RaftConfig::single_node(1, 7);
    let router = Arc::new(GroupRouter::new());
    let pool = RaftPeerPool::new();

    let handle = RaftNode::spawn(cfg, storage, sm, pool, router)
        .await
        .unwrap();

    handle.campaign().await.unwrap();

    for i in 0u32..5 {
        let payload = format!("op-{i}").into_bytes();
        let echoed = handle.propose(payload.clone()).await.unwrap();
        assert_eq!(echoed, payload);
    }

    {
        let log = log_handle.lock().unwrap();
        assert_eq!(log.len(), 5);
        for (i, bytes) in log.iter().enumerate() {
            assert_eq!(bytes, format!("op-{i}").as_bytes());
        }
    }

    handle.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn node_restarts_and_keeps_committing() {
    // Proves durability of raft state across a restart: HardState, log entries,
    // and ConfState all survive. Snapshot-install via a fresh state machine is
    // covered separately; this test only checks the raft side recovers cleanly
    // and that new proposals extend the log past its pre-restart tip.
    let dir = tempfile::tempdir().unwrap();

    let last_index_before;
    {
        let engine = BedrockEngine::open(dir.path()).unwrap();
        let storage = BedrockRaftStorage::new(engine, 7);
        let sm = VecSm::default();
        let cfg = RaftConfig::single_node(1, 7);
        let router = Arc::new(GroupRouter::new());
        let pool = RaftPeerPool::new();
        let handle = RaftNode::spawn(cfg, storage.clone(), sm, pool, router)
            .await
            .unwrap();
        handle.campaign().await.unwrap();
        handle.propose(b"first".to_vec()).await.unwrap();
        handle.propose(b"second".to_vec()).await.unwrap();
        handle.shutdown().await;
        last_index_before = raft::Storage::last_index(&storage).unwrap();
        assert!(last_index_before >= 2, "two proposals must be in the log");
    }

    let engine = BedrockEngine::open(dir.path()).unwrap();
    let storage = BedrockRaftStorage::new(engine, 7);
    let sm = VecSm::default();
    let log_handle = sm.log.clone();
    let cfg = RaftConfig::single_node(1, 7);
    let router = Arc::new(GroupRouter::new());
    let pool = RaftPeerPool::new();
    let handle = RaftNode::spawn(cfg, storage.clone(), sm, pool, router)
        .await
        .unwrap();
    handle.campaign().await.unwrap();
    handle.propose(b"third".to_vec()).await.unwrap();

    // Fresh SM sees only post-restart proposals; pre-restart entries stay on
    // disk and would be applied by a SM that replays the log on startup.
    {
        let log = log_handle.lock().unwrap();
        assert_eq!(log.len(), 1);
        assert_eq!(log[0], b"third");
    }

    let last_after = raft::Storage::last_index(&storage).unwrap();
    assert!(
        last_after > last_index_before,
        "new proposal must extend the log: before={last_index_before} after={last_after}",
    );
    handle.shutdown().await;
}
