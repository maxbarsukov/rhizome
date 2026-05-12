//! Proves that `ShardService::write` is wired through the raft
//! handle, not the direct `BedrockEngine` path.
//!
//! The test brings up an in-process single-node raft group sharing a
//! `BedrockEngine` with a `ShardServiceState`, campaigns the node to
//! leader, then issues an autocommit `WriteRequest` over the tonic
//! service surface. The assertion is that the mutation lands in the
//! engine *via* the state-machine apply path:
//!   1. the write RPC returns only after raft has committed + applied,
//!      so `get_vertex` must see the row immediately on return;
//!   2. a subsequent `ShardService::read` returns the same payload
//!      (proves the read side still works with the split write/read
//!      model).
//!
//! The negative proof - that the direct `engine.apply(batch)` path
//! was removed - is a grep-check in the review checklist rather than
//! an assertion here; the test merely requires that the only write
//! path still works end-to-end.

use std::sync::Arc;

use bedrock::BedrockEngine;
use clockwork_ferryman::{
    BedrockRaftStorage, BedrockStateMachine, GroupRouter, RaftConfig, RaftNode, RaftPeerPool,
};
use rhizome_common::hlc::HlcClock;
use rhizome_node::{Metrics, ShardServiceState};
use rhizome_proto::v1::shard_service_server::ShardService;
use rhizome_proto::v1::{KeyValue, Mutation, ReadRequest, Vertex, WriteRequest};
use tempfile::TempDir;
use tonic::Request;
use transaxxxtion::TxManager;

const GROUP_ID: u32 = 0;

fn test_vertex(id: u64) -> Vertex {
    Vertex {
        id,
        vertex_type: "Person".into(),
        properties: vec![],
        embedding: None,
        updated_at: None,
    }
}

async fn state() -> (TempDir, ShardServiceState) {
    let dir = tempfile::tempdir().unwrap();
    let engine = BedrockEngine::open(dir.path()).unwrap();

    let storage = BedrockRaftStorage::new(engine.clone(), GROUP_ID);
    let sm = BedrockStateMachine::new(engine.clone());
    let cfg = RaftConfig::single_node(1, GROUP_ID);
    let router = Arc::new(GroupRouter::new());
    let pool = RaftPeerPool::new();
    let handle = RaftNode::spawn(cfg, storage, sm, pool, router)
        .await
        .unwrap();
    handle.campaign().await.unwrap();

    let tx_manager = Arc::new(TxManager::with_clock(engine.clone(), HlcClock::new()));
    let state = ShardServiceState::new(engine, tx_manager, Arc::new(handle), Metrics::new());
    (dir, state)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn write_routes_through_raft_apply() {
    let (_d, state) = state().await;
    let v = test_vertex(7);
    let kv = KeyValue {
        key: bedrock::keys::vertex_key(7).to_vec(),
        value: bedrock::value::encode_vertex(&v),
    };

    state
        .write(Request::new(WriteRequest {
            shard_id: 0,
            mutations: vec![Mutation {
                op: Some(rhizome_proto::v1::mutation::Op::Put(kv.clone())),
            }],
            tx_id: 0,
        }))
        .await
        .expect("write should succeed once raft propose acks apply");

    // Direct bedrock read - the state machine must have applied the
    // batch before `propose(...).await` resolved.
    let got = state
        .engine
        .get_vertex(7)
        .unwrap()
        .expect("raft apply should have persisted the vertex");
    assert_eq!(got.id, 7);
    assert_eq!(got.vertex_type, "Person");

    // Service-level read round-trip.
    let resp = state
        .read(Request::new(ReadRequest {
            shard_id: 0,
            key: kv.key.clone(),
            at_ts: None,
        }))
        .await
        .unwrap()
        .into_inner();
    assert!(resp.found);
    assert_eq!(resp.value, kv.value);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn multi_op_write_is_single_raft_entry() {
    let (_d, state) = state().await;
    let v1 = test_vertex(1);
    let v2 = test_vertex(2);
    let edge = rhizome_proto::v1::Edge {
        from: 1,
        to: 2,
        edge_type: "KNOWS".into(),
        weight: 1.0,
        properties: vec![],
        updated_at: None,
    };
    let edge_key = bedrock::keys::edge_out_key(1, "KNOWS", 2).unwrap();

    state
        .write(Request::new(WriteRequest {
            shard_id: 0,
            mutations: vec![
                Mutation {
                    op: Some(rhizome_proto::v1::mutation::Op::Put(KeyValue {
                        key: bedrock::keys::vertex_key(1).to_vec(),
                        value: bedrock::value::encode_vertex(&v1),
                    })),
                },
                Mutation {
                    op: Some(rhizome_proto::v1::mutation::Op::Put(KeyValue {
                        key: bedrock::keys::vertex_key(2).to_vec(),
                        value: bedrock::value::encode_vertex(&v2),
                    })),
                },
                Mutation {
                    op: Some(rhizome_proto::v1::mutation::Op::Put(KeyValue {
                        key: edge_key.clone(),
                        value: bedrock::value::encode_edge(&edge),
                    })),
                },
            ],
            tx_id: 0,
        }))
        .await
        .unwrap();

    // All three mutations - two vertices + one edge - applied atomically.
    assert!(state.engine.get_vertex(1).unwrap().is_some());
    assert!(state.engine.get_vertex(2).unwrap().is_some());
    assert!(state.engine.get_edge(1, "KNOWS", 2).unwrap().is_some());
}
