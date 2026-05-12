//! End-to-end test for `BedrockStateMachine`.
//!
//! Drives a single-node raft group whose state machine is backed by a
//! real `BedrockEngine`, proposes prost-encoded `WriteCommand`s, and
//! verifies the mutations landed in the engine. This is the thinnest
//! vertical slice of rhizome's write path: gRPC/gateway wiring is
//! skipped, but everything below the raft propose API is exercised
//! for real (raft log append, `HardState`, commit, apply, `RocksDB`
//! `WriteBatch`).

use std::sync::Arc;

use bedrock::BedrockEngine;
use clockwork_ferryman::{
    BedrockRaftStorage, BedrockStateMachine, GroupRouter, RaftConfig, RaftNode, RaftPeerPool,
};
use prost::Message;
use rhizome_proto::v1::{
    op::Kind, Edge, Op, VectorPut, VectorValue, Vertex, VertexDelete, WriteCommand,
};
use tempfile::TempDir;

fn engine() -> (BedrockEngine, TempDir) {
    let dir = tempfile::tempdir().unwrap();
    (BedrockEngine::open(dir.path()).unwrap(), dir)
}

fn encode(cmd: &WriteCommand) -> Vec<u8> {
    let mut buf = Vec::with_capacity(cmd.encoded_len());
    cmd.encode(&mut buf).unwrap();
    buf
}

fn vertex_put(id: u64, vertex_type: &str) -> Op {
    Op {
        kind: Some(Kind::PutVertex(Vertex {
            id,
            vertex_type: vertex_type.into(),
            properties: vec![],
            embedding: None,
            updated_at: None,
        })),
    }
}

fn edge_put(from: u64, to: u64, edge_type: &str) -> Op {
    Op {
        kind: Some(Kind::PutEdge(Edge {
            from,
            to,
            edge_type: edge_type.into(),
            weight: 1.0,
            properties: vec![],
            updated_at: None,
        })),
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn put_vertex_is_readable_after_apply() {
    let (engine, _d) = engine();
    let storage = BedrockRaftStorage::new(engine.clone(), 11);
    let sm = BedrockStateMachine::new(engine.clone());

    let cfg = RaftConfig::single_node(1, 11);
    let router = Arc::new(GroupRouter::new());
    let pool = RaftPeerPool::new();
    let handle = RaftNode::spawn(cfg, storage, sm, pool, router)
        .await
        .unwrap();
    handle.campaign().await.unwrap();

    let cmd = WriteCommand {
        ops: vec![vertex_put(42, "Person")],
        ..Default::default()
    };
    handle.propose(encode(&cmd)).await.unwrap();

    let got = engine.get_vertex(42).unwrap().expect("vertex was applied");
    assert_eq!(got.id, 42);
    assert_eq!(got.vertex_type, "Person");

    handle.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn multi_op_batch_is_atomic_and_mirrors_edges() {
    // One raft entry carrying three ops lands as a single RocksDB WriteBatch.
    // Reading back the edge through the `edges_out` mirror exercises the
    // batch path; the in-CF mirror is also written and becomes observable
    // once range scans over it are wired up.
    let (engine, _d) = engine();
    let storage = BedrockRaftStorage::new(engine.clone(), 11);
    let sm = BedrockStateMachine::new(engine.clone());

    let cfg = RaftConfig::single_node(1, 11);
    let router = Arc::new(GroupRouter::new());
    let pool = RaftPeerPool::new();
    let handle = RaftNode::spawn(cfg, storage, sm, pool, router)
        .await
        .unwrap();
    handle.campaign().await.unwrap();

    let cmd = WriteCommand {
        ops: vec![
            vertex_put(1, "Person"),
            vertex_put(2, "Person"),
            edge_put(1, 2, "KNOWS"),
        ],
        ..Default::default()
    };
    handle.propose(encode(&cmd)).await.unwrap();

    assert!(engine.get_vertex(1).unwrap().is_some());
    assert!(engine.get_vertex(2).unwrap().is_some());
    let edge = engine
        .get_edge(1, "KNOWS", 2)
        .unwrap()
        .expect("edge applied");
    assert_eq!(edge.from, 1);
    assert_eq!(edge.to, 2);
    assert_eq!(edge.edge_type, "KNOWS");

    handle.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn cascade_delete_removes_incident_edges() {
    // Create a tiny star around vertex 100, then cascade-delete it and
    // assert the vertex row and every incident edge mirror is gone.
    let (engine, _d) = engine();
    let storage = BedrockRaftStorage::new(engine.clone(), 11);
    let sm = BedrockStateMachine::new(engine.clone());

    let cfg = RaftConfig::single_node(1, 11);
    let router = Arc::new(GroupRouter::new());
    let pool = RaftPeerPool::new();
    let handle = RaftNode::spawn(cfg, storage, sm, pool, router)
        .await
        .unwrap();
    handle.campaign().await.unwrap();

    let setup = WriteCommand {
        ops: vec![
            vertex_put(100, "Hub"),
            vertex_put(101, "Leaf"),
            vertex_put(102, "Leaf"),
            edge_put(100, 101, "LINK"),
            edge_put(102, 100, "LINK"),
        ],
        ..Default::default()
    };
    handle.propose(encode(&setup)).await.unwrap();

    let cascade = WriteCommand {
        ops: vec![Op {
            kind: Some(Kind::DeleteVertex(VertexDelete {
                id: 100,
                cascade: true,
            })),
        }],
        ..Default::default()
    };
    handle.propose(encode(&cascade)).await.unwrap();

    assert!(engine.get_vertex(100).unwrap().is_none());
    assert!(engine.get_edge(100, "LINK", 101).unwrap().is_none());
    assert!(engine.get_edge(102, "LINK", 100).unwrap().is_none());
    assert!(engine.get_vertex(101).unwrap().is_some(), "leaf survives");
    assert!(engine.get_vertex(102).unwrap().is_some(), "leaf survives");

    handle.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn vector_put_and_delete_round_trip() {
    let (engine, _d) = engine();
    let storage = BedrockRaftStorage::new(engine.clone(), 11);
    let sm = BedrockStateMachine::new(engine.clone());

    let cfg = RaftConfig::single_node(1, 11);
    let router = Arc::new(GroupRouter::new());
    let pool = RaftPeerPool::new();
    let handle = RaftNode::spawn(cfg, storage, sm, pool, router)
        .await
        .unwrap();
    handle.campaign().await.unwrap();

    let put = WriteCommand {
        ops: vec![Op {
            kind: Some(Kind::PutVector(VectorPut {
                vertex_id: 7,
                vector: Some(VectorValue {
                    components: vec![0.1, 0.2, 0.3],
                }),
            })),
        }],
        ..Default::default()
    };
    handle.propose(encode(&put)).await.unwrap();
    let stored = engine.get_vector(7).unwrap().expect("vector applied");
    assert_eq!(stored, vec![0.1, 0.2, 0.3]);

    let del = WriteCommand {
        ops: vec![Op {
            kind: Some(Kind::DeleteVector(7)),
        }],
        ..Default::default()
    };
    handle.propose(encode(&del)).await.unwrap();
    assert!(engine.get_vector(7).unwrap().is_none());

    handle.shutdown().await;
}
