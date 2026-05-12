//! Loopback integration tests for the gRPC raft transport.
//!
//! Spins up a `RaftTransportService` on a real ephemeral TCP port and
//! exercises both `Step` (bidi envelope stream) and `InstallSnapshot`
//! (client-streaming chunks) against a capturing inbox. Purely
//! transport-level: no raft semantics, no bedrock involvement.

use std::sync::Arc;

use async_trait::async_trait;
use clockwork_ferryman::{
    decode_raft_message, encode_raft_message, ClockworkError, RaftInbox, RaftPeerPool,
    RaftTransportService, Result,
};
use raft::eraftpb::{Message as RaftMessage, MessageType};
use rhizome_proto::v1::{RaftEnvelope, SnapshotChunk};
use tokio::net::TcpListener;
use tokio::sync::Mutex;
use tokio_stream::wrappers::TcpListenerStream;
use tokio_stream::StreamExt;
use tonic::transport::Server;
use tonic::Streaming;

/// Test inbox that records every delivered envelope and every
/// snapshot chunk. Protected by a single `Mutex` so tests can read
/// back the log without coordination.
#[derive(Default)]
struct CapturingInbox {
    envelopes: Mutex<Vec<RaftEnvelope>>,
    chunks: Mutex<Vec<SnapshotChunk>>,
}

#[async_trait]
impl RaftInbox for CapturingInbox {
    async fn deliver(&self, envelope: RaftEnvelope) -> Result<()> {
        self.envelopes.lock().await.push(envelope);
        Ok(())
    }

    async fn install_snapshot(&self, mut chunks: Streaming<SnapshotChunk>) -> Result<()> {
        while let Some(next) = chunks.next().await {
            let c =
                next.map_err(|s| ClockworkError::InvalidState(format!("snapshot stream: {s}")))?;
            self.chunks.lock().await.push(c);
        }
        Ok(())
    }
}

struct Harness {
    pool: RaftPeerPool,
    inbox: Arc<CapturingInbox>,
    _server_task: tokio::task::JoinHandle<()>,
}

async fn spawn_harness(peer_id: u64) -> Harness {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let inbox = Arc::new(CapturingInbox::default());
    let service = RaftTransportService::new(inbox.clone()).into_server();

    let stream = TcpListenerStream::new(listener);
    let server_task = tokio::spawn(async move {
        Server::builder()
            .add_service(service)
            .serve_with_incoming(stream)
            .await
            .unwrap();
    });

    // Yield so the server is ready before we dial.
    tokio::task::yield_now().await;

    let pool = RaftPeerPool::new();
    pool.register_peer(peer_id, format!("http://{addr}")).await;

    Harness {
        pool,
        inbox,
        _server_task: server_task,
    }
}

#[tokio::test]
async fn step_delivers_envelope_to_inbox() {
    let h = spawn_harness(2).await;

    let mut msg = RaftMessage::new();
    msg.set_msg_type(MessageType::MsgHeartbeat);
    msg.set_from(1);
    msg.set_to(2);
    msg.set_term(7);
    let payload = encode_raft_message(&msg).unwrap();

    let env = RaftEnvelope {
        group_id: 42,
        from_node_id: 1,
        to_node_id: 2,
        raft_message: payload,
    };
    h.pool.send(env.clone()).await.unwrap();

    // Wait briefly for the server task to observe the delivery.
    for _ in 0..50 {
        if !h.inbox.envelopes.lock().await.is_empty() {
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    }

    let got = h.inbox.envelopes.lock().await;
    assert_eq!(got.len(), 1);
    assert_eq!(got[0].group_id, 42);
    assert_eq!(got[0].from_node_id, 1);
    assert_eq!(got[0].to_node_id, 2);

    let decoded = decode_raft_message(&got[0].raft_message).unwrap();
    assert_eq!(decoded.get_msg_type(), MessageType::MsgHeartbeat);
    assert_eq!(decoded.get_term(), 7);
}

#[tokio::test]
async fn step_pool_sends_multiple_envelopes_over_single_stream() {
    let h = spawn_harness(2).await;

    for i in 0..5 {
        let mut msg = RaftMessage::new();
        msg.set_msg_type(MessageType::MsgAppend);
        msg.set_from(1);
        msg.set_to(2);
        msg.set_term(i + 1);
        h.pool
            .send(RaftEnvelope {
                group_id: 1,
                from_node_id: 1,
                to_node_id: 2,
                raft_message: encode_raft_message(&msg).unwrap(),
            })
            .await
            .unwrap();
    }

    for _ in 0..100 {
        if h.inbox.envelopes.lock().await.len() == 5 {
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    }
    let got = h.inbox.envelopes.lock().await;
    assert_eq!(got.len(), 5);
    for (i, env) in got.iter().enumerate() {
        let m = decode_raft_message(&env.raft_message).unwrap();
        assert_eq!(m.get_term(), i as u64 + 1);
    }
}

#[tokio::test]
async fn install_snapshot_streams_chunks_in_order() {
    let h = spawn_harness(2).await;

    let chunks = (0u8..3).map(|i| SnapshotChunk {
        group_id: 1,
        snapshot_id: 99,
        offset: u64::from(i) * 8,
        data: vec![i; 8],
        last: i == 2,
        relative_path: "state.sst".into(),
    });
    let stream = tokio_stream::iter(chunks);
    let resp = h.pool.install_snapshot(2, stream).await.unwrap();
    assert!(resp.ok, "install_snapshot returned error: {}", resp.error);

    let got = h.inbox.chunks.lock().await;
    assert_eq!(got.len(), 3);
    assert_eq!(got[0].offset, 0);
    assert_eq!(got[2].offset, 16);
    assert!(got[2].last);
}

#[tokio::test]
async fn send_to_unregistered_peer_errors() {
    let h = spawn_harness(2).await;
    let env = RaftEnvelope {
        group_id: 1,
        from_node_id: 1,
        to_node_id: 99, // not registered
        raft_message: vec![],
    };
    let err = h.pool.send(env).await.unwrap_err();
    assert!(matches!(err, ClockworkError::InvalidState(_)), "{err}");
}
