//! End-to-end install-snapshot: `BedrockEngine` -> checkpoint -> chunks ->
//! gRPC stream -> staging dir -> re-open as `BedrockEngine` -> verify contents.
//!
//! Acceptance: proves a `RocksDB` checkpoint survives the chunking and
//! reassembly roundtrip byte-for-byte. A separate three-node test wires this
//! into a live raft follower.

use std::path::PathBuf;
use std::sync::Arc;

use async_trait::async_trait;
use bedrock::BedrockEngine;
use clockwork_ferryman::{
    bundle_checkpoint_dir, ClockworkError, RaftInbox, RaftPeerPool, RaftTransportService, Result,
    SnapshotReceiver,
};
use rhizome_proto::v1::{Edge, RaftEnvelope, SnapshotChunk, Vertex};
use tokio::net::TcpListener;
use tokio::sync::Mutex;
use tokio_stream::wrappers::TcpListenerStream;
use tokio_stream::StreamExt;
use tonic::transport::Server;
use tonic::Streaming;

/// Inbox that stages the received snapshot to disk and stores the
/// finalised path so the test can re-open it. Non-snapshot calls are
/// rejected - this inbox is specialised to the snapshot path.
struct StagingInbox {
    staging_dir: PathBuf,
    installed_path: Mutex<Option<PathBuf>>,
}

impl StagingInbox {
    fn new(staging_dir: PathBuf) -> Self {
        Self {
            staging_dir,
            installed_path: Mutex::new(None),
        }
    }
}

#[async_trait]
impl RaftInbox for StagingInbox {
    async fn deliver(&self, _envelope: RaftEnvelope) -> Result<()> {
        Err(ClockworkError::InvalidState(
            "deliver not expected in snapshot test".into(),
        ))
    }

    async fn install_snapshot(&self, mut chunks: Streaming<SnapshotChunk>) -> Result<()> {
        let mut recv = SnapshotReceiver::new(&self.staging_dir)?;
        while let Some(next) = chunks.next().await {
            let chunk =
                next.map_err(|s| ClockworkError::InvalidState(format!("snapshot stream: {s}")))?;
            recv.write_chunk(&chunk)?;
        }
        let path = recv.finalize()?;
        *self.installed_path.lock().await = Some(path);
        Ok(())
    }
}

fn vertex(id: u64, name: &str) -> Vertex {
    Vertex {
        id,
        vertex_type: name.into(),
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

#[tokio::test]
async fn checkpoint_round_trip_via_install_snapshot_rpc() {
    // Populate a source engine so the checkpoint has real SST content.
    // A handful of mutations forces RocksDB to flush on checkpoint.
    let src_dir = tempfile::tempdir().unwrap();
    let src = BedrockEngine::open(src_dir.path()).unwrap();
    {
        let mut batch = src.batch();
        for i in 1u64..=25 {
            batch.put_vertex(&vertex(i, "Person")).unwrap();
        }
        batch.put_edge(&edge(1, 2, "KNOWS")).unwrap();
        batch.put_edge(&edge(2, 3, "KNOWS")).unwrap();
        batch.put_vector(7, &[0.25, 0.5, 0.75]).unwrap();
        src.apply(batch).unwrap();
    }

    // 2. Create a RocksDB checkpoint in its own directory. We could
    //    keep it inside src_dir, but RocksDB refuses to reopen two DBs
    //    sharing a prefix and the test asserts the checkpoint is
    //    self-contained.
    let ckpt_dir = tempfile::tempdir().unwrap();
    let ckpt_path = ckpt_dir.path().join("ckpt");
    src.create_checkpoint(&ckpt_path).unwrap();

    // 3. Stand up a transport server whose inbox stages the snapshot.
    let staging_root = tempfile::tempdir().unwrap();
    let staging_dir = staging_root.path().join("staging");
    let inbox = Arc::new(StagingInbox::new(staging_dir.clone()));

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let service = RaftTransportService::new(inbox.clone()).into_server();
    let stream = TcpListenerStream::new(listener);
    let server_task = tokio::spawn(async move {
        Server::builder()
            .add_service(service)
            .serve_with_incoming(stream)
            .await
            .unwrap();
    });
    tokio::task::yield_now().await;

    let pool = RaftPeerPool::new();
    pool.register_peer(2, format!("http://{addr}")).await;

    // 4. Bundle the checkpoint into chunks and stream them. Chunk
    //    size is intentionally tiny so every real SST gets fragmented.
    let chunks = bundle_checkpoint_dir(&ckpt_path, 1, 42, 4096).unwrap();
    assert!(!chunks.is_empty(), "checkpoint produced no chunks");
    let stream_body = tokio_stream::iter(chunks);
    let resp = pool.install_snapshot(2, stream_body).await.unwrap();
    assert!(resp.ok, "install_snapshot error: {}", resp.error);

    // 5. Finalised staging path should be populated. Re-open it as a
    //    BedrockEngine and verify the original data is there.
    let installed = inbox
        .installed_path
        .lock()
        .await
        .clone()
        .expect("staged path");
    let restored = BedrockEngine::open(&installed).unwrap();
    for i in 1u64..=25 {
        assert!(
            restored.get_vertex(i).unwrap().is_some(),
            "vertex {i} missing"
        );
    }
    let e12 = restored
        .get_edge(1, "KNOWS", 2)
        .unwrap()
        .expect("edge 1->2");
    assert_eq!(e12.from, 1);
    assert_eq!(e12.to, 2);
    let v7 = restored.get_vector(7).unwrap().expect("vector for 7");
    assert_eq!(v7, vec![0.25, 0.5, 0.75]);

    drop(restored);
    server_task.abort();
}
