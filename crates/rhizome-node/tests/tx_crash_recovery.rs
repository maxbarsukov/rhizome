//! Cross-node crash-recovery integration tests for the
//! `rhizome.v1.TxService` 2PC wire-up.
//!
//! Two tonic `TxService` servers stand in for two shards. Each test
//! drives a Percolator distributed transaction through the gRPC RPCs
//! - `Prepare` / `Commit` / `Abort` - and then simulates a coordinator
//! crash at a specific point so we can verify the orphan-resolution
//! path. The resolver on one shard uses `NetworkPrimaryProbe` (which
//! delegates to the peer's `TxService.Classify`) to learn the primary's
//! fate and either roll forward or roll back its local secondary lock.
//!
//! # Scenarios covered
//!
//! 1. **Committed primary, orphaned secondary** - coordinator landed
//!    Prepare on both shards and committed the primary, but crashed
//!    before committing the secondary. The resolver on the secondary
//!    shard must detect "primary says Committed at `ts_c`" and
//!    materialise the staged intent into MVCC at `ts_c`.
//! 2. **Aborted primary, orphaned secondary** - coordinator crashed
//!    between Prepare phases or explicitly aborted on the primary,
//!    leaving the secondary's lock pointing at a dead primary. The
//!    resolver must drop the secondary lock and leave no MVCC state.
//! 3. **Still-pending primary** - primary lock is still live (within
//!    TTL) so the resolver must report `Pending` and leave the
//!    secondary alone; rolling back prematurely would lose a commit
//!    that the coordinator is about to make.
//! 4. **Happy-path 2-node transaction** - a clean Prepare+Commit
//!    across both shards produces matching MVCC state, with no locks
//!    left behind.

use std::sync::Arc;

use bedrock::lock::{vertex_lock_key, LockOp};
use bedrock::resolver::{
    LocalPrimaryProbe, LockResolver, PrimaryProbe, ResolveReport, TxStatus as BedrockTxStatus,
};
use bedrock::BedrockEngine;
use rhizome_common::hlc::Hlc;
use rhizome_node::{Metrics, TxServiceClassifyChannel, TxServiceState};
use rhizome_proto::v1::tx_service_client::TxServiceClient;
use rhizome_proto::v1::{
    AbortRequest, CommitRequest, Hlc as ProtoHlc, Intent, PrepareRequest, Vertex,
};
use tempfile::TempDir;
use tokio::net::TcpListener;
use tokio::task::JoinHandle;
use tonic::transport::{Channel, Server, Uri};
use tonic::Request;
use transaxxxtion::{ClassifyChannel, NetworkPrimaryProbe};

const INTENT_PUT: u32 = 0;

struct Node {
    _dir: TempDir,
    engine: BedrockEngine,
    shard: u32,
    state: TxServiceState,
    server_task: JoinHandle<()>,
    addr: std::net::SocketAddr,
}

async fn spawn_node(shard: u32) -> Node {
    let dir = tempfile::tempdir().unwrap();
    let engine = BedrockEngine::open(dir.path()).unwrap();
    let state = TxServiceState::new(engine.clone(), shard, Metrics::new());

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let incoming =
        tonic::transport::server::TcpIncoming::from_listener(listener, true, None).unwrap();
    let server_state = state.clone();
    let server_task = tokio::spawn(async move {
        Server::builder()
            .add_service(server_state.into_service())
            .serve_with_incoming(incoming)
            .await
            .unwrap();
    });

    Node {
        _dir: dir,
        engine,
        shard,
        state,
        server_task,
        addr,
    }
}

async fn client_for(addr: std::net::SocketAddr) -> TxServiceClient<Channel> {
    let uri: Uri = format!("http://{addr}").parse().unwrap();
    let channel = Channel::builder(uri).connect().await.unwrap();
    TxServiceClient::new(channel)
}

fn vertex(id: u64, t: &str) -> Vertex {
    Vertex {
        id,
        vertex_type: t.into(),
        properties: vec![],
        embedding: None,
        updated_at: None,
    }
}

fn proto_hlc(ts: Hlc) -> ProtoHlc {
    ProtoHlc {
        physical: ts.physical,
        logical: ts.logical,
    }
}

// The primary's fate in this test suite is decided entirely by how
// we drive the primary's gRPC - we commit it, abort it, or leave it
// in prepare - and the secondary's resolver must agree with whatever
// CF_WRITE/CF_LOCK state we left behind.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn committed_primary_rolls_forward_secondary_via_network_probe() {
    // Shard 0 hosts the primary, shard 1 hosts the secondary.
    let primary = spawn_node(0).await;
    let secondary = spawn_node(1).await;

    let v_primary = vertex(1, "hero");
    let v_secondary = vertex(2, "sidekick");
    let primary_lock_key = vertex_lock_key(v_primary.id).to_vec();
    let secondary_lock_key = vertex_lock_key(v_secondary.id).to_vec();

    let tx_id = 0xABCD_u64;
    let start_ts = Hlc::new(100, 0);
    let commit_ts = Hlc::new(200, 0);

    let mut p_client = client_for(primary.addr).await;
    let mut s_client = client_for(secondary.addr).await;

    // Prepare on primary (intent to Put v_primary).
    let resp = p_client
        .prepare(Request::new(PrepareRequest {
            tx_id,
            shard_id: primary.shard,
            intents: vec![Intent {
                key: primary_lock_key.clone(),
                op_kind: INTENT_PUT,
                payload: bedrock::value::encode_vertex(&v_primary),
            }],
            prepare_ts: Some(proto_hlc(start_ts)),
            primary_shard: primary.shard,
            primary_key: primary_lock_key.clone(),
            ttl_ms: 0,
        }))
        .await
        .unwrap()
        .into_inner();
    assert!(resp.ok);

    // Prepare on secondary (intent to Put v_secondary, primary
    // pointing at primary's lock).
    let resp = s_client
        .prepare(Request::new(PrepareRequest {
            tx_id,
            shard_id: secondary.shard,
            intents: vec![Intent {
                key: secondary_lock_key.clone(),
                op_kind: INTENT_PUT,
                payload: bedrock::value::encode_vertex(&v_secondary),
            }],
            prepare_ts: Some(proto_hlc(start_ts)),
            primary_shard: primary.shard,
            primary_key: primary_lock_key.clone(),
            ttl_ms: 0,
        }))
        .await
        .unwrap()
        .into_inner();
    assert!(resp.ok);

    // Commit the primary - this writes its CF_WRITE decision record.
    // Now simulate a coordinator crash: the secondary never receives
    // Commit, so its lock is left pointing at a committed primary.
    p_client
        .commit(Request::new(CommitRequest {
            tx_id,
            shard_id: primary.shard,
            commit_ts: Some(proto_hlc(commit_ts)),
        }))
        .await
        .unwrap();

    // Primary's write is observable; secondary's lock still present.
    assert!(
        bedrock::mvcc::get_vertex_at(&primary.engine, v_primary.id, commit_ts)
            .unwrap()
            .is_some()
    );
    assert!(secondary.engine.has_lock(&secondary_lock_key).unwrap());

    // Build a NetworkPrimaryProbe on the secondary pointing at the
    // primary's gRPC endpoint. The resolver on the secondary walks
    // its CF_LOCK, finds tx_id, sees primary_shard=0 != local_shard=1,
    // routes the Classify RPC to the primary, learns Committed, and
    // rolls the secondary lock forward.
    let primary_grpc = client_for(primary.addr).await;
    let channel = TxServiceClassifyChannel::new(primary_grpc, tokio::runtime::Handle::current());
    let secondary_engine = secondary.engine.clone();
    let secondary_lock_key_cl = secondary_lock_key.clone();

    let report = tokio::task::spawn_blocking(move || {
        let local = LocalPrimaryProbe::new(&secondary_engine, 1);
        let probe = NetworkPrimaryProbe::new(local, channel, 1);
        let lock = secondary_engine
            .get_lock(&secondary_lock_key_cl)
            .unwrap()
            .unwrap();
        let resolver = LockResolver::new(&secondary_engine, probe);
        resolver.resolve(&secondary_lock_key_cl, &lock, 0).unwrap()
    })
    .await
    .unwrap();

    assert_eq!(report, ResolveReport::RolledForward(commit_ts));
    assert!(!secondary.engine.has_lock(&secondary_lock_key).unwrap());
    let rolled = bedrock::mvcc::get_vertex_at(&secondary.engine, v_secondary.id, commit_ts)
        .unwrap()
        .unwrap();
    assert_eq!(rolled, v_secondary);

    primary.server_task.abort();
    secondary.server_task.abort();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn aborted_primary_rolls_back_secondary_via_network_probe() {
    // Primary on shard 0, secondary on shard 1.
    let primary = spawn_node(0).await;
    let secondary = spawn_node(1).await;

    let v_primary = vertex(11, "victim");
    let v_secondary = vertex(12, "witness");
    let primary_lock_key = vertex_lock_key(v_primary.id).to_vec();
    let secondary_lock_key = vertex_lock_key(v_secondary.id).to_vec();

    let tx_id = 0xBEEF_u64;
    let start_ts = Hlc::new(100, 0);

    let mut p_client = client_for(primary.addr).await;
    let s_client = client_for(secondary.addr).await;

    // Prepare on both.
    for (mut client, shard, key, v) in [
        (
            p_client.clone(),
            primary.shard,
            primary_lock_key.clone(),
            &v_primary,
        ),
        (
            s_client.clone(),
            secondary.shard,
            secondary_lock_key.clone(),
            &v_secondary,
        ),
    ] {
        let resp = client
            .prepare(Request::new(PrepareRequest {
                tx_id,
                shard_id: shard,
                intents: vec![Intent {
                    key,
                    op_kind: INTENT_PUT,
                    payload: bedrock::value::encode_vertex(v),
                }],
                prepare_ts: Some(proto_hlc(start_ts)),
                primary_shard: primary.shard,
                primary_key: primary_lock_key.clone(),
                ttl_ms: 0,
            }))
            .await
            .unwrap()
            .into_inner();
        assert!(resp.ok);
    }

    // Abort the primary (simulates a coordinator that decided to
    // abort after Prepare but crashed before sending Abort to the
    // secondary). The primary's lock is now gone; no CF_WRITE.
    p_client
        .abort(Request::new(AbortRequest {
            tx_id,
            shard_id: primary.shard,
        }))
        .await
        .unwrap();
    assert!(!primary.engine.has_lock(&primary_lock_key).unwrap());

    // Secondary still has its lock - orphan.
    assert!(secondary.engine.has_lock(&secondary_lock_key).unwrap());

    // Resolver on secondary uses NetworkPrimaryProbe -> Classify on
    // primary returns Aborted (no lock, no CF_WRITE) -> secondary
    // rolls back. No MVCC for v_secondary must ever appear.
    let primary_grpc = client_for(primary.addr).await;
    let channel = TxServiceClassifyChannel::new(primary_grpc, tokio::runtime::Handle::current());
    let secondary_engine = secondary.engine.clone();
    let secondary_lock_key_cl = secondary_lock_key.clone();

    let report = tokio::task::spawn_blocking(move || {
        let local = LocalPrimaryProbe::new(&secondary_engine, 1);
        let probe = NetworkPrimaryProbe::new(local, channel, 1);
        let lock = secondary_engine
            .get_lock(&secondary_lock_key_cl)
            .unwrap()
            .unwrap();
        let resolver = LockResolver::new(&secondary_engine, probe);
        resolver
            .resolve(&secondary_lock_key_cl, &lock, 1_000)
            .unwrap()
    })
    .await
    .unwrap();

    assert_eq!(report, ResolveReport::RolledBack);
    assert!(!secondary.engine.has_lock(&secondary_lock_key).unwrap());
    assert!(bedrock::mvcc::get_vertex_at(
        &secondary.engine,
        v_secondary.id,
        Hlc::new(u64::MAX, u32::MAX)
    )
    .unwrap()
    .is_none());

    // Suppress dead_code lint on fields only used via channel drop.
    let _ = (p_client, s_client);
    primary.server_task.abort();
    secondary.server_task.abort();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn pending_primary_leaves_secondary_lock_in_place() {
    let primary = spawn_node(0).await;
    let secondary = spawn_node(1).await;

    let v_primary = vertex(21, "live");
    let v_secondary = vertex(22, "waiting");
    let primary_lock_key = vertex_lock_key(v_primary.id).to_vec();
    let secondary_lock_key = vertex_lock_key(v_secondary.id).to_vec();

    let tx_id = 0xF00D_u64;
    let start_ts = Hlc::new(100, 0);
    // TTL far in the future - lock is very much alive.
    let ttl = 10_000_000_000u64;

    let mut p_client = client_for(primary.addr).await;
    let mut s_client = client_for(secondary.addr).await;

    // Prepare both, then intentionally do NOTHING else - primary lock
    // stays put as a live in-flight tx.
    p_client
        .prepare(Request::new(PrepareRequest {
            tx_id,
            shard_id: primary.shard,
            intents: vec![Intent {
                key: primary_lock_key.clone(),
                op_kind: INTENT_PUT,
                payload: bedrock::value::encode_vertex(&v_primary),
            }],
            prepare_ts: Some(proto_hlc(start_ts)),
            primary_shard: primary.shard,
            primary_key: primary_lock_key.clone(),
            ttl_ms: ttl,
        }))
        .await
        .unwrap();
    s_client
        .prepare(Request::new(PrepareRequest {
            tx_id,
            shard_id: secondary.shard,
            intents: vec![Intent {
                key: secondary_lock_key.clone(),
                op_kind: INTENT_PUT,
                payload: bedrock::value::encode_vertex(&v_secondary),
            }],
            prepare_ts: Some(proto_hlc(start_ts)),
            primary_shard: primary.shard,
            primary_key: primary_lock_key.clone(),
            ttl_ms: ttl,
        }))
        .await
        .unwrap();

    // Resolver must report Pending and leave the secondary lock
    // exactly as it was - rolling back a live tx would drop its
    // committed secondary writes once the coordinator finishes.
    let primary_grpc = client_for(primary.addr).await;
    let channel = TxServiceClassifyChannel::new(primary_grpc, tokio::runtime::Handle::current());
    let secondary_engine = secondary.engine.clone();
    let secondary_lock_key_cl = secondary_lock_key.clone();

    let report = tokio::task::spawn_blocking(move || {
        let local = LocalPrimaryProbe::new(&secondary_engine, 1);
        let probe = NetworkPrimaryProbe::new(local, channel, 1);
        let lock = secondary_engine
            .get_lock(&secondary_lock_key_cl)
            .unwrap()
            .unwrap();
        let resolver = LockResolver::new(&secondary_engine, probe);
        resolver
            .resolve(&secondary_lock_key_cl, &lock, 100)
            .unwrap()
    })
    .await
    .unwrap();

    assert_eq!(report, ResolveReport::Pending);
    let meta = secondary
        .engine
        .get_lock(&secondary_lock_key)
        .unwrap()
        .unwrap();
    assert_eq!(meta.tx_id, tx_id);
    assert!(matches!(meta.op, LockOp::Put(_)));

    primary.server_task.abort();
    secondary.server_task.abort();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn happy_path_two_shard_transaction_commits_symmetrically() {
    let primary = spawn_node(0).await;
    let secondary = spawn_node(1).await;

    let v_primary = vertex(31, "alpha");
    let v_secondary = vertex(32, "beta");
    let primary_lock_key = vertex_lock_key(v_primary.id).to_vec();
    let secondary_lock_key = vertex_lock_key(v_secondary.id).to_vec();

    let tx_id = 0x123_u64;
    let start_ts = Hlc::new(50, 0);
    let commit_ts = Hlc::new(60, 0);

    let p_client = client_for(primary.addr).await;
    let s_client = client_for(secondary.addr).await;

    for (mut client, shard, key, v) in [
        (
            p_client.clone(),
            primary.shard,
            primary_lock_key.clone(),
            &v_primary,
        ),
        (
            s_client.clone(),
            secondary.shard,
            secondary_lock_key.clone(),
            &v_secondary,
        ),
    ] {
        let ok = client
            .prepare(Request::new(PrepareRequest {
                tx_id,
                shard_id: shard,
                intents: vec![Intent {
                    key,
                    op_kind: INTENT_PUT,
                    payload: bedrock::value::encode_vertex(v),
                }],
                prepare_ts: Some(proto_hlc(start_ts)),
                primary_shard: primary.shard,
                primary_key: primary_lock_key.clone(),
                ttl_ms: 0,
            }))
            .await
            .unwrap()
            .into_inner();
        assert!(ok.ok, "prepare on shard {shard}");
    }

    // Commit primary first (decision point), then secondary.
    for (mut client, shard) in [
        (p_client.clone(), primary.shard),
        (s_client.clone(), secondary.shard),
    ] {
        client
            .commit(Request::new(CommitRequest {
                tx_id,
                shard_id: shard,
                commit_ts: Some(proto_hlc(commit_ts)),
            }))
            .await
            .unwrap();
    }

    // Both shards now carry the versioned row at commit_ts and no
    // locks remain.
    assert!(!primary.engine.has_lock(&primary_lock_key).unwrap());
    assert!(!secondary.engine.has_lock(&secondary_lock_key).unwrap());
    let p_val = bedrock::mvcc::get_vertex_at(&primary.engine, v_primary.id, commit_ts).unwrap();
    let s_val = bedrock::mvcc::get_vertex_at(&secondary.engine, v_secondary.id, commit_ts).unwrap();
    assert_eq!(p_val.as_ref(), Some(&v_primary));
    assert_eq!(s_val.as_ref(), Some(&v_secondary));

    let _ = (p_client, s_client);
    primary.server_task.abort();
    secondary.server_task.abort();
}

// Sanity check on the Classify round-trip sitting *underneath* the
// NetworkPrimaryProbe - proves the wire-level answer the probe
// depends on is what we think it is.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn classify_over_grpc_matches_local_probe_answer() {
    let primary = spawn_node(0).await;

    let v = vertex(41, "solo");
    let lock_key = vertex_lock_key(v.id).to_vec();
    let tx_id = 0xCAFE_u64;
    let start_ts = Hlc::new(100, 0);
    let commit_ts = Hlc::new(150, 0);

    let mut client = client_for(primary.addr).await;
    client
        .prepare(Request::new(PrepareRequest {
            tx_id,
            shard_id: primary.shard,
            intents: vec![Intent {
                key: lock_key.clone(),
                op_kind: INTENT_PUT,
                payload: bedrock::value::encode_vertex(&v),
            }],
            prepare_ts: Some(proto_hlc(start_ts)),
            primary_shard: primary.shard,
            primary_key: lock_key.clone(),
            ttl_ms: 0,
        }))
        .await
        .unwrap();
    client
        .commit(Request::new(CommitRequest {
            tx_id,
            shard_id: primary.shard,
            commit_ts: Some(proto_hlc(commit_ts)),
        }))
        .await
        .unwrap();

    // After commit, Classify over gRPC must match what the engine
    // reports locally.
    let channel = TxServiceClassifyChannel::new(client.clone(), tokio::runtime::Handle::current());
    let lock_key_cl = lock_key.clone();
    let via_grpc = tokio::task::spawn_blocking(move || {
        ClassifyChannel::classify(&channel, 0, &lock_key_cl, start_ts, 1_000).unwrap()
    })
    .await
    .unwrap();

    let primary_engine_clone = primary.engine.clone();
    let lock_key_cl2 = lock_key.clone();
    let direct = tokio::task::spawn_blocking(move || {
        let probe = bedrock::resolver::LocalPrimaryProbe::new(&primary_engine_clone, 0);
        probe.classify(0, &lock_key_cl2, start_ts, 1_000).unwrap()
    })
    .await
    .unwrap();

    assert_eq!(via_grpc, direct);
    match via_grpc {
        BedrockTxStatus::Committed { commit_ts: ts, .. } => assert_eq!(ts, commit_ts),
        other => panic!("expected Committed, got {other:?}"),
    }

    // Keep resources alive until the end; abort server cleanly.
    let _ = Arc::new(primary.state);
    primary.server_task.abort();
}
