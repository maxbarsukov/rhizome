//! `rhizome-metastore` - standalone raft node that backs the Rhizome
//! control-plane's replicated metastore.
//!
//! Peers are specified statically in CLI / env because the metastore
//! can't be bootstrapped via etcd (it's meant to *replace* etcd in the
//! deadlock hot-path, ADR-005 Bootstrap). In production we expect 3
//! or 5 replicas, port-forwarded in docker-compose as
//! ms1:7780 / ms2:7781 / ms3:7782.

use std::collections::HashSet;
use std::error::Error;
use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::Arc;

use axum::extract::State;
use axum::http::StatusCode;
use axum::routing::get;
use axum::Router;
use bedrock::BedrockEngine;
use clap::Parser;
use clockwork_ferryman::{
    spawn_raft_compaction_loop, BedrockRaftStorage, CompactionObserver, GroupRouter, RaftConfig,
    RaftNode, RaftNodeHandle, RaftPeerPool, RaftTransportService, TlsContext, TlsMaterial,
};
use rhizome_metastore::{
    service::MetastoreServiceState, state::MetastoreStateMachine, watch::WatchHub, Metrics,
    SharedSm, METASTORE_GROUP_ID,
};
use rhizome_proto::v1::metastore_service_server::MetastoreServiceServer;
use tokio::net::TcpListener;
use tokio_stream::wrappers::TcpListenerStream;
use tonic::transport::Server;
use tracing_subscriber::EnvFilter;

#[derive(Parser, Debug)]
#[command(author, version, about = "Rhizome metastore raft node")]
struct Cli {
    /// Node id within the metastore raft group. Must be non-zero and
    /// present in `--peers`.
    #[arg(long, env = "METASTORE_NODE_ID")]
    id: u64,

    /// Directory for Bedrock state (raft log + `CF_METASTORE`).
    #[arg(long, env = "METASTORE_DATA_DIR")]
    data_dir: std::path::PathBuf,

    /// Comma-separated list of `id@host:port` peers. Example:
    /// `1@ms1:7790,2@ms2:7790,3@ms3:7790`. The port is the
    /// raft-transport (peer-to-peer) port, distinct from the gRPC
    /// client port.
    #[arg(long, env = "METASTORE_PEERS")]
    peers: String,

    /// gRPC bind address for `MetastoreService` (client-facing).
    #[arg(long, env = "METASTORE_GRPC_ADDR", default_value = "0.0.0.0:7780")]
    grpc_addr: SocketAddr,

    /// Raft transport bind address (peer-to-peer).
    #[arg(long, env = "METASTORE_RAFT_ADDR", default_value = "0.0.0.0:7790")]
    raft_addr: SocketAddr,

    /// HTTP bind for `/live`, `/ready`, `/metrics`.
    #[arg(long, env = "METASTORE_HEALTH_ADDR", default_value = "0.0.0.0:7783")]
    health_addr: SocketAddr,

    /// Cadence in seconds for the background raft-log compaction
    /// loop. `0` disables. Default 60 s.
    #[arg(
        long,
        env = "METASTORE_RAFT_COMPACTION_INTERVAL_SECS",
        default_value_t = 60
    )]
    raft_compaction_interval_secs: u64,

    /// Number of most-recent applied entries to keep in
    /// the metastore raft log. Metastore entries are typically ~1 KB
    /// (small `Cmd::Put`/`Delete` commands), so 100 is plenty headroom
    /// without bloating disk. Default 100.
    #[arg(long, env = "METASTORE_RAFT_RETAIN_LOG_ENTRIES", default_value_t = 100)]
    raft_retain_log_entries: u64,

    /// - PEM cert path for both the gRPC client server and the
    /// raft transport server. `--insecure` bypasses TLS entirely.
    #[arg(long, env = "RHIZOME_TLS_CERT_PATH")]
    tls_cert_path: Option<PathBuf>,

    /// - PEM private key matching `tls_cert_path`.
    #[arg(long, env = "RHIZOME_TLS_KEY_PATH")]
    tls_key_path: Option<PathBuf>,

    /// - CA bundle used to verify both peer (raft) and client
    /// (gRPC) certificates.
    #[arg(long, env = "RHIZOME_TLS_CA_PATH")]
    tls_ca_path: Option<PathBuf>,

    /// - explicit opt-in for plaintext mode. Required when none
    /// of the TLS paths are set.
    #[arg(long, env = "RHIZOME_INSECURE", default_value_t = false)]
    insecure: bool,
}

#[derive(Debug, Clone)]
struct ParsedPeer {
    id: u64,
    addr: String,
}

fn parse_peers(raw: &str) -> Result<Vec<ParsedPeer>, String> {
    raw.split(',')
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(|s| {
            let (id_s, addr) = s
                .split_once('@')
                .ok_or_else(|| format!("peer `{s}` missing `@`"))?;
            let id: u64 = id_s.parse().map_err(|e| format!("peer id `{id_s}`: {e}"))?;
            Ok(ParsedPeer {
                id,
                addr: addr.to_string(),
            })
        })
        .collect()
}

#[derive(Clone)]
struct HealthState {
    raft: Arc<RaftNodeHandle>,
    metrics: Metrics,
}

async fn live() -> StatusCode {
    StatusCode::OK
}

async fn ready(State(s): State<HealthState>) -> (StatusCode, String) {
    match s.raft.leader_id().await {
        Ok(id) if id != 0 => (StatusCode::OK, format!("leader={id}")),
        Ok(_) => (StatusCode::SERVICE_UNAVAILABLE, "no leader yet".into()),
        Err(e) => (StatusCode::SERVICE_UNAVAILABLE, format!("{e}")),
    }
}

async fn metrics_text(State(s): State<HealthState>) -> String {
    s.metrics.render_prometheus()
}

async fn serve_health(
    addr: SocketAddr,
    raft: Arc<RaftNodeHandle>,
    metrics: Metrics,
) -> std::io::Result<()> {
    let state = HealthState { raft, metrics };
    let app = Router::new()
        .route("/live", get(live))
        .route("/ready", get(ready))
        .route("/metrics", get(metrics_text))
        .with_state(state);
    let listener = TcpListener::bind(addr).await?;
    axum::serve(listener, app).await
}

#[tokio::main]
#[allow(
    clippy::too_many_lines,
    reason = "linear bin entrypoint - splitting hides the boot sequence"
)]
async fn main() -> Result<(), Box<dyn Error>> {
    tracing_subscriber::fmt()
        .with_env_filter(EnvFilter::try_from_default_env().unwrap_or_else(|_| "info".into()))
        .init();

    let cli = Cli::parse();
    let peers = parse_peers(&cli.peers).map_err(|e| -> Box<dyn Error> { e.into() })?;
    if !peers.iter().any(|p| p.id == cli.id) {
        return Err(format!("self id {} not in peers {peers:?}", cli.id).into());
    }

    // - load mTLS material before any listener binds. Either all
    // three paths are set (mTLS on) or none + --insecure is passed
    // (plaintext fallback). Fail-closed avoids a silent prod regression.
    let tls_paths_set = [&cli.tls_cert_path, &cli.tls_key_path, &cli.tls_ca_path]
        .iter()
        .filter(|p| p.is_some())
        .count();
    let tls_ctx: Option<TlsContext> = match tls_paths_set {
        0 if cli.insecure => None,
        0 => {
            return Err(
                "TLS material missing - pass --tls-cert-path/--tls-key-path/--tls-ca-path \
                 or --insecure to opt into plaintext"
                    .into(),
            );
        }
        3 => {
            if cli.insecure {
                return Err("--insecure is incompatible with TLS material being set".into());
            }
            let material = TlsMaterial::load(
                cli.tls_cert_path.as_ref().unwrap(),
                cli.tls_key_path.as_ref().unwrap(),
                cli.tls_ca_path.as_ref().unwrap(),
                HashSet::new(),
            )?;
            Some(TlsContext::new(material))
        }
        _ => {
            return Err(
                "TLS material partial - supply all of --tls-cert-path/--tls-key-path/--tls-ca-path \
                 or none"
                    .into(),
            );
        }
    };

    // Bedrock + raft storage
    std::fs::create_dir_all(&cli.data_dir)?;
    let engine = BedrockEngine::open(&cli.data_dir)?;
    let storage = BedrockRaftStorage::new(engine, METASTORE_GROUP_ID);

    // Raft transport + peer pool. With mTLS enabled, every peer dial
    // (this is the outbound side - RPCs sent from this metastore node
    // to its peers) wraps in tonic's `ClientTlsConfig`. Scheme on the
    // endpoint URL must match: `http://` for plaintext, `https://` for
    // TLS - otherwise tonic tries h2 plain against an h2/TLS server
    // and the handshake collapses with "h2 protocol error".
    let router = Arc::new(GroupRouter::new());
    let scheme = if tls_ctx.is_some() { "https" } else { "http" };
    let peer_pool = if let Some(ctx) = tls_ctx.as_ref() {
        let client_tls = ctx.snapshot().client_config(None);
        RaftPeerPool::new().with_tls(client_tls)
    } else {
        RaftPeerPool::new()
    };
    for p in &peers {
        if p.id != cli.id {
            peer_pool
                .register_peer(p.id, format!("{scheme}://{}", p.addr))
                .await;
        }
    }

    // State machine (shared between RaftNode and service via SharedSm)
    let watch = Arc::new(WatchHub::default());
    let metrics = Metrics::new();
    let sm_arc = Arc::new(MetastoreStateMachine::new(
        Arc::clone(&watch),
        metrics.clone(),
    ));
    let shared_sm = SharedSm(Arc::clone(&sm_arc));

    let peer_ids: Vec<u64> = peers.iter().map(|p| p.id).collect();
    let cfg = RaftConfig::cluster(cli.id, METASTORE_GROUP_ID, peer_ids);

    let handle = RaftNode::spawn(
        cfg,
        storage,
        shared_sm,
        peer_pool.clone(),
        Arc::clone(&router),
    )
    .await?;
    let handle = Arc::new(handle);

    // Raft transport gRPC server (peer-to-peer). When mTLS is enabled
    // every peer must present a CA-signed cert; bare clients are
    // rejected at the handshake.
    let raft_service = RaftTransportService::new(Arc::clone(&router)).into_server();
    let raft_listener = TcpListener::bind(cli.raft_addr).await?;
    let raft_stream = TcpListenerStream::new(raft_listener);
    let raft_server_tls = tls_ctx.as_ref().map(|ctx| ctx.snapshot().server_config());
    tokio::spawn(async move {
        let serve = match raft_server_tls {
            Some(tls) => Server::builder()
                .tls_config(tls)
                .expect("invalid raft server TLS")
                .add_service(raft_service)
                .serve_with_incoming(raft_stream),
            None => Server::builder()
                .add_service(raft_service)
                .serve_with_incoming(raft_stream),
        };
        let _ = serve.await;
    });

    // Client-facing MetastoreService gRPC server (orchestrator -> ms).
    let service_state = MetastoreServiceState::new(
        Arc::clone(&handle),
        Arc::clone(&sm_arc),
        Arc::clone(&watch),
        metrics.clone(),
        peers
            .iter()
            .filter(|p| p.id != cli.id)
            .map(|p| p.addr.clone())
            .collect(),
    );
    let grpc_listener = TcpListener::bind(cli.grpc_addr).await?;
    let grpc_stream = TcpListenerStream::new(grpc_listener);
    let client_server_tls = tls_ctx.as_ref().map(|ctx| ctx.snapshot().server_config());
    tokio::spawn(async move {
        let svc = MetastoreServiceServer::new(service_state);
        let serve = match client_server_tls {
            Some(tls) => Server::builder()
                .tls_config(tls)
                .expect("invalid client server TLS")
                .add_service(svc)
                .serve_with_incoming(grpc_stream),
            None => Server::builder()
                .add_service(svc)
                .serve_with_incoming(grpc_stream),
        };
        let _ = serve.await;
    });

    // Single-node clusters need a nudge to win the election promptly.
    if peers.len() == 1 {
        let _ = handle.campaign().await;
    }

    // Leader-transitions counter: poll `RaftNodeHandle::leader_id`
    // every 200 ms and bump on every observed change. Cheap, and
    // avoids a deeper raft-internals callback API.
    {
        let metrics_for_poll = metrics.clone();
        let handle_for_poll = Arc::clone(&handle);
        tokio::spawn(async move {
            let mut last: u64 = 0;
            loop {
                if let Ok(cur) = handle_for_poll.leader_id().await {
                    if cur != 0 && cur != last {
                        if last != 0 {
                            metrics_for_poll.inc_leader_transitions();
                        }
                        last = cur;
                    }
                }
                tokio::time::sleep(std::time::Duration::from_millis(200)).await;
            }
        });
    }

    // Background raft-log compaction. Without this loop
    // the metastore's local raft log grows unbounded and a node
    // restart has to replay everything from index 1. The shared
    // upstream loop in `clockwork-ferryman` is parametrised via a
    // free-form observer - here it bumps the metastore's
    // `raft_compactions_total` / `raft_log_entries_dropped_total`
    // counters which surface in `/metrics`.
    let _compaction_shutdown = {
        let metrics_for_compaction = metrics.clone();
        let observer: CompactionObserver = Arc::new(move |report| {
            metrics_for_compaction.record_compaction(report.log_entries_dropped);
        });
        spawn_raft_compaction_loop(
            Arc::clone(&handle),
            cli.raft_compaction_interval_secs,
            cli.raft_retain_log_entries,
            observer,
        )
    };

    tracing::info!(
        id = cli.id,
        grpc = %cli.grpc_addr,
        raft = %cli.raft_addr,
        health = %cli.health_addr,
        peers = %cli.peers,
        "metastore node up"
    );

    serve_health(cli.health_addr, Arc::clone(&handle), metrics).await?;
    Ok(())
}
