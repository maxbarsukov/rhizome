//! `rhizome-node` binary entry point.
//!
//! Boots the full stack:
//!
//! 1. resolve config (defaults < TOML < CLI) and install tracing;
//! 2. open `bedrock` and build the MVCC [`TxManager`];
//! 3. spawn a single raft group (id `0`) with a `BedrockStateMachine`
//!    over `BedrockRaftStorage`;
//! 4. bind the HTTP health server on `health_addr`;
//! 5. register in etcd (skipped when `etcd` is empty - useful for
//!    single-node dev);
//! 6. serve `rhizome.v1.ShardService` on `client_addr` and
//!    `rhizome.v1.RaftTransport` on `peer_addr`;
//! 7. flip readiness true;
//! 8. wait for SIGINT / SIGTERM, then drain (mark unready,
//!    deregister from etcd) and exit.
//!
//! The only new logic this commit owns is the wiring order; every
//! subsystem is already covered by its own crate's tests.
//!
//! Multi-group raft (one group per shard), non-autocommit `TxService`,
//! and Scan streaming are orchestrator-side extensions.

use std::sync::Arc;

use clap::Parser;
use clockwork_ferryman::{
    BedrockRaftStorage, BedrockStateMachine, GroupRouter, RaftConfig, RaftNode, RaftPeerPool,
    RaftTransportService,
};
use rhizome_common::hlc::HlcClock;
use rhizome_node::bootstrap::bootstrap_raft_peers;
use rhizome_node::cli::Cli;
use rhizome_node::config::NodeConfig;
use rhizome_node::transport::tls::{TlsContext, TlsMaterial};
use rhizome_node::{
    build_truetime, spawn_idempotency_gc, spawn_lock_cleanup, spawn_mvcc_retention,
    spawn_raft_compaction, spawn_tombstone_gc, AutonomyApplier, AutonomyApplierConfig,
    ControlServiceState, DeadlockReporter, DeadlockReporterConfig, DeadlockServiceState,
    EtcdRegistry, GrpcProbeDispatch, GrpcSink, InMemoryRegistry, Metrics, NodeEntry, NodeError,
    ProbeDispatch, ProbeHandler, ProbeInitiator, Readiness, Registry, RegistryShardResolver,
    Result, RhizomeServiceState, ShardEntry, ShardLocator, ShardServiceState, TxRegistry,
    WaitGraphShardLocator,
};
use tokio::net::TcpListener;
use tokio::signal;
use tokio::sync::oneshot;
use tonic::transport::Server;
use tracing::{error, info, warn};
use transaxxxtion::deadlock::CrossShardWaitSink;
use transaxxxtion::ProbeDedup;

/// The single shard/group every node participates in today.
/// Multi-group raft (one `RaftNode` per shard on each node) is the
/// natural extension when multiple shards live on one node.
const SHARD_GROUP_ID: u32 = 0;

#[tokio::main(flavor = "multi_thread")]
#[allow(clippy::too_many_lines)]
async fn main() -> Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new("info")),
        )
        .init();

    let cli = Cli::parse();
    let cfg = NodeConfig::resolve(&cli)?;
    info!(
        id = cfg.id,
        data_dir = %cfg.data_dir.display(),
        client_addr = %cfg.client_addr,
        peer_addr = %cfg.peer_addr,
        advertise_client_addr = %cfg.advertise_client_addr,
        advertise_peer_addr = %cfg.advertise_peer_addr,
        health_addr = %cfg.health_addr,
        etcd = ?cfg.etcd,
        truetime_source = ?cfg.truetime.source,
        truetime_epsilon_ms = cfg.truetime.epsilon_ms,
        "rhizome-node config resolved"
    );

    // mTLS. `cfg.tls` is `Some(_)` when --tls-cert/--tls-key/
    // --tls-ca are all configured; `None` means --insecure was set
    // (CI/dev only). Loading happens here so a missing/unreadable file
    // fails the binary at boot, not on first peer dial.
    let tls_ctx: Option<TlsContext> = match cfg.tls.as_ref() {
        Some(t) => {
            let material = TlsMaterial::load(
                &t.cert_path,
                &t.key_path,
                &t.ca_path,
                t.expected_cns.iter().cloned().collect(),
            )
            .map_err(|e| NodeError::Runtime(format!("load TLS material: {e}")))?;
            info!(
                cert = %t.cert_path.display(),
                ca = %t.ca_path.display(),
                expected_cns = ?t.expected_cns,
                "mTLS enabled"
            );
            Some(TlsContext::new(material))
        }
        None => {
            warn!("mTLS DISABLED (--insecure) - node-to-node traffic in clear; production deploys must run with TLS");
            None
        }
    };

    // Metrics registry. Cloned into anything that wants to record; the
    // original stays owned by the axum router and renders `/metrics`.
    // Built before the TrueTime oracle so `build_truetime` can wrap the
    // chosen source in the metric-recording decorator.
    let metrics = Metrics::new();

    // TrueTime oracle. Mandatory in the production binary so
    // commit-wait provides external consistency (see ADR-002).
    // The factory wraps the chosen source (NTP / PTP / mock) in an
    // instrumented decorator that records every commit-wait into
    // `rhizome_commit_wait_duration_seconds`.
    let truetime = build_truetime(&cfg.truetime, &metrics)?;

    // Storage + MVCC. The raw `TxManager` is built first so we can grab
    // its `LocalWaitGraph` handle - the CMH fast-path wires a
    // `ProbeInitiator` against it, then `with_probe_sink` finalises the
    // manager before we wrap it in `Arc`. The TrueTime oracle is bound
    // here so every commit (single-shard or 2PC) honours commit-wait
    // before ACK; HLC stays the timestamp source per ADR-002.
    let engine = bedrock::BedrockEngine::open(&cfg.data_dir)?;
    let tx_manager_raw = transaxxxtion::TxManager::with_clock_and_truetime(
        engine.clone(),
        HlcClock::new(),
        truetime.clone(),
    );
    let wait_graph = tx_manager_raw.wait_graph().clone();

    // Readiness starts false; flipped true once all listeners bound.
    let readiness = Readiness::new();

    // Sample the raft-log CF size into a gauge on a slow cadence; the
    // Prometheus scrape always sees a fresh value without paying the
    // property cost on the hot path.
    spawn_raft_log_size_sampler(engine.clone(), metrics.clone());

    // Optional etcd registration. Empty endpoint list means local dev.
    // Done *before* raft bootstrap so self is visible to other nodes
    // that bootstrap concurrently.
    let registry = register_in_etcd(&cfg).await?;

    // Registry handle for subsystems that take an `Arc<dyn Registry>`
    // (CMH fast-path dispatcher, autonomy applier). In single-node dev
    // (no etcd) we fall back to an empty in-memory registry so the
    // resolver still compiles - it just never resolves any peer shard.
    let registry_arc: Arc<dyn Registry> = match &registry {
        Some(reg) => Arc::new(reg.clone()),
        None => Arc::new(InMemoryRegistry::new()),
    };

    // CMH fast-path: resolver -> dispatcher -> probe initiator -> sink
    // into TxManager. The initiator owns a tokio task bounded by
    // `OUTBOX_CAPACITY`; cross-shard waits observed by `Transaction`
    // funnel through its `CrossShardWaitSink` impl.
    let resolver = Arc::new(RegistryShardResolver::new(registry_arc.clone()));
    let dispatcher: Arc<dyn ProbeDispatch> = {
        let mut d = GrpcProbeDispatch::new(resolver);
        if let Some(ctx) = &tls_ctx {
            d = d.with_tls(ctx.snapshot().client_config(None));
        }
        Arc::new(d)
    };
    let probe_initiator = Arc::new(ProbeInitiator::spawn(
        SHARD_GROUP_ID,
        wait_graph.clone(),
        dispatcher.clone(),
        metrics.clone(),
    ));
    let probe_sink: Arc<dyn CrossShardWaitSink> = probe_initiator.clone();
    // every transaction handed out by the manager inherits a
    // sink that increments rhizome_lock_probe_outcomes_total{kind=...}
    // on each read-path lock-probe classification.
    let lock_outcome_sink: Arc<dyn transaxxxtion::LockProbeOutcomeSink> = Arc::new(
        rhizome_node::metrics::LockProbeOutcomeAdapter::new(metrics.clone()),
    );
    let tx_manager = Arc::new(
        tx_manager_raw
            .with_probe_sink(SHARD_GROUP_ID, probe_sink)
            .with_lock_outcome_sink(lock_outcome_sink),
    );

    // Probe receive-side handler. Recurses into itself for local
    // holders and dispatches cross-shard probes via the same
    // `GrpcProbeDispatch` as the initiator.
    let shard_locator: Arc<dyn ShardLocator> = Arc::new(WaitGraphShardLocator::new(
        SHARD_GROUP_ID,
        wait_graph.clone(),
    ));
    let probe_handler = Arc::new(ProbeHandler {
        local_shard: SHARD_GROUP_ID,
        wait_graph,
        dedup: Arc::new(ProbeDedup::default()),
        dispatcher,
        shard_locator,
        metrics: metrics.clone(),
    });

    // Raft: router is both the inbox for `RaftTransport` and the
    // fan-out point for inbound envelopes to local groups. The peer
    // pool is populated from the registry - see `bootstrap_raft_peers`.
    let router = Arc::new(GroupRouter::new());
    let peer_pool = {
        let mut p = RaftPeerPool::new();
        if let Some(ctx) = &tls_ctx {
            p = p.with_tls(ctx.snapshot().client_config(None));
        }
        p
    };

    let raft_handle = bootstrap_raft_group(
        &cfg,
        engine.clone(),
        registry.as_ref(),
        router.clone(),
        &peer_pool,
        metrics.clone(),
        tls_ctx.is_some(),
    )
    .await?;

    let applier_shutdown = spawn_autonomy_applier(
        cfg.id,
        registry.as_ref(),
        &raft_handle,
        &peer_pool,
        tls_ctx.is_some(),
    );

    let leader_publisher_shutdown = spawn_leader_publisher(cfg.id, registry.as_ref(), &raft_handle);

    // Interactive-tx registry: tracks begin/commit/abort sessions
    // driven through `rhizome.v1.Rhizome.{BeginTx,CommitTx,AbortTx}`.
    // Shares the same `TxManager` so sessions visible via the public
    // API and the internal 2PC path observe the same clock, conflict
    // graph, and wait graph. Holds a clone of `raft_handle` so
    // `commit` proposes buffered writes as a `WriteCommand` through
    // raft (followers see them via apply, not through `engine.apply`
    // on the leader).
    let tx_registry = Arc::new(TxRegistry::with_raft(
        tx_manager.clone(),
        raft_handle.clone(),
    ));

    // gRPC services. Both the typed public API (`rhizome.v1.Rhizome`,
    // called from the gateway) and the raw KV surface
    // (`rhizome.v1.ShardService`, called by peers and tools) share the
    // same `client_addr` socket - tonic multiplexes them by service
    // name on the same h2 listener.
    let rhizome_service = RhizomeServiceState::new(
        engine.clone(),
        raft_handle.clone(),
        metrics.clone(),
        tx_registry.clone(),
        cfg.default_isolation,
        truetime.clone(),
        cfg.idempotency.ttl_ms,
        cfg.soft_delete.ttl_ms,
        SHARD_GROUP_ID,
    )
    .into_service();
    let shard_service = ShardServiceState::new(
        engine.clone(),
        tx_manager.clone(),
        raft_handle.clone(),
        metrics.clone(),
    )
    .into_service();
    let deadlock_service = DeadlockServiceState::new(
        engine.clone(),
        tx_manager.clone(),
        SHARD_GROUP_ID,
        metrics.clone(),
    )
    .with_probe_handler(probe_handler)
    .into_service();
    // orchestrator -> node ControlService. Only
    // `GetNodeStatus` is actively wired (HealthProbe consumer);
    // `TakeSnapshot` triggers on-demand raft compaction; the four
    // replica-management RPCs surface explicit `Unimplemented` with
    // pointer to the etcd-driven autonomy_applier flow.
    let control_service =
        ControlServiceState::new(cfg.id, SHARD_GROUP_ID, raft_handle.clone()).into_server();
    let raft_service = RaftTransportService::new(router.clone()).into_server();

    // deadlock reporter. Off unless the orchestrator endpoint is
    // configured - single-node dev and cluster bring-up keep working
    // without a control-plane. Local wait-graph still tracks edges; we
    // just don't push them anywhere.
    let deadlock_reporter_shutdown =
        spawn_deadlock_reporter(&cfg, tx_manager.clone(), SHARD_GROUP_ID, tls_ctx.as_ref());

    // Background raft-log compaction. Without this loop the
    // log grows unbounded and a node restart has to replay everything
    // from index 1; with it the truncated marker advances on cadence
    // so disk usage stays bounded by `retain_log_entries`.
    let raft_compaction_shutdown =
        spawn_raft_compaction(&cfg, raft_handle.clone(), metrics.clone());

    // MVCC retention prune. Without this loop every commit
    // accumulates a new MVCC version that never expires; the node
    // eventually dies of disk pressure. The loop computes a watermark
    // from `truetime.now().midpoint() - max_age_ms` each pass - using
    // TrueTime keeps the watermark consistent with HLC `physical`
    // ticks regardless of NTP/PTP source.
    let mvcc_retention_shutdown =
        spawn_mvcc_retention(&cfg, engine.clone(), truetime.clone(), metrics.clone());

    // Idempotency CF GC. Without this loop the
    // dedupe records accumulate forever - claims work, but disk
    // grows. Pairs with the dedupe check inside
    // `BedrockStateMachine::apply`.
    let idempotency_gc_shutdown =
        spawn_idempotency_gc(&cfg, engine.clone(), truetime.clone(), metrics.clone());

    // Tombstone GC. DeleteVertex/DeleteEdge are
    // recoverable by default - every default delete writes a
    // tombstone. Without this loop the tombstone CF grows
    // monotonically; with it, expired ones are swept on cadence.
    let tombstone_gc_shutdown =
        spawn_tombstone_gc(&cfg, engine.clone(), truetime.clone(), metrics.clone());

    // orphan-lock cleanup. Once tx-aware writes are wired
    // (5c.1+5c.2+5c.3) `CF_LOCK` actually starts to fill - coordinator
    // crashes leave behind locks that block readers until resolved.
    // The boot-time `reconcile_all` (config-gated) clears stragglers
    // from a previous incarnation; the periodic loop catches new
    // orphans on cadence.
    let lock_cleanup_shutdown = spawn_lock_cleanup(
        &cfg,
        engine.clone(),
        truetime.clone(),
        SHARD_GROUP_ID,
        metrics.clone(),
    );

    let client_addr = cfg.client_addr;
    let peer_addr = cfg.peer_addr;
    let health_addr = cfg.health_addr;

    let server_tls = tls_ctx.as_ref().map(|c| c.snapshot().server_config());
    let client_tls_for_clients = server_tls.clone();

    tokio::spawn(async move {
        info!(%client_addr, tls = client_tls_for_clients.is_some(), "serving rhizome.v1.Rhizome + rhizome.v1.ShardService + rhizome.v1.DeadlockService + rhizome.v1.ControlService");
        let mut builder = Server::builder();
        if let Some(tls) = client_tls_for_clients {
            builder = match builder.tls_config(tls) {
                Ok(b) => b,
                Err(e) => {
                    error!(%e, "client gRPC TLS config rejected");
                    return;
                }
            };
        }
        if let Err(e) = builder
            .add_service(rhizome_service)
            .add_service(shard_service)
            .add_service(deadlock_service)
            .add_service(control_service)
            .serve(client_addr)
            .await
        {
            error!(%e, "client grpc server exited");
        }
    });

    tokio::spawn(async move {
        info!(%peer_addr, tls = server_tls.is_some(), "serving rhizome.v1.RaftTransport");
        let mut builder = Server::builder();
        if let Some(tls) = server_tls {
            builder = match builder.tls_config(tls) {
                Ok(b) => b,
                Err(e) => {
                    error!(%e, "raft gRPC TLS config rejected");
                    return;
                }
            };
        }
        if let Err(e) = builder.add_service(raft_service).serve(peer_addr).await {
            error!(%e, "raft grpc server exited");
        }
    });

    {
        let listener = TcpListener::bind(health_addr)
            .await
            .map_err(|e| NodeError::Runtime(format!("bind health {health_addr}: {e}")))?;
        let app = rhizome_node::health::router(&readiness).merge(metrics.router());
        tokio::spawn(async move {
            info!(%health_addr, "serving health + metrics endpoints");
            if let Err(e) = axum::serve(listener, app).await {
                error!(%e, "health server exited");
            }
        });
    }

    // SIGHUP rotation. The handler re-loads cert/key/ca from
    // the same paths the binary was launched with and swaps the TLS
    // material in-place inside `tls_ctx`. **Listeners already bound
    // continue to use the original handshake context** - tonic's
    // `Server` does not expose hot-reload of `ServerTlsConfig`. The
    // operator-driven rolling-restart path picks up the rotated
    // material on the next bind. SIGHUP is therefore an "ack the
    // new files are valid + alert" signal; live rebind of the
    // listener is a future extension.
    if let (Some(ctx), Some(tls_paths)) = (tls_ctx.as_ref(), cfg.tls.as_ref()) {
        let ctx = ctx.clone();
        let cert_path = tls_paths.cert_path.clone();
        let key_path = tls_paths.key_path.clone();
        let ca_path = tls_paths.ca_path.clone();
        let expected_cns: std::collections::HashSet<String> =
            tls_paths.expected_cns.iter().cloned().collect();
        tokio::spawn(async move {
            let mut hup = match signal::unix::signal(signal::unix::SignalKind::hangup()) {
                Ok(s) => s,
                Err(e) => {
                    warn!(%e, "SIGHUP handler unavailable; cert rotation must happen via process restart");
                    return;
                }
            };
            while hup.recv().await.is_some() {
                match ctx.rotate(&cert_path, &key_path, &ca_path, expected_cns.clone()) {
                    Ok(()) => info!(
                        cert = %cert_path.display(),
                        "SIGHUP: TLS material reloaded; existing listeners keep prior context, new bindings will use rotated material"
                    ),
                    Err(e) => warn!(%e, "SIGHUP: TLS rotation failed; keeping previous material"),
                }
            }
        });
    }

    readiness.mark_ready();
    info!(id = cfg.id, "rhizome-node ready");

    shutdown_signal().await;
    warn!("shutdown signal received, draining");
    readiness.mark_unready();

    if let Some(tx) = applier_shutdown {
        let _ = tx.send(());
    }

    if let Some(tx) = leader_publisher_shutdown {
        let _ = tx.send(());
    }

    if let Some(tx) = deadlock_reporter_shutdown {
        let _ = tx.send(());
    }

    if let Some(tx) = raft_compaction_shutdown {
        let _ = tx.send(());
    }

    if let Some(tx) = mvcc_retention_shutdown {
        let _ = tx.send(());
    }

    if let Some(tx) = idempotency_gc_shutdown {
        let _ = tx.send(());
    }

    if let Some(tx) = tombstone_gc_shutdown {
        let _ = tx.send(());
    }

    if let Some(tx) = lock_cleanup_shutdown {
        let _ = tx.send(());
    }

    if let Some(reg) = registry {
        if let Err(e) = reg.unregister_node(cfg.id).await {
            warn!(%e, "failed to deregister node from etcd");
        }
    }

    Ok(())
}

/// Build the raft config, storage, and state machine for this node's
/// shard group and spawn a [`RaftNode`]. Single-node groups never
/// receive an election message from a peer, so we nudge the campaign
/// locally - otherwise `propose` would hang waiting for a leader that
/// will never arrive. Multi-voter groups elect through the normal
/// pre-vote dance once ticks start driving the logical clock.
async fn bootstrap_raft_group(
    cfg: &NodeConfig,
    engine: bedrock::BedrockEngine,
    registry: Option<&EtcdRegistry>,
    router: Arc<GroupRouter>,
    peer_pool: &RaftPeerPool,
    metrics: Metrics,
    tls_enabled: bool,
) -> Result<Arc<clockwork_ferryman::RaftNodeHandle>> {
    let voters = if let Some(reg) = registry {
        bootstrap_raft_peers(reg, cfg.id, peer_pool, tls_enabled).await?
    } else {
        vec![cfg.id]
    };
    let is_singleton = voters.len() == 1;
    let raft_cfg = if is_singleton {
        RaftConfig::single_node(cfg.id, SHARD_GROUP_ID)
    } else {
        info!(?voters, "bootstrapping raft as cluster member");
        RaftConfig::cluster(cfg.id, SHARD_GROUP_ID, voters)
    };
    let raft_storage = BedrockRaftStorage::new(engine.clone(), SHARD_GROUP_ID);
    // Bridge `claim_idempotency` outcome inside SM apply
    // into the per-outcome metric family so dashboards see the
    // dedupe rate without reading WriteCommand wire bytes.
    let raft_sm = BedrockStateMachine::new(engine.clone())
        .with_idempotency_observer(rhizome_node::idempotency_metric_observer(metrics));
    let raft_handle = Arc::new(
        RaftNode::spawn(raft_cfg, raft_storage, raft_sm, peer_pool.clone(), router).await?,
    );
    if is_singleton {
        raft_handle.campaign().await?;
    }
    Ok(raft_handle)
}

/// Spawn the autonomy applier loop, returning a shutdown handle that
/// `main` fires during drain. `None` is returned in single-node dev
/// mode (no etcd) - there's no orchestrator to reconcile against.
fn spawn_autonomy_applier(
    self_id: u64,
    registry: Option<&EtcdRegistry>,
    raft_handle: &Arc<clockwork_ferryman::RaftNodeHandle>,
    peer_pool: &RaftPeerPool,
    tls_enabled: bool,
) -> Option<oneshot::Sender<()>> {
    let reg = registry?;
    let registry_arc: Arc<dyn Registry> = Arc::new(reg.clone());
    let mut cfg = AutonomyApplierConfig::new(self_id, u64::from(SHARD_GROUP_ID));
    cfg.tls_enabled = tls_enabled;
    let applier = AutonomyApplier::new(cfg, registry_arc, raft_handle.clone(), peer_pool.clone());
    let (tx, rx) = oneshot::channel();
    tokio::spawn(applier.run(rx));
    Some(tx)
}

/// Spawn the deadlock reporter, returning a shutdown handle
/// that `main` fires during drain. Returns `None` when no
/// `deadlock_orchestrator` endpoint is configured - the reporter is
/// strictly opt-in, so single-node dev and tests can continue without
/// a control-plane.
fn spawn_deadlock_reporter(
    cfg: &NodeConfig,
    tx_manager: Arc<transaxxxtion::TxManager>,
    shard_id: u32,
    tls_ctx: Option<&TlsContext>,
) -> Option<oneshot::Sender<()>> {
    let endpoint = cfg.deadlock_orchestrator.as_ref()?;
    let sink = match GrpcSink::new(endpoint) {
        Ok(s) => match tls_ctx {
            Some(ctx) => match s.with_tls(ctx.snapshot().client_config(None)) {
                Ok(s) => Arc::new(s) as Arc<dyn rhizome_node::ReportSink>,
                Err(e) => {
                    warn!(%e, endpoint, "deadlock reporter TLS config rejected - disabling");
                    return None;
                }
            },
            None => Arc::new(s) as Arc<dyn rhizome_node::ReportSink>,
        },
        Err(e) => {
            warn!(%e, endpoint, "failed to build deadlock reporter sink - disabling");
            return None;
        }
    };
    let reporter = DeadlockReporter::new(
        DeadlockReporterConfig::new(shard_id, endpoint.clone()),
        tx_manager,
        sink,
    );
    let (tx, rx) = oneshot::channel();
    info!(endpoint, shard = shard_id, "spawning deadlock reporter");
    tokio::spawn(reporter.run(rx));
    Some(tx)
}

async fn register_in_etcd(cfg: &NodeConfig) -> Result<Option<EtcdRegistry>> {
    if cfg.etcd.is_empty() {
        info!("no etcd endpoints configured - skipping registration");
        return Ok(None);
    }
    let reg = EtcdRegistry::connect(&cfg.etcd).await?;
    let entry = NodeEntry {
        id: cfg.id,
        client_addr: cfg.advertise_client_addr.clone(),
        peer_addr: cfg.advertise_peer_addr.clone(),
    };
    reg.register_node(&entry).await?;
    info!(endpoints = ?cfg.etcd, "registered node in etcd");
    Ok(Some(reg))
}

/// Spawn a background loop that announces raft leadership changes to
/// etcd. Only the node that currently believes itself leader writes;
/// every tick it reconciles `/rhizome/shards/<id>.leader = Some(self)`
/// for every shard whose replica set contains this node.
///
/// Followers are silent - they never overwrite the leader field, so
/// transient leadership flapping settles at the next tick of whoever
/// won the election. Last-write-wins is acceptable here because
/// (a) raft-rs ensures at most one leader per term is durable,
/// (b) the gateway re-resolves routes on every request from the
/// watch-backed `ClusterView`, so a stale `leader` just causes a
/// single retry at worst.
///
/// Returns `None` in single-node dev mode (no etcd registry).
fn spawn_leader_publisher(
    self_id: u64,
    registry: Option<&EtcdRegistry>,
    raft_handle: &Arc<clockwork_ferryman::RaftNodeHandle>,
) -> Option<oneshot::Sender<()>> {
    let reg = registry?.clone();
    let handle = raft_handle.clone();
    let (tx, mut rx) = oneshot::channel();
    tokio::spawn(async move {
        let mut tick = tokio::time::interval(std::time::Duration::from_millis(500));
        tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        loop {
            tokio::select! {
                _ = &mut rx => {
                    info!("leader publisher stopping");
                    return;
                }
                _ = tick.tick() => {
                    if let Err(e) = publish_leader_once(self_id, &reg, &handle).await {
                        warn!(%e, "leader publisher tick failed");
                    }
                }
            }
        }
    });
    Some(tx)
}

async fn publish_leader_once(
    self_id: u64,
    reg: &EtcdRegistry,
    handle: &Arc<clockwork_ferryman::RaftNodeHandle>,
) -> Result<()> {
    let leader_id = handle
        .leader_id()
        .await
        .map_err(|e| NodeError::Runtime(format!("raft leader_id: {e}")))?;
    if leader_id != self_id {
        return Ok(());
    }
    let shards = reg.list_shards().await?;
    for shard in shards {
        if !shard.replicas.contains(&self_id) {
            continue;
        }
        if shard.leader == Some(self_id) {
            continue;
        }
        let updated = ShardEntry {
            id: shard.id,
            replicas: shard.replicas.clone(),
            leader: Some(self_id),
        };
        info!(
            shard = shard.id,
            prev_leader = ?shard.leader,
            "publishing raft leadership to etcd"
        );
        reg.put_shard(&updated).await?;
    }
    Ok(())
}

/// Periodically poll `bedrock` for the approximate raft-log size and
/// publish it to the Prometheus gauge. Runs for the lifetime of the
/// process; a missing CF or transient `RocksDB` error is logged and the
/// loop continues.
fn spawn_raft_log_size_sampler(engine: bedrock::BedrockEngine, metrics: Metrics) {
    tokio::spawn(async move {
        let mut tick = tokio::time::interval(std::time::Duration::from_secs(10));
        tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        loop {
            tick.tick().await;
            match engine.approximate_raft_log_size() {
                Ok(bytes) => {
                    // `Gauge::set` takes i64 - the CF size is never
                    // going to overflow that in any realistic run.
                    metrics
                        .raft_log_size_bytes
                        .set(i64::try_from(bytes).unwrap_or(i64::MAX));
                }
                Err(e) => warn!(%e, "raft-log size sample failed"),
            }
        }
    });
}

async fn shutdown_signal() {
    let ctrl_c = async {
        signal::ctrl_c()
            .await
            .expect("failed to install ctrl-c handler");
    };

    #[cfg(unix)]
    let terminate = async {
        signal::unix::signal(signal::unix::SignalKind::terminate())
            .expect("failed to install SIGTERM handler")
            .recv()
            .await;
    };

    #[cfg(not(unix))]
    let terminate = std::future::pending::<()>();

    tokio::select! {
        () = ctrl_c => {}
        () = terminate => {}
    }
}
