//! End-to-end CMH probe round-trip over real tonic transport.
//!
//! Topology: two in-process `DeadlockService` servers bound to
//! `127.0.0.1:0`. A circular wait between tx 1 (on shard 0 / node A)
//! and tx 2 (on shard 1 / node B) is wired manually through
//! `LocalWaitGraph`. Node A's `ProbeInitiator` fires the probe; node
//! B's `ProbeHandler` forwards; node A's handler re-receives and
//! detects the cycle, then poisons the chosen victim locally
//! (ADR-006 cycle handling on the initiator). Only the initiator poisons the
//! victim on the initiator side; cross-shard abort lands lazily via
//! 2PC, so the test asserts a poison on the side that owns the
//! victim (node A, by construction of the cost curve).

use std::collections::HashMap;
use std::sync::Arc;
use std::time::{Duration, Instant};

use async_trait::async_trait;
use bedrock::BedrockEngine;
use rhizome_node::probe_handler::{ProbeDispatch, ProbeHandler, ShardLocator};
use rhizome_node::probe_initiator::{GrpcProbeDispatch, ProbeInitiator, ShardAddressResolver};
use rhizome_node::services::deadlock::DeadlockServiceState;
use rhizome_node::Metrics;
use rhizome_proto::v1::deadlock_service_server::DeadlockServiceServer;
use tokio::net::TcpListener;
use tokio::sync::RwLock;
use tokio_stream::wrappers::TcpListenerStream;
use tonic::transport::Server;
use transaxxxtion::deadlock::CrossShardWait;
use transaxxxtion::{LocalWaitGraph, ProbeDedup, TxId, TxManager};

/// Resolves tx -> shard from a pre-seeded map; falls back to
/// "local if tracked in the wait graph" to stay compatible with
/// `WaitGraphShardLocator`'s Plan-A default.
struct StaticLocator {
    map: HashMap<u64, u32>,
    wait_graph: Arc<LocalWaitGraph>,
    local_shard: u32,
}

#[async_trait]
impl ShardLocator for StaticLocator {
    async fn shard_for(&self, tx_id: u64) -> Option<u32> {
        if let Some(&shard) = self.map.get(&tx_id) {
            return Some(shard);
        }
        if self.wait_graph.tx_cost_snapshot(TxId(tx_id)).is_some() {
            return Some(self.local_shard);
        }
        None
    }
}

/// Resolver whose map is filled after both servers bind (their
/// addresses aren't known until `TcpListener::bind` returns).
struct RwResolver {
    inner: Arc<RwLock<HashMap<u32, String>>>,
}

#[async_trait]
impl ShardAddressResolver for RwResolver {
    async fn address_for(&self, shard_id: u32) -> Option<String> {
        self.inner.read().await.get(&shard_id).cloned()
    }
}

struct Node {
    addr: String,
    wait_graph: Arc<LocalWaitGraph>,
    initiator: Arc<ProbeInitiator>,
    metrics: Metrics,
    #[allow(dead_code)]
    tx_manager: Arc<TxManager>,
    #[allow(dead_code)]
    tempdir: tempfile::TempDir,
}

async fn spawn_node(
    local_shard: u32,
    resolver: Arc<dyn ShardAddressResolver>,
    shard_map: HashMap<u64, u32>,
) -> Node {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let incoming = TcpListenerStream::new(listener);

    let tempdir = tempfile::tempdir().unwrap();
    let engine = BedrockEngine::open(tempdir.path()).unwrap();
    let tx_manager = Arc::new(TxManager::new(engine.clone()));
    let wait_graph = tx_manager.wait_graph().clone();

    let dispatcher: Arc<dyn ProbeDispatch> = Arc::new(GrpcProbeDispatch::new(resolver));
    let shard_locator: Arc<dyn ShardLocator> = Arc::new(StaticLocator {
        map: shard_map,
        wait_graph: wait_graph.clone(),
        local_shard,
    });
    let metrics = Metrics::new();
    let handler = Arc::new(ProbeHandler {
        local_shard,
        wait_graph: wait_graph.clone(),
        dedup: Arc::new(ProbeDedup::new(2_000)),
        dispatcher: dispatcher.clone(),
        shard_locator,
        metrics: metrics.clone(),
    });
    let initiator = Arc::new(ProbeInitiator::spawn(
        local_shard,
        wait_graph.clone(),
        dispatcher,
        metrics.clone(),
    ));

    let state = DeadlockServiceState::new(engine, tx_manager.clone(), local_shard, metrics.clone())
        .with_probe_handler(handler);

    tokio::spawn(async move {
        let _ = Server::builder()
            .add_service(DeadlockServiceServer::new(state))
            .serve_with_incoming(incoming)
            .await;
    });

    // Brief grace so the listener has accepted the first inbound
    // connection before the test drives it.
    tokio::time::sleep(Duration::from_millis(50)).await;

    Node {
        addr: format!("http://{addr}"),
        wait_graph,
        initiator,
        tx_manager,
        metrics,
        tempdir,
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn two_node_cycle_detected_over_tonic() {
    let resolver_a = Arc::new(RwLock::new(HashMap::<u32, String>::new()));
    let resolver_b = Arc::new(RwLock::new(HashMap::<u32, String>::new()));

    let shard_map: HashMap<u64, u32> = [(1u64, 0u32), (2u64, 1u32)].into_iter().collect();

    let node_a = spawn_node(
        0,
        Arc::new(RwResolver {
            inner: resolver_a.clone(),
        }),
        shard_map.clone(),
    )
    .await;
    let node_b = spawn_node(
        1,
        Arc::new(RwResolver {
            inner: resolver_b.clone(),
        }),
        shard_map.clone(),
    )
    .await;

    // Cross-wire the resolvers now that both addresses are known.
    resolver_a.write().await.insert(1, node_b.addr.clone());
    resolver_b.write().await.insert(0, node_a.addr.clone());

    // Costs chosen so `pick_victim` picks tx 1 (smaller score).
    //   tx 1: op_count=1, started_ms=1_000 -> score = 1 x (now - 1_000)
    //   tx 2: op_count=2, started_ms=0     -> score = 2 x now
    // now ~= 1.7e13 ms since epoch, so tx 1 wins by ~50 %. tx 1 lives
    // on node A, so node A can poison it locally after the probe
    // returns via node B.
    node_a.wait_graph.register(TxId(1), 1_000);
    node_a.wait_graph.bump_ops(TxId(1), 1);
    node_a.wait_graph.register(TxId(2), 0);
    node_a.wait_graph.bump_ops(TxId(2), 2);

    // Wait edges each side sees locally. Real callers would use
    // `record_wait_with_shard`; `record_wait` is enough here because
    // the test drives `ProbeInitiator::report` directly.
    node_a.wait_graph.record_wait(TxId(1), 2, b"key-a", 100);
    node_b.wait_graph.record_wait(TxId(2), 1, b"key-b", 100);

    let start = Instant::now();
    node_a.initiator.report(CrossShardWait {
        waiter: TxId(1),
        holder_tx_id: 2,
        holder_shard: 1,
    });

    // Target p95 is < 50 ms (ADR-006 Performance targets); the
    // generous 5-second ceiling tolerates loaded CI runners.
    let deadline = Instant::now() + Duration::from_secs(5);
    loop {
        if node_a.wait_graph.is_poisoned(TxId(1)) {
            break;
        }
        assert!(
            Instant::now() <= deadline,
            "tx 1 not poisoned within 5s; poisoned_count={}",
            node_a.wait_graph.poisoned_count(),
        );
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    let elapsed = start.elapsed();
    eprintln!("cycle detected & victim poisoned in {elapsed:?}");
    assert!(elapsed < Duration::from_secs(5));

    // Cross-check via the Prometheus counter - the handler increments
    // `deadlock_probe_cycle_detected` exactly when `on_cycle_detected`
    // fires, so seeing >=1 on node A proves the fast-path closed.
    assert!(node_a.metrics.deadlock_probe_cycle_detected_count() >= 1);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn three_node_chain_cycle_detected() {
    let r_a = Arc::new(RwLock::new(HashMap::<u32, String>::new()));
    let r_b = Arc::new(RwLock::new(HashMap::<u32, String>::new()));
    let r_c = Arc::new(RwLock::new(HashMap::<u32, String>::new()));

    let shard_map: HashMap<u64, u32> = [(1u64, 0u32), (2u64, 1u32), (3u64, 2u32)]
        .into_iter()
        .collect();

    let a = spawn_node(
        0,
        Arc::new(RwResolver { inner: r_a.clone() }),
        shard_map.clone(),
    )
    .await;
    let b = spawn_node(
        1,
        Arc::new(RwResolver { inner: r_b.clone() }),
        shard_map.clone(),
    )
    .await;
    let c = spawn_node(
        2,
        Arc::new(RwResolver { inner: r_c.clone() }),
        shard_map.clone(),
    )
    .await;

    // Each node must be able to resolve any other shard it forwards to.
    r_a.write().await.insert(1, b.addr.clone());
    r_a.write().await.insert(2, c.addr.clone());
    r_b.write().await.insert(0, a.addr.clone());
    r_b.write().await.insert(2, c.addr.clone());
    r_c.write().await.insert(0, a.addr.clone());
    r_c.write().await.insert(1, b.addr.clone());

    // Register each tx on its own shard with a realistic cost. The
    // probe's hop for a tx owned by a different shard carries the
    // zero-cost fallback from the `unwrap_or` in `on_probe`/run_loop,
    // but that's fine - `pick_victim` discriminates on the real cost
    // entries that the owning shard contributes.
    a.wait_graph.register(TxId(1), 0);
    a.wait_graph.bump_ops(TxId(1), 5);
    b.wait_graph.register(TxId(2), 10);
    b.wait_graph.bump_ops(TxId(2), 1);
    c.wait_graph.register(TxId(3), 20);
    c.wait_graph.bump_ops(TxId(3), 3);

    // Chain: tx 1 -> tx 2 -> tx 3 -> tx 1 (spanning shards 0, 1, 2).
    a.wait_graph.record_wait(TxId(1), 2, b"ab", 100);
    b.wait_graph.record_wait(TxId(2), 3, b"bc", 100);
    c.wait_graph.record_wait(TxId(3), 1, b"ca", 100);

    a.initiator.report(CrossShardWait {
        waiter: TxId(1),
        holder_tx_id: 2,
        holder_shard: 1,
    });

    // Assert via the cycle-detection counter on the initiator.
    // `pick_victim` picks tx 2 (smallest score), which lives on node
    // B; Plan A only poisons locally, so we cannot observe a poison
    // on A or B deterministically - the counter is the fast-path's
    // canonical progress signal instead.
    let deadline = Instant::now() + Duration::from_secs(5);
    loop {
        if a.metrics.deadlock_probe_cycle_detected_count() >= 1 {
            break;
        }
        assert!(
            Instant::now() <= deadline,
            "cycle never detected on initiator within 5s",
        );
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
}
