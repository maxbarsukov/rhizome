package io.rhizome.orchestrator

import io.etcd.jetcd.Client
import io.grpc.Server
import io.grpc.netty.shaded.io.grpc.netty.NettyServerBuilder
import io.ktor.server.engine.embeddedServer
import io.ktor.server.netty.Netty
import io.rhizome.orchestrator.autonomy.AutonomyEngine
import io.rhizome.orchestrator.autonomy.UnderReplicatedRule
import io.rhizome.orchestrator.autonomy.UnhealthyReplicaRule
import io.rhizome.orchestrator.bootstrap.ShardBootstrap
import io.rhizome.orchestrator.config.ConfigError
import io.rhizome.orchestrator.config.OrchestratorConfig
import io.rhizome.orchestrator.control.ControlClientPool
import io.rhizome.orchestrator.deadlock.AbortLog
import io.rhizome.orchestrator.deadlock.DeadlockClientPool
import io.rhizome.orchestrator.deadlock.DeadlockEngine
import io.rhizome.orchestrator.deadlock.DeadlockReceiver
import io.rhizome.orchestrator.deadlock.GlobalWaitGraph
import io.rhizome.orchestrator.deadlock.LeadershipGate
import io.rhizome.orchestrator.deadlock.MetastoreAbortLog
import io.rhizome.orchestrator.deadlock.MetastoreWaitGraphSource
import io.rhizome.orchestrator.deadlock.WaitGraphSource
import io.rhizome.orchestrator.deadlock.asGate
import io.rhizome.orchestrator.health.ControlPoolProbe
import io.rhizome.orchestrator.health.HealthMonitor
import io.rhizome.orchestrator.http.Readiness
import io.rhizome.orchestrator.http.installHealthRoutes
import io.rhizome.orchestrator.metastore.GrpcMetastoreClient
import io.rhizome.orchestrator.metastore.MetastoreClient
import io.rhizome.orchestrator.metastore.MetastoreLeaderElector
import io.rhizome.orchestrator.metrics.OrchestratorMetrics
import io.rhizome.orchestrator.metrics.installMetricsRoute
import io.rhizome.orchestrator.placement.RoundRobinPlacer
import io.rhizome.orchestrator.registry.EtcdNodeRegistry
import io.rhizome.orchestrator.registry.EtcdShardRegistry
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.SupervisorJob
import kotlinx.coroutines.awaitCancellation
import kotlinx.coroutines.cancel
import kotlinx.coroutines.delay
import kotlinx.coroutines.isActive
import kotlinx.coroutines.launch
import kotlinx.coroutines.runBlocking
import org.slf4j.LoggerFactory
import java.util.concurrent.TimeUnit
import kotlin.system.exitProcess
import io.rhizome.tls.TlsContext as RhizomeTlsContext

private val log = LoggerFactory.getLogger("io.rhizome.orchestrator.Main")
private const val DEADLOCK_SHUTDOWN_SECONDS = 5L
private const val LEADERSHIP_RETRY_MS = 500L

@Suppress("CyclomaticComplexMethod", "LongMethod")
fun main(args: Array<String>) {
    val cfg = try {
        OrchestratorConfig.parse(args, System.getenv())
    } catch (e: ConfigError) {
        System.err.println("config error: ${e.message}")
        exitProcess(2)
    }

    log.info(
        "orchestrator config resolved: etcd={}, http={}, replication={}, shards={}, deadlock={}, metastore_seeds={}, node_id={}, tls={}",
        cfg.etcdEndpoints,
        cfg.httpAddr,
        cfg.replicationFactor,
        cfg.shardCount,
        cfg.deadlockAddr ?: "off",
        cfg.metastoreSeeds.ifEmpty { "(none - local-only)" },
        cfg.nodeId,
        if (cfg.tls != null) "on" else "off (insecure)",
    )

    runBlocking {
        val etcdClient = Client.builder()
            .endpoints(*cfg.etcdEndpoints.map { normalizeEndpoint(it) }.toTypedArray())
            .build()
        val nodes = EtcdNodeRegistry.open(etcdClient)
        val shards = EtcdShardRegistry.open(etcdClient)
        // mTLS material is loaded once and shared across all outbound paths and the receiver server.
        val tlsCtx: RhizomeTlsContext? = cfg.tls?.let {
            RhizomeTlsContext.load(
                certPath = it.certPath,
                keyPath = it.keyPath,
                caPath = it.caPath,
                expectedCns = it.expectedCns,
            )
        }
        val pool = if (tlsCtx != null) {
            ControlClientPool(ControlClientPool.tlsAwareFactory(tlsCtx))
        } else {
            ControlClientPool()
        }
        val appScope = CoroutineScope(SupervisorJob() + Dispatchers.Default)

        // Sync the gRPC client pool with the node registry on every snapshot.
        appScope.launch {
            var known = emptySet<Long>()
            nodes.watch().collect { snap ->
                val current = snap.associateBy { it.id }
                for (entry in snap) pool.register(entry.id, entry.clientAddr)
                for (gone in known - current.keys) pool.deregister(gone)
                known = current.keys
            }
        }

        val monitor = HealthMonitor(
            nodes = nodes,
            probe = ControlPoolProbe(pool),
        )

        val placer = RoundRobinPlacer()

        // Idempotent seed of /rhizome/shards/*. Blocks until at least replicationFactor
        // nodes register; restart over a populated layout is a no-op.
        ShardBootstrap.ensureInitialLayout(
            nodes = nodes,
            shards = shards,
            placer = placer,
            shardCount = cfg.shardCount,
            replicationFactor = cfg.replicationFactor,
        )

        // Self-healing: deterministic rules over live snapshot, writes back to etcd.
        // Order matters - urgent unhealthy-replica swap beats under-replication fill on the same shard.
        val autonomy = AutonomyEngine(
            shards = shards,
            healthy = monitor.healthy(),
            rules = listOf(UnhealthyReplicaRule(), UnderReplicatedRule()),
            replicationFactor = cfg.replicationFactor,
            placer = placer,
        )

        val deadlockClients = if (tlsCtx != null) {
            DeadlockClientPool(DeadlockClientPool.tlsAwareFactory(tlsCtx))
        } else {
            DeadlockClientPool()
        }
        val metrics = OrchestratorMetrics.create()
        val deadlock = buildDeadlockPipeline(cfg, appScope, shards, nodes, deadlockClients, metrics, tlsCtx)
        val metastoreClient = deadlock.metastoreClient
        val leaderElector = deadlock.leaderElector
        val deadlockEngine = deadlock.engine

        // Lease loop, only when metastore is wired. whenLeader holds the lease for
        // as long as renewal succeeds, then drops back into retry-acquire.
        if (leaderElector != null) {
            appScope.launch {
                while (isActive) {
                    leaderElector.whenLeader { awaitCancellation() }
                    delay(LEADERSHIP_RETRY_MS)
                }
            }
        }

        // ReportWaits ingestion server. Needs both the listener address and a metastore client.
        val deadlockServer: Server? = if (cfg.deadlockAddr != null && metastoreClient != null) {
            val builder = NettyServerBuilder.forAddress(
                java.net.InetSocketAddress(cfg.deadlockAddr.host, cfg.deadlockAddr.port),
            ).addService(DeadlockReceiver(client = metastoreClient))
            tlsCtx?.let { builder.sslContext(it.serverSslContext()) }
            builder.build()
                .start()
                .also { log.info("deadlock receiver listening on {} (tls={})", cfg.deadlockAddr, tlsCtx != null) }
        } else {
            if (cfg.deadlockAddr != null) {
                log.warn(
                    "deadlock listener disabled: no metastore seeds configured (--metastore-seeds is empty)",
                )
            }
            null
        }

        val readiness = Readiness()
        val server = embeddedServer(
            factory = Netty,
            port = cfg.httpAddr.port,
            host = cfg.httpAddr.host,
        ) {
            installHealthRoutes(readiness)
            installMetricsRoute(metrics)
        }

        Runtime.getRuntime().addShutdownHook(
            Thread {
                log.warn("shutdown signal received, draining")
                readiness.markUnready()
                server.stop(gracePeriodMillis = 1_000, timeoutMillis = 5_000)
                deadlockEngine?.close()
                deadlockServer?.let {
                    it.shutdown()
                    if (!it.awaitTermination(DEADLOCK_SHUTDOWN_SECONDS, TimeUnit.SECONDS)) it.shutdownNow()
                }
                deadlockClients.close()
                metastoreClient?.let {
                    runBlocking { leaderElector?.release() }
                    it.close()
                }
                autonomy.close()
                monitor.close()
                pool.close()
                runBlocking {
                    nodes.close()
                    shards.close()
                }
                etcdClient.close()
                appScope.cancel()
            },
        )

        server.start(wait = false)
        readiness.markReady()
        log.info("orchestrator ready on {}", cfg.httpAddr)

        try {
            Thread.currentThread().join()
        } catch (_: InterruptedException) {
            // shutdown
        }
    }
}

// jetcd expects `http://host:port` - accept bare `host:port` for ergonomics.
private fun normalizeEndpoint(raw: String): java.net.URI =
    if ("://" in raw) java.net.URI.create(raw) else java.net.URI.create("http://$raw")

/** Any field can be null: metastore seeds empty -> client/elector null; --deadlock=off -> engine null. */
private data class DeadlockPipeline(
    val metastoreClient: MetastoreClient?,
    val leaderElector: MetastoreLeaderElector?,
    val engine: DeadlockEngine?,
)

/**
 * Slow-path global deadlock detector (ADR-003). With metastore seeds: pipeline is
 * replicated across orchestrator replicas; only the leader fans out Aborts.
 * Empty seeds: single-replica fallback with an in-memory GlobalWaitGraph.
 */
private fun buildDeadlockPipeline(
    cfg: OrchestratorConfig,
    appScope: CoroutineScope,
    shards: EtcdShardRegistry,
    nodes: EtcdNodeRegistry,
    deadlockClients: DeadlockClientPool,
    metrics: OrchestratorMetrics,
    tlsCtx: RhizomeTlsContext?,
): DeadlockPipeline {
    val metastoreClient: MetastoreClient? = if (cfg.metastoreSeeds.isNotEmpty()) {
        val client = if (tlsCtx != null) {
            GrpcMetastoreClient(
                peers = cfg.metastoreSeeds,
                channelFactory = GrpcMetastoreClient.tlsAwareFactory(tlsCtx),
            )
        } else {
            GrpcMetastoreClient(peers = cfg.metastoreSeeds)
        }
        client.also {
            log.info(
                "metastore client connected: seeds={} (tls={})",
                cfg.metastoreSeeds,
                tlsCtx != null,
            )
        }
    } else {
        null
    }

    val leaderElector = metastoreClient?.let { client ->
        MetastoreLeaderElector(
            client = client,
            holderId = cfg.nodeId,
            scope = appScope,
        )
    }

    val waitGraph: WaitGraphSource = metastoreClient?.let { MetastoreWaitGraphSource(it) }
        ?: GlobalWaitGraph()
    val abortLog: AbortLog = metastoreClient?.let { MetastoreAbortLog(it) } ?: AbortLog.Noop
    val leadershipGate: LeadershipGate = leaderElector?.asGate() ?: LeadershipGate.AlwaysLeader

    val engine: DeadlockEngine? = cfg.deadlockAddr?.let {
        DeadlockEngine(
            graph = waitGraph,
            shards = shards,
            nodes = nodes,
            clientPool = deadlockClients,
            leadership = leadershipGate,
            abortLog = abortLog,
            config = io.rhizome.orchestrator.deadlock.DeadlockEngineConfig(metrics = metrics),
        )
    }

    return DeadlockPipeline(metastoreClient, leaderElector, engine)
}
