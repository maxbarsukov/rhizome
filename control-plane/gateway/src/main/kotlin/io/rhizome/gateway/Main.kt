package io.rhizome.gateway

import io.etcd.jetcd.Client
import io.ktor.server.engine.embeddedServer
import io.ktor.server.netty.Netty
import io.rhizome.gateway.auth.JwtAuthConfig
import io.rhizome.gateway.chrysalis.EtcdSchemaRegistry
import io.rhizome.gateway.config.ConfigError
import io.rhizome.gateway.config.GatewayConfig
import io.rhizome.gateway.http.Readiness
import io.rhizome.gateway.routing.EtcdClusterView
import io.rhizome.gateway.routing.NodeClientPool
import io.rhizome.gateway.routing.ShardRouter
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.SupervisorJob
import kotlinx.coroutines.cancel
import kotlinx.coroutines.launch
import kotlinx.coroutines.runBlocking
import org.slf4j.LoggerFactory
import java.net.URI
import kotlin.system.exitProcess
import io.rhizome.tls.TlsContext as RhizomeTlsContext

private val log = LoggerFactory.getLogger("io.rhizome.gateway.Main")

fun main(args: Array<String>) {
    val cfg = try {
        GatewayConfig.parse(args, System.getenv())
    } catch (e: ConfigError) {
        System.err.println("config error: ${e.message}")
        exitProcess(2)
    }

    log.info(
        "gateway config resolved: etcd={}, http={}, jwt={}, shards={}, timeoutMs={}, tls={}",
        cfg.etcdEndpoints,
        cfg.httpAddr,
        if (cfg.jwtEnabled) "enabled" else "disabled (dev)",
        cfg.shardCount,
        cfg.requestTimeoutMs,
        if (cfg.tls != null) "on" else "off (insecure)",
    )

    runBlocking {
        val etcdClient = Client.builder()
            .endpoints(*cfg.etcdEndpoints.map(::normalizeEndpoint).toTypedArray())
            .build()
        val clusterView = EtcdClusterView.open(etcdClient)
        val pool = if (cfg.tls != null) {
            val tlsCtx = RhizomeTlsContext.load(
                certPath = cfg.tls.certPath,
                keyPath = cfg.tls.keyPath,
                caPath = cfg.tls.caPath,
                expectedCns = cfg.tls.expectedCns,
            )
            NodeClientPool(NodeClientPool.tlsAwareFactory(tlsCtx))
        } else {
            NodeClientPool()
        }
        val appScope = CoroutineScope(SupervisorJob() + Dispatchers.Default)

        // Sync gRPC pool with the cluster view; pool deduplicates re-registers.
        appScope.launch {
            var known = emptySet<Long>()
            clusterView.watch().collect { snap ->
                for (node in snap.nodes.values) pool.register(node.id, node.clientAddr)
                for (gone in known - snap.nodes.keys) pool.deregister(gone)
                known = snap.nodes.keys.toSet()
            }
        }

        val router = ShardRouter(clusterView, pool, cfg.shardCount)
        val auth = if (cfg.jwtEnabled) JwtAuthConfig(cfg.jwtSecret!!, cfg.jwtIssuer) else null

        // Fresh cluster emits SchemaDocument.EMPTY which validates to "accept all".
        val schemaRegistry = EtcdSchemaRegistry.open(etcdClient)

        val readiness = Readiness()
        val server = embeddedServer(
            factory = Netty,
            port = cfg.httpAddr.port,
            host = cfg.httpAddr.host,
        ) {
            installGateway(readiness, router, auth, schemaRegistry)
        }

        Runtime.getRuntime().addShutdownHook(
            Thread {
                log.warn("shutdown signal received, draining")
                readiness.markUnready()
                server.stop(gracePeriodMillis = 1_000, timeoutMillis = 5_000)
                pool.close()
                schemaRegistry.close()
                clusterView.close()
                etcdClient.close()
                appScope.cancel()
            },
        )

        server.start(wait = false)
        readiness.markReady()
        log.info("gateway ready on {}", cfg.httpAddr)

        try {
            Thread.currentThread().join()
        } catch (_: InterruptedException) {
            // shutdown
        }
    }
}

// jetcd requires URIs with a scheme - tolerate bare `host:port`.
private fun normalizeEndpoint(raw: String): URI =
    if ("://" in raw) URI.create(raw) else URI.create("http://$raw")
