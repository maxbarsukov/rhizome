package io.rhizome.orchestrator.config

import org.slf4j.LoggerFactory
import java.nio.file.Path
import java.nio.file.Paths

/**
 * mTLS material for the orchestrator. `expectedCns` is reserved for
 * application-layer enforcement; the Netty handshake itself accepts
 * any CA-signed leaf.
 */
data class TlsConfig(
    val certPath: Path,
    val keyPath: Path,
    val caPath: Path,
    val expectedCns: Set<String> = emptySet(),
)

/**
 * Resolved configuration. Precedence: built-in defaults < env (`RHIZOME_*`) < CLI flags.
 */
data class OrchestratorConfig(
    val etcdEndpoints: List<String>,
    val httpAddr: HostPort,
    val replicationFactor: Int,
    val shardCount: Int,
    /** Host:port for `rhizome.v1.DeadlockService`. `null` disables the listener and cycle detection. */
    val deadlockAddr: HostPort?,
    /**
     * Bootstrap seed list for the rhizome-metastore raft group (ADR-005, ADR-008).
     * One reachable endpoint suffices; the client rotates on UNAVAILABLE / NOT_LEADER
     * and honours `leader-hint` trailers. Empty disables the metastore-backed pipeline.
     */
    val metastoreSeeds: List<String>,
    /** Unique replica id, used as `holder_id` in CAS on `/control/leader`. Required when metastoreSeeds is non-empty. */
    val nodeId: Long,
    /** mTLS material; null requires [insecure] = true. */
    val tls: TlsConfig?,
    /** Plaintext gRPC opt-in; forbidden by default to avoid silent fallback. */
    val insecure: Boolean,
) {
    init {
        require(etcdEndpoints.isNotEmpty()) { "etcd endpoints must not be empty" }
        require(replicationFactor in 1..7) {
            "replication_factor must be between 1 and 7 (got $replicationFactor)"
        }
        require(shardCount in 1..4096) {
            "shard_count must be between 1 and 4096 (got $shardCount)"
        }
        if (metastoreSeeds.isNotEmpty()) {
            require(nodeId > 0) {
                "node_id must be set and positive when metastore_seeds is configured (got $nodeId)"
            }
        }
        require(tls != null || insecure) {
            "TLS paths missing - supply --tls-cert-path/--tls-key-path/--tls-ca-path " +
                "or pass --insecure to opt into plaintext gRPC"
        }
    }

    companion object {
        private val log = LoggerFactory.getLogger(OrchestratorConfig::class.java)

        object Defaults {
            const val HTTP_HOST: String = "0.0.0.0"
            const val HTTP_PORT: Int = 8080
            const val REPLICATION_FACTOR: Int = 3
            const val SHARD_COUNT: Int = 4
            const val DEADLOCK_HOST: String = "0.0.0.0"
            const val DEADLOCK_PORT: Int = 8090
        }

        /** Build a config from CLI args and an env map. */
        @Suppress("CyclomaticComplexMethod")
        fun parse(args: Array<String>, env: Map<String, String>): OrchestratorConfig {
            val parsed = CliArgs.parse(args)

            val etcdRaw = parsed.etcd
                ?: env["RHIZOME_ETCD"]
                ?: throw ConfigError(
                    "etcd endpoints missing - pass --etcd a:2379,b:2379 or set RHIZOME_ETCD",
                )
            val etcdEndpoints = etcdRaw.split(",").map { it.trim() }.filter { it.isNotEmpty() }
            if (etcdEndpoints.isEmpty()) {
                throw ConfigError("etcd endpoint list parsed to empty (raw: '$etcdRaw')")
            }

            val httpAddr = parseHostPort(
                parsed.http
                    ?: env["RHIZOME_HTTP"]
                    ?: "${Defaults.HTTP_HOST}:${Defaults.HTTP_PORT}",
            )

            val replicationFactor = parsed.replicationFactor
                ?: env["RHIZOME_REPLICATION_FACTOR"]?.toIntOrNull()
                ?: Defaults.REPLICATION_FACTOR
            val shardCount = parsed.shards
                ?: env["RHIZOME_SHARD_COUNT"]?.toIntOrNull()
                ?: Defaults.SHARD_COUNT

            // "off" / "disabled" turns the detector off; any other value parses as host:port.
            val deadlockRaw = parsed.deadlock ?: env["RHIZOME_DEADLOCK_ADDR"]
            val deadlockAddr = when {
                deadlockRaw == null ->
                    HostPort(Defaults.DEADLOCK_HOST, Defaults.DEADLOCK_PORT)
                deadlockRaw.equals("off", ignoreCase = true) ||
                    deadlockRaw.equals("disabled", ignoreCase = true) -> null
                else -> parseHostPort(deadlockRaw)
            }

            val metastoreSeeds = resolveMetastoreSeeds(parsed, env)

            val nodeId = parsed.nodeId
                ?: env["RHIZOME_NODE_ID"]?.toLongOrNull()
                ?: env["NODE_ID"]?.toLongOrNull()
                ?: 0L

            val tls = resolveTls(parsed, env)
            val insecure = parsed.insecure
                ?: env["RHIZOME_INSECURE"]?.toBooleanStrictOrNull()
                ?: false
            if (tls != null && insecure) {
                throw ConfigError("--insecure is incompatible with TLS material being set")
            }

            return OrchestratorConfig(
                etcdEndpoints = etcdEndpoints,
                httpAddr = httpAddr,
                replicationFactor = replicationFactor,
                shardCount = shardCount,
                deadlockAddr = deadlockAddr,
                metastoreSeeds = metastoreSeeds,
                nodeId = nodeId,
                tls = tls,
                insecure = insecure,
            )
        }

        // cert, key, ca - all three required together for mTLS.
        private const val TLS_PATH_TRIPLET_SIZE = 3

        private fun resolveTls(parsed: CliArgs, env: Map<String, String>): TlsConfig? {
            val cert = parsed.tlsCert ?: env["RHIZOME_TLS_CERT_PATH"]
            val key = parsed.tlsKey ?: env["RHIZOME_TLS_KEY_PATH"]
            val ca = parsed.tlsCa ?: env["RHIZOME_TLS_CA_PATH"]
            val cnsRaw = parsed.tlsExpectedCns ?: env["RHIZOME_TLS_EXPECTED_CNS"]

            val present = listOf(cert, key, ca).count { it != null }
            return when (present) {
                0 -> null
                TLS_PATH_TRIPLET_SIZE -> TlsConfig(
                    certPath = Paths.get(cert!!),
                    keyPath = Paths.get(key!!),
                    caPath = Paths.get(ca!!),
                    expectedCns = cnsRaw?.split(",")?.map { it.trim() }
                        ?.filter { it.isNotEmpty() }?.toSet()
                        ?: emptySet(),
                )
                else -> throw ConfigError(
                    "TLS configuration is partial - supply all of " +
                        "--tls-cert-path/--tls-key-path/--tls-ca-path or none",
                )
            }
        }

        /**
         * Resolve seeds; accepts deprecated `peers` aliases with a one-shot warn (ADR-008).
         * Order: CLI seeds > CLI peers > env RHIZOME_METASTORE_SEEDS > env METASTORE_SEEDS >
         * env RHIZOME_METASTORE_PEERS > env METASTORE_PEERS.
         */
        private fun resolveMetastoreSeeds(parsed: CliArgs, env: Map<String, String>): List<String> {
            val (raw, source) = pickSeedsRaw(parsed, env) ?: return emptyList()
            if (source.deprecated) {
                log.warn(
                    "{} is deprecated; use {} (ADR-008)",
                    source.label,
                    source.replacement,
                )
            }
            return raw.split(",").map { it.trim() }.filter { it.isNotEmpty() }
        }

        private fun pickSeedsRaw(
            parsed: CliArgs,
            env: Map<String, String>,
        ): Pair<String, SeedSource>? {
            val candidates: List<Pair<String?, SeedSource>> = listOf(
                parsed.metastoreSeeds to SeedSource.CLI_SEEDS,
                parsed.metastorePeersDeprecated to SeedSource.CLI_PEERS_DEP,
                env["RHIZOME_METASTORE_SEEDS"] to SeedSource.ENV_RHIZOME_SEEDS,
                env["METASTORE_SEEDS"] to SeedSource.ENV_SEEDS,
                env["RHIZOME_METASTORE_PEERS"] to SeedSource.ENV_RHIZOME_PEERS_DEP,
                env["METASTORE_PEERS"] to SeedSource.ENV_PEERS_DEP,
            )
            return candidates.firstNotNullOfOrNull { (raw, source) ->
                raw?.let { it to source }
            }
        }

        private enum class SeedSource(
            val label: String,
            val replacement: String,
            val deprecated: Boolean,
        ) {
            CLI_SEEDS("--metastore-seeds", "--metastore-seeds", false),
            CLI_PEERS_DEP("--metastore-peers", "--metastore-seeds", true),
            ENV_RHIZOME_SEEDS("RHIZOME_METASTORE_SEEDS", "RHIZOME_METASTORE_SEEDS", false),
            ENV_SEEDS("METASTORE_SEEDS", "RHIZOME_METASTORE_SEEDS", false),
            ENV_RHIZOME_PEERS_DEP("RHIZOME_METASTORE_PEERS", "RHIZOME_METASTORE_SEEDS", true),
            ENV_PEERS_DEP("METASTORE_PEERS", "RHIZOME_METASTORE_SEEDS", true),
        }
    }
}

data class HostPort(val host: String, val port: Int) {
    override fun toString(): String = "$host:$port"
}

class ConfigError(msg: String) : IllegalArgumentException(msg)

private data class CliArgs(
    val etcd: String? = null,
    val http: String? = null,
    val replicationFactor: Int? = null,
    val shards: Int? = null,
    val deadlock: String? = null,
    val metastoreSeeds: String? = null,
    val metastorePeersDeprecated: String? = null,
    val nodeId: Long? = null,
    val tlsCert: String? = null,
    val tlsKey: String? = null,
    val tlsCa: String? = null,
    val tlsExpectedCns: String? = null,
    val insecure: Boolean? = null,
) {
    companion object {
        @Suppress("CyclomaticComplexMethod", "LongMethod")
        fun parse(args: Array<String>): CliArgs {
            var etcd: String? = null
            var http: String? = null
            var rf: Int? = null
            var shards: Int? = null
            var deadlock: String? = null
            var metastoreSeeds: String? = null
            var metastorePeersDep: String? = null
            var nodeId: Long? = null
            var tlsCert: String? = null
            var tlsKey: String? = null
            var tlsCa: String? = null
            var tlsCns: String? = null
            var insecure: Boolean? = null

            val it = args.iterator()
            while (it.hasNext()) {
                val a = it.next()
                fun value(flag: String): String {
                    if (!it.hasNext()) throw ConfigError("$flag requires a value")
                    return it.next()
                }
                when {
                    a == "--etcd" -> etcd = value(a)
                    a.startsWith("--etcd=") -> etcd = a.removePrefix("--etcd=")
                    a == "--http" -> http = value(a)
                    a.startsWith("--http=") -> http = a.removePrefix("--http=")
                    a == "--replication-factor" -> rf = value(a).toIntStrict(a)
                    a.startsWith("--replication-factor=") ->
                        rf = a.removePrefix("--replication-factor=").toIntStrict(a)
                    a == "--shards" -> shards = value(a).toIntStrict(a)
                    a.startsWith("--shards=") ->
                        shards = a.removePrefix("--shards=").toIntStrict(a)
                    a == "--deadlock" -> deadlock = value(a)
                    a.startsWith("--deadlock=") -> deadlock = a.removePrefix("--deadlock=")
                    a == "--metastore-seeds" -> metastoreSeeds = value(a)
                    a.startsWith("--metastore-seeds=") ->
                        metastoreSeeds = a.removePrefix("--metastore-seeds=")
                    a == "--metastore-peers" -> metastorePeersDep = value(a)
                    a.startsWith("--metastore-peers=") ->
                        metastorePeersDep = a.removePrefix("--metastore-peers=")
                    a == "--node-id" -> nodeId = value(a).toLongStrict(a)
                    a.startsWith("--node-id=") ->
                        nodeId = a.removePrefix("--node-id=").toLongStrict(a)
                    a == "--tls-cert-path" -> tlsCert = value(a)
                    a.startsWith("--tls-cert-path=") -> tlsCert = a.removePrefix("--tls-cert-path=")
                    a == "--tls-key-path" -> tlsKey = value(a)
                    a.startsWith("--tls-key-path=") -> tlsKey = a.removePrefix("--tls-key-path=")
                    a == "--tls-ca-path" -> tlsCa = value(a)
                    a.startsWith("--tls-ca-path=") -> tlsCa = a.removePrefix("--tls-ca-path=")
                    a == "--tls-expected-cns" -> tlsCns = value(a)
                    a.startsWith("--tls-expected-cns=") ->
                        tlsCns = a.removePrefix("--tls-expected-cns=")
                    a == "--insecure" -> insecure = true
                    a.startsWith("--insecure=") ->
                        insecure = a.removePrefix("--insecure=").toBooleanStrictOrNull()
                            ?: throw ConfigError("$a requires true/false")
                    else -> throw ConfigError("unknown argument: $a")
                }
            }
            return CliArgs(
                etcd = etcd,
                http = http,
                replicationFactor = rf,
                shards = shards,
                deadlock = deadlock,
                metastoreSeeds = metastoreSeeds,
                metastorePeersDeprecated = metastorePeersDep,
                nodeId = nodeId,
                tlsCert = tlsCert,
                tlsKey = tlsKey,
                tlsCa = tlsCa,
                tlsExpectedCns = tlsCns,
                insecure = insecure,
            )
        }
    }
}

private fun String.toIntStrict(flag: String): Int =
    toIntOrNull() ?: throw ConfigError("$flag requires an integer, got '$this'")

private fun String.toLongStrict(flag: String): Long =
    toLongOrNull() ?: throw ConfigError("$flag requires a 64-bit integer, got '$this'")

private fun parseHostPort(raw: String): HostPort {
    val idx = raw.lastIndexOf(':')
    if (idx <= 0 || idx == raw.length - 1) {
        throw ConfigError("invalid host:port '$raw'")
    }
    val port = raw.substring(idx + 1).toIntOrNull()
        ?: throw ConfigError("invalid port in '$raw'")
    if (port !in 1..65535) throw ConfigError("port out of range in '$raw'")
    return HostPort(raw.substring(0, idx), port)
}
