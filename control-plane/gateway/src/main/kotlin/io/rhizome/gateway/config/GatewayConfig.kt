package io.rhizome.gateway.config

import java.nio.file.Path
import java.nio.file.Paths

/** mTLS material for the gateway -> rhizome-node channel pool. */
data class TlsConfig(
    val certPath: Path,
    val keyPath: Path,
    val caPath: Path,
    val expectedCns: Set<String> = emptySet(), // empty = any CA-signed leaf
)

/**
 * Resolved configuration. Precedence: built-in defaults < env (`RHIZOME_*`) < CLI flags.
 * JWT validation is skipped when [jwtSecret] is null/blank (dev only).
 */
data class GatewayConfig(
    val etcdEndpoints: List<String>,
    val httpAddr: HostPort,
    val jwtSecret: String?,
    val jwtIssuer: String?,
    val requestTimeoutMs: Long,
    val shardCount: Int,
    /** null requires [insecure] = true. */
    val tls: TlsConfig?,
    /** Plaintext gRPC opt-in; forbidden by default to avoid silent fallback. */
    val insecure: Boolean,
) {
    init {
        require(etcdEndpoints.isNotEmpty()) { "etcd endpoints must not be empty" }
        require(requestTimeoutMs in 100..60_000) {
            "request_timeout_ms must be between 100 and 60000 (got $requestTimeoutMs)"
        }
        require(shardCount in 1..4096) {
            "shard_count must be between 1 and 4096 (got $shardCount)"
        }
        require(tls != null || insecure) {
            "TLS paths missing - supply --tls-cert/--tls-key/--tls-ca, " +
                "or pass --insecure to opt into plaintext gRPC"
        }
    }

    val jwtEnabled: Boolean get() = !jwtSecret.isNullOrBlank()

    companion object {
        object Defaults {
            const val HTTP_HOST: String = "0.0.0.0"
            const val HTTP_PORT: Int = 8081
            const val REQUEST_TIMEOUT_MS: Long = 5_000
            const val SHARD_COUNT: Int = 16
        }

        fun parse(args: Array<String>, env: Map<String, String>): GatewayConfig {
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

            val jwtSecret = parsed.jwtSecret ?: env["RHIZOME_JWT_SECRET"]
            val jwtIssuer = parsed.jwtIssuer ?: env["RHIZOME_JWT_ISSUER"]

            val requestTimeoutMs = parsed.requestTimeoutMs
                ?: env["RHIZOME_REQUEST_TIMEOUT_MS"]?.toLongOrNull()
                ?: Defaults.REQUEST_TIMEOUT_MS

            val shardCount = parsed.shardCount
                ?: env["RHIZOME_SHARD_COUNT"]?.toIntOrNull()
                ?: Defaults.SHARD_COUNT

            val tls = resolveTls(parsed, env)
            val insecure = parsed.insecure
                ?: env["RHIZOME_INSECURE"]?.toBooleanStrictOrNull()
                ?: false
            if (tls != null && insecure) {
                throw ConfigError("--insecure is incompatible with TLS material being set")
            }

            return GatewayConfig(
                etcdEndpoints = etcdEndpoints,
                httpAddr = httpAddr,
                jwtSecret = jwtSecret,
                jwtIssuer = jwtIssuer,
                requestTimeoutMs = requestTimeoutMs,
                shardCount = shardCount,
                tls = tls,
                insecure = insecure,
            )
        }

        /**
         * Resolve `(cert, key, ca, expectedCns)` from CLI args + env.
         * If all three paths are absent -> `null` (plaintext path).
         * If a partial set is supplied -> [ConfigError]. Empty
         * `expectedCns` means "any CA-signed leaf".
         */
        // (cert, key, ca) - all three required together for mTLS.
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
    }
}

data class HostPort(val host: String, val port: Int) {
    override fun toString(): String = "$host:$port"
}

class ConfigError(msg: String) : IllegalArgumentException(msg)

private data class CliArgs(
    val etcd: String? = null,
    val http: String? = null,
    val jwtSecret: String? = null,
    val jwtIssuer: String? = null,
    val requestTimeoutMs: Long? = null,
    val shardCount: Int? = null,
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
            var jwtSecret: String? = null
            var jwtIssuer: String? = null
            var timeoutMs: Long? = null
            var shardCount: Int? = null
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
                    a == "--jwt-secret" -> jwtSecret = value(a)
                    a.startsWith("--jwt-secret=") -> jwtSecret = a.removePrefix("--jwt-secret=")
                    a == "--jwt-issuer" -> jwtIssuer = value(a)
                    a.startsWith("--jwt-issuer=") -> jwtIssuer = a.removePrefix("--jwt-issuer=")
                    a == "--request-timeout-ms" -> timeoutMs = value(a).toLongStrict(a)
                    a.startsWith("--request-timeout-ms=") ->
                        timeoutMs = a.removePrefix("--request-timeout-ms=").toLongStrict(a)
                    a == "--shard-count" -> shardCount = value(a).toIntStrict(a)
                    a.startsWith("--shard-count=") ->
                        shardCount = a.removePrefix("--shard-count=").toIntStrict(a)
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
                            ?: throw ConfigError("$a requires true/false, got '$a'")
                    else -> throw ConfigError("unknown argument: $a")
                }
            }
            return CliArgs(
                etcd = etcd,
                http = http,
                jwtSecret = jwtSecret,
                jwtIssuer = jwtIssuer,
                requestTimeoutMs = timeoutMs,
                shardCount = shardCount,
                tlsCert = tlsCert,
                tlsKey = tlsKey,
                tlsCa = tlsCa,
                tlsExpectedCns = tlsCns,
                insecure = insecure,
            )
        }
    }
}

private fun String.toLongStrict(flag: String): Long =
    toLongOrNull() ?: throw ConfigError("$flag requires an integer, got '$this'")

private fun String.toIntStrict(flag: String): Int =
    toIntOrNull() ?: throw ConfigError("$flag requires an integer, got '$this'")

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
