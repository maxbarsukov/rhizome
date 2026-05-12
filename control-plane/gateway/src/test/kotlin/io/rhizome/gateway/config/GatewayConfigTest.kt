package io.rhizome.gateway.config

import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith
import kotlin.test.assertFalse
import kotlin.test.assertNull
import kotlin.test.assertTrue

class GatewayConfigTest {
    @Test
    fun `env supplies the etcd endpoints when no CLI flag is given`() {
        val cfg = GatewayConfig.parse(
            emptyArray(),
            mapOf("RHIZOME_ETCD" to "a:2379,b:2379", "RHIZOME_INSECURE" to "true"),
        )
        assertEquals(listOf("a:2379", "b:2379"), cfg.etcdEndpoints)
    }

    @Test
    fun `CLI flag overrides env for etcd endpoints`() {
        val cfg = GatewayConfig.parse(
            arrayOf("--etcd=cli:2379", "--insecure"),
            mapOf("RHIZOME_ETCD" to "env:2379"),
        )
        assertEquals(listOf("cli:2379"), cfg.etcdEndpoints)
    }

    @Test
    fun `defaults apply when nothing is provided for http and timeout`() {
        val cfg = GatewayConfig.parse(emptyArray(), mapOf("RHIZOME_ETCD" to "x:2379", "RHIZOME_INSECURE" to "true"))
        assertEquals(
            HostPort(GatewayConfig.Companion.Defaults.HTTP_HOST, GatewayConfig.Companion.Defaults.HTTP_PORT),
            cfg.httpAddr,
        )
        assertEquals(GatewayConfig.Companion.Defaults.REQUEST_TIMEOUT_MS, cfg.requestTimeoutMs)
    }

    @Test
    fun `jwt is disabled by default and can be enabled via env`() {
        val off = GatewayConfig.parse(emptyArray(), mapOf("RHIZOME_ETCD" to "x:2379", "RHIZOME_INSECURE" to "true"))
        assertFalse(off.jwtEnabled)
        assertNull(off.jwtSecret)

        val on = GatewayConfig.parse(
            emptyArray(),
            mapOf(
                "RHIZOME_ETCD" to "x:2379",
                "RHIZOME_JWT_SECRET" to "s3cret",
                "RHIZOME_INSECURE" to "true",
            ),
        )
        assertTrue(on.jwtEnabled)
        assertEquals("s3cret", on.jwtSecret)
    }

    @Test
    fun `missing etcd produces a targeted config error`() {
        val ex = assertFailsWith<ConfigError> { GatewayConfig.parse(emptyArray(), emptyMap()) }
        assertTrue(ex.message!!.contains("etcd endpoints missing"), ex.message)
    }

    @Test
    fun `bad port in http address is rejected`() {
        assertFailsWith<ConfigError> {
            GatewayConfig.parse(
                arrayOf("--http=127.0.0.1:0"),
                mapOf("RHIZOME_ETCD" to "x:2379", "RHIZOME_INSECURE" to "true"),
            )
        }
    }

    @Test
    fun `unknown flag fails fast rather than being silently dropped`() {
        assertFailsWith<ConfigError> {
            GatewayConfig.parse(
                arrayOf("--wat=1"),
                mapOf("RHIZOME_ETCD" to "x:2379", "RHIZOME_INSECURE" to "true"),
            )
        }
    }

    @Test
    fun `timeout below minimum is rejected at init`() {
        // init-block require() throws plain IllegalArgumentException;
        // ConfigError is reserved for parse-layer failures.
        assertFailsWith<IllegalArgumentException> {
            GatewayConfig.parse(
                arrayOf("--request-timeout-ms=10"),
                mapOf("RHIZOME_ETCD" to "x:2379", "RHIZOME_INSECURE" to "true"),
            )
        }
    }

    @Test
    fun `shard count defaults when nothing is provided`() {
        val cfg = GatewayConfig.parse(emptyArray(), mapOf("RHIZOME_ETCD" to "x:2379", "RHIZOME_INSECURE" to "true"))
        assertEquals(GatewayConfig.Companion.Defaults.SHARD_COUNT, cfg.shardCount)
    }

    @Test
    fun `shard count can be set via env or flag with flag winning`() {
        val fromEnv = GatewayConfig.parse(
            emptyArray(),
            mapOf(
                "RHIZOME_ETCD" to "x:2379",
                "RHIZOME_SHARD_COUNT" to "8",
                "RHIZOME_INSECURE" to "true",
            ),
        )
        assertEquals(8, fromEnv.shardCount)

        val fromFlag = GatewayConfig.parse(
            arrayOf("--shard-count=32", "--insecure"),
            mapOf("RHIZOME_ETCD" to "x:2379", "RHIZOME_SHARD_COUNT" to "8"),
        )
        assertEquals(32, fromFlag.shardCount)
    }

    @Test
    fun `shard count out of range is rejected at init`() {
        assertFailsWith<IllegalArgumentException> {
            GatewayConfig.parse(
                arrayOf("--shard-count=0"),
                mapOf("RHIZOME_ETCD" to "x:2379", "RHIZOME_INSECURE" to "true"),
            )
        }
    }

    @Test
    fun `TLS off requires explicit insecure`() {
        // Default (no TLS, no --insecure) must reject - operators must
        // opt into plaintext, not get it as an accidental fallback.
        assertFailsWith<IllegalArgumentException> {
            GatewayConfig.parse(emptyArray(), mapOf("RHIZOME_ETCD" to "x:2379"))
        }
    }

    @Test
    fun `insecure flag enables plaintext explicitly`() {
        val cfg = GatewayConfig.parse(
            arrayOf("--insecure"),
            mapOf("RHIZOME_ETCD" to "x:2379", "RHIZOME_INSECURE" to "true"),
        )
        assertNull(cfg.tls)
        assertTrue(cfg.insecure)
    }

    @Test
    fun `partial TLS material is rejected`() {
        assertFailsWith<ConfigError> {
            GatewayConfig.parse(
                arrayOf("--tls-cert-path=/x/cert.pem", "--tls-key-path=/x/key.pem"),
                mapOf("RHIZOME_ETCD" to "x:2379", "RHIZOME_INSECURE" to "true"),
            )
        }
    }

    @Test
    fun `complete TLS material round-trips through parse`() {
        val cfg = GatewayConfig.parse(
            arrayOf(
                "--tls-cert-path=/x/cert.pem",
                "--tls-key-path=/x/key.pem",
                "--tls-ca-path=/x/ca.pem",
                "--tls-expected-cns=node1,node2",
            ),
            mapOf("RHIZOME_ETCD" to "x:2379"),
        )
        assertFalse(cfg.insecure)
        val tls = cfg.tls ?: error("expected TlsConfig")
        assertEquals("/x/cert.pem", tls.certPath.toString())
        assertEquals("/x/key.pem", tls.keyPath.toString())
        assertEquals("/x/ca.pem", tls.caPath.toString())
        assertEquals(setOf("node1", "node2"), tls.expectedCns)
    }

    @Test
    fun `insecure with TLS material is rejected`() {
        assertFailsWith<ConfigError> {
            GatewayConfig.parse(
                arrayOf(
                    "--tls-cert-path=/x/cert.pem",
                    "--tls-key-path=/x/key.pem",
                    "--tls-ca-path=/x/ca.pem",
                    "--insecure",
                ),
                mapOf("RHIZOME_ETCD" to "x:2379", "RHIZOME_INSECURE" to "true"),
            )
        }
    }
}
