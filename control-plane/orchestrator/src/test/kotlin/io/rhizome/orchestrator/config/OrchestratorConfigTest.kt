package io.rhizome.orchestrator.config

import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith
import kotlin.test.assertFalse
import kotlin.test.assertNull
import kotlin.test.assertTrue

class OrchestratorConfigTest {
    @Test
    fun `cli etcd splits comma separated list`() {
        val cfg = OrchestratorConfig.parse(
            arrayOf("--etcd", "a:2379,b:2379,c:2379"),
            mapOf("RHIZOME_INSECURE" to "true"),
        )
        assertEquals(listOf("a:2379", "b:2379", "c:2379"), cfg.etcdEndpoints)
    }

    @Test
    fun `env etcd is used when cli absent`() {
        val cfg = OrchestratorConfig.parse(
            emptyArray(),
            mapOf("RHIZOME_ETCD" to "x:2379", "RHIZOME_INSECURE" to "true"),
        )
        assertEquals(listOf("x:2379"), cfg.etcdEndpoints)
    }

    @Test
    fun `cli overrides env`() {
        val cfg = OrchestratorConfig.parse(
            arrayOf("--etcd=cli:1"),
            mapOf("RHIZOME_ETCD" to "env:1", "RHIZOME_INSECURE" to "true"),
        )
        assertEquals(listOf("cli:1"), cfg.etcdEndpoints)
    }

    @Test
    fun `missing etcd is rejected`() {
        val e = assertFailsWith<ConfigError> {
            OrchestratorConfig.parse(emptyArray(), emptyMap())
        }
        assertTrue(e.message!!.contains("etcd"))
    }

    @Test
    fun `http defaults applied when unset`() {
        val cfg = OrchestratorConfig.parse(
            arrayOf("--etcd=x:1"),
            mapOf("RHIZOME_INSECURE" to "true"),
        )
        assertEquals(OrchestratorConfig.Companion.Defaults.HTTP_PORT, cfg.httpAddr.port)
        assertEquals(OrchestratorConfig.Companion.Defaults.HTTP_HOST, cfg.httpAddr.host)
    }

    @Test
    fun `http value parses host and port`() {
        val cfg = OrchestratorConfig.parse(
            arrayOf("--etcd=x:1", "--http=127.0.0.1:9999"),
            mapOf("RHIZOME_INSECURE" to "true"),
        )
        assertEquals("127.0.0.1", cfg.httpAddr.host)
        assertEquals(9999, cfg.httpAddr.port)
    }

    @Test
    fun `bad port range is rejected`() {
        assertFailsWith<ConfigError> {
            OrchestratorConfig.parse(
                arrayOf("--etcd=x:1", "--http=127.0.0.1:70000"),
                mapOf("RHIZOME_INSECURE" to "true"),
            )
        }
    }

    @Test
    fun `non numeric replication factor is rejected`() {
        assertFailsWith<ConfigError> {
            OrchestratorConfig.parse(
                arrayOf("--etcd=x:1", "--replication-factor", "oops"),
                mapOf("RHIZOME_INSECURE" to "true"),
            )
        }
    }

    @Test
    fun `zero replication factor is rejected`() {
        assertFailsWith<IllegalArgumentException> {
            OrchestratorConfig.parse(
                arrayOf("--etcd=x:1", "--replication-factor=0"),
                mapOf("RHIZOME_INSECURE" to "true"),
            )
        }
    }

    @Test
    fun `replication factor from env`() {
        val cfg = OrchestratorConfig.parse(
            arrayOf("--etcd=x:1"),
            mapOf("RHIZOME_REPLICATION_FACTOR" to "5", "RHIZOME_INSECURE" to "true"),
        )
        assertEquals(5, cfg.replicationFactor)
    }

    @Test
    fun `shard count from cli overrides env`() {
        val cfg = OrchestratorConfig.parse(
            arrayOf("--etcd=x:1", "--shards=16"),
            mapOf("RHIZOME_SHARD_COUNT" to "2", "RHIZOME_INSECURE" to "true"),
        )
        assertEquals(16, cfg.shardCount)
    }

    @Test
    fun `unknown flag is rejected`() {
        assertFailsWith<ConfigError> {
            OrchestratorConfig.parse(arrayOf("--etcd=x:1", "--bogus"), emptyMap())
        }
    }

    @Test
    fun `deadlock address defaults to 0_0_0_0 8090 when unset`() {
        val cfg = OrchestratorConfig.parse(
            arrayOf("--etcd=x:1"),
            mapOf("RHIZOME_INSECURE" to "true"),
        )
        assertEquals("0.0.0.0", cfg.deadlockAddr?.host)
        assertEquals(8090, cfg.deadlockAddr?.port)
    }

    @Test
    fun `deadlock cli overrides default`() {
        val cfg = OrchestratorConfig.parse(
            arrayOf("--etcd=x:1", "--deadlock=127.0.0.1:9500"),
            mapOf("RHIZOME_INSECURE" to "true"),
        )
        assertEquals("127.0.0.1", cfg.deadlockAddr?.host)
        assertEquals(9500, cfg.deadlockAddr?.port)
    }

    @Test
    fun `deadlock env used when cli absent`() {
        val cfg = OrchestratorConfig.parse(
            arrayOf("--etcd=x:1"),
            mapOf("RHIZOME_DEADLOCK_ADDR" to "host:9091", "RHIZOME_INSECURE" to "true"),
        )
        assertEquals("host", cfg.deadlockAddr?.host)
        assertEquals(9091, cfg.deadlockAddr?.port)
    }

    @Test
    fun `deadlock off disables the detector`() {
        val cfg = OrchestratorConfig.parse(
            arrayOf("--etcd=x:1", "--deadlock=off"),
            mapOf("RHIZOME_INSECURE" to "true"),
        )
        assertEquals(null, cfg.deadlockAddr)
    }

    @Test
    fun `metastore seeds parsed from cli`() {
        val cfg = OrchestratorConfig.parse(
            arrayOf(
                "--etcd=x:1",
                "--metastore-seeds=ms1:7780,ms2:7780,ms3:7780",
                "--node-id=42",
            ),
            mapOf("RHIZOME_INSECURE" to "true"),
        )
        assertEquals(listOf("ms1:7780", "ms2:7780", "ms3:7780"), cfg.metastoreSeeds)
        assertEquals(42L, cfg.nodeId)
    }

    @Test
    fun `deprecated --metastore-peers cli is still accepted (ADR-008 alias)`() {
        val cfg = OrchestratorConfig.parse(
            arrayOf(
                "--etcd=x:1",
                "--metastore-peers=ms1:7780",
                "--node-id=1",
            ),
            mapOf("RHIZOME_INSECURE" to "true"),
        )
        assertEquals(listOf("ms1:7780"), cfg.metastoreSeeds)
    }

    @Test
    fun `cli --metastore-seeds wins over deprecated --metastore-peers`() {
        val cfg = OrchestratorConfig.parse(
            arrayOf(
                "--etcd=x:1",
                "--metastore-seeds=new:7780",
                "--metastore-peers=old:7780",
                "--node-id=1",
            ),
            mapOf("RHIZOME_INSECURE" to "true"),
        )
        assertEquals(listOf("new:7780"), cfg.metastoreSeeds)
    }

    @Test
    fun `metastore seeds env used when cli absent`() {
        val cfg = OrchestratorConfig.parse(
            arrayOf("--etcd=x:1"),
            mapOf(
                "METASTORE_SEEDS" to "ms1:7780",
                "NODE_ID" to "7",
                "RHIZOME_INSECURE" to "true",
            ),
        )
        assertEquals(listOf("ms1:7780"), cfg.metastoreSeeds)
        assertEquals(7L, cfg.nodeId)
    }

    @Test
    fun `RHIZOME_METASTORE_SEEDS env is honoured`() {
        val cfg = OrchestratorConfig.parse(
            arrayOf("--etcd=x:1"),
            mapOf(
                "RHIZOME_METASTORE_SEEDS" to "ms1:7780,ms2:7780",
                "RHIZOME_NODE_ID" to "3",
                "RHIZOME_INSECURE" to "true",
            ),
        )
        assertEquals(listOf("ms1:7780", "ms2:7780"), cfg.metastoreSeeds)
        assertEquals(3L, cfg.nodeId)
    }

    @Test
    fun `deprecated METASTORE_PEERS env is still accepted (ADR-008 alias)`() {
        val cfg = OrchestratorConfig.parse(
            arrayOf("--etcd=x:1"),
            mapOf(
                "METASTORE_PEERS" to "ms1:7780",
                "RHIZOME_NODE_ID" to "1",
                "RHIZOME_INSECURE" to "true",
            ),
        )
        assertEquals(listOf("ms1:7780"), cfg.metastoreSeeds)
    }

    @Test
    fun `seeds-env beats deprecated peers-env`() {
        val cfg = OrchestratorConfig.parse(
            arrayOf("--etcd=x:1"),
            mapOf(
                "RHIZOME_METASTORE_SEEDS" to "new:7780",
                "RHIZOME_METASTORE_PEERS" to "old:7780",
                "RHIZOME_NODE_ID" to "1",
                "RHIZOME_INSECURE" to "true",
            ),
        )
        assertEquals(listOf("new:7780"), cfg.metastoreSeeds)
    }

    @Test
    fun `metastore without nodeId is rejected`() {
        assertFailsWith<IllegalArgumentException> {
            OrchestratorConfig.parse(
                arrayOf("--etcd=x:1", "--metastore-seeds=ms1:7780"),
                mapOf("RHIZOME_INSECURE" to "true"),
            )
        }
    }

    @Test
    fun `empty metastore seeds means disabled replication`() {
        val cfg = OrchestratorConfig.parse(
            arrayOf("--etcd=x:1"),
            mapOf("RHIZOME_INSECURE" to "true"),
        )
        assertEquals(emptyList(), cfg.metastoreSeeds)
        assertEquals(0L, cfg.nodeId)
    }

    @Test
    fun `non numeric nodeId is rejected`() {
        assertFailsWith<ConfigError> {
            OrchestratorConfig.parse(
                arrayOf("--etcd=x:1", "--node-id", "nope"),
                mapOf("RHIZOME_INSECURE" to "true"),
            )
        }
    }

    @Test
    fun `TLS off requires explicit insecure`() {
        // Default (no TLS, no --insecure) must reject - operators must
        // opt into plaintext, not get it as an accidental fallback.
        assertFailsWith<IllegalArgumentException> {
            OrchestratorConfig.parse(arrayOf("--etcd=x:1"), emptyMap())
        }
    }

    @Test
    fun `complete TLS material round-trips through parse`() {
        val cfg = OrchestratorConfig.parse(
            arrayOf(
                "--etcd=x:1",
                "--tls-cert-path=/x/cert.pem",
                "--tls-key-path=/x/key.pem",
                "--tls-ca-path=/x/ca.pem",
                "--tls-expected-cns=orchestrator1,orchestrator2",
            ),
            emptyMap(),
        )
        assertFalse(cfg.insecure)
        val tls = cfg.tls ?: error("expected TlsConfig")
        assertEquals("/x/cert.pem", tls.certPath.toString())
        assertEquals("/x/key.pem", tls.keyPath.toString())
        assertEquals("/x/ca.pem", tls.caPath.toString())
        assertEquals(setOf("orchestrator1", "orchestrator2"), tls.expectedCns)
    }

    @Test
    fun `partial TLS material is rejected`() {
        assertFailsWith<ConfigError> {
            OrchestratorConfig.parse(
                arrayOf("--etcd=x:1", "--tls-cert-path=/x/c.pem", "--tls-key-path=/x/k.pem"),
                emptyMap(),
            )
        }
    }

    @Test
    fun `insecure with TLS material is rejected`() {
        assertFailsWith<ConfigError> {
            OrchestratorConfig.parse(
                arrayOf(
                    "--etcd=x:1",
                    "--tls-cert-path=/x/c.pem",
                    "--tls-key-path=/x/k.pem",
                    "--tls-ca-path=/x/ca.pem",
                    "--insecure",
                ),
                emptyMap(),
            )
        }
    }

    @Test
    fun `insecure flag enables plaintext explicitly`() {
        val cfg = OrchestratorConfig.parse(
            arrayOf("--etcd=x:1", "--insecure"),
            emptyMap(),
        )
        assertNull(cfg.tls)
        assertTrue(cfg.insecure)
    }
}
