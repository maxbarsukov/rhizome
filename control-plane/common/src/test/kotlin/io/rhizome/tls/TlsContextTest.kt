package io.rhizome.tls

import java.nio.file.Files
import java.nio.file.Path
import kotlin.io.path.createTempDirectory
import kotlin.io.path.div
import kotlin.io.path.writeText
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith
import kotlin.test.assertNotNull

/**
 * - common-side mTLS module smoke tests. Verifies file-loading
 * gates and that `serverSslContext()` / `clientSslContext()` build
 * without throwing on a self-signed PKI generated via `openssl` in a
 * temp dir.
 *
 * The PKI is throwaway and never leaves the test runtime - we don't
 * persist the generator output beyond the test method.
 */
class TlsContextTest {

    @Test
    fun `load rejects missing cert path`() {
        val dir = createTempDirectory("tls-test-")
        val key = dir / "k.pem"
        val ca = dir / "ca.pem"
        Files.writeString(key, "stub")
        Files.writeString(ca, "stub")
        assertFailsWith<IllegalArgumentException> {
            TlsContext.load(dir / "missing.crt", key, ca)
        }
    }

    @Test
    fun `load rejects missing key path`() {
        val dir = createTempDirectory("tls-test-")
        val cert = dir / "c.pem"
        val ca = dir / "ca.pem"
        Files.writeString(cert, "stub")
        Files.writeString(ca, "stub")
        assertFailsWith<IllegalArgumentException> {
            TlsContext.load(cert, dir / "missing.key", ca)
        }
    }

    @Test
    fun `load rejects missing CA path`() {
        val dir = createTempDirectory("tls-test-")
        val cert = dir / "c.pem"
        val key = dir / "k.pem"
        Files.writeString(cert, "stub")
        Files.writeString(key, "stub")
        assertFailsWith<IllegalArgumentException> {
            TlsContext.load(cert, key, dir / "missing.ca")
        }
    }

    @Test
    fun `expectedCns round-trips through load`() {
        val (cert, key, ca) = makeStubFiles()
        val ctx = TlsContext.load(cert, key, ca, setOf("node1", "node2"))
        assertEquals(setOf("node1", "node2"), ctx.expectedCns)
    }

    @Test
    fun `server and client ssl contexts build from a real self-signed PKI`() {
        // openssl is the easiest way to get a usable PEM bundle in
        // a unit test; bouncy-castle would work too but is heavier.
        // If the runner doesn't have openssl, skip - that's the
        // operator's CI gap, not a logic bug here.
        val pki = generateOpenSslPki() ?: return
        val ctx = TlsContext.load(pki.cert, pki.key, pki.ca)
        assertNotNull(ctx.serverSslContext())
        assertNotNull(ctx.clientSslContext())
    }

    private fun makeStubFiles(): Triple<Path, Path, Path> {
        val dir = createTempDirectory("tls-test-")
        val cert = dir / "c.pem"
        val key = dir / "k.pem"
        val ca = dir / "ca.pem"
        cert.writeText("stub")
        key.writeText("stub")
        ca.writeText("stub")
        return Triple(cert, key, ca)
    }

    private data class Pki(val cert: Path, val key: Path, val ca: Path)

    private fun generateOpenSslPki(): Pki? {
        val dir = createTempDirectory("tls-pki-")
        val ca = dir / "ca.pem"
        val cert = dir / "node.crt"
        val key = dir / "node.key"
        val csr = dir / "node.csr"
        val ext = dir / "san.ext"
        ext.writeText("subjectAltName=DNS:localhost,IP:127.0.0.1")
        val caCmd = listOf(
            "openssl", "req", "-x509", "-newkey", "rsa:2048", "-nodes",
            "-keyout", (dir / "ca.key").toString(),
            "-out", ca.toString(),
            "-days", "1", "-subj", "/CN=test-ca",
        )
        val csrCmd = listOf(
            "openssl", "req", "-newkey", "rsa:2048", "-nodes",
            "-keyout", key.toString(),
            "-out", csr.toString(),
            "-subj", "/CN=localhost",
        )
        val signCmd = listOf(
            "openssl", "x509", "-req", "-in", csr.toString(),
            "-CA", ca.toString(),
            "-CAkey", (dir / "ca.key").toString(),
            "-CAcreateserial",
            "-out", cert.toString(),
            "-days", "1",
            "-extfile", ext.toString(),
        )
        val cmds = listOf(caCmd, csrCmd, signCmd)
        for (cmd in cmds) {
            val rc = runCatching {
                ProcessBuilder(cmd).redirectErrorStream(true).start().waitFor()
            }.getOrNull() ?: return null
            if (rc != 0) return null
        }
        return Pki(cert, key, ca)
    }
}
