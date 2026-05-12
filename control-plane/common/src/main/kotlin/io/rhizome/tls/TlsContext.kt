package io.rhizome.tls

import io.grpc.netty.shaded.io.grpc.netty.GrpcSslContexts
import io.grpc.netty.shaded.io.netty.handler.ssl.ClientAuth
import io.grpc.netty.shaded.io.netty.handler.ssl.SslContext
import java.nio.file.Files
import java.nio.file.Path

/**
 * Loads (cert, key, ca) from disk and builds gRPC SslContexts for both server and
 * client roles. `expectedCns` is application-layer enforcement; the Netty handshake
 * itself trusts any CA-signed leaf.
 */
class TlsContext private constructor(
    val certPath: Path,
    val keyPath: Path,
    val caPath: Path,
    val expectedCns: Set<String>,
) {
    /** Server-side context; requires client cert auth signed by the configured CA. */
    fun serverSslContext(): SslContext =
        GrpcSslContexts.forServer(certPath.toFile(), keyPath.toFile())
            .trustManager(caPath.toFile())
            .clientAuth(ClientAuth.REQUIRE)
            .build()

    /** Client-side context; supplies identity for mutual auth + validates server chain. */
    fun clientSslContext(): SslContext =
        GrpcSslContexts.forClient()
            .trustManager(caPath.toFile())
            .keyManager(certPath.toFile(), keyPath.toFile())
            .build()

    companion object {
        /** Netty handles PEM decoding lazily; malformed certs surface on the first handshake. */
        fun load(
            certPath: Path,
            keyPath: Path,
            caPath: Path,
            expectedCns: Set<String> = emptySet(),
        ): TlsContext {
            requireReadable(certPath, "TLS cert")
            requireReadable(keyPath, "TLS key")
            requireReadable(caPath, "TLS CA")
            return TlsContext(certPath, keyPath, caPath, expectedCns)
        }

        private fun requireReadable(path: Path, label: String) {
            require(Files.exists(path)) { "$label not found: $path" }
            require(Files.isReadable(path)) { "$label not readable: $path" }
        }
    }
}
