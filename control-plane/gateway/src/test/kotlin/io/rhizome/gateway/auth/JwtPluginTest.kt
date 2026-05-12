package io.rhizome.gateway.auth

import com.auth0.jwt.JWT
import com.auth0.jwt.algorithms.Algorithm
import io.ktor.client.request.get
import io.ktor.client.request.header
import io.ktor.client.statement.bodyAsText
import io.ktor.http.HttpHeaders
import io.ktor.http.HttpStatusCode
import io.ktor.server.application.Application
import io.ktor.server.application.call
import io.ktor.server.response.respondText
import io.ktor.server.routing.get
import io.ktor.server.routing.routing
import io.ktor.server.testing.testApplication
import java.util.Date
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertTrue

class JwtPluginTest {
    private val secret = "supersekrit"

    private fun Application.installAuthRoutes(config: JwtAuthConfig?) {
        configureJwtAuth(config)
        routing {
            authenticated {
                get("/guarded") {
                    val principal = call.attributes.getOrNull(UserPrincipalKey)
                    call.respondText("sub=${principal?.sub};roles=${principal?.roles?.sorted()}")
                }
            }
        }
    }

    private fun sign(issuer: String? = null, sub: String = "alice", roles: List<String> = emptyList()): String {
        val builder = JWT.create().withSubject(sub)
        if (issuer != null) builder.withIssuer(issuer)
        if (roles.isNotEmpty()) builder.withClaim("roles", roles)
        return builder.sign(Algorithm.HMAC256(secret))
    }

    @Test
    fun `missing Authorization header returns 401`() = testApplication {
        application { installAuthRoutes(JwtAuthConfig(secret)) }
        val resp = client.get("/guarded")
        assertEquals(HttpStatusCode.Unauthorized, resp.status)
    }

    @Test
    fun `wrong scheme returns 401`() = testApplication {
        application { installAuthRoutes(JwtAuthConfig(secret)) }
        val resp = client.get("/guarded") { header(HttpHeaders.Authorization, "Basic abc") }
        assertEquals(HttpStatusCode.Unauthorized, resp.status)
    }

    @Test
    fun `invalid signature returns 401`() = testApplication {
        application { installAuthRoutes(JwtAuthConfig(secret)) }
        val forged = JWT.create().withSubject("mallory").sign(Algorithm.HMAC256("wrong"))
        val resp = client.get("/guarded") { header(HttpHeaders.Authorization, "Bearer $forged") }
        assertEquals(HttpStatusCode.Unauthorized, resp.status)
    }

    @Test
    fun `expired token is rejected`() = testApplication {
        application { installAuthRoutes(JwtAuthConfig(secret)) }
        val expired = JWT.create()
            .withSubject("alice")
            .withExpiresAt(Date(System.currentTimeMillis() - 60_000))
            .sign(Algorithm.HMAC256(secret))
        val resp = client.get("/guarded") { header(HttpHeaders.Authorization, "Bearer $expired") }
        assertEquals(HttpStatusCode.Unauthorized, resp.status)
    }

    @Test
    fun `issuer mismatch is rejected when issuer is configured`() = testApplication {
        application { installAuthRoutes(JwtAuthConfig(secret, issuer = "rhizome")) }
        val wrongIss = sign(issuer = "attacker")
        val resp = client.get("/guarded") { header(HttpHeaders.Authorization, "Bearer $wrongIss") }
        assertEquals(HttpStatusCode.Unauthorized, resp.status)
    }

    @Test
    fun `valid token attaches principal with sub and roles`() = testApplication {
        application { installAuthRoutes(JwtAuthConfig(secret)) }
        val token = sign(sub = "alice", roles = listOf("admin", "reader"))
        val resp = client.get("/guarded") { header(HttpHeaders.Authorization, "Bearer $token") }
        assertEquals(HttpStatusCode.OK, resp.status)
        val body = resp.bodyAsText()
        assertTrue(body.contains("sub=alice"), body)
        assertTrue(body.contains("admin") && body.contains("reader"), body)
    }

    @Test
    fun `token missing sub is rejected`() = testApplication {
        application { installAuthRoutes(JwtAuthConfig(secret)) }
        val noSub = JWT.create().sign(Algorithm.HMAC256(secret))
        val resp = client.get("/guarded") { header(HttpHeaders.Authorization, "Bearer $noSub") }
        assertEquals(HttpStatusCode.Unauthorized, resp.status)
    }

    @Test
    fun `dev mode with no secret passes requests through without a principal`() = testApplication {
        application { installAuthRoutes(config = null) }
        val resp = client.get("/guarded")
        assertEquals(HttpStatusCode.OK, resp.status)
        // no principal is stashed when auth is off
        assertTrue(resp.bodyAsText().contains("sub=null"), resp.bodyAsText())
    }
}
