package io.rhizome.gateway.auth

import com.auth0.jwt.JWT
import com.auth0.jwt.JWTVerifier
import com.auth0.jwt.algorithms.Algorithm
import com.auth0.jwt.exceptions.JWTVerificationException
import io.ktor.http.HttpStatusCode
import io.ktor.server.application.Application
import io.ktor.server.application.ApplicationCallPipeline
import io.ktor.server.application.call
import io.ktor.server.request.authorization
import io.ktor.server.response.respond
import io.ktor.server.routing.Route
import io.ktor.server.routing.RouteSelector
import io.ktor.server.routing.RouteSelectorEvaluation
import io.ktor.server.routing.RoutingResolveContext
import io.ktor.server.routing.application
import io.ktor.util.AttributeKey
import org.slf4j.LoggerFactory

/** Read downstream via `call.attributes.getOrNull(UserPrincipalKey)`. */
data class UserPrincipal(val sub: String, val roles: Set<String>)

val UserPrincipalKey: AttributeKey<UserPrincipal> = AttributeKey("rhizome.user")

/** Currently HS256; switching to RS256+JWKS means swapping the algorithm factory only. */
data class JwtAuthConfig(val secret: String, val issuer: String? = null) {
    init {
        require(secret.isNotBlank()) { "JWT secret must not be blank" }
    }
}

private val JwtVerifierKey: AttributeKey<JWTVerifier> = AttributeKey("rhizome.jwt.verifier")
private val log = LoggerFactory.getLogger("io.rhizome.gateway.auth.Jwt")

/** config=null disables auth; [authenticated] routes degrade to plain routes (dev/smoke). */
fun Application.configureJwtAuth(config: JwtAuthConfig?) {
    if (config == null) {
        log.warn("JWT disabled - authenticated() routes will pass through without a principal")
        return
    }
    val algorithm = Algorithm.HMAC256(config.secret)
    val builder = JWT.require(algorithm)
    if (!config.issuer.isNullOrBlank()) builder.withIssuer(config.issuer)
    attributes.put(JwtVerifierKey, builder.build())
    log.info("JWT verifier installed (HS256, issuer={})", config.issuer ?: "<any>")
}

/** 401 on missing/malformed/invalid token; passes through when no verifier is installed. */
fun Route.authenticated(block: Route.() -> Unit) {
    val verifier = application.attributes.getOrNull(JwtVerifierKey)
    if (verifier == null) {
        block()
        return
    }
    val authRoute = createChild(AuthRouteSelector)
    authRoute.intercept(ApplicationCallPipeline.Plugins) {
        val header = call.request.authorization()
        val token = header?.takeIf { it.startsWith("Bearer ", ignoreCase = true) }
            ?.substring("Bearer ".length)
            ?.trim()
        if (token.isNullOrEmpty()) {
            call.respond(HttpStatusCode.Unauthorized, "missing bearer token")
            finish()
            return@intercept
        }
        val decoded = try {
            verifier.verify(token)
        } catch (e: JWTVerificationException) {
            call.respond(HttpStatusCode.Unauthorized, "invalid token: ${e.message}")
            finish()
            return@intercept
        }
        val sub = decoded.subject
        if (sub.isNullOrBlank()) {
            call.respond(HttpStatusCode.Unauthorized, "token missing sub claim")
            finish()
            return@intercept
        }
        val roles = decoded.getClaim("roles")
            .asList(String::class.java)
            .orEmpty()
            .toSet()
        call.attributes.put(UserPrincipalKey, UserPrincipal(sub, roles))
    }
    authRoute.block()
}

private object AuthRouteSelector : RouteSelector() {
    override fun evaluate(context: RoutingResolveContext, segmentIndex: Int): RouteSelectorEvaluation =
        RouteSelectorEvaluation.Transparent

    override fun toString(): String = "(jwt)"
}
