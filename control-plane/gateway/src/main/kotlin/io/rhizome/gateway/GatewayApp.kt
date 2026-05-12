package io.rhizome.gateway

import io.ktor.server.application.Application
import io.rhizome.chrysalis.InMemorySchemaRegistry
import io.rhizome.chrysalis.SchemaRegistry
import io.rhizome.gateway.auth.JwtAuthConfig
import io.rhizome.gateway.auth.configureJwtAuth
import io.rhizome.gateway.graphql.GraphQlEngine
import io.rhizome.gateway.graphql.Resolvers
import io.rhizome.gateway.graphql.SchemaBuilder
import io.rhizome.gateway.graphql.installGraphQlRoutes
import io.rhizome.gateway.http.Readiness
import io.rhizome.gateway.http.installHealthRoutes
import io.rhizome.gateway.routing.ShardRouter

/**
 * Wires up a gateway Application. JWT verifier must land before any route installs -
 * `authenticated {}` captures it at route-build time.
 */
fun Application.installGateway(
    readiness: Readiness,
    router: ShardRouter,
    auth: JwtAuthConfig?,
    schemaRegistry: SchemaRegistry = InMemorySchemaRegistry(),
) {
    configureJwtAuth(auth)
    installHealthRoutes(readiness)
    val engine = GraphQlEngine(SchemaBuilder.build(Resolvers(router, schemaRegistry)))
    installGraphQlRoutes(engine)
}
