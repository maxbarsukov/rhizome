package io.rhizome.gateway.graphql

import graphql.ExceptionWhileDataFetching
import io.ktor.http.ContentType
import io.ktor.http.HttpStatusCode
import io.ktor.server.application.Application
import io.ktor.server.application.call
import io.ktor.server.request.receiveText
import io.ktor.server.response.respondText
import io.ktor.server.routing.Route
import io.ktor.server.routing.post
import io.ktor.server.routing.routing
import io.rhizome.gateway.auth.authenticated
import kotlinx.serialization.json.Json
import kotlinx.serialization.json.JsonElement
import kotlinx.serialization.json.JsonObject
import kotlinx.serialization.json.JsonPrimitive
import kotlinx.serialization.json.buildJsonObject
import kotlinx.serialization.json.jsonObject
import kotlinx.serialization.json.jsonPrimitive

/**
 * POST /graphql. 200 + errors-envelope for normal GraphQL errors, 400 for JSON parse
 * failures, propagates [ResolverException] httpStatus (e.g. 503 unavailable, 400 bad request).
 */
fun Application.installGraphQlRoutes(engine: GraphQlEngine, json: Json = Json) {
    routing {
        authenticated {
            graphQlRoute(engine, json)
        }
    }
}

internal fun Route.graphQlRoute(engine: GraphQlEngine, json: Json) {
    post("/graphql") {
        val raw = call.receiveText()
        val request = try {
            json.parseToJsonElement(raw).jsonObject
        } catch (e: Exception) {
            call.respondText(
                """{"errors":[{"message":"invalid JSON body: ${escape(e.message)}"}]}""",
                ContentType.Application.Json,
                HttpStatusCode.BadRequest,
            )
            return@post
        }

        val query = request["query"]?.jsonPrimitive?.content
        if (query.isNullOrBlank()) {
            call.respondText(
                """{"errors":[{"message":"query field is required"}]}""",
                ContentType.Application.Json,
                HttpStatusCode.BadRequest,
            )
            return@post
        }

        val variables = (request["variables"] as? JsonObject)?.let { toPlainMap(it) }.orEmpty()
        val operationName = request["operationName"]?.jsonPrimitive?.contentOrNullSafe()

        val result = engine.execute(query, variables, operationName)

        // graphql-java parks DataFetcher exceptions in result.errors - scan for ResolverException
        // to surface its httpStatus. Schema/syntax errors stay 200 with the errors envelope.
        val status = result.errors
            .asSequence()
            .mapNotNull { (it as? ExceptionWhileDataFetching)?.exception }
            .mapNotNull { it as? ResolverException }
            .firstOrNull()
            ?.let { HttpStatusCode.fromValue(it.httpStatus) }
            ?: HttpStatusCode.OK

        val body = toJson(result.toSpecification())
        call.respondText(body, ContentType.Application.Json, status)
    }
}

private fun toPlainMap(obj: JsonObject): Map<String, Any?> =
    obj.mapValues { (_, v) -> fromJsonElement(v) }

private fun fromJsonElement(el: JsonElement): Any? = when (el) {
    is JsonPrimitive -> when {
        el.isString -> el.content
        el.content == "null" -> null
        else -> el.content.toLongOrNull()
            ?: el.content.toDoubleOrNull()
            ?: el.content.toBooleanStrictOrNull()
            ?: el.content
    }
    is JsonObject -> el.mapValues { (_, v) -> fromJsonElement(v) }
    is kotlinx.serialization.json.JsonArray -> el.map(::fromJsonElement)
}

private fun JsonPrimitive.contentOrNullSafe(): String? =
    if (isString) content else content.takeIf { it != "null" }

private fun escape(s: String?): String =
    (s ?: "").replace("\\", "\\\\").replace("\"", "\\\"")

private fun toJson(value: Any?): String = when (value) {
    null -> "null"
    is String -> "\"${escape(value)}\""
    is Boolean -> value.toString()
    is Number -> value.toString()
    is Map<*, *> -> value.entries.joinToString(",", "{", "}") { (k, v) ->
        "\"${escape(k.toString())}\":${toJson(v)}"
    }
    is Iterable<*> -> value.joinToString(",", "[", "]", transform = ::toJson)
    else -> "\"${escape(value.toString())}\""
}
