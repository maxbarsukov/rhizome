package io.rhizome.orchestrator.http

import io.ktor.http.HttpStatusCode
import io.ktor.server.application.Application
import io.ktor.server.application.call
import io.ktor.server.response.respond
import io.ktor.server.response.respondText
import io.ktor.server.routing.get
import io.ktor.server.routing.routing
import java.util.concurrent.atomic.AtomicBoolean

/**
 * Shared readiness gate. Mirrors the Rust node's `Readiness` - starts
 * `false`, flipped to `true` once the orchestrator has finished
 * subscribing to etcd watches.
 */
class Readiness(initial: Boolean = false) {
    private val flag = AtomicBoolean(initial)

    fun markReady() {
        flag.set(true)
    }

    fun markUnready() {
        flag.set(false)
    }

    fun isReady(): Boolean = flag.get()
}

/**
 * Wire `/live` (always 200 while the process handles requests) and
 * `/ready` (200 iff `readiness.isReady()`, else 503).
 */
fun Application.installHealthRoutes(readiness: Readiness) {
    routing {
        get("/live") {
            call.respondText("ok")
        }
        get("/ready") {
            if (readiness.isReady()) {
                call.respondText("ready")
            } else {
                call.respond(HttpStatusCode.ServiceUnavailable, "not ready")
            }
        }
    }
}
