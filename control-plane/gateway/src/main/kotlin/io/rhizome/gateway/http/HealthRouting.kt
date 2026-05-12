package io.rhizome.gateway.http

import io.ktor.http.HttpStatusCode
import io.ktor.server.application.Application
import io.ktor.server.application.call
import io.ktor.server.response.respond
import io.ktor.server.response.respondText
import io.ktor.server.routing.get
import io.ktor.server.routing.routing
import java.util.concurrent.atomic.AtomicBoolean

/** /live is always 200; /ready flips once the etcd subscription and a route exist. */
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
