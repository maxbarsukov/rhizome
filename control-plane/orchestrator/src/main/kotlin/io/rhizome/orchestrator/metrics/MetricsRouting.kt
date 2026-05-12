package io.rhizome.orchestrator.metrics

import io.ktor.http.ContentType
import io.ktor.server.application.Application
import io.ktor.server.application.call
import io.ktor.server.response.respondText
import io.ktor.server.routing.get
import io.ktor.server.routing.routing

/**
 * Mount `/metrics` on the same Ktor server that serves `/live` and
 * `/ready`. The Rust `rhizome-node` does the same - operators scrape
 * one port per service.
 *
 * Content-type is the OpenMetrics 1.0 text encoding (Prometheus's
 * native format and a strict superset of the older `text/plain;
 * version=0.0.4`). Grafana Agent and `prometheus_exporter` both ingest
 * it.
 */
fun Application.installMetricsRoute(metrics: OrchestratorMetrics) {
    routing {
        get("/metrics") {
            call.respondText(
                metrics.render(),
                contentType = ContentType.parse("application/openmetrics-text; version=1.0.0; charset=utf-8"),
            )
        }
    }
}
