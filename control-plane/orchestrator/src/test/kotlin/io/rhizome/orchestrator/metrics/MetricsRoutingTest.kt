package io.rhizome.orchestrator.metrics

import io.ktor.client.request.get
import io.ktor.client.statement.bodyAsText
import io.ktor.http.HttpHeaders
import io.ktor.http.HttpStatusCode
import io.ktor.server.testing.testApplication
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertNotNull
import kotlin.test.assertTrue

class MetricsRoutingTest {
    @Test
    fun `metrics endpoint serves prometheus exposition`() = testApplication {
        val metrics = OrchestratorMetrics.create()
        metrics.observeTick(3)
        metrics.observeCyclesDetected(1)
        metrics.observeAbortsFanout(2)
        application { installMetricsRoute(metrics) }

        val response = client.get("/metrics")
        assertEquals(HttpStatusCode.OK, response.status)
        val ct = assertNotNull(response.headers[HttpHeaders.ContentType])
        assertTrue(ct.startsWith("application/openmetrics-text"), "unexpected content-type: $ct")
        val body = response.bodyAsText()
        assertTrue(body.contains("rhizome_deadlock_slow_tick_seconds_count"), body)
        assertTrue(body.contains("rhizome_deadlock_slow_cycles_detected_total 1.0"), body)
        assertTrue(body.contains("rhizome_deadlock_slow_aborts_fanout_total 2.0"), body)
    }

    @Test
    fun `metrics endpoint with disabled surface returns empty body`() = testApplication {
        application { installMetricsRoute(OrchestratorMetrics.disabled()) }

        val response = client.get("/metrics")
        assertEquals(HttpStatusCode.OK, response.status)
        assertEquals("", response.bodyAsText())
    }
}
