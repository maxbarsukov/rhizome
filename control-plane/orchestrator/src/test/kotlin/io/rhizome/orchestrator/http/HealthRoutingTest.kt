package io.rhizome.orchestrator.http

import io.ktor.client.request.get
import io.ktor.client.statement.bodyAsText
import io.ktor.http.HttpStatusCode
import io.ktor.server.testing.testApplication
import kotlin.test.Test
import kotlin.test.assertEquals

class HealthRoutingTest {
    @Test
    fun `live always returns ok`() = testApplication {
        val readiness = Readiness()
        application { installHealthRoutes(readiness) }

        val response = client.get("/live")
        assertEquals(HttpStatusCode.OK, response.status)
        assertEquals("ok", response.bodyAsText())
    }

    @Test
    fun `ready is 503 until marked ready`() = testApplication {
        val readiness = Readiness()
        application { installHealthRoutes(readiness) }

        assertEquals(HttpStatusCode.ServiceUnavailable, client.get("/ready").status)
    }

    @Test
    fun `ready flips ok after markReady`() = testApplication {
        val readiness = Readiness()
        application { installHealthRoutes(readiness) }

        readiness.markReady()
        assertEquals(HttpStatusCode.OK, client.get("/ready").status)
    }

    @Test
    fun `ready can flip back after markUnready`() = testApplication {
        val readiness = Readiness(initial = true)
        application { installHealthRoutes(readiness) }

        readiness.markUnready()
        assertEquals(HttpStatusCode.ServiceUnavailable, client.get("/ready").status)
    }
}
