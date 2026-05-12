package io.rhizome.gateway.http

import io.ktor.client.request.get
import io.ktor.client.statement.bodyAsText
import io.ktor.http.HttpStatusCode
import io.ktor.server.testing.testApplication
import kotlin.test.Test
import kotlin.test.assertEquals

class HealthRoutingTest {
    @Test
    fun `live is always 200`() = testApplication {
        application { installHealthRoutes(Readiness()) }
        val resp = client.get("/live")
        assertEquals(HttpStatusCode.OK, resp.status)
        assertEquals("ok", resp.bodyAsText())
    }

    @Test
    fun `ready is 503 until markReady is called`() = testApplication {
        val readiness = Readiness()
        application { installHealthRoutes(readiness) }
        assertEquals(HttpStatusCode.ServiceUnavailable, client.get("/ready").status)
        readiness.markReady()
        assertEquals(HttpStatusCode.OK, client.get("/ready").status)
    }

    @Test
    fun `ready flips back to 503 after markUnready`() = testApplication {
        val readiness = Readiness(initial = true)
        application { installHealthRoutes(readiness) }
        assertEquals(HttpStatusCode.OK, client.get("/ready").status)
        readiness.markUnready()
        assertEquals(HttpStatusCode.ServiceUnavailable, client.get("/ready").status)
    }
}
