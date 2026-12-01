package it.coining.chorux.surface

import it.coining.chorux.room.RoomRegistry
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Test
import org.springframework.beans.factory.annotation.Autowired
import org.springframework.boot.health.contributor.Status
import org.springframework.boot.test.context.SpringBootTest
import org.springframework.boot.test.web.server.LocalServerPort
import java.net.URI
import java.net.http.HttpClient
import java.net.http.HttpRequest
import java.net.http.HttpResponse

@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
class RoomWarmReadinessIndicatorTest {

    @LocalServerPort
    private var port: Int = 0

    @Autowired
    private lateinit var registry: RoomRegistry

    @Autowired
    private lateinit var indicator: RoomWarmReadinessIndicator

    @Test
    fun `readiness indicator reports UP once RoomRegistry warm finishes and Kubernetes probes answer 200`() {
        registry.awaitWarmed()
        val health = indicator.health()
        assertEquals(Status.UP, health.status)
        assertEquals("warmed", health.details["state"])

        val client = HttpClient.newHttpClient()
        for (path in listOf("/actuator/health/liveness", "/actuator/health/readiness")) {
            val res = client.send(
                HttpRequest.newBuilder(URI.create("http://127.0.0.1:$port$path")).GET().build(),
                HttpResponse.BodyHandlers.ofString(),
            )
            assertEquals(200, res.statusCode(), "Expected 200 on $path, got ${res.statusCode()}: ${res.body()}")
        }
    }
}
