package it.coining.chorux.surface

import it.coining.chorux.room.RoomRegistry
import it.coining.chorux.transport.xmpp.XmppEventTransport
import it.coining.chorux.transport.xmpp.XmppTransportProperties
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertFalse
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.Test
import org.springframework.beans.factory.ObjectProvider
import org.springframework.beans.factory.annotation.Autowired
import org.springframework.boot.health.contributor.Status
import org.springframework.boot.test.context.SpringBootTest
import org.springframework.boot.test.context.TestConfiguration
import org.springframework.boot.test.web.server.LocalServerPort
import org.springframework.context.annotation.Bean
import org.springframework.context.annotation.Import
import java.net.URI
import java.net.http.HttpClient
import java.net.http.HttpRequest
import java.net.http.HttpResponse

class XmppHealthIndicatorUnitTest {

    private fun props(instanceId: String = "") = XmppTransportProperties(
        enabled = true,
        host = "xmpp.example.test",
        port = 5222,
        serviceName = "swarm.test",
        username = "chorux",
        password = "secret",
        resource = "chorux-dev",
        mucDomain = "conference.swarm.test",
        nick = "chorux-dev",
        instanceId = instanceId,
    )

    private fun providerOf(transport: XmppEventTransport?): ObjectProvider<XmppEventTransport> =
        object : ObjectProvider<XmppEventTransport> {
            override fun getObject(): XmppEventTransport = transport ?: throw IllegalStateException("absent")
            override fun getObject(vararg args: Any?): XmppEventTransport = getObject()
            override fun getIfAvailable(): XmppEventTransport? = transport
            override fun getIfUnique(): XmppEventTransport? = transport
        }

    @Test
    fun `disabled transport reports UP disabled with zero MongooseIM dependency`() {
        val health = XmppHealthIndicator(providerOf(null)).health()
        assertEquals(Status.UP, health.status)
        assertEquals("disabled", health.details["state"])
    }

    @Test
    fun `enabled transport transitions cleanly between DOWN and UP without leaking secrets`() {
        var live = false
        var err: String? = "Connection refused"
        val stub = object : XmppEventTransport(props("pod-abc12"), RoomRegistry(50)) {
            override fun start() {}
            override fun stop() {}
            override fun isConnected(): Boolean = live
            override fun lastError(): String? = err
        }
        val indicator = XmppHealthIndicator(providerOf(stub))

        val down = indicator.health()
        assertEquals(Status.DOWN, down.status)
        assertEquals("disconnected", down.details["state"])
        assertEquals("xmpp.example.test:5222", down.details["host"])
        assertEquals("chorux-dev-pod-abc12", down.details["resource"])
        assertEquals("Connection refused", down.details["lastError"])
        assertFalse(down.details.toString().contains("secret"))

        live = true
        err = null
        val up = indicator.health()
        assertEquals(Status.UP, up.status)
        assertEquals("connected", up.details["state"])
        assertEquals("chorux-dev-pod-abc12", up.details["resource"])
        assertFalse(up.details.containsKey("lastError"))
    }

    @Test
    fun `HA instanceId isolates XMPP resource and MUC nick while blocking peer echo loops`() {
        val single = XmppEventTransport(props(""), RoomRegistry(50))
        assertEquals("chorux-dev", single.effectiveResource())
        assertEquals("chorux-dev", single.effectiveNick())

        val podA = XmppEventTransport(props("epistemic-engine-chorux-89cb4cfc5-d25ff"), RoomRegistry(50))
        val podB = XmppEventTransport(props("epistemic-engine-chorux-89cb4cfc5-q9hrg"), RoomRegistry(50))
        assertTrue(podA.effectiveResource() != podB.effectiveResource())
        assertTrue(podA.effectiveNick() != podB.effectiveNick())
        assertTrue(podA.isPeerMirrorNick(podB.effectiveNick()))
        assertTrue(podA.isPeerMirrorNick("chorux-dev"))
        assertFalse(podA.isPeerMirrorNick("barrymac"))
    }
}

@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
@Import(XmppReadinessProbeIntegrationTest.StubXmppConfig::class)
class XmppReadinessProbeIntegrationTest {

    @TestConfiguration
    class StubXmppConfig {
        @Bean
        fun stubXmppTransport(registry: RoomRegistry): ControllableXmppTransport =
            ControllableXmppTransport(registry)
    }

    class ControllableXmppTransport(registry: RoomRegistry) : XmppEventTransport(
        XmppTransportProperties(
            enabled = true,
            host = "mongoose.test",
            port = 5222,
            serviceName = "swarm.test",
            username = "chorux",
            password = "secret",
            resource = "chorux-live",
            mucDomain = "conference.swarm.test",
            nick = "chorux-live",
            instanceId = "pod-1",
        ),
        registry,
    ) {
        @Volatile var connectedNow = false
        @Volatile var errorNow: String? = "mongoose unreachable"
        override fun start() {}
        override fun stop() {}
        override fun isConnected(): Boolean = connectedNow
        override fun lastError(): String? = errorNow
    }

    @LocalServerPort
    private var port: Int = 0

    @Autowired
    private lateinit var registry: RoomRegistry

    @Autowired
    private lateinit var xmpp: ControllableXmppTransport

    @Test
    fun `readiness and xmpp health gate on MongooseIM connectivity while liveness stays 200`() {
        registry.awaitWarmed()
        val client = HttpClient.newHttpClient()
        fun get(path: String): HttpResponse<String> = client.send(
            HttpRequest.newBuilder(URI.create("http://127.0.0.1:$port$path")).GET().build(),
            HttpResponse.BodyHandlers.ofString(),
        )

        xmpp.connectedNow = false
        xmpp.errorNow = "mongoose unreachable"
        assertEquals(200, get("/actuator/health/liveness").statusCode())
        assertEquals(503, get("/actuator/health/readiness").statusCode())
        val xmppDown = get("/actuator/health/xmpp")
        assertEquals(503, xmppDown.statusCode())
        assertTrue(xmppDown.body().contains("\"state\":\"disconnected\""))

        xmpp.connectedNow = true
        xmpp.errorNow = null
        assertEquals(200, get("/actuator/health/liveness").statusCode())
        assertEquals(200, get("/actuator/health/readiness").statusCode())
        val xmppUp = get("/actuator/health/xmpp")
        assertEquals(200, xmppUp.statusCode())
        assertTrue(xmppUp.body().contains("\"state\":\"connected\""))
    }
}
