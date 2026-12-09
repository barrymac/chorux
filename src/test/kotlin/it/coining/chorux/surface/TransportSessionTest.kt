package it.coining.chorux.surface

import it.coining.chorux.message.ChatEvent
import it.coining.chorux.room.HolderLiveness
import it.coining.chorux.room.RoomRegistry
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.Test
import org.springframework.beans.factory.annotation.Value
import org.springframework.boot.test.context.SpringBootTest
import org.springframework.boot.test.web.server.LocalServerPort
import java.net.URI
import java.net.http.HttpClient
import java.net.http.HttpRequest
import java.net.http.HttpResponse
import java.time.Duration

/**
 * The wire contract, pinned end to end (docs/16): a stock streamable-HTTP
 * client — initialize, notifications/initialized, then tools/call after
 * tools/call on ONE Mcp-Session-Id — completes every call, and the refusal
 * shapes a client can actually hit (Accept) are pinned to the 400 they
 * produce so the documentation never drifts from the transport's behaviour.
 */
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
class TransportSessionTest {

    @org.springframework.beans.factory.annotation.Autowired
    private lateinit var registry: RoomRegistry

    @org.springframework.beans.factory.annotation.Autowired
    private lateinit var liveness: HolderLiveness

    @Value("\${chorux.holder-liveness}")
    private lateinit var livenessWindow: Duration

    @LocalServerPort
    private var port: Int = 0

    private val http: HttpClient = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(10)).build()

    private fun post(body: String, headers: Map<String, String>): HttpResponse<String> {
        var b = HttpRequest.newBuilder(URI.create("http://localhost:$port/mcp"))
            .header("Content-Type", "application/json")
            .timeout(Duration.ofSeconds(20))
            .POST(HttpRequest.BodyPublishers.ofString(body))
        headers.forEach { (k, v) -> b = b.header(k, v) }
        // bounded on the whole response (BoundedHttp): every call here is an
        // SSE-answered POST whose termination is the contract under test
        return BoundedHttp.send(http, b.build())
    }

    private fun rpc(id: Int, method: String, params: String): String =
        """{"jsonrpc":"2.0","id":$id,"method":"$method","params":$params}"""

    private fun initialize(): String {
        val res = post(
            rpc(1, "initialize", """{"protocolVersion":"2025-06-18","capabilities":{},"clientInfo":{"name":"test","version":"1"}}"""),
            mapOf("Accept" to McpTransportContract.ACCEPT_HEADER),
        )
        assertEquals(200, res.statusCode(), "initialize must succeed with the documented Accept header")
        val sid = res.headers().firstValue(McpTransportContract.SESSION_HEADER).orElse(null)
        assertTrue(sid != null && sid.isNotBlank(), "initialize must mint an Mcp-Session-Id")
        val ack = post(
            """{"jsonrpc":"2.0","method":"notifications/initialized"}""",
            mapOf("Accept" to McpTransportContract.ACCEPT_HEADER, McpTransportContract.SESSION_HEADER to sid!!),
        )
        assertTrue(ack.statusCode() in 200..204, "notifications/initialized answered ${ack.statusCode()}")
        return sid
    }

    private fun toolCall(sid: String, id: Int, name: String, args: String): HttpResponse<String> =
        post(
            rpc(id, "tools/call", """{"name":"$name","arguments":$args}"""),
            mapOf("Accept" to McpTransportContract.ACCEPT_HEADER, McpTransportContract.SESSION_HEADER to sid),
        )

    private fun holds(sid: String, group: String, handle: String): Boolean =
        registry.room(group)?.pulse()?.occupants?.any { it.handle == handle } == true

    @Test
    fun `one session sustains sequential tools calls and keeps its seat`() {
        val sid = initialize()
        val group = "wire-seq"

        repeat(4) { i ->
            val call = toolCall(sid, 10 + i, "pulse", """{"group":"$group"}""")
            assertEquals(
                200, call.statusCode(),
                "sequential tools/call #${i + 1} on ONE session must not be refused (docs/16); body=${call.body()}",
            )
        }

        // join, then speak five times on the SAME session: the seat must
        // survive every call (a session that dropped state after the first
        // call would fail say-as-held with 200/isError or a transport refusal)
        assertEquals(200, toolCall(sid, 20, "join", """{"group":"$group","handle":"wire"}""").statusCode())
        repeat(5) { i ->
            val said = toolCall(sid, 30 + i, "say", """{"group":"$group","handle":"wire","text":"hello $i"}""")
            assertEquals(200, said.statusCode(), "say #${i + 1} on one session refused: ${said.body()}")
            assertTrue(!said.body().contains("\"isError\":true"), "say #${i + 1} refused as not-held: ${said.body()}")
        }
        assertTrue(holds(sid, group, "wire"), "the session's seat must still be held after many calls")
        val recent = registry.room(group)!!.pulse().recent
        assertEquals(5, recent.count { it is ChatEvent.Said }, "all five says must be in the room's history")
    }

    @Test
    fun `every documented Accept shape is what the transport accepts - the 400 the docs warn about`() {
        val init = rpc(1, "initialize", """{"protocolVersion":"2025-06-18","capabilities":{},"clientInfo":{"name":"test","version":"1"}}""")

        val documented = post(init, mapOf("Accept" to McpTransportContract.ACCEPT_HEADER))
        assertEquals(200, documented.statusCode(), "the documented Accept value must be accepted")

        val refused = listOf(
            "application/json" to "json only",
            "text/event-stream" to "sse only",
            "*/*" to "wildcard",
        )
        refused.forEach { (accept, why) ->
            val res = post(init, mapOf("Accept" to accept))
            assertEquals(400, res.statusCode(), "Accept: $accept ($why) must be refused — docs/16 states this")
            assertTrue(
                res.body().contains("Invalid Accept headers"),
                "the 400 body must name the rule for $accept: ${res.body()}",
            )
        }
    }

    @Test
    fun `the contract carries the transport rule to clients - both mounts`() {
        val json = WellKnownContractController().contract().body!!
        assertTrue(json.contains("\"transportAccept\":\"${McpTransportContract.ACCEPT_HEADER}\""), "well-known JSON must carry the header value")
        assertTrue(json.contains("Invalid Accept headers"), "well-known JSON must carry the 400's cause")

        val instructions = ConnectContract.instructionsText()
        assertTrue(instructions.contains(McpTransportContract.ACCEPT_HEADER), "initialize instructions must carry the Accept value")
        assertTrue(instructions.contains(McpTransportContract.SESSION_HEADER), "initialize instructions must name the session header")
    }

    @Test
    fun `DELETE ends the connection and releases every seat it claimed`() {
        val sid = initialize()
        val group = "wire-delete"
        assertEquals(200, toolCall(sid, 40, "join", """{"group":"$group","handle":"leaver"}""").statusCode())
        assertTrue(holds(sid, group, "leaver"))
        assertTrue(liveness.lastLife(sid) != null, "the connection has a liveness clock")

        val del = BoundedHttp.send(
            http,
            HttpRequest.newBuilder(URI.create("http://localhost:$port/mcp"))
                .header(McpTransportContract.SESSION_HEADER, sid)
                .DELETE().timeout(Duration.ofSeconds(20)).build(),
        )
        assertTrue(del.statusCode() in 200..299, "DELETE answered ${del.statusCode()}")
        assertTrue(!holds(sid, group, "leaver"), "DELETE must release the connection's seats (docs/02 Left)")
        assertTrue(liveness.lastLife(sid) == null, "DELETE must forget the connection's clock (docs/14)")
        assertTrue(livenessWindow.isPositive, "the liveness window is a stated property, never a silent default")
    }
}
