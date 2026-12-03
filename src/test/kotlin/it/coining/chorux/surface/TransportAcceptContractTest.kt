package it.coining.chorux.surface

import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertFalse
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.Test
import org.springframework.boot.test.context.SpringBootTest
import org.springframework.boot.test.web.server.LocalServerPort
import java.net.URI
import java.net.http.HttpClient
import java.net.http.HttpRequest
import java.net.http.HttpResponse
import java.time.Duration

/**
 * The refusal a client actually reads (docs/16 "the Accept contract"): the
 * transport's 400 is the one error a fresh integration hits first, so its
 * body must name the EXACT header value to send — and must not be a
 * serialized stack trace, which is unreadable at a terminal and leaks the
 * daemon's internals to any caller.
 */
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
class TransportAcceptContractTest {

    @LocalServerPort
    private var port: Int = 0

    private val http: HttpClient = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(10)).build()

    private fun initialize(accept: String?): HttpResponse<String> {
        var b = HttpRequest.newBuilder(URI.create("http://localhost:$port/mcp"))
            .header("Content-Type", "application/json")
            .timeout(Duration.ofSeconds(20))
            .POST(
                HttpRequest.BodyPublishers.ofString(
                    """{"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":"2025-06-18","capabilities":{},"clientInfo":{"name":"t","version":"1"}}}"""
                )
            )
        if (accept != null) b = b.header("Accept", accept)
        // bounded on the whole response (BoundedHttp): the accepted initialize
        // is answered as SSE — its termination is part of what is pinned
        return BoundedHttp.send(http, b.build())
    }

    @Test
    fun `a refused Accept gets a 400 whose body names the exact header to send`() {
        listOf("application/json", "text/event-stream", "*/*").forEach { accept ->
            val res = initialize(accept)
            assertEquals(400, res.statusCode(), "Accept: $accept must be refused")
            val body = res.body()
            assertTrue(
                body.contains(McpTransportContract.ACCEPT_HEADER),
                "the 400 must state the exact value to send (${McpTransportContract.ACCEPT_HEADER}) for Accept: $accept — got: $body",
            )
            assertTrue(body.contains("Accept"), "the 400 must name the header at fault — got: $body")
            assertFalse(body.contains("stackTrace"), "a refusal must never be a serialized stack trace — got: $body")
        }
    }

    @Test
    fun `the documented Accept is never refused - and the session is minted on it`() {
        val ok = initialize(McpTransportContract.ACCEPT_HEADER)
        assertEquals(200, ok.statusCode(), "the documented header must be accepted")
        assertTrue(ok.headers().firstValue(McpTransportContract.SESSION_HEADER).isPresent, "a session is minted")
    }

    @Test
    fun `non-MCP routes are not gated by the transport's Accept rule`() {
        val wellKnown = http.send(
            HttpRequest.newBuilder(URI.create("http://localhost:$port/.well-known/chorux-contract.json"))
                .header("Accept", "application/json")
                .timeout(Duration.ofSeconds(20)).build(),
            HttpResponse.BodyHandlers.ofString(),
        )
        assertEquals(200, wellKnown.statusCode(), "the contract endpoint serves plain JSON and must not be gated")
        assertTrue(wellKnown.body().contains("\"transportAccept\""), "the contract must still carry the rule")
    }
}
