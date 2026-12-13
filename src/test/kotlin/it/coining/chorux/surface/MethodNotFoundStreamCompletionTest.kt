package it.coining.chorux.surface

import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.Test
import org.springframework.boot.test.context.SpringBootTest
import org.springframework.boot.test.web.server.LocalServerPort
import java.net.URI
import java.net.http.HttpClient
import java.net.http.HttpRequest
import java.net.http.HttpResponse
import java.time.Duration
import java.util.concurrent.TimeUnit

/**
 * Regression pin for the method-not-found POST-stream wedge (MCP Java SDK 2.0.0):
 * the streamable session's requestHandler==null branch sent the -32601 error
 * event but never closed the POST response stream, so any HTTP client that
 * awaits response completion held the connection open indefinitely (probed
 * live against a deployed daemon: curl POSTs for unknown methods and for
 * id-bearing notifications/initialized delivered the -32601 event and then
 * hung past 35s). SDK 2.0.1 adds the missing close. The contract here is the
 * COMPLETION, not the error text alone: each POST must terminate within a
 * bounded client timeout and carry its -32601 — no fixed sleeps, the bound
 * is the client's own request timeout.
 */
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
class MethodNotFoundStreamCompletionTest {

    @LocalServerPort
    private var port: Int = 0

    private val http: HttpClient = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(10)).build()

    private fun initialize(): String {
        // bounded on the whole response (BoundedHttp), like postWithId below:
        // initialize is an id-bearing POST too — answered as SSE
        val res = BoundedHttp.send(
            http,
            HttpRequest.newBuilder(URI.create("http://localhost:$port/mcp"))
                .header("Content-Type", "application/json")
                .header("Accept", McpTransportContract.ACCEPT_HEADER)
                .timeout(Duration.ofSeconds(20))
                .POST(
                    HttpRequest.BodyPublishers.ofString(
                        """{"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":"2025-06-18","capabilities":{},"clientInfo":{"name":"t","version":"1"}}}"""
                    )
                )
                .build(),
        )
        assertEquals(200, res.statusCode(), "initialize must mint a session")
        return res.headers().firstValue(McpTransportContract.SESSION_HEADER).orElseThrow {
            AssertionError("initialize must mint a ${McpTransportContract.SESSION_HEADER}")
        }
    }

    private fun postWithId(sessionId: String, id: Long, method: String): HttpResponse<String> {
        val req = HttpRequest.newBuilder(URI.create("http://localhost:$port/mcp"))
            .header("Content-Type", "application/json")
            .header("Accept", McpTransportContract.ACCEPT_HEADER)
            .header(McpTransportContract.SESSION_HEADER, sessionId)
            // sendAsync + a bounded get bounds the WHOLE response — headers
            // AND body. HttpRequest.timeout alone does not: it bounds only
            // until the headers arrive, which the 2.0.0 defect still
            // satisfies (the -32601 event is delivered promptly; the stream
            // then never terminates). On the defect the get() throws
            // TimeoutException at the bound — that IS the red.
            .POST(HttpRequest.BodyPublishers.ofString("""{"jsonrpc":"2.0","id":$id,"method":"$method","params":{}}"""))
            .build()
        return http.sendAsync(req, HttpResponse.BodyHandlers.ofString())
            .get(5, TimeUnit.SECONDS)
    }

    private fun release(sessionId: String) {
        BoundedHttp.send(
            http,
            HttpRequest.newBuilder(URI.create("http://localhost:$port/mcp"))
                .header("Accept", McpTransportContract.ACCEPT_HEADER)
                .header(McpTransportContract.SESSION_HEADER, sessionId)
                .timeout(Duration.ofSeconds(5))
                .DELETE()
                .build(),
        )
    }

    @Test
    fun `an unknown method with id completes its POST stream and delivers -32601`() {
        val sid = initialize()
        try {
            val res = postWithId(sid, 2, "foo/bar")
            assertEquals(200, res.statusCode(), "the POST must complete, not wedge the client open")
            val body = res.body()
            assertTrue("-32601" in body, "the -32601 method-not-found error must be delivered — got: $body")
            assertTrue("Method not found: foo/bar" in body, "the error must name the unknown method — got: $body")
        } finally {
            release(sid)
        }
    }

    @Test
    fun `an id-bearing initialized notification completes its POST stream too`() {
        val sid = initialize()
        try {
            // a notification method SENT WITH AN ID is routed as a request;
            // this exact malformed-client shape is the one observed wedging
            // deployed probes, so it must land on the same closing path
            val res = postWithId(sid, 3, "notifications/initialized")
            assertEquals(200, res.statusCode(), "the POST must complete, not wedge the client open")
            val body = res.body()
            assertTrue("-32601" in body, "the id-bearing notification is method-not-found, not a silent no-op — got: $body")
            assertTrue("Method not found: notifications/initialized" in body, "the error must name the method — got: $body")
        } finally {
            release(sid)
        }
    }
}
