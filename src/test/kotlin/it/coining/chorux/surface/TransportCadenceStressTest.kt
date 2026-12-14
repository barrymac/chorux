package it.coining.chorux.surface

import ch.qos.logback.classic.Level
import ch.qos.logback.classic.Logger
import ch.qos.logback.classic.spi.ILoggingEvent
import ch.qos.logback.core.AppenderBase
import org.junit.jupiter.api.AfterEach
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.BeforeEach
import org.junit.jupiter.api.Test
import org.slf4j.LoggerFactory
import org.springframework.boot.test.context.SpringBootTest
import org.springframework.boot.test.web.server.LocalServerPort
import org.springframework.http.HttpHeaders
import org.springframework.mock.web.MockFilterChain
import org.springframework.mock.web.MockHttpServletRequest
import org.springframework.mock.web.MockHttpServletResponse
import jakarta.servlet.http.HttpServletRequest
import java.net.URI
import java.net.http.HttpClient
import java.net.http.HttpRequest
import java.net.http.HttpResponse
import java.time.Duration
import java.time.Instant
import java.util.concurrent.CopyOnWriteArrayList
import java.util.concurrent.CountDownLatch
import java.util.concurrent.Executors
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicBoolean
import java.util.concurrent.atomic.AtomicLong
import java.util.concurrent.atomic.AtomicReference

/**
 * The cadence stress (card 19283bfc, the 629/632 CI receipts): a session-less
 * initialize MINTS on a fresh daemon but was refused HTTP 400 / JSON-RPC
 * -32600 "Invalid message format" once an ear's one-second poll cadence was
 * live on the same /mcp endpoint — the seat-identity e2e leg failed three
 * pipelines on exactly that signature, and the merged e2e-side workaround
 * (sessions mint BEFORE the cadence begins) only dodges the race. This pin
 * holds the DAEMON side: the transport must mint under fire.
 *
 * Shape (the CI's own failure shape, pre-workaround): the EAR seats FIRST —
 * one listener session performing the thin tier's whole first cycle (ear/src/
 * poll.rs: initialize, notifications/initialized, join, then `pulse` every
 * 1s) — while waves of 5 CONCURRENT session-less initializes mint against
 * the same endpoint from the ear's very first breath onward. Mid-cadence,
 * clients ABANDON in-flight pulse responses (cancelled exchanges — the
 * pod-congestion shape at the ear's own 20s timeout, the only machinery
 * asymmetry on the endpoint): every later initialize must still mint.
 * EVERY initialize — the ear's and every concurrent mint — must mint a
 * session, and ZERO HTTP 400s may occur anywhere on the endpoint: a
 * population verdict, not one lucky request. The transport's refusal branch
 * logs its cause at ERROR; those lines are captured and printed in any
 * failure message, so a red names the daemon-side exception, not just the 400.
 */
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
class TransportCadenceStressTest {

    @LocalServerPort
    private var port: Int = 0

    private val http: HttpClient = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(10)).build()

    /** Daemon-side ERROR receipts, captured so a red names the exception, not just the 400. */
    private val daemonErrors = CopyOnWriteArrayList<ILoggingEvent>()
    private val capture = object : AppenderBase<ILoggingEvent>() {
        override fun append(eventObject: ILoggingEvent) {
            if (eventObject.level.isGreaterOrEqual(Level.ERROR)) daemonErrors.add(eventObject)
        }
    }

    @BeforeEach
    fun captureDaemonErrors() {
        capture.name = "cadence-stress-capture"
        capture.start()
        (LoggerFactory.getLogger(Logger.ROOT_LOGGER_NAME) as Logger).addAppender(capture)
    }

    @AfterEach
    fun stopCapturing() {
        (LoggerFactory.getLogger(Logger.ROOT_LOGGER_NAME) as Logger).detachAppender(capture)
        capture.stop()
    }

    // --------------------------------------------------------------- wire ---

    private fun post(body: String, session: String? = null): HttpResponse<String> {
        var builder = HttpRequest.newBuilder(URI.create("http://localhost:$port/mcp"))
            .header("Content-Type", "application/json")
            .header("Accept", McpTransportContract.ACCEPT_HEADER)
            .timeout(Duration.ofSeconds(20))
            .POST(HttpRequest.BodyPublishers.ofString(body))
        if (session != null) builder = builder.header(McpTransportContract.SESSION_HEADER, session)
        // sendAsync + a bounded get bounds the WHOLE response — headers AND
        // body (the method-not-found precedent): HttpRequest.timeout alone
        // stops at the headers, and an SSE body that never terminates is
        // exactly the wedge class this suite already pins once.
        return http.sendAsync(builder.build(), HttpResponse.BodyHandlers.ofString())
            .get(20, TimeUnit.SECONDS)
    }

    private fun initializePost(client: String): HttpResponse<String> = post(
        """{"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":"2025-06-18","capabilities":{},"clientInfo":{"name":"$client","version":"1"}}}"""
    )

    private fun toolCall(sid: String, id: Long, name: String, args: String): HttpResponse<String> = post(
        """{"jsonrpc":"2.0","id":$id,"method":"tools/call","params":{"name":"$name","arguments":$args}}""",
        sid,
    )

    private fun release(sid: String) {
        runCatching {
            http.sendAsync(
                HttpRequest.newBuilder(URI.create("http://localhost:$port/mcp"))
                    .header("Accept", McpTransportContract.ACCEPT_HEADER)
                    .header(McpTransportContract.SESSION_HEADER, sid)
                    .DELETE().build(),
                HttpResponse.BodyHandlers.ofString(),
            ).get(10, TimeUnit.SECONDS)
        }
    }

    private fun errorDump(refusals: List<String>): String =
        "refusals:\n${refusals.joinToString("\n")}\ndaemon ERROR log:\n" +
            daemonErrors.joinToString("\n") { "[${it.threadName}] ${it.loggerName}: ${it.formattedMessage}" }

    @Test
    fun `every concurrent initialize mints a session while the ear seats, polls and is abandoned`() {
        val startedAt = Instant.now()
        val group = "cadence-stress-${System.nanoTime()}"
        val ids = AtomicLong(1)

        val statuses = CopyOnWriteArrayList<Int>()
        val refusals = CopyOnWriteArrayList<String>()
        val cadenceRefusals = CopyOnWriteArrayList<String>()
        val earSid = AtomicReference<String?>(null)
        val earSeated = CountDownLatch(1)
        val ticks = CountDownLatch(CADENCE_TICKS)
        val running = AtomicBoolean(true)

        // the ear seats FIRST (the pre-workaround CI order): its whole first
        // cycle — initialize, notifications/initialized, join — then `pulse`
        // every 1s. The mint waves below race it from its first breath.
        val cadence = Thread({
            try {
                val hello = initializePost("chorux-ear:stress")
                statuses.add(hello.statusCode())
                val sid = hello.headers().firstValue(McpTransportContract.SESSION_HEADER).orElse(null)
                if (hello.statusCode() != 200 || sid.isNullOrBlank()) {
                    cadenceRefusals.add("ear initialize HTTP ${hello.statusCode()} sid=$sid body=${hello.body().take(300)}")
                    return@Thread
                }
                earSid.set(sid)
                earSeated.countDown()
                statuses.add(post("""{"jsonrpc":"2.0","method":"notifications/initialized"}""", sid).statusCode())
                val joined = toolCall(sid, ids.incrementAndGet(), "join", """{"group":"$group","handle":"ear/stress"}""")
                statuses.add(joined.statusCode())
                if (joined.statusCode() != 200) {
                    cadenceRefusals.add("ear join HTTP ${joined.statusCode()}: ${joined.body().take(200)}")
                }
                while (running.get()) {
                    try {
                        val res = toolCall(sid, ids.incrementAndGet(), "pulse", """{"group":"$group"}""")
                        statuses.add(res.statusCode())
                        if (res.statusCode() != 200) {
                            cadenceRefusals.add("pulse HTTP ${res.statusCode()}: ${res.body().take(200)}")
                        }
                    } catch (e: Exception) {
                        cadenceRefusals.add("pulse failed: $e")
                    } finally {
                        ticks.countDown()
                    }
                    if (!running.get()) break
                    try {
                        Thread.sleep(1000)
                    } catch (_: InterruptedException) {
                        break
                    }
                }
            } catch (e: Exception) {
                cadenceRefusals.add("ear failed: $e")
            } finally {
                earSeated.countDown()
            }
        }, "cadence-ear")
        cadence.isDaemon = true
        cadence.start()

        val minted = CopyOnWriteArrayList<String>()
        val waves = AtomicLong(0)
        try {
            val pool = Executors.newFixedThreadPool(MINTS_PER_WAVE)
            try {
                // mint waves for the WHOLE cadence: 5 concurrent session-less
                // initializes, back to back, racing the ear's hello, its join
                // and every pulse it sends
                while (ticks.count > 0 && cadence.isAlive) {
                    val wave = waves.incrementAndGet()

                    // mid-cadence, clients abandon in-flight pulse responses:
                    // cancelled exchanges are the one abandonment shape the
                    // endpoint's async SSE machinery can be left holding
                    earSid.get()?.let { sid ->
                        repeat(ABANDONED_PULSES) {
                            http.sendAsync(
                                HttpRequest.newBuilder(URI.create("http://localhost:$port/mcp"))
                                    .header("Content-Type", "application/json")
                                    .header("Accept", McpTransportContract.ACCEPT_HEADER)
                                    .header(McpTransportContract.SESSION_HEADER, sid)
                                    .POST(
                                        HttpRequest.BodyPublishers.ofString(
                                            """{"jsonrpc":"2.0","id":${ids.incrementAndGet()},"method":"tools/call","params":{"name":"pulse","arguments":{"group":"$group"}}}"""
                                        )
                                    )
                                    .build(),
                                HttpResponse.BodyHandlers.ofString(),
                            ).cancel(true)
                        }
                    }

                    val ready = CountDownLatch(MINTS_PER_WAVE)
                    val go = CountDownLatch(1)
                    val done = CountDownLatch(MINTS_PER_WAVE)
                    repeat(MINTS_PER_WAVE) { i ->
                        pool.execute {
                            ready.countDown()
                            try {
                                check(go.await(10, TimeUnit.SECONDS)) { "mint wave $wave never fired" }
                                val res = initializePost("cadence-mint-$wave-$i")
                                statuses.add(res.statusCode())
                                val sid = res.headers().firstValue(McpTransportContract.SESSION_HEADER).orElse(null)
                                if (res.statusCode() == 200 && !sid.isNullOrBlank()) {
                                    minted.add(sid)
                                } else {
                                    refusals.add(
                                        "mint wave $wave #$i: HTTP ${res.statusCode()} sid=$sid body=${res.body().take(300)}"
                                    )
                                }
                            } catch (e: Exception) {
                                refusals.add("mint wave $wave #$i: $e")
                            } finally {
                                done.countDown()
                            }
                        }
                    }
                    check(ready.await(10, TimeUnit.SECONDS)) { "mint wave $wave never assembled" }
                    go.countDown()
                    check(done.await(30, TimeUnit.SECONDS)) { "mint wave $wave never completed" }
                }
            } finally {
                pool.shutdown()
                pool.awaitTermination(30, TimeUnit.SECONDS)
            }
        } finally {
            running.set(false)
            cadence.join(5_000)
            earSid.get()?.let(::release)
        }

        // the ear seated: its own initialize minted a session
        assertTrue(
            earSeated.await(5, TimeUnit.SECONDS) && !earSid.get().isNullOrBlank(),
            "the ear session's initialize must mint too — ${errorDump(cadenceRefusals)}"
        )
        // the population verdict: every single concurrent initialize minted
        assertTrue(waves.get() >= 1, "at least one ${MINTS_PER_WAVE}-way concurrent mint wave must have run")
        assertTrue(
            minted.size >= MINTS_PER_WAVE,
            "at least $MINTS_PER_WAVE concurrent initializes must have minted — ${errorDump(refusals)}"
        )
        assertTrue(
            refusals.isEmpty(),
            "every concurrent initialize must mint a session while the ear seats, polls and is abandoned (card 19283bfc) — ${errorDump(refusals)}"
        )
        assertTrue(
            cadenceRefusals.isEmpty(),
            "the ear's own cycle and pulses must never be refused — ${errorDump(cadenceRefusals)}"
        )
        assertEquals(
            0,
            statuses.count { it == 400 },
            "zero HTTP 400s may occur anywhere on /mcp during the stress — statuses=$statuses ${errorDump(refusals + cadenceRefusals)}"
        )
        // bounded runtime: the whole proof is over long before the bound
        assertTrue(
            Duration.between(startedAt, Instant.now()).toSeconds() < BOUND_SECONDS,
            "the stress must stay bounded under ${BOUND_SECONDS}s"
        )
    }

    @Test
    fun `the body shield holds the frame steady and names a torn frame - never the -32600 shape`() {
        val shield = TransportBodyShield()

        // a healthy frame reaches the transport as a re-servable buffer: read
        // after read sees the same bytes, so the parse can never depend on
        // servlet stream state (the degradation's failure class)
        val healthy = MockHttpServletRequest("POST", "/mcp")
        healthy.contentType = "application/json"
        healthy.setContent(FRAME.toByteArray())
        val passedDown = MockFilterChain()
        shield.doFilter(healthy, MockHttpServletResponse(), passedDown)
        val downstream = passedDown.request as HttpServletRequest
        val first = downstream.inputStream.readBytes()
        val second = downstream.inputStream.readBytes()
        assertTrue(
            first.contentEquals(FRAME.toByteArray()) && second.contentEquals(first),
            "the shield must carry the whole frame downstream and re-serve it byte-identically on every read"
        )
        assertEquals(FRAME.length, downstream.contentLength, "the declared frame length must survive the shield")

        // a torn frame — fewer bytes than declared — is the transport's own
        // failure: loud, retryable, connection closed, and NEVER the
        // "Invalid message format" shape a client would blame itself for
        val torn = object : MockHttpServletRequest("POST", "/mcp") {
            override fun getContentLength(): Int = 999
        }
        torn.contentType = "application/json"
        torn.setContent("{}".toByteArray())
        val swallowed = MockFilterChain()
        val refused = MockHttpServletResponse()
        shield.doFilter(torn, refused, swallowed)
        assertEquals(503, refused.status, "a torn frame is a retryable transport failure")
        assertEquals("close", refused.getHeader(HttpHeaders.CONNECTION), "a torn frame's connection must not be reused")
        assertTrue(refused.contentAsString.contains("torn frame"), "the refusal must name the tear: ${refused.contentAsString}")
        assertTrue(
            !refused.contentAsString.contains("Invalid message format"),
            "never the -32600 shape — the client's protocol was not the fault: ${refused.contentAsString}"
        )
        assertTrue(swallowed.request == null, "a torn frame must never reach the room")

        // a frame past the ceiling is refused whole, never truncated
        val huge = MockHttpServletRequest("POST", "/mcp")
        huge.contentType = "application/json"
        huge.setContent(ByteArray(FRAME_LIMIT + 1))
        val swallowedHuge = MockFilterChain()
        val refusedHuge = MockHttpServletResponse()
        shield.doFilter(huge, refusedHuge, swallowedHuge)
        assertEquals(413, refusedHuge.status, "an oversize frame is refused, never truncated")
        assertTrue(swallowedHuge.request == null, "an oversize frame must never reach the room")

        // the shield guards only the streamable endpoint's POSTs: everything
        // else passes through untouched (the same instance reaches the chain)
        val get = MockHttpServletRequest("GET", "/mcp")
        val getChain = MockFilterChain()
        shield.doFilter(get, MockHttpServletResponse(), getChain)
        assertTrue(getChain.request === get, "GET on the endpoint passes through untouched")
        val elsewhere = MockHttpServletRequest("POST", "/rooms/any/events.stream")
        elsewhere.contentType = "application/json"
        elsewhere.setContent("{}".toByteArray())
        val elsewhereChain = MockFilterChain()
        shield.doFilter(elsewhere, MockHttpServletResponse(), elsewhereChain)
        assertTrue(elsewhereChain.request === elsewhere, "POSTs on other endpoints pass through untouched")
    }

    private companion object {
        /** One pulse per second, the ear's own poll breath (the thin tier, docs/14). */
        const val CADENCE_TICKS = 10

        /** The concurrent-mint population per wave (the deliverable floor is 5). */
        const val MINTS_PER_WAVE = 5

        /** Cancelled in-flight pulses injected per wave (the abandonment shape). */
        const val ABANDONED_PULSES = 3

        /** The deliverable's runtime bound for the whole proof. */
        const val BOUND_SECONDS = 120L

        /** A well-formed initialize frame, the exact shape every mint sends. */
        const val FRAME =
            """{"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":"2025-06-18","capabilities":{},"clientInfo":{"name":"shield","version":"1"}}}"""

        /** The shield's frame ceiling (mirrors the shield's own constant). */
        const val FRAME_LIMIT = 1024 * 1024
    }
}
