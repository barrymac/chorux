package it.coining.chorux.surface

import ch.qos.logback.classic.Logger as LogbackLogger
import ch.qos.logback.classic.spi.ILoggingEvent
import ch.qos.logback.core.AppenderBase
import io.modelcontextprotocol.server.McpAsyncServerExchange
import io.modelcontextprotocol.server.McpSyncServerExchange
import it.coining.chorux.room.HolderLiveness
import it.coining.chorux.room.RoomRegistry
import org.slf4j.LoggerFactory
import org.springframework.ai.chat.model.ToolContext
import org.junit.jupiter.api.Test
import org.springframework.test.web.servlet.MockMvc
import org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get
import org.springframework.test.web.servlet.result.MockMvcResultMatchers.request
import org.springframework.test.web.servlet.result.MockMvcResultMatchers.status
import org.springframework.test.web.servlet.setup.MockMvcBuilders
import java.time.Duration
import kotlin.test.assertEquals
import kotlin.test.assertFalse
import kotlin.test.assertNotNull
import kotlin.test.assertTrue

class RoomEventStreamTest {

    /** L19 fixture: the live MCP exchange Spring AI puts into every tool call's ToolContext. */
    private fun ctx(session: String): ToolContext =
        ToolContext(mapOf("exchange" to McpSyncServerExchange(McpAsyncServerExchange(session, null, null, null, null))))

    private fun rig(replayLimit: Int = 500, backlog: Int = 256): Triple<MockMvc, RoomEventStream, ChatRoomTools> {
        val registry = RoomRegistry(100)
        val stream = RoomEventStream(registry, replayLimit, backlog)
        val tools = ChatRoomTools(registry, HolderLiveness(registry, Duration.ofDays(7), Duration.ofHours(1)), listOf(stream))
        return Triple(MockMvcBuilders.standaloneSetup(stream).build(), stream, tools)
    }

    @Test
    fun `listening to a group that does not exist is a loud 404 — groups form on join, not on eavesdrop`() {
        val (mvc, _, _) = rig()
        mvc.perform(get("/rooms/no-such-room/events.stream"))
            .andExpect(status().isNotFound)
    }

    @Test
    fun `the stream forwards surface events verbatim — the listening half of the duplex`() {
        val (mvc, stream, tools) = rig()
        tools.join("open-space", "speaker", null, toolContext = ctx("ses-speaker"))
        val result = mvc.perform(get("/rooms/open-space/events.stream"))
            .andExpect(request().asyncStarted())
            .andReturn()

        tools.say("open-space", "speaker", "hello listeners", null, null, ctx("ses-speaker"))
        stream.awaitDrain()

        val body = result.response.contentAsString
        assertTrue(body.contains("hello listeners"), "stream must carry the said text, got: $body")
        assertTrue(body.contains("event:Said"), "SSE frame must name the event type, got: $body")
        assertTrue(body.contains("\"handle\":\"speaker\""), "provenance must travel, got: $body")
    }

    @Test
    fun `a listener who leaves is removed from the fan-out — no cross-talk to the departed`() {
        val (_, stream, tools) = rig()
        tools.join("open-space", "speaker", null, toolContext = ctx("ses-speaker"))

        val emitter = stream.stream("open-space", null)
        tools.say("open-space", "speaker", "before you left", null, null, ctx("ses-speaker"))
        emitter.complete()
        tools.say("open-space", "speaker", "after you left", null, null, ctx("ses-speaker"))
        stream.awaitDrain()
        val count = stream.subscriberCount("open-space")

        assertTrue(count == 0,
            "a completed emitter must be retired from the fan-out — count=$count")
    }

    @Test
    fun `every listener receives the identical wire frame - verbatim fan-out, no listener sees another's echo`() {
        val (mvc, stream, tools) = rig()
        tools.join("open-space", "speaker", null, toolContext = ctx("ses-speaker"))

        val bodies = (1..3).map {
            mvc.perform(get("/rooms/open-space/events.stream"))
                .andExpect(request().asyncStarted()).andReturn()
        }

        tools.say("open-space", "speaker", "one line, one frame", null, null, ctx("ses-speaker"))
        stream.awaitDrain()

        val texts = bodies.map { it.response.contentAsString }
        assertTrue(texts.all { it.contains("one line, one frame") },
            "every listener must hear the said frame, got: $texts")
        // THE verbatim law (L2): one event, one identical frame per listener —
        // a builder shared across sends would leak blank-line frames into
        // listeners 2..N (Spring's SseEventBuilder.build() is stateful)
        assertEquals(texts[0], texts[1], "listener 2 must see listener 1's exact bytes")
        assertEquals(texts[0], texts[2], "listener 3 must see listener 1's exact bytes")
        assertEquals(1, texts[0].split("id:").size - 1,
            "one event must be exactly one frame on the wire, got: ${texts[0]}")
    }

    @Test
    fun `a reconnecting listener presenting Last-Event-ID receives only what it missed, in order`() {
        val (mvc, stream, tools) = rig()
        tools.join("open-space", "speaker", null, toolContext = ctx("ses-speaker"))
        mvc.perform(get("/rooms/open-space/events.stream"))
            .andExpect(request().asyncStarted())

        tools.say("open-space", "speaker", "heard-already", null, null, ctx("ses-speaker"))
        tools.say("open-space", "speaker", "missed-first", null, null, ctx("ses-speaker"))
        tools.say("open-space", "speaker", "missed-second", null, null, ctx("ses-speaker"))

        val resumed = mvc.perform(
            get("/rooms/open-space/events.stream").header("Last-Event-ID", "1")
        ).andExpect(request().asyncStarted()).andReturn()
        stream.awaitDrain()

        val body = resumed.response.contentAsString
        assertTrue(body.contains("missed-first"), "resume must replay missed frames, got: $body")
        assertFalse(body.contains("heard-already"), "resume must not replay acknowledged frames, got: $body")
        assertFalse(body.contains(":gap"), "in-ring resume is complete — no gap, got: $body")
        assertTrue(body.indexOf("missed-first") < body.indexOf("missed-second"),
            "replay must arrive in ring order, got: $body")
    }

    @Test
    fun `a listener whose past scrolled out of the ring gets an honest gap naming the lost range, not fake completeness`() {
        val (mvc, stream, tools) = rig(replayLimit = 2)
        tools.join("open-space", "speaker", null, toolContext = ctx("ses-speaker"))
        mvc.perform(get("/rooms/open-space/events.stream"))
            .andExpect(request().asyncStarted())

        tools.say("open-space", "speaker", "the-one-you-have", null, null, ctx("ses-speaker"))   // id 1 — the cursor itself
        tools.say("open-space", "speaker", "the-lost-line", null, null, ctx("ses-speaker"))      // id 2 — scrolled away
        tools.say("open-space", "speaker", "kept-one", null, null, ctx("ses-speaker"))           // id 3 — ring floor
        tools.say("open-space", "speaker", "kept-two", null, null, ctx("ses-speaker"))           // id 4

        val resumed = mvc.perform(
            get("/rooms/open-space/events.stream").header("Last-Event-ID", "1")
        ).andExpect(request().asyncStarted()).andReturn()
        stream.awaitDrain()

        val body = resumed.response.contentAsString
        assertTrue(body.contains(":gap 2..2"), "the gap must name the lost id range, got: $body")
        assertTrue(body.contains("kept-one") && body.contains("kept-two"), "whatever the ring still holds must replay, got: $body")
        assertFalse(body.contains("the-lost-line"), "what the ring lost must not be faked, got: $body")
        assertFalse(body.contains("the-one-you-have"), "the acknowledged frame must not replay, got: $body")
    }

    @Test
    fun `a contiguous tail is an exact resume, never rung as a gap`() {
        val (mvc, stream, tools) = rig(replayLimit = 2)
        tools.join("open-space", "speaker", null, toolContext = ctx("ses-speaker"))
        mvc.perform(get("/rooms/open-space/events.stream"))
            .andExpect(request().asyncStarted())

        tools.say("open-space", "speaker", "scrolled-one", null, null, ctx("ses-speaker"))
        tools.say("open-space", "speaker", "tail-one", null, null, ctx("ses-speaker"))
        tools.say("open-space", "speaker", "tail-two", null, null, ctx("ses-speaker"))

        // the cursor owns exactly the scrolled frame: the ring floor is the
        // very next id — nothing is lost, no gap may ring
        val resumed = mvc.perform(
            get("/rooms/open-space/events.stream").header("Last-Event-ID", "1")
        ).andExpect(request().asyncStarted()).andReturn()
        stream.awaitDrain()

        val body = resumed.response.contentAsString
        assertFalse(body.contains(":gap"), "a contiguous tail is not a gap, got: $body")
        assertTrue(body.contains("tail-one") && body.contains("tail-two"), "the full tail replays, got: $body")
    }

    @Test
    fun `a reconnect after the group idled away gets an open gap - the past is not silently reborn`() {
        val (mvc, stream, tools) = rig()
        tools.join("open-space", "speaker", null, toolContext = ctx("ses-speaker"))
        val first = stream.stream("open-space", null) // raw listener holds the group entry
        tools.say("open-space", "speaker", "said-then-idle", null, null, ctx("ses-speaker"))
        stream.awaitDrain()
        first.complete()
        // the completed emitter's next send dies on its own thread — that
        // death retires the last listener and the entry (ring and all) dies
        tools.say("open-space", "speaker", "the-line-that-ends-the-tap", null, null, ctx("ses-speaker"))
        stream.awaitDrain()

        val resumed = mvc.perform(
            get("/rooms/open-space/events.stream").header("Last-Event-ID", "1")
        ).andExpect(request().asyncStarted()).andReturn()
        stream.awaitDrain()

        val body = resumed.response.contentAsString
        assertTrue(body.contains(":gap 2..open"), "an unbounded loss must be named open, got: $body")
        assertFalse(body.contains("said-then-idle"), "nothing is reborn from a dead ring, got: $body")
    }

    @Test
    fun `a cursor beyond the ring's top is admitted, never silently treated as current`() {
        val (mvc, stream, tools) = rig()
        tools.join("open-space", "speaker", null, toolContext = ctx("ses-speaker"))
        mvc.perform(get("/rooms/open-space/events.stream"))
            .andExpect(request().asyncStarted())
        tools.say("open-space", "speaker", "post-reset", null, null, ctx("ses-speaker")) // id 1 of a restarted space

        // a cursor predating a restarted sequence space: far ABOVE anything
        // this ring will ever hold — the old code answered with silence
        val resumed = mvc.perform(
            get("/rooms/open-space/events.stream").header("Last-Event-ID", "4127")
        ).andExpect(request().asyncStarted()).andReturn()
        stream.awaitDrain()

        val body = resumed.response.contentAsString
        assertTrue(body.contains(":gap 4128..open"), "a cursor past history must be admitted open, got: $body")
        assertFalse(body.contains("post-reset"), "ids the cursor already covers must not replay, got: $body")
    }

    @Test
    fun `a retirement's WARN carries the dropped count - the loss is measurable, never silent`() {
        val (_, stream, tools) = rig()
        tools.join("open-space", "speaker", null, toolContext = ctx("ses-speaker"))
        val logger = LoggerFactory.getLogger(RoomEventStream::class.java) as LogbackLogger
        val captured = mutableListOf<ILoggingEvent>()
        val appender = object : AppenderBase<ILoggingEvent>() {
            override fun append(e: ILoggingEvent) { captured.add(e) }
        }
        logger.addAppender(appender)
        appender.start()
        try {
            // completed before any frame: every send throws on the listener's
            // own thread — the send-death path, deterministically
            stream.stream("open-space", null).complete()
            tools.say("open-space", "speaker", "the line that dies mid-send", null, null, ctx("ses-speaker"))
            stream.awaitDrain()

            val line = captured.map { it.formattedMessage }.firstOrNull { it.contains("sse listener retired") }
            assertNotNull(line, "the retirement must be logged loud")
            assertTrue(Regex("dropped=\\d+").containsMatchIn(line),
                "the WARN must carry the dropped count as a named field, got: $line")
            // exactly one frame was ever offered to the dead listener and its
            // own thread took it before dying: the backlog behind it is empty
            assertTrue(line.contains("dropped=0"), "the count must be the backlog's truth, got: $line")
            assertTrue(stream.subscriberCount("open-space") == 0, "the dead listener is gone")
        } finally {
            logger.detachAppender(appender)
        }
    }

    @Test
    fun `heartbeats keep the wire warm so no proxy mistakes silence for a dead stream`() {
        val (mvc, stream, tools) = rig()
        tools.join("open-space", "speaker", null, toolContext = ctx("ses-speaker"))
        val result = mvc.perform(get("/rooms/open-space/events.stream"))
            .andExpect(request().asyncStarted())
            .andReturn()

        stream.heartbeat()
        stream.awaitDrain()

        val body = result.response.contentAsString
        assertTrue(body.contains(":hb"),
            "heartbeat comment must reach live listeners, got: $body")
        // a comment line is a comment, never an event: no id, no data, no name —
        // per the SSE spec clients ignore it, and nothing reaches the journal
        assertFalse(body.contains("id:"), "a heartbeat carries no event id, got: $body")
        assertFalse(body.contains("data:"), "a heartbeat carries no payload, got: $body")
        assertFalse(body.contains("event:"), "a heartbeat is never an event, got: $body")
        assertTrue(stream.subscriberCount("open-space") == 1)
    }

    @Test
    fun `a listener whose send fails is retired loud and the tap keeps serving the healthy`() {
        val (_, stream, tools) = rig()
        tools.join("open-space", "speaker", null, toolContext = ctx("ses-speaker"))
        // completed before any frame: every queued send throws on the listener's own
        // thread — the send-death path, deterministically
        stream.stream("open-space", null).complete()
        // raw and un-completed: buffers every frame, cannot die in this harness — no
        // container lifecycle to race, the healthy stands by construction
        stream.stream("open-space", null)

        tools.say("open-space", "speaker", "only the healthy hear this", null, null, ctx("ses-speaker"))
        stream.awaitDrain()
        val count = stream.subscriberCount("open-space")
        assertTrue(count == 1,
            "the failed listener must be retired while the healthy stands — count=$count")

        // the tap kept sequencing through the retirement: no throw, ring intact
        tools.say("open-space", "speaker", "and keeps ringing", null, null, ctx("ses-speaker"))
        stream.awaitDrain()
        assertTrue(stream.subscriberCount("open-space") == 1,
            "the healthy keeps standing and the retired never returns")
    }

    @Test
    fun `room directory stream emits initial Snapshot and pushes live RoomUpdated without leaking message text`() {
        val (mvc, stream, tools) = rig()
        tools.join("existing-room", "alice", null, toolContext = ctx("ses-alice"))

        val result = mvc.perform(get("/rooms/events.stream"))
            .andExpect(request().asyncStarted())
            .andReturn()

        tools.join("brand-new-room", "bob", null, toolContext = ctx("ses-bob"))
        tools.say("brand-new-room", "bob", "secret-body-must-stay-opaque", null, null, ctx("ses-bob"))
        stream.awaitDrain()

        val body = result.response.contentAsString
        assertTrue(body.contains("event:Snapshot"), "directory stream must send initial Snapshot, got: $body")
        assertTrue(body.contains("\"group\":\"existing-room\""), "initial Snapshot must include existing rooms, got: $body")
        assertTrue(body.contains("event:RoomUpdated"), "directory stream must push RoomUpdated live, got: $body")
        assertTrue(body.contains("\"group\":\"brand-new-room\""), "newly formed room must be pushed live, got: $body")
        assertTrue(body.contains("\"occupantCount\":1"), "occupantCount must travel in RoomUpdated, got: $body")
        assertFalse(
            body.contains("secret-body-must-stay-opaque"),
            "L2: room directory stream must stay metadata-only and never carry message text, got: $body",
        )
    }

    @Test
    fun `a completed directory listener is retired from the fan-out`() {
        val (_, stream, tools) = rig()
        val emitter = stream.roomDirectoryStream()
        assertEquals(1, stream.directorySubscriberCount())
        emitter.complete()
        tools.join("after-close", "alice", null, toolContext = ctx("ses-alice"))
        stream.awaitDrain()
        assertEquals(0, stream.directorySubscriberCount())
    }
}
