package it.coining.chorux.surface

import io.modelcontextprotocol.server.McpAsyncServerExchange
import io.modelcontextprotocol.server.McpSyncServerExchange
import it.coining.chorux.message.ChatEvent
import it.coining.chorux.message.EventTransport
import it.coining.chorux.room.HolderLiveness
import it.coining.chorux.room.RoomRegistry
import it.coining.chorux.transport.mcp.McpDialogueTransport
import org.junit.jupiter.api.Test
import org.springframework.ai.chat.model.ToolContext
import org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get
import org.springframework.test.web.servlet.result.MockMvcResultMatchers.request
import org.springframework.test.web.servlet.setup.MockMvcBuilders
import java.time.Duration
import kotlin.test.assertEquals

/** L9 across the whole fan-out: one traced `say` is ONE Thought in the room, on the seam and on the wire. */
class TracedSayPublicationTest {

    private fun ctx(session: String): ToolContext =
        ToolContext(mapOf("exchange" to McpSyncServerExchange(McpAsyncServerExchange(session, null, null, null, null))))

    private class RecordingTransport : EventTransport {
        val events = mutableListOf<ChatEvent>()
        override fun emit(event: ChatEvent) { events.add(event) }
    }

    @Test
    fun `one traced say is one Thought — in the room, on every tap, on the stream`() {
        val registry = RoomRegistry(100)
        val liveness = HolderLiveness(registry, Duration.ofDays(7), Duration.ofHours(1))
        val stream = RoomEventStream(registry, 500, 256)
        val dialogue = McpDialogueTransport(registry, liveness, 64)
        val tap = RecordingTransport()
        val tools = ChatRoomTools(registry, liveness, listOf(stream, dialogue, tap))

        tools.join("traced", "pilot", null, toolContext = ctx("ses-pilot"))
        tap.events.clear()

        val mvc = MockMvcBuilders.standaloneSetup(stream).build()
        val listening = mvc.perform(get("/rooms/traced/events.stream"))
            .andExpect(request().asyncStarted())
            .andReturn()

        tools.say("traced", "pilot", "one act", null, "one thought", ctx("ses-pilot"))
        stream.awaitDrain()

        val kept = registry.room("traced")!!.pulse().recentThoughts
        val posted = tap.events.filterIsInstance<ChatEvent.Thought>()
        val body = listening.response.contentAsString

        assertEquals(1, kept.size, "the room keeps one Thought per traced say, got: $kept")
        assertEquals(1, posted.size, "each tap hears one Thought per traced say, got: $posted")
        assertEquals(1, Regex("\"type\":\"Thought\"").findAll(body).count(),
            "the stream carries one Thought frame per traced say, got: $body")
    }
}
