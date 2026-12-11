package it.coining.chorux.surface

import io.modelcontextprotocol.server.McpAsyncServerExchange
import io.modelcontextprotocol.server.McpSyncServerExchange
import it.coining.chorux.room.HolderLiveness
import it.coining.chorux.room.RoomRegistry
import org.junit.jupiter.api.Test
import org.springframework.ai.chat.model.ToolContext
import org.springframework.http.MediaType
import org.springframework.test.web.servlet.MockMvc
import org.springframework.test.web.servlet.request.MockMvcRequestBuilders.delete
import org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get
import org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post
import org.springframework.test.web.servlet.result.MockMvcResultMatchers.content
import org.springframework.test.web.servlet.result.MockMvcResultMatchers.status
import org.springframework.test.web.servlet.setup.MockMvcBuilders
import tools.jackson.databind.ObjectMapper
import java.time.Duration
import java.time.Instant
import kotlin.test.assertEquals
import kotlin.test.assertTrue

/**
 * GET /rooms — the live rooms' data endpoint (L8: data, never a fifth tool).
 * The same rig shape as RoomEventStreamTest: a real RoomRegistry, real
 * ChatRoomTools seats (L19 tool-context exchanges), MockMvc standing in for
 * the HTTP surface. The endpoint is a projection: an empty registry is an
 * honest `[]`, occupant counts are live claims, and the only verb is GET.
 */
class RoomsControllerTest {

    /** L19 fixture: the live MCP exchange Spring AI puts into every tool call's ToolContext. */
    private fun ctx(session: String): ToolContext =
        ToolContext(mapOf("exchange" to McpSyncServerExchange(McpAsyncServerExchange(session, null, null, null, null))))

    private fun rig(): Triple<MockMvc, ChatRoomTools, RoomRegistry> {
        val registry = RoomRegistry(100)
        val tools = ChatRoomTools(registry, HolderLiveness(registry, Duration.ofDays(7), Duration.ofHours(1)))
        val mvc = MockMvcBuilders.standaloneSetup(RoomsController(registry)).build()
        return Triple(mvc, tools, registry)
    }

    private fun rooms(mvc: MockMvc): List<Map<*, *>> {
        val body = mvc.perform(get("/rooms"))
            .andExpect(status().isOk)
            .andExpect(content().contentTypeCompatibleWith(MediaType.APPLICATION_JSON))
            .andReturn().response.contentAsString
        return ObjectMapper().readValue(body, List::class.java).map { it as Map<*, *> }
    }

    @Test
    fun `a fresh registry answers an honest empty array - never an error`() {
        val (mvc, _, _) = rig()
        assertEquals(emptyList(), rooms(mvc))
    }

    @Test
    fun `two live rooms project with their live occupant counts`() {
        val (mvc, tools, _) = rig()
        tools.join("alpha", "speaker", null, toolContext = ctx("ses-speaker"))
        tools.join("alpha", "second", null, toolContext = ctx("ses-second"))
        tools.join("beta", "solo", null, toolContext = ctx("ses-solo"))
        tools.say("alpha", "speaker", "the newest line", null, null, ctx("ses-speaker"))

        val byGroup = rooms(mvc).associateBy { it["group"] }
        assertEquals(setOf("alpha", "beta"), byGroup.keys, "both rooms must be listed, got: $byGroup")
        assertEquals(2, byGroup.getValue("alpha")["occupantCount"], "alpha holds two live seats")
        assertEquals(1, byGroup.getValue("beta")["occupantCount"], "beta holds one live seat")
        val lastEventAt = byGroup.getValue("alpha")["lastEventAt"]
        assertTrue(lastEventAt is String, "lastEventAt must project the newest event's time, got: $lastEventAt")
        Instant.parse(lastEventAt) // throws on anything but an honest ISO-8601 instant
    }

    @Test
    fun `occupant counts are live seat claims - a released seat is no longer counted`() {
        val (mvc, tools, registry) = rig()
        tools.join("alpha", "speaker", null, toolContext = ctx("ses-speaker"))
        tools.join("alpha", "second", null, toolContext = ctx("ses-second"))
        assertEquals(2, rooms(mvc).associateBy { it["group"] }.getValue("alpha")["occupantCount"])

        registry.release("ses-second") // connection end: Left is seat release (docs/02)

        assertEquals(1, rooms(mvc).associateBy { it["group"] }.getValue("alpha")["occupantCount"],
            "the count must follow the live claim, not the historical join")
    }

    @Test
    fun `the only verb is GET - write methods find no route on a data endpoint`() {
        val (mvc, _, _) = rig()
        mvc.perform(post("/rooms")).andExpect(status().isMethodNotAllowed)
        mvc.perform(delete("/rooms")).andExpect(status().isMethodNotAllowed)
    }
}
