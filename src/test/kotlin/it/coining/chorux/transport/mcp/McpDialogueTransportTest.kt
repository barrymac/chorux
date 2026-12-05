package it.coining.chorux.transport.mcp

import io.modelcontextprotocol.server.McpAsyncServerExchange
import io.modelcontextprotocol.server.McpSyncServerExchange
import it.coining.chorux.message.ChatEvent
import it.coining.chorux.room.HolderLiveness
import it.coining.chorux.room.RoomRegistry
import it.coining.chorux.surface.ChatRoomTools
import org.springframework.ai.chat.model.ToolContext
import java.time.Duration
import java.time.Instant
import kotlin.test.BeforeTest
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith
import kotlin.test.assertTrue

class McpDialogueTransportTest {
    private lateinit var registry: RoomRegistry
    private lateinit var liveness: HolderLiveness
    private lateinit var dialogue: McpDialogueTransport
    private lateinit var tools: ChatRoomTools

    @BeforeTest
    fun setup() {
        registry = RoomRegistry(historyLimit = 10)
        liveness = HolderLiveness(registry, Duration.ofDays(7), Duration.ofHours(1))
        dialogue = McpDialogueTransport(registry, liveness, inboxCapacity = 4)
        tools = ChatRoomTools(registry, liveness, listOf(dialogue))
    }

    private fun ctx(session: String): ToolContext =
        ToolContext(mapOf("exchange" to McpSyncServerExchange(McpAsyncServerExchange(session, null, null, null, null))))

    private fun seated(group: String = "g") {
        tools.join(group, "omo", null, toolContext = ctx("ses-omo"))
        tools.join(group, "pilot", null, toolContext = ctx("ses-pilot"))
    }

    @Test
    fun `direct reply reaches only its session and drains once without touching the wall`() {
        seated()
        val head = tools.pulse("g", ctx("ses-omo")).ledgerHead

        val receipt = tools.sayTo("g", "omo", "pilot", "hop 2, off-wall", ctx("ses-omo"))

        assertEquals(listOf("McpDialogueTransport"), receipt.deliveredVia)
        assertTrue(receipt.probe.isNotBlank())
        assertTrue(tools.pulse("g", ctx("ses-omo")).directReplies.isEmpty())
        val received = tools.pulse("g", ctx("ses-pilot"))
        val direct = received.directReplies.single()
        assertEquals("omo", direct.handle)
        assertEquals("hop 2, off-wall", direct.text)
        assertEquals(direct.at.toString(), receipt.probe)
        assertEquals(head, received.ledgerHead)
        assertTrue(received.recent.none { it is ChatEvent.Said && it.text == "hop 2, off-wall" })
        assertTrue(tools.pulse("g", ctx("ses-pilot")).directReplies.isEmpty())
    }

    @Test
    fun `another session and another group cannot drain the reply`() {
        seated()
        tools.join("g", "other", null, toolContext = ctx("ses-other"))
        tools.join("other-group", "pilot", null, toolContext = ctx("ses-pilot"))
        tools.sayTo("g", "omo", "pilot", "private", ctx("ses-omo"))

        assertTrue(tools.pulse("g", ctx("ses-other")).directReplies.isEmpty())
        assertTrue(tools.pulse("other-group", ctx("ses-pilot")).directReplies.isEmpty())
        assertEquals("private", tools.pulse("g", ctx("ses-pilot")).directReplies.single().text)
    }

    @Test
    fun `absent and non-MCP occupants remain undeliverable`() {
        tools.join("g", "omo", null, toolContext = ctx("ses-omo"))
        registry.formOrJoin("g", "rail", "xmpp-rail-mirror")

        for (nick in listOf("absent", "rail")) {
            val error = assertFailsWith<IllegalStateException> {
                tools.sayTo("g", "omo", nick, "x", ctx("ses-omo"))
            }
            assertTrue(error.message!!.startsWith("UNDELIVERABLE"), error.message)
        }
    }

    @Test
    fun `a full inbox refuses loudly without dropping the accepted reply`() {
        dialogue = McpDialogueTransport(registry, liveness, inboxCapacity = 1)
        tools = ChatRoomTools(registry, liveness, listOf(dialogue))
        seated()
        tools.sayTo("g", "omo", "pilot", "first", ctx("ses-omo"))

        val error = assertFailsWith<IllegalStateException> {
            tools.sayTo("g", "omo", "pilot", "second", ctx("ses-omo"))
        }

        assertTrue("inbox full" in error.message!!)
        assertEquals("first", tools.pulse("g", ctx("ses-pilot")).directReplies.single().text)
    }

    @Test
    fun `connection release and idle reaping clear private residue`() {
        seated()
        tools.sayTo("g", "omo", "pilot", "released", ctx("ses-omo"))
        dialogue.release("ses-pilot")
        assertTrue(tools.pulse("g", ctx("ses-pilot")).directReplies.isEmpty())

        tools.sayTo("g", "omo", "pilot", "reaped", ctx("ses-omo"))
        liveness.sweep(Instant.now().plus(Duration.ofDays(8)))
        dialogue.reap()
        assertTrue(tools.pulse("g", ctx("ses-pilot")).directReplies.isEmpty())
    }
}
