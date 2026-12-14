package it.coining.chorux.surface

import io.modelcontextprotocol.server.McpAsyncServerExchange
import io.modelcontextprotocol.server.McpSyncServerExchange
import it.coining.chorux.message.ChatEvent
import it.coining.chorux.message.EventTransport
import it.coining.chorux.room.HolderLiveness
import it.coining.chorux.room.RoomRegistry
import org.springframework.ai.chat.model.ToolContext
import java.time.Duration
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertIs
import kotlin.test.assertNotNull
import kotlin.test.assertFailsWith
import kotlin.test.assertTrue

/**
 * L9 at the seam: only a member's intentional act (join/say) reaches the
 * transport — the exact recorded event, never a copy — and `pulse` emits
 * nothing, because responses are pull-only.
 */
class ToolsEmissionTest {

    private class RecordingTransport : EventTransport {
        val events = mutableListOf<ChatEvent>()
        override fun emit(event: ChatEvent) { events.add(event) }
    }

    /** L19 fixture: the live MCP exchange Spring AI puts into every tool call's ToolContext. */
    private fun ctx(session: String): ToolContext =
        ToolContext(mapOf("exchange" to McpSyncServerExchange(McpAsyncServerExchange(session, null, null, null, null))))

    private val registry = RoomRegistry(historyLimit = 10)
    // the claim window is the reap's horizon; the agent-scale TTL above stays long
    private val TTL: Duration = Duration.ofDays(7)
    private val CLAIM: Duration = Duration.ofHours(1)
    private val liveness = HolderLiveness(registry, TTL, CLAIM)
    private val wiring = McpSurfaceWiring()
    private val transport = RecordingTransport()
    private val tools = ChatRoomTools(registry, liveness, listOf(transport))

    @Test
    fun `join emits the member's arrival`() {
        tools.join("g", "omo", null, toolContext = ctx("ses-omo"))
        assertEquals(1, transport.events.size)
        assertIs<ChatEvent.Joined>(transport.events.single())
    }

    @Test
    fun `say emits the exact event the room recorded - and the thought too`() {
        tools.join("g", "omo", null, toolContext = ctx("ses-omo"))
        transport.events.clear()
        val result = tools.say("g", "omo", "the wire carries what the room recorded", listOf("claim#parity"), "thinking", ctx("ses-omo"))
        assertIs<ChatEvent.Said>(transport.events[0])
        assertEquals(result.said.text, (transport.events[0] as ChatEvent.Said).text)
        assertEquals(result.said.at, (transport.events[0] as ChatEvent.Said).at)
        assertEquals(result.said.links, (transport.events[0] as ChatEvent.Said).links)
        assertIs<ChatEvent.Thought>(transport.events[1])
    }

    @Test
    fun `pulse never emits - responses are pull-only, L9`() {
        tools.join("g", "omo", null, toolContext = ctx("ses-omo"))
        tools.say("g", "omo", "words", null, null, ctx("ses-omo"))
        transport.events.clear()
        tools.pulse("g", ctx("ses-omo"))
        assertTrue(transport.events.isEmpty())
    }

    @Test
    fun `say-as-held at the surface - a connection cannot speak as a handle another live connection holds`() {
        tools.join("g", "omo", null, toolContext = ctx("ses-omo"))
        val e = assertFailsWith<IllegalStateException> {
            tools.say("g", "omo", "spoof", null, null, ctx("ses-evil"))
        }
        assertTrue("does not hold" in e.message!!, "must name the law, got: ${e.message}")
    }

    @Test
    fun `a call in flight is still life — the answer re-touches the connection`() {
        tools.join("g", "omo", null, toolContext = ctx("ses-omo"))
        // the wire's clock: the reaper's own, learned through the same session id
        val joined = liveness.lastLife("ses-omo")
        assertNotNull(joined)

        // the window closes while the call runs; the surface answers AFTER it
        val ranAt = joined.plus(TTL.plusSeconds(1))
        // the router bean owns the touch (wire it the way the context does)
        wiring.javaClass.getDeclaredField("liveness").apply { isAccessible = true }.set(wiring, liveness)
        wiring.lingered("ses-omo", ranAt)
        assertEquals(ranAt, liveness.lastLife("ses-omo"), "the answered call is the new life")
        assertTrue(liveness.sweep(ranAt.plus(TTL).minusNanos(1)).isEmpty(), "one instant short of the window is still present")
        assertEquals(listOf("omo"), liveness.sweep(ranAt.plus(TTL))["ses-omo"], "silent for the window releases, exactly as DELETE")
    }

    @Test
    fun `a fresh connection reclaims a handle whose holder is gone — claims die with their connection`() {
        tools.join("g", "omo", null, toolContext = ctx("ses-gone"))
        // the old session vanished without a DELETE: its last life predates the claim window
        liveness.touch("ses-gone", java.time.Instant.now().minus(CLAIM).minusSeconds(1))

        val rejoined = tools.join("g", "omo", null, toolContext = ctx("ses-new"))

        assertEquals("ses-new", registry.room("g")!!.sessionFor("omo"), "the seat moved without a restart")
        assertEquals(listOf("omo"), rejoined.occupants.map { it.handle })
        assertTrue(
            rejoined.nudges.any { "reclaimed" in it },
            "the newcomer is told the seat was reclaimed, got: ${rejoined.nudges}",
        )
    }

    @Test
    fun `a live holder is never reaped — join refuses loud and the seat stays`() {
        tools.join("g", "omo", null, toolContext = ctx("ses-live"))

        val e = assertFailsWith<IllegalStateException> { tools.join("g", "omo", null, toolContext = ctx("ses-rival")) }

        assertTrue("held by another live connection" in e.message!!, "got: ${e.message}")
        assertEquals("ses-live", registry.room("g")!!.sessionFor("omo"))
    }

    @Test
    fun `no exchange in the tool context fails loud - seat identity is never guessed`() {
        tools.join("g", "omo", null, toolContext = ctx("ses-omo"))
        val e = assertFailsWith<IllegalStateException> {
            tools.say("g", "omo", "x", null, null, ToolContext(emptyMap()))
        }
        assertTrue("connection-scoped" in e.message!!, "must cite L19, got: ${e.message}")
    }
}
