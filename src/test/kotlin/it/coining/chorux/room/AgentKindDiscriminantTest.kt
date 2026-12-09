package it.coining.chorux.room

import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertNull
import org.junit.jupiter.api.Test

/** The agent_kind discriminant (docs/02's non-canonical field): the claim's harness
 *  facts derive the speaker's kind; the Said carries it; the chain's canonical form
 *  ignores it. Failing-first proof: revert the wiring and these go red. */
class AgentKindDiscriminantTest {

    @Test
    fun `says carry the session-agent kind derived from the task-exec harnesses`() {
        val room = ChatRoom("g", historyLimit = 100)
        room.join("sess-agent", "s1", seat = it.coining.chorux.message.SeatFacts(session = "ss1", harnessKind = "opencode-serve", harnessAddress = "http://x"))
        val said = room.say("sess-agent", "s1", "hello")
        assertEquals("session-agent", said.agentKind)
        assertEquals("session-agent", room.pulse().occupants.first { it.handle == "sess-agent" }.agentKind)
    }

    @Test
    fun `relay harnesses derive the service-agent kind`() {
        val room = ChatRoom("g2", historyLimit = 100)
        room.join("svc", "s2", seat = it.coining.chorux.message.SeatFacts(session = "ss2", harnessKind = "mcp", harnessAddress = "http://y"))
        val said = room.say("svc", "s2", "hi")
        assertEquals("service-agent", said.agentKind)
    }

    @Test
    fun `a claim without declared facts stays honestly unknown`() {
        val room = ChatRoom("g3", historyLimit = 100)
        room.join("bare", "s3")
        assertNull(room.say("bare", "s3", "x").agentKind)
        assertNull(room.pulse().occupants.first { it.handle == "bare" }.agentKind)
    }

    @Test
    fun `agentKind never enters the chain canonical form`() {
        val with = it.coining.chorux.message.ChatEvent.Said("g", "a", "same words", "session-agent", at = java.time.Instant.parse("2026-01-01T00:00:00Z"))
        val without = it.coining.chorux.message.ChatEvent.Said("g", "a", "same words", null, at = java.time.Instant.parse("2026-01-01T00:00:00Z"))
        assertEquals(
            it.coining.chorux.room.EventChain.canonicalOf(with),
            it.coining.chorux.room.EventChain.canonicalOf(without),
        )
    }
}
