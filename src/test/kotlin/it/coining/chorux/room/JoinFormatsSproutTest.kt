package it.coining.chorux.room

import it.coining.chorux.message.ChatEvent
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.Test

/**
 * join.formats sprout (feathers rung 6): opaque microformat labels ride the
 * arrival — on the Occupant and the Joined envelope (L2: carried, never
 * interpreted). The canonical payload of Joined stays "" — labels NEVER
 * enter the hash, so existing chains do not re-head. First claim's labels
 * stick (the occupant is born once; reconnects re-claim, not re-label).
 */
class JoinFormatsSproutTest {

    @Test
    fun `labels ride the occupant and the joined event`() {
        val room = ChatRoom("sprout", 100)
        room.join("vip", "ses-vip", listOf("seat#vip", "wake#ear"))
        val joined = room.pulse().recent.filterIsInstance<ChatEvent.Joined>().single()
        assertEquals(listOf("seat#vip", "wake#ear"), joined.formats)
        assertEquals(listOf("seat#vip", "wake#ear"), room.pulse().occupants.single().formats)
    }

    @Test
    fun `labels never enter the hash - canonical of Joined ignores formats`() {
        val at = java.time.Instant.parse("2026-11-08T00:00:00Z")
        val bare = EventChain.canonicalOf(ChatEvent.Joined("g", "h", emptyList(), at = at))
        val labeled = EventChain.canonicalOf(ChatEvent.Joined("g", "h", listOf("seat#vip"), at = at))
        assertEquals(bare, labeled, "formats are envelope labels, not canonical claims — no silent re-heading")
        assertEquals("Joined|g|h|2026-11-08T00:00:00Z|", bare)
    }

    @Test
    fun `same-session re-claim keeps the first labels - after release the seat is born again`() {
        val room = ChatRoom("sprout2", 100)
        room.join("vee", "ses-1", listOf("first#labels"))
        room.join("vee", "ses-1", listOf("never#seen")) // re-claim, no release: occupant already born
        assertEquals(listOf("first#labels"), room.pulse().occupants.single().formats)
        room.release("vee", "ses-1")
        room.join("vee", "ses-2", listOf("second#labels")) // release ended the occupant: reborn, relabeled
        assertEquals(listOf("second#labels"), room.pulse().occupants.single().formats)
    }

    @Test
    fun `join without labels stays exactly as before - empty list, empty canon effect`() {
        val room = ChatRoom("sprout3", 100)
        room.join("plain", "ses")
        assertEquals(emptyList<String>(), room.pulse().occupants.single().formats)
        assertTrue(room.pulse().recent.filterIsInstance<ChatEvent.Joined>().single().formats.isEmpty())
    }
}
