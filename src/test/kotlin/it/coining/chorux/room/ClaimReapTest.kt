package it.coining.chorux.room

import it.coining.chorux.message.ChatEvent
import java.time.Duration
import java.time.Instant
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith
import kotlin.test.assertFalse
import kotlin.test.assertNull
import kotlin.test.assertTrue

/**
 * Claims die with their connection (docs/11 "No moshpits", L19) — the
 * connection-scoped law made mechanical at claim time. A seat's holder is
 * GONE once its connection has shown no life for a full claim window, and the
 * competing claim releases it in that same call: no reaper tick, no sweep
 * window, no restart.
 *
 * All three answers are pinned and none is guessed: GONE reaps, LIVE never
 * reaps, UNKNOWN never reaps (the join refuses loud instead).
 */
class ClaimReapTest {

    private val window = Duration.ofDays(7)
    private val claimWindow = Duration.ofHours(1)
    private val t0 = Instant.parse("2026-11-18T00:00:00Z")

    private fun fixture(): Triple<RoomRegistry, HolderLiveness, ChatRoom> {
        val registry = RoomRegistry(500)
        val liveness = HolderLiveness(registry, window, claimWindow)
        val (room, _) = registry.formOrJoin("g", "h", "ses-a")
        liveness.touch("ses-a", t0)
        return Triple(registry, liveness, room)
    }

    private fun reclaim(room: ChatRoom, liveness: HolderLiveness, at: Instant): Boolean =
        room.reclaimGone("h") { liveness.stateOf(it, at) }

    private fun lefts(room: ChatRoom) =
        room.pulse().recent.filterIsInstance<ChatEvent.Left>().map { it.handle }

    @Test
    fun `a closed connection releases its claim — silence of one full claim window is GONE`() {
        val (_, liveness, room) = fixture()

        // the connection is gone (vanished, no DELETE): silence reached the claim window
        assertTrue(reclaim(room, liveness, t0.plus(claimWindow)), "a holder silent for the claim window is gone")

        assertEquals(0, room.pulse().occupants.size)
        assertEquals(listOf("h"), lefts(room), "one Left, through the same release path as DELETE")
        assertNull(room.sessionFor("h"))
    }

    @Test
    fun `a fresh session claims the freed handle without a restart`() {
        val (registry, liveness, room) = fixture()
        reclaim(room, liveness, t0.plus(claimWindow).plusSeconds(1))

        // the new connection seats itself in its own join — no refusal, no restart
        val (same, formed) = registry.formOrJoin("g", "h", "ses-b")

        assertFalse(formed, "the room already existed; only the claim moved")
        assertEquals("ses-b", same.sessionFor("h"))
        assertEquals(listOf("h"), same.pulse().occupants.map { it.handle })
        assertTrue(
            same.pulse().recent.filterIsInstance<ChatEvent.Joined>().any { it.handle == "h" },
            "the new holder's arrival is recorded",
        )
    }

    @Test
    fun `a live connection's claim is never reaped — the rival is refused loud`() {
        val (registry, liveness, room) = fixture()

        // one instant short of the claim window: still present, never reaped
        assertFalse(
            reclaim(room, liveness, t0.plus(claimWindow).minusNanos(1)),
            "one instant short of the claim window is still present",
        )
        assertEquals(1, room.pulse().occupants.size)
        assertEquals("ses-a", room.sessionFor("h"))

        val e = assertFailsWith<IllegalStateException> { registry.formOrJoin("g", "h", "ses-b") }
        assertTrue("held by another live connection" in e.message!!, "must name the law, got: ${e.message}")
    }

    @Test
    fun `an unknowable connection state is never guessed — the claim stands`() {
        val registry = RoomRegistry(500)
        val liveness = HolderLiveness(registry, window, claimWindow)
        // claimed outside the surface: no clock was ever kept for its connection
        val (room, _) = registry.formOrJoin("g", "h", "ses-unclocked")

        assertFalse(reclaim(room, liveness, t0.plus(Duration.ofDays(3650))), "no clock -> UNKNOWN -> never reaped on a guess")
        assertEquals(1, room.pulse().occupants.size)
        assertFailsWith<IllegalStateException> { registry.formOrJoin("g", "h", "ses-b") }
    }

    @Test
    fun `the boundary is the sweep's — and the reap is idempotent, one Left`() {
        val (_, liveness, room) = fixture()

        assertEquals(ConnectionState.LIVE, liveness.stateOf("ses-a", t0.plus(claimWindow).minusNanos(1)))
        assertEquals(ConnectionState.GONE, liveness.stateOf("ses-a", t0.plus(claimWindow)))
        assertEquals(ConnectionState.UNKNOWN, liveness.stateOf("never-seen", t0))

        assertTrue(reclaim(room, liveness, t0.plus(claimWindow).plusSeconds(60)))
        assertFalse(reclaim(room, liveness, t0.plus(claimWindow).plusSeconds(60)), "no claim, no second Left")
        assertEquals(listOf("h"), lefts(room))
    }

    @Test
    fun `the claim window is a required, stated, coherent property`() {
        val yml = java.io.File("src/main/resources/application.yml").readText()
        assertTrue(
            Regex("(?m)^\\s*claim-window:\\s*P\\S+\\s*\$").containsMatchIn(yml),
            "application.yml must SHIP the claim window (docs/11: stated, never a silent value)",
        )

        // a claim horizon longer than the sweep's would release a connection after its claim died
        val incoherent = assertFailsWith<IllegalArgumentException> {
            HolderLiveness(RoomRegistry(500), Duration.ofHours(1), Duration.ofDays(2))
        }
        assertTrue("must not exceed" in incoherent.message!!, "must fail loud, got: ${incoherent.message}")
    }
}
