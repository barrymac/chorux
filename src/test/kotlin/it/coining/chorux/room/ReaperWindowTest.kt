package it.coining.chorux.room

import java.time.Duration
import java.time.Instant
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertNull
import kotlin.test.assertTrue

/**
 * R1 red-before-green: the reaper's law (docs/02 "Holder liveness", L19) says
 * presence IS recent activity and redraws the boundary the shipped test pins —
 * a holder silent FOR the window has already stopped being present.
 *
 * Also pins that `sweep` releases through the SEAM it documents (the
 * [RoomRegistry] dependency it is constructed with), not through a second
 * back-door handle on the same rooms.
 */
class ReaperWindowTest {

    private val window = Duration.ofDays(7)
    private val claimWindow = Duration.ofHours(1)
    private val t0 = Instant.parse("2026-11-10T00:00:00Z")

    @Test
    fun `silent for the window releases — silence only has to reach the boundary`() {
        val registry = RoomRegistry(500)
        val liveness = HolderLiveness(registry, window, claimWindow)
        val (room, _) = registry.formOrJoin("g", "h", "ses-a")
        liveness.touch("ses-a", t0)

        // exactly the window of silence: the seat is gone, one Left, clock dropped
        val released = liveness.sweep(t0.plus(window))
        assertEquals(listOf("h"), released["ses-a"])
        assertEquals(0, room.pulse().occupants.size)
        assertNull(liveness.lastLife("ses-a"))
    }

    @Test
    fun `one instant short of the window is still present`() {
        val registry = RoomRegistry(500)
        val liveness = HolderLiveness(registry, window, claimWindow)
        val (room, _) = registry.formOrJoin("g", "h", "ses-a")
        liveness.touch("ses-a", t0)

        assertTrue(liveness.sweep(t0.plus(window).minusNanos(1)).isEmpty())
        assertEquals(1, room.pulse().occupants.size)
    }

    @Test
    fun `sweep releases through the registry seam it is constructed with`() {
        val passive = object : RoomRegistry(500) {
            val swept = mutableListOf<String>()
            override fun release(session: String): Map<String, List<String>> {
                swept += session
                return mapOf("seam" to listOf("h"))
            }
        }
        val liveness = HolderLiveness(passive, window, claimWindow)
        liveness.touch("ses-seam", t0)

        // the seam is the ONLY registry the sweep knows: its answer is the report
        val released = liveness.sweep(t0.plus(window).plusSeconds(1))

        assertEquals(listOf("ses-seam"), passive.swept, "the sweep must call the injected registry")
        assertEquals(listOf("h"), released["ses-seam"], "the seam's release is what the sweep reports")
        assertNull(liveness.lastLife("ses-seam"), "a released connection's clock is dropped")
    }
}
