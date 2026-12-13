package it.coining.chorux.room

import it.coining.chorux.message.ChatEvent
import java.time.Duration
import java.time.Instant
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertNull
import kotlin.test.assertTrue

/**
 * R1 — the room's idle reaper (docs/14 "What the room owes", L19; docs/02
 * moved first). A holder CONNECTION silent longer than the liveness window is
 * released exactly as on DELETE: one `Left` per handle per room, through the
 * existing RoomRegistry.release path, and the handle is again claimable.
 *
 * The window boundary is pinned: a holder stops being present once its
 * silence reaches the window — silence of one full window releases; a holder
 * that was touched one instant later is still seated (visible in the
 * "any call resets the clock" test, which is the reset law's own pin).
 */
class HolderLivenessTest {

    private val window = Duration.ofDays(7)
    private val claimWindow = Duration.ofHours(1)
    private val t0 = Instant.parse("2026-11-10T00:00:00Z")

    private fun fixture(): Triple<RoomRegistry, HolderLiveness, ChatRoom> {
        val registry = RoomRegistry(500)
        val liveness = HolderLiveness(registry, window, claimWindow)
        val (room, _) = registry.formOrJoin("g", "h", "ses-a")
        liveness.touch("ses-a", t0)
        return Triple(registry, liveness, room)
    }

    private fun lefts(room: ChatRoom) =
        room.pulse().recent.filterIsInstance<ChatEvent.Left>().map { it.handle }

    @Test
    fun `a holder silent past the window is released with one Left per handle per room`() {
        val (_, liveness, room) = fixture()

        // silence reached the whole window: released — one Left, seat gone
        val released = liveness.sweep(t0.plus(window))
        assertEquals(listOf("h"), released["ses-a"])
        assertEquals(0, room.pulse().occupants.size)
        assertEquals(listOf("h"), lefts(room))
        assertNull(liveness.lastLife("ses-a"), "the lapsed connection's clock is dropped")
    }

    @Test
    fun `any call resets the clock — life returns the seat`() {
        val (_, liveness, room) = fixture()

        // a call near the edge resets; the OLD edge no longer releases
        liveness.touch("ses-a", t0.plus(window).minusSeconds(1))
        assertTrue(liveness.sweep(t0.plus(window).plusSeconds(1)).isEmpty(), "the reset must hold the seat")
        assertEquals(1, room.pulse().occupants.size)

        // release only when silence since THAT call reaches the window
        val released = liveness.sweep(t0.plus(window).minusSeconds(1).plus(window))
        assertEquals(listOf("h"), released["ses-a"])
        assertEquals(1, lefts(room).size)
    }

    @Test
    fun `the DELETE path is unchanged — connection end releases immediately`() {
        val (registry, _, room) = fixture()

        val released = registry.release("ses-a")

        assertEquals(mapOf("g" to listOf("h")), released)
        assertEquals(0, room.pulse().occupants.size)
        assertEquals(listOf("h"), lefts(room))
    }

    @Test
    fun `a released handle is claimable by another connection`() {
        val (registry, liveness, room) = fixture()
        liveness.sweep(t0.plus(window).plusSeconds(1))

        val (sameRoom, _) = registry.formOrJoin("g", "h", "ses-b")

        // the freed handle is a fresh seat for the next connection: seated, and
        // a Joined was recorded for the new holder (a re-claim, not a re-join)
        assertEquals(listOf("h"), sameRoom.pulse().occupants.map { it.handle })
        assertTrue(
            sameRoom.pulse().recent.filterIsInstance<ChatEvent.Joined>().any { it.handle == "h" },
            "the new connection's arrival is recorded",
        )
        assertEquals(listOf("h"), lefts(room), "the lapse left exactly one Left behind")
    }

    @Test
    fun `one Left per handle per room — a holder seated in two rooms leaves one Left in each`() {
        val registry = RoomRegistry(500)
        val liveness = HolderLiveness(registry, window, claimWindow)
        val (g1, _) = registry.formOrJoin("g1", "h", "ses-a")
        val (g2, _) = registry.formOrJoin("g2", "h", "ses-a")
        liveness.touch("ses-a", t0)

        val released = liveness.sweep(t0.plus(window).plusSeconds(1))

        assertEquals(2, released["ses-a"]!!.size)
        assertEquals(listOf("h"), lefts(g1))
        assertEquals(listOf("h"), lefts(g2))
        assertEquals(0, g1.pulse().occupants.size)
        assertEquals(0, g2.pulse().occupants.size)
    }

    @Test
    fun `a connection that holds nothing releases nothing — its clock is still dropped`() {
        val registry = RoomRegistry(500)
        val liveness = HolderLiveness(registry, window, claimWindow)
        liveness.touch("ses-fetch-only", t0)

        val released = liveness.sweep(t0.plus(window).plusSeconds(1))

        assertTrue(released.isEmpty(), "no claim, no Left — the reaper is not an invented release")
        assertNull(liveness.lastLife("ses-fetch-only"))
    }

    @Test
    fun `a connection that held and then disconnected leaves no lapsed clock behind`() {
        val (registry, liveness, _) = fixture()

        registry.release("ses-a")
        liveness.forget("ses-a") // the DELETE path's own forget (McpSurfaceWiring)

        assertNull(liveness.lastLife("ses-a"))
        assertTrue(liveness.sweep(t0.plus(window).plusSeconds(1)).isEmpty())
    }

    @Test
    fun `the window is a required stated property — an undeployed one never boots quietly`() {
        val yml = java.io.File("src/main/resources/application.yml").readText()
        assertTrue(
            Regex("(?m)^\\s*holder-liveness:\\s*P\\d+D\\s*$").containsMatchIn(yml),
            "application.yml must SHIP the window (docs/02: required and stated, never a silent value)",
        )

        // the binding itself: no in-code default, so an undeployed property is
        // refused at startup with a message that names it (L11 fail loud)
        val missing = runCatching {
            org.springframework.context.annotation.AnnotationConfigApplicationContext().apply {
                environment.propertySources.addFirst(
                    org.springframework.core.env.MapPropertySource(
                        "test",
                        mapOf(
                            "chorux.history-limit" to "500",
                            "chorux.claim-window" to "PT1H",
                        ),
                    )
                )
                register(RoomRegistry::class.java, HolderLiveness::class.java)
                refresh()
            }
        }
        val why = missing.exceptionOrNull()
            ?: throw AssertionError("a context without chorux.holder-liveness must refuse to boot")
        assertTrue(
            generateSequence(why) { it.cause }.any {
                val msg = it.message ?: ""
                msg.contains("holder-liveness") || msg.contains("holderLiveness")
            },
            "the refusal must name the missing property, got: ${why.message}",
        )
    }

    @Test
    fun `an unknown connection has no clock — never a defaulted one`() {
        val liveness = HolderLiveness(RoomRegistry(500), window, claimWindow)
        assertNull(liveness.lastLife("never-seen"), "unknown connection -> no clock, never a defaulted one")
    }
}
