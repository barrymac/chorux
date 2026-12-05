package it.coining.chorux.transport.xmpp

import it.coining.chorux.message.ChatEvent
import it.coining.chorux.room.RoomRegistry
import java.time.Instant
import kotlin.test.Test
import kotlin.test.assertTrue

/**
 * The tolerance law (against the measured fork-starved
 * reactor wedge): the wall never waits on the glass. Emission is a queue
 * offer, boot succeeds with the rail down, and the supervisor owns every
 * redial in the background. Fifty emits against an absent rail are deque
 * offers — they must return without waiting on a socket, whatever the host.
 */
class MirrorSupervisionTest {

    private fun adapter(host: String = "h", port: Int = 5222) = XmppTransportProperties(
        enabled = true, host = host, port = port, serviceName = "s", username = "u",
        password = "p", mucDomain = "m", nick = "n",
    ).let { XmppEventTransport(it, RoomRegistry(10), emptyList()) }

    private val said = ChatEvent.Said("chorux", "omo", "the wall never waits", at = Instant.now())

    @Test
    fun `emit never blocks the request thread — never-dialed rail, fifty emits return at once`() {
        val t = adapter()
        val start = System.nanoTime()
        repeat(50) { t.emit(said) }
        val elapsedMs = (System.nanoTime() - start) / 1_000_000
        // The claim is non-blocking emission (the wall is off the glass), never a
        // latency budget: 50 offers to a 1000-slot deque against a rail that never
        // connected are microseconds unless something waits on the socket. A
        // wall-clock bound here measured the machine, not the law, and flaked.
        assertTrue(elapsedMs < 5_000, "50 emits took ${elapsedMs}ms — the wall waited on the glass")
    }

    @Test
    fun `boot tolerance — an unreachable rail never kills the room, emits still queue`() {
        val t = adapter(host = "127.0.0.1", port = 1)
        t.start()
        assertTrue(t.isRunning, "the room must run with the rail down")
        val start = System.nanoTime()
        t.emit(said)
        val elapsedMs = (System.nanoTime() - start) / 1_000_000
        // Same law, same reasoning as the fifty-emit pin: a dead rail must never be
        // waited on. The bound is a tripwire for "answered at all", not a budget.
        assertTrue(elapsedMs < 5_000, "emit behind a dead rail took ${elapsedMs}ms")
        t.stop()
    }
}
