package it.coining.chorux.transport.xmpp

import it.coining.chorux.message.ChatEvent
import it.coining.chorux.message.EventTransport
import it.coining.chorux.room.RoomRegistry
import java.time.Instant
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertTrue

/**
 * Origin-qualified mirror handles (docs/02) + the ingest bulkhead law:
 *
 * 1. Rail-mirrored speech and presence ingress under `rail/<handle>`, NEVER
 *    claiming a bare local handle — so a directly-claimed handle's mirrored
 *    words land without colliding with L1, and an unseated origin handle is
 *    never dropped by say-as-held.
 * 2. Even if an adversarial direct session explicitly holds the qualified
 *    `rail/<handle>` name, the bulkhead catches the refusal at WARN, never
 *    terminates the process, and keeps serving subsequent mirrored events.
 */
class MirrorIngestBulkheadTest {

    private fun transport(registry: RoomRegistry) = XmppTransportProperties(
        enabled = true, host = "h", port = 5222, serviceName = "s", username = "u",
        password = "p", mucDomain = "m", nick = "n",
    ).let { XmppEventTransport(it, registry, emptyList()) }

    @Test
    fun `directly-claimed bare handle does not collide with rail-mirrored speech`() {
        val registry = RoomRegistry(50)
        registry.formOrJoin("ee-swarm", "vip", "ses-direct")
        val t = transport(registry)

        t.ingest(ChatEvent.Said("ee-swarm", "vip", "the star speaks from the rail", at = Instant.now()), "ee-swarm", "vip")

        val pulse = registry.room("ee-swarm")!!.pulse()
        val landed = pulse.recent.filterIsInstance<ChatEvent.Said>().find { it.text == "the star speaks from the rail" }
        assertTrue(landed != null, "mirrored speech must land under rail/vip without colliding with bare vip")
        assertEquals("rail/vip", landed.handle)
        assertEquals("ses-direct", registry.room("ee-swarm")!!.sessionFor("vip"), "direct bare claim stays untouched")
        assertEquals(XmppEventTransport.MIRROR_SESSION, registry.room("ee-swarm")!!.sessionFor("rail/vip"))
    }

    @Test
    fun `unseated origin handle lands under origin-qualified handle instead of dropping`() {
        val registry = RoomRegistry(50)
        val t = transport(registry)

        t.ingest(ChatEvent.Said("ee-swarm", "ghost-lane", "who holds me?", at = Instant.now()), "ee-swarm", "rail-mirror-nick")

        val landed = registry.room("ee-swarm")!!.pulse().recent
            .filterIsInstance<ChatEvent.Said>()
            .find { it.text == "who holds me?" }
        assertTrue(landed != null, "unseated origin handle must land under rail/ghost-lane, not drop with IAE")
        assertEquals("rail/ghost-lane", landed.handle)
    }

    @Test
    fun `mirrorHandle qualification is idempotent`() {
        assertEquals("rail/vip", XmppEventTransport.mirrorHandle("vip"))
        assertEquals("rail/vip", XmppEventTransport.mirrorHandle("rail/vip"))
    }

    @Test
    fun `adversarial direct claim on qualified handle dead-letters and next say still lands`() {
        val registry = RoomRegistry(50)
        registry.formOrJoin("ee-swarm", "rail/vip", "ses-direct")
        val t = transport(registry)

        t.ingest(ChatEvent.Said("ee-swarm", "vip", "refused words", at = Instant.now()), "ee-swarm", "vip")
        t.ingest(ChatEvent.Said("ee-swarm", "free-lane", "still dancing", at = Instant.now()), "ee-swarm", "free-lane")

        val recent = registry.room("ee-swarm")!!.pulse().recent.filterIsInstance<ChatEvent.Said>()
        assertTrue(recent.none { it.text == "refused words" }, "refused qualified claim must dead-letter, not land")
        val next = recent.find { it.text == "still dancing" }
        assertTrue(next != null && next.handle == "rail/free-lane", "bulkhead must keep serving after a refusal")
    }

    /** A local tap that fails on the way out (a subscriber's bug, a full sink) — the room keeps its say. */
    private class RefusingTap : EventTransport {
        override fun emit(event: ChatEvent) {
            throw IllegalStateException("tap gone: no subscriber for ${event::class.simpleName}")
        }
    }

    @Test
    fun `failing local tap cannot abort or dead-letter the mirrored say`() {
        val registry = RoomRegistry(50)
        val t = XmppEventTransport(
            XmppTransportProperties(
                enabled = true, host = "h", port = 5222, serviceName = "s", username = "u",
                password = "p", mucDomain = "m", nick = "n",
            ), registry, listOf(RefusingTap()),
        )

        t.ingest(ChatEvent.Said("ee-swarm", "vip", "heard through a broken tap", at = Instant.now()), "ee-swarm", "vip")

        val landed = registry.room("ee-swarm")!!.pulse().recent
            .filterIsInstance<ChatEvent.Said>()
            .find { it.text == "heard through a broken tap" }
        assertTrue(landed != null, "a throw from a local tap must not cost the room the recorded say")
        assertEquals("rail/vip", landed.handle)
    }
}
