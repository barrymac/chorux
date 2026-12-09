package it.coining.chorux.transport.xmpp

import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith
import kotlin.test.assertNull

/**
 * The passkey gate is the SEAM's law, never the room's (docs/07, L11 vs L4/L5):
 * the room stays gateless and reflexive; a room the deployment names a secret
 * for is formed password-protected at the rail, and there is no gateless path
 * to it — the join carries the secret or it does not happen.
 *
 * What a blank secret cannot be is the interesting case: blank is the
 * "unset" value everywhere else in this config surface, so accepting it would
 * silently ungated a room the operator believed gated. It refuses instead.
 */
class RoomPasskeyGateTest {

    private fun props(vararg rooms: Pair<String, String>) = XmppTransportProperties(roomPasskeys = rooms.toMap())

    @Test
    fun `an unconfigured room forms gateless - L4 L5 untouched`() {
        val access = RoomPasskeys.of(props())
        assertNull(access.passkey("any-room"), "no configured secret = no password on the join and no guard on formation")
        assertEquals("plain join", access.describe("any-room"))
    }

    @Test
    fun `a configured room joins with its secret`() {
        val access = RoomPasskeys.of(props("collab" to "correct horse"))
        assertEquals("correct horse", access.passkey("collab"))
        assertEquals("password join", access.describe("collab"))
        assertNull(access.passkey("other"), "the secret of one room never leaks to another")
    }

    @Test
    fun `a room named with a blank secret is refused loud - never silently gateless`() {
        val access = RoomPasskeys.of(props("collab" to ""))
        val e = assertFailsWith<IllegalStateException> { access.passkey("collab") }
        assertEquals(
            "chorux.transport.xmpp.room-passkeys.collab is set but blank — a room named for a passkey with an " +
                "empty secret would be silently gateless; refusing (no silent defaults, docs/07)",
            e.message,
        )
    }

    @Test
    fun `the gate reads through the properties the deployment actually binds`() {
        val access = RoomPasskeys.of(XmppTransportProperties(roomPasskeys = mapOf("collab" to "word")))
        assertEquals(setOf("collab"), access.gatedGroups())
        assertEquals("word", access.passkey("collab"))
    }

    @Test
    fun `the config surface never renders a secret in its description`() {
        val access = RoomPasskeys.of(props("collab" to "hunter2"))
        assertEquals(setOf("collab"), access.gatedGroups())
        org.junit.jupiter.api.Assertions.assertFalse(
            access.describe("collab").contains("hunter2"),
            "describe() is logging vocabulary — a secret must never ride into a log line",
        )
    }
}
