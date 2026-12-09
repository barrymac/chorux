package it.coining.chorux.transport.xmpp

import kotlin.test.Test
import kotlin.test.assertContains
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith
import kotlin.test.assertFalse
import kotlin.test.assertNull
import kotlin.test.assertTrue
import kotlin.test.fail

/** docs/01 L11 + fail-loud, every missing value named at once, never the first only. */
class XmppTransportPropertiesTest {

    @Test
    fun `enabled with everything missing refuses startup naming all seven keys`() {
        val props = XmppTransportProperties(enabled = true)
        val e = assertFailsWith<IllegalStateException> { props.requireComplete() }
        listOf("host", "service-name", "username", "password", "muc-domain", "nick", "resource").forEach {
            assertContains(e.message ?: fail("message absent"), "chorux.transport.xmpp.$it")
        }
    }

    @Test
    fun `enabled with one missing names exactly that one`() {
        val props = XmppTransportProperties(enabled = true, host = "h", serviceName = "s", username = "u", mucDomain = "m", nick = "n")
        val e = assertFailsWith<IllegalStateException> { props.requireComplete() }
        assertContains(e.message ?: fail("message absent"), "chorux.transport.xmpp.password")
        assertContains(e.message ?: fail("message absent"), "refusing to start")
    }

    @Test
    fun `disabled stays silent - honest single-node, no config demanded`() {
        XmppTransportProperties(enabled = false).requireComplete()
    }

    @Test
    fun `complete config passes the gate`() {
        XmppTransportProperties(enabled = true, host = "h", serviceName = "s", username = "u", password = "p", mucDomain = "m", nick = "n", resource = "r")
            .requireComplete()
    }

    private fun full(vararg rooms: Pair<String, String>) = XmppTransportProperties(
        enabled = true, host = "h", serviceName = "s", username = "u", password = "p",
        mucDomain = "m", nick = "n", resource = "r", roomPasskeys = rooms.toMap(),
    )

    /** The collab link's gate (docs/07): a configured room IS gated — its secret is never a blank. */
    @Test
    fun `a room passkey with a blank secret refuses startup naming the group`() {
        val e = assertFailsWith<IllegalStateException> { full("collab" to "").requireComplete() }
        assertContains(e.message ?: fail("message absent"), "chorux.transport.xmpp.room-passkeys.collab")
        assertContains(e.message ?: fail("message absent"), "refusing to start")
    }

    @Test
    fun `a configured room is gated and answers its own secret only`() {
        val props = full("collab" to "word")
        props.requireComplete()
        assertEquals("word", props.roomPasskeys["collab"], "only the configured rooms carry a secret")
        assertNull(props.roomPasskeys["other"])
    }
}
