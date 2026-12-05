package it.coining.chorux.surface

import it.coining.chorux.transport.xmpp.XmppTransportProperties
import org.springframework.test.web.servlet.MockMvc
import org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get
import org.springframework.test.web.servlet.result.MockMvcResultMatchers.status
import org.springframework.test.web.servlet.setup.MockMvcBuilders
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFalse
import kotlin.test.assertTrue

/**
 * GET /collab-link — the collab link is a DATA endpoint, never a fifth tool
 * (L8: the well-known-contract and events.stream precedent). The link names
 * the room's reachable endpoint and nothing the room would have to parse (L2):
 * the passkey medium is out-of-band free vocabulary (L13), so the link is
 * handed out as text and the passkey is delivered beside it, never inside it.
 *
 * The rig is the house shape: MockMvc standalone; the endpoint is pure
 * rendering over two declared keys and a check that never opens a socket.
 */
class CollabLinkControllerTest {

    private fun mvc(): MockMvc = MockMvcBuilders.standaloneSetup(CollabLinkController()).build()
    @Test
    fun `the link carries the endpoint and the room verbatim, and nothing else`() {
        val link = CollabLinkController.collabLink("https://rail.example/mcp", "collab-blue")
        assertEquals("https://rail.example/mcp#collab-blue", link)
        assertFalse(link.contains("passkey") || link.contains("secret") || link.contains("token"),
            "the link carries endpoint + room only — never credential material: $link")
    }

    @Test
    fun `a trailing slash on the endpoint never doubles`() {
        assertEquals("https://rail.example/mcp#collab", CollabLinkController.collabLink("https://rail.example/mcp/", "collab"))
    }

    @Test
    fun `the surface answers with link, room, reachability flag and a gated boolean`() {
        val gated = MockMvcBuilders.standaloneSetup(
            CollabLinkController(
                props = XmppTransportProperties(roomPasskeys = mapOf("collab-blue" to "a word")),
                publicEndpoint = "https://rail.example/mcp/",
            ),
        ).build()
        val body = gated.perform(get("/collab-link").param("group", "collab-blue")).andExpect(status().isOk)
            .andReturn().response.contentAsString
        assertTrue("https://rail.example/mcp#collab-blue" in body, "the link names the declared endpoint: $body")
        assertTrue("passkey_required\":true" in body, "a named room says a passkey rides beside it: $body")
        assertTrue("reachable\":true" in body, "reachability is reported, honestly, never assumed: $body")
        assertTrue("out of band" in body || "out-of-band" in body, "the medium is out-of-band vocabulary (L13): $body")
        assertFalse("a word" in body, "the secret is the seam's — the surface never renders it: $body")
    }

    @Test
    fun `an unnamed room and an undeclared deployment are both honest about it`() {
        val open = MockMvcBuilders.standaloneSetup(
            CollabLinkController(XmppTransportProperties(), "https://rail.example/mcp"),
        ).build()
        assertTrue("passkey_required\":false" in open.perform(get("/collab-link").param("group", "any"))
            .andReturn().response.contentAsString, "unnamed = ungated, exactly as day one (L4/L5)")
        // No declared endpoint: refuse to hand out an address only this network reaches.
        mvc().perform(get("/collab-link").param("group", "any")).andExpect(status().isNotFound)
    }

    @Test
    fun `a link without a group is refused loud - never a guessed room`() {
        mvc().perform(get("/collab-link")).andExpect(status().isBadRequest)
        mvc().perform(get("/collab-link").param("group", " ")).andExpect(status().isBadRequest)
    }
}
