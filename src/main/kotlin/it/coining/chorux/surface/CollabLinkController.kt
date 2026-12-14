package it.coining.chorux.surface

import it.coining.chorux.transport.xmpp.XmppTransportProperties
import org.springframework.boot.context.properties.ConfigurationProperties
import org.springframework.boot.context.properties.EnableConfigurationProperties
import org.springframework.context.annotation.Bean
import org.springframework.context.annotation.Configuration
import org.springframework.http.HttpStatus
import org.springframework.web.bind.annotation.GetMapping
import org.springframework.web.bind.annotation.RequestParam
import org.springframework.web.bind.annotation.RestController
import org.springframework.web.server.ResponseStatusException

/**
 * THE COLLAB LINK (docs/07): one data endpoint, never a fifth tool (L8 — the
 * well-known-contract and events.stream precedent). A sender agent asks for a
 * room's link and hands it to a peer over whatever channel its harness has;
 * the receiver opens the link and is in the room.
 *
 * The laws this surface keeps:
 * - L2: the link is `endpoint#room` and NOTHING else. No payload, no
 *   instruction, no state the room would have to interpret.
 * - L13: the passkey is out-of-band vocabulary. This surface says whether a
 *   passkey rides beside the link (`passkey_required`) and never carries
 *   one — the medium is the sender's choice (a word, a QR, a token), never
 *   the product's.
 * - L11: enforcement is the transcript's, at the seam. A gated room refuses a
 *   peer that arrives without the secret; nothing here can grant entry.
 * - Fail loud: reachability is REPORTED from the deployment's own declared
 *   endpoint, never assumed. Undeclared = 404 naming the key, a group-less
 *   call = 400, never a guessed room or a silently empty link.
 */
@RestController
class CollabLinkController(
    props: XmppTransportProperties? = null,
    /** The deployment's own reachable endpoint (docs/07: a wire fact the operator declares, never invented here). */
    private val publicEndpoint: String = "",
) {
    /** Gated = the deployment's seam config names a secret for this room (the secret itself never leaves the seam). */
    private val gated: (String) -> Boolean = { group -> props?.roomPasskeys?.containsKey(group) == true }

    companion object {
        /**
         * The link's whole grammar (L2): the endpoint, a fragment separator, the room
         * name verbatim. A fragment, not a query — a room name is a MUC localpart and
         * travels unescaped, and nothing downstream treats the link as instructions.
         */
        fun collabLink(endpoint: String, group: String): String = endpoint.trimEnd('/') + "#" + group
    }

    private fun notConfigured(): String =
        "this plane declares no reachable endpoint for collab links — set chorux.collab-link.public-endpoint " +
            "to the address a peer outside this network can dial (docs/07); a link to an address only this " +
            "network can reach would be a silent lie about the open internet"

    @GetMapping("/collab-link")
    fun link(@RequestParam("group", required = false) group: String?): Map<String, Any?> {
        val room = group?.trim().orEmpty()
        if (room.isEmpty()) {
            throw ResponseStatusException(
                HttpStatus.BAD_REQUEST,
                "group is required: a collab link names exactly one room (L2: endpoint + room, nothing else)",
            )
        }
        if (publicEndpoint.isBlank()) throw ResponseStatusException(HttpStatus.NOT_FOUND, notConfigured())
        return mapOf(
            "link" to collabLink(publicEndpoint, room),
            "room" to room,
            "endpoint" to publicEndpoint.trimEnd('/'),
            "reachable" to true,
            "passkey_required" to gated(room),
            "passkey_delivery" to "out of band, by the sender's own medium (L13) — never inside this link",
        )
    }
}

/**
 * chorux.collab-link.* (docs/07): the address a peer OUTSIDE this network dials.
 * A deployment's own wire fact — declared, never invented; blank = the link
 * endpoint answers 404 naming this key rather than lying about reachability.
 */
@ConfigurationProperties("chorux.collab-link")
data class CollabLinkProperties(val publicEndpoint: String = "")

/** Builds the endpoint with the deployment's declared endpoint and the seam config's gate (names only). */
@Configuration
@EnableConfigurationProperties(CollabLinkProperties::class)
class CollabLinkWiring(
    private val link: CollabLinkProperties,
    private val xmpp: XmppTransportProperties,
) {
    @Bean
    fun collabLinkController(): CollabLinkController = CollabLinkController(xmpp, link.publicEndpoint)
}
