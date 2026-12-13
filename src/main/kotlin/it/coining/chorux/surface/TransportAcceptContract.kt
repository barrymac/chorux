package it.coining.chorux.surface

import org.springframework.http.HttpHeaders
import org.springframework.http.MediaType

/**
 * The strict Accept rule of the streamable transport, stated once so the
 * refusal can be legible. The transport's own test is exact MediaType
 * membership — no wildcard, no subtype glob, no quality negotiation — so a
 * wildcard or a single-format header is refused; only a header stating BOTH
 * formats is accepted. Pinned on the wire by TransportAcceptContractTest and
 * TransportSessionTest.
 */
object TransportAcceptContract {

    /** @return null when the header satisfies the transport, else the refusal message. */
    fun strictAcceptOf(headers: HttpHeaders): String? {
        val accepted = headers.accept
        val ok = accepted.contains(MediaType.APPLICATION_JSON) && accepted.contains(MediaType.TEXT_EVENT_STREAM)
        return if (ok) null else refusalMessage(headers)
    }

    /** The message a client can act on: what they sent, what to send instead. */
    fun refusalMessage(headers: HttpHeaders): String =
        "Invalid Accept headers: the streamable transport requires BOTH ${MediaType.APPLICATION_JSON_VALUE} and " +
            "${MediaType.TEXT_EVENT_STREAM_VALUE} on every POST (sent: ${headers[HttpHeaders.ACCEPT] ?: "<none>"}). " +
            "Send `Accept: ${McpTransportContract.ACCEPT_HEADER}`; this refusal happens before the room hears the call, " +
            "so a new session will not help."
}
