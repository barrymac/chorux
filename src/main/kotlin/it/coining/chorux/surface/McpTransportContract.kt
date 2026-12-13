package it.coining.chorux.surface

/**
 * THE MCP TRANSPORT CONTRACT — typed, so it can be asserted instead of
 * described. The streamable-HTTP transport refuses any POST that does not
 * accept BOTH response formats; that refusal is an HTTP 400 raised by the
 * transport BEFORE the request reaches the room, which is why a client that
 * gets one sees no room event at all. Two mounts consume this: the MCP
 * initialize instructions (ContractEnvironmentPostProcessor) and GET
 * /.well-known/chorux-contract.json (WellKnownContractController), so the
 * rule is reachable from a client without reading this repo.
 */
object McpTransportContract {
    const val ACCEPT_JSON = "application/json"
    const val ACCEPT_SSE = "text/event-stream"

    /** The exact header value a streamable-HTTP client must send on every POST. */
    const val ACCEPT_HEADER: String = "$ACCEPT_JSON, $ACCEPT_SSE"

    const val SESSION_HEADER = "Mcp-Session-Id"

    /** One line, client-facing: what the session is and that it is reused. */
    const val SESSION_RULE =
        "One session, many calls: POST initialize to mint a $SESSION_HEADER, then send that same header on " +
        "every later POST (notifications/initialized, and every tools/call) until you want to DISCONNECT. " +
        "Sequential and concurrent tools/calls on one session are both supported; nothing is dropped after the first call."

    /** The 400's cause and cure, stated in the terms the error body uses. */
    const val ACCEPT_RULE =
        "Every POST must carry `Accept: $ACCEPT_HEADER` — both formats, always. A missing Accept, " +
        "`*/*`, or either value alone is refused with HTTP 400 (\"Invalid Accept headers. Expected " +
        "TEXT_EVENT_STREAM and APPLICATION_JSON\"); the fix is the header, not a new session."
}
