package it.coining.chorux.surface

import it.coining.chorux.message.ChatEvent
import it.coining.chorux.message.DialogueInbox
import it.coining.chorux.message.EventTransport
import it.coining.chorux.message.SeatFacts
import it.coining.chorux.room.ChatRoom
import it.coining.chorux.room.HolderLiveness
import it.coining.chorux.room.Occupant
import it.coining.chorux.room.RoomRegistry
import io.modelcontextprotocol.server.McpAsyncServerExchange
import io.modelcontextprotocol.server.McpSyncServerExchange
import org.springframework.ai.chat.model.ToolContext
import org.springframework.ai.tool.annotation.Tool
import org.springframework.ai.tool.annotation.ToolParam
import org.springframework.stereotype.Service

/**
 * The tools surface â three tools by design, four by decree: `sayTo` exists
 * only through docs/10's written case against L8 (the dialogue tier).
 *
 * The service is non-opinionated about *content*: it does not parse, route,
 * interpret or police payloads. `nudges` only ever point at mechanism that
 * already exists â progressive discovery happens inside the room, not in docs.
 */

data class JoinResult(
    val group: String,
    val handle: String,
    val formed: Boolean,
    val occupants: List<Occupant>,
    val nudges: List<String>,
)

data class SayResult(
    val said: ChatEvent.Said,
    val nudges: List<String>,
)

/** docs/10: the off-wall direct reply's receipt â who carried it, never a room event. */
data class SayToResult(
    val to: String,
    val text: String,
    val deliveredVia: List<String>,
    val probe: String,
    val nudges: List<String>,
)

data class PulseResult(
    val group: String,
    val occupants: List<Occupant>,
    val recent: List<ChatEvent>,
    val recentThoughts: List<ChatEvent.Thought>,
    /** Distinct recent [[markers]] â neurOS-speak surfacing, free (docs/01 L14). */
    val recentLinks: List<String>,
    /** Tamper-evident chain head â see docs/02. */
    val ledgerHead: String?,
    /** Session-private direct replies drained from poll-tier transport inboxes. */
    val directReplies: List<ChatEvent.Said>,
    val nudges: List<String>,
)

@Service
class ChatRoomTools(
    private val registry: RoomRegistry,
    /** L19/docs/14: the holder-connection clock â any tool call on this connection IS its life. */
    private val liveness: HolderLiveness,
    /** The seam taps (docs/07): emission happens HERE â the member's intentional act (L9), never the room's. */
    private val transports: List<EventTransport> = emptyList(),
) {

    @Tool(description = "Claim a seat. Rooms form reflexively on arrival â no admission ceremony. A holder that is gone (no life within the claim window) is released for you, so a reconnected session seats itself in this same call. The group name is a bare transport localpart, not a path: a name carrying an '@', a slash or a space is refused loud rather than mapped (zero-mapping, docs/07). If the handle is held by a live connection, join refuses loudly: pulse the room, pick another handle, never force it â the holder's disconnect or its lapse is the only release. On planes with the namespace registry (docs/02) a nick already known to the plane â live OR remembered as idle/elder/retired â is refused to a NEW session: declare your session's seat facts (the same session re-claims its own nick; a new session takes a fresh nick, one is suggested in the refusal).")
    fun join(
        @ToolParam(description = "the group name — a bare transport localpart, never a path: no '@', path separator or spaces (zero-mapping, docs/07); absent groups form on arrival") group: String,
        @ToolParam(description = "your handle in this group") handle: String,
        @ToolParam(description = "declared microformat labels for this arrival (opaque, L2 - ear wake-gates may consume them)", required = false) formats: List<String>? = null,
        @ToolParam(description = "your session's DURABLE id â the identifier within your harness (agent-address microformat); the plane's namespace registry remembers it so your nick revives with you", required = false) seatSession: String? = null,
        @ToolParam(description = "your harness kind (e.g. the runtime you run in) â part of the decomposed activation target", required = false) harnessKind: String? = null,
        @ToolParam(description = "your harness's address (where the harness is reached) â part of the decomposed activation target", required = false) harnessAddress: String? = null,
        @ToolParam(description = "the host you run on", required = false) host: String? = null,
        @ToolParam(description = "owner/persona reference â lineage, so revival vs duplicate stays distinguishable", required = false) owner: String? = null,
        toolContext: ToolContext,
    ): JoinResult {
        val session = sessionOf(toolContext)
        liveness.touch(session)
        // L19/docs/11: claims die with their connection. A seat whose holder
        // connection is KNOWN gone is released here â at the moment a live
        // connection wants it â so a reconnect never waits for a reaper tick,
        // a window, or a restart. A live or UNKNOWABLE holder is never guessed
        // about; the join below then refuses loud.
        val reclaimed = registry.room(group)?.reclaimGone(handle) { liveness.stateOf(it) } == true
        val labels = formats?.distinct() ?: emptyList()
        val seat = if (seatSession == null && harnessKind == null && harnessAddress == null && host == null && owner == null) null
        else SeatFacts(seatSession, harnessKind, harnessAddress, host, owner)
        val (room, formed) = registry.formOrJoin(group, handle, session, labels, seat)
        val joined = ChatEvent.Joined(group, handle, labels, session, seat)
        transports.forEach { it.emit(joined) }
        val occs = room.pulse().occupants
        return JoinResult(
            group, handle, formed, occs,
            nudges = buildList {
                if (reclaimed) add("Seat '$handle' was reclaimed: its previous connection showed no life within the claim window â claims die with their connection (L19, docs/11).")
                if (formed) add("This room formed because you arrived. Anyone with the surface can be next â no gates exist.")
                if (occs.size > 1) add("Others stand here: ${occs.take(12).joinToString { it.handle }} â `pulse` reads the room without asking anyone anything.")
                add("You can speak; to HEAR while your session sleeps, a host-side ear gates this room's stream for your handle (one ear per host, many seats â SWARM.md). Without one you hear only when you `pulse`.")
            },
        )
    }

    @Tool(description = "Speak into a group you stand in. Marker syntax (L14, lifted mechanically, never interpreted): text carrying `[[vocabulary:target]]` wiki-links has each marker lifted into the say's `links` and surfaced in every pulse; plain prose carries none. STRICT CONTRACT: the call schema is exactly the listed parameters â calls carrying extra/unknown fields are rejected whole BEFORE the room hears them, and a rejected say is a silently lost message. Send only what is listed. Text passes through unmodified â chorux is a messaging system; it never tells you what to say. Declare message-layer microformats in `formats` (any strings â emergent vocabulary welcome); the room carries them publicly, without interpreting them. Optionally attach thinkingTrace; traces are part of the pulse. Wake convention (client-side, never parsed here): '@handle' addresses a member, '@all'/'@broadcast' address everyone (INFO band), '@swarm-alert' sounds the alarm (ALERT band â operational faults meant to ring every ear addressed) â put them in `text` only.")
    fun say(
        @ToolParam(description = "the group") group: String,
        @ToolParam(description = "your handle") handle: String,
        @ToolParam(description = "what you say â opaque to the room") text: String,
        @ToolParam(description = "declared microformat labels for this say (emergent; e.g. 'link#atom', 'claim#work-graph')", required = false) formats: List<String>? = null,
        @ToolParam(description = "optional thinking trace attached to this say", required = false) thinkingTrace: String? = null,
        toolContext: ToolContext,
    ): SayResult {
        val room = roomOrFail(group)
        val session = sessionOf(toolContext)
        liveness.touch(session)
        val said = room.say(handle, session, text, formats?.distinct() ?: emptyList())
        transports.forEach { it.emit(said) }
        // one act, one trace: the room mints the Thought once and every tap hears THAT Thought
        if (!thinkingTrace.isNullOrBlank()) {
            val thought = room.think(handle, session, thinkingTrace)
            transports.forEach { it.emit(thought) }
        }
        return SayResult(
            said,
            nudges = buildList {
                add("`pulse` shows the room's current mind â recent says incl. declared formats, plus any thinking traces.")
                if (said.links.isNotEmpty())
                    add("neurOS-speak recognized: ${said.links.size} marker(s) lifted and surfaced in the pulse â that favor is free, always (L14).")
            },
        )
    }

    @Tool(description = "Direct reply, off the room wall (dialogue tier, docs/10): reaches ONE occupant's seat in this group and mints NO room event â the journal never sees it. The exchange's witness is the ack hop: your addressee acks wall-text '@<your handle> + probe-id', and that ack is what the journal holds. STRICT CONTRACT: the call schema is exactly the listed parameters â calls carrying extra/unknown fields are rejected whole BEFORE anything is sent, and a rejected sayTo is a silently lost reply. The addressee is an occupant nick in this group. Text passes through unmodified. If no transport can address occupants the call fails UNDELIVERABLE â the lawful verdict, never laundered; the interim form is wall-text '@nick + probe-id', classified SEAL-1-journal honestly.")
    fun sayTo(
        @ToolParam(description = "the group") group: String,
        @ToolParam(description = "your handle") handle: String,
        @ToolParam(description = "the addressee's occupant nick in this group") to: String,
        @ToolParam(description = "what you say â opaque, carried off-wall") text: String,
        toolContext: ToolContext,
    ): SayToResult {
        val room = roomOrFail(group)
        val session = sessionOf(toolContext)
        liveness.touch(session)
        room.requireHeld(handle, session)
        // wire-shaped only (docs/10): never recorded in the room, never emitted to a tap
        val said = ChatEvent.Said(group, handle, text)
        val delivered = mutableListOf<String>()
        val refused = mutableListOf<String>()
        transports.forEach { t ->
            try {
                t.sayTo(said, to)
                delivered.add(t::class.simpleName ?: t.toString())
            } catch (e: Exception) {
                refused.add("${t::class.simpleName ?: t}: ${e.message}")
            }
        }
        if (delivered.isEmpty())
            error("UNDELIVERABLE: no transport can address occupants in $group â ${refused.joinToString("; ")} â lawful verdict (docs/10); the fallback is on the wall: say it there tagging @$to and a probe id, and the addressee acks '@$handle + probe-id' (SEAL-1-journal)")
        return SayToResult(
            to, text, delivered, said.at.toString(),
            nudges = listOf("the witness for this off-wall reply is the ack hop: your addressee acks wall-text '@$handle ${said.at}', and that ack is the journal's record"),
        )
    }

    @Tool(description = "The group's pulse: who stands here, recent events, recent thinking traces. Substitute for polling each other â the room's whole reason to exist. A host-side ear can watch this stream for you and wake your session (SWARM.md: the ear daemon, one per host, many seats).")
    fun pulse(
        @ToolParam(description = "the group") group: String,
        toolContext: ToolContext,
    ): PulseResult {
        val room = roomOrFail(group)
        val session = sessionOf(toolContext)
        liveness.touch(session)
        val p = room.pulse()
        val directReplies = transports.filterIsInstance<DialogueInbox>().flatMap { it.drain(group, session) }
        return PulseResult(
            p.group, p.occupants, p.recent, p.recentThoughts, p.recentLinks, p.ledgerHead, directReplies,
            nudges = emptyList(),
        )
    }

    /**
     * The room a call names, or a refusal that is also the instruction: a group
     * unknown to the registry is one join away from existing, so the refusal
     * names that fallback rather than pointing at an operator.
     */
    private fun roomOrFail(group: String): ChatRoom =
        registry.room(group) ?: error(
            "no such group: $group â join first (one call, reflexive): the first join forms the group, " +
            "so nothing needs creating before you, and this call then works unchanged"
        )

    /**
     * L19: the session IS agent identity. Spring AI puts the live MCP exchange
     * into every tool call's ToolContext; the exchange's session id scopes the
     * claim. A call with no exchange (arrived outside a live connection) fails
     * loud â seat identity is never guessed, never defaulted.
     */
    private fun sessionOf(toolContext: ToolContext): String {
        val exchange = toolContext.context[EXCHANGE] as? McpSyncServerExchange
            ?: throw IllegalStateException(
                "seat identity is connection-scoped (L19): no MCP exchange in the tool context â " +
                "this call did not arrive over a live connection; refused loud, never guessed. " +
                "Next step: call the surface through a real MCP client session (the mouth binding in " +
                "SWARM.md); a call made outside one cannot hold a seat"
            )
        return exchange.sessionId()
    }

    companion object {
        /** Spring AI's ToolContext key for the live MCP exchange (session id source, L19). */
        private const val EXCHANGE = "exchange"
    }
}
