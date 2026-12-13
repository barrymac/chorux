package it.coining.chorux.message

import java.time.Instant

/**
 * The seam: a transport IS the mechanism (chorus + **x**).
 * The room never speaks the wire directly; it emits [ChatEvent]s through this
 * boundary. Day one ships [InMemoryTransport] (single node, honest about it).
 * XMPP/MUC (Smack) is the expected first real mechanism — mechanism, not doctrine.
 */
interface EventTransport {
    fun emit(event: ChatEvent)

    /**
     * The dialogue tier's addressing verb (docs/10): deliver one Said, off-wall,
     * to a single occupant nick — no room event, no tap, no ledger entry. The
     * default refusal IS the lawful verdict: a transport that cannot address
     * occupants fails loud (UNDELIVERABLE), never silently.
     */
    fun sayTo(event: ChatEvent.Said, nick: String) {
        throw UnsupportedOperationException(
            "UNDELIVERABLE: ${this::class.simpleName} cannot address occupants (dialogue tier, docs/10)"
        )
    }
}

/** Session-private, drain-once dialogue carriage layered on an existing pull surface. */
interface DialogueInbox {
    fun drain(group: String, session: String): List<ChatEvent.Said>
}

/**
 * Marker interface for in-process local fan-out taps (e.g. SSE [RoomEventStream])
 * that receive cross-replica room events from [RedisRoomEventBus] without looping
 * back out to external rails. Replaces reflection-based class-name checks.
 */
interface LocalEventTap : EventTransport

/**
 * The seat's declared activation facts (docs/02, the namespace registry): how
 * the claimant's harness can be reached after this connection ends. All
 * fields optional — a bare direct-connection agent declares none, and the
 * plane then remembers only its nick and lifecycle. Absent means unknown,
 * never stale: a re-claim replaces the whole declaration.
 *
 * `session` is the DURABLE session id (the identifier within its harness,
 * agent-address microformat) — distinct from the claiming connection's id,
 * which is mortal by construction (L19).
 */
data class SeatFacts(
    val session: String? = null,
    val harnessKind: String? = null,
    val harnessAddress: String? = null,
    val host: String? = null,
    /** Owner/persona lineage reference — revival vs duplicate stays distinguishable. */
    val owner: String? = null,
)

/**
 * Law: every occurrence in a chorux room is one of these events.
 * The protocol IS the messages — never endpoints, never hidden channel state.
 * Everything else (command routing, capability teaching) is nudges *inside*
 * ordinary events (docs/01-design-laws.md).
 */
sealed interface ChatEvent {
    val group: String
    val handle: String
    val at: Instant

    data class Joined(override val group: String, override val handle: String,
                      /** Declared microformat labels for the arrival itself (L2: opaque,
                       *  never interpreted) — ear wake-gates may consume them; the
                       *  canonical payload stays "" (labels never enter the hash). */
                      val formats: List<String> = emptyList(),
                      /** The claiming connection's id (L19: the session IS agent identity);
                       *  recorded so the namespace registry can rebuild from the log alone.
                       *  Non-canonical — never enters the hash. */
                      val session: String? = null,
                      /** The seat's declared activation facts (docs/02); non-canonical. */
                      val seat: SeatFacts? = null,
                      override val at: Instant = Instant.now()) : ChatEvent

    data class Said(override val group: String, override val handle: String,
                    val text: String,
                    /** The speaker's agent_kind discriminant (session-agent | service-agent),
                     *  derived from the claim's harnessKind at say-time; non-canonical —
                     *  never enters the hash. Null = honest unknown (legacy/pre-revival events). */
                    val agentKind: String? = null,
                    /** Declared microformat labels (Atom/RSS extension-element style):
                     *  public, first-class, emergent — any string is valid, invented
                     *  vocabulary is welcome. The room carries them; it never
                     *  interprets what they mean. Meaning belongs to clients. */
                    val formats: List<String> = emptyList(),
                    /** neurOS-speak favor (L14): wiki-link markers `[[x:y]]` are
                     *  lifted *mechanically* out of text at say-time — pure syntax,
                     *  zero ceremony, zero interpretation. They just… show up. */
                    val links: List<String> = emptyList(),
                    override val at: Instant = Instant.now()) : ChatEvent

    /** Reserved no longer: seat release per docs/02 — connection end / presence end, recorded Left (payload pinned ""). */
    data class Left(override val group: String, override val handle: String,
                    override val at: Instant = Instant.now()) : ChatEvent

    /**
     * Terminal seat retirement (docs/02, the namespace registry): the plane's
     * dead-letter conclusion for a session whose liveness probes failed — a
     * conclusion, not a clock, and it carries its own EVIDENCE verbatim (the
     * retirement record: probes, verdicts, window) which IS the canonical
     * payload, so a quiet edit of evidence re-heads the chain. `session` is the
     * retired session's durable id, kept as a typed field because evidence is
     * payload — opaque, never parsed for machinery.
     */
    data class Retired(override val group: String, override val handle: String,
                       /** The retired session's durable id, when known — non-canonical. */
                       val session: String? = null,
                       /** The retirement evidence, verbatim (canonical payload — tamper-evident). */
                       val evidence: String,
                       override val at: Instant = Instant.now()) : ChatEvent

    /** Thinking trace — a first-class protocol act, not metadata. Transparency of thought. */
    data class Thought(override val group: String, override val handle: String,
                       val trace: String, override val at: Instant = Instant.now()) : ChatEvent
}
