package it.coining.chorux.room

import it.coining.chorux.message.ChatEvent
import java.time.Instant

/** Who is standing in the room. Transport fact only — no roles, no status doctrine. */
data class Occupant(val handle: String, val joinedAt: Instant, val formats: List<String> = emptyList(), val seatSession: String? = null, val agentKind: String? = null)

/**
 * C3 — the pulse views: bounded windows over the room's realized state.
 * Says 50, thoughts 25, links last-50-raw-then-DISTINCT (distinctness of
 * window: a link whose only occurrences scroll out of the raw window
 * vanishes — the characterization rack pins the edge). The head rides
 * through untouched (L10).
 */
data class Pulse(
    val group: String,
    val occupants: List<Occupant>,
    val recent: List<ChatEvent>,
    val recentThoughts: List<ChatEvent.Thought>,
    /** Distinct recent [[markers]] lifted from says — neurOS-speak surfaces free (L14). */
    val recentLinks: List<String>,
    /** SHA-256 head of the event hash chain — tamper-evident, censorship-resistant by construction. */
    val ledgerHead: String?,
)

internal object PulseViews {
    const val SAYS_WINDOW = 50
    const val THOUGHTS_WINDOW = 25
    const val LINKS_WINDOW = 50

    fun assemble(
        group: String,
        occupants: List<Occupant>,
        history: ArrayDeque<ChatEvent>,
        thoughts: ArrayDeque<ChatEvent.Thought>,
        links: ArrayDeque<String>,
        head: String?,
    ): Pulse = Pulse(
        group = group,
        occupants = occupants,
        recent = history.takeLast(SAYS_WINDOW),
        recentThoughts = thoughts.takeLast(THOUGHTS_WINDOW),
        recentLinks = links.takeLast(LINKS_WINDOW).distinct(),
        ledgerHead = head,
    )
}
