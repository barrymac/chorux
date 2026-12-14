package it.coining.chorux.room

import it.coining.chorux.message.ChatEvent
import java.time.Instant

/** Who is standing in the room. Transport fact only — no roles, no status doctrine. */
data class Occupant(val handle: String, val joinedAt: Instant, val formats: List<String> = emptyList(), val seatSession: String? = null, val agentKind: String? = null)

/**
 * C3 — the pulse views: bounded windows over the room's realized state.
 * Says 50 (presence-churn protected: Said/Thought/Retired fill up to 50 first;
 * remaining slots take newest Joined/Left, merged in chronological order —
 * docs/02), thoughts 25, links last-50-raw-then-DISTINCT (distinctness of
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

internal data class SequencedEvent(val seq: Long, val event: ChatEvent)

internal object PulseViews {
    const val SAYS_WINDOW = 50
    const val THOUGHTS_WINDOW = 25
    const val LINKS_WINDOW = 50

    fun isPresenceChurn(e: ChatEvent): Boolean = e is ChatEvent.Joined || e is ChatEvent.Left

    /**
     * Build the churn-protected `recent` window (docs/02): content events
     * (`Said`, `Thought`, `Retired`) have priority up to [windowSize], and any
     * remaining slots are filled with the most recent presence events
     * (`Joined`, `Left`), merged back in exact chronological sequence order.
     */
    fun assemble(
        group: String,
        occupants: List<Occupant>,
        presenceHistory: ArrayDeque<SequencedEvent>,
        contentHistory: ArrayDeque<SequencedEvent>,
        thoughts: ArrayDeque<ChatEvent.Thought>,
        links: ArrayDeque<String>,
        head: String?,
        windowSize: Int = SAYS_WINDOW,
    ): Pulse {
        val cap = windowSize.coerceAtLeast(0)
        val contentSlice = contentHistory.takeLast(cap)
        val remaining = (cap - contentSlice.size).coerceAtLeast(0)
        val presenceSlice = if (remaining > 0) presenceHistory.takeLast(remaining) else emptyList()
        val merged = mergeBySeq(contentSlice, presenceSlice)
        return Pulse(
            group = group,
            occupants = occupants,
            recent = merged,
            recentThoughts = thoughts.takeLast(THOUGHTS_WINDOW),
            recentLinks = links.takeLast(LINKS_WINDOW).distinct(),
            ledgerHead = head,
        )
    }

    private fun mergeBySeq(a: List<SequencedEvent>, b: List<SequencedEvent>): List<ChatEvent> {
        if (b.isEmpty()) return a.map { it.event }
        if (a.isEmpty()) return b.map { it.event }
        val out = ArrayList<ChatEvent>(a.size + b.size)
        var i = 0
        var j = 0
        while (i < a.size && j < b.size) {
            if (a[i].seq <= b[j].seq) {
                out.add(a[i++].event)
            } else {
                out.add(b[j++].event)
            }
        }
        while (i < a.size) out.add(a[i++].event)
        while (j < b.size) out.add(b[j++].event)
        return out
    }
}
