package it.coining.chorux.room

import it.coining.chorux.message.ChatEvent
import it.coining.chorux.message.SeatFacts
import java.time.Instant
import java.util.concurrent.ConcurrentHashMap

/**
 * It's just a chat room. And like any honest chat room it is *content-agnostic*:
 * payloads pass through unmodified, uninterpreted, unpoliced. Meaning lives in
 * clients and harnesses — never here.
 *
 * Reliability shape: bounded history, no fan-out machinery, no blocking under
 * load, state that is explicitly single-node and says so. Everything extra gets
 * refused loudly, never silently absorbed.
 *
 * Observability is events-first and attaches OUTBOARD (L16): the event stream
 * and the hash-chain ledger are the series source — no metrics dialect lives
 * in the room, and logs carry failures only.
 */
class ChatRoom @JvmOverloads constructor(
    val group: String,
    private val historyLimit: Int,
    private val journal: LedgerStore? = null,
    /** The plane's namespace registry (docs/02), fed AFTER the journal append:
     *  the log is the truth, the registry is a cache that follows it. Null =
     *  this deployment runs without the remembered namespace. */
    private val namespace: NamespaceRegistry? = null,
    private val redisStore: PlaneRedisStore? = null,
) {
    /** Seat facts (C1): claims + occupancy, connection-scoped (L19). */
    private val seats = SeatClaims(group, redisStore)
    private val history = ArrayDeque<ChatEvent>()
    private val thoughts = ArrayDeque<ChatEvent.Thought>()
    private val links = ArrayDeque<String>()

    /**
     * The chain (C4). Declared BEFORE the journal-replay init block —
     * Kotlin runs properties and init blocks in declaration order — so the
     * replayed head is born inside EventChain's constructor and nothing can
     * wipe it afterwards (the old ledgerHead `= null` trap, retired).
     */
    private val chain = EventChain()

    init {
        // the persistence tooth: replay the verified journal BEFORE the room
        // takes its first live act — occupants are live facts and never
        // replayed (L19); sealed history and the chain head survive restarts
        journal?.let { j ->
            val head = j.replayTail(historyLimit) { e ->
                history.addLast(e)
                if (history.size > historyLimit) history.removeFirst()
                if (e is ChatEvent.Said) {
                    for (link in e.links) {
                        links.addLast(link)
                        if (links.size > historyLimit) links.removeFirst()
                    }
                }
                if (e is ChatEvent.Thought) {
                    thoughts.addLast(e)
                    if (thoughts.size > historyLimit) thoughts.removeFirst()
                }
            }
            chain.adoptReplayedHead(head)
        }
    }

    /**
     * Claim a seat. L1, ordinary MUC nick exclusivity: ONE live claim per
     * handle — a second claim while the first is live is refused loud. The
     * holder's connection end releases it (docs/02: Left is seat release);
     * no tokens, no admission ceremony, no lease machinery. Re-claim by the
     * same session is idempotent — reconnects are not double-joins.
     * Seat facts live in SeatClaims (C1); the room records the Joined event
     * carrying the claiming connection's id and the seat's declared facts
     * (docs/02: the namespace registry rebuilds from the log alone).
     */
    @Synchronized
    @JvmOverloads
    fun join(handle: String, session: String, formats: List<String> = emptyList(), seat: SeatFacts? = null): Occupant {
        val (occupant, firstClaim) = seats.join(handle, session, formats, seat?.session, seat?.harnessKind)
        if (firstClaim) record(ChatEvent.Joined(group, handle, formats, session, seat))
        return occupant
    }

    /** Say exactly what [handle] said. The room never edits it, never parses it. */
    @Synchronized
    @JvmOverloads
    fun say(handle: String, session: String, text: String, formats: List<String> = emptyList()): ChatEvent.Said {
        requireHeld(handle, session)
        return ChatEvent.Said(group, handle, text, seats.agentKindOf(handle), formats, MarkerLift.markupsOf(text)).also(::record)
    }

    /** Attach a thinking trace. Always optional, always first-class in the pulse. */
    @Synchronized
    fun think(handle: String, session: String, trace: String): ChatEvent.Thought {
        requireHeld(handle, session)
        return ChatEvent.Thought(group, handle, trace).also { t ->
            record(t); thoughts.addLast(t); trim(thoughts, historyLimit)
        }
    }

    @Synchronized
    fun pulse(): Pulse =
        PulseViews.assemble(group, seats.occupantsList(), history, thoughts, links, chain.head)

    /** Say-as-held (L19): a connection may speak only as a handle its connection holds. */
    fun requireHeld(handle: String, session: String) = seats.requireHeld(handle, session)

    /** Resolve a live occupant to the connection that holds its claim (L19). */
    @Synchronized
    fun sessionFor(handle: String): String? = seats.sessionFor(handle)

    /**
     * Connection end is a seat fact (docs/02: Left is seat release): every
     * handle this connection held is released and recorded Left — tamper-evident
     * attribution (L10), never admission control. Idempotent: a connection that
     * held nothing releases nothing.
     */
    @Synchronized
    fun release(session: String): List<String> =
        seats.releaseBySession(session).onEach { record(ChatEvent.Left(group, it)) }

    /** One seat's presence end (the rail mirror): releases only if this connection holds the handle. */
    @Synchronized
    fun release(handle: String, session: String): Boolean {
        val released = seats.releaseByHandle(handle, session)
        if (released) record(ChatEvent.Left(group, handle))
        return released
    }

    /**
     * Terminal seat retirement (docs/02, the namespace registry): records the
     * plane's dead-letter conclusion WITH its evidence — a conclusion, not a
     * clock. Retirement of a LIVE claim is a contradiction and refuses loud:
     * the claim ends first (its connection's release), then the conclusion
     * stands on its own. The registry derives the tombstone from this event.
     */
    @Synchronized
    @JvmOverloads
    fun retire(handle: String, evidence: String, session: String? = null): ChatEvent.Retired {
        check(seats.sessionFor(handle) == null) {
            "cannot retire '$handle' in '$group': its claim is still held — a retirement is a dead-letter " +
            "conclusion about a session whose claim already ended; release the claim first (its connection's " +
            "end is the release, docs/02), then retire it with evidence"
        }
        return ChatEvent.Retired(group, handle, session, evidence).also(::record)
    }

    /**
     * Claim-time reap (docs/11 "No moshpits", L19): a claim dies with its
     * connection. When a live connection asks for a handle whose holder is
     * KNOWN gone — no life within the claim window — the holder's claim is
     * released here, through the same release path (one `Left`), so the
     * newcomer seats itself in this same call: no reaper tick, no window, no
     * restart. A holder that is LIVE, or whose connection state is UNKNOWABLE,
     * is never reaped on a guess — the join that follows refuses loud.
     *
     * @return whether a lapsed holder's claim was released.
     */
    @Synchronized
    fun reclaimGone(handle: String, connections: (String) -> ConnectionState): Boolean {
        val holder = seats.sessionFor(handle) ?: return false
        if (connections(holder) != ConnectionState.GONE) return false
        return release(handle, holder)
    }

    @Synchronized
    internal fun applyRemoteEvent(e: ChatEvent, head: String?) {
        chain.syncHead(head)
        history.addLast(e); trim(history, historyLimit)
        if (e is ChatEvent.Said) {
            e.links.forEach { links.addLast(it) }
            trim(links, historyLimit)
        }
        if (e is ChatEvent.Thought) {
            thoughts.addLast(e); trim(thoughts, historyLimit)
        }
    }

    private fun canonicalOf(e: ChatEvent): String = EventChain.canonicalOf(e)

    private fun record(e: ChatEvent) {
        val canonical = canonicalOf(e)
        if (journal != null) {
            val head = journal.appendChained(e, chain.head, canonical, EventChain::computeNextHead)
            chain.syncHead(head)
        } else {
            chain.rehead(e)
        }
        // the log is sealed — the namespace cache follows it (docs/02); the
        // room's replay init never feeds the registry: the rebuild at boot
        // already re-derived the sealed history, so live acts are the only feed
        namespace?.derive(e)
        history.addLast(e); trim(history, historyLimit)
        if (e is ChatEvent.Said) e.links.forEach { links.addLast(it) }
        trim(links, historyLimit)
    }
    private fun <T> trim(d: ArrayDeque<T>, cap: Int) { while (d.size > cap) d.removeFirst() }
}
