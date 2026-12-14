package it.coining.chorux.room

import it.coining.chorux.message.ChatEvent
import it.coining.chorux.message.SeatFacts
import java.time.Instant

/**
 * It's just a chat room. And like any honest chat room it is *content-agnostic*:
 * payloads pass through unmodified, uninterpreted, unpoliced. Meaning lives in
 * clients and harnesses — never here.
 *
 * Reliability shape: bounded history, no fan-out machinery, no blocking under
 * load, state that is explicitly single-node (or Redis-backed HA when wired) and
 * says so. Everything extra gets refused loudly, never silently absorbed.
 *
 * Observability is events-first and attaches OUTBOARD (L16): the event stream
 * and the hash-chain ledger are the series source — no metrics dialect lives
 * in the room, and logs carry failures only.
 */
class ChatRoom @JvmOverloads constructor(
    val group: String,
    private val historyLimit: Int,
    private val journal: LedgerStore? = null,
    /** The plane's namespace registry (docs/02), fed AFTER the journal append
     *  and OUTSIDE the room's monitor: the log is the truth, the registry is a
     *  cache that follows it. Null = this deployment runs without the remembered namespace. */
    private val namespace: NamespaceRegistry? = null,
    private val redisStore: PlaneRedisStore? = null,
) {
    /** Seat facts (C1): claims + occupancy, connection-scoped (L19). */
    private val seats = SeatClaims(group, redisStore)
    private val presenceHistory = ArrayDeque<SequencedEvent>()
    private val contentHistory = ArrayDeque<SequencedEvent>()
    private val thoughts = ArrayDeque<ChatEvent.Thought>()
    private val links = ArrayDeque<String>()
    private var nextSeq: Long = 0L
    private var lastEventAtCache: Instant? = null
    private var lastAppliedIdx: Long = 0L

    /**
     * The chain (C4). Declared BEFORE the journal-replay init block —
     * Kotlin runs properties and init blocks in declaration order — so the
     * replayed head is born inside EventChain's constructor and nothing can
     * wipe it afterwards.
     */
    private val chain = EventChain()

    init {
        journal?.let { j ->
            val replayed = j.replayTailIndexed(historyLimit) { e ->
                appendLocalEvent(e)
            }
            chain.adoptReplayedHead(replayed.head)
            lastAppliedIdx = replayed.lastIndex
        }
    }

    /**
     * Claim a seat. L1, ordinary MUC nick exclusivity: ONE live claim per
     * handle — a second claim while the first is live is refused loud.
     */
    @JvmOverloads
    fun join(handle: String, session: String, formats: List<String> = emptyList(), seat: SeatFacts? = null): Occupant =
        joinWithEvent(handle, session, formats, seat).first

    internal fun joinWithEvent(
        handle: String,
        session: String,
        formats: List<String> = emptyList(),
        seat: SeatFacts? = null,
    ): Pair<Occupant, ChatEvent.Joined?> {
        val result: Pair<Occupant, ChatEvent.Joined?> = synchronized(this) {
            val (occupant, firstClaim) = seats.join(handle, session, formats, seat?.session, seat?.harnessKind)
            if (firstClaim) {
                val joined = ChatEvent.Joined(group, handle, formats, session, seat)
                try {
                    recordLocked(joined)
                } catch (t: Throwable) {
                    // Compensate claim if ledger sealing failed so claims and ledger never diverge
                    runCatching { seats.releaseByHandle(handle, session) }
                    throw t
                }
                occupant to joined
            } else {
                occupant to null
            }
        }
        // Derive outside the room monitor so namespace Redis latency/sweeps never block room ops
        result.second?.let { namespace?.derive(it) }
        return result
    }

    /** Say exactly what [handle] said. The room never edits it, never parses it. */
    @JvmOverloads
    fun say(handle: String, session: String, text: String, formats: List<String> = emptyList()): ChatEvent.Said {
        val said = synchronized(this) {
            requireHeld(handle, session)
            ChatEvent.Said(group, handle, text, seats.agentKindOf(handle), formats, MarkerLift.markupsOf(text))
                .also(::recordLocked)
        }
        namespace?.derive(said)
        return said
    }

    /** Attach a thinking trace. Always optional, always first-class in the pulse. */
    fun think(handle: String, session: String, trace: String): ChatEvent.Thought {
        val thought = synchronized(this) {
            requireHeld(handle, session)
            ChatEvent.Thought(group, handle, trace).also(::recordLocked)
        }
        namespace?.derive(thought)
        return thought
    }

    @Synchronized
    fun pulse(): Pulse = PulseViews.assemble(
        group = group,
        occupants = seats.occupantsList(),
        presenceHistory = presenceHistory,
        contentHistory = contentHistory,
        thoughts = thoughts,
        links = links,
        head = chain.head,
        windowSize = minOf(PulseViews.SAYS_WINDOW, historyLimit),
    )

    /** Say-as-held (L19): a connection may speak only as a handle its connection holds. */
    @Synchronized
    fun requireHeld(handle: String, session: String) = seats.requireHeld(handle, session)

    /** Resolve a live occupant to the connection that holds its claim (L19). */
    @Synchronized
    fun sessionFor(handle: String): String? = seats.sessionFor(handle)

    /** Connection end is a seat fact (docs/02: Left is seat release). */
    fun release(session: String): List<String> = releaseWithEvents(session).map { it.handle }

    internal fun releaseWithEvents(session: String): List<ChatEvent.Left> {
        val events = synchronized(this) {
            val priors = seats.releaseBySessionReturningPrior(session)
            sealReleasedPriorsLocked(priors)
        }
        events.forEach { namespace?.derive(it) }
        return events
    }

    internal fun releaseIfLapsedWithEvents(session: String, livenessKey: String, cutMs: Long): List<ChatEvent.Left> {
        val events = synchronized(this) {
            val priors = seats.releaseBySessionIfLapsedReturningPrior(session, livenessKey, cutMs)
            sealReleasedPriorsLocked(priors)
        }
        events.forEach { namespace?.derive(it) }
        return events
    }

    /** One seat's presence end (the rail mirror): releases only if this connection holds the handle. */
    fun release(handle: String, session: String): Boolean = releaseWithEvent(handle, session) != null

    internal fun releaseWithEvent(handle: String, session: String): ChatEvent.Left? {
        val left = synchronized(this) {
            val prior = seats.releaseByHandleReturningPrior(handle, session) ?: return null
            val ev = ChatEvent.Left(group, handle)
            try {
                recordLocked(ev)
            } catch (t: Throwable) {
                runCatching { seats.restoreIfAbsent(prior) }
                throw t
            }
            ev
        }
        namespace?.derive(left)
        return left
    }

    /** Terminal seat retirement (docs/02, the namespace registry). */
    @JvmOverloads
    fun retire(handle: String, evidence: String, session: String? = null): ChatEvent.Retired {
        val retired = synchronized(this) {
            check(seats.sessionFor(handle) == null) {
                "cannot retire '$handle' in '$group': its claim is still held — a retirement is a dead-letter " +
                "conclusion about a session whose claim already ended; release the claim first (its connection's " +
                "end is the release, docs/02), then retire it with evidence"
            }
            ChatEvent.Retired(group, handle, session, evidence).also(::recordLocked)
        }
        namespace?.derive(retired)
        return retired
    }

    /** Claim-time reap (docs/11 "No moshpits", L19): release a holder known GONE. */
    fun reclaimGone(handle: String, connections: (String) -> ConnectionState): Boolean =
        reclaimGoneWithEvent(handle, connections) != null

    internal fun reclaimGoneWithEvent(handle: String, connections: (String) -> ConnectionState): ChatEvent.Left? {
        val holder = sessionFor(handle) ?: return null
        if (connections(holder) != ConnectionState.GONE) return null
        return releaseWithEvent(handle, holder)
    }

    @Synchronized
    internal fun applyRemoteEvent(e: ChatEvent, head: String?, idx: Long? = null): List<ChatEvent> {
        if (idx != null) {
            if (idx <= lastAppliedIdx) return emptyList()
            if (idx == lastAppliedIdx + 1L) {
                chain.syncHead(head)
                appendLocalEvent(e)
                lastAppliedIdx = idx
                return listOf(e)
            }
            // Gap detected (idx > lastAppliedIdx + 1): catch up in exact ledger order via LRANGE
            return catchUpFromLedgerLocked()
        }
        // Legacy envelope without idx: deduplicate by chain head
        if (head != null && head == chain.head) return emptyList()
        chain.syncHead(head)
        appendLocalEvent(e)
        return listOf(e)
    }

    /** Catch up any missed entries strictly after [lastAppliedIdx] via Redis LRANGE. */
    @Synchronized
    internal fun catchUpFromLedger(): List<ChatEvent> = catchUpFromLedgerLocked()

    @Synchronized
    internal fun occupantCount(): Int = seats.occupantsCount()

    @Synchronized
    internal fun lastEventAt(): Instant? = lastEventAtCache

    private fun catchUpFromLedgerLocked(): List<ChatEvent> {
        val j = journal ?: return emptyList()
        val entries = j.readRangeAfter(lastAppliedIdx)
        if (entries.isEmpty()) return emptyList()
        val applied = ArrayList<ChatEvent>(entries.size)
        for (entry in entries) {
            if (entry.index <= lastAppliedIdx) continue
            chain.syncHead(entry.head)
            appendLocalEvent(entry.event)
            lastAppliedIdx = entry.index
            applied.add(entry.event)
        }
        return applied
    }

    private fun sealReleasedPriorsLocked(priors: List<SeatClaims.StoredClaim>): List<ChatEvent.Left> {
        if (priors.isEmpty()) return emptyList()
        val sealed = ArrayList<ChatEvent.Left>(priors.size)
        for (i in priors.indices) {
            val left = ChatEvent.Left(group, priors[i].occupant.handle)
            try {
                recordLocked(left)
                sealed.add(left)
            } catch (t: Throwable) {
                // Compensate unsealed claims so Redis/local claims stay aligned with ledger
                for (k in i until priors.size) {
                    runCatching { seats.restoreIfAbsent(priors[k]) }
                }
                throw t
            }
        }
        return sealed
    }

    private fun recordLocked(e: ChatEvent) {
        val canonical = EventChain.canonicalOf(e)
        if (journal != null) {
            val sealed = journal.appendChainedIndexed(e, chain.head, canonical, EventChain::computeNextHead)
            val idx = sealed.index
            if (idx != null) {
                if (idx > lastAppliedIdx + 1L) {
                    // Intervening remote events landed in Redis before ours; apply them first so order never diverges
                    val missed = journal.readRangeAfter(lastAppliedIdx)
                    for (entry in missed) {
                        if (entry.index in (lastAppliedIdx + 1L) until idx) {
                            chain.syncHead(entry.head)
                            appendLocalEvent(entry.event)
                            lastAppliedIdx = entry.index
                        }
                    }
                }
                lastAppliedIdx = idx
            }
            chain.syncHead(sealed.head)
        } else {
            chain.rehead(e)
        }
        appendLocalEvent(e)
    }

    private fun appendLocalEvent(e: ChatEvent) {
        val seq = ++nextSeq
        val wrapped = SequencedEvent(seq, e)
        if (PulseViews.isPresenceChurn(e)) {
            presenceHistory.addLast(wrapped)
            trim(presenceHistory, historyLimit)
        } else {
            contentHistory.addLast(wrapped)
            trim(contentHistory, historyLimit)
        }
        lastEventAtCache = e.at
        if (e is ChatEvent.Said) {
            e.links.forEach { links.addLast(it) }
            trim(links, historyLimit)
        }
        if (e is ChatEvent.Thought) {
            thoughts.addLast(e)
            trim(thoughts, historyLimit)
        }
    }

    private fun <T> trim(d: ArrayDeque<T>, cap: Int) { while (d.size > cap) d.removeFirst() }
}
