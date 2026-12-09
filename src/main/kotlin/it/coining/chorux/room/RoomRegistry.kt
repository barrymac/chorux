package it.coining.chorux.room

import it.coining.chorux.message.SeatFacts
import org.jxmpp.jid.impl.JidCreate
import org.springframework.beans.factory.annotation.Value
import org.springframework.stereotype.Component
import java.nio.file.Files
import java.nio.file.Path
import java.time.Instant
import java.util.concurrent.ConcurrentHashMap

/**
 * Rooms are formed reflexively: the first join creates the group. Group
 * formation is cheap on purpose — that is the adoption law, and it dissolves
 * the whole admission-control/reaper era on its own.
 */

/** One live room's read-only projection — the shape of `GET /rooms` (L8: data, never a fifth tool). */
data class RoomSummary(
    val group: String,
    /** Live seat claims (L19): seats standing in the room right now. */
    val occupantCount: Int,
    /** The newest event's time as the room has recorded it; null only if the room remembers no event. */
    val lastEventAt: Instant?,
)

@Component
class RoomRegistry @org.springframework.beans.factory.annotation.Autowired constructor(
    @Value("\${chorux.history-limit}") private val historyLimit: Int,
    @Value("\${chorux.ledger.dir:}") private val ledgerDir: String = "",
    /** The plane's namespace registry (docs/02): optional by deployment — absent
     *  means no remembered namespace and no plane-wide duplicate law (the
     *  per-room L1 refusal stands alone, as it always has). */
    private val namespace: NamespaceRegistry? = null,
    private val redisStore: PlaneRedisStore? = null,
    env: org.springframework.core.env.Environment? = null,
) {
    private val rooms = ConcurrentHashMap<String, ChatRoom>()
    val nodeId: String = java.util.UUID.randomUUID().toString()
    val ledgerBackend: String = (env?.getProperty("chorux.ledger.backend")?.trim()?.lowercase()
        ?.takeIf { it.isNotEmpty() } ?: "file")
    private val useRedisLedger: Boolean = ledgerBackend == "redis"

    constructor(historyLimit: Int, ledgerDir: String, namespace: NamespaceRegistry?) :
        this(historyLimit, ledgerDir, namespace, null, null)

    constructor(historyLimit: Int) : this(historyLimit, "", null, null, null)

    init {
        require(ledgerBackend == "file" || ledgerBackend == "redis") {
            "chorux.ledger.backend '$ledgerBackend': want 'file' or 'redis' (L11 fail-loud)"
        }
        if (useRedisLedger) {
            require(redisStore != null) {
                "chorux.ledger.backend=redis requires chorux.namespace.enabled=true and a configured plane Redis store (L11 fail-loud)"
            }
        }
    }

    /**
     * The single start-of-life reading of the journal stance (L11, fail loud):
     * blank — where blank means unset OR the empty placeholder expansion that
     * yml interpolation hands a `@Value("\${chorux.ledger.dir:}")` — is the
     * declared in-memory stance; any other value is a directory the registry
     * commits to for the life of the process.
     *
     * A configured path is resolved HERE, once, so no room can silently
     * re-decide the stance; creating it (and refusing loudly when it cannot be
     * created) belongs to [LedgerJournal.open], which owns the journal's own
     * IO contract.
     */
    companion object {
        fun resolveJournalDir(configured: String): Path? {
            if (configured.isBlank()) return null
            return try {
                Path.of(configured)
            } catch (e: Exception) {
                throw IllegalStateException(
                    "chorux.ledger.dir '$configured': not a usable path (${e.message}) — " +
                        "durability is configured, refusing to start on a stance it cannot honour (L11)",
                    e
                )
            }
        }
    }

    /** @return the room and whether this call formed it. */
    @JvmOverloads
    fun formOrJoin(
        group: String,
        handle: String,
        session: String,
        formats: List<String> = emptyList(),
        seat: SeatFacts? = null,
    ): Pair<ChatRoom, Boolean> {
        requireLegalLocalpart(group)
        // the plane's duplicate law (docs/02): a nick known to the plane — live
        // OR remembered — refuses a NEW session; the same session re-claims
        // (a revival). Checked before the room is touched so a refusal forms
        // nothing and releases nothing.
        namespace?.requireClaimable(handle, seat?.session ?: session)
        val formed = !rooms.containsKey(group) && !(useRedisLedger && RedisLedgerStore.hasRoom(redisStore!!.plane, group, redisStore.pool))
        val room = openOrGetRoom(group)
        room.join(handle, session, formats, seat)
        return room to formed
    }

    private fun openOrGetRoom(group: String): ChatRoom =
        rooms.computeIfAbsent(group) {
            val sharedClaims = if (useRedisLedger) redisStore else null
            ChatRoom(group, historyLimit, journalFor(group), namespace, sharedClaims)
        }

    fun applyRemoteEvent(group: String, event: it.coining.chorux.message.ChatEvent, head: String?) {
        if (!isLegalLocalpart(group)) return
        openOrGetRoom(group).applyRemoteEvent(event, head)
    }

    /**
     * Terminal seat retirement (docs/02): the plane's dead-letter conclusion,
     * recorded in the named room with its evidence. The room must exist — a
     * retirement without a room is a conclusion about nothing and refuses loud.
     */
    fun retire(group: String, handle: String, evidence: String, session: String? = null): ChatRoom {
        val room = room(group) ?: error(
            "no such group: $group — a retirement names a room the seat lived in; " +
            "join first forms any room, this one never formed"
        )
        room.retire(handle, evidence, session)
        return room
    }

    /**
     * Connection end (docs/02: Left is seat release): every seat this
     * connection holds, in every room, is released — group -> released handles.
     */
    fun release(session: String): Map<String, List<String>> =
        rooms.values.associate { it.group to it.release(session) }.filterValues { it.isNotEmpty() }

    /** One seat's presence end (the rail mirror): releases only if this connection holds the handle. */
    fun release(group: String, handle: String, session: String): Boolean =
        room(group)?.release(handle, session) ?: false

    /**
     * The journal directory, resolved ONCE at start-of-life.
     *
     * An unset `chorux.ledger.dir` yields the literal string `""` through the
     * yml placeholder (`${CHORUX_LEDGER_DIR:}`) — blank. Reading that as "no
     * durability" was the defect: the shipped contract says blank = honest
     * in-memory, so the directory must be resolved HERE, once, and the
     * decision thrown away before a room forms.
     *
     * `""` and unset are the SAME absence and take the same stance. A path
     * that is set but cannot be used is NOT an absence: startup refuses loud
     * (L11) rather than forming rooms that write nothing and losing a thread
     * pre-commit — the loss class this class exists to cure.
     */
    private val journalDir: Path? = resolveJournalDir(ledgerDir)
    private val warmed = java.util.concurrent.CompletableFuture<Unit>()

    init {
        warmRoomsAsync()
    }

    /** Block until the background warm-load finishes (bounded); for tests and operators. */
    fun awaitWarmed(timeout: java.time.Duration = java.time.Duration.ofSeconds(60)) {
        warmed.get(timeout.toMillis(), java.util.concurrent.TimeUnit.MILLISECONDS)
    }

    /** True once the background warm-load completed without error; readiness gates on this. */
    fun isWarmed(): Boolean = warmed.isDone && !warmed.isCompletedExceptionally

    /** Non-null only if the background warm-load completed exceptionally. */
    fun warmFailure(): Throwable? =
        if (warmed.isCompletedExceptionally) runCatching { warmed.join() }.exceptionOrNull() else null

    /**
     * Warm on a daemon thread: Tomcat binds within seconds while journals replay,
     * so a 60 MB ledger never holds the MCP surface hostage on restart. A replay
     * failure still fails loud (logged + future completes exceptionally).
     */
    private fun warmRoomsAsync() {
        val thread = Thread({
            try {
                warmRooms()
                warmed.complete(Unit)
            } catch (t: Throwable) {
                System.err.println("chorux room warm-load failed: ${t.message} — rooms form lazily on first join (L11)")
                warmed.completeExceptionally(t)
            }
        }, "chorux-room-warm")
        thread.isDaemon = true
        thread.start()
    }

    /**
     * Re-open durable rooms on startup from the ledger directory and from any
     * room referenced by an active seat in Redis [NamespaceRegistry]. Keeps
     * `/rooms`, `pulse`, and `/rooms/{group}/events.stream` live across server
     * restarts without waiting for a manual re-join (zero 404 tap storms).
     */
    private fun warmRooms() {
        if (useRedisLedger && redisStore != null) {
            journalDir?.takeIf { Files.isDirectory(it) }?.let { dir ->
                Files.list(dir).use { stream ->
                    stream.forEach { path ->
                        val name = path.fileName?.toString() ?: return@forEach
                        if (!name.endsWith(".jsonl")) return@forEach
                        val group = name.removeSuffix(".jsonl")
                        if (isLegalLocalpart(group)) {
                            RedisLedgerStore(redisStore.plane, group, redisStore.pool, nodeId)
                                .seedFromFileIfEmpty(path)
                        }
                    }
                }
            }
            for (group in RedisLedgerStore.allRooms(redisStore.plane, redisStore.pool)) {
                if (isLegalLocalpart(group)) openOrGetRoom(group)
            }
        } else {
            journalDir?.takeIf { Files.isDirectory(it) }?.let { dir ->
                Files.list(dir).use { stream ->
                    stream.forEach { path ->
                        val name = path.fileName?.toString() ?: return@forEach
                        if (!name.endsWith(".jsonl")) return@forEach
                        val group = name.removeSuffix(".jsonl")
                        if (isLegalLocalpart(group)) openOrGetRoom(group)
                    }
                }
            }
        }
        try {
            namespace?.entries("active")?.forEach { entry ->
                entry.rooms.forEach { group ->
                    if (isLegalLocalpart(group)) openOrGetRoom(group)
                }
            }
        } catch (_: Exception) {
            // Redis unavailable during boot: fail-open on warm-load (normal join path handles it)
        }
    }

    private fun isLegalLocalpart(group: String): Boolean = try {
        requireLegalLocalpart(group)
        true
    } catch (_: IllegalArgumentException) {
        false
    }

    /** Empty dir = honest in-memory day one; set = append-only journal; backend=redis = plane Redis ledger. */
    private fun journalFor(group: String): LedgerStore? = when {
        useRedisLedger -> {
            val store = redisStore!!
            val rs = RedisLedgerStore(store.plane, group, store.pool, nodeId)
            journalDir?.resolve("$group.jsonl")?.let { rs.seedFromFileIfEmpty(it) }
            rs
        }
        else -> journalDir?.let { LedgerJournal.open(it, group) }
    }

    fun room(group: String): ChatRoom? {
        rooms[group]?.let { return it }
        if (useRedisLedger && redisStore != null && isLegalLocalpart(group) &&
            RedisLedgerStore.hasRoom(redisStore.plane, group, redisStore.pool)
        ) {
            return openOrGetRoom(group)
        }
        return null
    }

    fun summary(group: String): RoomSummary? = room(group)?.let { room ->
        val pulse = room.pulse()
        RoomSummary(room.group, pulse.occupants.size, pulse.recent.lastOrNull()?.at)
    }

    fun snapshot(): List<RoomSummary> {
        if (useRedisLedger && redisStore != null) {
            for (group in RedisLedgerStore.allRooms(redisStore.plane, redisStore.pool)) {
                if (isLegalLocalpart(group)) openOrGetRoom(group)
            }
        }
        return rooms.values.map { room ->
            val pulse = room.pulse()
            RoomSummary(room.group, pulse.occupants.size, pulse.recent.lastOrNull()?.at)
        }.sortedBy { it.group }
    }

    /**
     * Zero-mapping guard (docs/07): the group name IS the MUC localpart, so it
     * must survive the rail's own verifier UNCHANGED — refuse at formation,
     * loudly, before the room exists. The rail library is the sole authority:
     * a hand-rolled character set cannot see both failure classes — parse
     * breakage ('/' before '@' yields "localpart can't be null") AND silent
     * case-folding ("Genesis" arrives as "genesis") — and would drift the moment
     * the rail's rules move. Never escape, never fold: identity stays bytes.
     * The "@localhost" jig is a semantically dead scaffold: only the localpart
     * roundtrip is inspected.
     */
    private fun requireLegalLocalpart(group: String) {
        val bare = try {
            JidCreate.entityBareFrom("$group@localhost")
        } catch (e: Exception) {
            val root = generateSequence<Throwable>(e) { it.cause }.last().message
            throw IllegalArgumentException(
                "group name '$group' is not a legal XMPP localpart ($root) — " +
                "zero-mapping law (docs/07): group==localpart exactly; refused at formation, never escaped",
                e
            )
        }
        val roundtrip = bare.getLocalpartOrNull()?.asUnescapedString()
        require(roundtrip == group) {
            "group name '$group' would become '$roundtrip' on the rail — " +
            "zero-mapping law (docs/07): identity stays bytes; refused at formation, never folded"
        }
    }
}
