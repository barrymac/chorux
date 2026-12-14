package it.coining.chorux.room

import it.coining.chorux.message.ChatEvent
import it.coining.chorux.message.SeatFacts
import org.jxmpp.jid.impl.JidCreate
import org.slf4j.LoggerFactory
import org.springframework.beans.factory.annotation.Value
import org.springframework.stereotype.Component
import java.nio.file.Files
import java.nio.file.Path
import java.time.Instant
import java.util.concurrent.ConcurrentHashMap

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
    private val namespace: NamespaceRegistry? = null,
    private val redisStore: PlaneRedisStore? = null,
    env: org.springframework.core.env.Environment? = null,
) {
    private val log = LoggerFactory.getLogger(RoomRegistry::class.java)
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
        val (room, formed, _) = formOrJoinWithEvent(group, handle, session, formats, seat)
        return room to formed
    }

    /** @return (room, formed, sealed Joined event or null on idempotent re-claim). */
    internal fun formOrJoinWithEvent(
        group: String,
        handle: String,
        session: String,
        formats: List<String> = emptyList(),
        seat: SeatFacts? = null,
    ): Triple<ChatRoom, Boolean, ChatEvent.Joined?> {
        requireLegalLocalpart(group)
        namespace?.requireClaimable(handle, seat?.session ?: session)
        val formed = !rooms.containsKey(group) && !(useRedisLedger && RedisLedgerStore.hasRoom(redisStore!!.plane, group, redisStore.pool))
        val room = openOrGetRoom(group)
        val (_, joined) = room.joinWithEvent(handle, session, formats, seat)
        return Triple(room, formed, joined)
    }

    private fun openOrGetRoom(group: String): ChatRoom =
        rooms.computeIfAbsent(group) {
            val sharedClaims = if (useRedisLedger) redisStore else null
            ChatRoom(group, historyLimit, journalFor(group), namespace, sharedClaims)
        }

    fun applyRemoteEvent(group: String, event: ChatEvent, head: String?) {
        applyRemoteEventWithResult(group, event, head, null)
    }

    /**
     * Apply a cross-replica event in exact index order.
     * - If the room was already loaded locally, returns only newly applied events
     *   (catching up via LRANGE on gaps, ignoring already-applied `idx <= lastAppliedIdx`).
     * - If the room was NOT yet loaded locally, cold-opening replays the ledger
     *   (so history gets zero duplicates) and returns `listOf(event)` once so local
     *   taps (including `/rooms/events.stream`) still hear the remote act.
     */
    internal fun applyRemoteEventWithResult(
        group: String,
        event: ChatEvent,
        head: String?,
        idx: Long?,
    ): List<ChatEvent> {
        if (!isLegalLocalpart(group)) return emptyList()
        val wasOpen = rooms.containsKey(group)
        val room = openOrGetRoom(group)
        val newlyApplied = room.applyRemoteEvent(event, head, idx)
        return if (!wasOpen && newlyApplied.isEmpty()) listOf(event) else newlyApplied
    }

    /** Catch up all currently loaded rooms via Redis LRANGE (called on Pub/Sub reconnect). */
    internal fun catchUpAllRooms(): List<ChatEvent> {
        if (!useRedisLedger) return emptyList()
        val caught = ArrayList<ChatEvent>()
        for (room in rooms.values) {
            try {
                caught.addAll(room.catchUpFromLedger())
            } catch (e: Exception) {
                log.warn("redis catch-up failed for room '{}': {}", room.group, e.message)
            }
        }
        return caught
    }

    /** Terminal seat retirement (docs/02). */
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
     * connection holds, in every room (including unloaded rooms under Redis HA
     * mode), is released — group -> released handles.
     */
    fun release(session: String): Map<String, List<String>> =
        releaseWithEvents(session).mapValues { (_, events) -> events.map { it.handle } }

    internal fun releaseWithEvents(session: String): Map<String, List<ChatEvent.Left>> =
        releaseSessionRooms(session) { room -> room.releaseWithEvents(session) }

    internal fun releaseIfLapsedWithEvents(
        session: String,
        livenessKey: String,
        cutMs: Long,
    ): Map<String, List<ChatEvent.Left>> =
        releaseSessionRooms(session) { room -> room.releaseIfLapsedWithEvents(session, livenessKey, cutMs) }

    private fun releaseSessionRooms(
        session: String,
        releaseOne: (ChatRoom) -> List<ChatEvent.Left>,
    ): Map<String, List<ChatEvent.Left>> {
        val out = LinkedHashMap<String, List<ChatEvent.Left>>()
        val visited = HashSet<String>()
        for (room in rooms.values) {
            visited.add(room.group)
            val released = releaseOne(room)
            if (released.isNotEmpty()) out[room.group] = released
        }
        if (useRedisLedger && redisStore != null) {
            val candidates = LinkedHashSet<String>()
            redisStore.pool.resource.use { j ->
                j.smembers(SeatClaims.sessionGroupsKey(redisStore.plane, session))?.let { candidates.addAll(it) }
            }
            candidates.addAll(RedisLedgerStore.allRooms(redisStore.plane, redisStore.pool))
            val unloaded = candidates.filter { it !in visited && isLegalLocalpart(it) }
            if (unloaded.isNotEmpty()) {
                val heldGroups = SeatClaims.groupsHeldBySession(redisStore.plane, unloaded, session, redisStore.pool)
                for (group in heldGroups) {
                    val room = openOrGetRoom(group)
                    val released = releaseOne(room)
                    if (released.isNotEmpty()) out[group] = released
                }
            }
        }
        return out
    }

    /** One seat's presence end (the rail mirror): releases only if this connection holds the handle. */
    fun release(group: String, handle: String, session: String): Boolean =
        room(group)?.release(handle, session) ?: false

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
        } catch (e: Exception) {
            log.warn("room warm-load: namespace active-rooms lookup unavailable during boot: {}", e.message)
        }
    }

    private fun isLegalLocalpart(group: String): Boolean = try {
        requireLegalLocalpart(group)
        true
    } catch (_: IllegalArgumentException) {
        false
    }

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

    /** Lightweight count for readiness probes without opening rooms or scanning claims. */
    fun roomCount(): Int {
        if (useRedisLedger && redisStore != null) {
            val remote = redisStore.pool.resource.use { j -> j.scard(RedisLedgerStore.roomsKey(redisStore.plane)) }.toInt()
            return maxOf(remote, rooms.size)
        }
        return rooms.size
    }

    fun summary(group: String): RoomSummary? = room(group)?.let { room ->
        RoomSummary(room.group, room.occupantCount(), room.lastEventAt())
    }

    fun snapshot(): List<RoomSummary> {
        if (useRedisLedger && redisStore != null) {
            val allGroups = RedisLedgerStore.allRooms(redisStore.plane, redisStore.pool)
            for (group in allGroups) {
                if (isLegalLocalpart(group)) openOrGetRoom(group)
            }
            val loaded = rooms.values.sortedBy { it.group }
            if (loaded.isEmpty()) return emptyList()
            val counts = redisStore.pool.resource.use { j ->
                val pipe = j.pipelined()
                val res = loaded.map { r -> pipe.hlen(SeatClaims.claimsKey(redisStore.plane, r.group)) }
                pipe.sync()
                res.map { it.get().toInt() }
            }
            return loaded.mapIndexed { idx, room ->
                RoomSummary(room.group, counts[idx], room.lastEventAt())
            }
        }
        return rooms.values.map { room ->
            RoomSummary(room.group, room.occupantCount(), room.lastEventAt())
        }.sortedBy { it.group }
    }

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
