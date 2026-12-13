package it.coining.chorux.room

import it.coining.chorux.message.ChatEvent
import it.coining.chorux.message.EventTransport
import org.slf4j.LoggerFactory
import org.springframework.beans.factory.ObjectProvider
import org.springframework.beans.factory.annotation.Autowired
import org.springframework.beans.factory.annotation.Value
import org.springframework.stereotype.Component
import redis.clients.jedis.Jedis
import java.time.Duration
import java.time.Instant
import java.util.concurrent.ConcurrentHashMap

/**
 * What the room knows about a holder CONNECTION when a seat's claim is in
 * question (L19: the MCP session IS the connection). Three answers and no
 * fourth: a connection either showed life inside the claim window, showed
 * none for a full window, or was never clocked at all — and the last is never
 * guessed at.
 */
enum class ConnectionState {
    /** The connection showed life within the claim window: the claim stands. */
    LIVE,

    /** Its last life is a full claim window old: the claim dies with it (docs/11). */
    GONE,

    /** No clock was ever kept for this connection — unknowable, so never reaped. */
    UNKNOWN,
}

/**
 * The room's idle reaper's state (docs/14 "What the room owes", L19): a
 * holder CONNECTION (L19: the MCP session IS the connection) has a last-life
 * instant, touched by any tool call on that connection. A holder silent longer
 * than the liveness window is released exactly as on connection end —
 * [RoomRegistry.release] records one `Left` per handle per room, and the
 * handle becomes claimable by another connection.
 */
@Component
class HolderLiveness @Autowired constructor(
    private val registry: RoomRegistry,
    @Value("\${chorux.holder-liveness}") private val window: Duration,
    @Value("\${chorux.claim-window}") private val claimWindow: Duration,
    private val redisStore: PlaneRedisStore? = null,
    private val transportsProvider: ObjectProvider<EventTransport>? = null,
) {
    private var explicitTransports: List<EventTransport>? = null

    constructor(
        registry: RoomRegistry,
        window: Duration,
        claimWindow: Duration,
        redisStore: PlaneRedisStore?,
        transports: List<EventTransport>,
    ) : this(registry, window, claimWindow, redisStore, null) {
        this.explicitTransports = transports
    }
    private val log = LoggerFactory.getLogger(HolderLiveness::class.java)
    private val lastLife = ConcurrentHashMap<String, Instant>()
    internal val livenessKey: String? = redisStore?.let { "chorux:${it.plane}:liveness" }

    init {
        require(!claimWindow.isNegative && !claimWindow.isZero) {
            "chorux.claim-window must be a positive ISO-8601 duration, got '$claimWindow' — " +
                "a claim window of nothing would reap every seat the moment it was claimed (L11: fail loud)"
        }
        require(claimWindow <= window) {
            "chorux.claim-window ($claimWindow) must not exceed chorux.holder-liveness ($window) — " +
                "a claim cannot die with its connection after the sweep that releases that connection (L11)"
        }
        log.info(
            "room idle reaper: holder-liveness window = {}, claim window = {} (ISO-8601, chorux.holder-liveness / chorux.claim-window)",
            window, claimWindow,
        )
    }

    /** Any tool call on this connection IS its life (docs/14). */
    fun touch(session: String, at: Instant = Instant.now()) {
        val store = redisStore
        if (store != null) {
            store.pool.resource.use { j -> j.hset(livenessKey!!, session, at.toEpochMilli().toString()) }
            return
        }
        lastLife[session] = at
    }

    /** For tests and operators: the connection's last-life instant, if seen. */
    fun lastLife(session: String): Instant? = lastLife(session, null)

    /** Active-Jedis overload avoiding nested pool borrows from callers already holding a pooled connection. */
    internal fun lastLife(session: String, jedis: Jedis?): Instant? {
        val store = redisStore
        if (store != null) {
            val raw = if (jedis != null) {
                jedis.hget(livenessKey!!, session)
            } else {
                store.pool.resource.use { j -> j.hget(livenessKey!!, session) }
            } ?: return null
            return raw.toLongOrNull()?.let(Instant::ofEpochMilli)
        }
        return lastLife[session]
    }

    /**
     * Is this holder connection still there? (L19's question, docs/11's law.)
     */
    fun stateOf(session: String, now: Instant = Instant.now()): ConnectionState =
        stateOf(session, now, null)

    /** Active-Jedis overload avoiding nested pool borrows during [NamespaceRegistry.sweep]. */
    internal fun stateOf(session: String, now: Instant, jedis: Jedis?): ConnectionState {
        val seen = lastLife(session, jedis) ?: return ConnectionState.UNKNOWN
        return if (seen.isAfter(now.minus(claimWindow))) ConnectionState.LIVE else ConnectionState.GONE
    }

    /** Connection end (the DELETE path) forgets the connection's clock too. */
    fun forget(session: String) {
        val store = redisStore
        if (store != null) {
            store.pool.resource.use { j -> j.hdel(livenessKey!!, session) }
            return
        }
        lastLife.remove(session)
    }

    /**
     * Conditional forget: only delete the liveness entry if it is STILL `<= cut`,
     * preventing a concurrent `touch()` from being wiped mid-sweep.
     */
    private fun forgetIfLapsed(session: String, seen: Instant, cut: Instant) {
        val store = redisStore
        if (store != null) {
            store.pool.resource.use { j ->
                j.eval(
                    FORGET_IF_LAPSED_LUA,
                    listOf(livenessKey!!),
                    listOf(session, cut.toEpochMilli().toString()),
                )
            }
            return
        }
        lastLife.remove(session, seen)
    }

    /**
     * A slow sweep (docs/14): release every holder connection whose last life
     * is at least one window old, exactly as on DELETE — through the
     * [RoomRegistry] this reaper was given, using an atomic conditional check
     * (`lastLife <= cut`) so a session that touches liveness mid-sweep is never
     * evicted. Sealed `Left` events are emitted to local seam taps.
     */
    fun sweep(now: Instant = Instant.now()): Map<String, List<String>> {
        val cut = now.minus(window)
        val cutMs = cut.toEpochMilli()
        val store = redisStore
        val lapsed: List<Pair<String, Instant>> = if (store != null) {
            val all = store.pool.resource.use { j -> j.hgetAll(livenessKey!!) } ?: emptyMap()
            all.entries.mapNotNull { (k, v) ->
                val seen = v.toLongOrNull()?.let(Instant::ofEpochMilli) ?: return@mapNotNull null
                if (!seen.isAfter(cut)) k to seen else null
            }
        } else {
            lastLife.entries.mapNotNull { (k, seen) -> if (!seen.isAfter(cut)) k to seen else null }
        }
        val released = LinkedHashMap<String, List<String>>()
        for ((session, seen) in lapsed) {
            val eventsByGroup: Map<String, List<ChatEvent.Left>> = if (store != null) {
                registry.releaseIfLapsedWithEvents(session, livenessKey!!, cutMs)
            } else {
                // Re-check atomic in-memory clock right before releasing
                val current = lastLife[session]
                if (current == null || current.isAfter(cut)) continue
                if (registry.javaClass == RoomRegistry::class.java) {
                    registry.releaseWithEvents(session)
                } else {
                    registry.release(session).mapValues { (group, handles) ->
                        handles.map { h -> ChatEvent.Left(group, h) }
                    }
                }
            }
            forgetIfLapsed(session, seen, cut)
            val leftEvents = eventsByGroup.values.flatten()
            for (left in leftEvents) {
                fanOut(left)
            }
            val handles = leftEvents.map { it.handle }
            if (handles.isNotEmpty()) released[session] = handles
        }
        return released
    }

    private fun fanOut(event: ChatEvent) {
        val taps = explicitTransports ?: transportsProvider?.orderedStream()?.toList() ?: emptyList()
        taps.forEach { tap ->
            try {
                tap.emit(event)
            } catch (e: Exception) {
                log.warn("idle reaper tap {} emit failed for {} in {}: {}", tap::class.simpleName, event::class.simpleName, event.group, e.message)
            }
        }
    }

    companion object {
        private val FORGET_IF_LAPSED_LUA = """
            local v = redis.call('HGET', KEYS[1], ARGV[1])
            if not v then return 0 end
            local ts = tonumber(v)
            if not ts or ts > tonumber(ARGV[2]) then return 0 end
            redis.call('HDEL', KEYS[1], ARGV[1])
            return 1
        """.trimIndent()
    }
}
