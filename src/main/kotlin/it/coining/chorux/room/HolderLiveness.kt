package it.coining.chorux.room

import org.slf4j.LoggerFactory
import org.springframework.beans.factory.annotation.Value
import org.springframework.stereotype.Component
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
 *
 * Two clocks, deliberately not merged (docs/14): the room's asks *is the
 * HOLDER CONNECTION still there?*; the ear's asks *is the AGENT still
 * around?*. This is the room's, and it is long.
 *
 * The window is a REQUIRED, stated property (`chorux.holder-liveness`), an
 * ISO-8601 duration — the `chorux.history-limit` precedent: no in-code
 * default, so a deployment that forgets it fails loud at startup instead of
 * silently reaping on an invented value.
 *
 * The CLAIM window (`chorux.claim-window`) is the second, shorter horizon on
 * the same clock (docs/11 "No moshpits", L19): sweeping is cooperative and
 * fires on a tick, while a seat claim must die with its connection *now* — so
 * a competing claim reaps a holder whose last life is a full claim window old
 * ([ConnectionState.GONE]). It is consulted on demand only: a quiet room reaps
 * nothing, and a connection that never held a clock is never guessed about.
 */
@Component
class HolderLiveness @org.springframework.beans.factory.annotation.Autowired constructor(
    private val registry: RoomRegistry,
    @Value("\${chorux.holder-liveness}") private val window: Duration,
    @Value("\${chorux.claim-window}") private val claimWindow: Duration,
    private val redisStore: PlaneRedisStore? = null,
) {
    private val log = LoggerFactory.getLogger(HolderLiveness::class.java)
    private val lastLife = ConcurrentHashMap<String, Instant>()
    private val livenessKey: String? = redisStore?.let { "chorux:${it.plane}:liveness" }

    init {
        require(!claimWindow.isNegative && !claimWindow.isZero) {
            "chorux.claim-window must be a positive ISO-8601 duration, got '$claimWindow' — " +
                "a claim window of nothing would reap every seat the moment it was claimed (L11: fail loud)"
        }
        require(claimWindow <= window) {
            "chorux.claim-window ($claimWindow) must not exceed chorux.holder-liveness ($window) — " +
                "a claim cannot die with its connection after the sweep that releases that connection (L11)"
        }
        // stated out loud, never a silent policy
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
    fun lastLife(session: String): Instant? {
        val store = redisStore
        if (store != null) {
            val raw = store.pool.resource.use { j -> j.hget(livenessKey!!, session) } ?: return null
            return raw.toLongOrNull()?.let(Instant::ofEpochMilli)
        }
        return lastLife[session]
    }

    /**
     * Is this holder connection still there? (L19's question, docs/11's law.)
     * [ConnectionState.GONE] means its last life is a full claim window old —
     * silence of exactly one window releases, one instant short does not (the
     * same boundary the sweep keeps). [ConnectionState.UNKNOWN] is the honest
     * answer for a connection this room never clocked: never reaped on a guess.
     */
    fun stateOf(session: String, now: Instant = Instant.now()): ConnectionState {
        val seen = lastLife(session) ?: return ConnectionState.UNKNOWN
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
     * A slow sweep (docs/14): release every holder connection whose last life
     * is at least one window old, exactly as on DELETE — through the
     * [RoomRegistry] this reaper was given, so one `Left` is recorded per
     * handle per room, in the same rooms the surface serves. Idempotent: a
     * connection that holds nothing releases nothing.
     *
     * @return session -> released handles (only connections that released
     *         something).
     */
    fun sweep(now: Instant = Instant.now()): Map<String, List<String>> {
        val cut = now.minus(window)
        val store = redisStore
        val lapsed: List<String> = if (store != null) {
            val all = store.pool.resource.use { j -> j.hgetAll(livenessKey!!) } ?: emptyMap()
            all.entries.mapNotNull { (k, v) ->
                val seen = v.toLongOrNull()?.let(Instant::ofEpochMilli) ?: return@mapNotNull null
                if (!seen.isAfter(cut)) k else null
            }
        } else {
            lastLife.entries.filter { !it.value.isAfter(cut) }.map { it.key }
        }
        val released = LinkedHashMap<String, List<String>>()
        for (session in lapsed) {
            val byGroup = registry.release(session)
            forget(session)
            val handles = byGroup.values.flatten()
            if (handles.isNotEmpty()) released[session] = handles
        }
        return released
    }
}
