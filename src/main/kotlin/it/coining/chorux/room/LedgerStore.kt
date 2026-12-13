package it.coining.chorux.room

import it.coining.chorux.message.ChatEvent
import it.coining.chorux.message.SeatFacts
import org.slf4j.LoggerFactory
import redis.clients.jedis.JedisPool
import redis.clients.jedis.params.SetParams
import tools.jackson.databind.ObjectMapper
import java.nio.file.Files
import java.nio.file.Path
import java.security.MessageDigest
import java.time.Instant
import java.util.HexFormat
import java.util.UUID
import java.util.concurrent.ThreadLocalRandom

/**
 * Persistence contract for a room's tamper-evident hash-chained event ledger (L10).
 * Implementations:
 * - [LedgerJournal]: local append+fsync JSONL file (single-writer / standalone).
 * - [RedisLedgerStore]: plane-scoped durable Redis list + atomic Lua CAS head +
 *   indexed Pub/Sub cross-replica fanout + LRANGE catch-up (multi-replica HA).
 */
interface LedgerStore {
    data class Replay(val events: List<ChatEvent>, val head: String?)
    data class SealedAppend(val head: String, val index: Long?)
    data class TailReplay(val head: String?, val lastIndex: Long)
    data class IndexedEntry(val index: Long, val event: ChatEvent, val head: String)

    fun append(e: ChatEvent, canonical: String, head: String)

    /**
     * Atomically compute and seal the next chain head over [e]. Local file stores
     * compute against [localHead]; Redis stores use an atomic Lua CAS script against
     * the shared plane head so concurrent replicas never fork the SHA-256 chain.
     */
    fun appendChained(
        e: ChatEvent,
        localHead: String?,
        canonical: String,
        computeHead: (String?, String) -> String,
    ): String {
        val next = computeHead(localHead, canonical)
        append(e, canonical, next)
        return next
    }

    /** Same as [appendChained], additionally returning the monotonic 1-based ledger index when available. */
    fun appendChainedIndexed(
        e: ChatEvent,
        localHead: String?,
        canonical: String,
        computeHead: (String?, String) -> String,
    ): SealedAppend = SealedAppend(appendChained(e, localHead, canonical, computeHead), null)

    fun replay(): Replay {
        val events = ArrayList<ChatEvent>()
        val head = replayEach { events.add(it) }
        return Replay(events, head)
    }

    fun replayEach(onEvent: (ChatEvent) -> Unit): String?

    /** Fast bounded tail load for warm startup; defaults to full [replayEach]. */
    fun replayTail(limit: Int, onEvent: (ChatEvent) -> Unit): String? = replayEach(onEvent)

    /** Bounded tail load returning both the latest head and the 1-based list length for index catch-up. */
    fun replayTailIndexed(limit: Int, onEvent: (ChatEvent) -> Unit): TailReplay =
        TailReplay(replayTail(limit, onEvent), 0L)

    /** Read all sealed entries strictly after [lastAppliedIdx] (1-based) in exact order. */
    fun readRangeAfter(lastAppliedIdx: Long): List<IndexedEntry> = emptyList()
}

internal data class BusEnvelope(
    val nodeId: String,
    val group: String,
    val idx: Long?,
    val line: String,
)

/**
 * Single JSON codec shared by [LedgerJournal] and [RedisLedgerStore] so the
 * serialized wire shape and SHA-256 canonical verification never drift.
 */
internal object LedgerCodec {
    private val log = LoggerFactory.getLogger(LedgerCodec::class.java)
    private val mapper = ObjectMapper()
    private val hex: HexFormat = HexFormat.of()

    fun encode(e: ChatEvent, canonical: String, head: String): String =
        mapper.writeValueAsString(lineFields(e, canonical, head))

    fun parseMap(body: String): Map<*, *> = mapper.readValue(body, Map::class.java)

    fun decode(body: String, origin: String = "ledger"): Triple<ChatEvent, String, String> {
        val m = parseMap(body)
        return Triple(eventOf(m, origin), str(m, "canonical"), str(m, "head"))
    }

    fun encodeBusEnvelope(nodeId: String, group: String, line: String): String =
        mapper.writeValueAsString(mapOf("nodeId" to nodeId, "group" to group, "line" to line))

    fun encodeBusEnvelope(nodeId: String, group: String, idx: Long, line: String): String =
        mapper.writeValueAsString(mapOf("nodeId" to nodeId, "group" to group, "idx" to idx, "line" to line))

    fun decodeBusEnvelope(raw: String): BusEnvelope? {
        return try {
            val m = parseMap(raw)
            val nodeId = m["nodeId"] as? String
            val group = m["group"] as? String
            val line = m["line"] as? String
            if (nodeId == null || group == null || line == null) {
                log.warn("redis event bus: malformed envelope missing required fields: {}", raw.take(200))
                return null
            }
            val idx = (m["idx"] as? Number)?.toLong()
            BusEnvelope(nodeId, group, idx, line)
        } catch (e: Exception) {
            log.warn("redis event bus: unparseable envelope ({}): {}", e.message, raw.take(200))
            null
        }
    }

    fun lineFields(e: ChatEvent, canonical: String, head: String): Map<String, Any?> = when (e) {
        is ChatEvent.Joined -> mapOf(
            "event" to "Joined", "group" to e.group, "handle" to e.handle, "at" to e.at.toString(),
            "formats" to e.formats, "session" to e.session, "seat" to seatFields(e.seat),
        )
        is ChatEvent.Said -> mapOf(
            "event" to "Said", "group" to e.group, "handle" to e.handle, "at" to e.at.toString(),
            "text" to e.text, "agentKind" to e.agentKind, "formats" to e.formats, "links" to e.links,
        )
        is ChatEvent.Thought -> mapOf(
            "event" to "Thought", "group" to e.group, "handle" to e.handle, "at" to e.at.toString(),
            "trace" to e.trace,
        )
        is ChatEvent.Left -> mapOf(
            "event" to "Left", "group" to e.group, "handle" to e.handle, "at" to e.at.toString(),
        )
        is ChatEvent.Retired -> mapOf(
            "event" to "Retired", "group" to e.group, "handle" to e.handle, "at" to e.at.toString(),
            "session" to e.session, "evidence" to e.evidence,
        )
    } + mapOf("canonical" to canonical, "head" to head)

    private fun seatFields(seat: SeatFacts?): Map<String, String?>? = seat?.let {
        mapOf(
            "session" to it.session, "harness_kind" to it.harnessKind,
            "harness_address" to it.harnessAddress, "host" to it.host, "owner" to it.owner,
        )
    }

    fun str(m: Map<*, *>, k: String): String =
        m[k] as? String ?: throw IllegalStateException("field '$k' missing")

    fun eventOf(m: Map<*, *>, origin: String = "ledger"): ChatEvent {
        val group = str(m, "group")
        val handle = str(m, "handle")
        val at = Instant.parse(str(m, "at"))
        return when (val kind = str(m, "event")) {
            "Joined" -> ChatEvent.Joined(
                group, handle,
                (m["formats"] as? List<*>)?.map { it.toString() } ?: emptyList(),
                m["session"] as? String,
                (m["seat"] as? Map<*, *>)?.let { seatOf(it) },
                at,
            )
            "Said" -> ChatEvent.Said(
                group, handle,
                str(m, "text"),
                m["agentKind"] as? String,
                (m["formats"] as? List<*>)?.map { it.toString() } ?: emptyList(),
                (m["links"] as? List<*>)?.map { it.toString() } ?: emptyList(),
                at,
            )
            "Thought" -> ChatEvent.Thought(group, handle, str(m, "trace"), at)
            "Left" -> ChatEvent.Left(group, handle, at)
            "Retired" -> ChatEvent.Retired(group, handle, m["session"] as? String, str(m, "evidence"), at)
            else -> throw IllegalStateException("unknown event kind '$kind' in $origin")
        }
    }

    private fun seatOf(m: Map<*, *>): SeatFacts = SeatFacts(
        m["session"] as? String, m["harness_kind"] as? String,
        m["harness_address"] as? String, m["host"] as? String, m["owner"] as? String,
    )

    fun sha256(md: MessageDigest, prev: String?, canonical: String): String {
        md.reset()
        if (prev != null) md.update(prev.toByteArray(Charsets.UTF_8))
        md.update(canonical.toByteArray(Charsets.UTF_8))
        return hex.formatHex(md.digest())
    }
}

/**
 * Unified durable Redis room ledger (docs/02, docs/17): stores hash-chained
 * room events in Redis under `chorux:<plane>:ledger:<group>` with atomic Lua
 * CAS chain-head updates returning monotonic list indices and indexed Pub/Sub
 * cross-replica fanout + `LRANGE` catch-up.
 */
class RedisLedgerStore(
    private val plane: String,
    private val group: String,
    private val pool: JedisPool,
    private val nodeId: String = UUID.randomUUID().toString(),
) : LedgerStore {

    private val ledgerKey = "chorux:$plane:ledger:$group"
    private val headKey = "chorux:$plane:head:$group"
    private val seedLockKey = "chorux:$plane:seed-lock:$group"
    private val roomsKey = roomsKey(plane)
    private val eventsChannel = eventsChannel(plane)

    companion object {
        private const val MAX_CAS_ATTEMPTS = 64
        private const val SEED_LOCK_SECONDS = 60L

        fun roomsKey(plane: String): String = "chorux:$plane:rooms"
        fun eventsChannel(plane: String): String = "chorux:$plane:room-events"

        fun allRooms(plane: String, pool: JedisPool): Set<String> =
            pool.resource.use { j -> j.smembers(roomsKey(plane)) ?: emptySet() }

        fun hasRoom(plane: String, group: String, pool: JedisPool): Boolean =
            pool.resource.use { j -> j.sismember(roomsKey(plane), group) }

        /**
         * Atomic CAS ledger append: verifies current head equals ARGV[1] (empty string
         * when unheaded), appends line via RPUSH, updates head, records room membership,
         * and publishes an indexed bus envelope — all in a single Redis server tick.
         * Returns `{1, idx}` on commit, or `{0, actualHead}` on CAS mismatch.
         */
        private val APPEND_CHAINED_LUA = """
            local cur = redis.call('GET', KEYS[2])
            local exp = ARGV[1]
            if (not cur and exp ~= '') or (cur and cur ~= exp) then
              return {0, cur or ''}
            end
            local idx = redis.call('RPUSH', KEYS[1], ARGV[3])
            redis.call('SET', KEYS[2], ARGV[2])
            redis.call('SADD', KEYS[3], ARGV[4])
            local env = cjson.encode({nodeId = ARGV[5], group = ARGV[4], idx = idx, line = ARGV[3]})
            redis.call('PUBLISH', ARGV[6], env)
            return {1, idx}
        """.trimIndent()

        private val APPEND_UNCONDITIONAL_LUA = """
            local idx = redis.call('RPUSH', KEYS[1], ARGV[2])
            redis.call('SET', KEYS[2], ARGV[1])
            redis.call('SADD', KEYS[3], ARGV[3])
            local env = cjson.encode({nodeId = ARGV[4], group = ARGV[3], idx = idx, line = ARGV[2]})
            redis.call('PUBLISH', ARGV[5], env)
            return idx
        """.trimIndent()

        private val REPLAY_TAIL_LUA = """
            local len = redis.call('LLEN', KEYS[1])
            if len == 0 then
              return {0, '', {}}
            end
            local cap = tonumber(ARGV[1])
            local start = len - cap
            if start < 0 then start = 0 end
            local lines = redis.call('LRANGE', KEYS[1], start, -1)
            local head = redis.call('GET', KEYS[2]) or ''
            return {len, head, lines}
        """.trimIndent()

        internal val RELEASE_LOCK_LUA = """
            if redis.call('GET', KEYS[1]) == ARGV[1] then
              return redis.call('DEL', KEYS[1])
            end
            return 0
        """.trimIndent()

        internal fun asString(v: Any?): String = when (v) {
            null -> ""
            is ByteArray -> v.toString(Charsets.UTF_8)
            else -> v.toString()
        }
    }

    override fun append(e: ChatEvent, canonical: String, head: String) {
        val line = LedgerCodec.encode(e, canonical, head)
        pool.resource.use { j ->
            j.eval(
                APPEND_UNCONDITIONAL_LUA,
                listOf(ledgerKey, headKey, roomsKey),
                listOf(head, line, group, nodeId, eventsChannel),
            )
        }
    }

    override fun appendChained(
        e: ChatEvent,
        localHead: String?,
        canonical: String,
        computeHead: (String?, String) -> String,
    ): String = appendChainedIndexed(e, localHead, canonical, computeHead).head

    override fun appendChainedIndexed(
        e: ChatEvent,
        localHead: String?,
        canonical: String,
        computeHead: (String?, String) -> String,
    ): LedgerStore.SealedAppend {
        var expectedHead: String? = localHead
        repeat(MAX_CAS_ATTEMPTS) { attempt ->
            val nextHead = computeHead(expectedHead, canonical)
            val line = LedgerCodec.encode(e, canonical, nextHead)
            val res = pool.resource.use { j ->
                @Suppress("UNCHECKED_CAST")
                j.eval(
                    APPEND_CHAINED_LUA,
                    listOf(ledgerKey, headKey, roomsKey),
                    listOf(expectedHead.orEmpty(), nextHead, line, group, nodeId, eventsChannel),
                ) as List<Any?>
            }
            val ok = (res[0] as? Number)?.toLong() ?: 0L
            if (ok == 1L) {
                val idx = (res[1] as Number).toLong()
                return LedgerStore.SealedAppend(nextHead, idx)
            }
            expectedHead = asString(res[1]).ifEmpty { null }
            if (attempt >= 2) {
                val bound = minOf(20L, (1L shl minOf(attempt, 4)) + 2L)
                try {
                    Thread.sleep(ThreadLocalRandom.current().nextLong(1L, bound))
                } catch (ie: InterruptedException) {
                    Thread.currentThread().interrupt()
                    throw IllegalStateException("redis ledger $ledgerKey: interrupted during CAS retry", ie)
                }
            }
        }
        throw IllegalStateException(
            "redis ledger $ledgerKey: CAS contention exceeded $MAX_CAS_ATTEMPTS retries — refusing unchained write (L10/L11)"
        )
    }

    override fun replayEach(onEvent: (ChatEvent) -> Unit): String? {
        val rawLines = pool.resource.use { j -> j.lrange(ledgerKey, 0L, -1L) } ?: emptyList()
        if (rawLines.isEmpty()) return null
        val md = MessageDigest.getInstance("SHA-256")
        var prev: String? = null
        for ((idx, body) in rawLines.withIndex()) {
            val lineNo = idx + 1
            val parsed = try {
                LedgerCodec.parseMap(body)
            } catch (e: Exception) {
                throw IllegalStateException(
                    "redis ledger $ledgerKey entry $lineNo: unparseable (${e.message}) — refusing broken chain (L10)",
                    e
                )
            }
            val canonical = LedgerCodec.str(parsed, "canonical")
            val head = LedgerCodec.str(parsed, "head")
            val expect = LedgerCodec.sha256(md, prev, canonical)
            if (expect != head) {
                throw IllegalStateException(
                    "redis ledger $ledgerKey entry $lineNo: chain mismatch — expected $expect, got $head (L10)"
                )
            }
            onEvent(LedgerCodec.eventOf(parsed, ledgerKey))
            prev = head
        }
        return prev
    }

    override fun replayTail(limit: Int, onEvent: (ChatEvent) -> Unit): String? =
        replayTailIndexed(limit, onEvent).head

    override fun replayTailIndexed(limit: Int, onEvent: (ChatEvent) -> Unit): LedgerStore.TailReplay {
        val cap = limit.coerceAtLeast(1)
        val res = pool.resource.use { j ->
            @Suppress("UNCHECKED_CAST")
            j.eval(
                REPLAY_TAIL_LUA,
                listOf(ledgerKey, headKey),
                listOf(cap.toString()),
            ) as List<Any?>
        }
        val len = (res[0] as? Number)?.toLong() ?: 0L
        if (len == 0L) return LedgerStore.TailReplay(null, 0L)
        val storedHead = asString(res[1]).ifEmpty { null }
        @Suppress("UNCHECKED_CAST")
        val rawLines = (res[2] as? List<Any?>).orEmpty().map(::asString)
        val md = MessageDigest.getInstance("SHA-256")
        var lastHead: String? = null
        for ((i, body) in rawLines.withIndex()) {
            val (ev, canonical, h) = LedgerCodec.decode(body, ledgerKey)
            if (lastHead != null) {
                val expect = LedgerCodec.sha256(md, lastHead, canonical)
                if (expect != h) {
                    throw IllegalStateException(
                        "redis ledger $ledgerKey tail entry ${i + 1}: chain mismatch — expected $expect, got $h (L10)"
                    )
                }
            }
            onEvent(ev)
            lastHead = h
        }
        return LedgerStore.TailReplay(storedHead ?: lastHead, len)
    }

    override fun readRangeAfter(lastAppliedIdx: Long): List<LedgerStore.IndexedEntry> {
        val start = lastAppliedIdx.coerceAtLeast(0L)
        val rawLines = pool.resource.use { j -> j.lrange(ledgerKey, start, -1L) } ?: emptyList()
        if (rawLines.isEmpty()) return emptyList()
        val out = ArrayList<LedgerStore.IndexedEntry>(rawLines.size)
        for ((offset, body) in rawLines.withIndex()) {
            val (ev, _, h) = LedgerCodec.decode(body, ledgerKey)
            out.add(LedgerStore.IndexedEntry(start + 1L + offset, ev, h))
        }
        return out
    }

    /**
     * One-shot cutover helper: if Redis has no entries for [group] yet and a
     * legacy JSONL file exists at [legacyFile], verify and import its events
     * into Redis once under a distributed `SET NX` lock so concurrent booting
     * replicas never double-import or corrupt the SHA-256 chain.
     */
    fun seedFromFileIfEmpty(legacyFile: Path) {
        if (!Files.isRegularFile(legacyFile) || Files.size(legacyFile) == 0L) return
        if (pool.resource.use { j -> j.llen(ledgerKey) } > 0L) return
        val lockToken = UUID.randomUUID().toString()
        val acquired = pool.resource.use { j ->
            "OK".equals(j.set(seedLockKey, lockToken, SetParams().nx().ex(SEED_LOCK_SECONDS)), ignoreCase = true)
        }
        if (!acquired) {
            // Another replica is seeding this room right now; wait briefly until it finishes.
            repeat(100) {
                val done = pool.resource.use { j -> j.llen(ledgerKey) > 0L || j.get(seedLockKey) == null }
                if (done) return
                try { Thread.sleep(50L) } catch (_: InterruptedException) {
                    Thread.currentThread().interrupt()
                    return
                }
            }
            return
        }
        try {
            if (pool.resource.use { j -> j.llen(ledgerKey) } > 0L) return
            val verified = ArrayList<String>()
            val md = MessageDigest.getInstance("SHA-256")
            var prev: String? = null
            val head = LedgerJournal.open(legacyFile.parent, group).use { legacy ->
                legacy.replayEach { ev ->
                    val canonical = EventChain.canonicalOf(ev)
                    val next = LedgerCodec.sha256(md, prev, canonical)
                    verified.add(LedgerCodec.encode(ev, canonical, next))
                    prev = next
                }
            } ?: return
            pool.resource.use { j ->
                if (j.llen(ledgerKey) > 0L) return
                val pipe = j.pipelined()
                for (line in verified) pipe.rpush(ledgerKey, line)
                pipe.set(headKey, head)
                pipe.sadd(roomsKey, group)
                pipe.sync()
            }
        } finally {
            runCatching {
                pool.resource.use { j ->
                    j.eval(RELEASE_LOCK_LUA, listOf(seedLockKey), listOf(lockToken))
                }
            }
        }
    }
}
