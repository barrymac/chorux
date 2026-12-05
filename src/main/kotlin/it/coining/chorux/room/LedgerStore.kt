package it.coining.chorux.room

import it.coining.chorux.message.ChatEvent
import it.coining.chorux.message.SeatFacts
import redis.clients.jedis.JedisPool
import tools.jackson.databind.ObjectMapper
import java.nio.file.Files
import java.nio.file.Path
import java.security.MessageDigest
import java.time.Instant
import java.util.HexFormat
import java.util.UUID

/**
 * Persistence contract for a room's tamper-evident hash-chained event ledger (L10).
 * Implementations:
 * - [LedgerJournal]: local append+fsync JSONL file (single-writer / standalone).
 * - [RedisLedgerStore]: plane-scoped durable Redis list + atomic CAS head + Pub/Sub
 *   cross-replica fanout (multi-replica HA with zero RWO PVC lock).
 */
interface LedgerStore {
    data class Replay(val events: List<ChatEvent>, val head: String?)

    fun append(e: ChatEvent, canonical: String, head: String)

    /**
     * Atomically compute and seal the next chain head over [e]. Local file stores
     * compute against [localHead]; Redis stores use WATCH/MULTI/EXEC against the
     * shared plane head so concurrent replicas never fork the SHA-256 chain.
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

    fun replay(): Replay {
        val events = ArrayList<ChatEvent>()
        val head = replayEach { events.add(it) }
        return Replay(events, head)
    }

    fun replayEach(onEvent: (ChatEvent) -> Unit): String?

    /** Fast bounded tail load for warm startup; defaults to full [replayEach]. */
    fun replayTail(limit: Int, onEvent: (ChatEvent) -> Unit): String? = replayEach(onEvent)
}

/**
 * Single JSON codec shared by [LedgerJournal] and [RedisLedgerStore] so the
 * serialized wire shape and SHA-256 canonical verification never drift.
 */
internal object LedgerCodec {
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

    fun decodeBusEnvelope(raw: String): Triple<String, String, String>? {
        return try {
            val m = parseMap(raw)
            val nodeId = m["nodeId"] as? String ?: return null
            val group = m["group"] as? String ?: return null
            val line = m["line"] as? String ?: return null
            Triple(nodeId, group, line)
        } catch (_: Exception) {
            null
        }
    }

    fun lineFields(e: ChatEvent, canonical: String, head: String): Map<String, Any?> = when (e) {
        is ChatEvent.Joined -> mapOf(
            "event" to "Joined", "group" to e.group, "handle" to e.handle, "at" to e.at.toString(),
            "session" to e.session, "seat" to seatFields(e.seat),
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

    @Suppress("UNCHECKED_CAST")
    fun eventOf(m: Map<*, *>, origin: String = "ledger"): ChatEvent {
        val group = str(m, "group")
        val handle = str(m, "handle")
        val at = Instant.parse(str(m, "at"))
        return when (val kind = str(m, "event")) {
            "Joined" -> ChatEvent.Joined(
                group, handle, emptyList(),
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
 * room events in Redis under `chorux:<plane>:ledger:<group>` with atomic CAS
 * chain-head updates and Redis Pub/Sub cross-replica fanout.
 */
class RedisLedgerStore(
    private val plane: String,
    private val group: String,
    private val pool: JedisPool,
    private val nodeId: String = UUID.randomUUID().toString(),
) : LedgerStore {

    private val ledgerKey = "chorux:$plane:ledger:$group"
    private val headKey = "chorux:$plane:head:$group"
    private val roomsKey = roomsKey(plane)
    private val eventsChannel = eventsChannel(plane)

    companion object {
        fun roomsKey(plane: String): String = "chorux:$plane:rooms"
        fun eventsChannel(plane: String): String = "chorux:$plane:room-events"

        fun allRooms(plane: String, pool: JedisPool): Set<String> =
            pool.resource.use { j -> j.smembers(roomsKey(plane)) ?: emptySet() }

        fun hasRoom(plane: String, group: String, pool: JedisPool): Boolean =
            pool.resource.use { j -> j.sismember(roomsKey(plane), group) }
    }

    override fun append(e: ChatEvent, canonical: String, head: String) {
        val line = LedgerCodec.encode(e, canonical, head)
        val env = LedgerCodec.encodeBusEnvelope(nodeId, group, line)
        pool.resource.use { j ->
            val tx = j.multi()
            tx.rpush(ledgerKey, line)
            tx.set(headKey, head)
            tx.sadd(roomsKey, group)
            tx.exec()
            j.publish(eventsChannel, env)
        }
    }

    override fun appendChained(
        e: ChatEvent,
        localHead: String?,
        canonical: String,
        computeHead: (String?, String) -> String,
    ): String {
        repeat(16) {
            pool.resource.use { j ->
                j.watch(headKey)
                val currentHead = j.get(headKey)
                val nextHead = computeHead(currentHead, canonical)
                val line = LedgerCodec.encode(e, canonical, nextHead)
                val tx = j.multi()
                tx.rpush(ledgerKey, line)
                tx.set(headKey, nextHead)
                tx.sadd(roomsKey, group)
                val res = tx.exec()
                if (res != null && res.isNotEmpty()) {
                    val env = LedgerCodec.encodeBusEnvelope(nodeId, group, line)
                    j.publish(eventsChannel, env)
                    return nextHead
                }
            }
        }
        throw IllegalStateException(
            "redis ledger $ledgerKey: CAS contention exceeded 16 retries — refusing unchained write (L10/L11)"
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

    override fun replayTail(limit: Int, onEvent: (ChatEvent) -> Unit): String? {
        val cap = limit.coerceAtLeast(1).toLong()
        val (rawLines, head) = pool.resource.use { j ->
            val lines = j.lrange(ledgerKey, -cap, -1L) ?: emptyList()
            val h = j.get(headKey)
            lines to h
        }
        var lastHead: String? = head
        for (body in rawLines) {
            val (ev, _, h) = LedgerCodec.decode(body, ledgerKey)
            onEvent(ev)
            if (lastHead == null) lastHead = h
        }
        return lastHead
    }

    /**
     * One-shot cutover helper: if Redis has no entries for [group] yet and a
     * legacy JSONL file exists at [legacyFile], verify and import its events
     * into Redis once so cutover from PVC JSONL loses zero history.
     */
    fun seedFromFileIfEmpty(legacyFile: Path) {
        if (!Files.isRegularFile(legacyFile) || Files.size(legacyFile) == 0L) return
        val existingLen = pool.resource.use { j -> j.llen(ledgerKey) }
        if (existingLen > 0L) return
        val legacy = LedgerJournal.open(legacyFile.parent, group)
        val verified = ArrayList<String>()
        val md = MessageDigest.getInstance("SHA-256")
        var prev: String? = null
        val head = legacy.replayEach { ev ->
            val canonical = EventChain.canonicalOf(ev)
            val next = LedgerCodec.sha256(md, prev, canonical)
            verified.add(LedgerCodec.encode(ev, canonical, next))
            prev = next
        } ?: return
        pool.resource.use { j ->
            if (j.llen(ledgerKey) > 0L) return
            val pipe = j.pipelined()
            for (line in verified) pipe.rpush(ledgerKey, line)
            pipe.set(headKey, head)
            pipe.sadd(roomsKey, group)
            pipe.sync()
        }
    }
}
