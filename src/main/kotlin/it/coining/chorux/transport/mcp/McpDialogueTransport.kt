package it.coining.chorux.transport.mcp

import it.coining.chorux.message.ChatEvent
import it.coining.chorux.message.DialogueInbox
import it.coining.chorux.message.EventTransport
import it.coining.chorux.room.HolderLiveness
import it.coining.chorux.room.PlaneRedisStore
import it.coining.chorux.room.RedisLedgerStore
import it.coining.chorux.room.RoomRegistry
import org.springframework.beans.factory.annotation.Autowired
import org.springframework.beans.factory.annotation.Value
import org.springframework.scheduling.annotation.Scheduled
import org.springframework.stereotype.Component
import tools.jackson.databind.ObjectMapper
import java.time.Instant
import java.util.concurrent.ArrayBlockingQueue
import java.util.concurrent.ConcurrentHashMap

/**
 * MCP dialogue carriage for poll-tier seats (docs/10): the direct Said is
 * queued only to the live session holding the addressed seat and drained by
 * that session's pulse. Nothing enters room history, the ledger, or wall taps.
 *
 * When [redisStore] is configured (HA mode), inboxes are backed by bounded
 * Redis Lists (`chorux:<plane>:dialogue:<group>:<session>`) with atomic Lua
 * enqueue and atomic `LRANGE+DEL` drain so a `sayTo` on replica A is drained
 * by the recipient's `pulse` on replica B. In single-node mode, atomic
 * `ConcurrentHashMap.compute` / `computeIfPresent` eliminates TOCTOU races
 * with `release()` and prevents empty-queue leaks.
 */
@Component
class McpDialogueTransport @Autowired constructor(
    private val registry: RoomRegistry,
    private val liveness: HolderLiveness,
    @Value("\${chorux.dialogue-inbox-capacity:64}") private val inboxCapacity: Int,
    @Autowired(required = false) private val redisStore: PlaneRedisStore? = null,
) : EventTransport, DialogueInbox {

    private data class Address(val group: String, val session: String)

    private val inboxes = ConcurrentHashMap<Address, ArrayBlockingQueue<ChatEvent.Said>>()

    init { require(inboxCapacity > 0) { "chorux.dialogue-inbox-capacity must be positive" } }

    /** Direct-only carriage: wall fan-out belongs to the ordinary seam taps. */
    override fun emit(event: ChatEvent) = Unit

    override fun sayTo(event: ChatEvent.Said, nick: String) {
        val session = registry.room(event.group)?.sessionFor(nick)
            ?: throw IllegalArgumentException("UNDELIVERABLE: no occupant '$nick' in ${event.group}")
        check(liveness.lastLife(session) != null) {
            "UNDELIVERABLE: '$nick' in ${event.group} is not held by a live MCP session"
        }
        val store = redisStore
        if (store != null) {
            val payload = encodeSaid(event)
            val ok = store.pool.resource.use { j ->
                val res = j.eval(
                    DIALOGUE_ENQUEUE_LUA,
                    listOf(
                        dialogueKey(store.plane, event.group, session),
                        sessionDialogueKeysKey(store.plane, session),
                        dialogueSessionsKey(store.plane),
                    ),
                    listOf(payload, inboxCapacity.toString(), DIALOGUE_TTL_SECONDS.toString(), session),
                )
                (res as? Number)?.toLong() ?: 0L
            }
            if (ok != 1L) {
                throw IllegalStateException(
                    "UNDELIVERABLE: MCP dialogue inbox full for '$nick' in ${event.group} (capacity $inboxCapacity)",
                )
            }
            return
        }
        val address = Address(event.group, session)
        var accepted = false
        inboxes.compute(address) { _, existing ->
            val q = existing ?: ArrayBlockingQueue(inboxCapacity)
            accepted = q.offer(event)
            q
        }
        if (!accepted) {
            throw IllegalStateException(
                "UNDELIVERABLE: MCP dialogue inbox full for '$nick' in ${event.group} (capacity $inboxCapacity)",
            )
        }
    }

    override fun drain(group: String, session: String): List<ChatEvent.Said> {
        val store = redisStore
        if (store != null) {
            val raw = store.pool.resource.use { j ->
                @Suppress("UNCHECKED_CAST")
                j.eval(
                    DIALOGUE_DRAIN_LUA,
                    listOf(
                        dialogueKey(store.plane, group, session),
                        sessionDialogueKeysKey(store.plane, session),
                    ),
                    emptyList(),
                ) as? List<Any?> ?: emptyList()
            }
            if (raw.isEmpty()) return emptyList()
            return raw.map { decodeSaid(RedisLedgerStore.asString(it)) }
        }
        val direct = mutableListOf<ChatEvent.Said>()
        inboxes.computeIfPresent(Address(group, session)) { _, inbox ->
            inbox.drainTo(direct)
            if (inbox.isEmpty()) null else inbox
        }
        return direct
    }

    fun release(session: String) {
        val store = redisStore
        if (store != null) {
            store.pool.resource.use { j ->
                j.eval(
                    DIALOGUE_RELEASE_LUA,
                    listOf(sessionDialogueKeysKey(store.plane, session), dialogueSessionsKey(store.plane)),
                    listOf(session),
                )
            }
            return
        }
        inboxes.keys.filter { it.session == session }.forEach { inboxes.remove(it) }
    }

    @Scheduled(fixedDelayString = "\${chorux.dialogue-reaper-ms:60000}")
    fun reap() {
        val store = redisStore
        if (store != null) {
            store.pool.resource.use { j ->
                val sessions = j.smembers(dialogueSessionsKey(store.plane)) ?: emptySet()
                for (session in sessions) {
                    if (liveness.lastLife(session, j) == null) {
                        j.eval(
                            DIALOGUE_RELEASE_LUA,
                            listOf(sessionDialogueKeysKey(store.plane, session), dialogueSessionsKey(store.plane)),
                            listOf(session),
                        )
                    }
                }
            }
            return
        }
        inboxes.keys.filter { liveness.lastLife(it.session) == null }.forEach { inboxes.remove(it) }
    }

    private fun encodeSaid(e: ChatEvent.Said): String = MAPPER.writeValueAsString(
        mapOf(
            "group" to e.group,
            "handle" to e.handle,
            "text" to e.text,
            "agentKind" to e.agentKind,
            "formats" to e.formats,
            "links" to e.links,
            "at" to e.at.toString(),
        )
    )

    private fun decodeSaid(raw: String): ChatEvent.Said {
        val m = MAPPER.readValue(raw, Map::class.java)
        return ChatEvent.Said(
            group = m["group"] as String,
            handle = m["handle"] as String,
            text = m["text"] as String,
            agentKind = m["agentKind"] as? String,
            formats = (m["formats"] as? List<*>)?.map { it.toString() } ?: emptyList(),
            links = (m["links"] as? List<*>)?.map { it.toString() } ?: emptyList(),
            at = Instant.parse(m["at"] as String),
        )
    }

    companion object {
        private val MAPPER = ObjectMapper()
        private const val DIALOGUE_TTL_SECONDS = 7L * 24L * 3600L

        private fun dialogueKey(plane: String, group: String, session: String): String =
            "chorux:$plane:dialogue:$group:$session"

        private fun sessionDialogueKeysKey(plane: String, session: String): String =
            "chorux:$plane:dialogue-keys:$session"

        private fun dialogueSessionsKey(plane: String): String =
            "chorux:$plane:dialogue-sessions"

        private val DIALOGUE_ENQUEUE_LUA = """
            if redis.call('LLEN', KEYS[1]) >= tonumber(ARGV[2]) then
              return 0
            end
            redis.call('RPUSH', KEYS[1], ARGV[1])
            redis.call('EXPIRE', KEYS[1], tonumber(ARGV[3]))
            redis.call('SADD', KEYS[2], KEYS[1])
            redis.call('EXPIRE', KEYS[2], tonumber(ARGV[3]))
            redis.call('SADD', KEYS[3], ARGV[4])
            return 1
        """.trimIndent()

        private val DIALOGUE_DRAIN_LUA = """
            local items = redis.call('LRANGE', KEYS[1], 0, -1)
            if #items > 0 then
              redis.call('DEL', KEYS[1])
              redis.call('SREM', KEYS[2], KEYS[1])
            end
            return items
        """.trimIndent()

        private val DIALOGUE_RELEASE_LUA = """
            local keys = redis.call('SMEMBERS', KEYS[1])
            for _, k in ipairs(keys) do
              redis.call('DEL', k)
            end
            redis.call('DEL', KEYS[1])
            redis.call('SREM', KEYS[2], ARGV[1])
            return #keys
        """.trimIndent()
    }
}
