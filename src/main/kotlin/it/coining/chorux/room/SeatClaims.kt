package it.coining.chorux.room

import tools.jackson.databind.ObjectMapper
import java.time.Instant

/**
 * C1 — seat claims and lifecycle (L1, L19): ONE live claim per handle,
 * ordinary MUC nick exclusivity; claims are connection-scoped (the
 * session IS agent identity), never per-host. The holder's connection
 * end releases it; no tokens, no admission ceremony, no lease machinery.
 * Event recording stays with the room — this concern owns seat FACTS only.
 */
internal class SeatClaims(
    private val group: String,
    private val redis: PlaneRedisStore? = null,
) {
    private val occupants = LinkedHashMap<String, Occupant>()
    private val claims = LinkedHashMap<String, String>()

    private data class StoredClaim(
        val session: String,
        val occupant: Occupant,
    )

    private val claimsKey: String? = redis?.let { "chorux:${it.plane}:claims:$group" }

    private fun readRedisClaim(handle: String): StoredClaim? {
        val store = redis ?: return null
        val raw = store.pool.resource.use { j -> j.hget(claimsKey!!, handle) } ?: return null
        return decodeClaim(handle, raw)
    }

    private fun readAllRedisClaims(): LinkedHashMap<String, StoredClaim> {
        val store = redis ?: return LinkedHashMap()
        val raw = store.pool.resource.use { j -> j.hgetAll(claimsKey!!) } ?: emptyMap()
        val out = LinkedHashMap<String, StoredClaim>(raw.size)
        for ((h, v) in raw) {
            decodeClaim(h, v)?.let { out[h] = it }
        }
        return out
    }

    private fun writeRedisClaim(handle: String, session: String, occ: Occupant) {
        val store = redis ?: return
        val json = MAPPER.writeValueAsString(
            mapOf(
                "session" to session,
                "joinedAt" to occ.joinedAt.toString(),
                "formats" to occ.formats,
                "seatSession" to occ.seatSession,
                "agentKind" to occ.agentKind,
            )
        )
        store.pool.resource.use { j -> j.hset(claimsKey!!, handle, json) }
    }

    private fun deleteRedisClaim(handle: String) {
        val store = redis ?: return
        store.pool.resource.use { j -> j.hdel(claimsKey!!, handle) }
    }

    private fun decodeClaim(handle: String, raw: String): StoredClaim? = try {
        val m = MAPPER.readValue(raw, Map::class.java)
        val session = m["session"] as? String ?: return null
        val joinedAt = (m["joinedAt"] as? String)?.let(Instant::parse) ?: Instant.now()
        val formats = (m["formats"] as? List<*>)?.map { it.toString() } ?: emptyList()
        val seatSession = m["seatSession"] as? String
        val agentKind = m["agentKind"] as? String
        StoredClaim(session, Occupant(handle, joinedAt, formats, seatSession, agentKind))
    } catch (_: Exception) {
        null
    }

    /** @return the occupant and whether THIS call was its first claim (the room records Joined exactly then). */
    fun join(handle: String, session: String, formats: List<String> = emptyList(), seatSession: String? = null, harnessKind: String? = null): Pair<Occupant, Boolean> {
        if (redis != null) {
            val existing = readRedisClaim(handle)
            if (existing != null && existing.session != session) {
                val ownLineage = !seatSession.isNullOrBlank() && existing.occupant.seatSession == seatSession
                if (!ownLineage) {
                    throw IllegalStateException(
                        "handle '$handle' is held by another live connection — one live claim per handle " +
                        "(L1, MUC nick exclusivity); the holder's disconnect releases it, and a holder silent for " +
                        "a full claim window is reaped when you join — so retrying reclaims a dead holder's seat; " +
                        "meanwhile join with any free handle (`pulse` shows what is taken) and say your new " +
                        "@handle so the others' wake gates follow you; no admission ceremony, no tokens"
                    )
                }
                val updated = existing.occupant.copy(
                    formats = if (formats.isNotEmpty()) formats else existing.occupant.formats,
                    agentKind = deriveAgentKind(harnessKind) ?: existing.occupant.agentKind,
                )
                writeRedisClaim(handle, session, updated)
                return updated to false
            }
            val first = existing == null
            val occ = existing?.occupant?.let { cur ->
                cur.copy(
                    seatSession = cur.seatSession ?: seatSession,
                    formats = if (formats.isNotEmpty()) formats else cur.formats,
                    agentKind = deriveAgentKind(harnessKind) ?: cur.agentKind,
                )
            } ?: Occupant(handle, Instant.now(), formats, seatSession, deriveAgentKind(harnessKind))
            writeRedisClaim(handle, session, occ)
            return occ to first
        }
        val holder = claims[handle]
        if (holder != null && holder != session) {
            val ownLineage = !seatSession.isNullOrBlank() && occupants[handle]?.seatSession == seatSession
            if (!ownLineage) {
                throw IllegalStateException(
                    "handle '$handle' is held by another live connection — one live claim per handle " +
                    "(L1, MUC nick exclusivity); the holder's disconnect releases it, and a holder silent for " +
                    "a full claim window is reaped when you join — so retrying reclaims a dead holder's seat; " +
                    "meanwhile join with any free handle (`pulse` shows what is taken) and say your new " +
                    "@handle so the others' wake gates follow you; no admission ceremony, no tokens"
                )
            }
            claims[handle] = session
            val existing = occupants[handle]!!
            val updated = existing.copy(
                formats = if (formats.isNotEmpty()) formats else existing.formats,
                agentKind = deriveAgentKind(harnessKind) ?: existing.agentKind,
            )
            occupants[handle] = updated
            return updated to false
        }
        claims[handle] = session
        val first = !occupants.containsKey(handle)
        val occ = occupants.getOrPut(handle) { Occupant(handle, Instant.now(), formats, seatSession, deriveAgentKind(harnessKind)) }
        if (seatSession != null && occ.seatSession == null) occupants[handle] = occ.copy(seatSession = seatSession)
        return occ to first
    }

    /** The speaker's agent_kind discriminant, derived from the claim's harness facts:
     *  the task/exec harnesses are session-agents (an agent's own working session),
     *  the relay/bridge/webhook harnesses are service-agents (infrastructure speaking).
     *  Null passes through as honest unknown (a claim without declared facts). */
    fun agentKindOf(handle: String): String? =
        if (redis != null) readRedisClaim(handle)?.occupant?.agentKind else occupants[handle]?.agentKind

    private fun deriveAgentKind(harnessKind: String?): String? = when {
        harnessKind == null -> null
        listOf("opencode-serve", "pi-engine", "omo-rpc").any { harnessKind.startsWith(it) } -> "session-agent"
        else -> "service-agent"
    }

    /** Say-as-held (L19): a connection may speak only as a handle its connection holds. */
    fun requireHeld(handle: String, session: String) {
        val holder = if (redis != null) {
            val cur = readRedisClaim(handle)
                ?: throw IllegalArgumentException(
                    "not in room '$group': $handle — join first (one call, reflexive): the first join forms " +
                    "the group, so nothing needs creating first; and if your connection re-handshook, your claim " +
                    "lapsed with it (claims are connection-scoped, L19) — re-join with your declared seatSession " +
                    "(the lineage revival, one call) and the seat is yours again; then retry the say once"
                )
            cur.session
        } else {
            require(handle in occupants) {
                "not in room '$group': $handle — join first (one call, reflexive): the first join forms " +
                "the group, so nothing needs creating first; and if your connection re-handshook, your claim " +
                "lapsed with it (claims are connection-scoped, L19) — re-join with your declared seatSession " +
                "(the lineage revival, one call) and the seat is yours again; then retry the say once"
            }
            claims[handle]
        }
        if (holder != session) throw IllegalStateException(
            "say-as-held refused: this connection does not hold '$handle' — one live claim per handle (L1); " +
            "L19: the session is agent identity; claim your seat with join, then speak as it; if your " +
            "earlier connection ended (or its claim window lapsed), its claim ended with it — join again " +
            "on this connection and the seat is yours"
        )
    }

    /** Resolve one live seat to its holding connection for an occupant-addressed route. */
    fun sessionFor(handle: String): String? =
        if (redis != null) readRedisClaim(handle)?.session else claims[handle]

    /** Connection end: every handle this connection held — the room records one Left each. */
    fun releaseBySession(session: String): List<String> {
        if (redis != null) {
            val matched = readAllRedisClaims().filterValues { it.session == session }.keys.toList()
            matched.forEach(::deleteRedisClaim)
            return matched
        }
        return claims.filter { it.value == session }.keys.toList().onEach(::releaseHeld)
    }

    /** One seat's presence end (the rail mirror): only when this connection holds the handle. */
    fun releaseByHandle(handle: String, session: String): Boolean {
        if (redis != null) {
            val cur = readRedisClaim(handle) ?: return false
            if (cur.session != session) return false
            deleteRedisClaim(handle)
            return true
        }
        if (claims[handle] != session) return false
        releaseHeld(handle)
        return true
    }

    fun occupantsList(): List<Occupant> =
        if (redis != null) readAllRedisClaims().values.map { it.occupant } else occupants.values.toList()

    fun occupantsCount(): Int =
        if (redis != null) (redis.pool.resource.use { j -> j.hlen(claimsKey!!) }).toInt() else occupants.size

    private fun releaseHeld(handle: String) {
        claims.remove(handle)
        occupants.remove(handle)
    }

    companion object {
        private val MAPPER = ObjectMapper()
    }
}
