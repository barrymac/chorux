package it.coining.chorux.room

import redis.clients.jedis.JedisPool
import tools.jackson.databind.ObjectMapper
import java.time.Instant

/**
 * C1 — seat claims and lifecycle (L1, L19): ONE live claim per handle,
 * ordinary MUC nick exclusivity; claims are connection-scoped (the
 * session IS agent identity), never per-host. The holder's connection
 * end releases it; no tokens, no admission ceremony, no lease machinery.
 * Event recording stays with the room — this concern owns seat FACTS only.
 *
 * In Redis HA mode, every claim/reclaim/release/conditional-reap mutation runs
 * as an atomic Redis Lua script and corrupt stored claims fail loud (L11) —
 * never masquerading as free seats.
 */
internal class SeatClaims(
    private val group: String,
    private val redis: PlaneRedisStore? = null,
) {
    private val occupants = LinkedHashMap<String, Occupant>()
    private val claims = LinkedHashMap<String, String>()

    internal data class StoredClaim(
        val session: String,
        val occupant: Occupant,
        val rawJson: String? = null,
    )

    private val claimsKey: String? = redis?.let { claimsKey(it.plane, group) }
    private val sessionGroupsPrefix: String? = redis?.let { sessionGroupsPrefix(it.plane) }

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
            out[h] = decodeClaim(h, v)
        }
        return out
    }

    private fun encodeClaim(session: String, occ: Occupant): String =
        MAPPER.writeValueAsString(
            mapOf(
                "session" to session,
                "joinedAt" to occ.joinedAt.toString(),
                "formats" to occ.formats,
                "seatSession" to occ.seatSession,
                "agentKind" to occ.agentKind,
            )
        )

    private fun decodeClaim(handle: String, raw: String): StoredClaim {
        return try {
            val m = MAPPER.readValue(raw, Map::class.java)
            val session = (m["session"] as? String)?.takeIf { it.isNotBlank() }
                ?: throw IllegalStateException("missing or blank 'session' field")
            val joinedAt = (m["joinedAt"] as? String)?.let(Instant::parse)
                ?: throw IllegalStateException("missing or invalid 'joinedAt' field")
            val formats = (m["formats"] as? List<*>)?.map { it.toString() } ?: emptyList()
            val seatSession = m["seatSession"] as? String
            val agentKind = m["agentKind"] as? String
            StoredClaim(session, Occupant(handle, joinedAt, formats, seatSession, agentKind), raw)
        } catch (e: Exception) {
            throw IllegalStateException(
                "corrupt Redis seat claim for '$handle' in '$group' (${e.message}) — " +
                    "refusing to treat corrupt claim as free seat (L1/L11 fail-loud)",
                e,
            )
        }
    }

    /** @return the occupant and whether THIS call was its first claim (the room records Joined exactly then). */
    fun join(
        handle: String,
        session: String,
        formats: List<String> = emptyList(),
        seatSession: String? = null,
        harnessKind: String? = null,
    ): Pair<Occupant, Boolean> {
        val derivedKind = deriveAgentKind(harnessKind)
        if (redis != null) {
            val candidateOcc = Occupant(handle, Instant.now(), formats, seatSession, derivedKind)
            val newJson = encodeClaim(session, candidateOcc)
            val formatsJson = MAPPER.writeValueAsString(formats)
            val res = redis.pool.resource.use { j ->
                @Suppress("UNCHECKED_CAST")
                j.eval(
                    CLAIM_LUA,
                    listOf(claimsKey!!),
                    listOf(
                        handle,
                        session,
                        seatSession.orEmpty(),
                        newJson,
                        formatsJson,
                        derivedKind.orEmpty(),
                        group,
                        sessionGroupsPrefix!!,
                    ),
                ) as List<Any?>
            }
            val status = RedisLedgerStore.asString(res.getOrNull(0))
            val payload = RedisLedgerStore.asString(res.getOrNull(1))
            return when (status) {
                "OK_FIRST" -> decodeClaim(handle, payload).occupant to true
                "OK_RECLAIM" -> decodeClaim(handle, payload).occupant to false
                "CONFLICT" -> throw claimConflict(handle)
                "CORRUPT" -> throw IllegalStateException(
                    "corrupt Redis seat claim for '$handle' in '$group' — refusing to treat corrupt claim as free seat (L1/L11 fail-loud)"
                )
                else -> throw IllegalStateException("unexpected Redis seat claim verdict '$status' for '$handle' in '$group'")
            }
        }
        val holder = claims[handle]
        if (holder != null && holder != session) {
            val ownLineage = !seatSession.isNullOrBlank() && occupants[handle]?.seatSession == seatSession
            if (!ownLineage) throw claimConflict(handle)
            claims[handle] = session
            val existing = occupants[handle]!!
            val updated = existing.copy(
                formats = if (formats.isNotEmpty()) formats else existing.formats,
                agentKind = derivedKind ?: existing.agentKind,
            )
            occupants[handle] = updated
            return updated to false
        }
        claims[handle] = session
        val first = !occupants.containsKey(handle)
        val occ = occupants.getOrPut(handle) { Occupant(handle, Instant.now(), formats, seatSession, derivedKind) }
        val patched = occ.copy(
            seatSession = occ.seatSession ?: seatSession,
            formats = occ.formats.ifEmpty { formats },
            agentKind = occ.agentKind ?: derivedKind,
        )
        val result = if (patched != occ) {
            occupants[handle] = patched
            patched
        } else {
            occ
        }
        return result to first
    }

    /** The speaker's agent_kind discriminant, derived from the claim's harness facts. */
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

    /** Connection end: atomically remove every handle this session held, returning prior claim snapshots for compensation. */
    fun releaseBySessionReturningPrior(session: String): List<StoredClaim> {
        if (redis != null) {
            val res = redis.pool.resource.use { j ->
                @Suppress("UNCHECKED_CAST")
                j.eval(
                    RELEASE_BY_SESSION_LUA,
                    listOf(claimsKey!!, sessionGroupsKey(redis.plane, session)),
                    listOf(session, group),
                ) as List<Any?>
            }
            return parseReleasedPairs(res)
        }
        val handles = claims.filter { it.value == session }.keys.toList()
        return handles.mapNotNull { h ->
            val occ = occupants.remove(h)
            val s = claims.remove(h)
            if (occ != null && s != null) StoredClaim(s, occ) else null
        }
    }

    /**
     * Conditional HA sweep release: atomically verifies in Redis that `liveness[session] <= cutMs`
     * before deleting any claim for [session] in this room, preventing TOCTOU eviction of a
     * connection that touched liveness mid-sweep.
     */
    fun releaseBySessionIfLapsedReturningPrior(session: String, livenessKey: String, cutMs: Long): List<StoredClaim> {
        val store = redis ?: return releaseBySessionReturningPrior(session)
        val res = store.pool.resource.use { j ->
            @Suppress("UNCHECKED_CAST")
            j.eval(
                RELEASE_BY_SESSION_IF_LAPSED_LUA,
                listOf(claimsKey!!, sessionGroupsKey(store.plane, session), livenessKey),
                listOf(session, group, cutMs.toString()),
            ) as List<Any?>
        }
        return parseReleasedPairs(res)
    }

    /** One seat's presence end: atomically releases only if [session] holds [handle], returning prior snapshot for compensation. */
    fun releaseByHandleReturningPrior(handle: String, session: String): StoredClaim? {
        if (redis != null) {
            val res = redis.pool.resource.use { j ->
                @Suppress("UNCHECKED_CAST")
                j.eval(
                    RELEASE_BY_HANDLE_LUA,
                    listOf(claimsKey!!),
                    listOf(handle, session),
                ) as List<Any?>
            }
            val code = (res.getOrNull(0) as? Number)?.toLong() ?: 0L
            return when (code) {
                1L -> decodeClaim(handle, RedisLedgerStore.asString(res.getOrNull(1)))
                0L -> null
                -1L -> throw IllegalStateException(
                    "corrupt Redis seat claim for '$handle' in '$group' — refusing silent drop during release (L11 fail-loud)"
                )
                else -> throw IllegalStateException("unexpected Redis release code $code for '$handle' in '$group'")
            }
        }
        if (claims[handle] != session) return null
        val occ = occupants.remove(handle) ?: return null
        claims.remove(handle)
        return StoredClaim(session, occ)
    }

    /** Compensation helper: restore a claim if ledger sealing failed after release. */
    fun restoreIfAbsent(prior: StoredClaim) {
        if (redis != null) {
            val raw = prior.rawJson ?: encodeClaim(prior.session, prior.occupant)
            redis.pool.resource.use { j ->
                j.eval(
                    RESTORE_CLAIM_LUA,
                    listOf(claimsKey!!, sessionGroupsKey(redis.plane, prior.session)),
                    listOf(prior.occupant.handle, raw, group),
                )
            }
            return
        }
        val h = prior.occupant.handle
        if (!claims.containsKey(h)) {
            claims[h] = prior.session
            occupants[h] = prior.occupant
        }
    }

    fun releaseBySession(session: String): List<String> =
        releaseBySessionReturningPrior(session).map { it.occupant.handle }

    fun releaseByHandle(handle: String, session: String): Boolean =
        releaseByHandleReturningPrior(handle, session) != null

    fun occupantsList(): List<Occupant> =
        if (redis != null) readAllRedisClaims().values.map { it.occupant } else occupants.values.toList()

    fun occupantsCount(): Int =
        if (redis != null) (redis.pool.resource.use { j -> j.hlen(claimsKey!!) }).toInt() else occupants.size

    private fun parseReleasedPairs(res: List<Any?>): List<StoredClaim> {
        if (res.isEmpty()) return emptyList()
        if (RedisLedgerStore.asString(res[0]) == "__CORRUPT__") {
            val h = RedisLedgerStore.asString(res.getOrNull(1))
            throw IllegalStateException(
                "corrupt Redis seat claim for '$h' in '$group' — refusing silent drop during session release (L11 fail-loud)"
            )
        }
        val out = ArrayList<StoredClaim>(res.size / 2)
        var i = 0
        while (i + 1 < res.size) {
            val h = RedisLedgerStore.asString(res[i])
            val raw = RedisLedgerStore.asString(res[i + 1])
            out.add(decodeClaim(h, raw))
            i += 2
        }
        return out
    }

    private fun claimConflict(handle: String): IllegalStateException = IllegalStateException(
        "handle '$handle' is held by another live connection — one live claim per handle " +
        "(L1, MUC nick exclusivity); the holder's disconnect releases it, and a holder silent for " +
        "a full claim window is reaped when you join — so retrying reclaims a dead holder's seat; " +
        "meanwhile join with any free handle (`pulse` shows what is taken) and say your new " +
        "@handle so the others' wake gates follow you; no admission ceremony, no tokens"
    )

    companion object {
        private val MAPPER = ObjectMapper()

        fun claimsKey(plane: String, group: String): String = "chorux:$plane:claims:$group"
        fun sessionGroupsPrefix(plane: String): String = "chorux:$plane:session-groups:"
        fun sessionGroupsKey(plane: String, session: String): String = "${sessionGroupsPrefix(plane)}$session"

        /**
         * Lightweight check for unloaded rooms under Redis mode: returns all groups from
         * [candidateGroups] where [session] currently holds at least one claim.
         */
        fun groupsHeldBySession(plane: String, candidateGroups: Collection<String>, session: String, pool: JedisPool): List<String> {
            if (candidateGroups.isEmpty()) return emptyList()
            val list = candidateGroups.toList()
            val rawMaps = pool.resource.use { j ->
                val pipe = j.pipelined()
                val responses = list.map { g -> g to pipe.hgetAll(claimsKey(plane, g)) }
                pipe.sync()
                responses.map { (g, r) -> g to (r.get() ?: emptyMap()) }
            }
            val matched = ArrayList<String>()
            for ((g, entries) in rawMaps) {
                val holds = entries.values.any { raw ->
                    try {
                        MAPPER.readValue(raw, Map::class.java)["session"] == session
                    } catch (_: Exception) {
                        true // corrupt claim in room — open room so fail-loud surfaces honestly
                    }
                }
                if (holds) matched.add(g)
            }
            return matched
        }

        private val CLAIM_LUA = """
            local raw = redis.call('HGET', KEYS[1], ARGV[1])
            if not raw then
              redis.call('HSET', KEYS[1], ARGV[1], ARGV[4])
              redis.call('SADD', ARGV[8] .. ARGV[2], ARGV[7])
              return {'OK_FIRST', ARGV[4]}
            end
            local ok, cur = pcall(cjson.decode, raw)
            if not ok or type(cur) ~= 'table' or type(cur['session']) ~= 'string' or cur['session'] == '' then
              return {'CORRUPT', raw}
            end
            local curSession = cur['session']
            local curSeatSession = cur['seatSession']
            local reqSession = ARGV[2]
            local reqSeatSession = ARGV[3]
            if curSession ~= reqSession then
              if reqSeatSession == '' or curSeatSession == nil or curSeatSession == cjson.null or curSeatSession ~= reqSeatSession then
                return {'CONFLICT', curSession}
              end
              cur['session'] = reqSession
              if ARGV[5] ~= '[]' then
                cur['formats'] = cjson.decode(ARGV[5])
              end
              if ARGV[6] ~= '' then
                cur['agentKind'] = ARGV[6]
              end
              local updated = cjson.encode(cur)
              redis.call('HSET', KEYS[1], ARGV[1], updated)
              redis.call('SADD', ARGV[8] .. reqSession, ARGV[7])
              return {'OK_RECLAIM', updated}
            end
            if (curSeatSession == nil or curSeatSession == cjson.null or curSeatSession == '') and reqSeatSession ~= '' then
              cur['seatSession'] = reqSeatSession
            end
            local curFormats = cur['formats']
            if (curFormats == nil or curFormats == cjson.null or type(curFormats) ~= 'table' or next(curFormats) == nil) and ARGV[5] ~= '[]' then
              cur['formats'] = cjson.decode(ARGV[5])
            end
            local curKind = cur['agentKind']
            if (curKind == nil or curKind == cjson.null or curKind == '') and ARGV[6] ~= '' then
              cur['agentKind'] = ARGV[6]
            end
            local updated = cjson.encode(cur)
            redis.call('HSET', KEYS[1], ARGV[1], updated)
            redis.call('SADD', ARGV[8] .. reqSession, ARGV[7])
            return {'OK_RECLAIM', updated}
        """.trimIndent()

        private val RELEASE_BY_HANDLE_LUA = """
            local raw = redis.call('HGET', KEYS[1], ARGV[1])
            if not raw then return {0, ''} end
            local ok, cur = pcall(cjson.decode, raw)
            if not ok or type(cur) ~= 'table' or type(cur['session']) ~= 'string' then
              return {-1, raw}
            end
            if cur['session'] ~= ARGV[2] then return {0, ''} end
            redis.call('HDEL', KEYS[1], ARGV[1])
            return {1, raw}
        """.trimIndent()

        private val RELEASE_BY_SESSION_LUA = """
            local all = redis.call('HGETALL', KEYS[1])
            local released = {}
            for i = 1, #all, 2 do
              local h = all[i]
              local raw = all[i + 1]
              local ok, cur = pcall(cjson.decode, raw)
              if not ok or type(cur) ~= 'table' or type(cur['session']) ~= 'string' then
                return {'__CORRUPT__', h, raw}
              end
              if cur['session'] == ARGV[1] then
                redis.call('HDEL', KEYS[1], h)
                table.insert(released, h)
                table.insert(released, raw)
              end
            end
            redis.call('SREM', KEYS[2], ARGV[2])
            return released
        """.trimIndent()

        private val RELEASE_BY_SESSION_IF_LAPSED_LUA = """
            local lv = redis.call('HGET', KEYS[3], ARGV[1])
            if not lv then return {} end
            local ts = tonumber(lv)
            if not ts or ts > tonumber(ARGV[3]) then return {} end
            local all = redis.call('HGETALL', KEYS[1])
            local released = {}
            for i = 1, #all, 2 do
              local h = all[i]
              local raw = all[i + 1]
              local ok, cur = pcall(cjson.decode, raw)
              if not ok or type(cur) ~= 'table' or type(cur['session']) ~= 'string' then
                return {'__CORRUPT__', h, raw}
              end
              if cur['session'] == ARGV[1] then
                redis.call('HDEL', KEYS[1], h)
                table.insert(released, h)
                table.insert(released, raw)
              end
            end
            redis.call('SREM', KEYS[2], ARGV[2])
            return released
        """.trimIndent()

        private val RESTORE_CLAIM_LUA = """
            if redis.call('HEXISTS', KEYS[1], ARGV[1]) == 0 then
              redis.call('HSET', KEYS[1], ARGV[1], ARGV[2])
              redis.call('SADD', KEYS[2], ARGV[3])
              return 1
            end
            return 0
        """.trimIndent()
    }
}
