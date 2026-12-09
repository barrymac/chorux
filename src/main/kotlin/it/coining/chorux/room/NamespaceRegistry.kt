package it.coining.chorux.room

import it.coining.chorux.message.ChatEvent
import org.slf4j.LoggerFactory
import org.springframework.scheduling.annotation.Scheduled
import redis.clients.jedis.Jedis
import redis.clients.jedis.JedisPool
import tools.jackson.databind.ObjectMapper
import java.nio.file.Files
import java.nio.file.Path
import java.time.Duration
import java.time.Instant
import java.util.LinkedHashMap

/**
 * The namespace registry (docs/02) — the plane's remembered namespace, a
 * MATERIALIZED VIEW over the room journals: **the log is the truth; this
 * registry is a cache.** One shared store per plane; the room daemon is its
 * only writer (single-writer per plane — no consensus, no gossip, no
 * federation); ears and hosts read it and refresh through the pub/sub
 * channel. A stale view is not a split brain: refresh, never reconcile.
 *
 * What it remembers per nick (one canonical HASH record — the address
 * microformat's resolution contract):
 * `session` (the DURABLE session id — harness session when declared, the
 * claiming connection's id otherwise), `harness_kind` + `harness_address`
 * + `session` (the decomposed activation target), `host`, `lifecycle`
 * (ONE field: active | idle | elder | dead_lettered — no boolean flags),
 * `last_active`, `owner` (a reference — revival vs duplicate stays
 * distinguishable), `first_seen`, and on retirement `retired_at` +
 * `retirement_evidence` (a tombstone with evidence, kept until compaction),
 * plus the ROOMS the nick holds memberships in (the roster — the boot
 * re-seat's source: a respawned host reads what its sessions held).
 *
 * Key layout (keys never cross planes):
 * - `chorux:<plane>:nick:<nick>`       — the canonical record (HASH)
 * - `chorux:<plane>:session:<sid>`     — reverse index: session -> nick
 * - `chorux:<plane>:rooms:<nick>`      — the nick's room memberships (SET)
 * - `chorux:<plane>:state:<lifecycle>` — the four state SETs
 * - `chorux:<plane>:events`            — the pub/sub channel
 * (claim/wake/release/retirement, plus `compacted` and `rebuilt` notices)
 *
 * Lifecycle law: a claim is `active`; silence past the active window (still
 * seated) decays to `idle`; a release (`Left`) is `elder` — disconnected but
 * still activatable, TTL'd by the horizon; retirement (`Retired`, with
 * evidence) is `dead_lettered`, terminal until compaction. Elders and
 * tombstones past the horizon are compacted — the nick frees, zero residue.
 * Idle entries are never compacted: a seated nick may still hold its claim,
 * and the room's own reaper owns its release. A transport-orphaned ACTIVE —
 * its holder connection GONE a full claim window, the same clock the room
 * reaps claims by — ages to `elder` at the sweep and carries the horizon TTL:
 * never held past the window as an unclaimable active, and never outside the
 * elder law either (LIVE and UNKNOWABLE connections are never guessed about).
 *
 * Rebuild: on startup the daemon WIPES this plane's keys and re-derives the
 * namespace from the verified journals (sorted by event time), then sweeps —
 * zero loss by construction, because the journals are the only truth and the
 * fold is the same code the live feed uses. A `rebuilt` notice goes out on
 * the channel so every cache re-derives.
 *
 * Failure doctrine (L11 with the cache law): BOOT fails loud — a configured
 * registry that cannot be rebuilt refuses the startup, exactly like the
 * journal. A runtime derive failure is a STALE CACHE, not a lost event: the
 * journal still holds the truth, the entry heals on the next rebuild, and
 * the failure is logged loud. The duplicate-refusal READ fails loud too — a
 * join that cannot be checked against the plane is refused rather than
 * silently waved through; existing seats keep working either way.
 */
class NamespaceRegistry(
    val plane: String,
    private val horizon: Duration,
    private val activeWindow: Duration,
    /** The ledger dir the rebuild replays; null = in-memory day one (no journals, nothing to re-derive). */
    private val ledgerDir: Path?,
    private val pool: JedisPool,
    /** The holder-connection clock (L19, docs/11), consulted by the sweep's
     *  claim-window aging: GONE (no life within the claim window) is the
     *  room's own no-live-claim verdict, and an ACTIVE record keyed on that
     *  dead connection ages out of active. Null = no oracle wired — nothing
     *  is ever aged on a guess, the active-window decay alone owns the actives
     *  (the law as it stood before the aging existed). */
    private val connections: ((String, Instant) -> ConnectionState)? = null,
    private val reconcileRedisClaims: Boolean = false,
) {
    private val log = LoggerFactory.getLogger(NamespaceRegistry::class.java)
    private val mapper = ObjectMapper()

    init {
        require(plane.isNotBlank()) {
            "chorux.namespace.plane must be a non-empty name — every registry key is scoped by it (fail loud, no default)"
        }
        require(!horizon.isNegative && !horizon.isZero) {
            "chorux.namespace.horizon must be a positive ISO-8601 duration, got '$horizon' — " +
                "a horizon of nothing would compact every elder the moment it released"
        }
        require(!activeWindow.isNegative && !activeWindow.isZero) {
            "chorux.namespace.active-window must be a positive ISO-8601 duration, got '$activeWindow'"
        }
        require(activeWindow <= horizon) {
            "chorux.namespace.active-window ($activeWindow) must not exceed chorux.namespace.horizon ($horizon) — " +
                "a seat cannot go idle after it has already gone past the horizon that keeps it"
        }
    }

    /** One remembered nick, as the read surface serves it. */
    data class NamespaceEntry(
        val nick: String,
        val session: String?,
        val harnessKind: String?,
        val harnessAddress: String?,
        val host: String?,
        /** The rooms this nick holds memberships in — the roster a boot's
         *  re-seat reads (a membership joins on `Joined`, leaves on `Left`
         *  or `Retired`). */
        val rooms: Set<String>,
        val lifecycle: String,
        val lastActive: Instant,
        val owner: String?,
        val firstSeen: Instant,
        val retiredAt: Instant?,
        val retirementEvidence: String?,
    )

    // ── the fold: ONE derivation shared by the live feed and the rebuild ──

    /**
     * The live event feed. Called by the room AFTER the journal append — the
     * truth is sealed first, the cache follows. Never throws: a Redis failure
     * here is staleness, logged loud, healed by the next rebuild.
     */
    @Synchronized
    fun derive(e: ChatEvent) {
        try {
            pool.resource.use { j -> deriveOne(j, e) }
        } catch (t: Throwable) {
            log.error(
                "namespace registry: derive failed in plane '{}' for {} — the journal stays the truth, " +
                    "this entry goes stale until the next rebuild (the cache law, docs/02)",
                plane, e, t,
            )
        }
    }

    private fun deriveOne(j: Jedis, e: ChatEvent) {
        when (e) {
            is ChatEvent.Joined -> claim(j, e)
            is ChatEvent.Said -> wake(j, e)
            is ChatEvent.Thought -> wake(j, e)
            is ChatEvent.Left -> release(j, e)
            is ChatEvent.Retired -> retire(j, e)
        }
    }

    /** A claim: the latest declaration replaces the record (absent = unknown, never stale). */
    private fun claim(j: Jedis, e: ChatEvent.Joined) {
        val nick = e.handle
        val effective = e.seat?.session ?: e.session
        val key = nickKey(nick)
        val old = j.hgetAll(key)

        // one session, one nick: a session that moves nicks makes the old nick forget it
        if (effective != null) {
            val prevNick = j.get(sessionKey(effective))
            if (prevNick != null && prevNick != nick) j.hdel(nickKey(prevNick), "session")
            j.set(sessionKey(effective), nick)
        }
        // and the nick's previous session stops pointing here
        val oldSession = old["session"]
        if (oldSession != null && oldSession != effective) j.del(sessionKey(oldSession))

        if (effective != null) j.hset(key, mapOf("session" to effective)) else j.hdel(key, "session")
        val facts = e.seat
        listOf("harness_kind" to facts?.harnessKind, "harness_address" to facts?.harnessAddress,
            "host" to facts?.host, "owner" to facts?.owner).forEach { (f, v) ->
            if (v != null) j.hset(key, mapOf(f to v)) else if (old.containsKey(f)) j.hdel(key, f)
        }
        j.hset(key, mapOf("lifecycle" to ACTIVE, "last_active" to e.at.toString()))
        j.hsetnx(key, "first_seen", e.at.toString())
        j.hdel(key, "retired_at", "retirement_evidence") // a revival clears the tombstone
        moveState(j, nick, ACTIVE)
        unexpire(j, key, effective) // a live record carries no TTL
        j.sadd(roomsKey(nick), e.group) // the membership: this nick stands in this room
        publish(j, "claim", nick, effective, e.at)
    }

    /** A wake: any act is life — last_active moves, and life restores an idle/elder seat to active. */
    private fun wake(j: Jedis, e: ChatEvent) {
        val key = nickKey(e.handle)
        val cur = j.hgetAll(key)
        if (cur.isEmpty()) {
            log.warn(
                "namespace registry: wake for unknown nick '{}' in plane '{}' — the claim write must have failed; " +
                    "refusing to fabricate a registry entry (the journal is the truth, not a guess)",
                e.handle, plane,
            )
            return
        }
        j.hset(key, mapOf("last_active" to e.at.toString()))
        val lifecycle = cur["lifecycle"]
        if (lifecycle == IDLE || lifecycle == ELDER) {
            j.hset(key, mapOf("lifecycle" to ACTIVE))
            moveState(j, e.handle, ACTIVE)
            unexpire(j, key, cur["session"])
        }
        publish(j, "wake", e.handle, cur["session"], e.at)
    }

    /** A release: disconnected is elder, not death — still activatable, TTL'd by the horizon. */
    private fun release(j: Jedis, e: ChatEvent.Left) {
        val key = nickKey(e.handle)
        val cur = j.hgetAll(key)
        if (cur.isEmpty()) {
            log.warn(
                "namespace registry: release for unknown nick '{}' in plane '{}' — the claim write must have failed; " +
                    "nothing to release in the cache (the journal is the truth)",
                e.handle, plane,
            )
            return
        }
        if (cur["lifecycle"] == DEAD_LETTERED) { // terminal: a late Left changes nothing
            publish(j, "release", e.handle, cur["session"], e.at)
            return
        }
        j.hset(key, mapOf("lifecycle" to ELDER))
        moveState(j, e.handle, ELDER)
        expireAt(j, key, cur["session"], lastActiveOf(cur).plus(horizon))
        j.srem(roomsKey(e.handle), e.group) // the claim ends: the membership leaves the roster
        publish(j, "release", e.handle, cur["session"], e.at)
    }

    /** A retirement: the terminal tombstone, evidence verbatim, kept until compaction. */
    private fun retire(j: Jedis, e: ChatEvent.Retired) {
        val key = nickKey(e.handle)
        if (j.hgetAll(key).isEmpty()) j.hsetnx(key, "first_seen", e.at.toString())
        val fields = LinkedHashMap<String, String>()
        fields["lifecycle"] = DEAD_LETTERED
        fields["retired_at"] = e.at.toString()
        fields["retirement_evidence"] = e.evidence
        if (e.session != null) {
            fields["session"] = e.session
            j.set(sessionKey(e.session), e.handle) // the precision form keeps resolving until compaction
        }
        j.hset(key, fields)
        moveState(j, e.handle, DEAD_LETTERED)
        expireAt(j, key, j.hgetAll(key)["session"], e.at.plus(horizon))
        j.srem(roomsKey(e.handle), e.group) // the retirement ends this room's membership
        publish(j, "retirement", e.handle, e.session, e.at)
    }

    // ── the known-nick law (docs/02): live OR remembered refuses a new session ──

    /**
     * The plane's duplicate law: a nick known to the plane — LIVE or
     * remembered (idle, elder, or an uncompacted tombstone) — is refused to a
     * NEW session; the claimant invents a fresh nick (one is minted into the
     * refusal). The SAME session re-claims its own nick: a revival, not a
     * duplicate. A store failure refuses the join loud — an unchecked claim
     * is never waved through.
     */
    fun requireClaimable(nick: String, session: String?) {
        // Transport-mirror handles (`rail/*`) reflect remote XMPP MUC occupants
        // onto this plane; the remote plane enforces local lineage, so dead-lettering
        // `rail/*` here breaks cross-plane XMPP federation for the full horizon.
        if (nick.startsWith("rail/")) return
        val (entry, fresh) = try {
            pool.resource.use { j -> j.hgetAll(nickKey(nick)) to mintNick(j, nick) }
        } catch (t: Throwable) {
            throw IllegalStateException(
                "namespace registry unreachable for plane '$plane' — cannot verify nick '$nick' " +
                    "(${t::class.simpleName}: ${t.message}) — the plane's duplicate law cannot be enforced, " +
                    "so this join is refused loud rather than waved through (L11). Existing seats still work; " +
                    "retry when the store answers",
                t,
            )
        }
        if (entry.isEmpty()) return
        if (session != null && entry["session"] == session) return // revival: the same session re-claims its nick
        throw IllegalStateException(
            "nick '$nick' is known to plane '$plane' (lifecycle: ${entry["lifecycle"]}, " +
                "session: ${entry["session"] ?: "unknown"}) — one nick per session lineage: the SAME session " +
                "may re-claim it (a revival, the claim IS the identity), a new session invents a fresh nick — " +
                "try '$fresh'. Known nicks expire $horizon after their last life (elders) or their retirement " +
                "(tombstones); pulse the room to see who stands there now"
        )
    }

    /**
     * The structured mint (docs/02): `<base>-2`, `<base>-3`, … — checked
     * against the registry, bounded, never a collision loop. A saturated
     * base fails loud instead of looping.
     */
    fun mintNick(base: String): String =
        pool.resource.use { j -> mintNick(j, base) }

    private fun mintNick(j: Jedis, base: String): String {
        val b = base.ifBlank { "agent" }
        for (n in 2..MINT_BOUND) {
            val candidate = "$b-$n"
            if (j.hgetAll(nickKey(candidate)).isEmpty()) return candidate
        }
        throw IllegalStateException(
            "cannot mint a fresh nick from '$base' in plane '$plane' — $MINT_BOUND structured candidates " +
                "all taken; the namespace is saturated for this base (fail loud, never a collision loop)"
        )
    }

    // ── the sweep: decay, TTL hygiene, compaction ──

    /** The sweep's cadence is an operational knob, not a law (the holder-reaper precedent). */
    @Scheduled(fixedDelayString = "\${chorux.namespace.sweep-ms:60000}")
    @Synchronized
    fun sweep() = sweep(Instant.now())

    /**
     * One sweep pass, deterministic for a given `now` (tests pass an explicit
     * instant; nothing sleeps): active decays to idle past the active
     * window; a transport-orphaned active (holder connection GONE a full
     * claim window) ages to elder, TTL'd by the horizon; elders and
     * tombstones past the horizon are compacted (record, reverse index and
     * state membership deleted, one `compacted` notice each); state sets are
     * reconciled against records a Redis TTL already removed. Idle is never
     * compacted — a seated nick may still hold its claim, and the room's own
     * reaper owns its release.
     */
    @Synchronized
    fun sweep(now: Instant) {
        try {
            pool.resource.use { j ->
                if (reconcileRedisClaims) {
                    val lockKey = "chorux:$plane:sweep-lock"
                    val acquired = j.set(lockKey, "1", redis.clients.jedis.params.SetParams().nx().ex(30L))
                    if (acquired != "OK") return
                }
                sweepOne(j, now, connections)
            }
        } catch (t: Throwable) {
            log.error("namespace registry: sweep failed in plane '{}' — decay/compaction deferred to the next tick (cache doctrine)", plane, t)
        }
    }

    private fun sweepOne(j: Jedis, now: Instant, connections: ((String, Instant) -> ConnectionState)?) {
        // decay and claim-window aging, on the actives
        for (nick in j.smembers(stateKey(ACTIVE))) {
            val cur = j.hgetAll(nickKey(nick))
            if (cur.isEmpty()) { j.srem(stateKey(ACTIVE), nick); continue } // TTL hygiene
            // claim-window aging: an ACTIVE whose holder connection is GONE
            // (no life within the claim window — the same clock the room reaps
            // claims by, docs/11/L19) is a transport orphan. It ages out of
            // active NOW, into the elder law: horizon TTL from its last life,
            // compaction with the elders, and the remembered refusal a new
            // session still meets is the elder's own — never a full-horizon
            // unclaimable active. LIVE and UNKNOWABLE (a durable session id
            // the clock never sees) are never guessed about; the active-window
            // decay below owns them.
            val session = cur["session"]
            if (session != null && connections?.invoke(session, now) == ConnectionState.GONE) {
                j.hset(nickKey(nick), mapOf("lifecycle" to ELDER))
                moveState(j, nick, ELDER)
                expireAt(j, nickKey(nick), session, lastActiveOf(cur).plus(horizon))
                publish(j, "release", nick, session, now)
                continue
            }
            if (reconcileRedisClaims) {
                val rooms = j.smembers(roomsKey(nick)) ?: emptySet()
                val hasLiveClaim = rooms.any { g -> j.hexists("chorux:$plane:claims:$g", nick) }
                if (!hasLiveClaim) {
                    j.hset(nickKey(nick), mapOf("lifecycle" to ELDER))
                    moveState(j, nick, ELDER)
                    expireAt(j, nick, session, lastActiveOf(cur).plus(horizon))
                    publish(j, "release", nick, session, now)
                    continue
                }
            }
            if (lastActiveOf(cur).plus(activeWindow) <= now) {
                j.hset(nickKey(nick), mapOf("lifecycle" to IDLE))
                moveState(j, nick, IDLE)
                unexpire(j, nick, cur["session"])
            }
        }
        // Under shared Redis SeatClaims, claim-less idle nicks enter the graceful
        // long-tail elder window (full horizon, e.g. P7D) instead of staying immortal
        // in idle forever; live-claimed idle nicks stay idle untouched.
        if (reconcileRedisClaims) {
            for (nick in j.smembers(stateKey(IDLE))) {
                val cur = j.hgetAll(nickKey(nick))
                if (cur.isEmpty()) { j.srem(stateKey(IDLE), nick); continue }
                val rooms = j.smembers(roomsKey(nick)) ?: emptySet()
                val hasLiveClaim = rooms.any { g -> j.hexists("chorux:$plane:claims:$g", nick) }
                if (!hasLiveClaim) {
                    val session = cur["session"]
                    j.hset(nickKey(nick), mapOf("lifecycle" to ELDER))
                    moveState(j, nick, ELDER)
                    expireAt(j, nick, session, lastActiveOf(cur).plus(horizon))
                    publish(j, "release", nick, session, now)
                }
            }
        }
        // compaction: elders past the horizon free the nick, zero residue
        for (nick in j.smembers(stateKey(ELDER))) {
            val cur = j.hgetAll(nickKey(nick))
            if (cur.isEmpty()) { j.srem(stateKey(ELDER), nick); continue }
            if (lastActiveOf(cur).plus(horizon) <= now) compact(j, nick, cur["session"], now)
        }
        // compaction: tombstones are kept until the horizon, then go with their evidence
        for (nick in j.smembers(stateKey(DEAD_LETTERED))) {
            val cur = j.hgetAll(nickKey(nick))
            if (cur.isEmpty()) { j.srem(stateKey(DEAD_LETTERED), nick); continue }
            val retiredAt = cur["retired_at"]?.let(Instant::parse) ?: continue
            if (retiredAt.plus(horizon) <= now) compact(j, nick, cur["session"], now)
        }
    }

    /** Expire one remembered nick entirely: the record, the reverse index, the memberships, the state membership. */
    private fun compact(j: Jedis, nick: String, session: String?, now: Instant) {
        j.del(nickKey(nick))
        if (session != null) j.del(sessionKey(session))
        j.del(roomsKey(nick))
        STATES.forEach { j.srem(stateKey(it), nick) }
        publish(j, "compacted", nick, session, now)
    }

    // ── the rebuild: the log is the truth, the registry re-derives from it ──

    /**
     * Rebuild the plane's namespace from the verified journals: WIPE this
     * plane's keys, fold EVERY event of EVERY room journal (sorted by event
     * time) through the same derivation the live feed uses, sweep to
     * as-of-now, and announce `rebuilt` on the channel so every cache
     * re-derives. Zero loss by construction — the fold is one code path.
     *
     * BOOT-time contract: any failure throws (L11 — a configured registry
     * that cannot be rebuilt refuses the startup, exactly like the journal).
     */
    private class RebuildRecord(
        var session: String? = null,
        var harnessKind: String? = null,
        var harnessAddress: String? = null,
        var host: String? = null,
        var owner: String? = null,
        var lifecycle: String = ACTIVE,
        var lastActive: Instant = Instant.EPOCH,
        var firstSeen: Instant? = null,
        var retiredAt: Instant? = null,
        var retirementEvidence: String? = null,
        var expireDeadline: Instant? = null,
        val rooms: LinkedHashSet<String> = LinkedHashSet(),
    )

    @Synchronized
    fun rebuild(now: Instant = Instant.now()) {
        val events = journalEvents()
        val nicks = LinkedHashMap<String, RebuildRecord>()
        val sessionToNick = HashMap<String, String>()

        for (e in events) {
            when (e) {
                is ChatEvent.Joined -> {
                    val nick = e.handle
                    val effective = e.seat?.session ?: e.session
                    val rec = nicks.getOrPut(nick) { RebuildRecord() }
                    if (effective != null) {
                        val prevNick = sessionToNick[effective]
                        if (prevNick != null && prevNick != nick) {
                            nicks[prevNick]?.session = null
                        }
                        sessionToNick[effective] = nick
                    }
                    val oldSession = rec.session
                    if (oldSession != null && oldSession != effective && sessionToNick[oldSession] == nick) {
                        sessionToNick.remove(oldSession)
                    }
                    rec.session = effective
                    val facts = e.seat
                    rec.harnessKind = facts?.harnessKind
                    rec.harnessAddress = facts?.harnessAddress
                    rec.host = facts?.host
                    rec.owner = facts?.owner
                    rec.lifecycle = ACTIVE
                    rec.lastActive = e.at
                    if (rec.firstSeen == null) rec.firstSeen = e.at
                    rec.retiredAt = null
                    rec.retirementEvidence = null
                    rec.expireDeadline = null
                    rec.rooms.add(e.group)
                }
                is ChatEvent.Said, is ChatEvent.Thought -> {
                    val rec = nicks[e.handle]
                    if (rec == null) {
                        log.warn(
                            "namespace registry: wake for unknown nick '{}' in plane '{}' — the claim write must have failed; " +
                                "refusing to fabricate a registry entry (the journal is the truth, not a guess)",
                            e.handle, plane,
                        )
                        continue
                    }
                    rec.lastActive = e.at
                    if (rec.lifecycle == IDLE || rec.lifecycle == ELDER) {
                        rec.lifecycle = ACTIVE
                        rec.expireDeadline = null
                    }
                }
                is ChatEvent.Left -> {
                    val rec = nicks[e.handle]
                    if (rec == null) {
                        log.warn(
                            "namespace registry: release for unknown nick '{}' in plane '{}' — the claim write must have failed; " +
                                "nothing to release in the cache (the journal is the truth)",
                            e.handle, plane,
                        )
                        continue
                    }
                    if (rec.lifecycle == DEAD_LETTERED) continue
                    rec.lifecycle = ELDER
                    rec.expireDeadline = rec.lastActive.plus(horizon)
                    rec.rooms.remove(e.group)
                }
                is ChatEvent.Retired -> {
                    val rec = nicks.getOrPut(e.handle) {
                        RebuildRecord(firstSeen = e.at, lastActive = e.at)
                    }
                    if (rec.firstSeen == null) rec.firstSeen = e.at
                    rec.lifecycle = DEAD_LETTERED
                    rec.retiredAt = e.at
                    rec.retirementEvidence = e.evidence
                    if (e.session != null) {
                        rec.session = e.session
                        sessionToNick[e.session] = e.handle
                    }
                    rec.expireDeadline = e.at.plus(horizon)
                    rec.rooms.remove(e.group)
                }
            }
        }

        val it = nicks.entries.iterator()
        while (it.hasNext()) {
            val (nick, rec) = it.next()
            when (rec.lifecycle) {
                ACTIVE -> if (rec.lastActive.plus(activeWindow) <= now) {
                    rec.lifecycle = IDLE
                    rec.expireDeadline = null
                }
                ELDER -> if (rec.lastActive.plus(horizon) <= now) {
                    rec.session?.let { s -> if (sessionToNick[s] == nick) sessionToNick.remove(s) }
                    it.remove()
                }
                DEAD_LETTERED -> {
                    val retiredAt = rec.retiredAt
                    if (retiredAt != null && retiredAt.plus(horizon) <= now) {
                        rec.session?.let { s -> if (sessionToNick[s] == nick) sessionToNick.remove(s) }
                        it.remove()
                    }
                }
            }
        }

        pool.resource.use { j ->
            val existingNicks = LinkedHashSet<String>()
            val readStates = j.pipelined()
            val stateResponses = STATES.map { readStates.smembers(stateKey(it)) }
            readStates.sync()
            stateResponses.forEach { r -> existingNicks.addAll(r.get()) }

            val existingSessions = LinkedHashSet<String>()
            if (existingNicks.isNotEmpty()) {
                val readSessions = j.pipelined()
                val sessResponses = existingNicks.map { readSessions.hget(nickKey(it), "session") }
                readSessions.sync()
                sessResponses.mapNotNull { it.get() }.forEach { existingSessions.add(it) }
            }

            val writePipe = j.pipelined()
            for (nick in existingNicks) {
                writePipe.del(nickKey(nick))
                writePipe.del(roomsKey(nick))
            }
            for (sess in existingSessions) {
                writePipe.del(sessionKey(sess))
            }
            STATES.forEach { writePipe.del(stateKey(it)) }

            val wallNow = Instant.now()
            for ((nick, rec) in nicks) {
                val fields = LinkedHashMap<String, String>()
                fields["lifecycle"] = rec.lifecycle
                fields["last_active"] = rec.lastActive.toString()
                fields["first_seen"] = (rec.firstSeen ?: rec.lastActive).toString()
                rec.session?.let { fields["session"] = it }
                rec.harnessKind?.let { fields["harness_kind"] = it }
                rec.harnessAddress?.let { fields["harness_address"] = it }
                rec.host?.let { fields["host"] = it }
                rec.owner?.let { fields["owner"] = it }
                rec.retiredAt?.let { fields["retired_at"] = it.toString() }
                rec.retirementEvidence?.let { fields["retirement_evidence"] = it }

                val key = nickKey(nick)
                writePipe.hset(key, fields)
                writePipe.sadd(stateKey(rec.lifecycle), nick)
                if (rec.rooms.isNotEmpty()) {
                    writePipe.sadd(roomsKey(nick), *rec.rooms.toTypedArray())
                }
                val sess = rec.session
                if (sess != null && sessionToNick[sess] == nick) {
                    writePipe.set(sessionKey(sess), nick)
                }
                val deadline = rec.expireDeadline
                if (deadline != null) {
                    val remaining = Duration.between(wallNow, deadline).seconds
                    if (remaining > 0) {
                        writePipe.expire(key, remaining)
                        if (sess != null && sessionToNick[sess] == nick) {
                            writePipe.expire(sessionKey(sess), remaining)
                        }
                    }
                }
            }
            writePipe.sync()
            publish(j, "rebuilt", null, null, now, mapOf("events" to events.size))
        }
    }

    /**
     * Every room journal in the ledger dir, replayed and verified, flattened
     * into one event stream ordered by event time (ties broken by file then
     * position — deterministic). Replay failures propagate: a tampered
     * journal refuses the rebuild, exactly as it refuses the room.
     */
    private fun journalEvents(): List<ChatEvent> {
        val dir = ledgerDir ?: return emptyList()
        if (!Files.isDirectory(dir)) return emptyList()
        val files = Files.list(dir).use { s ->
            s.filter { it.fileName.toString().endsWith(JOURNAL_SUFFIX) }.sorted().toList()
        }
        val tagged = ArrayList<Triple<Instant, Pair<String, Int>, ChatEvent>>()
        for (file in files) {
            val group = file.fileName.toString().removeSuffix(JOURNAL_SUFFIX)
            LedgerJournal.open(dir, group).replay().events
                .forEachIndexed { i, e -> tagged.add(Triple(e.at, file.toString() to i, e)) }
        }
        return tagged.sortedWith(compareBy({ it.first }, { it.second.first }, { it.second.second }))
            .map { it.third }
    }

    // ── the read surface (docs/02: the registry's read contract) ──

    /** Resolve one nick; null when unknown or compacted past the horizon. */
    fun entry(nick: String): NamespaceEntry? = try {
        pool.resource.use { j -> entryOf(nick, j.hgetAll(nickKey(nick)), j.smembers(roomsKey(nick))) }
    } catch (t: Throwable) {
        throw IllegalStateException(
            "namespace registry unreachable for plane '$plane' (${t::class.simpleName}: ${t.message}) — " +
                "the read surface refuses loud rather than serving a guess (L11)",
            t,
        )
    }

    /** The remembered namespace, optionally narrowed to one lifecycle state. */
    fun entries(state: String? = null): List<NamespaceEntry> {
        if (state != null && state !in STATES) {
            throw IllegalArgumentException(
                "unknown lifecycle '$state' — the registry's states are $STATES (docs/02); " +
                    "refused loud rather than returning an empty view that looks like truth"
            )
        }
        val nicks = pool.resource.use { j ->
            (if (state != null) listOf(state) else STATES)
                .flatMap { s -> j.smembers(stateKey(s)) }
                .distinct()
        }
        return pool.resource.use { j ->
            if (nicks.isEmpty()) return@use emptyList()
            val pipe = j.pipelined()
            val rows = nicks.map { n -> Triple(n, pipe.hgetAll(nickKey(n)), pipe.smembers(roomsKey(n))) }
            pipe.sync()
            rows.mapNotNull { (n, cur, rooms) -> entryOf(n, cur.get(), rooms.get()) }
        }
    }

    private fun entryOf(nick: String, cur: Map<String, String>, rooms: Set<String>): NamespaceEntry? {
        if (cur.isEmpty()) return null
        return NamespaceEntry(
            nick = nick,
            session = cur["session"],
            harnessKind = cur["harness_kind"],
            harnessAddress = cur["harness_address"],
            host = cur["host"],
            rooms = rooms,
            lifecycle = cur["lifecycle"] ?: ELDER,
            lastActive = lastActiveOf(cur),
            owner = cur["owner"],
            firstSeen = cur["first_seen"]?.let(Instant::parse) ?: lastActiveOf(cur),
            retiredAt = cur["retired_at"]?.let(Instant::parse),
            retirementEvidence = cur["retirement_evidence"],
        )
    }

    // ── Redis plumbing ──

    private fun nickKey(nick: String) = "chorux:$plane:nick:$nick"
    private fun sessionKey(session: String) = "chorux:$plane:session:$session"
    private fun roomsKey(nick: String) = "chorux:$plane:rooms:$nick"
    private fun stateKey(state: String) = "chorux:$plane:state:$state"
    private val channel = "chorux:$plane:events"

    private fun moveState(j: Jedis, nick: String, to: String) {
        STATES.filter { it != to }.forEach { j.srem(stateKey(it), nick) }
        j.sadd(stateKey(to), nick)
    }

    /** TTL hygiene: elders/tombstones carry the full horizon across nick, session, and rooms keys. */
    private fun expireAt(j: Jedis, nickOrKey: String, session: String?, deadline: Instant) {
        val (key, rKey) = if (nickOrKey.startsWith("chorux:$plane:nick:")) {
            val nick = nickOrKey.removePrefix("chorux:$plane:nick:")
            nickOrKey to roomsKey(nick)
        } else {
            nickKey(nickOrKey) to roomsKey(nickOrKey)
        }
        val remaining = Duration.between(Instant.now(), deadline).seconds
        if (remaining > 0) {
            j.expire(key, remaining)
            j.expire(rKey, remaining)
            if (session != null) j.expire(sessionKey(session), remaining)
        }
    }

    /** A live/idle record carries no TTL: a revival must never die mid-life. */
    private fun unexpire(j: Jedis, nickOrKey: String, session: String?) {
        val (key, rKey) = if (nickOrKey.startsWith("chorux:$plane:nick:")) {
            val nick = nickOrKey.removePrefix("chorux:$plane:nick:")
            nickOrKey to roomsKey(nick)
        } else {
            nickKey(nickOrKey) to roomsKey(nickOrKey)
        }
        j.persist(key)
        j.persist(rKey)
        if (session != null) j.persist(sessionKey(session))
    }

    private fun lastActiveOf(cur: Map<String, String>): Instant =
        Instant.parse(cur["last_active"] ?: cur["first_seen"] ?: "1970-01-01T00:00:00Z")

    private fun publish(j: Jedis, kind: String, nick: String?, session: String?, at: Instant, extra: Map<String, Any?> = emptyMap()) {
        val msg = LinkedHashMap<String, Any?>()
        msg["kind"] = kind; msg["plane"] = plane
        if (nick != null) msg["nick"] = nick
        if (session != null) msg["session"] = session
        msg["at"] = at.toString()
        msg.putAll(extra)
        j.publish(channel, mapper.writeValueAsString(msg))
    }

    companion object {
        const val ACTIVE = "active"
        const val IDLE = "idle"
        const val ELDER = "elder"
        const val DEAD_LETTERED = "dead_lettered"
        val STATES = listOf(ACTIVE, IDLE, ELDER, DEAD_LETTERED)
        private const val JOURNAL_SUFFIX = ".jsonl"
        private const val MINT_BOUND = 1001
    }
}
