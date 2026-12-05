package it.coining.chorux.room

import com.github.fppt.jedismock.RedisServer
import it.coining.chorux.message.ChatEvent
import it.coining.chorux.message.SeatFacts
import org.junit.jupiter.api.AfterEach
import org.junit.jupiter.api.BeforeEach
import org.junit.jupiter.api.io.TempDir
import redis.clients.jedis.Jedis
import redis.clients.jedis.JedisPool
import redis.clients.jedis.JedisPubSub
import tools.jackson.databind.ObjectMapper
import java.nio.file.Path
import java.time.Duration
import java.time.Instant
import java.util.concurrent.CopyOnWriteArrayList
import java.util.concurrent.CountDownLatch
import java.util.concurrent.TimeUnit
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith
import kotlin.test.assertFalse
import kotlin.test.assertNotNull
import kotlin.test.assertNull
import kotlin.test.assertTrue

/**
 * The namespace registry's law battery (docs/02) — "the log is the truth; the
 * registry is a cache", pinned from both ends:
 *
 * - the REBUILD side: a restarted daemon re-derives the full namespace from
 *   the journals with zero loss (the fold is one code path);
 * - the CLAIM side: known nicks (live OR remembered) refuse new sessions,
 *   the same session revives, elders resolve their activation target;
 * - the TIME side: decay and compaction are deterministic for an explicit
 *   instant — nothing sleeps, no TTL race decides a verdict.
 *
 * The store is a real Redis protocol server in-JVM (jedis-mock): the same
 * client, the same commands, zero external infrastructure.
 */
class NamespaceRegistryTest {

    @TempDir
    lateinit var tmp: Path

    private lateinit var server: RedisServer
    private lateinit var pool: JedisPool

    @BeforeEach
    fun startStore() {
        server = RedisServer.newRedisServer().start()
        pool = JedisPool(server.host, server.bindPort)
    }

    @AfterEach
    fun stopStore() {
        pool.close()
        server.stop()
    }

    private val horizon = Duration.ofDays(7)
    private val activeWindow = Duration.ofDays(1)

    private fun namespace(
        ledgerDir: Path? = tmp.resolve("ledger"),
        connections: ((String, Instant) -> ConnectionState)? = null,
    ) = NamespaceRegistry("dev", horizon, activeWindow, ledgerDir, pool, connections)

    private fun rooms(ns: NamespaceRegistry, ledgerDir: Path = tmp.resolve("ledger")) =
        RoomRegistry(500, ledgerDir.toString(), ns)

    private val seat = SeatFacts(
        session = "01a1ecfb", harnessKind = "opencode",
        harnessAddress = "http://harness-dev:1", host = "host-a", owner = "barry",
    )

    // ── the rebuild: zero loss, the fold is one code path ──

    @Test
    fun `a restarted daemon rebuilds the full namespace from the log with zero loss`() {
        val dir = tmp.resolve("ledger")
        val ns1 = namespace(dir)
        val rooms1 = rooms(ns1, dir)

        val (room, _) = rooms1.formOrJoin("fleet", "dev-ops/01a1ecfb", "mcp-1", emptyList(), seat)
        room.say("dev-ops/01a1ecfb", "mcp-1", "hello [[edge:x]]")
        rooms1.release("mcp-1")
        val (relayRoom, _) = rooms1.formOrJoin("fleet", "relay-9", "mcp-2")
        relayRoom.say("relay-9", "mcp-2", "bare agent, no declared seat")
        rooms1.release("mcp-2")
        rooms1.retire("fleet", "relay-9", """{"probes":[{"at":"T1","verdict":"404"}]}""", "mcp-2")

        val before = ns1.entries().associateBy { it.nick }

        // the restart: a NEW registry over the same journal dir re-derives everything
        val ns2 = namespace(dir)
        ns2.rebuild(Instant.now())
        val after = ns2.entries().associateBy { it.nick }

        assertEquals(before.keys, after.keys, "every remembered nick survives the restart")
        before.keys.forEach { nick ->
            assertEquals(before[nick], after[nick], "zero loss: nick '$nick' must rebuild field-for-field from the log")
        }

        val elder = after["dev-ops/01a1ecfb"]
        assertNotNull(elder)
        assertEquals("elder", elder.lifecycle, "released claim is elder — disconnected, still activatable")
        assertEquals("01a1ecfb", elder.session, "the DURABLE session id rebuilds from the journal line")
        assertEquals("opencode", elder.harnessKind)
        assertEquals("http://harness-dev:1", elder.harnessAddress)
        assertEquals("host-a", elder.host)
        assertEquals("barry", elder.owner)
    }

    // ── the roster's membership dimension: the rooms each remembered nick stands in ──

    @Test
    fun `the registry serves the rooms each remembered nick stands in`() {
        val ns = namespace()
        val rooms1 = rooms(ns)
        rooms1.formOrJoin("fleet", "dev-ops/01a1ecfb", "mcp-1", emptyList(), seat)
        rooms1.formOrJoin("bridge", "dev-ops/01a1ecfb", "mcp-1", emptyList(), seat)
        // one nick, two rooms: both memberships on the roster
        assertEquals(setOf("fleet", "bridge"), ns.entry("dev-ops/01a1ecfb")?.rooms)
        // one membership ends (the room's own release path): the other stands
        assertTrue(rooms1.release("fleet", "dev-ops/01a1ecfb", "mcp-1"))
        assertEquals(setOf("bridge"), ns.entry("dev-ops/01a1ecfb")?.rooms)
        assertTrue(
            ns.entries().any { it.nick == "dev-ops/01a1ecfb" && it.rooms == setOf("bridge") },
            "the read surface carries the rooms"
        )
    }

    @Test
    fun `a retirement ends that room's membership and the rebuild reproduces the rooms`() {
        val dir = tmp.resolve("ledger")
        val ns1 = namespace(dir)
        val rooms1 = rooms(ns1, dir)
        rooms1.formOrJoin("fleet", "dev-ops/01a1ecfb", "mcp-1", emptyList(), seat)
        rooms1.formOrJoin("bridge", "dev-ops/01a1ecfb", "mcp-1", emptyList(), seat)
        // the retirement law: the claim ends first (its connection's end is
        // the release), then the dead-letter conclusion
        assertTrue(rooms1.release("fleet", "dev-ops/01a1ecfb", "mcp-1"))
        rooms1.retire("fleet", "dev-ops/01a1ecfb", """{"probes":[]}""", "mcp-1")
        // the retired room's membership ended; the bridge membership stands
        assertEquals(setOf("bridge"), ns1.entry("dev-ops/01a1ecfb")?.rooms)
        // the rebuild: one code path, the same rooms
        val ns2 = namespace(dir)
        ns2.rebuild(Instant.now())
        assertEquals(setOf("bridge"), ns2.entry("dev-ops/01a1ecfb")?.rooms)
    }

    // ── the known-nick law: live OR remembered refuses a new session ──

    @Test
    fun `a live nick is refused to a new session - plane-wide, across rooms`() {
        val ns = namespace()
        val rooms1 = rooms(ns)
        rooms1.formOrJoin("fleet", "dev-ops", "mcp-1", emptyList(), seat)

        val e = assertFailsWith<IllegalStateException> {
            rooms1.formOrJoin("fleet", "dev-ops", "mcp-2", emptyList(), SeatFacts(session = "7f2c9e01"))
        }
        assertTrue("known to plane" in e.message!!, "the refusal must name the plane's law, got: ${e.message}")
        assertTrue("dev-ops-2" in e.message!!, "the refusal must carry a minted fresh nick, got: ${e.message}")

        // the refusal is PLANE-wide: the nick is live in 'fleet', a different room cannot take it either
        val crossRoom = assertFailsWith<IllegalStateException> {
            rooms1.formOrJoin("ops", "dev-ops", "mcp-3")
        }
        assertTrue("known to plane" in crossRoom.message!!, "a live claim in one room guards the nick in every room")
    }

    @Test
    fun `a dead nick is refused to a new session - elders and uncompacted tombstones are remembered`() {
        val ns = namespace()
        val rooms1 = rooms(ns)
        val (room, _) = rooms1.formOrJoin("fleet", "ghost", "mcp-1", emptyList(), seat)
        room.release("mcp-1") // the claim ends: the nick is elder now, not free

        val elder = assertFailsWith<IllegalStateException> { rooms1.formOrJoin("fleet", "ghost", "mcp-2") }
        assertTrue("elder" in elder.message!!, "a remembered elder refuses a new session, got: ${elder.message}")

        // a retired nick stays remembered too, until compaction
        val (r2, _) = rooms1.formOrJoin("fleet", "gone-7", "mcp-4")
        rooms1.release("mcp-4")
        rooms1.retire("fleet", "gone-7", """{"window":"3x404"}""", "mcp-4")
        val tomb = assertFailsWith<IllegalStateException> { rooms1.formOrJoin("fleet", "gone-7", "mcp-5") }
        assertTrue("dead_lettered" in tomb.message!!, "an uncompacted tombstone refuses a new session, got: ${tomb.message}")
    }

    @Test
    fun `the same session re-claims its own nick - a revival, not a duplicate`() {
        val ns = namespace()
        val rooms1 = rooms(ns)
        rooms1.formOrJoin("fleet", "dev-ops", "mcp-1", emptyList(), seat)
        rooms1.release("mcp-1") // connection churn: the claim ends, the nick goes elder

        // the same DURABLE session returns on a NEW connection and re-claims its own nick
        val (room, _) = rooms1.formOrJoin("fleet", "dev-ops", "mcp-9", emptyList(), seat)
        assertEquals("mcp-9", room.sessionFor("dev-ops"), "the revival seats the returning session")

        val revived = ns.entry("dev-ops")
        assertNotNull(revived)
        assertEquals("active", revived.lifecycle, "life restores the seat")
    }

    @Test
    fun `a join carrying seatSession that reconnects with the SAME seatSession revives the nick - no refusal`() {
        val ns = namespace()
        val rooms1 = rooms(ns)
        // connection one joins declaring its harness's durable session id
        val (room, _) = rooms1.formOrJoin("fleet", "stable", "mcp-1", emptyList(), seat)
        room.say("stable", "mcp-1", "speaking from the first connection")
        rooms1.release("mcp-1") // the transport churns: the claim ends, the record goes elder

        // the reconnect: a NEW transport session id, the SAME durable seatSession —
        // a revival, never a new lineage, never a minted -2
        val (again, joined) = rooms1.formOrJoin("fleet", "stable", "mcp-2", emptyList(), seat)
        assertEquals("mcp-2", again.sessionFor("stable"), "the revival seats the new connection")
        assertFalse(joined, "the room already stood — nothing was re-formed")

        val revived = ns.entry("stable")
        assertNotNull(revived)
        assertEquals("active", revived.lifecycle, "life restores the seat")
        assertEquals("01a1ecfb", revived.session, "the record still keys on the DURABLE id, not the transport id")
    }

    @Test
    fun `a reconnect with a DIFFERENT seatSession is refused with the existing message`() {
        val ns = namespace()
        val rooms1 = rooms(ns)
        rooms1.formOrJoin("fleet", "stable", "mcp-1", emptyList(), seat)
        rooms1.release("mcp-1")

        // a different durable id is a different lineage: the known-nick law
        // refuses it, verbatim, with a minted fresh nick
        val e = assertFailsWith<IllegalStateException> {
            rooms1.formOrJoin("fleet", "stable", "mcp-2", emptyList(), SeatFacts(session = "7f2c9e01"))
        }
        val expected =
            "nick 'stable' is known to plane 'dev' (lifecycle: elder, session: 01a1ecfb) — " +
            "one nick per session lineage: the SAME session may re-claim it (a revival, the claim IS the identity), " +
            "a new session invents a fresh nick — try 'stable-2'. " +
            "Known nicks expire $horizon after their last life (elders) or their retirement (tombstones); " +
            "pulse the room to see who stands there now"
        assertEquals(expected, e.message, "the refusal text is proven evidence — pinned word for word")
    }

    // ── the elder's resolution: the activation target survives the release ──

    @Test
    fun `an elder entry resolves to its activation target - decomposed, not one opaque string`() {
        val ns = namespace()
        val rooms1 = rooms(ns)
        val (room, _) = rooms1.formOrJoin("fleet", "sleeper", "mcp-1", emptyList(), seat)
        room.release("mcp-1")

        val elder = ns.entry("sleeper")
        assertNotNull(elder)
        assertEquals("elder", elder.lifecycle)
        assertEquals("opencode", elder.harnessKind, "harness_kind survives the release")
        assertEquals("http://harness-dev:1", elder.harnessAddress, "harness_address survives the release")
        assertEquals("01a1ecfb", elder.session, "with session, these three ARE the activation target")
    }

    // ── compaction: elders and tombstones past the horizon free the nick ──

    @Test
    fun `compaction expires elders past the horizon - the nick frees with zero residue`() {
        val ns = namespace()
        val rooms1 = rooms(ns)
        val (room, _) = rooms1.formOrJoin("fleet", "ancient", "mcp-1", emptyList(), seat)
        room.release("mcp-1")
        val lastLife = ns.entry("ancient")!!.lastActive

        ns.sweep(lastLife.plus(horizon).plusSeconds(1))

        assertNull(ns.entry("ancient"), "past the horizon the elder is gone")
        assertEquals(emptyList(), ns.entries(NamespaceRegistry.ELDER), "state membership compacts with the record")
        assertEquals(0, ns.entries().size, "the whole remembered namespace is the compacted remainder")

        // the nick is FREE again: a brand-new session claims it clean
        val (rejoined, _) = rooms1.formOrJoin("fleet", "ancient", "mcp-2")
        assertEquals("mcp-2", rejoined.sessionFor("ancient"))
    }

    @Test
    fun `tombstones keep their evidence until compaction, then go with it`() {
        val ns = namespace()
        val rooms1 = rooms(ns)
        rooms1.formOrJoin("fleet", "gone-7", "mcp-1")
        rooms1.release("mcp-1")
        rooms1.retire("fleet", "gone-7", """{"probes":[{"at":"T1","verdict":"404"}]}""", "mcp-1")

        val tomb = ns.entry("gone-7")
        assertNotNull(tomb)
        assertEquals("dead_lettered", tomb.lifecycle)
        assertEquals("""{"probes":[{"at":"T1","verdict":"404"}]}""", tomb.retirementEvidence, "evidence verbatim, never parsed")

        ns.sweep(tomb.retiredAt!!.plus(horizon).plusSeconds(1))
        assertNull(ns.entry("gone-7"), "the tombstone compacts with its evidence after the horizon")
    }

    @Test
    fun `idle entries are never compacted - a seated nick may still hold its claim`() {
        val ns = namespace()
        val rooms1 = rooms(ns)
        rooms1.formOrJoin("fleet", "quiet", "mcp-1", emptyList(), seat)
        val lastLife = ns.entry("quiet")!!.lastActive

        // far past the horizon, still seated: idle, never compacted by this registry
        ns.sweep(lastLife.plus(horizon.multipliedBy(3)))
        val entry = ns.entry("quiet")
        assertNotNull(entry, "a seated nick is never compacted — the room's own reaper owns its release")
        assertEquals("idle", entry.lifecycle)
    }

    // ── claim-window aging: a transport-orphaned active leaves active ──

    @Test
    fun `an active nick with no live claim ages out of active after the claim window`() {
        // the oracle answers GONE for the one dead holder connection — no life
        // within the claim window, the room's own reap verdict
        val ns = namespace(
            connections = { s, _ -> if (s == "mcp-1") ConnectionState.GONE else ConnectionState.UNKNOWN }
        )
        val rooms1 = rooms(ns)
        // a bare join declares no seat facts: the record keys on the transport
        // id — exactly the orphan class a dead connection leaves behind
        val (room, _) = rooms1.formOrJoin("fleet", "orphan", "mcp-1")
        room.say("orphan", "mcp-1", "alive, then the transport died silently — no Left ever lands")

        val entry = ns.entry("orphan")
        assertNotNull(entry)
        assertEquals("active", entry.lifecycle)
        assertEquals("mcp-1", entry.session, "the record keys on the transport id: the orphan class")

        ns.sweep(Instant.now())
        val aged = ns.entry("orphan")
        assertNotNull(aged)
        assertEquals("elder", aged.lifecycle, "the transport orphan ages out of active at the claim window")
        assertEquals("mcp-1", aged.session, "aged, not deleted — a new session still meets the elder's remembered refusal")

        // the elder law owns it from here: horizon compaction, zero residue
        ns.sweep(aged.lastActive.plus(horizon).plusSeconds(1))
        assertNull(ns.entry("orphan"), "the aged orphan compacts with the elders, past the horizon")
    }

    @Test
    fun `live and unknowable holders are never aged out of active - no guess`() {
        val ns = namespace(
            connections = { s, _ -> if (s == "mcp-live") ConnectionState.LIVE else ConnectionState.UNKNOWN }
        )
        val rooms1 = rooms(ns)
        rooms1.formOrJoin("fleet", "held", "mcp-live") // the holder connection is LIVE
        rooms1.formOrJoin("fleet", "durable", "mcp-x", emptyList(), seat) // a durable id the clock never sees

        ns.sweep(Instant.now())
        assertEquals("active", ns.entry("held")!!.lifecycle, "a LIVE holder's active is never aged on a guess")
        assertEquals(
            "active",
            ns.entry("durable")!!.lifecycle,
            "an UNKNOWABLE connection (a durable session id) keeps the pre-aging law — only the active window owns it",
        )
    }

    // ── the mint: structured, bounded, never a collision loop ──

    @Test
    fun `the fresh-nick mint never collides - it walks past every taken candidate`() {
        val ns = namespace()
        val rooms1 = rooms(ns)
        val taken = listOf("nova", "nova-2", "nova-3", "nova-4", "nova-5", "nova-6", "nova-7", "nova-8", "nova-9")
        taken.forEachIndexed { i, nick -> rooms1.formOrJoin("fleet", nick, "mcp-$i") }

        val fresh = ns.mintNick("nova")
        assertEquals("nova-10", fresh, "the mint walks structured suffixes, not guesses")
        assertTrue(fresh !in ns.entries().map { it.nick }, "the minted nick is not taken")
    }

    // ── decay: deterministic for an explicit instant ──

    @Test
    fun `silence decays active to idle, and any wake restores active`() {
        val ns = namespace()
        val rooms1 = rooms(ns)
        val (room, _) = rooms1.formOrJoin("fleet", "worker", "mcp-1", emptyList(), seat)
        val lastLife = ns.entry("worker")!!.lastActive

        assertEquals("active", ns.entry("worker")!!.lifecycle)
        ns.sweep(lastLife.plus(activeWindow).plusSeconds(1))
        assertEquals("idle", ns.entry("worker")!!.lifecycle, "silence past the active window is idle")

        room.say("worker", "mcp-1", "still here")
        assertEquals("active", ns.entry("worker")!!.lifecycle, "any act is life — the seat restores")
        assertEquals("still here", room.pulse().recent.last().let { (it as ChatEvent.Said).text })
    }

    // ── the retirement path: a conclusion, not a clock ──

    @Test
    fun `retiring a live claim refuses loud - the claim ends before the conclusion stands`() {
        val ns = namespace()
        val rooms1 = rooms(ns)
        rooms1.formOrJoin("fleet", "alive", "mcp-1")

        val e = assertFailsWith<IllegalStateException> {
            rooms1.retire("fleet", "alive", """{"window":"3x404"}""", "mcp-1")
        }
        assertTrue("claim is still held" in e.message!!, "retirement of a live seat is a contradiction, got: ${e.message}")
    }

    // ── the channel: the refresh path for every disposable cache ──

    @Test
    fun `the pub-sub channel carries claim wake release and retirement notices`() {
        val ns = namespace()
        val rooms1 = rooms(ns)

        val messages = CopyOnWriteArrayList<String>()
        val subscribed = CountDownLatch(1)
        val delivered = CountDownLatch(4)
        val mapper = ObjectMapper()
        val subscriber = Thread {
            Jedis(server.host, server.bindPort).use { j ->
                j.subscribe(object : JedisPubSub() {
                    override fun onSubscribe(channel: String, count: Int) { subscribed.countDown() }
                    override fun onMessage(channel: String, message: String) {
                        messages.add(message)
                        delivered.countDown()
                    }
                }, "chorux:dev:events")
            }
        }
        subscriber.isDaemon = true
        subscriber.start()
        assertTrue(subscribed.await(5, TimeUnit.SECONDS), "the subscriber must join the channel before the acts")

        val (room, _) = rooms1.formOrJoin("fleet", "herald", "mcp-1", emptyList(), seat)
        room.say("herald", "mcp-1", "one")
        room.release("mcp-1")
        rooms1.retire("fleet", "herald", """{"window":"3x404"}""", "mcp-1")

        assertTrue(delivered.await(5, TimeUnit.SECONDS), "four notices must land: claim, wake, release, retirement")
        val kinds = messages.map { m -> mapper.readValue(m, Map::class.java)["kind"].toString() }
        assertEquals(listOf("claim", "wake", "release", "retirement"), kinds, "the channel is the refresh path, in order")
    }

    // ── the read surface's guard rails ──

    @Test
    fun `an unknown state filter is refused loud, never an empty view that looks like truth`() {
        val ns = namespace()
        val e = assertFailsWith<IllegalArgumentException> { ns.entries("zombie") }
        assertTrue("unknown lifecycle" in e.message!!, "got: ${e.message}")
        assertEquals(0, ns.entries().size, "a fresh plane remembers nothing")
    }
}
