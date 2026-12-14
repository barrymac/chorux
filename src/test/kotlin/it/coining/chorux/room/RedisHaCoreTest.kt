package it.coining.chorux.room

import com.github.fppt.jedismock.RedisServer
import it.coining.chorux.message.ChatEvent
import it.coining.chorux.message.LocalEventTap
import it.coining.chorux.message.SeatFacts
import org.junit.jupiter.api.AfterEach
import org.junit.jupiter.api.BeforeEach
import org.junit.jupiter.api.io.TempDir
import org.springframework.mock.env.MockEnvironment
import redis.clients.jedis.JedisPool
import java.nio.file.Path
import java.time.Duration
import java.util.concurrent.CopyOnWriteArrayList
import java.util.concurrent.CountDownLatch
import java.util.concurrent.TimeUnit
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertNotNull
import kotlin.test.assertTrue

class RedisHaCoreTest {

    @TempDir
    lateinit var tmp: Path

    private lateinit var server: RedisServer
    private lateinit var pool: JedisPool
    private lateinit var store: PlaneRedisStore

    @BeforeEach
    fun startRedis() {
        server = RedisServer.newRedisServer().start()
        pool = JedisPool(server.host, server.bindPort)
        store = PlaneRedisStore("ha-test", pool)
    }

    @AfterEach
    fun stopRedis() {
        pool.close()
        server.stop()
    }

    private fun redisEnv(): MockEnvironment =
        MockEnvironment().withProperty("chorux.ledger.backend", "redis")

    @Test
    fun `join on replica A allows say on replica B and eliminates split-brain gap`() {
        val ns = NamespaceRegistry("ha-test", Duration.ofDays(7), Duration.ofDays(1), null, pool)
        val replicaA = RoomRegistry(500, "", ns, store, redisEnv())
        val replicaB = RoomRegistry(500, "", ns, store, redisEnv())
        replicaA.awaitWarmed()
        replicaB.awaitWarmed()

        val facts = SeatFacts(
            session = "ses-alpha",
            harnessKind = "opencode-serve",
            harnessAddress = "opencode serve http://127.0.0.1:4096",
            host = "worker-1",
            owner = "team",
        )
        replicaA.formOrJoin("ops-room", "alpha", "mcp-conn-1", listOf("opencode-serve"), facts)

        val roomOnB = replicaB.room("ops-room")
        assertNotNull(roomOnB, "replica B discovers room formed on replica A from Redis")
        val said = roomOnB.say("alpha", "mcp-conn-1", "hello from replica B")
        assertEquals("session-agent", said.agentKind)

        val occupantsB = roomOnB.pulse().occupants
        assertEquals(1, occupantsB.size)
        assertEquals("alpha", occupantsB[0].handle)

        val ledger = RedisLedgerStore("ha-test", "ops-room", pool)
        val replayed = ledger.replay()
        assertEquals(2, replayed.events.size, "Joined + Said both persisted and chain-verified in Redis")
        assertNotNull(replayed.head)
    }

    @Test
    fun `rolling restart replica C immediately restores rooms, seats, history and head from Redis`() {
        val ns = NamespaceRegistry("ha-test", Duration.ofDays(7), Duration.ofDays(1), null, pool)
        val replicaA = RoomRegistry(500, "", ns, store, redisEnv())
        replicaA.awaitWarmed()

        val (roomA, _) = replicaA.formOrJoin("mesh", "lead", "conn-1")
        roomA.say("lead", "conn-1", "before rolling restart")
        val headBefore = roomA.pulse().ledgerHead

        val replicaC = RoomRegistry(500, "", ns, store, redisEnv())
        replicaC.awaitWarmed()

        val snap = replicaC.snapshot()
        assertEquals(1, snap.size)
        assertEquals("mesh", snap[0].group)
        assertEquals(1, snap[0].occupantCount, "zero seats lost across core restart")

        val pulseC = replicaC.room("mesh")!!.pulse()
        assertEquals(headBefore, pulseC.ledgerHead)
        assertTrue(pulseC.recent.any { it is ChatEvent.Said && it.text == "before rolling restart" })
    }

    @Test
    fun `shared Redis HolderLiveness tracks connection life across replicas`() {
        val replicaA = RoomRegistry(500, "", null, store, redisEnv())
        val replicaB = RoomRegistry(500, "", null, store, redisEnv())
        val liveA = HolderLiveness(replicaA, Duration.ofHours(2), Duration.ofMinutes(30), store)
        val liveB = HolderLiveness(replicaB, Duration.ofHours(2), Duration.ofMinutes(30), store)

        liveA.touch("mcp-shared-1")
        assertEquals(ConnectionState.LIVE, liveB.stateOf("mcp-shared-1"))
        liveB.forget("mcp-shared-1")
        assertEquals(ConnectionState.UNKNOWN, liveA.stateOf("mcp-shared-1"))
    }

    @Test
    fun `RedisRoomEventBus fans out sealed events from replica A to replica B listeners`() {
        val replicaA = RoomRegistry(500, "", null, store, redisEnv())
        val replicaB = RoomRegistry(500, "", null, store, redisEnv())
        replicaA.awaitWarmed()
        replicaB.awaitWarmed()

        val received = CopyOnWriteArrayList<ChatEvent>()
        val latch = CountDownLatch(1)
        val fakeStream = object : LocalEventTap {
            override fun emit(event: ChatEvent) {
                received.add(event)
                if (event is ChatEvent.Said && event.text == "cross-replica ping") {
                    latch.countDown()
                }
            }
        }
        val busB = RedisRoomEventBus(store, replicaB, listOf(fakeStream))
        val (roomA, _) = replicaA.formOrJoin("bus-room", "speaker", "conn-a")
        val said = roomA.say("speaker", "conn-a", "cross-replica ping")
        val head = roomA.pulse().ledgerHead!!
        val line = LedgerCodec.encode(said, EventChain.canonicalOf(said), head)
        val env = LedgerCodec.encodeBusEnvelope(replicaA.nodeId, "bus-room", 2L, line)
        busB.handleEnvelope(env)

        assertTrue(latch.await(2, TimeUnit.SECONDS), "LocalEventTap must receive cross-replica Said event")
        assertTrue(received.any { it is ChatEvent.Said && it.text == "cross-replica ping" })
        val pulseB = replicaB.room("bus-room")!!.pulse()
        assertEquals(head, pulseB.ledgerHead)
        assertEquals(1, pulseB.recent.count { it is ChatEvent.Said && it.text == "cross-replica ping" }, "cold-open must not duplicate remote event")
    }

    @Test
    fun `legacy JSONL file seeds once into empty Redis ledger on cutover`() {
        val dir = tmp.resolve("legacy-ledger")
        val fileRoom = ChatRoom("cutover", 500, LedgerJournal.open(dir, "cutover"))
        fileRoom.join("pioneer", "conn-0")
        fileRoom.say("pioneer", "conn-0", "historic line")
        val expectedHead = fileRoom.pulse().ledgerHead

        val redisRegistry = RoomRegistry(500, dir.toString(), null, store, redisEnv())
        redisRegistry.awaitWarmed()

        val cutoverPulse = redisRegistry.room("cutover")!!.pulse()
        assertEquals(expectedHead, cutoverPulse.ledgerHead)
        assertTrue(cutoverPulse.recent.any { it is ChatEvent.Said && it.text == "historic line" })
    }

    @Test
    fun `sweep reconciles active namespace entries against shared Redis SeatClaims eliminating split-brain`() {
        val ns = NamespaceRegistry(
            "ha-test",
            Duration.ofDays(7),
            Duration.ofDays(1),
            null,
            pool,
            reconcileRedisClaims = true,
        )
        val reg = RoomRegistry(500, "", ns, store, redisEnv())
        reg.awaitWarmed()

        reg.formOrJoin("ops", "live-agent", "conn-live")
        reg.formOrJoin("ops", "ghost-agent", "conn-ghost")

        pool.resource.use { j -> j.hdel("chorux:ha-test:claims:ops", "ghost-agent") }

        ns.sweep()

        assertEquals("active", ns.entry("live-agent")?.lifecycle)
        assertEquals("elder", ns.entry("ghost-agent")?.lifecycle)
    }

    @Test
    fun `claim-less idle nicks enter 7d elder tail and compact only once past horizon`() {
        val ns = NamespaceRegistry(
            "ha-test",
            Duration.ofDays(7),
            Duration.ofDays(1),
            null,
            pool,
            reconcileRedisClaims = true,
        )
        val reg = RoomRegistry(500, "", ns, store, redisEnv())
        reg.awaitWarmed()

        reg.formOrJoin("ops", "young-idle", "conn-y")
        reg.formOrJoin("ops", "ancient-idle", "conn-a")
        val now = java.time.Instant.now()
        pool.resource.use { j ->
            j.hdel("chorux:ha-test:claims:ops", "young-idle")
            j.hdel("chorux:ha-test:claims:ops", "ancient-idle")
            j.srem("chorux:ha-test:state:active", "young-idle", "ancient-idle")
            j.sadd("chorux:ha-test:state:idle", "young-idle", "ancient-idle")
            j.hset("chorux:ha-test:nick:young-idle", mapOf("lifecycle" to "idle", "last_active" to now.minus(Duration.ofDays(3)).toString()))
            j.hset("chorux:ha-test:nick:ancient-idle", mapOf("lifecycle" to "idle", "last_active" to now.minus(Duration.ofDays(10)).toString()))
        }

        ns.sweep(now)

        assertEquals("elder", ns.entry("young-idle")?.lifecycle, "3d silent idle stays wakeable as elder within P7D horizon")
        val roomsTtl = pool.resource.use { j -> j.ttl("chorux:ha-test:rooms:young-idle") }
        assertTrue(roomsTtl > 0L, "rooms key carries matching Redis TTL (got $roomsTtl)")
        assertEquals(null, ns.entry("ancient-idle"), "10d silent idle past P7D horizon compacts cleanly")
    }
}
