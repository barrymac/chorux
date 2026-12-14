package it.coining.chorux.room

import com.github.fppt.jedismock.RedisServer
import io.modelcontextprotocol.server.McpAsyncServerExchange
import io.modelcontextprotocol.server.McpSyncServerExchange
import it.coining.chorux.message.ChatEvent
import it.coining.chorux.message.EventTransport
import it.coining.chorux.message.LocalEventTap
import it.coining.chorux.message.SeatFacts
import it.coining.chorux.surface.ChatRoomTools
import it.coining.chorux.surface.RoomEventStream
import it.coining.chorux.transport.mcp.McpDialogueTransport
import it.coining.chorux.transport.xmpp.XmppEventTransport
import it.coining.chorux.transport.xmpp.XmppTransportProperties
import org.apache.commons.pool2.impl.GenericObjectPoolConfig
import org.junit.jupiter.api.AfterEach
import org.junit.jupiter.api.BeforeEach
import org.junit.jupiter.api.io.TempDir
import org.springframework.ai.chat.model.ToolContext
import org.springframework.mock.env.MockEnvironment
import redis.clients.jedis.DefaultJedisClientConfig
import redis.clients.jedis.HostAndPort
import redis.clients.jedis.Jedis
import redis.clients.jedis.JedisPool
import tools.jackson.databind.ObjectMapper
import java.nio.file.Path
import java.time.Duration
import java.time.Instant
import java.util.concurrent.CopyOnWriteArrayList
import java.util.concurrent.CountDownLatch
import java.util.concurrent.Executors
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicInteger
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith
import kotlin.test.assertFalse
import kotlin.test.assertNotNull
import kotlin.test.assertNull
import kotlin.test.assertTrue

class Wave1HardeningTest {

    @TempDir
    lateinit var tmp: Path

    private lateinit var server: RedisServer
    private lateinit var pool: JedisPool
    private lateinit var store: PlaneRedisStore

    @BeforeEach
    fun startRedis() {
        server = RedisServer.newRedisServer().start()
        val endpoint = HostAndPort(server.host, server.bindPort)
        val cfg = DefaultJedisClientConfig.builder()
            .connectionTimeoutMillis(2000)
            .socketTimeoutMillis(2000)
            .build()
        val pubSubCfg = DefaultJedisClientConfig.builder()
            .connectionTimeoutMillis(2000)
            .socketTimeoutMillis(0)
            .build()
        pool = JedisPool(PlaneRedisStore.poolConfig(2000), endpoint, cfg)
        store = PlaneRedisStore("hardening", pool) { Jedis(endpoint, pubSubCfg) }
    }

    @AfterEach
    fun stopRedis() {
        store.close()
        server.stop()
    }

    private fun redisEnv(): MockEnvironment =
        MockEnvironment().withProperty("chorux.ledger.backend", "redis")

    private fun ctx(session: String): ToolContext =
        ToolContext(mapOf("exchange" to McpSyncServerExchange(McpAsyncServerExchange(session, null, null, null, null))))

    @Test
    fun `pool config uses bounded maxTotal 64 and sweep with active Jedis never deadlocks a 1-slot pool`() {
        val cfg = PlaneRedisStore.poolConfig(2000)
        assertEquals(64, cfg.maxTotal)
        assertTrue(cfg.testOnBorrow)
        assertTrue(cfg.testWhileIdle)
        assertTrue(cfg.maxWaitDuration >= Duration.ofMillis(2000))

        // Tiny 1-slot pool with short maxWait: nested pool borrow would deadlock/throw immediately
        val tinyCfg = GenericObjectPoolConfig<Jedis>().apply {
            maxTotal = 1
            setMaxWait(Duration.ofMillis(500))
        }
        val tinyPool = JedisPool(tinyCfg, server.host, server.bindPort)
        val tinyStore = PlaneRedisStore("tiny", tinyPool)
        try {
            val reg = RoomRegistry(100, "", null, tinyStore, redisEnv())
            val liveness = HolderLiveness(reg, Duration.ofDays(7), Duration.ofHours(1), tinyStore)
            val ns = NamespaceRegistry(
                plane = "tiny",
                horizon = Duration.ofDays(7),
                activeWindow = Duration.ofDays(1),
                ledgerDir = null,
                pool = tinyPool,
                reconcileRedisClaims = false,
                connectionsWithJedis = { j, sid, at -> liveness.stateOf(sid, at, j) },
            )
            val regWithNs = RoomRegistry(100, "", ns, tinyStore, redisEnv())
            regWithNs.formOrJoin("r1", "agent-1", "ses-1")
            val t0 = Instant.now().minus(Duration.ofHours(2))
            liveness.touch("ses-1", t0)

            // Must complete cleanly on the single pooled connection with zero nested borrow
            ns.sweep(Instant.now())
            assertEquals(NamespaceRegistry.ELDER, ns.entry("agent-1")?.lifecycle)
        } finally {
            tinyStore.close()
        }
    }

    @Test
    fun `multi-room nick stays active when leaving one room and becomes elder only when last room leaves`() {
        val ns = NamespaceRegistry("hardening", Duration.ofDays(7), Duration.ofDays(1), null, pool)
        val reg = RoomRegistry(100, "", ns, store, redisEnv())
        reg.formOrJoin("room-a", "multi", "ses-m")
        reg.formOrJoin("room-b", "multi", "ses-m")

        assertEquals(setOf("room-a", "room-b"), ns.entry("multi")?.rooms)
        assertEquals(NamespaceRegistry.ACTIVE, ns.entry("multi")?.lifecycle)

        assertTrue(reg.release("room-a", "multi", "ses-m"))
        val afterOne = ns.entry("multi")
        assertNotNull(afterOne)
        assertEquals(setOf("room-b"), afterOne.rooms)
        assertEquals(NamespaceRegistry.ACTIVE, afterOne.lifecycle, "nick still stands in room-b — must not flip to elder")

        assertTrue(reg.release("room-b", "multi", "ses-m"))
        val afterAll = ns.entry("multi")
        assertNotNull(afterAll)
        assertTrue(afterAll.rooms.isEmpty())
        assertEquals(NamespaceRegistry.ELDER, afterAll.lifecycle, "zero remaining rooms transitions to elder")
    }

    @Test
    fun `16-thread HA claim race on Redis SeatClaims allows exactly one winner and corrupt claim fails loud`() {
        val repA = RoomRegistry(100, "", null, store, redisEnv())
        val repB = RoomRegistry(100, "", null, store, redisEnv())
        repA.awaitWarmed(); repB.awaitWarmed()

        val threads = 16
        val exec = Executors.newFixedThreadPool(threads)
        val ready = CountDownLatch(threads)
        val go = CountDownLatch(1)
        val winners = AtomicInteger(0)
        val conflicts = AtomicInteger(0)
        try {
            repeat(threads) { i ->
                exec.submit {
                    ready.countDown(); go.await()
                    val reg = if (i % 2 == 0) repA else repB
                    try {
                        reg.formOrJoin("contested", "sole-nick", "ses-$i")
                        winners.incrementAndGet()
                    } catch (e: IllegalStateException) {
                        if ("held by another live connection" in (e.message ?: "")) conflicts.incrementAndGet()
                    }
                }
            }
            assertTrue(ready.await(5, TimeUnit.SECONDS))
            go.countDown()
            exec.shutdown()
            assertTrue(exec.awaitTermination(15, TimeUnit.SECONDS))
        } finally {
            exec.shutdownNow()
        }

        assertEquals(1, winners.get(), "exactly one claimant must win the atomic Lua seat claim")
        assertEquals(threads - 1, conflicts.get(), "all other 15 racers must meet L1 claim conflict")
        val replayed = RedisLedgerStore("hardening", "contested", pool).replay()
        assertEquals(1, replayed.events.count { it is ChatEvent.Joined }, "ledger must carry exactly one Joined")

        // Corrupt Redis claim must fail loud — never silently look like a free seat
        pool.resource.use { j -> j.hset(SeatClaims.claimsKey("hardening", "contested"), "corrupt-nick", "{not-json") }
        val ex = assertFailsWith<IllegalStateException> {
            repA.formOrJoin("contested", "corrupt-nick", "ses-clean")
        }
        assertTrue("corrupt Redis seat claim" in (ex.message ?: ""), "must fail loud on corrupt claim, got: ${ex.message}")
    }

    @Test
    fun `RoomRegistry release under Redis mode releases seats in unloaded rooms preventing permanent lockout`() {
        val repA = RoomRegistry(100, "", null, store, redisEnv())
        val repB = RoomRegistry(100, "", null, store, redisEnv())
        repA.awaitWarmed(); repB.awaitWarmed()

        repA.formOrJoin("unloaded-room", "pilot", "ses-ghost")
        // repB has NEVER loaded "unloaded-room" into RAM yet
        val released = repB.release("ses-ghost")
        assertEquals(mapOf("unloaded-room" to listOf("pilot")), released, "repB must discover and release unloaded Redis room")
        assertNull(repA.room("unloaded-room")!!.sessionFor("pilot"), "seat must be released in Redis")

        // A new connection can immediately claim the handle on repA
        repA.formOrJoin("unloaded-room", "pilot", "ses-fresh")
        assertEquals("ses-fresh", repA.room("unloaded-room")!!.sessionFor("pilot"))
    }

    @Test
    fun `conditional HolderLiveness sweep emits Left to LocalEventTap and HolderReaper lease prevents duplicate sweeps`() {
        val repA = RoomRegistry(100, "", null, store, redisEnv())
        val repB = RoomRegistry(100, "", null, store, redisEnv())
        val lefts = CopyOnWriteArrayList<ChatEvent>()
        val tap = object : LocalEventTap {
            override fun emit(event: ChatEvent) { lefts.add(event) }
        }
        val liveA = HolderLiveness(repA, Duration.ofMinutes(10), Duration.ofMinutes(5), store, listOf(tap))
        val liveB = HolderLiveness(repB, Duration.ofMinutes(10), Duration.ofMinutes(5), store, listOf(tap))

        repA.formOrJoin("reap-room", "stale", "ses-stale")
        repA.formOrJoin("reap-room", "active", "ses-active")
        val now = Instant.now()
        liveA.touch("ses-stale", now.minus(Duration.ofMinutes(20)))
        liveA.touch("ses-active", now.minus(Duration.ofMinutes(1)))

        val reaperA = HolderReaper(liveA, store)
        val reaperB = HolderReaper(liveB, store)
        reaperA.reap()
        reaperB.reap()

        assertNull(repA.room("reap-room")!!.sessionFor("stale"), "lapsed seat must be released")
        assertEquals("ses-active", repA.room("reap-room")!!.sessionFor("active"), "live seat must stay seated")
        assertEquals(1, lefts.count { it is ChatEvent.Left && it.handle == "stale" }, "sealed Left must emit to local tap once")
    }

    @Test
    fun `16-thread concurrent writes across two HA replicas keep linear SHA-256 chain with zero fork and live PubSub + LRANGE catch-up`() {
        val repA = RoomRegistry(200, "", null, store, redisEnv())
        val repB = RoomRegistry(200, "", null, store, redisEnv())
        repA.awaitWarmed(); repB.awaitWarmed()

        val receivedOnB = CopyOnWriteArrayList<ChatEvent>()
        val firstPingLatch = CountDownLatch(1)
        val tapB = object : LocalEventTap {
            override fun emit(event: ChatEvent) {
                receivedOnB.add(event)
                if (event is ChatEvent.Said && event.text == "live-pubsub-ping") {
                    firstPingLatch.countDown()
                }
            }
        }
        val busB = RedisRoomEventBus(store, repB, listOf(tapB))
        busB.start()
        try {
            // Give subscriber thread a moment to subscribe on dedicated connection
            Thread.sleep(200)
            val (roomA, _) = repA.formOrJoin("ha-chain", "speaker", "ses-s")
            roomA.say("speaker", "ses-s", "live-pubsub-ping")
            assertTrue(firstPingLatch.await(5, TimeUnit.SECONDS), "live Redis Pub/Sub on dedicated connection must deliver to LocalEventTap")

            // Now fire 16 concurrent writes across BOTH replicas
            val threads = 16
            val exec = Executors.newFixedThreadPool(threads)
            val ready = CountDownLatch(threads)
            val go = CountDownLatch(1)
            val errors = CopyOnWriteArrayList<Throwable>()
            val roomB = repB.room("ha-chain")!!
            try {
                repeat(threads) { i ->
                    exec.submit {
                        ready.countDown(); go.await()
                        try {
                            val r = if (i % 2 == 0) roomA else roomB
                            r.say("speaker", "ses-s", "msg-$i")
                        } catch (t: Throwable) {
                            errors.add(t)
                        }
                    }
                }
                assertTrue(ready.await(5, TimeUnit.SECONDS))
                go.countDown()
                exec.shutdown()
                assertTrue(exec.awaitTermination(20, TimeUnit.SECONDS))
            } finally {
                exec.shutdownNow()
            }
            assertTrue(errors.isEmpty(), "atomic Lua CAS must serialize concurrent writes without errors: $errors")

            // Full chain replay verification — proves zero SHA-256 chain fork!
            val ledger = RedisLedgerStore("hardening", "ha-chain", pool)
            val replayed = ledger.replay()
            assertEquals(1 + 1 + threads, replayed.events.size, "Joined + ping + 16 concurrent says must all chain cleanly")
            assertNotNull(replayed.head)

            // Verify replayTail returns the NEWEST head even if headKey was deleted
            pool.resource.use { j -> j.del("chorux:hardening:head:ha-chain") }
            val tailHead = ledger.replayTail(5) {}
            assertEquals(replayed.head, tailHead, "replayTail must latch newest head, never oldest")

            // Verify LRANGE catch-up heals any missed events cleanly without duplicates
            val caught = repB.catchUpAllRooms()
            val pulseB = roomB.pulse()
            assertEquals(replayed.head, pulseB.ledgerHead)
            val distinctMsgCount = pulseB.recent.filterIsInstance<ChatEvent.Said>().map { it.text }.distinct().size
            assertEquals(1 + threads, distinctMsgCount, "zero duplicates and zero lost messages after catch-up (caught=${caught.size})")
        } finally {
            busB.stop()
        }
    }

    @Test
    fun `concurrent seedFromFileIfEmpty imports legacy JSONL exactly once under SET NX lock`() {
        val dir = tmp.resolve("seed-race")
        val legacy = LedgerJournal.open(dir, "cutover-race")
        legacy.use { j ->
            val r = ChatRoom("cutover-race", 100, j)
            r.join("pioneer", "ses-0")
            r.say("pioneer", "ses-0", "line-1")
            r.say("pioneer", "ses-0", "line-2")
        }
        val legacyFile = dir.resolve("cutover-race.jsonl")
        val exec = Executors.newFixedThreadPool(4)
        val ready = CountDownLatch(4)
        val go = CountDownLatch(1)
        try {
            repeat(4) {
                exec.submit {
                    ready.countDown(); go.await()
                    RedisLedgerStore("hardening", "cutover-race", pool).seedFromFileIfEmpty(legacyFile)
                }
            }
            assertTrue(ready.await(5, TimeUnit.SECONDS))
            go.countDown()
            exec.shutdown()
            assertTrue(exec.awaitTermination(10, TimeUnit.SECONDS))
        } finally {
            exec.shutdownNow()
        }
        val replayed = RedisLedgerStore("hardening", "cutover-race", pool).replay()
        assertEquals(3, replayed.events.size, "concurrent cutover must import 3 events exactly once, never doubled")
    }

    @Test
    fun `ChatRoom compensates claims if ledger sealing fails so claims and ledger never diverge`() {
        var failWrites = false
        val failingLedger = object : LedgerStore {
            override fun append(e: ChatEvent, canonical: String, head: String) {
                if (failWrites) throw IllegalStateException("disk full")
            }
            override fun replayEach(onEvent: (ChatEvent) -> Unit): String? = null
        }
        val room = ChatRoom("compensate", 50, failingLedger)
        failWrites = true
        assertFailsWith<IllegalStateException> { room.join("alice", "ses-a") }
        assertNull(room.sessionFor("alice"), "failed join seal must roll back claim")

        failWrites = false
        room.join("alice", "ses-a")
        assertEquals("ses-a", room.sessionFor("alice"))

        failWrites = true
        assertFailsWith<IllegalStateException> { room.release("alice", "ses-a") }
        assertEquals("ses-a", room.sessionFor("alice"), "failed release seal must restore claim")
    }

    @Test
    fun `McpDialogueTransport backed by Redis delivers sayTo across HA replicas and drains once`() {
        val repA = RoomRegistry(100, "", null, store, redisEnv())
        val repB = RoomRegistry(100, "", null, store, redisEnv())
        val liveA = HolderLiveness(repA, Duration.ofDays(7), Duration.ofHours(1), store)
        val liveB = HolderLiveness(repB, Duration.ofDays(7), Duration.ofHours(1), store)
        val dlgA = McpDialogueTransport(repA, liveA, inboxCapacity = 2, redisStore = store)
        val dlgB = McpDialogueTransport(repB, liveB, inboxCapacity = 2, redisStore = store)
        val toolsA = ChatRoomTools(repA, liveA, listOf(dlgA))
        val toolsB = ChatRoomTools(repB, liveB, listOf(dlgB))

        toolsA.join("ha-dlg", "alice", null, toolContext = ctx("ses-alice"))
        toolsB.join("ha-dlg", "bob", null, toolContext = ctx("ses-bob"))

        // alice sends sayTo on Replica A -> bob drains on Replica B!
        val receipt = toolsA.sayTo("ha-dlg", "alice", "bob", "cross-replica whisper", ctx("ses-alice"))
        assertEquals(listOf("McpDialogueTransport"), receipt.deliveredVia)

        val drained = toolsB.pulse("ha-dlg", ctx("ses-bob")).directReplies
        assertEquals(1, drained.size)
        assertEquals("cross-replica whisper", drained.single().text)
        assertTrue(toolsB.pulse("ha-dlg", ctx("ses-bob")).directReplies.isEmpty(), "LRANGE+DEL must drain exactly once")

        // Capacity bound enforced loud in Redis Lua
        toolsA.sayTo("ha-dlg", "alice", "bob", "m1", ctx("ses-alice"))
        toolsA.sayTo("ha-dlg", "alice", "bob", "m2", ctx("ses-alice"))
        val full = assertFailsWith<IllegalStateException> {
            toolsA.sayTo("ha-dlg", "alice", "bob", "m3", ctx("ses-alice"))
        }
        assertTrue("inbox full" in (full.message ?: ""))
        dlgA.release("ses-bob")
        assertTrue(toolsB.pulse("ha-dlg", ctx("ses-bob")).directReplies.isEmpty(), "release clears Redis inbox")
    }

    @Test
    fun `ChatRoomTools emits sealed Joined once, skips idempotent re-claim, and emits Left on reclaimGone`() {
        val reg = RoomRegistry(100)
        val liveness = HolderLiveness(reg, Duration.ofDays(7), Duration.ofHours(1))
        val seen = CopyOnWriteArrayList<ChatEvent>()
        val tap = object : EventTransport {
            override fun emit(event: ChatEvent) { seen.add(event) }
        }
        val tools = ChatRoomTools(reg, liveness, listOf(tap))

        tools.join("g", "omo", listOf("wake#ear"), toolContext = ctx("ses-1"))
        val ledgerJoined = reg.room("g")!!.pulse().recent.filterIsInstance<ChatEvent.Joined>().single()
        val emittedJoined = seen.filterIsInstance<ChatEvent.Joined>().single()
        assertEquals(ledgerJoined.at, emittedJoined.at, "must emit the exact sealed Joined event, not a fresh timestamp")

        // Idempotent re-claim must NOT emit a duplicate Joined
        tools.join("g", "omo", listOf("wake#ear"), toolContext = ctx("ses-1"))
        assertEquals(1, seen.filterIsInstance<ChatEvent.Joined>().size, "idempotent re-claim must not emit duplicate Joined")

        // Lapse ses-1 past claim window, ses-2 reclaims -> emits Left then Joined
        liveness.touch("ses-1", Instant.now().minus(Duration.ofHours(2)))
        seen.clear()
        tools.join("g", "omo", null, toolContext = ctx("ses-2"))
        assertEquals(1, seen.filterIsInstance<ChatEvent.Left>().size, "reclaimGone must emit sealed Left")
        assertEquals(1, seen.filterIsInstance<ChatEvent.Joined>().size, "new holder claim must emit sealed Joined")
    }

    @Test
    fun `RoomEventStream concurrent attach and retire leaves zero orphaned listeners and carries formats and agentKind`() {
        val reg = RoomRegistry(100)
        val stream = RoomEventStream(reg, replayLimit = 100, emitterBacklog = 128)
        val liveness = HolderLiveness(reg, Duration.ofDays(7), Duration.ofHours(1))
        val tools = ChatRoomTools(reg, liveness, listOf(stream))
        tools.join("sse-race", "speaker", listOf("fmt#join"), seatSession = "s1", harnessKind = "opencode-serve", toolContext = ctx("ses-s"))

        val exec = Executors.newFixedThreadPool(8)
        val surviving = CopyOnWriteArrayList<org.springframework.web.servlet.mvc.method.annotation.SseEmitter>()
        try {
            val futures = (0 until 40).map { i ->
                exec.submit {
                    val em = stream.stream("sse-race", null)
                    if (i % 2 == 0) {
                        em.complete()
                    } else {
                        surviving.add(em)
                    }
                    tools.say("sse-race", "speaker", "burst-$i", null, null, ctx("ses-s"))
                }
            }
            futures.forEach { it.get(10, TimeUnit.SECONDS) }
            stream.awaitDrain()
        } finally {
            exec.shutdownNow()
        }
        assertEquals(surviving.size, stream.subscriberCount("sse-race"), "every surviving listener must remain registered with zero orphans")
        stream.shutdown()
        assertEquals(0, stream.subscriberCount("sse-race"))
    }

    @Test
    fun `PulseViews protects Said and Thought messages from Joined and Left churn storms`() {
        val room = ChatRoom("churn-proof", 500)
        room.join("speaker", "ses-speaker")
        repeat(5) { i -> room.say("speaker", "ses-speaker", "important-$i") }
        room.think("speaker", "ses-speaker", "deep-thought-1")
        room.think("speaker", "ses-speaker", "deep-thought-2")

        // Simulate 600 Joined/Left reseat churn events (> historyLimit=500!)
        repeat(300) { i ->
            room.join("churner", "ses-churn-$i")
            room.release("churner", "ses-churn-$i")
        }

        val pulse = room.pulse()
        assertEquals(50, pulse.recent.size, "pulse.recent stays bounded at 50")
        val says = pulse.recent.filterIsInstance<ChatEvent.Said>().map { it.text }
        val thoughts = pulse.recent.filterIsInstance<ChatEvent.Thought>().map { it.trace }
        assertEquals(listOf("important-0", "important-1", "important-2", "important-3", "important-4"), says, "Joined/Left churn must never evict Said")
        assertEquals(listOf("deep-thought-1", "deep-thought-2"), thoughts, "Joined/Left churn must never evict Thought")
        assertEquals(43, pulse.recent.count { it is ChatEvent.Joined || it is ChatEvent.Left }, "remaining 43 slots carry newest presence acts")
    }

    @Test
    fun `PlaneDirectoryHeartbeat fails loud on invalid config and plane name split with namespace`() {
        val reg = RoomRegistry(50)
        val mapper = ObjectMapper()
        val splitEnv = MockEnvironment()
            .withProperty("chorux.directory.enabled", "true")
            .withProperty("chorux.directory.plane", "plane-a")
            .withProperty("chorux.directory.base-url", "http://127.0.0.1:8080")
            .withProperty("chorux.directory.redis.host", server.host)
            .withProperty("chorux.directory.redis.port", server.bindPort.toString())
            .withProperty("chorux.namespace.enabled", "true")
            .withProperty("chorux.namespace.plane", "plane-b")
        val splitEx = assertFailsWith<IllegalArgumentException> {
            PlaneDirectoryHeartbeat(reg, mapper, splitEnv)
        }
        assertTrue("plane name split" in (splitEx.message ?: ""), "got: ${splitEx.message}")

        val badTtlEnv = MockEnvironment()
            .withProperty("chorux.directory.plane", "plane-a")
            .withProperty("chorux.directory.base-url", "http://127.0.0.1:8080")
            .withProperty("chorux.directory.ttl-seconds", "not-a-number")
            .withProperty("chorux.directory.redis.host", server.host)
            .withProperty("chorux.directory.redis.port", server.bindPort.toString())
        assertFailsWith<IllegalArgumentException> {
            PlaneDirectoryHeartbeat(reg, mapper, badTtlEnv)
        }
    }

    @Test
    fun `XmppEventTransport deduplicates HA presence, tracks joined groups, and restarts worker cleanly`() {
        val props = XmppTransportProperties(
            enabled = true, host = "127.0.0.1", port = 1, serviceName = "s", username = "u",
            password = "p", mucDomain = "m", nick = "mirror",
        )
        val reg = RoomRegistry(50)
        val xmppA = XmppEventTransport(props, reg, emptyList(), store)
        val xmppB = XmppEventTransport(props, reg, emptyList(), store)

        assertTrue(xmppA.claimInboundPresence("ops", "remote-peer", "join"))
        assertFalse(xmppB.claimInboundPresence("ops", "remote-peer", "join"), "sibling HA replica must deduplicate presence join")

        xmppA.emit(ChatEvent.Said("rejoin-me", "alice", "hello"))
        assertTrue("rejoin-me" in xmppA.trackedJoinedGroups(), "emitted group must be remembered for MUC rejoin on reconnect")

        // stop() -> start() cycle must spawn a fresh thread without IllegalThreadStateException
        xmppA.start()
        xmppA.stop()
        xmppA.start()
        assertTrue(xmppA.isRunning)
        xmppA.stop()
        assertFalse(xmppA.isRunning)
    }
}
