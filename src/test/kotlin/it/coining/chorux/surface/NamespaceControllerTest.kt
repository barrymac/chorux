package it.coining.chorux.surface

import com.github.fppt.jedismock.RedisServer
import it.coining.chorux.message.SeatFacts
import it.coining.chorux.room.NamespaceRegistry
import it.coining.chorux.room.RoomRegistry
import org.junit.jupiter.api.AfterEach
import org.junit.jupiter.api.BeforeEach
import org.junit.jupiter.api.io.TempDir
import org.springframework.test.web.servlet.MockMvc
import org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get
import org.springframework.test.web.servlet.result.MockMvcResultMatchers.status
import org.springframework.test.web.servlet.setup.MockMvcBuilders
import redis.clients.jedis.JedisPool
import java.nio.file.Path
import java.time.Duration
import kotlin.test.Test
import kotlin.test.assertTrue

/**
 * GET /namespace/{nick} — the registry's read surface (docs/02). The nick is
 * whatever the room remembers, INCLUDING slashes: agent-address shapes
 * (owner/session) and every ear's own seat (ear/handle). A single-segment
 * route 404s those forever, stranding the drift law's handle token on every
 * real plane — this battery pins the full-remainder route from the HTTP
 * surface down.
 *
 * The rig is the house shape: a real registry over a real Redis protocol
 * server in-JVM (jedis-mock), real claims through RoomRegistry —
 * NamespaceRegistryTest's rig, MockMvc standing in for the HTTP surface.
 */
class NamespaceControllerTest {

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

    private val seat = SeatFacts(
        session = "01a1ecfb", harnessKind = "opencode",
        harnessAddress = "http://harness-dev:1", host = "host-a", owner = "barry",
    )

    private fun rig(): Pair<MockMvc, RoomRegistry> {
        val dir = tmp.resolve("ledger")
        val ns = NamespaceRegistry("dev", Duration.ofDays(7), Duration.ofDays(1), dir, pool)
        val rooms = RoomRegistry(500, dir.toString(), ns)
        val mvc = MockMvcBuilders.standaloneSetup(NamespaceController(ns)).build()
        return mvc to rooms
    }

    @Test
    fun `a slash-bearing nick is readable - the route takes the full remainder`() {
        val (mvc, rooms) = rig()
        rooms.formOrJoin("fleet", "dev-ops/01a1ecfb", "mcp-1", emptyList(), seat)
        val body = mvc.perform(get("/namespace/dev-ops/01a1ecfb"))
            .andExpect(status().isOk)
            .andReturn().response.contentAsString
        assertTrue("fleet" in body, "the slash nick's record answers: $body")
    }

    @Test
    fun `a single-segment nick still routes`() {
        val (mvc, rooms) = rig()
        rooms.formOrJoin("fleet", "relay-9", "mcp-2")
        val body = mvc.perform(get("/namespace/relay-9"))
            .andExpect(status().isOk)
            .andReturn().response.contentAsString
        assertTrue("fleet" in body, "the bare nick's record answers: $body")
    }

    @Test
    fun `an unknown slash nick 404s - the route decides, the container words it`() {
        val (mvc, _) = rig()
        // status-only, the house pattern (RoomEventStreamTest): MockMvc
        // standalone does not render ResponseStatusException reasons into
        // the body; the real server does — receipted live from a running
        // plane ("no nick remembered in plane '...'"). The battery pins
        // ROUTING: an unknown slash nick reaches the handler and 404s,
        // never a silent no-match from an unmatchable route.
        mvc.perform(get("/namespace/ghost/xyz"))
            .andExpect(status().isNotFound)
    }

    @Test
    fun `namespace listing filters by host for ear self-recovery`() {
        val (mvc, rooms) = rig()
        rooms.formOrJoin("fleet", "dev-ops/01a1ecfb", "mcp-1", emptyList(), seat)
        rooms.formOrJoin(
            "fleet",
            "peer/02b2ffff",
            "mcp-2",
            emptyList(),
            seat.copy(session = "02b2ffff", host = "host-b"),
        )
        val body = mvc.perform(get("/namespace").param("host", "host-a"))
            .andExpect(status().isOk)
            .andReturn().response.contentAsString
        assertTrue("dev-ops/01a1ecfb" in body, "host-a entry returned: $body")
        assertTrue("peer/02b2ffff" !in body, "host-b entry filtered out: $body")
    }
}
