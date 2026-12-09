package it.coining.chorux.room

import com.github.fppt.jedismock.RedisServer
import it.coining.chorux.surface.ConnectContract
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertNotNull
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.Test
import org.springframework.mock.env.MockEnvironment
import redis.clients.jedis.JedisPool
import tools.jackson.databind.ObjectMapper
import java.time.Instant

class PlaneDirectoryHeartbeatTest {

    @Test
    fun `heartbeat publishes live plane metadata into centralised Redis directory with TTL`() {
        val server = RedisServer.newRedisServer().start()
        try {
            val registry = RoomRegistry(historyLimit = 50)
            registry.formOrJoin("alpha", "agent-a", "s1")
            val mapper = ObjectMapper()
            val env = MockEnvironment()
                .withProperty("chorux.directory.plane", "dev")
                .withProperty("chorux.directory.base-url", "http://chorux-dev:8080/")
                .withProperty("chorux.directory.ttl-seconds", "45")
                .withProperty("chorux.directory.redis.host", server.host)
                .withProperty("chorux.directory.redis.port", server.bindPort.toString())
                .withProperty("chorux.directory.redis.db", "0")

            val hb = PlaneDirectoryHeartbeat(registry, mapper, env)
            try {
                hb.publishOnce(Instant.parse("2026-11-29T06:30:00Z"))
                val pool = JedisPool(server.host, server.bindPort)
                pool.use { p ->
                    p.resource.use { j ->
                        val raw = j.get("${PlaneDirectoryHeartbeat.KEY_PREFIX}dev")
                        assertNotNull(raw, "plane key must exist in Redis")
                        val tree = mapper.readTree(raw)
                        assertEquals("dev", tree.get("plane").asText())
                        assertEquals("http://chorux-dev:8080", tree.get("base").asText())
                        assertEquals(ConnectContract.SERVER_VERSION, tree.get("version").asText())
                        assertEquals(1, tree.get("rooms").asInt())
                        assertEquals(1, tree.get("occupants").asInt())
                        assertTrue(j.ttl("${PlaneDirectoryHeartbeat.KEY_PREFIX}dev") in 1..45)
                    }
                }
            } finally {
                hb.close()
            }
        } finally {
            server.stop()
        }
    }
}
