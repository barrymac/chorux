package it.coining.chorux.surface

import com.github.fppt.jedismock.RedisServer
import it.coining.chorux.message.ChatEvent
import it.coining.chorux.room.RoomRegistry
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertFalse
import org.junit.jupiter.api.Assertions.assertThrows
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.Test
import redis.clients.jedis.JedisPool
import tools.jackson.databind.ObjectMapper
import java.time.Instant

class RoomScheduleTest {

    @Test
    fun `idle timer backs off exponentially on unanswered ticks and doneFormats replies, resets on real work, and caps at maxIdleTicks`() {
        val sched = RoomSchedule(
            group = "alpha",
            periodSeconds = 300,
            content = "@all check-in (reply formats=[status#done] if no change)",
            maxIdleTicks = 3,
            handle = "sched-bot",
            backoffMultiplier = 2.0,
            maxPeriodSeconds = 1200,
            excludePrefixes = listOf("alert-relay"),
            doneFormats = listOf("status#done"),
        )
        val t0 = Instant.parse("2026-11-28T03:00:00Z")

        val realWork = listOf(
            ChatEvent.Said("alpha", "sched-bot", "ping", at = t0),
            ChatEvent.Said("alpha", "agent-a/s1", "shipped PR", at = t0.plusSeconds(120)),
            ChatEvent.Said("alpha", "alert-relay", "noise", at = t0.plusSeconds(400)),
        )
        assertFalse(RoomScheduleService.shouldFire(sched, realWork, t0.plusSeconds(350)))
        assertTrue(RoomScheduleService.shouldFire(sched, realWork, t0.plusSeconds(425)))

        val decayed = realWork + listOf(
            ChatEvent.Said("alpha", "sched-bot", "ping", at = t0.plusSeconds(430)),
            ChatEvent.Said("alpha", "agent-a/s1", "still idle", formats = listOf("status#done"), at = t0.plusSeconds(440)),
            ChatEvent.Said("alpha", "sched-bot", "ping", at = t0.plusSeconds(750)),
        )
        assertFalse(RoomScheduleService.shouldFire(sched, decayed, t0.plusSeconds(1200)))
        assertTrue(RoomScheduleService.shouldFire(sched, decayed, t0.plusSeconds(1360)))

        val capped = decayed + listOf(
            ChatEvent.Said("alpha", "sched-bot", "ping", at = t0.plusSeconds(1370)),
        )
        assertFalse(RoomScheduleService.shouldFire(sched, capped, t0.plusSeconds(5000)))
    }

    @Test
    fun `runtime upsert fires opaque content, updates cadence immediately, and cancels cleanly`() {
        val registry = RoomRegistry(historyLimit = 50)
        val svc = RoomScheduleService(registry = registry)

        assertThrows(IllegalArgumentException::class.java) {
            svc.upsert(RoomSchedule("alpha", 300, "", 3, "sched-bot"))
        }

        svc.upsert(RoomSchedule("alpha", 300, "@all status", 3, "sched-bot", backoffMultiplier = 2.0, maxPeriodSeconds = 1200))
        val fired = svc.tickAt(Instant.now())
        assertEquals(1, fired.size)
        assertEquals("alpha", fired.single().group)
        assertEquals("@all status", fired.single().text)

        assertTrue(svc.cancel("alpha"))
        assertTrue(svc.tickAt(Instant.now().plusSeconds(5000)).isEmpty())
    }

    @Test
    fun `redis HA schedule store persists across restarts and SET NX lease enforces single-fire across competing replicas`() {
        val server = RedisServer.newRedisServer().start()
        try {
            val pool = JedisPool(server.host, server.bindPort)
            try {
                val mapper = ObjectMapper()
                val storeA = RedisRoomScheduleStore("test-plane", pool, mapper)
                val storeB = RedisRoomScheduleStore("test-plane", pool, mapper)

                val regA = RoomRegistry(historyLimit = 50)
                val regB = RoomRegistry(historyLimit = 50)
                val replicaA = RoomScheduleService(registry = regA, store = storeA, instanceId = "pod-a")
                val replicaB = RoomScheduleService(registry = regB, store = storeB, instanceId = "pod-b")

                val sched = RoomSchedule(
                    group = "ha-room",
                    periodSeconds = 60,
                    content = "@all check-in",
                    maxIdleTicks = 3,
                    handle = "sched-ha",
                    backoffMultiplier = 2.0,
                    maxPeriodSeconds = 300,
                )
                replicaA.upsert(sched)

                assertEquals(listOf(sched), replicaB.list())

                val now = Instant.now()
                val firedA = replicaA.tickAt(now)
                val firedB = replicaB.tickAt(now)
                assertEquals(1, firedA.size + firedB.size, "Exactly one replica must win the SET NX firing lease")
                assertEquals(1, firedA.size)
                assertEquals(0, firedB.size)

                assertTrue(replicaB.cancel("ha-room"))
                assertTrue(replicaA.list().isEmpty())
            } finally {
                pool.close()
            }
        } finally {
            server.stop()
        }
    }

    @Test
    fun `requireSeatedPeer skips empty and machine-only rooms and fires once a real peer sits in the room`() {
        val registry = RoomRegistry(historyLimit = 50)
        val svc = RoomScheduleService(registry = registry)
        svc.upsert(
            RoomSchedule(
                group = "wall",
                periodSeconds = 60,
                content = "@all check-in",
                maxIdleTicks = 3,
                handle = "sched-bot",
                excludePrefixes = listOf("relay-"),
                requireSeatedPeer = true,
            ),
        )

        assertTrue(svc.tickAt(Instant.now()).isEmpty(), "must not fire into an unformed room")

        registry.formOrJoin("wall", "ear/dev/pod/p", "s-ear")
        registry.formOrJoin("wall", "rail/mirror", "s-rail")
        registry.formOrJoin("wall", "relay-alerts", "s-relay")
        assertTrue(svc.tickAt(Instant.now()).isEmpty(), "must not fire when only ear/*, rail/*, or excluded handles sit in the room")

        registry.formOrJoin("wall", "agent-a/s1", "s-agent")
        val fired = svc.tickAt(Instant.now())
        assertEquals(1, fired.size, "must fire once a non-excluded peer is seated")
    }
}
