package it.coining.chorux.surface

import it.coining.chorux.message.ChatEvent
import it.coining.chorux.message.EventTransport
import it.coining.chorux.message.SeatFacts
import it.coining.chorux.room.PlaneRedisStore
import it.coining.chorux.room.RoomRegistry
import org.springframework.beans.factory.annotation.Autowired
import org.springframework.scheduling.annotation.Scheduled
import org.springframework.stereotype.Service
import redis.clients.jedis.JedisPool
import redis.clients.jedis.params.SetParams
import tools.jackson.databind.ObjectMapper
import java.time.Instant
import java.util.UUID
import java.util.concurrent.ConcurrentHashMap
import kotlin.math.min
import kotlin.math.pow
import kotlin.math.roundToLong

data class RoomSchedule(
    val group: String,
    val periodSeconds: Long,
    val content: String,
    val maxIdleTicks: Int,
    val handle: String,
    val backoffMultiplier: Double = 1.0,
    val maxPeriodSeconds: Long = periodSeconds,
    val excludePrefixes: List<String> = emptyList(),
    val doneFormats: List<String> = emptyList(),
    val requireSeatedPeer: Boolean = false,
)

interface RoomScheduleStore {
    fun upsert(schedule: RoomSchedule): RoomSchedule
    fun cancel(group: String): Boolean
    fun list(): List<RoomSchedule>
    /**
     * Acquire an exclusive firing lease for [group] for [ttlMillis] ms.
     * Returns true iff this replica won the lease for the current tick.
     */
    fun tryAcquireFireLease(group: String, owner: String, ttlMillis: Long): Boolean
}

class InMemoryRoomScheduleStore : RoomScheduleStore {
    private val schedules = ConcurrentHashMap<String, RoomSchedule>()
    private val leases = ConcurrentHashMap<String, Long>()

    override fun upsert(schedule: RoomSchedule): RoomSchedule {
        schedules[schedule.group] = schedule
        return schedule
    }

    override fun cancel(group: String): Boolean {
        leases.remove(group)
        return schedules.remove(group) != null
    }

    override fun list(): List<RoomSchedule> = schedules.values.sortedBy { it.group }

    override fun tryAcquireFireLease(group: String, owner: String, ttlMillis: Long): Boolean {
        val nowMs = System.currentTimeMillis()
        var won = false
        leases.compute(group) { _, expiresAt ->
            if (expiresAt == null || expiresAt <= nowMs) {
                won = true
                nowMs + ttlMillis
            } else {
                expiresAt
            }
        }
        return won
    }
}

/**
 * Redis-backed HA schedule store + distributed `SET NX PX` firing lease.
 *
 * Shares the plane's declared Redis store ([PlaneRedisStore]):
 * - `chorux:<plane>:schedules` HASH (`group -> JSON`) so schedules survive
 *   restarts and every replica sees the same runtime schedule table.
 * - `chorux:<plane>:schedule-lease:<group>` STRING (`SET NX PX`) so concurrent
 *   replicas during a `RollingUpdate` surge or multi-replica HA fire each tick
 *   at most once.
 */
class RedisRoomScheduleStore(
    private val plane: String,
    private val pool: JedisPool,
    private val mapper: ObjectMapper,
) : RoomScheduleStore {

    private val hashKey: String = "chorux:$plane:schedules"
    private fun leaseKey(group: String): String = "chorux:$plane:schedule-lease:$group"

    override fun upsert(schedule: RoomSchedule): RoomSchedule {
        val json = mapper.writeValueAsString(schedule)
        pool.resource.use { j -> j.hset(hashKey, schedule.group, json) }
        return schedule
    }

    override fun cancel(group: String): Boolean =
        pool.resource.use { j ->
            j.del(leaseKey(group))
            j.hdel(hashKey, group) > 0L
        }

    override fun list(): List<RoomSchedule> =
        pool.resource.use { j ->
            j.hgetAll(hashKey).values.mapNotNull { raw ->
                try {
                    mapper.readValue(raw, RoomSchedule::class.java)
                } catch (e: Exception) {
                    System.err.println("chorux schedule: skipping unreadable Redis entry: ${e.message}")
                    null
                }
            }.sortedBy { it.group }
        }

    override fun tryAcquireFireLease(group: String, owner: String, ttlMillis: Long): Boolean =
        pool.resource.use { j ->
            val res = j.set(leaseKey(group), owner, SetParams().nx().px(ttlMillis))
            "OK".equals(res, ignoreCase = true)
        }
}

@Service
class RoomScheduleService(
    private val registry: RoomRegistry,
    private val transports: List<EventTransport> = emptyList(),
    private val store: RoomScheduleStore = InMemoryRoomScheduleStore(),
    private val instanceId: String = UUID.randomUUID().toString(),
) {
    @Autowired
    constructor(
        registry: RoomRegistry,
        transports: List<EventTransport>,
        planeRedis: PlaneRedisStore?,
        mapper: ObjectMapper,
    ) : this(
        registry = registry,
        transports = transports,
        store = if (planeRedis != null) {
            RedisRoomScheduleStore(planeRedis.plane, planeRedis.pool, mapper)
        } else {
            InMemoryRoomScheduleStore()
        },
    )

    companion object {
        private const val RAIL_PREFIX = "rail/"
        private const val EAR_PREFIX = "ear/"

        fun isExcludedHandle(handle: String, excludePrefixes: List<String> = listOf(RAIL_PREFIX)): Boolean {
            val low = handle.trim().lowercase()
            return low.isEmpty() || excludePrefixes.any { low.startsWith(it) }
        }

        fun hasSeatedPeer(
            occupantHandles: Collection<String>,
            schedule: RoomSchedule,
        ): Boolean {
            val excluded = (listOf(RAIL_PREFIX, EAR_PREFIX) +
                schedule.excludePrefixes.map { it.trim().lowercase() } +
                schedule.handle.trim().lowercase()).distinct()
            return occupantHandles.any { !isExcludedHandle(it, excluded) }
        }

        fun hasDoneFormat(eventFormats: List<String>, doneFormats: List<String>): Boolean {
            if (eventFormats.isEmpty() || doneFormats.isEmpty()) return false
            val targets = doneFormats.map { it.trim().lowercase() }.filter { it.isNotEmpty() }.toSet()
            return eventFormats.any { it.trim().lowercase() in targets }
        }

        fun effectivePeriodSeconds(schedule: RoomSchedule, idleTicks: Int): Long {
            if (idleTicks <= 1 || schedule.backoffMultiplier <= 1.0) return schedule.periodSeconds
            val scaled = schedule.periodSeconds.toDouble() * schedule.backoffMultiplier.pow((idleTicks - 1).toDouble())
            val capped = min(schedule.maxPeriodSeconds.toDouble(), scaled)
            return capped.roundToLong().coerceAtLeast(schedule.periodSeconds)
        }

        fun computeIdleState(
            recent: List<ChatEvent>,
            ownHandle: String,
            excludePrefixes: List<String> = listOf(RAIL_PREFIX),
            doneFormats: List<String> = emptyList(),
        ): Pair<Instant?, Int> {
            var lastAt: Instant? = null
            var consecutiveIdle = 0
            val ownLow = ownHandle.trim().lowercase()
            for (ev in recent) {
                if (ev !is ChatEvent.Said) continue
                val who = ev.handle.trim().lowercase()
                if (who == ownLow) {
                    if (lastAt == null || ev.at.isAfter(lastAt)) lastAt = ev.at
                    consecutiveIdle += 1
                } else if (!isExcludedHandle(who, excludePrefixes)) {
                    if (lastAt == null || ev.at.isAfter(lastAt)) lastAt = ev.at
                    if (hasDoneFormat(ev.formats, doneFormats)) {
                        if (consecutiveIdle == 0) consecutiveIdle = 1
                    } else {
                        consecutiveIdle = 0
                    }
                }
            }
            return lastAt to consecutiveIdle
        }

        fun shouldFire(schedule: RoomSchedule, recent: List<ChatEvent>, now: Instant): Boolean {
            if (schedule.periodSeconds <= 0 || schedule.maxIdleTicks <= 0) return false
            val effectiveExcluded = (listOf(RAIL_PREFIX) + schedule.excludePrefixes.map { it.trim().lowercase() } + schedule.handle.trim().lowercase()).distinct()
            val (lastAt, consecutiveIdle) = computeIdleState(recent, schedule.handle, effectiveExcluded, schedule.doneFormats)
            if (consecutiveIdle >= schedule.maxIdleTicks) return false
            if (lastAt == null) return true
            val requiredWait = effectivePeriodSeconds(schedule, consecutiveIdle)
            return now.epochSecond - lastAt.epochSecond >= requiredWait
        }
    }

    fun upsert(schedule: RoomSchedule): RoomSchedule {
        require(schedule.group.isNotBlank()) { "group is required" }
        require(schedule.handle.isNotBlank()) { "handle is required" }
        require(schedule.content.isNotBlank()) { "content is required" }
        require(schedule.periodSeconds > 0) { "periodSeconds must be positive" }
        require(schedule.maxIdleTicks > 0) { "maxIdleTicks must be positive" }
        require(schedule.backoffMultiplier >= 1.0) { "backoffMultiplier must be >= 1.0" }
        require(schedule.maxPeriodSeconds >= schedule.periodSeconds) { "maxPeriodSeconds must be >= periodSeconds" }
        return store.upsert(schedule)
    }

    fun cancel(group: String): Boolean = store.cancel(group)

    fun list(): List<RoomSchedule> = store.list()

    @Scheduled(fixedDelayString = "\${chorux.schedule.poll-ms:30000}")
    fun tick() {
        tickAt(Instant.now())
    }

    fun tickAt(now: Instant): List<ChatEvent.Said> {
        val fired = mutableListOf<ChatEvent.Said>()
        val active = try {
            store.list()
        } catch (e: Exception) {
            System.err.println("chorux schedule: failed reading schedule store: ${e.message}")
            return fired
        }
        for (schedule in active) {
            val existing = registry.room(schedule.group)
            val pulse = existing?.pulse()
            val recent = pulse?.recent ?: emptyList()
            if (schedule.requireSeatedPeer) {
                val seated = pulse?.occupants?.map { it.handle } ?: emptyList()
                if (!hasSeatedPeer(seated, schedule)) continue
            }
            if (!shouldFire(schedule, recent, now)) continue
            val leaseMs = (schedule.periodSeconds * 500L).coerceIn(5_000L, 60_000L)
            val wonLease = try {
                store.tryAcquireFireLease(schedule.group, instanceId, leaseMs)
            } catch (e: Exception) {
                System.err.println("chorux schedule: lease check failed for '${schedule.group}': ${e.message}")
                false
            }
            if (!wonLease) continue
            val session = "chorux-schedule-${schedule.handle}"
            try {
                val (room, _, joined) = registry.formOrJoinWithEvent(
                    group = schedule.group,
                    handle = schedule.handle,
                    session = session,
                    seat = SeatFacts(session = session, harnessKind = "chorux-schedule"),
                )
                if (joined != null) {
                    transports.forEach { tap -> runCatching { tap.emit(joined) } }
                }
                val said = room.say(schedule.handle, session, schedule.content)
                transports.forEach { tap -> runCatching { tap.emit(said) } }
                fired.add(said)
            } catch (e: Exception) {
                System.err.println(
                    "chorux schedule: failed firing '${schedule.handle}' in '${schedule.group}': ${e.message}",
                )
            }
        }
        return fired
    }
}
