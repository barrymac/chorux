package it.coining.chorux.room

import org.slf4j.LoggerFactory
import org.springframework.beans.factory.annotation.Autowired
import org.springframework.scheduling.annotation.Scheduled
import org.springframework.stereotype.Component
import redis.clients.jedis.params.SetParams
import java.time.Instant
import java.util.UUID

/**
 * The room's idle reaper (docs/14 "What the room owes" — L19's named debt:
 * *law but not yet code*), its tick. A holder connection silent past
 * `chorux.holder-liveness` is released exactly as on DELETE.
 *
 * Under Redis HA mode, acquires a short distributed lease (`SET NX EX`) so only
 * one replica sweeps per tick instead of N replicas racing and emitting duplicate
 * releases.
 */
@Component
class HolderReaper @Autowired constructor(
    private val liveness: HolderLiveness,
    private val redisStore: PlaneRedisStore? = null,
) {
    private val log = LoggerFactory.getLogger(HolderReaper::class.java)

    @Scheduled(fixedDelayString = "\${chorux.holder-reaper-ms:60000}")
    fun reap() {
        val store = redisStore
        if (store != null) {
            val lockKey = "chorux:${store.plane}:holder-reaper-lock"
            val token = UUID.randomUUID().toString()
            val acquired = try {
                store.pool.resource.use { j ->
                    "OK".equals(j.set(lockKey, token, SetParams().nx().ex(LEASE_SECONDS)), ignoreCase = true)
                }
            } catch (e: Exception) {
                log.warn("idle reaper: failed acquiring distributed lease in plane '{}': {}", store.plane, e.message)
                return
            }
            if (!acquired) return
            try {
                reapLocal()
            } finally {
                runCatching {
                    store.pool.resource.use { j ->
                        j.eval(RedisLedgerStore.RELEASE_LOCK_LUA, listOf(lockKey), listOf(token))
                    }
                }
            }
            return
        }
        reapLocal()
    }

    private fun reapLocal() {
        val released = liveness.sweep(Instant.now())
        if (released.isNotEmpty()) {
            log.info(
                "idle reaper: released {} lapsed holder connection(s): {}",
                released.size, released.keys,
            )
        }
    }

    companion object {
        private const val LEASE_SECONDS = 55L
    }
}
