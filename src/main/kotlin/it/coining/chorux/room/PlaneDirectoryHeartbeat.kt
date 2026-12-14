package it.coining.chorux.room

import it.coining.chorux.surface.ConnectContract
import jakarta.annotation.PostConstruct
import jakarta.annotation.PreDestroy
import org.slf4j.LoggerFactory
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty
import org.springframework.core.env.Environment
import org.springframework.scheduling.annotation.Scheduled
import org.springframework.stereotype.Component
import redis.clients.jedis.DefaultJedisClientConfig
import redis.clients.jedis.HostAndPort
import redis.clients.jedis.JedisPool
import redis.clients.jedis.params.SetParams
import tools.jackson.databind.ObjectMapper
import java.time.Instant

@Component
@ConditionalOnProperty(prefix = "chorux.directory", name = ["enabled"], havingValue = "true")
class PlaneDirectoryHeartbeat(
    private val registry: RoomRegistry,
    private val mapper: ObjectMapper,
    env: Environment,
) {
    private val log = LoggerFactory.getLogger(PlaneDirectoryHeartbeat::class.java)
    private val plane: String = requireNonBlank(env, "chorux.directory.plane")
    private val baseUrl: String = requireNonBlank(env, "chorux.directory.base-url").trimEnd('/')
    private val ttlSeconds: Long = parsePositiveLong(env, "chorux.directory.ttl-seconds", 60L)
    private val targetLabel: String
    private val pool: JedisPool

    init {
        val nsEnabled = env.getProperty("chorux.namespace.enabled")?.trim()?.equals("true", ignoreCase = true) == true
        if (nsEnabled) {
            val nsPlane = env.getProperty("chorux.namespace.plane")?.trim().orEmpty()
            require(nsPlane == plane) {
                "plane name split refused (L11/L12): chorux.directory.plane ('$plane') != " +
                    "chorux.namespace.plane ('$nsPlane') — one daemon serves one universe; align both keys"
            }
        }
        val host = requireNonBlank(env, "chorux.directory.redis.host")
        val port = parsePort(env, "chorux.directory.redis.port", 6379)
        val db = parseNonNegativeInt(env, "chorux.directory.redis.db", 10)
        targetLabel = "$host:$port/db$db"
        val password = env.getProperty("chorux.directory.redis.password").orEmpty()
        val timeoutMs = parsePositiveInt(env, "chorux.directory.redis.timeout-ms", 2000)
        require(baseUrl.startsWith("http://") || baseUrl.startsWith("https://")) {
            "chorux.directory.base-url '$baseUrl' must start with http:// or https:// (L11)"
        }
        val cfg = DefaultJedisClientConfig.builder()
            .connectionTimeoutMillis(timeoutMs)
            .socketTimeoutMillis(timeoutMs)
            .password(password.ifBlank { null })
            .database(db)
            .build()
        pool = JedisPool(PlaneRedisStore.poolConfig(timeoutMs), HostAndPort(host, port), cfg)
    }

    @PostConstruct
    fun registerAtBoot() {
        publishSafe(Instant.now())
    }

    @Scheduled(fixedDelay = 15_000L)
    fun heartbeat() {
        publishSafe(Instant.now())
    }

    fun publishOnce(now: Instant = Instant.now()): String {
        val snap = registry.snapshot()
        val payload = mapper.writeValueAsString(
            linkedMapOf(
                "plane" to plane,
                "base" to baseUrl,
                "version" to ConnectContract.SERVER_VERSION,
                "rooms" to snap.size,
                "occupants" to snap.sumOf { it.occupantCount },
                "updatedAt" to now.toString(),
            ),
        )
        pool.resource.use { j ->
            j.set("$KEY_PREFIX$plane", payload, SetParams().ex(ttlSeconds))
        }
        return payload
    }

    private var announcedInitialOk = false

    private fun publishSafe(now: Instant) {
        val t0 = System.nanoTime()
        try {
            publishOnce(now)
            if (!announcedInitialOk) {
                announcedInitialOk = true
                ConnectivityLog.emit(
                    target = targetLabel,
                    kind = "redis",
                    outcome = "ok",
                    latencyMs = (System.nanoTime() - t0) / 1_000_000L,
                    detail = "directory-heartbeat",
                    plane = plane,
                )
            }
        } catch (e: Exception) {
            announcedInitialOk = false
            ConnectivityLog.emit(
                target = targetLabel,
                kind = "redis",
                outcome = "fail",
                latencyMs = (System.nanoTime() - t0) / 1_000_000L,
                detail = "directory-heartbeat:${e.message ?: e::class.simpleName}",
                plane = plane,
            )
            log.warn("chorux directory heartbeat failed for plane '{}': {}", plane, e.message)
        }
    }

    @PreDestroy
    fun close() {
        runCatching { pool.close() }
    }

    companion object {
        const val KEY_PREFIX = "chorux:directory:plane:"

        private fun requireNonBlank(env: Environment, key: String): String =
            env.getProperty(key)?.trim()?.takeIf { it.isNotEmpty() }
                ?: throw IllegalArgumentException("$key is required when chorux.directory.enabled=true (L11)")

        private fun parsePositiveLong(env: Environment, key: String, default: Long): Long {
            val raw = env.getProperty(key)?.trim()
            if (raw.isNullOrEmpty()) return default
            val v = raw.toLongOrNull()
                ?: throw IllegalArgumentException("$key '$raw' must be a valid integer (L11 fail-loud)")
            require(v > 0L) { "$key must be positive, got $v (L11 fail-loud)" }
            return v
        }

        private fun parsePositiveInt(env: Environment, key: String, default: Int): Int {
            val raw = env.getProperty(key)?.trim()
            if (raw.isNullOrEmpty()) return default
            val v = raw.toIntOrNull()
                ?: throw IllegalArgumentException("$key '$raw' must be a valid integer (L11 fail-loud)")
            require(v > 0) { "$key must be positive, got $v (L11 fail-loud)" }
            return v
        }

        private fun parseNonNegativeInt(env: Environment, key: String, default: Int): Int {
            val raw = env.getProperty(key)?.trim()
            if (raw.isNullOrEmpty()) return default
            val v = raw.toIntOrNull()
                ?: throw IllegalArgumentException("$key '$raw' must be a valid integer (L11 fail-loud)")
            require(v >= 0) { "$key must be non-negative, got $v (L11 fail-loud)" }
            return v
        }

        private fun parsePort(env: Environment, key: String, default: Int): Int {
            val v = parsePositiveInt(env, key, default)
            require(v in 1..65535) { "$key must be in 1..65535, got $v (L11 fail-loud)" }
            return v
        }
    }
}
