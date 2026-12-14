package it.coining.chorux.room

import jakarta.annotation.PreDestroy
import org.apache.commons.pool2.impl.GenericObjectPoolConfig
import org.springframework.beans.factory.ObjectProvider
import org.springframework.beans.factory.annotation.Value
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty
import org.springframework.context.annotation.Bean
import org.springframework.context.annotation.Configuration
import org.springframework.core.env.Environment
import redis.clients.jedis.DefaultJedisClientConfig
import redis.clients.jedis.HostAndPort
import redis.clients.jedis.Jedis
import redis.clients.jedis.JedisPool
import java.nio.file.Path
import java.time.Duration

/**
 * Shared per-plane Redis connection handle exposed when `chorux.namespace.enabled=true`.
 * Reused by [NamespaceRegistry], [RedisLedgerStore], [SeatClaims], [HolderLiveness],
 * [it.coining.chorux.transport.mcp.McpDialogueTransport], and
 * [it.coining.chorux.surface.RoomScheduleService] so HA state rides the exact same
 * declared plane store with bounded pool sizing, clean shutdown, and a dedicated
 * non-pooled connection factory for blocking Pub/Sub subscribers (L11).
 */
class PlaneRedisStore(
    val plane: String,
    val pool: JedisPool,
    private val dedicatedFactory: (() -> Jedis)? = null,
) : AutoCloseable {

    /**
     * Open a dedicated standalone [Jedis] connection outside the shared pool so
     * blocking `subscribe()` calls never pin a pooled connection slot.
     * Falls back to borrowing from [pool] only in unit tests that construct
     * [PlaneRedisStore] directly with a test pool and no standalone factory.
     */
    fun openDedicatedJedis(): Jedis = dedicatedFactory?.invoke() ?: pool.resource

    @PreDestroy
    override fun close() {
        runCatching { pool.close() }
    }

    companion object {
        const val DEFAULT_POOL_MAX_TOTAL = 64
        const val DEFAULT_POOL_MAX_IDLE = 32
        const val DEFAULT_POOL_MIN_IDLE = 4

        fun poolConfig(timeoutMs: Int): GenericObjectPoolConfig<Jedis> =
            GenericObjectPoolConfig<Jedis>().apply {
                maxTotal = DEFAULT_POOL_MAX_TOTAL
                maxIdle = DEFAULT_POOL_MAX_IDLE
                minIdle = DEFAULT_POOL_MIN_IDLE
                setMaxWait(Duration.ofMillis(timeoutMs.toLong().coerceAtLeast(2000L)))
                testOnBorrow = true
                testWhileIdle = true
                timeBetweenEvictionRuns = Duration.ofSeconds(30)
                minEvictableIdleDuration = Duration.ofMinutes(1)
            }
    }
}

/**
 * The namespace registry's wiring (docs/02): one shared store per plane, the
 * daemon its only writer. OPT-IN like the journal and the XMPP transport —
 * `chorux.namespace.enabled=false` (the shipped default) means the plane
 * runs with no remembered namespace; `true` makes the plane name, the Redis
 * keys, and both windows REQUIRED, refused loud at startup (L11 — never a
 * silent default, never a guessed plane).
 */
@Configuration
@ConditionalOnProperty(prefix = "chorux.namespace", name = ["enabled"], havingValue = "true")
class NamespaceWiring {

    @Bean
    fun planeRedisStore(
        @Value("\${chorux.namespace.plane}") plane: String,
        @Value("\${chorux.namespace.redis.host}") host: String,
        @Value("\${chorux.namespace.redis.port:6379}") port: Int,
        @Value("\${chorux.namespace.redis.db:0}") db: Int,
        @Value("\${chorux.namespace.redis.password:}") password: String,
        @Value("\${chorux.namespace.redis.timeout-ms:2000}") timeoutMs: Int,
        env: Environment,
    ): PlaneRedisStore {
        require(plane.isNotBlank()) {
            "chorux.namespace.plane is required when the namespace registry is enabled (L11)"
        }
        require(host.isNotBlank()) {
            "chorux.namespace.redis.host is required when the namespace registry is enabled — " +
                "the shared per-plane store is a declared deployment fact, never guessed (L11)"
        }
        require(port in 1..65535) {
            "chorux.namespace.redis.port must be in 1..65535, got $port (L11 fail-loud)"
        }
        require(db >= 0) {
            "chorux.namespace.redis.db must be non-negative, got $db (L11 fail-loud)"
        }
        require(timeoutMs > 0) {
            "chorux.namespace.redis.timeout-ms must be positive, got $timeoutMs (L11 fail-loud)"
        }
        val dirEnabled = env.getProperty("chorux.directory.enabled")?.trim()?.equals("true", ignoreCase = true) == true
        if (dirEnabled) {
            val dirPlane = env.getProperty("chorux.directory.plane")?.trim().orEmpty()
            require(dirPlane == plane.trim()) {
                "plane name split refused (L11/L12): chorux.namespace.plane ('${plane.trim()}') != " +
                    "chorux.directory.plane ('$dirPlane') — one daemon serves one universe; align both keys"
            }
        }
        val endpoint = HostAndPort(host, port)
        val pwd = password.ifBlank { null }
        val clientConfig = DefaultJedisClientConfig.builder()
            .connectionTimeoutMillis(timeoutMs)
            .socketTimeoutMillis(timeoutMs)
            .password(pwd)
            .database(db)
            .build()
        val pubSubClientConfig = DefaultJedisClientConfig.builder()
            .connectionTimeoutMillis(timeoutMs)
            .socketTimeoutMillis(0)
            .password(pwd)
            .database(db)
            .build()
        val pool = JedisPool(PlaneRedisStore.poolConfig(timeoutMs), endpoint, clientConfig)
        val t0 = System.nanoTime()
        try {
            pool.resource.use { j -> j.ping() }
            ConnectivityLog.emit(
                target = "$host:$port/db$db",
                kind = "redis",
                outcome = "ok",
                latencyMs = (System.nanoTime() - t0) / 1_000_000L,
                detail = "namespace-redis-ping",
                plane = plane,
            )
        } catch (e: Exception) {
            runCatching { pool.close() }
            ConnectivityLog.emit(
                target = "$host:$port/db$db",
                kind = "redis",
                outcome = "fail",
                latencyMs = (System.nanoTime() - t0) / 1_000_000L,
                detail = "namespace-redis-ping:${e.message ?: e::class.simpleName}",
                plane = plane,
            )
            throw e
        }
        return PlaneRedisStore(plane, pool) { Jedis(endpoint, pubSubClientConfig) }
    }

    @Bean
    fun namespaceRegistry(
        store: PlaneRedisStore,
        @Value("\${chorux.namespace.horizon}") horizon: Duration,
        @Value("\${chorux.namespace.active-window}") activeWindow: Duration,
        @Value("\${chorux.ledger.dir:}") ledgerDir: String,
        liveness: ObjectProvider<HolderLiveness>,
        env: Environment,
    ): NamespaceRegistry {
        val ledgerBackend = env.getProperty("chorux.ledger.backend")?.trim()?.lowercase()
            ?.takeIf { it.isNotEmpty() } ?: "file"
        require(ledgerBackend == "file" || ledgerBackend == "redis") {
            "chorux.ledger.backend '$ledgerBackend': want 'file' or 'redis' (L11 fail-loud)"
        }
        val t0 = System.nanoTime()
        return NamespaceRegistry(
            store.plane, horizon, activeWindow,
            ledgerDir.takeIf { it.isNotBlank() }?.let(Path::of),
            store.pool,
            connections = { session, at -> liveness.getObject().stateOf(session, at) },
            reconcileRedisClaims = ledgerBackend == "redis",
            connectionsWithJedis = { jedis, session, at -> liveness.getObject().stateOf(session, at, jedis) },
        ).apply {
            if (ledgerBackend == "redis") {
                ConnectivityLog.emit(
                    target = "redis-ledger:${store.plane}",
                    kind = "ledger",
                    outcome = "ok",
                    latencyMs = (System.nanoTime() - t0) / 1_000_000L,
                    detail = "namespace-preserve-redis-ha",
                    plane = store.plane,
                )
            } else {
                try {
                    rebuild()
                    ConnectivityLog.emit(
                        target = if (ledgerDir.isNotBlank()) ledgerDir else "in-memory",
                        kind = "ledger",
                        outcome = "ok",
                        latencyMs = (System.nanoTime() - t0) / 1_000_000L,
                        detail = "namespace-rebuild",
                        plane = store.plane,
                    )
                } catch (e: Exception) {
                    ConnectivityLog.emit(
                        target = if (ledgerDir.isNotBlank()) ledgerDir else "in-memory",
                        kind = "ledger",
                        outcome = "fail",
                        latencyMs = (System.nanoTime() - t0) / 1_000_000L,
                        detail = "namespace-rebuild:${e.message ?: e::class.simpleName}",
                        plane = store.plane,
                    )
                    throw e
                }
            }
        }
    }
}
