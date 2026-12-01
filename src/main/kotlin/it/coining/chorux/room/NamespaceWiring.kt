package it.coining.chorux.room

import org.springframework.beans.factory.ObjectProvider
import org.springframework.beans.factory.annotation.Value
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty
import org.springframework.context.annotation.Bean
import org.springframework.context.annotation.Configuration
import redis.clients.jedis.DefaultJedisClientConfig
import redis.clients.jedis.HostAndPort
import redis.clients.jedis.JedisPool
import java.nio.file.Path
import java.time.Duration

/**
 * The namespace registry's wiring (docs/02): one shared store per plane, the
 * daemon its only writer. OPT-IN like the journal and the XMPP transport —
 * `chorux.namespace.enabled=false` (the shipped default) means the plane
 * runs with no remembered namespace; `true` makes the plane name, the Redis
 * keys, and both windows REQUIRED, refused loud at startup (L11 — never a
 * silent default, never a guessed plane).
 *
 * The bean is created BEFORE the surface serves: Spring starts the web
 * server through SmartLifecycle after every singleton is initialized, so the
 * rebuild-at-boot finishes before the first join can be checked against the
 * plane.
 */
/**
 * Shared per-plane Redis connection handle exposed when `chorux.namespace.enabled=true`.
 * Reused by [NamespaceRegistry] and [it.coining.chorux.surface.RoomScheduleService] so
 * HA schedule state and firing leases ride the exact same declared plane store with zero
 * duplicate config keys or silent defaults (L11).
 */
class PlaneRedisStore(
    val plane: String,
    val pool: JedisPool,
)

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
    ): PlaneRedisStore {
        require(host.isNotBlank()) {
            "chorux.namespace.redis.host is required when the namespace registry is enabled — " +
                "the shared per-plane store is a declared deployment fact, never guessed (L11)"
        }
        val clientConfig = DefaultJedisClientConfig.builder()
            .connectionTimeoutMillis(timeoutMs)
            .socketTimeoutMillis(timeoutMs)
            .password(password.ifBlank { null })
            .database(db)
            .build()
        val pool = JedisPool(HostAndPort(host, port), clientConfig)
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
        return PlaneRedisStore(plane, pool)
    }

    @Bean
    fun namespaceRegistry(
        store: PlaneRedisStore,
        @Value("\${chorux.namespace.horizon}") horizon: Duration,
        @Value("\${chorux.namespace.active-window}") activeWindow: Duration,
        @Value("\${chorux.ledger.dir:}") ledgerDir: String,
        liveness: ObjectProvider<HolderLiveness>,
        env: org.springframework.core.env.Environment,
    ): NamespaceRegistry {
        val ledgerBackend = env.getProperty("chorux.ledger.backend")?.trim()?.lowercase() ?: "file"
        val t0 = System.nanoTime()
        return NamespaceRegistry(
            store.plane, horizon, activeWindow,
            ledgerDir.takeIf { it.isNotBlank() }?.let(Path::of),
            store.pool,
            connections = { session, at -> liveness.getObject().stateOf(session, at) },
            reconcileRedisClaims = ledgerBackend == "redis",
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
