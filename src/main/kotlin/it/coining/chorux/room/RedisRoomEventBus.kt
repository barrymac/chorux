package it.coining.chorux.room

import it.coining.chorux.message.EventTransport
import it.coining.chorux.message.LocalEventTap
import jakarta.annotation.PostConstruct
import jakarta.annotation.PreDestroy
import org.slf4j.LoggerFactory
import org.springframework.beans.factory.annotation.Autowired
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty
import org.springframework.stereotype.Component
import redis.clients.jedis.Jedis
import redis.clients.jedis.JedisPubSub
import java.util.concurrent.atomic.AtomicBoolean

/**
 * Cross-replica room-event bus (Redis Pub/Sub + LRANGE catch-up on reconnect).
 *
 * Uses a dedicated standalone [Jedis] connection via [PlaneRedisStore.openDedicatedJedis]
 * so blocking `subscribe()` never pins a slot in the shared pool, and discovers
 * local taps via the typed [LocalEventTap] marker interface instead of reflection.
 */
@Component
@ConditionalOnProperty(prefix = "chorux.ledger", name = ["backend"], havingValue = "redis")
class RedisRoomEventBus(
    private val store: PlaneRedisStore,
    private val registry: RoomRegistry,
    @Autowired(required = false) private val transports: List<EventTransport> = emptyList(),
) {
    private val log = LoggerFactory.getLogger(RedisRoomEventBus::class.java)
    private val running = AtomicBoolean(false)
    private val hadPriorSubscribe = AtomicBoolean(false)
    @Volatile private var sub: JedisPubSub? = null
    @Volatile private var dedicatedConn: Jedis? = null
    @Volatile private var thread: Thread? = null

    private val localTaps: List<LocalEventTap>
        get() = transports.filterIsInstance<LocalEventTap>()

    @PostConstruct
    fun start() {
        if (!running.compareAndSet(false, true)) return
        val channel = RedisLedgerStore.eventsChannel(store.plane)
        val t = Thread({
            while (running.get()) {
                val t0 = System.nanoTime()
                val listener = object : JedisPubSub() {
                    override fun onSubscribe(ch: String?, subscribedChannels: Int) {
                        ConnectivityLog.emit(
                            target = "redis-pubsub:$channel",
                            kind = "redis",
                            outcome = "ok",
                            latencyMs = (System.nanoTime() - t0) / 1_000_000L,
                            detail = "room-events-subscribe",
                            plane = store.plane,
                        )
                        // On Pub/Sub reconnect (or post-boot subscribe), catch up any events missed while disconnected
                        if (hadPriorSubscribe.getAndSet(true)) {
                            catchUpAndFanOut()
                        }
                    }

                    override fun onMessage(ch: String?, message: String?) {
                        if (message == null) return
                        handleEnvelope(message)
                    }
                }
                sub = listener
                try {
                    store.openDedicatedJedis().use { j ->
                        dedicatedConn = j
                        j.subscribe(listener, channel)
                    }
                } catch (e: Exception) {
                    if (running.get()) {
                        ConnectivityLog.emit(
                            target = "redis-pubsub:$channel",
                            kind = "redis",
                            outcome = "fail",
                            latencyMs = (System.nanoTime() - t0) / 1_000_000L,
                            detail = "room-events-subscribe:${e.message ?: e::class.simpleName}",
                            plane = store.plane,
                        )
                        try { Thread.sleep(1000L) } catch (_: InterruptedException) { break }
                    }
                } finally {
                    dedicatedConn = null
                }
            }
        }, "chorux-redis-event-bus-${store.plane}")
        t.isDaemon = true
        t.start()
        thread = t
    }

    internal fun catchUpAndFanOut() {
        val caught = registry.catchUpAllRooms()
        caught.forEach { ev ->
            localTaps.forEach { tap ->
                try { tap.emit(ev) } catch (e: Exception) {
                    log.warn("cross-replica catch-up tap emit failed in {}: {}", ev.group, e.message)
                }
            }
        }
    }

    internal fun handleEnvelope(raw: String) {
        val env = LedgerCodec.decodeBusEnvelope(raw) ?: return
        if (env.nodeId == registry.nodeId) return
        try {
            val (event, _, head) = LedgerCodec.decode(env.line, "redis-bus:${env.group}")
            val applied = registry.applyRemoteEventWithResult(env.group, event, head, env.idx)
            applied.forEach { ev ->
                localTaps.forEach { tap ->
                    try { tap.emit(ev) } catch (e: Exception) {
                        log.warn("cross-replica tap emit failed in {}: {}", env.group, e.message)
                    }
                }
            }
        } catch (e: Exception) {
            log.warn("redis event bus failed to apply remote event in {}: {}", env.group, e.message)
        }
    }

    @PreDestroy
    fun stop() {
        running.set(false)
        try { sub?.unsubscribe() } catch (_: Exception) {}
        try { dedicatedConn?.close() } catch (_: Exception) {}
        thread?.interrupt()
    }
}
