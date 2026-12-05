package it.coining.chorux.room

import it.coining.chorux.message.EventTransport
import jakarta.annotation.PostConstruct
import jakarta.annotation.PreDestroy
import org.slf4j.LoggerFactory
import org.springframework.beans.factory.annotation.Autowired
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty
import org.springframework.stereotype.Component
import redis.clients.jedis.JedisPubSub
import java.util.concurrent.atomic.AtomicBoolean

@Component
@ConditionalOnProperty(prefix = "chorux.ledger", name = ["backend"], havingValue = "redis")
class RedisRoomEventBus(
    private val store: PlaneRedisStore,
    private val registry: RoomRegistry,
    @Autowired(required = false) private val transports: List<EventTransport> = emptyList(),
) {
    private val log = LoggerFactory.getLogger(RedisRoomEventBus::class.java)
    private val running = AtomicBoolean(false)
    @Volatile private var sub: JedisPubSub? = null
    @Volatile private var thread: Thread? = null

    private val localTaps: List<EventTransport>
        get() = transports.filter { it::class.simpleName == "RoomEventStream" }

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
                    }

                    override fun onMessage(ch: String?, message: String?) {
                        if (message == null) return
                        handleEnvelope(message)
                    }
                }
                sub = listener
                try {
                    store.pool.resource.use { j -> j.subscribe(listener, channel) }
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
                }
            }
        }, "chorux-redis-event-bus-${store.plane}")
        t.isDaemon = true
        t.start()
        thread = t
    }

    internal fun handleEnvelope(raw: String) {
        val (senderNode, group, line) = LedgerCodec.decodeBusEnvelope(raw) ?: return
        if (senderNode == registry.nodeId) return
        try {
            val (event, _, head) = LedgerCodec.decode(line, "redis-bus:$group")
            registry.applyRemoteEvent(group, event, head)
            localTaps.forEach { tap ->
                try { tap.emit(event) } catch (e: Exception) {
                    log.warn("cross-replica tap emit failed in {}: {}", group, e.message)
                }
            }
        } catch (e: Exception) {
            log.warn("redis event bus failed to apply remote event in {}: {}", group, e.message)
        }
    }

    @PreDestroy
    fun stop() {
        running.set(false)
        try { sub?.unsubscribe() } catch (_: Exception) {}
        thread?.interrupt()
    }
}
