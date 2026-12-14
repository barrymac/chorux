package it.coining.chorux.surface

import it.coining.chorux.message.ChatEvent
import it.coining.chorux.message.LocalEventTap
import it.coining.chorux.room.RoomRegistry
import jakarta.annotation.PreDestroy
import org.slf4j.LoggerFactory
import org.springframework.beans.factory.annotation.Value
import org.springframework.http.HttpStatus
import org.springframework.http.MediaType
import org.springframework.scheduling.annotation.Scheduled
import org.springframework.stereotype.Component
import org.springframework.web.bind.annotation.GetMapping
import org.springframework.web.bind.annotation.PathVariable
import org.springframework.web.bind.annotation.RequestHeader
import org.springframework.web.bind.annotation.RestController
import org.springframework.web.server.ResponseStatusException
import org.springframework.web.servlet.mvc.method.annotation.SseEmitter
import java.util.ArrayDeque
import java.util.concurrent.ArrayBlockingQueue
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.CountDownLatch
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicBoolean
import java.util.concurrent.atomic.AtomicLong

/**
 * The listening half of the duplex client: one GET holds a live SSE stream
 * of the group's events; the four tools (same app) are the speaking half.
 * Mouth and ear ride one host, one port, one protocol.
 *
 * Implements [LocalEventTap] so cross-replica fan-out discovers this tap by
 * type rather than class-name reflection. Listener attach/detach is serialized
 * through `groups.compute` / `groups.computeIfPresent` (eliminating orphaned
 * listeners), retirement is single-shot via [AtomicBoolean], and each listener
 * drains on a Java 21 virtual thread (`Thread.ofVirtual()`).
 */
@RestController
@Component
class RoomEventStream(
    private val registry: RoomRegistry,
    @Value("\${chorux.stream.replay-limit:500}") private val replayLimit: Int,
    /** Per-listener bound of frames awaiting one listener's socket — the slow-consumer
     *  fence. Must cover a full-ring resume: default 512 > default replay-limit 500. */
    @Value("\${chorux.stream.emitter-backlog:512}") private val emitterBacklog: Int,
) : LocalEventTap {

    private val log = LoggerFactory.getLogger(RoomEventStream::class.java)

    private data class Sequenced(val id: Long, val name: String, val data: Map<String, Any?>)

    private sealed interface Frame {
        data class Event(val s: Sequenced) : Frame
        data class Comment(val text: String) : Frame
        data class Barrier(val latch: CountDownLatch) : Frame
    }

    private class Listener(
        val group: String,
        val emitter: SseEmitter,
        backlog: Int,
        private val onRetire: (Listener, String, Int) -> Unit,
    ) : Runnable {
        val queue = ArrayBlockingQueue<Frame>(backlog)
        val retired = AtomicBoolean(false)
        val thread: Thread = Thread.ofVirtual().name("sse-tap-$group").unstarted(this)

        fun isRetired(): Boolean = retired.get()

        fun retire(why: String) {
            if (!retired.compareAndSet(false, true)) return
            val dropped = queue.iterator().asSequence().filterIsInstance<Frame.Event>().count()
            try { emitter.complete() } catch (_: Exception) {}
            thread.interrupt()
            onRetire(this, why, dropped)
            queue.forEach { if (it is Frame.Barrier) it.latch.countDown() }
        }

        override fun run() {
            while (!retired.get()) {
                val f = try { queue.take() } catch (e: InterruptedException) { return }
                when (f) {
                    is Frame.Barrier -> f.latch.countDown()
                    is Frame.Event -> send(SseEmitter.event().id(f.s.id.toString()).name(f.s.name).data(f.s.data))
                    is Frame.Comment -> send(SseEmitter.event().comment(f.text))
                }
            }
        }

        private fun send(builder: SseEmitter.SseEventBuilder) {
            try {
                emitter.send(builder)
            } catch (e: Exception) {
                retire("send failed: ${e::class.simpleName}: ${e.message}")
            }
        }
    }

    private class GroupStream {
        val listeners = ConcurrentHashMap.newKeySet<Listener>()
        val ring = ArrayDeque<Sequenced>()
        var seq = 0L
    }

    /** Live group streams; an entry exists only while it has listeners. */
    private val groups = ConcurrentHashMap<String, GroupStream>()

    private val directoryListeners = ConcurrentHashMap.newKeySet<Listener>()
    private val directorySeq = AtomicLong(0L)

    @GetMapping("/rooms/events.stream", produces = [MediaType.TEXT_EVENT_STREAM_VALUE])
    fun roomDirectoryStream(): SseEmitter {
        val emitter = SseEmitter(0L)
        try { emitter.send(SseEmitter.event().comment("hb")) } catch (_: Exception) {}
        val listener = Listener("__directory__", emitter, emitterBacklog) { l, why, dropped ->
            log.warn("sse directory listener retired (dropped={}): {}", dropped, why)
            directoryListeners.remove(l)
        }
        directoryListeners += listener
        val initial = registry.snapshot().map { summaryWire(it) }
        offer(
            listener,
            Frame.Event(Sequenced(directorySeq.incrementAndGet(), "Snapshot", mapOf("rooms" to initial))),
            "directory snapshot",
        )
        listener.thread.start()

        emitter.onCompletion { listener.retire("listener completed") }
        emitter.onTimeout { listener.retire("listener timeout") }
        emitter.onError { listener.retire("listener error") }

        return emitter
    }

    @GetMapping("/rooms/{group}/events.stream", produces = [MediaType.TEXT_EVENT_STREAM_VALUE])
    fun stream(
        @PathVariable group: String,
        @RequestHeader("Last-Event-ID", required = false) lastEventId: Long?,
    ): SseEmitter {
        registry.room(group)
            ?: throw ResponseStatusException(HttpStatus.NOT_FOUND,
                "no room '$group' — groups form on join, not on eavesdrop")

        val emitter = SseEmitter(0L)
        try { emitter.send(SseEmitter.event().comment("hb")) } catch (_: Exception) {}
        val listener = Listener(group, emitter, emitterBacklog) { l, why, dropped ->
            log.warn("sse listener retired in {} (dropped={}): {} — Last-Event-ID resume + :gap honesty is its cure", group, dropped, why)
            groups.computeIfPresent(group) { _, g ->
                synchronized(g) {
                    g.listeners.remove(l)
                    if (g.listeners.isEmpty()) null else g
                }
            }
        }

        // Atomic attach via groups.compute eliminates the race where a retiring
        // last listener removes the GroupStream while a new listener attaches.
        groups.compute(group) { _, existing ->
            val gs = existing ?: GroupStream()
            synchronized(gs) {
                gs.listeners += listener
                val last = lastEventId
                if (last != null) {
                    val floor = gs.ring.firstOrNull()?.id
                    val gap: String? = when {
                        floor == null -> "gap ${last + 1}..open"
                        last > gs.ring.last().id -> "gap ${last + 1}..open"
                        last + 1 < floor -> "gap ${last + 1}..${floor - 1}"
                        else -> null
                    }
                    if (gap != null) offer(listener, Frame.Comment(gap), "resume :gap")
                    gs.ring.filter { it.id > last }
                        .forEach { offer(listener, Frame.Event(it), "resume replay") }
                }
            }
            gs
        }
        listener.thread.start()

        emitter.onCompletion { listener.retire("listener completed") }
        emitter.onTimeout { listener.retire("listener timeout") }
        emitter.onError { listener.retire("listener error") }

        return emitter
    }

    override fun emit(event: ChatEvent) {
        try {
            val gs = groups[event.group]
            if (gs != null) {
                synchronized(gs) {
                    val frame = Sequenced(++gs.seq, event::class.simpleName ?: "Event", wire(event))
                    gs.ring.addLast(frame)
                    while (gs.ring.size > replayLimit) gs.ring.removeFirst()
                    gs.listeners.toList().forEach { l -> offer(l, Frame.Event(frame), "live frame") }
                }
            }
            if (directoryListeners.isNotEmpty()) {
                val summary = registry.summary(event.group)
                val payload = mapOf(
                    "group" to event.group,
                    "occupantCount" to (summary?.occupantCount ?: 0),
                    "lastEventAt" to (summary?.lastEventAt ?: event.at).toString(),
                    "event" to (event::class.simpleName ?: "Event"),
                )
                val frame = Sequenced(directorySeq.incrementAndGet(), "RoomUpdated", payload)
                directoryListeners.toList().forEach { l -> offer(l, Frame.Event(frame), "directory update") }
            }
        } catch (e: Exception) {
            log.error("sse tap emit failed in {}: {}", event.group, e.toString())
        }
    }

    @Scheduled(fixedRateString = "\${chorux.stream.heartbeat-ms:15000}")
    fun heartbeat() {
        groups.forEach { (_, gs) ->
            synchronized(gs) {
                gs.listeners.toList().forEach { l -> offer(l, Frame.Comment("hb"), "heartbeat") }
            }
        }
        directoryListeners.toList().forEach { l -> offer(l, Frame.Comment("hb"), "directory heartbeat") }
    }

    private fun offer(l: Listener, frame: Frame, what: String) {
        if (l.isRetired()) return
        if (!l.queue.offer(frame))
            l.retire("backlog overflow ($emitterBacklog frames) at $what — slow consumer")
    }

    internal fun awaitDrain() {
        val live = groups.values.flatMap { gs -> synchronized(gs) { gs.listeners.toList() } } +
            directoryListeners.toList()
        live.forEach { l ->
            val latch = CountDownLatch(1)
            if (!l.isRetired() && l.queue.offer(Frame.Barrier(latch)))
                latch.await(10, TimeUnit.SECONDS)
        }
    }

    @PreDestroy
    fun shutdown() {
        (groups.values.flatMap { gs -> synchronized(gs) { gs.listeners.toList() } } + directoryListeners.toList())
            .forEach { it.retire("tap shutdown") }
    }

    internal fun subscriberCount(group: String): Int = groups[group]?.listeners?.count { !it.isRetired() } ?: 0

    internal fun directorySubscriberCount(): Int = directoryListeners.count { !it.isRetired() }

    private fun summaryWire(room: it.coining.chorux.room.RoomSummary): Map<String, Any?> = mapOf(
        "group" to room.group,
        "occupantCount" to room.occupantCount,
        "lastEventAt" to room.lastEventAt?.toString(),
    )

    /** Verbatim event, one JSON object per SSE data frame. No interpretation. */
    private fun wire(e: ChatEvent): Map<String, Any?> = when (e) {
        is ChatEvent.Said -> mapOf(
            "type" to "Said", "group" to e.group, "handle" to e.handle, "at" to e.at.toString(),
            "text" to e.text, "agentKind" to e.agentKind, "formats" to e.formats, "links" to e.links,
        )
        is ChatEvent.Thought -> mapOf(
            "type" to "Thought", "group" to e.group, "handle" to e.handle, "at" to e.at.toString(),
            "trace" to e.trace,
        )
        is ChatEvent.Joined -> mapOf(
            "type" to "Joined", "group" to e.group, "handle" to e.handle, "at" to e.at.toString(),
            "formats" to e.formats, "session" to e.session,
            "seat" to e.seat?.let { s -> mapOf(
                "session" to s.session, "harness_kind" to s.harnessKind,
                "harness_address" to s.harnessAddress, "host" to s.host, "owner" to s.owner,
            ) },
        )
        is ChatEvent.Left -> mapOf("type" to "Left", "group" to e.group, "handle" to e.handle, "at" to e.at.toString())
        is ChatEvent.Retired -> mapOf(
            "type" to "Retired", "group" to e.group, "handle" to e.handle, "at" to e.at.toString(),
            "session" to e.session, "evidence" to e.evidence,
        )
    }
}
