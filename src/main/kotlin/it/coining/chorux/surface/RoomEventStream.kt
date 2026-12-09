package it.coining.chorux.surface

import it.coining.chorux.message.ChatEvent
import it.coining.chorux.message.EventTransport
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

/**
 * The listening half of the duplex client: one GET holds a live SSE stream
 * of the group's events; the three tools (same app) are the speaking half.
 * Mouth and ear ride one host, one port, one protocol.
 *
 * Attachment is lawful by construction: this is an [EventTransport], so the
 * fan-out happens at the surface's seam taps (docs/07 — the member's
 * intentional act), never inside the room. The room keeps its pinned
 * public surface — join/say/think/pulse, nothing that could push.
 *
 * The stream is content-agnostic like the room it mirrors: every event
 * forwards verbatim (L2). Wake-gating — mention filters, wake rights,
 * quoted-poke framing — is ear/agent business, downwind of this endpoint.
 *
 * Resilient by protocol: frames carry SSE `id:` (per-group sequence), and a
 * reconnecting listener may present `Last-Event-ID` — anything still in the
 * replay ring is re-sent, in order, before live frames resume. A listener
 * whose window is not covered by the ring gets an honest
 * `:gap <from>..<to>` comment NAMING the lost id range — `..open` when no
 * retained window can bound it (a fresh formation, or a cursor beyond the
 * ring's top: a restarted sequence space); a contiguous tail
 * (floor == last+1) is exact resume, never rung as a gap; a window the ring
 * cannot cover is never silently replayed as if nothing was missed —
 * catching up further is what pulse is for. Server-rendered `:hb` comments
 * keep the wire warm so tunnels and proxies can't silently strangle an
 * idle-looking stream. A retiring listener's WARN names the count of room
 * events it dropped (`dropped=N`) — the fabric's loss is measurable, never
 * silent.
 *
 * Queue-fed end to end (the tolerance law): the room's threads —
 * the HTTP tool thread on a member's act and Smack's reader via ingest ->
 * tapLocal — NEVER wait on a listener. Every frame, replay and heartbeat
 * alike, is offered (non-blocking) to a per-listener bounded backlog under
 * the group monitor, and sent by that listener's own daemon thread — so
 * per-listener FIFO order equals ring order, a stalled socket can only
 * ever retire its own listener, and no send of any kind sits on a caller's
 * thread or under the monitor.
 *
 * Fail-loud: listening to a group that does not exist is a 404, never a
 * silent formation (groups form on join, not on eavesdrop).
 */
@RestController
@Component
class RoomEventStream(
    private val registry: RoomRegistry,
    @Value("\${chorux.stream.replay-limit:500}") private val replayLimit: Int,
    /** Per-listener bound of frames awaiting one listener's socket — the slow-consumer
     *  fence. Must cover a full-ring resume: default 512 > default replay-limit 500. */
    @Value("\${chorux.stream.emitter-backlog:512}") private val emitterBacklog: Int,
) : EventTransport {

    private val log = LoggerFactory.getLogger(RoomEventStream::class.java)

    private data class Sequenced(val id: Long, val name: String, val data: Map<String, Any?>)

    /** One unit of listener work: a room event, a transport comment (:hb/:gap),
     *  or a drain barrier carrying its own latch. Frames are IMMUTABLE — each
     *  listener's own thread renders the SSE wire form fresh at send time.
     *  A builder must never be shared across listeners: SseEventBuilder.build()
     *  is stateful (it re-saves its text on every call), so one instance sent
     *  to N listeners leaks N-1 blank-line frames onto listeners 2..N and
     *  races its own StringBuilder across threads. One event, one identical
     *  frame per listener — verbatim fan-out (L2). */
    private sealed interface Frame {
        data class Event(val s: Sequenced) : Frame
        data class Comment(val text: String) : Frame
        data class Barrier(val latch: CountDownLatch) : Frame
    }

    /**
     * A listener: its emitter, its bounded backlog, and the daemon thread
     * that drains both. Isolation is the point — one listener's stalled
     * socket can only ever wedge itself; retirement (overflow, send death,
     * lifecycle callback, shutdown) is loud, single-shot, and its own cure
     * is the protocol's: reconnect with Last-Event-ID, meet the :gap. The
     * retirement WARN carries the listener's dropped event count, so the
     * loss is measurable, never silent.
     */
    private class Listener(
        val group: String,
        val emitter: SseEmitter,
        backlog: Int,
        private val onRetire: (Listener, String, Int) -> Unit,
    ) : Runnable {
        val queue = ArrayBlockingQueue<Frame>(backlog)
        @Volatile var retired = false
        val thread = Thread(this, "sse-tap-$group").apply { isDaemon = true }

        fun retire(why: String) {
            if (retired) return
            retired = true
            // the fabric's loss, counted: room events sitting undelivered in
            // this listener's backlog at death (comments and barriers are
            // framing, not loss). Weakly consistent snapshot — an
            // observability number, not an accounting one.
            val dropped = queue.iterator().asSequence().filterIsInstance<Frame.Event>().count()
            try { emitter.complete() } catch (_: Exception) {}
            thread.interrupt()
            onRetire(this, why, dropped)
            queue.forEach { if (it is Frame.Barrier) it.latch.countDown() }
        }

        override fun run() {
            while (!retired) {
                val f = try { queue.take() } catch (e: InterruptedException) { return }
                when (f) {
                    is Frame.Barrier -> f.latch.countDown()
                    is Frame.Event -> send(SseEmitter.event().id(f.s.id.toString()).name(f.s.name).data(f.s.data))
                    is Frame.Comment -> send(SseEmitter.event().comment(f.text))
                }
            }
        }

        /** Rendered here, on this listener's own thread, from immutable frame
         *  data — one builder per send, never shared. */
        private fun send(builder: SseEmitter.SseEventBuilder) {
            try {
                emitter.send(builder)
            } catch (e: Exception) {
                // IO death AND lifecycle death both mean the listener is
                // gone — retire loud; callbacks may not fire outside
                // container async, so this loop is its own cleanup.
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

    /** Room-directory SSE listeners (`GET /rooms/events.stream`): receive an
     *  initial `Snapshot` of live rooms plus push `RoomUpdated` metadata frames
     *  (`group`, `occupantCount`, `lastEventAt`, `event`) whenever any room
     *  forms or sees activity. Strictly queue-fed (same bounded backlog as
     *  per-room taps) and L2-opaque (never carries `text`). */
    private val directoryListeners = ConcurrentHashMap.newKeySet<Listener>()
    private val directorySeq = java.util.concurrent.atomic.AtomicLong(0L)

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
        // Queue an initial keepalive comment into Spring's early-send buffer so Tomcat
        // flushes HTTP 200 + text/event-stream immediately on return without occupying
        // a listener queue slot.
        try { emitter.send(SseEmitter.event().comment("hb")) } catch (_: Exception) {}
        val gs = groups.computeIfAbsent(group) { GroupStream() }
        val listener = Listener(group, emitter, emitterBacklog) { l, why, dropped ->
            log.warn("sse listener retired in {} (dropped={}): {} — Last-Event-ID resume + :gap honesty is its cure", group, dropped, why)
            val g = groups[group]
            if (g != null) {
                synchronized(g) { g.listeners.remove(l) }
                if (g.listeners.isEmpty()) groups.remove(group, g)
            }
        }

        // Honest resume, queue-fed: the :gap comment and the ring's surviving
        // tail ride the SAME bounded FIFO as live frames, offered under the
        // group monitor, so a resume can never reorder against a concurrent
        // emit — and the request thread never sends at all. The gap is NAMED:
        // the lost range, bounded when the ring's floor bounds it, open when
        // nothing can (fresh formation, or a cursor past the ring's top).
        synchronized(gs) {
            gs.listeners += listener
            val last = lastEventId
            if (last != null) {
                val floor = gs.ring.firstOrNull()?.id
                val gap: String? = when {
                    floor == null -> "gap ${last + 1}..open"
                    last > gs.ring.last().id -> "gap ${last + 1}..open"
                    last + 1 < floor -> "gap ${last + 1}..${floor - 1}"
                    else -> null // the ring covers the cursor — exact resume, no gap
                }
                if (gap != null) offer(listener, Frame.Comment(gap), "resume :gap")
                gs.ring.filter { it.id > last }
                    .forEach { offer(listener, Frame.Event(it), "resume replay") }
            }
        }
        listener.thread.start()

        emitter.onCompletion { listener.retire("listener completed") }
        emitter.onTimeout { listener.retire("listener timeout") }
        emitter.onError { listener.retire("listener error") }

        return emitter
    }

    /** Seam tap (docs/07): the surface emits; we sequence, ring and forward.
     *  Queue-fed: this NEVER sends inline — frames are offered to bounded
     *  per-listener backlogs under the group monitor (offer never blocks, so
     *  the monitor is held for microseconds, never across a send) and sent by
     *  listener threads, so one stalled consumer can only ever retire itself.
     *  A sink must NEVER throw through the tap — the pinned door stands:
     *  failures retire the listener loud and never break the member's act. */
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

    /** Keepalive comment so no proxy or tunnel mistakes silence for a dead
     *  stream; also the vacuum for group entries whose listeners all left.
     *  Rides the same bounded queues — the heartbeat never waits on a socket. */
    @Scheduled(fixedRateString = "\${chorux.stream.heartbeat-ms:15000}")
    fun heartbeat() {
        groups.forEach { (_, gs) ->
            synchronized(gs) {
                gs.listeners.toList().forEach { l -> offer(l, Frame.Comment("hb"), "heartbeat") }
            }
        }
        directoryListeners.toList().forEach { l -> offer(l, Frame.Comment("hb"), "directory heartbeat") }
    }

    /** Offer one frame to one listener, never blocking: a full backlog means the
     *  consumer is slower than its catch-up — retire it loud, drop the frame,
     *  and let the protocol's resume be the cure. Never throws through the tap. */
    private fun offer(l: Listener, frame: Frame, what: String) {
        if (l.retired) return
        if (!l.queue.offer(frame))
            l.retire("backlog overflow ($emitterBacklog frames) at $what — slow consumer")
    }

    /**
     * Test-visible drain point: returns once every live listener has
     * processed a barrier queued after all frames offered before this call
     * — those frames are sent (or the listener has retired) by then. A
     * listener whose backlog is already full is stalled by definition and
     * is skipped; a listener that retires concurrently is bounded, not hung.
     */
    internal fun awaitDrain() {
        val live = groups.values.flatMap { gs -> synchronized(gs) { gs.listeners.toList() } } +
            directoryListeners.toList()
        live.forEach { l ->
            val latch = CountDownLatch(1)
            if (!l.retired && l.queue.offer(Frame.Barrier(latch)))
                latch.await(10, TimeUnit.SECONDS)
        }
    }

    @PreDestroy
    fun shutdown() {
        (groups.values.flatMap { gs -> synchronized(gs) { gs.listeners.toList() } } + directoryListeners.toList())
            .forEach { it.retire("tap shutdown") }
    }

    /** Test-visible fan-out census — a retiring listener is retired the moment it says so:
     *  the census reads the flag, never the bookkeeping's set-removal. */
    internal fun subscriberCount(group: String): Int = groups[group]?.listeners?.count { !it.retired } ?: 0

    internal fun directorySubscriberCount(): Int = directoryListeners.count { !it.retired }

    private fun summaryWire(room: it.coining.chorux.room.RoomSummary): Map<String, Any?> = mapOf(
        "group" to room.group,
        "occupantCount" to room.occupantCount,
        "lastEventAt" to room.lastEventAt?.toString(),
    )

    /** Verbatim event, one JSON object per SSE data frame. No interpretation. */
    private fun wire(e: ChatEvent): Map<String, Any?> = when (e) {
        is ChatEvent.Said -> mapOf(
            "type" to "Said", "group" to e.group, "handle" to e.handle, "at" to e.at.toString(),
            "text" to e.text, "formats" to e.formats, "links" to e.links,
        )
        is ChatEvent.Thought -> mapOf(
            "type" to "Thought", "group" to e.group, "handle" to e.handle, "at" to e.at.toString(),
            "trace" to e.trace,
        )
        is ChatEvent.Joined -> mapOf(
            "type" to "Joined", "group" to e.group, "handle" to e.handle, "at" to e.at.toString(),
            "session" to e.session,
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
