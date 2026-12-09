package it.coining.chorux.room

import it.coining.chorux.message.ChatEvent
import java.security.MessageDigest
import java.util.HexFormat

/**
 * C4 — the tamper-evident event chain (L10): canonical form + SHA-256
 * head re-heading. The canonical form is pinned byte-exactly in docs/02 —
 * CHANGING IT RE-HEADS HISTORY (protocol change; docs/02 moves first).
 *
 * Replay-order trap (retired here; was ChatRoom.kt:56-60 @ v0.1.0): the
 * head used to be a nullable `var` whose declaration had to precede the
 * journal-replay init block, because a later `= null` would wipe a
 * replayed head. Here the head is private-set, replay adopts exactly
 * once before the first live act (double-adopt fails loud), and every
 * later step only re-heads forward — no initializer can wipe it.
 */
internal class EventChain() {
    var head: String? = null
        private set

    /** Journal replay adopts its verified head — exactly once, before any live act re-heads the chain. */
    fun adoptReplayedHead(replayed: String?) {
        check(head == null) { "chain already headed ($head) — replay must precede the first live act" }
        head = replayed
    }

    /** Re-head over [e] and return the new head — append+fsync happens at the caller, BEFORE the room mutates. */
    fun rehead(e: ChatEvent): String {
        val next = sha256Hex((head.orEmpty()) + canonicalOf(e))
        head = next
        return next
    }

    /** Adopt an externally linearized head (Redis CAS or remote peer event). */
    fun syncHead(next: String?) {
        if (next != null) head = next
    }

    companion object {
        fun computeNextHead(prev: String?, canonical: String): String =
            sha256Hex((prev.orEmpty()) + canonical)
        fun canonicalOf(e: ChatEvent): String {
            val payload = when (e) {
                is ChatEvent.Said -> e.text + "|" + e.formats.joinToString(",") + "|" + e.links.joinToString(",")
                is ChatEvent.Thought -> e.trace
                is ChatEvent.Retired -> e.evidence
                else -> ""
            }
            return "${e::class.simpleName}|${e.group}|${e.handle}|${e.at}|$payload"
        }

        private val HEX: HexFormat = HexFormat.of()

        private fun sha256Hex(s: String): String =
            HEX.formatHex(MessageDigest.getInstance("SHA-256").digest(s.toByteArray(Charsets.UTF_8)))
    }
}
