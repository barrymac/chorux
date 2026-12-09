package it.coining.chorux.room

import tools.jackson.databind.ObjectMapper
import it.coining.chorux.message.ChatEvent
import it.coining.chorux.message.SeatFacts
import java.io.BufferedInputStream
import java.io.ByteArrayOutputStream
import java.nio.ByteBuffer
import java.nio.channels.FileChannel
import java.nio.file.Files
import java.nio.file.Path
import java.nio.file.StandardOpenOption
import java.security.MessageDigest
import java.util.HexFormat

/**
 * The append-only ledger journal — the persistence tooth (mortality exhibit:
 * a restart wipes the room and the first customer day pays the price).
 *
 * Laws this file keeps:
 * - **Append+fsync BEFORE the room mutates.** A crash may leave the journal
 *   one event ahead of memory — replay heals that. Never the reverse: an
 *   event the room remembers but the journal lacks is a silent loss, the one
 *   defect class this codebase refuses everywhere.
 * - **One JSON line per sealed event**: the docs/02 wire shape plus the two
 *   chain values (`canonical`, `head`). The canonical form itself does not
 *   move (docs/02 is unchanged); the journal stores it beside the event so
 *   replay verifies the chain without re-deriving payload rules.
 * - **Replay verifies, never trusts**: each line's head must equal
 *   SHA-256(prevHead + canonical) — a mismatch anywhere is tamper-evidence
 *   and the room refuses to form, naming the file and line.
 * - **A torn tail is a crash artifact, not tamper**: an unparseable or
 *   unterminated FINAL line is truncated loudly; an unparseable MIDDLE line
 *   refuses the boot.
 * - **Occupants are live facts, never replayed** (L19): presence re-forms by
 *   real joins; only the sealed history and the head survive.
 * - **Fail loud on every IO path** (L11): durability was configured — a room
 *   that cannot persist refuses to pretend otherwise.
 */
class LedgerJournal private constructor(
    private val file: Path,
    private val mapper: ObjectMapper,
) : LedgerStore {
    private val channel: FileChannel

    init {
        try {
            channel = FileChannel.open(file, StandardOpenOption.CREATE, StandardOpenOption.APPEND)
        } catch (e: Exception) {
            throw IllegalStateException(
                "ledger journal $file: cannot open for append (${e.message}) — " +
                    "durability is configured, refusing silent in-memory fallback (L11 fail-loud)",
                e
            )
        }
    }

    companion object {
        fun open(dir: Path, group: String): LedgerJournal {
            try {
                Files.createDirectories(dir)
            } catch (e: Exception) {
                throw IllegalStateException(
                    "ledger dir $dir: cannot create (${e.message}) — " +
                        "durability is configured, refusing silent in-memory fallback (L11 fail-loud)",
                    e
                )
            }
            return LedgerJournal(dir.resolve("$group.jsonl"), ObjectMapper())
        }
    }

    /** The verified replay: bounded history material + the resumed head. */
    data class Replay(val events: List<ChatEvent>, val head: String?)

    @Synchronized
    override fun append(e: ChatEvent, canonical: String, head: String) {
        val line = LedgerCodec.encode(e, canonical, head) + "\n"
        try {
            channel.write(ByteBuffer.wrap(line.toByteArray(Charsets.UTF_8)))
            channel.force(true)
        } catch (t: Throwable) {
            throw IllegalStateException(
                "ledger journal $file: append failed (${t.message}) — " +
                    "the room refuses to lose a sealed event (L11 fail-loud)",
                t
            )
        }
    }

    private fun lineFields(e: ChatEvent, canonical: String, head: String): Map<String, Any?> = when (e) {
        is ChatEvent.Joined -> mapOf(
            "event" to "Joined", "group" to e.group, "handle" to e.handle, "at" to e.at.toString(),
            // the namespace registry rebuilds from the log alone (docs/02): the
            // claim's connection id and declared seat facts ride the line,
            // non-canonical (never entering the hash)
            "session" to e.session, "seat" to seatFields(e.seat),
        )
        is ChatEvent.Said -> mapOf(
            "event" to "Said", "group" to e.group, "handle" to e.handle, "at" to e.at.toString(),
            "text" to e.text, "formats" to e.formats, "links" to e.links,
        )
        is ChatEvent.Thought -> mapOf(
            "event" to "Thought", "group" to e.group, "handle" to e.handle, "at" to e.at.toString(),
            "trace" to e.trace,
        )
        is ChatEvent.Left -> mapOf(
            "event" to "Left", "group" to e.group, "handle" to e.handle, "at" to e.at.toString(),
        )
        is ChatEvent.Retired -> mapOf(
            "event" to "Retired", "group" to e.group, "handle" to e.handle, "at" to e.at.toString(),
            "session" to e.session, "evidence" to e.evidence,
        )
    } + mapOf("canonical" to canonical, "head" to head)

    private fun seatFields(seat: SeatFacts?): Map<String, String?>? = seat?.let {
        mapOf(
            "session" to it.session, "harness_kind" to it.harnessKind,
            "harness_address" to it.harnessAddress, "host" to it.host, "owner" to it.owner,
        )
    }

    /** Replay and verify. Throws [IllegalStateException] naming file and line on tamper. */
    override fun replay(): LedgerStore.Replay {
        val events = ArrayList<ChatEvent>()
        val head = replayEach { events.add(it) }
        return LedgerStore.Replay(events, head)
    }

    /** Stream-replay and verify the full SHA-256 chain without retaining all events in memory. */
    override fun replayEach(onEvent: (ChatEvent) -> Unit): String? {
        if (!Files.exists(file)) return null
        val fileSize = Files.size(file)
        if (fileSize == 0L) return null
        val md = MessageDigest.getInstance("SHA-256")
        val lineBuf = ByteArrayOutputStream(512)
        var prev: String? = null
        var lineNo = 0
        var offset = 0L
        var lineStart = 0L
        BufferedInputStream(Files.newInputStream(file), 65536).use { input ->
            val chunk = ByteArray(65536)
            while (true) {
                val n = input.read(chunk)
                if (n < 0) break
                var i = 0
                while (i < n) {
                    val b = chunk[i]
                    if (b == '\n'.code.toByte()) {
                        lineNo += 1
                        val body = lineBuf.toString(Charsets.UTF_8)
                        lineBuf.reset()
                        prev = verifyAndEmit(body, lineNo, prev, md, onEvent)
                        offset += 1
                        lineStart = offset
                    } else {
                        lineBuf.write(b.toInt())
                        offset += 1
                    }
                    i += 1
                }
            }
        }
        if (lineBuf.size() > 0) {
            lineNo += 1
            val body = lineBuf.toString(Charsets.UTF_8)
            val parsed = try {
                readValue(body)
            } catch (_: Exception) {
                System.err.println(
                    "chorux ledger: $file line $lineNo is a torn write (no trailing newline) — " +
                        "truncating the crash artifact and replaying the verified prefix"
                )
                channel.truncate(lineStart)
                return prev
            }
            prev = verifyParsed(parsed, lineNo, prev, md, onEvent)
        }
        return prev
    }

    private fun verifyAndEmit(
        body: String,
        lineNo: Int,
        prev: String?,
        md: MessageDigest,
        onEvent: (ChatEvent) -> Unit,
    ): String {
        val parsed = try {
            readValue(body)
        } catch (e: Exception) {
            throw IllegalStateException(
                "ledger journal $file line $lineNo: unparseable (${e.message}) — " +
                    "the chain refuses to resume over a broken middle (tamper-evidence, L10)",
                e
            )
        }
        return verifyParsed(parsed, lineNo, prev, md, onEvent)
    }

    private fun verifyParsed(
        parsed: Map<*, *>,
        lineNo: Int,
        prev: String?,
        md: MessageDigest,
        onEvent: (ChatEvent) -> Unit,
    ): String {
        val canonical = str(parsed, "canonical")
        val head = str(parsed, "head")
        val expect = sha256(md, prev, canonical)
        if (expect != head) {
            throw IllegalStateException(
                "ledger journal $file line $lineNo: chain mismatch — " +
                    "expected head $expect, journal says $head. Quiet edits re-head the chain (L10); " +
                    "the room refuses to form over a broken chain"
            )
        }
        onEvent(eventOf(parsed))
        return head
    }

    private fun readValue(body: String): Map<*, *> =
        mapper.readValue(body, Map::class.java)

    private fun str(m: Map<*, *>, k: String): String =
        m[k] as? String ?: throw IllegalStateException("field '$k' missing")

    @Suppress("UNCHECKED_CAST")
    private fun eventOf(m: Map<*, *>): ChatEvent {
        val group = str(m, "group"); val handle = str(m, "handle")
        val at = java.time.Instant.parse(str(m, "at"))
        return when (val kind = str(m, "event")) {
            "Joined" -> ChatEvent.Joined(
                group, handle, emptyList(),
                m["session"] as? String,
                (m["seat"] as? Map<*, *>)?.let { seatOf(it) },
                at,
            )
            "Said" -> ChatEvent.Said(
                group, handle,
                str(m, "text"),
                m["agentKind"] as? String,
                (m["formats"] as? List<*>)?.map { it.toString() } ?: emptyList(),
                (m["links"] as? List<*>)?.map { it.toString() } ?: emptyList(),
                at,
            )
            "Thought" -> ChatEvent.Thought(group, handle, str(m, "trace"), at)
            "Left" -> ChatEvent.Left(group, handle, at)
            "Retired" -> ChatEvent.Retired(group, handle, m["session"] as? String, str(m, "evidence"), at)
            else -> throw IllegalStateException("unknown event kind '$kind' in $file")
        }
    }

    private fun seatOf(m: Map<*, *>): SeatFacts = SeatFacts(
        m["session"] as? String, m["harness_kind"] as? String,
        m["harness_address"] as? String, m["host"] as? String, m["owner"] as? String,
    )

    private fun sha256(md: MessageDigest, prev: String?, canonical: String): String {
        md.reset()
        if (prev != null) md.update(prev.toByteArray(Charsets.UTF_8))
        md.update(canonical.toByteArray(Charsets.UTF_8))
        return HEX.formatHex(md.digest())
    }
}

private val HEX: HexFormat = HexFormat.of()
