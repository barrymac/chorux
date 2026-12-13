package it.coining.chorux.room

import it.coining.chorux.message.ChatEvent
import java.io.BufferedInputStream
import java.io.ByteArrayOutputStream
import java.nio.ByteBuffer
import java.nio.channels.FileChannel
import java.nio.file.Files
import java.nio.file.Path
import java.nio.file.StandardOpenOption
import java.security.MessageDigest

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
) : LedgerStore, AutoCloseable {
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
            return LedgerJournal(dir.resolve("$group.jsonl"))
        }
    }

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
                LedgerCodec.parseMap(body)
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

    @Synchronized
    override fun close() {
        channel.close()
    }

    private fun verifyAndEmit(
        body: String,
        lineNo: Int,
        prev: String?,
        md: MessageDigest,
        onEvent: (ChatEvent) -> Unit,
    ): String {
        val parsed = try {
            LedgerCodec.parseMap(body)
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
        val canonical = LedgerCodec.str(parsed, "canonical")
        val head = LedgerCodec.str(parsed, "head")
        val expect = LedgerCodec.sha256(md, prev, canonical)
        if (expect != head) {
            throw IllegalStateException(
                "ledger journal $file line $lineNo: chain mismatch — " +
                    "expected head $expect, journal says $head. Quiet edits re-head the chain (L10); " +
                    "the room refuses to form over a broken chain"
            )
        }
        onEvent(LedgerCodec.eventOf(parsed, file.toString()))
        return head
    }
}
