package it.coining.chorux.room

import org.junit.jupiter.api.Test
import org.junit.jupiter.api.io.TempDir
import java.nio.file.Files
import java.nio.file.Path
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith
import kotlin.test.assertFalse
import kotlin.test.assertNull
import kotlin.test.assertTrue

/**
 * The pod's start-of-life contract, pinned (card
 * [[card:62eddfe5-d689-4116-86d3-0b8031bfecee]]).
 *
 * The defect was a bootstrap path referencing a runtime shape that cannot
 * exist at pod start: the stanza declares blank = in-memory, but an unset
 * `CHORUX_LEDGER_DIR` reaches the registry as the empty placeholder
 * expansion, the journal was skipped for every room, and every restart
 * re-formed the room empty — a thread lost pre-commit with no error anywhere.
 *
 * Pinned from both ends, at the layer that actually decides:
 * - the stance is taken ONCE, at start-of-life, never re-decided per room;
 * - `""` (placeholder expansion) and unset are the SAME absence;
 * - a configured-but-unusable directory refuses the boot instead of
 *   silently degrading to in-memory;
 * - a configured directory survives a restart: the thread is still there,
 *   occupants are not (they are live facts, L19).
 */
class BootstrapJournalStanceTest {

    @TempDir
    lateinit var tmp: Path

    @Test
    fun `blank is the in-memory stance, never a path`() {
        assertNull(RoomRegistry.resolveJournalDir(""), "the unset placeholder expansion is in-memory")
        assertNull(RoomRegistry.resolveJournalDir("   "), "whitespace is the same absence, never a directory")
    }

    @Test
    fun `a configured directory is resolved at start-of-life`() {
        val dir = tmp.resolve("ledger")
        Files.createDirectories(dir)
        assertEquals(dir.toAbsolutePath(), RoomRegistry.resolveJournalDir(dir.toString()))
    }

    @Test
    fun `a path that is not a usable directory refuses loudly, naming the law`() {
        val file = tmp.resolve("a-file")
        Files.writeString(file, "not a dir")
        val ex = assertFailsWith<IllegalStateException> {
            LedgerJournal.open(file.resolve("journal"), "chorux")
        }
        assertTrue((ex.message ?: "").contains("refusing silent in-memory fallback"), "got: ${ex.message}")
        assertTrue((ex.message ?: "").contains("L11"), "the refusal must name the law it keeps, got: ${ex.message}")
    }

    @Test
    fun `a configured directory the registry cannot use refuses the room, never a silent in-memory fall-back`() {
        val blocked = tmp.resolve("blocked")
        Files.writeString(blocked, "occupied")
        val registry = RoomRegistry(500, blocked.resolve("journal").toString())
        val ex = assertFailsWith<IllegalStateException> { registry.formOrJoin("chorux", "lane/ses-boot", "ses-boot") }
        assertTrue((ex.message ?: "").contains("refusing silent in-memory fallback"), "got: ${ex.message}")
    }

    @Test
    fun `a resumed pod thread survives restart when the journal dir is configured`() {
        val dir = tmp.resolve("ledger")
        Files.createDirectories(dir)

        val first = RoomRegistry(500, dir.toString())
        val (room, formed) = first.formOrJoin("chorux", "lane/ses-boot", "ses-boot")
        assertTrue(formed, "the first join forms the room")
        room.say("lane/ses-boot", "ses-boot", "the pre-commit thread")
        val saysBefore = room.pulse().recent.count { it is it.coining.chorux.message.ChatEvent.Said }
        assertTrue(saysBefore >= 1, "the pre-restart say is in the room")

        val resumed = RoomRegistry(500, dir.toString())
        resumed.formOrJoin("chorux", "lane/ses-boot", "ses-boot")
        val pulse = resumed.room("chorux")!!.pulse()
        assertTrue(pulse.ledgerHead != null, "a replayed chain has a head")
        assertEquals(
            saysBefore, pulse.recent.count { it is it.coining.chorux.message.ChatEvent.Said },
            "the thread the pod wrote before the restart is still in the room"
        )
    }

    @Test
    fun `with no directory the restart is honestly empty - the declared in-memory stance`() {
        val first = RoomRegistry(500, "")
        val (room, _) = first.formOrJoin("chorux", "lane/ses-boot", "ses-boot")
        room.say("lane/ses-boot", "ses-boot", "gone after restart")

        val resumed = RoomRegistry(500, "")
        val (_, formed) = resumed.formOrJoin("chorux", "lane/ses-boot", "ses-boot")
        assertTrue(formed, "in-memory re-forms the room — the declared stance, stated out loud")
        assertFalse(
            resumed.room("chorux")!!.pulse().recent.any { it is it.coining.chorux.message.ChatEvent.Said },
            "no history is promised where none is configured"
        )
    }
}
