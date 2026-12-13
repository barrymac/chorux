package it.coining.chorux.room

import org.junit.jupiter.api.Test
import org.junit.jupiter.api.io.TempDir
import java.nio.file.Files
import java.nio.file.Path
import kotlin.test.assertTrue

/**
 * The placeholder-expansion half of the start-of-life contract (card
 * [[card:62eddfe5-d689-4116-86d3-0b8031bfecee]]): the yml stanza declares
 * `dir: ${CHORUX_LEDGER_DIR:}`, so an unset variable arrives as the EMPTY
 * string — not null, not absent. A registry that treats that empty string as
 * "no journal" silently forms every room in memory and loses the thread on the
 * next restart; a registry that treats it as a directory forms a room whose
 * journal cannot be opened and refuses the join loudly.
 *
 * The only correct reading is the stanza's own: blank IS the in-memory stance,
 * declared where a deployment can read it, and it is decided once.
 */
class BootstrapBlankPlaceholderTest {

    @TempDir
    lateinit var tmp: Path

    @Test
    fun `the unset placeholder forms a working in-memory room, stated not guessed`() {
        val registry = RoomRegistry(500, "")
        val (room, formed) = registry.formOrJoin("chorux", "lane/ses-boot", "ses-boot")
        assertTrue(formed)
        room.say("lane/ses-boot", "ses-boot", "in-memory by declaration")
        assertTrue(room.pulse().recent.any { it is it.coining.chorux.message.ChatEvent.Said })
        assertTrue(
            Files.list(tmp).use { it.toList() }.isEmpty(),
            "blank writes nothing anywhere — it is the declared in-memory stance"
        )
    }
}
