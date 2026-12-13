package it.coining.chorux.room

import it.coining.chorux.message.ChatEvent
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertNotNull
import org.junit.jupiter.api.Assertions.assertNull
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.io.TempDir
import java.nio.file.Files
import java.nio.file.Path

class RoomRegistryWarmTest {

    @Test
    fun `restarted registry warms legal journaled rooms on boot so history and streams never 404`(@TempDir dir: Path) {
        val first = RoomRegistry(historyLimit = 50, ledgerDir = dir.toString())
        val (room, _) = first.formOrJoin("eric-backfill", "pilot", "s1")
        room.say("pilot", "s1", "Track 3 DONE receipt")

        Files.writeString(dir.resolve("bad@group.jsonl"), "")

        val restarted = RoomRegistry(historyLimit = 50, ledgerDir = dir.toString())
        restarted.awaitWarmed()
        val warmed = restarted.room("eric-backfill")
        assertNotNull(warmed, "journaled room must be open immediately after restart")
        assertEquals(listOf("eric-backfill"), restarted.snapshot().map { it.group })
        val says = warmed!!.pulse().recent.filterIsInstance<ChatEvent.Said>()
        assertEquals(1, says.size)
        assertEquals("Track 3 DONE receipt", says.single().text)
        assertNull(restarted.room("bad@group"))
    }
}
