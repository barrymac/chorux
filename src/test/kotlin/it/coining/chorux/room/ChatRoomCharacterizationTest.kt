package it.coining.chorux.room

import it.coining.chorux.message.ChatEvent
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.io.TempDir
import java.nio.file.Path
import java.util.concurrent.CountDownLatch
import java.util.concurrent.Executors
import kotlin.test.assertContains
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith
import kotlin.test.assertFalse
import kotlin.test.assertNull
import kotlin.test.assertTrue

/**
 * CHARACTERIZATION RACK (feathers rung 1) — pins ChatRoom/RoomRegistry
 * behavior AS-IS at v0.1.0, line map of HANDOVER-feathers-program.md.
 *
 * This rack is a harness, not a verdict: every quirk named below is
 * OBSERVED behavior, anchored deliberately (doctrine-cleaning gets its
 * own attribution later). The four named quirks:
 *   Q1 two refusal classes (IAE formation/not-in-room vs ISE claim conflicts)
 *   Q2 non-atomic formed flag (check-then-act window in formOrJoin)
 *   Q3 link distinctness-of-window (distinct applies AFTER the raw last-50)
 *   Q4 replay never rehydrates occupants (L19: live facts are not state)
 * …plus the declaration-order survival of the replayed chain head.
 */
class ChatRoomCharacterizationTest {

    // ---- Q1: the two refusal classes, pinned per site -------------------

    @Test
    fun `Q1a join while handle is held by another live connection is ISE — claim conflict`() {
        val room = ChatRoom("q1", 100)
        room.join("vee", "ses-vee")
        val ex = assertFailsWith<IllegalStateException> { room.join("vee", "ses-other") }
        assertContains(ex.message!!, "held by another live connection")
        assertContains(ex.message!!, "any free handle")
    }

    @Test
    fun `Q1b say from an unjoined handle is IAE — not a claim conflict`() {
        val room = ChatRoom("q1", 100)
        val ex = assertFailsWith<IllegalArgumentException> { room.say("ghost", "ses-ghost", "hi") }
        assertContains(ex.message!!, "not in room")
        assertContains(ex.message!!, "forms the group")
    }

    @Test
    fun `Q1c say as an occupant whose claim another connection holds is ISE`() {
        val room = ChatRoom("q1", 100)
        room.join("vee", "ses-vee")
        room.release("vee", "ses-vee")
        // rejoin re-creates the occupant under a NEW claim: the old session is
        // an occupant's stale session — claim conflict (ISE), not not-in-room
        room.join("vee", "ses-real")
        val ex = assertFailsWith<IllegalStateException> { room.say("vee", "ses-vee", "hi") }
        assertContains(ex.message!!, "say-as-held refused")
        assertContains(ex.message!!, "join again on this connection")
    }

    @Test
    fun `Q1d think enforces the same held-check as say`() {
        val room = ChatRoom("q1", 100)
        room.join("vee", "ses-vee")
        room.release("vee", "ses-vee")
        assertFailsWith<IllegalArgumentException> { room.think("vee", "ses-vee", "trace") }
    }

    // ---- Q2: non-atomic formed flag ------------------------------------

    @Test
    fun `Q2 racing formOrJoin callers may both be told formed - at least one always is (as-is check-then-act)`() {
        // AS-IS anchor: `formed` is read from containsKey BEFORE computeIfAbsent
        // commits, so concurrent first-joiners can each see formed=true. The
        // invariant that always holds (and is pinned here): at least one
        // caller is told formed=true, and every caller gets the same room.
        // Pinning "exactly one" would be doctrine-cleaning, not characterization.
        val r = RoomRegistry(500)
        val pool = Executors.newFixedThreadPool(4)
        val ready = CountDownLatch(4)
        val go = CountDownLatch(1)
        val results = java.util.Collections.synchronizedList(ArrayList<Pair<ChatRoom, Boolean>>())
        repeat(4) {
            pool.submit {
                ready.countDown(); go.await()
                results.add(r.formOrJoin("race-room", "h$it", "ses-$it"))
            }
        }
        ready.await(); go.countDown(); pool.shutdown(); assertTrue(pool.awaitTermination(10, java.util.concurrent.TimeUnit.SECONDS))
        assertEquals(4, results.size)
        assertTrue(results.any { it.second }, "at least one former must be told formed=true")
        assertEquals(1, results.map { it.first.group }.toSet().size, "all racers reach the same room")
        assertEquals(4, r.room("race-room")!!.pulse().occupants.size)
    }

    // ---- Q3: link distinctness-of-window --------------------------------

    @Test
    fun `Q3 distinct applies after the raw last-50 window - a link can fall off the edge`() {
        // AS-IS anchor: the pulse takes last-50 of the raw links deque, THEN
        // distincts. Raw order here is z×5, x×30, y×25 (60 entries; the deque
        // cap is 500 so nothing was trimmed) — takeLast(50) = entries 11..60
        // = x×25, y×25: z:c's only occurrences scroll out and it vanishes from
        // recentLinks despite having occurred. Window-before-distinct is the
        // observable shape, pinned deterministically.
        val room = ChatRoom("q3", 500)
        room.join("lift", "ses")
        repeat(5) { room.say("lift", "ses", "old [[z:c]] $it") }
        repeat(30) { room.say("lift", "ses", "mid [[x:a]] $it") }
        repeat(25) { room.say("lift", "ses", "new [[y:b]] $it") }
        val links = room.pulse().recentLinks
        assertFalse("z:c" in links, "z:c occurred but sits outside the raw last-50 window")
        assertEquals(listOf("x:a", "y:b"), links, "distinct keeps first-occurrence order of the windowed list")
    }

    @Test
    fun `Q3b distinctness within the window collapses duplicates in order`() {
        val room = ChatRoom("q3b", 500)
        room.join("lift", "ses")
        room.say("lift", "ses", "[[y:b]] then [[x:a]]")
        room.say("lift", "ses", "[[y:b]] again [[x:a]] twice")
        assertEquals(listOf("y:b", "x:a"), room.pulse().recentLinks, "first-occurrence order, duplicates collapsed")
    }

    @Test
    fun `Q3c thoughts never lift links - L14 lift is says-only`() {
        val room = ChatRoom("q3c", 100)
        room.join("t", "ses")
        room.think("t", "ses", "thinking about [[never:lifted]]")
        assertEquals(emptyList(), room.pulse().recentLinks)
    }

    // ---- Q4: replay never rehydrates occupants (L19) ---------------------

    @Test
    fun `Q4 journal replay restores history links head - never occupants or claims`(@TempDir dir: Path) {
        val live = ChatRoom("replay", 50, LedgerJournal.open(dir, "replay"))
        live.join("ked", "ses-ked")
        live.say("ked", "ses-ked", "persisted [[card:00000000-0000-4000-8000-000000000000]]")
        live.release("ses-ked")
        val headBeforeRestart = live.pulse().ledgerHead

        val reborn = ChatRoom("replay", 50, LedgerJournal.open(dir, "replay"))
        val p = reborn.pulse()
        assertTrue(p.recent.isNotEmpty(), "sealed history survives the restart")
        assertTrue(p.recentLinks.isNotEmpty(), "lifted links survive the restart")
        assertEquals(headBeforeRestart, p.ledgerHead, "the chain head survives — and is NOT wiped by the later `= null` (declaration order is load-bearing)")
        assertEquals(0, p.occupants.size, "Q4 (L19): the Joined event IS in replayed history, but occupants are live facts and are never rehydrated")
        assertTrue(p.recent.any { it is ChatEvent.Joined }, "…the Joined event itself is right there in the history the same pulse returned")
    }

    // ---- seat lifecycle, as-is ------------------------------------------

    @Test
    fun `re-claim by the same session is idempotent - reconnects are not double-joins`() {
        val room = ChatRoom("reclaim", 100)
        room.join("vee", "ses-vee")
        room.join("vee", "ses-vee")
        val joins = room.pulse().recent.count { it is ChatEvent.Joined }
        assertEquals(1, joins, "getOrPut: one Joined event per handle, not per join call")
        assertEquals(1, room.pulse().occupants.size)
    }

    @Test
    fun `release by session releases every handle that session held`() {
        val room = ChatRoom("multi", 100)
        room.join("a", "ses-1"); room.join("b", "ses-1"); room.join("c", "ses-2")
        val released = room.release("ses-1")
        assertEquals(setOf("a", "b"), released.toSet())
        assertEquals(listOf("c"), room.pulse().occupants.map { it.handle })
        val lefts = room.pulse().recent.filterIsInstance<ChatEvent.Left>().map { it.handle }
        assertEquals(setOf("a", "b"), lefts.toSet(), "each release is recorded Left (L10 attribution)")
    }

    @Test
    fun `release by handle-session pair is false when the session does not hold it`() {
        val room = ChatRoom("pair", 100)
        room.join("a", "ses-1")
        assertFalse(room.release("a", "ses-other"))
        assertEquals(1, room.pulse().occupants.size, "no release, no Left recorded")
        assertTrue(room.release("a", "ses-1"))
        assertEquals(0, room.pulse().occupants.size)
    }

    @Test
    fun `release of a session that held nothing is empty and idempotent`() {
        val room = ChatRoom("noop", 100)
        assertEquals(emptyList(), room.release("ses-nobody"))
    }

    // ---- pulse windows and chain, as-is ---------------------------------

    @Test
    fun `a fresh room without events has no head and no occupants`() {
        val p = ChatRoom("fresh", 100).pulse()
        assertNull(p.ledgerHead)
        assertTrue(p.occupants.isEmpty())
        assertTrue(p.recent.isEmpty())
    }

    @Test
    fun `thoughts window is 25, says window is 50 - bounded views`() {
        val room = ChatRoom("windows", 500)
        room.join("w", "ses")
        repeat(30) { room.think("w", "ses", "t$it") }
        repeat(60) { room.say("w", "ses", "m$it") }
        val p = room.pulse()
        assertEquals(25, p.recentThoughts.size)
        assertEquals(50, p.recent.size)
    }

    @Test
    fun `say with empty text is carried - the room validates nothing (opacity)`() {
        val room = ChatRoom("opaque", 100)
        room.join("o", "ses")
        val said = room.say("o", "ses", "")
        assertEquals("", said.text)
    }

    @Test
    fun `marker lift is mechanical and distinct - no semantic inference`() {
        val room = ChatRoom("lift", 100)
        room.join("l", "ses")
        room.say("l", "ses", "[[edge:one]] and [[edge:one]] and [not-a-marker] and [[edge:two]]")
        assertEquals(listOf("edge:one", "edge:two"), room.pulse().recentLinks)
    }
}
