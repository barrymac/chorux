package it.coining.chorux.room

import clojure.java.api.Clojure
import org.junit.jupiter.api.Assertions
import org.junit.jupiter.api.Test

/**
 * Parity battery (feathers rung 3): the Clojure reference room
 * (chorux.room) beside the Kotlin RoomRegistry — reflexive formation,
 * bounded trims, and the zero-mapping refusals.
 *
 * FINDING (recorded, not silently fixed): the Kotlin guard defers to the
 * rail library (JidCreate) as sole authority; the reference uses a
 * charset approximation. Parity is asserted on the SHARED refusal classes
 * (slash, whitespace, '@'); rail-specific classes (fold-folding
 * 'Genesis'->'genesis', Unicode localpart rules) are Kotlin-only by
 * design — the divergence is named here for the operator.
 */
class RoomParityGroovyTest {

    private static Object cljVar(String ns, String name) {
        Clojure.var("clojure.core", "require").invoke(Clojure.read(ns))
        return Clojure.var(ns, name)
    }

    @Test
    void "shared zero-mapping refusals agree - slash, space, at-sign refused on both sides"() {
        def r = new RoomRegistry(500, "", null)
        def legal = cljVar("chorux.room", "legal-group?")
        def kw = { String s -> clojure.lang.Keyword.intern(s) }
        ["", "chorux/ops", "dog house", "x@muc"].each { bad ->
            Assertions.assertThrows(IllegalArgumentException) { r.formOrJoin(bad, "omo", "ses", []) }
            def verdict = legal.invoke(bad)
            assert verdict.get(kw("ok")) == Boolean.FALSE
            assert verdict.get(kw("reason")).toString().contains("zero-mapping")
        }
        // legal names form reflexively on both sides
        assert r.formOrJoin("ops", "omo", "ses", []).second
        assert legal.invoke("ops").get(kw("ok")) == Boolean.TRUE
    }

    @Test
    void "fold-folding is Kotlin-only - the reference charset cannot see it (named divergence)"() {
        def r = new RoomRegistry(500, "", null)
        Assertions.assertThrows(IllegalArgumentException) { r.formOrJoin("Genesis", "omo", "ses", []) }
        // the charset approximation passes 'Genesis' — this IS the divergence,
        // pinned as a finding, never patched to match the rail silently
        def verdict = cljVar("chorux.room", "legal-group?").invoke("Genesis")
        assert verdict.get(clojure.lang.Keyword.intern("ok")) == Boolean.TRUE
    }

    @Test
    void "bounded keeps the LAST n on both sides - trims are not edits"() {
        def bounded = cljVar("chorux.room", "bounded")
        assert ((List) bounded.invoke((1..8).toList(), 5)) == [4, 5, 6, 7, 8]
        def room = new ChatRoom("bounded-parity", 5)
        room.join("b", "ses-b")
        repeat(10) { room.say("b", "ses-b", "m$it") }
        assert room.pulse().recent*.text == ["m5", "m6", "m7", "m8", "m9"]
    }

    @Test
    void "sequential formation reports exactly one formed - the check-then-act race is concurrency-only"() {
        def r = new RoomRegistry(500, "", null)
        def formOrJoin = cljVar("chorux.room", "form-or-join")
        def kw = { String s -> clojure.lang.Keyword.intern(s) }
        assert r.formOrJoin("once", "a", "s1", []).second
        assert !r.formOrJoin("once", "b", "s2", []).second
        def rooms = clojure.lang.PersistentArrayMap.create([:])
        def first = formOrJoin.invoke(rooms, "once", "room-val")
        def second = formOrJoin.invoke(first.get(kw("rooms")), "once", "other-val")
        assert first.get(kw("formed?")) == Boolean.TRUE
        assert second.get(kw("formed?")) == Boolean.FALSE
        assert second.get(kw("room")) == "room-val"
        assert ((Map) second.get(kw("rooms"))).get("once") == "room-val"
    }

    private static void repeat(int n, Closure c) { (0..<n).each(c) }
}
