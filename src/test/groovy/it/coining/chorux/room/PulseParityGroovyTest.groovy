package it.coining.chorux.room

import clojure.java.api.Clojure
import it.coining.chorux.message.ChatEvent
import org.junit.jupiter.api.Test

/**
 * Parity battery (feathers rung 3): the Clojure reference pulse view
 * (chorux.pulse/view) must window the same realized history as the Kotlin
 * pulse — says 50, thoughts 25, links raw-last-50-then-distinct, head
 * carried through. Raw sequences are reconstructed from realized events
 * in order (with historyLimit above the event count, recent == the whole
 * history, so the reconstruction IS the internal deque contents).
 */
class PulseParityGroovyTest {

    private static Object cljVar(String ns, String name) {
        Clojure.var("clojure.core", "require").invoke(Clojure.read(ns))
        return Clojure.var(ns, name)
    }

    private static Map viewInput(List rawThoughts, List rawLinks, int historySize, String head) {
        // RAW sequences the test itself constructed (the Kotlin deques' exact
        // contents in order); history is sized to the realized event count so
        // the says-window parity is meaningful
        def kw = { String s -> clojure.lang.Keyword.intern(s) }
        def m = new LinkedHashMap()
        m.put(kw("history"), (1..historySize).toList())
        m.put(kw("thoughts"), rawThoughts)
        m.put(kw("links"), rawLinks)
        m.put(kw("head"), head)
        return clojure.lang.PersistentArrayMap.create(m)
    }

    @Test
    void "windows agree - says 50, thoughts 25, links window-then-distinct, head rides"() {
        def room = new ChatRoom("pulse-parity", 500)
        room.join("w", "ses-w")
        repeat(5) { room.say("w", "ses-w", "old [[z:c]] $it") }
        repeat(30) { room.say("w", "ses-w", "mid [[x:a]] $it") }
        repeat(25) { room.say("w", "ses-w", "new [[y:b]] $it") }
        repeat(30) { room.think("w", "ses-w", "t$it") }
        def p = room.pulse()

        // the RAW inputs: the exact say/think plan above, in order
        def rawLinks = (1..5).collect { "z:c" } + (1..30).collect { "x:a" } + (1..25).collect { "y:b" }
        def rawThoughts = (1..30).collect { "t${it - 1}" }
        def historySize = 1 + 60 + 30 // join + says + thinks, all realized

        def clj = cljVar("chorux.pulse", "view").invoke(viewInput(rawThoughts, rawLinks, historySize, p.ledgerHead))
        def kw = { String s -> clojure.lang.Keyword.intern(s) }
        assert ((List) cljVal(clj, "recent")).size() == p.recent.size()
        assert ((List) cljVal(clj, "recent-thoughts")).size() == p.recentThoughts.size()
        assert cljLinks(cljVal(clj, "recent-links")) == p.recentLinks
        assert cljVal(clj, "ledger-head") == p.ledgerHead

        // the window edge both sides must show: z:c occurred but fell off the raw last-50
        assert !p.recentLinks.contains("z:c")
        assert !cljLinks(cljVal(clj, "recent-links")).contains("z:c")
        assert cljLinks(cljVal(clj, "recent-links")) == ["x:a", "y:b"]
    }

    private static Object cljVal(Object m, String k) {
        return ((Map) m).get(clojure.lang.Keyword.intern(k))
    }

    private static List<String> cljLinks(Object v) {
        return ((List) v).collect { it.toString() }
    }

    private static void repeat(int n, Closure c) { (0..<n).each(c) }
}
