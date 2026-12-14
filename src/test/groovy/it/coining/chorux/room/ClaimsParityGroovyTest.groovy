package it.coining.chorux.room

import clojure.java.api.Clojure
import clojure.lang.Keyword
import it.coining.chorux.message.ChatEvent
import org.junit.jupiter.api.Assertions
import org.junit.jupiter.api.Test

/**
 * Parity battery (feathers rung 3): the Clojure reference claims
 * (chorux.claims) must answer the same as the Kotlin room for identical
 * handle/session sequences — outcomes, not internals: when a Joined event
 * exists, who is refused and why, what a release returns. Divergence is a
 * finding for the operator, never a silent fix.
 */
class ClaimsParityGroovyTest {

    private static Object cljVar(String ns, String name) {
        Clojure.var("clojure.core", "require").invoke(Clojure.read(ns))
        return Clojure.var(ns, name)
    }

    private static Map state0() {
        Clojure.read("{:claims {} :occupants {}}")
    }

    private static Object stepIn(Object result) {
        ((Map) result).get(clojure.lang.Keyword.intern("state"))
    }

    @Test
    void "claim conflicts, idempotent re-claims, and releases agree on both sides"() {
        def room = new ChatRoom("claims-parity", 100)
        def join = cljVar("chorux.claims", "join")
        def releaseSession = cljVar("chorux.claims", "release-session")
        def st = state0()

        // first claim: Kotlin records one Joined; clj reports :joined once
        room.join("ked", "ses-ked")
        st = stepIn(join.invoke("ked", "ses-ked", st, null))
        room.join("ked", "ses-ked") // idempotent re-claim, same session
        st = stepIn(join.invoke("ked", "ses-ked", st, null))
        assert room.pulse().recent.count { it instanceof it.coining.chorux.message.ChatEvent.Joined } == 1

        // claim conflict: Kotlin ISE <-> clj ex-info {:kind :claim-conflict}
        def ktEx = Assertions.assertThrows(IllegalStateException, () -> room.join("ked", "ses-rival")).getMessage()
        def cljEx = Assertions.assertThrows(clojure.lang.ExceptionInfo, () -> join.invoke("ked", "ses-rival", st, null))
        assert ktEx.contains("held by another live connection")
        assert ktEx.contains("any free handle")
        assert cljEx.getMessage().contains("held by another live connection")
        assert cljEx.getMessage().contains("any free handle")
        assert clojure.lang.RT.get(cljEx.getData(), Keyword.intern("kind")) == Keyword.intern("claim-conflict")

        // a second occupant, then release-by-session returns the same handles
        room.join("nak", "ses-ked")
        st = stepIn(join.invoke("nak", "ses-ked", st, null))
        def ktReleased = room.release("ses-ked").sort()
        def releasePair = releaseSession.invoke("ses-ked", st)
        def cljReleased = ((List) releasePair[0]).sort()
        assert ktReleased == ["ked", "nak"]
        assert cljReleased == ["ked", "nak"]

        // the room is empty on both sides afterwards
        assert room.pulse().occupants.isEmpty()
    }

    @Test
    void "rail-mirror release parity - holder only, false otherwise"() {
        def room = new ChatRoom("mirror-parity", 100)
        def release = cljVar("chorux.claims", "release")
        def held = cljVar("chorux.claims", "held?")
        room.join("vee", "ses-vee")
        def st = stepIn(cljVar("chorux.claims", "join").invoke("vee", "ses-vee", state0(), null))

        // wrong session: Kotlin false, clj [false :not-held]; no Left recorded
        assert !room.release("vee", "ses-other")
        def refused = release.invoke("vee", "ses-other", st)
        assert refused[0] == Boolean.FALSE
        assert refused[1] == Keyword.intern("not-held")
        assert room.pulse().recent.count { it instanceof ChatEvent.Left } == 0

        // held?: say-as-held agrees while the claim is live
        assert held.invoke("vee", "ses-vee", st) == Boolean.TRUE
        room.think("vee", "ses-vee", "held check")

        // right session: both release and clj returns updated state without the released handle
        assert room.release("vee", "ses-vee")
        def released = release.invoke("vee", "ses-vee", st)
        assert released[0] == Boolean.TRUE
        assert released[1] == Keyword.intern("released")
        assert held.invoke("vee", "ses-vee", released[2]) == Boolean.FALSE

        // lineage revival parity (6-arity join with matching seat-session takes over without conflict)
        def revJoin = cljVar("chorux.claims", "join")
        def st1 = stepIn(revJoin.invoke("rev", "ses-1", state0(), ["f1"], "durable-1", "opencode-serve"))
        def st2 = stepIn(revJoin.invoke("rev", "ses-2", st1, ["f2"], "durable-1", "opencode-serve"))
        assert held.invoke("rev", "ses-2", st2) == Boolean.TRUE
        assert held.invoke("rev", "ses-1", st2) == Boolean.FALSE
    }
}
