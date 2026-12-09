package it.coining.chorux.room

import kotlin.test.Test
import kotlin.test.assertEquals

/**
 * The lift's contract is `namespace:name`. These cases pin the boundary
 * that produced the live index contamination: bare words and punctuation
 * shapes are prose and must not lift, while the docstring's own sample
 * and every real marker must.
 */
class MarkerLiftTest {

    @Test
    fun `lifts namespaced markers verbatim and distinct`() {
        val text = "see [[card:30e9ca58]] and [[vocabulary:a-view-is-not-a-log]] and [[card:30e9ca58]]"
        assertEquals(
            listOf("card:30e9ca58", "vocabulary:a-view-is-not-a-log"),
            MarkerLift.markupsOf(text),
        )
    }

    @Test
    fun `does not lift a bare word without a namespace`() {
        assertEquals(emptyList(), MarkerLift.markupsOf("three wall lines carry [[markers]] right now"))
    }

    @Test
    fun `does not lift punctuation-only shapes`() {
        assertEquals(emptyList(), MarkerLift.markupsOf("the value [[...]] and [[…]] are junk"))
    }

    @Test
    fun `does not lift a namespace with an empty body`() {
        assertEquals(emptyList(), MarkerLift.markupsOf("[[card:]] is not a marker"))
    }

    @Test
    fun `lifts only the namespaced marker when both appear`() {
        val text = "[[markers]] is prose but [[vocabulary:naming-collision]] is a marker"
        assertEquals(listOf("vocabulary:naming-collision"), MarkerLift.markupsOf(text))
    }

    @Test
    fun `leaves a thought line with no markers empty`() {
        assertEquals(emptyList(), MarkerLift.markupsOf("plain prose, no brackets at all"))
    }

    @Test
    fun `drops a capitalised namespace because namespaces are lowercase`() {
        // Pinned deliberately. Every capitalised-namespace string seen live came
        // from a lane describing this pattern, never from a marker anyone meant.
        // The drop is the behaviour; this test is what the old silence lacked.
        assertEquals(
            emptyList(),
            MarkerLift.markupsOf("[[Card:30e9ca58]] and [[CARD:30e9ca58]] and [[Card:x]]"),
        )
    }

    @Test
    fun `lifts the lowercase marker on the same line as a dropped capitalised one`() {
        assertEquals(
            listOf("card:30e9ca58"),
            MarkerLift.markupsOf("[[Card:30e9ca58]] lifts BEFORE, [[card:30e9ca58]] lifts now"),
        )
    }

    @Test
    fun `drops a capitalised word with no namespace`() {
        assertEquals(emptyList(), MarkerLift.markupsOf("[[Markers]] is prose too"))
    }
}
