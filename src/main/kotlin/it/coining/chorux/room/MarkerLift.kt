package it.coining.chorux.room

/**
 * C5 — Marker lift (L14): the ONLY text inspection the room ever does.
 * Mechanical regex-on-syntax, never semantics: `[[whatever:something]]`
 * shapes lift verbatim, distinct, in order of first occurrence. Thoughts
 * never lift — lift is a Says-only surface.
 *
 * The namespace is required, not decorative. A bare `[[word]]` or a
 * punctuation-shaped `[[...]]` is prose, and lifting it put the room's
 * own error reports into the link index: every lane that described the
 * defect minted another carrier of it. The contract stated above has
 * always said `namespace:name`; this makes the regex say it too.
 *
 * Namespaces are lowercase. That is pinned rather than accidental: every
 * capitalised-namespace string observed in the room came from a lane
 * DESCRIBING this pattern — a bug report, a demonstration, or a hypothetical
 * counterexample — and none was a marker anyone meant. Widening the pattern
 * to accept `[[Card:x]]` re-mints those descriptions as links. The cost is
 * that a marker typed in capitals is dropped; that drop is documented here
 * and asserted by test, which is what the original silence lacked.
 */
internal object MarkerLift {
    private val WIKI_LINK = Regex("""\[\[([a-z][a-z0-9-]*:[^\[\]]+?)\]\]""")

    fun markupsOf(text: String): List<String> =
        WIKI_LINK.findAll(text).map { it.groupValues[1] }.distinct().toList()
}
