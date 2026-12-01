(ns chorux.pulse
  "Clojure reference implementation of the pulse view — the whole answer
  to 'where is everyone at' (L5). Pure function over plain data; the room
  shows, nobody asks anybody anything.

  Window shape is the spec: says 50, thoughts 25, links last-50-raw THEN
  distinct — DISTINCTNESS OF WINDOW: distinct applies AFTER the raw
  last-50 take, so a link whose only occurrences scroll out of the raw
  window vanishes even though it occurred. This namespace carries no
  behavior the spec does not state.")

(defn view
  "view({:history [...] :thoughts [...] :links [...] :head h}) ->
  {:recent (take-last 50 history)
   :recent-thoughts (take-last 25 thoughts)
   :recent-links (distinct (take-last 50 links)) ; window-then-distinct
   :ledger-head h}
  Head rides through untouched (L10: tamper-evident, censorship-resistant)."
  [{:keys [history thoughts links head]}]
  {:recent        (take-last 50 history)
   :recent-thoughts (take-last 25 thoughts)
   :recent-links  (distinct (take-last 50 links))
   :ledger-head   head})
