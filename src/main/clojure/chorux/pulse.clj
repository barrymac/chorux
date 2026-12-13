(ns chorux.pulse
  "Clojure reference implementation of the pulse view — the whole answer
  to 'where is everyone at' (L5). Pure function over plain data; the room
  shows, nobody asks anybody anything.

  Window shape is the spec (docs/02): says 50 (presence-churn protected:
  content acts take priority up to 50, remaining slots filled by newest
  Joined/Left, merged in chronological order), thoughts 25, links
  last-50-raw THEN distinct — DISTINCTNESS OF WINDOW: distinct applies
  AFTER the raw last-50 take, so a link whose only occurrences scroll
  out of the raw window vanishes even though it occurred. This namespace
  carries no behavior the spec does not state.")

(defn- presence-churn? [ev]
  (and (map? ev)
       (contains? #{:joined :left "Joined" "Left"} (:event ev))))

(defn- priority-recent [history cap]
  (let [indexed (map-indexed (fn [i e] [i e]) history)
        content (filter (fn [[_ e]] (not (presence-churn? e))) indexed)
        presence (filter (fn [[_ e]] (presence-churn? e)) indexed)
        content-slice (take-last cap content)
        rem-cap (max 0 (- cap (count content-slice)))
        presence-slice (if (pos? rem-cap) (take-last rem-cap presence) [])]
    (->> (concat content-slice presence-slice)
         (sort-by first)
         (map second))))

(defn view
  "view({:history [...] :thoughts [...] :links [...] :head h}) ->
  {:recent (priority-recent history 50)
   :recent-thoughts (take-last 25 thoughts)
   :recent-links (distinct (take-last 50 links)) ; window-then-distinct
   :ledger-head h}
  Head rides through untouched (L10: tamper-evident, censorship-resistant)."
  [{:keys [history thoughts links head]}]
  {:recent          (priority-recent history 50)
   :recent-thoughts (take-last 25 thoughts)
   :recent-links    (distinct (take-last 50 links))
   :ledger-head     head})
