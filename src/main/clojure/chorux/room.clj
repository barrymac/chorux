(ns chorux.room
  "Clojure reference implementation of room formation (the adoption law).
  Rooms form reflexively: the first join creates the group — cheap on
  purpose, dissolving the whole admission-control/reaper era. Groups are
  a plain map {group room}. This namespace carries no behavior the spec
  does not state.")

(defn bounded
  "Bounded history: keep the LAST n — trimming is not editing; the chain
  head survives trims (L10)."
  [coll n]
  (take-last n coll))

(defn legal-group?
  "Zero-mapping guard (docs/07): the group name IS the MUC localpart, so
  it must survive the rail's verifier UNCHANGED. Refusal is DATA, never
  an escape and never a fold: {:ok true} or {:ok false :reason ...}.
  Identity stays bytes."
  [group]
  (if (re-find #"[\\/&'\"<>:@\s]" group)
    {:ok false :reason (str "group name '" group "' is not a legal XMPP localpart — "
                            "zero-mapping law (docs/07): group==localpart exactly; "
                            "refused at formation, never escaped")}
    {:ok true}))

(defn form-or-join
  "Form or join reflexively. Returns {:rooms rooms :room room :formed?
  bool}. AS-IS quirk (pinned by the characterization rack): formed? is a
  check-then-act read — concurrent first-joiners may each see formed?=true.
  The invariant that always holds: the returned room is THE room for the
  group in the returned rooms map."
  [rooms group room]
  (let [formed? (not (contains? rooms group))]
    {:rooms (assoc rooms group room)
     :room  (or (get rooms group) room)
     :formed? formed?}))
