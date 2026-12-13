(ns chorux.claims
  "Clojure reference implementation of seat claims and lifecycle (card
  L1/L19). The claim table is a VALUE: pure functions over persistent
  maps, nothing mutable, nothing ambient. State is plain data:

    {:claims {handle session} :occupants {handle {:joined-at ... :formats [...]}}}

  L1: ONE live claim per handle — ordinary MUC nick exclusivity; a second
  claim while the first is live is refused loud. L19: the session IS agent
  identity — claims are connection-scoped, never per-host. The holder's
  connection end releases it; no tokens, no admission ceremony. This
  namespace carries no behavior the spec does not state.")

(defn derive-agent-kind
  "Derive agent_kind discriminant from harness kind (session-agent vs service-agent)."
  [harness-kind]
  (when (some? harness-kind)
    (if (some #(.startsWith ^String harness-kind ^String %)
              ["opencode-serve" "pi-engine" "omo-rpc"])
      "session-agent"
      "service-agent")))

(defn join
  "Claim a seat. Idempotent re-claim by the same session (reconnects are
  not double-joins); a different session while live is a claim conflict —
  unless seat-session matches the occupant's declared lineage (revival).
  Refused as ex-info {:kind :claim-conflict} mirroring the Kotlin ISE.
  Returns {:state s :event :joined|nil :handle h} — the Joined event
  exists only on FIRST occupancy, never on re-claim."
  ([handle session state formats]
   (join handle session state formats nil nil))
  ([handle session {:keys [claims occupants] :as state} formats seat-session harness-kind]
   (let [holder (get claims handle)
         existing (get occupants handle)
         derived-kind (derive-agent-kind harness-kind)
         own-lineage? (and (some? seat-session)
                           (not (empty? seat-session))
                           (= (:seat-session existing) seat-session))]
     (if (and holder (not= holder session) (not own-lineage?))
       (throw (ex-info (str "handle '" handle "' is held by another live connection — "
                            "one live claim per handle (L1, MUC nick exclusivity); "
                            "the holder's disconnect releases it, and a holder silent for a full "
                            "claim window is reaped when you join — so retrying reclaims a dead "
                            "holder's seat; meanwhile "
                            "join with any free handle and say your new @handle so the other "
                            "gates follow you")
                       {:kind :claim-conflict :handle handle :holder holder}))
       (let [first? (not (contains? occupants handle))
             occ (if first?
                   (cond-> {:joined-at :joined-now
                            :formats (or formats [])}
                     seat-session (assoc :seat-session seat-session)
                     derived-kind (assoc :agent-kind derived-kind))
                   (cond-> existing
                     (and (nil? (:seat-session existing)) seat-session)
                     (assoc :seat-session seat-session)
                     (and own-lineage? (seq formats))
                     (assoc :formats formats)
                     (and (or own-lineage? (nil? (:agent-kind existing))) derived-kind)
                     (assoc :agent-kind derived-kind)))]
         {:state (-> state
                     (assoc-in [:claims handle] session)
                     (assoc-in [:occupants handle] occ))
          :event (when first? :joined)
          :handle handle})))))

(defn release-session
  "Connection end (docs/02: Left is seat release): every handle this
  session held, in every room it held one. Idempotent — a session that
  held nothing releases nothing."
  [session {:keys [claims] :as state}]
  (let [held (filter #(= (val %) session) claims)
        handles (map key held)]
    [handles (reduce #(update %1 :claims dissoc %2)
                     (update state :occupants #(apply dissoc % handles))
                     handles)]))

(defn release
  "One seat's presence end (the rail mirror): releases only when THIS
  session holds the handle — returns [true :released updated-state] or
  [false :not-held state]."
  [handle session {:keys [claims] :as state}]
  (if (= (get claims handle) session)
    [true :released (-> state
                        (update :claims dissoc handle)
                        (update :occupants dissoc handle))]
    [false :not-held state]))

(defn held?
  "Say-as-held (L19): a connection may speak only as a handle its
  connection holds — occupant AND live claim, both."
  [handle session {:keys [claims occupants]}]
  (and (contains? occupants handle) (= (get claims handle) session)))
