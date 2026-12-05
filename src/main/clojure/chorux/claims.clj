(ns chorux.claims
  "Clojure reference implementation of seat claims and lifecycle (card
  L1/L19). The claim table is a VALUE: pure functions over persistent
  maps, nothing mutable, nothing ambient. State is plain data:

    {:claims {handle session} :occupants {handle joined-at}}

  L1: ONE live claim per handle — ordinary MUC nick exclusivity; a second
  claim while the first is live is refused loud. L19: the session IS agent
  identity — claims are connection-scoped, never per-host. The holder's
  connection end releases it; no tokens, no admission ceremony. This
  namespace carries no behavior the spec does not state."
  (:require [clojure.string :as str]))

(defn join
  "Claim a seat. Idempotent re-claim by the same session (reconnects are
  not double-joins); a different session while live is a claim conflict —
  refused as ex-info {:kind :claim-conflict} mirroring the Kotlin ISE.
  Returns {:state s :event :joined|nil :handle h} — the Joined event
  exists only on FIRST occupancy (getOrPut), never on re-claim."
  [handle session {:keys [claims occupants] :as state} formats]
  (let [holder (get claims handle)]
    (if (and holder (not= holder session))
      (throw (ex-info (str "handle '" handle "' is held by another live connection — "
                           "one live claim per handle (L1, MUC nick exclusivity); "
                           "the holder's disconnect releases it, and a holder silent for a full "
                           "claim window is reaped when you join — so retrying reclaims a dead "
                           "holder's seat; meanwhile "
                           "join with any free handle and say your new @handle so the other "
                           "gates follow you")
                      {:kind :claim-conflict :handle handle :holder holder}))
      {:state (-> state
                  (assoc-in [:claims handle] session)
                  (update :occupants (fn [occ] (if (contains? occ handle)
                                                 occ
                                                 (assoc occ handle {:joined-at :joined-now
                                                                    :formats (or formats [])})))))
       :event (when-not (contains? occupants handle) :joined)
       :handle handle})))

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
  session holds the handle — false otherwise, no Left, no state change."
  [handle session {:keys [claims]}]
  (if (= (get claims handle) session)
    [true :released]
    [false :not-held]))

(defn held?
  "Say-as-held (L19): a connection may speak only as a handle its
  connection holds — occupant AND live claim, both."
  [handle session {:keys [claims occupants]}]
  (and (contains? occupants handle) (= (get claims handle) session)))
