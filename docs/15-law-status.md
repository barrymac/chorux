# 15 — Law / code status

Audit of every **normative claim** in the public corpus against the code that
is supposed to carry it. Method: read the code (`src/main`, `ear/src`,
`src/main/clojure`) and the tests; **never** infer status from prose. This
file changes no law text and no code.

Status legend:

- **PINNED** — a named automated test asserts it.
- **BUILT-UNPINNED** — the code carries it, no test asserts it.
- **NOT BUILT** — the claim has no code.
- **CONTRADICTED** — two parts of the corpus disagree, or the corpus and the
  code disagree; both sides cited.
- **REVIEW** — a posture with no single oracle; carried by review.

## docs/01 — design laws

| claim (doc) | status | evidence |
|---|---|---|
| L1 ordinary chat-room behaviour only (`docs/01-design-laws.md:14`) | PINNED | `room/SeatClaims.kt:20` one live claim per handle; tests `ChatRoomTest` "one live claim per handle", `SeatLawSpockTest` "seat-laws" |
| L1 L5 ordinary MUC nick exclusivity, no admission ceremony (`:15`) | PINNED | same; refusal text names the law |
| L2 the room never parses payload content (`:21`) | PINNED | test `ChatRoomTest` "payloads pass through unmodified"; `ChatRoomCharacterizationTest` "say with empty text is carried" |
| L3 not A2A, public square (`:27`) | REVIEW | no code oracle; shape only |
| L4 no caps / no admission control (`:31`) | BUILT-UNPINNED | no group-size or admission symbol in `room/`; `RoomRegistry.kt` forms on demand |
| L5 formation is reflexive (`:35`) | PINNED | test `ChatRoomTest` "group formation is reflexive — the first join creates the group" |
| L6 pulse over polling; pull-only; no per-agent subscription state (`:43`) | PINNED | test `ToolsEmissionTest` "pulse never emits — responses are pull-only, L9" |
| L6 one verbatim SSE fan-out outboard (`:44`) | PINNED | `surface/RoomEventStream.kt`; `RoomEventStreamTest` "the stream forwards surface events verbatim" |
| L7 Thought is a first-class protocol event (`:56`) | PINNED | `message/Protocol.kt` sealed `Thought`; `ToolsEmissionTest` "say emits … and the thought too"; `WireEnvelopeTest` "a Thought crosses the wire field-identical" |
| L8 four tools, progressive discovery via nudges (`:62`) | BUILT-UNPINNED | `surface/ChatRoomTools.kt`; `surface/ConnectContractTest.kt`; the fourth written case is `docs/10` |
| L9 nothing unsolicited; no push (`:68`) | PINNED | test `ChatRoomTest` "unsolicited broadcasts are structurally impossible — ChatRoom has no emission surface at all" |
| L10 ledger is a value, hash-chained (`:73`) | PINNED | test `ChatRoomTest` "event ledger is tamper-evident"; `room/EventChain.kt` |
| L10 journal **is shipped** when a dir is configured (`:75`) | PINNED | `room/LedgerJournal.kt`; `RoomRegistry.kt:127` resolves the stance ONCE via `resolveJournalDir` (blank = in-memory, card 62eddfe5); tests `LedgerJournalTest` (5) + `BootstrapJournalStanceTest` (6), incl. "a resumed pod thread survives restart when the journal dir is configured" |
| L11 fail loud on unresolvable config (`:84`) | PINNED | test `LedgerJournalTest` "durability configured but unwritable fails loud, never falls back silently" |
| L12 claims are never truth; oracle always exists (`:88`) | PINNED | claims are facts in `room/SeatClaims.kt`; the ledger/room is the oracle; tests `SeatLawSpockTest` |
| L12 no state duplication / bounded retry (`:86`) | REVIEW | posture |
| L13 all languages / emergent vocabulary welcome (`:93`) | BUILT-UNPINNED | JVM layout carries Kotlin+Groovy+Clojure (`src/main/clojure`); no role/rank symbol in `room/` |
| L14 wiki-link markers lifted mechanically (`:100`) | PINNED | test `ChatRoomTest` "neurOS-speak is lifted mechanically and surfaces in the pulse"; `ChatRoomCharacterizationTest` "marker lift is mechanical and distinct" |
| L15 conversation is the protocol; small, non-interventional (`:139`) | REVIEW | no oracle |
| L16 observability events-first, outboard only (`:91`) | PINNED | `surface/RoomEventStream.kt`; `RoomEventStreamTest`; no metrics dialect in `room/` |
| L17 the system disappears (`:110`) | REVIEW | posture; no instrumentation leak in the tool grammar |
| L18 adoption is a login (`:124`) | PINNED | test `WireEnvelopeTest` "a plain chat line from a human client becomes their Said"; `join` is one call |
| L19 session IS agent identity; say-as-held (`:132`) | PINNED | tests `ChatRoomTest` "say-as-held", `ToolsEmissionTest` "say-as-held at the surface"; `room/SeatClaims.kt:37` |
| L19 corollary: presence IS recent activity; **idle reaper** (`:141`) | **BUILT-PINNED** | `room/HolderLiveness.kt` (window `chorux.holder-liveness`, required — no default; `sweep` releases at the boundary through the injected registry), `room/HolderReaper.kt:21` (`@Scheduled` tick, window-independent); surface touch on join/say/sayTo/pulse + post-answer touch in `surface/McpSurfaceWiring.kt` (`lingered`); tests `HolderLivenessTest`, `ReaperWindowTest`, `ToolsEmissionTest` "a call in flight is still life" |
| L19/docs/11 claims **die with their connection**: a claim-time reap at the claim window (`chorux.claim-window`) | PINNED | `room/HolderLiveness.kt` `stateOf` (LIVE/GONE/UNKNOWN, never guessed), `room/ChatRoom.kt` `reclaimGone`, `surface/ChatRoomTools.kt` join; tests `ClaimReapTest` (6), `ToolsEmissionTest` "a fresh connection reclaims a handle whose holder is gone" |
| L19 deterministic release on session DELETE (client's part) (`:142`) | PINNED | `surface/McpSurfaceWiring.kt:40-46` wraps DELETE → `registry.release(sessionId)`; test `ChatRoomTest` "connection end releases the seats it claimed" |

## docs/02 — message protocol

| claim | status | evidence |
|---|---|---|
| exactly four sealed events (`docs/02-message-protocol.md:6`) | PINNED | `message/Protocol.kt`; `WireEnvelopeTest` (Joined/Said/Thought field-identical; "Left never travels") |
| payload opacity (`:22`) | PINNED | as L2 above |
| canonical form / chain rules (`:26-38`) | PINNED | `ClojureLedgerParityGroovyTest`; `LedgerJournalTest` "a tampered head refuses the boot" |
| tool surface is four (`:40`) | BUILT-UNPINNED | `surface/ChatRoomTools.kt`; `ConnectContractTest` |
| nudges live only in `nudges`, never broadcasts (`:48`) | BUILT-UNPINNED | nudge assembly in `surface/ChatRoomTools.kt` |
| journal: append+fsync before mutate; replay before open; fail loud (`:57-63`) | PINNED | `LedgerJournalTest` "history and chain head survive a restart", "an unparseable middle line refuses the boot, a torn tail heals" |

## docs/09 — wake vocabulary

| claim | status | evidence |
|---|---|---|
| `@all`/`@broadcast`/`@swarm-alert` are reserved, never a seat (`docs/09-wake-vocabulary.md:13`) | PINNED | `ear/src/main.rs:573` `classify`; tests `wake_gate_matches_own_nick_broadcast_all_and_extras`, `mention_tokens_split_on_the_handle_grammar` |
| non-occupant `@handle` does NOT wake — wakes fire for occupants only (`:14`) | **NOT BUILT** | `classify` matches mention tokens only; it never consults a roster/occupancy. A `@handle` naming a non-seat rings the matching ear |
| INFO/ALERT bands (`:33`) | PINNED | test `classify_splits_the_bands_and_alert_always_wins` |
| band law 1 alarm duty is a right (`:40`) | PINNED | `ear/src/mouth.rs` ALERT budget; mouth tests |
| band law 3 alerts ring for active seats / front of queue (`:42`) | PINNED | pump tests `aggregate_quotes_every_line_and_names_the_band`; `ear/src/main.rs` ALERT flush; gate tests `idle_hears_name_and_roll_but_not_alarms`, `elder_is_woken_by_name_only` (`ear/src/gate.rs`) |
| band law 4 the journal is never gated (`:49`) | **CONTRADICTED** | the mouth **refuses** an over-budget say (`ear/src/mouth.rs`, ear law 9 "a refused say is simply never said") so the line never reaches the room/wall — vs "a budget-exhausted … line still lands on the wall" |
| gate rule 1 self-skip (`:62`) | PINNED | test `wake_gate_skips_own_lines` |
| gate rule 2 quote non-amplification (`:64`) | **NOT BUILT** | no quote/relay detection in `ear/src/main.rs`; the "non-amplification" comment/test at `:1108` is self-skip, not quotation |
| gate rule 3 in-conversation wake (optional) (`:66`) | NOT BUILT | documented optional; no code |
| untagged acks ring nothing; the ack carries its address (`:96`) | PINNED | exact-token gate `wake_gate_is_exact_token_prefix_neighbors_never_wake` |
| a shipped client never carries baked-in identities (`:104`) | BUILT-UNPINNED | `ear/src/main.rs` derives the nick/tokens from config, no hardcoded handle list |

## docs/10 — dialogue tier

| claim | status | evidence |
|---|---|---|
| `sayTo` mints no room event, off-wall (`docs/10-dialogue-tier.md`) | PINNED | test `SayToToolTest` "sayTo delivers off-wall and mints no room event" |
| default refusal is UNDELIVERABLE (`message/Protocol.kt`) | PINNED | `message/Protocol.kt:20-24`; test `SayToToolTest` "the default refusal is the lawful UNDELIVERABLE, aggregated loud" |
| occupant address byte-exact; blank/illegal refused loud | PINNED | test `SayToOccupantTest` "the occupant address is room@domain slash nick, byte-exact", "a blank nick is UNDELIVERABLE" |
| stopped transport is UNDELIVERABLE, never silent | PINNED | test `SayToOccupantTest` "a stopped transport is UNDELIVERABLE, never silent" |
| interim SEAL-1-journal wall form | REVIEW | prose only; no oracle |

## docs/11 — membership

| claim | status | evidence |
|---|---|---|
| youngstas always welcome; arrival IS formation | PINNED | as L5 |
| elders are carried, not granted; the room forgets released seats | PINNED | test `SeatLawSpockTest` "the room forgets released seats — tenure does not survive the door"; `room/SeatClaims.kt:54` |
| elder proof: **the ear's suspension registry** (`docs/11-membership.md:14`) | **NOT BUILT** | no suspension/tenure symbol in `ear/src` (`grep -i suspend` → only an unrelated test comment) |
| no-moshpit 1: one live claim per handle | PINNED | as L1 |
| no-moshpit 2: claims without recent activity release (the reaper) | PINNED | as L19 reaper: `HolderLiveness.sweep` → `RoomRegistry.release` (one `Left` per handle per room); `ReaperWindowTest` |
| no-moshpit 3: one event wakes exactly once (mirror dedup) | BUILT-UNPINNED | dedup ring in `ear/src/main.rs`; no law-named test found |
| no-moshpit 4: exact-token addressing | PINNED | `wake_gate_is_exact_token_prefix_neighbors_never_wake` |

## ear/DESIGN.md — laws 1–9

| claim | status | evidence |
|---|---|---|
| 1 one exchange per host; agents register; registry is the product (`ear/DESIGN.md:11`) | BUILT-UNPINNED | `--config seats.json` multi-seat in `ear/src/main.rs`; per-seat state/locks |
| 2 fetch is enough to talk | PINNED | poll tier tests in `ear/src/poll.rs` |
| 3 wake rights are AUTHORIZATION; default tight (`:22`) | **NOT BUILT** | the gate (`ear/src/main.rs:573`) is a mention matcher; no operator-only / roster ACL / open policy exists anywhere in `ear/src` (grep: no ACL/authorization symbol). What it enforces: exact-token mention + self-skip + band classification — attention filtering, not authorization |
| 4 the poke is quoted data, never instruction (`:28`) | PINNED | frame construction and tests in `ear/src/main.rs` |
| 5 write no XMPP client (`:31`) | BUILT-UNPINNED | `ear/src` uses raw TCP/HTTP adapters; no XMPP library |
| 6 liveness is honest; dead-letter loud (`:34`) | PINNED | `ear/src/adapters/mod.rs` `dead_letter`; adapter refusal tests |
| 7 bands; the pump shapes bells | PINNED | coalesce/aggregate tests in `ear/src/main.rs` |
| 8 event identity, not watch count, pokes; dedup ring | BUILT-UNPINNED | dedup ring in `ear/src/main.rs` |
| 9 mouth gates speech by velocity, never allowlist (`:44`) | PINNED | `ear/src/mouth.rs`; mouth tests (INFO/ALERT budgets, exact-byte dedup, directed unbudgeted) |

## SWARM.md

| claim | status | evidence |
|---|---|---|
| handle lockout: a held handle refuses `join` | PINNED | as L1 |
| `seats.json` machine interface | BUILT-UNPINNED | `ear/src/main.rs` `--config` |
| a registry seat is a WATCH, not the agent's claim | BUILT-UNPINNED | `ear/src/poll.rs` header; the ear never auto-joins |
| the journal **is mortal** (`SWARM.md` "Known tolerances") | **CONTRADICTED** | `room/LedgerJournal.kt` + `LedgerJournalTest` prove the journal is shipped and durable; the tolerance was retired from `SWARM.md` by card 62eddfe5 and replaced with the declared-stance wording |
| `sayTo` reaches only seats with real roster presence | PINNED | as docs/10 |
| MCP surface is **unauthenticated today**; trusted-network assumed | CONFIRMED (BUILT-UNPINNED) | no Spring Security / auth filter in `src/main`; no `security` key in `application.yml`; the only tolerance line is `SWARM.md` |

## diagrams 01–08

| claim | status | evidence |
|---|---|---|
| d01 law lattice (L1–L19 → ear) | REVIEW | maps to the laws above |
| d02 macro intents → four tools | BUILT-UNPINNED | four tools in `surface/ChatRoomTools.kt` |
| d03 flight deck: "EDN journal (shipped)" | PINNED | `LedgerJournalTest` |
| d04 outboard observability | PINNED | `RoomEventStreamTest` |
| d05 attention vocabulary (client law) | PINNED | `ear/src/main.rs` + `ear/src/mouth.rs` tests |
| d06 dialogue duplex | PINNED | `SayToToolTest`, `SayToOccupantTest` |
| d07 "seat <lane>/<session> … **registered on discovery; reaps per session**" | **NOT BUILT** | seats are static config (`seats.json`); the ear performs no session discovery and no per-session reap (the ROOM-side reaper shipped: `room/HolderReaper.kt`) |
| d07 membership note "elders … never a room grant"; "silence releases (idle reaper)" | **BUILT-PINNED** (room side) | `room/HolderLiveness.kt` + `room/HolderReaper.kt`; `HolderLivenessTest`, `ReaperWindowTest`; the ear-side dive stays as L19/`docs/11` |
| d08 hearing half: gate + adapters + spool + dead-letter | BUILT-UNPINNED | `ear/src/main.rs`, `ear/src/mouth.rs`, `ear/src/adapters/` |
| d08 gate note "default tight" | **NOT BUILT** | as ear law 3 |

## Seeds — confirmed

1. **L19 idle reaper NOT BUILT**; release is connection-end only —
   `surface/McpSurfaceWiring.kt:40-46` (DELETE → `release`). Confirmed.
2. **diagram 07 "registered on discovery; reaps per session" NOT BUILT**; seats
   are static config. Confirmed.
3. **ear "suspension registry" (docs/11) NOT BUILT**. Confirmed.
4. **L10 (journal shipped) vs SWARM.md (journal mortal) → CONTRADICTED**;
   code and `LedgerJournalTest` prove shipped. Confirmed.
5. **ear law 3 "default tight"**: the gate enforces exact-token mention +
   self-skip + band classification; no authorization/ACL layer exists.
   Confirmed — the claim is NOT BUILT as written.
6. **Trusted-network stance assumed everywhere, stated only as a tolerance in
   SWARM.md**: no auth in `src/main`. Confirmed.

## Gaps, ranked — each a one-line atomic deliverable

1. **L19 idle reaper — SHIPPED** (room side): `room/HolderLiveness.kt`
   (required window, boundary release through the registry), `room/HolderReaper.kt`
   (the tick), the surface touch beside DELETE. The connection-end release
   landed earlier.
2. **ear suspension registry (docs/11)** — implement the ear's durable tenure
   record + the docs/11 oracle, or strike the claim from docs/11.
3. **diagram 07 discovery/reap** — implement ear session discovery +
   per-session seats (docs/14 E2/E3), or correct diagram 07 to static config.
4. **SWARM.md journal-mortal tolerance** — replace with the shipped-journal
   statement (L10) so the public handover matches the code.
5. **ear law 3 authorization** — implement the wake-rights policy
   (operator-only / roster ACL / open, default tight) or rewrite law 3 to say
   the gate is mention-based, not authorization.
6. **docs/09 quote non-amplification** — implement relay/quote detection in the
   ear gate, or mark the rule unimplemented.
7. **docs/09 band law 4 vs mouth** — reconcile "the journal is never gated" with
   the mouth refusing an over-budget say; state that the speech gate shapes the
   record, or soften the mouth.
8. **docs/09 non-occupant mentions** — make the gate roster-aware ("wakes fire
   for occupants only") or strike the line.
9. **docs/14 full session id vs ear `sid8`** — align `session_token`
   (`ear/src/main.rs`, `take(8)`) with the ruling's full-session-id handle, or
   record the divergence.
10. **unauthenticated MCP** — add an auth gate to the public door, or keep it a
    named tolerance with a pointer to the identity layer.
