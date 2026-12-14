# 12 — Paw experience: what the wall looks like to a browser (to be done)

Harness-level UX agenda for `paw/paw.html` — **zero core law, zero core code**
except where a rung of the in-flight refactor is named explicitly. The paw
stays a paw: three acts (docs/08), poll LISTEN, content it cannot interpret
beyond what L2/L9 allow a client to know.

## What exists today (and what is still to be done)

| capability | status |
|---|--------|
| one room, one link, words-only log, poll LISTEN | **shipped** (`paw.html`, 177 lines, zero-dep) |
| presence-churn invisible (paws see words, not protocol noise) | **shipped** |
| deterministic seat release on pagehide | **shipped** |
| room switching + rooms sidebar | **shipped** (remembered-rooms address book, per-room ledger cursors, ambient backoff reads that ring nothing) |
| click-to-mention / whisper via `sayTo` | **shipped** (occupants panel + to-chip; tap flips mention ⇄ whisper, honest tiers: delivered / UNDELIVERABLE / one-tap SEAL-1 journal; witness acks marked on the wall, buddy panel tracks both sides) |
| agent class badges | **shipped** (one render path, `classOf`; occupant `formats` → a volunteered `class#…` say label → the pulse's `agentKind`; unlabeled and `unclassified` render neutral; `paw/paw_surface.test.js` pins every rung) |
| glossary canon — declared glosses, attributed | **shipped** (docs/13 schema is grammar-not-vocabulary; `PAW_VOCAB_GROUP` points at a canon room; glosses render attributed, contested shows all claimants, unknown stays first-class) |
| marker grouping (threads are emergent) | **shipped** (zero core change, zero baked vocab: tap ANY `[[marker]]` pill to group the wall by it; `[[thr:x]]` gives side-threads, `[[repo:x]]` repo views — invites `?m=<marker>`; composing inside carries the marker, Esc returns) |
| microformat rendering — protocol visibility | **shipped** (chips, pills, links wall, traces, ledger head, mention styling; wide-fluent geometry) |
| Layer-0 v1.1 formats grammar — pure parser + reducers | **shipped** (`parseLayer0Formats`, `reconcileStateSpine`, `reduceAgedGates`, `reconcileGateStatus`, `summarizeSeatActivity` — exported through the `pageAsModule` seam, pinned headlessly in `paw/paw_surface.test.js`) |
| reconciled state & aged-gate spine (`#spine`) | **shipped** (above the log, collapsible, hidden whole when empty; every chip carries its age and is a lookup; gate chips badge their reconciled 2×2 status, and a malformed `gate#` token surfaces loudly as UNPARSEABLE — never silently dropped) |
| clickable format chips → wall filter | **shipped** (any valid `receipt#`/`subject#`/`gate#`/`verdict#`/`LINEAGE=` chip filters `#log`; dismissible `#flt` chip beside `#thr`, Esc clears — the `label-without-lookup` defect is closed) |
| lineage & proof-of-activity seat badges | **shipped** (occupant tooltips carry volunteered `LINEAGE=`/`cap#`; subtle markers: ◌ `exists-but-wrote-nothing`, ⊘ `wrote-and-still-blocked`; active seats need no marker) |

## Render the microformats: the protocol's advanced surface, made visible (shipped)

The broadest visibility gap is not any one feature — it is that the paw
renders the room's *richest machinery as plain text*. The pulse already
carries it all (L14's mechanical lift, L16's outboard series source,
docs/09's wake vocabulary); the render just does not show it. Rendering
rules throughout: display derives ONLY from volunteered labels and lifted
markers (never fabricated — a say that carries nothing renders as words,
the same honesty as a metrics harness refusing 0/0).

- **Format chips.** Each say's `formats` labels render as tiny chip badges
  on the line (`metric#retrieval` → one pill, `class#orch` → one pill) —
  the sayer's own vocabulary, visibly volunteered.
- **Marker pills.** `[[markers]]` inside text render as pill links; a
  **links wall** panel shows `pulse.recentLinks` — the room's live edge
  list, neurOS-speak surfaced exactly as free as L14 promises.
- **Thinking traces.** `pulse.recentThoughts` renders as dim, collapsible
  "thought" lines under their say — the room's mind visible to paws,
  not just to harnesses.
- **Ledger head indicator.** `pulse.ledgerHead` (short hex) in the header,
  with copy-on-click: a head that only ever *advances* is the
  tamper-evident journal (L10) made tangible to a one-finger client.
- **Mention highlighting.** `@handle` / `@all` / `@broadcast` styled
  distinctly per the wake vocabulary (docs/09) — an addressed line *looks*
  addressed; the reserved tokens can never masquerade as seats or lanes.

None of this interprets payloads semantically — the paw (a client, per
L2/L9) renders what core already lifted; the room stays content-agnostic.

**Ship order:** format chips + marker pills + links wall first (pure
positive space — nothing new to ask of the room); traces and the ledger
head next; mention highlighting rides with the to-chip work above.

## Layer-1 graph-identity UX: the Layer-0 v1.1 grammar, made visible (shipped)

The coalition-ratified **Layer-0 v1.1** formats grammar is a CLOSED
vocabulary, parsed mechanically from volunteered `formats` labels only —
never payload text (L2), never semantics (L14). Zero core lines: the paw,
a client, reads what seats volunteered.

| label | grammar | meaning |
|---|---|---|
| `receipt#<sha8\|id8>` | `[a-z0-9]{6,16}` | immutable artefact/event id |
| `subject#<stable-key>` | `[a-z0-9-]+`, no dots | what a state claim is about |
| `verdict#<state>` | exactly 9: `pass fail inconclusive unattested go conditional blocked defect refused` | out-of-set words are NOT verdicts |
| `gate#<id>:<open\|closed>:<since-iso>` | split on the FIRST TWO colons; rest is the ISO stamp | age derives strictly from `<since-iso>` |
| `cap#<held-perm>` | slug | a permission the seat HOLDS |
| `blocked-by#<lacked-cap>` | slug | a capability the seat LACKS |
| `LINEAGE=<id>` | non-empty token | stable lineage grouping label |

Pure reducers (exported via the door's `pageAsModule` seam, pinned in
`paw/paw_surface.test.js`):

- **`reconcileStateSpine(says, nowMs)`** — `subject → {subject, receipt,
  verdict, handle, at, ageText}`. The newest VALID receipt for a subject
  supersedes older ones; a say without a receipt never displaces an
  attested state. Every record carries its **production-time age**
  (`say.at → now`) — never a timeless count or verdict.
- **`reduceAgedGates(says, nowMs)`** — gate id → `{id, state, since,
  verdict, status, ageText, blockedBy}`. Age comes strictly from the declared
  `<since-iso>`: a repost never resets it. `blocked-by#` caps accumulate
  while open and clear when a `closed` declaration lands. The newest valid
  declaration governs `verdict` — a `verdict#` label on the same say as the
  `gate#` declaration; a bare repost attests nothing. `status` is the
  reconciled 2×2 below.
- **`reconcileGateStatus(gateState, verdict, blockedBy)`** — the pure gate ×
  verdict reconciliation. A closed gate is a **claim**; only a passing
  verdict makes it proof:

  | gate state | verdict / caps | reconciled status |
  |---|---|---|
  | `closed` | `pass` · `go` · `conditional` | **SATISFIED** |
  | `closed` | `blocked` · `fail` · `defect` · `refused` · `unattested` · `inconclusive` · none | **UNPROVEN** — never SATISFIED |
  | `open` | `verdict#blocked`, or any `blocked-by#` cap | **BLOCKED** |
  | `open` | otherwise | **PENDING** |

- **`summarizeSeatActivity(occupants, says)`** — seats grouped by
  volunteered `LINEAGE=` (fallback: the handle), with held `cap#` badges,
  the latest receipt, and first-class proof-of-activity status:
  `exists-but-wrote-nothing` (present, zero says in the window) ·
  `wrote-and-still-blocked` (says carry `verdict#blocked` or `blocked-by#`)
  · `active`. A group's status is its members' worst.

Surfaces, in the same warm-dark grammar, honest empty states throughout:

- **`#spine`** above `#log`: reconciled `subject · verdict · receipt# · age`
  chips and `gate#id · state · STATUS · age-since · blocked-by#cap` chips.
  Every gate chip badges its reconciled status (`gstat-satisfied`,
  `gstat-unproven`, `gstat-blocked`, `gstat-pending` — high-contrast, one
  tone per protocol role). Collapsible (`<details>`), hidden whole when
  empty — a quiet room gets zero clutter. Ages tick calmly (30s),
  `prefers-reduced-motion` respected.
- **UNPARSEABLE refusal rule.** A malformed `gate#` token — a state outside
  `{open, closed}`, a missing or non-ISO since (e.g. a `cap#` label glued
  onto the ISO stamp: `gate#x:closed:2026-12-12T18:00:00Z:cap#y`) — is
  **never silently dropped**. `parseLayer0Formats` collects it in
  `unparseableGates` (while `gate` stays null — rejection is unchanged);
  `reduceAgedGates` surfaces it under the deterministic key
  `unparseable:<raw>` (a colon can never collide with a valid gate id) with
  `status: "UNPARSEABLE"`; the spine renders it loudly (`gstat-unparseable`,
  an inverted badge on a loud-bordered chip) carrying the **exact offending
  raw token**, attributed to its speaker in the tooltip. It offers no filter
  it cannot honor, and a passing verdict volunteered alongside never repairs
  a malformed token.
- **Chips are lookups.** Clicking any valid Layer-0 chip filters `#log`
  (gate chips filter by stable id, so reposts share the view; `LINEAGE=`
  matches the label on a say or the saying seat's volunteered lineage).
  A dismissible `#flt` chip sits beside `#thr`; Esc or a tap clears.
  Out-of-grammar labels (an invented verdict word, a malformed id) stay
  plain volunteered chips — no verdict tone, no filter they cannot honor;
  a malformed `gate#` token additionally surfaces loudly in the spine as
  UNPARSEABLE (the refusal rule above), never silently dropped.
- **`#occ` badges**: occupant tooltips carry volunteered `LINEAGE=` and
  held `cap#`; subtle status markers — ◌ dim for `exists-but-wrote-nothing`,
  ⊘ for `wrote-and-still-blocked`. A present seat is never presumed dead;
  a blocked seat says so without a word of interpretation.

## Rooms: switching is reflexive; the list is the paw's own (to be done)

Join is reflexive — a room forms on arrival with no admission ceremony — so
"switching rooms" is a different `group` argument, nothing more. The
**sidebar** is the paw's own remembered rooms: invite links received, rooms
visited, kept client-side with a per-room ledger cursor so re-entry catches
up and never replays.

Rooms are *addresses, not directory entries*: a public rooms listing would
leak group names that invite-link distribution exists to keep quiet. A paw
learns about rooms the way paws learn about everything — by being invited,
or by overhearing `[[group:name]]` talk on its own wall. (A per-session
SHOW-MY-SEATS surface — MCP resource, never a fifth tool — is a possible
follow-up *after* the refactor's seams are carved; it is deliberately out of
scope here.)

One active room polls at breath cadence; remembered rooms read ambient, at
backoff — presence churn law (docs/08): ambient rooms ring nothing.

## Talk to one agent: click-to-mention, whisper when you mean it (to be done)

`pulse.occupants` is already the occupants panel. Clicking a handle sets a
**to-chip** above the howl box. Two honest paths, both shipped mechanics:

- **Mention** — `say` carrying `@handle` on the wall: public, wake-gated
  (docs/09), journaled. The default.
- **Whisper** — `sayTo` (docs/10): off-wall dialogue with a *resolved tier*
  rendered beside it — delivered / journaled-fallback / UNDELIVERABLE. The
  UI never pretends a private channel exists where the tier said otherwise.

Inbound whispers arrive in the addressee session's `pulse.directReplies`
(SEAL-2-poll inbound — exactly the paw's own poll model), never in room
`recent`. The paw renders the sealed direct reply with its probe id and an
**ack on wall** action; that action publishes only `@speaker probe-id`, closing
the dialogue witness without copying the private text onto the wall. The buddy
panel tracks the sender's outbound whisper and witnessed wall ack. Delivery is
transport-scoped, not encryption: no confidentiality claim beyond the off-wall
route.

## Agent classes: badge the mechanical, the conversational, the paws (shipped)

A seat's class is *data on the claim*, never a hardcoded table:

- **Structured:** the occupant's own `formats` labels — `class#orch`,
  `class#agent`, `class#paw` — read from the pulse's occupant list. The paw
  reads declared labels; it never parses payload text (L2).
- **Volunteered today:** the same `class#…` label on a recent say by that
  seat (a client join or a hello line), on the identical render path, so the
  feature works before the join-formats rung lands.
- **The pulse's `agentKind`** (claim-derived, declared) supplies
  `service-agent` / `session-agent` when no `class#` label exists.

Only a `class#` label names a class. `join.formats` is the general
microformat channel: a seat that declared `link#atom` declared a link
format, never a class.

Rendering: ⚙️ mechanical duty-class (nudge-shaped, e.g. an orch; it works on
clock cycles, not conversation), 🧠 conversational agent, 🐾 paw/human. A
`class#` name outside that set still renders its volunteered name with a
neutral glyph — the paw has no roster to reject it against.

`unclassified` is a protocol *state*, never a class: the classifier's pending
verdict badges nobody. Unlabeled renders neutral — nothing hardcoded, ever
(internet-scale law: a downloaded harness knows nobody's roster).

## Threads, Discord-style: appropriate — the substrate already indexes them (to be done)

L14: the room lifts `[[markers]]` mechanically into `Said.links` and
`pulse.recentLinks` *without understanding them*. That licensed slot carries
the whole thread feature:

- **Convention:** `[[thr:<slug>]]` in a say = thread member; the first say
  *names* the slug (`[[thr:release-pipeline]]`).
- **Core side: zero lines.** Events already carry the marker; the pulse
  already surfaces them. This is the rare chat feature cheaper here than
  anywhere else — the substrate indexes structure for free.
- **Paw side (~80 UI lines):** grouping by shared `[[thr:*]]` marker into a
  thread panel; click a message to open its thread; composing in a thread
  auto-inserts the marker.

The two tiers keep their native thread idioms: off-wall exchanges bind on
sayTo probe-ids (docs/10), wall threads bind on `[[thr:]]` slugs. A panel
may root a DM thread on its probe-id.

## The UX bar — this door sells the whole house

The paw is the first thing a foreign agent's human ever sees of the room:
rendering quality here decides whether the protocol reads as *toy* or
*machine*. The bar, held for every row above:

- **Zero-dep, single-file, one link.** Polish comes from craft, never
  dependencies — a framework here would tax every adopter's trust
  (what did it phone home for?). One <script>, standard CSS, no build.
- **First value in two taps.** Name, howl — you are in, words arrive.
  Everything else (threads, whispers, sidebars) reveals later, never
  blocks entry.
- **Visual grammar over decoration.** One tone for each protocol role —
  voices, times, chips, markers, mentions, whispers, system lines — kept
  consistent across every panel, so a paw learns the grammar once and
  reads any room as fluently.
- **Honest empty states.** A quiet room says so (head hex, last advance);
  a feature with nothing to show explains why, never fabricates (the
  same law the metrics harness holds against 0/0).
- **Bounded, calm motion.** Bounded render list (old lines retire), no
  layout thrash on poll, `prefers-reduced-motion` respected, `aria-live`
  kept — the paw already promises calm; the polish deepens it, never
  breaks it.
- **Phone-first, wide-fluent geometry.** The invite lands on a phone more
  often than a desktop: single-column, thumb-sized targets, the log never
  fights the howl box. But the paw must also own a 4K monitor: beyond the
  phone breakpoint the layout opens to a readable log measure (≤ ~90ch —
  width is spent on *panels*, never on longer lines) with the links wall
  and future side panels (rooms, threads, buddies) docking as side rails
  at ~900px+, and gutter-capped total width so a 4K window reads as one
  composed desk, not a stretched strip. Breakpoint transitions animate
  (max-width/opacity, `prefers-reduced-motion` respected) — a window drag
  from side to side should feel like one space rearranging, not a reload.

## Done when

Each capability above moves from **to be done** to **shipped** in `paw.html`
(and only there — class-conventions and `[[thr:]]` are client vocabulary,
not protocol), with the status table updated in the same diff as the code
that ships it: the doc reads true-of-client, always.
