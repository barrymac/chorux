VERDICT: SHIPPED — occupant class badges render from claim data through one path, with unlabeled and `unclassified` staying neutral

[[card:a5766cd7-8889-4850-bcc9-1b7a8f711953]]

## What
`paw/paw.html` grew a `classOf(occupant)` render path that badges ⚙️/🧠/🐾 from the claim's own
labels, the occupants panel and the say renderer both call it, `paw/paw_surface.test.js` pins every
rung headlessly, and `docs/12` flips the row and section to shipped.

## Why
The occupants panel listed bare handles, so a paw could not tell a mechanical duty seat (an orch on
clock cycles) from a conversational agent from another human, though the room already carries the
class as opaque claim data. Badging from a baked-in table would break the internet-scale law: a
downloaded harness knows nobody's roster, and any hand-written handle list rots the moment a new
seat joins. The badge therefore reads only what a claim declared, and renders neutral otherwise.

## Acceptance
- One render path, no roster: `paw/paw.html:617` `CLASS_GLYPH`, `paw/paw.html:618` `function classOf(o)` reads (1) the occupant's own `class#…` label, (2) the same label on a recent say by that seat, (3) the pulse's `agentKind`; `paw/paw.html:644` is the only caller in the panel. Guard `node --test paw/paw_surface.test.js` → `paw.html` matches `/function classOf\(/` and `/classOf\(o\)/` and matches NO per-handle glyph table.
- ⚙️ mechanical duty-class, 🧠 conversational agent, 🐾 paw/human: `paw_surface.test.js:306-309` → `class#orch`→`{name:"orch",glyph:"⚙️"}`, `class#agent`→`🧠`, `class#paw`/`class#human`→`🐾`; `agentKind:"service-agent"`→`⚙️`, `"session-agent"`→`🧠`. An unknown class renders its volunteered name with a neutral glyph (`class#referee`→`▫️`) rather than being rejected.
- Unlabeled renders neutral, `unclassified` badges nobody: `paw_surface.test.js:320-326` → `classOf({handle:"bare"})`=`null`, `classOf({handle:"u",agentKind:"unclassified"})`=`null`, `classOf(null)`=`null`; a `link#atom`/`metric#retrieval` occupant is `null` too (only `class#` names a class).
- Rung 1 (volunteered convention, works today): `paw_surface.test.js:312` → an occupant with no formats but a `class#orch` label on its recent say badges `⚙️` through the same `classOf` path.
- Rung 2 (structured `join.formats`): tested first — the occupant's own `formats` array — so the join-formats rung lands with no render change; no payload text is ever parsed.
- L2 unchanged: the room is untouched. No `.kt`, protocol or core file changed — `git diff --stat` is `docs/12`, the diagram, `paw/paw.html`, `paw/server.js`, `paw/paw_surface.test.js`.
- `docs/12` flips in the same diff: `docs/12-paw-experience.md:17` status row → shipped; section heading at `:94` → shipped, plus the `unclassified`-is-a-state and no-roster-to-reject-against sentences.
- Diagram reference wired: `docs/diagrams/03-shapes-flight-deck.puml:68` adds `D5 ..> T : class badges read claim labels / a client may interpret (L2: the room never does)`.

## Verification
- `cd <worktree> && node --test paw/paw_surface.test.js` → `tests 15 / pass 15 / fail 0` (exit 0). The 15 include the five pre-existing door tests (stream relay, `/config`, `/`, seat sessions, phone-width compose row), so the badge work regressed nothing the door already promised.
- `node --check paw/server.js` and `node --check paw/paw_surface.test.js` → clean.
- The served `/paw.js` is the page's script body plus an export guarded on `globalThis.module`, so the browser stays inert while the test's `node:vm` sandbox reads `classOf`/`occPanel`/`chipEl`/`sayLineDom`; the page's live boot is skippable through `pawReady`, so a sandbox never joins a room.

## Not verified here
- No browser render: badges were exercised through the headless DOM stub under `node:vm`, never in a real browser against a live room, so the badge span's CSS placement beside the handle is unverified.
- No live-room run: no say or join was sent to a running chorux room, so the "volunteered `class#…` on a real say" rung is proven on synthetic history entries, not on traffic from a real client.
- No `plantuml` binary in this workspace (`which plantuml` → not found), so `docs/diagrams/03-shapes-flight-deck.puml` was not CHECK-ONLY validated after the edge was added.
- `./gradlew test` (Kotlin/Groovy suite) could not complete: the wrapper cannot write `~/.gradle` here and, with `GRADLE_USER_HOME` redirected, the run was still compiling `:compileKotlin` when time ran out — no JVM source is touched by this diff, so that suite is not evidence about this change either way.
- The guarded `/paw.js` export is inert in a browser (the `globalThis.module` guard) but that browser path is reasoned about, not executed.
