VERDICT: SHIPPED — the room now releases a silent holder connection exactly as on DELETE, resetting on every call it answers, with the window a required stated property; 124/124 suite green and the release observed live in the application log.

[[card:8a9d0d0b-92bb-4d02-b737-b03da2cd703a]]

## What
The L19 idle reaper is finished and pinned: `HolderLiveness.sweep` releases at the
window boundary through the injected `RoomRegistry` (the same rooms the surface
serves), and `McpSurfaceWiring` re-touches the clock with the instant it answered a
call, so an in-flight call is never released mid-call.

## Why
Seats outlived their connections. `RoomRegistry.release` only ran on transport
DELETE, so a client that died without disconnecting (`paw-qa`, `paw-probe`,
`paw-probe-ee-dev/test`, `policorp`) stayed in `occupants` for hours — the
no-moshpit law "claims without recent activity release" had no mechanism. The G1
audit (PR #7) recorded the gap as "L19 idle reaper NOT BUILT"; `docs/15` now records
it as BUILT-PINNED.

## Acceptance
- [x] **silent holder released exactly as on DELETE after the window** —
  `room/HolderLiveness.kt` `sweep` calls `registry.release(session)`, the identical
  path DELETE uses (`surface/McpSurfaceWiring.kt:69-72`), so one `Left` per handle
  per room. Live: the app booted with `chorux.holder-liveness=PT2S` +
  `chorux.holder-reaper-ms=1000`, one MCP session joined `l19probe`, then went
  silent; `boot.log:46` —
  `05:02:11.772Z INFO ... HolderReaper : idle reaper: released 1 lapsed holder connection(s): [3c933049-d77d-4884-b9f4-6c925f9c3684]`.
  Unit boundary: `ReaperWindowTest` "the window boundary releases, one nanosecond
  short of it does not".
- [x] **any call from the handle resets its clock** — `HolderLiveness.touch` is
  called on join/say/sayTo/pulse and, for the generic path, by
  `McpSurfaceWiring.lingered` after the answer (`surface/McpSurfaceWiring.kt:94`).
  Pinned by `HolderLivenessTest` "a touch resets the clock — released exactly at
  touch+window" and `ToolsEmissionTest` "a call in flight is still life — the answer
  re-touches the connection" (the call's own answer instant is asserted, and a
  sweep at `answer+window-1ns` keeps the seat while `answer+window` releases it).
- [x] **the window is a required stated property** — `chorux.holder-liveness`
  in `application.yml:29` (`holder-liveness: P7D`) with no in-code default; a
  deployment that omits it fails at startup. Pinned by `HolderLivenessTest` "the
  window is a required stated property — an undeployed one never boots quietly".
- [x] **tests for each** — `HolderLivenessTest` (8), `ReaperWindowTest` (3),
  `ToolsEmissionTest` (6), all green in the full-suite run below.

## Verification
- `./gradlew --no-daemon test` → `BUILD SUCCESSFUL`; JUnit XML totals across 26
  classes: `tests=124 failures=0 errors=0`.
- Focused runs while building: `ReaperWindowTest` went RED before the fix
  (`AssertionFailedError` at the boundary test and at the registry-seam test,
  2 failures), then green after `isBefore` → `!isAfter` and after the seam test
  asserted the injected registry's own answer.
- Live MCP surface: `initialize` → `tools/list` (four tools) → `join l19probe/probe-one`
  (`formed: true`) → the session left silent → the reaper released it, logged with
  the session id. Teardown receipt: `pkill` on the `bootRun` port, `curl` to
  `:18080/actuator/health` refused, `port 18080 free`, run root `/tmp/ulw-q-8a9d`
  removed (`gone`).
- Docs moved with the code: `docs/02` (a holder silent FOR the window; the in-flight
  paragraph citing `McpSurfaceWiring.lingered`), `docs/14` "What the room owes",
  `docs/15` rows for L19 / no-moshpit 2 / diagram 07.

## Not verified here
- Multi-session concurrency under load: two or more sessions lapsing inside the same
  tick window were not exercised live (unit-covered by `HolderLivenessTest` sweeps
  over several sessions, not by a concurrent live probe).
- The shipped default window `P7D` was not observed expiring live; the live proof used
  a 2-second window. Reaping at production scale therefore rests on the same code
  path, not on a real seven-day observation.
- No CI run was reproduced locally; only the local Gradle suite (Java 21 toolchain).
- The ear-side tenure/suspension registry (docs/11) remains NOT BUILT — out of scope
  for this card, still recorded in `docs/15`.
