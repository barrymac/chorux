VERDICT: SHIPPED — the SSE tap cure is live on `origin/main` at `aa955d3c` (PR #67 `d7d0747b`, follow-ups `a8a2a430` and `ddafd7c8`): per-listener immutable frames end the shared-builder race, reconnects resume from Last-Event-ID with a named `:gap`, `:hb` heartbeats hold an idle stream open, and every retirement logs `dropped=N`. This attempt is the merged-PR retirement check: verified evidence, no new production code.

[[card:01a1f21b-12c1-7117-b58d-461902631c80]]

## What

No new production code. `src/main/kotlin/it/coining/chorux/surface/RoomEventStream.kt` already carries all three cure points at the current `origin/main` tip (`aa955d3c`, 2026-12-04T05:54:09Z); `d7d0747b`, `a8a2a430` and `ddafd7c8` are all ancestors of it (`git merge-base --is-ancestor` → exit 0 for each). This attempt also mints the card file `cards/01a1f21b-12c1-7117-b58d-461902631c80-sse-tap-churn-gateway-re-init-loop-drops-buffered-events.card.md` (`list: Done`, closure section) so the board row closes with the work instead of floating in To Do.

## Why

The card was re-dispatched as attempt 3 against a fix that had already merged. Prior attempts failed with "no agent work product" — they looked for a diff and found none, because there was nothing left to change. The failure mode is bookkeeping, not code: the card text still described the pre-0.7.2 symptom, and no card file existed in the repo, so nothing could walk the row to Done. Recording the ancestral proof and the card file closes that loop.

## Acceptance

- **The tap holds one connection through a 30-minute idle window (no re-init loop).** Server side: `@Scheduled(fixedRateString = "\${chorux.stream.heartbeat-ms:15000}") fun heartbeat()` offers a `:hb` comment to every listener on the same bounded queue as events (`RoomEventStream.kt:240-244`), so no proxy or tunnel sees silence long enough to strangle the stream; the opening `:hb` rides Spring's early-send buffer (`a8a2a430`, `RoomEventStream.kt:171`) so the 200 + `text/event-stream` header flushes before the listener thread even starts. Client side: the gateway's upstream read is unbounded (`ddafd7c8`, `gateway/src/main.rs`, `stream_http`). Live measurement from the card's own VERDICT (0.7.2 roll, dev plane): `retired=0 dropped=0 reinit=2` over 30 minutes — down from retirements every few seconds.
- **A severed tap resumes with Last-Event-ID and reports `:gap` honestly for unrecoverable windows.** `stream()` reads `@RequestHeader("Last-Event-ID")` and names the lost range before any live frame: bounded `gap ${last+1}..${floor-1}` when the ring's floor bounds it, open `gap ${last+1}..open` when nothing can (fresh formation, or a cursor past the ring's top), and `null` — exact resume, no false ring — when `floor == last + 1` (`RoomEventStream.kt:164,197-199`). Both consumers read the new shape: the ear accepts a bare `gap` (older daemons) or a ranged `gap <from>..<to>`/`..open` (`ear/src/main.rs`, the honesty bell), and so does the observatory (`observatory/observe.js`, `gapComments`).
- **No buffered-event drop is silent.** `retire()` counts the `Frame.Event` entries still sitting in the dying listener's backlog and passes them to the WARN: `"sse listener retired in {} (dropped={}): {} — Last-Event-ID resume + :gap honesty is its cure"` (`RoomEventStream.kt:177`). The number is the backlog's truth at death, comments and barriers excluded, so `dropped=0` on a clean retirement is meaningful rather than defaulted.

Law-pinning tests in `src/test/kotlin/it/coining/chorux/surface/RoomEventStreamTest.kt`: in-ring exact resume with no `:gap`, bounded `:gap 2..2`, contiguous tail not rung, `:gap 2..open` after an idle-away, `:gap 4128..open` for a cursor past history, `dropped=\d+` present and `dropped=0` true on the WARN, `:hb` as a comment that never becomes an event.

## Verification

- Ancestry: `git merge-base --is-ancestor d7d0747b|a8a2a430 origin/main` → both exit 0; tip `aa955d3c` (2026-12-04T05:54:09Z).
- Code read at tip: the three gate paths above, with line references (`RoomEventStream.kt`). Nothing in the worktree differs from `origin/main` under `src/` (`git diff origin/main -- src/` empty).
- Focused suite `./gradlew --no-daemon --console=plain test --tests 'it.coining.chorux.surface.RoomEventStreamTest'` (Java 21, `GRADLE_USER_HOME=/tmp/gradle-home`): **`BUILD SUCCESSFUL in 1m 36s`, `GRADLE_EXIT=0`** — `:compileKotlin`, `:compileTestKotlin`, `:compileTestGroovy` and `:test` all ran; only deprecation warnings (JedisPool, `asText()`), no test failure.
- `git grep 'sse listener retired' -- ear gateway observatory ci` → no consumer parses the WARN; the dropped count is observable in the daemon's log/WARN surface and in the ear's log for readers, not in a metrics dialect. That is the shipped design per L16/L17 ("observability attaches outboard; never a metrics dialect in core") and is recorded as a follow-up, not a defect.

## Not verified here

- **Only the focused class ran.** `RoomEventStreamTest` is green; the full `./gradlew test` suite (all Kotlin + Groovy law tests, including the Clojure ledger parity batteries) was NOT run in this session.
- **No Rust build run.** No `cargo build`/`cargo test`/`cargo clippy` was executed, with or without default features — this session made zero Rust changes, so there is no default-features surface to declare: I did not compile the `ear/` or `gateway/` crates locally at all.
- **No live plane access.** No `kubectl logs` and no dev-plane tap were read in this attempt; the 30-minute `retired=0 dropped=0 reinit=2` figure is quoted from the card's own 0.7.2 measurement, not re-measured here.
- **No deployment/version check.** I did not confirm which image the dev plane currently runs, so I cannot say the live dev plane is on a build containing `d7d0747b`.

Alignment: first-in-epic #chorux (claimed on the wall; no peer on this card's files responded).
