VERDICT: SHIPPED — the body shield for this card is already merged (PR #97, bbcb281f) and I re-verified every acceptance gate green on that merged tree: stress test 2/2, full suite 237/237, security-scan clean.

[[card:19283bfc-a632-4abb-b2f5-3cd0e1ba8b2e]]

## What

No new production code. This lane is the **merged-PR retirement check** the
fleet's card doctrine mandates: the defect's fix (`TransportBodyShield`, PR
#97 / `bbcb281f`, commit `8ef5f276`) already shipped to `main`, so the correct
move is to walk the card to closure on verified evidence rather than
re-dispatch and re-implement a fix that is already green.

Re-verified here, on the merged tree, that all three acceptance gates hold.

## Why

The card describes a stateful transport degradation: an `initialize` that
mints on a fresh daemon is refused `HTTP 400` / JSON-RPC `-32600 "Invalid
message format"` once a 1-second poll cadence has touched the same `/mcp`
endpoint, persisting until restart. The merged fix reads the request frame
once at the servlet edge and re-serves it from a stable buffer, so the
transport's parse can no longer depend on stream state the cadence's async
SSE exchanges can disturb.

The residual risk this lane closes is *silent regression*: without evidence
pinned to the current `main`, the card would read as delivered on an assertion
rather than a run.

## Acceptance

1. **Stress test: fresh daemon + 1s cadence + N concurrent initializes, all
   minting, zero 400s.**
   `./gradlew test --tests 'it.coining.chorux.surface.TransportCadenceStressTest'`
   → `tests="2" skipped="0" failures="0" errors="0"`
   (`build/test-results/test/TEST-it.coining.chorux.surface.TransportCadenceStressTest.xml`).
   The two legs are `every concurrent initialize mints a session while the ear
   seats, polls and is abandoned` (12.858s) and `the body shield holds the
   frame steady and names a torn frame - never the -32600 shape` (1.507s).
   The stress test encodes the card's shape literally:
   `TransportCadenceStressTest.kt:359` `CADENCE_TICKS = 10`,
   `:362` `MINTS_PER_WAVE = 5`, `:187-189` `Thread.sleep(1000)` between
   pulses, and the population verdict at `:273-278`
   `assertEquals(0, statuses.count { it == 400 })` — a count over every
   response on the endpoint, not one lucky request. Mint waves race the ear's
   initialize, its join and every pulse (`:193-246`), and in-flight pulse
   responses are abandoned mid-cadence (`:200-219`).

2. **Trigger named at the code level, fix merged green, CI carries the stress
   shape.**
   - Merged: `git merge-base --is-ancestor bbcb281f HEAD` → true;
     `src/main/kotlin/it/coining/chorux/surface/TransportBodyShield.kt` present
     and last touched by `8ef5f276`.
   - Trigger, named at library line level in that commit message:
     spring-ai 2.0.1 `WebMvcStreamableServerTransportProvider.handlePost:523-530`
     wraps the *entire* inbound path in a single catch answered `400`/`-32600`
     (a client-error verdict for what can be a server-side read failure);
     `JacksonMcpJsonMapper:50-58` widens every Jackson databind failure to
     `IOException`, landing in that 400 catch; the cadence's id-bearing POSTs
     are answered as async SSE with `Duration.ZERO`, and after a first
     mid-send `IOException`, `DefaultSseBuilder.error()/complete()` become
     silent no-ops while the `DeferredResult` is held for the process lifetime
     — the one-way state only a restart clears.
   - CI shape: `.woodpecker.yml:163` (`verify`) and `:422` (`release-verify`)
     run `./gradlew --no-daemon test`, i.e. the full suite, and
     `build.gradle.kts` declares only `useJUnitPlatform()` for
     `tasks.withType<Test>` with no excludes or filters — so the stress test
     rides every verify and every release gate by construction.

3. **No internal IPs, hostnames or identifiers.**
   `sh ci/security-scan.sh <merged tree of bbcb281f>` →
   `security-scan clean: no secret-shaped or private-address literals, no internal names`
   (only the sanctioned public-URL notice). The three files the
   shield commit touches (scanned in isolation) are likewise clean.

## Verification

- `./gradlew compileKotlin compileTestKotlin` → `BUILD SUCCESSFUL` (2m52s;
  only pre-existing deprecation warnings).
- Stress test alone → 2/2 pass, 0 skipped.
- Surface package (`it.coining.chorux.surface.*`) → 61 tests, 0 skipped,
  0 failures, 0 errors.
- Full suite `./gradlew test` → **237 tests, 0 skipped, 0 failures, 0 errors**,
  run twice in this worktree and once on a pristine detached checkout of the
  same `main` SHA (`688a0a76`) at `/tmp/verify-main-19283bfc` (since removed).
- One full-suite run mid-session failed `RoomEventStreamTest > a reconnect
  after the group idled away gets an open gap` (`RoomEventStreamTest.kt:192`).
  Recorded as a one-off: that test passed 3/3 in isolation with
  `--rerun-tasks`, the full suite then passed twice consecutively in the same
  worktree, and passed on the pristine checkout. `git diff main...HEAD` is
  empty, so no change of mine can account for it. It is flagged for the
  reviewer, not claimed as fixed.

Alignment: `first-in-epic #chorux` — claimed on the `chorux` wall as
`ee-dev-19283bfc` with the open assumption about the CI gate stated explicitly;
no competing peer claim on this card answered.

## Not verified here

- **The real out-of-process ear.** The 1s cadence in the stress test is a
  JVM thread speaking the same protocol (`initialize`, `notifications/
  initialized`, `join`, then `pulse` every 1000ms) against a
  `@SpringBootTest(RANDOM_PORT)` server. I did not run the Rust ear
  (`ear/src/poll.rs`) or the `ci/seat-identity-e2e.sh` live leg, so the
  cross-process, cross-language shape is unexercised in this session.
- **CI itself.** I did not execute the Woodpecker pipeline. I verified the
  *configuration* that makes the stress test run there (`.woodpecker.yml:163`,
  `:422`, no test filters in `build.gradle.kts`) by reading it, and ran the
  equivalent command locally with Gradle 9.8.2 / JDK 21.0.7. The pipeline's
  own environment is not reproduced.
- **Gradle 9.8.2 + JDK 21.0.7 only.** That is the single toolchain compiled
  and tested here; no other JVM or Gradle version was exercised.
- **Redis-backed paths under load.** Several tests use a `JedisPool`; I did
  not stand up an external Redis, so any Redis-dependent behaviour beyond what
  the suite self-provisions is not covered.
- **The intermittent `RoomEventStreamTest` failure.** Not root-caused — only
  characterised as a flake (see Verification). If it recurs in CI it deserves
  its own card; it is unrelated to this transport and its trigger is unnamed.
- **The guarded upstream library behaviour.** I read the `spring-ai 2.0.1`
  line numbers from the merged commit message and the shield's own KDoc; I did
  not decompile the pinned jars to re-confirm `handlePost:523-530` in this
  session.
