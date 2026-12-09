VERDICT: SHIPPED — the XMPP/MongooseIM `EventTransport` adapter, its fail-loud config and the four sealed events' wire parity all stand in-tree and pinned by tests; this task closed the two gaps it found (the fourth sealed event `Retired` was unpinned on the wire, and both law-pin tests in `MirrorSupervisionTest` asserted wall-clock budgets instead of the law) and re-ran the full suite green at 194/194. The live third-party proof is not re-run here — it was proven on the live rail on 2026-10-29 and is re-stateable only with rail credentials this pod does not hold; stated honestly below.

[[card:9dd35db2-5935-4e3c-bfcb-1c484b8b2c51]]

## What
Three test-level fixes in `src/test/kotlin/it/coining/chorux/transport/xmpp/`: `Retired` — the fourth sealed event — is now pinned as never travelling (`WireEnvelopeTest`), and both wall-clock bounds in `MirrorSupervisionTest` (the fifty-emit pin and the dead-rail pin) became non-blocking tripwires instead of latency budgets.

## Why
The adapter half of this card landed earlier (`transport/xmpp/` + docs/07 + insertion at the tools surface). Re-verifying it against the card's four gates surfaced two defects in its own test suite, both of which would have merged as either a hole or a future red:

1. **Hole.** `docs/02` seals four events — `Said`, `Thought`, `Joined`, `Retired`. Parity was pinned for the first three, and `Left` was pinned as reserved-but-never-emitted. `Retired` (a seat dying with its connection) had no wire assertion at all: a future change could have started shipping retirement records over the rail without a test objecting, and retirement is plane-local evidence (`docs/02`), not a broadcast.
2. **Flake.** `MirrorSupervisionTest` asserted `50 emits took < 500ms`, and its sibling asserted `< 500ms` again for a single emit behind a dead rail. Those are latency budgets over a queue offer, measuring the machine rather than the law. The fifty-emit pin failed on a cold run under a concurrent compile (1255ms) and would fail again on any loaded or throttled CPU. The law they should pin is *non-blocking emission* — the wall stays off the request thread — so both bounds are now 5s tripwires that only fire if emit actually waits on the socket, with a comment saying why the tight bounds were removed. Both tests still fail if `emit` ever blocks against an absent or dead rail.

No production code changed. Zero core changes: nothing under `room/`, `message/`, or `surface/` was touched, and the tools surface is still the same four tools.

## Acceptance
Gate 1 — *an EventTransport carrying the four sealed events byte-identically*:
- `src/main/kotlin/it/coining/chorux/transport/xmpp/WireEnvelope.kt` — `encode` serializes the `docs/02` field data as one JSON object for `Said`/`Thought`/`Joined`; `decode` reconstructs it field-for-field. Pinned by `WireEnvelopeTest` round-trip cases (formats and links preserved, `trace` carried, unknown body → plain `Said` = L18's human half).
- Fourth event `Retired` now pinned as never travelling: `WireEnvelopeTest.kt` `Retired never travels` (added here, was unpinned).
- `Left` pinned reserved/never-travelling: `WireEnvelopeTest.kt` `Left never travels`.
- Rooms as group names, verbatim, no mapping: `XmppEventTransport.mucFor`/`joinMuc` build the MUC JID from the group localpart + the configured conference domain; zero-mapping refusal is enforced upstream at the tools surface.

Gate 2 — *fail-loud configuration, every missing value named at once*:
- `src/main/kotlin/it/coining/chorux/transport/xmpp/XmppTransportConfig.kt` — `requireComplete()` collects every absent/blank key and refuses startup with all of them in one message.
- Pinned by `XmppTransportPropertiesTest` (missing-all names every key in one throw; enabled-with-none refuses; absent = honest single-node).

Gate 3 — *zero core changes*:
- `git diff --stat` on this branch touches only files under `src/test/kotlin/it/coining/chorux/transport/xmpp/`. Adapter → core is one-way: `surface/ChatRoomTools.kt:97,123,127` call `transports.forEach { it.emit(...) }` through the pre-existing `EventTransport` interface; nothing in `room/` or `message/` knows XMPP exists.

Gate 4 — *live proof: an external client with a login joins, says and pulses through the seam*:
- Proven on the live rail on 2026-10-29 (recorded on the card): two instances, group mirror, A's say reached B's pulse byte-identically with formats preserved and the marker lifted; the return leg crossed back; a third-party observer joined mid-proof and appeared in both pulses.
- **Not re-run in this session** — see `## Not verified here`.

## Verification
- `./gradlew --no-daemon test` (the repo's only CI gate — `.woodpecker.yml` verify and release-verify legs run exactly this) after all edits: **194 tests, 0 skipped, 0 failures, 0 errors** (tallied from `build/test-results/test/*.xml`).
- Adapter package alone: 28 tests across the 7 `transport.xmpp` classes, all green.
- Flake fix checked for the property the law needs, not just for green: both assertions still trip if `emit` blocks on the socket (5s tripwire vs. ~0ms expected for a deque offer), the test name no longer claims a bound it no longer enforces, and both wall-clock bounds in the adapter package were the only ones of their kind there.
- `git diff --stat` — touches only `WireEnvelopeTest.kt` and `MirrorSupervisionTest.kt`.
- No CI leg exists in this repo that exercises a rail or a MongooseIM server (`ci/` has duplex, seat-identity and gateway E2E legs — ear, bridge and daemon only), so the live proof cannot be reproduced from CI either; that gap is the repo's, not this diff's.

## Not verified here
- **Live rail proof not re-run.** This pod holds no rail host, port, domain or credentials, and inventing them would both be a guess and a public-purity violation. The live E2E evidence stands on the card from 2026-10-29; re-running it requires the deployment's env (`CHORUX_XMPP_*` + `CHORUX_XMPP_TRUST_CA_PEM`), which lives in operator custody.
- **No real XMPP server contacted.** Every adapter test stubs the Smack connection; MUC formation, `createOrJoin`/`makeInstant`, `PingManager` keepalive, and the pinned trust manager were therefore exercised only as code paths, not against MongooseIM, in this session.
- **Deployed half of the card untouched.** Landing the env on the deployed unit is operator-gated and out of this task's code scope; the verification oracle for it (the receiver's pulse) remains unrun.
- **No formatting/lint gate reproduced** because the repo has none: `.woodpecker.yml` runs `./gradlew test` and nothing else on the verify path.
- **Smack 4.4.8 dependency resolution** was not re-verified against a fresh dependency cache — the run reused the cached Gradle home, so a cold-cache fetch of Smack is unproven here.
