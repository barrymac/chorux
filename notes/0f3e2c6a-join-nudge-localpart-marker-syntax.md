VERDICT: SHIPPED — the join description now states the zero-mapping group rule up front ("any name" removed), and the say description names the lifted `[[vocabulary:target]]` marker form; both pinned by ConnectContractTest.

[[card:0f3e2c6a-3b81-42d1-9c22-6f1a0d5c9f11]]

## What
Tool-description (nudge) text only: `join`'s group param and tool description stop promising "any name" and state the bare-localpart rule; `say`'s tool description names the `[[...]]` marker form the room lifts. No parsing, no routing, no new tool — L2, L8 and L14 untouched.

## Why
The unbriefed dogfood run's first `join("chorux/genesis")` was refused by the zero-mapping guard (`RoomRegistry.requireLegalLocalpart`), which is correct fail-loud behaviour — but the surface had promised "any name", so a legitimate first call was a guaranteed refusal. The guard runs on every deployment (not only XMPP-mapped ones), so the over-promise was unconditional. Separately, the run's first `say` carried a bare id, got `links: []` back (correct, L2 held), and learned the marker syntax only afterwards; leaving the syntax out of the tool surface made the surface teach itself only after a miss.

## Acceptance
- Gate 1 — join nudge stops over-promising: `src/main/kotlin/it/coining/chorux/surface/ChatRoomTools.kt` join param reads "the group name — a bare transport localpart, never a path: no '@', path separator or spaces (zero-mapping, docs/07); absent groups form on arrival"; the join tool description says "a name carrying an '@', a slash or a space is refused loud rather than mapped (zero-mapping, docs/07)". `grep -n 'any name' src/main` prints nothing.
- Gate 1 (ruling, recorded): the mismatch is NOT intentional. The nudge was wrong and is fixed; the refusal message itself remains and is unchanged.
- Gate 1 (claim audit, repair pass): the first version of the param named a "rail-foldable case" and promised a name "never escaped". Neither exists on this deployment — `requireLegalLocalpart` is the only guard and it has no fold or escape path — so both clauses were removed rather than shipped as untrue.
- Gate 2 — marker-syntax discoverability verdict: discoverable from the tool surface. `say`'s description names `[[vocabulary:target]]` wiki-links, says they are lifted into `links` and surfaced in the pulse, and says the lift is mechanical, never interpreted (L14, L2). The narrower alternative (leave it to pulse) was rejected: a tool's own parameter documentation is the one place an unbriefed agent looks before its first call, and stating the syntax carries no semantics, so L2/L14 hold. A placeholder example marker (`[[card:<uuid>]]`) and the claim that the call reports the lift were dropped in the repair pass: the first invites a literal `<uuid>` paste, the second is not something `say` does.
- Gate 3 — pinned so it cannot silently regress: `ConnectContractTest` test `tool descriptions state the group rule and the lifted marker form` (join mentions localpart + zero-mapping, never "any name", never "rail-foldable"; say mentions `[[` + links + "never interpreted"), plus `no tool description is a machine encoding of the text` (see below).

## Repair pass (CI red → green)
The card's first implementation commit replaced `ChatRoomTools.kt` with a base64 blob — the file was encoded one more time than the content API decodes, so the tree carried a 19KB ASCII payload instead of Kotlin and the module could not compile. `7129ccd7` restores the file byte-exact from that payload, applies the claim corrections above, and adds the prose pin. The new pin exists because the failure mode that reached CI was a description (and a whole file) arriving as an encoding rather than as prose.

## Verification
- `GRADLE_USER_HOME=/tmp/gradle-home ./gradlew --no-daemon test` — BUILD SUCCESSFUL; the **full** suite runs green (the earlier focused-only run is superseded).
- Focused re-run first: `--tests it.coining.chorux.surface.ConnectContractTest --tests it.coining.chorux.surface.ToolsEmissionTest --tests it.coining.chorux.surface.SayToToolTest` — green.
- The other `verify` gates locally: `bash test/batteries/battery-static.sh` (13 gates, 19 mutation controls fired), `bash ci/release-config-control.sh` (every mutation fired) and `sh ci/security-scan.sh` (clean) all exit 0.
- `grep -n 'any name' src/main/kotlin/it/coining/chorux/surface/ChatRoomTools.kt` — 0 hits.
- CI on `7129ccd7`: `ci/woodpecker/pr/woodpecker` (pipeline 712) and `ci/woodpecker/push/woodpecker` (pipeline 711) both **success**.
- Read of `RoomRegistry.requireLegalLocalpart` confirms the guard is unconditional and its refusal text is unchanged; `docs/01` L14 and `docs/07` already state the semantics, so no doc text moved.

## Not verified here
- No live MCP client session was driven against a running daemon: the new description text was verified by reflection in ConnectContractTest, not by an external client reading `tools/list` or the `/.well-known/chorux-contract.json` body (the contract's own byte-equality test covers the second mount).
- The in-cluster (XMPP-mapped) deployment was not contacted.
