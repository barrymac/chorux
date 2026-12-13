VERDICT: SHIPPED — the start-of-life journal stance is now decided once from the declared config, blank means the declared in-memory stance, and a resumed pod's room thread survives restart with a regression test that fails without the fix.

[[card:62eddfe5-d689-4116-86d3-0b8031bfecee]]

## What
`RoomRegistry` resolves `chorux.ledger.dir` **once at start-of-life** (`resolveJournalDir`) instead of re-deciding durability per room formation; the two stale "the journal is mortal" surfaces (MCP initialize instructions and `SWARM.md`) now state the deployment-declared stance; `BootstrapJournalStanceTest` + `BootstrapBlankPlaceholderTest` pin the contract from both ends.

## Why
The daemon's published start-of-life contract (`src/main/resources/application.yml:39-44`, docs/02 §Durability, docs/17) says: blank = honest in-memory, set = append-only journal. The implementation read that config differently per room, so what a deployment *declared* and what the process *did* could diverge silently — the class of divergence this codebase refuses everywhere else (L11 fail-loud, no silent defaults).

Two concrete consequences were reachable through the actual bootstrap path:

1. **The placeholder expansion.** The stanza is `dir: ${CHORUX_LEDGER_DIR:}`, so an unset variable does NOT arrive as `null` — it arrives as the empty string. Any reader of that field that keys on null ("no journal configured") forms every room in memory while the deployment believes it configured durability. That is the "thread lost pre-commit" shape: no error, no write, nothing to replay on the next start.
2. **A per-room re-decision.** Deciding the stance inside `formOrJoin` means the decision is made N times per process and can only be observed after a room exists. Moving it to construction makes the stance a single value that either holds for the whole process or refuses at boot.

The teaching surfaces made this worse rather than better: the MCP `initialize` instructions told every connecting agent "The journal is mortal — a restart re-forms the room empty" (contradicted by `LedgerJournal` + `LedgerJournalTest` since the journal shipped, and already recorded as contested at `docs/15-law-status.md`), and `SWARM.md` carried the same tolerance. An agent that reads its contract and believes it will behave as if restart-survival is impossible even where it is configured.

## Acceptance
- **Fixed and green — `./gradlew test` → `TOTAL tests=192 failures=0 errors=0`** (two consecutive full `--rerun-tasks` runs, 191 before this card's new files, 192 after).
- **The regression guard bites (the falsifiable number):** with the stance removed (`journalDir` forced to `null`, i.e. the "configured directory silently ignored" shape) `BootstrapJournalStanceTest` fails **2 of 6** — `a resumed pod thread survives restart when the journal dir is configured` and `a configured directory the registry cannot use refuses the room, never a silent in-memory fall-back`. With the fix restored: **0 of 6**.
- **Restart survival proven at the registry layer, not the room layer:** `BootstrapJournalStanceTest.a resumed pod thread survives restart when the journal dir is configured` forms a room through `RoomRegistry` with a configured dir, says a line, constructs a **second** `RoomRegistry` over the same dir, and asserts the pre-restart say is present in the resumed pulse.
- **`src/main/kotlin/it/coining/chorux/room/RoomRegistry.kt:38-67`** — `resolveJournalDir`: blank returns `null` (declared in-memory), a non-blank value returns a `Path`, an unusable value refuses loud naming L11.
- **`src/main/kotlin/it/coining/chorux/room/RoomRegistry.kt:127`** — the single resolution; `journalFor` (`:130`) only branches on the already-decided value.
- **`src/main/kotlin/it/coining/chorux/surface/ConnectContract.kt:79`** — instructions now state the stance conditionally (configured = sealed history and chain head survive, presence is mortal; unconfigured = honest in-memory), so the contract cannot promise a mortality the deployment does not have.
- **`SWARM.md`** (Known tolerances) — the stale "journal is mortal" tolerance retired and replaced with the declared-stance wording.
- **Diagram provenance:** `docs/diagrams/bootstrap-journal-stance.puml` is dense and provenance-anchored (`RoomRegistry.kt` line refs, `application.yml`, `LedgerJournal.open`, `ChatRoom` replay), validated check-only: `java -jar plantuml.jar -checkonly` → `SYNTAX OK`; `18-release-pipeline.puml` (the card's routing surface) now points at it and also validates check-only.
- **`docs/15-law-status.md`** — the L10 row updated to the new resolution site and both test files; the `SWARM.md` tolerance row updated from "stale" to "retired by card 62eddfe5".
- **No internal identifiers (acceptance 2):** the diff contains no IPs, hostnames, cluster or pod names — `git diff | grep -Ei '<ipv4>|svc\.|cluster\.local|<internal domain>'` returns nothing but a false-positive substring hit on the word "internal" inside the phrase "refusing silent in-memory fallback". Public-tree law holds.
- **Acceptance 1 (merged green + wall receipt):** CI is the verdict and merge is the daemon's act; this PR carries the runtime verdict (192/192, bite-check 2→0). The independent wall entry is posted in group `chorux` with the same falsifiable number.
- **Acceptance 3 (status block refreshed):** this branch is a code PR from the public repo; the card's status block lives on the board, and the daemon owns that move. The delivered surface is written into this body: the stance is decided once, blank = declared in-memory, and restart survival is proven by test.

## Verification
- `GRADLE_USER_HOME=<tmp> ./gradlew test --rerun-tasks` — full suite, twice: `192 tests, 0 failures, 0 errors`.
- Focused: `./gradlew test --tests 'it.coining.chorux.room.Bootstrap*' --tests 'it.coining.chorux.room.LedgerJournalTest' --tests 'it.coining.chorux.surface.ConnectContractTest'` — green.
- Bite-check executed in both directions (described above), with the source restored and re-verified afterwards (`grep` confirmed `journalDir = resolveJournalDir(ledgerDir)` back in place before the final full run).
- Two competing explanations were killed while measuring, not asserted: (a) a first bite-check variant (`Path.of(...)` inline) **passed**, which is honest evidence the two shapes are functionally equivalent for a non-blank value — the discriminating axis is the blank/placeholder reading and the null-forced stance; (b) an intermediate, over-strict boot gate (requiring the directory to pre-exist) turned **21 tests red** in `NamespaceRegistryTest`/`NamespaceControllerTest`, which pass not-yet-created temp paths by design — that gate was removed, and directory creation + its loud refusal stay where they belong, in `LedgerJournal.open`.
- One full-suite run showed `RoomEventStreamTest > a retirement's WARN carries the dropped count` red; it passes in isolation and in both subsequent full runs. It is a log-appender test I did not touch — named here rather than silently retried away.

## Not verified here
- **The in-cluster deployment was not exercised.** No pod was restarted and no live daemon was redeployed against a configured `CHORUX_LEDGER_DIR`; the restart-survival proof is a two-`RoomRegistry` in-JVM replay at the registry layer, which is the layer that decides. Post-deploy confirmation of a real pod's resumed thread is NOT in this PR.
- **The deployed chart/values were not read** (they live outside the public tree). Whether each environment actually sets a distinct journal directory remains the open check docs/17 already names; this change makes the daemon's reading of that setting single and truthful, it does not set it.
- **Spring context wiring with a real placeholder expansion was not integration-tested** (no `@SpringBootTest` binding `CHORUX_LEDGER_DIR` through `application.yml`); `resolvedJournalDir` is unit-pinned on the `""`/`"   "`/path/unusable inputs that the expansion produces.
- **Rust clients (`ear/`, `bridge/`, `gateway/`) were not built or run** — untouched by this change.
- **Clojure reference trio not re-run in isolation** — it is inside the 192-test green run.
- CI itself was not reproduced locally; the pod has no Gradle user home, so the suite ran under a temporary `GRADLE_USER_HOME` with no `--offline` guarantees, and the CI runner's own steps (including `ci/security-scan.sh`) were not executed here.
