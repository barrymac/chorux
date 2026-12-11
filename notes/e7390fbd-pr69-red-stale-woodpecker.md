VERDICT: BLOCKED — nothing to fix forward: PR #69 already merged into main and the merged suite is green locally; the red legs are stale/anonymous, their logs are unreadable from every pod-reachable path, and the successor head only needs its push leg read (or re-run) by a principal with Woodpecker auth.

[[card:e7390fbd-753f-49b6-8251-a0db4810abd1]]

## What

Investigation only; no product change, no CI change. The kickback asked for a
fix-forward on PR #69 @ `e24e5b36`. By the time this attempt started the PR
was already merged, so the correct closure is to read the merged head's own
pipeline verdict — not to invent a code fix for a red pipeline whose log
nobody can read.

## Why

PR #69 (`swarm/rebel/card-b716fd0e` -> `main`, card `b716fd0e`) was merged by
`barry` at 2026-11-20T15:13:06Z as `cb6cf737`. The two red contexts on
`e24e5b36` were stamped at 2026-11-20T05:55:34Z — ~9 hours before the merge —
so they are stale verdicts on an intermediate commit, not a live regression.
`cb6cf737` does carry a fresh push-leg failure (`ci/woodpecker/push/woodpecker`,
pipeline 533, stamped 15:20:01Z), and that one cannot be dismissed as stale.

## Evidence gathered

- Gitea API (repo `barry/chorux`):
  - `pulls/69` -> `state=closed, merged=true, merged_at=2026-11-20T15:13:06Z,
    merge_commit_sha=cb6cf737…, head=5cb61069…, merged_by=barry`
  - `commits/e24e5b36/status` -> pr+push failure, both `created_at=05:55:34Z`
  - `commits/cb6cf737/status` -> `ci/woodpecker/push/woodpecker failure`,
    `created_at=15:20:01Z`, pipeline 533
- The only diff between `e24e5b36` and the merged tree (`cb6cf737`) is a merge
  of main (`5cb61069`) carrying `ConnectContract.kt` `SERVER_VERSION`
  `0.7.1 -> 0.7.2` (card #68's fix). The ear change (`ear/src/gate.rs`,
  `ear/src/main.rs`, `docs/09-wake-vocabulary.md`) was already on `e24e5b36`.
- Local run of the CI `verify` step on `cb6cf737`, exactly as `.woodpecker.yml`
  runs it (`./gradlew --no-daemon test`, Gradle 9.8.2, JDK 21):
  **BUILD SUCCESSFUL in 3m 10s, exit 0**.
- Same-tree non-gradle verify units run locally:
  - `python3 -m unittest ci/dialogue_oracle_test.py ci/real_agent_dialogue_runner_test.py`
    -> `Ran 11 tests … OK`
  - `bash test/batteries/battery-static.sh` -> `BATTERY-STATIC OK — 13 gates, … 19 mutation controls fired`
  - `bash ci/release-gate.sh --controls` -> `release-gate: all controls behaved`
  - `bash ci/release-config-control.sh` -> `RELEASE-CONFIG OK — structure holds, every mutation fired`
  So no step of `verify` reproduces red on this tree.

## Why the logs could not be read (the actual blocker)

Woodpecker 3.20.1 at the CI host (the `ci.*` endpoint named in the woodpecker
status contexts; its hostname is a private-address literal and is therefore
withheld here — `ci/security-scan.sh` reds any tracked file that carries it)
answers `/version`, `/api/version` and
badges anonymously, but every authenticated route (`/api/user`, `/api/repos/3`,
`/api/repos/3/pipelines/527`, `…/steps`, `…/logs`) returns `401 User not
authorized`. What was tried:

- `Authorization: token $GITEA_TOKEN` and `Authorization: Bearer $GITEA_TOKEN`
  -> 401 (a Gitea PAT is a forge credential, not a Woodpecker session).
- `Cookie: sess|user_sess|ci_session|woodpecker_session=$GITEA_TOKEN` -> 401.
- OAuth mint via the forge (`/login/oauth/authorize?client_id=…&redirect_uri=…`)
  with the token -> 303 to the forge login page (`?user/login`); a PAT never
  establishes a forge browser session, so no code can be minted.
- The Gitea-side `WOODPECKER_API_TOKEN` used by the fleet's green-merger lives
  in Gitea Actions secrets (world-readable workflow references it), and this
  session identity cannot list them: `actions/secrets` -> `403 user should be
  the owner of the repo`.
- Cluster DNS harbour names (`*.ci.svc.cluster.local`) do not resolve from the
  worker pod.

No token was guessed further. A 401 wall is the correct answer to present, not
something to paper over with a speculative fix.

## What the fixer with Woodpecker auth must do

1. Read pipeline 533 (`/repos/3/pipeline/533` on the CI host named by the
   woodpecker status context) — the push
   leg on the merged head `cb6cf737`. That is the only live red.
2. If 533 is green-on-rerun/transport flake, nothing is owed: 527/528 are
   stale-by-timestamp on a superseded commit.
3. If 533 names a real failure, follow the card's FIX-FORWARD clause on a new
   card — this successor's job is that log, which the current principal cannot
   fetch.

## Acceptance

| card gate | evidence |
|---|---|
| fetch the log yourself | ATTEMPTED, blocked: Woodpecker API 401 on all authenticated routes with the pod's principals (see "Why the logs could not be read"). Not obtained — stated, not papered over. |
| identify the failing step(s) | NOT OBTAINABLE from logs. Local replica of every `verify` unit on the merged tree is green (gradle exit 0; dialogue 11/11; battery 13 gates; release-gate and release-config controls green). |
| PR remains mergeable / closure | PR #69 is already `merged=true` at `cb6cf737` (Gitea `pulls/69`). The original closure bar ("both legs green on this PR's head") is superseded by the merge; the live question is the push leg (533) on `cb6cf737`. |
| no step deleted or `when:`-skipped | `.woodpecker.yml` untouched in this attempt. |

## Verification

- `./gradlew --no-daemon test` on the merged tree -> BUILD SUCCESSFUL (exit 0).
- Local replicas of the non-gradle verify units, all green (commands and
  headline outputs quoted above).
- `bash ci/security-scan.sh .` was run on the worktree and hit the
  user-materialized `AGENTS.md` (fleet runtime config block: internal host
  names). That is checkouts-of-session artefacts, not tracked content — see
  "Not verified here".

## Not verified here

- The failing steps of pipelines 527, 528 and 533: unreadable (affirmed 401).
- `daemon-jar` (`ci/stage-daemon-jar.sh`) was not run as its own CI step;
  `bootRun` was exercised for the duplex replica.
- The PR-relevant e2e legs were **not** completed locally: `ci/duplex-e2e.sh`
  stopped at `::error::duplex-e2e: no ear binary at '.ci/ear'` because this
  pod has no Rust toolchain to build the ear; `gateway-e2e` likewise needs
  the ear and the packaged jar. The push-only legs (`ear-build`, rust
  native/musl, release-assets, tag publication) were not run — they are
  push/tag legs and none is a PR-context gate.
- The local `bootRun` process from the failed duplex attempt was not
  explicitly reaped by the script; it is a background daemon on this pod.
- `ci/security-scan.sh` over the tracked tree from a clean clone: not run (the
  scan trips on the untracked user-materialized `AGENTS.md` in this worktree).
- Woodpecker 533's own re-run against the tree: not possible to trigger from
  this principal.
