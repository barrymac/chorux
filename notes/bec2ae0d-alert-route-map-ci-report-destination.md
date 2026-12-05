VERDICT: SHIPPED — the red-build report destination is wired and pinned in both directions; the release-config control suite is green again (26 controls, every mutation firing)

[[card:bec2ae0d-592a-45d4-b15c-0937b4dd833c]]

## What

Restored the workflow control suite's structural spine and added the
report-destination rule the card asks for: `ci/release-config-control.sh`
gains `report_destination()`, and `ci/chatops-failure.sh` reads its endpoint
only as `$(printenv CHORUX_DEV_URL)`.

## Why

A red-build report is best-effort by contract — every path in
`ci/chatops-failure.sh` exits 0. That contract is only safe when the
destination is real, and the workflow text is the only place that fact can be
checked without a live red. Two silent shapes were unpinned:

- a **declaration nobody reads** — `CHORUX_DEV_URL: from_secret:
  CHORUX_DEV_URL` wired into `ci-chatops-failure`, the body reaching for a
  different name, so the value arrives and is ignored;
- a **read with no declaration behind it** — the endpoint gathered from a
  plain env var the runner must happen to hold.

Both leave the broadcast speaking into nowhere while the step log reads
clean. Separately, the branch head had lost `check_file` entirely: an
`advertise_rule` refactor replaced the function every rule lived in with a
helper nothing called, so 20 of the workflow's controls fired on nothing and
the suite reported `RELEASE-CONFIG FAIL — 20 violation(s) or silent
mutation(s)`. A control suite that cannot fail is decoration; it had to be
repaired before the new rule could mean anything.

## What changed

- `ci/release-config-control.sh`
  - restored `check_file` (the DAG shape, tag-only publication, the suite
    gate, the interpreter lists, the counter-mint guard, the kaniko rule —
    every assertion re-derived from the workflow text, as before);
  - new `text_after` / `scan_env` / `scan_command_text` / `execd_scripts` /
    `report_destination`, applied to `ci-chatops-failure CHORUX_DEV_URL`.
    The rule reads **both directions**: the step (or the `ci/*.sh` its
    `commands:` block execs) must *read* the endpoint as
    `$(printenv CHORUX_DEV_URL)` or `$CHORUX_DEV_URL`, and the step must
    *declare* `CHORUX_DEV_URL:` backed by `from_secret: CHORUX_DEV_URL`.
    An inlined `http(s)` literal beside the secret fails "only home". The
    VALUE is never named by the rule — it reads env-var NAMES only, so the
    secret stays the endpoint's only home (public-repo law);
  - five new mutations pin the rule: the declaration dropped, the secret
    rewritten under the declaration, the read replaced by a bare variable,
    the read reassembled by hand (`D=$(printf %s "$(printenv …)")`), and a
    literal inlined.
- `ci/chatops-failure.sh` — the endpoint is read as
  `$(printenv CHORUX_DEV_URL)` at the guard and at all four call sites; the
  `D=${CHORUX_DEV_URL:-}` helper variable is gone. A destination copied into
  a helper is one no reader (human or rule) can point at, and under a
  best-effort contract a wrong destination only ever shows up as a red
  nobody heard. An unset secret stays a NAMED skip in the step log.
- `.woodpecker.yml` — the `CHORUX_DEV_URL` declaration's comment now names
  the rule that keeps declaration and read in step (text only; the
  declaration itself is unchanged, and no endpoint appears anywhere).
- `docs/diagrams/alert-report-destination.puml` — the wiring, both
  directions, provenance-anchored to this card and to the transport-session
  contract it rides.
- `cards/bec2ae0d-…-alert-route-map-ci-report-destination.card.md` — the
  card file at `list: Review`.

## Verification

- `bash ci/release-config-control.sh` → `RELEASE-CONFIG OK — structure
  holds, every mutation fired, matcher fixtures green`; 26 controls, 0
  failures. Before the repair the same command on this branch printed
  `RELEASE-CONFIG FAIL — 20 violation(s) or silent mutation(s)`.
- Each of the five destination mutations prints `control OK … (fired: …)` —
  the rule can fail red, which is the only evidence it can pass honestly.
- `sh -n ci/chatops-failure.sh` → clean.
- `DRY_RUN=1 CHATOPS_GROUP=chorux CHATOPS_HANDLE=ci-chatops sh
  ci/chatops-failure.sh` → prints the say payload and the join/say request
  bodies, opens no session.
- `env -u CHORUX_DEV_URL … sh ci/chatops-failure.sh` → the named
  `::error::CHORUX_DEV_URL secret missing … the red did not reach the room`,
  exit 0.
- `bash ci/security-scan.sh <export-shaped tree with these files>` →
  `security-scan clean: no secret-shaped or private-address literals, no
  internal names`.
- Diagram enmeshment (the skill's `validate.py` analysis half): 9 nodes, 11
  edges, density 1.22, 1 component, 8 cross-package edges, 2 card UUIDs + 7
  code refs, provenance 1.0, 0 problems.

## Acceptance

- **Merged green + two-sided receipt.** The step-side verdict is the
  `verify` leg's own call: `RELEASE-CONFIG OK` (26/26 controls). The
  independent wall entry is produced by the *next red pipeline* — the
  `ci-chatops-failure` step landing the say in the room. It cannot be
  produced from a green worktree; what is delivered here is the rule and
  the read that make that landing checkable, plus the green control run.
  Evidence of the pre-fix defect: the branch head's
  `RELEASE-CONFIG FAIL — 20 violation(s)` line.
- **No internal IPs, hostnames, identifiers.** `ci/security-scan.sh` clean
  over the exported tree; the rule reads variable NAMES, never values, so
  the endpoint has no second home.
- **Status block refreshed.** See the card file's `## Status — delivered
  surface (2026-11-24)`.
