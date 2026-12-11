VERDICT: PARTIAL
[[card:f4e9a02c-3b81-4c5e-9a71-8d2f4b17c6a5]]

## What

The `image-build-push` kaniko leg is now log-bearing and no longer pushes
anonymously.

- **`ci/kaniko-run.sh` (new).** The publication body, lifted out of the
  workflow block so it can be read, run and mutated on its own. It opens with
  `set -euo pipefail` and re-points both streams through
  `exec > >(tee -a "$LOGPATH") 2>&1`, so the staging script's refusals, the
  release gate's verdict and the executor's own output all land in
  `.ci/kaniko.log` as they are produced. An `EXIT` trap prints a named
  `::error::kaniko leg ... exited N` marker, so a mid-body death leaves a
  stated cause instead of a log that simply stops.
- **The root cause it names.** The old body wrote `{"auths":{}}` as kaniko's
  docker config and pushed anonymously at a registry that is not anonymously
  writable. `REGISTRY_HOST`, `REGISTRY_USER` and `REGISTRY_PASSWORD` are now
  required with a named refusal for each one that is missing, a real
  `{"auths":{"<host>":{username,password}}}` config is written from them, and
  the password is `unset` immediately after the write (read back through
  `printenv`, never echoed) because this log is attached to a public release.
- **`.woodpecker.yml`.** Both publication legs delegate to that body:
  `bash ci/kaniko-run.sh chorux .ci/kaniko.log` and
  `bash ci/kaniko-run.sh paw .ci/kaniko-paw.log`. Separate log names, because
  two legs sharing the `.ci/` volume must not race on one file and hand the
  reporter the wrong body. No new dependency edges: the legs still depend on
  `release-verify`, still run on `tag` events only, and `ci-failure-report`
  still must not depend on them.
- **`ci/release-config-control.sh`.** The config laws can now see through the
  indirection. `BODY_SCRIPTS` registers the step bodies; `repo_root_of`
  locates the tree holding `ci/` for either a workflow mutation or a `ci/`
  script mutation and `companions_of` resolves bodies from there (before this,
  it glued `ci/` onto a path that already ended in `ci/`, resolved to
  `<dir>/ci/ci/...`, found nothing, and every companion rule passed
  silently); `scan_script_builds` counts executor invocations inside a body;
  a registered body must parse under the interpreter its shebang names; and
  `mutate_expect` takes an optional `workflow` / `script` / `script:<path>`
  target and judges each mutation on a temp copy of the whole `ci/` tree.

## Why

The leg went red on version-bumped release runs with nothing to read. At
`0.0.8-SNAPSHOT` the pipeline was green and the registry carried the run's
sha tag; after the bump to `0.0.11-SNAPSHOT` every pipeline went red while
every log-bearing step stayed green and the registry held neither `0.0.11`
nor the run's sha tag. The one leg that could fail in silence was the one leg
nobody could read: its body ran as a trailing shell command with no tee, so
its output died with the pod and `ci-failure-report` - which mirrors
`.ci/*.log` onto the release as `*-failure.log` - had no file named after this
leg to attach.

Instrument first, then fix what the log names. Both landed here, and the
instrumentation is what makes the credential fix provable: the next failure
arrives as an attached file instead of a bare red X.

## Acceptance

Card done-criterion: the leg is green on a version-bumped release run AND its
failures are never log-less, with two receipts - a pipeline run carrying
`chorux:$VERSION` in the registry tags, and a deliberate-failure probe
producing an attached kaniko log.

Neither receipt is obtainable from this work container. No cluster, registry
or TAG run is reachable here, so the criterion cannot be closed in this
session; the code that makes both receipts possible is complete and green at
every gate that can be exercised locally. Hence PARTIAL, not SHIPPED.

## Verification

- `bash -n` clean on `ci/kaniko-run.sh` and `ci/release-config-control.sh`.
- `bash ci/release-config-control.sh` exits 0:
  `RELEASE-CONFIG OK - structure holds, every mutation fired, matcher
  fixtures green`, with **26 `control OK` and 0 `FAIL`**. The sweep began at
  20 silent mutations; every one now fires.
- The last red probe was a real harness bug, found by tracing rather than
  guessing: `mutate_expect` shifted `script` and `script:<path>` off the
  argument list but never shifted the bare `workflow` target word, so
  `"$@" "$tmp"` tried to execute a command literally named `workflow`
  (rc=127, hidden by `2>/dev/null`), the mutation never landed, and the rule
  was judged against an unmutated file. Adding `workflow) shift ;;` to the
  same `case` turned it green - the rule itself was never dead.
- Rule probes run directly against hand-made mutants reproduce the same
  violations independently of the harness, so the 26 passes are not vacuous
  greps.
- `.woodpecker.yml` carries no dollar-brace sequence.
- `ci/security-scan.sh` over this change's files (`ci/*.sh`, `.woodpecker.yml`,
  these notes, the PR body) reports `security-scan clean`. A scan of the repo
  root exits 1 with three hits, all in `AGENTS.md` - the harness firmware the
  daemon materializes into the worktree, untouched by this change.

## Not verified here

- The live TAG pipeline, the actual registry push, and an end-to-end attached
  `kaniko-failure.log` asset. No cluster, registry or tag run was reachable
  from the work container, so both card receipts remain open until the next
  TAG pipeline runs against this branch.
- That the two registry secrets exist on the repo with a `tag` event mask.
  The leg now fails loudly and by name if either is absent - a deliberate
  fail-loud, so a missing secret blocks publication instead of degrading it
  silently, but it means the first tag run is also the first proof the secrets
  are wired.
- Image-leg behaviour on the paw path beyond the script being invoked with the
  same body and its own log name.
