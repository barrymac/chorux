#!/bin/bash
# ci/release-gate.sh — the release legs refuse a tree that is not the exact
# commit being released, and refuse a version they cannot resolve exactly.
#
# WHY THIS EXISTS: tag-release used to tag bare HEAD and release-assets used
# to look up/create a release for whatever version build.gradle.kts said, both
# with no assertion that the tree they were releasing is $CI_COMMIT_SHA. A
# checkout that drifts (a stale workspace volume, a second push racing the
# first, a hand re-run from the wrong ref) then publishes a tag or a release
# that no test ever passed on.
#
# Two callers, one rule: the push pipeline's tag-release AND the tag
# pipeline's image publication (image-build-push) both gate the same way —
# whichever leg touches the forge, the tree it publishes is the commit this
# pipeline is for. On tag events the forge may hand the pipeline the annotated
# tag object's id; the gate peels it, so the exactness check holds for both
# spellings.
#
# Usage:
#   bash ci/release-gate.sh <repo-dir>      gate that checkout; exit 0 = safe
#   bash ci/release-gate.sh --controls      self-judging fixtures; exit 2 if
#                                           any control misbehaves
#
# Exit: 0 gated clean — release may proceed
#       1 refusal — a checksummed fact disagreeing (drift / unresolvable)
#       2 bad invocation or a failed self-control
#
# Environment (required, never defaulted — fail-loud doctrine):
#   CI_COMMIT_SHA   the commit this pipeline is FOR
# Optional:
#   GITHUB_ACTIONS   unused here; the log lines stay plain for both forges
#
# No `set -e` on purpose (ci/security-scan.sh precedent): every failure is
# accumulated and reported by the script's own status, so a caller can never
# mistake a mid-script abort for a clean gate.

ROOT=""
SELF="$0"
RC=0
sha_ok=0
version=""

fail() {
  echo "::error::release-gate: $*"
  RC=1
}

resolve_version() {
  local repo="$1" raw
  raw=$(grep -E '^version = "' "$repo/build.gradle.kts" 2>/dev/null | head -1 | sed -E 's/.*"([^"]+)".*/\1/')
  if [ -z "$raw" ]; then
    echo "::error::release-gate: could not parse version from build.gradle.kts"
    return 1
  fi
  version=$(printf '%s' "$raw" | sed 's/-SNAPSHOT$//')
  if [ -z "$version" ]; then
    echo "::error::release-gate: empty version after snapshot strip"
    return 1
  fi
  case "$version" in
    *[!0-9.]* | ..* | .* | *.)
      echo "::error::release-gate: version '$version' is not a dotted numeric release (a tag cannot carry it)"
      return 1
      ;;
  esac
  set -- $(printf '%s' "$version" | tr '.' ' ')
  if [ "$#" -ne 3 ]; then
    echo "::error::release-gate: version '$version' is not MAJOR.MINOR.PATCH"
    return 1
  fi
  return 0
}

gate() {
  local repo="$1" head dirty
  if [ -z "$repo" ] || [ ! -d "$repo" ]; then
    echo "::error::release-gate: no repo dir given (usage: release-gate.sh <repo-dir>)"
    RC=2
    return
  fi
  if [ -z "$(printenv CI_COMMIT_SHA)" ]; then
    echo "::error::release-gate: CI_COMMIT_SHA is unset — refusing to release a tree with no commit identity"
    RC=1
    return
  fi
  if ! head=$(git -C "$repo" rev-parse --verify 'HEAD^{commit}' 2>/dev/null); then
    echo "::error::release-gate: $repo has no readable HEAD commit — refusing"
    RC=1
    return
  fi

  want=$(printenv CI_COMMIT_SHA)
  if [ "$head" = "$want" ]; then
    sha_ok=1
    echo "release-gate: HEAD == CI_COMMIT_SHA ($head)"
  elif target=$(git -C "$repo" rev-parse --verify "$want^{commit}" 2>/dev/null) && [ "$head" = "$target" ]; then
    # A tag-event pipeline may carry the annotated tag OBJECT's id instead
    # of the commit's: peel it and compare commit-to-commit. Same exactness
    # — the checkout must still BE the commit this pipeline is for.
    sha_ok=1
    echo "release-gate: HEAD == CI_COMMIT_SHA ($head, via tag object $want)"
  else
    fail "checkout drift: HEAD is $head but this pipeline is for $want — refusing to tag/release a tree no test passed on"
  fi

  dirty=$(git -C "$repo" status --porcelain --untracked-files=no 2>/dev/null)
  if [ -n "$dirty" ]; then
    fail "checkout is dirty — tracked files differ from $head (release would ship edits no test saw)"
  fi

  resolve_version "$repo" || RC=1

  if [ "$RC" -eq 0 ]; then
    echo "release-gate: OK — releasing v$version at $head"
  fi
  return
}

controls() {
  local bad=0 tmp rc

  # Each fixture scopes CI_COMMIT_SHA in a subshell, so its verdict cannot be
  # written to a variable from inside one — the subshell reports by exit
  # status and THIS shell accumulates it. `expect` therefore stays a plain
  # pass/fail in the child; `note` runs in the parent and counts the misses.
  expect() {
    local want="$1" label="$2" rc=0
    shift 2
    "$@" >/dev/null 2>&1 || rc=$?
    if [ "$rc" -eq "$want" ]; then
      echo "control OK   $label (exit $rc)"
      return 0
    fi
    echo "::error::control FAILED $label — wanted exit $want, got $rc"
    return 1
  }

  # A control that only checks an exit code can be satisfied by the WRONG
  # refusal — the unset-SHA fixture would "pass" on any other exit-1 path.
  # These assert the reason, so a mutant that removes one check cannot be
  # rescued by a different one firing instead.
  expect_reason() {
    local want="$1" label="$2" reason="$3" out rc=0
    shift 3
    out=$("$@" 2>&1) || rc=$?
    if [ "$rc" -ne "$want" ]; then
      echo "::error::control FAILED $label — wanted exit $want, got $rc"
      return 1
    fi
    case "$out" in
      *"$reason"*)
        echo "control OK   $label (exit $rc, refused for the right reason)"
        return 0
        ;;
    esac
    echo "::error::control FAILED $label — exit $rc but not for reason '$reason'"
    return 1
  }

  note() {
    bad=$(( bad + 1 ))
  }

  run_gate() {
    bash "$SELF" "$1"
  }

  # Two fixtures with identical content would hash to the SAME commit, so the
  # drift control would silently compare a commit with itself. The directory
  # name is committed as content to keep every fixture a distinct commit.
  mkrepo() {
    local dir="$1" ver="$2"
    mkdir -p "$dir"
    printf 'plugins {}\n\nversion = "%s"\n// fixture: %s\n' "$ver" "$(basename "$dir")" > "$dir/build.gradle.kts"
    git -C "$dir" init -q
    git -C "$dir" -c user.name=control -c user.email=control@invalid add build.gradle.kts
    git -C "$dir" -c user.name=control -c user.email=control@invalid commit -qm "control"
  }

  tmp=$(mktemp -d) || { echo "::error::controls: mktemp failed"; return 2; }

  mkrepo "$tmp/exact" 1.2.3
  CI_COMMIT_SHA=$(git -C "$tmp/exact" rev-parse HEAD) expect 0 "exact-SHA checkout passes" run_gate "$tmp/exact" || note

  mkrepo "$tmp/drift" 1.2.3
  # a DIFFERENT real commit: no assertion can be satisfied by a typo
  CI_COMMIT_SHA=$(git -C "$tmp/exact" rev-parse HEAD) expect_reason 1 "wrong-commit checkout is refused" "checkout drift" run_gate "$tmp/drift" || note

  CI_COMMIT_SHA= expect_reason 1 "unset CI_COMMIT_SHA is refused" "CI_COMMIT_SHA is unset" run_gate "$tmp/drift" || note

  mkrepo "$tmp/dirty" 1.2.3
  printf 'tampered\n' >> "$tmp/dirty/build.gradle.kts"
  CI_COMMIT_SHA=$(git -C "$tmp/dirty" rev-parse HEAD) expect_reason 1 "dirty tree is refused" "checkout is dirty" run_gate "$tmp/dirty" || note

  mkrepo "$tmp/badver" 1.2.3-SNAPSHOT
  CI_COMMIT_SHA=$(git -C "$tmp/badver" rev-parse HEAD) expect 0 "SNAPSHOT strips to a shippable version" run_gate "$tmp/badver" || note

  mkrepo "$tmp/weird" "1.2.x"
  CI_COMMIT_SHA=$(git -C "$tmp/weird" rev-parse HEAD) expect_reason 1 "non-numeric version is refused" "not a dotted numeric" run_gate "$tmp/weird" || note

  expect 2 "missing repo dir is a bad invocation" run_gate "" || note

  rm -rf "$tmp"
  if [ "$bad" -ne 0 ]; then
    echo "::error::release-gate controls failed — the gate itself is not trustworthy"
    return 2
  fi
  echo "release-gate: all controls behaved"
  return 0
}

case "$1" in
  --controls)
    controls
    exit "$?"
    ;;
  "")
    echo "::error::release-gate: no repo dir given (usage: release-gate.sh <repo-dir> | --controls)"
    exit 2
    ;;
  *)
    ROOT="$1"
    gate "$ROOT"
    exit "$RC"
    ;;
esac
