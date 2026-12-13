#!/bin/bash
# ci/release-config-control.sh — the workflow's own release protections, tested.
#
# .woodpecker.yml makes structural promises: image publication runs ONLY in
# tag pipelines (each published image in its own step — a step is a container,
# and kaniko destroys its own root filesystem), the tag pipeline runs the
# full test suite (release-verify) BEFORE any publication step — every
# publication step depends on the suite leg, so a red suite fails the
# release before an image is pushed (card d49a29ee) — the tag and the
# release assets wait for verify, no concurrency group exists (none can
# deliver what it would claim), and no failure path mints a release. A
# promise in comments is not a control:
# this script re-derives every one from the workflow text, then MUTATES
# each protection back to its broken shape and asserts the rule fires —
# a control that cannot fail red is decoration.
#
# The cancellation behavior itself is engine semantics, encoded here as the
# engine's actual rule (new pipeline cancels an active one only when the
# new event is in the cancel-event list AND both share the event and, for
# pushes, the branch — queueing settings are never consulted): the fixtures
# pin WHY publication must live on tag events.
#
# The interpreter rule is the same shape: a step body runs under `bash` (or
# its shebang declares bash), so the image that runs it must SHIP bash. The
# list of bash-bearing images below is not documentation — it is maintained
# by probe_image_interpreter(), which starts each image and asks it. An
# unlisted image is a violation, never a presumed-good one.
#
# Usage: ci/release-config-control.sh [workflow-file] [--probe-images]
#   (exit 0 = all green; --probe-images also runs every image the workflow
#   uses and confirms the interpreter list agrees with reality — needs a
#   container engine, and it is usually not the engine that runs CI)

set -u
here="$(cd "$(dirname "$0")" && pwd)"
WORKFLOW=""
PROBE_IMAGES=0
for arg in "$@"; do
  case "$arg" in
    --probe-images) PROBE_IMAGES=1 ;;
    -*) echo "FAIL unknown option: $arg"; exit 2 ;;
    *) WORKFLOW="$arg" ;;
  esac
done
WORKFLOW="${WORKFLOW:-$here/../.woodpecker.yml}"
FAILED=0

fail() {
  echo "FAIL $*"
  FAILED=$((FAILED + 1))
}

[ -r "$WORKFLOW" ] || { echo "FAIL workflow file unreadable: $WORKFLOW"; exit 1; }

# scan_steps <file> → TSV: step<TAB>events(NOWHEN if no when block)<TAB>depends(NONE if absent)
scan_steps() {
  awk '
    /^steps:/ { insteps = 1; next }
    insteps && /^  [A-Za-z0-9_-]+:$/ {
      if (cur != "") print cur "\t" whev "\t" indep
      cur = $0; sub(/^  /, "", cur); sub(/:$/, "", cur)
      whev = "NOWHEN"; indep = "NONE"; inwhen = 0
      next
    }
    insteps && cur != "" {
      if ($0 ~ /^    when:$/) { inwhen = 1; if (whev == "NOWHEN") whev = ""; next }
      if (inwhen && $0 ~ /^      - event:/) {
        ev = $0; sub(/^      - event:[ \t]*/, "", ev)
        gsub(/[][]/, "", ev); gsub(/ /, "", ev)
        whev = (whev == "" ? ev : whev "," ev)
        next
      }
      if ($0 ~ /^    depends_on:/) {
        d = $0; sub(/^    depends_on:[ \t]*/, "", d)
        gsub(/[][]/, "", d); gsub(/ /, "", d)
        indep = d; inwhen = 0; next
      }
      if ($0 ~ /^    [^ #]/) inwhen = 0
    }
    END { if (cur != "") print cur "\t" whev "\t" indep }
  ' "$1"
}

# publication steps' body script (card f4e9a02c). The step block keeps its
# own POSIX-sh shape, but the whole body — the staging call, the gate, the
# executor invocation — now runs from here, so the interpreter and
# fetch-source rules must read it. A file that is not the workflow (a
# mutation copy) resolves its companion by its own directory, so a mutation
# can be aimed at either and the rule still fires.
# BODY_SCRIPTS: the bodies a step hands its work to, named relative to the
# workflow's directory. A mutation targeting `script` picks the first by the
# step it names; a mutation against the workflow is judged with every one of
# them beside it, because check_file follows a block into the script it execs.
BODY_SCRIPTS="ci/kaniko-run.sh ci/kaniko-paw.sh ci/chatops-failure.sh"

# repo_root_of <file> → the directory that holds ci/, given either the
# workflow at the repo root or a script inside ci/ itself (a mutation copy
# under a temp dir). A companion name is relative to that root, never to the
# file, so the same names resolve whichever of the two is being checked.
repo_root_of() {
  local d; d="$(dirname "$1")"
  if [ -d "$d/ci" ]; then printf '%s\n' "$d"; else printf '%s\n' "$(dirname "$d")"; fi
}

companions_of() {
  local f="$1" s root; root="$(repo_root_of "$f")"
  for s in $BODY_SCRIPTS; do
    [ -f "$root/$s" ] && printf '%s\n' "$root/$s"
  done
  return 0
}

# scan_fetch_sources <file> → one line per image fetched over the registry
# API (`<repo> <tag>` arguments to a staging call), rendered as repo:tag —
# the image is consumed without ever being a step `image:`, so scan_images
# cannot see it and its interpreter facts would go unproven.
scan_fetch_sources() {
  awk '
    /^[ \t]*#/ { next }
    /kaniko-stage\.sh [^ ]+ [^ ]+/ {
      for (i = 1; i <= NF; i++) {
        if ($i !~ /kaniko-stage\.sh$/) continue
        repo = $(i + 1); tag = $(i + 2)
        gsub(/["'"'"']/, "", repo); gsub(/["'"'"']/, "", tag)
        if (repo != "" && tag != "" && repo !~ /[()[]/) print repo ":" tag
        break
      }
    }
  ' "$1"
}

# scan_images <file> → TSV: step<TAB>image
scan_images() {
  awk '
    /^steps:/ { insteps = 1; next }
    insteps && /^  [A-Za-z0-9_-]+:$/ {
      cur = $0; sub(/^  /, "", cur); sub(/:$/, "", cur); img = ""; next
    }
    insteps && cur != "" && /^    image:/ {
      img = $0; sub(/^    image:[ \t]*/, "", img); gsub(/["'\'' ]/, "", img)
      print cur "\t" img; cur = ""; next
    }
    insteps && /^[^ ]/ { insteps = 0 }
  ' "$1"
}

# scan_commands <file> → step<TAB>0|1 (does any command word run bash?)
# A command word that starts with `bash` (bash / bash -c / bash ci/x.sh)
# counts, and so does a word spelled `<dir>/bash` with a variable prefix
# ("$SHELL_TMP/bash"); a shebang line inside the block declares the same
# thing. `git` subcommands and argument words are not command words, so a
# `sed -i 's/x/bash/'` never trips it. Heredoc bodies are skipped: their
# text executes nothing.
scan_commands() {
  awk '
    /^steps:/ { insteps = 1; next }
    insteps && /^  [A-Za-z0-9_-]+:$/ {
      if (cur != "") print cur "\t" uses
      cur = $0; sub(/^  /, "", cur); sub(/:$/, "", cur); uses = 0; incmds = 0; hd = ""
      next
    }
    insteps && cur != "" && /^    commands:/ { incmds = 1; next }
    !incmds { next }
    hd != "" {
      if ($0 substr(hd, 2) ~ /^[ \t]*/) incmds = 0
      next
    }
    {
      if ($0 ~ /<</) { hd = $0; sub(/.*<</, "", hd); gsub(/[^A-Za-z0-9_]/, "", hd); gsub(/[<\|]/, "", hd) }
      if ($0 ~ /^[ \t]*#!/ && $0 ~ /(^|[^A-Za-z0-9_])bash([^A-Za-z0-9_]|$)/) uses = 1
      n = split($0, w, /[ \t]+/)
      for (i = 1; i <= n; i++) {
        t = w[i]
        if (t == "") continue
        gsub(/^["'\''`(]+/, "", t)
        if (t ~ /(^|\/)bash(-[A-Za-z0-9.]+)?$/) uses = 1
      }
    }
    END { if (cur != "") print cur "\t" uses }
  ' "$1"
}

# Images probed on 2026-11-16 with `command -v bash`: the ones listed have
# bash, the ones in the second list are the Alpine/busybox bases that do
# not (their `/bin/sh` is ash, which refuses `set -o pipefail` and every
# other bashism these step bodies use). Both lists exist so the rule is not
# a rubber stamp: the negative list is what makes this rule fail on the
# regression that shipped, and run_image_probe() keeps both honest.
BASH_IMAGES=" gradle:9-jdk21 rust:1-bullseye node:22-bookworm alpine/k8s:1.31.4 "
NO_BASH_IMAGES=" alpine:3.20 alpine/git:2.45.2 alpine/git:2.47.1 gcr.io/kaniko-project/executor:v1.23.2-debug "
# Images a step fetches over the registry API instead of running as its own
# `image:` (see scan_fetch_sources). A fetched image is probe-tested like any
# other: its interpreter facts are exactly what the body relies on when it
# stages a binary out of it, so an unproven claim about them is how a step
# ends up executing a path the image never had.
FETCHED_IMAGES=" gcr.io/kaniko-project/executor:v1.23.2-debug "

check_interpreters() {
  local f="$1" step img uses have l
  declare -A uses_of img_of
  while IFS=$'\t' read -r step uses; do uses_of["$step"]="$uses"; done < <(scan_commands "$f")
  while IFS=$'\t' read -r step img; do
    img_of["$step"]="$img"
    l=" $(echo "$BASH_IMAGES" | sed 's/^ *//; s/ *$//') "
    case "$l" in *" $img "*) have="yes" ;; *) have="no" ;; esac
    # Pre-baked repo CI images built from Dockerfile.ci / Dockerfile.ci-jvm
    # (Debian-based rust:1-bullseye and gradle:9-jdk21) always ship bash,
    # regardless of which private registry hosts them (public-repo law: no
    # internal registry hostname is hardcoded in this script).
    case "$img" in
      */chorux-ci:rust-bullseye-*|*/chorux-ci:jdk21-gradle-*) have="yes" ;;
    esac
    case " $(echo "$NO_BASH_IMAGES" | sed 's/^ *//; s/ *$//') " in
      *" $img "*) [ "$have" = "no" ] || fail "image lists contradict: $img is in BOTH the bash and the no-bash list" ;;
    esac
    if [ "${uses_of[$step]:-0}" = "1" ] && [ "$have" = "no" ]; then
      case " $NO_BASH_IMAGES " in
        *" $img "*)
          fail "$step runs bash but its image ($img) ships no bash — the step body dies '/bin/sh: bash: not found' before its first assertion" ;;
        *)
          fail "$step runs bash but its image ($img) is not in the bash-image list — add it to BASH_IMAGES only after proving it ships bash" ;;
      esac
    fi
  done < <(scan_images "$f")
  # every step must be seen with an image; a step whose image line the
  # scans cannot read would otherwise be exempt from the rule entirely
  while IFS=$'\t' read -r step uses; do
    [ -n "${img_of[$step]:-}" ] || fail "step $step has no readable image — the interpreter rule cannot judge it"
  done < <(scan_commands "$f")
  # a fetched image is registered too: an unregistered one means its
  # interpreter facts were never proven, and no step may depend on those
  local stage
  stage="$(repo_root_of "$f")/ci/kaniko-stage.sh"
  while IFS= read -r ref; do
    [ -n "$ref" ] || continue
    case " $FETCHED_IMAGES " in
      *" $ref "*) ;;
      *) fail "step fetches $ref over the registry API but it is not in FETCHED_IMAGES — register it so its interpreter facts stay probe-tested" ;;
    esac
  done < <(scan_fetch_sources "$f"; companions_of "$f" | while IFS= read -r c; do scan_fetch_sources "$c"; done)

  # The engine pipes each commands block through the step image's /bin/sh
  # (`... | /bin/sh -e`) — dash in a Debian-based image. A bash-only construct
  # parses and dies at run time, taking every later command with it, so the
  # block itself must be POSIX and bash-specific work belongs in a script.
  # The script a block hands its body to runs under bash by construction
  # (the block invokes `bash <script>`) and is declared in BODY_SCRIPTS, so it
  # is checked for the same class of defect the other way: a body script must
  # be bash syntax and must not be routed back through sh.
  local block dash
  dash=sh; command -v dash >/dev/null 2>&1 && dash=dash
  while IFS= read -r -d $'\036' block; do
    [ -n "$block" ] || continue
    if printf '%s\n' "$block" | grep -qE 'trap[^#]*\bRETURN\b|\[\[ |<<<'; then
      fail "a bash-only construct runs under /bin/sh in a step block — dash has no RETURN trap, [[ ]] or herestrings; move it into a script invoked with bash"
    fi
    printf '%s\n' "$block" | "$dash" -n 2>/dev/null || fail "a step block is not valid POSIX sh — the engine runs it under the image's /bin/sh, not bash"
    # a block that invokes a registered body script must do it with bash
    local c
    for c in $BODY_SCRIPTS; do
      printf '%s\n' "$block" | grep -q " $c " || continue
      printf '%s\n' "$block" | grep -qE "^[[:space:]]*bash $c " \
        || fail "a step block invokes $c without bash — the body script uses bash (process substitution, pipefail) and dies under the image's /bin/sh"
    done
  done < <(python3 -c 'import sys,yaml
for step in yaml.safe_load(open(sys.argv[1]))["steps"].values():
    for c in step.get("commands", []):
        sys.stdout.write(c.replace("\x1f","")+"\x1e")' "$f")

  # every registered body script parses, and carries the failure policy its
  # interpreter implies: a bash body opens with `set -euo pipefail`, a POSIX
  # sh body cannot carry a pipefail and is best-effort by contract instead
  local bs
  for bs in $(companions_of "$f"); do
    if head -n 1 "$bs" | grep -q 'bash'; then
      bash -n "$bs" 2>/dev/null || fail "$bs does not parse under bash — it is the body the publication step runs"
      grep -qE '^set -euo pipefail' "$bs" || fail "$bs does not open with set -euo pipefail — a body that dies mid-way must not keep running"
    else
      sh -n "$bs" 2>/dev/null || fail "$bs does not parse under POSIX sh — its shebang is not bash"
    fi
  done
}

# probe_image_interpreter <image> → 0 = has bash, 1 = does not, 2 = no engine
probe_image_interpreter() {
  local img="$1" out
  command -v docker >/dev/null 2>&1 || return 2
  out=$(docker run --rm --entrypoint bash "$img" -c 'printf %s "$BASH_VERSION"' 2>&1)
  case "$out" in
    *"executable file not found in"*) return 1 ;;
    [0-9]*.[0-9]*) return 0 ;;
    *) return 2 ;;
  esac
}

# run_image_probe <file> — the live half: the interpreter list above must
# agree with the images themselves. Needs a container engine; exits 2 with
# the truth, never a silent skip, when one is missing.
run_image_probe() {
  local f="$1" step img want got probed=" "
  command -v docker >/dev/null 2>&1 || { echo "PROBE-UNAVAILABLE no container engine on this host"; return 2; }
  while IFS=$'\t' read -r step img; do
    case " $probed " in *" $img "*) continue ;; esac
    probed="$probed$img "
    case " $NO_BASH_IMAGES " in *" $img "*) want="no" ;; *) want="yes" ;; esac
    probe_image_interpreter "$img"; got_rc=$?
    [ "$got_rc" -eq 2 ] && { echo "PROBE-ERROR $img — the engine could not answer (not a verdict)"; FAILED=$((FAILED + 1)); continue; }
    [ "$got_rc" -eq 0 ] && got="yes" || got="no"
    if [ "$got" = "$want" ]; then
      echo "probe OK     $img ships bash=$got (the list agrees)"
    else
      fail "PROBE $img ships bash=$got but the list says $want — fix BASH_IMAGES/NO_BASH_IMAGES"
    fi
  done < <(scan_images "$f")
  local ref
  while IFS= read -r ref; do
    [ -n "$ref" ] || continue
    case "$probed" in *" $ref "*) continue ;; esac
    probed="$probed$ref "
    probe_image_interpreter "$ref"; got_rc=$?
    [ "$got_rc" -eq 2 ] && { echo "PROBE-ERROR $ref — the engine could not answer (not a verdict)"; FAILED=$((FAILED + 1)); continue; }
    [ "$got_rc" -eq 0 ] && got="yes" || got="no"
    case " $NO_BASH_IMAGES " in *" $ref "*) want="no" ;; *) want="yes" ;; esac
    if [ "$got" = "$want" ]; then
      echo "probe OK     $ref ships bash=$got (the list agrees)"
    else
      fail "PROBE $ref ships bash=$got but the list says $want — fix BASH_IMAGES/NO_BASH_IMAGES"
    fi
  done < <(scan_fetch_sources "$f"; [ -f "$(dirname "$f")/ci/kaniko-stage.sh" ] && scan_fetch_sources "$(dirname "$f")/ci/kaniko-stage.sh")
  return 0
}

# check_file <file> — every structural assertion; prints FAIL lines
#
# The publication steps: one step per published image, because a step is a
# container and kaniko destroys its own step's root filesystem (see
# scan_kaniko_builds). The suite leg (release-verify, card d49a29ee) runs
# first in the tag pipeline; every publication step depends on it, so a red
# suite fails the release before any image is pushed. This list feeds the
# no-dependent rule and TAG_PIPELINE_STEPS; a new published image adds its
# step here, gets its own workflow step, AND a dependency on the suite leg.
PUBLICATION_STEPS="image-build-push image-build-push-paw image-build-push-gateway"
# The tag pipeline's suite leg: the full test suite, first, on the exact
# tree (gated by ci/release-gate.sh) — the tag pipeline is exactly this
# leg followed by the publication steps, nothing else admits tag events.
RELEASE_SUITE_STEP=release-verify
PUBLIC_RELAY_STEPS="public-gar-relay"
TAG_PIPELINE_STEPS="$RELEASE_SUITE_STEP $PUBLICATION_STEPS $PUBLIC_RELAY_STEPS"

# scan_kaniko_builds <file> → TSV: step<TAB>kaniko-build-count
# A build is `kaniko` followed by a line continuation; `kaniko version`
# starts nothing and is not one. The count matters per step because kaniko
# unpacks the Dockerfile's base image over THAT step's own root filesystem and
# `--cleanup` then deletes what it unpacked: once the first build returns, the
# container has no `printenv`, no `curl` and no staged `kaniko` left, so a
# second build in the same block can never execute — it dies
# `/bin/sh: kaniko: not found` after the first image published, turning a green
# publication into a red pipeline and never pushing the second image.
#
# Card f4e9a02c moved the body out of the block and into a script, so the scan
# counts the two spellings of the same act: a literal `kaniko \` in the block,
# and the executor the script invokes (`"$EXECUTOR" \` / `kaniko \`) — the
# second build would be just as fatal there. A body script is judged as one
# unit under its own file name.
scan_kaniko_builds() {
  awk '
    /^steps:/ { insteps = 1; next }
    insteps && /^  [A-Za-z0-9_-]+:$/ {
      if (cur != "") print cur "\t" n
      cur = $0; sub(/^  /, "", cur); sub(/:$/, "", cur); n = 0; next
    }
    insteps && /^[^ ]/ { insteps = 0 }
    insteps && /^[ \t]*kaniko[ \t]*\\$/ { n++ }
  END { if (cur != "") print cur "\t" n }
  ' "$1"
}

# scan_script_builds <file> → the same count for a body script: every
# executor invocation with a line continuation, under the script's name.
scan_script_builds() {
  awk -v name="$(basename "$1")" '
    /^[ \t]*#/ { next }
    /^[ \t]*("\$EXECUTOR"|kaniko)[ \t]*\\$/ { n++ }
    END { print name "\t" n + 0 }
  ' "$1"
}

# step_block <file> <step> → the step's own block (its header line to the
# next step header), so a rule can assert the BODY of one step without
# matching text that merely mentions the step elsewhere in the file.
step_block() {
  awk -v want="  $2:" '
    $0 == want { on = 1; next }
    on && /^  [A-Za-z0-9_-]+:$/ { exit }
    on { print }
  ' "$1"
}

# text_after <file> <step> <marker> → every line of the step's block after
# the `marker` line (comments dropped), stopping at the next step header or
# at the next key back on the step's own indent. The two slices the
# destination rule reads (the declared environment, the executed body) come
# from here, so both are read off the file itself, never out of a variable.
text_after() {
  local f="$1" step="$2" marker="$3"
  awk -v want="  $step:" -v marker="$marker" '
    $0 == want { on = 1; next }
    on && /^  [^ ]/ { exit }
    on && $0 ~ ("^    " marker ":[ \\t]*$") { after = 1; next }
    after && /^    [^ #]/ { exit }
    after && /^[ \t]*#/ { next }
    after { print }
  ' "$f"
}

# scan_env <file> <step> → the step's declared environment, comments
# dropped: a commented-out declaration must never satisfy a rule.
scan_env() { text_after "$1" "$2" environment; }

# scan_command_text <file> <step> → the step's `commands:` block as written,
# comments dropped: what the step body actually REACHES FOR.
scan_command_text() { text_after "$1" "$2" commands; }

# execd_scripts <file> <step> → every ci/*.sh the step body executes. The
# broadcast's endpoint read lives in the script the step execs, so the
# reach test reads the tree the step actually runs.
execd_scripts() {
  local f="$1" dir name
  dir="$(dirname "$f")"
  scan_command_text "$f" "$2" \
    | grep -oE '(^|[ \t;&|])(\./)?ci/[A-Za-z0-9._-]+\.sh' \
    | sed -E 's|^[ \t;&|]*||' | sed -E 's|^\./||' | sort -u \
    | while IFS= read -r name; do
        [ -n "$name" ] || continue
        [ -r "$dir/$name" ] && printf '%s\n' "$dir/$name"
      done
}

# report_destination <file> <step> <env-var> → the CI report destination,
# IN BOTH DIRECTIONS (card bec2ae0d).
#
# A red-build report is best-effort by contract: every failure path exits 0.
# That contract is only safe when the destination is REAL — so the step, or
# the script it execs, has to read its endpoint AND the step has to declare
# the secret that holds it. Three wiring defects are silent under that
# contract, and each leaves the red speaking into nowhere while the step log
# says everything is fine:
#
#   1. a bare read — the endpoint gathered from a plain env var the runner
#      must happen to hold, a value with no declaration owning it;
#   2. a declaration nobody reads — the secret wired in, the body reaching
#      for a different name, so the value arrives and is ignored;
#   3. the destination rebuilt through a helper variable no reader can
#      follow, so the file no longer says where the red goes.
#
# So the read must be unmistakable — `printenv NAME` or `$NAME` inside the
# step body or the script it execs — and the declaration must be
# `NAME:` backed by `from_secret: NAME`. The VALUE never lives here: the
# rule reads names only, so the secret stays the endpoint's only home
# (public repo law).
#
# Two shapes have no read in the workflow or the script: a step that does the
# whole dance inline (the read is then in the body itself, covered) and a
# step that passes the value down as an argument (also in the body). A
# script fetched over the network at run time is deliberately NOT followed —
# the destination must be readable in the reviewed tree.
report_destination() {
  local f="$1" step="$2" var="$3" env body src reach def secret other
  env="$(scan_env "$f" "$step")"
  body="$(scan_command_text "$f" "$step")"
  src="$body"
  for other in $(execd_scripts "$f" "$step"); do
    src="$src
$(grep -vE '^[[:space:]]*#' "$other" 2>/dev/null)"
  done
  reach="$(printf '%s\n' "$src" \
    | grep -oE -e "printenv[ \t]+$var" -e "[\\$][{]?$var" \
    | head -n 1)"
  [ -n "$reach" ] \
    || fail "$step never reads $var — the report's destination must be named explicitly (\"\$(printenv $var)\" or \"\$$var\") in the step body or the script it execs, never rebuilt through a helper variable: a destination assembled by hand is one no rule and no reader can point at"
  def="$(printf '%s\n' "$env" | grep -E "^      $var:\$" | head -n 1)"
  secret="$(printf '%s\n' "$env" | grep -E "^        from_secret:[ \t]*$var\$" | head -n 1)"
  [ -n "$def" ] && [ -n "$secret" ] \
    || fail "$step does not declare '$var: from_secret: $var' — the report's endpoint is a repo secret, never a literal and never an env var the runner must happen to hold (an undeclared read reports into nowhere while the step still exits 0)"
  [ -n "$(printf '%s\n' "$env" | grep -E "^      $var:[ \t]*\"?http")" ] \
    && fail "$step inlines an http(s) endpoint literal for $var — the secret is the value's only home (public repo law)"
  return 0
}

# Also present in the file as an identifier: the destination pair is
# read by any step that names it, so the rules are applied per step below.

check_file() {
  local f="$1" line step evs deps kstep kb
  while IFS=$'\t' read -r step evs deps; do
    case "$step" in
      image-build-push|image-build-push-paw|image-build-push-gateway)
        case "$evs" in
          tag) ;;
          *) fail "$step must run on tag events only (found: $evs)" ;;
        esac
        # card d49a29ee: the suite leg gates publication — a red suite must
        # fail the release BEFORE any image is pushed
        case ",$deps," in
          *",$RELEASE_SUITE_STEP,"*) ;;
          *) fail "$step must depend on $RELEASE_SUITE_STEP — a red suite must fail the release before any image is pushed" ;;
        esac
        grep -A1 -- '- event: tag' "$f" | grep -q 'ref: refs/tags/v\*' \
          || fail "$step must filter refs to release tags (refs/tags/v*)"
        ;;
      release-verify)
        case "$evs" in
          tag) ;;
          *) fail "$RELEASE_SUITE_STEP must run on tag events only — it is the tag pipeline's suite leg (found: $evs)" ;;
        esac
        case "$deps" in
          NONE|"") ;;
          *) fail "$RELEASE_SUITE_STEP must have no dependencies — it is the FIRST step of the tag pipeline (found: $deps)" ;;
        esac
        step_block "$f" "$step" | grep -q 'ref: refs/tags/v\*' \
          || fail "$RELEASE_SUITE_STEP must filter refs to release tags (refs/tags/v*)"
        step_block "$f" "$step" | grep -q './gradlew --no-daemon test' \
          || fail "$RELEASE_SUITE_STEP must run the full test suite (./gradlew --no-daemon test)"
        step_block "$f" "$step" | grep -q 'RELEASE SUITE' \
          || fail "$RELEASE_SUITE_STEP must log a banner line and the suite exit code (a 'RELEASE SUITE' banner and an exit-code line)"
        step_block "$f" "$step" | grep -qF 'exit "$RC"' \
          || fail "$RELEASE_SUITE_STEP must exit with the suite's own exit code — a red suite that exits 0 publishes the images"
        ;;
      tag-release)
        case ",$deps," in
          *,verify,*) ;;
          *) fail "tag-release must depend on verify — a red suite must not be taggable" ;;
        esac
        case ",$evs," in
          *,tag,*) fail "tag-release must not run on tag events — it would loop on its own tag push" ;;
        esac
        ;;
      release-assets)
        case ",$deps," in
          *,verify,*) ;;
          *) fail "release-assets must depend on verify — a red suite must not be releasable" ;;
        esac
        case ",$deps," in
          *,tag-release,*) ;;
          *) fail "release-assets must depend on tag-release — assets attach only behind the tag for this exact commit" ;;
        esac
        ;;
      verify)
        case ",$evs," in
          *,tag,*) fail "verify must exclude tag events — the tag pipeline runs its own suite leg ($RELEASE_SUITE_STEP); this leg owns the push/PR pipelines" ;;
        esac
        ;;
    esac
    # The tag pipeline is attended only by its own steps; a required dep on
    # one of them would error the build on every other event (the
    # filtered-dependency law). The tag pipeline's own steps MAY depend on
    # one another — they share the pipeline (a publication step depends on
    # the suite leg; that is the release ordering, not a violation).
    for p in $TAG_PIPELINE_STEPS; do
      case " $TAG_PIPELINE_STEPS " in
        *" $step "*) continue ;;
      esac
      case ",$deps," in
        *",$p,"*) fail "$step must not depend on $p — a required dep on a step excluded from the pipeline errors the build" ;;
      esac
    done
    case ",$evs," in
      ",NOWHEN,"|*,tag,*)
        case " $TAG_PIPELINE_STEPS " in
          *" $step "*) ;;
          *) fail "$step admits tag events — only the suite leg ($RELEASE_SUITE_STEP) and the publication steps may run in the tag pipeline (a step with no when block admits every event)" ;;
        esac ;;
    esac
  done < <(scan_steps "$f")

  while IFS=$'\t' read -r kstep kb; do
    [ "${kb:-0}" -le 1 ] \
      || fail "$kstep starts $kb kaniko builds — exactly one kaniko build per step: the first unpacks and (with --cleanup) deletes this step's own root filesystem, so a second dies 'kaniko: not found' after the first push and its image is never published"
  done < <(scan_kaniko_builds "$f"; companions_of "$f" | while IFS= read -r c; do scan_script_builds "$c"; done)

  grep -q '^concurrency:' "$f" && fail "concurrency block present — no group spelling is both expanded and safe (see the workflow header); the regression is pinned here"
  # The file's own header law (binding): the engine's config compiler
  # pre-expands braced variable sequences SERVER-SIDE, before the step's
  # shell exists — measured on the tag pipeline: a guard read an empty
  # string on every run since the push/tag split. So a dollar-brace
  # sequence ANYWHERE in the file — even in a comment — is a silent-blank
  # defect, never style.
  grep -q '\${' "$f" \
    && fail "dollar-brace sequence present in the workflow — the template engine pre-expands braced forms server-side before the step shell exists; spell every expansion \$VAR or \$(...) instead"
  awk '/^when:$/ { getline; while ($0 ~ /^  #/) getline; if ($0 !~ /tag/) exit 1; exit 0 }' "$f" \
    || fail "the workflow must match tag events — publication rides on them"

  awk '/^  ci-failure-report:$/,/^  ci-report:*$/' "$f" | grep -q 'tag_name' \
    && fail "ci-failure-report mints releases (tag_name payload) — a failure path must never create a tag or release"

  # The red-build report's destination (card bec2ae0d): the ChatOps broadcast
  # reads an endpoint and declares the secret behind it, both sides present.
  report_destination "$f" ci-chatops-failure CHORUX_DEV_URL

  check_interpreters "$f"
}

# ── 1. the real file must pass every assertion ──────────────────────────
check_file "$WORKFLOW"

# ── 2. every protection must be able to fail: mutate, expect the hint ───
# mutate_expect <desc> <expect> [workflow|script] <mutation…>
#
# The mutation runs against a copy of whichever file the rule reads now. The
# whole ci/ directory is copied into the temp dir, so a workflow mutation is
# judged with the real companion bodies beside it and a script mutation is
# judged by the very same assertions. Nothing mutates the live tree.
# The target word is optional: without it the file is the workflow, which is
# what every pre-existing mutation means.
mutate_expect() {
  local desc="$1" expect="$2" target=workflow; shift 2
  case "$1" in
    script:*) target="$1"; shift ;;
    script) target="script" ; shift ;;
    workflow) shift ;;
  esac
  local dir wf tmp; dir=$(mktemp -d)
  cp -a "$(dirname "$WORKFLOW")/ci" "$dir/"
  wf="$dir/$(basename "$WORKFLOW")"
  cp "$WORKFLOW" "$wf"
  case "$target" in
    script) tmp="$dir/${BODY_SCRIPTS%% *}" ;;
    script:*) tmp="$dir/${target#script:}" ;;
    *)      tmp="$wf" ;;
  esac
  "$@" "$tmp" 2>/dev/null
  # `grep -q` finds the string in the rule's own text (it always does); the
  # mutation is silent unless check_file PRINTS a violation carrying it.
  out=$( check_file "$wf" 2>/dev/null )
  if printf '%s\n' "$out" | grep -qF -- "$expect"; then
    echo "control OK   $desc (fired: $expect)"
  else
    fail "MUTATION $desc passed silently — the rule '$expect' has stopped firing"
  fi
  rm -rf "$dir"
}

mutate_expect "tag-pipeline steps back on push events" "tag events only" \
  sed -i 's/^      - event: tag$/      - event: push/; s/^        ref: refs\/tags\/v\*$/        branch: main/'

# The published-image regression that shipped: two kaniko builds in one step.
# The first push succeeded, `--cleanup` deleted the step's root filesystem, and
# the second build died `/bin/sh: kaniko: not found` — a red pipeline over a
# green publication, with the second image never pushed at all. The rule fires
# on the shape, not on a step's name.
duplicate_kaniko_build() {
  awk '{ print }
       /^"[$]EXECUTOR" \\$/ && !done {
         print "\"$EXECUTOR\" \\"
         print "  --destination \"x\" \\"
         done = 1
       }' "$1" > "$1.tmp" && mv "$1.tmp" "$1"
}

mutate_expect "second kaniko build back in one image step" "exactly one kaniko build per step" script \
  duplicate_kaniko_build

mutate_expect "release-assets behind builds only" "must depend on verify" \
  sed -i 's/^    depends_on: \[verify, tag-release, ear-build, ear-build-musl, bridge-build, bridge-build-musl, gateway-build, gateway-build-musl\]$/    depends_on: [ear-build, ear-build-musl, bridge-build, bridge-build-musl, gateway-build, gateway-build-musl]/'

mutate_expect "literal concurrency group re-added" "concurrency block present" \
  sed -i 's/^steps:$/concurrency:\n  limit: 1\n  group: commit-CI_COMMIT_SHA\nsteps:/'

mutate_expect "failure path mints releases again" "mints releases" \
  sed -i 's@echo "::error::no release v$VERSION yet — failure logs stay in CI (a failure path never mints a tag/release)"@curl -sf -H "Authorization: token x" -d "{\"tag_name\":\"v$VERSION\"}" "http://forge/api/v1/releases" >/dev/null 2>\&1@'

mutate_expect "reporter depends on the tag-only step" "must not depend on image-build-push" \
  sed -i 's/^    depends_on: \[verify, security-scan, daemon-jar, ear-build, ear-build-musl, bridge-build, bridge-build-musl, gateway-build, gateway-build-musl\]$/    depends_on: [verify, image-build-push, security-scan, daemon-jar, ear-build, ear-build-musl, bridge-build, bridge-build-musl, gateway-build, gateway-build-musl]/'

# ── card d49a29ee: every new suite-gate rule must be able to fail red ──
mutate_expect "publication drops the suite gate" "must depend on release-verify" \
  sed -i 's/^    depends_on: \[release-verify\]$/    depends_on: []/'

mutate_expect "suite leg stubbed to a bare pass" "must run the full test suite" \
  sed -i 's|\./gradlew --no-daemon test|true|'

mutate_expect "suite verdict banner dropped" "must log a banner line" \
  sed -i 's/=== RELEASE SUITE/=== BANNER GONE/g'

mutate_expect "suite verdict swallowed (red exits 0)" "suite's own exit code" \
  sed -i 's|exit "\$RC"|exit 0|'

# ── the report destination, both directions (card bec2ae0d) ─────────────
# Each mutation is one of the three silent shapes: a destination declared
# but never read, read but never declared, or rebuilt through a variable so
# the file no longer says where the red goes.
mutate_expect "the chatops destination declaration dropped" "does not declare" \
  sed -i '/^  ci-chatops-failure:$/,/^  post-deploy-paw:$/ s/^      CHORUX_DEV_URL:$/      UNRELATED_FLAG: "1"/'

mutate_expect "the chatops secret rewritten under the declaration" "does not declare" \
  sed -i '/^  ci-chatops-failure:$/,/^  post-deploy-paw:$/ s/^        from_secret: CHORUX_DEV_URL$/        from_secret: CHORUX_OTHER_URL/'

mutate_expect "the chatops body stops reading its endpoint" "never reads" script:ci/chatops-failure.sh \
  sed -i 's/\$(printenv CHORUX_DEV_URL)/\$UNARMED_DESTINATION/g'

mutate_expect "the chatops body reassembles its endpoint by hand" "never reads" script:ci/chatops-failure.sh \
  sed -i 's/\$(printenv CHORUX_DEV_URL)/$(printf %s CHORUX_DEV_""URL)/g'

mutate_expect "an endpoint literal inlined beside the secret" "only home" \
  sed -i '/^  ci-chatops-failure:$/,/^  post-deploy-paw:$/ s|^      CHORUX_DEV_URL:$|      CHORUX_DEV_URL: "http://127.0.0.1:8080/mcp"|'

mutate_expect "a push leg sneaks into the tag pipeline" "admits tag events" \
  sed -i 's/^      - event: \[push, pull_request\]$/      - event: [push, pull_request, tag]/'

# The law is categorical — "not even in comments" — so the mutation plants
# one in a comment: the cheapest place a braced form sneaks back in, and the
# exact place the header law says it must never appear.
mutate_expect "dollar-brace sequence sneaks back (in a comment)" "dollar-brace sequence present" \
  sed -i 's|^# .woodpecker.yml — chorux CI$|# .woodpecker.yml — chorux CI\n# probe comment: \${CI_COMMIT_SHA:-none}|'

# The interpreter regression that shipped: tag-release was back on the
# Alpine git image, where `bash ci/release-gate.sh` cannot start. The whole
# tag-release body must come back, not just its image line — that is what
# proves the rule reads the body rather than the image name.
restore_sh_only_tag_release() {
  sed -i '/^  tag-release:$/,/^  ear-build:$/ {
    s/^    image: .*/    image: alpine\/git:2.45.2/
    s@^        bash ci/release-gate.sh "\$CI_WORKSPACE"$@        bash ci/release-gate.sh "$CI_WORKSPACE"@
  }' "$1"
  grep -q '^        bash ci/release-gate.sh "\$CI_WORKSPACE"$' "$1"
}

mutate_expect "tag-release back on the bash-less git image" "ships no bash" \
  restore_sh_only_tag_release

# An image nobody has classified is not silently good: the rule must refuse
# to hand bash to an unproven image rather than trust its name.
mutate_expect "bash step on an unclassified image" "not in the bash-image list" \
  sed -i 's|^    image: .*/chorux-ci:jdk21-gradle-.*|    image: busybox:1.36|; s|^    image: gradle:9-jdk21$|    image: busybox:1.36|'

# The scanning form the failure actually used: no `bash` word at all, the
# script exec'd through its shebang. That is the same interpreter promise,
# so it must trip the same rule.
mutate_expect "bash invoked without the word (plain script exec)" "not in the bash-image list" \
  sed -i 's|^        DUPLEX_EAR=.ci/ear bash ci/duplex-e2e.sh$|        DUPLEX_EAR=.ci/ear ci/duplex-e2e.sh|; s|^    image: .*/chorux-ci:jdk21-gradle-.*|    image: busybox:1.36|; s|^    image: gradle:9-jdk21$|    image: busybox:1.36|'

# The step stages kaniko out of an image it never runs. That image's
# interpreter facts are still load-bearing, so an unregistered fetch must be
# refused rather than silently trusted.
mutate_expect "unregistered image fetched over the registry API" "not in FETCHED_IMAGES" script \
  sh -c 'sed -i "s|kaniko-stage.sh gcr.io/kaniko-project/executor v1.23.2-debug|kaniko-stage.sh gcr.io/kaniko-project/executor v9.9.9-unregistered|" "$1"' --

# The engine runs each commands block through the step image's /bin/sh, so a
# bash-only construct executed in the block itself fails at run time, after
# which nothing downstream runs. Staging lives in a script for this reason,
# and card f4e9a02c moved the publication body there too — so the mutation
# plants the construct in the block that is still the block (POSIX sh, no
# RETURN trap).
plant_bash_construct_in_block() {
  sed -i "s|^        bash ci/kaniko-run.sh chorux |        trap 'rm -rf /tmp/x' RETURN; bash ci/kaniko-run.sh chorux |" "$1"
  grep -q "trap.*RETURN" "$1"
}
mutate_expect "bash-only construct back in the step block itself" "runs under /bin/sh" workflow \
  plant_bash_construct_in_block

# ── 3. the cancellation rule the structure answers to ──────────────────
# Engine semantics (cancel-previous): a new pipeline cancels an active one
# only when the NEW pipeline's event is in the cancel-event list, and the
# two share the event and, for pushes, the branch. Concurrency settings are
# never consulted. Default cancel-event list: push, pull_request.
needs_cancel() {
  local list="$1" ne="$2" nb="$3" nr="$4" ae="$5" ab="$6" ar="$7"
  case ",$list," in *",$ne,"*) ;; *) return 1 ;; esac
  [ "$ne" = "$ae" ] || return 1
  if [ "$ne" = "push" ]; then [ "$nb" = "$ab" ]; else [ "$nr" = "$ar" ]; fi
}

matcher_case() {
  local desc="$1" want="$2"; shift 2
  if needs_cancel "push,pull_request" "$@"; then got=0; else got=1; fi
  if [ "$got" -eq "$want" ]; then
    echo "control OK   $desc"
  else
    fail "MATCHER $desc — wanted $([ "$want" -eq 0 ] && echo cancels || echo keeps), got the opposite"
  fi
}

matcher_case "a second main push kills an in-flight main push (the observed kill class)" 0 push main "" push main ""
matcher_case "a main push cannot reach a tag pipeline (different event)" 1 push main "" tag "" refs/tags/v9.9.9
matcher_case "a new tag cancels nothing (tag is outside the cancel-event list)" 1 tag "" refs/tags/v9.9.9 tag "" refs/tags/v9.8.9
matcher_case "same-refspec PRs still supersede (the matcher itself works)" 0 pull_request "" refs/pull/7/head pull_request "" refs/pull/7/head

# ── 4. the live half: the interpreter lists must match the images ───────
# Off by default (it starts containers, and the CI engine is not the engine
# that runs CI). When asked for, a missing engine is a failure, not a skip: a
# probe that cannot look must never read as agreement.
if [ "$PROBE_IMAGES" -eq 1 ]; then
  run_image_probe "$WORKFLOW"
fi

# ── verdict ──────────────────────────────────────────────────────────────
if [ "$FAILED" -ne 0 ]; then
  echo "RELEASE-CONFIG FAIL — $FAILED violation(s) or silent mutation(s)"
  exit 1
fi
echo "RELEASE-CONFIG OK — structure holds, every mutation fired, matcher fixtures green"
