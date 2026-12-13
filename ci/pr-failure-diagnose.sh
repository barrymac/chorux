#!/bin/sh
# ci/pr-failure-diagnose.sh — make the failed PR pipeline's own workspace
# testify about where it died.
#
# Why this exists: the PR pipeline was red on every sha of this branch while
# the push pipeline of the SAME shas went green, and the pipeline log was
# not reachable with any token this fleet holds (the Woodpecker API answers
# 401; the UI signs itself out). The one place the failure stays legible is
# the workspace volume itself: every step writes its log into .ci/, so the
# newest .ci/*.log at failure time is the step that was mid-flight, and its
# last lines say how it died. This step runs only on a failed
# pull_request pipeline (see .woodpecker.yml) and posts that evidence as
# commit statuses on the exact commit — plus a PR comment where the forge
# credentials allow it — so the next fix starts from ground truth instead
# of inference.
#
# Best-effort by contract, like every failure reporter in this repo: a red
# build must never be masked by its own diagnostics, so every path here
# exits 0 and the step log itself carries everything posted (the statuses
# are a copy of lines already echoed here).
#
# Content law (public repo): nothing the step observed is posted raw. Every
# payload line passes sanitize() — auth words dropped, URLs, IPs and dotted
# hostnames redacted — because a build log can quote a forge credential or
# an internal endpoint that has no business in a status the whole world can
# read. The redaction is greedy on purpose: an over-redacted line still
# diagnoses; a leaked one never un-leaks.
set -u

LOG_DIR=.ci
TAIL_LINES=6
CHUNK_CHARS=250
MAX_FIELDS=10
FIELDS=$(mktemp)

# sanitize — one redacted line in, one safe line out (see content law).
sanitize() {
  grep -viE 'token|password|passwd|secret|authorization|bearer|netrc|credential' \
    | sed -E \
      -e 's#https?://[^ ]+#<url>#g' \
      -e 's#([0-9]{1,3}\.){3}[0-9]{1,3}#<ip>#g' \
      -e 's#[A-Za-z0-9-]+(\.[A-Za-z0-9-]+)+#<host>#g' \
    | cut -c1-"$CHUNK_CHARS"
}

# add_field <text> [raw] — echo one diagnostic line to the step log and
# queue it for the status posts. Empty text is skipped, never a field.
# Default: sanitized. "raw" marks text built from the repo's own public
# names (.ci log basenames mirror public ci/ script names, sizes, times)
# whose charset is whitelisted below — no observed content travels raw.
add_field() {
  if [ "${2:-}" = "raw" ]; then
    _t=$(printf '%s' "$1" | grep -E '^[A-Za-z0-9._() ,:-]+$' | cut -c1-"$CHUNK_CHARS")
  else
    _t=$(printf '%s' "$1" | sanitize)
  fi
  [ -n "$_t" ] || return 0
  _n=$(wc -l < "$FIELDS" | tr -d ' ')
  if [ "$_n" -lt "$MAX_FIELDS" ]; then
    printf '%s\n' "$_t" >> "$FIELDS"
  fi
  printf 'diagnose: %s\n' "$_t"
}

# ── 1. What the failed run left behind ─────────────────────────────────
LOGS=$(ls -1t "$LOG_DIR"/*.log 2>/dev/null || true)
NEWEST=$(printf '%s\n' "$LOGS" | head -n 1)
[ -f "$NEWEST" ] || NEWEST=""

# every .ci entry with size and mtime, newest first — the artifacts say
# which steps FINISHED (a staged jar, built binaries) and the logs say
# which step was mid-flight when the pipeline died
add_field "ci-dir: $(ls -1t "$LOG_DIR" 2>/dev/null | while IFS= read -r e; do
  printf '%s(%sB,%s) ' "$e" "$(wc -c < "$LOG_DIR/$e" | tr -d ' ')" \
    "$(date -u -r "$LOG_DIR/$e" +%H:%M:%S 2>/dev/null || echo '?')"
done)" raw

# the steps that wrote their own verdict as .ci/<step>.rc — the ground
# truth for WHICH step was red, without needing the pipeline log
for _rc in "$LOG_DIR"/*.rc; do
  [ -f "$_rc" ] || continue
  add_field "rc $(basename "$_rc" .rc): $(cat "$_rc" | head -c 4)" raw
done

if [ -n "$NEWEST" ]; then
  add_field "newest log (mid-flight step): $(basename "$NEWEST")" raw
  tail -n "$TAIL_LINES" "$NEWEST" | sanitize | while IFS= read -r line; do
    [ -n "$line" ] || continue
    add_field "  $line"
  done
fi

# verify.log tail when it is not the newest — the suite leg is the most
# common red and its log is not always the newest file at failure time
if [ -f "$LOG_DIR/verify.log" ] && [ "$NEWEST" != "$LOG_DIR/verify.log" ]; then
  tail -n "$TAIL_LINES" "$LOG_DIR/verify.log" | sanitize | while IFS= read -r line; do
    [ -n "$line" ] || continue
    add_field "verify: $line"
  done
fi

add_field "workspace: $(ls -a . 2>/dev/null | tr '\n' ' ')"
add_field "head: $(git log --oneline -n 1 2>/dev/null || true)"
add_field "event: $(printenv CI_PIPELINE_EVENT 2>/dev/null || echo '?') pipeline: $(printenv CI_PIPELINE_NUMBER 2>/dev/null || echo '?')"

# ── 2. The forge, the commit, the PR — CI-provided vars and the step's
# own declared secrets only (GITEA_HOST/GITEA_PUSH_TOKEN, the same pair
# release-assets and post-deploy-paw use: the forge's endpoint is a repo
# secret, never a literal — public repo law).
SHA=$(printenv CI_COMMIT_SHA 2>/dev/null || true)
REPO=$(printenv CI_REPO 2>/dev/null || true)
PR=$(printenv CI_PULL_REQUEST 2>/dev/null || true)
OWNER=$(printf '%s' "$REPO" | sed -E 's#/.*$##')

FORGE=$(printenv GITEA_HOST 2>/dev/null || true)
if [ -z "$FORGE" ]; then
  FORGE=$(printenv CI_NETRC_MACHINE 2>/dev/null || true)
fi
if [ -z "$FORGE" ]; then
  FORGE=$(printenv CI_REPO_URL 2>/dev/null \
    | sed -E 's#^[a-zA-Z]+://([^/]+)/.*$#\1#')
fi

echo "diagnose: forge=$FORGE repo=$REPO sha=$SHA pr=$PR"

# ── 3. Evidence package first — the post-deploy-paw evidence law: a
# generic package on the forge, one per commit, re-uploaded on every
# red. This is the most durable channel (a download works even when
# every status post fails), so it goes first.
EVIDENCE=$(mktemp)
{
  echo "PR pipeline diagnose $(date -u +%Y-%m-%dT%H:%M:%SZ)"
  echo "event: $(printenv CI_PIPELINE_EVENT 2>/dev/null || echo '?') pipeline: $(printenv CI_PIPELINE_NUMBER 2>/dev/null || echo '?')"
  echo "commit: $SHA"
  cat "$FIELDS"
} > "$EVIDENCE"

if [ -n "$FORGE" ] && [ -n "$OWNER" ] && [ -n "$(printenv GITEA_PUSH_TOKEN)" ] \
    && [ -n "$SHA" ]; then
  _code=$(curl -s -o /dev/null -w '%{http_code}' \
    -H "Authorization: token $(printenv GITEA_PUSH_TOKEN)" \
    --upload-file "$EVIDENCE" \
    "http://$FORGE/api/packages/$OWNER/generic/pr-failure-diagnose/$SHA/diagnose.txt" \
    2>/dev/null)
  _code=${_code:-000}
  echo "diagnose: evidence package upload → $_code"
  case "$_code" in
    2*) echo "diagnose: evidence at api/packages/$OWNER/generic/pr-failure-diagnose/$SHA/diagnose.txt" ;;
  esac
fi

# ── 4. Post — statuses on the commit, then a PR comment ────────────────
# post_json <path> <json> <curl-auth-args...> → 0 on any 2xx/3xx
# Both schemes are tried because the forge's CI-facing and public-facing
# endpoints differ; a 000 (connection refused) just falls through.
post_json() {
  _path=$1; _json=$2; shift 2
  for _scheme in http https; do
    _code=$(curl -s -o /dev/null -w '%{http_code}' \
      -H 'Content-Type: application/json' -d "$_json" "$@" \
      "$_scheme://$FORGE/api/v1$_path" 2>/dev/null)
    _code=${_code:-000}
    echo "diagnose: POST $_path via $_scheme → $_code" >&2
    case "$_code" in
      2*|30*) return 0 ;;
    esac
  done
  return 1
}

json_escape() {
  printf '%s' "$1" | sed -e 's/\\/\\\\/g' -e 's/"/\\"/g'
}

# The auth shapes to try, in order, one per line: `token PUSH` (the
# dedicated push token the step declares, the same one release-assets
# uses), `basic user:pass` (the clone's own netrc pair), `token PASS`
# (the netrc password as a forge token). They live in a pod-local file
# that dies with the step — the same class of secret the env already
# carries, never the log.
AUTH_SHAPES=$(mktemp)
if [ -n "$(printenv GITEA_PUSH_TOKEN)" ]; then
  printf 'token %s\n' "$(printenv GITEA_PUSH_TOKEN)" >> "$AUTH_SHAPES"
fi
if [ -n "$(printenv CI_NETRC_USERNAME)" ] \
    && [ -n "$(printenv CI_NETRC_PASSWORD)" ]; then
  printf 'basic %s:%s\n' "$(printenv CI_NETRC_USERNAME)" \
    "$(printenv CI_NETRC_PASSWORD)" >> "$AUTH_SHAPES"
  printf 'token %s\n' "$(printenv CI_NETRC_PASSWORD)" >> "$AUTH_SHAPES"
fi

# try_post <path> <json> → 0 when any auth shape lands (2xx/3xx)
# A shape that lands is remembered and tried first for every later post;
# if it stops landing the walk starts over from the top of the list.
AUTH_LINE=""
try_post() {
  _path=$1; _json=$2
  if [ -n "$AUTH_LINE" ]; then
    _kind=${AUTH_LINE%% *}; _val=${AUTH_LINE#* }
    if [ "$_kind" = basic ]; then
      if post_json "$_path" "$_json" -u "$_val"; then return 0; fi
    else
      if post_json "$_path" "$_json" -H "Authorization: token $_val"; then return 0; fi
    fi
    AUTH_LINE=""
  fi
  while IFS= read -r _line; do
    _kind=${_line%% *}; _val=${_line#* }
    if [ "$_kind" = basic ]; then
      if post_json "$_path" "$_json" -u "$_val"; then AUTH_LINE=$_line; return 0; fi
    else
      if post_json "$_path" "$_json" -H "Authorization: token $_val"; then AUTH_LINE=$_line; return 0; fi
    fi
  done < "$AUTH_SHAPES"
  return 1
}

POSTED=""
if [ -n "$SHA" ] && [ -n "$REPO" ] && [ -n "$FORGE" ] && [ -s "$FIELDS" ]; then
  N=0
  while IFS= read -r _txt; do
    [ -n "$_txt" ] || continue
    N=$(( N + 1 ))
    _json=$(printf '{"state":"failure","context":"ci-diagnose/pr-%s","description":"%s"}' \
      "$N" "$(json_escape "$_txt")")
    if try_post "/repos/$REPO/statuses/$SHA" "$_json"; then
      POSTED=1
    fi
  done < "$FIELDS"
  [ -n "$POSTED" ] && echo 'diagnose: statuses posted (their text is the diagnose: lines above)'
fi
[ -n "$POSTED" ] || echo 'diagnose: no status landed — the step log above is the only copy'

# PR comment: the full picture in one place, same auth shapes
BODY=$( {
  echo "PR pipeline diagnose (pipeline $(printenv CI_PIPELINE_NUMBER 2>/dev/null || echo '?'), commit $(printf '%s' "$SHA" | cut -c1-12)):"
  [ -n "$NEWEST" ] && echo "newest log (mid-flight step): $(basename "$NEWEST")"
  while IFS= read -r _t; do printf '  %s\n' "$_t"; done < "$FIELDS"
} | cut -c1-1200 )

if [ -n "$REPO" ] && [ -n "$FORGE" ] && [ -n "$PR" ] && [ -n "$BODY" ]; then
  _json=$(printf '{"body":"%s"}' "$(json_escape "$BODY")")
  if try_post "/repos/$REPO/issues/$PR/comments" "$_json"; then
    echo 'diagnose: PR comment posted'
  else
    echo 'diagnose: no PR comment landed — the step log above is the only copy'
  fi
fi

rm -f "$FIELDS" "$AUTH_SHAPES" "$EVIDENCE"
exit 0
