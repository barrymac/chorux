#!/bin/sh
# ci/chatops-failure.sh — the red-build ChatOps broadcast (Woodpecker ->
# the team room on the dev daemon).
#
# Best-effort BY CONTRACT: a failure to post must never fail the build.
# Every failure path logs the attempt and exits 0 — the red verdict belongs
# to the failing step, not to the messenger.
#
# Env contract:
#   CHORUX_DEV_URL  the dev daemon's MCP endpoint — the VERIFIED plane (repo
#                   secret; required for a live post, never echoed, never
#                   given a fallback here: an unset endpoint is a named
#                   skip below, so a red the broadcast cannot reach still
#                   names why in the step log). It is read ONLY as
#                   $(printenv CHORUX_DEV_URL), never copied into a helper
#                   variable: the destination has to stay readable off this
#                   file. The declaration lives in .woodpecker.yml, and
#                   ci/release-config-control.sh's report_destination rule
#                   refuses the two going out of step in either direction.
#   CHATOPS_GROUP   the room group to speak into (wired in .woodpecker.yml)
#   CHATOPS_HANDLE  the seat to speak as (wired in .woodpecker.yml; a known
#                   seat — join is attempted, say is attempted regardless)
#   Woodpecker built-ins: CI_REPO, CI_PIPELINE_NUMBER, CI_PIPELINE_URL,
#                   CI_COMMIT_SHA, CI_COMMIT_BRANCH, CI_WORKSPACE
#   git             must be installed in the running step (wired in
#                   .woodpecker.yml): the author route is read from the
#                   commit's own trailers
#   LOG_FILE        optional explicit step log; default: newest .ci/*.log
#   DRY_RUN=1       print the would-be say text and request bodies; open no
#                   session, post nothing (local verification mode)
#
# Message law: under 400 chars total, no secrets (secret-bearing tail lines
# are dropped and credential URLs redacted), the log tail is the last 5
# lines, and the message is strictly AUTHOR-ONLY (no @swarm-alert, no @all):
# the @-tag resolves to the seat handle found in the commit's 'Chorux-Seat:'
# trailer (card d415ad66). A commit with no derivable Chorux-Seat route logs
# AUTHOR-ROUTE-MISSING loudly in CI and skips the room post so unrelated
# agents are never woken by someone else's red build.

set -u

MAX_CHARS=400
TAIL_LINES=5
GROUP=${CHATOPS_GROUP:-}
HANDLE=${CHATOPS_HANDLE:-}

log() { printf 'chatops-failure: %s\n' "$*"; }

# ── the log: explicit LOG_FILE, else the newest under .ci/ ──────────────
LOG=${LOG_FILE:-}
if [ -z "$LOG" ] || [ ! -f "$LOG" ]; then
  LOG=$(ls -1t .ci/*.log 2>/dev/null | head -n 1)
fi
STEP='?'
if [ -n "$LOG" ] && [ -f "$LOG" ]; then
  STEP=$(basename "$LOG" .log)
else
  LOG=''
fi

# ── the tail: last 5 lines, secret-bearing lines dropped, credential URLs
#    redacted, joined to one line ─────────────────────────────────────────
if [ -n "$LOG" ]; then
  TAIL=$(tail -n "$TAIL_LINES" "$LOG" \
    | grep -viE 'token|password|passwd|secret|authorization|bearer|netrc' \
    | sed -E 's#(https?://)[^ /@]+@#\1<redacted>@#g' \
    | awk 'NR>1 { printf " | " } { printf "%s", $0 }')
else
  TAIL='(no step log captured — the pipeline link carries the verdict)'
fi
[ -n "$TAIL" ] || TAIL='(tail empty after secret redaction)'

# ── the author route: the commit's own 'Chorux-Seat:' trailer ──────────
# Card d415ad66 + author-only red-only law: a red build wakes ONLY the
# authoring seat carried in the commit's 'Chorux-Seat:' trailer (bare nick
# or precision nick/session). No @swarm-alert, no @all. When no derivable
# Chorux-Seat exists, log AUTHOR-ROUTE-MISSING loudly and skip posting to
# the room so unrelated agents are never interrupted.
SHA8=$(printf '%s' "${CI_COMMIT_SHA:-}" | cut -c1-8)
[ -n "$SHA8" ] || SHA8='unknown'
SEAT=''
ROUTE_REASON=''
if ! command -v git >/dev/null 2>&1; then
  ROUTE_REASON='git is unavailable — the commit cannot be read (the chatops step must install git)'
elif [ -z "${CI_COMMIT_SHA:-}" ]; then
  ROUTE_REASON='CI_COMMIT_SHA is unset — the commit cannot be identified'
else
  RAW_SEAT=$(git -C "${CI_WORKSPACE:-.}" show -s --format='%(trailers:key=Chorux-Seat,valueonly)' "$CI_COMMIT_SHA" 2>/dev/null) \
    || ROUTE_REASON="git cannot read commit $SHA8 in ${CI_WORKSPACE:-.} (no checkout or unknown sha)"
  SEAT=$(printf '%s' "$RAW_SEAT" | sed 's/^[[:space:]]*//; s/[[:space:]]*$//' | head -n 1)
  SEAT=${SEAT#@}
fi
case "$SEAT" in
  *[!A-Za-z0-9_/-]*)
    ROUTE_REASON="the Chorux-Seat trailer value '$SEAT' is not a seat handle (letters, digits, _, -, and / only)"
    SEAT=''
    ;;
  '')
    [ -n "$ROUTE_REASON" ] || ROUTE_REASON="commit $SHA8 carries no 'Chorux-Seat:' trailer"
    ;;
esac
if [ -z "$SEAT" ]; then
  echo "::error::AUTHOR-ROUTE-MISSING: $ROUTE_REASON — skipping room ChatOps wake (red builds notify only the authoring Chorux-Seat, never broadcast to unrelated agents)"
  exit 0
fi
ROUTE="@$SEAT"

# ── the message: fixed head, pipeline link, tail — hard char budget ─────
TEXT="$ROUTE RED BUILD ${CI_REPO:-unknown} #${CI_PIPELINE_NUMBER:-?} ${CI_COMMIT_BRANCH:-?}@$SHA8"
if [ -n "${CI_PIPELINE_URL:-}" ]; then
  TEXT="$TEXT ${CI_PIPELINE_URL}"
fi
TEXT="$TEXT tail($STEP): "
BUDGET=$(( MAX_CHARS - ${#TEXT} ))
if [ "$BUDGET" -gt 0 ] && [ -n "$TAIL" ]; then
  TEXT="$TEXT$(printf '%s' "$TAIL" | cut -c1-"$BUDGET")"
fi
TEXT=$(printf '%s' "$TEXT" | cut -c1-"$MAX_CHARS")

# ── DRY_RUN: print the payload, touch no network ────────────────────────
if [ "${DRY_RUN:-}" = "1" ]; then
  log "DRY_RUN=1 — printing the payload, opening no session, posting nothing"
  log "say target: group '$GROUP' as handle '$HANDLE' via CHORUX_DEV_URL"
  if [ -n "$SEAT" ]; then
    log "author route: @$SEAT (from commit $SHA8's Chorux-Seat trailer)"
  else
    log "author route: MISSING — $ROUTE_REASON"
  fi
  log "say text (${#TEXT} chars, cap $MAX_CHARS):"
  printf '%s\n' "$TEXT"
  log "request body (tools/call join):"
  jq -n --arg g "$GROUP" --arg h "$HANDLE" \
    '{jsonrpc:"2.0","id":2,"method":"tools/call","params":{"name":"join","arguments":{"group":$g,"handle":$h}}}'
  log "request body (tools/call say):"
  jq -n --arg g "$GROUP" --arg h "$HANDLE" --arg t "$TEXT" \
    '{jsonrpc:"2.0","id":3,"method":"tools/call","params":{"name":"say","arguments":{"group":$g,"handle":$h,"text":$t}}}'
  exit 0
fi

# ── live: the two-call MCP dance over curl ──────────────────────────────
if [ -z "$GROUP" ] || [ -z "$HANDLE" ]; then
  echo "::error::CHATOPS_GROUP/CHATOPS_HANDLE missing (wired in .woodpecker.yml) — room broadcast skipped"
  exit 0
fi
# The destination is read from the secret and NAMED, never rebuilt through
# a helper variable (card bec2ae0d): an endpoint reassembled by hand is one
# neither ci/release-config-control.sh's report-destination rule nor a reader
# of this file can point at, and the report is best-effort by contract, so a
# wrong destination only ever shows up as a red nobody hears. An unset
# secret is a named skip (step log), never a fallback literal.
if [ -z "$(printenv CHORUX_DEV_URL)" ]; then
  echo "::error::CHORUX_DEV_URL secret missing (repo setting: the verified dev daemon's MCP endpoint URL) — room broadcast skipped; the red did not reach the room"
  exit 0
fi

ERRF=$(mktemp)

# 1. initialize — the session id rides the response header
INIT='{"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":"2025-03-26","capabilities":{},"clientInfo":{"name":"ci","version":"1"}}}'
SID=$(curl -sS --max-time 15 -D - -o /dev/null -X POST "$(printenv CHORUX_DEV_URL)" \
     -H 'Content-Type: application/json' -H 'Accept: application/json, text/event-stream' \
     -d "$INIT" 2>"$ERRF" \
     | awk 'tolower($1)=="mcp-session-id:"{gsub("\r",""); print $2}')
if [ -z "$SID" ]; then
  echo "::error::initialize failed — no MCP session id from the daemon (curl: $(cat "$ERRF")) — room broadcast skipped"
  rm -f "$ERRF"
  exit 0
fi
log "session initialized (id captured)"

# 2. notifications/initialized — a notification carries no id; 200/202 lawful
code=$(curl -sS --max-time 15 -o /dev/null -w '%{http_code}' -X POST "$(printenv CHORUX_DEV_URL)" \
     -H "Mcp-Session-Id: $SID" -H 'Content-Type: application/json' \
     -H 'Accept: application/json, text/event-stream' \
     -d '{"jsonrpc":"2.0","method":"notifications/initialized"}' 2>"$ERRF") || code='000'
case "$code" in
  2*) log "initialized notification accepted (http $code)" ;;
  *) log "initialized notification refused (http $code — $(cat "$ERRF")) — continuing" ;;
esac

# 3. join — seat the handle (a known seat). Body-checked like the say: a
#    2xx carrying a JSON-RPC error (e.g. the handle's claim still held live)
#    is a refused seat, never "seated" — the 603 ci-report receipt class.
#    Best-effort: a refusal is logged and the say is still attempted.
JOIN=$(jq -n --arg g "$GROUP" --arg h "$HANDLE" \
  '{jsonrpc:"2.0","id":2,"method":"tools/call","params":{"name":"join","arguments":{"group":$g,"handle":$h}}}')
JOINF=$(mktemp)
code=$(curl -sS --max-time 15 -o "$JOINF" -w '%{http_code}' -X POST "$(printenv CHORUX_DEV_URL)" \
     -H "Mcp-Session-Id: $SID" -H 'Content-Type: application/json' \
     -H 'Accept: application/json, text/event-stream' \
     -d "$JOIN" 2>"$ERRF") || code='000'
case "$code" in
  2*)
    if grep -q '"isError"[[:space:]]*:[[:space:]]*true\|"error"[[:space:]]*:' "$JOINF" 2>/dev/null; then
      log "join refused by the room (2xx + tool error — likely a live claim on $HANDLE): $(head -c 200 "$JOINF")"
    else
      log "seated in $GROUP as $HANDLE (http $code)"
    fi
    ;;
  *) log "join refused (http $code — $(cat "$ERRF")) — say still attempted" ;;
esac
rm -f "$JOINF"

# 4. say — the broadcast itself. A 2xx with a JSON-RPC error in the body is
#    a refused post, not a landed one, so the body is judged too.
SAY=$(jq -n --arg g "$GROUP" --arg h "$HANDLE" --arg t "$TEXT" \
  '{jsonrpc:"2.0","id":3,"method":"tools/call","params":{"name":"say","arguments":{"group":$g,"handle":$h,"text":$t}}}')
BODYF=$(mktemp)
code=$(curl -sS --max-time 15 -o "$BODYF" -w '%{http_code}' -X POST "$(printenv CHORUX_DEV_URL)" \
     -H "Mcp-Session-Id: $SID" -H 'Content-Type: application/json' \
     -H 'Accept: application/json, text/event-stream' \
     -d "$SAY" 2>"$ERRF") || code='000'
rm -f "$ERRF"
case "$code" in
  2*)
    if grep -q '"isError"[[:space:]]*:[[:space:]]*true\|"error"[[:space:]]*:' "$BODYF" 2>/dev/null; then
      echo "::error::say answered 2xx with a tool error — the broadcast did not land: $(head -c 300 "$BODYF")"
    else
      log "RED BUILD spoken into $GROUP as $HANDLE (http $code, ${#TEXT} chars)"
    fi
    ;;
  *) echo "::error::say refused (http $code) — the broadcast did not land (best-effort: the build verdict is unchanged)" ;;
esac
rm -f "$BODYF"

exit 0
