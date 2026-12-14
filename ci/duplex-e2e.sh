#!/usr/bin/env bash
# ci/duplex-e2e.sh — T1: the closed duplex, proven end to end.
#
# One room daemon + one ear + MCP speakers, in one process tree, so the wake
# path of diagram 06 is exercised for real: a line spoken to the room crosses
# the wall and pokes a sleeping seat, and the gate refuses the four things it
# must refuse.
#
# Asserted (not reported):
#   1. POSITIVE  a line naming the listener reaches exactly one injector call,
#      carrying the quoted frame "room line from speaker: <the line>" verbatim;
#   2. POSITIVE  a line said AS the listener lands in the room, and pulse shows
#      both lines exactly once (one record per fact);
#   3. NEGATIVE  a line naming a different handle wakes nothing;
#   4. NEGATIVE  the listener's own line wakes nothing (self-skip);
#   5. NEGATIVE  a mention inside a quoted line (the line starts with '>')
#      wakes nothing (quote non-amplification, docs/09);
#   6. NEGATIVE  one all-call wakes exactly once.
#
# How the absence assertions stay honest: each phase ends with a CONTROL line
# that must wake, and the harness waits on the ear's OWN poke event (its log
# line) before judging. Then, for that phase and no other:
#   - exactly ONE new poke happened,
#   - exactly ONE new frame exists,
#   - and that frame is EXACTLY the control's quoted line.
# Wakes coalesce, so a wake the negative produced would have to appear either
# as a second poke or as extra bytes inside the control's frame; the strict
# equality catches both. Nothing here sleeps on a hope — every wait is on an
# event the daemon or the ear must emit.
#
# Env:
#   DUPLEX_BASE          daemon base URL     (default http://127.0.0.1:8080)
#   DUPLEX_EAR           ear binary to seat  (default .ci/ear, else ear/target/debug/chorux-ear)
#   DUPLEX_WORK          scratch dir         (default .ci/duplex)
#   DUPLEX_START_DAEMON  1 boots ./gradlew bootRun here (default), 0 reuses one
set -euo pipefail

BASE=${DUPLEX_BASE:-http://127.0.0.1:8080}
WORK=${DUPLEX_WORK:-.ci/duplex}
START_DAEMON=${DUPLEX_START_DAEMON:-1}
# A fresh room per run: the ear catches up the room's history ONCE on first
# boot (docs/11), so a room that a previous run already spoke in would replay
# those lines as wakes before the first assertion. A unique room keeps the
# first poll empty, which is what makes the positive assertion exact.
ROOM="duplex-e2e-$$"
EAR=${DUPLEX_EAR:-}
if [ -z "$EAR" ]; then
  if [ -x .ci/ear ]; then EAR=.ci/ear; else EAR=ear/target/debug/chorux-ear; fi
fi
[ -x "$EAR" ] || { echo "::error::duplex-e2e: no ear binary at '$EAR' (set DUPLEX_EAR)"; exit 1; }
echo "duplex-e2e: room $ROOM (fresh per run — the ear catches up history once on first boot)"

rm -rf "$WORK"
mkdir -p "$WORK/frames" "$WORK/state"
FRAMES="$WORK/frames"
EAR_LOG="$WORK/ear.log"
DAEMON_LOG="$WORK/daemon.log"

cleanup() {
  set +e
  [ -n "${EAR_PID:-}" ] && kill "$EAR_PID" 2>/dev/null
  [ -n "${DAEMON_PID:-}" ] && kill "$DAEMON_PID" 2>/dev/null
  # pkill is not in every image (psmisc); the step's container dies anyway
  if command -v pkill >/dev/null 2>&1; then pkill -f 'ChoruxApplication' 2>/dev/null; fi
  true
}
trap cleanup EXIT

fail() {
  echo "::error::duplex-e2e: $*"
  echo "--- ear.log (tail) ---"; tail -30 "$EAR_LOG" 2>/dev/null || true
  # the daemon is the other half of this proof: a failed assertion is often
  # its fault, and a log nobody printed is a log nobody can read
  echo "--- daemon.log (tail) ---"; tail -30 "$DAEMON_LOG" 2>/dev/null || true
  echo "--- frames seen: $(frame_count) ---"
  exit 1
}

frame_count() { find "$FRAMES" -type f | wc -l | tr -d ' '; }
newest_frame() { ls -t "$FRAMES" | head -1; }
poke_count() { grep -c "poke " "$EAR_LOG" 2>/dev/null || true; }

# wait_until COUNT_FN WANT LABEL — block until the counter reaches WANT (bounded)
wait_until() {
  local fn=$1 want=$2 label=$3 deadline=$((SECONDS + 60))
  while [ "$($fn)" -lt "$want" ]; do
    [ "$SECONDS" -lt "$deadline" ] || fail "timed out waiting for $label (have $($fn), want $want)"
    sleep 1
  done
}

mcp_session() { # $1 = handle -> echoes the Mcp-Session-Id
  local handle=$1
  local hdr="$WORK/headers.$handle"
  local body="$WORK/init.$handle"
  local sid
  curl -sS -D "$hdr" -o "$body" -X POST "$BASE/mcp" \
    -H 'Content-Type: application/json' -H 'Accept: application/json, text/event-stream' \
    -d '{"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":"2025-06-18","capabilities":{},"clientInfo":{"name":"duplex-e2e","version":"0"}}}'
  sid=$(grep -i '^Mcp-Session-Id:' "$hdr" | tr -d '\r' | awk '{print $2}')
  [ -n "$sid" ] || { cat "$body"; fail "initialize returned no Mcp-Session-Id"; }
  curl -sS -o /dev/null -X POST "$BASE/mcp" -H 'Content-Type: application/json' \
    -H "Mcp-Session-Id: $sid" -d '{"jsonrpc":"2.0","method":"notifications/initialized"}'
  printf '%s' "$sid"
}

mcp_call() { # $1 = session, $2 = tool name, $3 = raw json arguments
  curl -sS -X POST "$BASE/mcp" -H 'Content-Type: application/json' \
    -H 'Accept: application/json, text/event-stream' -H "Mcp-Session-Id: $1" \
    -d "{\"jsonrpc\":\"2.0\",\"id\":9,\"method\":\"tools/call\",\"params\":{\"name\":\"$2\",\"arguments\":$3}}"
}

say_as() { mcp_call "$1" say "{\"group\":\"$ROOM\",\"handle\":\"$2\",\"text\":\"$3\"}" >/dev/null; }

# phase PHASE_LABEL EXPECTED_FRAME — after speaking (`$1` says so) judge one wake
# Inputs: P0 pokes before, F0 frames before. Requires exactly one new poke, one
# new frame, and that frame byte-equal to the expected frame.
judge_phase() {
  local label=$1 expected=$2
  wait_until poke_count $((P0 + 1)) "the ear to poke ($label)"
  wait_until frame_count $((F0 + 1)) "the injector frame ($label)"
  local now_p now_f
  now_p=$(poke_count); now_f=$(frame_count)
  [ "$now_p" -eq $((P0 + 1)) ] || fail "$label: $((now_p - P0)) pokes, want exactly 1"
  [ "$now_f" -eq $((F0 + 1)) ] || fail "$label: $((now_f - F0)) injector frames, want exactly 1"
  local got
  got=$(cat "$FRAMES/$(newest_frame)")
  [ "$got" = "$expected" ] || fail "$label: frame mismatch
  want: [$expected]
  got:  [$got]"
  echo "PASS $label: exactly one poke, one frame: [$got]"
}

# ------------------------------------------------------------- the daemon ---
if [ "$START_DAEMON" = "1" ]; then
  echo "duplex-e2e: booting the room daemon"
  # the staged-jar law (ci/stage-daemon-jar.sh): one gradle build, many
  # consumers. A bootRun here recompiles into the shared build/classes
  # beside a sibling leg's concurrent bootRun, and a classloader reads
  # the half-written tree — pipeline 680's receipt: ClassNotFoundException
  # on TransportBodyShield$Companion at bean creation. The staged jar
  # boots without gradle; bootRun stays only as the local-manual fallback.
  # THE BOOTED DAEMON BINDS THE PORT $BASE NAMES. It used to ignore $BASE
  # entirely and always take the jar's application.yml default, 8080 — so two
  # PR legs that both boot a daemon here (this leg and seat-identity-e2e, which
  # both depend on [ear-build, daemon-jar] and neither on the other) raced for
  # one fixed port. The loser did not fail loudly: its own daemon died with
  # "Port 8080 was already in use", but the health probe below found the
  # WINNER's daemon answering and went on to prove the wrong room — and when
  # the winner was not up yet, the probe saw nothing and the leg reddened with
  # "the daemon died while booting". A schedule-dependent red the push pipeline
  # never mirrored (pipeline 1052 green, the PR pipeline 1053 on the same sha
  # red). Derived from $BASE so DUPLEX_BASE actually retargets the daemon, and
  # loopback-only because the harness asserts on the daemon it started.
  case "$BASE" in
    http://127.0.0.1:*|http://localhost:*) ;;
    *) fail "DUPLEX_BASE must be a loopback URL (got '$BASE'); this leg boots the daemon it asserts on" ;;
  esac
  BOOT_PORT=${BASE##*:}
  case "$BOOT_PORT" in
    ''|*[!0-9]*) fail "cannot read a port from DUPLEX_BASE '$BASE'" ;;
  esac
  echo "duplex-e2e: daemon binding :$BOOT_PORT (from DUPLEX_BASE)"
  if [ -n "${DAEMON_JAR:-}" ]; then
    java -jar "$DAEMON_JAR" --server.port="$BOOT_PORT" > "$DAEMON_LOG" 2>&1 &
  elif [ -f .ci/chorux.jar ]; then
    java -jar .ci/chorux.jar --server.port="$BOOT_PORT" > "$DAEMON_LOG" 2>&1 &
  else
    echo "no staged daemon jar — falling back to bootRun (local manual run; CI stages .ci/chorux.jar)" >&2
    ./gradlew --no-daemon --project-cache-dir "${E2E_PROJECT_CACHE_DIR:-.gradle}" bootRun > "$DAEMON_LOG" 2>&1 &
  fi
  DAEMON_PID=$!
  deadline=$((SECONDS + 420))
  until curl -sf -m 5 "$BASE/actuator/health" >/dev/null 2>&1; do
    kill -0 "$DAEMON_PID" 2>/dev/null || { tail -40 "$DAEMON_LOG"; fail "the daemon died while booting"; }
    [ "$SECONDS" -lt "$deadline" ] || { tail -40 "$DAEMON_LOG"; fail "the daemon did not become healthy in 420s"; }
    sleep 2
  done
  echo "duplex-e2e: daemon healthy"
else
  curl -sf -m 5 "$BASE/actuator/health" >/dev/null || fail "no daemon at $BASE (DUPLEX_START_DAEMON=0)"
fi

# --------------------------------------------------------------- the seat ---
# Seated through the THIN tier (docs/14: one command, one nick, one injector —
# the tier E5 leaves untouched). The seats file this used to write is RETIRED:
# the exchange tier's seats exist only as sessions join them through the mouth,
# and that path is proved separately. One seat named listener, delivering
# through a hook that writes ONE FILE PER WAKE — so a wake is a file, and
# counting wakes is counting files. The command is expanded by the hook at wake
# time (the ear runs `sh -c <cmd>`), so no quotes are needed.
"$EAR" --base "$BASE" --room "$ROOM" --nick listener --state "$WORK/state" \
  --source poll --poll-every 1 \
  --inject "hook:f=\$(mktemp $FRAMES/frame.XXXXXX); cat > \$f" > "$EAR_LOG" 2>&1 &
EAR_PID=$!
deadline=$((SECONDS + 30))
until grep -q "polling" "$EAR_LOG" 2>/dev/null; do
  kill -0 "$EAR_PID" 2>/dev/null || { cat "$EAR_LOG"; fail "the ear died while seating"; }
  [ "$SECONDS" -lt "$deadline" ] || { cat "$EAR_LOG"; fail "the ear never started polling"; }
  sleep 1
done
echo "duplex-e2e: ear seated as @listener (poll tier, 1s)"

SPEAKER=$(mcp_session speaker)
mcp_call "$SPEAKER" join "{\"group\":\"$ROOM\",\"handle\":\"speaker\"}" >/dev/null
LISTENER=$(mcp_session listener)
mcp_call "$LISTENER" join "{\"group\":\"$ROOM\",\"handle\":\"listener\"}" >/dev/null

# ------------------------------------------- 1. the positive wake, verbatim --
ALPHA="DUPLEX-ALPHA please wake"
P0=$(poke_count); F0=$(frame_count)
say_as "$SPEAKER" speaker "@listener $ALPHA"
judge_phase "1/6 (naming the listener wakes once)" "room line from speaker: @listener $ALPHA"

# ------------------------------------- 2. both lines land, in pulse, once ----
GAMMA="DUPLEX-GAMMA listener speaking"
say_as "$LISTENER" listener "@speaker $GAMMA"
# the listener's line is spoken BY the listener, so it must ring nothing: the
# room is the record, so wait for it to appear in pulse (bounded), then judge.
deadline=$((SECONDS + 30))
aggregate=""
while :; do
  aggregate=$(mcp_call "$SPEAKER" pulse "{\"group\":\"$ROOM\"}")
  printf '%s' "$aggregate" | grep -q "$GAMMA" && break
  [ "$SECONDS" -lt "$deadline" ] || fail "the listener's line never appeared in pulse"
  sleep 1
done
for token in "$ALPHA" "$GAMMA"; do
  printf '%s' "$aggregate" | grep -q "$token" || fail "pulse does not carry '$token'"
  n=$(printf '%s' "$aggregate" | grep -o "$token" | wc -l | tr -d ' ')
  [ "$n" -eq 1 ] || fail "pulse carries '$token' $n times, want exactly 1"
done
echo "PASS 2/6: pulse carries both lines exactly once"
# and the listener's own line rang nothing — checked through the next barrier,
# so it cannot pass by being merely late.

# ------------------------------------------------ 3. a different handle -----
P0=$(poke_count); F0=$(frame_count)
say_as "$SPEAKER" speaker "@somebody-else DUPLEX-NEG-OTHER"
say_as "$SPEAKER" speaker "@listener DUPLEX-CTRL-1"
judge_phase "3/6 (another handle wakes nothing; control)" "room line from speaker: @listener DUPLEX-CTRL-1"

# --------------------------------------------- 4. the listener's own line ----
P0=$(poke_count); F0=$(frame_count)
say_as "$LISTENER" listener "@listener DUPLEX-NEG-SELF"
say_as "$SPEAKER" speaker "@listener DUPLEX-CTRL-2"
judge_phase "4/6 (own line wakes nothing; control)" "room line from speaker: @listener DUPLEX-CTRL-2"

# ----------------------------------------------------- 5. a quoted mention ---
P0=$(poke_count); F0=$(frame_count)
say_as "$SPEAKER" speaker "> @listener DUPLEX-NEG-QUOTED"
say_as "$SPEAKER" speaker "@listener DUPLEX-CTRL-3"
judge_phase "5/6 (a quoted mention wakes nothing; control)" "room line from speaker: @listener DUPLEX-CTRL-3"

# --------------------------------------------------------- 6. one all-call --
P0=$(poke_count); F0=$(frame_count)
EPSILON="DUPLEX-EPSILON all hands"
say_as "$SPEAKER" speaker "@all $EPSILON"
judge_phase "6/6 (one all-call wakes exactly once)" "room line from speaker: @all $EPSILON"

echo "duplex-e2e: GREEN — 6/6 (2 positive, 4 negative), $(frame_count) injector wake(s), $(poke_count) poke(s)"
