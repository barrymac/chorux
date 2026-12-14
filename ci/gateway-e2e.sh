#!/usr/bin/env bash
# ci/gateway-e2e.sh — the one-MCP gateway, proven end to end.
#
# Two REAL room daemons (two universes — a universe is one daemon process,
# docs/17) + one gateway + one ear with ONE config, in one process tree, so
# the card's acceptance is exercised for real:
#
#   1. POSITIVE  one MCP session against the gateway's ONE /mcp door joins
#      and speaks in BOTH universes (universe as a first-class parameter,
#      stripped before either daemon hears the call);
#   2. POSITIVE  one ear, one seats.json, every seat's base pointing at the
#      gateway's /u/<universe> path: a line in universe A wakes seat A, a
#      line in universe B wakes seat B — the ear taps and gates both
#      universes through one gateway config;
#   3. NEGATIVE  a mention that belongs to the OTHER universe's listener
#      wakes nothing (universes stay separate);
#   4. NEGATIVE  an unknown universe refuses loud by name on every door:
#      tools/call isError, pinned MCP 404, SSE tap 404;
#   5. NEGATIVE  a different handle wakes nothing (the gate's own law, per
#      universe — the duplex-e2e proof, repeated through the router).
#
# Nothing here sleeps on a hope: every wait is on an event the daemon, the
# gateway, or the ear must emit (a log line, a file, an HTTP status).
#
# Env:
#   GATEWAY_E2E_DAEMON_JAR  the daemon fat jar to run twice (default: staged
#                          by ci/stage-daemon-jar.sh, .ci/chorux.jar)
#   GATEWAY_E2E_GATEWAY     gateway binary (default .ci/gateway, else gateway/target/debug/chorux-gateway)
#   GATEWAY_E2E_EAR         ear binary (default .ci/ear, else ear/target/debug/chorux-ear)
#   GATEWAY_E2E_PORT_A      universe alpha's daemon port (default 8180)
#   GATEWAY_E2E_PORT_B      universe beta's daemon port (default 8181)
#   GATEWAY_E2E_PORT_GW     the gateway's port (default 9190)
#   GATEWAY_E2E_WORK        scratch dir (default .ci/gateway-e2e)

set -euo pipefail

PORT_A=${GATEWAY_E2E_PORT_A:-8180}
PORT_B=${GATEWAY_E2E_PORT_B:-8181}
PORT_GW=${GATEWAY_E2E_PORT_GW:-9190}
WORK=${GATEWAY_E2E_WORK:-.ci/gateway-e2e}
GATEWAY=${GATEWAY_E2E_GATEWAY:-}
if [ -z "$GATEWAY" ]; then
  if [ -x .ci/gateway ]; then GATEWAY=.ci/gateway; else GATEWAY=gateway/target/debug/chorux-gateway; fi
fi
EAR=${GATEWAY_E2E_EAR:-}
if [ -z "$EAR" ]; then
  if [ -x .ci/ear ]; then EAR=.ci/ear; else EAR=ear/target/debug/chorux-ear; fi
fi
[ -x "$GATEWAY" ] || { echo "::error::gateway-e2e: no gateway binary at '$GATEWAY' (set GATEWAY_E2E_GATEWAY)"; exit 1; }
[ -x "$EAR" ] || { echo "::error::gateway-e2e: no ear binary at '$EAR' (set GATEWAY_E2E_EAR)"; exit 1; }

# A fresh room per run: the ear catches up the room's history ONCE on first
# boot, so rooms a previous run spoke in would replay as wakes. Unique rooms
# keep the first catch-up empty, which is what makes the wake assertions exact.
ROOM_A="gw-e2e-a-$$"
ROOM_B="gw-e2e-b-$$"

rm -rf "$WORK"
mkdir -p "$WORK/frames-a" "$WORK/frames-b" "$WORK/state-a" "$WORK/state-b" "$WORK/logs"
FRAMES_A="$WORK/frames-a"
FRAMES_B="$WORK/frames-b"
GW_LOG="$WORK/logs/gateway.log"
EAR_LOG="$WORK/logs/ear.log"
EAR_LOG_B="$WORK/logs/ear-b.log"
DAEMON_A_LOG="$WORK/logs/daemon-a.log"
DAEMON_B_LOG="$WORK/logs/daemon-b.log"

cleanup() {
  set +e
  [ -n "${EAR_PID:-}" ] && kill "$EAR_PID" 2>/dev/null
  [ -n "${EAR_PID_B:-}" ] && kill "$EAR_PID_B" 2>/dev/null
  [ -n "${GW_PID:-}" ] && kill "$GW_PID" 2>/dev/null
  [ -n "${DAEMON_A_PID:-}" ] && kill "$DAEMON_A_PID" 2>/dev/null
  [ -n "${DAEMON_B_PID:-}" ] && kill "$DAEMON_B_PID" 2>/dev/null
  true
}
trap cleanup EXIT

fail() {
  echo "::error::gateway-e2e: $*"
  echo "--- gateway.log (tail) ---"; tail -20 "$GW_LOG" 2>/dev/null || true
  echo "--- ear.log (tail) ---"; tail -20 "$EAR_LOG" 2>/dev/null || true
  echo "--- ear-b.log (tail) ---"; tail -20 "$EAR_LOG_B" 2>/dev/null || true
  echo "--- daemon-a.log (tail) ---"; tail -10 "$DAEMON_A_LOG" 2>/dev/null || true
  echo "--- daemon-b.log (tail) ---"; tail -10 "$DAEMON_B_LOG" 2>/dev/null || true
  exit 1
}

frame_count_a() { find "$FRAMES_A" -type f | wc -l | tr -d ' '; }
frame_count_b() { find "$FRAMES_B" -type f | wc -l | tr -d ' '; }
newest_frame_a() { ls -t "$FRAMES_A" | head -1; }
newest_frame_b() { ls -t "$FRAMES_B" | head -1; }

wait_until() { # COUNT_FN WANT LABEL
  local fn=$1 want=$2 label=$3 deadline=$((SECONDS + 90))
  while [ "$($fn)" -lt "$want" ]; do
    [ "$SECONDS" -lt "$deadline" ] || fail "timed out waiting for $label (have $($fn), want $want)"
    sleep 1
  done
}

mcp_session() { # against the gateway's ONE door -> echoes the Mcp-Session-Id
  local hdr="$WORK/headers.gw" body="$WORK/init.gw" sid
  curl -sS -D "$hdr" -o "$body" -X POST "http://127.0.0.1:$PORT_GW/mcp" \
    -H 'Content-Type: application/json' -H 'Accept: application/json, text/event-stream' \
    -d '{"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":"2025-06-18","capabilities":{},"clientInfo":{"name":"gateway-e2e","version":"0"}}}'
  sid=$(grep -i '^Mcp-Session-Id:' "$hdr" | tr -d '\r' | awk '{print $2}')
  [ -n "$sid" ] || { cat "$body"; fail "gateway initialize returned no Mcp-Session-Id"; }
  curl -sS -o /dev/null -X POST "http://127.0.0.1:$PORT_GW/mcp" -H 'Content-Type: application/json' \
    -H 'Accept: application/json, text/event-stream' -H "Mcp-Session-Id: $sid" \
    -d '{"jsonrpc":"2.0","method":"notifications/initialized"}'
  printf '%s' "$sid"
}

mcp_call() { # SESSION TOOL RAW_JSON_ARGUMENTS
  curl -sS -X POST "http://127.0.0.1:$PORT_GW/mcp" -H 'Content-Type: application/json' \
    -H 'Accept: application/json, text/event-stream' -H "Mcp-Session-Id: $1" \
    -d "{\"jsonrpc\":\"2.0\",\"id\":9,\"method\":\"tools/call\",\"params\":{\"name\":\"$2\",\"arguments\":$3}}"
}

say_as() { # SESSION UNIVERSE GROUP HANDLE TEXT
  mcp_call "$1" "say" "{\"universe\":\"$2\",\"group\":\"$3\",\"handle\":\"$4\",\"text\":\"$5\"}" >/dev/null
}

join_as() { # SESSION UNIVERSE GROUP HANDLE
  mcp_call "$1" "join" "{\"universe\":\"$2\",\"group\":\"$3\",\"handle\":\"$4\"}" >/dev/null
}

# ── the two universes: two daemon processes, one jar ────────────────────
JAR=${GATEWAY_E2E_DAEMON_JAR:-}
if [ -z "$JAR" ]; then
  # one build, many consumers, never two gradles at once (the file-hash
  # lock law — see ci/stage-daemon-jar.sh); locally this stages too
  bash ci/stage-daemon-jar.sh > "$WORK/logs/bootjar.log" 2>&1 || { tail -30 "$WORK/logs/bootjar.log"; fail "staging the daemon jar failed"; }
  JAR=.ci/chorux.jar
fi
[ -f "$JAR" ] || fail "no daemon jar at '$JAR' (set GATEWAY_E2E_DAEMON_JAR or let ci/stage-daemon-jar.sh build it)"

echo "gateway-e2e: universe alpha on :$PORT_A, universe beta on :$PORT_B (same jar, two processes)"
java -jar "$JAR" --server.port="$PORT_A" > "$DAEMON_A_LOG" 2>&1 &
DAEMON_A_PID=$!
java -jar "$JAR" --server.port="$PORT_B" > "$DAEMON_B_LOG" 2>&1 &
DAEMON_B_PID=$!
for spec in "alpha:$PORT_A" "beta:$PORT_B"; do
  name=${spec%%:*}; port=${spec##*:}
  deadline=$((SECONDS + 180))
  until curl -sf -m 5 "http://127.0.0.1:$port/actuator/health" >/dev/null 2>&1; do
    kill -0 "$DAEMON_A_PID" 2>/dev/null || { tail -40 "$DAEMON_A_LOG"; fail "daemon alpha died while booting"; }
    kill -0 "$DAEMON_B_PID" 2>/dev/null || { tail -40 "$DAEMON_B_LOG"; fail "daemon beta died while booting"; }
    [ "$SECONDS" -lt "$deadline" ] || { tail -40 "$DAEMON_A_LOG"; tail -40 "$DAEMON_B_LOG"; fail "daemon $name did not become healthy in 180s"; }
    sleep 2
  done
done
echo "gateway-e2e: both universes healthy"

# ── the one MCP surface ─────────────────────────────────────────────────
GATEWAY_LISTEN="127.0.0.1:$PORT_GW" \
GATEWAY_UNIVERSES="alpha=http://127.0.0.1:$PORT_A,beta=http://127.0.0.1:$PORT_B" \
  "$GATEWAY" > "$GW_LOG" 2>&1 &
GW_PID=$!
deadline=$((SECONDS + 30))
until grep -q "one MCP surface" "$GW_LOG" 2>/dev/null; do
  kill -0 "$GW_PID" 2>/dev/null || { cat "$GW_LOG"; fail "the gateway died while booting"; }
  [ "$SECONDS" -lt "$deadline" ] || { cat "$GW_LOG"; fail "the gateway never announced its surface"; }
  sleep 1
done
echo "gateway-e2e: gateway up — $(grep 'one MCP surface' "$GW_LOG" | head -1)"

# ── ACCEPTANCE 1: one session, one door, two universes ──────────────────
SESSION=$(mcp_session)
join_as "$SESSION" alpha "$ROOM_A" speaker
join_as "$SESSION" beta "$ROOM_B" speaker
join_as "$SESSION" alpha "$ROOM_A" listener-a
join_as "$SESSION" beta "$ROOM_B" listener-b
echo "gateway-e2e: one gateway session holds seats in BOTH universes"

say_as "$SESSION" alpha "$ROOM_A" speaker "GATEWAY-E2E-ALPHA hello from universe alpha"
say_as "$SESSION" beta "$ROOM_B" speaker "GATEWAY-E2E-BETA hello from universe beta"
for probe in "alpha:$ROOM_A:GATEWAY-E2E-ALPHA" "beta:$ROOM_B:GATEWAY-E2E-BETA"; do
  uni=${probe%%:*}; rest=${probe#*:}; room=${rest%%:*}; token=${rest##*:}
  deadline=$((SECONDS + 30))
  while :; do
    out=$(mcp_call "$SESSION" "pulse" "{\"universe\":\"$uni\",\"group\":\"$room\"}")
    printf '%s' "$out" | grep -q "$token" && break
    [ "$SECONDS" -lt "$deadline" ] || fail "the $token line never appeared in $uni's pulse"
    sleep 1
  done
  printf '%s' "$out" | grep -q "$token" || fail "pulse through the gateway does not carry $token"
done
echo "PASS 1/5: one MCP config joined and spoke in two universes in one session"

# ── ACCEPTANCE 2: two thin-tier ears, one per universe door, one gateway ──
# The seats file is RETIRED (docs/14: a seat exists only as a session joins
# through the mouth — card c7a37cc7's retirement made --config refuse loud
# with static-seat-pin-retired). Same proof, thin tier twice: every base is
# still the SAME gateway — only the /u/<universe> path differs — so the taps
# still ride the gateway's pinned doors and the ear binary stays unmodified.
"$EAR" --base "http://127.0.0.1:$PORT_GW/u/alpha" --room "$ROOM_A" --nick listener-a \
       --state "$WORK/state-a" --source sse \
       --inject "hook:f=\$(mktemp $FRAMES_A/frame.XXXXXX); cat > \$f" > "$EAR_LOG" 2>&1 &
EAR_PID=$!
"$EAR" --base "http://127.0.0.1:$PORT_GW/u/beta" --room "$ROOM_B" --nick listener-b \
       --state "$WORK/state-b" --source sse \
       --inject "hook:f=\$(mktemp $FRAMES_B/frame.XXXXXX); cat > \$f" > "$EAR_LOG_B" 2>&1 &
EAR_PID_B=$!
deadline=$((SECONDS + 60))
while [ "$(grep -c 'connected' "$EAR_LOG" 2>/dev/null || true)" -lt 1 ] || [ "$(grep -c 'connected' "$EAR_LOG_B" 2>/dev/null || true)" -lt 1 ]; do
  kill -0 "$EAR_PID" 2>/dev/null || { cat "$EAR_LOG"; fail "the alpha ear died while seating"; }
  kill -0 "$EAR_PID_B" 2>/dev/null || { cat "$EAR_LOG_B"; fail "the beta ear died while seating"; }
  [ "$SECONDS" -lt "$deadline" ] || { cat "$EAR_LOG" "$EAR_LOG_B"; fail "the ears never connected to BOTH universe taps (want 1 connection each)"; }
  sleep 1
done
echo "gateway-e2e: two thin-tier ears seated, taps in both universes through the one gateway"

A0=$(frame_count_a); B0=$(frame_count_b)
say_as "$SESSION" alpha "$ROOM_A" speaker "@listener-a GATEWAY-WAKE-A please wake"
wait_until frame_count_a $((A0 + 1)) "the alpha wake (ear seat A)"
say_as "$SESSION" beta "$ROOM_B" speaker "@listener-b GATEWAY-WAKE-B please wake"
wait_until frame_count_b $((B0 + 1)) "the beta wake (ear seat B)"
got_a=$(cat "$FRAMES_A/$(newest_frame_a)")
got_b=$(cat "$FRAMES_B/$(newest_frame_b)")
[ "$got_a" = "room line from speaker: @listener-a GATEWAY-WAKE-A please wake" ] || fail "alpha wake frame mismatch: [$got_a]"
[ "$got_b" = "room line from speaker: @listener-b GATEWAY-WAKE-B please wake" ] || fail "beta wake frame mismatch: [$got_b]"
echo "PASS 2/5: two thin-tier ears gate wakes from BOTH universes through the one gateway ($got_a | $got_b)"

# ── 3. universes stay separate: the other universe's listener wakes nothing ──
A1=$(frame_count_a); B1=$(frame_count_b)
say_as "$SESSION" alpha "$ROOM_A" speaker "@listener-b GATEWAY-CROSS wrong universe"
say_as "$SESSION" alpha "$ROOM_A" speaker "@listener-a GATEWAY-CROSS-CTRL-A"
wait_until frame_count_a $((A1 + 1)) "the control wake in alpha"
[ "$(frame_count_a)" -eq $((A1 + 1)) ] || fail "a mention of beta's listener woke something in alpha"
[ "$(frame_count_b)" -eq "$B1" ] || fail "a mention in universe alpha woke beta's seat — universes are crossing"
echo "PASS 3/5: a line in alpha naming beta's listener wakes nothing in either seat"

# ── 4. an unknown universe refuses loud, by name, on every door ────────
REFUSAL=$(mcp_call "$SESSION" "join" '{"universe":"prod","group":"g","handle":"h"}')
printf '%s' "$REFUSAL" | grep -q "no such universe: 'prod'" || fail "tools/call did not refuse 'prod' by name: $REFUSAL"
printf '%s' "$REFUSAL" | grep -q "configured: alpha, beta" || fail "the refusal does not name the configured set: $REFUSAL"
STATUS=$(curl -sS -o /dev/null -w '%{http_code}' -X POST "http://127.0.0.1:$PORT_GW/u/prod/mcp" \
  -H 'Content-Type: application/json' -H 'Accept: application/json, text/event-stream' \
  -d '{"jsonrpc":"2.0","id":1,"method":"initialize","params":{}}')
[ "$STATUS" = "404" ] || fail "pinned door on 'prod' answered $STATUS, want 404"
TAP=$(curl -sS -w '\n%{http_code}' "http://127.0.0.1:$PORT_GW/u/prod/rooms/g/events.stream")
printf '%s' "$TAP" | tail -1 | grep -q 404 || fail "SSE tap on 'prod' did not 404"
printf '%s' "$TAP" | grep -q "no such universe: 'prod'" || fail "SSE tap refusal does not name 'prod': $TAP"
echo "PASS 4/5: unknown universe refuses loud by name (isError + 404 + 404)"

# ── 5. the gate's own law, through the router: another handle wakes nothing ──
A2=$(frame_count_a)
say_as "$SESSION" alpha "$ROOM_A" speaker "@somebody-else GATEWAY-NEG-OTHER"
say_as "$SESSION" alpha "$ROOM_A" speaker "@listener-a GATEWAY-NEG-CTRL"
wait_until frame_count_a $((A2 + 1)) "the control wake (negative phase)"
[ "$(frame_count_a)" -eq $((A2 + 1)) ] || fail "a line naming another handle woke alpha's seat"
echo "PASS 5/5: another handle wakes nothing (gate law holds through the gateway)"

# ── release law: session end releases seats in EVERY universe ──────────
curl -sS -o /dev/null -X DELETE "http://127.0.0.1:$PORT_GW/mcp" \
  -H 'Accept: application/json, text/event-stream' -H "Mcp-Session-Id: $SESSION"
deadline=$((SECONDS + 30))
until grep -q "universe 'beta' session released" "$GW_LOG" 2>/dev/null; do
  [ "$SECONDS" -lt "$deadline" ] || fail "the gateway never released beta's underlying session"
  sleep 1
done
grep -q "universe 'alpha' session released" "$GW_LOG" || fail "the gateway never released alpha's underlying session"
echo "PASS release: DELETE on the one door released the underlying session in every universe"

echo "gateway-e2e: ALL PHASES GREEN"
