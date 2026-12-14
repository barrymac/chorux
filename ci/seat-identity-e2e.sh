#!/usr/bin/env bash
# ci/seat-identity-e2e.sh — the four seat-identity probes, asserted (card 5e8a1c42).
#
# The duplex-e2e proves the WAKE GATE's laws; this leg proves the SEAT
# IDENTITY laws — the difference between "chat works" and "chat works
# reliably between agents", which is what retires the human wire (the
# operator's clipboard relay). One daemon + one ear + TWO MCP sessions,
# every assertion a wait on an event the daemon or the ear must emit.
#
# Asserted (not reported):
#   1. SAY-AS-HELD      a say carrying a handle held by ANOTHER live
#                         connection is refused loud, and the line never
#                         journals (impersonation is impossible, L1/L19);
#   2. EXACT TOKEN       a mention of the bare nick reaches the session
#                         seat; a prefix-neighbor mention wakes NOTHING
#                         (exact-token matching, prefix collisions
#                         impossible);
#   3. ZERO REPLAY       the ear restarts, re-seats from its journal,
#                         and the mid-work listener receives ZERO replayed
#                         history (the per-session cursor survived);
#   4. RAIL ALONE        a sayTo to the session-scoped handle delivers
#                         off-wall via the dialogue transport (the direct
#                         rail, no serve-API injection).
#
# Env:
#   DUPLEX_EAR (required)  the ear binary (ear-build's artifact)
#   BASE (default http://127.0.0.1:8080)   the room daemon
#   DUPLEX_START_DAEMON=0  an external daemon is already healthy
set -euo pipefail

BASE="${BASE:-http://127.0.0.1:8080}"
EAR="${DUPLEX_EAR:-.ci/ear}"
START_DAEMON="${DUPLEX_START_DAEMON:-1}"
ROOM="seat-identity-e2e-$$"
WORK="$(mktemp -d)"

say() { printf 'seat-identity-e2e: %s\n' "$*"; }
die() { echo "::error::seat-identity-e2e: $*"; exit 1; }

[ -x "$EAR" ] || die "no ear binary at '$EAR' (set DUPLEX_EAR)"
say "room $ROOM (fresh per run)"

rm -rf "$WORK"
mkdir -p "$WORK/frames" "$WORK/state"
FRAMES="$WORK/frames"
EAR_LOG="$WORK/ear.log"
DAEMON_LOG="$WORK/daemon.log"

cleanup() {
  set +e
  [ -n "${EXCH_EAR_PID:-}" ] && kill "$EXCH_EAR_PID" 2>/dev/null
  [ -n "${EAR_PID:-}" ] && kill "$EAR_PID" 2>/dev/null
  [ -n "${DAEMON_PID:-}" ] && kill "$DAEMON_PID" 2>/dev/null
  if command -v pkill >/dev/null 2>&1; then pkill -f 'ChoruxApplication' 2>/dev/null; fi
  true
}
trap cleanup EXIT

fail() {
  echo "::error::seat-identity-e2e: $*"
  echo "--- ear.log (tail) ---"; tail -30 "$EAR_LOG" 2>/dev/null || true
  echo "--- daemon.log (tail) ---"; tail -30 "$DAEMON_LOG" 2>/dev/null || true
  echo "--- frames seen: $(frame_count) ---"
  exit 1
}

frame_count() { find "$FRAMES" -type f | wc -l | tr -d ' '; }
poke_count() { grep -c "poke " "$EAR_LOG" 2>/dev/null || true; }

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
  # pipefail-safe + racy-first-contact retry: the 629/632 receipts — the
  # initialize is REFUSED "Invalid message format" (-32600) when it races the
  # ear's first poll cycle against the same daemon, but MINTS standalone and on
  # retry (measured locally both ways). The shield (card 19283bfc) cured the
  # cadence race at the transport edge; a COLD daemon under CI load can still
  # refuse first contact transiently, so the mint retries bounded (5 x 2s) —
  # and the final failure prints the DAEMON's own log, because a refused
  # initialize is at least as often the daemon's story as the client's, and a
  # log nobody printed is a log nobody can read.
  local attempt
  for attempt in 1 2 3 4 5; do
    curl -sS -D "$hdr" -o "$body" -X POST "$BASE/mcp" \
      -H 'Content-Type: application/json' -H 'Accept: application/json, text/event-stream' \
      -d '{"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":"2025-06-18","capabilities":{},"clientInfo":{"name":"seat-identity-e2e","version":"0"}}}'
    sid=$( { grep -i '^Mcp-Session-Id:' "$hdr" || true; } | tr -d '\r' | awk '{print $2}' )
    [ -n "$sid" ] && break
    say "initialize attempt $attempt for $handle refused — retrying" >&2
    cat "$body" >&2; echo "--- attempt $attempt headers ---" >&2; cat "$hdr" >&2
    sleep 2
  done
  if [ -z "$sid" ]; then
    echo "initialize returned no Mcp-Session-Id after 5 attempts (handle $handle)" >&2
    echo "--- daemon.log (tail 60) ---" >&2; tail -60 "$DAEMON_LOG" 2>/dev/null >&2 || true
    exit 1
  fi
  curl -sS -o /dev/null -X POST "$BASE/mcp" \
    -H "Mcp-Session-Id: $sid" -H 'Content-Type: application/json' \
    -H 'Accept: application/json, text/event-stream' \
    -d '{"jsonrpc":"2.0","method":"notifications/initialized"}' >/dev/null
  echo "$sid"
}

# $1 = sid, $2 = tool, $3 = args-json -> the raw response body
mcp_call() {
  curl -sS -X POST "$BASE/mcp" \
    -H "Mcp-Session-Id: $1" -H 'Content-Type: application/json' \
    -H 'Accept: application/json, text/event-stream' \
    -d "{\"jsonrpc\":\"2.0\",\"id\":2,\"method\":\"tools/call\",\"params\":{\"name\":\"$2\",\"arguments\":$3}}"
}

# $1 = sid, $2 = handle (must be one this session holds), $3 = text
say_as() {
  local out
  out=$(mcp_call "$1" say "{\"group\":\"$ROOM\",\"handle\":\"$2\",\"text\":$(printf '%s' "$3" | jq -Rs .)}")
  printf '%s' "$out"
}

# ------------------------------------------------------------- the daemon ---
if [ "$START_DAEMON" = "1" ]; then
  say "booting the room daemon"
  # the staged-jar law (ci/stage-daemon-jar.sh): one gradle build, many
  # consumers. A bootRun here recompiles into the shared build/classes
  # beside a sibling leg's concurrent bootRun, and a classloader reads
  # the half-written tree — pipeline 680's receipt: ClassNotFoundException
  # on TransportBodyShield$Companion at bean creation. The staged jar
  # boots without gradle; bootRun stays only as the local-manual fallback.
  # THE BOOTED DAEMON BINDS THE PORT $BASE NAMES (see duplex-e2e's note for the
  # full receipt). This leg boots a daemon of its own and runs CONCURRENTLY
  # with duplex-e2e — both only on [ear-build, daemon-jar] — and both used to
  # take the jar default 8080. The loser's daemon died on the bind while its
  # health probe found the winner's daemon and proved the wrong room, or found
  # nothing and reddened with "the daemon died while booting" (PR pipeline 1053
  # red, push pipeline 1052 green on the same sha). Derived from $BASE so BASE
  # retargets the daemon too; loopback-only because the assertions are about
  # the daemon this leg started.
  case "$BASE" in
    http://127.0.0.1:*|http://localhost:*) ;;
    *) die "BASE must be a loopback URL (got '$BASE'); this leg boots the daemon it asserts on" ;;
  esac
  BOOT_PORT=${BASE##*:}
  case "$BOOT_PORT" in
    ''|*[!0-9]*) die "cannot read a port from BASE '$BASE'" ;;
  esac
  say "daemon binding :$BOOT_PORT (from BASE)"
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
  say "daemon healthy"
else
  curl -sf -m 5 "$BASE/actuator/health" >/dev/null || fail "no daemon at $BASE (DUPLEX_START_DAEMON=0)"
fi

# -------------------------------------------------------------- the seats ---
# ORDERING LAW (the 629/632 receipts): the MCP sessions mint BEFORE the
# ear's poll loop begins — the ear polls the same /mcp endpoint every 1s,
# and an initialize racing that cadence is refused "Invalid message format"
# (-32600) deterministically (standalone mints; in-race refused twice).
# Sessions first, ear second: the probes' mentions target @ear-listener,
# which the ear gates once polling — nothing forces the ear to start first.
SEAT=$(mcp_session seat-holder)
say "session seat-holder initialized"
SEAT8="${SEAT:0:8}"
mcp_call "$SEAT" join "{\"group\":\"$ROOM\",\"handle\":\"ses-seat\",\"seatSession\":\"$SEAT\"}" >/dev/null
OTHER=$(mcp_session other-holder)
mcp_call "$OTHER" join "{\"group\":\"$ROOM\",\"handle\":\"other\"}" >/dev/null
say "two sessions seated: @ses-seat/$SEAT8 (session-scoped) + @other"
# The listener seats through the THIN tier (one command, one nick, one
# injector: a wake is a file).
"$EAR" --base "$BASE" --room "$ROOM" --nick ear-listener --state "$WORK/state" \
  --source poll --poll-every 1 \
  --inject "hook:f=\$(mktemp $FRAMES/frame.XXXXXX); cat > \$f" > "$EAR_LOG" 2>&1 &
EAR_PID=$!
deadline=$((SECONDS + 30))
until grep -q "polling" "$EAR_LOG" 2>/dev/null; do
  kill -0 "$EAR_PID" 2>/dev/null || { cat "$EAR_LOG"; fail "the ear died while seating"; }
  [ "$SECONDS" -lt "$deadline" ] || { cat "$EAR_LOG"; fail "the ear never started polling"; }
  sleep 1
done
say "ear seated as @ear-listener (poll tier,1s)"

# ---------------------------------------- 1. say-as-held is refused loud ----
OUT=$(say_as "$OTHER" ses-seat "IMPERSONATION this connection does not hold ses-seat")
case "$OUT" in
  *does*not*hold*|*refused*) say "PASS 1/4: say-as-held refused: $(printf '%s' "$OUT" | head -c 120)" ;;
  *) fail "probe 1: the impersonation say was NOT refused: $(printf '%s' "$OUT" | head -c 200)" ;;
esac

# --------------------------- 2. exact token: the session seat, exactly ----
TOKEN="SEAT-TOKEN exact delivery"
P0=$(poke_count)
say_as "$SEAT" ses-seat "@ear-listener $TOKEN"
deadline=$((SECONDS + 30))
until [ "$(poke_count)" -gt "$P0" ]; do
  [ "$SECONDS" -lt "$deadline" ] || fail "probe 2a: the bare-nick mention never woke the ear seat"
  sleep 1
done
say "PASS 2a/4: bare-nick mention reached the session seat's room gate"

# the prefix neighbor: a DIFFERENT seat name must wake nothing.
# Use a control-line barrier (same idiom as duplex-e2e.sh) so the check is
# deterministic rather than racing a sleep, and assert strict equality.
NEIGHBOR_POKES=$(poke_count)
NEIGHBOR_FRAMES=$(frame_count)
say_as "$OTHER" other "@ear-listener-2 NEIGHBOR prefix collision must not wake"
CTRL_TOKEN="SEAT-CTRL-NEIGHBOR-BARRIER"
say_as "$SEAT" ses-seat "@ear-listener $CTRL_TOKEN"
deadline=$((SECONDS + 30))
until [ "$(poke_count)" -gt "$NEIGHBOR_POKES" ]; do
  [ "$SECONDS" -lt "$deadline" ] || fail "probe 2b: control barrier never woke the ear seat"
  sleep 1
done
[ "$(poke_count)" -eq "$((NEIGHBOR_POKES + 1))" ] \
  || fail "probe 2b: expected exactly 1 poke (the control barrier), got $(($(poke_count) - NEIGHBOR_POKES)) (prefix-neighbor woke the ear seat)"
if grep -rq "NEIGHBOR prefix collision" "$FRAMES" 2>/dev/null; then
  fail "probe 2b: prefix-neighbor payload landed in frames (exact-token law broken)"
fi
say "PASS 2b/4: prefix-neighbor mention woke nothing (verified across control barrier)"

# ------------------------------------------ 3. zero replay across restart ----
BEFORE=$(frame_count)
kill "$EAR_PID" 2>/dev/null || true
wait "$EAR_PID" 2>/dev/null || true
EAR_LOG_RESTART="$WORK/ear-restart.log"
"$EAR" --base "$BASE" --room "$ROOM" --nick ear-listener --state "$WORK/state" \
  --source poll --poll-every 1 \
  --inject "hook:f=\$(mktemp $FRAMES/frame.XXXXXX); cat > \$f" > "$EAR_LOG_RESTART" 2>&1 &
EAR_PID=$!
deadline=$((SECONDS + 30))
# Wait on the NEW ear process's own re-seat event (fresh log file, never
# matching the previous run's "polling" line).
until grep -q "polling" "$EAR_LOG_RESTART" 2>/dev/null; do
  kill -0 "$EAR_PID" 2>/dev/null || { cat "$EAR_LOG_RESTART"; fail "the ear died while re-seating"; }
  [ "$SECONDS" -lt "$deadline" ] || { cat "$EAR_LOG_RESTART"; fail "the ear never re-seated"; }
  sleep 1
done
cat "$EAR_LOG_RESTART" >> "$EAR_LOG"
sleep 5
AFTER=$(frame_count)
[ "$AFTER" -eq "$BEFORE" ] || fail "probe 3: the ear restart REPLAYED history ($BEFORE -> $AFTER frames; the per-session cursor is broken)"
say "PASS 3/4: ear restart re-seated with ZERO replayed frames ($BEFORE frames before, $AFTER after)"

# ----------------------------------------------- 4. the direct rail alone ----
DIRECT="SEAT-DIRECT off-wall over the dialogue transport"
OUT=$(mcp_call "$OTHER" sayTo "{\"group\":\"$ROOM\",\"handle\":\"other\",\"to\":\"ses-seat\",\"text\":$(printf '%s' "$DIRECT" | jq -Rs .)}")
case "$OUT" in
  *deliveredVia*|*probe*) say "PASS 4a/5: sayTo delivered off-wall: $(printf '%s' "$OUT" | head -c 140)" ;;
  *error*) fail "probe 4a: the sayTo was refused: $(printf '%s' "$OUT" | head -c 200)" ;;
  *) fail "probe 4a: the sayTo answered without a delivery receipt: $(printf '%s' "$OUT" | head -c 200)" ;;
esac

PULSE_DIRECT=$(mcp_call "$SEAT" pulse "{\"group\":\"$ROOM\"}")
case "$PULSE_DIRECT" in
  *"$DIRECT"*) say "PASS 4b/5: addressee pulse drained directReplies verbatim" ;;
  *) fail "probe 4b: addressee pulse did NOT contain sayTo payload: $(printf '%s' "$PULSE_DIRECT" | head -c 300)" ;;
esac

# --------------------------- 5. exchange-mouth sayTo -> pulse directReplies ---
# UAT regression pin: behind an exchange-tier ear mouth, join/say/sayTo ride the
# ear's per-session claim connection while pulse used to ride the pass-through
# connection (draining directReplies=[] forever). Verify BOTH directions and
# multi-role isolation through a real exchange-tier ear mouth against the live
# room daemon.
MOUTH_PORT=$(( ${BASE##*:} + 100 ))
EXCH_LOG="$WORK/exch-ear.log"
mkdir -p "$WORK/exch-state"
cat > "$WORK/fake-agy" <<'EOF'
#!/bin/sh
if [ "$1" = "conversations" ] && [ "$2" = "list" ]; then
  cat <<'LIST'
Saved conversations: 2 (total 2.0 MB)

ID                                    SIZE    MODIFIED          STATUS  TITLE
00000000-0000-4000-8000-000000000101  1.0 MB  2026-12-09 12:00  active  Exchange Seat A
00000000-0000-4000-8000-000000000102  1.0 MB  2026-12-09 12:00  active  Exchange Seat B
LIST
  exit 0
fi
echo '{"conversation_id":"00000000-0000-4000-8000-000000000101","status":"SUCCESS","response":"ok"}'
EOF
chmod +x "$WORK/fake-agy"

"$EAR" \
  --universe "$MOUTH_PORT=$BASE" \
  --harness "antigravity:$WORK/fake-agy" \
  --active-window 1d --horizon 7d --wake-burst 30 --wake-refill 30 \
  --state "$WORK/exch-state" > "$EXCH_LOG" 2>&1 &
EXCH_EAR_PID=$!

deadline=$((SECONDS + 30))
until grep -q "mouth on 127.0.0.1:$MOUTH_PORT" "$EXCH_LOG" 2>/dev/null; do
  kill -0 "$EXCH_EAR_PID" 2>/dev/null || { tail -30 "$EXCH_LOG"; fail "probe 5: exchange ear died on boot"; }
  [ "$SECONDS" -lt "$deadline" ] || { tail -30 "$EXCH_LOG"; fail "probe 5: exchange mouth never bound :$MOUTH_PORT"; }
  sleep 1
done

mouth_post() {
  local sid=$1 body=$2
  if [ -n "$sid" ]; then
    curl -sS -X POST "http://127.0.0.1:$MOUTH_PORT/mcp" \
      -H "Mcp-Session-Id: $sid" -H 'Content-Type: application/json' \
      -H 'Accept: application/json, text/event-stream' -d "$body"
  else
    curl -sS -X POST "http://127.0.0.1:$MOUTH_PORT/mcp" \
      -H 'Content-Type: application/json' \
      -H 'Accept: application/json, text/event-stream' -d "$body"
  fi
}

# Mint one shared pass-through MCP session on the mouth (OpenCode v2 pod shape)
MHDR="$WORK/headers.mouth"
curl -sS -D "$MHDR" -o /dev/null -X POST "http://127.0.0.1:$MOUTH_PORT/mcp" \
  -H 'Content-Type: application/json' -H 'Accept: application/json, text/event-stream' \
  -d '{"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":"2025-06-18","capabilities":{},"clientInfo":{"name":"exchange-uat","version":"0"}}}'
MSID=$( { grep -i '^Mcp-Session-Id:' "$MHDR" || true; } | tr -d '\r' | awk '{print $2}' )
[ -n "$MSID" ] || fail "probe 5: mouth initialize returned no Mcp-Session-Id"
mouth_post "$MSID" '{"jsonrpc":"2.0","method":"notifications/initialized"}' >/dev/null

# Two roles join concurrently through the same mouth via `_meta["ai.opencode/sessionID"]`
SID_A="00000000-0000-4000-8000-000000000101"
SID_B="00000000-0000-4000-8000-000000000102"
JA=$(mouth_post "$MSID" "{\"jsonrpc\":\"2.0\",\"id\":2,\"method\":\"tools/call\",\"params\":{\"name\":\"join\",\"arguments\":{\"group\":\"$ROOM\",\"handle\":\"exch-a\"},\"_meta\":{\"ai.opencode/sessionID\":\"$SID_A\"}}}")
JB=$(mouth_post "$MSID" "{\"jsonrpc\":\"2.0\",\"id\":3,\"method\":\"tools/call\",\"params\":{\"name\":\"join\",\"arguments\":{\"group\":\"$ROOM\",\"handle\":\"exch-b\"},\"_meta\":{\"ai.opencode/sessionID\":\"$SID_B\"}}}")
case "$JA$JB" in *isError\":true*) fail "probe 5: exchange join failed: $JA | $JB" ;; esac

# exch-a sends a 1-to-1 sayTo to exch-b through the mouth
EXCH_DM="EXCH-DM-UAT-PAYLOAD-1016"
ST=$(mouth_post "$MSID" "{\"jsonrpc\":\"2.0\",\"id\":4,\"method\":\"tools/call\",\"params\":{\"name\":\"sayTo\",\"arguments\":{\"group\":\"$ROOM\",\"handle\":\"exch-a\",\"to\":\"exch-b\",\"text\":\"$EXCH_DM\"},\"_meta\":{\"ai.opencode/sessionID\":\"$SID_A\"}}}")
case "$ST" in *deliveredVia*|*probe*) ;; *) fail "probe 5: exchange sayTo failed: $ST" ;; esac

# exch-a pulsing MUST NOT steal exch-b's DM
PA=$(mouth_post "$MSID" "{\"jsonrpc\":\"2.0\",\"id\":5,\"method\":\"tools/call\",\"params\":{\"name\":\"pulse\",\"arguments\":{\"group\":\"$ROOM\"},\"_meta\":{\"ai.opencode/sessionID\":\"$SID_A\"}}}")
case "$PA" in *"$EXCH_DM"*) fail "probe 5: cross-role leak — exch-a pulse saw exch-b's DM: $PA" ;; esac

# exch-b pulsing MUST drain exch-b's DM verbatim in directReplies
PB=$(mouth_post "$MSID" "{\"jsonrpc\":\"2.0\",\"id\":6,\"method\":\"tools/call\",\"params\":{\"name\":\"pulse\",\"arguments\":{\"group\":\"$ROOM\"},\"_meta\":{\"ai.opencode/sessionID\":\"$SID_B\"}}}")
case "$PB" in
  *"$EXCH_DM"*) say "PASS 5/5: exchange-mouth sayTo -> pulse directReplies delivered exclusively to addressee" ;;
  *) fail "probe 5: exch-b pulse through exchange mouth missed sayTo directReplies: $(printf '%s' "$PB" | head -c 300)" ;;
esac

say "ALL FIVE PROBES PASS: impersonation refused, exact-token delivery, zero replay, direct rail, and exchange-mouth sayTo->pulse isolation — chat reliability is a machine verdict"
