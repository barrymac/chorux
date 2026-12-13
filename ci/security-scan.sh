#!/bin/sh
# security-scan.sh — the public-tree content leak scan. The .woodpecker.yml
# security-scan step and the public-export content guard (AGENTS.md) both judge
# by this file; the scan patterns below are the single source of truth for the
# leak classes.
#
# Usage: ci/security-scan.sh [ROOT]      (ROOT defaults to the current dir)
#        ci/security-scan.sh --controls [ROOT]
#          prove the scan can fail and can pass, then scan ROOT
#
# Exit status: 0 clean, 1 any match, 2 bad invocation, a failed control, or a
# pattern that could not be evaluated. The status is this script's own
# accumulator, never a pipeline tail's: under a shell without pipefail a
# `... | tee log` step reports tee's 0 and masks every failure, so no caller's
# invocation shape may decide the verdict. Deliberately no `set -e`: every
# pattern must run and a non-matching grep must not abort.
set -u
CONTROLS=0
if [ "${1:-}" = "--controls" ]; then
  CONTROLS=1
  shift
fi
ROOT=${1:-.}
SELF=$(cd "$(dirname "$0")" && pwd)/$(basename "$0")
OUT=${OUT:-/tmp/chorux-security-scan.out}

# The pattern list is excluded from its own scan (hand-reviewed, small). cards/
# is internal board state that never reaches the public tree (the export strips
# it via temp index and the filename/content guards verify); scanning it here
# would red every push on its sanctioned internal references. Every other file
# stays in scope.
scan() {
  [ -n "$2" ] || return 1
  : > "$OUT"
  # Batched grep, deliberately NOT via find -exec or xargs: BOTH collapse the
  # child's status and would let a scan that cannot run report success. Verified
  # in the CI image: busybox `xargs` rewrites any child exit 1-125 to 123, and
  # busybox `find -exec ... {} +` returns 1 for ANY child failure, so grep's
  # "could not run" (2) becomes indistinguishable from "no match" (1). That is
  # precisely the silent pass this script exists to prevent.
  # Instead: build the file list once, then run grep per file with its status
  # captured verbatim. -H prefixes each hit with its path.
  find . $PRUNE -type f ! -name '*.lock' ! -path './test/batteries/mutations.jsonl' ! -path './.ci/*' -print > "$OUT.list" 2> "$OUT.err"
  RC=$?
  if [ "$RC" -ne 0 ]; then
    echo "::error::security-scan could not enumerate files (find exit $RC)"
    head -3 "$OUT.err"
    SCAN_BROKEN=1
    return 1
  fi
  if [ ! -s "$OUT.list" ]; then
    echo "::error::security-scan enumerated no files; refusing a vacuous clean result"
    SCAN_BROKEN=1
    return 1
  fi
  # Status of the scan itself, captured verbatim: grep is run directly, never
  # behind xargs or find -exec, because BOTH rewrite the child's status (xargs:
  # any 1-125 becomes 123; find -exec +: any failure becomes 1), which would
  # turn "no match" (1) into "could not run" (2) or hide a real 2. Each file's
  # grep reports its own exit; 2 anywhere means the scan could not be trusted.
  : > "$OUT.rc"
  while IFS= read -r F; do
    [ -n "$F" ] || continue
    grep -IEn -e "$2" "$F" 2>> "$OUT.err" >> "$OUT"
    echo $? >> "$OUT.rc"
  done < "$OUT.list"
  RC=0
  while IFS= read -r one; do
    [ -n "$one" ] || continue
    if [ "$one" -gt 1 ]; then RC=2; fi
  done < "$OUT.rc"
  if [ "$RC" -gt 1 ]; then
    echo "::error::security-scan could not run pattern $1 (grep exit $RC)"
    head -3 "$OUT.err"
    SCAN_BROKEN=1
  elif [ -s "$OUT" ]; then
    # "quiet" defers the report: a caller with a documented exception gets to
    # judge the lines first, so the log never claims a leak the exception
    # then rescinds.
    MATCHES=1
    if [ "${3:-}" != "quiet" ]; then
      echo "::error::security-scan hit $1"
      cut -c1-60 "$OUT" | head -5
    fi
  fi
}

# run ROOT: every class, in order; returns 0 clean, 1 on any match, 2 if a
# pattern could not be evaluated at all.
run() {
  cd "$1" || return 2
  MATCHES=0
  SCAN_BROKEN=0
  # Prune list, reused verbatim by `scan`. Keeps the original excludes and adds
  # this script: it necessarily contains the pattern literals and the control
  # fixtures, so it is its own corpus.
  # Literal ( ) — NOT \( \): busybox find (the CI image) does not accept
  # backslash-escaped parens and exits with "unrecognized: \)", which silently
  # turned every pattern into "could not run". The parens survive unquoted
  # word-splitting, which is exactly what find wants.
  # Lockfiles use a quoted ! -name predicate at the find call site, so two
  # root-level lockfiles cannot expand into invalid find arguments. The exact
  # mutation corpus is excluded because it deliberately plants leak classes;
  # every sibling file remains in scope.
  #
  # EVERY gradle project cache is pruned, not just `.gradle`. The workflow
  # gives its steps private caches so they never contend the fileHashes lock
  # (E2E_PROJECT_CACHE_DIR for the two e2e legs, and stage-daemon-jar.sh's own
  # `.gradle-daemon-jar`), and those caches are CI scratch state — but they are
  # SCRATCH STATE THAT CARRIES THE INTERNAL FORGE. A project cache records the
  # repositories it resolved from and the accounts that touched it:
  #
  #   .gradle-daemon-jar/<ver>/executionHistory/executionHistory.bin
  #     → repos=https://reg.<internal-fqdn>/... , author=<user>@<internal-fqdn>
  #
  # `.gradle` was pruned and `.gradle-daemon-jar` was not, so the scan read the
  # new caches and hit the private-address rule on `coining\.it`. Worse, it was
  # a RACE: security-scan depends on verify alone, while the e2e legs that mint
  # their caches run concurrently, so the scan passed or failed depending on
  # which pod got there first — measured live on 2026-12-04 by planting a real
  # descriptor shape under .gradle-daemon-jar and watching the scan refuse with
  # "hit private-address: repos=https://reg." — the push pipeline, where those
  # legs are skipped by their `branch: main` filter, stayed green throughout.
  # `-name .gradle` covers the default cache; the private per-step caches are
  # named individually rather than by a `.gradle-*` glob: $PRUNE is word-split
  # unquoted at the find call site, and this image's find does NOT unescape a
  # `\*` that survived splitting (verified — it matched nothing), while an
  # unescaped `*` would be shell-expanded before find ever saw it. A named
  # list is the only spelling that behaves the same under both. Keep it in step
  # with E2E_PROJECT_CACHE_DIR in .woodpecker.yml and the cache dir in
  # ci/stage-daemon-jar.sh; .gitignore already lists the same three.
  # `.kotlin` is the same class and was the LAST unpruned cache: verify runs
  # gradle, gradle's Kotlin compile step leaves a daemon session file under
  # .kotlin/sessions/ whose lock names the ABSOLUTE workspace path —
  # `/woodpecker/src/<forge-fqdn>/owner/repo` — and the forge FQDN carries a
  # private address. Measured on this tree: a session file naming that path
  # makes the scan refuse "hit private-address" on the post-verify tree and
  # pass once it is pruned. Since `security-scan` depends_on: [verify], the
  # scan only ever sees that file — which is why the red was PR-and-every-sha
  # shaped rather than a one-off. Generated build scratch, outside the public
  # export exactly like build/, target/ and the gradle caches.
  PRUNE="( -name build -o -name .gradle -o -name .gradle-daemon-jar -o -name .gradle-duplex-e2e -o -name .gradle-seat-identity-e2e -o -name .kotlin -o -name .git -o -name target -o -name cards ) -prune -o ( -name .woodpecker.yml -o -name security-scan.sh ) -prune -o"
  scan secret 'AKIA[0-9A-Z]{16}'
  scan secret '-----BEGIN RSA PRIVATE KEY'
  scan secret '-----BEGIN PRIVATE KEY'
  scan secret '-----BEGIN OPENSSH PRIVATE KEY'
  scan secret 'xox[baprs]-'
  scan secret 'ghp_[A-Za-z0-9]{36}'
  scan secret 'sk-[A-Za-z0-9]{20}'
  scan secret 'Bearer eyJ[A-Za-z0-9_-]{20,}'
  scan private-address '192\.168\.[0-9]+'
  scan private-address '172\.1[6-9]\.[0-9]+'
  scan private-address '10\.[0-9]+\.[0-9]+\.[0-9]+'
  scan private-address '172\.2[0-9]\.[0-9]+'
  scan private-address '172\.3[01]\.[0-9]+'
  scan private-address '10\.[0-9]+\.[0-9]+\.([^0-9]|$)'
  scan private-address 'coining\.it'
  scan private-name 'brockenhurst'
  scan private-name 'swarm\.local'
  scan private-name 'whisper-watch'
  scan internal-dns '\.svc([:/]|$)'
  scan internal-dns '\.internal([.:/]|$)'
  scan internal-dns '\.cluster\.local([.:/]|$)'
  scan local-path '/home/barry'
  # A pasted Card: header is leak-shaped; arbitrary UUIDs are valid room,
  # session and message identifiers and are intentionally not scanned here.
  scan card-id 'Card:[[:space:]]*`?[0-9a-f]{8}-[0-9a-f]{4}'

  # onticfabric — the ONLY sanctioned public-content exception, and it is
  # narrow: exactly two shapes are permitted, both documented on the public
  # site itself. (1) The product URL: https://onticfabric.com with an optional
  # path segment and/or #fragment (the CE pilot CTA). (2) The bare domain
  # "onticfabric.com" used as visible link text, i.e. not followed by a word
  # character, so it can never be the prefix of a longer name. Everything else
  # stays banned and still fails the scan: repo slugs (onticfabric-ci), other
  # subdomains, paths of three or more segments, "onticfabric" as a bare word,
  # and onticfabric.com.anything.
  ONTICFABRIC_URL='https://onticfabric\.com(/[A-Za-z0-9._~-]+)?(/?#[A-Za-z0-9._~-]+)?'
  ONTICFABRIC_TEXT='onticfabric\.com(/[A-Za-z0-9._~-]+)?(/?#[A-Za-z0-9._~-]+)?'
  ONTICFABRIC_STATE=$MATCHES
  scan onticfabric 'onticfabric' quiet
  if [ "$MATCHES" -ne "$ONTICFABRIC_STATE" ]; then
    # The raw scan above reports every onticfabric line, including sanctioned
    # ones, so its "hit" line is retracted here when the exception absorbs
    # them: the log must not claim a leak the exception then rescinds.
    # Each sanctioned shape is emptied out; whatever line still contains
    # "onticfabric" after both reductions is a leak. busybox sed -E refuses
    # both backreferences and this pattern's parenthesis, so the reduction is
    # done in awk, which is in the CI image and behaves identically under ash.
    # If the reduction itself errors the filter refuses to judge rather than
    # passing lines it never inspected.
    LEAKS=$(awk -v u="$ONTICFABRIC_URL" -v t="$ONTICFABRIC_TEXT" -v r='[A-Za-z0-9._~/#?&=-]' '
      function strip_sanctioned(line, re, left_bad, start, finish, left, right) {
        while (match(line, re)) {
          start = RSTART
          finish = start + RLENGTH - 1
          left = substr(line, start - 1, 1)
          right = substr(line, finish + 1, 1)
          if ((left != "" && left ~ left_bad) || (right != "" && right ~ r)) {
            BAD = 1
            return line
          }
          line = substr(line, 1, start - 1) substr(line, finish + 1)
        }
        return line
      }
      {
        BAD = 0
        line = strip_sanctioned($0, u, "[A-Za-z0-9_.-]")
        if (!BAD) line = strip_sanctioned(line, t, "[A-Za-z0-9_./-]")
        if (BAD || line ~ /onticfabric/) print
      }
    ' "$OUT" 2> "$OUT.err")
    AWK_RC=$?
    if [ -s "$OUT.err" ] || [ "$AWK_RC" -ne 0 ]; then
      echo "::error::security-scan could not evaluate the onticfabric exception"
      head -3 "$OUT.err"
      SCAN_BROKEN=1
    elif [ -z "$LEAKS" ]; then
      MATCHES=$ONTICFABRIC_STATE
      echo "::notice::security-scan: every onticfabric reference sits in a sanctioned public URL"
    else
      echo "::error::security-scan hit onticfabric outside the sanctioned public URL"
      printf '%s\n' "$LEAKS" | cut -c1-60 | head -5
    fi
  fi

  if [ "$SCAN_BROKEN" -eq 1 ]; then
    return 2
  fi
  if [ "$MATCHES" -eq 0 ]; then
    echo "security-scan clean: no secret-shaped or private-address literals, no internal names"
  fi
  return "$MATCHES"
}

if [ "$CONTROLS" -eq 1 ]; then
  DIR=$(mktemp -d)
  trap 'rm -rf "$DIR"' EXIT INT TERM
  mkdir -p "$DIR/leak" "$DIR/clean"
  printf '%s\n' 'db pin 10.0.0.7' > "$DIR/leak/leak.txt"
  printf '%s\n' 'AKIAABCDEFGHIJKLMNOP' >> "$DIR/leak/leak.txt"
  printf '%s\n' 'repo slug acme-onticfabric-ci lives here' >> "$DIR/leak/leak.txt"
  printf '%s\n' 'Chorux is built by [Ontic Fabric](https://onticfabric.com) and proven on' > "$DIR/clean/clean.md"
  printf '%s\n' 'pilots at [onticfabric.com/#pilot](https://onticfabric.com/#pilot), (onticfabric.com/coining),' >> "$DIR/clean/clean.md"
  printf '%s\n' 'and [again](https://onticfabric.com/#pilot) or [mirror](https://onticfabric.com/coining).' >> "$DIR/clean/clean.md"
  printf '%s\n' 'onticfabric.com/#pilot is the public CTA' >> "$DIR/clean/clean.md"
  # CI's verify step generates this cache before the scan. Its Java package
  # names are not DNS names; the generated directory is outside the public
  # export just like build/ and target/, while source-room hostnames below
  # must remain hostile.
  mkdir -p "$DIR/clean/.gradle/configuration-cache"
  printf '%s\n' '<org.gradle.jvm.toolchain.internal.DefaultJavaLanguage' > "$DIR/clean/.gradle/configuration-cache/report.html"
  # The Kotlin daemon's session lock, the same class of scratch state: it names
  # the ABSOLUTE workspace path, and a CI workspace path carries the forge FQDN
  # (a private address). It lands in .kotlin/sessions under verify, which
  # security-scan depends on — the PR/every-sha red this prune closes.
  mkdir -p "$DIR/clean/.kotlin/sessions"
  printf '%s\n' '/woodpecker/src/10.0.0.7/owner/repo' > "$DIR/clean/.kotlin/sessions/kotlin-compiler-1.salive"
  expect_rc() {
    WANT=$1
    WHERE=$2
    LABEL=$3
    "$SELF" "$WHERE" >/dev/null 2>&1
    GOT=$?
    if [ "$GOT" -ne "$WANT" ]; then
      echo "::error::control failed: $LABEL exited $GOT, expected $WANT"
      exit 2
    fi
  }
  expect_rc 1 "$DIR/leak" 'leak fixture'
  expect_rc 0 "$DIR/clean" 'repeated sanctioned public URLs and link text'
  mkdir -p "$DIR/case" "$DIR/locks" "$DIR/empty" "$DIR/deep/a/b/c" "$DIR/tree/test/batteries"
  for BAD in 'staging.onticfabric.com' 'evilonticfabric.com' 'https://onticfabric.com/a/b' 'onticfabric.com.evil.io' 'http://onticfabric.com' 'room.backend.svc' 'room.internal' 'x.internal:5000' 'room.svc.cluster.local:8080'; do
    printf '%s\n' "$BAD" > "$DIR/case/input.md"
    expect_rc 1 "$DIR/case" "hostile boundary $BAD"
  done
  printf '%s\n' 'svc.example.io' 'cabinet.internal-ballast.info' 'cluster.local.example' > "$DIR/case/input.md"
  expect_rc 0 "$DIR/case" 'internal-DNS lookalikes'
  printf '%s\n' '10.0.0.7' > "$DIR/locks/leak.txt"
  touch "$DIR/locks/a.lock" "$DIR/locks/b.lock"
  expect_rc 1 "$DIR/locks" 'two root lockfiles cannot hide a planted leak'
  "$SELF" "$DIR/locks" > "$DIR/duplicate.log" 2>&1
  if [ "$?" -ne 1 ] || [ "$(grep -c '::error::security-scan hit private-address' "$DIR/duplicate.log")" -ne 1 ]; then
    echo '::error::control failed: a full private IPv4 address must be reported once'
    exit 2
  fi
  printf '%s\n' 'room.svc.cluster.local:8080' > "$DIR/case/input.md"
  "$SELF" "$DIR/case" > "$DIR/internal-duplicate.log" 2>&1
  if [ "$?" -ne 1 ] || [ "$(grep -c '::error::security-scan hit internal-dns' "$DIR/internal-duplicate.log")" -ne 1 ]; then
    echo '::error::control failed: a qualified internal DNS name must be reported once'
    exit 2
  fi
  expect_rc 2 "$DIR/empty" 'empty discovery refuses a vacuous clean result'
  printf '%s\n' 'deep canary 10.0.0.7' > "$DIR/deep/a/b/c/canary.md"
  expect_rc 1 "$DIR/deep" 'deep canary is scanned'
  printf '%s\n' 'room.internal' > "$DIR/tree/test/batteries/mutations.jsonl"
  printf '%s\n' 'public documentation' > "$DIR/tree/readme.md"
  expect_rc 0 "$DIR/tree" 'only the exact adversarial corpus is excluded'
  printf '%s\n' 'sibling canary 10.0.0.7' > "$DIR/tree/test/batteries/other.jsonl"
  expect_rc 1 "$DIR/tree" 'the fixture directory is not broadly excluded'
fi

run "$ROOT"
exit "$?"
