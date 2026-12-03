#!/usr/bin/env bash
# ci/rust-build.sh <ear|bridge|gateway> <native|musl> — the single rust build body for
# the CI DAG. .woodpecker.yml carries one thin step per crate x target pair;
# the body lives here because a real woodpecker `matrix:` expands to separate
# WORKFLOWS (one per combination), which would fork this repo's single
# workflow: N kaniko pushes, N tag attempts, and release-assets /
# ci-failure-report unable to depend on steps in another workflow.
#
# Laws carried from the inline step bodies:
# - the whole body tees into .ci/<asset>-build.log (nothing after cargo is
#   log-blind — measured live)
# - native runs cargo test, musl does not (cross target, not runnable here)
# - musl gets its own CARGO_TARGET_DIR: concurrent native+musl builds of the
#   same crate would otherwise serialize on the target lock
# - smoke = run the artifact, expect the usage die (rc 2) + usage banner
# - native builds also MEASURE the glibc floor and refuse to ship above the
#   declared baseline (see GLIBC_BASELINE below): the build image's glibc is
#   what decides it, and the image is what drifts
set -euo pipefail

CRATE=${1:-}
TARGET=${2:-}
case "$CRATE" in ear|bridge|gateway) ;; *) echo "usage: $0 <ear|bridge|gateway> <native|musl>"; exit 2;; esac
case "$TARGET" in native|musl) ;; *) echo "usage: $0 <ear|bridge> <native|musl>"; exit 2;; esac

# The fleet's glibc baseline for release assets: native binaries must start on
# hosts as old as the Debian 11 / Ubuntu 20.04 class (glibc 2.31). Declared
# here and not inferred from the build image, because the image is the thing
# that drifts under us. Overridable per step for legs whose artifact is never
# released; release legs keep the default.
GLIBC_BASELINE=${GLIBC_BASELINE:-2.31}

# `timeout -v` names the kill in the log instead of leaving the output to just
# STOP mid-compilation (which reads as a compile error to whoever comes next).
# Not every timeout has the flag — busybox's does not, and this script is also
# run by hand — so probe it once rather than assume.
TO=(timeout)
if timeout -v 0 true >/dev/null 2>&1; then TO=(timeout -v); fi

SUF=""
if [ "$TARGET" = "musl" ]; then SUF="-musl"; fi
ASSET="$CRATE$SUF"

# ── the release version, resolved ONCE for both targets ──────────────────
# build.gradle.kts is the release's single source of truth: it names the
# image and the tag. The artifact must report the SAME string, so it is read
# here — the one place both the native and the musl leg pass through — and
# handed to the crate's build.rs. No crate-side default, no second pin: an
# ear that guesses its version cannot be told apart from a fixed one.
CHORUX_BUILD_VERSION=$(grep -E '^version = "' build.gradle.kts | head -1 | sed -E 's/.*"([^"]+)".*/\1/')
CHORUX_BUILD_VERSION=${CHORUX_BUILD_VERSION%-SNAPSHOT}
case "$CHORUX_BUILD_VERSION" in
  ''|*[!0-9.]*|*..*|.*|*.)
    echo "::error::cannot resolve the release version from build.gradle.kts (got '$CHORUX_BUILD_VERSION')"
    exit 1;;
esac
# three numeric fields, the shape build.rs enforces — one rule, stated once here
# and once there, never two different readings of the same string.
set -- $(echo "$CHORUX_BUILD_VERSION" | tr '.' ' ')
if [ $# -lt 3 ] || [ -z "$1" ] || [ -z "$2" ] || [ -z "$3" ]; then
  echo "::error::release version is not dotted-numeric (got '$CHORUX_BUILD_VERSION')"
  exit 1
fi
export CHORUX_BUILD_VERSION
echo "release version: $CHORUX_BUILD_VERSION (from build.gradle.kts)"

mkdir -p .ci
{
  # ── the base is deliberately old; the toolchain deliberately is not ───
  # The image pin exists for its GLIBC, not for its compiler: the floor comes
  # from the libc the linker resolves against, while the compiler is free to
  # be current. A frozen image therefore means a compiler that ages while the
  # crate moves — the pinned base ships a rustc a minor release behind what
  # the rest of this pipeline builds with, and that gap can only grow, because
  # the image is never rebuilt. Take current stable ON the pinned base: the
  # floor stays exactly where the pin put it, and the compiler stops drifting
  # into the past. Falls back to the image's own toolchain, loudly, if the
  # fetch fails.
  TC=""
  if rustup toolchain list 2>/dev/null | grep -q '^stable-'; then
    TC="+stable"
    echo "toolchain: pre-baked stable on the pinned base — $(rustc $TC --version 2>&1)"
  elif rustup toolchain install stable --profile minimal --no-self-update >/dev/null 2>&1; then
    TC="+stable"
    echo "toolchain: current stable on the pinned base — $(rustc $TC --version 2>&1)"
  else
    echo "::warning::could not fetch current stable on this base; building with the image's own $(rustc --version 2>&1)"
  fi

  # Use pre-baked dependency target cache when running inside Dockerfile.ci
  # (each container has its own writable overlay on /opt/cargo-target, so
  # concurrent pods never share a target lock). Fall back cleanly on stock images.
  if [ -d "/opt/cargo-target/${CRATE}-${TARGET}" ]; then
    export CARGO_TARGET_DIR="/opt/cargo-target/${CRATE}-${TARGET}"
    echo "cargo cache: using pre-baked $CARGO_TARGET_DIR"
  elif [ "$TARGET" = "musl" ]; then
    export CARGO_TARGET_DIR="$PWD/$CRATE/target-musl"
  else
    export CARGO_TARGET_DIR="$PWD/$CRATE/target"
  fi
  # Always refresh crate root mtime so Cargo never treats a git-checkout file
  # as older than the pre-baked stub artifact.
  [ -f "$CRATE/src/main.rs" ] && touch "$CRATE/src/main.rs"
  [ -f "$CRATE/src/lib.rs" ] && touch "$CRATE/src/lib.rs"

  # Budgets are generous and the kills are LOUD. A cold-cache release build of
  # this crate's dependency tree (tokio + rustls) runs for minutes on a busy
  # runner, and a bare `timeout N` that fires leaves a log which just STOPS
  # mid-compilation — indistinguishable from a compile error to anyone reading
  # it later. `timeout -v` names the kill, and the elapsed line says how close
  # the build came to the budget, so the next person diagnoses a timeout by
  # reading rather than by guessing.
  if [ "$TARGET" = "native" ]; then
    T0=$SECONDS
    "${TO[@]}" 1800 cargo $TC build --release --manifest-path "$CRATE/Cargo.toml"
    echo "cargo build finished in $((SECONDS - T0))s (budget 1800s)"
    # the crate's own unit tests are the ear-build steps' job; a job that only
    # needs the ARTIFACT (the duplex proof) sets RUST_BUILD_SKIP_TESTS=1 and
    # does not inherit an unrelated unit-test verdict
    if [ "${RUST_BUILD_SKIP_TESTS:-0}" != "1" ]; then
      "${TO[@]}" 1200 cargo $TC test --release --manifest-path "$CRATE/Cargo.toml"
      echo "cargo test finished, build+test ${SECONDS}s total"
    fi
    cp "$CARGO_TARGET_DIR/release/chorux-$CRATE" ".ci/$ASSET"
  else
    command -v musl-gcc >/dev/null 2>&1 || { apt-get update -qq && apt-get install -y -qq musl musl-tools >/dev/null; }
    rustup $TC target list --installed 2>/dev/null | grep -qx x86_64-unknown-linux-musl \
      || rustup $TC target add x86_64-unknown-linux-musl
    export CC_x86_64_unknown_linux_musl=musl-gcc
    # gcc, not musl-gcc, as the LINKER: rustc's musl sysroot supplies the
    # startup objects; musl-gcc as linker driver produces a PIE that crashes
    # in _start_c before main (reproduced on the workstation with a hello
    # world). gcc links the same objects into a static-PIE that runs.
    export CARGO_TARGET_X86_64_UNKNOWN_LINUX_MUSL_LINKER=gcc
    T0=$SECONDS
    "${TO[@]}" 2400 cargo $TC build --release --target x86_64-unknown-linux-musl --manifest-path "$CRATE/Cargo.toml"
    echo "cargo musl build finished in $((SECONDS - T0))s (budget 2400s)"
    cp "$CARGO_TARGET_DIR/x86_64-unknown-linux-musl/release/chorux-$CRATE" ".ci/$ASSET"
  fi
  set +e
  SMOKE=$(.ci/$ASSET 2>&1); RC=$?
  set -e
  [ "$RC" -eq 2 ] || { echo "::error::smoke failed: rc=$RC (want the usage die, rc 2)"; exit 1; }
  echo "$SMOKE" | grep -q "usage: chorux-$CRATE" || { echo "::error::smoke failed: no usage banner in output"; exit 1; }
  echo "smoke green: usage banner present, rc 2 ($TARGET)"

  # ── the version gate: the ARTIFACT reports the release ────────────────
  # The parse above proves the tree carries the version; this proves the
  # compiled binary does. A stale crate constant would pass the first and
  # fail here — that is exactly the defect this gate exists for. Only the
  # ear answers --version today; the bridge's own reporting is not wired.
  if [ "$CRATE" = "ear" ]; then
    GOT=$(.ci/$ASSET --version 2>&1) || true
    [ "$GOT" = "chorux-$CRATE $CHORUX_BUILD_VERSION" ] || {
      echo "::error::$ASSET does not report version $CHORUX_BUILD_VERSION (got: '$GOT')"; exit 1
    }
    echo "version green: $ASSET reports $CHORUX_BUILD_VERSION ($TARGET)"
  fi

  # ── the old-glibc demonstration, where the artifact is actually built ──
  # That smoke ran the binary inside the PINNED base, which is a real old-glibc
  # host class (Debian 11, glibc 2.31). So the run that proves the artifact
  # starts on an older host already happens here, in the same step that builds
  # it — a separate leg could only repeat it in another image on weaker
  # evidence, and every image it imported was a new way to fail for reasons
  # that had nothing to do with glibc. Printing the host's libc beside the
  # measured floor is what makes the claim checkable from the log alone: the
  # smoke ran on this libc, and the floor gate below shows what it needs.
  echo "smoke host libc: $(ldd --version 2>&1 | head -1)"
  echo "(the floor gate below is the enforcement; this run is the demonstration)"

  # ── the glibc floor gate (native only) ────────────────────────────────
  # A dynamically linked artifact inherits its floor from the glibc it was
  # LINKED against: every libc symbol the linker resolves is stamped with the
  # version that introduced it, and those stamps become hard runtime
  # requirements. A floating build-image tag therefore drifts the floor
  # silently — the artifact keeps building, keeps smoking green in CI on an
  # image that is always new enough, and only fails on a host old enough to
  # matter. Measure the floor and refuse to ship above the baseline.
  if [ "$TARGET" = "native" ]; then
    FLOOR=""
    if command -v readelf >/dev/null 2>&1; then
      FLOOR=$(readelf -V ".ci/$ASSET" 2>/dev/null \
              | grep -oE 'Name: GLIBC_[0-9.]+' | sed 's/^Name: GLIBC_//' \
              | sort -V | tail -1)
    fi
    if [ -z "$FLOOR" ] && command -v objdump >/dev/null 2>&1; then
      FLOOR=$(objdump -T ".ci/$ASSET" 2>/dev/null | grep -oE 'GLIBC_[0-9.]+' \
              | sed 's/^GLIBC_//' | sort -V | tail -1)
    fi
    [ -n "$FLOOR" ] || { echo "::error::cannot measure the glibc floor of $ASSET (no readelf/objdump, or no GLIBC needs recorded)"; exit 1; }
    echo "glibc floor: $ASSET requires GLIBC_$FLOOR (declared baseline GLIBC_$GLIBC_BASELINE)"
    # pass = the floor is AT OR BELOW the baseline, i.e. the baseline is the
    # highest of the two. (Getting this the other way round refuses every good
    # build and ships the bad one.)
    [ "$(printf '%s\n%s\n' "$GLIBC_BASELINE" "$FLOOR" | sort -V | tail -1)" = "$GLIBC_BASELINE" ] || {
      echo "::error::$ASSET requires GLIBC_$FLOOR, above the declared baseline GLIBC_$GLIBC_BASELINE"
      echo "::error::the glibc flavor would not start on the fleet's older hosts — pin this step's image back to a base at or below GLIBC_$GLIBC_BASELINE (an older base makes the linker stamp older versions; nothing in the crate has to change)"
      exit 1
    }
    echo "glibc floor green: $ASSET starts on any host with GLIBC_$GLIBC_BASELINE or newer"
  fi
} 2>&1 | tee ".ci/$ASSET-build.log"
