#!/usr/bin/env bash
# ci/stage-daemon-jar.sh — build the daemon bootJar ONCE and stage it.
#
# Every e2e leg that needs the daemon consumes `.ci/chorux.jar` from here;
# no leg forks its own gradle build. The reason is a lock, not style: CI
# steps share one workspace volume, and two concurrent gradle invocations
# (bootJar + bootRun, or test + bootJar) collide on the project-local
# `.gradle/<version>/fileHashes` lock — "Timeout waiting to lock file hash
# cache … in use by another process" — across containers. One build, many
# consumers, never two gradles at once: verify → this step → the e2e legs.
#
# The jar staged is the Spring Boot FAT jar, exactly one, or a loud refusal:
# the plain jar (`-plain.jar`, no manifest) sorts BEFORE the fat jar, so a
# bare glob picks it and the daemon dies with "no main manifest attribute".

set -euo pipefail

#
# ITS OWN PROJECT CACHE (the file-hash lock law's last leg). daemon-jar
# depends on verify, so in a well-ordered DAG the two never overlap — but
# verify and the e2e legs all default to the shared project-local `.gradle`,
# and a step that runs beside ANY of them (a re-run, a superseded pipeline
# whose pods are still draining, a sibling pipeline of the same commit)
# contends `.gradle/<version>/fileHashes` and dies with "Timeout waiting to
# lock file hash cache ... in use by another process". The two e2e legs
# already fixed exactly this by giving themselves a private cache dir
# (E2E_PROJECT_CACHE_DIR in .woodpecker.yml); this step is the one gradle
# user left on the shared default, so it gets the same treatment. The name is
# fixed here (not an env var) because the cache is an implementation detail
# of this one build, not of any seam a caller configures.
mkdir -p .ci

#
# A THROWAWAY BUILD TREE (the sibling-pipeline law, final form). The
# private project cache above was the first patch on this law, but the
# workspace volume is shared ACROSS pipelines too: the forge starts the
# push AND the PR pipeline for the same sha within a second of each other,
# and those siblings race not only on the project .gradle/ but on the
# build/ tree itself — the Kotlin incremental caches under build/kotlin
# ("Storage ... is already registered", "Could not close incremental
# caches") — which no project-cache-dir can separate. So this build runs
# in a pod-local copy of the checkout (mktemp -d, dies with the step):
# nothing it writes is visible to any sibling, no lock can be contended,
# and the staged jar is copied back into the shared .ci/ where the e2e
# legs consume it. The suite leg (verify) builds the same way for the
# same reason; the two builds stay one-per-pipeline as the DAG says.
BUILD_TREE=$(mktemp -d)
TAR_EXCLUDES=(
  --exclude=./.ci
  --exclude=./.git
  --exclude=./.kotlin
  --exclude=./build
  --exclude=./.gradle
  --exclude=./.gradle-daemon-jar
  --exclude=./.gradle-duplex-e2e
  --exclude=./.gradle-seat-identity-e2e
  --exclude=./ear/target
  --exclude=./ear/target-musl
  --exclude=./gateway/target
  --exclude=./gateway/target-musl
  --exclude=./bridge/target
  --exclude=./bridge/target-musl
  --exclude=./ci/__pycache__
)
tar -cf - "${TAR_EXCLUDES[@]}" . | tar -C "$BUILD_TREE" -xf -

( cd "$BUILD_TREE" && ./gradlew --no-daemon --project-cache-dir .gradle-daemon-jar bootJar )

mapfile -t CANDIDATES < <(ls "$BUILD_TREE/build/libs/"*.jar 2>/dev/null | grep -v -- '-plain\.jar$' | grep -v '\.original$')
if [ "${#CANDIDATES[@]}" -ne 1 ]; then
  echo "::error::stage-daemon-jar: want exactly one daemon fat jar in build/libs (found ${#CANDIDATES[@]}) — refuse to guess between jars"
  ls -la build/libs 2>/dev/null || true
  exit 1
fi
JAR=${CANDIDATES[0]}
[ -f "$JAR" ] || { echo "::error::stage-daemon-jar: candidate '$JAR' is not a file"; exit 1; }

cp "$JAR" .ci/chorux.jar
echo "stage-daemon-jar: staged $JAR -> .ci/chorux.jar ($(wc -c < .ci/chorux.jar) bytes)"
