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

mkdir -p .ci

./gradlew --no-daemon bootJar

mapfile -t CANDIDATES < <(ls build/libs/*.jar 2>/dev/null | grep -v -- '-plain\.jar$' | grep -v '\.original$')
if [ "${#CANDIDATES[@]}" -ne 1 ]; then
  echo "::error::stage-daemon-jar: want exactly one daemon fat jar in build/libs (found ${#CANDIDATES[@]}) — refuse to guess between jars"
  ls -la build/libs 2>/dev/null || true
  exit 1
fi
JAR=${CANDIDATES[0]}
[ -f "$JAR" ] || { echo "::error::stage-daemon-jar: candidate '$JAR' is not a file"; exit 1; }

cp "$JAR" .ci/chorux.jar
echo "stage-daemon-jar: staged $JAR -> .ci/chorux.jar ($(wc -c < .ci/chorux.jar) bytes)"
