#!/usr/bin/env bash
# kaniko-run.sh — the release publication leg, with its whole body on a tee.
#
# usage: kaniko-run.sh <chorux|paw> <logfile>
#
# The log path is the step's, not this script's: the two legs share the
# pipeline's `.ci/` volume, so each names its own file (see .woodpecker.yml).
#
# Card f4e9a02c: the publication legs used to run their body straight through
# the engine's `/bin/sh -e` pipe. When they went red nobody could say why —
# kaniko's own output, the staging script's refusals and the gate's verdict
# all landed in a step log that died with the pod, and the failure reporter
# attached a log named after every OTHER leg. So the body runs here, in bash
# (the step image ships it), and everything it prints goes through
# `tee .ci/kaniko.log` before it reaches the step log. The reporter picks
# `.ci/*.log` up by glob and attaches it as `kaniko-failure.log`.
#
# Two laws the body is built around, both measured rather than assumed:
#
#   1. kaniko unpacks the Dockerfile's base image over THIS container's root
#      filesystem and `--cleanup` deletes what it unpacked. So nothing that
#      has to survive may live in the rootfs — the tee target and the staged
#      executor both sit under the workspace, and the fingerprinted sha is
#      recorded before the single build starts.
#   2. The registry is not anonymous-writable. The old body wrote an empty
#      `{"auths":{}}` credential file and pushed anonymously, which is why
#      every version-bumped release went red with the registry missing both
#      the version tag and the run's sha tag (card f4e9a02c, measured
#      2026-11-08). The credentials arrive as secrets and are read with
#      `printenv` — the engine's config compiler pre-expands dollar-brace
#      forms server-side, so a braced read never sees the runtime
#      environment.
#
# Every failure is named before it exits: a leg that dies here says what it
# was on the log the reporter attaches.

set -euo pipefail

[ "$#" -eq 2 ] || { echo "usage: $0 <chorux|paw> <logfile>" >&2; exit 2; }
LEG="$1"
LOGPATH="$2"

case "$LEG" in
  chorux)
    IMAGE=chorux
    CONTEXT="dir://$CI_WORKSPACE"
    DOCKERFILE=Dockerfile
    ;;
  paw)
    IMAGE=chorux-paw
    CONTEXT="dir://$CI_WORKSPACE/paw"
    DOCKERFILE="$CI_WORKSPACE/paw/Dockerfile"
    ;;
  gateway)
    IMAGE=chorux-gateway
    CONTEXT="dir://$CI_WORKSPACE/gateway"
    DOCKERFILE="$CI_WORKSPACE/gateway/Dockerfile"
    ;;
  *)
    echo "::error::kaniko-run.sh <chorux|paw|gateway> <logfile> — unknown leg $LEG" >&2
    exit 2
    ;;
esac

[ -n "$(printenv CI_WORKSPACE)" ] || { echo "::error::CI_WORKSPACE is not set — no build context" >&2; exit 1; }
cd "$(printenv CI_WORKSPACE)"
# `mkdir` first: a redirect into a missing directory reports even with stderr
# silenced, which once printed a false error into a green log.
mkdir -p "$(dirname "$LOGPATH")"
: > "$LOGPATH"

# From here down, every byte of the body is on the file too. `exec` keeps the
# shell as the writer, so the tee's exit status stays this script's verdict;
# the trap is what makes a mid-body death leave a marker rather than a log
# that just stops.
exec > >(tee -a "$LOGPATH") 2>&1
trap 'rc=$?; if [ "$rc" -ne 0 ]; then echo "::error::kaniko leg ($LEG) exited $rc — the lines above are the whole body"; fi; exit "$rc"' EXIT

echo "kaniko leg: $LEG — workspace $CI_WORKSPACE, commit $(printenv CI_COMMIT_SHA)"

# A step is a pod: no docker client, no socket. Kaniko is staged from its
# published image into the workspace (never the rootfs — see law 1 above);
# the script verifies every layer digest.
EXECUTOR="$CI_WORKSPACE/.ci/kaniko-$LEG"
bash ci/kaniko-stage.sh gcr.io/kaniko-project/executor v1.23.2-debug "$EXECUTOR"
"$EXECUTOR" version

# The exact-commit gate, same as tag-release: HEAD must be the commit this
# pipeline is for (peel-aware).
bash ci/release-gate.sh "$CI_WORKSPACE"

REGISTRY_HOST="$(printenv REGISTRY_HOST)"
[ -n "$REGISTRY_HOST" ] || { echo "::error::REGISTRY_HOST secret missing (this step runs on tag events — the secret's event mask must include tag)"; exit 1; }
if ! getent hosts "$REGISTRY_HOST" >/dev/null 2>&1; then
  [ -n "$(printenv REGISTRY_LAN_IP)" ] || { echo "::error::REGISTRY_HOST unresolvable and no REGISTRY_LAN_IP pin secret"; exit 1; }
  echo "$(printenv REGISTRY_LAN_IP) $REGISTRY_HOST" >> /etc/hosts
fi

VERSION=$(grep -E '^version = "' build.gradle.kts | head -1 | sed -E 's/.*"([^"]+)".*/\1/')
[ -n "$VERSION" ] || { echo "::error::could not parse version from build.gradle.kts"; exit 1; }
VERSION=${VERSION%-SNAPSHOT}
[ -n "$VERSION" ] || { echo "::error::empty version after snapshot strip"; exit 1; }
echo "publishing $REGISTRY_HOST/$IMAGE:$VERSION and $REGISTRY_HOST/$IMAGE:${CI_COMMIT_SHA}"

# Registry credentials: optional — stage basic auth if both REGISTRY_USER and
# REGISTRY_PASSWORD are provided, otherwise use empty auths for an internal
# registry that accepts unauthenticated LAN pushes.
REGISTRY_USER="$(printenv REGISTRY_USER || true)"
REGISTRY_PASSWORD="$(printenv REGISTRY_PASSWORD || true)"
mkdir -p /kaniko/.docker
if [ -n "$REGISTRY_USER" ] && [ -n "$REGISTRY_PASSWORD" ]; then
  printf '{"auths":{"%s":{"username":"%s","password":"%s"}}}' \
    "$REGISTRY_HOST" "$REGISTRY_USER" "$REGISTRY_PASSWORD" > /kaniko/.docker/config.json
  unset REGISTRY_PASSWORD
  echo "credentials: staged for $REGISTRY_HOST (user $REGISTRY_USER)"
else
  printf '{"auths":{}}' > /kaniko/.docker/config.json
  echo "credentials: anonymous auths for $REGISTRY_HOST"
fi

"$EXECUTOR" \
  --context "$CONTEXT" \
  --dockerfile "$DOCKERFILE" \
  --destination "$REGISTRY_HOST/$IMAGE:$VERSION" \
  --destination "$REGISTRY_HOST/$IMAGE:$CI_COMMIT_SHA" \
  --build-arg "GIT_SHA=$CI_COMMIT_SHA" \
  --build-arg "CHORUX_BUILD_VERSION=$VERSION" \
  --cache=true \
  --cache-repo "$REGISTRY_HOST/$IMAGE/cache" \
  --cleanup

# kaniko destroys the rootfs after `--cleanup`, and `.ci/` is the one volume
# the engine keeps between steps. The tee writes the file live; a failed copy
# must never turn a published image red.
cp "$LOGPATH" "$CI_WORKSPACE/$LOGPATH" 2>/dev/null || true
echo "pushed $IMAGE:$VERSION and $IMAGE:$CI_COMMIT_SHA"
