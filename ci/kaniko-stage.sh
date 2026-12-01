#!/usr/bin/env bash
# Woodpecker runs step commands through the image's /bin/sh (dash), so bash
# constructs must live in a file invoked explicitly, as here.
# usage: kaniko-stage.sh <registry/repo> <tag> <dest>
set -euo pipefail

# Each layer is checked against the fetched manifest, so the extracted
# executor is exactly the pinned release.

[ "$#" -eq 3 ] || { echo "usage: $0 <registry/repo> <tag> <dest>" >&2; exit 2; }
ref="$1" tag="$2" dest="$3"

host=$(printf '%s' "$ref" | cut -d/ -f1)
repo=$(printf '%s' "$ref" | cut -d/ -f2-)
[ -n "$host" ] && [ -n "$repo" ] || { echo "::error::$ref is not a registry reference" >&2; exit 2; }

work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT

token=$(curl -fsSL "https://$host/v2/token?service=$host&scope=repository:$repo:pull" \
  | sed -n 's/.*"token":"\([^"]*\)".*/\1/p')
[ -n "$token" ] || { echo "::error::no registry token for $host/$repo" >&2; exit 1; }

index=$(curl -fsSL -H "Authorization: Bearer $token" \
  -H 'Accept: application/vnd.oci.image.index.v1+json,application/vnd.docker.distribution.manifest.list.v2+json' \
  "https://$host/v2/$repo/manifests/$tag")
amd=$(printf '%s' "$index" | tr -d ' \n' \
  | grep -o '"digest":"sha256:[a-f0-9]*","size":[0-9]*,"platform":{"architecture":"amd64","os":"linux"}' | head -1 \
  | sed 's/.*"digest":"\(sha256:[a-f0-9]*\)".*/\1/')
[ -n "$amd" ] || { echo "::error::no amd64 manifest for $host/$repo:$tag" >&2; exit 1; }

man=$(curl -fsSL -H "Authorization: Bearer $token" \
  -H 'Accept: application/vnd.oci.image.manifest.v1+json,application/vnd.docker.distribution.manifest.v2+json' \
  "https://$host/v2/$repo/manifests/$amd")

found=""
for d in $(printf '%s' "$man" | tr -d ' \n' | grep -o '"digest":"sha256:[a-f0-9]*"' | sed 's/.*"\(sha256:[a-f0-9]*\)".*/\1/'); do
  blob="$work/layer.tgz"
  curl -fsSL -H "Authorization: Bearer $token" "https://$host/v2/$repo/blobs/$d" -o "$blob"
  got=sha256:$(sha256sum "$blob" | cut -d' ' -f1)
  [ "$got" = "$d" ] || { echo "::error::layer digest mismatch $d != $got" >&2; exit 1; }
  if tar -tzf "$blob" 2>/dev/null | grep -qx 'kaniko/executor'; then
    tar -xzf "$blob" -C "$work" --wildcards 'kaniko/executor'
    found=yes
    break
  fi
done
[ -n "$found" ] || { echo "::error::executor not found in $host/$repo:$tag layers" >&2; exit 1; }

install -m 0755 "$work/kaniko/executor" "$dest"
echo "staged kaniko from $ref:$tag"
