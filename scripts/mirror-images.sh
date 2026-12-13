#!/usr/bin/env bash
# Copies every third-party image the lab uses into this project's registry,
# $QUEST_REGISTRY/mirror/<path> (e.g. ghcr.io/hyunwoozz/mirror/library/postgres),
# with all its platforms. CI pulls them from there: k3s through the rewrites
# in scripts/cluster.sh (registry_config), docker build through the BASE
# build-arg. Docker Hub rate-limits anonymous pulls, and parallel CI jobs hit
# the limit (429, 2026-12-13).
#
# Images already mirrored are skipped, so this costs a few seconds when
# nothing changed. Needs Docker and a `docker login` to the registry.
#
#   QUEST_REGISTRY=ghcr.io/hyunwoozz scripts/mirror-images.sh
set -euo pipefail

ROOT="$(cd "$(dirname "$0")/.." && pwd)"
CRANE_IMAGE=gcr.io/go-containerregistry/crane:v0.21.5
: "${QUEST_REGISTRY:?set QUEST_REGISTRY, e.g. ghcr.io/hyunwoozz}"

# images lists the images of the lab's manifests and Dockerfiles.
images() {
  grep -hoE '^\s*image:\s*"?[^"[:space:]]+' "$ROOT"/k8s/*.yaml | sed -E 's/^\s*image:\s*"?//'
  grep -hoE '^FROM\s+(\$\{BASE\})?[^[:space:]]+' "$ROOT"/k8s/*/Dockerfile | sed -E 's/^FROM\s+(\$\{BASE\})?//'
}

# mirror_path is where an image goes under the mirror: Docker Hub's official
# images under library/, other registries without their host.
mirror_path() {
  local ref=$1 first=${1%%/*}
  if [[ "$ref" != */* ]]; then
    echo "library/$ref"
  elif [[ "$first" == *.* || "$first" == *:* ]]; then
    echo "${ref#*/}"
  else
    echo "$ref"
  fi
}

crane() {
  docker run --rm --user "$(id -u)" -e DOCKER_CONFIG=/cfg -v "$HOME/.docker:/cfg:ro" "$CRANE_IMAGE" "$@"
}

for src in $(images | grep -v '^IMAGE$' | sort -u); do
  dst="$QUEST_REGISTRY/mirror/$(mirror_path "$src")"
  if crane digest "$dst" >/dev/null 2>&1; then
    echo "mirrored  $src"
  else
    echo "copying   $src -> $dst"
    # Parallel CI jobs copy the same image at once; a PUT that loses the
    # race fails although the image arrives. Done is done, whoever did it.
    for attempt in 1 2 3; do
      crane copy "$src" "$dst" && break
      crane digest "$dst" >/dev/null 2>&1 && break
      if (( attempt == 3 )); then
        echo "could not mirror $src" >&2
        exit 1
      fi
      sleep $((attempt * 5))
    done
  fi
done
