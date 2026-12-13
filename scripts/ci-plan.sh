#!/usr/bin/env bash
# Prints the levels (directory names, space-separated) a change can affect,
# so CI plays only those. Rules:
#   - a change under levels/<L>/ plays level L;
#   - documentation (*.md outside levels/, docs/, mkdocs.yml) plays nothing;
#   - anything else (Go code, the lab, scripts, the Python helper) is shared
#     and plays every level.
#
#   scripts/ci-plan.sh <base-ref>      compare HEAD with base-ref
#   scripts/ci-plan.sh --all           every level
#
# The same rules as Kafka Quest's scripts/ci-plan.sh, simplified until a
# second Act lands (then: an Act's own code plays only that Act).
set -euo pipefail

ROOT="$(cd "$(dirname "$0")/.." && pwd)"
cd "$ROOT"
all() { find levels -mindepth 1 -maxdepth 1 -type d -exec basename {} \; | sort -V | tr '\n' ' '; }

if [[ "${1:-}" == "--all" ]]; then
  all
  exit 0
fi
base="${1:?usage: $0 <base-ref>|--all}"
declare -A levels=()
while read -r f; do
  case "$f" in
    levels/*)
      l="${f#levels/}"
      levels["${l%%/*}"]=1
      ;;
    docs/* | mkdocs.yml | *.md) ;;
    *)
      all
      exit 0
      ;;
  esac
done < <(git diff --name-only "$base"...HEAD)
printf '%s\n' "${!levels[@]}" | sort -V | tr '\n' ' '
