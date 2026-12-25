#!/usr/bin/env bash
# Prints the level groups a change can affect, as a JSON list for a GitHub
# Actions matrix: [{"group":"act1","levels":"L1-first-query L2-..."}, ...].
# A group is an Act: CI plays each group on its own cluster, the groups in
# parallel, and the levels of a group one after another on one cluster.
# Rules:
#   - a change under levels/<L>/ plays level L;
#   - documentation (docs/, *.md, mkdocs.yml) and the hints and reviews
#     (spoilers/) play nothing: the static job's tests read them;
#   - unit tests, the text of `quest show` (internal/quest/brief.go, which a
#     test renders for every quest), and this script play nothing: the static
#     job runs them all. Nor does the lab workflow, which tries itself;
#   - code one Act owns (a file or directory named act<N>...) plays that Act;
#   - anything else (Go code, the lab, scripts, the Python helper) is shared
#     and plays every level.
#
#   scripts/ci-plan.sh <base-ref>      compare HEAD with base-ref
#   scripts/ci-plan.sh --all           every level
#   scripts/ci-plan.sh --levels "L1-first-query L3-..."
#
# The same rules as Kafka Quest's scripts/ci-plan.sh, by Act instead of by level.
set -euo pipefail

ROOT="$(cd "$(dirname "$0")/.." && pwd)"
cd "$ROOT"

# act_of prints the act of a level directory, from its level.yaml.
act_of() { sed -nE 's/^act: *([0-9]+).*/\1/p' "levels/$1/level.yaml"; }

declare -A picked=()
pick_all() { for d in levels/*/; do d="${d%/}"; picked["${d#levels/}"]=1; done; }
pick_act() { for d in levels/*/; do d="${d%/}"; d="${d#levels/}"; [[ "$(act_of "$d")" == "$1" ]] && picked["$d"]=1; done; }

case "${1:-}" in
  --all) pick_all ;;
  --levels) for l in ${2:-}; do picked["$l"]=1; done ;;
  "") echo "usage: $0 <base-ref>|--all|--levels \"...\"" >&2; exit 2 ;;
  *)
    while read -r f; do
      case "$f" in
        levels/*) l="${f#levels/}"; l="${l%%/*}"; [[ -d "levels/$l" ]] && picked["$l"]=1 ;;
        docs/* | spoilers/* | mkdocs.yml | *.md | .github/workflows/docs.yml | .github/workflows/lab.yml) ;;
        *_test.go | internal/quest/brief.go | scripts/ci-plan.sh) ;;
        */act[0-9]*) n=$(basename "$f" | sed -nE 's/^act([0-9]+).*/\1/p'); pick_act "$n" ;;
        *) pick_all; break ;;
      esac
    done < <(git diff --name-only "$1"...HEAD)
    ;;
esac

declare -A groups=()
for l in "${!picked[@]}"; do
  g="act$(act_of "$l")"
  groups["$g"]="${groups[$g]:-} $l"
done
out="["
sep=""
for g in $(printf '%s\n' "${!groups[@]}" | sort -V); do
  levels=$(tr ' ' '\n' <<<"${groups[$g]}" | grep . | sort -V | tr '\n' ' ' | sed 's/ $//')
  out+="$sep{\"group\":\"$g\",\"levels\":\"$levels\"}"
  sep=","
done
echo "$out]"
