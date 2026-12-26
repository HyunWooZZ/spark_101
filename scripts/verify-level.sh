#!/usr/bin/env bash
# Plays levels end to end with known code variants and checks that each
# quest passes or fails as expected. Used by CI to prove a level is fair:
# the starter code must fail, wrong variants must fail, and the reference
# solution must pass. Several levels run on the same cluster, one after
# another: a variant is a new Spark Connect session, not a new cluster.
#
#   scripts/verify-level.sh <level-dir-name>...    e.g. L1-first-query
#
# Expectations live in solutions/<level>/expect.txt, one per line:
#   <variant> <quest-id> pass|fail
# Variant "starter" is the code as shipped. Any other variant is a directory
# solutions/<level>/<variant>/ whose files are copied over levels/<level>/.
#
# Adapted from Kafka Quest's scripts/verify-level.sh.
set -euo pipefail

ROOT="$(cd "$(dirname "$0")/.." && pwd)"
cd "$ROOT"

# A variant is copied over the level and removed again with git checkout, which
# would take a learner's uncommitted work with it.
paths=()
for LEVEL in "$@"; do paths+=("levels/$LEVEL"); done
if (( ${#paths[@]} )) && [[ -n "$(git status --porcelain -- "${paths[@]}")" ]]; then
  echo "::error::uncommitted changes in these levels; commit or stash them first:" >&2
  git status --short -- "${paths[@]}" >&2
  exit 1
fi
# However this ends, the starter code comes back.
if (( ${#paths[@]} )); then trap 'git checkout -q -- "${paths[@]}"' EXIT; fi

failures=0
summary() {
  if [[ -n "${GITHUB_STEP_SUMMARY:-}" ]]; then
    echo "| $1 | $2 | $3 | $4 | ${5}s |" >>"$GITHUB_STEP_SUMMARY"
  fi
}
if [[ -n "${GITHUB_STEP_SUMMARY:-}" ]]; then
  printf '| variant | quest | want | got | took |\n|---|---|---|---|---|\n' >>"$GITHUB_STEP_SUMMARY"
fi

for LEVEL in "$@"; do
  LEVEL_DIR="$ROOT/levels/$LEVEL"
  SOL_DIR="$ROOT/solutions/$LEVEL"
  [[ -f "$SOL_DIR/expect.txt" ]] || { echo "::error::$SOL_DIR/expect.txt not found"; exit 1; }
  ran=0
  # The loop reads expectations on fd 3 and every command gets /dev/null as
  # stdin, so a command that reads stdin cannot swallow the expectations.
  while read -r variant quest want <&3; do
    [[ -z "$variant" || "$variant" == \#* ]] && continue
    ran=$((ran + 1))
    git checkout -q -- "levels/$LEVEL"
    if [[ "$variant" != "starter" ]]; then
      cp -R "$SOL_DIR/$variant/." "$LEVEL_DIR/"
    fi
    # Answers every NOTES.md section so the run is not blocked on predictions.
    sed -i.bak -E 's/^(## .+)$/\1\n\nfilled by verify-level.sh\n/' "$LEVEL_DIR/NOTES.md"
    rm -f "$LEVEL_DIR/NOTES.md.bak"

    echo "::group::$LEVEL $variant / $quest (want $want)"
    start=$SECONDS
    set +e
    bin/quest check "$quest" </dev/null
    code=$?
    set -e
    echo "::endgroup::"
    case "$code" in
      0) got=pass ;;
      2) got=fail ;;
      *) echo "::error::$variant / $quest: quest exited with $code (environment error)"; exit 1 ;;
    esac
    summary "$variant" "$quest" "$want" "$got" $((SECONDS - start))
    if [[ "$got" == "$want" ]]; then
      echo "✅ $variant / $quest: $got as expected"
    else
      echo "::error::$variant / $quest: got $got, want $want"
      failures=$((failures + 1))
    fi
  done 3<"$SOL_DIR/expect.txt"
  git checkout -q -- "levels/$LEVEL"
  want_runs=$(grep -cvE '^\s*(#|$)' "$SOL_DIR/expect.txt")
  if [[ $ran != "$want_runs" ]]; then
    echo "::error::$LEVEL: ran $ran of $want_runs expectations"
    exit 1
  fi
done
exit $((failures > 0))
