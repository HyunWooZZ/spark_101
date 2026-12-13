#!/usr/bin/env bash
# Records the runner's memory and the lab's pods every 5 seconds into
# .quest/ci-watch.log, for CI jobs that start the lab. If available memory
# drops under 1 GiB, it records the state once more and deletes the k3d
# cluster: a runner out of memory stops answering, and then GitHub keeps no
# logs at all, which hides the cause (two lab runs on 2026-12-13).
#
#   scripts/ci-watch.sh &      start in the background before `make up`
set -uo pipefail

ROOT="$(cd "$(dirname "$0")/.." && pwd)"
LOG="$ROOT/.quest/ci-watch.log"
mkdir -p "$(dirname "$LOG")"
k=(kubectl --request-timeout=5s -n spark)

while true; do
  avail=$(awk '/MemAvailable/ {print int($2/1024)}' /proc/meminfo)
  {
    echo "=== $(date -u +%H:%M:%S) MemAvailable ${avail} MiB, load $(cut -d' ' -f1-3 /proc/loadavg)"
    docker stats --no-stream --format '{{.Name}} {{.MemUsage}} {{.CPUPerc}}' 2>/dev/null
    "${k[@]}" get pods --no-headers 2>/dev/null | awk '{print "  " $1, $2, $3, $4}'
  } >>"$LOG"
  if ((avail < 1024)); then
    {
      echo "!!! MemAvailable ${avail} MiB: recording state and deleting the cluster"
      ps aux --sort=-rss | head -15
      "${k[@]}" get pods -o wide 2>/dev/null
      "${k[@]}" top pods 2>/dev/null
    } >>"$LOG"
    k3d cluster delete spark-quest >>"$LOG" 2>&1
    exit 0
  fi
  sleep 5
done
