#!/usr/bin/env bash
# Smoke-tests the lab end to end on a running cluster (`make up`):
#   1. A Spark Connect client on this machine (pyspark-client, no JVM) writes
#      an Iceberg table through the Connect server into Lakekeeper and RustFS,
#      and reads the right answer back.
#   2. The server ran it on executor pods, and its event log, which the
#      referee will read, reached .quest/spark-events with the client's tag.
#   3. After the driver pod is killed, the operator brings the server back
#      and a new session reads the same table (L3's boss fight relies on it).
#   4. DuckDB, if installed, reads the table straight from the lake.
set -euo pipefail

ROOT="$(cd "$(dirname "$0")/.." && pwd)"
NS=spark
EVENTS="$ROOT/.quest/spark-events"
cd "$ROOT"

uv run python smoke/smoke.py write

executors=$(kubectl -n "$NS" get pods -l quest-role=connect-executor \
  --field-selector=status.phase=Running -o name | wc -l | tr -d ' ')
[[ "$executors" -ge 2 ]] || { echo "want 2 running executor pods, found $executors" >&2; exit 1; }
echo "✅ $executors executor pods running"

# Event logs are flushed as they are written; a job end is enough.
deadline=$((SECONDS + 30))
until grep -rqs '_Tag_smoke' "$EVENTS"; do
  if (( SECONDS > deadline )); then
    echo "no event log in $EVENTS mentions the tag 'smoke'; found:" >&2
    ls -laR "$EVENTS" >&2 || true
    exit 1
  fi
  sleep 2
done
grep -rqs 'SparkListenerSQLExecutionStart' "$EVENTS" \
  || { echo "the event log has no SQL executions (physical plans)" >&2; exit 1; }
echo "✅ event log in .quest/spark-events has the tagged jobs and their plans"

# A crash, not a graceful stop: delete the driver pod without a grace period.
old=$(kubectl -n "$NS" get pods -l quest-role=connect-server -o jsonpath='{.items[0].metadata.name}')
kubectl -n "$NS" delete pod "$old" --grace-period=0 --force >/dev/null 2>&1
echo "Killed the Connect server's driver pod $old; waiting for the operator to restart it..."
deadline=$((SECONDS + 600))
while :; do
  new=$(kubectl -n "$NS" get pods -l quest-role=connect-server \
    -o jsonpath='{range .items[?(@.status.containerStatuses[0].ready==true)]}{.metadata.name}{"\n"}{end}' \
    | grep -v "^$old\$" | head -1 || true)
  [[ -n "$new" ]] && break
  if (( SECONDS > deadline )); then
    echo "no new Connect server pod is ready 10 minutes after the crash" >&2
    kubectl -n "$NS" get sparkapp connect -o yaml >&2 || true
    exit 1
  fi
  sleep 3
done
kubectl -n "$NS" wait sparkapp/connect \
  --for=jsonpath='{.status.currentState.currentStateSummary}'=RunningHealthy --timeout=600s >/dev/null
until (exec 3<>/dev/tcp/localhost/30152) 2>/dev/null; do sleep 2; done
echo "✅ the operator restarted the server as $new"
uv run python smoke/smoke.py read

if [[ -x bin/duckdb ]]; then
  rows=$(bin/duckdb -init scripts/lake.sql -noheader -csv -c "SELECT count(*) FROM lake.smoke.events" | tail -1)
  [[ "$rows" == 1000 ]] || { echo "DuckDB counts $rows rows in lake.smoke.events, want 1000" >&2; exit 1; }
  echo "✅ DuckDB counts $rows rows in lake.smoke.events"
fi
