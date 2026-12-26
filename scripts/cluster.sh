#!/usr/bin/env bash
# Creates or removes the lab cluster: k3s (via k3d), the Apache Spark
# Kubernetes Operator, PostgreSQL, RustFS + Lakekeeper (the Iceberg lake),
# and the studio's shared Spark Connect server.
#
#   scripts/cluster.sh up              create everything and wait until Spark Connect answers
#   scripts/cluster.sh down            delete the cluster
#   scripts/cluster.sh clean           delete event logs, phase files, and checkpoints of past runs
#   scripts/cluster.sh status          show the Spark applications and pods
#   scripts/cluster.sh restart-connect delete the Connect server and start a fresh one
#
# Patterns (host networking, retries while the API server settles, the
# lakehouse bootstrap, image builds loaded into k3d) come from Kafka Quest's
# scripts/cluster.sh.
set -Eeuo pipefail  # -E: functions inherit the ERR trap (diagnose)

CLUSTER=spark-quest
NS=spark
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
# Spark writes event logs here through the k3d node's /var/spark-events;
# the referee reads them on this machine.
EVENTS="$ROOT/.quest/spark-events"

up() {
  # On any failure, show why in this step's own log: the pods, recent
  # events, and the nodes. Every kubectl call has a timeout, so a cluster
  # whose API server stopped answering cannot hang the diagnosis.
  trap 'diagnose' ERR
  mkdir -p "$EVENTS"
  # Spark runs as uid 185 in its pods; the directory belongs to this user.
  chmod 777 "$EVENTS"
  if ! k3d cluster list "$CLUSTER" >/dev/null 2>&1; then
    # Host networking: NodePorts open directly on this machine's localhost,
    # with no Docker port proxy that accepts connections for a dead pod.
    # Linux only (Codespaces, GitHub Actions).
    k3d cluster create "$CLUSTER" --registry-config "$(registry_config)" \
      --network host \
      --no-lb \
      --volume "$EVENTS:/var/spark-events@server:0" \
      --k3s-arg "--disable=traefik@server:0" \
      --k3s-arg "--disable=metrics-server@server:0" \
      --wait
  else
    # The cluster survives a stopped Codespace but its containers do not
    # restart on their own. Starting a running cluster is a no-op.
    k3d cluster start "$CLUSTER" --wait
  fi

  wait_for_api
  phase "cluster"

  # The Spark image (about 1.3 GB) builds and loads into k3d in the
  # background while the operator and the lake start: the two take about
  # the same time, and nothing else needs the image. Both are disk and
  # network heavy, so on a slow runner the pods take minutes instead of one
  # (CI saw 42-60 s usually, 291 s once): the waits below allow for that.
  local image_file build_pid
  image_file=$(mktemp)
  # Without the ERR trap: it belongs to this shell, which reports a failed
  # build itself (wait, below); in the background job it fired on its own.
  (trap - ERR; lab_image spark 1600) >"$image_file" &
  build_pid=$!

  kubectl get namespace "$NS" >/dev/null 2>&1 || kubectl create namespace "$NS"
  # Act 5's tenant namespace, before the operator: its chart renders a
  # service account there.
  kubectl_apply --own-namespaces -f "$ROOT/k8s/team-finance.yaml" >/dev/null
  # Applied together so their images pull in parallel; waited for in order.
  kubectl_apply --own-namespaces --server-side -f "$ROOT/k8s/spark-operator.yaml" >/dev/null
  kubectl_apply -f "$ROOT/k8s/postgres.yaml" -f "$ROOT/k8s/rustfs.yaml" >/dev/null
  kubectl -n "$NS" rollout status deployment/postgres --timeout=600s
  echo "PostgreSQL is ready: postgres://studio:studio@localhost:30432/studio"
  start_lakehouse
  phase "postgres and lake"
  kubectl -n "$NS" rollout status deployment/spark-kubernetes-operator --timeout=600s \
    || { wait_for_api && kubectl -n "$NS" rollout status deployment/spark-kubernetes-operator --timeout=600s; }
  phase "operator"

  wait "$build_pid" || { echo "building or loading the Spark image failed" >&2; return 1; }
  phase "spark image (background, remaining wait)"
  start_connect "$(cat "$image_file")"
  rm -f "$image_file"
  phase "connect server"
}

# phase prints how long the step since the previous phase took, and adds it
# to the GitHub Actions job summary in CI, so lab overhead is measured on
# every run instead of guessed.
PHASE_START=$SECONDS
phase() {
  local took=$((SECONDS - PHASE_START))
  PHASE_START=$SECONDS
  echo "⏱  $1: ${took}s"
  if [[ -n "${GITHUB_STEP_SUMMARY:-}" ]]; then
    echo "| make up: $1 | ${took}s |" >>"$GITHUB_STEP_SUMMARY"
  fi
}

diagnose() {
  trap - ERR
  # Stop the background image build and import: left running, it kept a
  # failed CI runner's disk so busy that the job's cleanup never finished.
  local pid
  for pid in $(jobs -p); do kill "$pid" 2>/dev/null || true; done
  echo "::group::make up failed: cluster state" >&2
  local k=(kubectl --request-timeout=15s)
  "${k[@]}" get nodes -o wide >&2 || true
  "${k[@]}" -n "$NS" get sparkapp,deployment,pods -o wide >&2 || true
  "${k[@]}" -n "$NS" get events --sort-by=.lastTimestamp 2>/dev/null | tail -30 >&2 || true
  "${k[@]}" describe node 2>/dev/null | grep -A8 -E "^Conditions:|^Allocated resources:" >&2 || true
  docker stats --no-stream >&2 || true
  df -h / >&2 || true
  echo "::endgroup::" >&2
}

# kubectl_apply applies manifests, retrying while the API server settles: in
# CI, right after k3d starts, it can still refuse the OpenAPI download that
# apply validates against.
#
# --own-namespaces: the manifests name every object's namespace (the operator
# and team-finance span two), so none is imposed.
kubectl_apply() {
  local attempt ns=(-n "$NS")
  if [[ "${1:-}" == --own-namespaces ]]; then
    ns=()
    shift
  fi
  for attempt in 1 2 3; do
    kubectl "${ns[@]}" apply "$@" && return 0
    echo "kubectl apply failed (attempt $attempt); waiting for the API server" >&2
    wait_for_api
    sleep 5
  done
  return 1
}

# wait_for_api waits up to 2 minutes for the API server and the node to be ready.
wait_for_api() {
  local deadline=$((SECONDS + 120))
  until kubectl get --raw=/readyz >/dev/null 2>&1; do
    if (( SECONDS > deadline )); then
      echo "The Kubernetes API server is not ready after 2 minutes. Try: make down && make up" >&2
      return 1
    fi
    sleep 2
  done
  kubectl wait node --all --for=condition=Ready --timeout=120s >/dev/null
}

# Lab-only keys of RustFS (k8s/rustfs.yaml).
S3_KEY=quest
S3_SECRET=questquest

# start_lakehouse starts RustFS and Lakekeeper, then makes sure the bucket
# "lake", Lakekeeper's bootstrap, and the warehouse "lake" exist.
start_lakehouse() {
  kubectl_apply -f "$ROOT/k8s/rustfs.yaml" >/dev/null
  kubectl -n "$NS" rollout status deployment/rustfs --timeout=600s
  wait_for_url http://localhost:30900/health
  # PUT creates the bucket; RustFS answers 409 if it is already there.
  local code
  code=$(curl -sS -o /dev/null -w '%{http_code}' -X PUT \
    --aws-sigv4 "aws:amz:us-east-1:s3" --user "$S3_KEY:$S3_SECRET" http://localhost:30900/lake)
  [[ "$code" == 200 || "$code" == 409 ]] || { echo "creating bucket lake: HTTP $code" >&2; return 1; }
  echo "RustFS is ready: http://localhost:30900 (console http://localhost:30901, $S3_KEY / $S3_SECRET)"

  kubectl_apply -f "$ROOT/k8s/lakekeeper.yaml" >/dev/null
  kubectl -n "$NS" rollout status deployment/lakekeeper --timeout=600s
  wait_for_url http://localhost:30181/health
  local api=http://localhost:30181/management/v1
  # A here-string, not a pipe: with pipefail, grep -q closing the pipe early
  # can fail curl and make a bootstrapped catalog look unbootstrapped.
  if ! grep -q '"bootstrapped":true' <<<"$(curl -sSf "$api/info")"; then
    curl -sSf -X POST "$api/bootstrap" -H 'content-type: application/json' \
      -d '{"accept-terms-of-use": true}' >/dev/null
  fi
  # Lakekeeper hands this endpoint to every client with each table, so it
  # must work in pods and on this machine alike: the node's IP (k3d shares
  # this machine's network) and RustFS's NodePort. The IP can change when a
  # Codespace restarts, so it is set again on every start.
  local node_ip profile
  node_ip=$(kubectl get node -o jsonpath='{.items[0].status.addresses[?(@.type=="InternalIP")].address}')
  profile='{
      "storage-profile": {"type": "s3", "bucket": "lake", "region": "us-east-1",
        "endpoint": "http://'"$node_ip"':30900", "path-style-access": true,
        "flavor": "s3-compat", "sts-enabled": false},
      "storage-credential": {"type": "s3", "credential-type": "access-key",
        "aws-access-key-id": "'"$S3_KEY"'", "aws-secret-access-key": "'"$S3_SECRET"'"}}'
  local id
  # Each warehouse is listed as {"id":"...","warehouse-id":"...","name":"..."}.
  id=$(curl -sSf "$api/warehouse" | grep -o '"id":"[^"]*","warehouse-id":"[^"]*","name":"lake"' | cut -d'"' -f4 || true)
  if [[ -z "$id" ]]; then
    curl -sSf -X POST "$api/warehouse" -H 'content-type: application/json' \
      -d "{\"warehouse-name\": \"lake\", ${profile#\{}" >/dev/null
  else
    curl -sSf -X POST "$api/warehouse/$id/storage" -H 'content-type: application/json' -d "$profile" >/dev/null
  fi
  echo "Lakekeeper is ready: http://localhost:30181/catalog (warehouse lake, UI http://localhost:30181/ui)"
}

# start_connect starts the Spark Connect server with image (built and loaded
# by lab_image when not given). The operator does not roll a running
# application to a new spec, so a server started from a different manifest
# (image, config, or this machine's group) is deleted and started again; the
# rendered manifest's hash, kept as an annotation, tells.
start_connect() {
  local image="${1:-}" manifest hash current
  [[ -n "$image" ]] || image=$(lab_image spark 1600)
  # A file, not a pipe: kubectl_apply may have to apply it more than once.
  manifest=$(mktemp)
  sed -e "s|IMAGE|$image|" -e "s|HOST_GID|$(id -g)|" "$ROOT/k8s/spark-connect.yaml" >"$manifest"
  hash=$(sha256sum "$manifest" | cut -c1-12)
  current=$(kubectl -n "$NS" get sparkapp connect \
    -o jsonpath='{.metadata.annotations.quest/manifest}' 2>/dev/null || true)
  if [[ -n "$current" && "$current" != "$hash" ]] \
    || { [[ -z "$current" ]] && kubectl -n "$NS" get sparkapp connect >/dev/null 2>&1; }; then
    echo "Replacing the Connect server (its manifest changed)..."
    kubectl -n "$NS" delete sparkapp connect --wait=true >/dev/null
  fi
  kubectl_apply -f "$manifest" >/dev/null
  kubectl -n "$NS" annotate sparkapp connect quest/manifest="$hash" --overwrite >/dev/null
  rm -f "$manifest"
  wait_for_connect
}

# wait_for_connect waits until the operator reports the Connect server
# healthy (driver and executors running) and its gRPC port answers.
wait_for_connect() {
  echo "Waiting for the Spark Connect server (the first start takes a few minutes)..."
  kubectl -n "$NS" wait sparkapp/connect \
    --for=jsonpath='{.status.currentState.currentStateSummary}'=RunningHealthy --timeout=600s
  local deadline=$((SECONDS + 120))
  until (exec 3<>/dev/tcp/localhost/30152) 2>/dev/null; do
    if (( SECONDS > deadline )); then
      echo "Spark Connect does not answer on localhost:30152. Try: make status" >&2
      return 1
    fi
    sleep 2
  done
  echo "Spark Connect is ready: sc://localhost:30152 (Spark UI http://localhost:30140)"
}

restart_connect() {
  kubectl -n "$NS" delete sparkapp connect --ignore-not-found --wait=true >/dev/null
  start_connect
}

# lab_image prints the name of the image k8s/<name>/ describes, making sure
# the cluster can run it. The tag is a hash of the build files, so an edited
# Dockerfile gets a new image and an unchanged one is not built again. mb is
# the first build's download, for the message.
#
# Locally: build it (once) and load it into k3d.
#
# In CI (QUEST_REGISTRY and QUEST_REGISTRY_TOKEN set): the image lives in
# $QUEST_REGISTRY/spark-quest-<name>:<tag>, and k3s pulls it from there
# itself (registry credentials go in at cluster creation). Only the first job
# after a change builds and pushes it. Building and importing 1.3 GB on the
# runner competed with the lake's image pulls for its disk, which made a slow
# runner miss its waits (CI, 2026-12-13).
lab_image() {
  local tag image remote
  tag=$(cat "$ROOT/k8s/$1"/* | sha256sum | cut -c1-12)
  image="spark-quest/$1:$tag"
  if [[ -n "${QUEST_REGISTRY:-}" && -n "${QUEST_REGISTRY_TOKEN:-}" ]]; then
    remote="$QUEST_REGISTRY/spark-quest-$1:$tag"
    if docker manifest inspect "$remote" >/dev/null 2>&1; then
      echo "Using $remote (k3s pulls it)" >&2
    else
      echo "Building $remote (the first build downloads about $2 MB)..." >&2
      DOCKER_BUILDKIT=1 docker build -q --build-arg BASE="$QUEST_REGISTRY/mirror/" -t "$remote" "$ROOT/k8s/$1" >/dev/null
      if ! docker push -q "$remote" >/dev/null 2>&1; then
        # A token that may not push (a fork's pull request): load it instead.
        echo "Could not push $remote; loading it into k3d instead" >&2
        docker tag "$remote" "$image"
        k3d image import "$image" -c "$CLUSTER" >&2
        echo "$image"
        return
      fi
      echo "Pushed $remote" >&2
    fi
    echo "$remote"
    return
  fi
  if ! docker image inspect "$image" >/dev/null 2>&1; then
    echo "Building $image (the first build downloads about $2 MB)..." >&2
    DOCKER_BUILDKIT=1 docker build -q -t "$image" "$ROOT/k8s/$1" >/dev/null
  fi
  if ! docker exec "k3d-$CLUSTER-server-0" crictl inspecti "docker.io/$image" >/dev/null 2>&1; then
    k3d image import "$image" -c "$CLUSTER" >&2
  fi
  echo "$image"
}

# registry_config writes k3s's registries.yaml, for k3d to put into the node
# at creation, and prints its path. Anonymous Docker Hub pulls are rate
# limited, and parallel CI jobs hit the limit (429, 2026-12-13):
#
# - In CI (QUEST_REGISTRY and QUEST_REGISTRY_TOKEN set), Docker Hub and Quay
#   pulls are rewritten to the project's mirror ($QUEST_REGISTRY/mirror,
#   filled by scripts/mirror-images.sh), with the credentials for it and for
#   the lab image. Manifests keep the images' own names.
# - Elsewhere, Docker Hub pulls go through Google's public mirror first.
#
# Either way, containerd falls back to the image's own registry.
registry_config() {
  local file="$ROOT/.quest/registries.yaml" host path
  mkdir -p "$(dirname "$file")"
  if [[ -n "${QUEST_REGISTRY:-}" && -n "${QUEST_REGISTRY_TOKEN:-}" ]]; then
    host=${QUEST_REGISTRY%%/*}
    path=${QUEST_REGISTRY#*/}
    (
      umask 077
      cat >"$file" <<YAML
mirrors:
  docker.io:
    endpoint:
      - "https://$host"
    rewrite:
      "^(.*)$": "$path/mirror/\$1"
  quay.io:
    endpoint:
      - "https://$host"
    rewrite:
      "^(.*)$": "$path/mirror/\$1"
configs:
  "$host":
    auth:
      username: "${QUEST_REGISTRY_USER:-quest}"
      password: "${QUEST_REGISTRY_TOKEN}"
YAML
    )
  else
    cat >"$file" <<YAML
mirrors:
  docker.io:
    endpoint:
      - "https://mirror.gcr.io"
YAML
  fi
  echo "$file"
}

# wait_for_url waits up to five minutes until url has answered through its
# NodePort three seconds in a row. A freshly restarted pod can answer once
# and then drop connections for a moment while it settles.
wait_for_url() {
  local deadline=$((SECONDS + 300)) ok=0
  while (( ok < 3 )); do
    if curl -sSf -o /dev/null "$1" 2>/dev/null; then
      ok=$((ok + 1))
    else
      ok=0
    fi
    if (( SECONDS > deadline )); then
      echo "$1 does not answer steadily after five minutes. Try: make status" >&2
      return 1
    fi
    sleep 1
  done
}

down() {
  k3d cluster delete "$CLUSTER"
  rm -rf "$ROOT/.quest/phases"
  remove_events
}

# remove_events deletes the event logs except the one named $1, if any. Spark
# writes them as another user, so when this user may not delete them, a
# container does.
remove_events() {
  local keep=${1:-}
  [[ -d "$EVENTS" ]] || return 0
  find "$EVENTS" -mindepth 1 -maxdepth 1 ${keep:+! -name "*$keep*"} -exec rm -rf {} + 2>/dev/null && return 0
  docker run --rm -v "$EVENTS:/events" busybox:1.37.0 \
    find /events -mindepth 1 -maxdepth 1 ${keep:+! -name "*$keep*"} -exec rm -rf {} +
}

# clean deletes what past runs left on the disk; every check reads every
# event log again, so they also cost time. It keeps the running Connect
# server's own log: the referee still needs it.
clean() {
  local app
  app=$(curl -sf --max-time 5 http://localhost:30140/api/v1/applications | sed -nE 's/.*"id" *: *"([^"]+)".*/\1/p' | head -n 1) || true
  if [[ -z "$app" ]] && k3d cluster list "$CLUSTER" >/dev/null 2>&1; then
    echo "The Spark Connect server does not answer, so its event log cannot be told from old ones. Try: make up" >&2
    return 1
  fi
  if [[ -n "$app" ]]; then
    docker exec "k3d-$CLUSTER-server-0" sh -c 'rm -rf /var/lib/spark-quest/checkpoints/*'
  fi
  rm -rf "$ROOT/.quest/phases"
  remove_events "$app"
  echo "Deleted the event logs, phase files, and checkpoints of past runs."
}

status() {
  kubectl -n "$NS" get sparkapp,deployment,pods -o wide
}

case "${1:-}" in
  up) up ;;
  down) down ;;
  clean) clean ;;
  status) status ;;
  restart-connect) restart_connect ;;
  *) echo "usage: $0 up|down|clean|status|restart-connect" >&2; exit 2 ;;
esac
