K3D_VERSION := v5.9.0
UV_VERSION := 0.13.15
DUCKDB_VERSION := v2.0.1
ARCH := $(if $(filter aarch64 arm64,$(shell uname -m)),arm64,amd64)
SUDO := $(if $(filter 0,$(shell id -u)),,sudo)

# Downloads try again for about a minute when a host has a bad moment (CI met
# a 503), and a download that still fails ends the recipe, also in a pipe.
CURL := curl --retry 6 --retry-all-errors
SHELL := bash
.SHELLFLAGS := -o pipefail -c

.PHONY: tools up down clean status restart-connect smoke duckdb build operator

## tools: install k3d and uv if missing, the DuckDB CLI into bin/, and the
## Python environment (kubectl comes with the dev container)
tools: bin/duckdb
	@command -v k3d >/dev/null || { mkdir -p bin \
	  && $(CURL) -sSfL -o bin/k3d https://github.com/k3d-io/k3d/releases/download/$(K3D_VERSION)/k3d-linux-$(ARCH) \
	  && $(SUDO) install -m 755 bin/k3d /usr/local/bin/k3d; }
	@command -v uv >/dev/null || $(CURL) -LsSf https://astral.sh/uv/$(UV_VERSION)/install.sh | sh
	uv sync

bin/duckdb:
	mkdir -p bin
	$(CURL) -sSfL https://github.com/duckdb/duckdb/releases/download/$(DUCKDB_VERSION)/duckdb-cli-linux-$(ARCH).tar.gz | tar xz -C bin duckdb

## up: create the k3s cluster and start the lab (takes a few minutes the first time)
up: tools
	scripts/cluster.sh up

## down: delete the cluster and all its data
down:
	scripts/cluster.sh down

## clean: delete the event logs, phase files, and checkpoints of past runs
clean:
	scripts/cluster.sh clean

## status: show the Spark applications and pods
status:
	scripts/cluster.sh status

## restart-connect: replace the Spark Connect server with a fresh one
restart-connect:
	scripts/cluster.sh restart-connect

## smoke: test the lab end to end on a running cluster
smoke:
	scripts/lab-smoke.sh

## duckdb: query the Iceberg tables
duckdb: bin/duckdb
	bin/duckdb -init scripts/lake.sql

## build: build the quest CLI into bin/
build:
	go build -o bin/quest ./cmd/quest

## operator: render the Spark operator's Helm chart into k8s/spark-operator.yaml (needs Docker)
operator:
	scripts/render-operator.sh
