# L17 · Elastic Executors

> 📖 Read first: *Learning Spark* (2nd ed.), chapter 7 ("Dynamic resource allocation")
> 🎯 Quests: L17-1 🔵 · L17-2 💀 · L17-3 🧠
> ▶️ Work from `quest show`: it has everything a quest needs, and links back to the sections to read here. New to SLOs? [How grading works](../slo.md)

## The story

The platform starts billing teams for executor time. Live ops' backfill holds two executors for its whole run, including the minute it only waits for the payments export: a third of its bill for nothing.

## Core ideas

### 1. Dynamic allocation

```
tasks queued longer than schedulerBacklogTimeout  ──▶ request more executors (up to maxExecutors)
executor idle longer than executorIdleTimeout     ──▶ release it (down to minExecutors)
```

On Kubernetes, requesting an executor creates a pod and releasing it deletes the pod. The referee counts executors released while the application still had jobs to run (`executors_released`).

### 2. Shuffle files pin executors

An executor that wrote shuffle files may be needed by a later stage that reads them. Without an external shuffle service (the Kubernetes default), Spark must keep such executors: **shuffle tracking** (`spark.dynamicAllocation.shuffleTracking.enabled`) tracks them, and `spark.dynamicAllocation.shuffleTracking.timeout` (infinite by default) bounds how long they are kept. With the defaults, an executor that ever wrote shuffle data is never released.

### 3. Cached blocks pin executors too (L17-2)

An executor holding cached blocks is kept until `spark.dynamicAllocation.cachedExecutorIdleTimeout`, which is infinite by default: releasing it would lose data someone asked Spark to keep. A cache that spans a long wait is a choice between holding executors and recomputing (or migrating the blocks, below).

So "dynamic allocation is on and the bill did not move" has three usual causes: shuffle tracking without a timeout, cached data without a timeout, and a `minExecutors` floor.

### 4. Decommissioning

`spark.decommission.enabled` (with `spark.storage.decommission.shuffleBlocks.enabled`) migrates an executor's shuffle and cached blocks to others before it leaves, so releasing it, or a spot node going away, loses nothing.

## Why this way? / Other options

> 🚧 **Read this after you pass the level.** It compares designs, and some of that gives a solution away.

- **Why not fewer static executors?** The burst needs them; the wait does not. Elasticity matches both.
- **What does releasing pods save?** Nothing by itself on a fixed cluster; with a cluster autoscaler (or Karpenter), empty nodes go away, and that is the bill.

## What changed since the book

- Shuffle tracking (Spark 3.0) made dynamic allocation work on Kubernetes without an external shuffle service; decommissioning (3.1+) and remote shuffle services (Celeborn, Uniffle) go further.

## Official docs

- [Dynamic resource allocation](https://spark.apache.org/docs/latest/job-scheduling.html#dynamic-resource-allocation)
- [Configuration: dynamic allocation](https://spark.apache.org/docs/latest/configuration.html#dynamic-allocation)
- [Graceful decommission of executors](https://spark.apache.org/docs/latest/job-scheduling.html#graceful-decommission-of-executors)
