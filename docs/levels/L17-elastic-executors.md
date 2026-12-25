# L17 · Elastic Executors

> 📖 Read first: *Learning Spark* (2nd ed.), chapter 7 ("Dynamic resource allocation")
>
> 🎯 Quests: [L17-1](../quests/L17-1.md) 🔵 · [L17-2](../quests/L17-2.md) 💀 · [L17-3](../quests/L17-3.md) 🧠
>
> ▶️ Every quest has a page (linked above) with its targets, steps, pictures, and commands; `quest show` prints the short version. New to SLOs? [How grading works](../slo.md)

## The story

The platform starts billing teams for executor time. Live ops' backfill holds two executors for its whole run, including the minute it only waits for the payments export: a third of its bill for nothing.

## Core ideas

### 1. Dynamic allocation

```
tasks queued longer than schedulerBacklogTimeout  ──▶ request more executors (up to maxExecutors)
executor idle longer than executorIdleTimeout     ──▶ release it (down to minExecutors)
```

On Kubernetes, requesting an executor creates a pod and releasing it deletes the pod. The referee counts executors released while the application still had jobs to run (`executors_released`).

![With static executors both are idle and billed between two tables. With dynamic allocation they are released while the job waits, and new ones start when tasks queue up.](../figures/l17-elastic.svg)

1. Tasks are waiting, so the application has two executors.
2. Nothing has run on this one for `executorIdleTimeout`. It goes back to the cluster.
3. Tasks have been waiting for `schedulerBacklogTimeout`. The application asks for executors again; starting them costs some seconds.

### 2. Shuffle files pin executors

An executor that wrote shuffle files may be needed by a later stage that reads them. Without an external shuffle service (the Kubernetes default), Spark must keep such executors: **shuffle tracking** (`spark.dynamicAllocation.shuffleTracking.enabled`) tracks them, and `spark.dynamicAllocation.shuffleTracking.timeout` (infinite by default) bounds how long they are kept. With the defaults, an executor that ever wrote shuffle data is never released.

![Timeline: an executor finishes its map tasks and is idle with shuffle files on its disk. Its idle time is over, but it stays, because a later stage might read the files.](../figures/l17-pinned.svg)

1. The executor has written shuffle files to its own disk. They exist nowhere else.
2. It is idle for long enough, and still not released.
3. As far as Spark knows, some stage of the application may still ask for those files.

### 3. Cached blocks pin executors too (L17-2)

An executor holding cached blocks is kept until `spark.dynamicAllocation.cachedExecutorIdleTimeout`, which is infinite by default: releasing it would lose data someone asked Spark to keep. A cache that spans a long wait is a choice between holding executors and recomputing (or migrating the blocks, below).

So "dynamic allocation is on and the bill did not move" has three usual causes: shuffle tracking without a timeout, cached data without a timeout, and a `minExecutors` floor.

### 4. Decommissioning

`spark.decommission.enabled` (with `spark.storage.decommission.shuffleBlocks.enabled`) migrates an executor's shuffle and cached blocks to others before it leaves, so releasing it, or a spot node going away, loses nothing.

![When an executor is just removed, another one has to compute its blocks again. When it is decommissioned, it copies its shuffle and cached blocks to another executor before it leaves.](../figures/l17-decommission.svg)

1. The blocks went with the executor. Whoever needs them computes them again.
2. A decommissioned executor gets no new tasks. It uses its last moments to copy its blocks.
3. It leaves, and the blocks are still there. The copying takes time and network, and room on the others.

## Quests

Work from the quest's own page, linked at the top. It repeats what is below for that quest.

### 🔵 L17-1 Enabled, and still billed

Watch the executors during the wait:

```bash
kubectl -n team-finance get pods -w
```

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
