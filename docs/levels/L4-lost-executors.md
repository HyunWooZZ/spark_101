# L4 · Lost Executors

> 📖 Read first: *Learning Spark* (2nd ed.), chapter 1 (RDDs and lineage) and chapter 7
> 🎯 Quests: L4-1 🔵 · L4-2 💀 · L4-3 🎤
> 📜 SLA and SLOs: `quest show L4-1` and [how grading works](../slo.md)

## The story

The game's season leaderboard decays: every night, a player's score keeps 90% of itself and gains the day's XP. That recurrence can only be computed day by day, so the job loops over the season's days. After a month the job takes ages before any executor starts, and on the night two executor nodes were reclaimed, it failed.

## Core ideas

### 1. Lineage is both a safety net and a cost

Every DataFrame remembers how it was made: its lineage. Spark uses it to recompute a lost partition from the source, which is why losing an executor rarely loses data. But the lineage is also the plan: after 30 iterations, the plan of the final write contains all 30 days. The driver analyzes and optimizes that plan for every action, and with Spark Connect the client sends it over gRPC each time. The referee measures what ran as `max_plan_operators`.

With 30 nested joins, the old job does not even get that far. The analyzer resolves a plan by applying its rules until nothing changes, and gives up after a fixed number of rounds:

```
Max iterations (100) reached for batch Resolution, please set
'spark.sql.analyzer.maxIterations' to a larger value.
```

Raising the limit hides the problem: every action would spend longer in the analyzer, and the next season is longer. Cutting the lineage fixes it.

### 2. Three ways to cut the lineage

| Way | Where the result lives | Survives losing executors? |
|---|---|---|
| `df.localCheckpoint()` | blocks on executors | **no**: the lineage is gone, nothing can recompute it |
| `df.checkpoint()` | a reliable checkpoint directory | yes (needs a checkpoint directory on durable storage) |
| write a table, read it back | the lake (Iceberg) | yes, and you can inspect it |

All three keep plans small. Only two survive the boss fight.

### 3. What an executor takes with it

An executor holds cached blocks, local checkpoints, and **shuffle files** (map outputs other stages fetch). Losing it means: tasks running on it are retried; shuffle files it wrote are refetched by recomputing the stage that wrote them (a `FetchFailed` and a retried stage); cached blocks are recomputed from lineage; local checkpoint blocks are lost.

## The boss fight (L4-2)

At `studio.phase("checkpointed")`, right after your loop, quest SIGKILLs every executor pod, waits until Kubernetes runs their replacements, and lets the program continue. Whatever your loop left on executors is gone.

## Why this way? / Other options

- **Why SIGKILL, not a graceful delete?** A graceful delete lets Spark decommission the executor and migrate its blocks (with `spark.decommission.enabled`). Nodes that fail, or spot instances reclaimed without notice, do not wait. L17 looks at decommissioning for planned scale-downs.
- **Why not one big query?** Without the decay, one `groupBy` would do. Recurrences (decay, running state, graph iterations) are where iterative jobs and checkpoints are needed.
- **How often to cut?** Every cut costs a write; every day without one grows the plan. A handful of days per cut keeps both small.

## What changed since the book

- **Spark Connect** supports `checkpoint()` and `localCheckpoint()` on DataFrames (4.0), but the checkpoint data belongs to the server.
- **Spark on Kubernetes**: executors are pods. Kubernetes replaces lost ones because the driver asks for its configured number again.

## Official docs

- [DataFrame.checkpoint / localCheckpoint](https://spark.apache.org/docs/latest/api/python/reference/pyspark.sql/dataframe.html)
- [Job scheduling and fault tolerance (RDD programming guide)](https://spark.apache.org/docs/latest/rdd-programming-guide.html#rdd-persistence)
- [Running Spark on Kubernetes](https://spark.apache.org/docs/latest/running-on-kubernetes.html)
