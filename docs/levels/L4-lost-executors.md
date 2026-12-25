# L4 · Lost Executors

> 📖 Read first: *Learning Spark* (2nd ed.), chapter 1 (RDDs and lineage) and chapter 7
>
> 🎯 Quests: [L4-1](../quests/L4-1.md) 🔵 · [L4-2](../quests/L4-2.md) 💀 · [L4-3](../quests/L4-3.md) 🎤
>
> ▶️ Every quest has a page (linked above) with its targets, steps, pictures, and commands; `quest show` prints the short version. New to SLOs? [How grading works](../slo.md)

## The story

The game's season leaderboard decays: every night, a player's score keeps 90% of itself and gains the day's XP. That recurrence can only be computed day by day, so the job loops over the season's days. After a month the job takes ages before any executor starts, and on the night two executor nodes were reclaimed, it failed.

## Core ideas

### 1. Lineage is both a safety net and a cost

Every DataFrame remembers how it was made: its lineage. Spark uses it to recompute a lost partition from the source, which is why losing an executor rarely loses data. But the lineage is also the plan: after 30 iterations, the plan of the final write contains all 30 days. The driver analyzes and optimizes that plan for every action, and with Spark Connect the client sends it over gRPC each time. The referee measures what ran as `max_plan_operators`.

![The plans of days 1, 2, 3, and 30 as growing rows of boxes: each contains all days before it. After a cut, the plan of day 31 only holds the stored result and day 31.](../figures/l4-lineage.svg)

1. Day 2 is computed from the DataFrame of day 1. That is a plan, not a result, so day 2's plan contains it.
2. By day 30 there are thirty days in one plan, and every action starts by analyzing all of them.
3. Cutting the lineage means storing a result. The next plan reads it and starts small again.

Thirty nested joins still run, slowly, with a plan of hundreds of operators. A longer season, or one more expression per day, may not run at all. The analyzer resolves a plan by applying its rules until nothing changes, and gives up after a fixed number of rounds. An earlier version of this very job, with the decay written as `(xp * 9 / 10).cast("long")`, ended like this:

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

All three keep plans small. They differ in what is left when the executors are gone.

A table you write only to cut the lineage is yours to clean up: drop it when the job ends.

### 3. A loop runs its input again and again

Every action runs its plan from the source (L2), so each time you cut the lineage, the days since the last cut are read from `bronze.events` again. The referee does not grade this one, but `input_records` shows it (`record/history.jsonl` keeps it for every check): a season of 612,000 rows can cost millions of rows read. An input that every iteration needs is worth computing once, before the loop.

### 4. What an executor takes with it

An executor holds cached blocks, local checkpoints, and **shuffle files** (map outputs other stages fetch). Losing it means: tasks running on it are retried; shuffle files it wrote are refetched by recomputing the stage that wrote them (a `FetchFailed` and a retried stage); cached blocks are recomputed from lineage; local checkpoint blocks are lost.

![What was on a dead executor and what follows: a running task runs again elsewhere, shuffle files and cached blocks are computed again, a local checkpoint cannot be.](../figures/l4-lost.svg)

1. A task has not promised anything yet. The driver gives it to another executor.
2. Shuffle files are missing when the next stage wants to fetch them. Spark runs the stage that wrote them again, for the missing part.
3. A cache keeps its lineage, so its lost partitions can be computed again.
4. A local checkpoint is a cut whose result lived only here.

## Why this way? / Other options

> 🚧 **Read this after you pass the level.** It compares designs, and some of that gives a solution away.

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
