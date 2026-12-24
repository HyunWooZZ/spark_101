# L8 · Two Hundred Empty Partitions

> 📖 Read first: *Learning Spark* (2nd ed.), chapter 12 ("Adaptive Query Execution")
> 🎯 Quests: L8-1 🔵 · L8-2 🧠
> ▶️ Work from `quest show`: it has everything a quest needs, and links back to the sections to read here. New to SLOs? [How grading works](../slo.md)

## The story

Act 3 opens on a settings file nobody remembers writing: adaptive execution off, 400 shuffle partitions, "tuned for launch week". Launch week had fifty times today's events. Today the job writes a few hundred files of a few rows each, and runs a few hundred tasks to do it.

## Core ideas

### 1. Why a fixed partition count is wrong

`spark.sql.shuffle.partitions` sets how many reduce tasks every shuffle has. Right for one data size at most: too high and most tasks read nothing (or a few rows) and each writes its own small file; too low and each task holds too much and spills (Act 4).

### 2. Query stages and runtime statistics

With adaptive query execution (AQE, on by default since Spark 3.2), Spark cuts the plan at every shuffle and broadcast into **query stages**, runs them in order, and re-optimizes the rest of the plan once a stage has finished and measured its output:

```
stage 1: scan → filter → partial aggregate → shuffle write  ── measured: 400 partitions, 3 KB in total
                                                               │
AQE: "merge partitions toward 64 MB"  ─────────────────────────┘
stage 2: AQEShuffleRead (coalesced, 1 partition) → final aggregate → write 1 file
```

The target size is `spark.sql.adaptive.advisoryPartitionSizeInBytes` (64 MB by default); `spark.sql.adaptive.coalescePartitions.minPartitionSize` keeps it from going too small. A small day runs a few tasks, a big day many, with the same code.

The merging goes one way. The map side has already split its output into the planned number of partitions (200 unless something sets it), and AQE merges those; apart from splitting skewed ones (L10), it does not make more. So the planned number is not the number of tasks you get, but the most you can get. The referee reads it from the plan as `partition_cap`: the smallest partition count that a step of your job is held to.

### 3. Files follow tasks

An Iceberg write without a requested distribution writes one file per task (per table partition) that received rows. Fewer, fuller reduce partitions mean fewer, larger files. The referee counts the data files in your table's snapshot as `output_files`.

## Why this way? / Other options

> 🚧 **Read this after you pass the level.** It compares designs, and some of that gives a solution away.

- **Why not `coalesce(1)`?** One file, but the last stage then runs in one task on every day, however big. AQE sizes it to the data.
- **Why not a smaller count, say 2?** It writes 2 files with a dozen tasks today, and is wrong again the next time the data grows tenfold. That is the trap the old setting fell into, from the other side, and the reason for the `partition_cap` SLO.
- **When is a fixed count right?** When something outside the job sets it, such as a partner who takes exactly 8 files. Then it is a requirement, not a guess about the data's size.
- **What about write distribution?** Iceberg's `write.distribution-mode` (L11) asks Spark to cluster rows by table partition before writing, which also bounds the files per partition.

## What changed since the book

- AQE is **on by default** (Spark 3.2+), and coalescing uses `advisoryPartitionSizeInBytes` with `coalescePartitions.parallelismFirst` (default true: favors parallelism, up to the minimum partition size).
- With Spark Connect, `spark.conf.set` for SQL settings applies to your session only, not to the shared server.

## Official docs

- [Adaptive query execution](https://spark.apache.org/docs/latest/sql-performance-tuning.html#adaptive-query-execution)
- [Iceberg Spark writes: distribution modes](https://iceberg.apache.org/docs/latest/spark-writes/#writing-distribution-modes)
