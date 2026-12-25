# L8 · Two Hundred Empty Partitions

> 📖 Read first: *Learning Spark* (2nd ed.), chapter 12 ("Adaptive Query Execution")
>
> 🎯 Quests: [L8-1](../quests/L8-1.md) 🔵 · [L8-2](../quests/L8-2.md) 🧠
>
> ▶️ Every quest has a page (linked above) with its targets, steps, pictures, and commands; `quest show` prints the short version. New to SLOs? [How grading works](../slo.md)

## The story

Act 3 opens on a settings file nobody remembers writing: adaptive execution off, 400 shuffle partitions, "tuned for launch week". Launch week had fifty times today's events. Today the job writes a few hundred files of a few rows each, and runs a few hundred tasks to do it.

## Core ideas

### 1. Why a fixed partition count is wrong

`spark.sql.shuffle.partitions` sets how many reduce tasks every shuffle has. Right for one data size at most: too high and most tasks read nothing (or a few rows) and each writes its own small file; too low and each task holds too much and spills (Act 4).

![With 400 partitions on an ordinary day most of the 400 tasks have nothing to do. With 2 partitions in launch week two huge tasks run while the other cores are idle.](../figures/l8-fixed.svg)

1. On an ordinary day, the last stage has 240 rows to share among 400 tasks. Each task is still scheduled, started, and reported.
2. In launch week, a count that fits the ordinary day puts half of everything into one task.
3. More cores do not help: there are only two pieces.

### 2. Query stages and runtime statistics

With adaptive query execution (AQE, on by default since Spark 3.2), Spark cuts the plan at every shuffle and broadcast into **query stages**, runs them in order, and re-optimizes the rest of the plan once a stage has finished and measured its output:

![Three cases. On an ordinary day AQE merges 200 small partitions into one task. In launch week it keeps big partitions apart. When only 2 partitions were planned, launch week runs in two tasks.](../figures/l8-merge.svg)

1. Stage 1 wrote 200 pieces, and AQE measured them: a few kilobytes in total. It merges neighbors until a partition is worth a task (`AQEShuffleRead`, "coalesced"). Here that is one.
2. The same program in launch week: the pieces are big, so more of them stay on their own.
3. With two planned partitions there is nothing to merge, and AQE plans no more than that.

The target size is `spark.sql.adaptive.advisoryPartitionSizeInBytes` (64 MB by default); `spark.sql.adaptive.coalescePartitions.minPartitionSize` keeps it from going too small. A small day runs a few tasks, a big day many, with the same code.

The merging goes one way. The map side has already split its output into the planned number of partitions (200 unless something sets it), and AQE merges those; apart from splitting skewed ones (L10), it does not make more. So the planned number is not the number of tasks you get, but the most you can get. The referee reads it from the plan as `partition_cap`: the smallest partition count that a step of your job is held to.

### 3. Files follow tasks

An Iceberg write without a requested distribution writes one file per task (per table partition) that received rows. Fewer, fuller reduce partitions mean fewer, larger files. The referee counts the data files in your table's snapshot as `output_files`.

## Quests

Work from the quest's own page, linked at the top. It repeats what is below for that quest.

### 🔵 L8-1 Let the engine size it

The final plan is in the Spark UI: SQL tab (<http://localhost:30140/SQL/>), the newest query, then the `AQEShuffleRead` nodes.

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
