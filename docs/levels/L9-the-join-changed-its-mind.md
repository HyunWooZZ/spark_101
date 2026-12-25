# L9 · The Join Changed Its Mind

> 📖 Read first: *Learning Spark* (2nd ed.), chapter 7 ("Spark Joins") and chapter 12 ("Adaptive Query Execution")
>
> 🎯 Quests: [L9-1](../quests/L9-1.md) 🔵 · [L9-2](../quests/L9-2.md) 🧠
>
> ▶️ Every quest has a page (linked above) with its targets, steps, pictures, and commands; `quest show` prints the short version. New to SLOs? [How grading works](../slo.md)

## The story

Trust and safety's job finds a few hundred big spenders among twenty thousand players and joins them back to every event. The planner chose a sort-merge join: both sides shuffled and sorted, for a list that fits in a kilobyte. It did not know better: it decided before anything ran.

## Core ideas

### 1. Join strategies in one paragraph

- **Broadcast hash join**: the small side goes to every executor; the large side does not move. Chosen when one side's *estimated* size is under `spark.sql.autoBroadcastJoinThreshold` (10 MB by default; this job's platform rule lowers it to 1 MB).
- **Sort-merge join**: both sides are shuffled by the key and sorted; scales to any size, costs two shuffles and two sorts.
- **Shuffled hash join**: both sides shuffled, one side hashed per partition (L13).

![In a sort-merge join the big and the small side both move and are sorted. In a broadcast hash join the big side stays and every executor gets a copy of the small one.](../figures/l9-joins.svg)

1. Every row of the big side goes to the partition of its key and is sorted there.
2. The small side does the same, for a few hundred rows.
3. In a broadcast join, the big side is joined where it was read.
4. The small side is collected on the driver and copied to every executor.

### 2. Estimates vs measurements

Before the run, Spark estimates sizes from table statistics. After a filter or an aggregation it can only guess, and it guesses high: it does not know how many rows a condition on a sum will keep. `explain("cost")` shows the estimates.

Adaptive execution (L8) measures instead. Each side of a join that ends in a shuffle is a query stage; once a stage has run, its real size is known and the rest of the plan, joins included, is planned again. If the other side's shuffle is already written by then, Spark reads it locally (`AQEShuffleRead local`) instead of fetching it across executors.

![Timeline: the planner guesses that the small side is too big and plans a sort-merge join. Once the small side's stage has run and was measured, it plans a broadcast join, and the big side reads its own files.](../figures/l9-estimate.svg)

1. Before anything runs, there is only an estimate, and it says that neither side is small.
2. The small side's stage runs. Its output is on disk, so its size is a fact now.
3. With the real size, the rest of the query is planned again, and the join changes.
4. The big side has already written its shuffle files. Each executor reads its own instead of fetching from the others.

So compare the two numbers for your small side, the estimate and the real size, with the threshold. Which one does this job let Spark use?

### 3. Dynamic partition pruning

A related runtime trick: when a partitioned fact table joins a filtered dimension, Spark can take the dimension's surviving keys and prune the fact table's partitions before scanning (`dynamicpruningexpression` in the scan's filters). It needs the join key to be the fact table's partition column.

![A table of events with 30 daily partitions joined with a calendar filtered to two days. Without pruning all 30 are read, with it only days 29 and 30.](../figures/l9-dpp.svg)

1. The query asks for the finale days, but the filter is on the calendar. The scan of the events does not know about it and reads 30 days.
2. With pruning, Spark runs the filtered calendar first and collects the days that are left.
3. It hands them to the scan of the events as a filter on their partition column.

## Why this way? / Other options

> 🚧 **Read this after you pass the level.** It compares designs, and some of that gives a solution away.

- **Why not a `broadcast()` hint?** It works, and it is a promise: when the "small" side grows past what fits in executor memory, the hint still forces it. AQE decides from real sizes every run.
- **Why not raise the threshold?** The platform rule exists because a broadcast once filled a driver: the driver collects the small side before broadcasting it.

## What changed since the book

- AQE's join switching uses `spark.sql.adaptive.autoBroadcastJoinThreshold` (defaults to the static threshold) and can also choose a shuffled hash join (`spark.sql.adaptive.maxShuffledHashJoinLocalMapThreshold`).
- **Storage-partitioned joins** (Iceberg bucketed tables, Spark 3.3+) avoid the shuffle entirely when both sides are partitioned compatibly (L11, L13).

## Official docs

- [Converting sort-merge join to broadcast join](https://spark.apache.org/docs/latest/sql-performance-tuning.html#converting-sort-merge-join-to-broadcast-join)
- [Join strategy hints](https://spark.apache.org/docs/latest/sql-ref-syntax-qry-select-hints.html#join-hints)
- [Dynamic partition pruning](https://spark.apache.org/docs/latest/sql-performance-tuning.html)
