# L5 · Read the Plan

> 📖 Read first: *Learning Spark* (2nd ed.), chapter 3 ("The Catalyst Optimizer") and chapter 7 ("Data Partitioning")
> 🎯 Quests: L5-1 🟢 · L5-2 🔵
> ▶️ Work from `quest show`: it has everything a quest needs, and links back to the sections to read here. New to SLOs? [How grading works](../slo.md)

## The story

Act 2 starts with a complaint from the platform side: the hourly player-activity job keeps the shared server's executors busy shuffling. The job is correct. Nobody ever read its plan.

## Core ideas

### 1. From your code to a physical plan

```
DataFrame calls ─▶ unresolved logical plan ─▶ analyzed ─▶ optimized ─▶ physical plan ─▶ (AQE re-plans as stages finish)
                     (client, Connect)          (server: Catalyst)                        (server: adaptive execution)
```

With Spark Connect the client only builds the unresolved plan; analysis and optimization happen on the server. `df.explain("formatted")` asks the server for the result: a tree, then one numbered section of details per operator.

### 2. Read it bottom up

```
AdaptiveSparkPlan
+- HashAggregate(keys=[player_id], functions=[count(day), sum(count)])        ← final aggregate
   +- Exchange hashpartitioning(player_id, 200)                              ← shuffle by player
      +- HashAggregate(keys=[player_id], functions=[partial_count(day), ...]) ← partial aggregate, map side
         ...
            +- BatchScan lake.bronze.events                                   ← the source
```

Leaves are scans. Above them, filters and projections run in the same stage (whole-stage codegen, marked `*`). Every `Exchange` ends a stage: it hash-partitions (or range-partitions, for a sort) rows across executors so the next operator finds equal keys together. `BroadcastExchange` sends a small table to every executor instead.

### 3. Exchanges come from required distributions

An aggregation on keys K needs all rows with the same K in one partition. Spark inserts an Exchange **only if the child's partitioning does not already satisfy it**. Hash partitioning on a subset of K satisfies it: rows partitioned by `player_id` already have every `(player_id, day)` together. So the order and the keys of your operators decide how many Exchanges a plan needs: which single partitioning would satisfy every aggregation in yours?

## Why this way? / Other options

> 🚧 **Read this after you pass the level.** It compares designs, and some of that gives a solution away.

- **Why is the global sort an Exchange?** `orderBy` needs a total order across partitions, so Spark samples the data, picks range boundaries, and shuffles by range. A table has no order; sort only what a person reads.
- **Why not `coalesce` instead of `repartition(8)`?** `coalesce` merges partitions without a shuffle. But here neither is needed: the number of output files is a write concern (Act 3 lets AQE pick it).
- **Could Spark drop the sort itself?** No: the optimizer does not know that a table write ignores order. It removes provably useless operators, not ones that change semantics in principle.

## What changed since the book

- **Adaptive execution** wraps plans in `AdaptiveSparkPlan`; the final plan appears after the job (Spark UI SQL tab, or the event log the referee reads). Act 3 is about it.
- **Spark Connect**: `explain` is a round trip to the server for analysis; the client has no Catalyst.

## Official docs

- [DataFrame.explain](https://spark.apache.org/docs/latest/api/python/reference/pyspark.sql/api/pyspark.sql.DataFrame.explain.html)
- [SQL performance tuning](https://spark.apache.org/docs/latest/sql-performance-tuning.html)
- [DataFrame.repartition](https://spark.apache.org/docs/latest/api/python/reference/pyspark.sql/api/pyspark.sql.DataFrame.repartition.html)
