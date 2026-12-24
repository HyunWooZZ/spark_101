# L2 · The Lazy Report

> 📖 Read first: *Learning Spark* (2nd ed.), chapters 2-3, and "Caching and Persistence of Data" in chapter 7
> 🎯 Quests: L2-1 🔵 · L2-2 🧠
> ▶️ Work from `quest show`: it has everything a quest needs, and links back to the sections to read here. New to SLOs? [How grading works](../slo.md)

## The story

Finance liked L1's table and now wants a second one, revenue by country, from the same paid purchases. The previous owner's script writes both and prints a purchase count in between. It is correct. It also reads all of `bronze.events` three times every morning, and the lake bills by data read.

## Core ideas

### 1. Every action runs its whole plan

A DataFrame is a recipe. `paid` is "read bronze.events, filter, deduplicate"; `daily` is "`paid`, then group and sum". When an action runs, Spark executes the recipe **from the source**: nothing from a previous action is reused unless you asked for it.

```
paid.count()                     → read bronze.events, filter, dedup, count
daily.writeTo(...)               → read bronze.events, filter, dedup, group, write
by_country.writeTo(...)          → read bronze.events, filter, dedup, group, write
```

Three actions, three reads. The `count()` for a log line costs as much as a report.

### 2. Caching shares work between actions

`paid.cache()` marks the DataFrame. The first action that computes it stores its partitions on the executors (memory, spilling to disk), and later actions read them from there instead of from the lake. `unpersist()` frees them; in a `finally`, it also runs when a report fails. A cache keeps every column it is given, so select the ones you need first. With Spark Connect, the cache belongs to the **server**: it outlives your program and every session on the server shares it, until someone unpersists it.

### 3. With Spark Connect, plans are checked late

The client builds unresolved plans and does not know the table's columns. A misspelled column is found when the plan reaches the server: at the first action, or when you ask for `df.columns` / `df.schema`, which are round trips to the server for analysis.

## How the referee measures reads

`input_records` adds up the rows each task read from its input. Reading `bronze.events` (about 612,000 rows) three times is 1.8 million; reading cached partitions counts cached batches of thousands of rows, so a cached read barely adds anything.

## Why this way? / Other options

> 🚧 **Read this after you pass the level.** It compares designs, and some of that gives a solution away.

- **Why not compute both tables in one query?** You could union them into one wide result, but the two tables have different keys and consumers. Caching is the general tool: one expensive input, several cheap outputs.
- **`cache()` or `persist(StorageLevel...)`?** For DataFrames, `cache()` is `persist(MEMORY_AND_DISK)` (deserialized). Other levels trade memory for CPU; L14 measures them.
- **Why unpersist?** On a shared server, a forgotten cache is memory another team cannot use. Spark evicts least-recently-used blocks under pressure, but the eviction is someone else's slowdown.

## What changed since the book

- **Spark Connect**: the book's `spark.catalog.clearCache()` and `df.cache()` act on your own driver. Here they act on a shared server, so cache hygiene is a team concern.
- **Adaptive execution** (on by default since 3.2) changes how a cached DataFrame's partitions are read, but not whether the source is read again.

## Official docs

- [DataFrame.cache / persist / unpersist](https://spark.apache.org/docs/latest/api/python/reference/pyspark.sql/dataframe.html)
- [Caching data (SQL performance tuning)](https://spark.apache.org/docs/latest/sql-performance-tuning.html#caching-data)
- [Spark Connect overview](https://spark.apache.org/docs/latest/spark-connect-overview.html)
