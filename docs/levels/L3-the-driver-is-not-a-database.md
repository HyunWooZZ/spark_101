# L3 · The Driver Is Not a Database

> 📖 Read first: *Learning Spark* (2nd ed.), chapter 1 ("Spark Application Concepts") and chapter 3
> 🎯 Quests: L3-1 🔵 · L3-2 💀 · L3-3 🧠
> ▶️ Work from `quest show`: it has everything a quest needs, and links back to the sections to read here. New to SLOs? [How grading works](../slo.md)

## The story

Live ops wants per-player stats. The previous owner knew pandas, so the script calls `toPandas()` on all of `bronze.events`, aggregates on the laptop, and sends the result back. It works today. Then finance reports that the revenue job sometimes produced nothing at all: the shared Spark Connect server had restarted during a deploy.

## Core ideas

### 1. Results flow through the driver

```
executors ──task results──▶ driver (Connect server) ──Arrow batches──▶ your program
```

`collect()` and `toPandas()` make every executor send its rows to the driver, which sends them to the client. On a shared Connect server, that driver serves every team; your laptop holds the whole table too. The referee measures this as `result_bytes`: the size of all task results sent to the driver. A job that writes a table sends back only small commit messages.

### 2. Aggregate where the data is

Everything the pandas code does is a DataFrame operation: filter, `dropDuplicates`, `groupBy`, conditional sums (`sum(when(...))`, `count_if`). One `groupBy` can compute purchases, spent cents, and matches in a single pass on the executors.

### 3. A server restart loses sessions, not tables

| Lives in | Survives a server restart? |
|---|---|
| Iceberg tables (object storage + catalog) | yes |
| Sessions, temporary views, session config | no |
| Cached DataFrames | no |
| Running queries | no, they fail |

The Connect client retries transient network errors on its own, but a session the server forgot is gone for good: the client gets an error and must open a new session (`studio.session()`).

### 4. Retries need idempotent writes

The simplest recovery is to run the whole job again. That is only safe when running it twice gives the same result as running it once:

- `writeTo(t).append()` adds rows: a second run doubles them.
- `writeTo(t).createOrReplace()` and `overwritePartitions()` replace atomically in one Iceberg commit: a second run replaces the first.

And retry only what another attempt can fix. PySpark's errors all derive from `pyspark.errors.PySparkException`: a lost server shows up as one of them, and so does an `AnalysisException` for a misspelled column, which fails the same way every time. A bare `except Exception` retries both, and your own bugs too. Limit the attempts, pause between them, and let the last failure out, so that the job fails loudly instead of reporting success.

## Why this way? / Other options

> 🚧 **Read this after you pass the level.** It compares designs, and some of that gives a solution away.

- **Why not checkpoint progress and resume?** For a job of minutes, a whole retry is simpler and correct. Long jobs split into idempotent steps (one table each) and retry only the failed step.
- **Why does the client not retry everything?** It cannot know whether a failed request had side effects. Retrying the job is the application's decision, because only the application knows its writes are idempotent.

## What changed since the book

- **Spark Connect** separates the client from the driver: a client crash no longer kills the job, and a driver restart no longer kills the client process. Sessions moved into the server.
- **Arrow** carries results to Python clients (`toPandas` with Connect always uses Arrow).

## Official docs

- [Spark Connect overview](https://spark.apache.org/docs/latest/spark-connect-overview.html)
- [DataFrameWriterV2](https://spark.apache.org/docs/latest/api/python/reference/pyspark.sql/api/pyspark.sql.DataFrameWriterV2.html)
- [PySpark errors](https://spark.apache.org/docs/latest/api/python/reference/pyspark.errors.html)
- [Iceberg Spark writes](https://iceberg.apache.org/docs/latest/spark-writes/)
