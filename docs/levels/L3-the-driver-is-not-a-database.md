# L3 · The Driver Is Not a Database

> 📖 Read first: *Learning Spark* (2nd ed.), chapter 1 ("Spark Application Concepts") and chapter 3
>
> 🎯 Quests: [L3-1](../quests/L3-1.md) 🔵 · [L3-2](../quests/L3-2.md) 💀 · [L3-3](../quests/L3-3.md) 🧠
>
> ▶️ Every quest has a page (linked above) with its targets, steps, pictures, and commands; `quest show` prints the short version. New to SLOs? [How grading works](../slo.md)

## The story

Live ops wants per-player stats. The previous owner knew pandas, so the script calls `toPandas()` on all of `bronze.events`, aggregates on the laptop, and sends the result back. It works today. Then finance reports that the revenue job sometimes produced nothing at all: the shared Spark Connect server had restarted during a deploy.

## Core ideas

### 1. Results flow through the driver

![Two timelines. With toPandas, all 612,000 rows go from the executors to the shared driver and then to your program. With a table write, the executors write files and the driver only hears about them.](../figures/l3-results.svg)

1. With `toPandas()` or `collect()`, every executor sends its rows to the driver.
2. The driver is the Connect server, which every team shares. It passes all of them on.
3. Your program holds the whole table in memory.
4. With a write, the executors compute the result and write its files themselves.
5. The driver gets a short message from each task, which says which files it wrote.

The referee measures this as `result_bytes`: the size of all task results sent to the driver.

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

![Timeline: the Connect server is killed and a new one starts without sessions. Calls with the old session fail before and after, a new session works, and the Iceberg tables are there all the time.](../figures/l3-restart.svg)

1. Your session, with its temp views and settings, is in the server's memory.
2. The server is killed. Your program goes on, and its next call fails.
3. A new server is up, but it has never heard of your session. The same call fails again, however often you try.
4. A new session works. It starts empty.
5. The tables are files in object storage and an entry in the catalog. They never noticed.

### 4. Retries need idempotent writes

The simplest recovery is to run the whole job again. That is only safe when running it twice gives the same result as running it once:

- `writeTo(t).append()` adds rows: a second run doubles them.
- `writeTo(t).createOrReplace()` and `overwritePartitions()` replace atomically in one Iceberg commit: a second run replaces the first.

![Two timelines of a job that fails after its write and runs again. With append the table has every day twice, with an atomic replace every day is there once.](../figures/l3-append-twice.svg)

1. Run 1 commits its rows and then fails, before anyone learns that the write worked.
2. So the whole job runs again.
3. With `append()`, run 2 adds the same rows to those of run 1.
4. The same failure, with a write that replaces the table.
5. Run 2 does not need to know how far run 1 got.
6. The table holds what the last run wrote, and nothing else.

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
