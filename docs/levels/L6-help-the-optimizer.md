# L6 · Help the Optimizer

> 📖 Read first: *Learning Spark* (2nd ed.), chapters 4-5 (Spark SQL, user-defined functions, data sources)
> 🎯 Quests: L6-1 🔵 · L6-2 🔵 · L6-3 🔵 · L6-4 🧠
> ▶️ Work from `quest show`: it has everything a quest needs, and links back to the sections to read here. New to SLOs? [How grading works](../slo.md)

## The story

Two jobs, two ways of tying Catalyst's hands. The XP job hides a three-line rule in a Python function. The weekly revenue job filters dates through a string format, so Iceberg cannot tell which files hold the week and Spark reads the whole season.

## Core ideas

### 1. A Python UDF is a boundary

```
JVM executor ── rows (pickled) ──▶ Python worker: xp_of(event_type, amount) ──▶ results ──▶ JVM executor
```

The plan shows it as `BatchEvalPython` (or `ArrowEvalPython` for Arrow-optimized and pandas UDFs). Catalyst cannot look inside: no code generation across it, no pushing filters through it, a serialization round trip per batch. Built-in functions stay in generated JVM code, so the first question about any UDF is whether built-ins can say the same.

With Spark Connect, the UDF is pickled **on your machine** and unpickled on the executors, which is why the lab pins the client's Python to the executors' minor version.

### 2. Predicate pushdown and file pruning

`bronze.events` is partitioned by `day(event_time)`, and every data file records min/max per column. When Spark hands Iceberg a filter like `event_time >= TIMESTAMP '2026-09-24 00:00:00'`, Iceberg skips whole partitions and files before reading a row. Look at the scan's details in the plan:

```
IcebergScan(table=lake.bronze.events, ..., filters=event_time >= ..., event_time < ..., ...)
```

`date_format(event_time, 'yyyy-MM-dd') BETWEEN ...` is not a filter on the column; it is a filter on a function of it, which Iceberg cannot map to partition values. It stays in Spark, after every row was read.

### 3. ANSI mode: Spark 4 refuses silent wrong answers (L6-3)

Spark 4.0 turned `spark.sql.ansi.enabled` on by default. Expressions that used to return NULL or a wrapped number now fail the query:

| Expression | Spark 3 (non-ANSI) | Spark 4 (ANSI) | When NULL is what you mean |
|---|---|---|---|
| `cast('i012' AS INT)` | NULL | `CAST_INVALID_INPUT` | `try_cast` |
| `cast(24000000000 AS INT)` | -1474836480 (wrapped) | `CAST_OVERFLOW` | a wider type (BIGINT, DECIMAL) |
| `bigint + bigint` beyond 2^63 | wrapped | `ARITHMETIC_OVERFLOW` | `try_add`, `try_sum` |
| `x / 0` | NULL | `DIVIDE_BY_ZERO` | `try_divide` |

The fix is in the code, not the setting: turning ANSI off brings the silent wrong numbers back.

## Why this way? / Other options

> 🚧 **Read this after you pass the level.** It compares designs, and some of that gives a solution away.

- **When is a UDF right?** For logic SQL cannot express: a model, a parser, a library call. Prefer Arrow-optimized or pandas UDFs then (columnar batches, far less overhead), and never for if/else.
- **Is `to_date(event_time) = ...` pushed down?** It depends on what Spark can translate for the source; check the plan rather than guessing. A range on the raw column always is.
- **Why does the referee count rows read, not seconds?** `input_records` is the same on every machine; seconds are not.

## What changed since the book

- **Arrow-optimized Python UDFs** (`useArrow=True`, default in later 4.x) and **Python UDTFs / data sources** (4.0) narrow the gap, but the boundary remains.
- **Iceberg** replaces Hive-style partition columns with hidden partitioning: you filter on `event_time`, Iceberg maps it to `event_day` partitions.

## Official docs

- [Python UDFs and pandas UDFs](https://spark.apache.org/docs/latest/api/python/user_guide/sql/arrow_pandas.html)
- [Built-in functions](https://spark.apache.org/docs/latest/api/python/reference/pyspark.sql/functions.html)
- [Iceberg: filter pushdown and partitioning](https://iceberg.apache.org/docs/latest/partitioning/)
