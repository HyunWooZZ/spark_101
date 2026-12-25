# L6 · Help the Optimizer

> 📖 Read first: *Learning Spark* (2nd ed.), chapters 4-5 (Spark SQL, user-defined functions, data sources)
>
> 🎯 Quests: [L6-1](../quests/L6-1.md) 🔵 · [L6-2](../quests/L6-2.md) 🔵 · [L6-3](../quests/L6-3.md) 🔵 · [L6-4](../quests/L6-4.md) 🧠
>
> ▶️ Every quest has a page (linked above) with its targets, steps, pictures, and commands; `quest show` prints the short version. New to SLOs? [How grading works](../slo.md)

## The story

Two jobs, two ways of tying Catalyst's hands. The XP job hides a three-line rule in a Python function. The weekly revenue job filters dates through a string format, so Iceberg cannot tell which files hold the week and Spark reads the whole season.

## Core ideas

### 1. A Python UDF is a boundary

![Timeline: for every batch, the executor's JVM pickles rows and sends them to a Python worker, which calls the function for each row and sends the results back. A built-in function runs in the JVM.](../figures/l6-udf.svg)

1. The JVM pickles a batch of rows and sends it to a Python process next to it.
2. Python unpacks the batch and calls your function once per row.
3. The results are pickled, sent back, and unpacked.
4. And again, for every batch of the table.
5. A built-in expression is compiled into the same JVM code as the filter before it and the aggregate after it.

The plan shows it as `BatchEvalPython` (or `ArrowEvalPython` for Arrow-optimized and pandas UDFs). Catalyst cannot look inside: no code generation across it, no pushing filters through it, a serialization round trip per batch. Built-in functions stay in generated JVM code, so the first question about any UDF is whether built-ins can say the same.

With Spark Connect, the UDF is pickled **on your machine** and unpickled on the executors, which is why the lab pins the client's Python to the executors' minor version.

### 2. Predicate pushdown and file pruning

`bronze.events` is partitioned by `day(event_time)`, and every data file records min/max per column. When Spark hands Iceberg a filter like `event_time >= TIMESTAMP '2026-09-24 00:00:00'`, Iceberg skips whole partitions and files before reading a row. Look at the scan's details in the plan:

```
IcebergScan(table=lake.bronze.events, ..., filters=event_time >= ..., event_time < ..., ...)
```

`date_format(event_time, 'yyyy-MM-dd') BETWEEN ...` is not a filter on the column; it is a filter on a function of it, which Iceberg cannot map to partition values. It stays in Spark, after every row was read.

![The files of 30 days under two filters. With a range on event_time, 23 days are skipped and 7 are read. With date_format, all 30 days are read and 23 of them thrown away.](../figures/l6-pruning.svg)

1. The filter is a range on `event_time`. Iceberg compares it with each partition's day and never opens the files of the first 23.
2. The filter is on a string that exists only after Spark has read the row and formatted it. Iceberg has nothing to compare, so every file is opened.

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
