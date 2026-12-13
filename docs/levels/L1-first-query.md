# L1 · First Query

> 📖 Read first: *Learning Spark* (2nd ed.), chapters 1-3
> 🎯 Quests: L1-1 🟢 · L1-2 🔵 · L1-3 🧠
> 📜 SLA and SLOs: `quest show L1-2` and [how grading works](../slo.md)

## The story

Partition Studio's events now land in the lake (`bronze.events`, an Iceberg table), and your first ticket on the analytics team is from finance: *"The daily revenue table is a bit high, and the purchase counts are off."* The previous owner left `daily_revenue.py` and a shared Spark Connect server running in the studio's Kubernetes cluster.

`bronze.events` holds raw game events:

| column | meaning |
|---|---|
| `event_id` | unique per event; the pipeline upstream delivers some events twice |
| `player_id` | `p0000042` |
| `event_type` | `login`, `match_end`, `purchase`, `refund` |
| `event_time` | when it happened (UTC) |
| `amount_cents` | for purchases and refunds; **null when the payment failed** |
| `item_id`, `country` | what was bought, where the player is |

The referee knows the exact answer for every day, because quest generated the events and counted them as it wrote them.

## Core ideas

### 1. Your program is a client, not Spark

```
 your Codespace                     Kubernetes (namespace spark)
 ┌──────────────────────┐   gRPC    ┌─────────────────────────────┐
 │ daily_revenue.py      │ ───────▶ │ connect-0-driver             │
 │ pyspark-client        │  plans   │  Spark Connect server        │
 │ (no JVM, no data)     │ ◀─────── │  = the driver: plans, schedules│
 └──────────────────────┘ results  │      │ tasks                  │
                                   │      ▼                        │
                                   │ connect-exec-1  connect-exec-2│
                                   │  executors: read files, compute│
                                   └─────────────────────────────┘
```

`studio.session()` opens a Spark Connect session to `sc://localhost:30152`. Every DataFrame call on the client builds an **unresolved plan**; nothing is checked or run until an action sends the plan to the server. The server is the **driver**: it analyzes and optimizes the plan, splits it into jobs, stages, and tasks, and hands tasks to **executors**, which read the Iceberg files from object storage and compute.

### 2. Transformations are lazy; actions run jobs

`spark.table(...)`, `filter`, `groupBy(...).agg(...)` only describe work. `writeTo(...).createOrReplace()`, `count()`, `collect()`, `show()` are actions: each one runs at least one job. Watch the Spark UI (http://localhost:30140) while your program runs: one action, one or more jobs.

### 3. Raw data needs rules

Finance's SLA hides three rules. Each one is a transformation:

- only purchases count (`event_type`),
- a purchase whose payment failed earned nothing (`amount_cents` is null),
- each event counts once (`event_id`), because delivery upstream is *at least once*.

Note what nulls do: `sum` ignores them, `count("*")` counts rows, `count(column)` counts non-null values. A report can have the right revenue and the wrong purchase count.

## Why this way? / Other options

- **Why a table, not printed output?** Finance reads the table. Printing means `collect()`: every row travels from the executors through the driver over gRPC to your laptop. Writing keeps the data in the cluster, and the referee grades what finance would read.
- **Why Spark Connect instead of `spark-submit`?** The client/server split is how notebooks, IDEs, and services use Spark today, and it is how one server serves many teams (L16). You will still submit a classic application by hand in L15, to see what the operator automates.
- **Why `writeTo(...).createOrReplace()`?** It is the DataFrameWriterV2 API for catalog tables such as Iceberg: the table is replaced atomically in one commit, so finance never sees half a report.

## What changed since the book

- **Spark Connect** (3.4, mature in 4.x): the book's programs *are* the driver. Here the driver is a server in Kubernetes and your program is a thin client (`pyspark-client`, no JVM). Some classic APIs (`SparkContext`, RDDs) are not on the thin client.
- **ANSI SQL mode is on by default** (4.0): invalid casts and overflows fail instead of silently becoming null.
- **Spark on Kubernetes with an operator**: the book runs Spark locally or on a standalone cluster. Here the Apache Spark Kubernetes Operator runs the Connect server as a `SparkApplication` (`kubectl -n spark get sparkapp`).

## Quests

- **L1-1 🟢 Hello, Spark Connect.** Finish `hello.py`. Predict first where the counting happens; watch `kubectl -n spark get pods -w` while it runs.
- **L1-2 🔵 Finance's daily revenue.** Fix `daily_revenue.py` against the SLA.
- **L1-3 🧠 Where did it run?** Answer in `NOTES.md`.

## Official docs

- [Spark Connect overview](https://spark.apache.org/docs/latest/spark-connect-overview.html)
- [PySpark DataFrame API](https://spark.apache.org/docs/latest/api/python/reference/pyspark.sql/dataframe.html): `filter`, `dropDuplicates`, `groupBy`, `writeTo`
- [Built-in functions](https://spark.apache.org/docs/latest/api/python/reference/pyspark.sql/functions.html): `to_date`, `sum`, `count`
- [Iceberg Spark writes](https://iceberg.apache.org/docs/latest/spark-writes/)
