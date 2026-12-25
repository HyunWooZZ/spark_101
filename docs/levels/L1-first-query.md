# L1 · First Query

> 📖 Read first: *Learning Spark* (2nd ed.), chapters 1-3
>
> 🎯 Quests: [L1-1](../quests/L1-1.md) 🟢 · [L1-2](../quests/L1-2.md) 🔵 · [L1-3](../quests/L1-3.md) 🧠
>
> ▶️ Every quest has a page (linked above) with its targets, steps, pictures, and commands; `quest show` prints the short version. New to SLOs? [How grading works](../slo.md)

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

![Timeline: your program builds a plan and an action sends it to the Connect server, which checks it and gives tasks to the executors. In a second program without an action, the server never hears of the plan.](../figures/l1-client.svg)

1. Your program calls `filter`, `groupBy`, and so on. Each call only adds to a plan on your machine.
2. An action, such as `writeTo(...).createOrReplace()`, sends the plan to the server over gRPC.
3. The server is the **driver**: it checks and optimizes the plan and splits it into tasks.
4. The **executors**, two other pods, run the tasks: they read the Iceberg files from object storage and compute.
5. Your program hears that the table is written. The rows never came to your machine.
6. Another program makes the same calls, and ends without an action.
7. The server never got a plan: no job, no table, and no error either.

`studio.session()` opens a Spark Connect session to `sc://localhost:30152`. The client (`pyspark-client`) has no JVM and holds no data. What it builds is an **unresolved plan**: nobody has checked yet whether the table or its columns exist. The server analyzes it, and splits the work into jobs, stages, and tasks.

### 2. Transformations are lazy; actions run jobs

`spark.table(...)`, `filter`, `groupBy(...).agg(...)` only describe work. `writeTo(...).createOrReplace()`, `count()`, `collect()`, `show()` are actions: each one runs at least one job. Watch the Spark UI (http://localhost:30140) while your program runs: one action, one or more jobs.

### 3. Raw data needs rules

Finance's table has three rules. Each one is a transformation:

- only purchases count (`event_type`),
- a purchase whose payment failed earned nothing (`amount_cents` is null),
- each event counts once (`event_id`), because delivery upstream is *at least once*.

Note what nulls do: `sum` ignores them, `count("*")` counts rows, `count(column)` counts non-null values. A report can have the right revenue and the wrong purchase count.

![Four raw rows: a paid purchase, the same event delivered again, a purchase with a null amount, and a refund. Only the first one should count.](../figures/l1-rules.svg)

1. A paid purchase. It adds its amount and one purchase.
2. The same event, delivered a second time: the same `event_id`, and everything about it counts twice.
3. A purchase whose payment failed. `sum` ignores the null, `count("*")` does not.
4. A refund. It has an `amount_cents`, too, and a sum does not ask what kind of event it came from.

## Quests

Work from the quest's own page, linked at the top. It repeats what is below for that quest.

### 🟢 L1-1 Hello, Spark Connect

While the check runs, watch the pods from a second terminal, and the jobs in the Spark UI (<http://localhost:30140>):

```bash
kubectl -n spark get pods -w
```

## Why this way? / Other options

> 🚧 **Read this after you pass the level.** It compares designs, and some of that gives a solution away.

- **Why a table, not printed output?** Finance reads the table. Printing means `collect()`: every row travels from the executors through the driver over gRPC to your laptop. Writing keeps the data in the cluster, and the referee grades what finance would read.
- **Why Spark Connect instead of `spark-submit`?** The client/server split is how notebooks, IDEs, and services use Spark today, and it is how one server serves many teams (L16). You will still submit a classic application by hand in L15, to see what the operator automates.
- **Why `writeTo(...).createOrReplace()`?** It is the DataFrameWriterV2 API for catalog tables such as Iceberg: the table is replaced atomically in one commit, so finance never sees half a report.

## What changed since the book

- **Spark Connect** (3.4, mature in 4.x): the book's programs *are* the driver. Here the driver is a server in Kubernetes and your program is a thin client (`pyspark-client`, no JVM). Some classic APIs (`SparkContext`, RDDs) are not on the thin client.
- **ANSI SQL mode is on by default** (4.0): invalid casts and overflows fail instead of silently becoming null.
- **Spark on Kubernetes with an operator**: the book runs Spark locally or on a standalone cluster. Here the Apache Spark Kubernetes Operator runs the Connect server as a `SparkApplication` (`kubectl -n spark get sparkapp`).

## Official docs

- [Spark Connect overview](https://spark.apache.org/docs/latest/spark-connect-overview.html)
- [PySpark DataFrame API](https://spark.apache.org/docs/latest/api/python/reference/pyspark.sql/dataframe.html): `filter`, `dropDuplicates`, `groupBy`, `writeTo`
- [Built-in functions](https://spark.apache.org/docs/latest/api/python/reference/pyspark.sql/functions.html): `to_date`, `sum`, `count`
- [Iceberg Spark writes](https://iceberg.apache.org/docs/latest/spark-writes/)
