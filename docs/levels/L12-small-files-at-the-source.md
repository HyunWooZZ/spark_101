# L12 · Small Files at the Source

> 📖 Read first: *Learning Spark* (2nd ed.), chapter 7 ("Optimizing and Tuning") and chapter 9 ("Building Reliable Data Lakes")
> 🎯 Quests: L12-1 🔵 · L12-2 🧠
> ▶️ Work from `quest show`: it has everything a quest needs, and links back to the sections to read here. New to SLOs? [How grading works](../slo.md)

## The story

Everyone reads silver.events. Its writer spreads rows over 48 tasks "to use every core" and turns Iceberg's write distribution off "to skip a shuffle". The table has about 1,400 files for 30 days.

## Core ideas

### 1. Files = tasks × partitions they touch

Each writing task opens one file per table partition it receives rows for. With rows spread randomly, every task holds rows of every day:

```
48 tasks × 30 days  ─▶  ~1,440 files of ~400 rows
30 days, one writer each  ─▶  30 files of ~20,000 rows
```

### 2. Write distribution modes

Iceberg tells Spark how to distribute rows to the writing tasks, through the table property `write.distribution-mode`:

| Mode | Spark does | Files per partition | Cost |
|---|---|---|---|
| `none` | nothing | up to one per task | no shuffle, many files |
| `hash` (default for partitioned tables) | shuffles by partition key | about one (AQE splits big ones) | one shuffle |
| `range` | range-partitions by partition key and sort order, sorts | about one, sorted | sampling, shuffle, sort |

The shuffle a `hash` write adds is usually far cheaper than the reads that small files cost every reader afterwards.

## Why this way? / Other options

> 🚧 **Read this after you pass the level.** It compares designs, and some of that gives a solution away.

- **Why not `coalesce(8)`?** Fewer tasks, still each in every day: 240 files.
- **Why not compact later?** Compaction (`rewrite_data_files`, L19) repairs small files, and costs a rewrite of the data. Most lakes need both: distribution for batch writes, compaction for streaming writes that commit often.

## What changed since the book

- Iceberg sets the distribution mode per table (and per write with `distribution-mode` options), and Spark 3.2+ honors the requested distribution and ordering, with AQE sizing the partitions (`write.spark.advisory-partition-size-bytes`).

## Official docs

- [Iceberg Spark writes: distribution modes](https://iceberg.apache.org/docs/latest/spark-writes/#writing-distribution-modes)
- [Iceberg table properties: write](https://iceberg.apache.org/docs/latest/configuration/#write-properties)
