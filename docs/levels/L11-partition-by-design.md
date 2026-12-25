# L11 · Partition by Design

> 📖 Read first: *Learning Spark* (2nd ed.), chapter 7 ("Data Partitioning") and chapter 9 ("Building Reliable Data Lakes")
>
> 🎯 Quests: [L11-1](../quests/L11-1.md) 🔵 · [L11-2](../quests/L11-2.md) 🧠
>
> ▶️ Every quest has a page (linked above) with its targets, steps, pictures, and commands; `quest show` prints the short version. New to SLOs? [How grading works](../slo.md)

## The story

Act 4 is about the lake's layout. Trust and safety looks up a few flagged players many times a day, in a copy of the events laid out exactly like bronze: by day. Every lookup reads every day, because every day holds every player.

## Core ideas

### 1. How Iceberg skips data

Before a scan reads anything, Iceberg plans it from metadata:

```
manifest list ─▶ manifests (partition ranges) ─▶ data files (partition values, per-column min/max)
                 skip manifests                   skip files whose values cannot match the filter
```

A filter prunes a file only if the file's partition values or column statistics rule it out. In a table partitioned by day, every file's player_id range covers almost all players, so `player_id IN (...)` prunes nothing.

![A table partitioned by day. Every file's range of players covers p0001234, so a lookup by player reads all days. A lookup of one day skips all other files.](../figures/l11-skip.svg)

1. The metadata says which players a file covers, from the smallest to the largest. This range includes p0001234, so the file might have it.
2. The same is true for each of the thirty days.
3. For a question about one day, the same table is ideal: the partition value rules out 29 of 30 without opening them.

### 2. Partition transforms

Iceberg partitions by **transforms** of columns, which queries never mention (hidden partitioning):

| Transform | Example | Good for |
|---|---|---|
| `days(ts)`, `hours(ts)` | `days(event_time)` | time-range filters |
| `bucket(N, col)` | `bucket(32, order_id)` | equality and IN on a high-cardinality key; joins (storage-partitioned) |
| `truncate(W, col)` | `truncate(4, item_id)` | prefixes, ranges of strings or numbers |
| `identity(col)` | `country` | low-cardinality columns |

Before you choose, answer three questions about the lookup:

1. Which column does its filter name, and does it ask for one value, a list, or a range?
2. With each transform, how many partitions can hold a matching row?
3. How many partitions, and so files, does that transform make in total?

### 3. The cost side

Every partition multiplies files: partitioning by a column with twenty thousand values makes twenty thousand partitions, each a tiny file (or many). Planning, writing, and maintenance pay per file. Choose the layout for the queries that matter, with a partition count far below the key's distinct values.

## Why this way? / Other options

> 🚧 **Read this after you pass the level.** It compares designs, and some of that gives a solution away.

- **Why not sort by player within each day?** Sorting narrows each file's min/max only when a day has many files; one sorted file per day still spans every player. Sort orders shine within large partitions (L19 compacts with a sort).
- **Why not both day and bucket?** `PARTITIONED BY (days(event_time), bucket(16, player_id))` serves both kinds of query, at 16 × 30 partitions. At this size, too many files; at production size, often the right answer.

## What changed since the book

- **Hidden partitioning and partition evolution** (Iceberg): change the layout with `ALTER TABLE ... ADD PARTITION FIELD` without rewriting old data or queries.
- **Storage-partitioned joins** (Spark 3.3+): two tables bucketed the same way join without a shuffle.

## Official docs

- [Iceberg partitioning](https://iceberg.apache.org/docs/latest/partitioning/)
- [Iceberg Spark DDL: PARTITIONED BY](https://iceberg.apache.org/docs/latest/spark-ddl/#partitioned-by)
- [Iceberg performance: scan planning](https://iceberg.apache.org/docs/latest/performance/)
