# L7 · Shuffle Diet

> 📖 Read first: *Learning Spark* (2nd ed.), chapter 7 ("Optimizing and Tuning Spark Applications")
> 🎯 Quests: L7-1 🔵 · L7-2 🧠 · L7-3 🎤
> ▶️ Work from `quest show`: it has everything a quest needs, and links back to the sections to read here. New to SLOs? [How grading works](../slo.md)

## The story

Finance wants revenue by player tier: four rows. The job that produces them joins every event with the players table, shuffles the result round-robin "to balance it", deduplicates every event, and only then keeps the paid purchases. It is correct, and it moves the whole table across the network twice.

## Core ideas

### 1. What a shuffle costs

```
 map side (every executor)                      reduce side (every executor)
 rows ─▶ partition by key ─▶ sorted blocks on local disk ── network fetch ──▶ merge ─▶ next operator
```

Every row an Exchange receives is serialized, written to local disk, and fetched over the network by the reducer that owns its key. The referee adds up the bytes written as `shuffle_write_bytes`. The SQL tab of the Spark UI shows them per Exchange.

### 2. Three ways to shrink a shuffle

1. **Do not shuffle**: a `repartition(200)` before an aggregation adds a round-robin shuffle that the aggregation's own shuffle then undoes.
2. **Fewer rows**: filter before the shuffle. Catalyst pushes filters down past many operators, but not past `dropDuplicates` on another column: it cannot know the duplicates are identical, so moving the filter could change which row survives.
3. **Fewer columns**: select what you need early. Catalyst prunes unused columns on its own in most plans, but not columns an operator above still references.

### 3. Join where the data is small

`bronze.players` is small (20,000 rows), so Spark broadcasts it: every executor gets a copy and the large side does not move for the join. Aggregating per player first makes the large side small too, and the join then touches 20,000 rows instead of 600,000.

## Why this way? / Other options

> 🚧 **Read this after you pass the level.** It compares designs, and some of that gives a solution away.

- **Why not raise `spark.sql.shuffle.partitions`?** It changes how many reducers there are, not how many bytes move. Act 3 lets AQE coalesce partitions to the data.
- **Why does the broadcast happen without a hint?** Tables under `spark.sql.autoBroadcastJoinThreshold` (10 MB by default) are broadcast; AQE also switches joins to broadcast at runtime (L9).

## What changed since the book

- **AQE** (on by default) coalesces shuffle partitions and switches joins after seeing real sizes; it cannot remove a shuffle your code asked for.
- **Push-based shuffle** and remote shuffle services (Celeborn, cloud shuffle storage) change where shuffle blocks live, not how many bytes your plan moves.

## Official docs

- [SQL performance tuning](https://spark.apache.org/docs/latest/sql-performance-tuning.html)
- [Join strategy hints](https://spark.apache.org/docs/latest/sql-ref-syntax-qry-select-hints.html)
- [Shuffle behavior configuration](https://spark.apache.org/docs/latest/configuration.html#shuffle-behavior)
