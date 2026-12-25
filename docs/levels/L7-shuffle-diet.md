# L7 · Shuffle Diet

> 📖 Read first: *Learning Spark* (2nd ed.), chapter 7 ("Optimizing and Tuning Spark Applications")
>
> 🎯 Quests: [L7-1](../quests/L7-1.md) 🔵 · [L7-2](../quests/L7-2.md) 🧠 · [L7-3](../quests/L7-3.md) 🎤
>
> ▶️ Every quest has a page (linked above) with its targets, steps, pictures, and commands; `quest show` prints the short version. New to SLOs? [How grading works](../slo.md)

## The story

Finance wants revenue by player tier: four rows. The job that produces them joins every event with the players table, shuffles the result round-robin "to balance it", deduplicates every event, and only then keeps the paid purchases. It is correct, and it moves the whole table across the network twice.

## Core ideas

### 1. What a shuffle costs

![Two executors in a shuffle: each splits its rows by key, writes them to local disk, sends most of them over the network, and merges what it receives.](../figures/l7-shuffle.svg)

1. Map side: each task sorts its rows by the partition their key belongs to.
2. It writes them to the executor's local disk, serialized.
3. Every reducer fetches its part from every executor. With more executors, a larger share comes from another machine.
4. Reduce side: the parts are merged, and the next operator finds equal keys together.

A row that is dropped after the shuffle has made the whole trip for nothing. The referee adds up the bytes written as `shuffle_write_bytes`. The SQL tab of the Spark UI shows them per Exchange.

### 2. Three ways to shrink a shuffle

1. **Do not shuffle**: does anything after an Exchange need the distribution it made? A shuffle whose work the next shuffle undoes can go.
2. **Fewer rows**: filter before the shuffle. Catalyst pushes filters down past many operators, but not past `dropDuplicates` on another column: it cannot know the duplicates are identical, so moving the filter could change which row survives (picture below).
3. **Fewer columns**: select what you need early. Catalyst prunes unused columns on its own in most plans, but not columns an operator above still references.

![Two rows share an event_id, one with amount 499 and one with null. Deduplicating first may keep the null row, which the filter then drops. Filtering first always keeps 499.](../figures/l7-swap.svg)

1. Two rows share `e1`, and they are not the same: one has an amount. `dropDuplicates(["event_id"])` may keep either.
2. If it keeps row B, the filter for paid purchases drops that one, too, and nothing is left.
3. In the other order, row B is gone before the choice, and row A is always kept. Two orders, two answers: Catalyst may not swap them. Whether *you* may depends on what you know about your duplicates.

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
