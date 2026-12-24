# L13 · The Whale Returns

> 📖 Read first: *Learning Spark* (2nd ed.), chapter 7 ("Spark Joins") and chapter 12 ("Adaptive Query Execution": skew join)
> 🎯 Quests: L13-1 💀 · L13-2 🧠
> ▶️ Work from `quest show`: it has everything a quest needs, and links back to the sections to read here. New to SLOs? [How grading works](../slo.md)

## The story

The streamer from L10 is back, this time on the join side. Live ops joins every event with a per-player totals table. On this server nothing is broadcast (the shared driver ran out of memory once), so it is a sort-merge join, and the whale's partition makes one task do a third of it.

## Core ideas

### 1. Four join strategies

| Strategy | Moves | Good when |
|---|---|---|
| Broadcast hash join | the small side to every executor | one side fits in memory everywhere |
| Shuffled hash join | both sides, by key; hashes one side per partition | one side is much smaller per partition; no sort needed |
| Sort-merge join | both sides, by key; sorts both | any size; the default for large joins |
| Storage-partitioned join | nothing | both tables bucketed compatibly (L11) |

### 2. AQE's skew join

After the shuffle map stages, AQE knows every partition's size. A partition of one side is **skewed** when it is larger than both:

- `spark.sql.adaptive.skewJoin.skewedPartitionFactor` (5) × the median partition, and
- `spark.sql.adaptive.skewJoin.skewedPartitionThresholdInBytes` (256 MB).

AQE then splits it into pieces of about the advisory size and **replicates** the other side's matching partition to each piece. The final plan's SortMergeJoin says `isSkew=true`. The defaults are tuned for production sizes. How big is the whale's partition here, and which of the two conditions does it meet?

### 3. Salting by hand

Where AQE cannot help (a shape it does not recognize, an old Spark), salt: add `salt = rand() * n` to the skewed side, explode the other side over all n salts, and join on (key, salt). The whale's rows spread over n partitions; the small side is copied n times.

## Why this way? / Other options

> 🚧 **Read this after you pass the level.** It compares designs, and some of that gives a solution away.

- **Does the join need every event?** Often the best cure for a skewed join is to aggregate before it. Counting events per player and day first leaves the whale thirty rows instead of 180,000, and no skew setting is needed. That works because a count can be summed up later; a join that needs the single events still needs AQE or salt.
- **Why not a broadcast hint?** It breaks the platform rule, and the referee counts broadcast joins here.
- **Why not more shuffle partitions?** All of the whale's rows hash to one partition, however many there are.

## What changed since the book

- Skew join handling covers more shapes since Spark 3.3 (`forceOptimizeSkewedJoin` accepts an extra shuffle), and shuffled hash joins are skew-split too.

## Official docs

- [Optimizing skew join](https://spark.apache.org/docs/latest/sql-performance-tuning.html#optimizing-skew-join)
- [Join strategy hints](https://spark.apache.org/docs/latest/sql-ref-syntax-qry-select-hints.html#join-hints)
