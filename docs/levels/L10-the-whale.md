# L10 · The Whale

> 📖 Read first: *Learning Spark* (2nd ed.), chapter 7 ("Optimizing and Tuning") and chapter 12 ("Adaptive Query Execution": skew join)
>
> 🎯 Quests: [L10-1](../quests/L10-1.md) 💀 · [L10-2](../quests/L10-2.md) 🧠 · [L10-3](../quests/L10-3.md) 🎤
>
> ▶️ Every quest has a page (linked above) with its targets, steps, pictures, and commands; `quest show` prints the short version. New to SLOs? [How grading works](../slo.md)

## The story

A streamer signed with the studio and plays all day on stream: player `p0000000` now makes 30% of all events. Live ops' "longest break" job still finishes, but in the Spark UI one task of the window stage runs long after every other task has finished.

## Core ideas

### 1. Skew, measured

Skew is a key with far more rows than the others. Every operator that needs a key's rows together puts all of them in one partition, so one task reads a third of the data while the others read a sliver:

![Four tasks of one stage. Three are short, the fourth has the whale and reads a third of all rows. The stage ends when the fourth is done.](../figures/l10-skew.svg)

1. Most tasks are done early. Their cores have nothing else to do, because the next stage needs all of this one.
2. The stage takes as long as its biggest task.

The referee measures it in records, which are the same on every machine:

```
skew_ratio = shuffle records of the biggest task / of the median task
```

The run's worst stage counts.
In the Spark UI: Stages tab, a stage's summary metrics, max vs median of "Shuffle Read Records".

### 2. What the engine fixes and what it cannot

| Operator | Skewed key | Who fixes it |
|---|---|---|
| `groupBy(k).agg(sum, count, ...)` | barely hurts | partial aggregation on the map side: each task sends one row per key |
| sort-merge join on `k` | hurts | **AQE skew join**: splits the skewed partition and replicates the matching side, when a partition is over `skewedPartitionFactor` × median and `skewedPartitionThresholdInBytes` |
| window `partitionBy(k)`, non-combinable aggregations | hurts | nobody: the rows must meet in one task |

![What leaves the map side for the whale: a sum sends one row per task, a join and a window send every row, and all of them go to one task.](../figures/l10-who-fixes.svg)

1. Each map task adds up its part of the whale's rows and sends one row. However big the whale is, little moves.
2. A join needs the rows themselves, and they all go to one task. AQE can split that task, because each row finds its partner without the others (L13).
3. A window compares each row with its neighbors, so the rows have to be in one task, in order. Nobody can split it for you.

### 3. Design it away

- **A finer key the logic allows.** An operator needs rows together only if one output value compares them. Take one row of your output table and ask: which input rows decide its value, and which of those does it ever compare with each other? If that is less than everything the key owns, the smaller group is just as correct a key, and a heavy player falls apart into many of them.
- **Salting** when no such key exists: add a random part (`salt = hash(x) % n`) to the key, compute per salted key, then combine the partial results per real key. It works for combinable logic (sums, maxes of partial maxes), not for a window whose rows must be in order together.

![A salted sum gives two partial sums that add up to the right total. The same salt separates events at 9:00, 9:10, and 9:40, so one piece finds a break of 40 minutes that never happened.](../figures/l10-salt.svg)

1. Two pieces of the whale, two partial sums. Adding them up gives the same total as one task would have.
2. The same salt on a list of events. This piece has 9:00 and 9:40 and reports a break of 40 minutes.
3. The event at 9:10 is in the other piece. No way of combining the two results can repair that.

## Why this way? / Other options

> 🚧 **Read this after you pass the level.** It compares designs, and some of that gives a solution away.

- **Why not lower the skew-join thresholds?** They apply to joins; a window is not a join, and its plan has no join to split.
- **Why not more shuffle partitions?** All of one key's rows hash to one partition, however many there are.
- **Why does the job set 128 KB partitions?** Small executors; it also scales the lab down: AQE packs the other partitions up to the target size, so skew shows as the whale's partition against a target. At 64 MB targets the same happens with gigabytes per key.

## A warning about small test data

AQE packs partitions up to its target size. On test data far smaller than production, a skewed key can share a partition with everything else, and skew does not show at all: this level first measured a skew ratio of 2 with 1 MB targets, and the whale only stood out at 128 KB. Test skew handling at a realistic ratio of key size to partition size, or lower the targets in the test like this level does.

## What changed since the book

- AQE's skew join is on by default (Spark 3.2+), and since 3.3 can also split skew in more join shapes (`spark.sql.adaptive.forceOptimizeSkewedJoin` for cases that add a shuffle).
- `REBALANCE` hints (Spark 3.2+) spread output rows evenly before a write, and split skewed partitions of the rebalance itself.

## Official docs

- [Optimizing skew join](https://spark.apache.org/docs/latest/sql-performance-tuning.html#optimizing-skew-join)
- [Window functions](https://spark.apache.org/docs/latest/sql-ref-syntax-qry-select-window.html)
