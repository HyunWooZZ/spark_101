# L18 · Streaming the Season

> 📖 Read first: *Learning Spark* (2nd ed.), chapter 8 ("Structured Streaming")
>
> 🎯 Quests: [L18-1](../quests/L18-1.md) 💀 · [L18-2](../quests/L18-2.md) 🧠
>
> ▶️ Every quest has a page (linked above) with its targets, steps, pictures, and commands; `quest show` prints the short version. New to SLOs? [How grading works](../slo.md)

## The story

Finance wants paid purchases as they land. A streaming query reads `bronze.events` commit by commit and copies the paid purchases into `finance.paid_events`. It restarts itself when the shared server comes back, and the first restart doubles part of the table.

## Core ideas

### 1. A stream is a table that keeps growing

Structured Streaming runs your query on each new piece of input (a micro-batch). An Iceberg table is a streaming source: every commit is a snapshot, and the query reads the snapshots it has not seen (`streaming-max-files-per-micro-batch` caps a batch). Kafka works the same way with offsets (Kafka Quest's topics would be the natural source in production).

### 2. Exactly once = three parts

```
replayable source      the same batch can be read again (snapshots, offsets)
durable checkpoint     offsets written before a batch, a commit written after it
idempotent sink        writing the same batch twice changes nothing
```

On restart, Spark reads the checkpoint: batches with a commit are done; a batch with offsets but no commit is **replayed**. So the checkpoint must outlive whatever runs the query: a pod's own file system goes with the pod. The lab has a location on the node, `studio.checkpoint(name)`; production uses object storage.

![Two timelines. A batch is written, the server restarts before the commit, and the batch runs again. When the checkpoint was on the lost disk, the query starts again at the first batch.](../figures/l18-replay.svg)

1. Before a batch runs, the checkpoint notes what belongs to it.
2. The batch is written to the table. The server restarts before the checkpoint can note that, too.
3. The new query finds the batch started and not finished, so it runs it again.
4. The table gets the same rows a second time.
5. If the checkpoint was on the disk of the pod that died, the new query knows nothing at all, and starts from the first commit of the source.
6. Now the table gets everything a second time.

A replayed batch was possibly already written. Ask of any sink: what happens when the same batch arrives twice? Two designs make the second write a no-op: a write keyed on the event (`MERGE INTO ... WHEN NOT MATCHED THEN INSERT`), or a sink that remembers which batches it committed, as Iceberg's own streaming sink does (`writeStream.format("iceberg")`).

A `MERGE` looks for matches in the target. Without a condition on the target's partitions it reads the whole table for every micro-batch, a little slower each day. Match on the partition column too when the source has it.

### 3. State, watermarks, and late data

Stateful operators (aggregations, `dropDuplicates`, stream-stream joins, `transformWithState`) keep state in a state store (RocksDB in production) that is checkpointed with the offsets. A **watermark** (`withWatermark("event_time", "1 hour")`) tells Spark how late data may arrive; state older than the watermark is dropped, and events behind it are ignored.

![With a watermark of one hour, the newest event at 12:00 moves the watermark to 11:00. A late event at 11:30 still counts, one at 10:50 is ignored.](../figures/l18-watermark.svg)

1. After batch 1, the newest event time is 12:00, so the watermark moves to 11:00. The hourly window from 10 to 11 is final, and its state is dropped.
2. An event of 11:30 arrives late. Its window, 11 to 12, is still open, so it counts.
3. An event of 10:50 arrives in the same batch. There is no state left to add it to.

## Why this way? / Other options

> 🚧 **Read this after you pass the level.** It compares designs, and some of that gives a solution away.

- **Why `availableNow`?** It processes everything available in batches, then stops: incremental batch processing with streaming's exactly-once bookkeeping. Production jobs often run it on a schedule instead of keeping a query up.
- **Why foreachBatch?** It allows any batch write (MERGE, several tables); with Spark Connect, the function runs on the server in a Python worker.

## What changed since the book

- **Spark Connect streaming** (3.5+), **`transformWithState`** (4.0, arbitrary state with TTL and timers), the **state data source** (read a query's state as a table), and **real-time mode** (4.1, millisecond latency for stateless queries).

## Official docs

- [Structured Streaming programming guide](https://spark.apache.org/docs/latest/streaming/index.html)
- [Iceberg Spark structured streaming](https://iceberg.apache.org/docs/latest/spark-structured-streaming/)
- [Recovering from failures with checkpointing](https://spark.apache.org/docs/latest/streaming/apis-on-dataframes-and-datasets.html#recovering-from-failures-with-checkpointing)
