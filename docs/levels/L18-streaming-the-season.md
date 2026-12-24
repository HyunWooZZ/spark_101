# L18 · Streaming the Season

> 📖 Read first: *Learning Spark* (2nd ed.), chapter 8 ("Structured Streaming")
> 🎯 Quests: L18-1 💀 · L18-2 🧠
> ▶️ Work from `quest show`: it has everything a quest needs, and links back to the sections to read here. New to SLOs? [How grading works](../slo.md)

## The story

Finance wants paid purchases as they land. A streaming query reads `bronze.events` commit by commit and copies the paid purchases into `finance.paid_events`. It restarts itself when the shared server comes back, and the first restart doubles part of the table.

## Core ideas

### 1. A stream is a table that keeps growing

Structured Streaming runs your query on each new piece of input (a micro-batch). An Iceberg table is a streaming source: every commit is a snapshot, and the query reads the snapshots it has not seen (`streaming-max-files-per-micro-batch` caps a batch). Kafka works the same way with offsets (Kafka Quest's topics would be the natural source in production).

### 2. Exactly once = three parts

```
replayable source      the same batch can be read again (Iceberg snapshots, Kafka offsets)
durable checkpoint     offsets written before a batch, a commit written after it
idempotent sink        writing the same batch twice changes nothing
```

On restart, Spark reads the checkpoint: batches with a commit are done; a batch with offsets but no commit is **replayed**. So the checkpoint must outlive whatever runs the query: a pod's own file system goes with the pod. The lab has a location on the node, `studio.checkpoint(name)`; production uses object storage.

A replayed batch was possibly already written. Ask of any sink: what happens when the same batch arrives twice? Two designs make the second write a no-op: a write keyed on the event (`MERGE INTO ... WHEN NOT MATCHED THEN INSERT`), or a sink that remembers which batches it committed, as Iceberg's own streaming sink does (`writeStream.format("iceberg")`).

A `MERGE` looks for matches in the target. Without a condition on the target's partitions it reads the whole table for every micro-batch, a little slower each day. Match on the partition column too when the source has it.

### 3. State, watermarks, and late data

Stateful operators (aggregations, `dropDuplicates`, stream-stream joins, `transformWithState`) keep state in a state store (RocksDB in production) that is checkpointed with the offsets. A **watermark** (`withWatermark("event_time", "1 hour")`) tells Spark how late data may arrive; state older than the watermark is dropped, and events behind it are ignored.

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
