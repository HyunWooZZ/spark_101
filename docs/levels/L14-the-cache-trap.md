# L14 · The Cache Trap

> 📖 Read first: *Learning Spark* (2nd ed.), chapter 7 ("Caching and Persistence of Data")
> 🎯 Quests: L14-1 💀 · L14-2 🧠 · L14-3 🎤
> ▶️ Work from `quest show`: it has everything a quest needs, and links back to the sections to read here. New to SLOs? [How grading works](../slo.md)

## The story

Finance's nightly job caches the paid purchases in a temp view and writes two reports from it. It learned in L3 to retry when the server goes away. Tonight the server restarts between the two reports, the retry gets a fresh session, and the second report fails eight times in a row.

## Core ideas

### 1. What a Spark Connect session owns

```
your Python process (client)          Spark Connect server (driver)
  DataFrame = an unresolved plan  ──▶  session: temp views, cached relations,
  (no data, no state)                           settings (spark.conf), UDFs, artifacts
                                       application: global temp views, the block manager
```

The client holds plans. Everything named or remembered lives in the **session on the server**: temp views, `cache()`d relations, `spark.conf.set` values, registered UDFs. A restarted server has no sessions; an idle session also expires on its own (`spark.connect.session.manager.defaultSessionTimeout`). Even global temp views belong to the server application and die with it.

### 2. Caching, precisely

- `cache()` = `persist(MEMORY_AND_DISK)`: lazy, filled by the first action, blocks kept on executors.
- Executor lost: its blocks are recomputed from lineage, transparently.
- Server lost: the session and its cache are gone; the plans your client holds name views that no longer exist.
- `checkpoint()` / writing a table: survives both (L4).

A cache is an optimization. Correctness must never depend on it.

### 3. Make setup repeatable

Put everything a session needs in one function and call it on every new session:

```python
def prepare(spark):
    ...define views, cache, settings...
    return spark

spark = prepare(studio.session())
# and in the retry: spark = prepare(studio.session())
```

## Why this way? / Other options

> 🚧 **Read this after you pass the level.** It compares designs, and some of that gives a solution away.

- **Why not a global temp view?** It lives in the server application, so it dies with the server too.
- **Why not write an intermediate table?** That works, and survives anything; it costs a write and a cleanup. For state that is cheap to rebuild, rebuild it.

## What changed since the book

- **Spark Connect** (3.4+) moves session state to the server and gives clients reattachable executions (`spark.connect.execute.reattachable`), which survive a dropped connection, but not a server restart.

## Official docs

- [Spark Connect overview](https://spark.apache.org/docs/latest/spark-connect-overview.html)
- [DataFrame.persist and storage levels](https://spark.apache.org/docs/latest/api/python/reference/pyspark.sql/api/pyspark.sql.DataFrame.persist.html)
- [RDD persistence](https://spark.apache.org/docs/latest/rdd-programming-guide.html#rdd-persistence)
