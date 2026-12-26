# L14 · The Cache Trap

> 📖 Read first: *Learning Spark* (2nd ed.), chapter 7 ("Caching and Persistence of Data")
>
> 🎯 Quests: [L14-1](../quests/L14-1.md) 💀 · [L14-2](../quests/L14-2.md) 🧠 · [L14-3](../quests/L14-3.md) 🎤
>
> ▶️ Every quest has a page (linked above) with its targets, steps, pictures, and commands; `quest show` prints the short version. New to SLOs? [How grading works](../slo.md)

## The story

Finance's nightly job caches the paid purchases in a temp view and writes two reports from it. It learned in L3 to retry when the server goes away. Tonight the server restarts between the two reports, the retry gets a fresh session, and the second report fails eight times in a row.

## Core ideas

### 1. What a Spark Connect session owns

```
your Python process (client)          Spark Connect server (driver)
  DataFrame = an unresolved plan  ──▶  session: temp views, settings (spark.conf),
  (no data, no state)                           UDFs, artifacts
                                       application: cached relations, global temp views,
                                                    the block manager
```

The client holds plans. Everything named or remembered lives **on the server**. Temp views, `spark.conf.set` values, and registered UDFs belong to your session. A restarted server has no sessions; an idle session also expires on its own (`spark.connect.session.manager.defaultSessionTimeout`, an hour).

Global temp views and `cache()`d relations belong to the server application. They die with it, but not with your session: a cache stays after `spark.stop()`, until someone calls `unpersist()` (L2). So give the cache back first, and close the session after that.

![Timeline: a program creates a view and a cache in its session and writes report 1. The server restarts. The new session is empty, so report 2, which reads the view, fails.](../figures/l14-session.svg)

1. The program creates the temp view `paid`. It lives in the session, on the server.
2. The first report is written. A table in the lake belongs to nobody's session.
3. After the restart, the program opens a new session.
4. It tries the second report. The plan on the client still says "read `paid`".
5. The name means nothing to the new session.

### 2. Caching, precisely

- `cache()` = `persist(MEMORY_AND_DISK)`: lazy, filled by the first action, blocks kept on executors.
- Partitions are fixed when it is filled: Spark 4.1 does not apply adaptive execution to a cached plan (`spark.sql.optimizer.canChangeCachedPlanOutputPartitioning` is off), so what comes out of a shuffle is cached in 200 partitions, and every read of the cache runs 200 tasks. Fine for two reports; a loop over a small cached table pays it every time.
- Executor lost: its blocks are recomputed from lineage, transparently.
- Session closed: the blocks stay. The next query with the same plan, from any session, reads them.
- Server lost: the session and the cache are gone; the plans your client holds name views that no longer exist.
- `checkpoint()` / writing a table: survives both (L4).

A cache is an optimization. Correctness must never depend on it.

### 3. Make setup repeatable

A session you open after a restart is empty. So whatever fills a session has to run again, as often as sessions are lost. Walk through `reports.py` with that in mind:

1. What does each query take from the session: which views, which settings, which cached data?
2. Which of the lines that put it there run again when the retry opens a new session, and which run only once, at the top of the file?
3. Where would those lines have to live so that no new session can miss them?

And look at what the retry catches. A lost server is worth another attempt. An `AnalysisException`, like a view that is not there, fails the same way every time: retrying it only hides the reason for longer.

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
