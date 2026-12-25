# L16 · One Server, Many Teams

> 📖 Read first: (after the book) the [Spark Connect overview](https://spark.apache.org/docs/latest/spark-connect-overview.html)
>
> 🎯 Quests: [L16-1](../quests/L16-1.md) 🔵 · [L16-2](../quests/L16-2.md) 🔵 · [L16-3](../quests/L16-3.md) 🧠
>
> ▶️ Every quest has a page (linked above) with its targets, steps, pictures, and commands; `quest show` prints the short version. New to SLOs? [How grading works](../slo.md)

## The story

The shared Connect server slows down every evening, and the Jobs tab shows why: queries nobody is waiting for, started by clients that exited long ago. Finance's report starts an exploration beside its real work and assumes it stops when the script ends.

## Core ideas

### 1. The server runs what clients started

A Connect client sends a plan; the server executes it. When the client process exits, its gRPC stream breaks, but the execution keeps running on the server until it is interrupted, or until the server notices the session is abandoned (minutes later, `spark.connect.execute.manager.detachedTimeout` and the session timeout). Everyone else's jobs share the executors with it meanwhile.

![Timeline: a program starts a query and ends. The Connect server goes on running the query while other teams' tasks wait, until a timeout minutes later.](../figures/l16-abandoned.svg)

1. The program sends a query and the server runs it.
2. The program ends. The query was never in the program.
3. Its tasks still take slots that other teams' jobs are waiting for.
4. Only when nobody has asked about it for minutes does the server give up on it.

### 2. Tags and interruption

```python
spark.addTag("exploration")          # tags operations started by THIS thread in this session
spark.interruptTag("exploration")    # stops the session's operations with that tag
spark.interruptAll()                 # stops all of this session's operations
spark.interruptOperation(op_id)      # stops one
spark.stop()                         # releases the session: its operations end with it
```

Tags are per thread, so a job can label exactly the work it may want to cancel, and leave the rest alone. quest's referee uses the same mechanism: it tags every run and finds its jobs by tag in the event log.

### 3. What a session isolates, and what it does not

| Isolated per session | Shared by every session |
|---|---|
| temp views, settings (`spark.conf`), registered UDFs, uploaded artifacts | executors, their cores and memory, the driver, global temp views |

No scheduling mode preempts a running task. While building this level, an exploration that ran as two endless tasks held both executor slots, and the report could not start at all, whatever the mode. Long work should come in many short tasks, so the scheduler gets to choose again often.

![Two endless tasks hold both executor slots, so the report waits in every scheduling mode. When the same work comes in short tasks, the report gets the next free slot.](../figures/l16-endless.svg)

1. The report is submitted while both slots are taken.
2. The scheduler only decides who gets a *free* slot. None becomes free, so it is never asked.
3. The same moment, with the work cut into short tasks.
4. A slot is free again soon, and the scheduler has a choice to make.

Resource isolation needs other levers: **fair scheduler pools** (weighted shares of the server's executors), **a server per team** (with its own quota), or **batch applications** (L15).

### 4. Inside one application: FIFO, FAIR, and pools (L16-2)

```
spark.scheduler.mode = FIFO (default)   jobs in submission order: the first job's pending tasks take every free slot
spark.scheduler.mode = FAIR             a newly submitted job gets the next free slot; jobs share the executors
spark.scheduler.pool (local property)   which pool a thread's jobs go to, for weights and minimum shares
```

![Under FIFO the report waits until every backfill task has started. Under FAIR it gets the next free slot.](../figures/l16-fifo.svg)

1. FIFO asks who came first. That is the backfill, for as long as it has a task that has not started.
2. FAIR asks who has the fewest tasks running.
3. That is the report, which has none, so its first task is next.

The mode belongs to the application (it is read once, when it starts); the pool belongs to the thread that submits a job. `report_waited_tasks` counts the backfill tasks that started while the report stood in line, so you can try the mode and the pools one at a time. Which of the two moves the number, and what does the other one need before it can?

### 5. The client is not the server

With Spark Connect, the DataFrame code runs in your process only as far as building plans. Anything Python the plan carries runs on the server side: a UDF is pickled on the client and unpickled in the executors' Python; a `foreachBatch` function runs in a Python worker next to the driver. So the server's Python must have the same minor version as yours (pickles are version-specific) and every library the function imports. `spark.addArtifacts(..., pyfile=True)` ships Python files to a session; platform images ship common libraries.

![Three places where Python runs: DataFrame code on your machine, a foreachBatch function next to the driver, and a UDF on the executors.](../figures/l16-where-python.svg)

1. Building a plan needs only what is installed on your machine.
2. A `foreachBatch` function runs on the server, with what is installed there.
3. A UDF runs in the executors' Python. A different minor version cannot unpickle it, and a library that is only on your machine is not there.

## Quests

Work from the quest's own page, linked at the top. It repeats what is below for that quest.

### 🔵 L16-1 Leave nothing running

The Jobs tab (<http://localhost:30140/jobs/>) shows what the server is running, and for how long. Look while `report.py` runs, and again after it has ended.

## Why this way? / Other options

> 🚧 **Read this after you pass the level.** It compares designs, and some of that gives a solution away.

- **Why not `interruptAll()`?** It would also stop anything else the session runs. Tags stop exactly what you started.
- **Why not let the server time out the session?** Minutes of everyone's executors, every time.

## What changed since the book

- **Spark Connect** (3.4+) made the driver a multi-client server: sessions, operation tags (3.5), reattachable executions, and in later releases a server-side REST API to list and manage sessions.

## Official docs

- [Spark Connect overview](https://spark.apache.org/docs/latest/spark-connect-overview.html)
- [SparkSession.interruptTag](https://spark.apache.org/docs/latest/api/python/reference/pyspark.sql/api/pyspark.sql.SparkSession.interruptTag.html)
- [Scheduling within an application (fair pools)](https://spark.apache.org/docs/latest/job-scheduling.html#scheduling-within-an-application)
