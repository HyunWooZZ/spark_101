# Level map

> How the game is built: [Design](design.md). How quests are graded: [SLA, SLO, SLI](slo.md).

Each level pairs a chapter of *Learning Spark* (2nd ed.) with what platform teams do today: Spark Connect, Spark 4.x, Spark on Kubernetes, Iceberg. Levels are built and verified in groups, one per Act (G1-G6), each as one pull request played on one CI cluster. Every Act ends with a 🧠 quiz and a 🎤 story quest, which together cover the interview practice.

Quest types: 🟢 tutorial · 🔵 mission · 💀 boss fight · 🧠 quiz · 🗺️ exploration · 🎤 story

## Act 1 · Analytics rookie: how Spark runs (group G1)

You inherit a shared Spark Connect server and a folder of scripts. Finance's daily revenue report is wrong some days and never finishes on others.

| Level | Book | You learn | Boss fight |
|---|---|---|---|
| [L1 First Query](levels/L1-first-query.md) | Ch. 1-3 | Spark Connect (`sc://`, the thin client, sessions), DataFrames, reading and writing Iceberg, driver pod and executor pods on Kubernetes | (none: exact daily revenue from raw, duplicated events) |
| [L2 The Lazy Report](levels/L2-the-lazy-report.md) | Ch. 2-3, 7 | Transformations vs actions, every action re-runs its plan, caching on a shared server, plans checked late with Connect | (none: two tables from one read, SLO on `input_records`) |
| [L3 The Driver Is Not a Database](levels/L3-the-driver-is-not-a-database.md) | Ch. 1, 3 | Results flow through the driver (`result_bytes`), aggregating in the cluster, what a server restart loses, retries and idempotent writes | The Connect server is killed right after the write: the job must recover and leave the table exact |
| [L4 Lost Executors](levels/L4-lost-executors.md) | Ch. 1, 7 | Lineage as safety net and as cost (`max_plan_operators`), local vs reliable checkpoints, what an executor takes with it | Every executor is SIGKILLed right after the loop: a local checkpoint dies with them |

## Act 2 · Reading the engine: Catalyst, Tungsten, shuffle (group G2)

Live ops and finance want more reports from the same lake, and the shared server's executors spend their time shuffling.

| Level | Book | You learn | Boss fight |
|---|---|---|---|
| [L5 Read the Plan](levels/L5-read-the-plan.md) | Ch. 3, 7 | Logical and physical plans, `explain("formatted")`, why Exchanges appear (required distributions), reusing a partitioning | (none: predict three plans; then shuffle at most twice, SLO on `exchanges`) |
| [L6 Help the Optimizer](levels/L6-help-the-optimizer.md) | Ch. 4-5 | Python UDFs vs built-ins vs pandas/Arrow UDFs under Connect (`python_udfs`), predicate pushdown and Iceberg file pruning (`input_records`), Spark 4's ANSI mode in a Spark 3 job (try_cast, wider types) | (none: two missions and a quiz) |
| [L7 Shuffle Diet](levels/L7-shuffle-diet.md) | Ch. 7 | The map and reduce sides of a shuffle, needless repartitions, filtering before deduplication, broadcast joins with a dimension table (`shuffle_write_bytes`) | (none: revenue by tier on a diet; Act 2 quiz and story) |

## Act 3 · Adaptive execution (group G3)

The reports are correct now, but settings tuned for one data size are wrong for the next, and a streamer just joined the studio.

| Level | Book | You learn | Boss fight |
|---|---|---|---|
| [L8 Two Hundred Empty Partitions](levels/L8-two-hundred-empty-partitions.md) | Ch. 12 | AQE basics, query stages and runtime statistics, partition coalescing, output files vs tasks (`output_files`, `tasks`, `partition_cap`) | (none: a hand-tuned job, then a quiz) |
| [L9 The Join Changed Its Mind](levels/L9-the-join-changed-its-mind.md) | Ch. 7, 12 | Static size estimates vs runtime sizes, sort-merge to broadcast at runtime, local shuffle reads, dynamic partition pruning (`sort_merge_joins`) | (none: big spenders joined back to every event) |
| [L10 The Whale](levels/L10-the-whale.md) | Ch. 7, 12 | Data skew: what AQE's skew join splits and what it cannot (windows, non-combinable aggregations), finer keys, salting (`skew_ratio` in shuffle records) | One player makes 30% of the events (`hot_key_ratio: 0.3`); Act 3 quiz and story |

## Act 4 · Performance tuning: the lake's layout and the server's state (group G4)

Every team reads the lake now. Its layout decides what each query reads, and the shared server decides what survives.

| Level | Book | You learn | Boss fight |
|---|---|---|---|
| [L11 Partition by Design](levels/L11-partition-by-design.md) | Ch. 7, 9 | How Iceberg plans scans (partition values, column statistics), partition transforms, `bucket(N, col)` for lookups, files as the cost (`input_records`, `output_files`) | (none: a copy laid out for lookups by player) |
| [L12 Small Files at the Source](levels/L12-small-files-at-the-source.md) | Ch. 7, 9 | Files = tasks × partitions, Iceberg write distribution modes (none, hash, range) | (none: one writer per day) |
| [L13 The Whale Returns](levels/L13-the-whale-returns.md) | Ch. 7, 12 | Join strategies, AQE skew join (factor and threshold), salting a join (`skew_ratio`, `broadcast_joins`) | The whale on the join side, with broadcasts forbidden |
| [L14 The Cache Trap](levels/L14-the-cache-trap.md) | Ch. 7 | Caching and storage levels; Connect session state (temp views, cache, settings) lives on the server | The Connect server restarts between two reports; Act 4 quiz and story |

The memory model (execution vs storage memory, spill, `memoryOverhead`, OutOfMemoryError vs OOMKilled) moved to L15, where the platform owner sizes executor pods: at the lab's data size it only shows when quest shrinks the pods.

## Act 5 · Platform owner: Spark on Kubernetes (group G5)

Every team now uses your Spark platform. You own the Kubernetes resources, the shared Connect server, the quotas, and the bill.

| Level | Book | You learn | Boss fight |
|---|---|---|---|
| [L15 Your Own Cluster](levels/L15-your-own-cluster.md) | Ch. 1, 7 | `SparkApplication` and the operator, driver and executor pods, the memory model and `memoryOverhead` (OutOfMemoryError vs OOMKilled), ResourceQuotas; cluster managers compared (🧠) | (none: fit finance's application into its namespace's quota) |
| [L16 One Server, Many Teams](levels/L16-one-server-many-teams.md) | (after the book) | What a Connect session isolates and what it does not, operation tags, `interruptTag` (`jobs_unfinished`); FIFO vs FAIR inside one application, pools, no preemption (`report_waited_tasks`); where a Connect client's Python runs | (none: an exploration that must not outlive its report; a report stuck behind a backfill) |
| [L17 Elastic Executors](levels/L17-elastic-executors.md) | Ch. 7 | Dynamic allocation on Kubernetes, why it often does not shrink: shuffle tracking and cached blocks without timeouts; decommissioning, executor time as cost (`executors_released`) | A cached DataFrame pins the executors |
| [L18 Streaming the Season](levels/L18-streaming-the-season.md) | Ch. 8 | Structured Streaming over Iceberg snapshots via Connect, checkpoints, replayed batches, idempotent sinks (`MERGE` in `foreachBatch`), state and watermarks (🧠) | The Connect server restarts mid-stream: every purchase exactly once |
| [L19 Keep the Lake Healthy](levels/L19-keep-the-lake-healthy.md) | Ch. 9 | Iceberg maintenance procedures: `rewrite_data_files`, `expire_snapshots`, `rewrite_manifests` (`output_files`, `output_snapshots`); Act 5 story | (none: a maintenance window for another team's table) |

Act 5's batch levels (L15, L17) use quest's `sparkapp` run kind: quest submits your `SparkApplication` to the `team-finance` namespace (a 3 GiB, 4-pod ResourceQuota), adding the image, the catalog, the event log, and your code, as a platform's admission policy would.

## Final raid (group G6)

| Level | You face |
|---|---|
| [L20 The Raid](levels/L20-the-raid.md) | One nightly job for three teams on the shared server, carrying mistakes from L3, L4, L10, L13, L14, and L16: the whale in a window and in a join, executors killed after one report, the Connect server restarted after another, and an exploration left running. Five SLOs at once |

## How the wondering.app course maps here

This course was planned from the "Spark Interview Prep for Platform Engineers" outline. Every lesson there has a level here:

| Interview prep section | Levels |
|---|---|
| Spark Architecture (driver, executors, execution model, DAG scheduler, lazy evaluation) | L1-L4 |
| Query Engine (Catalyst, Tungsten, reading plans, shuffle internals) | L5-L7 |
| Adaptive Execution (AQE basics, coalescing, join switching, skew) | L8-L10 |
| Performance Tuning (partitioning, skew, memory, joins, caching) | L11-L14 |
| Platform Design (cluster managers, dynamic allocation, streaming, lakehouse, system design) | L15-L19 |
| Interview Practice (project stories, mock questions) | 🧠 and 🎤 quests at the end of every Act |
