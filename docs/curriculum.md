# Level map

> How the game is built: [Design](design.md). How quests are graded: [SLA, SLO, SLI](slo.md).

Each level pairs a chapter of *Learning Spark* (2nd ed.) with what platform teams do today: Spark Connect, Spark 4.x, Spark on Kubernetes, Iceberg. Every Act ends with a 🧠 quiz and a 🎤 story quest, which together cover the interview practice.

Quest types: 🟢 tutorial · 🔵 mission · 💀 boss fight · 🧠 quiz · 🗺️ exploration · 🎤 story

## Act 1 · Analytics rookie: how Spark runs (planned)

You inherit a shared Spark Connect server and a folder of scripts. Finance's daily revenue report is wrong some days and never finishes on others.

| Level | Book | You learn | Boss fight |
|---|---|---|---|
| L1 First Query | Ch. 1-3 | Spark Connect (`sc://`, the thin client, sessions), DataFrames, reading Iceberg, driver pod and executor pods on Kubernetes | (none: exact daily revenue with dirty rows; `kubectl` tour of the pods your query created) |
| L2 The Lazy Report | Ch. 2-3 | Transformations vs actions, jobs, stages, tasks; analysis on the server, so errors surface at the action; round trips for `df.schema` | (none: SLO on the number of jobs; the old script recomputes the same input five times) |
| L3 The Driver Is Not a Database | Ch. 1, 3 | The driver's role; `collect()` and `toPandas()` over gRPC and Arrow; reattachable execution; idempotent Iceberg writes | The client's connection is cut mid-query, then the Connect server pod is killed: the report must still land exactly once |
| L4 Lost Executors | Ch. 1, 7 | Executors, tasks, lineage and recomputation, shuffle files, executor decommissioning and shuffle migration on Kubernetes, checkpoints | Executor pods are SIGKILLed mid-shuffle: exact output, bounded stage retries |

## Act 2 · Reading the engine: Catalyst, Tungsten, shuffle (planned)

Live ops wants season rankings over months of data, and the old script runs all night.

| Level | Book | You learn | Boss fight |
|---|---|---|---|
| L5 Read the Plan | Ch. 3 | Parsed, analyzed, optimized, and physical plans; `explain("formatted")`; whole-stage codegen; exchanges | (none: predict exchanges and join types for ten queries, then check) |
| L6 Help the Optimizer | Ch. 4-5 | Predicate pushdown and column pruning on Iceberg; Python UDFs vs built-ins vs Arrow-optimized and pandas UDFs under Connect; `VARIANT` for semi-structured payloads | (none: SLOs on bytes scanned and no `BatchEvalPython` in the plan) |
| L7 Shuffle Diet | Ch. 7 | Shuffle internals (map side, sort, fetch), partial aggregation, `spark.sql.shuffle.partitions`, needless `repartition` | Schema version changes halfway through the data |

## Act 3 · Adaptive execution (planned)

The rankings are correct now, but small days and big days need different settings, and nobody wants to tune per day.

| Level | Book | You learn | Boss fight |
|---|---|---|---|
| L8 Two Hundred Empty Partitions | Ch. 12 | AQE basics, runtime statistics, partition coalescing, output file sizes | The generator alternates tiny and huge days |
| L9 The Join Changed Its Mind | Ch. 12 | Join switching at runtime (sort-merge to broadcast), local shuffle readers, dynamic partition pruning | A dimension table that is small on most days and large on one |
| L10 The Whale | Ch. 7, 12 | Data skew: AQE skew join, why AQE cannot fix skewed aggregations, salting, two-phase aggregation | `hot_key_ratio` puts 40% of the rows on one player: SLO on the slowest task vs the median |

## Act 4 · Performance tuning (planned)

Trust and safety needs a fraud backfill over a year of data, inside a cost budget.

| Level | Book | You learn | Boss fight |
|---|---|---|---|
| L11 Partition by Design | Ch. 7, 9 | Iceberg hidden partitioning and sort orders, file pruning, write distribution modes, bucketing and storage-partitioned joins | (none: SLO on files scanned per query) |
| L12 Spill Hell | Ch. 7 | Unified memory model, execution vs storage memory, spill, `memoryOverhead` on Kubernetes: the JVM's OutOfMemoryError vs the kubelet's OOMKilled | quest lowers executor memory limits mid-level: zero OOMKilled pods, bounded spill |
| L13 Join Strategies | Ch. 7 | Broadcast, shuffle hash, sort-merge, and storage-partitioned joins; hints; joining a skewed fact table with a slowly changing price table | The whale returns, on the join side |
| L14 The Cache Trap | Ch. 7 | `cache`, `persist`, storage levels, `checkpoint` vs `localCheckpoint`; caching under Connect (server-owned, outlives sessions) | The Connect server restarts between two reports: code that depended on a cache must still be correct |

## Act 5 · Platform owner: Spark on Kubernetes (planned)

Every team now uses your Spark platform. You own the Kubernetes resources, the shared Connect servers, and the bill.

| Level | Book | You learn | Boss fight |
|---|---|---|---|
| L15 Your Own Cluster | Ch. 1, 12 | `spark-submit --master k8s://` by hand, then the operator: `SparkApp` and `SparkCluster`, pod templates, requests and limits, service accounts and RBAC; cluster managers compared (🧠) | A node is drained while your job runs |
| L16 One Server, Many Teams | (after the book) | Multi-tenant Spark Connect: session isolation, per-session config and artifacts, operation tags and `interruptTag`, fair scheduler pools, the Connect REST API (after the Spark 4.3 upgrade); one server per tenant vs shared, with ResourceQuotas | A noisy neighbor session launches a runaway query while finance's report must meet its SLA |
| L17 Elastic Executors | Ch. 7 | Dynamic allocation on Kubernetes, shuffle tracking, decommissioning, executor-minutes as cost | Traffic waves: SLOs on both finish time budget and executor-minutes |
| L18 Streaming the Topics | Ch. 8 | Structured Streaming from Kafka Quest's topics into Iceberg, watermarks, state stores (RocksDB), `transformWithState`, checkpoints on RustFS, exactly-once sinks, real-time mode | The driver pod is killed and late events arrive: no lost or duplicated rows |
| L19 Keep the Lake Healthy | Ch. 9 | Iceberg maintenance with Spark procedures (`rewrite_data_files`, `expire_snapshots`, `rewrite_manifests`), scheduled jobs; 🗺️ platform design: Apache vs Kubeflow operator, Connect JDBC and Scala clients, managed serverless Spark | Streaming writes keep committing small files while compaction runs (commit conflicts) |

## Final raid

| Level | You face |
|---|---|
| L20 The Raid | Your own code from L3, L10, L12, L16, and L18 at once: a whale, executor kills, lowered memory, a noisy neighbor, and the Connect server restarting. Every team's SLA at the same time |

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
