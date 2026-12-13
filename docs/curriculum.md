# Level map

> How the game is built: [Design](design.md). How quests are graded: [SLA, SLO, SLI](slo.md).

Each level pairs a chapter of *Learning Spark* (2nd ed.) with what platform teams do today: Spark Connect, Spark 4.x, Spark on Kubernetes, Iceberg. Levels are built and verified in groups, one per Act (G1-G6), each as one pull request played on one CI cluster. Every Act ends with a 🧠 quiz and a 🎤 story quest, which together cover the interview practice.

Quest types: 🟢 tutorial · 🔵 mission · 💀 boss fight · 🧠 quiz · 🗺️ exploration · 🎤 story

## Act 1 · Analytics rookie: how Spark runs (group G1, in progress)

You inherit a shared Spark Connect server and a folder of scripts. Finance's daily revenue report is wrong some days and never finishes on others.

| Level | Book | You learn | Boss fight |
|---|---|---|---|
| [L1 First Query](levels/L1-first-query.md) | Ch. 1-3 | Spark Connect (`sc://`, the thin client, sessions), DataFrames, reading and writing Iceberg, driver pod and executor pods on Kubernetes | (none: exact daily revenue from raw, duplicated events) |
| [L2 The Lazy Report](levels/L2-the-lazy-report.md) | Ch. 2-3, 7 | Transformations vs actions, every action re-runs its plan, caching on a shared server, plans checked late with Connect | (none: two tables from one read, SLO on `input_records`) |
| [L3 The Driver Is Not a Database](levels/L3-the-driver-is-not-a-database.md) | Ch. 1, 3 | Results flow through the driver (`result_bytes`), aggregating in the cluster, what a server restart loses, retries and idempotent writes | The Connect server is killed right after the write: the job must recover and leave the table exact |
| [L4 Lost Executors](levels/L4-lost-executors.md) | Ch. 1, 7 | Lineage as safety net and as cost (`max_plan_operators`), local vs reliable checkpoints, what an executor takes with it | Every executor is SIGKILLed right after the loop: a local checkpoint dies with them |

## Act 2 · Reading the engine: Catalyst, Tungsten, shuffle (group G2, in progress)

Live ops and finance want more reports from the same lake, and the shared server's executors spend their time shuffling.

| Level | Book | You learn | Boss fight |
|---|---|---|---|
| [L5 Read the Plan](levels/L5-read-the-plan.md) | Ch. 3, 7 | Logical and physical plans, `explain("formatted")`, why Exchanges appear (required distributions), reusing a partitioning | (none: predict three plans; then shuffle at most twice, SLO on `exchanges`) |
| [L6 Help the Optimizer](levels/L6-help-the-optimizer.md) | Ch. 4-5 | Python UDFs vs built-ins vs pandas/Arrow UDFs under Connect (`python_udfs`), predicate pushdown and Iceberg file pruning (`input_records`) | (none: two missions and a quiz) |
| [L7 Shuffle Diet](levels/L7-shuffle-diet.md) | Ch. 7 | The map and reduce sides of a shuffle, needless repartitions, filtering before deduplication, broadcast joins with a dimension table (`shuffle_write_bytes`) | (none: revenue by tier on a diet; Act 2 quiz and story) |

## Act 3 · Adaptive execution (group G3, in progress)

The reports are correct now, but settings tuned for one data size are wrong for the next, and a streamer just joined the studio.

| Level | Book | You learn | Boss fight |
|---|---|---|---|
| [L8 Two Hundred Empty Partitions](levels/L8-two-hundred-empty-partitions.md) | Ch. 12 | AQE basics, query stages and runtime statistics, partition coalescing, output files vs tasks (`output_files`, `tasks`) | (none: a hand-tuned job, then a quiz) |
| [L9 The Join Changed Its Mind](levels/L9-the-join-changed-its-mind.md) | Ch. 7, 12 | Static size estimates vs runtime sizes, sort-merge to broadcast at runtime, local shuffle reads, dynamic partition pruning (`sort_merge_joins`) | (none: big spenders joined back to every event) |
| [L10 The Whale](levels/L10-the-whale.md) | Ch. 7, 12 | Data skew: what AQE's skew join splits and what it cannot (windows, non-combinable aggregations), finer keys, salting (`skew_ratio` in shuffle records) | One player makes 30% of the events (`hot_key_ratio: 0.3`); Act 3 quiz and story |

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
