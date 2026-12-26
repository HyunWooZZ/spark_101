# Design

> A learning game: you move from Partition Studio's streaming on-call to its analytics platform team, and you learn Apache Spark, Spark Connect, and Spark on Kubernetes by keeping the studio's reports correct, fast, and cheap while failures are injected.
> As of 2026-12. Versions are listed with sources under [Technology baseline](#technology-baseline-2026-12).
> Sequel to [Kafka Quest](https://hyunwoozz.github.io/kafka_101/). You do not need to finish it first.

## 1. Principles

Same five as Kafka Quest, adapted to batch and interactive compute:

1. **The book plus today's practice.** Levels follow *Learning Spark* (2nd ed., 2020, Spark 3.0) chapter by chapter. Each level adds a **"What changed since the book"** section: Spark Connect, Spark 4.x (ANSI by default, `VARIANT`, Python data sources, `transformWithState`, real-time mode), Spark on Kubernetes with an operator, Iceberg.
2. **Graded by a ledger.** The generator that writes the studio's raw data also records the exact answers (revenue per day, ranking per season, sessions per player). The referee compares the learner's output tables with that ledger. Nobody grades by eye.
3. **Performance is graded by counts, not by the clock.** Wall-clock time in a Codespace or a CI runner varies by tens of percent, so a time SLO would let wrong code pass and right code fail. Performance SLOs use numbers Spark reports deterministically: bytes shuffled and scanned, spill, files written, stages retried, the ratio of the slowest task to the median, operators in the physical plan, executor-minutes. Time budgets exist only as loose upper bounds.
4. **Failures are injected, not described.** Data failures (a whale player with 40% of the rows, small files, late events, a schema change) come from the generator's dials. Infrastructure failures (executor pods killed, the Spark Connect server killed, the client's connection cut, memory limits lowered, a noisy neighbor session) come from `quest`.
5. **Learners write the code, without AI.** Starter code with `TODO`s that ask questions, a hint ladder, reference solutions on a separate branch. Hints and reviews live in `spoilers/`, never in the level's own folder (below, "One brief per quest").
6. **One runtime: Kubernetes.** Spark runs on k3s exactly as it runs in production: a driver pod, executor pods, an operator, resource limits that the kubelet enforces. Learners meet Kubernetes from L1, and own the Kubernetes resources from Act 5.

## 2. Architecture

```
 ① Sources
    loggen (from Kafka Quest) ── writes raw game events ─────────▶ bronze Iceberg tables
    operational DB (PostgreSQL) ── players, items, prices ─────────▶ (read over JDBC)
    Kafka (Act 5 only) ── live events ─────────────────────────────▶ Structured Streaming
                                                                    │
 ② Compute     Spark 4.1 on k3s, through the Apache Spark Kubernetes Operator
               ┌───────────────────────────────────────────────┐
               │ Spark Connect server = driver pod  (gRPC 15002)│
               │   └── executor pods (2-4, dynamic in Act 5)    │
               └───────────────────────────────────────────────┘
                     ▲ sc://  (through quest's fault proxy)
 ③ Learner     a PySpark program in the Codespace, using the thin
               Spark Connect client (pyspark-client); Kubernetes
               resources in Act 5
                                                                    │
 ④ Results     silver/gold Iceberg tables in RustFS (Lakekeeper catalog)
                                                                    │
 ⑤ Grading     ledger (exact answers) ──▶ referee ◀── output tables
                                            ◀── Spark event logs (s3a://spark-events)
                                            ◀── Kubernetes (pod events, OOMKilled, executor-minutes)
                                            ◀── Spark Connect REST API (after the 4.3 upgrade)
                                            │
                                  SLIs vs SLOs → score (record/)

 quest: generates data, starts the Connect server or the learner's SparkApplication,
        runs the learner's program through a TCP proxy it controls, injects failures,
        calls the referee, keeps progress.
```

### Why Spark Connect is the default way in

From L1 the learner's program is a **Spark Connect client**, not a driver. It runs in the Codespace with the thin `pyspark-client` package (no JVM), builds unresolved plans, and sends them over gRPC to a Spark Connect server running as the driver pod in k3s. This is how teams increasingly run Spark (notebooks, IDEs, services, multi-tenant platforms), and it gives the course three things:

- **A clean line between "my code" and "the cluster".** The client never holds data unless it asks for it, so `collect()` and `toPandas()` become visible, measurable costs (bytes returned over gRPC).
- **Real failure modes to inject.** The connection between client and server can drop (reattachable execution), the server can die (sessions are lost, the work must be idempotent), and many sessions share one server (isolation, interrupts, fair scheduling).
- **One API surface.** The thin client has no `SparkContext` and no RDD API, which matches where Spark is going and keeps learners on DataFrames and SQL. Levels that need the classic API (L4's lineage tutorial, L15's `spark-submit`) run a classic application on purpose and say why.

Spark Connect is a thread through the whole course, not one level:

| Level | Spark Connect topic |
|---|---|
| L1 | `sc://` URLs, the thin client, sessions, the server as the driver |
| L2 | Client-side plans: analysis happens on the server, so errors surface at the action; `df.columns` and `df.schema` are round trips |
| L3 | Results over gRPC and Arrow; the server's driver memory; reattachable execution when the connection drops; an idempotent write when the server dies |
| L6 | Python UDFs under Connect: where they run, Arrow-optimized UDFs, why built-ins win |
| L14 | Caching under Connect: cached data belongs to the server and outlives a session |
| L16 | Multi-tenant Connect: session isolation, per-session config and artifacts, operation tags and interrupts, fair scheduler pools; the REST API once the lab runs Spark 4.3 |
| L19 | Exploration: Spark Connect JDBC driver, Scala client, `spark.api.mode=connect` for existing jobs, Kubeflow's `SparkConnect` resource |

## 3. Game design

### World

The learner is the same engineer who kept Partition Studio's Kafka pipeline alive. Events now land in Iceberg tables (Kafka Quest's Act 3), and the studio wants answers from them: daily revenue for finance, season rankings for the game, fraud backfills for trust and safety, features for the matchmaking model. The previous owner left a shared Spark Connect server and a folder of scripts. Each Act brings bigger data, harsher failures, and more teams depending on the platform: analytics rookie → engine reader → tuner → platform owner.

Teams in the story, each with an SLA:

| Team | Wants | Typical SLA |
|---|---|---|
| Finance | Daily revenue, refunds | Exact to the cent, by 06:00 |
| Live ops | Season rankings, event reports | Exact, within the batch window, without starving other teams |
| Trust and safety | Fraud backfills over months of data | Finishes within the cost budget |
| Data science | Feature tables for matchmaking | Fresh within minutes (Act 5 streaming) |

### Quest types

| Type | What it is | Example |
|---|---|---|
| 🟢 tutorial | Guided exploration with Spark UI, `explain`, `kubectl`; graded on notes | Watch executor pods appear when the first job runs |
| 🔵 mission | A goal and SLOs; the learner chooses how | Compute season rankings with at most one shuffle |
| 💀 boss fight | A mission while failures are injected | Keep finance's report exact while executor pods are killed mid-shuffle |
| 🧠 quiz | Interview-style questions answered in your own words | Why does `coalesce(1)` before a write make the whole stage slow? |
| 🗺️ exploration | Compare and research instead of building | Apache operator vs Kubeflow operator vs `spark-submit` |
| 🎤 story | Turn your own record into an interview story (Act ends) | A STAR story from the skew you fixed in L10, with the numbers from `record/` |

The 🎤 story quest is new in this course. `record/history.jsonl` already holds the before and after numbers of every check, so learners practice the most common platform interview question ("tell me about a performance problem you fixed") with real data.

### One page per quest

Learner feedback on Kafka Quest (2026-12): a quest's facts were spread over the guide, `quest show`, `level.yaml`, and the `TODO`s, and `level.yaml` showed the hints and the answers to anyone who opened it. So each place has one job:

| Place | Its one job |
|---|---|
| Quest page ([example](quests/L8-1.md)) | One quest, in working order: when you pass, what to do in numbered steps, then the commands, pictures, data, and reasons |
| `quest show` | The page's short version, on one screen. Without an ID it shows the quest the learner is on |
| Guide | Ideas, with their pictures; commands to explore with, under the quest they help with |
| `TODO(L7-1)` | A place in the code and one question. `TODO(L19-1b)` belongs to step b |
| `NOTES.md` | Predictions, observations, quiz answers |
| `level.yaml` | What quest plays and grades. Nothing in it is a spoiler |
| `spoilers/<level>.yaml` | Hints and reviews, keyed by quest. Plain text, so they can be reviewed; hidden from the Codespace's explorer and search, so nobody meets them by accident |

Every page has the same four parts: *You pass when* (plain words first, then the SLI), *Do this*, *Details*, *Stuck?*. The layout and the pictures are Kafka Quest's, so that learners who come from there find their way. Quizzes show no pictures: they are answered from memory, and the page then says what to read up on.

The pages and the brief are generated: the data, the failures, and the time limit from `run:`, each table's columns and rule from the referee's own answer (`internal/quest/answers.go`), the `TODO` lines from the files, and the pictures and commands from the guide. So they cannot drift from what `quest check` plays. `level.yaml` adds `read:` (guide headings) and, on missions whose parts have SLOs of their own, `steps:`. A failed check names the missed SLOs, or the step to do next; boss fights have no steps, since finding the cause is the exercise. `go test` keeps steps, `TODO`s, headings, and spoilers in agreement (`internal/quest/brief_test.go`, `pages_test.go`).

Never edit a page. Change its source, then run:

```bash
go test ./internal/quest -run TestQuestPages -update   # docs/quests/*.md; a new page also needs a line in mkdocs.yml
go test ./docs/figures -update                         # docs/figures/*.svg
```

What an SLI means in plain words is in `plainSLOs` (`internal/quest/brief.go`), and a new SLI needs an entry. A quest's commands go into its guide's *Quests* section, under a heading like the page's title (`### 🔵 L8-1 Let the engine size it`).

### Pictures

On the site, `docs/assets/pictures.js` enlarges a picture on a click and gives it the colors of the light/dark button.

`docs/figures/*.go` draws two kinds of pictures, with the same colors (blue and orange: the first and the second actor; green: safe; red: where it goes wrong; gray: waits or gone) and numbered steps that a list right below explains:

- **Order** (`New`): the result depends on who is first or on what runs when (a restart between two steps, lazy evaluation, a stage that waits for its slowest task). One row per actor, time from left to right.
- **Structure** (`NewMap`): the point is what is where, or which way something goes (partitions, files, join sides, memory). One row per place or case.

Settings, names, and lists stay text or tables. A picture shows the problem and the mechanism its section explains, never a quest's solution: where the next step is the exercise, it asks ("what now?"). Tests check that nothing overlaps or is cut off, that the files are current, that the list has an item for each number, and that some quest sends its reader there. Look at a new picture in light and dark mode, too.

### Good practice in every example

Learners copy what they read, so code may be wrong only on purpose:

- **A starter has the mistakes its level is about, and no others.** What an earlier level taught, a later starter already does.
- **A reference is written as we would write it at work**, not only so that it passes. The rules are in the `solutions` branch's README: filter before deduplicating, read an input once, cache little and give it back in a `finally`, retry only what another attempt can fix and fail loudly, write so that a second run changes nothing, and stop what the job started.
- **A lab shortcut says that it is one**, where the learner meets it (timeouts of seconds in L17, keeping a single snapshot in L19).

### How quests are graded

| Quest kind | Learner provides | quest does | Referee measures |
|---|---|---|---|
| report | a PySpark program writing an Iceberg table | generates data, runs the program through the proxy, injects failures | wrong rows vs ledger, plus execution SLIs from the event log |
| plan | a program or query | runs it, reads the physical plan from the event log | operators present or absent (e.g. no `BatchEvalPython`, a `BroadcastHashJoin`, exchanges ≤ 1) |
| platform | Kubernetes resources (`SparkApplication`, `SparkCluster`, quotas) and Spark config | applies them, runs traffic waves | pods, OOMKilled count, executor-minutes, other tenants' SLOs |
| stream | a Structured Streaming query | produces to Kafka, kills the driver, sends late events | lost and duplicated rows in the output, end-to-end latency |
| inspection | an answer in `NOTES.md` | prepares the situation | the answer |

Execution SLIs. All are counts, never seconds, so a slow runner grades the same as a fast one. Implemented ones first; the rest arrive with the levels that need them.

| SLI | Source |
|---|---|
| `input_records` (`input_bytes` is 0 for Iceberg scans) | task input metrics, from the event log (the server writes it to a hostPath the referee reads) |
| `shuffle_write_bytes`, `shuffle_read_bytes`, `spill_bytes` | task metrics |
| `tasks`, `tasks_failed`, `stages_retried`, `jobs` | task, stage, and job end events |
| `skew_ratio` | per stage that reads a shuffle with 4 or more tasks: the most shuffle records one task read over the median; the run's worst stage |
| `result_bytes` | task result sizes (what reaches the driver, and through it the client) |
| `exchanges`, `sort_merge_joins`, `broadcast_joins`, `python_udfs`, `max_plan_operators` | the final physical plan (the last `SparkListenerSQLAdaptiveExecutionUpdate`, or the start event's plan) |
| `partition_cap` | the same plan: the fewest partitions a shuffle or a `coalesce()` of the run is held to, so how far the job can spread when the data grows |
| `output_files`, `output_snapshots` | data files in the output tables' current snapshots, and snapshots their metadata tracks, from the catalog |
| `jobs_unfinished` | tagged jobs with no end event (left running on the shared server; quest cancels them after grading, and closes the sessions of a program that failed or was stopped) |
| `cached_left` | cached relations on the server after the program ended, from the Spark UI's REST API (each run starts with an empty cache) |
| `report_waited_tasks` | tasks of other jobs that started between the first `report`-tagged job's submission and its first task (how long the report stood in line) |
| `executors_released` | executor removals before the application's last tagged job (dynamic allocation giving them back) |

Scores: quest points minus 5 per hint (with a floor), best score kept. Same as Kafka Quest.

## 4. Runtime

### Codespaces, k3s, and the lab

- `.devcontainer/`: Go, Python 3.13 with `uv`, kubectl, docker-in-docker, k3d, DuckDB. VS Code's AI features off by default.
- Machine: **4 cores / 16 GB**.
- **k3d with `--network host`**, as in Kafka Quest: a dead pod refuses connections, it does not hang behind a proxy.
- **The operator without Helm.** The Codespace has no Helm. The Apache Spark Kubernetes Operator's chart is rendered once with `helm template` and committed as plain manifests under `k8s/spark-operator/` (re-rendered by a script when the version changes).
- **One Spark image** (`k8s/spark`): the official `apache/spark` 4.1.4 image plus Iceberg's Spark runtime and AWS bundle (S3FileIO for RustFS) and the PostgreSQL JDBC driver (the Kafka connector joins in Act 5), built from a Dockerfile and loaded with `k3d image import` (no registry, same as Kafka Quest's Connect and Flink images).

| Act | Lab adds |
|---|---|
| 1 | k3s, Spark operator, Spark Connect server (`SparkApp`), RustFS, Lakekeeper, PostgreSQL |
| 2-4 | Nothing new; Spark History Server on demand (`make history`) |
| 5 | Kafka (Strimzi, from Kafka Quest's manifests) for L18; a second Connect server and ResourceQuotas for L16; Prometheus for L17 |

Everything after Act 1 starts through `level.yaml` `needs:`, as in Kafka Quest.

### Memory budget (estimate, to measure with `kubectl top` on a real Codespace)

| Piece | Memory |
|---|---|
| k3s, operator | ~0.8 GiB |
| Connect server (driver) | 1.5 GiB (+ overhead) |
| Executors | 2 × 1.5 GiB (+ 0.4 GiB overhead each) |
| RustFS, Lakekeeper, PostgreSQL | ~0.8 GiB |
| VS Code, Python client | ~1.5 GiB |
| **Act 1-4 total** | **~8.5 GiB** |
| Kafka for L18 | +~4 GiB (executors scaled to 2 × 1 GiB in that level) |

Data sizes are chosen so the lessons show at this scale: a few GB of bronze data, a whale key big enough that one task takes several times the median, shuffles big enough to spill when L12 lowers memory. The generator is seeded, so every learner and every CI run sees the same data.

### Making failures fair (to fill in from CI, as in Kafka Quest)

Known in advance:

| Problem | Plan |
|---|---|
| Wall-clock noise | Count-based SLOs (principle 3) |
| Killing an executor with `kubectl delete` lets it decommission gracefully, so a fragile job passes | Crash = SIGKILL the executor JVM, confirm it died, as Kafka Quest does for brokers |
| AQE and the optimizer change plans across versions | SLOs pin the lab's Spark version; CI plays every level on version bumps |
| Executor pod startup varies (image pull, scheduling) | Images pre-loaded into k3s; time budgets loose |
| Cached data and old sessions leak between quests | quest restarts the Connect server before each quest that measures memory or caching |

### CI cost

Kafka Quest's level CI showed where the time goes (run of 2026-12-13, six levels): every level got its own job and its own cluster (about 2 minutes of `make up` each), the verify jobs waited about 2 minutes for the unit-test job before starting, and one level's starter, wrong variants, and reference ran one after another on the same fresh cluster for 7-27 minutes. Spark Quest is designed to spend less from the start:

| Rule | How |
|---|---|
| Fail before a cluster starts | A static job (shellcheck, `gofmt`/`go vet`, Python compile, kubeconform) takes seconds and gates the cluster job. Slow unit tests run beside the cluster jobs, not in front of them |
| One cluster per job, many levels per job | Levels are grouped into a few jobs (by Act, balanced by measured time) instead of one job each. Spark Connect makes this cheap: a variant is a new session on the running server, not a new cluster. quest restarts the server only for quests that measure memory or caching |
| Variants share the data | loggen's output is a pure function of its seed and version. It is generated once per job (and cached by `actions/cache` keyed on the generator's version) and every variant reads the same bronze tables, writing to its own output namespace |
| Stop at the first broken SLO in CI | A wrong variant only has to fail; quest's `--fail-fast` (CI only) ends the run when the referee can already tell, instead of finishing the whole scenario |
| Play only what a change can affect | Kafka Quest's `scripts/ci-plan.sh` rules: a level's files play that level, an Act's code plays that Act, shared code plays everything; documentation, `spoilers/`, unit tests, and the text of `quest show` (`brief.go`) play nothing; a merge whose tree already passed plays nothing |
| Overlap independent work | `make up` builds and loads the Spark image in the background while the operator and the lake start |
| Measure every run | `make up` writes the time of each phase to the job summary, and so will each level's variants, so optimizations follow numbers |
| Small pieces | Operator requests trimmed from 1 CPU / 2 GiB to 200m / 512 MiB; executors start with 500m CPU requests so three Spark pods fit beside the lake on a 4-core runner |

### Failures at phases, not at times

A boss fight injects its failure when the learner's program reaches a phase it marks with `studio.phase(name)` (kept from the starter code): the helper announces the phase in the run's phase directory and waits until quest has crashed the pods (`chaos:` in `level.yaml`, actions `kill_server` and `kill_executors`). A delay would hit a fast run after it finished and a slow run before it started; a phase hits the same point of the program on every machine. A program that drops the phase call fails the `chaos_missed` SLO.

### Level groups

Levels are built and verified in groups, one per Act: G1 = Act 1 (L1-L4), G2 = Act 2 (L5-L7), G3 = Act 3 (L8-L10), G4 = Act 4 (L11-L14), G5 = Act 5 (L15-L19), G6 = the raid (L20). Each group lands as one pull request, and CI plays each affected group on its own cluster, the groups in parallel (`scripts/ci-plan.sh` emits the matrix).

### Stage 2: Arena (later)

Per-learner namespaces on a shared cluster, with the same `quest` and referee. Spark Connect makes this natural: one server per learner, or one per team with session isolation.

## 5. Data sources

- **`loggen`** (reused from Kafka Quest): the same seeded player state machine. New sink `-sink iceberg` writes bronze tables in batches; new dials for batch problems:

| Dial | Effect | Used in |
|---|---|---|
| `days`, `players` | Data volume | all |
| `hot_key_ratio` | Share of rows owned by one whale player | L10, L13, L20 |
| `small_files` | Many tiny commits instead of a few large ones | L8, L19 |
| `late_ratio` | Events arriving after their day was reported | L18 |
| `schema_version` | Adds and widens columns | L6, L11 |
| `null_ratio`, `bad_rows` | Dirty data the report must handle exactly | L1, L2 |

- **PostgreSQL**: players, items, and price history (dimension tables), read over JDBC; a slowly changing price table for the join levels.
- **Ledger**: while generating, loggen computes the exact answers each level asks for and stores them as Parquet next to the data. The referee reads both with iceberg-go and Arrow.

## 6. Referee

- **Table check:** reads the learner's Iceberg output through the catalog and compares it with the ledger: missing, extra, and wrong rows, by key.
- **Event log check:** parses the Spark event log (JSON lines on RustFS) for the application or Connect session that ran the quest, and computes the execution SLIs. With Connect, quest tags every operation (`spark.addTag`) through the learner's session, so the referee knows exactly which SQL executions belong to the quest even on a shared server.
- **Plan check:** reads physical plans from `SparkListenerSQLExecutionStart` and checks operators.
- **Kubernetes check:** pod events (OOMKilled, evicted), executor pod lifetimes (executor-minutes), resource requests against quotas.
- **Connect check:** until the lab runs Spark 4.3, sessions and operations come from the event log (job tags carry the session and operation IDs) and the server's metrics; afterwards from the Spark Connect REST API (new in 4.3).

All in Go, no JVM in the referee (same rule as Kafka Quest).

## 7. Learning experience

Same as Kafka Quest: guide outside the Codespace, `NOTES.md` prediction before `quest check`, fading scaffolding, the hint ladder (concept → docs → pseudocode), `quest pledge` for a no-AI run. Spark-specific additions:

- **Predict the plan.** Plan levels ask learners to write the number of shuffles, the join strategy, or the number of output files in `NOTES.md` before running. The referee shows the prediction next to the measured value.
- **Spark UI is a first-class tool.** `make ui` port-forwards the driver's UI; tutorials are graded on what learners find there.

## 8. Decisions

| Decision | Choice | Alternatives and why not |
|---|---|---|
| Story | Sequel to Kafka Quest (Partition Studio) | A new world: loses the shared data, loggen, and the Kafka-to-Spark streaming level |
| Learner language | Python (PySpark) through the thin Spark Connect client | Scala/Java (the engine's language and Kafka Quest's choice, but most Spark interviews and teams use PySpark, and *Learning Spark* shows Python first) / both (two starters per level) |
| How learner code reaches Spark | Spark Connect client in the Codespace → Connect server pod | `spark-submit` of a classic driver (still taught in L15, but hides the client/server line and gives fewer failure modes to inject) / notebooks (poor fit for graded, repeatable runs) |
| Cluster manager | Kubernetes (k3s via k3d) | Standalone (simplest, not how teams run Spark now) / YARN (compared in a quiz) / local mode (no executors to kill, no memory limits to hit) |
| Operator | Apache Spark Kubernetes Operator (`SparkApp`, `SparkCluster`) | Kubeflow Spark Operator (has a dedicated `SparkConnect` resource, but it is `v1alpha1` and the operator tracks Spark one release behind; compared in L19) / no operator, only `spark-submit --master k8s://` (taught in L15 so learners know what an operator automates) |
| Storage | Iceberg on RustFS with Lakekeeper | Plain Parquet (no snapshots, no maintenance lessons) / Delta Lake (fine, but Kafka Quest's lake is Iceberg) |
| Tool language | Go (`quest`, loggen, referee) | Same reasons as Kafka Quest; most code can be copied from it |
| Performance SLOs | Counts from event logs and Kubernetes | Wall-clock (not reproducible) |

### Reusing Kafka Quest's code

Kafka Quest's packages live under `internal/`, which another Go module cannot import. Start by copying what applies (`quest` commands, progress and record, notes, hints, `cluster.sh` patterns, loggen and the ledger), and extract a shared module once both courses have stabilized. Copied code keeps a header comment naming its origin, so fixes can flow both ways.

## 9. Order of work

1. This design and the [level map](curriculum.md).
2. Lab: k3d, operator manifests, the Spark image, the Connect server, RustFS and Lakekeeper, `make up`, `quest doctor`. Smoke test: a PySpark client in the Codespace writes and reads an Iceberg table through Connect.
3. loggen's Iceberg sink and ledger; the referee's table and event log checks.
4. `quest` with the fault proxy, executor and server kills, and the tag-based event log lookup.
5. Act 1 (L1-L4), one pull request per level, each verified in CI (starter fails, wrong variants fail, reference passes).
6. Acts 2-5 and the raid.

## Technology baseline (2026-12)

| Area | Choice | Notes |
|---|---|---|
| Spark | **Apache Spark 4.1.4 in the lab** (4.3.0, 2026-10-30, is the latest) | Iceberg 1.12 publishes a Spark runtime only up to 4.1 (`iceberg-spark-runtime-4.1_2.13`); the operator's own Iceberg example pairs exactly 4.1.4 with it. Move to 4.3 when Iceberg ships a runtime for it; the upgrade itself can become a quest, as Kafka Quest plans for Kafka 4.4 |
| Spark Connect | Server in the driver pod; Python thin client `pyspark-client` 4.1.4, matching the server | 4.3 adds a REST API for sessions and operations, operation IDs, and a more complete JDBC driver; L16 and the referee use it after the upgrade |
| Operator | Apache Spark Kubernetes Operator 1.1.0 | Built with Spark 4.3.0, supports Spark 4.0-4.3. 1.0.0 added a Spark Connect server `SparkApp` example. Alternative: Kubeflow Spark Operator 2.6.1 (Spark 4.2.1, `SparkConnect` CRD `v1alpha1`) |
| Kubernetes | k3s via k3d, as in Kafka Quest | |
| Lakehouse | Iceberg 1.12, Lakekeeper, RustFS 1.0 | Same as Kafka Quest Act 3 |
| Kafka (L18) | Kafka 4.3.2 on Strimzi | Same manifests as Kafka Quest |
| Learner code | Python 3.10, `uv`, `pyspark-client` 4.1.4 | No JVM in the Codespace for learner code. 3.10 because the executors run the image's Python (Ubuntu 22.04's 3.10): Connect pickles Python UDFs on the client and runs them there, which needs the same minor version |
| Book | *Learning Spark*, 2nd ed. (Damji, Wenig, Das, Lee; O'Reilly 2020) | Spark 3.0. *Spark: The Definitive Guide* as optional internals reading |

Lab confirmed in CI on 2026-12-13 (run 49092087969): `make up` takes about 1.5 minutes (k3d 13 s, PostgreSQL and the lake 52 s, operator 1 s, Spark image 7 s beyond the parallel build, Connect server 13 s), and the smoke test passes end to end: a `pyspark-client` writes and reads an Iceberg table through Connect, two executor pods run, the tagged jobs and their plans reach the host's event log directory, the operator brings a killed driver back as `connect-1-driver` in about 60 s, and DuckDB reads the same table. Findings on the way: the chart's JVM flags pre-touch 80% of the operator's limit as heap (it restarted in a loop under a smaller limit), Spark writes rolling event logs with mode 770 (the driver runs with the host's group so the referee can read them), and Spark 4 compresses event logs with zstd by default (the lab turns it off).

### Sources

- Spark 4.3.0: <https://spark.apache.org/news/spark-4-3-0-released.html>, <https://spark.apache.org/releases/spark-release-4-3-0.html>
- Spark releases: <https://spark.apache.org/news/index.html>, <https://spark.apache.org/downloads.html>
- Apache Spark Kubernetes Operator: <https://github.com/apache/spark-kubernetes-operator/releases>
- Kubeflow Spark Operator: <https://github.com/kubeflow/spark-operator/releases>, <https://spark.kubeflow.org/en/latest/reference/api-docs.html>
- Spark Connect overview: <https://spark.apache.org/docs/latest/spark-connect-overview.html>

### Third-party images come from the project's registry in CI

Every image the lab pulls (PostgreSQL, RustFS, Lakekeeper, the operator, busybox, and the Spark image's bases) is mirrored to `ghcr.io/hyunwoozz/mirror/` by `scripts/mirror-images.sh`, which copies only what is missing. In CI, k3s rewrites Docker Hub and Quay pulls to the mirror (registries.yaml, `scripts/cluster.sh`), so parallel jobs never meet Docker Hub's anonymous rate limit, which failed a run on 2026-12-13. Manifests keep the images' own names, so Codespaces pull them as before, through Google's public Docker Hub mirror.

