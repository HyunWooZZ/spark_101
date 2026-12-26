# Spark Quest

Learn Apache Spark, Spark Connect, and Spark on Kubernetes by keeping a game studio's reports correct, fast, and cheap.

A sequel to [Kafka Quest](https://hyunwoozz.github.io/kafka_101/): the events you kept flowing at **Partition Studio** now sit in Iceberg tables, and every team wants answers from them. You take over the studio's Spark platform. Your PySpark code talks to a Spark Connect server on Kubernetes while the game injects real failures: executor pods die mid-job, the Connect server restarts, a whale player owns 30% of the events, another team's exploration floods the shared server. A referee compares your tables with the exact answers and grades you against explicit [SLAs and SLOs](slo.md), measured from what Spark actually did: tasks, shuffles, join strategies, skew, files, executors.

- **The book, then today's practice.** Levels follow *Learning Spark* (2nd ed.), and each one adds what changed since: Spark Connect, Spark 4 (ANSI mode), the Apache Spark Kubernetes Operator, Iceberg.
- **You write the code, without AI.** Python starters (and Kubernetes manifests in Act 5) with `TODO`s that ask questions, and hints that open one at a time, from concepts and official docs to a sketch of the solution.
- **Real failures on a real cluster.** Spark 4.1 runs on k3s. Boss fights kill the Connect server and the executors while your code runs.

## Start

1. Open the [repository](https://github.com/HyunWooZZ/spark_101) in **GitHub Codespaces** (Code → Codespaces → Create) and pick the 4-core machine.
2. Wait for setup to finish. The first start takes a few minutes while the Spark image builds and the lake comes up.
3. In the terminal:

```bash
quest doctor          # is the lab healthy?
quest pledge          # optional: declare a no-AI run
quest status          # levels and progress
quest show            # what to do now: the quest you are on
```

`quest show` says what counts as passing and what to do, step by step, and links to the quest's web page: the same steps with pictures, commands, and background. Then run `quest check <quest>`; if it does not pass, it says what to look at next.

!!! warning "Spoilers"
    The hints and the reviews (the answers) are plain text in the repository's `spoilers/` folder, which the Codespace's file explorer and search hide. Let `quest hint` open them one at a time.

!!! tip "Save your Codespaces hours"
    The free tier gives about 30 hours a month on a 4-core machine. Read the guides here, outside the Codespace, and stop it when you are not running quests.

## Commands

| Command | What it does |
|---|---|
| `quest status` | Levels, quests, score |
| `quest show [id]` | A quest on one screen: when you pass, what to do, where your code is, and a link to the quest's web page. Without an ID, the quest you are on; `--full` adds the reading, the questions for your notes, the SLA, and why each SLO has its target |
| `quest check <id>` | Run your program, inject failures, and grade |
| `quest hint <id>` | Reveal the next hint (−5 points when you pass) |
| `quest reset <level>` | Restore a level's starter code (`--notes` resets notes too) |
| `quest doctor` | Diagnose the lab environment |
| `quest pledge` | Declare a no-AI run (shown as a badge) |
| `quest save` | Commit your record (`record/`) to push to your own repository |
| `make up` / `make down` / `make status` | Start, delete, inspect the cluster |
| `make clean` | Delete the event logs, phase files, and checkpoints of past runs |
| `make restart-connect` | Restart the Spark Connect server |
| `make duckdb` | Query the Iceberg tables |

## The lab

| Endpoint | Address |
|---|---|
| Spark Connect | `sc://localhost:30152` |
| Spark UI | <http://localhost:30140> |
| Iceberg REST catalog (Lakekeeper) | <http://localhost:30181/catalog>, warehouse `lake` |
| RustFS (S3) | <http://localhost:30900>, console <http://localhost:30901> (`quest` / `questquest`) |

## Grading and your record

Grading happens in your Codespace: `quest check` runs your code against the cluster, reads Spark's event logs, and grades it on the spot. Nothing is sent anywhere, and you never need to push to get a score.

Your results live in `record/`: `progress.json` holds your best result per quest, and `history.jsonl` logs every check (with its SLIs), hint, and pledge. The folder is git-ignored. To keep it beyond this Codespace (a Codespace is deleted after 30 days without use), save it and push it to your own repository:

```bash
quest save                                         # commits record/ only
gh repo fork --remote && git push -u origin HEAD   # first time, if you opened the course repository
git push                                           # afterwards
```

## Levels

| Level | Book | Status |
|---|---|---|
| [L1 First Query](levels/L1-first-query.md) | Ch. 1-3 | ✅ |
| [L2 The Lazy Report](levels/L2-the-lazy-report.md) | Ch. 2-3, 7 | ✅ |
| [L3 The Driver Is Not a Database](levels/L3-the-driver-is-not-a-database.md) | Ch. 1, 3 | ✅ |
| [L4 Lost Executors](levels/L4-lost-executors.md) | Ch. 1, 7 | ✅ |
| [L5 Read the Plan](levels/L5-read-the-plan.md) | Ch. 3, 7 | ✅ |
| [L6 Help the Optimizer](levels/L6-help-the-optimizer.md) | Ch. 4-5 | ✅ |
| [L7 Shuffle Diet](levels/L7-shuffle-diet.md) | Ch. 7 | ✅ |
| [L8 Two Hundred Empty Partitions](levels/L8-two-hundred-empty-partitions.md) | Ch. 12 | ✅ |
| [L9 The Join Changed Its Mind](levels/L9-the-join-changed-its-mind.md) | Ch. 7, 12 | ✅ |
| [L10 The Whale](levels/L10-the-whale.md) | Ch. 7, 12 | ✅ |
| [L11 Partition by Design](levels/L11-partition-by-design.md) | Ch. 7, 9 | ✅ |
| [L12 Small Files at the Source](levels/L12-small-files-at-the-source.md) | Ch. 7, 9 | ✅ |
| [L13 The Whale Returns](levels/L13-the-whale-returns.md) | Ch. 7, 12 | ✅ |
| [L14 The Cache Trap](levels/L14-the-cache-trap.md) | Ch. 7 | ✅ |
| [L15 Your Own Cluster](levels/L15-your-own-cluster.md) | Ch. 1, 7 | ✅ |
| [L16 One Server, Many Teams](levels/L16-one-server-many-teams.md) | (after the book) | ✅ |
| [L17 Elastic Executors](levels/L17-elastic-executors.md) | Ch. 7 | ✅ |
| [L18 Streaming the Season](levels/L18-streaming-the-season.md) | Ch. 8 | ✅ |
| [L19 Keep the Lake Healthy](levels/L19-keep-the-lake-healthy.md) | Ch. 9 | ✅ |
| [L20 The Raid](levels/L20-the-raid.md) | All of it | ✅ |

Every quest has its own page, listed under its level in the menu and at the top of the level's guide.

How it is built: [Design](design.md). All levels at a glance: [Level map](curriculum.md).
