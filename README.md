# Spark Quest

Learn Apache Spark, Spark Connect, and Spark on Kubernetes by keeping a game studio's reports correct, fast, and cheap.

A sequel to [Kafka Quest](https://github.com/HyunWooZZ/kafka_101): the events you kept flowing at **Partition Studio** now sit in Iceberg tables, and every team wants answers from them. You take over the studio's Spark platform. Your PySpark code talks to a Spark Connect server running on Kubernetes, while the game injects real failures: executor pods die mid-shuffle, the Connect server restarts, a whale player owns 40% of the data, a noisy neighbor floods the shared server. A referee compares your output with the exact answers and grades you on correctness and on what Spark actually did: bytes shuffled, spill, plan operators, OOMKilled pods, executor-minutes.

- **Book + today's practice.** Levels follow *Learning Spark* (2nd ed.), then add what changed since: Spark Connect, Spark 4.x, the Kubernetes operator, Iceberg.
- **You write the code, without AI.** `quest show` says what counts as passing and what to do, step by step, and links to the quest's web page with pictures and commands; Python starters mark each place to work on with a `TODO` and a question. Hints and answers stay out of the way in `spoilers/`: `quest hint` opens one at a time.
- **Real cluster.** Spark 4.1 on k3s through the Apache Spark Kubernetes Operator, in GitHub Codespaces.

**Guide site: <https://hyunwoozz.github.io/spark_101/>** (how to start, every level's guide, the level map).

Status: twenty levels in six groups (L1-L20), each verified in CI against reference solutions and wrong variants. See [Design](docs/design.md) and the [level map](docs/curriculum.md).

## Lab

```bash
make up          # k3s + Spark operator + Spark Connect server + Iceberg lake (RustFS, Lakekeeper)
quest doctor     # is the lab healthy?
make smoke       # end-to-end test through a Spark Connect client
make status      # Spark applications and pods
make clean       # delete the logs and checkpoints of past runs
```

| Endpoint | Address |
|---|---|
| Spark Connect | `sc://localhost:30152` |
| Spark UI | <http://localhost:30140> |
| Iceberg REST catalog (Lakekeeper) | <http://localhost:30181/catalog>, warehouse `lake` |
| RustFS (S3) | <http://localhost:30900>, console <http://localhost:30901> (`quest` / `questquest`) |
| PostgreSQL | `postgres://studio:studio@localhost:30432/studio` |

The lab runs on Linux (Codespaces, GitHub Actions) with about 9 GB of free memory; a Mac is for editing only, as in Kafka Quest.
