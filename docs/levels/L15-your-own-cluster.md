# L15 · Your Own Cluster

> 📖 Read first: *Learning Spark* (2nd ed.), chapter 1 ("Cluster managers") and chapter 7 ("Spark Configurations", memory)
> 🎯 Quests: L15-1 🟢 · L15-2 🔵 · L15-3 🧠
> ▶️ Work from `quest show`: it has everything a quest needs, and links back to the sections to read here. New to SLOs? [How grading works](../slo.md)

## The story

Act 5: you own the platform. Teams stop borrowing the shared Connect server for their nightly batches and submit their own applications, each in its own namespace, bounded by quotas you set. Finance goes first, and its first manifest asks for more than its namespace allows.

## Core ideas

### 1. From a manifest to pods

```
SparkApplication (YAML) ──▶ operator ──▶ spark-submit ──▶ driver pod
                                                              │ Kubernetes scheduler backend
                                                              ▼
                                                   executor pods (image, resources, service account)
```

The operator watches `SparkApplication` resources in the namespaces it is told to (here `spark` and `team-finance`), submits them, and tracks their state (`kubectl -n team-finance get sparkapp`). The driver creates and deletes its own executor pods through the API server, as the `spark` service account. The Connect server you used so far is the same machinery, kept running.

quest adds what the platform gives every team, like a mutating admission policy would: the image, the lake's catalog, the event log, and your code mounted from a ConfigMap. Your manifest decides resources and settings.

### 2. What a pod's memory is

```
pod memory request = limit = spark.executor.memory            (JVM heap)
                           + spark.executor.memoryOverhead     (default max(10%, 384 MiB))
                           + spark.executor.pyspark.memory     (if set)
```

The overhead covers everything outside the heap: thread stacks, metaspace, direct buffers, Python workers. A 1 GiB executor asks for 1,408 MiB. The namespace's ResourceQuota counts requests, and refuses a pod that would exceed it: the driver logs `exceeded quota` and keeps trying.

### 3. Two ways to die

| Symptom | What ran out | Fix |
|---|---|---|
| `java.lang.OutOfMemoryError` in the executor log | the JVM heap | more heap, more and smaller partitions, less data per task |
| pod `OOMKilled`, exit code 137 | the container's memory limit (heap + everything else) | more `memoryOverhead` (Python UDFs, native libraries, Arrow buffers) |

Inside the heap, Spark's **unified memory** ((heap - 300 MiB) × `spark.memory.fraction` 0.6) is shared by execution (shuffles, joins, sorts, aggregations) and storage (cache); execution can evict storage, and **spills** to local disk when it runs out, which is slow but survivable.

## Why this way? / Other options

> 🚧 **Read this after you pass the level.** It compares designs, and some of that gives a solution away.

- **Why one application per team?** Isolation: a team's driver failure, memory, and quota are its own. The cost is a driver per job and a startup time per run; the shared Connect server is the opposite trade.
- **Cluster managers compared**: Standalone (simple, static), YARN (Hadoop's queues and external shuffle service), Kubernetes (containers, namespaces, quotas, and the same platform as everything else).

## What changed since the book

- The **Apache Spark Kubernetes Operator** (`spark.apache.org/v1`, 2025) manages `SparkApplication` and `SparkCluster` resources; the older Kubeflow operator (`sparkoperator.k8s.io`) is a separate project.

## Official docs

- [Running Spark on Kubernetes](https://spark.apache.org/docs/latest/running-on-kubernetes.html)
- [Apache Spark Kubernetes Operator](https://apache.github.io/spark-kubernetes-operator/)
- [Memory management overview](https://spark.apache.org/docs/latest/tuning.html#memory-management-overview)
- [Kubernetes resource quotas](https://kubernetes.io/docs/concepts/policy/resource-quotas/)
