# L15 · Your Own Cluster

> 📖 Read first: *Learning Spark* (2nd ed.), chapter 1 ("Cluster managers") and chapter 7 ("Spark Configurations", memory)
>
> 🎯 Quests: [L15-1](../quests/L15-1.md) 🟢 · [L15-2](../quests/L15-2.md) 🔵 · [L15-3](../quests/L15-3.md) 🧠
>
> ▶️ Every quest has a page (linked above) with its targets, steps, pictures, and commands; `quest show` prints the short version. New to SLOs? [How grading works](../slo.md)

## The story

Act 5: you own the platform. Teams stop borrowing the shared Connect server for their nightly batches and submit their own applications, each in its own namespace, bounded by quotas you set. Finance goes first, and its first manifest asks for more than its namespace allows.

## Core ideas

### 1. From a manifest to pods

![Timeline: a SparkApplication is applied, the operator submits it, the driver pod starts and asks for executor pods. The first one starts, the second is refused by the quota, and the driver asks again.](../figures/l15-manifest.svg)

1. The manifest is only a wish, stored in Kubernetes.
2. The operator watches for such wishes and submits the application, which creates the driver pod.
3. The driver asks the Kubernetes API for executor pods, with the image, resources, and service account of your settings.
4. The API server refuses a pod that would exceed the namespace's quota.
5. The driver does not give up. It logs `exceeded quota` and asks again and again, while the job waits or goes on with fewer executors.

The operator watches `SparkApplication` resources in the namespaces it is told to (here `spark` and `team-finance`), submits them, and tracks their state (`kubectl -n team-finance get sparkapp`). The driver creates and deletes its own executor pods through the API server, as the `spark` service account. The Connect server you used so far is the same machinery, kept running.

quest adds what the platform gives every team, like a mutating admission policy would: the image, the lake's catalog, the event log, and your code mounted from a ConfigMap. Your manifest decides resources and settings.

### 2. What a pod's memory is

```
pod memory = spark.executor.memory           (the JVM heap)
           + spark.executor.memoryOverhead   (default: 10%, at least 384 MiB)
           + spark.executor.pyspark.memory   (if set)
```

It is the pod's request and its limit. The overhead covers everything outside the heap: thread stacks, metaspace, direct buffers, Python workers. A 1 GiB executor asks for 1,408 MiB. The namespace's ResourceQuota counts requests, and refuses a pod that would exceed it: the driver logs `exceeded quota` and keeps trying.

![A manifest asks for 1,024 MiB of executor memory. The pod gets 384 MiB of overhead on top, and the quota counts 1,408 MiB.](../figures/l15-memory.svg)

1. `spark.executor.memory: 1g` sets the heap.
2. The pod asks Kubernetes for the heap and the overhead.
3. The quota adds up what the pods ask for, the driver's pod included.

### 3. Two ways to die

| Symptom | What ran out | Fix |
|---|---|---|
| `java.lang.OutOfMemoryError` in the executor log | the JVM heap | more heap, more and smaller partitions, less data per task |
| pod `OOMKilled`, exit code 137 | the container's memory limit (heap + everything else) | more `memoryOverhead` (Python UDFs, native libraries, Arrow buffers) |

![Two pods. In one the JVM heap is full and Java reports an OutOfMemoryError. In the other Python and native memory outgrow the pod's limit and the kernel kills it with exit code 137.](../figures/l15-two-deaths.svg)

1. The heap is full while the rest of the pod has room. Java notices and says so in the executor's log.
2. The heap has room while Python workers and native buffers outgrow the pod's limit. The kernel kills the container, and nobody inside has time to write a line. Look at the pod: `kubectl describe pod`.

Inside the heap, Spark's **unified memory** ((heap - 300 MiB) × `spark.memory.fraction` 0.6) is shared by execution (shuffles, joins, sorts, aggregations) and storage (cache); execution can evict storage, and **spills** to local disk when it runs out, which is slow but survivable.

## Quests

Work from the quest's own page, linked at the top. It repeats what is below for that quest.

### 🟢 L15-1 Submit it yourself

`quest check` submits the manifest for you. Watch from a second terminal:

```bash
kubectl -n team-finance get pods -w
```

While the executor runs, ask what it requested, and what the operator says about the application:

```bash
kubectl -n team-finance describe pods -l spark-role=executor
kubectl -n team-finance get sparkapp
```

### 🔵 L15-2 Fit the quota

What the namespace allows, and how much of it is taken right now:

```bash
kubectl -n team-finance describe resourcequota
```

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
